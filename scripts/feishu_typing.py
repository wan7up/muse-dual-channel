#!/usr/bin/env python3
"""Typing reaction + 未回复租约。

脱敏参考实现：租约时长 / 重试次数 / API 前缀都来自 ``config.py`` 与 ``MUSE_*``
环境变量。

bridge: add_typing() 收到消息时调用（登记租约 + 打 Typing reaction）。
push:   clear_typing() 回复后调用（撤 reaction + 取消租约）。
租约线程: 每 LEASE_SECS 检查一次，仍未回复就把记录重新投进 inbox，
         让既有的 hook 唤醒一个新的 worker。
"""
import fcntl
import json
import threading
import time
import urllib.request

import config
from feishu_push import (INBOX, STATE, atomic_write, load_credentials, post,
                         tenant_token)

PENDING = STATE / "typing_pending.json"
LOCKFILE = STATE / "typing_pending.lock"
LEASE_SECS = config.FEISHU_LEASE_SECS
MAX_RETRIES = config.FEISHU_LEASE_MAX_RETRIES
API = config.FEISHU_API_BASE
_lock = threading.Lock()


class _FileLock:
    def __enter__(self):
        self.f = open(LOCKFILE, "a+")
        fcntl.flock(self.f, fcntl.LOCK_EX)
        return self

    def __exit__(self, *a):
        fcntl.flock(self.f, fcntl.LOCK_UN)
        self.f.close()


def _load():
    try:
        return json.loads(PENDING.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}


def _save(data):
    atomic_write(PENDING, json.dumps(data, ensure_ascii=False))


def _delete_reaction(message_id, reaction_id, token):
    req = urllib.request.Request(
        f"{API}/im/v1/messages/{message_id}/reactions/{reaction_id}",
        method="DELETE", headers={"Authorization": f"Bearer {token}"})
    urllib.request.urlopen(req, timeout=10).read()


def _lease_watch(message_id, rec):
    retries = 0
    while True:
        time.sleep(LEASE_SECS)
        retries += 1
        with _lock, _FileLock():
            still = message_id in _load()
            if still and retries > MAX_RETRIES:
                data = _load()
                data.pop(message_id, None)
                _save(data)
                still = False
                print("lease giving up after retries", message_id, flush=True)
            if still and rec:
                try:
                    retry = dict(rec, retry=True)
                    with INBOX.open("a", encoding="utf-8") as inbox:
                        inbox.write(json.dumps(retry, ensure_ascii=False) + "\n")
                    print("lease expired, re-queued", message_id, flush=True)
                except Exception as exc:
                    print("lease requeue failed", type(exc).__name__, flush=True)
        if not still:
            return


def add_typing(message_id, chat_id, rec=None):
    # 先登记租约再打 reaction：即使 reaction 接口失败，也不会丢掉重投机会。
    with _lock, _FileLock():
        data = _load()
        data[message_id] = {"reaction_id": None, "chat_id": chat_id,
                            "ts": time.time()}
        _save(data)
    threading.Thread(target=_lease_watch, args=(message_id, rec),
                     daemon=True).start()

    def run():
        try:
            client_id, client_secret = load_credentials()
            tok = tenant_token(client_id, client_secret)
            d = post(f"/im/v1/messages/{message_id}/reactions",
                     {"reaction_type": {"emoji_type": "Typing"}}, tok)
            rid = (d.get("data") or {}).get("reaction_id")
            if rid:
                with _lock, _FileLock():
                    data = _load()
                    if message_id in data:
                        data[message_id]["reaction_id"] = rid
                        _save(data)
                        rid = None
                if rid:  # 回复已经清掉租约：立刻撤销这个 reaction。
                    _delete_reaction(message_id, rid, tok)
        except Exception as exc:
            print("typing add failed", type(exc).__name__, flush=True)
    threading.Thread(target=run, daemon=True).start()


def rearm_leases():
    """bridge 启动时，为仍挂着的 pending 记录重新拉起租约线程。"""
    with _lock, _FileLock():
        pending = _load()
    if not pending:
        return
    recs = {}
    try:
        for line in INBOX.read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(line)
                recs[r.get("message_id")] = r
            except Exception:
                pass
    except Exception:
        pass
    for mid in pending:
        threading.Thread(target=_lease_watch, args=(mid, recs.get(mid)),
                         daemon=True).start()
    print("re-armed leases:", len(pending), flush=True)


def clear_typing(chat_id=None):
    """移除待处理的 Typing reaction（指定 chat 或全部）。尽力而为，不抛错。"""
    with _lock, _FileLock():
        data = _load()
        # 一次回复可能覆盖一串快速连发的消息：清掉该 chat 下的所有租约。
        targets = {m: v for m, v in data.items()
                   if chat_id is None or v.get("chat_id") == chat_id}
        for m in targets:
            data.pop(m, None)
        if targets:
            _save(data)
    targets = {m: v for m, v in targets.items() if v.get("reaction_id")}
    if not targets:
        return
    try:
        client_id, client_secret = load_credentials()
        tok = tenant_token(client_id, client_secret)
    except Exception:
        return
    for mid, v in targets.items():
        try:
            _delete_reaction(mid, v["reaction_id"], tok)
        except Exception:
            pass
