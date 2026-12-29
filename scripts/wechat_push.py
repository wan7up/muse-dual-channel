#!/usr/bin/env python3
"""微信主动推送出口脚本 —— 参数化脱敏参考实现。

这是所有微信主动推送的唯一出口：主流程 / transcript watcher 都调用它，
因此去重、限流、退出码语义只需要在这里维护一份。

机制
----
从收件箱取该账号最新一条消息的 context_token + from_user_id，直连 iLink
发文本。token 有效期由服务端控制；过期时服务端报 ret=-2，此时需要用户先在
微信里给 bot 发一句刷新 token，推送才会恢复（过期策略见 outbox_lib）。

用法：
    python3 wechat_push.py --account default --text "要推送的内容"
    python3 wechat_push.py --account default --text "..." --dry-run   # 只校验 token/参数，不真发

退出码
------
    0  = 发送成功，或命中去重跳过（调用方按"已送达"处理）
    2  = 收件箱里没有可用 context_token / 未登录
    3  = 发送失败（含 token 过期）

每次动作都记 config.WECHAT_STATE_DIR/push.log。

去重设计（为什么不止比 exact hash）
-----------------------------------
主 agent 手动推和 watcher 推是两条独立路径，如果没有任何交叉去重，watcher
读到主聊里同一条消息会再推一次。所以发送前查 push-dedup.jsonl：窗口内已成功
发过相同内容就直接跳过（打印 PUSH_DUP_SKIPPED，退出 0）。

只比 exact hash 不够：手动推的往往是正文一段，而 watcher 会把同一轮后续的
气泡（"已推送"之类的确认句）也拼进来，两段文本只是前缀关系，hash 不同就漏判。
因此除 hash 相等外，只要一方是另一方的前缀、且较短一方达到最短字数阈值，也算
重复。刻意重发时加 --force 绕过去重。

比较前做统一规范化（与 transcript_watcher.clean_text 对齐）：去引用标记、
markdown 链接展平、去粗体/标题符号、去全部空白。这样主聊的 markdown 版和
推送的纯文本版会被认作同一条，不会因空格差异漏判。
去重锁覆盖"查重 -> 发送 -> 记录"全程，避免两条路径同一瞬间都查到"没发过"。
"""

import argparse
import atexit
import fcntl
import hashlib
import json
import os
import re
import sys
import time

import config
from ilink_client import IlinkError, load_session, send_text

STATE_DIR = str(config.WECHAT_STATE_DIR)
LOG = os.path.join(STATE_DIR, "push.log")
DEDUP_FILE = os.path.join(STATE_DIR, "push-dedup.jsonl")
DEDUP_LOCK = os.path.join(STATE_DIR, "push-dedup.jsonl.lock")
DEDUP_WINDOW_SECS = config.WECHAT_DEDUP_WINDOW   # 窗口内相同内容只发一次
DEDUP_KEEP_SECS = config.WECHAT_DEDUP_KEEP       # 去重记录保留时长，写时顺手清理
MIN_PREFIX_LEN = config.WECHAT_DEDUP_MIN_PREFIX  # 前缀判重的最短字数

WIDGET_RE = re.compile(r"\[\[" + re.escape(config.WIDGET_MARKER) + r":[^\]]*\]\]")


def log(line):
    os.makedirs(STATE_DIR, exist_ok=True)
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"[{ts}] {line}\n")


def normalize_text(text):
    """去重用的规范化：与 transcript_watcher.clean_text 对齐后再去掉全部空白。

    这样主聊里的 markdown 版（[标题](链接)）和推送的纯文本版
    （标题 链接）会被认作同一条，不会因为一个空格差漏判。
    """
    t = text or ""
    t = t.replace("<message_break/>", " ")
    t = WIDGET_RE.sub("", t)
    t = re.sub(r"【[^】]*】", "", t)
    t = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1 \2", t)
    t = t.replace("**", "").replace("__", "")
    t = re.sub(r"^#{1,6}\s+", "", t, flags=re.M)
    return "".join(t.split())


def text_hash(text):
    return hashlib.sha256(normalize_text(text).encode("utf-8")).hexdigest()


def find_recent_dup(norm_text, now=None):
    """窗口内是否已成功发过相同或前缀关系的内容；返回那次发送的 epoch 秒，无则 None。

    前缀规则的由来：watcher 推的文本可能 = 手动推的正文 + 后续气泡，两者是
    前缀关系、hash 不同，exact 比对会漏过去。所以除 hash 相等外，只要一方是
    另一方的前缀、且较短一方达到 MIN_PREFIX_LEN，也算重复。
    旧记录（无 ntext 字段）只参与 hash 比对。
    """
    now = time.time() if now is None else now
    if not os.path.exists(DEDUP_FILE):
        return None
    want_hash = hashlib.sha256(norm_text.encode("utf-8")).hexdigest()
    latest = None
    try:
        with open(DEDUP_FILE, encoding="utf-8") as f:
            for line in f:
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                ts = e.get("ts")
                if not isinstance(ts, (int, float)) or not (0 <= now - ts <= DEDUP_WINDOW_SECS):
                    continue
                if e.get("norm") == want_hash:
                    if latest is None or ts > latest:
                        latest = ts
                    continue
                old = e.get("ntext") or ""
                if not old:
                    continue
                if min(len(old), len(norm_text)) < MIN_PREFIX_LEN:
                    continue
                if norm_text.startswith(old) or old.startswith(norm_text):
                    if latest is None or ts > latest:
                        latest = ts
    except OSError:
        return None
    return latest


def record_dup(norm_text, text, now=None):
    """记一条成功发送的去重记录，顺手清掉过期旧记录。

    除 hash 外同时存完整规范化文本（ntext），供前缀判重用。
    """
    now = time.time() if now is None else now
    norm_hash = hashlib.sha256(norm_text.encode("utf-8")).hexdigest()
    rows = []
    try:
        if os.path.exists(DEDUP_FILE):
            with open(DEDUP_FILE, encoding="utf-8") as f:
                for line in f:
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    ts = e.get("ts")
                    if isinstance(ts, (int, float)) and now - ts <= DEDUP_KEEP_SECS:
                        rows.append(e)
    except OSError:
        rows = []
    rows.append({"ts": now, "norm": norm_hash, "ntext": norm_text,
                 "text": (text or "")[:120]})
    try:
        with open(DEDUP_FILE, "w", encoding="utf-8") as f:
            for e in rows:
                f.write(json.dumps(e, ensure_ascii=False) + "\n")
    except OSError:
        pass


def latest_token(account):
    """从收件箱取该账号最新一条含 context_token 消息的 (to_user_id, ctx, ts)。"""
    inbox = str(config.WECHAT_INBOX)
    if not os.path.exists(inbox):
        return None, None, None
    best = None
    try:
        with open(inbox, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if e.get("account") != account:
                    continue
                if not e.get("context_token") or not e.get("from_user_id"):
                    continue
                if best is None or e.get("timestamp", "") > best.get("timestamp", ""):
                    best = e
    except OSError:
        return None, None, None
    if best is None:
        return None, None, None
    return best["from_user_id"], best["context_token"], best.get("timestamp")


def _release_lock(lock_f):
    try:
        fcntl.flock(lock_f, fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        lock_f.close()
    except OSError:
        pass


def main():
    ap = argparse.ArgumentParser(description="微信主动推送出口（参数化参考实现）")
    ap.add_argument("--account", default=config.WECHAT_ACCOUNT)
    ap.add_argument("--text", default="")
    ap.add_argument("--text-file", default="")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true",
                    help="绕过去重，强制重发（默认窗口内相同内容只发一次）")
    args = ap.parse_args()
    if config.WECHAT_PAUSED_FLAG.exists():
        print("PUSH_PAUSED")
        return
    config.ensure_dirs()
    if args.text_file:
        with open(args.text_file, encoding="utf-8") as f:
            args.text = f.read()

    # 去重锁：从"查是否发过"到"发完记一条"全程持有，避免两条推送路径在同一
    # 瞬间都查到"没发过"而双发。锁随进程退出自动释放（atexit + fd 关闭即解
    # flock，被 kill 也不留死锁）。
    norm_text = normalize_text(args.text)
    os.makedirs(STATE_DIR, exist_ok=True)
    lock_f = open(DEDUP_LOCK, "w")
    fcntl.flock(lock_f, fcntl.LOCK_EX)
    atexit.register(_release_lock, lock_f)

    if not args.force:
        dup_ts = find_recent_dup(norm_text)
        if dup_ts is not None:
            when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(dup_ts))
            log(f"{args.account} DUP-SKIP sent_at={when} text={args.text[:40]!r}")
            print(f"PUSH_DUP_SKIPPED: 相同内容已于 {when} 发送过"
                  f"（{DEDUP_WINDOW_SECS // 60} 分钟内），本次跳过，不重发。PUSH_OK")
            sys.exit(0)

    to, ctx, ts = latest_token(args.account)
    if not ctx:
        print(f"NO_TOKEN: 收件箱里没有 {args.account} 的可用 context_token，"
              f"请用户先在微信给 bot 发一句")
        log(f"{args.account} NO_TOKEN text={args.text[:40]!r}")
        sys.exit(2)

    # 发送前校验登录会话存在（dry-run 也校验，便于部署自检）
    sess = load_session(args.account)
    if not sess or not sess.get("bot_token"):
        print(f"NO_TOKEN: 账号 {args.account} 没有可用登录会话，请先运行 login")
        log(f"{args.account} NO_SESSION text={args.text[:40]!r}")
        sys.exit(2)

    print(f"token 来源：{args.account} 收件箱最新消息 {ts}")
    if args.dry_run:
        print(f"DRY-RUN OK: to={to[:24]}... text={args.text[:60]!r}（未真发）")
        sys.exit(0)

    try:
        send_text(args.account, to, args.text, ctx)
    except IlinkError as e:
        if e.ret == -2:
            log(f"{args.account} TOKEN_EXPIRED ts={ts} ret={e.ret}")
            print("TOKEN_EXPIRED: context_token 已过期，请用户在微信给 bot 发一句刷新后再推")
            sys.exit(3)
        log(f"{args.account} FAILED ts={ts} ret={e.ret} errmsg={e.errmsg!r}")
        print(f"PUSH_FAILED ret={e.ret} errmsg={e.errmsg}")
        sys.exit(3)
    except Exception as e:
        log(f"{args.account} FAILED ts={ts} err={e!r}")
        print(f"PUSH_FAILED {e}")
        sys.exit(3)

    record_dup(norm_text, args.text)
    log(f"{args.account} OK ts={ts} text={args.text[:40]!r}")
    print("PUSH_OK")
    sys.exit(0)


if __name__ == "__main__":
    main()
