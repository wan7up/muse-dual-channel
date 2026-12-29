#!/usr/bin/env python3
"""Outbox 持久化队列与 Token 过期处理 —— 参数化脱敏参考实现。

职责：
1. 原子读写 outbox.jsonl（基于 flock 文件锁，防止 watcher 与轮询进程并发丢写）。
2. 调用推送出口脚本，并按退出码 + 输出精准判定
   sent / dropped_token_expired / failed。
3. Token 过期策略（产品决策：过期就让它过，用户下次说话自动恢复）：
   - 过期时段的消息直接丢弃（记 dropped_token_expired），不积压、不补推。
     主动消息本来就同步出现在主聊，所以微信侧丢一条什么也不少；而把过期
     消息排队等下次恢复再补，用户收到的是过期很久的旧闻。
   - 恢复检测是自失效的：token-state.json 的 expired_cycle 按"收件箱里最新
     context_token 的时间戳"存；当前 token 与该过期周期相同时直接跳过 HTTP
     调用，token 一变（用户发了新消息）就自动试推，成功即恢复。无需探活、
     无需人工干预。
   - 历史遗留：drain_outbox / check_token_alert / ack_token_alert 保留供手动
     诊断用，但常驻流程已不再调用；早期的续命提醒与过期告警分层治理已退役。

所有默认路径 / 账号 / 窗口来自 config。
"""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
import subprocess
import sys
import threading
import time

import config

SHANGHAI = timezone(timedelta(hours=8))

DRAIN_MAX_SEQUENTIAL = 3
DRAIN_FRESH_HOURS = 12.0
DRAIN_MAX_ATTEMPTS = 5
PUSH_TIMEOUT_SECS = config.PUSH_TIMEOUT_SECS
SUMMARY_MAX_CHARS = 1800


def fmt_ts(epoch=None):
    if epoch is None:
        dt = datetime.now(SHANGHAI)
    else:
        dt = datetime.fromtimestamp(epoch, SHANGHAI)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def parse_iso_utc(ts_str):
    """解析 ISO-8601 时间字符串为 UTC epoch 秒；失败返回 None。"""
    if not ts_str or not isinstance(ts_str, str):
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def parse_entry_epoch(entry):
    """获取 outbox 条目的产生时间（优先 created_at，回退 decided_at）。"""
    ep = parse_iso_utc(entry.get("created_at"))
    if ep is not None:
        return ep
    dec_at = entry.get("decided_at")
    if dec_at and isinstance(dec_at, str):
        try:
            dt = datetime.strptime(dec_at.strip(), "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=SHANGHAI
            )
            return dt.timestamp()
        except ValueError:
            return None
    return None


@contextmanager
def _file_lock(lock_path, blocking=True):
    os.makedirs(os.path.dirname(os.path.abspath(lock_path)), exist_ok=True)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o660)
    try:
        flags = fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, flags)
        yield True
    except BlockingIOError:
        yield False
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(fd)


def atomic_write_json(path, obj):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)


def atomic_write_jsonl(path, entries):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        for e in entries:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    os.replace(tmp, path)


def outbox_path_for(state_dir=config.WECHAT_STATE_DIR):
    return os.path.join(state_dir, "outbox.jsonl")


def token_state_path_for(state_dir=config.WECHAT_STATE_DIR):
    return os.path.join(state_dir, "token-state.json")


# ---------------------------------------------------------------- inbox token 查询

def latest_token_info(inbox_path=None, account=config.WECHAT_ACCOUNT):
    """从收件箱取该账号最新一条含 context_token 消息的 (timestamp_str, epoch)。"""
    p = inbox_path or config.WECHAT_INBOX
    if not os.path.exists(p):
        return None, None
    best_ts = None
    best_ep = None
    try:
        with open(p, encoding="utf-8", errors="replace") as f:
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
                ts = e.get("timestamp", "")
                ep = parse_iso_utc(ts) if ts else None
                if ep is not None and (best_ep is None or ep > best_ep):
                    best_ep, best_ts = ep, ts
    except OSError:
        return None, None
    if best_ts is None:
        return None, None
    return best_ts, parse_iso_utc(best_ts)


# ---------------------------------------------------------------- token-state 读写

def _default_token_state():
    return {
        "expired_cycle": None,
        "expired_at": None,
        "expired_alerted_cycle": None,
        "expired_alerted_at": None,
    }


def load_token_state(state_dir=config.WECHAT_STATE_DIR):
    path = token_state_path_for(state_dir)
    st = _default_token_state()
    if not os.path.exists(path):
        return st
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            st.update(data)
    except (OSError, ValueError):
        pass
    return st


def update_token_state(state_dir, fn):
    """在文件锁保护下读-改-写 token-state.json，返回最新状态 dict。"""
    path = token_state_path_for(state_dir)
    lock_path = path + ".lock"
    with _file_lock(lock_path, blocking=True):
        st = load_token_state(state_dir)
        fn(st)
        atomic_write_json(path, st)
        return st


# ---------------------------------------------------------------- outbox 读写

def _read_outbox_unlocked(path):
    entries = []
    if not os.path.exists(path):
        return entries
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entries.append(json.loads(line))
            except ValueError:
                continue
    return entries


def read_outbox(state_dir=config.WECHAT_STATE_DIR):
    path = outbox_path_for(state_dir)
    with _file_lock(path + ".lock", blocking=True):
        return _read_outbox_unlocked(path)


def count_pending(state_dir=config.WECHAT_STATE_DIR):
    return sum(
        1 for e in read_outbox(state_dir)
        if e.get("status") == "pending_token_refresh"
    )


def append_outbox_idempotent(state_dir, record):
    """带锁幂等追加一条 outbox 记录；若 (session_id, seq) 已存在则跳过，返回是否写入。"""
    path = outbox_path_for(state_dir)
    key = (record.get("session_id"), record.get("seq"))
    with _file_lock(path + ".lock", blocking=True):
        existing = _read_outbox_unlocked(path)
        for e in existing:
            if (e.get("session_id"), e.get("seq")) == key:
                return False
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
        return True


def _text_args(text):
    """长文本走临时文件，避免 argv 长度上限。"""
    if len(text.encode()) < 50000:
        return ["--text", text]
    import tempfile
    fd, path = tempfile.mkstemp(suffix=".txt")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    return ["--text-file", path]


# ---------------------------------------------------------------- 推送出口调用

def invoke_wechat_push(text, account=config.WECHAT_ACCOUNT, push_script=None):
    """调用推送出口脚本发送消息。

    返回 (status, detail):
        ("sent", "PUSH_OK")
        ("pending_token_refresh", "TOKEN_EXPIRED" | "NO_TOKEN")
        ("failed", "<原因>")
    """
    script = str(push_script or config.WECHAT_PUSH_SCRIPT)
    cmd = [sys.executable, script, "--account", account] + _text_args(text)
    try:
        r = subprocess.run(
            cmd, capture_output=True, text=True, timeout=PUSH_TIMEOUT_SECS
        )
    except subprocess.TimeoutExpired:
        return "failed", f"timeout({PUSH_TIMEOUT_SECS}s)"
    except OSError as e:
        return "failed", f"exec_error: {e}"

    out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
    if "PUSH_PAUSED" in out:
        return "skipped", "WECHAT_PAUSED"
    if r.returncode == 0 and "PUSH_OK" in out:
        return "sent", "PUSH_OK"
    if r.returncode == 2:
        return "pending_token_refresh", "NO_TOKEN"
    if r.returncode == 3 and "TOKEN_EXPIRED" in out:
        return "pending_token_refresh", "TOKEN_EXPIRED"
    return "failed", f"rc={r.returncode}: {out[:200]}"


def invoke_feishu_push(text):
    """主动消息同步推飞书。

    与微信 token 状态无关，失败只记录、不影响微信侧判定。
    """
    if config.FEISHU_PAUSED_FLAG.exists():
        return "skipped", "FEISHU_PAUSED"
    script = str(config.FEISHU_PUSH_SCRIPT)
    try:
        r = subprocess.run(
            [sys.executable, script] + _text_args(text),
            capture_output=True, text=True, timeout=PUSH_TIMEOUT_SECS,
        )
    except subprocess.TimeoutExpired:
        return "failed", f"timeout({PUSH_TIMEOUT_SECS}s)"
    except OSError as e:
        return "failed", f"exec_error: {e}"
    out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
    if "PUSH_PAUSED" in out:
        return "skipped", "FEISHU_PAUSED"
    if r.returncode == 0 and "PUSH_OK" in out:
        return "sent", "PUSH_OK"
    return "failed", f"rc={r.returncode}: {out[:200]}"


# ---------------------------------------------------------------- 实时推送


def push_live_entry(
    dec,
    state_dir=config.WECHAT_STATE_DIR,
    account=config.WECHAT_ACCOUNT,
    push_script=None,
    inbox_path=None,
    now_epoch=None,
):
    """对单条 PUSH 判定执行真推，并幂等写入 outbox.jsonl。

    过期策略：过期时段的消息直接丢弃，不积压、不补推。恢复检测是自失效的：
    expired_cycle 按 token_ts 存；当前 token 与过期周期相同时直接跳过 HTTP
    调用，token 一变（用户发了新消息）就自动试推，成功即恢复。
    """
    now = time.time() if now_epoch is None else now_epoch
    # 飞书同步推送：只有主动消息才推；微信来信的回复（weixin-reply）不推飞书。
    # 该判断不受微信 token 过期丢弃策略影响。
    # 飞书与微信并行发送：飞书慢/卡不能挡住微信，飞书失败也不改微信状态。
    _feishu_result = {}

    def _feishu_worker():
        try:
            _feishu_result["v"] = invoke_feishu_push(dec["text_cleaned"])
        except Exception as e:
            _feishu_result["v"] = ("failed", f"feishu worker exception: {e}")

    _feishu_thread = None
    trigger_kind = (dec.get("trigger") or {}).get("kind")
    if dec.get("reason") == "weixin-reply" or trigger_kind in ("proactive_weixin", "proactive_feishu"):
        feishu_status, feishu_detail = "skipped", "weixin-reply"
    else:
        _feishu_thread = threading.Thread(target=_feishu_worker, daemon=True)
        _feishu_thread.start()

    def _join_feishu():
        if _feishu_thread is None:
            return feishu_status, feishu_detail
        _feishu_thread.join(timeout=70)
        return _feishu_result.get("v", ("failed", "feishu thread timeout"))

    token_ts, _token_epoch = latest_token_info(inbox_path=inbox_path, account=account)
    tstate = load_token_state(state_dir)
    cycle_id = token_ts or "NO_TOKEN"

    # 自失效检查：当前 token 就是已知过期的那个 → 不发 HTTP，直接记丢弃。
    # token 已换（用户发了新消息）时 cycle_id 不同，自动走试推恢复。
    if tstate.get("expired_cycle") == cycle_id:
        feishu_status, feishu_detail = _join_feishu()
        record = {
            "session_id": dec["session_id"],
            "seq": dec["seq"],
            "created_at": dec.get("created_at", ""),
            "trigger": dec.get("trigger"),
            "text": dec["text_cleaned"],
            "decided_at": fmt_ts(now),
            "mode": "live",
            "status": "dropped_token_expired",
            "pushed_at": None,
            "token_ts": token_ts,
            "error": f"token_expired_skip:{cycle_id}",
            "feishu_status": feishu_status,
            "feishu_detail": feishu_detail,
            "attempts": 1,
        }
        append_outbox_idempotent(state_dir, record)
        return record

    status, detail = invoke_wechat_push(
        dec["text_cleaned"], account=account, push_script=push_script
    )

    # 更新 token-state.json（过期 marker：记下哪个 token 被证实过期）
    if status == "sent":
        def _on_sent(st):
            # 推送成功说明当前 token 有效，清理残留过期标记
            if st.get("expired_cycle") is not None:
                st["expired_cycle"] = None
                st["expired_at"] = None
        update_token_state(state_dir, _on_sent)
    elif status == "pending_token_refresh":
        def _on_expired(st):
            if st.get("expired_cycle") != cycle_id:
                st["expired_cycle"] = cycle_id
                st["expired_at"] = fmt_ts(now)
        update_token_state(state_dir, _on_expired)

    feishu_status, feishu_detail = _join_feishu()
    record = {
        "session_id": dec["session_id"],
        "seq": dec["seq"],
        "created_at": dec.get("created_at", ""),
        "trigger": dec.get("trigger"),
        "text": dec["text_cleaned"],
        "decided_at": fmt_ts(now),
        "mode": "live",
        # 过期 = 丢弃（不进 pending、不补推）；failed 才是真故障，健康检查关注
        "status": "dropped_token_expired" if status == "pending_token_refresh" else status,
        "pushed_at": fmt_ts(now) if status == "sent" else None,
        "token_ts": token_ts,
        "error": None if status == "sent" else detail,
        "feishu_status": feishu_status,
        "feishu_detail": feishu_detail,
        "attempts": 1,
    }
    append_outbox_idempotent(state_dir, record)
    return record


# ---------------------------------------------------------------- 过期告警检查与确认（已退役，手动诊断用）

def check_token_alert(state_dir=config.WECHAT_STATE_DIR, inbox_path=None,
                      account=config.WECHAT_ACCOUNT):
    """手动诊断用：若处于未告警的过期周期，返回一行 TOKEN_EXPIRED_ALERT 文本，否则 None。"""
    st = load_token_state(state_dir)
    exp_cycle = st.get("expired_cycle")
    if not exp_cycle:
        return None

    token_ts, _ = latest_token_info(inbox_path=inbox_path, account=account)
    pending_n = count_pending(state_dir)

    # 若新 token 已到达且无积压，自动清除过期标记
    if token_ts and token_ts != exp_cycle and pending_n == 0:
        def _clear(s):
            if s.get("expired_cycle") == exp_cycle:
                s["expired_cycle"] = None
                s["expired_at"] = None
        update_token_state(state_dir, _clear)
        return None

    # 同一过期周期已提醒过，不重复告警
    if st.get("expired_alerted_cycle") == exp_cycle:
        return None

    watcher = os.path.join(str(config.SCRIPT_DIR), "transcript_watcher.py")
    return (
        f"TOKEN_EXPIRED_ALERT: 微信推送令牌已过期（cycle={exp_cycle}），"
        f"过期时段消息按策略丢弃（当前积压 {pending_n} 条，正常为 0）；"
        f"提醒后请执行: python3 {watcher} --ack-token-alert"
    )


def ack_token_alert(state_dir=config.WECHAT_STATE_DIR, now_epoch=None):
    """主流程在主聊提醒完用户后调用，把当前过期周期标记为已提醒。"""
    now = time.time() if now_epoch is None else now_epoch

    def _ack(st):
        exp = st.get("expired_cycle")
        if exp:
            st["expired_alerted_cycle"] = exp
            st["expired_alerted_at"] = fmt_ts(now)
    return update_token_state(state_dir, _ack)


# ---------------------------------------------------------------- 自动补推 drain（已退役，保留供手动/测试调用）

def format_drain_summary(entries, now_epoch=None):
    """[DEPRECATED：过期改丢弃，不再补推；保留供手动调用]
    把多条或超期积压消息合并成一条简要汇总。"""
    now = time.time() if now_epoch is None else now_epoch
    n = len(entries)
    per_item_limit = 180 if n <= 3 else max(60, min(120, (SUMMARY_MAX_CHARS - 200) // max(1, n)))
    lines = [f"微信推送令牌已续期，以下 {n} 条积压通知合并补发："]
    for idx, e in enumerate(entries, 1):
        ep = parse_entry_epoch(e)
        if ep is not None:
            t_label = datetime.fromtimestamp(ep, SHANGHAI).strftime("%m-%d %H:%M")
            stale_tag = "[超12h]" if (now - ep) > DRAIN_FRESH_HOURS * 3600 else ""
        else:
            t_label = (e.get("decided_at") or "")[5:16] or "未知时间"
            stale_tag = ""
        trig = e.get("trigger") or {}
        src = trig.get("job_id") or trig.get("kind") or ""
        src_part = f"({src}) " if src else ""
        body = " ".join((e.get("text") or "").split())
        if len(body) > per_item_limit:
            body = body[: per_item_limit - 1] + "…"
        lines.append(f"{idx}. [{t_label}]{stale_tag} {src_part}{body}")
    lines.append("（完整内容见主聊记录）")
    text = "\n".join(lines)
    if len(text) > SUMMARY_MAX_CHARS + 200:
        text = text[: SUMMARY_MAX_CHARS + 180] + "…\n（完整内容见主聊记录）"
    return text


def drain_outbox(
    state_dir=config.WECHAT_STATE_DIR,
    account=config.WECHAT_ACCOUNT,
    push_script=None,
    inbox_path=None,
    now_epoch=None,
):
    """[DEPRECATED：常驻流程不再调用（过期改丢弃）；保留供手动/测试调用]

    收到新微信消息拿到新 token 后，消费 outbox.jsonl 里的
    pending_token_refresh 条目。

    规则：
    - 仅对默认账号触发。
    - 积压 <=3 条且全部在 12h 内：按序逐条补发。
    - 积压 >3 条或存在 >12h 条目：合并为一条简要汇总发出。
    - 补推成功标为 sent；若又遇 ret=-2 / NO_TOKEN，保留 pending_token_refresh 不丢。
    """
    if account != config.WECHAT_ACCOUNT:
        return {"mode": "ignored_account", "drained": 0, "remaining": 0}

    drain_lock = os.path.join(state_dir, "outbox-drain.lock")
    with _file_lock(drain_lock, blocking=False) as acquired:
        if not acquired:
            return {"mode": "busy", "drained": 0, "remaining": -1}

        now = time.time() if now_epoch is None else now_epoch
        current_token_ts, _ = latest_token_info(inbox_path=inbox_path, account=account)
        path = outbox_path_for(state_dir)

        with _file_lock(path + ".lock", blocking=True):
            entries = _read_outbox_unlocked(path)
        pending = [e for e in entries if e.get("status") == "pending_token_refresh"]

        if not pending:
            # 无积压，但有新 token 到来时顺手清理旧的过期标记
            if current_token_ts:
                def _clear_if_refreshed(st):
                    if st.get("expired_cycle") and st.get("expired_cycle") != current_token_ts:
                        st["expired_cycle"] = None
                        st["expired_at"] = None
                update_token_state(state_dir, _clear_if_refreshed)
            return {"mode": "noop", "drained": 0, "remaining": 0}

        # 判断是否全部在 12h 内
        all_fresh = True
        for e in pending:
            ep = parse_entry_epoch(e)
            if ep is None or (now - ep) > DRAIN_FRESH_HOURS * 3600:
                all_fresh = False
                break

        updates = {}  # (session_id, seq) -> dict of updated fields
        drained_count = 0
        last_error = None
        hit_token_expired = False

        if len(pending) <= DRAIN_MAX_SEQUENTIAL and all_fresh:
            mode = "sequential"
            for e in pending:
                key = (e.get("session_id"), e.get("seq"))
                attempts = int(e.get("attempts") or 0) + 1
                st_out, detail = invoke_wechat_push(
                    e.get("text", ""), account=account, push_script=push_script
                )
                if st_out == "sent":
                    drained_count += 1
                    updates[key] = {
                        "status": "sent",
                        "pushed_at": fmt_ts(now),
                        "drained_at": fmt_ts(now),
                        "drain_mode": "sequential",
                        "token_ts": current_token_ts,
                        "error": None,
                        "attempts": attempts,
                    }
                elif st_out == "pending_token_refresh":
                    hit_token_expired = True
                    last_error = detail
                    updates[key] = {
                        "status": "pending_token_refresh",
                        "error": detail,
                        "attempts": attempts,
                    }
                    break  # token 又失效，停止后续发送，保留剩余 pending
                else:
                    last_error = detail
                    new_status = "failed" if attempts >= DRAIN_MAX_ATTEMPTS else "pending_token_refresh"
                    updates[key] = {
                        "status": new_status,
                        "error": detail,
                        "attempts": attempts,
                    }
                    break
        else:
            mode = "summary"
            summary_text = format_drain_summary(pending, now_epoch=now)
            st_out, detail = invoke_wechat_push(
                summary_text, account=account, push_script=push_script
            )
            for e in pending:
                key = (e.get("session_id"), e.get("seq"))
                attempts = int(e.get("attempts") or 0) + 1
                if st_out == "sent":
                    updates[key] = {
                        "status": "sent",
                        "pushed_at": fmt_ts(now),
                        "drained_at": fmt_ts(now),
                        "drain_mode": "summary",
                        "token_ts": current_token_ts,
                        "error": None,
                        "attempts": attempts,
                    }
                elif st_out == "pending_token_refresh":
                    updates[key] = {
                        "status": "pending_token_refresh",
                        "error": detail,
                        "attempts": attempts,
                    }
                else:
                    new_status = "failed" if attempts >= DRAIN_MAX_ATTEMPTS else "pending_token_refresh"
                    updates[key] = {
                        "status": new_status,
                        "error": detail,
                        "attempts": attempts,
                    }
            if st_out == "sent":
                drained_count = len(pending)
            elif st_out == "pending_token_refresh":
                hit_token_expired = True
                last_error = detail
            else:
                last_error = detail

        # 加锁重读最新 outbox（保留 drain 期间 watcher 新追加的条目），原子写回
        remaining = 0
        if updates:
            with _file_lock(path + ".lock", blocking=True):
                latest_entries = _read_outbox_unlocked(path)
                for e in latest_entries:
                    k = (e.get("session_id"), e.get("seq"))
                    if k in updates:
                        e.update(updates[k])
                    if e.get("status") == "pending_token_refresh":
                        remaining += 1
                atomic_write_jsonl(path, latest_entries)
        else:
            remaining = len(pending)

        # 更新 token-state.json
        if hit_token_expired:
            cycle_id = current_token_ts or "NO_TOKEN"

            def _mark_exp(st):
                if st.get("expired_cycle") != cycle_id:
                    st["expired_cycle"] = cycle_id
                    st["expired_at"] = fmt_ts(now)
            update_token_state(state_dir, _mark_exp)
        elif remaining == 0:
            def _clear_exp(st):
                st["expired_cycle"] = None
                st["expired_at"] = None
            update_token_state(state_dir, _clear_exp)

        return {
            "mode": mode,
            "drained": drained_count,
            "remaining": remaining,
            "error": last_error,
        }
