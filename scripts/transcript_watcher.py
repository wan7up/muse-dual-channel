#!/usr/bin/env python3
"""主会话 transcript 增量监听 —— 参数化脱敏参考实现。

把主 agent 发到主聊的「主动消息」同步推送到微信 / 飞书。做法是监听主会话
transcript jsonl，按本轮触发源（turn trigger）判定每条 assistant 消息是主动
通知（PUSH）还是用户对话回复（SKIP），清洗后交给 outbox_lib 推送。

为什么按触发源判定而不是按内容
------------------------------
主聊里既有用户对话，也有 cron / 后台任务 / 主动 handoff 产生的通知。只有后者
应该外推到微信；把用户的问答回复也推出去会打扰且泄露上下文。触发源未知时
fail-closed 判 SKIP（宁可漏推，不可误推），未知 source 记入 status 供健康检查
探测格式漂移。

当前支持：
    --dry-run  只记录判定、写 outbox-dryrun.jsonl，绝不调用推送
    --live     真推模式：写 outbox.jsonl，过期即丢弃 + 自失效过期状态（见 outbox_lib）
    --replay   离线回放验证

用法：
    transcript_watcher.py --live                          # 常驻监听（真推）
    transcript_watcher.py --dry-run                       # 常驻监听（dry-run）
    transcript_watcher.py --replay --last-assistant 500   # 离线回放最近 N 条 assistant 消息
    transcript_watcher.py --replay --since-seq 40000      # 离线回放某个 seq 之后
    transcript_watcher.py --check-token-alert             # 检查是否有未告警的 token 过期周期
    transcript_watcher.py --ack-token-alert               # 标记当前 token 过期周期已提醒

状态文件（默认都在 config.WECHAT_STATE_DIR，可用 --state-dir 覆盖）：
    cursor.json          读取游标 + 触发源状态（VM 替换不丢）
    watcher-status.json  运行状态（供健康检查自检）
    outbox-dryrun.jsonl  dry-run 判定为 PUSH 的条目（(session_id, seq) 幂等）
    outbox.jsonl         正式 outbox（含 sent/dropped_token_expired/failed 状态）
    token-state.json     过期周期 marker（自失效恢复用）

transcript 格式（不同 runtime 略有差异，按需调整 KNOWN_SOURCES / 触发源正则）：
    每行 {"type": "item", "seq": N, "source": "<来源>", "item": {...},
          "created_at": "<ISO UTC>", "row_created_at": <epoch 秒>}
    - assistant 消息：source="runtime", item.type="message", item.role="assistant"
    - 用户消息：source="runtime", item.type="message"|"message_parts", role="user"
    - cron 交接：source="scheduler.cron", item.role="developer"，文本含 job_id:
    - proactive 交接：source="runtime.proactive_worker_handoff"，微信/飞书来信含
      "hook_id: weixin-inbox" / "hook_id: feishu-inbox"
    - 其余 source（skill_invalidation、tool_guidance、self_improvement 等）是
      轮次内系统注入，不改变触发源状态。
"""

import argparse
import fcntl
import glob
import json
import os
import re
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402
import outbox_lib  # noqa: E402

POLL_INTERVAL = config.WATCHER_POLL_INTERVAL        # 秒：live tail 轮询间隔
STATUS_EVERY_SECS = config.WATCHER_STATUS_EVERY     # 秒：状态文件刷新间隔
STATS_EVERY_SECS = 3600                             # 秒：日志里打一条统计行
STALE_JSONL_HOURS = config.WATCHER_STALE_HOURS      # jsonl 超过这么久无更新 → 自检告警
TAIL_SCAN_LINES = config.WATCHER_TAIL_SCAN_LINES    # 启动时回扫最近这么多行恢复触发源

SHANGHAI = timezone(timedelta(hours=8))

# 全量扫描见过的 source；不在此集合里的 source 会被记入 status 的
# unknown_sources，供健康检查告警（格式漂移探测）。
KNOWN_SOURCES = {
    "runtime",
    "scheduler.cron",
    "runtime.subagent_progress",
    "runtime.background_exec",
    "runtime.self_improvement",
    "runtime.tool_guidance",
    "runtime.merge_notice",
    "runtime.inference_retry_notice",  # 运行时内部重试提醒，不改变触发源（2026-12-14 实测）
    "runtime.skill_invalidation",
    "runtime.injected_context_change",
    "runtime.proactive_worker_handoff",
    "runtime.subagent_monitor",
    "runtime.todo_continuation",
    "runtime.monitoring",
    "runtime.worker_input_request",
    "runtime.todo_snapshot",
    "runtime.browser_credential_captured",
    "runtime.side_chat_main",
    "runtime.cancellation",
    "runtime.response_verification",
    "runtime.dev_notice",
    "runtime.onboarding",
    "runtime.artifact_share_state",
    "runtime.voice_companion_context",
    "runtime.chats",
    "runtime.voice_s2s_record.call_end",
    "shopping.purchase",  # 购物下单流程产生的 transcript source
    None,                 # session_header / compaction_checkpoint 行没有 source
}

JOB_ID_RE = re.compile(r"job_id:\s*([A-Za-z0-9_.\-]+)")
HOOK_ID_RE = re.compile(r"hook_id:\s*([A-Za-z0-9_.\-]+)")
WIDGET_RE = re.compile(r"\[\[" + re.escape(config.WIDGET_MARKER) + r":[^\]]*\]\]")
MD_LINK_RE = re.compile(r"\[([^\]]+)\]\((https?://[^)\s]+)\)")


def now_shanghai():
    return datetime.now(SHANGHAI)


def fmt_ts(dt=None):
    return (dt or now_shanghai()).strftime("%Y-%m-%d %H:%M:%S")


def log(msg):
    print(f"[{fmt_ts()}] {msg}", flush=True)


def atomic_write_json(path, obj):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)


# ---------------------------------------------------------------- session 定位

def resolve_session(transcript_path=None):
    """解析目标 transcript：指定路径时直接用（供离线/合成测试），否则自动发现主会话。"""
    if transcript_path:
        abs_path = os.path.abspath(transcript_path)
        if not os.path.exists(abs_path):
            raise RuntimeError(f"指定的 transcript 不存在: {abs_path}")
        base = os.path.basename(abs_path)
        session_id = base[:-len(".jsonl")] if base.endswith(".jsonl") else base
        return session_id, abs_path
    return discover_session()


def discover_session():
    """自动定位主会话 transcript（不硬编码任何 session id）。

    启发式：在 config.TRANSCRIPT_GLOB 匹配到的文件里，最大的那个就是主会话
    （主会话通常远大于子会话）。若最大文件超过 STALE_JSONL_HOURS 未更新，改选
    最近更新的文件，并记警告。随后用同目录的 sessions.json 核对
    transcript_path 是否一致。返回 (session_id, jsonl_path)。
    """
    pattern = config.TRANSCRIPT_GLOB
    cands = []
    for p in glob.glob(pattern):
        try:
            st = os.stat(p)
        except OSError:
            continue
        cands.append((st.st_size, st.st_mtime, p))
    if not cands:
        raise RuntimeError(f"在 {pattern} 下没找到任何 transcript")
    cands.sort(reverse=True)  # 按 size 降序
    size, mtime, path = cands[0]
    now = time.time()
    if now - mtime > STALE_JSONL_HOURS * 3600:
        # 最大文件已 stale：改选最近更新的
        cands.sort(key=lambda c: c[1], reverse=True)
        _size2, _mtime2, path2 = cands[0]
        log(f"WARN: 最大 transcript {os.path.basename(path)} 已 "
            f"{(now - mtime) / 3600:.1f}h 未更新，改用最近更新的 "
            f"{os.path.basename(path2)}")
        size, mtime, path = cands[0]
    session_id = os.path.basename(path)[:-len(".jsonl")]
    # 用 sessions.json 核对（只解析这一份，不扫全部 agent 目录）
    sj_path = os.path.join(os.path.dirname(path), "sessions.json")
    try:
        with open(sj_path, encoding="utf-8") as f:
            sj = json.load(f)
        for s in sj.get("sessions", []):
            if s.get("session_id") == session_id:
                tp = s.get("transcript_path", "")
                if tp and not path.endswith(tp):
                    log(f"WARN: sessions.json 的 transcript_path 与实测路径不一致: {tp}")
                break
    except (OSError, ValueError) as e:
        log(f"WARN: 读 {sj_path} 失败 ({e})，仍用实测最大的 transcript")
    return session_id, path


# ---------------------------------------------------------------- 文本清洗

def clean_text(text):
    """把主聊终稿清洗成适合微信的纯文本（与 wechat_push.py 的约定一致）。"""
    t = text.replace("<message_break/>", "\n\n")
    t = WIDGET_RE.sub("", t)                        # widget embed token 去掉
    t = re.sub(r"【[^】]*】", "", t)                 # 引用标记不进微信
    t = MD_LINK_RE.sub(r"\1 \2", t)                 # [文本](URL) → 文本 URL
    t = t.replace("**", "").replace("__", "")        # markdown 粗体
    lines = []
    for ln in t.split("\n"):
        ln = re.sub(r"^#{1,6}\s+", "", ln)           # 标题符号
        lines.append(ln)
    t = "\n".join(lines)
    t = re.sub(r"\n{3,}", "\n\n", t)
    return t.strip()


# ---------------------------------------------------------------- 判定逻辑

# trigger kind → 是否主动消息（PUSH）
# background_exec / subagent_progress 列为可选，默认 SKIP（记为 SKIP-OPT，
# 供回放报告量化，之后可由用户决定是否开启）。
# proactive_weixin 补入 PUSH：微信来信触发的轮次，assistant 回复就是回微信的，
# 漏在 PUSH 外会导致依赖人工回推、容易漏推。
PUSH_TRIGGERS = {"cron", "proactive_other", "proactive_weixin"}  # monitoring 是用户在 App 里的动作，不推


def trigger_from_line(src, item):
    """若该行是新一轮的触发输入，返回 trigger dict，否则返回 None。

    只有下列来源会重置触发源；其余所有行（thinking、function_call、系统注入
    的 developer 消息等）都不改变触发源状态。
    """
    itype = item.get("type")
    role = item.get("role")
    text = item.get("text", "") or ""
    if src == "scheduler.cron" and itype == "message":
        m = JOB_ID_RE.search(text)
        return {"kind": "cron", "job_id": m.group(1) if m else None}
    # proactive 交接两种 source：self_improvement 任务名以 proactive 开头；
    # hook 只有 weixin/feishu/browser 三种。
    if src == "runtime.self_improvement" and itype == "message":
        m = JOB_ID_RE.search(text)
        job = m.group(1) if m else None
        if job and job.startswith("proactive"):
            return {"kind": "proactive_other", "job_id": job}
        return {"kind": "unknown_handoff", "job_id": job}  # fail-closed
    if src == "runtime.proactive_worker_handoff" and itype == "message":
        head = text[:200]
        m = HOOK_ID_RE.search(head)
        hook = m.group(1) if m else None
        if hook == "weixin-inbox":
            return {"kind": "proactive_weixin", "job_id": None}
        if hook == "feishu-inbox":
            return {"kind": "proactive_feishu", "job_id": "feishu-inbox"}
        if text.startswith("BROWSER TASK"):
            return {"kind": "proactive_other", "job_id": "browser_task"}
        return {"kind": "unknown_handoff", "job_id": hook}  # 未知 hook 不推
    if src == "runtime" and itype in ("message", "message_parts") and role == "user":
        return {"kind": "user", "job_id": None}
    # 用户在 App 里的动作类 source：置 user，防沿用陈旧主动触发源误推
    if src in ("runtime.merge_notice", "runtime.cancellation",
               "runtime.browser_credential_captured", "runtime.onboarding",
               "runtime.artifact_share_state", "runtime.side_chat_main",
               "shopping.purchase") and itype == "message":
        return {"kind": "user", "job_id": None}
    # continuation 类（background_exec/subagent_progress）不重置触发源，继承源头：
    # cron/proactive 发起的最终结果照常 PUSH，用户发起的仍 SKIP。
    return None


def assistant_text(item):
    """提取 assistant 消息文本（message 或 message_parts 两种形态）。"""
    if item.get("type") == "message":
        return item.get("text", "") or ""
    if item.get("type") == "message_parts":
        parts = []
        for p in item.get("parts", []) or []:
            if p.get("type") == "text":
                parts.append(p.get("text", ""))
        return "\n".join(parts)
    return ""


def classify(trigger, raw_text):
    """判定一条 assistant 消息。返回 (decision, reason, cleaned_text)。

    decision: PUSH / SKIP / SKIP-OPT
    触发源未知时 fail-closed 判 SKIP（宁可漏推，不可误推）。
    """
    stripped = raw_text.lstrip()
    kind = trigger["kind"] if trigger else None
    # 回微信的回复：主聊里回微信来信固定写成「用户：<问句> muse：<正文>」，
    # 这就是一条待推的微信回复，不是回显。触发源可能是 proactive_weixin，也
    # 可能被中途插进来的 cron 交接冲掉，所以按格式判定、不依赖触发源；只抽
    # muse：之后的正文推回微信。旧规则把它当回显跳过，会漏掉回复。
    if stripped.startswith("用户：") and kind != "user":  # 用户轮引用聊天记录不推
        m = re.search(r"(?m)^muse：\s*", raw_text)
        if m:
            cleaned = clean_text(raw_text[m.end():])
            if not cleaned:
                return "SKIP", "empty-after-clean", ""
            return "PUSH", "weixin-reply", cleaned
    # 微信回显双保险：其余以 muse：开头的文本视为已在微信回过，绝不重推
    if stripped.startswith("muse："):
        return "SKIP", "weixin-echo-text", ""
    # 飞书来信的回复：主 agent 已用飞书出口推回，不推微信、也不重复推飞书。
    # 按格式判定，防 cron 插队冲掉触发源。
    if re.match(r"用户[（(]飞书[)）]", stripped):
        return "SKIP", "feishu-reply", ""
    cleaned = clean_text(raw_text)
    if not cleaned:
        return "SKIP", "empty-after-clean", ""
    if trigger is None:
        return "SKIP", "unknown-trigger", cleaned
    if kind in PUSH_TRIGGERS:
        return "PUSH", f"trigger={kind}" + (
            f"/{trigger['job_id']}" if trigger.get("job_id") else ""), cleaned
    if kind in ("background_exec", "subagent_progress"):
        return "SKIP-OPT", f"trigger={kind}(optional,default-skip)", cleaned
    return "SKIP", f"trigger={kind}", cleaned


# ---------------------------------------------------------------- 状态

class State:
    def __init__(self, session_id, path):
        self.session_id = session_id
        self.path = path
        self.offset = 0
        self.last_seq = None
        self.trigger = None          # {"kind","seq","job_id"}
        self.counts = {"PUSH": 0, "SKIP": 0, "SKIP-OPT": 0}
        self.parse_errors = 0
        self.unknown_sources = {}    # source -> count
        self.started_at = fmt_ts()
        self.last_decision_at = None
        self.last_poll_at = None

    def to_cursor(self):
        return {
            "session_id": self.session_id,
            "path": self.path,
            "offset": self.offset,
            "last_seq": self.last_seq,
            "trigger": self.trigger,
            "counts": self.counts,
            "parse_errors": self.parse_errors,
            "unknown_sources": self.unknown_sources,
            "updated_at": fmt_ts(),
        }

    @classmethod
    def from_cursor(cls, cur):
        st = cls(cur["session_id"], cur["path"])
        st.offset = cur.get("offset", 0)
        st.last_seq = cur.get("last_seq")
        st.trigger = cur.get("trigger")
        st.counts = cur.get("counts", st.counts)
        st.parse_errors = cur.get("parse_errors", 0)
        st.unknown_sources = cur.get("unknown_sources", {})
        return st

    def to_status(self, mode, state_dir=None):
        try:
            mtime = os.path.getmtime(self.path)
            size = os.path.getsize(self.path)
        except OSError:
            mtime, size = 0, 0
        stale = (time.time() - mtime) > STALE_JSONL_HOURS * 3600 if mtime else True
        st = {
            "mode": mode,
            "session_id": self.session_id,
            "transcript": self.path,
            "started_at": self.started_at,
            "last_poll_at": self.last_poll_at,
            "last_seq": self.last_seq,
            "last_decision_at": self.last_decision_at,
            "jsonl_mtime": datetime.fromtimestamp(mtime, SHANGHAI).strftime(
                "%Y-%m-%d %H:%M:%S") if mtime else None,
            "jsonl_size": size,
            "jsonl_stale_24h": stale,
            "parse_errors": self.parse_errors,
            "unknown_sources": self.unknown_sources,
            "counts": self.counts,
            "trigger": self.trigger,
        }
        if mode == "live" and state_dir:
            st["outbox_pending"] = outbox_lib.count_pending(state_dir)
        return st


def process_line(line, state, emit):
    """处理 transcript 的一行。

    始终更新触发源状态与 last_seq；emit=True 时对 assistant 消息做判定并返回
    decision dict，否则只更新状态、返回 None。
    """
    try:
        d = json.loads(line)
    except ValueError:
        state.parse_errors += 1
        log(f"WARN: JSON 解析失败（累计 {state.parse_errors} 次）: {line[:120]!r}")
        return None
    if d.get("type") != "item":
        return None  # session_header / compaction_checkpoint
    seq = d.get("seq")
    stale = seq is not None and state.last_seq is not None and seq <= state.last_seq
    if seq is not None:
        state.last_seq = seq if state.last_seq is None else max(state.last_seq, seq)
    src = d.get("source")
    item = d.get("item") or {}
    if src not in KNOWN_SOURCES:
        state.unknown_sources[src] = state.unknown_sources.get(src, 0) + 1
        log(f"WARN: 未知 source 类型: {src!r} (seq={seq})")
        # fail-closed：未知 source 的消息不沿用旧触发源
        if item.get("type") in ("message", "message_parts") and item.get("role") in ("developer", "user"):
            state.trigger = None
    trig = trigger_from_line(src, item)
    if trig is not None:
        trig["seq"] = seq
        state.trigger = trig
        # 记录本轮所有触发种类
        if not hasattr(state, "turn_kinds"):
            state.turn_kinds = set()
        state.turn_kinds.add(trig["kind"])
    if src != "runtime" and item.get("role") == "assistant" and item.get("type") in ("message", "message_parts"):
        state.unknown_sources[f"assistant:{src}"] = state.unknown_sources.get(f"assistant:{src}", 0) + 1
    # 只判定 source=runtime 的 assistant 消息（真正发到主聊的）
    if (src == "runtime" and item.get("type") in ("message", "message_parts")
            and item.get("role") == "assistant"):
        raw = assistant_text(item)
        decision, reason, cleaned = classify(state.trigger, raw)
        # 本轮出现过用户输入则不推（weixin-reply 格式例外）
        turn_kinds = getattr(state, "turn_kinds", set())
        if decision == "PUSH" and reason != "weixin-reply" and "user" in turn_kinds:
            decision, reason = "SKIP", "user-present-in-turn"
        state.turn_kinds = set()
        if not emit or stale:
            return None  # 已判定过的 seq 只更新触发源，绝不重推
        state.counts[decision] = state.counts.get(decision, 0) + 1
        state.last_decision_at = fmt_ts()
        created = d.get("created_at", "")
        return {
            "session_id": state.session_id,
            "seq": seq,
            "created_at": created,
            "decision": decision,
            "reason": reason,
            "trigger": dict(state.trigger) if state.trigger else None,
            "text_preview": (cleaned or raw)[:80],
            "text_cleaned": cleaned,
        }
    return None


# ---------------------------------------------------------------- 回放

def replay(last_assistant=None, since_seq=None, transcript_path=None):
    """离线回放：流式扫全文件，只保留最近的判定做报告。"""
    session_id, path = resolve_session(transcript_path)
    log(f"回放 transcript: {path} ({os.path.getsize(path) / 1e6:.1f} MB)")
    state = State(session_id, path)
    decisions = []  # 只保留最近 last_assistant 条
    total_assistant = 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            dec = process_line(line, state, emit=True)
            if dec is None:
                continue
            total_assistant += 1
            if since_seq is not None and dec["seq"] is not None and dec["seq"] < since_seq:
                continue
            decisions.append(dec)
            if last_assistant and len(decisions) > last_assistant:
                decisions.pop(0)
    return state, decisions, total_assistant


# ---------------------------------------------------------------- 常驻监听

class Tailer:
    """增量 tail：按字节偏移读新增内容，只处理完整行。"""

    def __init__(self, path, offset):
        self.path = path
        self.offset = offset
        self.buf = b""

    def poll(self):
        """返回新增的完整行（str 列表）。文件被截断时返回 None 表示需重置。"""
        try:
            size = os.path.getsize(self.path)
        except OSError:
            return []
        if size < self.offset:
            return None
        if size == self.offset:
            return []
        with open(self.path, "rb") as f:
            f.seek(self.offset)
            chunk = f.read(size - self.offset)
        self.offset = size
        data = self.buf + chunk
        lines = data.split(b"\n")
        self.buf = lines.pop()  # 最后一块可能是不完整的行，留到下轮
        return [ln.decode("utf-8", errors="replace") for ln in lines if ln.strip()]


def restore_trigger_from_tail(path, state):
    """启动时回扫最近 TAIL_SCAN_LINES 行，恢复触发源状态。

    避免 VM 替换重启后第一条新消息因触发源未知而被误判 SKIP。
    找不到触发源时保留 cursor 里恢复的旧状态。
    """
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            # 倒着读块，直到攒够行数或到文件头
            chunk_size = 1 << 20
            data = b""
            pos = size
            while pos > 0 and data.count(b"\n") < TAIL_SCAN_LINES:
                step = min(chunk_size, pos)
                pos -= step
                f.seek(pos)
                data = f.read(step) + data
        lines = data.decode("utf-8", errors="replace").splitlines()
        if pos > 0 and lines:
            # 第一行是从任意字节位置切开的半截行，丢弃（否则 JSON 解析报错）
            lines = lines[1:]
        tmp = State(state.session_id, state.path)
        tmp.trigger = state.trigger
        for ln in lines:
            if ln.strip():
                process_line(ln, tmp, emit=False)
        if tmp.trigger is not None:
            state.trigger = tmp.trigger
            log(f"启动回扫：触发源恢复为 {tmp.trigger}")
    except OSError as e:
        log(f"WARN: 启动回扫失败 ({e})，用 cursor 里的触发源")


def load_outbox_keys(path):
    keys = set()
    if not os.path.exists(path):
        return keys
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                e = json.loads(line)
                keys.add((e.get("session_id"), e.get("seq")))
            except ValueError:
                continue
    return keys


def run_live(
    dry_run,
    transcript_path=None,
    state_dir=None,
    push_script=None,
    inbox_path=None,
    from_start=False,
):
    mode = "dry-run" if dry_run else "live"
    sdir = os.path.abspath(state_dir) if state_dir else str(config.WECHAT_STATE_DIR)
    os.makedirs(sdir, exist_ok=True)
    # 单实例锁：已有 watcher 在跑就退出，防双推
    _lock_f = open(os.path.join(sdir, "watcher.lock"), "w")
    try:
        fcntl.flock(_lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("已有 watcher 实例在跑，本进程退出")
        return
    cursor_file = os.path.join(sdir, "cursor.json")
    status_file = os.path.join(sdir, "watcher-status.json")
    outbox_path = os.path.join(sdir, "outbox-dryrun.jsonl" if dry_run else "outbox.jsonl")

    session_id, path = resolve_session(transcript_path)
    log(f"启动监听（{mode}）：session={session_id} transcript={path}")

    # 恢复游标
    if os.path.exists(cursor_file):
        try:
            with open(cursor_file, encoding="utf-8") as f:
                cur = json.load(f)
            if cur.get("session_id") == session_id and cur.get("path") == path:
                state = State.from_cursor(cur)
                log(f"恢复游标：offset={state.offset} last_seq={state.last_seq} "
                    f"trigger={state.trigger}")
            else:
                log("WARN: cursor 指向另一会话，重新定位")
                state = State(session_id, path)
        except (OSError, ValueError, KeyError) as e:
            log(f"WARN: cursor 读失败 ({e})，从文件末尾开始")
            state = State(session_id, path)
    else:
        state = State(session_id, path)

    # 游标有效性：文件被截断/替换则跳到 EOF（靠 seq 去重不重复判定）
    try:
        size = os.path.getsize(path)
    except OSError:
        size = 0
    if state.offset > size:
        log(f"WARN: transcript 被截断（offset {state.offset} > size {size}），跳到 EOF 不重放历史")
        state.offset = size
    if state.offset == 0 and state.last_seq is None:
        if from_start:
            log(f"全新启动（from_start）：从文件开头开始（size={size}）")
        else:
            # 全新启动：从文件末尾开始，只处理新消息（历史靠 --replay 验证）
            state.offset = size
            log(f"全新启动：从文件末尾开始（size={size}）")
            # 读最后一行取 last_seq，避免重扫
            try:
                with open(path, "rb") as f:
                    f.seek(max(0, size - (1 << 20)))
                    tail = f.read().decode("utf-8", errors="replace").splitlines()
                for ln in reversed(tail):
                    try:
                        d = json.loads(ln)
                        if d.get("seq") is not None:
                            state.last_seq = d["seq"]
                            break
                    except ValueError:
                        continue
            except OSError:
                pass

    if state.trigger is None and (not from_start or state.offset > 0):
        restore_trigger_from_tail(path, state)

    seen_keys = load_outbox_keys(outbox_path)
    log(f"{mode} outbox 已有 {len(seen_keys)} 条幂等键 ({outbox_path})")

    tailer = Tailer(path, state.offset)
    stop = {"flag": False}

    def _sig(signum, frame):
        stop["flag"] = True
        log(f"收到信号 {signum}，保存游标后退出")

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)

    def save_all():
        state.offset = tailer.offset - len(getattr(tailer, "buf", b"") or b"")
        atomic_write_json(cursor_file, state.to_cursor())
        state.last_poll_at = fmt_ts()
        atomic_write_json(status_file, state.to_status(mode, state_dir=sdir))

    save_all()
    last_status = time.time()
    last_stats = time.time()
    if dry_run:
        log("监听中（dry-run：只记录判定，绝不外推）")
    else:
        log("监听中（live：真推模式，PUSH 判定将同步外推）")
    _inode = os.stat(path).st_ino if os.path.exists(path) else None
    while not stop["flag"]:
        try:
            _ino = os.stat(path).st_ino
            if _inode is not None and _ino != _inode:
                log("WARN: transcript inode 变化，跳到 EOF")
                _inode = _ino
                eof = os.path.getsize(path)
                state.offset = eof
                tailer = Tailer(path, eof)
        except OSError:
            pass
        lines = tailer.poll()
        if lines is None:
            log("WARN: transcript 被截断，跳到 EOF 不重放历史")
            try:
                eof = os.path.getsize(path)
            except OSError:
                eof = 0
            state.offset = eof
            tailer = Tailer(path, eof)
            continue
        for ln in lines:
            dec = process_line(ln, state, emit=True)
            if dec is None:
                continue
            # 跳过已判定过的 seq（重扫/重启幂等去重）
            key = (dec["session_id"], dec["seq"])
            if key in seen_keys and dec["decision"] == "PUSH":
                log(f"seq={dec['seq']} SKIP-DUP 已在 outbox 中，跳过重推")
                continue
            log(f"seq={dec['seq']} {dec['decision']} {dec['reason']} "
                f"text={dec['text_preview'][:80]!r}")
            if dec["decision"] == "PUSH":
                if dry_run:
                    seen_keys.add(key)
                    with open(outbox_path, "a", encoding="utf-8") as f:
                        f.write(json.dumps({
                            "session_id": dec["session_id"],
                            "seq": dec["seq"],
                            "created_at": dec["created_at"],
                            "trigger": dec["trigger"],
                            "text": dec["text_cleaned"],
                            "decided_at": fmt_ts(),
                            "mode": "dry-run",
                        }, ensure_ascii=False) + "\n")
                else:
                    rec = outbox_lib.push_live_entry(
                        dec,
                        state_dir=sdir,
                        push_script=push_script,
                        inbox_path=inbox_path,
                    )
                    seen_keys.add(key)
                    extra = ""
                    if rec.get("error"):
                        extra += f" err={rec['error']}"
                    log(f"LIVE PUSH seq={dec['seq']} status={rec['status']}{extra}")
        state.offset = tailer.offset
        now = time.time()
        if lines:
            save_all()
            last_status = now
        elif now - last_status >= STATUS_EVERY_SECS:
            save_all()
            last_status = now
        if now - last_stats >= STATS_EVERY_SECS:
            log(f"统计：{state.counts} parse_errors={state.parse_errors} "
                f"unknown_sources={state.unknown_sources}")
            last_stats = now
        time.sleep(POLL_INTERVAL)
    save_all()
    log("已退出")


def main():
    ap = argparse.ArgumentParser(description="主会话 transcript 增量监听（参数化参考实现）")
    ap.add_argument("--dry-run", action="store_true", help="常驻监听（dry-run，不外推）")
    ap.add_argument("--live", action="store_true", help="常驻监听（真推模式）")
    ap.add_argument("--replay", action="store_true", help="离线回放")
    ap.add_argument("--last-assistant", type=int, default=500,
                    help="回放保留最近 N 条 assistant 消息（默认 500）")
    ap.add_argument("--since-seq", type=int, default=None, help="回放只保留 seq >= N 的判定")
    ap.add_argument("--report-json", default=None, help="回放判定明细输出路径（JSON）")
    ap.add_argument("--transcript-path", default=os.environ.get("WATCHER_TRANSCRIPT_PATH"),
                    help="显式指定 transcript jsonl 路径（离线/合成测试用，默认自动发现主会话）")
    ap.add_argument("--state-dir", default=os.environ.get("WATCHER_STATE_DIR"),
                    help="状态/游标/outbox 目录（测试隔离用，默认 config.WECHAT_STATE_DIR）")
    ap.add_argument("--push-script", default=os.environ.get("WATCHER_PUSH_SCRIPT"),
                    help="覆盖推送出口脚本路径（测试 stub 用）")
    ap.add_argument("--inbox-path", default=os.environ.get("WATCHER_INBOX_PATH"),
                    help="覆盖收件箱路径（测试用）")
    ap.add_argument("--from-start", action="store_true",
                    help="全新启动时从文件头开始读取（仅限合成测试，默认从末尾开始）")
    ap.add_argument("--check-token-alert", action="store_true",
                    help="检查是否有未告警的 token 过期周期，有则输出 TOKEN_EXPIRED_ALERT")
    ap.add_argument("--ack-token-alert", action="store_true",
                    help="将当前 token 过期周期标记为已提醒")
    args = ap.parse_args()

    sdir = os.path.abspath(args.state_dir) if args.state_dir else str(config.WECHAT_STATE_DIR)

    if args.check_token_alert:
        msg = outbox_lib.check_token_alert(state_dir=sdir, inbox_path=args.inbox_path)
        if msg:
            print(msg)
        return

    if args.ack_token_alert:
        st = outbox_lib.ack_token_alert(state_dir=sdir)
        print(f"TOKEN_ALERT_ACKED cycle={st.get('expired_alerted_cycle')}")
        return

    if args.dry_run and args.live:
        print("ERROR: --dry-run 与 --live 不能同时指定", file=sys.stderr)
        sys.exit(2)

    if args.replay:
        state, decisions, total = replay(
            last_assistant=args.last_assistant,
            since_seq=args.since_seq,
            transcript_path=args.transcript_path,
        )
        counts = {}
        for d in decisions:
            counts[d["decision"]] = counts.get(d["decision"], 0) + 1
        print(f"回放完成：transcript 共 {total} 条 assistant 消息，"
              f"窗口内 {len(decisions)} 条，判定分布 {counts}")
        print("触发源分布：")
        trig_counts = {}
        for d in decisions:
            t = d["trigger"]["kind"] if d["trigger"] else "none"
            trig_counts[t] = trig_counts.get(t, 0) + 1
        for k, v in sorted(trig_counts.items(), key=lambda x: -x[1]):
            print(f"  {k}: {v}")
        if args.report_json:
            with open(args.report_json, "w", encoding="utf-8") as f:
                json.dump({"window": decisions,
                           "total_assistant": total,
                           "counts": counts,
                           "parse_errors": state.parse_errors,
                           "unknown_sources": state.unknown_sources},
                          f, ensure_ascii=False, indent=2)
            print(f"判定明细已写 {args.report_json}")
        return
    if args.dry_run or args.live:
        run_live(
            dry_run=args.dry_run,
            transcript_path=args.transcript_path,
            state_dir=args.state_dir,
            push_script=args.push_script,
            inbox_path=args.inbox_path,
            from_start=args.from_start,
        )
        return
    ap.print_help()
    sys.exit(2)


if __name__ == "__main__":
    main()
