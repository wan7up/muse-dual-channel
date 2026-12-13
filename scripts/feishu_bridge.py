#!/usr/bin/env python3
"""飞书 WS 长连接接收器：把事件写入 config.FEISHU_INBOX，不自动回复。

脱敏参考实现：路径 / 凭据都来自 ``config.py`` 与 ``MUSE_*`` 环境变量。
"""
from collections import OrderedDict
import json
import threading
import time

import config
from feishu_push import INBOX, STATE, atomic_write, load_credentials

ALLOWLIST = config.FEISHU_ALLOWLIST
SEEN_FILE = STATE / "seen_ids.txt"
MAX_SEEN = 1000
LABELS = {"image": "图片", "file": "文件", "audio": "语音", "voice": "语音"}


def message_text(msg):
    if msg.message_type == "post":
        try:
            body = json.loads(msg.content or "{}")
            parts = []
            for para in body.get("content", []):
                for el in para:
                    if el.get("tag") == "text":
                        parts.append(el.get("text", ""))
                    elif el.get("tag") == "a":
                        parts.append(el.get("href", ""))
                parts.append("\n")
            text = "".join(parts).strip()
            if text:
                return text
        except (ValueError, AttributeError, TypeError):
            pass
        return f"[富文本消息 msg_id={msg.message_id}]"
    if msg.message_type != "text":
        label = LABELS.get(msg.message_type, "其他")
        return f"[{label}消息 msg_id={msg.message_id}]"
    content = msg.content or ""
    try:
        text = json.loads(content).get("text")
    except (ValueError, AttributeError):
        return content
    return text if isinstance(text, str) else content


class Receiver:
    def __init__(self):
        self.lock = threading.Lock()
        self.seen = OrderedDict()
        try:
            with SEEN_FILE.open(encoding="utf-8") as saved:
                for line in saved:
                    if line.strip():
                        self.remember(line.strip())
        except FileNotFoundError:
            pass
        self.missing_allowlist = False
        self.read_allowlist()  # 启动时先读一次，别等第一条消息才告警。

    def remember(self, mid):
        self.seen[mid] = None
        if len(self.seen) > MAX_SEEN:
            self.seen.popitem(last=False)

    def read_allowlist(self):
        # fail-closed：白名单文件缺失 = 拒绝所有发送者。
        try:
            lines = ALLOWLIST.read_text(encoding="utf-8").splitlines()
        except FileNotFoundError:
            if not self.missing_allowlist:
                print(f"WARNING {ALLOWLIST.name} missing, rejecting all senders",
                      flush=True)
            self.missing_allowlist = True
            return set()
        except (OSError, UnicodeError) as exc:
            print("ERR cannot read allowlist", type(exc).__name__, flush=True)
            return set()
        self.missing_allowlist = False
        return {line.strip() for line in lines
                if line.strip() and not line.lstrip().startswith("#")}

    def on_message(self, data):
        try:
            event = data.event
            sender_id = getattr(event.sender, "sender_id", None)
            sender = getattr(sender_id, "open" + "_id", None) or ""
            with self.lock:
                self.receive(event.message, sender)
        except Exception as exc:
            print("ERR receiving message", type(exc).__name__, flush=True)

    def receive(self, msg, sender):
        mid = msg.message_id
        allowed = self.read_allowlist()  # 每条消息现读，白名单变更即时生效。
        if sender not in allowed:
            print("REJECT sender_uid=", repr(sender), "msg_id=", mid, flush=True)
            return
        if not mid or "\n" in mid or "\r" in mid:
            print("ERR invalid message_id", flush=True)
            return
        if mid in self.seen:
            return
        text = message_text(msg)
        rec = {"ts": time.time(), "message_id": mid, "chat_id": msg.chat_id,
               "chat_type": msg.chat_type, "msg_type": msg.message_type,
               "text": text, "sender_uid": sender, "via": "feishu-ws"}
        with INBOX.open("a", encoding="utf-8") as inbox:
            inbox.write(json.dumps(rec, ensure_ascii=False) + "\n")
        # 只有成功写入 inbox 之后才记 seen，写入失败的消息以后还能被重投。
        self.remember(mid)
        atomic_write(SEEN_FILE, "\n".join(self.seen) + "\n")
        print("MSG", msg.chat_type, text[:80], flush=True)
        try:
            from feishu_typing import add_typing
            add_typing(mid, msg.chat_id, rec)
        except Exception:
            pass


def main():
    config.ensure_dirs()
    client_id, client_secret = load_credentials()
    receiver = Receiver()
    try:
        from feishu_typing import rearm_leases
        rearm_leases()
    except Exception:
        pass
    # WS 长连接必须能出网；出口代理环境变量只在 cron / exec 的启动链里存在，
    # 所以 bridge 由 supervisor.sh 拉起，而不是从交互式 shell 起。
    import lark_oapi as lark
    from lark_oapi.event.dispatcher_handler import EventDispatcherHandler
    from lark_oapi.ws import Client as WSClient

    handler = (EventDispatcherHandler.builder("", "")
               .register_p2_im_message_receive_v1(receiver.on_message).build())
    ws = WSClient(client_id, client_secret, event_handler=handler,
                  log_level=lark.LogLevel.INFO)
    print("WS starting", flush=True)
    ws.start()


if __name__ == "__main__":
    main()
