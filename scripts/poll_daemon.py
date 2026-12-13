#!/usr/bin/env python3
"""iLink 常驻轮询服务 —— 参数化脱敏参考实现：收消息 -> burst 防抖 -> 写 inbox。

工程要点（为什么这样做）
------------------------
- burst 防抖：同一发送者在一个短窗口内的连续消息攒成一批、一次写入 inbox。
  用户连发几条是常见行为，逐条触发会让下游逐条回复、刷屏且上下文割裂；攒成
  一批后下游按"一次输入"处理。
- 独立 flush 线程：长轮询线程只负责收；到期 flush 由单独线程负责。服务端会
  hold 长轮询约十几秒，把 flush 放在同一线程会拖慢落盘。
- WAL：收到的消息先 append 到 wal.jsonl 再进内存 buffer。进程崩溃/重启时重放
  未 flush 的消息，保证不丢；落盘成功后再从 WAL 里清掉对应 message_id。
- 死信：flush 连续失败达到阈值后写入 deadletter.jsonl 留痕，不再无限重试挡住
  同一发送者的后续消息。
- fail-fast：flush 线程一旦死亡而主循环还活着，消息会静默堆积在内存里永远不
  落盘。此时进程自杀（os._exit），交给外部 watchdog 重启。
- 慢链路/图片即时 ack：即便还要等 burst 窗口，也先回一句"在处理"，避免用户
  以为消息没发出去。

账号名、窗口、超时、state 目录全部来自 config。
"""

import argparse
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402
from ilink_client import (  # noqa: E402
    IlinkError,
    base_info,
    curl_json,
    extract_text,
    load_session,
    save_session,
    send_text,
    write_inbox,
)

BURST_WINDOW = config.WECHAT_BURST_WINDOW      # 秒：burst 收集窗口
POLL_TIMEOUT = config.WECHAT_POLL_TIMEOUT      # 长轮询超时（需大于服务端 hold）
STATE_DIR = str(config.WECHAT_STATE_DIR)
WAL = os.path.join(STATE_DIR, "wal.jsonl")
DEADLETTER = os.path.join(STATE_DIR, "deadletter.jsonl")

# 需要长时间处理的链接类型：收到立即回"正在处理"，不等待 burst
SLOW_LINK_PATTERNS = [
    "xiaohongshu.com", "xhslink.com", "xhslink.cn",  # 小红书
    "pan.baidu.com",                                  # 百度网盘
]
SLOW_LINK_ACK = "收到，正在处理，需要几分钟，处理完成通知你。"
IMAGE_ACK = "已收到图片，正在下载打印，稍等。"

# 每个 sender 的 buffer: {"msgs": [...], "deadline": 单调时钟截止时间}
_buffers = {}
_buffers_changed = threading.Condition()
_wal_lock = threading.Lock()
# 已发送过慢链路/图片 ack 的消息 key，避免重复
_acked = set()


# ---------------------------------------------------------------- WAL

def _wal_append(sender, entry):
    with _wal_lock:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(WAL, "a", encoding="utf-8") as f:
            f.write(json.dumps({"sender": sender, "entry": entry},
                               ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())


def _wal_clear(mids):
    """把已成功写入 inbox 的 message_id 从 WAL 移除。

    单条和批量 flush 都要调用，否则重启重放会把同一条消息再写一次。
    """
    with _wal_lock:
        try:
            with open(WAL, encoding="utf-8") as f:
                lines = f.read().splitlines()
        except FileNotFoundError:
            return
        keep = []
        for l in lines:
            if not l.strip():
                continue
            try:
                rec = json.loads(l)
            except ValueError:
                continue
            if rec.get("entry", {}).get("mid") not in mids:
                keep.append(l)
        with open(WAL, "w", encoding="utf-8") as f:
            f.write("\n".join(keep) + ("\n" if keep else ""))


def _wal_replay():
    """启动时把 WAL 里未 flush 的消息放回内存 buffer。"""
    if not os.path.exists(WAL):
        return
    try:
        with open(WAL, encoding="utf-8") as f:
            lines = f.read().splitlines()
    except OSError:
        return
    n = 0
    with _buffers_changed:
        for l in lines:
            if not l.strip():
                continue
            try:
                rec = json.loads(l)
            except ValueError:
                continue
            pending = _buffers.setdefault(rec["sender"], {"msgs": []})
            if rec["entry"].get("mid") not in [m.get("mid") for m in pending["msgs"]]:
                pending["msgs"].append(rec["entry"])
                n += 1
            pending["deadline"] = time.monotonic() + 1
        _buffers_changed.notify()
    if n:
        print(f"[WAL] 重放 {n} 条未 flush 消息")


# ---------------------------------------------------------------- ack / flush

def _send_ack(token, to_user_id, ctx, text, account):
    """立即发送一条确认回复（用于慢链路 / 图片）。

    token 参数保留以贴合调用方语义；实际发送统一走 ilink_client.send_text。
    """
    try:
        send_text(account, to_user_id, text, ctx)
        print(f"[ACK] 已发送确认 -> {to_user_id[:20]}")
        return True
    except Exception as e:
        print(f"[ACK] 处理失败: {e}")
    return False


def _is_slow_link(text):
    t = text.lower()
    return any(p in t for p in SLOW_LINK_PATTERNS)


def _flush_buffer(sender, buf, account):
    """把攒的消息一次性写入 inbox。"""
    msgs = buf["msgs"]
    if not msgs:
        return
    if len(msgs) == 1:
        m = msgs[0]
        extra = {
            "from_user_id": sender,
            "context_token": m["ctx"],
            "message_id": m["mid"],
            "via": "ilink-direct",
            "account": account,
        }
        if m.get("image_meta"):
            extra["image_meta"] = m["image_meta"]
        write_inbox(m["text"], account, extra)
        print(f"[FLUSH] 单条: {m['text'][:40]}")
    else:
        combined = "\n".join(f"[{i + 1}] {m['text']}" for i, m in enumerate(msgs))
        # 用最后一条的 context_token 回复（最新会话）
        extra = {
            "from_user_id": sender,
            "context_token": msgs[-1]["ctx"],
            "message_id": msgs[-1]["mid"],
            "via": "ilink-direct",
            "account": account,
            "burst_count": len(msgs),
            "burst": True,
        }
        img_metas = [m["image_meta"] for m in msgs if m.get("image_meta")]
        if img_metas:
            extra["image_metas"] = img_metas
        write_inbox(combined, account, extra)
        print(f"[FLUSH] 批量 x{len(msgs)}: {[m['text'][:20] for m in msgs]}")
    # 单条/批量都清 WAL，保证重放不重复
    _wal_clear({m.get("mid") for m in msgs})

    # token 过期改丢弃后不再补推，这里不做 drain。
    # 恢复检测不需要这里：主动推送下次成功即自动恢复过期标记
    # （见 outbox_lib.push_live_entry 的自失效过期检查）。


def _flush_loop(account):
    """独立于长轮询：等最早到期的 buffer；新消息到达时重新计算。"""
    while True:
        with _buffers_changed:
            _buffers_changed.wait_for(lambda: bool(_buffers))
            sender, buf = min(_buffers.items(), key=lambda item: item[1]["deadline"])
            remaining = buf["deadline"] - time.monotonic()
            if remaining > 0:
                _buffers_changed.wait(remaining)
                continue
            del _buffers[sender]

        # 锁外写入；失败时把旧消息放回同一发送者的新消息之前。
        try:
            _flush_buffer(sender, buf, account)
        except Exception as e:
            buf["retries"] = buf.get("retries", 0) + 1
            if buf["retries"] >= 5:
                # 毒消息死信：落盘留痕，不再无限重试挡住后续消息
                try:
                    os.makedirs(STATE_DIR, exist_ok=True)
                    with open(DEADLETTER, "a", encoding="utf-8") as f:
                        f.write(json.dumps(
                            {"account": account, "sender": sender,
                             "msgs": buf["msgs"], "error": str(e)},
                            ensure_ascii=False) + "\n")
                except Exception:
                    pass
                print(f"[WARN] buffer 重试5次失败，已入死信: {e}")
            else:
                with _buffers_changed:
                    if sender in _buffers:
                        _buffers[sender]["msgs"][:0] = buf["msgs"]
                        _buffers[sender]["retries"] = buf["retries"]
                    else:
                        buf["deadline"] = time.monotonic() + 5
                        _buffers[sender] = buf
                print(f"[WARN] 刷新 buffer 失败，稍后重试: {e}")


# ---------------------------------------------------------------- 主循环

def run(account):
    global _acked
    config.ensure_dirs()
    sess = load_session(account)
    if not sess:
        print(f"账号 {account} 未登录")
        sys.exit(1)
    token = sess["bot_token"]
    buf = sess.get("get_updates_buf", "")
    print(f"iLink 轮询服务启动 (account={account}, burst={BURST_WINDOW}s)")
    seen = set()
    flush_thread = threading.Thread(target=_flush_loop, args=(account,), daemon=True)
    flush_thread.start()
    _wal_replay()

    while True:
        # flush 线程死了而进程还活着会静默丢消息：自杀交给 watchdog 重启
        if not flush_thread.is_alive():
            print("[FATAL] flush 线程已退出，进程自杀等待 watchdog 重启", flush=True)
            os._exit(1)
        try:
            resp = curl_json(
                "POST", "ilink/bot/getupdates",
                {"get_updates_buf": buf, "base_info": base_info()},
                token=token,
                timeout=POLL_TIMEOUT + 5,
            )
        except Exception as e:
            print(f"轮询出错: {e}，5秒后重试")
            time.sleep(5)
            continue

        try:
            if resp.get("ret") not in (0, None):
                print(f"getupdates ret={resp.get('ret')}")
                if resp.get("ret") == -14:
                    print("会话失效，需重新扫码")
                    sys.exit(2)
                time.sleep(5)
                continue

            msgs = resp.get("msgs") or []
            for m in msgs:
                mt = m.get("message_type")
                items = m.get("item_list", [])
                item_types = [it.get("type") for it in items]
                # 接受文本消息 (message_type=1) 或含图片/文件/视频 item 的消息
                has_media = any(t in (2, 4, 5) for t in item_types)
                if mt != 1 and not has_media:
                    print(f"[DEBUG] 跳过消息 type={mt} items={item_types}")
                    continue
                mid = str(m.get("message_id") or m.get("seq") or "")
                sender = m.get("from_user_id", "")
                key = f"{sender}:{mid}"
                if key in seen:
                    continue
                seen.add(key)
                if len(seen) > 2000:
                    seen = set(list(seen)[-1000:])

                text = extract_text(m)
                ctx = m.get("context_token", "")

                has_image = any(it.get("type") == 2 for it in items)
                has_file = any(it.get("type") == 4 for it in items)
                has_video = any(it.get("type") == 5 for it in items)
                if not text:
                    if has_image:
                        text = "[图片]"
                    elif has_file:
                        text = "[文件]"
                    elif has_video:
                        text = "[视频]"
                    else:
                        continue

                print(f"[{time.strftime('%H:%M:%S')}] 收到: {text[:40]}")

                # 提取图片元数据（供后续下载）
                image_meta = None
                if has_image:
                    for it in items:
                        if it.get("type") == 2 and it.get("image_item"):
                            img = it["image_item"]
                            media = img.get("media", {})
                            image_meta = {
                                "aeskey": img.get("aeskey", ""),
                                "aes_key": media.get("aes_key", ""),
                                "encrypt_query_param": media.get("encrypt_query_param", ""),
                                "full_url": media.get("full_url", ""),
                            }
                            break

                # 慢链路（小红书/网盘）：立即回"正在处理"，不等 burst
                ack_key = f"ack:{key}"
                if _is_slow_link(text) and ack_key not in _acked:
                    _acked.add(ack_key)
                    if len(_acked) > 500:
                        _acked = set(list(_acked)[-250:])
                    _send_ack(token, sender, ctx, SLOW_LINK_ACK, account)

                # 图片：立即确认收到
                img_ack_key = f"imgack:{key}"
                if text == "[图片]" and img_ack_key not in _acked:
                    _acked.add(img_ack_key)
                    if len(_acked) > 500:
                        _acked = set(list(_acked)[-250:])
                    _send_ack(token, sender, ctx, IMAGE_ACK, account)

                msg_entry = {"text": text, "ctx": ctx, "mid": mid}
                if image_meta:
                    msg_entry["image_meta"] = image_meta
                _wal_append(sender, msg_entry)
                with _buffers_changed:
                    pending = _buffers.setdefault(sender, {"msgs": []})
                    pending["msgs"].append(msg_entry)
                    pending["deadline"] = time.monotonic() + BURST_WINDOW
                    _buffers_changed.notify()

            # 推进游标
            new_buf = resp.get("get_updates_buf") or ""
            if new_buf and new_buf != buf:
                buf = new_buf
                sess["get_updates_buf"] = buf
                save_session(account, sess)
        except Exception as e:
            import traceback
            print(f"[FATAL] 主循环异常 (不退出): {e}")
            traceback.print_exc()
            time.sleep(10)


if __name__ == "__main__":
    import faulthandler
    import traceback

    faulthandler.enable()  # 原生崩溃（段错误等）时打印 traceback
    ap = argparse.ArgumentParser()
    ap.add_argument("--account", default=config.WECHAT_ACCOUNT)
    args = ap.parse_args()
    try:
        run(args.account)
    except BaseException as be:
        # 任何退出路径都留下原因：下次再挂，日志里能看到为什么
        print(f"[EXIT] daemon 退出: {type(be).__name__}: {be}")
        traceback.print_exc()
        raise
