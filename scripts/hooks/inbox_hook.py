#!/usr/bin/env python3
"""参考 hook 适配层：阻塞等待 inbox 变化 → 原子写游标 → wake。

这是把「收消息进程落 inbox」接到「你的 agent runtime 的 hook / 事件机制」的
参考实现。不同 runtime 的 hook 接口不一样，照抄下面三条契约即可，接口本身按需改写：

1. 阻塞等待 inbox 文件变化，单次内部等待上限 ``MUSE_HOOK_MAX_WAIT``（默认 540s），
   以 ``MUSE_HOOK_POLL_SECS``（默认 0.3s）粒度轮询。
2. **wake 会直接终止本脚本**（hook runtime 用退出码/输出作为唤醒信号），
   所以游标与状态必须在 wake **之前**写好，且用 tmp+rename 原子写。
3. 同一文件时间戳在 ``MUSE_HOOK_WAKE_SUPPRESS``（默认 120s）内不重复唤醒，
   否则会造成唤醒风暴。

用法::

    python3 inbox_hook.py --inbox ~/.muse-channels/wechat-inbox.jsonl \
        --cursor ~/.muse-channels/hook-state/wechat-inbox.cursor

    # 唤醒动作自定义（不设置时只把新条目 JSON 打到 stdout）
    MUSE_HOOK_WAKE_CMD='./notify-agent.sh' python3 inbox_hook.py --inbox ...

退出码：0 = 有变化并已 wake；3 = 等待超时（无变化）；2 = 参数/IO 错误。
"""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config  # noqa: E402


def atomic_write(path, content):
    tmp = Path(f"{path}.tmp.{os.getpid()}")
    tmp.write_text(content, encoding="utf-8")
    os.replace(tmp, path)


def read_cursor(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"inode": None, "offset": 0, "last_wake_ts": 0.0}


def wake(payload, cmd):
    """唤醒 agent。默认把 payload 打到 stdout；配置 cmd 时交给它。"""
    text = json.dumps(payload, ensure_ascii=False)
    if cmd:
        subprocess.run([cmd], input=text, text=True, timeout=30, check=False)
    print(text, flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--inbox", default=str(config.WECHAT_INBOX),
                    help="要监听的 inbox jsonl")
    ap.add_argument("--cursor", default="",
                    help="游标文件；默认 <HOOK_STATE_DIR>/<inbox 名>.cursor")
    ap.add_argument("--max-wait", type=float, default=config.HOOK_MAX_WAIT)
    ap.add_argument("--poll", type=float, default=config.HOOK_POLL_SECS)
    ap.add_argument("--suppress", type=float, default=config.HOOK_WAKE_SUPPRESS)
    ap.add_argument("--wake-cmd", default=os.environ.get("MUSE_HOOK_WAKE_CMD", ""))
    args = ap.parse_args()

    inbox = Path(args.inbox).expanduser()
    config.ensure_dirs()
    cursor_path = Path(args.cursor).expanduser() if args.cursor else \
        config.HOOK_STATE_DIR / (inbox.name + ".cursor")

    if not inbox.exists():
        # 文件还没出现也正常：等它出现即可。
        pass

    cur = read_cursor(cursor_path)
    offset = int(cur.get("offset") or 0)
    inode = cur.get("inode")
    last_wake = float(cur.get("last_wake_ts") or 0.0)
    deadline = time.monotonic() + args.max_wait

    while time.monotonic() < deadline:
        try:
            st = inbox.stat()
        except OSError:
            time.sleep(args.poll)
            continue

        size = st.st_size
        mtime = st.st_mtime
        rotated = inode is not None and st.st_ino != inode
        truncated = size < offset
        changed = rotated or truncated or size != offset

        if not changed:
            time.sleep(args.poll)
            continue

        if rotated or truncated:
            # 文件被替换/截断：只从新内容开头读，绝不重放历史补推。
            offset = 0

        entries = []
        try:
            with inbox.open("r", encoding="utf-8", errors="replace") as f:
                f.seek(offset)
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        entries.append(json.loads(line))
                    except ValueError:
                        continue
                offset = f.tell()
        except OSError:
            time.sleep(args.poll)
            continue

        if not entries:
            # 偏移已消费完但文件没实质新增（例如只有空行）：记下偏移继续等
            atomic_write(cursor_path, json.dumps(
                {"inode": st.st_ino, "offset": offset, "last_wake_ts": last_wake}))
            inode = st.st_ino
            continue

        # 抑制同一 mtime 的重复唤醒
        if mtime == cur.get("last_mtime") and (time.time() - last_wake) < args.suppress:
            atomic_write(cursor_path, json.dumps(
                {"inode": st.st_ino, "offset": offset,
                 "last_wake_ts": last_wake, "last_mtime": mtime}))
            inode = st.st_ino
            continue

        now = time.time()
        payload = {
            "inbox": str(inbox),
            "count": len(entries),
            "entries": entries,
        }
        # 关键顺序：先原子写游标，再 wake。wake 可能直接结束进程。
        atomic_write(cursor_path, json.dumps(
            {"inode": st.st_ino, "offset": offset,
             "last_wake_ts": now, "last_mtime": mtime}))
        wake(payload, args.wake_cmd)
        return 0

    return 3


if __name__ == "__main__":
    raise SystemExit(main())
