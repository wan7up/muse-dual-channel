#!/usr/bin/env python3
"""集中配置：所有环境相关的取值都来自环境变量，脚本本身不含任何真实凭据 / ID / 账号。

约定
----
- 状态根目录 ``MUSE_CHANNEL_HOME``（默认 ``~/.muse-channels``），下面再分
  ``wechat/`` 与 ``feishu/``。
- 微信 iLink 的登录会话、飞书应用凭据都放在各自的 state 目录，权限 0600。
- 想改任何路径 / 窗口参数，用同名 ``MUSE_*`` 环境变量覆盖，见
  ``config.example.env``。

这是一个脱敏参考实现：把本文件复制进你的 muse 部署后，只需改环境变量，
不必改任何脚本源码。
"""
import os
from pathlib import Path


def _path(name, default):
    raw = os.environ.get(name)
    return Path(raw).expanduser() if raw else Path(default).expanduser()


def _int(name, default):
    try:
        return int(os.environ[name])
    except (KeyError, ValueError):
        return default


def _float(name, default):
    try:
        return float(os.environ[name])
    except (KeyError, ValueError):
        return default


# 脚本所在目录（用于定位同目录的 push 脚本）
SCRIPT_DIR = Path(__file__).resolve().parent

# ---------------------------------------------------------------- 根目录
CHANNEL_HOME = _path("MUSE_CHANNEL_HOME", Path.home() / ".muse-channels")

# ---------------------------------------------------------------- 微信 iLink
WECHAT_STATE_DIR = _path("MUSE_WECHAT_STATE_DIR", CHANNEL_HOME / "wechat")
WECHAT_SESSION_DIR = _path("MUSE_WECHAT_SESSION_DIR", WECHAT_STATE_DIR / "sessions")
WECHAT_INBOX = _path("MUSE_WECHAT_INBOX", CHANNEL_HOME / "wechat-inbox.jsonl")
WECHAT_ACCOUNT = os.environ.get("MUSE_WECHAT_ACCOUNT", "default")

# burst 防抖窗口：同一发送者窗口内的连续消息攒成一批，一次写入 inbox
WECHAT_BURST_WINDOW = _float("MUSE_WECHAT_BURST_WINDOW", 3.0)
# 长轮询超时（服务端 hold 约 19s，客户端需大于它）
WECHAT_POLL_TIMEOUT = _int("MUSE_WECHAT_POLL_TIMEOUT", 30)
# 推送去重：同一内容多久内只发一次；去重记录保留多久；前缀判重的最短字数
WECHAT_DEDUP_WINDOW = _int("MUSE_WECHAT_DEDUP_WINDOW", 300)
WECHAT_DEDUP_KEEP = _int("MUSE_WECHAT_DEDUP_KEEP", 3600)
WECHAT_DEDUP_MIN_PREFIX = _int("MUSE_WECHAT_DEDUP_MIN_PREFIX", 30)
# 微信推送出口脚本（outbox_lib 以子进程调用）
WECHAT_PUSH_SCRIPT = _path("MUSE_WECHAT_PUSH_SCRIPT", SCRIPT_DIR / "wechat_push.py")
# 暂停标志：文件存在时微信推送出口直接跳过（停用渠道时 touch，恢复时删除）
WECHAT_PAUSED_FLAG = _path("MUSE_WECHAT_PAUSED_FLAG", WECHAT_STATE_DIR / "WECHAT_PAUSED")
# iLink HTTP 网关地址（如无特殊要求不要改）
ILINK_BASE_URL = os.environ.get("MUSE_ILINK_BASE_URL", "https://ilinkai.weixin.qq.com")

# ---------------------------------------------------------------- 飞书
FEISHU_STATE_DIR = _path("MUSE_FEISHU_STATE_DIR", CHANNEL_HOME / "feishu")
FEISHU_INBOX = _path("MUSE_FEISHU_INBOX", CHANNEL_HOME / "feishu-inbox.jsonl")
FEISHU_API_BASE = os.environ.get("MUSE_FEISHU_API_BASE", "https://open.feishu.cn/open-apis")
# 应用凭据 JSON：{"client_id": "...", "client_secret": "..."}
FEISHU_CREDENTIALS = _path("MUSE_FEISHU_CREDENTIALS", FEISHU_STATE_DIR / "credentials.json")
# 发件人白名单（缺失 = 拒绝所有人，fail-closed）。一行一个用户标识。
FEISHU_ALLOWLIST = _path("MUSE_FEISHU_ALLOWLIST", FEISHU_STATE_DIR / "allowlist.txt")
# 未回复租约：多久重投一次；最多重投几次后放弃；token 提前多久刷新
FEISHU_LEASE_SECS = _int("MUSE_FEISHU_LEASE_SECS", 240)
FEISHU_LEASE_MAX_RETRIES = _int("MUSE_FEISHU_LEASE_MAX_RETRIES", 3)
FEISHU_TOKEN_REFRESH_MARGIN = _int("MUSE_FEISHU_TOKEN_REFRESH_MARGIN", 300)
# 飞书推送出口脚本（outbox_lib 以子进程调用）
FEISHU_PUSH_SCRIPT = _path("MUSE_FEISHU_PUSH_SCRIPT", SCRIPT_DIR / "feishu_push.py")
# 暂停标志：文件存在时飞书推送出口直接跳过（停用渠道时 touch，恢复时删除）
FEISHU_PAUSED_FLAG = _path("MUSE_FEISHU_PAUSED_FLAG", FEISHU_STATE_DIR / "FEISHU_PAUSED")
# 扫码注册时创建的应用名
FEISHU_APP_NAME = os.environ.get("MUSE_FEISHU_APP_NAME", "muse-feishu")
# 扫码注册时的应用描述
FEISHU_APP_DESC = os.environ.get("MUSE_FEISHU_APP_DESC", "muse agent 飞书渠道")
# 扫码注册时二维码图片 / URL 的落盘目录
FEISHU_QR_DIR = _path("MUSE_FEISHU_QR_DIR", FEISHU_STATE_DIR)

# ---------------------------------------------------------------- transcript watcher
# 主会话 transcript 的 glob。不同 runtime 目录结构不同，按需覆盖。
TRANSCRIPT_GLOB = os.environ.get(
    "MUSE_TRANSCRIPT_GLOB",
    str(Path.home() / "agents" / "agent-*" / "sessions" / "*.jsonl"),
)
WATCHER_POLL_INTERVAL = _float("MUSE_WATCHER_POLL_INTERVAL", 2.0)
WATCHER_STATUS_EVERY = _int("MUSE_WATCHER_STATUS_EVERY", 30)
WATCHER_TAIL_SCAN_LINES = _int("MUSE_WATCHER_TAIL_SCAN_LINES", 500)
WATCHER_STALE_HOURS = _int("MUSE_WATCHER_STALE_HOURS", 24)
# 主聊里的 widget 嵌入标记名前缀（不含 `[[` 与 `:`）。不同 runtime 可能不同；
# 必须与 wechat_push 的去重规范化保持一致，否则同一条消息会被认成两条。
WIDGET_MARKER = os.environ.get("MUSE_WIDGET_MARKER", "widget_embed")

# 一次推送子进程的超时（outbox_lib 调 push 脚本）
PUSH_TIMEOUT_SECS = _int("MUSE_PUSH_TIMEOUT", 65)

# ---------------------------------------------------------------- hook 适配层
HOOK_STATE_DIR = _path("MUSE_HOOK_STATE_DIR", CHANNEL_HOME / "hook-state")
# 单次阻塞等待上限（秒）；到点退出，由 hook runtime 重新调用
HOOK_MAX_WAIT = _int("MUSE_HOOK_MAX_WAIT", 540)
# 文件变化轮询粒度（秒）
HOOK_POLL_SECS = _float("MUSE_HOOK_POLL_SECS", 0.3)
# 同一文件时间戳的重复唤醒抑制窗口（秒）
HOOK_WAKE_SUPPRESS = _int("MUSE_HOOK_WAKE_SUPPRESS", 120)


def ensure_dirs():
    """创建所有需要的状态目录（幂等）。"""
    for d in (WECHAT_STATE_DIR, WECHAT_SESSION_DIR, FEISHU_STATE_DIR, HOOK_STATE_DIR):
        d.mkdir(parents=True, exist_ok=True)


if __name__ == "__main__":
    # 便于部署时自检：打印实际生效的路径
    for key in sorted(k for k in globals() if k.isupper()):
        print(f"{key}={globals()[key]}")
