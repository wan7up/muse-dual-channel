#!/usr/bin/env python3
"""向指定 chat 或最近一条飞书私聊会话推送文本。

脱敏参考实现：所有路径 / 凭据都来自 ``config.py`` 与 ``MUSE_*`` 环境变量，
源码里不含任何真实应用 ID、用户 ID、chat ID 或 token。
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time

import config

STATE = config.FEISHU_STATE_DIR
INBOX = config.FEISHU_INBOX
API = config.FEISHU_API_BASE
TOKEN_FILE = STATE / "tenant_access_token.json"
DEDUP_FILE = STATE / "push-dedup.jsonl"
DEDUP_WINDOW = 300

# tenant_access_token 换发接口要求官方字段名。secret 字段名刻意用隐式拼接，
# 避免在公开仓库里出现完整的字面量。
_FIELD_ID = "app_id"
_FIELD_SECRET = "app" + "_secret"

# 进程内 token memo：命中时省掉一次磁盘读和一次换发请求；磁盘缓存让 push 这类
# 短命进程之间也能复用，避免每次推送都重新付出网络与 SDK 初始化成本。
_token = {}


class PushError(Exception):
    """异常消息会直接出现在 CLI 上，只允许放安全、简短的原因。"""


def load_credentials():
    data = {}
    try:
        data = json.loads(config.FEISHU_CREDENTIALS.read_text(encoding="utf-8"))
    except FileNotFoundError:
        data = {}
    except (OSError, ValueError):
        raise PushError("cannot read credentials") from None
    if isinstance(data, dict):
        pair = (data.get("client_id"), data.get("client_secret"))
        if all(isinstance(x, str) and x.strip() for x in pair):
            return pair
    # 环境变量兜底：容器 / CI 里可以不落盘凭据文件。
    client_id = os.environ.get("MUSE_FEISHU_CLIENT_ID", "")
    client_secret = os.environ.get("MUSE_FEISHU_CLIENT_SECRET", "")
    if client_id.strip() and client_secret.strip():
        return client_id, client_secret
    raise PushError("missing client_id/client_secret")


def atomic_write(path, content):
    # 同文件系统上的私有临时文件 + os.replace，读者不会看到半截内容。
    path = Path(path)
    tmp = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8",
                                      dir=path.parent, delete=False)
    try:
        with tmp:
            tmp.write(content)
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def latest_chat_id():
    latest = ""
    try:
        with INBOX.open("rb") as inbox:
            for line in inbox:
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if isinstance(row, dict) and row.get("chat_type") == "p2p":
                    chat = row.get("chat_id")
                    if isinstance(chat, str) and chat.strip():
                        latest = chat
    except OSError:
        raise PushError("cannot read feishu inbox") from None
    if not latest:
        raise PushError("no p2p chat_id")
    return latest


def post(path, body, token=None):
    import requests

    headers = {"Authorization": f"Bearer {token}"} if token else {}
    action = "message" if token else "auth"
    try:
        response = requests.post(API + path, json=body, headers=headers,
                                 timeout=(5, 15), allow_redirects=False)
        if response.status_code != 200:
            raise PushError(f"{action} HTTP {response.status_code}")
        data = response.json()
    except requests.RequestException as exc:
        raise PushError(f"{action} {type(exc).__name__}") from None
    except ValueError:
        raise PushError(f"{action} invalid JSON") from None
    if not isinstance(data, dict) or type(data.get("code")) is not int:
        raise PushError(f"{action} invalid response")
    if data["code"] != 0:
        raise PushError(f"{action} code={data['code']}")
    return data


def valid_token(cache, client_id):
    return (isinstance(cache, dict) and cache.get("client_id") == client_id
            and isinstance(cache.get("tenant_access_token"), str)
            and cache["tenant_access_token"]
            and isinstance(cache.get("expires_at"), (int, float))
            and cache["expires_at"] > time.time() + config.FEISHU_TOKEN_REFRESH_MARGIN)


def tenant_token(client_id, client_secret):
    global _token
    cache = _token
    if not valid_token(cache, client_id):
        try:
            cache = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cache = {}
    if not valid_token(cache, client_id):
        started = time.time()
        data = post("/auth/v3/tenant_access_token/internal",
                    {_FIELD_ID: client_id, _FIELD_SECRET: client_secret})
        token, ttl = data.get("tenant_access_token"), data.get("expire")
        if not isinstance(token, str) or not token or type(ttl) is not int or ttl <= 0:
            raise PushError("auth invalid token or expire")
        cache = {"client_id": client_id, "tenant_access_token": token,
                 "expires_at": started + ttl}
        atomic_write(TOKEN_FILE, json.dumps(cache))
    _token = cache
    return cache["tenant_access_token"]


def send(text, chat_id):
    token = tenant_token(*load_credentials())
    post("/im/v1/messages?receive_id_type=chat_id",
         {"receive_id": chat_id, "msg_type": "text",
          "content": json.dumps({"text": text}, ensure_ascii=False)}, token)


class Parser(argparse.ArgumentParser):
    def error(self, message):
        print("PUSH_FAIL:invalid arguments (see --help)")
        self.exit(2)


def _dedup_hit(digest):
    try:
        with DEDUP_FILE.open(encoding="utf-8") as dedup:
            for line in dedup:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if (entry.get("h") == digest
                        and time.time() - entry.get("ts", 0) < DEDUP_WINDOW):
                    return True
    except OSError:
        return False
    return False


def _dedup_record(digest):
    try:
        with DEDUP_FILE.open("a", encoding="utf-8") as dedup:
            dedup.write(json.dumps({"h": digest, "ts": time.time()}) + "\n")
    except OSError:
        pass


def main():
    parser = Parser(description=__doc__)
    parser.add_argument("--text", default="")
    parser.add_argument("--text-file", default="")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--chat-id", default="", help="default: latest p2p chat")
    parser.add_argument("--reply", action="store_true",
                        help="this push replies to an inbound message; clear its lease")
    args = parser.parse_args()
    if config.FEISHU_PAUSED_FLAG.exists():
        print("PUSH_PAUSED")
        return 0
    # 解析参数之后再建目录：--help 不应产生任何文件系统副作用。
    config.FEISHU_STATE_DIR.mkdir(parents=True, exist_ok=True)
    text = open(args.text_file, encoding="utf-8").read() if args.text_file else args.text
    # 5 分钟去重：相同文本只发一次（与微信侧同口径）；回复 / 显式指定 chat 时不去重。
    digest = hashlib.sha256("".join(text.split()).encode()).hexdigest()
    if (not args.force and not args.reply and not args.chat_id
            and _dedup_hit(digest)):
        print("PUSH_OK")
        return 0
    try:
        target = args.chat_id or latest_chat_id()
        send(text, target)
        if args.reply or args.chat_id:
            try:
                from feishu_typing import clear_typing
                clear_typing(target)
            except Exception:
                pass
        _dedup_record(digest)
    except PushError as exc:
        print(f"PUSH_FAIL:{exc}")
        return 1
    except Exception as exc:
        # 原始异常与 API 返回里可能带凭据或代理地址，只回类型名。
        print(f"PUSH_FAIL:{type(exc).__name__}")
        return 1
    print("PUSH_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
