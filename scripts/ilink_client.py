#!/usr/bin/env python3
"""微信 iLink Bot 直连客户端 —— 参数化脱敏参考实现。

本文件是可移植的参考实现：账号名、state 目录、网关地址等全部来自 config，
仓库内不含任何真实 token / 账号 / 个人绝对路径。想部署到自己的环境，只需
改 config 或对应的 MUSE_* 环境变量，不必改本文件。

为什么要直连而不是走网关
------------------------
通用网关要求 provider 对每条消息秒回，用户连续发几条时会被逐条触发、逐条
回复，刷屏且上下文割裂。直连 iLink 后回复权回到调用方：可以按 burst 窗口
攒消息、一次回复。收消息的常驻逻辑见 poll_daemon.py。

为什么 HTTP 层必须走 curl 二进制
--------------------------------
iLink 网关会对 Python urllib 的 TLS 指纹直接 RST（在 headers/body 完全相同
的情况下，curl 建连正常，urllib 很快被掐断）。因此统一用系统 curl 发请求，
调用方语义保持不变：返回解析后的 JSON dict，HTTP>=400 抛 RuntimeError，
超时抛 TimeoutError。

协议端点（公开网关 https://ilinkai.weixin.qq.com，可用
config.ILINK_BASE_URL 覆盖）：
    ilink/bot/get_bot_qrcode      获取登录二维码
    ilink/bot/get_qrcode_status   轮询扫码状态
    ilink/bot/getupdates          长轮询收消息
    ilink/bot/sendmessage         发消息

token 过期策略（工程约定，勿改成排队补推）
--------------------------------------------
服务端用 ret=-2 表示 context_token 已过期。过期绝不能把消息排队等重推：
主动消息本来就同步出现在主聊，微信侧丢一条并不少什么；而过期期间排队的
消息等用户下次说话拿到新 token 后再补，往往是过期很久的旧闻。因此统一
"丢弃 + 自失效恢复"：过期时段的消息直接标 dropped_token_expired，用户下
一条消息带来新 token 后自然恢复。见 outbox_lib.push_live_entry。

用法：
    python3 ilink_client.py login --account default   # 扫码登录
    python3 ilink_client.py poll  --account default   # 长轮询收消息（写入 inbox）
    python3 ilink_client.py send  --account default --to <user_id> --text "hi" --ctx <context_token>
"""

import argparse
import base64
import json
import os
import random
import subprocess
import sys
import time

import config

BASE_URL = config.ILINK_BASE_URL


class IlinkError(RuntimeError):
    """iLink 业务错误：服务端返回 ret != 0。

    ``ret == -2`` 表示 context_token 已过期，调用方应据此走"丢弃不排队"策略。
    """

    def __init__(self, ret, errmsg=""):
        self.ret = ret
        self.errmsg = errmsg
        super().__init__(f"iLink ret={ret}: {errmsg}")


# ---------------------------------------------------------------- 请求层

def _uin():
    n = random.randint(0, 4294967295)
    return base64.b64encode(str(n).encode()).decode()


def _headers(token=None):
    h = {
        "Content-Type": "application/json",
        "iLink-App-Id": "bot",
        "iLink-App-ClientVersion": "256",
        "X-WECHAT-UIN": _uin(),
    }
    if token:
        h["AuthorizationType"] = "ilink_bot_token"
        h["Authorization"] = f"Bearer {token}"
    return h


def base_info():
    """所有请求都带的客户端信息（不含任何实例标识）。"""
    return {"channel_version": "0.1.0", "bot_agent": "muse-ilink/0.1.0"}


def curl_json(method, endpoint, body=None, token=None, timeout=35):
    """经系统 curl 发 JSON 请求，返回解析后的 dict。

    HTTP>=400 抛 RuntimeError，curl 超时抛 TimeoutError。
    """
    url = BASE_URL.rstrip("/") + "/" + endpoint.lstrip("/")
    cmd = ["curl", "-sS", "-X", method, "--max-time", str(int(timeout)),
           "-w", "\n__HTTP_CODE__:%{http_code}"]
    for k, v in _headers(token).items():
        cmd += ["-H", f"{k}: {v}"]
    cmd += [url]
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        cmd += ["--data-binary", "@-"]
    try:
        p = subprocess.run(cmd, input=data, capture_output=True,
                           timeout=int(timeout) + 15)
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"curl 请求超时 ({timeout}s) {endpoint}")
    if p.returncode == 28:
        raise TimeoutError(f"curl 请求超时 ({timeout}s) {endpoint}")
    if p.returncode != 0:
        raise RuntimeError(
            f"curl exit={p.returncode}: "
            f"{p.stderr.decode('utf-8', 'replace')[:200]} {endpoint}")
    out = p.stdout.decode("utf-8", "replace")
    marker = "__HTTP_CODE__:"
    if marker not in out:
        raise RuntimeError(f"curl 无状态码输出 {endpoint}: {out[:200]}")
    body_text, code = out.rsplit(marker, 1)
    code = int(code.strip())
    if code >= 400:
        raise RuntimeError(f"HTTP {code}: {body_text[:500]}")
    return json.loads(body_text)


def _post(endpoint, body, token=None, timeout=35):
    return curl_json("POST", endpoint, body=body, token=token, timeout=timeout)


def _get(endpoint, token=None, timeout=35):
    return curl_json("GET", endpoint, token=token, timeout=timeout)


# ---------------------------------------------------------------- 会话持久化

def session_path(account):
    return os.path.join(str(config.WECHAT_SESSION_DIR), f"{account}.json")


def load_session(account):
    p = session_path(account)
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def save_session(account, sess):
    """原子写会话文件（tmp + rename）并 chmod 0600。

    只持久化 bot_token / base_url / get_updates_buf / saved_at 四个字段。
    登录响应里可能带的实例标识一律不落盘：标识可用于追踪，而且换个环境就
    失效，没有任何保留价值。
    """
    config.ensure_dirs()
    p = session_path(account)
    slim = {k: sess.get(k) for k in
            ("bot_token", "base_url", "get_updates_buf", "saved_at")}
    tmp = f"{p}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(slim, f, ensure_ascii=False)
    os.chmod(tmp, 0o600)
    os.replace(tmp, p)
    os.chmod(p, 0o600)


# ---------------------------------------------------------------- 消息提取 / 写收件箱

def extract_text(msg):
    """从消息 item_list 里提取文本 item（type=1）。"""
    for item in msg.get("item_list", []):
        if item.get("type") == 1:
            ti = item.get("text_item", {})
            return ti.get("text", "")
    return ""


def write_inbox(text, account, extra=None):
    """向收件箱 append 一条待处理消息。

    固定字段：text / timestamp / status / via / account；extra 用于补
    from_user_id、context_token、message_id、burst 元数据等。
    """
    config.ensure_dirs()
    entry = {
        "text": text[:2000],
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + ".000Z",
        "status": "pending",
        "via": "ilink-direct",
        "account": account,
    }
    if extra:
        entry.update(extra)
    p = str(config.WECHAT_INBOX)
    os.makedirs(os.path.dirname(os.path.abspath(p)), exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


# ---------------------------------------------------------------- 发送

def send_text(account, to_user_id, text, ctx):
    """发文本消息，必须带 context_token（从收到的消息里取）。

    ret != 0 时抛 IlinkError 并带 ``.ret``；ret == -2 表示 token 过期，
    调用方据此走"丢弃不排队"策略。成功返回服务端响应 dict。
    """
    sess = load_session(account)
    if not sess:
        raise IlinkError(-1, f"账号 {account} 未登录")
    token = sess.get("bot_token", "")
    client_id = f"muse-ilink:{int(time.time() * 1000)}:{random.randint(1000, 9999)}"
    body = {
        "msg": {
            "from_user_id": " ",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "context_token": ctx,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        },
        "base_info": base_info(),
    }
    resp = _post("ilink/bot/sendmessage", body, token=token, timeout=15)
    ret = resp.get("ret")
    if ret not in (0, None):
        raise IlinkError(ret, resp.get("errmsg") or "")
    return resp


# ---------------------------------------------------------------- CLI

def cmd_login(args):
    """扫码登录，只保存 bot_token 等必要字段。"""
    print("正在获取登录二维码...")
    resp = _post("ilink/bot/get_bot_qrcode?bot_type=3", {"local_token_list": []})
    qr = resp.get("qrcode") or ""
    qr_content = resp.get("qrcode_img_content") or qr
    print(f"ret={resp.get('ret')}")
    if not qr:
        print("获取二维码失败：")
        print(json.dumps(resp, ensure_ascii=False)[:1000])
        sys.exit(1)

    try:
        import qrcode
        q = qrcode.QRCode()
        q.add_data(qr_content)
        q.print_ascii(invert=True)
    except ImportError:
        print(f"二维码内容：{qr_content}")
        print("（pip install qrcode 可在终端直接显示）")

    print("\n请用微信扫码确认，等待中...")
    deadline = time.time() + 300
    while time.time() < deadline:
        st = _get(f"ilink/bot/get_qrcode_status?qrcode={qr}", timeout=30)
        status = st.get("status") or st.get("data", {}).get("status") or ""
        if not status:
            s = json.dumps(st)
            print(f"  状态轮询: {s[:200]}")
        if status in ("confirmed", "CONFIRMED"):
            data = st.get("data", st)
            sess = {
                "bot_token": data.get("bot_token") or data.get("token") or "",
                "base_url": data.get("baseurl") or data.get("base_url") or BASE_URL,
                "get_updates_buf": "",
                "saved_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            }
            if not sess["bot_token"]:
                print("登录确认但没拿到 token：")
                print(json.dumps(st, ensure_ascii=False)[:1000])
                sys.exit(1)
            save_session(args.account, sess)
            print("\n登录成功，会话已保存")
            print(f"会话文件：{session_path(args.account)}")
            return
        elif status in ("expired", "verify_code_blocked", "EXPIRED"):
            print(f"二维码已失效 ({status})，请重新运行 login")
            sys.exit(1)
        time.sleep(3)
    print("二维码超时，请重新运行 login")
    sys.exit(1)


def cmd_poll(args):
    """长轮询收消息并写入 inbox。不自动回复——回复由主流程决定。"""
    sess = load_session(args.account)
    if not sess:
        print(f"账号 {args.account} 未登录，先运行 login")
        sys.exit(1)
    token = sess["bot_token"]
    buf = sess.get("get_updates_buf", "")
    print(f"开始长轮询 (account={args.account})，Ctrl+C 停止")
    seen = set()
    while True:
        try:
            resp = _post(
                "ilink/bot/getupdates",
                {"get_updates_buf": buf, "base_info": base_info()},
                token=token,
                timeout=config.WECHAT_POLL_TIMEOUT + 10,
            )
        except Exception as e:
            print(f"轮询出错: {e}，5秒后重试")
            time.sleep(5)
            continue

        if resp.get("ret") not in (0, None):
            print(f"getupdates ret={resp.get('ret')} errmsg={resp.get('errmsg')}")
            if resp.get("ret") == -14:
                print("会话失效，需要重新扫码登录")
                sys.exit(2)
            time.sleep(5)
            continue

        msgs = resp.get("msgs") or resp.get("data", {}).get("msgs") or []
        for m in msgs:
            if m.get("message_type") != 1:
                continue
            mid = str(m.get("message_id") or m.get("seq") or "")
            key = f"{m.get('from_user_id')}:{mid}:{m.get('create_time_ms')}"
            if key in seen:
                continue
            seen.add(key)
            if len(seen) > 2000:
                seen = set(list(seen)[-1000:])

            text = extract_text(m)
            from_uid = m.get("from_user_id", "")
            ctx = m.get("context_token", "")
            print(f"[{time.strftime('%H:%M:%S')}] 收到 ({from_uid[:12]}...): {text[:60]}")
            write_inbox(text, args.account, {
                "from_user_id": from_uid,
                "context_token": ctx,
                "message_id": mid,
            })

        new_buf = (resp.get("get_updates_buf")
                   or resp.get("data", {}).get("get_updates_buf") or "")
        if new_buf and new_buf != buf:
            buf = new_buf
            sess["get_updates_buf"] = buf
            save_session(args.account, sess)


def cmd_send(args):
    """发文本消息。"""
    try:
        send_text(args.account, args.to, args.text, args.ctx)
    except IlinkError as e:
        if e.ret == -2:
            print("发送失败: context_token 已过期 (ret=-2)")
        else:
            print(f"发送失败 ret={e.ret} errmsg={e.errmsg}")
        sys.exit(1)
    print("发送成功")


def main():
    ap = argparse.ArgumentParser(description="直连微信 iLink Bot（参数化参考实现）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("login", help="扫码登录")
    p.add_argument("--account", default=config.WECHAT_ACCOUNT, help="账号名")
    p.set_defaults(func=cmd_login)

    p = sub.add_parser("poll", help="长轮询收消息")
    p.add_argument("--account", default=config.WECHAT_ACCOUNT)
    p.set_defaults(func=cmd_poll)

    p = sub.add_parser("send", help="发文本消息")
    p.add_argument("--account", default=config.WECHAT_ACCOUNT)
    p.add_argument("--to", required=True, help="对方 user_id")
    p.add_argument("--text", required=True)
    p.add_argument("--ctx", required=True, help="context_token")
    p.set_defaults(func=cmd_send)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
