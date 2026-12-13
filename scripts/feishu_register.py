#!/usr/bin/env python3
"""通过官方 lark_oapi SDK 完成飞书扫码创建应用。

脱敏参考实现：应用名 / 描述 / 二维码目录 / 凭据路径都来自 ``config.py`` 与
``MUSE_*`` 环境变量，源码里不含任何真实应用 ID 或凭据。
"""
import json
import os

import qrcode
from lark_oapi.scene.registration import register_app

import config

# 二维码默认落在 state 目录，可用 MUSE_FEISHU_QR_DIR 覆盖。
QR_DIR = config.FEISHU_QR_DIR


def on_qr(info):
    url = info["url"] if isinstance(info, dict) else info.url
    img = qrcode.make(url)
    img.save(str(QR_DIR / "qr.png"))
    (QR_DIR / "qr_url.txt").write_text(url, encoding="utf-8")
    print("QR_READY", flush=True)


def on_status(info):
    print("STATUS", info, flush=True)


def main():
    config.ensure_dirs()
    QR_DIR.mkdir(parents=True, exist_ok=True)
    result = register_app(
        on_qr_code=on_qr,
        on_status_change=on_status,
        source="muse",
        app_preset={"name": config.FEISHU_APP_NAME,
                    "desc": config.FEISHU_APP_DESC},
        addons={
            "scopes": {"tenant": ["im:message.p2p_msg:readonly",
                                  "im:message:send_as_bot"]},
            "events": {"items": {"tenant": ["im.message.receive_v1"]}},
        },
    )
    config.FEISHU_CREDENTIALS.parent.mkdir(parents=True, exist_ok=True)
    with config.FEISHU_CREDENTIALS.open("w", encoding="utf-8") as f:
        json.dump(result, f)
    os.chmod(config.FEISHU_CREDENTIALS, 0o600)
    # 只回显运行时拿到的 client_id 前 12 位，且源码里没有硬编码。
    print("REGISTERED client_id=" + str(result.get("client_id", ""))[:12] + "...",
          flush=True)


if __name__ == "__main__":
    main()
