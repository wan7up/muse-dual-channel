# scripts/ 说明

脱敏参考实现。所有环境相关取值集中在 `config.py`（读环境变量），
脚本里没有任何真实 token / ID / 密钥 / 账号 / 个人路径。

## 文件与链路位置

```
收消息
  ilink_client.py       微信 iLink 底层客户端：curl 传输、登录、轮询、发送
  poll_daemon.py        微信常驻收消息：长轮询 + 3s burst 防抖 + WAL + 死信
  feishu_bridge.py      飞书 WS 长连接收消息 → inbox（去重 / 白名单 / 非文本占位）
  feishu_register.py    飞书扫码注册应用（官方 SDK device flow）
  feishu_typing.py      Typing 表情 + 未回复租约（重投 inbox）
  hooks/inbox_hook.py   参考 hook：阻塞等 inbox → 原子写游标 → wake

推送
  wechat_push.py        微信推送出口：5 分钟去重 + token 过期判定（退出码 2/3）
  feishu_push.py        飞书推送出口：requests 直调 + tenant token 缓存 + 清 Typing 租约
  outbox_lib.py         推送编排：outbox 幂等、token-state、微信+飞书并行双推

判定
  transcript_watcher.py 增量 tail 主会话 transcript → PUSH / SKIP / SKIP-OPT → 分发

保活
  supervisor.sh         飞书 bridge 循环拉起（约 2s 重启）
  ensure_bridge.sh      从 cron / exec 幂等拉起 supervisor（继承出口代理）

配置
  config.py             集中读取环境变量；`python3 config.py` 打印生效路径
  config.example.env    环境变量模板
  requirements.txt
```

## 依赖关系

```
poll_daemon.py ─┐
                ├─► ilink_client.py ─► config.py
wechat_push.py ─┘
transcript_watcher.py ─► outbox_lib.py ─► wechat_push.py / feishu_push.py ─► config.py
feishu_bridge.py ─┐
feishu_typing.py ─┴─► feishu_push.py ─► config.py
hooks/inbox_hook.py ─► config.py
```

## 跑起来之前

```bash
cp config.example.env .env
set -a; . .env; set +a
python3 config.py            # 确认路径
python3 -m py_compile *.py hooks/inbox_hook.py
```

各脚本的 `--help` 列出全部参数；需要按环境改写的地方在 `SKILL.md`「阶段 1」标出。
