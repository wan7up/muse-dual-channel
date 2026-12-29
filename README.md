# 把 Muse 接进微信 + 飞书双渠道（WeChat iLink + Feishu/Lark Bot）

> **归档说明（2026-12-29）**：作者本人已停用这两个渠道（微信于 2026-12-14 暂停、
> 飞书于 2026-12-29 停用，日常改用 Muse APP）。本仓库保留作记录与参考，
> 不再维护更新；代码为停用前的最新版，含渠道暂停标志（见下「停用/暂停一个渠道」）。
> 架构与实测记录见 [`ARCHITECTURE.md`](ARCHITECTURE.md)。

**微信 iLink 官方协议 + 飞书 Bot 双渠道接入 Muse（Meta 个人 AI 助理）**：
微信里能聊、飞书里也能聊，主动消息（定时播报、提醒、日报）自动双推两边，
带去重、防漏、防串渠道。飞书渠道**没有微信 context_token 约 21–25 小时过期、
过期推送直接丢弃的限制**——微信 token 过期时飞书照常送达，这是双渠道的核心卖点。

把 Muse（或任何有主会话 transcript 的 agent）同时接到**微信**和**飞书**，
两条渠道**同构**、可并存、可只推其中一条。这个仓库是一份**脱敏参考实现**：
所有 token、ID、账号、密钥都参数化到环境变量，脚本里没有任何真实凭据或个人信息。

- 想直接照着搭：看 [README 快速开始](#快速开始)，细节看 [`SKILL.md`](SKILL.md)。
- 想理解为什么这么设计：看下面的[架构](#架构)与[设计原则](#设计原则)。
- 想看代码：`scripts/` 下每个文件顶部都写了它在链路里的位置。

---

## 这个仓库解决什么问题

单渠道接入的常见痛点，双渠道会放大：

1. **收消息**要长连接 / 长轮询 + 断线自愈，且不能秒回、不能刷屏。
2. **回复**必须回到正确的渠道：微信来信回微信，飞书来信回飞书，主动播报两边都发。
3. **主动消息**（定时任务播报、提醒、日报）来自 agent 主会话，需要有一个进程盯着主会话，
   把「这一轮是主动触发」的 assistant 消息自动同步到渠道，而不是靠主 agent 手动推。
4. **微信的 context token 只有约 21–25 小时寿命**（跟着用户最后一次微信文字发言走），
   过期后推送直接失败；飞书则没有这个限制。两边的失败语义必须分开处理。

仓库给出的答案：两条渠道各自「收消息 → 落 inbox → 阻塞 hook 唤起 agent」，
主会话里再由一个 `transcript_watcher` 统一判定「这条要不要推、推哪边」。

---

## 架构

```
                        微信侧 (iLink)                          飞书侧 (Bot)
  ┌──────────────────────────────────────────┐   ┌──────────────────────────────────────┐
  │ poll_daemon × N（每个账号一个）           │   │ feishu_bridge（WS 长连接，单实例）     │
  │  长轮询 getupdates                        │   │  supervisor.sh 循环拉起（~2s 重启）    │
  │  ├─ 3s burst 防抖，独立 flush 线程        │   │  ├─ message_id 去重（落盘）            │
  │  ├─ WAL / 死信 / 慢链路立即 ack           │   │  ├─ 非文本占位、post 富文本解析        │
  │  └─ 写 wechat-inbox.jsonl                 │   │  ├─ 发件人白名单（缺失=拒绝所有人）    │
  └───────────────────┬──────────────────────┘   │  └─ 写 feishu-inbox.jsonl + Typing 租约 │
                      │                           └───────────────┬──────────────────────┘
                      ▼                                           ▼
            hook: 阻塞等 inbox 变化（≤540s，0.3s 粒度；wake 前原子写游标）
                      │                                           │
                      └──────────────────┬────────────────────────┘
                                         ▼
                              worker 转交 → agent 主会话
                          主聊呈现： 「用户：… / muse：…」
                                    「用户（飞书）：… / muse：…」
                                         │
                                         ▼
                         transcript_watcher （盯主会话 transcript）
                         判定：PUSH / SKIP / SKIP-OPT
                                         │
              ┌──────────────────────────┴──────────────────────────┐
              ▼                                                     ▼
     wechat_push.py（去重 + token 判定）                  feishu_push.py（HTTP + token 缓存）
              │                                                     │
              └──────────────► 微信用户             飞书用户 ◄───────┘
```

主动消息由 `outbox_lib.push_live_entry` 把微信线程与飞书线程**并行**发出并各自记录状态。

### 微信链路关键点

- `poll_daemon.py`：长轮询 `ilink/bot/getupdates`；同一发送者 **3 秒防抖**，独立 flush
  线程把一批消息合并写入 `wechat-inbox.jsonl`（`status: pending → notified → done`）。
- 慢链路（网盘/小红书等）和图片会**立即 ack**「正在处理」，不占用防抖窗口。
- WAL：flush 前先落盘，崩溃后重放未 flush 的消息；连续重试 5 次失败进死信。
- flush 线程若意外退出，主进程自杀，交给 watchdog 重启（防静默丢消息）。
- 回复：`transcript_watcher` 按主聊里固定的「`用户：…` / `muse：…`」格式抽出正文，
  调 `wechat_push.py` 推回微信。

### 飞书链路关键点

- `feishu_bridge.py`：官方 `lark_oapi` WS 长连接，只收不回，落 `feishu-inbox.jsonl`。
- `supervisor.sh` 循环拉起 bridge（约 2 秒重启）；cron 每 5 分钟只兜底 supervisor 本身。
  拉起脚本要**幂等**（用绝对路径精确匹配进程），否则会堆出重复进程。
- **必须从 cron / exec 拉起以继承出口代理**；systemd 直接拉起没有代理，WS 连接必超时
  （微信 poll daemon 是同一个坑）。
- 做三件事：`message_id` 去重（落盘 `seen_ids.txt`）、非文本消息占位、
  发件人白名单（`allowlist.txt` 缺失即**拒绝所有人**，fail-closed）。
- `feishu_push.py`：`requests` 直调 HTTP + `tenant_access_token` 缓存
  （遵守 `expire`，提前刷新），不 import 整个 SDK —— SDK 启动是秒级，直调是毫秒级。
- `feishu_typing.py`：收到消息登记 pending 租约 + 加 `Typing` 表情；超时未回复就把消息
  重新入队 inbox 触发新一轮 hook；回复后清租约撤表情。
- 飞书长连接是**集群模式随机分流**：同一个应用如果还连着别的长连接（例如另一个网关），
  消息只会落到其中一个，会串。接新连接前先停掉旧连接。

### 主动推送判定（`transcript_watcher`）

`transcript_watcher` 增量 tail 主会话 transcript（`type: item` 的行），维护「本轮触发源」：

| 触发来源 | 处理 |
| --- | --- |
| 定时任务交接（`scheduler.cron`） | PUSH（主动消息） |
| `runtime.proactive_worker_handoff` 且 `hook_id: weixin-inbox` | PUSH（微信来信的回复） |
| 同上但 `hook_id: feishu-inbox` | PUSH 判定，但出口**跳过飞书**（回复已由主 agent 用 push 脚本发过） |
| `runtime.self_improvement` 且 `job_id` 以 `proactive` 开头 | PUSH（另一种主动交接，只认一种会漏推） |
| 用户主动输入（`runtime` + `role: user`） | SKIP |
| `background_exec` / `subagent_progress` | SKIP-OPT（继承原触发源，不重置） |
| 未知 source | fail-closed：不沿用旧触发源，默认不推，记入 `unknown_sources` 告警 |

另有格式双保险：主聊里以 `用户：…` + `muse：…` 呈现的微信回复会被抽出 `muse：` 之后的正文
推微信（不依赖触发源，防止中途插入的 cron 交接把触发源冲掉）；`用户（飞书）…` 一律 SKIP；
以 `muse：` 开头的文本视为已在微信回过，绝不重推。

---

## 设计原则

1. **两渠道同构，没有内置捷径。** 微信靠 poll daemon + inbox + hook，飞书靠 WS bridge +
   inbox + hook，后面的处理完全一样。不要试图给某个渠道写「直连主流程」的特殊分支。
2. **收消息与回复解耦。** 收消息只负责落 inbox 并唤起 agent；回复权留给主流程，
   这样连续消息可以先攒批、只回一次，不会秒回刷屏。
3. **未知来源 fail-closed。** trigger 不认识 → 不推；白名单文件缺失 → 拒绝所有人。
   宁可漏推，不可误推。
4. **幂等 + 原子写。** 游标、去重、outbox 都用 flock + tmp+rename；重启只恢复触发状态，
   **绝不重放历史消息补推**。
5. **去重是推送出口的职责。** 同一内容 5 分钟内只发一次；一方是另一方前缀且短方 ≥30 字
   也算重复（因为 watcher 可能把同一轮的后续气泡拼进来）。刻意重发加 `--force`。
6. **不要在被推送的消息里写「微信也推了」这类确认句** —— watcher 会把同轮气泡拼进副本，
   微信那头读到的是废话；确认只记日志。
7. **过期即丢弃，不积压不补推。** 微信 token 过期时段的消息直接落
   `dropped_token_expired`；用户下次发微信文字带来新 token 后自动恢复。
   恢复检测是自失效的（按 token 时间戳记 cycle），不需要探活或人工干预。
8. **核对重复要等 watcher 动手。** 主聊消息发出后至少等 2 分钟再查 `push.log` + `outbox.jsonl`，
   抢跑查是假阴性。

---

## 快速开始

> 详细的分步操作、hook 契约、运维与排障见 [`SKILL.md`](SKILL.md)。下面是 10 分钟版。

### 0. 前置

- Python 3.10+，`curl` 二进制（微信网关会 RST Python urllib 的 TLS 指纹，所以 HTTP 层走 curl）。
- 出站代理：poll daemon 与飞书 bridge 都**必须从 cron / exec 拉起**以继承代理环境变量；
  systemd 直拉没有代理会超时。
- `pip install -r scripts/requirements.txt`（`requests`、`qrcode`、`lark_oapi`）。

### 1. 配置

```bash
cp scripts/config.example.env scripts/.env      # 或直接 export
set -a; . scripts/config.example.env; set +a
python3 scripts/config.py                        # 打印实际生效的路径，自检
```

所有可调项都在 `scripts/config.py` 顶部集中读取环境变量，脚本本身不含任何硬编码凭据。

### 2. 微信 iLink

```bash
# 扫码登录，会话落在 $MUSE_WECHAT_SESSION_DIR/<account>.json（0600）
python3 scripts/ilink_client.py login --account default

# 常驻收消息（每个账号一个进程），burst 防抖后写 wechat-inbox.jsonl
python3 scripts/poll_daemon.py --account default
```

配置一个阻塞等待 `wechat-inbox.jsonl` 变化的 hook（见 `scripts/hooks/inbox_hook.py`），
由它唤起 agent。hook 内等待上限 540s、0.3s 粒度；**游标必须在 wake 前原子写好**，
因为 wake 会直接退出脚本。

### 3. 飞书 Bot

路线 A（官方扫码注册，自动建应用）：

```bash
python3 scripts/feishu_register.py     # 终端出二维码，扫码后写 credentials.json（0600）
```

路线 B（开放平台手动建应用）：把凭据写成
`$MUSE_FEISHU_STATE_DIR/credentials.json`：

```json
{"client_id": "<你的应用 ID>", "client_secret": "<你的应用密钥>"}
```

然后：

```bash
# 白名单缺失 = 拒绝所有人。一行一个允许的发送者标识。
printf '%s\n' '<允许的用户标识>' > "$MUSE_FEISHU_STATE_DIR/allowlist.txt"

# 前台跑一次确认 WS connected；生产用 ensure_bridge.sh 从 cron/exec 拉起
python3 scripts/feishu_bridge.py
```

### 4. 主动推送 watcher

```bash
# 先 dry-run 观察判定分布，确认 PUSH 的都是该推的
python3 scripts/transcript_watcher.py --dry-run

# 再切 live：主动消息双推微信 + 飞书
python3 scripts/transcript_watcher.py --live
```

前提是你的 runtime 的 transcript 行格式与 `transcript_watcher.py` 顶部的约定一致；
不一致就改 `TRANSCRIPT_GLOB` 与 `trigger_from_line` 的 source 名单（这是整套代码里
**最需要按环境改写**的一处）。主聊的 widget 嵌入标记名不同，还要设
`MUSE_WIDGET_MARKER`。

### 5. 保活

用 cron / exec（继承代理）周期调用 watchdog，watchdog 负责：
微信 poll daemon × N、transcript watcher、飞书 supervisor 的存活与「代码更新后重启」。
飞书 bridge 的 2 秒级重启由 `supervisor.sh` 负责，cron 只兜底 supervisor 本身。

---

## 渠道限制（重要）：微信约 24h token，飞书无限制

| | 微信 iLink | 飞书 Bot |
| --- | --- | --- |
| 推送 token 寿命 | **约 21–25 小时**，随用户**最后一次文字发言**刷新 | `tenant_access_token` 自动续期，**无此限制** |
| 什么刷新 token | **只有文字消息**；语音 / 表情 / 链接卡片**不刷新** | — |
| token 过期时的行为 | 微信侧失败即**丢弃**（`dropped_token_expired`），不积压不补推 | 不受影响；同一轮主动消息的飞书副本仍正常到达 |
| 如何恢复 | 用户下次发一句微信文字，新 token 自动带来，下一代推送自动成功 | — |
| 其他 | 网关对 Python urllib 的 TLS 指纹会 RST，HTTP 走 curl | WS 长连接集群随机分流，同一应用多连接会串；必须继承出口代理 |

所以：**微信适合「用户最近活跃时」的主动播报**，长时间静默后微信会丢推送属预期行为；
重要消息请以主聊为准，微信只是镜像。双推时微信过期只影响微信副本，飞书副本仍会正常到达。

---

## 目录结构

```
muse-dual-channel-skill/
├── README.md                  # 本文件
├── SKILL.md                   # 给别的 muse 的操作手册（触发场景 / 搭建 / 运维 / 排障）
├── .gitignore                 # 忽略 .env、凭据与全部运行状态
└── scripts/
    ├── README.md              # 脚本与链路位置对照
    ├── config.py              # 集中配置（全部来自环境变量）
    ├── config.example.env     # 环境变量模板
    ├── requirements.txt
    ├── ilink_client.py        # 微信 iLink 底层客户端（登录/轮询/发送）
    ├── poll_daemon.py         # 微信收消息常驻进程（burst 防抖 + WAL）
    ├── wechat_push.py         # 微信推送出口（去重 + token 判定）
    ├── outbox_lib.py          # outbox / token-state / 双推
    ├── transcript_watcher.py  # 主会话监听 + 触发源判定 + 分发
    ├── feishu_bridge.py       # 飞书 WS 收消息 → inbox
    ├── feishu_push.py         # 飞书推送出口（HTTP + token 缓存 + Typing 清理）
    ├── feishu_typing.py       # Typing 表情 + 未回复租约
    ├── feishu_register.py     # 飞书扫码注册应用
    ├── supervisor.sh          # 飞书 bridge 循环拉起
    ├── ensure_bridge.sh       # 从 cron/exec 幂等拉起 supervisor
    └── hooks/
        └── inbox_hook.py      # 阻塞等 inbox 变化 → 原子写游标 → wake（参考适配层）
```

---

## 脱敏说明

- 所有真实 token / ID / 密钥 / 账号 / 路径 / 时间戳都已移除或参数化。
- 账号默认值是 `default`，路径默认在 `~/.muse-channels/` 下。
- 飞书凭据只以 `client_id` / `client_secret` 形式从环境变量或 0600 JSON 读取；
  源码里只有字段名，没有任何字段值。
- 自查：用敏感词检索整仓（机器人标识、用户标识、应用密钥字段、历史账号名等关键词），
  应无输出。可自行组织检索命令；关键词刻意不写进本文件，避免自匹配。

---

## 已知可接受风险

- **混合 turn 的文本判定可能串台**（同一主人的极端情况；家人微信与飞书同轮时更明显）。
- 消息进内存 buffer 后、3 秒窗口内进程崩溃会丢（游标已落盘）。
- `SIGTERM` 时不做 flush；flush 部分成功后重试可能重复写 inbox。
- 持续连发会不断推迟 flush（没有 burst 最大时长）。
- 双推 join 超时后飞书线程仍可能发送成功（窗口极小）。
- 飞书 token 被吊销时，缓存最多用到过期前刷新余量；失败会在 outbox 留痕。
- 日志无轮转、inbox 无限增长，长期跑要自己加清理。
- 飞书 Typing 租约是单人单会话假设：多发/快速连发时可能有 FIFO 错配、去重冲突、
  hook 截断重放、无限重投无退避；多人场景建议升级 SQLite 状态机。
- 不同 runtime 的 widget 嵌入标记名可能不同；清洗与去重共用 `MUSE_WIDGET_MARKER`，
  部署时按实际标记设置，否则消息可能清洗不干净、或同一内容被当成两条。
- worker 转交约 10 秒是平台机制，两渠道都有，删不掉；脚本层的秒回执是假快，
  正式回复慢在唤起 agent。

## 参考

- 微信：腾讯 iLink Bot 协议（`ilinkai.weixin.qq.com`）；HTTP 层走系统 `curl`。
- 飞书：官方 `lark_oapi` SDK 的 WS 长连接与扫码注册（`scene.registration.register_app`），
  推送走 `im/v1/messages` 与 `auth/v3/tenant_access_token/internal`。

本仓库是社区经验的脱敏整理，不含任何上游源码或私有实现。


## 停用/暂停一个渠道

两个推送出口都认暂停标志文件（路径可用 `MUSE_WECHAT_PAUSED_FLAG` /
`MUSE_FEISHU_PAUSED_FLAG` 覆盖，默认在各自 state 目录下）：

```bash
touch ~/.muse-channels/wechat/WECHAT_PAUSED    # 微信推送立即跳过，输出 PUSH_PAUSED
touch ~/.muse-channels/feishu/FEISHU_PAUSED    # 飞书推送立即跳过，输出 PUSH_PAUSED
```

`outbox_lib` 见标志返回 `("skipped", "WECHAT_PAUSED"|"FEISHU_PAUSED")`，
不误报 sent、不积压补推。恢复 = 删除标志文件并重新拉起常驻进程
（poll daemon / bridge / watcher）与相关 cron/hook。停用时记得同时停掉
常驻进程与保活任务，否则保活 cron 本身会持续占用调度额度。
