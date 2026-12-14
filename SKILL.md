---
name: muse-dual-channel
description: 把一个有主会话 transcript 的 Muse/agent 同时接入微信 iLink 与飞书 Bot；本 skill 覆盖触发场景、分阶段搭建、日常运维、故障排查与验收标准。适用于「要给 agent 加微信和/或飞书渠道」「双渠道消息串了/重复了/漏了」「微信推送突然不通」这类请求。
---

# SKILL：Muse 双渠道（微信 iLink + 飞书 Bot）操作手册

本文件是给**别的 muse / agent** 照做的操作手册。配套代码在同仓库 `scripts/`，
每个脚本顶部写了它在链路里的位置；`README.md` 讲架构与限制。

> **一句话心智模型**
> 两条渠道都是「常驻收消息进程 → 落 `*-inbox.jsonl` → 阻塞 hook 唤起 agent →
> 主聊呈现 → `transcript_watcher` 判定主动消息并双推」。
> 渠道之间唯一的差别只在「收消息」和「推送出口」，后面的处理完全一样。

---

## 0. 触发场景：什么时候用这个 skill

在下列任一情况下加载并按本手册执行：

- 用户要求给 agent 接微信、接飞书，或两个都接。
- 已有单渠道，要补另一个渠道，并保证两者能**共存不串**。
- 出现这些症状：推送**重复**、主动消息**漏推**、微信回复跑到了飞书（或反向）、
  飞书 bridge 反复掉线、微信推送突然全部失败。
- 要给现有部署做**巡检 / 交接**（换 VM、重启后恢复）。

**不适用**：只想发一次性 webhook、不需要收消息、或 runtime 没有可 tail 的主会话
transcript（这种情况下 `transcript_watcher` 无法工作，只能手动推）。

---

## 1. 开始之前：先确认三件事

1. **出口代理**。poll daemon 与飞书 bridge 都必须从 cron / exec 拉起以继承代理环境变量；
   systemd 直接拉起没有代理，长轮询与飞书 WS 都会超时。先确认这台机器上
   `python3 scripts/ilink_client.py login ...` 能从终端联网。
2. **runtime transcript 格式**。打开主会话 jsonl 看一行是不是
   `{"type":"item","seq":N,"source":"<来源>","item":{...}}`，assistant 消息是不是
   `source="runtime"` + `item.role="assistant"`。不是的话，搭建时要改
   `transcript_watcher.py` 的 `trigger_from_line` 与 source 名单——这是全套代码里
   **最需要按环境改写**的一处。主聊的 widget 嵌入标记名不同，还要设
   `MUSE_WIDGET_MARKER`（清洗与去重共用，两侧必须一致）。
3. **谁是一号主人**。白名单、回复路由、去重都按「同一主人」前提设计。
   多人 / 多会话场景先读 `README.md` 的「已知可接受风险」，必要时升级方案再上。

---

## 2. 搭建步骤（分阶段，每阶段可独立验收）

### 阶段 0：配置与依赖

```bash
cp scripts/config.example.env scripts/.env
# 编辑 .env：至少确认 MUSE_WECHAT_ACCOUNT、MUSE_TRANSCRIPT_GLOB
set -a; . scripts/.env; set +a
pip install -r scripts/requirements.txt
python3 scripts/config.py      # 打印实际路径，确认没有指向意外位置
```

约定：所有状态默认在 `~/.muse-channels/` 下；凭据文件权限 0600。
**不要把任何凭据写进脚本或提交进仓库。**

### 阶段 1：微信收消息

```bash
python3 scripts/ilink_client.py login --account "$MUSE_WECHAT_ACCOUNT"
# 终端出二维码，用微信扫码确认；会话写入 $MUSE_WECHAT_SESSION_DIR/<account>.json

python3 scripts/poll_daemon.py --account "$MUSE_WECHAT_ACCOUNT"
```

验收：给机器人发一句文字，`wechat-inbox.jsonl` 应新增一行且 `status: pending`；
3 秒内连发多条应合并成一批（`burst: true`）。

- 多看/多账号就并行跑多个 `poll_daemon.py --account X`。
- 慢链路（网盘/小红书）与图片会先收到「正在处理」的即时 ack，属预期。

### 阶段 2：接上 hook（把 inbox 变化变成一次 agent 唤起）

用 `scripts/hooks/inbox_hook.py` 作为参考适配层，接到你的 runtime 的
hook / 事件机制上。契约（照抄，别改）：

- 阻塞等待 `*-inbox.jsonl` 变化，**内部等待上限 540s**，0.3s 粒度轮询。
- **wake 会直接退出脚本**，所以游标与状态必须在 wake **之前**写好，
  且用「临时文件 + rename」原子写。
- 同一 timestamp 的重复唤醒做抑制（参考实现里是 120s 窗口），否则会风暴。
- **改完 hook 脚本要等当前阻塞轮结束（最长约 540s）或下一条消息触发才加载新版**，
  不要因为「没生效」反复改。

### 阶段 3：飞书收消息

路线 A：官方扫码注册（自动建应用）：

```bash
python3 scripts/feishu_register.py
# 扫码确认后写 credentials.json（0600）
```

路线 B：开放平台手动建应用，写入凭据：

```json
{"client_id": "<应用 ID>", "client_secret": "<应用密钥>"}
```

然后：

```bash
# 白名单缺失 = 拒绝所有人（fail-closed）。先放行自己。
printf '%s\n' '<允许的用户标识>' > "$MUSE_FEISHU_ALLOWLIST"

# 前台确认：应打印 WS starting 且日志 connected
python3 scripts/feishu_bridge.py
```

验收：飞书里给机器人发一条消息，`feishu-inbox.jsonl` 新增一行；
重复事件不会重复入队；非白名单发送者在日志里看到 REJECT。

- **同一应用不要同时连两个长连接**：飞书 WS 是集群随机分流，多连接会串。
  接新连接前停掉旧的（例如别的网关的旧连接）。
- 生产用 `scripts/ensure_bridge.sh` 从 cron / exec 拉起：
  `supervisor.sh` 循环拉起 bridge（约 2s 重启），cron 每 5 分钟只兜底 supervisor 本身。
  拉起脚本必须**幂等**（绝对路径精确匹配进程），否则会堆出重复进程。

### 阶段 4：transcript watcher（主动推送 + 回复抽取）

```bash
python3 scripts/transcript_watcher.py --dry-run --replay --last-assistant 200
# 先看判定分布：PUSH 的是不是都该推？SKIP 的有没有误伤？
# 再常驻 dry-run 观察一段
python3 scripts/transcript_watcher.py --dry-run
# 确认后切 live
python3 scripts/transcript_watcher.py --live
```

路由规则（务必记住）：

| 场景 | 行为 |
| --- | --- |
| 定时任务 / proactive 主动消息 | **双推**：微信 + 飞书 |
| 微信来信的回复 | 只推微信；飞书侧 **SKIP** |
| 飞书来信的回复 | 只推飞书；微信侧 **SKIP**（主 agent 用 `feishu_push.py --reply` 发） |
| 用户主动对话的回复 | 不推任何渠道 |
| 未知来源 | 不推（fail-closed），记 `unknown_sources` 告警 |

### 阶段 5：保活 / 巡检

把 watchdog 挂到 cron（**用 exec 拉，继承代理**），由它负责：

- 微信 `poll_daemon × N` 存活；挂了重启，代码更新后重启。
- `transcript_watcher --live` 存活（`watcher.lock` 保证单实例）。
- 飞书 `supervisor.sh` 存活（bridge 的 2s 级重启由 supervisor 自己负责）。

watchdog 脚本要处理一个经典坑：**子进程会继承 flock 的 fd**。拉起 daemon 时必须
`9>&-` 关闭继承的锁 fd，否则 daemon 常驻持有锁，之后所有巡检都抢不到锁直接退出。

### 阶段 6：验收（清单）

- [ ] 微信发文字 → 3s 内 inbox 出现；连发合并成 burst。
- [ ] 飞书发消息 → inbox 出现；重复事件不入队；非白名单被拒。
- [ ] 主动消息（cron/proactive）→ 微信与飞书**各收到一次**，无重复。
- [ ] 微信来信 → 只回微信，飞书无副本。
- [ ] 飞书来信 → 只回飞书，微信无副本。
- [ ] 重启 watcher / bridge → **只恢复触发状态，不重放历史补推**。
- [ ] 微信 token 过期时段 → outbox 出现 `dropped_token_expired`，
      用户再发一句微信文字后，下一次推送自动恢复。
- [ ] `push.log` / `outbox.jsonl` 里没有重复条目（核对要等 watcher 动手后 ≥2 分钟）。

---

## 3. 日常运维

### 状态文件速查

| 文件 | 位置（默认） | 用途 |
| --- | --- | --- |
| `wechat-inbox.jsonl` | `~/.muse-channels/` | 微信收件箱：`pending → notified → done` |
| `feishu-inbox.jsonl` | `~/.muse-channels/` | 飞书收件箱 |
| `outbox.jsonl` | `~/.muse-channels/wechat/` | 每条 PUSH 的落痕：`sent` / `dropped_token_expired` / `failed` |
| `push.log` | `~/.muse-channels/wechat/` | 微信推送口志 |
| `cursor.json` / `watcher-status.json` | `~/.muse-channels/wechat/` | watcher 游标 / 运行状态（健康检查读它） |
| `token-state.json` | `~/.muse-channels/wechat/` | 微信 token 过期周期 marker |
| `seen_ids.txt` | `~/.muse-channels/feishu/` | 飞书 message_id 去重 |
| `typing_pending.json` | `~/.muse-channels/feishu/` | 未回复租约 |
| `credentials.json` | `~/.muse-channels/feishu/` | 飞书应用凭据（0600） |

### 例行检查

```bash
# watcher 自身状态 + 未知来源告警
cat ~/.muse-channels/wechat/watcher-status.json

# 最近推送结果分布
tail -n 50 ~/.muse-channels/wechat/push.log
grep -c dropped_token_expired ~/.muse-channels/wechat/outbox.jsonl

# 微信进程
pgrep -af 'poll_daemon.py'
# 飞书进程：应恰好 1 个 bridge，且父进程是 supervisor.sh
pgrep -af 'feishu_bridge.py'; pgrep -af 'supervisor.sh'
```

### 代码更新

- `poll_daemon` / `transcript_watcher`：改完等 watchdog 的「代码更新检测」自动重启，
  或手动 kill 让 watchdog 拉起；注意别把 flock fd 传下去。
- `feishu_bridge`：kill 掉，supervisor 2 秒内拉起新代码。
- **hook 脚本**：要等当前阻塞轮结束（最长 540s）才加载新版。
- 改 `outbox_lib` / `wechat_push` / `feishu_push` 后，重启 watcher 与 push 相关进程。

---

## 4. 故障排查

### 症状 → 检查 → 处置

**微信没反应**

1. `pgrep -af 'poll_daemon.py'`：该账号的 daemon 在不在、是不是 python 本体
   （别匹配到 shell wrapper）。
2. tail 该账号的 poll 日志：长轮询是否报错、是否 `ret=-14`（会话失效，需重新扫码）。
3. `wechat-inbox.jsonl` 里该账号是否卡在 `pending`。
4. hook 是否在阻塞运行（`pgrep -af inbox_hook`）。

**飞书没反应**

1. `pgrep -af 'feishu_bridge.py'` 应**恰好 1 个**，父进程是 `supervisor.sh`。
2. tail bridge 日志看 WS 是否 `connected`。
3. `allowlist.txt` 是否包含发送者的用户标识；文件缺失则**全部拒绝**（fail-closed）。
4. 去重游标 `seen_ids.txt` 与 `feishu-inbox.jsonl` 行数是否对得上。

**重复推送**

1. 先确认核对时机：主聊消息发出后**至少等 2 分钟**再查，抢跑是假阴性。
2. 查 `outbox.jsonl` 的 `trigger` / `reason`，看是手动推和 watcher 推撞了，
   还是游标没推进导致重复判定。
3. `push-dedup.jsonl` 是否生效；去重是**推送出口**的职责，5 分钟窗口 +
   前缀判重（较短一方 ≥30 字）。刻意重发加 `--force`。
4. 典型根因：主 agent 在要推送的消息里写了「微信也推了」这类确认句，
   watcher 把同轮后续气泡拼进副本，构成前缀关系才被去重兜住。
   **不要写这类确认句，确认只记日志。**

**漏推（该推的没推）**

1. `watcher-status.json` 的 `unknown_sources` 是否有新来源 → 触发源不认识会 fail-closed。
   新 source 会随 runtime 演进反复出现（如 2026-12-14 的 `runtime.inference_retry_notice`，
   只是运行时催 agent 回话的内部提醒），属常态小故障：确认它不携带用户/交接内容后加进
   `KNOWN_SOURCES`，再清掉 `cursor.json` 与 `watcher-status.json` 里的 `unknown_sources`
   记录并重启 watcher（必须停 watcher 时清，它启动时会从 cursor 读回计数并重写）。
2. 主动交接有**两种**来源：`runtime.proactive_worker_handoff` 与
   `runtime.self_improvement`（`job_id` 以 `proactive` 开头）。只认一种必漏。
3. `background_exec` / `subagent_progress` 应**继承**原触发源，不要重置成无。
4. `outbox.jsonl` 有没有对应 `seq` 的记录；没有说明 watcher 没看到或判成 SKIP。
5. 用 `--replay --last-assistant N --report-json r.json` 离线复核判定。

**串推（微信回复跑到飞书 / 反向）**

1. 微信来信的回复在 watcher 里有双保险：**触发源**（`proactive_weixin`）
   + **文本格式**（主聊以 `用户：` / `muse：` 呈现）。被 cron 交接冲掉触发源时靠格式兜底。
2. 飞书来信回复必须是「`用户（飞书）`」格式，watcher 一律 SKIP；
   同时确认主 agent 用的是 `feishu_push.py --chat-id ... --reply`。
3. 混合 turn 的极端串台属已知可接受风险，见 `README.md`。

**微信推送突然全部失败**

1. 大概率是 **context token 过期**（约 21–25 小时，跟用户最后一次**文字**发言走；
   语音 / 表情 / 链接卡片不刷新）。
2. 看 `token-state.json` 的 `expired_cycle` 与 `outbox.jsonl` 的 `dropped_token_expired`。
3. **这是预期行为**：过期时段消息直接丢弃，不积压、不补推、不发保活提醒；
   用户下次发一句微信文字带来新 token 后自动恢复。不要为此改代码。
4. 唯一要做的是确认「恢复检测」没坏：新 token 到来后 `expired_cycle` 应被清空。

**改了 hook / 代码像没生效**

- hook：等当前阻塞轮结束（最长 540s）或下一条消息触发。
- poll / watcher：等 watchdog 的代码更新检测，或手动 kill 重启。
- bridge：kill 后 supervisor 2 秒拉起。
- 确认新进程确实加载了新文件：看进程启动时间晚于文件 mtime。

### 排查红线

- 不要在要推送的消息正文里写「已同步到 X」这类确认句。
- 不要手动推主动消息来「兜底」：会绕过 watcher 判定并撞去重。
- 不要只凭「刚查过没重复」下结论，要等 ≥2 分钟。
- 不要用 systemd 直拉 poll daemon / bridge（没有代理会超时）。
- 不要在未知 source 上直接加白名单，先确认来源再加。

---

## 5. 迁移 / 交接检查表

换机器或交接给下一个 agent 时，按顺序确认：

1. `.env` 与 `credentials.json`（0600）已就位，`python3 scripts/config.py` 路径正确。
2. 微信会话文件（`$MUSE_WECHAT_SESSION_DIR/<account>.json`）已随迁；没有就重新扫码。
3. `cursor.json` 随迁与否决定「只处理新消息」还是重新定位；**迁移不该重放历史**。
4. `feishu` 的 `seen_ids.txt` 与 `allowlist.txt` 随迁。
5. cron / exec 里的 watchdog 条目已重建，且确认继承代理。
6. 按「阶段 6 验收清单」逐条过一遍。

---

## 6. 关键参数速查

| 参数（env 变量） | 默认 | 说明 |
| --- | --- | --- |
| `MUSE_WECHAT_BURST_WINDOW` | 3.0s | 同一发送者连续消息合并窗口 |
| `MUSE_WECHAT_DEDUP_WINDOW` | 300s | 推送去重窗口 |
| `MUSE_WECHAT_DEDUP_MIN_PREFIX` | 30 字 | 前缀判重的最短字数 |
| `MUSE_FEISHU_LEASE_SECS` | 240s | 未回复多久重投一次 |
| `MUSE_FEISHU_LEASE_MAX_RETRIES` | 3 | 最多重投几次 |
| `MUSE_FEISHU_TOKEN_REFRESH_MARGIN` | 300s | 飞书 token 提前刷新余量 |
| `MUSE_WATCHER_POLL_INTERVAL` | 2.0s | transcript tail 轮询间隔 |
| `MUSE_WATCHER_STALE_HOURS` | 24h | transcript 多久没更新算 stale |
| `MUSE_WIDGET_MARKER` | `widget_embed` | 主聊 widget 标记前缀；须与 runtime 一致 |
| `MUSE_PUSH_TIMEOUT` | 65s | 推送子进程超时；双推 join 上限 70s |

hook 侧固定量（代码里，不属于 env）：阻塞等待上限 **540s**、轮询粒度 **0.3s**、
同 timestamp 重复唤醒抑制 **120s**。
