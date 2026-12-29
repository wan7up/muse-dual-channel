# 双渠道架构记录（2026-12-12 定版，2026-12-29 归档）

> 作者本人已停用微信（2026-12-14 暂停）与飞书（2026-12-29 停用）渠道，
> 本文件保留作记录/参考，不再维护更新。路径均为示意，按 `scripts/config.py`
> 的环境变量替换。

## 链路全貌（两渠道同构，没有"内置 hook"捷径）

- 微信：poll_daemon × N（每个账号一个，长轮询 + 3 秒防抖独立 flush 线程）
  → wechat-inbox.jsonl（status pending→notified→done）→ hook 阻塞等文件变化
  （540s 上限，约 0.3s wake，同 timestamp 120s 抑制重复唤醒）→ worker 转交
  → 主聊「用户：/muse：」呈现 → transcript_watcher 按格式抽 muse：正文自动推回微信。
- 飞书：bridge（supervisor 循环拉起，2 秒重启；保活 cron 只兜底 supervisor）
  WS 长连接 → feishu-inbox.jsonl（message_id 去重落盘、非文本占位、post 富文本
  解析、发件人白名单缺失即拒绝所有人）→ hook 阻塞等待（游标在 wake 前原子写）
  → worker 转交 → 主聊「用户（飞书）：/muse：」→ 回复带 --reply 推回并清租约。
- 主动推送：watcher 判定 PUSH → outbox_lib 双推并行（飞书线程 + 微信，join 70s）；
  微信来信回复不推飞书；飞书来信回复不推任何渠道（双保险：触发源 + 格式 SKIP）；
  微信 token 过期丢弃不补推，飞书不受影响。推送去重为前缀判重
  （一方为另一方前缀且短方 ≥30 字算重复），手动推与 watcher 推共用同一出口。

## 关键参数与实测

- 微信防抖 3 秒准时 flush（原被长轮询拖到平均约 20 秒）；flush 线程死了主进程
  自杀等 watchdog 重启；毒消息重试 5 次入死信。消息先落盘再推进游标（WAL），
  崩溃不静默丢消息。
- feishu_push：requests 直调 HTTP，token 缓存（600 权限，提前 300s 刷新），
  启动约 0.08 秒（原 SDK import 约 10.7 秒），真实推送约 1.6–1.8 秒。
  默认目标 = 最新 p2p 会话。
- hook 阻塞等待：脚本超时 600s，内部 540s 等待、0.3s 粒度查文件；wake 直接
  退出脚本，游标/状态必须在 wake 前写。改 hook 脚本后要等当前阻塞轮结束
  （最长 540s）或消息触发才加载新版。
- worker 转交约 10 秒是平台机制，两渠道都有，删不掉。
- bridge/poll daemon 必须从 cron/exec 拉起以继承出口代理；systemd 无代理必超时。
- 新的未知 source 会随 runtime 演进反复出现（如 2026-12-14 的
  `runtime.inference_retry_notice`）：确认不携带用户/交接内容后加进
  `KNOWN_SOURCES`，清 cursor/status 里的 unknown 记录并重启 watcher。

## 飞书 Typing + 租约（2026-12-13）

- bridge 收到消息：登记 pending 租约（文件锁）+ 加 Typing reaction + 租约线程。
- 4 分钟未回复：retry 入队 inbox 触发 hook 重投，循环；回复后注销；
  bridge 启动 rearm 租约。
- 回复飞书必须带 --reply 才清租约/撤表情；主动推送不带，避免误清。
  连发按最旧一条清。
- 已知遗留：FIFO 错配、去重冲突、hook 截断重放、无限重投无退避。
  单人单会话场景可接受，多人再升级 SQLite 状态机。

## 微信三功能（2026-12-18 落地，离线测试过、未真发实测）

- Markdown 直发：clean_text 不再剥粗体/标题/链接（微信客户端能渲染），
  checkbox 转普通列表；去重 normalize 不变。
- Typing 指示：getconfig 票据缓存 9 分钟 + sendtyping；推送默认发送前亮
  typing（失败不阻断）；poll 落盘后异步亮。
- 主动推媒体：getuploadurl → AES-128-ECB → CDN → sendmessage 媒体 item
  （注意上传/消息枚举不同、密钥 base64(hex) 两坑）；图片/文件走同一去重
  （路径+大小+mtime），上限 100MB。

## 停用记录

- 微信：2026-12-14 暂停。poll daemon 与相关 cron/hook 全停，
  `WECHAT_PAUSED` 标志使推送出口跳过。恢复 = 删标志、重开 cron/hook、
  拉起 daemon、用户在微信发一句刷新 context_token。
- 飞书：2026-12-29 停用。bridge/supervisor 进程停、保活 cron 与收件 hook
  禁用、`FEISHU_PAUSED` 标志使推送出口与 outbox 跳过。恢复 = 删标志、
  重开保活与 hook、从 cron/exec 拉起 bridge。
- 教训：保活 cron 每 5 分钟一次 = 288 次/天，会吃掉调度日额度并挤掉
  一次性任务；停用渠道时保活任务必须一并停。

## 已知可接受风险

- 混合 turn 时 watcher 文本判定可能串台（同一主人前提下极端情况）。
- flush 部分成功重试可能重复写 inbox；无 burst 最大时长（持续连发延迟 flush）。
- 双推 join 超时后飞书线程仍可能发送成功（窗口极小）。
- 飞书 token 被吊销时缓存用到过期前 300s，失败在 outbox 留痕。
- 日志无轮转、inbox 无限增长、supervisor 无指数退避。

## 故障排查速查

- 微信没反应：查 poll_daemon 进程、inbox status 是否卡 pending、
  hook 是否在阻塞运行、WECHAT_PAUSED 标志是否误留。
- 飞书没反应：bridge 应恰好 1 个且父进程为 supervisor；看 WS connected；
  allowlist 是否含发送者；游标与 inbox 行数是否一致；FEISHU_PAUSED 是否误留。
- 重复唤醒/回复：先查游标是否推进、重复唤醒抑制、watcher 判定记录。
- 改代码后：poll/watcher 靠 watchdog 代码更新检测重启；bridge 杀进程后
  supervisor 2 秒拉起；hook 等当前轮结束。
