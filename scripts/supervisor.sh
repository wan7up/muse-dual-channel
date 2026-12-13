#!/usr/bin/env bash
# 直接运行，或由 ensure_bridge.sh 在 cron / exec 的出口代理环境里拉起。
# 必须从 cron/exec 继承 HTTP(S)_PROXY 等出口代理变量，飞书 WS 长连接才能出网。
set -eu
cd -- "$(dirname -- "$0")"
BRIDGE_SCRIPT="feishu_bridge.py"
LOCKFILE="supervisor.lock"
if [[ ${1-} != --inherited-lock ]]; then
    exec 9>>"$LOCKFILE"
fi
flock -n 9 || exit 0

# 旧 watchdog 拉起的 bridge 可能仍在服务，等它退出，避免双连接。
while pgrep -fx "python3 -u $PWD/${BRIDGE_SCRIPT%.py}[.]py" >/dev/null; do
    sleep 2
done

while true; do
    status=0
    python3 -u "$PWD/$BRIDGE_SCRIPT" 9>&- || status=$?
    echo "bridge exited status=$status, restarting in 2s"
    sleep 2
done
