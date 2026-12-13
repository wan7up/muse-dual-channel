#!/usr/bin/env bash
# 通过 setsid/nohup 把受锁的 supervisor 从当前进程脱离，并继承调用方（cron/exec）
# 的出口代理环境变量；脱离后即使父进程退出，bridge 也能继续跑。
set -eu
cd -- "$(dirname -- "$0")"
LOCKFILE="supervisor.lock"
exec 9>>"$LOCKFILE"
if ! flock -n 9; then
    echo "already running"
    exit 0
fi
setsid nohup ./supervisor.sh --inherited-lock >>bridge.log 2>&1 </dev/null &
echo "started supervisor pid $!"
