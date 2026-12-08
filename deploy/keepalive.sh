#!/bin/sh
# Keeps the collaboration server running. Plesk scheduled task (subscription of the domain), every minute.
# The server exits by itself when app/app.mjs changes (deploy); this script then starts the new version.
# the vhost directory of the collaboration domain = where this script lives
ROOT="$(cd "$(dirname "$0")" && pwd)"
NODE=/opt/plesk/node/24/bin/node
cd "$ROOT" || exit 1
mkdir -p run logs data
PID=$(cat run/app.pid 2>/dev/null)
if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
	exit 0
fi
# keep the log small
if [ -f logs/app.log ] && [ "$(wc -c < logs/app.log)" -gt 5000000 ]; then
	mv -f logs/app.log logs/app.log.1
fi
set -a
[ -f config.env ] && . ./config.env
set +a
nohup "$NODE" app/app.mjs >> logs/app.log 2>&1 < /dev/null &
echo $! > run/app.pid
echo "$(date -u '+%Y-%m-%d %H:%M:%S') started pid $!" >> logs/app.log
