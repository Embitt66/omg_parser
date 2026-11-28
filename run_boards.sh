#!/usr/bin/env bash
# boards poller control: start | stop | restart | status | logs [n] | once | supervise
# `start` is idempotent. boards.py --loop polls every 30 min; this supervisor restarts it on crash.
set -u
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="$DIR/venv/bin/python"
LOGS="$DIR/logs"; STATE="$DIR/state"
SUP_PID="$STATE/boards_supervisor.pid"; CHILD_PID="$STATE/boards.pid"
LOCK="$STATE/boards_supervisor.lock"
INTERVAL="${BOARDS_INTERVAL:-1800}"
mkdir -p "$LOGS" "$STATE"

alive() { [ -f "$1" ] && kill -0 "$(cat "$1" 2>/dev/null)" 2>/dev/null; }
ts() { date '+%F %T'; }
rotate() { local f="$1"; [ -f "$f" ] || return 0
  [ "$(stat -c %s "$f")" -gt 5242880 ] || return 0
  for i in 2 1; do [ -f "$f.$i" ] && mv -f "$f.$i" "$f.$((i+1))"; done; mv -f "$f" "$f.1"; }

supervise() {
  exec 9>"$LOCK"
  flock -n 9 || { echo "$(ts) boards supervisor already running"; exit 0; }
  echo $$ > "$SUP_PID"
  local child=0 backoff=30
  trap 'echo "$(ts) boards supervisor stopping"; [ $child -gt 0 ] && kill -TERM $child 2>/dev/null; wait $child 2>/dev/null; rm -f "$SUP_PID" "$CHILD_PID"; exit 0' TERM INT
  while true; do
    rotate "$LOGS/boards_supervisor.log"; rotate "$LOGS/boards.err"
    local started=$(date +%s)
    echo "$(ts) starting boards.py --loop --interval $INTERVAL"
    "$PY" "$DIR/boards.py" --loop --interval "$INTERVAL" --log-file "$LOGS/boards.log" >/dev/null 2>>"$LOGS/boards.err" &
    child=$!; echo $child > "$CHILD_PID"
    wait $child; local rc=$?
    child=0; rm -f "$CHILD_PID"
    echo "$(ts) boards.py exited rc=$rc"
    [ $(( $(date +%s) - started )) -gt 600 ] && backoff=30
    echo "$(ts) restarting in ${backoff}s"; sleep $backoff
    backoff=$(( backoff * 2 )); [ $backoff -gt 900 ] && backoff=900
  done
}

case "${1:-status}" in
  start)
    if alive "$SUP_PID"; then echo "BOARDS RUNNING (supervisor pid $(cat "$SUP_PID"))"; exit 0; fi
    cd "$DIR" && setsid nohup "$0" supervise >>"$LOGS/boards_supervisor.log" 2>&1 < /dev/null &
    sleep 1; alive "$SUP_PID" && echo "BOARDS STARTED (supervisor pid $(cat "$SUP_PID"))" || { echo "BOARDS FAILED, see $LOGS/boards_supervisor.log"; exit 1; } ;;
  stop)
    if alive "$SUP_PID"; then kill -TERM "$(cat "$SUP_PID")"; sleep 2; echo BOARDS STOPPED; else echo BOARDS NOT_RUNNING; fi ;;
  restart) "$0" stop; sleep 1; "$0" start ;;
  status)
    if alive "$SUP_PID"; then echo "BOARDS RUNNING supervisor=$(cat "$SUP_PID") poller=$(cat "$CHILD_PID" 2>/dev/null || echo -)"; else echo BOARDS NOT_RUNNING; exit 1; fi ;;
  once) cd "$DIR" && exec "$PY" boards.py --log-file "$LOGS/boards.log" ;;
  supervise) supervise ;;
  logs) tail -n "${2:-50}" "$LOGS/boards.log" ;;
  *) echo "usage: $0 start|stop|restart|status|logs [n]|once"; exit 2 ;;
esac
