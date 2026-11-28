#!/usr/bin/env bash
# jobwatch service control: start | stop | restart | status | reload | supervise | logs
# `start` is idempotent (safe to call from autostart/cron/routines as often as you like).
set -u
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="$DIR/venv/bin/python"
LOGS="$DIR/logs"; STATE="$DIR/state"
SUP_PID="$STATE/supervisor.pid"; MON_PID="$STATE/monitor.pid"
LOCK="$STATE/supervisor.lock"
mkdir -p "$LOGS" "$STATE"

alive() { [ -f "$1" ] && kill -0 "$(cat "$1" 2>/dev/null)" 2>/dev/null; }
ts() { date '+%F %T'; }
rotate() { # rotate $1 if larger than 5MB, keep 3
  local f="$1"; [ -f "$f" ] || return 0
  [ "$(stat -c %s "$f")" -gt 5242880 ] || return 0
  for i in 2 1; do [ -f "$f.$i" ] && mv -f "$f.$i" "$f.$((i+1))"; done
  mv -f "$f" "$f.1"
}

supervise() {
  exec 9>"$LOCK"
  flock -n 9 || { echo "$(ts) supervisor already running"; exit 0; }
  echo $$ > "$SUP_PID"
  local child=0 backoff=5
  trap 'echo "$(ts) supervisor stopping"; [ $child -gt 0 ] && kill -TERM $child 2>/dev/null; wait $child 2>/dev/null; rm -f "$SUP_PID" "$MON_PID"; exit 0' TERM INT
  trap '[ $child -gt 0 ] && kill -HUP $child 2>/dev/null' HUP
  while true; do
    rotate "$LOGS/supervisor.log"; rotate "$LOGS/monitor.err"
    local started=$(date +%s)
    echo "$(ts) starting monitor.py"
    "$PY" "$DIR/monitor.py" --log-file "$LOGS/monitor.log" >/dev/null 2>>"$LOGS/monitor.err" &
    child=$!; echo $child > "$MON_PID"
    local rc
    while true; do wait $child; rc=$?; kill -0 $child 2>/dev/null || break; done  # survive HUP
    child=0; rm -f "$MON_PID"
    echo "$(ts) monitor.py exited rc=$rc"
    if [ "$rc" -eq 3 ]; then echo "$(ts) NOT_LOGGED_IN - supervisor exits (authorized Telethon session required)"; rm -f "$SUP_PID"; exit 3; fi
    if [ $(( $(date +%s) - started )) -gt 600 ]; then backoff=5; fi
    echo "$(ts) restarting in ${backoff}s"; sleep $backoff
    backoff=$(( backoff * 2 )); [ $backoff -gt 300 ] && backoff=300
  done
}

case "${1:-status}" in
  start)
    if alive "$SUP_PID"; then echo "RUNNING (supervisor pid $(cat "$SUP_PID"))"; exit 0; fi
    [ -f "$DIR/session/jobwatch.session" ] || { echo "NO_SESSION: authorized session/jobwatch.session required"; exit 3; }
    cd "$DIR" && setsid nohup "$0" supervise >>"$LOGS/supervisor.log" 2>&1 < /dev/null &
    sleep 1; alive "$SUP_PID" && echo "STARTED (supervisor pid $(cat "$SUP_PID"))" || { echo "FAILED, see $LOGS/supervisor.log"; exit 1; } ;;
  stop)
    if alive "$SUP_PID"; then kill -TERM "$(cat "$SUP_PID")"; sleep 2; echo STOPPED; else echo NOT_RUNNING; fi ;;
  restart) "$0" stop; sleep 1; "$0" start ;;
  status)
    if alive "$SUP_PID"; then echo "RUNNING supervisor=$(cat "$SUP_PID") monitor=$(cat "$MON_PID" 2>/dev/null || echo -)"; else echo NOT_RUNNING; exit 1; fi ;;
  reload) alive "$MON_PID" && kill -HUP "$(cat "$MON_PID")" && echo RELOAD_SENT || echo NOT_RUNNING ;;
  supervise) supervise ;;
  logs) tail -n "${2:-50}" "$LOGS/monitor.log" ;;
  *) echo "usage: $0 start|stop|restart|status|reload|logs [n]"; exit 2 ;;
esac
