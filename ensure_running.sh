#!/usr/bin/env bash
# Idempotent keep-alive: starts the local VPN proxy (if needed), the Telegram
# monitor supervisor, and the job-boards poller supervisor. This box has no
# systemd --user and no cron daemon (PID 1 is tini), so call this from a
# periodic routine / at the start of a session.
# The VPN is a local SOCKS/HTTP proxy only (no TUN, no global proxy env).
# This script never restarts a healthy Telegram monitor.
set -u
DIR="$(cd "$(dirname "$0")" && pwd)"
rc=0

if [ -x /home/box/vpn/start.sh ]; then
  if /home/box/vpn/start.sh Russia; then
    :
  else
    echo "VPN start failed (hh.ru source may skip this cycle)" >&2
    # do not fail the whole keep-alive: Telegram + other boards still run
  fi
fi

"$DIR/run.sh" start; rc=$?
"$DIR/run_boards.sh" start || rc=$((rc ? rc : 1))
exit $rc
