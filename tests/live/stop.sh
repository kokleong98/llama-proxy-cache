#!/usr/bin/env bash
# Stop the live-harness stack (lpcache + llama-server) via their pidfiles.
#
# Usage: stop.sh [--purge]
#   --purge  also delete the whole artifacts dir (keys, logs, spool, KV dumps)
set -uo pipefail

LIVE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARTIFACTS="${ARTIFACTS:-$LIVE_DIR/artifacts}"
PURGE=0
[ "${1:-}" = "--purge" ] && PURGE=1

stop_one() { # name
    local pf="$ARTIFACTS/$1.pid" pid
    if [ ! -f "$pf" ]; then
        echo "$1: no pidfile ($pf) — not running (or already stopped)"
        return 0
    fi
    pid="$(cat "$pf")"
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null
        for _ in $(seq 1 10); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 1
        done
        if kill -0 "$pid" 2>/dev/null; then
            echo "$1: pid $pid ignored SIGTERM — sending SIGKILL"
            kill -9 "$pid" 2>/dev/null
        fi
        echo "$1: stopped (pid $pid)"
    else
        echo "$1: pid $pid not running"
    fi
    rm -f "$pf"
}

stop_one lpcache
stop_one llama-server

if [ "$PURGE" = "1" ]; then
    rm -rf "$ARTIFACTS"
    echo "artifacts purged: $ARTIFACTS"
fi