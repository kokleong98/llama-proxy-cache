#!/usr/bin/env bash
# Stop the live-harness stack (lpcache + the llama-server fleet) via pidfiles.
#
# Usage: stop.sh [--purge]
#   --purge  also delete the whole artifacts dir (keys, logs, spool, KV dumps)
set -uo pipefail

LIVE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARTIFACTS="${ARTIFACTS:-$LIVE_DIR/artifacts}"
PURGE=0
[ "${1:-}" = "--purge" ] && PURGE=1

stop_pidfile() { # pidfile label
    local pf="$1" label="$2" pid
    if [ ! -f "$pf" ]; then
        echo "$label: no pidfile ($pf) — not running (or already stopped)"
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
            echo "$label: pid $pid ignored SIGTERM — sending SIGKILL"
            kill -9 "$pid" 2>/dev/null
        fi
        echo "$label: stopped (pid $pid)"
    else
        echo "$label: pid $pid not running"
    fi
    rm -f "$pf"
}

stop_pidfile "$ARTIFACTS/lpcache.pid" lpcache
# the fleet: every llama-server instance (llama-server-<port>.pid; the legacy
# plain llama-server.pid matches the glob too)
shopt -s nullglob
for pf in "$ARTIFACTS"/llama-server*.pid; do
    stop_pidfile "$pf" "$(basename "$pf" .pid)"
done

if [ "$PURGE" = "1" ]; then
    rm -rf "$ARTIFACTS"
    echo "artifacts purged: $ARTIFACTS"
fi