#!/usr/bin/env bash
# Start a llama-server backend for the live regression harness.
#
# Defaults are CPU-only (-ngl 0) so the harness runs on any machine; the
# model path is required (override with MODEL). Extra llama-server flags can
# be appended with EXTRA_ARGS (e.g. EXTRA_ARGS="--jinja").
#
# Writes $ARTIFACTS/llama-server.log and $ARTIFACTS/llama-server.pid, waits
# for /health, and exits non-zero if the server does not come up in 180 s.
#
# Env overrides: MODEL (required), LLAMA_SERVER, HOST, PORT, NGL, NP, CTX,
#               THREADS, API_KEY, ARTIFACTS, KV_DIR, EXTRA_ARGS
set -euo pipefail

LIVE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

MODEL="${MODEL:?set MODEL=/path/to/model.gguf (or export MODEL before running)}"
LLAMA_SERVER="${LLAMA_SERVER:-llama-server}"
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8099}"
NGL="${NGL:-0}"                                  # 0 = CPU-only
NP="${NP:-4}"
CTX="${CTX:-8192}"
THREADS="${THREADS:-$(nproc)}"
API_KEY="${API_KEY:-777}"
ARTIFACTS="${ARTIFACTS:-$LIVE_DIR/artifacts}"
KV_DIR="${KV_DIR:-$ARTIFACTS/kvcache}"           # llama-server --slot-save-path
EXTRA_ARGS="${EXTRA_ARGS:-}"                     # extra llama-server flags

if [ ! -x "$LLAMA_SERVER" ] && ! command -v "$LLAMA_SERVER" >/dev/null 2>&1; then
    echo "llama-server not found: $LLAMA_SERVER (set LLAMA_SERVER=/path/to/llama-server)" >&2
    exit 1
fi
if [ ! -f "$MODEL" ]; then
    echo "model not found: $MODEL (set MODEL=/path/to/model.gguf)" >&2
    exit 1
fi

mkdir -p "$ARTIFACTS" "$KV_DIR"

# shellcheck disable=SC2086  # EXTRA_ARGS is intentionally word-split
"$LLAMA_SERVER" \
    -m "$MODEL" \
    --host "$HOST" --port "$PORT" \
    -ngl "$NGL" -np "$NP" -c "$CTX" -t "$THREADS" \
    --api-key "$API_KEY" \
    --slot-save-path "$KV_DIR" \
    --no-ui \
    $EXTRA_ARGS \
    >"$ARTIFACTS/llama-server.log" 2>&1 &
echo $! >"$ARTIFACTS/llama-server.pid"

echo "llama-server starting (pid $(cat "$ARTIFACTS/llama-server.pid"), log $ARTIFACTS/llama-server.log)…"
for _ in $(seq 1 180); do
    if curl -sf -o /dev/null --max-time 2 -H "Authorization: Bearer $API_KEY" \
        "http://$HOST:$PORT/health"; then
        echo "llama-server ready on $HOST:$PORT (CPU-only: ngl=$NGL np=$NP ctx=$CTX)"
        exit 0
    fi
    if ! kill -0 "$(cat "$ARTIFACTS/llama-server.pid")" 2>/dev/null; then
        echo "llama-server exited early — tail of $ARTIFACTS/llama-server.log:" >&2
        tail -20 "$ARTIFACTS/llama-server.log" >&2
        exit 1
    fi
    sleep 1
done
echo "llama-server did not become healthy within 180 s — see $ARTIFACTS/llama-server.log" >&2
exit 1