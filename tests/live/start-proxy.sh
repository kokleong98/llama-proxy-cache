#!/usr/bin/env bash
# Start lpcache in front of the harness llama-server fleet (the servers.env
# BACKENDS JSON start-server.sh writes — else the single LLAMA_URL fallback)
# with the built-in
# plugin stack (keyword, chain wrapping a second keyword, result_cache with
# cache_control, request_log, payload_log, dashboard, accounting) + request
# coalescing (COALESCE_REQUESTS defaults to false — the harness needs it on)
# + caller identity (two ephemeral tenants) unless IDENTITY=off — the proxy
# default is identity disabled (open access).
# The qwen_guard plugin is exercised by regression.sh's self-contained
# segment (guard_mock.py + a second proxy instance), not by this stack.
#
# Tenant API keys are generated fresh per run: the RAW keys are written only
# to $ARTIFACTS/keys.env (gitignored artifacts dir — never commit it); the
# identity file itself carries pre-hashed keys only (sha256, 64 lowercase
# hex), mirroring the production identity contract.
#
# Writes $ARTIFACTS/lpcache.log and $ARTIFACTS/lpcache.pid, waits for the
# proxy to answer an authenticated /v1/models, exits non-zero on failure.
#
# Env overrides: PORT, LLAMA_URL, LLAMA_API_KEY, N_SLOTS, ARTIFACTS,
#               LPCACHE_BIN, META_DIR, KV_DIR, RC_DIR, PAYLOAD_DIR,
#               SPOOL_DIR, REQLOG, IDENTITY (on|off, default on)
set -euo pipefail

LIVE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$LIVE_DIR/../.." && pwd)"

LPCACHE_PORT="${LPCACHE_PORT:-8085}"
LLAMA_URL="${LLAMA_URL:-http://127.0.0.1:8099}"
LLAMA_API_KEY="${LLAMA_API_KEY:-777}"
N_SLOTS="${N_SLOTS:-4}"
ARTIFACTS="${ARTIFACTS:-$LIVE_DIR/artifacts}"
LPCACHE_BIN="${LPCACHE_BIN:-$REPO_ROOT/target/release/lpcache}"
META_DIR="${META_DIR:-$ARTIFACTS/meta}"
KV_DIR="${KV_DIR:-$ARTIFACTS/kvcache}"           # must match start-server.sh
RC_DIR="${RC_DIR:-$ARTIFACTS/rc}"
PAYLOAD_DIR="${PAYLOAD_DIR:-$ARTIFACTS/payloads}"
SPOOL_DIR="${SPOOL_DIR:-$ARTIFACTS/spool}"
REQLOG="${REQLOG:-$ARTIFACTS/lpcache-request.log}"
IDENTITY="${IDENTITY:-on}"                    # on = identity middleware (two ephemeral tenants); off = open access (proxy default)

case "$IDENTITY" in
    on|off) ;;
    *) echo "IDENTITY must be 'on' or 'off' (got: $IDENTITY)" >&2; exit 1 ;;
esac

if [ ! -x "$LPCACHE_BIN" ]; then
    echo "lpcache binary not found: $LPCACHE_BIN (run cargo build --release first)" >&2
    exit 1
fi
# --- fleet: start-server.sh writes servers.env (LPCACHE_BACKEND_URLS); when
#     present the proxy fronts the whole fleet via its BACKENDS JSON (roles
#     omitted = both, the proxy default; one shared KV dir; the identical
#     -np/-c geometry is start-server.sh's job — the slot state file is
#     geometry-dependent and cross-backend restores are rejected on a
#     mismatch). Without it: the legacy single-backend LLAMA_URL fallback.
# Backend liveness probe: a real llama-server serves /health; the mock_llama
# example only serves /v1/models (the proxy's own probe route) — accept
# either, so start-proxy.sh also works against the mock (dry-run note in
# tests/live/README.md).
backend_healthy() { # url
    curl -sf -o /dev/null --max-time 3 -H "Authorization: Bearer $LLAMA_API_KEY" \
        "$1/health" \
        || curl -sf -o /dev/null --max-time 3 -H "Authorization: Bearer $LLAMA_API_KEY" \
            "$1/v1/models"
}

SERVERS_ENV="$ARTIFACTS/servers.env"
BACKENDS_JSON=""
if [ -f "$SERVERS_ENV" ]; then
    # shellcheck disable=SC1091
    . "$SERVERS_ENV"
fi
if [ -n "${LPCACHE_BACKEND_URLS:-}" ]; then
    BACKENDS_JSON="["
    first=1
    for u in $LPCACHE_BACKEND_URLS; do
        if ! backend_healthy "$u"; then
            echo "backend not healthy at $u — run start-server.sh first" >&2
            exit 1
        fi
        [ "$first" -eq 0 ] && BACKENDS_JSON="$BACKENDS_JSON,"
        BACKENDS_JSON="$BACKENDS_JSON{\"url\":\"$u\",\"n_slots\":$N_SLOTS,\"kv_cache\":true,\"slot_save_path\":\"$KV_DIR\"}"
        first=0
    done
    BACKENDS_JSON="$BACKENDS_JSON]"
    export BACKENDS="$BACKENDS_JSON"
    # keys.env's LPCACHE_BACKEND_URL (the qwen_guard segment and pd_test.sh
    # talk to one backend directly) = the fleet's first URL
    LLAMA_URL="${LPCACHE_BACKEND_URLS%% *}"
fi
if [ -z "$BACKENDS_JSON" ] && ! backend_healthy "$LLAMA_URL"; then
    echo "backend not healthy at $LLAMA_URL — run start-server.sh first" >&2
    exit 1
fi

mkdir -p "$ARTIFACTS" "$META_DIR" "$RC_DIR" "$PAYLOAD_DIR" "$SPOOL_DIR" "$KV_DIR"

# --- ephemeral tenant keys: raw -> keys.env (gitignored); with IDENTITY=on the
#     sha256 hashes additionally go to the identity file. With IDENTITY=off no
#     identity file is written and LPCACHE_IDENTITY_FILE stays unset (the proxy
#     default: identity checking disabled, the middleware passes every request
#     through untouched) — the generated keys are still written to keys.env so
#     the harness tools keep working; the proxy simply ignores the header.
sha256_of() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }
RAW_A="lpc-live-a-$(openssl rand -hex 12)"
RAW_B="lpc-live-b-$(openssl rand -hex 12)"

if [ "$IDENTITY" = "on" ]; then
    HASH_A="$(sha256_of "$RAW_A")"
    HASH_B="$(sha256_of "$RAW_B")"
    cat >"$ARTIFACTS/identities.json" <<EOF
{
  "identities": [
    { "id": "tenant-a", "key_sha256": "$HASH_A", "tags": ["team:live-harness"] },
    { "id": "tenant-b", "key_sha256": "$HASH_B", "tags": ["team:live-harness"] }
  ]
}
EOF
    export LPCACHE_IDENTITY_FILE="$ARTIFACTS/identities.json"
else
    # a stale identity file from a previous on-run would misrepresent the config
    rm -f "$ARTIFACTS/identities.json"
    unset LPCACHE_IDENTITY_FILE
fi

cat >"$ARTIFACTS/keys.env" <<EOF
# Generated by start-proxy.sh — raw tenant API keys for the live harness.
# NEVER commit this file (it lives under the gitignored tests/live/artifacts/).
export LPCACHE_KEY_A="$RAW_A"
export LPCACHE_KEY_B="$RAW_B"
export LPCACHE_URL="http://127.0.0.1:$LPCACHE_PORT"
export LPCACHE_PORT="$LPCACHE_PORT"
export LPCACHE_META_DIR="$META_DIR"
export LPCACHE_KV_DIR="$KV_DIR"
export LPCACHE_IDENTITY_ENABLED="$IDENTITY"
# Reused by regression.sh: the backend the proxy fronts (the qwen_guard
# segment's second proxy instance talks to it directly) and the proxy
# binary itself.
export LPCACHE_BACKEND_URL="$LLAMA_URL"
export LPCACHE_BACKEND_KEY="$LLAMA_API_KEY"
export LPCACHE_BIN="$LPCACHE_BIN"
EOF

PLUGINS="[
  {\"name\":\"keyword\",\"params\":{\"keywords\":[\"forbidden\",\"secretpass\"],\"case_insensitive\":true}},
  {\"name\":\"chain\",\"params\":{\"filters\":[{\"name\":\"keyword\",\"params\":{\"keywords\":[\"chainblocked\"],\"case_insensitive\":true}}]}},
  {\"name\":\"result_cache\",\"params\":{\"dir\":\"$RC_DIR\",\"ttl_secs\":300,\"cache_control\":true}},
  {\"name\":\"request_log\",\"params\":{\"path\":\"$REQLOG\",\"max_bytes\":0}},
  {\"name\":\"payload_log\",\"params\":{\"dir\":\"$PAYLOAD_DIR\"}},
  {\"name\":\"dashboard\",\"params\":{\"path\":\"/dashboard\",\"refresh_ms\":1000}},
  {\"name\":\"accounting\",\"params\":{\"dir\":\"$SPOOL_DIR\",\"queue_size\":4096}}
]"

PLUGINS="$PLUGINS" \
PORT="$LPCACHE_PORT" \
LLAMA_URL="$LLAMA_URL" \
LLAMA_API_KEY="$LLAMA_API_KEY" \
N_SLOTS="$N_SLOTS" \
META_DIR="$META_DIR" \
SLOT_SAVE_PATH="$KV_DIR" \
COALESCE_REQUESTS=true \
    "$LPCACHE_BIN" >"$ARTIFACTS/lpcache.log" 2>&1 &
echo $! >"$ARTIFACTS/lpcache.pid"

echo "lpcache starting (pid $(cat "$ARTIFACTS/lpcache.pid"), log $ARTIFACTS/lpcache.log)…"
for _ in $(seq 1 30); do
    if curl -sf -o /dev/null --max-time 2 -H "Authorization: Bearer $RAW_A" \
        "http://127.0.0.1:$LPCACHE_PORT/v1/models"; then
        echo "lpcache ready on http://127.0.0.1:$LPCACHE_PORT"
        echo "  dashboard : http://127.0.0.1:$LPCACHE_PORT/dashboard"
        if [ -n "$BACKENDS_JSON" ]; then
            echo "  backends  : $(echo $LPCACHE_BACKEND_URLS | wc -w | tr -d ' ')-instance fleet via BACKENDS JSON (shared KV dir $KV_DIR)"
        fi
        if [ "$IDENTITY" = "on" ]; then
            echo "  tenants   : tenant-a / tenant-b (keys in $ARTIFACTS/keys.env — gitignored)"
            echo "  identity  : $ARTIFACTS/identities.json (pre-hashed keys only)"
        else
            echo "  identity  : DISABLED (open access; keys in keys.env are ignored)"
        fi
        exit 0
    fi
    if ! kill -0 "$(cat "$ARTIFACTS/lpcache.pid")" 2>/dev/null; then
        echo "lpcache exited early — tail of $ARTIFACTS/lpcache.log:" >&2
        tail -20 "$ARTIFACTS/lpcache.log" >&2
        exit 1
    fi
    sleep 1
done
echo "lpcache did not become ready within 30 s — see $ARTIFACTS/lpcache.log" >&2
exit 1