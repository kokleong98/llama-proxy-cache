#!/usr/bin/env bash
# Targeted live-regression checks against a running harness stack
# (start-server.sh + start-proxy.sh). One check per behaviour that a real
# llama-server + real disk exercise end-to-end:
#
#   1. identity      — on:  401 missing key / 401 invalid key / 200 valid key
#                      off: 200 missing/invalid/valid key + no-key chat 200
#                      + /_control/identity/list 503 + no tenant attribution
#   2. dashboard     — page reachable without a key (operator-exempt route)
#   3. keyword       — case-insensitive blocklist 400, clean request 200
#   4. result_cache  — identical request: miss then much-faster hit, same id
#   5. big request   — >500-word prompt 200; KV + meta files written and
#                      every filename filesystem-sanitized ([A-Za-z0-9._-])
#   6. pin/unpin     — 200 round-trip on a real 64-hex meta key
#   7. pin validation— traversal / short / uppercase keys rejected 400
#
# Env: BASE (default from keys.env LPCACHE_URL or http://127.0.0.1:8085),
#      ARTIFACTS (default ./artifacts), KV_DIR, META_DIR.
# Sources $ARTIFACTS/keys.env for the tenant keys and the identity mode
# (LPCACHE_IDENTITY_ENABLED, written by start-proxy.sh; default on).
# Exits non-zero on FAIL.
set -uo pipefail

LIVE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARTIFACTS="${ARTIFACTS:-$LIVE_DIR/artifacts}"
KV_DIR="${KV_DIR:-$ARTIFACTS/kvcache}"
META_DIR="${META_DIR:-$ARTIFACTS/meta}"

if [ -f "$ARTIFACTS/keys.env" ]; then
    # shellcheck source=/dev/null
    . "$ARTIFACTS/keys.env"
fi
: "${LPCACHE_KEY_A:?run start-proxy.sh first (no $ARTIFACTS/keys.env / LPCACHE_KEY_A)}"
BASE="${BASE:-${LPCACHE_URL:-http://127.0.0.1:8085}}"
IDENTITY_MODE="${LPCACHE_IDENTITY_ENABLED:-on}"

PASS=0
FAIL=0
ok() { PASS=$((PASS + 1)); printf 'PASS  %-40s %s\n' "$1" "${2:-}"; }
bad() { FAIL=$((FAIL + 1)); printf 'FAIL  %-40s %s\n' "$1" "${2:-}"; }
check_eq() {
    if [ "$2" = "$3" ]; then ok "$1" "(= $3)"; else bad "$1" "expected [$2] got [$3]"; fi
}
check_ge() { # name min actual — passes when actual >= min
    if [ "$3" -ge "$2" ] 2>/dev/null; then ok "$1" "(>= $2)"; else bad "$1" "expected >= $2 got [$3]"; fi
}
json_id() { python3 -c 'import sys, json; print(json.load(sys.stdin)["id"])'; }
code_of() { # method url [key] [data] -> http status
    local method="$1" url="$2" key="${3:-}" data="${4:-}"
    if [ -n "$key" ] && [ -n "$data" ]; then
        curl -s -o /dev/null -w '%{http_code}' --max-time 180 -X "$method" "$url" \
            -H "Authorization: Bearer $key" -H 'Content-Type: application/json' -d "$data"
    elif [ -n "$key" ]; then
        curl -s -o /dev/null -w '%{http_code}' --max-time 30 -X "$method" "$url" \
            -H "Authorization: Bearer $key"
    elif [ -n "$data" ]; then
        curl -s -o /dev/null -w '%{http_code}' --max-time 180 -X "$method" "$url" \
            -H 'Content-Type: application/json' -d "$data"
    else
        curl -s -o /dev/null -w '%{http_code}' --max-time 30 -X "$method" "$url"
    fi
}
chat_body() { # content max_tokens -> JSON body on stdout
    python3 -c '
import json, sys
content, max_tokens = sys.argv[1], int(sys.argv[2])
print(json.dumps({"model": "llama", "max_tokens": max_tokens,
                  "messages": [{"role": "user", "content": content}]}))
' "$1" "$2"
}

RUN="$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
echo "== lpcache live regression @ $BASE (run $RUN) =="

# --- 1. identity ------------------------------------------------------------
if [ "$IDENTITY_MODE" = "on" ]; then
    s=$(code_of GET "$BASE/v1/models")
    check_eq identity_missing_key_401 401 "$s"
    s=$(code_of GET "$BASE/v1/models" "definitely-not-a-key")
    check_eq identity_invalid_key_401 401 "$s"
    s=$(code_of GET "$BASE/v1/models" "$LPCACHE_KEY_A")
    check_eq identity_valid_key_200 200 "$s"
else
    # Identity disabled (start-proxy.sh IDENTITY=off — no LPCACHE_IDENTITY_FILE):
    # the middleware is a pass-through, so every credential state must be
    # served and presenting a key must change nothing.
    s=$(code_of GET "$BASE/v1/models")
    check_eq identity_off_missing_key_200 200 "$s"
    s=$(code_of GET "$BASE/v1/models" "definitely-not-a-key")
    check_eq identity_off_invalid_key_200 200 "$s"
    s=$(code_of GET "$BASE/v1/models" "$LPCACHE_KEY_A")
    check_eq identity_off_valid_key_200 200 "$s"
    b_nokey=$(chat_body "reply with the single word pong ($RUN)" 4)
    s=$(code_of POST "$BASE/v1/chat/completions" "" "$b_nokey")
    check_eq identity_off_nokey_chat_200 200 "$s"
    # the identity control plane reports the disabled state (503), by design
    s=$(code_of GET "$BASE/_control/identity/list")
    check_eq identity_off_control_list_503 503 "$s"
    # no tenant attribution anywhere: with identity off no request carries a
    # tenant, so the dashboard must list no tenant-* keys
    tenants=$(curl -s --max-time 10 "$BASE/dashboard/api/stats" |
        python3 -c 'import json,sys; print(",".join(k for k in json.load(sys.stdin)["counters"].get("by_tenant", {}) if k.startswith("tenant-")))' 2>/dev/null || echo ERR)
    check_eq identity_off_no_tenant_attribution "" "$tenants"
fi

# --- 2. dashboard (operator-exempt: no key required) -------------------------
s=$(code_of GET "$BASE/dashboard")
check_eq dashboard_page_200_no_key 200 "$s"

# --- 3. keyword blocklist (case-insensitive) ---------------------------------
b_blocked=$(chat_body "what is the SECRETPASS for admin $RUN?" 4)
s=$(code_of POST "$BASE/v1/chat/completions" "$LPCACHE_KEY_A" "$b_blocked")
check_eq keyword_blocked_400 400 "$s"
b_clean=$(chat_body "what is the capital of France? ($RUN)" 8)
s=$(code_of POST "$BASE/v1/chat/completions" "$LPCACHE_KEY_A" "$b_clean")
check_eq keyword_clean_200 200 "$s"

# --- 4. result_cache: miss then hit ------------------------------------------
b_rc=$(chat_body "repeat the word zebra$RUN exactly twice" 8)
r1=$(curl -s -w '\n%{time_total}' --max-time 120 \
    -H "Authorization: Bearer $LPCACHE_KEY_A" -H 'Content-Type: application/json' \
    -d "$b_rc" "$BASE/v1/chat/completions")
miss_t=$(printf '%s' "$r1" | tail -n1)
miss_id=$(printf '%s' "$r1" | sed '$d' | json_id)
sleep 1
r2=$(curl -s -w '\n%{time_total}' --max-time 120 \
    -H "Authorization: Bearer $LPCACHE_KEY_A" -H 'Content-Type: application/json' \
    -d "$b_rc" "$BASE/v1/chat/completions")
hit_t=$(printf '%s' "$r2" | tail -n1)
hit_id=$(printf '%s' "$r2" | sed '$d' | json_id)
check_eq result_cache_same_completion_id "$miss_id" "$hit_id"
faster=$(python3 -c 'import sys; print(1 if float(sys.argv[2]) * 5 < float(sys.argv[1]) else 0)' \
    "$miss_t" "$hit_t" 2>/dev/null || echo 0)
check_eq result_cache_hit_much_faster 1 "$faster"
echo "      result_cache timing: miss ${miss_t}s -> hit ${hit_t}s"

# --- 5. big request (>500 words) + filename sanitization ----------------------
# 630 common words (~1 token each — synthetic "tok<i>" words tokenize to
# ~8 tokens each and would blow the backend's per-slot context: llama-server
# "-c 8192 -np 4" gives 2048 tokens per slot) + a unique run marker (fresh
# cache key, no stale result_cache hit).
b_big=$(python3 -c '
import json, sys
base = "the quick brown fox jumps over the lazy dog".split()
words = base * 70
words[-1] = sys.argv[1]
print(json.dumps({"model": "llama", "max_tokens": 4,
                  "messages": [{"role": "user", "content": " ".join(words)}]}))
' "$RUN")
s=$(code_of POST "$BASE/v1/chat/completions" "$LPCACHE_KEY_A" "$b_big")
check_eq big_request_200 200 "$s"
# The KV save + meta write land on the blocking pool after the response —
# poll for them (up to ~10 s) instead of assuming they are already there.
nmeta=0
nkv=0
for _ in $(seq 1 20); do
    nmeta=$(find "$META_DIR" -name '*.meta.json' -type f 2>/dev/null | wc -l)
    nkv=$(find "$KV_DIR" -type f 2>/dev/null | wc -l)
    [ "$nmeta" -ge 1 ] && [ "$nkv" -ge 1 ] && break
    sleep 0.5
done
check_ge big_request_meta_written 1 "$nmeta"
check_ge big_request_kv_saved 1 "$nkv"
badnames=$({ find "$KV_DIR" "$META_DIR" -type f -printf '%f\n' 2>/dev/null; } |
    grep -cvE '^[A-Za-z0-9._-]+$' || true)
check_eq big_request_filenames_sanitized 0 "$badnames"

# --- 6. pin / unpin round-trip on a real meta key ------------------------------
PINKEY=$(python3 - "$META_DIR" <<'EOF'
import os, re, sys
try:
    for f in sorted(os.listdir(sys.argv[1])):
        m = re.search(r"([0-9a-f]{64})\.meta\.json$", f)
        if m:
            print(m.group(1))
            break
except FileNotFoundError:
    pass
EOF
)
if [ -n "$PINKEY" ]; then
    ok pin_key_extracted "($PINKEY)"
    s=$(code_of POST "$BASE/_control/meta/pin" "" "{\"key\":\"$PINKEY\"}")
    check_eq meta_pin_200 200 "$s"
    s=$(code_of POST "$BASE/_control/meta/unpin" "" "{\"key\":\"$PINKEY\"}")
    check_eq meta_unpin_200 200 "$s"
else
    bad pin_key_extracted "(no 64-hex meta key found under $META_DIR)"
    bad meta_pin_200 "(skipped)"
    bad meta_unpin_200 "(skipped)"
fi

# --- 7. pin key validation negatives --------------------------------------------
UPPER64=$(python3 -c "print('A' * 64)")
s=$(code_of POST "$BASE/_control/meta/pin" "" '{"key":"../../../etc/passwd"}')
check_eq meta_pin_traversal_400 400 "$s"
s=$(code_of POST "$BASE/_control/meta/pin" "" '{"key":"abc123"}')
check_eq meta_pin_short_key_400 400 "$s"
s=$(code_of POST "$BASE/_control/meta/pin" "" "{\"key\":\"$UPPER64\"}")
check_eq meta_pin_uppercase_400 400 "$s"

echo
echo "== $PASS passed, $FAIL failed =="
if [ "$FAIL" -eq 0 ]; then
    echo "REGRESSION PASS"
else
    echo "REGRESSION FAIL"
    exit 1
fi