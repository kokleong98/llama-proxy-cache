#!/usr/bin/env bash
# PD (prefill/decode) disaggregation live check — a self-contained segment.
#
# The committed harness fleet runs every backend as role=both, so PD is
# only covered against mocks by the committed suite
# (tests/api/chat.rs: pd_disagg_prefills_then_decodes_with_kv_transfer,
# pd_fused_mode_matches_legacy_big_request). This script stands up what PD
# needs on the real thing — a second llama-server (the decode-role backend,
# sharing the harness KV dir so the save/restore handoff works) — and runs
# three lpcache instances in front of {fleet backend 0 = prefill role,
# second server = decode role}:
#
#   1. disagg (PD_DISAGGREGATION=true PD_DECODE_MODE=disagg): a big request
#      must prefill on the role=prefill backend (bounded chat + KV save) and
#      decode on the role=decode backend (KV restore — the handoff): XLF
#      pd-mode=pd, prefill-slot + kv-transfer-ms recorded, backend=1 (the
#      decode pool holds only the role=decode backend), the decode's
#      own-key wire restore (restore-call=ok), and one new KV+meta file per
#      request (the decode's post-save is skipped — self-restore). The same
#      for a streaming (SSE) request: the bounded prefill chat tolerates the
#      inherited stream flag (a non-JSON response is Ok/NonJson), the decode
#      task streams.
#   2. fused (PD_DECODE_MODE=fused): the legacy behaviour — pd-mode '-',
#      no transfer fields, one normal save.
#   3. sticky (PD_DECODE_MODE=sticky on a role=both fleet): served in place
#      — pd-mode=sticky, no transfer fields, one save.
#
# Requires start-server.sh's fleet to be running (backend 0 is the
# prefill-role backend); spawns everything else itself and reaps it on exit
# (EXIT trap).
# Run against an idle harness stack (the prefill backend's slots are shared
# with the main proxy).
#
# Env overrides: MODEL (required), LLAMA_SERVER (llama-server), HOST
# (127.0.0.1), NGL (0), CTX (8192 — must match the prefill backend's -c),
# PREFILL_NP (4 — must match the harness backend's -np), DECODE_NP
# (defaults to PREFILL_NP — the slot state file is geometry-dependent),
# THREADS (nproc), ARTIFACTS
# (tests/live/artifacts), KV_DIR ($ARTIFACTS/kvcache — must match
# start-server.sh's --slot-save-path), LPCACHE_BIN / LPCACHE_BACKEND_URL /
# LPCACHE_BACKEND_KEY (from keys.env when present).
set -uo pipefail

LIVE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$LIVE_DIR/../.." && pwd)"
ARTIFACTS="${ARTIFACTS:-$LIVE_DIR/artifacts}"
MODEL="${MODEL:?set MODEL=/path/to/model.gguf (or export MODEL before running)}"
LLAMA_SERVER="${LLAMA_SERVER:-llama-server}"
HOST="${HOST:-127.0.0.1}"
NGL="${NGL:-0}"
CTX="${CTX:-8192}"
PREFILL_NP="${PREFILL_NP:-4}"
# The llama-server slot state file is geometry-dependent: a KV saved by the
# prefill backend only restores on a decode backend with the SAME -np/-c
# (a mismatch is rejected with "n_stream mismatch" / HTTP 400). Default the
# decode slots to the prefill backend's so the handoff geometry always
# matches; override only together with PREFILL_NP/CTX.
DECODE_NP="${DECODE_NP:-$PREFILL_NP}"
THREADS="${THREADS:-$(nproc)}"
KV_DIR="${KV_DIR:-$ARTIFACTS/kvcache}" # shared handoff dir — must match start-server.sh
PROXY_BIN="${LPCACHE_BIN:-$REPO_ROOT/target/release/lpcache}"

if [ -f "$ARTIFACTS/keys.env" ]; then
    # shellcheck disable=SC1091
    . "$ARTIFACTS/keys.env"
fi
PREFILL_URL="${LPCACHE_BACKEND_URL:-http://127.0.0.1:8099}"
BACKEND_KEY="${LPCACHE_BACKEND_KEY:-777}"
PASS=0
FAIL=0
ok() { PASS=$((PASS + 1)); printf 'PASS  %-40s %s\n' "$1" "${2:-}"; }
bad() { FAIL=$((FAIL + 1)); printf 'FAIL  %-40s %s\n' "$1" "${2:-}"; }
check_eq() {
    if [ "$2" = "$3" ]; then ok "$1" "(= $3)"; else bad "$1" "expected [$2] got [$3]"; fi
}
check_ne() {
    if [ "$2" != "$3" ]; then ok "$1" "(!= $2)"; else bad "$1" "expected != [$2] got [$3]"; fi
}
check_ge() { # name min actual — passes when actual >= min
    if [ "$3" -ge "$2" ] 2>/dev/null; then ok "$1" "(>= $2)"; else bad "$1" "expected >= $2 got [$3]"; fi
}

DS_PID="" PD1_PID="" PD2_PID="" PD3_PID=""
TMPD="$(mktemp -d)"
cleanup() {
    for pid in "$DS_PID" "$PD1_PID" "$PD2_PID" "$PD3_PID"; do
        [ -n "$pid" ] && kill "$pid" 2>/dev/null
    done
    rm -rf "$TMPD"
    return 0
}
trap cleanup EXIT

free_port() { # print one free localhost port
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

big_body() { # marker [stream] [base-sentence] [prepend-word] -> ~631-word chat body
    # >500 words so the request is big; the per-run prepend word makes block 1
    # unique (no stale restore candidate across runs), the trailing marker
    # keeps the request key fresh (no stale result_cache hit).
    python3 -c '
import json, sys
marker, stream = sys.argv[1], sys.argv[2] == "true"
base = sys.argv[3].split()
words = (base * 70)[: len(base) * 70 - 1] + [marker]
words = [sys.argv[4]] + words
print(json.dumps({"model": "llama", "max_tokens": 4, "stream": stream,
                  "messages": [{"role": "user", "content": " ".join(words)}]}))
' "$1" "${2:-false}" "${3:-the quick brown fox jumps over the lazy dog}" "${4:-pdrun}"
}

snap() { find "$1" -type f -printf '%f\n' 2>/dev/null | sort; }

wait_new() { # dir before_file min_count timeout_s -> prints the new-name count
    local dir="$1" before="$2" min="$3" t="$4" after n=0
    after="$(mktemp "$TMPD/snap.XXXXXX")"
    for _ in $(seq 1 "$((t * 2))"); do
        snap "$dir" >"$after"
        n=$(comm -13 "$before" "$after" | wc -l | tr -d ' ')
        [ "$n" -ge "$min" ] && break
        sleep 0.5
    done
    echo "$n"
    rm -f "$after"
}
xlf_get() { # xlf_file n_from_last field -> value (NOREC/NOFILE/BADREC/MISSING on problems)
    python3 - "$1" "$2" "$3" <<'PYEOF'
import sys
path, n, field = sys.argv[1], int(sys.argv[2]), sys.argv[3]
try:
    lines = open(path, encoding="utf-8", errors="replace").read().splitlines()
except OSError:
    print("NOFILE"); raise SystemExit
if len(lines) < 5:
    print("NOREC"); raise SystemExit
fields = lines[3][len("#Fields: "):].split()
recs = [l.split(" ") for l in lines[4:] if l.strip()]
if len(recs) < n:
    print("NOREC"); raise SystemExit
rec = recs[-n]
print(dict(zip(fields, rec)).get(field, "MISSING") if len(rec) == len(fields) else "BADREC")
PYEOF
}

is_num() { python3 -c 'import sys
try:
    float(sys.argv[1]); print("1")
except ValueError:
    print("0")' "$1"; }

wait_health() { # url key timeout_s -> 0 when /health answers
    for _ in $(seq 1 "$3"); do
        curl -sf -o /dev/null --max-time 2 -H "Authorization: Bearer $2" "$1/health" && return 0
        sleep 1
    done
    return 1
}

wait_proxy_ready() { # port timeout_s -> 0 when /v1/models answers
    for _ in $(seq 1 "$2"); do
        curl -sf -o /dev/null --max-time 2 "http://$HOST:$1/v1/models" && return 0
        sleep 1
    done
    return 1
}

RUN="$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
echo "== lpcache PD disaggregation live check (run $RUN) =="

# --- prerequisites ------------------------------------------------------------
if [ ! -x "$LLAMA_SERVER" ] && ! command -v "$LLAMA_SERVER" >/dev/null 2>&1; then
    bad pd_setup_llama_server "not found: $LLAMA_SERVER (set LLAMA_SERVER=/path/to/llama-server)"
fi
if [ ! -f "$MODEL" ]; then
    bad pd_setup_model "not found: $MODEL"
fi
if [ "$FAIL" -gt 0 ]; then
    echo; echo "== $PASS passed, $FAIL failed =="; echo "PD FAIL (setup)"; exit 1
fi
if ! wait_health "$PREFILL_URL" "$BACKEND_KEY" 5; then
    bad pd_setup_prefill_backend "not healthy at $PREFILL_URL — run start-server.sh first"
    echo; echo "== $PASS passed, $FAIL failed =="; echo "PD FAIL (setup)"; exit 1
fi
ok pd_setup_prefill_backend "($PREFILL_URL healthy, prefill role)"
mkdir -p "$KV_DIR" "$ARTIFACTS/pd-meta-disagg" "$ARTIFACTS/pd-meta-fused" "$ARTIFACTS/pd-meta-sticky"

# --- decode-role backend: a second real llama-server, sharing $KV_DIR ----------
DPORT="$(free_port)"
"$LLAMA_SERVER" \
    -m "$MODEL" --host "$HOST" --port "$DPORT" \
    -ngl "$NGL" -np "$DECODE_NP" -c "$CTX" -t "$THREADS" \
    --api-key "$BACKEND_KEY" \
    --slot-save-path "$KV_DIR" \
    --no-ui \
    >"$ARTIFACTS/pd-llama-server.log" 2>&1 &
DS_PID=$!
echo "$DS_PID" >"$ARTIFACTS/pd-llama-server.pid"
if wait_health "http://$HOST:$DPORT" "$BACKEND_KEY" 180; then
    ok pd_decode_server_up "(pid $DS_PID port $DPORT, shares $KV_DIR)"
else
    bad pd_decode_server_up "(exited/timeout — tail of $ARTIFACTS/pd-llama-server.log)"
    tail -5 "$ARTIFACTS/pd-llama-server.log" >&2 || true
    echo; echo "== $PASS passed, $FAIL failed =="; echo "PD FAIL (setup)"; exit 1
fi

BACKENDS_MIXED="[{\"url\":\"$PREFILL_URL\",\"n_slots\":$PREFILL_NP,\"role\":\"prefill\",\"kv_cache\":true,\"slot_save_path\":\"$KV_DIR\"},{\"url\":\"http://$HOST:$DPORT\",\"n_slots\":$DECODE_NP,\"role\":\"decode\",\"kv_cache\":true,\"slot_save_path\":\"$KV_DIR\"}]"
BACKENDS_BOTH="[{\"url\":\"$PREFILL_URL\",\"n_slots\":$PREFILL_NP,\"role\":\"both\",\"kv_cache\":true,\"slot_save_path\":\"$KV_DIR\"},{\"url\":\"http://$HOST:$DPORT\",\"n_slots\":$DECODE_NP,\"role\":\"both\",\"kv_cache\":true,\"slot_save_path\":\"$KV_DIR\"}]"

PD_PORT="" PD_PID=""
start_pd_proxy() { # mode backends_json meta_dir xlf_log -> sets PD_PORT/PD_PID (caller saves the pid)
    PD_MODE="$1"; PD_BACKENDS="$2"; PD_META="$3"; PD_XLF="$4"
    PD_PORT="$(free_port)"
    rm -f "$PD_XLF" # fresh log per run — the record indices below assume it
    PORT="$PD_PORT" \
    PD_DISAGGREGATION=true \
    PD_DECODE_MODE="$PD_MODE" \
    BACKENDS="$PD_BACKENDS" \
    LLAMA_API_KEY="$BACKEND_KEY" \
    META_DIR="$PD_META" \
    SLOT_SAVE_PATH="$KV_DIR" \
    PLUGINS="[{\"name\":\"request_log\",\"params\":{\"path\":\"$PD_XLF\",\"max_bytes\":0}}]" \
        "$PROXY_BIN" >"$ARTIFACTS/pd-proxy-$PD_MODE.log" 2>&1 &
    PD_PID=$!
}
# --- segment 1: disagg mode ------------------------------------------------------
# prefill on the role=prefill backend (bounded chat + KV save), decode on the
# role=decode backend (own-key restore = the handoff), observable in XLF.
XLF_D="$ARTIFACTS/pd-request-disagg.log"
start_pd_proxy disagg "$BACKENDS_MIXED" "$ARTIFACTS/pd-meta-disagg" "$XLF_D"
P1_URL="http://$HOST:$PD_PORT"
DISAGG_OK=0
if wait_proxy_ready "$PD_PORT" 30; then
    PD1_PID=$PD_PID
    ok pd_disagg_proxy_ready "(port $PD_PORT, prefill=$PREFILL_URL decode=http://$HOST:$DPORT)"
    DISAGG_OK=1
else
    bad pd_disagg_proxy_ready "(see $ARTIFACTS/pd-proxy-disagg.log)"
fi

if [ "$DISAGG_OK" = 1 ]; then
    # request 1: big non-stream (fresh key: run prepend + marker)
    snap "$KV_DIR" >"$TMPD/kv-d0"
    snap "$ARTIFACTS/pd-meta-disagg" >"$TMPD/md-d0"
    b1="$(big_body "pd${RUN}d1" false "the quick brown fox jumps over the lazy dog" "pd${RUN}a")"
    r1="$(curl -s -w '\n%{http_code}' --max-time 180 \
        -H 'Content-Type: application/json' -d "$b1" "$P1_URL/v1/chat/completions")"
    check_eq pd_disagg_big_200 200 "$(printf '%s' "$r1" | tail -n1)"
    check_eq pd_disagg_big_content ok "$(printf '%s' "$r1" | sed '$d' | python3 -c 'import sys, json
try:
    c = json.load(sys.stdin)["choices"][0]["message"]["content"]
    print("ok" if c and c.strip() else "empty")
except Exception:
    print("bad")')"
    # XLF record 1: the PD handoff, end to end
    check_eq pd_disagg_xlf_mode pd "$(xlf_get "$XLF_D" 1 lpcache-pd-mode)"
    check_ne pd_disagg_xlf_prefill_slot "-" "$(xlf_get "$XLF_D" 1 lpcache-prefill-slot)"
    check_ne pd_disagg_xlf_transfer "-" "$(xlf_get "$XLF_D" 1 lpcache-kv-transfer-ms)"
    check_eq pd_disagg_xlf_transfer_num 1 "$(is_num "$(xlf_get "$XLF_D" 1 lpcache-kv-transfer-ms)")"
    check_eq pd_disagg_xlf_backend 1 "$(xlf_get "$XLF_D" 1 lpcache-backend)"
    check_eq pd_disagg_xlf_restored true "$(xlf_get "$XLF_D" 1 lpcache-restored)"
    check_eq pd_disagg_xlf_restore_call ok "$(xlf_get "$XLF_D" 1 lpcache-restore-call)"
    # the handoff artifacts: the prefill's save (one KV + one meta; the
    # decode's post-save is skipped — self-restore at similarity 1.0)
    check_ge pd_disagg_kv_saved 1 "$(wait_new "$KV_DIR" "$TMPD/kv-d0" 1 15)"
    check_ge pd_disagg_meta_written 1 "$(wait_new "$ARTIFACTS/pd-meta-disagg" "$TMPD/md-d0" 1 15)"

    # request 2: big STREAMING (different base -> no cross-candidate): the
    # bounded prefill chat tolerates the inherited stream flag, decode streams
    snap "$KV_DIR" >"$TMPD/kv-d1"
    b2="$(big_body "pd${RUN}s2" true "abandoned warehouse records whisper through cold winter nights" "pd${RUN}b")"
    rs="$(curl -s -w '\n%{http_code}' --max-time 180 \
        -H 'Content-Type: application/json' -d "$b2" "$P1_URL/v1/chat/completions")"
    check_eq pd_disagg_stream_200 200 "$(printf '%s' "$rs" | tail -n1)"
    check_eq pd_disagg_stream_sse ok "$(printf '%s' "$rs" | sed '$d' | python3 -c '
import sys
t = sys.stdin.read()
print("ok" if ("data:" in t and "[DONE]" in t) else "bad-sse")')"
    check_eq pd_disagg_stream_mode pd "$(xlf_get "$XLF_D" 1 lpcache-pd-mode)"
    check_eq pd_disagg_stream_flag true "$(xlf_get "$XLF_D" 1 lpcache-stream)"
    check_eq pd_disagg_stream_backend 1 "$(xlf_get "$XLF_D" 1 lpcache-backend)"
    check_eq pd_disagg_stream_restored true "$(xlf_get "$XLF_D" 1 lpcache-restored)"
    check_ge pd_disagg_stream_kv_saved 1 "$(wait_new "$KV_DIR" "$TMPD/kv-d1" 1 15)"
fi
# --- segment 2: fused mode (PD enabled, decode mode fused = legacy behaviour) ----
XLF_F="$ARTIFACTS/pd-request-fused.log"
start_pd_proxy fused "$BACKENDS_MIXED" "$ARTIFACTS/pd-meta-fused" "$XLF_F"
P2_URL="http://$HOST:$PD_PORT"
FUSED_OK=0
if wait_proxy_ready "$PD_PORT" 30; then
    PD2_PID=$PD_PID
    ok pd_fused_proxy_ready "(port $PD_PORT)"
    FUSED_OK=1
else
    bad pd_fused_proxy_ready "(see $ARTIFACTS/pd-proxy-fused.log)"
fi

if [ "$FUSED_OK" = 1 ]; then
    snap "$KV_DIR" >"$TMPD/kv-f0"
    snap "$ARTIFACTS/pd-meta-fused" >"$TMPD/md-f0"
    bf="$(big_body "pd${RUN}f" false "mountain rivers converge toward the distant sea beneath pale open skies" "pd${RUN}c")"
    rf="$(curl -s -w '\n%{http_code}' --max-time 180 \
        -H 'Content-Type: application/json' -d "$bf" "$P2_URL/v1/chat/completions")"
    check_eq pd_fused_big_200 200 "$(printf '%s' "$rf" | tail -n1)"
    # no PD pre-step, no transfer fields, no restore attempt (fresh key —
    # `restored` stays '-') — the plain fused path, exactly like the legacy
    # single-backend big request
    check_eq pd_fused_xlf_mode "-" "$(xlf_get "$XLF_F" 1 lpcache-pd-mode)"
    check_eq pd_fused_xlf_prefill_slot "-" "$(xlf_get "$XLF_F" 1 lpcache-prefill-slot)"
    check_eq pd_fused_xlf_transfer "-" "$(xlf_get "$XLF_F" 1 lpcache-kv-transfer-ms)"
    check_eq pd_fused_xlf_restored "-" "$(xlf_get "$XLF_F" 1 lpcache-restored)"
    check_eq pd_fused_xlf_is_big true "$(xlf_get "$XLF_F" 1 lpcache-is-big)"
    check_ge pd_fused_kv_saved 1 "$(wait_new "$KV_DIR" "$TMPD/kv-f0" 1 15)"
    check_ge pd_fused_meta_written 1 "$(wait_new "$ARTIFACTS/pd-meta-fused" "$TMPD/md-f0" 1 15)"
fi

# --- segment 3: sticky mode on a role=both fleet (served in place) ---------------
XLF_S="$ARTIFACTS/pd-request-sticky.log"
start_pd_proxy sticky "$BACKENDS_BOTH" "$ARTIFACTS/pd-meta-sticky" "$XLF_S"
P3_URL="http://$HOST:$PD_PORT"
STICKY_OK=0
if wait_proxy_ready "$PD_PORT" 30; then
    PD3_PID=$PD_PID
    ok pd_sticky_proxy_ready "(port $PD_PORT, role=both fleet)"
    STICKY_OK=1
else
    bad pd_sticky_proxy_ready "(see $ARTIFACTS/pd-proxy-sticky.log)"
fi

if [ "$STICKY_OK" = 1 ]; then
    snap "$KV_DIR" >"$TMPD/kv-s0"
    snap "$ARTIFACTS/pd-meta-sticky" >"$TMPD/md-s0"
    bs="$(big_body "pd${RUN}k" false "quiet harbor lanterns flicker while fishermen mend their nets beyond the breakwater" "pd${RUN}d")"
    rk="$(curl -s -w '\n%{http_code}' --max-time 180 \
        -H 'Content-Type: application/json' -d "$bs" "$P3_URL/v1/chat/completions")"
    check_eq pd_sticky_big_200 200 "$(printf '%s' "$rk" | tail -n1)"
    # in-place: no prefill task, no transfer; one normal save like the fused path
    check_eq pd_sticky_xlf_mode sticky "$(xlf_get "$XLF_S" 1 lpcache-pd-mode)"
    check_eq pd_sticky_xlf_prefill_slot "-" "$(xlf_get "$XLF_S" 1 lpcache-prefill-slot)"
    check_eq pd_sticky_xlf_transfer "-" "$(xlf_get "$XLF_S" 1 lpcache-kv-transfer-ms)"
    check_eq pd_sticky_xlf_restored "-" "$(xlf_get "$XLF_S" 1 lpcache-restored)"
    check_ge pd_sticky_kv_saved 1 "$(wait_new "$KV_DIR" "$TMPD/kv-s0" 1 15)"
    check_ge pd_sticky_meta_written 1 "$(wait_new "$ARTIFACTS/pd-meta-sticky" "$TMPD/md-s0" 1 15)"
fi

echo
echo "== $PASS passed, $FAIL failed =="
if [ "$FAIL" -eq 0 ]; then
    echo "PD PASS"
else
    echo "PD FAIL"
    exit 1
fi