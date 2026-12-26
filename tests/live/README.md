# `tests/live` — live regression harness

A committed end-to-end harness that runs `lpcache` against a **real fleet**
of `llama-server` instances (4 by default) and a **real** model on disk
(CPU-only by default). It
complements the mock-backend suite (`tests/api/`, `tests/client.rs`),
which needs neither, by exercising the real things mocks can't: real KV
save/restore file names on disk, real llama-server filename validation,
real disk-backed result cache, and real multi-request throughput.

This is the harness behind the recorded scale run in
[PLUGINS.md §6.8](../../PLUGINS.md#68-scale-run-on-cpu-lpcache-0150)
(500 requests @ concurrency 4, 0 errors, `lpcache 0.15.0`, CPU-only).

## Contents

| File | Role |
|---|---|
| `start-server.sh` | start the `llama-server` **fleet** (`SERVER_COUNT` instances, default 4, on consecutive ports `PORT`..`PORT+SERVER_COUNT-1`; CPU-only: `NGL=0`; one shared KV dir, identical geometry), wait for each `/health`, write `servers.env` |
| `start-proxy.sh` | start `lpcache` fronting the fleet via its `BACKENDS` JSON (no `servers.env`: the single-`LLAMA_URL` fallback) with the built-in plugin stack (`keyword`, `chain` wrapping a second keyword, `result_cache` with `cache_control`, `request_log`, `payload_log`, `dashboard`, `accounting` — `qwen_guard` runs in its own self-contained segment; see *Coverage* below) + caller identity (two **ephemeral** tenants; `IDENTITY=off` disables it — open access, the proxy default) + `COALESCE_REQUESTS=true`, wait for readiness |
| `regression.sh` | the 16 targeted behaviour-check groups covering all nine built-ins (see below) |
| `guard_mock.py` | deterministic Qwen3Guard-style guard stand-in for `regression.sh`'s qwen_guard segment: marker-routed `Safety:` verdicts over a real `/v1/chat/completions` endpoint (stdlib only) |
| `coalesce.py` | coalescing proof: slow leader + follower → same completion id, `coalesced_followers` +1 |
| `loadtest.py` | parameterized threaded load test (stdlib only): throughput, latency percentiles, unique completion ids, per-tenant key distribution |
| `kv_loadtest.py` | KV-cache save/restore load test (stdlib only): four-phase concurrent workload — cold big saves, self-restore repeats (save-skip), prefix-candidate restores (save + similarity-save-skip) — gated on HTTP 200s, set-diff accounting of new KV/meta file names, dashboard counters and per-phase XLF restore fields |
| `pd_test.sh` | PD-disaggregation live check: spawns a second real `llama-server` (decode role, shares the harness KV dir for the handoff) + three PD-configured proxies — disagg handoff (XLF `pd-mode`/`prefill-slot`/`kv-transfer-ms`, decode-pool routing, wire restore, SSE streaming), fused (legacy equivalence) and sticky (in-place) segments; reaps everything on exit |
| `stop.sh` | stop `lpcache` + every fleet instance via pidfiles (`--purge` also deletes the artifacts dir) |

`regression.sh` checks (16 groups — the script header documents each):
identity 401-missing / 401-invalid / 200-valid (with `IDENTITY=off`
instead: 200 for missing / invalid / valid keys, a no-key chat completion
200, `/_control/identity/list` 503 and zero `tenant-*` dashboard
attribution) ·
dashboard reachable without a key + `/api/stats` counters + the backend
fleet (every instance reported, none down) · keyword
blocklist 400 (case-insensitive) + clean 200 · the `chain`-nested keyword
400 · small request 200 with **no** KV/meta file · result_cache miss→hit
(same completion id, hit ≥5× faster — the ratio assumes a real backend's
generation time) + `Cache-Control: no-cache` bypass · big request (>500
words) 200 with KV + meta files written and **every** filename matching
`[A-Za-z0-9._-]` · streaming SSE passthrough + the post-stream KV save ·
pin/unpin 200 round-trip on a real 64-hex meta key · pin key-validation
negatives (traversal / short / uppercase → 400) · the XLF request log (4
header lines + well-formed records) · the payload log (payload + paired
headers; a malformed body captured as `-nokey`) · the accounting JSONL
spool record · whole-fleet drain → fast 503 → resume → 200 · and the self-contained
`qwen_guard` segment (Unsafe verdict 400, Safe 200, unparseable fails
open 200).

`kv_loadtest.py` is the **KV save/restore load test**: a four-phase
concurrent workload against the real backend — cold big saves →
self-restore repeats (`Cache-Control: no-cache` so the result cache can't
serve them) → prefix-candidate restores with the save firing →
prefix-candidate restores with the similarity-save-skip firing — gated
on HTTP 200s, **set-diff accounting of new KV/meta file names**
(META_MAX-prune safe), cumulative dashboard counters and per-phase XLF
restore fields (`restored`, `restore-call`, `restore-candidate`,
`lcp-ratio`, `save-sim`). It is the live end-to-end coverage of the
`SKIP_SAVE_ON_SELF_RESTORE` and `SKIP_SAVE_SIMILARITY_TH` rules (two of
the audit's future-extension candidates below).

`pd_test.sh` is the **PD-disaggregation live check**: the harness fleet runs
every backend as `role=both`, so it cannot exercise the prefill/decode
split — the script spawns what PD needs
— a second real `llama-server` (the decode-role backend, sharing the
harness `KV_DIR` for the save/restore handoff) plus three PD-configured
proxies — and checks the **disagg** handoff (XLF `pd-mode=pd`,
`prefill-slot`, `kv-transfer-ms`, decode-pool routing, the decode's
own-key wire restore, SSE streaming through the decode task), the
**fused** legacy equivalence and the **sticky** in-place path, reaping
everything on exit (EXIT trap).

## Coverage vs. the mock suite

The live harness is a **targeted** complement, not a superset: the
`cargo test --workspace` suite (466 passing + 2 ignored; catalog:
[test-cases/](../test-cases/README.md)) covers every regression scenario
and all nine built-in plugins against `MockLlama`, and `regression.sh` +
the Python tools re-verify end-to-end the subset only a real server and
real disk can exercise (real KV file names + llama-server filename
validation, a disk-backed result cache, real multi-request throughput).

**All nine built-in plugins are exercised by the harness:**

- **In the main stack** (`start-proxy.sh`): `keyword`, `chain` (wrapping a
  second keyword), `result_cache` (with `cache_control`), `request_log`,
  `payload_log`, `dashboard`, `accounting` — `regression.sh` asserts their
  behaviour *and* their on-disk artifacts (XLF records, payload + headers
  files incl. the `-nokey` capture, the JSONL spool, the dashboard
  counters).
- **Self-contained segment**: `qwen_guard` runs against `guard_mock.py`, a
  deterministic verdict stand-in (a real Qwen3Guard-Gen model is not an
  input to the harness) — the plugin, its guard HTTP call, the verdict
  parsing and the 400-reject / fail-open paths are the real ones.
- **Implicit everywhere**: the `llama` backend client — `main.rs` always
  builds the backend clients through it (from `BACKENDS` or the
  `LLAMA_URL` fallback), even though no explicit `llama` spec is in
  `PLUGINS`.

Recorded counterparts (cargo suite) for each live check:

| Live check(s) | Catalogued counterparts |
|---|---|
| `identity_*` | `identity_middleware_gates_requests_and_revokes_without_restart` (E2E) + 7 `identity` unit |
| `dashboard_*` | the 9 `dashboard_*` E2E + 25 `dashboard` unit |
| `keyword_*`, `chain_*` | the 8 `prefilter_*` E2E + 11 `keyword` + 3 `chain` unit |
| `small_request_*`, `big_request_*` | `nonstream_small_request_no_save_no_meta`, `nonstream_big_request_saves_and_writes_meta`, `path_style_backend_model_id_yields_valid_kv_filenames` (E2E) |
| `result_cache_*` | the 7 `result_cache_*` E2E + 23 unit |
| `stream_*` | `stream_request_passes_sse_and_saves_afterwards` (E2E) |
| `meta_pin_*` | `pin_endpoint_protects_entry_from_lru_prune`, `pin_endpoint_rejects_malformed_body`, `pin_endpoint_rejects_non_hex_keys` (E2E) + pin unit |
| `request_log_*` | the 6 `request_log_*` E2E + 14 unit |
| `payload_log_*` | `payload_log_writes_one_file_per_request` (E2E) + 9 unit |
| `accounting_*` | the 3 `accounting_*` E2E + 8 unit |
| `backend_drain_*`, `all_backends_drained_503`, `resumed_*` | `drain_all_backends_503s_fast_then_resume_recovers`, `backend_drain_resume_keeps_in_flight_and_reroutes`, `control_endpoints_reject_bad_index_and_resume_is_idempotent` (E2E) |
| `qwen_guard_*` | 17 `qwen_guard` unit (catalog suite 12) — the live segment is its first end-to-end coverage |
| `coalesce.py` | the 8 `coalesce_*` E2E + 5 unit |
| `loadtest.py` | no cargo counterpart (reports throughput/latency; the recorded scale run is PLUGINS.md §6.8) |

Still mock-suite-only (they need heterogeneous model ids, faulty backends
or TCP-level fault injection — the live fleet is homogeneous and healthy
by construction): model-aware
routing, failover/probe recovery, client-cancel aborts and the
coalescing race edges — the full classification is in the audit below.
(PD disaggregation moved out of this list: `pd_test.sh` spawns its own
second backend + PD-configured proxies and covers it live.)

### Coverage audit vs. the catalog (2026-12-26)

Does the live harness contain every catalogued test case? **No — by
design.** The audit classifies all 93 `tests/api/` E2E cases (names
verified 1:1 against the test files) against the live checks; the other
375 catalogued/uncatalogued tests are in-process unit mechanics
(config/hashing/slot-manager/coalesce/kv internals, plugin factory &
verdict-parsing units, registry loaders, XLF/spool rendering units) or
separate crates (configurator 31, accountant 23, 3 doctests) — not
externally observable by construction:

| Status | Count | Meaning |
|---|---|---|
| **LIVE** | 17 | a live check asserts the same behaviour end-to-end |
| **PARTIAL** | 6 | live exercises the area, not the specific assertion |
| **Not implemented live** | 36 | implementable with config-spec variants or pre-seeded state (self-restore / similarity-save skips, prune pressure, startup scans, legacy-meta migration, log rotation, short-TTL cache, queue-size / flag-off / custom-path proxy variants, XLF field assertions, …) — future-extension candidates |
| **Structurally mock-only** | 34 | need multi-backend topologies (PD, model routing, failover), faulty backends, TCP-level aborts, in-process introspection (restore-call counting, LRU, coalescing-group internals) or HTML/chart rendering |

The 17 **LIVE** cases: `nonstream_small_request_no_save_no_meta`,
`nonstream_big_request_saves_and_writes_meta`,
`stream_request_passes_sse_and_saves_afterwards`,
`invalid_json_body_rejected`,
`coalesce_concurrent_identical_requests_single_backend_call` (via
`coalesce.py`), `drain_all_backends_503s_fast_then_resume_recovers`,
`dashboard_counters_update_after_requests`,
`dashboard_page_and_stats_reachable`, `pin_endpoint_rejects_malformed_body`,
`pin_endpoint_rejects_non_hex_keys`,
`payload_log_writes_one_file_per_request`, `prefilter_accepts_clean_request`,
`prefilter_is_case_insensitive_by_default`,
`prefilter_rejects_keyword_request_before_backend`,
`result_cache_no_cache_header_bypasses_the_cache`,
`result_cache_serves_cached_result_without_backend`,
`accounting_spool_writes_jsonl_records`.

The 6 **PARTIAL**: `models_endpoint_returns_configured_id` (the readiness
probe hits `/v1/models` but does not assert the id list),
`identity_middleware_gates_requests_and_revokes_without_restart` (gating
asserted live, revoke-without-restart not),
`path_style_backend_model_id_yields_valid_kv_filenames` (sanitization
asserted for the plain model id),
`request_log_logs_failed_request_without_pipeline` (the 422 produces an
XLF record live; its fields are not asserted), `request_log_writes_xlf_record`
(structure + record shape asserted, not every field value),
`accounting_records_kv_restore_and_resource_fields` (record shape
asserted, not the resource-field values).

The full 93-row classification — every test with its theme, status and
reason — lives in the [07-api-e2e.md appendix](../test-cases/07-api-e2e.md#appendix-live-harness-coverage-audit-2026-12-26).

**Follow-up (same day):** the `kv_loadtest.py` load test (see *Contents*
above) now exercises the **self-restore / similarity-save skips** and
**prune pressure** live end-to-end against the real backend (validated
on a dirty artifacts dir at the `META_MAX` cap), and `pd_test.sh` closes
the two **PD-disaggregation** E2E catalog cases live
(`pd_disagg_prefills_then_decodes_with_kv_transfer`,
`pd_fused_mode_matches_legacy_big_request`) plus the sticky in-place path
and PD streaming — the audit table above remains the point-in-time
snapshot for `regression.sh` alone.

## Quickstart

```sh
export MODEL=/path/to/Llama-3.2-1B-Instruct-Q8_0.gguf   # required
export LLAMA_SERVER=/path/to/llama-server               # optional (default: $PATH)
cargo build --release                                   # target/release/lpcache

tests/live/start-server.sh        # fleet    :8099-8102 (CPU, 4 instances; SERVER_COUNT to change)
tests/live/start-proxy.sh         # proxy    :8085 (built-in plugin stack)

tests/live/regression.sh
python3 tests/live/coalesce.py
python3 tests/live/loadtest.py --requests 500 --concurrency 4
python3 tests/live/kv_loadtest.py
tests/live/pd_test.sh                # PD disaggregation (needs MODEL; spawns its own decode backend + proxies)

tests/live/stop.sh --purge        # teardown + delete artifacts
```

## Knobs (environment variables, defaults in parentheses)

Backend fleet: `MODEL` (required), `LLAMA_SERVER` (`llama-server`), `HOST`
(127.0.0.1), `PORT` (8099 — base port; instances use consecutive ports),
`SERVER_COUNT` (4), `NGL` (0 = CPU-only), `NP` (4), `CTX` (8192),
`THREADS` (`nproc`), `API_KEY` (777), `EXTRA_ARGS` (—). `start-server.sh`
writes `servers.env` (`LPCACHE_BACKEND_URLS`), which `start-proxy.sh` turns
into the proxy's `BACKENDS` JSON; without it the proxy falls back to the
single `LLAMA_URL` backend (a `SERVER_COUNT=1` stack still works).
Proxy: `LPCACHE_PORT` (8085), `LLAMA_URL` (http://127.0.0.1:8099),
`LLAMA_API_KEY` (777), `N_SLOTS` (4), `IDENTITY` (`on` — `off` starts the
proxy with its default of no identity file: open access, presented keys
ignored), `LPCACHE_BIN` (`<repo>/target/release/lpcache`), `ARTIFACTS`
(`tests/live/artifacts`),
`META_DIR` / `KV_DIR` / `RC_DIR` / `PAYLOAD_DIR` / `SPOOL_DIR` / `REQLOG`
(under `ARTIFACTS`). `KV_DIR`/`META_DIR` must be overridden **consistently
across all scripts** when changed. `coalesce.py` / `loadtest.py` /
`kv_loadtest.py` take `--url` and a repeatable `--key` (defaults:
`LPCACHE_URL`, then `$ARTIFACTS/keys.env`); `regression.sh` takes `BASE`
and sources the tenant keys from `$ARTIFACTS/keys.env`. `kv_loadtest.py`
also takes phase-shaping flags (`--bases`, `--rounds`, `--concurrency`,
`--words`, `--words-per-block`, `--lcp-th`, `--skip-save-th`) whose
defaults mirror the proxy defaults (see its module docstring).

## Artifacts & key safety

Everything run-local lands in `tests/live/artifacts/` — **gitignored**, on
persistent disk (not tmpfs), so a reboot doesn't lose the evidence:
`llama-server-<port>.log` (one per fleet instance), `servers.env`,
`lpcache.log`, pidfiles, `identities.json`
(identity-on runs only; **pre-hashed keys only**), `keys.env`
(**raw keys — never commit**),
`lpcache-request.log` (XLF), `lpcache-guard.log` (the qwen_guard
segment's second proxy), `rc/`, `payloads/`, `spool/`, `meta/`,
`kvcache/`, `guard-meta/`, `guard-kv/`. Tenant keys are regenerated fresh
on every `start-proxy.sh` run. `stop.sh --purge` deletes the whole
directory.

## Notes

- `lpcache` binds `0.0.0.0` (no host option) — the harness is meant for
  localhost/trusted networks; with the default `IDENTITY=on` the identity
  middleware gates every non-operator route (`IDENTITY=off` leaves the
  proxy open, matching a deployment without `LPCACHE_IDENTITY_FILE`).
- The two big-request checks (non-streaming + streaming) write one ~60 MB
  KV file each per run (Q8_0, 4 slots); short load-test prompts
  deliberately stay under `BIG_THRESHOLD_WORDS` (500) so a 500-request run
  doesn't trigger a multi-GB KV I/O storm. The two big prompts use
  **different base sentences** — same-base big prompts are ~99%
  block-similar and `SKIP_SAVE_SIMILARITY_TH` (0.85) would skip the
  second one's save.
- The fleet shares one `KV_DIR` and identical `-np`/`-c` geometry: the slot
  state file is geometry-dependent, so cross-backend KV restores are only
  accepted between matching instances (`n_stream mismatch`, HTTP 400
  otherwise) — `start-server.sh` starts every instance with the same knobs
  for that reason.
- The `qwen_guard` segment spawns `guard_mock.py` + a second (identity-free,
  plugin-minimal) proxy instance on free ports, waits for both to accept
  connections, and reaps them on exit (an EXIT trap covers early failure);
  its log is `lpcache-guard.log`.
- `result_cache_hit_much_faster`'s 5× ratio needs a real backend's
  generation time — against an instant stand-in backend only the
  same-completion-id assertion is meaningful.
- **Dry-running without a real server.** The harness can be exercised
  against the `mock_llama` example (`cargo build --example mock_llama`;
  then `mock_llama <port> <model-id> <kv-dir> [body-delay-ms]` with
  `start-proxy.sh` pointed at it — its backend probe falls back to
  `/v1/models`, which the mock serves; use an isolated `ARTIFACTS` so no
  `servers.env` leaks the real fleet in): `regression.sh` passes 42/43
  (only `result_cache_hit_much_faster` needs a real backend's generation
  time; 45/46 with `IDENTITY=off` — the identity section runs 6 checks
  instead of 3, same single timing gate; the fleet check passes via the
  single-backend fallback: 1 mock backend, 0 down) and `coalesce.py`
  passes when the mock has a body delay (e.g. `1500`) so the follower
  joins the leader's in-flight window. `loadtest.py` runs mechanically,
  but its unique-completion-id gate is real-backend-only (the mock
  returns a fixed id).
- `coalesce.py` needs a prompt above the big threshold (slow prefill on
  CPU) **and** a unique prompt per run — a stale `result_cache` entry
  would serve both requests and bypass coalescing (the cache is consulted
  before coalescing).
- `kv_loadtest.py` mirrors the proxy's KV defaults in its flags
  (`--words-per-block` 100, `--lcp-th` 0.1, `--skip-save-th` 0.85;
  `--meta-max` is informational) — override them when the proxy runs
  non-default values. `--words` must be a multiple of `--words-per-block`
  above `BIG_THRESHOLD_WORDS` (the phase 3/4 save-skip arithmetic relies
  on full blocks). Its save/skip gates are set-diff based (a freshly
  saved key always adds a new file name; pruning only evicts the oldest),
  so runs on a dirty artifacts dir — even at the `META_MAX` cap — stay
  deterministic.
- `pd_test.sh` spawns its own second `llama-server` (the decode-role
  backend, `--slot-save-path` = the harness `KV_DIR` — the shared handoff
  dir) plus three PD-configured proxies on free ports; everything is reaped
  on exit (EXIT trap). The slot state file is **geometry-dependent**: the
  decode backend must run the same `-np`/`-c` as the prefill backend or its
  restore is rejected (`n_stream mismatch`, HTTP 400) — `DECODE_NP`
  defaults to `PREFILL_NP` for that reason. Run against an idle stack (the
  prefill backend's slots are shared with the main proxy).
- Older `llama-server` builds may not know `--no-ui` (use
  `EXTRA_ARGS="--no-webui"` and drop the built-in flag if so).