# `tests/live` — live regression harness

A committed end-to-end harness that runs `lpcache` against a **real**
`llama-server` and a **real** model on disk (CPU-only by default). It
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
| `start-server.sh` | start `llama-server` (CPU-only: `NGL=0`), wait for `/health` |
| `start-proxy.sh` | start `lpcache` with the built-in plugin stack (`keyword`, `result_cache`, `request_log`, `payload_log`, `dashboard`, `accounting` — see *Coverage* below for the three built-ins it does not load) + caller identity (two **ephemeral** tenants; `IDENTITY=off` disables it — open access, the proxy default) + `COALESCE_REQUESTS=true`, wait for readiness |
| `regression.sh` | targeted behaviour checks (see below) |
| `coalesce.py` | coalescing proof: slow leader + follower → same completion id, `coalesced_followers` +1 |
| `loadtest.py` | parameterized threaded load test (stdlib only): throughput, latency percentiles, unique completion ids, per-tenant key distribution |
| `stop.sh` | stop both processes via pidfiles (`--purge` also deletes the artifacts dir) |

`regression.sh` checks: identity 401-missing / 401-invalid / 200-valid (with
`IDENTITY=off` instead: 200 for missing / invalid / valid keys, a no-key chat
completion 200, `/_control/identity/list` 503 and zero `tenant-*` dashboard
attribution) ·
dashboard reachable without a key · keyword blocklist 400 (case-insensitive)
+ clean 200 · result_cache miss→hit (same completion id, hit ≥5× faster) ·
big request (>500 words) 200 with KV + meta files written and **every**
filename matching `[A-Za-z0-9._-]` · pin/unpin 200 round-trip on a real
64-hex meta key · pin key-validation negatives (traversal / short /
uppercase → 400).

## Coverage vs. the mock suite

The live harness is a **targeted** complement, not a superset: the
`cargo test --workspace` suite (466 passing + 2 ignored; catalog:
[test-cases/](../test-cases/README.md)) covers every regression scenario
and all nine built-in plugins against `MockLlama`, and `regression.sh` +
the Python tools re-verify end-to-end the subset only a real server and
real disk can exercise (real KV file names + llama-server filename
validation, a disk-backed result cache, real multi-request throughput):

- **Asserted live:** identity gating (on and off), dashboard reachability +
  tenant attribution, the `keyword` prefilter, `result_cache` miss→hit, KV
  save + meta write with filesystem-safe filenames, pin/unpin + pin-key
  validation, request coalescing (`coalesce.py`), and multi-request
  throughput/latency (`loadtest.py`). The `llama` backend client is
  exercised by every check — `main.rs` always builds the backend clients
  through it (from `BACKENDS` or the `LLAMA_URL` fallback), even though no
  explicit `llama` spec is in `PLUGINS`.
- **Enabled but not asserted:** `request_log`, `payload_log` and
  `accounting` run in the stack and write their artifacts under
  `$ARTIFACTS` during a run (`lpcache-request.log`, `payloads/`, `spool/`),
  but `regression.sh` does not check them — inspect them by hand after a run.
- **Not in the live stack:** `qwen_guard` (needs a second guard
  `llama-server`) and `chain` (nested prefilter specs) — both are covered
  by plugin unit tests in the mock suite.

## Quickstart

```sh
export MODEL=/path/to/Llama-3.2-1B-Instruct-Q8_0.gguf   # required
export LLAMA_SERVER=/path/to/llama-server               # optional (default: $PATH)
cargo build --release                                   # target/release/lpcache

tests/live/start-server.sh        # backend  :8099 (CPU)
tests/live/start-proxy.sh         # proxy    :8085 (full plugin stack)

tests/live/regression.sh
python3 tests/live/coalesce.py
python3 tests/live/loadtest.py --requests 500 --concurrency 4

tests/live/stop.sh --purge        # teardown + delete artifacts
```

## Knobs (environment variables, defaults in parentheses)

Backend: `MODEL` (required), `LLAMA_SERVER` (`llama-server`), `HOST`
(127.0.0.1), `PORT` (8099), `NGL` (0 = CPU-only), `NP` (4), `CTX` (8192),
`THREADS` (`nproc`), `API_KEY` (777), `EXTRA_ARGS` (—).
Proxy: `LPCACHE_PORT` (8085), `LLAMA_URL` (http://127.0.0.1:8099),
`LLAMA_API_KEY` (777), `N_SLOTS` (4), `IDENTITY` (`on` — `off` starts the
proxy with its default of no identity file: open access, presented keys
ignored), `LPCACHE_BIN` (`<repo>/target/release/lpcache`), `ARTIFACTS`
(`tests/live/artifacts`),
`META_DIR` / `KV_DIR` / `RC_DIR` / `PAYLOAD_DIR` / `SPOOL_DIR` / `REQLOG`
(under `ARTIFACTS`). `KV_DIR`/`META_DIR` must be overridden **consistently
across all scripts** when changed. `coalesce.py` / `loadtest.py` take
`--url` and a repeatable `--key` (defaults: `LPCACHE_URL`, then
`$ARTIFACTS/keys.env`); `regression.sh` takes `BASE` and sources the
tenant keys from `$ARTIFACTS/keys.env`.

## Artifacts & key safety

Everything run-local lands in `tests/live/artifacts/` — **gitignored**, on
persistent disk (not tmpfs), so a reboot doesn't lose the evidence:
`llama-server.log`, `lpcache.log`, pidfiles, `identities.json`
(identity-on runs only; **pre-hashed keys only**), `keys.env`
(**raw keys — never commit**),
`lpcache-request.log` (XLF), `rc/`, `payloads/`, `spool/`, `meta/`,
`kvcache/`. Tenant keys are regenerated fresh on every `start-proxy.sh`
run. `stop.sh --purge` deletes the whole directory.

## Notes

- `lpcache` binds `0.0.0.0` (no host option) — the harness is meant for
  localhost/trusted networks; with the default `IDENTITY=on` the identity
  middleware gates every non-operator route (`IDENTITY=off` leaves the
  proxy open, matching a deployment without `LPCACHE_IDENTITY_FILE`).
- The big-request check writes one ~60 MB KV file per run (Q8_0, 4 slots);
  short load-test prompts deliberately stay under `BIG_THRESHOLD_WORDS`
  (500) so a 500-request run doesn't trigger a multi-GB KV I/O storm.
- `coalesce.py` needs a prompt above the big threshold (slow prefill on
  CPU) **and** a unique prompt per run — a stale `result_cache` entry
  would serve both requests and bypass coalescing (the cache is consulted
  before coalescing).
- Older `llama-server` builds may not know `--no-ui` (use
  `EXTRA_ARGS="--no-webui"` and drop the built-in flag if so).