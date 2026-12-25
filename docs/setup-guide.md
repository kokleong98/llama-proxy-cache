# Llama Proxy Cache (lpcache) — Setup Guide

Step-by-step guide to deploying the Llama Proxy Cache `lpcache` proxy in front of one
or more **llama.cpp** servers, or smoke-testing it with the built-in mock
backend (no model or GPU required).

```
client (OpenAI API)                llama.cpp backend(s)
        │                                ▲
        ▼                                │ slot pin in body/options/query
┌────────────────────────────────────────────────────────┐
│ lpcache (this project)                              │
│  • prefix hashing  • big/small  • LCP restore lookup   │
│  • slot locks (key-affinity / LRU)  • SSE passthrough│
│  • prefilter: keyword/guard reject + result-cache serve (opt.) │
│  • saves KV cache + writes {model}_{key}.meta.json  │
└────────────────────────────────────────────────────────┘
```

---

## 1. Prerequisites

| Requirement            | Notes                                                                 |
|------------------------|-----------------------------------------------------------------------|
| Rust (stable)          | `rustup` toolchain; `cargo` in `PATH`. Recent stable recommended.    |
| llama.cpp server       | A build with **slot save/restore** support (the `--slot-save-path` flag and `POST /slots/{id}?action=save\|restore` endpoint). A recent release build is fine. |
| A GGUF model           | e.g. `model.gguf` in a directory the server can read.               |
| Ports                  | One port per llama.cpp server (llama.cpp's own default is `8080`), one for the proxy (default `8081`). |

Check your llama.cpp build supports slot save/restore:

```bash
llama-server --help | grep -i slot-save
# expect: --slot-save-path <path>
```

If the flag is missing, rebuild from a recent llama.cpp release.

---

## 2. Build the proxy

```bash
git clone https://github.com/kokleong98/llama-proxy-cache.git lpcache-rs
cd lpcache-rs
cargo build --release
# binary: target/release/lpcache
```

Optional quality gate (CI-style):

```bash
cargo fmt --check
cargo clippy --all-targets
cargo test --workspace
```

---

## 3. Start llama.cpp with slot save/restore enabled

```bash
mkdir -p /var/kvcache

llama-server \
  -m /models/model.gguf \
  -np 4 \
  --slot-save-path /var/kvcache \
  --host 0.0.0.0 \
  --port 8000
```

| Flag                 | Meaning                                                          |
|----------------------|------------------------------------------------------------------|
| `-np 4`              | slot pool size — **must equal `n_slots` in the proxy config**    |
| `--slot-save-path`   | directory where the real KV `.bin` files are written/read by basename |
| `--api-key`          | (optional) backend auth — the proxy's `LLAMA_API_KEY` must match it   |
| `--host`/`--port`    | where the proxy's `BACKENDS` URL points at                      |

> **Note:** without `--slot-save-path`, save/restore calls fail (500) and the
> proxy logs `save_slot_500` — the proxy itself keeps working, but caches are
> never persisted and restore never happens.

For multi-GPU/multi-machine deployments, start one `llama-server` per backend
(on different ports or hosts).

---

## 4. Run the proxy

### 4.1 Single backend (env-var fallback)

```bash
LLAMA_URL=http://127.0.0.1:8000 \
N_SLOTS=1 \
PORT=8081 \
META_DIR=/var/kv_meta \
LOG_LEVEL=INFO \
./target/release/lpcache
```

The same settings can be passed as command-line flags instead of
environment variables (flags win when both are given):

```bash
./target/release/lpcache \
  --llama-url http://127.0.0.1:8000 \
  --n-slots 1 \
  --port 8081 \
  --meta-dir /var/kv_meta \
  --log-level INFO
```

### 4.2 Multiple backends (`BACKENDS` JSON)

```bash
BACKENDS='[
  {"url":"http://127.0.0.1:8000","n_slots":1,"slot_save_path":"/var/kvcache"},
  {"url":"http://127.0.0.1:8001","n_slots":1,"slot_save_path":"/var/kvcache"}
]' \
PORT=8081 \
META_DIR=/var/kv_meta \
./target/release/lpcache
```

When `BACKENDS` is set, `LLAMA_URL`/`N_SLOTS`/`SLOT_SAVE_PATH` are ignored.

The optional per-backend `slot_save_path` (same value as that
`llama-server`'s `--slot-save-path` flag) tells the proxy where the KV
files live, so it can remove them when it prunes old cache entries (see
`META_MAX`). Without it, pruning only removes the small `.meta.json`
index files. A configured directory that is missing at startup logs a
`slot_save_path … does not exist` warning — KV-file pruning is skipped
there until the directory exists.

At startup the proxy also scans `META_DIR` and removes corrupt
(unreadable / schema-invalid) `.meta.json` files, so a crash-damaged cache
dir self-heals before the first request. Their orphan KV files are removed
only with `STARTUP_CLEANUP_KV=true` (otherwise they are left in place and
the removal is noted in the log).

**Multi-backend safety:** give every `llama-server` its **own**
`--slot-save-path` directory (e.g. `/var/kv/be0`, `/var/kv/be1`). Several
llama.cpp processes sharing one directory write/rewrite the same KV
files non-atomically; a save concurrent with a restore of the same key
can corrupt the file or even crash the server (llama.cpp-side issue).
The proxy copes with a dead backend — a connection failure trips a
circuit breaker (5 s, escalating 10 s / 20 s / 40 s / 60 s on repeated
failures), the failing request is retried once on another backend, and
the proxy keeps serving on the remaining backends. Cooling backends are
probed every second, so a restarted backend rejoins within about a second
of coming back up. For a planned restart, the [runtime drain control
(4.2.2)](#422-runtime-drain-control-restarting-one-backend) is the
cleaner path: drain the backend first so no new request is picked for it
while it is down. Per-instance directories
are the safe setup. The meta index (`META_DIR`) is shared, so a restore
candidate may point at a KV file that only exists in another backend's
directory; in that case the restore fails and the request proceeds with
a full prefill (no data loss, just a slower request).

### 4.2.1 Model-aware routing (optional)

When the backends serve **different models**, give each `BACKENDS` entry
the model it serves:

```bash
BACKENDS='[
  {"url":"http://127.0.0.1:8000","n_slots":1,"slot_save_path":"/var/kv/be0","model_id":"Llama-3.2-1B"},
  {"url":"http://127.0.0.1:8001","n_slots":1,"slot_save_path":"/var/kv/be1","model_id":"Qwen2.5-0.5B"}
]' \
PORT=8081 \
META_DIR=/var/kv_meta \
./target/release/lpcache
```

`model_id` is **all-or-nothing**: set on every backend or on none — a
mixed set is a startup error (the message names the offending entries).
Once enabled:

- the request's `model` must match a configured id (case-insensitive) or
  the request is rejected with `404 model not found: <model> (available:
  …)` — no slot or backend work happens;
- requests only run on matching backends (a down backend cannot be
  "covered" by another model's backend);
- `GET /v1/models` advertises the configured ids instead of `MODEL_ID`;
- the cache key includes the requested model, and KV files are stored as
  `{lowercase(model_id)}_{key}` (the model prefix is filesystem-sanitized) — two models sharing a
  `--slot-save-path` dir can no longer collide;
- the proxy logs `model_routing_enabled models=[…]` at startup.

Without any `model_id` (the default) behaviour is exactly as before.

Expected startup logs:

```
client_init url=http://127.0.0.1:8000 api_key=false
client_init url=http://127.0.0.1:8001 api_key=false
slot_manager n_backends=2 total_slots=2
app_start version=0.12.0 n_backends=2 port=8081 meta_max=10 stream_queue=16
listening on 0.0.0.0:8081
```

### 4.2.2 Runtime drain control (restarting one backend)

Two operator endpoints are always mounted (no configuration — assume a
trusted network, like the rest of the proxy's surface):

- `POST http://<proxy-host>:<port>/_control/backends/<i>/drain`
- `POST http://<proxy-host>:<port>/_control/backends/<i>/resume`

(`i` is the backend's index in `BACKENDS`.) **Drain** takes backend `i`
out of rotation at runtime: no new request is assigned to it —
unconditionally, so even the all-down fail-open path never routes into
it — while requests already in flight on its slots finish normally.
**Resume** clears the drain and re-joins the backend with the same
health check the background probe loop uses (one `GET /v1/models`): if
it answers, the backend is eligible immediately; if it does not (still
starting up), it stays out and the 1 s probe loop keeps checking until
it does. Both answer with the backend's updated state (`drained`,
`down`, `cooldown_secs`, `failure_streak`; resume adds `rejoined`) and
`404` when `i` is out of range. With dashboard enabled, the Backends
tab offers the same as buttons per row (a drained row shows a
`DRAINED` badge; the button flips between **Drain** and **Resume**).

Typical runbook for restarting one `llama-server` in a multi-backend
pool (faster and cleaner than letting the circuit breaker notice the
dead backend on its own):

```sh
# 1. take backend 1 out of rotation (in-flight requests finish normally)
curl -X POST http://localhost:8081/_control/backends/1/drain
# 2. restart that llama-server
# 3. re-join it (re-joins as soon as it answers /v1/models;
#    if it is still starting up, the 1 s probe loop keeps checking)
curl -X POST http://localhost:8081/_control/backends/1/resume
```

With **every** backend drained, chat requests fail fast with
`503 all slots busy, please retry later` (no slot is eligible — the
acquire fails immediately instead of waiting out the 300 s timeout);
resume at least one backend to restore service.

### 4.2.3 Prefill/decode disaggregation (optional)

With `PD_DISAGGREGATION=true`, a *big* request is split into two
independently-routed tasks instead of one fused single-slot run: a
**prefill** task (a `chat` call bounded to `PD_PREFILL_MAX_TOKENS` that
computes the prompt KV, then `action=save`) and a **decode** task
(`action=restore` of that KV, then the generating `chat`). Each task is
picked from a per-backend **role pool** — `role: prefill` backends only
run the prefill, `role: decode` backends only run the decode, `role:
both` (the default) serves both — so the two phases can land on different
machines:

```bash
BACKENDS='[
  {"url":"http://127.0.0.1:8000","n_slots":1,"slot_save_path":"/var/kv/be0","role":"prefill"},
  {"url":"http://127.0.0.1:8001","n_slots":1,"slot_save_path":"/var/kv/be0","role":"decode"}
]' PD_DISAGGREGATION=true PD_DECODE_MODE=disagg ./target/release/lpcache
```

Notes:

- The two backends must share a `--slot-save-path` dir (here
  `/var/kv/be0`) — the handoff is exactly the existing save/restore
  contract.
- `PD_DECODE_MODE` picks the placement: `sticky` (default — reuse the
  prefill slot in place when it is `role=both`/KV-capable, i.e. no KV
  transfer), `disagg` (always hand off to a separate decode slot) or
  `fused` (no split).
- A `kv_cache: false` backend joins **neither** pool (fused/fallback
  only) and a `role: decode` + `kv_cache: false` combination is a startup
  error.
- **Every failure degrades, never errors**: a prefill failure, an empty
  pool, or a decode-pool timeout all fall back to the fused single-slot
  path. The request log's `lpcache-pd-mode` records `pd` / `sticky` /
  `fallback` per request, and the dashboard's Backends tab shows each
  backend's role + pool membership.
- With `PD_DISAGGREGATION` unset (the default) the roles are inert and
  a stock setup behaves identically. Full design:
  [pd-disaggregation.md](pd-disaggregation.md).

### 4.3 Configuration reference

| Variable              | Default                    | Meaning                                             |
|-----------------------|----------------------------|-----------------------------------------------------|
| `BACKENDS`            | —                          | JSON array `{"url":"...","n_slots":N,"slot_save_path":"...","kv_cache":true,"model_id":"...","role":"both"}`; per-backend `slot_save_path` (the KV-file pruning dir), `kv_cache` (default `true`), `model_id` (model-aware routing — all-or-nothing, see [4.2.1](#421-model-aware-routing-optional)) and `role` (`prefill`/`decode`/`both`, default `both`, the PD pools — see [4.2.3](#423-prefilldecode-disaggregation-optional)) are optional |
| `LLAMA_URL`           | `http://127.0.0.1:8000`    | single-backend fallback when `BACKENDS` is unset    |
| `N_SLOTS`             | `1`                        | slot count for the fallback backend                 |
| `WORDS_PER_BLOCK`     | `100`                      | words per hash block (must be stable — it is part of the restore filter) |
| `BIG_THRESHOLD_WORDS` | `500`                      | requests above this word count are "big" (saved)    |
| `LCP_TH`              | `0.1`                      | min. shared-block ratio (0..1) to restore a cache   |
| `SKIP_SAVE_ON_SELF_RESTORE` | `true`             | skip the post-request KV save when the request successfully restored its own key (a cold restore's 200 proved the KV file's presence; a warm "already running" no-op restore skips while the key's meta file is still on disk, and re-saves to heal it when the meta is gone); a ratio-1.0 *prefix* match (multi-turn extension) is not a self-restore and still saves |
| `SKIP_SAVE_SIMILARITY_TH` | `0.85`             | when `> 0`, skip the post-request KV save + meta write of a big request that successfully restored from a candidate key when the candidate's shared block prefix covers at least this fraction (0..1) of the request's own blocks — a near-duplicate extension's KV adds little beyond the candidate's (limiting KV save API calls); `0` = disabled (always save) |
| `META_DIR`            | `./kv_meta` (relative to CWD) | where `{lowercase(model_id)}_{key}.meta.json` files live (the model prefix is filesystem-sanitized; legacy bare `{key}.meta.json` files are still read and migrated on next save) — use an absolute path |
| `META_MAX`            | `10`                        | max meta files kept; oldest are pruned (with their KV files) after each save — 0 disables pruning |
| `STARTUP_CLEANUP_KV`  | `false`                     | the startup scan of `META_DIR` also removes the orphan KV files of removed corrupt metas (the corrupt `.meta.json` files themselves are always removed) |
| `SLOT_SAVE_PATH`      | —                            | the backend's `--slot-save-path` dir (single-backend fallback); where pruned KV files are removed from |
| `REQUEST_TIMEOUT`     | `600` (s)                  | per-request timeout to the backend                  |
| `MODEL_ID`            | `llama.cpp`                | id advertised by `/v1/models` and used as the default `model` field |
| `PORT`                | `8081`                     | proxy listen port (binds `0.0.0.0`)                 |
| `LOG_LEVEL`           | `INFO`                     | `TRACE..ERROR`; `RUST_LOG` overrides it             |
| `STREAM_QUEUE_SIZE`   | `16`                       | capacity of the per-request SSE channel that buffers streamed bytes between the background reader and the HTTP response (must be >= 1; smaller values backpressure the backend faster) |
| `COALESCE_REQUESTS`   | `false`                    | group concurrent same-cache-key requests into one backend call (Rust-only) |
| `SLOT_ROUTING_POLICY`   | `key_affinity`               | slot pick policy: `key_affinity` (for a request with a KV restore key, prefer an idle slot already running that key so the restore is a no-op; otherwise free-first, then least recently used) or `lru` (always free-first, then least recently used) |
| `PD_DISAGGREGATION` | `false` | split big requests into a prefill task (bounded `chat` + KV save) and a decode task (KV restore + generating `chat`), each routed over the per-backend `role` pools (see [4.2.3](#423-prefilldecode-disaggregation-optional)); `false` = the fused single-slot pipeline |
| `PD_DECODE_MODE` | `sticky` | where the decode task runs relative to the prefill: `sticky` (reuse the prefill slot in place when it is `role=both`/KV-capable, else hand off to a decode slot), `disagg` (always hand off to a separate decode slot) or `fused` (no split); any prefill failure or empty pool degrades to the fused path |
| `PD_PREFILL_MAX_TOKENS` | `0` | the prefill task's `max_tokens` bound (llama-server clamps a below-1 bound to one predicted token) |
| `LLAMA_API_KEY`       | —                          | sent to the backend as `Authorization: Bearer <key>` (llama-server `--api-key`); unset = no auth |
| `PLUGINS`             | —                          | JSON **array** of plugin specs `[{"name": "...", "params": {...}}]`; built-in names: `keyword`, `qwen_guard`, `result_cache`, `chain` (prefilters, chained in list order; empty array = no prefilter), `request_log` (the request logger — a spec here takes precedence over the `REQUEST_LOG*` variables), `payload_log` (raw request/response payload logger — a spec here takes precedence over `REQUEST_PAYLOAD_DIR`) and `dashboard` (the real-time statistics web page, at most one). When unset, the legacy `PREFILTER_*` variables below are translated into the equivalent specs |
| `PREFILTER_BLOCKLIST` | —                          | **legacy** (synthesized into a `keyword` plugin when `PLUGINS` is unset): comma-separated keywords; matching requests are rejected with `400` **before** any slot/backend work; unset/blank = disabled |
| `PREFILTER_CASE_INSENSITIVE` | `true`              | **legacy**: keyword matching is case-insensitive (set `false` for exact-case) |
| `PREFILTER_RESULT_CACHE_DIR` | —                   | **legacy** (synthesized into a `result_cache` plugin when `PLUGINS` is unset): the **cache-result path**; when set, fresh same-key non-streaming requests are answered from a cached backend result (`{dir}/{lowercase(model_id)}_{key}.json` — the model prefix is filesystem-sanitized) before any slot/backend work — streaming requests always bypass the cache; unset/blank = disabled |
| `PREFILTER_RESULT_CACHE_TTL` | `300`               | per-entry result-cache expiry in seconds (`0` = entries never expire) |
| `SAVE_RETRIES`          | `3`                        | retries after a failed KV cache save (backend 500 or other error); `0` = no retry |
| `SAVE_RETRY_DELAY_MS`   | `1000` (ms)                | delay between KV cache save retry attempts |
| `REQUEST_LOG`           | `false`                    | when true, one W3C-XLF record per finished request is appended to the request-log file (the built-in `request_log` plugin; see 4.5) |
| `REQUEST_LOG_PATH`      | `lpcache-request.log`      | request-log file location; relative paths resolve against the CWD (the parent dir is created) |
| `REQUEST_LOG_MAX_BYTES` | `10485760` (10 MiB)        | rotation threshold in bytes (`<path>.1`, `<path>.2`, …); `0` = no rotation |
| `REQUEST_LOG_KEEP`      | `5`                        | rotated generations retained (the oldest is dropped); `0` = keep them all |
| `REQUEST_LOG_FIELDS`    | all 41 fields              | comma-separated ordered subset of the known XLF field names (W3C + `lpcache-*` pipeline/performance/resource fields) |
| `REQUEST_PAYLOAD_DIR`   | —                          | **legacy** (synthesized into a `payload_log` plugin when `PLUGINS` is unset): the **payload-log dir**; when set, each chat request's raw request/response payload is written to files under this dir; env var only (no CLI flag) |

Every variable also has a command-line flag; explicit flags take
precedence over environment variables, which take precedence over the
built-in defaults. `--help` prints the full list with defaults:

| Flag                          | Env var             |
|-------------------------------|---------------------|
| `--backends <JSON>`           | `BACKENDS`          |
| `--llama-url <URL>`           | `LLAMA_URL`         |
| `--n-slots <N>`               | `N_SLOTS`           |
| `--words-per-block <N>`       | `WORDS_PER_BLOCK`   |
| `--big-threshold-words <N>`   | `BIG_THRESHOLD_WORDS` |
| `--lcp-th <F>`                | `LCP_TH`            |
| `--skip-save-on-self-restore <BOOL>` | `SKIP_SAVE_ON_SELF_RESTORE` |
| `--skip-save-similarity-th <F>` | `SKIP_SAVE_SIMILARITY_TH` |
| `--meta-dir <PATH>`           | `META_DIR`          |
| `--meta-max <N>`              | `META_MAX`          |
| `--startup-cleanup-kv <BOOL>` | `STARTUP_CLEANUP_KV`|
| `--slot-save-path <PATH>`     | `SLOT_SAVE_PATH`    |
| `--request-timeout <SECS>`    | `REQUEST_TIMEOUT`   |
| `--model-id <ID>`             | `MODEL_ID`          |
| `--port <PORT>`               | `PORT`              |
| `--api-key <KEY>`             | `LLAMA_API_KEY`     |
| `--log-level <LEVEL>`         | `LOG_LEVEL`         |
| `--stream-queue-size <N>`     | `STREAM_QUEUE_SIZE` |
| `--coalesce-requests <BOOL>`  | `COALESCE_REQUESTS` |
| `--slot-routing-policy <POL>`  | `SLOT_ROUTING_POLICY` |
| `--plugins <JSON>`            | `PLUGINS`           |
| `--prefilter-blocklist <LIST>`    | `PREFILTER_BLOCKLIST` (legacy) |
| `--prefilter-case-insensitive <BOOL>` | `PREFILTER_CASE_INSENSITIVE` (legacy) |
| `--prefilter-result-cache-dir <PATH>` | `PREFILTER_RESULT_CACHE_DIR` (legacy) |
| `--prefilter-result-cache-ttl <SECS>` | `PREFILTER_RESULT_CACHE_TTL` (legacy) |
| `--save-retries <N>`            | `SAVE_RETRIES` |
| `--save-retry-delay-ms <MS>`    | `SAVE_RETRY_DELAY_MS` |
| `--request-log <BOOL>`          | `REQUEST_LOG` |
| `--request-log-path <PATH>`     | `REQUEST_LOG_PATH` |
| `--request-log-max-bytes <N>`   | `REQUEST_LOG_MAX_BYTES` |
| `--request-log-keep <N>`        | `REQUEST_LOG_KEEP` |
| `--request-log-fields <LIST>`   | `REQUEST_LOG_FIELDS` |

The cache key is `sha256(backend_model_id + "\n" + prefix)`, where
`backend_model_id` is the model id reported by the **first** configured
backend — so in a multi-backend setup all backends should run the same
model. The same `META_DIR` can be shared by all backends.

### 4.4 Request prefilter & result cache (optional)

A prefilter plugin runs right after the request body is parsed and the
cache key is computed, and **before** coalescing, slot acquisition, KV
restore/save, or backend dispatch. When it short-circuits the request, the
request **never reaches `llama-server`** — no slot is acquired, no KV cache
is restored or saved, no meta file is written, and the request never leads
or joins a coalescing group. Prefilters are selected from the
`lpcache-plugins` library through the `PLUGINS` JSON config — a list of
plugins, chained in order (zero, one, or several):

```bash
PLUGINS='[
  {"name": "keyword", "params": {"keywords": ["bad", "worse"], "case_insensitive": true}},
  {"name": "result_cache", "params": {"dir": "/var/result_cache", "ttl_secs": 300}}
]'
```

Three functional prefilter plugins are built in (enable any combination;
the `chain` plugin additionally composes nested plugin specs under a
single entry via its `filters` param):

- **Keyword blocklist** (`keyword`) — rejects a request whose message
  contents contain a blocked keyword with a `400` JSON error. Matching is
  a plain substring, case-insensitive by default
  (`case_insensitive` param). Logs `prefilter_reject filter=keyword`.
- **Qwen guard** (`qwen_guard`) — classifies the request's combined
  message text with a **Qwen3Guard-Gen** model served by a separate
  llama-server (or any OpenAI-compatible `/v1/chat/completions`
  endpoint) and rejects with a `400` JSON error when the verdict's
  severity level is in `reject_levels` (default `["Unsafe"]`) or any of
  its categories is in `reject_categories` (default none). Params:
  `url` (required, the guard server base URL), `api_key`, `model`,
  `timeout_secs` (default `30`), `max_input_chars` (default `0` = no
  truncation), `on_error` / `on_unparseable` (`"accept"` default, aliases
  `"allow"`/`"block"` — fail open; `"reject"` fails closed with
  `503`/`400`), and `cache_max` (default `0` = off; bounded LRU of
  verdicts keyed by request KV cache key). Non-2xx guard responses
  (llama-server answers `503` while the model is still loading) follow
  `on_error` — warm up the guard before routing traffic when failing
  closed. Logs `prefilter_reject filter=qwen_guard`.
- **Result cache** (`result_cache`) — answers a fresh (non-expired)
  same-key request with a previously cached backend result (the original
  JSON body and status code), read from `{dir}/{lowercase(model_id)}_{key}.json` (the model prefix is filesystem-sanitized). Fresh
  non-streaming results are stored there after the backend call;
  **streaming requests are never served from the cache by default** and
  always fall through to the backend — set the plugin's `cache_streaming`
  param to `true` to also aggregate completed streaming results into a
  non-streaming completion (cached) and serve cached entries to streaming
  clients as SSE. With `cache_control` set to `true`, a request whose
  `Cache-Control` header carries the `no-cache` directive (case-insensitive)
  is forwarded to the backend instead of being answered from the cache.
  Entries expire after the `ttl_secs` param
  (`0` = never) and are removed lazily on read. Logs
  `prefilter_serve filter=result_cache` / `result_cache_hit` on a hit, and
  `result_cache_store_fail` if storing a fresh result fails. The
  `cleanup: "remove_after_serve"` param turns it into a one-shot cache
  (the entry is deleted after it is served once).

When **several** are enabled they are chained in config order — put
`keyword` first so a blocked request is rejected with `400` before a cache
hit could serve it.

**Legacy variables.** `PREFILTER_BLOCKLIST`, `PREFILTER_CASE_INSENSITIVE`,
`PREFILTER_RESULT_CACHE_DIR`, and `PREFILTER_RESULT_CACHE_TTL` keep
working: when `PLUGINS` is unset, the proxy translates them into the
equivalent `keyword` / `result_cache` plugin specs (blocklist first).
`PLUGINS` takes precedence whenever it is set.
With neither set there is no prefilter and no per-request cost. A request
that passes the prefilter logs `prefilter_accept filter=...` (debug level)
and runs the normal pipeline.

> **Note:** the result cache is a whole-request cache keyed on the KV cache
> key (`sha256(backend_model_id + "\n" + prefix)`) — a separate, faster
> layer on top of the KV-cache restore, disabled by default.

### 4.5 Request log (optional)

When `REQUEST_LOG=true` — or a `request_log` spec is listed in `PLUGINS`
(which takes precedence) — the built-in `request_log` plugin appends one
[W3C Extended Log Format (XLF)](https://www.w3.org/TR/xlf-10/) record per
**finished** request (successes, errors and client disconnects — the
record is written when the response body completes or is dropped) to
`REQUEST_LOG_PATH`. The file starts with the XLF header (`#Software`,
`#Version: 1.0`, `#Date-format`, `#Fields`), followed by one
space-separated record per request: the W3C fields (`datetime`,
`cs-method`, `cs-uri`, `c-ip`, `cs(User-Agent)`, `cs-bytes`, `cs-time`,
`sc-status`, `sc-bytes`) plus the `lpcache-*` pipeline fields (model,
stream, key, n-words, is-big, backend, slot, restored, cache-hit,
coalesced, reason) and the `lpcache-*` performance fields (prompt /
completion / cached tokens, prefill and generation time and throughput
from the backend's `usage`/`timings`, plus the proxy-side time to first
token) and the `lpcache-*` resource fields (the proxy process's own CPU
time and disk I/O during the request, plus its resident memory and peak
resident memory when the request completed). Missing values render as `-`.

- **Rotation**: when the file grows beyond `REQUEST_LOG_MAX_BYTES`
  (default 10 MiB) it is rotated (`<path>.1`, `<path>.2`, …, each fresh
  file starting with a new XLF header) and at most
  `REQUEST_LOG_KEEP` (default 5) generations are kept; `0` for either
  disables rotation / keeps all generations. `REQUEST_LOG_FIELDS`
  selects an ordered subset of the 41 known fields.
- Logging never breaks request serving: log I/O failures are logged and
  swallowed.
- The full field list and format details are in the
  [README — Request log](../README.md#request-log).

```bash
REQUEST_LOG=true REQUEST_LOG_PATH=/var/log/lpcache/req.log ./target/release/lpcache
```

### 4.6 Dashboard (optional)

Add a `dashboard` spec to `PLUGINS` (at most one) to serve a
**self-contained** real-time statistics web page (inline CSS + JS, no
external assets — nothing to fetch from a CDN, so it works on
air-gapped boxes). The proxy mounts the page at the plugin's `path`
(default `/dashboard`) and its JSON stats endpoint at
`{path}/api/stats` (optionally `?since=<unix seconds>` to scope the
aggregates to a time range and
`?backend=<index|cached|coalesced|coalesced_groups>` to restrict them to
one backend, to the records served from the result cache, to the
coalesced followers or to the whole coalesced groups — absent = all
backends, the default); the page polls it
every `refresh_ms`
(default 2000) and shows:

- **Time filter**: a dropdown of ranges, grouped into *presets* (30
  seconds, 1 minute, 5 minutes, 15 minutes) and *other* (custom time —
  a number of seconds — and all time) — that scopes the KPIs, charts
  and recent table to the selected range (default 5 minutes).
- **Backend filter**: a dropdown of the proxy's backends, the `cached`
  scope (the records served from the result cache — they never touch a
  backend), the `coalesced` scope (the coalesced followers — they joined
  an in-flight group and never touch a backend) and the
  `coalesced_groups` scope (every request of the coalesced groups — the
  leaders also count in their backend's scope, so the scopes are views,
  not a partition) and the default *all* (no filtering — every statistic
  includes all of them) — that scopes the KPIs, charts and
  recent table to the selected backend or scope. The page's own URL
  accepts the same `?backend=` values, so a filtered view can be
  deep-linked. Each scope keeps
  its own recent-requests ring, so a selected filter keeps showing that
  scope's rows even when they have rotated out of the all-backends ring.
- **KPIs**: total requests and success rate, cache-hit and KV-restore
  counts, slots in flight, active coalesced groups, request rate and
  completion token rate over the selected time range, KV meta files on
  disk, average duration / TTFT / backend generation rate, and the
  proxy's own resource usage — average CPU ms (with the total), disk
  bytes read/written and peak RAM over the range.
- **Charts** (in the **General** tab, shown by default): two panels of bar charts per `bucket_secs` bucket
  (default 5 s; long ranges are coarsened to at most 360 points
  automatically): *throughput* — requests, completion tokens, cached
  (restored) prompt tokens; and *resources* — the proxy's own CPU ms,
  disk bytes read/written and peak RAM. Each chart (the request-count
  chart has no per-request scalar and carries no percentiles) overlays
  the percentile lines of its metric — per-request p50 (solid) / p95
  (dashed) ticks on every bar, plus the window-wide per-request and
  per-bar p50/p95 as full-width lines — with a two-row legend (per-request
  p50/p95 on row 1, drawn-bars p50/p95 on row 2) whose items toggle those
  lines (hidden lines are dropped from the scale);
  the additive resource charts (CPU ms, disk read, disk write) also draw
  the window total next to the max in the top-left corner. Each panel has
  a **bar / line** display toggle (persisted per browser in `localStorage`),
  which re-renders the same bars as a continuous line.
- **Tables** (in the **Backends**, **Slots**, **Recent requests** and **KV Cache** tabs): per-backend status (URL, model id, slots, busy slots, circuit
  breaker state, the backend's PD `role` badge and its implied prefill /
  decode pool membership, and a **Drain / Resume** action column per row — see
  [4.2.2](#422-runtime-drain-control-restarting-one-backend); a drained
  backend shows a `DRAINED` badge), per-slot occupancy grid, a per-key KV table
  (each distinct restored or saved key with its restore count and the
  cumulative duration in ms of the restore and save API calls made for
  that key, sorted by the highest restore count — lifetime, so not scoped
  by the filter), and the
  recent-requests ring
  (`max_recent` per backend scope, default 100: status, backend / slot,
  model,
  stream, tokens, timing, per-request CPU, disk I/O and RAM, pipeline
  outcome, plus the duration in ms of the request's KV-restore and
  KV-save API calls when one was made, and — when PD served the request —
  its PD serving mode, prefill slot and KV-transfer duration), filtered
  to the selected time range and backend scope.

Every finished request (success, error, rejection, disconnect — the same
records the request log gets) feeds the aggregates; the live
proxy/slot/backend state is snapshotted by the proxy on each stats poll.
The dashboard's own page/stats requests are excluded from both the
aggregates and the request log. All params are optional:

```bash
PLUGINS='[{"name":"dashboard","params":{"path":"/dashboard","refresh_ms":1000}}]' \
  ./target/release/lpcache
# → open http://<proxy-host>:8081/dashboard
```

---

## 5. Point your client at the proxy

Clients keep using the OpenAI chat-completions API — just change the base URL
to the proxy (streaming example):

```bash
curl http://127.0.0.1:8081/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"llama.cpp","stream":true,"messages":[{"role":"user","content":"Hello!"}]}'
```

The same request in other languages (non-streaming):

**Python**

```python
import requests
r = requests.post("http://127.0.0.1:8081/v1/chat/completions",
    json={"model": "llama.cpp", "messages": [{"role": "user", "content": "Hello!"}]},
    timeout=300)
print(r.json()["choices"][0]["message"]["content"])
```

**Node.js** (Node 18+)

```js
const r = await fetch("http://127.0.0.1:8081/v1/chat/completions", {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ model: "llama.cpp", messages: [{ role: "user", content: "Hello!" }] }),
});
console.log((await r.json()).choices[0].message.content);
```

**JavaScript** (browser)

```js
const r = await fetch("http://127.0.0.1:8081/v1/chat/completions", {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ model: "llama.cpp", messages: [{ role: "user", content: "Hello!" }] }),
});
console.log((await r.json()).choices[0].message.content);
```

**Java** (JDK 11+)

```java
var r = java.net.http.HttpClient.newHttpClient().send(
    java.net.http.HttpRequest.newBuilder(
        java.net.URI.create("http://127.0.0.1:8081/v1/chat/completions"))
        .header("content-type", "application/json")
        .POST(java.net.http.HttpRequest.BodyPublishers.ofString(
            "{\"model\":\"llama.cpp\",\"messages\":[{\"role\":\"user\",\"content\":\"Hello!\"}]}"))
        .build(),
    java.net.http.HttpResponse.BodyHandlers.ofString());
System.out.println(r.body());
```

**C#** (.NET 8+)

```csharp
using var http = new HttpClient { BaseAddress = new Uri("http://127.0.0.1:8081") };
var r = await http.PostAsJsonAsync("/v1/chat/completions",
    new { model = "llama.cpp", messages = new[] { new { role = "user", content = "Hello!" } } });
Console.WriteLine(await r.Content.ReadAsStringAsync());
```

**Rust** (`reqwest`)

```rust
// deps: reqwest (json feature), serde_json, tokio
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let body = serde_json::json!({ "model": "llama.cpp",
        "messages": [{ "role": "user", "content": "Hello!" }] });
    let r: serde_json::Value = reqwest::Client::new()
        .post("http://127.0.0.1:8081/v1/chat/completions")
        .json(&body).send().await?.json().await?;
    println!("{}", r["choices"][0]["message"]["content"]);
    Ok(())
}
```

For streaming, the operator endpoints (drain/resume, pin/unpin) and the
dashboard in every language, see
[API Specification §11](api-spec.md#11-client-examples).

IDE example (OpenAI-compatible provider in Cline/Roo/Continue/etc.):

- Base URL: `http://<proxy-host>:8081/v1`
- API key: any non-empty string (ignored)
- Model: `llama.cpp` (or whatever you set `MODEL_ID` to)

---

## 6. Verify caching actually works

Send the **same long prompt twice** (each with > `BIG_THRESHOLD_WORDS` words —
e.g. paste a long document, then the document + one extra question).

Watch the proxy log for:

```
# first request (no cache yet):
before_acquire is_big=true restore_key=
json_done g=(0, 0) key=... saved=true is_big=true dur_ms=...

# second request (shared prefix):
restore_candidate basename=... ratio=1.000
after_acquire g=(0, 0) restored=Some(Restored)
json_done g=(0, 0) key=... saved=true is_big=true dur_ms=...
```

(If the chosen slot is already running the matched KV cache — e.g. it
saved it on an earlier request — the log shows
`restore_skipped g=(...) key=... reason=already_running` instead of a
`restore_before_chat` line: the backend call is skipped and the restore
is counted as successful.)

Check the artifacts on disk:

```bash
# proxy-side descriptors (one per distinct big prompt):
ls /var/kv_meta/*.meta.json | head

# real KV cache files (owned by llama.cpp):
ls -lh /var/kvcache
```

A successful restore logs `restore_before_chat ... ok=true`; the second
request should finish noticeably faster (KV restore takes seconds instead of
minutes of full prefill for large contexts).

---

## 7. Smoke test without a model (mock backend)

The project ships a mock llama.cpp server implementing `/v1/models`,
`/v1/chat/completions` (JSON + SSE) and `/slots/{id}?action=save|restore`:

```bash
# terminal 1 — mock backend on :8100 (optional 3rd arg: KV save dir)
cargo run --example mock_llama -- 8100 mock-model

# terminal 2 — the proxy in front of it
BACKENDS='[{"url":"http://127.0.0.1:8100","n_slots":2}]' \
PORT=8091 META_DIR=/tmp/kv_meta LOG_LEVEL=DEBUG cargo run
```

Then, with a >500-word prompt in the messages, send the prompt twice
(second time with a few extra words appended):

```bash
# first:  expect "json_done ... saved=true"   and a new file in /tmp/kv_meta
# second: expect "restore_candidate ... ratio=1.000"
#         and    "restore_before_chat ... ok=true"
```

This is the same flow the test-suite validates; the identical flows are
covered by `cargo test --workspace` (358 tests) against the in-process mock.

### 7.1 Load test (optional)

The project also ships a concurrent load-test client for any
OpenAI-compatible endpoint (the proxy, a mock backend, or a real
`llama-server`):

```bash
cargo run --release --example load_test -- [base_url] [workers] [duration_secs] [big_words]
# defaults: http://127.0.0.1:8091 100 120 600
```

Each worker sticks to one of three shared long prompts (`worker_id % 3`),
so most requests exercise the restore hot path; every 5th request is a
small prompt (uncached by design). When the run finishes it prints a
status-code breakdown and latency percentiles (client-side, including
proxy queue wait).

---

## 8. Run as a systemd service (optional)

`/etc/systemd/system/lpcache.service`:

```ini
[Unit]
Description=lpcache — KV-cache-aware llama.cpp proxy
After=network.target

[Service]
Type=simple
User=llama
WorkingDirectory=/opt/lpcache
Environment=BACKENDS=[{"url":"http://127.0.0.1:8000","n_slots":4}]
Environment=PORT=8081
Environment=META_DIR=/var/kv_meta
Environment=LOG_LEVEL=INFO
ExecStart=/opt/lpcache/lpcache
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload
systemctl enable --now lpcache
journalctl -u lpcache -f
```

---

## 9. Tuning tips

- **`BIG_THRESHOLD_WORDS`** — raise it (e.g. 2000) if most prompts are short
  but you still want the truly long ones saved; lower it to persist more.
- **`LCP_TH`** — `0.1` is the default. Raise toward `0.8`+ if you see weak
  matches being restored (wastes the restore); lower toward `0.05` if good
  candidates are being skipped.
- **`SKIP_SAVE_SIMILARITY_TH`** — `0.85` is the default: a restored big
  request whose block similarity to the restore candidate meets or
  exceeds the threshold skips its post-request KV save; `0` disables the
  rule (every restored big request saves). Adjust it to tune how
  aggressively near-duplicate extensions skip saving — useful when
  multi-turn extensions add only a few blocks each and the
  `action=save` API calls dominate. Keep it conservative: a skipped save
  also skips the meta write, so the extended key is not cached as a
  future candidate until something else saves it.
- **`n_slots`** — keep it equal to the backend's `-np`. Over-stating it makes
  the proxy pin slots that don't exist; under-stating it wastes slots.
- **Cache size** — the proxy keeps at most `META_MAX` meta files (default
  10) and prunes the oldest after each save; set it lower to bound disk
  use (each KV file can be hundreds of MB). To also prune the KV files,
  set each backend's `slot_save_path` / `SLOT_SAVE_PATH`. Candidate scan
  cost is O(meta files), so a smaller bound is also faster. Corrupt meta
  files are removed at startup; with `STARTUP_CLEANUP_KV=true` the orphan
  KV files of the removed metas are removed as well (otherwise they stay
  on disk).
- **`WORDS_PER_BLOCK`** — changing it orphans existing caches (the restore
  filter skips mismatching `wpb`); only change it before caches are needed.
- **`PLUGINS`** — the general extension point: select and chain
  prefilter plugins (`keyword`, `qwen_guard`, `result_cache`, `chain`) by
  name with per-plugin `params` (see 4.4), and optionally enable the
  `request_log` plugin (4.5) and the `dashboard` plugin (4.6). The
  llama.cpp backend client is always the built-in `llama` plugin,
  instantiated once per backend (each `BACKENDS` entry or the fallback
  backend). Takes precedence over the legacy `PREFILTER_*` variables
  below, which keep working when `PLUGINS` is unset.
- **`PREFILTER_BLOCKLIST`** (legacy) — optional comma-separated keyword
  blocklist;
  matching requests are rejected with `400` before any slot/backend work
  (no KV cost at all). Matching is a plain case-insensitive substring by
  default; set `PREFILTER_CASE_INSENSITIVE=false` for exact-case matches.
  Unset/blank disables the prefilter entirely.
- **`PREFILTER_RESULT_CACHE_DIR` / `PREFILTER_RESULT_CACHE_TTL`** —
  enable the whole-request result cache to answer fresh, non-streaming
  same-key requests from a cached backend result (no slot, no backend
  call). Keep the TTL (`300` s default) short enough that a cached answer
  is still what the live model would return; `0` keeps entries forever
  (best for deterministic, non-temperature sampling). Unset the dir to
  disable it.

## 10. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `503 all slots busy, please retry later` | All slots locked for > 300 s — a client is stuck mid-stream, or `n_slots` exceeds the real `-np`. Check the `llama-server` logs. |
| `503 all slots busy, please retry later` with a `DRAINED` row in the dashboard's Backends tab | You drained the backend(s) (runtime drain control, §4.2.2) and no non-drained backend has an eligible slot. Resume the backend(s) (`POST /_control/backends/<i>/resume` or the **Resume** button) — if it is still starting up, it re-joins as soon as the 1 s probe sees it answer `/v1/models`. |
| `backend_down be=N` / `chat_error` warnings (usually no client-visible errors) | Backend N became unreachable (crash, OOM, restart). The proxy skips it for 5 s (circuit breaker; 10/20/40/60 s on repeated failures), transparently retries the failing request once on another backend, and probes it every second — a recovered backend rejoins within ~1 s (`backend_up be=N`). A 500 is only returned when no other backend could serve the request. Check that backend's log / restart it. |
| `save_slot_500` warnings, restore never happens | llama.cpp started without `--slot-save-path`, or an old build without the slot save/restore API. |
| `restore_before_chat ... ok=false` | The KV `.bin` for that key is missing from `--slot-save-path` (deleted, or a different server/build). The request proceeds without the restore. When the backend *rejects* the restore (HTTP 400) and the KV file is absent from **every** configured slot-save dir, the proxy also removes the stale meta entry (`stale_meta_removed` in the proxy log) so later requests stop retrying the doomed restore; if the file still exists somewhere (or the dir isn't visible from the proxy's host), the meta is kept. |
| No `restore_candidate` on repeated prompts | Prompt below `BIG_THRESHOLD_WORDS` words, `LCP_TH` too high, different model, or different `WORDS_PER_BLOCK` than when the cache was saved. |
| `422` from the proxy | Malformed JSON body. |
| `400` `request blocked by keyword prefilter: "..."` | `PREFILTER_BLOCKLIST` matched the request's message contents; the request never reached the backend. Adjust/remove the keyword, or unset `PREFILTER_BLOCKLIST` to disable the prefilter. |
| Repeated non-streaming prompt returns instantly with no `dispatch`/`json_done` (a `prefilter_serve filter=result_cache` / `result_cache_hit` line instead) | `PREFILTER_RESULT_CACHE_DIR` is set and a fresh (non-expired) cached result for that key exists in the dir; the proxy served it without touching the backend. Expected behaviour — unset `PREFILTER_RESULT_CACHE_DIR` (or lower `PREFILTER_RESULT_CACHE_TTL`) to force fresh backend calls. |
| `502` `provider non-JSON body` | The backend answered 200 but with a JSON body that is not an object (e.g. an array); the response is unusable. |
| 200 response with `{"object":"error", ...}` payload | The backend answered 200 with a non-JSON body; the raw snippet is included. |
| Logs too quiet | `LOG_LEVEL=DEBUG` (or `RUST_LOG=lpcache=debug`). Key lines: `before_acquire`, `after_acquire`, `dispatch`, `restore_candidate`, `restore_before_chat`, `restore_skipped`, `json_done`, `stream_reader_done`. With `COALESCE_REQUESTS` on, also `coalesce_lead`/`coalesce_join`; with a prefilter enabled, `prefilter_accept`/`prefilter_reject`/`prefilter_serve` and (result cache) `result_cache_hit`/`result_cache_expired`. |
| Repeated requests show `restore_skipped ... reason=already_running` and never a `restore_before_chat` | The chosen slot is already running the matched KV cache (it restored or saved it earlier and llama.cpp keeps it), so the proxy skips the redundant backend restore. Expected behaviour — the slot still counts as restored (meta LRU touch and request-log flag included). |


