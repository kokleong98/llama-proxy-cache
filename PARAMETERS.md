# lpcache — Parameters Reference

All tunable parameters for the `lpcache` proxy (CLI flags **or** env
vars — CLI > env > built-in default), plus the matching
**llama-server** flags the proxy depends on.

The proxy also carries this summary as **embedded help**:

```sh
lpcache --help
```

---

## 1. Llama Proxy Cache (`lpcache`)

Every parameter is settable as an **env var** or a **command-line flag**.
Explicit flags take precedence over environment variables, which take
precedence over the built-in defaults. `-h` / `--help` prints the built-in help.

| Env var | CLI flag | Default | Meaning |
|---|---|---|---|
| `BACKENDS` | `--backends <JSON>` | — | JSON array `[{"url": "...", "n_slots": N, "slot_save_path": "...", "kv_cache": true, "model_id": "...", "role": "both"}]` for multiple backends; `slot_save_path`, `kv_cache`, `model_id` and `role` are optional per backend. `kv_cache` (default `true`) gates KV save/restore for that backend — set `false` for a backend without slot save/restore support (e.g. llama-server < 1.05.40): the proxy never sends `restore_cache_slot` to it, and no KV save / meta file is written for a request it serves. `model_id` enables **model-aware routing** and is all-or-nothing (set on every backend or on none — a mixed set is a startup error naming the offending entries): the request's `model` must match a configured id case-insensitively or the request is a `404` (`model not found`, listing the available ids), requests only run on matching backends, `GET /v1/models` advertises the configured ids, and KV cache files are named `{lowercase(model_id)}_{key}` — the model prefix is filesystem-sanitized (every character outside `[a-z0-9._-]` becomes `_`, dot runs collapse to one), so a backend reporting a full model path still yields a filename llama-server accepts. A parse failure logs a warning and yields **no** backends. Per-backend `role` (`prefill` / `decode` / `both`, default `both`) tags the backend for the PD pools (see `PD_DISAGGREGATION` below): a `prefill` backend only ever runs the prefill task, a `decode` backend only the decode task, and a `kv_cache: false` backend joins **neither** pool (fused/fallback only) — a `decode` role with `kv_cache: false` is a startup error. |
| `LLAMA_URL` | `--llama-url <URL>` | `http://127.0.0.1:8000` | Fallback single backend when `BACKENDS` is unset |
| `N_SLOTS` | `--n-slots <N>` | `1` | Slot count for the fallback backend |
| `WORDS_PER_BLOCK` | `--words-per-block <N>` | `100` | Words per SHA256 hash block used for prefix hashing |
| `BIG_THRESHOLD_WORDS` | `--big-threshold-words <N>` | `500` | Word count above which a request is "big": runs with `cache_prompt=true`, KV cache saved to backend afterwards, meta file written |
| `LCP_TH` | `--lcp-th <F>` | `0.1` | Min. shared-block ratio (0..1) for a restore candidate to be restored before dispatch |
| `SKIP_SAVE_ON_SELF_RESTORE` | `--skip-save-on-self-restore <BOOL>` | `true` | Skip the post-request KV save + meta write when a big request successfully restored **its own** key (self-restore) — the saved file already holds that key's state. A warm self-restore (the picked slot already runs the key, so the restore is a zero-wire-call skip) stays skipped while the key's meta file is still on disk and *heals* a missing meta by saving when the meta has gone (e.g. after LRU pruning or manual cleanup). A closest-prefix restore from a *different* key still saves — even at ratio 1.0, because the file holds the other key's state. Set `false` to always save after a successful self-restore |
| `SKIP_SAVE_SIMILARITY_TH` | `--skip-save-similarity-th <F>` | `0.85` | Skip the post-request KV save + meta write of a big request that successfully restored from a **candidate** key when the candidate's shared block prefix covers at least this fraction (0..1) of the request's **own** blocks — the block similarity, `lcp / len(request blocks)`. Near `1.0` for a small multi-turn extension (the request only adds a few blocks beyond the candidate), so its KV adds little beyond the candidate's and the `action=save` API call is saved. The skip fires only after a *successful* restore (rejected/failed restores always save — the save heals the chain — and a candidate-less request is the chain's first key and must save); the comparison is inclusive (`sim >= th`, equality skips); `0` disables the rule — always save; the default `0.85` skips near-duplicate extensions. A self-restore (similarity `1.0`) is also covered by this rule for any `0 < th < 1`; the two rules are independent |
| `META_DIR` | `--meta-dir <PATH>` | `kv_meta` | Meta file directory, joined to the **current working directory**; meta files are named `{lowercase(model_id)}_{key}.meta.json` (the model prefix is sanitized exactly like the KV basename's; legacy bare `{key}.meta.json` files are still read and migrated to the prefixed name on the key's next save) |
| `META_MAX` | `--meta-max <N>` | `10` | LRU bound on meta files kept after each save; oldest pruned along with same-named KV files in the slot-save dirs; `0` = unlimited |
| `STARTUP_CLEANUP_KV` | `--startup-cleanup-kv <BOOL>` | `false` | At startup, corrupt `.meta.json` files in `META_DIR` are always removed; when `true`, the orphan KV files of the removed metas are removed from the slot-save dirs as well (the model id is unrecoverable from a corrupt meta, so KV names are matched by key suffix) |
| `SLOT_SAVE_PATH` | `--slot-save-path <PATH>` | — | Backend `--slot-save-path` dir (single-backend fallback only; with `BACKENDS` use per-backend `slot_save_path`). Pruned meta files' KV files are removed from here. Missing/unwritable dir → pruning skipped, proxy still runs |
| `REQUEST_TIMEOUT` | `--request-timeout <SECS>` | `600` | Per-request timeout to the backend, seconds |
| `MODEL_ID` | `--model-id <ID>` | `llama.cpp` | Model id advertised by `GET /v1/models` |
| `PORT` | `--port <PORT>` | `8081` | Proxy listen port |
| `LLAMA_API_KEY` | `--api-key <KEY>` | — | Sent to the backend as `Authorization: Bearer <KEY>` (llama-server `--api-key`). Blank/whitespace-only = no header |
| `LOG_LEVEL` | `--log-level <LEVEL>` | `INFO` | `TRACE`..`ERROR`; **`RUST_LOG` env var overrides it when set** |
| `STREAM_QUEUE_SIZE` | `--stream-queue-size <N>` | `16` | Capacity of the per-request bounded channel that buffers streamed SSE bytes between the background reader and the HTTP response. Must be `>= 1` (`0`/invalid fall back to the default with a warning). Smaller values backpressure a slow client faster; the default is 16 |
| `COALESCE_REQUESTS` | `--coalesce-requests <BOOL>` | `false` | Group concurrent requests with the same KV cache key into one backend call (followers receive the leader's result, regardless of generation parameters) |
| `SLOT_ROUTING_POLICY` | `--slot-routing-policy <POL>` | `key_affinity` | Slot pick policy. `key_affinity` (default): for a request that carries a KV restore key, an **idle** slot already running that key is preferred before the free/LRU tiers, so the restore becomes a zero-wire-call skip instead of a redundant backend call. `lru`: free (never-used) slots first in insertion order, then the least recently used slot — a slot becomes "used" when any request completes on it (success or failure; small requests never save, so the completion itself stamps it), which is what moves traffic on to the next free slot — the restore key never influences the pick (a picked slot already running the key is detected after the pick and the restore is skipped). Case-insensitive (`key-affinity` accepted as an alias); unknown values log a warning and fall back to `key_affinity` |
| `PD_DISAGGREGATION` | `--pd-disaggregation <BOOL>` | `false` | Split **big** requests into two independently-routed tasks: a **prefill** task (a `chat` call bounded to `PD_PREFILL_MAX_TOKENS` that computes the prompt KV, then `action=save`) and a **decode** task (`action=restore` of that KV, then the generating `chat`), each routed over the per-backend `role` pools so the phases can land on different backends. The handoff reuses the existing save/restore contract (a shared `slot_save_path` dir). `false` = the fused single-slot pipeline (the default behaviour). Any prefill failure or empty pool degrades to the fused path — never an error |
| `PD_DECODE_MODE` | `--pd-decode-mode <MODE>` | `sticky` | Where the decode task runs relative to the prefill: `sticky` (reuse the prefill slot in place when it is `role=both`/KV-capable — no KV transfer — else hand off to a decode slot), `disagg` (always save → release → restore on a separate decode slot) or `fused` (no split — same as `PD_DISAGGREGATION=false`). Case-insensitive; unknown values fall back to `sticky` |
| `PD_PREFILL_MAX_TOKENS` | `--pd-prefill-max-tokens <N>` | `0` | The prefill task's `max_tokens` bound — llama-server clamps a below-1 bound to one predicted token, so the default `0` computes the prompt KV and discards a single token |
| `PLUGINS` | `--plugins <JSON>` | — | JSON **array** of plugin specs `[{"name": "...", "params": {...}}]` loaded from the `lpcache-plugins` registry at runtime — built-ins: `keyword`, `qwen_guard`, `result_cache`, `chain`, `llama`, `request_log`, `payload_log`, `dashboard`, `accounting`. Full per-plugin parameter reference: see the **Plugins** subsection below. |
| `REQUEST_LOG` | `--request-log <BOOL>` | `false` | When true, one [W3C-XLF](https://www.w3.org/TR/xlf-10/) record per **finished** request (successes, errors and client disconnects — the record is written when the response body completes or is dropped) is appended to `REQUEST_LOG_PATH` — the built-in `request_log` plugin |
| `REQUEST_LOG_PATH` | `--request-log-path <PATH>` | `lpcache-request.log` | Request-log file location; relative paths resolve against the **current working directory**; the parent dir is created at startup |
| `REQUEST_LOG_MAX_BYTES` | `--request-log-max-bytes <N>` | `10485760` (10 MiB) | Rotation threshold in bytes: the current file is renamed to `<path>.1` and older generations shift upward (`<path>.2`, …); the fresh current file starts with a new XLF header. `0` = no rotation |
| `REQUEST_LOG_KEEP` | `--request-log-keep <N>` | `5` | Rotated generations retained (the oldest is dropped); `0` = keep them all |
| `REQUEST_LOG_FIELDS` | `--request-log-fields <LIST>` | all 41 fields | Comma-separated **ordered** subset of the known XLF field names — W3C fields `datetime`, `cs-method`, `cs-uri`, `c-ip`, `cs(User-Agent)`, `cs-bytes`, `cs-time`, `sc-status`, `sc-bytes` plus the lpcache pipeline fields `lpcache-model`, `lpcache-stream`, `lpcache-key`, `lpcache-key-full` (the full 64-hex sha256 — `lpcache-key` the short form), `lpcache-n-words`, `lpcache-is-big`, `lpcache-backend`, `lpcache-slot`, `lpcache-restored`, `lpcache-restore-call`, `lpcache-restore-candidate` (the key the LCP scan picked as the best restore candidate — equals `lpcache-key` on an exact-key repeat, differs on a closest-prefix match), `lpcache-lcp-ratio` (that candidate's LCP ratio, 0..=1, 3 decimals), `lpcache-save-sim` (that candidate's block similarity to the request's own blocks), `lpcache-cache-hit`, `lpcache-coalesced`, `lpcache-reason`, the PD fields `lpcache-prefill-slot` (the slot the prefill task ran on), `lpcache-pd-mode` (`pd` / `sticky` / `fallback`, `-` on the plain fused path) and `lpcache-kv-transfer-ms` (the prefill's KV-save duration — the handoff cost), and the lpcache performance fields `lpcache-prompt-tokens`, `lpcache-completion-tokens`, `lpcache-cached-tokens` (backend `usage` — the last one is the prompt tokens served from the backend's KV cache), `lpcache-prefill-ms`, `lpcache-gen-ms`, `lpcache-prefill-tps`, `lpcache-gen-tps` (backend `timings`) and `lpcache-ttft-ms` (proxy-side time to first token, streaming only), and the lpcache resource fields `lpcache-cpu-ms`, `lpcache-disk-read-bytes`, `lpcache-disk-write-bytes`, `lpcache-ram-bytes`, `lpcache-peak-ram-bytes` (the proxy process's own CPU time and disk I/O during the request, plus its resident memory — `VmRSS`/working set — and peak resident memory — `VmHWM`/peak working set, high-water mark since process start — when the request completed; the CPU/disk values are process-wide counter deltas, so approximate under concurrency, while the memory values are point-in-time gauges; `-` where the platform cannot sample them). Missing values render as `-`; values containing whitespace/quotes are quoted+escaped per XLF. `lpcache-reason` is `-` on success, otherwise the pipeline outcome (`prefilter_reject`, `slot_timeout`, `backend_unreachable`, `backend_error`, `provider_http_<status>`, `provider_non_object`, `coalesce_leader_failed`, `save_failed`). Log I/O failures are swallowed — logging never breaks serving. Caveats: `c-ip` needs a real socket connection (Axum `ConnectInfo`); `cs-bytes` is taken from `Content-Length` (chunked requests without one log `-`) |
| `REQUEST_PAYLOAD_DIR` | `--request-payload-dir <PATH>` | — | When set, each chat request's **raw payload** (plus its HTTP headers in a paired `.headers` file) is written to unique files in this directory as it arrives — before JSON parsing, prefiltering or backend dispatch, so malformed and rejected requests are captured too: `{dir}/{seq:06}-{timestamp}-{key16}.json` (non-UTF-8 payloads use `.bin`) and `{same base name}.headers` (one `name: value` line per request header, names lowercased, in wire order), where `seq` is a per-process counter, `timestamp` the UTC receive time and `key16` the first 16 hex chars of the request's KV cache key (`nokey` when the payload could not be parsed). Relative paths resolve against the **current working directory**; the directory is created at startup; files are never rotated or deleted by the proxy (payloads and headers may contain sensitive data — prune the directory yourself). A `payload_log` spec in `PLUGINS` takes precedence — the built-in `payload_log` plugin |
| `ACCOUNTING_DIR` | `--accounting-dir <PATH>` | — | When set, every **finished** request (successes, errors and client disconnects) is appended as one compact JSONL usage record to the daily spool file `{dir}/accounting-YYYY-MM-DD.jsonl` (the day comes from the record's UTC completion timestamp; records without one land in `accounting-unknown.jsonl`): `v` (format version), `ts`, `method`, `uri`, `client_ip`, `status`, `model`, `stream`, `key`/`key_full`, `n_words`, `is_big`, `backend`, `slot`, `restored`, `restore_call`, `restore_ms`, `save_ms`, `restore_candidate`, `lcp_ratio`, `save_sim`, `cache_hit`, `coalesced`, `reason`, `prefill_slot`, `pd_mode`, `kv_transfer_ms`, `request_bytes`, `response_bytes`, `duration_ms`, `ttft_ms`, `gen_tps`, `prompt_tokens`, `completion_tokens`, `cached_tokens`, `cpu_ms`, `disk_read_bytes`, `disk_write_bytes`, `ram_bytes`, `peak_ram_bytes` — missing values omitted. The hand-off is a bounded non-blocking queue (`ACCOUNTING_QUEUE_SIZE`) drained by a dedicated writer thread — request completion never waits on accounting disk I/O; a full queue drops the record (counted and warned). Relative paths resolve against the **current working directory**; the directory is created at startup. The spool is consumed **out of process** by the separate `lpcache-accountant` binary (`ingest`/`tail`/`report` modes) — the proxy never aggregates it. A `accounting` spec in `PLUGINS` takes precedence — the built-in `accounting` plugin |
| `ACCOUNTING_QUEUE_SIZE` | `--accounting-queue-size <N>` | `4096` | Bounded hand-off queue capacity of the accounting spool. Must be `>= 1` (`0`/invalid fall back to the default with a warning); records beyond the capacity are dropped and counted — accounting never blocks or breaks request serving |
| `LPCACHE_IDENTITY_FILE` | `--identity-file <PATH>` | — | When set, the proxy authenticates callers against a JSON file of **pre-hashed** API keys (`{"identities": [{"id": "...", "key_sha256": "<64 hex lowercase>", "tags": [...]}]}`): every request except the `/_control/` operator routes and the dashboard's own routes must carry `Authorization: Bearer <key>` (401 `missing_api_key` / `invalid_api_key` otherwise); the lookup is one sha256 + one hashmap probe (never blocks), raw keys are never stored, and the tenant (id + tags) is attached for attribution (it flows into the request log / dashboard / accounting records). Tenants are managed at runtime via `/_control/identity/list\|reload\|add\|remove` (revocation without a restart); a malformed identity file at startup is a startup error, a corrupt file on reload keeps the running snapshot. Full endpoint reference: [API Specification §6](docs/api-spec.md#6-caller-identity-optional). Unset/blank = identity checking disabled (the default) |
| `LPCACHE_IDENTITY_IMPORT_FILE` | `--identity-import-file <PATH>` | — | A startup bootstrap: a JSON file of identities with **raw** (`"key"`) or pre-hashed (`"key_sha256"`) keys (`{"identities": [...]}`; exactly one key form per entry — raw keys are hashed on load and never stored), merged into the `LPCACHE_IDENTITY_FILE` store and persisted. Unset/blank = no import |
| `PREFILTER_BLOCKLIST` | `--prefilter-blocklist <LIST>` | — | **Legacy** (synthesized into a `keyword` plugin when `PLUGINS` is unset). Comma-separated keywords (surrounding whitespace ignored, empty entries dropped). When set, requests whose message contents (string content or text content parts) contain any keyword are **rejected with `400` before any slot/backend work** — no slot is acquired, no KV cache is restored/saved, no meta file is written, and the request never joins a coalescing group. Unset/blank = no prefilter |
| `PREFILTER_CASE_INSENSITIVE` | `--prefilter-case-insensitive <BOOL>` | `true` | **Legacy**: prefilter keyword matching is case-insensitive |
| `PREFILTER_RESULT_CACHE_DIR` | `--prefilter-result-cache-dir <PATH>` | — | **Legacy** (synthesized into a `result_cache` plugin when `PLUGINS` is unset). The **cache-result path** (dir holding one `{lowercase(model_id)}_{key}.json` per request KV cache key — the model prefix is filesystem-sanitized like the KV basename's, so a backend reporting a full model path still yields a valid entry name). When set, the result-cache prefilter answers fresh (non-expired) same-key requests with a previously cached backend result **before any slot/backend work** — no slot, no restore/save, no meta file, no coalescing group; fresh non-streaming 200 JSON results are stored under the key after the backend call; streaming requests are never served from the cache. Unset/blank = disabled |
| `PREFILTER_RESULT_CACHE_TTL` | `--prefilter-result-cache-ttl <SECS>` | `300` | **Legacy**: per-entry result-cache expiry in seconds; expired entries are removed lazily on read; `0` = entries never expire |
| `SAVE_RETRIES` | `--save-retries <N>` | `3` | Retries after a **failed KV cache save** (backend `500` or network/other error) before giving up; a `save_retry` warning is logged per attempt. `0` = no retry. The final outcome is unchanged: backend `500` after all attempts → save reported as failed; `Err` after all attempts → request `500` |
| `SAVE_RETRY_DELAY_MS` | `--save-retry-delay-ms <MS>` | `1000` | Delay in milliseconds between KV cache save retry attempts |
| — | `-V`, `--version` | — | Print the proxy version (from `Cargo.toml`) and exit; the version is also logged in the `app_start` line at startup |
| — | `-h`, `--help` | — | Show help and exit |

Parsing rules:

- Both `--flag value` and `--flag=value` forms are accepted (the `=` form
  splits on the first `=` only, so values containing `=` survive).
- Unknown flags and flags with a missing value are **errors**.
- Invalid numeric/boolean values log a warning and fall back to the default.
- Booleans accept `1/true/yes/on` and `0/false/no/off` (case-insensitive).

Example:

```sh
lpcache --port 8090 --llama-url http://127.0.0.1:8081 --n-slots 4 \
           --api-key 777 --meta-max 500 --lcp-th 0.5
```

### 1.1 Plugins (`PLUGINS` / `--plugins`)

`PLUGINS` loads one or more plugins from the `lpcache-plugins` registry by
name, at runtime. Each entry is a **plugin spec**:

```json
{ "name": "<plugin name>", "params": { ... } }
```

and the whole value is a JSON **array** of such specs. Which plugins run is
decided entirely by configuration, not by compile-time wiring — so a custom
plugin crate can register new names and become loadable from configuration
like any built-in.

Rules:

- **Prefilter** specs (`keyword`, `qwen_guard`, `result_cache`, `chain`) are
  **chained in list order**; the first non-`Accept` decision (a `Reject` or a
  `Serve`) wins. An empty array (`[]`) is valid and disables the prefilter.
- **`PLUGINS` vs. legacy `PREFILTER_*`:** **`PLUGINS` takes precedence** over
  the legacy `PREFILTER_*` variables below — when `PLUGINS` is **set**, the
  prefilter specs are used as-is and the `PREFILTER_*` settings are ignored;
  when **unset**, they are synthesized into specs — a non-empty
  `PREFILTER_BLOCKLIST` → a `keyword` spec, `PREFILTER_RESULT_CACHE_DIR` → a
  `result_cache` spec.
- **Request logging:** a `request_log` **spec** in `PLUGINS` takes precedence
  over the `REQUEST_LOG*` variables (its params are used as-is, the
  `REQUEST_LOG*` settings are ignored); but when `PLUGINS` has **no**
  `request_log` spec — whether set or unset — `REQUEST_LOG=true` still
  synthesizes a `request_log` spec from the `REQUEST_LOG_*` values and appends
  it.
- **Payload logging:** a `payload_log` **spec** in `PLUGINS` takes precedence
  over `REQUEST_PAYLOAD_DIR` the same way; when `PLUGINS` has **no**
  `payload_log` spec and `REQUEST_PAYLOAD_DIR` is set, a `payload_log` spec is
  synthesized from it and appended.
- **Usage accounting:** an `accounting` **spec** in `PLUGINS` takes precedence
  over `ACCOUNTING_DIR` the same way; when `PLUGINS` has **no**
  `accounting` spec and `ACCOUNTING_DIR` is set, an `accounting` spec is
  synthesized from it and appended.
- The **`llama` backend client is not selected here**: one built-in `llama`
  plugin client is created per backend from `BACKENDS` / `LLAMA_URL`,
  `LLAMA_API_KEY` and `REQUEST_TIMEOUT`. It is listed below for reference and
  for embedded use, where a `llama` spec can be loaded explicitly.
- At most **one** `request_log`, one `payload_log`, one `dashboard` and one
  `accounting` plugin may be configured.
- Invalid specs are **startup errors** — the proxy prints the offending entry
  and exits with code 2 before binding its port; per-plugin validation rules
  and the exact error-message formats are documented in
  [PLUGINS.md §2.5](PLUGINS.md#25-parameter-validation-and-startup-errors).

#### `keyword` — keyword blocklist prefilter

Rejects a request when the combined message text (string content and text
content parts) contains any blocked keyword (plain substring match).
Rejections are `400` naming the first matching keyword; an empty keyword list
yields no plugin.

| Param | Default | Meaning |
|---|---|---|
| `keywords` (required) | — | Array of keyword strings, or a comma-separated string (`"a, b"`); surrounding whitespace is trimmed and empty entries dropped |
| `case_insensitive` | `true` | `true` matches keywords and text lowercased; `false` is exact case |

#### `qwen_guard` — Qwen3Guard-Gen content-safety prefilter

Runs a **Qwen3Guard-Gen** moderation model (hosted on a separate llama-server
or any OpenAI-compatible endpoint) over the request's combined message text in
prompt-moderation mode and applies the configured allow/reject policy. A
non-2xx guard response (e.g. llama-server's `503` while the model is still
loading) is a *failed check* (follows `on_error`), never an *unparseable* one.
Rejections are `400` before any slot/backend work.

| Param | Default | Meaning |
|---|---|---|
| `url` (required) | — | Base URL of the server hosting the guard model; the plugin POSTs to `{url}/v1/chat/completions` (single `user` message, `max_tokens: 64`, `temperature: 0`) |
| `api_key` | — | Sent as `Authorization: Bearer <key>` |
| `model` | — | Model id in the chat-completions request; when omitted the `model` field is left out and the guard server's default model is used |
| `timeout_secs` | `30` | Per-check timeout |
| `max_input_chars` | `0` | Cap, in **characters** (not bytes), on the flattened text sent to the guard; `0` = no truncation (guard models have small contexts) |
| `reject_levels` | `["Unsafe"]` | Severity levels that reject outright — a JSON array or a comma-separated string of `Safe`/`Controversial`/`Unsafe` (case-insensitive) |
| `reject_categories` | `[]` | Categories that reject when present in the verdict (independent of the level) — a JSON array or a comma-separated string; any of the nine Qwen3Guard categories below (case-insensitive; `PII` also matches "Personally Identifiable Information") |
| `on_error` | `"accept"` | `"accept"` or `"reject"` (aliases `"allow"`/`"block"`) — what to do when the guard call fails (transport/HTTP/timeout) |
| `on_unparseable` | `"accept"` | `"accept"` or `"reject"` (aliases `"allow"`/`"block"`) — what to do when the guard responds but its output cannot be parsed |
| `cache_max` | `0` | Bounded LRU of verdicts (accepts and rejects) keyed by the request's KV cache key; `0` = off (repeated same-key prompts skip the guard call) |

The nine Qwen3Guard categories: `Violent`, `Non-violent Illegal Acts`,
`Sexual Content or Sexual Acts`, `PII`, `Suicide & Self-Harm`, `Unethical
Acts`, `Politically Sensitive Topics`, `Copyright Violation`, `Jailbreak`
(input only).

#### `result_cache` — file-based result cache + cached-result prefilter

Stores completed non-streaming backend results on disk (one `{lowercase(model_id)}_{key}.json` per
request KV cache key — the KV cache file naming convention, the model prefix filesystem-sanitized
like the KV basename's; legacy bare `{key}.json` entries are
still read and migrated on first access) and answers fresh (non-expired) same-key requests with a
previously cached result **before any slot/backend work** — no slot, no
restore/save, no meta file, no coalescing group. The proxy stores fresh
non-streaming 200 JSON results under the key after the backend call; streaming
requests are never served from the cache unless `cache_streaming` is enabled.

| Param | Default | Meaning |
|---|---|---|
| `dir` (required) | — | Cache-result path (dir holding the `{lowercase(model_id)}_{key}.json` entries — sanitized model prefix); created on first write |
| `ttl_secs` | `300` | Per-entry expiry in seconds; `0` = entries never expire |
| `cleanup` | — | `"remove_after_serve"` attaches the built-in one-shot cleanup (the entry file is deleted after it is served); omitted/`null` = no cleanup; any other value is a startup error |
| `cache_streaming` | `false` | When true, completed streaming results are aggregated into a non-streaming completion and cached, and cached entries are served to streaming clients as SSE |
| `cache_control` | `false` | When true, requests whose `Cache-Control` header carries the `no-cache` directive (case-insensitive, e.g. `no-cache` or `no-cache, no-store`) are forwarded to the backend instead of being answered from the cache |

#### `chain` — run nested prefilters in order

Runs several prefilter plugins in order; the first non-`Accept` decision wins.
The proxy synthesizes a chain automatically when several prefilter specs are
configured, but a `chain` spec also lets you nest arbitrary (custom) plugins
explicitly.

| Param | Default | Meaning |
|---|---|---|
| `filters` (required) | — | Array of nested plugin specs `[{"name": "...", "params": {...}}, ...]`, resolved against the same registry (in evaluation order) |

Example:

```json
{ "name": "chain",
  "params": { "filters": [
    { "name": "keyword", "params": { "keywords": ["a"] } },
    { "name": "result_cache", "params": { "dir": "/var/rc" } }
  ] } }
```

#### `llama` — llama.cpp backend client

The reqwest-based HTTP client for one llama.cpp backend (chat stream/JSON,
slot save/restore, model id). **Not selected via `PLUGINS`** — the proxy
creates one per backend automatically; a `llama` spec is only used in embedded
setups that load a backend explicitly.

| Param | Default | Meaning |
|---|---|---|
| `url` (required) | — | The backend base URL |
| `api_key` | — | Sent as `Authorization: Bearer <key>` (llama-server's `--api-key`) |
| `timeout_secs` | `600` | Per-request timeout |

#### `request_log` — W3C-XLF request logger

One [W3C Extended Log Format (XLF)](https://www.w3.org/TR/xlf-10/) record per
finished request (success, error, rejection or disconnect) to a size-rotated
log file. A `request_log` spec in `PLUGINS` takes precedence over the
`REQUEST_LOG*` variables — when one is present, the `REQUEST_LOG*` settings are
ignored. See the `REQUEST_LOG*` rows above for the full field list.

| Param | Default | Meaning |
|---|---|---|
| `path` | `lpcache-request.log` | Log file location; relative paths resolve against the **current working directory**; the parent dir is created |
| `max_bytes` | `10485760` (10 MiB) | Rotation threshold in bytes; `0` = no rotation |
| `keep` | `5` | Rotated generations retained (the oldest is dropped); `0` = keep them all |
| `fields` | all 41 fields | Ordered list of field names to emit — any subset of the known XLF fields (see `REQUEST_LOG_FIELDS`); omitted = all 41. An empty list, an unknown name, or a duplicate is a startup error |

#### `payload_log` — raw request-payload logger

One **payload file plus a paired headers file per chat-request payload**,
written as the payload arrives — before JSON parsing, prefiltering or backend
dispatch, so malformed and rejected requests are captured too. File names:
`{dir}/{seq:06}-{timestamp}-{key16}.json` (`.bin` for non-UTF-8 payloads) and
`{same base name}.headers` (one `name: value` line per request header, names
lowercased, in wire order), where `seq` is a per-process 1-based counter,
`timestamp` the UTC receive time (`%Y-%m-%dT%H-%M-%S.%fZ`, colons replaced by
dashes) and `key16` the first 16 hex chars of the request's KV cache key
(`nokey` when the payload could not be parsed into a chat request). A
`payload_log` spec in `PLUGINS` takes precedence over `REQUEST_PAYLOAD_DIR`.
Payloads and headers may contain sensitive data (`Authorization` values
included) — treat the directory like a log file and prune it; the proxy never
rotates or deletes the files. At most one `payload_log` plugin.

| Param | Default | Meaning |
|---|---|---|
| `dir` (required) | — | The directory the payload files are written to; relative paths resolve against the **current working directory**; the directory is created at startup. Missing or blank = startup error |

#### `dashboard` — real-time statistics web dashboard

Serves a self-contained HTML page (inline CSS + JS, no external assets) plus a
JSON stats endpoint, fed by one record per finished request (the same records
the request logger receives). The resource charts (CPU ms, disk read/write,
RAM) and the token charts (completion tokens, cached prompt tokens) overlay a
solid p50 and dashed p95 tick per bar — the per-request
percentiles of each metric, tracked per bucket per scope (all backends, each
backend index, cached, coalesced, coalesced groups — so the ticks and lines
stay correct for every `backend` filter; the series points carry
`cpu_ms_p50`/`cpu_ms_p95`, `disk_read_p50`/`disk_read_p95`,
`disk_write_p50`/`disk_write_p95`, `ram_p50`/`ram_p95`,
`completion_tokens_p50`/`completion_tokens_p95`,
`cached_tokens_p50`/`cached_tokens_p95`, null per metric
without data — a request that restored nothing counts as 0 cached tokens, so
a p50 of 0 means at least half the requests had no cache) — plus two
full-width line pairs per chart for the whole
window/range of the selected scope: the per-request p50/p95
(`series.pct_overall`, the merge of the
scope's buckets' histograms; absent for a backend index with no traffic in
the window) and the p50/p95 of the drawn per-bucket aggregate
values — the bars themselves, so that pair reads against the bar heights
(`series.pct_overall_agg`, always present; a zero-valued bar still counts
as a sample) — presented as a two-row legend (the per-request p50/p95 pair on row 1, the drawn-bars p50/p95 pair on row 2), each legend item clickable to toggle its lines (hidden items are faded and dropped from the scale). The request-count chart has no per-request scalar, so it carries
no percentiles. The additive resource charts (CPU ms, disk read, disk
write) draw the window total — the sum of the drawn per-bucket values —
next to the max in each chart's top-left corner (the peak-RAM gauge is
not additive and keeps the max alone). A bar/line toggle in the filter bar
re-renders every chart in the chosen style. Beyond the General tab (KPI
cards + the throughput/resource chart panels) the page has four more tabs:
**Backends** (per-backend state, cooldown, failure streak, busy/total
slots, the backend's `model_id` when model-aware routing is on, the
backend's PD `role` and the PD pool membership it implies — a
`kv_cache: false` backend is excluded from both pools, fused/fallback
path only — and the per-row **Drain**/**Resume** buttons that call the
proxy's `/_control` endpoints — see §4), **Slots** (the slot-occupancy
grid), **Recent
requests** (one row per finished request; the *restore* column shows the
best restore candidate's LCP ratio and the candidate key when it differs
from the request's own key, and *restore ms* / *save ms* are the
`restore_cache_slot` / save API call durations when a wire call happened)
and **KV Cache** (per-key restore counts with warm/cold split and
restore/save API totals, plus the backend/slot where each key was last
restored). The page's own URL takes a `?backend=` param with the same
values to deep-link the backend filter (e.g. `/dashboard?backend=0`).
The dashboard's own routes are excluded from the
aggregates and the request log. At most one `dashboard` plugin. Unlike the
other plugins it **rejects unknown params** — a typo'd param name is a startup
error.

| Param | Default | Meaning |
|---|---|---|
| `path` | `/dashboard` | Page URL path (must start with `/`); the stats API is mounted at `{path}/api/stats` |
| `refresh_ms` | `2000` | The page's polling interval (100..=3600000 ms; out-of-range = startup error) |
| `window_secs` | `300` | Trailing window for a stats poll without `?since` (10..=86400 s) |
| `bucket_secs` | `5` | Time-series bucket size (1..=3600 s) |
| `max_recent` | `100` | Recent-requests ring buffer size per backend scope (0..=10000; `0` = no recent list) |

Example:

```sh
lpcache --plugins '[
  {"name": "keyword",      "params": {"keywords": ["forbidden"]}},
  {"name": "result_cache", "params": {"dir": "./result_cache", "ttl_secs": 600}},
  {"name": "request_log",  "params": {"path": "./lpcache.log", "max_bytes": 5242880}},
  {"name": "payload_log",  "params": {"dir": "./payloads"}},
  {"name": "dashboard",    "params": {"path": "/dashboard"}}
]'
```

---

#### `accounting` — usage accounting spool

Appends one compact JSONL record per **finished** request (successes,
errors and client disconnects — the same records the request logger
receives) to the day's spool file `{dir}/accounting-YYYY-MM-DD.jsonl`
(the day comes from the record's UTC completion timestamp; records
without one land in `accounting-unknown.jsonl`): `v` (format version),
`ts`, `method`, `uri`, `client_ip`, `status`, `model`, `stream`,
`key`/`key_full`, `n_words`, `is_big`, `backend`, `slot`, `restored`,
`restore_call`, `restore_ms`, `save_ms`, `restore_candidate`,
`lcp_ratio`, `save_sim`, `cache_hit`, `coalesced`, `reason`,
`prefill_slot`, `pd_mode`, `kv_transfer_ms`, `request_bytes`,
`response_bytes`, `duration_ms`, `ttft_ms`, `gen_tps`, `prompt_tokens`,
`completion_tokens`, `cached_tokens`, `cpu_ms`, `disk_read_bytes`,
`disk_write_bytes`, `ram_bytes`, `peak_ram_bytes` — missing values
omitted. The record carries the full per-request field set the
dashboard's recent-requests view shows (plus the HTTP identity fields,
the word count, the full cache key and the record version). The hand-off
is a bounded non-blocking queue drained by a dedicated writer thread
(request completion never waits on accounting disk I/O; a full queue
drops the record, counted and warned); the spool is consumed **out of
process** by the separate `lpcache-accountant` binary (`ingest`/`tail`/
`report` modes). Relative paths resolve against the **current working
directory**; the directory is created at startup. At most one
`accounting` plugin.

| Param | Default | Meaning |
|---|---|---|
| `dir` | `accounting` | The spool directory (created at startup; relative paths resolve against the **current working directory**). Blank = startup error |
| `queue_size` | `4096` | Bounded hand-off queue capacity (>= 1; `0` = startup error — the `ACCOUNTING_QUEUE_SIZE` env/CLI value falls back to the default with a warning) |

## 2. Matching llama-server flags

The proxy only works correctly when the backend is started with the
corresponding flags:

| llama-server flag | Must match proxy | Why |
|---|---|---|
| `--slot-save-path <dir>` | `SLOT_SAVE_PATH` (or per-backend `slot_save_path` in `BACKENDS`) | The proxy restores/saves slot KV files and prunes old ones from this dir |
| `-np` / `--parallel N` | `N_SLOTS` (or per-backend `n_slots` in `BACKENDS`) | Number of slots the proxy will pin to |
| `--api-key <key>` | `LLAMA_API_KEY` | Backend rejects unauthenticated requests otherwise |
| `--port` / `--host` | `LLAMA_URL` | Where the proxy sends chats/saves/restores |
| (slot save/restore support) | per-backend `kv_cache` in `BACKENDS` (default `true`) | Set `false` for a backend that cannot save/restore slot KV files — the proxy then skips the restore lookup targeting it and the post-completion KV save + meta write for requests it serves |
| `-m` / the loaded model | per-backend `model_id` in `BACKENDS` (default: unset) | With `model_id` set on **every** backend (all-or-nothing), requests are routed by `model`: unknown models get a `404`, matching requests only run on the matching backend, and KV files are stored as `{lowercase(model_id)}_{key}` (the model prefix is filesystem-sanitized — every character outside `[a-z0-9._-]` becomes `_` — so a path-style model id still yields a valid filename) |

Example:

```sh
llama-server -m ./model.gguf -np 4 --api-key 777 \
  --slot-save-path "$PWD/kvcache" --host 0.0.0.0 --port 8081
```

---

## 3. Precedence & gotchas

- CLI flag > env var > built-in default.
- `META_DIR` and relative `SLOT_SAVE_PATH` are resolved against the
  **current working directory**.
- `META_MAX=0` disables pruning; a later restore of a pruned key simply fails
  and falls back to a full prefill.
- At startup, corrupt (unreadable / schema-invalid) `.meta.json` files in
  `META_DIR` are removed; `STARTUP_CLEANUP_KV=true` additionally removes
  their orphan KV files (otherwise they are left in place and the removal
  is noted in the log).
- With `BACKENDS` set, `LLAMA_URL`, `N_SLOTS`, and `SLOT_SAVE_PATH` env vars
  are **ignored** — per-backend values in the JSON array win.
- Per-backend `model_id` is **all-or-nothing**: set on every backend or on
  none. A mixed set is a startup error (the proxy names the offending
  entries) — a partially routed set would leave backends that can never
  match a request.
- Per-backend `role` is a **lpcache-side routing tag**, not a backend
  type: `prefill` / `decode` / `both` (default). A `kv_cache: false`
  backend joins **neither** PD pool (fused/fallback only) and a
  `role: decode` + `kv_cache: false` combination is a startup error; a
  `role: prefill` + `kv_cache: false` backend logs a warning (it can prefill
  but cannot save the handoff KV). With `PD_DISAGGREGATION=false` (the
  default) the roles are inert and a stock setup behaves identically.
- Blank `LLAMA_API_KEY` means "no auth".
- `RUST_LOG` overrides `LOG_LEVEL` when set.
- Request log: a `request_log` spec in `PLUGINS` takes precedence over the `REQUEST_LOG*`
  variables — with `PLUGINS` set, the spec synthesized from the `REQUEST_LOG*` settings is
  not appended. After a rotation the current file is missing until the next record is
  written (the rotated file holds the records up to the rotation).
- Payload log: a `payload_log` spec in `PLUGINS` takes precedence over
  `REQUEST_PAYLOAD_DIR` the same way. Payload files are never rotated or
  deleted by the proxy — prune the directory manually; payloads may contain
  sensitive data.
- Slot acquire timeout (300 s) and circuit-breaker cooldowns (5 s → 60 s,
  probe recovery) are built-in behaviour, not configurable.

## 4. Runtime backend control (no configuration)

Two operator endpoints are **always mounted** (no env var or CLI flag
enables them — like the rest of the proxy's HTTP surface, assume a
trusted network):

| Endpoint | Effect |
|---|---|
| `POST /_control/backends/<i>/drain` | Take backend `<i>` out of rotation. No new request is assigned to it — unconditionally (even the all-down fail-open path never routes into a drained backend) — while requests already in flight on its slots finish normally. The backend's breaker failure state is left untouched. |
| `POST /_control/backends/<i>/resume` | Clear the drain and re-join the backend with the same health check the background probe loop uses (one `GET /v1/models`). When it answers, the backend is eligible immediately; when it does not (e.g. still starting up), it stays out of the pool and the 1 s probe loop keeps checking until it does. Idempotent (also a harmless no-op for a backend that was never drained). |

Both answer with the backend's updated state (`drained`, `down`,
`cooldown_secs`, `failure_streak`; resume adds `rejoined`) and `404` when
`<i>` is out of range. The control routes are excluded from the request
log and the dashboard's own aggregates (operator traffic, not proxied
traffic).

Typical use — restarting one `llama-server` in a multi-backend pool
without waiting for the circuit breaker to notice:

1. `POST /_control/backends/<i>/drain` (or the dashboard's **Drain**
   button in the Backends tab — the row then shows a `DRAINED` badge);
2. restart the `llama-server`;
3. `POST /_control/backends/<i>/resume` (or the **Resume** button) — it
   re-joins as soon as it answers `/v1/models`.

With **every** backend drained, chat requests fail fast with
`503 all slots busy, please retry later` (no slot is eligible; the
acquire fails immediately instead of waiting out the 300 s timeout).

