# lpcache — API Specification

Reference for every HTTP endpoint the **lpcache** proxy exposes, the request
and response formats, the status codes it returns, and the on-disk formats
it maintains (KV cache keys, meta files) and emits (request log). Companion
reading: [README](../README.md), [PARAMETERS.md](../PARAMETERS.md),
[PLUGINS.md](../PLUGINS.md),
[Architecture](architecture.md),
[Setup Guide](setup-guide.md), [Use cases](use-cases.md),
[Developer Guide](developer-guide.md),
[test case catalog](../test-cases/README.md).

---

## 1. Overview

lpcache is a **KV-cache-aware, OpenAI-compatible reverse proxy** for one or
more llama.cpp (`llama-server`) backends. It speaks the OpenAI
`/v1/chat/completions` and `GET /v1/models` surface to clients and adds a
small set of **operator endpoints** under `/_control/` (backend
drain/resume, KV-cache pin/unpin, caller-identity management) plus
optional **dashboard** routes.

- **Base URL:** `http://<host>:<PORT>` — the proxy listens on `0.0.0.0:PORT`
  (default `PORT=8081`; see [PARAMETERS.md](../PARAMETERS.md)).
- **Compatibility:** clients that speak OpenAI's chat API need no changes —
  point the SDK / `base_url` at the proxy. The proxy forwards to a backend,
  pinning a specific llama.cpp slot in the request body (`slot`, `options.slot`
  and the `slot` query string — duplicated because different llama.cpp builds
  accept it in different places).
- **Content types:** all request/response bodies are JSON
  (`application/json`) except streaming responses, which are
  `text/event-stream`.
- **Caller auth (optional):** with `LPCACHE_IDENTITY_FILE` set, every
  route except the `/_control/` operator routes and the dashboard's own
  routes requires `Authorization: Bearer <api key>` — a missing or
  invalid credential is a `401` before any backend work (see §6).
- **Auth:** the proxy has **no client authentication of its own**. Run it on a
  trusted network. An optional `LLAMA_API_KEY`/`API_KEY` is used only for the
  proxy→backend hop.

```text
   OpenAI client (curl / SDK / agent)
        │
        │  /v1/models          /v1/chat/completions
        ▼
  ┌────────────────────────────────────────────────────────────────────┐
  │                        lpcache (one process)                       │
  │                                                                    │
  │  /v1/chat/completions:  parse → cache key → word count             │
  │      → route model (multi-backend) → prefilter? (reject / serve)   │
  │      → coalesce → acquire slot                                     │
  │      → big:  restore KV → chat → save KV + meta                    │
  │        small: chat (no restore / save)                             │
  └───────────────┬──────────────────────────────────┬─────────────────┘
                  │ chat / save / restore            │ probe (GET /v1/models)
                  ▼                                  ▼
           ┌──────────────┐                  ┌──────────────┐
           │ llama-server │      × N        │ llama-server │
           │ backend 0    │                  │ backend 1    │
           └──────┬───────┘                  └──────┬───────┘
                  │ KV slot files                   │
                  ▼                                  ▼
       {slot_save_path}/{model}_{key}         (per-backend KV cache files)

   responses back to the client:  200 JSON (non-stream) · 200 SSE (stream)
                                  4xx / 5xx   { "error": … }
```

### 1.1 Endpoint index

| Method | Path | Purpose | Always mounted? |
|---|---|---|---|
| `GET` | `/v1/models` | List the model id(s) the proxy serves | Yes |
| `POST` | `/v1/chat/completions` | OpenAI-compatible chat (JSON or SSE) | Yes |
| `POST` | `/_control/backends/{index}/drain` | Take backend `{index}` out of rotation | Yes |
| `POST` | `/_control/backends/{index}/resume` | Re-join backend `{index}` | Yes |
| `POST` | `/_control/meta/pin` | Pin a cached KV entry (exclude from cleanup) | Yes |
| `POST` | `/_control/meta/unpin` | Release a pin | Yes |
| `GET` | `/_control/identity/list` | List the configured caller identities (hashes only) | Yes (503 when identity is disabled) |
| `POST` | `/_control/identity/reload` | Re-read the identity file (revoke without a restart) | Yes (503 when identity is disabled) |
| `POST` | `/_control/identity/add` | Add one or more identities (raw or pre-hashed keys) | Yes (503 when identity is disabled) |
| `POST` | `/_control/identity/remove` | Remove an identity | Yes (503 when identity is disabled) |
| `GET` | `{path}` (default `/dashboard`) | Real-time statistics web page | Only when the `dashboard` plugin is loaded |
| `GET` | `{path}/api/stats` (default `/dashboard/api/stats`) | JSON the dashboard polls | Only when the `dashboard` plugin is loaded |

`/_control/` traffic and the dashboard's own routes are **excluded** from the
request log and from the dashboard's aggregates: they are operator/observability
traffic, not proxied traffic.

When an identity file is loaded (§6), every route **except** these operator
routes and the dashboard's own routes requires a valid
`Authorization: Bearer <api key>` — a missing or invalid credential is a
`401` before any backend work.

---

## 2. `GET /v1/models`

Returns the model id(s) the proxy advertises.

### 2.1 Response

`200 OK`, `application/json`:

```json
{ "data": [ { "id": "llama.cpp" } ] }
```

- **Default (no model-aware routing):** a single entry whose `id` is the
  configured proxy model id (`MODEL_ID`).
- **Model-aware routing** (every `BACKENDS` entry carries a `model_id` — see
  the [README](../README.md)): the **distinct configured model ids**, one
  entry per id, in order of first backend:

  ```json
  { "data": [ { "id": "m1" }, { "id": "m2" } ] }
  ```

### 2.2 Errors

`GET /v1/models` does not depend on backend reachability; it always answers
`200` from configuration.
---

## 3. `POST /v1/chat/completions`

The main endpoint. Accepts an OpenAI chat-completion request body and returns
either a JSON completion (non-streaming) or an SSE stream (streaming).

### 3.1 Request

- **Headers:** standard; `Content-Type: application/json` is implied by the
  JSON body. With the `result_cache` plugin's `cache_control` param enabled, a
  `Cache-Control` header carrying the `no-cache` directive bypasses the
  result cache for that request.
- **Body:** a JSON **object** with the OpenAI fields. The proxy reads:
  - `messages` — array of `{ "role": …, "content": … }` (string content, or a
    content-parts array). **Required in practice** for a meaningful cache key
    (an empty array yields an empty prefix).
  - `model` — the model id the client asks for. When absent/empty, the proxy
    substitutes its configured model id (default `llama.cpp`).
  - `stream` — boolean (default `false`). `true` selects an SSE response.
  - All other OpenAI fields (`temperature`, `max_tokens`, `top_p`, `stop`, …)
    are **passed through untouched** to the backend.

  **Non-object bodies are rejected** (`422` — "request body must be a JSON
  object"); **malformed JSON** is also `422` ("invalid json body: …").

Example:

```json
{
  "model": "llama.cpp",
  "messages": [
    { "role": "system", "content": "You are a helpful assistant." },
    { "role": "user", "content": "What is the capital of France?" }
  ],
  "stream": false
}
```

### 3.2 How the request is handled

The pipeline (details in the [Architecture](architecture.md) doc):

1. **Parse** the body and compute the request's **KV cache key** (see §9) and
   word count.
2. **Model routing:** with model-aware routing, the request's `model` must
   match a configured backend `model_id` (case-insensitive) or the request is
   a `404` (`model not found`, listing the available ids). Without it, any
   `model` is accepted and the first backend's reported model id is used for
   the cache key.
3. **Prefilter** (if a prefilter plugin is loaded): the request may be
   `Reject`ed (immediate JSON error) or `Serve`d (immediate cached result) —
   in either case it **never reaches a backend** (no slot, no KV restore/save,
   no meta file, no coalescing group).
4. **Coalescing** (if `COALESCE_REQUESTS` is on): concurrent same-key requests
   share one backend call; followers receive the leader's result.
5. **Big vs. small:** a request with more than `BIG_THRESHOLD_WORDS` (default
   500) words is "big" and runs with `cache_prompt=true`, with a KV-cache
   restore (best LCP candidate, if any) before dispatch and a KV-cache save +
   meta write after completion. Small requests skip restore/save entirely.
6. **Slot acquisition** from the pool, with per-backend circuit breakers and
   one cross-backend retry on connection failure. Times out to `503` if no
   slot frees within 300 s.
7. **Dispatch** to the backend (JSON or SSE) and **response**.

```text
  client                     lpcache                         backend(s)
    │  POST /v1/chat/          │                               │
    │  completions             │                               │
    │─────────────────────────▶│ parse · cache key · word count│
    │                          │ route model (multi-backend)   │
    │                          │ prefilter ── reject / serve ──┼──▶ 2xx / 4xx (no backend)
    │                          │ coalesce (singleflight)       │
    │                          │ acquire slot ── 300 s no free ┼──▶ 503
    │                          │ big only: restore KV (best LCP)│
    │                          │ POST /v1/chat/completions     │
    │                          │──────────────────────────────▶│
    │                          │◀──────────────────────────────│ 2xx (JSON or SSE)
    │                          │ big only: save KV + meta      │
    │                          │ release slot                  │
    │◀─────────────────────────│                               │
    │  200 JSON or SSE         │                               │
```

The streaming variant pumps the backend's SSE through the same path; a client
disconnect aborts the upstream request and still runs the save/release cleanup.

### 3.3 Non-streaming response

`200 OK`, `application/json` — the backend's completion object passed through,
with the `model` field echoed as the id the client asked for:

```json
{
  "id": "chatcmpl-…",
  "object": "chat.completion",
  "created": 1700000000,
  "model": "llama.cpp",
  "choices": [
    {
      "index": 0,
      "message": { "role": "assistant", "content": "The capital of France is Paris." },
      "finish_reason": "stop"
    }
  ],
  "usage": { "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15 },
  "timings": {
    "cache_n": 8,
    "prompt_ms": 25.0,
    "predicted_ms": 15.0,
    "prompt_per_second": 400.0,
    "predicted_per_second": 333.3
  }
}
```

The `usage` and `timings` objects (token counts, prefill/generation time,
`cache_n`) are whatever the **backend** reports; they are passed through
verbatim and are the visible effect of a KV restore (`cache_n` /
`prompt_tokens_details.cached_tokens`). A backend that predates the `timings`
object simply omits it.

### 3.4 Streaming response (SSE)

When `stream: true`, the proxy responds `200 OK` with
`Content-Type: text/event-stream` (plus `Cache-Control: no-cache` and
`Connection: keep-alive`) and passes the backend's SSE stream through
**byte-for-byte**. Each `data:` line carries an OpenAI
`chat.completion.chunk`; the stream ends with `data: [DONE]`:

```
data: {"id":"chatcmpl-…","object":"chat.completion.chunk","created":1700000000,"model":"llama.cpp","choices":[{"index":0,"delta":{"role":"assistant","content":"The"},"finish_reason":null}],"usage":null}

data: {"id":"chatcmpl-…","object":"chat.completion.chunk","created":1700000000,"model":"llama.cpp","choices":[{"index":0,"delta":{"content":" capital"},"finish_reason":null}],"usage":null}

data: [DONE]

```

- A **background reader** pumps the raw SSE through a bounded channel
  (`STREAM_QUEUE_SIZE`). When the stream ends, the reader's cleanup step
  **always** saves the KV cache, writes the meta file, and releases the slot.
- **Client disconnect:** if the client drops its connection, the reader
  aborts the in-flight upstream request to the backend (the backend has no
  cancel endpoint, so the TCP connection is closed) and still runs the
  cleanup.

### 3.5 Error responses

Errors use a uniform JSON shape `{"error": "<message>"}` (prefilter rejects may
use their own status/message, and a non-2xx backend on a stream request is
passed through with its status and a `{"error": <raw body>}` payload).

| Status | Meaning | Trigger |
|---|---|---|
| `400` | Bad request | Body cannot be read; a prefilter plugin rejects the request (e.g. a blocked keyword); malformed `/_control` bodies (see §5) |
| `401` | Unauthorized | When an identity file is loaded: a missing or invalid `Authorization: Bearer <api key>` (see §6) |
| `404` | Not found | Model-aware routing and the request's `model` matches no configured id; out-of-range backend index on `/_control/backends/{index}/*`; pin of a key with no meta file |
| `422` | Unprocessable entity | Request body is not valid JSON, or is not a JSON object |
| `500` | Internal error | Backend connection failure after retry; backend non-2xx on a non-stream request; KV-cache save failure; a coalesced leader task died; meta file unreadable on pin |
| `502` | Bad gateway | Backend answered `200` with a valid-JSON-but-non-object body (e.g. a JSON array) |
| `503` | Service unavailable | All slots busy — no slot acquired within the 300 s timeout; no backends configured; all backends drained/down (fails fast, no timeout wait) |

Provider errors: a **non-streaming** backend 500 becomes a proxy `500` whose
message mentions the provider status; a **streaming** backend non-2xx is
passed through with the backend's status and the drained error body.

---

## 4. Operator endpoints — backend drain control

Take a backend out of / back into rotation **at runtime** without a restart.
Both are idempotent and require no body. They are operator endpoints
(excluded from the request log and dashboard aggregates).

```text
                            POST drain
              ┌─────────┐ ─────────────▶ ┌─────────┐
   start ───▶ │  active │                │ drained │
              └────┬────┘ ◀───────────── └─────────┘
                   │  POST resume (breaker cleared)
                   │
        3 consecutive connection failures (breaker trips)
                   ▼
              ┌───────────┐
              │ down /    │ ── 30 s cooldown ──▶ back to active
              │ cooldown  │   (or POST resume)
              └───────────┘
                   ▲
                   └── POST drain while in cooldown (re-arms the breaker)
```

`drained` — excluded from routing and probing; still reachable by index for
explicit control. `down / cooldown` — excluded from routing for 30 s; `resume`
(or the cooldown expiring) returns it to `active`.

### 4.1 `POST /_control/backends/{index}/drain`

Removes backend `{index}` from rotation. In-flight requests on it finish
normally; no new request is assigned to it (even via the all-down fail-open
path). Only the matching resume re-joins it.

**Response** `200 OK`:

```json
{
  "index": 1,
  "drained": true,
  "down": false,
  "cooldown_secs": 0.0,
  "failure_streak": 0
}
```

**Errors:** `404` `{"error": "backend index out of range"}` when `index` ≥ the
number of configured backends.

### 4.2 `POST /_control/backends/{index}/resume`

Clears the drain and re-joins the backend with one inline `GET /v1/models`
probe. If the backend answers, it is eligible immediately (`rejoined: true`);
otherwise it stays out of the pool until the 1 s background probe loop sees it
answer (`rejoined: false`). Idempotent.

**Response** `200 OK` (adds `rejoined` to the drain response):

```json
{
  "index": 1,
  "drained": false,
  "down": false,
  "cooldown_secs": 0.0,
  "failure_streak": 0,
  "rejoined": true
}
```

**Errors:** `404` `{"error": "backend index out of range"}` for an out-of-range
index.

---

## 5. Operator endpoints — KV-cache pin control

Pin a cached KV entry to **exclude it from every cleanup path** (the per-save
`META_MAX` LRU prune and the periodic `kv_cleanup` chain-depth + LRU
re-enforcement). A pinned entry is never pruned, does not count toward
`META_MAX`, and does not occupy a chain-depth slot — pinning an entry never
displaces another. The flag is persisted to the entry's meta file **first**
(it survives a proxy restart), then mirrored in the in-memory store, so the
change is effective immediately. Both endpoints are idempotent.

### 5.1 `POST /_control/meta/pin`

### 5.2 `POST /_control/meta/unpin`

Both take the same body:

```json
{ "key": "<64-hex sha256 cache key>" }
```

**Response** `200 OK` (echoes the requested state):

```json
{ "key": "<64-hex sha256 cache key>", "pinned": true }
```

(`unpin` returns `"pinned": false`.)

**Errors:**

| Status | Trigger |
|---|---|
| `400` | Body is not `{"key": "<non-empty string>"}`, or the key is not exactly 64 lowercase hex characters (the key names the meta file under `META_DIR` — anything else is rejected before any disk access) — `{"error": "body must be {\"key\": \"<64-hex sha256>\"}"}` |
| `404` | The key has no meta file (already cleaned up) — `{"error": "no meta file for this key — …"}` |
| `400` | The meta file is corrupt/unreadable — `{"error": "meta file unreadable: …"}` |
| `500` | The pin task failed — `{"error": "pin task failed: …"}` |

The **full** 64-hex cache key is required (not the 16-char prefix shown in
logs). The dashboard's KV Cache tab carries each row's full key (`key_full`)
and its Pin/Unpin button POSTs it to these endpoints.

---

## 6. Caller identity (optional)

Caller authentication against a file of **pre-hashed** API keys — enabled
with `LPCACHE_IDENTITY_FILE` / `--identity-file <PATH>`. The file maps
tenant ids to the sha256 (64 hex, lowercase) of the key each tenant
presents as `Authorization: Bearer <key>`; raw keys are never stored, so
a leaked identity file does not leak credentials:

```json
{
  "identities": [
    { "id": "team-a", "key_sha256": "<64-hex sha256 of the key>", "tags": ["team:infra"] }
  ]
}
```

`id` must be unique; `tags` is free-form and informational. A malformed
identity file **at startup** is a startup error; a file that turns corrupt
**after a good load** fails `reload` and keeps the running snapshot
(fail-safe).

A one-shot bootstrap file (`LPCACHE_IDENTITY_IMPORT_FILE` /
`--identity-import-file <PATH>`) uses the same shape, but entries may
carry a **raw** `"key"` instead of `"key_sha256"` (exactly one of the
two; raw keys are hashed on load and never stored) — the import is merged
into the identity file at startup and persisted.

### 6.1 Request gating

When a registry is loaded, **every route except the `/_control/` operator
routes and the dashboard's own routes** requires a valid credential:

| Condition | Response |
|---|---|
| No `Authorization` header / not a bearer credential / empty key | `401 {"error":"missing Authorization: Bearer <api key>"}` (reason `missing_api_key`) |
| Bearer key not in the identity file | `401 {"error":"invalid API key"}` (reason `invalid_api_key`) |
| Valid key | the request proceeds; the tenant (id + tags) is attached to it for attribution |

The lookup is one sha256 + one hashmap probe into an immutable snapshot —
no file I/O and no `await`, so identity checking never blocks request
processing. The reason codes flow into the request log / dashboard /
accounting records.

### 6.2 `GET /_control/identity/list`

The configured tenants: `200
{"identities":[{"id":…,"key_sha256":…,"tags":[…]}]}` — hashes only,
never raw keys. `503` when identity is disabled.

### 6.3 `POST /_control/identity/reload`

Re-reads the identity file (on `spawn_blocking`) and swaps the snapshot —
edits to the file (e.g. a revoked key) take effect **without a restart**.
`200 {"ok":true}`; a corrupt file keeps the old snapshot; `500` when the
file cannot be read; `503` when disabled.

### 6.4 `POST /_control/identity/add`

Adds one tenant or a bulk list (an existing id is replaced): a single
entry `{"id":…,"key"|"key_sha256":…,"tags":[…]}` or
`{"identities":[…]}`. Every entry goes through the same validation (raw
`"key"` hashed on load; exactly one key form; unique id), lands in an
all-or-nothing `add_all`, then the file is persisted (on
`spawn_blocking`). `200 {"ok":true,"added":N}`; `400` on a bad entry
(nothing lands); `500` when the persist fails; `503` when disabled.

### 6.5 `POST /_control/identity/remove`

Removes a tenant: body `{"id":"<tenant>"}` → `200
{"ok":true,"removed":<bool>}` (the removal is persisted); `400` on a bad
body; `503` when disabled.

The identity routes are themselves **excluded** from the gating (the
trusted-network operator posture of the other `/_control` routes) and
from the request log / dashboard / accounting aggregates.

---

## 7. Dashboard (optional)

Mounted only when a `dashboard` plugin spec is present in `PLUGINS`. The
plugin serves a **self-contained** statistics page (inline CSS/JS, no external
assets — safe for air-gapped boxes) and a JSON stats endpoint the page polls.

### 7.1 `GET {path}` (default `GET /dashboard`)

Returns the HTML page: `200 OK`, `Content-Type: text/html; charset=utf-8`.
The `path` is configurable via the plugin's `path` param (default
`/dashboard`); when customised, the default path is **not** mounted and the
page references its own `{path}/api/stats`.

### 7.2 `GET {path}/api/stats`

Returns `200 OK`, `application/json`: the proxy's live state (a
`ProxyStatus` snapshot) merged with the plugin's per-request aggregates.

**Query parameters:**

| Param | Meaning | Default |
|---|---|---|
| `since` | Unix seconds — scope the aggregates to `[since, now]` (served as `range.counters` plus the range's time series, coarsened to ≤ 360 points). A bad value is a `400` (axum query parse). | absent = lifetime counters + trailing window series |
| `backend` | Scope to a backend **index**, or the reserved words `cached` (result-cache-served records), `coalesced` (coalesced followers), `coalesced_groups` (leaders + followers of coalesced groups). A bad value is a `400`. | absent = all backends (every statistic) |

The `?backend` scopes are **views, not a partition**: cache-served and
coalesced records never touch a backend, and leaders count in both their
group's and their backend's scope.

**Response shape (top level):**

```jsonc
{
  "version": "0.12.0",          // proxy version
  "uptime_secs": 1234.5,        // seconds since start
  "model": "llama.cpp",         // configured model id
  "refresh_ms": 1000,           // the page's poll interval
  "proxy": { … },               // the live ProxyStatus snapshot (below)
  "counters": { … },            // lifetime per-request aggregates
  "series": { … },              // per-bucket time series
  "recent": [ … ]               // recent-requests ring
}
```

With `?since`, the range-scoped aggregates are served under `range.*`
(`range.counters`, `range.series`) without disturbing the lifetime
`counters`/`recent`.

**`proxy` snapshot fields** (from [`ProxyStatus`](../plugins/src/api.rs)):

| Field | Type | Meaning |
|---|---|---|
| `version` | string | Proxy version |
| `uptime_secs` | number | Seconds since start |
| `model_id` | string | Configured model id |
| `port` | int | Listen port |
| `coalesce_requests` | bool | Coalescing enabled |
| `slot_routing_policy` | string | `lru` or `key_affinity` |
| `big_threshold_words` | int | Big-request word threshold |
| `words_per_block` | int | KV words per block |
| `skip_save_similarity_th` | number | Similarity save-skip threshold |
| `meta_max` | int | LRU bound on meta files (`0` = unlimited) |
| `meta_files` | int | Meta files currently on disk |
| `in_flight` | int | Slots held by in-flight requests |
| `total_slots` | int | Total slots across all backends |
| `active_groups` | int | Active coalesced groups |
| `backends` | array | One per backend: `url`, `n_slots`, `busy_slots`, `down`, `cooldown_secs`, `failure_streak`, `drained`, `model_id` (present only with model routing), `role` (PD role: `prefill` \| `decode` \| `both`), `kv_cache` (KV save/restore support — the PD pool gate) |
| `slots` | array | One per slot: `be`, `slot`, `busy`, `last_used_secs` |
| `live_kv` | array | Per-slot "live KV key" tags: `key` (full 64-hex), `backend`, `slot` |
| `pinned_keys` | array | Operator-pinned KV keys (full 64-hex, sorted) |
| `meta_keys` | array | Every KV key whose meta file exists (full 64-hex, sorted) — the page uses it to disable the pin button for already-cleaned-up rows |

---

## 8. Request log (optional)

When the `request_log` plugin is enabled (a `request_log` spec in `PLUGINS`,
or `REQUEST_LOG=true`), **every** finished request — success, error, reject,
or client-disconnect — is appended as one **W3C Extended Log Format (XLF)**
record to a size-rotated file. Logging never breaks request serving (failures
are swallowed). The dashboard's own routes and `/_control/` traffic are not
logged.

The record's fields (see `RequestLogRecord` in
[plugins/src/api.rs](../plugins/src/api.rs)) split into four groups; a `None`
value renders as `-` in the file.

- **W3C XLF fields:** `datetime` (UTC `%Y-%m-%dT%H:%M:%S.%fZ`), `cs-method`,
  `cs-uri`, `c-ip`, `cs(User-Agent)`, `cs-bytes` (request `Content-Length`),
  `cs-time` (seconds until the body completes), `sc-status`, `sc-bytes`
  (bytes actually handed to the client).
- **lpcache pipeline fields:** `lpcache-model`, `lpcache-stream`,
  `lpcache-key` (first 16 hex chars) + `lpcache-key-full` (full 64-hex),
  `lpcache-n-words`, `lpcache-is-big`, `lpcache-backend`, `lpcache-slot`,
  `lpcache-restored`, `lpcache-restore-call` (`ok`/`skipped`/`rejected`/`failed`),
  `lpcache-restore-candidate`,
  `lpcache-lcp-ratio`, `lpcache-save-sim`, `lpcache-cache-hit`,
  `lpcache-coalesced` (`leader`/`follower`), `lpcache-reason` (a short pipeline
  outcome for non-successful requests). The per-request KV restore/save
  durations (`restore_ms` / `save_ms`) are **not** XLF fields — they surface
  only in the dashboard's per-request rows and aggregate stats.
- **lpcache performance fields** (backend-reported, missing when the backend
  does not report them): `lpcache-prompt-tokens`, `lpcache-completion-tokens`,
  `lpcache-cached-tokens`, `lpcache-prefill-ms`, `lpcache-gen-ms`,
  `lpcache-prefill-tps`, `lpcache-gen-tps`, `lpcache-ttft-ms` (proxy-side
  time to first token, streaming only).
- **lpcache resource fields** (the proxy process's own usage, approximate under
  concurrency): `lpcache-cpu-ms`, `lpcache-disk-read-bytes`,
  `lpcache-disk-write-bytes`, `lpcache-ram-bytes`, `lpcache-peak-ram-bytes`.

The built-in plugin size-rotates the file (`max_bytes` / `keep` params).

---

## 9. On-disk formats

### 9.1 KV cache key

The cache key is `sha256(model_id + "\n" + raw_prefix)` as a 64-hex string,
where:

- `raw_prefix` is the message **contents** (roles stripped, empty contents
  skipped) joined by `"\n\n"`.
- `model_id` is the id the cache is addressed by — the first backend's
  reported model id by default, or the request's (lowercased) `model` with
  model-aware routing.

Block hashes (used for LCP candidate selection) are SHA256 of each
`WORDS_PER_BLOCK`-word chunk of the lowercased `\w+` word list of
`raw_prefix`.

### 9.2 KV cache files

llama.cpp writes the real KV cache to the backend's `--slot-save-path`
directory under the basename `{lowercase(model_id)}_{key}` (no extension).
The model prefix keeps different models' caches apart in a shared save dir.

The model prefix is **filesystem-sanitized** (`hashing::sanitize_model_prefix`):
every character outside `[a-z0-9._-]` becomes `_`, dot runs collapse to one,
the id is lowercased. A backend reporting its model as a full path (llama-server
launched with `-m /data/models/Llama-3.2-1B.gguf`) therefore still yields a
basename that passes llama-server's own filename validation
(`fs_validate_filename`: no `/` `\` `:` `*` `?` `"` `<` `>` `|`, no control
characters or Unicode lookalikes, no `..`, ≤ 255 bytes, no leading/trailing
space or trailing `.`) — without it the backend rejects every save with
`400 Invalid filename` and `Path::join` would treat the leading-`/` name as
absolute, escaping the save dir. Sanitization never changes the cache key
(computed over the raw model id), and distinct models can never collide on a
sanitized prefix: the key already embeds the raw id. The same rule applies to
the meta-file basename (§9.3) and the result-cache entry name.

### 9.3 Meta files

In `META_DIR` (default `kv_meta`), one file per cached key named
`{lowercase(model_id)}_{key}.meta.json` (the model prefix is sanitized
exactly like §9.2's KV basename), holding:

```json
{
  "key": "<64-hex cache key>",
  "model_id": "<model id used in the key>",
  "prefix_len": 1234,
  "wpb": 100,
  "blocks": ["<sha256 block>", "<sha256 block>", "…"],
  "timestamp": 1700000000.0,
  "pinned": false
}
```

- `wpb` is the `WORDS_PER_BLOCK` used; `blocks` are the block hashes;
  `timestamp` is the last save/restore time (the LRU ordering key).
- `pinned` (`serde(default)`) is the operator pin — pre-pin meta files without
  the field read as unpinned, so old caches keep working.
- **Legacy:** pre-model-prefix builds wrote the bare `{key}.meta.json`. Those
  are still read and **migrated** to the prefixed name on the key's next save.
- Meta files are mirrored in memory (loaded at startup, updated at save,
  re-synced after each cleanup round) so restore-candidate selection runs in
  memory instead of re-reading the directory on every big request.

---

## 10. Backend (llama-server) contract

lpcache drives each llama.cpp backend over its HTTP API. A backend must
support **slot save/restore** to participate in KV caching:

- `POST /slots/{slot_id}?action=save&filename={basename}` — save the slot's
  KV cache to `{basename}` under the backend's `--slot-save-path`.
- `POST /slots/{slot_id}?action=restore&filename={basename}` — restore
  `{basename}` into the slot. HTTP `400` ⇒ **rejected** (the file is missing,
  corrupt, or too big for the slot's context) and the stale meta entry is
  cleaned up; any other failure ⇒ **transient** (the chat proceeds without
  the restore).
- `GET /v1/models` — the health probe (the 1 s background loop and the
  `resume` endpoint use it to clear a backend's cooldown).
- `POST /v1/chat/completions` — the chat call (JSON or SSE), with the slot pin
  duplicated in the body root, `options`, and the query string.

A backend entry can set `"kv_cache": false` (default `true`) to opt out:
restores are never issued to it and requests it serves neither save a KV cache
nor write a meta file — for backends without slot save/restore support (e.g.
llama-server < 1.05.40). The proxy's `n_slots` for a backend **must equal**
the backend's slot pool size (`-np`).

---

## 11. Client examples

Self-contained, copy-paste-runnable examples for every endpoint, in six
languages. Each targets a proxy at `http://127.0.0.1:8081` (change `BASE` /
`Base` to your host and port). They cover: list models, non-streaming chat,
streaming chat (SSE), the operator endpoints (backend drain/resume, KV-cache
pin/unpin), and the dashboard stats endpoint.

| Language | Client used | Requires |
|---|---|---|
| Bash | `curl` | any POSIX shell + `curl` |
| Python | `requests` | Python 3.8+ (`pip install requests`) |
| Node.js | global `fetch` | Node.js 18+ |
| JavaScript | browser `fetch` | a browser (see the CORS note in §11.4) |
| Java | `java.net.http.HttpClient` | JDK 11+ |
| C# | `System.Net.Http` | .NET 8+ |
| Rust | `reqwest` | stable Rust (`reqwest` with `json` + `stream`) |

### 11.1 Bash (`curl`)

```bash
BASE=http://127.0.0.1:8081

# 1. List models
curl -s $BASE/v1/models

# 2. Non-streaming chat
curl -s $BASE/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama.cpp","messages":[{"role":"user","content":"Hello"}]}'

# 3. Streaming chat
curl -sN $BASE/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama.cpp","stream":true,"messages":[{"role":"user","content":"Hello"}]}'

# 4. Operator: drain / resume backend 1
curl -s -X POST $BASE/_control/backends/1/drain
curl -s -X POST $BASE/_control/backends/1/resume

# 5. Operator: pin / unpin a cached KV entry
curl -s -X POST $BASE/_control/meta/pin   -H 'Content-Type: application/json' \
     -d '{"key":"<64-hex sha256>"}'
curl -s -X POST $BASE/_control/meta/unpin -H 'Content-Type: application/json' \
     -d '{"key":"<64-hex sha256>"}'

# 6. Dashboard (when the dashboard plugin is loaded)
curl -s $BASE/dashboard/api/stats
curl -s "$BASE/dashboard/api/stats?since=0&backend=0"
```

### 11.2 Python (`requests`)

```python
import json
import requests

BASE = "http://127.0.0.1:8081"

# 1. List models
print(requests.get(f"{BASE}/v1/models", timeout=30).json())

# 2. Non-streaming chat
resp = requests.post(
    f"{BASE}/v1/chat/completions",
    json={
        "model": "llama.cpp",
        "stream": False,
        "messages": [
            {"role": "system", "content": "You are a helpful assistant."},
            {"role": "user", "content": "What is the capital of France?"},
        ],
    },
    timeout=300,
)
print(resp.status_code)
print(resp.json()["choices"][0]["message"]["content"])

# 3. Streaming chat (SSE)
with requests.post(
    f"{BASE}/v1/chat/completions",
    json={"model": "llama.cpp", "stream": True,
          "messages": [{"role": "user", "content": "Count to five."}]},
    stream=True,
    timeout=300,
) as resp:
    for line in resp.iter_lines(decode_unicode=True):
        if not line or not line.startswith("data:"):
            continue
        data = line[len("data:"):].strip()
        if data == "[DONE]":
            break
        delta = json.loads(data)["choices"][0]["delta"].get("content", "")
        if delta:
            print(delta, end="", flush=True)
print()

# 4. Operator: drain / resume backend 1
print(requests.post(f"{BASE}/_control/backends/1/drain", timeout=30).json())
print(requests.post(f"{BASE}/_control/backends/1/resume", timeout=30).json())

# 5. Operator: pin / unpin a cached KV entry
key = "…"  # full 64-hex sha256 cache key
print(requests.post(f"{BASE}/_control/meta/pin", json={"key": key}, timeout=30).json())
print(requests.post(f"{BASE}/_control/meta/unpin", json={"key": key}, timeout=30).json())

# 6. Dashboard stats (when the dashboard plugin is loaded)
print(requests.get(f"{BASE}/dashboard/api/stats", timeout=30).json())
```

### 11.3 Node.js (global `fetch`, Node 18+)

Save as `lpcache-client.mjs` and run with `node lpcache-client.mjs`.

```js
const BASE = "http://127.0.0.1:8081";

// 1. List models
console.log((await (await fetch(`${BASE}/v1/models`)).json()).data.map((m) => m.id));

// 2. Non-streaming chat
const body = {
  model: "llama.cpp",
  stream: false,
  messages: [
    { role: "system", content: "You are a helpful assistant." },
    { role: "user", content: "What is the capital of France?" },
  ],
};
const resp = await fetch(`${BASE}/v1/chat/completions`, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
});
const json = await resp.json();
console.log(resp.status, json.choices[0].message.content);

// 3. Streaming chat (SSE)
const sresp = await fetch(`${BASE}/v1/chat/completions`, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ ...body, stream: true }),
});
const reader = sresp.body.getReader();
const decoder = new TextDecoder();
let buf = "";
for (;;) {
  const { value, done } = await reader.read();
  if (done) break;
  buf += decoder.decode(value, { stream: true });
  const lines = buf.split("\n");
  buf = lines.pop(); // keep the trailing partial line
  for (const line of lines) {
    if (!line.startsWith("data:")) continue;
    const data = line.slice(5).trim();
    if (data === "[DONE]") continue;
    const delta = JSON.parse(data).choices[0].delta.content ?? "";
    process.stdout.write(delta);
  }
}
console.log();

// 4. Operator: drain / resume backend 1
const post = (p, b) => fetch(`${BASE}${p}`, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(b),
});
console.log(await (await post("/_control/backends/1/drain", {})).json());
console.log(await (await post("/_control/backends/1/resume", {})).json());

// 5. Operator: pin / unpin a cached KV entry
const key = "…"; // full 64-hex sha256 cache key
console.log(await (await post("/_control/meta/pin", { key })).json());
console.log(await (await post("/_control/meta/unpin", { key })).json());

// 6. Dashboard stats (when the dashboard plugin is loaded)
console.log(await (await fetch(`${BASE}/dashboard/api/stats`)).json());
```

### 11.4 JavaScript (browser `fetch`)

> **CORS note:** lpcache does not send `Access-Control-Allow-Origin` headers, so a
> cross-origin `fetch` from a web page is blocked by the browser. Run this from a
> page served on the same origin as the proxy (e.g. a dev server that proxies
> `/v1` to it), or a page hosted on the proxy's own host.

```js
const BASE = "http://127.0.0.1:8081";

// POST helper (JSON body)
const post = (path, obj) => fetch(`${BASE}${path}`, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(obj),
});

// chat() returns the full text (non-stream) or streams tokens to onToken
async function chat(prompt, { stream = false, onToken } = {}) {
  const resp = await post("/v1/chat/completions", {
    model: "llama.cpp",
    stream,
    messages: [{ role: "user", content: prompt }],
  });
  if (!stream) {
    const json = await resp.json();
    return json.choices[0].message.content;
  }
  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  let text = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    const lines = buf.split("\n");
    buf = lines.pop();
    for (const line of lines) {
      if (!line.startsWith("data:")) continue;
      const data = line.slice(5).trim();
      if (data === "[DONE]") continue;
      const delta = JSON.parse(data).choices[0].delta.content ?? "";
      text += delta;
      onToken?.(delta);
    }
  }
  return text;
}

// 1. List models
console.log((await (await fetch(`${BASE}/v1/models`)).json()).data);

// 2. Non-streaming chat
console.log(await chat("What is the capital of France?"));

// 3. Streaming chat — append each token to an element on the page
const out = document.querySelector("#out");
await chat("Count to five.", { stream: true, onToken: (t) => (out.textContent += t) });

// 4–6. Operator + dashboard use the same helpers:
//   await (await post("/_control/backends/1/drain", {})).json();
//   await (await post("/_control/meta/pin", { key: "…" })).json();
//   await (await fetch(`${BASE}/dashboard/api/stats`)).json();
```

### 11.5 Java (`java.net.http.HttpClient`, JDK 11+)

```java
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;

public class LpcacheClient {
    static final String BASE = "http://127.0.0.1:8081";
    static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30)).build();
    static final Duration T = Duration.ofMinutes(5);

    static HttpRequest post(String path, String json) {
        return HttpRequest.newBuilder(URI.create(BASE + path)).timeout(T)
                .header("Content-Type", "application/json")
                .POST(BodyPublishers.ofString(json)).build();
    }

    static HttpRequest get(String path) {
        return HttpRequest.newBuilder(URI.create(BASE + path))
                .GET().timeout(T).build();
    }

    public static void main(String[] args) throws Exception {
        // 1. List models
        System.out.println(HTTP.send(get("/v1/models"), BodyHandlers.ofString()).body());

        // 2. Non-streaming chat
        String body = "{\"model\":\"llama.cpp\",\"stream\":false,\"messages\":["
                + "{\"role\":\"user\",\"content\":\"What is the capital of France?\"}]}";
        HttpResponse<String> r = HTTP.send(post("/v1/chat/completions", body),
                BodyHandlers.ofString());
        System.out.println(r.statusCode() + " " + r.body()); // parse r.body() with your JSON lib

        // 3. Streaming chat (SSE)
        String streamBody = "{\"model\":\"llama.cpp\",\"stream\":true,\"messages\":["
                + "{\"role\":\"user\",\"content\":\"Count to five.\"}]}";
        HTTP.send(post("/v1/chat/completions", streamBody), BodyHandlers.ofLines())
                .body().forEach(line -> {
                    if (line.startsWith("data:")) {
                        String data = line.substring(5).trim();
                        if (!data.equals("[DONE]")) System.out.print(data);
                    }
                });
        System.out.println();

        // 4. Operator: drain / resume backend 1
        System.out.println(HTTP.send(post("/_control/backends/1/drain", ""),
                BodyHandlers.ofString()).body());
        System.out.println(HTTP.send(post("/_control/backends/1/resume", ""),
                BodyHandlers.ofString()).body());

        // 5. Operator: pin / unpin a cached KV entry
        String key = "…"; // full 64-hex sha256 cache key
        System.out.println(HTTP.send(post("/_control/meta/pin", "{\"key\":\"" + key + "\"}"),
                BodyHandlers.ofString()).body());
        System.out.println(HTTP.send(post("/_control/meta/unpin", "{\"key\":\"" + key + "\"}"),
                BodyHandlers.ofString()).body());

        // 6. Dashboard stats (when the dashboard plugin is loaded)
        System.out.println(HTTP.send(get("/dashboard/api/stats"),
                BodyHandlers.ofString()).body());
    }
}
```

### 11.6 C# (`System.Net.Http`, .NET 8+)

```csharp
using System.Net.Http;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;

const string Base = "http://127.0.0.1:8081";
using var http = new HttpClient { BaseAddress = new Uri(Base), Timeout = TimeSpan.FromMinutes(5) };

// 1. List models
Console.WriteLine(await http.GetStringAsync("/v1/models"));

// 2. Non-streaming chat
var body = new {
    model = "llama.cpp",
    stream = false,
    messages = new[] { new { role = "user", content = "What is the capital of France?" } }
};
using var resp = await http.PostAsJsonAsync("/v1/chat/completions", body);
var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
Console.WriteLine((int)resp.StatusCode);
Console.WriteLine(doc.RootElement.GetProperty("choices")[0]
    .GetProperty("message")["content"].GetString());

// 3. Streaming chat (SSE)
var streamBody = new {
    model = "llama.cpp",
    stream = true,
    messages = new[] { new { role = "user", content = "Count to five." } }
};
using var sreq = new HttpRequestMessage(HttpMethod.Post, "/v1/chat/completions") {
    Content = new StringContent(JsonSerializer.Serialize(streamBody), Encoding.UTF8, "application/json")
};
using var sresp = await http.SendAsync(sreq, HttpCompletionOption.ResponseHeadersRead);
await using var stream = await sresp.Content.ReadAsStreamAsync();
await using var reader = new StreamReader(stream);
string? line;
while ((line = await reader.ReadLineAsync()) is not null)
{
    if (!line.StartsWith("data:")) continue;
    var data = line["data:".Length..].Trim();
    if (data == "[DONE]") continue;
    var delta = JsonDocument.Parse(data).RootElement
        .GetProperty("choices")[0].GetProperty("delta");
    Console.Write(delta.TryGetProperty("content", out var c) ? c.GetString() : "");
}
Console.WriteLine();

// 4. Operator: drain / resume backend 1
var drain = await http.PostAsync("/_control/backends/1/drain", new StringContent(""));
Console.WriteLine(await drain.Content.ReadAsStringAsync());
var resume = await http.PostAsync("/_control/backends/1/resume", new StringContent(""));
Console.WriteLine(await resume.Content.ReadAsStringAsync());

// 5. Operator: pin / unpin a cached KV entry
var key = "…"; // full 64-hex sha256 cache key
var pin = await http.PostAsJsonAsync("/_control/meta/pin", new { key });
Console.WriteLine(await pin.Content.ReadAsStringAsync());
var unpin = await http.PostAsJsonAsync("/_control/meta/unpin", new { key });
Console.WriteLine(await unpin.Content.ReadAsStringAsync());

// 6. Dashboard stats (when the dashboard plugin is loaded)
Console.WriteLine(await http.GetStringAsync("/dashboard/api/stats"));
```

### 11.7 Rust (`reqwest`)

A standalone client using `reqwest` — the same HTTP library the proxy builds
on. Add to a Cargo project:

```toml
[dependencies]
reqwest = { version = "0.12", features = ["json", "stream"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["full"] }
futures = "0.3"
```

```rust
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use std::io::Write;

const BASE: &str = "http://127.0.0.1:8081";

#[derive(Deserialize)]
struct ChatResponse { choices: Vec<Choice> }
#[derive(Deserialize)]
struct Choice { message: Message }
#[derive(Deserialize)]
struct Message { content: String }

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();

    // 1. List models
    let models: serde_json::Value =
        client.get(format!("{BASE}/v1/models")).send().await?.json().await?;
    println!("{models}");

    // 2. Non-streaming chat
    let body = json!({
        "model": "llama.cpp",
        "stream": false,
        "messages": [
            { "role": "system", "content": "You are a helpful assistant." },
            { "role": "user", "content": "What is the capital of France?" }
        ]
    });
    let chat: ChatResponse = client
        .post(format!("{BASE}/v1/chat/completions"))
        .json(&body).send().await?.json().await?;
    println!("{}", chat.choices[0].message.content);

    // 3. Streaming chat (SSE)
    let stream_body = json!({
        "model": "llama.cpp",
        "stream": true,
        "messages": [{ "role": "user", "content": "Count to five." }]
    });
    let mut stream = client
        .post(format!("{BASE}/v1/chat/completions"))
        .json(&stream_body)
        .send().await?.bytes_stream().await?;
    let mut buf = String::new();
    while let Some(chunk) = stream.next().await {
        buf.push_str(&String::from_utf8_lossy(&chunk?));
        while let Some(pos) = buf.find('\n') {
            let line = buf[..=pos].to_string();
            buf.drain(..=pos);
            if let Some(data) = line.strip_prefix("data:") {
                let data = data.trim();
                if data == "[DONE]" {
                    continue;
                }
                let delta = serde_json::from_str::<serde_json::Value>(data)?
                    ["choices"][0]["delta"]["content"].as_str().unwrap_or("");
                print!("{delta}");
                std::io::stdout().flush()?;
            }
        }
    }
    println!();

    // 4. Operator: drain / resume backend 1
    println!("{}", client.post(format!("{BASE}/_control/backends/1/drain"))
        .send().await?.text().await?);
    println!("{}", client.post(format!("{BASE}/_control/backends/1/resume"))
        .send().await?.text().await?);

    // 5. Operator: pin / unpin a cached KV entry
    let key = "…"; // full 64-hex sha256 cache key
    println!("{}", client.post(format!("{BASE}/_control/meta/pin"))
        .json(&json!({ "key": key })).send().await?.text().await?);
    println!("{}", client.post(format!("{BASE}/_control/meta/unpin"))
        .json(&json!({ "key": key })).send().await?.text().await?);

    // 6. Dashboard stats (when the dashboard plugin is loaded)
    println!("{}", client.get(format!("{BASE}/dashboard/api/stats"))
        .send().await?.text().await?);
    Ok(())
}
```

