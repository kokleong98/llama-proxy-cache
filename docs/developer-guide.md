# lpcache — Developer Guide

Guide for **contributors** working on the lpcache proxy itself: the repository
layout, how to build and test it, how the code is organised, the conventions
to follow, and how to extend it (custom plugins, new configuration, embedded
use). Companion reading: [README](../README.md),
[PARAMETERS.md](../PARAMETERS.md),
[PLUGINS.md](../PLUGINS.md), [API Specification](api-spec.md),
[Architecture](architecture.md),
[Setup Guide](setup-guide.md), [Use cases](use-cases.md),
[test case catalog](../test-cases/README.md).

> This doc is for people who change the proxy. To *run* it, read the
> [Setup Guide](setup-guide.md); to *call* it, read the
> [API Specification](api-spec.md).

---

## 1. Repository layout

lpcache is a Rust workspace (edition 2024) of three crates:

```
llama-proxy-cache/
├── Cargo.toml              # workspace + the lpcache package (lib + bin)
├── src/                    # the lpcache crate (the proxy core + `lpcache` binary)
│   ├── main.rs             # entry point: CLI/env → Config, load plugins, serve
│   ├── lib.rs              # module roots; re-exports `lpcache_plugins` as `plugins`
│   ├── app/                # the HTTP API (axum Router)
│   │   ├── mod.rs          # AppState, route mounting, middleware wiring
│   │   ├── chat.rs         # the OpenAI handlers (/v1/models, /v1/chat/completions)
│   │   ├── pipeline.rs     # the per-request backend pipeline + failover retry + PD handoff
│   │   ├── kv.rs           # KV save/meta side effects, save-skip rules, LRU prune
│   │   ├── logging.rs      # PipelineLog / PerfInner, pending-request record, middlewares
│   │   ├── controls.rs     # the operator control endpoints (/_control/...)
│   │   ├── dashboard.rs    # the dashboard routes + live ProxyStatus capture
│   │   ├── sse.rs          # SSE response builders, completion <-> SSE conversions
│   │   └── respond.rs      # shared response helpers (JSON error, raw bytes, short16)
│   ├── config/             # Config + Cli: env vars, CLI flags, defaults, precedence
│   │   ├── mod.rs          # docs, DEFAULT_* constants, re-exports
│   │   ├── types.rs        # Config/Cli structs, policy enums, BackendConf
│   │   ├── core.rs         # Config::new/with_*/validate_backends/accessors
│   │   ├── env.rs          # from_env/from_env_map + typed env readers
│   │   ├── cli.rs          # Cli::from_args/parse/usage/merged_env
│   │   ├── specs.rs        # plugin_specs (legacy PREFILTER_*/REQUEST_LOG* synthesis)
│   │   └── tests.rs        # the config unit tests (catalog: 01-configuration.md)
│   ├── hashing/            # cache key, block hashes, LCP, meta files, pruning
│   │   ├── mod.rs          # re-exports (the `hashing::` API is unchanged)
│   │   ├── text.rs         # prefix, words, block hashes, LCP, similarity
│   │   ├── names.rs        # KV/meta basenames, sanitization, locate, remove
│   │   ├── meta.rs         # Meta + meta-file lifecycle (write/prune/pin/clean)
│   │   ├── candidates.rs   # restore-candidate selection
│   │   └── tests.rs        # the hashing unit tests (catalog: 03-hashing.md)
│   ├── slot_manager/       # slot pool, routing policy, circuit breaker, drain, save
│   │   ├── mod.rs          # the slot manager implementation
│   │   └── tests.rs        # the slot manager unit tests (catalog: 06-slot-management.md)
│   ├── coalesce.rs         # single-flight coalescing of concurrent same-key requests
│   ├── meta_store.rs       # in-memory write-through mirror of META_DIR
│   ├── kv_cleanup.rs       # periodic chain-depth + LRU meta/KV cleanup
│   ├── kv_file_lock.rs     # per-basename lock serializing KV save/restore wire calls
│   ├── procsample.rs       # /proc sampling (CPU, disk I/O, RSS) for the request log
│   └── mock_backend.rs     # in-process mock llama.cpp server (tests + examples)
├── plugins/                # the lpcache-plugins crate (the adapter library)
│   └── src/
│       ├── lib.rs          # re-exports the api + registry
│       ├── api.rs          # the seven adapter traits + shared types
│       ├── registry.rs     # PluginSpec, PluginFactory, Registry, loaders
│       └── builtin/        # keyword, chain, result_cache, qwen_guard, llama,
│                           # request_log, payload_log, accounting, dashboard
├── configurator/           # the lpcache-config crate (CLI + web config builder)
├── tests/                  # integration tests (api/ — themed e2e modules, client.rs) against MockLlama
├── examples/               # mock_llama.rs (local mock server), load_test.rs
├── test-cases/             # the regression-suite catalog (one page per suite)
└── docs/                   # this documentation
```

Key relationships:

- **`lpcache`** (the binary + lib) is the **proxy core** — KV-cache-aware
  routing, slot management, coalescing, backend failover. It is
  backend- and policy-agnostic: it holds `Arc<dyn Prefilter>`,
  `Arc<dyn LlamaBackend>`, etc., but never hard-codes their behaviour.
- **`lpcache-plugins`** holds **all adapter functionality** behind seven
  small traits and a name-based registry. The `lpcache` binary instantiates
  adapters from JSON configuration at startup.
- **`lpcache-config`** (the `configurator` crate) is a separate tool that
  builds, validates and exports the configuration — it does not run the proxy.

Dependency graph (each arrow points at the crate it depends on):

```text
  lpcache-config  ───▶  lpcache  ───▶  lpcache-plugins
  (bin: configurator)   (bin + lib)        (lib)
```

`lpcache-config` pulls in `lpcache-plugins` transitively through `lpcache`; it
only depends on `lpcache` directly.

---

## 2. Getting started

### 2.1 Prerequisites

- **Rust (stable)** — a recent stable toolchain via `rustup`; `cargo` in
  `PATH`.
- For a live run, a **llama.cpp** `llama-server` build with slot save/restore
  support (the `--slot-save-path` flag and the
  `POST /slots/{id}?action=save|restore` endpoint). For development and
  testing, **none** — the in-process `MockLlama` covers the whole suite.

### 2.2 Build

```sh
cargo build --release          # binary: target/release/lpcache
lpcache --help                 # embedded CLI help
lpcache --version              # version (from Cargo.toml)
```

### 2.3 The quality gate

CI-style checks, expected to pass clean:

```sh
cargo fmt --check
cargo clippy --all-targets     # expected: 0 warnings
cargo test --workspace         # full regression suite (~4 s)
```

### 2.4 Run without a model (mock backend)

The `mock_llama` example serves an in-process mock llama.cpp server, and
`src/mock_backend.rs` (`MockLlama`) is the same thing for the test suite. To
smoke-test the proxy end-to-end with no GPU or model:

```sh
# terminal 1: a mock llama.cpp backend
cargo run --example mock_llama

# terminal 2: the proxy in front of it
BACKENDS='[{"url":"http://127.0.0.1:8080","n_slots":2,"slot_save_path":"/tmp/kv"}]' \
  META_DIR=/tmp/kv_meta PORT=8081 \
  target/release/lpcache
```

(See the [Setup Guide](setup-guide.md) for the full matrix of real-backend
flags.)

### 2.5 Running tests

```sh
cargo test --workspace        # full regression suite (unit + integration + doctest)
cargo test --lib              # lpcache unit tests only
cargo test -p lpcache-plugins # plugin library unit tests
cargo test --test api         # API integration tests (proxy ↔ MockLlama)
cargo test --test client      # backend client HTTP-behaviour tests
cargo test <name-substring>   # a single test by name filter
```

Integration tests start `MockLlama` on free localhost ports, so the suite
needs no real `llama-server`, model files, or network access. A handful of
client-disconnect tests serve the router on a **real** local TCP port (a
connection drop is only observable over a real socket).

For live end-to-end runs against a **real** `llama-server` + model
(CPU-only by default), use the committed harness in
[`tests/live/`](../tests/live/README.md): `start-server.sh` /
`start-proxy.sh` bring the stack up, `regression.sh`, `coalesce.py` and
`loadtest.py` verify identity, the prefilter chain, result-cache
hit/bypass, KV-save filename sanitization, streaming saves, pin/unpin,
the request-log/payload-log/accounting artifacts, dashboard counters,
drain/resume, the `qwen_guard` verdict path, coalescing and throughput,
and `stop.sh --purge` tears it down. A recorded scale run:
[PLUGINS.md §6.8](../PLUGINS.md#68-scale-run-on-cpu-lpcache-0150).

### 2.6 Smoke-test a running proxy

After §2.4 (mock backend + proxy running), verify the proxy from your language
of choice before trusting a change. Each snippet does one non-streaming
request and prints the status; a `200` with a `choices` array means the whole
path (parse → key → slot → backend → response) works. For **streaming** and the
**operator** endpoints in every language, see
[API Specification §11](api-spec.md#11-client-examples).

**Bash**

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8081/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama.cpp","messages":[{"role":"user","content":"Hello"}]}'
```

**Python**

```python
import requests
r = requests.post("http://127.0.0.1:8081/v1/chat/completions",
    json={"model": "llama.cpp", "messages": [{"role": "user", "content": "Hello"}]},
    timeout=300)
print(r.status_code, r.json()["choices"][0]["message"]["content"])
```

**Node.js** (Node 18+, `node smoke.mjs`)

```js
const r = await fetch("http://127.0.0.1:8081/v1/chat/completions", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ model: "llama.cpp", messages: [{ role: "user", content: "Hello" }] }),
});
console.log(r.status, (await r.json()).choices[0].message.content);
```

**JavaScript** (browser — must be same-origin; see the CORS note in the API spec)

```js
const r = await fetch("http://127.0.0.1:8081/v1/chat/completions", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ model: "llama.cpp", messages: [{ role: "user", content: "Hello" }] }),
});
console.log(r.status, (await r.json()).choices[0].message.content);
```

**Java** (JDK 11+)

```java
var r = java.net.http.HttpClient.newHttpClient().send(
    java.net.http.HttpRequest.newBuilder(
        java.net.URI.create("http://127.0.0.1:8081/v1/chat/completions"))
        .header("Content-Type", "application/json")
        .POST(java.net.http.HttpRequest.BodyPublishers.ofString(
            "{\"model\":\"llama.cpp\",\"messages\":[{\"role\":\"user\",\"content\":\"Hello\"}]}"))
        .build(),
    java.net.http.HttpResponse.BodyHandlers.ofString());
System.out.println(r.statusCode());
```

**C#** (.NET 8+)

```csharp
using var http = new HttpClient { BaseAddress = new Uri("http://127.0.0.1:8081") };
var r = await http.PostAsJsonAsync("/v1/chat/completions",
    new { model = "llama.cpp", messages = new[] { new { role = "user", content = "Hello" } } });
Console.WriteLine((int)r.StatusCode);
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
---

## 3. Architecture walkthrough

The [Architecture](architecture.md) doc covers the design goals in depth.
This is the code-level map for a contributor.

### 3.1 The request pipeline

A `POST /v1/chat/completions` flows through the `app` module as follows (the
numbered **hooks** are where a loaded plugin acts — see §5):

```
client ─▶ request-log + dashboard middleware         (app/logging.rs: request_log_middleware)
       ─▶ PayloadLogger.log_payload(raw, headers)    (H: as the payload arrives)
       ─▶ parse body, compute KV cache key           (app/chat.rs: chat)
       ─▶ (1) PREFILTER chain                        (Prefilter::check)
             Accept → continue · Reject → 4xx · Serve → cached result (STOP)
       ─▶ coalescing (coalesce.rs: SingleFlight)     leader / follower
       ─▶ slot acquisition (slot_manager/)           breaker + cross-backend retry
       ─▶ (PD) prefill task when PD_DISAGGREGATION  (app/pipeline.rs: run_pd_prefill)
             bounded chat + KV save on a role-pool slot; any failure
             degrades to the fused path (lpcache-pd-mode=fallback)
       ─▶ KV restore (hashing/: LCP candidate)       big requests only
       ─▶ (2) LlamaBackend chat (stream or JSON)
       ─▶ (3) ResultStore.store(model_id, key, 200, body)
       ─▶ KV save + meta write (hashing/ + meta_store.rs)    big requests
       ─▶ response
       ─▶ (4) RequestLogger.log(record) + Dashboard.record(record)
```

The prefilter is the most powerful hook: because it runs **before**
coalescing and slot acquisition, a `Reject` or `Serve` means the request
**never acquires a slot, never restores/saves KV cache, never writes a meta
file, and never leads or joins a coalesced group**.

### 3.2 Module responsibilities

| Module | Owns |
|---|---|
| `app/` | The axum `Router` and handlers, split into focused modules: `chat.rs` (the OpenAI handlers + coalescing orchestration), `pipeline.rs` (the request pipeline + failover retry + PD handoff), `kv.rs` (the KV save/meta side effects + save-skip rules + prune), `logging.rs` (the `PipelineLog` / `PerfInner` cells, `PendingRequestLog` — writes the XLF record from `Drop` when the response body finishes — and the `request_log_middleware` / identity middleware), `controls.rs` (the `/_control/*` routes), `dashboard.rs` (the dashboard routes + the live-status capture), `sse.rs` / `respond.rs` (the response + SSE helpers); `mod.rs` owns `AppState` (the shared state, Python's `app.state`) and the route mounting. |
| `config/` | `Config` (all resolved settings), `Cli` (arg parsing), env-var / CLI / default precedence, `validate_backends` (the all-or-nothing model-routing check), `plugin_specs` (synthesising legacy `PREFILTER_*`/`REQUEST_LOG*` into specs) — split into `types` / `core` / `env` / `cli` / `specs` (+ `tests`), re-exported unchanged from `mod.rs`. |
| `hashing/` | `raw_prefix`, `words_from_text`, `block_hashes_from_text`, the cache key, LCP (`find_best_restore_candidate_metas`), meta read/write/prune (`write_meta_meta`, `prune_meta`, `clean_corrupt_meta`), the `Meta` struct — split into `text` / `names` / `meta` / `candidates` (+ `tests`), re-exported unchanged from `mod.rs`. |
| `slot_manager/` | The slot pool with per-slot locks; the routing policy (`key_affinity` default, `lru`); the per-backend circuit breaker (escalating cooldown, 1 s probe); `drain`/`resume`; `save_after` (with retries) and `restore_slot` orchestration; the per-slot `last_kv` belief; the PD task pools (`acquire_pd`: role- and `kv_cache`-filtered prefill/decode picks with per-pool fail-open); save/restore wire calls serialized per KV basename via `kv_file_lock` — the 52 unit tests live in `tests.rs`. |
| `coalesce.rs` | `SingleFlight` — groups concurrent same-key requests into a `Flight`; the leader runs the pipeline and the followers share its `SharedOutcome`. |
| `meta_store.rs` | `MetaStore` — the in-memory write-through mirror of `META_DIR`; restore-candidate selection reads it; `live()` tags slots with the key they run; `pinned_keys()` / `keys()` back the dashboard's pin UI. |
| `kv_cleanup.rs` | The periodic cleanup round (chain-depth eviction + `META_MAX` LRU re-enforcement), run on the blocking pool, lock-free with the request path. |
| `kv_file_lock.rs` | `KvFileLocks` — per-basename locks held across the `action=save`/`action=restore` wire calls: backends sharing a save dir must never touch the same KV file concurrently (llama.cpp rewrites state files non-atomically; a loader reading mid-rewrite aborts the backend — the PD crash). |
| `procsample.rs` | `/proc` (and platform-equivalent) sampling of CPU ms, disk bytes read/written, RSS and peak RSS, for the request log's `lpcache-*` resource fields. |
| `mock_backend.rs` | `MockLlama` — an in-process llama.cpp mock that records every chat body/query, restore and save; used by the integration tests and the `mock_llama` example. |

### 3.3 Concurrency & lifecycle

```text
  ┌────────────────────── async worker threads (tokio) ─────────────────────┐
  │  request path: parse → prefilter → coalesce → slot → dispatch           │
  │                                   └─ SSE pump (background reader)       │
  └───────────────┬─────────────────────────────────────┬───────────────────┘
                  │ spawn_blocking                      │ spawn (one task each)
                  ▼                                     ▼
  ┌────────────────────────────────────┐   ┌──────────────────────────────────┐
  │ blocking pool                      │   │ background loops (process-life)  │
  │  disk I/O (save / restore / meta)  │   │  • backend recovery probe (1 s)  │
  │  /proc sampling                    │   │  • KV + meta cleanup (interval)  │
  │  result store read / write         │   └──────────────────────────────────┘
  └────────────────────────────────────┘
```

The binary (`main.rs`) builds the `AppState`, then `axum::serve`s the router
with a graceful shutdown on `Ctrl-C`. Two background tasks run for the
process lifetime:

- **Backend recovery probe** — every 1 s, backends in failure cooldown are
  checked via `GET /v1/models`; a live answer clears the cooldown so the
  backend re-joins immediately.
- **Periodic KV + meta cleanup** — every `KV_CLEANUP_INTERVAL_SECS` (default
  60 s; `0` = disabled), a round runs **on the blocking pool** (never an
  async worker thread), then the `MetaStore` is re-synced from disk (the disk
  remains the source of truth). A failed round is logged and the loop
  continues.

Other concurrency rules worth knowing when changing the hot path:

- All disk I/O (meta writes, pruning, payload logging, startup scan) runs on
  the **blocking pool** (`spawn_blocking`), never on an async worker thread.
- A streaming request is pumped by a **background reader** through a bounded
  channel (`STREAM_QUEUE_SIZE`); its "finally" always saves + writes meta +
  releases the slot, and a client disconnect aborts the upstream request
  before the cleanup.
- The request log writes its record from `PendingRequestLog::drop` — the
  record rides along in the response body's stream state and is dropped
  exactly when the body finishes (or the client goes away). Logging failures
  are swallowed: observability never breaks request serving.
- Every `action=save` / `action=restore` wire call holds a **per-basename
  lock** (`kv_file_lock`): backends sharing a save dir must never touch the
  same KV file concurrently (llama.cpp rewrites state files non-atomically;
  a loader reading mid-rewrite aborts the backend). The lock is always the
  innermost one — taken after the slot permit, nothing acquired under it.

---

## 4. Configuration & CLI

Every tunable is an **env var or CLI flag** with built-in defaults; precedence
is **CLI > env > default**. The full reference (every variable, flag, default
and meaning, including the legacy `PREFILTER_*`/`REQUEST_LOG*` variables) is
in [PARAMETERS.md](../PARAMETERS.md). The proxy also ships the summary as
embedded help: `lpcache --help`.

`config/` is where configuration lives. To **add a new parameter**, mirror
an existing one across these places:

1. A field on `Config` (with its default) and on `Cli` (the flag).
2. The env-var read in `Config::from_env_map` (`env.rs`) and the flag read in
   `Config::from_cli` (CLI > env > default).
3. The `Cli::usage()` help text (so `lpcache --help` documents it).
4. A unit test in `config/tests.rs` (see `test-cases/01-configuration.md`) covering
   the default, the env path, the CLI-override path, and an invalid value
   falling back to the default.
5. [PARAMETERS.md](../PARAMETERS.md) (and the README config table if it is a
   headline setting).

Parsing rules to preserve: both `--flag value` and `--flag=value` are accepted
(the `=` form splits on the first `=` only); unknown flags and flags with a
missing value are **errors**; invalid numeric/boolean values log a warning and
fall back to the default; booleans accept `1/true/yes/on` and `0/false/no/off`
(case-insensitive).

`BACKENDS` is a JSON array of backend objects; each entry's optional
`slot_save_path`, `kv_cache`, `model_id` and `role` fields are per-backend.
`model_id` is **all-or-nothing** — `Config::validate_backends` rejects a mixed
set as a startup error (it names the offending entries); `role`
(`prefill`/`decode`/`both`, default `both`) tags the backend for the PD task
pools (`PD_DISAGGREGATION`) — a `kv_cache: false` backend joins neither pool
and a `decode` + `kv_cache: false` combination is a startup error.

---

## 5. The plugin system

All adapter functionality lives in the **`lpcache-plugins`** crate
(`plugins/`), behind seven small, object-safe traits used behind
`Arc<dyn …>` in the proxy's `AppState`. The `lpcache` binary **hard-codes
none** of the adapters — it instantiates them from JSON configuration at
startup through a name-based **registry**. Which plugins run is decided
entirely by configuration, not by compile-time wiring — so a custom plugin
crate can register a new name and become loadable from configuration like any
built-in.

The seven adapter kinds (from [plugins/src/api.rs](../plugins/src/api.rs)):

| Adapter trait | Role | Consulted when | Built-in plugin(s) |
|---|---|---|---|
| `Prefilter` | Request prefilter short-circuit | **Before** slot acquisition, KV restore/save, backend dispatch, and coalescing | `keyword`, `qwen_guard`, `result_cache`, `chain` |
| `ResultStore` | Persist fresh non-streaming backend results | After every successful non-streaming backend call | `result_cache` (its backing cache) |
| `PostCleanup` | Post-serve cleanup of a cache entry | After a cached result has been read | `result_cache` (`remove_after_serve`) |
| `LlamaBackend` | One llama.cpp backend client (chat, slot save/restore, model id) | During slot acquisition and dispatch | `llama` (auto, one per backend) |
| `RequestLogger` | One W3C-XLF record per finished request | When each response completes (success/error/reject/disconnect) | `request_log` |
| `PayloadLogger` | One raw-payload file plus a paired `.headers` file per chat request | As each payload arrives — before parsing, prefiltering or backend dispatch | `payload_log` |
| `Dashboard` | Real-time statistics web page + JSON stats | Page/stats route polls; one record fed per finished request | `dashboard` |

### 5.1 The registry

From [plugins/src/registry.rs](../plugins/src/registry.rs):

- **`PluginSpec`** — one entry of the `PLUGINS` config: `{ "name": …,
  "params": {…} }` (a JSON object with a `name` registry key and a `params`
  object; `params` defaults to `{}`).
- **`PluginFactory`** — a trait with one method per adapter kind
  (`create_prefilter`, `create_backend`, `create_request_logger`,
  `create_payload_logger`, `create_dashboard`). A factory implements only the
  kind(s) it provides and returns `Ok(None)` for the rest. Invalid parameters
  must be reported as `PluginError::BadParams` (naming the plugin).
- **`Registry`** — a `name → PluginFactory` map. `Registry::with_builtins()`
  registers the built-ins into a private registry; `global()` /
  `ensure_builtin()` register them into the process-wide registry the
  `lpcache` binary uses.
- **Loaders** — `load_prefilters(registry, specs)`,
  `load_request_loggers(registry, specs)`, `load_payload_loggers(registry,
  specs)`, `load_dashboard(registry, specs)`.

```text
  PLUGINS (env) / --plugins (flag)        a JSON array of specs
        │
        ▼
  [ PluginSpec { name, params } ]          × n
        │  each spec looked up by `name`
        ▼
  Registry   (name → PluginFactory)
        │
        ▼
  PluginFactory.create_<kind>(&params)   →  Ok(Some(Arc<dyn …>))  /  Ok(None)
        │
        ▼
  load_<kind>(registry, specs)   →   loaded instance(s)   →   AppState
```

Loading rules (a bad spec is a **startup error** that names the offending
entry):

| Adapter | Count | Rules |
|---|---|---|
| prefilter | 0..n | Chained **in list order**; the first non-`Accept` decision wins. Specs for other kinds are skipped; an unknown name is an error. |
| request logger | 0..1 | First spec providing a logger; a second is an error. |
| payload logger | 0..1 | First spec providing a payload logger; a second is an error. |
| dashboard | 0..1 | At most one; a second is an error. |
| `llama` backend | 1 per backend | **Not selected via `PLUGINS`.** One is created per `BACKENDS`/`LLAMA_URL` entry from the backend URL + `LLAMA_API_KEY` + `REQUEST_TIMEOUT`. |

`PLUGINS` (env var) / `--plugins` (CLI flag) is a JSON **array** of specs.
`PLUGINS` takes precedence over the legacy `PREFILTER_*`/`REQUEST_LOG*`
variables (see [PLUGINS.md §2](../PLUGINS.md) for the synthesis rules).

### 5.2 The prefilter contract

`Prefilter::check(&PrefilterRequest) -> PrefilterDecision`. The proxy hands
the plugin a snapshot taken *after* body parsing and cache-key computation,
*before* any slot/backend work. The `PrefilterRequest` fields:

| Field | Meaning |
|---|---|
| `body` | The full parsed request body (JSON object) |
| `messages` | The `messages` array (`[]` when absent) |
| `model` | The model the client asked for (the proxy model id when absent) |
| `backend_model_id` | The backend model id used in the cache key |
| `stream` | `true` when the client asked for a streamed response |
| `key` | The request's KV cache key (sha256 hex) |
| `n_words` | Total word count of the concatenated message contents |
| `is_big` | `true` when `n_words > BIG_THRESHOLD_WORDS` |
| `headers` | The request's HTTP headers as `(lowercased name, value)` pairs |

The decision is `Accept` (normal pipeline), `Reject { status, message }`
(immediate JSON error), or `Serve { status, body }` (immediate cached result).
A prefilter backed by a `ResultStore` returns it from `Prefilter::result_store`
so the proxy persists fresh non-streaming backend results there.

---

## 6. Writing a custom plugin

A plugin crate depends on `lpcache-plugins`, implements the relevant
[api](../plugins/src/api.rs) trait(s) and a `PluginFactory`, and registers
itself under a name. Once registered, it is loadable from configuration like
any built-in. The worked examples in
[PLUGINS.md §4](../PLUGINS.md) are the authoritative reference; this is the
shape.

### 6.1 Example: a prefilter that rejects long prompts

```rust
use async_trait::async_trait;
use lpcache_plugins::{Prefilter, PrefilterDecision, PrefilterRequest};
use lpcache_plugins::registry::{global, PluginError, PluginFactory};
use serde_json::Value;
use std::sync::Arc;

struct LongPromptGuard { max_words: usize }

#[async_trait]
impl Prefilter for LongPromptGuard {
    fn name(&self) -> &str { "long_prompt_guard" }

    async fn check(&self, req: &PrefilterRequest) -> PrefilterDecision {
        if req.n_words > self.max_words {
            return PrefilterDecision::Reject {
                status: 413,
                message: format!("prompt too long ({} words)", req.n_words),
            };
        }
        PrefilterDecision::Accept
    }
}

struct LongPromptGuardFactory;

impl PluginFactory for LongPromptGuardFactory {
    fn create_prefilter(&self, params: &Value)
        -> Result<Option<Arc<dyn Prefilter>>, PluginError> {
        let max_words = params
            .get("max_words")
            .and_then(Value::as_u64)
            .unwrap_or(1000) as usize;
        Ok(Some(Arc::new(LongPromptGuard { max_words })))
    }
}

/// Register the factory under a name. Call this before the proxy loads its
/// plugin specs (e.g. in `main` before the plugin loaders run).
pub fn register() {
    global().register("long_prompt_guard", Arc::new(LongPromptGuardFactory));
}
```

Then load it from configuration:

```json
[{ "name": "long_prompt_guard", "params": { "max_words": 5000 } }]
```

Notes that apply to **every** adapter:

- Implementations must be `Send + Sync` — they are shared across all requests
  behind an `Arc`.
- A factory returns `Ok(None)` for adapter kinds it does not provide (the
  trait defaults already do this), and reports bad parameters as
  `PluginError::BadParams` (naming the plugin) so a config typo is a startup
  error, not a runtime surprise.
- Side-channel adapters (`RequestLogger`, `PayloadLogger`, `Dashboard`,
  `ResultStore`) **swallow their own failures** — log and return `Err`, never
  panic; a logging/cache failure must not break request serving.
- Register into the **global** registry (`Registry::global()` /
  `ensure_builtin()`) for the `lpcache` binary, or into a **private**
  `Registry::with_builtins()` for embedded use (§7).

---

## 7. Using lpcache as a library (embedded)

Both the proxy core (`lpcache`) and the adapter library (`lpcache-plugins`)
are published as libraries. To embed them (e.g. behind your own router, or in
a test) instead of running the `lpcache` binary:

- **Adapter library only** — depend on `lpcache-plugins`, build a private
  `Registry::with_builtins()`, register any custom factories into it, and use
  the loaders (`load_prefilters`, `load_request_loggers`, …) with your own
  `PluginSpec` list. This is exactly how the integration tests exercise the
  production plugin path (see `tests/api/`).
- **Full proxy** — depend on `lpcache`, build a `Config` (`Config::from_env`
  / `Config::from_cli` / the `with_*` test constructors), construct an
  `AppState` (config, backend clients, `SlotManager`, `SingleFlight`, the
  loaded plugins, a `MetaStore`), and call `lpcache::app::router(state)` to
  get an axum `Router` to `axum::serve`. `main.rs` is the reference for the
  exact construction order (backend clients are created per `BACKENDS` entry
  through the built-in `llama` plugin factory).

`lpcache::mock_backend::MockLlama` is available for driving the proxy without
a real backend.

---

## 8. Testing conventions

The full regression suite is catalogued in
[test-cases/](../test-cases/README.md) — every entry maps 1:1 to a test
function. Layering (simplest to most integration-heavy):

- **Pure functions** — `hashing` (cache key, blocks, LCP, meta, pruning).
- **Components** — `config`, `coalesce`, `kv_file_lock`, `slot_manager`,
  the plugin registry, the built-in plugins.
- **End-to-end** — `tests/api/` (the real axum router in front of
  `MockLlama`) and `tests/client.rs` (backend client HTTP behaviour).
- **Live** (opt-in, not part of `cargo test`) — `tests/live/`: the harness
  scripts (see §2.5), run against a real `llama-server` + model.

Conventions to follow when adding tests:

- **Unit tests** live in a `#[cfg(test)] mod tests` block in the source file
  and use in-memory fixtures (`tempfile`, a `Registry::with_builtins()`, a
  hand-built `Config` or `AppState`).
- **Integration tests** under `tests/api/` build `AppState` in front of
  `MockLlama` through the `make_state*` fixture family in
  `tests/api/main.rs` (there is a builder for
  almost every feature combination — coalescing, stream queue size, prefilter,
  result cache, save dirs, request log, dashboard, multi-model, payload log).
  Reuse or extend an existing fixture rather than building state by hand.
- Client-disconnect behaviour needs a **real TCP connection** — those tests
  use the `ServedProxy` helper to serve the router on a real local port.
- Name tests after the behaviour they assert (the name is the `cargo test`
  filter and is catalogued in `test-cases/`). When you add a test, add its
  row to the matching `test-cases/NN-*.md` page (exact filter, kind, source
  line, what it verifies, expected result) and update the suite's test count
  and coverage map.

The suite must pass clean under `cargo test --workspace` and
`cargo clippy --all-targets` (0 warnings).

---

## 9. Code conventions & contributing checklist

- **Rust 2024, idiomatic.** `cargo fmt` formatting; `cargo clippy` clean.
  `tracing` for logging (structured `key=value` fields — the log lines are the
  primary operational signal; keep them informative, e.g.
  `tracing::info!("kv_saved g={g} key={} ok={}", …)`).
- **Never block an async worker thread.** Disk I/O and `/proc` reads run on
  the blocking pool (`spawn_blocking`); the request path stays async.
- **Never break serving.** Every observability/adapter side-channel (logging,
  result store, dashboard, payload log) swallows its own failures. A cache
  miss or a restore failure **degrades to the un-cached path**, never to an
  error.
- **Disk is the source of truth** for the KV cache and meta files; the
  in-memory `MetaStore` is a write-through mirror that is re-synced from disk
  after each cleanup round.
- **Document as you go.** Module-level `//!` doc comments explain each module's
  contract (the `src/*.rs` headers are the code-level spec); keep them current
  with the behaviour.
- **Prefer configuration over code** for anything a deployer might tune; add
  it through the §4 checklist so it is consistent everywhere.

**Checklist for a change:**

1. `cargo fmt` and `cargo clippy --all-targets` clean.
2. `cargo test --workspace` passes; new behaviour is covered by a test named
   after it.
3. `test-cases/` catalog updated (new rows + counts) when tests are added.
4. [PARAMETERS.md](../PARAMETERS.md) / [PLUGINS.md](../PLUGINS.md) /
   [API Specification](api-spec.md) / README updated when a setting, plugin
   or endpoint changes.
5. `lpcache --help` output accurate for any new/changed flag.

