# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- The built-in **`accounting`** plugin: one compact JSONL usage record per
  finished request (`ACCOUNTING_DIR` / `--accounting-dir`, bounded
  non-blocking hand-off via `ACCOUNTING_QUEUE_SIZE` /
  `--accounting-queue-size`, daily `{dir}/accounting-YYYY-MM-DD.jsonl`
  spool files) and the new **`lpcache-accountant`** workspace crate /
  binary that consumes the spool out of process (`ingest` one-shot,
  `tail` daemon, `report` in json/csv/markdown with `--since` day
  filtering) and maintains the cumulative aggregate snapshot. The spool
  record carries the full per-request field set the dashboard's
  recent-requests view shows — KV restore diagnostics (`restored`,
  `restore_call`, `restore_ms`, `save_ms`, `restore_candidate`,
  `lcp_ratio`, `save_sim`), the PD fields (`prefill_slot`, `pd_mode`,
  `kv_transfer_ms`), the generation rate (`gen_tps`) and the proxy
  process's per-request resource samples (`cpu_ms`, `disk_read_bytes`,
  `disk_write_bytes`, `ram_bytes`, `peak_ram_bytes`) — and the
  accountant aggregates the KV-restore outcomes, PD-mode mix, gen-rate
  percentiles and resource usage per model (json/csv/markdown reports).
  The configurator's plugin schema accepts `accounting` specs (singleton).
- The accountant's optional **SQLite / Turso sink**: `ingest`/`tail`
  accept `--db TARGET` (a local file path, or a `libsql://` / `https://`
  Turso URL with `--db-token` / `$LIBSQL_AUTH_TOKEN`) to upsert the
  cumulative aggregates into queryable `model_stats` / `day_stats` /
  `accountant_meta` tables — whole-row upserts mirroring the JSON
  snapshot, schema versioned via `accountant_meta`.
- GitHub Actions CI workflow (`.github/workflows/ci.yml`): clippy
  (`--workspace --all-targets -- -D warnings`) and the full test suite
  (`cargo test --workspace`) on every push and pull request — no rustfmt
  gate (the tree is not rustfmt-formatted and the repo carries no
  `rustfmt.toml`).
- **Caller identity management** (opt-in, `LPCACHE_IDENTITY_FILE` /
  `--identity-file`): requests are authenticated against a JSON file of
  **pre-hashed** API keys (`Authorization: Bearer <key>`; the lookup is
  one sha256 + one hashmap probe per request — never blocking, raw keys
  never stored). A second middleware gates every route except the
  trusted-network `/_control/` operator routes and the dashboard's own
  routes (401 `missing_api_key` / `invalid_api_key`); the tenant (id +
  tags) is attached for attribution and flows into the request log /
  dashboard / accounting records. Tenants are managed at runtime through
  `/_control/identity/list|reload|add|remove` (add accepts raw or
  pre-hashed keys, all-or-nothing; reload/add/remove persist the file off
  the async workers — revocation without a restart).
  `LPCACHE_IDENTITY_IMPORT_FILE` / `--identity-import-file` bootstraps
  the file from raw or pre-hashed entries (merged + persisted at
  startup). Full endpoint reference: [API Specification
  §6](docs/api-spec.md#6-caller-identity-optional).
- A committed **live-regression harness** (`tests/live/`): reproducible
  end-to-end runs against a real **fleet** of `llama-server` instances
  (4 by default — `start-server.sh` starts them on consecutive ports
  sharing one KV dir and geometry; `start-proxy.sh` fronts them via the
  proxy's `BACKENDS` JSON, falling back to the single `LLAMA_URL` backend)
  + model (CPU-only by default) — full built-in plugin
  stack + two **ephemeral** identity tenants + coalescing; raw tenant keys
  are generated per run and stay in the gitignored artifacts dir, the
  identity file carries pre-hashed keys only), `regression.sh` (identity
  401/200, dashboard incl. a fleet-all-up check, keyword 400, result_cache
  miss→hit, big-request filename sanitization, pin/unpin +
  key-validation negatives, whole-fleet drain/resume),
  `coalesce.py` (slow-leader/follower proof via the dashboard counters),
  `loadtest.py` (parameterized threaded load test, stdlib only) and
  `kv_loadtest.py` (KV-cache save/restore load test: a four-phase
  concurrent workload — cold big saves, self-restore repeats,
  prefix-candidate restores with save and with similarity-save-skip —
  gated on HTTP 200s, set-diff accounting of new KV/meta file names,
  dashboard counters and per-phase XLF restore fields against the real
  backend).
  Usage: [`tests/live/README.md`](tests/live/README.md).
- `tests/live/pd_test.sh` — a self-contained **PD-disaggregation live
  check**: it spawns a second real `llama-server` (the decode-role backend,
  sharing the harness KV dir for the save/restore handoff) plus three
  PD-configured `lpcache` instances and reaps them on exit — disagg
  (prefill→decode handoff: XLF `pd-mode=pd` / `prefill-slot` /
  `kv-transfer-ms`, decode-pool routing, the decode's own-key wire restore,
  SSE streaming through the decode task), fused (legacy equivalence) and
  sticky (in-place, `role=both` fleet) segments. Closes the two mock-only
  PD E2E catalog cases against real backends. Usage:
  [`tests/live/README.md`](tests/live/README.md).

### Changed

- The dashboard page markup moved out of `plugins/src/builtin/dashboard.rs`
  into `plugins/src/builtin/dashboard.html`, embedded at compile time with
  `include_str!` — the served page stays self-contained (no runtime file
  lookup, no external assets) and the HTML is now maintained as a plain file
  (editor syntax highlighting, formatting and diffs).
- **Filesystem-safe cache filenames**: the model prefix of every derived
  cache filename — the KV basename, the meta basename and the
  result-cache entry name — now passes through
  `hashing::sanitize_model_prefix` (lowercase; every character outside
  `[a-z0-9._-]` → `_`; dot runs collapse), so a backend reporting its
  model id as a full path (the default llama-server launch without
  `--alias`) still yields filenames llama-server accepts instead of
  `400 Invalid filename` (the cache key is unchanged — it is computed
  over the raw id). Related hardening: the mock backend enforces
  llama-server's `fs_validate_filename` rules on `action=save|restore`
  filenames (400 `Invalid filename`, mirroring the real server);
  `POST /_control/meta/pin|unpin` rejects any key that is not exactly 64
  lowercase hex characters before it touches disk; the `payload_log`
  filename's key fragment is filtered to `[A-Za-z0-9._-]`.
- Docs: `PLUGINS.md` §6 records the 0.15.0 CPU-only 500-request scale run
  (§6.8, reproduced by the new `tests/live/` harness); the developer guide
  points at it.

### Fixed

- `lpcache-accountant`: removed a redundant `.map(|s| s)` in `consume`
  (`clippy::map_identity`), so `cargo clippy --workspace --all-targets --
  -D warnings` passes clean again (the CI workflow above gates on it).
- `POST /_control/meta/pin|unpin` key validation now enforces the
  documented **lowercase** hex form: a 64-char key containing `A`–`F`
  previously passed the shape check and reached the disk lookup (a 404);
  it is now a 400 like every other malformed key.

## [0.14.0] - 2026-12-08

### Added

- Initial KV prefill/decode disaggregation: role-tagged backends, prefill →
  decode KV transfer, fused fallback, and the `lpcache-pd-mode`,
  `lpcache-kv-transfer-ms` and `lpcache-prefill-slot` request-log fields.
- Per-KV-file lock serialising save/restore wire calls (fixes concurrent
  write corruption on the same KV basename).
- `lpcache-config` interactive configurator (wizard, web UI, env/CLI/systemd/
  docker exporters) wired into the build and release pipeline.
- API specification and developer guide.

## [0.13.0] - 2026-12-01

### Added

- KV-cache pinning in the dashboard (pinned metas survive LRU pruning).
- `SKIP_SAVE_ON_SELF_RESTORE`: skips the post-request KV save + meta write
  when a big request restored its own key.

### Changed

- Use cases, architecture docs and dashboard screenshots refreshed.

## [0.12.0] - 2026-11-25

### Added

- Backend routing by model id (multi-backend pools with per-backend model
  ids, `/v1/models` advertisement, `404` for unknown models).
- KV restore/save duration statistics in the dashboard and request log.

## [0.11.0] - 2026-11-20

### Added

- Dashboard bar/line chart toggle; Recent Request list shows Backend/slot;
  restored-key matching ratio and restore-candidate key fields.
- P50/P95 statistics on the throughput and resources dashboards.

## [0.10.0] - 2026-11-17

### Added

- New request routing mechanism (slot tiers), with documentation.
- Request-log and dashboard memory metrics (bytes shown as MB).

### Fixed

- Two live hangs: slots are now marked used so the free-tier walk cannot
  stall.

## [0.9.0] - 2026-11-11

### Added

- Dashboard resource metrics (CPU/disk).
- First configurator utility, with docs; web plugin-editor fix and plugin
  parameter validation refresh.

## [0.8.0] - 2026-11-05

### Added

- Result-cache `cache-control` flag support; backend parameter to disable
  KV cache save/restore per backend.

### Changed

- Result caching mechanism adjusted; Qwen3 guard prefilter test cases and
  documentation updated.

## [0.7.0] - 2026-11-02

### Added

- Qwen3 Guard prefilter adapter (initial draft + minor revision).

## [0.6.0] - 2026-10-22

### Added

- Dashboard (first draft, then minor redesign).

### Changed

- Project documentation updated and test cases restructured.

## [0.5.0] and earlier

See the git tag history (`v0.5.0` and before, through 2026-10-19, including
the statistics feature of PR #5).