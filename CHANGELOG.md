# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- GitHub Actions CI workflow (`.github/workflows/ci.yml`): rustfmt check,
  clippy (`--workspace --all-targets -- -D warnings`), and the full test
  suite (`cargo test --workspace`) on every push and pull request.

### Changed

- The dashboard page markup moved out of `plugins/src/builtin/dashboard.rs`
  into `plugins/src/builtin/dashboard.html`, embedded at compile time with
  `include_str!` — the served page stays self-contained (no runtime file
  lookup, no external assets) and the HTML is now maintained as a plain file
  (editor syntax highlighting, formatting and diffs).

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