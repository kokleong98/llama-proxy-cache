# 1. Configuration — `src/config.rs` (45)

[← Suite index](README.md)

Part of the [lpcache regression test cases](README.md): every entry maps
1:1 to a test function; the full suite (413 tests + 2 ignored) runs with
`cargo test --workspace`.

## Module overview

- **Target:** `lpcache` library — the `mod tests` at the bottom of [`src/config.rs`](../src/config.rs); 45 tests, all synchronous `#[test]`.
- **Fixtures & helpers:**
  - `vars()` builds a plain `HashMap<String, String>` env map — tests call `Config::from_env_map` on it, so no process env is ever mutated.
  - `base_cfg()` builds a minimal all-default `Config` for exercising the builder methods.
  - One test (`config_from_cli_overrides_process_env`) deliberately reads the real process env to pin the CLI-vs-env contract.
- **Surface under test:** `Config::from_env_map` and `Config::from_cli` (flag parsing: space/equal forms, repeats, unknown flags, missing values, `--help`/`--version`, `--help` text completeness), `Config::new` + the `with_*` builders (clamps/defaults), `Config::plugin_specs()` (legacy `PREFILTER_*` synthesis, `PLUGINS` parsing and precedence), `slot_save_dirs()`, `version_string()`.

## How to run

```sh
cargo test --lib config::tests                         # all 45 configuration tests
cargo test --lib config::tests::defaults_when_empty    # one test, exact path
cargo test --lib defaults_when_empty                   # one test, name substring
```

The **Test case** column is the exact filter for that test: pass it
into `cargo test` as shown above.

| # | Test case (exact filter) | Kind | Source | What it verifies | Expected result |
|---|--------------------------|------|--------|------------------|-----------------|
| 1 | `config::tests::defaults_when_empty` | sync | [L1552](../src/config.rs#L1552) | all built-in defaults with an empty env | backend `http://127.0.0.1:8000` / 1 slot; wpb 100; big 500 words; LCP 0.1; meta dir `kv_meta`; 600 s timeout; model `llama.cpp`; port 8081; log INFO |
| 2 | `config::tests::backends_json_parsed` | sync | [L1584](../src/config.rs#L1584) | `BACKENDS` JSON array with 2 entries | both backends' `url` + `n_slots` parsed |
| 3 | `config::tests::backends_invalid_json_falls_back_to_empty` | sync | [L1597](../src/config.rs#L1597) | malformed `BACKENDS` value | empty backend list, no crash |
| 4 | `config::tests::llama_url_and_n_slots_fallback` | sync | [L1603](../src/config.rs#L1603) | single-backend fallback via `LLAMA_URL` + `N_SLOTS` | url `http://x:9`, 4 slots |
| 5 | `config::tests::invalid_numbers_use_defaults` | sync | [L1610](../src/config.rs#L1610) | invalid `WORDS_PER_BLOCK`/`LCP_TH`, valid `PORT` | wpb + LCP fall back to defaults; port 80 applied |
| 6 | `config::tests::meta_dir_custom` | sync | [L1622](../src/config.rs#L1622) | `META_DIR` override | meta dir `my_meta` |
| 7 | `config::tests::meta_max_default_and_env` | sync | [L1631](../src/config.rs#L1631) | `META_MAX` default / value / `0` / invalid | default; 7; 0 (pruning off); default |
| 8 | `config::tests::slot_save_path_fallback_env` | sync | [L1652](../src/config.rs#L1652) | `SLOT_SAVE_PATH` fallback; ignored when `BACKENDS` set | `/var/kv` in `slot_save_dirs()`; empty when `BACKENDS` set |
| 9 | `config::tests::backends_slot_save_path_json` | sync | [L1669](../src/config.rs#L1669) | per-backend `slot_save_path` field in `BACKENDS` | only backend 0's path in the save dirs |
| 10 | `config::tests::api_key_env` | sync | [L1759](../src/config.rs#L1759) | `LLAMA_API_KEY` set / blank | `Some("777")`; blank → `None` (no auth header sent) |
| 11 | `config::tests::cli_parses_space_form` | sync | [L1773](../src/config.rs#L1773) | `--flag value` form | port, llama-url, n-slots, log-level parsed |
| 12 | `config::tests::cli_parses_equals_form` | sync | [L1794](../src/config.rs#L1794) | `--flag=value` form | port + `BACKENDS` JSON parsed |
| 13 | `config::tests::cli_equals_form_keeps_extra_equals_in_value` | sync | [L1808](../src/config.rs#L1808) | value containing `=` | `http://a:1?x=1` kept intact |
| 14 | `config::tests::cli_flag_twice_last_wins` | sync | [L1814](../src/config.rs#L1814) | same flag given twice | last value wins |
| 15 | `config::tests::cli_unknown_flag_errors` | sync | [L1826](../src/config.rs#L1826) | unknown `--nope` flag | error message names the flag |
| 16 | `config::tests::cli_missing_value_errors` | sync | [L1832](../src/config.rs#L1832) | `--port` without a value | error message names the flag |
| 17 | `config::tests::cli_help_flags` | sync | [L1838](../src/config.rs#L1838) | `--help` / `-h`, also among other options | `help` flag set |
| 18 | `config::tests::cli_version_flags` | sync | [L1854](../src/config.rs#L1854) | `--version` / `-V`, also among other options | `version` flag set |
| 19 | `config::tests::version_string_is_crate_name_and_version` | sync | [L1871](../src/config.rs#L1871) | `version_string()` output | starts with `lpcache `, ends with the crate version |
| 20 | `config::tests::cli_usage_lists_all_flags_and_env_vars` | sync | [L1878](../src/config.rs#L1878) | completeness of `--help` text | every CLI flag (incl. the `--version` / `--help` pair) and every env var in the options list appears in the usage text |
| 21 | `config::tests::coalesce_requests_flag` | sync | [L1945](../src/config.rs#L1945) | `COALESCE_REQUESTS` env + CLI | off by default; `true`/`1` on; `0`/invalid off; CLI overrides env |
| 22 | `config::tests::stream_queue_size_env_and_cli` | sync | [L2296](../src/config.rs#L2296) | `STREAM_QUEUE_SIZE` env + CLI | default 16; env `64` applied; `0` / invalid → default; CLI `--stream-queue-size 8` overrides env; builder clamps below 1 to 1 |
| 23 | `config::tests::prefilter_env_and_cli` | sync | [L2366](../src/config.rs#L2366) | `PREFILTER_BLOCKLIST` / `PREFILTER_CASE_INSENSITIVE` env + CLI | default disabled (empty list, case-insensitive); comma list trimmed with empty entries dropped; blank list = disabled; invalid bool → default; CLI wins over env; synthesized `keyword` spec params (`keywords`, `case_insensitive`) |
| 24 | `config::tests::config_precedence_cli_over_env_over_defaults` | sync | [L2543](../src/config.rs#L2543) | CLI > env > default (merged env map **and** final Config) | CLI overrides; env applies to unset flags; unset flags add nothing; default otherwise |
| 25 | `config::tests::config_from_cli_overrides_process_env` | sync | [L2573](../src/config.rs#L2573) | `Config::from_cli` vs real process env | CLI value wins; empty CLI reproduces the process-env config |
| 26 | `config::tests::prefilter_result_cache_env_and_cli` | sync | [L2424](../src/config.rs#L2424) | `PREFILTER_RESULT_CACHE_DIR` / `PREFILTER_RESULT_CACHE_TTL` env + CLI | default disabled (no dir, 300 s TTL); dir + TTL applied; blank dir = disabled; `0` = never expire; invalid/negative TTL → default; CLI wins over env; builder clamps negative TTL to 0; synthesized `result_cache` spec params (`dir`, `ttl_secs`) |
| 27 | `config::tests::save_retry_env_and_cli` | sync | [L2324](../src/config.rs#L2324) | `SAVE_RETRIES` / `SAVE_RETRY_DELAY_MS` env + CLI | default 3 retries / 1000 ms; env values applied; `0` disables retries; invalid → defaults; CLI wins over env |
| 28 | `config::tests::plugin_specs_combine_keyword_and_result_cache` | sync | [L2516](../src/config.rs#L2516) | which specs `Config::plugin_specs()` synthesizes from legacy env | blocklist only → one `keyword` spec; result cache only → one `result_cache` spec; both → two specs in order (`keyword` first) |
| 29 | `config::tests::plugin_specs_parsed_from_plugins_json` | sync | [L2123](../src/config.rs#L2123) | `PLUGINS` JSON array (a `keyword` + a `result_cache` spec) | spec names/params parsed exactly (incl. an empty `params` object) |
| 30 | `config::tests::plugins_env_and_cli_stored_raw` | sync | [L2086](../src/config.rs#L2086) | `PLUGINS` env + `--plugins` CLI | raw string kept (surrounding whitespace); CLI wins over env; unset → `None` |
| 31 | `config::tests::plugin_specs_plugins_take_precedence_over_legacy` | sync | [L2139](../src/config.rs#L2139) | `PLUGINS` set **and** legacy `PREFILTER_*` set | `PLUGINS` used verbatim; legacy settings ignored |
| 32 | `config::tests::plugin_specs_synthesized_from_legacy_settings` | sync | [L2178](../src/config.rs#L2178) | legacy `PREFILTER_*` only (no `PLUGINS`) | `keyword` spec (keywords, case_insensitive) + `result_cache` spec (dir, ttl_secs) in order; both unset → no specs |
| 33 | `config::tests::plugin_specs_invalid_json_errors` | sync | [L2161](../src/config.rs#L2161) | malformed `PLUGINS` JSON | `Err` mentioning `PLUGINS` |
| 34 | `config::tests::request_log_env_settings` | sync | [L2581](../src/config.rs#L2581) | `REQUEST_LOG*` env vars (enabled + `PATH`/`MAX_BYTES`/`KEEP`/`FIELDS` with surrounding whitespace and empty entries) | all applied (trimmed, empty entries dropped); invalid `REQUEST_LOG`/numbers fall back to the defaults (disabled, 10 MiB, keep 5, all fields) |
| 35 | `config::tests::request_log_spec_synthesized_when_enabled` | sync | [L2614](../src/config.rs#L2614) | `Config::with_request_log` + a legacy blocklist; `plugin_specs()` | two specs: `keyword` first, then a `request_log` spec carrying `path`/`max_bytes`/`keep`/`fields` params; disabled → no `request_log` spec at all |
| 36 | `config::tests::request_log_spec_in_plugins_wins` | sync | [L2637](../src/config.rs#L2637) | a `request_log` spec in `PLUGINS` **and** enabled `REQUEST_LOG*` settings | the explicit spec is used verbatim — the synthesized one is not appended; the spec alone enables logging even with `REQUEST_LOG` unset |
| 37 | `config::tests::backends_kv_cache_flag` | sync | [L1680](../src/config.rs#L1680) | per-backend `kv_cache` field in `BACKENDS` | omitted `kv_cache` defaults to `true`; an explicit `false` is honored |
| 38 | `config::tests::slot_routing_policy_env_and_cli` | sync | [L2052](../src/config.rs#L2052) | `SLOT_ROUTING_POLICY` env + CLI | `key_affinity` by default; `lru` on (case-insensitive, `key-affinity` alias accepted); invalid → default with a warning; CLI wins over env |
| 39 | `config::tests::startup_cleanup_kv_flag` | sync | [L1961](../src/config.rs#L1961) | `STARTUP_CLEANUP_KV` default / env / invalid / CLI precedence | default off; `true`/`1` on; `0` off; invalid → off; `--startup-cleanup-kv false` overrides env `1` |
| 40 | `config::tests::backends_model_id_parsed_and_routing_enabled` | sync | [L1693](../src/config.rs#L1693) | per-backend `model_id` field in `BACKENDS` (model-aware routing) | omitted → `None` and routing disabled (legacy behaviour); set on every backend → enabled, `available_model_ids()` dedupes case-insensitively; single-backend fallback → disabled |
| 41 | `config::tests::backends_model_id_mixed_is_validation_error` | sync | [L1724](../src/config.rs#L1724) | `model_id` set on some but not all backends | the config still parses (a parse error would silently drop every backend) but `validate_backends()` errors, naming the missing backend; all set → ok; a blank `model_id` counts as unset |
| 42 | `config::tests::kv_cleanup_interval_and_chain_depth` | sync | [L1981](../src/config.rs#L1981) | `KV_CLEANUP_INTERVAL_SECS` / `MAX_CHAIN_KEPT_DEPTH` env + CLI | defaults 60 / 2; env values applied; `0` disables each of them; invalid → default; CLI wins over env |
| 43 | `config::tests::skip_save_on_self_restore_flag` | sync | [L2024](../src/config.rs#L2024) | `SKIP_SAVE_ON_SELF_RESTORE` env + CLI | default on; `true`/`1` on, `0` off; invalid → default (on); `--skip-save-on-self-restore false` overrides env `1` |
| 44 | `config::tests::request_payload_dir_env_and_spec` | sync | [L2211](../src/config.rs#L2211) | `REQUEST_PAYLOAD_DIR` env; synthesized `payload_log` spec | default disabled; value trimmed; blank = disabled; a `payload_log` spec (with `dir` param) is appended after the `request_log` spec; an explicit `PLUGINS` `payload_log` spec is kept as-is (its params win) |
| 45 | `config::tests::request_payload_dir_cli` | sync | [L2271](../src/config.rs#L2271) | `--request-payload-dir` (space and equals forms) | the merged env map carries the value; a missing value is an error |

## Coverage map — configuration surface → tests

| Surface | Tests |
|---|---|
| Built-in defaults | `defaults_when_empty` |
| `BACKENDS` JSON (multi-backend) | `backends_json_parsed`, `backends_invalid_json_falls_back_to_empty`, `backends_slot_save_path_json`, `backends_kv_cache_flag`, `backends_model_id_parsed_and_routing_enabled`, `backends_model_id_mixed_is_validation_error` |
| `LLAMA_URL` + `N_SLOTS` fallback | `llama_url_and_n_slots_fallback` |
| Invalid numbers (`WORDS_PER_BLOCK`, `LCP_TH`, `PORT`) | `invalid_numbers_use_defaults` |
| `META_DIR` / `META_MAX` | `meta_dir_custom`, `meta_max_default_and_env` |
| `SLOT_SAVE_PATH` | `slot_save_path_fallback_env` |
| `LLAMA_API_KEY` | `api_key_env` |
| CLI mechanics | `cli_parses_space_form`, `cli_parses_equals_form`, `cli_equals_form_keeps_extra_equals_in_value`, `cli_flag_twice_last_wins`, `cli_unknown_flag_errors`, `cli_missing_value_errors`, `cli_help_flags`, `cli_version_flags`, `version_string_is_crate_name_and_version`, `cli_usage_lists_all_flags_and_env_vars` |
| `COALESCE_REQUESTS` | `coalesce_requests_flag` |
| `STARTUP_CLEANUP_KV` | `startup_cleanup_kv_flag` |
| `SLOT_ROUTING_POLICY` | `slot_routing_policy_env_and_cli` |
| `STREAM_QUEUE_SIZE` | `stream_queue_size_env_and_cli` |
| `PREFILTER_BLOCKLIST` / `PREFILTER_CASE_INSENSITIVE` | `prefilter_env_and_cli` |
| `PREFILTER_RESULT_CACHE_DIR` / `PREFILTER_RESULT_CACHE_TTL` | `prefilter_result_cache_env_and_cli` |
| `SAVE_RETRIES` / `SAVE_RETRY_DELAY_MS` | `save_retry_env_and_cli` |
| `PLUGINS` env / `--plugins` | `plugins_env_and_cli_stored_raw`, `plugin_specs_parsed_from_plugins_json`, `plugin_specs_plugins_take_precedence_over_legacy`, `plugin_specs_synthesized_from_legacy_settings`, `plugin_specs_invalid_json_errors`, `plugin_specs_combine_keyword_and_result_cache` |
| `REQUEST_LOG*` | `request_log_env_settings`, `request_log_spec_synthesized_when_enabled`, `request_log_spec_in_plugins_wins` |
| `REQUEST_PAYLOAD_DIR` | `request_payload_dir_env_and_spec`, `request_payload_dir_cli` |
| `KV_CLEANUP_INTERVAL_SECS` / `MAX_CHAIN_KEPT_DEPTH` | `kv_cleanup_interval_and_chain_depth` |
| `SKIP_SAVE_ON_SELF_RESTORE` | `skip_save_on_self_restore_flag` |
| Precedence (CLI > env > default) | `config_precedence_cli_over_env_over_defaults`, `config_from_cli_overrides_process_env` |
