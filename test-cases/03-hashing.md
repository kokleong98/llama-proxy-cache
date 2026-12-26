# 3. Hashing, meta files, pruning — `src/hashing/tests.rs` (34)

[← Suite index](README.md)

Part of the [lpcache regression test cases](README.md): every entry maps
1:1 to a test function; the full suite (466 tests + 2 ignored) runs with
`cargo test --workspace`.

## Module overview

- **Target:** `lpcache` library — the `hashing` module tree's test module [`src/hashing/tests.rs`](../src/hashing/tests.rs); 34 tests, all synchronous `#[test]`.
- **Fixtures & helpers:** `serde_json::json!` message vectors; `tempfile` dirs for the meta I/O tests; hand-written meta files with shuffled timestamps for the pruning tests (`set_meta_ts` helper).
- **Surface under test:** raw-prefix construction (`raw_prefix`), word tokenization (`words_from_text`), block hashing (`block_hashes_from_text`, `prefix_key_sha256` / SHA-256), LCP, block similarity (`block_similarity`), model-prefixed basenames (`meta_basename` / `kv_basename` — the model prefix passed through `sanitize_model_prefix`, so a path-style backend model id still yields a valid filename) and legacy bare-name migration (`locate_meta`), meta file I/O (`write_meta`, `scan_all_meta`, `meta_exists`), restore-candidate selection (`find_best_restore_candidate`, `touch_meta`), LRU pruning (`prune_meta`, pin-aware), pinning (`set_pinned`, `Meta.pinned`) and startup corrupt-meta cleanup (`clean_corrupt_meta`).

## How to run

```sh
cargo test --lib hashing::tests                  # all 34 hashing/meta/pruning tests
cargo test --lib hashing::tests::meta_roundtrip  # one test, exact path
cargo test --lib meta_roundtrip                  # one test, name substring
```

The **Test case** column is the exact filter for that test: pass it
into `cargo test` as shown above.

| # | Test case (exact filter) | Kind | Source | What it verifies | Expected result |
|---|--------------------------|------|--------|------------------|-----------------|
| 1 | `hashing::tests::raw_prefix_joins_and_strips` | sync | [L8](../src/hashing/tests.rs#8) | message contents joined, trimmed, empties skipped | `"hello\n\nworld"` |
| 2 | `hashing::tests::raw_prefix_empty_and_missing_content` | sync | [L18](../src/hashing/tests.rs#18) | empty list / missing `content` / `null` content | `""` |
| 3 | `hashing::tests::raw_prefix_non_string_content` | sync | [L27](../src/hashing/tests.rs#27) | non-string content hashed from its JSON text | `42` → `"42"` |
| 4 | `hashing::tests::words_basic_lowercase_and_split` | sync | [L33](../src/hashing/tests.rs#33) | `\w+` tokenization on lowercased text | `["hello","world","hello"]` |
| 5 | `hashing::tests::words_underscore_and_digits` | sync | [L41](../src/hashing/tests.rs#41) | underscore/digits kept, `-` splits | `["a_b","c9","d","e"]` |
| 6 | `hashing::tests::words_no_word_chars` | sync | [L46](../src/hashing/tests.rs#46) | whitespace / punctuation only | empty word list |
| 7 | `hashing::tests::block_hashes_chunking` | sync | [L52](../src/hashing/tests.rs#52) | 5 words chunked at wpb=2 | 3 blocks = sha256 of `"a b"`, `"c d"`, `"e"` |
| 8 | `hashing::tests::block_hashes_empty_text` | sync | [L61](../src/hashing/tests.rs#61) | empty / punctuation-only text | no blocks |
| 9 | `hashing::tests::lcp_cases` | sync | [L67](../src/hashing/tests.rs#67) | longest common block prefix | 2 / 4 / 0 / 1 / 0 for the test pairs |
| 10 | `hashing::tests::sha256_known_vectors` | sync | [L78](../src/hashing/tests.rs#78) | SHA-256 correctness | known digests of `""` and `"abc"` |
| 11 | `hashing::tests::meta_roundtrip` | sync | [L89](../src/hashing/tests.rs#89) | `write_meta` → `scan_all_meta` | key, model, prefix_len, wpb, blocks, timestamp>0 all preserved |
| 12 | `hashing::tests::scan_skips_corrupt_and_wrong_extension` | sync | [L156](../src/hashing/tests.rs#156) | corrupt `.meta.json` + non-meta file | scan returns empty |
| 13 | `hashing::tests::scan_missing_dir_returns_empty` | sync | [L164](../src/hashing/tests.rs#164) | non-existent META_DIR | empty, no error |
| 14 | `hashing::tests::find_best_restore_candidate_filters_and_thresholds` | sync | [L170](../src/hashing/tests.rs#170) | model + wpb filters, full match, below threshold, threshold boundary, tie | `k_full` at ratio 1.0; none below 0.6; partial 0.5 qualifies at th 0.5 (tie → first scanned wins) |
| 15 | `hashing::tests::find_best_prefers_highest_ratio` | sync | [L227](../src/hashing/tests.rs#227) | two candidates both clear the threshold | higher ratio (1.0) beats 0.5 at th 0.4 |
| 16 | `hashing::tests::touch_meta_updates_timestamp` | sync | [L278](../src/hashing/tests.rs#278) | `touch_meta` on existing / missing key | timestamp bumped, other fields kept; missing file → no-op |
| 17 | `hashing::tests::prune_meta_removes_oldest_beyond_limit` | sync | [L335](../src/hashing/tests.rs#335) | 5 metas, max 3, shuffled timestamps | 2 oldest (by ts, not name) removed, oldest first; second prune is a no-op |
| 18 | `hashing::tests::prune_meta_noop_under_limit_and_zero_max` | sync | [L367](../src/hashing/tests.rs#367) | under limit / `max=0` / missing dir | nothing pruned, no error |
| 19 | `hashing::tests::prune_meta_corrupt_file_pruned_first` | sync | [L379](../src/hashing/tests.rs#379) | unparseable meta among healthy ones | treated as oldest, removed first |
| 20 | `hashing::tests::clean_corrupt_meta_removes_bad_keeps_good` | sync | [L492](../src/hashing/tests.rs#492) | healthy meta + non-JSON + wrong-schema meta + non-meta file | only the 2 corrupt metas removed (their keys returned); healthy meta + `notes.txt` kept; second scan is a no-op |
| 21 | `hashing::tests::clean_corrupt_meta_missing_and_empty_dir_noop` | sync | [L519](../src/hashing/tests.rs#519) | empty dir / missing dir | empty result, no error |
| 22 | `hashing::tests::clean_corrupt_meta_directory_named_like_meta_is_left_alone` | sync | [L528](../src/hashing/tests.rs#528) | a *directory* named `d.meta.json` | warned about, not counted or removed |
| 23 | `hashing::tests::meta_basename_lowercases_model` | sync | [L106](../src/hashing/tests.rs#106) | `meta_basename` | `{lowercase(model_id)}_{key}.meta.json` (e.g. `Llama-3.2-1B-Instruct-Q4_K_M` → `llama-3.2-1b-instruct-q4_k_m_abc123.meta.json`) |
| 24 | `hashing::tests::locate_meta_prefixed_legacy_and_suffix_shapes` | sync | [L115](../src/hashing/tests.rs#115) | `locate_meta` across filename shapes | the model-prefixed name is found directly; a legacy bare name is found under any model id; a prefix that differs in casing is found by key suffix; missing key → `None` |
| 25 | `hashing::tests::write_meta_migrates_legacy_bare_file` | sync | [L140](../src/hashing/tests.rs#140) | `write_meta` with a legacy bare file present | the key exists under exactly one name: the prefixed file is written and the bare file removed, no temp file left behind |
| 26 | `hashing::tests::block_similarity_prefix_share_of_request_blocks` | sync | [L258](../src/hashing/tests.rs#258) | `block_similarity(lcp, request_blocks)` | 0.0 with no request blocks (no divide-by-zero); 1.0 for identical keys; 8/9 and 8/12 for extensions; only the shared prefix counts (2/6); an lcp above the request's block count clamps to 1.0 |
| 27 | `hashing::tests::touch_meta_migrates_legacy_bare_name` | sync | [L295](../src/hashing/tests.rs#295) | `touch_meta` on a legacy bare file | found via `locate_meta`, timestamp bumped and rewritten under the model-prefixed name (the bare file disappears) |
| 28 | `hashing::tests::meta_exists_reports_file_presence` | sync | [L310](../src/hashing/tests.rs#310) | `meta_exists` | false before the write, true after, false after removal; a legacy bare file still counts as present; a *directory* named like a meta file does not |
| 29 | `hashing::tests::prune_meta_recovers_model_from_prefixed_corrupt_name` | sync | [L393](../src/hashing/tests.rs#393) | prune with a current-shape corrupt meta | key + model are recovered from the filename (the 64-hex key, so the last underscore splits them) and the file is pruned as oldest |
| 30 | `hashing::tests::prune_meta_never_removes_pinned_and_excludes_them_from_bound` | sync | [L406](../src/hashing/tests.rs#406) | `prune_meta` with a pinned entry that is the *oldest* of all | the pinned entry is never pruned and does not count toward the bound (the 5 unpinned files are pruned down to max=2, the pinned one survives); after unpinning it is back in the LRU pool and prunes as the oldest |
| 31 | `hashing::tests::set_pinned_roundtrip_and_missing_key` | sync | [L454](../src/hashing/tests.rs#454) | `set_pinned` pin / unpin / missing key | the flag persists and every other field is untouched (same timestamp, blocks, prefix_len); unpin clears it; a missing key → `NotFound` (the endpoint maps it to a 404) |
| 32 | `hashing::tests::meta_without_pinned_field_deserializes_unpinned` | sync | [L477](../src/hashing/tests.rs#477) | pre-pin meta files (no `pinned` field) | `serde(default)` reads them as unpinned; the flag round-trips through serialization |
| 33 | `hashing::tests::kv_basename_lowercases_model_and_keeps_key` | sync | [L538](../src/hashing/tests.rs#538) | `kv_basename` | `{lowercase(model_id)}_{key}` — the KV cache filename (e.g. `Llama-3.2-1B-Instruct-Q4_K_M` → `llama-3.2-1b-instruct-q4_k_m_abc123`); the model prefix is filesystem-sanitized (`sanitize_model_prefix`) |
| 34 | `hashing::tests::kv_basename_sanitizes_path_style_model_ids` | sync | [L548](../src/hashing/tests.rs#548) | `kv_basename` / `sanitize_model_prefix` | a path-style backend model id (`/data/models/Llama-3.2-1B-Instruct-Q8_0.gguf` — the default llama-server launch without `--alias`) | the basename is a single valid filename (`_data_models_llama-3.2-1b-instruct-q8_0.gguf_abc123`, no `/`); unsafe chars → `_`, dot runs collapse to one `.`, sanitizing is idempotent and the identity on already-safe ids |

## Coverage map — surface → tests

| Surface | Tests |
|---|---|
| Raw prefix construction | `raw_prefix_joins_and_strips`, `raw_prefix_empty_and_missing_content`, `raw_prefix_non_string_content` |
| Word tokenization | `words_basic_lowercase_and_split`, `words_underscore_and_digits`, `words_no_word_chars` |
| Block hashing, LCP + SHA-256 | `block_hashes_chunking`, `block_hashes_empty_text`, `lcp_cases`, `sha256_known_vectors` |
| Block similarity (`SKIP_SAVE_SIMILARITY_TH`) | `block_similarity_prefix_share_of_request_blocks` |
| Model-prefixed basenames + legacy migration | `meta_basename_lowercases_model`, `locate_meta_prefixed_legacy_and_suffix_shapes`, `write_meta_migrates_legacy_bare_file`, `touch_meta_migrates_legacy_bare_name`, `kv_basename_lowercases_model_and_keeps_key`, `kv_basename_sanitizes_path_style_model_ids` |
| Meta file I/O | `meta_roundtrip`, `scan_skips_corrupt_and_wrong_extension`, `scan_missing_dir_returns_empty`, `meta_exists_reports_file_presence` |
| Restore-candidate selection | `find_best_restore_candidate_filters_and_thresholds`, `find_best_prefers_highest_ratio`, `touch_meta_updates_timestamp` |
| LRU pruning | `prune_meta_removes_oldest_beyond_limit`, `prune_meta_noop_under_limit_and_zero_max`, `prune_meta_corrupt_file_pruned_first`, `prune_meta_recovers_model_from_prefixed_corrupt_name` |
| Pinning (`Meta.pinned`, `set_pinned`) | `set_pinned_roundtrip_and_missing_key`, `meta_without_pinned_field_deserializes_unpinned`, `prune_meta_never_removes_pinned_and_excludes_them_from_bound` |
| Startup corrupt-meta cleanup | `clean_corrupt_meta_removes_bad_keeps_good`, `clean_corrupt_meta_missing_and_empty_dir_noop`, `clean_corrupt_meta_directory_named_like_meta_is_left_alone` |
