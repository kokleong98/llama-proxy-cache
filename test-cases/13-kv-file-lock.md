# 13. KV file lock — `src/kv_file_lock.rs` (4)

[← Suite index](README.md)

Part of the [lpcache regression test cases](README.md): every entry maps
1:1 to a test function; the full suite (413 tests + 2 ignored) runs with
`cargo test --workspace`.

`KvFileLocks` — the per-basename locks held across the `action=save` /
`action=restore` wire calls. llama.cpp rewrites slot state files
**non-atomically** (`state_seq_save_file` truncates + rewrites the target in
place, no locking), so backends sharing a `--slot-save-path` directory must
never touch the same `{model}_{key}` file concurrently: a loader reading a
file mid-rewrite trips `GGML_ASSERT(nread <= state_size)` and aborts the
whole backend (the PD-disaggregation crash). The proxy is a single process
and the only director of these files, so an in-process per-basename lock
removes the race; map entries are pruned when their last holder drops,
keeping the map bounded by the number of *concurrently* locked basenames.

## Module overview

- **Target:** `lpcache` library — the `mod tests` at the bottom of [`src/kv_file_lock.rs`](../src/kv_file_lock.rs); 4 tests, all async (`#[tokio::test]`).
- **Fixtures & helpers:** none beyond `tokio::spawn` + `tokio::time::timeout` — the lock map is the fixture, and its `len()` / `is_empty()` observe the entry lifecycle.
- **Surface under test:** `KvFileLocks::lock` (same-basename mutual exclusion, different-basename parallelism, hand-off to the waiter when the holder drops), the guard's drop-time pruning (entry lifecycle, fresh-entry re-lock, a 32-task prune-race stress).

## How to run

```sh
cargo test --lib kv_file_lock::tests                                       # all 4 lock tests
cargo test --lib kv_file_lock::tests::same_basename_is_serialized          # one test, exact path
```

The **Test case** column is the exact filter for that test: pass it
into `cargo test` as shown above.

| # | Test case (exact filter) | Kind | Source | What it verifies | Expected result |
|---|--------------------------|------|--------|------------------|-----------------|
| 1 | `kv_file_lock::tests::same_basename_is_serialized` | async | [L126](../src/kv_file_lock.rs#L126) | a second `lock("m_k1")` while the first guard is held | the second waits (not finished after 20 ms), shares the single map entry, completes once the first drops, entry pruned |
| 2 | `kv_file_lock::tests::different_basenames_do_not_block` | async | [L150](../src/kv_file_lock.rs#L150) | `lock("m_b")` while `lock("m_a")` is held | the second lock completes immediately (2 live entries); each drop prunes its own entry |
| 3 | `kv_file_lock::tests::relock_after_prune_creates_a_fresh_entry` | async | [L167](../src/kv_file_lock.rs#L167) | lock → drop → lock the same name | the map drains to empty on drop and the re-lock works (fresh entry, exclusive again) |
| 4 | `kv_file_lock::tests::concurrent_same_key_tasks_all_complete_and_map_drains` | async | [L183](../src/kv_file_lock.rs#L183) | 32 tasks locking/unlocking one basename concurrently | all 32 complete (no deadlock, no lost wakeup) and the map drains to empty (the prune race is sound) |

## Coverage map — surface → tests

| Surface | Tests |
|---|---|
| Same-basename mutual exclusion | `same_basename_is_serialized`, `concurrent_same_key_tasks_all_complete_and_map_drains` |
| Different-basename parallelism | `different_basenames_do_not_block` |
| Guard-drop pruning (bounded map) | `same_basename_is_serialized`, `different_basenames_do_not_block`, `relock_after_prune_creates_a_fresh_entry`, `concurrent_same_key_tasks_all_complete_and_map_drains` |