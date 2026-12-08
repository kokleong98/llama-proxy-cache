# 6. Slot management — `src/slot_manager.rs` (52)

[← Suite index](README.md)

Part of the [lpcache regression test cases](README.md): every entry maps
1:1 to a test function; the full suite (413 tests + 2 ignored) runs with
`cargo test --workspace`.

In-memory `TestClient` backends; verifies selection (incl. the
`SLOT_ROUTING_POLICY` routing policy), per-slot locking,
save/restore semantics, per-slot last-KV tracking (a restore is skipped
when the slot already runs the requested key), the backend circuit breaker,
the runtime drain control (drain/resume), the per-backend `kv_cache`
flag and model-aware routing (per-backend `model_id`), and the per-basename
KV file lock that serializes same-key save/restore wire calls across
backends (the PD-disaggregation crash regression).

## Module overview

- **Target:** `lpcache` library — the `mod tests` at the bottom of [`src/slot_manager.rs`](../src/slot_manager.rs); 52 tests, all async (`#[tokio::test]`).
- **Fixtures & helpers:**
  - `TestClient` — an in-memory `LlamaBackend` that records every `save_slot`/`restore_slot` call and is steered with `save_mode` (Ok(true) / Ok(false) / Err), `save_fail_first_n` (N transient failures) and `restore_ok`. A shared `CallTracker` (in-flight / peak wire-call counter) and an artificial per-call `delay` make concurrent-call overlap observable (the KV file-lock tests).
  - `make(n_backends, n_slots)` builds a `SlotManager` over `TestClient`s with the production-default retry count but a 1 ms retry delay, so retry-driven tests stay fast; `make_kv(n_backends, n_slots, kv_disabled)` is the same with per-backend `kv_cache` flags; `make_policy(n_backends, n_slots, policy)` is the same with an explicit `SLOT_ROUTING_POLICY`; `make_models(n_backends, n_slots, model_ids)` is the same with per-backend `model_id`s (model-aware routing); `make_tracked_pair(delay)` builds a 2-backend / 1-slot `SlotManager` whose two `TestClient`s share one `CallTracker` and sleep `delay` per wire call — the PD shape in which a concurrent same-key save/restore aborts a backend.
- **Surface under test:** `SlotManager::acquire` (free-first → LRU ordering, per-slot `Semaphore(1)` locking, acquire timeout, restore gating incl. the per-backend `kv_cache` flag and the per-backend `model_id` filter, idle-aware pick, the `SLOT_ROUTING_POLICY` routing policy (`lru` vs `key_affinity` — the latter adds a key-free tier: an idle slot already running the requested key is picked before the free/LRU tiers), circuit-breaker skipping, fail-open), per-slot last-KV tracking (restore skipped when the slot already runs the key; tracking updated by successful restores/saves and cleared by failed restores), `save_after` (mark-used semantics incl. 500 vs other errors, auto-retry, model-prefixed filenames), `report_failure`/`report_success` (escalating backoff), `probe_down_backends`, `acquire_excluding`, and the runtime drain control (`drain`/`resume`: unconditional exclusion — even the all-down fail-open path — no-op success/probe handling, probe-based re-join), and the per-basename KV file lock (the `save_after` and restore wire calls for the same `{model}_{key}` basename never overlap across backends, while different basenames run in parallel).

## How to run

```sh
cargo test --lib slot_manager::tests                                       # all 52 slot manager tests
cargo test --lib slot_manager::tests::free_slot_picked_first_in_order      # one test, exact path
```

The **Test case** column is the exact filter for that test: pass it
into `cargo test` as shown above.

| # | Test case (exact filter) | Kind | Source | What it verifies | Expected result |
|---|--------------------------|------|--------|------------------|-----------------|
| 1 | `slot_manager::tests::free_slot_picked_first_in_order` | async | [L1241](../src/slot_manager.rs#L1241) | fresh pool, repeated acquire | never-used slot 0 picked both times (release does not mark used) |
| 2 | `slot_manager::tests::used_slots_are_skipped_then_oldest_wins` | async | [L1253](../src/slot_manager.rs#L1253) | free-first, then LRU | free slot 2 beats used 0/1; all used → oldest (slot 0) |
| 3 | `slot_manager::tests::multi_backend_slot_ordering` | async | [L1270](../src/slot_manager.rs#L1270) | free-first across backends | backend 0 all used → backend 1 slot 0 |
| 4 | `slot_manager::tests::pd_pools_are_role_filtered` | async | [L1281](../src/slot_manager.rs#L1281) | PD task pools are role-filtered | `role: prefill` backend 0 serves `acquire_pd(Prefill)`; `role: decode` backend 1 serves `acquire_pd(Decode)` |
| 5 | `slot_manager::tests::pd_kv_disabled_backend_excluded_from_its_pool` | async | [L1295](../src/slot_manager.rs#L1295) | `kv_cache: false` joins neither pool | prefill pool empty → `acquire_pd(Prefill)` errors; the kv-enabled decode slot is still reachable |
| 6 | `slot_manager::tests::pd_pool_and_shared_nonempty_flags` | async | [L1310](../src/slot_manager.rs#L1310) | pool-membership flags | all-`both`: both PD pools + the shared pool non-empty; prefill+decode: shared pool empty, both PD pools non-empty |
| 7 | `slot_manager::tests::pd_empty_pool_falls_open_to_fused_acquire` | async | [L1324](../src/slot_manager.rs#L1324) | empty PD pool degrades | prefill-only deployment: decode acquire errors fast; the fused `acquire` still serves the full pool |
| 8 | `slot_manager::tests::pd_role_accessor_reports_each_backend` | async | [L1338](../src/slot_manager.rs#L1338) | `role()` accessor | reports each backend's configured role (prefill / both / decode) |
| 9 | `slot_manager::tests::restore_called_only_when_key_given` | async | [L1419](../src/slot_manager.rs#L1419) | restore gating in `acquire` | key → 1 restore API call (`restore_call = true`, `restored = Some(Restored)`); `None` → no call (`restore_call = false`); backend fail → `Some(Failed)` with `restore_call = true` |
| 10 | `slot_manager::tests::save_after_saves_and_marks_used` | async | [L1614](../src/slot_manager.rs#L1614) | save OK path | save recorded; slot marked used → next free pick is slot 1 |
| 11 | `slot_manager::tests::save_after_backend_500_returns_false_but_still_marks_used` | async | [L1632](../src/slot_manager.rs#L1632) | backend 500 on save | `Ok(false)`; slot still marked used |
| 12 | `slot_manager::tests::save_after_other_error_propagates_and_keeps_slot_free` | async | [L1649](../src/slot_manager.rs#L1649) | other save error | `Err` propagates; `last_used` untouched |
| 13 | `slot_manager::tests::second_acquire_waits_until_release` | async | [L1765](../src/slot_manager.rs#L1765) | per-slot `Semaphore(1)` guard | 2nd acquire blocks until 1st releases, then gets slot 0 |
| 14 | `slot_manager::tests::acquire_times_out_when_slot_held` | async | [L1779](../src/slot_manager.rs#L1779) | acquire timeout (100 ms in test) | `Err(AcquireTimeout)` |
| 15 | `slot_manager::tests::failed_backend_is_skipped_while_others_available` | async | [L1800](../src/slot_manager.rs#L1800) | circuit breaker in selection | cooling backend skipped by both free-first and LRU paths |
| 16 | `slot_manager::tests::all_backends_down_fails_open` | async | [L1816](../src/slot_manager.rs#L1816) | all backends cooling | still picks the first slot in order (fail-open) |
| 17 | `slot_manager::tests::pick_skips_held_slot_in_favor_of_idle` | async | [L1827](../src/slot_manager.rs#L1827) | idle-aware selection | held oldest slot skipped while an idle free slot exists; LRU prefers idle slots |
| 18 | `slot_manager::tests::backend_cooldown_expires` | async | [L1845](../src/slot_manager.rs#L1845) | cooldown expiry (50 ms) | backend eligible again after the cooldown |
| 19 | `slot_manager::tests::report_failure_escalates_backoff` | async | [L1894](../src/slot_manager.rs#L1894) | escalating backoff ladder | 5 → 10 → 20 → 40 s, capped at 60 s; streak 6 |
| 20 | `slot_manager::tests::report_success_resets_cooldown_and_streak` | async | [L1914](../src/slot_manager.rs#L1914) | reset on success | cooldown 0 + streak 0; next failure restarts at 5 s |
| 21 | `slot_manager::tests::probe_down_backends_recovers_up_backend` | async | [L1929](../src/slot_manager.rs#L1929) | probe recovery | one probe round recovers a live backend; healthy backends not counted |
| 22 | `slot_manager::tests::acquire_excluding_picks_other_backend` | async | [L2049](../src/slot_manager.rs#L2049) | retry on a different backend | exclude be0 → be1 slot 0; single backend → fast error (no 300 s wait) |
| 23 | `slot_manager::tests::save_after_retries_until_success` | async | [L1666](../src/slot_manager.rs#L1666) | save auto-retry (Rust-only feature) | 2 transient failures then success → `Ok(true)`, exactly 3 save calls, slot marked used |
| 24 | `slot_manager::tests::save_after_retries_exhausted_propagates_error` | async | [L1697](../src/slot_manager.rs#L1697) | always-failing save | `Err` after 1 initial + `SAVE_RETRIES` attempts; `last_used` untouched (slot stays free) |
| 25 | `slot_manager::tests::save_after_retries_exhausted_500_returns_false` | async | [L1716](../src/slot_manager.rs#L1716) | always-500 save | `Ok(false)` after 1 + `SAVE_RETRIES` attempts; slot still marked used |
| 26 | `slot_manager::tests::save_after_no_retry_when_retries_disabled` | async | [L1737](../src/slot_manager.rs#L1737) | `SAVE_RETRIES=0` | exactly one save attempt, `Err` propagated |
| 27 | `slot_manager::tests::acquire_excluding_respects_kv_flag` | async | [L1590](../src/slot_manager.rs#L1590) | `acquire_excluding` with a `kv_cache` flag | both kv-enabled: the excluded backend is skipped and the restore lands on the other; with the target kv-disabled: the exclusion still works but the restore is dropped (`restored = None`, no error) |
| 28 | `slot_manager::tests::restore_prefers_kv_enabled_backend` | async | [L1561](../src/slot_manager.rs#L1561) | backend 0 kv-disabled with "older" slots | the restore lands on the kv-enabled backend 1 even though backend 0's slots are older |
| 29 | `slot_manager::tests::restore_skipped_when_no_kv_enabled_backend` | async | [L1579](../src/slot_manager.rs#L1579) | all backends kv-disabled | a slot is still acquired (full prefill) but no restore is issued to any backend |
| 30 | `slot_manager::tests::restore_skipped_when_slot_already_running_key` | async | [L1457](../src/slot_manager.rs#L1457) | repeat acquire with the same key, then a different key | a successful restore (`restore_call = true`) records the key as running in the slot: a second restore of the same key is skipped (no backend call, `restore_call = false`) yet reported `Restored`; a different key still calls the backend |
| 31 | `slot_manager::tests::save_updates_last_kv_tracking` | async | [L1501](../src/slot_manager.rs#L1501) | `save_after` then acquire with the same / a different key | a successful save records the key as running in the slot: the same-key restore is skipped, the different-key restore is issued |
| 32 | `slot_manager::tests::failed_restore_forgets_last_kv_tracking` | async | [L1530](../src/slot_manager.rs#L1530) | failed restore, then a retry with the same key | a failed restore clears the slot's tracking (KV state unknown): a later same-key restore is re-issued, not wrongly skipped |
| 33 | `slot_manager::tests::key_affinity_picks_idle_slot_running_key` | async | [L1369](../src/slot_manager.rs#L1369) | `key_affinity`; slot 0 runs "k" (newer), slot 1 runs "other" (older/LRU pick) | a repeat of "k" is picked on the idle slot running "k" (not the LRU slot), the post-pick skip counts as `restored = Some(Restored)`, and no redundant restore wire call is issued |
| 34 | `slot_manager::tests::lru_policy_ignores_key_on_pick` | async | [L1388](../src/slot_manager.rs#L1388) | default `lru`; same setup as 28 | the key never influences the pick: the oldest slot (running "other") is picked and the restore is actually issued there |
| 35 | `slot_manager::tests::key_affinity_without_key_matches_lru_pick` | async | [L1406](../src/slot_manager.rs#L1406) | `key_affinity`, acquire without a restore key | the policy has no effect: free-first ordering, no restore calls |
| 36 | `slot_manager::tests::drained_backend_is_skipped_while_others_available` | async | [L1943](../src/slot_manager.rs#L1943) | drain be0; free-first + LRU picks | be0's slots are ineligible on both paths: be1's slots are picked |
| 37 | `slot_manager::tests::drain_never_fail_opens` | async | [L1959](../src/slot_manager.rs#L1959) | be1 drained + be0 in failure cooldown (every backend out of the pool) | the all-down fail-open path routes into the *non-drained* be0 — never the drained be1 |
| 38 | `slot_manager::tests::all_drained_acquire_fails_fast` | async | [L1972](../src/slot_manager.rs#L1972) | every backend drained | `acquire` errors immediately (`AcquireTimeout`), no acquire-timeout wait |
| 39 | `slot_manager::tests::report_success_on_drained_backend_keeps_drain` | async | [L1984](../src/slot_manager.rs#L1984) | drain, then `report_success` (an in-flight request finishing on it) | drain + sentinel survive: the backend stays excluded; `report_failure` neither escalates the streak nor overwrites the sentinel |
| 40 | `slot_manager::tests::probe_round_skips_drained_backend` | async | [L2000](../src/slot_manager.rs#L2000) | drain, then a probe round while the backend answers `/v1/models` | a drained backend is neither counted as recovered nor re-joined — only an explicit resume does that |
| 41 | `slot_manager::tests::resume_rejoins_when_healthy` | async | [L2011](../src/slot_manager.rs#L2011) | drain, then resume while the backend answers `/v1/models` | the inline probe re-joins at once (flag cleared, cooldown 0) and the backend is eligible again |
| 42 | `slot_manager::tests::resume_waits_for_probe_when_unhealthy` | async | [L2026](../src/slot_manager.rs#L2026) | drain, resume while the probe fails, recover, then a probe round | the flag clears but the sentinel stays (still excluded); once the backend answers, the next probe round re-joins it |
| 43 | `slot_manager::tests::model_routing_picks_only_matching_backend` | async | [L2095](../src/slot_manager.rs#L2095) | `acquire` with per-backend `model_id`s | an `m1` request lands on a backend-0 slot, `m2` on a backend-1 slot; matching is case-insensitive (`M1` → backend 0) |
| 44 | `slot_manager::tests::model_routing_unknown_model_has_no_eligible_slot` | async | [L2110](../src/slot_manager.rs#L2110) | a model no backend serves | fail-closed: `acquire` errors fast (< 1 s, no panic) — the app turns this into a 404 before slot acquisition |
| 45 | `slot_manager::tests::model_routing_restore_lands_on_matching_backend` | async | [L2120](../src/slot_manager.rs#L2120) | a restore under the model filter (backend 1 is the LRU favourite) | the restore is issued on backend 0 with the model-prefixed filename (`m1_k1`); backend 1 is never touched |
| 46 | `slot_manager::tests::model_routing_down_matching_backend_fails` | async | [L2138](../src/slot_manager.rs#L2138) | the matching backend is down, the other up | the `m1` request fails fast (no eligible slot — it must not fall back to the `m2` backend); `m2` keeps working |
| 47 | `slot_manager::tests::model_routing_excluding_respects_model` | async | [L2153](../src/slot_manager.rs#L2153) | `acquire_excluding` with the model filter | excluding backend 1 → `m1` lands on backend 0; excluding the only backend serving the model → errors fast |
| 48 | `slot_manager::tests::model_routing_save_filename_prefix` | async | [L2166](../src/slot_manager.rs#L2166) | `save_after` under the model filter | the save is issued with the model-prefixed filename (`my-model_k1`) on the matching backend only |
| 49 | `slot_manager::tests::no_model_ids_every_backend_eligible` | async | [L2181](../src/slot_manager.rs#L2181) | legacy mode (no `model_id` fields) | the model argument is only a filename prefix: every backend stays eligible and restore/save use it as the prefix (`whatever_k1`) |
| 50 | `slot_manager::tests::save_after_same_key_serialized_across_backends` | async | [L2273](../src/slot_manager.rs#L2273) | two concurrent `save_after`s of the **same key** on two backends (shared `CallTracker`, 40 ms mock calls) | peak in-flight is 1 — the per-basename lock serializes them; both saves land under `m_k1` |
| 51 | `slot_manager::tests::restore_and_save_same_key_never_overlap` | async | [L2296](../src/slot_manager.rs#L2296) | the PD crash pair: backend 0 saves `k1` while backend 1 restores `k1` (the save is awaited until genuinely in flight) | peak in-flight is 1; the restore returns `Restored` |
| 52 | `slot_manager::tests::saves_of_different_keys_run_in_parallel` | async | [L2328](../src/slot_manager.rs#L2328) | two concurrent saves of **different** keys on two backends | peak in-flight is 2 — the lock is per basename, not global |

## Coverage map — surface → tests

| Surface | Tests |
|---|---|
| Slot selection ordering | `free_slot_picked_first_in_order`, `used_slots_are_skipped_then_oldest_wins`, `multi_backend_slot_ordering`, `pick_skips_held_slot_in_favor_of_idle` |
| Routing policy (`SLOT_ROUTING_POLICY`) | `key_affinity_picks_idle_slot_running_key`, `lru_policy_ignores_key_on_pick`, `key_affinity_without_key_matches_lru_pick` |
| Restore gating in `acquire` | `restore_called_only_when_key_given`, `restore_prefers_kv_enabled_backend`, `restore_skipped_when_no_kv_enabled_backend` |
| Per-slot last-KV tracking (skip redundant restores) | `restore_skipped_when_slot_already_running_key`, `save_updates_last_kv_tracking`, `failed_restore_forgets_last_kv_tracking` |
| `save_after` semantics | `save_after_saves_and_marks_used`, `save_after_backend_500_returns_false_but_still_marks_used`, `save_after_other_error_propagates_and_keeps_slot_free` |
| Save auto-retry | `save_after_retries_until_success`, `save_after_retries_exhausted_propagates_error`, `save_after_retries_exhausted_500_returns_false`, `save_after_no_retry_when_retries_disabled` |
| Per-slot locking + timeout | `second_acquire_waits_until_release`, `acquire_times_out_when_slot_held` |
| Circuit breaker | `failed_backend_is_skipped_while_others_available`, `all_backends_down_fails_open`, `backend_cooldown_expires`, `report_failure_escalates_backoff`, `report_success_resets_cooldown_and_streak` |
| Probe recovery | `probe_down_backends_recovers_up_backend` |
| Runtime drain control | `drained_backend_is_skipped_while_others_available`, `drain_never_fail_opens`, `all_drained_acquire_fails_fast`, `report_success_on_drained_backend_keeps_drain`, `probe_round_skips_drained_backend`, `resume_rejoins_when_healthy`, `resume_waits_for_probe_when_unhealthy` |
| Retry on another backend | `acquire_excluding_picks_other_backend`, `acquire_excluding_respects_kv_flag` |
| Model-aware routing (per-backend `model_id`) | `model_routing_picks_only_matching_backend`, `model_routing_unknown_model_has_no_eligible_slot`, `model_routing_restore_lands_on_matching_backend`, `model_routing_down_matching_backend_fails`, `model_routing_excluding_respects_model`, `model_routing_save_filename_prefix`, `no_model_ids_every_backend_eligible` |
| PD task pools (`acquire_pd`, per-backend `role`) | `pd_pools_are_role_filtered`, `pd_kv_disabled_backend_excluded_from_its_pool`, `pd_pool_and_shared_nonempty_flags`, `pd_empty_pool_falls_open_to_fused_acquire`, `pd_role_accessor_reports_each_backend` |
| Per-basename KV file lock (save/restore serialization) | `save_after_same_key_serialized_across_backends`, `restore_and_save_same_key_never_overlap`, `saves_of_different_keys_run_in_parallel` |
