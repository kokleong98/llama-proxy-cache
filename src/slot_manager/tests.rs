use super::*;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream;
use lpcache_plugins::{JsonChat, RestoreOutcome, StreamChat};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize};
use std::time::Duration;
use tokio::sync::Mutex;

/// In-memory backend used to test selection/lock/save semantics.
struct TestClient {
    saves: Arc<Mutex<Vec<(usize, String)>>>,
    restores: Arc<Mutex<Vec<(usize, String)>>>,
    /// 0 = Ok(true), 1 = Ok(false) (backend 500), 2 = Err
    save_mode: Arc<AtomicU8>,
    /// The first N save calls return a transient `Err` (0 = disabled);
    /// later calls fall through to `save_mode`.
    save_fail_first_n: Arc<AtomicUsize>,
    /// true = Restored, false = Failed
    restore_ok: Arc<AtomicBool>,
    /// true = `get_model_id` answers (the backend is healthy for probe
    /// purposes), false = "unknown" (down).
    models_up: Arc<AtomicBool>,
    /// Shared in-flight wire-call tracker: pass the same `Arc` to the
    /// backends of a pair to observe their combined concurrency (the
    /// KV file-lock serialization tests).
    tracker: Arc<CallTracker>,
    /// Artificial wire-call duration (sleep instead of returning at
    /// once, so overlap between concurrent calls is observable).
    delay: Duration,
}

impl TestClient {
    fn new() -> Arc<Self> {
        Self::new_with(Arc::new(CallTracker::default()), Duration::ZERO)
    }

    /// A client whose mock wire calls are tracked by `tracker`
    /// (shareable across backends) and last `delay` long.
    fn new_with(tracker: Arc<CallTracker>, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            saves: Arc::new(Mutex::new(Vec::new())),
            restores: Arc::new(Mutex::new(Vec::new())),
            save_mode: Arc::new(AtomicU8::new(0)),
            save_fail_first_n: Arc::new(AtomicUsize::new(0)),
            restore_ok: Arc::new(AtomicBool::new(true)),
            models_up: Arc::new(AtomicBool::new(true)),
            tracker,
            delay,
        })
    }

    /// Test hook: make `get_model_id` answer "unknown" (probe-unhealthy).
    fn set_models_up(&self, up: bool) {
        self.models_up
            .store(up, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait]
impl LlamaBackend for TestClient {
    async fn save_slot(&self, slot_id: usize, basename: &str) -> Result<bool, BackendError> {
        let _track = self.tracker.enter();
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        self.saves
            .lock()
            .await
            .push((slot_id, basename.to_string()));
        if self
            .save_fail_first_n
            .load(std::sync::atomic::Ordering::SeqCst)
            > 0
        {
            self.save_fail_first_n
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            return Err(BackendError::Other("mock transient save error".into()));
        }
        match self.save_mode.load(std::sync::atomic::Ordering::SeqCst) {
            0 => Ok(true),
            1 => Ok(false),
            _ => Err(BackendError::Other("mock save error".into())),
        }
    }
    async fn restore_slot(&self, slot_id: usize, basename: &str) -> RestoreOutcome {
        let _track = self.tracker.enter();
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        self.restores
            .lock()
            .await
            .push((slot_id, basename.to_string()));
        if self.restore_ok.load(std::sync::atomic::Ordering::SeqCst) {
            RestoreOutcome::Restored
        } else {
            RestoreOutcome::Failed
        }
    }
    async fn get_model_id(&self) -> String {
        if self.models_up.load(std::sync::atomic::Ordering::SeqCst) {
            "test-model".into()
        } else {
            "unknown".into()
        }
    }
    async fn chat_stream(&self, _b: &Value, _s: Option<usize>) -> Result<StreamChat, BackendError> {
        Ok(StreamChat {
            status: 200,
            stream: Box::pin(stream::iter(vec![Ok::<Bytes, String>(Bytes::new())])),
        })
    }
    async fn chat_json(&self, _b: &Value, _s: Option<usize>) -> Result<JsonChat, BackendError> {
        Ok(JsonChat::Object(Value::Object(Default::default())))
    }
}

fn make(n_backends: usize, n_slots: usize) -> (Arc<SlotManager>, Vec<Arc<TestClient>>) {
    make_kv(n_backends, n_slots, vec![])
}

/// Like [`make`], but `no_kv[i]` disables KV save/restore on backend
/// `i` (backends not listed keep the default `kv_cache: true`).
fn make_kv(
    n_backends: usize,
    n_slots: usize,
    no_kv: Vec<usize>,
) -> (Arc<SlotManager>, Vec<Arc<TestClient>>) {
    let backends: Vec<BackendConf> = (0..n_backends)
        .map(|i| BackendConf {
            url: format!("http://b{i}"),
            n_slots,
            slot_save_path: None,
            kv_cache: !no_kv.contains(&i),
            model_id: None,
            role: BackendRole::Both,
        })
        .collect();
    let raw: Vec<Arc<TestClient>> = (0..n_backends).map(|_| TestClient::new()).collect();
    let clients: Vec<Arc<dyn LlamaBackend>> = raw
        .iter()
        .map(|c| Arc::clone(c) as Arc<dyn LlamaBackend>)
        .collect();
    let sm = Arc::new(
        SlotManager::new(&backends, clients)
            // keep retry-driven tests fast (the retry count stays at the
            // production default, only the delay shrinks to 1 ms)
            .with_save_retry(DEFAULT_SAVE_RETRIES, Duration::from_millis(1)),
    );
    (sm, raw)
}

/// Like [`make`], but with the given slot routing policy.
fn make_policy(
    n_backends: usize,
    n_slots: usize,
    policy: RoutingPolicy,
) -> (Arc<SlotManager>, Vec<Arc<TestClient>>) {
    let backends: Vec<BackendConf> = (0..n_backends)
        .map(|i| BackendConf {
            url: format!("http://b{i}"),
            n_slots,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        })
        .collect();
    let raw: Vec<Arc<TestClient>> = (0..n_backends).map(|_| TestClient::new()).collect();
    let clients: Vec<Arc<dyn LlamaBackend>> = raw
        .iter()
        .map(|c| Arc::clone(c) as Arc<dyn LlamaBackend>)
        .collect();
    let sm = Arc::new(
        SlotManager::new(&backends, clients)
            .with_save_retry(DEFAULT_SAVE_RETRIES, Duration::from_millis(1))
            .with_routing_policy(policy),
    );
    (sm, raw)
}

/// Like [`make`], but with explicit per-backend PD roles (`roles[i]`) and
/// KV flags (`no_kv[i]` disables KV save/restore on backend `i`).
fn make_roles(
    roles: Vec<BackendRole>,
    n_slots: usize,
    no_kv: Vec<usize>,
) -> (Arc<SlotManager>, Vec<Arc<TestClient>>) {
    let n_backends = roles.len();
    let backends: Vec<BackendConf> = (0..n_backends)
        .map(|i| BackendConf {
            url: format!("http://b{i}"),
            n_slots,
            slot_save_path: None,
            kv_cache: !no_kv.contains(&i),
            model_id: None,
            role: roles[i],
        })
        .collect();
    let raw: Vec<Arc<TestClient>> = (0..n_backends).map(|_| TestClient::new()).collect();
    let clients: Vec<Arc<dyn LlamaBackend>> = raw
        .iter()
        .map(|c| Arc::clone(c) as Arc<dyn LlamaBackend>)
        .collect();
    let sm = Arc::new(SlotManager::new(&backends, clients));
    (sm, raw)
}

#[tokio::test]
async fn free_slot_picked_first_in_order() {
    let (sm, _) = make(1, 3);
    // never used -> always the first slot
    let g1 = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g1.slot, GSlot { be: 0, slot: 0 });
    sm.release(g1);
    let g2 = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g2.slot, GSlot { be: 0, slot: 0 });
    sm.release(g2);
}

#[tokio::test]
async fn used_slots_are_skipped_then_oldest_wins() {
    let (sm, _raw) = make(1, 3);
    // mark slot 0 and slot 1 used, slot 0 older
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 100);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 1 }, 200);
    let g = sm.acquire(None, "m").await.unwrap();
    // slot 2 is still free -> picked before any LRU logic
    assert_eq!(g.slot, GSlot { be: 0, slot: 2 });
    sm.release(g);
    // now all used -> oldest (slot 0) is picked
    sm.set_last_used_for_test(GSlot { be: 0, slot: 2 }, 300);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn multi_backend_slot_ordering() {
    let (sm, _) = make(2, 2);
    // mark all of backend 0 used
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 10);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 1 }, 20);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn pd_pools_are_role_filtered() {
    // backend 0 = prefill, backend 1 = decode (one slot each).
    let (sm, _) = make_roles(vec![BackendRole::Prefill, BackendRole::Decode], 1, vec![]);
    // the prefill pool resolves to backend 0
    let p = sm.acquire_pd(PdTask::Prefill, None, "m").await.unwrap();
    assert_eq!(p.slot, GSlot { be: 0, slot: 0 });
    sm.release(p);
    // the decode pool resolves to backend 1
    let d = sm.acquire_pd(PdTask::Decode, None, "m").await.unwrap();
    assert_eq!(d.slot, GSlot { be: 1, slot: 0 });
    sm.release(d);
}

#[tokio::test]
async fn pd_kv_disabled_backend_excluded_from_its_pool() {
    // backend 0 = prefill but kv disabled; backend 1 = decode (kv on).
    let (sm, _) = make_roles(vec![BackendRole::Prefill, BackendRole::Decode], 1, vec![0]);
    // the prefill pool is empty (its only slot is kv-disabled)
    assert!(!sm.pd_pool_nonempty(PdTask::Prefill));
    assert!(sm.pd_pool_nonempty(PdTask::Decode));
    // acquiring a prefill slot fails (nothing eligible)
    assert!(sm.acquire_pd(PdTask::Prefill, None, "m").await.is_err());
    // the decode slot is still reachable
    let d = sm.acquire_pd(PdTask::Decode, None, "m").await.unwrap();
    assert_eq!(d.slot, GSlot { be: 1, slot: 0 });
    sm.release(d);
}

#[tokio::test]
async fn pd_pool_and_shared_nonempty_flags() {
    // all-both: both pools and the shared pool are non-empty
    let (sm, _) = make_roles(vec![BackendRole::Both, BackendRole::Both], 1, vec![]);
    assert!(sm.pd_pool_nonempty(PdTask::Prefill));
    assert!(sm.pd_pool_nonempty(PdTask::Decode));
    assert!(sm.shared_pool_nonempty());
    // prefill + decode (no `both`): shared pool empty, both pools non-empty
    let (sm, _) = make_roles(vec![BackendRole::Prefill, BackendRole::Decode], 1, vec![]);
    assert!(sm.pd_pool_nonempty(PdTask::Prefill));
    assert!(sm.pd_pool_nonempty(PdTask::Decode));
    assert!(!sm.shared_pool_nonempty());
}

#[tokio::test]
async fn pd_empty_pool_falls_open_to_fused_acquire() {
    // prefill-only deployment: the decode pool is empty.
    let (sm, _) = make_roles(vec![BackendRole::Prefill], 2, vec![]);
    assert!(!sm.pd_pool_nonempty(PdTask::Decode));
    assert!(sm.pd_pool_nonempty(PdTask::Prefill));
    // a decode acquire fails fast (nothing eligible) ...
    assert!(sm.acquire_pd(PdTask::Decode, None, "m").await.is_err());
    // ... but the fused acquire still serves the (full) pool.
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn pd_role_accessor_reports_each_backend() {
    let (sm, _) = make_roles(
        vec![BackendRole::Prefill, BackendRole::Both, BackendRole::Decode],
        1,
        vec![],
    );
    assert_eq!(sm.role(0), BackendRole::Prefill);
    assert_eq!(sm.role(1), BackendRole::Both);
    assert_eq!(sm.role(2), BackendRole::Decode);
}

/// Shared setup for the routing-policy tests: slot 0 runs "k" (older),
/// slot 1 runs "other" (younger) — under `lru`, a repeat of "k" would
/// be picked on slot 1 (the LRU slot) and need a real restore.
async fn two_slots_with_keys(sm: &Arc<SlotManager>) {
    let g1 = sm.acquire(Some("k"), "m").await.unwrap();
    assert_eq!(g1.slot, GSlot { be: 0, slot: 0 });
    let s1 = g1.slot;
    sm.release(g1);
    sm.mark_used(s1);
    let g2 = sm.acquire(Some("other"), "m").await.unwrap();
    assert_eq!(g2.slot, GSlot { be: 0, slot: 1 });
    let s2 = g2.slot;
    sm.release(g2);
    sm.mark_used(s2);
    // make slot 1 the LRU pick (slot 0 is "newer")
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 1000);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 1 }, 500);
}

#[tokio::test]
async fn key_affinity_picks_idle_slot_running_key() {
    let (sm, raw) = make_policy(1, 2, RoutingPolicy::KeyAffinity);
    two_slots_with_keys(&sm).await;
    // key_affinity: the idle slot running "k" wins before the LRU tier
    let g = sm.acquire(Some("k"), "m").await.unwrap();
    assert_eq!(
        g.slot,
        GSlot { be: 0, slot: 0 },
        "the key-affinity pick must prefer the slot running the key"
    );
    // the post-pick skip counts as restored...
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    // ...but issues no redundant restore wire call (2 = the two
    // restores of the setup)
    assert_eq!(raw[0].restores.lock().await.len(), 2);
    sm.release(g);
}

#[tokio::test]
async fn lru_policy_ignores_key_on_pick() {
    let (sm, raw) = make_policy(1, 2, RoutingPolicy::Lru);
    two_slots_with_keys(&sm).await;
    // lru (the default): the key never influences the pick — the
    // oldest slot (slot 1, running "other") wins and the restore is
    // actually issued there
    let g = sm.acquire(Some("k"), "m").await.unwrap();
    assert_eq!(
        g.slot,
        GSlot { be: 0, slot: 1 },
        "the lru pick must ignore the key"
    );
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    assert_eq!(raw[0].restores.lock().await.len(), 3);
    sm.release(g);
}

#[tokio::test]
async fn key_affinity_without_key_matches_lru_pick() {
    // no restore key: the policy has no effect (free-first ordering)
    let (sm, raw) = make_policy(1, 2, RoutingPolicy::KeyAffinity);
    let g1 = sm.acquire(None, "m").await.unwrap();
    let s1 = g1.slot;
    sm.release(g1);
    sm.mark_used(s1);
    let g2 = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g2.slot, GSlot { be: 0, slot: 1 }, "free slot first");
    assert!(raw[0].restores.lock().await.is_empty());
    sm.release(g2);
}
#[tokio::test]
async fn restore_called_only_when_key_given() {
    let (sm, raw) = make(1, 2);
    let g = sm.acquire(Some("key-abcdef0123456789"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    assert!(g.restore_call, "the restore API call was made");
    // the call's duration is timed and reported (a non-negative number)
    assert!(g.restore_ms.is_some() && g.restore_ms.unwrap() >= 0.0);
    sm.release(g);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.restored, None);
    assert!(!g.restore_call, "no restore attempted, no call");
    assert!(g.restore_ms.is_none(), "no call -> no duration");
    sm.release(g);

    let c = &raw[0];
    let restores = c.restores.lock().await.clone();
    assert_eq!(
        restores,
        vec![(0usize, "m_key-abcdef0123456789".to_string())]
    );

    // restore failure is reported, not swallowed
    raw[0]
        .restore_ok
        .store(false, std::sync::atomic::Ordering::SeqCst);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 1);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 1 }, 2);
    let g = sm.acquire(Some("k2"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Failed));
    assert!(g.restore_call, "the failing call was made");
    assert!(
        g.restore_ms.is_some(),
        "the failing call's duration is timed"
    );
    sm.release(g);
}

#[tokio::test]
async fn restore_skipped_when_slot_already_running_key() {
    let (sm, raw) = make(1, 2);
    // first acquire: slot 0 does not run k1 yet -> the restore is issued
    let g = sm.acquire(Some("k1"), "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    assert!(g.restore_call, "first time: the API call was made");
    assert!(
        g.restore_ms.is_some(),
        "first time: the call's duration is timed"
    );
    sm.release(g);
    // second acquire, same key: the slot is already running k1 (the
    // successful restore recorded it) -> no second backend call, but the
    // guard still reports the slot as restored
    let g = sm.acquire(Some("k1"), "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    assert!(!g.restore_call, "already running: no second API call");
    assert!(
        g.restore_ms.is_none(),
        "already running: no call -> no duration"
    );
    sm.release(g);
    assert_eq!(
        *raw[0].restores.lock().await,
        vec![(0usize, "m_k1".to_string())]
    );
    // a different key is never skipped
    let g = sm.acquire(Some("k2"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    assert!(g.restore_call, "a different key still calls the backend");
    assert!(
        g.restore_ms.is_some(),
        "a different key: the call's duration is timed"
    );
    sm.release(g);
    assert_eq!(
        *raw[0].restores.lock().await,
        vec![(0usize, "m_k1".to_string()), (0usize, "m_k2".to_string())]
    );
}

#[tokio::test]
async fn save_updates_last_kv_tracking() {
    let (sm, raw) = make(1, 1);
    // a successful save leaves the slot running exactly `key`
    let out = sm
        .save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
        .await
        .unwrap();
    assert!(out.ok);
    assert!(out.call_ms >= 0.0);
    assert_eq!(
        sm.last_kv_for_test(GSlot { be: 0, slot: 0 }),
        Some("k1".to_string())
    );
    // a later restore of the same key into the same slot is skipped
    let g = sm.acquire(Some("k1"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    assert!(raw[0].restores.lock().await.is_empty());
    // ... but a different key is still restored
    let g = sm.acquire(Some("k2"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    assert_eq!(
        *raw[0].restores.lock().await,
        vec![(0usize, "m_k2".to_string())]
    );
}

#[tokio::test]
async fn failed_restore_forgets_last_kv_tracking() {
    let (sm, raw) = make(1, 1);
    // a failed restore leaves the slot's KV state unknown -> the
    // tracking must be cleared so a later restore of the same key is
    // not wrongly skipped
    raw[0]
        .restore_ok
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let g = sm.acquire(Some("k1"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Failed));
    sm.release(g);
    assert_eq!(sm.last_kv_for_test(GSlot { be: 0, slot: 0 }), None);
    raw[0]
        .restore_ok
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let g = sm.acquire(Some("k1"), "m").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    // both attempts reached the backend (the first failed, the second
    // was re-issued because the tracking had been cleared)
    assert_eq!(
        *raw[0].restores.lock().await,
        vec![(0usize, "m_k1".to_string()), (0usize, "m_k1".to_string())]
    );
    assert_eq!(
        sm.last_kv_for_test(GSlot { be: 0, slot: 0 }),
        Some("k1".to_string())
    );
}

#[tokio::test]
async fn restore_prefers_kv_enabled_backend() {
    // backend 0 has kv_cache disabled -> the restore must land on
    // backend 1 even though backend 0's slots are "older"
    let (sm, raw) = make_kv(2, 1, vec![0]);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 1);
    sm.set_last_used_for_test(GSlot { be: 1, slot: 0 }, 2);
    let g = sm.acquire(Some("key-kv1234567890abcd"), "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    assert!(raw[0].restores.lock().await.is_empty());
    assert_eq!(
        *raw[1].restores.lock().await,
        vec![(0usize, "m_key-kv1234567890abcd".to_string())]
    );
}

#[tokio::test]
async fn restore_skipped_when_no_kv_enabled_backend() {
    let (sm, raw) = make_kv(2, 1, vec![0, 1]);
    let g = sm.acquire(Some("key-kv1234567890abcd"), "m").await.unwrap();
    // a slot is still acquired (full prefill), but no restore is issued
    assert_eq!(g.restored, None);
    sm.release(g);
    assert!(raw[0].restores.lock().await.is_empty());
    assert!(raw[1].restores.lock().await.is_empty());
}

#[tokio::test]
async fn acquire_excluding_respects_kv_flag() {
    // both backends kv-enabled: excluding backend 0 restores on 1
    let (sm, raw) = make_kv(2, 1, vec![]);
    let g = sm.acquire_excluding(0, Some("k1"), "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    assert!(raw[0].restores.lock().await.is_empty());
    assert_eq!(
        *raw[1].restores.lock().await,
        vec![(0usize, "m_k1".to_string())]
    );

    // backend 1 kv-disabled: the exclusion still works, the restore is
    // dropped (no other kv-enabled backend), and it is not an error
    let (sm, raw) = make_kv(2, 1, vec![1]);
    let g = sm.acquire_excluding(0, Some("k2"), "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    assert_eq!(g.restored, None);
    sm.release(g);
    assert!(raw[1].restores.lock().await.is_empty());
}

#[tokio::test]
async fn save_after_saves_and_marks_used() {
    let (sm, raw) = make(1, 2);
    let out = sm
        .save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
        .await
        .unwrap();
    assert!(out.ok);
    // the save API call duration is reported (a single attempt here)
    assert!(out.call_ms >= 0.0);
    let saves = raw[0].saves.lock().await.clone();
    assert_eq!(saves, vec![(0usize, "m_k1".to_string())]);
    // slot 0 now used -> next free pick is slot 1
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 1 });
    sm.release(g);
}

#[tokio::test]
async fn save_after_backend_500_returns_false_but_still_marks_used() {
    let (sm, raw) = make(1, 2);
    raw[0]
        .save_mode
        .store(1, std::sync::atomic::Ordering::SeqCst);
    assert!(
        !sm.save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
            .await
            .unwrap()
            .ok
    );
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 1 });
    sm.release(g);
}

#[tokio::test]
async fn save_after_other_error_propagates_and_keeps_slot_free() {
    let (sm, raw) = make(1, 2);
    raw[0]
        .save_mode
        .store(2, std::sync::atomic::Ordering::SeqCst);
    assert!(
        sm.save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
            .await
            .is_err()
    );
    // last_used not updated -> slot 0 still "free"
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn save_after_retries_until_success() {
    let (sm, raw) = make(1, 2);
    // first two saves fail transiently, the third succeeds
    raw[0]
        .save_fail_first_n
        .store(2, std::sync::atomic::Ordering::SeqCst);
    // 2 failed attempts + 1 successful attempt: the reported duration
    // covers all three API calls
    let out = sm
        .save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
        .await
        .unwrap();
    assert!(out.ok);
    assert!(out.call_ms >= 0.0);
    // 2 failed attempts + 1 successful attempt
    let saves = raw[0].saves.lock().await.clone();
    assert_eq!(
        saves,
        vec![
            (0usize, "m_k1".to_string()),
            (0usize, "m_k1".to_string()),
            (0usize, "m_k1".to_string())
        ]
    );
    // the successful save marked slot 0 used
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 1 });
    sm.release(g);
}

#[tokio::test]
async fn save_after_retries_exhausted_propagates_error() {
    let (sm, raw) = make(1, 2);
    raw[0]
        .save_mode
        .store(2, std::sync::atomic::Ordering::SeqCst); // always Err
    assert!(
        sm.save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
            .await
            .is_err()
    );
    // 1 initial attempt + the configured retries
    assert_eq!(raw[0].saves.lock().await.len(), 1 + DEFAULT_SAVE_RETRIES);
    // last_used not updated -> slot 0 still "free"
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn save_after_retries_exhausted_500_returns_false() {
    let (sm, raw) = make(1, 2);
    raw[0]
        .save_mode
        .store(1, std::sync::atomic::Ordering::SeqCst); // always Ok(false)
    // all attempts (initial + retries) 500'd: the duration is the sum
    // over every API call that was made
    let out = sm
        .save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
        .await
        .unwrap();
    assert!(!out.ok);
    assert!(out.call_ms >= 0.0);
    assert_eq!(raw[0].saves.lock().await.len(), 1 + DEFAULT_SAVE_RETRIES);
    // a failed (500) save still marks the slot used
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 1 });
    sm.release(g);
}

#[tokio::test]
async fn save_after_no_retry_when_retries_disabled() {
    let backends = vec![BackendConf {
        url: "http://b0".to_string(),
        n_slots: 1,
        slot_save_path: None,
        kv_cache: true,
        model_id: None,
        role: BackendRole::Both,
    }];
    let client = TestClient::new();
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm =
        Arc::new(SlotManager::new(&backends, clients).with_save_retry(0, Duration::from_millis(1)));
    client
        .save_mode
        .store(2, std::sync::atomic::Ordering::SeqCst);
    assert!(
        sm.save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
            .await
            .is_err()
    );
    // only the initial attempt, no retries
    assert_eq!(client.saves.lock().await.len(), 1);
}

#[tokio::test]
async fn second_acquire_waits_until_release() {
    let (sm, _) = make(1, 1);
    let g1 = sm.acquire(None, "m").await.unwrap();
    let sm2 = Arc::clone(&sm);
    let t = tokio::spawn(async move { sm2.acquire(None, "m").await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!t.is_finished(), "second acquire should be blocked");
    sm.release(g1);
    let g2 = t.await.unwrap().unwrap();
    assert_eq!(g2.slot, GSlot { be: 0, slot: 0 });
    sm.release(g2);
}

#[tokio::test]
async fn acquire_times_out_when_slot_held() {
    let backends = vec![BackendConf {
        url: "http://b0".to_string(),
        n_slots: 1,
        slot_save_path: None,
        kv_cache: true,
        model_id: None,
        role: BackendRole::Both,
    }];
    let client = TestClient::new();
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(
        SlotManager::new(&backends, clients).with_acquire_timeout(Duration::from_millis(100)),
    );
    let _permit = sm.hold_slot_for_test(GSlot { be: 0, slot: 0 }).await;
    let res = sm.acquire(None, "m").await;
    assert!(matches!(res, Err(AcquireTimeout)));
}

#[tokio::test]
async fn failed_backend_is_skipped_while_others_available() {
    let (sm, _) = make(2, 2);
    sm.report_failure(GSlot { be: 0, slot: 0 });
    // free-first path: backend 0's slots are ineligible
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
    // LRU path: all used -> oldest among eligible (still backend 1)
    sm.set_last_used_for_test(GSlot { be: 1, slot: 0 }, 100);
    sm.set_last_used_for_test(GSlot { be: 1, slot: 1 }, 200);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn all_backends_down_fails_open() {
    let (sm, _) = make(2, 1);
    sm.report_failure(GSlot { be: 0, slot: 0 });
    sm.report_failure(GSlot { be: 1, slot: 0 });
    // everything cooling -> still pick something (first slot in order)
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn pick_skips_held_slot_in_favor_of_idle() {
    let (sm, _) = make(1, 3);
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 100); // oldest
    sm.set_last_used_for_test(GSlot { be: 0, slot: 1 }, 200);
    // hold the oldest slot; selection must not wait on it
    let _permit = sm.hold_slot_for_test(GSlot { be: 0, slot: 0 }).await;
    // free + idle -> slot 2 (the only never-used slot)
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 2 });
    sm.release(g);
    // all used; oldest slot 0 is busy, slots 1+2 idle -> LRU among idle
    sm.set_last_used_for_test(GSlot { be: 0, slot: 2 }, 300);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 1 });
    sm.release(g);
}

#[tokio::test]
async fn backend_cooldown_expires() {
    let backends = vec![
        BackendConf {
            url: "http://b0".to_string(),
            n_slots: 1,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        },
        BackendConf {
            url: "http://b1".to_string(),
            n_slots: 1,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        },
    ];
    let raw: Vec<Arc<TestClient>> = vec![TestClient::new(), TestClient::new()];
    let clients: Vec<Arc<dyn LlamaBackend>> = raw
        .iter()
        .map(|c| Arc::clone(c) as Arc<dyn LlamaBackend>)
        .collect();
    let sm = Arc::new(
        SlotManager::new(&backends, clients).with_backend_cooldown(Duration::from_millis(50)),
    );
    sm.report_failure(GSlot { be: 0, slot: 0 });
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
    // after the cooldown, backend 0 is eligible again (it is free)
    tokio::time::sleep(Duration::from_millis(80)).await;
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

fn cooldown_secs_left(sm: &SlotManager, be: usize) -> f64 {
    let until = sm.down_until_for_test(be);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        * 1e9;
    (until as f64 - now) / 1e9
}

#[tokio::test]
async fn report_failure_escalates_backoff() {
    let (sm, _) = make(1, 1); // default 5 s base cooldown
    let g = GSlot { be: 0, slot: 0 };
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 5.0).abs() < 0.05);
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 10.0).abs() < 0.05);
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 20.0).abs() < 0.05);
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 40.0).abs() < 0.05);
    // capped at 60 s
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 60.0).abs() < 0.05);
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 60.0).abs() < 0.05);
    assert_eq!(sm.failure_streak_for_test(0), 6);
}

#[tokio::test]
async fn report_success_resets_cooldown_and_streak() {
    let (sm, _) = make(1, 1);
    let g = GSlot { be: 0, slot: 0 };
    sm.report_failure(g);
    sm.report_failure(g); // streak 2 -> 10 s
    assert!((cooldown_secs_left(&sm, 0) - 10.0).abs() < 0.05);
    sm.report_success(g);
    assert_eq!(sm.down_until_for_test(0), 0);
    assert_eq!(sm.failure_streak_for_test(0), 0);
    // next failure starts the ladder again
    sm.report_failure(g);
    assert!((cooldown_secs_left(&sm, 0) - 5.0).abs() < 0.05);
}

#[tokio::test]
async fn probe_down_backends_recovers_up_backend() {
    let (sm, _) = make(2, 1);
    sm.report_failure(GSlot { be: 1, slot: 0 });
    assert!(sm.down_until_for_test(1) > 0);
    // TestClient answers /v1/models, so one probe round recovers it
    let recovered = sm.probe_down_backends().await;
    assert_eq!(recovered, 1);
    assert_eq!(sm.down_until_for_test(1), 0);
    assert_eq!(sm.failure_streak_for_test(1), 0);
    // healthy backends are not counted
    assert_eq!(sm.probe_down_backends().await, 0);
}

#[tokio::test]
async fn drained_backend_is_skipped_while_others_available() {
    let (sm, _) = make(2, 2);
    sm.drain(0);
    // free-first path: backend 0's slots are ineligible
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
    // LRU path: all used -> still only backend 1
    sm.set_last_used_for_test(GSlot { be: 1, slot: 0 }, 100);
    sm.set_last_used_for_test(GSlot { be: 1, slot: 1 }, 200);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn drain_never_fail_opens() {
    let (sm, _) = make(2, 1);
    // be1 drained + be0 in failure cooldown: every backend is out of
    // the pool, but the all-down fail-open path may only route into
    // the *non-drained* backend, never the drained one.
    sm.drain(1);
    sm.report_failure(GSlot { be: 0, slot: 0 });
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn all_drained_acquire_fails_fast() {
    let (sm, _) = make(2, 1);
    sm.drain(0);
    sm.drain(1);
    // no slot is eligible -> immediate error, no acquire-timeout wait
    let t0 = std::time::Instant::now();
    let res = sm.acquire(None, "m").await;
    assert!(matches!(res, Err(AcquireTimeout)));
    assert!(t0.elapsed() < Duration::from_secs(1), "must fail fast");
}

#[tokio::test]
async fn report_success_on_drained_backend_keeps_drain() {
    let (sm, _) = make(1, 1);
    sm.drain(0);
    // an in-flight request finishing on the drained backend must not
    // pull it back into rotation
    sm.report_success(GSlot { be: 0, slot: 0 });
    assert!(sm.drained_for_test(0));
    assert!(sm.down_until_for_test(0) > 0, "still excluded");
    let res = sm.acquire(None, "m").await;
    assert!(matches!(res, Err(AcquireTimeout)));
    // the drain sentinel must survive connection failures too
    sm.report_failure(GSlot { be: 0, slot: 0 });
    assert_eq!(sm.failure_streak_for_test(0), 0);
}

#[tokio::test]
async fn probe_round_skips_drained_backend() {
    let (sm, _) = make(2, 1);
    sm.drain(1);
    // the probe loop must not count a drained backend as recovered,
    // even though it answers /v1/models
    assert_eq!(sm.probe_down_backends().await, 0);
    assert!(sm.drained_for_test(1));
    assert!(sm.down_until_for_test(1) > 0, "still excluded");
}

#[tokio::test]
async fn resume_rejoins_when_healthy() {
    let (sm, _) = make(2, 1);
    sm.drain(1);
    let rejoined = sm.resume(1).await;
    assert!(rejoined, "a healthy backend must re-join immediately");
    assert!(!sm.drained_for_test(1));
    assert_eq!(sm.down_until_for_test(1), 0);
    // eligible again (be0's slot is used, so be1's free slot wins)
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 1);
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn resume_waits_for_probe_when_unhealthy() {
    let (sm, raw) = make(2, 1);
    sm.drain(1);
    raw[1].set_models_up(false);
    let rejoined = sm.resume(1).await;
    assert!(!rejoined, "an unhealthy probe must not re-join");
    assert!(!sm.drained_for_test(1));
    assert!(
        sm.down_until_for_test(1) > 0,
        "the sentinel stays until the backend answers /v1/models"
    );
    // still excluded from selection while it stays out of the pool
    let g = sm.acquire(None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
    // the backend recovers; the next probe round (the 1 s loop)
    // re-joins it
    raw[1].set_models_up(true);
    assert_eq!(sm.probe_down_backends().await, 1);
    assert_eq!(sm.down_until_for_test(1), 0);
}

#[tokio::test]
async fn acquire_excluding_picks_other_backend() {
    let (sm, _) = make(2, 1);
    let g = sm.acquire_excluding(0, None, "m").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
    // single backend: no retry target -> fails fast, no 300 s wait
    let (single, _) = make(1, 1);
    let t0 = std::time::Instant::now();
    assert!(single.acquire_excluding(0, None, "m").await.is_err());
    assert!(t0.elapsed() < Duration::from_secs(1));
}

/// Like [`make`], but with per-backend `model_id`s (model-aware routing
/// enabled when `models` is non-empty and covers every backend).
fn make_models(
    n_backends: usize,
    n_slots: usize,
    models: &[&str],
) -> (Arc<SlotManager>, Vec<Arc<TestClient>>) {
    let backends: Vec<BackendConf> = (0..n_backends)
        .map(|i| BackendConf {
            url: format!("http://b{i}"),
            n_slots,
            slot_save_path: None,
            kv_cache: true,
            model_id: if models.is_empty() {
                None
            } else {
                Some(models[i].to_string())
            },
            role: BackendRole::Both,
        })
        .collect();
    let raw: Vec<Arc<TestClient>> = (0..n_backends).map(|_| TestClient::new()).collect();
    let clients: Vec<Arc<dyn LlamaBackend>> = raw
        .iter()
        .map(|c| Arc::clone(c) as Arc<dyn LlamaBackend>)
        .collect();
    let sm = Arc::new(
        SlotManager::new(&backends, clients)
            .with_save_retry(DEFAULT_SAVE_RETRIES, Duration::from_millis(1)),
    );
    (sm, raw)
}

#[tokio::test]
async fn model_routing_picks_only_matching_backend() {
    let (sm, _) = make_models(2, 1, &["m1", "m2"]);
    let g = sm.acquire(None, "m1").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 }, "m1 -> backend 0");
    sm.release(g);
    let g = sm.acquire(None, "m2").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 }, "m2 -> backend 1");
    sm.release(g);
    // matching is case-insensitive
    let g = sm.acquire(None, "M1").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn model_routing_unknown_model_has_no_eligible_slot() {
    let (sm, _) = make_models(2, 1, &["m1", "m2"]);
    // a model no backend serves: no slot is eligible (fail-closed, not
    // a panic) — the app turns this into a 404 before the acquire
    let t0 = std::time::Instant::now();
    assert!(sm.acquire(None, "m3").await.is_err());
    assert!(t0.elapsed() < Duration::from_secs(1), "fails fast");
}

#[tokio::test]
async fn model_routing_restore_lands_on_matching_backend() {
    let (sm, raw) = make_models(2, 1, &["m1", "m2"]);
    // make backend 1 the LRU pick (it is "older") so the model
    // filter — not the pick order — decides
    sm.set_last_used_for_test(GSlot { be: 0, slot: 0 }, 2);
    sm.set_last_used_for_test(GSlot { be: 1, slot: 0 }, 1);
    let g = sm.acquire(Some("k1"), "m1").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    assert_eq!(
        *raw[0].restores.lock().await,
        vec![(0usize, "m1_k1".to_string())]
    );
    assert!(raw[1].restores.lock().await.is_empty());
}

#[tokio::test]
async fn model_routing_down_matching_backend_fails() {
    let (sm, _) = make_models(2, 1, &["m1", "m2"]);
    // backend 0 (m1) is down, backend 1 (m2) is up: an m1 request has
    // no eligible slot — it must not fall back to the m2 backend
    sm.report_failure(GSlot { be: 0, slot: 0 });
    let t0 = std::time::Instant::now();
    assert!(sm.acquire(None, "m1").await.is_err());
    assert!(t0.elapsed() < Duration::from_secs(1), "fails fast");
    // m2 keeps working
    let g = sm.acquire(None, "m2").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 1, slot: 0 });
    sm.release(g);
}

#[tokio::test]
async fn model_routing_excluding_respects_model() {
    let (sm, raw) = make_models(2, 1, &["m1", "m2"]);
    let g = sm.acquire_excluding(1, None, "m1").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
    // excluding the only backend serving the model -> no slot
    let t0 = std::time::Instant::now();
    assert!(sm.acquire_excluding(0, None, "m1").await.is_err());
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert!(raw[1].restores.lock().await.is_empty());
}

#[tokio::test]
async fn model_routing_save_filename_prefix() {
    let (sm, raw) = make_models(2, 1, &["My-Model", "other"]);
    let out = sm
        .save_after(GSlot { be: 0, slot: 0 }, "k1", "my-model")
        .await
        .unwrap();
    assert!(out.ok);
    assert_eq!(
        *raw[0].saves.lock().await,
        vec![(0usize, "my-model_k1".to_string())]
    );
    assert!(raw[1].saves.lock().await.is_empty());
}

#[tokio::test]
async fn no_model_ids_every_backend_eligible() {
    // legacy mode (no model_id fields): the model argument is only a
    // filename prefix, every backend stays eligible
    let (sm, raw) = make_models(2, 1, &[]);
    let g = sm.acquire(None, "whatever").await.unwrap();
    assert_eq!(g.slot, GSlot { be: 0, slot: 0 });
    sm.release(g);
    let g = sm.acquire(Some("k1"), "whatever").await.unwrap();
    assert_eq!(g.restored, Some(RestoreOutcome::Restored));
    sm.release(g);
    assert_eq!(
        *raw[0].restores.lock().await,
        vec![(0usize, "whatever_k1".to_string())]
    );
}

/// Counts in-flight mock wire calls and records their peak concurrency.
#[derive(Default)]
struct CallTracker {
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}

impl CallTracker {
    fn enter(&self) -> TrackGuard<'_> {
        let n = self
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.peak.fetch_max(n, std::sync::atomic::Ordering::SeqCst);
        TrackGuard(self)
    }

    fn in_flight(&self) -> usize {
        self.in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Decrements the tracker when dropped (end of a mock wire call).
struct TrackGuard<'a>(&'a CallTracker);

impl Drop for TrackGuard<'_> {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Two backends (one slot each) whose mock wire calls share a single
/// [`CallTracker`] and last `delay` — the PD-disaggregation shape
/// (backends sharing one `--slot-save-path` dir) in which a concurrent
/// save/restore of the same KV file aborts the restoring backend.
fn make_tracked_pair(
    delay: Duration,
) -> (
    Arc<SlotManager>,
    Arc<TestClient>,
    Arc<TestClient>,
    Arc<CallTracker>,
) {
    let tracker = Arc::new(CallTracker::default());
    let c0 = TestClient::new_with(Arc::clone(&tracker), delay);
    let c1 = TestClient::new_with(Arc::clone(&tracker), delay);
    let backends: Vec<BackendConf> = (0..2)
        .map(|i| BackendConf {
            url: format!("http://b{i}"),
            n_slots: 1,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        })
        .collect();
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(SlotManager::new(&backends, clients));
    (sm, c0, c1, tracker)
}

/// Regression for the PD-disaggregation backend crash (llama.cpp's
/// non-atomic save racing an asserting load): two backends sharing a
/// save dir must never run wire calls for the same KV basename
/// concurrently. The per-basename file lock serializes the two saves —
/// peak in-flight stays 1 (without it the 40 ms mock calls overlap).
#[tokio::test]
async fn save_after_same_key_serialized_across_backends() {
    let (sm, c0, c1, tracker) = make_tracked_pair(Duration::from_millis(40));
    let (r0, r1) = tokio::join!(
        sm.save_after(GSlot { be: 0, slot: 0 }, "k1", "m"),
        sm.save_after(GSlot { be: 1, slot: 0 }, "k1", "m"),
    );
    assert!(r0.unwrap().ok && r1.unwrap().ok);
    assert_eq!(tracker.peak(), 1);
    assert_eq!(
        c0.saves.lock().await.as_slice(),
        [(0usize, "m_k1".to_string())]
    );
    assert_eq!(
        c1.saves.lock().await.as_slice(),
        [(0usize, "m_k1".to_string())]
    );
}

/// The exact crash pair: backend 0 saves key `k1` while backend 1
/// restores `k1` (the PD handoff). The save is waited on until it is
/// genuinely in flight, so the restore necessarily attempts the same
/// basename while the lock is held — peak in-flight must stay 1.
#[tokio::test]
async fn restore_and_save_same_key_never_overlap() {
    let (sm, _c0, _c1, tracker) = make_tracked_pair(Duration::from_millis(40));
    let sm2 = Arc::clone(&sm);
    let saver = tokio::spawn(async move {
        sm2.save_after(GSlot { be: 0, slot: 0 }, "k1", "m")
            .await
            .unwrap()
    });
    // Wait until the save is inside the mock wire call.
    tokio::time::timeout(Duration::from_millis(500), async {
        while tracker.in_flight() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the save must start");
    // Restore the same key on the other backend (direct slot acquire —
    // no pool pick involved).
    let guard = sm
        .acquire_slot(GSlot { be: 1, slot: 0 }, Some("k1"), "m")
        .await
        .unwrap();
    assert_eq!(guard.slot, GSlot { be: 1, slot: 0 });
    assert_eq!(guard.restored, Some(RestoreOutcome::Restored));
    drop(guard);
    assert!(saver.await.unwrap().ok);
    assert_eq!(tracker.peak(), 1);
}

/// The lock is per basename, not global: saves of *different* keys on
/// different backends overlap freely (peak in-flight is 2).
#[tokio::test]
async fn saves_of_different_keys_run_in_parallel() {
    let (sm, _c0, _c1, tracker) = make_tracked_pair(Duration::from_millis(40));
    let (r0, r1) = tokio::join!(
        sm.save_after(GSlot { be: 0, slot: 0 }, "k1", "m"),
        sm.save_after(GSlot { be: 1, slot: 0 }, "k2", "m"),
    );
    assert!(r0.unwrap().ok && r1.unwrap().ok);
    assert_eq!(tracker.peak(), 2);
}
