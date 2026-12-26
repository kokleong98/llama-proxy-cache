//! Slot management (port of `slot_manager.py`).
//!
//! - `GSlot = (backend_id, local_slot_id)`
//! - selection, per the `SLOT_ROUTING_POLICY` setting:
//!   - `key_affinity` (default): for a request that carries a KV restore
//!     key, an idle slot already running that key is preferred before the
//!     free/LRU tiers — the restore then becomes a zero-wire-call skip
//!   - `lru`: free (never used) slots first, in insertion order; otherwise
//!     the least recently used slot (smallest `last_used` timestamp)
//! - each slot is guarded by a `Semaphore(1)` — the Rust equivalent of the
//!   per-slot `asyncio.Lock`
//! - `acquire` waits up to `acquire_timeout` (default 300 s, same as the
//!   `asyncio.wait_for` wrapper in `app.py`) and restores before chat when a
//!   restore key is given. Every slot also tracks the last KV cache it is
//!   known to be running (a successful restore or save): a restore into a
//!   slot already running the requested key is skipped (no backend call).
//! - `save_after` saves the KV cache and updates the LRU timestamp; a
//!   failed save (backend 500 or network/other error) is retried up to
//!   `SAVE_RETRIES` times, waiting `SAVE_RETRY_DELAY_MS` milliseconds
//!   between attempts
//! - every restore/save wire call holds a per-basename lock
//!   ([`crate::kv_file_lock`]): backends sharing a save dir must never
//!   touch the same KV file concurrently (llama.cpp saves non-atomically)

use crate::config::{
    BackendConf, BackendRole, DEFAULT_SAVE_RETRIES, DEFAULT_SAVE_RETRY_DELAY_MS, RoutingPolicy,
};
use crate::kv_file_lock::KvFileLocks;
use lpcache_plugins::{BackendError, LlamaBackend, RestoreOutcome};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;

#[cfg(test)]
mod tests;

/// Default acquire timeout (Python: `ACQUIRE_TIMEOUT = 300.0`).
pub const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(300);

/// Default circuit-breaker cooldown for a backend with connection failures.
pub const DEFAULT_BACKEND_COOLDOWN: Duration = Duration::from_secs(5);

/// Cap for the escalated cooldown (5 s * 2^streak, never above this).
pub const MAX_BACKEND_COOLDOWN: Duration = Duration::from_secs(60);

/// `down_until` sentinel for a drained backend: 10 years. A drained
/// backend is excluded from slot selection (and from the fail-open path)
/// until [`SlotManager::resume`] probes it healthy and clears the deadline.
const DRAIN_SENTINEL_NANOS: u64 = 10 * 365 * 24 * 3600 * 1_000_000_000;

/// A global slot: `(backend_id, local_slot_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GSlot {
    pub be: usize,
    pub slot: usize,
}

impl std::fmt::Display for GSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "({}, {})", self.be, self.slot)
    }
}

/// Returned when a slot could not be acquired within `acquire_timeout`.
#[derive(Debug)]
pub struct AcquireTimeout;

/// A PD-disaggregation task kind: which pool a slot is picked from (see
/// [`SlotManager::acquire_pd`]). `Prefill` slots run the prefill task (a
/// bounded chat that computes the prompt KV, then `action=save`); `Decode`
/// slots run the decode task (`action=restore` of the handoff KV, then a
/// chat that generates).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PdTask {
    Prefill,
    Decode,
}

/// A held slot. Dropping it (or calling `release`) frees the slot lock,
/// i.e. it is the RAII equivalent of the Python lock returned by
/// `acquire_for_request`.
pub struct SlotGuard {
    pub slot: GSlot,
    /// `Some(outcome)` when a restore was attempted before the chat — or
    /// when the picked slot was already running the requested KV cache and
    /// the restore was skipped (in which case the outcome is `Restored`:
    /// the slot effectively holds the cache, so the meta LRU touch and the
    /// request log's restored flag still apply).
    pub restored: Option<RestoreOutcome>,
    /// `true` only when the restore decision made an actual backend
    /// `action=restore` API call. `false` covers both "no restore
    /// attempted" (`restored == None`) and "skipped because the slot was
    /// already running the requested KV" (`restored == Some(Restored)`).
    pub restore_call: bool,
    /// The total duration in ms of the backend's `action=restore` API
    /// call — `Some` only when that call was actually made (`false` for
    /// "no restore attempted" and for the skip where the slot was already
    /// running the requested KV; those make no API call).
    pub restore_ms: Option<f64>,
    /// Holds the slot lock until the guard is dropped / released.
    #[allow(dead_code)]
    permit: OwnedSemaphorePermit,
}

/// The outcome of [`SlotManager::save_after`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SaveOutcome {
    /// `true` when the backend accepted the KV cache save (`false` when the
    /// backend answered 500 — the call was made, the save just did not
    /// land).
    pub ok: bool,
    /// The total duration in ms of the backend's `action=save` API calls —
    /// the initial attempt plus any retries (the waits between attempts are
    /// not included).
    pub call_ms: f64,
}

impl SlotGuard {
    /// Explicit release; the permit is dropped here (also released on drop).
    pub fn release(self) {}
}

/// The tier that won in slot selection (for observability and tests): the
/// routing policy walks these tiers in order and stops at the first slot
/// that matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PickReason {
    /// An idle slot already running the requested KV cache key (the
    /// `KeyAffinity` policy, with a restore key).
    KeyFree,
    /// An idle never-used slot in insertion order.
    Free,
    /// The least recently used slot (an idle one wins the tie-break).
    Lru,
}

pub struct SlotManager {
    clients: Vec<Arc<dyn LlamaBackend>>,
    all: Vec<GSlot>,
    last_used: Vec<AtomicU64>,
    /// One entry per slot: the last KV cache key the slot is known to be
    /// running — set by a successful restore or a successful save, cleared
    /// after a failed restore (the slot's KV state is then unknown).
    /// `None` = unknown (fresh slot, or state invalidated).
    last_kv: Vec<std::sync::Mutex<Option<String>>>,
    sems: Vec<Arc<tokio::sync::Semaphore>>,
    acquire_timeout: Duration,
    /// One entry per backend: nanosecond deadline until which the backend is
    /// excluded from slot selection (circuit breaker). 0 = healthy.
    down_until: Vec<AtomicU64>,
    backend_cooldown: Duration,
    /// One entry per backend: consecutive connection-failure count, used to
    /// escalate the cooldown (5 s, 10 s, 20 s, 40 s, then capped at 60 s).
    /// Reset by any successful request or probe.
    failure_streak: Vec<AtomicU32>,
    /// One entry per backend: operator drain state (runtime drain control).
    /// While set, the backend is excluded from slot selection *unconditionally*
    /// (even the all-down fail-open path never routes into a drained
    /// backend), in-flight requests on it finish normally, and neither a
    /// successful request nor a healthy probe clears the flag — only an
    /// explicit [`SlotManager::resume`] re-joins the backend.
    drained: Vec<AtomicBool>,
    /// One entry per backend: whether that backend supports KV cache
    /// save/restore (`BackendConf::kv_cache`). Restores are only ever
    /// attempted on slots of enabled backends.
    kv_enabled: Vec<bool>,
    /// One entry per backend: the PD role (`BackendConf::role`). A `both`
    /// backend joins both the prefill and decode pools; a `prefill`/`decode`
    /// backend joins only its own pool. Only consulted when PD
    /// disaggregation is enabled (the fused path ignores it).
    backend_roles: Vec<BackendRole>,
    /// One entry per backend: the configured model id
    /// (`BackendConf::model_id`). All-or-nothing (config validation):
    /// when set on every backend, model-aware routing is enabled — a
    /// request only runs on slots of backends whose model id matches the
    /// request's model (case-insensitive), and the KV filenames sent to
    /// the backend carry that model's lowercase id as prefix.
    backend_models: Vec<Option<String>>,
    /// `SAVE_RETRIES`: retries after a failed KV cache save (backend 500 or
    /// network/other error) before giving up (`0` = no retry).
    save_retries: usize,
    /// `SAVE_RETRY_DELAY_MS`: delay in milliseconds between save retry
    /// attempts.
    save_retry_delay: Duration,
    /// `SLOT_ROUTING_POLICY`: how slots are picked for a request (default
    /// `KeyAffinity`, which adds the key-free tier before free/LRU).
    policy: RoutingPolicy,
    /// Per-basename serialization of KV file mutations: every
    /// `action=save` / `action=restore` wire call for a given KV filename
    /// holds this basename's lock (see [`crate::kv_file_lock`]). llama.cpp
    /// rewrites state files non-atomically, so backends sharing a save dir
    /// must never touch the same file concurrently. The lock is always the
    /// inner (leaf) lock — the slot permit is held before it, and nothing
    /// else is acquired under it — so it cannot deadlock.
    kv_file_locks: Arc<KvFileLocks>,
}

impl SlotManager {
    /// `clients[i]` must correspond to `backends[i]`.
    pub fn new(backends: &[BackendConf], clients: Vec<Arc<dyn LlamaBackend>>) -> Self {
        assert_eq!(
            backends.len(),
            clients.len(),
            "one client per backend required"
        );
        let all: Vec<GSlot> = backends
            .iter()
            .enumerate()
            .flat_map(|(be, c)| (0..c.n_slots).map(move |slot| GSlot { be, slot }))
            .collect();
        let last_used: Vec<AtomicU64> = all.iter().map(|_| AtomicU64::new(0)).collect();
        let last_kv: Vec<std::sync::Mutex<Option<String>>> =
            all.iter().map(|_| std::sync::Mutex::new(None)).collect();
        let sems: Vec<Arc<tokio::sync::Semaphore>> = all
            .iter()
            .map(|_| Arc::new(tokio::sync::Semaphore::new(1)))
            .collect();
        let down_until: Vec<AtomicU64> = (0..backends.len()).map(|_| AtomicU64::new(0)).collect();
        let failure_streak: Vec<AtomicU32> =
            (0..backends.len()).map(|_| AtomicU32::new(0)).collect();
        let drained: Vec<AtomicBool> = (0..backends.len())
            .map(|_| AtomicBool::new(false))
            .collect();
        let kv_enabled: Vec<bool> = backends.iter().map(|b| b.kv_cache).collect();
        let backend_roles: Vec<BackendRole> = backends.iter().map(|b| b.role).collect();
        let backend_models: Vec<Option<String>> =
            backends.iter().map(|b| b.model_id.clone()).collect();
        tracing::info!(
            "slot_manager n_backends={} total_slots={} kv_cache={:?} model_ids={:?}",
            backends.len(),
            all.len(),
            kv_enabled,
            backend_models
        );
        Self {
            clients,
            all,
            last_used,
            last_kv,
            sems,
            acquire_timeout: DEFAULT_ACQUIRE_TIMEOUT,
            down_until,
            backend_cooldown: DEFAULT_BACKEND_COOLDOWN,
            failure_streak,
            drained,
            kv_enabled,
            backend_roles,
            backend_models,
            save_retries: DEFAULT_SAVE_RETRIES,
            save_retry_delay: Duration::from_millis(DEFAULT_SAVE_RETRY_DELAY_MS),
            policy: RoutingPolicy::default(),
            kv_file_locks: Arc::new(KvFileLocks::new()),
        }
    }

    /// Test hook: change the acquire timeout.
    pub fn with_acquire_timeout(mut self, d: Duration) -> Self {
        self.acquire_timeout = d;
        self
    }

    /// Test hook: change the backend failure cooldown.
    pub fn with_backend_cooldown(mut self, d: Duration) -> Self {
        self.backend_cooldown = d;
        self
    }

    /// Change the KV cache save retry policy (`SAVE_RETRIES` +
    /// `SAVE_RETRY_DELAY_MS`): a failed save is retried up to `retries`
    /// times, waiting `delay` between attempts.
    pub fn with_save_retry(mut self, retries: usize, delay: Duration) -> Self {
        self.save_retries = retries;
        self.save_retry_delay = delay;
        self
    }

    /// Set the slot routing policy (`SLOT_ROUTING_POLICY`; the default,
    /// `KeyAffinity`, adds the key-free tier before the free/LRU pick).
    pub fn with_routing_policy(mut self, policy: RoutingPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Test hook: current cooldown deadline (nanos) for a backend.
    #[cfg(test)]
    pub fn down_until_for_test(&self, be: usize) -> u64 {
        self.down_until[be].load(Ordering::SeqCst)
    }

    /// Test hook: current failure streak for a backend.
    #[cfg(test)]
    pub fn failure_streak_for_test(&self, be: usize) -> u32 {
        self.failure_streak[be].load(Ordering::SeqCst)
    }

    /// Test hook: current drain flag for a backend.
    #[cfg(test)]
    pub fn drained_for_test(&self, be: usize) -> bool {
        self.drained[be].load(Ordering::SeqCst)
    }

    /// Drain backend `be`: take it out of rotation at runtime.
    ///
    /// From now on the backend is excluded from slot selection
    /// *unconditionally* (the all-down fail-open path never routes into a
    /// drained backend either), so no new request is assigned to it — while
    /// requests already in flight on its slots finish normally (drain only
    /// affects the pick, never a held slot). The backend's failure state is
    /// left untouched and the cooldown deadline is parked at a sentinel so
    /// the state is unambiguously "out of the pool"; the background probe
    /// loop skips drained backends. Only [`SlotManager::resume`] re-joins it.
    pub fn drain(&self, be: usize) {
        self.drained[be].store(true, Ordering::SeqCst);
        let now = now_nanos();
        self.down_until[be].store(now.saturating_add(DRAIN_SENTINEL_NANOS), Ordering::SeqCst);
        tracing::info!(
            "backend_drained be={be} (excluded from slot selection; in-flight requests finish normally)"
        );
    }

    /// Resume a drained backend `be`: clear the drain flag and re-join the
    /// backend with the same health check the background probe loop uses —
    /// one `GET /v1/models` right now.
    ///
    /// Returns `true` when the probe answered (the cooldown is cleared and
    /// the backend is eligible immediately) or `false` when it did not (the
    /// sentinel deadline stays, so the backend remains out of the pool and
    /// the 1 s background probe loop keeps checking until it answers).
    pub async fn resume(&self, be: usize) -> bool {
        let was = self.drained[be].swap(false, Ordering::SeqCst);
        if !was {
            // Not drained: nothing to do (a failure-cooldown backend
            // re-joins through the normal probe loop on its own).
            return self.probe_be(be).await;
        }
        let rejoined = self.probe_be(be).await;
        if rejoined {
            tracing::info!("backend_resumed be={be} (probe healthy, re-joined the slot pool)");
        } else {
            tracing::info!(
                "backend_resumed be={be} (probe unhealthy, awaiting the background probe)"
            );
        }
        rejoined
    }

    /// One health probe of backend `be` (the probe loop's check): a
    /// successful `GET /v1/models` answer clears the cooldown and streak.
    /// Returns whether the backend is healthy.
    async fn probe_be(&self, be: usize) -> bool {
        if self.clients[be].get_model_id().await != "unknown" {
            self.mark_backend_up(be);
            true
        } else {
            false
        }
    }

    /// Live snapshot of every slot (occupancy + LRU age) for
    /// observability (the dashboard plugin's slot grid).
    pub fn slot_snapshot(&self) -> Vec<lpcache_plugins::SlotStatus> {
        let now = now_nanos();
        self.all
            .iter()
            .map(|&g| {
                let t = self.last_used[self.idx(g)].load(Ordering::SeqCst);
                lpcache_plugins::SlotStatus {
                    be: g.be,
                    slot: g.slot,
                    busy: self.sems[self.idx(g)].available_permits() == 0,
                    last_used_secs: if t == 0 {
                        None
                    } else {
                        Some((now.saturating_sub(t)) as f64 / 1e9)
                    },
                }
            })
            .collect()
    }

    /// Circuit-breaker state of every backend (index = backend index),
    /// for observability (the dashboard plugin's backend table).
    pub fn breaker_state(&self) -> Vec<lpcache_plugins::BackendBreaker> {
        let now = now_nanos();
        self.down_until
            .iter()
            .enumerate()
            .map(|(be, d)| {
                let until = d.load(Ordering::SeqCst);
                let drained = self.drained[be].load(Ordering::SeqCst);
                lpcache_plugins::BackendBreaker {
                    down: until > now,
                    cooldown_secs: if drained {
                        0.0
                    } else {
                        until.saturating_sub(now) as f64 / 1e9
                    },
                    failure_streak: self.failure_streak[be].load(Ordering::SeqCst),
                    drained,
                }
            })
            .collect()
    }

    /// Record a connection-level failure for `g`'s backend and exclude that
    /// backend from slot selection for the cooldown duration (circuit
    /// breaker).
    ///
    /// Deliberate deviation from the Python original: there, a dead backend
    /// keeps owning the "free/oldest" slot (LRU timestamps only advance on
    /// successful saves), so every subsequent request gets pinned to the
    /// dead slot. Here the failed backend is skipped while the remaining
    /// backends keep serving, and it re-enters the pool when the cooldown
    /// expires (a successful probe or request then keeps it in the pool).
    ///
    /// Escalating backoff: consecutive failures double the cooldown
    /// (5 s, 10 s, 20 s, 40 s, capped at 60 s) so a flapping backend stops
    /// chewing through client requests; any success resets the streak.
    pub fn report_failure(&self, g: GSlot) {
        // A drained backend is already unconditionally out of the pool; a
        // connection failure on it (e.g. mid drain/restart) must not
        // escalate its streak or overwrite the drain sentinel.
        if self.drained[g.be].load(Ordering::SeqCst) {
            return;
        }
        let now = now_nanos();
        let streak = self.failure_streak[g.be].fetch_add(1, Ordering::SeqCst) + 1;
        let cooldown =
            (self.backend_cooldown * (1u32 << (streak - 1).min(4))).min(MAX_BACKEND_COOLDOWN);
        let until = now.saturating_add(cooldown.as_nanos() as u64);
        let prev = self.down_until[g.be].swap(until, Ordering::SeqCst);
        if prev <= now {
            tracing::warn!(
                "backend_down be={} cooldown_ms={} streak={streak}",
                g.be,
                cooldown.as_millis()
            );
        }
    }

    /// Clear a backend's failure state (cooldown + streak). Called by a
    /// successful probe or a successful request. Logs when a live cooldown
    /// is cut short. A no-op while the backend is drained — drain is
    /// operator intent and only an explicit [`SlotManager::resume`]
    /// re-joins it (an in-flight request finishing on a drained backend
    /// must not pull it back into rotation).
    pub fn mark_backend_up(&self, be: usize) {
        if self.drained[be].load(Ordering::SeqCst) {
            return;
        }
        let now = now_nanos();
        let prev = self.down_until[be].swap(0, Ordering::SeqCst);
        self.failure_streak[be].store(0, Ordering::SeqCst);
        if prev > now {
            tracing::info!("backend_up be={be} (cooldown cleared)");
        }
    }

    /// Record that a request reached `g`'s backend and got an HTTP answer
    /// (any status — reachability is what matters for the breaker).
    pub fn report_success(&self, g: GSlot) {
        self.mark_backend_up(g.be);
    }

    /// One background probe round (deviation from Python): for every
    /// backend still in failure cooldown, poll `GET /v1/models`; a
    /// successful answer clears the cooldown and streak immediately, so a
    /// recovered backend re-joins the slot pool without waiting out the
    /// cooldown. Drained backends are skipped (their drain is operator
    /// intent; only an explicit resume re-joins them). Returns the number
    /// of backends that recovered this round.
    pub async fn probe_down_backends(&self) -> usize {
        let now = now_nanos();
        let mut recovered = 0;
        for (be, until) in self.down_until.iter().enumerate() {
            let u = until.load(Ordering::SeqCst);
            if u == 0 || now >= u {
                continue;
            }
            if self.drained[be].load(Ordering::SeqCst) {
                continue;
            }
            if self.probe_be(be).await {
                recovered += 1;
            }
        }
        recovered
    }

    /// Mark the slot as used so the free-slot-first selection moves on to the
    /// next never-used slot.
    ///
    /// Called on every completed request — success and failure paths alike
    /// (plus `save_after` stamps it too, redundantly, for saved big/streaming
    /// requests). Deliberate deviation from the Python original, where
    /// `last_used` only advanced on a successful save: a slot whose requests
    /// keep failing — or, since small JSON requests never save at all, a slot
    /// serving only small requests — would otherwise stay "free" forever and
    /// intercept all traffic (the free tier scans in insertion order, so it
    /// is always the first slot).
    pub fn mark_used(&self, g: GSlot) {
        self.last_used[self.idx(g)].store(now_nanos(), Ordering::SeqCst);
    }

    pub fn clients(&self) -> &[Arc<dyn LlamaBackend>] {
        &self.clients
    }

    fn idx(&self, g: GSlot) -> usize {
        self.all.iter().position(|x| *x == g).expect("known slot")
    }

    fn last_used_of(&self, g: GSlot) -> u64 {
        self.last_used[self.idx(g)].load(Ordering::SeqCst)
    }

    /// The KV cache key `g` is currently known to be running, if any
    /// (see `last_kv`). The lock is only held for the copy — never across
    /// an `.await`.
    fn slot_kv_key(&self, g: GSlot) -> Option<String> {
        self.last_kv[self.idx(g)].lock().unwrap().clone()
    }

    /// Update the KV cache key `g` is considered to be running: `Some(key)`
    /// after a successful restore or save of `key`, `None` to forget.
    fn set_slot_kv_key(&self, g: GSlot, key: Option<&str>) {
        *self.last_kv[self.idx(g)].lock().unwrap() = key.map(str::to_string);
    }

    /// Test hook: the KV cache key `g` is currently considered to be
    /// running, if any.
    #[cfg(test)]
    pub(crate) fn last_kv_for_test(&self, g: GSlot) -> Option<String> {
        self.slot_kv_key(g)
    }

    /// Free (never used) slots first in insertion order; otherwise the
    /// least recently used one (port of `_get_free_or_oldest`). `None`
    /// when no slot is eligible (every backend cooling down while at
    /// least one is up, or — with model-aware routing — no backend
    /// serving the request's model is eligible). `kv_model` is the
    /// lowercase model id the request's KV cache is addressed by (see
    /// [`SlotManager::model_ok_for`]).
    fn pick(&self, kv_model: &str) -> Option<GSlot> {
        self.pick_filtered(|g| self.model_ok_for(g, kv_model), None)
            .map(|(g, _)| g)
    }

    /// Whether backend `be` may serve a request whose KV cache is
    /// addressed by `kv_model` (the lowercase model id used in the cache
    /// key). Model-aware routing (every backend has a configured
    /// `model_id`) makes model eligibility a hard constraint: only
    /// backends whose configured id matches (case-insensitively) are
    /// eligible. With model-aware routing disabled (the default — no
    /// `model_id` fields) every backend is eligible.
    fn model_ok_for(&self, g: &GSlot, kv_model: &str) -> bool {
        match &self.backend_models[g.be] {
            None => true,
            Some(m) => m.to_lowercase() == kv_model.to_lowercase(),
        }
    }

    /// Slot selection core (used by [`pick`] and [`SlotManager::acquire_excluding`]).
    ///
    /// Tiers, in order:
    /// - [`PickReason::KeyFree`] — only when `key_free` is `Some(key)` (the
    ///   `key_affinity` routing policy with a restore key): an idle slot
    ///   already running `key`, in insertion order. The post-pick restore is
    ///   then a zero-wire-call skip.
    /// - [`PickReason::Free`] — idle never-used slots in insertion order;
    /// - [`PickReason::Lru`] — otherwise the least recently used one (port
    ///   of `_get_free_or_oldest`).
    ///
    /// Circuit breaker: slots of backends still in cooldown are skipped —
    /// unless every backend is cooling down, in which case all slots are
    /// eligible again (fail-open: a single-backend deployment must keep
    /// retrying its own slots). Operator-drained backends are excluded
    /// *unconditionally*: the fail-open clause never applies to them
    /// (drain is an explicit operator decision, and `any_up` ignores them,
    /// so fail-open still works among the non-drained backends).
    ///
    /// Idle-aware (deviation from the Python original, which ignored slot
    /// occupancy): a slot that is currently held is never picked while a
    /// free/eligible idle slot exists — otherwise every concurrent request
    /// picks the first slot in order and serializes on it while the other
    /// slots sit idle.
    ///
    /// `extra` is an additional per-slot filter (e.g. "not the backend
    /// that just failed"); `None` when nothing passes it.
    fn pick_filtered<F: Fn(&GSlot) -> bool>(
        &self,
        extra: F,
        key_free: Option<&str>,
    ) -> Option<(GSlot, PickReason)> {
        let now = now_nanos();
        let any_up = self.down_until.iter().enumerate().any(|(be, d)| {
            !self.drained[be].load(Ordering::SeqCst) && {
                let u = d.load(Ordering::SeqCst);
                u == 0 || now >= u
            }
        });
        let eligible = |g: &GSlot| {
            let u = self.down_until[g.be].load(Ordering::SeqCst);
            !self.drained[g.be].load(Ordering::SeqCst)
                && (u == 0 || now >= u || !any_up)
                && extra(g)
        };
        let idle = |g: &GSlot| self.sems[self.idx(*g)].available_permits() > 0;
        // Tier 1: an idle slot already running the requested key. (A slot
        // only knows a key after a successful restore/save, so it is by
        // definition a used slot — the "never used" condition of the free
        // tier would make this tier dead.)
        if let Some(key) = key_free
            && let Some(g) = self
                .all
                .iter()
                .find(|g| eligible(g) && idle(g) && self.slot_kv_key(**g).as_deref() == Some(key))
        {
            return Some((*g, PickReason::KeyFree));
        }
        // Tier 2: idle never-used slots in insertion order.
        if let Some(g) = self
            .all
            .iter()
            .find(|g| eligible(g) && idle(g) && self.last_used_of(**g) == 0)
        {
            return Some((*g, PickReason::Free));
        }
        // Tier 3: least recently used, idle slots first.
        let mut best: Option<(GSlot, u64, bool)> = None;
        for &g in &self.all {
            if !eligible(&g) {
                continue;
            }
            let t = self.last_used_of(g);
            let g_idle = idle(&g);
            match best {
                None => best = Some((g, t, g_idle)),
                Some((_, bt, best_idle))
                    if (g_idle && !best_idle) || (t < bt && g_idle == best_idle) =>
                {
                    best = Some((g, t, g_idle));
                }
                _ => {}
            }
        }
        best.map(|(g, _, _)| (g, PickReason::Lru))
    }

    /// Select the slot for an acquire that may carry a KV restore.
    ///
    /// When a restore key is given, slots of backends with `kv_cache`
    /// enabled are preferred — the KV file can only be loaded there. If no
    /// slot of an enabled backend is eligible, the restore key is dropped
    /// (warned) and a plain pick is made: the request runs a full prefill
    /// instead of failing.
    ///
    /// Model-aware routing (every backend has a configured `model_id`)
    /// restricts every tier to the backends matching `kv_model` — the
    /// request must never run on a backend serving a different model.
    /// `None` when no slot is eligible at all (every backend cooling
    /// down while at least one is up, or no backend serving the model is
    /// eligible).
    ///
    /// Under the `key_affinity` routing policy, the pick additionally
    /// prefers an idle slot already running the key (the key-free tier), so
    /// the restore becomes a zero-wire-call skip.
    fn pick_for_acquire<'a>(
        &self,
        restore_key: Option<&'a str>,
        kv_model: &str,
    ) -> Option<(GSlot, Option<&'a str>)> {
        let Some(key) = restore_key else {
            return self.pick(kv_model).map(|g| (g, None));
        };
        let key_free = (self.policy == RoutingPolicy::KeyAffinity).then_some(key);
        match self.pick_filtered(
            |g| self.model_ok_for(g, kv_model) && self.kv_enabled[g.be],
            key_free,
        ) {
            Some((g, _)) => Some((g, Some(key))),
            None => match self.pick(kv_model) {
                Some(g) => {
                    tracing::warn!("restore_skipped key={key} reason=no_kv_enabled_backend");
                    Some((g, None))
                }
                None => None,
            },
        }
    }

    /// Acquire a slot (waiting up to `acquire_timeout`) and, when
    /// `restore_key` is given, restore that KV cache into the slot first
    /// (port of `acquire_for_request`). `kv_model` is the lowercase model
    /// id the request's KV cache is addressed by: it filters slot
    /// selection (model-aware routing) and prefixes the KV filename sent
    /// to the backend (`{kv_model}_{restore_key}`). `AcquireTimeout` when
    /// no slot is eligible or the permit wait times out.
    pub async fn acquire(
        &self,
        restore_key: Option<&str>,
        kv_model: &str,
    ) -> Result<SlotGuard, AcquireTimeout> {
        let Some((g, restore)) = self.pick_for_acquire(restore_key, kv_model) else {
            tracing::error!("acquire_no_eligible_slot kv_model={kv_model}");
            return Err(AcquireTimeout);
        };
        self.acquire_slot(g, restore, kv_model).await
    }

    /// Like [`acquire`], but never picks a slot of backend `exclude_be`.
    /// Used to retry a connection-level failure on a *different* backend.
    /// Fails fast (no waiting) when no other backend has an eligible slot.
    pub async fn acquire_excluding(
        &self,
        exclude_be: usize,
        restore_key: Option<&str>,
        kv_model: &str,
    ) -> Result<SlotGuard, AcquireTimeout> {
        let (g, restore) = match restore_key {
            Some(key) => {
                let key_free = (self.policy == RoutingPolicy::KeyAffinity).then_some(key);
                match self.pick_filtered(
                    |c: &GSlot| {
                        c.be != exclude_be
                            && self.model_ok_for(c, kv_model)
                            && self.kv_enabled[c.be]
                    },
                    key_free,
                ) {
                    Some((g, _)) => (g, Some(key)),
                    None => {
                        let Some(g) = self
                            .pick_filtered(
                                |c: &GSlot| c.be != exclude_be && self.model_ok_for(c, kv_model),
                                None,
                            )
                            .map(|(g, _)| g)
                        else {
                            tracing::warn!(
                                "acquire_excluding be={exclude_be} no other backend available"
                            );
                            return Err(AcquireTimeout);
                        };
                        tracing::warn!("restore_skipped key={key} reason=no_kv_enabled_backend");
                        (g, None)
                    }
                }
            }
            None => {
                let Some(g) = self
                    .pick_filtered(
                        |c: &GSlot| c.be != exclude_be && self.model_ok_for(c, kv_model),
                        None,
                    )
                    .map(|(g, _)| g)
                else {
                    tracing::warn!("acquire_excluding be={exclude_be} no other backend available");
                    return Err(AcquireTimeout);
                };
                (g, None)
            }
        };
        self.acquire_slot(g, restore, kv_model).await
    }

    /// The PD role of backend `be` (`both` by default).
    pub fn role(&self, be: usize) -> BackendRole {
        self.backend_roles[be]
    }

    /// Whether backend `be` may run PD `task`: its role is in `task`'s pool
    /// (`Prefill` ⇒ `prefill`/`both`, `Decode` ⇒ `decode`/`both`) *and* it is
    /// kv-capable. The `kv_cache` flag is the hard gate: a `kv_cache: false`
    /// backend is excluded from both pools entirely (it can never save/restore
    /// the handoff KV).
    fn pd_pool_ok(&self, task: PdTask, be: usize) -> bool {
        let role = self.backend_roles[be];
        let role_ok = match task {
            PdTask::Prefill => matches!(role, BackendRole::Prefill | BackendRole::Both),
            PdTask::Decode => matches!(role, BackendRole::Decode | BackendRole::Both),
        };
        role_ok && self.kv_enabled[be]
    }

    /// Whether any slot of `task`'s PD pool exists (role + kv-capable),
    /// ignoring runtime state (drain/cooldown/occupancy). Used to decide
    /// whether a PD handoff is even possible (else fall back to the fused
    /// path).
    pub fn pd_pool_nonempty(&self, task: PdTask) -> bool {
        self.all.iter().any(|g| self.pd_pool_ok(task, g.be))
    }

    /// Whether any slot is `role=both` + kv-capable — the in-place (sticky)
    /// fused-equivalence pool. When present, a `sticky` request is served by
    /// the fused path (the `both` slot runs prefill and decode with no KV
    /// transfer).
    pub fn shared_pool_nonempty(&self) -> bool {
        self.all
            .iter()
            .any(|g| self.backend_roles[g.be] == BackendRole::Both && self.kv_enabled[g.be])
    }

    /// Pick a slot from `task`'s PD pool (role + kv-capable + model-eligible)
    /// using the same tier walk as the fused path. `None` when the pool is
    /// empty or none of its members is eligible (drain/cooldown). The
    /// key-affinity key-free tier honours `restore_key` (the prefill task
    /// passes the LCP candidate, the decode task the request's own key).
    fn pick_pd(&self, task: PdTask, restore_key: Option<&str>, kv_model: &str) -> Option<GSlot> {
        let key_free =
            restore_key.and_then(|k| (self.policy == RoutingPolicy::KeyAffinity).then_some(k));
        self.pick_filtered(
            |g| self.pd_pool_ok(task, g.be) && self.model_ok_for(g, kv_model),
            key_free,
        )
        .map(|(g, _)| g)
    }

    /// Acquire a slot from `task`'s PD pool (waiting up to `acquire_timeout`)
    /// and, when `restore_key` is given, restore that KV cache into the slot
    /// first (the prefill task restores the LCP candidate; the decode task
    /// restores the request's own key). Returns [`AcquireTimeout`] when no
    /// slot of the pool is eligible (the caller falls back to the fused
    /// path) or the permit wait times out.
    pub async fn acquire_pd(
        &self,
        task: PdTask,
        restore_key: Option<&str>,
        kv_model: &str,
    ) -> Result<SlotGuard, AcquireTimeout> {
        let Some(g) = self.pick_pd(task, restore_key, kv_model) else {
            tracing::error!(
                "pd_acquire_no_eligible_slot task={:?} kv_model={kv_model}",
                task
            );
            return Err(AcquireTimeout);
        };
        self.acquire_slot(g, restore_key, kv_model).await
    }

    /// Wait for the picked slot's permit and optionally restore into it.
    async fn acquire_slot(
        &self,
        g: GSlot,
        restore_key: Option<&str>,
        kv_model: &str,
    ) -> Result<SlotGuard, AcquireTimeout> {
        let permit = match tokio::time::timeout(
            self.acquire_timeout,
            self.sems[self.idx(g)].clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(p)) => p,
            Ok(Err(e)) => {
                tracing::error!("acquire_semaphore_error g={g}: {e}");
                return Err(AcquireTimeout);
            }
            Err(_) => {
                tracing::error!("acquire_timeout g={g}");
                return Err(AcquireTimeout);
            }
        };
        let mut guard = SlotGuard {
            slot: g,
            restored: None,
            restore_call: false,
            restore_ms: None,
            permit,
        };
        if let Some(key) = restore_key {
            // The slot is already running this exact KV cache (a previous
            // restore or save left it there): skip the backend call entirely
            // and count the acquire as restored, so the meta LRU touch and
            // the request log's restored flag still apply.
            if self.slot_kv_key(g).as_deref() == Some(key) {
                tracing::info!(
                    "restore_skipped g={g} key={} reason=already_running",
                    short(key)
                );
                guard.restored = Some(RestoreOutcome::Restored);
            } else {
                guard.restore_call = true;
                // KV filename: `{lowercase(model_id)}_{key}` (the model
                // prefix keeps different models' caches apart in the
                // backend's --slot-save-path dir).
                let basename = crate::hashing::kv_basename(kv_model, key);
                // Serialize KV file access across backends: llama.cpp saves
                // state files non-atomically, so a concurrent save/restore
                // of the same file on another backend aborts the reader
                // (see [`crate::kv_file_lock`]). Held across the wire call
                // only; the slot permit is already held, keeping the
                // per-key lock the inner (leaf) lock.
                let _file_lock = self.kv_file_locks.lock(&basename).await;
                let t0 = std::time::Instant::now();
                let outcome = self.clients[g.be].restore_slot(g.slot, &basename).await;
                drop(_file_lock);
                guard.restore_ms = Some(t0.elapsed().as_secs_f64() * 1000.0);
                tracing::info!(
                    "restore_before_chat g={g} key={} ok={} restore_ms={}",
                    short(key),
                    matches!(outcome, RestoreOutcome::Restored),
                    guard.restore_ms.unwrap_or(0.0)
                );
                match outcome {
                    RestoreOutcome::Restored => self.set_slot_kv_key(g, Some(key)),
                    // Rejected/Failed: the slot's KV state is unknown now —
                    // forget what we thought it was running.
                    _ => self.set_slot_kv_key(g, None),
                }
                guard.restored = Some(outcome);
            }
        }
        Ok(guard)
    }

    /// Save the slot's KV cache under `key` and mark the slot used
    /// (port of `save_after`, plus auto-retry).
    ///
    /// Auto-retry (deviation from the Python original): a failed save —
    /// backend 500 (`Ok(false)`) or any other error (`Err`) — is retried up
    /// to `save_retries` times, waiting `save_retry_delay` between attempts.
    /// The final outcome is returned: `Ok(SaveOutcome)` on a 500 after all
    /// attempts (`ok: false`), `Err` when every attempt errored (the caller
    /// maps that to a 500, as in the Python app). The slot is marked used on
    /// any `Ok` outcome (including `ok: false`), as before.
    ///
    /// `SaveOutcome::call_ms` is the total duration of the `action=save` API
    /// calls (initial attempt + retries; the retry waits are excluded), so
    /// the caller can report it in the request log.
    ///
    /// On a successful save the slot's KV cache is exactly `key`, so the
    /// per-slot tracking is updated to it (a later restore of the same key
    /// into this slot is then skipped); a failed save leaves the tracking
    /// untouched (the slot's KV is unchanged by a save attempt).
    ///
    /// The whole sequence — every attempt plus the retry waits — holds the
    /// basename's KV file lock (see [`crate::kv_file_lock`]), so no other
    /// backend's save or restore of the same KV file ever overlaps.
    ///
    /// `kv_model` is the lowercase model id the KV cache is addressed by:
    /// the backend is asked to save under `{kv_model}_{key}` (see
    /// [`crate::hashing::kv_basename`]).
    pub async fn save_after(
        &self,
        g: GSlot,
        key: &str,
        kv_model: &str,
    ) -> Result<SaveOutcome, BackendError> {
        let t0 = std::time::Instant::now();
        let basename = crate::hashing::kv_basename(kv_model, key);
        // Serialize KV file access across backends (see
        // [`crate::kv_file_lock`]). Held across the whole retry sequence — a
        // failed attempt may leave a partially written file that a concurrent
        // same-key restore must not read — and dropped before the tracking
        // updates below.
        let _file_lock = self.kv_file_locks.lock(&basename).await;
        let mut last = self.clients[g.be].save_slot(g.slot, &basename).await;
        let mut call_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let mut attempt = 0;
        while !matches!(&last, Ok(true)) && attempt < self.save_retries {
            attempt += 1;
            let cause = match &last {
                Ok(false) => "backend returned 500".to_string(),
                Ok(true) => unreachable!("the loop condition stops on Ok(true)"),
                Err(e) => e.to_string(),
            };
            tracing::warn!(
                "save_retry g={g} key={} attempt={attempt}/{} delay_ms={} cause={cause}",
                short(key),
                self.save_retries,
                self.save_retry_delay.as_millis()
            );
            tokio::time::sleep(self.save_retry_delay).await;
            let t0 = std::time::Instant::now();
            last = self.clients[g.be].save_slot(g.slot, &basename).await;
            call_ms += t0.elapsed().as_secs_f64() * 1000.0;
        }
        drop(_file_lock);
        match last {
            Ok(true) => {
                self.last_used[self.idx(g)].store(now_nanos(), Ordering::SeqCst);
                self.set_slot_kv_key(g, Some(key));
                Ok(SaveOutcome { ok: true, call_ms })
            }
            Ok(false) => {
                // backend 500: the slot is marked used as before, but the KV
                // save did not land — the tracking stays as it was
                self.last_used[self.idx(g)].store(now_nanos(), Ordering::SeqCst);
                Ok(SaveOutcome { ok: false, call_ms })
            }
            Err(e) => Err(e),
        }
    }

    /// Release a held slot (port of `release`).
    pub fn release(&self, guard: SlotGuard) {
        drop(guard);
    }

    #[cfg(test)]
    pub(crate) fn set_last_used_for_test(&self, g: GSlot, nanos: u64) {
        self.last_used[self.idx(g)].store(nanos, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) async fn hold_slot_for_test(&self, g: GSlot) -> OwnedSemaphorePermit {
        self.sems[self.idx(g)]
            .clone()
            .acquire_owned()
            .await
            .expect("test semaphore")
    }
}

fn now_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1)
}

fn short(s: &str) -> String {
    s.chars().take(16).collect()
}
