//! Per-basename serialization of KV state file operations.
//!
//! llama.cpp writes slot state files **non-atomically**: `state_seq_save_file`
//! (`llama-context.cpp`) opens the destination with `"wb"` — truncate +
//! rewrite in place, no locking — while `state_seq_load_file` computes the
//! expected size when it opens the file and parses it afterwards; a concurrent
//! rewrite mid-read trips `GGML_ASSERT(nread <= state_size)` and **aborts the
//! whole backend process**.
//!
//! When several backends share one `--slot-save-path` directory (the PD
//! disaggregation setup), a save on one backend racing a restore or re-save of
//! the same `{model}_{key}` file on another therefore crashes the reader
//! (observed on every PD-disaggregated load run; never with `role=both`, where
//! each request keeps its KV in place and no handoff file is written).
//!
//! The proxy is a single process and the only director of these files — every
//! `action=save` / `action=restore` call goes through it — so an in-process
//! per-basename lock removes the race: no two wire calls that touch the same
//! KV file, on any backend, ever overlap. The lock is held across the wire
//! call only (never across a slot-permit wait, a chat, or any other lock),
//! so it is always the inner (leaf) lock and cannot deadlock with the slot
//! semaphores.
//!
//! Concurrency: `std::sync::Mutex` guards the short map critical sections (no
//! async work inside — mirrors `coalesce.rs`); the per-key `tokio::sync::Mutex`
//! is held across the await. An entry is pruned from the map as soon as its
//! last holder drops the guard, so the map stays bounded by the number of
//! *concurrently* locked basenames (the same lifecycle as a coalescing
//! flight).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::OwnedMutexGuard;

/// The set of per-basename KV file locks.
#[derive(Default)]
pub struct KvFileLocks {
    map: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl KvFileLocks {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquire the lock for `basename` (waits asynchronously for any current
    /// holder; tokio's mutex is fair, so waiters are served FIFO).
    ///
    /// The returned guard **must** be held across every wire call that reads
    /// or writes the `{basename}` KV file on any backend (`action=restore` /
    /// `action=save`) and dropped before the request path moves on. Never
    /// call this for a basename whose lock the caller already holds (the
    /// mutex is not reentrant): the `slot_manager.rs` call sites are strictly
    /// sequential, so they cannot.
    pub async fn lock(self: &Arc<Self>, basename: &str) -> KvFileLockGuard {
        let mtx = {
            let mut map = self.map.lock().unwrap();
            map.entry(basename.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let guard = Arc::clone(&mtx).lock_owned().await;
        KvFileLockGuard {
            basename: basename.to_string(),
            locks: Arc::clone(self),
            mtx: Some(mtx),
            guard: Some(guard),
        }
    }

    /// Number of live basename locks (held or waited on).
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.map.lock().unwrap().len()
    }

    /// Whether no basename lock exists.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.map.lock().unwrap().is_empty()
    }
}

/// A held per-basename KV file lock.
///
/// On drop it releases the mutex, then prunes the map entry when this guard
/// was the last reference to it (keeping the map bounded). Pruning is decided
/// under the map lock while still holding this guard's `Arc` (reference count
/// == 2: the map + this guard), so a concurrent `lock()` either joined the
/// entry before the prune — and serializes on the same mutex, safe — or
/// creates a fresh entry after it; the old mutex then has no other holder,
/// also safe. Releasing the mutex *before* the prune decision is what lets a
/// waiter proceed without the entry disappearing under it.
pub struct KvFileLockGuard {
    basename: String,
    locks: Arc<KvFileLocks>,
    mtx: Option<Arc<tokio::sync::Mutex<()>>>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl Drop for KvFileLockGuard {
    fn drop(&mut self) {
        // Release the mutex first, so a waiting or new caller can proceed.
        drop(self.guard.take());
        let Some(mtx) = self.mtx.take() else {
            return;
        };
        // Prune when the map holds the only other reference to this
        // basename's mutex (the map + this guard == 2).
        let mut map = self.locks.map.lock().unwrap();
        let sole = matches!(map.get(&self.basename), Some(e) if Arc::strong_count(e) == 2);
        if sole {
            map.remove(&self.basename);
        }
        drop(mtx);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn same_basename_is_serialized() {
        let locks = Arc::new(KvFileLocks::new());
        let first = locks.lock("m_k1").await;
        assert_eq!(locks.len(), 1);
        let locks2 = Arc::clone(&locks);
        let second = tokio::spawn(async move {
            let _g = locks2.lock("m_k1").await;
        });
        // Let the second task reach its lock attempt.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !second.is_finished(),
            "the second lock must wait for the first"
        );
        assert_eq!(locks.len(), 1, "waiters share the entry, no duplicate");
        drop(first);
        tokio::time::timeout(Duration::from_millis(500), second)
            .await
            .expect("the second lock completes once the first is dropped")
            .unwrap();
        assert!(locks.is_empty(), "the entry is pruned after the last drop");
    }

    #[tokio::test]
    async fn different_basenames_do_not_block() {
        let locks = Arc::new(KvFileLocks::new());
        let a = locks.lock("m_a").await;
        let locks2 = Arc::clone(&locks);
        let b = tokio::spawn(async move { locks2.lock("m_b").await });
        let b_guard = tokio::time::timeout(Duration::from_millis(500), b)
            .await
            .expect("a different basename must not wait on m_a")
            .unwrap();
        assert_eq!(locks.len(), 2);
        drop(a);
        assert_eq!(locks.len(), 1);
        drop(b_guard);
        assert!(locks.is_empty());
    }

    #[tokio::test]
    async fn relock_after_prune_creates_a_fresh_entry() {
        let locks = Arc::new(KvFileLocks::new());
        let g = locks.lock("k").await;
        assert_eq!(locks.len(), 1);
        drop(g);
        assert!(locks.is_empty());
        // A fresh lock on the same name works and is exclusive again.
        let g2 = locks.lock("k").await;
        assert_eq!(locks.len(), 1);
        drop(g2);
        assert!(locks.is_empty());
    }

    /// Stress the prune race: many tasks locking/unlocking one basename
    /// concurrently must all complete, and the map must drain to empty.
    #[tokio::test]
    async fn concurrent_same_key_tasks_all_complete_and_map_drains() {
        let locks = Arc::new(KvFileLocks::new());
        let counter = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..32 {
            let locks2 = Arc::clone(&locks);
            let counter2 = Arc::clone(&counter);
            tasks.push(tokio::spawn(async move {
                let _g = locks2.lock("hot").await;
                counter2.fetch_add(1, Ordering::SeqCst);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(counter.load(Ordering::SeqCst), 32);
        // The last guard drop prunes the entry; wait briefly for it.
        tokio::time::timeout(Duration::from_millis(500), async {
            while !locks.is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the map must drain after the last guard drops");
    }
}
