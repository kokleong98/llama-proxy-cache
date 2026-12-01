//! In-memory mirror of the KV meta directory (`META_DIR`).
//!
//! The on-disk `.meta.json` files remain the durable source of truth
//! (they survive restarts, are pruned by the periodic cleanup, and can
//! be inspected externally); this store mirrors them in memory so the
//! per-request restore-candidate selection no longer re-reads and
//! re-parses up to `META_MAX` files on every big request, and so the
//! dashboard can show which slot is *currently* believed to be running
//! each key.
//!
//! Write-through discipline (the store never leads the disk):
//! - a new entry is inserted only after the meta file's atomic write
//!   succeeded (the save path — the "save stage");
//! - an LRU touch updates the in-memory timestamp alongside the meta
//!   file rewrite (the successful-restore path);
//! - a key is removed when its meta file is removed (per-save prune,
//!   stale-meta cleanup on a rejected restore, periodic cleanup).
//!
//! The store is re-synced from disk at startup (right after the
//! corrupt-meta cleanup) and after every periodic `kv_cleanup` round,
//! so external edits to `META_DIR` (manual adds/deletes) self-heal
//! within one cleanup interval; a meta file added externally while the
//! store already holds entries is visible to candidate selection only
//! after the next resync. While the store is still cold (nothing saved
//! since startup and no startup entries), candidate selection cold-
//! loads from disk once — keeping direct-on-disk seeding (tests, manual
//! cache placement) working without a resync.
//!
//! Slot tags: `set_slot` / `clear_slot` mirror the slot manager's
//! per-slot `last_kv` belief (updated at the same events — successful
//! restore/save, failed or rejected restore). A tag is a *belief*, not
//! ground truth: a small request that overwrites a slot's KV without a
//! tracked save leaves the tag stale until the slot's next tracked
//! restore/save (the same caveat as `last_kv` itself). A key running on
//! several slots has one tag per slot; `live_slot` / `live` resolve
//! ties to the most recently tagged slot. Routing decisions never rely
//! on the tags (key affinity still scans `last_kv` directly).
//!
//! Locking: a plain `std::sync::Mutex` held for short copy/insert
//! sections, never across an `.await`.

use crate::hashing::{self, Meta};
use crate::slot_manager::GSlot;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

/// In-memory mirror of `META_DIR` plus the per-slot "live KV key" tags
/// (see the module docs for the write-through discipline).
#[derive(Default)]
pub struct MetaStore {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    /// KV key -> its meta (one entry per `.meta.json` file).
    by_key: HashMap<String, Meta>,
    /// Slot -> `(the KV key that slot is believed to be running, tag
    /// sequence)`: the mirror of `SlotManager`'s per-slot `last_kv`; the
    /// sequence number makes `live_slot` deterministic when several slots
    /// run the same key (the most recent tag wins).
    slot_key: HashMap<GSlot, (String, u64)>,
    /// Monotonic tag counter (see `slot_key`).
    seq: u64,
}

impl MetaStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Full re-sync from disk (startup, and after each periodic
    /// cleanup round): the in-memory set is replaced by the on-disk
    /// content (the disk is the source of truth), and slot tags
    /// pointing at keys that no longer have a meta file are dropped.
    /// Returns the resulting entry count.
    pub fn resync(&self, meta_dir: &Path) -> usize {
        let metas = hashing::scan_all_meta(meta_dir);
        let mut inner = self.inner.lock().unwrap();
        inner.by_key = metas.iter().map(|m| (m.key.clone(), m.clone())).collect();
        let keys: std::collections::HashSet<String> = inner.by_key.keys().cloned().collect();
        inner.slot_key.retain(|_, (k, _)| keys.contains(k.as_str()));
        inner.by_key.len()
    }

    /// Record a successful save (the save stage): the meta file was
    /// just written, so the store may now hold the entry too
    /// (write-through — never insert before the disk write succeeds).
    pub fn insert(&self, meta: Meta) {
        self.inner
            .lock()
            .unwrap()
            .by_key
            .insert(meta.key.clone(), meta);
    }

    /// Record a successful restore (an LRU "use"): bump the entry's
    /// timestamp, like `hashing::touch_meta` on disk. A missing entry
    /// (e.g. a meta file a concurrent prune already removed) is a no-op.
    pub fn touch(&self, key: &str) {
        if let Some(e) = self.inner.lock().unwrap().by_key.get_mut(key) {
            e.timestamp = hashing::now_secs();
        }
    }

    /// Drop a key whose meta file was removed (prune, stale-meta
    /// cleanup, periodic cleanup): the entry and any slot tag pointing
    /// at it go away. Returns `true` when the entry was present.
    pub fn remove(&self, key: &str) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let had = inner.by_key.remove(key).is_some();
        inner.slot_key.retain(|_, (k, _)| k.as_str() != key);
        had
    }

    /// Pin (or unpin with `pinned = false`) a cached entry so no cleanup
    /// path ever removes it (see `hashing::Meta::pinned`). Write-through
    /// discipline: the flag is persisted to the meta file FIRST
    /// (`hashing::set_pinned` — the disk is the source of truth and the
    /// pin must survive restarts), and only then mirrored in memory.
    ///
    /// Returns `Ok(false)` when the key has no meta file (the operator
    /// pinned something unknown — callers map that to a 404); the in-
    /// memory entry is still refreshed from the rewritten file so a
    /// cold-store pin does not wait for the next resync.
    pub fn pin(
        &self,
        meta_dir: &Path,
        model_id: &str,
        key: &str,
        pinned: bool,
    ) -> std::io::Result<bool> {
        let res = hashing::set_pinned(meta_dir, model_id, key, pinned)?;
        // Mirror the flag (and the rewritten file's exact content) in
        // memory. Re-reading the file keeps the store byte-faithful to
        // disk even if a concurrent save rewrote the entry in between
        // (the flag itself is already on disk — this is bookkeeping).
        let Some(path) = hashing::locate_meta(meta_dir, model_id, key) else {
            return Ok(res);
        };
        let Ok(txt) = std::fs::read_to_string(&path) else {
            return Ok(res);
        };
        let Ok(m) = serde_json::from_str::<Meta>(&txt) else {
            return Ok(res);
        };
        self.inner.lock().unwrap().by_key.insert(key.to_string(), m);
        Ok(res)
    }

    /// Whether `key`'s mirrored entry is pinned (in-memory only — the
    /// disk file is the source of truth; a missing entry is `false`).
    pub fn is_pinned(&self, key: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .by_key
            .get(key)
            .is_some_and(|m| m.pinned)
    }

    /// The keys whose mirrored entry is pinned (sorted, for a stable
    /// dashboard view).
    pub fn pinned_keys(&self) -> Vec<String> {
        let v: Vec<String> = self
            .inner
            .lock()
            .unwrap()
            .by_key
            .values()
            .filter(|m| m.pinned)
            .map(|m| m.key.clone())
            .collect();
        let mut v = v;
        v.sort();
        v
    }

    /// Every key the store currently mirrors (full 64-hex forms, sorted
    /// for a stable dashboard view) — i.e. the keys whose meta file
    /// currently exists on disk (modulo the resync interval, see the
    /// module docs). The dashboard's KV Cache tab uses this to precheck
    /// pinability: a row whose key is absent here has already been
    /// cleaned up, so pinning it would only 404.
    pub fn keys(&self) -> Vec<String> {
        let mut v: Vec<String> = self.inner.lock().unwrap().by_key.keys().cloned().collect();
        v.sort();
        v
    }

    /// The slot is believed to be running `key` now (a successful
    /// restore or save left it there): tag it, re-tagging the slot if
    /// it was tagged with another key (a slot runs exactly one KV).
    pub fn set_slot(&self, slot: GSlot, key: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.seq = inner.seq.wrapping_add(1);
        let seq = inner.seq;
        inner.slot_key.insert(slot, (key.to_string(), seq));
    }

    /// The slot's KV state is unknown again (a failed/rejected restore
    /// cleared its `last_kv`): drop whatever key it was tagged with.
    pub fn clear_slot(&self, slot: GSlot) {
        self.inner.lock().unwrap().slot_key.remove(&slot);
    }

    /// The slot currently believed to be running `key` (best effort:
    /// when several slots run the same key, the most recently tagged
    /// one wins).
    pub fn live_slot(&self, key: &str) -> Option<GSlot> {
        self.inner
            .lock()
            .unwrap()
            .slot_key
            .iter()
            .filter(|(_, (k, _))| k.as_str() == key)
            .max_by_key(|(_, (_, seq))| *seq)
            .map(|(g, _)| *g)
    }

    /// All `(key, slot)` tags currently held (the dashboard's "live"
    /// view of the KV Cache tab), oldest tag first — so a consumer that
    /// folds the list into a per-key map (last write wins) keeps the
    /// most recent tag for a key running on several slots.
    pub fn live(&self) -> Vec<(String, GSlot)> {
        let mut v: Vec<(String, GSlot, u64)> = self
            .inner
            .lock()
            .unwrap()
            .slot_key
            .iter()
            .map(|(g, (k, s))| (k.clone(), *g, *s))
            .collect();
        v.sort_by_key(|(_, _, s)| *s);
        v.into_iter().map(|(k, g, _)| (k, g)).collect()
    }

    /// The candidate set for restore-candidate selection: the in-memory
    /// snapshot when the store holds entries, or — while the store is
    /// still cold (nothing saved since startup, no startup entries) — a
    /// one-shot disk scan that also warms the store (so meta files
    /// seeded directly on disk before the first save are visible).
    pub fn candidates(&self, meta_dir: &Path) -> Vec<Meta> {
        if self.inner.lock().unwrap().by_key.is_empty() {
            let metas = hashing::scan_all_meta(meta_dir);
            if !metas.is_empty() {
                let mut inner = self.inner.lock().unwrap();
                for m in &metas {
                    inner.by_key.insert(m.key.clone(), m.clone());
                }
            }
            metas
        } else {
            self.snapshot()
        }
    }

    /// A copy of the in-memory meta set (all models).
    pub fn snapshot(&self) -> Vec<Meta> {
        self.inner
            .lock()
            .unwrap()
            .by_key
            .values()
            .cloned()
            .collect()
    }

    /// Number of mirrored meta entries.
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().by_key.len()
    }

    /// Whether the store holds no mirrored meta entries.
    pub fn is_empty(&self) -> bool {
        self.inner.lock().unwrap().by_key.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn pin_persists_to_disk_and_mirrors_to_store() {
        let td = tempdir().unwrap();
        let store = MetaStore::new();
        // a meta file on disk (write-through: disk first, then store)
        hashing::write_meta(td.path(), "k", "p", &["b".into()], 100, "m").unwrap();
        store.insert(hashing::scan_all_meta(td.path()).pop().unwrap());
        assert!(!store.is_pinned("k"));
        assert!(store.pinned_keys().is_empty());
        // pin: disk first (the file carries the flag), then the store
        assert!(store.pin(td.path(), "m", "k", true).unwrap());
        let on_disk = hashing::scan_all_meta(td.path())
            .into_iter()
            .find(|m| m.key == "k")
            .unwrap();
        assert!(on_disk.pinned);
        assert!(store.is_pinned("k"));
        assert_eq!(store.pinned_keys(), vec!["k".to_string()]);
        // unpin: both sides clear
        assert!(!store.pin(td.path(), "m", "k", false).unwrap());
        let on_disk = hashing::scan_all_meta(td.path())
            .into_iter()
            .find(|m| m.key == "k")
            .unwrap();
        assert!(!on_disk.pinned);
        assert!(!store.is_pinned("k"));
        // unknown key -> NotFound (the endpoint maps it to a 404)
        let err = store.pin(td.path(), "m", "zz", true).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    }

    fn meta(key: &str, ts: f64) -> Meta {
        Meta {
            key: key.to_string(),
            model_id: "m".to_string(),
            prefix_len: 1,
            wpb: 100,
            blocks: vec!["b".to_string()],
            timestamp: ts,
            pinned: false,
        }
    }

    #[test]
    fn resync_loads_from_disk_and_drops_orphan_tags() {
        let td = tempdir().unwrap();
        let store = MetaStore::new();
        // a tag whose key never had a meta file is dropped by the sync
        store.set_slot(GSlot { be: 0, slot: 0 }, "ghost");
        assert_eq!(store.live().len(), 1);
        assert_eq!(store.resync(td.path()), 0, "empty dir");
        assert!(store.live().is_empty());

        hashing::write_meta(td.path(), "k1", "p", &["b".into()], 100, "m").unwrap();
        hashing::write_meta(td.path(), "k2", "p", &["b".into()], 100, "m").unwrap();
        assert_eq!(store.resync(td.path()), 2);
        assert_eq!(store.snapshot().len(), 2);
        assert!(store.live_slot("k1").is_none());
    }

    #[test]
    fn remove_forgets_the_key_and_its_tags() {
        let td = tempdir().unwrap();
        let store = MetaStore::new();
        hashing::write_meta(td.path(), "k1", "p", &["b".into()], 100, "m").unwrap();
        hashing::write_meta(td.path(), "k2", "p", &["b".into()], 100, "m").unwrap();
        assert_eq!(store.resync(td.path()), 2);
        store.set_slot(GSlot { be: 0, slot: 0 }, "k1");
        // a prune-like removal: the entry and its tag go away
        let (key, model) = hashing::prune_meta(td.path(), 1).pop().unwrap();
        assert_eq!((key.as_str(), model.as_str()), ("k1", "m"));
        assert!(store.remove(&key));
        assert_eq!(store.len(), 1);
        assert!(store.live_slot("k1").is_none());
    }

    #[test]
    fn insert_touch_remove_roundtrip() {
        let store = MetaStore::new();
        store.insert(meta("k1", 1.0));
        assert_eq!(store.len(), 1);
        store.touch("k1");
        assert!(store.snapshot()[0].timestamp >= 1.0);
        assert!(store.remove("k1"));
        assert!(store.is_empty());
        assert!(!store.remove("k1"), "double remove");
        store.touch("k1"); // missing entry: no-op
    }

    #[test]
    fn slot_tags_follow_the_last_kv_belief() {
        let s00 = GSlot { be: 0, slot: 0 };
        let s11 = GSlot { be: 1, slot: 1 };
        let store = MetaStore::new();
        store.insert(meta("k1", 1.0));
        store.insert(meta("k2", 2.0));

        store.set_slot(s00, "k1");
        assert_eq!(store.live_slot("k1"), Some(s00));
        // the same slot later runs another key: the old tag moves
        store.set_slot(s00, "k2");
        assert_eq!(store.live_slot("k1"), None);
        assert_eq!(store.live_slot("k2"), Some(s00));
        // two slots may run the same key: the latest tag wins
        store.set_slot(s11, "k2");
        assert_eq!(store.live_slot("k2"), Some(s11));
        // a failed restore clears the slot's belief
        store.clear_slot(s11);
        assert_eq!(store.live_slot("k2"), Some(s00));
        // removing a key drops its tags (s00's tag was on k2; s11's was
        // cleared) — nothing is left
        store.remove("k2");
        assert!(store.live_slot("k2").is_none());
        assert!(store.live().is_empty());
    }

    #[test]
    fn candidates_cold_load_warms_the_store() {
        let td = tempdir().unwrap();
        let store = MetaStore::new();
        assert!(store.is_empty());
        hashing::write_meta(td.path(), "k1", "p", &["b".into()], 100, "m").unwrap();
        assert_eq!(store.candidates(td.path()).len(), 1);
        // the scan warmed the store: later calls are memory-only and
        // no longer see externally added files (until a resync)
        hashing::write_meta(td.path(), "k2", "p", &["b".into()], 100, "m").unwrap();
        assert_eq!(store.candidates(td.path()).len(), 1);
        assert_eq!(store.resync(td.path()), 2);
        assert_eq!(store.candidates(td.path()).len(), 2);
    }
}
