//! Periodic KV cache + meta cleanup.
//!
//! Run by a background task (see `main`) every
//! `KV_CLEANUP_INTERVAL_SECS` seconds (`0` = the task is not spawned),
//! always on the blocking pool — no disk I/O ever blocks an async worker
//! thread or a request handler:
//!
//! 1. **Chain-depth eviction** (`MAX_CHAIN_KEPT_DEPTH`, default 2): a
//!    conversation prefix-chain is a sequence of cached keys of the same
//!    model (`model_id` + `wpb`) where each key's block list strictly
//!    extends the previous one's — successive turns of one conversation.
//!    Per chain only the newest `depth` keys (by last save/restore
//!    timestamp, so the rule behaves like a per-conversation LRU) are
//!    kept; the older keys' meta files and same-named KV files (in every
//!    `--slot-save-path` dir) are removed. **Pinned entries** (`pinned`
//!    flag in the meta file, set via `POST /_control/meta/pin` or by
//!    hand-editing the file) are never evicted — by this rule or by the
//!    LRU re-enforcement below — and do not occupy depth slots, so
//!    pinning an entry never displaces another.
//! 2. **`META_MAX` LRU re-enforcement**: the same `prune_meta` the
//!    per-save prune uses, so the bound is also enforced while idle (the
//!    per-save prune keeps running after every save). Pinned entries are
//!    counted toward the bound but never removed (see
//!    `hashing::prune_meta`).
//!
//! Race safety (the request path is never affected):
//! - meta files are always written atomically (same-directory temp file +
//!   rename — see `hashing::write_meta` / `touch_meta`), so this task can
//!   never observe a half-written file;
//! - before removing a planned eviction its meta file is re-read and its
//!   `timestamp` compared to the scan-time value: a restore (touch) or a
//!   save (rewrite) in between changes it and the key is skipped for this
//!   round — the next round picks it up again if it is still evictable;
//! - removal order is meta file first, KV files after (like the per-save
//!   prune): there is never a window in which a restore candidate exists
//!   without its KV file;
//! - a key evicted while its own save is in flight (the residual window
//!   after the re-check cannot be closed without locking the request
//!   path) self-heals: the later save rewrites the meta file and the KV
//!   file. Worst case is one extra full prefill — never an error.

use crate::config::Config;
use crate::hashing::{
    Meta, lcp_blocks, locate_meta, meta_basename, prune_meta, remove_kv_files, scan_all_meta,
};
use std::path::Path;

/// The outcome of one cleanup round (logging/tests).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CleanupStats {
    /// Keys evicted by the chain-depth rule (meta file + KV files removed).
    pub chain_evicted: usize,
    /// Planned evictions skipped because the meta file changed between the
    /// scan and the removal (re-checked, kept for this round — includes a
    /// pin that was set in that window).
    pub chain_skipped: usize,
    /// KV files removed on disk by the chain-depth evictions.
    pub chain_kv_removed: usize,
    /// Meta files pruned by the `META_MAX` LRU re-enforcement.
    pub lru_pruned: usize,
    /// KV files removed by the LRU re-enforcement.
    pub lru_kv_removed: usize,
}

/// One key planned for chain-depth eviction.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedEviction {
    pub key: String,
    pub model_id: String,
    /// The meta file's `timestamp` at scan time: the removal re-checks
    /// this exact value right before unlinking (see the module docs).
    pub timestamp: f64,
}

/// Pure chain-depth planning (no I/O — unit-testable): for every
/// conversation prefix-chain among `metas`, keep the newest `max_depth`
/// keys and return the rest as eviction candidates.
///
/// Two metas chain only when they share `model_id` and `wpb` and one's
/// `blocks` list is a **strict** prefix of the other's. A key's parent is
/// the *longest* cached key whose block list is its strict prefix, so
/// every chain is linear. "Newest" is by the meta `timestamp` (last
/// save/restore — restores touch it). Chains of at most `max_depth` keys
/// are left alone; `max_depth == 0` disables the rule entirely.
///
/// Pinned keys (`Meta::pinned`) are excluded from the returned list and
/// do NOT occupy depth slots — the same contract as `prune_meta`'s pin
/// handling: pinning an entry never displaces another. Each chain keeps
/// all its pinned keys plus the newest unpinned keys until `max_depth`
/// unpinned slots are filled.
pub fn plan_evictions(metas: &[Meta], max_depth: usize) -> Vec<PlannedEviction> {
    if max_depth == 0 || metas.len() <= max_depth {
        return Vec::new();
    }
    let n = metas.len();
    // For each key: the index of its longest-strict-prefix parent (same
    // model + wpb), if any.
    let mut parent: Vec<Option<usize>> = vec![None; n];
    for i in 0..n {
        let mut best: Option<usize> = None;
        for j in 0..n {
            if i == j || metas[i].model_id != metas[j].model_id || metas[i].wpb != metas[j].wpb {
                continue;
            }
            let (p, c) = (&metas[j].blocks, &metas[i].blocks);
            if p.len() < c.len() && lcp_blocks(p, c) == p.len() {
                let longer = best.is_none_or(|b| p.len() > metas[b].blocks.len());
                if longer {
                    best = Some(j);
                }
            }
        }
        parent[i] = best;
    }
    // How many cached keys extend each key (its children).
    let mut children = vec![0usize; n];
    for p in &parent {
        if let Some(p) = *p {
            children[p] += 1;
        }
    }
    // Walk each maximal chain from a leaf (a key nobody extends) up to
    // its root; chains are linear, so every key is visited exactly once.
    let mut visited = vec![false; n];
    let mut evict: Vec<PlannedEviction> = Vec::new();
    for leaf in 0..n {
        if visited[leaf] || children[leaf] > 0 {
            continue;
        }
        let mut chain: Vec<usize> = Vec::new(); // root -> leaf
        let mut cur: Option<usize> = Some(leaf);
        while let Some(i) = cur {
            if visited[i] {
                break;
            }
            visited[i] = true;
            chain.push(i);
            cur = parent[i];
        }
        if chain.len() <= max_depth {
            continue;
        }
        // Newest first by timestamp (deterministic tie: scan order).
        // Newest first by timestamp (deterministic tie: scan order).
        let mut order: Vec<usize> = (0..chain.len()).collect();
        order.sort_by(|&a, &b| {
            metas[chain[b]]
                .timestamp
                .partial_cmp(&metas[chain[a]].timestamp)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.cmp(&b))
        });
        // Pinned keys are never evicted by this rule and do not occupy a
        // depth slot (same contract as `prune_meta`: pinning an entry
        // never displaces another).
        let mut kept_unpinned = 0usize;
        for &i in &order {
            let m = &metas[chain[i]];
            if m.pinned {
                continue;
            }
            if kept_unpinned < max_depth {
                kept_unpinned += 1;
            } else {
                evict.push(PlannedEviction {
                    key: m.key.clone(),
                    model_id: m.model_id.clone(),
                    timestamp: m.timestamp,
                });
            }
        }
    }
    evict
}

/// The TOCTOU re-check: whether `key`'s meta file (located for
/// `model_id` — current model-prefixed or legacy bare name, see
/// `hashing::locate_meta`) still exists on disk with exactly the
/// `timestamp` recorded at scan time — i.e. no restore (touch) or save
/// (rewrite) happened between the scan and the removal. A missing file
/// counts as "still planned" (nothing protects it anymore and the KV
/// file removal below is idempotent); unreadable content counts as
/// changed (it is corrupt, not this key's entry — the startup scan and
/// the LRU prune own corrupt files).
///
/// The pin state is re-read too: a pin set after the scan protects the
/// key — it is reported as `Changed` (the caller skips it for this
/// round, and the next round will not plan it either since the scan
/// reads the pin).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StillPlanned {
    /// Timestamp unchanged and still unpinned: safe to remove.
    Unchanged,
    /// Changed (touched, saved, or the pin was set in between): skip
    /// for this round.
    Changed,
}

fn meta_still_planned(meta_dir: &Path, model_id: &str, key: &str, timestamp: f64) -> StillPlanned {
    let Some(path) = locate_meta(meta_dir, model_id, key) else {
        return StillPlanned::Unchanged;
    };
    match std::fs::read_to_string(&path)
        .ok()
        .and_then(|txt| serde_json::from_str::<Meta>(&txt).ok())
    {
        Some(m) => {
            // A pin set after the scan protects the key, whatever the
            // timestamp now says.
            if m.pinned || m.timestamp != timestamp {
                StillPlanned::Changed
            } else {
                StillPlanned::Unchanged
            }
        }
        None => StillPlanned::Changed,
    }
}

/// Run one cleanup round (blocking — call from
/// `tokio::task::spawn_blocking`).
///
/// The chain-depth evictions run first (each candidate re-checked right
/// before removal — see the module docs), then the `META_MAX` LRU
/// re-enforcement (a no-op when `meta_max == 0` or under bound). A
/// missing meta dir makes the round a no-op; per-file failures are
/// logged and swallowed (cleanup never fails the proxy).
pub fn run_cleanup(config: &Config) -> CleanupStats {
    let mut stats = CleanupStats::default();
    let metas = scan_all_meta(&config.meta_dir);
    for p in plan_evictions(&metas, config.max_chain_kept_depth) {
        // A pinned entry is never removed: pinned at scan time it was
        // not planned at all; pinned in between, the re-check below
        // reports `Changed` and skips it.
        if meta_still_planned(&config.meta_dir, &p.model_id, &p.key, p.timestamp)
            != StillPlanned::Unchanged
        {
            stats.chain_skipped += 1;
            continue;
        }
        let meta_path = config.meta_dir.join(meta_basename(&p.model_id, &p.key));
        match std::fs::remove_file(&meta_path) {
            Ok(()) => {
                tracing::info!("kv_cleanup_chain_evicted key={}", short16(&p.key));
                stats.chain_evicted += 1;
                stats.chain_kv_removed +=
                    remove_kv_files(&config.slot_save_dirs(), &p.key, &p.model_id);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Gone in the meantime (e.g. a concurrent per-save prune
                // already removed it): nothing to do.
            }
            Err(e) => {
                tracing::warn!("kv_cleanup_meta_remove_fail {}: {e}", meta_path.display());
            }
        }
    }
    // The `META_MAX` LRU bound (also enforced while idle, like the
    // per-save prune).
    let dirs = config.slot_save_dirs();
    let pruned = prune_meta(&config.meta_dir, config.meta_max);
    for (key, model_id) in &pruned {
        stats.lru_kv_removed += remove_kv_files(&dirs, key, model_id);
    }
    stats.lru_pruned = pruned.len();
    if stats.chain_evicted + stats.chain_skipped + stats.lru_pruned > 0 {
        tracing::info!(
            "kv_cleanup_round chain_evicted={} chain_skipped={} lru_pruned={}",
            stats.chain_evicted,
            stats.chain_skipped,
            stats.lru_pruned
        );
    }
    stats
}

fn short16(s: &str) -> String {
    s.chars().take(16).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{BackendConf, BackendRole};
    use crate::hashing::write_meta;
    use std::time::Duration;

    fn set_meta_ts(dir: &Path, key: &str, ts: f64) {
        // the test metas are all written for model "m"
        let path = dir.join(meta_basename("m", key));
        let txt = std::fs::read_to_string(&path).unwrap();
        let mut m: Meta = serde_json::from_str(&txt).unwrap();
        m.timestamp = ts;
        std::fs::write(&path, serde_json::to_string_pretty(&m).unwrap()).unwrap();
    }

    fn write_chain(td: &Path, keys: &[&str], ts: &[f64]) {
        assert_eq!(keys.len(), ts.len());
        for (i, (k, t)) in keys.iter().zip(ts.iter()).enumerate() {
            // blocks: the first i+1 of a fixed alphabet, so each key's
            // block list strictly extends the previous key's.
            let blocks: Vec<String> = (0..i + 1).map(|j| format!("b{j}")).collect();
            write_meta(td, k, "p", &blocks, 100, "m").unwrap();
            set_meta_ts(td, k, *t);
        }
    }

    fn cfg_for(meta_dir: &Path, save_dir: &Path, depth: usize, meta_max: usize) -> Config {
        Config::new(
            vec![BackendConf {
                url: "http://127.0.0.1:8000".to_string(),
                n_slots: 1,
                slot_save_path: Some(save_dir.to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            }],
            100,
            500,
            0.1,
            meta_dir.to_path_buf(),
            Duration::from_secs(1),
            "llama.cpp".to_string(),
            0,
        )
        .with_max_chain_kept_depth(depth)
        .with_meta_max(meta_max)
    }

    #[test]
    fn eviction_removes_meta_and_kv_files() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        // chain k1 -> k2 -> k3 -> k4; k3 is the newest (restored last).
        write_chain(
            &meta_dir,
            &["k1", "k2", "k3", "k4"],
            &[100.0, 200.0, 400.0, 300.0],
        );
        // KV files for all four (model-prefixed names).
        for k in ["k1", "k2", "k3", "k4"] {
            std::fs::write(save_dir.join(format!("m_{k}")), b"kv").unwrap();
        }
        let config = cfg_for(&meta_dir, &save_dir, 2, 0 /* LRU off */);
        let stats = run_cleanup(&config);

        // Keep the two newest: k3 (400), k4 (300); evict k1, k2.
        assert_eq!(stats.chain_evicted, 2, "stats: {stats:?}");
        assert_eq!(stats.chain_kv_removed, 2, "stats: {stats:?}");
        assert_eq!(stats.lru_pruned, 0, "stats: {stats:?}");
        assert!(!meta_dir.join("m_k1.meta.json").exists());
        assert!(!meta_dir.join("m_k2.meta.json").exists());
        assert!(meta_dir.join("m_k3.meta.json").exists());
        assert!(meta_dir.join("m_k4.meta.json").exists());
        assert!(!save_dir.join("m_k1").exists());
        assert!(!save_dir.join("m_k2").exists());
        assert!(save_dir.join("m_k3").exists());
        assert!(save_dir.join("m_k4").exists());
    }

    #[test]
    fn eviction_uses_chain_members_not_scan_positions() {
        // Regression: the eviction plan iterates CHAIN positions (newest
        // first) and must map them back through `chain` to meta indices
        // (`metas[chain[i]]`). Indexing the global scan order directly
        // (`metas[i]`) evicts whatever metas happen to sit at those
        // global positions — often the NEWEST chain member or an
        // unrelated key. The unrelated key below (written last => newest
        // mtime => scans first, global index 0) shifts every chain
        // member's global index away from its chain position.
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        // chain k1 -> k2 -> k3 -> k4; k3 is the newest (restored last).
        write_chain(
            &meta_dir,
            &["k1", "k2", "k3", "k4"],
            &[100.0, 200.0, 400.0, 300.0],
        );
        for k in ["k1", "k2", "k3", "k4"] {
            std::fs::write(save_dir.join(format!("m_{k}")), b"kv").unwrap();
        }
        // Written last => newest mtime => first in the scan order.
        write_meta(&meta_dir, "zz", "p", &["solo".to_string()], 100, "m").unwrap();
        set_meta_ts(&meta_dir, "zz", 500.0);

        let config = cfg_for(&meta_dir, &save_dir, 2, 0 /* LRU off */);
        let stats = run_cleanup(&config);

        // Oldest chain members evicted: k1 (100), k2 (200).
        assert_eq!(stats.chain_evicted, 2, "stats: {stats:?}");
        assert!(!meta_dir.join("m_k1.meta.json").exists());
        assert!(!meta_dir.join("m_k2.meta.json").exists());
        // Newest kept: k3 (400), k4 (300); unrelated key untouched.
        assert!(meta_dir.join("m_k3.meta.json").exists());
        assert!(meta_dir.join("m_k4.meta.json").exists());
        assert!(meta_dir.join("m_zz.meta.json").exists());
        assert!(!save_dir.join("m_k1").exists());
        assert!(!save_dir.join("m_k2").exists());
        assert!(save_dir.join("m_k3").exists());
        assert!(save_dir.join("m_k4").exists());
    }

    #[test]
    fn depth_zero_keeps_everything() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        write_chain(&meta_dir, &["k1", "k2", "k3"], &[1.0, 2.0, 3.0]);
        let config = cfg_for(&meta_dir, &save_dir, 0 /* disabled */, 0);
        let stats = run_cleanup(&config);
        assert_eq!(stats.chain_evicted, 0, "stats: {stats:?}");
        assert_eq!(scan_all_meta(&meta_dir).len(), 3);
    }

    #[test]
    fn lru_reenforcement_prunes_beyond_meta_max() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        // three unrelated singletons (no chains) that exceed meta_max.
        for (i, k) in ["a", "b", "c"].iter().enumerate() {
            write_meta(&meta_dir, k, "p", &[format!("s{i}")], 100, "m").unwrap();
            set_meta_ts(&meta_dir, k, 100.0 + i as f64);
            std::fs::write(save_dir.join(format!("m_{k}")), b"kv").unwrap();
        }
        let config = cfg_for(&meta_dir, &save_dir, 0 /* chain off */, 2);
        let stats = run_cleanup(&config);
        assert_eq!(stats.lru_pruned, 1, "stats: {stats:?}");
        assert_eq!(stats.lru_kv_removed, 1, "stats: {stats:?}");
        assert_eq!(scan_all_meta(&meta_dir).len(), 2);
        // the oldest (a) was pruned
        assert!(!meta_dir.join("m_a.meta.json").exists());
        assert!(!save_dir.join("m_a").exists());
        assert!(meta_dir.join("m_b.meta.json").exists());
        assert!(meta_dir.join("m_c.meta.json").exists());
    }

    #[test]
    fn chain_eviction_never_removes_pinned_member() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        // chain k1 -> k2 -> k3 -> k4; k3 is the newest (restored last).
        write_chain(
            &meta_dir,
            &["k1", "k2", "k3", "k4"],
            &[100.0, 200.0, 400.0, 300.0],
        );
        for k in ["k1", "k2", "k3", "k4"] {
            std::fs::write(save_dir.join(format!("m_{k}")), b"kv").unwrap();
        }
        // Pin the OLDEST member: the depth-1 rule keeps only the newest
        // UNPINNED member (k3). The pinned k1 neither occupies a depth
        // slot nor is evicted, so the two next-oldest unpinned members
        // (k2, k4) are evicted instead — pinning never displaces another,
        // but it doesn't shelter the rest of the chain either.
        crate::hashing::set_pinned(&meta_dir, "m", "k1", true).unwrap();
        let config = cfg_for(&meta_dir, &save_dir, 1, 0 /* LRU off */);
        let stats = run_cleanup(&config);
        assert_eq!(stats.chain_evicted, 2, "stats: {stats:?}");
        assert!(!meta_dir.join("m_k2.meta.json").exists());
        assert!(!save_dir.join("m_k2").exists());
        assert!(!meta_dir.join("m_k4.meta.json").exists());
        assert!(!save_dir.join("m_k4").exists());
        // the pinned member, its KV file, and the newest member survive
        assert!(meta_dir.join("m_k1.meta.json").exists());
        assert!(save_dir.join("m_k1").exists());
        assert!(meta_dir.join("m_k3.meta.json").exists());
        assert!(save_dir.join("m_k3").exists());
    }

    #[test]
    fn lru_reenforcement_never_prunes_pinned() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        // three unrelated singletons (no chains) that exceed meta_max;
        // the oldest (a) is pinned.
        for (i, k) in ["a", "b", "c"].iter().enumerate() {
            write_meta(&meta_dir, k, "p", &[format!("s{i}")], 100, "m").unwrap();
            set_meta_ts(&meta_dir, k, 100.0 + i as f64);
            std::fs::write(save_dir.join(format!("m_{k}")), b"kv").unwrap();
        }
        crate::hashing::set_pinned(&meta_dir, "m", "a", true).unwrap();
        let config = cfg_for(&meta_dir, &save_dir, 0 /* chain off */, 2);
        let stats = run_cleanup(&config);
        // pinned entries do not count toward the bound: the two
        // unpinned files are within max=2, so nothing is pruned.
        assert_eq!(stats.lru_pruned, 0, "stats: {stats:?}");
        assert_eq!(scan_all_meta(&meta_dir).len(), 3);
        // unpinning puts (a) back in the pool: now it is the oldest
        // unpinned file and exceeds the bound.
        crate::hashing::set_pinned(&meta_dir, "m", "a", false).unwrap();
        let stats = run_cleanup(&config);
        assert_eq!(stats.lru_pruned, 1, "stats: {stats:?}");
        assert!(!meta_dir.join("m_a.meta.json").exists());
        assert!(!save_dir.join("m_a").exists());
    }

    #[test]
    fn toctou_skip_when_meta_changed_between_scan_and_remove() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        write_chain(&meta_dir, &["k1", "k2"], &[100.0, 200.0]);
        // Snapshot + plan first...
        let snapshot = scan_all_meta(&meta_dir);
        let planned = plan_evictions(&snapshot, 1);
        assert_eq!(planned.len(), 1, "planned: {planned:?}");
        // ...then the key's timestamp changes (a save/restore happened):
        set_meta_ts(&meta_dir, "k1", 999.0);
        assert_eq!(
            meta_still_planned(
                &meta_dir,
                &planned[0].model_id,
                &planned[0].key,
                planned[0].timestamp
            ),
            StillPlanned::Changed,
            "k1 changed after the scan -> must be skipped"
        );
        // an unchanged key is still planned
        set_meta_ts(&meta_dir, "k2", 200.0);
        assert_eq!(
            meta_still_planned(&meta_dir, "m", "k2", 200.0),
            StillPlanned::Unchanged
        );
    }

    #[test]
    fn toctou_missing_meta_still_planned() {
        let td = tempfile::tempdir().unwrap();
        // A missing file (in every name shape) counts as still planned
        // (idempotent removal).
        assert_eq!(
            meta_still_planned(td.path(), "m", "nope", 1.0),
            StillPlanned::Unchanged
        );
    }

    #[test]
    fn toctou_corrupt_meta_is_not_still_planned() {
        let td = tempfile::tempdir().unwrap();
        std::fs::write(td.path().join("bad.meta.json"), "not json").unwrap();
        assert_eq!(
            meta_still_planned(td.path(), "m", "bad", 1.0),
            StillPlanned::Changed
        );
    }

    #[test]
    fn toctou_pin_set_after_scan_protects_key() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        write_chain(&meta_dir, &["k1", "k2"], &[100.0, 200.0]);
        // k1 was planned for eviction at scan time...
        let snapshot = scan_all_meta(&meta_dir);
        let planned = plan_evictions(&snapshot, 1);
        let k1 = planned.iter().find(|p| p.key == "k1").expect("k1 planned");
        // ...then the operator pinned it: the re-check must skip it.
        crate::hashing::set_pinned(&meta_dir, "m", "k1", true).unwrap();
        assert_eq!(
            meta_still_planned(&meta_dir, &k1.model_id, &k1.key, k1.timestamp),
            StillPlanned::Changed,
            "a pin set between the scan and the removal protects the key"
        );
    }

    #[test]
    fn missing_meta_dir_is_a_noop() {
        let td = tempfile::tempdir().unwrap();
        let config = cfg_for(&td.path().join("nope"), &td.path().join("kv"), 2, 5);
        let stats = run_cleanup(&config);
        assert_eq!(stats, CleanupStats::default(), "stats: {stats:?}");
    }

    #[test]
    fn run_cleanup_is_idempotent() {
        let td = tempfile::tempdir().unwrap();
        let meta_dir = td.path().join("meta");
        let save_dir = td.path().join("kv");
        std::fs::create_dir_all(&save_dir).unwrap();
        write_chain(&meta_dir, &["k1", "k2", "k3"], &[1.0, 2.0, 3.0]);
        let config = cfg_for(&meta_dir, &save_dir, 1, 0);
        let first = run_cleanup(&config);
        assert_eq!(first.chain_evicted, 2, "first: {first:?}");
        let second = run_cleanup(&config);
        assert_eq!(second.chain_evicted, 0, "second: {second:?}");
        assert_eq!(scan_all_meta(&meta_dir).len(), 1);
    }
}
