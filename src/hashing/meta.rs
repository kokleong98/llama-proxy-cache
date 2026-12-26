//! The meta-file lifecycle: the [`Meta`] struct, the directory scan,
//! building/writing (atomic temp + rename, with the legacy-name
//! migration), the LRU touch, the existence probe, the bounded LRU
//! prune, the operator pin and the corrupt-file cleanup.

use serde::{Deserialize, Serialize};
use std::path::Path;

use super::names::{locate_meta, meta_basename, parse_meta_stem};

/// A parsed `.meta.json` file describing a cached KV prefix.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Meta {
    pub key: String,
    pub model_id: String,
    pub prefix_len: usize,
    pub wpb: usize,
    pub blocks: Vec<String>,
    pub timestamp: f64,
    /// Operator pin: excluded from every cleanup path (`prune_meta` LRU
    /// and the `kv_cleanup` chain-depth eviction) — the entry is never
    /// removed, and its meta file + KV files stay on disk until the pin
    /// is released (or the file is deleted by hand). Pinned entries do
    /// not count toward the `META_MAX` bound or occupy a chain depth
    /// slot — pinning an entry never displaces another. `serde(default)`:
    /// pre-pin meta files (without the field) read as unpinned, so old
    /// caches keep working unchanged.
    #[serde(default)]
    pub pinned: bool,
}

/// Scan META_DIR for `*.meta.json` files, most recently modified first
/// (port of `scan_all_meta`). Corrupt files are skipped with a warning.
pub fn scan_all_meta(meta_dir: &Path) -> Vec<Meta> {
    let mut entries: Vec<(std::time::SystemTime, String, Meta)> = Vec::new();
    let rd = match std::fs::read_dir(meta_dir) {
        Ok(rd) => rd,
        Err(e) => {
            tracing::debug!("scan_meta read_dir failed: {e}");
            return Vec::new();
        }
    };
    for entry in rd.flatten() {
        let path = entry.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if !name.ends_with(".meta.json") {
            continue;
        }
        match std::fs::read_to_string(&path) {
            Ok(txt) => match serde_json::from_str::<Meta>(&txt) {
                Ok(meta) => {
                    let mtime = std::fs::metadata(&path)
                        .and_then(|m| m.modified())
                        .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
                    entries.push((mtime, name, meta));
                }
                Err(e) => tracing::warn!("scan_meta_fail {}: {e}", path.display()),
            },
            Err(e) => tracing::warn!("scan_meta_fail {}: {e}", path.display()),
        }
    }
    // mtime desc; ties -> filename asc (mirrors Python's sorted glob +
    // stable sort by mtime, reverse=True)
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let metas: Vec<Meta> = entries.into_iter().map(|(_, _, m)| m).collect();
    tracing::debug!("scan_meta n_found={}", metas.len());
    metas
}

/// Build the [`Meta`] value for a save under `key` (the same content the
/// save path writes to disk and mirrors in the in-memory
/// [`crate::meta_store::MetaStore`], so both hold identical data).
pub fn meta_for(
    key: &str,
    prefix_text: &str,
    blocks: &[String],
    wpb: usize,
    model_id: &str,
) -> Meta {
    Meta {
        key: key.to_string(),
        model_id: model_id.to_string(),
        prefix_len: prefix_text.chars().count(),
        wpb,
        blocks: blocks.to_vec(),
        timestamp: now_secs(),
        pinned: false,
    }
}

/// Write/overwrite the meta file for an already-built [`Meta`]
/// (same atomic write as [`write_meta`]).
pub fn write_meta_meta(meta_dir: &Path, meta: &Meta) -> std::io::Result<()> {
    std::fs::create_dir_all(meta_dir)?;
    write_meta_atomic(meta_dir, &meta.key, meta)
}

/// Write/overwrite the meta file for `key` (port of `write_meta`).
///
/// The write is atomic (temp file in the same directory + rename — see
/// [`write_meta_atomic`]): a concurrent reader (restore candidate scan,
/// periodic cleanup) can never observe a half-written file.
pub fn write_meta(
    meta_dir: &Path,
    key: &str,
    prefix_text: &str,
    blocks: &[String],
    wpb: usize,
    model_id: &str,
) -> std::io::Result<()> {
    write_meta_meta(meta_dir, &meta_for(key, prefix_text, blocks, wpb, model_id))
}

/// Counter for unique temp-file suffixes (a crash between the temp write
/// and the rename can leave one behind; the unique name keeps two
/// concurrent writers from clobbering each other's temp file).
static META_TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Atomically persist `meta` as its model-prefixed file
/// (`{lowercase(model_id)}_{key}.meta.json`, see [`meta_basename`]):
/// write a temp file in the same directory, then rename it over the
/// target. Same-directory rename is atomic on POSIX and on Windows, so
/// the meta file is always either the old complete content or the new
/// complete content — never a partial write. The temp file is removed if
/// the rename fails. A legacy bare `{key}.meta.json` file (a
/// pre-model-prefix write of this same key — the key embeds the model id
/// in its hash, so a bare file can only ever be this key's own) is
/// removed after the rename, migrating the entry to the prefixed name so
/// a key never exists under both shapes.
fn write_meta_atomic(meta_dir: &Path, key: &str, meta: &Meta) -> std::io::Result<()> {
    let name = meta_basename(&meta.model_id, key);
    let path = meta_dir.join(&name);
    let txt = serde_json::to_string_pretty(meta).map_err(std::io::Error::other)?;
    let tmp = meta_dir.join(format!(
        "{name}.tmp-{}-{}",
        std::process::id(),
        META_TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::write(&tmp, txt)?;
    if let Err(e) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    // Migrate: drop the legacy bare file this key was saved under before
    // the model-prefix naming (a missing file is normal — nothing to
    // migrate).
    let legacy = meta_dir.join(format!("{key}.meta.json"));
    if legacy.is_file()
        && let Err(e) = std::fs::remove_file(&legacy)
    {
        tracing::warn!("write_meta_migrate_fail {}: {e}", legacy.display());
    }
    Ok(())
}

/// Update the timestamp of an existing meta file (port of `touch_meta`).
/// Missing/unreadable files only produce warnings. The rewrite is atomic
/// (see [`write_meta_atomic`]) so a concurrent `write_meta` of the same
/// key can never leave a half-written file behind; a file still under its
/// legacy bare name is migrated to the model-prefixed name by that
/// rewrite (see [`super::names::locate_meta`]).
pub fn touch_meta(meta_dir: &Path, model_id: &str, key: &str) {
    let Some(path) = locate_meta(meta_dir, model_id, key) else {
        tracing::warn!("touch_meta_missing key={}", short(key));
        return;
    };
    let Ok(txt) = std::fs::read_to_string(&path) else {
        tracing::warn!("touch_meta_read_fail key={}", short(key));
        return;
    };
    let Ok(mut meta) = serde_json::from_str::<Meta>(&txt) else {
        tracing::warn!("touch_meta_read_fail key={}", short(key));
        return;
    };
    meta.timestamp = now_secs();
    if let Err(e) = write_meta_atomic(meta_dir, key, &meta) {
        tracing::warn!("touch_meta_fail key={}: {e}", short(key));
    } else {
        tracing::debug!("touch_meta_ok key={}", short(key));
    }
}

/// Whether `key`'s meta file currently exists on disk (in either the
/// current model-prefixed or the legacy bare name — see
/// [`super::names::locate_meta`]).
///
/// The file-health probe behind `SKIP_SAVE_ON_SELF_RESTORE`'s warm-restore
/// rule: a no-op "already running" restore makes no backend call, so the KV
/// file's presence is only trusted while the meta file still exists — a
/// missing meta file makes the post-request save re-write the pair (heal).
/// The KV file itself is not checked: it lives in the backend's
/// `slot_save_path` dir, which the proxy may not even see, and a missing KV
/// file self-heals one round later via the rejected-restore path
/// (`remove_stale_meta` + re-save).
pub fn meta_exists(meta_dir: &Path, model_id: &str, key: &str) -> bool {
    locate_meta(meta_dir, model_id, key).is_some()
}

/// Bounded LRU pruning (deviation from Python, which never prunes).
///
/// Removes the oldest unpinned `.meta.json` files until `META_DIR` holds
/// at most `max` files. "Oldest" is the smallest `timestamp` (the last
/// successful save/restore time), with ties broken by file mtime and then
/// filename. Unreadable/unparseable files are treated as oldest — they are
/// useless to candidate lookup anyway. `max == 0` disables pruning.
///
/// **Pinned entries are never pruned** (see [`Meta::pinned`]) and do not
/// count toward the `max` bound — the bound applies to the unpinned files
/// only, so pinning an entry never displaces another (same contract as
/// the `kv_cleanup` chain-depth rule).
///
/// Returns `(key, model_id)` of the removed meta files, oldest first.
/// When the file parsed, both come from the meta content itself; when it
/// did not (corrupt), both are recovered from the FILENAME (the key is
/// 64-hex, so the last underscore splits the model prefix — see
/// [`super::names::parse_meta_stem`]; only a legacy bare name yields an empty
/// `model_id`). The caller uses the pair to address the pruned KV files
/// (`{lowercase(model_id)}_{key}`) in the slot-save directories.
pub fn prune_meta(meta_dir: &Path, max: usize) -> Vec<(String, String)> {
    if max == 0 {
        return Vec::new();
    }
    let mut entries: Vec<(f64, std::time::SystemTime, String, Option<Meta>)> = Vec::new();
    let rd = match std::fs::read_dir(meta_dir) {
        Ok(rd) => rd,
        Err(e) => {
            tracing::debug!("prune_meta read_dir failed: {e}");
            return Vec::new();
        }
    };
    for entry in rd.flatten() {
        let path = entry.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if !name.ends_with(".meta.json") {
            continue;
        }
        let mtime = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        let (ts, meta) = match std::fs::read_to_string(&path) {
            Ok(txt) => match serde_json::from_str::<Meta>(&txt) {
                Ok(m) => (m.timestamp, Some(m)),
                Err(e) => {
                    tracing::debug!("prune_meta unreadable {}: {e}", path.display());
                    (0.0, None)
                }
            },
            Err(e) => {
                tracing::debug!("prune_meta unreadable {}: {e}", path.display());
                (0.0, None)
            }
        };
        entries.push((ts, mtime, name, meta));
    }
    // Pinned entries are never removed and do not count toward the bound
    // (pinning an entry never displaces another — same contract as the
    // kv_cleanup chain-depth rule): prune unpinned files down to `max`.
    let unpinned: Vec<(f64, std::time::SystemTime, String, Option<Meta>)> = entries
        .into_iter()
        .filter(|e| e.3.as_ref().is_none_or(|m| !m.pinned))
        .collect();
    let excess = unpinned.len().saturating_sub(max);
    if excess == 0 {
        return Vec::new();
    }
    // oldest first (timestamp asc, then mtime asc, then name asc)
    let mut unpinned = unpinned;
    unpinned.sort_by(|a, b| {
        a.0.partial_cmp(&b.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let mut removed: Vec<(String, String)> = Vec::with_capacity(excess);
    for (_, _, name, content_model) in unpinned.iter().take(excess) {
        // The content's own key/model id are authoritative when the file
        // parsed; for a corrupt file both are recovered from the filename
        // (the key is 64-hex, so the last underscore splits the model
        // prefix; a legacy bare name carries no model id).
        let stem = name.trim_end_matches(".meta.json");
        let (key, model_id) = match content_model {
            Some(m) => (m.key.clone(), m.model_id.clone()),
            // (model_id, key) from the stem; swap to (key, model_id)
            None => {
                let (m, k) = parse_meta_stem(stem);
                (k, m)
            }
        };
        let path = meta_dir.join(name);
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::debug!("prune_meta_removed key={}", short(&key));
                removed.push((key, model_id));
            }
            Err(e) => tracing::warn!("prune_meta_remove_fail {}: {e}", path.display()),
        }
    }
    tracing::info!("prune_meta removed={} max={max}", removed.len());
    removed
}

/// Set (or clear) the operator pin (`pinned` flag) on `key`'s meta file:
/// read, flip the flag, rewrite the same file atomically (a same-directory
/// temp file + rename over the path `locate_meta` found — the same
/// mechanism as [`write_meta_atomic`], so a concurrent reader can never
/// observe a half-written file). Every other field is preserved, so a pin
/// never changes the entry's timestamp or blocks.
///
/// Returns the resulting flag. `Ok(false)` when the key has no meta file
/// to pin (callers map that to a 404); an unreadable file is `Err` (corrupt
/// — the startup scan owns corrupt files). Pin state survives the process
/// restart (it is the on-disk truth) and every cleanup path — `prune_meta`
/// and the `kv_cleanup` chain-depth eviction — re-reads it each round, so
/// the pin only has to live in the one meta file.
pub fn set_pinned(
    meta_dir: &Path,
    model_id: &str,
    key: &str,
    pinned: bool,
) -> std::io::Result<bool> {
    let path = locate_meta(meta_dir, model_id, key)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "meta file not found"))?;
    let txt = std::fs::read_to_string(&path)?;
    let mut m: Meta = serde_json::from_str(&txt)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
    m.pinned = pinned;
    // Write to the EXACT located path (atomic temp + rename in the same
    // directory). Re-deriving the name from (model_id, key) could mismatch
    // the located file's casing/shape and create a duplicate, so the path
    // `locate_meta` found is authoritative.
    let out = serde_json::to_string_pretty(&m).map_err(std::io::Error::other)?;
    let tmp = meta_dir.join(format!(
        "{}.tmp-{}-{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("meta"),
        std::process::id(),
        META_TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::write(&tmp, out)?;
    if let Err(e) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(pinned)
}

/// Startup scan of `META_DIR`: remove the corrupt `.meta.json` files
/// (unreadable or failing the [`Meta`] schema) so a crash-corrupted cache
/// dir self-heals before the first request (deviation from Python, where
/// `scan_all_meta` merely skips them on every request).
///
/// Returns the keys of the removed meta files, in directory order: for a
/// current model-prefixed name the key is the filename minus the
/// `{lowercase(model_id)}` prefix and `.meta.json` (the key is 64-hex, so
/// the last underscore splits them — see [`super::names::parse_meta_stem`]); a legacy
/// bare name is the key itself. A missing/unreadable dir returns an empty
/// list; a removal failure is logged and the key is not counted.
pub fn clean_corrupt_meta(meta_dir: &Path) -> Vec<String> {
    let rd = match std::fs::read_dir(meta_dir) {
        Ok(rd) => rd,
        Err(e) => {
            tracing::debug!("clean_corrupt_meta read_dir failed: {e}");
            return Vec::new();
        }
    };
    let mut removed: Vec<String> = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if !name.ends_with(".meta.json") {
            continue;
        }
        let ok = match std::fs::read_to_string(&path) {
            Ok(txt) => serde_json::from_str::<Meta>(&txt).is_ok(),
            Err(e) => {
                tracing::debug!("clean_corrupt_meta unreadable {}: {e}", path.display());
                false
            }
        };
        if ok {
            continue;
        }
        let (_, key) = parse_meta_stem(name.trim_end_matches(".meta.json"));
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::warn!("clean_corrupt_meta removed key={}", short(&key));
                removed.push(key);
            }
            Err(e) => tracing::warn!("clean_corrupt_meta remove_fail {}: {e}", path.display()),
        }
    }
    removed
}

/// Current unix time in seconds (the meta-file `timestamp` clock;
/// `0.0` if the clock is pre-epoch).
pub fn now_secs() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn short(s: &str) -> String {
    s.chars().take(16).collect()
}
