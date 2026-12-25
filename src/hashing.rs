//! Hashing + meta files (port of `hashing.py`).
//!
//! - `raw_prefix`: message contents (no roles) joined by a double newline.
//! - Words: `\w+` on the lowercased text (letters, digits, underscore;
//!   Unicode aware, like Python's `\w` on `str`).
//! - Blocks: chunks of `wpb` words, each SHA256-hashed.
//! - Cache key: `sha256(model_id + "\n" + raw_prefix)`.
//! - Meta files: `{lowercase(model_id)}_{key}.meta.json` in META_DIR
//!   (mirroring the KV cache filename, see `kv_basename`) containing
//!   `key`, `model_id`, `prefix_len`, `wpb`, `blocks`, `timestamp`,
//!   `pinned` (operator pin — excluded from every cleanup path; see
//!   `Meta::pinned`).
//!   Pre-model-prefix writes used the legacy bare `{key}.meta.json`
//!   name; those are still read (`locate_meta`) and migrated on the next
//!   write (`write_meta_atomic`).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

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

/// Join message contents (no roles) with `"\n\n"`, skipping empty ones
/// (port of `raw_prefix`).
pub fn raw_prefix(messages: &[serde_json::Value]) -> String {
    let mut parts: Vec<String> = Vec::new();
    for msg in messages {
        let content = match msg.get("content") {
            None | Some(serde_json::Value::Null) => continue,
            Some(serde_json::Value::String(s)) => s.clone(),
            // Non-string content: use its JSON text representation
            // (Python used `str(content)`; null is treated as empty).
            Some(other) => other.to_string(),
        };
        let trimmed = content.trim();
        if !trimmed.is_empty() {
            parts.push(trimmed.to_string());
        }
    }
    let text = parts.join("\n\n").trim().to_string();
    tracing::debug!("raw_prefix len_chars={}", text.chars().count());
    text
}

/// Word tokens: `\w+` on the lowercased text
/// (Unicode letters/digits + underscore — same spirit as Python's `\w+`).
pub fn words_from_text(text: &str) -> Vec<String> {
    let mut words: Vec<String> = Vec::new();
    let mut cur = String::new();
    for c in text.to_lowercase().chars() {
        if c.is_alphanumeric() || c == '_' {
            cur.push(c);
        } else if !cur.is_empty() {
            words.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        words.push(cur);
    }
    words
}

/// SHA256 hex of each `wpb`-word block of the text (port of
/// `block_hashes_from_text`).
pub fn block_hashes_from_text(text: &str, wpb: usize) -> Vec<String> {
    let words = words_from_text(text);
    let mut hashes: Vec<String> = Vec::new();
    if wpb > 0 {
        for chunk in words.chunks(wpb) {
            let block = chunk.join(" ");
            hashes.push(prefix_key_sha256(&block));
        }
    }
    tracing::debug!("block_hashes n_blocks={} wpb={wpb}", hashes.len());
    hashes
}

/// Length of the common block prefix of two block-hash lists
/// (port of `lcp_blocks`).
pub fn lcp_blocks(a: &[String], b: &[String]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

/// SHA256 hex wrapper; the cache key is computed over
/// `model_id + "\n" + raw_prefix` (port of `prefix_key_sha256`).
pub fn prefix_key_sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

/// Filesystem-safe form of a model id for cache filenames: every
/// character outside `[a-z0-9._-]` becomes `_`, and runs of dots collapse
/// to one (llama-server's `fs_validate_filename` rejects `/`, `\`,
/// `: * ? " < > |`, control characters and any `..` in a filename).
/// Idempotent, and the identity on already-safe ids — existing cache
/// filenames are unaffected. A backend that reports its model id as a
/// full path (the default llama-server launch, without `--alias`) would
/// otherwise produce KV filenames the backend rejects with
/// `400 Invalid filename`.
pub fn sanitize_model_prefix(model_id: &str) -> String {
    let mut out = String::with_capacity(model_id.len());
    let mut prev_dot = false;
    for c in model_id.chars() {
        let c = c.to_ascii_lowercase();
        if c == '.' {
            if !prev_dot {
                out.push('.');
            }
            prev_dot = true;
        } else if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            prev_dot = false;
            out.push(c);
        } else {
            prev_dot = false;
            out.push('_');
        }
    }
    out
}

/// The KV cache filename (the `filename` sent to llama-server's
/// `action=save`/`action=restore` API): `{lowercase(model_id)}_{key}`,
/// with the model prefix passed through [`sanitize_model_prefix`] so a
/// path-style backend model id can never produce a filename llama-server
/// rejects. The model prefix keeps the caches of different models apart in the
/// backend's `--slot-save-path` directory; the lowercasing matches the
/// model id the proxy uses in the cache key hash, so a key is always
/// addressed by the same filename it was saved under.
pub fn kv_basename(model_id: &str, key: &str) -> String {
    format!("{}_{key}", sanitize_model_prefix(model_id))
}

/// The meta filename for `key` of `model_id`:
/// `{lowercase(model_id)}_{key}.meta.json` — mirrors [`kv_basename`] so the
/// meta file's name carries the model id and the meta + KV pair can always
/// be addressed from the KV filename alone (the key embeds the model id
/// through the hash, so a key belongs to exactly one model).
/// Pre-model-prefix writes used the legacy bare `{key}.meta.json` name;
/// those are still read (see [`locate_meta`]) and migrated on the next
/// write (see [`write_meta_atomic`]).
pub fn meta_basename(model_id: &str, key: &str) -> String {
    format!("{}.meta.json", kv_basename(model_id, key))
}

/// Split a meta filename stem (the name without `.meta.json`) into
/// `(model_id, key)`. The cache key is a 64-hex sha256 digest and never
/// contains `_`, so the LAST underscore separates the lowercase model
/// prefix from the key; a name without any underscore is a legacy bare
/// key whose model id cannot be recovered from the name (empty string).
fn parse_meta_stem(stem: &str) -> (String, String) {
    match stem.rfind('_') {
        Some(i) => (stem[..i].to_string(), stem[i + 1..].to_string()),
        None => (String::new(), stem.to_string()),
    }
}

/// Locate `key`'s meta file in `meta_dir` for `model_id`: the current
/// model-prefixed name first ([`meta_basename`]), then the legacy bare
/// `{key}.meta.json` name (pre-model-prefix writes), then — as a last
/// resort for names whose model prefix differs in casing or shape from
/// `model_id`'s lowercase form — any meta file whose name ends in
/// `_{key}.meta.json` (the key is 64-hex sha256, so a suffix match can
/// only ever hit this key's own file). `None` when no such file exists.
pub fn locate_meta(meta_dir: &Path, model_id: &str, key: &str) -> Option<std::path::PathBuf> {
    let prefixed = meta_dir.join(meta_basename(model_id, key));
    if prefixed.is_file() {
        return Some(prefixed);
    }
    let bare = meta_dir.join(format!("{key}.meta.json"));
    if bare.is_file() {
        return Some(bare);
    }
    let suffix = format!("_{key}.meta.json");
    if let Ok(rd) = std::fs::read_dir(meta_dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.ends_with(&suffix))
            {
                return Some(path);
            }
        }
    }
    None
}

/// Remove the KV cache files named for `key` from every one of the
/// backend `--slot-save-path` dirs: the model-prefixed name
/// (`{lowercase(model_id)}_{key}` — the current convention, see
/// [`kv_basename`]) and, only when a bare `{key}` file exists in at
/// least one dir, the legacy bare name (pre-model-prefix writes — a bare
/// name from another model must never be removed). Missing files are not
/// an error: the dirs may live on a remote backend host the proxy cannot
/// see. Returns the number of files actually removed.
pub fn remove_kv_files(dirs: &[&Path], key: &str, model_id: &str) -> usize {
    let mut removed = 0usize;
    // The legacy bare `{key}` name (pre-model-prefix writes) may still
    // exist: only remove it if it exists in some dir — a bare name from
    // another model must not be removed.
    let legacy = dirs.iter().any(|d| d.join(key).is_file());
    for d in dirs {
        let prefixed = d.join(kv_basename(model_id, key));
        match std::fs::remove_file(&prefixed) {
            Ok(()) => removed += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!("remove_kv_remove_fail {}: {e}", prefixed.display()),
        }
        if legacy {
            let bare = d.join(key);
            match std::fs::remove_file(&bare) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => tracing::warn!("remove_kv_remove_fail {}: {e}", bare.display()),
            }
        }
    }
    removed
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

/// Find the best restore candidate among an in-memory meta set (the
/// proxy's [`crate::meta_store::MetaStore`] snapshot) with the same
/// `wpb`; requires LCP ratio `>= th`. Returns `(key, ratio, lcp)` — the
/// candidate's key, its LCP ratio (see the doc below), and the length
/// of the shared block prefix in blocks (the caller uses it for the
/// post-request save-skip similarity check, see `block_similarity`).
pub fn find_best_restore_candidate_metas(
    metas: &[Meta],
    req_blocks: &[String],
    wpb: usize,
    th: f64,
    model_id: &str,
) -> Option<(String, f64, usize)> {
    let mut best_key: Option<String> = None;
    let mut best_ratio = 0.0f64;
    let mut best_lcp = 0usize;
    for meta in metas {
        if meta.model_id != model_id {
            continue;
        }
        if meta.wpb != wpb {
            continue;
        }
        let lcp = lcp_blocks(req_blocks, &meta.blocks);
        let denom = 1usize.max(req_blocks.len().min(meta.blocks.len()));
        let ratio = lcp as f64 / denom as f64;
        if ratio >= th && ratio > best_ratio {
            best_ratio = ratio;
            best_key = Some(meta.key.clone());
            best_lcp = lcp;
        }
    }
    best_key.map(|k| (k, best_ratio, best_lcp))
}

/// Find the best restore candidate among the meta files of `model_id`
/// (port of `find_best_restore_candidate`): scans `meta_dir` and applies
/// [`find_best_restore_candidate_metas`] to the result.
pub fn find_best_restore_candidate(
    meta_dir: &Path,
    req_blocks: &[String],
    wpb: usize,
    th: f64,
    model_id: &str,
) -> Option<(String, f64, usize)> {
    find_best_restore_candidate_metas(&scan_all_meta(meta_dir), req_blocks, wpb, th, model_id)
}

/// Block similarity of a request's key to the restore candidate it was
/// matched with: the shared block prefix's share of the request's blocks
/// (`lcp / len(request_blocks)`, `0.0` for a request with no blocks).
///
/// For a conversation extension (the candidate's blocks are a strict
/// prefix of the request's) this is `len(candidate) / len(request)` —
/// near `1.0` when the request only extends the candidate by a few
/// blocks (the new KV would add little beyond the candidate's), far from
/// `1.0` when it adds a lot. `1.0` when the candidate covers the whole
/// request (identical keys included). The LCP *ratio* used for candidate
/// selection (`lcp / min(len_req, len_meta)`) is always `1.0` for any
/// extension, so it cannot serve as this measure.
///
/// Feeds the `SKIP_SAVE_SIMILARITY_TH` save-skip rule (see `app`): when
/// the similarity meets or exceeds the threshold the post-request KV
/// save is skipped.
pub fn block_similarity(lcp: usize, n_req_blocks: usize) -> f64 {
    if n_req_blocks == 0 {
        return 0.0;
    }
    lcp.min(n_req_blocks) as f64 / n_req_blocks as f64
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
/// rewrite (see [`locate_meta`]).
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
/// [`locate_meta`]).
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
/// [`parse_meta_stem`]; only a legacy bare name yields an empty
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
/// the last underscore splits them — see [`parse_meta_stem`]); a legacy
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
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn raw_prefix_joins_and_strips() {
        let msgs = vec![
            json!({"role": "user", "content": "  hello  "}),
            json!({"role": "assistant", "content": "world"}),
            json!({"role": "user", "content": "   "}),
        ];
        assert_eq!(raw_prefix(&msgs), "hello\n\nworld");
    }

    #[test]
    fn raw_prefix_empty_and_missing_content() {
        assert_eq!(raw_prefix(&[]), "");
        let msgs = vec![json!({"role": "user"})];
        assert_eq!(raw_prefix(&msgs), "");
        let msgs = vec![json!({"role": "user", "content": null})];
        assert_eq!(raw_prefix(&msgs), "");
    }

    #[test]
    fn raw_prefix_non_string_content() {
        let msgs = vec![json!({"role": "user", "content": 42})];
        assert_eq!(raw_prefix(&msgs), "42");
    }

    #[test]
    fn words_basic_lowercase_and_split() {
        assert_eq!(
            words_from_text("Hello, World! hello"),
            vec!["hello", "world", "hello"]
        );
    }

    #[test]
    fn words_underscore_and_digits() {
        assert_eq!(words_from_text("a_b c9 d-e"), vec!["a_b", "c9", "d", "e"]);
    }

    #[test]
    fn words_no_word_chars() {
        assert!(words_from_text("   \n\n  ").is_empty());
        assert!(words_from_text("!!! ???").is_empty());
    }

    #[test]
    fn block_hashes_chunking() {
        let blocks = block_hashes_from_text("a b c d e", 2);
        assert_eq!(blocks.len(), 3);
        assert_eq!(blocks[0], prefix_key_sha256("a b"));
        assert_eq!(blocks[1], prefix_key_sha256("c d"));
        assert_eq!(blocks[2], prefix_key_sha256("e"));
    }

    #[test]
    fn block_hashes_empty_text() {
        assert!(block_hashes_from_text("", 100).is_empty());
        assert!(block_hashes_from_text("!!!", 100).is_empty());
    }

    #[test]
    fn lcp_cases() {
        let a = vec!["1".into(), "2".into(), "3".into(), "4".into()];
        let b = vec!["1".into(), "2".into(), "x".into(), "y".into()];
        assert_eq!(lcp_blocks(&a, &b), 2);
        assert_eq!(lcp_blocks(&a, &a), 4);
        assert_eq!(lcp_blocks(&a, &[]), 0);
        assert_eq!(lcp_blocks(&["1".into()], &["1".into(), "2".into()]), 1);
        assert_eq!(lcp_blocks(&[], &[]), 0);
    }

    #[test]
    fn sha256_known_vectors() {
        assert_eq!(
            prefix_key_sha256(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            prefix_key_sha256("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
    #[test]
    fn meta_roundtrip() {
        let td = tempfile::tempdir().unwrap();
        let blocks = vec!["aa".into(), "bb".into()];
        write_meta(td.path(), "key1", "prefix text", &blocks, 100, "model-x").unwrap();
        let metas = scan_all_meta(td.path());
        assert_eq!(metas.len(), 1);
        assert_eq!(metas[0].key, "key1");
        assert_eq!(metas[0].model_id, "model-x");
        assert_eq!(metas[0].prefix_len, "prefix text".chars().count());
        assert_eq!(metas[0].wpb, 100);
        assert_eq!(metas[0].blocks, blocks);
        assert!(metas[0].timestamp > 0.0);
        // the file is written under the model-prefixed name
        assert!(td.path().join("model-x_key1.meta.json").exists());
    }

    #[test]
    fn meta_basename_lowercases_model() {
        assert_eq!(meta_basename("My_Model", "k"), "my_model_k.meta.json");
        assert_eq!(
            meta_basename("Llama-3.2-1B-Instruct-Q4_K_M", "abc123"),
            "llama-3.2-1b-instruct-q4_k_m_abc123.meta.json"
        );
    }

    #[test]
    fn locate_meta_prefixed_legacy_and_suffix_shapes() {
        let td = tempfile::tempdir().unwrap();
        // the current model-prefixed name (write_meta uses it)
        write_meta(td.path(), "k1", "p", &["b".into()], 100, "M1").unwrap();
        assert_eq!(
            locate_meta(td.path(), "M1", "k1").as_deref(),
            Some(td.path().join("m1_k1.meta.json").as_path())
        );
        // a legacy bare name is still found (with any model id — it is bare)
        std::fs::write(td.path().join("k2.meta.json"), "{}").unwrap();
        assert_eq!(
            locate_meta(td.path(), "M1", "k2").as_deref(),
            Some(td.path().join("k2.meta.json").as_path())
        );
        // a name whose prefix differs in casing is found by key suffix
        std::fs::write(td.path().join("M1_k3.meta.json"), "{}").unwrap();
        assert_eq!(
            locate_meta(td.path(), "m1", "k3").as_deref(),
            Some(td.path().join("M1_k3.meta.json").as_path())
        );
        // missing -> None
        assert_eq!(locate_meta(td.path(), "M1", "zz"), None);
    }

    #[test]
    fn write_meta_migrates_legacy_bare_file() {
        let td = tempfile::tempdir().unwrap();
        // a legacy bare file from a pre-model-prefix write
        std::fs::write(td.path().join("k.meta.json"), "{}").unwrap();
        write_meta(td.path(), "k", "p", &["b".into()], 100, "M").unwrap();
        // the prefixed file is written and the legacy one removed — the
        // key exists under exactly one name, and no temp file is left
        let leftovers: Vec<String> = std::fs::read_dir(td.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(leftovers, vec!["m_k.meta.json"]);
    }

    #[test]
    fn scan_skips_corrupt_and_wrong_extension() {
        let td = tempfile::tempdir().unwrap();
        std::fs::write(td.path().join("bad.meta.json"), "{not json").unwrap();
        std::fs::write(td.path().join("notes.txt"), "{}").unwrap();
        assert!(scan_all_meta(td.path()).is_empty());
    }

    #[test]
    fn scan_missing_dir_returns_empty() {
        let metas = scan_all_meta(std::path::Path::new("/nonexistent-dir-xyz"));
        assert!(metas.is_empty());
    }

    #[test]
    fn find_best_restore_candidate_filters_and_thresholds() {
        let td = tempfile::tempdir().unwrap();
        // wrong model -> ignored
        write_meta(
            td.path(),
            "k_other_model",
            "a",
            &["aa".into()],
            100,
            "other-model",
        )
        .unwrap();
        // wrong wpb -> ignored
        write_meta(td.path(), "k_other_wpb", "a", &["aa".into()], 50, "m1").unwrap();
        // full match
        write_meta(
            td.path(),
            "k_full",
            "a",
            &["aa".into(), "bb".into()],
            100,
            "m1",
        )
        .unwrap();
        // partial overlap (ratio 0.5 with req3)
        write_meta(
            td.path(),
            "k_partial",
            "a",
            &["aa".into(), "cc".into()],
            100,
            "m1",
        )
        .unwrap();

        let req = vec!["aa".into(), "bb".into()];
        let (key, ratio, lcp) =
            find_best_restore_candidate(td.path(), &req, 100, 0.6, "m1").unwrap();
        assert_eq!(key, "k_full");
        assert!((ratio - 1.0).abs() < f64::EPSILON);
        assert_eq!(lcp, 2);

        // nothing matches above threshold
        let req_none = vec!["zz".into(), "yy".into()];
        assert!(find_best_restore_candidate(td.path(), &req_none, 100, 0.6, "m1").is_none());

        // partial: ratio = 1/2 = 0.5 < 0.6 -> none
        let req3 = vec!["aa".into(), "yy".into()];
        assert!(find_best_restore_candidate(td.path(), &req3, 100, 0.6, "m1").is_none());

        // with threshold 0.5 the partial candidate qualifies (lcp 1 of 2)
        let (key, ratio, lcp) =
            find_best_restore_candidate(td.path(), &req3, 100, 0.5, "m1").unwrap();
        assert_eq!(key, "k_partial");
        assert!((ratio - 0.5).abs() < f64::EPSILON);
        assert_eq!(lcp, 1);
    }

    #[test]
    fn find_best_prefers_highest_ratio() {
        let td = tempfile::tempdir().unwrap();
        // two candidates that both clear the threshold: the higher LCP
        // ratio must win
        write_meta(
            td.path(),
            "k_a",
            "a",
            &["aa".into(), "zz".into()],
            100,
            "m1",
        )
        .unwrap();
        write_meta(
            td.path(),
            "k_b",
            "a",
            &["aa".into(), "bb".into()],
            100,
            "m1",
        )
        .unwrap();
        let req = vec!["aa".into(), "bb".into()];
        // k_a ratio = 1/2 = 0.5, k_b ratio = 2/2 = 1.0; both qualify at th 0.4
        let (key, ratio, lcp) =
            find_best_restore_candidate(td.path(), &req, 100, 0.4, "m1").unwrap();
        assert_eq!(key, "k_b");
        assert!((ratio - 1.0).abs() < f64::EPSILON);
        assert_eq!(lcp, 2);
    }

    #[test]
    fn block_similarity_prefix_share_of_request_blocks() {
        // no blocks -> 0.0 (a big request always has blocks, but the
        // degenerate input must not divide by zero)
        assert_eq!(block_similarity(0, 0), 0.0);
        assert_eq!(block_similarity(5, 0), 0.0);
        // identical keys: full coverage -> 1.0
        assert_eq!(block_similarity(8, 8), 1.0);
        // extension by one block on top of 8: 8/9
        assert!((block_similarity(8, 9) - 8.0 / 9.0).abs() < f64::EPSILON);
        // extension by four blocks: 8/12
        assert!((block_similarity(8, 12) - 2.0 / 3.0).abs() < f64::EPSILON);
        // divergent candidate: only the shared prefix counts (lcp 2 of 6)
        assert!((block_similarity(2, 6) - 1.0 / 3.0).abs() < f64::EPSILON);
        // no shared prefix at all
        assert_eq!(block_similarity(0, 6), 0.0);
        // an lcp larger than the request's block count is clamped
        assert_eq!(block_similarity(10, 4), 1.0);
    }

    #[test]
    fn touch_meta_updates_timestamp() {
        let td = tempfile::tempdir().unwrap();
        write_meta(td.path(), "k", "p", &["b".into()], 100, "m").unwrap();
        let before = scan_all_meta(td.path())[0].timestamp;
        std::thread::sleep(Duration::from_millis(5));
        touch_meta(td.path(), "m", "k");
        let after = scan_all_meta(td.path())[0].timestamp;
        assert!(after >= before);
        // other fields preserved
        assert_eq!(scan_all_meta(td.path())[0].key, "k");

        // missing file -> warning only, no file created
        touch_meta(td.path(), "m", "nope");
        assert!(!td.path().join("m_nope.meta.json").exists());
    }

    #[test]
    fn touch_meta_migrates_legacy_bare_name() {
        let td = tempfile::tempdir().unwrap();
        // a legacy bare file (pre-model-prefix write) is found by
        // locate_meta, touched, and rewritten under the prefixed name
        std::fs::write(
            td.path().join("k.meta.json"),
            r#"{"key":"k","model_id":"m","prefix_len":1,"wpb":100,"blocks":[],"timestamp":1.0}"#,
        )
        .unwrap();
        touch_meta(td.path(), "m", "k");
        assert!(td.path().join("m_k.meta.json").exists());
        assert!(!td.path().join("k.meta.json").exists());
    }

    #[test]
    fn meta_exists_reports_file_presence() {
        let td = tempfile::tempdir().unwrap();
        assert!(!meta_exists(td.path(), "m", "k"), "nothing written yet");
        write_meta(td.path(), "k", "p", &["b".into()], 100, "m").unwrap();
        assert!(meta_exists(td.path(), "m", "k"));
        std::fs::remove_file(td.path().join("m_k.meta.json")).unwrap();
        assert!(!meta_exists(td.path(), "m", "k"), "file removed");
        // a legacy bare file still counts as present
        std::fs::write(td.path().join("old.meta.json"), "{}").unwrap();
        assert!(meta_exists(td.path(), "m", "old"));
        // a directory named like a meta file is not a meta file
        std::fs::create_dir(td.path().join("d.meta.json")).unwrap();
        assert!(!meta_exists(td.path(), "m", "d"));
    }

    fn set_meta_ts(dir: &Path, key: &str, ts: f64) {
        // the test metas are all written for model "m"
        let path = dir.join(meta_basename("m", key));
        let txt = std::fs::read_to_string(&path).unwrap();
        let mut m: Meta = serde_json::from_str(&txt).unwrap();
        m.timestamp = ts;
        std::fs::write(&path, serde_json::to_string_pretty(&m).unwrap()).unwrap();
    }

    #[test]
    fn prune_meta_removes_oldest_beyond_limit() {
        let td = tempfile::tempdir().unwrap();
        for k in ["ka", "kb", "kc", "kd", "ke"] {
            write_meta(td.path(), k, "p", &[], 100, "m").unwrap();
        }
        // distinct timestamps, deliberately NOT in filename order
        set_meta_ts(td.path(), "ka", 50.0);
        set_meta_ts(td.path(), "kb", 10.0);
        set_meta_ts(td.path(), "kc", 90.0);
        set_meta_ts(td.path(), "kd", 30.0);
        set_meta_ts(td.path(), "ke", 70.0);
        let pruned = prune_meta(td.path(), 3);
        // two oldest removed, oldest first; each carries its meta's model id
        assert_eq!(
            pruned,
            vec![
                ("kb".to_string(), "m".to_string()),
                ("kd".to_string(), "m".to_string())
            ]
        );
        let remaining: Vec<String> = scan_all_meta(td.path())
            .iter()
            .map(|m| m.key.clone())
            .collect();
        assert_eq!(remaining.len(), 3);
        assert!(!remaining.contains(&"kb".to_string()));
        assert!(!remaining.contains(&"kd".to_string()));
        // idempotent: nothing left to prune
        assert!(prune_meta(td.path(), 3).is_empty());
    }

    #[test]
    fn prune_meta_noop_under_limit_and_zero_max() {
        let td = tempfile::tempdir().unwrap();
        write_meta(td.path(), "k1", "p", &[], 100, "m").unwrap();
        write_meta(td.path(), "k2", "p", &[], 100, "m").unwrap();
        assert!(prune_meta(td.path(), 5).is_empty());
        assert!(prune_meta(td.path(), 0).is_empty());
        assert_eq!(scan_all_meta(td.path()).len(), 2);
        // missing dir -> no error, nothing pruned
        assert!(prune_meta(&td.path().join("nope"), 1).is_empty());
    }

    #[test]
    fn prune_meta_corrupt_file_pruned_first() {
        let td = tempfile::tempdir().unwrap();
        write_meta(td.path(), "good", "p", &[], 100, "m").unwrap();
        set_meta_ts(td.path(), "good", 100.0);
        // a LEGACY bare corrupt name: no underscore, so the key is the
        // whole stem and the model id is unknown (empty)
        std::fs::write(td.path().join("bad.meta.json"), "not json").unwrap();
        let pruned = prune_meta(td.path(), 1);
        // unparseable file is treated as oldest
        assert_eq!(pruned, vec![("bad".to_string(), String::new())]);
        assert!(td.path().join("m_good.meta.json").exists());
    }

    #[test]
    fn prune_meta_recovers_model_from_prefixed_corrupt_name() {
        let td = tempfile::tempdir().unwrap();
        write_meta(td.path(), "good", "p", &[], 100, "m").unwrap();
        set_meta_ts(td.path(), "good", 100.0);
        // a current-shape corrupt name: key + model recoverable from the
        // filename (the key is 64-hex, so the last underscore splits them)
        std::fs::write(td.path().join("m_bad.meta.json"), "not json").unwrap();
        let pruned = prune_meta(td.path(), 1);
        assert_eq!(pruned, vec![("bad".to_string(), "m".to_string())]);
        assert!(td.path().join("m_good.meta.json").exists());
    }

    #[test]
    fn prune_meta_never_removes_pinned_and_excludes_them_from_bound() {
        let td = tempfile::tempdir().unwrap();
        // kp is pinned and OLDEST of all; ka..ke are unpinned, oldest->newest.
        for k in ["kp", "ka", "kb", "kc", "kd", "ke"] {
            write_meta(td.path(), k, "p", &[], 100, "m").unwrap();
        }
        set_meta_ts(td.path(), "kp", 1.0); // pinned, oldest
        for (i, k) in ["ka", "kb", "kc", "kd", "ke"].iter().enumerate() {
            set_meta_ts(td.path(), k, 10.0 + i as f64);
        }
        assert!(set_pinned(td.path(), "m", "kp", true).unwrap());

        // Pinned entries are never pruned and do not count toward the
        // bound: the 5 unpinned files are pruned down to max=2 (keep the
        // two newest, kd/ke); the pinned kp survives despite being oldest.
        let pruned = prune_meta(td.path(), 2);
        assert_eq!(
            pruned,
            vec![
                ("ka".to_string(), "m".to_string()),
                ("kb".to_string(), "m".to_string()),
                ("kc".to_string(), "m".to_string()),
            ]
        );
        let mut remaining: Vec<String> = scan_all_meta(td.path())
            .iter()
            .map(|m| m.key.clone())
            .collect();
        remaining.sort();
        assert_eq!(
            remaining,
            vec!["kd".to_string(), "ke".to_string(), "kp".to_string()]
        );

        // Unpinning puts the entry back in the LRU pool: kp (oldest) is now
        // pruned down to max=2, leaving the two newest (kd, ke).
        assert!(!set_pinned(td.path(), "m", "kp", false).unwrap());
        let pruned = prune_meta(td.path(), 2);
        assert_eq!(pruned, vec![("kp".to_string(), "m".to_string())]);
        let mut remaining: Vec<String> = scan_all_meta(td.path())
            .iter()
            .map(|m| m.key.clone())
            .collect();
        remaining.sort();
        assert_eq!(remaining, vec!["kd".to_string(), "ke".to_string()]);
    }

    #[test]
    fn set_pinned_roundtrip_and_missing_key() {
        let td = tempfile::tempdir().unwrap();
        write_meta(td.path(), "k", "prefix text", &["b".into()], 100, "M").unwrap();
        let before = scan_all_meta(td.path()).into_iter().next().unwrap();
        // pin: the flag persists and every other field is untouched
        // (same timestamp, blocks, prefix_len — a pin never rewrites
        // the entry's data)
        assert!(set_pinned(td.path(), "M", "k", true).unwrap());
        let after = scan_all_meta(td.path()).into_iter().next().unwrap();
        assert!(after.pinned);
        assert_eq!(after.timestamp, before.timestamp);
        assert_eq!(after.blocks, before.blocks);
        assert_eq!(after.prefix_len, before.prefix_len);
        // unpin
        assert!(!set_pinned(td.path(), "M", "k", false).unwrap());
        let after = scan_all_meta(td.path()).into_iter().next().unwrap();
        assert!(!after.pinned);
        // no meta file -> NotFound (the endpoint maps it to a 404)
        let err = set_pinned(td.path(), "M", "zz", true).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    fn meta_without_pinned_field_deserializes_unpinned() {
        // pre-pin meta files (written before the field existed) must keep
        // working: serde(default) reads them as unpinned
        let m: Meta = serde_json::from_str(
            r#"{"key":"k","model_id":"m","prefix_len":1,"wpb":100,"blocks":["b"],"timestamp":1.0}"#,
        )
        .unwrap();
        assert!(!m.pinned);
        // and the flag round-trips through serialization
        let txt = serde_json::to_string(&m).unwrap();
        let m2: Meta = serde_json::from_str(&txt).unwrap();
        assert!(!m2.pinned);
    }

    #[test]
    fn clean_corrupt_meta_removes_bad_keeps_good() {
        let td = tempfile::tempdir().unwrap();
        write_meta(td.path(), "good", "p", &["b".into()], 100, "m").unwrap();
        // corrupt files in both name shapes: the legacy bare one and a
        // current model-prefixed one (the returned key drops the prefix)
        std::fs::write(td.path().join("badjson.meta.json"), "not json").unwrap();
        std::fs::write(td.path().join("badschema.meta.json"), r#"{"foo": 1}"#).unwrap();
        std::fs::write(td.path().join("m_badpref.meta.json"), "not json").unwrap();
        // a non-meta file in the dir is never touched
        std::fs::write(td.path().join("notes.txt"), "keep me").unwrap();
        let mut removed = clean_corrupt_meta(td.path());
        removed.sort();
        assert_eq!(
            removed,
            vec![
                "badjson".to_string(),
                "badpref".to_string(),
                "badschema".to_string()
            ]
        );
        assert!(td.path().join("m_good.meta.json").exists());
        assert!(td.path().join("notes.txt").exists());
        // idempotent: nothing corrupt left behind
        assert!(clean_corrupt_meta(td.path()).is_empty());
    }

    #[test]
    fn clean_corrupt_meta_missing_and_empty_dir_noop() {
        let td = tempfile::tempdir().unwrap();
        // empty dir
        assert!(clean_corrupt_meta(td.path()).is_empty());
        // missing dir
        assert!(clean_corrupt_meta(&td.path().join("nope")).is_empty());
    }

    #[test]
    fn clean_corrupt_meta_directory_named_like_meta_is_left_alone() {
        let td = tempfile::tempdir().unwrap();
        std::fs::create_dir(td.path().join("d.meta.json")).unwrap();
        // a directory is unreadable as a meta file and cannot be removed
        // with remove_file: it is warned about, not counted
        assert!(clean_corrupt_meta(td.path()).is_empty());
        assert!(td.path().join("d.meta.json").is_dir());
    }

    #[test]
    fn kv_basename_lowercases_model_and_keeps_key() {
        assert_eq!(
            kv_basename("Llama-3.2-1B-Instruct-Q4_K_M", "abc123"),
            "llama-3.2-1b-instruct-q4_k_m_abc123"
        );
        assert_eq!(kv_basename("m1", "k"), "m1_k");
        assert_eq!(kv_basename("M1", "k"), "m1_k");
    }

    #[test]
    fn kv_basename_sanitizes_path_style_model_ids() {
        // A default llama-server (no --alias) reports the full GGUF path
        // as its model id; the KV filename must stay a single valid
        // filename (llama-server's fs_validate_filename rejects '/' and
        // any '..').
        assert_eq!(
            kv_basename("/data/models/Llama-3.2-1B-Instruct-Q8_0.gguf", "abc123"),
            "_data_models_llama-3.2-1b-instruct-q8_0.gguf_abc123"
        );
        // Unsafe characters collapse to '_', dot runs to a single '.',
        // and sanitizing is idempotent (safe ids are unchanged).
        assert_eq!(sanitize_model_prefix("a:b*c?d\"e<f>g|h"), "a_b_c_d_e_f_g_h");
        assert_eq!(sanitize_model_prefix("x\\y"), "x_y");
        assert_eq!(sanitize_model_prefix("a..b"), "a.b");
        assert_eq!(sanitize_model_prefix("llama-3.2-1b"), "llama-3.2-1b");
        assert_eq!(
            sanitize_model_prefix(&sanitize_model_prefix("/data/models/X.GGUF")),
            sanitize_model_prefix("/data/models/X.GGUF")
        );
        assert!(!kv_basename("/data/models/X.GGUF", "k").contains('/'));
    }
}
