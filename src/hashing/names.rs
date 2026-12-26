//! Cache filename forms: the filesystem-safe model-prefix sanitization,
//! the KV and meta basenames (`{lowercase(model_id)}_{key}`), the meta
//! stem parsing, the meta-file location (current + legacy bare names)
//! and the KV-file removal across the slot-save dirs.

use std::path::Path;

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
/// write (see `write_meta_atomic`).
pub fn meta_basename(model_id: &str, key: &str) -> String {
    format!("{}.meta.json", kv_basename(model_id, key))
}

/// Split a meta filename stem (the name without `.meta.json`) into
/// `(model_id, key)`. The cache key is a 64-hex sha256 digest and never
/// contains `_`, so the LAST underscore separates the lowercase model
/// prefix from the key; a name without any underscore is a legacy bare
/// key whose model id cannot be recovered from the name (empty string).
pub(super) fn parse_meta_stem(stem: &str) -> (String, String) {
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
