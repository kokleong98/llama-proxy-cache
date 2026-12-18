//! Caller identity management for the proxy.
//!
//! The proxy authenticates callers against a file of **pre-hashed** API
//! keys (`--identity-file` / `LPCACHE_IDENTITY_FILE`): entries map a
//! tenant id to the sha256 (64 hex, lowercase) of the key the caller
//! presents in `Authorization: Bearer <key>`. Raw keys are never stored —
//! neither in the file nor in memory — so a leaked identity file does not
//! leak credentials.
//!
//! # Non-blocking by construction
//!
//! The request path only ever does pure in-memory work: one sha256 over
//! the presented key plus one hashmap probe into an immutable snapshot
//! (`RwLock<Arc<Snapshot>>`, read lock, no `await`, no I/O). All file I/O
//! lives behind the control plane (`/_control/identity/...`) and runs on
//! `spawn_blocking`, so identity management can never stall request
//! processing:
//!
//! - **lookup** ([`IdentityRegistry::lookup`]): sha256 + probe; sub-microsecond.
//! - **reload** ([`IdentityRegistry::reload`]): re-reads the file outside
//!   the lock, parses, then swaps the `Arc` snapshot under a momentary
//!   write lock — revocation takes effect without a restart.
//! - **add / remove**: mutate the snapshot under the write lock; the
//!   caller persists the new file via [`IdentityRegistry::persist`]
//!   (wrapped in `spawn_blocking` by the control handlers).
//! - **corrupt file after a good load**: [`IdentityRegistry::reload`]
//!   fails and keeps the old snapshot (fail-safe, not fail-closed-by-
//!   accident); a bad file *at startup* is a startup error.
//!
//! The feature is off by default (`identity_file: None`): with no registry
//! loaded the identity middleware passes every request through untouched.

use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Hex table for the per-request key hash (no `format!` per byte).
const HEX: &[u8; 16] = b"0123456789abcdef";

/// One identity entry: a tenant id, the sha256 of its API key (64 hex,
/// lowercase) and optional operator tags. Raw keys are never stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdentityEntry {
    /// Tenant id (unique; shown in listings and spool attribution).
    pub id: String,
    /// sha256 of the tenant's API key, 64 hex lowercase.
    #[serde(rename = "key_sha256")]
    pub key_hash: String,
    /// Free-form operator tags (e.g. `team:infra`); informational.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

/// The identity file on disk: `{"identities": [...]}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IdentityFile {
    /// The entries, in file order.
    #[serde(default)]
    pub identities: Vec<IdentityEntry>,
}

/// One entry of an identity *import* file: like [`IdentityEntry`] but the
/// key may arrive raw (`"key"`) instead of pre-hashed — the loader hashes
/// it here so raw keys never reach the identity store. Exactly one of
/// `key` / `key_sha256` must be present (checked by
/// [`read_import_file`]).
#[derive(Debug, Clone, Deserialize)]
pub struct ImportEntry {
    /// Tenant id (unique; shown in listings and spool attribution).
    pub id: String,
    /// Raw API key (hashed on load; never stored).
    #[serde(default)]
    pub key: Option<String>,
    /// Pre-hashed key: 64 lowercase hex chars (validated on load).
    #[serde(default)]
    pub key_sha256: Option<String>,
    /// Free-form operator tags; informational.
    #[serde(default)]
    pub tags: Vec<String>,
}

/// An identity import file: `{"identities": [...]}` with raw or
/// pre-hashed keys (see [`ImportEntry`]).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ImportFile {
    /// The entries, in file order.
    #[serde(default)]
    pub identities: Vec<ImportEntry>,
}

/// What the request path clones out of the snapshot per request (small:
/// an id plus its tags).
#[derive(Debug, Clone)]
pub struct TenantInfo {
    /// The tenant id.
    pub id: String,
    /// The entry's tags.
    pub tags: Vec<String>,
}

/// Errors of the identity registry (startup and control-plane paths).
#[derive(Debug)]
pub enum IdentityError {
    /// The file could not be read or written.
    Io(std::io::Error),
    /// The file is not valid JSON / not the expected shape.
    Parse(String),
    /// An entry is invalid (bad id or key hash, duplicate id or hash).
    Invalid(String),
}

impl std::fmt::Display for IdentityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IdentityError::Io(e) => write!(f, "identity file io: {e}"),
            IdentityError::Parse(e) => write!(f, "identity file parse: {e}"),
            IdentityError::Invalid(e) => write!(f, "identity entry invalid: {e}"),
        }
    }
}

impl std::error::Error for IdentityError {}

impl From<std::io::Error> for IdentityError {
    fn from(e: std::io::Error) -> Self {
        IdentityError::Io(e)
    }
}

/// The sha256 of a presented key, as 64 hex lowercase chars (the same
/// encoding the identity file stores).
pub fn key_hash_hex(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 15) as usize] as char);
    }
    out
}

/// The immutable per-request lookup table: key hash -> tenant, plus the
/// id -> entry index for listings and mutations.
#[derive(Debug, Clone, Default)]
struct Snapshot {
    by_hash: HashMap<String, TenantInfo>,
    by_id: HashMap<String, IdentityEntry>,
}

/// Validate entries (non-empty unique id, 64-lowercase-hex unique key
/// hash) and build the lookup table.
fn parse_snapshot(entries: &[IdentityEntry]) -> Result<Snapshot, IdentityError> {
    let mut by_hash = HashMap::with_capacity(entries.len());
    let mut by_id = HashMap::with_capacity(entries.len());
    for e in entries {
        if e.id.is_empty() {
            return Err(IdentityError::Invalid("empty tenant id".into()));
        }
        if !valid_key_hash(&e.key_hash) {
            return Err(IdentityError::Invalid(format!(
                "tenant {} key_sha256 must be 64 lowercase hex chars",
                e.id
            )));
        }
        if by_id.contains_key(&e.id) {
            return Err(IdentityError::Invalid(format!("duplicate tenant id {}", e.id)));
        }
        if by_hash.contains_key(&e.key_hash) {
            return Err(IdentityError::Invalid(format!(
                "duplicate key_sha256 for tenant {}",
                e.id
            )));
        }
        by_hash.insert(
            e.key_hash.clone(),
            TenantInfo { id: e.id.clone(), tags: e.tags.clone() },
        );
        by_id.insert(e.id.clone(), e.clone());
    }
    Ok(Snapshot { by_hash, by_id })
}

/// Fold one entry into a candidate snapshot with the registry's rules:
/// non-empty id, 64-lowercase-hex key hash; a repeated id with the same
/// hash is a no-op, a repeated id with a new hash frees the old hash
/// first; a hash owned by another tenant is an error.
fn apply_entry(next: &mut Snapshot, entry: IdentityEntry) -> Result<(), IdentityError> {
    if entry.id.is_empty() {
        return Err(IdentityError::Invalid("empty tenant id".into()));
    }
    if !valid_key_hash(&entry.key_hash) {
        return Err(IdentityError::Invalid(
            "key_sha256 must be 64 lowercase hex chars".into(),
        ));
    }
    if let Some(old) = next.by_id.get(&entry.id) {
        if old.key_hash == entry.key_hash {
            return Ok(()); // idempotent re-add
        }
        // Replacing a key: free the old hash first.
        next.by_hash.remove(&old.key_hash);
    }
    if let Some(owner) = next.by_hash.get(&entry.key_hash) {
        if owner.id != entry.id {
            return Err(IdentityError::Invalid(format!(
                "key_sha256 already used by tenant {}",
                owner.id
            )));
        }
    }
    next.by_hash.insert(
        entry.key_hash.clone(),
        TenantInfo { id: entry.id.clone(), tags: entry.tags.clone() },
    );
    next.by_id.insert(entry.id.clone(), entry);
    Ok(())
}

/// A key hash must be exactly 64 lowercase hex chars.
fn valid_key_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

/// Read + parse the identity file, validating every entry.
fn read_file(path: &Path) -> Result<Vec<IdentityEntry>, IdentityError> {
    let raw = fs::read_to_string(path)?;
    let file: IdentityFile =
        serde_json::from_str(&raw).map_err(|e| IdentityError::Parse(e.to_string()))?;
    parse_snapshot(&file.identities)?;
    Ok(file.identities)
}

/// Read + validate an identity *import* file (`--identity-import-file` /
/// `LPCACHE_IDENTITY_IMPORT_FILE`): `{"identities": [{"id",
/// "key" | "key_sha256", "tags"}]}`. Raw keys are hashed here (so they
/// never touch the identity store); pre-hashed entries must be 64
/// lowercase hex; every entry needs exactly one key form and a non-empty
/// id. A repeated id later in the list replaces the earlier one when the
/// entries are applied (see [`IdentityRegistry::add_all`]).
pub fn read_import_file(path: &Path) -> Result<Vec<IdentityEntry>, IdentityError> {
    let raw = fs::read_to_string(path)?;
    let file: ImportFile =
        serde_json::from_str(&raw).map_err(|e| IdentityError::Parse(e.to_string()))?;
    let mut out = Vec::with_capacity(file.identities.len());
    for (i, e) in file.identities.into_iter().enumerate() {
        let id = e.id.trim().to_string();
        if id.is_empty() {
            return Err(IdentityError::Invalid(format!("entry {i}: empty tenant id")));
        }
        let key_hash = match (e.key, e.key_sha256) {
            (Some(k), None) => key_hash_hex(&k),
            (None, Some(h)) => {
                let h = h.trim().to_string();
                if !valid_key_hash(&h) {
                    return Err(IdentityError::Invalid(format!(
                        "entry {i}: key_sha256 must be 64 lowercase hex chars"
                    )));
                }
                h
            }
            (Some(_), Some(_)) => {
                return Err(IdentityError::Invalid(format!(
                    "entry {i}: give \"key\" or \"key_sha256\", not both"
                )));
            }
            (None, None) => {
                return Err(IdentityError::Invalid(format!(
                    "entry {i}: needs \"key\" or \"key_sha256\""
                )));
            }
        };
        out.push(IdentityEntry { id, key_hash, tags: e.tags });
    }
    Ok(out)
}

/// The caller identity registry: an in-memory snapshot of pre-hashed API
/// keys, swapped atomically by control-plane reloads (see the module docs).
pub struct IdentityRegistry {
    path: PathBuf,
    snapshot: RwLock<Arc<Snapshot>>,
}

impl IdentityRegistry {
    /// Load the identity file at `path` into a fresh registry. A missing,
    /// unreadable or invalid file is an error (startup fails fast; a
    /// post-boot [`IdentityRegistry::reload`] error keeps the old
    /// snapshot instead).
    pub fn load(path: impl Into<PathBuf>) -> Result<Self, IdentityError> {
        let path = path.into();
        let snapshot = parse_snapshot(&read_file(&path)?)?;
        Ok(Self { path, snapshot: RwLock::new(Arc::new(snapshot)) })
    }

    /// The identity file path (for control-plane persistence).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The per-request lookup: sha256 of the presented key, one probe,
    /// one small clone. Pure in-memory work — no I/O, no await.
    pub fn lookup(&self, key: &str) -> Option<TenantInfo> {
        let snap = self.snapshot.read().ok()?;
        snap.by_hash.get(&key_hash_hex(key)).cloned()
    }

    /// All entries, sorted by tenant id (never contains raw keys).
    pub fn list(&self) -> Vec<IdentityEntry> {
        let snap = self.snapshot.read().expect("identity snapshot lock");
        let mut out: Vec<IdentityEntry> = snap.by_id.values().cloned().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Re-read the identity file and swap the snapshot: file I/O happens
    /// outside the lock; a failure keeps the old snapshot (control-plane
    /// callers run this on `spawn_blocking` — it is I/O).
    pub fn reload(&self) -> Result<(), IdentityError> {
        let entries = read_file(&self.path)?;
        let snapshot = parse_snapshot(&entries)?;
        let mut guard = self.snapshot.write().expect("identity snapshot lock");
        *guard = Arc::new(snapshot);
        Ok(())
    }

    /// Add (or replace by id) an entry in the snapshot. Validation mirrors
    /// [`parse_snapshot`]: non-empty unique id, 64-lowercase-hex key hash
    /// not already owned by another tenant. Re-adding an identical entry
    /// is a no-op.
    pub fn add(&self, entry: IdentityEntry) -> Result<(), IdentityError> {
        let mut guard = self.snapshot.write().expect("identity snapshot lock");
        let mut next = Snapshot {
            by_hash: guard.by_hash.clone(),
            by_id: guard.by_id.clone(),
        };
        apply_entry(&mut next, entry)?;
        *guard = Arc::new(next);
        Ok(())
    }

    /// Add or replace several entries under one lock (import files and
    /// bulk control adds): applied in order (a repeated id replaces its
    /// entry), all-or-nothing — when any entry is invalid the snapshot is
    /// left untouched.
    pub fn add_all(&self, entries: Vec<IdentityEntry>) -> Result<(), IdentityError> {
        let mut guard = self.snapshot.write().expect("identity snapshot lock");
        let mut next = Snapshot {
            by_hash: guard.by_hash.clone(),
            by_id: guard.by_id.clone(),
        };
        for entry in entries {
            apply_entry(&mut next, entry)?;
        }
        *guard = Arc::new(next);
        Ok(())
    }

    /// Remove a tenant by id; returns whether it was present.
    pub fn remove(&self, id: &str) -> bool {
        let mut guard = self.snapshot.write().expect("identity snapshot lock");
        let mut next = Snapshot {
            by_hash: guard.by_hash.clone(),
            by_id: guard.by_id.clone(),
        };
        let Some(entry) = next.by_id.remove(id) else {
            return false;
        };
        next.by_hash.remove(&entry.key_hash);
        *guard = Arc::new(next);
        true
    }

    /// Serialize the current snapshot back to the identity file shape
    /// (entries sorted by id). The blocking write lives in
    /// [`IdentityRegistry::persist`].
    pub fn entries_json(&self) -> Result<String, serde_json::Error> {
        let snap = self.snapshot.read().expect("identity snapshot lock");
        let mut entries: Vec<IdentityEntry> = snap.by_id.values().cloned().collect();
        entries.sort_by(|a, b| a.id.cmp(&b.id));
        serde_json::to_string_pretty(&IdentityFile { identities: entries })
    }

    /// Write the current snapshot to the identity file (blocking file I/O:
    /// control-plane callers wrap this in `spawn_blocking`).
    pub fn persist(&self) -> Result<(), IdentityError> {
        let json = self
            .entries_json()
            .map_err(|e| IdentityError::Parse(e.to_string()))?;
        fs::write(&self.path, json)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, key: &str) -> IdentityEntry {
        IdentityEntry { id: id.into(), key_hash: key_hash_hex(key), tags: vec![] }
    }

    fn write_file(path: &Path, entries: &[IdentityEntry]) {
        fs::write(
            path,
            serde_json::to_string(&IdentityFile { identities: entries.to_vec() }).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn import_file_hashes_raw_keys_and_validates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("import.json");
        fs::write(
            &path,
            serde_json::json!({ "identities": [
                { "id": "team-c", "key": "sk-c" },
                { "id": "team-d", "key_sha256": key_hash_hex("sk-d"), "tags": ["t"] }
            ] })
            .to_string(),
        )
        .unwrap();
        let entries = read_import_file(&path).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key_hash, key_hash_hex("sk-c"));
        assert_eq!(entries[1].key_hash, key_hash_hex("sk-d"));
        assert_eq!(entries[1].tags, vec!["t".to_string()]);

        // missing / duplicated key forms, empty ids and bad hashes reject
        let bad = dir.path().join("bad.json");
        fs::write(&bad, serde_json::json!({ "identities": [{ "id": "x" }] }).to_string()).unwrap();
        assert!(read_import_file(&bad).is_err());
        fs::write(
            &bad,
            serde_json::json!({ "identities": [{ "id": "x", "key": "k", "key_sha256": key_hash_hex("k") }] }).to_string(),
        )
        .unwrap();
        assert!(read_import_file(&bad).is_err());
        fs::write(
            &bad,
            serde_json::json!({ "identities": [{ "id": "  ", "key": "k" }] }).to_string(),
        )
        .unwrap();
        assert!(read_import_file(&bad).is_err());
        fs::write(
            &bad,
            serde_json::json!({ "identities": [{ "id": "x", "key_sha256": "NOPE" }] }).to_string(),
        )
        .unwrap();
        assert!(read_import_file(&bad).is_err());
    }

    #[test]
    fn add_all_is_all_or_nothing_and_replaces_by_id() {
        let dir = tempfile::tempdir().unwrap();
        let id_path = dir.path().join("id.json");
        write_file(&id_path, &[]);
        let reg = IdentityRegistry::load(&id_path).unwrap();
        reg.add_all(vec![entry("team-a", "sk-a")]).unwrap();
        // a bad entry (hash already owned by another tenant) leaves the
        // snapshot untouched — all-or-nothing
        let err = reg.add_all(vec![entry("team-b", "sk-b"), entry("team-a2", "sk-a")]);
        assert!(err.is_err());
        assert_eq!(reg.list().len(), 1);
        // a repeated id replaces its key (the old hash is freed)
        reg.add_all(vec![entry("team-a", "sk-a2")]).unwrap();
        assert_eq!(reg.list().len(), 1);
        assert!(reg.lookup("sk-a").is_none());
        assert!(reg.lookup("sk-a2").is_some());
    }

    #[test]
    fn load_lookup_and_hash_encoding() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identities.json");
        write_file(&path, &[entry("team-a", "sk-aaa")]);
        let reg = IdentityRegistry::load(&path).unwrap();
        let tenant = reg.lookup("sk-aaa").expect("hit");
        assert_eq!(tenant.id, "team-a");
        // The hash is the stable 64-hex sha256 of the key.
        assert_eq!(key_hash_hex("sk-aaa").len(), 64);
        assert_eq!(key_hash_hex("sk-aaa"), key_hash_hex("sk-aaa"));
        assert_ne!(key_hash_hex("sk-aaa"), key_hash_hex("sk-aab"));
        // Known vector: sha256("") = e3b0c442...
        assert_eq!(
            key_hash_hex(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        // Misses.
        assert!(reg.lookup("sk-other").is_none());
        assert!(reg.lookup("").is_none());
    }

    #[test]
    fn reload_swaps_snapshot_without_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identities.json");
        write_file(&path, &[entry("team-a", "sk-aaa"), entry("team-b", "sk-bbb")]);
        let reg = IdentityRegistry::load(&path).unwrap();
        assert!(reg.lookup("sk-aaa").is_some());
        // Revoke team-a on disk, reload: old key dead, new key live.
        write_file(&path, &[entry("team-b", "sk-bbb"), entry("team-c", "sk-ccc")]);
        reg.reload().unwrap();
        assert!(reg.lookup("sk-aaa").is_none(), "revoked key must not authenticate");
        assert_eq!(reg.lookup("sk-ccc").unwrap().id, "team-c");
    }

    #[test]
    fn reload_failure_keeps_old_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identities.json");
        write_file(&path, &[entry("team-a", "sk-aaa")]);
        let reg = IdentityRegistry::load(&path).unwrap();
        fs::write(&path, "{ not json").unwrap();
        assert!(reg.reload().is_err());
        assert!(reg.lookup("sk-aaa").is_some(), "old snapshot survives a corrupt file");
    }

    #[test]
    fn load_rejects_invalid_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identities.json");
        // Missing file.
        assert!(matches!(IdentityRegistry::load(&path), Err(IdentityError::Io(_))));
        // Bad JSON.
        fs::write(&path, "[1,2,3]").unwrap();
        assert!(matches!(IdentityRegistry::load(&path), Err(IdentityError::Parse(_))));
        // Uppercase hash.
        write_file(
            &path,
            &[IdentityEntry { id: "a".into(), key_hash: "AB".repeat(32), tags: vec![] }],
        );
        assert!(matches!(IdentityRegistry::load(&path), Err(IdentityError::Invalid(_))));
        // Duplicate id and duplicate hash.
        write_file(&path, &[entry("a", "sk-1"), entry("a", "sk-2")]);
        assert!(matches!(IdentityRegistry::load(&path), Err(IdentityError::Invalid(_))));
        write_file(&path, &[entry("a", "sk-1"), entry("b", "sk-1")]);
        assert!(matches!(IdentityRegistry::load(&path), Err(IdentityError::Invalid(_))));
    }

    #[test]
    fn add_remove_and_persist_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identities.json");
        write_file(&path, &[entry("team-a", "sk-aaa")]);
        let reg = IdentityRegistry::load(&path).unwrap();
        reg.add(entry("team-b", "sk-bbb")).unwrap();
        assert!(reg.lookup("sk-bbb").is_some());
        // Idempotent re-add; a new key for the same id replaces the old.
        reg.add(entry("team-b", "sk-bbb")).unwrap();
        reg.add(entry("team-b", "sk-bbb2")).unwrap();
        assert!(reg.lookup("sk-bbb").is_none(), "replaced key is dead");
        assert!(reg.lookup("sk-bbb2").is_some());
        // A hash already owned by another tenant is rejected.
        assert!(matches!(reg.add(entry("team-c", "sk-aaa")), Err(IdentityError::Invalid(_))));
        // Persist + reload from disk: the mutations survived.
        reg.persist().unwrap();
        let reg2 = IdentityRegistry::load(&path).unwrap();
        assert_eq!(reg2.list().len(), 2);
        assert!(reg2.lookup("sk-bbb2").is_some());
        // Remove frees both the id and the hash.
        assert!(reg.remove("team-b"));
        assert!(!reg.remove("team-b"), "second remove is a no-op");
        assert!(reg.lookup("sk-bbb2").is_none());
        assert!(reg.lookup("sk-aaa").is_some());
        // The listing never contains raw keys: hashes only.
        for e in reg.list() {
            assert_eq!(e.key_hash.len(), 64);
            assert_ne!(e.key_hash, key_hash_hex(&e.id));
        }
    }
}