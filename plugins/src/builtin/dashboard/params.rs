//! The dashboard plugin's parameters (the `PLUGINS` JSON object), their
//! validation and serde defaults, and the per-key KV-cache tally entry
//! ([`KvEntry`]).

use serde::Deserialize;

use super::{
    DEFAULT_BUCKET_SECS, DEFAULT_MAX_RECENT, DEFAULT_PATH, DEFAULT_REFRESH_MS, DEFAULT_WINDOW_SECS,
};

/// Per-key state for the "KV Cache" tab: how many times the key was served
/// via a successful KV restore (lifetime), how many of those were warm
/// (the picked slot already ran the KV, so the backend's `action=restore`
/// call was skipped), the total duration of the
/// backend's `action=restore` API calls for the key (lifetime — the
/// requests that skipped the call, because the slot was already running
/// the KV, contribute nothing), the total duration of the backend's
/// `action=save` API calls for the key (lifetime), the backend/slot that
/// served the most recent restore or save, and when the key first appeared
/// in the tally (its first restore or save — the "created" time) and was
/// most recently restored or saved (unix seconds). A key enters the tally
/// on its first successful restore *or* its first completed KV save (a
/// save-only key has a restore count of 0).
#[derive(Debug, Clone)]
pub struct KvEntry {
    /// Lifetime count of successful KV restores for this key.
    pub count: u64,
    /// Lifetime count of this key's successful restores that skipped the
    /// backend's `action=restore` call because the picked slot was already
    /// running the KV (the "warm" restores; `count` minus this is the cold
    /// count).
    pub warm: u64,
    /// Lifetime total duration in ms of the backend's `action=restore`
    /// API calls for this key (skipped restores — no API call — add 0).
    pub restore_ms_total: f64,
    /// Lifetime total duration in ms of the backend's `action=save` API
    /// calls for this key (0 when the key was never saved, or every save
    /// attempt errored).
    pub save_ms_total: f64,
    /// Unix seconds when this key first appeared in the tally (its first
    /// restore or save) — the "created" time shown on the KV Cache tab.
    pub created_ts: u64,
    /// Unix seconds of the most recent restore or save of this key.
    pub last_ts: u64,
    /// The backend index that served the most recent restore or save.
    pub backend: Option<usize>,
    /// The slot that served the most recent restore or save.
    pub slot: Option<usize>,
    /// The key's full 64-hex sha256 form (the tally's map key is the
    /// 16-char log form) — the KV Cache tab's pin control POSTs it to the
    /// proxy's `/_control/meta/pin|unpin` operator endpoints (`None` when
    /// no record carried it: the row then shows no pin button).
    pub key_full: Option<String>,
}

fn default_path() -> String {
    DEFAULT_PATH.to_string()
}
fn default_refresh_ms() -> u64 {
    DEFAULT_REFRESH_MS
}
fn default_window_secs() -> u64 {
    DEFAULT_WINDOW_SECS
}
fn default_bucket_secs() -> u64 {
    DEFAULT_BUCKET_SECS
}
fn default_max_recent() -> usize {
    DEFAULT_MAX_RECENT
}

/// JSON parameters of the `dashboard` plugin.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardParams {
    /// Page URL path (must start with `/`).
    #[serde(default = "default_path")]
    pub path: String,
    /// Page polling interval in milliseconds (100..=3600000).
    #[serde(default = "default_refresh_ms")]
    pub refresh_ms: u64,
    /// Trailing window (seconds) for the time series and rates of a
    /// stats poll without `?since` (10..=86400).
    #[serde(default = "default_window_secs")]
    pub window_secs: u64,
    /// Time-series bucket size in seconds (1..=3600).
    #[serde(default = "default_bucket_secs")]
    pub bucket_secs: u64,
    /// Recent-requests ring size per backend scope (0..=10000;
    /// `0` = no recent list).
    #[serde(default = "default_max_recent")]
    pub max_recent: usize,
}

impl Default for DashboardParams {
    fn default() -> Self {
        Self {
            path: default_path(),
            refresh_ms: default_refresh_ms(),
            window_secs: default_window_secs(),
            bucket_secs: default_bucket_secs(),
            max_recent: default_max_recent(),
        }
    }
}

/// Validate a parsed params set (the factory reports the first problem as
/// [`PluginError::BadParams`]).
pub fn validate(params: &DashboardParams) -> Result<(), String> {
    if !params.path.starts_with('/') {
        return Err(format!(
            "`path` must start with '/' (got {:?})",
            params.path
        ));
    }
    if !(100..=3_600_000).contains(&params.refresh_ms) {
        return Err(format!(
            "`refresh_ms` must be in 100..=3600000 (got {})",
            params.refresh_ms
        ));
    }
    if !(10..=86_400).contains(&params.window_secs) {
        return Err(format!(
            "`window_secs` must be in 10..=86400 (got {})",
            params.window_secs
        ));
    }
    if !(1..=3600).contains(&params.bucket_secs) {
        return Err(format!(
            "`bucket_secs` must be in 1..=3600 (got {})",
            params.bucket_secs
        ));
    }
    if params.max_recent > 10_000 {
        return Err(format!(
            "`max_recent` must be in 0..=10000 (got {})",
            params.max_recent
        ));
    }
    Ok(())
}
