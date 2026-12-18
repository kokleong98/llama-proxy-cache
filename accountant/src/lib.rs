//! `lpcache-accountant` — out-of-process usage accountant for lpcache.
//!
//! The proxy's built-in `accounting` plugin appends one compact JSONL
//! record per finished request to a daily spool file
//! (`{dir}/accounting-YYYY-MM-DD.jsonl`) through a bounded non-blocking
//! hand-off — see the `lpcache-plugins` crate. This crate consumes that
//! spool **out of process**, so aggregation never touches the request
//! path:
//!
//! - [`consume`] reads every spool file forward from its recorded
//!   position (a state file, by default `{dir}/.accountant-state.json`;
//!   a rotated or truncated file is re-read from 0), aggregates the
//!   records per model and per day, and advances the state.
//! - [`report`] re-aggregates the whole spool from scratch (optionally
//!   restricted to days `>= --since`), for the `report` mode.
//! - [`to_json`] / [`to_csv`] / [`to_markdown`] render the aggregates;
//!   [`save_snapshot`] / [`load_snapshot`] persist them for polling
//!   dashboards.
//!
//! The `lpcache-accountant` binary exposes three modes over these:
//! `ingest` (one-shot consume + snapshot, cron-friendly), `tail`
//! (daemon loop) and `report` (json/csv/markdown).
//!
//! ## SQLite / Turso sink (`--db`)
//!
//! `ingest` / `tail` accept `--db TARGET` to also upsert the cumulative
//! aggregates into a SQLite / Turso database: a local file path, or a
//! `libsql://` / `https://` Turso URL with `--db-token` (or the
//! `LIBSQL_AUTH_TOKEN` env var). The spool stays the source of truth; the
//! database is a queryable write-through copy of the same numbers the JSON
//! snapshot holds (`model_stats` / `day_stats` / `accountant_meta` tables —
//! whole-row upserts — plus a `request_records` table with one row per
//! finished request, keyed by spool position so re-ingests never duplicate).
//! Schema versioned in `accountant_meta`. See [`db`].
//!
//! Dependencies: serde/serde_json for the engine, libsql (with a minimal
//! tokio current-thread runtime) for the optional `--db` sink — still a
//! small, sidecar process that never touches the request path.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub mod db;

/// One spool record (the proxy's `AccountingRecord`): every field is
/// optional — a missing field means "unknown" (older proxies / partial
/// records). Unknown fields are ignored (forward compatibility).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SpoolRecord {
    #[serde(default)]
    pub v: Option<u32>,
    #[serde(default)]
    pub ts: Option<String>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub uri: Option<String>,
    #[serde(default)]
    pub client_ip: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub status: Option<u16>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub stream: Option<bool>,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub key_full: Option<String>,
    #[serde(default)]
    pub n_words: Option<usize>,
    #[serde(default)]
    pub is_big: Option<bool>,
    #[serde(default)]
    pub backend: Option<usize>,
    #[serde(default)]
    pub slot: Option<usize>,
    #[serde(default)]
    pub restored: Option<bool>,
    #[serde(default)]
    pub restore_call: Option<String>,
    #[serde(default)]
    pub restore_ms: Option<f64>,
    #[serde(default)]
    pub save_ms: Option<f64>,
    #[serde(default)]
    pub restore_candidate: Option<String>,
    #[serde(default)]
    pub lcp_ratio: Option<f64>,
    #[serde(default)]
    pub save_sim: Option<f64>,
    #[serde(default)]
    pub cache_hit: Option<bool>,
    #[serde(default)]
    pub coalesced: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub prefill_slot: Option<usize>,
    #[serde(default)]
    pub pd_mode: Option<String>,
    #[serde(default)]
    pub kv_transfer_ms: Option<f64>,
    #[serde(default)]
    pub request_bytes: Option<u64>,
    #[serde(default)]
    pub response_bytes: Option<u64>,
    #[serde(default)]
    pub duration_ms: Option<f64>,
    #[serde(default)]
    pub ttft_ms: Option<f64>,
    #[serde(default)]
    pub gen_tps: Option<f64>,
    #[serde(default)]
    pub prompt_tokens: Option<u64>,
    #[serde(default)]
    pub completion_tokens: Option<u64>,
    #[serde(default)]
    pub cached_tokens: Option<u64>,
    #[serde(default)]
    pub cpu_ms: Option<f64>,
    #[serde(default)]
    pub disk_read_bytes: Option<u64>,
    #[serde(default)]
    pub disk_write_bytes: Option<u64>,
    #[serde(default)]
    pub ram_bytes: Option<u64>,
    #[serde(default)]
    pub peak_ram_bytes: Option<u64>,
}

/// One finished request as carried to the DB sink: the immutable spool
/// position that identifies the record (file + inode + line-start byte
/// offset) plus every record field. The spool is append-only, so a position
/// pins exactly one record; re-ingesting it is a no-op downstream.
#[derive(Debug, Clone)]
pub struct RequestRow {
    /// Spool file name (`accounting-YYYY-MM-DD.jsonl`).
    pub spool_file: String,
    /// The file's inode at consume time (rotation/replacement changes it).
    pub spool_inode: u64,
    /// Byte offset of the record's line start within the file.
    pub spool_offset: u64,
    /// The spool day of the file (`YYYY-MM-DD` or `unknown`).
    pub day: String,
    /// The parsed record.
    pub rec: SpoolRecord,
}

/// Log2 quarter-octave histogram for latency percentiles: bucket `b`
/// covers `[2^(b/4), 2^((b+1)/4))` ms, so [`PCT_BUCKETS`] buckets span
/// ~0.06 ms to ~24.8 days — enough resolution for both TTFT and
/// full-request durations. Quantiles are nearest-rank over the bucket
/// geometric midpoints: cheap, mergeable and bounded-memory.
pub const PCT_BUCKETS: usize = 128;

/// A mergeable log2 histogram — milliseconds for the latency tables,
/// tokens per second for `gen_tps` (the buckets are unit-agnostic;
/// `sum`/`max`/quantiles carry the recorded unit).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PctHist {
    /// Value count per bucket (`PCT_BUCKETS` entries; a short/absent
    /// vector counts as all-zero — older snapshots stay loadable).
    #[serde(default)]
    pub buckets: Vec<u64>,
    /// Number of values recorded.
    #[serde(default)]
    pub count: u64,
    /// Sum of the values (ms).
    #[serde(default)]
    pub sum: f64,
    /// Maximum value (ms).
    #[serde(default)]
    pub max: f64,
}

impl PctHist {
    /// Record one value (non-finite values are ignored; negatives clamp
    /// to 0).
    pub fn add(&mut self, ms: f64) {
        if !ms.is_finite() {
            return;
        }
        if self.buckets.len() != PCT_BUCKETS {
            self.buckets.resize(PCT_BUCKETS, 0);
        }
        let ms = ms.max(0.0);
        let b = if ms > 0.0 {
            let l = (ms.log2() * 4.0).floor();
            (l as i64).clamp(0, (PCT_BUCKETS - 1) as i64) as usize
        } else {
            0
        };
        self.buckets[b] += 1;
        self.count += 1;
        self.sum += ms;
        if ms > self.max {
            self.max = ms;
        }
    }

    /// Fold another histogram into this one.
    pub fn merge(&mut self, other: &PctHist) {
        if self.buckets.len() != PCT_BUCKETS {
            self.buckets.resize(PCT_BUCKETS, 0);
        }
        for (b, &n) in other.buckets.iter().enumerate().take(PCT_BUCKETS) {
            self.buckets[b] += n;
        }
        self.count += other.count;
        self.sum += other.sum;
        if other.max > self.max {
            self.max = other.max;
        }
    }

    /// Nearest-rank quantile over the bucket geometric midpoints (bucket
    /// 0 spans `[0, 1)` ms -> midpoint 0.5). `q` in `[0, 1]`; empty ->
    /// 0.0.
    pub fn quantile(&self, q: f64) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let target = (((q.clamp(0.0, 1.0)) * self.count as f64).ceil() as u64).clamp(1, self.count);
        let mut cum = 0u64;
        for (b, &n) in self.buckets.iter().enumerate() {
            cum += n;
            if cum >= target {
                return if b == 0 {
                    0.5
                } else {
                    2f64.powf((b as f64 + 0.5) / 4.0)
                };
            }
        }
        self.max
    }

    /// Arithmetic mean (ms); 0.0 when empty.
    pub fn mean(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum / self.count as f64
        }
    }
}

/// Per-model aggregates (the `by_model` table of a report).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ModelStats {
    /// Finished requests attributed to the model.
    #[serde(default)]
    pub requests: u64,
    /// Requests with status >= 400.
    #[serde(default)]
    pub errors: u64,
    /// Requests the client asked to stream.
    #[serde(default)]
    pub stream_requests: u64,
    /// Requests a prefilter served from cache.
    #[serde(default)]
    pub cache_hits: u64,
    /// Sum of the backend-reported prompt tokens.
    #[serde(default)]
    pub prompt_tokens: u64,
    /// Sum of the backend-reported completion tokens.
    #[serde(default)]
    pub completion_tokens: u64,
    /// Sum of the backend-reported cached prompt tokens.
    #[serde(default)]
    pub cached_tokens: u64,
    /// Sum of the request body sizes (bytes).
    #[serde(default)]
    pub request_bytes: u64,
    /// Sum of the response body sizes (bytes).
    #[serde(default)]
    pub response_bytes: u64,
    /// KV cache restores by outcome (`restore_call`): the backend's
    /// `action=restore` call loaded the KV (`ok`), the slot was already
    /// running the requested KV (`skipped`), the backend refused
    /// (`rejected`) or a transient error hit (`failed`).
    #[serde(default)]
    pub restore_ok: u64,
    /// Restores labelled `skipped` (no backend call — warm slot).
    #[serde(default)]
    pub restore_skipped: u64,
    /// Restores the backend refused.
    #[serde(default)]
    pub restore_rejected: u64,
    /// Restores that hit a transient backend error.
    #[serde(default)]
    pub restore_failed: u64,
    /// PD-served requests by mode (`pd_mode`): prefill and decode on
    /// separate slots (`pd`).
    #[serde(default)]
    pub pd_mode_pd: u64,
    /// PD-served requests by mode: served in place by a `role=both`/kv
    /// slot (`sticky`).
    #[serde(default)]
    pub pd_mode_sticky: u64,
    /// PD-served requests by mode: PD was requested but fell back to the
    /// fused path (`fallback`).
    #[serde(default)]
    pub pd_mode_fallback: u64,
    /// Request duration histogram (ms).
    #[serde(default)]
    pub duration: PctHist,
    /// Proxy-side time-to-first-token histogram (ms, streaming only).
    #[serde(default)]
    pub ttft: PctHist,
    /// Backend generation rate histogram (tokens per second).
    #[serde(default)]
    pub gen_tps: PctHist,
    /// Sum of the per-request proxy process CPU time (ms).
    #[serde(default)]
    pub cpu_ms: f64,
    /// Sum of the per-request proxy process disk reads (bytes).
    #[serde(default)]
    pub disk_read_bytes: u64,
    /// Sum of the per-request proxy process disk writes (bytes).
    #[serde(default)]
    pub disk_write_bytes: u64,
    /// High-water mark of the per-request resident-memory samples (bytes;
    /// the samples are gauges, so the max — not a sum — is meaningful).
    #[serde(default)]
    pub ram_bytes_max: u64,
    /// High-water mark of the per-request peak-resident-memory samples.
    #[serde(default)]
    pub peak_ram_bytes_max: u64,
}

impl ModelStats {
    fn add(&mut self, rec: &SpoolRecord) {
        self.requests += 1;
        if rec.status.is_some_and(|s| s >= 400) {
            self.errors += 1;
        }
        if rec.stream == Some(true) {
            self.stream_requests += 1;
        }
        if rec.cache_hit == Some(true) {
            self.cache_hits += 1;
        }
        self.prompt_tokens += rec.prompt_tokens.unwrap_or(0);
        self.completion_tokens += rec.completion_tokens.unwrap_or(0);
        self.cached_tokens += rec.cached_tokens.unwrap_or(0);
        self.request_bytes += rec.request_bytes.unwrap_or(0);
        self.response_bytes += rec.response_bytes.unwrap_or(0);
        match rec.restore_call.as_deref() {
            Some("ok") => self.restore_ok += 1,
            Some("skipped") => self.restore_skipped += 1,
            Some("rejected") => self.restore_rejected += 1,
            Some("failed") => self.restore_failed += 1,
            _ => {}
        }
        match rec.pd_mode.as_deref() {
            Some("pd") => self.pd_mode_pd += 1,
            Some("sticky") => self.pd_mode_sticky += 1,
            Some("fallback") => self.pd_mode_fallback += 1,
            _ => {}
        }
        if let Some(ms) = rec.duration_ms {
            self.duration.add(ms);
        }
        if let Some(ms) = rec.ttft_ms {
            self.ttft.add(ms);
        }
        if let Some(tps) = rec.gen_tps {
            self.gen_tps.add(tps);
        }
        self.cpu_ms += rec.cpu_ms.unwrap_or(0.0);
        self.disk_read_bytes += rec.disk_read_bytes.unwrap_or(0);
        self.disk_write_bytes += rec.disk_write_bytes.unwrap_or(0);
        if let Some(ram) = rec.ram_bytes {
            self.ram_bytes_max = self.ram_bytes_max.max(ram);
        }
        if let Some(peak) = rec.peak_ram_bytes {
            self.peak_ram_bytes_max = self.peak_ram_bytes_max.max(peak);
        }
    }
}

/// Per-day aggregates (the `by_day` table of a report).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DayStats {
    /// Finished requests on the day.
    #[serde(default)]
    pub requests: u64,
    /// Requests with status >= 400.
    #[serde(default)]
    pub errors: u64,
    /// Sum of the prompt tokens.
    #[serde(default)]
    pub prompt_tokens: u64,
    /// Sum of the completion tokens.
    #[serde(default)]
    pub completion_tokens: u64,
    /// Sum of the cached prompt tokens.
    #[serde(default)]
    pub cached_tokens: u64,
}

impl DayStats {
    fn add(&mut self, rec: &SpoolRecord) {
        self.requests += 1;
        if rec.status.is_some_and(|s| s >= 400) {
            self.errors += 1;
        }
        self.prompt_tokens += rec.prompt_tokens.unwrap_or(0);
        self.completion_tokens += rec.completion_tokens.unwrap_or(0);
        self.cached_tokens += rec.cached_tokens.unwrap_or(0);
    }
}

/// The aggregates of a consume pass / report: records and bad lines seen,
/// plus the per-model and per-day tables (sorted by key).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Aggregates {
    /// Records aggregated (successfully parsed lines).
    #[serde(default)]
    pub records: u64,
    /// Lines that failed to parse (counted, skipped).
    #[serde(default)]
    pub bad_lines: u64,
    /// Per-model table (keyed by model; `unknown` when absent).
    #[serde(default)]
    pub by_model: BTreeMap<String, ModelStats>,
    /// Per-day table (keyed by `YYYY-MM-DD` from the spool file name;
    /// `unknown` for files without a valid day).
    #[serde(default)]
    pub by_day: BTreeMap<String, DayStats>,
}

impl Aggregates {
    /// Fold one record into the aggregates (its spool day is given by
    /// the caller — the day of the file the line came from).
    pub fn add(&mut self, day: &str, rec: &SpoolRecord) {
        self.records += 1;
        let model = rec.model.as_deref().unwrap_or("unknown").to_string();
        self.by_model.entry(model).or_default().add(rec);
        self.by_day.entry(day.to_string()).or_default().add(rec);
    }
}

/// The consume position of one spool file: the inode catches
/// rotation/replacement (a new file at the same name is re-read from 0),
/// the offset the byte the next pass resumes at.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct FilePos {
    /// The file's inode (`0` on platforms without one — the offset check
    /// alone then guards against truncation).
    pub inode: u64,
    /// Bytes consumed.
    pub offset: u64,
}

/// The accountant's state file (`{dir}/.accountant-state.json` by
/// default): where each spool file was consumed up to.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct State {
    /// Per-file consume positions, keyed by file name.
    #[serde(default)]
    pub files: BTreeMap<String, FilePos>,
}

/// What one [`consume`] pass did.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ConsumeStats {
    /// Spool files seen.
    pub files: usize,
    /// New bytes consumed (across all files).
    pub new_bytes: u64,
    /// Records aggregated.
    pub records: u64,
    /// Lines that failed to parse.
    pub bad_lines: u64,
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The file's inode (`0` where the platform does not expose one).
fn inode_of(meta: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

/// The sorted spool file names in `dir` (`accounting-*.jsonl`).
fn spool_files(dir: &Path) -> Result<Vec<String>, String> {
    let mut names: Vec<String> = Vec::new();
    for entry in
        std::fs::read_dir(dir).map_err(|e| format!("read spool dir {}: {e}", dir.display()))?
    {
        let entry = entry.map_err(|e| format!("read spool dir entry: {e}"))?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("accounting-") && name.ends_with(".jsonl") {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

/// The spool day of a file name (`accounting-YYYY-MM-DD.jsonl` ->
/// `YYYY-MM-DD`; anything else -> `unknown`).
pub fn day_from_name(name: &str) -> String {
    name.strip_prefix("accounting-")
        .and_then(|rest| rest.strip_suffix(".jsonl"))
        .filter(|day| valid_day(day))
        .unwrap_or("unknown")
        .to_string()
}

/// `true` when `s` is a `YYYY-MM-DD` day string (digits, dashes at
/// positions 4 and 7).
pub fn valid_day(s: &str) -> bool {
    s.len() == 10
        && s.as_bytes()[4] == b'-'
        && s.as_bytes()[7] == b'-'
        && s.as_bytes().iter().enumerate().all(|(i, b)| match i {
            4 | 7 => true,
            _ => b.is_ascii_digit(),
        })
}

/// Days since the Unix epoch for a civil date (Howard Hinnant's
/// `days_from_civil`; no date crate needed for the retention cutoffs).
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil `(year, month, day)` for a day count since the Unix epoch
/// (inverse of [`days_from_civil`]).
pub fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The UTC `YYYY-MM-DD` day of a Unix timestamp.
pub fn utc_day(ts: u64) -> String {
    let (y, m, d) = civil_from_days(ts as i64 / 86_400);
    format!("{y:04}-{m:02}-{d:02}")
}

/// `true` when `s` is both shaped like `YYYY-MM-DD` and a real calendar
/// day (month 1-12, day within that month/year, leap years included) —
/// verified by round-tripping through the day count.
pub fn valid_calendar_day(s: &str) -> bool {
    if !valid_day(s) {
        return false;
    }
    let (Ok(y), Ok(m), Ok(d)) = (
        s[0..4].parse::<i64>(),
        s[5..7].parse::<i64>(),
        s[8..10].parse::<i64>(),
    ) else {
        return false;
    };
    civil_from_days(days_from_civil(y, m, d)) == (y, m, d)
}

/// `day` minus `n` days, as `YYYY-MM-DD` (wraps months/years correctly;
/// leap days included).
pub fn day_minus_days(day: &str, n: u64) -> Result<String, String> {
    if !valid_calendar_day(day) {
        return Err(format!("not a real YYYY-MM-DD day: {day:?}"));
    }
    let y: i64 = day[0..4].parse().map_err(|e| format!("parse year of {day:?}: {e}"))?;
    let m: i64 = day[5..7].parse().map_err(|e| format!("parse month of {day:?}: {e}"))?;
    let d: i64 = day[8..10].parse().map_err(|e| format!("parse day of {day:?}: {e}"))?;
    let (y, m, d) = civil_from_days(days_from_civil(y, m, d) - n as i64);
    Ok(format!("{y:04}-{m:02}-{d:02}"))
}

/// Read one file from byte `from`, aggregating every complete line into
/// `out`; returns the new offset (the start of an incomplete trailing
/// line — a record the writer is still appending is left for the next
/// pass, never half-consumed).
fn consume_file(
    dir: &Path,
    name: &str,
    from: u64,
    inode: u64,
    out: &mut Aggregates,
    stats: &mut ConsumeStats,
    mut rows: Option<&mut Vec<RequestRow>>,
) -> Result<u64, String> {
    let file = File::open(dir.join(name)).map_err(|e| format!("open {name}: {e}"))?;
    let mut reader = BufReader::new(file);
    reader
        .seek(SeekFrom::Start(from))
        .map_err(|e| format!("seek {name}: {e}"))?;
    let day = day_from_name(name);
    let mut line = String::new();
    let mut offset = from;
    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .map_err(|e| format!("read {name}: {e}"))?;
        if n == 0 {
            break;
        }
        if !line.ends_with('\n') {
            // Incomplete trailing line: do not advance past it.
            break;
        }
        let line_start = offset;
        offset += n as u64;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<SpoolRecord>(trimmed) {
            Ok(rec) => {
                out.add(&day, &rec);
                stats.records += 1;
                if let Some(rows) = &mut rows {
                    rows.push(RequestRow {
                        spool_file: name.to_string(),
                        spool_inode: inode,
                        spool_offset: line_start,
                        day: day.clone(),
                        rec,
                    });
                }
            }
            Err(_) => {
                out.bad_lines += 1;
                stats.bad_lines += 1;
            }
        }
    }
    Ok(offset)
}

/// Consume every spool file in `dir` forward from its recorded position
/// (in `state`), aggregating the new bytes into `out` and advancing
/// `state`. A file whose inode changed (rotated/replaced) or that is
/// shorter than the recorded offset (truncated) is re-read from 0;
/// state entries of files that disappeared are pruned.
pub fn consume(
    dir: &Path,
    state: &mut State,
    out: &mut Aggregates,
) -> Result<ConsumeStats, String> {
    let mut rows = Vec::new();
    consume_with_rows(dir, state, out, &mut rows).map(|s| s)
}

/// Like [`consume`], but also collects one [`RequestRow`] per parsed record
/// (for the DB sink's per-request table). `rows` stays empty when nothing
/// new was consumed.
pub fn consume_with_rows(
    dir: &Path,
    state: &mut State,
    out: &mut Aggregates,
    rows: &mut Vec<RequestRow>,
) -> Result<ConsumeStats, String> {
    let mut stats = ConsumeStats::default();
    let names = spool_files(dir)?;
    let mut seen: Vec<String> = Vec::new();
    for name in &names {
        seen.push(name.clone());
        let meta = std::fs::metadata(dir.join(name)).map_err(|e| format!("stat {name}: {e}"))?;
        let inode = inode_of(&meta);
        let pos = state.files.get(name).copied();
        let from = match pos {
            Some(p) if p.inode == inode && p.offset <= meta.len() => p.offset,
            _ => 0,
        };
        stats.files += 1;
        let offset = consume_file(dir, name, from, inode, out, &mut stats, Some(rows))?;
        stats.new_bytes += offset - from;
        state.files.insert(name.clone(), FilePos { inode, offset });
    }
    state.files.retain(|name, _| seen.iter().any(|s| s == name));
    Ok(stats)
}

/// Re-aggregate the whole spool from scratch (ignoring any state),
/// optionally restricted to days `>= since` (`YYYY-MM-DD`; whole day
/// files before it are skipped; `unknown`-day files are always
/// included).
pub fn report(dir: &Path, since: Option<&str>) -> Result<Aggregates, String> {
    let mut agg = Aggregates::default();
    let mut stats = ConsumeStats::default();
    for name in spool_files(dir)? {
        let day = day_from_name(&name);
        if day != "unknown"
            && let Some(since) = since
            && day.as_str() < since
        {
            continue;
        }
        consume_file(dir, &name, 0, 0, &mut agg, &mut stats, None)?;
    }
    Ok(agg)
}

/// The snapshot file: the aggregates plus the wall-clock time they were
/// produced (`ingest`/`tail` write it after each pass, so a dashboard can
/// poll the file instead of the spool).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    /// Unix seconds when the snapshot was written.
    pub updated_unix_secs: u64,
    /// The aggregates.
    #[serde(flatten)]
    pub agg: Aggregates,
}

/// Write `value` as pretty JSON to `path` (atomically: `path.tmp` then
/// rename), creating the parent directory when needed.
fn write_json(path: &Path, value: &impl Serialize) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    let tmp = path.with_extension("tmp");
    let json = serde_json::to_string_pretty(value).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, json).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("rename to {}: {e}", path.display()))?;
    Ok(())
}

/// Load the state file (a missing file = fresh state).
pub fn load_state(path: &Path) -> Result<State, String> {
    match std::fs::read_to_string(path) {
        Ok(raw) => serde_json::from_str(&raw).map_err(|e| format!("parse {}: {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(State::default()),
        Err(e) => Err(format!("read {}: {e}", path.display())),
    }
}

/// Write the state file.
pub fn save_state(path: &Path, state: &State) -> Result<(), String> {
    write_json(path, state)
}

/// Load the previous snapshot's aggregates (a missing file = empty;
/// callers may warn and fall back to empty on a parse error).
pub fn load_snapshot(path: &Path) -> Result<Aggregates, String> {
    match std::fs::read_to_string(path) {
        Ok(raw) => {
            let snap: Snapshot =
                serde_json::from_str(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
            Ok(snap.agg)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Aggregates::default()),
        Err(e) => Err(format!("read {}: {e}", path.display())),
    }
}

/// Write the snapshot (aggregates + write time).
pub fn save_snapshot(path: &Path, agg: &Aggregates) -> Result<(), String> {
    write_json(
        path,
        &Snapshot {
            updated_unix_secs: now_unix_secs(),
            agg: agg.clone(),
        },
    )
}

/// One model's stats in the human report form (percentiles computed from
/// the buckets).
fn model_value(s: &ModelStats) -> serde_json::Value {
    serde_json::json!({
        "requests": s.requests,
        "errors": s.errors,
        "stream_requests": s.stream_requests,
        "cache_hits": s.cache_hits,
        "prompt_tokens": s.prompt_tokens,
        "completion_tokens": s.completion_tokens,
        "cached_tokens": s.cached_tokens,
        "request_bytes": s.request_bytes,
        "response_bytes": s.response_bytes,
        "restore_ok": s.restore_ok,
        "restore_skipped": s.restore_skipped,
        "restore_rejected": s.restore_rejected,
        "restore_failed": s.restore_failed,
        "pd_mode_pd": s.pd_mode_pd,
        "pd_mode_sticky": s.pd_mode_sticky,
        "pd_mode_fallback": s.pd_mode_fallback,
        "duration": pct_value(&s.duration),
        "ttft": pct_value(&s.ttft),
        "gen_tps": pct_value(&s.gen_tps),
        "cpu_ms": s.cpu_ms,
        "disk_read_bytes": s.disk_read_bytes,
        "disk_write_bytes": s.disk_write_bytes,
        "ram_bytes_max": s.ram_bytes_max,
        "peak_ram_bytes_max": s.peak_ram_bytes_max,
    })
}

fn pct_value(h: &PctHist) -> serde_json::Value {
    serde_json::json!({
        "count": h.count,
        "sum": h.sum,
        "max": h.max,
        "p50": h.quantile(0.5),
        "p95": h.quantile(0.95),
    })
}

/// Render the aggregates as the human JSON report (percentile summary
/// form, sorted keys).
pub fn to_json(agg: &Aggregates) -> Result<String, String> {
    let mut by_model = serde_json::Map::new();
    for (model, s) in &agg.by_model {
        by_model.insert(model.clone(), model_value(s));
    }
    let mut by_day = serde_json::Map::new();
    for (day, s) in &agg.by_day {
        by_day.insert(
            day.clone(),
            serde_json::json!({
                "requests": s.requests,
                "errors": s.errors,
                "prompt_tokens": s.prompt_tokens,
                "completion_tokens": s.completion_tokens,
                "cached_tokens": s.cached_tokens,
            }),
        );
    }
    let value = serde_json::json!({
        "records": agg.records,
        "bad_lines": agg.bad_lines,
        "by_model": by_model,
        "by_day": by_day,
    });
    serde_json::to_string_pretty(&value).map_err(|e| e.to_string())
}

/// Render the aggregates as CSV (one row per model).
pub fn to_csv(agg: &Aggregates) -> String {
    let mut out = String::from(
        "model,requests,errors,stream_requests,cache_hits,prompt_tokens,completion_tokens,cached_tokens,request_bytes,response_bytes,restore_ok,restore_skipped,restore_rejected,restore_failed,pd_mode_pd,pd_mode_sticky,pd_mode_fallback,duration_count,duration_sum_ms,duration_p50_ms,duration_p95_ms,duration_max_ms,ttft_count,ttft_p50_ms,ttft_p95_ms,gen_tps_p50,gen_tps_p95,cpu_ms_total,disk_read_bytes_total,disk_write_bytes_total,ram_bytes_max,peak_ram_bytes_max\n",
    );
    for (model, s) in &agg.by_model {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{:.1},{:.1},{:.1},{:.1},{},{:.1},{:.1},{:.1},{:.1},{:.1},{},{},{},{}\n",
            model,
            s.requests,
            s.errors,
            s.stream_requests,
            s.cache_hits,
            s.prompt_tokens,
            s.completion_tokens,
            s.cached_tokens,
            s.request_bytes,
            s.response_bytes,
            s.restore_ok,
            s.restore_skipped,
            s.restore_rejected,
            s.restore_failed,
            s.pd_mode_pd,
            s.pd_mode_sticky,
            s.pd_mode_fallback,
            s.duration.count,
            s.duration.sum,
            s.duration.quantile(0.5),
            s.duration.quantile(0.95),
            s.duration.max,
            s.ttft.count,
            s.ttft.quantile(0.5),
            s.ttft.quantile(0.95),
            s.gen_tps.quantile(0.5),
            s.gen_tps.quantile(0.95),
            s.cpu_ms,
            s.disk_read_bytes,
            s.disk_write_bytes,
            s.ram_bytes_max,
            s.peak_ram_bytes_max,
        ));
    }
    out
}

/// Render the aggregates as a Markdown report (totals + per-model +
/// per-day tables).
pub fn to_markdown(agg: &Aggregates) -> String {
    let mut out = String::from("# lpcache accounting report\n\n");
    let tot_requests: u64 = agg.by_model.values().map(|s| s.requests).sum();
    let tot_errors: u64 = agg.by_model.values().map(|s| s.errors).sum();
    let tot_prompt: u64 = agg.by_model.values().map(|s| s.prompt_tokens).sum();
    let tot_completion: u64 = agg.by_model.values().map(|s| s.completion_tokens).sum();
    let tot_cached: u64 = agg.by_model.values().map(|s| s.cached_tokens).sum();
    out.push_str(&format!(
        "- records: {} (bad lines: {})\n- requests: {} (errors {})\n- tokens: prompt {}, completion {}, cached {}\n\n",
        agg.records, agg.bad_lines, tot_requests, tot_errors, tot_prompt, tot_completion, tot_cached
    ));
    out.push_str("## Per model\n\n");
    out.push_str("| model | requests | errors | prompt | completion | cached | p50 duration (ms) | p95 duration (ms) | p50 TTFT (ms) |\n");
    out.push_str("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for (model, s) in &agg.by_model {
        out.push_str(&format!(
            "| {model} | {} | {} | {} | {} | {} | {:.1} | {:.1} | {:.1} |\n",
            s.requests,
            s.errors,
            s.prompt_tokens,
            s.completion_tokens,
            s.cached_tokens,
            s.duration.quantile(0.5),
            s.duration.quantile(0.95),
            s.ttft.quantile(0.5),
        ));
    }
    out.push_str("\n## KV restores, PD modes & proxy resources (per model)\n\n");
    out.push_str(
        "| model | restores ok/skip/rej/fail | pd/sticky/fallback | gen tps p50 | gen tps p95 | cpu ms (total) | disk read (total) | disk write (total) | RAM max | peak RAM max |\n",
    );
    out.push_str("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for (model, s) in &agg.by_model {
        out.push_str(&format!(
            "| {model} | {}/{}/{}/{} | {}/{}/{} | {:.1} | {:.1} | {:.1} | {} | {} | {} | {} |\n",
            s.restore_ok,
            s.restore_skipped,
            s.restore_rejected,
            s.restore_failed,
            s.pd_mode_pd,
            s.pd_mode_sticky,
            s.pd_mode_fallback,
            s.gen_tps.quantile(0.5),
            s.gen_tps.quantile(0.95),
            s.cpu_ms,
            s.disk_read_bytes,
            s.disk_write_bytes,
            s.ram_bytes_max,
            s.peak_ram_bytes_max,
        ));
    }
    out.push_str("\n## Per day\n\n");
    out.push_str("| day | requests | errors | prompt | completion | cached |\n");
    out.push_str("|---|---:|---:|---:|---:|---:|\n");
    for (day, s) in &agg.by_day {
        out.push_str(&format!(
            "| {day} | {} | {} | {} | {} | {} |\n",
            s.requests, s.errors, s.prompt_tokens, s.completion_tokens, s.cached_tokens,
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// One spool line in the proxy's record shape.
    fn jsonl(
        model: &str,
        day: &str,
        status: u16,
        prompt: u64,
        completion: u64,
        cached: u64,
        duration_ms: f64,
    ) -> String {
        serde_json::to_string(&serde_json::json!({
            "v": 1,
            "ts": format!("{day}T12:00:00.000Z"),
            "method": "POST",
            "uri": "/v1/chat/completions",
            "status": status,
            "model": model,
            "stream": false,
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "cached_tokens": cached,
            "duration_ms": duration_ms,
        }))
        .expect("json")
    }

    fn write_spool(dir: &Path, day: &str, lines: &[String]) {
        let path = dir.join(format!("accounting-{day}.jsonl"));
        let mut content = String::new();
        for line in lines {
            content.push_str(line);
            content.push('\n');
        }
        std::fs::write(path, content).expect("write spool");
    }

    #[test]
    fn record_deserializes_proxy_records() {
        // Full record + an unknown (future) field: parsed, unknown ignored.
        let raw = r#"{"v":1,"ts":"2026-01-01T00:00:00.000Z","method":"POST","status":200,"model":"m1","prompt_tokens":10,"future_field":42}"#;
        let r: SpoolRecord = serde_json::from_str(raw).expect("parse");
        assert_eq!(r.v, Some(1));
        assert_eq!(r.model.as_deref(), Some("m1"));
        assert_eq!(r.status, Some(200));
        assert_eq!(r.prompt_tokens, Some(10));
        assert!(r.ttft_ms.is_none());
        // Empty object: everything unknown, no error.
        let r2: SpoolRecord = serde_json::from_str("{}").expect("parse");
        assert!(r2.v.is_none() && r2.model.is_none() && r2.cached_tokens.is_none());
    }

    #[test]
    fn spool_record_parses_kv_pd_and_resource_fields() {
        // A record carrying every new field group: parsed into the
        // mirror struct.
        let raw = r#"{"v":1,"status":200,"model":"m1","restored":true,"restore_call":"ok","restore_ms":12.5,"save_ms":8.0,"restore_candidate":"abcdef0123456789","lcp_ratio":1.0,"save_sim":0.9,"prefill_slot":2,"pd_mode":"sticky","kv_transfer_ms":3.5,"gen_tps":42.0,"cpu_ms":1.25,"disk_read_bytes":4096,"disk_write_bytes":2048,"ram_bytes":100,"peak_ram_bytes":200}"#;
        let r: SpoolRecord = serde_json::from_str(raw).expect("parse");
        assert_eq!(r.restored, Some(true));
        assert_eq!(r.restore_call.as_deref(), Some("ok"));
        assert_eq!(r.restore_ms, Some(12.5));
        assert_eq!(r.save_ms, Some(8.0));
        assert_eq!(r.restore_candidate.as_deref(), Some("abcdef0123456789"));
        assert_eq!(r.lcp_ratio, Some(1.0));
        assert_eq!(r.save_sim, Some(0.9));
        assert_eq!(r.prefill_slot, Some(2));
        assert_eq!(r.pd_mode.as_deref(), Some("sticky"));
        assert_eq!(r.kv_transfer_ms, Some(3.5));
        assert_eq!(r.gen_tps, Some(42.0));
        assert_eq!(r.cpu_ms, Some(1.25));
        assert_eq!(r.disk_read_bytes, Some(4096));
        assert_eq!(r.disk_write_bytes, Some(2048));
        assert_eq!(r.ram_bytes, Some(100));
        assert_eq!(r.peak_ram_bytes, Some(200));
        // An older record (without the new fields) still parses — every
        // one of them stays `None`.
        let old: SpoolRecord =
            serde_json::from_str(r#"{"v":1,"model":"m1","prompt_tokens":3}"#).expect("parse old");
        assert!(old.restored.is_none() && old.pd_mode.is_none() && old.cpu_ms.is_none());
    }

    #[test]
    fn aggregates_restore_pd_and_resource_fields() {
        let td = tempfile::tempdir().expect("tempdir");
        // One base line + per-test extra fields, serialized as a spool
        // line.
        let line = |extra: serde_json::Value| {
            let mut v = serde_json::json!({
                "v": 1, "ts": "2026-01-01T12:00:00.000Z", "status": 200,
                "model": "m1", "duration_ms": 10.0,
            });
            let obj = v.as_object_mut().expect("obj");
            for (k, val) in extra.as_object().expect("extra obj") {
                obj.insert(k.clone(), val.clone());
            }
            serde_json::to_string(&v).expect("json")
        };
        write_spool(
            td.path(),
            "2026-01-01",
            &[
                line(serde_json::json!({
                    "restored": true, "restore_call": "ok", "restore_ms": 12.5,
                    "save_ms": 8.0, "gen_tps": 40.0, "pd_mode": "pd",
                    "cpu_ms": 2.0, "disk_read_bytes": 1024, "disk_write_bytes": 512,
                    "ram_bytes": 100, "peak_ram_bytes": 300,
                })),
                line(serde_json::json!({
                    "restore_call": "skipped", "pd_mode": "fallback",
                    "gen_tps": 20.0, "cpu_ms": 1.0, "disk_read_bytes": 100,
                    "ram_bytes": 400, "peak_ram_bytes": 250,
                })),
                line(serde_json::json!({
                    "restore_call": "rejected", "pd_mode": "sticky", "ram_bytes": 50,
                })),
            ],
        );
        let agg = report(td.path(), None).expect("report");
        let m = &agg.by_model["m1"];
        assert_eq!(m.restore_ok, 1);
        assert_eq!(m.restore_skipped, 1);
        assert_eq!(m.restore_rejected, 1);
        assert_eq!(m.restore_failed, 0);
        assert_eq!(m.pd_mode_pd, 1);
        assert_eq!(m.pd_mode_sticky, 1);
        assert_eq!(m.pd_mode_fallback, 1);
        assert_eq!(m.gen_tps.count, 2);
        assert!((m.gen_tps.mean() - 30.0).abs() < 1e-9);
        assert!((m.cpu_ms - 3.0).abs() < 1e-9);
        assert_eq!(m.disk_read_bytes, 1124);
        assert_eq!(m.disk_write_bytes, 512);
        // The RAM samples are gauges: the high-water mark, not a sum.
        assert_eq!(m.ram_bytes_max, 400);
        assert_eq!(m.peak_ram_bytes_max, 300);
        // The renders carry the new aggregates.
        let json: serde_json::Value =
            serde_json::from_str(&to_json(&agg).expect("json")).expect("parse report");
        assert_eq!(json["by_model"]["m1"]["restore_ok"], 1);
        assert_eq!(json["by_model"]["m1"]["gen_tps"]["count"], 2);
        assert_eq!(json["by_model"]["m1"]["ram_bytes_max"], 400);
        let csv = to_csv(&agg);
        let header = csv.lines().next().expect("csv header");
        assert!(header.contains("restore_ok,restore_skipped,restore_rejected,restore_failed"));
        assert!(header.contains("pd_mode_pd,pd_mode_sticky,pd_mode_fallback"));
        assert!(header.contains("gen_tps_p50,gen_tps_p95,cpu_ms_total"));
        assert!(header.contains("ram_bytes_max,peak_ram_bytes_max"));
        let md = to_markdown(&agg);
        assert!(md.contains("## KV restores, PD modes & proxy resources (per model)"));
        assert!(md.contains("| 1/1/1/0 |"), "restore outcome cell: {md}");
        assert!(md.contains("| 1/1/1 |"), "pd mode cell: {md}");
    }

    #[test]
    fn civil_date_math_covers_leap_and_year_boundaries() {
        assert_eq!(utc_day(0), "1970-01-01");
        assert_eq!(utc_day(1_766_016_000), "2025-12-18");
        // Round-trip through the day count.
        let days = days_from_civil(2026, 12, 18);
        assert_eq!(civil_from_days(days), (2026, 12, 18));
        // Month / year / leap-day boundaries.
        assert_eq!(day_minus_days("2026-01-01", 1).unwrap(), "2025-12-31");
        assert_eq!(day_minus_days("2024-03-01", 1).unwrap(), "2024-02-29");
        assert_eq!(day_minus_days("2026-03-01", 1).unwrap(), "2026-02-28");
        assert_eq!(day_minus_days("2025-01-01", 366).unwrap(), "2024-01-01");
        // Shape-only days are rejected: impossible month/day and
        // non-leap Feb 29.
        assert!(day_minus_days("2026-13-99", 1).is_err());
        assert!(day_minus_days("2026-02-29", 1).is_err());
        assert_eq!(day_minus_days("2024-02-29", 1).unwrap(), "2024-02-28");
        assert!(day_minus_days("2026-1-1", 1).is_err());
    }

    #[test]
    fn day_from_name_parses_spool_files() {
        assert_eq!(day_from_name("accounting-2026-01-01.jsonl"), "2026-01-01");
        assert_eq!(day_from_name("accounting-unknown.jsonl"), "unknown");
        assert_eq!(day_from_name("other.jsonl"), "unknown");
        assert!(valid_day("2026-01-01"));
        assert!(!valid_day("2026-1-1"));
        assert!(!valid_day("2026-01-01x"));
    }

    #[test]
    fn consume_aggregates_and_advances_state() {
        let td = tempfile::tempdir().expect("tempdir");
        write_spool(
            td.path(),
            "2026-01-01",
            &[
                jsonl("m1", "2026-01-01", 200, 10, 5, 8, 100.0),
                jsonl("m2", "2026-01-01", 500, 0, 0, 0, 50.0),
            ],
        );
        write_spool(
            td.path(),
            "2026-01-02",
            &[jsonl("m1", "2026-01-02", 200, 20, 10, 4, 200.0)],
        );
        let mut state = State::default();
        let mut agg = Aggregates::default();
        let stats = consume(td.path(), &mut state, &mut agg).expect("consume");
        assert_eq!(stats.files, 2);
        assert_eq!(stats.records, 3);
        assert_eq!(stats.bad_lines, 0);
        assert_eq!(agg.records, 3);
        assert_eq!(agg.by_model["m1"].requests, 2);
        assert_eq!(agg.by_model["m1"].prompt_tokens, 30);
        assert_eq!(agg.by_model["m1"].completion_tokens, 15);
        assert_eq!(agg.by_model["m1"].cached_tokens, 12);
        assert_eq!(agg.by_model["m2"].errors, 1);
        assert_eq!(agg.by_day["2026-01-01"].requests, 2);
        assert_eq!(agg.by_day["2026-01-02"].requests, 1);
        // State round-trips; a second pass reads nothing new.
        let state_path = td.path().join(".accountant-state.json");
        save_state(&state_path, &state).expect("save state");
        let mut state2 = load_state(&state_path).expect("load state");
        assert_eq!(state2.files.len(), 2);
        let mut agg2 = Aggregates::default();
        let stats2 = consume(td.path(), &mut state2, &mut agg2).expect("consume");
        assert_eq!(stats2.records, 0);
        assert_eq!(stats2.new_bytes, 0);
        // Appending advances only the new bytes.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(td.path().join("accounting-2026-01-02.jsonl"))
            .expect("open");
        f.write_all(format!("{}\n", jsonl("m1", "2026-01-02", 200, 1, 2, 0, 10.0)).as_bytes())
            .expect("append");
        let mut agg3 = Aggregates::default();
        let stats3 = consume(td.path(), &mut state2, &mut agg3).expect("consume");
        assert_eq!(stats3.records, 1);
        assert_eq!(agg3.by_model["m1"].prompt_tokens, 1);
        assert!(stats3.new_bytes > 0);
    }

    #[test]
    fn consume_collects_request_rows_with_spool_identity() {
        let td = tempfile::tempdir().expect("tempdir");
        let lines = [
            jsonl("m1", "2026-01-01", 200, 10, 5, 0, 100.0),
            jsonl("m2", "2026-01-01", 500, 0, 0, 0, 50.0),
        ];
        write_spool(td.path(), "2026-01-01", &lines);
        let mut state = State::default();
        let mut agg = Aggregates::default();
        let mut rows = Vec::new();
        let stats = consume_with_rows(td.path(), &mut state, &mut agg, &mut rows).expect("consume");
        assert_eq!(stats.records, 2);
        assert_eq!(rows.len(), 2);
        // Identity = spool file + inode + line-start offset; offsets ascend
        // (the second line starts after the first line's trailing newline).
        assert_eq!(rows[0].spool_offset, 0);
        assert_eq!(rows[1].spool_offset, lines[0].len() as u64 + 1);
        assert!(rows[0].spool_inode > 0);
        assert_eq!(rows[0].spool_file, "accounting-2026-01-01.jsonl");
        assert_eq!(rows[0].day, "2026-01-01");
        assert_eq!(rows[0].rec.model.as_deref(), Some("m1"));
        assert_eq!(rows[1].rec.status, Some(500));
        // A second pass consumes nothing new -> no rows.
        let mut rows2 = Vec::new();
        consume_with_rows(td.path(), &mut state, &mut agg, &mut rows2).expect("consume 2");
        assert!(rows2.is_empty());
    }

    #[test]
    fn consume_restarts_on_truncated_file() {
        let td = tempfile::tempdir().expect("tempdir");
        write_spool(
            td.path(),
            "2026-01-01",
            &[jsonl("m1", "2026-01-01", 200, 10, 5, 0, 1.0)],
        );
        let mut state = State::default();
        let mut agg = Aggregates::default();
        consume(td.path(), &mut state, &mut agg).expect("consume");
        assert_eq!(agg.records, 1);
        // Truncation (log rotation): the offset exceeds the new length,
        // so the file is re-read from 0.
        std::fs::write(td.path().join("accounting-2026-01-01.jsonl"), "").expect("truncate");
        let mut agg2 = Aggregates::default();
        let stats = consume(td.path(), &mut state, &mut agg2).expect("consume");
        assert_eq!(stats.records, 0);
        // And a fresh file at the same name is consumed from 0 again.
        write_spool(
            td.path(),
            "2026-01-01",
            &[jsonl("m9", "2026-01-01", 200, 7, 0, 0, 2.0)],
        );
        let mut agg3 = Aggregates::default();
        let stats = consume(td.path(), &mut state, &mut agg3).expect("consume");
        assert_eq!(stats.records, 1);
        assert_eq!(agg3.by_model["m9"].requests, 1);
    }

    #[test]
    fn bad_lines_counted_and_incomplete_tail_waits() {
        let td = tempfile::tempdir().expect("tempdir");
        let path = td.path().join("accounting-2026-01-01.jsonl");
        std::fs::write(
            &path,
            format!(
                "{}\nnot-json\n{}\n",
                jsonl("m1", "2026-01-01", 200, 1, 0, 0, 1.0),
                jsonl("m1", "2026-01-01", 200, 2, 0, 0, 1.0),
            ),
        )
        .expect("write");
        let mut state = State::default();
        let mut agg = Aggregates::default();
        let stats = consume(td.path(), &mut state, &mut agg).expect("consume");
        assert_eq!(stats.records, 2);
        assert_eq!(stats.bad_lines, 1);
        // An incomplete trailing line (writer mid-append) is left for the
        // next pass — never half-consumed, never counted as bad.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open")
            .write_all(b"{\"v\":1,\"met")
            .expect("partial");
        let mut agg2 = Aggregates::default();
        let stats = consume(td.path(), &mut state, &mut agg2).expect("consume");
        assert_eq!(stats.records, 0);
        assert_eq!(stats.bad_lines, 0);
        // Completing the line makes it consumable.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open")
            .write_all(b"hod\":\"GET\"}\n")
            .expect("complete");
        let mut agg3 = Aggregates::default();
        let stats = consume(td.path(), &mut state, &mut agg3).expect("consume");
        assert_eq!(stats.records, 1);
        assert_eq!(stats.bad_lines, 0);
        // The completed record has no model field -> the `unknown` bucket.
        assert_eq!(agg3.by_model["unknown"].requests, 1);
        assert!(!agg3.by_model.contains_key("m1"));
    }

    #[test]
    fn pct_hist_quantiles_and_merge() {
        let mut h = PctHist::default();
        for ms in [1.0, 2.0, 4.0, 8.0, 16.0] {
            h.add(ms);
        }
        h.add(f64::NAN); // ignored
        assert_eq!(h.count, 5);
        assert_eq!(h.max, 16.0);
        assert!((h.mean() - 6.2).abs() < 1e-9);
        // Nearest-rank p50 (target = 3rd value = 4.0 ms) lands in the
        // bucket midpoint 2^((8+0.5)/4) ~= 4.36 ms.
        let p50 = h.quantile(0.5);
        assert!(p50 > 3.9 && p50 < 4.5, "p50 = {p50}");
        // p95 (target = 5th value = 16.0 ms) -> bucket midpoint ~= 17.6.
        let p95 = h.quantile(0.95);
        assert!(p95 > 16.0 && p95 < 18.0, "p95 = {p95}");
        let mut h2 = PctHist::default();
        h2.add(64.0);
        h.merge(&h2);
        assert_eq!(h.count, 6);
        assert_eq!(h.max, 64.0);
        // Empty histograms.
        let empty = PctHist::default();
        assert_eq!(empty.quantile(0.5), 0.0);
        assert_eq!(empty.mean(), 0.0);
    }

    #[test]
    fn report_since_filters_days() {
        let td = tempfile::tempdir().expect("tempdir");
        write_spool(
            td.path(),
            "2026-01-01",
            &[jsonl("m1", "2026-01-01", 200, 10, 0, 0, 1.0)],
        );
        write_spool(
            td.path(),
            "2026-01-02",
            &[jsonl("m1", "2026-01-02", 200, 20, 0, 0, 1.0)],
        );
        let all = report(td.path(), None).expect("report");
        assert_eq!(all.records, 2);
        assert_eq!(all.by_day.len(), 2);
        let recent = report(td.path(), Some("2026-01-02")).expect("report");
        assert_eq!(recent.records, 1);
        assert_eq!(recent.by_day.len(), 1);
        assert!(recent.by_day.contains_key("2026-01-02"));
    }

    #[test]
    fn snapshot_roundtrip_and_renders() {
        let td = tempfile::tempdir().expect("tempdir");
        write_spool(
            td.path(),
            "2026-01-01",
            &[
                jsonl("m1", "2026-01-01", 200, 10, 5, 8, 100.0),
                jsonl("m2", "2026-01-01", 200, 20, 15, 0, 200.0),
            ],
        );
        let agg = report(td.path(), None).expect("report");
        // Snapshot round-trip keeps every aggregate (buckets included).
        let snap_path = td.path().join("aggregate.json");
        save_snapshot(&snap_path, &agg).expect("save");
        let loaded = load_snapshot(&snap_path).expect("load");
        assert_eq!(loaded.records, agg.records);
        assert_eq!(loaded.by_model.len(), 2);
        assert_eq!(
            loaded.by_model["m1"].duration.buckets,
            agg.by_model["m1"].duration.buckets
        );
        // Renders.
        let json = to_json(&agg).expect("json");
        let v: serde_json::Value = serde_json::from_str(&json).expect("parse report");
        assert_eq!(v["records"], 2);
        assert!(v["by_model"]["m1"]["duration"]["p50"].as_f64().is_some());
        let csv = to_csv(&agg);
        let csv_lines: Vec<&str> = csv.lines().collect();
        assert_eq!(csv_lines.len(), 3, "header + one row per model");
        assert!(csv_lines[0].starts_with("model,requests,"));
        let md = to_markdown(&agg);
        assert!(md.contains("## Per model"));
        assert!(md.contains("| m1 |"));
        assert!(md.contains("## KV restores, PD modes & proxy resources (per model)"));
        assert!(md.contains("## Per day"));
        assert!(md.contains("| 2026-01-01 |"));
    }
}
