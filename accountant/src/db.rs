//! Optional SQLite / Turso sink for the accountant — the `--db` option on
//! `ingest` / `tail` (see [`DbTarget`]).
//!
//! The spool stays the source of truth; the database is a write-through copy
//! of the *cumulative* aggregates (the same numbers the JSON snapshot holds),
//! laid out as plain SQL tables so dashboards / BI tools can query usage
//! without parsing JSONL. Two target kinds:
//!
//! * a **local file** (any path; SQLite/libSQL creates it on demand —
//!   `:memory:` parses but is pointless for a sink), or
//! * a **Turso remote** database (`libsql://…` / `https://…` URL) with an
//!   auth token (`--db-token`, or the `LIBSQL_AUTH_TOKEN` env var — libsql's
//!   own convention).
//!
//! Schema (versioned in `accountant_meta`, currently [`SCHEMA_VERSION`]):
//!
//! * `model_stats` — one row per model: the full cumulative counters
//!   (requests, errors, cache hits, tokens, bytes, KV-restore outcomes, PD
//!   routing counts, duration/TTFT/gen-tps percentiles, resource samples);
//! * `day_stats` — one row per UTC day (requests, errors, tokens);
//! * `request_records` — the per-request log, split into one physical table
//!   per day (`request_records_<yyyymmdd>`, plus `request_records_unknown`
//!   for unattributed days), each a `WITHOUT ROWID` table keyed by
//!   `(day, spool_file, spool_inode, spool_offset)` and inserted with
//!   `ON CONFLICT DO NOTHING` so re-ingests never duplicate rows; a
//!   maintained union view of the same name gives SQL a single-table
//!   interface;
//! * `accountant_meta` — `schema_version` + `updated_unix_secs`.
//!
//! Upserts replace whole rows (`INSERT … ON CONFLICT DO UPDATE`), matching
//! the snapshot semantics: the tables always mirror the current cumulative
//! aggregates, never deltas. Run one accountant per spool (same rule as the
//! snapshot/state files). `request_records` is the exception: append-only
//! with position-keyed dedup (facts, not snapshots), and pruned by dropping
//! whole day partitions via [`Db::retain_request_records`] (`retain --db …
//! --days N`, or `--retain-days` on `ingest`/`tail`); the spool files — the
//! upstream per-day partitioning — are never touched by retention.

use std::time::Duration;

use libsql::{Connection, params};

use crate::Aggregates;

/// Schema version stored in `accountant_meta`; bump on breaking changes.
/// "3" splits `request_records` into per-day partition tables behind a
/// union view; v1/v2 single tables are migrated in place on open.
pub const SCHEMA_VERSION: &str = "3";

/// Where `--db` points: a local SQLite/libSQL file or a Turso remote database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbTarget {
    /// Local file path (`:memory:` accepted, but pointless for a sink).
    Local(String),
    /// Turso remote URL (`libsql://` / `https://`) + auth token.
    Remote { url: String, token: String },
}

impl DbTarget {
    /// Parse a `--db` spec. Remote URLs require a token: `--db-token` or the
    /// `LIBSQL_AUTH_TOKEN` env var (libsql's own convention).
    pub fn parse(spec: &str, token: Option<&str>) -> Result<Self, String> {
        let is_remote = spec.starts_with("libsql://")
            || spec.starts_with("http://")
            || spec.starts_with("https://");
        if !is_remote {
            return Ok(DbTarget::Local(spec.to_string()));
        }
        let token = token
            .map(str::to_string)
            .or_else(|| std::env::var("LIBSQL_AUTH_TOKEN").ok())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                format!(
                    "--db {spec} is a Turso remote URL: pass --db-token TOKEN \
                     or set LIBSQL_AUTH_TOKEN"
                )
            })?;
        Ok(DbTarget::Remote {
            url: spec.to_string(),
            token,
        })
    }
}
/// DDL run (idempotently) on every open.
const SCHEMA_SQL: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS accountant_meta (
        key   TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS model_stats (
        model              TEXT PRIMARY KEY,
        requests           INTEGER NOT NULL DEFAULT 0,
        errors             INTEGER NOT NULL DEFAULT 0,
        stream_requests    INTEGER NOT NULL DEFAULT 0,
        cache_hits         INTEGER NOT NULL DEFAULT 0,
        prompt_tokens      INTEGER NOT NULL DEFAULT 0,
        completion_tokens  INTEGER NOT NULL DEFAULT 0,
        cached_tokens      INTEGER NOT NULL DEFAULT 0,
        request_bytes      INTEGER NOT NULL DEFAULT 0,
        response_bytes     INTEGER NOT NULL DEFAULT 0,
        restore_ok         INTEGER NOT NULL DEFAULT 0,
        restore_skipped    INTEGER NOT NULL DEFAULT 0,
        restore_rejected   INTEGER NOT NULL DEFAULT 0,
        restore_failed     INTEGER NOT NULL DEFAULT 0,
        pd_mode_pd         INTEGER NOT NULL DEFAULT 0,
        pd_mode_sticky     INTEGER NOT NULL DEFAULT 0,
        pd_mode_fallback   INTEGER NOT NULL DEFAULT 0,
        duration_count     INTEGER NOT NULL DEFAULT 0,
        duration_sum_ms    REAL NOT NULL DEFAULT 0,
        duration_p50_ms    REAL NOT NULL DEFAULT 0,
        duration_p95_ms    REAL NOT NULL DEFAULT 0,
        duration_max_ms    REAL NOT NULL DEFAULT 0,
        ttft_count         INTEGER NOT NULL DEFAULT 0,
        ttft_p50_ms        REAL NOT NULL DEFAULT 0,
        ttft_p95_ms        REAL NOT NULL DEFAULT 0,
        gen_tps_count      INTEGER NOT NULL DEFAULT 0,
        gen_tps_p50        REAL NOT NULL DEFAULT 0,
        gen_tps_p95        REAL NOT NULL DEFAULT 0,
        cpu_ms             REAL NOT NULL DEFAULT 0,
        disk_read_bytes    INTEGER NOT NULL DEFAULT 0,
        disk_write_bytes   INTEGER NOT NULL DEFAULT 0,
        ram_bytes_max      INTEGER NOT NULL DEFAULT 0,
        peak_ram_bytes_max INTEGER NOT NULL DEFAULT 0,
        updated_unix_secs  INTEGER NOT NULL DEFAULT 0
    )",
    "CREATE TABLE IF NOT EXISTS day_stats (
        day               TEXT PRIMARY KEY,
        requests          INTEGER NOT NULL DEFAULT 0,
        errors            INTEGER NOT NULL DEFAULT 0,
        prompt_tokens     INTEGER NOT NULL DEFAULT 0,
        completion_tokens INTEGER NOT NULL DEFAULT 0,
        cached_tokens     INTEGER NOT NULL DEFAULT 0,
        updated_unix_secs INTEGER NOT NULL DEFAULT 0
    )",
];

/// Per-day request partition DDL (`{table}` substituted with a validated
/// partition name: `request_records_<yyyymmdd>` or
/// `request_records_unknown`). Identical across partitions so the union
/// view can treat them interchangeably.
const REQUEST_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS {table} (
        day               TEXT NOT NULL,
        spool_file        TEXT NOT NULL,
        spool_inode       INTEGER NOT NULL,
        spool_offset      INTEGER NOT NULL,
        v                 INTEGER,
        ts                TEXT,
        method            TEXT,
        uri               TEXT,
        client_ip         TEXT,
        status            INTEGER,
        model             TEXT,
        stream            INTEGER,
        \"key\"             TEXT,
        key_full          TEXT,
        n_words           INTEGER,
        is_big            INTEGER,
        backend           INTEGER,
        slot              INTEGER,
        restored          INTEGER,
        restore_call      TEXT,
        restore_ms        REAL,
        save_ms           REAL,
        restore_candidate TEXT,
        lcp_ratio         REAL,
        save_sim          REAL,
        cache_hit         INTEGER,
        coalesced         TEXT,
        reason            TEXT,
        prefill_slot      INTEGER,
        pd_mode           TEXT,
        kv_transfer_ms    REAL,
        request_bytes     INTEGER,
        response_bytes    INTEGER,
        duration_ms       REAL,
        ttft_ms           REAL,
        gen_tps           REAL,
        prompt_tokens     INTEGER,
        completion_tokens INTEGER,
        cached_tokens     INTEGER,
        cpu_ms            REAL,
        disk_read_bytes   INTEGER,
        disk_write_bytes  INTEGER,
        ram_bytes         INTEGER,
        peak_ram_bytes    INTEGER,
        PRIMARY KEY (day, spool_file, spool_inode, spool_offset)
    ) WITHOUT ROWID";

/// Per-partition model index.
const REQUEST_INDEX_DDL: &str =
    "CREATE INDEX IF NOT EXISTS idx_{table}_model ON {table} (model)";

/// The 44 columns shared by every request partition and the union view.
const REQUEST_COLUMNS: &str = "day, spool_file, spool_inode, spool_offset,
        v, ts, method, uri, client_ip, status, model, stream,
        \"key\", key_full, n_words, is_big, backend, slot, restored,
        restore_call, restore_ms, save_ms, restore_candidate, lcp_ratio, save_sim,
        cache_hit, coalesced, reason, prefill_slot, pd_mode, kv_transfer_ms,
        request_bytes, response_bytes, duration_ms, ttft_ms, gen_tps,
        prompt_tokens, completion_tokens, cached_tokens, cpu_ms,
        disk_read_bytes, disk_write_bytes, ram_bytes, peak_ram_bytes";

/// Whole-row replace for `model_stats` (34 columns, positional `?1..?34`).
const MODEL_UPSERT: &str = "INSERT INTO model_stats (
        model, requests, errors, stream_requests, cache_hits,
        prompt_tokens, completion_tokens, cached_tokens,
        request_bytes, response_bytes,
        restore_ok, restore_skipped, restore_rejected, restore_failed,
        pd_mode_pd, pd_mode_sticky, pd_mode_fallback,
        duration_count, duration_sum_ms, duration_p50_ms, duration_p95_ms, duration_max_ms,
        ttft_count, ttft_p50_ms, ttft_p95_ms,
        gen_tps_count, gen_tps_p50, gen_tps_p95,
        cpu_ms, disk_read_bytes, disk_write_bytes, ram_bytes_max, peak_ram_bytes_max,
        updated_unix_secs
    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31,?32,?33,?34)
    ON CONFLICT(model) DO UPDATE SET
        requests=excluded.requests, errors=excluded.errors,
        stream_requests=excluded.stream_requests, cache_hits=excluded.cache_hits,
        prompt_tokens=excluded.prompt_tokens,
        completion_tokens=excluded.completion_tokens,
        cached_tokens=excluded.cached_tokens,
        request_bytes=excluded.request_bytes, response_bytes=excluded.response_bytes,
        restore_ok=excluded.restore_ok, restore_skipped=excluded.restore_skipped,
        restore_rejected=excluded.restore_rejected, restore_failed=excluded.restore_failed,
        pd_mode_pd=excluded.pd_mode_pd, pd_mode_sticky=excluded.pd_mode_sticky,
        pd_mode_fallback=excluded.pd_mode_fallback,
        duration_count=excluded.duration_count, duration_sum_ms=excluded.duration_sum_ms,
        duration_p50_ms=excluded.duration_p50_ms, duration_p95_ms=excluded.duration_p95_ms,
        duration_max_ms=excluded.duration_max_ms, ttft_count=excluded.ttft_count,
        ttft_p50_ms=excluded.ttft_p50_ms, ttft_p95_ms=excluded.ttft_p95_ms,
        gen_tps_count=excluded.gen_tps_count, gen_tps_p50=excluded.gen_tps_p50,
        gen_tps_p95=excluded.gen_tps_p95, cpu_ms=excluded.cpu_ms,
        disk_read_bytes=excluded.disk_read_bytes, disk_write_bytes=excluded.disk_write_bytes,
        ram_bytes_max=excluded.ram_bytes_max,
        peak_ram_bytes_max=excluded.peak_ram_bytes_max,
        updated_unix_secs=excluded.updated_unix_secs";

/// Whole-row replace for `day_stats` (7 columns, positional `?1..?7`).
const DAY_UPSERT: &str = "INSERT INTO day_stats (
        day, requests, errors, prompt_tokens, completion_tokens, cached_tokens,
        updated_unix_secs
    ) VALUES (?1,?2,?3,?4,?5,?6,?7)
    ON CONFLICT(day) DO UPDATE SET
        requests=excluded.requests, errors=excluded.errors,
        prompt_tokens=excluded.prompt_tokens,
        completion_tokens=excluded.completion_tokens,
        cached_tokens=excluded.cached_tokens,
        updated_unix_secs=excluded.updated_unix_secs";

const META_UPSERT: &str = "INSERT OR REPLACE INTO accountant_meta (key, value) VALUES (?1, ?2)";

/// Append-only insert into a request partition (44 columns, positional
/// `?1..?44`); a position already present is skipped, so re-ingests of the
/// same spool bytes never duplicate rows.
const REQUEST_UPSERT: &str = "INSERT INTO {table} (
        day, spool_file, spool_inode, spool_offset,
        v, ts, method, uri, client_ip, status, model, stream,
        \"key\", key_full, n_words, is_big, backend, slot, restored,
        restore_call, restore_ms, save_ms, restore_candidate, lcp_ratio, save_sim,
        cache_hit, coalesced, reason, prefill_slot, pd_mode, kv_transfer_ms,
        request_bytes, response_bytes, duration_ms, ttft_ms, gen_tps,
        prompt_tokens, completion_tokens, cached_tokens, cpu_ms,
        disk_read_bytes, disk_write_bytes, ram_bytes, peak_ram_bytes
    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,
              ?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31,?32,?33,?34,?35,
              ?36,?37,?38,?39,?40,?41,?42,?43,?44)
    ON CONFLICT DO NOTHING";

/// A live database sink. Owns the [`libsql::Database`] (keeping the
/// connection's backing store alive) plus the connection itself; reuse one
/// `Db` across many upserts (the `tail` daemon opens it once).
pub struct Db {
    _db: libsql::Database,
    conn: Connection,
}

impl Db {
    /// Open (creating local files / connecting remote), ensure the schema and
    /// set a busy timeout (a cron `ingest` may overlap the `tail` daemon).
    pub async fn open(spec: &str, token: Option<&str>) -> Result<Db, String> {
        let target = DbTarget::parse(spec, token)?;
        let db = match &target {
            DbTarget::Local(path) => libsql::Builder::new_local(path).build().await,
            DbTarget::Remote { url, token } => {
                libsql::Builder::new_remote(url.clone(), token.clone())
                    .build()
                    .await
            }
        }
        .map_err(|e| format!("open db {spec}: {e}"))?;
        let conn = db.connect().map_err(|e| format!("connect {spec}: {e}"))?;
        conn.busy_timeout(Duration::from_secs(10))
            .map_err(|e| format!("busy_timeout {spec}: {e}"))?;
        for ddl in SCHEMA_SQL {
            conn.execute(ddl, ())
                .await
                .map_err(|e| format!("schema {spec}: {e}"))?;
        }
        migrate_request_records(&conn, spec).await?;
        refresh_request_records_view(&conn).await?;
        conn.execute(META_UPSERT, params!["schema_version", SCHEMA_VERSION])
            .await
            .map_err(|e| format!("schema {spec}: {e}"))?;
        Ok(Db { _db: db, conn })
    }

    /// Upsert the current cumulative aggregates (whole-row replace, matching
    /// snapshot semantics). `now_unix` stamps `accountant_meta` + every row.
    pub async fn upsert_aggregates(&self, agg: &Aggregates, now_unix: i64) -> Result<(), String> {
        for (model, m) in &agg.by_model {
            self.conn
                .execute(
                    MODEL_UPSERT,
                    params![
                        model.as_str(),
                        m.requests as i64,
                        m.errors as i64,
                        m.stream_requests as i64,
                        m.cache_hits as i64,
                        m.prompt_tokens as i64,
                        m.completion_tokens as i64,
                        m.cached_tokens as i64,
                        m.request_bytes as i64,
                        m.response_bytes as i64,
                        m.restore_ok as i64,
                        m.restore_skipped as i64,
                        m.restore_rejected as i64,
                        m.restore_failed as i64,
                        m.pd_mode_pd as i64,
                        m.pd_mode_sticky as i64,
                        m.pd_mode_fallback as i64,
                        m.duration.count as i64,
                        m.duration.sum,
                        m.duration.quantile(0.5),
                        m.duration.quantile(0.95),
                        m.duration.max,
                        m.ttft.count as i64,
                        m.ttft.quantile(0.5),
                        m.ttft.quantile(0.95),
                        m.gen_tps.count as i64,
                        m.gen_tps.quantile(0.5),
                        m.gen_tps.quantile(0.95),
                        m.cpu_ms,
                        m.disk_read_bytes as i64,
                        m.disk_write_bytes as i64,
                        m.ram_bytes_max as i64,
                        m.peak_ram_bytes_max as i64,
                        now_unix,
                    ],
                )
                .await
                .map_err(|e| format!("upsert model_stats {model}: {e}"))?;
        }
        for (day, d) in &agg.by_day {
            self.conn
                .execute(
                    DAY_UPSERT,
                    params![
                        day.as_str(),
                        d.requests as i64,
                        d.errors as i64,
                        d.prompt_tokens as i64,
                        d.completion_tokens as i64,
                        d.cached_tokens as i64,
                        now_unix,
                    ],
                )
                .await
                .map_err(|e| format!("upsert day_stats {day}: {e}"))?;
        }
        self.conn
            .execute(META_UPSERT, params!["schema_version", SCHEMA_VERSION])
            .await
            .map_err(|e| format!("upsert accountant_meta: {e}"))?;
        self.conn
            .execute(
                META_UPSERT,
                params!["updated_unix_secs", now_unix.to_string()],
            )
            .await
            .map_err(|e| format!("upsert accountant_meta: {e}"))?;
        Ok(())
    }

    /// Insert one row per finished request into its day partition
    /// (`request_records_<yyyymmdd>`, or `request_records_unknown`); rows
    /// whose spool position is already present are skipped (`ON CONFLICT
    /// DO NOTHING`), so re-ingesting the same spool bytes is safe. Missing
    /// partitions are created and the union view refreshed. Returns the
    /// number of rows carried (inserted or already present).
    pub async fn upsert_request_records(&self, rows: &[crate::RequestRow]) -> Result<u64, String> {
        let mut by_table: std::collections::BTreeMap<String, Vec<&crate::RequestRow>> =
            std::collections::BTreeMap::new();
        for row in rows {
            by_table
                .entry(request_table_for_day(&row.day))
                .or_default()
                .push(row);
        }
        for (table, group) in &by_table {
            self.conn
                .execute(&REQUEST_TABLE_DDL.replace("{table}", table), ())
                .await
                .map_err(|e| format!("create partition {table}: {e}"))?;
            self.conn
                .execute(&REQUEST_INDEX_DDL.replace("{table}", table), ())
                .await
                .map_err(|e| format!("create index {table}: {e}"))?;
            let upsert = REQUEST_UPSERT.replace("{table}", table);
            for row in group {
                self.conn
                    .execute(
                        &upsert,
                        params![
                            row.day.as_str(),
                            row.spool_file.as_str(),
                            row.spool_inode as i64,
                            row.spool_offset as i64,
                            row.rec.v.map(|v| v as i64),
                            row.rec.ts.as_deref(),
                            row.rec.method.as_deref(),
                            row.rec.uri.as_deref(),
                            row.rec.client_ip.as_deref(),
                            row.rec.status.map(|s| s as i64),
                            row.rec.model.as_deref(),
                            row.rec.stream.map(|b| b as i64),
                            row.rec.key.as_deref(),
                            row.rec.key_full.as_deref(),
                            row.rec.n_words.map(|n| n as i64),
                            row.rec.is_big.map(|b| b as i64),
                            row.rec.backend.map(|b| b as i64),
                            row.rec.slot.map(|s| s as i64),
                            row.rec.restored.map(|b| b as i64),
                            row.rec.restore_call.as_deref(),
                            row.rec.restore_ms,
                            row.rec.save_ms,
                            row.rec.restore_candidate.as_deref(),
                            row.rec.lcp_ratio,
                            row.rec.save_sim,
                            row.rec.cache_hit.map(|b| b as i64),
                            row.rec.coalesced.as_deref(),
                            row.rec.reason.as_deref(),
                            row.rec.prefill_slot.map(|s| s as i64),
                            row.rec.pd_mode.as_deref(),
                            row.rec.kv_transfer_ms,
                            row.rec.request_bytes.map(|b| b as i64),
                            row.rec.response_bytes.map(|b| b as i64),
                            row.rec.duration_ms,
                            row.rec.ttft_ms,
                            row.rec.gen_tps,
                            row.rec.prompt_tokens.map(|t| t as i64),
                            row.rec.completion_tokens.map(|t| t as i64),
                            row.rec.cached_tokens.map(|t| t as i64),
                            row.rec.cpu_ms,
                            row.rec.disk_read_bytes.map(|b| b as i64),
                            row.rec.disk_write_bytes.map(|b| b as i64),
                            row.rec.ram_bytes.map(|b| b as i64),
                            row.rec.peak_ram_bytes.map(|b| b as i64),
                        ],
                    )
                    .await
                    .map_err(|e| {
                        format!(
                            "insert {table} {}@{}+{}: {e}",
                            row.spool_file, row.spool_inode, row.spool_offset
                        )
                    })?;
            }
        }
        if !rows.is_empty() {
            refresh_request_records_view(&self.conn).await?;
        }
        Ok(rows.len() as u64)
    }

    /// Drop whole day partitions strictly older than `cutoff` — a true
    /// partition prune (`DROP TABLE`, no row scan). `request_records_unknown`
    /// and anything that is not an 8-digit day partition is never dropped.
    /// Returns the number of rows dropped.
    pub async fn retain_request_records(&self, cutoff: &str) -> Result<u64, String> {
        let mut rows = self
            .conn
            .query(
                "SELECT name FROM sqlite_master \
                 WHERE type = 'table' AND name GLOB 'request_records_*' ORDER BY name",
                (),
            )
            .await
            .map_err(|e| format!("retain list: {e}"))?;
        let mut stale = Vec::new();
        while let Some(row) = rows.next().await.map_err(|e| format!("retain list: {e}"))? {
            let name = row
                .get_value(0)
                .ok()
                .and_then(|v| v.as_text().map(|t| t.to_string()))
                .unwrap_or_default();
            if !is_request_partition(&name) {
                continue;
            }
            let suffix = &name["request_records_".len()..];
            // The unknown bucket is never pruned.
            if suffix == "unknown" {
                continue;
            }
            let day = format!("{}-{}-{}", &suffix[0..4], &suffix[4..6], &suffix[6..8]);
            if day.as_str() < cutoff {
                stale.push(name);
            }
        }
        // Release the sqlite_master read statement before the DDL.
        drop(rows);
        let mut dropped = 0u64;
        for table in stale {
            let mut rows = self
                .conn
                .query(&format!("SELECT COUNT(*) FROM {table}"), ())
                .await
                .map_err(|e| format!("retain count {table}: {e}"))?;
            let n = match rows.next().await {
                Ok(Some(row)) => row
                    .get_value(0)
                    .ok()
                    .and_then(|v| v.as_integer().copied())
                    .unwrap_or(0),
                Ok(None) => 0,
                Err(e) => return Err(format!("retain count {table}: {e}")),
            };
            drop(rows);
            self.conn
                .execute(&format!("DROP TABLE {table}"), ())
                .await
                .map_err(|e| format!("retain drop {table}: {e}"))?;
            dropped += n as u64;
        }
        if dropped > 0 {
            refresh_request_records_view(&self.conn).await?;
        }
        Ok(dropped)
    }
}

/// True when `name` is a request partition table (an 8-digit day suffix or
/// the `unknown` bucket); staging leftovers like `request_records_v2` are
/// excluded so they never leak into the view or the prune list.
fn is_request_partition(name: &str) -> bool {
    match name.strip_prefix("request_records_") {
        Some("unknown") => true,
        Some(s) if s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit()) => true,
        _ => false,
    }
}

/// The partition table name for a request's day: real calendar days get
/// their own table (`request_records_20261218`); anything else shares
/// `request_records_unknown`, which retention never drops.
fn request_table_for_day(day: &str) -> String {
    if crate::valid_calendar_day(day) {
        format!("request_records_{}", day.replace('-', ""))
    } else {
        "request_records_unknown".to_string()
    }
}

/// Rebuild the `request_records` union view over the live partition tables.
/// Metadata-only work, so cheap enough to run after every write/prune pass;
/// with no partitions left the view is dropped, matching a fresh database.
async fn refresh_request_records_view(conn: &Connection) -> Result<(), String> {
    let mut rows = conn
        .query(
            "SELECT name FROM sqlite_master \
             WHERE type = 'table' AND name GLOB 'request_records_*' ORDER BY name",
            (),
        )
        .await
        .map_err(|e| format!("view list: {e}"))?;
    let mut tables = Vec::new();
    while let Some(row) = rows.next().await.map_err(|e| format!("view list: {e}"))? {
        if let Some(name) = row
            .get_value(0)
            .ok()
            .and_then(|v| v.as_text().map(|t| t.to_string()))
            && is_request_partition(&name)
        {
            tables.push(name);
        }
    }
    drop(rows);
    conn.execute("DROP VIEW IF EXISTS request_records", ())
        .await
        .map_err(|e| format!("view drop: {e}"))?;
    if tables.is_empty() {
        return Ok(());
    }
    let mut sql = String::from("CREATE VIEW request_records AS ");
    for (i, table) in tables.iter().enumerate() {
        if i > 0 {
            sql.push_str(" UNION ALL ");
        }
        sql.push_str(&format!("SELECT {REQUEST_COLUMNS} FROM {table}"));
    }
    conn.execute(&sql, ())
        .await
        .map_err(|e| format!("view create: {e}"))?;
    Ok(())
}

/// Split a legacy single-table `request_records` (v1 rowid or v2 clustered —
/// same 44 column names, different order) into one table per day plus the
/// union view, in place inside one transaction (`INSERT OR IGNORE` so a
/// crashed migration re-runs cleanly). A missing table, or an existing view
/// (already v3), is left untouched.
async fn migrate_request_records(conn: &Connection, spec: &str) -> Result<(), String> {
    let mut rows = conn
        .query(
            "SELECT type FROM sqlite_master WHERE name = 'request_records'",
            (),
        )
        .await
        .map_err(|e| format!("migrate check {spec}: {e}"))?;
    let kind = match rows.next().await {
        Ok(Some(row)) => row
            .get_value(0)
            .ok()
            .and_then(|v| v.as_text().map(|t| t.to_string()))
            .unwrap_or_default(),
        Ok(None) => return Ok(()),
        Err(e) => return Err(format!("migrate check {spec}: {e}")),
    };
    if kind != "table" {
        return Ok(());
    }
    // Release the sqlite_master read statement before the DDL.
    drop(rows);
    conn.execute("BEGIN", ())
        .await
        .map_err(|e| format!("migrate begin {spec}: {e}"))?;
    let migrated = async {
        let mut rows = conn
            .query("SELECT DISTINCT day FROM request_records ORDER BY day", ())
            .await
            .map_err(|e| format!("migrate days {spec}: {e}"))?;
        let mut days = Vec::new();
        while let Some(row) = rows.next().await.map_err(|e| format!("migrate days {spec}: {e}"))? {
            if let Some(day) = row
                .get_value(0)
                .ok()
                .and_then(|v| v.as_text().map(|t| t.to_string()))
            {
                days.push(day);
            }
        }
        drop(rows);
        for day in &days {
            let table = request_table_for_day(day);
            conn.execute(&REQUEST_TABLE_DDL.replace("{table}", &table), ())
                .await
                .map_err(|e| format!("migrate create {table}: {e}"))?;
            conn.execute(
                &format!(
                    "INSERT OR IGNORE INTO {table} ({REQUEST_COLUMNS}) \
                     SELECT {REQUEST_COLUMNS} FROM request_records WHERE day = ?"
                ),
                params![day.as_str()],
            )
            .await
            .map_err(|e| format!("migrate copy {table}: {e}"))?;
            conn.execute(&REQUEST_INDEX_DDL.replace("{table}", &table), ())
                .await
                .map_err(|e| format!("migrate index {table}: {e}"))?;
        }
        conn.execute("DROP TABLE request_records", ())
            .await
            .map_err(|e| format!("migrate drop {spec}: {e}"))?;
        Ok::<(), String>(())
    }
    .await;
    match migrated {
        Ok(()) => conn
            .execute("COMMIT", ())
            .await
            .map_err(|e| format!("migrate commit {spec}: {e}"))
            .map(|_| ())?,
        Err(e) => {
            let _ = conn.execute("ROLLBACK", ()).await;
            return Err(e);
        }
    }
    refresh_request_records_view(conn).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DayStats, ModelStats};
    use tempfile::TempDir;

    fn sample() -> Aggregates {
        let mut agg = Aggregates::default();
        agg.by_model.insert(
            "m1".to_string(),
            ModelStats {
                requests: 42,
                errors: 3,
                stream_requests: 2,
                cache_hits: 7,
                prompt_tokens: 1_403,
                completion_tokens: 512,
                cached_tokens: 64,
                request_bytes: 10_000,
                response_bytes: 20_000,
                restore_ok: 1,
                cpu_ms: 123.0,
                disk_read_bytes: 4_096,
                disk_write_bytes: 8_192,
                ram_bytes_max: 24_961_024,
                peak_ram_bytes_max: 24_961_024,
                ..Default::default()
            },
        );
        agg.by_day.insert(
            "2026-12-17".to_string(),
            DayStats {
                requests: 42,
                errors: 3,
                prompt_tokens: 1_403,
                completion_tokens: 512,
                cached_tokens: 64,
            },
        );
        agg
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    #[test]
    fn target_parse_local_vs_remote() {
        assert_eq!(
            DbTarget::parse("/tmp/a.db", None),
            Ok(DbTarget::Local("/tmp/a.db".to_string()))
        );
        // Remote URLs need a token.
        assert!(DbTarget::parse("libsql://x.turso.io", None).is_err());
        assert!(DbTarget::parse("https://x.turso.io", None).is_err());
        let t = DbTarget::parse("libsql://x.turso.io", Some("tok")).expect("parse");
        assert_eq!(
            t,
            DbTarget::Remote {
                url: "libsql://x.turso.io".to_string(),
                token: "tok".to_string(),
            }
        );
        assert!(matches!(
            DbTarget::parse("https://x.turso.io", Some("t")),
            Ok(DbTarget::Remote { .. })
        ));
    }

    #[test]
    fn upsert_roundtrip_and_replace() {
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("acct.db").to_string_lossy().into_owned();
        let rt = rt();
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        rt.block_on(db.upsert_aggregates(&sample(), 1_000))
            .expect("upsert 1");

        // Model row reads back with the sample's numbers.
        let (req, pt, disk) = rt.block_on(async {
            let mut rows = db
                .conn
                .query(
                    "SELECT requests, prompt_tokens, disk_read_bytes FROM model_stats WHERE model = 'm1'",
                    (),
                )
                .await
                .expect("query");
            let row = rows.next().await.expect("next").expect("row");
            (
                row.get_value(0).expect("v0").as_integer().copied().expect("i0"),
                row.get_value(1).expect("v1").as_integer().copied().expect("i1"),
                row.get_value(2).expect("v2").as_integer().copied().expect("i2"),
            )
        });
        assert_eq!((req, pt, disk), (42, 1_403, 4_096));

        // Day row + schema_version meta.
        let (dreq, ver) = rt.block_on(async {
            let mut rows = db
                .conn
                .query(
                    "SELECT requests FROM day_stats WHERE day = '2026-12-17'",
                    (),
                )
                .await
                .expect("query");
            let dreq = rows
                .next()
                .await
                .expect("next")
                .expect("day row")
                .get_value(0)
                .expect("v")
                .as_integer()
                .copied()
                .expect("i");
            let mut rows = db
                .conn
                .query(
                    "SELECT value FROM accountant_meta WHERE key = 'schema_version'",
                    (),
                )
                .await
                .expect("query");
            let ver = rows
                .next()
                .await
                .expect("next")
                .expect("meta row")
                .get_value(0)
                .expect("v")
                .as_text()
                .expect("t")
                .clone();
            (dreq, ver)
        });
        assert_eq!(dreq, 42);
        assert_eq!(ver, SCHEMA_VERSION);

        // Second upsert with changed numbers -> row replaced, not duplicated.
        let mut agg2 = sample();
        agg2.by_model.get_mut("m1").expect("m1").requests = 99;
        rt.block_on(db.upsert_aggregates(&agg2, 2_000))
            .expect("upsert 2");
        let (n, req2) = rt.block_on(async {
            let mut rows = db
                .conn
                .query("SELECT COUNT(*), MAX(requests) FROM model_stats", ())
                .await
                .expect("query");
            let row = rows.next().await.expect("next").expect("row");
            (
                row.get_value(0)
                    .expect("v0")
                    .as_integer()
                    .copied()
                    .expect("i0"),
                row.get_value(1)
                    .expect("v1")
                    .as_integer()
                    .copied()
                    .expect("i1"),
            )
        });
        assert_eq!((n, req2), (1, 99));
    }

    /// v1 `request_records` DDL (rowid table, spool_file-leading PK) plus
    /// rows, built with a raw libsql connection so [`Db::open`] sees a
    /// legacy database.
    const V1_REQUEST_DDL: &str = "CREATE TABLE request_records (
        spool_file TEXT NOT NULL, spool_inode INTEGER NOT NULL, spool_offset INTEGER NOT NULL,
        day TEXT NOT NULL, v INTEGER, ts TEXT, method TEXT, uri TEXT, client_ip TEXT,
        status INTEGER, model TEXT, stream INTEGER, \"key\" TEXT, key_full TEXT, n_words INTEGER,
        is_big INTEGER, backend INTEGER, slot INTEGER, restored INTEGER, restore_call TEXT,
        restore_ms REAL, save_ms REAL, restore_candidate TEXT, lcp_ratio REAL, save_sim REAL,
        cache_hit INTEGER, coalesced TEXT, reason TEXT, prefill_slot INTEGER, pd_mode TEXT,
        kv_transfer_ms REAL, request_bytes INTEGER, response_bytes INTEGER, duration_ms REAL,
        ttft_ms REAL, gen_tps REAL, prompt_tokens INTEGER, completion_tokens INTEGER,
        cached_tokens INTEGER, cpu_ms REAL, disk_read_bytes INTEGER, disk_write_bytes INTEGER,
        ram_bytes INTEGER, peak_ram_bytes INTEGER,
        PRIMARY KEY (spool_file, spool_inode, spool_offset))";

    #[test]
    fn open_migrates_v1_request_records() {
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("v1.db").to_string_lossy().into_owned();
        let rt = rt();
        // Build a legacy v1 database with two request rows.
        rt.block_on(async {
            let db = libsql::Builder::new_local(&spec).build().await.expect("build");
            let conn = db.connect().expect("connect");
            conn.execute(V1_REQUEST_DDL, ()).await.expect("v1 ddl");
            for (file, inode, day, status, model, pt) in [
                ("accounting-2026-12-16.jsonl", 1, "2026-12-16", 200, "m1", 10),
                ("accounting-2026-12-17.jsonl", 2, "2026-12-17", 500, "m2", 5),
            ] {
                conn.execute(
                    "INSERT INTO request_records (spool_file, spool_inode, spool_offset, day, status, model, prompt_tokens) VALUES (?1, ?2, 0, ?3, ?4, ?5, ?6)",
                    params![file, inode as i64, day, status as i64, model, pt as i64],
                ).await.expect("v1 insert");
            }
            drop(db);
        });
        // Open with the current accountant: the table migrates in place.
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        let (n, parts, ver) = rt.block_on(async {
            let mut rows = db.conn.query("SELECT COUNT(*) FROM request_records", ()).await.expect("q1");
            let n = rows.next().await.expect("n").expect("row").get_value(0).expect("v").as_integer().copied().expect("i");
            let mut rows = db.conn.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'request_records_*' ORDER BY name", ()).await.expect("q2");
            let mut parts = Vec::new();
            while let Some(row) = rows.next().await.expect("next") {
                parts.push(row.get_value(0).expect("v").as_text().expect("t").clone());
            }
            let mut rows = db.conn.query("SELECT value FROM accountant_meta WHERE key = 'schema_version'", ()).await.expect("q3");
            let ver = rows.next().await.expect("m").expect("row").get_value(0).expect("v").as_text().expect("t").clone();
            (n, parts, ver)
        });
        assert_eq!(n, 2, "v1 rows survive the migration");
        assert_eq!(parts, vec!["request_records_20261216", "request_records_20261217"]);
        assert_eq!(ver, SCHEMA_VERSION);
        // `request_records` is now a union view, not a table.
        let kind = rt.block_on(async {
            let mut rows = db.conn.query("SELECT type FROM sqlite_master WHERE name = 'request_records'", ()).await.expect("q4");
            rows.next().await.expect("t").expect("row").get_value(0).expect("v").as_text().expect("t").clone()
        });
        assert_eq!(kind, "view");
        // Dedup still holds across the migration: same positions re-insert as no-ops.
        let rows = vec![crate::RequestRow {
            spool_file: "accounting-2026-12-16.jsonl".to_string(),
            spool_inode: 1,
            spool_offset: 0,
            day: "2026-12-16".to_string(),
            rec: crate::SpoolRecord { status: Some(200), model: Some("m1".to_string()), prompt_tokens: Some(10), ..Default::default() },
        }];
        rt.block_on(db.upsert_request_records(&rows)).expect("re-insert");
        let n2 = rt.block_on(async {
            let mut rows = db.conn.query("SELECT COUNT(*) FROM request_records", ()).await.expect("q");
            rows.next().await.expect("n").expect("row").get_value(0).expect("v").as_integer().copied().expect("i")
        });
        assert_eq!(n2, 2);
    }

    #[test]
    fn retain_prunes_stale_days() {
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("ret.db").to_string_lossy().into_owned();
        let rt = rt();
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        let row = |day: &str, off: u64| crate::RequestRow {
            spool_file: format!("accounting-{day}.jsonl"),
            spool_inode: 1,
            spool_offset: off,
            day: day.to_string(),
            rec: crate::SpoolRecord { status: Some(200), model: Some("m1".to_string()), ..Default::default() },
        };
        rt.block_on(db.upsert_request_records(&[
            row("2026-12-16", 0),
            row("2026-12-17", 0),
            row("2026-12-18", 0),
            row("unknown", 0),
        ])).expect("insert");
        // Prune everything before 2026-12-17: the 16th goes, the rest stay.
        assert_eq!(rt.block_on(db.retain_request_records("2026-12-17")).expect("retain 1"), 1);
        // Idempotent: nothing left to prune.
        assert_eq!(rt.block_on(db.retain_request_records("2026-12-17")).expect("retain 2"), 0);
        // The stale day's partition table is gone (true partition drop).
        let parts: Vec<String> = rt.block_on(async {
            let mut rows = db.conn.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'request_records_*' ORDER BY name", ()).await.expect("qp");
            let mut out = Vec::new();
            while let Some(row) = rows.next().await.expect("next") {
                out.push(row.get_value(0).expect("v").as_text().expect("t").clone());
            }
            out
        });
        assert_eq!(parts, vec!["request_records_20261217", "request_records_20261218", "request_records_unknown"]);
        let days: Vec<String> = rt.block_on(async {
            let mut rows = db.conn.query("SELECT day FROM request_records ORDER BY day", ()).await.expect("q");
            let mut out = Vec::new();
            while let Some(row) = rows.next().await.expect("next") {
                out.push(row.get_value(0).expect("v").as_text().expect("t").clone());
            }
            out
        });
        // `unknown`-day rows never compare below a real day: kept.
        assert_eq!(days, vec!["2026-12-17", "2026-12-18", "unknown"]);
    }

    #[test]
    fn request_records_split_into_day_partitions_behind_view() {
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("part.db").to_string_lossy().into_owned();
        let rt = rt();
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        let row = |day: &str, off: u64| crate::RequestRow {
            spool_file: format!("accounting-{day}.jsonl"),
            spool_inode: 1,
            spool_offset: off,
            day: day.to_string(),
            rec: crate::SpoolRecord { status: Some(200), model: Some("m1".to_string()), ..Default::default() },
        };
        rt.block_on(db.upsert_request_records(&[
            row("2026-12-16", 0),
            row("2026-12-16", 136),
            row("2026-12-17", 0),
        ])).expect("insert");
        // One physical table per day, plus the union view.
        let (parts, kind) = rt.block_on(async {
            let mut rows = db.conn.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'request_records_*' ORDER BY name", ()).await.expect("qp");
            let mut parts = Vec::new();
            while let Some(row) = rows.next().await.expect("next") {
                parts.push(row.get_value(0).expect("v").as_text().expect("t").clone());
            }
            let mut rows = db.conn.query("SELECT type FROM sqlite_master WHERE name = 'request_records'", ()).await.expect("qk");
            let kind = rows.next().await.expect("k").expect("row").get_value(0).expect("v").as_text().expect("t").clone();
            (parts, kind)
        });
        assert_eq!(parts, vec!["request_records_20261216", "request_records_20261217"]);
        assert_eq!(kind, "view");
        // The view unions the partitions: cross-day queries just work.
        let days = rt.block_on(async {
            let mut rows = db.conn.query("SELECT day, COUNT(*) FROM request_records GROUP BY day ORDER BY day", ()).await.expect("q");
            let mut out = Vec::new();
            while let Some(row) = rows.next().await.expect("next") {
                out.push((
                    row.get_value(0).expect("v").as_text().expect("t").clone(),
                    row.get_value(1).expect("v").as_integer().copied().expect("i"),
                ));
            }
            out
        });
        assert_eq!(days, vec![("2026-12-16".to_string(), 2), ("2026-12-17".to_string(), 1)]);
    }

    #[test]
    fn open_migrates_v2_request_records() {
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("v2.db").to_string_lossy().into_owned();
        let rt = rt();
        // Build a v2 clustered single-table database.
        rt.block_on(async {
            let db = libsql::Builder::new_local(&spec).build().await.expect("build");
            let conn = db.connect().expect("connect");
            conn.execute(&REQUEST_TABLE_DDL.replace("{table}", "request_records"), ())
                .await
                .expect("v2 ddl");
            conn.execute(
                "INSERT INTO request_records (day, spool_file, spool_inode, spool_offset, status, model) VALUES (?1, ?2, 0, 0, ?3, ?4)",
                params!["2026-12-17", "accounting-2026-12-17.jsonl", 200, "m1"],
            ).await.expect("v2 insert");
            drop(db);
        });
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        let (n, parts, ver) = rt.block_on(async {
            let mut rows = db.conn.query("SELECT COUNT(*) FROM request_records", ()).await.expect("q1");
            let n = rows.next().await.expect("n").expect("row").get_value(0).expect("v").as_integer().copied().expect("i");
            let mut rows = db.conn.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'request_records_*' ORDER BY name", ()).await.expect("q2");
            let mut parts = Vec::new();
            while let Some(row) = rows.next().await.expect("next") {
                parts.push(row.get_value(0).expect("v").as_text().expect("t").clone());
            }
            let mut rows = db.conn.query("SELECT value FROM accountant_meta WHERE key = 'schema_version'", ()).await.expect("q3");
            let ver = rows.next().await.expect("m").expect("row").get_value(0).expect("v").as_text().expect("t").clone();
            (n, parts, ver)
        });
        assert_eq!(n, 1, "v2 rows survive the migration");
        assert_eq!(parts, vec!["request_records_20261217"]);
        assert_eq!(ver, SCHEMA_VERSION);
    }

    #[test]
    fn request_records_roundtrip_and_dedup() {
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("rr.db").to_string_lossy().into_owned();
        let rt = rt();
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        let row = |off: u64| crate::RequestRow {
            spool_file: "accounting-2026-12-18.jsonl".to_string(),
            spool_inode: 7,
            spool_offset: off,
            day: "2026-12-18".to_string(),
            rec: crate::SpoolRecord {
                status: Some(200),
                model: Some("m1".to_string()),
                prompt_tokens: Some(10),
                ..Default::default()
            },
        };
        let rows = vec![row(0), row(64)];
        rt.block_on(db.upsert_request_records(&rows)).expect("insert 1");
        // Re-inserting the same spool positions is a no-op (no duplicates).
        rt.block_on(db.upsert_request_records(&rows)).expect("insert 2");
        // A different position adds a row.
        rt.block_on(db.upsert_request_records(&[row(128)])).expect("insert 3");
        let (n, model, status, pt) = rt.block_on(async {
            let mut rows = db
                .conn
                .query(
                    "SELECT COUNT(*), MAX(model), MAX(status), MAX(prompt_tokens) FROM request_records",
                    (),
                )
                .await
                .expect("query");
            let row = rows.next().await.expect("next").expect("row");
            (
                row.get_value(0).expect("v0").as_integer().copied().expect("i0"),
                row.get_value(1).expect("v1").as_text().expect("t").clone(),
                row.get_value(2).expect("v2").as_integer().copied().expect("i2"),
                row.get_value(3).expect("v3").as_integer().copied().expect("i3"),
            )
        });
        assert_eq!((n, model.as_str(), status, pt), (3, "m1", 200, 10));
    }

    #[test]
    fn reopen_persists_schema_and_rows() {
        // A fresh "process": reopen the same file, schema present, rows intact.
        let dir = TempDir::new().expect("tempdir");
        let spec = dir.path().join("p.db").to_string_lossy().into_owned();
        let rt = rt();
        let db = rt.block_on(Db::open(&spec, None)).expect("open");
        rt.block_on(db.upsert_aggregates(&sample(), 1))
            .expect("upsert");
        drop(db);
        let db2 = rt.block_on(Db::open(&spec, None)).expect("reopen");
        let n = rt.block_on(async {
            let mut rows = db2
                .conn
                .query("SELECT COUNT(*) FROM model_stats", ())
                .await
                .expect("query");
            rows.next()
                .await
                .expect("next")
                .expect("row")
                .get_value(0)
                .expect("v")
                .as_integer()
                .copied()
                .expect("i")
        });
        assert_eq!(n, 1);
    }
}
