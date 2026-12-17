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
//! * `accountant_meta` — `schema_version` + `updated_unix_secs`.
//!
//! Upserts replace whole rows (`INSERT … ON CONFLICT DO UPDATE`), matching
//! the snapshot semantics: the tables always mirror the current cumulative
//! aggregates, never deltas. Run one accountant per spool (same rule as the
//! snapshot/state files).

use std::time::Duration;

use libsql::{Connection, params};

use crate::Aggregates;

/// Schema version stored in `accountant_meta`; bump on breaking changes.
pub const SCHEMA_VERSION: &str = "1";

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
