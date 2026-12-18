//! `lpcache-accountant` — out-of-process usage accountant for lpcache.
//!
//! Consumes the proxy's accounting spool (the built-in `accounting`
//! plugin's daily JSONL files) without touching the request path. See
//! the crate docs (`lib.rs`) for the engine; this binary is the CLI:
//!
//! ```text
//! lpcache-accountant ingest --spool DIR [--out FILE] [--state FILE]
//! lpcache-accountant tail   --spool DIR [--interval-secs N] [--out FILE] [--state FILE]
//! lpcache-accountant report --spool DIR [--format json|csv|markdown] [--since YYYY-MM-DD] [--out FILE]
//! lpcache-accountant retain --db TARGET [--db-token TOKEN] (--days N | --before YYYY-MM-DD)
//! ```
//!
//! Defaults: `--out <spool>/aggregate.json` (ingest/tail),
//! `--state <spool>/.accountant-state.json`, `--interval-secs 5`,
//! `--format json`, report to stdout.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const USAGE: &str = "\
usage:
  lpcache-accountant ingest --spool DIR [--out FILE] [--state FILE]
      [--db TARGET] [--db-token TOKEN] [--retain-days N]
      consume the spool bytes not yet consumed (per the state file), merge
      them into the snapshot and write both (cron-friendly one-shot); with
      --db, also upsert the aggregates into a SQLite/Turso database
  lpcache-accountant tail --spool DIR [--interval-secs N] [--out FILE]
      [--state FILE] [--db TARGET] [--db-token TOKEN] [--retain-days N]
      daemon: consume + snapshot every N seconds (default 5); --db as above
  lpcache-accountant retain --db TARGET [--db-token TOKEN]
      (--days N | --before YYYY-MM-DD)
      drop whole per-day request tables older than the cutoff (--days N
      keeps the newest N days including today); the spool files are untouched
  lpcache-accountant report --spool DIR [--format json|csv|markdown] [--since YYYY-MM-DD] [--out FILE]
      re-aggregate the whole spool from scratch and render it (stdout by default)

defaults: --out <spool>/aggregate.json (ingest/tail),
          --state <spool>/.accountant-state.json, --format json,
          --db off. --db TARGET: a local file path, or a Turso remote URL
          (libsql://… / https://…) with --db-token (or $LIBSQL_AUTH_TOKEN)\n";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(e) = run(&args) {
        eprintln!("lpcache-accountant: {e}");
        std::process::exit(1);
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(mode) = args.first() else {
        return Err(USAGE.to_string());
    };
    match mode.as_str() {
        "ingest" => cmd_ingest(&args[1..]),
        "tail" => cmd_tail(&args[1..]),
        "report" => cmd_report(&args[1..]),
        "retain" => cmd_retain(&args[1..]),
        "help" | "-h" | "--help" => {
            println!("{USAGE}");
            Ok(())
        }
        other => Err(format!("unknown mode {other:?}\n{USAGE}")),
    }
}

/// The parsed options (every flag optional here; `--spool` is required
/// per mode and checked by [`require_spool`]).
#[derive(Default)]
struct Flags {
    spool: Option<String>,
    out: Option<String>,
    state: Option<String>,
    interval: Option<u64>,
    format: Option<String>,
    since: Option<String>,
    db: Option<String>,
    db_token: Option<String>,
    retain_days: Option<u64>,
    retain_before: Option<String>,
}

/// Scan `--flag value` / `--flag=value` pairs (the mode word is already
/// consumed by the caller).
fn parse_flags(args: &[String]) -> Result<Flags, String> {
    let mut f = Flags::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n.to_string(), Some(v.to_string())),
            None => (arg.clone(), None),
        };
        let value = match inline {
            Some(v) => v,
            None => {
                i += 1;
                let Some(v) = args.get(i) else {
                    return Err(format!("{name} needs a value\n{USAGE}"));
                };
                v.clone()
            }
        };
        match name.as_str() {
            "--spool" => f.spool = Some(value),
            "--out" => f.out = Some(value),
            "--state" => f.state = Some(value),
            "--interval-secs" => {
                f.interval = Some(
                    value
                        .parse()
                        .map_err(|_| format!("--interval-secs: invalid number {value:?}"))?,
                )
            }
            "--format" => f.format = Some(value),
            "--since" => f.since = Some(value),
            "--db" => f.db = Some(value),
            "--db-token" => f.db_token = Some(value),
            "--retain-days" => {
                f.retain_days = Some(
                    value
                        .parse()
                        .map_err(|_| format!("--retain-days: invalid number {value:?}"))?,
                )
            }
            // `retain`'s spelling of the same cutoff.
            "--days" => {
                f.retain_days = Some(
                    value.parse().map_err(|_| format!("--days: invalid number {value:?}"))?,
                )
            }
            "--before" => f.retain_before = Some(value),
            other => return Err(format!("unknown option {other:?}\n{USAGE}")),
        }
        i += 1;
    }
    Ok(f)
}

fn require_spool(f: &Flags) -> Result<PathBuf, String> {
    f.spool
        .as_deref()
        .map(PathBuf::from)
        .ok_or_else(|| format!("--spool DIR is required\n{USAGE}"))
}

/// The default snapshot / state paths under the spool dir.
fn out_path(f: &Flags, spool: &Path) -> PathBuf {
    f.out
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| spool.join("aggregate.json"))
}

fn state_path(f: &Flags, spool: &Path) -> PathBuf {
    f.state
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| spool.join(".accountant-state.json"))
}

/// Load the previous snapshot, warning and falling back to empty on a
/// parse error (a corrupt snapshot must not wedge the consumer).
fn load_prev_snapshot(out: &Path) -> lpcache_accountant::Aggregates {
    match lpcache_accountant::load_snapshot(out) {
        Ok(agg) => agg,
        Err(e) => {
            eprintln!("lpcache-accountant: {e}; starting the snapshot empty");
            lpcache_accountant::Aggregates::default()
        }
    }
}

/// Current Unix time in seconds (DB row / meta stamping).
fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// A minimal current-thread tokio runtime for the optional `--db` sink
/// (libsql's API is async; the accountant itself stays synchronous).
fn db_runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("build db runtime: {e}"))
}

/// `retain --db TARGET [--days N | --before YYYY-MM-DD]`: prune
/// `request_records` rows older than the cutoff — retention for the
/// day-partitioned request log (the spool files are untouched).
fn cmd_retain(args: &[String]) -> Result<(), String> {
    let f = parse_flags(args)?;
    let Some(spec) = f.db.as_deref() else {
        return Err(format!("--db TARGET is required\n{USAGE}"));
    };
    let cutoff = match (f.retain_days, f.retain_before.as_deref()) {
        (Some(n), None) => {
            let today = lpcache_accountant::utc_day(now_unix() as u64);
            lpcache_accountant::day_minus_days(&today, n.saturating_sub(1))?
        }
        (None, Some(b)) => {
            if !lpcache_accountant::valid_calendar_day(b) {
                return Err(format!("--before: not a real YYYY-MM-DD day {b:?}\n{USAGE}"));
            }
            b.to_string()
        }
        _ => {
            return Err(format!(
                "retain needs exactly one of --days N / --before YYYY-MM-DD\n{USAGE}"
            ))
        }
    };
    let rt = db_runtime()?;
    let db = rt.block_on(lpcache_accountant::db::Db::open(spec, f.db_token.as_deref()))?;
    let pruned = rt.block_on(db.retain_request_records(&cutoff))?;
    println!("db: pruned {pruned} request record row(s) with day < {cutoff} -> {spec}");
    Ok(())
}

fn cmd_ingest(args: &[String]) -> Result<(), String> {
    let f = parse_flags(args)?;
    let spool = require_spool(&f)?;
    let out = out_path(&f, &spool);
    let state_path = state_path(&f, &spool);
    let mut state = lpcache_accountant::load_state(&state_path)?;
    let mut agg = load_prev_snapshot(&out);
    let mut rows = Vec::new();
    let stats = lpcache_accountant::consume_with_rows(&spool, &mut state, &mut agg, &mut rows)?;
    lpcache_accountant::save_state(&state_path, &state)?;
    lpcache_accountant::save_snapshot(&out, &agg)?;
    println!(
        "consumed {} records from {} files ({} bad lines, {} new bytes); snapshot -> {}",
        stats.records,
        stats.files,
        stats.bad_lines,
        stats.new_bytes,
        out.display()
    );
    if let Some(spec) = f.db.as_deref() {
        let rt = db_runtime()?;
        let db = rt.block_on(lpcache_accountant::db::Db::open(
            spec,
            f.db_token.as_deref(),
        ))?;
        rt.block_on(db.upsert_aggregates(&agg, now_unix()))?;
        rt.block_on(db.upsert_request_records(&rows))?;
        println!(
            "db: upserted {} model row(s) + {} day row(s) + {} request row(s) -> {spec}",
            agg.by_model.len(),
            agg.by_day.len(),
            rows.len()
        );
        if let Some(n) = f.retain_days {
            let cutoff = lpcache_accountant::day_minus_days(
                &lpcache_accountant::utc_day(now_unix() as u64),
                n.saturating_sub(1),
            )?;
            let pruned = rt.block_on(db.retain_request_records(&cutoff))?;
            println!("db: pruned {pruned} request record row(s) with day < {cutoff}");
        }
    }
    Ok(())
}

fn cmd_tail(args: &[String]) -> Result<(), String> {
    let f = parse_flags(args)?;
    let spool = require_spool(&f)?;
    let out = out_path(&f, &spool);
    let state_path = state_path(&f, &spool);
    let interval = f.interval.unwrap_or(5);
    if interval == 0 {
        return Err("--interval-secs must be >= 1".to_string());
    }
    let mut state = lpcache_accountant::load_state(&state_path)?;
    let mut agg = load_prev_snapshot(&out);
    println!(
        "tail: spool={} out={} interval={}s",
        spool.display(),
        out.display(),
        interval
    );
    // Optional SQLite/Turso sink: open once, reuse the connection across passes.
    let db_spec = f.db.clone();
    let db_token = f.db_token.clone();
    let mut db_rt = None;
    let mut db = None;
    if let Some(spec) = db_spec.as_deref() {
        let rt = db_runtime()?;
        let opened = rt.block_on(lpcache_accountant::db::Db::open(spec, db_token.as_deref()))?;
        println!("tail: db={spec}");
        db_rt = Some(rt);
        db = Some(opened);
    }
    let mut missing = 0u64;
    loop {
        let mut rows = Vec::new();
        match lpcache_accountant::consume_with_rows(&spool, &mut state, &mut agg, &mut rows) {
            Ok(stats) => {
                missing = 0;
                if stats.records > 0 || stats.bad_lines > 0 {
                    println!(
                        "consumed {} records ({} bad lines); snapshot -> {}",
                        stats.records,
                        stats.bad_lines,
                        out.display()
                    );
                }
                if let Err(e) = lpcache_accountant::save_state(&state_path, &state) {
                    eprintln!("lpcache-accountant: {e}");
                }
                if let Err(e) = lpcache_accountant::save_snapshot(&out, &agg) {
                    eprintln!("lpcache-accountant: {e}");
                }
                if let (Some(rt), Some(db)) = (db_rt.as_mut(), db.as_mut()) {
                    if let Err(e) = rt.block_on(db.upsert_aggregates(&agg, now_unix())) {
                        eprintln!("lpcache-accountant: db: {e}");
                    }
                    if let Err(e) = rt.block_on(db.upsert_request_records(&rows)) {
                        eprintln!("lpcache-accountant: db: {e}");
                    }
                    if let Some(n) = f.retain_days
                        && let Ok(cutoff) = lpcache_accountant::day_minus_days(
                            &lpcache_accountant::utc_day(now_unix() as u64),
                            n.saturating_sub(1),
                        )
                    {
                        match rt.block_on(db.retain_request_records(&cutoff)) {
                            Ok(0) => {}
                            Ok(pruned) => println!(
                                "tail: pruned {pruned} request record row(s) with day < {cutoff}"
                            ),
                            Err(e) => eprintln!("lpcache-accountant: db: {e}"),
                        }
                    }
                }
            }
            // The spool dir may not exist yet (the proxy has not started):
            // warn (throttled) and keep polling.
            Err(e) => {
                missing += 1;
                if missing == 1 || missing.is_multiple_of(60) {
                    eprintln!("lpcache-accountant: {e}");
                }
            }
        }
        std::thread::sleep(Duration::from_secs(interval));
    }
}

fn cmd_report(args: &[String]) -> Result<(), String> {
    let f = parse_flags(args)?;
    let spool = require_spool(&f)?;
    let format = f.format.clone().unwrap_or_else(|| "json".to_string());
    let since = f.since.clone();
    if let Some(s) = &since
        && !lpcache_accountant::valid_day(s)
    {
        return Err(format!("--since must be YYYY-MM-DD, got {s:?}"));
    }
    let agg = lpcache_accountant::report(&spool, since.as_deref())?;
    let text = match format.as_str() {
        "json" => lpcache_accountant::to_json(&agg)?,
        "csv" => lpcache_accountant::to_csv(&agg),
        "markdown" => lpcache_accountant::to_markdown(&agg),
        other => return Err(format!("unknown --format {other:?} (json|csv|markdown)")),
    };
    match f.out {
        Some(out) => {
            let out = PathBuf::from(out);
            if let Some(parent) = out.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("create {}: {e}", parent.display()))?;
            }
            std::fs::write(&out, text).map_err(|e| format!("write {}: {e}", out.display()))?;
            println!("report -> {}", out.display());
        }
        None => println!("{text}"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_flags_forms() {
        // `--flag value` and `--flag=value` both work.
        let f = parse_flags(&[
            "--spool".to_string(),
            "/var/spool".to_string(),
            "--interval-secs=3".to_string(),
            "--format".to_string(),
            "csv".to_string(),
        ])
        .expect("parse");
        assert_eq!(f.spool.as_deref(), Some("/var/spool"));
        assert_eq!(f.interval, Some(3));
        assert_eq!(f.format.as_deref(), Some("csv"));
        // A missing value is an error.
        assert!(parse_flags(&["--spool".to_string()]).is_err());
        // Unknown options are an error.
        assert!(parse_flags(&["--nope".to_string(), "1".to_string()]).is_err());
        // Invalid interval numbers are an error.
        assert!(parse_flags(&["--interval-secs".to_string(), "abc".to_string()]).is_err());
    }

    #[test]
    fn db_flags_parse() {
        let f = parse_flags(&[
            "--spool".to_string(),
            "/var/spool".to_string(),
            "--db".to_string(),
            "/var/acct.db".to_string(),
            "--db-token=tok".to_string(),
        ])
        .expect("parse");
        assert_eq!(f.db.as_deref(), Some("/var/acct.db"));
        assert_eq!(f.db_token.as_deref(), Some("tok"));
        // No --db -> off (default).
        let f = parse_flags(&["--spool".to_string(), "/var/spool".to_string()]).expect("parse");
        assert_eq!(f.db, None);
        assert_eq!(f.db_token, None);
    }

    #[test]
    fn default_paths_under_spool() {
        let f = Flags::default();
        let spool = Path::new("/var/spool");
        assert_eq!(out_path(&f, spool), Path::new("/var/spool/aggregate.json"));
        assert_eq!(
            state_path(&f, spool),
            Path::new("/var/spool/.accountant-state.json")
        );
    }
}
