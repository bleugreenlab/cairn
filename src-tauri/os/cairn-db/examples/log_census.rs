//! Byte attribution of the MVCC logical log (cairn/8726): which tables, rows,
//! columns and transaction shapes wrote `cairn.db-log`.
//!
//! Reads the sidecar as plain bytes (`O_RDONLY`), never opens the database,
//! takes no lock and writes nothing beside it. `storage::log_census` is the
//! decoder; docs/database.md "Which tables write the log" is the procedure,
//! and `scripts/db-log-census.ts` (`bun run db:log-census`) the usual entry.
//!
//!   decode --log <file> [--schema <rows.json>]... [--schema-stdin] [--out <report.json>]
//!       decode a saved copy of a sidecar once
//!   follow --log <live sidecar> --duration <s> [--poll-ms 250] [--schema <rows.json>]...
//!          [--schema-stdin] [--out <report.json>]
//!       follow the live sidecar across folds for <s> seconds
//!
//! A schema file is a JSON array of `[type, name, tbl_name, rootpage]` rows
//! from `sqlite_schema`, oldest first. `--schema-stdin` reads one more
//! snapshot from stdin once decoding ends, so objects created during a
//! follow resolve: the wrapper sends it after the window closes.
//! The report is JSON, on stdout unless `--out` is given.

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cairn_db::storage::log_census::{
    attribute, FollowResult, Interval, LogFollower, SchemaMap, SchemaRow,
};
use serde_json::json;

/// Rowids reported per table.
const TOP_ROWS: usize = 10;
/// Tables reported per interval.
const INTERVAL_TABLES: usize = 10;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct Args {
    mode: String,
    log: PathBuf,
    schemas: Vec<PathBuf>,
    schema_stdin: bool,
    duration: Option<Duration>,
    poll: Duration,
    out: Option<PathBuf>,
}

fn usage() -> String {
    "usage: log_census decode|follow --log <file> [--duration <s>] [--poll-ms <ms>] \
     [--schema <rows.json>]... [--schema-stdin] [--out <report.json>] (see the module docs)"
        .to_string()
}

fn parse_args() -> Result<Args, String> {
    let mut argv = std::env::args().skip(1);
    let mode = argv.next().ok_or_else(usage)?;
    if mode != "decode" && mode != "follow" {
        return Err(usage());
    }
    let mut args = Args {
        mode,
        log: PathBuf::new(),
        schemas: Vec::new(),
        schema_stdin: false,
        duration: None,
        poll: Duration::from_millis(250),
        out: None,
    };
    while let Some(flag) = argv.next() {
        if flag == "--schema-stdin" {
            args.schema_stdin = true;
            continue;
        }
        let value = argv.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let number = || {
            value
                .parse::<f64>()
                .map_err(|_| format!("{flag} takes a number, got {value:?}"))
        };
        match flag.as_str() {
            "--log" => args.log = PathBuf::from(&value),
            "--schema" => args.schemas.push(PathBuf::from(&value)),
            "--duration" => args.duration = Some(Duration::from_secs_f64(number()?)),
            "--poll-ms" => args.poll = Duration::from_secs_f64(number()? / 1000.0),
            "--out" => args.out = Some(PathBuf::from(&value)),
            other => return Err(format!("unknown flag {other}; {}", usage())),
        }
    }
    if args.log.as_os_str().is_empty() {
        return Err(format!("--log is required; {}", usage()));
    }
    if args.mode == "follow" && args.duration.is_none() {
        return Err("follow needs --duration <seconds>".into());
    }
    Ok(args)
}

fn read_schema(text: &str, from: &str) -> Result<Vec<SchemaRow>, String> {
    serde_json::from_str(text).map_err(|e| {
        format!("{from}: expected a JSON array of [type, name, tbl_name, rootpage] rows: {e}")
    })
}

/// An interval with its object ids rolled up to table names.
fn interval_json(interval: &Interval, schema: &SchemaMap) -> serde_json::Value {
    let mut tables: std::collections::BTreeMap<String, u64> = Default::default();
    for (id, bytes) in &interval.object_bytes {
        let owner = schema
            .resolve(*id)
            .map_or_else(|| format!("unmapped({id})"), |r| r.owner);
        *tables.entry(owner).or_default() += bytes;
    }
    let mut tables: Vec<(String, u64)> = tables.into_iter().collect();
    tables.sort_by_key(|t| std::cmp::Reverse(t.1));
    tables.truncate(INTERVAL_TABLES);
    json!({
        "salt": interval.salt,
        "opened_in_window": interval.opened_in_window,
        "closed_by_fold": interval.closed_by_fold,
        "complete": interval.opened_in_window && interval.closed_by_fold,
        "opened_ms": interval.opened_ms,
        "closed_ms": interval.closed_ms,
        "bytes_decoded": interval.bytes_decoded,
        "last_len_seen": interval.last_len_seen,
        "frames": interval.frames,
        "retracted_frames": interval.retracted_frames,
        "tables": tables.iter().map(|(t, b)| json!({"table": t, "bytes": b})).collect::<Vec<_>>(),
    })
}

fn run(args: Args) -> Result<(), String> {
    let mut file =
        std::fs::File::open(&args.log).map_err(|e| format!("open {}: {e}", args.log.display()))?;
    let started_ms = now_ms();
    let started = Instant::now();
    if args.mode == "decode" {
        let result = LogFollower::decode_copy(&mut file, started_ms)
            .map_err(|e| format!("{}: {e}", args.log.display()))?;
        return report(&args, started_ms, 1, result);
    }
    let mut follower = LogFollower::new(started_ms);
    let mut polls = 0u64;
    let mut last_progress = Instant::now();
    loop {
        follower
            .poll(&mut file, now_ms())
            .map_err(|e| format!("{}: {e}", args.log.display()))?;
        polls += 1;
        let duration = args.duration.expect("follow requires --duration");
        if started.elapsed() >= duration {
            break;
        }
        if last_progress.elapsed() >= Duration::from_secs(30) {
            last_progress = Instant::now();
            let decoded: u64 = follower.intervals().iter().map(|i| i.bytes_decoded).sum();
            eprintln!(
                "log_census: {:.0}s, {} folds seen, {:.0} MiB decoded in closed intervals",
                started.elapsed().as_secs_f64(),
                follower.intervals().len(),
                decoded as f64 / 1_048_576.0
            );
        }
        std::thread::sleep(args.poll.min(duration.saturating_sub(started.elapsed())));
    }
    let result = follower.finish(now_ms());
    report(&args, started_ms, polls, result)
}

fn report(args: &Args, started_ms: u64, polls: u64, result: FollowResult) -> Result<(), String> {
    let ended_ms = now_ms();
    let mut snapshots = Vec::new();
    for path in &args.schemas {
        let text =
            std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        snapshots.push(read_schema(&text, &path.display().to_string())?);
    }
    if args.schema_stdin {
        let text = std::io::read_to_string(std::io::stdin())
            .map_err(|e| format!("read schema from stdin: {e}"))?;
        snapshots.push(read_schema(&text, "stdin")?);
    }
    if snapshots.is_empty() {
        eprintln!("log_census: no schema given; every object is reported as unmapped(<id>)");
    }
    let schema = SchemaMap::new(snapshots);

    let report = json!({
        "mode": args.mode,
        "log": args.log.display().to_string(),
        "started_ms": started_ms,
        "ended_ms": ended_ms,
        "polls": polls,
        "poll_ms": args.poll.as_millis() as u64,
        "intervals": result.intervals.iter().map(|i| interval_json(i, &schema)).collect::<Vec<_>>(),
        "tail_bytes": result.tail_bytes,
        "tail": format!("{:?}", result.tail),
        "attribution": attribute(&result.total, &schema, TOP_ROWS),
    });
    let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    match &args.out {
        Some(path) => {
            std::fs::write(path, text).map_err(|e| format!("write {}: {e}", path.display()))?
        }
        None => println!("{text}"),
    }
    Ok(())
}

fn main() {
    if let Err(error) = parse_args().and_then(run) {
        eprintln!("log_census: {error}");
        std::process::exit(1);
    }
}
