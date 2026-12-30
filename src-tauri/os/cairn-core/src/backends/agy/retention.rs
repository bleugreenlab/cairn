use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::io::{Error, ErrorKind, Result as IoResult};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cairn_core_base::storage::LocalDb;
use cairn_domain::conversation_retention::{verdict, Tally, Verdict};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

use crate::backends::conversation_retention::{by_reason, facts_across, mib};

pub const PASS_BUDGET: Duration = Duration::from_secs(5 * 60);

// WHY: a session start waits for the command in progress before it looks for its conversation.
pub const CLEAN_TIMEOUT: Duration = Duration::from_secs(10);

pub const BATCH: usize = 50;

const REFUSAL_SAMPLES: usize = 3;

const MESSAGE_CHARS: usize = 200;

type Stamp = (PathBuf, u64, Option<SystemTime>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conversation {
    pub id: String,
    pub bytes: u64,
    pub last_written: i64,
    database: Vec<Stamp>,
}

pub struct Pass<'a> {
    pub dbs: &'a [Arc<LocalDb>],
    pub agy: &'a str,
    pub home: &'a Path,
    pub isolated: bool,
    pub now: i64,
    pub budget: Duration,
    pub clean_timeout: Duration,
    pub deletions: &'a RwLock<()>,
    pub in_use: &'a (dyn Fn() -> HashSet<String> + Send + Sync),
    pub lease: &'a (dyn Fn() -> Result<Option<OwnedRwLockReadGuard<()>>, String> + Send + Sync),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stop {
    Budget,
    Record(String),
    HomeBusy(String),
    Agy(String),
}

#[derive(Debug, Default)]
pub struct Report {
    pub scanned: Tally,
    pub kept: BTreeMap<&'static str, Tally>,
    pub deletable: BTreeMap<String, Tally>,
    pub deleted: Tally,
    pub live_again: usize,
    pub in_use: usize,
    pub changed_since_scan: usize,
    pub held: usize,
    pub refused: usize,
    pub refusal_samples: Vec<String>,
    pub remaining: usize,
    pub stopped: Option<Stop>,
    pub elapsed: Duration,
}

impl Report {
    pub fn retry_soon(&self) -> bool {
        matches!(self.stopped, Some(Stop::Budget | Stop::HomeBusy(_)))
    }

    fn refuse(&mut self, id: &str, message: &str) {
        self.refused += 1;
        if self.refusal_samples.len() < REFUSAL_SAMPLES {
            self.refusal_samples.push(format!("{id}: {message}"));
        }
    }
}

fn state_dir(home: &Path) -> PathBuf {
    home.join(".gemini").join("antigravity-cli")
}

pub fn conversation_database(home: &Path, id: &str) -> PathBuf {
    state_dir(home)
        .join("conversations")
        .join(format!("{id}.db"))
}

fn sidecar(home: &Path, id: &str, suffix: &str) -> PathBuf {
    state_dir(home)
        .join("conversations")
        .join(format!("{id}.db{suffix}"))
}

fn brain_dir(home: &Path, id: &str) -> PathBuf {
    state_dir(home).join("brain").join(id)
}

fn real_dir(path: &Path) -> IoResult<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(Error::other(format!("{} is not a folder", path.display()))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn state_folder(home: &Path, name: &str) -> IoResult<Option<PathBuf>> {
    let mut path = home.to_path_buf();
    if !real_dir(&path)? {
        return Ok(None);
    }
    for part in [".gemini", "antigravity-cli", name] {
        path.push(part);
        if !real_dir(&path)? {
            return Ok(None);
        }
    }
    Ok(Some(path))
}

fn conversation_id(name: &str) -> Option<&str> {
    let id = uuid::Uuid::parse_str(name).ok()?;
    (id.to_string() == name).then_some(name)
}

fn stamp(path: PathBuf) -> IoResult<Option<Stamp>> {
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => Ok(Some((path, metadata.len(), metadata.modified().ok()))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

// WHY: starting agy creates `-shm` files beside conversations it does not open, so only the
// database and a write-ahead log that holds something say when a conversation was written.
fn database_stamps(home: &Path, id: &str) -> IoResult<Vec<Stamp>> {
    Ok(stamp(conversation_database(home, id))?
        .into_iter()
        .chain(stamp(sidecar(home, id, "-wal"))?.filter(|(_, bytes, _)| *bytes > 0))
        .collect())
}

fn unix_secs(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64)
}

fn tree_bytes(path: &Path) -> u64 {
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    if !metadata.is_dir() {
        return metadata.len();
    }
    std::fs::read_dir(path).map_or(0, |children| {
        children
            .flatten()
            .map(|child| tree_bytes(&child.path()))
            .sum()
    })
}

pub fn scan(home: &Path) -> IoResult<Vec<Conversation>> {
    let mut ids = BTreeSet::new();
    if let Some(conversations) = state_folder(home, "conversations")? {
        for entry in std::fs::read_dir(conversations)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((stem, "db" | "db-wal" | "db-shm")) =
                name.to_str().and_then(|name| name.split_once('.'))
            else {
                continue;
            };
            if entry.file_type()?.is_file() {
                ids.extend(conversation_id(stem).map(str::to_string));
            }
        }
    }
    if let Some(brain) = state_folder(home, "brain")? {
        for entry in std::fs::read_dir(brain)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                ids.extend(
                    entry
                        .file_name()
                        .to_str()
                        .and_then(conversation_id)
                        .map(str::to_string),
                );
            }
        }
    }
    ids.into_iter()
        .map(|id| {
            let database = database_stamps(home, &id)?;
            let brain = brain_dir(home, &id);
            let last_written = database
                .iter()
                .filter_map(|(_, _, modified)| *modified)
                .max()
                .or_else(|| std::fs::symlink_metadata(&brain).ok()?.modified().ok())
                .map_or(0, unix_secs);
            let bytes = ["", "-wal", "-shm"]
                .iter()
                .map(|suffix| tree_bytes(&sidecar(home, &id, suffix)))
                .sum::<u64>()
                + tree_bytes(&brain);
            Ok(Conversation {
                id,
                bytes,
                last_written,
                database,
            })
        })
        .collect()
}

enum Clean {
    Done,
    Failed(String),
}

async fn clean(pass: &Pass<'_>, ids: &[&str]) -> Result<Clean, Stop> {
    let mut args = vec!["conversations", "clean", "--yes"];
    args.extend(ids);
    let command = super::agy_command(pass.agy, pass.home, &args, pass.isolated).output();
    match tokio::time::timeout(pass.clean_timeout, command).await {
        Err(_) => Ok(Clean::Failed(format!(
            "agy did not finish within {}s",
            pass.clean_timeout.as_secs_f64()
        ))),
        Ok(Err(error)) => Err(Stop::Agy(format!("agy could not run: {error}"))),
        Ok(Ok(output)) if output.status.success() => Ok(Clean::Done),
        Ok(Ok(output)) => {
            let text = [output.stderr, output.stdout]
                .iter()
                .map(|bytes| String::from_utf8_lossy(bytes).trim().to_string())
                .find(|text| !text.is_empty())
                .unwrap_or_else(|| output.status.to_string());
            Ok(Clean::Failed(text.chars().take(MESSAGE_CHARS).collect()))
        }
    }
}

fn remove_leftovers(home: &Path, id: &str) -> IoResult<()> {
    let absent_is_fine = |result: IoResult<()>| match result {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    };
    for suffix in ["-wal", "-shm"] {
        absent_is_fine(std::fs::remove_file(sidecar(home, id, suffix)))?;
    }
    if state_folder(home, "brain")?.is_some() {
        let brain = brain_dir(home, id);
        if real_dir(&brain)? {
            absent_is_fine(std::fs::remove_dir_all(brain))?;
        }
    }
    Ok(())
}

async fn attempt(
    pass: &Pass<'_>,
    batch: &[Conversation],
    report: &mut Report,
) -> Result<Vec<Conversation>, Stop> {
    let _lease = (pass.lease)().map_err(Stop::HomeBusy)?;
    let deletions = pass.deletions.write().await;
    let ids: Vec<String> = batch.iter().map(|one| one.id.clone()).collect();
    let facts = facts_across(pass.dbs, &ids).await.map_err(Stop::Record)?;
    let in_use = (pass.in_use)();
    let mut ready = Vec::new();
    for one in batch {
        let sessions = facts.get(&one.id).map_or(&[][..], Vec::as_slice);
        if in_use.contains(&one.id) {
            report.in_use += 1;
        } else if matches!(
            verdict(sessions, one.last_written, pass.now),
            Verdict::Keep(_)
        ) {
            report.live_again += 1;
        } else if !database_stamps(pass.home, &one.id).is_ok_and(|now| now == one.database) {
            report.changed_since_scan += 1;
        } else {
            ready.push(one);
        }
    }
    let exists = |one: &Conversation| conversation_database(pass.home, &one.id).exists();
    let listed: Vec<&str> = ready
        .iter()
        .filter(|one| exists(one))
        .map(|one| one.id.as_str())
        .collect();
    let outcome = if listed.is_empty() {
        Clean::Done
    } else {
        clean(pass, &listed).await?
    };
    drop(deletions);

    let mut failed = Vec::new();
    for one in ready {
        if exists(one) {
            match &outcome {
                Clean::Done => report.held += 1,
                Clean::Failed(message) if listed.len() == 1 => report.refuse(&one.id, message),
                Clean::Failed(_) => failed.push(one.clone()),
            }
            continue;
        }
        let (home, id) = (pass.home.to_path_buf(), one.id.clone());
        let removed = tokio::task::spawn_blocking(move || remove_leftovers(&home, &id)).await;
        match removed {
            Ok(Ok(())) => report.deleted.add(one.bytes),
            Ok(Err(error)) => report.refuse(&one.id, &format!("its files stayed: {error}")),
            Err(error) => report.refuse(&one.id, &format!("its removal ended early: {error}")),
        }
    }
    Ok(failed)
}

pub async fn run(pass: &Pass<'_>, scanned: Vec<Conversation>) -> Report {
    let started = Instant::now();
    let mut report = Report::default();
    for one in &scanned {
        report.scanned.add(one.bytes);
    }
    let ids: Vec<String> = scanned.iter().map(|one| one.id.clone()).collect();
    let facts = match facts_across(pass.dbs, &ids).await {
        Ok(facts) => facts,
        Err(error) => {
            report.stopped = Some(Stop::Record(error));
            return report;
        }
    };
    let mut candidates = Vec::new();
    for one in scanned {
        let sessions = facts.get(&one.id).map_or(&[][..], Vec::as_slice);
        match verdict(sessions, one.last_written, pass.now) {
            Verdict::Keep(keep) => report.kept.entry(keep.as_str()).or_default().add(one.bytes),
            Verdict::Delete(reason) => {
                report
                    .deletable
                    .entry(reason.label())
                    .or_default()
                    .add(one.bytes);
                candidates.push(one);
            }
        }
    }
    candidates.sort_by(|a, b| (b.bytes, &a.id).cmp(&(a.bytes, &b.id)));

    // WHY: agy refuses a whole command over one id it does not know, so a failed batch is
    // halved until the ids it refuses stand alone.
    let mut queue: VecDeque<Vec<Conversation>> =
        candidates.chunks(BATCH).map(<[_]>::to_vec).collect();
    while let Some(batch) = queue.pop_front() {
        if started.elapsed() >= pass.budget {
            queue.push_front(batch);
            report.stopped = Some(Stop::Budget);
            break;
        }
        match attempt(pass, &batch, &mut report).await {
            Ok(failed) if failed.is_empty() => {}
            Ok(failed) => {
                let (first, second) = failed.split_at(failed.len().div_ceil(2));
                for half in [second, first] {
                    if !half.is_empty() {
                        queue.push_front(half.to_vec());
                    }
                }
            }
            Err(stop) => {
                queue.push_front(batch);
                report.stopped = Some(stop);
                break;
            }
        }
    }
    report.remaining = queue.iter().map(Vec::len).sum();
    report.elapsed = started.elapsed();
    report
}

pub fn prune_logs(home: &Path, max_age: Duration, now: SystemTime) -> IoResult<Tally> {
    let mut pruned = Tally::default();
    let Some(logs) = state_folder(home, "log")? else {
        return Ok(pruned);
    };
    let current = std::fs::read_link(state_dir(home).join("cli.log")).ok();
    let current = current.as_deref().and_then(Path::file_name);
    for entry in std::fs::read_dir(logs)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        let old = metadata
            .modified()
            .ok()
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| age > max_age);
        if metadata.is_file() && old && Some(entry.file_name().as_os_str()) != current {
            std::fs::remove_file(entry.path())?;
            pruned.add(metadata.len());
        }
    }
    Ok(pruned)
}

pub fn summary(home: &str, report: &Report, logs: Tally) -> String {
    let deletable: Tally = report.deletable.values().copied().sum();
    format!(
        "Antigravity conversation retention ({home}): {} conversations ({}) scanned; kept {}; \
         {} deletable ({}): {}; deleted {} ({}), live again {}, in use {}, written since the scan {}, \
         held by agy {}, refused {}, not reached {}; {} old logs deleted ({}); in {:.1}s",
        report.scanned.count,
        mib(report.scanned.bytes),
        by_reason(&report.kept),
        deletable.count,
        mib(deletable.bytes),
        by_reason(&report.deletable),
        report.deleted.count,
        mib(report.deleted.bytes),
        report.live_again,
        report.in_use,
        report.changed_since_scan,
        report.held,
        report.refused,
        report.remaining,
        logs.count,
        mib(logs.bytes),
        report.elapsed.as_secs_f64(),
    )
}

pub(crate) fn log_report(home: &str, report: &Report, logs: Tally) {
    let mut line = summary(home, report, logs);
    if report.refused > 0 {
        line.push_str(&format!("; refusals: {:?}", report.refusal_samples));
    }
    match &report.stopped {
        None => log::info!("{line}"),
        Some(Stop::Budget) => {
            log::info!("{line}; budget spent, the rest follows in the next pass")
        }
        Some(Stop::HomeBusy(reason)) => {
            log::info!("{line}; stopped, the home is not available now: {reason}")
        }
        Some(Stop::Record(reason)) => {
            log::warn!("{line}; stopped: Cairn's session record could not be read: {reason}")
        }
        Some(Stop::Agy(reason)) => log::warn!("{line}; stopped: {reason}"),
    }
}
