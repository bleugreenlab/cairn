use crate::wire::codex_app_server::errors::{
    is_held_thread_error, is_missing_thread_error, json_rpc_error_message,
};
use cairn_domain::conversation_retention::{verdict, SessionFacts, Tally, Verdict};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_CONSECUTIVE_REFUSALS: usize = 10;

const REFUSAL_SAMPLES: usize = 3;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const ARCHIVED_SESSIONS: &str = "archived_sessions";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutFile {
    pub path: PathBuf,
    pub bytes: u64,
    pub modified: Option<SystemTime>,
}

impl RolloutFile {
    fn read(path: PathBuf) -> std::io::Result<Self> {
        let metadata = std::fs::metadata(&path)?;
        Ok(Self {
            path,
            bytes: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }

    fn unchanged(&self) -> bool {
        Self::read(self.path.clone()).is_ok_and(|now| now == *self)
    }

    fn written_at(&self) -> i64 {
        self.modified
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |since| since.as_secs() as i64)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutThread {
    pub thread_id: String,
    pub files: Vec<RolloutFile>,
    pub bytes: u64,
    pub last_written: i64,
}

#[derive(Debug, Default)]
pub struct RolloutScan {
    pub home: PathBuf,
    pub threads: Vec<RolloutThread>,
    pub unattributed: Vec<RolloutFile>,
}

pub fn scan_threads(codex_home: &Path) -> std::io::Result<RolloutScan> {
    let mut threads: HashMap<String, RolloutThread> = HashMap::new();
    let mut unattributed = Vec::new();
    for path in rollout_paths(codex_home)? {
        let thread_id = session_thread_id(&path);
        let file = RolloutFile::read(path)?;
        let Some(thread_id) = thread_id else {
            unattributed.push(file);
            continue;
        };
        let thread = threads
            .entry(thread_id.clone())
            .or_insert_with(|| RolloutThread {
                thread_id,
                files: Vec::new(),
                bytes: 0,
                last_written: 0,
            });
        thread.bytes += file.bytes;
        thread.last_written = thread.last_written.max(file.written_at());
        thread.files.push(file);
    }
    Ok(RolloutScan {
        home: codex_home.to_path_buf(),
        threads: threads.into_values().collect(),
        unattributed,
    })
}

fn rollout_paths(codex_home: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let mut stack = vec![
        codex_home.join("sessions"),
        codex_home.join(ARCHIVED_SESSIONS),
    ];
    while let Some(directory) = stack.pop() {
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file() && is_rollout_file(&path) {
                paths.push(path);
            }
        }
    }
    Ok(paths)
}

// WHY: thread/delete removes every rollout its own rescan finds under the thread id, and a revert
// writes a new one at a new path.
struct RolloutCheck<'a> {
    plan: &'a RetentionPlan,
    new_owners: HashMap<PathBuf, String>,
}

impl<'a> RolloutCheck<'a> {
    fn new(plan: &'a RetentionPlan) -> Self {
        Self {
            plan,
            new_owners: HashMap::new(),
        }
    }

    fn unchanged(&mut self, thread: &RolloutThread) -> bool {
        let Ok(current) = rollout_paths(&self.plan.home) else {
            return false;
        };
        for path in current {
            if self.plan.scanned_paths.contains(&path) || self.new_owners.contains_key(&path) {
                continue;
            }
            let Some(owner) = session_thread_id(&path) else {
                return false;
            };
            self.new_owners.insert(path, owner);
        }
        !self
            .new_owners
            .values()
            .any(|owner| *owner == thread.thread_id)
            && thread
                .files
                .iter()
                .chain(&self.plan.unattributed)
                .all(RolloutFile::unchanged)
    }
}

fn is_rollout_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("rollout-") && name.ends_with(".jsonl"))
}

// WHY: a paginated thread's replacement rollout keeps the thread id in its header but gets a
// new rollout id in its file name.
fn session_thread_id(path: &Path) -> Option<String> {
    session_header(path)?
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn session_header(path: &Path) -> Option<Value> {
    let file = std::fs::File::open(path).ok()?;
    let mut first = String::new();
    BufReader::new(file).read_line(&mut first).ok()?;
    let mut record: Value = serde_json::from_str(first.trim()).ok()?;
    (record.get("type").and_then(Value::as_str) == Some("session_meta"))
        .then(|| record["payload"].take())
}

pub fn recorded_folder(rollout: &Path, thread_id: &str) -> Option<PathBuf> {
    let header = session_header(rollout)?;
    if header.get("id").and_then(Value::as_str) != Some(thread_id) {
        return None;
    }
    header.get("cwd").and_then(Value::as_str).map(PathBuf::from)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn record_thread_for_test(codex_home: &Path, thread_id: &str, folder: &str) -> PathBuf {
    let sessions = codex_home.join("sessions/2026/01/01");
    std::fs::create_dir_all(&sessions).unwrap();
    let header = json!({"type": "session_meta", "payload": {"id": thread_id, "cwd": folder}});
    let rollout = sessions.join(format!("rollout-{}.jsonl", uuid::Uuid::new_v4()));
    std::fs::write(&rollout, format!("{header}\n")).unwrap();
    rollout
}

#[derive(Debug, Default)]
pub struct RetentionPlan {
    pub candidates: Vec<RolloutThread>,
    pub kept: BTreeMap<&'static str, Tally>,
    pub deletable: BTreeMap<String, Tally>,
    pub scanned: Tally,
    pub now: i64,
    home: PathBuf,
    scanned_paths: HashSet<PathBuf>,
    unattributed: Vec<RolloutFile>,
}

pub fn plan_retention(
    scan: RolloutScan,
    facts: &HashMap<String, Vec<SessionFacts>>,
    now: i64,
) -> RetentionPlan {
    let scanned_paths = scan
        .threads
        .iter()
        .flat_map(|thread| &thread.files)
        .chain(&scan.unattributed)
        .map(|file| file.path.clone())
        .collect();
    let mut plan = RetentionPlan {
        now,
        home: scan.home,
        scanned_paths,
        unattributed: scan.unattributed,
        ..RetentionPlan::default()
    };
    for thread in scan.threads {
        plan.scanned.add(thread.bytes);
        let sessions = facts.get(&thread.thread_id).map_or(&[][..], Vec::as_slice);
        match verdict(sessions, thread.last_written, now) {
            Verdict::Keep(keep) => plan
                .kept
                .entry(keep.as_str())
                .or_default()
                .add(thread.bytes),
            Verdict::Delete(reason) => {
                plan.deletable
                    .entry(reason.label())
                    .or_default()
                    .add(thread.bytes);
                plan.candidates.push(thread);
            }
        }
    }
    // WHY: Codex rescans every rollout header per delete, so a delete costs the same at any size.
    plan.candidates
        .sort_by(|a, b| (b.bytes, &a.thread_id).cmp(&(a.bytes, &b.thread_id)));
    plan
}

#[derive(Debug)]
pub enum DeleteFailure {
    Refused(String),
    Server(String),
}

pub trait ThreadDeleter {
    fn delete(&mut self, thread_id: &str) -> Result<(), DeleteFailure>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionStop {
    Budget,
    Record(String),
    Refusals(usize),
    Server(String),
}

#[derive(Debug, Default)]
pub struct RetentionReport {
    pub scanned: Tally,
    pub kept: BTreeMap<&'static str, Tally>,
    pub deletable: BTreeMap<String, Tally>,
    pub deleted: usize,
    pub already_gone: usize,
    pub live_again: usize,
    pub changed_since_scan: usize,
    pub held: usize,
    pub refused: usize,
    pub refusal_samples: Vec<String>,
    pub reclaimed_bytes: u64,
    pub remaining: usize,
    pub stopped: Option<RetentionStop>,
    pub elapsed: Duration,
}

impl RetentionReport {
    fn planned(plan: &RetentionPlan) -> Self {
        Self {
            scanned: plan.scanned,
            kept: plan.kept.clone(),
            deletable: plan.deletable.clone(),
            remaining: plan.candidates.len(),
            ..Self::default()
        }
    }

    fn stopped(plan: &RetentionPlan, stop: RetentionStop) -> Self {
        Self {
            stopped: Some(stop),
            ..Self::planned(plan)
        }
    }
}

pub type FactsNow<'a> = dyn FnMut(&str) -> Result<Vec<SessionFacts>, String> + 'a;

pub fn execute_retention(
    plan: &RetentionPlan,
    facts_now: &mut FactsNow<'_>,
    deleter: &mut dyn ThreadDeleter,
    deadline: Instant,
) -> RetentionReport {
    let started = Instant::now();
    let mut report = RetentionReport::planned(plan);
    let mut consecutive_refusals = 0;
    let mut rollouts = RolloutCheck::new(plan);
    for thread in &plan.candidates {
        if Instant::now() >= deadline {
            report.stopped = Some(RetentionStop::Budget);
            break;
        }
        let facts = match facts_now(&thread.thread_id) {
            Ok(facts) => facts,
            Err(error) => {
                report.stopped = Some(RetentionStop::Record(error));
                break;
            }
        };
        if let Verdict::Keep(_) = verdict(&facts, thread.last_written, plan.now) {
            report.remaining -= 1;
            report.live_again += 1;
            continue;
        }
        if !rollouts.unchanged(thread) {
            report.remaining -= 1;
            report.changed_since_scan += 1;
            continue;
        }
        match deleter.delete(&thread.thread_id) {
            Ok(()) => {
                report.deleted += 1;
                consecutive_refusals = 0;
            }
            Err(DeleteFailure::Refused(message))
                if is_missing_thread_error(&message, &thread.thread_id) =>
            {
                report.already_gone += 1;
                consecutive_refusals = 0;
            }
            Err(DeleteFailure::Refused(message))
                if is_held_thread_error(&message, &thread.thread_id) =>
            {
                report.held += 1;
            }
            Err(DeleteFailure::Refused(message)) => {
                report.refused += 1;
                if report.refusal_samples.len() < REFUSAL_SAMPLES {
                    report
                        .refusal_samples
                        .push(format!("{}: {message}", thread.thread_id));
                }
                consecutive_refusals += 1;
            }
            Err(DeleteFailure::Server(message)) => {
                report.stopped = Some(RetentionStop::Server(message));
                break;
            }
        }
        report.remaining -= 1;
        if thread.files.iter().all(|file| !file.path.exists()) {
            report.reclaimed_bytes += thread.bytes;
        }
        if consecutive_refusals >= MAX_CONSECUTIVE_REFUSALS {
            report.stopped = Some(RetentionStop::Refusals(consecutive_refusals));
            break;
        }
    }
    report.elapsed = started.elapsed();
    report
}

pub fn prune_codex_home(
    codex_path: &str,
    plan: &RetentionPlan,
    facts_now: &mut FactsNow<'_>,
    budget: Duration,
) -> RetentionReport {
    let deadline = Instant::now() + budget;
    if plan.candidates.is_empty() {
        return RetentionReport::planned(plan);
    }
    // WHY: Codex 0.167's thread/delete fails every request while archived_sessions/ is absent,
    // and Cairn's home never archives.
    if let Err(error) = std::fs::create_dir_all(plan.home.join(ARCHIVED_SESSIONS)) {
        return RetentionReport::stopped(
            plan,
            RetentionStop::Server(format!(
                "could not create the Codex archive directory: {error}"
            )),
        );
    }
    match AppServerDeleter::start(codex_path, &plan.home) {
        Ok(mut deleter) => execute_retention(plan, facts_now, &mut deleter, deadline),
        Err(error) => RetentionReport::stopped(plan, RetentionStop::Server(error)),
    }
}

pub struct AppServerDeleter {
    child: std::process::Child,
    stdin: std::process::ChildStdin,
    lines: mpsc::Receiver<String>,
    next_id: i64,
}

impl AppServerDeleter {
    pub fn start(codex_path: &str, codex_home: &Path) -> Result<Self, String> {
        let mut child = super::models::codex_command(codex_path)?
            .arg("app-server")
            .env("CODEX_HOME", codex_home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| format!("could not start the Codex app-server: {error}"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or("the Codex app-server has no stdin")?;
        let stdout = child
            .stdout
            .take()
            .ok_or("the Codex app-server has no stdout")?;
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    return;
                }
            }
        });
        let mut deleter = Self {
            child,
            stdin,
            lines,
            next_id: 0,
        };
        deleter
            .request(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "cairn",
                        "title": "Cairn",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "capabilities": {"experimentalApi": true}
                }),
            )
            .map_err(|failure| match failure {
                DeleteFailure::Refused(message) | DeleteFailure::Server(message) => {
                    format!("the Codex app-server refused initialize: {message}")
                }
            })?;
        deleter
            .send(&json!({"jsonrpc": "2.0", "method": "initialized", "params": {}}))
            .map_err(|failure| match failure {
                DeleteFailure::Refused(message) | DeleteFailure::Server(message) => message,
            })?;
        Ok(deleter)
    }

    fn send(&mut self, message: &Value) -> Result<(), DeleteFailure> {
        writeln!(self.stdin, "{message}")
            .and_then(|()| self.stdin.flush())
            .map_err(|error| {
                DeleteFailure::Server(format!("the Codex app-server stopped reading: {error}"))
            })
    }

    fn request(&mut self, method: &str, params: Value) -> Result<Value, DeleteFailure> {
        self.next_id += 1;
        let id = self.next_id;
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))?;
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        loop {
            let wait = deadline.saturating_duration_since(Instant::now());
            let line = match self.lines.recv_timeout(wait) {
                Ok(line) => line,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(DeleteFailure::Server(format!(
                        "the Codex app-server did not answer {method} within {}s",
                        REQUEST_TIMEOUT.as_secs()
                    )))
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(DeleteFailure::Server(format!(
                        "the Codex app-server exited before answering {method}"
                    )))
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(line.trim()) else {
                continue;
            };
            if message.get("id").and_then(Value::as_i64) != Some(id) {
                continue;
            }
            return match message.get("error") {
                Some(error) => Err(DeleteFailure::Refused(json_rpc_error_message(
                    &error.to_string(),
                ))),
                None => Ok(message.get("result").cloned().unwrap_or(Value::Null)),
            };
        }
    }
}

impl ThreadDeleter for AppServerDeleter {
    fn delete(&mut self, thread_id: &str) -> Result<(), DeleteFailure> {
        self.request("thread/delete", json!({"threadId": thread_id}))
            .map(|_| ())
    }
}

impl Drop for AppServerDeleter {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 24 * 60 * 60;
    const NOW: i64 = 1_800_000_000;

    type Facts = HashMap<String, Vec<SessionFacts>>;

    fn session(status: &str, reason: Option<&str>) -> SessionFacts {
        SessionFacts {
            status: status.into(),
            terminal_reason: reason.map(str::to_string),
            reopenable: reason == Some("issue_merged"),
            closed_at: (status == "closed").then_some(NOW - 2 * DAY),
            has_live_run: false,
            has_unlaunched_child: false,
        }
    }

    fn rotated(threads: &[&str]) -> Facts {
        threads
            .iter()
            .map(|thread| {
                (
                    thread.to_string(),
                    vec![session("closed", Some("rotated_cache_expiry"))],
                )
            })
            .collect()
    }

    fn rollout(home: &Path, rollout_id: &str, thread_id: &str, age_days: i64) -> PathBuf {
        sized_rollout(home, rollout_id, thread_id, age_days, 0)
    }

    fn sized_rollout(
        home: &Path,
        rollout_id: &str,
        thread_id: &str,
        age_days: i64,
        padding: usize,
    ) -> PathBuf {
        let directory = home.join("sessions/2026/03/25");
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join(format!("rollout-2026-03-25T17-55-27-{rollout_id}.jsonl"));
        let header = json!({"type": "session_meta", "payload": {"id": thread_id}});
        std::fs::write(&path, format!("{header}\n{}\n", "x".repeat(padding))).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs((NOW - age_days * DAY) as u64))
            .unwrap();
        path
    }

    fn plan(home: &Path, facts: &Facts) -> RetentionPlan {
        plan_retention(scan_threads(home).unwrap(), facts, NOW)
    }

    fn ids(plan: &RetentionPlan) -> Vec<&str> {
        plan.candidates
            .iter()
            .map(|thread| thread.thread_id.as_str())
            .collect()
    }

    #[derive(Default)]
    struct FileDeleter {
        home: PathBuf,
        refuse: HashMap<String, &'static str>,
        asked: Vec<String>,
    }

    impl FileDeleter {
        fn new(home: &Path) -> Self {
            Self {
                home: home.to_path_buf(),
                ..Self::default()
            }
        }
    }

    impl ThreadDeleter for FileDeleter {
        fn delete(&mut self, thread_id: &str) -> Result<(), DeleteFailure> {
            self.asked.push(thread_id.to_string());
            if let Some(message) = self.refuse.get(thread_id) {
                return Err(DeleteFailure::Refused(
                    message.replace("{thread}", thread_id),
                ));
            }
            let files: Vec<_> = scan_threads(&self.home)
                .unwrap()
                .threads
                .into_iter()
                .filter(|thread| thread.thread_id == thread_id)
                .flat_map(|thread| thread.files)
                .collect();
            if files.is_empty() {
                return Err(DeleteFailure::Refused(format!(
                    "no rollout found for thread id {thread_id}"
                )));
            }
            for file in files {
                std::fs::remove_file(file.path).unwrap();
            }
            Ok(())
        }
    }

    const ACTIVE_WRITER: &str = "thread {thread} already has an active writer";
    const FORK_REFERENCE: &str =
        "cannot delete thread {thread}: forked history still references it";
    const UNEXPLAINED: &str = "failed to delete thread {thread}: disk I/O error";

    fn execute(plan: &RetentionPlan, facts: &Facts, deleter: &mut FileDeleter) -> RetentionReport {
        execute_retention(
            plan,
            &mut |thread| Ok(facts.get(thread).cloned().unwrap_or_default()),
            deleter,
            Instant::now() + Duration::from_secs(3600),
        )
    }

    #[test]
    fn a_scan_groups_rollouts_by_the_thread_their_header_names() {
        let home = tempfile::tempdir().unwrap();
        rollout(home.path(), "thread-a", "thread-a", 40);
        rollout(home.path(), "rollout-a2", "thread-a", 35);
        rollout(home.path(), "thread-b", "thread-b", 40);
        std::fs::write(
            home.path()
                .join("sessions/2026/03/25/rollout-2026-03-25T00-00-00-unreadable.jsonl"),
            "{not json}\n",
        )
        .unwrap();
        std::fs::write(home.path().join("sessions/2026/03/25/notes.txt"), "x").unwrap();

        let scan = scan_threads(home.path()).unwrap();
        assert_eq!(scan.unattributed.len(), 1);
        let mut threads = scan.threads;
        threads.sort_by(|a, b| a.thread_id.cmp(&b.thread_id));
        assert_eq!(threads.len(), 2);
        assert_eq!(threads[0].thread_id, "thread-a");
        assert_eq!(threads[0].files.len(), 2);
        assert_eq!(threads[0].last_written, NOW - 35 * DAY);
        assert_eq!(threads[1].thread_id, "thread-b");
        assert!(threads.iter().all(|thread| thread.bytes > 0));
    }

    #[test]
    fn a_plan_judges_each_thread_by_its_sessions_and_reports_every_reason() {
        let home = tempfile::tempdir().unwrap();
        for thread in ["idle-open", "merged", "rotated", "shared"] {
            rollout(home.path(), thread, thread, 90);
        }
        rollout(home.path(), "call-old", "call-old", 8);
        rollout(home.path(), "call-new", "call-new", 6);
        let mut facts = rotated(&["rotated", "shared"]);
        facts.insert("idle-open".into(), vec![session("open", None)]);
        facts.insert(
            "merged".into(),
            vec![session("closed", Some("issue_merged"))],
        );
        facts.get_mut("shared").unwrap().push(session("open", None));

        let plan = plan(home.path(), &facts);
        let mut deletable = ids(&plan);
        deletable.sort();
        assert_eq!(deletable, ["call-old", "merged", "rotated"]);
        assert_eq!(
            plan.kept
                .iter()
                .map(|(why, tally)| (*why, tally.count))
                .collect::<Vec<_>>(),
            [("open", 2), ("recent_orphan", 1)]
        );
        assert_eq!(
            plan.deletable.keys().collect::<Vec<_>>(),
            ["issue_merged", "orphan", "rotated_cache_expiry"]
        );
        assert_eq!(plan.scanned.count, 6);
    }

    #[test]
    fn the_largest_threads_go_first() {
        let home = tempfile::tempdir().unwrap();
        sized_rollout(home.path(), "small", "small", 90, 10);
        sized_rollout(home.path(), "large", "large", 10, 1000);
        sized_rollout(home.path(), "middle", "middle", 50, 100);
        let plan = plan(home.path(), &rotated(&["small", "large", "middle"]));
        assert_eq!(ids(&plan), ["large", "middle", "small"]);
    }

    #[test]
    fn a_pass_removes_every_rollout_of_a_finished_thread_and_is_idempotent() {
        let home = tempfile::tempdir().unwrap();
        let old = rollout(home.path(), "finished", "finished", 2);
        let replacement = rollout(home.path(), "finished-2", "finished", 1);
        let open = rollout(home.path(), "open", "open", 60);
        let mut facts = rotated(&["finished"]);
        facts.insert("open".into(), vec![session("open", None)]);
        let bytes =
            std::fs::metadata(&old).unwrap().len() + std::fs::metadata(&replacement).unwrap().len();

        let mut deleter = FileDeleter::new(home.path());
        let report = execute(&plan(home.path(), &facts), &facts, &mut deleter);
        assert_eq!(deleter.asked, ["finished"]);
        assert_eq!((report.deleted, report.remaining), (1, 0));
        assert_eq!(report.reclaimed_bytes, bytes);
        assert!(!old.exists() && !replacement.exists() && open.exists());

        let again = plan(home.path(), &facts);
        assert!(again.candidates.is_empty());
    }

    #[test]
    fn a_thread_live_again_or_written_since_the_scan_is_kept() {
        let home = tempfile::tempdir().unwrap();
        let reopened = rollout(home.path(), "reopened", "reopened", 60);
        let written = rollout(home.path(), "written", "written", 60);
        let finished = rollout(home.path(), "finished", "finished", 60);
        let mut facts = rotated(&["reopened", "written", "finished"]);
        let plan = plan(home.path(), &facts);
        assert_eq!(plan.candidates.len(), 3);

        facts.get_mut("reopened").unwrap()[0].has_unlaunched_child = true;
        std::fs::OpenOptions::new()
            .append(true)
            .open(&written)
            .unwrap()
            .write_all(b"another turn\n")
            .unwrap();
        let mut deleter = FileDeleter::new(home.path());
        let report = execute(&plan, &facts, &mut deleter);
        assert_eq!(deleter.asked, ["finished"]);
        assert_eq!(
            (
                report.deleted,
                report.live_again,
                report.changed_since_scan,
                report.remaining
            ),
            (1, 1, 1, 0)
        );
        assert!(reopened.exists() && written.exists() && !finished.exists());
    }

    #[test]
    fn a_record_that_cannot_be_read_stops_the_pass_before_the_delete() {
        let home = tempfile::tempdir().unwrap();
        let kept = rollout(home.path(), "finished", "finished", 60);
        let plan = plan(home.path(), &rotated(&["finished"]));
        let mut deleter = FileDeleter::new(home.path());
        let report = execute_retention(
            &plan,
            &mut |_| Err("database is locked".into()),
            &mut deleter,
            Instant::now() + Duration::from_secs(3600),
        );
        assert_eq!(
            report.stopped,
            Some(RetentionStop::Record("database is locked".into()))
        );
        assert_eq!((report.deleted, report.remaining), (0, 1));
        assert!(deleter.asked.is_empty() && kept.exists());
    }

    #[test]
    fn a_thread_codex_already_lacks_counts_as_gone_not_refused() {
        let report = refusing(1, |_| "no rollout found for thread id {thread}");
        assert_eq!((report.already_gone, report.refused), (1, 0));
    }

    fn after_the_scan(change: impl FnOnce(&Path)) -> (tempfile::TempDir, RetentionReport) {
        let home = tempfile::tempdir().unwrap();
        rollout(home.path(), "orphan", "orphan", 60);
        std::fs::write(
            home.path()
                .join("sessions/2026/03/25/rollout-2026-03-25T00-00-00-unreadable.jsonl"),
            "{not json}\n",
        )
        .unwrap();
        let plan = plan(home.path(), &Facts::new());
        assert_eq!(ids(&plan), ["orphan"]);
        change(home.path());
        let mut deleter = FileDeleter::new(home.path());
        let report = execute(&plan, &Facts::new(), &mut deleter);
        assert_eq!(deleter.asked.len(), report.deleted);
        (home, report)
    }

    #[test]
    fn a_rollout_at_a_new_path_since_the_scan_keeps_the_whole_thread() {
        let (home, report) = after_the_scan(|home| {
            rollout(home, "reverted", "orphan", 0);
        });
        assert_eq!((report.deleted, report.changed_since_scan), (0, 1));
        let scan = scan_threads(home.path()).unwrap();
        assert_eq!(scan.threads[0].files.len(), 2);

        let (_home, report) = after_the_scan(|home| {
            rollout(home, "another", "another", 0);
        });
        assert_eq!((report.deleted, report.changed_since_scan), (1, 0));
    }

    #[test]
    fn a_new_rollout_found_while_checking_another_thread_still_keeps_its_owner() {
        let home = tempfile::tempdir().unwrap();
        for (thread, padding) in [("first", 300), ("reverted", 200), ("last", 100)] {
            sized_rollout(home.path(), thread, thread, 60, padding);
        }
        let plan = plan(home.path(), &Facts::new());
        assert_eq!(ids(&plan), ["first", "reverted", "last"]);
        let replacement = rollout(home.path(), "replacement", "reverted", 0);

        let mut deleter = FileDeleter::new(home.path());
        let report = execute(&plan, &Facts::new(), &mut deleter);
        assert_eq!(deleter.asked, ["first", "last"]);
        assert_eq!((report.deleted, report.changed_since_scan), (2, 1));
        assert!(replacement.exists());
        let kept = scan_threads(home.path()).unwrap().threads;
        assert_eq!((kept.len(), kept[0].files.len()), (1, 2));
    }

    #[test]
    fn a_thread_whose_rollouts_cannot_be_accounted_for_is_kept() {
        let day = "sessions/2026/03/25";
        let unreadable = format!("{day}/rollout-2026-03-25T00-00-00-unreadable.jsonl");
        let new = format!("{day}/rollout-2026-03-26T00-00-00-new.jsonl");
        let known = format!("{day}/rollout-2026-03-25T17-55-27-orphan.jsonl");
        let kept = |change: &dyn Fn(&Path)| {
            let (_home, report) = after_the_scan(change);
            assert_eq!((report.deleted, report.changed_since_scan), (0, 1));
        };
        kept(&|home| std::fs::write(home.join(&new), "").unwrap());
        kept(&|home| std::fs::write(home.join(&unreadable), "{\"type\":").unwrap());
        kept(&|home| std::fs::remove_file(home.join(&known)).unwrap());
        kept(&|home| {
            std::fs::remove_dir_all(home.join("sessions")).unwrap();
            std::fs::write(home.join("sessions"), "").unwrap();
        });
    }

    fn refusing(count: usize, message: impl Fn(usize) -> &'static str) -> RetentionReport {
        let home = tempfile::tempdir().unwrap();
        let names: Vec<String> = (0..count)
            .map(|index| format!("thread-{index:02}"))
            .collect();
        let mut deleter = FileDeleter::new(home.path());
        for (index, name) in names.iter().enumerate() {
            rollout(home.path(), name, name, 60);
            deleter.refuse.insert(name.clone(), message(index));
        }
        rollout(home.path(), "zz-last", "zz-last", 60);
        let mut threads: Vec<&str> = names.iter().map(String::as_str).collect();
        threads.push("zz-last");
        let facts = rotated(&threads);
        let mut plan = plan(home.path(), &facts);
        plan.candidates
            .sort_by(|a, b| a.thread_id.cmp(&b.thread_id));
        execute(&plan, &facts, &mut deleter)
    }

    #[test]
    fn threads_codex_protects_never_stop_a_pass() {
        let report = refusing(12, |index| {
            if index % 2 == 0 {
                ACTIVE_WRITER
            } else {
                FORK_REFERENCE
            }
        });
        assert_eq!(report.stopped, None);
        assert_eq!((report.held, report.refused, report.deleted), (12, 0, 1));
    }

    #[test]
    fn a_run_of_unexplained_refusals_stops_the_pass() {
        let report = refusing(12, |_| UNEXPLAINED);
        assert_eq!(
            report.stopped,
            Some(RetentionStop::Refusals(MAX_CONSECUTIVE_REFUSALS))
        );
        assert_eq!((report.refused, report.deleted), (10, 0));
        assert_eq!(report.remaining, 3);
        assert_eq!(report.refusal_samples.len(), REFUSAL_SAMPLES);

        let report = refusing(9, |_| UNEXPLAINED);
        assert_eq!((report.stopped, report.deleted), (None, 1));
    }

    #[test]
    fn a_spent_budget_deletes_nothing_and_leaves_the_rest_for_the_next_pass() {
        let home = tempfile::tempdir().unwrap();
        let old = rollout(home.path(), "finished", "finished", 60);
        let plan = plan(home.path(), &rotated(&["finished"]));
        let mut deleter = FileDeleter::new(home.path());
        let report = execute_retention(
            &plan,
            &mut |_| panic!("a spent budget asks nothing"),
            &mut deleter,
            Instant::now(),
        );
        assert_eq!(report.stopped, Some(RetentionStop::Budget));
        assert_eq!((report.deleted, report.remaining), (0, 1));
        assert!(deleter.asked.is_empty());
        assert!(old.exists());
    }

    #[test]
    fn a_codex_that_cannot_start_stops_the_pass_and_deletes_nothing() {
        let home = tempfile::tempdir().unwrap();
        let old = rollout(home.path(), "finished", "finished", 60);
        let report = prune_codex_home(
            "/nonexistent/codex",
            &plan(home.path(), &rotated(&["finished"])),
            &mut |_| panic!("no server, so nothing is checked"),
            Duration::from_secs(60),
        );
        assert!(matches!(report.stopped, Some(RetentionStop::Server(_))));
        assert_eq!(report.remaining, 1);
        assert!(old.exists());
    }

    #[test]
    fn a_threads_folder_is_read_only_from_a_rollout_that_names_the_thread() {
        let home = tempfile::tempdir().unwrap();
        let rollout = record_thread_for_test(home.path(), "thread", "/start");
        assert_eq!(
            recorded_folder(&rollout, "thread").as_deref(),
            Some(Path::new("/start"))
        );
        assert_eq!(recorded_folder(&rollout, "another"), None);
        assert_eq!(recorded_folder(&home.path().join("absent"), "thread"), None);
        std::fs::write(&rollout, "{\"type\":").unwrap();
        assert_eq!(recorded_folder(&rollout, "thread"), None);
    }
}
