//! Claude transcript retention, keyed on the lifecycle of the Cairn session
//! that wrote each record.
//!
//! The Claude CLI keeps every conversation it records under its home's
//! `projects/` ([`cairn_common::claude_stores`]), and every Cairn session on
//! Claude leaves one there. A record is needed for exactly as long as a
//! session can replay it: an open session resumes it, a successor that has
//! not launched yet may fork it, and a session a resolution or cancel closed
//! can be reopened, which forks it too. Nothing replays the rest. So a record
//! is kept while any session naming it is open (or failed), while a pending
//! successor may fork it, or for [`REOPEN_GRACE`] after a reopenable close;
//! otherwise it goes. A record no session names at all is an orphan and goes
//! once it has been quiet for [`ORPHAN_MIN_AGE`].
//!
//! A record removed anyway (a reopen in the instant after its verdict) is not
//! lost work: the reopen's fork finds no transcript and reseeds the session
//! from its digest instead.
//!
//! This module is the pure half: the walk, the verdict and the deletes. The
//! host's half (cairn-core `backends::claude_transcript_retention`) reads the
//! session facts and schedules the passes.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DAY_SECS: u64 = 24 * 60 * 60;

/// How long a record outlives a close that a reopen could fork from.
pub const REOPEN_GRACE: Duration = Duration::from_secs(14 * DAY_SECS);

/// How long a record no session names must have been quiet before it goes, so
/// a session whose row has not landed yet is never mistaken for an orphan.
pub const ORPHAN_MIN_AGE: Duration = Duration::from_secs(7 * DAY_SECS);

/// How many failures a pass reports by name.
const FAILURE_SAMPLES: usize = 3;

/// One place a conversation's record lives: its `<id>.jsonl` and its `<id>/`
/// side directory, in one project directory of one store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptLocation {
    pub project_dir: PathBuf,
    pub jsonl: Option<PathBuf>,
    pub dir: Option<PathBuf>,
    /// Every path under the `.jsonl` and the side directory at the walk, each
    /// with its length and modification time, in path order. A deletion
    /// revalidates against all of them, so a write to any one path keeps the
    /// record even when another path carries a newer time.
    pub stamps: Vec<FileStamp>,
}

/// One path under a record as the walk saw it: its length (0 for a
/// directory) and its modification time.
pub type FileStamp = (PathBuf, u64, Option<SystemTime>);

fn stamp(path: &Path, stamps: &mut Vec<FileStamp>) {
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return;
    };
    let is_dir = metadata.is_dir();
    stamps.push((
        path.to_path_buf(),
        if is_dir { 0 } else { metadata.len() },
        metadata.modified().ok(),
    ));
    if is_dir {
        if let Ok(children) = std::fs::read_dir(path) {
            for child in children.flatten() {
                stamp(&child.path(), stamps);
            }
        }
    }
}

/// What exists of one record in one project directory:
/// `(jsonl, side directory, stamps)`.
fn snapshot(project_dir: &Path, id: &str) -> (Option<PathBuf>, Option<PathBuf>, Vec<FileStamp>) {
    let jsonl = project_dir.join(format!("{id}.jsonl"));
    let dir = project_dir.join(id);
    let jsonl = std::fs::symlink_metadata(&jsonl)
        .is_ok_and(|m| !m.is_dir())
        .then_some(jsonl);
    let dir = std::fs::symlink_metadata(&dir)
        .is_ok_and(|m| m.is_dir())
        .then_some(dir);
    let mut stamps = Vec::new();
    for path in [&jsonl, &dir].into_iter().flatten() {
        stamp(path, &mut stamps);
    }
    stamps.sort_by(|a, b| a.0.cmp(&b.0));
    (jsonl, dir, stamps)
}

/// Every location of one conversation id across the stores, judged as one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptEntry {
    pub id: String,
    pub locations: Vec<TranscriptLocation>,
    pub bytes: u64,
    /// The newest modification time across its files, in unix seconds.
    pub mtime: i64,
}

/// What a walk of the stores found.
#[derive(Debug, Default)]
pub struct Walk {
    pub entries: Vec<TranscriptEntry>,
    /// Names in a project directory that are not a conversation's record
    /// (not a uuid stem), counted and never deleted.
    pub ignored: usize,
    pub ignored_bytes: u64,
}

/// Whether `stem` is the uuid shape the CLI names a conversation by.
pub fn is_conversation_id(stem: &str) -> bool {
    stem.len() == 36
        && stem.char_indices().all(|(index, c)| match index {
            8 | 13 | 18 | 23 => c == '-',
            _ => c.is_ascii_hexdigit(),
        })
}

fn unix_secs(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// The bytes under `path` and the newest modification time among them.
fn measure(path: &Path) -> (u64, Option<SystemTime>) {
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return (0, None);
    };
    let mut newest = metadata.modified().ok();
    if !metadata.is_dir() {
        return (metadata.len(), newest);
    }
    let mut bytes = 0;
    if let Ok(children) = std::fs::read_dir(path) {
        for child in children.flatten() {
            let (child_bytes, child_newest) = measure(&child.path());
            bytes += child_bytes;
            newest = newest.max(child_newest);
        }
    }
    (bytes, newest)
}

/// Every conversation record under `stores`, each a directory of project
/// directories, grouped by id so an id found in several project directories
/// or in both stores is judged and removed as one. A store that does not
/// exist holds nothing.
pub fn walk(stores: &[PathBuf]) -> Walk {
    let mut found: BTreeMap<String, TranscriptEntry> = BTreeMap::new();
    let mut walk = Walk::default();
    for store in stores {
        let Ok(projects) = std::fs::read_dir(store) else {
            continue;
        };
        for project in projects.flatten() {
            if !project.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let project_dir = project.path();
            let Ok(children) = std::fs::read_dir(&project_dir) else {
                continue;
            };
            let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
            for child in children.flatten() {
                let path = child.path();
                let name = child.file_name().to_string_lossy().into_owned();
                let is_dir = child.file_type().is_ok_and(|kind| kind.is_dir());
                let stem = if is_dir {
                    Some(name.as_str())
                } else {
                    name.strip_suffix(".jsonl")
                };
                match stem.filter(|stem| is_conversation_id(stem)) {
                    Some(id) => {
                        ids.insert(id.to_string());
                    }
                    None => {
                        walk.ignored += 1;
                        walk.ignored_bytes += measure(&path).0;
                    }
                }
            }
            for id in ids {
                let (jsonl, dir, stamps) = snapshot(&project_dir, &id);
                if stamps.is_empty() {
                    continue;
                }
                let bytes = stamps.iter().map(|(_, len, _)| len).sum::<u64>();
                let mtime = stamps
                    .iter()
                    .filter_map(|(_, _, modified)| *modified)
                    .max()
                    .map(unix_secs)
                    .unwrap_or(0);
                let location = TranscriptLocation {
                    project_dir: project_dir.clone(),
                    jsonl,
                    dir,
                    stamps,
                };
                let entry = found.entry(id.clone()).or_insert_with(|| TranscriptEntry {
                    id,
                    locations: Vec::new(),
                    bytes: 0,
                    mtime,
                });
                entry.bytes += bytes;
                entry.mtime = entry.mtime.max(mtime);
                entry.locations.push(location);
            }
        }
    }
    walk.entries = found.into_values().collect();
    walk
}

/// What one Cairn session row says about the record its conversation id names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionFacts {
    /// `sessions.status`: `open`, `closed`, `failed`, or anything a later
    /// build writes, which keeps the record.
    pub status: String,
    pub terminal_reason: Option<String>,
    /// Whether `terminal_reason` is one a reopen forks from (cairn-core
    /// `sessions::queries::reopenable_close_reason`, the definition the reopen
    /// itself uses).
    pub reopenable: bool,
    /// Unix seconds.
    pub closed_at: Option<i64>,
    /// A successor that has not launched and is not closed: it may still fork
    /// this conversation.
    pub has_unlaunched_child: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Keep {
    Open,
    Failed,
    PendingFork,
    Grace,
    RecentOrphan,
}

impl Keep {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Failed => "failed",
            Self::PendingFork => "pending_fork",
            Self::Grace => "grace",
            Self::RecentOrphan => "recent_orphan",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeleteReason {
    /// Closed by a rotation, a provider change, a supersede or a settled turn:
    /// nothing forks it. Carries the close reason (`None` when unrecorded).
    Rotation(Option<String>),
    /// Closed by a resolution or cancel longer ago than [`REOPEN_GRACE`].
    ResolutionPastGrace(String),
    /// Named by no session, and quiet for [`ORPHAN_MIN_AGE`].
    Orphan,
}

impl DeleteReason {
    /// The label a report groups by: the close reason, or `orphan`.
    pub fn label(&self) -> String {
        match self {
            Self::Rotation(reason) => reason.clone().unwrap_or_else(|| "unrecorded".to_string()),
            Self::ResolutionPastGrace(reason) => reason.clone(),
            Self::Orphan => "orphan".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Keep(Keep),
    Delete(DeleteReason),
}

/// The verdict on one record, from every session row (across every database)
/// whose conversation it is. Rows sharing an id (a rewind reuses one) give one
/// verdict: the record stays while any of them needs it.
pub fn verdict(facts: &[SessionFacts], mtime: i64, now: i64) -> Verdict {
    if facts.is_empty() {
        return if mtime < now - ORPHAN_MIN_AGE.as_secs() as i64 {
            Verdict::Delete(DeleteReason::Orphan)
        } else {
            Verdict::Keep(Keep::RecentOrphan)
        };
    }
    let unclosed: Vec<&SessionFacts> = facts.iter().filter(|f| f.status != "closed").collect();
    if !unclosed.is_empty() {
        return Verdict::Keep(if unclosed.iter().all(|f| f.status == "failed") {
            Keep::Failed
        } else {
            Keep::Open
        });
    }
    if facts.iter().any(|f| f.has_unlaunched_child) {
        return Verdict::Keep(Keep::PendingFork);
    }
    let grace_start = now - REOPEN_GRACE.as_secs() as i64;
    if facts
        .iter()
        .any(|f| f.reopenable && f.closed_at.unwrap_or(mtime) > grace_start)
    {
        return Verdict::Keep(Keep::Grace);
    }
    match facts.iter().find(|f| f.reopenable) {
        Some(resolved) => Verdict::Delete(DeleteReason::ResolutionPastGrace(
            resolved.terminal_reason.clone().unwrap_or_default(),
        )),
        None => Verdict::Delete(DeleteReason::Rotation(
            facts.iter().find_map(|f| f.terminal_reason.clone()),
        )),
    }
}

/// A count and the bytes it holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct Tally {
    pub count: usize,
    pub bytes: u64,
}

impl Tally {
    fn add(&mut self, bytes: u64) {
        self.count += 1;
        self.bytes += bytes;
    }
}

/// What one pass found and did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RetentionReport {
    pub dry_run: bool,
    pub scanned: Tally,
    pub ignored: Tally,
    /// Records kept, by why.
    pub kept: BTreeMap<&'static str, Tally>,
    /// Records judged for deletion, by close reason (or `orphan`).
    pub candidates: BTreeMap<String, Tally>,
    /// Records removed (none in a dry run).
    pub deleted: Tally,
    pub deleted_files: usize,
    pub orphans_deleted: usize,
    /// Records already gone when their turn came.
    pub already_gone: usize,
    /// Records written to since the walk, and kept.
    pub changed_since_walk: usize,
    pub failed: usize,
    pub failure_samples: Vec<String>,
    /// Candidates the pass's budget did not reach.
    pub remaining: usize,
    pub stopped_on_budget: bool,
    pub elapsed: Duration,
}

impl RetentionReport {
    /// The bytes the stores hold after this pass: everything walked less what
    /// it removed.
    pub fn held_bytes(&self) -> u64 {
        (self.scanned.bytes + self.ignored.bytes).saturating_sub(self.deleted.bytes)
    }

    pub fn candidate_tally(&self) -> Tally {
        self.candidates
            .values()
            .fold(Tally::default(), |total, tally| Tally {
                count: total.count + tally.count,
                bytes: total.bytes + tally.bytes,
            })
    }
}

/// Every record judged: the report of what is kept, and the deletions owed.
pub fn judge(
    walk: Walk,
    facts: &HashMap<String, Vec<SessionFacts>>,
    now: i64,
) -> (RetentionReport, Vec<(TranscriptEntry, DeleteReason)>) {
    let mut report = RetentionReport {
        ignored: Tally {
            count: walk.ignored,
            bytes: walk.ignored_bytes,
        },
        ..RetentionReport::default()
    };
    let mut deletions = Vec::new();
    for entry in walk.entries {
        report.scanned.add(entry.bytes);
        let rows = facts.get(&entry.id).map(Vec::as_slice).unwrap_or(&[]);
        match verdict(rows, entry.mtime, now) {
            Verdict::Keep(keep) => report
                .kept
                .entry(keep.as_str())
                .or_default()
                .add(entry.bytes),
            Verdict::Delete(reason) => {
                report
                    .candidates
                    .entry(reason.label())
                    .or_default()
                    .add(entry.bytes);
                deletions.push((entry, reason));
            }
        }
    }
    (report, deletions)
}

enum Removal {
    Removed { files: usize },
    AlreadyGone,
    Changed,
}

/// Remove one record from every location, unless any location changed since
/// the walk: a `.jsonl` or side directory that appeared, or a write anywhere
/// under either. Every location is revalidated before any is touched, so a
/// change in one keeps the record everywhere. A location now wholly gone is
/// no change.
fn remove(entry: &TranscriptEntry) -> std::io::Result<Removal> {
    for location in &entry.locations {
        let (_, _, stamps) = snapshot(&location.project_dir, &entry.id);
        if !stamps.is_empty() && stamps != location.stamps {
            return Ok(Removal::Changed);
        }
    }
    let mut files = 0;
    for location in &entry.locations {
        if let Some(jsonl) = &location.jsonl {
            match std::fs::remove_file(jsonl) {
                Ok(()) => files += 1,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        if let Some(dir) = &location.dir {
            match std::fs::remove_dir_all(dir) {
                Ok(()) => files += 1,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        // Only an empty project directory goes (`remove_dir` refuses any
        // other); a CLI that writes there again recreates it.
        let _ = std::fs::remove_dir(&location.project_dir);
    }
    Ok(if files == 0 {
        Removal::AlreadyGone
    } else {
        Removal::Removed { files }
    })
}

/// Carry out `deletions` until `budget` is spent, recording each outcome in
/// `report`.
pub fn apply(
    report: &mut RetentionReport,
    deletions: Vec<(TranscriptEntry, DeleteReason)>,
    budget: Duration,
) {
    let started = Instant::now();
    let total = deletions.len();
    for (done, (entry, reason)) in deletions.into_iter().enumerate() {
        if started.elapsed() >= budget {
            report.stopped_on_budget = true;
            report.remaining = total - done;
            break;
        }
        match remove(&entry) {
            Ok(Removal::Removed { files }) => {
                report.deleted.add(entry.bytes);
                report.deleted_files += files;
                if reason == DeleteReason::Orphan {
                    report.orphans_deleted += 1;
                }
            }
            Ok(Removal::AlreadyGone) => report.already_gone += 1,
            Ok(Removal::Changed) => report.changed_since_walk += 1,
            Err(error) => {
                report.failed += 1;
                if report.failure_samples.len() < FAILURE_SAMPLES {
                    report
                        .failure_samples
                        .push(format!("{}: {error}", entry.id));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;
    const MINUTE: i64 = 60;
    const DAY: i64 = DAY_SECS as i64;

    fn closed(reason: Option<&str>, reopenable: bool, closed_at: i64) -> SessionFacts {
        SessionFacts {
            status: "closed".into(),
            terminal_reason: reason.map(str::to_string),
            reopenable,
            closed_at: Some(closed_at),
            has_unlaunched_child: false,
        }
    }

    fn with_status(status: &str) -> SessionFacts {
        SessionFacts {
            status: status.into(),
            terminal_reason: None,
            reopenable: false,
            closed_at: None,
            has_unlaunched_child: false,
        }
    }

    #[test]
    fn what_a_session_may_still_replay_is_kept() {
        let old = NOW - 400 * DAY;
        let cases = [
            (vec![with_status("open")], old, Keep::Open),
            (vec![with_status("failed")], old, Keep::Failed),
            (
                vec![closed(Some("issue_merged"), true, NOW - 13 * DAY)],
                old,
                Keep::Grace,
            ),
            (
                vec![SessionFacts {
                    has_unlaunched_child: true,
                    ..closed(Some("rotated_reseed"), false, NOW - 30 * DAY)
                }],
                old,
                Keep::PendingFork,
            ),
            (
                vec![
                    closed(Some("rotated_reseed"), false, NOW - 30 * DAY),
                    with_status("open"),
                ],
                old,
                Keep::Open,
            ),
            (vec![], NOW - 6 * DAY, Keep::RecentOrphan),
            // An unrecorded close time falls back to the file's own.
            (
                vec![SessionFacts {
                    closed_at: None,
                    ..closed(Some("issue_closed"), true, 0)
                }],
                NOW - DAY,
                Keep::Grace,
            ),
        ];
        for (facts, mtime, keep) in cases {
            assert_eq!(
                verdict(&facts, mtime, NOW),
                Verdict::Keep(keep),
                "{facts:?}"
            );
        }
    }

    #[test]
    fn what_nothing_will_replay_is_deleted() {
        for reason in [
            Some("rotated_reseed"),
            Some("rotated_compaction"),
            Some("operator_compact"),
            Some("provider_change"),
            Some("superseded"),
            Some("turn_settled"),
            None,
        ] {
            assert_eq!(
                verdict(&[closed(reason, false, NOW - MINUTE)], NOW, NOW),
                Verdict::Delete(DeleteReason::Rotation(reason.map(str::to_string))),
                "{reason:?}"
            );
        }
        for reason in [
            "issue_merged",
            "issue_closed",
            "node_removed",
            "job_cancelled",
        ] {
            assert_eq!(
                verdict(&[closed(Some(reason), true, NOW - 15 * DAY)], NOW, NOW),
                Verdict::Delete(DeleteReason::ResolutionPastGrace(reason.to_string())),
                "{reason}"
            );
        }
        assert_eq!(
            verdict(&[], NOW - 8 * DAY, NOW),
            Verdict::Delete(DeleteReason::Orphan)
        );
    }

    #[test]
    fn only_uuid_stems_are_conversations() {
        assert!(is_conversation_id("0f8fad5b-d9cb-469f-a165-70867728950e"));
        for name in [
            "0f8fad5b-d9cb-469f-a165-70867728950",
            "0f8fad5bxd9cb-469f-a165-70867728950e",
            "memory",
            "../f8fad5b-d9cb-469f-a165-70867728950e",
        ] {
            assert!(!is_conversation_id(name), "{name}");
        }
    }

    const A: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    const B: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

    fn write(path: &Path, contents: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    #[test]
    fn a_pass_removes_a_record_everywhere_it_lives_and_leaves_its_neighbours() {
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let alone = stores[0].join("-work-alone");
        let shared = stores[0].join("-work-shared");
        // A in two project directories and in the API-key store; B beside it.
        write(&alone.join(format!("{A}.jsonl")), "a1");
        write(&alone.join(A).join("tool-results").join("x.txt"), "tool");
        write(&shared.join(format!("{A}.jsonl")), "a2");
        write(
            &stores[1].join("-work-api").join(format!("{A}.jsonl")),
            "a3",
        );
        write(&shared.join(format!("{B}.jsonl")), "b");
        write(&shared.join("memory.md"), "not a record");

        let walked = walk(&stores);
        assert_eq!(walked.ignored, 1);
        let a = walked.entries.iter().find(|e| e.id == A).unwrap();
        assert_eq!(a.locations.len(), 3);
        assert_eq!(a.bytes, 2 + 4 + 2 + 2);

        let facts = HashMap::from([
            (
                A.to_string(),
                vec![closed(Some("rotated_reseed"), false, NOW - MINUTE)],
            ),
            (B.to_string(), vec![with_status("open")]),
        ]);
        let (mut report, deletions) = judge(walked, &facts, NOW);
        assert_eq!(deletions.len(), 1);
        apply(&mut report, deletions, Duration::from_secs(60));

        assert_eq!(
            report.deleted,
            Tally {
                count: 1,
                bytes: 10
            }
        );
        assert_eq!(report.deleted_files, 4);
        assert_eq!(report.kept["open"].count, 1);
        assert!(!alone.exists(), "an emptied project directory goes");
        assert!(!stores[1].join("-work-api").exists());
        assert!(!shared.join(format!("{A}.jsonl")).exists());
        assert!(shared.join(format!("{B}.jsonl")).exists());
        assert!(shared.join("memory.md").exists());
        assert!(stores[0].exists() && stores[1].exists());
    }

    #[test]
    fn a_record_written_since_the_walk_is_kept_and_judging_alone_deletes_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let jsonl = stores[0].join("-work").join(format!("{A}.jsonl"));
        write(&jsonl, "before");
        let facts = HashMap::from([(
            A.to_string(),
            vec![closed(Some("superseded"), false, NOW - MINUTE)],
        )]);

        let (mut report, deletions) = judge(walk(&stores), &facts, NOW);
        assert_eq!(report.candidate_tally().count, 1);
        assert!(jsonl.exists(), "judging alone deletes nothing");

        let file = std::fs::OpenOptions::new()
            .append(true)
            .open(&jsonl)
            .unwrap();
        file.set_modified(SystemTime::now() + Duration::from_secs(5))
            .unwrap();
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert_eq!(report.deleted.count, 0);
        assert!(jsonl.exists());
    }

    /// An orphan judged on its side directory alone (no `.jsonl`), or one whose
    /// `.jsonl` appears after the walk, or a duplicate id written in one of its
    /// locations: any change anywhere keeps the whole record.
    #[test]
    fn a_write_to_any_part_of_a_record_since_the_walk_keeps_all_of_it() {
        let later = SystemTime::now() + Duration::from_secs(5);
        let deleting = |stores: &[PathBuf]| judge(walk(stores), &HashMap::new(), NOW + 30 * DAY);

        // A new tool result in a side directory with no `.jsonl`.
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let results = stores[0].join("-w").join(A).join("tool-results");
        write(&results.join("old.txt"), "old");
        let (mut report, deletions) = deleting(&stores);
        assert_eq!(deletions.len(), 1);
        write(&results.join("new.txt"), "new");
        std::fs::File::options()
            .append(true)
            .open(results.join("new.txt"))
            .unwrap()
            .set_modified(later)
            .unwrap();
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert!(results.join("old.txt").exists());

        // A `.jsonl` written beside a side directory after the walk.
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let project = stores[0].join("-w");
        write(&project.join(A).join("tool-results").join("x.txt"), "x");
        let (mut report, deletions) = deleting(&stores);
        write(&project.join(format!("{A}.jsonl")), "{}");
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert!(project.join(A).exists());

        // A duplicate id whose second location changes keeps its first.
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let first = stores[0].join("-a").join(format!("{A}.jsonl"));
        let second = stores[1]
            .join("-b")
            .join(A)
            .join("tool-results")
            .join("x.txt");
        write(&first, "a");
        write(&second, "b");
        let (mut report, deletions) = deleting(&stores);
        std::fs::File::options()
            .append(true)
            .open(&second)
            .unwrap()
            .set_modified(later)
            .unwrap();
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert!(first.exists() && second.exists());
    }

    /// A tool result stamped in the future (a corrected clock) does not hide
    /// a later append to the `.jsonl`, or a rewrite of an older tool result:
    /// each path is revalidated on its own.
    #[test]
    fn a_newer_sibling_does_not_mask_a_write_to_an_older_member() {
        let future = SystemTime::now() + Duration::from_secs(3600);
        let soon = SystemTime::now() + Duration::from_secs(10);
        let set = |path: &Path, at: SystemTime| {
            std::fs::File::options()
                .append(true)
                .open(path)
                .unwrap()
                .set_modified(at)
                .unwrap();
        };
        let record = |stores: &[PathBuf]| {
            let project = stores[0].join("-w");
            let jsonl = project.join(format!("{A}.jsonl"));
            let results = project.join(A).join("tool-results");
            write(&jsonl, "{}");
            write(&results.join("old.txt"), "old");
            write(&results.join("future.txt"), "future");
            set(&results.join("future.txt"), future);
            (jsonl, results)
        };
        let deleting = |stores: &[PathBuf]| {
            let facts = HashMap::from([(
                A.to_string(),
                vec![closed(Some("rotated_reseed"), false, NOW - MINUTE)],
            )]);
            judge(walk(stores), &facts, NOW)
        };

        // An append to the `.jsonl`, stamped before the future sibling.
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let (jsonl, _) = record(&stores);
        let (mut report, deletions) = deleting(&stores);
        assert_eq!(deletions.len(), 1);
        std::fs::write(&jsonl, "{}\n{}").unwrap();
        set(&jsonl, soon);
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert!(jsonl.exists());

        // A rewrite of an older tool result, also stamped before it.
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let (jsonl, results) = record(&stores);
        let (mut report, deletions) = deleting(&stores);
        std::fs::write(results.join("old.txt"), "rewritten").unwrap();
        set(&results.join("old.txt"), soon);
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert!(jsonl.exists() && results.join("old.txt").exists());
    }

    #[test]
    fn a_spent_budget_leaves_the_rest_for_the_next_pass() {
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        write(&stores[0].join("-w").join(format!("{A}.jsonl")), "a");
        let (mut report, deletions) = judge(walk(&stores), &HashMap::new(), NOW + 30 * DAY);
        apply(&mut report, deletions, Duration::ZERO);
        assert!(report.stopped_on_budget);
        assert_eq!(report.remaining, 1);
        assert_eq!(report.deleted.count, 0);
    }
}
