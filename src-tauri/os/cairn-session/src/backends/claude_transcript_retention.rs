use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DAY_SECS: u64 = 24 * 60 * 60;

pub const REOPEN_GRACE: Duration = Duration::from_secs(DAY_SECS);

pub const ORPHAN_MIN_AGE: Duration = Duration::from_secs(7 * DAY_SECS);

const FAILURE_SAMPLES: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptLocation {
    pub project_dir: PathBuf,
    pub jsonl: Option<PathBuf>,
    pub dir: Option<PathBuf>,
    pub stamps: Vec<FileStamp>,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptEntry {
    pub id: String,
    pub locations: Vec<TranscriptLocation>,
    pub bytes: u64,
    pub mtime: i64,
}

#[derive(Debug, Default)]
pub struct Walk {
    pub entries: Vec<TranscriptEntry>,
    pub ignored: usize,
    pub ignored_bytes: u64,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionFacts {
    pub status: String,
    pub terminal_reason: Option<String>,
    pub reopenable: bool,
    pub closed_at: Option<i64>,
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
    Rotation(Option<String>),
    ResolutionPastGrace(String),
    Orphan,
}

impl DeleteReason {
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

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RetentionReport {
    pub dry_run: bool,
    pub scanned: Tally,
    pub ignored: Tally,
    pub kept: BTreeMap<&'static str, Tally>,
    pub candidates: BTreeMap<String, Tally>,
    pub deleted: Tally,
    pub deleted_files: usize,
    pub orphans_deleted: usize,
    pub already_gone: usize,
    pub changed_since_walk: usize,
    pub failed: usize,
    pub failure_samples: Vec<String>,
    pub remaining: usize,
    pub stopped_on_budget: bool,
    pub elapsed: Duration,
}

impl RetentionReport {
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
        // WHY: `remove_dir` refuses a non-empty directory, so only empty ones go.
        let _ = std::fs::remove_dir(&location.project_dir);
    }
    Ok(if files == 0 {
        Removal::AlreadyGone
    } else {
        Removal::Removed { files }
    })
}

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
    const HOUR: i64 = 60 * MINUTE;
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
                vec![closed(Some("issue_merged"), true, NOW - 23 * HOUR)],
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
            (
                vec![SessionFacts {
                    closed_at: None,
                    ..closed(Some("issue_closed"), true, 0)
                }],
                NOW - 23 * HOUR,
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
            "issue_done",
            "issue_closed",
            "node_removed",
            "job_cancelled",
        ] {
            assert_eq!(
                verdict(&[closed(Some(reason), true, NOW - 25 * HOUR)], NOW, NOW),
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

    #[test]
    fn a_write_to_any_part_of_a_record_since_the_walk_keeps_all_of_it() {
        let later = SystemTime::now() + Duration::from_secs(5);
        let deleting = |stores: &[PathBuf]| judge(walk(stores), &HashMap::new(), NOW + 30 * DAY);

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

        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let project = stores[0].join("-w");
        write(&project.join(A).join("tool-results").join("x.txt"), "x");
        let (mut report, deletions) = deleting(&stores);
        write(&project.join(format!("{A}.jsonl")), "{}");
        apply(&mut report, deletions, Duration::from_secs(60));
        assert_eq!(report.changed_since_walk, 1);
        assert!(project.join(A).exists());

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
