use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::storage::content_store::ContentStore;
use crate::storage::events::columns::EVENT_COLUMN_COUNT;
use crate::storage::events::encoding::{
    init_placeholder, ArchivedShape, ARCHIVED_SYSTEM_INIT, ARCHIVED_SYSTEM_PROMPT, INIT_TOOLS_TAG,
};
use crate::storage::events::reconstruct;
use crate::storage::{
    build_execution_pack, compress, decompress, DbResult, LocalDb, ObjectStore, RowExt,
    CODEC_ZSTD_V1,
};
use cairn_db::models::Event;
use cairn_db::storage::events::columns::{event_from_row, EVENT_COLUMNS};

mod apply;
mod coordinates;
mod event_shape;
mod read;
mod system_blob;
mod write;

use apply::*;
use coordinates::*;
use event_shape::*;
use read::*;
use system_blob::{build_system_init_shape, build_system_prompt_shape};
use write::*;

#[cfg(test)]
mod tests_classify;
#[cfg(test)]
mod tests_context_tokens;
#[cfg(test)]
mod tests_system_blob;
#[cfg(any(test, feature = "test-utils"))]
pub mod testsupport;

pub(crate) type SegmentBlob = (String, Vec<u8>);

pub(crate) type BlobbedShape = (ArchivedShape, Vec<SegmentBlob>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SystemBlobKind {
    Prompt,
    Init,
}

type SystemBlobBuilder = fn(&Event) -> Result<Option<BlobbedShape>, String>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveRange {
    pub branch: String,
    pub repo_path: PathBuf,
    pub base: String,
    pub tip: String,
    pub target_head: String,
    pub durable_head: String,
    pub landing: Option<(String, crate::landing::NodeLandingRange)>,
}

impl ArchiveRange {
    pub fn from_branch_range(
        repo_path: PathBuf,
        branch: String,
        range: crate::diff::BranchRange,
        durable_head: String,
    ) -> Self {
        Self {
            branch,
            repo_path,
            base: range.base,
            tip: range.tip,
            target_head: range.target_head,
            durable_head,
            landing: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveTarget {
    pub execution_id: String,
    pub ranges: Vec<ArchiveRange>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ArchiveSummary {
    pub gitcoord_read: usize,
    pub gitcoord_write: usize,
    pub hybrid_read: usize,
    pub zstd: usize,
    pub system_prompt: usize,
    pub system_init: usize,
    pub mismatch_fallback: usize,
    pub ineligible_read: usize,
    pub unresolved_write: usize,
    pub unresolvable_coordinate: usize,
    pub render_failed: usize,
    pub bytes_before: usize,
    pub bytes_after: usize,
}

impl ArchiveSummary {
    pub fn rows(&self) -> usize {
        self.gitcoord_read
            + self.gitcoord_write
            + self.hybrid_read
            + self.zstd
            + self.system_prompt
            + self.system_init
    }

    pub fn absorb(&mut self, other: &ArchiveSummary) {
        self.gitcoord_read += other.gitcoord_read;
        self.gitcoord_write += other.gitcoord_write;
        self.hybrid_read += other.hybrid_read;
        self.zstd += other.zstd;
        self.system_prompt += other.system_prompt;
        self.system_init += other.system_init;
        self.mismatch_fallback += other.mismatch_fallback;
        self.ineligible_read += other.ineligible_read;
        self.unresolved_write += other.unresolved_write;
        self.unresolvable_coordinate += other.unresolvable_coordinate;
        self.render_failed += other.render_failed;
        self.bytes_before += other.bytes_before;
        self.bytes_after += other.bytes_after;
    }

    pub fn all_reads_mismatched(&self) -> bool {
        self.mismatch_fallback > 0 && self.gitcoord_read == 0 && self.hybrid_read == 0
    }
}

impl fmt::Display for ArchiveSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} gitcoord-read, {} hybrid-read, {} gitcoord-write, {} system-prompt, \
             {} system-init, {} zstd ({} ineligible-read, {} mismatch-fallback), \
             {} unresolved-write, {} unresolvable-coordinate, {} render-failed, \
             {} -> {} bytes",
            self.gitcoord_read,
            self.hybrid_read,
            self.gitcoord_write,
            self.system_prompt,
            self.system_init,
            self.zstd,
            self.ineligible_read,
            self.mismatch_fallback,
            self.unresolved_write,
            self.unresolvable_coordinate,
            self.render_failed,
            self.bytes_before,
            self.bytes_after,
        )
    }
}

pub(crate) static ARCHIVAL_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

pub async fn archive_execution(
    db: &LocalDb,
    target: ArchiveTarget,
) -> Result<ArchiveSummary, String> {
    let Some(store) = db.content_store().cloned() else {
        return Err(format!(
            "archival: execution {} not archived: this database has no content store",
            target.execution_id
        ));
    };
    let _permit = ARCHIVAL_GATE
        .acquire()
        .await
        .map_err(|error| format!("archival gate closed: {error}"))?;
    let Some(loaded) = load(db, &target.execution_id)
        .await
        .map_err(|e| format!("loading execution events for archival: {e}"))?
    else {
        return Ok(ArchiveSummary::default());
    };
    if !loaded.events.iter().any(is_full)
        && (loaded.has_history || !target.ranges.iter().any(|range| range.landing.is_some()))
    {
        return Ok(ArchiveSummary::default());
    }
    let ranges = if loaded.has_history && !target.ranges.is_empty() {
        log::info!(
            "archival: execution {} already has archived history; archiving its remaining rows without a range",
            loaded.execution_id
        );
        Vec::new()
    } else {
        target.ranges
    };
    if let Some(first) = ranges.first() {
        if ranges
            .iter()
            .any(|range| range.repo_path != first.repo_path)
        {
            return Err(format!(
                "archival: execution {} has branch ranges in more than one repository",
                loaded.execution_id
            ));
        }
    }

    let renderer = db.archived_file_renderer();
    let Classified {
        updates,
        summary,
        history,
        blobs,
    } = tokio::task::spawn_blocking(move || classify(renderer, &loaded, &ranges))
        .await
        .map_err(|error| format!("archival classification task failed: {error}"))??;

    if updates.is_empty() && history.is_none() && blobs.is_empty() {
        return Ok(summary);
    }
    apply(db, store.as_ref(), updates, history, blobs).await?;
    Ok(summary)
}

fn is_full(event: &Event) -> bool {
    event.storage_mode.as_deref().unwrap_or("full") == "full"
}

struct RunJob {
    id: String,
    branch: Option<String>,
}

struct Loaded {
    execution_id: String,
    repository_id: String,
    has_history: bool,
    run_jobs: HashMap<String, RunJob>,
    // WHY: Replay order is chronological: task-run commits share the
    // branch, and reordering changes which tracker commit a read sees.
    events: Vec<Event>,
}

// WHY: One long read transaction over a coordinator's transcript stalled
// the logical-log checkpoint, so each page is its own short read.
async fn load(db: &LocalDb, execution_id: &str) -> DbResult<Option<Loaded>> {
    let Some((mut loaded, run_ids)) = load_metadata(db, execution_id).await? else {
        return Ok(None);
    };
    let mut keyed: Vec<(i64, Event)> = Vec::new();
    for run_id in run_ids {
        let mut after: (i64, i64) = (i64::MIN, i64::MIN);
        loop {
            let page = load_event_page(db, &run_id, after).await?;
            let Some(last) = page
                .last()
                .map(|(rowid, event)| (i64::from(event.sequence), *rowid))
            else {
                break;
            };
            after = last;
            keyed.extend(page);
            tokio::task::yield_now().await;
        }
    }
    keyed.sort_by_key(|(rowid, event)| (event.created_at, event.sequence, *rowid));
    loaded.events = keyed.into_iter().map(|(_, event)| event).collect();
    Ok(Some(loaded))
}

async fn load_event_page(
    db: &LocalDb,
    run_id: &str,
    after: (i64, i64),
) -> DbResult<Vec<(i64, Event)>> {
    let run_id = run_id.to_string();
    db.read(move |conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let sql = format!(
                "SELECT {EVENT_COLUMNS}, rowid FROM events
                 WHERE run_id = ?1 AND (sequence > ?2 OR (sequence = ?2 AND rowid > ?3))
                 ORDER BY sequence ASC, rowid ASC
                 LIMIT ?4"
            );
            let mut rows = conn
                .query(
                    &sql,
                    (
                        run_id.as_str(),
                        after.0,
                        after.1,
                        reconstruct::RECONSTRUCT_BATCH_ROWS as i64,
                    ),
                )
                .await?;
            let mut page = Vec::new();
            let mut bytes = 0usize;
            while let Some(row) = rows.next().await? {
                let event = event_from_row(&row)?;
                let rowid = row.i64(EVENT_COLUMN_COUNT)?;
                bytes += event.data.len() + event.data_blob.as_ref().map_or(0, Vec::len);
                page.push((rowid, event));
                if bytes >= reconstruct::RECONSTRUCT_BATCH_BYTES {
                    break;
                }
            }
            Ok(page)
        })
    })
    .await
}

async fn load_metadata(
    db: &LocalDb,
    execution_id: &str,
) -> DbResult<Option<(Loaded, Vec<String>)>> {
    let execution_id = execution_id.to_string();
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let repository_id = {
                let mut rows = conn
                    .query(
                        "SELECT COALESCE(p.repository_id, p.id)
                         FROM jobs j JOIN projects p ON j.project_id = p.id
                         WHERE j.execution_id = ?1 LIMIT 1",
                        (execution_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                row.text(0)?
            };

            let has_history = conn
                .query(
                    "SELECT 1 FROM execution_history WHERE execution_id = ?1 LIMIT 1",
                    (execution_id.as_str(),),
                )
                .await?
                .next()
                .await?
                .is_some();

            let mut run_jobs = HashMap::new();
            let mut run_ids = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT r.id, j.id, NULLIF(j.branch, '') FROM runs r JOIN jobs j ON r.job_id = j.id
                     WHERE j.execution_id = ?1 ORDER BY r.id",
                    (execution_id.as_str(),),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let id = row.text(0)?;
                run_ids.push(id.clone());
                run_jobs.insert(id, RunJob { id: row.text(1)?, branch: row.opt_text(2)? });
            }

            Ok(Some((
                Loaded {
                    execution_id,
                    repository_id,
                    has_history,
                    run_jobs,
                    events: Vec::new(),
                },
                run_ids,
            )))
        })
    })
    .await
}

#[derive(Clone)]
struct EventUpdate {
    id: String,
    shape: ArchivedShape,
}

#[derive(Clone)]
struct ExecHistory {
    execution_id: String,
    repository_id: String,
    base_sha: String,
    tip_sha: String,
    pack: Option<(Vec<u8>, Vec<u8>)>,
    landing_job_id: Option<String>,
    landing_target: Option<String>,
    landing_source_tip: Option<String>,
}

struct Classified {
    updates: Vec<EventUpdate>,
    summary: ArchiveSummary,
    history: Option<ExecHistory>,
    blobs: Vec<SegmentBlob>,
}

struct GitContext<'a> {
    store: ObjectStore,
    ranges: &'a [ArchiveRange],
    run_jobs: &'a HashMap<String, RunJob>,
    current: Vec<String>,
}

impl GitContext<'_> {
    fn range_of(&self, run_id: &str) -> Option<usize> {
        let job = self.run_jobs.get(run_id);
        let own = job.and_then(|job| {
            self.ranges
                .iter()
                .position(|range| range.landing.as_ref().is_some_and(|(id, _)| id == &job.id))
                .or_else(|| {
                    job.branch.as_ref().and_then(|branch| {
                        self.ranges.iter().position(|range| &range.branch == branch)
                    })
                })
        });
        own.or_else(|| (self.ranges.len() == 1).then_some(0))
    }

    fn advance(&mut self, run_id: &str, commit: String) {
        if let Some(index) = self.range_of(run_id) {
            self.current[index] = commit;
        }
    }

    fn read_candidates(&self, run_id: &str) -> Vec<String> {
        let own = self.range_of(run_id);
        let order = own
            .into_iter()
            .chain((0..self.ranges.len()).filter(|index| Some(*index) != own));
        let mut candidates: Vec<String> = Vec::new();
        for index in order {
            let range = &self.ranges[index];
            for commit in [&self.current[index], &range.base, &range.tip] {
                if !candidates.contains(commit) {
                    candidates.push(commit.clone());
                }
            }
        }
        candidates
    }
}

fn primary_range(ranges: &[ArchiveRange]) -> &ArchiveRange {
    ranges
        .iter()
        .rev()
        .find(|range| range.landing.is_some())
        .or_else(|| ranges.iter().rev().find(|range| range.base != range.tip))
        .unwrap_or(&ranges[ranges.len() - 1])
}

fn classify(
    renderer: Option<&dyn crate::storage::render::ArchivedFileRenderer>,
    loaded: &Loaded,
    ranges: &[ArchiveRange],
) -> Result<Classified, String> {
    let tool_map = build_tool_map(&loaded.events);
    let mut history: Option<ExecHistory> = None;
    let mut git: Option<GitContext<'_>> = None;
    let mut summary = ArchiveSummary::default();

    // WHY: A write's payload sits on an earlier assistant event than the
    // tool_result carrying its commit, so pair them before deciding what to strip.
    let (write_commits, run_commits) = match ranges.first() {
        Some(first) => {
            let mut commits = CommitResolver::new(&first.repo_path);
            let (writes, unresolved) = build_write_commits(&mut commits, &loaded.events, &tool_map);
            summary.unresolved_write = unresolved;
            let runs = build_run_commits(&mut commits, &loaded.events, &tool_map);
            (writes, runs)
        }
        None => (HashMap::new(), HashMap::new()),
    };

    if let Some(first) = ranges.first() {
        let repo_path = &first.repo_path;
        let mut tips: Vec<&str> = ranges.iter().map(|range| range.tip.as_str()).collect();
        tips.extend(
            ranges
                .iter()
                .filter_map(|range| range.landing.as_ref())
                .flat_map(|(_, landing)| [landing.base.as_str(), landing.tip.as_str()]),
        );
        tips.extend(write_commits.values().map(|write| write.commit.as_str()));
        tips.extend(run_commits.values().map(String::as_str));
        tips.sort_unstable();
        tips.dedup();
        let mut exclude: Vec<&str> = ranges
            .iter()
            .map(|range| range.durable_head.as_str())
            .collect();
        exclude.sort_unstable();
        exclude.dedup();
        let pack = build_execution_pack(repo_path, &tips, &exclude)?;
        let store = ObjectStore::new(repo_path, pack.clone())
            .map_err(|e| format!("building archival object store: {e}"))?;
        let primary = primary_range(ranges);
        history = Some(ExecHistory {
            execution_id: loaded.execution_id.clone(),
            repository_id: loaded.repository_id.clone(),
            base_sha: primary
                .landing
                .as_ref()
                .map_or_else(|| primary.base.clone(), |(_, landing)| landing.base.clone()),
            tip_sha: primary
                .landing
                .as_ref()
                .map_or_else(|| primary.tip.clone(), |(_, landing)| landing.tip.clone()),
            pack,
            landing_job_id: primary.landing.as_ref().map(|(job_id, _)| job_id.clone()),
            landing_target: primary
                .landing
                .as_ref()
                .map(|(_, landing)| landing.target.clone()),
            landing_source_tip: primary
                .landing
                .as_ref()
                .and_then(|(_, landing)| landing.source_tip.clone()),
        });
        git = Some(GitContext {
            store,
            ranges,
            run_jobs: &loaded.run_jobs,
            current: ranges.iter().map(|range| range.base.clone()).collect(),
        });
    }

    let mut updates: Vec<EventUpdate> = Vec::new();
    let mut blobs: Vec<SegmentBlob> = Vec::new();
    let mut diff_paths: HashMap<String, Option<HashSet<String>>> = HashMap::new();

    for event in &loaded.events {
        if !is_full(event) {
            continue;
        }
        summary.bytes_before += event.data.len();

        let system_blob: Option<(SystemBlobKind, SystemBlobBuilder)> =
            match event.event_type.as_str() {
                "system:prompt" => Some((SystemBlobKind::Prompt, build_system_prompt_shape)),
                "system:init" => Some((SystemBlobKind::Init, build_system_init_shape)),
                _ => None,
            };
        if let Some((kind, build)) = system_blob {
            match build(event)? {
                Some((shape, shape_blobs)) => {
                    if let ArchivedShape::Blobbed { ref data, .. } = shape {
                        summary.bytes_after += data.len();
                    }
                    match kind {
                        SystemBlobKind::Prompt => summary.system_prompt += 1,
                        SystemBlobKind::Init => summary.system_init += 1,
                    }
                    blobs.extend(shape_blobs);
                    updates.push(EventUpdate {
                        id: event.id.clone(),
                        shape,
                    });
                }
                None => push_zstd(event, None, &mut updates, &mut summary)?,
            }
            continue;
        }

        let tool = event_tool_use_id(&event.data).and_then(|id| tool_map.get(&id));
        let tool_name = tool.map(|(name, _)| normalize_tool_name(name));
        let is_result = matches!(event.event_type.as_str(), "tool_result" | "result");

        if !is_result {
            try_assistant_write(
                event,
                tool_name,
                &write_commits,
                git.as_ref().map(|git| &git.store),
                &mut diff_paths,
                &mut updates,
                &mut summary,
            )?;
            continue;
        }

        match (tool_name, git.as_mut()) {
            (Some("read"), Some(git)) => {
                let candidates = git.read_candidates(&event.run_id);
                try_read(
                    renderer,
                    event,
                    tool,
                    &candidates,
                    &git.store,
                    &mut updates,
                    &mut summary,
                )?;
            }
            (Some("write"), git) => {
                if let (Some(commit), Some(git)) = (
                    event_tool_use_id(&event.data).and_then(|id| write_commits.get(&id)),
                    git,
                ) {
                    git.advance(&event.run_id, commit.commit.clone());
                }
                push_zstd(event, tool_name, &mut updates, &mut summary)?;
            }
            (Some("run"), Some(git)) => {
                if let Some(full) = run_commits.get(&event.id) {
                    git.advance(&event.run_id, full.clone());
                }
                push_zstd(event, tool_name, &mut updates, &mut summary)?;
            }
            _ => push_zstd(event, tool_name, &mut updates, &mut summary)?,
        }
    }

    drop(git);
    Ok(Classified {
        updates,
        summary,
        history,
        blobs,
    })
}
