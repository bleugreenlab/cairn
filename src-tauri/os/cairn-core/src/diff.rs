//! Node-tab `diff` facet resolution, computed entirely from local state.
//!
//! Two store-native signals drive the facet. Presence summaries aggregate
//! `file_changes` across jobs sharing a durable branch coordinate. Patch bodies
//! render the branch's own work — its fork point from its integration target up
//! to its head, both resolved live from the store — with an archived range pack
//! fallback from `execution_history`. Executor projections and process
//! residences are never consulted.
//!
//! Every node patch surface shares the same live and archived range resolver.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::Serialize;

use crate::storage::{count_commits_ahead, range_changed_paths, NodeDiffFile, ObjectStore};
use crate::storage::{DbResult, LocalDb, RowExt};

/// Aggregate change counts for a node's branch-coordinate group. `files_changed`
/// (distinct changed paths) is the facet's presence signal; the optional `+`/`-`
/// totals are `None` when every contributing row recorded a NULL count (e.g. a
/// binary change), matching the `file_changes` schema's nullable columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeSummary {
    files_changed: i32,
    additions: Option<i32>,
    deletions: Option<i32>,
}

/// A node's resolved `base..tip` diff: per-file hunks plus rolled-up stats.
#[derive(Debug, Clone)]
pub struct NodeDiff {
    pub base_sha: String,
    pub tip_sha: String,
    pub integration_target: String,
    pub files: Vec<NodeDiffFile>,
    pub commits_ahead: i32,
    pub total_additions: i32,
    pub total_deletions: i32,
}

/// One aggregation row drawn from `file_changes`: (path, additions, deletions).
/// Status and previous_path are not needed for the count-only summary.
type ChangeRow = (String, Option<i32>, Option<i32>);

fn merge_counts(existing: Option<i32>, next: Option<i32>) -> Option<i32> {
    match (existing, next) {
        (Some(a), Some(b)) => Some(a + b),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Collapse raw rows into a summary: dedupe by path (summing `+`/`-` across a
/// path's rows, tolerating NULL), then count distinct paths.
fn summarize(rows: &[ChangeRow]) -> ChangeSummary {
    let mut per_path: Vec<(String, Option<i32>, Option<i32>)> = Vec::new();
    for (path, additions, deletions) in rows {
        if let Some(entry) = per_path.iter_mut().find(|(p, _, _)| p == path) {
            entry.1 = merge_counts(entry.1, *additions);
            entry.2 = merge_counts(entry.2, *deletions);
        } else {
            per_path.push((path.clone(), *additions, *deletions));
        }
    }

    let mut additions = None;
    let mut deletions = None;
    for (_, add, del) in &per_path {
        additions = merge_counts(additions, *add);
        deletions = merge_counts(deletions, *del);
    }
    ChangeSummary {
        files_changed: per_path.len() as i32,
        additions,
        deletions,
    }
}

/// Summarize the branch-coordinate group for a single node.
pub async fn node_change_summary(db: &LocalDb, job_id: &str) -> DbResult<ChangeSummary> {
    let job_id = job_id.to_string();
    let rows = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT fc.file_path, fc.additions, fc.deletions
                         FROM file_changes fc
                         JOIN jobs j ON fc.job_id = j.id
                         WHERE j.execution_id = (SELECT execution_id FROM jobs WHERE id = ?1)
                           AND j.branch = (SELECT branch FROM jobs WHERE id = ?1)
                         ORDER BY fc.file_path ASC",
                        (job_id.as_str(),),
                    )
                    .await?;
                let mut out: Vec<ChangeRow> = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((
                        row.text(0)?,
                        row.opt_i64(1)?.map(|v| v as i32),
                        row.opt_i64(2)?.map(|v| v as i32),
                    ));
                }
                Ok(out)
            })
        })
        .await?;
    Ok(summarize(&rows))
}

/// Summarize every top-level branch-owning node in an execution, aggregated over
/// jobs sharing its branch coordinate. Drives the node-tab strip's diff icons.
pub async fn execution_change_summaries(
    db: &LocalDb,
    execution_id: &str,
) -> DbResult<HashMap<String, ChangeSummary>> {
    let execution_id = execution_id.to_string();
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut owners: Vec<(String, String)> = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT id, branch FROM jobs
                     WHERE execution_id = ?1
                       AND parent_job_id IS NULL
                       AND branch IS NOT NULL",
                    (execution_id.as_str(),),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                owners.push((row.text(0)?, row.text(1)?));
            }

            let mut by_branch: HashMap<String, Vec<ChangeRow>> = HashMap::new();
            let mut rows = conn
                .query(
                    "SELECT j.branch, fc.file_path, fc.additions, fc.deletions
                     FROM file_changes fc
                     JOIN jobs j ON fc.job_id = j.id
                     WHERE j.execution_id = ?1 AND j.branch IS NOT NULL
                     ORDER BY fc.file_path ASC",
                    (execution_id.as_str(),),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let branch = row.text(0)?;
                by_branch.entry(branch).or_default().push((
                    row.text(1)?,
                    row.opt_i64(2)?.map(|v| v as i32),
                    row.opt_i64(3)?.map(|v| v as i32),
                ));
            }

            let mut out: HashMap<String, ChangeSummary> = HashMap::new();
            for (job_id, branch) in owners {
                let summary = by_branch
                    .get(&branch)
                    .map(|rows| summarize(rows))
                    .unwrap_or(ChangeSummary {
                        files_changed: 0,
                        additions: None,
                        deletions: None,
                    });
                out.insert(job_id, summary);
            }
            Ok(out)
        })
    })
    .await
}

/// Job + project coordinates needed to resolve a node's diff range.
struct DiffCoords {
    branch: Option<String>,
    execution_id: Option<String>,
    repo_path: String,
    integration_target: String,
}

async fn load_diff_coords(db: &LocalDb, job_id: &str) -> DbResult<Option<DiffCoords>> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            // `base_branch` is the branch this node's work merges into: the parent
            // issue's branch for a stacked child, the project default otherwise.
            let mut rows = conn
                .query(
                    "SELECT j.branch, j.execution_id, p.repo_path,
                            COALESCE(j.base_branch, p.default_branch, 'main')
                     FROM jobs j JOIN projects p ON j.project_id = p.id
                     WHERE j.id = ?1 LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(DiffCoords {
                branch: row.opt_text(0)?,
                execution_id: row.opt_text(1)?,
                repo_path: row.text(2)?,
                integration_target: row.text(3)?,
            }))
        })
    })
    .await
}

/// The live range a branch's own work occupies: its fork point from the
/// integration target, and its current head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchRange {
    pub base: String,
    pub tip: String,
    /// The integration target's head the merge base was taken against.
    pub target_head: String,
}

/// Resolve what a branch itself changed, live from the store at read time.
///
/// Both endpoints are computed now: the branch bookmark's current commit, and
/// its merge base with the integration target's current commit. That merge base
/// is the branch's true fork point no matter how the target has moved.
///
/// The recorded alternatives — `jobs.base_commit` and `jobs.pack_anchor` — are
/// the coordinate a branch was cut at, and they do not track a base advance.
/// Diffing from a stale one absorbs every commit the target merged in the
/// meantime, which is how a +350/-62 branch renders as +6k/-3k (CAIRN-3150). No
/// live diff reads those rows; this function resolves its fork point.
///
/// `integration_target` is what `jobs.base_branch` records. An unresolvable
/// endpoint is an error, never a silent fall back to a recorded coordinate.
///
/// A pure read: resolution runs in process over one settled operation (a
/// split operation log is refused, not merged), and a project with no branch
/// store yet is reported as having no live range rather than given one. That
/// is why `_jj_binary_path` goes unused: no jj command runs here.
pub async fn live_branch_range(
    _jj_binary_path: &str,
    config_dir: &Path,
    repo_path: &Path,
    branch: &str,
    integration_target: &str,
) -> Result<BranchRange, String> {
    let repository = crate::jj::project_store_dir(config_dir, repo_path);
    if !crate::jj::is_jj_dir(&repository) {
        return Err(format!(
            "no branch store exists for {} yet, so `{branch}` has no live range; reading does \
             not create one",
            repo_path.display()
        ));
    }
    let resolved = cairn_vcs::merge_base(&repository, branch, integration_target)
        .await
        .map_err(|error| format!("resolving '{branch}' against '{integration_target}': {error}"))?;
    Ok(BranchRange {
        base: resolved.base,
        tip: resolved.left,
        target_head: resolved.right,
    })
}

/// The live range a job's own work occupies, resolved from its durable row's
/// *names* rather than its recorded commit.
///
/// This is the job-scoped form of [`live_branch_range`], and it is what every
/// surface asking "what did this node change" resolves its base through: the
/// rendered diff, the review-cadence impact gate, and the write-check impact
/// gate. `jobs.branch` and `jobs.base_branch` are names, so they cannot go
/// stale the way `jobs.base_commit` does; both endpoints are computed from the
/// store now.
///
/// `Ok(None)` means the job has no branch of its own and therefore has no
/// range. An unresolvable endpoint is an error, never a silent fall back to a
/// recorded coordinate.
pub async fn live_job_branch_range(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
) -> Result<Option<BranchRange>, String> {
    let Some(coords) = load_diff_coords(db, job_id)
        .await
        .map_err(|error| format!("loading node diff coordinates: {error}"))?
    else {
        return Ok(None);
    };
    let Some(branch) = coords.branch.as_deref() else {
        return Ok(None);
    };
    live_branch_range(
        jj_binary_path,
        config_dir,
        Path::new(&coords.repo_path),
        branch,
        &coords.integration_target,
    )
    .await
    .map(Some)
}

/// The range `head` occupies on this job's integration target as the store
/// holds it now: [`live_job_branch_range`] for a named commit rather than the
/// job's branch, so it still answers for a head the branch has since left, as
/// a merge that moved the branch onto the commit it landed leaves it.
///
/// `Ok(None)` means the job has no coordinates. A `base` equal to `head` means
/// the target already contains `head`, so the store no longer says what it
/// changed.
pub async fn job_range_at_head(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
    head: &str,
) -> Result<Option<BranchRange>, String> {
    let Some(coords) = load_diff_coords(db, job_id)
        .await
        .map_err(|error| format!("loading node diff coordinates: {error}"))?
    else {
        return Ok(None);
    };
    live_branch_range(
        jj_binary_path,
        config_dir,
        Path::new(&coords.repo_path),
        head,
        &coords.integration_target,
    )
    .await
    .map(Some)
}

struct ArchivedRange {
    base: String,
    tip: String,
    landing_job: Option<String>,
    landing_target: Option<String>,
    landing_source_tip: Option<String>,
}

/// Read coordinates before choosing a range; loading the pack is only necessary
/// if the archive is selected.
async fn load_execution_history(
    db: &LocalDb,
    execution_id: &str,
) -> DbResult<Option<ArchivedRange>> {
    db.query_opt(
        "SELECT base_sha, tip_sha, landing_job_id, landing_target, landing_source_tip
           FROM execution_history WHERE execution_id = ?1",
        (execution_id.to_string(),),
        |row| {
            Ok(ArchivedRange {
                base: row.text(0)?,
                tip: row.text(1)?,
                landing_job: row.opt_text(2)?,
                landing_target: row.opt_text(3)?,
                landing_source_tip: row.opt_text(4)?,
            })
        },
    )
    .await
}

/// A node's own work as a store plus the `base..tip` range it occupies: live
/// from the branch store, or from the archived range pack after teardown.
pub struct ResolvedNodeRange {
    pub store: ObjectStore,
    pub base_sha: String,
    pub tip_sha: String,
    pub integration_target: String,
    pub branch: Option<String>,
    /// Head of the integration target for a live range; absent for an archive.
    pub target_head: Option<String>,
}

struct NodeRangeCoords {
    repo: PathBuf,
    pack: Option<(Vec<u8>, Vec<u8>)>,
    base_sha: String,
    tip_sha: String,
    integration_target: String,
    branch: Option<String>,
    target_head: Option<String>,
}

impl NodeRangeCoords {
    fn open(self) -> Result<ResolvedNodeRange, String> {
        let store = ObjectStore::new(&self.repo, self.pack)
            .map_err(|error| format!("building node diff object store: {error}"))?;
        Ok(ResolvedNodeRange {
            store,
            base_sha: self.base_sha,
            tip_sha: self.tip_sha,
            integration_target: self.integration_target,
            branch: self.branch,
            target_head: self.target_head,
        })
    }
}

/// Resolve the endpoints used by every node diff view. `Ok(None)` means
/// neither the live branch nor archived history provides a range.
pub async fn resolve_node_range(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
) -> Result<Option<ResolvedNodeRange>, String> {
    resolve_node_coordinates(db, job_id, jj_binary_path, config_dir)
        .await?
        .map(NodeRangeCoords::open)
        .transpose()
}

async fn resolve_node_coordinates(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
) -> Result<Option<NodeRangeCoords>, String> {
    let Some(coords) = load_diff_coords(db, job_id)
        .await
        .map_err(|e| format!("loading node diff coordinates: {e}"))?
    else {
        return Ok(None);
    };
    let repo = Path::new(&coords.repo_path);
    let live = match coords.branch.as_deref() {
        Some(branch) => live_branch_range(
            jj_binary_path,
            config_dir,
            repo,
            branch,
            &coords.integration_target,
        )
        .await
        .map(Some),
        None => Ok(None),
    };

    let archived = match coords.execution_id.as_deref() {
        Some(execution_id) => load_execution_history(db, execution_id)
            .await
            .map_err(|e| format!("loading execution history: {e}"))?,
        None => None,
    };
    let own_landing = archived
        .as_ref()
        .filter(|range| range.landing_job.as_deref() == Some(job_id));
    let legacy = archived
        .as_ref()
        .filter(|range| range.landing_job.is_none());
    let usable_legacy = legacy.filter(|range| range.base != range.tip);
    use crate::merge_requests::landing_journal::{recorded_node_landing_range, NodeLanding};

    let live_tip = match &live {
        Ok(Some(range)) if range.base != range.tip => Some(range.tip.as_str()),
        _ => None,
    };
    let (landing, genuinely_live) = if let Some(range) = own_landing {
        (
            None,
            live_tip
                .zip(range.landing_source_tip.as_deref())
                .is_some_and(|(tip, source)| tip != range.tip && tip != source),
        )
    } else if usable_legacy.is_some() && live_tip.is_none() {
        // A torn-down legacy archive with a range needs no landing proof.
        (None, false)
    } else {
        // Bridge the interval between landing and teardown, missing history,
        // and older rows that archived the already-moved bookmark's empty
        // range. This proof requires the merge record and local Git objects.
        match recorded_node_landing_range(
            db,
            job_id,
            repo,
            config_dir,
            Default::default(),
            live_tip,
        )
        .await
        {
            Ok(NodeLanding::NotLanded) => (None, live_tip.is_some()),
            Ok(NodeLanding::NewLiveWork) => (None, true),
            Ok(NodeLanding::Proved(range)) => (Some(range), false),
            Err(_) if usable_legacy.is_some() => (None, false),
            Err(error) => return Err(error),
        }
    };
    let (base_sha, tip_sha, integration_target, pack, target_head) = if genuinely_live {
        let Ok(Some(range)) = live else {
            unreachable!()
        };
        (
            range.base,
            range.tip,
            coords.integration_target,
            None,
            Some(range.target_head),
        )
    } else if let Some(range) = own_landing
        .or(usable_legacy)
        .or_else(|| legacy.filter(|_| landing.is_none()))
    {
        let pack = crate::storage::events::load_execution_pack(
            db,
            coords
                .execution_id
                .as_deref()
                .expect("archive has an execution"),
        )
        .await
        .map_err(|e| format!("loading execution archive pack: {e}"))?;
        (
            range.base.clone(),
            range.tip.clone(),
            range
                .landing_target
                .clone()
                .unwrap_or(coords.integration_target),
            pack,
            None,
        )
    } else if let Some(range) = landing {
        (range.base, range.tip, range.target, None, None)
    } else {
        match live {
            Ok(Some(range)) => (
                range.base,
                range.tip,
                coords.integration_target,
                None,
                Some(range.target_head),
            ),
            Ok(None) => return Ok(None),
            Err(error) => return Err(error),
        }
    };
    Ok(Some(NodeRangeCoords {
        repo: PathBuf::from(coords.repo_path),
        pack,
        base_sha,
        tip_sha,
        integration_target,
        branch: coords.branch,
        target_head,
    }))
}

/// The paths a node's own work changes, without rendering any patch: the cheap
/// presence answer for "does this file have a diff". Same range, and so the same
/// paths, as [`node_base_tip_diff`].
pub async fn node_changed_paths(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
) -> Result<Option<Vec<String>>, String> {
    let Some(range) = resolve_node_range(db, job_id, jj_binary_path, config_dir).await? else {
        return Ok(None);
    };
    range_changed_paths(&range.store, &range.base_sha, &range.tip_sha).map(Some)
}

/// Resolve and render a node's own work as a diff. Returns `Ok(None)` when
/// neither the live store nor archived execution history supplies a coherent
/// base/tip pair.
pub async fn node_base_tip_diff(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
) -> Result<Option<NodeDiff>, String> {
    let Some(range) = resolve_node_coordinates(db, job_id, jj_binary_path, config_dir).await?
    else {
        return Ok(None);
    };
    tokio::task::spawn_blocking(move || {
        render_node_range(range.open()?, None).map(|(diff, _)| Some(diff))
    })
    .await
    .map_err(|error| format!("rendering node range: {error}"))?
}

fn render_node_range(
    range: ResolvedNodeRange,
    patch_budget: Option<usize>,
) -> Result<(NodeDiff, bool), String> {
    let (files, has_patches) = cairn_codec::diff::render_range_file_diffs_with_patch_budget(
        &range.store,
        &range.base_sha,
        &range.tip_sha,
        patch_budget,
    )?;
    let total_additions = files.iter().map(|f| f.additions as i32).sum();
    let total_deletions = files.iter().map(|f| f.deletions as i32).sum();
    let commits_ahead = count_commits_ahead(&range.store, &range.base_sha, &range.tip_sha);

    Ok((
        NodeDiff {
            base_sha: range.base_sha,
            tip_sha: range.tip_sha,
            integration_target: range.integration_target,
            files,
            commits_ahead,
            total_additions,
            total_deletions,
        },
        has_patches,
    ))
}

const DIFF_CACHE_BYTES: usize = 128 * 1024 * 1024;
const DIFF_CACHE_ENTRIES: usize = 64;
const CACHEABLE_PATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(PartialEq, Eq)]
struct DiffCacheKey {
    config_dir: PathBuf,
    job_id: String,
    base_sha: String,
    tip_sha: String,
    integration_target: String,
}

struct DiffCacheEntry {
    key: DiffCacheKey,
    diff: Arc<NodeDiff>,
    has_patches: bool,
    bytes: usize,
}

#[derive(Default)]
struct DiffCache {
    entries: VecDeque<DiffCacheEntry>,
    bytes: usize,
}

impl DiffCache {
    fn get(&mut self, key: &DiffCacheKey, want_patches: bool) -> Option<Arc<NodeDiff>> {
        let index = self
            .entries
            .iter()
            .position(|entry| &entry.key == key && (!want_patches || entry.has_patches))?;
        let entry = self.entries.remove(index)?;
        let diff = Arc::clone(&entry.diff);
        self.entries.push_back(entry);
        Some(diff)
    }

    fn insert(&mut self, entry: DiffCacheEntry) {
        if entry.bytes > DIFF_CACHE_BYTES {
            return;
        }
        if let Some(index) = self.entries.iter().position(|old| old.key == entry.key) {
            let old = &self.entries[index];
            if old.has_patches && !entry.has_patches {
                return;
            }
            self.bytes -= old.bytes;
            self.entries.remove(index);
        }
        while self.bytes + entry.bytes > DIFF_CACHE_BYTES
            || self.entries.len() >= DIFF_CACHE_ENTRIES
        {
            if let Some(old) = self.entries.pop_front() {
                self.bytes -= old.bytes;
            }
        }
        self.bytes += entry.bytes;
        self.entries.push_back(entry);
    }
}

fn cache_entry(key: DiffCacheKey, diff: &Arc<NodeDiff>, has_patches: bool) -> DiffCacheEntry {
    let bytes = cached_diff_bytes(diff);
    if bytes > DIFF_CACHE_BYTES && has_patches {
        // Do not copy the potentially large patch strings when keeping its rows.
        let summary = NodeDiff {
            base_sha: diff.base_sha.clone(),
            tip_sha: diff.tip_sha.clone(),
            integration_target: diff.integration_target.clone(),
            files: diff
                .files
                .iter()
                .map(|file| NodeDiffFile {
                    path: file.path.clone(),
                    previous_path: file.previous_path.clone(),
                    status: file.status.clone(),
                    additions: file.additions,
                    deletions: file.deletions,
                    patch: String::new(),
                    binary: file.binary,
                    old_size: file.old_size,
                    new_size: file.new_size,
                })
                .collect(),
            commits_ahead: diff.commits_ahead,
            total_additions: diff.total_additions,
            total_deletions: diff.total_deletions,
        };
        return DiffCacheEntry {
            key,
            bytes: cached_diff_bytes(&summary),
            diff: Arc::new(summary),
            has_patches: false,
        };
    }
    DiffCacheEntry {
        key,
        diff: Arc::clone(diff),
        has_patches,
        bytes,
    }
}

fn cached_diff_bytes(diff: &NodeDiff) -> usize {
    diff.files.capacity() * std::mem::size_of::<NodeDiffFile>()
        + diff
            .files
            .iter()
            .map(|file| {
                file.path.capacity()
                    + file.previous_path.as_ref().map_or(0, String::capacity)
                    + file.status.capacity()
                    + file.patch.capacity()
            })
            .sum::<usize>()
}

/// Read shared file rows for an artifact or issue. The resolved commit pair
/// changes when the head or fork point moves, so there is no freshness clock.
/// Normal reads retain only rows when the patch exceeds the cache budget;
/// explicitly requested patches are never subject to that retention budget.
pub async fn node_cached_diff(
    db: &LocalDb,
    job_id: &str,
    jj_binary_path: &str,
    config_dir: &Path,
    want_patches: bool,
) -> Result<Option<Arc<NodeDiff>>, String> {
    static CACHE: std::sync::LazyLock<Mutex<DiffCache>> =
        std::sync::LazyLock::new(|| Mutex::new(DiffCache::default()));

    let Some(range) = resolve_node_coordinates(db, job_id, jj_binary_path, config_dir).await?
    else {
        return Ok(None);
    };
    let key = DiffCacheKey {
        config_dir: config_dir.to_path_buf(),
        job_id: job_id.to_string(),
        base_sha: range.base_sha.clone(),
        tip_sha: range.tip_sha.clone(),
        integration_target: range.integration_target.clone(),
    };
    if let Some(diff) = CACHE.lock().unwrap().get(&key, want_patches) {
        return Ok(Some(diff));
    }
    tokio::task::spawn_blocking(move || {
        let budget = (!want_patches).then_some(CACHEABLE_PATCH_BYTES);
        let (diff, has_patches) = render_node_range(range.open()?, budget)?;
        let diff = Arc::new(diff);
        let entry = cache_entry(key, &diff, has_patches);
        CACHE.lock().unwrap().insert(entry);
        Ok(Some(diff))
    })
    .await
    .map_err(|error| format!("rendering cached node range: {error}"))?
}

/// Write a range fixture whose binary sorts between text files. The last
/// file carries a unique grep needle, after enough patch lines to require paging.
#[cfg(feature = "test-utils")]
pub fn write_wide_diff_fixture(root: &Path) {
    for index in 0..73 {
        let path = root.join(format!("change-{index:02}.txt"));
        let contents = match index {
            36 => b"\0binary\n".to_vec(),
            72 => b"wide-diff-last-needle\n".to_vec(),
            _ => (0..100)
                .map(|line| format!("fixture {index:02} line {line:03}\n"))
                .collect::<String>()
                .into_bytes(),
        };
        std::fs::write(path, contents).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarize_reports_none_when_all_counts_null() {
        let rows = vec![
            ("bin.dat".to_string(), None, None),
            ("bin2.dat".to_string(), None, None),
        ];
        let summary = summarize(&rows);
        assert_eq!(summary.files_changed, 2);
        assert_eq!(summary.additions, None);
        assert_eq!(summary.deletions, None);
    }

    #[test]
    fn summarize_empty_is_zero() {
        let summary = summarize(&[]);
        assert_eq!(summary.files_changed, 0);
        assert_eq!(summary.additions, None);
        assert_eq!(summary.deletions, None);
    }

    mod db {
        use super::super::*;

        async fn migrated_db() -> LocalDb {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.keep().join("cairn-node-diff.db");
            let db = LocalDb::open_migrated_for_test(path).await.unwrap();
            db
        }

        /// Seed a project/execution plus an owner job on `branch` and an
        /// inheriting child job. The owner records `main` as its integration
        /// target; the diff range is computed live against that branch.
        async fn seed_worktree_group(db: &LocalDb, repo_path: &str, branch: &str) {
            let repo_path = repo_path.to_string();
            let branch = branch.to_string();
            db.write(move |conn| {
                let repo_path = repo_path.clone();
                let branch = branch.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                         VALUES ('proj','ws','P','p',?1,'main',1,1)",
                        (repo_path.as_str(),),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('exec','r','running',1)",
                        (),
                    )
                    .await?;
                    // Owner job: earliest created, carries the integration target.
                    conn.execute(
                        "INSERT INTO jobs(id, execution_id, project_id, parent_job_id, branch, base_branch, status, created_at, updated_at)
                         VALUES ('owner','exec','proj',NULL,?1,'main','complete',1,1)",
                        (branch.as_str(),),
                    )
                    .await?;
                    // Inheriting child records its parent coordinate, created later.
                    conn.execute(
                        "INSERT INTO jobs(id, execution_id, project_id, parent_job_id, branch, status, created_at, updated_at)
                         VALUES ('child','exec','proj','owner',?1,'complete',2,2)",
                        (branch.as_str(),),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }

        async fn insert_file_change(
            db: &LocalDb,
            id: &str,
            job_id: &str,
            file_path: &str,
            additions: Option<i64>,
            deletions: Option<i64>,
        ) {
            let id = id.to_string();
            let job_id = job_id.to_string();
            let file_path = file_path.to_string();
            db.write(move |conn| {
                let id = id.clone();
                let job_id = job_id.clone();
                let file_path = file_path.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO file_changes(id, job_id, file_path, status, additions, deletions, created_at)
                         VALUES (?1,?2,?3,'modified',?4,?5,1)",
                        (id.as_str(), job_id.as_str(), file_path.as_str(), additions, deletions),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }

        #[tokio::test]
        #[serial_test::serial(jj)]
        async fn a_live_range_read_never_creates_the_store() {
            let Some(bin) = crate::jj::tests::jj_bin() else {
                eprintln!("skipping a_live_range_read_never_creates_the_store: jj not resolvable");
                return;
            };
            let home = tempfile::tempdir().unwrap();
            let project = tempfile::tempdir().unwrap();
            crate::jj::tests::init_project(project.path());

            let db = migrated_db().await;
            seed_worktree_group(&db, project.path().to_str().unwrap(), "main").await;
            db.execute(
                "UPDATE jobs SET execution_id = NULL, recipe_node_id = NULL WHERE id = 'owner'",
                (),
            )
            .await
            .unwrap();

            let store = crate::jj::project_store_dir(home.path(), project.path());
            assert!(
                !crate::jj::is_jj_dir(&store),
                "the fixture must start without a managed store"
            );

            live_job_branch_range(&db, "owner", &bin, home.path())
                .await
                .expect_err("a project with no store has no live range");
            assert!(
                !store.exists(),
                "a read must not create or import the managed store"
            );
        }

        #[tokio::test]
        async fn change_summary_aggregates_across_branch_children() {
            let db = migrated_db().await;
            seed_worktree_group(&db, "/repo", "agent/test").await;
            // The owner delegated all writes: every row is under the child job.
            insert_file_change(&db, "fc1", "child", "a.rs", Some(5), Some(1)).await;
            insert_file_change(&db, "fc2", "child", "a.rs", Some(2), None).await;
            insert_file_change(&db, "fc3", "child", "bin.dat", None, None).await;

            let summary = node_change_summary(&db, "owner").await.unwrap();
            assert_eq!(summary.files_changed, 2, "a.rs deduped + bin.dat");
            assert_eq!(summary.additions, Some(7));
            assert_eq!(summary.deletions, Some(1));
        }

        #[tokio::test]
        async fn execution_summaries_map_owner_when_only_child_wrote() {
            let db = migrated_db().await;
            seed_worktree_group(&db, "/repo", "agent/test").await;
            insert_file_change(&db, "fc1", "child", "a.rs", Some(3), Some(0)).await;

            let map = execution_change_summaries(&db, "exec").await.unwrap();
            assert_eq!(map.len(), 1, "one owner node");
            let owner = map.get("owner").expect("owner present");
            assert_eq!(owner.files_changed, 1);
            assert_eq!(owner.additions, Some(3));
            assert!(!map.contains_key("child"), "children are not owner nodes");
        }

        #[tokio::test]
        async fn node_diff_and_paths_explain_a_missing_store() {
            let db = migrated_db().await;
            // The repository path points nowhere on disk and there is no
            // execution history, so neither endpoint resolves and the surface
            // reports the diff as unavailable rather than inventing a base.
            seed_worktree_group(&db, "/nonexistent/repo", "agent/test").await;
            let diff = node_base_tip_diff(&db, "owner", "", std::path::Path::new("/tmp"))
                .await
                .unwrap_err();
            assert!(diff.contains("no branch store exists"), "{diff}");
            let paths = node_changed_paths(&db, "owner", "", std::path::Path::new("/tmp"))
                .await
                .unwrap_err();
            assert_eq!(paths, diff, "the paths lookup resolves the same range");
        }
    }
}
