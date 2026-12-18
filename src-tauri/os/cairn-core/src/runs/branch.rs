//! Branch and revision authority for managed checkouts.
//!
//! Raw branch values intentionally stay raw for blob reads: jj can resolve
//! bookmarks, commit ids, and change ids directly. Node/task URIs are sugar that
//! resolves through the job row to its recorded branch and checkout.

use std::path::{Path, PathBuf};

use cairn_db::turso::params;
use cairn_uri::{parse_uri, CairnResource};

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::run_context::{self, RunContext};
use cairn_core_base::storage::RowExt;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BranchResolution {
    pub project_id: String,
    /// Runner-owned jj operation repository used for coordinate mutation.
    pub repository_path: PathBuf,
    /// Git object database used by immutable read overlays.
    pub object_repository_path: PathBuf,
    pub rev: String,
    pub commit_id: String,
    pub default_commit_id: String,
    /// The project's configured default branch, which `rev` names when the
    /// caller asked for `main`.
    pub default_branch: String,
}

/// Resolve the runner-owned store lock from authenticated run identity. Process
/// cwd is deliberately irrelevant: it is only a scratch residence.
pub async fn resolve_store_lock(
    orch: &crate::orchestrator::Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
) -> Option<std::path::PathBuf> {
    resolve_current_for_read(orch, request)
        .await
        .ok()
        .map(|resolution| resolution.repository_path)
}

/// Resolve the durable logical coordinate owned by the current run. This is the
/// ordinary project-content authority. Process cwd has no role in identity or
/// coordinate resolution.
pub async fn resolve_current_for_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<BranchResolution, String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    resolve_run_coordinate(orch, run, db).await
}

/// [`resolve_current_for_read`] for a run named by id rather than by an agent
/// request: what a launch reads the project's own content at, before the run's
/// session exists to ask.
pub(crate) async fn resolve_current_for_run(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<BranchResolution, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let run = run_context::lookup_run_by_id(&db, run_id).await?;
    resolve_run_coordinate(orch, run, db).await
}

async fn resolve_run_coordinate(
    orch: &Orchestrator,
    run: RunContext,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
) -> Result<BranchResolution, String> {
    let project = project_context_by_id_in_db(&db, &orch.config_dir, &run.project_id).await?;
    let job_id = run.job_id.clone();
    let coordinates = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT branch, base_branch FROM jobs WHERE id = ?1 LIMIT 1",
                        params![job_id],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok::<_, cairn_core_base::storage::DbError>((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                        ))
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or((None, None));
    let own_branch = coordinates.0.clone();
    let rev = resolve_job_rev(coordinates.0, coordinates.1, &project.default_branch);
    let project_path = project
        .project_path
        .ok_or_else(|| format!("project '{}' has no local repository", project.project_id))?;
    let repository_path = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_path);
    let commit_id = match cairn_vcs::resolve_coordinate(&repository_path, &rev).await {
        Ok(commit_id) => commit_id,
        Err(error) => {
            let mut error = map_own_coordinate_error(error, &rev, own_branch.as_deref());
            match &mut error {
                BranchRefResolutionError::OwnBranchLost { .. } => log::error!(
                    "run {} (job {}) lost its own branch `{rev}`: it no longer resolves in {}",
                    run.run_id,
                    run.job_id,
                    repository_path.display()
                ),
                BranchRefResolutionError::UnsettledStore { own_head, .. }
                    if own_branch.as_deref() == Some(rev.as_str()) =>
                {
                    *own_head = last_accepted_head(&db, &project.project_id, &rev).await;
                }
                _ => {}
            }
            return Err(error.to_string());
        }
    };
    let default_commit_id =
        resolve_default_for_read(&repository_path, &project.default_branch, &commit_id).await;
    Ok(BranchResolution {
        project_id: project.project_id,
        repository_path,
        object_repository_path: project_path,
        rev,
        commit_id,
        default_commit_id,
        default_branch: project.default_branch,
    })
}

/// A project's own repository: what a run batch's `ColocatedPath` names, and
/// what its version-control store is derived from.
pub(crate) async fn project_repository_path(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<PathBuf, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project = project_context_by_id_in_db(&db, &orch.config_dir, project_id).await?;
    project
        .project_path
        .ok_or_else(|| format!("project '{project_id}' has no local repository"))
}

/// The calling run's project and the branch its job's work merges into
/// (`jobs.base_branch`: the parent issue's branch for a stacked child), or
/// `None` when the job records none and so merges into the project default.
/// The same coordinate node `/diff` measures a branch against.
pub async fn current_base_branch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<(String, Option<String>), String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    let job_id = run.job_id.clone();
    let base = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT base_branch FROM jobs WHERE id = ?1 LIMIT 1",
                        params![job_id],
                    )
                    .await?;
                Ok::<_, cairn_core_base::storage::DbError>(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .filter(|base| !base.trim().is_empty());
    Ok((run.project_id, base))
}

/// The integration coordinate against which a publication was interpreted.
/// Keep the declaration as well as its resolved name: changing from an inherited
/// target to an explicit one invalidates work even if both currently name one tip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationBase {
    pub branch: String,
    pub commit: String,
    declared: Option<String>,
    default_branch: String,
}

impl PublicationBase {
    /// The base a managed branch was prepared against, read from the one
    /// relationship its preparation captured, so publication validates exactly
    /// the coordinate preparation installed.
    pub fn from_prepared(
        prepared: &crate::orchestrator::base_advance::preparation::PreparedBranch,
    ) -> Self {
        Self {
            branch: prepared.base_branch().to_string(),
            commit: prepared.base_commit.clone(),
            declared: prepared.declared_base(),
            default_branch: prepared.project_default().to_string(),
        }
    }
}

/// A declared base as preparation reads it: trimmed, and an empty declaration
/// is no declaration. Both capture paths normalize alike, so whitespace in a
/// row can never make the same relationship compare unequal.
fn normalized_base(declared: Option<String>) -> Option<String> {
    declared
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

pub async fn capture_publication_base(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resolution: &BranchResolution,
) -> Result<PublicationBase, String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
    if run.project_id != resolution.project_id {
        return Err("publication belongs to a different project".to_string());
    }
    let job_id = run.job_id;
    let declared = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT base_branch FROM jobs WHERE id = ?1 LIMIT 1",
                        params![job_id],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row("publication job is missing".to_string())
                })?;
                row.opt_text(0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let declared = normalized_base(declared);
    let project =
        project_context_by_id_in_db(&db, &orch.config_dir, &resolution.project_id).await?;
    let branch = declared
        .clone()
        .unwrap_or_else(|| project.default_branch.clone());
    let commit = cairn_vcs::resolve_coordinate(&resolution.repository_path, &branch)
        .await
        .map_err(|error| format!("publication base `{branch}` is unresolved: {error}"))?;
    Ok(PublicationBase {
        branch,
        commit,
        declared,
        default_branch: project.default_branch,
    })
}

/// Map a failure to resolve the run's OWN coordinate.
///
/// When that coordinate is the branch this job minted and it is simply absent,
/// nothing the session asks for can be served: every file read, file write, and
/// command resolves the same missing name. The generic "could not resolve" text
/// reads like a typo the agent should fix, so it retries. This case gets its own
/// refusal saying the branch is gone, that the agent did not cause it, and what
/// to do instead.
fn map_own_coordinate_error(
    error: cairn_vcs::CoordinateResolutionError,
    requested: &str,
    own_branch: Option<&str>,
) -> BranchRefResolutionError {
    if matches!(error, cairn_vcs::CoordinateResolutionError::Absent { .. })
        && own_branch == Some(requested)
    {
        return BranchRefResolutionError::OwnBranchLost {
            branch: requested.to_string(),
        };
    }
    map_coordinate_error(error, requested)
}

/// The head most recently accepted onto `branch`, as its open pull request
/// records it (`record_accepted_branch_head`): a commit id an agent can still
/// name while the branch name itself does not resolve. `None` when no open
/// pull request tracks the branch or the lookup fails.
async fn last_accepted_head(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    branch: &str,
) -> Option<String> {
    db.query_opt(
        "SELECT head_sha FROM merge_requests
         WHERE project_id = ?1 AND source_branch = ?2 AND status = 'open'
           AND head_sha IS NOT NULL
         ORDER BY updated_at DESC LIMIT 1",
        (project_id.to_string(), branch.to_string()),
        |row| row.text(0),
    )
    .await
    .ok()
    .flatten()
}

/// The coordinate a job's own reads and writes address: the branch it minted,
/// else the base it was launched from, else the project default.
///
/// A job with no branch of its own is not automatically on the default branch:
/// under the base branch target it works directly on `base_branch`, which for a
/// child issue is its parent's integration branch. Falling straight through to
/// the project default would silently write to the wrong branch.
fn resolve_job_rev(
    branch: Option<String>,
    base_branch: Option<String>,
    default_branch: &str,
) -> String {
    branch
        .or(base_branch)
        .unwrap_or_else(|| default_branch.to_string())
}

/// The default branch's commit for a read, degrading to the commit already
/// resolved rather than failing the read.
///
/// A read needs the default branch only as the base its content overlay is
/// cached against; the bytes it serves come from `commit_id`. Propagating a
/// failure here is how one conflicted default branch took out runs, file reads,
/// AND stored patch views at the same moment — three surfaces that share nothing
/// except this resolution, all failing at once and destroying the ability to
/// diagnose any of them. A read that can be served from an unambiguous commit is
/// served.
async fn resolve_default_for_read(
    repository_path: &Path,
    default_branch: &str,
    commit_id: &str,
) -> String {
    match cairn_vcs::resolve_coordinate(repository_path, default_branch).await {
        Ok(default_commit_id) => default_commit_id,
        Err(error) => {
            log::warn!(
                "default branch `{default_branch}` did not resolve ({error}); serving this read \
                 from {commit_id} alone"
            );
            commit_id.to_string()
        }
    }
}

/// What naming a revision authorizes a demand capture (a configured check or a
/// verdict-only `run branch:`) to do with it.
///
/// Decided from the request's form and the project's live jobs before anything
/// resolves, never from where a commit happens to sit: a commit id equal to a
/// managed branch's head is still an exact snapshot, and grants no authority to
/// prepare that branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RevisionAuthority {
    /// A branch a live job owns, named directly or through a node URI, whether
    /// the requester's own or another owner's. Capturing it first prepares the
    /// branch against its declared integration target.
    Managed {
        branch: String,
        /// The job a node URI named. `None` for a bare branch name, whose
        /// canonical live owner the preparer chooses.
        owner_job_id: Option<String>,
    },
    /// A revision captured exactly as it stands: never prepared, repaired, or
    /// otherwise mutated.
    Exact {
        rev: String,
        kind: ExactRevisionKind,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExactRevisionKind {
    /// The project's default branch, which `main` names whatever it is called.
    IntegrationBaseline,
    /// A full or abbreviated commit id.
    Commit,
    /// Anything else: a branch no live job owns, a change id, a revset.
    UnmanagedRef,
}

impl RevisionAuthority {
    /// The name the store resolves for this revision.
    pub fn rev(&self) -> &str {
        match self {
            Self::Managed { branch, .. } => branch,
            Self::Exact { rev, .. } => rev,
        }
    }
}

/// A requested revision bound to its project and to what naming it authorizes.
#[derive(Debug, Clone)]
pub struct TypedRevision {
    pub project_id: String,
    /// The project's checkout, whose object database holds every commit.
    pub project_path: PathBuf,
    pub default_branch: String,
    /// The text the caller supplied, for refusals.
    pub(crate) requested: String,
    pub(crate) authority: RevisionAuthority,
}

/// The project a request's bare refs resolve in.
#[derive(Clone, Copy)]
pub(crate) enum RevisionScope<'a> {
    /// The calling run's project. A node URI resolves in its own project.
    Caller(&'a McpCallbackRequest),
    /// One project, which a node URI must belong to as well: quietly
    /// substituting another project's branch would answer a different question.
    Project(&'a str),
}

/// Classify the revision a check or a branch-scoped run names, taking every form
/// `read ?branch=` takes: a branch name (`main` standing for the project's
/// default branch), a commit or change id, or a node URI standing for the
/// branch that node recorded.
///
/// Resolves nothing in the store. This is the first step of a capture, so the
/// authority is fixed before any configuration, changed-file set, cache entry,
/// observation, or checkout depends on it.
pub(crate) async fn resolve_typed_revision(
    orch: &Orchestrator,
    scope: RevisionScope<'_>,
    requested: &str,
) -> Result<TypedRevision, BranchRefResolutionError> {
    let unresolvable = |diagnostic: String| BranchRefResolutionError::Unresolvable {
        requested: requested.to_string(),
        diagnostic,
    };
    let trimmed = requested.trim();
    if trimmed.is_empty() {
        return Err(BranchRefResolutionError::Invalid {
            requested: requested.to_string(),
        });
    }
    let (project, named_node, rev) = match resolve_node_uri(orch, trimmed)
        .await
        .map_err(unresolvable)?
    {
        Some(job) => {
            if let RevisionScope::Project(project_id) = scope {
                if job.project_id != project_id {
                    return Err(unresolvable(format!(
                        "it names a node of another project, and this request belongs to project \
                         '{project_id}'"
                    )));
                }
            }
            let branch = job
                .branch
                .filter(|branch| !branch.trim().is_empty())
                .ok_or_else(|| unresolvable("the node has no recorded branch".into()))?;
            let project = project_context_by_id(orch, &job.project_id)
                .await
                .map_err(unresolvable)?;
            (project, Some(job.job_id), branch)
        }
        None => {
            let project = match scope {
                RevisionScope::Caller(request) => project_context_for_request(orch, request).await,
                RevisionScope::Project(project_id) => project_context_by_id(orch, project_id).await,
            }
            .map_err(unresolvable)?;
            let rev = raw_read_rev(trimmed, &project);
            (project, None, rev)
        }
    };
    let project_path = project.project_path.clone().ok_or_else(|| {
        unresolvable(format!(
            "project '{}' has no local repository",
            project.project_id
        ))
    })?;
    let authority = if named_node.is_none() && rev == project.default_branch {
        RevisionAuthority::Exact {
            rev,
            kind: ExactRevisionKind::IntegrationBaseline,
        }
    } else if live_branch_owner(orch, &project.project_id, &rev)
        .await
        .map_err(unresolvable)?
        .is_some()
    {
        RevisionAuthority::Managed {
            branch: rev,
            owner_job_id: named_node,
        }
    } else {
        let kind = if named_node.is_none() && looks_like_commit_id(&rev) {
            ExactRevisionKind::Commit
        } else {
            ExactRevisionKind::UnmanagedRef
        };
        RevisionAuthority::Exact { rev, kind }
    };
    Ok(TypedRevision {
        project_id: project.project_id,
        project_path,
        default_branch: project.default_branch,
        requested: requested.to_string(),
        authority,
    })
}

/// A job's own branch as the managed revision that job owns: what a check of the
/// job's own head, and its turn-end review wave, prepare and capture. The job
/// names itself as owner, so its own declaration governs the base even after
/// its run has ended.
pub(crate) async fn resolve_own_branch_revision(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    job_id: &str,
) -> Result<TypedRevision, String> {
    let project = project_context_by_id(orch, project_id).await?;
    let project_path = project
        .project_path
        .clone()
        .ok_or_else(|| format!("project '{project_id}' has no local repository"))?;
    Ok(TypedRevision {
        project_id: project.project_id,
        project_path,
        default_branch: project.default_branch,
        requested: branch.to_string(),
        authority: RevisionAuthority::Managed {
            branch: branch.to_string(),
            owner_job_id: Some(job_id.to_string()),
        },
    })
}

/// The live job owning `branch`, by the predicate the preparer selects a
/// branch's owner with, so classification and preparation never disagree about
/// which branches are managed.
async fn live_branch_owner(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    crate::orchestrator::base_advance::preparation::live_branch_owner(&db, project_id, branch).await
}

/// A full or abbreviated hexadecimal commit id. Only a label: an id and an
/// unmanaged ref are both exact snapshots.
fn looks_like_commit_id(rev: &str) -> bool {
    (7..=64).contains(&rev.len()) && rev.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Why a capture is happening, which decides the preparation's budget.
/// A confirmed conflict wakes the producing branch owner through the shared
/// episode without opening a resolution session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CapturePurpose {
    Check,
    /// A durable check request, as the owner's carry note names it: its
    /// address, its suite, and who filed it.
    CheckRequest {
        named: String,
        /// The job that filed it, when a job did.
        requester_job_id: Option<String>,
    },
    /// The turn-end review wave of `job_id`, capturing its own head. A replay
    /// this capture installs must not withdraw the very wave capturing it.
    /// `carry` is [`CarryPolicy::WhenPatchChanges`] once the node has handed
    /// off, so a turn end does not move the head its reviewers were told of.
    ReviewWave {
        job_id: String,
        carry: crate::orchestrator::base_advance::preparation::CarryPolicy,
    },
    Run,
}

/// The preparation a managed capture ran, named in every result it produces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedCapture {
    pub(crate) branch: String,
    pub(crate) head_before: String,
    /// The commit judged. Equal to `head_before` when the branch already
    /// contained its base.
    pub(crate) head_after: String,
    /// The branch's declared integration target.
    pub(crate) base_branch: String,
    /// The exact commit of `base_branch` that `head_after` contains.
    pub(crate) base_commit: String,
    /// The Git tree object id of `head_after`. Not the logical tree hash checks
    /// key on; a result reports both under distinct names.
    pub(crate) git_tree: String,
    pub(crate) advanced: bool,
    /// Compare-and-swap attempts the preparation took.
    pub(crate) attempts: u32,
    /// Follow-up work an accepted install left incomplete, including a failed
    /// Git export. The coordinate stands regardless; the result says so.
    pub(crate) warnings: Vec<String>,
    /// The carry the preparation computed and did not install, because the
    /// branch's own patch replays onto it unchanged. `base_commit` is then the
    /// older base `head_after` contains, not the live base.
    pub(crate) declined_carry:
        Option<crate::orchestrator::base_advance::preparation::DeclinedCarry>,
}

/// Immutable checkout and integration coordinates of a managed run.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RunCompileCoordinates {
    pub(crate) project: String,
    pub(crate) base_ref: String,
    pub(crate) base: String,
    pub(crate) head: String,
}

/// Own-branch runs do not prepare a carry here. Find the fork of the
/// exact checkout without moving it.
pub async fn own_run_compile_coordinates(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resolution: &BranchResolution,
) -> Option<RunCompileCoordinates> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    if run.project_id != resolution.project_id {
        return None;
    }
    let (branch, base_ref) = db
        .read(move |conn| {
            let job_id = run.job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT branch, base_branch FROM jobs WHERE id = ?1",
                        params![job_id],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?)),
                    None => Ok((None, None)),
                }
            })
        })
        .await
        .ok()?;
    if branch.as_deref() != Some(resolution.rev.as_str()) {
        return None;
    }
    let base_ref = normalized_base(base_ref).unwrap_or_else(|| resolution.default_branch.clone());
    if base_ref != resolution.default_branch || base_ref == resolution.rev {
        return None;
    }
    let tip = cairn_vcs::resolve_coordinate(&resolution.repository_path, &base_ref)
        .await
        .ok()?;
    let fork = cairn_vcs::merge_base(&resolution.repository_path, &resolution.commit_id, &tip)
        .await
        .ok()?;
    Some(RunCompileCoordinates {
        project: resolution.project_id.clone(),
        base_ref,
        base: fork.base,
        head: resolution.commit_id.clone(),
    })
}

/// One immutable capture of a requested revision. Every later stage (contract,
/// changed files, cache, observation, checkout, result) reads `commit_id` from
/// here, and none resolves the requested name again.
#[derive(Debug, Clone)]
pub struct CapturedRevision {
    pub revision: TypedRevision,
    /// The store `commit_id` was captured in.
    pub store: PathBuf,
    pub commit_id: String,
    /// Present exactly when `revision` is managed.
    pub(crate) prepared: Option<PreparedCapture>,
}

impl CapturedRevision {
    pub fn rev(&self) -> &str {
        self.revision.authority.rev()
    }

    /// What the captured change is measured against: the branch label, and the
    /// exact commit to measure from when the capture fixed one. A managed
    /// revision is measured against its own declared target at the commit it was
    /// prepared onto, never against the caller's default. An exact snapshot has
    /// no target of its own and is measured against the project default.
    pub(crate) fn attribution(&self) -> (String, Option<String>) {
        match &self.prepared {
            Some(prepared) => (
                prepared.base_branch.clone(),
                Some(prepared.base_commit.clone()),
            ),
            None => (self.revision.default_branch.clone(), None),
        }
    }

    pub fn run_compile_coordinates(&self) -> Option<RunCompileCoordinates> {
        let prepared = self.prepared.as_ref()?;
        Some(RunCompileCoordinates {
            project: self.revision.project_id.clone(),
            base_ref: prepared.base_branch.clone(),
            base: prepared.base_commit.clone(),
            head: self.commit_id.clone(),
        })
    }

    /// How the judged commit was captured, for the result that reports it.
    pub fn provenance(&self) -> String {
        let exact = |what: &str| {
            format!(
                "exact snapshot of {what} `{}` at {}; not prepared against any base",
                self.rev(),
                short_commit(&self.commit_id)
            )
        };
        let mut text = match (&self.prepared, &self.revision.authority) {
            (
                Some(
                    prepared @ PreparedCapture {
                        declined_carry: Some(declined),
                        ..
                    },
                ),
                _,
            ) => {
                format!(
                    "`{}` at {} replays onto its base `{}@{}` with its own patch unchanged, so \
                     that carry was declined and the head is judged as it stands, against \
                     `{}@{}`; nothing was changed",
                    prepared.branch,
                    short_commit(&prepared.head_after),
                    prepared.base_branch,
                    short_commit(&declined.onto_base),
                    prepared.base_branch,
                    short_commit(&prepared.base_commit),
                )
            }
            (Some(prepared), _) if prepared.advanced => format!(
                "prepared `{}` onto its base `{}@{}`: head {} became {}",
                prepared.branch,
                prepared.base_branch,
                short_commit(&prepared.base_commit),
                short_commit(&prepared.head_before),
                short_commit(&prepared.head_after),
            ),
            (Some(prepared), _) => format!(
                "`{}` at {} already contains its base `{}@{}`; nothing was changed",
                prepared.branch,
                short_commit(&prepared.head_after),
                prepared.base_branch,
                short_commit(&prepared.base_commit),
            ),
            (None, RevisionAuthority::Exact { kind, .. }) => exact(match kind {
                ExactRevisionKind::IntegrationBaseline => "the default branch",
                ExactRevisionKind::Commit => "commit",
                ExactRevisionKind::UnmanagedRef => "ref",
            }),
            (None, RevisionAuthority::Managed { .. }) => exact("branch"),
        };
        if let Some(prepared) = &self.prepared {
            text.push_str(&format!(" (git tree {})", short_commit(&prepared.git_tree)));
            for warning in &prepared.warnings {
                text.push_str(&format!("; warning: {warning}"));
            }
        }
        text
    }
}

fn short_commit(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

/// Why a revision could not be captured.
#[derive(Debug)]
pub enum RevisionCaptureError {
    Resolution(BranchRefResolutionError),
    /// A managed branch the preparer refused. Nothing was installed.
    Preparation {
        branch: String,
        refusal: Box<crate::orchestrator::base_advance::preparation::PreparationRefusal>,
    },
}

impl RevisionCaptureError {
    /// The conflict a managed branch's preparation met, when that is why
    /// nothing was captured: an outcome of its own, recorded as "conflicts
    /// with base", never as a test result.
    pub(crate) fn base_conflict(
        &self,
    ) -> Option<&crate::orchestrator::base_advance::preparation::BaseConflict> {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        match self {
            Self::Preparation { refusal, .. } => match &**refusal {
                PreparationRefusal::Conflict(conflict) => Some(conflict),
                _ => None,
            },
            Self::Resolution(_) => None,
        }
    }
}

impl std::fmt::Display for RevisionCaptureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        match self {
            Self::Resolution(error) => write!(f, "{error}"),
            Self::Preparation {
                branch: prepared_branch,
                refusal,
            } => match &**refusal {
                PreparationRefusal::Conflict(conflict) => {
                    let crate::orchestrator::base_advance::preparation::BaseConflict {
                        branch,
                        head,
                        base_branch,
                        base_commit,
                        paths,
                        record,
                    } = &**conflict;
                    use crate::orchestrator::base_advance::preparation::ConflictRecord;
                    let owner = match record {
                        ConflictRecord::Session { intent_id, .. } => format!(
                            "The branch's owner already holds this conflict in its open conflict \
                             session {intent_id} (`cairn:~/rebase` on its node)"
                        ),
                        ConflictRecord::CheckEvidence { owner_notice, .. } => {
                            told_owner(owner_notice.as_ref())
                        }
                    };
                    write!(
                        f,
                        "Conflicts with base: branch `{branch}` at {} cannot take its base \
                     `{base_branch}@{}` cleanly (conflicting paths: {}). Nothing on the branch \
                     changed and nothing ran, so this is not a test result. {owner}; to test \
                     the branch as it stands, name its commit {} instead.",
                        short_commit(head),
                        short_commit(base_commit),
                        if paths.is_empty() {
                            "none reported".to_string()
                        } else {
                            paths.join(", ")
                        },
                        short_commit(head),
                    )
                }
                refusal => write!(
                    f,
                    "Branch `{prepared_branch}` could not be prepared against its base, so \
                     nothing ran and there is no verdict: {refusal}"
                ),
            },
        }
    }
}

/// Who a conflicting capture told, from the branch's conflict episode: one
/// waking notice per unresolved conflict, whoever's preparation met it.
fn told_owner(notice: Option<&crate::orchestrator::conflict_wake::OwnerNotice>) -> String {
    use crate::orchestrator::conflict_wake::NoticeDelivery;
    let opens = "its next commit opens the conflict to resolve";
    let Some(notice) = notice else {
        return "Nobody was told; the branch's owner meets this conflict at its next commit or \
                merge"
            .to_string();
    };
    let because = notice
        .reason
        .as_deref()
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default();
    match notice.delivery {
        NoticeDelivery::Delivered => {
            format!("The branch's owner has received a waking conflict notice, and {opens}")
        }
        NoticeDelivery::Queued => format!(
            "A waking conflict notice is queued for the branch's owner{because}, and {opens}"
        ),
        NoticeDelivery::Undeliverable => {
            format!("The branch's owner cannot be resumed to receive the conflict notice{because}")
        }
        NoticeDelivery::Pending => format!(
            "The conflict notice to the branch's owner is not delivered yet{because} and is \
             retried at the next observation"
        ),
    }
}

/// Capture `revision` once. A managed branch is prepared against its declared
/// integration target and captured at the prepared head; an exact revision is
/// resolved literally in `store`, with no repair of any kind.
pub(crate) async fn capture_revision(
    orch: &Orchestrator,
    revision: TypedRevision,
    store: PathBuf,
    purpose: CapturePurpose,
) -> Result<CapturedRevision, RevisionCaptureError> {
    use crate::orchestrator::base_advance::preparation::{
        prepare_branch, prepare_for_check_request, PreparationRequest,
    };
    let RevisionAuthority::Managed {
        branch,
        owner_job_id,
    } = &revision.authority
    else {
        let commit_id = cairn_vcs::resolve_coordinate(&store, revision.authority.rev())
            .await
            .map_err(|error| {
                RevisionCaptureError::Resolution(map_coordinate_error(error, &revision.requested))
            })?;
        return Ok(CapturedRevision {
            revision,
            store,
            commit_id,
            prepared: None,
        });
    };
    let (project_id, owner) = (revision.project_id.clone(), owner_job_id.clone());
    let check_request = matches!(purpose, CapturePurpose::CheckRequest { .. });
    let request = match purpose {
        CapturePurpose::Check => PreparationRequest::for_check(project_id, branch.clone(), owner),
        CapturePurpose::CheckRequest {
            named,
            requester_job_id,
        } => PreparationRequest::for_check_request(
            orch,
            project_id,
            branch.clone(),
            owner,
            named,
            requester_job_id,
        ),
        CapturePurpose::ReviewWave { job_id, carry } => PreparationRequest {
            capturing_review_of: Some(job_id),
            carry_policy: carry,
            ..PreparationRequest::for_check(project_id, branch.clone(), owner)
        },
        CapturePurpose::Run => PreparationRequest::for_run(project_id, branch.clone(), owner),
    };
    // A check request is a background act: concurrent requests on the branch
    // share one preparation, under the background budget.
    let preparation = async {
        if check_request {
            prepare_for_check_request(orch, request).await
        } else {
            prepare_branch(orch, request).await
        }
    };
    // Preparation's nested admission futures must not inflate the capture caller's stack.
    let prepared =
        Box::pin(preparation)
            .await
            .map_err(|refusal| RevisionCaptureError::Preparation {
                branch: branch.clone(),
                refusal: Box::new(refusal),
            })?;
    use crate::orchestrator::base_advance::preparation::PreparedExport;
    let mut warnings = prepared.warnings.clone();
    if let PreparedExport::Failed { error, recorded } = &prepared.export {
        warnings.push(match recorded {
            Some(intent) => format!(
                "the prepared head is installed but its Git export failed ({error}); the next \
                 preparation of this branch recovers it from record {intent}"
            ),
            None => format!(
                "the prepared head is installed but its Git export failed ({error}) and no \
                 recovery record could be kept"
            ),
        });
    }
    let captured = PreparedCapture {
        branch: branch.clone(),
        head_before: prepared.head_before.clone(),
        head_after: prepared.head_after.clone(),
        base_branch: prepared.base_branch().to_string(),
        base_commit: prepared.base_commit.clone(),
        git_tree: prepared.tree.clone(),
        advanced: prepared.advanced,
        attempts: prepared.attempts,
        warnings,
        declined_carry: prepared.declined_carry.clone(),
    };
    Ok(CapturedRevision {
        revision,
        store: prepared.store.clone(),
        commit_id: captured.head_after.clone(),
        prepared: Some(captured),
    })
}

/// The store a branch-scoped run resolves in: the managed store when one
/// exists, otherwise the project checkout.
pub(crate) fn run_revision_store(orch: &Orchestrator, project_path: &Path) -> PathBuf {
    let managed_store = cairn_core_base::jj::project_store_dir(&orch.config_dir, project_path);
    if cairn_core_base::jj::is_jj_dir(&managed_store) {
        managed_store
    } else {
        project_path.to_path_buf()
    }
}

/// The stable code a retired-branch refusal leads with, so a tool report, a
/// batch result and a held-commit note can all be recognised as the same
/// refusal.
pub(crate) const BRANCH_RETIRED: &str = "branch_retired";

/// Why a job may no longer publish to the branch it was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetirementCause {
    /// The job's issue was merged.
    IssueMerged,
    /// The job's issue was closed without merging.
    IssueClosed,
    /// The job's issue was resolved done: its work succeeded without landing
    /// code.
    IssueDone,
    /// The job itself was archived: stopped for good rather than parked, which
    /// is what a terminal resolution does to the work it settles, the work of
    /// dependent issues included.
    JobCancelled,
    /// The session the publishing run belongs to was closed by a resolution.
    /// A reopen continues the job in a successor session and leaves this one
    /// closed, so work this run prepared before the resolution stays refused
    /// after the reopen.
    SessionClosed,
}

impl RetirementCause {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::IssueMerged => "issue_merged",
            Self::IssueClosed => "issue_closed",
            Self::IssueDone => "issue_done",
            Self::JobCancelled => "job_cancelled",
            Self::SessionClosed => "session_closed",
        }
    }
}

/// The refusal a stale writer gets instead of a sealed commit its branch will
/// never carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchRetired {
    pub branch: String,
    pub job_id: String,
    /// `project/number` of the job's issue, when it has one.
    pub issue: Option<String>,
    pub cause: RetirementCause,
}

impl std::fmt::Display for BranchRetired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let issue = self.issue.as_deref().unwrap_or("its issue");
        let why = match self.cause {
            RetirementCause::IssueMerged => format!("issue {issue} was merged"),
            RetirementCause::IssueClosed => format!("issue {issue} was closed"),
            RetirementCause::IssueDone => format!("issue {issue} was resolved done"),
            RetirementCause::JobCancelled => {
                "this session's work was stopped for good when its issue (or the issue it \
                 builds on) resolved"
                    .to_string()
            }
            RetirementCause::SessionClosed => format!(
                "the session this work was prepared in was closed when {issue} resolved; if the \
                 issue was reopened since, its work continues in a new session"
            ),
        };
        // Written for a model that would otherwise retry, like `OwnBranchLost`:
        // the terminal fact, that nothing moved, and what still works.
        write!(
            f,
            "{BRANCH_RETIRED} ({cause}): branch `{branch}` no longer accepts commits from this \
             session because {why}. Nothing was committed: no commit was sealed and the branch \
             did not move. Retrying will not change this. Reading files and reading or writing \
             cairn:// resources still work; put anything worth keeping in a comment on the \
             issue, then end your turn.",
            cause = self.cause.as_str(),
            branch = self.branch,
        )
    }
}

/// The stable code a merge-queue freeze refusal leads with.
pub(crate) const BRANCH_IN_MERGE_QUEUE: &str = "BRANCH_IN_MERGE_QUEUE";

/// The merge queue holds a job's issue, so its branch takes no commits
/// (tenet 1547). Unlike [`BranchRetired`] it ends: when the head lands, is
/// escalated, or is withdrawn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchFrozen {
    pub branch: String,
    /// The active entry, or the ejected entry whose repair is open.
    pub entry_id: String,
    /// The entry's state, or `repair` while another execution repairs it.
    pub state: String,
}

impl std::fmt::Display for BranchFrozen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.state == "repair" {
            return write!(
                f,
                "{BRANCH_IN_MERGE_QUEUE}: branch `{branch}` was ejected from the merge queue \
                 (entry `{entry}`) and its queue-fix repair is the only work that commits to it \
                 until the repair checks back in or is escalated. Nothing was committed. \
                 Reading, running commands without commit_msg, and scratch files are \
                 unaffected.",
                branch = self.branch,
                entry = self.entry_id,
            );
        }
        write!(
            f,
            "{BRANCH_IN_MERGE_QUEUE}: branch `{branch}` is checked in to the merge queue as \
             entry `{entry}` ({state}) and is frozen until it lands or is escalated. Nothing was \
             committed. Reading, running commands without commit_msg, and scratch files are \
             unaffected. To change the code, ask the filer to withdraw it.",
            branch = self.branch,
            entry = self.entry_id,
            state = self.state,
        )
    }
}

/// Whether a job may still publish to its managed branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationAuthority {
    Authorized,
    Retired(BranchRetired),
    /// The merge queue holds the job's issue: not now, but not for good.
    Frozen(BranchFrozen),
    /// The job's lifecycle could not be read. Publication must not proceed on
    /// an unknown answer, but nothing is retired either: the caller fails the
    /// way it fails any retryable publication.
    Unknown(String),
}

/// The one publication authority for a managed branch: may `job_id`, acting
/// through `run_id`, still seal a commit onto, or advance the bookmark of,
/// `branch`?
///
/// Every seal and bookmark advance asks this **under the store lock, right
/// before it acts**. Terminal resolution records itself under that same lock
/// (`issues::status::resolve_terminal`), so the two are ordered: a publication
/// that holds the lock first completes before the issue resolves, and one that
/// takes it after sees the resolution and is refused before anything moves.
/// Asking anywhere earlier only narrows the window; it was a task's commit
/// arriving minutes after its issue merged that stranded a bookmark the git
/// export could no longer follow (cairn/6147). The commit-posture gate also
/// asks it before a committing batch resolves its coordinate, so a branch whose
/// coordinate cleanup already removed still answers with this refusal.
///
/// Job status alone is not the authority across a reopen: a reopen lifts the
/// jobs a resolution cancelled and continues them in successor sessions on the
/// same job ids. What stays retired is the session the resolution closed, so
/// the originating run's session is checked as well. A run with no session,
/// and a held delta recorded before held rows named their run, are judged by
/// the job and issue alone.
///
/// A job with no row has no lifecycle to enforce here; every agent path reaches
/// this with a job its authenticated run already resolved. `branch` names the
/// branch in the refusal; `None` uses the job's own.
pub(crate) async fn publication_authority(
    dbs: &cairn_core_base::db::DbState,
    job_id: &str,
    run_id: Option<&str>,
    branch: Option<&str>,
) -> PublicationAuthority {
    match cairn_core_base::routing::routing_db_for_id(dbs, job_id).await {
        Ok(db) => publication_authority_in(&db, job_id, run_id, branch).await,
        Err(error) => PublicationAuthority::Unknown(error.to_string()),
    }
}

pub async fn publication_authority_in(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    run_id: Option<&str>,
    branch: Option<&str>,
) -> PublicationAuthority {
    let found = db
        .query_opt(
            "SELECT j.status, i.status, p.key, i.number, COALESCE(j.branch, j.base_branch),
                    EXISTS(SELECT 1 FROM merge_requests mr
                            WHERE mr.project_id = j.project_id AND mr.issue_id = j.issue_id
                              AND mr.status = 'merged'
                              AND mr.issue_resolution_generation = i.resolution_generation)
                    OR EXISTS(SELECT 1 FROM merge_attempt_events e
                         JOIN merge_requests mr ON mr.id = e.merge_request_id
                        WHERE mr.project_id = j.project_id AND mr.issue_id = j.issue_id
                          AND e.state = 'executing'
                          AND e.detail LIKE '{\"publication\":%'
                          AND COALESCE(json_extract(e.detail, '$.issueGeneration'), 0)
                              = i.resolution_generation
                          AND (SELECT l.state FROM merge_attempt_events l
                                WHERE l.attempt_id = e.attempt_id
                                ORDER BY l.sequence DESC LIMIT 1)
                              IN ('executing', 'indeterminate'))
               FROM jobs j
               JOIN projects p ON p.id = j.project_id
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE j.id = ?1",
            params![job_id.to_string()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_i64(3)?,
                    row.opt_text(4)?,
                    row.i64(5)? != 0,
                ))
            },
        )
        .await;
    let (job_status, issue_status, project_key, issue_number, job_branch, landed) = match found {
        Ok(Some(found)) => found,
        Ok(None) => return PublicationAuthority::Authorized,
        Err(error) => return PublicationAuthority::Unknown(error.to_string()),
    };
    let mut cause = match issue_status.as_deref() {
        Some("merged") => Some(RetirementCause::IssueMerged),
        Some("closed") => Some(RetirementCause::IssueClosed),
        Some("done") => Some(RetirementCause::IssueDone),
        // The durable publication intent precedes the target move; the merged
        // MR supersedes it once recording succeeds. Neither a failed MR claim
        // nor a failed issue cascade can reauthorize surviving batches after
        // the reservation releases. Historical generations leave reopened work alone.
        _ if landed => Some(RetirementCause::IssueMerged),
        _ if job_status == "cancelled" => Some(RetirementCause::JobCancelled),
        _ => None,
    };
    if let (None, Some(run_id)) = (cause, run_id) {
        let session = db
            .query_opt(
                "SELECT s.status, s.terminal_reason
                   FROM runs r JOIN sessions s ON s.id = r.session_id
                  WHERE r.id = ?1",
                params![run_id.to_string()],
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await;
        match session {
            Ok(Some((status, reason)))
                if status == "closed"
                    && matches!(
                        reason.as_deref(),
                        Some("issue_merged" | "issue_closed" | "issue_done")
                    ) =>
            {
                cause = Some(RetirementCause::SessionClosed)
            }
            Ok(_) => {}
            Err(error) => return PublicationAuthority::Unknown(error.to_string()),
        }
    }
    let branch = branch
        .map(str::to_string)
        .or(job_branch)
        .unwrap_or_else(|| "this session's branch".to_string());
    if let Some(cause) = cause {
        return PublicationAuthority::Retired(BranchRetired {
            branch,
            job_id: job_id.to_string(),
            issue: issue_number.map(|number| format!("{project_key}/{number}")),
            cause,
        });
    }
    match merge_queue_hold(db, job_id).await {
        Ok(None) => PublicationAuthority::Authorized,
        Ok(Some((entry_id, state))) => PublicationAuthority::Frozen(BranchFrozen {
            branch,
            entry_id,
            state,
        }),
        Err(error) => PublicationAuthority::Unknown(error.to_string()),
    }
}

/// The merge queue's hold on `job_id`'s issue: its active entry, which
/// freezes every writer, or an open queue fix, which freezes every writer but
/// the repair's own execution. One predicate for every commit path, the
/// commit gate, the seal, run publication and the base-advance preparer.
pub(crate) async fn merge_queue_hold(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> cairn_core_base::storage::DbResult<Option<(String, String)>> {
    db.query_opt(
        "SELECT q.id, q.state FROM jobs j
           JOIN merge_queue_entries q ON q.issue_id = j.issue_id
          WHERE j.id = ?1 AND q.state IN ('queued', 'batched')
         UNION ALL
         SELECT f.entry_id, 'repair' FROM jobs j
           JOIN merge_queue_fixes f ON f.issue_id = j.issue_id
          WHERE j.id = ?1 AND f.state = 'open'
            AND f.execution_id <> COALESCE(j.execution_id, '')
         LIMIT 1",
        params![job_id.to_string()],
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
}

/// The authority for a held delta that does not name the run that sealed it
/// (rows held before `held_publications.run_id` existed).
///
/// Its originating session cannot be proven. The row's `created_at` is when
/// publication failed, not when the work began, so a batch that started before
/// a resolution and outlived it is held after the session closed and no
/// timestamp separates it from the successor's work. Every such row predates
/// the column (new holds always name their run), so the fallback is
/// conservative: once any resolution has closed a session of the job, the
/// row's origin is ambiguous and it is refused. It keeps its recovery ref, so
/// the work stays reachable by hand. Asked in addition to
/// [`publication_authority`], which still judges job and issue.
pub(crate) async fn unattributed_held_authority(
    dbs: &cairn_core_base::db::DbState,
    job_id: &str,
    branch: &str,
) -> PublicationAuthority {
    let db = match cairn_core_base::routing::routing_db_for_id(dbs, job_id).await {
        Ok(db) => db,
        Err(error) => return PublicationAuthority::Unknown(error.to_string()),
    };
    let closed = db
        .query_opt(
            "SELECT p.key, i.number
               FROM sessions s
               JOIN jobs j ON j.id = s.job_id
               JOIN projects p ON p.id = j.project_id
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE s.job_id = ?1 AND s.status = 'closed'
                AND s.terminal_reason IN ('issue_merged', 'issue_closed')
              LIMIT 1",
            params![job_id.to_string()],
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await;
    match closed {
        Ok(None) => PublicationAuthority::Authorized,
        Ok(Some((project_key, number))) => PublicationAuthority::Retired(BranchRetired {
            branch: branch.to_string(),
            job_id: job_id.to_string(),
            issue: number.map(|number| format!("{project_key}/{number}")),
            cause: RetirementCause::SessionClosed,
        }),
        Err(error) => PublicationAuthority::Unknown(error.to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchRefResolutionError {
    Invalid {
        requested: String,
    },
    Unresolvable {
        requested: String,
        diagnostic: String,
    },
    Ambiguous {
        requested: String,
    },
    /// Several versions of one branch's history, which automatic repair could
    /// not settle. The only refusal in this family that survives the repair.
    Conflicted {
        requested: String,
        versions: Vec<String>,
        /// Why the store refused to combine them, when a repair ran and said.
        reason: Option<String>,
        /// The exact commands a maintainer can run to combine the versions.
        commands: Vec<String>,
    },
    /// The branch the calling job minted for itself no longer exists, so no
    /// file read, file write, or command on it can be served.
    OwnBranchLost {
        branch: String,
    },
    /// The project's store holds concurrent operation histories no writer has
    /// combined, so no branch name resolves; commit ids still do.
    UnsettledStore {
        requested: String,
        heads: Vec<String>,
        /// The calling job's last accepted head, when the request named its
        /// own branch and one is recorded.
        own_head: Option<String>,
    },
}

impl std::fmt::Display for BranchRefResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid { requested } => write!(f, "Invalid branch ref '{requested}'"),
            Self::Unresolvable {
                requested,
                diagnostic,
            } => write!(
                f,
                "Could not resolve branch ref '{requested}' to a commit: {diagnostic}"
            ),
            Self::Ambiguous { requested } => write!(
                f,
                "Branch ref '{requested}' is ambiguous; exactly one commit is required"
            ),
            // Deliberately says what is still possible before it says what is
            // wrong. This text reaches an agent that has just lost its branch,
            // so it has to leave a way forward that does not depend on
            // understanding how the branch got into this state.
            Self::Conflicted {
                requested,
                versions,
                reason,
                commands,
            } => {
                write!(
                    f,
                    "Branch '{requested}' has {} different versions of its history recorded ({}), \
                     and they could not be combined automatically",
                    versions.len(),
                    versions.join(" and ")
                )?;
                if let Some(reason) = reason {
                    write!(f, " because {reason}")?;
                }
                write!(
                    f,
                    ". You can still read and search files at any one of them by using that \
                     version's id in place of the branch name. Nothing has been discarded. The \
                     branch's rebase page (`cairn:~/rebase` on the node that owns it) lists every \
                     version and what combining them involves."
                )?;
                if !commands.is_empty() {
                    write!(
                        f,
                        " A maintainer can combine them with these commands, choosing one \
                         ordering:\n\n```\n{}\n```",
                        commands.join("\n")
                    )?;
                }
                Ok(())
            }
            // Written for a model that would otherwise retry: it names the
            // terminal fact, says the session did not cause it, rules out
            // retrying, and names what still works and what to do next.
            Self::OwnBranchLost { branch } => write!(
                f,
                "This session's own branch '{branch}' no longer exists, so no file read, file \
                 write, or command on it can be served. Nothing this session did removed it, and \
                 retrying will not bring it back. Reading files by absolute path and reading or \
                 writing cairn:// resources still work. Stop here: put anything worth keeping \
                 where the next attempt will find it, such as a comment on the issue, then end \
                 your turn. A new execution of the issue starts on a fresh branch."
            ),
            // A publication in flight is waited out before this is raised, so
            // reaching it means a writer outside Cairn's serialized writers.
            Self::UnsettledStore {
                requested,
                heads,
                own_head,
            } => {
                write!(
                    f,
                    "Branch ref '{requested}' cannot be resolved right now: the project's \
                     version-control store has {} operation histories ({}), recorded \
                     concurrently by something outside Cairn's serialized writers (for example a \
                     `jj` command in a shell), that no writer has combined yet. This branch did \
                     not cause it, and retrying will not help until a Cairn writer settles the \
                     store. Reads and runs by full commit id still work",
                    heads.len(),
                    heads.join(", ")
                )?;
                match own_head {
                    Some(head) => write!(f, ": pass `branch:\"{head}\"`, this branch's last head")?,
                    None => write!(
                        f,
                        ": pass the commit id of the head `cairn:~/diff` shows as `branch:`"
                    )?,
                }
                write!(
                    f,
                    ". Please report this through `cairn://bug`: it means some writer is not \
                     taking Cairn's store lock."
                )
            }
        }
    }
}

#[derive(Debug, Clone)]
struct ProjectBranchContext {
    project_id: String,
    project_path: Option<PathBuf>,
    default_branch: String,
}

#[derive(Debug, Clone)]
struct JobBranchContext {
    branch: Option<String>,
    project_id: String,
    job_id: String,
}

fn map_coordinate_error(
    error: cairn_vcs::CoordinateResolutionError,
    requested: &str,
) -> BranchRefResolutionError {
    match error {
        cairn_vcs::CoordinateResolutionError::Invalid(_) => BranchRefResolutionError::Invalid {
            requested: requested.to_string(),
        },
        cairn_vcs::CoordinateResolutionError::Ambiguous(_) => BranchRefResolutionError::Ambiguous {
            requested: requested.to_string(),
        },
        cairn_vcs::CoordinateResolutionError::Conflicted {
            targets, refusal, ..
        } => BranchRefResolutionError::Conflicted {
            requested: requested.to_string(),
            versions: targets,
            reason: refusal.as_ref().map(|refusal| refusal.reason.clone()),
            commands: refusal.map(|refusal| refusal.commands).unwrap_or_default(),
        },
        cairn_vcs::CoordinateResolutionError::Unsettled { heads } => {
            BranchRefResolutionError::UnsettledStore {
                requested: requested.to_string(),
                heads,
                own_head: None,
            }
        }
        other => BranchRefResolutionError::Unresolvable {
            requested: requested.to_string(),
            diagnostic: other.to_string(),
        },
    }
}

pub async fn resolve_for_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    branch: &str,
) -> Result<BranchResolution, String> {
    let (project, rev) = match resolve_node_uri(orch, branch).await? {
        Some(job) => node_read_target(orch, branch, job).await?,
        None => {
            let project = project_context_for_request(orch, request).await?;
            let rev = raw_read_rev(branch, &project);
            (project, rev)
        }
    };
    resolve_read_in_project(orch, project, rev, branch).await
}

/// [`resolve_for_read`] for a surface addressed by project URI: a raw ref
/// resolves in `project_id` whoever asks (a read with no run, such as the
/// desktop's own, included), and a node URI must name a node of that project.
pub async fn resolve_for_project_read(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<BranchResolution, String> {
    let (project, rev) = match resolve_node_uri(orch, branch).await? {
        Some(job) => node_read_target(orch, branch, job).await?,
        None => {
            let project = project_context_by_id(orch, project_id).await?;
            let rev = raw_read_rev(branch, &project);
            (project, rev)
        }
    };
    if project.project_id != project_id {
        return Err(format!(
            "'{branch}' names a node in a different project; refusing to substitute its branch"
        ));
    }
    resolve_read_in_project(orch, project, rev, branch).await
}

/// How many of an ambiguous commit prefix's candidates a refusal names.
const AMBIGUOUS_COMMITS_SHOWN: usize = 5;

/// Why a revision could not be taken as one commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitRefusal {
    /// A prefix several commits share: up to a few of them as (full id,
    /// subject), and how many share it in all.
    Ambiguous {
        candidates: Vec<(String, String)>,
        total: usize,
    },
    /// The revision names no commit in the store, with the resolver's reason.
    Unresolvable(String),
}

impl CommitRefusal {
    /// The refusal of `entry`, written at `location` of what `subject` takes.
    /// Every surface that resolves a commit this way refuses in these words.
    pub fn describe(&self, subject: &str, location: &str, entry: &str) -> String {
        match self {
            Self::Ambiguous { candidates, total } => {
                let listed = candidates
                    .iter()
                    .take(AMBIGUOUS_COMMITS_SHOWN)
                    .map(|(id, subject)| format!("{} \"{subject}\"", short_commit(id)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let unlisted = total.saturating_sub(candidates.len().min(AMBIGUOUS_COMMITS_SHOWN));
                let more = if unlisted > 0 {
                    format!(" and {unlisted} more")
                } else {
                    String::new()
                };
                format!(
                    "{subject} `{location}` `{entry}` is a prefix {total} commits share: {listed}{more}; name one with more characters"
                )
            }
            Self::Unresolvable(why) => {
                format!("{subject} `{location}` `{entry}` names no commit: {why}")
            }
        }
    }
}

/// Why a commit that has not landed is refused where only a landed one may be
/// named: it exists, and main (at `main`) does not contain it.
pub fn not_reachable_on_main(commit: &str, main: &str) -> String {
    format!(
        "commit {commit} exists but is not reachable on main ({})",
        short_commit(main)
    )
}

/// A revision as the commit resolver takes it. Hex is case-free and a branch
/// name is not, so only an id-shaped revision is lowercased.
pub fn commit_revision(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

/// The full commit id `revision` names now in `project_id`'s store, by the
/// resolver `?branch=` and `cairn:@/vcs/*` use: a full id, an unambiguous
/// prefix, a branch or a node URI. A prefix several commits share is refused
/// with the store's candidates under it.
pub(crate) async fn resolve_project_commit(
    orch: &Orchestrator,
    project_id: &str,
    revision: &str,
) -> Result<String, CommitRefusal> {
    let why = match resolve_for_project_read(orch, project_id, revision).await {
        Ok(resolution) => return Ok(resolution.commit_id),
        Err(why) => why,
    };
    // The resolver says a prefix is ambiguous but not what it could mean;
    // the store's visible commits under it are the candidates to name.
    if revision.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        if let Ok(store) = resolve_for_project_read(orch, project_id, "main").await {
            if let Ok((shown, total)) = cairn_vcs::history::commits_with_prefix(
                &store.repository_path,
                revision,
                AMBIGUOUS_COMMITS_SHOWN,
                std::time::Duration::from_secs(5),
            )
            .await
            {
                if total > 1 {
                    return Err(CommitRefusal::Ambiguous {
                        candidates: shown
                            .iter()
                            .map(|info| (info.commit_id.clone(), info.subject().to_string()))
                            .collect(),
                        total,
                    });
                }
            }
        }
    }
    Err(CommitRefusal::Unresolvable(why))
}

async fn node_read_target(
    orch: &Orchestrator,
    branch: &str,
    job: JobBranchContext,
) -> Result<(ProjectBranchContext, String), String> {
    let rev = job
        .branch
        .ok_or_else(|| format!("Node URI '{branch}' has no recorded branch"))?;
    Ok((project_context_by_id(orch, &job.project_id).await?, rev))
}

/// A raw ref as the store resolves it: `main` is the project's default branch
/// whatever that is named; anything else is passed through.
fn raw_read_rev(branch: &str, project: &ProjectBranchContext) -> String {
    if branch.trim() == "main" {
        project.default_branch.clone()
    } else {
        branch.trim().to_string()
    }
}

async fn resolve_read_in_project(
    orch: &Orchestrator,
    project: ProjectBranchContext,
    rev: String,
    branch: &str,
) -> Result<BranchResolution, String> {
    let project_path = project
        .project_path
        .ok_or_else(|| format!("project '{}' has no local repository", project.project_id))?;
    let repository_path = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_path);
    let requested = branch.to_string();
    let commit_id = cairn_vcs::resolve_coordinate(&repository_path, &rev)
        .await
        .map_err(|error| map_coordinate_error(error, &requested).to_string())?;
    let default_commit_id =
        resolve_default_for_read(&repository_path, &project.default_branch, &commit_id).await;
    Ok(BranchResolution {
        project_id: project.project_id,
        repository_path,
        object_repository_path: project_path,
        rev,
        commit_id,
        default_commit_id,
        default_branch: project.default_branch,
    })
}

/// Capture the revision a verdict-only `run branch:` names: classified, then
/// prepared once if it is a managed branch, in the store the run materializes
/// from. The batch checks out the captured commit and its result names it.
pub async fn capture_for_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    branch: &str,
) -> Result<CapturedRevision, RevisionCaptureError> {
    let revision = resolve_typed_revision(orch, RevisionScope::Caller(request), branch)
        .await
        .map_err(RevisionCaptureError::Resolution)?;
    let store = run_revision_store(orch, &revision.project_path);
    capture_revision(orch, revision, store, CapturePurpose::Run).await
}

async fn project_context_for_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<ProjectBranchContext, String> {
    let run = run_context::lookup_run(&orch.db.local, request).await?;
    project_context_by_id(orch, &run.project_id).await
}

async fn project_context_by_id(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<ProjectBranchContext, String> {
    project_context_by_id_in_db(&orch.db.local, &orch.config_dir, project_id).await
}

/// The project's checkout and effective default branch. The configured
/// `defaultBranch` is read from the project's selected config source; a project
/// with a checkout whose source cannot be resolved is an error rather than a
/// read of that checkout's `.cairn/` in its place.
async fn project_context_by_id_in_db(
    db: &cairn_core_base::storage::LocalDb,
    home: &Path,
    project_id: &str,
) -> Result<ProjectBranchContext, String> {
    let owned_id = project_id.to_string();
    let (repo_path, stored_default) = db
        .read(move |conn| {
            let project_id = owned_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT repo_path, default_branch FROM projects WHERE id = ?1 LIMIT 1",
                        params![project_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Err(cairn_core_base::storage::DbError::Row(format!(
                        "No project found with id '{project_id}'"
                    )));
                };
                Ok((row.opt_text(0)?, row.opt_text(1)?))
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    let repo_path = repo_path.filter(|path| !path.trim().is_empty());
    let source = match repo_path {
        Some(_) => Some(
            crate::config::project_source_context::ProjectSourceContext::load_in(
                db, home, project_id,
            )
            .await?,
        ),
        None => None,
    };
    let default_branch = crate::config::project_settings::effective_default_branch(
        source.as_ref().map(|context| context.source()).as_ref(),
        stored_default.as_deref(),
    );
    Ok(ProjectBranchContext {
        project_id: project_id.to_string(),
        project_path: repo_path.map(PathBuf::from),
        default_branch,
    })
}

async fn resolve_node_uri(
    orch: &Orchestrator,
    value: &str,
) -> Result<Option<JobBranchContext>, String> {
    let Some(resource) = parse_uri(value) else {
        return Ok(None);
    };
    match resource {
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => job_by_node_uri(orch, &project, number, exec_seq, &node_id, None)
            .await
            .map(Some),
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => job_by_node_uri(orch, &project, number, exec_seq, &node_id, Some(&task_name))
            .await
            .map(Some),
        _ => Ok(None),
    }
}

async fn job_by_node_uri(
    orch: &Orchestrator,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> Result<JobBranchContext, String> {
    let project = cairn_uri::canonical_project(project);
    let node_id = node_id.to_string();
    let task_name = task_name.map(ToOwned::to_owned);
    orch.db
        .local
        .read(move |conn| {
            let project = project.clone();
            let node_id = node_id.clone();
            let task_name = task_name.clone();
            Box::pin(async move {
                let mut rows = if let Some(task_name) = task_name {
                    // A task path resolves one generation at a time, however
                    // deep the task sits beneath its node.
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                    )
                    .await?
                    .unwrap_or_default();
                    conn.query(
                        "SELECT branch, project_id, id FROM jobs WHERE id = ?1",
                        params![job_id.as_str()],
                    )
                    .await?
                } else {
                    conn.query(
                        "SELECT j.branch, p.id, j.id
                         FROM jobs j
                         JOIN issues i ON j.issue_id = i.id
                         JOIN projects p ON i.project_id = p.id
                         JOIN executions e ON j.execution_id = e.id
                         WHERE p.key = ?1
                           AND i.number = ?2
                           AND e.seq = ?3
                           AND j.parent_job_id IS NULL
                           AND j.uri_segment = ?4
                         ORDER BY j.created_at DESC
                         LIMIT 1",
                        params![project.as_str(), number, exec_seq, node_id.as_str()],
                    )
                    .await?
                };
                rows.next()
                    .await?
                    .map(|row| job_context_from_row(&row))
                    .transpose()?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!(
                            "No job found for branch node URI '{project}/{number}/{exec_seq}/{node_id}'"
                        ))
                    })
            })
        })
        .await
        .map_err(|e| e.to_string())
}

fn job_context_from_row(
    row: &cairn_db::turso::Row,
) -> cairn_core_base::storage::DbResult<JobBranchContext> {
    Ok(JobBranchContext {
        branch: row.opt_text(0)?,
        project_id: row.text(1)?,
        job_id: row.text(2)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        map_own_coordinate_error, publication_authority_in, resolve_job_rev,
        BranchRefResolutionError, PublicationAuthority, RetirementCause,
    };

    /// A capture that met a conflict says who its conflict episode told, never
    /// that nobody was woken when the owner was.
    #[test]
    fn a_conflicting_capture_says_who_was_told() {
        use crate::orchestrator::base_advance::preparation::{
            BaseConflict, ConflictRecord, PreparationRefusal,
        };
        use crate::orchestrator::conflict_wake::{NoticeDelivery, OwnerNotice};
        let refusal = |owner_notice: Option<OwnerNotice>| {
            super::RevisionCaptureError::Preparation {
                branch: "agent/b".into(),
                refusal: Box::new(PreparationRefusal::Conflict(Box::new(BaseConflict {
                    branch: "agent/b".into(),
                    head: "e19aaa2f9b5487122fb1".into(),
                    base_branch: "main".into(),
                    base_commit: "43a201093337308ff876".into(),
                    paths: vec!["src-tauri/os/cairn-workspace-hack/Cargo.toml".into()],
                    record: ConflictRecord::CheckEvidence {
                        intent_id: "intent".into(),
                        owner_notice,
                    },
                }))),
            }
            .to_string()
        };
        let delivered = refusal(Some(OwnerNotice {
            delivery: NoticeDelivery::Delivered,
            reason: None,
        }));
        assert!(
            delivered.contains("The branch's owner has received a waking conflict notice"),
            "{delivered}"
        );
        assert!(!delivered.contains("nobody was woken"), "{delivered}");
        assert!(
            delivered.contains("(conflicting paths: src-tauri/os/cairn-workspace-hack/Cargo.toml)"),
            "{delivered}"
        );
        let untold = refusal(None);
        assert!(untold.contains("Nobody was told"), "{untold}");
    }

    async fn authority_db(
        issue_status: &str,
        job_status: &str,
    ) -> cairn_core_base::storage::LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("publication-authority.db").await;
        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('issue-1', 'p-1', 7, 'Issue', '{issue_status}', 'idle', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, created_at, updated_at)
             VALUES('job-1', 'p-1', 'issue-1', 'builder', '{job_status}', 'agent/proj-7-builder-0', 1, 1);
            "
        ))
        .await
        .unwrap();
        db
    }

    /// A merged or closed issue retires its branch for every job on it, the
    /// ones the resolution only parked as much as the ones it cancelled.
    #[tokio::test]
    async fn a_resolved_issue_retires_the_branch_with_its_resolution_as_cause() {
        for (status, job_status, cause) in [
            ("merged", "cancelled", RetirementCause::IssueMerged),
            ("closed", "running", RetirementCause::IssueClosed),
        ] {
            let db = authority_db(status, job_status).await;
            let PublicationAuthority::Retired(retired) =
                publication_authority_in(&db, "job-1", None, Some("agent/proj-7-builder-0")).await
            else {
                panic!("{status}/{job_status}: expected the branch to be retired");
            };
            assert_eq!(retired.cause, cause, "{status}/{job_status}");
            assert_eq!(retired.issue.as_deref(), Some("proj/7"));
        }
    }

    /// Merge recording revokes publication even when the issue cascade has not
    /// finished. A later reopen has a new generation and is not that landing.
    #[tokio::test]
    async fn a_recorded_landing_retires_only_its_issue_generation() {
        let db = authority_db("active", "running").await;
        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, opened_at, updated_at, issue_resolution_generation)
             SELECT 'mr-landed', 'job-1', 'p-1', 'issue-1', 'Landed',
                    'agent/proj-7-builder-0', 'main', 'merged', 1, 1, resolution_generation
               FROM issues WHERE id = 'issue-1';"
                .to_string(),
        )
        .await
        .unwrap();
        assert!(matches!(
            publication_authority_in(&db, "job-1", None, None).await,
            PublicationAuthority::Retired(retired) if retired.cause == RetirementCause::IssueMerged
        ));
        db.execute(
            "UPDATE issues SET resolution_generation = resolution_generation + 1 WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            publication_authority_in(&db, "job-1", None, None).await,
            PublicationAuthority::Authorized
        );
    }

    /// An archived job on an open issue is refused: archival is how a
    /// resolution settles a dependent issue's work, whose own issue stays open.
    /// (A reopen lifts resolution cancellations; what then stays refused is the
    /// closed session, pinned in `issues::status` tests.)
    #[tokio::test]
    async fn a_cancelled_job_on_an_open_issue_is_refused() {
        let db = authority_db("active", "cancelled").await;
        let PublicationAuthority::Retired(retired) =
            publication_authority_in(&db, "job-1", None, Some("agent/proj-7-builder-0")).await
        else {
            panic!("a cancelled job must not publish");
        };
        assert_eq!(retired.cause, RetirementCause::JobCancelled);
    }

    /// A job with no row has no lifecycle to enforce.
    #[tokio::test]
    async fn an_unknown_job_is_not_refused() {
        let db = authority_db("active", "running").await;
        assert_eq!(
            publication_authority_in(&db, "job-missing", None, Some("main")).await,
            PublicationAuthority::Authorized
        );
    }

    #[test]
    fn pure_branch_read_resolution_never_repairs_names() {
        let source = include_str!("branch.rs");
        for (start, end) in [
            (
                "pub async fn resolve_current_for_read(",
                "pub async fn current_base_branch(",
            ),
            (
                "async fn resolve_default_for_read(",
                "pub(crate) enum RevisionAuthority {",
            ),
            (
                "async fn resolve_read_in_project(",
                "pub async fn capture_for_run(",
            ),
        ] {
            let body = source
                .split_once(start)
                .unwrap()
                .1
                .split_once(end)
                .unwrap()
                .0;
            assert!(body.contains("cairn_vcs::resolve_coordinate("), "{start}");
            for forbidden in [
                "resolve_coordinate_repairing_conflicts(",
                "acquire_jj_store_lock(",
                "repair_conflicted_branch_name(",
                "coordinate_repository(",
                "ensure_store_initialized(",
                "reconcile_siblings",
            ] {
                assert!(!body.contains(forbidden), "{start} gained {forbidden}");
            }
        }
    }

    /// A timed-out or cooling-down preparation reaches the caller as an
    /// explicit preparation outcome: never "conflicts with base", never a
    /// verdict, and naming the refusal itself. This proves what a check or run
    /// makes of the refusals; no test drives the preparer itself into a
    /// timeout or cooldown.
    #[test]
    fn timeout_and_cooldown_refusals_are_preparation_outcomes_not_verdicts() {
        use crate::orchestrator::base_advance::preparation::PreparationRefusal;
        for refusal in [
            PreparationRefusal::TimedOut {
                head: "h".repeat(40),
                base_branch: "main".into(),
                base_commit: "b".repeat(40),
                budget: std::time::Duration::from_secs(30),
                blocker: None,
            },
            PreparationRefusal::Cooldown {
                fingerprint: "tip:destination".into(),
                retry_at: 1_793_926_013,
            },
        ] {
            let error = super::RevisionCaptureError::Preparation {
                branch: "agent/x".into(),
                refusal: Box::new(refusal),
            };
            assert!(error.base_conflict().is_none());
        }
    }

    /// Capturing never delivers anything itself: every message, wake, steer, or
    /// interrupt about a preparation is the preparer's to decide, and for a
    /// check or run purpose it decides none.
    #[test]
    fn capturing_delivers_nothing_itself() {
        let source = include_str!("branch.rs");
        for start in [
            "pub(crate) async fn capture_revision(",
            "pub async fn capture_for_run(",
        ] {
            let body = source
                .split_once(start)
                .unwrap()
                .1
                .split_once("\n}\n")
                .unwrap()
                .0;
            for forbidden in [
                "queue_system",
                "attention",
                "Steer",
                "Interrupt",
                "record_conflict_session",
            ] {
                assert!(!body.contains(forbidden), "{start} reaches {forbidden}");
            }
        }
    }

    fn absent(coordinate: &str) -> cairn_vcs::CoordinateResolutionError {
        cairn_vcs::CoordinateResolutionError::Absent {
            coordinate: coordinate.to_string(),
            diagnostic: format!("Revision `{coordinate}` doesn't exist"),
        }
    }

    /// The job's own minted branch going missing is a different fact from a
    /// mistyped ref: the first means nothing in this session can proceed.
    #[test]
    fn an_absent_own_branch_is_a_lost_branch_not_an_unresolvable_ref() {
        let branch = "agent/cairn-4897-builder-0";
        assert_eq!(
            map_own_coordinate_error(absent(branch), branch, Some(branch)),
            BranchRefResolutionError::OwnBranchLost {
                branch: branch.to_string()
            }
        );
    }

    /// A branchless job resolving its base, or a base that is absent, keeps the
    /// generic refusal: the job never owned that name.
    #[test]
    fn an_absent_base_stays_an_unresolvable_ref() {
        let base = "agent/cairn-1-coordinator-0";
        assert!(matches!(
            map_own_coordinate_error(absent(base), base, None),
            BranchRefResolutionError::Unresolvable { .. }
        ));
        assert!(matches!(
            map_own_coordinate_error(absent(base), base, Some("agent/cairn-1-builder-0")),
            BranchRefResolutionError::Unresolvable { .. }
        ));
    }

    /// A split store is not the agent's doing and not fixed by retrying; the
    /// refusal has to say so and name the commit-id workaround, with the
    /// branch's own head when one is known.
    #[test]
    fn an_unsettled_store_names_the_commit_id_workaround() {
        let branch = "agent/cairn-9167-builder-0";
        let split = || cairn_vcs::CoordinateResolutionError::Unsettled {
            heads: vec!["aa11".into(), "bb22".into()],
        };
        let error = map_own_coordinate_error(split(), branch, Some(branch));
        assert!(
            matches!(
                &error,
                BranchRefResolutionError::UnsettledStore { own_head: None, .. }
            ),
            "{error:?}"
        );
        let unknown = error.to_string();
        assert!(
            unknown.contains("2 operation histories (aa11, bb22)"),
            "{unknown}"
        );
        assert!(unknown.contains("retrying will not help"), "{unknown}");
        assert!(unknown.contains("cairn:~/diff"), "{unknown}");
        assert!(unknown.contains("cairn://bug"), "{unknown}");

        let mut error = map_own_coordinate_error(split(), branch, Some(branch));
        if let BranchRefResolutionError::UnsettledStore { own_head, .. } = &mut error {
            *own_head = Some("0123abcd".into());
        }
        let known = error.to_string();
        assert!(known.contains("branch:\"0123abcd\""), "{known}");
        assert!(!known.contains("cairn:~/diff"), "{known}");
    }

    #[test]
    fn job_rev_prefers_its_own_branch() {
        assert_eq!(
            resolve_job_rev(
                Some("agent/cairn-1-builder-1".into()),
                Some("agent/cairn-1-coordinator-0".into()),
                "main"
            ),
            "agent/cairn-1-builder-1"
        );
    }

    #[test]
    fn branchless_job_falls_back_to_its_base_branch() {
        // The base branch target: the job mints no branch and works directly on
        // the coordinate it was launched from, which for a child issue is its
        // parent's integration branch — not the project default.
        assert_eq!(
            resolve_job_rev(None, Some("agent/cairn-1-coordinator-0".into()), "main"),
            "agent/cairn-1-coordinator-0"
        );
    }

    #[test]
    fn branchless_job_with_no_base_falls_back_to_the_project_default() {
        assert_eq!(resolve_job_rev(None, None, "trunk"), "trunk");
    }
}
