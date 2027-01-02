use super::requests::seat::RequestedSeat;

use super::*;

use cairn_config::project_settings::CheckWhen;
use cairn_config::project_source::ConfigRevision;

use cairn_db::storage::check_request_payloads::{context_base, put_context};

use cairn_db::storage::check_request_writes::check_request_change_conn;

use cairn_db::turso::IntoParams;

#[doc(hidden)]
pub fn capture_of(captured: &CapturedRevision) -> CheckCapture {
    let prepared = captured.prepared.as_ref();
    CheckCapture {
        authority: if prepared.is_some() {
            "managed"
        } else {
            "exact"
        }
        .to_string(),
        authenticated_authority: Some(captured.revision.authority.clone()),
        revision: captured.rev().to_string(),
        head_before: prepared.map(|prepared| prepared.head_before.clone()),
        head_after: captured.commit_id.clone(),
        git_tree: prepared.map(|prepared| prepared.git_tree.clone()),
        base_branch: prepared.map(|prepared| prepared.base_branch.clone()),
        base_commit: prepared.map(|prepared| prepared.base_commit.clone()),
        advanced: prepared.is_some_and(|prepared| prepared.advanced),
        attempts: prepared.map(|prepared| prepared.attempts),
        warnings: prepared
            .map(|prepared| prepared.warnings.clone())
            .unwrap_or_default(),
        declined_onto: prepared
            .and_then(|prepared| prepared.declined_carry.as_ref())
            .map(|declined| declined.onto_base.clone()),
        provenance: captured.provenance(),
    }
}

pub(super) fn thread_session_coordinate_refusal(check_name: &str) -> String {
    format!(
        "cairn check run records {check_name:?} against the sealed commit of the branch whose \
         work it is, and this session belongs to a thread: a thread runs on the project's base \
         branch and owns no branch of its own. Name the revision explicitly to record a verdict \
         from here — `cairn check run {check_name} --branch <revision>` — or run the suite's \
         command in a shell for an answer that is yours alone and records nothing."
    )
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct ManualRunRow {
    pub(super) job_id: String,
    pub(super) project_id: String,
    pub(super) project_key: String,
    pub(super) repository_path: String,
    pub integration_target: String,
    pub branch: Option<String>,
}

#[doc(hidden)]
pub async fn job_of_run(db: &LocalDb, run_id: &str) -> Result<String, String> {
    db.query_opt_text(
        "SELECT job_id FROM runs WHERE id = ?1 AND job_id IS NOT NULL",
        (run_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("run {run_id} has no resolvable job coordinate"))
}

#[doc(hidden)]
pub async fn load_manual_job_row(db: &LocalDb, job_id: &str) -> Result<ManualRunRow, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.id, j.project_id, p.key, p.repo_path,
                            COALESCE(j.base_branch, p.default_branch, 'main'),
                            j.branch
                     FROM jobs j
                     JOIN projects p ON p.id = j.project_id
                     WHERE j.id = ?1
                     LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            let row = rows.next().await?.ok_or_else(|| {
                cairn_core_base::storage::DbError::Row(format!(
                    "job {job_id} has no resolvable check coordinate"
                ))
            })?;
            Ok(ManualRunRow {
                job_id: row.text(0)?,
                project_id: row.text(1)?,
                project_key: row.text(2)?,
                repository_path: row.text(3)?,
                integration_target: row.text(4)?,
                branch: row.opt_text(5)?.filter(|branch| !branch.trim().is_empty()),
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub enum ManualCheckRevision {
    OwnHead,
    OwnHeadLiteral,
    Captured(Box<CapturedRevision>),
    Managed(Box<TypedRevision>),
}

#[doc(hidden)]
pub struct ManualCheckCoordinate {
    pub commit: String,
    pub attribution_label: String,
    pub attribution_commit: Option<String>,
    pub capture: Option<CheckCapture>,
}

#[derive(Debug)]
#[doc(hidden)]
pub enum ManualCheckError {
    Capture(crate::runs::branch::RevisionCaptureError),
    RequestClosed,
    Other(String),
}

impl From<String> for ManualCheckError {
    fn from(error: String) -> Self {
        Self::Other(error)
    }
}

impl From<ContractRunError> for ManualCheckError {
    fn from(error: ContractRunError) -> Self {
        match error {
            ContractRunError::RequestClosed => Self::RequestClosed,
            ContractRunError::Other(error) => Self::Other(error),
        }
    }
}

impl std::fmt::Display for ManualCheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Capture(error) => write!(f, "{error}"),
            Self::RequestClosed => write!(f, "the check request closed before it was seated"),
            Self::Other(error) => write!(f, "{error}"),
        }
    }
}

#[doc(hidden)]
pub async fn capture_manual_check_coordinate(
    orch: &Orchestrator,
    row: &ManualRunRow,
    revision: ManualCheckRevision,
    check_name: &str,
    request_number: Option<u64>,
) -> Result<ManualCheckCoordinate, ManualCheckError> {
    let request_named = match request_number {
        Some(number) => Some(check_request_named(orch, row, number, check_name).await),
        None => None,
    };
    let request_spec = request_named
        .as_ref()
        .and_then(|request| request.revision_spec.clone());
    let captured = match revision {
        ManualCheckRevision::Captured(captured) => *captured,
        ManualCheckRevision::Managed(revision) => {
            off_frame(|| capture_managed_for_check(orch, *revision, request_named)).await?
        }
        ManualCheckRevision::OwnHead => match row.branch.as_deref() {
            Some(branch) => {
                let revision = crate::runs::branch::resolve_own_branch_revision(
                    orch,
                    &row.project_id,
                    branch,
                    &row.job_id,
                )
                .await?;
                off_frame(|| capture_managed_for_check(orch, revision, request_named)).await?
            }
            None => {
                return own_logical_head(orch, row, check_name)
                    .await
                    .map_err(Into::into);
            }
        },
        ManualCheckRevision::OwnHeadLiteral => {
            return own_logical_head(orch, row, check_name)
                .await
                .map_err(Into::into);
        }
    };
    let judged_base = if row.branch.is_some()
        && off_frame(|| names_a_commit(orch, row, &captured, request_spec.as_deref())).await
    {
        off_frame(|| {
            crate::execution::checks_status::base_judging_own_commit(
                orch,
                &row.job_id,
                &captured.commit_id,
            )
        })
        .await
    } else {
        None
    };
    let (attribution_label, attribution_commit) = match judged_base {
        Some(base) => (row.integration_target.clone(), Some(base)),
        None => captured.attribution(),
    };
    Ok(ManualCheckCoordinate {
        commit: captured.commit_id.clone(),
        attribution_label,
        attribution_commit,
        capture: Some(capture_of(&captured)),
    })
}

// WHY: A redrive classifies the recorded commit, so only the filed spec still says that the
// request named the default branch or a ref rather than a commit.
async fn names_a_commit(
    orch: &Orchestrator,
    row: &ManualRunRow,
    captured: &CapturedRevision,
    request_spec: Option<&str>,
) -> bool {
    use cairn_checks::contract::{ExactRevisionKind, RevisionAuthority};
    let exact_commit = |capture: &CapturedRevision| {
        matches!(
            capture.revision.authority,
            RevisionAuthority::Exact {
                kind: ExactRevisionKind::Commit,
                ..
            }
        )
    };
    if captured.prepared.is_some() || !exact_commit(captured) {
        return false;
    }
    let Some(spec) = request_spec.filter(|spec| *spec != captured.revision.requested) else {
        return true;
    };
    match classify_manual_check_revision(orch, &row.job_id, spec).await {
        Ok(ManualCheckRevision::Managed(_)) => true,
        Ok(ManualCheckRevision::Captured(filed)) => exact_commit(&filed),
        _ => false,
    }
}

pub(super) struct CheckRequestNamed {
    named: String,
    revision_spec: Option<String>,
    requester_job_id: Option<String>,
}

async fn check_request_named(
    orch: &Orchestrator,
    row: &ManualRunRow,
    number: u64,
    check_name: &str,
) -> CheckRequestNamed {
    use super::requests::{load_request_by_segment, request_db, request_uri};
    let uri = request_uri(&row.project_key, number);
    let request = match request_db(orch, &row.project_id).await {
        Ok(db) => load_request_by_segment(&db, &row.project_id, &number.to_string())
            .await
            .ok()
            .flatten()
            .map(|(request, _)| request),
        Err(_) => None,
    };
    let named = match &request {
        Some(request) => format!("{uri} (`{check_name}`, filed by {})", request.requester_ref),
        None => format!("{uri} (`{check_name}`)"),
    };
    CheckRequestNamed {
        named,
        revision_spec: request
            .as_ref()
            .and_then(|request| request.revision_spec.clone()),
        requester_job_id: request.and_then(|request| request.requester_job_id),
    }
}

pub(super) async fn own_logical_head(
    orch: &Orchestrator,
    row: &ManualRunRow,
    check_name: &str,
) -> Result<ManualCheckCoordinate, String> {
    let commit = crate::execution::cache::resolve_job_logical_head(orch, &row.job_id)
        .await
        .map_err(|error| match error {
            crate::execution::cache::JobLogicalHeadError::Branchless {
                thread_owned: true, ..
            } => thread_session_coordinate_refusal(check_name),
            other => other.to_string(),
        })?;
    Ok(ManualCheckCoordinate {
        commit,
        attribution_label: row.integration_target.clone(),
        attribution_commit: None,
        capture: None,
    })
}

pub(super) async fn capture_managed_for_check(
    orch: &Orchestrator,
    revision: TypedRevision,
    request_named: Option<CheckRequestNamed>,
) -> Result<CapturedRevision, ManualCheckError> {
    use crate::runs::branch::CapturePurpose;
    let store = manual_check_store(orch, &revision.project_path).await?;
    let purpose = match request_named {
        Some(CheckRequestNamed {
            named,
            requester_job_id,
            ..
        }) => CapturePurpose::CheckRequest {
            named,
            requester_job_id,
        },
        None => CapturePurpose::Check,
    };
    crate::runs::branch::capture_revision(orch, revision, store, purpose)
        .await
        .map_err(ManualCheckError::Capture)
}

pub(crate) async fn attach_integration_cache_capture(
    orch: &Orchestrator,
    db: &LocalDb,
    snapshot: &mut CheckContractSnapshot,
    attempt_id: &str,
    capture: Option<CheckCapture>,
) -> Result<(), String> {
    let Some(capture) = capture else {
        return Ok(());
    };
    snapshot.project_caches = crate::runs::branch::resolve_requested_check_project_caches(
        orch,
        db,
        &snapshot.context.project_id,
        Path::new(&snapshot.repository_path),
        &snapshot.context.commit_sha,
        attempt_id,
        Some(&capture),
        Some(&crate::runs::branch::RequestedCacheCaller::IntegrationBaseline),
    )
    .await?;
    snapshot.capture = Some(capture);
    Ok(())
}

pub(super) async fn manual_check_store(
    orch: &Orchestrator,
    project_path: &Path,
) -> Result<PathBuf, String> {
    let jj_binary_path = orch.jj_binary_path.clone();
    let config_dir = orch.config_dir.clone();
    let project_repo = project_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
    })
    .await
    .map_err(|error| format!("manual check coordinate repository task failed: {error}"))?
}

#[doc(hidden)]
pub async fn resolve_manual_check_contract_snapshot(
    orch: &Orchestrator,
    job_id: &str,
    check_name: &str,
    revision: ManualCheckRevision,
    placement_override: Option<&crate::execution::check_placement::CheckPlacementOverride>,
    request_number: Option<u64>,
    selection: RequestedSelection,
) -> Result<CheckContractSnapshot, ManualCheckError> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let row = load_manual_job_row(&db, job_id).await?;
    let prepared_capture = match &revision {
        ManualCheckRevision::Captured(capture) if capture.prepared.is_some() => {
            Some(Box::new(capture.clone()))
        }
        _ => None,
    };
    let coordinate = off_frame(|| {
        capture_manual_check_coordinate(orch, &row, revision, check_name, request_number)
    })
    .await?;
    let ManualRunRow {
        job_id,
        project_id,
        project_key,
        repository_path,
        ..
    } = row;
    let (request_id, recorded_context, provenance, pin_bump) = if let Some(number) = request_number
    {
        let record = db.query_opt(
            format!(
                "SELECT id, {}, cache_provenance_json, cadence FROM check_requests WHERE project_id=?1 AND number=?2",
                context_base("check_requests"),
            ),
            cairn_db::turso::params![project_id.as_str(), number as i64],
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?, row.opt_text(3)?)),
        ).await.map_err(|error| error.to_string())?;
        match record {
            Some((id, context, provenance, cadence)) => (
                id,
                context
                    .map(|json| serde_json::from_str::<ManualCheckRecoveryContext>(&json))
                    .transpose()
                    .map_err(|error| format!("unreadable sealed manual check context: {error}"))?,
                provenance
                    .map(|json| {
                        serde_json::from_str::<super::requests::RequestCacheProvenance>(&json)
                    })
                    .transpose()
                    .map_err(|error| {
                        format!("unreadable authenticated check provenance: {error}")
                    })?,
                cadence.as_deref() == Some(super::requests::PIN_BUMP_CADENCE),
            ),
            None => (String::new(), None, None, false),
        }
    } else {
        (String::new(), None, None, false)
    };
    let recorded_revision = recorded_context.as_ref().map(|context| {
        context
            .governing_revision
            .clone()
            .unwrap_or_else(|| ConfigRevision::InTreeCommit(coordinate.commit.clone()))
    });
    let attribution_commit = if pin_bump {
        prepared_capture
            .as_ref()
            .and_then(|capture| capture.attribution().1)
            .or_else(|| {
                recorded_context
                    .as_ref()?
                    .capture
                    .as_ref()?
                    .base_commit
                    .clone()
            })
            .or(coordinate.attribution_commit)
    } else {
        coordinate.attribution_commit
    };
    let mut snapshot = off_frame(|| {
        resolve_check_contract_at_revision(
            orch,
            db.clone(),
            CheckRunTarget {
                job_id,
                project_id,
                project_key,
                repository_path,
                attribution_target: coordinate.attribution_label,
                attribution_commit,
            },
            coordinate.commit,
            recorded_revision.as_ref(),
            check_name,
            placement_override,
            selection,
        )
    })
    .await?;
    snapshot.capture = recorded_context
        .map(|context| context.capture)
        .unwrap_or_else(|| {
            provenance
                .as_ref()
                .and_then(|provenance| provenance.filing_capture.clone())
                .or(coordinate.capture)
        });
    if let Some(capture) = prepared_capture.filter(|_| pin_bump) {
        let issue = db
            .query_opt_text(
                "SELECT issue_id FROM jobs WHERE id=?1",
                (snapshot.context.job_id.clone(),),
            )
            .await
            .map_err(|error| error.to_string())?;
        snapshot.project_caches = off_frame(|| {
            crate::runs::branch::resolve_automatic_check_project_caches(
                orch,
                &capture,
                &request_id,
                issue.as_deref(),
            )
        })
        .await?;
        return Ok(snapshot);
    }
    snapshot.project_caches = off_frame(|| {
        crate::runs::branch::resolve_requested_check_project_caches(
            orch,
            &db,
            &snapshot.context.project_id,
            Path::new(&snapshot.repository_path),
            &snapshot.context.commit_sha,
            &request_id,
            snapshot.capture.as_ref(),
            provenance.as_ref().map(|provenance| &provenance.caller),
        )
    })
    .await?;
    Ok(snapshot)
}

pub(super) const MANUAL_CHECK_BRANCH_FORMS: &str = "--branch takes a branch name (`main`, \
     `agent/cairn-123-builder-0`), a commit id, or a node URI \
     (`cairn://p/PROJECT/ISSUE/EXEC/NODE`), the same forms `read ?branch=` and `run branch:` take";

#[doc(hidden)]
pub async fn classify_manual_check_revision(
    orch: &Orchestrator,
    job_id: &str,
    branch: &str,
) -> Result<ManualCheckRevision, String> {
    use crate::runs::branch::{
        capture_revision, resolve_typed_revision, CapturePurpose, RevisionCaptureError,
        RevisionScope,
    };
    use cairn_checks::contract::RevisionAuthority;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let row = load_manual_job_row(&db, job_id).await?;
    let revision = resolve_typed_revision(orch, RevisionScope::Project(&row.project_id), branch)
        .await
        .map_err(|error| manual_check_branch_refusal(&error))?;
    if matches!(revision.authority, RevisionAuthority::Managed { .. }) {
        return Ok(ManualCheckRevision::Managed(Box::new(revision)));
    }
    let store = manual_check_store(orch, &revision.project_path).await?;
    capture_revision(orch, revision, store, CapturePurpose::Check)
        .await
        .map(|captured| ManualCheckRevision::Captured(Box::new(captured)))
        .map_err(|error| match error {
            RevisionCaptureError::Resolution(error) => manual_check_branch_refusal(&error),
            other => other.to_string(),
        })
}

pub(super) fn manual_check_branch_refusal(
    error: &crate::runs::branch::BranchRefResolutionError,
) -> String {
    use crate::runs::branch::BranchRefResolutionError;
    match error {
        BranchRefResolutionError::Invalid { .. }
        | BranchRefResolutionError::Unresolvable { .. }
        | BranchRefResolutionError::Ambiguous { .. } => {
            format!("{error}. {MANUAL_CHECK_BRANCH_FORMS}.")
        }
        BranchRefResolutionError::Conflicted { .. }
        | BranchRefResolutionError::OwnBranchLost { .. }
        | BranchRefResolutionError::UnsettledStore { .. }
        | BranchRefResolutionError::WorkspaceUnavailable { .. }
        | BranchRefResolutionError::WorkspaceUninitialized { .. } => error.to_string(),
    }
}

#[doc(hidden)]
pub struct CheckRunTarget {
    pub job_id: String,
    pub project_id: String,
    pub project_key: String,
    pub repository_path: String,
    pub attribution_target: String,
    pub attribution_commit: Option<String>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn resolve_check_contract_at_commit(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    target: CheckRunTarget,
    commit: String,
    check_name: &str,
    placement_override: Option<&crate::execution::check_placement::CheckPlacementOverride>,
    selection: RequestedSelection,
) -> Result<CheckContractSnapshot, String> {
    resolve_check_contract_at_revision(
        orch,
        db,
        target,
        commit,
        None,
        check_name,
        placement_override,
        selection,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_check_contract_at_revision(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    target: CheckRunTarget,
    commit: String,
    revision: Option<&ConfigRevision>,
    check_name: &str,
    placement_override: Option<&crate::execution::check_placement::CheckPlacementOverride>,
    selection: RequestedSelection,
) -> Result<CheckContractSnapshot, String> {
    resolve_revision_contract(
        orch,
        db,
        target,
        commit,
        revision,
        check_name,
        placement_override,
        selection,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_revision_contract(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    target: CheckRunTarget,
    commit: String,
    revision: Option<&ConfigRevision>,
    check_name: &str,
    placement_override: Option<&crate::execution::check_placement::CheckPlacementOverride>,
    selection: RequestedSelection,
    unpinned_own_base: bool,
) -> Result<CheckContractSnapshot, String> {
    let CheckRunTarget {
        job_id,
        project_id,
        project_key,
        repository_path,
        attribution_target,
        attribution_commit,
    } = target;
    let repository = PathBuf::from(&repository_path);
    let contribution =
        check_name.strip_prefix(cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX);
    let (
        checks,
        extra_inputs,
        unsupported,
        governing_revision,
        workspace_policy,
        sealed_workspace_check,
    ) = if let Some(name) = contribution {
        let (command, governing) = orch
            .upstream()
            .requested_check(orch, &db, &project_id, name, revision)
            .await?;
        let check = serde_json::from_value::<CheckCommand>(serde_json::json!({
            "command": command,
        }))
        .map_err(|error| error.to_string())?;
        let extra = HashMap::new();
        let (policy, seal) = if let ConfigRevision::WorkspaceCommit { project_id, sha } = &governing
        {
            let context =
                cairn_core_base::project_source_context::ProjectSourceContext::load_at_revision(
                    &db,
                    &orch.config_dir,
                    project_id,
                    &governing,
                )
                .await?;
            let policy =
                crate::config::project_settings::load_execution_project_policy(&context.source())?;
            let seal = workspace_check_config(project_id, sha, &policy, &extra);
            (Some(policy), Some(seal))
        } else {
            (None, None)
        };
        (
            HashMap::from([(check_name.to_string(), check)]),
            extra,
            Default::default(),
            governing,
            policy,
            seal,
        )
    } else {
        let sealed = match revision {
            Some(revision) => {
                load_checks_contract_at_revision(
                    &db,
                    &orch.config_dir,
                    &project_id,
                    &repository,
                    &commit,
                    revision,
                )
                .await
            }
            None => {
                load_checks_contract_at_commit_detailed(
                    &db,
                    &orch.config_dir,
                    &project_id,
                    &repository,
                    &commit,
                )
                .await
            }
        }
        .map_err(|error| error.manual_diagnostic(&commit))?;
        let sealed_workspace_check = sealed.workspace_check_config();
        let CommitChecksContract {
            contract:
                ChecksContract {
                    checks,
                    extra_inputs,
                    unsupported,
                    budgets: _,
                },
            governing_revision,
            workspace_policy,
            ..
        } = sealed;
        (
            checks,
            extra_inputs,
            unsupported,
            governing_revision,
            workspace_policy,
            sealed_workspace_check,
        )
    };
    let check = checks
        .get(check_name)
        .ok_or_else(|| match unsupported.get(check_name) {
            Some(unsupported) => format!("check {check_name:?} {}", unsupported.notice),
            None => format!("configured check {check_name:?} was not found"),
        })?;
    let placement = crate::execution::check_placement::resolve_check_placement_with_roles(
        check_name,
        check,
        placement_override,
        |name| orch.fleet.executor_platform_named(name),
        |name| {
            orch.fleet.executor_ids_named(name).iter().any(|id| {
                orch.fleet.machine_role(id)
                    == cairn_common::executor_protocol::MachineRole::ExplicitOnly
            })
        },
    )?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let jj = if unpinned_own_base {
        jj
    } else {
        immutable_read_jj(&jj, &repository, &[&commit])?
    };
    let tree_hash = cairn_core_base::jj::logical_tree_hash(&jj, &repository, &commit)?;
    let entries = cairn_core_base::jj::tree_entries(&jj, &repository, &commit);
    let entries = if workspace_policy.is_some() {
        Some(entries.map_err(|error| {
            format!("could not validate sealed Workspace runner support at {commit}: {error}")
        })?)
    } else {
        entries.ok()
    };
    let blobs = TreeBlobs {
        jj: &jj,
        repository: &repository,
    };
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    if workspace_policy.is_some() {
        crate::execution::inputs::workspace_runner_support(&snapshot)?;
    }
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    let change = resolve_base_relative_change(
        &orch.jj_binary_path,
        &orch.config_dir,
        &repository,
        &commit,
        &attribution_target,
        attribution_commit.as_deref().unwrap_or(&attribution_target),
        check_name,
        Some((db.clone(), project_id.clone())),
        crate::execution::lint_baseline::BaselineGoverning::sealed(
            &governing_revision,
            &checks,
            &extra_inputs,
            workspace_policy.as_ref(),
        ),
        unpinned_own_base,
    )
    .await
    .map_err(|error| {
        format!(
            "Manual-check planning infrastructure failure: could not compute the base-relative \
             inputs {check_name} runs against: {error}"
        )
    })?;
    let (mut plan, input_hash) = manual_check_plan(
        &checks,
        &inputs,
        entries.as_deref(),
        &tree_hash,
        check_name,
        &repository,
        change.basis(),
        (selection == RequestedSelection::Related).then_some(change.changed.as_slice()),
    )?;
    let input_hash = match workspace_policy.as_ref() {
        Some(policy) => {
            plan.workspace_inputs_reusable =
                crate::execution::check_identity::workspace_inputs_reusable(policy);
            crate::execution::check_identity::workspace_input_hash(
                &input_hash,
                check,
                policy,
                &extra_inputs,
            )
        }
        None => input_hash,
    };
    let input_hash = if contribution.is_some() {
        crate::execution::check_identity::contribution_input_hash(
            &commit,
            check_name,
            &check.command,
            &governing_revision,
        )
    } else {
        input_hash
    };
    let selects_from_change = plan.scope == CheckScope::Partial
        || (is_base_relative(check_name, check)
            && crate::execution::selection::whole_suite_command(check)
                .map_or(true, |whole_suite| whole_suite != plan.command));
    let related = selects_from_change.then(|| RelatedSelection {
        files: crate::execution::selection::matched_change_paths(
            inputs.for_check(check_name),
            &change.changed,
        )
        .len(),
        base: change.base.clone(),
    });
    plan.verdict_platforms = placement.verdict_platforms.clone();
    plan.verdict_executor_ids = placement
        .executor_name
        .as_deref()
        .map(|name| orch.fleet.executor_ids_named(name));
    let compile_proof = matches!(check.when, CheckWhen::Handoff | CheckWhen::Batch)
        .then(|| {
            let blobs = TreeBlobs {
                jj: &jj,
                repository: &repository,
            };
            crate::execution::checks_base_compile::lane_compile_proof(
                &plan,
                check,
                &inputs,
                &change.changed,
                &TreeSnapshot::new(entries.as_deref(), &blobs),
            )
        })
        .flatten()
        .map(|lane| cairn_checks::run::snapshot::ContractCompileProof {
            lane,
            evidence_lanes: crate::execution::checks_base_compile::evidence_lanes(&checks),
        });
    let configured_check = check.clone();
    let timeout_ms =
        resolve_check_timeout_ms(Some(&configured_check), DEFAULT_REVIEW_CHECK_TIMEOUT_MS);
    let entry =
        crate::execution::cache::get_check_result(db, &project_id, check_name, &input_hash)?;
    let sealed_coordinate = crate::execution::cache::SealedCheckCoordinate::new(
        &commit,
        governing_revision.clone(),
        &tree_hash,
        &input_hash,
    );
    Ok(CheckContractSnapshot {
        context: ManualCheckCacheContext {
            project_id,
            project_key,
            job_id,
            commit_sha: commit,
            tree_hash,
            input_hash,
            cacheable: plan.allows_key_reuse(),
            entry,
        },
        sealed_coordinate,
        repository_path,
        change,
        governing_revision,
        sealed_workspace_check,
        workspace_policy,
        configured_check,
        placement,
        plan,
        related,
        timeout_ms: timeout_ms.into(),
        capture: None,
        project_caches: None,
        compile_proof,
    })
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn resolve_base_relative_change(
    jj_binary_path: &str,
    config_dir: &Path,
    project_repository: &Path,
    head: &str,
    target: &str,
    target_revision: &str,
    check_name: &str,
    baseline_store: Option<(Arc<LocalDb>, String)>,
    governing: crate::execution::lint_baseline::BaselineGoverning,
    unpinned_own_base: bool,
) -> Result<BaseRelativeChange, String> {
    let jj = cairn_core_base::jj::environment(jj_binary_path, config_dir);
    let (repository, base) = if unpinned_own_base {
        // WHY: The caller already read the exact commit's tree. Its own-base diff is empty
        // without importing the candidate into the coordinator's Jujutsu store.
        if head != target_revision {
            return Err("an unpinned check requires an exact own-base candidate".into());
        }
        cairn_vcs::jj::ObjectReader::open(project_repository)?.root_entry_names(head)?;
        (project_repository.to_path_buf(), head.to_string())
    } else {
        let repository = {
            let jj = jj.clone();
            let config_dir = config_dir.to_path_buf();
            let project_repo = project_repository.to_path_buf();
            tokio::task::spawn_blocking(move || {
                cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
            })
            .await
            .map_err(|error| format!("coordinate repository task failed: {error}"))??
        };
        let target_revision =
            cairn_core_base::jj::store_base_revision(&repository, target_revision);
        let base = cairn_vcs::merge_base(&repository, head, &target_revision)
            .await
            .map_err(|error| {
                format!(
                    "the fork point of {head} with integration target {target:?} at \
                     {target_revision} is unresolvable: {error}"
                )
            })?
            .base;
        (repository, base)
    };
    let jj = if unpinned_own_base {
        jj
    } else {
        immutable_read_jj(&jj, &repository, &[head, base.as_str()])?
    };
    let head = head.to_string();
    let names_base_blobs = needs_executor_base_content(check_name);
    let target = target.to_string();
    let object_repository = project_repository.to_path_buf();
    let check_name = check_name.to_string();
    tokio::task::spawn_blocking(move || {
        let changed = if unpinned_own_base {
            Vec::new()
        } else {
            logical_changed_files(&jj, &repository, &base, &head).map_err(|error| {
                format!("the changed files of {base}..{head} could not be read: {error}")
            })?
        };
        let base_entries = names_base_blobs
            .then(|| executor_base_content_entries(&jj, &repository, &base, &head, &changed))
            .transpose()
            .map_err(|error| format!("the tree of base {base} could not be read: {error}"))?;
        let base_findings = baseline_store.and_then(|(db, project_id)| {
            crate::execution::lint_baseline::lint_baseline_for(
                &crate::execution::lint_baseline::LintBaselineSource {
                    governing: &governing,
                    jj: &jj,
                    object_repository: &object_repository,
                    repository: &repository,
                    base: &base,
                    head: &head,
                    base_label: Some(&target),
                },
                db,
                &project_id,
                [check_name.as_str()],
            )
        });
        Ok(BaseRelativeChange {
            jj,
            repository,
            base,
            head,
            target,
            changed,
            base_entries,
            base_findings,
        })
    })
    .await
    .map_err(|error| format!("manual check change task failed: {error}"))?
}

pub async fn manual_check_cache_context(
    orch: &Orchestrator,
    run_id: &str,
    check_name: &str,
) -> Result<ManualCheckCacheContext, String> {
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = job_of_run(&db, run_id).await?;
    Ok(resolve_manual_check_contract_snapshot(
        orch,
        &job_id,
        check_name,
        ManualCheckRevision::OwnHeadLiteral,
        None,
        None,
        RequestedSelection::Related,
    )
    .await
    .map_err(|error| error.to_string())?
    .context)
}

#[doc(hidden)]
pub struct ManualCheckRequest<'a> {
    pub check_name: &'a str,
    pub revision: ManualCheckRevision,
    pub placement: Option<crate::execution::check_placement::CheckPlacementOverride>,
    pub retry: bool,
    pub selection: RequestedSelection,
    pub check_request: Option<ManualCheckRequestRow<'a>>,
    pub seat: ManualSeat<'a>,
}

#[doc(hidden)]
pub enum ManualSeat<'a> {
    Chosen(cairn_fleet::seat::CheckSeat),
    Requested(&'a super::requests::seat::SeatJudge),
}

impl ManualSeat<'_> {
    #[doc(hidden)]
    pub async fn resolve(
        self,
        orch: &Orchestrator,
        judged_commit: &str,
    ) -> (cairn_fleet::seat::CheckSeat, Option<RequestedSeat>) {
        match self {
            Self::Chosen(seat) => (seat, None),
            Self::Requested(judge) => {
                let decision = judge.decide(orch, judged_commit).await;
                (decision.seat.clone(), Some(decision))
            }
        }
    }
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct ManualCheckRequestRow<'a> {
    pub id: &'a str,
    pub number: u64,
    pub batch: bool,
}

#[doc(hidden)]
pub async fn record_request_resolution(
    db: &LocalDb,
    handle: &str,
    contract: &CheckContractSnapshot,
    seat: Option<&RequestedSeat>,
) -> Result<(), ManualCheckError> {
    use super::requests::OPEN_STATES;
    let recovery = ManualCheckRecoveryContext {
        governing_revision: Some(contract.governing_revision.clone()),
        project_key: contract.context.project_key.clone(),
        command: Some(contract.plan.command.clone()),
        placement: contract.placement.clone(),
        capture: contract.capture.clone(),
        related: contract.related.clone(),
        runtime_instruments: contract
            .plan
            .verdict_runtime
            .iter()
            .map(|(name, _)| name.clone())
            .collect(),
    };
    let context = serde_json::to_string(&recovery).map_err(|error| error.to_string())?;
    let reuse_environment = contract
        .plan
        .allows_key_reuse()
        .then(|| effective_verdict_environment_hash(&contract.plan, &[]));
    let open_only = if seat.is_some() {
        format!(" AND state IN {OPEN_STATES} AND cancel_requested_by IS NULL")
    } else {
        String::new()
    };
    let saved_context = context_base("check_requests");
    let sql = format!(
        "UPDATE check_requests SET commit_sha=?4,tree_hash=?5,input_hash=?6,disposition='fresh',
            reuse_environment_hash=?9,seat=COALESCE(?10,seat),seat_reason=COALESCE(?11,seat_reason),
            state=CASE WHEN state='accepted' THEN 'queued' ELSE state END,
            queued_at_ms=COALESCE(queued_at_ms,?7),updated_ms=?7
         WHERE project_id=?2 AND id=?3 AND (commit_sha IS NULL OR commit_sha=?4)
           AND ({saved_context} IS NULL OR {saved_context}=?1
                OR (?8=1 AND json_extract({saved_context},'$.governing_revision') IS NULL)){open_only}"
    );
    let params = cairn_db::turso::params![
        context.as_str(),
        contract.context.project_id.as_str(),
        handle,
        contract.context.commit_sha.as_str(),
        contract.context.tree_hash.as_str(),
        contract.context.input_hash.as_str(),
        chrono::Utc::now().timestamp_millis(),
        i64::from(matches!(
            contract.governing_revision,
            ConfigRevision::InTreeCommit(_)
        )),
        reuse_environment,
        seat.map(|seat| seat.seat_code().to_string()),
        seat.map(|seat| seat.reason.code().to_string()),
    ]
    .into_params()
    .map_err(|error| format!("could not persist check request context: {error}"))?;
    let handle_id = handle.to_string();
    let updated = db
        .write(move |conn| {
            let (sql, params, handle_id, context) = (
                sql.clone(),
                params.clone(),
                handle_id.clone(),
                context.clone(),
            );
            Box::pin(async move {
                let updated = check_request_change_conn(conn, sql, params).await?;
                if updated == 1 {
                    put_context(conn, &handle_id, &context).await?;
                }
                Ok(updated)
            })
        })
        .await
        .map_err(|error| format!("could not persist check request context: {error}"))?;
    if updated != 1 && seat.is_some() {
        let closed = db
            .query_opt_i64(
                format!(
                    "SELECT 1 FROM check_requests
                      WHERE project_id=?1 AND id=?2
                        AND (state NOT IN {OPEN_STATES} OR cancel_requested_by IS NOT NULL)"
                ),
                (contract.context.project_id.clone(), handle.to_string()),
            )
            .await
            .map_err(|error| format!("could not read check request {handle}: {error}"))?;
        if closed.is_some() {
            return Err(ManualCheckError::RequestClosed);
        }
    }
    if updated != 1 {
        return Err(ManualCheckError::Other(format!(
            "check request {handle} has no durable row, or it already resolved to a different sealed contract than {}",
            contract.context.commit_sha
        )));
    }
    Ok(())
}

#[doc(hidden)]
pub async fn recorded_request_capture(
    db: &LocalDb,
    project_id: &str,
    handle: &str,
) -> Option<CheckCapture> {
    let context = db
        .query_opt_text(
            format!(
                "SELECT {} FROM check_requests WHERE project_id=?1 AND id=?2",
                context_base("check_requests"),
            ),
            (project_id.to_string(), handle.to_string()),
        )
        .await
        .ok()
        .flatten()?;
    serde_json::from_str::<ManualCheckRecoveryContext>(&context)
        .ok()?
        .capture
}

#[doc(hidden)]
pub async fn run_manual_configured_check_with_progress(
    orch: &Orchestrator,
    job_id: &str,
    request: ManualCheckRequest<'_>,
    progress: ManualCheckProgress,
) -> Result<ManualConfiguredCheckResult, ManualCheckError> {
    off_frame(|| drive_manual_configured_check(orch, job_id, request, progress, None)).await
}

pub(super) async fn drive_manual_configured_check(
    orch: &Orchestrator,
    job_id: &str,
    request: ManualCheckRequest<'_>,
    progress: ManualCheckProgress,
    preparation: Option<(
        super::requests::PreparationPermit,
        &cairn_fleet::execution_lifetime::PlacementStop,
    )>,
) -> Result<ManualConfiguredCheckResult, ManualCheckError> {
    let ManualCheckRequest {
        check_name,
        revision,
        placement,
        retry,
        selection,
        check_request,
        seat,
    } = request;
    let contract = Box::new(
        off_frame(|| {
            resolve_manual_check_contract_snapshot(
                orch,
                job_id,
                check_name,
                revision,
                placement.as_ref(),
                check_request.map(|request| request.number),
                selection,
            )
        })
        .await?,
    );
    #[cfg(any(test, feature = "test-utils"))]
    super::requests::pause_branch_race(orch, "captured").await;
    let seating = match (check_request, &seat) {
        (Some(request), ManualSeat::Requested(_)) => {
            Some(super::requests::reseat::seating(request.id, check_name).await)
        }
        _ => None,
    };
    let (seat, judged_seat) = seat.resolve(orch, &contract.context.commit_sha).await;
    #[cfg(any(test, feature = "test-utils"))]
    super::requests::pause_branch_race(orch, "judged").await;
    let batch = check_request.is_some_and(|request| request.batch);
    let check_request = check_request.map(|request| request.id);
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &contract.context.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = contract.context.job_id.clone();
    let request_pin_refusal = request_pin_refusal(orch, placement.as_ref(), &contract);
    let mut _live_seat = None;
    if let Some(handle) = check_request {
        off_frame(|| record_request_resolution(&db, handle, &contract, judged_seat.as_ref()))
            .await?;
        if judged_seat.is_some() {
            use cairn_fleet::handle::AssignmentsFleetInternal as _;
            _live_seat = Some(orch.fleet.seat_check_request(handle, seat.clone()));
        }
        drop(seating);
        if off_frame(|| super::requests::withdrawn_since_capture(orch, &db, &job_id, handle))
            .await?
        {
            return Err(ManualCheckError::RequestClosed);
        }
        if let Some(refusal) = request_pin_refusal {
            return Ok(request_pin_refused_result(check_name, *contract, refusal));
        }
        let unknown_pin = cairn_checks::check_placement::unknown_executor_name_warning(
            &orch.fleet,
            contract.placement.selector.as_ref(),
        )
        .is_some();
        if !unknown_pin {
            off_frame(|| super::requests::note_at_resolution(orch, &db, handle)).await;
        }
    } else if let Some(refusal) = request_pin_refusal {
        return Ok(request_pin_refused_result(check_name, *contract, refusal));
    }
    let stop = preparation.as_ref().map(|(_, stop)| *stop);
    let mut permit = preparation.map(|(permit, _)| permit);
    let hold = match check_request {
        Some(handle) => {
            super::requests::compile_hold::HoldGate::for_contract(
                orch, &db, handle, &contract, stop,
            )
            .await
        }
        None => None,
    };
    loop {
        let mut parked = None;
        if let Some(hold) = &hold {
            let waiting = permit.take();
            let (admission, returned) = off_frame(|| hold.admit(waiting)).await?;
            permit = returned;
            if admission == super::requests::compile_hold::Admission::Clear {
                parked = hold.park();
            }
        }
        let released = permit.take();
        let result = off_frame(|| {
            execute_prepared_check_contract(
                orch,
                db.clone(),
                (*contract).clone(),
                CheckRunProducer {
                    identity: CheckProducer {
                        consumer: CheckConsumer::Requested,
                        consumer_ref: check_request.unwrap_or(&job_id).to_string(),
                        request_id: check_request.map(str::to_string),
                        batch,
                    },
                    adopt: None,
                    tool_use_id: match check_request {
                        Some(handle) => {
                            format!("manual-check:{job_id}:handle={handle}:{check_name}")
                        }
                        None => format!("manual-check:{job_id}:{check_name}"),
                    },
                    node_kind: "manual-check".to_string(),
                    owner_job_id: Some(job_id.clone()),
                    seat: seat.clone(),
                },
                retry,
                progress.clone(),
                stop.map(|stop| (Box::new(released) as _, stop)),
            )
        })
        .await?;
        drop(parked);
        let held = result
            .no_verdict
            .as_ref()
            .is_some_and(|none| none.kind == CheckFailureKind::BaseCompileHeld.as_str());
        if hold.is_none() || !held {
            return Ok(result);
        }
    }
}

fn request_pin_refusal(
    orch: &Orchestrator,
    pin: Option<&crate::execution::check_placement::CheckPlacementOverride>,
    contract: &CheckContractSnapshot,
) -> Option<String> {
    crate::execution::check_placement::unknown_applied_request_pin(
        &contract.configured_check,
        &contract.placement,
        pin?,
        |name| orch.fleet.unknown_executor_name_diagnostic(name),
    )
}

fn request_pin_refused_result(
    check_name: &str,
    contract: CheckContractSnapshot,
    refusal: String,
) -> ManualConfiguredCheckResult {
    let context = contract.context;
    let mut result = manual_configured_check_result(
        check_name,
        &context.project_key,
        context.commit_sha,
        context.tree_hash,
        context.input_hash,
        Some(contract.plan.command.as_str()),
        CheckOutcome::not_attempted(
            check_name.to_string(),
            CheckFailureKind::UnknownExecutorName,
            format!("Nothing was run: {refusal}"),
        ),
    );
    result.placement_note = contract.placement.note;
    result.capture = contract.capture;
    result
}

#[cfg(test)]
mod sealed_recovery_tests {
    use super::*;

    #[test]
    fn unknown_executor_name_is_a_manual_and_request_no_verdict() {
        let cause =
            "Configuration error: Unknown executor.name 'old-name'. Enrolled names: new-name.";
        let mut outcome = CheckOutcome::base_compile_held("lint".into(), cause.into());
        outcome.failure_kind = Some(CheckFailureKind::UnknownExecutorName);
        let result = manual_configured_check_result(
            "lint",
            "proj",
            "commit".into(),
            "tree".into(),
            "input".into(),
            None,
            outcome,
        );
        assert_eq!(result.exit_code, None);
        assert_eq!(result.observation_id, None);
        assert!(!result.passed && !result.reusable);
        let no_verdict = result.no_verdict.as_ref().unwrap();
        assert_eq!(no_verdict.kind, "unknown_executor_name");
        assert_eq!(no_verdict.cause, cause);
        assert_eq!(no_verdict.after_failures, None);
        let answer = super::super::requests::CheckRequestAnswer::Complete {
            result: Box::new(result),
        };
        assert_eq!(super::super::requests::verdict_words(&answer), cause);
    }
}
