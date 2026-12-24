use super::requests::seat::RequestedSeat;
use super::*;
use cairn_config::project_source::ConfigRevision;
use cairn_db::storage::check_request_payloads::{context_base, normalize, put_context};
use cairn_db::storage::merge_queue::check_request_change_conn;
use cairn_db::turso::IntoParams;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualCheckCacheContext {
    pub project_id: String,
    pub project_key: String,
    pub job_id: String,
    pub commit_sha: String,
    pub tree_hash: String,
    pub input_hash: String,
    pub(super) cacheable: bool,
    pub(super) entry: Option<crate::execution::cache::CheckResultCacheEntry>,
}

pub(super) const UNCACHED_RETRY_PREFIX: &str = "export CAIRN_BUILD_SERVICE_UNFIT=1\n";

pub(super) fn uncached_retry_command(command: &str) -> String {
    format!("{UNCACHED_RETRY_PREFIX}{command}")
}

pub(super) fn require_snapshot_command(
    expected: &str,
    submitted: &str,
) -> Result<(), CheckExecutionFailure> {
    if submitted == expected || submitted == uncached_retry_command(expected) {
        Ok(())
    } else {
        Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::Result,
            "manual check command diverged from its immutable contract snapshot",
        ))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CheckContractSnapshot {
    pub(crate) context: ManualCheckCacheContext,
    pub(super) sealed_coordinate: crate::execution::cache::SealedCheckCoordinate,
    pub(super) repository_path: String,
    pub(super) change: BaseRelativeChange,
    pub(super) governing_revision: ConfigRevision,
    pub(super) workspace_policy: Option<crate::config::project_settings::ExecutionProjectPolicy>,
    pub(super) sealed_workspace_check:
        Option<cairn_common::executor_protocol::WorkspaceCheckConfig>,
    pub(super) configured_check: CheckCommand,
    pub(super) placement: crate::execution::check_placement::EffectiveCheckPlacement,
    pub(super) plan: CheckPlan,
    pub(super) related: Option<RelatedSelection>,
    pub(super) timeout_ms: u64,
    pub(super) capture: Option<CheckCapture>,
    pub(crate) project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckCapture {
    pub authority: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) authenticated_authority: Option<crate::runs::branch::RevisionAuthority>,
    pub revision: String,
    pub head_before: Option<String>,
    pub head_after: String,
    pub git_tree: Option<String>,
    pub base_branch: Option<String>,
    pub base_commit: Option<String>,
    pub advanced: bool,
    pub attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declined_onto: Option<String>,
    pub provenance: String,
}

impl CheckCapture {
    pub(crate) fn of(captured: &CapturedRevision) -> Self {
        let prepared = captured.prepared.as_ref();
        Self {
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
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RelatedSelection {
    pub(crate) files: usize,
    pub(crate) base: String,
}

impl RelatedSelection {
    pub(crate) fn label(&self, parsed: Option<&ParsedCheckResult>) -> String {
        let base: String = self.base.chars().take(12).collect();
        let files = match self.files {
            1 => "1 changed file".to_string(),
            n => format!("{n} changed files"),
        };
        let scope = format!("related selection from {files} since {base}");
        match parsed {
            Some(parsed) if parsed.selection == "full" => format!(
                "{scope}, widened by its planner to every test ({} ran)",
                parsed.tests_run()
            ),
            Some(parsed) => format!("{scope}: {} ran, not the whole suite", parsed.tests_run()),
            None => format!("{scope}, not the whole suite"),
        }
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
pub(super) struct ManualRunRow {
    pub(super) job_id: String,
    pub(super) project_id: String,
    pub(super) project_key: String,
    pub(super) repository_path: String,
    pub(super) integration_target: String,
    pub(super) branch: Option<String>,
}

#[cfg(test)]
pub(super) async fn load_manual_run_row(
    db: &LocalDb,
    run_id: &str,
) -> Result<ManualRunRow, String> {
    let job_id = job_of_run(db, run_id).await?;
    load_manual_job_row(db, &job_id).await
}

pub(crate) async fn job_of_run(db: &LocalDb, run_id: &str) -> Result<String, String> {
    db.query_opt_text(
        "SELECT job_id FROM runs WHERE id = ?1 AND job_id IS NOT NULL",
        (run_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("run {run_id} has no resolvable job coordinate"))
}

pub(super) async fn load_manual_job_row(
    db: &LocalDb,
    job_id: &str,
) -> Result<ManualRunRow, String> {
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
pub(crate) enum ManualCheckRevision {
    OwnHead,
    OwnHeadLiteral,
    Captured(Box<CapturedRevision>),
    Managed(Box<TypedRevision>),
}

pub(super) struct ManualCheckCoordinate {
    pub(super) commit: String,
    pub(super) attribution_label: String,
    pub(super) attribution_commit: Option<String>,
    pub(super) capture: Option<CheckCapture>,
}

#[derive(Debug)]
pub(crate) enum ManualCheckError {
    Capture(crate::runs::branch::RevisionCaptureError),
    RequestClosed,
    Other(String),
}

impl From<String> for ManualCheckError {
    fn from(error: String) -> Self {
        Self::Other(error)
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

pub(super) async fn capture_manual_check_coordinate(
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
        capture: Some(CheckCapture::of(&captured)),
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
    use crate::runs::branch::{
        resolve_typed_revision, ExactRevisionKind, RevisionAuthority, RevisionScope,
    };
    let exact_commit = matches!(
        captured.revision.authority,
        RevisionAuthority::Exact {
            kind: ExactRevisionKind::Commit,
            ..
        }
    );
    if captured.prepared.is_some() || !exact_commit {
        return false;
    }
    let Some(spec) = request_spec.filter(|spec| *spec != captured.commit_id) else {
        return true;
    };
    resolve_typed_revision(orch, RevisionScope::Project(&row.project_id), spec)
        .await
        .is_ok_and(|filed| {
            matches!(
                filed.authority,
                RevisionAuthority::Managed { .. }
                    | RevisionAuthority::Exact {
                        kind: ExactRevisionKind::Commit,
                        ..
                    }
            )
        })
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

pub(crate) async fn capture_integration_baseline(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    expected_commit: &str,
) -> Result<Option<CheckCapture>, String> {
    use crate::runs::branch::{capture_default_check_revision, project_context_by_id_in_db};
    let context = crate::config::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        project_id,
    )
    .await?;
    if context.is_workspace() {
        return Ok(None);
    }
    let project = project_context_by_id_in_db(db, &orch.config_dir, project_id).await?;
    let Some(repository) = project.project_path else {
        return Ok(None);
    };
    let reader = crate::config::tree_readers::ObjectRepoTree {
        repo: repository.clone(),
    };
    if cairn_config::project_settings::load_project_caches_at(
        &repository,
        expected_commit,
        &reader,
    )?
    .is_empty()
    {
        return Ok(None);
    }
    let branch = project.default_branch;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repository);
    let captured =
        capture_default_check_revision(orch, project_id, &repository, &store, &branch).await?;
    if captured.commit_id != expected_commit {
        log::info!("project caches omitted for {project_id}@{expected_commit}: the checked commit is not the captured default-branch tip");
        return Ok(None);
    }
    Ok(Some(CheckCapture::of(&captured)))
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

pub(super) async fn resolve_manual_check_contract_snapshot(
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

pub(crate) async fn classify_manual_check_revision(
    orch: &Orchestrator,
    job_id: &str,
    branch: &str,
) -> Result<ManualCheckRevision, String> {
    use crate::runs::branch::{
        capture_revision, resolve_typed_revision, CapturePurpose, RevisionAuthority,
        RevisionCaptureError, RevisionScope,
    };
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

pub(crate) struct CheckRunTarget {
    pub(crate) job_id: String,
    pub(crate) project_id: String,
    pub(crate) project_key: String,
    pub(crate) repository_path: String,
    pub(crate) attribution_target: String,
    pub(crate) attribution_commit: Option<String>,
}

#[cfg(test)]
pub(crate) async fn resolve_check_contract_at_commit(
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
        let (command, governing) =
            crate::operator_requests::upstream_contribution::open::requested_check(
                orch,
                &db,
                &project_id,
                name,
                revision,
            )
            .await?;
        let check = serde_json::from_value::<CheckCommand>(serde_json::json!({
            "command": command,
        }))
        .map_err(|error| error.to_string())?;
        let extra = HashMap::new();
        let (policy, seal) = if let ConfigRevision::WorkspaceCommit { project_id, sha } = &governing
        {
            let context =
                crate::config::project_source_context::ProjectSourceContext::load_at_revision(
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
        |name| orch.fleet.executor_os_named(name),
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
        crate::operator_requests::upstream_contribution::open::contribution_input_hash(
            &commit,
            check_name,
            &check.command,
            &governing_revision,
        )
    } else {
        input_hash
    };
    let related = (plan.scope == CheckScope::Partial).then(|| RelatedSelection {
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
    })
}

#[cfg(test)]
pub(super) async fn base_relative_transport(
    jj_binary_path: &str,
    config_dir: &Path,
    project_repository: &Path,
    head: &str,
    target: &str,
    check_name: &str,
    baseline_store: Option<(Arc<LocalDb>, String)>,
) -> Result<Vec<(String, String)>, String> {
    let change = resolve_base_relative_change(
        jj_binary_path,
        config_dir,
        project_repository,
        head,
        target,
        target,
        check_name,
        baseline_store,
        crate::execution::lint_baseline::BaselineGoverning::InTree,
        false,
    )
    .await?;
    let check_name = check_name.to_string();
    tokio::task::spawn_blocking(move || base_relative_transport_for(&change, &check_name))
        .await
        .map_err(|error| format!("manual check transport task failed: {error}"))?
}

#[derive(Clone)]
pub(crate) struct BaseRelativeChange {
    pub(super) jj: JjEnv,
    pub(super) repository: PathBuf,
    pub(super) base: String,
    pub(super) head: String,
    pub(super) target: String,
    pub(super) changed: Vec<GraphFileChange>,
    pub(super) base_entries: Option<Vec<(String, Option<String>)>>,
    pub(super) base_findings: Option<crate::execution::lint_baseline::LintBaselines>,
}

impl std::fmt::Debug for BaseRelativeChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseRelativeChange")
            .field("repository", &self.repository)
            .field("base", &self.base)
            .field("head", &self.head)
            .field("target", &self.target)
            .field("changed", &self.changed.len())
            .finish_non_exhaustive()
    }
}

impl BaseRelativeChange {
    pub(super) fn basis(&self) -> ChangeBasis<'_> {
        ChangeBasis::Against {
            changed: &self.changed,
            base_entries: self.base_entries.as_deref(),
            base_findings: self.base_findings.as_ref(),
        }
    }
}

// WHY: Even commit-addressed jj reads can reconcile a split operation log unless pinned.
pub(crate) fn immutable_read_jj(
    jj: &JjEnv,
    repository: &Path,
    commits: &[&str],
) -> Result<JjEnv, String> {
    if !cairn_core_base::jj::is_jj_dir(repository) {
        return Ok(jj.clone());
    }
    jj.pin_immutable_read(repository, commits).map_err(|error| {
        format!(
            "the captured commits {} cannot be read without reconciling the store: {error}",
            commits.join(", ")
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_base_relative_change(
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

pub(super) fn base_relative_transport_for(
    change: &BaseRelativeChange,
    check_name: &str,
) -> Result<Vec<(String, String)>, String> {
    let BaseRelativeChange {
        jj,
        repository,
        base,
        head,
        changed,
        base_findings,
        ..
    } = change;
    let base_content = needs_executor_base_content(check_name)
        .then(|| executor_base_content_bundle(jj, repository, base, head, changed))
        .transpose()
        .map_err(|error| format!("executor protocol base content from {base}: {error}"))?;
    let mut env = check_transport_env(changed, base_content);
    env.extend(
        base_findings
            .as_ref()
            .map(crate::execution::lint_baseline::lint_baseline_env),
    );
    Ok(env)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn manual_check_batch_item(
    check_name: &str,
    input_hash: &str,
    check: &CheckCommand,
    placement: &crate::execution::check_placement::EffectiveCheckPlacement,
    resource_class: CheckResourceClass,
    memory_class: cairn_fleet::check_declaration::MemoryClass,
    timeout_ms: u64,
    infra_scopes: InfraScopes,
    transport_env: Vec<(String, String)>,
) -> PlannedCheckBatchItem {
    PlannedCheckBatchItem {
        explicit_executor_name: None,
        sealed_workspace_check: None,
        recording_plan: None,
        index: 0,
        name: check_name.to_string(),
        input_hash: input_hash.to_string(),
        resource_identity: CheckResourceIdentityInput::Configured {
            name: check_name.to_string(),
            check: check.clone(),
            memory_class,
        },
        command: String::new(),
        stream_id: String::new(),
        env: transport_env,
        verdict_environment_names: Vec::new(),
        timeout_ms,
        executor: placement.selector.clone(),
        verdict_platforms: placement.verdict_platforms.clone(),
        resource_class,
        infra_scopes,
        avoid_executor_ids: Vec::new(),
    }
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

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualConfiguredCheckResult {
    pub check_name: String,
    pub commit_sha: String,
    pub tree_hash: String,
    pub input_hash: String,
    pub environment_fingerprint: String,
    #[serde(skip)]
    pub observation_id: Option<String>,
    pub observation_ref: Option<String>,
    pub ran_at: Option<String>,
    pub reusable: bool,
    pub not_recorded: Option<String>,
    pub disposition: String,
    pub passed: bool,
    pub verified: bool,
    pub unverified_reason: Option<String>,
    pub tier: Option<String>,
    pub selection: Option<String>,
    pub exit_code: Option<i32>,
    pub no_verdict: Option<ManualCheckNoVerdict>,
    #[serde(skip)]
    pub(crate) left_running: Option<cairn_fleet::execution_lifetime::LeftRunningAttempt>,
    #[serde(skip)]
    pub(crate) consumer_guard: Option<Arc<crate::fleet::CheckConsumerGuard>>,
    #[serde(skip)]
    pub(crate) stop_ending: super::StopEnding,
    #[serde(skip)]
    pub(crate) cancelled: Option<cairn_fleet::execution_lifetime::CancelCause>,
    pub output_tail: String,
    pub executor: Option<CheckMachine>,
    pub verdict_platform: Option<String>,
    pub runtime: Option<String>,
    pub placement_note: Option<String>,
    pub placement_unmet: Option<String>,
    pub capture: Option<CheckCapture>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckMachine {
    pub name: String,
    pub os: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualCheckNoVerdict {
    pub kind: String,
    pub after_failures: Option<i64>,
    pub cause: String,
}

pub(crate) const NO_VERDICT_SUPPRESSED: &str = "suppressed";

pub(crate) const NO_VERDICT_LEFT_RUNNING: &str = "awaiting_adoption";

pub(super) fn manual_configured_check_result(
    check_name: &str,
    project_key: &str,
    commit_sha: String,
    tree_hash: String,
    input_hash: String,
    command: Option<&str>,
    outcome: CheckOutcome,
) -> ManualConfiguredCheckResult {
    use crate::execution::checks_status::{
        row_existence, verdict_evidence_with_expectation, LaneExistence, VerdictEvidence,
    };

    let no_verdict = manual_check_no_verdict(&outcome);
    let facts = outcome
        .parsed
        .as_ref()
        .map(ParsedCheckResult::verdict_facts);
    let existence = row_existence(
        outcome.passed,
        outcome.failure_kind.map(CheckFailureKind::as_str),
        outcome.suppressed_after,
        facts.as_ref(),
    );
    let evidence = verdict_evidence_with_expectation(
        outcome.passed,
        facts.as_ref(),
        command.map(crate::execution::check_parsers::is_test_runner_command),
    );
    let verified = matches!(evidence, VerdictEvidence::Verified)
        && matches!(existence, LaneExistence::Complete);
    let unverified_reason = (outcome.passed && !verified).then(|| match evidence {
        VerdictEvidence::Unverified(reason) => reason.to_string(),
        _ => existence.describe(),
    });
    let tier = outcome
        .parsed
        .as_ref()
        .and_then(ParsedCheckResult::fast_tier_label);
    let not_recorded = outcome.not_recorded.clone();
    let stop_ending = super::StopEnding::of(&outcome);
    let cancelled = outcome.cancelled.clone();
    let disposition = if outcome.cached { "cached" } else { "fresh" }.to_string();
    let (observation_id, observation_ref, ran_at, environment_fingerprint, reusable) =
        match outcome.recorded {
            Some(recorded) => (
                Some(recorded.id),
                Some(cairn_uri::build_project_check_observation_uri(
                    project_key,
                    recorded.number,
                )),
                crate::clock::stamp_millis(recorded.ran_at),
                recorded.environment_fingerprint,
                recorded.reusable,
            ),
            None => (None, None, None, String::new(), false),
        };
    ManualConfiguredCheckResult {
        check_name: check_name.to_string(),
        commit_sha,
        tree_hash,
        input_hash,
        environment_fingerprint,
        observation_id,
        observation_ref,
        ran_at,
        reusable,
        not_recorded,
        disposition,
        passed: outcome.passed,
        verified,
        unverified_reason,
        tier,
        selection: None,
        exit_code: outcome.exit_code,
        no_verdict,
        left_running: outcome.left_running,
        consumer_guard: outcome.consumer_guard,
        stop_ending,
        cancelled,
        output_tail: outcome.output_tail,
        executor: None,
        verdict_platform: None,
        runtime: None,
        placement_note: None,
        placement_unmet: None,
        capture: None,
    }
}

pub(super) fn manual_check_no_verdict(outcome: &CheckOutcome) -> Option<ManualCheckNoVerdict> {
    use crate::execution::checks_status::{row_existence, LaneExistence};
    if let Some(
        kind @ (CheckFailureKind::BaseCompileHeld | CheckFailureKind::UnknownExecutorName),
    ) = outcome.failure_kind
    {
        return Some(ManualCheckNoVerdict {
            kind: kind.as_str().into(),
            after_failures: None,
            cause: outcome.output_tail.clone(),
        });
    }
    if outcome.left_running.is_some() {
        return Some(ManualCheckNoVerdict {
            kind: NO_VERDICT_LEFT_RUNNING.to_string(),
            after_failures: None,
            cause: outcome.output_tail.clone(),
        });
    }
    if outcome.passed {
        return None;
    }
    let existence = row_existence(
        false,
        outcome.failure_kind.map(CheckFailureKind::as_str),
        outcome.suppressed_after,
        outcome
            .parsed
            .as_ref()
            .map(ParsedCheckResult::verdict_facts)
            .as_ref(),
    );
    let kind = match existence {
        LaneExistence::Complete => return None,
        LaneExistence::Breaker { .. } => NO_VERDICT_SUPPRESSED.to_string(),
        LaneExistence::Died { kind } => match CheckFailureKind::from_stored(&kind) {
            Some(CheckFailureKind::NotPlaceable) => kind,
            Some(failure) if failure.is_infrastructure() => "infrastructure".to_string(),
            _ => kind,
        },
        other => other.label().to_string(),
    };
    Some(ManualCheckNoVerdict {
        kind,
        after_failures: outcome.suppressed_after,
        cause: outcome.output_tail.clone(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManualCheckProgressUpdate {
    pub state: String,
    pub diagnostic: String,
    pub executor: Option<String>,
    pub since_unix_ms: Option<u64>,
    pub request_id: Option<String>,
    pub held_by: Option<String>,
}

pub(crate) type ManualCheckProgress = Arc<dyn Fn(ManualCheckProgressUpdate) + Send + Sync>;

pub(super) fn manual_progress_update(
    checks: &[CheckStatusEntry],
    phase: CheckPhaseStatus,
    request_id: Option<String>,
) -> ManualCheckProgressUpdate {
    let state = match phase.phase.as_deref() {
        Some("queued") => "parked".to_string(),
        Some("provisioning") => "queued".to_string(),
        Some("running") => "running".to_string(),
        _ => checks
            .first()
            .map_or_else(|| "running".to_string(), |check| check.state.clone()),
    };
    let diagnostic = phase.diagnostic.unwrap_or_else(|| match state.as_str() {
        "parked" => "parked waiting for check capacity".to_string(),
        state => format!("{state} configured check"),
    });
    ManualCheckProgressUpdate {
        state,
        diagnostic,
        executor: phase.executor,
        since_unix_ms: phase.since_unix_ms,
        request_id,
        held_by: phase.held_by,
    }
}

pub(crate) struct ManualCheckRequest<'a> {
    pub check_name: &'a str,
    pub revision: ManualCheckRevision,
    pub placement: Option<crate::execution::check_placement::CheckPlacementOverride>,
    pub retry: bool,
    pub selection: RequestedSelection,
    pub check_request: Option<ManualCheckRequestRow<'a>>,
    pub seat: ManualSeat<'a>,
}

pub(crate) enum ManualSeat<'a> {
    Chosen(cairn_fleet::seat::CheckSeat),
    Requested(&'a super::requests::seat::SeatJudge),
}

impl ManualSeat<'_> {
    pub(super) async fn resolve(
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
pub(crate) struct ManualCheckRequestRow<'a> {
    pub id: &'a str,
    pub number: u64,
}

pub(super) async fn record_request_resolution(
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
        .then(|| super::planning::effective_verdict_environment_hash(&contract.plan, &[]));
    let open_only = if seat.is_some() {
        format!(" AND state IN {OPEN_STATES}")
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
                    normalize(conn, &handle_id).await?;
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
                      WHERE project_id=?1 AND id=?2 AND state NOT IN {OPEN_STATES}"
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

pub(crate) async fn recorded_request_capture(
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

pub(crate) async fn run_manual_configured_check_with_progress(
    orch: &Orchestrator,
    job_id: &str,
    request: ManualCheckRequest<'_>,
    progress: ManualCheckProgress,
) -> Result<ManualConfiguredCheckResult, ManualCheckError> {
    off_frame(|| drive_manual_configured_check(orch, job_id, request, progress)).await
}

async fn drive_manual_configured_check(
    orch: &Orchestrator,
    job_id: &str,
    request: ManualCheckRequest<'_>,
    progress: ManualCheckProgress,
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
    let (seat, judged_seat) = seat.resolve(orch, &contract.context.commit_sha).await;
    let check_request = check_request.map(|request| request.id);
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &contract.context.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = contract.context.job_id.clone();
    let request_pin_refusal = request_pin_refusal(orch, placement.as_ref(), &contract);
    if let Some(handle) = check_request {
        off_frame(|| record_request_resolution(&db, handle, &contract, judged_seat.as_ref()))
            .await?;
        if let Some(refusal) = request_pin_refusal {
            return Ok(request_pin_refused_result(check_name, *contract, refusal));
        }
        let unknown_pin = super::planning::unknown_executor_name_warning(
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
    off_frame(|| {
        execute_check_contract(
            orch,
            db,
            *contract,
            CheckRunProducer {
                identity: CheckProducer {
                    consumer: CheckConsumer::Requested,
                    consumer_ref: check_request.unwrap_or(&job_id).to_string(),
                    request_id: check_request.map(str::to_string),
                },
                adopt: None,
                tool_use_id: match check_request {
                    Some(handle) => format!("manual-check:{job_id}:handle={handle}:{check_name}"),
                    None => format!("manual-check:{job_id}:{check_name}"),
                },
                node_kind: "manual-check".to_string(),
                owner_job_id: Some(job_id),
                seat,
            },
            retry,
            progress,
        )
    })
    .await
    .map_err(Into::into)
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

#[derive(Clone, Debug)]
pub(crate) struct AdoptedAttempt {
    pub(crate) request_id: String,
    pub(crate) attempt_id: String,
    pub(crate) executor_id: String,
    pub(crate) item_index: usize,
    pub(crate) item_count: usize,
}

pub(crate) async fn execute_adopted_check_item(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
    item_index: usize,
) -> Result<ManualConfiguredCheckResult, String> {
    let value = claim.recording_plans.get(item_index).ok_or_else(|| {
        format!(
            "request {} has no recording contract for item {item_index}",
            claim.request_id
        )
    })?;
    let recording: CheckAdoptionRecordingPlan =
        serde_json::from_value(value.clone()).map_err(|error| {
            format!(
                "request {} item {item_index} has an unreadable recording contract: {error}",
                claim.request_id
            )
        })?;
    if claim.check_names.get(item_index) != Some(&recording.plan.name)
        || claim.input_hashes.get(item_index) != Some(&recording.input_hash)
        || claim.commit_sha != recording.evaluated_commit
    {
        return Err(format!(
            "request {} item {item_index} recording contract disagrees with its granted suite, input hash, or commit",
            claim.request_id
        ));
    }
    let project_key = db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (claim.project_id.clone(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the adoption project no longer exists")?;
    recording
        .governing_revision
        .validate_for_project(&claim.project_id)?;
    if let Some(name) = recording
        .plan
        .name
        .strip_prefix(cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX)
    {
        crate::operator_requests::upstream_contribution::open::requested_check(
            orch,
            &db,
            &claim.project_id,
            name,
            Some(&recording.governing_revision),
        )
        .await?;
    } else if matches!(
        recording.governing_revision,
        ConfigRevision::WorkspaceCommit { .. }
    ) {
        let repository = db
            .query_opt_text(
                "SELECT repo_path FROM projects WHERE id=?1",
                (claim.project_id.clone(),),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or("the adoption project has no repository")?;
        load_checks_contract_at_revision(
            &db,
            &orch.config_dir,
            &claim.project_id,
            Path::new(&repository),
            &recording.evaluated_commit,
            &recording.governing_revision,
        )
        .await
        .map_err(|error| error.manual_diagnostic(&recording.evaluated_commit))?;
    }
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
        &recording.evaluated_commit,
        recording.governing_revision.clone(),
        &recording.tree_hash,
        &recording.input_hash,
    );
    let keyed = vec![(recording.plan.clone(), recording.input_hash.clone())];
    let identity = (claim.request_id.clone(), claim.attempt_id.clone());
    let executor = claim.executor_id.clone();
    let item_count = claim.check_names.len();
    let result_shape = recording.result_shape;
    if matches!(result_shape, CheckAdoptionResultShape::Single) && item_count != 1 {
        return Err("a single-command adoption contract names multiple batch items".into());
    }
    orch.fleet.defer_result_ack(&identity.0).retain();
    let executed = orch.fleet.bind_adopted(identity.clone(), &executor).await;
    let current = cairn_core_base::storage::check_lane_adoptions::lookup(
        &orch.db.local,
        &identity.0,
        &identity.1,
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or("the adopted physical grant no longer has a durable claim")?;
    if matches!(current.state.as_str(), "lost" | "cancelled")
        || orch.fleet.check_claim(&identity).is_none()
    {
        return Err(current.evidence.unwrap_or_else(|| {
            "the fleet settled or released the adopted physical grant before recording".into()
        }));
    }
    let submitted_identity = identity.clone();
    let outcomes = run_planned_checks_with_board(
        db.clone(),
        &claim.project_id,
        CheckRunCommit {
            evaluated: &recording.evaluated_commit,
            governing_revision: &recording.governing_revision,
        },
        &recording.tree_hash,
        &recording.job_id,
        &keyed,
        &[coordinate],
        &[InfraScopes::head_only(
            &recording.job_id,
            &recording.evaluated_commit,
        )],
        &recording.tool_use_id,
        &recording.producer,
        CheckExecMode::Shared,
        Some(orch),
        None,
        &recording.effective_env,
        true,
        move |_, _, _| {
            let identity = submitted_identity.clone();
            let outcome = executed.outcome.clone();
            let account = executed.account.clone();
            async move {
                let mut result = match result_shape {
                    CheckAdoptionResultShape::Batch => {
                        split_write_check_batch_outcome(outcome, &account, item_count)
                            .0
                            .remove(item_index)
                    }
                    CheckAdoptionResultShape::Single => {
                        check_result_from_cell_outcome(outcome, &account, None)
                    }
                };
                if let Ok(result) = &mut result {
                    result.publication =
                        Some(crate::fleet::PublicationCoordination::for_request(identity));
                }
                result
            }
        },
        |_| {},
    )
    .await;
    let outcome = outcomes
        .into_iter()
        .next()
        .ok_or("the adopted item produced no outcome")?;
    if outcome.failure_kind == Some(CheckFailureKind::BaseCompileHeld) {
        orch.fleet
            .withdraw_check_consumer(
                &identity,
                &recording.plan.name,
                recording.producer.consumer.as_str(),
                &recording.producer.consumer_ref,
                &outcome.output_tail,
            )
            .await?;
    } else if outcome.left_running.is_none() {
        let observation = outcome.recorded.as_ref().ok_or_else(|| {
            outcome
                .not_recorded
                .clone()
                .unwrap_or_else(|| "the adopted item produced no durable observation".into())
        })?;
        orch.fleet
            .record_check_claim_observation(&identity, &recording.plan.name, &observation.id)
            .await?;
    }
    if let Some(lost) = cairn_core_base::storage::check_lane_adoptions::lookup(
        &orch.db.local,
        &identity.0,
        &identity.1,
    )
    .await
    .map_err(|error| error.to_string())?
    .filter(|claim| claim.state == "lost")
    {
        return Err(lost
            .evidence
            .unwrap_or_else(|| "the adopted grant was settled lost while recording".into()));
    }
    Ok(manual_configured_check_result(
        &recording.plan.name,
        &project_key,
        recording.evaluated_commit,
        recording.tree_hash,
        recording.input_hash,
        Some(&recording.plan.command),
        outcome,
    ))
}

pub(crate) fn recordable_without_adopter(
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
) -> bool {
    claim.recording_plans.len() == claim.check_names.len()
        && !claim.recording_plans.iter().any(serde_json::Value::is_null)
        && !claim
            .evidence
            .as_deref()
            .is_some_and(|evidence| evidence.starts_with("not adoptable:"))
}

pub(crate) async fn record_unowned_adoption(
    orch: &Orchestrator,
    claim: cairn_core_base::storage::check_lane_adoptions::Claim,
) {
    let identity = (claim.request_id.clone(), claim.attempt_id.clone());
    let db = match super::requests::request_db(orch, &claim.project_id).await {
        Ok(db) => db,
        Err(error) => {
            super::planning::lose_check_claim(
                orch,
                &identity,
                &format!(
                    "no live consumer remained, and its project store is unavailable: {error}"
                ),
            )
            .await;
            return;
        }
    };
    for index in 0..claim.check_names.len() {
        if let Err(error) = execute_adopted_check_item(orch, db.clone(), &claim, index).await {
            log::warn!(
                "retained result of request {} with no live consumer was not recorded: {error}",
                claim.request_id
            );
            super::planning::lose_check_claim(
                orch,
                &identity,
                &format!(
                    "no live consumer remained, and its result could not be recorded: {error}"
                ),
            )
            .await;
            return;
        }
    }
}

pub(crate) struct CheckRunProducer {
    pub(crate) identity: CheckProducer,
    pub(crate) adopt: Option<AdoptedAttempt>,
    pub(crate) tool_use_id: String,
    pub(crate) node_kind: String,
    pub(crate) owner_job_id: Option<String>,
    pub(crate) seat: cairn_fleet::seat::CheckSeat,
}

#[derive(Clone)]
pub(super) struct ContractSubmission {
    producer: CheckProducer,
    project_id: String,
    repository: String,
    store_dir: PathBuf,
    sealed_commit: String,
    requesting_job_id: String,
    owner_job_id: Option<String>,
    node_kind: String,
    priority: CellPriority,
    pub(super) item: PlannedCheckBatchItem,
    seat: cairn_fleet::seat::CheckSeat,
    project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
}

impl ContractSubmission {
    pub(super) fn request(
        self,
        command: String,
        stream_id: String,
        status_board: Option<CheckStatusBoard>,
    ) -> PlannedCheckBatchRequest {
        let mut batch = PlannedCheckRequest {
            producer: self.producer,
            project_id: self.project_id.clone(),
            repository: self.repository,
            store_dir: self.store_dir,
            sealed_commit: self.sealed_commit,
            requesting_job_id: self.requesting_job_id,
            owner: cairn_common::executor_protocol::CellOwnerRef {
                project_id: self.project_id,
                project_key: None,
                issue_number: None,
                job_id: self.owner_job_id,
                execution_seq: None,
                node_kind: Some(self.node_kind),
            },
            priority: self.priority,
            env: Vec::new(),
            item: PlannedCheckBatchItem {
                command,
                stream_id,
                ..self.item
            },
            run_context: None,
            status_board,
            on_complete: None,
            seat: self.seat,
            publication: None,
        }
        .into_batch(MutationPolicy::PureVerdict);
        batch.project_caches = self.project_caches;
        batch
    }
}

pub(super) async fn contract_submission(
    orch: &Orchestrator,
    contract: &CheckContractSnapshot,
    producer: &CheckRunProducer,
) -> Result<ContractSubmission, String> {
    let check_name = contract.plan.name.as_str();
    let transport_env = {
        let change = contract.change.clone();
        let name = check_name.to_string();
        tokio::task::spawn_blocking(move || base_relative_transport_for(&change, &name))
            .await
            .map_err(|error| format!("manual check transport task failed: {error}"))
            .and_then(|transport| transport)
    }
    .map_err(|error| {
        format!(
            "Manual-check planning infrastructure failure: could not compute the base-relative \
             inputs {check_name} runs against: {error}"
        )
    })?;
    let priority = if producer.seat.merge_queue_cell().is_some() {
        CellPriority::WriteCheck
    } else {
        CellPriority::ReviewCheck
    };
    let context = &contract.context;
    let explicit_executor_name = if producer.identity.consumer == CheckConsumer::Requested
        && producer.seat.merge_queue_cell().is_none()
    {
        contract
            .placement
            .explicit_executor_name()
            .map(str::to_string)
    } else {
        None
    };
    let infra_scopes = plan_infra_scopes(
        Some(orch),
        InfraScopeInputs {
            project_id: &context.project_id,
            workspace_policy: contract.workspace_policy.as_ref(),
            job_id: &context.job_id,
            commit_sha: &context.commit_sha,
            repository: &contract.repository_path,
            mutation_policy: MutationPolicy::PureVerdict,
            work_class: crate::execution::wire::batch_placement_work_class(
                priority,
                &producer.seat,
            ),
        },
        &[CheckPlacementQuestion {
            explicit_executor_name: explicit_executor_name.clone(),
            selector: contract.placement.selector.clone(),
            verdict_platforms: contract.placement.verdict_platforms.clone(),
            cross_verdict_targets: if producer.identity.consumer == CheckConsumer::MainCadence {
                Vec::new()
            } else {
                crate::execution::wire::declared_cross_verdict_targets(&contract.configured_check)
            },
            compiles_rust: CheckPlacementQuestion::command_compiles_rust(&contract.plan.command),
        }],
    )
    .await;
    let mut item = manual_check_batch_item(
        check_name,
        &context.input_hash,
        &contract.configured_check,
        &contract.placement,
        contract.plan.resource_class,
        contract.plan.memory_class,
        contract.timeout_ms,
        infra_scopes[0].clone(),
        transport_env,
    );
    item.explicit_executor_name = explicit_executor_name;
    item.sealed_workspace_check = contract.sealed_workspace_check.clone();
    if contract.project_caches.is_some()
        && crate::execution::impact_slice::runner_globs(&item).is_some()
    {
        return Err("project caches cannot be projected into a heterogeneous runner check".into());
    }
    Ok(ContractSubmission {
        producer: producer.identity.clone(),
        project_id: context.project_id.clone(),
        repository: contract.repository_path.clone(),
        store_dir: cairn_core_base::jj::project_store_dir(
            &orch.config_dir,
            Path::new(&contract.repository_path),
        ),
        sealed_commit: context.commit_sha.clone(),
        requesting_job_id: context.job_id.clone(),
        owner_job_id: producer.owner_job_id.clone(),
        node_kind: producer.node_kind.clone(),
        priority,
        item,
        seat: producer.seat.clone(),
        project_caches: contract.project_caches.clone(),
    })
}

pub(super) async fn contract_verdict_wire(
    orch: &Orchestrator,
    contract: &CheckContractSnapshot,
    producer: &CheckRunProducer,
) -> Result<crate::execution::wire::CheckBatchWire, String> {
    let request = contract_submission(orch, contract, producer)
        .await?
        .request(
            contract.plan.command.clone(),
            format!("{}:readiness", contract.plan.name),
            None,
        );
    super::planning::planned_batch_wire(
        &request,
        format!("readiness:{}", uuid::Uuid::new_v4()),
        "readiness".into(),
    )
    .map_err(|refusal| refusal.to_string())
}

pub(crate) async fn execute_check_contract(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    contract: CheckContractSnapshot,
    producer: CheckRunProducer,
    retry: bool,
    progress: ManualCheckProgress,
) -> Result<ManualConfiguredCheckResult, String> {
    if let Some(adopt) = &producer.adopt {
        let claim = orch
            .fleet
            .check_claim(&(adopt.request_id.clone(), adopt.attempt_id.clone()))
            .ok_or("the adopted physical grant has no open durable claim")?;
        if claim.executor_id != adopt.executor_id
            || claim.check_names.len() != adopt.item_count
            || claim.check_names.get(adopt.item_index) != Some(&contract.plan.name)
            || claim.input_hashes.get(adopt.item_index) != Some(&contract.context.input_hash)
        {
            return Err(
                "the rebuilt check contract does not match its adopted physical item".into(),
            );
        }
        let mut result = execute_adopted_check_item(orch, db, &claim, adopt.item_index).await?;
        result.selection = contract.related.as_ref().map(|related| related.label(None));
        result.capture = contract
            .capture
            .filter(|capture| capture.head_after == result.commit_sha);
        return Ok(result);
    }
    let mut submission = contract_submission(orch, &contract, &producer).await?;
    let check_name = contract.plan.name.clone();
    let check_name = check_name.as_str();
    let capture = contract.capture;
    let related = contract.related;
    let placement = contract.placement;
    let context = contract.context;
    let mut plan = contract.plan;
    if let Some(warning) =
        super::planning::unknown_executor_name_warning(&orch.fleet, placement.selector.as_ref())
    {
        plan.reuse_refusal = Some(warning);
    }
    let keyed = vec![(plan.clone(), context.input_hash.clone())];
    let sealed_coordinates = vec![contract.sealed_coordinate];
    let progress_notify = progress.clone();
    let request_cell: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    let noted_request = request_cell.clone();
    let mut status_board = CheckStatusBoard::new(
        &keyed,
        Arc::new(move |checks, phase| {
            let request_id = noted_request.lock().unwrap().clone();
            progress_notify(manual_progress_update(&checks, phase, request_id))
        }),
    );
    status_board.request = request_cell;
    let CheckRunProducer {
        identity: producer_identity,
        tool_use_id,
        ..
    } = producer;
    let project_id = context.project_id.clone();
    let job_id = context.job_id.clone();
    let commit_sha = context.commit_sha.clone();
    let snapshot_command = plan.command.clone();
    submission.item.recording_plan = Some(CheckAdoptionRecordingPlan::new(
        &plan,
        &sealed_coordinates[0],
        &job_id,
        &tool_use_id,
        &submission.item.env,
        &producer_identity,
    ));
    let infra_scopes = vec![submission.item.infra_scopes.clone()];
    let submission_orch = orch.clone();
    let submission_tool = tool_use_id.clone();
    let attempts = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let submitted_attempts = attempts.clone();
    let outcomes = run_planned_checks_with_board(
        db.clone(),
        &project_id,
        CheckRunCommit {
            evaluated: &commit_sha,
            governing_revision: &contract.governing_revision,
        },
        &context.tree_hash,
        &job_id,
        &keyed,
        &sealed_coordinates,
        &infra_scopes,
        &tool_use_id,
        &producer_identity,
        CheckExecMode::Shared,
        Some(orch),
        Some(status_board.clone()),
        &[],
        retry,
        move |_index, command, stream_id| {
            let orch = submission_orch.clone();
            let submission = submission.clone();
            let tool_use_id = submission_tool.clone();
            let snapshot_command = snapshot_command.clone();
            let status_board = status_board.clone();
            let attempts = submitted_attempts.clone();
            async move {
                require_snapshot_command(&snapshot_command, &command)?;
                let mut batch_outcome = super::planning::submit_admitted_check_batch(
                    &orch,
                    submission.request(command, stream_id, Some(status_board)),
                )
                .await?;
                if let Some(request) = &batch_outcome.request {
                    attempts
                        .lock()
                        .unwrap()
                        .push((request.request_id.clone(), request.attempt_id.clone()));
                }
                batch_outcome.results.remove(&0).ok_or_else(|| {
                    CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Result,
                        format!("missing manual batch outcome for {tool_use_id}"),
                    )
                })?
            }
        },
        move |_| {},
    )
    .await;
    let outcome = outcomes.into_iter().next().ok_or_else(|| {
        format!("Cairn lost the result of {check_name}. Run the same command again.")
    })?;
    let attempts = attempts.lock().unwrap().clone();
    for identity in attempts {
        if let Some(claim) = orch.fleet.check_claim(&identity) {
            if let Some(recorded) = &outcome.recorded {
                orch.fleet
                    .record_check_claim_observation(&identity, check_name, &recorded.id)
                    .await?;
            } else if outcome.left_running.is_none()
                && orch.fleet.adoption_owner(&identity).is_some()
            {
                let evidence = outcome
                    .not_recorded
                    .as_deref()
                    .unwrap_or("the check recorder returned no durable observation");
                cairn_core_base::storage::check_lane_adoptions::transition(
                    &orch.db.local,
                    &identity.0,
                    &identity.1,
                    "lost",
                    Some(evidence),
                    None,
                    None,
                )
                .await
                .map_err(|error| format!("could not record lost check claim: {error}"))?;
                orch.fleet
                    .cancel_adopted(&identity.0, &identity.1, &claim.executor_id);
            }
        }
    }
    let selection = related
        .as_ref()
        .map(|related| related.label(outcome.parsed.as_ref()));
    let mut result = manual_configured_check_result(
        check_name,
        &context.project_key,
        commit_sha,
        context.tree_hash,
        context.input_hash,
        Some(plan.command.as_str()),
        outcome,
    );
    result.selection = selection;
    let machine = result.observation_id.as_deref().and_then(|id| {
        crate::execution::cache::get_check_observation_machine(db.clone(), &project_id, id)
            .ok()
            .flatten()
    });
    let instruments = keyed[0]
        .0
        .verdict_runtime
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    enrich_manual_check_result(orch, &mut result, machine, &placement, &instruments);
    result.capture = capture;
    Ok(result)
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ManualCheckRecoveryContext {
    #[serde(default)]
    pub(super) governing_revision: Option<ConfigRevision>,
    pub(super) project_key: String,
    #[serde(default)]
    pub(super) command: Option<String>,
    pub(super) placement: crate::execution::check_placement::EffectiveCheckPlacement,
    #[serde(default)]
    pub(super) capture: Option<CheckCapture>,
    #[serde(default)]
    pub(super) related: Option<RelatedSelection>,
    pub(super) runtime_instruments: Vec<String>,
}

pub(super) fn enrich_manual_check_result(
    orch: &Orchestrator,
    result: &mut ManualConfiguredCheckResult,
    machine: Option<crate::execution::cache::ObservationMachine>,
    placement: &crate::execution::check_placement::EffectiveCheckPlacement,
    instruments: &[String],
) {
    if let Some(machine) = machine {
        result.executor = machine.executor_id.map(|id| CheckMachine {
            name: orch.fleet.executor_name_for_text(&id),
            os: machine
                .verdict_platform
                .clone()
                .unwrap_or_else(|| "unknown".into()),
        });
        result.verdict_platform = machine.verdict_platform;
        let runtime = cairn_checkenv::runtime_versions(
            instruments.iter().map(String::as_str),
            machine.toolchain_fingerprint.as_deref(),
        );
        result.runtime = (!runtime.is_empty())
            .then(|| crate::execution::check_identity::runtime_label(&runtime));
    }
    if !result
        .no_verdict
        .as_ref()
        .is_some_and(|no_verdict| no_verdict.kind == CheckFailureKind::UnknownExecutorName.as_str())
    {
        result.placement_unmet = unmet_placement(
            placement,
            result.executor.as_ref(),
            result.verdict_platform.as_deref(),
        );
    }
    if result.placement_unmet.is_some() {
        result.disposition = "unmet".into();
    }
    result.placement_note = placement.note.clone();
}

pub(crate) async fn recover_manual_check_result(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    project_id: &str,
    handle: &str,
) -> Result<ManualConfiguredCheckResult, String> {
    let project = project_id.to_string();
    let handle = handle.to_string();
    let (mut result, machine, context) = db.read(move |conn| Box::pin(async move {
        let mut rows = conn.query(
            format!("SELECT h.commit_sha,h.tree_hash,h.input_hash,h.disposition,{},
                    o.id,o.number,o.check_name,o.environment_fingerprint,o.reusable,o.ran_at,
                    o.exit_code,o.verdict,o.failure_kind,o.verdict_result_json,o.output_tail,o.duration_ms,
                    o.executor_id,o.verdict_platform,o.toolchain_fingerprint
               FROM check_requests h
               JOIN check_result_observations o ON o.project_id=h.project_id
                AND o.check_name=h.suite AND o.input_hash=h.input_hash
                AND o.id=COALESCE(h.observation_id, (
                    SELECT p.id FROM check_result_observations p
                     WHERE p.project_id=h.project_id AND p.publication_id=h.publication_id
                       AND p.publication_id IS NOT NULL
                ))
              WHERE h.project_id=?1 AND h.id=?2", context_base("h")),
            cairn_db::turso::params![project, handle],
        ).await?;
        let row = rows.next().await?.ok_or_else(|| cairn_core_base::storage::DbError::internal(
            "manual check request has no attached recorded observation",
        ))?;
        let context: ManualCheckRecoveryContext = serde_json::from_str(&row.text(4)?)
            .map_err(|error| cairn_core_base::storage::DbError::internal(format!("invalid manual check recovery context: {error}")))?;
        let parsed = row.opt_text(14)?.map(|json| serde_json::from_str::<ParsedCheckResult>(&json))
            .transpose().map_err(|error| cairn_core_base::storage::DbError::internal(format!("invalid recorded check result: {error}")))?;
        let executor_id = row.opt_text(17)?;
        let environment_fingerprint = row.text(8)?;
        let not_recorded = executor_id.as_deref()
            .is_some_and(|id| id != crate::fleet::COLOCATED_EXECUTOR_ID)
            .then_some(environment_fingerprint.is_empty())
            .filter(|empty| *empty)
            .map(|_| "the selected legacy executor did not report a complete verdict environment identity".to_string());
        let check_name = row.text(7)?;
        let selection = context
            .related
            .as_ref()
            .map(|related| related.label(parsed.as_ref()));
        let outcome = CheckOutcome {
            left_running: None,
            consumer_guard: None,
            cancelled: None,
            name: check_name.clone(),
            passed: row.i64(11)? == 0 && row.opt_text(13)?.is_none(),
            exit_code: Some(row.i64(11)? as i32),
            failure_kind: row.opt_text(13)?.as_deref().and_then(CheckFailureKind::from_stored),
            parsed,
            output_tail: row.text(15)?,
            cached: row.text(3)? == "cached",
            duration_ms: row.i64(16)?,
            suppressed_after: None,
            recorded: Some(cairn_domain::RecordedCheckObservation {
                id: row.text(5)?, number: u64::try_from(row.i64(6)?).unwrap_or_default(),
                ran_at: row.i64(10)?, environment_fingerprint,
                executor_id: executor_id.clone(), reusable: row.i64(9)? != 0,
            }),
            not_recorded,
        };
        let mut result = manual_configured_check_result(
            &check_name, &context.project_key, row.text(0)?, row.text(1)?, row.text(2)?,
            context.command.as_deref(), outcome,
        );
        result.selection = selection;
        let machine = crate::execution::cache::ObservationMachine {
            executor_id, verdict_platform: row.opt_text(18)?, toolchain_fingerprint: row.opt_text(19)?,
        };
        Ok((result, machine, context))
    })).await.map_err(|error| format!("could not recover recorded manual check: {error}"))?;
    enrich_manual_check_result(
        orch,
        &mut result,
        Some(machine),
        &context.placement,
        &context.runtime_instruments,
    );
    result.capture = context.capture;
    Ok(result)
}

#[cfg(test)]
impl CheckContractSnapshot {
    pub(crate) fn for_cadence_test(orch: &Orchestrator, platform: &str) -> Self {
        Self::for_cadence_test_with_pin(orch, platform, None)
    }

    pub(crate) fn for_cadence_test_with_pin(
        orch: &Orchestrator,
        platform: &str,
        pin: Option<&str>,
    ) -> Self {
        let configured_check: CheckCommand =
            serde_yaml::from_str("command: echo checked\n").unwrap();
        let placement = crate::execution::check_placement::EffectiveCheckPlacement {
            selector: Some(cairn_common::executor_protocol::ExecutorSelector {
                name: pin.map(str::to_string),
                os: Some(platform.into()),
                ..Default::default()
            }),
            verdict_platforms: vec![platform.into()],
            executor_name: pin.map(str::to_string),
            explicit_name_override: false,
            note: None,
        };
        Self {
            context: ManualCheckCacheContext {
                project_id: "p".into(),
                project_key: "cairn".into(),
                job_id: "main:p".into(),
                commit_sha: "tip".into(),
                tree_hash: "tree".into(),
                input_hash: "inputs".into(),
                cacheable: true,
                entry: None,
            },
            sealed_coordinate: crate::execution::cache::SealedCheckCoordinate::new(
                "tip",
                ConfigRevision::InTreeCommit("tip".into()),
                "tree",
                "inputs",
            ),
            repository_path: orch.config_dir.to_string_lossy().into_owned(),
            change: BaseRelativeChange {
                jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
                repository: orch.config_dir.clone(),
                base: "tip".into(),
                head: "tip".into(),
                target: "main".into(),
                changed: vec![],
                base_entries: None,
                base_findings: None,
            },
            governing_revision: ConfigRevision::InTreeCommit("tip".into()),
            workspace_policy: None,
            sealed_workspace_check: None,
            configured_check,
            placement,
            plan: CheckPlan {
                workspace_inputs_reusable: true,
                name: "rust-tests".into(),
                applies: true,
                command: "echo checked".into(),
                scope: CheckScope::Full,
                resource_class: crate::config::project_settings::CheckResourceClass::Shared,
                verdict_environment_names: vec![],
                verdict_platforms: vec![platform.into()],
                reuse_refusal: None,
                verdict_runtime: vec![],
                verdict_executor_ids: None,
                config_error: None,
                memory_class: Default::default(),
                fixes: false,
            },
            related: None,
            timeout_ms: 1000,
            capture: None,
            project_caches: None,
        }
    }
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

    #[test]
    fn manual_recovery_context_preserves_workspace_revision_and_legacy_unknown() {
        let revision = ConfigRevision::WorkspaceCommit {
            project_id: "project".into(),
            sha: "sealed-store-sha".into(),
        };
        let context = ManualCheckRecoveryContext {
            governing_revision: Some(revision.clone()),
            project_key: "project".into(),
            command: Some("echo checked".into()),
            placement: crate::execution::check_placement::EffectiveCheckPlacement {
                selector: None,
                verdict_platforms: vec![],
                executor_name: None,
                explicit_name_override: false,
                note: None,
            },
            capture: None,
            related: None,
            runtime_instruments: vec![],
        };
        let mut stored = serde_json::to_value(&context).unwrap();
        let restored: ManualCheckRecoveryContext = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(restored.governing_revision, Some(revision));
        stored.as_object_mut().unwrap().remove("governing_revision");
        let legacy: ManualCheckRecoveryContext = serde_json::from_value(stored).unwrap();
        assert_eq!(legacy.governing_revision, None);
    }
}
