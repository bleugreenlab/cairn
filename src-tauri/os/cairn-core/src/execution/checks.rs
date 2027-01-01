#[doc(hidden)]
pub mod batch_context;
#[doc(hidden)]
pub mod branch_advance;
pub mod handoff;
#[doc(hidden)]
pub mod manual;
#[doc(hidden)]
pub mod render;
pub mod requests;
#[doc(hidden)]
pub mod write_wave;

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_checks::board::CheckStatusBoard;
use cairn_checks::check_identity::transport_for_check;
use cairn_checks::failure::{CheckExecutionFailure, CheckFailureKind, SubstrateFailureShape};
use cairn_checks::outcome::CheckOutcome;
use cairn_checks::run::batch::{
    CheckAdoptionRecordingPlan, CheckConsumer, CheckExecMode, CheckGroupResults, CheckProducer,
    PlannedCheckBatchItem, PlannedCheckRequest,
};
use cairn_checks::run::content::immutable_read_jj;
use cairn_checks::run::runner::CheckRunCommit;
use cairn_checks::selection::{resolve_check_timeout_ms, DEFAULT_REVIEW_CHECK_TIMEOUT_MS};

pub use branch_advance::{cancel_stale_review_on_branch_advance, BranchAdvance};
pub(crate) use branch_advance::{
    cancel_stale_review_on_branch_advance_except, jobs_sharing_branch,
    submit_turn_end_check_with_compile_gate,
};
pub use manual::manual_check_cache_context;
#[cfg(test)]
use manual::run_manual_configured_check_with_progress;
pub(crate) use manual::{
    attach_integration_cache_capture, classify_manual_check_revision,
    resolve_check_contract_at_revision, CheckRunTarget, ManualCheckError, ManualCheckRequest,
    ManualCheckRequestRow, ManualCheckRevision, ManualSeat,
};
use render::{live_node_base, write_check_attributions};
pub use write_wave::{run_write_checks_after_seal, WriteCheckTarget};
#[cfg(test)]
use write_wave::{run_write_checks_after_seal_inner, WriteChecksInFlightGuard};

use crate::config::project_source::{resolve, ProjectConfigSource, Revision};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::types::CheckStatusPayload;
use crate::runs::branch::{CapturedRevision, TypedRevision};
use cairn_checks::board::{wave_status_notify, WaveProgress};
use cairn_checks::cache::{get_check_result, CheckReuseScope, InfraScopes};
use cairn_checks::check_identity::{is_base_relative, needs_executor_base_content};
use cairn_checks::check_parsers::ParsedCheckResult;
use cairn_checks::check_placement::unknown_executor_name_warning;
use cairn_checks::contract::{
    workspace_check_config, CheckCapture, CommitChecksContract, CommitChecksContractError,
};
use cairn_checks::failure::CheckExecResult;
use cairn_checks::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use cairn_checks::render::{format_check_summary, run_evidence, unix_time_ms_for_checks};
use cairn_checks::run::batch::PlannedCheckBatchOutcome;
use cairn_checks::run::content::executor_base_content_entries;
use cairn_checks::run::execute::{
    execute_prepared_check_contract, CheckRunProducer, ContractRunError, UNCACHED_RETRY_PREFIX,
};
use cairn_checks::run::lane_claims::{ClaimedElsewhere, WaveClaims};
use cairn_checks::run::observation::needs_execution;
use cairn_checks::run::placement::head_infra_scopes;
use cairn_checks::run::refs::resolve_check_repository;
use cairn_checks::run::result::{
    manual_configured_check_result, ManualCheckProgress, ManualCheckProgressUpdate,
    ManualCheckRecoveryContext, ManualConfiguredCheckResult,
};
use cairn_checks::run::runner::{
    run_planned_checks_with_board, sealed_coordinates, slot_check_env,
};
use cairn_checks::run::snapshot::{
    BaseRelativeChange, CheckContractSnapshot, ManualCheckCacheContext, RelatedSelection,
};
use cairn_checks::run::submit::submit_admitted_check_batch;
use cairn_checks::run::wire::CheckResourceIdentityInput;
use cairn_checks::selection::{
    effective_verdict_environment_hash, manual_check_plan, CheckPlan, CheckScope,
};
use cairn_checks::write_wave::{lanes::*, plan::*, waiting::*, wording::*};
use cairn_common::executor_protocol::{CellRequest, MutationPolicy};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_config::project_settings::{CheckCommand, ChecksContract};
use cairn_core_base::jj::logical_changed_files;
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::tree_readers::ObjectRepoTree;
use cairn_fleet::check_declaration::{ContentTransport, RequestedSelection};
use cairn_platform::stack::off_frame;
use cairn_vcs::PublicationIdentity;

pub(crate) async fn seal_workspace_command(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    object_repository: &Path,
    commit: &str,
) -> Result<Option<cairn_common::executor_protocol::WorkspaceCheckConfig>, String> {
    let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        project_id,
    )
    .await?;
    if !context.is_workspace() {
        return Ok(None);
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let objects = object_repository.to_path_buf();
    let commit = commit.to_string();
    tokio::task::spawn_blocking(move || {
        let jj = immutable_read_jj(&jj, &objects, &[&commit])?;
        let entries = cairn_core_base::jj::tree_entries(&jj, &objects, &commit).map_err(|error| {
            format!("could not validate sealed Workspace runner support at {commit}: {error}")
        })?;
        let blobs = TreeBlobs {
            jj: &jj,
            repository: &objects,
        };
        crate::execution::inputs::workspace_runner_support(&TreeSnapshot::new(
            Some(&entries),
            &blobs,
        ))?;
        let source = context.source();
        let resolved = resolve(&source, Revision::Live).map_err(|error| {
            format!(
                "read the Workspace configuration of project {}: {error}",
                context.project_id
            )
        })?;
        let cairn_config::project_source::ConfigRevision::WorkspaceCommit { project_id, sha } =
            &resolved.governing
        else {
            unreachable!("a Workspace source governs from its store snapshot");
        };
        let extra_inputs = match resolved.bytes {
            None => HashMap::new(),
            Some(bytes) => {
                let content = String::from_utf8(bytes).map_err(|error| {
                    format!("the Workspace configuration of project {project_id} is not valid UTF-8: {error}")
                })?;
                crate::config::project_settings::parse_project_settings(&content)?
                    .0
                    .extra_inputs
                    .unwrap_or_default()
            }
        };
        let policy = crate::config::project_settings::load_execution_project_policy(&source)?;
        Ok(Some(workspace_check_config(
            project_id,
            sha,
            &policy,
            &extra_inputs,
        )))
    })
    .await
    .map_err(|error| format!("Workspace seal task failed: {error}"))?
}

#[doc(hidden)]
pub fn checks_contract_at_commit_detailed(
    source: &ProjectConfigSource<'_>,
    object_repository: &Path,
    commit: &str,
) -> Result<CommitChecksContract, CommitChecksContractError> {
    if matches!(source, ProjectConfigSource::InTree { .. })
        && !crate::config::library::trust::is_trusted(object_repository)
    {
        return Err(CommitChecksContractError::Untrusted(
            object_repository.to_path_buf(),
        ));
    }
    let reader = ObjectRepoTree {
        repo: object_repository.to_path_buf(),
    };
    let resolved = resolve(
        source,
        Revision::At {
            commit,
            reader: &reader,
        },
    )
    .map_err(|error| CommitChecksContractError::Read(error.to_string()))?;
    let bytes = resolved.bytes.ok_or(CommitChecksContractError::Missing)?;
    let mut sealed = parse_commit_checks_contract(bytes, commit)?;
    sealed.governing_revision = resolved.governing;
    if matches!(source, ProjectConfigSource::Workspace { .. }) {
        sealed.workspace_policy = Some(
            crate::config::project_settings::load_execution_project_policy(source)
                .map_err(CommitChecksContractError::Parse)?,
        );
    }
    Ok(sealed)
}

#[doc(hidden)]
pub fn parse_commit_checks_contract(
    bytes: Vec<u8>,
    commit: &str,
) -> Result<CommitChecksContract, CommitChecksContractError> {
    let content = match String::from_utf8(bytes) {
        Ok(content) => content,
        Err(error) => return Err(CommitChecksContractError::InvalidUtf8(error.to_string())),
    };
    // WHY: a sealed commit is read, never rewritten; only the checkout loader migrates.
    let (settings, _needs_migration) =
        match crate::config::project_settings::parse_project_settings(&content) {
            Ok(parsed) => parsed,
            Err(error) => return Err(CommitChecksContractError::Parse(error)),
        };
    let contract = crate::config::project_settings::checks_contract_from(settings)
        .ok_or(CommitChecksContractError::NoChecks)?;
    Ok(CommitChecksContract {
        contract,
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
            commit.to_string(),
        ),
        workspace_policy: None,
    })
}

#[doc(hidden)]
pub fn checks_contract_at_commit(
    source: &ProjectConfigSource<'_>,
    object_repository: &Path,
    commit: &str,
) -> Option<CommitChecksContract> {
    checks_contract_at_commit_detailed(source, object_repository, commit)
        .map_err(|error| {
            log::warn!(
                "checks: {}; no checks are selected for it",
                error.manual_diagnostic(commit)
            );
        })
        .ok()
}

#[doc(hidden)]
pub async fn load_checks_contract_at_commit_detailed(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    object_repository: &Path,
    commit: &str,
) -> Result<CommitChecksContract, CommitChecksContractError> {
    Box::pin(async move {
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            db, home, project_id,
        )
        .await
        .map_err(CommitChecksContractError::Read)?;
        let object_repository = object_repository.to_path_buf();
        let commit = commit.to_string();
        tokio::task::spawn_blocking(move || {
            checks_contract_at_commit_detailed(&context.source(), &object_repository, &commit)
        })
        .await
        .map_err(|error| CommitChecksContractError::BlockingTask(error.to_string()))?
    })
    .await
}

#[doc(hidden)]
pub async fn load_checks_contract_at_revision(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    object_repository: &Path,
    commit: &str,
    revision: &cairn_config::project_source::ConfigRevision,
) -> Result<CommitChecksContract, CommitChecksContractError> {
    Box::pin(async move {
        let context =
            cairn_core_base::project_source_context::ProjectSourceContext::load_at_revision(
                db, home, project_id, revision,
            )
            .await
            .map_err(CommitChecksContractError::Read)?;
        let defining = revision.in_tree_commit().unwrap_or(commit).to_string();
        let objects = object_repository.to_path_buf();
        tokio::task::spawn_blocking(move || {
            checks_contract_at_commit_detailed(&context.source(), &objects, &defining)
        })
        .await
        .map_err(|error| CommitChecksContractError::BlockingTask(error.to_string()))?
    })
    .await
}

pub(crate) async fn load_write_cadence_checks_contract(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    object_repository: &Path,
    commit: &str,
) -> Result<Option<CommitChecksContract>, CommitChecksContractError> {
    Box::pin(async move {
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            db, home, project_id,
        )
        .await
        .map_err(CommitChecksContractError::Read)?;
        let workspace = context.is_workspace();
        let object_repository = object_repository.to_path_buf();
        let defining = commit.to_string();
        let loaded = tokio::task::spawn_blocking(move || {
            checks_contract_at_commit_detailed(&context.source(), &object_repository, &defining)
        })
        .await
        .map_err(|error| CommitChecksContractError::BlockingTask(error.to_string()))?;
        match loaded {
            Ok(contract) => Ok(Some(contract)),
            Err(
                CommitChecksContractError::Missing
                | CommitChecksContractError::NoChecks
                | CommitChecksContractError::Untrusted(_),
            ) => Ok(None),
            Err(error) if !workspace => {
                log::warn!(
                    "write-cadence checks: {}; no checks are selected for it",
                    error.manual_diagnostic(commit)
                );
                Ok(None)
            }
            Err(error) => Err(error),
        }
    })
    .await
}

#[doc(hidden)]
pub async fn load_checks_contract_at_commit(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    object_repository: &Path,
    commit: &str,
) -> Option<CommitChecksContract> {
    load_checks_contract_at_commit_detailed(db, home, project_id, object_repository, commit)
        .await
        .map_err(|error| match error {
            CommitChecksContractError::Missing
            | CommitChecksContractError::NoChecks
            | CommitChecksContractError::Untrusted(_) => {
                log::debug!("checks: {}", error.manual_diagnostic(commit))
            }
            CommitChecksContractError::Read(_)
            | CommitChecksContractError::InvalidUtf8(_)
            | CommitChecksContractError::Parse(_)
            | CommitChecksContractError::BlockingTask(_) => log::warn!(
                "checks: {}; no checks are selected for it",
                error.manual_diagnostic(commit)
            ),
        })
        .ok()
}

// WHY: the per-test outcome ledger and open incidents key tests by full module
// path, so these modules keep their pre-split names whatever file holds them.
#[cfg(test)]
#[path = "checks/write_check_stack_headroom_tests.rs"]
pub(crate) mod write_check_stack_headroom;

#[cfg(test)]
mod queued_capture_tests;
