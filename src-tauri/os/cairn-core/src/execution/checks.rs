use cairn_checks::cache::CheckReuseScope;
pub(crate) use cairn_checks::cache::{head_verdicts, head_verdicts_conn};
pub use cairn_checks::check_identity::check_toolchain_identity;
pub(crate) use cairn_checks::check_identity::{
    check_platform_identity, is_base_relative, needs_executor_base_content, transport_for_check,
    transport_paths, ChangeBasis, CheckChange,
};
use cairn_fleet::check_declaration::{
    ContentTransport, BASE_CONTENT_CONTENT_ENV, CHANGED_FILES_CONTENT_ENV,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use crate::config::project_settings::{
    CheckCommand, CheckResourceClass, CheckWhen, ChecksContract,
};
use crate::execution::cache::{
    claim_check_execution, claim_infra_escalation, get_check_result, get_reusable_check_result,
    infra_suppression_scope, list_latest_passing_check_results_for_job,
    record_cached_check_observation, record_fresh_check_observation, store_check_result,
    CachedCheckObservationWrite, CheckExecutionClaim, CheckResultCacheEntry, CheckResultCacheWrite,
    CheckTestResultRow, FreshCheckObservationWrite, InfraRepairDomain, InfraScopes,
    SuppressedCheck,
};
use crate::execution::inputs::{
    any_check_declares_inputs, InputSelector, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
use crate::execution::wire::{
    batch_placement_mobility, build_check_batch_wire, build_review_check_request,
    declared_check_reservation, CheckResourceIdentityInput, ReviewCheckWireInput,
};
use crate::fleet::{CellOutcome, CellPriority, CellRequest, MutationPolicy};
use crate::runs::branch::{CapturedRevision, TypedRevision};
use cairn_common::executor_protocol::{ExecutorSelector, PlacementMobility, RepositoryLocator};
use cairn_platform::stack::off_frame;
use cairn_vcs::PublicationIdentity;

mod board;
#[doc(hidden)]
pub mod failure;
pub mod handoff;
#[doc(hidden)]
pub mod manual;
#[doc(hidden)]
pub mod planning;
#[doc(hidden)]
pub mod render;
pub mod requests;
#[doc(hidden)]
pub mod write_wave;

use board::{check_phase_status, wave_status_notify, WaveProgress, WaveStage};
pub(crate) use board::{BatchProgress, CheckPhaseStatus, CheckStatusBoard, WriteWaveBoards};
use cairn_checks::check_placement::unmet_placement;
pub use failure::CheckFailureKind;
use failure::{
    active_build_service_failure, append_sandbox_denial_evidence,
    append_tracked_modification_evidence, check_result_from_delivery, classified_output_excerpt,
    classify_check_failure, fail_unapplied_fix, failure_cause_and_evidence, infra_repair_domain,
    infrastructure_failure_log_line, stopped_command_failure, substrate_failure_kind, tail_lines,
    with_build_service_advisory, FailureClassification,
};
pub(crate) use failure::{
    cargo_json_compile_errors, check_result_from_cell_outcome, compile_failure,
    human_compile_errors, reported_cargo_packages, rust_error_code, CheckExecutionFailure,
    CompileErrorRecord, CompileFingerprint, CompileSite, RustcSpan, StopEnding,
    StoredCompileEvidence, SubstrateFailure, SubstrateFailureShape, OUTPUT_TAIL_CHARS,
};
#[cfg(test)]
use manual::run_manual_configured_check_with_progress;
pub(crate) use manual::{
    attach_integration_cache_capture, classify_manual_check_revision, execute_check_contract,
    immutable_read_jj, record_unowned_adoption, recordable_without_adopter,
    recover_manual_check_result, resolve_check_contract_at_revision, CheckRunProducer,
    CheckRunTarget, ManualCheckError, ManualCheckRequest, ManualCheckRequestRow,
    ManualCheckRevision, ManualSeat,
};
#[doc(hidden)]
pub use manual::{execute_adopted_check_item, CheckContractSnapshot, NO_VERDICT_SUPPRESSED};
pub use manual::{
    manual_check_cache_context, CheckCapture, CheckMachine, ManualCheckCacheContext,
    ManualCheckNoVerdict, ManualCheckProgressUpdate, ManualConfiguredCheckResult,
};
use manual::{uncached_retry_command, UNCACHED_RETRY_PREFIX};
pub use planning::cancel_stale_review_on_branch_advance;
pub(crate) use planning::cancel_stale_review_on_branch_advance_except;
#[doc(hidden)]
pub use planning::complete_each_member_once;
pub(crate) use planning::execute_job_verdict;
pub(crate) use planning::head_infra_scopes;
pub(crate) use planning::jobs_sharing_branch;
pub(crate) use planning::plan_infra_scopes;
pub(crate) use planning::record_suppressed_check;
pub(crate) use planning::review_placement_occupancy;
pub(crate) use planning::run_planned_checks_selected;
pub(crate) use planning::run_planned_checks_with_board;
pub(crate) use planning::submit_planned_check;
pub(crate) use planning::submit_regeneration_lease;
pub(crate) use planning::submit_turn_end_check_with_compile_gate;
pub(crate) use planning::unknown_executor_name_warning;
pub use planning::BranchAdvance;
pub(crate) use planning::CheckPlacementQuestion;
pub(crate) use planning::CheckRunCommit;
pub(crate) use planning::InfraScopeInputs;
use planning::{holds_no_verdict, needs_execution, sealed_coordinates, slot_check_env, GroupWait};
pub use planning::{verify_review_tree, ReviewTreeGateResult};
use render::{
    board_entry, check_dispatch, describe_ms, live_node_base, narrate_dispatch, run_evidence,
    summary_annotation, write_check_attributions,
};
pub use render::{
    describe_decline, describe_machine_standing, describe_queued_hold, format_check_summary,
    lane_breaker_sentence, suppressed_check_message,
};
pub use write_wave::run_write_checks_after_seal;
pub use write_wave::WriteCheckTarget;
#[cfg(test)]
use write_wave::{
    await_write_check_wave, run_write_checks_after_seal_inner, InlineWaitBounds,
    WriteChecksInFlightGuard,
};
use write_wave::{split_write_check_batch_outcome, stamp_substrate_elapsed};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum CheckExecMode {
    Isolated,
    Shared,
}

use cairn_checks::selection::manual_check_plan;

use cairn_checks::failure::attach_executor_provenance;

#[doc(hidden)]
pub fn check_transport(
    changed: &[GraphFileChange],
    base_content: Option<String>,
) -> ContentTransport {
    let changed_body = transport_paths(changed)
        .into_iter()
        .collect::<Vec<_>>()
        .join("\n");
    let mut transport =
        ContentTransport::from(vec![(CHANGED_FILES_CONTENT_ENV.to_string(), changed_body)]);
    transport.extend(base_content.map(|content| (BASE_CONTENT_CONTENT_ENV.to_string(), content)));
    transport
}

fn write_check_planning_infrastructure_failure(error: &str) -> String {
    format!(
        "Write-check planning infrastructure failure: could not build authoritative executor base-content bundle: {error}"
    )
}

#[derive(Debug)]
#[doc(hidden)]
pub enum CommitChecksContractError {
    Missing,
    NoChecks,
    Untrusted(std::path::PathBuf),
    Read(String),
    InvalidUtf8(String),
    Parse(String),
    BlockingTask(String),
}

impl CommitChecksContractError {
    #[doc(hidden)]
    pub fn manual_diagnostic(&self, commit: &str) -> String {
        match self {
            Self::Missing | Self::NoChecks => {
                format!("commit {commit} declares no configured checks")
            }
            Self::Untrusted(checkout) => crate::config::library::untrusted_config_reason(
                checkout,
                &format!("The checks commit {commit} declares"),
            ),
            Self::Read(error) => {
                format!("failed to read {CONFIG_REL_PATH} at commit {commit}: {error}")
            }
            Self::InvalidUtf8(error) => {
                format!("{CONFIG_REL_PATH} at commit {commit} is not valid UTF-8: {error}")
            }
            Self::Parse(error) => {
                format!("{CONFIG_REL_PATH} at commit {commit} failed to parse: {error}")
            }
            Self::BlockingTask(error) => {
                format!("failed to load {CONFIG_REL_PATH} at commit {commit}: {error}")
            }
        }
    }
}

#[cfg(test)]
#[test]
fn write_transport_carries_changed_paths_and_base_content_together() {
    let transport = check_transport(
        &[GraphFileChange {
            path: "src-tauri/cairn-exec/src/new_wire.rs".to_string(),
            previous_path: None,
            status: "added".to_string(),
            additions: 1,
            deletions: 0,
        }],
        Some("{\"src-tauri/cairn-exec/src/new_wire.rs\":null}".to_string()),
    );
    assert_eq!(
        transport.entries(),
        [
            (
                CHANGED_FILES_CONTENT_ENV,
                "src-tauri/cairn-exec/src/new_wire.rs"
            ),
            (
                BASE_CONTENT_CONTENT_ENV,
                "{\"src-tauri/cairn-exec/src/new_wire.rs\":null}"
            ),
        ]
    );
}

pub(crate) async fn resolve_check_repository(
    orch: &Orchestrator,
    project_id: &str,
    job_id: &str,
    _residence: &Path,
) -> Result<(String, std::path::PathBuf), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = job_id.to_string();
    let (resolved_project, repo_path) = db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT j.project_id, p.repo_path FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
                (job_id.as_str(),),
            ).await?;
            let row = rows.next().await?.ok_or_else(|| cairn_core_base::storage::DbError::Row(format!("check job {job_id} was not found")))?;
            Ok((row.text(0)?, row.text(1)?))
        })
    }).await.map_err(|error| error.to_string())?;
    if resolved_project != project_id {
        return Err(format!(
            "check dispatch project mismatch: request names {project_id}, job names {resolved_project}"
        ));
    }
    let repo = std::path::PathBuf::from(repo_path);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    Ok((repo.to_string_lossy().into_owned(), store))
}

#[doc(hidden)]
pub struct TemporaryCheckRef {
    pub orch: Orchestrator,
    pub repository: std::path::PathBuf,
    pub store_dir: std::path::PathBuf,
    pub reference: String,
    pub commit: String,
    pub armed: bool,
}

impl std::fmt::Debug for TemporaryCheckRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TemporaryCheckRef")
            .field("repository", &self.repository)
            .field("store_dir", &self.store_dir)
            .field("reference", &self.reference)
            .field("commit", &self.commit)
            .field("armed", &self.armed)
            .finish_non_exhaustive()
    }
}

static HELD_CHECK_REFS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
pub fn hold_check_ref(reference: &str) {
    HELD_CHECK_REFS
        .lock()
        .unwrap()
        .insert(reference.to_string());
}

fn release_check_ref(reference: &str) {
    HELD_CHECK_REFS.lock().unwrap().remove(reference);
}

#[doc(hidden)]
pub fn check_ref_is_held(reference: &str) -> bool {
    HELD_CHECK_REFS.lock().unwrap().contains(reference)
}

impl TemporaryCheckRef {
    #[doc(hidden)]
    pub fn retire(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        retire_check_ref(
            &self.orch,
            &self.store_dir,
            CheckRefRetirement {
                repository: self.repository.clone(),
                reference: self.reference.clone(),
                commit: self.commit.clone(),
                attempts: 0,
            },
        );
    }
}

impl Drop for TemporaryCheckRef {
    fn drop(&mut self) {
        self.retire();
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CheckRefRetirement {
    pub repository: std::path::PathBuf,
    pub reference: String,
    pub commit: String,
    pub attempts: u32,
}

#[derive(Default)]
#[doc(hidden)]
pub struct PendingRetirements {
    pub refs: Vec<CheckRefRetirement>,
    sweep: std::sync::Weak<()>,
}

static RETIRING_CHECK_REFS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, PendingRetirements>>,
> = std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
pub fn retiring_check_refs(
) -> std::sync::MutexGuard<'static, HashMap<std::path::PathBuf, PendingRetirements>> {
    RETIRING_CHECK_REFS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct CheckRefSweepLease {
    store_dir: std::path::PathBuf,
    alive: Arc<()>,
    in_flight: Vec<CheckRefRetirement>,
}

impl Drop for CheckRefSweepLease {
    fn drop(&mut self) {
        let unfinished = std::mem::take(&mut self.in_flight);
        let mut all = retiring_check_refs();
        let Some(pending) = all.get_mut(&self.store_dir) else {
            return;
        };
        if !unfinished.is_empty() {
            log::warn!(
                "the sweep of released check refs in {} ended before settling {} of them; \
                 they are queued again for the next sweep",
                self.store_dir.display(),
                unfinished.len()
            );
            pending.refs.extend(unfinished);
        }
        if std::ptr::eq(pending.sweep.as_ptr(), Arc::as_ptr(&self.alive)) {
            pending.sweep = std::sync::Weak::new();
        }
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
const CHECK_REF_RETIRE_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(3);
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const CHECK_REF_RETIRE_DEBOUNCE: std::time::Duration = std::time::Duration::from_millis(150);

const CHECK_REF_RETIRE_ATTEMPTS: u32 = 5;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static CHECK_REF_RETIRE_TRANSACTIONS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, usize>>,
> = std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
pub fn retire_check_ref(orch: &Orchestrator, store_dir: &Path, retirement: CheckRefRetirement) {
    if let Some(sweep) = queue_check_ref_retirement(orch, store_dir, retirement) {
        orch.spawn_detached(sweep);
    }
}

#[doc(hidden)]
pub fn queue_check_ref_retirement(
    orch: &Orchestrator,
    store_dir: &Path,
    retirement: CheckRefRetirement,
) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
    let lease = {
        let mut all = retiring_check_refs();
        let pending = all.entry(store_dir.to_path_buf()).or_default();
        pending.refs.push(retirement);
        if pending.sweep.strong_count() > 0 {
            return None;
        }
        let alive = Arc::new(());
        pending.sweep = Arc::downgrade(&alive);
        CheckRefSweepLease {
            store_dir: store_dir.to_path_buf(),
            alive,
            in_flight: Vec::new(),
        }
    };
    Some(sweep_retiring_check_refs(orch.clone(), lease))
}

async fn sweep_retiring_check_refs(orch: Orchestrator, mut lease: CheckRefSweepLease) {
    let store_dir = lease.store_dir.clone();
    loop {
        tokio::time::sleep(CHECK_REF_RETIRE_DEBOUNCE).await;
        {
            let mut all = retiring_check_refs();
            let pending = all.entry(store_dir.clone()).or_default();
            if pending.refs.is_empty() {
                all.remove(&store_dir);
                return;
            }
            lease.in_flight = std::mem::take(&mut pending.refs);
        }
        let guard = orch
            .acquire_jj_store_lock(
                &store_dir,
                crate::orchestrator::StoreLockClass::Background,
                "retire sealed check commit references",
            )
            .await;
        let mut failed = Vec::new();
        let mut by_repository: HashMap<std::path::PathBuf, Vec<CheckRefRetirement>> =
            HashMap::new();
        for retirement in &lease.in_flight {
            by_repository
                .entry(retirement.repository.clone())
                .or_default()
                .push(retirement.clone());
        }
        for (repository, refs) in by_repository {
            let _phase = guard.phase(format!("delete {} check refs", refs.len()));
            let failures = delete_check_refs(&repository, refs).await;
            lease.in_flight.retain(|retirement| {
                retirement.repository != repository
                    || failures
                        .iter()
                        .any(|(failure, _)| failure.reference == retirement.reference)
            });
            failed.extend(failures);
        }
        drop(guard);
        #[cfg(any(test, feature = "test-utils"))]
        {
            *CHECK_REF_RETIRE_TRANSACTIONS
                .lock()
                .unwrap()
                .entry(store_dir.clone())
                .or_default() += 1;
        }
        let mut retry = Vec::new();
        for (mut retirement, error) in failed {
            retirement.attempts += 1;
            if retirement.attempts < CHECK_REF_RETIRE_ATTEMPTS {
                log::warn!(
                    "sealed check ref retirement attempt {}/{CHECK_REF_RETIRE_ATTEMPTS} failed: \
                     reference={}, commit={}, error={error}",
                    retirement.attempts,
                    retirement.reference,
                    retirement.commit
                );
                retry.push(retirement);
            } else {
                release_check_ref(&retirement.reference);
                log::warn!(
                    "sealed check ref {} was not removed after {CHECK_REF_RETIRE_ATTEMPTS} \
                     attempts and still pins commit {}; it is left for the ref-store \
                     maintenance sweep, which retires check refs no batch holds: {error}",
                    retirement.reference,
                    retirement.commit
                );
            }
        }
        let mut all = retiring_check_refs();
        all.entry(store_dir.clone()).or_default().refs.extend(retry);
        lease.in_flight.clear();
    }
}

#[doc(hidden)]
pub async fn delete_check_refs(
    repository: &Path,
    refs: Vec<CheckRefRetirement>,
) -> Vec<(CheckRefRetirement, String)> {
    let input: String = refs
        .iter()
        .map(|retirement| format!("delete {} {}\n", retirement.reference, retirement.commit))
        .collect();
    let batched = git_check_ref_write(
        repository,
        &["update-ref", "--stdin"],
        Some(&input),
        "retire sealed check commit references",
    )
    .await;
    let refs = match batched {
        Ok(_) => {
            for retirement in &refs {
                release_check_ref(&retirement.reference);
            }
            return Vec::new();
        }
        Err(_) if refs.len() > 1 => refs,
        Err(error) => return refs.into_iter().map(|r| (r, error.clone())).collect(),
    };
    let mut failed = Vec::new();
    for retirement in refs {
        match git_check_ref_write(
            repository,
            &[
                "update-ref",
                "-d",
                &retirement.reference,
                &retirement.commit,
            ],
            None,
            "delete sealed check commit reference",
        )
        .await
        {
            Ok(_) => release_check_ref(&retirement.reference),
            Err(error) => failed.push((retirement, error)),
        }
    }
    failed
}

async fn git_check_ref_write(
    repository: &Path,
    args: &[&str],
    input: Option<&str>,
    context: &str,
) -> Result<String, String> {
    let owned_repository = repository.to_path_buf();
    let owned_args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
    let owned_input = input.map(str::to_string);
    let owned_context = context.to_string();
    cairn_core_base::jj::with_packed_refs_patience_async(
        cairn_core_base::jj::PackedRefs::Checkout(repository),
        context,
        move || {
            let args: Vec<&str> = owned_args.iter().map(String::as_str).collect();
            git_check_run(
                &owned_repository,
                &args,
                owned_input.as_deref(),
                &owned_context,
            )
        },
    )
    .await
}

async fn off_worker<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("git task failed: {error}"))?
}

fn git_check_output(repository: &Path, args: &[&str], context: &str) -> Result<String, String> {
    git_check_run(repository, args, None, context)
}

fn git_check_run(
    repository: &Path,
    args: &[&str],
    input: Option<&str>,
    context: &str,
) -> Result<String, String> {
    use std::io::Write as _;
    let mut child = cairn_common::spawn::command("git")
        .args(args)
        .current_dir(repository)
        .stdin(if input.is_some() {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|error| format!("{context}: {error}"))?;
    if let (Some(input), Some(mut stdin)) = (input, child.stdin.take()) {
        stdin
            .write_all(input.as_bytes())
            .map_err(|error| format!("{context}: write git input: {error}"))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|error| format!("{context}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{context}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[doc(hidden)]
pub async fn publish_check_commit_ref(
    orch: &Orchestrator,
    repository: &Path,
    store_dir: &Path,
    commit: &str,
    request_id: &str,
) -> Result<TemporaryCheckRef, String> {
    publish_check_commit_ref_with_verifier(
        orch,
        repository,
        store_dir,
        commit,
        request_id,
        |repository, reference| {
            git_check_output(
                repository,
                &["rev-parse", "--verify", &format!("{reference}^{{commit}}")],
                "verify sealed check commit reference",
            )
        },
    )
    .await
}

#[doc(hidden)]
pub async fn publish_check_commit_ref_with_verifier<F>(
    orch: &Orchestrator,
    repository: &Path,
    store_dir: &Path,
    commit: &str,
    request_id: &str,
    verify: F,
) -> Result<TemporaryCheckRef, String>
where
    F: FnOnce(&Path, &str) -> Result<String, String> + Send + 'static,
{
    let object_repository = repository.to_path_buf();
    let object = format!("{commit}^{{commit}}");
    off_worker(move || {
        git_check_output(
            &object_repository,
            &["cat-file", "-e", &object],
            "verify sealed check commit in the managed Git backend",
        )
    })
    .await?;
    let reference = format!("refs/cairn/checks/{request_id}");
    let absent = "0".repeat(commit.len());
    git_check_ref_write(
        repository,
        &["update-ref", &reference, commit, &absent],
        None,
        "publish sealed check commit reference",
    )
    .await?;
    hold_check_ref(&reference);
    let mut temporary_ref = TemporaryCheckRef {
        orch: orch.clone(),
        repository: repository.to_path_buf(),
        store_dir: store_dir.to_path_buf(),
        reference,
        commit: commit.to_string(),
        armed: true,
    };
    let verify_repository = repository.to_path_buf();
    let verify_reference = temporary_ref.reference.clone();
    let resolved = match off_worker(move || verify(&verify_repository, &verify_reference)).await {
        Ok(resolved) => resolved,
        Err(error) => {
            temporary_ref.retire();
            return Err(error);
        }
    };
    if resolved != commit {
        temporary_ref.retire();
        return Err(format!(
            "sealed check commit reference resolved to {resolved}, expected {commit}"
        ));
    }
    Ok(temporary_ref)
}

#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CheckAdoptionResultShape {
    #[default]
    Batch,
    Single,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckConsumer {
    Requested,
    Write,
    TurnEnd,
    MainCadence,
}

impl CheckConsumer {
    #[doc(hidden)]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Write => "write",
            Self::TurnEnd => "turn_end",
            Self::MainCadence => "main_cadence",
        }
    }

    pub(crate) const fn cadence(self) -> &'static str {
        match self {
            Self::Requested => "manual",
            Self::Write => "write",
            Self::TurnEnd => "review",
            Self::MainCadence => "main",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckProducer {
    pub consumer: CheckConsumer,
    pub consumer_ref: String,
    pub request_id: Option<String>,
}

impl CheckProducer {
    #[doc(hidden)]
    pub fn new(consumer: CheckConsumer, consumer_ref: impl Into<String>) -> Self {
        Self {
            consumer,
            consumer_ref: consumer_ref.into(),
            request_id: None,
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "StoredCheckAdoptionRecordingPlan")]
pub struct CheckAdoptionRecordingPlan {
    pub(crate) producer: CheckProducer,
    #[serde(default)]
    pub(crate) result_shape: CheckAdoptionResultShape,
    pub plan: CheckPlan,
    pub(crate) evaluated_commit: String,
    pub governing_revision: cairn_config::project_source::ConfigRevision,
    pub(crate) tree_hash: String,
    pub input_hash: String,
    pub job_id: String,
    pub tool_use_id: String,
    // WHY: process environments may carry credentials; the journal keeps only
    // the verdict-environment hash.
    #[serde(skip)]
    pub verdict_environment: Vec<(String, String)>,
}

#[derive(serde::Deserialize)]
struct StoredCheckAdoptionRecordingPlan {
    producer: CheckProducer,
    #[serde(default)]
    result_shape: CheckAdoptionResultShape,
    plan: CheckPlan,
    evaluated_commit: String,
    governing_revision: Option<cairn_config::project_source::ConfigRevision>,
    defined_by_commit: Option<String>,
    tree_hash: String,
    input_hash: String,
    job_id: String,
    tool_use_id: String,
}

impl TryFrom<StoredCheckAdoptionRecordingPlan> for CheckAdoptionRecordingPlan {
    type Error = String;
    fn try_from(stored: StoredCheckAdoptionRecordingPlan) -> Result<Self, Self::Error> {
        use cairn_config::project_source::ConfigRevision;
        let legacy = stored
            .defined_by_commit
            .filter(|sha| !sha.is_empty())
            .map(ConfigRevision::InTreeCommit);
        let revision = match (stored.governing_revision, legacy) {
            (Some(typed), Some(legacy)) if typed != legacy => {
                return Err("contradictory check recording provenance".into());
            }
            (Some(typed), _) => typed,
            (None, Some(legacy)) => legacy,
            (None, None) => return Err("check recording has unknown governing provenance".into()),
        };
        let project = revision
            .workspace_commit()
            .map(|(project, _)| project)
            .unwrap_or("");
        revision.validate_for_project(project)?;
        Ok(Self {
            producer: stored.producer,
            result_shape: stored.result_shape,
            plan: stored.plan,
            evaluated_commit: stored.evaluated_commit,
            governing_revision: revision,
            tree_hash: stored.tree_hash,
            input_hash: stored.input_hash,
            job_id: stored.job_id,
            tool_use_id: stored.tool_use_id,
            verdict_environment: Vec::new(),
        })
    }
}

fn named_verdict_environment(
    plan: &CheckPlan,
    effective_env: &[(String, String)],
) -> Vec<(String, String)> {
    effective_env
        .iter()
        .filter(|(name, _)| plan.verdict_environment_names.contains(name))
        .cloned()
        .collect()
}

impl CheckAdoptionRecordingPlan {
    #[doc(hidden)]
    pub fn new(
        plan: &CheckPlan,
        coordinate: &crate::execution::cache::SealedCheckCoordinate,
        job_id: &str,
        tool_use_id: &str,
        effective_env: &[(String, String)],
        producer: &CheckProducer,
    ) -> Self {
        Self {
            producer: producer.clone(),
            result_shape: CheckAdoptionResultShape::Batch,
            plan: plan.clone(),
            evaluated_commit: coordinate.evaluated_commit().to_string(),
            governing_revision: coordinate.governing_revision().clone(),
            tree_hash: coordinate.tree_hash().to_string(),
            input_hash: coordinate.input_hash().to_string(),
            job_id: job_id.to_string(),
            tool_use_id: tool_use_id.to_string(),
            verdict_environment: named_verdict_environment(plan, effective_env),
        }
    }

    pub(crate) fn bind_environment(&mut self, effective_env: &[(String, String)]) {
        self.verdict_environment = named_verdict_environment(&self.plan, effective_env);
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct PlannedCheckBatchItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explicit_executor_name: Option<String>,
    #[serde(default)]
    pub sealed_workspace_check: Option<cairn_common::executor_protocol::WorkspaceCheckConfig>,
    pub recording_plan: Option<CheckAdoptionRecordingPlan>,
    pub index: usize,
    pub name: String,
    pub input_hash: String,
    pub resource_identity: CheckResourceIdentityInput,
    pub command: String,
    pub stream_id: String,
    #[serde(skip)]
    pub env: Vec<(String, String)>,
    #[serde(skip)]
    pub transport: ContentTransport,
    pub verdict_environment_names: Vec<String>,
    pub timeout_ms: u64,
    pub executor: Option<ExecutorSelector>,
    pub verdict_platforms: Vec<String>,
    pub resource_class: CheckResourceClass,
    pub infra_scopes: InfraScopes,
    pub avoid_executor_ids: Vec<String>,
}

#[doc(hidden)]
pub type CheckGroupResults = HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>;
#[doc(hidden)]
pub type CheckGroupUnrecorded = std::collections::HashSet<usize>;
#[doc(hidden)]
pub type CheckGroupCompletion = Arc<
    dyn for<'a> Fn(
            &'a CheckGroupResults,
        ) -> futures_util::future::BoxFuture<'a, CheckGroupUnrecorded>
        + Send
        + Sync,
>;

#[doc(hidden)]
pub type CheckBatchSubmitted = Arc<
    dyn Fn(cairn_fleet::RequestIdentity) -> futures_util::future::BoxFuture<'static, ()>
        + Send
        + Sync,
>;

pub(crate) const OBSERVATION_WRITE_FAILED: &str = "the observation write failed: ";

#[derive(Clone)]
pub struct PlannedCheckRequest {
    pub producer: CheckProducer,
    pub project_id: String,
    pub repository: String,
    pub store_dir: std::path::PathBuf,
    pub sealed_commit: String,
    pub requesting_job_id: String,
    pub owner: cairn_common::executor_protocol::CellOwnerRef,
    pub priority: CellPriority,
    pub env: Vec<(String, String)>,
    pub item: PlannedCheckBatchItem,
    pub run_context: Option<RunContext>,
    pub status_board: Option<CheckStatusBoard>,
    pub on_complete: Option<CheckGroupCompletion>,
    pub seat: cairn_fleet::seat::CheckSeat,
    pub publication: Option<crate::fleet::PublicationCustody>,
}

impl PlannedCheckRequest {
    #[doc(hidden)]
    pub fn into_batch(self, mutation_policy: MutationPolicy) -> PlannedCheckBatchRequest {
        PlannedCheckBatchRequest {
            project_caches: None,
            producer: self.producer,
            project_id: self.project_id,
            repository: self.repository,
            store_dir: self.store_dir,
            sealed_commit: self.sealed_commit,
            requesting_job_id: self.requesting_job_id,
            owner: self.owner,
            priority: self.priority,
            env: self.env,
            items: vec![self.item],
            run_context: self.run_context,
            mutation_policy,
            status_board: self.status_board,
            on_submitted: None,
            on_group_complete: self.on_complete,
            seat: self.seat,
            publication: self.publication,
        }
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct PlannedCheckBatchRequest {
    pub project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
    pub producer: CheckProducer,
    pub project_id: String,
    pub repository: String,
    pub store_dir: std::path::PathBuf,
    pub sealed_commit: String,
    pub requesting_job_id: String,
    pub owner: cairn_common::executor_protocol::CellOwnerRef,
    pub priority: CellPriority,
    pub env: Vec<(String, String)>,
    pub items: Vec<PlannedCheckBatchItem>,
    pub run_context: Option<RunContext>,
    pub mutation_policy: MutationPolicy,
    pub status_board: Option<CheckStatusBoard>,
    pub on_submitted: Option<CheckBatchSubmitted>,
    pub on_group_complete: Option<CheckGroupCompletion>,
    pub seat: cairn_fleet::seat::CheckSeat,
    pub publication: Option<crate::fleet::PublicationCustody>,
}

impl PlannedCheckBatchRequest {
    pub(crate) fn explicit_executor_name(&self) -> Option<&str> {
        if self.producer.consumer != CheckConsumer::Requested
            || !matches!(
                self.seat,
                cairn_fleet::seat::CheckSeat::Ordinary | cairn_fleet::seat::CheckSeat::Deferred
            )
        {
            return None;
        }
        self.items
            .first()
            .and_then(|item| item.explicit_executor_name.as_deref())
            .filter(|name| {
                self.items
                    .iter()
                    .all(|item| item.explicit_executor_name.as_deref() == Some(*name))
            })
    }
}

#[doc(hidden)]
pub struct PlannedCheckBatchOutcome {
    pub results: HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>,
    pub request: Option<CellRequest>,
    pub delta: Option<crate::fleet::MutationDelta>,
    pub store_dir: Option<std::path::PathBuf>,
}

impl PlannedCheckBatchOutcome {
    #[doc(hidden)]
    pub fn failed(indices: Vec<usize>, failure: SubstrateFailure) -> Self {
        Self {
            results: indices
                .into_iter()
                .map(|index| {
                    (
                        index,
                        Err(CheckExecutionFailure::Substrate(failure.clone())),
                    )
                })
                .collect(),
            request: None,
            delta: None,
            store_dir: None,
        }
    }
}

use crate::execution::check_parsers::{
    extract_running_tests, format_failure_excerpt, format_failure_names, is_lint_parser,
    parse_check_output, ParsedCheckResult, MAX_FAILURE_NAMES,
};
use crate::execution::lane_claims::{ClaimedElsewhere, LaneKey, WaveClaims};
use crate::execution::selection::{plan_checks, CheckPlan, CheckScope};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::checks::CheckExecResult;
use crate::runs::batches::types::{CheckStatusEntry, CheckStatusPayload};
use cairn_core_base::jj::{
    logical_changed_files, logical_tree_hash, read_blobs, tree_entries, GraphFileChange, JjEnv,
};
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::check_declaration::RequestedSelection;

const DEFAULT_WRITE_CHECK_TIMEOUT_MS: u32 = 600_000;
pub(crate) use cairn_checks::selection::{
    resolve_check_timeout_ms, DEFAULT_REVIEW_CHECK_TIMEOUT_MS,
};

use cairn_checks::check_identity::{
    executor_base_content_paths, executor_wire_policy, EXECUTOR_WIRE_POLICY_FILE,
};

#[doc(hidden)]
pub fn executor_base_content_entries(
    _jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
    changed: &[GraphFileChange],
) -> Result<Vec<(String, Option<String>)>, String> {
    let objects = cairn_vcs::jj::ObjectReader::open(repository)
        .map_err(|error| format!("{EXECUTOR_WIRE_POLICY_FILE}: {error}"))?;
    let policy = executor_wire_policy(&objects, head, base)?;
    let paths: Vec<_> = executor_base_content_paths(&policy, changed)
        .into_iter()
        .collect();
    let names: Vec<_> = paths.iter().map(String::as_str).collect();
    let ids = objects.named_path_blob_ids(base, &names)?;
    Ok(paths.into_iter().zip(ids).collect())
}

#[doc(hidden)]
pub fn executor_base_content_bundle(
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
    changed: &[GraphFileChange],
) -> Result<String, String> {
    let selected = executor_base_content_entries(jj, repository, base, head, changed)?;
    let ids: Vec<_> = selected
        .iter()
        .filter_map(|(_, id)| id.as_deref())
        .collect();
    let blobs = read_blobs(jj, repository, &ids)?;
    let mut content = BTreeMap::new();
    for (path, id) in selected {
        let source = match id {
            Some(id) => {
                let bytes = blobs
                    .get(&id)
                    .ok_or_else(|| format!("base content for {path} is unreadable"))?;
                Some(
                    std::str::from_utf8(bytes)
                        .map_err(|_| format!("base content for {path} is not UTF-8"))?
                        .to_string(),
                )
            }
            None => None,
        };
        content.insert(path, source);
    }
    serde_json::to_string(&content).map_err(|error| format!("serialize base content: {error}"))
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "../../../cairn-checks/src/failure/host_ended_compile_specimens.rs"]
#[doc(hidden)]
pub mod host_ended_compile_specimens;

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../../cairn-checks/src/failure/git_credential_fetch_specimens.rs"]
pub(crate) mod git_credential_fetch_specimens;

use crate::config::project_source::{resolve, ProjectConfigSource, Revision, CONFIG_REL_PATH};
use crate::config::tree_readers::ObjectRepoTree;

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CommitChecksContract {
    #[doc(hidden)]
    pub contract: ChecksContract,
    #[doc(hidden)]
    pub governing_revision: cairn_config::project_source::ConfigRevision,
    #[doc(hidden)]
    pub workspace_policy: Option<crate::config::project_settings::ExecutionProjectPolicy>,
}

impl CommitChecksContract {
    #[doc(hidden)]
    pub fn workspace_check_config(
        &self,
    ) -> Option<cairn_common::executor_protocol::WorkspaceCheckConfig> {
        use cairn_config::project_source::ConfigRevision;
        let ConfigRevision::WorkspaceCommit { project_id, sha } = &self.governing_revision else {
            return None;
        };
        let policy = self
            .workspace_policy
            .as_ref()
            .expect("Workspace contract seals preparation");
        Some(workspace_check_config(
            project_id,
            sha,
            policy,
            &self.contract.extra_inputs,
        ))
    }
}

fn workspace_check_config(
    project_id: &str,
    sha: &str,
    policy: &crate::config::project_settings::ExecutionProjectPolicy,
    extra_inputs: &HashMap<String, Vec<String>>,
) -> cairn_common::executor_protocol::WorkspaceCheckConfig {
    cairn_common::executor_protocol::WorkspaceCheckConfig {
        project_id: project_id.to_string(),
        sha: sha.to_string(),
        setup_commands: policy.setup_commands.clone(),
        populate: policy.populate.clone(),
        requires: policy.requires.clone(),
        runner_inputs: crate::execution::check_identity::runner_inputs_json(extra_inputs),
    }
}

pub(crate) async fn seal_workspace_command(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    object_repository: &Path,
    commit: &str,
) -> Result<Option<cairn_common::executor_protocol::WorkspaceCheckConfig>, String> {
    let context = crate::config::project_source_context::ProjectSourceContext::load_in(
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
        let jj = manual::immutable_read_jj(&jj, &objects, &[&commit])?;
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
        let context = crate::config::project_source_context::ProjectSourceContext::load_in(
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
            crate::config::project_source_context::ProjectSourceContext::load_at_revision(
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
        let context = crate::config::project_source_context::ProjectSourceContext::load_in(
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

pub(crate) use cairn_checks::selection::{
    applicable_combined_tree_gate_checks, applicable_write_checks, baseline_delta_changed_files,
    replan_one_check, retain_gating_platform_plans, turn_end_plans,
};

fn baseline_range_command(
    latest: &CheckResultCacheEntry,
    base: &str,
    check: &CheckCommand,
    baseline_inputs: &ResolvedInputs,
    tree: &TreeBlobs<'_>,
) -> Option<String> {
    use crate::execution::selection::{related_check_command, whole_suite_command};
    if whole_suite_command(check).ok()? == check.command {
        return None;
    }
    let commit = latest.governing_revision.as_ref()?.in_tree_commit()?;
    let changed = logical_changed_files(tree.jj, tree.repository, base, commit)
        .inspect_err(|error| {
            log::warn!(
                "when:write checks: the range {base}..{commit} that {}'s baseline was keyed on is \
                 unreadable: {error}; using cumulative selection",
                latest.check_name
            )
        })
        .ok()?;
    let plan = replan_one_check(&latest.check_name, check, baseline_inputs, &changed, "");
    Some(related_check_command(check, plan.as_ref()).to_string())
}

#[allow(clippy::too_many_arguments)]
fn selected_changed_files_for_miss(
    latest: Option<&CheckResultCacheEntry>,
    current_entries: Option<&[(String, String)]>,
    base: &str,
    check: &CheckCommand,
    extra_inputs: &HashMap<String, Vec<String>>,
    selector: &InputSelector,
    cumulative: &[GraphFileChange],
    tree: &TreeBlobs<'_>,
) -> Vec<GraphFileChange> {
    let (jj, repo_root) = (tree.jj, tree.repository);
    let Some(latest) = latest.filter(|row| row.passed) else {
        return cumulative.to_vec();
    };
    let Some(current_entries) = current_entries else {
        return cumulative.to_vec();
    };
    let baseline_entries = match tree_entries(jj, repo_root, &latest.tree_hash) {
        Ok(entries) => entries,
        Err(e) => {
            log::warn!(
                "when:write checks: failed to read cached baseline tree {} for {}: {e}; \
                 using cumulative selection",
                latest.tree_hash,
                latest.check_name
            );
            return cumulative.to_vec();
        }
    };
    let baseline_snapshot = TreeSnapshot::new(Some(&baseline_entries), tree);
    let baseline_inputs = ResolvedInputs::resolve(
        &HashMap::from([(latest.check_name.clone(), check.clone())]),
        extra_inputs,
        &baseline_snapshot,
    );
    let baseline_command = baseline_range_command(latest, base, check, &baseline_inputs, tree);
    baseline_delta_changed_files(
        Some(latest),
        Some(&baseline_entries),
        Some(current_entries),
        check,
        baseline_command.as_deref(),
        baseline_inputs.for_check(&latest.check_name),
        selector,
        &check_platform_identity(),
        check_toolchain_identity(),
        cumulative,
    )
}

#[derive(Clone)]
pub struct CheckOutcome {
    #[doc(hidden)]
    pub consumer_guard: Option<Arc<crate::fleet::CheckConsumerGuard>>,
    #[doc(hidden)]
    pub left_running: Option<cairn_fleet::execution_lifetime::LeftRunningAttempt>,
    #[doc(hidden)]
    pub name: String,
    #[doc(hidden)]
    pub passed: bool,
    #[doc(hidden)]
    pub exit_code: Option<i32>,
    #[doc(hidden)]
    pub failure_kind: Option<CheckFailureKind>,
    #[doc(hidden)]
    pub parsed: Option<ParsedCheckResult>,
    #[doc(hidden)]
    pub output_tail: String,
    #[doc(hidden)]
    pub cached: bool,
    #[doc(hidden)]
    pub duration_ms: i64,
    #[doc(hidden)]
    pub suppressed_after: Option<i64>,
    #[doc(hidden)]
    pub recorded: Option<cairn_domain::RecordedCheckObservation>,
    #[doc(hidden)]
    pub not_recorded: Option<String>,
    #[doc(hidden)]
    pub cancelled: Option<cairn_fleet::execution_lifetime::CancelCause>,
}

impl CheckOutcome {
    #[doc(hidden)]
    pub fn base_compile_held(name: String, line: String) -> Self {
        Self::not_attempted(name, CheckFailureKind::BaseCompileHeld, line)
    }

    pub(crate) fn not_attempted(name: String, kind: CheckFailureKind, line: String) -> Self {
        Self {
            consumer_guard: None,
            cancelled: None,
            left_running: None,
            name,
            passed: false,
            exit_code: None,
            failure_kind: Some(kind),
            parsed: None,
            output_tail: line,
            cached: false,
            duration_ms: 0,
            suppressed_after: None,
            recorded: None,
            not_recorded: None,
        }
    }

    #[doc(hidden)]
    pub fn is_genuine_failure(&self) -> bool {
        !self.passed
            && self.left_running.is_none()
            && self.suppressed_after.is_none()
            && self
                .failure_kind
                .is_none_or(CheckFailureKind::is_verdict_about_the_code)
    }
}

#[doc(hidden)]
pub fn check_environment_fingerprint(variable_names: impl IntoIterator<Item = String>) -> String {
    cairn_checkenv::local_fingerprint(variable_names)
}

#[doc(hidden)]
pub fn plan_environment_fingerprint(plan: &CheckPlan) -> String {
    check_environment_fingerprint(plan.verdict_environment_names.clone())
}

use cairn_checks::cache::{check_reuse_decision, CheckReuseDecision};

use cairn_checks::check_placement::ObservedOn;

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn fresh_observation_write(
    project_id: &str,
    sealed_coordinate: &crate::execution::cache::SealedCheckCoordinate,
    plan: &CheckPlan,
    job_id: &str,
    producer: &CheckProducer,
    exit_code: i32,
    failure_kind: Option<CheckFailureKind>,
    duration_ms: i64,
    output_tail: &str,
    observed_on: ObservedOn<'_>,
    parsed: Option<&ParsedCheckResult>,
    reuse: CheckReuseDecision,
    infra_reset_scopes: Vec<String>,
) -> FreshCheckObservationWrite {
    let provenance = observed_on.attestation();
    let coordinator_ran = observed_on.is_coordinator();
    let plan_audit = parsed.and_then(|result| result.plan_audit.as_ref());
    let tests = parsed
        .map(|result| result.tests.iter().map(CheckTestResultRow::from).collect())
        .unwrap_or_default();
    let remote_environment_unknown = provenance.is_some_and(|meta| {
        meta.executor_id != crate::fleet::COLOCATED_EXECUTOR_ID
            && meta.environment_fingerprint.is_empty()
    });
    let reuse = if let Some(reason) = &plan.reuse_refusal {
        CheckReuseDecision {
            reusable: false,
            reason: Some(reason.clone()),
        }
    } else if !plan.workspace_inputs_reusable {
        CheckReuseDecision {
            reusable: false,
            reason: Some("Workspace population reads mutable checkout inputs".into()),
        }
    } else if remote_environment_unknown {
        CheckReuseDecision {
            reusable: false,
            reason: Some(
                "selected executor did not report a complete verdict environment identity"
                    .to_string(),
            ),
        }
    } else {
        reuse
    };
    let environment_fingerprint = provenance
        .filter(|meta| !meta.environment_fingerprint.is_empty())
        .map(|meta| meta.environment_fingerprint.clone())
        .unwrap_or_else(|| {
            if coordinator_ran {
                plan_environment_fingerprint(plan)
            } else {
                String::new()
            }
        });
    let (verdict_platform, verdict_arch) = observed_on.verdict_platform(&plan.verdict_platforms);
    let toolchain_fingerprint = observed_on.toolchain_fingerprint();
    let declared_environment = provenance
        .and_then(|meta| meta.verdict_environment_hash.clone())
        .or_else(|| {
            coordinator_ran.then(|| {
                cairn_checkenv::verdict_environment_hash(
                    plan.verdict_environment_names.clone(),
                    |name| std::env::var(name).ok(),
                )
            })
        });
    FreshCheckObservationWrite {
        manual_handle: producer.request_id.clone(),
        publication_id: None,
        sealed_coordinate: sealed_coordinate.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        public_handle: uuid::Uuid::new_v4().simple().to_string()[..24].to_string(),
        project_id: project_id.to_string(),
        commit_sha: sealed_coordinate.evaluated_commit().to_string(),
        governing_revision: sealed_coordinate.governing_revision().clone(),
        tree_hash: sealed_coordinate.tree_hash().to_string(),
        check_name: plan.name.clone(),
        input_hash: sealed_coordinate.input_hash().to_string(),
        environment_fingerprint,
        verdict_platform,
        verdict_arch,
        verdict_environment_hash: observed_verdict_environment_hash(
            plan,
            declared_environment,
            toolchain_fingerprint.as_deref(),
        ),
        exit_code,
        verdict: if exit_code == 0 { "passed" } else { "failed" }.to_string(),
        failure_kind: failure_kind.map(|kind| kind.as_str().to_string()),
        complete: parsed
            .map(|result| {
                if is_lint_parser(&result.parser) {
                    result.complete
                } else {
                    !result.is_test_runner() || result.complete
                }
            })
            .unwrap_or_else(|| {
                !crate::execution::check_parsers::is_test_runner_command(&plan.command)
            }),
        reusable: reuse.reusable,
        non_reusable_reason: reuse.reason,
        parser_version: crate::execution::check_identity::CHECK_PARSER_VERSION as i64,
        result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        ran_at: chrono::Utc::now().timestamp_millis(),
        duration_ms,
        job_id: Some(job_id.to_string()),
        run_id: producer.request_id.clone(),
        cadence: producer.consumer.cadence().to_string(),
        executor_id: observed_on.executor_id(),
        executor_device_id: provenance.map(|meta| meta.executor_device_id.clone()),
        executor_connection_generation: observed_on.connection_generation(),
        executor_cell_id: provenance.map(|meta| meta.cell_id.clone()),
        executor_lease_epoch: provenance.map(|meta| meta.cell_epoch as i64),
        executor_started_at_unix_ms: provenance.map(|meta| meta.started_at_unix_ms as i64),
        executor_finished_at_unix_ms: provenance.map(|meta| meta.finished_at_unix_ms as i64),
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint,
        output_tail: output_tail.to_string(),
        target_results_json: parsed.and_then(|result| serde_json::to_string(result).ok()),
        selection: if plan.scope == CheckScope::Partial {
            Some("partial".to_string())
        } else {
            parsed.map(|result| result.selection.clone())
        },
        deferred_count: parsed.map(|result| result.deferred as i64).unwrap_or(0),
        plan_audit_state: plan_audit.map(|audit| audit.state.clone()),
        plan_audit_note: plan_audit.and_then(|audit| audit.note.clone()),
        audit_findings: plan_audit
            .map(|audit| {
                audit
                    .rows
                    .iter()
                    .map(|row| crate::execution::cache::CheckAuditFindingRow {
                        finding_id: row.id.clone(),
                        status: row.status.clone(),
                        rule: row.rule.clone(),
                        table_name: row.table.clone(),
                        file: row.file.clone(),
                        statement: row.statement.clone(),
                        issue: row.issue.clone(),
                        known_shape: row.known_shape.clone(),
                        excerpt: row.excerpt.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        phases: parsed.and_then(|result| result.phases.clone()),
        execution_warmth: provenance
            .and_then(|meta| meta.warmth)
            .map(|warmth| warmth.as_str().to_string()),
        cell_origin: provenance
            .and_then(|meta| meta.cell_origin.as_ref())
            .map(crate::execution::cache::ObservedCellOrigin::from_executor),
        build_jobs: provenance
            .and_then(|meta| meta.allocation.as_ref())
            .and_then(|allocation| allocation.build_jobs),
        tests,
        infra_reset_scopes,
        compile_diagnostic_json: None,
        failure_signature: None,
        placement_facts: None,
        substrate_shape: None,
        nested_sandbox_lane: nested_sandbox_lane(provenance),
        executor_protocol_version: provenance
            .and_then(|meta| meta.executor_protocol_version)
            .map(i64::from),
    }
}

pub(crate) use cairn_checks::selection::observed_verdict_environment_hash;

pub(crate) const MAIN_CADENCE_STREAM_PREFIX: &str = "main-cadence:";

pub(crate) fn key_base_entries(
    checks: &HashMap<String, CheckCommand>,
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
    changed: &[GraphFileChange],
) -> Option<Vec<(String, Option<String>)>> {
    checks
        .keys()
        .any(|name| needs_executor_base_content(name))
        .then(|| executor_base_content_entries(jj, repository, base, head, changed).ok())
        .flatten()
}

pub(crate) use cairn_checks::check_identity::{
    check_input_hashes, check_input_hashes_under_semantics, whole_suite_input_hashes,
};

#[doc(hidden)]
pub use cairn_checks::cache::reusable_verdict_for_plan;

#[doc(hidden)]
pub fn unix_time_ms_for_checks() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// WHY: the per-test outcome ledger and open incidents key tests by full module
// path, so these modules keep their pre-split names whatever file holds them.
#[cfg(test)]
#[path = "checks/write_check_stack_headroom_tests.rs"]
pub(crate) mod write_check_stack_headroom;

#[cfg(any(test, feature = "test-utils"))]
type RetryListeners = HashMap<String, tokio::sync::mpsc::UnboundedSender<String>>;
#[cfg(any(test, feature = "test-utils"))]
static RECORDING_RETRIES: std::sync::LazyLock<std::sync::Mutex<RetryListeners>> =
    std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn notify_adoption_retry(id: &str, error: &str) {
    if let Some(listener) = RECORDING_RETRIES.lock().unwrap().get(id) {
        let _ = listener.send(error.to_string());
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub struct RetryListener(String);

#[cfg(any(test, feature = "test-utils"))]
impl Drop for RetryListener {
    fn drop(&mut self) {
        RECORDING_RETRIES.lock().unwrap().remove(&self.0);
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn observe_retry(id: String) -> (RetryListener, tokio::sync::mpsc::UnboundedReceiver<String>) {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    assert!(RECORDING_RETRIES
        .lock()
        .unwrap()
        .insert(id.clone(), sender)
        .is_none());
    (RetryListener(id), receiver)
}

#[cfg(test)]
mod queued_capture_tests;

use cairn_checks::failure::tail;

use cairn_checks::failure::nested_sandbox_lane;
