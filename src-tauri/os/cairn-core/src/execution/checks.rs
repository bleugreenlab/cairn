use cairn_fleet::check_declaration::{BASE_CONTENT_CONTENT_ENV, CHANGED_FILES_CONTENT_ENV};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use crate::config::project_settings::{
    CheckCommand, CheckPolicy, CheckResourceClass, CheckWhen, ChecksContract,
};
use crate::execution::cache::{
    claim_check_execution, claim_infra_escalation, get_check_result, get_reusable_check_result,
    infra_suppression_scope, list_latest_passing_check_results_for_job,
    record_cached_check_observation, record_fresh_check_observation, store_check_result,
    CachedCheckObservationWrite, CheckExecutionClaim, CheckResultCacheEntry, CheckResultCacheWrite,
    CheckTestResultRow, FreshCheckObservationWrite, InfraRepairDomain, InfraScopes,
    ReusableCheckLookup, SuppressedCheck,
};
use crate::execution::inputs::{
    any_check_declares_inputs, InputSelector, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
#[cfg(test)]
use crate::execution::wire::{batch_command_class, check_resource_identity};
use crate::execution::wire::{
    batch_placement_mobility, build_check_batch_wire, build_review_check_request,
    declared_check_reservation, CheckResourceIdentityInput, ReviewCheckWireInput,
};
use crate::fleet::{CellOutcome, CellPriority, CellRequest, MutationPolicy};
use crate::runs::branch::{CapturedRevision, TypedRevision};
#[cfg(test)]
use cairn_common::executor_protocol::CellCommandClass;
use cairn_common::executor_protocol::{
    ExecutorSelector, PlacementMobility, ProjectCapability, RepositoryLocator,
};
use cairn_platform::stack::off_frame;
use cairn_vcs::PublicationIdentity;

mod board;
mod failure;
pub mod handoff;
mod manual;
mod planning;
mod render;
pub mod requests;
mod write_wave;

#[cfg(test)]
use board::wave_progress;
use board::{check_phase_status, wave_status_notify, WaveProgress, WaveStage};
pub(crate) use board::{BatchProgress, CheckPhaseStatus, CheckStatusBoard, WriteWaveBoards};
#[cfg(test)]
use board::{LaneTiming, WavePhases};
#[cfg(test)]
pub(crate) use failure::main_compile_evidence;
pub use failure::CheckFailureKind;
use failure::{
    active_build_service_failure, append_sandbox_denial_evidence,
    append_tracked_modification_evidence, check_result_from_delivery, classified_output_excerpt,
    classify_check_failure, fail_unapplied_fix, failure_cause_and_evidence, infra_repair_domain,
    infrastructure_failure_log_line, stopped_command_failure, substrate_failure_kind, tail_lines,
    with_build_service_advisory, FailureClassification,
};
pub(crate) use failure::{
    cargo_json_compile_errors, check_result_from_cell_outcome, compile_failure, host_ended_compile,
    human_compile_errors, reported_cargo_packages, rust_error_code, CheckExecutionFailure,
    CompileErrorRecord, CompileFailure, CompileFingerprint, CompileSite, CompileTarget,
    CompileTargets, HostEnding, RustcDiagnostic, RustcSpan, StopEnding, StoredCompileEvidence,
    SubstrateFailure, SubstrateFailureShape, MAIN_COMPILE_LANES, OUTPUT_TAIL_CHARS,
};
#[cfg(test)]
use failure::{
    no_start, ImpliedRequirement, NoStart, INLINE_DIAGNOSTIC_HEAD_CHARS,
    SUBSTRATE_AGENT_MESSAGE_CHARS, SUBSTRATE_FAILURE_CONSEQUENCE,
};
#[cfg(test)]
#[cfg(not(test))]
pub(crate) use manual::ManualCaptureEvidence;
pub(crate) use manual::{
    attach_integration_cache_capture, classify_manual_check_revision, execute_adopted_check_item,
    execute_check_contract, immutable_read_jj, record_unowned_adoption, recordable_without_adopter,
    recover_manual_check_result, resolve_check_contract_at_revision,
    run_manual_configured_check_with_progress, CheckContractSnapshot, CheckRunProducer,
    CheckRunTarget, ManualCheckError, ManualCheckRequest, ManualCheckRequestRow,
    ManualCheckRevision, ManualSeat, NO_VERDICT_SUPPRESSED,
};
#[cfg(test)]
use manual::{
    base_relative_transport, base_relative_transport_for, load_manual_run_row,
    manual_check_batch_item, manual_check_no_verdict, manual_configured_check_result,
    manual_progress_update, require_snapshot_command, resolve_base_relative_change,
    resolve_check_contract_at_commit,
};
pub use manual::{
    manual_check_cache_context, CheckCapture, CheckMachine, ManualCheckCacheContext,
    ManualCheckNoVerdict, ManualCheckProgressUpdate, ManualConfiguredCheckResult,
};
use manual::{uncached_retry_command, UNCACHED_RETRY_PREFIX};
#[cfg(test)]
pub(crate) use manual::{AdoptedAttempt, BaseRelativeChange, NO_VERDICT_LEFT_RUNNING};
pub use planning::cancel_stale_review_on_branch_advance;
pub(crate) use planning::cancel_stale_review_on_branch_advance_except;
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
#[cfg(test)]
use planning::{
    attribute_capacity_wait, capacity_retry_decision, key_review_tree_plans, merge_batch_avoid,
    merge_batch_executor, record_cancelled_check, review_tree_gate_result,
    run_planned_checks_at_commit, run_planned_checks_at_commit_with_env, CapacityRetry,
};
#[cfg(test)]
pub(crate) use planning::{
    complete_each_member_once, job_verdict_request, refuse_unplaceable_items, reserve_batch_items,
    run_planned_checks, run_planned_checks_at_commit_with_coordinates, JobVerdictTarget,
};
use planning::{
    effective_verdict_environment_hash, holds_no_verdict, needs_execution, sealed_coordinates,
    slot_check_env, unmet_placement, GroupWait,
};
pub use planning::{verify_review_tree, ReviewTreeGateResult};
use render::{
    check_dispatch, describe_ms, live_node_base, narrate_dispatch, summary_annotation, tail,
    write_check_attributions,
};
pub use render::{
    describe_decline, describe_machine_standing, describe_queued_hold, format_check_summary,
    lane_breaker_sentence, suppressed_check_message,
};
pub use write_wave::run_write_checks_after_seal;
pub use write_wave::WriteCheckTarget;
#[cfg(test)]
use write_wave::{
    await_write_check_wave, fix_is_attributed_to_declared_fixers, hand_off_wave_outcome, lane_key,
    lanes_left_to_run, late_write_check_message, plan_write_wave, replan_onto_fix,
    run_write_checks_after_seal_inner, split_write_wave, verdict_survives_fix, FixReplanning,
    InlineWaitBounds, LaneAt, LateWave, OfferedOutcome, WriteChecksInFlightGuard,
    WriteWavePlanning, WriteWaveRequests, WriteWaveSplit, WRITE_CHECK_INLINE_WAIT,
};
use write_wave::{split_write_check_batch_outcome, stamp_substrate_elapsed};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckExecMode {
    Isolated,
    Shared,
}

fn resolve_full_tree_plans(
    plans: Vec<CheckPlan>,
    checks: &HashMap<String, CheckCommand>,
) -> Vec<CheckPlan> {
    plans
        .into_iter()
        .map(|mut plan| {
            let configured = checks
                .get(&plan.name)
                .expect("planned check must retain its configured definition");
            match whole_suite_command(configured) {
                Ok(command) => {
                    plan.command = command;
                    plan.scope = CheckScope::Full;
                    plan.memory_class = cairn_fleet::check_declaration::MemoryClass::Heavy;
                }
                Err(error) => {
                    plan.config_error = Some(format!(
                        "check {:?} cannot resolve a whole-suite command: {error}",
                        plan.name
                    ));
                }
            }
            plan
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn manual_check_plan(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    check_name: &str,
    repo_root: &Path,
    basis: ChangeBasis<'_>,
    related: Option<&[GraphFileChange]>,
) -> Result<(CheckPlan, String), String> {
    let check = checks
        .get(check_name)
        .ok_or_else(|| format!("configured check {check_name:?} was not found"))?;
    let one = HashMap::from([(check_name.to_string(), check.clone())]);
    let expected_toolchain =
        crate::execution::check_identity::expected_planning_toolchain(&one, repo_root);
    let related = related
        .filter(|changed| !changed.is_empty())
        .and_then(|changed| plan_checks(&one, inputs, changed, &expected_toolchain).pop());
    if related.as_ref().is_some_and(|plan| !plan.applies) {
        return Err(not_applicable_to_change(check_name));
    }
    let related = related.filter(|plan| {
        plan.applies && plan.scope == CheckScope::Partial && plan.config_error.is_none()
    });
    let plan = match related {
        Some(plan) => plan,
        None => resolve_full_tree_plans(plan_checks(&one, inputs, &[], &expected_toolchain), &one)
            .pop()
            .ok_or_else(|| format!("configured check {check_name:?} could not be planned"))?,
    };
    if let Some(error) = plan.config_error.as_deref() {
        return Err(format!(
            "configured check {check_name:?} is unrunnable: {error}"
        ));
    }
    let key = check_result_key_for_executed_command(
        check,
        &plan.command,
        inputs.for_check(check_name),
        entries,
        tree_hash,
        &check_platform_identity(),
        check_toolchain_identity(),
        CheckChange {
            name: check_name,
            basis,
        },
    );
    Ok((plan, key))
}

pub(crate) fn not_applicable_to_change(check_name: &str) -> String {
    format!(
        "no tests selected: this change touches none of {check_name}'s inputs, so the check \
         does not apply to it (its review lane skips it too). Nothing ran and nothing was \
         recorded. To run the whole suite anyway, file the request with selection:\"full\" \
         (`cairn check run {check_name} --full`)."
    )
}

// WHY: the marker line shape is written by `nonDiagnosticFailureMessage` and
// `prerequisiteFailureReport` in scripts/lib/rust-process-outcome.ts.
fn producer_failure_marker(
    lines: &[&str],
    exit_code: Option<i32>,
) -> Option<(usize, CheckFailureKind)> {
    lines.windows(2).enumerate().find_map(|(index, pair)| {
        if pair[1] != "Cause (verbatim):" {
            return None;
        }
        let (prefix, kind) = [
            ("CAIRN_ENVIRONMENT_EXIT: ", CheckFailureKind::Environment),
            ("CAIRN_UNCLASSIFIED_EXIT: ", CheckFailureKind::Unclassified),
            ("CAIRN_SELECTION_EXIT: ", CheckFailureKind::Selection),
            ("CAIRN_PREREQUISITE_EXIT: ", CheckFailureKind::Prerequisite),
        ]
        .into_iter()
        .find(|(prefix, _)| pair[0].starts_with(prefix))?;
        let (_, after_exited) = pair[0][prefix.len()..].split_once(" exited ")?;
        let (stated, _host) = after_exited.split_once(" on ")?;
        if kind == CheckFailureKind::Prerequisite && stated.parse::<i32>().ok() != exit_code {
            return None;
        }
        Some((index, kind))
    })
}

fn attach_executor_provenance(
    classification: &mut Option<FailureClassification>,
    executor_id: Option<&str>,
) {
    let Some(classification) = classification.as_mut() else {
        return;
    };
    if matches!(
        classification.kind,
        CheckFailureKind::Infrastructure
            | CheckFailureKind::Environment
            | CheckFailureKind::Unclassified
            | CheckFailureKind::Selection
            | CheckFailureKind::Prerequisite
    ) {
        if let Some(executor_id) = executor_id.filter(|id| !id.is_empty()) {
            classification
                .reason
                .push_str(&format!("{EXECUTOR_PROVENANCE} `{executor_id}`"));
        }
    }
}

const EXECUTOR_PROVENANCE: &str = " on executor";

fn without_executor_provenance(reason: &str) -> &str {
    reason
        .rsplit_once(EXECUTOR_PROVENANCE)
        .filter(|(_, machine)| {
            machine
                .strip_prefix(" `")
                .and_then(|rest| rest.strip_suffix('`'))
                .is_some_and(|name| !name.contains('`'))
        })
        .map_or(reason, |(reason, _)| reason)
}

pub(crate) fn check_transport_env(
    changed: &[GraphFileChange],
    base_content: Option<String>,
) -> Vec<(String, String)> {
    let changed_body = transport_paths(changed)
        .into_iter()
        .collect::<Vec<_>>()
        .join("\n");
    let mut env = vec![(CHANGED_FILES_CONTENT_ENV.to_string(), changed_body)];
    if let Some(base_content) = base_content {
        env.push((BASE_CONTENT_CONTENT_ENV.to_string(), base_content));
    }
    env
}

pub(crate) fn transport_paths(changed: &[GraphFileChange]) -> BTreeSet<&str> {
    changed
        .iter()
        .flat_map(|change| {
            std::iter::once(change.path.as_str()).chain(change.previous_path.as_deref())
        })
        .filter(|path| !path.is_empty())
        .collect()
}

pub(crate) fn needs_executor_base_content(check_name: &str) -> bool {
    check_name == EXECUTOR_PROTOCOL_CHECK
}

fn write_check_transport_env(
    cell_env: &[(String, String)],
    transport: Vec<(String, String)>,
) -> Vec<(String, String)> {
    let mut env = cell_env.to_vec();
    env.extend(transport);
    env
}

fn write_check_planning_infrastructure_failure(error: &str) -> String {
    format!(
        "Write-check planning infrastructure failure: could not build authoritative executor base-content bundle: {error}"
    )
}

#[derive(Debug)]
pub(crate) enum CommitChecksContractError {
    Missing,
    NoChecks,
    Untrusted(std::path::PathBuf),
    Read(String),
    InvalidUtf8(String),
    Parse(String),
    BlockingTask(String),
}

impl CommitChecksContractError {
    pub(crate) fn manual_diagnostic(&self, commit: &str) -> String {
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
    let env = write_check_transport_env(
        &[],
        check_transport_env(
            &[GraphFileChange {
                path: "src-tauri/cairn-exec/src/new_wire.rs".to_string(),
                previous_path: None,
                status: "added".to_string(),
                additions: 1,
                deletions: 0,
            }],
            Some("{\"src-tauri/cairn-exec/src/new_wire.rs\":null}".to_string()),
        ),
    );
    assert!(env
        .iter()
        .any(|(key, value)| key == CHANGED_FILES_CONTENT_ENV
            && value == "src-tauri/cairn-exec/src/new_wire.rs"));
    assert!(env
        .iter()
        .any(|(key, value)| key == BASE_CONTENT_CONTENT_ENV
            && value == "{\"src-tauri/cairn-exec/src/new_wire.rs\":null}"));
}

#[cfg(test)]
mod capture_boundary_tests;

#[cfg(test)]
mod unmet_placement_tests;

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

struct TemporaryCheckRef {
    orch: Orchestrator,
    repository: std::path::PathBuf,
    store_dir: std::path::PathBuf,
    reference: String,
    commit: String,
    armed: bool,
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

pub(crate) fn hold_check_ref(reference: &str) {
    HELD_CHECK_REFS
        .lock()
        .unwrap()
        .insert(reference.to_string());
}

fn release_check_ref(reference: &str) {
    HELD_CHECK_REFS.lock().unwrap().remove(reference);
}

pub(crate) fn check_ref_is_held(reference: &str) -> bool {
    HELD_CHECK_REFS.lock().unwrap().contains(reference)
}

impl TemporaryCheckRef {
    fn retire(&mut self) {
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
struct CheckRefRetirement {
    repository: std::path::PathBuf,
    reference: String,
    commit: String,
    attempts: u32,
}

#[derive(Default)]
struct PendingRetirements {
    refs: Vec<CheckRefRetirement>,
    sweep: std::sync::Weak<()>,
}

static RETIRING_CHECK_REFS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, PendingRetirements>>,
> = std::sync::LazyLock::new(Default::default);

fn retiring_check_refs(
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

#[cfg(not(test))]
const CHECK_REF_RETIRE_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(3);
#[cfg(test)]
const CHECK_REF_RETIRE_DEBOUNCE: std::time::Duration = std::time::Duration::from_millis(150);

const CHECK_REF_RETIRE_ATTEMPTS: u32 = 5;

#[cfg(test)]
static CHECK_REF_RETIRE_TRANSACTIONS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, usize>>,
> = std::sync::LazyLock::new(Default::default);

fn retire_check_ref(orch: &Orchestrator, store_dir: &Path, retirement: CheckRefRetirement) {
    if let Some(sweep) = queue_check_ref_retirement(orch, store_dir, retirement) {
        orch.spawn_detached(sweep);
    }
}

fn queue_check_ref_retirement(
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
        #[cfg(test)]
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

async fn delete_check_refs(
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

async fn publish_check_commit_ref(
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

async fn publish_check_commit_ref_with_verifier<F>(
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
    MergeQueue,
}

impl CheckConsumer {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Write => "write",
            Self::TurnEnd => "turn_end",
            Self::MainCadence => "main_cadence",
            Self::MergeQueue => "merge_queue",
        }
    }

    pub(crate) const fn cadence(self) -> &'static str {
        match self {
            Self::Requested => "manual",
            Self::Write => "write",
            Self::TurnEnd => "review",
            Self::MainCadence => "main",
            Self::MergeQueue => "merge_queue",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckProducer {
    pub(crate) consumer: CheckConsumer,
    pub(crate) consumer_ref: String,
    pub(crate) request_id: Option<String>,
}

impl CheckProducer {
    pub(crate) fn new(consumer: CheckConsumer, consumer_ref: impl Into<String>) -> Self {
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
    pub(crate) plan: CheckPlan,
    pub(crate) evaluated_commit: String,
    pub(crate) governing_revision: cairn_config::project_source::ConfigRevision,
    pub(crate) tree_hash: String,
    pub(crate) input_hash: String,
    pub(crate) job_id: String,
    pub(crate) tool_use_id: String,
    // WHY: process environments may carry credentials; the journal keeps only
    // the verdict-environment hash.
    #[serde(skip)]
    pub(crate) effective_env: Vec<(String, String)>,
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
            effective_env: Vec::new(),
        })
    }
}

impl CheckAdoptionRecordingPlan {
    pub(crate) fn new(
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
            effective_env: effective_env.to_vec(),
        }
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
    pub verdict_environment_names: Vec<String>,
    pub timeout_ms: u64,
    pub executor: Option<ExecutorSelector>,
    pub verdict_platforms: Vec<String>,
    pub resource_class: CheckResourceClass,
    pub infra_scopes: InfraScopes,
    pub avoid_executor_ids: Vec<String>,
}

pub(crate) type CheckGroupResults = HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>;
pub(crate) type CheckGroupUnrecorded = std::collections::HashSet<usize>;
pub(crate) type CheckGroupCompletion = Arc<
    dyn for<'a> Fn(
            &'a CheckGroupResults,
        ) -> futures_util::future::BoxFuture<'a, CheckGroupUnrecorded>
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
    pub(crate) fn into_batch(self, mutation_policy: MutationPolicy) -> PlannedCheckBatchRequest {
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
            on_group_complete: self.on_complete,
            seat: self.seat,
            publication: self.publication,
        }
    }
}

#[derive(Clone)]
pub(crate) struct PlannedCheckBatchRequest {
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

pub(crate) struct PlannedCheckBatchOutcome {
    pub results: HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>,
    pub request: Option<CellRequest>,
    pub delta: Option<crate::fleet::MutationDelta>,
    pub store_dir: Option<std::path::PathBuf>,
}

impl PlannedCheckBatchOutcome {
    fn failed(indices: Vec<usize>, failure: SubstrateFailure) -> Self {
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
    parse_check_output, reported_test, stream_tail, ParsedCheckResult, ReportedTest,
    MAX_FAILURE_NAMES, RUST_LINT_PARSER,
};
use crate::execution::lane_claims::{ClaimedElsewhere, LaneKey, WaveClaims};
use crate::execution::selection::{plan_checks, whole_suite_command, CheckPlan, CheckScope};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::checks::CheckExecResult;
use crate::runs::batches::types::{CheckStatusEntry, CheckStatusPayload};
use cairn_core_base::jj::{
    logical_changed_files, logical_tree_hash, read_blobs, tree_entries, GraphFileChange, JjEnv,
};
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::check_declaration::RequestedSelection;
use cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER;

const DEFAULT_WRITE_CHECK_TIMEOUT_MS: u32 = 600_000;
pub(crate) const DEFAULT_REVIEW_CHECK_TIMEOUT_MS: u32 = 1_800_000;
const MAX_CHECK_TIMEOUT_MS: u32 = 3_600_000;

const EXECUTOR_PROTOCOL_CHECK: &str = "executor-protocol";
#[cfg(test)]
const EXECUTOR_PROTOCOL_SOURCE: &str = "src-tauri/os/cairn-common/src/executor_protocol.rs";
const EXECUTOR_WIRE_POLICY_FILE: &str = "scripts/executor-wire-paths.json";

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExecutorWirePolicy {
    protocol_source: String,
    wire_behavior_paths: Vec<String>,
    non_wire_runtime_paths: Vec<String>,
    process_path_renames: Vec<(String, String)>,
}

fn executor_wire_policy(
    objects: &cairn_vcs::jj::ObjectReader,
    head: &str,
    base: &str,
) -> Result<ExecutorWirePolicy, String> {
    let load = || -> Result<ExecutorWirePolicy, String> {
        for commit in [head, base] {
            let Some(bytes) = objects.read_commit_file(commit, EXECUTOR_WIRE_POLICY_FILE)? else {
                continue;
            };
            return serde_json::from_slice(&bytes).map_err(|error| error.to_string());
        }
        Err(format!("absent from head {head} and base {base}"))
    };
    load().map_err(|error| format!("{EXECUTOR_WIRE_POLICY_FILE}: {error}"))
}

#[cfg(test)]
const TEST_WIRE_POLICY: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../scripts/executor-wire-paths.json"
));

#[cfg(test)]
fn test_wire_policy() -> ExecutorWirePolicy {
    serde_json::from_str(TEST_WIRE_POLICY).unwrap()
}

fn executor_base_content_paths(
    policy: &ExecutorWirePolicy,
    changed: &[GraphFileChange],
) -> BTreeSet<String> {
    let mut paths = BTreeSet::from([policy.protocol_source.clone()]);
    for path in transport_paths(changed)
        .into_iter()
        .filter(|path| {
            path.ends_with(".rs")
                && !policy
                    .non_wire_runtime_paths
                    .iter()
                    .any(|excluded| excluded == path)
                && policy
                    .wire_behavior_paths
                    .iter()
                    .any(|wire| path == wire || path.starts_with(wire))
        })
        .map(|path| path.to_string())
    {
        if let Some((current, legacy)) = policy
            .process_path_renames
            .iter()
            .find(|(current, _)| path.starts_with(current))
        {
            paths.insert(path.replacen(current, legacy, 1));
        }
        paths.insert(path);
    }
    paths
}

fn executor_base_content_entries(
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

fn executor_base_content_bundle(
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

pub(crate) fn resolve_check_timeout_ms(check: Option<&CheckCommand>, default_ms: u32) -> u32 {
    match check.and_then(|c| c.timeout) {
        Some(secs) => secs.saturating_mul(1000).min(MAX_CHECK_TIMEOUT_MS),
        None => default_ms,
    }
}

#[cfg(test)]
pub(crate) mod host_ended_compile_specimens;

#[cfg(test)]
pub(crate) mod git_credential_fetch_specimens;

use crate::config::project_source::{resolve, ProjectConfigSource, Revision, CONFIG_REL_PATH};
use crate::config::tree_readers::ObjectRepoTree;

#[derive(Debug, Clone)]
pub(crate) struct CommitChecksContract {
    pub(crate) contract: ChecksContract,
    pub(crate) governing_revision: cairn_config::project_source::ConfigRevision,
    pub(crate) workspace_policy: Option<crate::config::project_settings::ExecutionProjectPolicy>,
}

impl CommitChecksContract {
    pub(crate) fn workspace_check_config(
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

fn checks_contract_at_commit_detailed(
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

pub(crate) fn parse_commit_checks_contract(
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

pub(crate) fn checks_contract_at_commit(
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

pub(crate) async fn load_checks_contract_at_commit_detailed(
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

pub(crate) async fn load_checks_contract_at_revision(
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

pub(crate) async fn load_checks_contract_at_commit(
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

pub(crate) fn applicable_turn_end_checks(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    changed: &[GraphFileChange],
    expected_toolchain: &str,
) -> Vec<CheckPlan> {
    turn_end_plans(
        plan_checks(checks, inputs, changed, expected_toolchain),
        checks,
    )
}

pub(crate) fn turn_end_plans(
    plans: Vec<CheckPlan>,
    checks: &HashMap<String, CheckCommand>,
) -> Vec<CheckPlan> {
    plans
        .into_iter()
        .filter(|plan| plan.applies)
        .filter(|plan| {
            checks
                .get(&plan.name)
                .is_some_and(|check| match check.when {
                    CheckWhen::Review => true,
                    CheckWhen::Write | CheckWhen::Handoff | CheckWhen::Main => false,
                })
        })
        .collect()
}

fn check_applies_to_gating_platform(check: &CheckCommand, platform: &str) -> bool {
    let platforms = crate::execution::check_identity::verdict_platforms(check);
    platforms.is_empty() || platforms.iter().any(|candidate| candidate == platform)
}

fn retain_gating_platform_plans(
    plans: &mut Vec<CheckPlan>,
    checks: &HashMap<String, CheckCommand>,
    platform: &str,
) {
    plans.retain(|plan| {
        checks
            .get(&plan.name)
            .is_some_and(|check| check_applies_to_gating_platform(check, platform))
    });
}

fn applicable_combined_tree_gate_checks(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    changed: &[GraphFileChange],
    expected_toolchain: &str,
) -> Vec<CheckPlan> {
    applicable_turn_end_checks(checks, inputs, changed, expected_toolchain)
        .into_iter()
        .filter(|plan| {
            checks
                .get(&plan.name)
                .is_some_and(|check| check.policy == CheckPolicy::Gate)
        })
        .collect()
}

fn applicable_write_checks(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    changed: &[GraphFileChange],
    expected_toolchain: &str,
) -> Vec<CheckPlan> {
    plan_checks(checks, inputs, changed, expected_toolchain)
        .into_iter()
        .filter(|plan| plan.applies)
        .filter(|plan| {
            checks
                .get(&plan.name)
                .is_some_and(|check| check.when == CheckWhen::Write)
        })
        .collect()
}

fn replan_one_check(
    name: &str,
    check: &CheckCommand,
    inputs: &ResolvedInputs,
    changed: &[GraphFileChange],
    expected_toolchain: &str,
) -> Option<CheckPlan> {
    let mut one = HashMap::new();
    one.insert(name.to_string(), check.clone());
    plan_checks(&one, inputs, changed, expected_toolchain)
        .into_iter()
        .next()
        .filter(|plan| plan.applies)
}

fn selected_changed_files_for_miss(
    latest: Option<&CheckResultCacheEntry>,
    current_entries: Option<&[(String, String)]>,
    check: &CheckCommand,
    inputs: &ResolvedInputs,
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
    let baseline_selector = inputs.resolve_for_tree(check, &baseline_snapshot);
    baseline_delta_changed_files(
        Some(latest),
        Some(&baseline_entries),
        Some(current_entries),
        check,
        &baseline_selector,
        selector,
        &check_platform_identity(),
        check_toolchain_identity(),
        cumulative,
    )
}

fn baseline_matches_current_contract(
    baseline: &CheckResultCacheEntry,
    baseline_entries: &[(String, String)],
    check: &CheckCommand,
    baseline_selector: &InputSelector,
    platform: &str,
    toolchain: &str,
) -> bool {
    check_result_key(
        check,
        baseline_selector,
        Some(baseline_entries),
        &baseline.tree_hash,
        platform,
        toolchain,
        CheckChange::unknown(&baseline.check_name),
    ) == baseline.input_hash
}

#[allow(clippy::too_many_arguments)]
fn baseline_delta_changed_files(
    latest: Option<&CheckResultCacheEntry>,
    baseline_entries: Option<&[(String, String)]>,
    current_entries: Option<&[(String, String)]>,
    check: &CheckCommand,
    baseline_selector: &InputSelector,
    current_selector: &InputSelector,
    platform: &str,
    toolchain: &str,
    cumulative: &[GraphFileChange],
) -> Vec<GraphFileChange> {
    let Some(latest) = latest.filter(|row| row.passed) else {
        return cumulative.to_vec();
    };
    let (Some(baseline), Some(current)) = (baseline_entries, current_entries) else {
        return cumulative.to_vec();
    };
    if !baseline_matches_current_contract(
        latest,
        baseline,
        check,
        baseline_selector,
        platform,
        toolchain,
    ) {
        return cumulative.to_vec();
    }
    match diff_tree_entries_for_selector(baseline, current, current_selector) {
        delta if !delta.is_empty() => delta,
        _ => cumulative.to_vec(),
    }
}

fn diff_tree_entries_for_selector(
    baseline: &[(String, String)],
    current: &[(String, String)],
    selector: &InputSelector,
) -> Vec<GraphFileChange> {
    let baseline: BTreeMap<&str, &str> = baseline
        .iter()
        .filter(|(path, _)| selector.matches(path))
        .map(|(path, blob)| (path.as_str(), blob.as_str()))
        .collect();
    let current: BTreeMap<&str, &str> = current
        .iter()
        .filter(|(path, _)| selector.matches(path))
        .map(|(path, blob)| (path.as_str(), blob.as_str()))
        .collect();
    let paths: BTreeSet<&str> = baseline.keys().chain(current.keys()).copied().collect();
    let mut changes = Vec::new();
    for path in paths {
        let before = baseline.get(path);
        let after = current.get(path);
        if before == after {
            continue;
        }
        changes.push(GraphFileChange {
            path: path.to_string(),
            previous_path: None,
            status: match (before, after) {
                (None, Some(_)) => "added",
                (Some(_), None) => "deleted",
                (Some(_), Some(_)) => "modified",
                (None, None) => unreachable!(),
            }
            .to_string(),
            additions: 0,
            deletions: 0,
        });
    }
    changes
}

#[derive(Clone)]
pub struct CheckOutcome {
    pub(crate) consumer_guard: Option<Arc<crate::fleet::CheckConsumerGuard>>,
    pub(crate) left_running: Option<cairn_fleet::execution_lifetime::LeftRunningAttempt>,
    pub(crate) name: String,
    pub(crate) passed: bool,
    pub(crate) exit_code: Option<i32>,
    pub(crate) failure_kind: Option<CheckFailureKind>,
    pub(crate) parsed: Option<ParsedCheckResult>,
    pub(crate) output_tail: String,
    pub(crate) cached: bool,
    pub(crate) duration_ms: i64,
    pub(crate) suppressed_after: Option<i64>,
    pub(crate) recorded: Option<cairn_domain::RecordedCheckObservation>,
    pub(crate) not_recorded: Option<String>,
    pub(crate) cancelled: Option<cairn_fleet::execution_lifetime::CancelCause>,
}

impl CheckOutcome {
    pub(crate) fn base_compile_held(name: String, line: String) -> Self {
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

    pub(crate) fn is_genuine_failure(&self) -> bool {
        !self.passed
            && self.left_running.is_none()
            && self.suppressed_after.is_none()
            && self
                .failure_kind
                .is_none_or(CheckFailureKind::is_verdict_about_the_code)
    }
}

pub(crate) fn check_platform_identity() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}

pub fn check_toolchain_identity() -> &'static str {
    cairn_checkenv::keyed_toolchain_identity()
}

fn check_environment_fingerprint(variable_names: impl IntoIterator<Item = String>) -> String {
    cairn_checkenv::local_fingerprint(variable_names)
}

fn plan_environment_fingerprint(plan: &CheckPlan) -> String {
    check_environment_fingerprint(plan.verdict_environment_names.clone())
}

#[cfg(test)]
fn current_check_environment_fingerprint() -> String {
    check_environment_fingerprint(Vec::new())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckReuseDecision {
    reusable: bool,
    reason: Option<String>,
}

fn check_reuse_decision(
    command: &str,
    failure_kind: Option<CheckFailureKind>,
    parsed: Option<&ParsedCheckResult>,
) -> CheckReuseDecision {
    let reject = |reason: &str| CheckReuseDecision {
        reusable: false,
        reason: Some(reason.to_string()),
    };
    if failure_kind == Some(CheckFailureKind::Prerequisite) {
        return reject("a prerequisite step failed before the suite ran");
    }
    if failure_kind.is_some() {
        return reject("check ended with an infrastructure or process failure");
    }
    if parsed.is_some_and(|parsed| parsed.unverified.is_some()) {
        return reject("the run declared its own result unverified");
    }
    let Some(parsed) = parsed else {
        return if crate::execution::check_parsers::is_test_runner_command(command) {
            reject("test runner did not produce a structured result")
        } else {
            CheckReuseDecision {
                reusable: true,
                reason: None,
            }
        };
    };
    if parsed.is_incomplete_lint() {
        return reject("lint did not run to completion");
    }
    if is_lint_parser(&parsed.parser)
        && !parsed
            .lint_tree_findings()
            .is_some_and(|tree| tree.is_empty())
    {
        return reject(
            "the linted tree has findings, so its verdict depends on the base it was read against",
        );
    }
    if !parsed.is_test_runner() {
        return CheckReuseDecision {
            reusable: true,
            reason: None,
        };
    }
    if !parsed.complete {
        return reject("test result is incomplete or degraded");
    }
    if parsed.selection == "empty" || parsed.tests_run() == 0 {
        return reject("test selection was empty");
    }
    if parsed.undeclared_skips > 0 {
        return reject("test result contains undeclared skips");
    }
    if parsed
        .plan_audit
        .as_ref()
        .is_some_and(|audit| !audit.evaluated() && audit.selection == "full")
    {
        return reject("the plan audit did not evaluate this whole-suite run");
    }
    if parsed
        .tests
        .iter()
        .any(|test| test.retried || test.attempts > 1)
    {
        return reject("one or more tests required a retry");
    }
    if parsed.tests.iter().any(|test| test.flaky) {
        return reject("one or more tests were marked flaky");
    }
    CheckReuseDecision {
        reusable: true,
        reason: None,
    }
}

#[derive(Clone, Copy)]
enum ObservedOn<'a> {
    Executor(&'a cairn_common::executor_protocol::CellExecutionMeta),
    Claim(&'a cairn_fleet::execution_lifetime::CellPlacement),
    Coordinator,
    Unplaced,
}

impl<'a> ObservedOn<'a> {
    fn resolve(
        provenance: Option<&'a cairn_common::executor_protocol::CellExecutionMeta>,
        claim: Option<&'a cairn_fleet::execution_lifetime::CellPlacement>,
        substrate_failed: bool,
    ) -> Self {
        match (provenance, claim) {
            (Some(meta), _) => Self::Executor(meta),
            (None, Some(placement)) => Self::Claim(placement),
            (None, None) if substrate_failed => Self::Unplaced,
            (None, None) => Self::Coordinator,
        }
    }

    fn attestation(self) -> Option<&'a cairn_common::executor_protocol::CellExecutionMeta> {
        match self {
            Self::Executor(meta) => Some(meta),
            _ => None,
        }
    }

    fn is_coordinator(self) -> bool {
        match self {
            Self::Executor(meta) => meta.executor_id == crate::fleet::COLOCATED_EXECUTOR_ID,
            Self::Claim(placement) => placement.executor_id == crate::fleet::COLOCATED_EXECUTOR_ID,
            Self::Coordinator => true,
            Self::Unplaced => false,
        }
    }

    fn executor_id(self) -> Option<String> {
        match self {
            Self::Executor(meta) => Some(meta.executor_id.clone()),
            Self::Claim(placement) => Some(placement.executor_id.clone()),
            Self::Coordinator | Self::Unplaced => None,
        }
    }

    fn connection_generation(self) -> Option<i64> {
        match self {
            Self::Executor(meta) => Some(meta.executor_connection_generation as i64),
            Self::Claim(placement) => Some(placement.generation as i64),
            Self::Coordinator | Self::Unplaced => None,
        }
    }

    fn verdict_platform(self, trusted_platforms: &[String]) -> (Option<String>, Option<String>) {
        if let Self::Claim(placement) = self {
            if let Some(target) = &placement.verdict_target {
                return (Some("linux".into()), target.linux_arch().map(str::to_owned));
            }
            if !trusted_platforms.is_empty()
                && !placement.platform.as_ref().is_some_and(|host| {
                    trusted_platforms
                        .iter()
                        .any(|os| os.eq_ignore_ascii_case(&host.os))
                })
            {
                return (None, None);
            }
        }
        let (os, arch) = match self {
            Self::Executor(meta) => (meta.verdict_platform.clone(), meta.verdict_arch.clone()),
            Self::Claim(placement) => placement.platform.clone().map_or((None, None), |platform| {
                (Some(platform.os), Some(platform.arch))
            }),
            Self::Coordinator | Self::Unplaced => (None, None),
        };
        let here = self
            .is_coordinator()
            .then(cairn_fleet::execution_lifetime::ExecutorPlatform::this_process);
        (
            os.or_else(|| here.as_ref().map(|platform| platform.os.clone())),
            arch.or_else(|| here.map(|platform| platform.arch)),
        )
    }

    fn toolchain_fingerprint(self) -> Option<String> {
        self.attestation()
            .and_then(|meta| meta.toolchain_fingerprint.clone())
            .or_else(|| {
                self.is_coordinator()
                    .then(|| cairn_checkenv::toolchain_identity().to_string())
            })
    }
}

#[allow(clippy::too_many_arguments)]
fn fresh_observation_write(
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

fn nested_sandbox_lane(
    provenance: Option<&cairn_common::executor_protocol::CellExecutionMeta>,
) -> Option<String> {
    let meta = provenance?;
    meta.verdict_platform
        .as_deref()
        .filter(|platform| platform.eq_ignore_ascii_case("macos"))?;
    meta.sandbox.as_ref()?.check_lane_provenance()
}

pub(super) fn observed_verdict_environment_hash(
    plan: &CheckPlan,
    declared: Option<String>,
    toolchain_fingerprint: Option<&str>,
) -> Option<String> {
    declared.map(|declared| {
        let measured = cairn_checkenv::runtime_versions(
            plan.verdict_runtime
                .iter()
                .map(|(instrument, _)| instrument.as_str()),
            toolchain_fingerprint,
        );
        cairn_checkenv::verdict_environment_with_runtime(&declared, &measured)
    })
}

pub(crate) const MAIN_CADENCE_STREAM_PREFIX: &str = "main-cadence:";

#[derive(Clone, Copy, Debug)]
pub(crate) enum ChangeBasis<'a> {
    Against {
        changed: &'a [GraphFileChange],
        base_entries: Option<&'a [(String, Option<String>)]>,
        base_findings: Option<&'a crate::execution::lint_baseline::LintBaselines>,
    },
    Unknown,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CheckChange<'a> {
    pub(crate) name: &'a str,
    pub(crate) basis: ChangeBasis<'a>,
}

impl<'a> CheckChange<'a> {
    pub(crate) fn unknown(name: &'a str) -> Self {
        Self {
            name,
            basis: ChangeBasis::Unknown,
        }
    }
}

pub(crate) fn is_base_relative(name: &str, check: &CheckCommand) -> bool {
    check.base_relative || needs_executor_base_content(name)
}

fn change_identity(
    check: &CheckCommand,
    selector: &InputSelector,
    change: CheckChange<'_>,
) -> Option<String> {
    if !is_base_relative(change.name, check) {
        return None;
    }
    let unformable = || format!("unformable:{}", uuid::Uuid::new_v4().simple());
    let ChangeBasis::Against {
        changed,
        base_entries,
        ..
    } = change.basis
    else {
        return Some(unformable());
    };
    let paths: Vec<&str> = transport_paths(changed)
        .into_iter()
        .filter(|path| selector.matches(path))
        .collect();
    let base_content = if needs_executor_base_content(change.name) {
        let Some(base_entries) = base_entries else {
            return Some(unformable());
        };
        Some(base_entries.to_vec())
    } else {
        None
    };
    Some(crate::execution::check_identity::change_fingerprint(
        &paths,
        base_content.as_deref(),
    ))
}

fn judged_against_a_base(change: CheckChange<'_>) -> bool {
    let ChangeBasis::Against {
        base_findings: Some(baselines),
        ..
    } = change.basis
    else {
        return false;
    };
    baselines.for_check(change.name).is_some()
}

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

#[allow(clippy::too_many_arguments)]
pub(crate) fn check_command_identity(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: CheckChange<'_>,
    check_semantics: &str,
) -> String {
    let (os, arch) = platform.split_once('-').unwrap_or((platform, "unknown"));
    let against_a_base = judged_against_a_base(change);
    let change = change_identity(check, selector, change);
    let content = crate::execution::check_identity::content_identity(
        check,
        selector,
        entries,
        tree_hash,
        change.as_deref(),
        against_a_base,
    );
    let environment = crate::execution::check_identity::environment_identity(
        crate::execution::check_identity::CheckEnvironmentInput {
            os: os.to_string(),
            arch: arch.to_string(),
            executor_id: None,
            device_id: None,
            capabilities: vec![cairn_checkenv::keyed_identity_for(
                toolchain,
                crate::execution::check_identity::verdict_runtime(check).instruments(),
            )],
            check_semantics_id: Some(check_semantics.to_string()),
            variable_names: crate::execution::check_identity::verdict_environment_names(check),
        },
        |name| std::env::var(name).ok(),
    );
    crate::execution::check_identity::combined_result_key(&content, &environment)
}

pub(crate) fn check_result_key(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: CheckChange<'_>,
) -> String {
    check_command_identity(
        check,
        selector,
        entries,
        tree_hash,
        platform,
        toolchain,
        change,
        cairn_checkenv::check_semantics_identity(),
    )
}

pub(crate) fn check_input_hash(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    change: CheckChange<'_>,
) -> String {
    check_result_key(
        check,
        selector,
        entries,
        tree_hash,
        &check_platform_identity(),
        check_toolchain_identity(),
        change,
    )
}

pub(crate) fn check_input_hashes(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: ChangeBasis<'_>,
) -> HashMap<String, String> {
    check_input_hashes_under_semantics(
        checks,
        inputs,
        entries,
        tree_hash,
        basis,
        cairn_checkenv::check_semantics_identity(),
    )
}

pub(crate) fn check_input_hashes_under_semantics(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: ChangeBasis<'_>,
    check_semantics: &str,
) -> HashMap<String, String> {
    let platform = check_platform_identity();
    checks
        .iter()
        .map(|(name, check)| {
            (
                name.clone(),
                check_command_identity(
                    check,
                    inputs.for_check(name),
                    entries,
                    tree_hash,
                    &platform,
                    check_toolchain_identity(),
                    CheckChange { name, basis },
                    check_semantics,
                ),
            )
        })
        .collect()
}

pub(crate) fn whole_suite_input_hashes(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: ChangeBasis<'_>,
) -> HashMap<String, String> {
    let platform = check_platform_identity();
    checks
        .iter()
        .filter_map(|(name, check)| {
            let command = whole_suite_command(check)
                .ok()
                .filter(|command| *command != check.command)?;
            Some((
                name.clone(),
                check_result_key_for_executed_command(
                    check,
                    &command,
                    inputs.for_check(name),
                    entries,
                    tree_hash,
                    &platform,
                    check_toolchain_identity(),
                    CheckChange { name, basis },
                ),
            ))
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn check_result_key_for_executed_command(
    check: &CheckCommand,
    command: &str,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: CheckChange<'_>,
) -> String {
    let mut executed = check.clone();
    executed.command = command.to_string();
    check_result_key(
        &executed, selector, entries, tree_hash, platform, toolchain, change,
    )
}

pub(crate) struct ReusedCheckVerdict {
    pub(crate) entry: crate::execution::cache::CheckResultCacheEntry,
    pub(crate) source_observation_id: String,
    pub(crate) environment_fingerprint: String,
    pub(crate) number: u64,
}

pub(crate) fn reusable_verdict_for_plan(
    db: Arc<LocalDb>,
    project_id: &str,
    governing_revision: &cairn_config::project_source::ConfigRevision,
    plan: &CheckPlan,
    input_hash: &str,
    effective_env: &[(String, String)],
) -> Option<ReusedCheckVerdict> {
    if !plan.allows_key_reuse() {
        return None;
    }
    reusable_verdict(
        db,
        CheckReuseScope {
            project_id,
            governing_revision,
        },
        &plan.name,
        input_hash,
        &plan.verdict_platforms,
        plan.verdict_executor_ids.as_deref(),
        &effective_verdict_environment_hash(plan, effective_env),
    )
}

pub(crate) async fn reusable_verdict_for_check_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    governing_revision: &cairn_config::project_source::ConfigRevision,
    name: &str,
    check: &CheckCommand,
    input_hash: &str,
    expected_toolchain: &str,
) -> Option<ReusedCheckVerdict> {
    let runtime = crate::execution::check_identity::verdict_runtime(check);
    if runtime.reuse_refusal().is_some() {
        return None;
    }
    let environment_hash = cairn_checkenv::verdict_environment_with_runtime(
        &cairn_checkenv::verdict_environment_hash(
            crate::execution::check_identity::verdict_environment_names(check),
            |variable| std::env::var(variable).ok(),
        ),
        &crate::execution::check_identity::expected_verdict_runtime(&runtime, expected_toolchain),
    );
    reusable_verdict_conn(
        conn,
        CheckReuseScope {
            project_id,
            governing_revision,
        },
        name,
        input_hash,
        &crate::execution::check_identity::verdict_platforms(check),
        None,
        &environment_hash,
    )
    .await
}

#[derive(Clone, Copy)]
struct CheckReuseScope<'a> {
    project_id: &'a str,
    governing_revision: &'a cairn_config::project_source::ConfigRevision,
}

fn reusable_verdict(
    db: Arc<LocalDb>,
    scope: CheckReuseScope<'_>,
    check_name: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    executor_ids: Option<&[String]>,
    verdict_environment_hash: &str,
) -> Option<ReusedCheckVerdict> {
    let CheckReuseScope {
        project_id,
        governing_revision,
    } = scope;
    let governing_revision = governing_revision.clone();
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let verdict_platforms = verdict_platforms.to_vec();
    let executor_ids = executor_ids.map(<[String]>::to_vec);
    let verdict_environment_hash = verdict_environment_hash.to_string();
    crate::execution::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                Ok(reusable_verdict_conn(
                    conn,
                    CheckReuseScope {
                        project_id: &project_id,
                        governing_revision: &governing_revision,
                    },
                    &check_name,
                    &input_hash,
                    &verdict_platforms,
                    executor_ids.as_deref(),
                    &verdict_environment_hash,
                )
                .await)
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .ok()
    .flatten()
}

async fn reusable_verdict_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    scope: CheckReuseScope<'_>,
    check_name: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    executor_ids: Option<&[String]>,
    verdict_environment_hash: &str,
) -> Option<ReusedCheckVerdict> {
    let CheckReuseScope {
        project_id,
        governing_revision,
    } = scope;
    let reused = crate::execution::cache::get_reusable_check_result_conn(
        conn,
        ReusableCheckLookup {
            project_id,
            governing_revision,
            check_name,
            input_hash,
            verdict_platforms,
            executor_ids,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash,
            result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
                as i64,
        },
    )
    .await
    .ok()
    .flatten()?;
    let number = crate::execution::cache::get_check_observation_number_conn(
        conn,
        project_id,
        &reused.source_observation_id,
    )
    .await
    .ok()
    .flatten()?;
    Some(ReusedCheckVerdict {
        entry: reused.entry,
        source_observation_id: reused.source_observation_id,
        environment_fingerprint: reused.environment_fingerprint,
        number,
    })
}

pub(crate) fn head_verdicts(
    db: Arc<LocalDb>,
    project_id: &str,
    checks: &HashMap<String, CheckCommand>,
    head: crate::execution::cache::HeadVerdictKeys<'_>,
    whole_suite: &HashMap<String, String>,
) -> Result<Vec<crate::execution::checks_status::LaneRow>, String> {
    let project_id = project_id.to_string();
    let checks = checks.clone();
    let head = crate::execution::cache::OwnedHeadVerdictKeys::from(head);
    let whole_suite = whole_suite.clone();
    crate::execution::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                head_verdicts_conn(conn, &project_id, &checks, head.keys(), &whole_suite).await
            })
        })
        .await
        .map_err(|error| format!("Failed to read head verdicts: {error}"))
    })
}

pub(crate) async fn head_verdicts_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    checks: &HashMap<String, CheckCommand>,
    head: crate::execution::cache::HeadVerdictKeys<'_>,
    whole_suite: &HashMap<String, String>,
) -> cairn_core_base::storage::DbResult<Vec<crate::execution::checks_status::LaneRow>> {
    use crate::execution::checks_status::{entry_existence, select_lane_row, LaneRow};
    let mut by_name: HashMap<String, LaneRow> =
        crate::execution::cache::list_check_results_for_inputs_conn(conn, project_id, checks, head)
            .await?
            .into_iter()
            .map(|lane| (lane.row.check_name.clone(), lane))
            .collect();
    let workspace = matches!(
        head.governing_revision,
        cairn_config::project_source::ConfigRevision::WorkspaceCommit { .. }
    );
    for (name, input_hash) in head.input_hashes {
        let Some(check) = checks.get(name) else {
            continue;
        };
        if by_name.get(name).is_some_and(|lane| {
            lane.row.failure_kind.as_deref() == Some(CheckFailureKind::UnknownExecutorName.as_str())
        }) {
            continue;
        }
        let reused = reusable_verdict_for_check_conn(
            conn,
            project_id,
            head.governing_revision,
            name,
            check,
            input_hash,
            head.expected_toolchain,
        )
        .await;
        let subtracting = crate::execution::lint_baseline::subtracts_base_findings(name);
        if reused.is_none() && !subtracting {
            continue;
        }
        let reused = reused.map(|reused| reused.entry);
        let own = by_name.remove(name);
        let earlier_build = own.as_ref().and_then(|own| own.earlier_build.clone());
        let mut candidates: Vec<_> = match own {
            Some(own) if earlier_build.is_some() && reused.is_some() => {
                reused.into_iter().chain(own.newer_attempt).collect()
            }
            Some(own) => std::iter::once(own.row)
                .chain(reused)
                .chain(own.newer_attempt)
                .collect(),
            None => reused.into_iter().collect(),
        };
        if subtracting {
            let platforms = crate::execution::check_identity::verdict_platforms(check);
            let reader =
                head.base_commit
                    .map(|commit| crate::execution::lint_baseline::ReaderBase {
                        commit,
                        keys: head.base_lint,
                    });
            let mut judged = Vec::with_capacity(candidates.len());
            for row in candidates {
                judged.extend(
                    crate::execution::checks_status::judged_row_verdict_conn(
                        conn, project_id, name, &platforms, row, reader, workspace,
                    )
                    .await?
                    .map(|(row, _)| row),
                );
            }
            candidates = judged;
        }
        if let Some(mut lane) = select_lane_row(candidates) {
            lane.earlier_build = earlier_build.filter(|_| lane.row.input_hash != *input_hash);
            by_name.insert(name.clone(), lane);
        }
    }
    for (name, input_hash) in whole_suite {
        let Some(check) = checks.get(name) else {
            continue;
        };
        if crate::execution::lint_baseline::subtracts_base_findings(name)
            || by_name.get(name).is_some_and(|lane| {
                entry_existence(&lane.row).answers_the_lane()
                    || lane.row.failure_kind.as_deref()
                        == Some(CheckFailureKind::UnknownExecutorName.as_str())
            })
        {
            continue;
        }
        let Some(reused) = reusable_verdict_for_check_conn(
            conn,
            project_id,
            head.governing_revision,
            name,
            check,
            input_hash,
            head.expected_toolchain,
        )
        .await
        else {
            continue;
        };
        if !answers_a_scoped_lane(&reused.entry) {
            continue;
        }
        let newer_attempt = by_name
            .remove(name)
            .map(|lane| lane.row)
            .filter(|attempt| attempt.ran_at > reused.entry.ran_at);
        by_name.insert(
            name.clone(),
            LaneRow {
                row: reused.entry,
                newer_attempt,
                held: None,
                earlier_build: None,
            },
        );
    }
    let mut rows: Vec<LaneRow> = by_name.into_values().collect();
    for lane in &mut rows {
        if lane.row.failure_kind.as_deref() == Some(CheckFailureKind::Infrastructure.as_str()) {
            lane.held = crate::execution::lane_breaker::held_lane_conn(
                conn,
                project_id,
                &lane.row.check_name,
                &lane.row.input_hash,
                lane.row.cached == Some(true),
            )
            .await?;
        }
    }
    rows.sort_by(|left, right| left.row.check_name.cmp(&right.row.check_name));
    Ok(rows)
}

// WHY: A whole-suite run includes every test a scoped selection could choose,
// so only its verified green answers the scoped lane. Its red may come from a
// test outside the lane's selection, so it is never the lane's own red.
fn answers_a_scoped_lane(row: &crate::execution::cache::CheckResultCacheEntry) -> bool {
    use crate::execution::checks_status::{entry_evidence, VerdictEvidence};
    if !row.passed || !matches!(entry_evidence(row), VerdictEvidence::Verified) {
        return false;
    }
    match row.target_results_json.as_deref() {
        None => true,
        Some(json) => serde_json::from_str::<ParsedCheckResult>(json)
            .is_ok_and(|parsed| !parsed.is_test_runner() || parsed.selection == "full"),
    }
}

fn unix_time_ms_for_checks() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// WHY: the per-test outcome ledger and open incidents key tests by full module
// path, so these modules keep their pre-split names whatever file holds them.
#[cfg(test)]
mod tests;

#[cfg(test)]
mod executor_base_content_tests;

#[cfg(test)]
mod manual_transport_tests;

#[cfg(test)]
mod write_wave_target_tests;

#[cfg(test)]
mod write_wave_requests_tests;

#[cfg(test)]
mod late_delivery_tests;

#[cfg(test)]
mod base_relative_key_tests;

#[cfg(test)]
#[path = "checks/write_check_stack_headroom_tests.rs"]
pub(crate) mod write_check_stack_headroom;

#[cfg(test)]
pub(crate) fn notify_adoption_retry(id: &str, error: &str) {
    adoption_tests::notify_observation_retry(id, error);
}

#[cfg(test)]
#[path = "checks_adoption_tests.rs"]
mod adoption_tests;

#[cfg(test)]
#[path = "checks_cross_commit_tests.rs"]
mod cross_commit_tests;

#[cfg(test)]
mod queued_capture_tests;
