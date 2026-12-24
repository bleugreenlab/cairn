#[cfg(test)]
use crate::fleet::CoreFleetExt2 as _;
#[cfg(test)]
use crate::fleet::OperatorActFleetExt as _;
use crate::fleet::OperatorActFleetInternal as _;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, CommandStop, CommandTeardown, MutationPolicy,
    NodeScratchGrant, OperatorEnvironment, ProcessBatchItemOutcome, ProcessSandboxMode,
    ProfileRefusal, SandboxDenialEvidence, ScratchSyncReport, ScratchWriteBackOutcome,
};
use cairn_common::requests::{
    DeclaredPublish, FencedCommandAcceptance, FencedCommandAct, FencedCommandExecutorReport,
    FencedCommandRefusedAttempt, FencedCommandReport, RequestAcceptance, RequestAttemptOutcome,
    RequestKind,
};
use cairn_db::storage::requests as store;

use super::declared::{self, Standing};
use super::{filed_sandbox, OperatorAct, ACTOR, KIND};
use crate::node_scratch::NodeScratch;
use crate::operator_requests::registry::{
    ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer,
};
use crate::operator_requests::{self, AcceptedRequestContext};
use crate::orchestrator::landing::request_branch::{discard_request_branch, retire_request_branch};
use crate::orchestrator::landing::transaction::{
    land_request_commit, RequestCheckout, RequestLandingError,
};
use crate::orchestrator::Orchestrator;
use cairn_fleet::execution_lifetime::{GrantMarker, GrantRecord};

const RECOVERY_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) const MAX_LANDS_RUNS: u32 = 3;

pub(crate) struct FencedCommandConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
    running: Arc<Mutex<HashSet<String>>>,
}

pub(crate) fn install(orch: &Orchestrator) -> Result<(), String> {
    let consumer = FencedCommandConsumer::new();
    orch.operator_requests.register(consumer.clone())?;
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(RECOVERY_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(error) = consumer.recover(&orch).await {
                tracing::warn!(%error, "fenced_command reconciliation retained unresolved claims");
            }
        }
    });
    Ok(())
}

fn receipt_id(attempt_id: &str) -> String {
    cairn_common::requests::fenced_command_cell_request_id(attempt_id)
}

fn accepted(acceptance: &RequestAcceptance) -> Result<&FencedCommandAcceptance, String> {
    if acceptance.kind != RequestKind::FencedCommand || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for fenced_command".into());
    }
    let accepted = acceptance
        .fenced_command
        .as_ref()
        .ok_or("fenced_command acceptance has no frozen act and executor witness")?;
    if accepted.act != super::decode_act(acceptance.target.as_deref())? {
        return Err("fenced_command acceptance names an act other than the request's".into());
    }
    Ok(accepted)
}

fn lands(act: &FencedCommandAct) -> bool {
    act.declaration
        .as_ref()
        .is_some_and(|declared| declared.lands.is_some())
}

fn action(act: &FencedCommandAct) -> Option<&DeclaredPublish> {
    act.declaration.as_ref()?.action.as_ref()
}

#[async_trait]
pub(crate) trait ActionEffects: Send + Sync {
    async fn release_commit(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        version: &str,
    ) -> Result<String, String>;
    async fn version_at(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        commit: &str,
    ) -> Result<String, String>;
    async fn dev_version_at(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        commit: &str,
    ) -> Result<String, String>;
    async fn start(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        request: crate::publications::StartRequest,
    ) -> Result<String, String>;
    async fn started_by(
        &self,
        orch: &Orchestrator,
        start_key: &str,
    ) -> Result<Option<String>, String>;
}

pub(crate) fn action_start_key(attempt_id: &str) -> String {
    format!("action:{attempt_id}")
}

struct LiveAction;

#[async_trait]
impl ActionEffects for LiveAction {
    async fn release_commit(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        version: &str,
    ) -> Result<String, String> {
        declared::resolve_release_commit(orch, project_id, version).await
    }

    async fn version_at(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        commit: &str,
    ) -> Result<String, String> {
        declared::version_at(orch, project_id, commit).await
    }

    async fn dev_version_at(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        commit: &str,
    ) -> Result<String, String> {
        declared::dev_version_at(orch, project_id, commit).await
    }

    async fn start(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        request: crate::publications::StartRequest,
    ) -> Result<String, String> {
        operator_requests::chain::start_publication(orch, project_id, request).await
    }

    async fn started_by(
        &self,
        orch: &Orchestrator,
        start_key: &str,
    ) -> Result<Option<String>, String> {
        operator_requests::chain::started_by(orch, start_key).await
    }
}

enum ActionStart {
    Started(String),
    NotStarted(String),
    Unknown(String),
}

pub(crate) async fn perform_action(
    orch: &Orchestrator,
    accepted: &FencedCommandAcceptance,
    attempt_id: &str,
    effects: &dyn ActionEffects,
) -> ConsumerReport {
    let act = &accepted.act;
    let key = action_start_key(attempt_id);
    let mut report = empty_report(attempt_id);
    let start = async {
        let action = action(act).ok_or("the act declares no action")?;
        let (commit, version) = if declared::publishes_dev(action)
            || declared::rehearses_main(action)
        {
            let snapshot = act
                .declaration
                .as_ref()
                .map(|declared| declared.defined_by_commit.clone())
                .ok_or("the act declares no action")?;
            let version = if declared::publishes_dev(action) {
                let derived = effects
                    .dev_version_at(orch, &act.project_id, &snapshot)
                    .await?;
                if let Some(frozen) = action.release_version.as_deref() {
                    if frozen != derived {
                        return Err(format!(
                            "the approved snapshot now derives dev version {derived}, not the {frozen} the card named; nothing was started"
                        ));
                    }
                }
                derived
            } else {
                effects.version_at(orch, &act.project_id, &snapshot).await?
            };
            (snapshot, version)
        } else {
            let commit = effects
                .release_commit(orch, &act.project_id, &action.version)
                .await?;
            (commit, action.version.clone())
        };
        let request = crate::publications::StartRequest {
            kind: Some(action.kind.clone()),
            commit: Some(commit),
            version: Some(version),
            act_id: Some(attempt_id.to_string()),
            trigger: "accepted".into(),
            requested_by: Some("operator".into()),
            rehearsal: action.rehearsal,
            start_key: Some(key.clone()),
            channel: action.channel.clone(),
            ..Default::default()
        };
        effects.start(orch, &act.project_id, request).await
    };
    let started = match effects.started_by(orch, &key).await {
        Err(error) => ActionStart::Unknown(error),
        Ok(Some(uri)) => ActionStart::Started(uri),
        Ok(None) => match start.await {
            Ok(uri) => ActionStart::Started(uri),
            Err(reason) => match effects.started_by(orch, &key).await {
                Ok(Some(uri)) => ActionStart::Started(uri),
                Ok(None) => ActionStart::NotStarted(reason),
                Err(error) => ActionStart::Unknown(format!(
                    "{reason}; whether it started could not be read: {error}"
                )),
            },
        },
    };
    let outcome = match started {
        ActionStart::Started(uri) => {
            report.ran = true;
            report.output = format!("started {uri}");
            RequestAttemptOutcome::Done
        }
        ActionStart::NotStarted(reason) => {
            report.detail = Some(format!("nothing was started: {reason}"));
            RequestAttemptOutcome::Failed
        }
        ActionStart::Unknown(error) => {
            report.detail = Some(format!(
                "could not tell whether the publication started: {error}"
            ));
            RequestAttemptOutcome::Inconclusive
        }
    };
    ConsumerReport {
        outcome,
        document: serde_json::to_value(&report).unwrap_or_default(),
        settled: true,
        built_commit: None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observed {
    Ran {
        exit_code: Option<i32>,
        timed_out: bool,
        output: String,
        duration_ms: Option<u64>,
        device_id: String,
        connection_generation: u64,
        environment: Option<OperatorEnvironment>,
        profile_refusal: Option<Box<ProfileRefusal>>,
        sandbox_denials: Vec<SandboxDenialEvidence>,
        stopped: Option<Box<CommandStop>>,
        teardown: Option<Box<CommandTeardown>>,
        started_at_ms: Option<u64>,
    },
    NotRun(String),
    InputRefused(cairn_common::requests::HeldRunInputFailure, String),
    Started {
        detail: String,
        started_at_ms: u64,
        output: String,
    },
    Unknown(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ActItem {
    exit_code: Option<i32>,
    timed_out: bool,
    output: String,
    environment: Option<OperatorEnvironment>,
    profile_refusal: Option<ProfileRefusal>,
    sandbox_denials: Vec<SandboxDenialEvidence>,
    stopped: Option<CommandStop>,
    teardown: Option<CommandTeardown>,
    started_at_ms: Option<u64>,
}

fn act_item(exit_code: Option<i32>, timed_out: bool, output: &str) -> ActItem {
    match serde_json::from_str::<Vec<ProcessBatchItemOutcome>>(output) {
        Ok(items) if items.len() == 1 => {
            let item = items.into_iter().next().expect("one item");
            ActItem {
                exit_code: item.exit_code,
                timed_out: item.timed_out,
                output: item.body,
                environment: item.operator_environment,
                profile_refusal: item.profile_refusal,
                sandbox_denials: item.sandbox_denials,
                stopped: item.stop,
                teardown: item.teardown,
                started_at_ms: (item.started_at_unix_ms > 0).then_some(item.started_at_unix_ms),
            }
        }
        _ => ActItem {
            exit_code,
            timed_out,
            output: output.to_string(),
            environment: None,
            profile_refusal: None,
            sandbox_denials: Vec::new(),
            stopped: None,
            teardown: None,
            started_at_ms: None,
        },
    }
}

fn observe(outcome: &CellOutcome) -> Observed {
    match outcome {
        CellOutcome::Completed {
            exit_code,
            output,
            timed_out,
            metadata,
            sandbox_denials,
            ..
        } => {
            let item = act_item(*exit_code, *timed_out, output);
            let sandbox_denials = if item.sandbox_denials.is_empty() {
                sandbox_denials.clone()
            } else {
                item.sandbox_denials
            };
            Observed::Ran {
                sandbox_denials,
                exit_code: item.exit_code,
                timed_out: item.timed_out,
                output: item.output,
                duration_ms: metadata.duration_ms,
                device_id: metadata.executor_device_id.clone(),
                connection_generation: metadata.executor_connection_generation,
                environment: item.environment,
                profile_refusal: item.profile_refusal.map(Box::new),
                stopped: item.stopped.map(Box::new),
                teardown: item.teardown.map(Box::new),
                started_at_ms: item.started_at_ms,
            }
        }
        CellOutcome::Unavailable { reason, diagnostic } => unavailable(reason, diagnostic),
        CellOutcome::FailedAfterExecution {
            diagnostic,
            started_at_unix_ms: Some(started_at_ms),
            ..
        } => Observed::Started {
            detail: diagnostic.clone(),
            started_at_ms: *started_at_ms,
            output: String::new(),
        },
        CellOutcome::FailedAfterExecution { diagnostic, .. } => Observed::Unknown(format!(
            "the executor failed after the command started: {diagnostic}"
        )),
        CellOutcome::StorageFailure {
            diagnostic,
            evidence,
            ..
        } => {
            let detail = evidence.as_ref().map_or_else(
                || format!("The cell's storage failed: {diagnostic}."),
                |evidence| evidence.owner_explanation(),
            );
            Observed::Unknown(format!(
                "{detail} The storage report does not verify command exit or effects. Check for partial effects before retrying, and free space on the affected filesystem or reduce or redirect the command's writes."
            ))
        }
        CellOutcome::Cancelled { .. } => {
            Observed::Unknown("the cell was cancelled; the command may have started".into())
        }
    }
}

fn unavailable(reason: &CellUnavailableReason, diagnostic: &str) -> Observed {
    use CellUnavailableReason as Reason;
    match reason {
        Reason::RunnerStopping { .. } => Observed::Unknown(format!(
            "the runner stopped while the act was in flight ({diagnostic}); whether the command ran is established when it restarts"
        )),
        Reason::BuildVolumeLost { path } => Observed::Unknown(format!(
            "the command started, and the build volume at {path} went away while it ran, so the executor stopped it; what it did before then is unknown ({diagnostic})"
        )),
        Reason::ClaimedAttemptSilent {
            executor_name,
            quiet_ms,
            ..
        } => Observed::Unknown(format!(
            "{executor_name} was sent the command and then gave no account of it for {}s, so whether it ran is unknown ({diagnostic})",
            quiet_ms / 1000
        )),
        // WHY: A runner-side deadline or disconnect after grant is not evidence of no start; the fleet waits for the executor's result or loss.
        Reason::HeldScratchInput { failure, blockers } => {
            use cairn_common::executor_protocol::HeldScratchFailure;
            use cairn_common::requests::HeldRunInputFailure as Input;
            let failure = match failure {
                HeldScratchFailure::InUse => Input::ScratchInUse,
                HeldScratchFailure::Missing => Input::ScratchMissing,
                HeldScratchFailure::Changed => Input::ScratchChanged,
                HeldScratchFailure::Temporary if !blockers.is_empty() => Input::ScratchBlocked,
                HeldScratchFailure::Temporary => Input::TemporarySyncFailure,
            };
            Observed::InputRefused(failure, diagnostic.into())
        }
        Reason::Deadline { .. }
        | Reason::Provisioning
        | Reason::Checkout
        | Reason::Spawn
        | Reason::RunnerContext
        | Reason::Preparation
        | Reason::PreparationCommandNotFound { .. }
        | Reason::SlotUnhealthy
        | Reason::ExecutorUnavailable
        | Reason::NoMatchingExecutor { .. }
        | Reason::AdmissionRejected { .. }
        | Reason::ObjectInfrastructure(_)
        | Reason::HomeCannotPlace { .. }
        | Reason::BuildVolumeAbsent { .. }
        | Reason::ResidencySuperseded => Observed::NotRun(format!("{reason:?}: {diagnostic}")),
    }
}

fn observe_with_held_inputs(outcome: &CellOutcome, held: bool) -> Observed {
    if let CellOutcome::Unavailable {
        reason: CellUnavailableReason::Checkout,
        diagnostic,
        ..
    } = outcome
    {
        if held {
            return Observed::InputRefused(
                cairn_common::requests::HeldRunInputFailure::CommitUnavailable,
                diagnostic.clone(),
            );
        }
    }
    observe(outcome)
}

fn with_relayed_output(orch: &Orchestrator, attempt_id: &str, mut observed: Observed) -> Observed {
    if let Observed::Started { output, .. } = &mut observed {
        *output = orch
            .fleet
            .operator_act_output(attempt_id)
            .unwrap_or_default();
    }
    observed
}

pub(crate) const STORED_OUTPUT_BYTES: usize = 256 * 1024;
const STORED_OUTPUT_HEAD_BYTES: usize = 16 * 1024;

const REFUSED_OUTPUT_BYTES: usize = 16 * 1024;
const REFUSED_OUTPUT_HEAD_BYTES: usize = 4 * 1024;

fn stored_output(output: &str) -> String {
    head_and_tail(output, STORED_OUTPUT_BYTES, STORED_OUTPUT_HEAD_BYTES)
}

fn head_and_tail(output: &str, cap: usize, head: usize) -> String {
    if output.len() <= cap {
        return output.to_string();
    }
    let mut head_end = head;
    while !output.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let head_end = output[..head_end].rfind('\n').map_or(head_end, |i| i + 1);
    let mut tail_start = output.len() - (cap - head);
    while !output.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    if let Some(newline) = output[tail_start..].find('\n') {
        tail_start += newline + 1;
    }
    format!(
        "{}[{} bytes omitted]\n{}",
        &output[..head_end],
        tail_start - head_end,
        &output[tail_start..]
    )
}

fn empty_report(attempt_id: &str) -> FencedCommandReport {
    FencedCommandReport {
        ran: false,
        not_run_reason: None,
        exit_code: None,
        timed_out: false,
        duration_ms: None,
        output: String::new(),
        output_bytes: None,
        environment: None,
        sandbox: None,
        executor: None,
        cell_request_id: receipt_id(attempt_id),
        cell_attempt_id: attempt_id.to_string(),
        detail: None,
        landed_commit: None,
        sealed_commit: None,
        base: None,
        sandbox_refusal: None,
        sandbox_denials: Vec::new(),
        stopped: None,
        teardown: None,
        started_at_ms: None,
    }
}

fn apply_observed(
    report: &mut FencedCommandReport,
    observed: Observed,
    accepted: &FencedCommandAcceptance,
    name: &str,
    sandbox: ProcessSandboxMode,
    notes: &mut Vec<String>,
) -> RequestAttemptOutcome {
    match observed {
        Observed::Ran {
            exit_code,
            timed_out,
            output,
            duration_ms,
            device_id,
            connection_generation,
            environment,
            profile_refusal: _,
            sandbox_denials,
            stopped,
            teardown,
            started_at_ms,
        } => {
            report.started_at_ms = started_at_ms;
            report.sandbox_denials = sandbox_denials;
            let retargeted = !device_id.is_empty() && device_id != accepted.act.device_id;
            if retargeted {
                notes.push(format!(
                    "the command ran on device {device_id}, not the accepted {}",
                    accepted.act.device_id
                ));
            }
            if connection_generation != accepted.witness.connection_generation {
                notes.push(format!(
                    "{name} reconnected between acceptance and the run (connection generation {} to {connection_generation})",
                    accepted.witness.connection_generation
                ));
            }
            report.ran = true;
            report.exit_code = exit_code;
            report.timed_out = timed_out;
            report.duration_ms = duration_ms;
            report.output = stored_output(&output);
            report.output_bytes = Some(output.len() as u64);
            report.environment = environment;
            report.sandbox = Some(sandbox);
            report.executor = Some(FencedCommandExecutorReport {
                executor_id: accepted.act.executor_id.clone(),
                device_id: if device_id.is_empty() {
                    accepted.act.device_id.clone()
                } else {
                    device_id
                },
                name: name.to_string(),
                executor_build_id: accepted.witness.executor_build_id.clone(),
                connection_generation,
                hostname: None,
            });
            let stopped_by_cairn = stopped.as_deref().is_some_and(CommandStop::is_cairns_own);
            report.stopped = stopped.map(|stop| *stop);
            report.teardown = teardown.map(|teardown| *teardown);
            if retargeted || stopped_by_cairn {
                RequestAttemptOutcome::Inconclusive
            } else {
                RequestAttemptOutcome::Done
            }
        }
        Observed::InputRefused(reason, detail) => {
            report.not_run_reason = Some(reason);
            use cairn_common::requests::HeldRunInputFailure as Failure;
            notes.push(match reason {
                Failure::ScratchInUse => format!("scratch contention on {name}: {detail}"),
                Failure::ScratchBlocked => format!("nothing ran on {name}: {detail}"),
                _ => format!("nothing ran: {detail}"),
            });
            RequestAttemptOutcome::Failed
        }
        Observed::NotRun(detail) => {
            notes.push(format!("nothing ran: {detail}"));
            RequestAttemptOutcome::Failed
        }
        Observed::Started {
            detail,
            started_at_ms,
            output,
        } => {
            report.ran = true;
            report.started_at_ms = Some(started_at_ms);
            report.sandbox = Some(sandbox);
            report.output = stored_output(&output);
            report.output_bytes = Some(output.len() as u64);
            notes.push(detail);
            RequestAttemptOutcome::Inconclusive
        }
        Observed::Unknown(detail) => {
            notes.push(detail);
            RequestAttemptOutcome::Inconclusive
        }
    }
}

fn document(report: &FencedCommandReport, notes: Vec<String>) -> serde_json::Value {
    let mut report = report.clone();
    report.detail = (!notes.is_empty()).then(|| notes.join("; "));
    serde_json::to_value(&report).unwrap_or_default()
}

fn report_for(
    observed: Observed,
    accepted: &FencedCommandAcceptance,
    name: &str,
    attempt_id: &str,
    scratch_note: Option<String>,
) -> ConsumerReport {
    let mut report = empty_report(attempt_id);
    let mut notes = Vec::new();
    let sandbox = filed_sandbox(&accepted.act);
    let outcome = apply_observed(&mut report, observed, accepted, name, sandbox, &mut notes);
    notes.extend(scratch_note);
    ConsumerReport {
        outcome,
        document: document(&report, notes),
        settled: true,
        built_commit: None,
    }
}

fn record_recovery_error(
    first_error: &mut Option<String>,
    attempt_id: &str,
    stage: &str,
    error: impl std::fmt::Display,
) {
    let error = operator_requests::scrub_text(error.to_string());
    tracing::warn!(attempt = %attempt_id, stage, %error, "fenced_command recovery failed");
    first_error.get_or_insert_with(|| format!("attempt {attempt_id}: {error}"));
}

pub(in crate::operator_requests) async fn settle_raw_report(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    report: ConsumerReport,
) -> Result<(), String> {
    let attempt_id = &context.acceptance().attempt_id;
    let receipt = receipt_id(attempt_id);
    let evidence = serde_json::from_value::<FencedCommandReport>(report.document.clone()).ok();
    let verified = match context.prepare_report(orch, report).await {
        Ok(verified) => verified,
        Err(_) => {
            let reason = "The executor report did not pass validation";
            tracing::warn!(attempt = %attempt_id, reason, "settling fenced_command as inconclusive");
            let mut fallback = empty_report(attempt_id);
            if let Some(evidence) = evidence.filter(|evidence| {
                evidence.cell_request_id == receipt && evidence.cell_attempt_id == *attempt_id
            }) {
                fallback.ran = evidence.ran;
                fallback.output = evidence.output;
                fallback.output_bytes = evidence.output_bytes;
                if evidence.ran {
                    fallback.stopped = evidence.stopped;
                    fallback.teardown = evidence.teardown;
                    fallback.duration_ms = evidence.duration_ms;
                    fallback.started_at_ms = evidence.started_at_ms;
                    fallback.exit_code = evidence.exit_code;
                    fallback.timed_out = evidence.timed_out;
                }
            }
            context
                .prepare_report(
                    orch,
                    ConsumerReport {
                        outcome: RequestAttemptOutcome::Inconclusive,
                        document: document(&fallback, vec![reason.into()]),
                        settled: true,
                        built_commit: None,
                    },
                )
                .await?
        }
    };
    context.persist_report(orch, &receipt, verified).await
}

fn lost_report(accepted: &FencedCommandAcceptance, attempt_id: &str) -> ConsumerReport {
    report_for(
        Observed::Unknown(
            "Cairn lost track of this act (the runner stopped while it was in flight), so whether the command ran is unknown".into(),
        ),
        accepted,
        &accepted.act.executor_id,
        attempt_id,
        None,
    )
}

fn inconclusive_report(
    accepted: &FencedCommandAcceptance,
    name: &str,
    attempt_id: &str,
    detail: String,
    output: String,
) -> ConsumerReport {
    let mut report = report_for(Observed::Unknown(detail), accepted, name, attempt_id, None);
    let output = act_item(None, false, &output).output;
    report.document["output"] = serde_json::Value::String(stored_output(&output));
    report.document["outputBytes"] = serde_json::json!(output.len());
    report
}

const UNSYNCED_NAMED: usize = 8;

fn unsynced_note(report: &ScratchSyncReport) -> Option<String> {
    let present = &report.unsynced_at_start;
    if present.is_empty() {
        return None;
    }
    let mut named = present
        .iter()
        .take(UNSYNCED_NAMED)
        .map(|path| format!("`{path}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if present.len() > UNSYNCED_NAMED {
        named.push_str(&format!(" and {} more", present.len() - UNSYNCED_NAMED));
    }
    Some(format!(
        "$TMPDIR also held entries Cairn never syncs when the command started, which it could read and the accepted scratch head does not cover: {named}"
    ))
}

async fn settle_scratch(
    orch: &Orchestrator,
    scratch: &NodeScratch,
    report: &ScratchSyncReport,
    executor_id: &str,
) -> Option<String> {
    let settled = crate::node_scratch::report::settle(orch, scratch, report, executor_id).await;
    after_unsynced_note(report, settled)
}

fn after_unsynced_note(report: &ScratchSyncReport, settled: Option<String>) -> Option<String> {
    let notes: Vec<String> = unsynced_note(report).into_iter().chain(settled).collect();
    (!notes.is_empty()).then(|| notes.join("\n"))
}

async fn recovered_run(
    orch: &Orchestrator,
    accepted: &FencedCommandAcceptance,
    attempt_id: &str,
    outcome: &CellOutcome,
) -> ActRun {
    let inputs = cairn_db::storage::requests::held_run_inputs(&orch.db.local, attempt_id)
        .await
        .map_err(|error| error.to_string());
    let held = matches!(&inputs, Ok(Some(_)));
    let scratch_origin = async {
        if let Some(inputs) = inputs? {
            return match inputs.scratch {
                Some(scratch) => crate::node_scratch::owner::load(&orch.db.local, &scratch.id)
                    .await
                    .map_err(|error| error.to_string()),
                None => Ok(None),
            };
        }
        if super::super::resolution::filing_issue(
            orch,
            RequestKind::FencedCommand,
            Some(&super::encode_act(&accepted.act)?),
        )
        .await?
        .is_some()
        {
            return Ok(None);
        }
        super::node_scratch_now(orch, &accepted.act).await
    };
    let scratch_note = match outcome {
        CellOutcome::Completed {
            node_scratch: Some(report),
            metadata,
            ..
        } if crate::node_scratch::report::is_unconfirmed(report) => after_unsynced_note(
            report,
            Some(crate::node_scratch::report::unconfirmed_note(
                orch,
                &metadata.executor_id,
            )),
        ),
        CellOutcome::Completed {
            node_scratch: Some(report),
            metadata,
            ..
        } => match scratch_origin.await {
            Ok(Some(scratch)) => {
                settle_scratch(orch, &scratch, report, &metadata.executor_id).await
            }
            Ok(None) => after_unsynced_note(
                report,
                Some("the recovered scratch report has no remaining node scratch owner".into()),
            ),
            Err(error) => after_unsynced_note(
                report,
                Some(format!(
                    "the recovered scratch report could not be reconciled: {error}"
                )),
            ),
        },
        _ => None,
    };
    ActRun {
        observed: with_relayed_output(orch, attempt_id, observe_with_held_inputs(outcome, held)),
        scratch_note,
        scratch_after: Ok(None),
    }
}

#[derive(Debug)]
pub(in crate::operator_requests) enum ScratchRefusal {
    Held(cairn_common::requests::HeldRunInputFailure, String),
    Unheld(String),
}

impl From<ScratchRefusal> for Observed {
    fn from(refusal: ScratchRefusal) -> Self {
        match refusal {
            ScratchRefusal::Held(failure, detail) => Self::InputRefused(failure, detail),
            ScratchRefusal::Unheld(detail) => Self::NotRun(detail),
        }
    }
}

pub(in crate::operator_requests) async fn node_scratch(
    orch: &Orchestrator,
    accepted: &FencedCommandAcceptance,
    attempt_id: &str,
) -> Result<Option<(NodeScratch, NodeScratchGrant)>, ScratchRefusal> {
    use cairn_common::requests::HeldRunInputFailure as Failure;
    let held = cairn_db::storage::requests::held_run_inputs(&orch.db.local, attempt_id)
        .await
        .map_err(|error| ScratchRefusal::Held(Failure::TemporarySyncFailure, error.to_string()))?;
    let strict = held.is_some();
    let scratch = if let Some(held) = held {
        let Some(expected) = held.scratch else {
            return Ok(None);
        };
        let scratch = crate::node_scratch::owner::load(&orch.db.local, &expected.id)
            .await
            .map_err(|error| {
                ScratchRefusal::Held(Failure::TemporarySyncFailure, error.to_string())
            })?
            .filter(|scratch| scratch.closed_at.is_none())
            .ok_or_else(|| {
                ScratchRefusal::Held(
                    Failure::ScratchMissing,
                    "the accepted scratch no longer exists".into(),
                )
            })?;
        if !scratch.matches_head(expected.head.as_deref()) || scratch.head_seq != expected.sequence
        {
            return Err(ScratchRefusal::Held(
                Failure::ScratchChanged,
                super::SCRATCH_MOVED.into(),
            ));
        }
        Some(scratch)
    } else {
        let scratch = super::node_scratch_now(orch, &accepted.act)
            .await
            .map_err(ScratchRefusal::Unheld)?;
        if !super::scratch_matches(scratch.as_ref(), accepted.scratch_head.as_deref()) {
            return Err(ScratchRefusal::Unheld(super::SCRATCH_MOVED.into()));
        }
        scratch
    };
    let Some(scratch) = scratch else {
        return Ok(None);
    };
    crate::node_scratch::lifecycle::ensure_subscribed(orch);
    let ceiling = crate::node_scratch::owner::ceiling_bytes(orch, &scratch.project_id).await;
    let mut grant = scratch.grant(ceiling);
    grant.require_exact_head = strict;
    Ok(Some((scratch, grant)))
}

pub struct CommandRun {
    pub observed: Observed,
    pub request: CellRequest,
    pub delta: Option<crate::fleet::MutationDelta>,
}

impl CommandRun {
    fn from_cell(request: CellRequest, outcome: &CellOutcome) -> Self {
        let delta = match outcome {
            CellOutcome::Completed {
                mutation_delta: Some(delta),
                ..
            } => Some((**delta).clone()),
            _ => None,
        };
        Self {
            observed: observe(outcome),
            request,
            delta,
        }
    }
}

#[async_trait]
pub trait LandsRunner: Send + Sync {
    async fn run(&self, orch: &Orchestrator, base: &str) -> CommandRun;
    async fn recheck(&self, orch: &Orchestrator) -> Result<(), String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandsEnd {
    Landed {
        commit: String,
        sealed: Option<String>,
        base: Option<String>,
    },
    Failed(String),
    Inconclusive(String),
    LeftClaimed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandsOutcome {
    pub observed: Option<Observed>,
    pub runs: u32,
    pub end: LandsEnd,
    pub notes: Vec<String>,
}

pub async fn perform_lands(
    orch: &Orchestrator,
    attempt_id: &str,
    act: &FencedCommandAct,
    runner: &dyn LandsRunner,
) -> LandsOutcome {
    let mut outcome = LandsOutcome {
        observed: None,
        runs: 0,
        end: LandsEnd::Failed(String::new()),
        notes: Vec::new(),
    };
    outcome.end = lands_loop(orch, attempt_id, act, runner, &mut outcome).await;
    outcome
}

fn unclean(observed: &Observed, accepted_device: &str) -> Option<LandsEnd> {
    match observed {
        Observed::Ran { device_id, .. }
            if !device_id.is_empty() && device_id != accepted_device =>
        {
            Some(LandsEnd::Inconclusive(format!(
                "the command ran on device {device_id}, not the accepted {accepted_device}; nothing lands"
            )))
        }
        Observed::Ran {
            stopped: Some(stop),
            ..
        } if stop.is_cairns_own() => Some(LandsEnd::Failed(format!(
            "Cairn stopped the command ({}); nothing lands",
            stop.describe()
        ))),
        Observed::Ran {
            exit_code: Some(0),
            timed_out: false,
            ..
        } => None,
        Observed::Ran {
            timed_out: true, ..
        } => Some(LandsEnd::Failed(
            "the command timed out; nothing lands".into(),
        )),
        Observed::Ran { exit_code, .. } => Some(LandsEnd::Failed(format!(
            "the command exited {}; nothing lands",
            exit_code.map_or("without a code".to_string(), |code| code.to_string())
        ))),
        Observed::NotRun(detail) | Observed::InputRefused(_, detail) => {
            Some(LandsEnd::Failed(format!("nothing ran: {detail}")))
        }
        Observed::Unknown(detail) | Observed::Started { detail, .. } => {
            Some(LandsEnd::Inconclusive(detail.clone()))
        }
    }
}

async fn discarded(
    orch: &Orchestrator,
    act: &FencedCommandAct,
    branch: &str,
    sealed: &str,
    end: LandsEnd,
) -> LandsEnd {
    match discard_request_branch(orch, &act.project_id, branch, sealed).await {
        Ok(()) => end,
        Err(error) => LandsEnd::LeftClaimed(format!(
            "{end:?}, and the sealed branch {branch} was kept ({error}), so recovery settles this attempt"
        )),
    }
}

async fn lands_loop(
    orch: &Orchestrator,
    attempt_id: &str,
    act: &FencedCommandAct,
    runner: &dyn LandsRunner,
    outcome: &mut LandsOutcome,
) -> LandsEnd {
    let Some((declared, lands)) = act
        .declaration
        .as_ref()
        .and_then(|declared| Some((declared, declared.lands.as_ref()?)))
    else {
        return LandsEnd::Failed("the act is not a declared command that lands".into());
    };
    let act_sha = match declared::act_sha(act) {
        Ok(sha) => sha,
        Err(error) => return LandsEnd::Failed(error),
    };
    let branch = cairn_core_base::jj::request_branch(attempt_id);
    let message = declared::sealed_message(&lands.message, &act_sha, attempt_id);
    let paths = lands.paths.clone();
    let admits = move |path: &str| crate::orchestrator::landing::path_matches(&paths, path);
    let mut moved = String::new();
    while outcome.runs < MAX_LANDS_RUNS {
        let tip = match declared::recheck(orch, act, declared).await {
            Ok(Standing::Adopted(commit)) => {
                outcome.notes.push(format!(
                    "{commit} on the default branch is this act's commit, so it was adopted and the command did not run again"
                ));
                return LandsEnd::Landed {
                    commit,
                    sealed: None,
                    base: None,
                };
            }
            Ok(Standing::Current(tip)) => tip,
            Err(error) => return LandsEnd::Failed(error),
        };
        outcome.runs += 1;
        let run = runner.run(orch, &tip.tip).await;
        outcome.observed = Some(run.observed.clone());
        if let Some(end) = unclean(&run.observed, &act.device_id) {
            return end;
        }
        let Some(delta) = run.delta else {
            return LandsEnd::Failed(
                "the command changed no tracked file, so there is nothing to land".into(),
            );
        };
        if delta.base_commit != tip.tip {
            return LandsEnd::Failed(format!(
                "the command ran at {}, not the default branch's tip {}; nothing lands",
                delta.base_commit, tip.tip
            ));
        }
        let sealed = match crate::runs::publication::seal_request_delta(
            orch,
            &tip.store,
            &run.request,
            &delta,
            &branch,
            &message,
            &admits,
        )
        .await
        {
            Ok(sealed) => sealed,
            Err(crate::runs::publication::SealRefusal::BaseMoved(why)) => {
                moved = why;
                continue;
            }
            Err(error) => return LandsEnd::Failed(format!("nothing was sealed: {error}")),
        };
        let refusal =
            match declared::sealed_reads_resolved(orch, &tip.store, &sealed.commit, declared) {
                Err(error) => Some(error),
                Ok(()) => runner.recheck(orch).await.err(),
            };
        if let Some(refusal) = refusal {
            return discarded(
                orch,
                act,
                &branch,
                &sealed.commit,
                LandsEnd::Failed(refusal),
            )
            .await;
        }
        match land_request_commit(
            orch,
            &act.project_id,
            attempt_id,
            &branch,
            &lands.message,
            RequestCheckout::WholeCheckoutClean,
        )
        .await
        {
            Ok(landing) => {
                if let Err(error) = retire_request_branch(
                    orch,
                    &act.project_id,
                    &branch,
                    &tip.branch,
                    &landing.landed_commit,
                )
                .await
                {
                    outcome.notes.push(format!(
                        "the landed request branch was not retired: {error}"
                    ));
                }
                return LandsEnd::Landed {
                    commit: landing.landed_commit,
                    sealed: Some(sealed.commit),
                    base: Some(sealed.base),
                };
            }
            Err(RequestLandingError::BaseMoved(why)) => {
                if let LandsEnd::LeftClaimed(kept) = discarded(
                    orch,
                    act,
                    &branch,
                    &sealed.commit,
                    LandsEnd::Failed(String::new()),
                )
                .await
                {
                    return LandsEnd::LeftClaimed(kept);
                }
                moved = why;
            }
            Err(RequestLandingError::PolicyRefused(why) | RequestLandingError::Failed(why)) => {
                if let Ok(Standing::Adopted(commit)) = declared::recheck(orch, act, declared).await
                {
                    return LandsEnd::Landed {
                        commit,
                        sealed: Some(sealed.commit),
                        base: Some(sealed.base),
                    };
                }
                if publication_pending(orch, &act.project_id, attempt_id).await {
                    return LandsEnd::LeftClaimed(format!(
                        "{why}; the landing's publication is unsettled, so landing recovery settles it first"
                    ));
                }
                return discarded(orch, act, &branch, &sealed.commit, LandsEnd::Failed(why)).await;
            }
        }
    }
    LandsEnd::Failed(format!(
        "main kept moving under this command ({MAX_LANDS_RUNS} runs, the last refused because {moved}); a `lands` command must finish faster than main moves"
    ))
}

// WHY: An unreadable landing journal counts as pending. Discarding the sealed branch before recovery could lose a publication that landed.
async fn publication_pending(orch: &Orchestrator, project_id: &str, attempt_id: &str) -> bool {
    let db = match cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await {
        Ok(db) => db,
        Err(_) => return true,
    };
    crate::merge_requests::landing_journal::request_publication_pending(&db, attempt_id)
        .await
        .unwrap_or(true)
}

fn lands_report(
    outcome: &LandsOutcome,
    accepted: &FencedCommandAcceptance,
    name: &str,
    attempt_id: &str,
) -> Option<ConsumerReport> {
    let mut report = empty_report(attempt_id);
    let mut notes = Vec::new();
    if let Some(observed) = &outcome.observed {
        apply_observed(
            &mut report,
            observed.clone(),
            accepted,
            name,
            filed_sandbox(&accepted.act),
            &mut notes,
        );
    }
    if outcome.runs > 1 {
        notes.push(format!(
            "the default branch moved under the command, so it ran {} times",
            outcome.runs
        ));
    }
    notes.extend(outcome.notes.iter().cloned());
    let (result, built_commit) = match &outcome.end {
        LandsEnd::LeftClaimed(_) => return None,
        LandsEnd::Landed {
            commit,
            sealed,
            base,
        } => {
            report.landed_commit = Some(commit.clone());
            report.sealed_commit = sealed.clone();
            report.base = base.clone();
            (RequestAttemptOutcome::Done, Some(commit.clone()))
        }
        LandsEnd::Failed(why) => {
            notes.push(why.clone());
            (RequestAttemptOutcome::Failed, None)
        }
        LandsEnd::Inconclusive(why) => {
            notes.push(why.clone());
            (RequestAttemptOutcome::Inconclusive, None)
        }
    };
    Some(ConsumerReport {
        outcome: result,
        document: document(&report, notes),
        settled: true,
        built_commit,
    })
}

struct FleetLands {
    act: FencedCommandAct,
    repository: String,
    attempt_id: String,
    context: AcceptedRequestContext,
    runs: AtomicU32,
}

#[async_trait]
impl LandsRunner for FleetLands {
    async fn run(&self, orch: &Orchestrator, base: &str) -> CommandRun {
        let run = self.runs.fetch_add(1, Ordering::Relaxed) + 1;
        let cell_attempt_id = if run == 1 {
            self.attempt_id.clone()
        } else {
            format!("{}-run{run}", self.attempt_id)
        };
        let act = OperatorAct {
            act: self.act.clone(),
            repository: self.repository.clone(),
            cell_request_id: receipt_id(&self.attempt_id),
            cell_attempt_id,
            node_scratch: None,
            base_commit: base.to_string(),
            mutation_policy: MutationPolicy::AllowDelta,
            sandbox: filed_sandbox(&self.act),
            grant_record: if run == 1 {
                GrantRecord::RecordBeforeSend(GrantMarker {
                    attempt_id: self.attempt_id.clone(),
                    claim_id: self.context.claim_id().to_string(),
                })
            } else {
                GrantRecord::AlreadyGranted
            },
        };
        let (request, outcome) = orch.fleet.submit_operator_act(orch, &act).await;
        CommandRun::from_cell(request, &outcome)
    }

    async fn recheck(&self, orch: &Orchestrator) -> Result<(), String> {
        self.context.recheck(orch).await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActRun {
    pub(crate) observed: Observed,
    pub(crate) scratch_note: Option<String>,
    pub(crate) scratch_after: Result<Option<ScratchAfterRun>, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScratchAfterRun {
    scratch_id: String,
    identity: Option<String>,
    sequence: Option<u64>,
}

impl ScratchAfterRun {
    fn unchanged(scratch: &NodeScratch) -> Self {
        Self {
            scratch_id: scratch.id.clone(),
            identity: scratch.head_identity().map(str::to_owned),
            sequence: Some(scratch.head_seq),
        }
    }
}

#[async_trait]
pub(crate) trait ActRunner: Send + Sync {
    async fn run(&self, sandbox: ProcessSandboxMode, cell_attempt_id: &str) -> ActRun;
    async fn recheck_for_rerun(
        &self,
        scratch_after: Option<&ScratchAfterRun>,
    ) -> Result<(), String>;
    async fn report(&self, report: ConsumerReport);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawOutcome {
    pub(crate) first: ActRun,
    pub(crate) rerun: Option<ActRun>,
    pub(crate) notes: Vec<String>,
}

pub(crate) fn rerun_cell_attempt_id(attempt_id: &str) -> String {
    format!("{attempt_id}-unsandboxed")
}

fn rerun_refusal(
    sandbox: ProcessSandboxMode,
    command: &str,
    observed: &Observed,
) -> Result<ProfileRefusal, Option<String>> {
    let Observed::Ran {
        exit_code,
        timed_out,
        profile_refusal: Some(refusal),
        ..
    } = observed
    else {
        return Err(None);
    };
    if sandbox != ProcessSandboxMode::CredentialFloor {
        return Err(None);
    }
    let line = &refusal.line;
    // WHY: an older executor reports a refusal phrase quoted anywhere in a line.
    if cairn_sandbox::recognize_refusal(command, *exit_code, line).is_none() {
        return Err(None);
    }
    match (exit_code, timed_out) {
        (_, true) => Err(Some(format!(
            "the output contains a sandbox refusal (`{line}`) but the command timed out, so it was not rerun; file it again with `sandbox:\"none\"` to run it with no sandbox"
        ))),
        (Some(0), false) => Err(Some(format!(
            "the output contains a sandbox refusal (`{line}`) but the command exited 0, so it was not rerun; file it again with `sandbox:\"none\"` if that part mattered"
        ))),
        (Some(_), false) => Ok((**refusal).clone()),
        (None, false) => Err(None),
    }
}

pub(crate) async fn perform_raw(
    accepted: &FencedCommandAcceptance,
    name: &str,
    attempt_id: &str,
    runner: &dyn ActRunner,
) {
    let filed = filed_sandbox(&accepted.act);
    let first = runner.run(filed, attempt_id).await;
    let mut outcome = RawOutcome {
        first,
        rerun: None,
        notes: Vec::new(),
    };
    match rerun_refusal(filed, &accepted.act.command, &outcome.first.observed) {
        Err(note) => outcome.notes.extend(note),
        Ok(refusal) => {
            let not_rerun = |why: String| {
                format!(
                    "the sandbox refused the first run (`{}`), and Cairn did not run it again with no sandbox: {why}",
                    refusal.line
                )
            };
            let standing = match &outcome.first.scratch_after {
                Ok(head) => runner.recheck_for_rerun(head.as_ref()).await,
                Err(why) => Err(why.clone()),
            };
            match standing {
                Ok(()) => {
                    let rerun = runner
                        .run(
                            ProcessSandboxMode::OperatorUnsandboxed,
                            &rerun_cell_attempt_id(attempt_id),
                        )
                        .await;
                    outcome.rerun = Some(rerun);
                }
                Err(why) => outcome.notes.push(not_rerun(why)),
            }
        }
    }
    runner
        .report(raw_report(outcome, accepted, name, attempt_id))
        .await;
}

fn refused_attempt(first: &ActRun, attempt_id: &str) -> Option<FencedCommandRefusedAttempt> {
    let Observed::Ran {
        exit_code,
        timed_out,
        output,
        duration_ms,
        profile_refusal: Some(refusal),
        sandbox_denials,
        ..
    } = &first.observed
    else {
        return None;
    };
    Some(FencedCommandRefusedAttempt {
        sandbox: ProcessSandboxMode::CredentialFloor,
        exit_code: *exit_code,
        timed_out: *timed_out,
        refusal: (**refusal).clone(),
        duration_ms: *duration_ms,
        output: head_and_tail(output, REFUSED_OUTPUT_BYTES, REFUSED_OUTPUT_HEAD_BYTES),
        output_bytes: Some(output.len() as u64),
        cell_attempt_id: attempt_id.to_string(),
        sandbox_denials: sandbox_denials.clone(),
    })
}

fn raw_report(
    outcome: RawOutcome,
    accepted: &FencedCommandAcceptance,
    name: &str,
    attempt_id: &str,
) -> ConsumerReport {
    let filed = filed_sandbox(&accepted.act);
    let mut report = empty_report(attempt_id);
    let mut notes = Vec::new();
    let RawOutcome {
        first,
        rerun,
        notes: sequence_notes,
    } = outcome;
    let refused = refused_attempt(&first, attempt_id);
    let first_started = match &first.observed {
        Observed::Ran { started_at_ms, .. } => *started_at_ms,
        Observed::Started { started_at_ms, .. } => Some(*started_at_ms),
        _ => None,
    };
    let result = match rerun {
        None => {
            let result = apply_observed(
                &mut report,
                first.observed,
                accepted,
                name,
                filed,
                &mut notes,
            );
            notes.extend(first.scratch_note);
            result
        }
        Some(rerun) => match rerun.observed {
            ran @ Observed::Ran { .. } => {
                let result = apply_observed(
                    &mut report,
                    ran,
                    accepted,
                    name,
                    ProcessSandboxMode::OperatorUnsandboxed,
                    &mut notes,
                );
                report.cell_attempt_id = rerun_cell_attempt_id(attempt_id);
                report.sandbox_refusal = refused;
                notes.extend(first.scratch_note);
                notes.extend(rerun.scratch_note);
                result
            }
            Observed::NotRun(detail) | Observed::InputRefused(_, detail) => {
                let result = apply_observed(
                    &mut report,
                    first.observed,
                    accepted,
                    name,
                    filed,
                    &mut notes,
                );
                notes.extend(first.scratch_note);
                notes.push(format!(
                    "the sandbox refused it, and Cairn's rerun with no sandbox did not start: {detail}"
                ));
                result
            }
            Observed::Unknown(detail) | Observed::Started { detail, .. } => {
                apply_observed(
                    &mut report,
                    first.observed,
                    accepted,
                    name,
                    filed,
                    &mut notes,
                );
                notes.extend(first.scratch_note);
                notes.push(format!(
                    "the sandbox refused it, and Cairn ran it again with no sandbox, but {detail}"
                ));
                RequestAttemptOutcome::Inconclusive
            }
        },
    };
    notes.extend(sequence_notes);
    if first_started.is_some() {
        report.started_at_ms = first_started;
    }
    ConsumerReport {
        outcome: result,
        document: document(&report, notes),
        settled: true,
        built_commit: None,
    }
}

async fn with_not_started_watch<F: std::future::Future>(
    orch: &Orchestrator,
    acceptance: &cairn_common::requests::RequestAcceptance,
    attempt: F,
) -> F::Output {
    tokio::pin!(attempt);
    let Some(request_id) = acceptance.request_ids.first() else {
        return attempt.await;
    };
    let watch = crate::operator_requests::not_started::watch(
        orch,
        request_id,
        &acceptance.attempt_id,
        acceptance.accepted_at,
    );
    tokio::pin!(watch);
    tokio::select! {
        biased;
        done = &mut attempt => done,
        () = &mut watch => attempt.await,
    }
}

struct FleetAct {
    orch: Orchestrator,
    accepted: FencedCommandAcceptance,
    repository: String,
    attempt_id: String,
    context: AcceptedRequestContext,
    held_inputs: bool,
    scratch: tokio::sync::Mutex<Option<(NodeScratch, NodeScratchGrant)>>,
}

#[async_trait]
impl ActRunner for FleetAct {
    async fn run(&self, sandbox: ProcessSandboxMode, cell_attempt_id: &str) -> ActRun {
        let orch = &self.orch;
        let scratch = self.scratch.lock().await.clone();
        let act = OperatorAct {
            act: self.accepted.act.clone(),
            repository: self.repository.clone(),
            cell_request_id: receipt_id(&self.attempt_id),
            cell_attempt_id: cell_attempt_id.to_string(),
            node_scratch: scratch.as_ref().map(|(_, grant)| grant.clone()),
            base_commit: self.accepted.act.commit.clone(),
            mutation_policy: MutationPolicy::PureVerdict,
            sandbox,
            grant_record: if cell_attempt_id == self.attempt_id {
                GrantRecord::RecordBeforeSend(GrantMarker {
                    attempt_id: self.attempt_id.clone(),
                    claim_id: self.context.claim_id().to_string(),
                })
            } else {
                GrantRecord::AlreadyGranted
            },
        };
        let (_, outcome) = orch.fleet.submit_operator_act(orch, &act).await;
        let (scratch_note, scratch_after) = match (&scratch, &outcome) {
            (
                Some((scratch, _)),
                CellOutcome::Completed {
                    node_scratch: Some(report),
                    metadata,
                    ..
                },
            ) => {
                let note = settle_scratch(orch, scratch, report, &metadata.executor_id).await;
                let after = match report.write_back.as_ref().map(|write| &write.outcome) {
                    None => Ok(Some(ScratchAfterRun::unchanged(scratch))),
                    Some(ScratchWriteBackOutcome::Applied { head, .. }) => {
                        Ok(Some(ScratchAfterRun {
                            scratch_id: scratch.id.clone(),
                            identity: Some(head.clone()),
                            sequence: report.applied_head_seq,
                        }))
                    }
                    Some(_) => Err("the first run's $TMPDIR write-back did not apply".to_string()),
                };
                (note, after)
            }
            (Some((scratch, _)), _) => (None, Ok(Some(ScratchAfterRun::unchanged(scratch)))),
            (None, _) => (None, Ok(None)),
        };
        ActRun {
            observed: with_relayed_output(
                orch,
                &self.attempt_id,
                observe_with_held_inputs(&outcome, self.held_inputs),
            ),
            scratch_note,
            scratch_after,
        }
    }

    async fn recheck_for_rerun(
        &self,
        scratch_after: Option<&ScratchAfterRun>,
    ) -> Result<(), String> {
        let orch = &self.orch;
        let act = &self.accepted.act;
        self.context.recheck_claim(orch).await?;
        let floor = super::executor_floor(orch, &act.executor_id)?;
        super::check_machine(&self.accepted, &floor)?;
        if let Some(declared) = &act.declaration {
            declared::recheck(orch, act, declared).await?;
        }
        let previous = self.scratch.lock().await.clone();
        let strict = previous
            .as_ref()
            .is_some_and(|(_, grant)| grant.require_exact_head);
        let reopened = if let Some((scratch, _)) = previous.filter(|_| strict) {
            Some(
                crate::node_scratch::owner::load(&orch.db.local, &scratch.id)
                    .await
                    .map_err(|error| error.to_string())?
                    .filter(|scratch| scratch.closed_at.is_none())
                    .ok_or("the accepted scratch no longer exists")?,
            )
        } else if cairn_db::storage::requests::held_run_inputs(&orch.db.local, &self.attempt_id)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            None
        } else {
            super::node_scratch_now(orch, act).await?
        };
        let same = match (reopened.as_ref(), scratch_after) {
            (None, None) => true,
            (Some(scratch), Some(after)) => {
                scratch.id == after.scratch_id
                    && scratch.matches_head(after.identity.as_deref())
                    && after.sequence.is_none_or(|seq| seq == scratch.head_seq)
            }
            _ => false,
        };
        if !same {
            return Err(
                "the requesting node's $TMPDIR changed after the first run (another batch of that node wrote to it)"
                    .into(),
            );
        }
        let reopened = match reopened {
            Some(scratch) => {
                let ceiling =
                    crate::node_scratch::owner::ceiling_bytes(orch, &scratch.project_id).await;
                let mut grant = scratch.grant(ceiling);
                grant.require_exact_head = strict;
                Some((scratch, grant))
            }
            None => None,
        };
        *self.scratch.lock().await = reopened;
        Ok(())
    }

    async fn report(&self, mut report: ConsumerReport) {
        if self.orch.fleet.runner_stopping_since().is_some() {
            return;
        }
        if let (true, crate::fleet::OperatorActRecovery::Gone { detail, output }) = (
            report.document.get("notRunReason").is_none(),
            self.orch
                .fleet
                .operator_act_recovery(&self.attempt_id, &self.accepted.act.executor_id),
        ) {
            let name =
                crate::fleet::management::public_name(&self.orch, &self.accepted.act.executor_id);
            report = inconclusive_report(&self.accepted, &name, &self.attempt_id, detail, output);
        }
        match settle_raw_report(&self.orch, &self.context, report).await {
            Ok(()) => self.orch.fleet.finish_operator_act(&self.attempt_id),
            Err(error) => {
                tracing::warn!(attempt = %self.attempt_id, %error, "fenced_command outcome could not be reported; reconciliation retains executor custody");
            }
        }
    }
}

async fn recover_lands(
    orch: &Orchestrator,
    accepted: &FencedCommandAcceptance,
    attempt_id: &str,
) -> Result<Option<ConsumerReport>, String> {
    let act = &accepted.act;
    let (declared, lands) = act
        .declaration
        .as_ref()
        .and_then(|declared| Some((declared, declared.lands.as_ref()?)))
        .ok_or("the act is not a declared command that lands")?;
    let tip = declared::default_tip(orch, &act.project_id).await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let branch = cairn_core_base::jj::request_branch(attempt_id);
    let head = cairn_core_base::jj::bookmark_commit_checked(&jj, &tip.store, &branch)?;
    let name = crate::fleet::management::public_name(orch, &act.executor_id);
    if let Some(commit) = declared::adopted_commit(
        &tip.store,
        &declared.defined_by_commit,
        &tip.tip,
        &declared::act_sha(act)?,
        lands,
    )? {
        let mut notes = vec![format!(
            "recovered: {commit} on {} is this act's commit",
            tip.branch
        )];
        match head.as_deref() {
            Some(head) if head == commit => {
                if let Err(error) =
                    retire_request_branch(orch, &act.project_id, &branch, &tip.branch, &commit)
                        .await
                {
                    notes.push(format!(
                        "the landed request branch was not retired: {error}"
                    ));
                }
            }
            Some(head) => discard_request_branch(orch, &act.project_id, &branch, head).await?,
            None => {}
        }
        let outcome = LandsOutcome {
            observed: None,
            runs: 0,
            end: LandsEnd::Landed {
                sealed: head.filter(|head| *head == commit),
                commit,
                base: None,
            },
            notes,
        };
        return Ok(lands_report(&outcome, accepted, &name, attempt_id));
    }
    if publication_pending(orch, &act.project_id, attempt_id).await {
        return Ok(None);
    }
    if let Some(head) = head {
        discard_request_branch(orch, &act.project_id, &branch, &head).await?;
    }
    Ok(Some(lost_report(accepted, attempt_id)))
}

impl FencedCommandConsumer {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: Arc::new(tokio::sync::Mutex::new(())),
            running: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    pub(crate) async fn recover(&self, orch: &Orchestrator) -> Result<(), String> {
        self.recover_at(orch, operator_requests::now()).await
    }

    pub(in crate::operator_requests) async fn recover_at(
        &self,
        orch: &Orchestrator,
        now: i64,
    ) -> Result<(), String> {
        orch.fleet.await_restart_adoptions_loaded().await;
        let _gate = self.gate.lock().await;
        let attempts = store::unresolved_claims(&orch.db.local, RequestKind::FencedCommand)
            .await
            .map_err(|error| error.to_string())?;
        let mut first_error = None;
        for attempt in attempts {
            let attempt_id = attempt.acceptance.attempt_id.clone();
            if self.running.lock().unwrap().contains(&attempt_id) {
                continue;
            }
            if attempt
                .acceptance
                .fenced_command
                .as_ref()
                .is_some_and(|fenced| action(&fenced.act).is_some())
            {
                if let Err(error) = self.recover_action(orch, &attempt).await {
                    record_recovery_error(&mut first_error, &attempt_id, "action", error);
                }
                continue;
            }
            match store::attempt_granted(&orch.db.local, &attempt_id).await {
                Ok(false) => {
                    if let Err(error) =
                        operator_requests::carry::evaluate_gated(orch, &attempt).await
                    {
                        tracing::debug!(attempt = %attempt_id, %error, "unsent fenced_command attempt not carried");
                    }
                    continue;
                }
                Ok(true) => {}
                Err(error) => {
                    record_recovery_error(&mut first_error, &attempt_id, "grant lookup", error);
                    continue;
                }
            }
            let result: Result<(), String> = async {
                let adapter = orch.operator_requests.consumer(KIND)?;
                let context = operator_requests::recover_claimed_request(
                    orch,
                    &attempt.authorization_event_id,
                    &attempt.acceptance,
                    adapter,
                )
                .await?;
                let accepted = accepted(&attempt.acceptance)?;
                let report = if lands(&accepted.act) {
                    match recover_lands(orch, accepted, &attempt_id).await? {
                        Some(report) => report,
                        None => return Ok(()),
                    }
                } else {
                    use crate::fleet::OperatorActRecovery;
                    let name = crate::fleet::management::public_name(orch, &accepted.act.executor_id);
                    match orch.fleet.operator_act_recovery(&attempt_id, &accepted.act.executor_id) {
                        OperatorActRecovery::RunnerStopping => return Ok(()),
                        OperatorActRecovery::Pending => {
                            if accepted.act.executor_id != crate::fleet::desktop_executor()
                            {
                                return Ok(());
                            }
                            let live_until = orch.fleet.operator_act_live_until_ms(&attempt_id);
                            let deadline = store::observe_fenced_recovery(
                                &orch.db.local,
                                &attempt_id,
                                &context.claim_id,
                                now + 300,
                                live_until.and_then(|until| i64::try_from(until).ok()),
                            )
                            .await
                            .map_err(|error| error.to_string())?;
                            if live_until.is_some()
                                || deadline.is_none_or(|deadline| now < deadline)
                            {
                                return Ok(());
                            }
                            let Some(timeout) = orch.fleet.reserve_operator_timeout(
                                &attempt_id,
                                &accepted.act.executor_id,
                            ) else {
                                return Ok(());
                            };
                            let reason = "No authoritative executor account or retained outcome resolved the command within five minutes of recovery";
                            let output = orch.fleet.operator_act_output(&attempt_id).unwrap_or_default();
                            let report = inconclusive_report(accepted, &name, &attempt_id, reason.into(), output);
                            settle_raw_report(orch, &context, report).await?;
                            timeout.commit();
                            tracing::warn!(attempt = %attempt_id, reason, "settled fenced_command as inconclusive");
                            return Ok(());
                        }
                        OperatorActRecovery::Finished { first, rerun } => {
                            let mut notes = vec!["recovered the existing executor cell; no command was relaunched".into()];
                            let first = match first {
                                Some(outcome) => recovered_run(orch, accepted, &attempt.id, &outcome).await,
                                None => {
                                    notes.push("the executor no longer retains the first run's outcome; reporting the existing rerun's outcome".into());
                                    ActRun {
                                        observed: Observed::Unknown("the first run's outcome is no longer retained".into()),
                                        scratch_note: None,
                                        scratch_after: Ok(None),
                                    }
                                }
                            };
                            let rerun = match rerun {
                                Some(outcome) => Some(recovered_run(orch, accepted, &attempt.id, &outcome).await),
                                None => None,
                            };
                            raw_report(
                                RawOutcome {
                                    first,
                                    rerun,
                                    notes,
                                },
                                accepted,
                                &name,
                                &attempt_id,
                            )
                        }
                        OperatorActRecovery::Gone { detail, output } => {
                            inconclusive_report(accepted, &name, &attempt_id, detail, output)
                        }
                    }
                };
                if lands(&accepted.act) {
                    context.report(orch, &receipt_id(&attempt_id), report).await?;
                } else {
                    settle_raw_report(orch, &context, report).await?;
                }
                orch.fleet.finish_operator_act(&attempt_id);
                Ok(())
            }
            .await;
            if let Err(error) = result {
                record_recovery_error(&mut first_error, &attempt_id, "claim settlement", error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn recover_action(
        &self,
        orch: &Orchestrator,
        attempt: &cairn_common::requests::RequestAttempt,
    ) -> Result<(), String> {
        let attempt_id = attempt.acceptance.attempt_id.clone();
        let adapter = orch.operator_requests.consumer(KIND)?;
        let context = operator_requests::recover_claimed_request(
            orch,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            adapter,
        )
        .await?;
        let accepted = accepted(&attempt.acceptance)?;
        self.running.lock().unwrap().insert(attempt_id.clone());
        let report = perform_action(orch, accepted, &attempt_id, &LiveAction).await;
        let reported = context.report(orch, &receipt_id(&attempt_id), report).await;
        self.running.lock().unwrap().remove(&attempt_id);
        reported
    }
}

#[async_trait]
impl RequestConsumer for FencedCommandConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Some(self.gate.clone().lock_owned().await)
    }

    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    async fn facts(
        &self,
        orch: &Orchestrator,
        _request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        super::facts(orch, target).await
    }

    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        let accepted = accepted(acceptance)?;
        if cairn_db::storage::requests::held_run_inputs(&orch.db.local, &acceptance.attempt_id)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            let floor = super::executor_floor(orch, &accepted.act.executor_id)?;
            super::check_machine(accepted, &floor)?;
        } else {
            super::recheck_live(orch, accepted).await?;
        }
        if let Some(declared) = &accepted.act.declaration {
            declared::recheck(orch, &accepted.act, declared).await?;
        }
        Ok(())
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("fenced_command has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("fenced_command names its executor inside the frozen act".into())
    }

    async fn verify_report(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        let acceptance = context.acceptance();
        let act = &accepted(acceptance)?.act;
        let parsed: FencedCommandReport = serde_json::from_value(report.document.clone())
            .map_err(|error| format!("fenced_command report is unreadable: {error}"))?;
        let cell_attempt_named = match &parsed.sandbox_refusal {
            None => {
                parsed.cell_attempt_id == acceptance.attempt_id
                    || (parsed.cell_attempt_id == rerun_cell_attempt_id(&acceptance.attempt_id)
                        && matches!(
                            orch.fleet
                                .operator_act_recovery(&acceptance.attempt_id, &act.executor_id),
                            crate::fleet::OperatorActRecovery::Finished { rerun: Some(_), .. }
                        ))
            }
            Some(first) => {
                first.cell_attempt_id == acceptance.attempt_id
                    && parsed.cell_attempt_id == rerun_cell_attempt_id(&acceptance.attempt_id)
            }
        };
        if !cell_attempt_named || parsed.cell_request_id != receipt_id(&acceptance.attempt_id) {
            return Err("fenced_command report describes another attempt's cell".into());
        }
        if !report.settled {
            return Err("a fenced_command attempt settles once; there is no later report".into());
        }
        if lands(act) {
            match (&report.outcome, parsed.landed_commit.as_deref()) {
                (RequestAttemptOutcome::Done, Some(landed)) => {
                    if report.built_commit.as_deref() != Some(landed) {
                        return Err("a landed act's built commit is its landed commit".into());
                    }
                    declared::verify_landed(orch, act, landed).await?;
                }
                (RequestAttemptOutcome::Done, None) => {
                    return Err("a performed lands act names the commit it landed".into());
                }
                (_, Some(_)) => {
                    return Err("only a performed lands act names a landed commit".into());
                }
                (_, None) if report.built_commit.is_some() => {
                    return Err("only a performed lands act names a built commit".into());
                }
                (_, None) => {}
            }
            return Ok(report);
        }
        if report.outcome == RequestAttemptOutcome::Done && !parsed.ran {
            return Err("a performed fenced_command must have run".into());
        }
        if report.outcome == RequestAttemptOutcome::Failed && parsed.ran {
            return Err("a fenced_command that ran is never a pre-effect failure".into());
        }
        Ok(report)
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let acceptance = context.acceptance().clone();
        let attempt_id = acceptance.attempt_id.clone();
        let accepted = accepted(&acceptance)?.clone();
        if action(&accepted.act).is_some() {
            self.running.lock().unwrap().insert(attempt_id.clone());
            let running = self.running.clone();
            let orch = orch.clone();
            let context = context.clone();
            cairn_common::task::spawn(async move {
                let report = perform_action(&orch, &accepted, &attempt_id, &LiveAction).await;
                if let Err(error) = context
                    .report(&orch, &receipt_id(&attempt_id), report)
                    .await
                {
                    tracing::warn!(attempt = %attempt_id, %error, "fenced_command action outcome could not be reported");
                }
                running.lock().unwrap().remove(&attempt_id);
            });
            return Ok(());
        }
        let name = crate::fleet::management::public_name(orch, &accepted.act.executor_id);
        let prepared = async {
            let issue = super::super::resolution::filing_issue(
                orch,
                acceptance.kind,
                acceptance.target.as_deref(),
            )
            .await
            .map_err(Observed::NotRun)?;
            let held_inputs = issue.is_some();
            if let Some(issue) = issue {
                let _guard = issue.lock().await;
                super::recover_legacy_inputs(orch, &acceptance)
                    .await
                    .map_err(|(failure, detail)| Observed::InputRefused(failure, detail))?;
            }
            let repository =
                crate::runs::branch::project_repository_path(orch, &accepted.act.project_id)
                    .await
                    .map_err(|error| {
                        let detail = format!("the project repository is unavailable: {error}");
                        if held_inputs {
                            Observed::InputRefused(
                                cairn_common::requests::HeldRunInputFailure::CommitUnavailable,
                                detail,
                            )
                        } else {
                            Observed::NotRun(detail)
                        }
                    })?;
            Ok::<_, Observed>((
                repository,
                node_scratch(orch, &accepted, &attempt_id).await?,
                held_inputs,
            ))
        }
        .await;
        let (repository, scratch, held_inputs) = match prepared {
            Ok(prepared) => prepared,
            Err(observed) => {
                let report = report_for(observed, &accepted, &name, &attempt_id, None);
                return context.report(orch, &receipt_id(&attempt_id), report).await;
            }
        };
        let repository = repository.to_string_lossy().into_owned();
        self.running.lock().unwrap().insert(attempt_id.clone());
        let running = self.running.clone();
        let orch = orch.clone();
        let context = context.clone();
        if lands(&accepted.act) {
            cairn_common::task::spawn(async move {
                let runner = FleetLands {
                    act: accepted.act.clone(),
                    repository,
                    attempt_id: attempt_id.clone(),
                    context: context.clone(),
                    runs: AtomicU32::new(0),
                };
                let outcome = with_not_started_watch(
                    &orch,
                    &acceptance,
                    perform_lands(&orch, &attempt_id, &accepted.act, &runner),
                )
                .await;
                match lands_report(&outcome, &accepted, &name, &attempt_id) {
                    Some(_) if orch.fleet.runner_stopping_since().is_some() => {
                        tracing::info!(attempt = %attempt_id, "fenced_command lands attempt left claimed: the runner is stopping");
                    }
                    Some(report) => match context
                        .report(&orch, &receipt_id(&attempt_id), report)
                        .await
                    {
                        Ok(()) => orch.fleet.finish_operator_act(&attempt_id),
                        Err(error) => {
                            tracing::warn!(attempt = %attempt_id, %error, "fenced_command lands outcome could not be reported; reconciliation will settle it");
                        }
                    },
                    None => {
                        tracing::warn!(attempt = %attempt_id, end = ?outcome.end, "fenced_command lands attempt left claimed for reconciliation");
                    }
                }
                running.lock().unwrap().remove(&attempt_id);
            });
            return Ok(());
        }
        cairn_common::task::spawn(async move {
            let runner = FleetAct {
                orch: orch.clone(),
                accepted: accepted.clone(),
                repository,
                attempt_id: attempt_id.clone(),
                context,
                held_inputs,
                scratch: tokio::sync::Mutex::new(scratch),
            };
            with_not_started_watch(
                &orch,
                &acceptance,
                perform_raw(&accepted, &name, &attempt_id, &runner),
            )
            .await;
            running.lock().unwrap().remove(&attempt_id);
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::requests::{ExecutorFloorWitness, FencedCommandAct};
    use serde_json::json;

    fn accepted() -> FencedCommandAcceptance {
        FencedCommandAcceptance {
            act: FencedCommandAct {
                executor_id: "exec-1".into(),
                device_id: "device-1".into(),
                project_id: "project".into(),
                branch: "agent/x".into(),
                commit: "a".repeat(40),
                cwd: String::new(),
                command: "make install".into(),
                timeout_ms: 60_000,
                node: "cairn://p/p/1/1/builder".into(),
                sandbox: None,
                declaration: None,
            },
            witness: ExecutorFloorWitness {
                connection_generation: 4,
                executor_build_id: "build-9".into(),
                boot_generation: "boot-1".into(),
                floor_fingerprint: "f".repeat(64),
                floor_measured_at_unix_ms: 1,
            },
            scratch_head: None,
        }
    }

    fn ran(exit_code: i32, device: &str, generation: u64) -> Observed {
        Observed::Ran {
            exit_code: Some(exit_code),
            timed_out: false,
            output: "done\n".into(),
            duration_ms: Some(1_200),
            device_id: device.into(),
            connection_generation: generation,
            environment: None,
            profile_refusal: None,
            sandbox_denials: Vec::new(),
            stopped: None,
            teardown: None,
            started_at_ms: Some(5_000),
        }
    }

    fn read(report: &ConsumerReport) -> FencedCommandReport {
        serde_json::from_value(report.document.clone()).unwrap()
    }

    const LOG_REFUSAL: &str = "log: Cannot run while sandboxed";

    fn refused(exit_code: i32, timed_out: bool) -> Observed {
        Observed::Ran {
            exit_code: Some(exit_code),
            timed_out,
            output: format!("before\n{LOG_REFUSAL}\n"),
            duration_ms: Some(400),
            device_id: "device-1".into(),
            connection_generation: 4,
            environment: None,
            profile_refusal: Some(Box::new(ProfileRefusal {
                signature:
                    cairn_common::executor_protocol::ProfileRefusalSignature::CannotRunWhileSandboxed,
                line: LOG_REFUSAL.into(),
                tool: None,
            })),
            sandbox_denials: Vec::new(),
            stopped: None,
            teardown: None,
            started_at_ms: Some(1_000),
        }
    }

    fn act_run(observed: Observed) -> ActRun {
        ActRun {
            observed,
            scratch_note: None,
            scratch_after: Ok(None),
        }
    }

    struct FakeRunner {
        runs: Mutex<std::collections::VecDeque<ActRun>>,
        recheck: Result<(), String>,
        events: Mutex<Vec<String>>,
        reports: Mutex<Vec<ConsumerReport>>,
    }

    #[async_trait]
    impl ActRunner for FakeRunner {
        async fn run(&self, sandbox: ProcessSandboxMode, cell_attempt_id: &str) -> ActRun {
            self.events
                .lock()
                .unwrap()
                .push(format!("run {sandbox:?} {cell_attempt_id}"));
            self.runs
                .lock()
                .unwrap()
                .pop_front()
                .expect("no further run was expected")
        }

        async fn recheck_for_rerun(
            &self,
            scratch_after: Option<&ScratchAfterRun>,
        ) -> Result<(), String> {
            self.events.lock().unwrap().push(format!(
                "recheck {:?}",
                scratch_after.and_then(|head| head.identity.as_deref())
            ));
            self.recheck.clone()
        }

        async fn report(&self, report: ConsumerReport) {
            self.events.lock().unwrap().push("report".into());
            self.reports.lock().unwrap().push(report);
        }
    }

    async fn perform(
        accepted: &FencedCommandAcceptance,
        runs: Vec<ActRun>,
        recheck: Result<(), String>,
    ) -> (Vec<String>, ConsumerReport) {
        let runner = FakeRunner {
            runs: Mutex::new(runs.into()),
            recheck,
            events: Mutex::new(Vec::new()),
            reports: Mutex::new(Vec::new()),
        };
        perform_raw(accepted, "mac", "att", &runner).await;
        let events = runner.events.into_inner().unwrap();
        let mut reports = runner.reports.into_inner().unwrap();
        assert_eq!(reports.len(), 1, "{events:?}");
        assert_eq!(events.last().map(String::as_str), Some("report"));
        (events, reports.remove(0))
    }

    const FIRST: &str = "run CredentialFloor att";
    const RERUN: &str = "run OperatorUnsandboxed att-unsandboxed";

    #[tokio::test]
    async fn a_refused_run_is_run_again_with_no_sandbox_and_reported_once_with_both() {
        let denial = SandboxDenialEvidence {
            denial: cairn_common::executor_protocol::SandboxDenial::Path(
                "/Users/op/.config/gh/hosts.yml".into(),
            ),
            operation: Some("file-read-data".into()),
            command: "log".into(),
            stream_id: "s:0".into(),
        };
        let mut first = refused(64, false);
        if let Observed::Ran {
            sandbox_denials, ..
        } = &mut first
        {
            sandbox_denials.push(denial.clone());
        }
        let (events, report) = perform(
            &accepted(),
            vec![act_run(first), act_run(ran(0, "device-1", 4))],
            Ok(()),
        )
        .await;
        assert_eq!(events, [FIRST, "recheck None", RERUN, "report"]);
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        let body = read(&report);
        assert_eq!(body.exit_code, Some(0));
        assert_eq!(body.sandbox, Some(ProcessSandboxMode::OperatorUnsandboxed));
        assert_eq!(body.cell_attempt_id, "att-unsandboxed");
        let first = body.sandbox_refusal.unwrap();
        assert_eq!(first.sandbox, ProcessSandboxMode::CredentialFloor);
        assert_eq!(first.exit_code, Some(64));
        assert_eq!(first.refusal.line, LOG_REFUSAL);
        assert_eq!(first.duration_ms, Some(400));
        assert!(first.output.contains(LOG_REFUSAL));
        assert_eq!(first.cell_attempt_id, "att");
        assert_eq!(first.sandbox_denials, [denial]);
        assert!(body.sandbox_denials.is_empty());
    }

    fn refused_with(line: &str, exit_code: i32) -> Observed {
        use cairn_common::executor_protocol::ProfileRefusalSignature as Signature;
        let mut observed = refused(exit_code, false);
        if let Observed::Ran {
            output,
            profile_refusal: Some(refusal),
            ..
        } = &mut observed
        {
            *output = format!("{line}\n");
            refusal.line = line.into();
            refusal.signature = if line.contains("/bin/ps") {
                Signature::SetuidExec
            } else if line.contains("sandbox_apply") {
                Signature::NestedSandboxApply
            } else {
                Signature::CannotRunWhileSandboxed
            };
        }
        observed
    }

    #[tokio::test]
    async fn genuine_refusals_are_rerun_once_and_quoted_ones_never() {
        const APPLY: &str = "sandbox-exec: sandbox_apply: Operation not permitted";
        for (command, line, exit_code, reruns) in [
            ("log show --last 12h", LOG_REFUSAL, 64, true),
            (
                "make; ps -p \"$(cat pid)\" || st=1; exit $st",
                "/bin/bash: line 16: /bin/ps: Operation not permitted",
                1,
                true,
            ),
            (
                "/usr/bin/sandbox-exec -p '(version 1)(allow default)' /usr/bin/true && make",
                APPLY,
                71,
                true,
            ),
            (
                "/opt/homebrew/bin/brew install opencv pkgconf",
                APPLY,
                1,
                true,
            ),
            (
                "bun run test:rust",
                r#"uncaught Error: lost its exit status: {"text":"sandbox-exec: sandbox_apply: Operation not permitted"}"#,
                100,
                false,
            ),
            (
                "bun run test:rust",
                r#"wait.rs:1137: "line": "log: Cannot run while sandboxed"},"#,
                101,
                false,
            ),
            ("cat captured.log; exit 1", LOG_REFUSAL, 1, false),
        ] {
            let mut accepted = accepted();
            accepted.act.command = command.into();
            let mut runs = vec![act_run(refused_with(line, exit_code))];
            if reruns {
                runs.push(act_run(ran(0, "device-1", 4)));
            }
            let (events, report) = perform(&accepted, runs, Ok(())).await;
            let body = read(&report);
            if reruns {
                assert_eq!(
                    events,
                    [FIRST, "recheck None", RERUN, "report"],
                    "{command}"
                );
                assert_eq!(body.sandbox_refusal.unwrap().refusal.line, line);
            } else {
                assert_eq!(events, [FIRST, "report"], "{command}");
                assert_eq!(body.exit_code, Some(exit_code));
                assert!(body.sandbox_refusal.is_none());
                assert!(!body.detail.unwrap_or_default().contains("rerun"));
            }
        }
    }

    #[tokio::test]
    async fn a_rerun_that_is_refused_again_is_not_run_a_third_time() {
        let (events, report) = perform(
            &accepted(),
            vec![act_run(refused(64, false)), act_run(refused(64, false))],
            Ok(()),
        )
        .await;
        assert_eq!(events, [FIRST, "recheck None", RERUN, "report"]);
        let body = read(&report);
        assert_eq!(body.exit_code, Some(64));
        assert!(body.sandbox_refusal.is_some());
    }

    #[tokio::test]
    async fn only_a_refused_nonzero_exit_is_run_again() {
        let mut no_exit_code = refused(64, false);
        if let Observed::Ran { exit_code, .. } = &mut no_exit_code {
            *exit_code = None;
        }
        for (observed, note) in [
            (ran(2, "device-1", 4), None),
            (refused(0, false), Some("exited 0, so it was not rerun")),
            (refused(124, true), Some("timed out, so it was not rerun")),
            (no_exit_code, None),
            (Observed::NotRun("no executor".into()), None),
            (Observed::Unknown("lost".into()), None),
        ] {
            let (events, report) = perform(&accepted(), vec![act_run(observed)], Ok(())).await;
            assert_eq!(events, [FIRST, "report"]);
            let body = read(&report);
            assert!(body.sandbox_refusal.is_none());
            match note {
                Some(note) => {
                    let detail = body.detail.unwrap();
                    assert!(detail.contains(note), "{detail}");
                    assert!(detail.contains("sandbox:\"none\""), "{detail}");
                }
                None => assert!(!body.detail.unwrap_or_default().contains("rerun")),
            }
        }
    }

    #[tokio::test]
    async fn an_act_its_executor_stopped_is_inconclusive_with_teardown_evidence() {
        use cairn_common::executor_protocol::TeardownSignal;
        let cause = CommandStop::ExecutorStopping {
            reason: "Cairn's runner is stopping or restarting".into(),
        };
        let teardown = CommandTeardown {
            at_unix_ms: 1_797_050_032_000,
            grace_ms: 2_000,
            signals: vec![TeardownSignal::Term, TeardownSignal::Kill],
            exited_within_grace: false,
            tree_confirmed_gone: true,
        };
        let item = json!([{
            "header": "fenced_command", "body": "flashing bench image\n", "succeeded": false,
            "suspended": false, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 98_000,
            "stop": {"cause": "executorStopping", "reason": "Cairn's runner is stopping or restarting"},
            "teardown": teardown,
        }]);
        let read_back = act_item(Some(1), false, &item.to_string());
        assert_eq!(read_back.stopped, Some(cause.clone()));
        assert_eq!(read_back.teardown, Some(teardown.clone()));

        let mut stopped = ran(143, "device-1", 4);
        if let Observed::Ran {
            stopped: s,
            teardown: t,
            output,
            duration_ms,
            exit_code,
            ..
        } = &mut stopped
        {
            *s = Some(Box::new(cause));
            *t = Some(Box::new(teardown));
            *output = "flashing bench image\n".into();
            *duration_ms = Some(98_000);
            *exit_code = None;
        }
        let (_, report) = perform(&accepted(), vec![act_run(stopped)], Ok(())).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
        let body = read(&report);
        assert!(body.ran);
        assert!(body.stopped.is_some() && body.teardown.is_some());
        assert_eq!(body.output, "flashing bench image\n");
        let text = crate::operator_requests::wait::render_fenced_command(
            "cairn://requests/229",
            &body,
            &report.outcome,
            crate::operator_requests::wait::FencedCommandOutput::Window,
        );
        assert!(
            text.starts_with("Operator request cairn://requests/229: the act ran and Cairn stopped the command at 04:33:52Z after 98.0 s, because its executor was stopping (Cairn's runner is stopping or restarting)."),
            "{text}"
        );
        assert!(
            text.contains("Stopped with: SIGTERM, then SIGKILL after the 2 s grace, so the command's exit handlers may not have finished; process tree confirmed gone"),
            "{text}"
        );
        assert!(text.contains("flashing bench image"), "{text}");
        assert!(
            !text.contains("whether the command ran is unknown"),
            "{text}"
        );
        assert!(
            text.contains("Whether the command took effect is unknown"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn an_act_filed_with_no_sandbox_runs_once_with_none() {
        let mut unsandboxed = accepted();
        unsandboxed.act.sandbox = Some(cairn_common::requests::FencedCommandSandbox::Unsandboxed);
        let (events, report) =
            perform(&unsandboxed, vec![act_run(refused(64, false))], Ok(())).await;
        assert_eq!(events, ["run OperatorUnsandboxed att", "report"]);
        let body = read(&report);
        assert_eq!(body.sandbox, Some(ProcessSandboxMode::OperatorUnsandboxed));
        assert!(body.sandbox_refusal.is_none());
    }

    #[tokio::test]
    async fn a_failed_recheck_or_a_moved_scratch_leaves_one_run_and_says_why() {
        let mut wrote = act_run(refused(64, false));
        wrote.scratch_after = Ok(Some(ScratchAfterRun {
            scratch_id: "scratch".into(),
            identity: Some("h2".into()),
            sequence: Some(2),
        }));
        let (events, report) = perform(
            &accepted(),
            vec![wrote],
            Err("the requesting node's $TMPDIR changed after the first run".into()),
        )
        .await;
        assert_eq!(events, [FIRST, "recheck Some(\"h2\")", "report"]);
        let detail = read(&report).detail.unwrap();
        assert!(
            detail.contains(
                "did not run it again with no sandbox: the requesting node's $TMPDIR changed"
            ),
            "{detail}"
        );
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);

        let mut unapplied = act_run(refused(64, false));
        unapplied.scratch_after = Err("the first run's $TMPDIR write-back did not apply".into());
        let (events, report) = perform(&accepted(), vec![unapplied], Ok(())).await;
        assert_eq!(events, [FIRST, "report"]);
        assert!(read(&report)
            .detail
            .unwrap()
            .contains("write-back did not apply"));
    }

    #[tokio::test]
    async fn a_rerun_that_did_not_start_or_was_lost_reports_the_first_run() {
        let (_, report) = perform(
            &accepted(),
            vec![
                act_run(refused(64, false)),
                act_run(Observed::NotRun("executor offline".into())),
            ],
            Ok(()),
        )
        .await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        let body = read(&report);
        assert_eq!(body.exit_code, Some(64));
        assert_eq!(body.sandbox, Some(ProcessSandboxMode::CredentialFloor));
        assert!(body
            .detail
            .unwrap()
            .contains("did not start: executor offline"));

        let (_, report) = perform(
            &accepted(),
            vec![
                act_run(refused(64, false)),
                act_run(Observed::Unknown("the cell was cancelled".into())),
            ],
            Ok(()),
        )
        .await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
    }

    #[test]
    fn a_command_that_ran_is_performed_whatever_it_exited() {
        for code in [0, 2] {
            let report = report_for(ran(code, "device-1", 4), &accepted(), "mac", "att", None);
            assert_eq!(report.outcome, RequestAttemptOutcome::Done);
            assert!(report.settled);
            let body = read(&report);
            assert!(body.ran);
            assert_eq!(body.exit_code, Some(code));
            assert_eq!(body.cell_request_id, "fenced_command:att");
            assert_eq!(body.cell_attempt_id, "att");
            let executor = body.executor.unwrap();
            assert_eq!(executor.name, "mac");
            assert_eq!(executor.executor_build_id, "build-9");
            assert_eq!(executor.connection_generation, 4);
            assert_eq!(body.detail, None);
        }
    }

    #[test]
    fn the_report_carries_the_sandbox_denials_the_item_recorded() {
        let output = json!([{
            "header": "fenced_command", "body": "cat: ~/.ssh/id_ed25519: Operation not permitted",
            "succeeded": false, "suspended": false, "exitCode": 1, "timedOut": false,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
            "sandboxDenials": [{
                "denial": {"scope": "path", "path": "/Users/op/.ssh/id_ed25519"},
                "operation": "file-read-data", "command": "cat", "streamId": "s:0"
            }]
        }])
        .to_string();
        let mut metadata = crate::fleet::open_test_fleet().execution_meta_for_test();
        metadata.executor_device_id = "device-1".into();
        metadata.executor_connection_generation = 4;
        let outcome = CellOutcome::Completed {
            request_id: "fenced_command:att".into(),
            attempt_id: "att".into(),
            exit_code: Some(1),
            output,
            timed_out: false,
            metadata,
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        };
        let report = report_for(observe(&outcome), &accepted(), "mac", "att", None);
        let denials = read(&report).sandbox_denials;
        assert_eq!(denials.len(), 1, "{:?}", report.document);
        assert_eq!(
            denials[0].describe(),
            "Sandbox denied: file-read-data on /Users/op/.ssh/id_ed25519"
        );

        let clean = report_for(ran(0, "device-1", 4), &accepted(), "mac", "att", None);
        assert!(
            clean.document.get("sandboxDenials").is_none(),
            "{}",
            clean.document
        );
    }

    #[test]
    fn a_reconnect_is_recorded_and_another_device_is_never_claimed_as_success() {
        let reconnected = report_for(ran(0, "device-1", 5), &accepted(), "mac", "att", None);
        assert_eq!(reconnected.outcome, RequestAttemptOutcome::Done);
        assert!(read(&reconnected)
            .detail
            .unwrap()
            .contains("generation 4 to 5"));

        let elsewhere = report_for(ran(0, "device-2", 4), &accepted(), "mac", "att", None);
        assert_eq!(elsewhere.outcome, RequestAttemptOutcome::Inconclusive);
        assert!(read(&elsewhere).detail.unwrap().contains("device-2"));
    }

    #[test]
    fn no_process_is_a_pre_effect_failure_and_an_unknown_one_is_inconclusive() {
        let refused = report_for(
            Observed::NotRun("no executor".into()),
            &accepted(),
            "mac",
            "att",
            None,
        );
        assert_eq!(refused.outcome, RequestAttemptOutcome::Failed);
        assert!(!read(&refused).ran);

        let lost = lost_report(&accepted(), "att");
        assert_eq!(lost.outcome, RequestAttemptOutcome::Inconclusive);
        assert!(lost.settled);
        let partial = inconclusive_report(
            &accepted(),
            "mac",
            "att",
            "executor mac's ordered account omits the cell".into(),
            "iteration 4 finished\n".into(),
        );
        assert_eq!(partial.outcome, RequestAttemptOutcome::Inconclusive);
        assert_eq!(read(&partial).output, "iteration 4 finished\n");
        assert!(read(&partial).detail.unwrap().contains("ordered account"));
    }

    #[test]
    fn fenced_storage_stop_explains_writes_but_leaves_command_effects_inconclusive() {
        use cairn_common::executor_protocol::{StorageFailureKind, StorageFailureStage};

        let evidence = serde_json::from_value(json!({
            "stage": "runtimeGuard",
            "kind": "runtimeFloor",
            "volumeId": "home-device",
            "sampledRoot": "/volume/sample",
            "freeBytes": 80,
            "thresholdBytes": 100,
            "attribution": "writeActivity",
            "writeWindow": {"bytes": 1000, "intervalMs": 5000},
            "survivors": [],
            "unobservableDescendants": true
        }))
        .unwrap();
        let outcome = CellOutcome::StorageFailure {
            request_id: "r".into(),
            attempt_id: "a".into(),
            stage: StorageFailureStage::RuntimeGuard,
            kind: StorageFailureKind::RuntimeFloor,
            diagnostic: "internal diagnostic".into(),
            slot_retired: true,
            evidence: Some(evidence),
        };
        let report = report_for(observe(&outcome), &accepted(), "mac", "att", None);
        assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
        let detail = read(&report).detail.unwrap();
        assert!(detail.contains("1000 bytes of writes by the workload over 5000 ms"));
        assert!(detail.contains("write destination is unknown"));
        assert!(detail.contains("Check for partial effects before retrying"));
        assert!(!detail.contains("internal diagnostic"));
    }

    #[test]
    fn an_unavailable_cell_is_nothing_ran_only_when_its_reason_rules_out_a_start() {
        use cairn_common::executor_protocol::ClaimedAttemptAccount;
        let unavailable = |reason| CellOutcome::Unavailable {
            reason,
            diagnostic: "executor says".into(),
        };
        for (reason, says) in [
            (
                CellUnavailableReason::BuildVolumeLost {
                    path: "/Volumes/Builds/cairn-executor".into(),
                },
                "the command started",
            ),
            (
                CellUnavailableReason::ClaimedAttemptSilent {
                    executor_name: "mac".into(),
                    quiet_ms: 600_000,
                    last_progress: Some(ClaimedAttemptAccount::Executing),
                    final_account: ClaimedAttemptAccount::LinkDown,
                },
                "whether it ran is unknown",
            ),
        ] {
            let observed = observe(&unavailable(reason));
            assert!(matches!(observed, Observed::Unknown(_)), "{observed:?}");
            let report = report_for(observed, &accepted(), "mac", "att", None);
            assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
            let detail = read(&report).detail.unwrap();
            assert!(detail.contains(says), "{detail}");
            assert!(!detail.contains("nothing ran"), "{detail}");
        }

        let absent = observe(&unavailable(CellUnavailableReason::BuildVolumeAbsent {
            path: "/Volumes/Builds/cairn-executor".into(),
        }));
        assert!(matches!(absent, Observed::NotRun(_)), "{absent:?}");
        let report = report_for(absent, &accepted(), "mac", "att", None);
        assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
        assert!(read(&report).detail.unwrap().starts_with("nothing ran: "));
    }

    #[test]
    fn a_lands_run_seals_only_after_a_clean_exit_on_the_accepted_device() {
        assert_eq!(unclean(&ran(0, "device-1", 4), "device-1"), None);
        assert_eq!(unclean(&ran(0, "", 4), "device-1"), None);
        assert!(matches!(
            unclean(&ran(1, "device-1", 4), "device-1"),
            Some(LandsEnd::Failed(why)) if why.contains("exited 1")
        ));
        let mut timed_out = ran(0, "device-1", 4);
        if let Observed::Ran { timed_out, .. } = &mut timed_out {
            *timed_out = true;
        }
        assert!(matches!(
            unclean(&timed_out, "device-1"),
            Some(LandsEnd::Failed(why)) if why.contains("timed out")
        ));
        assert!(matches!(
            unclean(&ran(0, "device-2", 4), "device-1"),
            Some(LandsEnd::Inconclusive(_))
        ));
        assert!(matches!(
            unclean(&Observed::Unknown("lost".into()), "device-1"),
            Some(LandsEnd::Inconclusive(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lands_run_whose_link_closes_after_its_grant_is_never_nothing_ran() {
        let mut accepted = accepted();
        accepted.act.declaration = Some(cairn_common::requests::DeclaredAct {
            name: "bump-lock".into(),
            label: "Bump the lockfile".into(),
            consequence: "commits Cargo.lock to main".into(),
            params: Vec::new(),
            defined_by_commit: "d".repeat(40),
            declaration_digest: "e".repeat(64),
            lands: Some(cairn_common::requests::DeclaredLands {
                paths: vec!["Cargo.lock".into()],
                message: "Bump Cargo.lock".into(),
            }),
            then: None,
            action: None,
        });
        assert!(lands(&accepted.act));
        let fleet = crate::fleet::open_test_fleet();
        let cell = |attempt: &str, cell: &str| {
            let act = OperatorAct::for_test_cell(accepted.act.clone(), &receipt_id(attempt), cell);
            fleet.register_operator_act(
                act.cell_request_id(),
                act.cell_attempt_id(),
                &act.act().executor_id,
            );
            (receipt_id(attempt), cell.to_string())
        };
        let channel_closed = || CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            diagnostic: "executor exec-1 (generation 4): result channel closed".into(),
        };
        let settle = |outcome: &CellOutcome, attempt: &str| {
            let observed = observe(outcome);
            let end = unclean(&observed, &accepted.act.device_id).unwrap();
            let outcome = LandsOutcome {
                observed: Some(observed),
                runs: 1,
                end,
                notes: Vec::new(),
            };
            lands_report(&outcome, &accepted, "mac", attempt).unwrap()
        };

        let refused = cell("refused", "refused");
        let report = settle(
            &fleet
                .await_operator_act_cell(&refused, channel_closed())
                .await,
            "refused",
        );
        assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
        assert!(read(&report).detail.unwrap().contains("nothing ran: "));
        fleet.finish_operator_act("refused");

        let first = cell("att", "att");
        fleet.operator_act_granted(&first, 4);
        let second = cell("att", "att-run2");
        fleet.operator_act_granted(&second, 4);
        let adopted = fleet.await_operator_act_cell(&second, channel_closed());
        tokio::pin!(adopted);
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        fleet.operator_machine_lost("exec-1", "executor exec-1 was removed by the operator");
        let report = settle(&adopted.await, "att");
        assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
        let detail = read(&report).detail.unwrap();
        assert!(detail.contains("removed by the operator"), "{detail}");
        assert!(!detail.contains("nothing ran"), "{detail}");
        assert!(fleet.operator_act_state("att").is_some());
        fleet.finish_operator_act("att");
        assert!(fleet.operator_act_state("att").is_none());
    }

    #[test]
    fn a_lands_report_carries_the_landed_commit_and_only_then() {
        let landed = LandsOutcome {
            observed: Some(ran(0, "device-1", 4)),
            runs: 2,
            end: LandsEnd::Landed {
                commit: "c".repeat(40),
                sealed: Some("c".repeat(40)),
                base: Some("b".repeat(40)),
            },
            notes: Vec::new(),
        };
        let report = lands_report(&landed, &accepted(), "mac", "att").unwrap();
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        assert_eq!(report.built_commit, Some("c".repeat(40)));
        let body = read(&report);
        assert_eq!(body.landed_commit, Some("c".repeat(40)));
        assert_eq!(body.base, Some("b".repeat(40)));
        assert!(body.ran);
        assert!(body.detail.unwrap().contains("ran 2 times"));

        let failed = LandsOutcome {
            end: LandsEnd::Failed("the command exited 1; nothing lands".into()),
            runs: 1,
            ..landed.clone()
        };
        let report = lands_report(&failed, &accepted(), "mac", "att").unwrap();
        assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
        assert_eq!(report.built_commit, None);
        assert_eq!(read(&report).landed_commit, None);

        let kept = LandsOutcome {
            end: LandsEnd::LeftClaimed("unsettled".into()),
            ..landed
        };
        assert!(lands_report(&kept, &accepted(), "mac", "att").is_none());
    }

    #[test]
    fn scratch_contention_stays_typed_in_raw_and_landing_reports() {
        use cairn_common::executor_protocol::{CellUnavailableReason, HeldScratchFailure};
        use cairn_common::requests::HeldRunInputFailure;

        let diagnostic = "stop or close terminal/REPL terminal/vectors";
        let observed = observe(&CellOutcome::Unavailable {
            reason: CellUnavailableReason::HeldScratchInput {
                failure: HeldScratchFailure::InUse,
                blockers: Vec::new(),
            },
            diagnostic: diagnostic.into(),
        });
        let accepted = accepted();
        let landing = LandsOutcome {
            end: unclean(&observed, &accepted.act.device_id).unwrap(),
            observed: Some(observed.clone()),
            runs: 1,
            notes: Vec::new(),
        };
        for report in [
            report_for(observed, &accepted, "studio", "att", None),
            lands_report(&landing, &accepted, "studio", "att").unwrap(),
        ] {
            assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
            assert!(report.settled);
            assert!(report.built_commit.is_none());
            let body = read(&report);
            assert!(!body.ran);
            assert_eq!(body.not_run_reason, Some(HeldRunInputFailure::ScratchInUse));
            let detail = body.detail.unwrap();
            assert!(detail.contains("studio") && detail.contains(diagnostic));
        }
    }

    #[test]
    fn only_a_scratch_refusal_with_blockers_waits_on_the_agent() {
        use cairn_common::executor_protocol::CellUnavailableReason;
        use cairn_common::requests::HeldRunInputFailure;

        let refused = |wire: serde_json::Value| {
            let reason: CellUnavailableReason = serde_json::from_value(wire).unwrap();
            let observed = observe(&CellOutcome::Unavailable {
                reason,
                diagnostic: "sync or undo the changes to `notes.md`".into(),
            });
            read(&report_for(observed, &accepted(), "studio", "att", None))
        };
        let blocked = refused(json!({"heldScratchInput": {
            "failure": "temporary", "blockers": ["sync or undo the changes to `notes.md`"]
        }}));
        assert_eq!(
            blocked.not_run_reason,
            Some(HeldRunInputFailure::ScratchBlocked)
        );
        let detail = blocked.detail.unwrap();
        assert!(detail.contains("studio") && detail.contains("`notes.md`"));
        let older = refused(json!({"heldScratchInput": {"failure": "temporary"}}));
        assert_eq!(
            older.not_run_reason,
            Some(HeldRunInputFailure::TemporarySyncFailure)
        );
    }

    #[test]
    fn a_result_names_the_unsynced_entries_the_command_could_read() {
        let older: ScratchSyncReport = serde_json::from_value(json!({"bytes": 0})).unwrap();
        assert_eq!(unsynced_note(&older), None);
        let report = ScratchSyncReport {
            unsynced_at_start: (0..10).map(|index| format!("clone-{index}/")).collect(),
            ..ScratchSyncReport::default()
        };
        let note = unsynced_note(&report).unwrap();
        assert!(
            note.contains("`clone-0/`") && note.ends_with("`clone-7/` and 2 more"),
            "{note}"
        );
    }

    #[test]
    fn the_output_keeps_its_head_and_tail_within_the_stored_cap() {
        let line = format!("{}é\n", "x".repeat(99));
        let long = format!("FIRST\n{}END\n", line.repeat(4_000));
        let stored = stored_output(&long);
        assert!(stored.starts_with("FIRST\n"));
        assert!(stored.ends_with("END\n"));
        assert!(stored.len() <= STORED_OUTPUT_BYTES + 40, "{}", stored.len());
        assert!(stored.contains(" bytes omitted]\n"));
        assert!(stored
            .lines()
            .all(|line| !line.starts_with('x') || line.len() == 101));
        assert_eq!(stored_output("short"), "short");
    }

    #[test]
    fn the_report_reads_the_act_item_not_the_batch_json() {
        let item = json!([{
            "header": "fenced_command", "body": "stdout line\n\nstderr:\nwarn\n\nExit code: 3",
            "succeeded": false, "suspended": false, "exitCode": 3, "timedOut": false,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
            "operatorEnvironment": {"source": "login shell /bin/zsh", "names": ["PATH", "SHELL"]}
        }])
        .to_string();
        let read = act_item(Some(1), false, &item);
        assert_eq!(read.exit_code, Some(3));
        assert!(!read.timed_out);
        assert!(read.output.starts_with("stdout line"), "{}", read.output);
        assert_eq!(read.environment.unwrap().names, ["PATH", "SHELL"]);
        assert_eq!(read.profile_refusal, None);
        assert_eq!(
            act_item(Some(0), false, "plain"),
            ActItem {
                exit_code: Some(0),
                timed_out: false,
                output: "plain".into(),
                environment: None,
                profile_refusal: None,
                sandbox_denials: Vec::new(),
                stopped: None,
                teardown: None,
                started_at_ms: None,
            }
        );
        let refusing = json!([{
            "header": "fenced_command", "body": "log: Cannot run while sandboxed",
            "succeeded": false, "suspended": false, "exitCode": 64, "timedOut": false,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
            "profileRefusal": {"signature": "cannotRunWhileSandboxed", "line": "log: Cannot run while sandboxed"}
        }])
        .to_string();
        assert_eq!(
            act_item(Some(1), false, &refusing)
                .profile_refusal
                .unwrap()
                .signature,
            cairn_common::executor_protocol::ProfileRefusalSignature::CannotRunWhileSandboxed
        );
    }
}
