use super::*;
use cairn_db::storage::check_request_payloads::context_base;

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
    pub left_running: Option<cairn_fleet::execution_lifetime::LeftRunningAttempt>,
    #[serde(skip)]
    pub consumer_guard: Option<Arc<cairn_fleet::check_adoptions::CheckConsumerGuard<()>>>,
    #[serde(skip)]
    pub stop_ending: StopEnding,
    #[serde(skip)]
    pub cancelled: Option<cairn_fleet::execution_lifetime::CancelCause>,
    pub output_tail: String,
    pub executor: Option<CheckMachine>,
    pub verdict_platform: Option<String>,
    pub runtime: Option<String>,
    pub placement_note: Option<String>,
    pub placement_unmet: Option<String>,
    pub capture: Option<CheckCapture>,
}

#[doc(hidden)]
pub const NO_VERDICT_LEFT_RUNNING: &str = "awaiting_adoption";

#[doc(hidden)]
pub fn manual_configured_check_result(
    check_name: &str,
    project_key: &str,
    commit_sha: String,
    tree_hash: String,
    input_hash: String,
    command: Option<&str>,
    outcome: CheckOutcome,
) -> ManualConfiguredCheckResult {
    use crate::verdict::{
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
        command.map(crate::check_parsers::is_test_runner_command),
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
    let stop_ending = StopEnding::of(&outcome);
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
                cairn_platform::clock::stamp_millis(recorded.ran_at),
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

#[doc(hidden)]
pub fn manual_check_no_verdict(outcome: &CheckOutcome) -> Option<ManualCheckNoVerdict> {
    use crate::verdict::{row_existence, LaneExistence};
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

#[doc(hidden)]
pub type ManualCheckProgress = Arc<dyn Fn(ManualCheckProgressUpdate) + Send + Sync>;

#[doc(hidden)]
pub fn manual_progress_update(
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

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ManualCheckRecoveryContext {
    #[serde(default)]
    pub governing_revision: Option<ConfigRevision>,
    pub project_key: String,
    #[serde(default)]
    pub command: Option<String>,
    pub placement: crate::check_placement::EffectiveCheckPlacement,
    #[serde(default)]
    pub capture: Option<CheckCapture>,
    #[serde(default)]
    pub related: Option<RelatedSelection>,
    pub runtime_instruments: Vec<String>,
}

pub fn enrich_manual_check_result(
    host: &dyn ChecksHost,
    result: &mut ManualConfiguredCheckResult,
    machine: Option<crate::cache::ObservationMachine>,
    placement: &crate::check_placement::EffectiveCheckPlacement,
    instruments: &[String],
) {
    let ran_on = machine.as_ref().and_then(|machine| {
        cairn_common::wire_vocabulary::platform_label(
            machine.verdict_platform.as_deref(),
            machine.verdict_arch.as_deref(),
        )
    });
    if let Some(machine) = machine {
        result.executor = machine.executor_id.map(|id| CheckMachine {
            name: host.fleet().executor_name_for_text(&id),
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
        result.runtime =
            (!runtime.is_empty()).then(|| crate::check_identity::runtime_label(&runtime));
    }
    if !result
        .no_verdict
        .as_ref()
        .is_some_and(|no_verdict| no_verdict.kind == CheckFailureKind::UnknownExecutorName.as_str())
    {
        result.placement_unmet = unmet_placement(
            placement,
            result.executor.as_ref(),
            ran_on.as_deref().or(result.verdict_platform.as_deref()),
        );
    }
    if result.placement_unmet.is_some() {
        result.disposition = "unmet".into();
    }
    result.placement_note = placement.note.clone();
}

pub async fn recover_manual_check_result(
    host: &dyn ChecksHost,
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
                    o.executor_id,o.verdict_platform,o.toolchain_fingerprint,o.verdict_arch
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
            .is_some_and(|id| id != cairn_config::fleet::COLOCATED_EXECUTOR_ID)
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
        let machine = crate::cache::ObservationMachine {
            executor_id, verdict_platform: row.opt_text(18)?, verdict_arch: row.opt_text(20)?,
            toolchain_fingerprint: row.opt_text(19)?,
        };
        Ok((result, machine, context))
    })).await.map_err(|error| format!("could not recover recorded manual check: {error}"))?;
    enrich_manual_check_result(
        host,
        &mut result,
        Some(machine),
        &context.placement,
        &context.runtime_instruments,
    );
    result.capture = context.capture;
    Ok(result)
}
