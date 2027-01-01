use super::commit_barrier::{self, run_commit_barrier, CommitBarrierOutcome};
use super::output::{
    collect_run_data, compose_run_output, failure_envelope, item_statuses, run_budget_for,
    run_envelope, run_envelope_with_data, run_structure_bytes, water_fill_budgets, RunOutputBudget,
};
use super::records::{
    BatchResidence, CommitLanding, PersistedSettlement, RunBatchSettlement, SnapshotAttribution,
    RUN_CANCELLED, RUN_NOT_EXECUTED, RUN_NOT_PUBLISHED, RUN_OUTCOME_UNKNOWN,
};
use super::types::{ItemOutcome, RunPayload};
use super::{detached, held, pace};
use crate::callback::types::parse_payload;
use crate::orchestrator::Orchestrator;
use crate::runs::publication::{
    batch_landing, climb_landing_rungs, finalize_delta_receipt, logical_commit_barrier,
    LandingRungs, RoutedLanding, SealedPublication, SlotPublication, SlotPublicationError,
    SlotPublicationOutcome,
};
use cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
use cairn_common::executor_protocol::CheckoutSettlement;
use cairn_common::executor_protocol::{CellOutcome, CellRequest};
use cairn_common::read::run_failure_summary as failure_summary;
use cairn_core_base::run_context;
use cairn_fleet::placement_default::with_default_suffix;
use cairn_fleet::unfenced::UnfencedMachine;
use cairn_platform::stack::off_frame;
use cairn_vcs::PublicationIdentity;

pub enum RunFailure {
    NotExecuted(String),
    Unaccounted(String),
    DispatchedWithoutResult(BatchWithoutResult),
    NotPublished(String),
    LandingUnknown(String),
    Cancelled(Option<String>),
    LostToRestart { commits: bool },
    LostWithProcess { commits: bool, opening: String },
    Unreadable(UnreadableResult),
}

pub struct UnreadableResult {
    pub error: String,
    pub commit: Option<CommitLanding>,
}

impl UnreadableResult {
    fn text(&self) -> String {
        let error = &self.error;
        let consequence = match &self.commit {
            Some(CommitLanding::NotLanded) => {
                return format!(
                    "{RUN_NOT_PUBLISHED}: their result could not be read back ({error}). Nothing the batch made is on the branch. Check what else its commands did, then re-run it with its commit_msg to publish its changes."
                )
            }
            None => "The batch committed nothing. Its commands may have had other effects, so check for them before re-running it.".to_string(),
            Some(CommitLanding::Unknown) => what_a_lost_batch_landed(true).to_string(),
            Some(CommitLanding::Landed(head)) => format!(
                "Its changes are already on the branch, so do not re-run it to commit them.\n\n{}",
                commit_barrier::committed_changes_line(commit_barrier::CommittedChanges {
                    sha: head,
                    stat: None,
                    item_failed: false,
                    notes: vec!["an earlier Cairn process published this batch before it ended".into()],
                })
            ),
        };
        format!(
            "{RUN_OUTCOME_UNKNOWN}: its commands ran, but their result could not be read back ({error}). {consequence}"
        )
    }
}

fn what_a_lost_batch_landed(commits: bool) -> &'static str {
    if commits {
        "Its `commit_msg` may have landed before its result was lost. Look for that message in `cairn:@/vcs/log` and read the files before re-running the batch."
    } else {
        "Nothing was committed. Re-run the batch if you still need it."
    }
}

impl RunFailure {
    pub fn status(&self) -> cairn_common::read::RunItemStatus {
        use cairn_common::read::{RunItemEnd, RunItemStatus};
        RunItemStatus::failed(match self {
            Self::NotExecuted(_) => RunItemEnd::NotRun,
            Self::Unaccounted(_)
            | Self::DispatchedWithoutResult(_)
            | Self::LostToRestart { .. }
            | Self::LostWithProcess { .. } => RunItemEnd::Lost,
            Self::NotPublished(_) | Self::LandingUnknown(_) | Self::Unreadable(_) => {
                RunItemEnd::Exited
            }
            Self::Cancelled(_) => RunItemEnd::Cancelled,
        })
    }

    pub fn envelope(&self) -> String {
        failure_envelope(self.text(), self.status())
    }

    pub fn text(&self) -> String {
        match self {
            Self::NotExecuted(detail) => {
                format!("{RUN_NOT_EXECUTED}: {detail} No commands ran.")
            }
            Self::Unaccounted(detail) => format!(
                "{RUN_NOT_EXECUTED}: {detail} Whether any of its commands started could not be determined, so check the working tree before re-running it."
            ),
            Self::DispatchedWithoutResult(batch) => format!(
                "{RUN_OUTCOME_UNKNOWN}: {}",
                batch.describe(crate::clock::host(), cairn_fleet::unix_time_ms())
            ),
            Self::NotPublished(detail) => format!("{RUN_NOT_PUBLISHED}: {detail}"),
            Self::LandingUnknown(detail) => format!("{RUN_OUTCOME_UNKNOWN}: {detail}"),
            Self::Cancelled(None) => format!("{RUN_CANCELLED} before it finished."),
            Self::Cancelled(Some(detail)) => format!("{RUN_CANCELLED}: {detail}"),
            Self::LostToRestart { commits } => format!(
                "{RUN_OUTCOME_UNKNOWN}: this host restarted while the batch was still running, so its result was lost. {}",
                what_a_lost_batch_landed(*commits)
            ),
            Self::LostWithProcess { commits, opening } => format!(
                "{RUN_OUTCOME_UNKNOWN}: {opening} {}",
                what_a_lost_batch_landed(*commits)
            ),
            Self::Unreadable(result) => result.text(),
        }
    }
}

pub struct BatchWithoutResult {
    #[doc(hidden)]
    pub grant: cairn_fleet::execution_lifetime::GrantWithoutResult,
    #[doc(hidden)]
    pub detail: String,
    #[doc(hidden)]
    pub commits: bool,
}

impl BatchWithoutResult {
    pub fn describe(&self, clock: &crate::clock::HostClock, now_unix_ms: u64) -> String {
        let grant = &self.grant;
        let mut text = format!(
            "it was handed to **{}** {}, and no result came back.",
            grant.executor_name,
            clock.age_millis(grant.granted_at_unix_ms as i64, now_unix_ms as i64),
        );
        match grant.connection_drops {
            None => {}
            Some(0) => text.push_str(" That machine's connection stayed up the whole time."),
            Some(1) => {
                text.push_str(" That machine's connection dropped once while the batch was there.")
            }
            Some(count) => text.push_str(&format!(
                " That machine's connection dropped {count} times while the batch was there."
            )),
        }
        let detail = self.detail.trim();
        text.push_str(" What ended the wait: ");
        text.push_str(detail);
        if !detail.ends_with(['.', '!', '?']) {
            text.push('.');
        }
        text.push_str(
            " Its commands may have run, partly run, or still be running there, so check the working tree before re-running it.",
        );
        if self.commits {
            text.push_str(
                " Its `commit_msg` was never applied, so nothing was committed on its behalf.",
            );
        }
        text
    }
}

pub fn unexecuted_failure(
    handle: &str,
    detail: String,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
    commits: bool,
) -> RunFailure {
    let detail = format!("{detail}\n\nLifecycle: `{handle}`.");
    match grant_without_result {
        Some(grant) => {
            log::warn!(
                "run batch granted to {} got no result from it: {detail}",
                grant.executor_name
            );
            RunFailure::DispatchedWithoutResult(BatchWithoutResult {
                grant,
                detail,
                commits,
            })
        }
        None => RunFailure::NotExecuted(detail),
    }
}

pub fn failure_without_result(
    handle: &str,
    outcome: &CellOutcome,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
    commits: bool,
    ceiling: Option<String>,
) -> Option<RunFailure> {
    match outcome {
        CellOutcome::Completed { .. } => None,
        CellOutcome::Unavailable { reason, diagnostic } => {
            log::warn!("run batch ended without a result ({reason:?}): {diagnostic}");
            use cairn_common::executor_protocol::CellUnavailableReason as Reason;
            let retry = match reason {
                Reason::HeldScratchInput { .. } => Some("It is safe to run it again."),
                Reason::Preparation | Reason::PreparationCommandNotFound { .. } => {
                    Some("It is safe to run it again once the preparation problem is resolved.")
                }
                _ => None,
            };
            if let Some(retry) = retry {
                let committed = if commits {
                    " Nothing was committed."
                } else {
                    ""
                };
                return Some(unexecuted_failure(
                    handle,
                    format!("{diagnostic}.{committed} {retry}"),
                    None,
                    commits,
                ));
            }
            let detail = match reason {
                cairn_common::executor_protocol::CellUnavailableReason::ResidencySuperseded => {
                    format!("{diagnostic}. It is safe to run it again.")
                }
                _ => format!("{diagnostic}."),
            };
            Some(unexecuted_failure(
                handle,
                detail,
                grant_without_result,
                commits,
            ))
        }
        CellOutcome::StorageFailure {
            stage,
            kind,
            diagnostic,
            evidence,
            ..
        } => {
            log::warn!("run batch failed on executor storage ({stage:?}/{kind:?}): {diagnostic}");
            let detail = match evidence {
                Some(evidence) => format!("{}: {diagnostic}.", evidence.describe()),
                None => format!("{diagnostic}."),
            };
            Some(match grant_without_result {
                Some(grant) => unexecuted_failure(handle, detail, Some(grant), commits),
                None => RunFailure::Unaccounted(detail),
            })
        }
        CellOutcome::FailedAfterExecution { diagnostic, .. } => {
            Some(RunFailure::NotPublished(format!("{diagnostic}.")))
        }
        CellOutcome::Cancelled { .. } => Some(RunFailure::Cancelled(ceiling)),
    }
}

pub fn placement_task_failure(error: &tokio::task::JoinError) -> RunFailure {
    RunFailure::Unaccounted(format!("its batch did not run to completion ({error})."))
}

pub fn settled_envelope(settled: SettledRunBatch) -> String {
    if settled.suspended {
        return run_envelope(RUN_ITEM_SUSPENDED_MARKER.to_string(), Vec::new());
    }
    run_envelope_with_data(
        settled.text,
        settled.images,
        settled.data,
        settled.over_ceiling,
        settled.items,
        settled.batch,
    )
}

pub const RUN_ITEM_SUSPENDED_MARKER: &str =
    "Run suspended pending an item's own suspension; resume will continue once it is answered.";

pub struct SettledRunBatch {
    pub text: String,
    pub(crate) images: Vec<cairn_common::read::ImageBlock>,
    pub(crate) data: Option<Vec<serde_json::Value>>,
    pub(crate) over_ceiling: Option<cairn_common::read::OverCeiling>,
    pub suspended: bool,
    pub verdict: String,
    #[doc(hidden)]
    pub items: Vec<cairn_common::read::RunItemStatus>,
    pub(crate) batch: Option<cairn_common::read::RunItemStatus>,
}

impl SettledRunBatch {
    pub fn failure(text: String, status: cairn_common::read::RunItemStatus) -> Self {
        Self {
            verdict: detached::verdict_from_text(&text),
            text,
            images: Vec::new(),
            data: None,
            over_ceiling: None,
            suspended: false,
            items: Vec::new(),
            batch: Some(status),
        }
    }

    fn suspended() -> Self {
        Self {
            text: String::new(),
            images: Vec::new(),
            data: None,
            over_ceiling: None,
            suspended: true,
            verdict: "suspended on an item's own approval".into(),
            items: Vec::new(),
            batch: None,
        }
    }

    pub fn settled(
        mut output: cairn_common::read::AnchoredText,
        mut outcomes: Vec<ItemOutcome>,
        item_count: usize,
    ) -> Self {
        let failed = outcomes.iter().filter(|outcome| !outcome.succeeded).count();
        let verdict = match (failed, outcomes.len()) {
            (0, _) => detached::SUCCEEDED_VERDICT.to_string(),
            (1, 1) => "failed".to_string(),
            (failed, total) => format!("{failed} of {total} items failed"),
        };
        let items = item_statuses(&outcomes, item_count);
        if let Some(summary) = failure_summary(&items) {
            output.prepend(&format!("{summary}\n\n"));
        }
        let (text, images) = output.into_parts();
        Self {
            text,
            data: collect_run_data(&mut outcomes),
            images,
            over_ceiling: None,
            suspended: false,
            verdict,
            items,
            batch: None,
        }
    }

    fn with_checkout_settlement(mut self, settlement: Option<&CheckoutSettlement>) -> Self {
        if settlement.is_some_and(|settlement| settlement.has_failure()) {
            self.verdict = detached::CHECKOUT_SETTLEMENT_FAILED_VERDICT.into();
            self.batch = Some(cairn_common::read::RunItemStatus::failed(
                cairn_common::read::RunItemEnd::Exited,
            ));
        }
        self
    }

    fn with_over_ceiling(mut self, over_ceiling: Option<cairn_common::read::OverCeiling>) -> Self {
        self.over_ceiling = over_ceiling;
        self
    }
}

const CHECKOUT_NOTES_BYTES: usize = SMALLEST_DECLARED_DELIVERY_BYTES / 2;

fn checkout_notes(
    settlement: Option<&CheckoutSettlement>,
    commit_without_delta: bool,
) -> Vec<String> {
    let Some(settlement) = settlement else {
        return Vec::new();
    };
    let mut notes = settlement.notes();
    if commit_without_delta
        && settlement.publication_failure.is_none()
        && !settlement.excluded_nested_repositories.is_empty()
    {
        notes.push("No commit was made: there were no other changes to commit.".into());
    }
    notes
}

pub(super) fn bounded_checkout_notes(
    settlement: Option<&CheckoutSettlement>,
    commit_without_delta: bool,
) -> String {
    const SEPARATOR: &str = "\n\n";
    let notes = checkout_notes(settlement, commit_without_delta);
    let natural: Vec<usize> = notes
        .iter()
        .map(|note| SEPARATOR.len() + note.len())
        .collect();
    notes
        .iter()
        .zip(water_fill_budgets(&natural, CHECKOUT_NOTES_BYTES))
        .map(|(note, share)| {
            let kept = cairn_common::read::elide_tail_biased(note, share - SEPARATOR.len());
            format!("{SEPARATOR}{kept}")
        })
        .collect()
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlacementNotes {
    pub ran_on: Option<String>,
    pub ran_on_platform: Option<String>,
    pub ran_elsewhere: Option<String>,
    pub above_ceiling: Option<String>,
    pub drained_home: Option<String>,
    pub scratch: Option<String>,
    pub scratch_affinity: Option<String>,
    pub pace: Option<cairn_fleet::execution_lifetime::BatchPace>,
    pub hermetic: Option<String>,
    pub admission: Option<String>,
}

impl PlacementNotes {
    pub fn executed(&self) -> Option<String> {
        [
            self.scratch_affinity.clone(),
            self.hermetic.clone(),
            self.drained_home.clone(),
            self.ran_elsewhere.clone(),
            self.above_ceiling.clone(),
            self.admission.clone(),
            self.scratch.clone(),
        ]
        .into_iter()
        .flatten()
        .reduce(|left, right| format!("{left}\n\n{right}"))
    }

    pub fn claimed(&self) -> Option<String> {
        [
            self.scratch_affinity.clone(),
            self.hermetic.clone(),
            self.drained_home.clone(),
            self.above_ceiling.clone(),
        ]
        .into_iter()
        .flatten()
        .reduce(|left, right| format!("{left}\n\n{right}"))
    }
}

pub fn settled_failure_text(
    handle: &str,
    outcome: &CellOutcome,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
    commits: bool,
    ceiling: Option<String>,
    notes: &PlacementNotes,
) -> Option<String> {
    settled_failure(
        handle,
        outcome,
        grant_without_result,
        commits,
        ceiling,
        notes,
    )
    .map(|(text, _)| text)
}

fn settled_failure(
    handle: &str,
    outcome: &CellOutcome,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
    commits: bool,
    ceiling: Option<String>,
    notes: &PlacementNotes,
) -> Option<(String, cairn_common::read::RunItemStatus)> {
    let failure = failure_without_result(handle, outcome, grant_without_result, commits, ceiling)?;
    let (text, status) = (failure.text(), failure.status());
    let note = match outcome {
        CellOutcome::FailedAfterExecution { .. } | CellOutcome::Completed { .. } => {
            [notes.ran_on.clone(), notes.executed()]
                .into_iter()
                .flatten()
                .reduce(|left, right| format!("{left}\n\n{right}"))
        }
        CellOutcome::Unavailable { .. }
        | CellOutcome::StorageFailure { .. }
        | CellOutcome::Cancelled { .. } => notes.claimed(),
    };
    let text = match note {
        Some(note) => format!("{text}\n\n{note}"),
        None => text,
    };
    Some((text, status))
}

pub struct BatchAnswer {
    pub envelope: String,
    pub resume_text: String,
    pub is_error: bool,
    pub item_suspended: bool,
    pub _result_ack: Option<cairn_fleet::handle::DeferredResultAck>,
}

impl BatchAnswer {
    pub fn from_envelope(envelope: String) -> Self {
        let parsed = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&envelope).ok();
        let (text, unstored, is_error) = match parsed {
            Some(parsed) => {
                let is_error = parsed.is_error();
                let unstored = parsed
                    .images
                    .iter()
                    .filter(|image| image.uri.is_none())
                    .count();
                (parsed.text, unstored, is_error)
            }
            None => (envelope.clone(), 0, false),
        };
        let item_suspended = text == RUN_ITEM_SUSPENDED_MARKER;
        let mut resume_text = text;
        if unstored > 0 {
            resume_text.push_str(&format!(
                "\n\n{unstored} image block(s) from this batch could not be carried across its suspension; run the MCP item that produced them in a batch of its own to see them."
            ));
        }
        Self {
            envelope,
            resume_text,
            is_error,
            item_suspended,
            _result_ack: None,
        }
    }

    pub fn into_permission_reply(self) -> Option<(String, bool)> {
        (!self.item_suspended).then_some((self.resume_text, self.is_error))
    }

    pub(crate) fn retain_results(mut self) {
        if let Some(ack) = self._result_ack.take() {
            ack.retain();
        }
    }

    pub fn task_failed() -> Self {
        Self::from_envelope(
            RunFailure::Unaccounted("its batch task ended without an answer.".to_string())
                .envelope(),
        )
    }

    pub fn summary(&self) -> String {
        if self.item_suspended {
            return "an item's own suspension owns the call".to_string();
        }
        let first = self.resume_text.lines().next().unwrap_or_default();
        first.chars().take(200).collect()
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn settle_routed_run_batch(
    orch: &Orchestrator,
    handle: &str,
    settlement: &RunBatchSettlement,
    residence: BatchResidence,
    outcome: CellOutcome,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
    ceiling: Option<String>,
    mut notes: PlacementNotes,
    ledger: Option<&super::ledger::Ledger>,
) -> SettledRunBatch {
    if let CellOutcome::Unavailable { reason, diagnostic } = &outcome {
        debug_assert!(
            !cairn_fleet::placement::classify_unavailable(reason, orch.fleet.link_restoration())
                .is_capacity(),
            "a capacity-shaped placement failure was settled as a run failure: {diagnostic}"
        );
    }
    if let Some((text, status)) = settled_failure(
        handle,
        &outcome,
        grant_without_result,
        settlement.commit_msg.is_some(),
        ceiling,
        &notes,
    ) {
        return SettledRunBatch::failure(
            refusal_under_default(&outcome, settlement.node_default.as_ref(), text),
            status,
        );
    }
    let CellOutcome::Completed {
        attempt_id,
        output,
        mutation_delta,
        tracked_modifications,
        metadata,
        node_scratch: scratch_report,
        ..
    } = outcome
    else {
        unreachable!("failure_without_result answers every outcome but a completion");
    };
    let scratch_note = match (settlement.node_scratch.as_ref(), scratch_report.as_deref()) {
        (Some(scratch), Some(report)) => {
            crate::node_scratch::report::settle(orch, scratch, report, &metadata.executor_id)
                .await
        }
        // WHY: an executor that predates node scratches reports nothing and ran
        // the batch with a private `$TMPDIR`.
        (Some(_), None) => Some(
            "Scratch: this machine did not report on the node scratch, so this batch ran with a private `$TMPDIR` that does not travel."
                .to_owned(),
        ),
        _ => None,
    };
    let mut publication_request = settlement.routed_request.clone();
    if let Some(request) = publication_request.as_mut() {
        request.attempt_id = attempt_id.clone();
    }
    let (outcomes, routed_delta, routed_tracked_modifications, attribution) =
        match serde_json::from_str::<Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>>(
            &output,
        ) {
            Ok(mut items) => {
                if let Some(ledger) = ledger {
                    ledger.record_process_result(&items, &metadata);
                }
                let attribution = compile_footer(
                    orch,
                    settlement.compile_coordinates.as_ref(),
                    settlement.compile_attempt.as_deref(),
                    &attempt_id,
                    &items,
                )
                .await;
                if let Some(run_context) = settlement.run_context.as_ref() {
                    crate::execution::cache::record_missed_cache_checkpoints(
                        orch,
                        &run_context.job_id,
                        &items,
                    )
                    .await;
                }
                let typed: Vec<Option<String>> = parse_payload::<RunPayload>(&settlement.request)
                    .map(|payload| {
                        payload
                            .commands
                            .into_iter()
                            .map(|item| item.command)
                            .collect()
                    })
                    .unwrap_or_default();
                let refused = profile_refused_commands(&items, &typed);
                let grant_hint = match items
                    .iter()
                    .find_map(|item| item.withheld_login_provider.as_deref())
                {
                    Some(provider) => Some(
                        crate::standing_grants::withheld_login_sentence(
                            orch,
                            settlement
                                .run_context
                                .as_ref()
                                .map(|ctx| ctx.run_id.as_str()),
                            provider,
                        )
                        .await,
                    ),
                    None => None,
                };
                append_executor_withheld_logins(
                    orch,
                    &metadata.executor_id,
                    &typed,
                    grant_hint.as_ref(),
                    &mut items,
                );
                if let (Some(cited), Some(ctx)) =
                    (settlement.cited.as_ref(), settlement.run_context.as_ref())
                {
                    let used: Vec<crate::standing_grants::UsedCommand> = items
                        .iter()
                        .map(|item| crate::standing_grants::UsedCommand {
                            command: item.header.clone(),
                            exit_code: item.exit_code.map(i64::from),
                        })
                        .collect();
                    crate::standing_grants::record_uses(orch, cited, &ctx.run_id, "batch", &used)
                        .await;
                }
                let (mut outcomes, took) = pace::time_batch(
                    items,
                    notes.pace.as_ref(),
                    metadata.duration_ms,
                    metadata.load_context.as_ref(),
                );
                for (index, command) in refused {
                    if let Some(outcome) = outcomes.get_mut(index) {
                        outcome.body.push_str("\n\n");
                        outcome
                            .body
                            .push_str(&crate::authorization::fence::profile_refusal_offer(
                                orch,
                                &metadata.executor_id,
                                &command,
                            ));
                    }
                }
                if let Some(line) = notes.ran_on.as_mut() {
                    line.push(' ');
                    line.push_str(&took);
                }
                if let Some(line) = notes.ran_on_platform.as_mut() {
                    line.truncate(line.trim_end_matches('.').len());
                    line.push_str(" \u{b7} ");
                    line.push_str(took.strip_prefix("Took ").unwrap_or(&took));
                }
                (outcomes, mutation_delta, tracked_modifications, attribution)
            }
            Err(error) => {
                let commit = match (settlement.commit_msg.as_ref(), mutation_delta.as_ref()) {
                    (Some(_), Some(_)) => Some(settlement.earlier_landing().await),
                    _ => None,
                };
                let failure = RunFailure::Unreadable(UnreadableResult {
                    error: error.to_string(),
                    commit,
                });
                let checkout = metadata.checkout_settlement.as_ref();
                let mut text = failure.text();
                for note in checkout_notes(
                    checkout,
                    settlement.commit_msg.is_some() && mutation_delta.is_none(),
                ) {
                    text.push_str("\n\n");
                    text.push_str(&note);
                }
                return SettledRunBatch::failure(text, failure.status())
                    .with_checkout_settlement(checkout);
            }
        };
    let notes = PlacementNotes {
        scratch: scratch_note,
        ..notes
    };
    let mut settled = off_frame(|| {
        settle_run_batch(
            orch,
            settlement,
            residence,
            outcomes,
            routed_delta,
            routed_tracked_modifications,
            publication_request.as_ref(),
            Some(&notes),
            Some(&metadata),
        )
    })
    .await;
    if !settled.suspended {
        settled.text.push_str(&attribution);
    }
    settled
}

impl RunBatchSettlement {
    async fn earlier_landing(&self) -> CommitLanding {
        let Some(prior) = self.prior_publication.as_ref() else {
            return CommitLanding::NotLanded;
        };
        match self.logical_resolution.as_ref() {
            Some(resolution) => {
                batch_landing(
                    &resolution.repository_path,
                    &resolution.rev,
                    &prior.request_id,
                    prior.since_ms,
                )
                .await
            }
            None => CommitLanding::Unknown,
        }
    }
}

impl PersistedSettlement {
    pub(super) async fn earlier_landing(&self, request_id: &str, since_ms: i64) -> CommitLanding {
        match self.resolution.as_ref() {
            Some(resolution) => {
                batch_landing(
                    &resolution.repository_path,
                    &resolution.rev,
                    request_id,
                    since_ms,
                )
                .await
            }
            None => CommitLanding::Unknown,
        }
    }
}

pub(super) fn unreadable_output(outcome: &CellOutcome) -> bool {
    matches!(outcome, CellOutcome::Completed { output, .. }
        if serde_json::from_str::<Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>>(output).is_err())
}

async fn compile_footer(
    orch: &Orchestrator,
    coordinates: Option<&super::super::branch::RunCompileCoordinates>,
    bound_attempt: Option<&str>,
    attempt: &str,
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) -> String {
    let Some(coordinates) = coordinates.filter(|_| bound_attempt == Some(attempt)) else {
        return String::new();
    };
    let Ok(db) = cairn_core_base::routing::routing_db_for_id(&orch.db, &coordinates.project).await
    else {
        return String::new();
    };
    let mut footer = String::new();
    let mut seen = std::collections::HashSet::new();
    for item in items {
        let Some(platform) = failed_compile_platform(item) else {
            continue;
        };
        let advisory = crate::execution::checks_base_compile::run_advisory(
            orch,
            &db,
            &coordinates.project,
            &coordinates.base_ref,
            &coordinates.base,
            &coordinates.head,
            platform,
            &item.body,
        )
        .await;
        if let Some(advisory) = advisory {
            let line = advisory.run_line();
            if seen.insert(advisory.incident_uri) {
                footer.push_str("\n\n");
                footer.push_str(&line);
            }
        }
    }
    footer
}

#[doc(hidden)]
pub fn failed_compile_platform(
    item: &cairn_common::executor_protocol::ProcessBatchItemOutcome,
) -> Option<&str> {
    (!item.succeeded
        && !item.suspended
        && !item.timed_out
        && item.stop.is_none()
        && item.teardown.is_none()
        && item.profile_refusal.is_none()
        && item.sandbox_denials.is_empty()
        && item.exit_code.is_some_and(|code| (1..128).contains(&code)))
    .then_some(item.verdict_platform.as_deref())
    .flatten()
}

pub(super) async fn adopted_compile_footer(
    orch: &Orchestrator,
    persisted: Option<&PersistedSettlement>,
    outcome: &CellOutcome,
) -> String {
    let (
        Some(persisted),
        CellOutcome::Completed {
            attempt_id, output, ..
        },
    ) = (persisted, outcome)
    else {
        return String::new();
    };
    let Ok(items) = serde_json::from_str::<
        Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
    >(output) else {
        return String::new();
    };
    compile_footer(
        orch,
        persisted.compile_coordinates.as_ref(),
        persisted.compile_attempt.as_deref(),
        attempt_id,
        &items,
    )
    .await
}

#[doc(hidden)]
pub fn headline(notes: &PlacementNotes, all_succeeded: bool) -> Option<&str> {
    let ran_on = notes.ran_on.as_deref()?;
    match notes.ran_on_platform.as_deref() {
        Some(platform) if all_succeeded => Some(platform),
        _ => Some(ran_on),
    }
}

fn adopted_ran_on(machine: &str, unfenced: Option<&UnfencedMachine>) -> String {
    let ran_on = format!("Ran on **{machine}**; its result reached Cairn after Cairn restarted.");
    match unfenced {
        Some(unfenced) => format!("{ran_on} {}", unfenced.note()),
        None => ran_on,
    }
}

#[doc(hidden)]
pub async fn settle_adopted_result(
    orch: &Orchestrator,
    request_id: &str,
    persisted: &PersistedSettlement,
    started_ms: i64,
    outcome: CellOutcome,
    machine: &str,
) -> (String, String) {
    let (settlement, residence) =
        RunBatchSettlement::reconstruct(orch, request_id, persisted, started_ms).await;
    let notes = PlacementNotes {
        ran_on: Some(adopted_ran_on(machine, persisted.unfenced.as_ref())),
        ..PlacementNotes::default()
    };
    // WHY: a machine answers `Cancelled` only after a cancel was recorded on
    // the batch's durable settlement, so that record names it.
    let cancelled = persisted
        .cancelled
        .as_ref()
        .map(|cancel| cancel.detail(persisted.commits(), false));
    let handle = detached::handle_for(orch, request_id).await;
    let settled = settle_routed_run_batch(
        orch,
        &handle,
        &settlement,
        residence,
        outcome,
        None,
        cancelled,
        notes,
        None,
    )
    .await;
    let verdict = settled.verdict.clone();
    (
        BatchAnswer::from_envelope(settled_envelope(settled)).resume_text,
        verdict,
    )
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn settle_adopted_result_for_test(
    orch: &Orchestrator,
    request_id: &str,
    persisted: &PersistedSettlement,
    started_ms: i64,
    outcome: CellOutcome,
    machine: &str,
) -> (String, String) {
    settle_adopted_result(orch, request_id, persisted, started_ms, outcome, machine).await
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub use super::settle_adopted_result_for_test;

    pub async fn settle_routed_result(
        orch: &Orchestrator,
        request_id: &str,
        persisted: &PersistedSettlement,
        item_count: usize,
        outcome: CellOutcome,
    ) -> SettledRunBatch {
        let (mut settlement, residence) =
            RunBatchSettlement::reconstruct(orch, request_id, persisted, 0).await;
        settlement.item_count = item_count;
        let handle = detached::handle_for(orch, request_id).await;
        settle_routed_run_batch(
            orch,
            &handle,
            &settlement,
            residence,
            outcome,
            None,
            None,
            PlacementNotes::default(),
            None,
        )
        .await
    }

    pub fn residency_refusal(outcome: &CellOutcome) -> (String, bool) {
        let text = failure_without_result("handle", outcome, None, true, None)
            .expect("a refusal is a failure")
            .text();
        (text, grant_left_without_result(outcome))
    }

    pub fn grant_left_without_result(outcome: &CellOutcome) -> bool {
        cairn_fleet::execution_lifetime::grant_left_without_result(outcome)
    }

    pub async fn release_branch(orch: &Orchestrator, settlement: &RunBatchSettlement) {
        release_branch_after_barrier(orch, settlement).await;
    }

    pub fn check_wait_ended(by: &str) -> String {
        check_wait_ended_note(by)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Unpublished<'a> {
    pub(super) reason: &'a str,
    pub(super) landing_known: bool,
}

pub(crate) fn compose_adopted_result(
    handle: &str,
    outcome: &CellOutcome,
    machine: &str,
    unfenced: Option<&UnfencedMachine>,
    unpublished: Option<Unpublished<'_>>,
) -> (String, String) {
    let notes = PlacementNotes {
        ran_on: Some(adopted_ran_on(machine, unfenced)),
        ..PlacementNotes::default()
    };
    if let Some(text) =
        settled_failure_text(handle, outcome, None, unpublished.is_some(), None, &notes)
    {
        let verdict = detached::verdict_from_text(&text);
        return (text, verdict);
    }
    let CellOutcome::Completed {
        output,
        mutation_delta,
        metadata,
        ..
    } = outcome
    else {
        unreachable!("failure_without_result answers every outcome but a completion");
    };
    let checkout = metadata.checkout_settlement.as_ref();
    let notes = bounded_checkout_notes(checkout, unpublished.is_some() && mutation_delta.is_none());
    let ran_on = format!("{}\n\n", adopted_ran_on(machine, unfenced));
    let failure = unpublished.map(|unpublished| {
        let sealed = match mutation_delta.as_deref() {
            Some(delta) => format!(
                "the commands ran and sealed commit {} on {machine}",
                &delta.delta_commit[..delta.delta_commit.len().min(12)]
            ),
            None => format!("the commands ran on {machine}"),
        };
        let reason = if checkout.is_some_and(|checkout| checkout.publication_failure.is_some()) {
            "its executor could not save its changes, as reported below"
        } else {
            unpublished.reason
        };
        if mutation_delta.is_some() && !unpublished.landing_known {
            return RunFailure::LandingUnknown(format!(
                "{sealed}, and Cairn cannot tell whether that commit landed. It could not publish it now because {reason}. Its `commit_msg` may have landed before Cairn restarted, so look for that message in `cairn:@/vcs/log` and read the files before re-running the batch."
            ));
        }
        RunFailure::NotPublished(format!(
            "{sealed}, but it was not published because {reason}. Re-run the batch with its commit_msg to publish its changes; nothing it made is on the branch."
        ))
    });
    let (outcomes, mut composed) = match serde_json::from_str::<
        Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
    >(output)
    {
        Ok(items) => {
            let (outcomes, _) = pace::time_batch(items, None, metadata.duration_ms, None);
            let opening = match &failure {
                Some(failure) => Some(failure.text()),
                None => failure_summary(&item_statuses(&outcomes, outcomes.len())),
            };
            let framing =
                ran_on.len() + notes.len() + opening.map_or(0, |line| line.len() + "\n\n".len());
            // WHY: this text opens a notice whose reader's backend is unknown
            // here, so it fits the smallest declared delivery limit.
            let budget = RunOutputBudget::Context {
                byte_ceiling: SMALLEST_DECLARED_DELIVERY_BYTES.saturating_sub(framing),
            };
            let body = compose_run_output(&outcomes, budget).output();
            (outcomes, body)
        }
        Err(error) => {
            let failure = RunFailure::Unreadable(UnreadableResult {
                error: error.to_string(),
                commit: mutation_delta.as_ref().map(|_| CommitLanding::Unknown),
            });
            let settled = SettledRunBatch::failure(
                format!(
                    "{}\n\n{}{notes}",
                    failure.text(),
                    adopted_ran_on(machine, unfenced)
                ),
                failure.status(),
            )
            .with_checkout_settlement(checkout);
            return (settled.text, settled.verdict);
        }
    };
    if composed.is_empty() {
        composed.push_str("(no output)");
    }
    composed.prepend(&ran_on);
    composed.push_str(&notes);
    let Some(failure) = failure else {
        let count = outcomes.len();
        let settled =
            SettledRunBatch::settled(composed, outcomes, count).with_checkout_settlement(checkout);
        let verdict = settled.verdict.clone();
        return (
            BatchAnswer::from_envelope(settled_envelope(settled)).resume_text,
            verdict,
        );
    };
    let settled = SettledRunBatch::failure(
        format!("{}\n\n{}", failure.text(), composed.text()),
        failure.status(),
    )
    .with_checkout_settlement(checkout);
    (settled.text, settled.verdict)
}

#[doc(hidden)]
pub fn refusal_under_default(
    outcome: &CellOutcome,
    default: Option<&cairn_fleet::placement_default::PlacementDefault>,
    text: String,
) -> String {
    match outcome {
        CellOutcome::Unavailable { .. } => with_default_suffix(default, text),
        _ => text,
    }
}

fn carried_commit<'a>(
    execution: Option<&'a cairn_common::executor_protocol::CellExecutionMeta>,
    request: Option<&CellRequest>,
) -> Option<&'a str> {
    let requested = request?.base_commit.as_str();
    execution?
        .checkout_commit
        .as_deref()
        .filter(|commit| *commit != requested)
}

fn ran_against_line(
    label: &str,
    carried: Option<&str>,
    cell_origin: Option<&cairn_common::executor_protocol::CellOrigin>,
) -> String {
    let mut line = match carried {
        Some(commit) => format!(
            "ran against {}, which the cell's checkout carried instead of the requested {label}",
            cairn_core_base::merge_requests::snapshot::short_commit(commit)
        ),
        None => format!("ran against {label}"),
    };
    if let Some(origin) = cell_origin {
        line.push_str(", ");
        line.push_str(&origin.describe());
    }
    line
}

fn environment_rebuild_note(orch: &Orchestrator, s: &RunBatchSettlement) -> Option<String> {
    let context = s.run_context.as_ref()?;
    let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
        job_id: context.job_id.clone(),
    };
    let eviction = orch.fleet.take_environment_eviction(&holder)?;
    Some(environment_rebuild_text(&eviction))
}

#[doc(hidden)]
pub fn environment_rebuild_text(
    eviction: &cairn_fleet::residency_store::EnvironmentEviction,
) -> String {
    let why = match &eviction.cause {
        cairn_fleet::residency_store::EvictionCause::Disconnected { absent_ms } => format!(
            "disconnected {} ago and did not come back",
            cairn_fleet::residency_store::describe_quiet_ms(*absent_ms)
        ),
        cairn_fleet::residency_store::EvictionCause::Silent { silent_ms, .. } => format!(
            "stopped answering for {} while still connected",
            cairn_fleet::residency_store::describe_quiet_ms(*silent_ms)
        ),
        cairn_fleet::residency_store::EvictionCause::CannotPrepareProject {
            project_id,
            detail,
        } => {
            format!("cannot prepare cells for {project_id} ({detail})")
        }
        cairn_fleet::residency_store::EvictionCause::Drained => {
            "is drained by an operator and nothing live held the environment there".to_string()
        }
        cairn_fleet::residency_store::EvictionCause::CannotFence { detail } => {
            format!("cannot run fenced processes ({detail})")
        }
    };
    let lost = match (&eviction.cause, eviction.lost_processes.as_slice()) {
        (cairn_fleet::residency_store::EvictionCause::Drained, []) => {
            "uncommitted files and installed packages".to_string()
        }
        (_, []) => {
            "uncommitted files, installed packages, and terminals or REPLs from earlier batches"
                .to_string()
        }
        (_, processes) => format!(
            "uncommitted files, installed packages, and {}",
            processes.join(", ")
        ),
    };
    format!(
        "Note: this job's execution environment was rebuilt. The machine holding the previous one (**{}**) {why}, so a fresh checkout of your branch was materialized. Committed work is intact; {lost} did not survive.",
        eviction.executor
    )
}

#[doc(hidden)]
pub fn discarded_tracked_work<'a>(
    evidence: impl IntoIterator<Item = &'a cairn_common::executor_protocol::TrackedModificationEvidence>,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    let mut paths = std::collections::BTreeSet::new();
    let mut index_restore_failures = std::collections::BTreeSet::new();
    for evidence in evidence {
        paths.extend(evidence.paths.iter().cloned());
        index_restore_failures.extend(evidence.index_restore_failure.iter().cloned());
    }
    (paths, index_restore_failures)
}

fn index_restore_failure_note(failure: &str) -> String {
    format!(
        "The worktree was restored but its staging was not ({failure}); check `git diff --cached` before the next batch."
    )
}

#[doc(hidden)]
pub fn home_discard_message(
    paths: &std::collections::BTreeSet<String>,
    index_restore_failures: &std::collections::BTreeSet<String>,
) -> String {
    let mut message = "Discarded (no commit_msg)".to_string();
    if !paths.is_empty() {
        message.push_str(": ");
        message.push_str(&paths.iter().cloned().collect::<Vec<_>>().join(", "));
    }
    for failure in index_restore_failures {
        message.push_str("\n\n");
        message.push_str(&index_restore_failure_note(failure));
    }
    message
}

pub(crate) fn check_wait_ended_note(by: &str) -> String {
    format!(
        "when:write checks: the wait for them was ended by a cancel from {by}. The commit above stands. The checks keep running, and their summary reaches this job as a message when they finish."
    )
}

pub(crate) async fn release_branch_after_barrier(orch: &Orchestrator, s: &RunBatchSettlement) {
    let (Some(_), Some(request)) = (s.commit_msg.as_ref(), s.routed_request.as_ref()) else {
        return;
    };
    let db = match run_context::lookup_run_routed(&orch.db, &s.request).await {
        Ok((_, db)) => db,
        Err(error) => {
            log::warn!(
                "run batch {} published, but its branch hold could not be located to release ({error}); it releases when its call answers",
                request.request_id
            );
            return;
        }
    };
    if let Err(error) = detached::release_published(orch, &db, &request.request_id).await {
        log::warn!(
            "run batch {} published, but its branch hold was not released ({error}); it releases when its call answers",
            request.request_id
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn settle_run_batch(
    orch: &Orchestrator,
    s: &RunBatchSettlement,
    residence: BatchResidence,
    mut outcomes: Vec<ItemOutcome>,
    routed_delta: Option<Box<cairn_common::executor_protocol::MutationDelta>>,
    routed_tracked_modifications: Option<
        cairn_common::executor_protocol::TrackedModificationEvidence,
    >,
    publication_request: Option<&CellRequest>,
    notes: Option<&PlacementNotes>,
    execution: Option<&cairn_common::executor_protocol::CellExecutionMeta>,
) -> SettledRunBatch {
    if batch_is_suspended(&outcomes) {
        return SettledRunBatch::suspended();
    }
    for outcome in &mut outcomes {
        let mut body = outcome.take_anchored();
        cairn_core_base::durable_content::images::promote_images(&orch.db, &s.request, &mut body)
            .await;
        outcome.put_anchored(body);
    }
    // WHY: trailing, because the composer keeps an item's tail when it caps one.
    for (index, note) in &s.machine_notes {
        if let Some(outcome) = outcomes.get_mut(*index) {
            let mut body = outcome.take_anchored();
            body.truncate(body.text().trim_end().len());
            if !body.is_empty() {
                body.push_str("\n");
            }
            body.push_str(note);
            outcome.put_anchored(body);
        }
    }
    crate::callback::final_delivery::claim_final_reminders(
        orch,
        run_structure_bytes(&outcomes),
        outcomes.iter().any(|outcome| !outcome.images.is_empty()),
    )
    .await;
    let composed = compose_run_output(&outcomes, run_budget_for(orch, &s.request));
    let mut result = composed.output();
    let over_ceiling = composed.over_ceiling;
    cairn_core_base::durable_content::images::cite_stored_images(&mut result);
    if let Some(label) = &s.revision_label {
        let line = ran_against_line(
            label,
            carried_commit(execution, s.routed_request.as_ref()),
            execution.and_then(|execution| execution.cell_origin.as_ref()),
        );
        result.prepend(&format!("{line}\n\n"));
    }
    if !s.verdict_only
        && s.commit_msg.is_none()
        && notes.is_some_and(|notes| notes.ran_on.is_some())
    {
        if let (Some(captured), Some(request)) =
            (s.logical_resolution.as_ref(), s.routed_request.as_ref())
        {
            let previous = s.snapshot_attribution.lock().unwrap().clone();
            let attribution = match previous {
                Some(attribution) => attribution,
                None => {
                    let current =
                        cairn_vcs::resolve_coordinate(&captured.repository_path, &captured.rev)
                            .await;
                    if let Err(error) = &current {
                        log::warn!("could not resolve batch settlement head: {error}");
                    }
                    let carried = carried_commit(execution, Some(request));
                    SnapshotAttribution {
                        ran_commit: carried.unwrap_or(&request.base_commit).to_string(),
                        requested_commit: carried.map(|_| request.base_commit.clone()),
                        branch: captured.rev.clone(),
                        current_commit: current.ok(),
                    }
                }
            };
            *s.snapshot_attribution.lock().unwrap() = Some(attribution.clone());
            if let Ok((_, db)) = run_context::lookup_run_routed(&orch.db, &s.request).await {
                if let Err(error) =
                    detached::record_snapshot(&db, &request.request_id, &attribution).await
                {
                    log::warn!("could not persist batch snapshot attribution: {error}");
                }
            }
            result.prepend(&format!("{}\n\n", attribution.line()));
        }
    }
    let all_succeeded = outcomes.iter().all(|outcome| outcome.succeeded);
    if let Some(line) = notes.and_then(|notes| headline(notes, all_succeeded)) {
        if result.is_empty() {
            result.push_str("(no output)");
        }
        result.prepend(&format!("{line}\n\n"));
    }
    let residence_note = notes.and_then(PlacementNotes::executed);
    let checkout_settlement = execution.and_then(|meta| meta.checkout_settlement.as_ref());
    let cleanup_failed =
        checkout_settlement.is_some_and(|settlement| settlement.cleanup_failure.is_some());
    let (modified_paths, index_restore_failures) = discarded_tracked_work(
        routed_tracked_modifications.iter().chain(
            outcomes
                .iter()
                .filter_map(|outcome| outcome.tracked_modifications.as_ref()),
        ),
    );

    for note in checkout_notes(
        checkout_settlement,
        s.commit_msg.is_some() && routed_delta.is_none(),
    ) {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(&note);
    }
    if s.discards_tracked_changes(residence) {
        if !modified_paths.is_empty() {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            let discard = if cleanup_failed {
                "checkout cleanup was not verified"
            } else {
                "the mutation was discarded when the batch ended"
            };
            result.push_str(&format!(
                "Verdict-only run modified {} tracked path(s); {discard}: {}",
                modified_paths.len(),
                modified_paths
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        for failure in &index_restore_failures {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(&index_restore_failure_note(failure));
        }
        if let Some(note) = environment_rebuild_note(orch, s) {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(&note);
        }
        if let Some(note) = &residence_note {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(note);
        }
        if !s.cd_advisory.is_empty() {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(&s.cd_advisory);
        }
        if let Some(tip) = s.interpreter_tip {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(tip);
        }
        if result.is_empty() {
            result.push_str("(no output)");
        }
        return SettledRunBatch::settled(result, outcomes, s.item_count)
            .with_checkout_settlement(checkout_settlement)
            .with_over_ceiling(over_ceiling);
    }

    let all_ok = outcomes.iter().all(|o| o.succeeded);
    let checkout_path = std::path::Path::new(&s.cwd);
    let author = match s.commit_msg.as_deref() {
        Some(_) => s
            .run_context
            .as_ref()
            .and_then(|ctx| orch.resolve_git_identity_for_project(Some(&ctx.project_id)))
            .map(|(name, email)| PublicationIdentity::new(name, email)),
        None => None,
    };
    // WHY: held deltas settle only after the store lock is released, because
    // their remaining rungs include an origin push.
    let mut drained = Vec::new();
    let mut sealed: Option<SealedPublication> = None;
    let barrier = match s.logical_resolution.as_ref() {
        // WHY: the prepared barrier releases the store lock before it returns,
        // so nothing below (staging cleanup, patch capture, origin push) holds it.
        Some(resolution) => {
            let routed = match s.commit_msg.as_deref() {
                Some(message) => {
                    let (routed, barrier_drained, barrier_sealed) = logical_commit_barrier(
                        orch,
                        s,
                        resolution,
                        message,
                        routed_delta.as_deref(),
                        publication_request.or(s.routed_request.as_ref()),
                        author.as_ref(),
                    )
                    .await;
                    drained = barrier_drained;
                    sealed = barrier_sealed;
                    routed
                }
                None => None,
            };
            match routed {
                None => CommitBarrierOutcome {
                    message: if (routed_delta.is_some() || routed_tracked_modifications.is_some())
                        && s.commit_msg.is_none()
                    {
                        if cleanup_failed {
                            let paths = modified_paths
                                .iter()
                                .cloned()
                                .collect::<Vec<_>>()
                                .join(", ");
                            if paths.is_empty() {
                                String::new()
                            } else {
                                format!("Run modified tracked paths; checkout cleanup was not verified: {paths}")
                            }
                        } else {
                            home_discard_message(&modified_paths, &index_restore_failures)
                        }
                    } else {
                        String::new()
                    },
                    worktree_changed: false,
                    committed: false,
                },
                Some(Ok(publication)) => {
                    let SlotPublication {
                        consume_receipt,
                        mut outcome,
                    } = publication;
                    outcome.capture_patch(&resolution.object_repository_path);
                    if consume_receipt {
                        if let Some(delta) = routed_delta.as_ref() {
                            if let Err(error) = finalize_delta_receipt(orch, delta) {
                                log::warn!(
                                    "delta upload {:?} staging cleanup failed: {error}",
                                    delta
                                        .upload_receipt
                                        .as_ref()
                                        .map(|receipt| &receipt.receipt_id)
                                );
                            }
                        }
                    }
                    let routed = run_context::lookup_run_routed(&orch.db, &s.request)
                        .await
                        .ok();
                    match outcome {
                        SlotPublicationOutcome::AlreadyLanded { head } => CommitBarrierOutcome {
                            message: format!(
                                "The branch already carries this batch's changes at {head}, so nothing new was committed."
                            ),
                            worktree_changed: false,
                            committed: false,
                        },
                        SlotPublicationOutcome::PublishedEarlier { head, export } => {
                            let rungs = climb_landing_rungs(
                                orch,
                                &LandingRungs {
                                    project_id: &resolution.project_id,
                                    store_dir: &resolution.repository_path,
                                    branch: &resolution.rev,
                                    routed: routed.as_ref().map(|(run, db)| RoutedLanding {
                                        job_id: &run.job_id,
                                        project_id: &run.project_id,
                                        db,
                                    }),
                                    admission: crate::orchestrator::BatchAdmission::of(
                                        sealed.as_ref(),
                                    ),
                                },
                                &head,
                                export,
                            )
                            .await;
                            let mut message = match rungs.published {
                                Err(error) => format!(
                                    "⚠️ {}",
                                    cairn_core_base::git::unpublished_commit_message(&head, &error)
                                ),
                                Ok(()) => commit_barrier::committed_changes_line(
                                    commit_barrier::CommittedChanges {
                                        sha: &head,
                                        stat: None,
                                        item_failed: !all_ok,
                                        notes: vec![
                                            "an earlier Cairn process published this batch before it ended, so it was not published again".into(),
                                        ],
                                    },
                                ),
                            };
                            message.push_str(&rungs.warnings);
                            CommitBarrierOutcome {
                                message,
                                worktree_changed: false,
                                committed: true,
                            }
                        }
                        SlotPublicationOutcome::Published {
                            landed,
                            export,
                            patch,
                            patch_unavailable,
                            integration,
                            ..
                        } => {
                            if patch_unavailable.is_none() {
                                if let Some((run, db)) = routed.as_ref() {
                                    crate::routes::file_changes::record_file_changes(
                                        orch,
                                        db.clone(),
                                        &run.job_id,
                                        &crate::routes::file_changes::file_changes_from_patch(
                                            &patch,
                                        ),
                                    )
                                    .await;
                                }
                            }
                            let rungs = climb_landing_rungs(
                                orch,
                                &LandingRungs {
                                    project_id: &resolution.project_id,
                                    store_dir: &resolution.repository_path,
                                    branch: &resolution.rev,
                                    routed: routed.as_ref().map(|(run, db)| RoutedLanding {
                                        job_id: &run.job_id,
                                        project_id: &run.project_id,
                                        db,
                                    }),
                                    admission: crate::orchestrator::BatchAdmission::of(
                                        sealed.as_ref(),
                                    ),
                                },
                                &landed.head,
                                export,
                            )
                            .await;
                            let mut message = match rungs.published {
                                Err(error) => format!(
                                    "⚠️ {}",
                                    cairn_core_base::git::unpublished_commit_message(&landed.head, &error)
                                ),
                                Ok(()) => {
                                    let mut notes = Vec::new();
                                    if let Some(error) = patch_unavailable.as_deref() {
                                        notes.push(format!("line counts unavailable: {error}"));
                                    }
                                    notes.extend(landed.amend_note.clone());
                                    if let Some(note) = integration.as_ref() {
                                        let mut moved = format!(
                                            "the branch moved to {} while this batch ran; these changes were merged onto it",
                                            note.head
                                        );
                                        if note.amend_converted {
                                            moved.push_str(
                                                ", and the amend was recorded as a new commit because the \
                                                 branch's own commit is no longer the one this batch built on",
                                            );
                                        }
                                        notes.push(moved);
                                    }
                                    commit_barrier::committed_changes_line(
                                        commit_barrier::CommittedChanges {
                                            sha: &landed.head,
                                            stat: Some(commit_barrier::aggregate_diff_stat(&patch)),
                                            item_failed: !all_ok,
                                            notes,
                                        },
                                    )
                                }
                            };
                            message.push_str(&rungs.warnings);
                            CommitBarrierOutcome {
                                message,
                                worktree_changed: false,
                                committed: true,
                            }
                        }
                    }
                }
                Some(Err(error)) => {
                    let message = format!("⚠️ {error}");
                    if let (
                        SlotPublicationError::Held {
                            consume_receipt: true,
                            ..
                        },
                        Some(delta),
                    ) = (&error, routed_delta.as_ref())
                    {
                        if let Err(error) = finalize_delta_receipt(orch, delta) {
                            log::warn!(
                                "held delta upload {:?} staging cleanup failed: {error}",
                                delta
                                    .upload_receipt
                                    .as_ref()
                                    .map(|receipt| &receipt.receipt_id)
                            );
                        }
                    }
                    CommitBarrierOutcome {
                        message,
                        worktree_changed: false,
                        committed: false,
                    }
                }
            }
        }
        None => run_commit_barrier(
            s.vcs
                .as_ref()
                .expect("ambient run resolves a physical VCS")
                .as_ref(),
            checkout_path,
            s.commit_msg.as_deref(),
            all_ok,
            s.status_before.as_ref(),
            author.as_ref(),
            s.marker_escape.as_deref(),
        ),
    };
    if barrier.worktree_changed {
        let _ = orch.services.emitter.emit(
            "worktree-changed",
            serde_json::json!({"checkout_path": s.cwd.clone()}),
        );
    }
    let committed = barrier.committed || held::any_landed(&drained);
    for note in held::settle_drained(
        orch,
        drained,
        crate::orchestrator::BatchAdmission::of(sealed.as_ref()),
    )
    .await
    {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(&note);
    }
    if !barrier.message.is_empty() {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(&barrier.message);
    }
    release_branch_after_barrier(orch, s).await;
    if committed {
        if let Some(ctx) = s.run_context.as_ref() {
            crate::execution::checks::cancel_stale_review_on_branch_advance(
                orch,
                &ctx.job_id,
                crate::execution::checks::BranchAdvance::Commit,
            )
            .await;
        }
        let checks = crate::execution::checks::run_write_checks_after_seal(
            orch,
            s.run_context.as_ref(),
            &s.cwd,
            &s.tool_use_id,
            crate::execution::checks::WriteCheckTarget::CurrentHead,
        );
        let control = s
            .routed_request
            .as_ref()
            .and_then(|request| detached::live_control(&request.request_id));
        let summary = match control {
            Some(control) => tokio::select! {
                biased;
                summary = checks => summary,
                by = control.check_wait_ended() => Some(check_wait_ended_note(&by)),
            },
            None => checks.await,
        };
        if let Some(summary) = summary {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(&summary);
        }
    }
    if s.run_context.is_none()
        && s.commit_msg.is_some()
        && !cairn_core_base::jj::is_jj_dir(checkout_path)
    {
        let note = "Note: this checkout is not yours to commit to, so the commands ran but nothing was committed.";
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(note);
    }

    if let Some(note) = environment_rebuild_note(orch, s) {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(&note);
    }
    if let Some(note) = &residence_note {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(note);
    }
    if !s.cd_advisory.is_empty() {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(&s.cd_advisory);
    }
    if let Some(tip) = s.interpreter_tip {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str(tip);
    }

    if result.is_empty() {
        result.push_str("(no output)");
    }
    SettledRunBatch::settled(result, outcomes, s.item_count)
        .with_checkout_settlement(checkout_settlement)
        .with_over_ceiling(over_ceiling)
}

#[doc(hidden)]
pub fn batch_is_suspended(outcomes: &[ItemOutcome]) -> bool {
    outcomes.iter().any(|outcome| outcome.suspended)
}

pub fn profile_refused_commands(
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
    typed: &[Option<String>],
) -> Vec<(usize, String)> {
    items
        .iter()
        .enumerate()
        .filter(|(_, item)| item.profile_refusal.is_some())
        .filter_map(|(index, _)| Some((index, typed.get(index)?.clone()?)))
        .collect()
}

#[doc(hidden)]
pub fn append_executor_withheld_logins(
    orch: &Orchestrator,
    executor: &str,
    typed: &[Option<String>],
    grant_hint: Option<&crate::standing_grants::GrantHint>,
    items: &mut [cairn_common::executor_protocol::ProcessBatchItemOutcome],
) {
    for (index, item) in items.iter_mut().enumerate() {
        let tools = cairn_common::signed_in_tool::WITHHELD_FROM_FENCED_RUNS;
        let offer = || {
            typed.get(index).and_then(Option::as_deref).map(|command| {
                crate::authorization::fence::withheld_login_offer(orch, executor, command)
            })
        };
        if let Some(provider) = item.withheld_login_provider.as_deref() {
            if let Some(tool) = tools.iter().copied().find(|tool| tool.provider == provider) {
                let route = match grant_hint {
                    Some(hint) if hint.held => WithheldLoginRoute::StandingGrant(&hint.sentence),
                    _ => offer().map_or(
                        WithheldLoginRoute::NoShellCommand,
                        WithheldLoginRoute::RunRequest,
                    ),
                };
                append_withheld_login(&mut item.body, tool, route);
                if let Some(hint) = grant_hint.filter(|hint| !hint.held) {
                    item.body.push_str("\n\n");
                    item.body.push_str(&hint.sentence);
                }
            }
            continue;
        }

        let Some(refusal_end) = tools.iter().find_map(|tool| {
            let refusal = cairn_sandbox::withheld_login_refusal(tool);
            Some(item.body.rfind(&refusal)? + refusal.len())
        }) else {
            continue;
        };
        let offer = offer();
        let tail = &item.body[refusal_end..];
        let already_offered = tail.contains("fenced_command");
        let false_lead_in = !offer.as_ref().is_some_and(|offer| offer.ready)
            && tail
                .strip_prefix(RUN_REQUEST_LEAD_IN)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('\n'));
        if false_lead_in {
            item.body
                .replace_range(refusal_end..refusal_end + RUN_REQUEST_LEAD_IN.len(), "");
        }
        if already_offered {
            continue;
        }
        let note = match &offer {
            Some(offer) => offer.text.as_str(),
            None if false_lead_in => NO_SHELL_COMMAND_TO_REQUEST,
            None => continue,
        };
        item.body.push_str("\n\n");
        item.body.push_str(note);
    }
}

const RUN_REQUEST_LEAD_IN: &str =
    " To run this command as the operator, file the run request below.";
const NO_SHELL_COMMAND_TO_REQUEST: &str = "A signed-in fenced_command run request is unavailable for this item: it has no original shell command.";

pub enum WithheldLoginRoute<'a> {
    StandingGrant(&'a str),
    RunRequest(crate::authorization::fence::CommandRequestOffer),
    NoShellCommand,
}

pub fn append_withheld_login(
    body: &mut String,
    tool: &cairn_common::signed_in_tool::SignedInTool,
    route: WithheldLoginRoute<'_>,
) {
    body.push_str("\n\n");
    body.push_str(&cairn_sandbox::withheld_login_refusal(tool));
    if matches!(&route, WithheldLoginRoute::RunRequest(offer) if offer.ready) {
        body.push_str(RUN_REQUEST_LEAD_IN);
    }
    body.push_str("\n\n");
    body.push_str(match &route {
        WithheldLoginRoute::StandingGrant(rerun) => rerun,
        WithheldLoginRoute::RunRequest(offer) => &offer.text,
        WithheldLoginRoute::NoShellCommand => NO_SHELL_COMMAND_TO_REQUEST,
    });
}

pub const RUN_BATCH_SUSPENDED_MARKER: &str =
    "Run handed off to durable suspend; still running. The same call resumes with this batch's completed result.";

pub(crate) fn run_batch_lost_to_restart_text(commits: bool) -> String {
    RunFailure::LostToRestart { commits }.text()
}

pub(crate) fn run_batch_lost_with_process_text(opening: &str, commits: bool) -> String {
    RunFailure::LostWithProcess {
        commits,
        opening: opening.to_string(),
    }
    .text()
}
