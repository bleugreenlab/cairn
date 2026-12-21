//! The shared settlement path for live and adopted run batches.

use super::commit_barrier::{self, run_commit_barrier, CommitBarrierOutcome};
use super::output::{
    collect_run_data, compose_run_output, failure_envelope, item_statuses, run_budget_for,
    run_envelope, run_envelope_with_data, run_structure_bytes, RunOutputBudget,
};
use super::records::{
    BatchResidence, PersistedSettlement, RunBatchSettlement, SnapshotAttribution, RUN_CANCELLED,
    RUN_NOT_EXECUTED, RUN_NOT_PUBLISHED, RUN_OUTCOME_UNKNOWN,
};
use super::types::{ItemOutcome, RunPayload};
use super::{detached, held, pace};
use crate::callback::types::parse_payload;
use crate::fleet::placement_default::with_default_suffix;
use crate::fleet::{CellOutcome, CellRequest};
use crate::orchestrator::Orchestrator;
use crate::runs::publication::{
    climb_landing_rungs, finalize_delta_receipt, logical_commit_barrier, LandingRungs,
    RoutedLanding, SealedPublication, SlotPublication, SlotPublicationError,
    SlotPublicationOutcome,
};
use cairn_common::read::run_failure_summary as failure_summary;
use cairn_core_base::run_context;
use cairn_platform::stack::off_frame;
use cairn_vcs::PublicationIdentity;

/// A failure of the run itself rather than of a command inside it.
///
/// Every such failure is composed here rather than at its return site. That is
/// what makes [`envelope_reports_run_failure`] exhaustive: an action run can only
/// classify an outcome by reading the envelope, so a site that formats its own
/// opening silently reports a failed run as a successful one. Adding a failure
/// mode means adding a variant, and the guard test matches exhaustively.
pub enum RunFailure {
    /// Nothing executed; there is nothing to inspect and nothing was committed.
    /// Only for a batch no attempt of which was ever granted to a machine.
    NotExecuted(String),
    /// The batch never produced a result and the record of whether it reached a
    /// machine could not be read. Says what `NotExecuted` says, minus the claim
    /// that nothing ran: that claim is only as good as the record behind it.
    Unaccounted(String),
    /// Granted to a machine that never answered for it. Its commands may have
    /// run, so this never says they did not.
    DispatchedWithoutResult(BatchWithoutResult),
    /// Commands ran, but their result could not be accepted or committed.
    NotPublished(String),
    /// Abandoned before it finished. The detail names why when the abandonment
    /// was the runner's own decision (the batch ceiling); a user stop or an
    /// executor cancel carries none.
    Cancelled(Option<String>),
    /// The host restarted under the batch. A batch's commit is published before
    /// its result is recorded, so one that carried a `commit_msg` may have landed
    /// even though its result is gone.
    LostToRestart { commits: bool },
    /// The agent process serving the batch ended while the host lived; `opening`
    /// says how. Its commit may have landed for the same reason.
    LostWithProcess { commits: bool, opening: String },
}

fn what_a_lost_batch_landed(commits: bool) -> &'static str {
    if commits {
        "Its `commit_msg` may have landed before its result was lost. Look for that message in `cairn:@/vcs/log` and read the files before re-running the batch."
    } else {
        "Nothing was committed. Re-run the batch if you still need it."
    }
}

impl RunFailure {
    /// The batch's typed status: how it ended without its items' results.
    pub fn status(&self) -> cairn_common::read::RunItemStatus {
        use cairn_common::read::{RunItemEnd, RunItemStatus};
        RunItemStatus::failed(match self {
            Self::NotExecuted(_) => RunItemEnd::NotRun,
            Self::Unaccounted(_)
            | Self::DispatchedWithoutResult(_)
            | Self::LostToRestart { .. }
            | Self::LostWithProcess { .. } => RunItemEnd::Lost,
            // Its commands ran to their end; only their result did not land.
            Self::NotPublished(_) => RunItemEnd::Exited,
            Self::Cancelled(_) => RunItemEnd::Cancelled,
        })
    }

    /// The whole answer for a batch that ended this way.
    pub fn envelope(&self) -> String {
        failure_envelope(self.text(), self.status())
    }

    /// The agent-facing text, always opening with one of [`RUN_FAILURE_OPENINGS`].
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
        }
    }
}

/// A batch granted to a machine that produced no result for it.
pub struct BatchWithoutResult {
    pub(crate) grant: cairn_fleet::execution_lifetime::GrantWithoutResult,
    /// What ended the wait, in the words of whoever composed the outcome.
    pub(crate) detail: String,
    /// Whether the batch carried a `commit_msg`, which was never applied.
    pub(crate) commits: bool,
}

impl BatchWithoutResult {
    /// Everything after the opening: where the batch went and when, what
    /// happened to that machine's connection since, what ended the wait, and
    /// what to check before running it again.
    ///
    /// The clock and the present are parameters so the text can be pinned in a
    /// test; production passes the host clock and the current instant.
    pub fn describe(&self, clock: &crate::clock::HostClock, now_unix_ms: u64) -> String {
        let grant = &self.grant;
        let mut text = format!(
            "it was handed to **{}** {}, and no result came back.",
            grant.executor_name,
            clock.age_millis(grant.granted_at_unix_ms as i64, now_unix_ms as i64),
        );
        // Drops, not reconnections: the claim's history records each link that
        // ended under it, and a link can end and stay down.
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

/// The failure for a batch that produced no result: a plain refusal when no
/// attempt of it was ever granted to a machine, and the dispatched account when
/// one was.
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

/// The failure for every routed outcome except a completion, which carries a
/// result to settle and answers `None`.
///
/// One function, so no arm can compose its own "nothing ran". Every outcome
/// that ends without a result goes through [`unexecuted_failure`] and with it
/// the account of any attempt that was granted.
pub fn failure_without_result(
    handle: &str,
    outcome: &CellOutcome,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
    commits: bool,
    ceiling: Option<String>,
) -> Option<RunFailure> {
    match outcome {
        CellOutcome::Completed { .. } => None,
        // The typed reason names executor internals an agent cannot act on, so
        // it goes to the log; the agent gets the fact that decides its next
        // move, which is first of all whether a machine was handed this batch.
        CellOutcome::Unavailable { reason, diagnostic } => {
            log::warn!("run batch ended without a result ({reason:?}): {diagnostic}");
            // Refused before a lease, so the agent is told plainly that the
            // batch can simply be run again.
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
        // Only an executor reports this, so it always follows a grant. Sealing
        // a command and uploading its delta are among its stages, so without
        // the grant's account it still may not say nothing ran.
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

/// The failure for a batch whose placement task itself died. Its record of
/// what it dispatched died with it, so this cannot say whether anything ran.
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

/// What the agent reads for a batch one of whose ITEMS suspended durably -- an
/// external MCP call awaiting its continuation, or a worktree-fence approval.
/// The whole batch re-drives on resume, so this answers for the whole call.
///
/// It names a call that is continuing and
/// never implies anyone declined it;
/// the transcript reads it as "still in flight" rather than as a verdict
/// (`src/components/chat/suspensionHandoff.ts`).
pub const RUN_ITEM_SUSPENDED_MARKER: &str =
    "Run suspended pending an item's own suspension; resume will continue once it is answered.";

/// A settled batch: the composed agent-facing text plus any image blocks, and
/// each item's typed result for programmatic callers.
pub struct SettledRunBatch {
    pub text: String,
    pub(crate) images: Vec<cairn_common::read::ImageBlock>,
    pub(crate) data: Option<Vec<serde_json::Value>>,
    /// The items a code-facing batch refused to return past its ceiling.
    pub(crate) over_ceiling: Option<cairn_common::read::OverCeiling>,
    pub suspended: bool,
    /// One phrase for how the batch ended, which a detached batch's notice
    /// states: "succeeded", "2 of 3 items failed", or the run's own failure.
    pub verdict: String,
    /// Each item's typed status ([`cairn_common::read::RunBatchEnvelope::items`]).
    pub(crate) items: Vec<cairn_common::read::RunItemStatus>,
    /// The batch's own status when it ended without its items.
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

    /// A batch that ran to `output` (its text with the items' images placed
    /// in it), carrying its items' data and statuses. A batch with a failed
    /// item opens with the line naming it, ahead of everything else.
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

    fn with_over_ceiling(mut self, over_ceiling: Option<cairn_common::read::OverCeiling>) -> Self {
        self.over_ceiling = over_ceiling;
        self
    }
}

/// What placement has to say about where a batch went, kept apart by what
/// each claim needs in order to be true.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlacementNotes {
    /// "Ran on **X** (os).", the machine that claimed the batch. True only of
    /// an outcome that executed there, which is the only kind that carries it.
    pub ran_on: Option<String>,
    pub ran_on_platform: Option<String>,
    /// Why a batch detached because its home cannot hold it, or because its
    /// home's executor is too old for it, ran where it did. True only of an
    /// outcome that executed there.
    pub ran_elsewhere: Option<String>,
    /// The batch was placed on a machine its measured memory exceeds. Set only
    /// once a machine claimed it, so it is true of every outcome after that,
    /// and it must survive a failure: that is the case that ends in an
    /// out-of-memory kill, and the one an operator most needs explained.
    pub above_ceiling: Option<String>,
    /// The job's environment is on a machine an operator drained, and the
    /// batch was placed there anyway because live work holds the environment
    /// (or nowhere else can take it). True of the placement, so it rides on
    /// every outcome: the batch that dies on a drained machine is the one an
    /// operator most needs explained.
    pub drained_home: Option<String>,
    /// What the node scratch's write-back reported. Only a batch that ran
    /// writes back, so it is true only of an outcome that executed.
    pub scratch: Option<String>,
    /// The batch named no machine, and a live process holding its node's
    /// scratch drew it to that machine, or could not. True of the placement,
    /// so it rides on every outcome: a batch that cannot run there must say
    /// why it was there.
    pub scratch_affinity: Option<String>,
    /// What the machine had learned to expect of each item, read before this
    /// run was learned from, so the result can say when an item ran far past
    /// it. Only a completed batch carries it.
    pub pace: Option<cairn_fleet::execution_lifetime::BatchPace>,
    /// The batch ran on a cell of its own because another batch occupied its
    /// job's home. True of the placement, so it rides on every outcome.
    pub hermetic: Option<String>,
    /// What the batch's measured run says about the admission it ran under:
    /// how long it waited to run alone, and a statement to make or correct
    /// next time (cairn/8888). Only a completed batch carries it.
    pub admission: Option<String>,
}

impl PlacementNotes {
    /// Everything, for an outcome that executed.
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

    /// Only what a claim makes true, for an outcome that may not have run.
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

/// A settled failure's text with whatever placement note its outcome can
/// truthfully carry: "Ran on X" only after the batch executed, and the
/// above-ceiling note after any claim. The failure itself, and whether it may
/// say nothing ran, is [`failure_without_result`]'s to decide.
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

/// [`settled_failure_text`] with the failure's typed status beside it.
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

/// The batch's own answer, as its task hands it to the call.
pub struct BatchAnswer {
    /// The call's reply when it answers on its socket.
    pub envelope: String,
    /// What a durable resume carries: text only.
    pub resume_text: String,
    /// Whether the answer is a failed tool result
    /// ([`cairn_common::read::RunBatchEnvelope::is_error`]), which a durable
    /// resume records beside its text so it answers as the call would have.
    pub is_error: bool,
    /// An item's own suspension (a fence approval, an MCP continuation) owns
    /// the call now; nothing else may answer it.
    pub item_suspended: bool,
    /// Acknowledges the batch's results to their machine once whoever received
    /// this answer is done with it, durably or not at all; see
    /// [`crate::fleet::DeferredResultAck`].
    pub _result_ack: Option<crate::fleet::DeferredResultAck>,
    /// The batch's handle line, shown to the model ahead of a resumed answer
    /// ([`Self::presented_resume_text`]) and never part of `resume_text`.
    pub handle_line: Option<String>,
}

impl BatchAnswer {
    pub fn from_envelope(envelope: String) -> Self {
        let parsed = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&envelope).ok();
        let (text, images, is_error) = match parsed {
            Some(parsed) => {
                let is_error = parsed.is_error();
                (parsed.text, parsed.images.len(), is_error)
            }
            None => (envelope.clone(), 0, false),
        };
        let item_suspended = text == RUN_ITEM_SUSPENDED_MARKER;
        let mut resume_text = text;
        // A resumed call carries text only, so an MCP item's images in a batch
        // that also held a long response item cannot ride along; say so
        // rather than drop them silently.
        if images > 0 {
            resume_text.push_str(&format!(
                "\n\n{images} image block(s) from this batch could not be carried across its suspension; run the MCP item that produced them in a batch of its own to see them."
            ));
        }
        Self {
            envelope,
            resume_text,
            is_error,
            item_suspended,
            _result_ack: None,
            handle_line: None,
        }
    }

    /// What a resumed call shows its model: `resume_text` opened by the
    /// batch's handle line, when it has one.
    pub fn presented_resume_text(&self) -> String {
        match &self.handle_line {
            Some(line) => format!("{line}\n{}", self.resume_text),
            None => self.resume_text.clone(),
        }
    }

    /// A fence rerun pays the original call's result debt only if the batch
    /// actually completed. An inner suspension transfers that debt again.
    pub fn into_permission_reply(self) -> Option<(String, bool)> {
        (!self.item_suspended).then_some((self.resume_text, self.is_error))
    }

    /// Leave this answer's results unacknowledged, so their machine keeps
    /// them and resends them to the next runner.
    pub(crate) fn retain_results(mut self) {
        if let Some(ack) = self._result_ack.take() {
            ack.retain();
        }
    }

    /// The answer for a batch task that ended without producing one.
    pub fn task_failed() -> Self {
        Self::from_envelope(
            RunFailure::Unaccounted("its batch task ended without an answer.".to_string())
                .envelope(),
        )
    }

    /// One line for the log when nobody is left to read this answer.
    pub fn summary(&self) -> String {
        if self.item_suspended {
            return "an item's own suspension owns the call".to_string();
        }
        let first = self.resume_text.lines().next().unwrap_or_default();
        first.chars().take(200).collect()
    }
}

/// Convert a routed cell outcome into item outcomes and settle it. Every routed
/// batch — fast or suspended — lands here, so there is exactly one publication
/// path and no second one to drift from it.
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
) -> SettledRunBatch {
    if let CellOutcome::Unavailable { reason, diagnostic } = &outcome {
        // Only a structural refusal reaches here: a capacity-shaped one is a
        // wait, and `place_and_run_batch` presents the batch again rather than
        // settling it. Composing "this run could not execute" for a machine
        // that was merely busy is the defect CAIRN-3258 removed.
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
        // A grant the executor said nothing about: an executor that predates
        // node scratches ran this batch with a private `$TMPDIR`.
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
                // A tool its sandbox profile refused: the ready run request with
                // no sandbox, on the machine that ran it, follows the note.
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
                // Beside the machine's name, which every executed batch opens with.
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
                // The commands ran; only their result is unreadable, so this is a
                // publication failure and must classify as one.
                let failure = RunFailure::NotPublished(format!(
                    "their result could not be read back ({error})."
                ));
                return SettledRunBatch::failure(failure.text(), failure.status());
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
            metadata.cell_origin.as_ref(),
        )
    })
    .await;
    if !settled.suspended {
        settled.text.push_str(&attribution);
    }
    settled
}

/// Match executor-captured output, not the rendered item or the placement selector.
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

fn failed_compile_platform(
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

fn headline(notes: &PlacementNotes, all_succeeded: bool) -> Option<&str> {
    let ran_on = notes.ran_on.as_deref()?;
    match notes.ran_on_platform.as_deref() {
        Some(platform) if all_succeeded => Some(platform),
        _ => Some(ran_on),
    }
}

/// The line an adopted batch's result opens with.
fn adopted_ran_on(machine: &str) -> String {
    format!("Ran on **{machine}**; its result reached Cairn after Cairn restarted.")
}

/// Settle a result a later runner process adopted for a batch an earlier one
/// started, through the same path a live batch settles: [`settle_routed_run_batch`]
/// with the settlement rebuilt from its durable half. Returns the text a
/// resumed call carries, and the verdict a notice states.
pub(crate) async fn settle_adopted_result(
    orch: &Orchestrator,
    request_id: &str,
    persisted: &PersistedSettlement,
    started_ms: i64,
    outcome: CellOutcome,
    machine: &str,
) -> (String, String) {
    let (settlement, residence) =
        RunBatchSettlement::reconstruct(orch, persisted, started_ms).await;
    let notes = PlacementNotes {
        ran_on: Some(adopted_ran_on(machine)),
        ..PlacementNotes::default()
    };
    // A machine that answers `Cancelled` was told to by a cancel recorded on
    // the batch's durable settlement before it was sent.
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
        let (mut settlement, residence) = RunBatchSettlement::reconstruct(orch, persisted, 0).await;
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

/// An adopted result composed without publishing anything: its items' output
/// under its machine's line, opened by `unpublished` when the batch carried a
/// commit that cannot be published, saying why. The batch is never dropped.
pub(crate) fn compose_adopted_result(
    handle: &str,
    outcome: &CellOutcome,
    machine: &str,
    unpublished: Option<&str>,
) -> (String, String) {
    let notes = PlacementNotes {
        ran_on: Some(adopted_ran_on(machine)),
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
    let (outcomes, mut composed) = match serde_json::from_str::<
        Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
    >(output)
    {
        Ok(items) => {
            let (outcomes, _) = pace::time_batch(items, None, metadata.duration_ms, None);
            // No caller's request survives to this text: it opens a notice, so
            // it composes for the model context the notice lands in, under the
            // smallest declared delivery limit since its reader's backend is
            // not known here.
            let budget = RunOutputBudget::Context {
                byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            };
            let body = compose_run_output(&outcomes, budget).output();
            (outcomes, body)
        }
        Err(error) => (
            Vec::new(),
            cairn_common::read::AnchoredText::new(
                format!("(its output could not be read back: {error})"),
                Vec::new(),
            ),
        ),
    };
    if composed.is_empty() {
        composed.push_str("(no output)");
    }
    composed.prepend(&format!("{}\n\n", adopted_ran_on(machine)));
    let Some(reason) = unpublished else {
        let count = outcomes.len();
        let settled = SettledRunBatch::settled(composed, outcomes, count);
        let verdict = settled.verdict.clone();
        return (
            BatchAnswer::from_envelope(settled_envelope(settled)).resume_text,
            verdict,
        );
    };
    let sealed = match mutation_delta.as_deref() {
        Some(delta) => format!(
            "the commands ran and sealed commit {} on {machine}",
            &delta.delta_commit[..delta.delta_commit.len().min(12)]
        ),
        None => format!("the commands ran on {machine}"),
    };
    let text = format!(
        "{}\n\n{}",
        RunFailure::NotPublished(format!(
            "{sealed}, but it was not published because {reason}. Re-run the batch with its commit_msg to publish its changes; nothing it made is on the branch."
        ))
        .text(),
        composed.text()
    );
    let verdict = detached::verdict_from_text(&text);
    (text, verdict)
}

/// A settled failure of a batch the node's default placed. A structural
/// placement refusal is the default's to explain (drained, absent, braked, or
/// short a toolchain); a failure after the batch ran is not.
fn refusal_under_default(
    outcome: &CellOutcome,
    default: Option<&crate::fleet::placement_default::PlacementDefault>,
    text: String,
) -> String {
    match outcome {
        CellOutcome::Unavailable { .. } => with_default_suffix(default, text),
        _ => text,
    }
}

#[cfg(test)]
mod refusal_under_default_tests {
    use super::*;
    use cairn_common::executor_protocol::ExecutorSelector;

    /// A defaulted batch refused because its machine is drained says the drain
    /// and then where the pin came from; one that ran and failed says nothing
    /// about the default.
    #[test]
    fn a_drained_default_refuses_with_the_drain_and_the_way_out() {
        let default = crate::fleet::placement_default::PlacementDefault {
            selector: ExecutorSelector {
                os: Some("linux".into()),
                ..ExecutorSelector::default()
            },
            set_by: "cairn://p/cairn/execution".into(),
            set_at: 100,
            cleared: None,
        };
        let drained = CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::NoMatchingExecutor {
                rejected: Vec::new(),
            },
            diagnostic: "bbs is drained by an operator, so the runner is refusing new work there"
                .into(),
        };
        let text =
            settled_failure_text("r", &drained, None, false, None, &PlacementNotes::default())
                .unwrap();
        let text = refusal_under_default(&drained, Some(&default), text);
        assert!(text.contains("This run could not execute"), "{text}");
        assert!(text.contains("bbs is drained by an operator"), "{text}");

        let ran = CellOutcome::FailedAfterExecution {
            request_id: "r".into(),
            attempt_id: "a".into(),
            diagnostic: "killed".into(),
        };
        assert_eq!(refusal_under_default(&ran, Some(&default), "x".into()), "x");
    }
}

/// The first line of a verdict-only result: the revision it ran against and,
/// when the executor said, where the cell came from, so a cold run reads as
/// cold rather than as slow.
fn ran_against_line(
    label: &str,
    cell_origin: Option<&cairn_common::executor_protocol::CellOrigin>,
) -> String {
    match cell_origin {
        Some(origin) => format!("ran against {label}, {}", origin.describe()),
        None => format!("ran against {label}"),
    }
}

/// What the agent reads when its execution environment was rebuilt under it.
///
/// An environment is a lease against a live executor session, and losing one
/// between batches is legal and ordinary. What is not ordinary is the machine
/// itself going away: the rebuilt environment is a fresh checkout of the branch,
/// so committed work is intact and everything only the old one held is gone.
/// Saying so is the whole point — an agent that finds its scratch file missing
/// and is told nothing debugs the wrong thing, and both nodes that hit this
/// discovered the workaround by themselves (CAIRN-4332).
fn environment_rebuild_note(orch: &Orchestrator, s: &RunBatchSettlement) -> Option<String> {
    let context = s.run_context.as_ref()?;
    let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
        job_id: context.job_id.clone(),
    };
    let eviction = orch.fleet.take_environment_eviction(&holder)?;
    Some(environment_rebuild_text(&eviction))
}

pub(crate) fn environment_rebuild_text(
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
        // Released only because nothing was live in it, so there were no
        // processes to lose, and saying "terminals or REPLs" would send the
        // agent looking for ones that never existed.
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

/// Every path the batch's tracked-modification evidence says was undone, and
/// every index restore that did not land, across the routed batch and its items.
fn discarded_tracked_work<'a>(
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

/// Staging the executor could not undo outlives the batch, and the next
/// `git apply -3` fails on "does not match index" unless the agent knows.
fn index_restore_failure_note(failure: &str) -> String {
    format!(
        "The worktree was restored but its staging was not ({failure}); check `git diff --cached` before the next batch."
    )
}

/// The discard report for a home batch with no `commit_msg`: what it undid,
/// and any staging that survived the undo.
fn home_discard_message(
    paths: &std::collections::BTreeSet<String>,
    index_restore_failures: &std::collections::BTreeSet<String>,
) -> String {
    let mut message =
        "Executor changes were discarded because this run batch had no commit_msg".to_string();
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

#[cfg(test)]
mod discard_report_tests {
    use super::{discarded_tracked_work, home_discard_message};
    use cairn_common::executor_protocol::TrackedModificationEvidence;

    fn evidence(paths: &[&str], failure: Option<&str>) -> TrackedModificationEvidence {
        TrackedModificationEvidence {
            paths: paths.iter().map(|path| path.to_string()).collect(),
            files_changed: paths.len(),
            lines_added: 1,
            lines_deleted: 0,
            index_restore_failure: failure.map(str::to_string),
        }
    }

    /// The incident's own shape: an agent's home batch with no `commit_msg`
    /// runs fenced and verdict-only, and its report is the barrier's sentence.
    /// Staging the executor could not undo has to reach the agent there.
    #[test]
    fn a_home_discard_names_what_it_undid_and_what_stayed_staged() {
        let routed = evidence(
            &["tracked.txt", "patched.txt"],
            Some("index restore failed: Unable to create '.git/index.lock': File exists; 2 path(s) may still be staged"),
        );
        let (paths, failures) = discarded_tracked_work([&routed]);
        let message = home_discard_message(&paths, &failures);

        assert!(
            message.starts_with(
                "Executor changes were discarded because this run batch had no commit_msg: patched.txt, tracked.txt"
            ),
            "{message}"
        );
        assert!(
            message.contains("staging was not (index restore failed: Unable to create '.git/index.lock': File exists; 2 path(s) may still be staged)"),
            "{message}"
        );
    }
}

/// What a call says in place of its write-check summary when a cancel ended
/// its wait for them.
pub(crate) fn check_wait_ended_note(by: &str) -> String {
    format!(
        "when:write checks: the wait for them was ended by a cancel from {by}. The commit above stands. The checks keep running, and their summary reaches this job as a message when they finish."
    )
}

/// A routed committing batch's barrier has published what it carries, or
/// found nothing to publish, so its branch hold ends now
/// ([`detached::release_published`]) and not when its call answers.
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

/// The batch tail: the verdict-only modification report, the commit barrier and
/// logical-head publication, the release of its branch hold, the synchronous
/// when:write checks, and the composed output with its advisories.
#[allow(clippy::too_many_arguments)]
pub async fn settle_run_batch(
    orch: &Orchestrator,
    s: &RunBatchSettlement,
    residence: BatchResidence,
    mut outcomes: Vec<ItemOutcome>,
    routed_delta: Option<Box<crate::fleet::MutationDelta>>,
    routed_tracked_modifications: Option<
        cairn_common::executor_protocol::TrackedModificationEvidence,
    >,
    publication_request: Option<&CellRequest>,
    notes: Option<&PlacementNotes>,
    cell_origin: Option<&cairn_common::executor_protocol::CellOrigin>,
) -> SettledRunBatch {
    // Suspension is backend control flow, not item output. This guard is the
    // common settlement boundary for host-local and routed batches and must run
    // before image promotion, composition, publication, or commit handling.
    if batch_is_suspended(&outcomes) {
        return SettledRunBatch::suspended();
    }
    for outcome in &mut outcomes {
        let mut body = outcome.take_anchored();
        cairn_core_base::durable_content::images::promote_images(&orch.db, &s.request, &mut body)
            .await;
        outcome.put_anchored(body);
    }
    // Trailing, because the composer keeps an item's tail when it caps one.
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
    crate::callback::reminders::claim_final_reminders(orch, run_structure_bytes(&outcomes)).await;
    let composed = compose_run_output(&outcomes, run_budget_for(orch, &s.request));
    let mut result = composed.output();
    let over_ceiling = composed.over_ceiling;
    // A citation the cap elided, or one an omitted or refused item carried,
    // is restored beside its image so the transcript still shows the image.
    // Each is one short line outside the result cap, as the image it names is.
    cairn_core_base::durable_content::images::cite_stored_images(&mut result);
    if let Some(label) = &s.revision_label {
        result.prepend(&format!("{}\n\n", ran_against_line(label, cell_origin)));
    }
    // Ordinary commitless tree batches retain their call-captured snapshot.
    // Only a completed machine result can claim the commands ran; explicit
    // branch runs keep their existing pinned-revision attribution.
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
                    SnapshotAttribution {
                        ran_commit: request.base_commit.clone(),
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
    // Read once for both reports below: the verdict-only one, and the commit
    // barrier's for a home batch with no `commit_msg`, which the executor also
    // ran verdict-only because the job's residency fences it.
    let (modified_paths, index_restore_failures) = discarded_tracked_work(
        routed_tracked_modifications.iter().chain(
            outcomes
                .iter()
                .filter_map(|outcome| outcome.tracked_modifications.as_ref()),
        ),
    );

    if s.discards_tracked_changes(residence) {
        if !modified_paths.is_empty() {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(&format!(
                "Verdict-only run modified {} tracked path(s); the mutation was discarded when the batch ended: {}",
                modified_paths.len(),
                modified_paths.iter().cloned().collect::<Vec<_>>().join(", ")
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
            .with_over_ceiling(over_ceiling);
    }

    // Publish an authenticated cell delta through the runner-owned logical-head
    // transaction. Ambient user operations retain their physical hygiene gate.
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
    // Held deltas this barrier republished. Settled once the store lock is
    // released, because their remaining rungs include an origin push.
    let mut drained = Vec::new();
    // The barrier's own sealed result. This batch's durable row holds the
    // branch until its call answers, after the rungs below push what landed.
    let mut sealed: Option<SealedPublication> = None;
    let barrier = match s.logical_resolution.as_ref() {
        // A managed publication lands through the prepared barrier, which
        // releases the store lock before it returns: everything the arms below
        // do — staging cleanup, patch capture, origin push — needs no store
        // writer guard: local housekeeping, immutable reads, or network I/O (I6).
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
                    // A bound batch reports discarded work as tracked
                    // modifications (it already undid them); an unbound one
                    // reports a sealed delta the runner declines to publish.
                    message: if (routed_delta.is_some() || routed_tracked_modifications.is_some())
                        && s.commit_msg.is_none()
                    {
                        home_discard_message(&modified_paths, &index_restore_failures)
                    } else {
                        String::new()
                    },
                    worktree_changed: false,
                    committed: false,
                },
                Some(Ok((publication, target))) => {
                    let SlotPublication {
                        consume_receipt,
                        mut outcome,
                    } = publication;
                    // The lock was released by the barrier; the patch capture
                    // reads immutable commits.
                    outcome.capture_patch(&target.repository);
                    // The upload was validated and installed before either
                    // outcome was reached, so it is finalized on both.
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
                            let resolution = s
                                .logical_resolution
                                .as_ref()
                                .expect("a routed publication has a logical resolution");
                            let rungs = climb_landing_rungs(
                                orch,
                                &LandingRungs {
                                    project_id: &resolution.project_id,
                                    store_dir: &target.store_dir,
                                    branch: &target.branch,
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
                                    store_dir: &target.store_dir,
                                    branch: &target.branch,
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
                    // A held delta was installed like a published one, so its
                    // upload is spent the same way.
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
        // An ambient batch keeps only its physical hygiene gate. It carries no
        // run identity, so it resolves no store and takes no lock or branch
        // reservation: a checkout of Cairn's shared store resolved to a backend
        // that neither seals nor reverts (`CairnResidenceVcs`), and every other
        // checkout is the user's, whose seal moves no Cairn branch.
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
    // A republished held commit advanced the branch just as this batch's own
    // commit would, so it owes the same checks.
    let committed = barrier.committed || held::any_landed(&drained);
    // Ahead of the batch's own outcome: the held commits landed first.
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
    // Before the write-check wait, which keeps only the call open.
    release_branch_after_barrier(orch, s).await;
    // when:write check runner: a sealed source-touching commit fires the affected
    // when:write checks against that commit, streams their output live into this
    // tool's transcript, and appends a compact pass/fail line — or a pending line
    // once the bounded inline wait elapses, with the wave finishing in the
    // background. Gated on an actually-landed commit (`committed` is true only
    // with commit_msg + a successful seal or republication).
    if committed {
        // A commit just sealed → the branch advanced. Cancel any in-flight
        // when:review suite for this job so its heavy concurrent compiles stop
        // starving this commit's own when:write checks (below) and the agent's
        // next manual check run; the review cadence relaunches fresh at the next
        // turn-end. See cancel_stale_review_on_branch_advance for the rationale
        // and the deliberate job-id scoping.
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
        // A cancel during this wait ends only the wait: dropping it leaves
        // the wave running, and its summary reaches the job as a message.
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
    // Separately typed ambient commands cannot publish a logical agent branch.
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
    SettledRunBatch::settled(result, outcomes, s.item_count).with_over_ceiling(over_ceiling)
}

pub(crate) fn batch_is_suspended(outcomes: &[ItemOutcome]) -> bool {
    outcomes.iter().any(|outcome| outcome.suspended)
}

/// The items of a routed batch whose output shows a sandbox profile refused
/// them, by index, each with the shell command the agent typed for it
/// (`typed`, in batch order). An inline-code or script item has no command an
/// operator request could carry, and an executor older than the typed
/// refusal reports none, so neither is offered anything.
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

/// Explain the structured finding beside the original output. Older peers'
/// pre-rendered replies carry no provider and are left intact.
pub(crate) fn append_executor_withheld_logins(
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
                // A held grant is the answer, so it replaces the run-request
                // offer; otherwise the filing sits beside it.
                let held = grant_hint.is_some_and(|hint| hint.held);
                append_withheld_login(&mut item.body, tool, if held { None } else { offer() });
                if let Some(hint) = grant_hint {
                    item.body.push_str("\n\n");
                    item.body.push_str(&hint.sentence);
                }
            }
            continue;
        }

        // Older executors can append the canonical paragraph without an offer.
        // A routed denial already includes its offer after that paragraph.
        let legacy_note_without_offer = tools.iter().any(|tool| {
            let refusal = cairn_sandbox::withheld_login_refusal(tool);
            item.body
                .rsplit_once(refusal.as_str())
                .is_some_and(|(_, tail)| !tail.contains("fenced_command"))
        });
        if legacy_note_without_offer {
            if let Some(offer) = offer() {
                item.body.push_str("\n\n");
                item.body.push_str(&offer);
            }
        }
    }
}

/// Append the withheld-login refusal for `tool`, then its run request offer
/// (or why there is none), after an item's output.
pub fn append_withheld_login(
    body: &mut String,
    tool: &cairn_common::signed_in_tool::SignedInTool,
    offer: Option<String>,
) {
    body.push_str("\n\n");
    body.push_str(&cairn_sandbox::withheld_login_refusal(tool));
    body.push_str("\n\n");
    body.push_str(offer.as_deref().unwrap_or(
        "A signed-in fenced_command run request is unavailable for this item: it has no original shell command.",
    ));
}

#[cfg(test)]
mod withheld_login_tests {
    use super::append_withheld_login;

    #[test]
    fn withheld_login_ready_offer_names_the_exact_command_and_executor() {
        let tool = &cairn_common::signed_in_tool::GITHUB_CLI;
        let command = "gh auth status --hostname github.com 2>&1; echo gh_exit=$?";
        let offer = crate::operator_requests::fenced_command::offer_for(
            command,
            Some("test-mac"),
            false,
            Ok(()),
            false,
            false,
        );
        let request: serde_json::Value =
            serde_json::from_str(offer.lines().find(|line| line.starts_with('{')).unwrap())
                .unwrap();
        assert_eq!(request["changes"][0]["payload"]["command"], command);
        assert_eq!(request["changes"][0]["payload"]["executor"], "test-mac");
        let mut body = "raw output mentioning fenced_command".to_string();
        append_withheld_login(&mut body, tool, Some(offer.clone()));
        assert_eq!(
            body,
            format!(
                "raw output mentioning fenced_command\n\n{}\n\n{offer}",
                cairn_sandbox::withheld_login_refusal(tool),
            )
        );
    }
}

/// What the agent reads for a batch that outlived the grace window.
///
/// This is the whole agent-visible surface of a suspended batch, so it says what
/// actually happened -- the call is continuing -- and never implies anyone
/// declined it. The suspension-marker contract pins that property.
pub const RUN_BATCH_SUSPENDED_MARKER: &str =
    "Run handed off to durable suspend; still running. The same call resumes with this batch's completed result.";

/// The typed failure a suspended batch resolves to when the host restarts under
/// it. The join handle and the executor result channel were in memory, so the
/// result is genuinely unrecoverable; saying so unblocks the agent, where
/// leaving the row pending would strand it.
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

#[cfg(test)]
mod compile_footer_tests {
    use super::*;
    use crate::execution::checks::{compile_failure, StoredCompileEvidence};
    use crate::runs::branch::RunCompileCoordinates;
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    use serde_json::json;

    const DIAGNOSTIC: &str = concat!(
        "error[E0308]: mismatched types\n",
        "  --> os/cairn-core/src/lib.rs:1:1\n",
        "   |\n",
        "error: could not compile `cairn-core` (lib) due to 1 previous error\n",
    );

    fn failed_item(body: &str) -> ProcessBatchItemOutcome {
        serde_json::from_value(json!({
            "header": "cargo check", "body": body, "succeeded": false,
            "suspended": false, "exitCode": 101, "startedAtUnixMs": 1,
            "finishedAtUnixMs": 2, "durationMs": 1, "verdictPlatform": "linux",
        }))
        .unwrap()
    }

    fn completed(items: &[ProcessBatchItemOutcome]) -> CellOutcome {
        CellOutcome::Completed {
            request_id: "compile-run".into(),
            attempt_id: "compile-attempt".into(),
            exit_code: if items.iter().all(|item| item.succeeded) {
                Some(0)
            } else {
                Some(101)
            },
            output: serde_json::to_string(items).unwrap(),
            timed_out: false,
            metadata: serde_json::from_value(json!({
                "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
            }))
            .unwrap(),
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        }
    }

    #[test]
    fn only_a_failed_process_with_executor_platform_supplies_compile_evidence() {
        let baseline = failed_item(DIAGNOSTIC);
        assert_eq!(failed_compile_platform(&baseline), Some("linux"));
        for item in [
            ProcessBatchItemOutcome {
                succeeded: true,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                timed_out: true,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                suspended: true,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                exit_code: None,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                exit_code: Some(137),
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                verdict_platform: None,
                ..baseline.clone()
            },
        ] {
            assert_eq!(failed_compile_platform(&item), None);
        }
    }

    #[tokio::test]
    async fn routed_compile_footer_survives_adoption_without_changing_the_result() {
        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let root = tempfile::tempdir().unwrap();
        const SOURCE: &str = "src-tauri/os/cairn-core/src/lib.rs";
        const OTHER_SOURCE: &str = "src-tauri/os/cairn-core/src/check_in_risk.rs";
        const HEALTHY: &str = "mod check_in_risk;\npub fn answer() -> i32 { 42 }\n";
        const BROKEN: &str = "mod check_in_risk;\npub fn answer() -> i32 { \"broken\" }\n";
        let repo = root.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        cairn_core_base::jj::tests::init_project(&repo);
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(&repo, args);
        for (name, content) in [
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-core']\n",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'\n",
            ),
            (SOURCE, BROKEN),
            (OTHER_SOURCE, "pub fn other() -> i32 { 42 }\n"),
        ] {
            let path = repo.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        let cargo = |format: &str, expected: i32| {
            let output = std::process::Command::new("cargo")
                .current_dir(&repo)
                .env("CARGO_TERM_COLOR", "never")
                .args([
                    "check",
                    "--offline",
                    "--manifest-path",
                    "src-tauri/Cargo.toml",
                    "--target-dir",
                    root.path().join("target").to_str().unwrap(),
                    "--message-format",
                    format,
                ])
                .output()
                .unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(output.status.code(), Some(expected), "{stdout}{stderr}");
            format!("{stdout}{stderr}")
        };
        let human = cargo("human", 101);
        let json_output = cargo("json", 101);
        assert!(human.contains("error[E0308]"));
        git(&["add", "-A"]);
        git(&["commit", "-m", "compiler regression"]);
        let base = git(&["rev-parse", "HEAD"]).trim().to_owned();
        let before_break = git(&["rev-parse", "HEAD^"]).trim().to_owned();
        let (orch, db) = super::super::adopted::parked_cancel_testing::fixture(root.path()).await;
        let jj = cairn_core_base::jj::environment(&bin, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='p'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        let failure = compile_failure(&human, |path| Some(path.into())).unwrap();
        let evidence = serde_json::to_string(&StoredCompileEvidence::Failed {
            fingerprint: Some(failure.fingerprint),
            command: "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core".into(),
            cargo_packages: Default::default(),
            targets: failure.targets,
            diagnostics: Vec::new(),
            diagnostics_omitted: 0,
        })
        .unwrap();
        db.execute(
            "INSERT INTO check_result_observations
                (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                duration_ms,cadence,output_tail,verdict_platform,compile_diagnostic_json)
             VALUES('compile-observation','p',?1,'tree','rust-tests','input','env',101,'failed',
                1,1,1,1,?2,5,'main','','linux',?3)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                evidence
            ],
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('compile-incident','p',19,'Compiler regression','active','active','none',1,1),
                   ('compile-fix','p',20,'Fix the regression','active','active','none',1,1);
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
             VALUES('p','e0308',1,'rust-tests','E0308','lane','compile-incident',1);
             INSERT INTO main_incident_evidence
                (project_id,fingerprint,event_key,draft_json,body,observation_id,author_principal_json,
                 appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
             VALUES('p','e0308','observation:compile-observation','{}','regression','compile-observation',
                 '{}','{}',1,'compile-incident','cairn://p/prj/19',1,'comment',1);
             INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at)
             VALUES('compile-link','p','compile-incident','compile-fix','{}',1);",
        )
        .await
        .unwrap();

        let orientation = |line: Option<&str>| {
            crate::orchestrator::session::build_orientation_block(
                "cairn://p/prj/1/1/builder",
                Some("prj"),
                None,
                Some("main"),
                None,
                None,
                None,
                line,
            )
        };
        let launch = crate::execution::checks_base_compile::launch_advisory(
            &orch, &db, "p", "main", &base, &base,
        )
        .await
        .unwrap()
        .launch_line();
        assert_eq!(
            orientation(Some(&launch)),
            orientation(None).replace(
                "- Base branch: `main`\n",
                &format!("- Base branch: `main`\n- {launch}\n")
            ),
        );
        assert_eq!(launch, format!("Active main compile incident cairn://p/prj/19: `{SOURCE}:2` (E0308, observed on linux). Fix: cairn://p/prj/20."));
        assert!(crate::execution::checks_base_compile::launch_advisory(
            &orch,
            &db,
            "p",
            "unrelated",
            &base,
            &base
        )
        .await
        .is_none());

        // A second real E0308 on a different file is not evidence of the incident.
        std::fs::write(repo.join(SOURCE), HEALTHY).unwrap();
        std::fs::write(
            repo.join(OTHER_SOURCE),
            "pub fn other() -> i32 { \"unrelated\" }\n",
        )
        .unwrap();
        let unrelated = cargo("human", 101);
        assert!(unrelated.contains("check_in_risk.rs"));
        std::fs::write(repo.join(OTHER_SOURCE), "pub fn other() -> i32 { 42 }\n").unwrap();
        let healthy = cargo("human", 0);
        let outcome = completed(&[
            failed_item(&human),
            failed_item(&json_output),
            failed_item(&unrelated),
        ]);
        let mut record = PersistedSettlement::for_test(None, None, None);
        // A managed branch selector runs verdict-only, without a physical VCS.
        record.verdict_only = true;
        let roundtrip = |record: &PersistedSettlement| {
            serde_json::from_str::<PersistedSettlement>(&serde_json::to_string(record).unwrap())
                .unwrap()
        };
        let old = roundtrip(&record);
        let settle = |record: PersistedSettlement, outcome: CellOutcome| {
            let orch = &orch;
            async move { testing::settle_routed_result(orch, "compile-run", &record, 3, outcome).await }
        };
        let baseline = settle(old.clone(), outcome.clone()).await;
        assert!(!baseline.text.contains("cairn://p/prj/19"));
        record.compile_coordinates = Some(RunCompileCoordinates {
            project: "p".into(),
            base_ref: "main".into(),
            base: base.clone(),
            head: base.clone(),
        });
        assert_eq!(
            settle(record.clone(), outcome.clone()).await.text,
            baseline.text,
            "provisional coordinates do not authorize an advisory"
        );
        record.compile_attempt = Some("other-attempt".into());
        assert_eq!(
            settle(record.clone(), outcome.clone()).await.text,
            baseline.text
        );
        record.compile_attempt = Some("compile-attempt".into());
        let attributed = settle(record.clone(), outcome.clone()).await;
        let footer = "\n\nMatches active main compile incident cairn://p/prj/19: `src-tauri/os/cairn-core/src/lib.rs:2` (E0308). Fix: cairn://p/prj/20.";
        assert_eq!(attributed.text, format!("{}{footer}", baseline.text));
        assert_eq!(attributed.items, baseline.items);
        assert_eq!(attributed.verdict, baseline.verdict);
        assert!(attributed.text.contains("check_in_risk.rs"));

        record.detached = true;
        let detached = settle(roundtrip(&record), outcome.clone()).await;
        assert_eq!(detached.text, attributed.text);
        let adopt = |record: PersistedSettlement, outcome: CellOutcome| {
            let orch = &orch;
            async move {
                settle_adopted_result(orch, "compile-run", &record, 0, outcome, "remote").await
            }
        };
        let (prior_text, prior_verdict) = adopt(old.clone(), outcome.clone()).await;
        let (adopted_text, adopted_verdict) = adopt(roundtrip(&record), outcome.clone()).await;
        assert_eq!(adopted_text, format!("{prior_text}{footer}"));
        assert_eq!(adopted_verdict, prior_verdict);

        let json_only = completed(&[failed_item(&json_output)]);
        let without_advisory = settle(old.clone(), json_only.clone()).await;
        let with_advisory = settle(record.clone(), json_only).await;
        assert_eq!(
            with_advisory.text,
            format!("{}{footer}", without_advisory.text)
        );
        assert_eq!(with_advisory.items, without_advisory.items);

        let unrelated_only = completed(&[failed_item(&unrelated)]);
        assert_eq!(
            settle(record.clone(), unrelated_only.clone()).await.text,
            settle(old.clone(), unrelated_only).await.text,
        );
        let success = completed(&[ProcessBatchItemOutcome {
            succeeded: true,
            exit_code: Some(0),
            ..failed_item(&healthy)
        }]);
        assert_eq!(
            settle(record.clone(), success.clone()).await.text,
            settle(old.clone(), success).await.text,
        );
        let repaired = record.clone();
        // The live default is broken, but this execution pinned its predecessor.
        let coordinates = record.compile_coordinates.as_mut().unwrap();
        coordinates.base = before_break.clone();
        coordinates.head = before_break;
        assert_eq!(settle(record, outcome.clone()).await.text, baseline.text);

        // Keep the incident and its owning fix open; the repaired default tree
        // itself must invalidate the witness, even for an old bound result.
        git(&["add", SOURCE]);
        git(&["commit", "-m", "Repair the default branch"]);
        let repair = git(&["rev-parse", "HEAD"]).trim().to_owned();
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        for (base, head) in [(&base, &base), (&repair, &repair)] {
            let advisory = crate::execution::checks_base_compile::launch_advisory(
                &orch, &db, "p", "main", base, head,
            )
            .await
            .map(|notice| notice.launch_line());
            assert_eq!(orientation(advisory.as_deref()), orientation(None));
        }
        let settled = settle(repaired, outcome).await;
        assert_eq!(settled.text, baseline.text);
        assert_eq!(settled.items, baseline.items);
    }
}

#[cfg(test)]
mod failure_contract_tests {
    use super::super::records::envelope_reports_run_failure;
    use super::*;

    /// One sample per [`RunFailure`] variant, behind an exhaustive `match` so a new
    /// failure mode cannot be added without extending this list. That is the point:
    /// action runs classify outcomes by reading envelope text, so a failure mode
    /// that bypasses composition reports a failed run as a successful one, with the
    /// failure text sitting in `stdout` beside exit code 0.
    fn every_failure_variant() -> Vec<RunFailure> {
        match &RunFailure::Cancelled(None) {
            RunFailure::NotExecuted(_)
            | RunFailure::Unaccounted(_)
            | RunFailure::DispatchedWithoutResult(_)
            | RunFailure::NotPublished(_)
            | RunFailure::Cancelled(_)
            | RunFailure::LostToRestart { .. }
            | RunFailure::LostWithProcess { .. } => {}
        }
        vec![
            RunFailure::NotExecuted("its environment could not be reached (timeout).".to_string()),
            RunFailure::Unaccounted("its batch did not run to completion (panic).".to_string()),
            RunFailure::DispatchedWithoutResult(BatchWithoutResult {
                grant: specimen_grant(Some(2)),
                detail: SPECIMEN_SILENCE.to_string(),
                commits: true,
            }),
            RunFailure::DispatchedWithoutResult(BatchWithoutResult {
                grant: specimen_grant(None),
                detail: "cache checkpoint callback: runner refused.".to_string(),
                commits: false,
            }),
            RunFailure::NotPublished("their result could not be read back (eof).".to_string()),
            RunFailure::Cancelled(None),
            RunFailure::Cancelled(Some("it exceeded the 6-hour ceiling for a single `run` batch and was killed. A process meant to keep running belongs in a terminal: `write cairn:~/terminal/<slug>`.".to_string())),
            RunFailure::LostToRestart { commits: true },
            RunFailure::LostToRestart { commits: false },
            RunFailure::LostWithProcess {
                commits: true,
                opening: "The agent process serving this call ended (it crashed) before its result reached you.".to_string(),
            },
        ]
    }

    #[test]
    fn every_composed_failure_is_classified_as_a_failure() {
        for failure in every_failure_variant() {
            let text = failure.text();
            assert!(
                envelope_reports_run_failure(&text),
                "unclassified failure envelope: {text}"
            );
        }
        assert!(!envelope_reports_run_failure(
            "=== bun test ===\n12 passed\nExit code: 0"
        ));
        assert!(!envelope_reports_run_failure(
            "Note: this checkout is not yours to commit to, so the commands ran but nothing was committed."
        ));
    }

    /// Each opening appears only in this module's own plumbing: its definition,
    /// its entry in [`crate::runs::batches::records::RUN_FAILURE_OPENINGS`], and its uses in
    /// [`RunFailure::text`]. A new return site that formats its own opening — the
    /// way every failure site did before they were unified — raises the count and
    /// fails here, because such a site would bypass action-run classification.
    #[test]
    fn no_site_composes_a_failure_opening_of_its_own() {
        // Everything above this test module, so the identifiers named in the
        // assertion below do not count themselves.
        let production = include_str!("settlement.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("the engine file contains settlement code before its test modules");
        for identifier in [
            "RUN_NOT_EXECUTED",
            "RUN_OUTCOME_UNKNOWN",
            "RUN_NOT_PUBLISHED",
            "RUN_CANCELLED",
        ] {
            // These openings each serve two variants, and the outcome-unknown
            // opening three (a silent dispatch, a restart, a process end).
            let expected = match identifier {
                "RUN_OUTCOME_UNKNOWN" => 4,
                "RUN_CANCELLED" => 3,
                "RUN_NOT_EXECUTED" => 3,
                _ => 2,
            };
            assert_eq!(
                production.matches(identifier).count(),
                expected,
                "{identifier} is used outside RunFailure::text; compose failures through RunFailure \
                 so action runs still classify them as failures"
            );
        }
    }

    /// 2025-07-12 21:40 PDT.
    const SPECIMEN_GRANTED_AT: u64 = 1_752_381_600_000;

    /// The cairn/4912 specimen's shape: a batch granted to a remote machine
    /// that then stopped accounting for it.
    fn specimen_grant(
        connection_drops: Option<usize>,
    ) -> cairn_fleet::execution_lifetime::GrantWithoutResult {
        cairn_fleet::execution_lifetime::GrantWithoutResult {
            executor_name: "bgsrv-ub".to_string(),
            granted_at_unix_ms: SPECIMEN_GRANTED_AT,
            connection_drops,
        }
    }

    /// The shape of the diagnostic the runner composes when a claimed
    /// attempt's machine stops accounting for it.
    const SPECIMEN_SILENCE: &str = "bgsrv-ub gave no account of request r attempt a for 10m00s: when the runner stopped waiting, the machine was not connected, and the last time it accounted for the attempt, it listed it as running a command.";

    /// A machine that answered with a refusal after its grant gets its own
    /// words in the text, and the refusal is still not taken as proof that
    /// nothing ran.
    #[test]
    fn a_refusal_from_the_granted_machine_is_quoted_not_believed() {
        let clock = crate::clock::HostClock::fixed("America/Los_Angeles");
        let text = BatchWithoutResult {
            grant: specimen_grant(None),
            detail: "cache checkpoint callback: runner refused".to_string(),
            commits: false,
        }
        .describe(&clock, SPECIMEN_GRANTED_AT);
        assert!(
            text.contains("What ended the wait: cache checkpoint callback: runner refused."),
            "{text}"
        );
    }

    fn storage_failure() -> CellOutcome {
        CellOutcome::StorageFailure {
            request_id: "r".into(),
            attempt_id: "a".into(),
            stage: cairn_common::executor_protocol::StorageFailureStage::CommandSeal,
            kind: cairn_common::executor_protocol::StorageFailureKind::NoSpace,
            diagnostic: "sealing the command's changes ran out of space".into(),
            slot_retired: false,
            evidence: None,
        }
    }

    /// Every outcome without a result is composed in one place, so the grant
    /// account an earlier attempt left cannot be dropped by whichever outcome
    /// the last attempt happened to end with. That is what a storage arm with
    /// its own "nothing ran" did.
    #[test]
    fn every_outcome_without_a_result_keeps_the_grant_account() {
        let spawn = CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::Spawn,
            diagnostic: "cache checkpoint callback: runner refused".into(),
        };
        for outcome in [storage_failure(), spawn] {
            let text =
                failure_without_result("r", &outcome, Some(specimen_grant(None)), false, None)
                    .expect("an outcome without a result is a failure")
                    .text();
            assert!(text.starts_with(RUN_OUTCOME_UNKNOWN), "{outcome:?}: {text}");
        }
    }

    /// Which of the two a refusal is depends on one thing: whether any attempt
    /// of the batch was granted to a machine that never answered for it.
    #[test]
    fn a_refusal_says_nothing_ran_only_when_no_machine_was_left_holding_the_batch() {
        let refused = unexecuted_failure(
            "cairn:~/batches/3",
            "no executor matches.".into(),
            None,
            false,
        )
        .text();
        assert!(refused.starts_with(RUN_NOT_EXECUTED), "{refused}");
        assert!(refused.contains("No commands ran"), "{refused}");
        assert!(refused.contains("`cairn:~/batches/3`"), "{refused}");

        let lost = unexecuted_failure(
            "cairn:~/batches/3",
            "executor did not return request r attempt a.".into(),
            Some(specimen_grant(None)),
            false,
        )
        .text();
        assert!(lost.starts_with(RUN_OUTCOME_UNKNOWN), "{lost}");
        assert!(lost.contains("**bgsrv-ub**"), "{lost}");
        assert!(lost.contains("`cairn:~/batches/3`"), "{lost}");
        assert!(!lost.contains("No commands ran"), "{lost}");
        assert!(envelope_reports_run_failure(&lost), "{lost}");
    }
    #[test]
    fn a_suspended_item_controls_the_whole_batch_before_ordinary_tail_results() {
        let ordinary = ItemOutcome::failed("first".to_string(), "ordinary failure");
        let suspended = ItemOutcome {
            header: "permission".to_string(),
            body: "executor transport text must not escape".to_string(),
            succeeded: false,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: true,
            images: Vec::new(),
            tracked_modifications: None,
            data: None,
            whole: false,
        };
        let tail = ItemOutcome::failed("tail".to_string(), "later failure");

        assert!(batch_is_suspended(&[ordinary, suspended, tail]));
    }

    /// The note says which way the machine was lost, because the two send an
    /// agent looking in different places, and it names what was running there
    /// rather than a generic "terminals or REPLs".
    #[test]
    fn the_rebuild_note_names_the_cause_and_the_processes_lost() {
        let silent = cairn_fleet::residency_store::EnvironmentEviction {
            executor: "bbs".into(),
            cause: cairn_fleet::residency_store::EvictionCause::Silent {
                silent_ms: 303_000,
                generation: 1,
            },
            lost_processes: vec!["terminal `dev`".into()],
        };
        let note = environment_rebuild_text(&silent);
        assert!(
            note.contains("and terminal `dev` did not survive"),
            "{note}"
        );
    }

    /// A batch placed on a drained machine says so whether or not it ran: the
    /// one that dies there is the one an operator most needs explained.
    #[test]
    fn a_batch_placed_on_a_drained_home_says_so_on_every_outcome() {
        let sentence = "**fedora** is draining, and this batch was placed there because terminal `dev` holds this job's environment there.";
        let notes = PlacementNotes {
            ran_on: Some("Ran on **fedora** (linux).".into()),
            drained_home: Some(sentence.into()),
            ..PlacementNotes::default()
        };
        let unavailable = settled_failure_text(
            "r",
            &CellOutcome::Unavailable {
                reason: cairn_common::executor_protocol::CellUnavailableReason::Preparation,
                diagnostic: "could not materialize commit 276e9702".into(),
            },
            None,
            false,
            None,
            &notes,
        )
        .expect("a failure has text");
        assert!(unavailable.contains(sentence), "{unavailable}");
        assert!(!unavailable.contains("Ran on"), "{unavailable}");
    }

    /// A successful batch whose caller named no machine opens by platform
    /// alone; a failure, or a caller that named the machine, sees its name.
    #[test]
    fn only_a_failure_or_a_named_machine_puts_the_host_in_the_headline() {
        let calm = PlacementNotes {
            ran_on: Some("Ran on **bgsrv-ub** (linux). Took 12s.".into()),
            ran_on_platform: Some("linux \u{b7} 12s.".into()),
            ..PlacementNotes::default()
        };
        assert_eq!(headline(&calm, true), Some("linux \u{b7} 12s."));
        assert_eq!(
            headline(&calm, false),
            Some("Ran on **bgsrv-ub** (linux). Took 12s.")
        );
        let named = PlacementNotes {
            ran_on_platform: None,
            ..calm.clone()
        };
        assert_eq!(
            headline(&named, true),
            Some("Ran on **bgsrv-ub** (linux). Took 12s.")
        );
        assert_eq!(headline(&PlacementNotes::default(), true), None);
    }

    /// A batch that executed and then failed still says where; one that never
    /// ran says nothing ran and names no machine as though it had.
    #[test]
    fn only_an_executed_outcome_names_the_machine_it_ran_on() {
        let notes = PlacementNotes {
            ran_on: Some("Ran on **bgsrv-ub** (linux).".into()),
            ran_on_platform: Some("linux.".into()),
            ..PlacementNotes::default()
        };
        let failed = settled_failure_text(
            "r",
            &CellOutcome::FailedAfterExecution {
                request_id: "r".into(),
                attempt_id: "a".into(),
                diagnostic: "executor process was killed".into(),
            },
            None,
            false,
            None,
            &notes,
        )
        .unwrap();
        assert!(failed.contains("Ran on **bgsrv-ub** (linux)."), "{failed}");
        let refused = settled_failure_text(
            "r",
            &CellOutcome::Unavailable {
                reason:
                    cairn_common::executor_protocol::CellUnavailableReason::NoMatchingExecutor {
                        rejected: Vec::new(),
                    },
                diagnostic: "no executor named fedora is enrolled".into(),
            },
            None,
            false,
            None,
            &notes,
        )
        .unwrap();
        assert!(!refused.contains("Ran on"), "{refused}");
    }
}
