//! Run command MCP handler.
//!
//! Routes synchronous shell commands, skill-script targets, and proxied MCP
//! tool calls through inline batch execution. The submodules split the handler
//! by seam: [`types`] (payload/outcome shapes), [`resolve`] (item -> spec),
//! [`process`] (spawn/stream/timeout), [`output`] (result composition),
//! [`sandbox_policy`] (OS confinement), [`commit_barrier`] (worktree==HEAD),
//! [`checks`] (when:write check runners), [`hygiene`] (cwd advisories), and
//! [`redact`] (secret redaction). [`handle_run`] wires them together.

pub mod adopted;
pub mod cancel;
mod checks;
mod commit_barrier;
pub mod detached;
mod embed;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) mod grant_timeout_tests;
pub mod held;
mod hygiene;
pub mod ledger;
mod machine_route;
mod mcp_progress;
mod media;
pub(crate) mod occupancy;
pub mod output;
mod pace;
mod process;
mod read_equivalent;
mod redact;
mod resolve;
mod sandbox_policy;
mod selector;
mod tip;
pub mod types;

pub(crate) use checks::{check_stream_id, run_item_stream_id, CheckExecResult};
pub(crate) use machine_route::{
    machine_os, serves as machine_service_serves,
    takes_named_call as machine_service_takes_named_call,
};
pub(crate) use process::record_cache_checkpoint;
pub(crate) use redact::redact_command;
pub(crate) use sandbox_policy::{
    is_declared_check, resident_sandbox_policy, resolve_resident_run_confinement, DeclaredChecks,
    RunCheckout,
};
pub use types::{
    CheckStatusEntry, CheckStatusPayload, ChecksWaitEvent, ChecksWaitKind, RunCompletePayload,
    RunItem, RunItemPayload, RunOutputPayload, RunPayload, TerminalWaitEvent, TerminalWaitKind,
    WaitDuration, WaitFor,
};

use crate::mcp::answer_timeline::{self, AnswerOutcome};
use crate::mcp::vcs::{acquire_store_lock, STORE_LOCK_TIMEOUT};
use crate::orchestrator::base_advance::preparation::{
    prepare_branch, PreparationPurpose, PreparationRefusal, PreparationRequest, PreparedBranch,
    PREPARATION_ATTEMPTS,
};
use crate::orchestrator::{BranchReservation, JjStoreGuard, JjStoreOperationTrace};
use crate::storage::RowExt;
use cairn_platform::stack::off_frame;
use commit_barrier::{run_commit_barrier, CommitBarrierOutcome};
use std::path::Path;

/// A batch that never ran: nothing executed and nothing was committed.
pub(crate) const RUN_NOT_EXECUTED: &str = "This run could not execute";
/// A batch whose commands ran but whose changes could not be committed.
pub(crate) const RUN_NOT_PUBLISHED: &str =
    "This run's commands ran but their changes could not be published";
/// A batch handed to a machine that never answered for it, so whether its
/// commands ran is not known.
pub(crate) const RUN_OUTCOME_UNKNOWN: &str = "This run's outcome is unknown";
/// A batch abandoned before it finished.
pub(crate) const RUN_CANCELLED: &str = "Run cancelled";

/// Openings that mark a run envelope as a failure of the run itself rather than a
/// command result.
///
/// A failure composed through [`RunFailure::envelope`] is typed by the
/// envelope's `batch` status, which is what callers read first
/// ([`cairn_common::read::RunBatchEnvelope::is_error`]). Some failure texts still
/// reach an envelope as text only (a lost or abandoned batch's), so a caller
/// that consumes runs programmatically — action runs, in
/// [`crate::execution::actions`] — also classifies by these openings. That makes
/// this wording a contract between the two surfaces rather than free prose:
/// reword the constants above, never the literal at a use site, or a failed run
/// silently reads as a successful one.
pub(crate) const RUN_FAILURE_OPENINGS: &[&str] = &[
    RUN_NOT_EXECUTED,
    RUN_OUTCOME_UNKNOWN,
    RUN_NOT_PUBLISHED,
    RUN_CANCELLED,
];

/// The sha a run's commit barrier reported (`✓ Committed changes (<sha>)`, or
/// its `⚠️` form when an item failed).
///
/// The barrier line follows the batch's command output, which can itself
/// contain either marker (a grep over this very code, say), so the last
/// occurrence of any marker wins and only a hex sha is accepted.
pub(crate) fn run_commit_sha(tool_result: &str) -> Option<String> {
    let start = [
        commit_barrier::COMMITTED_MARKER,
        commit_barrier::COMMITTED_DESPITE_FAILURE_MARKER,
    ]
    .iter()
    .filter_map(|marker| tool_result.rfind(marker).map(|at| at + marker.len()))
    .max()?;
    let rest = &tool_result[start..];
    let sha = &rest[..rest.find(')')?];
    let is_sha = (7..=64).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit());
    is_sha.then(|| sha.to_string())
}

/// Whether a composed run envelope reports a failure of the run itself.
pub(crate) fn envelope_reports_run_failure(text: &str) -> bool {
    RUN_FAILURE_OPENINGS
        .iter()
        .any(|opening| text.starts_with(opening))
}

fn batch_is_suspended(outcomes: &[ItemOutcome]) -> bool {
    outcomes.iter().any(|outcome| outcome.suspended)
}

/// The transcript event that issued this batch, by the provider id the call
/// already carries. It never claims one itself: [`correlate_batch_call`] has
/// settled the id before the batch task starts, and a batch it could not
/// correlate must not pay that bounded retry a second time.
async fn run_transcript_event_uri(
    db: &crate::storage::LocalDb,
    context: &crate::mcp::handlers::RunContext,
    tool_use_id: &str,
) -> Option<String> {
    let tool_use_id = tool_use_id.to_string();
    let run_id = context.run_id.clone();
    let sequence = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sequence, data FROM events WHERE run_id = ?1 AND event_type = 'assistant' ORDER BY sequence DESC LIMIT 8",
                        (run_id.as_str(),),
                    )
                    .await?;
                let mut matched = None;
                while let Some(row) = rows.next().await? {
                    let Ok(value) = serde_json::from_str::<serde_json::Value>(&row.text(1)?) else { continue };
                    let contains = value.get("toolUses").and_then(|value| value.as_array()).is_some_and(|tools| {
                        tools.iter().any(|tool| tool.get("id").or_else(|| tool.get("toolUseId")).and_then(|value| value.as_str()) == Some(tool_use_id.as_str()))
                    });
                    if contains {
                        if matched.is_some() { return Ok(None); }
                        matched = Some(row.i64(0)? as i32);
                    }
                }
                Ok(matched)
            })
        })
        .await
        .ok()
        .flatten()?;
    super::write::build_current_event_uri(db, &context.run_id, sequence).await
}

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
    pub(crate) fn status(&self) -> cairn_common::read::RunItemStatus {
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
    pub(crate) fn envelope(&self) -> String {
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
                batch.describe(crate::clock::host(), crate::fleet::unix_time_ms())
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
    grant: crate::fleet::GrantWithoutResult,
    /// What ended the wait, in the words of whoever composed the outcome.
    detail: String,
    /// Whether the batch carried a `commit_msg`, which was never applied.
    commits: bool,
}

impl BatchWithoutResult {
    /// Everything after the opening: where the batch went and when, what
    /// happened to that machine's connection since, what ended the wait, and
    /// what to check before running it again.
    ///
    /// The clock and the present are parameters so the text can be pinned in a
    /// test; production passes the host clock and the current instant.
    fn describe(&self, clock: &crate::clock::HostClock, now_unix_ms: u64) -> String {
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
fn unexecuted_failure(
    handle: &str,
    detail: String,
    grant_without_result: Option<crate::fleet::GrantWithoutResult>,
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
fn failure_without_result(
    handle: &str,
    outcome: &CellOutcome,
    grant_without_result: Option<crate::fleet::GrantWithoutResult>,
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
fn placement_task_failure(error: &tokio::task::JoinError) -> RunFailure {
    RunFailure::Unaccounted(format!("its batch did not run to completion ({error})."))
}

#[cfg(test)]
mod failure_contract_tests {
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
            RunFailure::Cancelled(Some(RUN_CEILING_DETAIL.to_string())),
            RunFailure::LostToRestart { commits: true },
            RunFailure::LostToRestart { commits: false },
            RunFailure::LostWithProcess {
                commits: true,
                opening: "The agent process serving this call ended (it crashed) before its result reached you.".to_string(),
            },
        ]
    }

    /// A machine that refused a batch's residency fence before leasing a cell
    /// ran none of it, even though it had been granted the batch: the batch
    /// settles as not run, saying it can be run again, and a fence refused
    /// twice is not presented a third time.
    #[test]
    fn a_superseded_residency_refusal_settles_as_not_run_once_it_stops_progressing() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ResidencyFence, ResidencyHolder,
        };
        let refusal = CellOutcome::Unavailable {
            reason: CellUnavailableReason::ResidencySuperseded,
            diagnostic: "this job's execution environment was replaced".into(),
        };
        let fence = |incarnation: &str| ResidencyFence {
            holder: ResidencyHolder::Job {
                job_id: "job".into(),
            },
            incarnation_id: incarnation.into(),
            cell_epoch: 1,
        };
        let mut last = None;
        assert!(reacquire_after_superseded(
            &refusal,
            Some(&fence("a")),
            &mut last
        ));
        assert!(reacquire_after_superseded(
            &refusal,
            Some(&fence("b")),
            &mut last
        ));
        assert!(!reacquire_after_superseded(
            &refusal,
            Some(&fence("b")),
            &mut last
        ));
        assert!(!reacquire_after_superseded(&refusal, None, &mut None));
        let provisioning = CellOutcome::Unavailable {
            reason: CellUnavailableReason::Provisioning,
            diagnostic: "provisioning".into(),
        };
        assert!(!reacquire_after_superseded(
            &provisioning,
            Some(&fence("c")),
            &mut None
        ));

        let text = failure_without_result("handle", &refusal, None, true, None)
            .expect("a refusal is a failure")
            .text();
        assert!(text.starts_with(RUN_NOT_EXECUTED), "{text}");
        assert!(text.contains("It is safe to run it again."), "{text}");
        assert!(text.contains("No commands ran."), "{text}");
        assert!(
            !crate::fleet::grant_left_without_result(&refusal),
            "a granted batch refused this way still ran nothing"
        );
        assert!(crate::fleet::grant_left_without_result(&provisioning));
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
    /// its entry in [`RUN_FAILURE_OPENINGS`], and its uses in
    /// [`RunFailure::text`]. A new return site that formats its own opening — the
    /// way every failure site did before they were unified — raises the count and
    /// fails here, because such a site would bypass action-run classification.
    #[test]
    fn no_site_composes_a_failure_opening_of_its_own() {
        // Everything above this test module, so the identifiers named in the
        // assertion below do not count themselves.
        let production = include_str!("mod.rs")
            .split("mod failure_contract_tests")
            .next()
            .expect("module source splits at its own test module");
        for identifier in [
            "RUN_NOT_EXECUTED",
            "RUN_OUTCOME_UNKNOWN",
            "RUN_NOT_PUBLISHED",
            "RUN_CANCELLED",
        ] {
            // These openings each serve two variants, and the outcome-unknown
            // opening three (a silent dispatch, a restart, a process end).
            let expected = match identifier {
                "RUN_OUTCOME_UNKNOWN" => 5,
                "RUN_CANCELLED" | "RUN_NOT_EXECUTED" => 4,
                _ => 3,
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
    fn specimen_grant(connection_drops: Option<usize>) -> crate::fleet::GrantWithoutResult {
        crate::fleet::GrantWithoutResult {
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
}

#[derive(Debug, Clone)]
pub(crate) struct PublishedSlotDelta {
    pub commit: String,
    pub patch: String,
    pub paths: Vec<String>,
    /// The fix landed directly on the commit the batch ran against. False when
    /// the branch advanced first and the delta was merged onto (or was already
    /// carried by) a newer head: `commit` then holds code the batch never ran.
    pub landed_on_tested_base: bool,
    /// Paths the delta changed that were left out of `commit` because the
    /// publisher was told to withhold them. When the delta changed nothing
    /// else, nothing landed and `commit` is the commit the batch ran on.
    pub withheld: Vec<String>,
}

/// Why a check's delta did not land, split by what offering the same delta
/// again could do. Its text is the publisher's own account.
#[derive(Debug)]
pub(crate) enum CheckDeltaRefusal {
    /// Nothing was consumed: the delta's upload is still staged, or the
    /// repository could not be read. Offering it again may land it.
    Retryable(String),
    /// Offering it again would meet the same refusal: its upload receipt is
    /// spent or expired, there is nothing to install it from, or the publisher
    /// discarded it (check output is never held; see [`DeltaFold::Exact`]).
    Spent(String),
}

impl std::fmt::Display for CheckDeltaRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(text) | Self::Spent(text) => f.write_str(text),
        }
    }
}

/// Publish a durable check's delta, recovering a landing made before its
/// result checkpoint. The lower bound is the request's persisted acceptance
/// time, never a fresh timestamp chosen by a restarted driver.
///
/// The delta's changes to `withheld` are left out (see
/// [`crate::jj::withhold_delta_paths`]) and named in the result; the rest
/// lands as one narrowed commit.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_and_seal_slot_delta_replayable(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    author: Option<&PublicationIdentity>,
    since_unix_ms: i64,
    withheld: &std::collections::BTreeSet<String>,
) -> Result<Option<PublishedSlotDelta>, CheckDeltaRefusal> {
    publish_and_seal_slot_delta_inner(
        orch,
        store_dir,
        request,
        delta,
        branch,
        message,
        author,
        None,
        Some(since_unix_ms),
        Some(withheld),
    )
    .await
}

/// The paths a delta changes that `admits` does not accept.
fn delta_paths_outside(
    repository: &Path,
    delta: &crate::fleet::MutationDelta,
    admits: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Result<Vec<String>, String> {
    let names = git_output(
        repository,
        &[
            "diff",
            "--no-renames",
            "--name-only",
            &delta.base_commit,
            &delta.delta_commit,
        ],
        "list the delta's changed paths",
    )?;
    Ok(names
        .lines()
        .filter(|path| !path.is_empty() && !admits(path))
        .map(str::to_string)
        .collect())
}

/// Publish a delta that may change only the paths
/// `admits` accepts. One that changes any other is discarded unlanded, naming
/// them: what a command was allowed to rewrite is the whole of what it may
/// publish.
#[allow(clippy::too_many_arguments)] // The publication's coordinates, plus its one restriction.
pub(crate) async fn publish_and_seal_slot_delta_within(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    author: Option<&PublicationIdentity>,
    admits: Option<&(dyn Fn(&str) -> bool + Send + Sync)>,
) -> Result<Option<PublishedSlotDelta>, String> {
    publish_and_seal_slot_delta_inner(
        orch, store_dir, request, delta, branch, message, author, admits, None, None,
    )
    .await
    .map_err(|refusal| refusal.to_string())
}

#[allow(clippy::too_many_arguments)]
async fn publish_and_seal_slot_delta_inner(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    author: Option<&PublicationIdentity>,
    admits: Option<&(dyn Fn(&str) -> bool + Send + Sync)>,
    prior_since_ms: Option<i64>,
    withheld: Option<&std::collections::BTreeSet<String>>,
) -> Result<Option<PublishedSlotDelta>, CheckDeltaRefusal> {
    let repository = request.repository.colocated_path().ok_or_else(|| {
        CheckDeltaRefusal::Spent("delta publication requires a colocated repository".to_string())
    })?;
    let repository = std::fs::canonicalize(repository).map_err(|error| {
        CheckDeltaRefusal::Retryable(format!(
            "canonicalize delta publication repository: {error}"
        ))
    })?;
    let target = RunnerPublicationTarget {
        project_id: request.project_id.clone(),
        repository_identity: request.repository.identity(),
        git_common_dir: repository.join(".git"),
        repository,
        store_dir: store_dir.to_path_buf(),
        branch: branch.to_string(),
    };
    // Installed, pinned, its branch prepared, and integrated onto the prepared
    // head before the lock (I3, I4). The barrier releases the lock before it
    // returns: receipt finalization releases staging files and patch capture
    // reads immutable commits, so neither needs the store.
    let mut prepared =
        match prepare_slot_publication(orch, &target, request, delta, message, author).await {
            Ok(prepared) => prepared,
            Err(
                error @ SlotPublicationError::NotInStore {
                    upload_staged: true,
                    ..
                },
            ) => return Err(CheckDeltaRefusal::Retryable(error.to_string())),
            Err(error) => return Err(CheckDeltaRefusal::Spent(error.to_string())),
        };
    prepared.prior_since_ms = prior_since_ms;
    // Taken before the barrier consumes the slot: the upload is installed by
    // now, so it is finalized whether the fix lands, is superseded, or fails.
    let consume_receipt = prepared.available.consume_receipt;
    let finalize_receipt = || {
        if consume_receipt {
            if let Err(error) = finalize_delta_receipt(orch, delta) {
                log::warn!(
                    "unpublished delta upload {:?} staging cleanup failed: {error}",
                    delta
                        .upload_receipt
                        .as_ref()
                        .map(|receipt| &receipt.receipt_id)
                );
            }
        }
    };
    // Withheld paths are left out before anything lands. The rest of the delta
    // publishes as its own narrowed commit, prepared (and so pinned) before the
    // original's slot is released; a delta that changed nothing else
    // publishes nothing.
    let narrowed;
    let mut publishing = delta;
    let mut withheld_paths = Vec::new();
    if let Some(withheld) = withheld.filter(|withheld| !withheld.is_empty()) {
        match crate::jj::withhold_delta_paths(
            &target.repository,
            &delta.base_commit,
            &delta.delta_commit,
            withheld,
        ) {
            Ok(crate::jj::WithheldDelta::Untouched) => {}
            Ok(crate::jj::WithheldDelta::Everything { paths }) => {
                drop(prepared);
                finalize_receipt();
                return Ok(Some(PublishedSlotDelta {
                    commit: delta.base_commit.clone(),
                    patch: String::new(),
                    paths: Vec::new(),
                    landed_on_tested_base: true,
                    withheld: paths,
                }));
            }
            Ok(crate::jj::WithheldDelta::Narrowed { commit, paths }) => {
                narrowed = crate::fleet::MutationDelta {
                    base_commit: delta.base_commit.clone(),
                    delta_commit: commit,
                    upload_receipt: None,
                };
                match prepare_slot_publication(orch, &target, request, &narrowed, message, author)
                    .await
                {
                    Ok(mut again) => {
                        again.prior_since_ms = prior_since_ms;
                        prepared = again;
                    }
                    Err(error) => {
                        drop(prepared);
                        finalize_receipt();
                        return Err(CheckDeltaRefusal::Spent(format!(
                            "the fix without its withheld paths could not be prepared: {error}"
                        )));
                    }
                }
                publishing = &narrowed;
                withheld_paths = paths;
            }
            Err(error) => {
                drop(prepared);
                finalize_receipt();
                return Err(CheckDeltaRefusal::Spent(format!(
                    "the fix's withheld paths could not be left out ({error}); nothing was \
                     published"
                )));
            }
        }
    }
    if let Some(admits) = admits {
        let refused = match delta_paths_outside(&target.repository, publishing, admits) {
            Ok(outside) if outside.is_empty() => None,
            Ok(outside) => Some(format!(
                "the command changed paths outside its declared globs: {}; nothing was \
                 published",
                outside.join(", ")
            )),
            Err(error) => Some(format!(
                "the delta's changed paths could not be read ({error}); nothing was published"
            )),
        };
        if let Some(refused) = refused {
            // Dropping the slot releases its pin: the delta is discarded.
            drop(prepared);
            finalize_receipt();
            return Err(CheckDeltaRefusal::Spent(refused));
        }
    }
    let (_, landed) = delta_barrier(
        orch,
        Some(store_dir),
        "build-slot delta publication and seal",
        false,
        OwnDelta {
            target: &target,
            request,
            delta: publishing,
            message,
            author,
            slot: prepared,
            fold: DeltaFold::Exact,
        },
    )
    .await;
    finalize_receipt();
    let mut outcome = match landed {
        Ok(publication) => publication.outcome,
        Err(SlotPublicationError::Superseded) => return Ok(None),
        // Check output that did not land is discarded, never held: its pin is
        // released and any upload it came with was consumed above.
        Err(error) => return Err(CheckDeltaRefusal::Spent(error.to_string())),
    };
    outcome.capture_patch(&target.repository);
    let (commit, patch, landed_on_tested_base) = match outcome {
        SlotPublicationOutcome::Published {
            landed,
            export,
            patch,
            integration,
            ..
        } => {
            // Fails closed: a fix whose commit never reached `refs/heads/*` is
            // not published, and reporting its sha would hand the caller a
            // commit no git consumer can see.
            export.map_err(|error| {
                CheckDeltaRefusal::Spent(format!(
                    "delta {} was sealed locally but remains unpublished: {error}",
                    landed.head
                ))
            })?;
            (landed.head, patch, integration.is_none())
        }
        // The branch head already carries this fix. There is nothing to seal,
        // and an empty commit is not a better answer than saying so.
        SlotPublicationOutcome::AlreadyLanded { head } => {
            let on_base = head == delta.base_commit;
            (head, String::new(), on_base)
        }
        SlotPublicationOutcome::PublishedEarlier { head, export } => {
            export.map_err(|error| {
                CheckDeltaRefusal::Spent(format!(
                    "delta {head} was sealed locally but remains unpublished: {error}"
                ))
            })?;
            let parent = git_output(
                &target.repository,
                &["rev-parse", &format!("{head}^1")],
                "recover the check publication's parent",
            )
            .map_err(CheckDeltaRefusal::Spent)?;
            let patch = git_output(
                &target.repository,
                &["diff", "--binary", "--no-ext-diff", &parent, &head],
                "recover the check publication's patch",
            )
            .map_err(CheckDeltaRefusal::Spent)?;
            let on_base = parent == delta.base_commit;
            (head, patch, on_base)
        }
    };
    let paths = crate::jj::parse_git_diff(&patch)
        .into_iter()
        .map(|change| change.path)
        .collect();
    Ok(Some(PublishedSlotDelta {
        commit,
        patch,
        paths,
        landed_on_tested_base,
        withheld: withheld_paths,
    }))
}

/// Land check output under the barrier's reservation and store guard, and
/// only on the exact head it was tested on.
///
/// Check output is valid only for the tree it ran on. Unlike an agent's edits,
/// a formatter delta must never be integrated onto a newer head, so it is
/// compared with `expected_head`, the head the barrier revalidated under this
/// guard, rather than at preparation time: a commit arriving while the fold
/// waits for the lock, or a base advance its own preparation made, supersedes
/// it too. A landing that fails is discarded, never held, so no later drain
/// can replay stale output onto a newer head.
async fn land_prepared_check_delta(
    orch: &Orchestrator,
    own: OwnDelta<'_>,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
) -> Result<SlotPublication, SlotPublicationError> {
    let OwnDelta {
        target,
        request,
        delta,
        message,
        author,
        slot,
        ..
    } = own;
    // `available` is kept until the landing transaction has committed: its
    // pin protects the delta's objects through the publication attempt.
    let PreparedSlot {
        available,
        plan,
        coordinate,
        sealed,
        run_id,
        prior_since_ms,
    } = slot;
    let discarded =
        |error: String| SlotPublicationError::Discarded(format!("check output discarded: {error}"));
    let coordinate = coordinate
        .as_ref()
        .map_err(|reason| discarded(unprepared(reason)))?;
    let trace = guard.trace();
    let admission = crate::orchestrator::BatchAdmission::of(sealed.as_ref());
    let publication = slot_delta_publication(
        target,
        request,
        delta,
        message,
        author,
        Some(&trace),
        admission,
        run_id.as_deref(),
        prior_since_ms,
    );
    if coordinate.prepared.branch != target.branch
        || !reservation.covers(&coordinate.prepared.store, &target.branch)
    {
        return Err(discarded(
            "the check publication lacks its prepared branch reservation".into(),
        ));
    }
    match recover_prior_publication(orch, &publication).await {
        Ok(Some(outcome)) => {
            return Ok(SlotPublication {
                consume_receipt: available.consume_receipt,
                outcome,
            })
        }
        Ok(None) => {}
        Err(PublishFailure::Failed(error)) => return Err(discarded(error)),
        Err(PublishFailure::Retired(retired)) => return Err(discarded(retired.to_string())),
        Err(PublishFailure::Conflicted { head, paths }) => {
            return Err(discarded(format!(
                "branch moved to {head}; conflicting paths: {}",
                paths.join(", ")
            )))
        }
    }
    let parent = git_output(
        &target.repository,
        &["rev-parse", &format!("{}^1", delta.delta_commit)],
        "read check fold input commit",
    )
    .map_err(discarded)?;
    if expected_head != request.base_commit
        || expected_head != delta.base_commit
        || parent != expected_head
    {
        return Err(SlotPublicationError::Superseded);
    }
    let landed = publish_available_delta(
        orch,
        &publication,
        &coordinate.prepared,
        &coordinate.db,
        reservation,
        guard,
        expected_head,
        plan,
    )
    .await;
    let consume_receipt = available.consume_receipt;
    drop(available);
    match landed {
        Ok(outcome) => Ok(SlotPublication {
            consume_receipt,
            outcome,
        }),
        Err(PublishFailure::Failed(error)) => Err(discarded(error)),
        Err(PublishFailure::Retired(retired)) => Err(discarded(retired.to_string())),
        Err(PublishFailure::Conflicted { head, paths }) => Err(discarded(format!(
            "branch moved to {head}; conflicting paths: {}",
            paths.join(", ")
        ))),
    }
}

fn validate_publication_identity(
    managed_project_id: &str,
    request: &CellRequest,
) -> Result<(), String> {
    if request.project_id != managed_project_id
        || request.repository.project_id() != managed_project_id
    {
        return Err(format!(
            "build-slot publication identity mismatch: request project/repository {}/{} does not match managed project {}",
            request.repository.project_id(),
            request.repository.repository_id(),
            managed_project_id
        ));
    }
    Ok(())
}

/// Why a routed delta's objects are not in the project store.
struct DeltaNotInstalled {
    error: String,
    /// See [`SlotPublicationError::NotInStore`].
    upload_staged: bool,
}

impl DeltaNotInstalled {
    fn spent(error: String) -> Self {
        Self {
            error,
            upload_staged: false,
        }
    }

    fn staged(error: String) -> Self {
        Self {
            error,
            upload_staged: true,
        }
    }
}

fn make_delta_objects_available(
    orch: &Orchestrator,
    repository: &std::path::Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
) -> Result<(bool, Option<std::path::PathBuf>), DeltaNotInstalled> {
    let Some(receipt) = delta.upload_receipt.as_ref() else {
        verify_available_delta(repository, delta).map_err(DeltaNotInstalled::spent)?;
        return Ok((false, None));
    };
    if receipt.coordinate.repository != request.repository.identity()
        || receipt.coordinate.request_id != request.request_id
        || receipt.coordinate.attempt_id != request.attempt_id
        || receipt.base_commit != request.base_commit
        || receipt.base_commit != delta.base_commit
        || receipt.delta_commit != delta.delta_commit
    {
        return Err(DeltaNotInstalled::spent(
            "managed delta receipt does not match the routed execution".into(),
        ));
    }
    let staged = orch.object_plane.staged_delta(receipt).ok_or_else(|| {
        DeltaNotInstalled::spent("managed delta receipt is expired or stale".to_string())
    })?;
    // The upload stays staged through every failure below: it is consumed only
    // after a publication attempt that installed it.
    let install = || -> Result<std::path::PathBuf, String> {
        let pack = std::fs::read(&staged.path)
            .map_err(|error| format!("read staged managed delta pack: {error}"))?;
        let validated = cairn_codec::transfer::validate_pack(
            &pack,
            cairn_codec::transfer::PackLimits::default(),
            &std::env::temp_dir(),
        )
        .map_err(|error| format!("validate staged managed delta pack: {error}"))?;
        if validated.manifest.pack_checksum != receipt.pack_checksum {
            return Err("managed delta pack checksum changed after upload".into());
        }
        let objects_text = git_output(
            repository,
            &["rev-parse", "--git-path", "objects"],
            "resolve canonical repository object database",
        )?;
        let objects_dir = {
            let path = std::path::PathBuf::from(objects_text);
            if path.is_absolute() {
                path
            } else {
                repository.join(path)
            }
        };
        let installed = cairn_codec::transfer::install_pack(&objects_dir, &validated)
            .map_err(|error| format!("install managed delta pack: {error}"))?;
        // A shallow canonical repository's history stops at its own boundary, and
        // the walk's throwaway repository cannot see that file unless it is passed.
        let shallow = cairn_codec::transfer::shallow_commits(repository)
            .map_err(|error| format!("read canonical repository shallow boundary: {error}"))?;
        cairn_codec::transfer::verify_commit_closure(
            &objects_dir,
            &[],
            &shallow,
            &delta.delta_commit,
            &std::env::temp_dir(),
        )
        .map_err(|error| format!("verify imported managed delta closure: {error}"))?;
        verify_available_delta(repository, delta)?;
        Ok(installed.pack_path)
    };
    let installed = install().map_err(DeltaNotInstalled::staged)?;
    orch.replicate_object_commit(&receipt.coordinate.repository, &delta.delta_commit);
    Ok((true, Some(installed)))
}

fn verify_available_delta(
    repository: &std::path::Path,
    delta: &crate::fleet::MutationDelta,
) -> Result<(), String> {
    git_output(
        repository,
        &[
            "cat-file",
            "-e",
            &format!("{}^{{commit}}", delta.delta_commit),
        ],
        "verify build-slot delta object availability",
    )?;
    let relationship = std::process::Command::new("git")
        .args([
            "merge-base",
            "--is-ancestor",
            &delta.base_commit,
            &delta.delta_commit,
        ])
        .current_dir(repository)
        .status()
        .map_err(|error| format!("verify build-slot delta base relationship: {error}"))?;
    if !relationship.success() {
        return Err("build-slot delta is not descended from its declared base".into());
    }
    Ok(())
}

fn git_output(
    repository: &std::path::Path,
    args: &[&str],
    context: &str,
) -> Result<String, String> {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(repository)
        .output()
        .map_err(|error| format!("{context}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{context}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[derive(Debug)]
pub struct RunnerPublicationTarget {
    project_id: String,
    repository_identity: cairn_common::executor_protocol::RepositoryIdentity,
    repository: std::path::PathBuf,
    store_dir: std::path::PathBuf,
    git_common_dir: std::path::PathBuf,
    branch: String,
}

/// A delta the runner accepted, whatever became of it.
///
/// `consume_receipt` sits beside the outcome rather than inside it because a
/// managed upload has been validated and installed by the time either outcome
/// is reached, so finalizing it is the caller's obligation on every branch.
/// Held here, no branch can be written that forgets it.
#[derive(Debug)]
pub struct SlotPublication {
    consume_receipt: bool,
    outcome: SlotPublicationOutcome,
}

#[derive(Debug)]
enum SlotPublicationOutcome {
    Published {
        landed: cairn_vcs::LogicalHeadPublication,
        /// The jj→git export leg of this publication. `Err` means the commit is
        /// sealed in the store but `refs/heads/<branch>` never moved, so it must
        /// not be reported as committed.
        export: Result<(), String>,
        /// Empty when `patch_unavailable` says why it could not be read.
        patch: String,
        /// Why the landed patch could not be captured. Capturing it happens
        /// after the bookmark moved, so its failure is a missing line count,
        /// never an unpublished commit.
        patch_unavailable: Option<String>,
        /// Present when the branch moved while the batch ran and its changes
        /// were merged onto the head the branch actually held.
        integration: Option<IntegrationNote>,
        /// The head the landing transaction was expected to find.
        published_onto: String,
    },
    /// The branch head's tree already carries this batch's content.
    AlreadyLanded { head: String },
    /// This very batch's delta was published earlier, by a runner process that
    /// ended before it could say so: its landing is in the store's operation
    /// log under the batch's publication key. `export` is the branch ref's
    /// export, climbed again in case that process ended between the two.
    PublishedEarlier {
        head: String,
        export: Result<(), String>,
    },
}

/// The key a routed batch's delta landing is recorded under, so a later runner
/// process can tell whether it landed (see [`cairn_vcs::find_keyed_publication`]).
pub(crate) fn publication_key(request_id: &str) -> String {
    format!("run-batch:{request_id}")
}

#[derive(Debug)]
struct IntegrationNote {
    head: String,
    /// An amend cannot rewrite a head the batch never built on — under a
    /// straddle that commit may be a sibling's landed work. The amend became a
    /// child of the moved head instead.
    amend_converted: bool,
}

/// Why a routed batch could not be published, classified by where its sealed
/// delta was when publication stopped.
///
/// The classification is the whole point. A batch that ran and sealed a commit
/// has done real work, and what the agent must be told depends entirely on
/// whether this machine holds that commit: before the store has it there is
/// nothing to retry and the edits have to be re-applied; once it has it, the
/// commit is held and republished, and re-applying the edits would duplicate
/// them. A blanket conversion of every error into one variant is what once told
/// an agent a sealed commit had not been made.
#[derive(Debug)]
pub enum SlotPublicationError {
    /// Publication stopped before the delta was installed and verified in the
    /// project store (target resolution, upload receipt, pack install,
    /// base-ancestry check). Nothing is held host-side.
    NotInStore {
        delta: String,
        error: String,
        /// Whether the delta's upload is still staged under its receipt, so
        /// offering the same delta again could still install it. False when
        /// the receipt names no staged upload (an earlier attempt consumed it,
        /// it expired, or its connection was replaced), when it does not match
        /// the routed execution, or when the delta came with no upload at all.
        upload_staged: bool,
    },
    /// Installed in the store, but the branch could not be advanced. The delta
    /// is held for republication at the next commit barrier on the branch.
    /// `consume_receipt` is the caller's obligation exactly as on a
    /// publication: the upload was installed, so its staging copy is spent.
    Held {
        consume_receipt: bool,
        held: Box<held::HeldDelta>,
    },
    /// The branch moved while the batch ran and its changes conflict with what
    /// moved onto it. The delta is kept under a stranded ref.
    Straddled(String),
    /// The branch was retired before the delta could land: its issue resolved,
    /// or the job publishing it was archived. Nothing was sealed onto the
    /// branch; the delta is kept under a stranded ref so the work is not lost.
    Retired(String),
    /// Check output whose tested head is no longer the branch head. Nothing
    /// landed, and nothing is held or stranded.
    Superseded,
    /// Check output that could not land on its tested head. It is discarded
    /// rather than held: see [`DeltaFold::Exact`].
    Discarded(String),
}

impl std::fmt::Display for SlotPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotInStore { delta, error, .. } => {
                f.write_str(&held::not_in_store_message(delta, error))
            }
            Self::Held { held, .. } => f.write_str(&held.message()),
            Self::Superseded => f.write_str(
                "check output superseded: the branch moved past the commit it was tested on",
            ),
            Self::Straddled(text) | Self::Retired(text) | Self::Discarded(text) => {
                f.write_str(text)
            }
        }
    }
}

/// Why publishing a delta the store already holds did not land it.
#[derive(Debug)]
enum PublishFailure {
    /// Its changes conflict with what the branch now holds.
    Conflicted { head: String, paths: Vec<String> },
    /// The job publishing it may no longer write to the branch. Not retryable:
    /// unlike [`Self::Failed`], holding the delta for a later barrier would only
    /// replay the same refusal.
    Retired(super::branch::BranchRetired),
    /// Anything else. The delta is still in the store and can be retried.
    Failed(String),
}

// Sound only because every fallible step of [`publish_available_delta`] runs
// after the delta is installed: a failure there is always retryable.
impl From<String> for PublishFailure {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

/// A delta installed and verified in the project store, protected from
/// pruning for as long as this value lives.
struct AvailableDelta {
    consume_receipt: bool,
    _pin: crate::jj::DeltaObjectPin,
}

/// The invoking run batch's own sealed result: the one in-flight batch a
/// commit barrier may land under. Minted only from proof that the batch can
/// publish nothing more (its delta installed and verified in the store, or its
/// outcomes read back with no delta after it won its settle gate), naming the
/// job that parked the batch and the project, store and branch it was sealed
/// for. A child task sharing its parent's branch is named itself, never the
/// branch's owner. The fields are private so nothing outside this module can
/// assert one.
#[derive(Debug, Clone)]
pub(crate) struct SealedPublication {
    job_id: String,
    request_id: String,
    project_id: String,
    /// The store's canonical key, resolved strictly when minted.
    store_key: String,
    branch: String,
}

impl SealedPublication {
    /// A routed delta now installed and verified in the store. `None` for a
    /// request no job parked (a system check's fix): nothing of its own waits.
    fn delivered(
        _available: &AvailableDelta,
        target: &RunnerPublicationTarget,
        request: &CellRequest,
    ) -> Option<Self> {
        Some(Self {
            job_id: request.requesting_job_id.clone()?,
            request_id: request.request_id.clone(),
            project_id: target.project_id.clone(),
            store_key: strict_store_key(&target.store_dir)?,
            branch: target.branch.clone(),
        })
    }

    /// A batch whose settlement, run only after it won its settle gate, read
    /// its outcomes back with no delta among them.
    fn verified_empty(
        s: &RunBatchSettlement,
        resolution: &super::branch::BranchResolution,
        request: &CellRequest,
    ) -> Option<Self> {
        Some(Self {
            job_id: s.run_context.as_ref()?.job_id.clone(),
            request_id: request.request_id.clone(),
            project_id: resolution.project_id.clone(),
            store_key: strict_store_key(&resolution.repository_path)?,
            branch: resolution.rev.clone(),
        })
    }

    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn request_id(&self) -> &str {
        &self.request_id
    }

    /// Whether this was sealed for exactly this target: the project by id, the
    /// store by its strictly resolved canonical path, the branch by name. A
    /// store that cannot be resolved now (deleted since minting, say) matches
    /// nothing, even under the spelling it was minted with.
    pub(crate) fn is_for(&self, project_id: &str, store: &Path, branch: &str) -> bool {
        self.project_id == project_id
            && self.branch == branch
            && strict_store_key(store).is_some_and(|key| key == self.store_key)
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        job: &str,
        request: &str,
        project: &str,
        store: &Path,
        branch: &str,
    ) -> Self {
        Self {
            job_id: job.into(),
            request_id: request.into(),
            project_id: project.into(),
            store_key: strict_store_key(store).expect("a test capability's store exists"),
            branch: branch.into(),
        }
    }
}

/// The canonical key of a store a capability is minted for, with no fallback to
/// its spelling: an unresolvable store mints no capability, so its publication
/// is admitted only as an ordinary writer.
fn strict_store_key(store: &Path) -> Option<String> {
    std::fs::canonicalize(store)
        .ok()
        .map(|path| path.to_string_lossy().into_owned())
}

/// Everything needed to publish a delta the store already holds. Deliberately
/// free of the routed request, so a held delta can be republished long after
/// the batch that sealed it returned.
struct DeltaPublication<'a> {
    repository: &'a Path,
    store_dir: &'a Path,
    project_id: &'a str,
    branch: &'a str,
    base_commit: &'a str,
    delta_commit: &'a str,
    message: &'a str,
    author: Option<&'a PublicationIdentity>,
    /// The job whose check status a landing invalidates.
    job_id: Option<&'a str>,
    /// The run that sealed the delta, whose session the publication authority
    /// checks. `None` for system publications and held rows recorded before
    /// held rows named their run.
    run_id: Option<&'a str>,
    /// The enclosing store-lock hold, whose phases this publication reports.
    trace: Option<&'a JjStoreOperationTrace>,
    /// The in-flight batch this publication is the sealed result of, if any.
    admission: crate::orchestrator::BatchAdmission<'a>,
    /// The key this landing is recorded under in the store's operation log.
    /// `None` for a republished held delta, which has no batch of its own.
    key: Option<String>,
    /// Look for a landing already recorded under `key` since this instant
    /// before landing anything. Set only when a runner process re-drives a
    /// batch an earlier process may have published before it ended.
    prior_since_ms: Option<i64>,
}

fn resolve_runner_publication_target(
    resolution: &super::branch::BranchResolution,
    request: &CellRequest,
) -> Result<RunnerPublicationTarget, String> {
    validate_publication_identity(&resolution.project_id, request)?;
    let Some(request_repository) = request.repository.colocated_path() else {
        return Err("logical-head publication requires a colocated repository".to_string());
    };
    let repository =
        std::fs::canonicalize(&resolution.object_repository_path).map_err(|error| {
            format!(
                "canonicalize logical repository {}: {error}",
                resolution.object_repository_path.display()
            )
        })?;
    let request_repository = std::fs::canonicalize(request_repository).map_err(|error| {
        format!("canonicalize build-slot request repository {request_repository}: {error}")
    })?;
    if request_repository != repository {
        return Err(format!(
            "build-slot publication repository mismatch: request resolves to {}, logical project resolves to {}",
            request_repository.display(), repository.display()
        ));
    }
    let common = git_output(
        &repository,
        &["rev-parse", "--git-common-dir"],
        "resolve git common directory",
    )?;
    let common = std::path::PathBuf::from(common);
    let git_common_dir = if common.is_absolute() {
        common
    } else {
        repository.join(common)
    };
    Ok(RunnerPublicationTarget {
        project_id: resolution.project_id.clone(),
        repository_identity: request.repository.identity(),
        repository,
        store_dir: resolution.repository_path.clone(),
        git_common_dir,
        branch: resolution.rev.clone(),
    })
}

/// Install a routed delta's objects in the project store, pin them, and verify
/// the delta descends from its declared base. Every failure here leaves the
/// store without the delta, so nothing can be held.
fn make_delta_available(
    orch: &Orchestrator,
    repository: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
) -> Result<AvailableDelta, DeltaNotInstalled> {
    let (consume_receipt, installed_pack) =
        make_delta_objects_available(orch, repository, request, delta)?;
    // An installed upload is still staged here: only a publication attempt
    // consumes it.
    let not_pinned = |error: String| DeltaNotInstalled {
        error,
        upload_staged: consume_receipt,
    };
    let pin = crate::jj::pin_validated_delta(
        repository,
        &delta.base_commit,
        &delta.delta_commit,
        installed_pack.as_deref(),
    )
    .map_err(not_pinned)?;
    verify_available_delta(repository, delta).map_err(not_pinned)?;
    Ok(AvailableDelta {
        consume_receipt,
        _pin: pin,
    })
}

/// A branch prepared for publication: its immutable coordinate, and the
/// database its base relationship is revalidated against under the store lock.
pub struct PublicationCoordinate {
    pub(crate) prepared: PreparedBranch,
    pub(crate) db: std::sync::Arc<crate::storage::LocalDb>,
}

/// Prepare `branch` onto its base for an owner's publication, outside the
/// store lock.
///
/// `sealed` is the invoking run batch's own [`SealedPublication`], minted only
/// from its proofs, so that batch does not hold up its own preparation. Every
/// other in-flight batch on the branch still does.
pub(crate) async fn prepare_publication(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    owner_job_id: Option<&str>,
    sealed: Option<&SealedPublication>,
) -> Result<PublicationCoordinate, PreparationRefusal> {
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
    let mut request = PreparationRequest::new(
        project_id,
        branch,
        owner_job_id.map(str::to_string),
        PreparationPurpose::OwnerCommit,
    );
    request.sealed = sealed.cloned();
    let prepared = prepare_branch(orch, request).await?;
    Ok(PublicationCoordinate { prepared, db })
}

/// Whose publication a commit barrier prepares its branch for.
#[derive(Clone, Copy)]
struct PreparationKey<'a> {
    project_id: &'a str,
    branch: &'a str,
    owner_job_id: Option<&'a str>,
    /// See [`prepare_publication`].
    sealed: Option<&'a SealedPublication>,
}

impl<'a> PreparationKey<'a> {
    /// A routed delta's branch, prepared for its owner, with the sealed result
    /// its installation proved.
    fn for_slot(
        target: &'a RunnerPublicationTarget,
        request: &'a CellRequest,
        sealed: Option<&'a SealedPublication>,
    ) -> Self {
        Self {
            project_id: &target.project_id,
            branch: &target.branch,
            owner_job_id: request
                .owner
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref()),
            sealed,
        }
    }

    fn admission(self) -> crate::orchestrator::BatchAdmission<'a> {
        crate::orchestrator::BatchAdmission::of(self.sealed)
    }

    async fn prepare(self, orch: &Orchestrator) -> Result<PublicationCoordinate, String> {
        prepare_publication(
            orch,
            self.project_id,
            self.branch,
            self.owner_job_id,
            self.sealed,
        )
        .await
        .map_err(|refusal| refusal.to_string())
    }
}

fn unprepared(reason: &str) -> String {
    format!("its branch could not be prepared for publication ({reason})")
}

/// A routed delta made ready to land: installed, pinned, its branch prepared,
/// and — when it could be — integrated against the head that preparation
/// captured.
///
/// Everything here is computed without the store lock. The objects are pinned
/// from installation until the landing transaction commits or a held ref takes
/// over (I4), and the plan is only used under the lock if the branch is still
/// at the head it was computed against (I3). A branch that could not be
/// prepared is kept as the reason, so the installed delta is held with it and
/// never reported as having missed the store.
pub struct PreparedSlot {
    available: AvailableDelta,
    /// Planned on the prepared head, never on the branch name.
    plan: Option<IntegrationPlan>,
    pub coordinate: Result<PublicationCoordinate, String>,
    /// The batch's own sealed result, proven by the installation.
    sealed: Option<SealedPublication>,
    /// The agent run publishing it, set by the run barrier. Carried to the
    /// locked publication authority and into a hold, so the run's session is
    /// judged however late the delta lands.
    run_id: Option<String>,
    /// See [`DeltaPublication::prior_since_ms`].
    prior_since_ms: Option<i64>,
}

#[allow(clippy::too_many_arguments)]
fn slot_delta_publication<'a>(
    target: &'a RunnerPublicationTarget,
    request: &'a CellRequest,
    delta: &'a crate::fleet::MutationDelta,
    message: &'a str,
    author: Option<&'a PublicationIdentity>,
    trace: Option<&'a JjStoreOperationTrace>,
    admission: crate::orchestrator::BatchAdmission<'a>,
    run_id: Option<&'a str>,
    prior_since_ms: Option<i64>,
) -> DeltaPublication<'a> {
    DeltaPublication {
        repository: &target.repository,
        store_dir: &target.store_dir,
        project_id: &target.project_id,
        branch: &target.branch,
        base_commit: &delta.base_commit,
        delta_commit: &delta.delta_commit,
        message,
        author,
        job_id: request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref()),
        run_id,
        trace,
        admission,
        key: Some(publication_key(&request.request_id)),
        prior_since_ms,
    }
}

/// Install, pin, prepare, and integrate a routed delta without holding the
/// store lock.
///
/// Only installation can fail the publication here, and then nothing is in
/// the store and nothing is held. A branch that cannot be prepared, or an
/// integration that cannot be planned, is carried to the barrier, which holds
/// the delta or plans again under the lock.
pub async fn prepare_slot_publication(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
) -> Result<PreparedSlot, SlotPublicationError> {
    debug_assert_eq!(target.project_id, request.project_id);
    debug_assert_eq!(target.repository_identity, request.repository.identity());
    debug_assert!(target.git_common_dir.is_absolute());
    let available =
        make_delta_available(orch, &target.repository, request, delta).map_err(|unavailable| {
            SlotPublicationError::NotInStore {
                delta: delta.delta_commit.clone(),
                error: unavailable.error,
                upload_staged: unavailable.upload_staged,
            }
        })?;
    let sealed = SealedPublication::delivered(&available, target, request);
    let mut prepared = PreparedSlot {
        available,
        plan: None,
        coordinate: Err(String::new()),
        sealed,
        run_id: None,
        prior_since_ms: None,
    };
    if crate::jj::is_request_branch(&target.branch) {
        // Nothing to prepare: a request branch is sealed exactly on the run's
        // base, and preparation refuses the namespace by name.
        prepared.coordinate = exact_request_coordinate(orch, target, request).await;
    } else {
        prepare_slot_branch(orch, target, request, delta, message, author, &mut prepared).await;
    }
    Ok(prepared)
}

/// Runs once, right after the next exact coordinate captures its target's tip,
/// so a test can move the target inside the seal's preparation interval.
#[cfg(test)]
pub(crate) static AFTER_EXACT_CAPTURE: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

/// The exact coordinate an operator request's branch is sealed at: head and
/// base are both the run's base, and the target is the project's default
/// branch at its current tip. The branch does not exist yet; the publication
/// creates it, expecting it absent, under the store lock.
async fn exact_request_coordinate(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
) -> Result<PublicationCoordinate, String> {
    use crate::orchestrator::base_advance::preparation::{PreparedExport, Provenance};
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &target.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let stored_default = db
        .query_opt(
            "SELECT default_branch FROM projects WHERE id = ?1",
            cairn_db::turso::params![target.project_id.as_str()],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {} is gone", target.project_id))?;
    let config = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        &target.project_id,
    )
    .await
    .map_err(|error| format!("the project's config source could not be selected: {error}"))?;
    let default_branch = crate::config::project_settings::effective_default_branch(
        Some(&config.source()),
        stored_default.as_deref(),
    );
    let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let tip = crate::jj::bookmark_commit(&jj, &target.store_dir, &default_branch)
        .ok_or_else(|| format!("the store has no `{default_branch}` to seal a request onto"))?;
    #[cfg(test)]
    if let Some(hook) = AFTER_EXACT_CAPTURE.lock().unwrap().take() {
        hook();
    }
    let base = request.base_commit.clone();
    let tree = crate::jj::sealed_tree_hash_via_git(&jj, &target.store_dir, &base)?;
    Ok(PublicationCoordinate {
        prepared: PreparedBranch {
            project_id: target.project_id.clone(),
            store: target.store_dir.clone(),
            branch: target.branch.clone(),
            head_before: base.clone(),
            head_after: base.clone(),
            tree,
            provenance: Provenance::Exact {
                target: default_branch,
                tip,
            },
            base_commit: base,
            pinned_base: false,
            advanced: false,
            export: PreparedExport::NotNeeded,
            attempts: 1,
            session: None,
            warnings: Vec::new(),
            advance_pending: None,
            declined_carry: None,
        },
        db,
    })
}

/// What [`seal_request_delta`] sealed: the one commit on the request branch,
/// and the base that is its only parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SealedRequestCommit {
    pub(crate) commit: String,
    pub(crate) base: String,
}

/// Why [`seal_request_delta`] sealed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SealRefusal {
    /// The target moved past the tip the seal captured, so the delta can no
    /// longer be sealed exactly there. Running again on the new tip may.
    BaseMoved(String),
    /// Anything else. Running again would meet the same refusal.
    Refused(String),
}

impl std::fmt::Display for SealRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BaseMoved(why) | Self::Refused(why) => f.write_str(why),
        }
    }
}

/// Seal an accepted operator request's delta as exactly one commit on its own
/// branch `branch` (`crate::jj::REQUEST_BRANCH_PREFIX`), authored by the
/// managed identity, whose only parent is the run's base. The branch must not
/// exist yet: it is created expecting it absent, under the store lock.
///
/// The delta must change something, and only paths `admits` accepts. Anything
/// else is refused; a branch or target that moved before the seal is
/// [`SealRefusal::BaseMoved`]. Either way nothing is kept: an exact seal is
/// never held, stranded or integrated.
pub(crate) async fn seal_request_delta(
    orch: &Orchestrator,
    store_dir: &Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    branch: &str,
    message: &str,
    admits: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Result<SealedRequestCommit, SealRefusal> {
    if !crate::jj::is_request_branch(branch) {
        return Err(SealRefusal::Refused(format!(
            "`{branch}` is not a request branch; a request delta is sealed only under `{}`",
            crate::jj::REQUEST_BRANCH_PREFIX
        )));
    }
    let repository = request.repository.colocated_path().ok_or_else(|| {
        SealRefusal::Refused("a request seal requires a colocated repository".to_string())
    })?;
    let changed =
        delta_paths_outside(Path::new(repository), delta, &|_| false).map_err(|error| {
            SealRefusal::Refused(format!(
                "the delta's changed paths could not be read: {error}"
            ))
        })?;
    if changed.is_empty() {
        return Err(SealRefusal::Refused(
            "the command changed nothing, so there is nothing to seal".to_string(),
        ));
    }
    let author = cairn_vcs::PublicationIdentity::new(
        cairn_vcs::MANAGED_IDENTITY_NAME,
        cairn_vcs::MANAGED_IDENTITY_EMAIL,
    );
    let published = publish_and_seal_slot_delta_within(
        orch,
        store_dir,
        request,
        delta,
        branch,
        message,
        Some(&author),
        Some(admits),
    )
    .await
    .map_err(SealRefusal::Refused)?
    .ok_or_else(|| {
        SealRefusal::BaseMoved(format!(
            "`{branch}` or its target moved before the seal; nothing was sealed"
        ))
    })?;
    if !published.landed_on_tested_base || published.patch.is_empty() {
        return Err(SealRefusal::Refused(format!(
            "the seal of `{branch}` did not produce one commit on the run's base {}",
            delta.base_commit
        )));
    }
    Ok(SealedRequestCommit {
        commit: published.commit,
        base: delta.base_commit.clone(),
    })
}

/// Prepare (again) the branch an installed delta lands on, and plan the delta
/// onto the head that preparation captured.
async fn prepare_slot_branch(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    prepared: &mut PreparedSlot,
) {
    prepared.plan = None;
    let coordinate = PreparationKey::for_slot(target, request, prepared.sealed.as_ref())
        .prepare(orch)
        .await;
    prepared.coordinate = coordinate;
    if let Ok(coordinate) = &prepared.coordinate {
        // Planning only: nothing is admitted or moved here.
        let publication = slot_delta_publication(
            target,
            request,
            delta,
            message,
            author,
            None,
            crate::orchestrator::BatchAdmission::None,
            None,
            None,
        );
        prepared.plan =
            plan_integration(orch, &publication, coordinate.prepared.head_after.clone())
                .await
                .ok();
    }
}

/// Land a prepared delta onto `expected_head` under the caller's branch
/// reservation and store guard.
///
/// The caller revalidated the prepared coordinate under `guard` before its
/// first landing, and `expected_head` is the exact head the branch holds now:
/// the prepared head, or the one the held deltas drained ahead of this delta
/// left under the same guard. A delta whose branch could not be prepared, or
/// whose landing fails after installation, is held here; one that conflicts
/// with the head is stranded.
#[allow(clippy::too_many_arguments)]
async fn land_prepared_slot_delta(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
    prepared: PreparedSlot,
) -> Result<SlotPublication, SlotPublicationError> {
    // `available` is kept to the end: its pin protects the delta's objects
    // until the landing transaction has committed or a held ref has taken over.
    let PreparedSlot {
        available,
        plan,
        coordinate,
        sealed,
        run_id,
        prior_since_ms,
    } = prepared;
    let trace = guard.trace();
    let admission = crate::orchestrator::BatchAdmission::of(sealed.as_ref());
    let publication = slot_delta_publication(
        target,
        request,
        delta,
        message,
        author,
        Some(&trace),
        admission,
        run_id.as_deref(),
        prior_since_ms,
    );
    let landed = match &coordinate {
        Ok(coordinate) => {
            publish_available_delta(
                orch,
                &publication,
                &coordinate.prepared,
                &coordinate.db,
                reservation,
                guard,
                expected_head,
                plan,
            )
            .await
        }
        Err(reason) => Err(PublishFailure::Failed(unprepared(reason))),
    };
    match landed {
        Ok(outcome) => Ok(SlotPublication {
            consume_receipt: available.consume_receipt,
            outcome,
        }),
        Err(PublishFailure::Conflicted { head, paths }) => {
            let _phase = trace.phase("strand conflicted delta");
            Err(SlotPublicationError::Straddled(strand_conflicted_delta(
                &target.repository,
                request,
                delta,
                &head,
                &paths,
            )))
        }
        Err(PublishFailure::Retired(retired)) => {
            let _phase = trace.phase("strand retired delta");
            let reference = stranded_ref_name(publication.job_id, &request.attempt_id);
            Err(SlotPublicationError::Retired(format!(
                "{retired} {}",
                keep_stranded_delta(&target.repository, &reference, &delta.delta_commit)
            )))
        }
        Err(PublishFailure::Failed(error)) => Err(hold_slot_delta(
            orch,
            target,
            request,
            delta,
            message,
            author,
            run_id.as_deref(),
            available,
            Some(&trace),
            &error,
        )
        .await),
    }
}

/// Hold an installed delta that could not land. Written while `available`
/// still pins the objects, so the ref takes over protecting them before the
/// pin is released.
#[allow(clippy::too_many_arguments)]
async fn hold_slot_delta(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    run_id: Option<&str>,
    available: AvailableDelta,
    trace: Option<&JjStoreOperationTrace>,
    error: &str,
) -> SlotPublicationError {
    let _phase = trace.map(|trace| trace.phase("hold delta"));
    let held = held::hold_delta(
        orch,
        held::Hold {
            project_id: &target.project_id,
            store_dir: &target.store_dir,
            repository: &target.repository,
            branch: &target.branch,
            job_id: request
                .owner
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref()),
            run_id,
            attempt_id: &request.attempt_id,
            base_commit: &delta.base_commit,
            delta_commit: &delta.delta_commit,
            message,
            author,
            error,
        },
    )
    .await;
    let consume_receipt = available.consume_receipt;
    drop(available);
    SlotPublicationError::Held {
        consume_receipt,
        held: Box::new(held),
    }
}

/// A routed delta a commit barrier lands after whatever held work it drains.
pub struct OwnDelta<'a> {
    target: &'a RunnerPublicationTarget,
    request: &'a CellRequest,
    delta: &'a crate::fleet::MutationDelta,
    message: &'a str,
    author: Option<&'a PublicationIdentity>,
    slot: PreparedSlot,
    fold: DeltaFold,
}

/// How a barrier lands its own delta once the branch is prepared and guarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeltaFold {
    /// An agent's edits: merged onto whatever head the branch holds, and held
    /// when they cannot land.
    Integrate,
    /// A check's output, valid only for the tree it ran on: it lands only on
    /// that exact head, and is otherwise discarded, never held, so no later
    /// drain can replay stale output onto a newer head.
    Exact,
}

/// What a prepared barrier did. Its store lock is already released.
struct PreparedBarrier {
    drained: Vec<held::Drained>,
    /// The own delta's landing, hold, or strand, when it was given one.
    own: Option<Result<SlotPublication, SlotPublicationError>>,
}

/// The one commit barrier every managed landing on a branch goes through: a
/// run batch's own delta, the held deltas a commit_msg or a PR action drains
/// ahead of it, and a system check's fix.
///
/// The branch is prepared with nothing held. Then the branch is reserved, and
/// only then the store guard taken, so a reservation is never awaited under
/// the guard. Under both the original capture is revalidated before anything
/// moves; if the branch, its base, or its relationship moved in between, both
/// are released and the branch is prepared again, at most
/// [`PREPARATION_ATTEMPTS`] times, so preparation never runs under this
/// barrier's own reservation. Once it holds, held deltas land oldest first and
/// then the own delta, each revalidated against the exact head the one before
/// it left under this same guard. The guard is released after the landings and
/// the reservation after any hold or strand is written, so the settlement that
/// follows (origin push, receipt) holds neither. Nothing lands on a head that
/// was not prepared, and an installed delta that cannot land is held, never
/// dropped.
async fn prepared_barrier(
    orch: &Orchestrator,
    store: Option<&Path>,
    operation: &str,
    drain: bool,
    key: PreparationKey<'_>,
    mut own: Option<OwnDelta<'_>>,
) -> PreparedBarrier {
    // A delta carries the coordinate prepared with its installation.
    let mut standalone = match own {
        Some(_) => Err(String::new()),
        None => key.prepare(orch).await,
    };
    let mut attempt = 0;
    loop {
        attempt += 1;
        let coordinate = match own.as_ref().map_or(&standalone, |own| &own.slot.coordinate) {
            Ok(coordinate) => coordinate,
            Err(reason) => {
                let reason = unprepared(reason);
                return refuse_barrier(orch, key, drain, own, &reason).await;
            }
        };
        let Some(store_path) = store else {
            let reason = "the branch's store has no lock to publish under";
            return refuse_barrier(orch, key, drain, own, reason).await;
        };
        // Held until this function returns: through the landings and any
        // hold or strand they leave.
        let reservation = match orch
            .reserve_branches(store_path, &[key.branch], operation, STORE_LOCK_TIMEOUT)
            .await
        {
            Ok(reservation) => reservation,
            Err(error) => return refuse_barrier(orch, key, drain, own, &error).await,
        };
        let guard = match acquire_store_lock(
            orch,
            store,
            crate::orchestrator::StoreLockClass::Foreground,
            operation,
            STORE_LOCK_TIMEOUT,
        )
        .await
        {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                let reason = "the branch's store has no lock to publish under";
                return refuse_barrier(orch, key, drain, own, reason).await;
            }
            Err(error) => return refuse_barrier(orch, key, drain, own, &error).await,
        };
        match coordinate.prepared.revalidate(&coordinate.db, &guard).await {
            Ok(()) => {}
            // An exact coordinate is pinned to the tip it captured, and its
            // namespace is never prepared, so preparing again cannot help:
            // the delta is superseded, and its caller runs again on the new tip.
            Err(PreparationRefusal::Moved { what })
                if matches!(
                    coordinate.prepared.provenance,
                    crate::orchestrator::base_advance::preparation::Provenance::Exact { .. }
                ) && own.as_ref().is_some_and(|own| own.fold == DeltaFold::Exact) =>
            {
                drop(guard);
                drop(reservation);
                log::info!(
                    "{operation} on `{}`: {what} after its exact capture; superseded",
                    key.branch
                );
                return PreparedBarrier {
                    drained: Vec::new(),
                    own: Some(Err(SlotPublicationError::Superseded)),
                };
            }
            Err(PreparationRefusal::Moved { what }) if attempt < PREPARATION_ATTEMPTS => {
                drop(guard);
                drop(reservation);
                log::info!(
                    "{operation} on `{}`: {what} after preparation; preparing it again",
                    key.branch
                );
                match own.as_mut() {
                    Some(own) => {
                        prepare_slot_branch(
                            orch,
                            own.target,
                            own.request,
                            own.delta,
                            own.message,
                            own.author,
                            &mut own.slot,
                        )
                        .await
                    }
                    None => standalone = key.prepare(orch).await,
                }
                continue;
            }
            Err(refusal) => {
                drop(guard);
                let reason = unprepared(&refusal.to_string());
                return refuse_barrier(orch, key, drain, own, &reason).await;
            }
        }
        // Every landing below moves the branch and mints its write permit
        // under this guard, which refuses any in-flight run batch on the
        // branch but this barrier's own sealed one: a batch that parked after
        // preparation is seen there.
        let mut drained = Vec::new();
        let mut head = coordinate.prepared.head_after.clone();
        if drain {
            match held::drain_held_publications(
                orch,
                &coordinate.prepared,
                &coordinate.db,
                &reservation,
                &guard,
                &head,
                key.admission(),
            )
            .await
            {
                Ok(drain) => {
                    drained = drain.drained;
                    head = drain.head;
                }
                // Revalidated just above under this guard, so nothing moved
                // and nothing was drained: a store or database failure.
                Err(refusal) => {
                    drop(guard);
                    let reason = unprepared(&refusal.to_string());
                    return refuse_barrier(orch, key, drain, own, &reason).await;
                }
            }
        }
        let landed = match own {
            Some(own) if own.fold == DeltaFold::Exact => {
                Some(land_prepared_check_delta(orch, own, &reservation, &guard, &head).await)
            }
            Some(own) => Some(
                land_prepared_slot_delta(
                    orch,
                    own.target,
                    own.request,
                    own.delta,
                    own.message,
                    own.author,
                    &reservation,
                    &guard,
                    &head,
                    own.slot,
                )
                .await,
            ),
            None => None,
        };
        drop(guard);
        drop(reservation);
        return PreparedBarrier {
            drained,
            own: landed,
        };
    }
}

/// A barrier that could land nothing: its branch could not be prepared, its
/// lock not taken, or its capture kept moving. An installed own delta is held
/// with the reason — never dropped, never reported as missing the store — and
/// held work on the branch stays held, and says so.
async fn refuse_barrier(
    orch: &Orchestrator,
    key: PreparationKey<'_>,
    drain: bool,
    own: Option<OwnDelta<'_>>,
    reason: &str,
) -> PreparedBarrier {
    let mut drained = Vec::new();
    if drain {
        match held::held_rows(&orch.db.local, key.project_id, key.branch).await {
            Ok(rows) if rows.is_empty() => {}
            Ok(_) => drained.push(held::Drained::Note(format!(
                "⚠️ Held commits on this branch could not be published: {reason}. They stay held."
            ))),
            Err(error) => drained.push(held::Drained::Note(format!(
                "⚠️ Could not check this branch for held commits, so none were published: {error}."
            ))),
        }
    }
    let own = match own {
        // Dropping the slot releases the pin: check output is discarded.
        Some(own) if own.fold == DeltaFold::Exact => Some(Err(SlotPublicationError::Discarded(
            format!("check output discarded: {reason}"),
        ))),
        Some(own) => Some(Err(hold_slot_delta(
            orch,
            own.target,
            own.request,
            own.delta,
            own.message,
            own.author,
            own.slot.run_id.as_deref(),
            own.slot.available,
            None,
            reason,
        )
        .await)),
        None => None,
    };
    PreparedBarrier { drained, own }
}

/// [`prepared_barrier`] for a routed delta: what it drained, and the delta's
/// landing, hold, or strand.
pub async fn delta_barrier(
    orch: &Orchestrator,
    store: Option<&Path>,
    operation: &str,
    drain: bool,
    own: OwnDelta<'_>,
) -> (
    Vec<held::Drained>,
    Result<SlotPublication, SlotPublicationError>,
) {
    let sealed = own.slot.sealed.clone();
    let key = PreparationKey::for_slot(own.target, own.request, sealed.as_ref());
    let barrier = prepared_barrier(orch, store, operation, drain, key, Some(own)).await;
    let landed = barrier
        .own
        .expect("a prepared barrier answers for the delta it was given");
    (barrier.drained, landed)
}

/// A routed publication's outcome, with the successful target needed to push.
type RoutedPublication = Result<(SlotPublication, RunnerPublicationTarget), SlotPublicationError>;

fn not_in_store(delta: &crate::fleet::MutationDelta, error: String) -> SlotPublicationError {
    SlotPublicationError::NotInStore {
        delta: delta.delta_commit.clone(),
        error,
        upload_staged: false,
    }
}

/// A managed batch's commit barrier: drain the branch's held deltas, then land
/// this batch's own, all through the prepared barrier.
///
/// A commit_msg drains held work whether or not this batch changed anything: a
/// trivial batch with a commit_msg is the lever an agent is given for
/// publishing a held commit now.
async fn logical_commit_barrier(
    orch: &Orchestrator,
    s: &RunBatchSettlement,
    resolution: &super::branch::BranchResolution,
    message: &str,
    delta: Option<&crate::fleet::MutationDelta>,
    request: Option<&CellRequest>,
    author: Option<&PublicationIdentity>,
) -> (
    Option<RoutedPublication>,
    Vec<held::Drained>,
    Option<SealedPublication>,
) {
    const OPERATION: &str = "run commit barrier publication";
    let store = s.store_lock.as_deref();
    let owner_job_id = s
        .run_context
        .as_ref()
        .map(|context| context.job_id.as_str());
    let Some(delta) = delta else {
        // Settlement runs only after this batch won its settle gate, and it
        // read the batch's outcomes back with no delta among them: its sealed
        // result is verified empty, so it can publish nothing more and is
        // named as sealed rather than holding up its own drain. Any other
        // batch on the branch still does.
        let sealed =
            request.and_then(|request| SealedPublication::verified_empty(s, resolution, request));
        let key = PreparationKey {
            project_id: &resolution.project_id,
            branch: &resolution.rev,
            owner_job_id,
            sealed: sealed.as_ref(),
        };
        let barrier = prepared_barrier(orch, store, OPERATION, true, key, None).await;
        return (None, barrier.drained, sealed);
    };
    let prepared = match (store, request) {
        (Some(_), Some(request)) => match resolve_runner_publication_target(resolution, request) {
            Ok(target) => {
                match prepare_slot_publication(orch, &target, request, delta, message, author).await
                {
                    // The run publishing it, judged by the locked publication
                    // authority and recorded with any hold.
                    Ok(mut slot) => {
                        slot.run_id = s.request.run_id.clone();
                        // Set on a settlement a later runner process rebuilt:
                        // the landing first looks for its earlier one.
                        slot.prior_since_ms = s.prior_publication_since_ms;
                        Ok((target, slot, request))
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(not_in_store(delta, error)),
        },
        (None, _) => Err(not_in_store(
            delta,
            "build-slot publication has no resolved shared-store lock path".to_string(),
        )),
        (Some(_), None) => Err(not_in_store(
            delta,
            "the routed request that sealed this delta is missing".to_string(),
        )),
    };
    match prepared {
        Ok((target, slot, request)) => {
            let sealed = slot.sealed.clone();
            let (drained, landed) = delta_barrier(
                orch,
                store,
                OPERATION,
                true,
                OwnDelta {
                    target: &target,
                    request,
                    delta,
                    message,
                    author,
                    slot,
                    fold: DeltaFold::Integrate,
                },
            )
            .await;
            let routed = match landed {
                Ok(publication) => Ok((publication, target)),
                Err(error) => Err(error),
            };
            (Some(routed), drained, sealed)
        }
        Err(failed) => {
            // This batch's delta never reached the store, so its sealed result
            // was not captured here and it is not named: the drain prepares as
            // any other writer on the branch would.
            let key = PreparationKey {
                project_id: &resolution.project_id,
                branch: &resolution.rev,
                owner_job_id,
                sealed: None,
            };
            let barrier = prepared_barrier(orch, store, OPERATION, true, key, None).await;
            (Some(Err(failed)), barrier.drained, None)
        }
    }
}

/// Prepare, land, and capture the patch of a routed delta in one call, through
/// the same prepared barrier production publishes through.
#[cfg(any(test, feature = "test-utils"))]
async fn publish_visible_slot_delta(
    orch: &Orchestrator,
    target: &RunnerPublicationTarget,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
    author: Option<&PublicationIdentity>,
    _trace: Option<&JjStoreOperationTrace>,
) -> Result<SlotPublication, SlotPublicationError> {
    let prepared = prepare_slot_publication(orch, target, request, delta, message, author).await?;
    let (_, landed) = delta_barrier(
        orch,
        Some(&target.store_dir),
        "slot delta publication",
        false,
        OwnDelta {
            target,
            request,
            delta,
            message,
            author,
            slot: prepared,
            fold: DeltaFold::Integrate,
        },
    )
    .await;
    let mut publication = landed?;
    publication.outcome.capture_patch(&target.repository);
    Ok(publication)
}

/// The merge base for a delta whose parent is a commit its batch's execution
/// home carried forward unpublished.
///
/// Once the branch carries that parent, the parent: the delta then contributes
/// exactly what its batch did, including an undo of the parent's own lines.
/// While the parent is a held delta still waiting on this branch, nothing: this
/// delta is held behind it, because publishing it first would land the batch's
/// edits of a change the branch does not have yet, and the held commit landing
/// afterwards would then re-apply whatever the batch undid. A parent a drain
/// already landed here is on the branch even when a later commit (a sibling's
/// write) rewrote its lines so the head no longer reads as carrying it, so it
/// is still the merge base. A parent the runner never received (it never
/// reached the store) is published together with the delta, against the routed
/// base.
async fn merge_base_for_carried_parent(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
    parent: &str,
    head: &str,
) -> Result<String, PublishFailure> {
    let repository = publication.repository;
    if matches!(
        crate::jj::integrate_delta_onto_head(repository, publication.base_commit, parent, head)?,
        crate::jj::Integration::AlreadyLanded
    ) {
        return Ok(parent.to_string());
    }
    let pending = held::held_rows(&orch.db.local, publication.project_id, publication.branch)
        .await
        .map_err(PublishFailure::Failed)?;
    if let Some(row) = pending.iter().find(|row| {
        row.delta_commit != publication.delta_commit
            && git_is_ancestor(repository, &row.delta_commit, parent)
    }) {
        return Err(PublishFailure::Failed(format!(
            "this batch was built on commit {}, which an earlier batch made and which is still \
             waiting to be published to this branch, so this one waits behind it",
            row.delta_commit
        )));
    }
    if held::landed_here(
        &orch.db.local,
        publication.project_id,
        publication.branch,
        parent,
    )
    .await
    .map_err(PublishFailure::Failed)?
    {
        return Ok(parent.to_string());
    }
    Ok(publication.base_commit.to_string())
}

fn git_is_ancestor(repository: &Path, ancestor: &str, descendant: &str) -> bool {
    std::process::Command::new("git")
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .current_dir(repository)
        .status()
        .is_ok_and(|status| status.success())
}

/// What landing a delta on one particular head would publish.
///
/// A function of that head, the delta, and the message alone — except when the
/// delta's parent is a carried commit, whose merge base also depends on which
/// held deltas are waiting, which a head comparison cannot revalidate. Such a
/// plan is never reused under the lock.
struct IntegrationPlan {
    head: String,
    reusable: bool,
    landing: PlannedLanding,
}

enum PlannedLanding {
    Land {
        proposed: String,
        integrated: bool,
        mode: cairn_vcs::PublicationMode,
        amend_converted: bool,
        /// The merged commit, its tree, and the blobs the merge wrote are
        /// ref-less until the transaction commits.
        _pin: Option<crate::jj::DeltaObjectPin>,
    },
    AlreadyLanded,
    Conflicted {
        paths: Vec<String>,
    },
}

/// Integrate a delta onto `head`. Needs no exclusion: it writes only
/// unreferenced objects, which it pins, and reads immutable commits.
async fn plan_integration(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
    head: String,
) -> Result<IntegrationPlan, PublishFailure> {
    let DeltaPublication {
        repository,
        base_commit,
        delta_commit,
        message,
        ..
    } = *publication;
    // The delta's own parent is the commit its batch opened at: the routed base,
    // or an unpublished commit the execution home carried forward. In the
    // second case the batch's work is the diff against that parent, so that is
    // the merge base once the branch carries it.
    let parent = git_output(
        repository,
        &["rev-parse", &format!("{delta_commit}^1")],
        "read the delta's parent",
    )?;
    let carried = parent != base_commit;
    let merge_base = if carried {
        merge_base_for_carried_parent(orch, publication, &parent, &head).await?
    } else {
        base_commit.to_string()
    };
    // A carried parent published together with this delta lands as part of one
    // single-parent commit. A hand-made merge among those carried commits
    // loses its other parents there, so the commit records what they brought
    // in, for the catch-up merge and replay to read.
    let flattened = if carried && merge_base == base_commit {
        crate::jj::flattened_merge_parents(repository, base_commit, &parent).unwrap_or_else(
            |error| {
                log::warn!(
                    "delta {delta_commit}: could not list the merges its carried parent holds, so \
                     none is recorded: {error}"
                );
                Vec::new()
            },
        )
    } else {
        Vec::new()
    };
    let plan = |landing| IntegrationPlan {
        head: head.clone(),
        reusable: !carried,
        landing,
    };
    let integration =
        crate::jj::integrate_delta_onto_head(repository, &merge_base, delta_commit, &head)?;
    let mut pin = None;
    let (proposed, integrated) = match integration {
        crate::jj::Integration::Unmoved if parent == head => (delta_commit.to_string(), false),
        // The branch never held the carried parent, which is published together
        // with this delta: the delta's tree re-rooted onto the head.
        crate::jj::Integration::Unmoved => {
            let commit = crate::jj::reparent_delta_onto_head(repository, delta_commit, &head)?;
            pin = Some(crate::jj::pin_validated_delta(
                repository, &head, &commit, None,
            )?);
            (commit, false)
        }
        crate::jj::Integration::AlreadyLanded => return Ok(plan(PlannedLanding::AlreadyLanded)),
        crate::jj::Integration::Commit(commit) => {
            pin = Some(crate::jj::pin_validated_delta(
                repository, &head, &commit, None,
            )?);
            (commit, true)
        }
        crate::jj::Integration::Conflicted { paths } => {
            return Ok(plan(PlannedLanding::Conflicted { paths }))
        }
    };
    let head_description = if integrated && message == "^" {
        Some(git_output(
            repository,
            &["log", "-1", "--format=%B", &head],
            "read the logical head description for a converted amend",
        )?)
    } else {
        None
    };
    let (mode, amend_converted) = publication_mode(message, head_description.as_deref());
    let mode = if flattened.is_empty() {
        mode
    } else {
        // An amend publishes as a child carrying the head's description, so
        // the record rides on that description the same way.
        let description = match mode {
            cairn_vcs::PublicationMode::Child { description } => description,
            cairn_vcs::PublicationMode::Amend => git_output(
                repository,
                &["log", "-1", "--format=%B", &head],
                "read the logical head description to record a flattened merge",
            )?,
        };
        cairn_vcs::PublicationMode::Child {
            description: crate::jj::with_integration_trailers(&description, &flattened),
        }
    };
    Ok(plan(PlannedLanding::Land {
        proposed,
        integrated,
        mode,
        amend_converted,
        _pin: pin,
    }))
}

/// Check publication authority, then recover the keyed landing under the caller's
/// store lock. Recovery precedes stale-head rejection: that head may have moved
/// because this exact request already published before the runner stopped.
async fn recover_prior_publication(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
) -> Result<Option<SlotPublicationOutcome>, PublishFailure> {
    let DeltaPublication {
        store_dir,
        branch,
        job_id,
        run_id,
        trace,
        ..
    } = *publication;
    if let Some(job_id) = job_id {
        let _checking = trace.map(|trace| trace.phase("publication authority"));
        match super::branch::publication_authority(&orch.db, job_id, run_id, Some(branch)).await {
            super::branch::PublicationAuthority::Authorized => {}
            super::branch::PublicationAuthority::Retired(retired) => {
                return Err(PublishFailure::Retired(retired))
            }
            super::branch::PublicationAuthority::Unknown(error) => {
                return Err(PublishFailure::Failed(format!(
                    "could not confirm that this job may still publish to `{branch}`: {error}"
                )))
            }
        }
    }
    let (Some(key), Some(since)) = (publication.key.clone(), publication.prior_since_ms) else {
        return Ok(None);
    };
    let _checking = trace.map(|trace| trace.phase("find prior publication"));
    let (store, bookmark) = (store_dir.to_path_buf(), branch.to_string());
    let found = tokio::task::spawn_blocking(move || {
        cairn_vcs::find_keyed_publication(&store, &bookmark, &key, since)
    })
    .await
    .map_err(|error| format!("publication lookup worker failed: {error}"))?
    .map_err(|error| {
        format!(
            "could not read whether an earlier Cairn process already published this batch: {error}"
        )
    })?;
    match found {
        Some(head) => {
            let export = crate::jj::export_branch_head(
                &crate::jj::environment(&orch.jj_binary_path, &orch.config_dir),
                store_dir,
                branch,
            )
            .await;
            // The keyed commit proves this request landed, but later commits
            // may now own the bookmark. Repair the projection from the current
            // literal branch, never from the historical request's head.
            let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
            let (store, bookmark) = (store_dir.to_path_buf(), branch.to_string());
            let current = tokio::task::spawn_blocking(move || {
                crate::jj::bookmark_commit_checked(&jj, &store, &bookmark)
            })
            .await
            .map_err(|error| format!("branch head lookup worker failed: {error}"))
            .and_then(|result| result)
            .and_then(|head| head.ok_or_else(|| "the local bookmark is absent".to_string()));
            let projection = match current {
                Ok(current) => {
                    match crate::execution::routing::owning_db_for_project(
                        &orch.db,
                        publication.project_id,
                    )
                    .await
                    {
                        Ok(db) => record_accepted_branch_head(
                            &db,
                            publication.project_id,
                            branch,
                            &current,
                            export,
                        )
                        .await,
                        Err(error) => Err(format!(
                            "earlier publication accepted; pull-request head bookkeeping could not open its database: {error}; export: {export:?}"
                        )),
                    }
                }
                Err(error) => Err(format!(
                    "earlier publication accepted; pull-request head bookkeeping could not read the current bookmark: {error}; export: {export:?}"
                )),
            };
            Ok(Some(SlotPublicationOutcome::PublishedEarlier {
                head,
                export: projection,
            }))
        }
        None => Ok(None),
    }
}

/// Land a delta the project store already holds onto its prepared branch.
///
/// Caller holds `reservation` on the branch and then `guard`, the canonical
/// per-store lock, and keeps the delta's objects pinned for the duration. Shared by a batch's own publication and by
/// the republication of a held delta, so both land through one funnel.
///
/// The branch name is never re-read to find a head to land on. `expected_head`
/// is the head the caller established under this guard: the prepared head, or
/// the exact head its own earlier landings left. Immediately before the
/// transaction the prepared coordinate is revalidated against it — base,
/// relationship, bound conflict session, and head — so a delta lands only on a
/// head prepared onto the base it was prepared against.
///
/// `prepared` is an integration planned before the lock, used only when it was
/// planned on `expected_head`; otherwise the integration is computed again here
/// against that head, so the outcome is the same either way (I3). The
/// transaction itself still refuses a bookmark that is no longer that head.
/// The patch is not captured here: it is a read of two immutable commits, left
/// to [`SlotPublicationOutcome::capture_patch`] once the lock is released.
#[allow(clippy::too_many_arguments)]
async fn publish_available_delta(
    orch: &Orchestrator,
    publication: &DeltaPublication<'_>,
    coordinate: &PreparedBranch,
    db: &crate::storage::LocalDb,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
    prepared: Option<IntegrationPlan>,
) -> Result<SlotPublicationOutcome, PublishFailure> {
    let DeltaPublication {
        store_dir,
        branch,
        author,
        job_id,
        trace,
        admission,
        ..
    } = *publication;
    if coordinate.branch != branch {
        return Err(PublishFailure::Failed(format!(
            "the branch was prepared as `{}`, not `{branch}`",
            coordinate.branch
        )));
    }
    if !reservation.covers(&coordinate.store, branch) {
        return Err(PublishFailure::Failed(format!(
            "publishing to `{branch}` requires its branch reservation, which this writer does \
             not hold"
        )));
    }
    if let Some(prior) = recover_prior_publication(orch, publication).await? {
        return Ok(prior);
    }

    let _admission = guard
        .branch_write_permit(db, reservation, &coordinate.project_id, branch, admission)
        .await
        .map_err(|refusal| PublishFailure::Failed(refusal.to_string()))?;
    let revalidating = trace.map(|trace| trace.phase("revalidate prepared coordinate"));
    coordinate
        .revalidate_for_publication(db, guard, expected_head)
        .await
        .map_err(|refusal| PublishFailure::Failed(refusal.to_string()))?;
    drop(revalidating);
    let head = expected_head.to_string();
    let plan = match prepared {
        Some(plan) if plan.reusable && plan.head == head => plan,
        prepared => {
            if let Some(stale) = prepared.filter(|plan| plan.head != head) {
                log::info!(
                    "delta publication on `{branch}`: planned on {} but landing on {head}, which \
                     held deltas reached first; integrating again under the store lock",
                    stale.head
                );
            }
            let _integrating = trace.map(|trace| trace.phase("integrate"));
            plan_integration(orch, publication, head).await?
        }
    };
    let IntegrationPlan { head, landing, .. } = plan;
    let (proposed, integrated, mode, amend_converted, _pin) = match landing {
        PlannedLanding::AlreadyLanded => return Ok(SlotPublicationOutcome::AlreadyLanded { head }),
        PlannedLanding::Conflicted { paths } => {
            return Err(PublishFailure::Conflicted { head, paths })
        }
        PlannedLanding::Land {
            proposed,
            integrated,
            mode,
            amend_converted,
            _pin,
        } => (proposed, integrated, mode, amend_converted, _pin),
    };
    // Carried for BOTH modes: an amend re-stamps the committer even though it
    // preserves the author, so withholding the identity here leaves the
    // amended commit unpushable.
    let identity = author.cloned();
    let fence_db = crate::orchestrator::base_advance::recovery_fence_db(orch, store_dir).await;
    crate::orchestrator::branch_recovery::refuse_if_fenced(
        &fence_db,
        store_dir,
        &[branch],
        "This commit",
    )
    .await?;
    // An exact coordinate's branch is created here, at its head, only while
    // it is absent; the transaction below then moves it from that head.
    let created = create_exact_branch(coordinate, store_dir, branch, &head)?;
    let published = crate::jj::publish_logical_head_exported(
        &crate::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        store_dir,
        branch,
        &head,
        crate::jj::ProposedPublication::DeltaCommit(crate::jj::ProposedDelta {
            commit: proposed,
            key: publication.key.clone(),
        }),
        identity,
        mode,
    )
    .await;
    let crate::jj::PublishedLogicalHead {
        landed,
        export,
        timings,
    } = match published {
        Ok(published) => published,
        Err(error) => {
            if created {
                remove_created_exact_branch(store_dir, branch, &head);
            }
            return Err(error.into());
        }
    };
    if let Some(trace) = trace {
        trace.record_publication(&timings);
    }
    let export =
        record_accepted_branch_head(db, publication.project_id, branch, &landed.head, export).await;
    // Nothing below may fail the publication: the bookmark has moved, and
    // reporting a landed commit as unpublished is the one wrong answer.
    if let Some(job_id) = job_id {
        orch.invalidate_node_check_status(job_id, "logical-head-tree-or-contract-change");
    }
    Ok(SlotPublicationOutcome::Published {
        landed,
        export,
        patch: String::new(),
        patch_unavailable: None,
        integration: integrated.then_some(IntegrationNote {
            head: head.clone(),
            amend_converted,
        }),
        published_onto: head,
    })
}

/// Create an exact coordinate's branch at `head` when it does not exist yet.
/// `Ok(true)` when this call created it. A prepared coordinate's branch always
/// exists, and is never created here. The caller holds the store lock.
fn create_exact_branch(
    coordinate: &PreparedBranch,
    store_dir: &Path,
    branch: &str,
    head: &str,
) -> Result<bool, PublishFailure> {
    use crate::orchestrator::base_advance::preparation::Provenance;
    if !matches!(coordinate.provenance, Provenance::Exact { .. }) {
        return Ok(false);
    }
    let state = crate::jj::read_local_branch_state(store_dir, branch)?;
    if state.bookmark.is_some() {
        return Ok(false);
    }
    crate::jj::create_bookmark_expecting_absent(store_dir, branch, head)?;
    Ok(true)
}

/// Undo [`create_exact_branch`] after the publication onto it failed, so a
/// failed seal keeps nothing. Only the bookmark exactly as created is removed.
fn remove_created_exact_branch(store_dir: &Path, branch: &str, head: &str) {
    let removed = crate::jj::read_local_branch_state(store_dir, branch).and_then(|state| {
        if state.bookmark.as_deref() != Some(head) {
            return Ok(crate::jj::Retirement::Refused(format!(
                "`{branch}` is no longer at {head}"
            )));
        }
        crate::jj::retire_bookmark_expecting(store_dir, branch, &state)
    });
    match removed {
        Ok(crate::jj::Retirement::Retired) => {}
        Ok(other) => log::warn!("the unsealed `{branch}` was not removed: {other:?}"),
        Err(error) => log::warn!("the unsealed `{branch}` was not removed: {error}"),
    }
}

impl SlotPublicationOutcome {
    /// Read the landed patch. Against the head actually published onto, never
    /// the routed base: after an integration those differ, and diffing from the
    /// routed base would attribute every line the advance carried to this
    /// batch. Needs no lock: both commits are immutable.
    fn capture_patch(&mut self, repository: &Path) {
        let Self::Published {
            landed,
            patch,
            patch_unavailable,
            published_onto,
            ..
        } = self
        else {
            return;
        };
        match git_output(
            repository,
            &[
                "diff",
                "--no-ext-diff",
                "--binary",
                published_onto,
                &landed.head,
            ],
            "capture logical-head delta patch",
        ) {
            Ok(captured) => *patch = captured,
            Err(error) => *patch_unavailable = Some(error),
        }
    }
}

/// Finalize the local acceptance projection while the caller still holds the
/// store lock. The store and LocalDb cannot share a transaction: a database
/// failure must retain the accepted commit and report pending bookkeeping, not
/// pretend that the bookmark did not move.
pub(crate) async fn record_accepted_branch_head(
    db: &crate::storage::LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
    export: Result<(), String>,
) -> Result<(), String> {
    match crate::merge_requests::queries::synchronize_accepted_branch_head(
        db, project_id, branch, head,
    )
    .await
    {
        Ok(()) => export,
        Err(error) => {
            let pending = format!(
                "local bookmark accepted at {head}, but pull-request head bookkeeping failed: {error}"
            );
            log::warn!("{pending}");
            Err(match export {
                Ok(()) => pending,
                Err(export) => format!("{export}; {pending}"),
            })
        }
    }
}

/// Where a landed commit's remaining publication rungs reach.
pub(crate) struct LandingRungs<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) store_dir: &'a Path,
    pub(crate) branch: &'a str,
    /// The job the commit is attributed to. `None` when it cannot be: the
    /// origin push then happens unconditionally, because nothing can prove no
    /// open PR depends on the branch.
    pub(crate) routed: Option<RoutedLanding<'a>>,
    /// The admission the commit landed under, passed to the origin push. A run
    /// batch's own row holds its branch until its call answers, after these
    /// rungs, so its sealed result must be named here as at the landing.
    pub(crate) admission: crate::orchestrator::BatchAdmission<'a>,
}

pub(crate) struct RoutedLanding<'a> {
    pub(crate) job_id: &'a str,
    pub(crate) project_id: &'a str,
    /// The database holding the job's pull-request state.
    pub(crate) db: &'a crate::storage::LocalDb,
}

/// What the rungs after the logical-head transaction did.
pub(crate) struct LandingReport {
    /// `Err` when the commit is in the store but did not reach the branch ref,
    /// or origin when an open PR requires it.
    pub(crate) published: Result<(), String>,
    /// Rungs that never fail publication (live dev instance sync, the cloud
    /// pack), each rendered as a ` — ⚠️ ...` suffix.
    pub(crate) warnings: String,
}

/// Climb the publication ladder past the logical-head transaction: the export
/// always, the origin push when an open PR is on the branch, then the live dev
/// instances and the cloud pack.
///
/// One function for a batch's own commit and a republished held one, so the two
/// cannot drift. The push requirement is the question the write verb asks,
/// asked the same way. Must run without the store lock held: the push is
/// network I/O.
pub(crate) async fn climb_landing_rungs(
    orch: &Orchestrator,
    rungs: &LandingRungs<'_>,
    head: &str,
    export: Result<(), String>,
) -> LandingReport {
    use crate::merge_requests::queries::PublicationRequirement;

    let published = match export {
        Err(error) => Err(error),
        Ok(()) => {
            let requirement = match rungs.routed.as_ref() {
                Some(routed) => {
                    crate::merge_requests::queries::publication_requirement_for_managed_branch(
                        routed.db,
                        routed.job_id,
                        routed.project_id,
                        rungs.branch,
                    )
                    .await
                }
                None => PublicationRequirement::RequiredForOpenPr,
            };
            match requirement {
                PublicationRequirement::RequiredForOpenPr => {
                    crate::orchestrator::base_advance::publish_managed_branch(
                        orch,
                        rungs.store_dir,
                        rungs.branch,
                        rungs.admission,
                    )
                    .await
                }
                PublicationRequirement::DeferredUntilPublication => Ok(()),
            }
        }
    };
    let mut warnings = String::new();
    let sync_failures = crate::dev_instances::sync_live_branch_instances(
        orch,
        rungs.project_id,
        rungs.branch,
        head,
    )
    .await;
    if !sync_failures.is_empty() {
        warnings.push_str(&format!(
            " — ⚠️ live dev instance sync blocked ({} instance(s)); the owner received a blocking notice",
            sync_failures.len()
        ));
    }
    LandingReport {
        published,
        warnings,
    }
}

/// The publication mode a batch's `commit_msg` selects.
///
/// `^` means amend, which rewrites the commit the bookmark holds. That commit is
/// the batch's own only while the bookmark has not moved. `head_description` is
/// supplied exactly when the batch's changes had to be merged onto a head it
/// never built on — which may be a sibling's landed commit, and rewriting that
/// is strictly worse than the refusal the merge exists to fix. The amend becomes
/// a child of the moved head instead, keeping its description: the same fallback
/// the publication transaction already takes when the head carries a foreign
/// bookmark. Refusing the amend is not an option, because it would leave the
/// amend case with exactly the stranded work this integration removes.
///
/// Returns the mode and whether an amend was converted.
fn publication_mode(
    message: &str,
    head_description: Option<&str>,
) -> (cairn_vcs::PublicationMode, bool) {
    if message != "^" {
        return (
            cairn_vcs::PublicationMode::Child {
                description: message.to_string(),
            },
            false,
        );
    }
    match head_description {
        None => (cairn_vcs::PublicationMode::Amend, false),
        Some(description) => (
            cairn_vcs::PublicationMode::Child {
                description: match description.trim() {
                    "" => "amend".to_string(),
                    description => description.to_string(),
                },
            },
            true,
        ),
    }
}

/// Give a straddled delta that could not be merged a durable name, and say how
/// to get it into the branch by hand.
///
/// The delta commit exists in the working directory's object database — the
/// batch's own seal created it — so a ref is all that stands between it and the
/// next prune.
fn strand_conflicted_delta(
    repository: &std::path::Path,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    head: &str,
    paths: &[String],
) -> String {
    let reference = stranded_ref_name(
        request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref()),
        &request.attempt_id,
    );
    keep_stranded_delta(repository, &reference, &delta.delta_commit);
    straddled_conflict_message(head, &delta.delta_commit, paths)
}

/// Record `delta_commit` under `reference` so a delta that will not land is not
/// pruned, and say where it was kept.
///
/// This ref is the only thing standing between the agent's sealed work and the
/// next prune, and it contends for the repository's one `packed-refs.lock` like
/// every other ref transaction. Patience is what keeps a lost race from turning
/// recoverable work into lost work.
fn keep_stranded_delta(
    repository: &std::path::Path,
    reference: &str,
    delta_commit: &str,
) -> String {
    match crate::jj::with_packed_refs_patience(
        crate::jj::PackedRefs::Checkout(repository),
        "record the stranded delta",
        || {
            git_output(
                repository,
                &["update-ref", reference, delta_commit],
                "record the stranded delta",
            )
        },
    ) {
        Ok(_) => format!(
            "The batch's sealed changes are kept as commit {delta_commit} under {reference}."
        ),
        Err(error) => {
            log::warn!("stranded delta {delta_commit} was not recorded under {reference}: {error}");
            format!("The batch's sealed changes are commit {delta_commit}; it could not be kept under a ref ({error}).")
        }
    }
}

/// Where a stranded delta is kept: `refs/cairn/stranded/<job>/<attempt>` when the
/// batch names its job, so the ref-store sweep can retire it once that job's
/// issue has been resolved for the retention window, and the bare
/// `refs/cairn/stranded/<attempt>` otherwise, which the sweep never retires.
///
/// A held delta is kept under the same name: it needs the same lifecycle.
fn stranded_ref_name(job_id: Option<&str>, attempt_id: &str) -> String {
    match job_id.filter(|job| !job.is_empty() && !job.contains('/')) {
        Some(job) => format!("refs/cairn/stranded/{job}/{attempt_id}"),
        None => format!("refs/cairn/stranded/{attempt_id}"),
    }
}

/// How an agent sees what its straddled batch changed, so it can put that work
/// back on the branch by hand.
///
/// Deliberately inspection rather than replay. `git cherry-pick` is the obvious
/// suggestion and it does not survive contact with a batch: this message only
/// appears when there IS a conflict, so a cherry-pick inside a `commit_msg`
/// batch would commit conflict markers, and inside a batch without one the
/// batch undoes exactly the paths it changed. There is no batch shape in which
/// the replay both applies and gets resolved before the commit. Ordinary
/// editing, on the other hand, always lands. So the saved commit's job is to
/// say what was lost, not to be replayed mechanically.
fn straddle_inspection_commands(head: &str, delta_commit: &str) -> [String; 2] {
    [
        format!("git show {delta_commit}"),
        format!("git diff {head} {delta_commit}"),
    ]
}

/// What an agent is told when its batch straddled a branch move it cannot be
/// merged past.
///
/// Unlike a held delta, which republishes itself, this one needs the agent:
/// real work was sealed and nothing has been lost, but it cannot land as it is.
/// This names where the branch went, what collided,
/// where the work is, and — the part that is easy to get wrong — that simply
/// running again will not pick it up, because a batch commits only what it
/// changes while it runs and those edits are already present when it starts.
fn straddled_conflict_message(head: &str, delta_commit: &str, paths: &[String]) -> String {
    let [show, diff] = straddle_inspection_commands(head, delta_commit);
    format!(
        "The branch moved to {head} while this batch ran, and this batch's changes conflict with \
         what moved onto it in {}. Nothing was committed. Your changes are saved as commit \
         {delta_commit}: `{show}` shows them, and `{diff}` compares them with what the branch \
         holds now. Re-apply them on top of the branch's version, editing as you normally would, \
         and commit as usual. Running again without re-applying them will not pick them up.",
        paths.join(", "),
    )
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod slot_publication_testing {
    use super::*;
    use crate::db::DbState;
    use crate::jj::tests::{git, git_stdout, jj_bin};
    use crate::jj::JjEnv;
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::SearchIndex;
    use std::path::PathBuf;
    use std::sync::Arc;

    /// A project Git repository with its Cairn-managed jj store (the store
    /// `project_store_dir` derives under `_home`, backed by the repository as
    /// external Git) holding a `feature` bookmark, plus everything the runner
    /// has in hand at publication time: the routed request, the sealed delta,
    /// and the publication target. Git object reads go to `repository`; jj
    /// bookmark and view operations go to `target.store_dir`.
    pub struct Straddle {
        pub _home: tempfile::TempDir,
        pub _repo: tempfile::TempDir,
        pub jj_bin: String,
        pub jj: JjEnv,
        pub repository: PathBuf,
        pub target: RunnerPublicationTarget,
        pub request: CellRequest,
        pub delta: crate::fleet::MutationDelta,
        /// The commit the batch was routed at.
        pub base: String,
        /// Where the bookmark stands when the batch tries to publish.
        pub head: String,
    }

    impl Straddle {
        pub fn store(&self) -> &std::path::Path {
            &self.target.store_dir
        }

        /// The orchestrator config directory the store lives under.
        pub fn home(&self) -> &std::path::Path {
            self._home.path()
        }

        pub fn jj_bin(&self) -> &str {
            &self.jj_bin
        }

        pub fn bookmark(&self) -> String {
            self.jj
                .run(
                    self.store(),
                    &[
                        "log",
                        "-r",
                        "feature",
                        "--no-graph",
                        "-T",
                        "commit_id",
                        "--ignore-working-copy",
                    ],
                    "read the bookmark",
                )
                .unwrap()
        }

        pub fn blob(&self, commit: &str, path: &str) -> String {
            git_stdout(&self.repository, &["show", &format!("{commit}:{path}")])
        }

        pub fn description(&self, commit: &str) -> String {
            git_stdout(&self.repository, &["log", "-1", "--format=%B", commit])
        }
    }

    /// Build the straddle. `advance` is what a sibling lands on the bookmark
    /// while the batch runs, or `None` for the ordinary unmoved case; `batch` is
    /// what the agent's batch wrote. Both are sealed off to the side, parented
    /// at the routed commit and referenced by nothing, which is the shape a
    /// delta actually arrives in. `None` when jj is not resolvable here.
    pub async fn straddle(
        advance: Option<&[(&str, &str)]>,
        batch: &[(&str, &str)],
    ) -> Option<Straddle> {
        let bin = jj_bin()?;
        let home = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        let jj = crate::jj::environment(&bin, home.path());
        let repository = std::fs::canonicalize(repo.path()).unwrap();
        let path = repository.as_path();

        git(path, &["init", "-q", "-b", "main"]);
        git(path, &["config", "user.email", "p@e.com"]);
        git(path, &["config", "user.name", "p"]);
        std::fs::write(path.join("advanced.rs"), "before\n").unwrap();
        std::fs::write(path.join("mine.rs"), "base\n").unwrap();
        git(path, &["add", "-A"]);
        git(path, &["commit", "-q", "-m", "base"]);
        let base = git_stdout(path, &["rev-parse", "HEAD"]);

        let side = |files: &[(&str, &str)], message: &str| {
            git(path, &["checkout", "-q", "--detach", &base]);
            for (name, content) in files {
                std::fs::write(path.join(name), content).unwrap();
            }
            git(path, &["add", "-A"]);
            git(path, &["commit", "-q", "-m", message]);
            git_stdout(path, &["rev-parse", "HEAD"])
        };
        let sibling = advance.map(|files| side(files, "a sibling lands"));
        let delta_commit = side(batch, "the batch");
        git(path, &["checkout", "-q", "main"]);

        // The store production resolves for this project: keyed by the same
        // repository path the project row carries, under the orchestrator's
        // config directory.
        let store = crate::jj::project_store_dir(home.path(), &repository);
        crate::jj::ensure_project_store(&jj, &store, &repository).unwrap();
        jj.run(
            &store,
            &[
                "bookmark",
                "create",
                "feature",
                "-r",
                &base,
                "--ignore-working-copy",
            ],
            "create the job bookmark",
        )
        .unwrap();
        jj.run(
            &store,
            &["git", "export", "--ignore-working-copy"],
            "export the job bookmark",
        )
        .unwrap();
        let head = match sibling {
            None => base.clone(),
            Some(sibling) => {
                // Through the same sanctioned barrier the runner uses, so the
                // sibling's advance reaches the branch ref exactly as a real
                // landing would.
                crate::jj::publish_logical_head_exported(
                    &jj,
                    &store,
                    "feature",
                    &base,
                    crate::jj::ProposedPublication::DeltaCommit(sibling.into()),
                    None,
                    cairn_vcs::PublicationMode::Child {
                        description: "a sibling lands".into(),
                    },
                )
                .await
                .unwrap()
                .landed
                .head
            }
        };

        let request = CellRequest {
            request_id: "request".into(),
            attempt_id: "attempt-3231".into(),
            project_id: "project".into(),
            repository: cairn_common::executor_protocol::RepositoryLocator::ColocatedPath {
                project_id: "project".into(),
                repository_id: "repository".into(),
                absolute_path: repository.to_string_lossy().into_owned(),
            },
            base_commit: base.clone(),
            command: "true".into(),
            command_class: cairn_common::executor_protocol::CellCommandClass::Other,
            placement_work_class:
                cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
            owner: None,
            cwd: String::new(),
            env: Vec::new(),
            priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
            wait_horizon_unix_ms: u64::MAX,
            waiting_since_unix_ms: 0,
            timeout_ms: 1_000,
            mutation_policy: cairn_common::executor_protocol::MutationPolicy::AllowDelta,
            // The job that routed (and so parked) the batch, which its sealed
            // result names.
            requesting_job_id: Some(FEATURE_JOB.into()),
            affinity_key: None,
            executor: None,
            pinned_executor_id: None,
            placement_mobility: Default::default(),
            verdict_platforms: Vec::new(),
            avoided_executor_ids: Vec::new(),
            project_requirements: Default::default(),
            sealed_workspace_check: None,
            command_resource_identity: None,
            resource_reservation: Default::default(),
            learned_estimate: None,
            scratch_sync: None,
            home_affinity: None,
            publication: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        };
        let target = RunnerPublicationTarget {
            project_id: "project".into(),
            repository_identity: request.repository.identity(),
            repository: repository.clone(),
            store_dir: store,
            git_common_dir: repository.join(".git"),
            branch: "feature".into(),
        };
        let delta = crate::fleet::MutationDelta {
            base_commit: base.clone(),
            delta_commit,
            upload_receipt: None,
        };
        Some(Straddle {
            _home: home,
            _repo: repo,
            jj_bin: bin,
            jj,
            repository,
            target,
            request,
            delta,
            base,
            head,
        })
    }

    /// The live owner of the `feature` branch.
    pub const FEATURE_JOB: &str = "job-feature";

    /// The live owner of the `later` branch the hold tests publish to.
    pub const LATER_JOB: &str = "job-later";

    /// An orchestrator over `fx`'s managed store: its config directory is the
    /// one the store was derived under, the project row carries the real
    /// repository path (so `project_store_dir` resolves to `fx.target.store_dir`),
    /// and each branch the tests publish to has a live managed owner job, as
    /// branch preparation requires.
    pub async fn orchestrator(fx: &Straddle) -> Orchestrator {
        let db = crate::storage::migrated_test_db("run-slot-publication-test.db").await;
        let repo_sql = fx.repository.to_string_lossy().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'proj', '{repo_sql}', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'project', 1, 'Issue', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-1', 'recipe-default', 'issue-1', 'project', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('{FEATURE_JOB}', 'exec-1', 'node', 'issue-1', 'project', 'running', 'feature', NULL, 'feature-node', 1, 1),
                      ('{LATER_JOB}', 'exec-1', 'node', 'issue-1', 'project', 'running', 'later', NULL, 'later-node', 1, 1);
             INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-feature', 'issue-1', 'project', '{FEATURE_JOB}', 'live', 1, 1),
                      ('run-later', 'issue-1', 'project', '{LATER_JOB}', 'live', 1, 1);"
        ))
        .await
        .unwrap();
        let config_dir = fx._home.path().to_path_buf();
        let db_state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(config_dir.join("search-index.db")).unwrap()),
        ));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = Orchestrator::builder(
            db_state,
            services,
            config_dir,
            crate::resource_support::testing::port(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(&fx.jj_bin)
        .build();
        crate::fleet::initialization::load_authoritative(&orch)
            .expect("resource-backed runner loads fleet admission settings");
        orch
    }

    pub fn own_delta<'a>(
        fx: &'a Straddle,
        request: &'a CellRequest,
        delta: &'a crate::fleet::MutationDelta,
        message: &'a str,
        slot: PreparedSlot,
    ) -> OwnDelta<'a> {
        OwnDelta {
            target: &fx.target,
            request,
            delta,
            message,
            author: None,
            slot,
            fold: DeltaFold::Integrate,
        }
    }

    /// Hold `fx`'s delta the way a failed publication does: the store takes
    /// its objects, then the branch cannot take them. A branch that does not
    /// exist yet cannot be prepared, the deterministic stand-in for anything
    /// that stops an installed delta from landing.
    pub async fn hold(orch: &Orchestrator, fx: &mut Straddle, branch: &str) -> held::HeldDelta {
        fx.target.branch = branch.into();
        match publish_visible_slot_delta(
            orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await
        {
            Err(SlotPublicationError::Held { held, .. }) => *held,
            other => panic!("expected the delta to be held, got {other:?}"),
        }
    }

    /// Give `FEATURE_JOB` an agent whose run may capture a committing batch.
    pub async fn seed_publisher_agent(orch: &Orchestrator) {
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "recipe-default", "name": "Publication", "description": null,
                "trigger": "manual", "nodes": [], "edges": []
            },
            "agents": {
                "publisher": {
                    "id": "publisher", "name": "Publisher", "description": "Publication",
                    "prompt": "Publish", "tools": ["read", "write", "run"],
                    "disallowedTools": null, "skills": null, "fence": "deny"
                }
            },
            "skills": {},
            "triggerContext": {
                "issueId": "issue-1", "projectId": "project", "triggerType": "manual"
            },
            "delegatedPackets": [],
            "createdAt": 1
        });
        orch.db
            .local
            .execute(
                "UPDATE executions SET snapshot=?1 WHERE id='exec-1'",
                (snapshot.to_string(),),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE jobs SET agent_config_id='publisher' WHERE id=?1",
                (FEATURE_JOB.to_string(),),
            )
            .await
            .unwrap();
    }

    /// Grant `control`, a committing batch whose provisional row is recorded,
    /// the way the fleet does once a machine takes it: the durable bind to the
    /// branch's current head on `fx`'s `feature` bookmark, then acceptance. It
    /// is `running` and holds its branch afterwards.
    pub async fn bind_publication_batch(
        orch: &Orchestrator,
        fx: &Straddle,
        callback: &McpCallbackRequest,
        control: &BatchControl,
        request: &mut CellRequest,
    ) {
        let mut persisted =
            PersistedSettlement::for_test(Some("the batch"), Some(request.clone()), None)
                .publishing_to_for_test("project", &fx.repository, fx.store(), "feature", &fx.base);
        persisted.request = callback.clone();
        persisted.cwd = callback.cwd.clone();
        control.set_persisted(persisted);
        control
            .bind_at_grant(orch, request)
            .await
            .expect("grant binds");
        control.accept_grant();
        assert!(control.holds_branch());
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(row.holds_branch);
        assert_eq!(row.state, detached::DetachedState::Running);
    }

    /// A committing batch granted and running on `feature`, whose runner is
    /// gone: its result is settled from its durable row, as a restarted runner
    /// adopts it, through the same `settle_run_batch` a live result reaches.
    pub struct AdoptableBatch {
        pub id: String,
        pub attempt: String,
        /// The head it was bound to at grant.
        pub base: String,
        pub(super) persisted: PersistedSettlement,
    }

    /// Record and grant a committing batch of `run`'s `job` at the branch's
    /// current head.
    pub async fn bind_adoptable_batch(
        orch: &Orchestrator,
        fx: &Straddle,
        run: &str,
        job: &str,
        id: &str,
    ) -> AdoptableBatch {
        let callback = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some(run.into()),
            tool: "run".into(),
            tool_use_id: Some(format!("call-{id}")),
            payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
            origin: None,
            callback_id: None,
        };
        let mut request = fx.request.clone();
        request.request_id = id.into();
        request.attempt_id = format!("attempt-{id}");
        request.requesting_job_id = Some(job.into());
        let control = BatchControl::with_request_id(id, true);
        control
            .ledger
            .open(
                orch,
                &callback,
                id,
                true,
                chrono::Utc::now().timestamp_millis(),
            )
            .await;
        resolve_provisional_for_batch(
            orch,
            &callback,
            &control,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &callback),
        )
        .await
        .expect("the batch is recorded");
        bind_publication_batch(orch, fx, &callback, &control, &mut request).await;
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
                (id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        drop(control);
        AdoptableBatch {
            id: id.into(),
            attempt: request.attempt_id,
            base: request.base_commit,
            persisted: serde_json::from_str(&stored).unwrap(),
        }
    }

    /// Settle `batch`'s successful result carrying sealed `delta` (parented at
    /// its bound base) from its durable row. Returns its text and verdict.
    pub async fn finish_adopted_batch(
        orch: &Orchestrator,
        batch: &AdoptableBatch,
        delta: &str,
    ) -> (String, String) {
        let output = serde_json::to_string(&serde_json::json!([{
            "header": "true", "body": "", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        }]))
        .unwrap();
        let (text, verdict) = settle_adopted_result(
            orch,
            &batch.id,
            &batch.persisted,
            0,
            CellOutcome::Completed {
                request_id: batch.id.clone(),
                attempt_id: batch.attempt.clone(),
                exit_code: Some(0),
                output,
                timed_out: false,
                metadata: serde_json::from_value(serde_json::json!({
                    "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                }))
                .unwrap(),
                mutation_delta: Some(Box::new(crate::fleet::MutationDelta {
                    base_commit: batch.base.clone(),
                    delta_commit: delta.into(),
                    upload_receipt: None,
                })),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
            "fake executor",
        )
        .await;
        detached::settle_answered_inline(orch, &orch.db.local, &batch.id, &verdict, &text).await;
        ledger::testing::seed_end(
            &orch.db.local,
            &batch.id,
            ledger::End::Answered,
            None,
            chrono::Utc::now().timestamp_millis(),
        )
        .await;
        (text, verdict)
    }

    /// How many `held_publications` rows are in `status`.
    pub async fn held_publication_count(orch: &Orchestrator, status: &str) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM held_publications WHERE status = ?1",
                (status.to_string(),),
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }

    /// A second batch routed at the same base but opened on the first batch's
    /// unpublished commit, as an execution home that carried that commit
    /// forward seals it: its parent is the first delta, and its own diff is
    /// `files`.
    pub fn absorbing_delta(
        fx: &Straddle,
        files: &[(&str, &str)],
    ) -> (CellRequest, crate::fleet::MutationDelta) {
        // Through a side index, never the working tree: jj owns the colocated
        // checkout's HEAD here, and a checkout would fight it.
        let path = fx.repository.as_path();
        let index = tempfile::tempdir().unwrap();
        let index = index.path().join("index");
        let plumb = |args: &[&str], input: Option<&str>| -> String {
            use std::io::Write as _;
            let mut child = std::process::Command::new("git")
                .args(args)
                .env("GIT_INDEX_FILE", &index)
                .current_dir(path)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(input.unwrap_or_default().as_bytes())
                .unwrap();
            let output = child.wait_with_output().unwrap();
            assert!(output.status.success(), "git {args:?} failed");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        plumb(&["read-tree", &fx.delta.delta_commit], None);
        for (name, content) in files {
            let blob = plumb(&["hash-object", "-w", "--stdin"], Some(content));
            plumb(
                &[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    &format!("100644,{blob},{name}"),
                ],
                None,
            );
        }
        let tree = plumb(&["write-tree"], None);
        let commit = git_stdout(
            path,
            &[
                "commit-tree",
                &tree,
                "-p",
                &fx.delta.delta_commit,
                "-m",
                "the next batch",
            ],
        );
        let request = CellRequest {
            attempt_id: "attempt-next".into(),
            request_id: "request-next".into(),
            ..fx.request.clone()
        };
        let delta = crate::fleet::MutationDelta {
            base_commit: fx.base.clone(),
            delta_commit: commit,
            upload_receipt: None,
        };
        (request, delta)
    }

    /// A queued committing batch permits sibling writes, then binds its base
    /// and unchanged home fence at grant. Its durable record survives restart.
    /// Once granted, its row holds its branch until its
    /// commit lands and the origin push an open pull request requires is done.
    /// The landing and that push both name the batch's sealed result, so a
    /// batch never reports itself as what blocks its own publication, while an
    /// ordinary writer is refused by it until then. Once published it holds
    /// nothing, though its call still waits inline for its write checks.
    pub async fn verify_queued_grant_binding() {
        let completed_items: Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome> =
            serde_json::from_value(serde_json::json!([{
                "header": "true", "body": "", "succeeded": true, "suspended": false,
                "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            }]))
            .unwrap();
        let completed_output = serde_json::to_string(&completed_items).unwrap();
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_queued_committing_batch_binds_after_sibling_write_and_recovers_its_grant_base: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        seed_publisher_agent(&orch).await;
        let origin = tempfile::tempdir().unwrap();
        git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        git(
            &fx.repository,
            &["remote", "add", "origin", &origin.path().to_string_lossy()],
        );
        git(&fx.repository, &["push", "-q", "origin", "main"]);
        orch.db
            .local
            .execute(
                "INSERT INTO merge_requests
                   (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                    status, github_state, opened_at, updated_at)
                 VALUES ('mr-feature', ?1, 'project', 'issue-1', 'PR', 'feature', 'main',
                    'open', 'OPEN', 1, 1)",
                (FEATURE_JOB.to_string(),),
            )
            .await
            .unwrap();
        let origin_tip = || {
            git_stdout(
                origin.path(),
                &[
                    "for-each-ref",
                    "--format=%(objectname)",
                    "refs/heads/feature",
                ],
            )
        };

        // The batch captures its base inline, under the request its routed
        // delta is later sealed for: the durable row the specimens named.
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some("run-feature".into()),
            tool: "run".into(),
            tool_use_id: Some("own-call".into()),
            payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
            origin: None,
            callback_id: None,
        };
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            std::time::Duration::from_secs(120),
            std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(180),
            None,
        );
        let control = BatchControl::with_request_id(&fx.request.request_id, true);
        let _live = detached::LiveBatch::claim(&control);
        let captured = resolve_provisional_for_batch(&orch, &request, &control, true, deadlines)
            .await
            .expect("capture and durable admission");
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .expect("its authority is durable");
        assert_eq!(row.reason, detached::INLINE_CAPTURE);
        assert!(!row.holds_branch);
        assert_eq!(row.state, detached::DetachedState::Parked);
        let mut bound_request = fx.request.clone();
        let repository_before = serde_json::to_value(&bound_request.repository).unwrap();
        use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatch, ProcessSandboxMode};
        let mut persisted =
            PersistedSettlement::for_test(Some("the batch"), Some(bound_request.clone()), None)
                .publishing_to_for_test("project", &fx.repository, fx.store(), "feature", &fx.base);
        persisted.request = request.clone();
        persisted.cwd = request.cwd.clone();
        control.set_persisted(persisted);
        let fence = cairn_common::executor_protocol::ResidencyFence {
            holder: cairn_common::executor_protocol::ResidencyHolder::Job {
                job_id: FEATURE_JOB.into(),
            },
            incarnation_id: "home-incarnation".into(),
            cell_epoch: 7,
        };
        let cell: cairn_common::executor_protocol::PersistentCellState =
            serde_json::from_value(serde_json::json!({
                "sizeBytes": 0, "classCompletions": [], "executorId": crate::fleet::COLOCATED_EXECUTOR_ID,
                "projectId": "project", "slotId": "home", "path": "/cells/home",
                "workspaceName": "home", "repository": "repository", "authorityPath": "/authority/home",
                "lifecycle": "active", "cellEpoch": 7, "lastSealedCommit": fx.base,
                "lastUsedUnixMs": 1, "occupancy": {},
                "residency": {
                    "holder": fence.holder, "repository": bound_request.repository,
                    "incarnationId": fence.incarnation_id, "currentBaseCommit": fx.base,
                    "phase": "active", "lastHeartbeatUnixMs": 1, "reclaimDeadlineUnixMs": 0,
                    "deathPolicy": {"heartbeatTimeoutMs": 30000, "reclaimGraceMs": 10000},
                    "footprint": {"memoryBytes": 0, "diskGrowthBytes": 0}, "stateRevision": 1, "events": []
                }
            })).unwrap();
        assert!(fence.is_active_among("project", [&cell]));
        let batch = ProcessBatch {
            grant_widening: None,
            preview: None,
            files: Vec::new(),
            runtime_packages: Vec::new(),
            sequential: true,
            stop_on_error: true,
            sandbox_mode: ProcessSandboxMode::Unconfined,
            timeout_bases: Vec::new(),
            items: vec![serde_json::from_value(serde_json::json!({
                "header": "true", "streamId": "stream:0", "program": "",
                "args": ["true"], "timeoutMs": 30000
            }))
            .unwrap()],
            runner_context_id: None,
            execution_residency: Some(fence.clone()),
            containment: None,
            node_scratch: None,
        };
        bound_request.pinned_executor_id = Some(crate::fleet::COLOCATED_EXECUTOR_ID.into());
        bound_request.timeout_ms = 30_000;
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        assert!(orch.fleet.set_executor_snapshot(
            crate::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            cairn_common::executor_protocol::FleetSnapshot {
                cells: vec![cell.clone()],
                ..Default::default()
            },
            Default::default(),
        ));
        let submitting = cairn_common::task::spawn({
            let (orch, routed, control) = (orch.clone(), bound_request.clone(), control.clone());
            async move {
                orch.fleet
                    .submit_bound_for_test(&orch, routed, batch, control)
                    .await
            }
        });
        let entry_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match machine
                    .recv()
                    .await
                    .expect("fake executor remains attached")
                {
                    ExecutorMessage::Offer { entry_id, summary } => {
                        break (entry_id, summary.reservation)
                    }
                    ExecutorMessage::Granted { .. } => panic!("cannot grant before claim"),
                    _ => {}
                }
            }
        })
        .await;
        let (entry_id, claimed_reservation) = match entry_id {
            Ok(offered) => offered,
            Err(error) => {
                if submitting.is_finished() {
                    let executed = submitting.await.unwrap();
                    panic!("batch ended before offer: {:?}", executed.outcome);
                }
                panic!(
                    "batch is not offered ({error}); queue: {:?}",
                    orch.fleet.snapshot().queued_requests
                );
            }
        };
        assert!(
            !control.holds_branch(),
            "an offered but unclaimed batch holds nothing"
        );
        let sibling_write = super::super::write::handle_write(&orch, &McpCallbackRequest {
            tool: "write".into(),
            payload: serde_json::json!({
                "commit_msg": "sibling while queued",
                "changes": [{"target": "file:sibling.rs", "mode": "create", "payload": {"content": "sibling\n"}}]
            }),
            ..request.clone()
        }).await;
        let sibling_report: serde_json::Value = serde_json::from_str(&sibling_write).unwrap();
        assert!(
            sibling_report
                .get("failures")
                .is_none_or(|failures| failures.as_array().is_some_and(Vec::is_empty)),
            "{sibling_write}"
        );
        let sibling_head = fx.bookmark();
        assert_ne!(sibling_head, captured.commit_id, "{sibling_write}");
        assert_eq!(fx.blob(&sibling_head, "sibling.rs"), "sibling");
        fx.delta.delta_commit = sibling_head.clone();
        assert_eq!(
            orch.db
                .local
                .query_one("SELECT COUNT(*) FROM held_publications", (), |row| row
                    .i64(0),)
                .await
                .unwrap(),
            0
        );

        // The eventual executor result is a delta parented at the newer tip.
        let (_, delta) = absorbing_delta(&fx, &[("after-grant.rs", "new work\n")]);
        let tree = git_stdout(
            &fx.repository,
            &["rev-parse", &format!("{}^{{tree}}", delta.delta_commit)],
        );
        let child = git_stdout(
            &fx.repository,
            &[
                "commit-tree",
                &tree,
                "-p",
                &sibling_head,
                "-m",
                "bound batch",
            ],
        );
        fx.delta = crate::fleet::MutationDelta {
            base_commit: sibling_head.clone(),
            delta_commit: child,
            upload_receipt: None,
        };
        let holder = orch
            .acquire_jj_store_lock_with_timeout(
                fx.store(),
                crate::orchestrator::StoreLockClass::Foreground,
                "acceptance holder",
                Some(std::time::Duration::from_secs(2)),
            )
            .await
            .unwrap();
        let waiter = cairn_common::task::spawn({
            let orch = orch.clone();
            let store = fx.store().to_path_buf();
            async move {
                orch.acquire_jj_store_lock_with_timeout(
                    &store,
                    crate::orchestrator::StoreLockClass::Foreground,
                    "acceptance waiter",
                    Some(std::time::Duration::from_secs(3)),
                )
                .await
                .unwrap()
            }
        });
        assert!(
            orch.wait_for_store_lock_waiter(
                fx.store(),
                "acceptance waiter",
                std::time::Duration::from_secs(2)
            )
            .await
        );
        orch.fleet.handle_executor_message(
            crate::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        assert!(
            orch.wait_for_store_lock_waiter(
                fx.store(),
                "run batch grant",
                std::time::Duration::from_secs(2)
            )
            .await,
            "the claimed bind participates in the fair queue"
        );
        drop(holder);
        drop(waiter.await.unwrap());
        bound_request = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match machine
                    .recv()
                    .await
                    .expect("fake executor remains attached")
                {
                    ExecutorMessage::Granted { request, batch, .. } => {
                        assert_eq!(batch.unwrap().execution_residency, Some(fence.clone()));
                        assert_eq!(
                            cell.residency.as_ref().unwrap().current_base_commit,
                            captured.commit_id
                        );
                        assert_ne!(
                            request.base_commit,
                            cell.residency.as_ref().unwrap().current_base_commit
                        );
                        break request;
                    }
                    ExecutorMessage::Lost { .. } | ExecutorMessage::Offer { .. } => {
                        panic!("bounded fair handoff must keep the original claim")
                    }
                    ExecutorMessage::ResidencyRequest { .. } => {
                        panic!("head advance must not reacquire the home")
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("the machine receives the bound request");
        let ordinary = climb_landing_rungs(
            &orch,
            &LandingRungs {
                project_id: "project",
                store_dir: fx.store(),
                branch: "feature",
                routed: Some(RoutedLanding {
                    job_id: FEATURE_JOB,
                    project_id: "project",
                    db: &orch.db.local,
                }),
                admission: crate::orchestrator::BatchAdmission::None,
            },
            &sibling_head,
            Ok(()),
        )
        .await;
        let refusal = ordinary
            .published
            .expect_err("a granted batch still holds ordinary publication");
        assert!(refusal.contains("granted"), "{refusal}");
        assert_eq!(origin_tip(), sibling_head);
        orch.fleet.handle_executor_message(
            crate::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: bound_request.request_id.clone(),
                attempt_id: bound_request.attempt_id.clone(),
                outcome: CellOutcome::Completed {
                    request_id: bound_request.request_id.clone(),
                    attempt_id: bound_request.attempt_id.clone(),
                    exit_code: Some(0),
                    output: completed_output.clone(),
                    timed_out: false,
                    metadata: serde_json::from_value(serde_json::json!({
                        "slotId": "home", "cellEpoch": 7,
                        "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                    }))
                    .unwrap(),
                    mutation_delta: Some(Box::new(fx.delta.clone())),
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            },
        );
        let executed = submitting.await.unwrap();
        assert!(
            control.holds_branch(),
            "the branch remains held until publication"
        );
        assert_ne!(captured.commit_id, bound_request.base_commit);
        assert_eq!(bound_request.base_commit, sibling_head);
        assert_eq!(
            serde_json::to_value(&bound_request.repository).unwrap(),
            repository_before
        );
        assert_eq!(bound_request.resource_reservation, claimed_reservation);
        let recorded = orch
            .db
            .local
            .query_text(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        let persisted: PersistedSettlement = serde_json::from_str(&recorded).unwrap();
        assert!(persisted.granted_ms.is_some());
        assert_eq!(
            persisted.resolution.as_ref().unwrap().commit_id,
            sibling_head
        );
        assert_eq!(
            persisted.routed_request.as_ref().unwrap().base_commit,
            sibling_head
        );
        let context =
            crate::mcp::handlers::run_context::lookup_run_by_id(&orch.db.local, "run-feature")
                .await
                .unwrap();
        let mut settlement = RunBatchSettlement {
            cited: None,
            request: request.clone(),
            run_context: Some(context),
            commit_msg: Some("the batch".into()),
            verdict_only: false,
            revision_label: None,
            logical_resolution: Some(captured.clone()),
            snapshot_attribution: Default::default(),
            store_lock: Some(fx.store().to_path_buf()),
            routed_request: Some(fx.request.clone()),
            cwd: request.cwd.clone(),
            tool_use_id: "own-call".into(),
            cd_advisory: String::new(),
            interpreter_tip: None,
            vcs: None,
            status_before: None,
            marker_escape: None,
            node_scratch: None,
            scratch_affinity: None,
            node_default: None,
            default_clear_notice: None,
            machine_notes: Vec::new(),
            prior_publication_since_ms: None,
            item_count: 1,
        };
        let settled_live = settle_bound_joined_batch(
            &orch,
            &mut settlement,
            &control,
            Ok(BatchAttempts {
                placed: PlacedBatch::Cell(
                    Box::new(executed.outcome),
                    BatchResidence::Home,
                    Box::default(),
                ),
                grant_without_result: executed.grant_without_result,
            }),
            None,
        )
        .await;
        assert_eq!(settled_live.verdict, "succeeded", "{}", settled_live.text);
        assert_eq!(
            settlement.logical_resolution.as_ref().unwrap().commit_id,
            sibling_head
        );
        assert_eq!(
            settlement.routed_request.as_ref().unwrap().base_commit,
            sibling_head
        );
        let live_head = fx.bookmark();
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{live_head}^")]),
            sibling_head
        );
        assert_eq!(fx.blob(&live_head, "after-grant.rs"), "new work");
        assert_eq!(fx.blob(&live_head, "sibling.rs"), "sibling");
        assert_eq!(
            origin_tip(),
            live_head,
            "live settlement publishes its own delta"
        );
        let target = &fx.target;
        fx.request = bound_request;

        // Its barrier is done. Settlement releases the branch before the call
        // waits inline for its write checks, which can outlast their start
        // bound by minutes: the call stays open, the branch does not.
        release_branch_after_barrier(&orch, &settlement).await;
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                row.state,
                detached::DetachedState::Parked | detached::DetachedState::Running
            ),
            "its call has not answered: {:?}",
            row.state
        );
        assert!(row.published_ms.is_some());
        assert!(!row.holds_branch, "a published batch holds no branch");
        let live = detached::live_state(&orch, &row);
        assert!(
            matches!(live, detached::LiveState::Published { .. }),
            "{live:?}"
        );
        assert!(
            !live.sentence().contains("publishing"),
            "{}",
            live.sentence()
        );
        assert!(
            crate::orchestrator::base_advance::inflight_run_batch_on_branch(
                &orch.db.local,
                FEATURE_JOB,
                "feature",
            )
            .await
            .unwrap()
            .is_none(),
            "no writer on the branch is held by a published batch"
        );
        let after = climb_landing_rungs(
            &orch,
            &LandingRungs {
                project_id: "project",
                store_dir: &target.store_dir,
                branch: &target.branch,
                routed: Some(RoutedLanding {
                    job_id: FEATURE_JOB,
                    project_id: "project",
                    db: &orch.db.local,
                }),
                admission: crate::orchestrator::BatchAdmission::None,
            },
            &live_head,
            Ok(()),
        )
        .await;
        after
            .published
            .expect("the writer refused while the batch held the branch is now admitted");

        // Its owner's one lever in this window: a cancel ends the call's wait
        // for write checks rather than being refused as still publishing.
        assert_eq!(
            cancel::cancel_batch(
                &orch,
                &orch.db.local,
                &control.request_id,
                "operator",
                std::time::Duration::ZERO,
            )
            .await,
            cancel::CancelReport::CheckWaitEnded
        );
        let ended = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            control.check_wait_ended(),
        )
        .await
        .expect("the call's check wait is told to end");
        assert_eq!(ended, "operator");
        assert_eq!(
            cancel::cancel_batch(
                &orch,
                &orch.db.local,
                &control.request_id,
                "a later caller",
                std::time::Duration::ZERO,
            )
            .await,
            cancel::CancelReport::CheckWaitEnded
        );
        assert_eq!(
            control.check_wait_ended().await,
            "operator",
            "the first principal is kept"
        );
        assert!(check_wait_ended_note(&ended).contains("The commit above stands"));

        // The call answers later with its write-check summary; the row settles
        // once and its already-released hold is not released twice.
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &control.request_id,
            "succeeded",
            "✓ Committed changes\n\nwhen:write checks pending after 120s",
        )
        .await;
        let settled = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, detached::DetachedState::Settled);
        assert!(settled
            .output
            .as_deref()
            .is_some_and(|output| output.contains("when:write checks pending")));

        // A second runner has only the durable settlement, not BatchControl's
        // in-memory binding. Its result must publish against the grant head.
        let mut restarted_request = fx.request.clone();
        restarted_request.request_id = "restart-bound".into();
        restarted_request.attempt_id = "restart-attempt".into();
        restarted_request.base_commit = live_head.clone();
        let restarting = BatchControl::with_request_id(&restarted_request.request_id, true);
        let provisional = resolve_provisional_for_batch(
            &orch,
            &request,
            &restarting,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &request),
        )
        .await
        .unwrap();
        let (mut sibling_request, sibling_delta) =
            absorbing_delta(&fx, &[("restart-sibling.rs", "sibling\n")]);
        sibling_request.request_id = "restart-sibling".into();
        sibling_request.attempt_id = "restart-sibling-attempt".into();
        let sibling_publication = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &sibling_request,
            &sibling_delta,
            "restart sibling",
            None,
            None,
        )
        .await
        .unwrap();
        let SlotPublicationOutcome::Published {
            landed: restart_sibling,
            ..
        } = sibling_publication.outcome
        else {
            panic!("restart sibling must publish while the batch is parked");
        };
        bind_publication_batch(&orch, &fx, &request, &restarting, &mut restarted_request).await;
        assert_ne!(provisional.commit_id, restarted_request.base_commit);
        assert_eq!(restarted_request.base_commit, restart_sibling.head);
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
                (restarting.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        let persisted: PersistedSettlement = serde_json::from_str(&stored).unwrap();
        fx.delta = sibling_delta;
        let (_, result_delta) = absorbing_delta(&fx, &[("restart-result.rs", "adopted\n")]);
        let tree = git_stdout(
            &fx.repository,
            &[
                "rev-parse",
                &format!("{}^{{tree}}", result_delta.delta_commit),
            ],
        );
        let restarted_delta = git_stdout(
            &fx.repository,
            &[
                "commit-tree",
                &tree,
                "-p",
                &restart_sibling.head,
                "-m",
                "restart result",
            ],
        );
        let restarted_id = restarting.request_id.clone();
        drop(restarting);
        let metadata = serde_json::from_value(serde_json::json!({
            "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
        }))
        .unwrap();
        let (text, verdict) = settle_adopted_result(
            &orch,
            &restarted_id,
            &persisted,
            0,
            CellOutcome::Completed {
                request_id: restarted_id.clone(),
                attempt_id: restarted_request.attempt_id.clone(),
                exit_code: Some(0),
                output: completed_output.clone(),
                timed_out: false,
                metadata,
                mutation_delta: Some(Box::new(crate::fleet::MutationDelta {
                    base_commit: restart_sibling.head.clone(),
                    delta_commit: restarted_delta,
                    upload_receipt: None,
                })),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
            "fake executor",
        )
        .await;
        assert_eq!(verdict, "succeeded", "{text}");
        let adopted_head = fx.bookmark();
        assert_ne!(adopted_head, restart_sibling.head, "{text}");
        assert_eq!(fx.blob(&adopted_head, "restart-result.rs"), "adopted");
        assert_eq!(fx.blob(&adopted_head, "restart-sibling.rs"), "sibling");
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{adopted_head}^")]),
            restart_sibling.head
        );

        // The grant-timeout cases reuse this store and runner once every batch
        // here has answered.
        detached::settle_answered_inline(&orch, &orch.db.local, &restarted_id, &verdict, &text)
            .await;
        super::grant_timeout_tests::verify_grant_timeouts(fx, orch).await;
    }
}

#[cfg(test)]
pub(crate) mod slot_publication_tests {
    pub use super::slot_publication_testing::*;
    use super::*;

    use crate::jj::tests::{git, git_stdout};

    use std::sync::Arc;

    /// The store's writer lock, as a commit barrier takes it.
    async fn lock(orch: &Orchestrator, fx: &Straddle) -> JjStoreGuard {
        acquire_store_lock(
            orch,
            Some(fx.store()),
            crate::orchestrator::StoreLockClass::Foreground,
            "slot publication test",
            STORE_LOCK_TIMEOUT,
        )
        .await
        .unwrap()
        .expect("the managed store has a lock")
    }
    /// A publication reservation of `branches` in `fx`'s store, as a commit
    /// barrier takes it: before, and never while holding, the store guard.
    async fn reserve(orch: &Orchestrator, fx: &Straddle, branches: &[&str]) -> BranchReservation {
        orch.reserve_branches(
            fx.store(),
            branches,
            "slot publication test",
            STORE_LOCK_TIMEOUT,
        )
        .await
        .unwrap()
    }
    /// Prepare `branch` for its live owner and drain its held deltas under the
    /// store lock, exactly as a commit barrier does before its own landing.
    async fn drain(orch: &Orchestrator, fx: &Straddle, branch: &str) -> Vec<held::Drained> {
        let coordinate = prepare_publication(orch, "project", branch, None, None)
            .await
            .unwrap_or_else(|refusal| panic!("`{branch}` prepares: {refusal}"));
        let reservation = reserve(orch, fx, &[branch]).await;
        let guard = lock(orch, fx).await;
        coordinate
            .prepared
            .revalidate(&coordinate.db, &guard)
            .await
            .expect("nothing moved between preparation and the drain");
        held::drain_held_publications(
            orch,
            &coordinate.prepared,
            &coordinate.db,
            &reservation,
            &guard,
            &coordinate.prepared.head_after,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .expect("nothing moved between preparation and the drain")
        .drained
    }
    async fn landed_head(orch: &Orchestrator, attempt_id: &str) -> String {
        orch.db
            .local
            .query_opt(
                "SELECT landed_head FROM held_publications WHERE attempt_id = ?1",
                (attempt_id.to_string(),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten()
            .unwrap_or_else(|| panic!("{attempt_id} recorded where it landed"))
    }
    /// Advance `main` past the routed base the way a base advance reaches the
    /// store: its Git ref moves and the store imports it. Every branch cut
    /// from the old base is then behind, so preparing one installs a replay.
    /// Returns the new base.
    fn advance_base(fx: &Straddle, file: &str) -> String {
        let upstream = side_commit(fx, &fx.base, &[(file, "from main\n")]);
        git(
            &fx.repository,
            &["update-ref", "refs/heads/main", &upstream],
        );
        fx.jj
            .run(
                fx.store(),
                &["git", "import", "--ignore-working-copy"],
                "import the advanced base",
            )
            .unwrap();
        upstream
    }
    fn is_ancestor(fx: &Straddle, ancestor: &str, descendant: &str) -> bool {
        std::process::Command::new("git")
            .args(["merge-base", "--is-ancestor", ancestor, descendant])
            .current_dir(&fx.repository)
            .status()
            .unwrap()
            .success()
    }
    /// `fx`'s own delta landed as check output.
    fn exact_delta(fx: &Straddle, slot: PreparedSlot) -> OwnDelta<'_> {
        OwnDelta {
            fold: DeltaFold::Exact,
            ..own_delta(fx, &fx.request, &fx.delta, "fix", slot)
        }
    }
    fn published_paths(patch: &str) -> Vec<String> {
        crate::jj::parse_git_diff(patch)
            .into_iter()
            .map(|change| change.path)
            .collect()
    }
    /// The whole point, through the runner's own publication funnel. A batch
    /// routed at one commit publishes onto the commit the bookmark actually
    /// holds, the branch ends up carrying both the sibling's work and the
    /// batch's, and the patch the agent is shown covers only the batch's own
    /// changes rather than crediting it with the sibling's.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_straddled_batch_publishes_onto_the_head_the_branch_moved_to() {
        let Some(fx) = straddle(
            Some(&[("advanced.rs", "after the advance\n")]),
            &[("mine.rs", "the batch's work\n")],
        )
        .await
        else {
            eprintln!("skipping a_straddled_batch_publishes_onto_the_head: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;

        let publication = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await
        .expect("a straddle over disjoint paths publishes");
        let SlotPublicationOutcome::Published {
            landed,
            export,
            patch,
            integration,
            ..
        } = publication.outcome
        else {
            panic!("expected a publication");
        };
        export.expect("the publication exports its bookmark to the backing checkout");
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
            landed.head,
            "an integrated publication must reach the branch ref, not just the bookmark"
        );

        let note = integration.expect("the straddle is reported to the agent");
        assert_eq!(note.head, fx.head);
        assert!(!note.amend_converted);
        assert_eq!(fx.bookmark(), landed.head);
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            fx.head,
            "published as a child of the head the bookmark held, not of the routed base"
        );
        assert_eq!(
            published_paths(&patch),
            ["mine.rs"],
            "the patch is taken against the head published onto; against the routed base it \
             would credit this batch with the sibling's file too"
        );
        assert_eq!(fx.blob(&landed.head, "advanced.rs"), "after the advance");
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
    }
    /// A commit parented at `parent` carrying `files`, made in a scratch worktree
    /// so the colocated checkout is never touched.
    fn side_commit(fx: &Straddle, parent: &str, files: &[(&str, &str)]) -> String {
        let worktree = tempfile::tempdir().unwrap();
        let path = worktree.path().join("side");
        git(
            &fx.repository,
            &[
                "worktree",
                "add",
                "-q",
                "--detach",
                &path.to_string_lossy(),
                parent,
            ],
        );
        for (name, content) in files {
            std::fs::write(path.join(name), content).unwrap();
        }
        git(&path, &["add", "-A"]);
        git(&path, &["commit", "-q", "-m", "a sibling lands"]);
        let commit = git_stdout(&path, &["rev-parse", "HEAD"]);
        git(
            &fx.repository,
            &["worktree", "remove", "--force", &path.to_string_lossy()],
        );
        commit
    }
    /// The compare-and-set behind preparing outside the lock. A batch is
    /// prepared and planned against the head it finds, then a sibling lands
    /// before the batch reaches the lock. Revalidation under the lock catches
    /// the move, the branch is prepared again, and the batch lands on the
    /// sibling's commit, never on a head no preparation captured.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_head_that_moves_after_preparation_is_prepared_again_under_the_lock() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_head_that_moves_after_preparation: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;

        let prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
                .await
                .expect("the delta prepares");
        assert_eq!(
            prepared
                .coordinate
                .as_ref()
                .map(|coordinate| coordinate.prepared.head_after.as_str())
                .ok(),
            Some(fx.base.as_str()),
            "prepared at the head the bookmark held"
        );
        assert_eq!(
            prepared.plan.as_ref().map(|plan| plan.head.as_str()),
            Some(fx.base.as_str()),
            "planned on the prepared head"
        );

        let sibling = side_commit(&fx, &fx.base, &[("advanced.rs", "after the advance\n")]);
        let moved = crate::jj::publish_logical_head_exported(
            &fx.jj,
            fx.store(),
            "feature",
            &fx.base,
            crate::jj::ProposedPublication::DeltaCommit(sibling.into()),
            None,
            cairn_vcs::PublicationMode::Child {
                description: "a sibling lands".into(),
            },
        )
        .await
        .unwrap()
        .landed
        .head;

        let (drained, landed) = delta_barrier(
            &orch,
            Some(fx.store()),
            "slot publication test",
            false,
            own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
        )
        .await;
        assert!(drained.is_empty(), "{drained:?}");
        let mut publication = landed.expect("the batch still publishes onto the moved head");
        publication.outcome.capture_patch(&fx.repository);
        let SlotPublicationOutcome::Published {
            landed,
            export,
            patch,
            integration,
            ..
        } = publication.outcome
        else {
            panic!("expected a publication");
        };
        export.expect("exported");
        assert_eq!(
            integration.expect("reported as integrated").head,
            moved,
            "integrated onto the head found under the lock, not the stale plan's"
        );
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            moved
        );
        assert_eq!(fx.bookmark(), landed.head);
        assert_eq!(fx.blob(&landed.head, "advanced.rs"), "after the advance");
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
        assert_eq!(published_paths(&patch), ["mine.rs"]);
    }
    /// Cancelling a commit barrier mid-publication cannot release its store
    /// guard early. With the publication held between its land and export
    /// legs, the caller is aborted from this task: no second writer gets the
    /// guard until the publication finishes, a preparation queued meanwhile
    /// captures the head it published, and the store has one operation head.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(jj)]
    async fn a_cancelled_publication_keeps_the_store_guard_until_it_finishes() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_cancelled_publication_keeps_the_store_guard: jj not resolvable");
            return;
        };
        let fx = Arc::new(fx);
        let orch = orchestrator(&fx).await;
        let pause = crate::jj::testing::pause_publication_after_landing(fx.store());
        let caller = cairn_common::task::spawn({
            let (orch, fx) = (orch.clone(), fx.clone());
            async move {
                publish_visible_slot_delta(
                    &orch,
                    &fx.target,
                    &fx.request,
                    &fx.delta,
                    "the batch",
                    None,
                    None,
                )
                .await
                .map(|_| ())
                .map_err(|_| ())
            }
        });
        assert!(
            crate::jj::in_place_blocking(
                || pause.wait_until_paused(std::time::Duration::from_secs(60))
            ),
            "the publication reached the pause between its legs"
        );
        caller.abort();

        let contender = orch
            .acquire_jj_store_lock_with_timeout(
                fx.store(),
                crate::orchestrator::StoreLockClass::Foreground,
                "contending writer",
                Some(std::time::Duration::from_millis(500)),
            )
            .await;
        assert!(
            contender.is_err(),
            "a second writer took the store guard while the cancelled publication was writing"
        );
        assert!(
            !caller.is_finished(),
            "the abort cannot end the publishing poll"
        );
        let queued = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                prepare_publication(&orch, "project", "feature", None, None)
                    .await
                    .map(|coordinate| coordinate.prepared.head_after)
                    .map_err(|refusal| refusal.to_string())
            }
        });

        pause.release();
        let _ = caller.await;
        let published = fx.bookmark();
        assert_ne!(published, fx.base, "the batch landed");
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
            published,
            "the export leg finished before the guard was released"
        );
        assert_eq!(
            queued.await.unwrap().expect("the queued preparation runs"),
            published,
            "the queued preparation captures the published head"
        );
        assert!(
            matches!(
                cairn_vcs::settled_operation(fx.store()),
                Ok(cairn_vcs::SettledOperation::Single(_))
            ),
            "one operation head"
        );
        drop(lock(&orch, &fx).await);
    }
    /// The incident's shape through Cairn's own paths: a run resolving its
    /// branch while the commit barrier lands and exports onto it, which
    /// publishes several jj operations back to back. Every resolution answers,
    /// with the head before or the head after, and the first one after the
    /// barrier returns names the commit it just landed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(jj)]
    async fn a_run_resolving_its_branch_beside_a_publication_is_never_refused() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!(
                "skipping a_run_resolving_its_branch_beside_a_publication: jj not resolvable"
            );
            return;
        };
        let fx = Arc::new(fx);
        let orch = orchestrator(&fx).await;
        let resolve =
            || crate::mcp::handlers::branch::resolve_current_for_run(&orch, "run-feature");
        let before = resolve()
            .await
            .expect("the run's branch resolves")
            .commit_id;
        assert_eq!(before, fx.bookmark());

        let publisher = cairn_common::task::spawn({
            let (orch, fx) = (orch.clone(), fx.clone());
            async move {
                publish_visible_slot_delta(
                    &orch,
                    &fx.target,
                    &fx.request,
                    &fx.delta,
                    "the batch",
                    None,
                    None,
                )
                .await
                .is_ok()
            }
        });
        let mut seen = std::collections::BTreeSet::new();
        let mut reads = 0;
        while !publisher.is_finished() {
            let resolved = resolve()
                .await
                .unwrap_or_else(|error| panic!("read {reads} beside the publication: {error}"));
            seen.insert(resolved.commit_id);
            reads += 1;
        }
        assert!(publisher.await.unwrap(), "the batch published");
        let published = fx.bookmark();
        assert_ne!(published, before, "the batch landed");
        assert_eq!(
            resolve()
                .await
                .expect("resolves after the barrier")
                .commit_id,
            published,
            "the run resolves the head the barrier just landed"
        );
        seen.remove(&before);
        seen.remove(&published);
        assert!(seen.is_empty(), "no third head was ever served: {seen:?}");
    }
    /// A landing is only as good as the reservation it runs under. One whose
    /// reservation does not cover its branch is held, its sealed commit kept
    /// under its ref, and the branch is never published.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_landing_without_a_covering_reservation_is_held_not_published() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_landing_without_a_covering_reservation: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
                .await
                .unwrap();
        let coordinate = prepared
            .coordinate
            .as_ref()
            .expect("the owned branch prepares");
        let expected_head = coordinate.prepared.head_after.clone();
        let reservation = reserve(&orch, &fx, &["unrelated"]).await;
        let guard = lock(&orch, &fx).await;
        coordinate
            .prepared
            .revalidate(&coordinate.db, &guard)
            .await
            .expect("nothing moved since preparation");
        let landed = land_prepared_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            &reservation,
            &guard,
            &expected_head,
            prepared,
        )
        .await;
        drop(guard);

        let held = match landed {
            Err(SlotPublicationError::Held { held, .. }) => *held,
            other => panic!("an unreserved landing is held, got {other:?}"),
        };
        assert_eq!(
            git_stdout(
                &fx.repository,
                &["rev-parse", &held.reference.clone().expect("ref-protected")]
            ),
            fx.delta.delta_commit
        );
        assert_eq!(held_status(&orch, "attempt-3231").await, ("held".into(), 1));
        assert_eq!(fx.bookmark(), fx.base, "the branch was never published");
    }
    /// Concurrent committing captures share an immutable base. The first delta
    /// waits for the foreign hold; the second publication drains it before
    /// integrating its own work, without changing the first sealed delta.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_unmoved_bookmark_publishes_the_sealed_delta_untouched() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping an_unmoved_bookmark_publishes_the_sealed_delta: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some("run-feature".into()),
            tool: "run".into(),
            tool_use_id: None,
            payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"batch"}),
            origin: None,
            callback_id: None,
        };
        // A commit message outside a managed publication coordinate must not
        // cause grant to resolve an agent's branch or require a detached row.
        for verdict_only in [false, true] {
            let ambient = BatchControl::new(true);
            let mut persisted =
                PersistedSettlement::for_test(Some("ambient"), Some(fx.request.clone()), None);
            persisted.request.run_id = None;
            ambient.set_persisted(persisted);
            ambient.set_facts(BatchFacts {
                store_lock: verdict_only.then(|| fx.store().to_path_buf()),
                host: false,
                may_park: true,
                verdict_only,
                background: Background::Never,
            });
            let mut unchanged = fx.request.clone();
            ambient.bind_at_grant(&orch, &mut unchanged).await.unwrap();
            ambient.accept_grant();
            assert_eq!(unchanged.base_commit, fx.request.base_commit);
            assert!(ambient.recorded_db().is_none());
            assert!(!ambient.holds_branch());
        }
        let control = BatchControl::with_request_id(&fx.request.request_id, true);
        resolve_provisional_for_batch(
            &orch,
            &request,
            &control,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &request),
        )
        .await
        .expect("a provisional resolution needs no resumable tool-call claim");
        assert!(!control.holds_branch());
        let mut first_request = fx.request.clone();
        bind_publication_batch(&orch, &fx, &request, &control, &mut first_request).await;

        // A distinct job sharing the branch can capture before either batch
        // publishes. Only the publication, not the immutable capture, waits.
        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch='feature' WHERE id=?1",
                (LATER_JOB.to_string(),),
            )
            .await
            .unwrap();
        let second_callback = McpCallbackRequest {
            run_id: Some("run-later".into()),
            ..request.clone()
        };
        let (mut second_request, second_delta) =
            absorbing_delta(&fx, &[("other.rs", "second batch\n")]);
        second_request.requesting_job_id = Some(LATER_JOB.into());
        let second_control = BatchControl::with_request_id(&second_request.request_id, true);
        let second_capture = resolve_provisional_for_batch(
            &orch,
            &second_callback,
            &second_control,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &second_callback),
        )
        .await
        .expect("a foreign committing hold does not prevent capture");
        assert_eq!(second_capture.commit_id, fx.base);
        assert!(!second_control.holds_branch());
        bind_publication_batch(
            &orch,
            &fx,
            &second_callback,
            &second_control,
            &mut second_request,
        )
        .await;
        assert!(
            detached::load(&orch.db.local, &second_control.request_id)
                .await
                .unwrap()
                .unwrap()
                .holds_branch
        );

        let first = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await;
        assert!(
            matches!(first, Err(SlotPublicationError::Held { .. })),
            "{first:?}"
        );
        assert_eq!(fx.bookmark(), fx.base);
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &control.request_id,
            "ok",
            "delta held",
        )
        .await;

        let prepared = prepare_slot_publication(
            &orch,
            &fx.target,
            &second_request,
            &second_delta,
            "second batch",
            None,
        )
        .await
        .expect("the second batch prepares");
        let (drained, second) = delta_barrier(
            &orch,
            Some(fx.store()),
            "second concurrent batch",
            true,
            own_delta(
                &fx,
                &second_request,
                &second_delta,
                "second batch",
                prepared,
            ),
        )
        .await;
        assert_eq!(
            drained
                .iter()
                .filter(|entry| matches!(entry, held::Drained::Landed(_)))
                .count(),
            1
        );
        held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
        let first_head = landed_head(&orch, &fx.request.attempt_id).await;
        let SlotPublicationOutcome::Published { landed, .. } = second
            .expect("second publication drains the first batch")
            .outcome
        else {
            panic!("expected the second publication");
        };
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            first_head
        );
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
        assert_eq!(fx.blob(&landed.head, "other.rs"), "second batch");
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &second_control.request_id,
            "ok",
            "published",
        )
        .await;

        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{first_head}^")]),
            fx.base
        );
        assert_eq!(
            git_stdout(
                &fx.repository,
                &[
                    "diff-tree",
                    "--no-commit-id",
                    "--name-only",
                    "-r",
                    &first_head
                ]
            ),
            "mine.rs"
        );
    }
    /// A cancel that arrives once the result upload is observed is not sent:
    /// the object grant and the branch hold stay, and the sealed delta
    /// publishes and settles with its commit, its reason naming the cancel.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_cancel_after_the_upload_is_observed_leaves_the_publication_to_stand() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_cancel_after_the_upload_is_observed: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let control = BatchControl::with_request_id(&fx.request.request_id, true);
        let _live = detached::LiveBatch::claim(&control);
        detached::insert(
            &orch.db.local,
            &detached::DetachedBatch {
                request_id: fx.request.request_id.clone(),
                job_id: FEATURE_JOB.into(),
                run_id: "run-feature".into(),
                label: Some("the batch".into()),
                identity: None,
                commits: true,
                holds_branch: true,
                state: detached::DetachedState::Running,
                verdict: None,
                output: None,
                commit_id: None,
                reason: "its carrier cannot suspend".into(),
                lost_evidence: None,
                created_ms: chrono::Utc::now().timestamp_millis(),
                settled_ms: None,
                notified_ms: None,
                settlement: None,
                waiting_on: None,
                late_report: None,
                published_ms: None,
                number: None,
                owner_home: None,
            },
        )
        .await
        .unwrap();
        orch.object_plane
            .authorize_request(&fx.request, "publishing-machine", 1);
        let coordinate = cairn_common::executor_protocol::ObjectTransferCoordinate {
            repository: fx.request.repository.identity(),
            request_id: fx.request.request_id.clone(),
            attempt_id: fx.request.attempt_id.clone(),
            executor_id: "publishing-machine".into(),
            connection_generation: 1,
        };
        orch.fleet.observe_result_upload(
            &fx.request.request_id,
            &fx.request.attempt_id,
            Some(12_000_000),
        );
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &fx.request.request_id,
            "operator",
            std::time::Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::AlreadySettling);
        assert!(orch
            .object_plane
            .authorizes(&coordinate, &fx.request.base_commit));
        assert!(
            crate::orchestrator::base_advance::inflight_run_batch_on_branch(
                &orch.db.local,
                FEATURE_JOB,
                "feature",
            )
            .await
            .unwrap()
            .is_some()
        );

        let publication = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await
        .expect("an unmoved bookmark publishes");
        let SlotPublicationOutcome::Published {
            landed,
            export,
            patch,
            integration,
            ..
        } = publication.outcome
        else {
            panic!("expected a publication");
        };

        export.expect("the publication exports its bookmark to the backing checkout");
        assert!(integration.is_none());
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            fx.base
        );
        assert_eq!(published_paths(&patch), ["mine.rs"]);
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &fx.request.request_id,
            "succeeded",
            &format!("✓ Committed changes ({})", landed.head),
        )
        .await;
        let row = detached::load(&orch.db.local, &fx.request.request_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.commit_id.as_deref(), Some(landed.head.as_str()));
        assert!(row
            .reason
            .contains("cancel arrived after its commands finished; left to publish"));
        assert!(
            crate::orchestrator::base_advance::inflight_run_batch_on_branch(
                &orch.db.local,
                FEATURE_JOB,
                "feature",
            )
            .await
            .unwrap()
            .is_none()
        );
    }
    /// `commit_msg` commits what a batch left whatever its items' exit codes.
    /// A failed committing batch publishes exactly one commit carrying its
    /// edits, and its reply leads with the failure and names that commit under
    /// a warning, never the success mark; the parked row records the same id.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_failed_committing_batch_publishes_its_edits_and_reports_both() {
        let item = |header: &str, exit_code: i32| {
            serde_json::json!({
                "header": header, "body": "", "succeeded": exit_code == 0, "suspended": false,
                "exitCode": exit_code, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            })
        };
        // An item killed at its bound after editing: the cell still seals and
        // uploads its delta, which must not read as success or skip publication.
        let timed_out = serde_json::json!({
            "header": "edit && sleep 99", "body": "", "succeeded": false, "suspended": false,
            "timedOut": true, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        });
        let cases = [
            (
                "one item that edits then exits 1",
                vec![item("edit && exit 1", 1)],
                1,
                Some(1),
                "1 of 1 item failed: item 1 exited 1.",
                None,
            ),
            (
                "an edit, then a failing gate, then an item never started",
                vec![item("edit", 0), item("gate", 1)],
                3,
                Some(1),
                "1 of 3 items failed: item 2 exited 1",
                Some("item 3 did not run"),
            ),
            (
                "one item that edits then times out",
                vec![timed_out],
                1,
                None,
                "1 of 1 item failed: item 1 ",
                Some("timed out"),
            ),
        ];
        for (label, items, item_count, exit_code, opening, also) in cases {
            let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
                eprintln!("skipping a_failed_committing_batch_publishes: jj not resolvable");
                return;
            };
            let orch = orchestrator(&fx).await;
            seed_publisher_agent(&orch).await;
            let batch = bind_adoptable_batch(
                &orch,
                &fx,
                "run-feature",
                FEATURE_JOB,
                "12345678-1234-1234-1234-123456789abc",
            )
            .await;
            let (mut settlement, residence) =
                RunBatchSettlement::reconstruct(&orch, &batch.persisted, 0).await;
            settlement.item_count = item_count;
            let handle = detached::handle_for(&orch, &batch.id).await;
            let settled = settle_routed_run_batch(
                &orch,
                &handle,
                &settlement,
                residence,
                CellOutcome::Completed {
                    request_id: batch.id.clone(),
                    attempt_id: batch.attempt.clone(),
                    exit_code,
                    output: serde_json::to_string(&items).unwrap(),
                    timed_out: false,
                    metadata: serde_json::from_value(serde_json::json!({
                        "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                    }))
                    .unwrap(),
                    mutation_delta: Some(Box::new(crate::fleet::MutationDelta {
                        base_commit: batch.base.clone(),
                        delta_commit: fx.delta.delta_commit.clone(),
                        upload_receipt: None,
                    })),
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
                None,
                None,
                PlacementNotes::default(),
            )
            .await;
            let verdict = settled.verdict.clone();
            assert_ne!(verdict, detached::SUCCEEDED_VERDICT, "{label}");
            let envelope: cairn_common::read::RunBatchEnvelope =
                serde_json::from_str(&settled_envelope(settled)).unwrap();
            assert!(envelope.is_error(), "{label}");
            let text = envelope.text.clone();
            assert!(text.starts_with(opening), "{label}: {text}");
            if let Some(also) = also {
                let headline = text.lines().next().unwrap_or_default();
                assert!(headline.contains(also), "{label}: {text}");
            }

            let landed = fx.bookmark();
            assert_eq!(
                git_stdout(&fx.repository, &["rev-parse", &format!("{landed}^")]),
                fx.base,
                "{label}: exactly one commit landed on the base"
            );
            assert_eq!(
                git_stdout(&fx.repository, &["diff", "--name-only", &fx.base, &landed]),
                "mine.rs",
                "{label}"
            );
            assert_eq!(fx.blob(&landed, "mine.rs"), "the batch's work", "{label}");
            assert!(
                text.contains(&format!(
                    "\u{26a0}\u{fe0f} Committed changes ({landed}) +1/-1 — despite item failure"
                )),
                "{label}: {text}"
            );
            assert!(!text.contains("\u{2713} Committed"), "{label}: {text}");
            assert_eq!(run_commit_sha(&text).as_deref(), Some(landed.as_str()));

            detached::settle_answered_inline(&orch, &orch.db.local, &batch.id, &verdict, &text)
                .await;
            let row = detached::load(&orch.db.local, &batch.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.commit_id.as_deref(), Some(landed.as_str()), "{label}");
            assert_eq!(
                row.verdict.as_deref(),
                Some(verdict.as_str()),
                "{label}: the persisted verdict stays a failure"
            );
            assert!(
                BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap()).is_error,
                "{label}"
            );
        }
    }
    /// `commit_msg: "^"` rewrites the commit the bookmark holds, which after a
    /// move is not the one this batch built on. It becomes a child of the moved
    /// head keeping that head's description, so a sibling's landed commit is
    /// never edited out from under it.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_amend_that_straddles_becomes_a_child_of_the_moved_head() {
        let Some(fx) = straddle(
            Some(&[("advanced.rs", "after the advance\n")]),
            &[("mine.rs", "the batch's work\n")],
        )
        .await
        else {
            eprintln!("skipping an_amend_that_straddles: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;

        let publication =
            publish_visible_slot_delta(&orch, &fx.target, &fx.request, &fx.delta, "^", None, None)
                .await
                .expect("a straddled amend still publishes");
        let SlotPublicationOutcome::Published {
            landed,
            integration,
            ..
        } = publication.outcome
        else {
            panic!("expected a publication");
        };

        assert!(integration.expect("reported").amend_converted);
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            fx.head,
            "the sibling's commit is still on the branch rather than rewritten"
        );
        assert_eq!(
            fx.description(&landed.head),
            "a sibling lands",
            "the converted amend keeps the head's own description"
        );
    }
    /// Stage `fx`'s delta as a managed upload the way an executor's object
    /// channel does, and hang the resulting receipt on the delta. Returns the
    /// receipt so a test can check whether the runner finalized it.
    fn stage_managed_upload(
        orch: &Orchestrator,
        fx: &mut Straddle,
        staging: &std::path::Path,
    ) -> cairn_common::executor_protocol::DeltaUploadReceipt {
        let request = fx.request.clone();
        let receipt = stage_upload(orch, fx, &request, "executor", 1, staging);
        fx.delta.upload_receipt = Some(receipt.clone());
        receipt
    }
    /// Stage `fx`'s delta as the upload `executor_id` makes for `request` on
    /// its link `generation`, the way an executor's object channel does, and
    /// return the receipt that upload is answered with.
    pub(crate) fn stage_upload(
        orch: &Orchestrator,
        fx: &Straddle,
        request: &CellRequest,
        executor_id: &str,
        generation: u64,
        staging: &std::path::Path,
    ) -> cairn_common::executor_protocol::DeltaUploadReceipt {
        let (pack, index) = cairn_codec::transfer::build_delta_pack(
            &fx.repository,
            &fx.delta.delta_commit,
            &fx.base,
        )
        .unwrap()
        .expect("the delta is packable");
        // The receipt hashes the raw pack exactly as uploaded to the runner.
        let validated = cairn_codec::transfer::validate_pack(
            &pack,
            cairn_codec::transfer::PackLimits::default(),
            &std::env::temp_dir(),
        )
        .unwrap();
        assert_eq!(
            validated.index, index,
            "the delta pack index is deterministic"
        );
        let receipt = cairn_common::executor_protocol::DeltaUploadReceipt {
            receipt_id: format!("receipt-{}", request.attempt_id),
            coordinate: cairn_common::executor_protocol::ObjectTransferCoordinate {
                repository: request.repository.identity(),
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                executor_id: executor_id.into(),
                connection_generation: generation,
            },
            base_commit: fx.base.clone(),
            delta_commit: fx.delta.delta_commit.clone(),
            content_hash: crate::orchestrator::object_plane::content_sha256(&pack),
            pack_checksum: validated.manifest.pack_checksum.clone(),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        orch.object_plane
            .issue_credential(executor_id, "device", "runner", generation, now);
        std::fs::create_dir_all(staging).unwrap();
        let received = staging.join(format!(".incoming-{}.pack", receipt.receipt_id));
        std::fs::write(&received, &pack).unwrap();
        orch.object_plane
            .stage_delta(staging, receipt.clone(), &received)
            .unwrap();
        receipt
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn managed_delta_cleanup_survives_executor_link_rotation() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping managed_delta_cleanup: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let staging = tempfile::tempdir().unwrap();
        let receipt = stage_managed_upload(&orch, &mut fx, staging.path());
        let staged_path = orch.object_plane.staged_delta(&receipt).unwrap().path;
        orch.object_plane.issue_credential(
            &receipt.coordinate.executor_id,
            "device",
            "runner",
            receipt.coordinate.connection_generation + 1,
            chrono::Utc::now().timestamp_millis() as u64,
        );
        assert!(orch.object_plane.staged_delta(&receipt).is_none());
        assert!(
            staged_path.exists(),
            "rotation does not delete staged bytes"
        );
        finalize_delta_receipt(&orch, &fx.delta).unwrap();
        assert!(orch.object_plane.staged_delta(&receipt).is_none());
        assert!(!staged_path.exists());
    }
    /// A superseded check upload is fully handled even when the newer head
    /// already carries its content: discard it and finalize its receipt.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_already_landed_managed_delta_still_finalizes_its_upload() {
        let Some(mut fx) = straddle(
            Some(&[("mine.rs", "the same content\n")]),
            &[("mine.rs", "the same content\n")],
        )
        .await
        else {
            eprintln!("skipping an_already_landed_managed_delta: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let staging = tempfile::tempdir().unwrap();
        let receipt = stage_managed_upload(&orch, &mut fx, staging.path());
        let staged_path = orch.object_plane.staged_delta(&receipt).unwrap().path;
        assert!(staged_path.exists());

        let published = publish_and_seal_slot_delta_within(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "feature",
            "fix: apply write-check changes",
            None,
            None,
        )
        .await
        .expect("an already-landed managed delta is a success, not a failure");

        assert!(
            published.is_none(),
            "a newer head supersedes the check output"
        );
        assert_eq!(
            fx.bookmark(),
            fx.head,
            "no empty commit was placed on the branch"
        );
        assert!(
            orch.object_plane.staged_delta(&receipt).is_none(),
            "the upload was installed and fully handled, so its receipt must not be left staged"
        );
        assert!(!staged_path.exists());
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_durable_check_fold_recovers_its_publication_before_supersession() {
        let fx = straddle(None, &[("mine.rs", "formatted\n")])
            .await
            .expect("jj is required for durable check publication");
        let orch = orchestrator(&fx).await;
        orch.db.local.execute(
            "INSERT INTO merge_requests
             (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
             VALUES ('mr-recovery', ?1, 'project', 'Recovery', 'feature', 'main', 'open', 1, 1, 1)",
            (FEATURE_JOB.to_string(),),
        ).await.unwrap();
        let since = chrono::Utc::now().timestamp_millis();
        let first = publish_and_seal_slot_delta_replayable(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "feature",
            "fix",
            None,
            since,
            &Default::default(),
        )
        .await
        .unwrap()
        .expect("the first fold lands");
        assert_ne!(first.commit, fx.base);
        assert_eq!(fx.bookmark(), first.commit);

        let removal = side_commit(&fx, &first.commit, &[("mine.rs", "")]);
        let moved = crate::jj::publish_logical_head_exported(
            &fx.jj,
            fx.store(),
            "feature",
            &first.commit,
            crate::jj::ProposedPublication::DeltaCommit(removal.into()),
            None,
            cairn_vcs::PublicationMode::Child {
                description: "remove formatted line".into(),
            },
        )
        .await
        .unwrap()
        .landed
        .head;

        // Recovery identifies this request's earlier fold without restoring
        // content a later commit removed.
        // A restarted caller has no checkpoint, only the same durable request
        // and delta.
        let replay = publish_and_seal_slot_delta_replayable(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "feature",
            "fix",
            None,
            since,
            &Default::default(),
        )
        .await
        .unwrap()
        .expect("the keyed fold is recovered, not superseded");
        assert_eq!(replay.commit, first.commit);
        assert_eq!(replay.patch, first.patch);
        assert_eq!(replay.paths, first.paths);
        assert!(replay.landed_on_tested_base);
        assert_eq!(fx.bookmark(), moved);
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT head_sha FROM merge_requests WHERE id = 'mr-recovery'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some(moved.as_str()),
            "recovery projects the current bookmark, not the older keyed commit"
        );
        assert_eq!(fx.blob(&moved, "mine.rs"), "");
        assert_eq!(
            git_stdout(
                &fx.repository,
                &["rev-parse", &format!("{}^", replay.commit)]
            ),
            fx.base,
            "recovery adds no second fold"
        );

        // An unrelated request cannot adopt an equivalent publication key.
        let mut unrelated = fx.request.clone();
        unrelated.request_id.push_str("-unrelated");
        assert!(publish_and_seal_slot_delta_replayable(
            &orch,
            fx.store(),
            &unrelated,
            &fx.delta,
            "feature",
            "fix",
            None,
            since,
            &Default::default(),
        )
        .await
        .unwrap()
        .is_none());
        assert_eq!(fx.bookmark(), moved);
        assert_eq!(fx.blob(&moved, "mine.rs"), "");
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
            moved,
            "neither keyed recovery nor a stale unrelated fold moves the branch"
        );
    }
    /// A fold told to withhold a path lands the rest of the fix without it,
    /// and a fix of nothing but withheld paths lands nothing at all.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_check_fold_withholds_the_paths_it_is_told_to() {
        let withheld: std::collections::BTreeSet<String> = ["mine.rs".to_string()].into();
        let since = chrono::Utc::now().timestamp_millis();

        let fx = straddle(
            None,
            &[("mine.rs", "regenerated\n"), ("advanced.rs", "formatted\n")],
        )
        .await
        .expect("jj is required for durable check publication");
        let orch = orchestrator(&fx).await;
        let published = publish_and_seal_slot_delta_replayable(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "feature",
            "fix",
            None,
            since,
            &withheld,
        )
        .await
        .unwrap()
        .expect("the rest of the fix lands");
        assert_eq!(published.withheld, vec!["mine.rs".to_string()]);
        assert_eq!(published.paths, vec!["advanced.rs".to_string()]);
        assert_eq!(fx.bookmark(), published.commit);
        assert_eq!(fx.blob(&published.commit, "mine.rs"), "base");
        assert_eq!(fx.blob(&published.commit, "advanced.rs"), "formatted");
        assert!(published.landed_on_tested_base);

        let fx = straddle(None, &[("mine.rs", "regenerated\n")])
            .await
            .expect("jj is required for durable check publication");
        let orch = orchestrator(&fx).await;
        let before = fx.bookmark();
        let published = publish_and_seal_slot_delta_replayable(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "feature",
            "fix",
            None,
            since,
            &withheld,
        )
        .await
        .unwrap()
        .expect("a fully withheld fix is an answer, not a supersession");
        assert_eq!(published.withheld, vec!["mine.rs".to_string()]);
        assert!(published.paths.is_empty());
        assert_eq!(published.commit, fx.delta.base_commit);
        assert_eq!(fx.bookmark(), before, "nothing landed");
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_check_fold_prepared_before_a_removal_is_withdrawn_at_landing() {
        let fx = straddle(None, &[("mine.rs", "base\nformatted\n")])
            .await
            .expect("jj is required for the check-fold regression");
        let orch = orchestrator(&fx).await;
        let prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "fix", None)
                .await
                .unwrap();
        assert_eq!(prepared.plan.as_ref().unwrap().head, fx.base);
        let sibling = side_commit(&fx, &fx.base, &[("mine.rs", "")]);
        let moved = crate::jj::publish_logical_head_exported(
            &fx.jj,
            fx.store(),
            "feature",
            &fx.base,
            crate::jj::ProposedPublication::DeltaCommit(sibling.into()),
            None,
            cairn_vcs::PublicationMode::Child {
                description: "remove line".into(),
            },
        )
        .await
        .unwrap()
        .landed
        .head;
        let (_, outcome) = delta_barrier(
            &orch,
            Some(fx.store()),
            "check-fold regression",
            false,
            exact_delta(&fx, prepared),
        )
        .await;
        assert!(
            matches!(outcome, Err(SlotPublicationError::Superseded)),
            "{outcome:?}"
        );
        assert_eq!(fx.bookmark(), moved);
        assert_eq!(fx.blob(&moved, "mine.rs"), "");
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_check_fold_prepared_before_base_replay_preserves_the_new_base() {
        let mut fx = straddle(None, &[("mine.rs", "formatted\n")])
            .await
            .expect("jj is required for the check-fold regression");
        let orch = orchestrator(&fx).await;
        let original_base = fx.base.clone();
        let source = side_commit(&fx, &original_base, &[("mine.rs", "unformatted\n")]);
        // A bookmark target must be indexed by jj, not merely present in Git.
        git(
            &fx.repository,
            &["update-ref", "refs/heads/source", &source],
        );
        fx.jj
            .run(
                fx.store(),
                &["git", "import", "--ignore-working-copy"],
                "import source",
            )
            .unwrap();
        cairn_vcs::repoint_bookmark_if_unchanged(
            fx.store(),
            "feature",
            std::slice::from_ref(&original_base),
            &source,
            "land source",
        )
        .unwrap();
        fx.jj
            .run(
                fx.store(),
                &["git", "export", "--ignore-working-copy"],
                "export source",
            )
            .unwrap();
        fx.base = source.clone();
        fx.head = source.clone();
        fx.request.base_commit = source.clone();
        fx.delta.base_commit = source.clone();
        fx.delta.delta_commit = side_commit(&fx, &source, &[("mine.rs", "formatted\n")]);
        let prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "fix", None)
                .await
                .unwrap();

        // Replay the source change onto a newer main, rather than adding a
        // sibling child to its old head. The old source is not an ancestor.
        let new_main = side_commit(
            &fx,
            &original_base,
            &[("advanced.rs", "new base dependency\n")],
        );
        let replayed = side_commit(&fx, &new_main, &[("mine.rs", "unformatted\n")]);
        git(
            &fx.repository,
            &["update-ref", "refs/heads/replayed", &replayed],
        );
        fx.jj
            .run(
                fx.store(),
                &["git", "import", "--ignore-working-copy"],
                "import replay",
            )
            .unwrap();
        cairn_vcs::repoint_bookmark_if_unchanged(
            fx.store(),
            "feature",
            std::slice::from_ref(&source),
            &replayed,
            "replay onto main",
        )
        .unwrap();
        fx.jj
            .run(
                fx.store(),
                &["git", "export", "--ignore-working-copy"],
                "export replay",
            )
            .unwrap();
        assert!(!git_is_ancestor(&fx.repository, &source, &replayed));

        let (_, outcome) = delta_barrier(
            &orch,
            Some(fx.store()),
            "check-fold replay regression",
            false,
            exact_delta(&fx, prepared),
        )
        .await;
        assert!(
            matches!(outcome, Err(SlotPublicationError::Superseded)),
            "{outcome:?}"
        );
        assert_eq!(fx.bookmark(), replayed);
        assert_eq!(fx.blob(&replayed, "advanced.rs"), "new base dependency");
        assert_eq!(fx.blob(&replayed, "mine.rs"), "unformatted");
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
            replayed
        );
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_check_fold_rejects_an_unpublished_carried_parent() {
        let fx = straddle(None, &[("mine.rs", "unpublished\n")])
            .await
            .expect("jj is required for the check-fold regression");
        let orch = orchestrator(&fx).await;
        let (request, delta) = absorbing_delta(&fx, &[("mine.rs", "formatted\n")]);
        assert_eq!(request.base_commit, fx.head);
        assert_eq!(delta.base_commit, fx.head);
        let published = publish_and_seal_slot_delta_within(
            &orch,
            fx.store(),
            &request,
            &delta,
            "feature",
            "fix",
            None,
            None,
        )
        .await
        .unwrap();
        assert!(published.is_none());
        assert_eq!(fx.bookmark(), fx.head);
        assert_eq!(fx.blob(&fx.head, "mine.rs"), "base");
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_failed_check_publication_cannot_be_replayed_after_a_removal() {
        let fx = straddle(None, &[("mine.rs", "base\nformatted\n")])
            .await
            .expect("jj is required for the check-fold regression");
        let orch = orchestrator(&fx).await;
        // Simulate a transient fence-read failure after input validation.
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "ALTER TABLE jj_branch_recoveries RENAME TO unavailable_recoveries",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        publish_and_seal_slot_delta_within(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "feature",
            "fix",
            None,
            None,
        )
        .await
        .unwrap_err();
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "ALTER TABLE unavailable_recoveries RENAME TO jj_branch_recoveries",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        assert!(held::held_rows(&orch.db.local, "project", "feature")
            .await
            .unwrap()
            .is_empty());
        assert!(!ref_exists(&fx, "refs/cairn/stranded/attempt-3231"));

        let sibling = side_commit(&fx, &fx.base, &[("mine.rs", "")]);
        let moved = crate::jj::publish_logical_head_exported(
            &fx.jj,
            fx.store(),
            "feature",
            &fx.base,
            crate::jj::ProposedPublication::DeltaCommit(sibling.into()),
            None,
            cairn_vcs::PublicationMode::Child {
                description: "remove line".into(),
            },
        )
        .await
        .unwrap()
        .landed
        .head;
        assert!(held::held_rows(&orch.db.local, "project", "feature")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(fx.bookmark(), moved);
        assert_eq!(fx.blob(&moved, "mine.rs"), "");
    }
    /// The one publication failure that leaves real work behind. Divergent edits
    /// to one file cannot be merged, so nothing is published, the sealed delta is
    /// kept alive under a durable ref, and the agent is told what collided and
    /// how to replay it.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_straddle_that_cannot_merge_strands_the_delta_and_says_so() {
        let Some(fx) = straddle(
            Some(&[("mine.rs", "the sibling's version\n")]),
            &[("mine.rs", "the batch's version\n")],
        )
        .await
        else {
            eprintln!("skipping a_straddle_that_cannot_merge: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;

        let error = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await
        .expect_err("divergent edits to one file cannot be merged silently");
        let SlotPublicationError::Straddled(text) = error else {
            panic!("a straddle conflict is not an ordinary publication failure");
        };

        assert!(text.contains("mine.rs"), "{text}");
        assert_eq!(
            git_stdout(
                &fx.repository,
                &["rev-parse", "refs/cairn/stranded/attempt-3231"]
            ),
            fx.delta.delta_commit,
            "the sealed delta is kept alive so the route back stays open"
        );
        assert_eq!(
            fx.bookmark(),
            fx.head,
            "the bookmark stayed exactly where the sibling put it"
        );
    }
    fn create_bookmark(fx: &Straddle, name: &str, at: &str) {
        fx.jj
            .run(
                fx.store(),
                &[
                    "bookmark",
                    "create",
                    name,
                    "-r",
                    at,
                    "--ignore-working-copy",
                ],
                "create a bookmark",
            )
            .unwrap();
    }
    fn bookmark_at(fx: &Straddle, name: &str) -> String {
        fx.jj
            .run(
                fx.store(),
                &[
                    "log",
                    "-r",
                    name,
                    "--no-graph",
                    "-T",
                    "commit_id",
                    "--ignore-working-copy",
                ],
                "read a bookmark",
            )
            .unwrap()
    }
    fn ref_exists(fx: &Straddle, reference: &str) -> bool {
        std::process::Command::new("git")
            .args(["rev-parse", "--verify", "--quiet", reference])
            .current_dir(&fx.repository)
            .status()
            .unwrap()
            .success()
    }
    async fn held_status(orch: &Orchestrator, attempt_id: &str) -> (String, i64) {
        orch.db
            .local
            .query_opt(
                "SELECT status, attempts FROM held_publications WHERE attempt_id = ?1",
                (attempt_id.to_string(),),
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await
            .unwrap()
            .expect("the hold was recorded")
    }
    /// Republication lands the held commit exactly as it was sealed, under the
    /// batch's own message, and retires both the row and the ref.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_drain_lands_a_held_delta_once_the_branch_can_take_it() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_drain_lands_a_held_delta: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let held = hold(&orch, &mut fx, "later").await;
        create_bookmark(&fx, "later", &fx.base);

        let drained = drain(&orch, &fx, "later").await;

        assert!(held::any_landed(&drained), "{drained:?}");
        let landed = bookmark_at(&fx, "later");
        assert_eq!(
            git_stdout(
                &fx.repository,
                &["rev-parse", &format!("{landed}^{{tree}}")]
            ),
            git_stdout(
                &fx.repository,
                &["rev-parse", &format!("{}^{{tree}}", fx.delta.delta_commit)]
            ),
        );
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{landed}^")]),
            fx.base
        );
        assert_eq!(fx.description(&landed), "the batch");
        assert_eq!(
            held_status(&orch, "attempt-3231").await.0,
            "unpublished",
            "a landing owes its push until it is settled"
        );
        held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
        assert_eq!(
            held_status(&orch, "attempt-3231").await.0,
            "landed",
            "with no remote to push to, nothing is owed"
        );
        assert!(!ref_exists(&fx, &held.reference.unwrap()));
        assert!(
            drain(&orch, &fx, "later").await.is_empty(),
            "a landed delta is not drained twice"
        );
    }
    /// cairn/5536: exactly once must survive landing on a moved base. The
    /// first runner process lands the batch on a head that moved under it, so
    /// the landed commit is an integration whose id nobody recorded, and then
    /// dies before saying it landed. The next process's re-drive asks the
    /// store's operation log for a landing under the batch's key before it
    /// lands anything: it finds that one, lands no second commit, and reports
    /// the commit that did land.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_redriven_landing_on_a_moved_base_finds_the_first_and_lands_nothing() {
        let Some(fx) = straddle(
            Some(&[("advanced.rs", "after the advance\n")]),
            &[("mine.rs", "the batch's work\n")],
        )
        .await
        else {
            eprintln!("skipping a_redriven_landing_on_a_moved_base: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let started = chrono::Utc::now().timestamp_millis() - 60_000;

        let SlotPublicationOutcome::Published { landed, .. } = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await
        .expect("the first landing publishes")
        .outcome
        else {
            panic!("expected a publication");
        };
        assert_ne!(
            landed.head, fx.delta.delta_commit,
            "landed as an integration onto the moved head, under a commit id the delta does not name"
        );
        assert_ne!(landed.head, fx.head);

        let mut prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
                .await
                .expect("the delta prepares again");
        prepared.prior_since_ms = Some(started);
        let expected_head = prepared
            .coordinate
            .as_ref()
            .expect("the owned branch prepares")
            .prepared
            .head_after
            .clone();
        let reservation = reserve(&orch, &fx, &["feature"]).await;
        let guard = lock(&orch, &fx).await;
        let again = land_prepared_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            &reservation,
            &guard,
            &expected_head,
            prepared,
        )
        .await
        .expect("the re-drive settles")
        .outcome;
        drop(guard);
        match again {
            SlotPublicationOutcome::PublishedEarlier { head, export } => {
                assert_eq!(head, landed.head);
                export.expect("the branch ref is exported again");
            }
            other => panic!("expected the earlier landing to be found, got {other:?}"),
        }
        assert_eq!(
            bookmark_at(&fx, "feature"),
            landed.head,
            "no second commit landed"
        );
    }
    /// A carried commit the runner never received (it never reached the store,
    /// so nothing holds it) is published together with the batch built on it,
    /// rather than lost or waited on forever.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_carried_commit_nothing_holds_is_published_with_the_batch_built_on_it() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_carried_commit_nothing_holds: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let (next_request, next_delta) = absorbing_delta(&fx, &[("other.rs", "next\n")]);

        let SlotPublicationOutcome::Published { landed, .. } = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &next_request,
            &next_delta,
            "the next batch",
            None,
            None,
        )
        .await
        .expect("publishes")
        .outcome
        else {
            panic!("expected a publication");
        };

        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            fx.base,
            "re-rooted onto the branch rather than proposed with a parent it never held"
        );
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
        assert_eq!(fx.blob(&landed.head, "other.rs"), "next");
    }
    /// A drain that lands a held commit and is then interrupted before its push
    /// (a runner stopping, or a merge arriving while the push is in flight)
    /// leaves the gate shut: the row is already blocking when the store lock
    /// is released, so the next barrier owes the push before any merge.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_drain_interrupted_before_its_push_still_blocks_the_merge() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_drain_interrupted_before_its_push: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        create_bookmark(&fx, "later", &fx.base);
        let unreachable = fx.repository.join("no-such-origin.git");
        git(
            &fx.repository,
            &["remote", "add", "origin", &unreachable.to_string_lossy()],
        );

        // Landed under the lock, and never settled.
        let drained = drain(&orch, &fx, "later").await;
        assert!(held::any_landed(&drained), "{drained:?}");
        drop(drained);
        assert_eq!(held_status(&orch, "attempt-3231").await.0, "unpublished");

        held::pr_commit_barrier(&orch, "project", "later")
            .await
            .refuse_merge()
            .expect_err("the push is still owed");
    }
    /// A held commit the branch already carries (a landing whose row was never
    /// updated, say) still owes its push. Clearing it on local content equality
    /// alone would let a merge ship the remote head without it.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_held_commit_already_on_the_branch_still_owes_its_push() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_held_commit_already_on_the_branch: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        // The branch already carries the held content: landed through the
        // sanctioned barrier, as a drain that never got to settle its row would
        // have landed it.
        create_bookmark(&fx, "later", &fx.base);
        crate::jj::publish_logical_head_exported(
            &fx.jj,
            fx.store(),
            "later",
            &fx.base,
            crate::jj::ProposedPublication::DeltaCommit(fx.delta.delta_commit.clone().into()),
            None,
            cairn_vcs::PublicationMode::Child {
                description: "the batch".into(),
            },
        )
        .await
        .unwrap();
        let unreachable = fx.repository.join("no-such-origin.git");
        git(
            &fx.repository,
            &["remote", "add", "origin", &unreachable.to_string_lossy()],
        );

        let drained = drain(&orch, &fx, "later").await;
        assert!(
            !held::any_landed(&drained),
            "nothing moved the branch: {drained:?}"
        );
        assert_eq!(held_status(&orch, "attempt-3231").await.0, "unpublished");
        let notes =
            held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
        assert_eq!(
            held_status(&orch, "attempt-3231").await.0,
            "unpublished",
            "the failed push leaves it owed: {notes:?}"
        );
        assert!(held::pr_commit_barrier(&orch, "project", "later")
            .await
            .refuse_merge()
            .is_err());
    }
    /// The merge gate's other half. A held commit that lands here but whose
    /// push fails is not on the pull request, so a merge would ship the old
    /// remote head without it. It stays merge-blocking across barriers until a
    /// push carries it.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_held_commit_that_lands_but_cannot_be_pushed_keeps_blocking_the_merge() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_held_commit_that_lands_but_cannot_be_pushed: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        create_bookmark(&fx, "later", &fx.base);
        let unreachable = fx.repository.join("no-such-origin.git");
        git(
            &fx.repository,
            &["remote", "add", "origin", &unreachable.to_string_lossy()],
        );

        let barrier = held::pr_commit_barrier(&orch, "project", "later").await;

        assert_eq!(
            fx.blob(&bookmark_at(&fx, "later"), "mine.rs"),
            "the batch's work",
            "the held commit landed here"
        );
        barrier.refuse_merge().expect_err("the remote lacks it");
        assert_eq!(held_status(&orch, "attempt-3231").await.0, "unpublished");
        assert!(
            held::pr_commit_barrier(&orch, "project", "later")
                .await
                .refuse_merge()
                .is_err(),
            "a later barrier still knows the remote lacks it"
        );

        let origin = tempfile::tempdir().unwrap();
        git(origin.path(), &["init", "-b", "main", "-q", "--bare"]);
        git(
            &fx.repository,
            &[
                "remote",
                "set-url",
                "origin",
                &origin.path().to_string_lossy(),
            ],
        );
        let barrier = held::pr_commit_barrier(&orch, "project", "later").await;
        barrier
            .refuse_merge()
            .expect("once a push carries it, the merge may proceed");
        assert_eq!(held_status(&orch, "attempt-3231").await.0, "landed");
    }
    /// An owed push is discharged by the next landing on the branch whose
    /// push succeeds, not only by a PR artifact action: that push carries the
    /// branch's whole head. Left owed, the row reads as queued work nothing
    /// will publish (cairn/8356).
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_ordinary_landing_whose_push_succeeds_settles_an_unpublished_held_row() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping an_ordinary_landing_settles_an_unpublished_row: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        create_bookmark(&fx, "later", &fx.base);
        let unreachable = fx.repository.join("no-such-origin.git");
        git(
            &fx.repository,
            &["remote", "add", "origin", &unreachable.to_string_lossy()],
        );
        let drained = drain(&orch, &fx, "later").await;
        let notes =
            held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
        assert_eq!(
            held_status(&orch, "attempt-3231").await.0,
            "unpublished",
            "the refused push leaves it owed: {notes:?}"
        );

        let origin = tempfile::tempdir().unwrap();
        git(origin.path(), &["init", "-b", "main", "-q", "--bare"]);
        git(
            &fx.repository,
            &[
                "remote",
                "set-url",
                "origin",
                &origin.path().to_string_lossy(),
            ],
        );
        // The rung every landing climbs after its logical-head transaction.
        let head = bookmark_at(&fx, "later");
        let report = climb_landing_rungs(
            &orch,
            &LandingRungs {
                project_id: "project",
                store_dir: fx.store(),
                branch: "later",
                routed: None,
                admission: crate::orchestrator::BatchAdmission::None,
            },
            &head,
            Ok(()),
        )
        .await;
        report.published.expect("the push succeeds");
        assert_eq!(
            held_status(&orch, "attempt-3231").await.0,
            "landed",
            "the successful push settled it"
        );
        assert!(held::blocking_rows(&orch.db.local, "project", "later")
            .await
            .unwrap()
            .is_empty());
    }
    /// A base that advances between preparation and the lock is caught by
    /// revalidation: the branch is prepared again onto the new base and the
    /// sealed delta is planned again onto that preparation, so what lands
    /// carries the base it was prepared on rather than a head-only integration
    /// onto a base nothing prepared.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_base_that_advances_after_preparation_is_caught_and_prepared_again() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_base_that_advances_after_preparation: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
                .await
                .expect("the delta prepares");
        assert_eq!(
            prepared
                .coordinate
                .as_ref()
                .map(|coordinate| coordinate.prepared.base_commit.as_str())
                .ok(),
            Some(fx.base.as_str())
        );

        let upstream = advance_base(&fx, "upstream.rs");

        let (_, landed) = delta_barrier(
            &orch,
            Some(fx.store()),
            "slot publication test",
            false,
            own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
        )
        .await;
        let SlotPublicationOutcome::Published {
            landed,
            integration,
            ..
        } = landed
            .expect("the delta lands on the new preparation")
            .outcome
        else {
            panic!("expected a publication");
        };
        let integration = integration.expect("planned again onto the new prepared head");
        assert_ne!(integration.head, fx.base);
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            integration.head
        );
        assert!(
            is_ancestor(&fx, &upstream, &landed.head),
            "the published head carries the advanced base"
        );
        assert_eq!(fx.bookmark(), landed.head);
        assert_eq!(fx.blob(&landed.head, "upstream.rs"), "from main");
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
    }
    async fn row_count(orch: &Orchestrator, table: &str) -> i64 {
        orch.db
            .local
            .query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                row.i64(0)
            })
            .await
            .unwrap()
    }
    /// Branch advance is lazy: publishing a run's delta onto a branch that
    /// other live branches were cut from moves that branch alone. Its dormant
    /// children keep their tips, and nothing is queued, messaged or woken on
    /// their behalf; each catches up only when its own owner next publishes.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_run_publication_leaves_the_branches_cut_from_it_dormant() {
        const CHILDREN: usize = 4;
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_run_publication_leaves_the_branches_cut_from_it_dormant: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let children: Vec<String> = (0..CHILDREN).map(|n| format!("child-{n}")).collect();
        for child in &children {
            create_bookmark(&fx, child, &fx.base);
            orch.db
                .local
                .execute_script(format!(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
                       VALUES ('job-{child}', 'exec-1', 'node', 'issue-1', 'project', 'running', '{child}', 'feature', 1, 1);"
                ))
                .await
                .unwrap();
        }
        let watched = [
            "messages",
            "attention_pushes",
            "jj_reconcile_intents",
            "jj_reconcile_items",
        ];
        let mut before = Vec::new();
        for table in watched {
            before.push(row_count(&orch, table).await);
        }

        let SlotPublicationOutcome::Published { landed, .. } = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &fx.request,
            &fx.delta,
            "the batch",
            None,
            None,
        )
        .await
        .expect("the batch publishes")
        .outcome
        else {
            panic!("expected a publication");
        };
        assert_eq!(fx.bookmark(), landed.head, "the published branch moved");

        for child in &children {
            assert_eq!(
                bookmark_at(&fx, child),
                fx.base,
                "`{child}` was not replayed onto its base's new head"
            );
        }
        for (table, before) in watched.into_iter().zip(before) {
            assert_eq!(
                row_count(&orch, table).await,
                before,
                "publishing one branch wrote nothing to `{table}` for its dormant children"
            );
        }
    }
    /// An installed delta whose barrier cannot take the store lock is held
    /// under its ref with its upload spent: the store has it, so it is never
    /// reported as having missed the store.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_barrier_without_its_lock_holds_the_installed_delta_and_spends_its_upload() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_barrier_without_its_lock: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let staging = tempfile::tempdir().unwrap();
        stage_managed_upload(&orch, &mut fx, staging.path());
        let prepared =
            prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
                .await
                .expect("the managed delta installs");
        assert!(prepared.coordinate.is_ok());

        let (_, landed) = delta_barrier(
            &orch,
            None,
            "slot publication test",
            false,
            own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
        )
        .await;
        let (consume_receipt, held) = match landed {
            Err(SlotPublicationError::Held {
                consume_receipt,
                held,
            }) => (consume_receipt, *held),
            other => panic!("expected the delta to be held, got {other:?}"),
        };
        assert!(
            consume_receipt,
            "the upload was installed, so the caller spends it"
        );
        assert_eq!(
            git_stdout(
                &fx.repository,
                &["rev-parse", &held.reference.clone().expect("ref-protected")]
            ),
            fx.delta.delta_commit
        );
        assert_eq!(held_status(&orch, "attempt-3231").await, ("held".into(), 1));
        assert_eq!(fx.bookmark(), fx.base);
    }
    /// A commit barrier drains held deltas ahead of the batch's own: both held
    /// deltas land oldest first, each on the head the one before it left, and
    /// the own delta, planned on the prepared head, is planned again onto the
    /// drained head and reported as integrated.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_barrier_lands_held_deltas_in_order_before_its_own() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_barrier_lands_held_deltas_in_order: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        let (next_request, next_delta) = absorbing_delta(&fx, &[("other.rs", "next\n")]);
        let next = publish_visible_slot_delta(
            &orch,
            &fx.target,
            &next_request,
            &next_delta,
            "the next batch",
            None,
            None,
        )
        .await;
        assert!(
            matches!(next, Err(SlotPublicationError::Held { .. })),
            "{next:?}"
        );
        create_bookmark(&fx, "later", &fx.base);

        let own_commit = side_commit(&fx, &fx.base, &[("third.rs", "own\n")]);
        let own_request = CellRequest {
            attempt_id: "attempt-own".into(),
            request_id: "request-own".into(),
            ..fx.request.clone()
        };
        let own = crate::fleet::MutationDelta {
            base_commit: fx.base.clone(),
            delta_commit: own_commit,
            upload_receipt: None,
        };
        let prepared =
            prepare_slot_publication(&orch, &fx.target, &own_request, &own, "own batch", None)
                .await
                .expect("the own delta prepares");
        assert_eq!(
            prepared.plan.as_ref().map(|plan| plan.head.as_str()),
            Some(fx.base.as_str()),
            "planned on the prepared head, before anything drained"
        );

        let (drained, landed) = delta_barrier(
            &orch,
            Some(fx.store()),
            "slot publication test",
            true,
            own_delta(&fx, &own_request, &own, "own batch", prepared),
        )
        .await;
        assert_eq!(
            drained
                .iter()
                .filter(|entry| matches!(entry, held::Drained::Landed(_)))
                .count(),
            2,
            "{drained:?}"
        );
        held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
        let first = landed_head(&orch, "attempt-3231").await;
        let second = landed_head(&orch, "attempt-next").await;
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{first}^")]),
            fx.base
        );
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{second}^")]),
            first
        );

        let SlotPublicationOutcome::Published {
            landed,
            integration,
            ..
        } = landed.expect("the own delta lands after the drain").outcome
        else {
            panic!("expected a publication");
        };
        assert_eq!(
            integration.expect("re-planned onto the drained head").head,
            second
        );
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            second
        );
        assert_eq!(bookmark_at(&fx, "later"), landed.head);
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
        assert_eq!(fx.blob(&landed.head, "other.rs"), "next");
        assert_eq!(fx.blob(&landed.head, "third.rs"), "own");
    }
    /// A held delta D1 that a sibling's write drains, and the write's own
    /// commit rewriting D1's line, all before the batch built on D1 (whose
    /// delta also sets `files`) publishes. `settle` climbs the drain's
    /// remaining rungs (`landed`); without it the row stays `unpublished`.
    /// Returns the write's head and the batch's publication.
    async fn publish_over_a_rewritten_carried_parent(
        fx: &mut Straddle,
        orch: &Orchestrator,
        files: &[(&str, &str)],
        settle: bool,
    ) -> (String, Result<SlotPublication, SlotPublicationError>) {
        hold(orch, fx, "later").await;
        create_bookmark(fx, "later", &fx.base);
        let drained = drain(orch, fx, "later").await;
        assert!(held::any_landed(&drained), "{drained:?}");
        if settle {
            held::settle_drained(orch, drained, crate::orchestrator::BatchAdmission::None).await;
        }
        let drained_head = bookmark_at(fx, "later");
        let rewrite = side_commit(fx, &drained_head, &[("mine.rs", "the sibling's rewrite\n")]);
        let written = crate::jj::publish_logical_head_exported(
            &fx.jj,
            fx.store(),
            "later",
            &drained_head,
            crate::jj::ProposedPublication::DeltaCommit(rewrite.into()),
            None,
            cairn_vcs::PublicationMode::Child {
                description: "a sibling writes".into(),
            },
        )
        .await
        .unwrap()
        .landed
        .head;
        let (request, delta) = absorbing_delta(fx, files);
        let publication = publish_visible_slot_delta(
            orch,
            &fx.target,
            &request,
            &delta,
            "the next batch",
            None,
            None,
        )
        .await;
        (written, publication)
    }
    /// The carried parent a drain landed is still the merge base after a
    /// sibling's write rewrote its line: the batch built on it contributes only
    /// its own file, and the write's rewrite stands. Falling back to the routed
    /// base would have read the batch as re-applying the parent's line, and
    /// stranded it over a conflict it never made.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_carried_parent_a_write_rewrote_after_its_drain_is_still_the_merge_base() {
        for settle in [false, true] {
            let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
                eprintln!("skipping a_carried_parent_a_write_rewrote: jj not resolvable");
                return;
            };
            let orch = orchestrator(&fx).await;
            let (written, publication) = publish_over_a_rewritten_carried_parent(
                &mut fx,
                &orch,
                &[("other.rs", "next\n")],
                settle,
            )
            .await;
            let SlotPublicationOutcome::Published { landed, .. } = publication
                .unwrap_or_else(|error| panic!("settle={settle}: lands clean: {error:?}"))
                .outcome
            else {
                panic!("settle={settle}: expected a publication");
            };
            assert_eq!(
                git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
                written,
                "settle={settle}"
            );
            assert_eq!(fx.blob(&landed.head, "mine.rs"), "the sibling's rewrite");
            assert_eq!(fx.blob(&landed.head, "other.rs"), "next");
        }
    }
    /// The same shape where the batch reverted the parent's line: that is a
    /// real conflict with the write's rewrite, so the batch is stranded and
    /// says so, never silently dropping either side.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_batch_reverting_a_carried_parent_a_write_rewrote_is_stranded() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_batch_reverting_a_carried_parent: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let (written, publication) =
            publish_over_a_rewritten_carried_parent(&mut fx, &orch, &[("mine.rs", "base\n")], true)
                .await;
        let Err(SlotPublicationError::Straddled(text)) = publication else {
            panic!("expected the revert to strand: {publication:?}");
        };
        assert!(text.contains("mine.rs"), "{text}");
        assert_eq!(
            bookmark_at(&fx, "later"),
            written,
            "the write's rewrite stands"
        );
    }
    async fn set_held_path(orch: &Orchestrator, attempt_id: &str, column: &str, path: &Path) {
        orch.db
            .local
            .execute(
                format!("UPDATE held_publications SET {column} = ?1 WHERE attempt_id = ?2"),
                (path.to_string_lossy().into_owned(), attempt_id.to_string()),
            )
            .await
            .unwrap();
    }
    /// A held row is republished only into the store and object repository it
    /// was held for. The held-row query selects by project and branch, so a row
    /// recorded against another store, or whose objects live in a repository
    /// other than the one behind this branch's store, is refused before
    /// anything is pinned: it stays held and the branch does not move. An alias
    /// of the same store is the same store.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_held_row_lands_only_in_the_store_and_repository_it_was_held_for() {
        for case in ["alias", "foreign-store", "foreign-repository"] {
            let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
                eprintln!("skipping a_held_row_lands_only_in_its_store: jj not resolvable");
                return;
            };
            let orch = orchestrator(&fx).await;
            hold(&orch, &mut fx, "later").await;
            create_bookmark(&fx, "later", &fx.base);
            let elsewhere = tempfile::tempdir().unwrap();
            match case {
                "alias" => {
                    set_held_path(&orch, "attempt-3231", "store_path", &fx.store().join(".")).await
                }
                "foreign-store" => {
                    set_held_path(&orch, "attempt-3231", "store_path", elsewhere.path()).await
                }
                _ => {
                    git(elsewhere.path(), &["init", "-q", "-b", "main"]);
                    set_held_path(&orch, "attempt-3231", "repository_path", elsewhere.path()).await
                }
            }

            let drained = drain(&orch, &fx, "later").await;

            if case == "alias" {
                assert!(held::any_landed(&drained), "{case}: {drained:?}");
                assert_eq!(
                    fx.blob(&bookmark_at(&fx, "later"), "mine.rs"),
                    "the batch's work"
                );
            } else {
                let [held::Drained::Note(note)] = drained.as_slice() else {
                    panic!("{case}: expected one note, got {drained:?}");
                };
                assert!(
                    note.contains("still could not be published"),
                    "{case}: {note}"
                );
                assert_eq!(
                    held_status(&orch, "attempt-3231").await,
                    ("held".into(), 2),
                    "{case}"
                );
                assert_eq!(bookmark_at(&fx, "later"), fx.base, "{case}: nothing moved");
                assert!(
                    ref_exists(&fx, "refs/cairn/stranded/attempt-3231"),
                    "{case}: the route back stays open"
                );
            }
        }
    }
    /// A drain stops at the first held delta it still cannot publish, here
    /// because its objects are not in the store: the ones before it have landed,
    /// it stays held with its attempt recorded, and every later one stays held
    /// untouched, in order, for the next barrier.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_drain_stops_at_a_held_delta_whose_objects_are_missing() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_drain_stops_at_a_held_delta_whose_objects_are_missing: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        let (next_request, next_delta) = absorbing_delta(&fx, &[("other.rs", "next\n")]);
        let third_request = CellRequest {
            attempt_id: "attempt-third".into(),
            request_id: "request-third".into(),
            ..fx.request.clone()
        };
        let third_delta = crate::fleet::MutationDelta {
            base_commit: fx.base.clone(),
            delta_commit: side_commit(&fx, &fx.base, &[("third.rs", "third\n")]),
            upload_receipt: None,
        };
        for (request, delta, message) in [
            (&next_request, &next_delta, "the next batch"),
            (&third_request, &third_delta, "the third batch"),
        ] {
            let held =
                publish_visible_slot_delta(&orch, &fx.target, request, delta, message, None, None)
                    .await;
            assert!(
                matches!(held, Err(SlotPublicationError::Held { .. })),
                "{held:?}"
            );
        }
        let missing = "0123456789abcdef0123456789abcdef01234567";
        orch.db
            .local
            .execute_script(format!(
                "UPDATE held_publications SET created_at = 1 WHERE attempt_id = 'attempt-3231';
                 UPDATE held_publications SET created_at = 2, delta_commit = '{missing}'
                  WHERE attempt_id = 'attempt-next';
                 UPDATE held_publications SET created_at = 3 WHERE attempt_id = 'attempt-third';"
            ))
            .await
            .unwrap();
        create_bookmark(&fx, "later", &fx.base);

        let drained = drain(&orch, &fx, "later").await;

        let [held::Drained::Landed(_), held::Drained::Note(note)] = drained.as_slice() else {
            panic!("expected the first to land and the second to stop the drain: {drained:?}");
        };
        assert!(note.contains(missing), "{note}");
        assert_eq!(
            bookmark_at(&fx, "later"),
            landed_head(&orch, "attempt-3231").await,
            "the earlier delta landed"
        );
        assert_eq!(held_status(&orch, "attempt-next").await, ("held".into(), 2));
        assert_eq!(
            held_status(&orch, "attempt-third").await,
            ("held".into(), 1),
            "the later delta is not attempted ahead of the one that failed"
        );
    }
    /// A check fold whose head cannot be read fails closed and finalizes its
    /// upload rather than leaving stale formatting available for later replay.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_unresolvable_check_branch_still_finalizes_its_upload() {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_held_managed_delta: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let staging = tempfile::tempdir().unwrap();
        let receipt = stage_managed_upload(&orch, &mut fx, staging.path());
        let staged_path = orch.object_plane.staged_delta(&receipt).unwrap().path;

        publish_and_seal_slot_delta_within(
            &orch,
            fx.store(),
            &fx.request,
            &fx.delta,
            "later",
            "fix: apply write-check changes",
            None,
            None,
        )
        .await
        .expect_err("a branch that does not exist cannot take the fix");
        assert!(orch.object_plane.staged_delta(&receipt).is_none());
        assert!(!staged_path.exists());
        assert_eq!(fx.bookmark(), fx.head);
        assert!(held::held_rows(&orch.db.local, "project", "later")
            .await
            .unwrap()
            .is_empty());
    }
}

#[cfg(test)]
mod page_call_tests {
    use super::*;

    fn script(program: &str, args: &[&str], stdin: Option<&str>) -> RunSpec {
        RunSpec::Script {
            admission: None,
            program: program.into(),
            args: args.iter().map(|arg| arg.to_string()).collect(),
            timeout: Some(20_000),
            stdin: stdin.map(str::to_string),
        }
    }

    /// Python reaches a page as `python3 -c`, never through uv; bun and shell
    /// pass; nothing else is a page-call program.
    #[test]
    fn a_page_call_runs_python_on_stdin_without_uv_and_nothing_but_its_programs() {
        // Both the uv form and the `python3 -c` fallback become `python3 -`
        // with the program on stdin, so a large submission never rides a
        // single argument.
        for input in [
            script("uv", &["run", "-"], Some("print(1)")),
            script("python3", &["-c", "print(1)"], None),
        ] {
            match page_call_spec(input).unwrap() {
                RunSpec::Script {
                    admission: _,
                    program,
                    args,
                    stdin,
                    timeout,
                } => {
                    assert_eq!(program, "python3");
                    assert_eq!(args, ["-"]);
                    assert_eq!(stdin.as_deref(), Some("print(1)"));
                    assert_eq!(timeout, Some(20_000));
                }
                _ => panic!("a python item stays a script"),
            }
        }
        assert!(page_call_spec(script("bun", &["-e", "1"], None)).is_ok());
        for refused in [
            script("uv", &["run", "script.py"], None),
            script("matlab", &["-batch", "1"], None),
            script("node", &["-e", "1"], None),
        ] {
            assert!(page_call_spec(refused).is_err());
        }
    }

    #[test]
    fn a_page_call_asks_for_both_page_call_edges_and_its_programs() {
        let resolved = vec![
            ("a".to_string(), Ok(script("python3", &["-c", "1"], None))),
            (
                "b".to_string(),
                Ok(RunSpec::Shell {
                    admission: None,
                    command: "echo hi".into(),
                    timeout: None,
                    args: Vec::new(),
                }),
            ),
            ("c".to_string(), Ok(script("python3", &["-c", "2"], None))),
            ("d".to_string(), Err("unresolved".to_string())),
        ];
        let selector = page_call_selector(&resolved);
        assert_eq!(selector.page_call_programs, ["python3", "sh"]);
        assert_eq!(selector.name, None);
        let envelope = selector
            .containment
            .expect("a page call names its containment");
        assert!(envelope.is_page_call());
        let edges: Vec<_> = envelope.edges.iter().map(|edge| edge.edge).collect();
        assert_eq!(
            edges,
            [
                cairn_common::executor_protocol::EdgeId::PageCallFilesystemRead,
                cairn_common::executor_protocol::EdgeId::PageCallEgress
            ]
        );
        assert!(envelope.edges.iter().all(|edge| edge.maximum_disposition
            == cairn_common::executor_protocol::MaximumDisposition::Refused));
        envelope
            .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::of(
                cairn_common::executor_protocol::ProcessSandboxMode::PageCall,
            ))
            .expect("the envelope describes the mode it runs under");
        assert!(envelope
            .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::Confined)
            .is_err());
        assert_eq!(envelope.validate(), Ok(()));
    }
}

#[cfg(test)]
mod publication_mode_tests {
    use super::*;

    #[test]
    fn an_unmoved_amend_selects_managed_amend_publication() {
        let (mode, converted) = publication_mode("^", None);
        assert_eq!(mode, cairn_vcs::PublicationMode::Amend);
        assert!(!converted);
    }

    /// The commands the message hands the agent have to work in the state the
    /// agent is actually in, which is either a clean checkout at the moved head
    /// (the ordinary case, once the next batch realigns) or one still carrying
    /// the batch's own edits. Run verbatim against a real repository in both.
    #[test]
    fn the_inspection_commands_work_from_either_state_a_straddle_leaves() {
        for still_dirty in [false, true] {
            let repo = tempfile::tempdir().unwrap();
            let path = std::fs::canonicalize(repo.path()).unwrap();
            crate::jj::tests::git(&path, &["init", "-q", "-b", "main"]);
            crate::jj::tests::git(&path, &["config", "user.email", "p@e.com"]);
            crate::jj::tests::git(&path, &["config", "user.name", "p"]);
            std::fs::write(path.join("shared.rs"), "one\ntwo\nthree\n").unwrap();
            crate::jj::tests::git(&path, &["add", "-A"]);
            crate::jj::tests::git(&path, &["commit", "-q", "-m", "base"]);
            let base = crate::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

            std::fs::write(path.join("shared.rs"), "one\nTHE BRANCH\nthree\n").unwrap();
            crate::jj::tests::git(&path, &["add", "-A"]);
            crate::jj::tests::git(&path, &["commit", "-q", "-m", "a sibling lands"]);
            let head = crate::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

            crate::jj::tests::git(&path, &["checkout", "-q", "--detach", &base]);
            std::fs::write(path.join("shared.rs"), "one\nTHE BATCH\nthree\n").unwrap();
            crate::jj::tests::git(&path, &["add", "-A"]);
            crate::jj::tests::git(&path, &["commit", "-q", "-m", "the batch"]);
            let delta = crate::jj::tests::git_stdout(&path, &["rev-parse", "HEAD"]);

            crate::jj::tests::git(&path, &["checkout", "-q", "--detach", &head]);
            if still_dirty {
                std::fs::write(path.join("shared.rs"), "one\nTHE BATCH\nthree\n").unwrap();
            }

            for command in straddle_inspection_commands(&head, &delta) {
                let output = std::process::Command::new("sh")
                    .args(["-c", &command])
                    .current_dir(&path)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "`{command}` failed (dirty={still_dirty}): {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(
                    String::from_utf8_lossy(&output.stdout).contains("THE BATCH"),
                    "`{command}` did not show the batch's own version (dirty={still_dirty})"
                );
            }
        }
    }
}

fn finalize_delta_receipt(
    orch: &Orchestrator,
    delta: &crate::fleet::MutationDelta,
) -> Result<(), String> {
    let receipt = delta
        .upload_receipt
        .as_ref()
        .ok_or_else(|| "managed delta receipt disappeared before consumption".to_string())?;
    orch.object_plane.consume_staged_delta(receipt)
}

use cairn_common::read::run_failure_summary as failure_summary;
use hygiene::check_cd_commands;
use output::{
    collect_run_data, compose_run_output, failure_envelope, item_statuses, run_budget_for,
    run_envelope, run_envelope_with_data, run_input_refusal, run_structure_bytes, RunOutputBudget,
};
use process::run_one;
pub(crate) use process::READ_ONLY_CHECKOUT_DENIAL;
use resolve::resolve_run_item;
use types::ItemOutcome;
pub(crate) use types::RunSpec;

/// The command label and class a slot-bound batch's `CellRequest` carries.
///
/// The label is the items' headers, the agent's descriptions when it gave them,
/// because the label is what the queue and the desktop show. It is never an
/// executable command line: the executor runs, and classifies its dependency
/// catalog from, the batch's items (`cairn_exec::dependency_catalog_launch`).
/// The class alone is judged from the executable commands, since it is a
/// placement input the label cannot answer.
pub(crate) fn build_slot_command_parts(
    resolved: &[(String, Result<RunSpec, String>)],
) -> (String, cairn_common::executor_protocol::CellCommandClass) {
    let display_command = resolved
        .iter()
        .map(|(header, _)| header.as_str())
        .collect::<Vec<_>>()
        .join(" && ");
    use cairn_common::executor_protocol::{direct_command_text, CellCommandClass};
    // Inline code is classified by its program alone: its body is code, not
    // a command line, so text inside it never names a class. A caller whose
    // code compiles says so with `admission.class`, which only raises.
    let executable_command = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { command, .. }) => Some(command.clone()),
            Ok(RunSpec::Script { program, args, .. }) => Some(direct_command_text(program, args)),
            Ok(
                RunSpec::McpCall(_)
                | RunSpec::ResponseCall { .. }
                | RunSpec::ModelDoor { .. }
                | RunSpec::ReplSend { .. },
            )
            | Err(_) => None,
        })
        .collect::<Vec<_>>()
        .join(" && ");
    let classified = CellCommandClass::classify(if executable_command.is_empty() {
        &display_command
    } else {
        &executable_command
    });
    let command_class = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => {
                admission.and_then(|stated| stated.class)
            }
            _ => None,
        })
        .fold(classified, CellCommandClass::heavier);
    (display_command, command_class)
}

/// The largest kill bound a `run` item may carry. "Too long" has exactly one
/// authority — [`RUN_BATCH_CEILING`] — and this is that ceiling expressed as an
/// item budget, so an item can never be killed by a quieter bound underneath the
/// one the batch already enforces.
const MAX_RUN_ITEM_TIMEOUT_MS: u32 = cairn_common::run_contract::RUN_BATCH_CEILING_MS;

/// The single clamp that turns a requested `timeout` into a real kill bound.
///
/// `None` means "run to completion": the item is bounded only by the batch
/// ceiling, which is the same loud guard a never-exiting command already hits.
/// An explicit value is honored up to that ceiling and never converted into
/// anything else.
///
/// Every layer that needs an item's budget routes through here — the executor
/// batch, the host-local item, the REPL send — so the maximum the schema
/// advertises is provably the maximum enforced. Three layers once answered this
/// question independently with two different answers, and the smallest of them
/// discarded a full test suite's output at eleven minutes.
pub(crate) fn clamp_run_item_timeout_ms(requested: Option<u32>) -> u32 {
    requested
        .unwrap_or(MAX_RUN_ITEM_TIMEOUT_MS)
        .min(MAX_RUN_ITEM_TIMEOUT_MS)
}

/// The largest kill bound a host item that cannot suspend may carry: a decide,
/// a REPL send, or an executor action.
///
/// A batch of only these items never suspends ([`HostBatch::may_outlive_grace`]),
/// so the call stays attached to its socket. The host answers within the grace
/// window, so such an item that outlived grace could not deliver its result at
/// all: the transport gives up first and the whole batch is discarded with no
/// output. Capping the bound at grace converts that silent transport death into
/// an ordinary item timeout with a real result block.
///
/// Response and MCP-tool items are host items too, but their batch suspends
/// ([`run_suspendable_host_batch`]) or goes to the background ([`Background`]),
/// so they take the run-item ceiling instead ([`response_item_bound`]).
pub(crate) const MAX_HOST_ITEM_TIMEOUT_MS: u32 =
    cairn_common::run_contract::RUN_GRACE_WINDOW_MS as u32;

/// The ordering between the two item bounds is the whole point, so it is checked
/// at compile time rather than by a test that could be deleted.
const _: () = assert!(MAX_HOST_ITEM_TIMEOUT_MS < MAX_RUN_ITEM_TIMEOUT_MS);

/// The clamp for the kill bound of a host item that cannot suspend. `None` is
/// preserved rather than filled, so a caller with a meaningful default of its
/// own below this bound keeps it; "run to completion" is a promise only a batch
/// that can suspend can keep.
pub(crate) fn clamp_host_item_timeout_ms(requested: Option<u32>) -> Option<u32> {
    requested.map(|ms| ms.min(MAX_HOST_ITEM_TIMEOUT_MS))
}

/// Why a decision made from `run` cannot outlive [`MAX_HOST_ITEM_TIMEOUT_MS`],
/// for the agent whose call just hit it. A `cairn.run` from @cairn/sdk inside a
/// shell or script item lands on this same host path, so it is named too;
/// otherwise it reads as the way around the cap.
///
/// Decide keeps the cap on purpose: it is single-pass, bounded by its own
/// per-request and probe timeouts, and a decision that needs minutes is the
/// wrong verb rather than a reason to suspend.
pub(crate) const HOST_ITEM_CAP_WHY: &str = "Decide and embed items run on the host and cannot suspend past it, and a `cairn.run` call from @cairn/sdk inside a shell or script item is held to the same cap, so there is no longer route to retry through.";

/// The bound a decide item runs under: its own ask when that fits under the
/// host-item cap, the cap otherwise. The ask is carried along so a timeout can
/// say which of the two decided it.
pub(crate) fn host_item_bound(requested: Option<u32>) -> crate::responses::InvocationBound {
    let limit = clamp_host_item_timeout_ms(requested).unwrap_or(MAX_HOST_ITEM_TIMEOUT_MS);
    let duration = |ms: u32| std::time::Duration::from_millis(u64::from(ms));
    crate::responses::InvocationBound {
        limit: duration(limit),
        cap: (requested != Some(limit)).then(|| crate::responses::BoundCap {
            name: "host-item cap",
            requested: requested.map(duration),
            why: HOST_ITEM_CAP_WHY,
        }),
    }
}

/// Why a response or MCP-tool item cannot outlive the run-item ceiling.
pub(crate) const RUN_ITEM_CEILING_WHY: &str = "A response or MCP-tool item suspends with its batch and runs to its own bound, up to the 6-hour ceiling on a single `run` batch, which no item outlives.";

/// The bound a response or MCP-tool item runs under: its own ask up to the
/// run-item ceiling, and the ceiling when it asked for nothing (a response
/// definition's own timeout still governs each provider request). Either can
/// reach the ceiling because its batch suspends ([`run_suspendable_host_batch`])
/// or goes to the background ([`Background`]), so no call is killed for want
/// of a declared bound.
pub(crate) fn response_item_bound(requested: Option<u32>) -> crate::responses::InvocationBound {
    let limit = clamp_run_item_timeout_ms(requested);
    let duration = |ms: u32| std::time::Duration::from_millis(u64::from(ms));
    crate::responses::InvocationBound {
        limit: duration(limit),
        cap: (requested != Some(limit)).then(|| crate::responses::BoundCap {
            name: "run-item ceiling",
            requested: requested.map(duration),
            why: RUN_ITEM_CEILING_WHY,
        }),
    }
}

/// Why an item that could otherwise suspend ended at the host-item window: the
/// call had nothing to park on, so its answer had to arrive while the
/// transport above it was still waiting.
pub(crate) const UNPARKED_HOST_BATCH_WHY: &str = "This call had no `run` tool call of its own to suspend on, so it had to answer inside the window its transport waits for. A `cairn.run` from @cairn/sdk inside a shell or script item is the usual case; two byte-identical `run` calls issued together are the other. Make the call as a top-level `run` item to let it run to its declared timeout.";

/// What a response item journals, and an MCP-tool item reports, when the run
/// that called it was stopped.
pub(crate) const RUN_STOPPED_REASON: &str = "the run that called it was stopped before it answered";

/// What a response item journals, and an MCP-tool item reports, when the `run`
/// call carrying it was dropped before it could suspend (the transport went
/// away).
const CALL_ABANDONED_REASON: &str =
    "the `run` call that issued it was abandoned before it answered";

/// How often a suspended host batch looks for the stop that cancels it. A stop
/// marks the suspension row and nothing else, and only this batch's own task
/// can end its response and MCP-tool items, so it has to look.
const HOST_BATCH_STOP_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// What this batch may legally take: sequential items run one after another,
/// parallel items overlap, and the whole is bounded by the ceiling.
/// `CellRequest.timeout_ms` is the request's own bound, so it must say this
/// rather than a fleet default that no item in the batch is held to.
fn batch_execution_budget_ms(
    resolved: &[(String, Result<RunSpec, String>)],
    sequential: bool,
) -> u32 {
    let budgets: Vec<u32> = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) => {
                Some(clamp_run_item_timeout_ms(*timeout))
            }
            _ => None,
        })
        .collect();
    if budgets.is_empty() {
        return MAX_RUN_ITEM_TIMEOUT_MS;
    }
    let budget = if sequential {
        budgets
            .into_iter()
            .fold(0u32, |total, ms| total.saturating_add(ms))
    } else {
        budgets.into_iter().max().unwrap_or(MAX_RUN_ITEM_TIMEOUT_MS)
    };
    budget.min(MAX_RUN_ITEM_TIMEOUT_MS)
}

/// The batch's items as [`cairn_common::run_contract::declared_need`] sees
/// them, read from the payload rather than from the resolved items, since
/// [`apply_run_item_timeouts`] fills in the clamp and an omitted bound becomes
/// indistinguishable from a declared six hours.
fn declared_items(
    payload: &RunPayload,
) -> impl Iterator<Item = cairn_common::run_contract::DeclaredItem> + '_ {
    payload
        .commands
        .iter()
        .map(|item| cairn_common::run_contract::DeclaredItem {
            timeout_ms: item.timeout.map(u64::from),
            host_clamped: cairn_common::run_contract::is_host_clamped_item(
                item.repl.is_some(),
                item.target.as_deref(),
            ),
        })
}

/// The batch ceiling as an instant: past it, nothing about this batch is wanted.
///
/// The authority that already cancels a batch which never ends, so no horizon
/// derived for the batch ever reaches past it.
fn batch_ceiling_horizon_unix_ms() -> u64 {
    crate::fleet::unix_time_ms().saturating_add(RUN_BATCH_CEILING.as_millis() as u64)
}

/// The instant past which nobody is waiting for room for this batch.
///
/// The one number both sides honour: the executor holds this batch's queue entry
/// until here, and the runner waits for it until here. It is the batch's own
/// declared bound when it made one, and the batch ceiling otherwise.
///
/// A declared bound counts from when the batch starts waiting for room, which
/// is after its job's execution home is in hand, never from when the call
/// arrived. Provisioning the home is not waiting for a busy machine: an idle
/// host can take seconds to stand one up, and charging that to a batch whose
/// items declared one second would refuse the batch with no contention
/// anywhere.
///
/// Computed once per batch and never refreshed. A refreshed horizon measures
/// the attempt rather than the batch, which is exactly how a twenty-second queue
/// budget came to stand in for an agent's real patience.
fn room_wait_horizon_unix_ms(
    budget: Option<std::time::Duration>,
    ceiling_horizon_unix_ms: u64,
) -> u64 {
    match budget {
        Some(budget) => crate::fleet::unix_time_ms()
            .saturating_add(budget.as_millis() as u64)
            .min(ceiling_horizon_unix_ms),
        None => ceiling_horizon_unix_ms,
    }
}

/// Settle every process item's kill bound once, before the dispatch seam, so no
/// layer below has to re-derive it.
///
/// Response, decide, and MCP-tool items keep the caller's ask instead: when one
/// times out, its failure has to say what was asked as well as what was
/// enforced, and [`response_item_bound`] and [`host_item_bound`] derive both
/// where the item runs.
fn apply_run_item_timeouts(resolved: &mut [(String, Result<RunSpec, String>)]) {
    for (_, spec) in resolved {
        if let Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) = spec {
            *timeout = Some(clamp_run_item_timeout_ms(*timeout));
        }
    }
}

#[derive(Clone)]
pub(crate) struct ResolvedRunBatch {
    pub request: McpCallbackRequest,
    pub run_context: Option<crate::mcp::handlers::RunContext>,
    pub resolved: Vec<(String, Result<RunSpec, String>)>,
    pub tool_use_id: String,
    pub stop_on_error: bool,
    pub originally_sequential: bool,
    /// The job's execution home, when this batch is an agent job's. The batch
    /// then runs as processes inside that lease rather than in a cell of its
    /// own, which is what puts it in the same place as the job's terminals.
    pub execution_residency: Option<cairn_common::executor_protocol::ResidencyFence>,
    /// The node scratch this batch's `$TMPDIR` is, wherever it lands.
    pub node_scratch: Option<cairn_common::executor_protocol::NodeScratchGrant>,
    /// The widening of the standing grants this batch cites, if any.
    pub grant_widening: Option<cairn_common::executor_protocol::GrantWidening>,
}

use crate::fleet::{CellOutcome, CellPriority, CellRequest, MutationPolicy};
use cairn_common::executor_protocol::{ExecutorSelector, RepositoryLocator};

use crate::mcp::handlers::tool_use_correlation::Claim;
use crate::mcp::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use crate::responses::{Interrupter, Interruption, InvocationInterrupt};
use cairn_vcs::PublicationIdentity;
use uuid::Uuid;

/// Aborts a spawned task if dropped before it is awaited to completion.
///
/// A bare `tokio::spawn` handle detaches on drop, so a cancelled handler future
/// would leave parallel `run` items executing with nobody listening. Wrapping
/// each handle here propagates cancellation: dropping the guard aborts the task,
/// which drops the item's future and its kill-on-drop guard, reaping the tree.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Refuse a target under a retired thread surface (`cairn:~/procedures/...`)
/// with the service shape that replaced it, before the skill-script resolver
/// can answer with a true sentence about a resource the caller never named.
async fn refuse_retired_surface_targets(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &RunPayload,
) -> Result<(), String> {
    for raw_target in payload
        .commands
        .iter()
        .filter_map(|item| item.target.as_deref())
    {
        let Ok(target) = crate::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db, request, raw_target,
        )
        .await
        else {
            continue;
        };
        if let Some(refusal) = cairn_uri::parse_uri(&target)
            .as_ref()
            .and_then(cairn_uri::retired_surface)
        {
            return Err(refusal);
        }
    }
    Ok(())
}

/// Handle run tool call - an ordered batch of synchronous shell commands and
/// skill-script invocations. Parallel by default; `sequential` runs in order.
pub async fn handle_run(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    let (mut payload, mut adjustments) =
        match cairn_common::run_grammar::normalize_run_input(&request.payload) {
            Ok(normalized) => normalized,
            Err(error) => return run_input_refusal(error),
        };
    drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
    let mut normalized = request.clone();
    normalized.payload = payload;
    let reply = handle_normalized_run(orch, &normalized, adjustments.clone()).await;
    run_reply_with_adjustments(reply, &adjustments)
}

/// Identify the denied operation against its normalized original call. Do not
/// match command text: two items can run the same command with different settings.
pub(super) fn fenced_item_selection(
    request: &McpCallbackRequest,
    stream_id: Option<&str>,
) -> Option<FencedItemSelection> {
    if request.tool != "run" {
        return None;
    }
    let (mut payload, _) = cairn_common::run_grammar::normalize_run_input(&request.payload).ok()?;
    let items = payload.get_mut("commands")?.as_array_mut()?;
    let count = items.len();
    let index = match stream_id {
        Some(stream_id) => {
            let index = checks::run_item_index(stream_id)?;
            if run_item_stream_id(request.tool_use_id.as_deref()?, index) != stream_id {
                return None;
            }
            index
        }
        None if count == 1 => 0,
        None => return None,
    };
    let item = items.get(index)?.clone();
    let parsed: RunItem = serde_json::from_value(item.clone()).ok()?;
    if [parsed.command, parsed.code, parsed.target]
        .iter()
        .filter(|source| source.is_some())
        .count()
        != 1
    {
        return None;
    }
    *items = vec![item];
    // Publication belongs to the original batch. A single item cannot satisfy
    // a commit request that covered siblings as well.
    let withheld_commit = if count > 1 {
        let call = payload.as_object_mut()?;
        call.remove("conflict_markers_reason");
        call.remove("commit_msg")
            .is_some_and(|value| !value.is_null())
    } else {
        false
    };
    let mut request = request.clone();
    request.payload = payload;
    Some(FencedItemSelection {
        request,
        index,
        count,
        withheld_commit,
    })
}

pub(super) struct FencedItemSelection {
    pub(super) request: McpCallbackRequest,
    index: usize,
    count: usize,
    withheld_commit: bool,
}

impl FencedItemSelection {
    pub(super) fn partial_note(&self) -> Option<String> {
        (self.count > 1).then(|| {
            let item = self.index + 1;
            let count = self.count;
            let publication = if self.withheld_commit {
                " The original batch's requested commit is not published by this replay."
            } else {
                ""
            };
            format!(
                "Approval of a parked run reruns only item {item} of {count}. Other items may already have run and will not be rerun.{publication}"
            )
        })
    }
}

#[cfg(test)]
#[test]
fn a_fenced_replay_selects_by_stream_not_command_and_withholds_batch_publication() {
    let first = serde_json::json!({"command": "same", "timeout": 1});
    let denied = serde_json::json!({"command": "same", "timeout": 2});
    let last = serde_json::json!({"command": "other"});
    let mut original = McpCallbackRequest {
        tool: "run".into(),
        tool_use_id: Some("call:one".into()),
        payload: serde_json::json!({
            "commands": [first, denied, last],
            "executor": {"name": "fixed"},
            "sequential": true,
            "commit_msg": "publish both",
            "conflict_markers_reason": "fixture",
        }),
        ..Default::default()
    };
    let selected = fenced_item_selection(&original, Some("call:one:1")).unwrap();
    assert_eq!(selected.request.tool_use_id, original.tool_use_id);
    assert_eq!(
        selected.request.payload,
        serde_json::json!({
            "commands": [denied],
            "executor": {"name": "fixed"},
            "sequential": true,
        })
    );
    assert!(selected.withheld_commit);
    assert_eq!(original.payload["commands"].as_array().unwrap().len(), 3);

    for stream in [
        None,
        Some("other:1"),
        Some("call:one:01"),
        Some("call:one:3"),
        Some("call:one:check-1"),
    ] {
        assert!(
            fenced_item_selection(&original, stream).is_none(),
            "{stream:?}"
        );
    }
    original.payload["commands"] = serde_json::json!([denied]);
    let legacy = fenced_item_selection(&original, None).unwrap();
    assert_eq!(legacy.request.payload, original.payload);
    original.payload["commands"] = serde_json::json!([{}]);
    assert!(fenced_item_selection(&original, None).is_none());
}

/// A stated `admission.class` only ever raises what an item's command
/// classifies as (cairn/8888), so one at or below it states nothing: it is
/// taken off the item, with the admission when nothing else is stated, and
/// named in an `Adjusted:` line. Judged here rather than in the shared run
/// grammar because classifying a command is the executor wire's behaviour,
/// which that grammar does not name.
fn drop_classes_that_do_not_raise(
    payload: &mut serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    use cairn_common::executor_protocol::CellCommandClass;
    let Some(items) = payload
        .get_mut("commands")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    for (index, item) in items.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        let Some(command) = item
            .get("command")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        let Some(admission) = item
            .get_mut("admission")
            .and_then(serde_json::Value::as_object_mut)
        else {
            continue;
        };
        let Some(stated) = admission
            .get("class")
            .and_then(serde_json::Value::as_str)
            .and_then(CellCommandClass::from_wire_name)
        else {
            continue;
        };
        let classified = CellCommandClass::classify(&command);
        if stated.rank() > classified.rank() {
            continue;
        }
        admission.remove("class");
        adjustments.push(cairn_common::adjustment::Adjustment::new(
            format!("commands[{index}].admission.class"),
            format!("`{}`", stated.as_str()),
            format!(
                "no class (the command classifies as {})",
                classified.as_str()
            ),
            "a stated class only raises what the command classifies as",
        ));
        if admission.is_empty() {
            item.remove("admission");
        }
    }
}

/// Decorate only the actual reply, after every early and routed return. Notes
/// follow the output so existing image byte anchors and failure openings stay
/// valid; no downstream execution path has to remember to carry them.
fn run_reply_with_adjustments(
    reply: String,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    if adjustments.is_empty() {
        return reply;
    }
    match serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply) {
        Ok(mut envelope) => {
            // A wait's hand-off may carry a detail sentence after its marker;
            // its resumed result carries these adjustments instead.
            if envelope.text == RUN_BATCH_SUSPENDED_MARKER
                || envelope.text == RUN_ITEM_SUSPENDED_MARKER
                || envelope
                    .text
                    .starts_with(crate::mcp::handlers::owned_wait::WAIT_SUSPENDED_MARKER)
            {
                return reply;
            }
            envelope.text = cairn_common::adjustment::with_summary(envelope.text, adjustments);
            serde_json::to_string(&envelope).expect("run envelope serializes")
        }
        Err(_) => cairn_common::adjustment::with_summary(reply, adjustments),
    }
}

async fn handle_normalized_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    adjustments: Vec<cairn_common::adjustment::Adjustment>,
) -> String {
    let arrival = tokio::time::Instant::now();
    let payload: RunPayload = match super::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return run_input_refusal(error),
    };

    if payload.commands.is_empty() {
        return run_input_refusal(
            "Invalid payload: `commands` must contain at least one item".to_string(),
        );
    }

    if let Err(error) = refuse_retired_surface_targets(orch, request, &payload).await {
        return run_envelope(error, Vec::new());
    }

    let commit_present = payload.commit_msg.is_some();

    // A project service never commits, and runs against the base tip: its
    // batches are verdict-only, so tracked writes are discarded. The dispatch
    // gate already refuses a commit; this is the batch's own guarantee. Which
    // tree the batch runs on waits for its items: only a tree-bound batch has
    // one ([`BatchCoordinate::decide`]).
    // A page's call runs only as a page-call batch: placed on a machine that
    // proved the page-call policy, against no checkout. Decided here, from the
    // run's delegation, never from anything the payload says.
    let (service_branch, page_call) = match orch.project_services.runs.for_request(request) {
        Some(service) => {
            if commit_present {
                return run_input_refusal(format!(
                    "service `{}` cannot commit: a service's run batches are verdict-only",
                    service.service
                ));
            }
            let page_call = service.is_page_call();
            (Some(service.default_branch), page_call)
        }
        None => (None, false),
    };

    // A thread writes no tracked files, and a thread runs ON the base branch: a
    // seal from this batch publishes to the project's default branch with no PR
    // behind it. Asked FIRST, ahead of every branch below that can act — the
    // waitFor arm's host control flow and, critically, the workflow arm, which
    // starts a workflow node and durably suspends the caller. A refusal placed
    // after item-specific dispatch is not fail-closed, however early it looks in
    // the executing path. Only a batch that actually carries a `commit_msg` pays
    // the lookup, and the gate itself is the one the `write` verb takes, so the
    // two commit-capable verbs answer to a single predicate.
    if commit_present {
        if let Some(refusal) = super::run_context::commit_posture_refusal(&orch.db, request).await {
            return run_envelope(refusal, Vec::new());
        }
    }

    if let Some(item) = payload.commands.iter().find(|item| item.wait_for.is_some()) {
        if payload.commands.len() != 1 {
            return run_envelope(
                "A waitFor item must be the only item in its run batch (it suspends the caller)."
                    .to_string(),
                Vec::new(),
            );
        }
        if payload.branch.is_some() || payload.commit_msg.is_some() {
            return run_envelope("A waitFor run cannot use branch or commit_msg; it is host control flow and does not execute in a worktree.".to_string(), Vec::new());
        }
        if payload.sequential.is_some() || payload.stop_on_error.is_some() {
            return run_envelope("A waitFor run cannot use sequential or stop_on_error; the batch contains exactly one control-flow item.".to_string(), Vec::new());
        }
        if item.command.is_some()
            || item.target.is_some()
            || item.code.is_some()
            || item.repl.is_some()
            || item.payload.is_some()
            || item.interpreter.is_some()
            || item.timeout.is_some()
            || item.background.is_some()
        {
            return run_envelope("A waitFor item cannot include command, target, code, repl, payload, interpreter, timeout, or background.".to_string(), Vec::new());
        }
        return run_envelope(
            crate::mcp::handlers::owned_wait::handle_owned_wait(
                orch,
                request,
                item.wait_for.as_ref().expect("checked waitFor"),
                &adjustments,
            )
            .await,
            Vec::new(),
        );
    }

    // A run item targeting a workflow URI is a DELEGATION, not a subprocess: it
    // starts a workflow node under the caller and durably suspends the caller
    // (reusing the call-packet suspend/resume tail), off the 600s run-item path.
    // It must be the sole item in its batch, since it suspends the whole call.
    if let Some((project, workflow_id)) =
        crate::mcp::handlers::workflows::detect_workflow_target(&payload.commands)
    {
        if payload.commands.len() != 1 {
            return run_envelope(
                "A workflow run target must be the only item in its batch (it suspends the caller)."
                    .to_string(),
                Vec::new(),
            );
        }
        let result = crate::mcp::handlers::workflows::invoke_workflow(
            orch,
            request,
            project,
            workflow_id,
            &payload.commands[0],
        )
        .await;
        return run_envelope(result, Vec::new());
    }

    let correlated = correlate_batch_call(orch, request).await;
    let request = correlated.as_ref().unwrap_or(request);
    let deadlines = CallDeadlines::for_request(arrival, request);
    if let Some(refusal) = reissue_refusal(orch, request).await {
        answer_timeline::set_outcome(AnswerOutcome::Refused);
        return run_envelope(refusal.to_string(), Vec::new());
    }
    // Everything from here touches the store, jj, git, the fleet, or the
    // network, so it runs on the batch's own task, through publication. The
    // call's future only waits for it, and always answers by its deadline.
    let control = BatchControl::new(commit_present);
    control
        .ledger
        .open(
            orch,
            request,
            &control.request_id,
            commit_present,
            control.arrived_ms,
        )
        .await;
    // A service call's batches end with the call: its supervisor stops what
    // is still in flight when the call ends (`project_services::end_run`).
    let held_run = request.run_id.clone().filter(|_| service_branch.is_some());
    if let Some(run_id) = held_run.as_deref() {
        // If the call has already ended, the batch is not held, and nothing
        // else will stop it: cancel it here before it is placed.
        if !orch
            .project_services
            .runs
            .hold_batch(run_id, &control.request_id, control.clone())
        {
            control.interrupt(Interruption::Cancelled("the call ended".into()));
            control.stop(orch);
        }
    }
    let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
    let (task_orch, task_request, task_control) = (orch.clone(), request.clone(), control.clone());
    log::info!(
        "run batch {} starts for run {}",
        control.request_id,
        request.run_id.as_deref().unwrap_or("(none)")
    );
    let live = detached::LiveBatch::claim(&control);
    // Registered before anything is placed, so no result of this batch is
    // acknowledged before its answer has reached where it was going.
    let result_ack = orch.fleet.defer_result_ack(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let envelope = prepare_and_run_batch(
            &task_orch,
            &task_request,
            payload,
            service_branch,
            page_call,
            commit_present,
            &task_control,
            deadlines,
        )
        .await;
        if let Some(run_id) = held_run.as_deref() {
            let text = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&envelope)
                .map_or_else(|_| envelope.clone(), |parsed| parsed.text);
            let refusal = envelope_reports_run_failure(&text).then(|| text.trim().to_string());
            task_orch.project_services.runs.release_batch(
                run_id,
                &task_control.request_id,
                refusal,
            );
        }
        let mut answer = BatchAnswer::from_envelope(envelope);
        // Inline replies are decorated by handle_run. Durable delivery bypasses
        // that wrapper and reads resume_text instead.
        if !answer.item_suspended {
            answer.resume_text =
                cairn_common::adjustment::with_summary(answer.resume_text, &adjustments);
        }
        answer._result_ack = Some(result_ack);
        if let Err(answer) = answer_tx.send(answer) {
            log::warn!(
                "run answer lost; batch {} settled: {}",
                task_control.request_id,
                answer.summary()
            );
        }
    });
    answer_call(orch, request, deadlines, control, answer_rx).await
}

/// A page-call item's spec: a shell command, or code run by `bun` or by
/// `python3 -c`. Python never runs through `uv` for a page: the batch is
/// offline with no dependencies to resolve, and `uv` would add its binary,
/// cache and managed interpreters to what the page-call policy must admit.
fn page_call_spec(spec: RunSpec) -> Result<RunSpec, String> {
    const REFUSAL: &str =
        "a page-call batch runs only shell commands and python, typescript, or javascript code";
    match spec {
        RunSpec::Shell { .. } => Ok(spec),
        RunSpec::Script {
            program,
            args,
            timeout,
            stdin,
            admission,
        } => {
            // Python reaches a page as `python3 -` reading the program on
            // stdin, never `python3 -c <program>` and never `uv`. Stdin keeps
            // the no-uv decision (an offline batch resolves no dependencies,
            // and uv would widen the allow-list) and avoids `MAX_ARG_STRLEN`:
            // the judge's 64K-character limit can exceed Linux's 128 KiB cap
            // on a single argument once encoded.
            let python_code = if program == "uv" && args == ["run", "-"] {
                stdin.clone()
            } else if program == "python3" && args.first().map(String::as_str) == Some("-c") {
                args.get(1).cloned()
            } else if program == "python3" && args == ["-"] {
                stdin.clone()
            } else {
                None
            };
            if let Some(code) = python_code {
                Ok(RunSpec::Script {
                    program: "python3".to_string(),
                    args: vec!["-".to_string()],
                    timeout,
                    stdin: Some(code),
                    admission,
                })
            } else if program == "bun" {
                Ok(RunSpec::Script {
                    program,
                    args,
                    timeout,
                    stdin,
                    admission,
                })
            } else {
                Err(REFUSAL.to_string())
            }
        }
        _ => Err(REFUSAL.to_string()),
    }
}

/// What a page-call batch asks of its machine: both page-call edges measured
/// refused, and a probe that ran every program its items execute.
fn page_call_selector(resolved: &[(String, Result<RunSpec, String>)]) -> ExecutorSelector {
    let mut programs: Vec<String> = Vec::new();
    for (_, spec) in resolved {
        let program = match spec {
            Ok(RunSpec::Shell { .. }) => "sh",
            Ok(RunSpec::Script { program, .. }) => program.as_str(),
            _ => continue,
        };
        if !programs.iter().any(|known| known == program) {
            programs.push(program.to_string());
        }
    }
    ExecutorSelector {
        containment: Some(cairn_common::executor_protocol::WorkloadEnvelope::page_call()),
        page_call_programs: programs,
        ..ExecutorSelector::default()
    }
}

impl crate::project_services::authority::BatchStop for BatchControl {
    fn stop(&self, orch: &Orchestrator) {
        self.interrupt(Interruption::Cancelled("the call ended".into()));
        BatchControl::stop(self, orch);
    }
}

/// Which tree a batch runs against, decided once its items are classified.
#[derive(Debug, PartialEq, Eq)]
struct BatchCoordinate {
    /// The revision a `branch:` run resolves and runs against.
    branch: Option<String>,
    /// Tracked writes are discarded and nothing publishes.
    verdict_only: bool,
    /// The batch resolves its job's own coordinate (the head it may commit
    /// onto). A service job has none: it never commits, and its tree-bound
    /// batches run on the default branch.
    own_coordinate: bool,
}

impl BatchCoordinate {
    /// `explicit` is the caller's `branch`, `service_branch` the default branch
    /// of the service the batch runs for, and `tree_bound` whether the batch
    /// holds shell or script items (inline code included).
    ///
    /// A branch the caller named is refused on a host batch, which holds no
    /// tree. A service's own default is not a request, so it applies only to a
    /// tree-bound batch: an MCP tool or response from a service
    /// runs on the host like anyone's, and is verdict-only all the same.
    fn decide(
        explicit: Option<String>,
        service_branch: Option<String>,
        tree_bound: bool,
    ) -> Result<Self, &'static str> {
        if explicit.is_some() && !tree_bound {
            return Err("The branch option applies only to tree-bound shell or script batches; MCP-tool, response, model, and REPL batches run on the host. Drop `branch` to run this batch there.");
        }
        let service = service_branch.is_some();
        let branch = explicit.or(service_branch.filter(|_| tree_bound));
        Ok(Self {
            verdict_only: branch.is_some() || service,
            own_coordinate: branch.is_none() && !service,
            branch,
        })
    }
}

/// Resolve a provisional placement hint without holding the branch. The grant
/// resolves the execution base again, ordered against branch writers.
pub async fn resolve_provisional_for_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    has_process: bool,
    _deadlines: CallDeadlines,
) -> Result<super::branch::BranchResolution, String> {
    let location = super::branch::resolve_current_for_read(orch, request).await?;
    if super::durable_suspend::run_batch_holds_branch(control.commits, !has_process) {
        control.set_facts(BatchFacts {
            store_lock: Some(location.repository_path.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        control.begin_placement("waiting to be placed".into());
        record_detached(orch, request, control, detached::INLINE_CAPTURE).await?;
    }
    Ok(location)
}

/// Prepare, place, run, and settle one `run` batch, returning its envelope.
/// Runs on the batch's own task ([`handle_run`]).
#[allow(clippy::too_many_arguments)]
async fn prepare_and_run_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    mut payload: RunPayload,
    service_branch: Option<String>,
    page_call: bool,
    commit_present: bool,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
    let cwd = request.cwd.clone();
    let tool_use_id = request
        .tool_use_id
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    // Advisory nudge: if any shell item wraps an interpreter one-liner
    // (`python3 -c`, `bun -e`, a `python <<EOF` heredoc, …), surface a one-line
    // tip pointing at inline `{code, interpreter}`. Computed once here and
    // appended to the composed output below; never affects success/exit status.
    let interpreter_tip = tip::interpreter_tip(&payload.commands);

    // Resolve authenticated agent context once for the whole batch. A supplied
    // run ID is authoritative and must resolve; it never degrades into an ambient
    // cwd-scoped operation. Requests without a run ID are separately typed
    // ambient/user operations.
    let (run_context, run_db) = if request.run_id.is_some() {
        match super::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((context, owning_db)) => (Some(context), Some(owning_db)),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        (None, None)
    };
    if let Some(context) = run_context.as_ref() {
        control.set_owner(detached::BatchOwner {
            job_id: context.job_id.clone(),
            home: super::run_context::lookup_home_uri_routed(&orch.db, request)
                .await
                .ok(),
        });
    }
    let transcript_event_uri = match (
        run_context.as_ref(),
        run_db.as_deref(),
        request.tool_use_id.as_deref(),
    ) {
        (Some(context), Some(db), Some(id)) => run_transcript_event_uri(db, context, id).await,
        _ => None,
    };

    // Resolve every item before any placement or managed-workspace preparation,
    // so the dispatch seam below can serve a batch of reads without consuming a
    // build-slot admission.
    let mut resolved: Vec<(String, Result<RunSpec, String>)> =
        Vec::with_capacity(payload.commands.len());
    for item in &payload.commands {
        resolved.push(resolve_run_item(orch, request, run_context.as_ref(), item).await);
    }
    if page_call {
        for (_, spec) in resolved.iter_mut() {
            let taken = std::mem::replace(spec, Err(String::new()));
            *spec = taken.and_then(page_call_spec);
        }
    }
    control.set_items(resolved.iter().map(|(header, _)| header.clone()).collect());

    // Executor containment and the logical fence adjudicate filesystem crossings.
    // Placement is a preflight batch invariant. A call may contain exactly one
    // execution class: tree-bound processes, host MCP gateway calls, or persistent
    // REPL sends. Splitting a mixed call here would violate batch ordering and the
    // single commit barrier, so reject before any item starts.
    let has_process = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::Shell { .. } | RunSpec::Script { .. })));
    let has_host_rpc = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::McpCall(_))));
    let has_response = resolved.iter().any(|(_, spec)| {
        matches!(
            spec,
            Ok(RunSpec::ResponseCall { .. } | RunSpec::ModelDoor { .. })
        )
    });
    let has_repl = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::ReplSend { .. })));
    if usize::from(has_process) + usize::from(has_host_rpc || has_response) + usize::from(has_repl)
        > 1
    {
        return run_envelope(
            "A run batch may not mix tree-bound shell/script items with host RPC or REPL items. Split them into separate run calls.".to_string(),
            Vec::new(),
        );
    }
    let coordinate = if page_call {
        // The dispatch gate already refused these; the batch's own guarantee
        // is that nothing in the payload chooses a tree or a machine for it.
        if payload.branch.is_some() || payload.executor.is_some() {
            return RunFailure::NotExecuted(
                "a page-call batch runs against no branch and on no machine its caller names."
                    .to_string(),
            )
            .envelope();
        }
        BatchCoordinate {
            branch: None,
            verdict_only: true,
            own_coordinate: false,
        }
    } else {
        match BatchCoordinate::decide(payload.branch.take(), service_branch, has_process) {
            Ok(coordinate) => coordinate,
            Err(refusal) => return run_envelope(refusal.to_string(), Vec::new()),
        }
    };
    // On a host batch, `executor` chooses which machine serves each
    // machine-service MCP call and nothing else, so any other host item is
    // refused by name. Routing settles every such call before anything runs.
    let call_selector = payload
        .executor
        .as_ref()
        .filter(|selector| !selector.is_empty());
    if !has_process {
        if call_selector.is_some() {
            if let Some(refusal) = machine_route::host_selector_refusal(&resolved) {
                return run_envelope(refusal, Vec::new());
            }
        }
        let routes_machines = resolved.iter().any(|(_, spec)| {
            matches!(spec, Ok(RunSpec::McpCall(call))
                if matches!(call.route, types::McpRoute::MachineService { .. }))
        });
        if routes_machines {
            let snapshot = crate::config::machine_services::MachineServiceSnapshot::capture(orch);
            if let Err(refusals) = machine_route::route_batch(
                &mut resolved,
                call_selector,
                |key| crate::project_services::supervisor::machine::instances(orch, key),
                &snapshot.machines,
            ) {
                return RunFailure::NotExecuted(format!(
                    "its machine-service calls could not be routed to a machine:\n{refusals}\n"
                ))
                .envelope();
            }
        }
    }

    let branch_target = if let Some(branch) = coordinate.branch.as_deref() {
        if commit_present {
            return run_envelope(
                "A branch-scoped run is verdict-only and cannot commit. Remove commit_msg and retry."
                    .to_string(),
                Vec::new(),
            );
        }
        // One capture: a managed branch (own or another owner's) is prepared
        // against its declared base here, before anything is materialized, and
        // the batch checks out exactly the captured commit. An exact revision
        // is captured as it stands. A refusal (including "conflicts with
        // base") runs nothing and wakes nobody.
        match crate::mcp::handlers::branch::capture_for_run(orch, request, branch).await {
            Ok(captured) => Some(captured),
            Err(error) => return run_envelope(error.to_string(), Vec::new()),
        }
    } else {
        None
    };
    // Builders verify constants through `run branch:main` as often as through
    // `read ?branch=main`, so the result names the tree it ran against with the
    // same label a read header carries.
    let revision_label = match branch_target.as_ref() {
        Some(target) => {
            let label = crate::orchestrator::base_branch_sync::revision_label(
                orch,
                &target.revision.project_id,
                target.rev(),
                &target.revision.default_branch,
                &target.store,
                &target.commit_id,
            )
            .await;
            Some(format!("{label} ({})", target.provenance()))
        }
        None => None,
    };

    let sequential = payload.sequential.unwrap_or(false);
    // Settled once, before `payload` is consumed by either settlement site. An
    // all-whitespace reason is no reason at all: the escape is audited, so it
    // must actually say something.
    let marker_escape = payload
        .conflict_markers_reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .map(ToOwned::to_owned);
    let stop_on_error = payload.stop_on_error.unwrap_or(true);
    control.set_stops_at_first_failure(sequential && stop_on_error);

    // Authenticated jobs resolve repository identity and the provisional head
    // from their durable run coordinate. Process cwd is scratch residence.
    let logical_resolution = if coordinate.own_coordinate && run_context.is_some() {
        match resolve_provisional_for_batch(orch, request, control, has_process, deadlines).await {
            Ok(resolution) => Some(resolution),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        None
    };

    // Item timeouts settle before the dispatch seam so a served read and a
    // real execution work to the same budget. `buildSlots.defaultTimeoutSeconds`
    // deliberately does not appear here: it bounds slot lifetime and the
    // executor watchdog, never an agent's command.
    apply_run_item_timeouts(&mut resolved);

    // The dispatch seam (tenet 1246). A read-shaped item with a read equivalent
    // is served as that read here: after the head coordinate is known, so it
    // reads the content `read` reads, and before any lease or slot admission
    // exists, so it never enters the scheduler. A batch that needs a machine
    // for any item runs whole on one, and each read-shaped item in it says why
    // in a trailing note. A branch-scoped run is a verdict about another
    // coordinate and runs on a machine; a page call's command is never served
    // against the project's content, and is not an agent's to be told why.
    let machine_notes: Vec<(usize, String)> = if page_call {
        Vec::new()
    } else {
        let deadline =
            cairn_common::run_contract::declared_need(declared_items(&payload), sequential)
                .unwrap_or_else(|| {
                    std::time::Duration::from_millis(
                        batch_execution_budget_ms(&resolved, sequential).into(),
                    )
                });
        match read_equivalent::try_serve_batch(
            orch,
            request,
            logical_resolution.as_ref(),
            &cwd,
            &resolved,
            sequential,
            stop_on_error,
            branch_target.is_some(),
            deadline,
        )
        .await
        {
            read_equivalent::BatchRoute::Served(outcomes) => {
                crate::dispatch::claim_final_reminders(orch, run_structure_bytes(&outcomes)).await;
                let composed = compose_run_output(&outcomes, run_budget_for(orch, request));
                let items = item_statuses(&outcomes, resolved.len());
                let mut output = composed.output();
                if let Some(summary) = failure_summary(&items) {
                    output.prepend(&format!("{summary}\n\n"));
                }
                let (text, images) = output.into_parts();
                return run_envelope_with_data(
                    text,
                    images,
                    None,
                    composed.over_ceiling,
                    items,
                    None,
                );
            }
            read_equivalent::BatchRoute::Machine(notes) => notes
                .into_iter()
                .map(|(index, reason)| (index, reason.note()))
                .collect(),
        }
    };
    let store_lock = logical_resolution
        .as_ref()
        .map(|resolution| resolution.repository_path.clone());

    // Ambient user operations retain a physical VCS observer only for the
    // explicitly supplied checkout. Authenticated jobs never select one by cwd.
    let vcs = if run_context.is_none() && branch_target.is_none() {
        Some(crate::mcp::vcs::resolve_worktree_vcs(
            orch,
            std::path::Path::new(&cwd),
        ))
    } else {
        None
    };
    let status_before = if payload.commit_msg.is_none() {
        vcs.as_ref()
            .and_then(|vcs| vcs.snapshot(std::path::Path::new(&cwd)).ok())
    } else {
        None
    };

    // The process residence is never compared with a project checkout.
    let repo_root: Option<String> = None;

    // Ambient operations may receive advisory notes for redundant checkout changes.
    // Authenticated jobs have no repository cwd, so no project path is supplied.
    let cd_advisory = check_cd_commands(
        resolved.iter().map(|(header, _)| header.as_str()),
        &cwd,
        repo_root.as_deref(),
    );

    if let Some((header, _)) = resolved.first() {
        let redacted = redact_command(header);
        log::info!(
            "run batch {} ({} item(s), sequential={}): {} (cwd={})",
            control.request_id,
            resolved.len(),
            payload.sequential.unwrap_or(false),
            &redacted[..redacted.len().min(100)],
            cwd
        );
    }
    let sequential = payload.sequential.unwrap_or(false);
    let timeouts: Vec<Option<u32>> = payload.commands.iter().map(|item| item.timeout).collect();
    control.ledger.describe(ledger::Description {
        label: batch_label(&request.payload),
        item_count: resolved.len(),
        sequential,
        declared_timeout_ms: ledger::declared_timeout_ms(&timeouts, sequential),
        verdict_branch: payload.branch.clone(),
        cwd: cwd.clone(),
        selector_json: payload
            .executor
            .as_ref()
            .and_then(|selector| serde_json::to_string(selector).ok()),
        stated: cairn_common::executor_protocol::StatedAdmission::of_batch(
            resolved.iter().filter_map(|(_, spec)| match spec {
                Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => {
                    *admission
                }
                _ => None,
            }),
            sequential,
        ),
    });

    // The node scratch: this batch's `$TMPDIR` wherever it lands. Resolved
    // before residence, because a live terminal or REPL holding it draws a
    // batch with no selector of its own to that process's machine, as if the
    // batch had named it, when that machine can take it. Affinity, never a
    // pin: when no holder's machine can, the batch is placed as it otherwise
    // would be. An explicit selector always wins, and the result then says
    // what a holder elsewhere has not yet written back.
    let node_scratch = match (has_process, run_context.as_ref(), run_db.as_deref()) {
        (true, Some(ctx), Some(db)) if !page_call => {
            match crate::node_scratch::grant_for_job(orch, db, &ctx.job_id).await {
                Ok(scratch) => scratch,
                Err(error) => return run_envelope(error, Vec::new()),
            }
        }
        _ => None,
    };
    // The node's placement default, and the note owed when the fleet cleared
    // the one it had. Read for every agent tree-bound batch, so the note
    // reaches the next result whatever that batch names; applied only when the
    // call names no machine of its own (`selector::EffectiveSelector`).
    let (node_default, default_clear_notice) = match (run_context.as_ref(), run_db.as_deref()) {
        (Some(ctx), Some(db)) if selector::default_applies(page_call, has_process, true) => {
            crate::fleet::placement_default::for_job_work(db, &ctx.job_id).await
        }
        _ => (None, None),
    };
    // A cited standing grant decides the machine and the widening before
    // anything else reads the selector: a conflicting call-level selector is
    // refused naming the grant's machine, and the batch is logged as a use.
    let cited = if payload.grants.is_empty() {
        None
    } else {
        let cited = match run_context.as_ref() {
            None => Err("a standing grant is cited by an agent's run".to_string()),
            Some(ctx) => crate::standing_grants::cite(orch, &ctx.run_id, &payload.grants).await,
        }
        .and_then(|cited| {
            match payload.executor.as_ref() {
                Some(asked) if asked.name.as_deref() != Some(cited.machine.as_str()) => Err(format!(
                    "the cited grants live on {}, and this call asks for another machine; drop `executor`, or cite no grant",
                    cited.machine
                )),
                _ => Ok(cited),
            }
        });
        match cited {
            Ok(cited) => {
                payload.executor = Some(ExecutorSelector {
                    name: Some(cited.machine.clone()),
                    ..ExecutorSelector::default()
                });
                Some(cited)
            }
            Err(why) => {
                let failure = RunFailure::NotExecuted(format!("{why}."));
                return failure_envelope(failure.text(), failure.status());
            }
        }
    };
    let effective = selector::EffectiveSelector::declared(payload.executor.as_ref(), node_default);
    // What the holders' affinity did with this batch. Carried to every
    // outcome, so a refusal on a holder's machine names the holder rather than
    // reading as a selector the agent passed.
    let mut scratch_affinity: Option<String> = None;
    let mut scratch_holder = None;
    if let (None, Some((_, resolved)), Some(db), Some(ctx)) = (
        effective.as_ref(),
        node_scratch.as_ref(),
        run_db.as_deref(),
        run_context.as_ref(),
    ) {
        if let Some(affinity) =
            crate::node_scratch::holders::affinity(orch, db, resolved, &ctx.job_id).await
        {
            scratch_holder = affinity.executor_id;
            scratch_affinity = Some(affinity.note);
        }
    }
    // The default that placed this batch, when one did: its label on the
    // first line and its suffix on every refusal.
    let node_default = effective
        .as_ref()
        .and_then(selector::EffectiveSelector::node_default)
        .cloned();
    // What placement reads, and what the shells' `CAIRN_BATCH_EXECUTOR`
    // carries, which is only the call-level selector, never a default or affinity.
    let selectors = selector::BatchSelectors::of(effective.as_ref());
    let batch_residence = match if page_call {
        // A page call has no execution home: it runs wherever the page-call
        // policy is proven, in a directory of its own.
        Ok(BatchResidence::Detached)
    } else {
        BatchResidence::for_job_batch(
            orch,
            run_db.as_deref(),
            logical_resolution.as_ref(),
            run_context.as_ref(),
            selectors.placement.as_ref(),
            commit_present,
        )
        .await
    } {
        Ok(residence) => residence,
        Err(refusal) => {
            let detail = match scratch_affinity.as_deref() {
                Some(note) => format!("{refusal}.\n\n{note}"),
                None => format!("{refusal}."),
            };
            let detail = selector::with_default_suffix(node_default.as_ref(), detail);
            let failure = RunFailure::NotExecuted(detail);
            return failure_envelope(
                selector::with_clear_notice(default_clear_notice.as_deref(), failure.text()),
                failure.status(),
            );
        }
    };
    let slot_target = if page_call {
        // No checkout and no object transfer: a scratch cell, owned by the
        // project's page calls, in which the executor makes each batch a
        // fresh directory of its own and removes it when the batch ends.
        run_context.as_ref().filter(|_| has_process).map(|ctx| {
            (
                RepositoryLocator::ScratchOnly {
                    owner_id: format!("page-calls-{}", ctx.project_id),
                },
                String::new(),
                String::new(),
                MutationPolicy::PureVerdict,
            )
        })
    } else if let Some(target) = branch_target.as_ref() {
        log::info!(
            "captured branch run rev {} at commit {} in project {}: {}",
            target.rev(),
            target.commit_id,
            target.revision.project_id,
            target.provenance()
        );
        Some((
            RepositoryLocator::ColocatedPath {
                project_id: target.revision.project_id.clone(),
                repository_id: target.revision.project_id.clone(),
                absolute_path: target.revision.project_path.to_string_lossy().into_owned(),
            },
            target.commit_id.clone(),
            String::new(),
            MutationPolicy::PureVerdict,
        ))
    } else if let Some(resolution) = logical_resolution.as_ref() {
        if has_process {
            Some((
                RepositoryLocator::ColocatedPath {
                    project_id: resolution.project_id.clone(),
                    repository_id: resolution.project_id.clone(),
                    absolute_path: resolution
                        .object_repository_path
                        .to_string_lossy()
                        .into_owned(),
                },
                resolution.commit_id.clone(),
                String::new(),
                if batch_residence == BatchResidence::Detached && !commit_present {
                    MutationPolicy::PureVerdict
                } else {
                    MutationPolicy::AllowDelta
                },
            ))
        } else {
            None
        }
    } else if has_process {
        run_context.as_ref().and_then(|ctx| {
            let root = std::process::Command::new("git")
                .args(["rev-parse", "--show-toplevel"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            let head = std::process::Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            if !root.status.success() || !head.status.success() {
                return None;
            }
            let root = String::from_utf8_lossy(&root.stdout).trim().to_string();
            let relative_cwd = std::path::Path::new(&cwd)
                .strip_prefix(&root)
                .ok()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_default();
            Some((
                RepositoryLocator::ExistingCheckout {
                    project_id: ctx.project_id.clone(),
                    repository_id: ctx.project_id.clone(),
                    absolute_path: root,
                },
                String::from_utf8_lossy(&head.stdout).trim().to_string(),
                relative_cwd,
                MutationPolicy::PureVerdict,
            ))
        })
    } else {
        None
    };
    if has_process && slot_target.is_none() {
        let failure = RunFailure::NotExecuted(
            "this batch's working directory could not be resolved.".to_string(),
        );
        return failure_envelope(
            selector::with_clear_notice(default_clear_notice.as_deref(), failure.text()),
            failure.status(),
        );
    }
    if has_process {
        if let Some((repository, base_commit, relative_cwd, mutation_policy)) = slot_target {
            let project_id = repository.project_id().to_string();
            let (command, command_class) = build_slot_command_parts(&resolved);
            let ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms();
            // A page call's environment is its run and nothing else; the
            // executor adds its relay and the batch's own capability. Its
            // machine is any one that proved the page-call policy and ran
            // every program the items execute.
            let page_call_env = page_call.then(|| {
                placed_process_env(
                    run_context.as_ref().map(|ctx| ctx.run_id.as_str()),
                    None,
                    None,
                    None,
                    None,
                )
            });
            if page_call {
                payload.executor = Some(page_call_selector(&resolved));
            }
            // Whether the job's work spawns fenced, for the home acquired for
            // it: the agent's fence dial, as dispatch reads it for the batch.
            // Dispatch restamps the batch's own request from its items.
            let fenced_spawn = page_call
                || matches!(
                    crate::mcp::handlers::fence::resolve_run_fence(orch, request).await,
                    crate::mcp::handlers::fence::RunFenceResolution::Resolved(_, fence)
                        if crate::services::sandbox::sandbox_applies(fence)
                );
            let mut template = CellRequest {
                // Minted when the call arrived, so the call's durable record
                // and its cancellation name the request before placement.
                request_id: control.request_id.clone(),
                // Minted per attempt. A batch that waits for room is presented
                // more than once, and those are attempts of one request: the
                // request id is what a cancellation and a suspension both name,
                // so it is the only identity fixed here.
                attempt_id: String::new(),
                project_id: project_id.clone(),
                repository,
                base_commit,
                command,
                command_class,
                placement_work_class:
                    cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
                owner: run_context.as_ref().map(|ctx| {
                    cairn_common::executor_protocol::CellOwnerRef {
                        project_id: ctx.project_id.clone(),
                        project_key: Some(ctx.project_key.clone()),
                        issue_number: ctx.issue_number,
                        job_id: Some(ctx.job_id.clone()),
                        execution_seq: ctx.exec_seq,
                        node_kind: ctx.job_name.clone(),
                    }
                }),
                cwd: relative_cwd,
                env: if let Some(env) = page_call_env {
                    env
                } else {
                    placed_process_env(
                        run_context.as_ref().map(|ctx| ctx.run_id.as_str()),
                        match (run_context.as_ref(), run_db.as_deref()) {
                            (Some(ctx), Some(db)) => {
                                crate::jobs::queries::home_uri_for_job(db, &ctx.job_id)
                                    .await
                                    .unwrap_or_else(|error| {
                                        log::warn!(
                                            "Could not resolve home URI for job {}: {error}",
                                            ctx.job_id
                                        );
                                        None
                                    })
                            }
                            _ => None,
                        }
                        .as_deref(),
                        branch_target.as_ref().map(|target| target.rev()),
                        logical_resolution
                            .as_ref()
                            .map(|resolution| resolution.rev.as_str()),
                        selectors.shell_pin.as_ref(),
                    )
                    .into_iter()
                    .chain(
                        transcript_event_uri
                            .clone()
                            .map(|uri| ("CAIRN_TRANSCRIPT_EVENT_URI".into(), uri)),
                    )
                    .collect()
                },
                priority: CellPriority::AgentInteractive,
                // The ceiling until the batch starts waiting for room, when
                // `BatchPlacement::begin_waiting_for_room` narrows it to the
                // batch's declared bound, once, for every later presentation.
                wait_horizon_unix_ms: ceiling_horizon_unix_ms,
                waiting_since_unix_ms: crate::fleet::unix_time_ms(),
                timeout_ms: batch_execution_budget_ms(&resolved, sequential).into(),
                mutation_policy,
                requesting_job_id: run_context.as_ref().map(|ctx| ctx.job_id.clone()),
                // Placement is settled by the lease when there is one; the
                // affinity key only steers cell selection for unbound batches.
                affinity_key: run_context.as_ref().map(|ctx| ctx.run_id.clone()),
                // A page call's selector is the page-call policy's, set above
                // and never a declared one.
                executor: selectors
                    .placement
                    .clone()
                    .or_else(|| payload.executor.clone()),
                pinned_executor_id: None,
                // An agent's batch is home-bound unless its own selector sent it
                // elsewhere: its working tree is a leased cell that a residency
                // already placed, and the pin each attempt sets states where. This
                // is the case the mobility fact exists for -- untargeted here
                // means "nothing further to say", not "put it anywhere".
                placement_mobility:
                    cairn_common::executor_protocol::PlacementMobility::PinnedOrColocated,
                // An agent's batch publishes output, not a verdict, so no
                // platform's answer counts more than another's here.
                verdict_platforms: Vec::new(),
                avoided_executor_ids: Vec::new(),
                project_requirements: Default::default(),
                sealed_workspace_check: None,
                command_resource_identity: None,
                resource_reservation: Default::default(),
                learned_estimate: None,
                scratch_sync: None,
                home_affinity: None,
                publication: None,
                // Dispatch sets what the batch's items ask of their executor.
                required_peer_features: Vec::new(),
                fenced_spawn,
            };
            // Where the scratch is warm is placement affinity: each candidate
            // is priced by how long bringing it current there would take.
            if let Some((_, resolved)) = node_scratch.as_ref() {
                template.scratch_sync =
                    Some(crate::node_scratch::placement::estimate(orch, resolved).await);
                if let Some(estimate) = template.scratch_sync.as_mut() {
                    estimate.holder_executor_id = scratch_holder;
                }
            }
            let placement = BatchPlacement {
                // An agent job executes everything in one home: this batch, the
                // job's terminals, its REPLs, and any of its runs that outlive
                // their timeout. Acquiring that home is part of placing the
                // batch, not a precondition checked above it, which is what lets
                // a contended acquisition wait like any other placement.
                environment: if batch_residence == BatchResidence::Home {
                    match (logical_resolution.as_ref(), run_context.as_ref(), run_db) {
                        (Some(resolution), Some(ctx), Some(db)) => Some(JobEnvironment {
                            db,
                            job_id: ctx.job_id.clone(),
                            base_commit: resolution.commit_id.clone(),
                        }),
                        _ => None,
                    }
                } else {
                    None
                },
                residence: batch_residence,
                commit_present,
                // The agent's own bound on how long this batch may spend
                // looking for room. A batch with an undeclared item runs to
                // completion and is content to wait out a busy machine (the
                // ceiling alone bounds it); a batch that bounded EVERY item
                // said what it is worth, and queueing past that would keep the
                // letter of the bound and none of its meaning.
                capacity_wait_budget: cairn_common::run_contract::declared_need(
                    declared_items(&payload),
                    sequential,
                ),
                ceiling_horizon_unix_ms,
                node_default: node_default.is_some(),
                home_selector: selectors.declared.clone(),
                hermetic_pin: None,
                template,
            };
            let item_count = resolved.len();
            let batch = ResolvedRunBatch {
                request: request.clone(),
                run_context: run_context.clone(),
                resolved,
                tool_use_id: tool_use_id.clone(),
                stop_on_error,
                originally_sequential: sequential,
                // Filled per attempt with the execution home that attempt got.
                execution_residency: None,
                node_scratch: node_scratch.as_ref().map(|(grant, _)| grant.clone()),
                grant_widening: cited.as_ref().map(|cited| cited.widening.clone()),
            };
            let settlement = RunBatchSettlement {
                cited: cited.clone(),
                node_scratch: node_scratch.map(|(_, resolved)| resolved.scratch),
                scratch_affinity,
                node_default,
                default_clear_notice,
                request: request.clone(),
                run_context,
                commit_msg: payload.commit_msg,
                verdict_only: coordinate.verdict_only,
                revision_label,
                logical_resolution,
                snapshot_attribution: control.snapshot_attribution.clone(),
                store_lock,
                // Publication reads repository identity off this, which every
                // attempt shares, so the template answers for all of them.
                routed_request: Some(placement.template.clone()),
                cwd,
                tool_use_id,
                cd_advisory,
                interpreter_tip,
                vcs,
                status_before,
                marker_escape: marker_escape.clone(),
                machine_notes,
                prior_publication_since_ms: None,
                item_count,
            };
            return off_frame(|| {
                run_routed_batch(orch, settlement, placement, batch, control, deadlines)
            })
            .await;
        }
    }

    // Everything below runs on the host: MCP gateway calls, REPL sends, model
    // calls, and items that failed to resolve. Tree-bound shell and script items
    // never reach here — a process batch that cannot be placed is refused above.
    let item_count = resolved.len();
    let batch = HostBatch {
        request: request.clone(),
        cwd: cwd.clone(),
        tool_use_id: tool_use_id.clone(),
        run_context: run_context.clone(),
        resolved,
        sequential,
        stop_on_error,
    };
    let settlement = RunBatchSettlement {
        cited: None,
        request: request.clone(),
        run_context,
        commit_msg: payload.commit_msg,
        verdict_only: coordinate.verdict_only,
        revision_label,
        logical_resolution,
        snapshot_attribution: control.snapshot_attribution.clone(),
        store_lock,
        routed_request: None,
        cwd,
        tool_use_id,
        cd_advisory,
        interpreter_tip,
        vcs,
        status_before,
        marker_escape,
        // Host items (MCP calls, REPL sends, model calls) have no `$TMPDIR`,
        // and no machine of the node's choosing.
        node_scratch: None,
        scratch_affinity: None,
        node_default: None,
        default_clear_notice: None,
        machine_notes,
        prior_publication_since_ms: None,
        item_count,
    };
    let suspendable = batch.may_outlive_grace();
    off_frame(|| run_host_batch(orch, settlement, batch, control, deadlines, suspendable)).await
}

/// A host-executed batch's items and what each needs to run, owned so the
/// batch can run on a task of its own when it may outlive its call.
pub struct HostBatch {
    request: McpCallbackRequest,
    cwd: String,
    tool_use_id: String,
    run_context: Option<crate::mcp::handlers::RunContext>,
    resolved: Vec<(String, Result<RunSpec, String>)>,
    sequential: bool,
    stop_on_error: bool,
}

impl HostBatch {
    /// Whether the batch holds an item allowed to run past the grace window. A
    /// response item is: it runs as long as its definition declares. So is an
    /// MCP-tool item, whether it reaches a configured server or a machine
    /// service's resident: it runs to its declared `timeout`. So does a model
    /// door that says it may ([`ModelDoor::outlives_grace`]). Decide and REPL
    /// items are capped at the window and never need to suspend.
    ///
    /// [`ModelDoor::outlives_grace`]: cairn_common::run_contract::ModelDoor::outlives_grace
    fn may_outlive_grace(&self) -> bool {
        self.resolved.iter().any(|(_, spec)| match spec {
            Ok(RunSpec::ResponseCall { .. } | RunSpec::McpCall(_)) => true,
            Ok(RunSpec::ModelDoor { door, .. }) => door.outlives_grace(),
            _ => false,
        })
    }

    /// When this batch's call stops waiting for it and answers with its
    /// handle. The handle is the batch's, so one item that goes to the
    /// background takes the whole batch with it: its other items keep running
    /// in it and their results arrive with its notice.
    fn background(&self) -> Background {
        let mut background = Background::Never;
        for (_, spec) in &self.resolved {
            let (asked, timeout, unasked_goes) = match spec {
                Ok(RunSpec::McpCall(call)) => (call.background, call.timeout, true),
                // Every response definition declares a timeout of its own, so a
                // response item never goes to the background unasked.
                Ok(RunSpec::ResponseCall {
                    background,
                    timeout,
                    ..
                }) => (*background, *timeout, false),
                _ => continue,
            };
            match asked {
                Some(true) => return Background::Now,
                None if unasked_goes && timeout.is_none() => {
                    background = Background::PastWindow;
                }
                _ => {}
            }
        }
        background
    }
}

/// When a host batch's call answers with the batch's handle instead of its
/// result ([`CallAnswer::detach`]). The batch keeps running, and its result
/// reaches the job as a notice. Nothing failed, so that answer is not an error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Background {
    /// The call waits: inline, then held or parked past the window.
    #[default]
    Never,
    /// An MCP-tool item declared neither `timeout` nor `background`. The call
    /// waits through the window and then answers with the handle: an agent
    /// that named no bound has not said it needs the answer before it goes on,
    /// and killing the call at a guessed bound would discard its work.
    PastWindow,
    /// An MCP-tool or response item asked for `background: true`: the call
    /// answers at once.
    Now,
}

/// Why a batch with an item that asked for `background: true` detached.
const BACKGROUND_REQUESTED: &str = "an item in it asked for `background: true`";

/// Why a batch with an MCP-tool item that declared no `timeout` detached.
const UNDECLARED_PAST_WINDOW: &str = "an MCP-tool call in it declared no `timeout` and was still running when this call's 120-second window closed";

/// Run a host batch's items: in order with fail-fast, or each on its own task.
/// `interrupt` reaches every response and MCP-tool item, and once it fires a
/// sequential batch starts nothing further. `batch_request_id` names the
/// batch whose durable row an MCP item that suspends takes its call over from.
async fn run_host_items(
    orch: &Orchestrator,
    batch: HostBatch,
    interrupt: Option<&InvocationInterrupt>,
    batch_request_id: Option<&str>,
) -> Vec<ItemOutcome> {
    let HostBatch {
        request,
        cwd,
        tool_use_id,
        run_context,
        resolved,
        sequential,
        stop_on_error,
    } = batch;
    if sequential {
        let mut outcomes: Vec<ItemOutcome> = Vec::with_capacity(resolved.len());
        for (index, (header, spec)) in resolved.into_iter().enumerate() {
            if interrupt.is_some_and(|interrupt| interrupt.fired().is_some()) {
                break;
            }
            let stream_id = run_item_stream_id(&tool_use_id, index);
            if let Some(request_id) = batch_request_id {
                detached::note_item_started(request_id, index);
            }
            let outcome = off_frame(|| {
                run_one(
                    orch,
                    &request,
                    &cwd,
                    &stream_id,
                    run_context.as_ref(),
                    batch_request_id,
                    header,
                    spec,
                    interrupt,
                )
            })
            .await;
            if let Some(request_id) = batch_request_id {
                // A suspension re-runs the call, so it never ends the commands.
                detached::note_item_finished(
                    request_id,
                    index,
                    outcome.succeeded || outcome.suspended,
                );
            }
            // A suspend stops the (sequential) batch: the whole call re-runs on
            // resume once the fence is answered.
            let stop = outcome.suspended || (!outcome.succeeded && stop_on_error);
            outcomes.push(outcome);
            if stop {
                break;
            }
        }
        return outcomes;
    }
    // Parallel: each item runs on its own task so one item's wait never stalls
    // the others. Each handle is wrapped in an abort-on-drop guard so dropping
    // this future (client disconnect / MCP cancel) aborts every in-flight item,
    // which drops each item's kill-on-drop guard and reaps its process group —
    // detached `tokio::spawn` tasks would otherwise outlive the cancelled request.
    let mut handles = Vec::with_capacity(resolved.len());
    for (index, (header, spec)) in resolved.into_iter().enumerate() {
        let orch = orch.clone();
        let cwd = cwd.clone();
        let stream_id = run_item_stream_id(&tool_use_id, index);
        let run_context = run_context.clone();
        let request = request.clone();
        let interrupt = interrupt.cloned();
        let batch_request_id = batch_request_id.map(str::to_owned);
        handles.push(AbortOnDrop(cairn_common::task::spawn(async move {
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_started(request_id, index);
            }
            let outcome = run_one(
                &orch,
                &request,
                &cwd,
                &stream_id,
                run_context.as_ref(),
                batch_request_id.as_deref(),
                header,
                spec,
                interrupt.as_ref(),
            )
            .await;
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_finished(request_id, index, outcome.succeeded);
            }
            outcome
        })));
    }
    let mut outcomes = Vec::with_capacity(handles.len());
    for handle in &mut handles {
        match (&mut handle.0).await {
            Ok(outcome) => outcomes.push(outcome),
            Err(e) => outcomes.push(ItemOutcome::failed(
                "<item>".to_string(),
                format!("Failed to join run task: {e}"),
            )),
        }
    }
    outcomes
}

/// The host batch tail: the same settlement every batch takes, from the home.
async fn settle_host_batch(
    orch: &Orchestrator,
    settlement: &RunBatchSettlement,
    outcomes: Vec<ItemOutcome>,
) -> SettledRunBatch {
    settle_run_batch(
        orch,
        settlement,
        BatchResidence::Home,
        outcomes,
        None,
        None,
        None,
        None,
        None,
    )
    .await
}

fn settled_envelope(settled: SettledRunBatch) -> String {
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

fn joined_host_outcomes(
    joined: Result<Vec<ItemOutcome>, tokio::task::JoinError>,
) -> Vec<ItemOutcome> {
    joined.unwrap_or_else(|error| {
        vec![ItemOutcome::failed(
            "<batch>".to_string(),
            format!("Failed to join run task: {error}"),
        )]
    })
}

/// Run and settle a host batch on the batch's own task.
///
/// A response or MCP-tool item may legitimately take minutes, so such a batch
/// may park like a routed one ([`answer_call`] decides), marked as holding no
/// tree, or go to the background ([`HostBatch::background`]). Its items are
/// reachable through the batch control's interrupter: the call caps them at
/// grace when it cannot park, a stop ends them while parked, a cancel through
/// its handle ends them in the background, and a dropped call cancels them.
/// Decide and REPL items are capped at the window and never need to park
/// (`suspendable` is false for a batch of only those).
async fn run_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
    suspendable: bool,
) -> String {
    let background = batch.background();
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: true,
        may_park: suspendable,
        verdict_only: settlement.verdict_only,
        background,
    });
    if background == Background::Now {
        control.backgrounded.notify_one();
    }
    control.phase_done("prepare");
    let (interrupter, interrupt) = crate::responses::interruption();
    control.set_interrupter(interrupter);
    control.prepared_for_steering.notify_one();
    let (task_orch, request_id) = (orch.clone(), control.request_id.clone());
    let mut handle = cairn_common::task::spawn(async move {
        run_host_items(&task_orch, batch, Some(&interrupt), Some(&request_id)).await
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let joined = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => joined,
        Err(_) => {
            control.interrupt(Interruption::Capped {
                limit: RUN_BATCH_CEILING,
                name: "run batch ceiling",
                why: RUN_ITEM_CEILING_WHY,
            });
            handle.await
        }
    };
    control.phase_done("place+run");
    if !control.begin_settling() {
        return run_envelope(abandoned_batch_text(), Vec::new());
    }
    let mut settled =
        off_frame(|| settle_host_batch(orch, &settlement, joined_host_outcomes(joined))).await;
    if let Some(note) = control.late_cancel_note() {
        settled.text.push_str(&format!("\n\nNote: {note}."));
    }
    control.phase_done("settle");
    // A principal's cancel ends a host batch by interrupting its items, which
    // then fail. Its verdict names the cancel, as a routed batch's cancelled
    // outcome does, so neither the canceller's report nor the batch's notice
    // reads it as a failure of the batch's own.
    let verdict = match control.cancelled() {
        Some(_) if settled.verdict != detached::SUCCEEDED_VERDICT => "it was cancelled".to_string(),
        _ => settled.verdict.clone(),
    };
    control.set_verdict(verdict);
    settled_envelope(settled)
}

/// A host batch run under a given grace window, the way a `run` call runs it.
#[cfg(any(test, feature = "test-utils"))]
pub async fn run_suspendable_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
) -> String {
    run_host_batch_declaring(orch, settlement, batch, grace, None).await
}

/// The same, for a batch that declared it needs `need`: past grace its call
/// is held on the socket until then rather than parked at once.
#[cfg(any(test, feature = "test-utils"))]
pub async fn run_host_batch_declaring(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
    need: Option<std::time::Duration>,
) -> String {
    let request = settlement.request.clone();
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        grace,
        answer_reserve(),
        cairn_common::callback_contract::LEGACY_RUN_ANSWER_BOUND,
        need,
    );
    let control = BatchControl::new(settlement.commit_msg.is_some());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (task_orch, task_control) = (orch.clone(), control.clone());
    // Live, and naming its items, for as long as its task runs, as a `run`
    // call's batch is, so a cancel through its handle reaches it and its page
    // can say what it is running.
    control.set_items(
        batch
            .resolved
            .iter()
            .map(|(header, _)| header.clone())
            .collect(),
    );
    let live = detached::LiveBatch::claim(&control);
    cairn_common::task::spawn(async move {
        let _live = live;
        let envelope = run_host_batch(
            &task_orch,
            settlement,
            batch,
            &task_control,
            deadlines,
            true,
        )
        .await;
        let _ = tx.send(BatchAnswer::from_envelope(envelope));
    });
    answer_call(orch, &request, deadlines, control, rx).await
}

/// A `run` call returns synchronously when its batch settles inside this window.
/// Past it the call suspends durably and the agent resumes with the same
/// composed result — one call in, one final result out.
///
/// Grace governs the SHAPE of the call; an item's `timeout` governs the fate of
/// that item. They are orthogonal: a ten-minute `timeout` still kills at ten
/// minutes, it just does not hold a socket open for ten minutes.
const RUN_GRACE_WINDOW: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_GRACE_WINDOW_MS);

/// Absolute ceiling for one `run` batch. Far above any legitimate build or test
/// suite, and well below the transport ceilings above it, so a command that
/// never exits fails loudly instead of parking its agent forever.
const RUN_BATCH_CEILING: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_BATCH_CEILING_MS as u64);

/// Resolve the grace window, honoring the `CAIRN_RUN_GRACE_MS` dev/test override
/// in milliseconds (parsed, non-empty) and falling back to the constant —
/// mirroring the `CAIRN_SESSION_STALENESS_SECS` convention. Suspension is
/// otherwise observable only by waiting two real minutes, which no test can
/// afford. Shortening grace is safe to do process-wide: a batch that cannot be
/// parked simply keeps awaiting inline and returns the same envelope.
///
/// [`RUN_BATCH_CEILING`] deliberately has no such override. Shortening it would
/// CANCEL every concurrent batch in the process, which is a very different blast
/// radius; its composed failure is covered by unit tests instead.
fn run_grace_window() -> std::time::Duration {
    std::env::var("CAIRN_RUN_GRACE_MS")
        .ok()
        .and_then(|raw| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                trimmed.parse::<u64>().ok()
            }
        })
        .map(std::time::Duration::from_millis)
        .unwrap_or(RUN_GRACE_WINDOW)
}

/// What a batch that hit [`RUN_BATCH_CEILING`] tells the agent. It names the
/// likely mistake, because the only command that runs this long is one that was
/// never going to exit.
const RUN_CEILING_DETAIL: &str = "it exceeded the 6-hour ceiling for a single `run` batch and was killed. A process meant to keep running belongs in a terminal: `write cairn:~/terminal/<slug>`.";

/// What the agent reads for a batch that outlived the grace window.
///
/// This is the whole agent-visible surface of a suspended batch, so it says what
/// actually happened -- the call is continuing -- and never implies anyone
/// declined it. `crate::mcp::handlers::suspension_markers` pins that property.
pub(crate) const RUN_BATCH_SUSPENDED_MARKER: &str =
    "Run handed off to durable suspend; still running. The same call resumes with this batch's completed result.";

/// What the agent reads for a batch one of whose ITEMS suspended durably -- an
/// external MCP call awaiting its continuation, or a worktree-fence approval.
/// The whole batch re-drives on resume, so this answers for the whole call.
///
/// Like [`RUN_BATCH_SUSPENDED_MARKER`] it names a call that is continuing and
/// never implies anyone declined it (`super::suspension_markers` pins that), and
/// the transcript reads it as "still in flight" rather than as a verdict
/// (`src/components/chat/suspensionHandoff.ts`).
pub(crate) const RUN_ITEM_SUSPENDED_MARKER: &str =
    "Run suspended pending an item's own suspension; resume will continue once it is answered.";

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

/// Where a job's process batch obtains its checkout.
///
/// `Home` runs inside the job's execution environment, pinned to the machine
/// holding it. `Detached` runs on whatever machine the batch's own selector
/// names, from the transferable object repository at the branch head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchResidence {
    Home,
    Detached,
}

#[derive(Default)]
struct HomeConstraints<'a> {
    selector: Option<&'a ExecutorSelector>,
    commit_present: bool,
    cannot_hold: Option<CannotHold>,
    outdated_protocol: Option<OutdatedHome>,
}

/// What a job's execution environment looks like to a batch that named a
/// machine of its own.
struct HomeFacts {
    /// The public name of the machine the environment is on.
    executor_name: String,
    /// Whether that machine satisfies the batch's selector. `None` when it is away
    /// and the selector asks for something only its live advertisement can say.
    satisfies_selector: Option<bool>,
    /// Live processes resident in the environment's working tree, named the way
    /// an agent addresses them (`terminal \`dev\``). Always empty for a guessed
    /// home: with no recorded environment there is no tree for a process to hold.
    resident_processes: Vec<String>,
    /// Set when placement found this machine can never hold the batch's
    /// measured memory while another machine can. Means exactly what a
    /// selector the home fails means: the batch leaves, unless it would strand
    /// a live process.
    cannot_hold: Option<CannotHold>,
    /// Set when this machine's executor speaks a protocol older than the
    /// batch relies on. The home is kept through the update; the batch leaves
    /// it for the alternative, unless it would strand a live process, its
    /// selector names this machine, or there is no alternative, and then it
    /// waits for the update.
    outdated_protocol: Option<OutdatedHome>,
}

/// A home whose executor is too old for the batch, as placement judged it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct OutdatedHome {
    /// Placement's words: what the machine speaks and what the batch needs.
    detail: String,
    /// The machine the batch would be pinned to instead
    /// (`Fleet::update_alternative`), or `None` when no other can run it.
    alternative_executor_id: Option<String>,
}

/// What an executor update means for one attempt beside where it runs.
#[derive(Clone, Debug, PartialEq, Eq)]
enum UpdateGap {
    /// Kept on its home: what it waits for, and why it cannot leave.
    Waits(String),
    /// Left its home for `executor_id`, which can run it.
    LeavesFor { executor_id: String, detail: String },
}

/// A home that can never hold one batch, as placement reported it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CannotHold {
    ceiling: cairn_common::executor_protocol::MemoryCeiling,
    /// The machine placement would choose with the pin lifted, which can.
    alternative_executor_id: String,
    alternative_executor_name: String,
}

impl CannotHold {
    fn from_outcome(outcome: &CellOutcome) -> Option<Self> {
        match outcome {
            CellOutcome::Unavailable {
                reason:
                    cairn_common::executor_protocol::CellUnavailableReason::HomeCannotHold {
                        ceiling,
                        alternative_executor_id,
                        alternative_executor_name,
                        ..
                    },
                ..
            } => Some(Self {
                ceiling: *ceiling,
                alternative_executor_id: alternative_executor_id.clone(),
                alternative_executor_name: alternative_executor_name.clone(),
            }),
            _ => None,
        }
    }

    /// Why a batch left its home for this reason. The machine it ran on is the
    /// result's first line; this says why it is not the home.
    fn ran_elsewhere_note(&self, home: &str) -> String {
        use cairn_common::executor_protocol::describe_gib;
        format!(
            "It ran on **{}** because this batch's measured memory (~{}) is above {home}'s single-request share ({}). Your execution environment there is unchanged.",
            self.alternative_executor_name,
            describe_gib(self.ceiling.estimate_bytes),
            describe_gib(self.ceiling.ceiling_bytes),
        )
    }
}

impl BatchResidence {
    /// The one rule for where a selector-bearing batch runs. It is applied twice
    /// with the same inputs' shape: once before the environment is acquired, from
    /// where it is believed to be, and again once acquisition has said where it
    /// actually is. The second answer is the one that executes, so a home that
    /// moved, reconnected, or was placed somewhere other than predicted can
    /// never pin a batch to a machine its selector refused.
    ///
    /// The only thing that binds a batch to a machine against its own selector is
    /// a live process sharing write authority over the tree, and only a
    /// committing batch shares that authority: a commit made from another
    /// checkout would leave the live process working on a stale tree. A batch
    /// without `commit_msg` discards its edits wherever it runs, so it is always
    /// free to go where it asked.
    ///
    /// `home` is `None` when no machine is known to hold the environment, which
    /// means there is nothing to share and nothing to protect.
    ///
    /// Uncertainty is never a mismatch. When the home's machine is away and the
    /// selector asks for something only it can confirm, a batch with nothing to
    /// protect still goes where it asked, but a committing batch beside a live
    /// process stays home: acquisition then establishes where the tree actually
    /// is, and the rule is applied again there rather than refusing on a guess.
    ///
    /// A home that placement found can never hold the batch's measured memory
    /// is refused the batch by the same rule: the batch leaves unless leaving
    /// would strand a live process, and then the refusal names the process.
    ///
    /// A home whose executor is too old for the batch is left the same way,
    /// with the home kept for after its update. What would bind the batch to
    /// it, a live process or a selector naming that machine, makes it wait
    /// for the update instead of refusing: time fixes this one.
    fn decide(
        selector: Option<&ExecutorSelector>,
        home: Option<&HomeFacts>,
        commit_present: bool,
    ) -> Result<Self, String> {
        let selector = selector.filter(|value| !value.is_empty());
        let Some(home) = home else {
            return Ok(match selector {
                Some(_) => Self::Detached,
                None => Self::Home,
            });
        };
        let protects_a_live_process = commit_present && !home.resident_processes.is_empty();
        let selector_refused = selector.filter(|_| home.satisfies_selector == Some(false));
        let uncertain = selector.is_some() && home.satisfies_selector.is_none();
        if let Some(selector) = selector_refused {
            return match protects_a_live_process {
                true => Err(split_tree_refusal(selector, home)),
                false => Ok(Self::Detached),
            };
        }
        if let Some(cannot_hold) = &home.cannot_hold {
            return match protects_a_live_process {
                true => Err(cannot_hold_refusal(cannot_hold, home)),
                false => Ok(Self::Detached),
            };
        }
        if home
            .outdated_protocol
            .as_ref()
            .is_some_and(|outdated| outdated.alternative_executor_id.is_some())
            && !protects_a_live_process
            && !names_home(selector, home)
        {
            return Ok(Self::Detached);
        }
        Ok(match uncertain && !protects_a_live_process {
            true => Self::Detached,
            false => Self::Home,
        })
    }

    /// The decision before the environment is acquired, from the machine its
    /// recorded route names, even while that machine is away. Reading a
    /// disconnected home as the colocated machine would make a selector for the
    /// colocated machine look like it matched, and wait on a remote it never
    /// asked for.
    async fn for_job_batch(
        orch: &Orchestrator,
        db: Option<&crate::storage::LocalDb>,
        logical_resolution: Option<&super::branch::BranchResolution>,
        run_context: Option<&crate::mcp::handlers::RunContext>,
        selector: Option<&ExecutorSelector>,
        commit_present: bool,
    ) -> Result<Self, String> {
        let (Some(_), Some(context), Some(selector)) = (
            logical_resolution,
            run_context,
            selector.filter(|value| !value.is_empty()),
        ) else {
            return Ok(Self::Home);
        };
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: context.job_id.clone(),
        };
        let predicted = orch.fleet.predicted_job_home(&holder);
        let home = home_facts(
            orch,
            db,
            &context.job_id,
            predicted
                .as_ref()
                .map(|home| (home.executor_id.as_str(), home.recorded)),
            HomeConstraints {
                selector: Some(selector),
                commit_present,
                ..Default::default()
            },
        )
        .await;
        Self::decide(Some(selector), home.as_ref(), commit_present)
    }
}

/// Whether `selector` names the home's machine, the one selector a batch
/// cannot satisfy by leaving.
fn names_home(selector: Option<&ExecutorSelector>, home: &HomeFacts) -> bool {
    selector.is_some_and(|selector| selector.name.is_some())
        && home.satisfies_selector == Some(true)
}

/// What a batch kept on a home too old for it waits for: the machine, the
/// update, and what binds the batch there. `None` when nothing keeps it.
fn outdated_home_wait(
    selector: Option<&ExecutorSelector>,
    home: &HomeFacts,
    commit_present: bool,
) -> Option<String> {
    let outdated = home.outdated_protocol.as_ref()?;
    let binds = if names_home(selector, home) {
        "this batch's `executor` names that machine".to_string()
    } else if commit_present && !home.resident_processes.is_empty() {
        match home.resident_processes.as_slice() {
            [only] => format!(
                "this batch commits, and {only} is running in this job's working tree there"
            ),
            many => format!(
                "this batch commits, and {} are running in this job's working tree there",
                many.join(", ")
            ),
        }
    } else if outdated.alternative_executor_id.is_none() {
        "no other connected machine can run it now".to_string()
    } else {
        return None;
    };
    Some(format!(
        "{} holds this job's execution environment and {}; this batch waits for that update because {binds}",
        home.executor_name, outdated.detail
    ))
}

/// What a home too old for the batch means once `residence` is decided: a
/// batch kept there waits saying why, and one that left for the update (not
/// for a selector its home fails, nor for memory) is pinned to the
/// alternative.
fn update_gap(
    selector: Option<&ExecutorSelector>,
    home: &HomeFacts,
    residence: BatchResidence,
    commit_present: bool,
) -> Option<UpdateGap> {
    let outdated = home.outdated_protocol.as_ref()?;
    match residence {
        BatchResidence::Home => {
            outdated_home_wait(selector, home, commit_present).map(UpdateGap::Waits)
        }
        BatchResidence::Detached
            if home.cannot_hold.is_none() && home.satisfies_selector == Some(true) =>
        {
            outdated
                .alternative_executor_id
                .clone()
                .map(|executor_id| UpdateGap::LeavesFor {
                    executor_id,
                    detail: outdated.detail.clone(),
                })
        }
        BatchResidence::Detached => None,
    }
}

/// Why a batch that left a home too old for it ran where it did.
fn outdated_home_note(home: &str, alternative: &str, detail: &str) -> String {
    format!(
        "It ran on **{alternative}** because {home}'s executor {detail}. Your execution environment there is unchanged and serves this job's batches again once it updates."
    )
}

/// The line that opens every result a machine produced: the machine that ran
/// the batch, its platform, and the job's environment machine when the batch
/// ran away from it. `None` when no machine can be named truthfully, which is
/// only an outcome nothing claimed.
///
/// Taken from the claim (the machine that actually took the batch), and from
/// the outcome's own metadata only when no claim was recorded. Never from the
/// selector: a selector says where the batch was asked to go, not where it ran.
fn ran_on_line(
    orch: &Orchestrator,
    claimed: Option<&crate::fleet::CellPlacement>,
    outcome: &CellOutcome,
    detached_from: Option<&str>,
    node_default: bool,
) -> Option<String> {
    let (name, os) = match claimed {
        Some(placement) => (
            match placement.name.is_empty() {
                true => orch.fleet.executor_name_for_text(&placement.executor_id),
                false => placement.name.clone(),
            },
            placement
                .platform
                .as_ref()
                .map(|platform| platform.os.clone()),
        ),
        None => {
            let CellOutcome::Completed { metadata, .. } = outcome else {
                return None;
            };
            if metadata.executor_id.is_empty() {
                return None;
            }
            (
                orch.fleet.executor_name_for_text(&metadata.executor_id),
                orch.fleet
                    .executor_platform(&metadata.executor_id)
                    .map(|platform| platform.os),
            )
        }
    };
    Some(ran_on_text(
        &name,
        os.as_deref(),
        detached_from,
        node_default,
    ))
}

/// `node_default` marks a batch the node's placement default sent there, so a
/// stale default shows on every result it places.
fn ran_on_text(
    name: &str,
    os: Option<&str>,
    detached_from: Option<&str>,
    node_default: bool,
) -> String {
    let platform = os.map(|os| format!(" ({os})")).unwrap_or_default();
    let source = match node_default {
        true => format!(" {}", crate::fleet::placement_default::NODE_DEFAULT_LABEL),
        false => String::new(),
    };
    match detached_from.filter(|home| *home != name) {
        Some(home) => format!(
            "Ran on **{name}**{platform}{source}, detached from the job's environment on **{home}**."
        ),
        None => format!("Ran on **{name}**{platform}{source}."),
    }
}

/// The facts [`BatchResidence::decide`] reads about the machine holding a job's
/// environment, given as `(executor id, recorded)`: whether a residency route
/// names it, or it is only the machine guessed for an owner with no environment.
/// Resident processes are looked up only when they can change the answer, a
/// committing batch that machine may refuse, and only for a recorded home.
async fn home_facts(
    orch: &Orchestrator,
    db: Option<&crate::storage::LocalDb>,
    job_id: &str,
    home: Option<(&str, bool)>,
    constraints: HomeConstraints<'_>,
) -> Option<HomeFacts> {
    let (executor_id, recorded) = home?;
    let HomeConstraints {
        selector,
        commit_present,
        cannot_hold,
        outdated_protocol,
    } = constraints;
    let satisfies_selector = match selector {
        Some(selector) => orch
            .fleet
            .recorded_executor_satisfies_selector(executor_id, selector),
        None => Some(true),
    };
    let may_refuse =
        satisfies_selector != Some(true) || cannot_hold.is_some() || outdated_protocol.is_some();
    let resident_processes = match db {
        Some(db) if recorded && commit_present && may_refuse => {
            resident_processes(orch, db, job_id).await
        }
        _ => Vec::new(),
    };
    Some(HomeFacts {
        executor_name: orch.fleet.executor_name_for_text(executor_id),
        satisfies_selector,
        resident_processes,
        cannot_hold,
        outdated_protocol,
    })
}

/// The live processes inside a job's execution environment: its running
/// terminals and live REPLs. Only an owner on a managed branch keeps them there;
/// a branchless owner's terminals and REPLs live in the project's own checkout
/// under a separate holder and share nothing with the job's run batches.
async fn resident_processes(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    job_id: &str,
) -> Vec<String> {
    crate::fleet::residency::job_live_processes(orch, db, job_id, true).await
}

/// Why a committing batch cannot go where it asked: the live process it would
/// strand, and the two ways out.
fn split_tree_refusal(selector: &ExecutorSelector, home: &HomeFacts) -> String {
    let destination = selector
        .name
        .clone()
        .unwrap_or_else(|| format!("an executor matching {}", selector.describe()));
    let processes = match home.resident_processes.as_slice() {
        [only] => format!("{only} is"),
        many => format!("{} are", many.join(", ")),
    };
    format!(
        "this batch commits, and {processes} running in this job's working tree on {machine}. A commit made on {destination} would leave that live process on a stale tree. Drop `commit_msg` to run it on {destination} as a verdict-only batch, or drop `executor` to run and commit it on {machine}",
        machine = home.executor_name,
    )
}

/// Why a committing batch its home can never hold cannot run elsewhere either:
/// the live process it would strand, the numbers, and the two ways out.
fn cannot_hold_refusal(cannot_hold: &CannotHold, home: &HomeFacts) -> String {
    use cairn_common::executor_protocol::describe_gib;
    let processes = match home.resident_processes.as_slice() {
        [only] => format!("{only} is"),
        many => format!("{} are", many.join(", ")),
    };
    format!(
        "this batch commits, and {processes} running in this job's working tree on {machine}, which cannot hold this batch's measured ~{demand} (the most it will ever reserve is {ceiling}). A commit made on {alternative}, which can, would leave that live process on a stale tree. Stop the process, or drop `commit_msg` to run it on {alternative} as a verdict-only batch",
        machine = home.executor_name,
        demand = describe_gib(cannot_hold.ceiling.estimate_bytes),
        ceiling = describe_gib(cannot_hold.ceiling.ceiling_bytes),
        alternative = cannot_hold.alternative_executor_name,
    )
}

/// Everything the batch tail needs, owned and `'static` so one settlement can
/// outlive the call that started it.
///
/// Both the synchronous path and the suspended path settle through the same
/// function with the same context. That is what makes publication
/// duration-invariant by construction rather than by two code paths agreeing.
pub struct RunBatchSettlement {
    /// The standing grants this batch cites, logged as uses once the
    /// executor reports the items it ran.
    cited: Option<crate::standing_grants::Cited>,
    request: McpCallbackRequest,
    run_context: Option<crate::mcp::handlers::RunContext>,
    commit_msg: Option<String>,
    /// A `branch:` run: a verdict about another revision, never published.
    verdict_only: bool,
    /// For a `branch:` run, the label naming the revision it ran against.
    revision_label: Option<String>,
    logical_resolution: Option<super::branch::BranchResolution>,
    snapshot_attribution: std::sync::Arc<std::sync::Mutex<Option<SnapshotAttribution>>>,
    store_lock: Option<std::path::PathBuf>,
    routed_request: Option<CellRequest>,
    cwd: String,
    tool_use_id: String,
    cd_advisory: String,
    interpreter_tip: Option<&'static str>,
    vcs: Option<Box<dyn crate::mcp::vcs::WorktreeVcs>>,
    status_before: Option<crate::mcp::vcs::VcsSnapshot>,
    /// A non-empty reason opting this batch out of the conflict-marker guard.
    marker_escape: Option<String>,
    /// The node scratch as its authority stood when the batch was granted.
    node_scratch: Option<crate::node_scratch::NodeScratch>,
    /// What the node scratch's holders' affinity did with this batch, when it
    /// named no machine of its own.
    scratch_affinity: Option<String>,
    /// The node's placement default, when it is what placed this batch. Every
    /// refusal carries its suffix.
    node_default: Option<crate::fleet::placement_default::PlacementDefault>,
    /// The note that the fleet cleared the node's default, owed to this
    /// result's opening.
    default_clear_notice: Option<String>,
    /// For each read-shaped item that ran here rather than being served as a
    /// read, its index and the trailing `↳ machine:` line saying why
    /// (`read_equivalent`).
    machine_notes: Vec<(usize, String)>,
    /// Set only on a settlement rebuilt by a later runner process for a batch
    /// an earlier one may already have published: before landing, look for a
    /// landing recorded under this batch's key since this instant.
    prior_publication_since_ms: Option<i64>,
    /// How many items the batch holds, so an item a sequential batch stopped
    /// before still has a status. Zero when it is not known (a settlement
    /// rebuilt after a restart), and then only the items that reported do.
    item_count: usize,
}

/// The immutable input and the branch state observed when its result settled.
/// This is independent of any commit produced by the batch.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct SnapshotAttribution {
    ran_commit: String,
    branch: String,
    current_commit: Option<String>,
}

impl SnapshotAttribution {
    pub(crate) fn line(&self) -> String {
        let mut line = format!("Ran against {}.", self.ran_commit);
        match self.current_commit.as_deref() {
            Some(current) if current != self.ran_commit => {
                line = format!(
                    "Ran against {}; the branch `{}` is now at {}.",
                    self.ran_commit, self.branch, current
                );
            }
            None => line.push_str(" The branch head at settlement could not be resolved."),
            _ => {}
        }
        line
    }
}

/// The machine a batch was placed on when its call suspended, named for the
/// texts a restart writes about it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlacedOn {
    pub(crate) executor_id: String,
    pub(crate) name: String,
}

impl PlacedOn {
    /// The colocated executor is reaped with the runner that started it
    /// (tenet 316), so a batch there cannot outlive a host restart.
    pub(crate) fn colocated(&self) -> bool {
        self.executor_id == crate::fleet::COLOCATED_EXECUTOR_ID
    }
}

/// A [`super::branch::BranchResolution`] as a durable row holds it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct PersistedResolution {
    project_id: String,
    repository_path: std::path::PathBuf,
    object_repository_path: std::path::PathBuf,
    rev: String,
    commit_id: String,
    default_commit_id: String,
    default_branch: String,
}

/// The data half of a [`RunBatchSettlement`], written into the batch's durable
/// row when its call suspends or detaches.
///
/// A later runner process that adopts the batch's result rebuilds the
/// settlement from this and settles through the same [`settle_run_batch`] a
/// live batch does, so an adopted commit lands through the same fence,
/// integration, store lock and check-on-write wave. What it cannot carry is
/// what only an ambient batch on the host uses (a live checkout's VCS handle
/// and its status before the batch), which no routed batch has.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PersistedSettlement {
    /// Grant time, distinct from the durable row's filing time.
    #[serde(default)]
    pub granted_ms: Option<i64>,
    request: McpCallbackRequest,
    #[serde(default)]
    commit_msg: Option<String>,
    #[serde(default)]
    verdict_only: bool,
    #[serde(default)]
    revision_label: Option<String>,
    #[serde(default)]
    resolution: Option<PersistedResolution>,
    #[serde(default)]
    snapshot_attribution: Option<SnapshotAttribution>,
    #[serde(default)]
    store_lock: Option<std::path::PathBuf>,
    /// The placement template, its environment cleared: publication reads
    /// the request's identity and repository from it, never its environment.
    #[serde(default)]
    routed_request: Option<CellRequest>,
    cwd: String,
    tool_use_id: String,
    #[serde(default)]
    cd_advisory: String,
    #[serde(default)]
    node_scratch_id: Option<String>,
    #[serde(default)]
    scratch_affinity: Option<String>,
    #[serde(default)]
    default_clear_notice: Option<String>,
    #[serde(default)]
    machine_notes: Vec<(usize, String)>,
    /// The batch was placed away from its job's residence.
    #[serde(default)]
    detached: bool,
    #[serde(default)]
    pub(crate) placed_on: Option<PlacedOn>,
    /// First cancel left unsent because this batch was already publishing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_cancel: Option<String>,
    /// The first principal's cancel sent to the batch's machine while its
    /// commands may still have been running. A later runner adopting that
    /// machine's `Cancelled` answer settles naming it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cancelled: Option<DurableCancel>,
}

/// Who cancelled a batch and when, as its task and its durable settlement
/// both record it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DurableCancel {
    pub by: String,
    pub at_ms: i64,
}

impl DurableCancel {
    pub(crate) fn now(by: &str) -> Self {
        Self {
            by: by.to_owned(),
            at_ms: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// The detail a batch this cancel ended settles with.
    pub(crate) fn detail(&self, commits: bool, before_placement: bool) -> String {
        let at = chrono::DateTime::from_timestamp_millis(self.at_ms)
            .map(|time| time.format("%H:%M UTC").to_string())
            .unwrap_or_else(|| "an unknown time".to_owned());
        let placement = if before_placement {
            " before placement"
        } else {
            ""
        };
        let discarded = if commits {
            "; its commit was discarded"
        } else {
            ""
        };
        format!("cancelled by {}{placement} at {at}{discarded}.", self.by)
    }
}

impl PersistedSettlement {
    /// A settlement for the batch of `run-1`, as a test persists one.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test(
        commit_msg: Option<&str>,
        routed_request: Option<CellRequest>,
        placed_on: Option<PlacedOn>,
    ) -> Self {
        Self {
            request: McpCallbackRequest {
                cwd: "/tmp".into(),
                run_id: Some("run-1".into()),
                tool: "run".into(),
                payload: serde_json::json!({"commands": []}),
                ..Default::default()
            },
            granted_ms: None,
            commit_msg: commit_msg.map(str::to_string),
            verdict_only: false,
            revision_label: None,
            resolution: None,
            snapshot_attribution: None,
            store_lock: None,
            routed_request,
            cwd: "/tmp".into(),
            tool_use_id: "tool-1".into(),
            cd_advisory: String::new(),
            node_scratch_id: None,
            scratch_affinity: None,
            default_clear_notice: None,
            machine_notes: Vec::new(),
            detached: false,
            placed_on,
            late_cancel: None,
            cancelled: None,
        }
    }

    /// The same settlement, publishing to bookmark `rev` of `store`, the
    /// project store backed by `repository`, which was at `commit_id` when
    /// the batch was routed.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn publishing_to_for_test(
        mut self,
        project_id: &str,
        repository: &std::path::Path,
        store: &std::path::Path,
        rev: &str,
        commit_id: &str,
    ) -> Self {
        self.resolution = Some(PersistedResolution {
            project_id: project_id.into(),
            repository_path: store.to_path_buf(),
            object_repository_path: repository.to_path_buf(),
            rev: rev.into(),
            commit_id: commit_id.into(),
            default_commit_id: commit_id.into(),
            default_branch: "main".into(),
        });
        self.store_lock = Some(store.to_path_buf());
        self
    }

    pub(crate) fn commits(&self) -> bool {
        self.commit_msg.is_some()
    }

    /// The placement template, which an adopted attempt's transfers are
    /// authorized against.
    pub(crate) fn routed_request(&self) -> Option<&CellRequest> {
        self.routed_request.as_ref()
    }
}

impl RunBatchSettlement {
    /// The settlement's data half, for the batch's durable row.
    fn persist(&self, residence: BatchResidence) -> PersistedSettlement {
        PersistedSettlement {
            granted_ms: None,
            request: self.request.clone(),
            commit_msg: self.commit_msg.clone(),
            verdict_only: self.verdict_only,
            snapshot_attribution: self.snapshot_attribution.lock().unwrap().clone(),
            revision_label: self.revision_label.clone(),
            resolution: self
                .logical_resolution
                .as_ref()
                .map(|resolution| PersistedResolution {
                    project_id: resolution.project_id.clone(),
                    repository_path: resolution.repository_path.clone(),
                    object_repository_path: resolution.object_repository_path.clone(),
                    rev: resolution.rev.clone(),
                    commit_id: resolution.commit_id.clone(),
                    default_commit_id: resolution.default_commit_id.clone(),
                    default_branch: resolution.default_branch.clone(),
                }),
            store_lock: self.store_lock.clone(),
            routed_request: self.routed_request.clone().map(|mut request| {
                request.env.clear();
                request
            }),
            cwd: self.cwd.clone(),
            tool_use_id: self.tool_use_id.clone(),
            cd_advisory: self.cd_advisory.clone(),
            node_scratch_id: self.node_scratch.as_ref().map(|scratch| scratch.id.clone()),
            scratch_affinity: self.scratch_affinity.clone(),
            default_clear_notice: self.default_clear_notice.clone(),
            machine_notes: self.machine_notes.clone(),
            detached: residence == BatchResidence::Detached,
            placed_on: None,
            late_cancel: None,
            cancelled: None,
        }
    }

    /// Rebuild a settlement from its data half, in a runner process that did
    /// not start the batch. Publication looks first for a landing an earlier
    /// process recorded for it since `started_ms`.
    pub(crate) async fn reconstruct(
        orch: &Orchestrator,
        persisted: &PersistedSettlement,
        started_ms: i64,
    ) -> (Self, BatchResidence) {
        let run_context = super::run_context::lookup_run_routed(&orch.db, &persisted.request)
            .await
            .ok()
            .map(|(context, _)| context);
        let node_scratch = match persisted.node_scratch_id.as_deref() {
            Some(id) => crate::node_scratch::owner::load(&orch.db.local, id)
                .await
                .ok()
                .flatten(),
            None => None,
        };
        let settlement = Self {
            // A batch settled after a runner restart carries no citation in
            // its persisted record, so its uses are not logged.
            cited: None,
            request: persisted.request.clone(),
            run_context,
            commit_msg: persisted.commit_msg.clone(),
            verdict_only: persisted.verdict_only,
            snapshot_attribution: std::sync::Arc::new(std::sync::Mutex::new(
                persisted.snapshot_attribution.clone(),
            )),
            revision_label: persisted.revision_label.clone(),
            logical_resolution: persisted.resolution.as_ref().map(|resolution| {
                super::branch::BranchResolution {
                    project_id: resolution.project_id.clone(),
                    repository_path: resolution.repository_path.clone(),
                    object_repository_path: resolution.object_repository_path.clone(),
                    rev: resolution.rev.clone(),
                    commit_id: resolution.commit_id.clone(),
                    default_commit_id: resolution.default_commit_id.clone(),
                    default_branch: resolution.default_branch.clone(),
                }
            }),
            store_lock: persisted.store_lock.clone(),
            routed_request: persisted.routed_request.clone(),
            cwd: persisted.cwd.clone(),
            tool_use_id: persisted.tool_use_id.clone(),
            cd_advisory: persisted.cd_advisory.clone(),
            interpreter_tip: None,
            vcs: None,
            status_before: None,
            marker_escape: None,
            node_scratch,
            scratch_affinity: persisted.scratch_affinity.clone(),
            node_default: None,
            default_clear_notice: persisted.default_clear_notice.clone(),
            machine_notes: persisted.machine_notes.clone(),
            prior_publication_since_ms: Some(started_ms),
            item_count: 0,
        };
        let residence = if persisted.detached {
            BatchResidence::Detached
        } else {
            BatchResidence::Home
        };
        (settlement, residence)
    }

    /// Whether the batch's tracked edits were undone rather than published.
    /// Decided by where the batch actually ran, which placement reports back:
    /// a batch can detach after its environment turns out to be elsewhere.
    fn discards_tracked_changes(&self, residence: BatchResidence) -> bool {
        self.verdict_only || (residence == BatchResidence::Detached && self.commit_msg.is_none())
    }
}

/// A settled batch: the composed agent-facing text plus any image blocks, and
/// each item's typed result for programmatic callers.
struct SettledRunBatch {
    text: String,
    images: Vec<cairn_common::read::ImageBlock>,
    data: Option<Vec<serde_json::Value>>,
    /// The items a code-facing batch refused to return past its ceiling.
    over_ceiling: Option<cairn_common::read::OverCeiling>,
    suspended: bool,
    /// One phrase for how the batch ended, which a detached batch's notice
    /// states: "succeeded", "2 of 3 items failed", or the run's own failure.
    verdict: String,
    /// Each item's typed status ([`cairn_common::read::RunBatchEnvelope::items`]).
    items: Vec<cairn_common::read::RunItemStatus>,
    /// The batch's own status when it ended without its items.
    batch: Option<cairn_common::read::RunItemStatus>,
}

impl SettledRunBatch {
    fn failure(text: String, status: cairn_common::read::RunItemStatus) -> Self {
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
    fn settled(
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

#[cfg(test)]
mod item_status_tests {
    use super::*;
    use cairn_common::read::{AnchoredText, RunBatchEnvelope, RunItemEnd};

    fn item(exit_code: i32) -> ItemOutcome {
        ItemOutcome {
            succeeded: exit_code == 0,
            exit_code: Some(exit_code),
            ..ItemOutcome::failed("cmd".to_string(), "out")
        }
    }

    const RAN_ON: &str = "Ran on **bbs** (linux). Took 1s.\n\nout\n\nExit code: 1";

    fn settle(outcomes: Vec<ItemOutcome>, item_count: usize) -> RunBatchEnvelope {
        let settled = SettledRunBatch::settled(
            AnchoredText::new(RAN_ON.to_string(), Vec::new()),
            outcomes,
            item_count,
        );
        serde_json::from_str(&settled_envelope(settled)).unwrap()
    }

    #[test]
    fn an_item_that_exits_one_fails_the_call_and_leads_the_text() {
        let envelope = settle(vec![item(1)], 1);
        assert!(envelope.is_error());
        assert_eq!(envelope.items[0].exit_code, Some(1));
        assert_eq!(envelope.items[0].ended, RunItemEnd::Exited);
        assert_eq!(
            envelope.text,
            format!("1 of 1 item failed: item 1 exited 1.\n\n{RAN_ON}")
        );
        // The parked path answers from the same envelope by the same rule.
        let answer = BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap());
        assert!(answer.is_error);
        assert!(answer.resume_text.starts_with("1 of 1 item failed"));
    }

    #[test]
    fn one_failure_in_a_batch_is_named_by_its_position() {
        let envelope = settle(vec![item(0), item(2)], 2);
        assert!(envelope.is_error());
        assert!(envelope
            .text
            .starts_with("1 of 2 items failed: item 2 exited 2.\n\nRan on"));
        assert!(envelope.items[0].succeeded);
        assert_eq!(envelope.items[1].exit_code, Some(2));
    }

    #[test]
    fn an_all_success_batch_opens_as_it_always_did() {
        let envelope = settle(vec![item(0), item(0)], 2);
        assert!(!envelope.is_error());
        assert_eq!(envelope.text, RAN_ON);
        assert_eq!(envelope.items.len(), 2);
        assert!(!BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap()).is_error);
    }

    #[test]
    fn items_a_stopped_sequential_batch_never_started_are_reported_as_not_run() {
        let envelope = settle(vec![item(1)], 3);
        assert_eq!(envelope.items.len(), 3);
        assert_eq!(envelope.items[2].ended, RunItemEnd::NotRun);
        assert!(envelope
            .text
            .starts_with("1 of 3 items failed: item 1 exited 1; item 2, item 3 did not run."));
    }

    #[test]
    fn a_batch_that_ended_without_its_items_is_typed_by_its_failure() {
        let cancelled: RunBatchEnvelope =
            serde_json::from_str(&RunFailure::Cancelled(None).envelope()).unwrap();
        assert!(cancelled.is_error());
        assert!(cancelled.items.is_empty());
        assert_eq!(cancelled.batch.unwrap().ended, RunItemEnd::Cancelled);
        let lost: RunBatchEnvelope =
            serde_json::from_str(&RunFailure::LostToRestart { commits: false }.envelope()).unwrap();
        assert_eq!(lost.batch.unwrap().ended, RunItemEnd::Lost);
    }
}

/// The job's execution home, and what a placement attempt needs to acquire it.
struct JobEnvironment {
    db: std::sync::Arc<crate::storage::LocalDb>,
    job_id: String,
    base_commit: String,
}

/// Everything one attempt at placing this batch needs, kept so a second attempt
/// can be made from the same facts rather than re-derived from the request.
pub struct BatchPlacement {
    /// The request every attempt is a variation of. `attempt_id` is the only
    /// thing that belongs to an attempt; everything else, the wait horizon
    /// included, is fixed for the batch.
    template: CellRequest,
    /// The job whose one execution home this batch runs in, when it has one.
    environment: Option<JobEnvironment>,
    /// Where the batch was decided to run before its environment was acquired.
    /// An attempt that acquires the environment decides again from where it
    /// actually is.
    residence: BatchResidence,
    /// Whether the batch declared a `commit_msg`, which decides whether its
    /// edits are kept or undone inside a shared execution home.
    commit_present: bool,
    /// How long the agent itself allowed this batch to spend looking for room,
    /// counted from [`BatchPlacement::begin_waiting_for_room`].
    capacity_wait_budget: Option<std::time::Duration>,
    /// The batch ceiling as an instant, fixed when placement began. Acquiring
    /// the job's execution home waits on this rather than on the declared
    /// budget, and the declared horizon is capped by it.
    ceiling_horizon_unix_ms: u64,
    /// The template's selector is the node's placement default, so the
    /// result's first line says so.
    node_default: bool,
    /// What the batch's caller declared, which the job's home is acquired
    /// under. Affinity reaches acquisition only as a preference, never a selector.
    home_selector: Option<ExecutorSelector>,
    /// The machine a commitless batch sent off a busy home is pinned to when
    /// it named none: the home's own, on a cell of its own there.
    hermetic_pin: Option<String>,
}

impl BatchPlacement {
    /// Start the batch's own clock: from here its declared budget bounds how
    /// long it waits for room, both in the executor's queue (the horizon every
    /// later presentation carries) and across re-presentations (the returned
    /// wait). Called once, when the batch first has the home it runs in.
    fn begin_waiting_for_room(&mut self) -> CapacityWait {
        self.template.wait_horizon_unix_ms =
            room_wait_horizon_unix_ms(self.capacity_wait_budget, self.ceiling_horizon_unix_ms);
        CapacityWait::new(self.capacity_wait_budget)
    }

    /// One attempt at placing this batch: its own identity, and the execution
    /// home it just acquired.
    ///
    /// The wait horizon is deliberately NOT touched here. It is the batch's
    /// answer to when its result stops being wanted, and a second presentation
    /// does not renew that answer any more than it renews the batch.
    fn attempt(
        &self,
        home: Option<&HomeExecutor>,
        fenced: bool,
        residence: BatchResidence,
    ) -> CellRequest {
        let mut request = self.template.clone();
        request.attempt_id = Uuid::new_v4().to_string();
        // In a shared execution home the executor cannot restore the whole tree
        // after the fact, so "no commit_msg means the edits are discarded" has to
        // be decided before the batch runs: the executor then undoes exactly the
        // paths this batch changed. A detached batch has no tree to share and
        // discards the same way.
        if !self.commit_present && (fenced || residence == BatchResidence::Detached) {
            request.mutation_policy = MutationPolicy::PureVerdict;
        }
        request.pinned_executor_id = match residence {
            BatchResidence::Home => home_bound_pin(home),
            BatchResidence::Detached => self.hermetic_pin.clone(),
        };
        request
    }

    /// Run on a cell of its own because `occupant` is running in the job's
    /// home and this batch has no `commit_msg`. It reads the branch at its
    /// committed tip, which is the tree the home would start it from (the home
    /// is restored to HEAD after every batch), and discards its edits. One
    /// that named no machine runs beside the home, on the home's machine. The
    /// returned sentence is what its result says about where it ran.
    fn go_hermetic(
        &mut self,
        occupant: &occupancy::Occupant,
        home_machine: Option<String>,
        home_name: Option<&str>,
    ) -> String {
        self.environment = None;
        self.residence = BatchResidence::Detached;
        let named = self
            .template
            .executor
            .as_ref()
            .is_some_and(|selector| !selector.is_empty());
        if !named {
            self.hermetic_pin = home_machine;
        }
        hermetic_note(occupant, home_name)
    }
}

/// Why a commitless batch ran on a cell of its own rather than in its job's
/// home.
fn hermetic_note(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "It ran on a cell of its own: the job's working tree was reconciling its terminal checkout, and a batch without `commit_msg` does not wait for it. It read the branch at its committed tip, and its edits were discarded.".into();
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "It ran on a cell of its own: the job's working tree{on} was running batch `{}`, and a batch without `commit_msg` does not wait for it. It read the branch at its committed tip, and its edits were discarded.",
        occupant.handle
    )
}

/// What a committing batch waiting for its job's home is waiting for.
pub fn home_wait_sentence(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "waiting for the job's residency: reconciling its terminal checkout".into();
    }
    // Without a machine the occupant has not got the home yet: it has not
    // started, and its own page says what its acquisition waits on.
    if occupant.executor_id.is_none() {
        return format!(
            "waiting for the job's residency: `{}` holds it and has not started, still acquiring the job's execution environment",
            occupant.handle
        );
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "waiting for the job's residency{on}: running `{}`",
        occupant.handle
    )
}

/// How often a batch waiting for its job's home looks again when no vacancy
/// wakes it, which bounds how late a stop between checks takes effect.
const HOME_WAIT_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// How often a batch acquiring its job's home looks at what that acquisition
/// is waiting on.
const HOME_ACQUISITION_WATCH: std::time::Duration = std::time::Duration::from_secs(2);

/// What a batch rejoining its job's existing home says while the machine
/// holding it has not handed it over, and the refusal it settles with once
/// that has outlasted the batch's declared bound.
#[derive(Debug, PartialEq, Eq)]
struct HomeReattachmentWait {
    waiting: String,
    refusal: Option<String>,
}

fn home_reattachment_wait(
    reattachment: &crate::fleet::HomeReattachment,
    budget: Option<std::time::Duration>,
    now_unix_ms: u64,
) -> HomeReattachmentWait {
    let machine = &reattachment.executor_name;
    let doing = reattachment
        .phase
        .clone()
        .unwrap_or_else(|| format!("{machine} has not answered yet"));
    let since = chrono::DateTime::from_timestamp_millis(reattachment.since_unix_ms as i64)
        .map(|at| format!(" (since {})", at.format("%H:%M:%SZ")))
        .unwrap_or_default();
    let waited_ms = now_unix_ms.saturating_sub(reattachment.since_unix_ms);
    let refusal = budget
        .filter(|budget| u128::from(waited_ms) > budget.as_millis())
        .map(|budget| {
            format!(
                "its job's execution environment already exists on {machine}, but {machine} did not hand it over within this batch's declared {} timeout: {doing}. Nothing was being built for it, so the batch is answered now rather than held to the batch ceiling; run it again, or declare a longer timeout to wait longer",
                describe_budget(budget)
            )
        });
    HomeReattachmentWait {
        waiting: format!("acquiring the job's execution environment on {machine}: {doing}{since}"),
        refusal,
    }
}

fn describe_budget(budget: std::time::Duration) -> String {
    let seconds = budget.as_secs();
    if seconds >= 60 && seconds.is_multiple_of(60) {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

/// Await a job home's acquisition. While it is rejoining a home a machine
/// already holds, the batch's waiting line (and the log, on each change) says
/// which machine and what that machine reports the rejoin is waiting behind,
/// and a rejoin that outlasts `budget` is refused naming it.
async fn acquire_home_reporting(
    orch: &Orchestrator,
    control: &BatchControl,
    request_id: &str,
    job_id: &str,
    budget: Option<std::time::Duration>,
    acquisition: impl std::future::Future<
        Output = Result<
            cairn_common::executor_protocol::ResidencyFence,
            crate::fleet::placement::PlacementRefusal,
        >,
    >,
) -> Result<
    cairn_common::executor_protocol::ResidencyFence,
    crate::fleet::placement::PlacementRefusal,
> {
    let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
        job_id: job_id.to_owned(),
    };
    let mut acquisition = std::pin::pin!(acquisition);
    let mut said: Option<String> = None;
    loop {
        tokio::select! {
            acquired = &mut acquisition => return acquired,
            () = tokio::time::sleep(HOME_ACQUISITION_WATCH) => {}
        }
        let Some(reattachment) = orch.fleet.home_reattachment(&holder) else {
            if said.take().is_some() {
                control
                    .set_waiting("acquiring the job's execution environment".to_string())
                    .await;
            }
            continue;
        };
        let wait = home_reattachment_wait(&reattachment, budget, crate::fleet::unix_time_ms());
        if said.as_deref() != Some(wait.waiting.as_str()) {
            log::info!("run batch {request_id} is {}", wait.waiting);
            control.set_waiting(wait.waiting.clone()).await;
            said = Some(wait.waiting);
        }
        if let Some(refusal) = wait.refusal {
            log::warn!(
                "run batch {request_id} stops acquiring its job's execution environment: {refusal}"
            );
            return Err(crate::fleet::placement::PlacementRefusal::structural(
                refusal,
            ));
        }
    }
}

impl BatchPlacement {
    /// Where this attempt runs, now that the environment's machine is known.
    ///
    /// `cannot_hold` is what an earlier attempt learned from placement: the
    /// home can never hold this batch while another machine can.
    ///
    /// Beside the residence, what a home too old for the batch means for this
    /// attempt: the wait a batch kept there waits under, or the machine a
    /// batch that left it is pinned to.
    async fn residence_for(
        &self,
        orch: &Orchestrator,
        home: Option<&HomeExecutor>,
        cannot_hold: Option<&CannotHold>,
    ) -> Result<(BatchResidence, Option<UpdateGap>), String> {
        let selector = self
            .template
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty());
        let Some(environment) = self.environment.as_ref() else {
            return Ok((self.residence, None));
        };
        // The template carries what any agent batch relies on. What its items
        // add (an item sandbox mode) is gated at an older version, so a home
        // that passes this would pass dispatch's fuller list too.
        let outdated_protocol = home.and_then(|home| {
            let detail = orch
                .fleet
                .home_protocol_refusal(&home.executor_id, &self.template)?;
            Some(OutdatedHome {
                detail,
                alternative_executor_id: orch
                    .fleet
                    .update_alternative(&home.executor_id, &self.template),
            })
        });
        if selector.is_none() && cannot_hold.is_none() && outdated_protocol.is_none() {
            return Ok((self.residence, None));
        }
        // The fence is the authority here: the home is where acquisition found it.
        let facts = home_facts(
            orch,
            Some(&environment.db),
            &environment.job_id,
            home.map(|home| (home.executor_id.as_str(), true)),
            HomeConstraints {
                selector,
                commit_present: self.commit_present,
                cannot_hold: cannot_hold.cloned(),
                outdated_protocol,
            },
        )
        .await;
        let residence = BatchResidence::decide(selector, facts.as_ref(), self.commit_present)?;
        let gap = facts
            .as_ref()
            .and_then(|home| update_gap(selector, home, residence, self.commit_present));
        Ok((residence, gap))
    }
}

/// The machine a job's execution home is resident on, in both the identity that
/// pins placement and the name a refusal can print.
struct HomeExecutor {
    executor_id: String,
}

fn resolve_home_executor(
    orch: &Orchestrator,
    fence: Option<&cairn_common::executor_protocol::ResidencyFence>,
) -> Option<HomeExecutor> {
    let executor_id = orch.fleet.residency_route_executor(&fence?.holder)?;
    Some(HomeExecutor { executor_id })
}

/// Pin a home-bound batch to the executor holding its leased cell.
fn home_bound_pin(home: Option<&HomeExecutor>) -> Option<String> {
    home.map(|home| home.executor_id.clone())
}

/// What the placement task produced.
enum PlacedBatch {
    /// The batch reached an executor, which answered, from the residence it
    /// actually ran in, with any note about where placement put it. Boxed
    /// because a completed outcome carries the whole batch result and dwarfs
    /// the refusals beside it.
    Cell(Box<CellOutcome>, BatchResidence, Box<PlacementNotes>),
    /// A contradictory request or exhausted grant bind prevented dispatch.
    Refused(String),
    /// The job's execution home could not be acquired, for a reason no amount of
    /// waiting changes.
    NoEnvironment(String),
    /// The machine stayed full for longer than the agent's own declared bound.
    NoRoom(String),
}

/// What placement has to say about where a batch went, kept apart by what
/// each claim needs in order to be true.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct PlacementNotes {
    /// "Ran on **X** (os).", the machine that claimed the batch. True only of
    /// an outcome that executed there, which is the only kind that carries it.
    ran_on: Option<String>,
    /// Why a batch detached because its home cannot hold it, or because its
    /// home's executor is too old for it, ran where it did. True only of an
    /// outcome that executed there.
    ran_elsewhere: Option<String>,
    /// The batch was placed on a machine its measured memory exceeds. Set only
    /// once a machine claimed it, so it is true of every outcome after that,
    /// and it must survive a failure: that is the case that ends in an
    /// out-of-memory kill, and the one an operator most needs explained.
    above_ceiling: Option<String>,
    /// The job's environment is on a machine an operator drained, and the
    /// batch was placed there anyway because live work holds the environment
    /// (or nowhere else can take it). True of the placement, so it rides on
    /// every outcome: the batch that dies on a drained machine is the one an
    /// operator most needs explained.
    drained_home: Option<String>,
    /// What the node scratch's write-back reported. Only a batch that ran
    /// writes back, so it is true only of an outcome that executed.
    scratch: Option<String>,
    /// The batch named no machine, and a live process holding its node's
    /// scratch drew it to that machine, or could not. True of the placement,
    /// so it rides on every outcome: a batch that cannot run there must say
    /// why it was there.
    scratch_affinity: Option<String>,
    /// What the machine had learned to expect of each item, read before this
    /// run was learned from, so the result can say when an item ran far past
    /// it. Only a completed batch carries it.
    pace: Option<crate::fleet::BatchPace>,
    /// The batch ran on a cell of its own because another batch occupied its
    /// job's home. True of the placement, so it rides on every outcome.
    hermetic: Option<String>,
    /// What the batch's measured run says about the admission it ran under:
    /// how long it waited to run alone, and a statement to make or correct
    /// next time (cairn/8888). Only a completed batch carries it.
    admission: Option<String>,
}

impl PlacementNotes {
    /// Everything, for an outcome that executed.
    fn executed(&self) -> Option<String> {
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
    fn claimed(&self) -> Option<String> {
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
fn settled_failure_text(
    handle: &str,
    outcome: &CellOutcome,
    grant_without_result: Option<crate::fleet::GrantWithoutResult>,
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
    grant_without_result: Option<crate::fleet::GrantWithoutResult>,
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

/// What the placement task produced, and whether any attempt along the way was
/// granted to a machine that never answered for it.
struct BatchAttempts {
    placed: PlacedBatch,
    /// The latest attempt granted to a machine that never answered for it. Kept
    /// across attempts: once one exists, no later refusal may say that nothing
    /// ran, because that earlier attempt may have.
    grant_without_result: Option<crate::fleet::GrantWithoutResult>,
}

/// Place, run, and settle a routed batch, on the batch's own task.
///
/// The call's future decides how the call ends ([`answer_call`]); this only
/// runs the batch to its settled envelope. Placement runs here rather than
/// ahead of it, which is what makes "no room right now" a property of how long
/// the batch takes instead of whether it works: a batch still looking for
/// somewhere to run when its call parks is parked exactly like one that is
/// already running, and the agent is never woken to be told a fact more tokens
/// cannot act on (CAIRN-3258).
///
/// The batch ceiling, measured from the call's arrival, cancels a batch that
/// never ends, through the ordinary cancelled-outcome tail.
async fn run_routed_batch(
    orch: &Orchestrator,
    mut settlement: RunBatchSettlement,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    if let Err(error) = control.persist_recorded_settlement(&orch.fleet).await {
        return run_envelope(error, Vec::new());
    }
    control.begin_placement("waiting to be placed".to_string());
    control.prepared_for_steering.notify_one();
    control.phase_done("prepare");
    let task_orch = orch.clone();
    let task_control = control.clone();
    let mut handle = cairn_common::task::spawn(async move {
        place_and_run_batch(&task_orch, placement, batch, task_control).await
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let (joined, ceiling_detail) = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => (joined, routed_cancel_detail(control, false)),
        Err(_) => {
            // The signal wakes preparation and placement waits; the fleet
            // cancel tells a machine holding an attempt to stop. Its terminal
            // report still ends granted work through the ordinary tail.
            control.stop(orch);
            (handle.await, routed_cancel_detail(control, true))
        }
    };
    control.phase_done("place+run");
    // Only an abandoned call closes this gate. A principal's cancel leaves it
    // open: the machine's own fence decided whether that cancel ended the
    // commands, and its terminal outcome (completed or cancelled) is what
    // settles here.
    if !control.begin_settling() {
        return run_envelope(abandoned_batch_text(), Vec::new());
    }
    if let Ok(BatchAttempts {
        placed:
            PlacedBatch::Refused(detail)
            | PlacedBatch::NoEnvironment(detail)
            | PlacedBatch::NoRoom(detail),
        ..
    }) = &joined
    {
        control.ledger.note_refusal(detail);
    }
    let mut settled =
        settle_bound_joined_batch(orch, &mut settlement, control, joined, ceiling_detail).await;
    if let Some(note) = control.late_cancel_note() {
        settled.text.push_str(&format!("\n\nNote: {note}."));
    }
    control.phase_done("settle");
    control.set_verdict(settled.verdict.clone());
    settled_envelope(settled)
}

/// Apply the execution authority before the live result reaches publication.
/// Placement's provisional snapshot must never escape into the settlement tail.
async fn settle_bound_joined_batch(
    orch: &Orchestrator,
    settlement: &mut RunBatchSettlement,
    control: &BatchControl,
    joined: Result<BatchAttempts, tokio::task::JoinError>,
    ceiling_detail: Option<String>,
) -> SettledRunBatch {
    if let Some(bound) = control.bound.get() {
        settlement.logical_resolution = Some(bound.clone());
        if let Some(request) = settlement.routed_request.as_mut() {
            request.base_commit = bound.commit_id.clone();
        }
    }
    let handle = control.handle();
    off_frame(|| settle_joined_batch(orch, &handle, settlement, joined, ceiling_detail)).await
}

/// The detail a routed batch's cancelled outcome settles with: the ceiling's
/// when the ceiling stopped it, else the principal's who cancelled this one
/// batch ([`cancel::cancel_batch`]). Any other cancellation carries none.
fn routed_cancel_detail(control: &BatchControl, hit_ceiling: bool) -> Option<String> {
    if hit_ceiling {
        return Some(RUN_CEILING_DETAIL.to_string());
    }
    control.cancelled_detail()
}

/// What a batch abandoned by its call before settlement settles to. Its call
/// already answered saying so; this reaches only the lost-answer log.
fn abandoned_batch_text() -> String {
    RunFailure::Cancelled(Some(
        "its call could not be parked, so the batch was cancelled before it published anything."
            .to_string(),
    ))
    .text()
}

/// How long a batch pauses before presenting itself to the fleet again after
/// being told there is no room.
///
/// Deliberately short. A request that reaches the queue waits there for its whole
/// horizon and never comes back here, so this only paces the refusals that never
/// entered a queue at all — a full waiting room, a fleet with nothing free to
/// select. Keeping it small also keeps the batch visible as queued work: the
/// operator's Running panel renders the executor's queue, and a long pause
/// between attempts would blink the row out of it.
const CAPACITY_RETRY_INITIAL: std::time::Duration = std::time::Duration::from_secs(1);
const CAPACITY_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// Spread a backoff over its own duration so simultaneous probers do not
/// re-arrive together. Deterministic per call site is not required here — the
/// point is precisely that two callers disagree — so this reads the clock rather
/// than pulling in a random-number generator.
fn jittered(backoff: std::time::Duration) -> std::time::Duration {
    let span = backoff.as_millis().max(1) as u64;
    let offset = crate::fleet::unix_time_ms() % span;
    backoff + std::time::Duration::from_millis(offset)
}

/// The pause between placement attempts, and the agent's own bound on how many
/// of them it is willing to sit through.
struct CapacityWait {
    started: std::time::Instant,
    backoff: std::time::Duration,
    budget: Option<std::time::Duration>,
}

impl CapacityWait {
    fn new(budget: Option<std::time::Duration>) -> Self {
        Self {
            started: std::time::Instant::now(),
            backoff: CAPACITY_RETRY_INITIAL,
            budget,
        }
    }

    /// Hold before the next attempt, or report that the declared budget is spent.
    ///
    /// The elapsed time measured here is wall time across the whole placement,
    /// not the sum of these pauses: nearly all of a congested batch's wait is
    /// spent queued inside an attempt, so counting only the pauses would make a
    /// declared bound mean almost nothing.
    async fn hold(&mut self, handle: &str, diagnostic: &str) -> Result<(), String> {
        self.hold_for(handle, diagnostic, "the machine had no room to run it")
            .await
    }

    async fn hold_binding(&mut self, handle: &str, diagnostic: &str) -> Result<(), String> {
        self.hold_for(handle, diagnostic, "the branch could not be bound at grant")
            .await
    }

    async fn hold_for(
        &mut self,
        handle: &str,
        diagnostic: &str,
        reason: &str,
    ) -> Result<(), String> {
        if let Some(budget) = self.budget {
            let elapsed = self.started.elapsed();
            if elapsed >= budget {
                return Err(format!(
                    "{reason}, and the {}s this batch's own item timeouts allow for waiting elapsed while it queued: {diagnostic}\n\nLifecycle: `{handle}`.",
                    budget.as_secs(),
                ));
            }
        }
        log::info!("run batch {handle} is waiting rather than refusing ({reason}): {diagnostic}");
        // Jittered, because everything that reaches this path was refused by the
        // same full waiting room at the same instant. Unjittered backoff makes
        // those probers converge on one schedule and re-arrive together, so the
        // room is full again at the moment they all look.
        tokio::time::sleep(jittered(self.backoff)).await;
        self.backoff = (self.backoff * 2).min(CAPACITY_RETRY_MAX);
        Ok(())
    }
}

/// Acquire this batch's execution home, place it, and run it — waiting rather
/// than refusing whenever the only thing wrong is that the machine is full.
///
/// A capacity-shaped failure is not an answer, it is a "not yet": the batch is
/// presented again rather than refused, and the waiting happens here instead of
/// in an agent that would answer a refusal by retrying into the same congestion.
///
/// A re-presented request gets a fresh enqueue sequence, but it keeps the
/// requester's original waiting time. The executor ranks by aged priority, then
/// that waiting time, and uses the sequence only to break an otherwise exact
/// tie, so re-presentation preserves the seniority the batch already earned. A
/// `QueueFull` refusal never held a place to begin with.
///
/// A structural failure is returned at once,
/// because waiting on an unsatisfiable constraint or a missing executor strands
/// the agent in a queue it can never leave. [`crate::fleet::placement`] owns
/// which is which.
async fn place_and_run_batch(
    orch: &Orchestrator,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: std::sync::Arc<BatchControl>,
) -> BatchAttempts {
    let mut grant_without_result = None;
    let placed =
        place_and_run_attempts(orch, placement, batch, &control, &mut grant_without_result).await;
    BatchAttempts {
        placed,
        grant_without_result,
    }
}

/// The attempt loop behind [`place_and_run_batch`], recording into
/// `grant_without_result` every attempt a machine was granted and never answered.
async fn place_and_run_attempts(
    orch: &Orchestrator,
    mut placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    grant_without_result: &mut Option<crate::fleet::GrantWithoutResult>,
) -> PlacedBatch {
    let cancelled = &control.stop_placement;
    let request_id = placement.template.request_id.clone();
    let cancelled_batch = |residence| {
        PlacedBatch::Cell(
            Box::new(CellOutcome::Cancelled {
                request_id: request_id.clone(),
                attempt_id: String::new(),
            }),
            residence,
            Box::default(),
        )
    };
    if cancelled.is_stopped() {
        return cancelled_batch(placement.residence);
    }
    // Before the home is acquired, and therefore before anything can wait: a
    // batch whose declared executor contradicts where it must run is answered
    // now, with the contradiction, rather than after a queue it was never going
    // to leave.
    //
    // Until the home is in hand the batch is being provisioned, not waiting for
    // room, so a capacity refusal of the acquisition itself is paced but bounded
    // only by the ceiling. The batch's own wait begins with its first home.
    let mut provisioning = CapacityWait::new(None);
    let mut waiting_for_room: Option<CapacityWait> = None;
    // Learned from a home attempt placement refused because the home can never
    // hold this batch, and kept for every later attempt: a machine's size does
    // not change between them.
    let mut cannot_hold: Option<CannotHold> = None;
    // The last fence a machine refused because the residency it named had been
    // replaced, so a re-acquisition that hands back that same fence settles
    // instead of presenting the batch to the same refusal again.
    let mut superseded_fence: Option<cairn_common::executor_protocol::ResidencyFence> = None;
    // The job's home runs one batch at a time. Decide before acquiring it,
    // since acquisition itself waits on the executor for the batch in there
    // with nothing anywhere saying so (cairn/6426).
    let mut hermetic = None;
    let tenancy = match placement.environment.as_ref().map(|env| env.job_id.clone()) {
        None => None,
        Some(job_id) => loop {
            match occupancy::claim(
                &job_id,
                &request_id,
                &control.handle(),
                placement.commit_present,
            ) {
                occupancy::HomeClaim::Tenant(tenancy) => {
                    let refresh_orch = orch.clone();
                    let refresh_job = job_id.clone();
                    break Some(tenancy.refresh_on_release(move || {
                        crate::orchestrator::base_advance::refresh_vacated_job_terminals(
                            refresh_orch,
                            refresh_job,
                        );
                    }));
                }
                occupancy::HomeClaim::Elsewhere(occupant) => {
                    log::info!(
                        "run batch {request_id} has no commit_msg and its job's home is running {}; it runs on a cell of its own",
                        occupant.request_id
                    );
                    let home_machine = occupant.executor_id.clone().or_else(|| {
                        orch.fleet
                            .predicted_job_home(
                                &cairn_common::executor_protocol::ResidencyHolder::Job {
                                    job_id: job_id.clone(),
                                },
                            )
                            .map(|home| home.executor_id)
                    });
                    let home_name = home_machine
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id));
                    hermetic =
                        Some(placement.go_hermetic(&occupant, home_machine, home_name.as_deref()));
                    control.leave_home();
                    break None;
                }
                occupancy::HomeClaim::Wait(occupant) => {
                    let machine = occupant
                        .executor_id
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id));
                    let waiting = home_wait_sentence(&occupant, machine.as_deref());
                    if control.unplaced().as_deref() != Some(waiting.as_str()) {
                        log::info!("run batch {request_id} carries a commit_msg and is {waiting}");
                    }
                    control.set_waiting(waiting).await;
                    if cancelled
                        .until(occupancy::vacancy(&job_id, &request_id, HOME_WAIT_POLL))
                        .await
                        .is_none()
                    {
                        return cancelled_batch(placement.residence);
                    }
                }
            }
        },
    };
    loop {
        if cancelled.is_stopped() {
            return cancelled_batch(placement.residence);
        }
        if placement.environment.is_some() {
            control
                .set_waiting("acquiring the job's execution environment".to_string())
                .await;
        }
        let fence = match placement.environment.as_ref() {
            None => None,
            // The home is the job's, shared with its terminals, REPLs, and
            // later batches, so standing it up waits on the batch ceiling
            // rather than on this batch's declared budget. A cold cell that
            // legitimately takes minutes is then slow rather than refused, and
            // a job whose batches all declare short timeouts still gets a home:
            // an acquisition abandoned at a one-second bound is cancelled, and
            // the next batch would only start it over.
            //
            // A fresh home is acquired under what the batch's caller declared,
            // so it is never placed on a machine the batch would refuse. The
            // scratch affinity guess reaches it only as a price: the template's
            // estimate of what each machine would cost to bring current.
            //
            // That rule is for building. Rejoining a home a machine already
            // holds builds nothing, so while that is what acquisition is
            // doing the batch says what the machine is doing about it, and is
            // answered once that has outlasted its own declared bound.
            Some(environment) => match cancelled
                .until(acquire_home_reporting(
                    orch,
                    control,
                    &request_id,
                    &environment.job_id,
                    placement.capacity_wait_budget,
                    crate::fleet::residency::acquire_job_residency(
                        orch,
                        &environment.db,
                        &environment.job_id,
                        &environment.base_commit,
                        placement.ceiling_horizon_unix_ms,
                        placement.template.waiting_since_unix_ms,
                        placement.home_selector.as_ref(),
                        placement.template.scratch_sync.clone(),
                        &placement.template.required_peer_features,
                        placement.template.fenced_spawn,
                    ),
                ))
                .await
            {
                Some(Ok(fence)) => Some(fence),
                Some(Err(refusal)) if refusal.verdict.is_capacity() => {
                    control
                        .set_waiting(format!("waiting for room: {}", refusal.diagnostic))
                        .await;
                    let wait = waiting_for_room.as_mut().unwrap_or(&mut provisioning);
                    match cancelled
                        .until(wait.hold(&control.handle(), &refusal.diagnostic))
                        .await
                    {
                        Some(Ok(())) => continue,
                        Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
                        None => return cancelled_batch(placement.residence),
                    }
                }
                Some(Err(refusal)) => return PlacedBatch::NoEnvironment(refusal.diagnostic),
                None => return cancelled_batch(placement.residence),
            },
        };
        if waiting_for_room.is_none() {
            waiting_for_room = Some(placement.begin_waiting_for_room());
        }
        let home = resolve_home_executor(orch, fence.as_ref());
        if let (Some(tenancy), Some(home)) = (tenancy.as_ref(), home.as_ref()) {
            tenancy.located(&home.executor_id);
        }
        let (residence, gap) = match cancelled
            .until(placement.residence_for(orch, home.as_ref(), cannot_hold.as_ref()))
            .await
        {
            Some(Ok(decided)) => decided,
            Some(Err(refusal)) => return PlacedBatch::Refused(refusal),
            None => return cancelled_batch(placement.residence),
        };
        let drained_home = match residence {
            BatchResidence::Home => fence
                .as_ref()
                .and_then(|fence| orch.fleet.drained_home_holding(&fence.holder))
                .map(|home| home.sentence()),
            BatchResidence::Detached => None,
        };
        // Kept on a home whose executor is too old to run it, by a live
        // process, a selector naming that machine, or no machine that can: the
        // batch waits for the update and says so, and each pass decides again,
        // so it leaves as soon as nothing binds it there.
        if let Some(UpdateGap::Waits(outdated)) = &gap {
            control
                .set_waiting(format!("waiting for the job's residency: {outdated}"))
                .await;
            let wait = waiting_for_room
                .as_mut()
                .expect("the batch began waiting for room once its home was acquired");
            match cancelled
                .until(wait.hold(&control.handle(), outdated))
                .await
            {
                Some(Ok(())) => continue,
                Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
                None => return cancelled_batch(residence),
            }
        }
        let mut request = placement.attempt(home.as_ref(), fence.is_some(), residence);
        if let Some(by) = control.begin_attempt(&request.attempt_id) {
            // A cancel left to the previous attempt's publication still
            // stands once that attempt was lost: its commands do not run again.
            control.set_cancelled_by(&by);
            control.stop(orch);
            return cancelled_batch(residence);
        }
        // A batch detached because its home cannot hold it goes where placement
        // said it can be held, by pin. A pin rather than spill mobility keeps a
        // committing batch from ever being replayed on a third machine when the
        // one running it disappears.
        let detached_for_memory = cannot_hold
            .as_ref()
            .filter(|_| residence == BatchResidence::Detached);
        if let Some(cannot_hold) = detached_for_memory {
            request.pinned_executor_id = Some(cannot_hold.alternative_executor_id.clone());
        }
        // A batch that left a home too old for it goes, by the same kind of
        // pin, to the machine placement found can run it.
        let detached_for_update = match &gap {
            Some(UpdateGap::LeavesFor {
                executor_id,
                detail,
            }) if detached_for_memory.is_none() => {
                request.pinned_executor_id = Some(executor_id.clone());
                Some((
                    orch.fleet.executor_name_for_text(executor_id),
                    detail.clone(),
                ))
            }
            _ => None,
        };
        let home_name = home
            .as_ref()
            .map(|home| orch.fleet.executor_name_for_text(&home.executor_id));
        let mut attempt = batch.clone();
        attempt.execution_residency = match residence {
            BatchResidence::Home => fence,
            BatchResidence::Detached => None,
        };
        let sent_fence = attempt.execution_residency.clone();
        // Where this attempt is bound, as far as placement knows before a
        // machine claims it: what a restart's texts name the batch's machine.
        let bound = request.pinned_executor_id.clone().or_else(|| {
            (residence == BatchResidence::Home)
                .then(|| home.as_ref().map(|home| home.executor_id.clone()))
                .flatten()
        });
        if let Some(executor_id) = bound {
            control.set_placed_on(PlacedOn {
                name: orch.fleet.executor_name_for_text(&executor_id),
                executor_id,
            });
        }
        if let Err(error) = control.persist_recorded_settlement(&orch.fleet).await {
            return PlacedBatch::Refused(error);
        }
        let executed = orch
            .fleet
            .submit_run_batch(orch, request, attempt, cancelled, Some(control.clone()))
            .await;
        if let Some(diagnostic) = executed.grant_binding_retry.as_deref() {
            control
                .set_waiting(format!("waiting to bind at grant: {diagnostic}"))
                .await;
            #[cfg(any(test, feature = "test-utils"))]
            if control.grant_hooks.pace_retry().await {
                continue;
            }
            let wait = waiting_for_room
                .as_mut()
                .expect("the batch entered placement before grant");
            match cancelled
                .until(wait.hold_binding(&control.handle(), diagnostic))
                .await
            {
                Some(Ok(())) => continue,
                Some(Err(spent)) => return PlacedBatch::Refused(spent),
                None => return cancelled_batch(residence),
            }
        }
        if let Some(grant) = executed.grant_without_result {
            *grant_without_result = Some(grant);
        }
        let above_ceiling = executed.above_ceiling;
        let pace = executed.pace;
        let admission_note = executed.admission_note;
        let claimed = executed.account.placement;
        if claimed.is_some() {
            control.note_claimed();
        }
        let outcome = executed.outcome;
        if reacquire_after_superseded(&outcome, sent_fence.as_ref(), &mut superseded_fence) {
            log::info!(
                "run batch {request_id}: its job's execution environment was replaced while it waited; acquiring the current one"
            );
            continue;
        }
        if residence == BatchResidence::Home && cannot_hold.is_none() {
            if let Some(learned) = CannotHold::from_outcome(&outcome) {
                cannot_hold = Some(learned);
                continue;
            }
        }
        if !crate::fleet::placement::classify_cell_outcome(&outcome, orch.fleet.link_restoration())
            .is_capacity()
        {
            let detached_from = match residence {
                BatchResidence::Detached => home_name.as_deref(),
                BatchResidence::Home => None,
            };
            let notes = PlacementNotes {
                ran_on: ran_on_line(
                    orch,
                    claimed.as_ref(),
                    &outcome,
                    detached_from,
                    placement.node_default,
                ),
                ran_elsewhere: detached_for_memory
                    .map(|cannot_hold| {
                        cannot_hold.ran_elsewhere_note(home_name.as_deref().unwrap_or("its home"))
                    })
                    .or_else(|| {
                        detached_for_update.as_ref().map(|(alternative, detail)| {
                            outdated_home_note(
                                home_name.as_deref().unwrap_or("its home"),
                                alternative,
                                detail,
                            )
                        })
                    }),
                above_ceiling: above_ceiling.map(|above| above.note()),
                drained_home,
                scratch: None,
                // Filled at settlement, which holds what the affinity did.
                scratch_affinity: None,
                pace,
                hermetic: hermetic.clone(),
                admission: admission_note,
            };
            return PlacedBatch::Cell(Box::new(outcome), residence, Box::new(notes));
        }
        let diagnostic = match &outcome {
            CellOutcome::Unavailable { diagnostic, .. } => diagnostic.clone(),
            _ => String::new(),
        };
        let wait = waiting_for_room
            .as_mut()
            .expect("the batch began waiting for room before its first presentation");
        match cancelled
            .until(wait.hold(&control.handle(), &diagnostic))
            .await
        {
            Some(Ok(())) => {}
            Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
            None => return cancelled_batch(residence),
        }
    }
}

/// Whether an attempt the machine refused because its residency fence was
/// superseded goes around again: the loop acquires the job's current residency
/// and presents the batch under that fence. A batch waits in the queue under the
/// fence it was given, and its job's residency can be re-established meanwhile
/// (a machine that came back, a reclaimed home), so the fence it reaches the
/// machine with can be one incarnation behind.
///
/// Nothing of a superseded attempt ran, so going again is safe. It is bounded by
/// progress rather than a count: a re-acquisition that hands back the very fence
/// just refused would meet the same refusal, so that one settles, as not run.
fn reacquire_after_superseded(
    outcome: &CellOutcome,
    sent: Option<&cairn_common::executor_protocol::ResidencyFence>,
    last_refused: &mut Option<cairn_common::executor_protocol::ResidencyFence>,
) -> bool {
    let superseded = matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::ResidencySuperseded,
            ..
        }
    );
    let Some(sent) = sent.filter(|_| superseded) else {
        return false;
    };
    if last_refused.as_ref() == Some(sent) {
        return false;
    }
    *last_refused = Some(sent.clone());
    true
}

/// Correlate this batch's callback with the `run` tool call that issued it, by
/// finding that call in the current turn's transcript. Two callers share it: a
/// batch establishing a durable suspension, and a workflow run target binding
/// its delegated packet (`mcp::handlers::workflows`).
///
/// This is the identity whenever the request carries no provider tool-use id,
/// not a fallback. The Cairn-native tool loop (`backends::http_loop`) sets its
/// own id, and the MCP shim carries the provider's from `tools/call` `_meta`
/// (`claudecode/toolUseId` or Codex's `callId`); a provider that sends neither,
/// and a `cairn.run` from @cairn/sdk, arrive with none and are correlated here.
/// Requiring the transport's id is what made the grace contract unreachable in
/// production: no batch could bind a suspension to a call, every long batch fell
/// back to awaiting inline, and the cairn-cmd socket then discarded it whole at
/// grace + 60s (CAIRN-3229). `waitFor` and blocking task/question appends
/// correlate the same way.
///
/// The batch is matched semantically: both sides are parsed into [`RunPayload`]
/// and re-serialized, so a match does not rest on incidental encoding — an
/// omitted optional against an explicit null, a key order, a field added later.
/// Comparing raw JSON is what made no terminal exit wait correlate in CAIRN-3115.
///
/// Matching contents is not by itself an identity, though, and this returns a
/// [`Claim`] rather than an id for that reason. A provider can emit several `run`
/// tool uses in one assistant event — 1.8% of recorded events on this machine
/// carry two to five — and two of them may be byte-identical. Claiming the newest
/// match would then answer one call with the other's result and leave a call
/// answered twice. So the claim is exclusive (unanswered, unclaimed invocations
/// only) and a tie refuses to claim at all, which costs that batch its suspension
/// and costs no call a wrong answer.
async fn correlate_batch_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<McpCallbackRequest> {
    if request.tool_use_id.is_some() {
        return None;
    }
    let (context, db) = super::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let turn_id = super::durable_suspend::suspending_turn_id(orch, &db, &context.run_id).await?;
    let Claim::One(id) =
        claim_batch_tool_use_id(&db, &context.run_id, &turn_id, &request.payload).await
    else {
        return None;
    };
    // The stream, batch ledger, outer wait and a fence permission that takes
    // over the call must all use the same provider ID. Correlate before any
    // item can run rather than only when the batch reaches its inline limit.
    let mut request = request.clone();
    request.tool_use_id = Some(id);
    Some(request)
}

pub(super) async fn claim_batch_tool_use_id(
    db: &crate::storage::LocalDb,
    run_id: &str,
    turn_id: &str,
    payload: &serde_json::Value,
) -> Claim {
    let Some(expected) = batch_identity(payload) else {
        return Claim::None;
    };
    super::tool_use_correlation::claim_tool_use_id(db, run_id, turn_id, |name, input| {
        is_this_batchs_call(name, input, &expected)
    })
    .await
}

/// Whether a recorded tool invocation is the `run` call this batch came from.
fn is_this_batchs_call(
    name: &str,
    input: &serde_json::Value,
    expected: &serde_json::Value,
) -> bool {
    (name == "run" || name.ends_with("__run"))
        && batch_identity(input).is_some_and(|identity| &identity == expected)
}

/// A batch's identity for correlation: its payload normalized through the run
/// schema, so two spellings of the same batch compare equal and any key the
/// schema does not model cannot make them differ.
fn batch_identity(input: &serde_json::Value) -> Option<serde_json::Value> {
    let (normalized, _) = cairn_common::run_grammar::normalize_run_input(input).ok()?;
    let payload = serde_json::from_value::<RunPayload>(normalized).ok()?;
    serde_json::to_value(payload).ok()
}

/// How much of a batch label survives: long enough to name a real command,
/// short enough that a section header in a resume prompt stays a header.
const BATCH_LABEL_MAX_CHARS: usize = 60;

/// A short name for this batch, carried on its suspension so a turn resuming
/// with several parked calls can say which result answers which call.
///
/// The batch's first item is the best identity available. `description` is the
/// model's own name for the work and is preferred wherever it wrote one; the
/// rest are what the item actually is. `None` is fine — the composed prompt
/// falls back to naming it a run batch and leans on the provider call id, which
/// is unique regardless.
fn batch_label(payload: &serde_json::Value) -> Option<String> {
    let parsed = serde_json::from_value::<RunPayload>(payload.clone()).ok()?;
    let item = parsed.commands.first()?;
    let raw = item
        .description
        .as_deref()
        .or(item.command.as_deref())
        .or(item.target.as_deref())
        .or(item.interpreter.as_deref())?;
    let first_line = raw.lines().next().unwrap_or(raw).trim();
    if first_line.is_empty() {
        return None;
    }
    if first_line.chars().count() <= BATCH_LABEL_MAX_CHARS {
        return Some(first_line.to_string());
    }
    let head: String = first_line
        .chars()
        .take(BATCH_LABEL_MAX_CHARS - 1)
        .collect::<String>()
        .trim_end()
        .to_string();
    Some(format!("{head}\u{2026}"))
}

/// The room the host keeps after a `run` call's work deadline to park the call
/// and send its reply, honoring the `CAIRN_RUN_ANSWER_RESERVE_MS` dev/test
/// override the way [`run_grace_window`] honors `CAIRN_RUN_GRACE_MS`.
fn answer_reserve() -> std::time::Duration {
    std::env::var("CAIRN_RUN_ANSWER_RESERVE_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_millis)
        .unwrap_or(cairn_common::callback_contract::ANSWER_RESERVE)
}

/// How long before its answer deadline a call that cannot park gives up on
/// its batch's result and cancels it, so the cancellation still answers in
/// time.
const CANCEL_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

/// When a `run` call must do what, measured from its arrival at the host.
///
/// Tenet 1297: the call stays open for its declared need and answers in the
/// same turn; parking is the fallback; and whatever applies, the host answers
/// before the socket closes. Every await on the call's own future is bounded
/// by one of these instants.
#[derive(Clone, Copy, Debug)]
pub struct CallDeadlines {
    arrival: tokio::time::Instant,
    /// The grace window, which also caps the host items of a batch that cannot
    /// park.
    grace_window: std::time::Duration,
    /// Past this a held call arms its durable record.
    pub grace: tokio::time::Instant,
    /// Past this the call stops waiting for its batch and parks.
    work: tokio::time::Instant,
    /// The call has answered by now, whatever happened.
    answer: tokio::time::Instant,
}

impl CallDeadlines {
    fn for_request(arrival: tokio::time::Instant, request: &McpCallbackRequest) -> Self {
        use cairn_common::callback_contract::{
            effective_answer_bound, run_work_window, HostAnswerBound,
        };
        let bound = match effective_answer_bound(request) {
            HostAnswerBound::Bounded(bound) => bound,
            HostAnswerBound::Unbounded => RUN_BATCH_CEILING,
        };
        let need = run_work_window(&request.payload);
        Self::new(
            arrival,
            run_grace_window(),
            answer_reserve(),
            bound,
            (need > RUN_GRACE_WINDOW).then_some(need),
        )
    }

    /// The work window is the bound less the reserve, and never longer than
    /// the batch needs: its declared need when it declared more than grace,
    /// and otherwise grace (which a dev/test override may shorten). A sender
    /// that states a longer bound than that (the SDK) never keeps a call it
    /// could park on its socket; the extra time only lets a call that cannot
    /// park keep waiting for its batch.
    pub fn new(
        arrival: tokio::time::Instant,
        grace: std::time::Duration,
        reserve: std::time::Duration,
        bound: std::time::Duration,
        declared_need: Option<std::time::Duration>,
    ) -> Self {
        let room = bound.saturating_sub(reserve);
        let work_window = room.min(declared_need.map_or(grace, |need| need.max(grace)));
        Self {
            arrival,
            grace_window: grace,
            grace: arrival + grace.min(work_window),
            work: arrival + work_window,
            answer: arrival + bound,
        }
    }

    /// Whether the call stays on its socket past grace, under a durable hold.
    fn holds_past_grace(&self) -> bool {
        self.work > self.grace
    }
}

/// What preparation learned about a batch that decides how its call may end.
#[derive(Clone)]
struct BatchFacts {
    /// The store whose lock brackets a durable record's admission.
    store_lock: Option<std::path::PathBuf>,
    /// The batch executes on the host and holds no working tree.
    host: bool,
    /// The batch may outlive grace and so may park. A host batch of only
    /// decide or REPL items is capped at grace and never parks.
    may_park: bool,
    /// The batch runs against a pinned revision in a checkout of its own
    /// (`branch:`), so the branch moving never disturbs it.
    verdict_only: bool,
    /// When the call answers with the batch's handle instead of its result.
    background: Background,
}

/// Where a batch stands on its way to a machine, as its detached row says.
struct PlacementStage {
    /// A grant has bound the batch. Before then its durable row stays parked.
    admitted: bool,
    /// What it waits for while it is not admitted, in a sentence.
    waiting: Option<String>,
    /// The database of its detached row, once the row is written.
    row: Option<std::sync::Arc<crate::storage::LocalDb>>,
}

const SETTLE_RUNNING: u8 = 0;
const SETTLE_STARTED: u8 = 1;
const SETTLE_ABANDONED: u8 = 2;

/// What the call's future and the batch's own task share. The batch runs on
/// a task of its own from preparation through publication, so the call can
/// stop waiting for it (park, or cancel and answer) without abandoning a
/// half-settled batch.
pub struct BatchControl {
    /// The request every attempt of the batch is placed under: what a
    /// cancellation and a durable record both name.
    pub request_id: String,
    commits: bool,
    /// Wakes pre-placement waits; claimed attempts still settle from the fleet.
    pub stop_placement: crate::fleet::PlacementStop,
    /// Whether settlement (and with it publication) has begun, or the call
    /// abandoned the batch first. Exactly one of the two wins.
    settle_gate: std::sync::atomic::AtomicU8,
    facts: std::sync::Mutex<BatchFacts>,
    /// Preparation installed the execution facts needed to detach. The one
    /// call owner may begin steering before placement grants a machine.
    prepared_for_steering: tokio::sync::Notify,
    /// The verdict settlement reached, for a result that reaches its job as a
    /// notice rather than on its call.
    verdict: std::sync::Mutex<Option<String>>,
    snapshot_attribution: std::sync::Arc<std::sync::Mutex<Option<SnapshotAttribution>>>,
    interrupter: std::sync::Mutex<Option<Interrupter>>,
    phases: std::sync::Mutex<(std::time::Instant, Vec<(&'static str, std::time::Duration)>)>,
    /// What a durable record of this batch carries so a later runner process
    /// can settle it; `None` for a host batch, which cannot outlive one.
    persisted: std::sync::Mutex<Option<PersistedSettlement>>,
    /// The execution base fixed atomically with the durable grant.
    bound: std::sync::OnceLock<super::branch::BranchResolution>,
    pending_grant: std::sync::Mutex<Option<PendingGrant>>,
    stage: std::sync::Mutex<PlacementStage>,
    /// Serializes grant binding with a call recording its durable batch.
    record_gate: tokio::sync::Mutex<()>,
    /// A machine claimed one of the batch's attempts, so it may have run.
    ever_claimed: std::sync::atomic::AtomicBool,
    /// What it was waiting on when it was stopped, taken before the fleet
    /// withdraws its request, because the withdrawal forgets the declines.
    stopped_unplaced: std::sync::Mutex<Option<String>>,
    /// The job the batch runs for and its home, once its run context has
    /// resolved: what a cancel's authority check and the executor page name.
    owner: std::sync::Mutex<Option<detached::BatchOwner>>,
    /// Its items' headers and which of them are running, for a reader asking
    /// how long the batch will hold its branch.
    items: std::sync::Mutex<ItemProgress>,
    /// The principal that cancelled this one batch ([`cancel::cancel_batch`]),
    /// which its cancelled result names.
    cancelled_by: std::sync::Mutex<Option<DurableCancel>>,
    /// What this runner's object server has observed of the batch's result
    /// upload. It names the phase only: whether a commit stands is the
    /// machine's terminal outcome's to say.
    publication: std::sync::Mutex<Option<detached::BatchProgress>>,
    /// Who ended the call's inline wait for its write checks, once a cancel
    /// has: the batch has published by then, so the cancel can end only the
    /// wait, never the commit ([`Self::end_check_wait`]).
    check_wait_ended: tokio::sync::watch::Sender<Option<String>>,
    /// A cancel that arrived once the upload was observed (or settlement had
    /// begun) and so was not sent, for a batch with no detached row to carry
    /// it; its result's text says so. The principal is kept so that a retry
    /// after this attempt is lost is cancelled rather than run.
    late_cancel: std::sync::Mutex<Option<(String, String)>>,
    /// The attempt now placed. Publication observed for another attempt is
    /// not this one's phase.
    attempt: std::sync::Mutex<Option<String>>,
    /// When the call arrived (unix milliseconds), which its timeouts and the
    /// batch ceiling are measured from.
    arrived_ms: i64,
    /// The request's durable lifecycle row ([`ledger`]).
    ledger: ledger::Ledger,
    /// Fired once preparation finds an item that asked for `background:
    /// true`, so the call answers with the handle at once rather than at its
    /// window ([`Background::Now`]).
    backgrounded: tokio::sync::Notify,
    /// The steered message that asked the open call to answer now.
    steered_by: std::sync::Mutex<Option<SetAside>>,
    /// Fired with `steered_by`, so the call's wait answers with the handle.
    steered: tokio::sync::Notify,
    #[cfg(any(test, feature = "test-utils"))]
    grant_hooks: GrantTestHooks,
}

/// How long a machine that claimed a batch waits, holding its resources, for
/// the runner to bind the batch's branch before the claim is withdrawn.
pub(crate) const GRANT_BINDING_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// Test hands on the two clocks a grant timeout races: the durable bind's
/// database COMMIT, and the dispatcher's [`GRANT_BINDING_BUDGET`]. Each is
/// armed once and consumed by the next bind or budget. The COMMIT gate injects
/// a pending operation around the real write; it does not interrupt the
/// engine's own COMMIT.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub(crate) struct GrantTestHooks {
    commit: std::sync::Mutex<Option<CommitGate>>,
    budget: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    retry: std::sync::Mutex<Option<RetryGate>>,
}

/// Replaces the capacity pause before a grant-binding retry: `paused` fires
/// once the restored batch is between attempts, and it re-enters placement
/// when `resume` is sent.
#[cfg(any(test, feature = "test-utils"))]
struct RetryGate {
    paused: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(any(test, feature = "test-utils"))]
struct CommitGate {
    reached: tokio::sync::oneshot::Sender<()>,
    outcome: tokio::sync::oneshot::Receiver<BindCommit>,
    landed: LandedGate,
}

#[cfg(any(test, feature = "test-utils"))]
struct LandedGate {
    landed: tokio::sync::oneshot::Sender<()>,
    observe: tokio::sync::oneshot::Receiver<()>,
}

/// Whether a gated bind's COMMIT reaches the database.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindCommit {
    Lands,
    Fails,
}

/// The test's side of a gated bind: `reached` fires once the bind is at its
/// COMMIT and is waiting on `outcome`; after a landed COMMIT, `landed` fires
/// and the bind does not return to its awaiter until `observe` is sent.
#[cfg(any(test, feature = "test-utils"))]
pub(crate) struct BindCommitProbe {
    pub reached: tokio::sync::oneshot::Receiver<()>,
    pub outcome: tokio::sync::oneshot::Sender<BindCommit>,
    pub landed: tokio::sync::oneshot::Receiver<()>,
    pub observe: tokio::sync::oneshot::Sender<()>,
}

#[cfg(any(test, feature = "test-utils"))]
impl GrantTestHooks {
    /// `Err` when the armed COMMIT is told not to land.
    async fn before_commit(&self) -> Result<Option<LandedGate>, ()> {
        let gate = self.commit.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(gate) = gate else {
            return Ok(None);
        };
        let _ = gate.reached.send(());
        match gate.outcome.await {
            Ok(BindCommit::Lands) => Ok(Some(gate.landed)),
            _ => Err(()),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl GrantTestHooks {
    /// `true` when an armed gate stood in for the capacity pause.
    async fn pace_retry(&self) -> bool {
        let gate = self.retry.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(gate) = gate else {
            return false;
        };
        let _ = gate.paused.send(());
        let _ = gate.resume.await;
        true
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl LandedGate {
    async fn hold(self) {
        let _ = self.landed.send(());
        let _ = self.observe.await;
    }
}

/// A durable bind whose dispatcher has not yet accepted the grant. A timeout
/// withdraws the machine first, then drains the database commit and undoes this
/// candidate before another placement can start.
struct PendingGrant {
    resolution: Option<super::branch::BranchResolution>,
    settlement: PersistedSettlement,
}

/// What a batch's items are doing, as its own task and its machine report.
#[derive(Default)]
struct ItemProgress {
    headers: Vec<String>,
    /// Running items: index and start (Unix milliseconds).
    running: Vec<(usize, i64)>,
    /// Items reported finished. Once every item has, the batch's commands are
    /// over and only its result publication remains.
    finished: std::collections::BTreeSet<usize>,
    /// The latest progress line each running MCP-tool item's server reported.
    notes: std::collections::BTreeMap<usize, String>,
    /// A sequential batch that stops at its first failure: a failed item is
    /// its last command, and the skipped items never report. A parallel batch
    /// runs every item whatever fails, so it waits for all of them.
    stops_at_first_failure: bool,
}

impl BatchControl {
    /// The batch's handle, which reads its whole lifecycle, as its owner's
    /// reader resolves it ([`detached::batch_handle`]).
    pub fn handle(&self) -> String {
        let home = self.owner().and_then(|owner| owner.home);
        detached::batch_handle(home.as_deref(), self.ledger.number(), &self.request_id)
    }

    pub fn new(commits: bool) -> std::sync::Arc<Self> {
        Self::with_request_id(&Uuid::new_v4().to_string(), commits)
    }

    fn with_request_id(request_id: &str, commits: bool) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            request_id: request_id.to_string(),
            commits,
            stop_placement: crate::fleet::PlacementStop::default(),
            settle_gate: std::sync::atomic::AtomicU8::new(SETTLE_RUNNING),
            facts: std::sync::Mutex::new(BatchFacts {
                store_lock: None,
                host: false,
                may_park: true,
                verdict_only: false,
                background: Background::Never,
            }),
            prepared_for_steering: tokio::sync::Notify::new(),
            verdict: std::sync::Mutex::new(None),
            snapshot_attribution: Default::default(),
            interrupter: std::sync::Mutex::new(None),
            phases: std::sync::Mutex::new((std::time::Instant::now(), Vec::new())),
            persisted: std::sync::Mutex::new(None),
            bound: std::sync::OnceLock::new(),
            pending_grant: std::sync::Mutex::new(None),
            // Admitted until a routed placement says otherwise: only that path
            // has a stage before a machine.
            stage: std::sync::Mutex::new(PlacementStage {
                admitted: true,
                waiting: None,
                row: None,
            }),
            record_gate: tokio::sync::Mutex::new(()),
            ever_claimed: std::sync::atomic::AtomicBool::new(false),
            stopped_unplaced: std::sync::Mutex::new(None),
            owner: std::sync::Mutex::new(None),
            items: std::sync::Mutex::new(ItemProgress::default()),
            cancelled_by: std::sync::Mutex::new(None),
            publication: std::sync::Mutex::new(None),
            check_wait_ended: tokio::sync::watch::Sender::new(None),
            late_cancel: std::sync::Mutex::new(None),
            attempt: std::sync::Mutex::new(None),
            arrived_ms: chrono::Utc::now().timestamp_millis(),
            ledger: ledger::Ledger::default(),
            backgrounded: tokio::sync::Notify::new(),
            steered_by: std::sync::Mutex::new(None),
            steered: tokio::sync::Notify::new(),
            #[cfg(any(test, feature = "test-utils"))]
            grant_hooks: GrantTestHooks::default(),
        })
    }

    /// Ask this batch's open call to answer now with the batch's handle, for
    /// `message`, when its batch can run on detached: a routed batch, queued
    /// or running, whichever machine it is bound for, or a host batch with an
    /// item allowed past the window (an MCP-tool, response or model
    /// `complete`/`image`/`speak` item), whose task runs on exactly as one
    /// that went to the background does ([`Self::steerable`]). A host batch
    /// of only items capped at the window keeps its call, which answers
    /// within that window; `Err` says so, for the sender. The end of the
    /// call's turn detaches every batch: no tool boundary is left for the
    /// call to reach, so its answer within the window would reach nobody, and
    /// only the detached row's notice carries its result.
    fn steer(&self, cause: &SetAside) -> Result<(), &'static str> {
        if !self.steerable() && matches!(cause, SetAside::Message(_)) {
            return Err(UNSTEERED_CAPPED_HOST_BATCH);
        }
        *self.steered_by.lock().unwrap_or_else(|p| p.into_inner()) = Some(cause.clone());
        self.steered.notify_one();
        Ok(())
    }

    /// Whether a steered message may answer this batch's call early: every
    /// batch that may park, which is every one but a host batch of only items
    /// capped at the window (decide, embed and REPL items).
    fn steerable(&self) -> bool {
        self.facts().may_park
    }

    /// Take a detached row that a steered message wrote for this batch while its
    /// call was parked, so the batch's own admission moves it from parked to
    /// running. A batch admitted between that write and this one is admitted
    /// here instead, exactly as [`record_detached`] does for a row it writes.
    pub(crate) async fn adopt_converted_row(&self, db: std::sync::Arc<crate::storage::LocalDb>) {
        if self.row_written(db.clone()) {
            self.mark_row_admitted(&db).await;
        }
    }

    fn steered_by(&self) -> Option<SetAside> {
        self.steered_by
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// How the call ended, as the request ledger records it. A parked call
    /// has not ended: its resumed turn is the end.
    fn record_end(&self, outcome: AnswerOutcome, output_bytes: usize) {
        use ledger::End;
        let (end, detail) = match outcome {
            AnswerOutcome::Parked => return,
            AnswerOutcome::Detached => (End::Detached, None),
            AnswerOutcome::Cancelled => (
                End::Cancelled,
                Some(match self.cancelled() {
                    Some(cancel) => format!("by {}", cancel.by),
                    None => "by Cairn, so its call could answer in time".to_string(),
                }),
            ),
            AnswerOutcome::Refused | AnswerOutcome::Error => (End::Refused, self.ledger.refusal()),
            AnswerOutcome::Answered | AnswerOutcome::Held => {
                match (self.cancelled(), self.ledger.refusal()) {
                    (Some(cancel), _) => (End::Cancelled, Some(format!("by {}", cancel.by))),
                    (None, Some(refusal)) => (End::Refused, Some(refusal)),
                    (None, None) => (End::Answered, None),
                }
            }
        };
        self.ledger.end(end, detail, Some(output_bytes));
    }

    pub fn set_owner(&self, owner: detached::BatchOwner) {
        *self.owner.lock().unwrap_or_else(|p| p.into_inner()) = Some(owner);
    }

    fn owner(&self) -> Option<detached::BatchOwner> {
        self.owner.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn set_items(&self, headers: Vec<String>) {
        self.items.lock().unwrap_or_else(|p| p.into_inner()).headers = headers;
    }

    pub fn item_started(&self, index: usize, at_ms: i64) {
        let mut items = self.items.lock().unwrap_or_else(|p| p.into_inner());
        if !items.running.iter().any(|(running, _)| *running == index) {
            items.running.push((index, at_ms));
            self.ledger.look();
        }
    }

    fn item_progress(&self, index: usize, line: String) {
        self.items
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .notes
            .insert(index, line);
    }

    fn set_stops_at_first_failure(&self, stops: bool) {
        self.items
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .stops_at_first_failure = stops;
    }

    /// A new attempt is placed: it runs the commands again, so nothing the
    /// previous attempt reported about its commands or its upload holds. Returns
    /// the principal of a cancel that was left to the previous attempt's
    /// publication, which now cancels this attempt instead.
    fn begin_attempt(&self, attempt_id: &str) -> Option<String> {
        let mut attempt = self.attempt.lock().unwrap_or_else(|p| p.into_inner());
        *attempt = Some(attempt_id.to_owned());
        *self.publication.lock().unwrap_or_else(|p| p.into_inner()) = None;
        {
            let mut items = self.items.lock().unwrap_or_else(|p| p.into_inner());
            items.running.clear();
            items.finished.clear();
            items.notes.clear();
        }
        self.late_cancel
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .map(|(by, _)| by)
    }

    fn item_finished(&self, index: usize, succeeded: bool) {
        let commands_ended = {
            let mut items = self.items.lock().unwrap_or_else(|p| p.into_inner());
            items.running.retain(|(running, _)| *running != index);
            items.finished.insert(index);
            items.notes.remove(&index);
            !items.headers.is_empty()
                && items.running.is_empty()
                && ((items.stops_at_first_failure && !succeeded)
                    || (0..items.headers.len()).all(|item| items.finished.contains(&item)))
        };
        if commands_ended {
            let mut publication = self.publication.lock().unwrap_or_else(|p| p.into_inner());
            if publication.is_none() {
                *publication = Some(detached::BatchProgress::Publishing {
                    delta_bytes: None,
                    since_ms: chrono::Utc::now().timestamp_millis(),
                });
            }
        }
    }

    /// Whether the batch is known to be past its commands: every item reported
    /// finished, or its result upload was seen.
    fn commands_ended(&self) -> bool {
        self.publication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }

    /// Record the result upload the object server observed. A record, never a
    /// gate: it decides nothing about whether the result publishes.
    fn note_publishing(&self, observed: &crate::fleet::ObservedPublication) {
        // Keep the attempt pinned until its phase is recorded: a retry must
        // not reset between the identity check and this publication write.
        let attempt = self.attempt.lock().unwrap_or_else(|p| p.into_inner());
        if attempt
            .as_deref()
            .is_some_and(|attempt| attempt != observed.attempt_id)
        {
            return;
        }
        let mut publication = self.publication.lock().unwrap_or_else(|p| p.into_inner());
        // The phase began when the last command finished, if that was seen.
        let since_ms = match publication.as_ref() {
            Some(detached::BatchProgress::Publishing { since_ms, .. }) => *since_ms,
            _ => observed.since_ms,
        };
        *publication = Some(detached::BatchProgress::Publishing {
            delta_bytes: observed.delta_bytes,
            since_ms,
        });
    }

    fn record_late_cancel(&self, by: &str, note: String) {
        let mut late = self.late_cancel.lock().unwrap_or_else(|p| p.into_inner());
        if late.is_none() {
            *late = Some((by.to_owned(), note));
        }
    }

    fn late_cancel_note(&self) -> Option<String> {
        self.late_cancel
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|(_, note)| note.clone())
    }

    /// Whether its commit barrier has finished and released its branch, so all
    /// that is left is its call's wait for write checks.
    fn published(&self) -> bool {
        matches!(
            *self.publication.lock().unwrap_or_else(|p| p.into_inner()),
            Some(detached::BatchProgress::AwaitingWriteChecks { .. })
        )
    }

    /// End the call's inline wait for its write checks on behalf of `by`.
    /// `false` when the batch has not published, so there is no such wait to
    /// end. The first principal is kept.
    fn end_check_wait(&self, by: &str) -> bool {
        if !self.published() {
            return false;
        }
        self.check_wait_ended.send_if_modified(|ended| {
            if ended.is_some() {
                return false;
            }
            *ended = Some(by.to_owned());
            true
        });
        true
    }

    /// Resolves with the principal once [`Self::end_check_wait`] has run,
    /// whether before or after this was first polled.
    async fn check_wait_ended(&self) -> String {
        let mut ended = self.check_wait_ended.subscribe();
        let by = ended
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|by| by.clone());
        match by {
            Some(by) => by,
            // The sender lives on `self`, so it cannot close while borrowed.
            None => std::future::pending().await,
        }
    }

    /// Whether settlement, and with it any commit, has begun.
    fn settling(&self) -> bool {
        self.settle_gate.load(std::sync::atomic::Ordering::SeqCst) == SETTLE_STARTED
    }

    fn set_cancelled_by(&self, by: &str) {
        let mut cancelled = self.cancelled_by.lock().unwrap_or_else(|p| p.into_inner());
        if cancelled.is_none() {
            *cancelled = Some(DurableCancel::now(by));
        }
    }

    /// The principal's cancel, as a durable record of this batch carries it.
    pub fn cancelled(&self) -> Option<DurableCancel> {
        self.cancelled_by
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The detail a batch cancelled by a principal settles with, so its call
    /// resumes saying who ended it.
    fn cancelled_detail(&self) -> Option<String> {
        self.cancelled()
            .map(|cancel| cancel.detail(self.commits, self.never_placed().is_some()))
    }

    /// The verdict settlement reached, once it has.
    fn settled_verdict(&self) -> Option<String> {
        self.verdict
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Where the batch stands now: settling, waiting for a machine, the item
    /// a machine (or the host loop) reports running, or placed with none
    /// reported yet.
    fn progress(&self, fleet: &crate::fleet::Fleet) -> detached::BatchProgress {
        use detached::BatchProgress;
        if let Some(publishing) = self
            .publication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return publishing;
        }
        if self.settling() {
            return BatchProgress::Settling;
        }
        if let Some(waiting) = self.unplaced() {
            return BatchProgress::Queued {
                waiting: fleet.unplaced_wait(&self.request_id).unwrap_or(waiting),
            };
        }
        {
            let items = self.items.lock().unwrap_or_else(|p| p.into_inner());
            match items.running.as_slice() {
                [] => {}
                [(index, since_ms)] => {
                    return BatchProgress::Running {
                        index: *index,
                        total: items.headers.len().max(index + 1),
                        header: items.headers.get(*index).cloned().unwrap_or_default(),
                        since_ms: *since_ms,
                        note: items.notes.get(index).cloned(),
                    }
                }
                many => {
                    return BatchProgress::Parallel {
                        running: many.len(),
                        total: items.headers.len().max(many.len()),
                        since_ms: many.iter().map(|(_, since)| *since).min().unwrap_or(0),
                        note: many
                            .iter()
                            .filter_map(|(index, _)| {
                                items.notes.get(index).map(|note| (*index, note.clone()))
                            })
                            .min_by_key(|(index, _)| *index),
                    }
                }
            }
        }
        if let Some((on, preparation)) = fleet.observed_preparation(&self.request_id) {
            return BatchProgress::Preparing { on, preparation };
        }
        if let Some(executor_id) = fleet.claimed_executor_of(&self.request_id) {
            return BatchProgress::Placed {
                on: fleet.executor_name_for_text(&executor_id),
            };
        }
        if let Some(waiting) = fleet.unplaced_wait(&self.request_id) {
            return BatchProgress::Queued { waiting };
        }
        BatchProgress::InRunner
    }

    fn stage(&self) -> std::sync::MutexGuard<'_, PlacementStage> {
        self.stage.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn note_claimed(&self) {
        self.ever_claimed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Record, once, where the batch stood when it was stopped: claimed by a
    /// machine, or the wait it had not got past (the fleet queue's account of
    /// an admitted request, or the stage's own of one not yet admitted).
    fn note_stopped(&self, fleet: &crate::fleet::Fleet) {
        if fleet.claimed_executor_of(&self.request_id).is_some() {
            self.note_claimed();
            return;
        }
        let wait = fleet
            .unplaced_wait(&self.request_id)
            .or_else(|| self.unplaced())
            .unwrap_or_else(|| "not yet in the placement queue".to_string());
        let mut stopped = self
            .stopped_unplaced
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if stopped.is_none() {
            *stopped = Some(wait);
        }
    }

    /// What the batch was waiting on when it was stopped, when no machine had
    /// ever claimed it: evidence that none of its commands ran.
    fn never_placed(&self) -> Option<String> {
        if self.ever_claimed.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        self.stopped_unplaced
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Copy the settled comparison after a late detachment has written its row.
    async fn persist_snapshot(&self, db: &crate::storage::LocalDb) {
        let attribution = self.snapshot_attribution.lock().unwrap().clone();
        if let Some(attribution) = attribution {
            if let Err(error) = detached::record_snapshot(db, &self.request_id, &attribution).await
            {
                log::warn!("could not persist batch snapshot attribution: {error}");
            }
        }
    }

    /// The verdict and output a detached batch's row settles with. A batch
    /// stopped before any machine claimed it settles as never placed, naming
    /// what it waited on, rather than as an unexplained cancellation.
    fn detached_settlement(&self, text: &str) -> (String, String) {
        if text.starts_with(RUN_CANCELLED) {
            if let Some(wait) = self.never_placed() {
                return (
                    format!("it was never placed ({wait})"),
                    format!("{text}\n\nNo machine ever claimed this batch, so none of its commands ran and it committed nothing. When it was stopped it was {wait}."),
                );
            }
        }
        (self.verdict_for(text), text.to_string())
    }

    /// The batch starts toward a machine, waiting for `waiting`, in the job's
    /// home or not.
    pub fn begin_placement(&self, waiting: String) {
        let mut stage = self.stage();
        stage.admitted = false;
        stage.waiting = Some(waiting);
    }

    /// [`Self::unplaced`], for a reader outside this module.
    pub(crate) fn unplaced_wait(&self) -> Option<String> {
        self.unplaced()
    }

    /// What the batch waits for, while no machine has it.
    fn unplaced(&self) -> Option<String> {
        let stage = self.stage();
        (!stage.admitted).then(|| {
            stage
                .waiting
                .clone()
                .unwrap_or_else(|| "waiting to be placed".to_string())
        })
    }

    /// Restate what the unplaced batch waits for, on its row too.
    pub(crate) async fn set_waiting(&self, waiting: String) {
        let row = {
            let mut stage = self.stage();
            if stage.admitted || stage.waiting.as_deref() == Some(waiting.as_str()) {
                return;
            }
            stage.waiting = Some(waiting.clone());
            stage.row.clone()
        };
        if let Some(db) = row {
            detached::note_waiting(&db, &self.request_id, &waiting).await;
        }
    }

    /// The batch runs on a cell of its own, not in the job's home.
    fn leave_home(&self) {
        if let Some(persisted) = self
            .persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            persisted.detached = true;
        }
    }

    async fn mark_row_admitted(&self, db: &crate::storage::LocalDb) {
        if let Err(error) = detached::mark_admitted(db, &self.request_id, self.holds_branch()).await
        {
            log::warn!(
                "parked run batch {} was admitted but its row still reads parked: {error}",
                self.request_id
            );
        }
    }

    /// Remember the detached row's database. `true` when the batch was
    /// admitted by now, so a row written as parked must be admitted by the
    /// writer: the batch's own admission found no row to update.
    fn row_written(&self, db: std::sync::Arc<crate::storage::LocalDb>) -> bool {
        let mut stage = self.stage();
        stage.row = Some(db);
        stage.admitted
    }

    pub fn recorded_db(&self) -> Option<std::sync::Arc<crate::storage::LocalDb>> {
        self.stage().row.clone()
    }

    /// Bind before the executor receives any authority to run. The short outer
    /// dispatch budget covers resolution and recording; fair lock queues share
    /// a shorter deadline so cleanup retains time within the provisioning ticket.
    pub(crate) async fn bind_at_grant(
        &self,
        orch: &Orchestrator,
        request: &mut CellRequest,
    ) -> Result<(), crate::fleet::GrantBindingError> {
        use crate::fleet::GrantBindingError::{Permanent, Retry};
        // Leave time for durable cleanup inside the outer claiming-machine budget.
        // Both fair queues share this deadline, including pre-lock lookup time.
        let queue_deadline = tokio::time::Instant::now()
            + GRANT_BINDING_BUDGET.saturating_sub(std::time::Duration::from_secs(1));
        let remaining = || queue_deadline.saturating_duration_since(tokio::time::Instant::now());
        let _record = self.record_gate.lock().await;
        let mut persisted = self
            .persisted_for_record(&orch.fleet)
            .ok_or_else(|| Permanent("The batch has no settlement to bind.".into()))?;
        let facts = self.facts();
        // Ambient and explicit/service-branch runs keep their prepared input.
        // A commit_msg alone does not give them a managed publication coordinate.
        let commits = super::durable_suspend::run_batch_holds_branch(self.commits, facts.host)
            && facts.store_lock.is_some()
            && !facts.verdict_only;
        let location = if commits {
            Some(
                super::branch::resolve_current_for_read(orch, &persisted.request)
                    .await
                    .map_err(Permanent)?,
            )
        } else {
            None
        };
        let _reservation = match location.as_ref() {
            Some(location) => Some(
                orch.reserve_branches(
                    &location.repository_path,
                    &[&location.rev],
                    "run batch grant",
                    remaining(),
                )
                .await
                .map_err(Retry)?,
            ),
            None => None,
        };
        let _guard = match location.as_ref() {
            Some(location) => Some(
                orch.acquire_jj_store_lock_with_timeout(
                    &location.repository_path,
                    crate::orchestrator::StoreLockClass::Foreground,
                    "run batch grant",
                    Some(remaining()),
                )
                .await
                .map_err(|()| Retry("The project's store is busy at grant.".into()))?,
            ),
            None => None,
        };
        let bound = match location {
            Some(location) => {
                let bound = match self.bound.get() {
                    Some(bound) => bound.clone(),
                    None => super::branch::resolve_current_for_read(orch, &persisted.request)
                        .await
                        .map_err(Permanent)?,
                };
                if bound.repository_path != location.repository_path || bound.rev != location.rev {
                    return Err(Permanent(
                        "The run's branch coordinate changed before grant; nothing ran.".into(),
                    ));
                }
                persisted.resolution = Some(PersistedResolution {
                    project_id: bound.project_id.clone(),
                    repository_path: bound.repository_path.clone(),
                    object_repository_path: bound.object_repository_path.clone(),
                    rev: bound.rev.clone(),
                    commit_id: bound.commit_id.clone(),
                    default_commit_id: bound.default_commit_id.clone(),
                    default_branch: bound.default_branch.clone(),
                });
                if let Some(routed) = persisted.routed_request.as_mut() {
                    routed.base_commit = bound.commit_id.clone();
                }
                Some(bound)
            }
            None => None,
        };
        persisted
            .granted_ms
            .get_or_insert_with(|| chrono::Utc::now().timestamp_millis());
        *self.pending_grant.lock().unwrap_or_else(|p| p.into_inner()) = Some(PendingGrant {
            resolution: bound.clone(),
            settlement: persisted.clone(),
        });
        if let Some(db) = self.recorded_db() {
            let json = serde_json::to_string(&persisted)
                .map_err(|error| Permanent(format!("Could not serialize grant: {error}")))?;
            #[cfg(any(test, feature = "test-utils"))]
            let landed = self
                .grant_hooks
                .before_commit()
                .await
                .map_err(|()| Retry("the grant's database commit did not land".into()))?;
            if !detached::bind_granted(&db, &self.request_id, commits, &json)
                .await
                .map_err(Retry)?
            {
                return Err(Permanent(
                    "The batch was retired before grant; nothing ran.".into(),
                ));
            }
            #[cfg(any(test, feature = "test-utils"))]
            if let Some(landed) = landed {
                landed.hold().await;
            }
        } else if commits {
            return Err(Permanent(
                "The committing batch has no durable row at grant.".into(),
            ));
        }
        if let Some(bound) = bound {
            request.base_commit = bound.commit_id;
        }
        Ok(())
    }

    /// Resolves when the claiming machine has waited [`GRANT_BINDING_BUDGET`]
    /// for this batch's bind; dispatch then withdraws the claim.
    pub(crate) async fn grant_binding_budget(&self) {
        #[cfg(any(test, feature = "test-utils"))]
        {
            let held = self
                .grant_hooks
                .budget
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            if let Some(expire) = held {
                if expire.await.is_err() {
                    std::future::pending::<()>().await;
                }
                return;
            }
        }
        tokio::time::sleep(GRANT_BINDING_BUDGET).await;
    }

    /// Gate this batch's next durable bind at its COMMIT.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn gate_bind_commit_for_test(&self) -> BindCommitProbe {
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (outcome, outcome_rx) = tokio::sync::oneshot::channel();
        let (landed_tx, landed) = tokio::sync::oneshot::channel();
        let (observe, observe_rx) = tokio::sync::oneshot::channel();
        *self
            .grant_hooks
            .commit
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(CommitGate {
            reached: reached_tx,
            outcome: outcome_rx,
            landed: LandedGate {
                landed: landed_tx,
                observe: observe_rx,
            },
        });
        BindCommitProbe {
            reached,
            outcome,
            landed,
            observe,
        }
    }

    /// Hold the next grant-binding retry between attempts: the returned
    /// receiver fires once it is paused, and the sender lets it re-enter
    /// placement.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn hold_grant_retry_for_test(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (paused_tx, paused) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *self
            .grant_hooks
            .retry
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(RetryGate {
            paused: paused_tx,
            resume: resume_rx,
        });
        (paused, resume)
    }

    /// Replace the next binding budget with one that expires when the
    /// returned sender fires (and never, if it is dropped).
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn hold_grant_budget_for_test(&self) -> tokio::sync::oneshot::Sender<()> {
        let (expire, held) = tokio::sync::oneshot::channel();
        *self
            .grant_hooks
            .budget
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(held);
        expire
    }

    /// Accept in the same poll that observed the completed bind, before Granted.
    /// A machine claimed this batch at `reservation`
    /// ([`ledger::Ledger::claimed`]).
    pub(crate) fn record_claim(
        &self,
        reservation: &cairn_common::executor_protocol::ResourceReservation,
    ) {
        self.ledger.claimed(reservation);
    }

    /// The claimed attempt's result reached the runner
    /// ([`ledger::Ledger::released`]).
    pub(crate) fn record_release(&self, alone_waited_ms: Option<u64>) {
        self.ledger.released(alone_waited_ms);
    }

    pub(crate) fn accept_grant(&self) {
        let pending = self
            .pending_grant
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("only a completed durable bind can be accepted");
        if let Some(bound) = pending.resolution {
            let _ = self.bound.set(bound);
        }
        self.set_persisted(pending.settlement);
        let mut stage = self.stage();
        stage.admitted = true;
        stage.waiting = None;
        drop(stage);
        self.note_claimed();
    }

    /// A dropped database COMMIT can still commit. Dispatch therefore drains
    /// its bind after withdrawing the machine and restores this ungranted row
    /// before retrying. A previous real grant keeps its original authority.
    pub(crate) async fn discard_ungranted(&self, orch: &Orchestrator) -> Result<(), String> {
        let _record = self.record_gate.lock().await;
        let pending = self
            .pending_grant
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if pending.is_none() || self.bound.get().is_some() {
            return Ok(());
        }
        if let Some(db) = self.recorded_db() {
            let json = serde_json::to_string(&self.persisted())
                .map_err(|error| format!("Could not serialize ungranted settlement: {error}"))?;
            detached::discard_granted(orch, &db, &self.request_id, &json).await?;
        }
        Ok(())
    }

    /// Only a granted committing batch holds its execution base.
    fn holds_branch(&self) -> bool {
        super::durable_suspend::run_batch_holds_branch(self.commits, self.facts().host)
            && self.bound.get().is_some()
    }

    /// Enrich the parked record before placement. Grant rewrites this snapshot
    /// with the bound execution base atomically with its running authority.
    async fn persist_recorded_settlement(&self, fleet: &crate::fleet::Fleet) -> Result<(), String> {
        let Some(db) = self.recorded_db() else {
            return Ok(());
        };
        let json = serde_json::to_string(&self.persisted_for_record(fleet))
            .map_err(|error| format!("Could not record run settlement: {error}"))?;
        let changed = db.execute(
            "UPDATE run_batch_detached SET settlement_json=?2 WHERE request_id=?1 AND state IN ('parked','running')",
            (self.request_id.clone(), json),
        )
        .await
        .map_err(|error| format!("Could not record run settlement before placement: {error}"))?;
        if changed == 0 {
            return Err("This batch's durable authority was retired before placement; nothing was dispatched.".into());
        }
        // The rewrite replaced the whole settlement with a snapshot taken
        // before it, and a cancel in between found no settlement to patch.
        self.flush_admitted_cancel_notes(&db).await;
        Ok(())
    }

    fn set_persisted(&self, persisted: PersistedSettlement) {
        *self.persisted.lock().unwrap_or_else(|p| p.into_inner()) = Some(persisted);
    }

    fn set_placed_on(&self, placed: PlacedOn) {
        if let Some(persisted) = self
            .persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            persisted.placed_on = Some(placed);
        }
    }

    /// The settlement's data half as it stands now, placement included.
    fn persisted(&self) -> Option<PersistedSettlement> {
        self.persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The data half a durable row records. Placement names the machine only
    /// when it binds the batch itself (a pin, the job's home); otherwise this
    /// names the machine that has claimed the batch's attempt by now.
    fn persisted_for_record(&self, fleet: &crate::fleet::Fleet) -> Option<PersistedSettlement> {
        let mut persisted = self.persisted()?;
        if persisted.placed_on.is_none() {
            persisted.placed_on = fleet
                .claimed_executor_of(&self.request_id)
                .map(|executor_id| PlacedOn {
                    name: fleet.executor_name_for_text(&executor_id),
                    executor_id,
                });
        }
        // Cancels this task already holds belong to a record written after
        // them, so a later runner adopting the result still names them.
        if persisted.late_cancel.is_none() {
            persisted.late_cancel = self.late_cancel_note();
        }
        if persisted.cancelled.is_none() {
            persisted.cancelled = self.cancelled();
        }
        Some(persisted)
    }

    // A cancel can arrive after a durable snapshot but before its insert.
    // Re-read after insertion: earlier cancels are copied here, and later
    // cancels can already patch the row themselves.
    async fn persist_cancel_notes(&self, db: &crate::storage::LocalDb) -> Result<(), String> {
        if let Some(note) = self.late_cancel_note() {
            detached::note_on_settlement(
                db,
                &self.request_id,
                detached::SettlementNote::LateCancel(note),
            )
            .await
            .map_err(|error| format!("persist late cancel: {error}"))?;
        }
        if let Some(cancel) = self.cancelled() {
            detached::record_cancel(db, &self.request_id, &cancel).await?;
        }
        Ok(())
    }

    /// Flush cancel notes onto records that already admitted this batch. The
    /// admitting write holds the batch's authority, so a failed flush never
    /// revokes it: the notes are retried, stay in memory for the live
    /// settlement, and are re-flushed by the settlement write before placement.
    /// Only a restart before then loses who cancelled.
    async fn flush_admitted_cancel_notes(&self, db: &crate::storage::LocalDb) {
        let mut attempt = 1;
        loop {
            let Err(error) = self.persist_cancel_notes(db).await else {
                return;
            };
            if attempt == CANCEL_NOTE_ATTEMPTS {
                log::error!(
                    "run batch {} keeps its durable record without its cancellation after {attempt} attempts: {error}",
                    self.request_id
                );
                return;
            }
            tokio::time::sleep(CANCEL_NOTE_RETRY * attempt).await;
            attempt += 1;
        }
    }

    fn facts(&self) -> BatchFacts {
        self.facts.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn set_facts(&self, facts: BatchFacts) {
        *self.facts.lock().unwrap_or_else(|p| p.into_inner()) = facts;
    }

    fn set_verdict(&self, verdict: String) {
        *self.verdict.lock().unwrap_or_else(|p| p.into_inner()) = Some(verdict);
    }

    /// The settled verdict, or the one the composed text states.
    fn verdict_for(&self, text: &str) -> String {
        self.verdict
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_else(|| detached::verdict_from_text(text))
    }

    fn set_interrupter(&self, interrupter: Interrupter) {
        *self.interrupter.lock().unwrap_or_else(|p| p.into_inner()) = Some(interrupter);
    }

    fn interrupt(&self, interruption: Interruption) {
        if let Some(interrupter) = self
            .interrupter
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            interrupter.interrupt(interruption);
        }
    }

    /// Close the phase that ran since the last one closed.
    fn phase_done(&self, name: &'static str) {
        let mut phases = self.phases.lock().unwrap_or_else(|p| p.into_inner());
        let took = phases.0.elapsed();
        phases.0 = std::time::Instant::now();
        phases.1.push((name, took));
    }

    fn record_phases(&self) {
        let phases = self.phases.lock().unwrap_or_else(|p| p.into_inner());
        for (name, took) in &phases.1 {
            answer_timeline::record_phase(name, *took);
        }
    }

    /// Claim settlement for the batch. `false` means the call abandoned it
    /// first, so nothing may be published.
    pub fn begin_settling(&self) -> bool {
        self.settle_gate
            .compare_exchange(
                SETTLE_RUNNING,
                SETTLE_STARTED,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
            || self.settle_gate.load(std::sync::atomic::Ordering::SeqCst) == SETTLE_STARTED
    }

    /// Stop the batch for good. `true` when it was stopped before settlement
    /// began, so nothing from it is published; `false` when settlement had
    /// already begun and may have committed.
    fn abandon(&self, orch: &Orchestrator) -> bool {
        self.interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()));
        let before_settling = self
            .settle_gate
            .compare_exchange(
                SETTLE_RUNNING,
                SETTLE_ABANDONED,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok();
        self.stop(orch);
        before_settling
    }

    /// Stop placement and any attempt in flight. Settlement still runs, so a
    /// batch stopped by its ceiling reports through the ordinary
    /// cancelled-outcome tail.
    fn stop(&self, orch: &Orchestrator) {
        self.note_stopped(&orch.fleet);
        self.stop_placement.stop();
        orch.cancel_cell_request(&self.request_id);
    }
}

/// The batch's own answer, as its task hands it to the call.
pub struct BatchAnswer {
    /// The call's reply when it answers on its socket.
    envelope: String,
    /// What a durable resume carries: text only.
    resume_text: String,
    /// Whether the answer is a failed tool result
    /// ([`cairn_common::read::RunBatchEnvelope::is_error`]), which a durable
    /// resume records beside its text so it answers as the call would have.
    is_error: bool,
    /// An item's own suspension (a fence approval, an MCP continuation) owns
    /// the call now; nothing else may answer it.
    item_suspended: bool,
    /// Acknowledges the batch's results to their machine once whoever received
    /// this answer is done with it, durably or not at all; see
    /// [`crate::fleet::DeferredResultAck`].
    _result_ack: Option<crate::fleet::DeferredResultAck>,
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
        }
    }

    /// A fence rerun pays the original call's result debt only if the batch
    /// actually completed. An inner suspension transfers that debt again.
    pub(super) fn into_permission_reply(self) -> Option<(String, bool)> {
        (!self.item_suspended).then_some((self.resume_text, self.is_error))
    }

    /// The answer for a batch task that ended without producing one.
    fn task_failed() -> Self {
        Self::from_envelope(
            RunFailure::Unaccounted("its batch task ended without an answer.".to_string())
                .envelope(),
        )
    }

    /// One line for the log when nobody is left to read this answer.
    fn summary(&self) -> String {
        if self.item_suspended {
            return "an item's own suspension owns the call".to_string();
        }
        let first = self.resume_text.lines().next().unwrap_or_default();
        first.chars().take(200).collect()
    }
}

/// What a reissued batch is told when its identical predecessor is still held
/// or parked for the same turn.
pub(crate) const RUN_BATCH_ALREADY_RUNNING: &str = "This batch is already running for this turn; its result resumes this turn when it settles. Nothing new was started.";

/// Refuse a `run` that reissues a batch still held or parked for this turn, or
/// still running detached for this job: one whose answer was lost on the way
/// back, or that the agent was told not to re-run. The predecessor's own
/// result reaches the turn or the job, and a second copy would run the work
/// twice. A legitimate sequential re-run never matches, because the first
/// call's row is settled once it answers.
async fn reissue_refusal(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    request.run_id.as_ref()?;
    let (ctx, db) = super::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let expected = batch_identity(&request.payload)?;
    let expected_text = expected.to_string();
    if let Some(twin) = detached::running_for_job(&db, &ctx.job_id)
        .await
        .ok()?
        .into_iter()
        .find(|batch| batch.identity.as_deref() == Some(expected_text.as_str()))
    {
        log::info!(
            "refusing a reissued run batch for run {}: its identical predecessor {} is still running detached",
            ctx.run_id,
            twin.request_id
        );
        if twin.reason == detached::INLINE_CAPTURE {
            return Some(format!(
                "This batch is already in flight as `{}`; its call still owns delivery of the result. Nothing new was started. Do not re-run it: `{}` shows where it stands and its whole lifecycle.",
                twin.handle(),
                twin.handle(),
            ));
        }
        return Some(detached::reissue_refusal_text(
            &twin.handle(),
            &detached::live_state(orch, &twin),
        ));
    }
    let turn_id =
        crate::mcp::handlers::durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id).await?;
    let (run_id, turn) = (ctx.run_id.clone(), turn_id.clone());
    let calls: Vec<String> = db
        .read(|c| {
            let (run_id, turn) = (run_id.clone(), turn.clone());
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT tool_use_id FROM agent_waits WHERE run_id=?1 AND predecessor_turn_id=?2 \
                         AND state IN ('pending','resolving') \
                         AND json_extract(condition_json,'$.kind')='run_batch'",
                        cairn_db::turso::params![run_id, turn],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.text(0)?);
                }
                Ok(out)
            })
        })
        .await
        .ok()?;
    for call in calls {
        let input =
            super::tool_use_correlation::recorded_input(&db, &ctx.run_id, &turn_id, &call).await;
        if input.as_ref().and_then(batch_identity).as_ref() == Some(&expected) {
            log::info!(
                "refusing a reissued run batch for run {}: its identical predecessor {call} is still running",
                ctx.run_id
            );
            return Some(RUN_BATCH_ALREADY_RUNNING.to_string());
        }
    }
    None
}

/// Which kind of durable record a call takes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Durable {
    Hold,
    Park,
}

/// A call held open on its socket under its durable record.
pub struct HeldCall {
    record: crate::mcp::handlers::durable_suspend::Record,
    db: std::sync::Arc<crate::storage::LocalDb>,
}

/// What establishing a durable record yields: the record, its database, and
/// for a park the handoff its resolver waits on.
type DurableRecord = (
    crate::mcp::handlers::durable_suspend::Record,
    std::sync::Arc<crate::storage::LocalDb>,
    Option<crate::mcp::handlers::durable_suspend::ParkHandoff>,
);

const ARM_WAITING: u8 = 0;
const ARM_WRITING: u8 = 1;
const ARM_ABANDONED: u8 = 2;

/// Settles the race between arming a hold and its call answering first.
///
/// Arming writes its row only after claiming the gate, and a call that no
/// longer wants the row claims it the other way. Whichever loses knows it
/// lost: an arming that lost writes nothing, and a call that lost knows a row
/// is being written and waits for it, so the row is settled with the call
/// instead of staying pending behind a call that already answered.
#[derive(Default)]
struct ArmGate(std::sync::atomic::AtomicU8);

impl ArmGate {
    fn begin_writing(&self) -> bool {
        self.claim(ARM_WRITING)
    }

    /// `false` when the row is already being written and the arming task's
    /// outcome has to be awaited.
    fn abandon(&self) -> bool {
        self.claim(ARM_ABANDONED)
    }

    fn claim(&self, to: u8) -> bool {
        self.0
            .compare_exchange(
                ARM_WAITING,
                to,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
    }
}

/// A hold being armed on its own task, so the call keeps watching for its
/// batch's answer while arming waits on the store lock.
pub struct Arming {
    gate: std::sync::Arc<ArmGate>,
    task: tokio::task::JoinHandle<Result<DurableRecord, &'static str>>,
}

impl Arming {
    /// End an arming its call no longer waits for: one still short of
    /// writing is let go and writes nothing, and one already writing is
    /// awaited, so its row comes back to be settled.
    async fn settle(
        self,
    ) -> Option<Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>> {
        if self.gate.abandon() {
            self.task.abort();
            return None;
        }
        Some(self.task.await)
    }
}

/// Establish this call's durable record: a hold (the call stays on its socket)
/// or a park (the turn yields and the process parks). The error is the reason
/// a call that cannot park gives, in a phrase.
///
/// Admission shares the project store lock with base reconciliation, which
/// revalidates the row under the same guard before it moves the bookmark, so
/// exactly one side wins. The lock is waited for only until `admit_by`, so a
/// contended store costs this call its record, never its answer.
async fn establish_durable_record(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    durable: Durable,
    admit_by: tokio::time::Instant,
    gate: Option<&ArmGate>,
) -> Result<DurableRecord, &'static str> {
    use crate::mcp::handlers::durable_suspend::{self, Condition, Record};

    if request.run_id.is_none() {
        return Err("it belongs to no agent run");
    }
    let (ctx, db) = super::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| "its run could not be found")?;
    // The turn this batch came from, which may already be parked on a sibling
    // call of the same turn.
    let turn_id = durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id)
        .await
        .ok_or("its turn is no longer active")?;
    // The call this record will answer: the transport's own id when there is
    // one, and otherwise the transcript claim, which is the only identity an
    // MCP-hosted agent has.
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => match claim_batch_tool_use_id(&db, &ctx.run_id, &turn_id, &request.payload).await {
            Claim::One(id) => id,
            Claim::None => {
                log::warn!(
                    "run batch for run {} found no unanswered tool call of its own to record",
                    ctx.run_id
                );
                return Err("it has no `run` tool call of its own to park on");
            }
            Claim::Ambiguous(count) => {
                log::warn!(
                    "run batch for run {} matches {count} indistinguishable open tool calls, so it cannot claim one without risking another call's answer",
                    ctx.run_id
                );
                return Err("several identical open calls in its turn make it ambiguous");
            }
        },
    };
    let session_id = durable_suspend::run_session(&db, &ctx.run_id)
        .await
        .ok()
        .flatten()
        .ok_or("its session could not be found")?;
    let facts = control.facts();
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        session_id,
        turn_id,
        tool_use_id,
        condition: Condition::RunBatch {
            request_id: control.request_id.clone(),
            commits: control.commits,
            label: batch_label(&request.payload),
            host: facts.host,
            identity: batch_identity(&request.payload).map(|identity| identity.to_string()),
            verdict_only: facts.verdict_only,
            settlement: control.persisted_for_record(&orch.fleet).map(Box::new),
            bound: Some(durable_suspend::RunBound::of_payload(
                &request.payload,
                control.arrived_ms,
            )),
        },
        deadline: None,
        created: chrono::Utc::now().timestamp_millis(),
    };
    let bracket_guard = acquire_store_lock(
        orch,
        facts.store_lock.as_deref(),
        crate::orchestrator::StoreLockClass::Foreground,
        match durable {
            Durable::Hold => "run batch hold admission",
            Durable::Park => "run batch suspension admission",
        },
        admit_by.saturating_duration_since(tokio::time::Instant::now()),
    )
    .await
    .map_err(|error| {
        log::warn!(
            "failed to enter run batch durable bracket for run {}: {error}",
            ctx.run_id
        );
        "the project store was busy past its answer deadline"
    })?;
    if gate.is_some_and(|gate| !gate.begin_writing()) {
        return Err("its call answered before the record was written");
    }
    let admitted = match durable {
        Durable::Hold => durable_suspend::hold(orch, &db, &record)
            .await
            .map(|()| (record, db, None)),
        Durable::Park => durable_suspend::suspend(orch, &db, &record)
            .await
            .map(|handoff| (record, db, Some(handoff))),
    }
    .map_err(|error| {
        log::warn!("failed to record run batch for run {}: {error}", ctx.run_id);
        "its durable record could not be written"
    })?;
    // Notes patch only their own keys and need no admission lock.
    drop(bracket_guard);
    control.flush_admitted_cancel_notes(&admitted.1).await;
    Ok(admitted)
}

/// Where a parked call's resolver gets the batch's answer.
enum ParkedAnswer {
    /// Already in hand: the batch finished as its held call was answering.
    Ready(Box<BatchAnswer>),
    /// Still coming from the batch's task.
    Pending(tokio::sync::oneshot::Receiver<BatchAnswer>),
}

/// Answer a parked call durably once its batch settles: wait for the batch
/// (watching for a stop when it runs on the host, since only its own task can
/// end its response and MCP-tool items), wait for the turn to be parked, and
/// resolve the record with the batch's result.
fn spawn_parked_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: crate::mcp::handlers::durable_suspend::Record,
    db: std::sync::Arc<crate::storage::LocalDb>,
    handoff: crate::mcp::handlers::durable_suspend::ParkHandoff,
    answer: ParkedAnswer,
) {
    use crate::mcp::handlers::durable_suspend;

    let orch = orch.clone();
    // A wait converted to a detached batch while parked is settled by this
    // resolver, so the sweep must not mistake it for one nobody hears.
    let live = detached::LiveResolver::claim(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let answer = match answer {
            ParkedAnswer::Ready(answer) => *answer,
            ParkedAnswer::Pending(mut rx) => loop {
                tokio::select! {
                    answer = &mut rx => break answer.unwrap_or_else(|_| BatchAnswer::task_failed()),
                    () = tokio::time::sleep(HOST_BATCH_STOP_POLL), if control.facts().host => {
                        if durable_suspend::was_cancelled(&db, &record.id).await {
                            // The stop already answered the call and ended the
                            // turn, so nothing resolves.
                            control.interrupt(Interruption::Cancelled(RUN_STOPPED_REASON.into()));
                            let _ = rx.await;
                            return;
                        }
                    }
                }
            },
        };
        // Nothing resumes the run until the predecessor turn is actually parked.
        if !handoff.parked().await {
            log::warn!(
                "run batch suspension {} was never parked; leaving it for startup reconciliation",
                record.id
            );
            return;
        }
        // The item's permission request owns the continuation. Never resolve the
        // outer batch wait with a marker that could become a model-facing result.
        // The ledger keeps no end for the call: the permission's answer is it.
        // The wait the permission took over no longer holds the branch, so the
        // replay deferred behind it is served here, as every other exit does.
        if answer.item_suspended {
            if record.condition.holds_branch() {
                crate::orchestrator::base_advance::on_branch_hold_released(&orch, &record.job_id);
            }
            return;
        }
        // A permission that took this call over but did not suspend the item is
        // being withdrawn, and its withdrawal hands this row back.
        durable_suspend::await_inner_wait_release(&db, &record).await;
        durable_suspend::drive_resolution(
            &orch,
            &db,
            &record,
            durable_suspend::Answer::new(&answer.resume_text, answer.is_error),
            false,
        )
        .await;
        control
            .ledger
            .end(ledger::End::Resumed, None, Some(answer.resume_text.len()));
        // A normal park delivers through its wait, so its capture authority
        // retires quietly. An abandoned wait transferred delivery to its batch
        // row and now owes a notice instead.
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        control.persist_snapshot(&db).await;
        detached::settle_after_park(&orch, &db, &control.request_id, &verdict, &output).await;
    });
}

/// The `run_batch_detached` row a call wrote for its batch.
#[derive(Clone)]
pub struct DetachedRecord {
    db: std::sync::Arc<crate::storage::LocalDb>,
}

/// Why a call that never parks is detached: the tool call it came from cannot
/// be suspended and resumed in place.
pub const NO_RESUMABLE_CALL: &str =
    "its carrier cannot suspend a nested tool call and resume it in place";

/// Why a call whose transport closed before it answered is detached.
pub const TRANSPORT_CLOSED: &str = "its transport closed before it answered";

/// Why a call whose turn a sibling suspended before its batch answered is
/// detached: its carrier ended the call with the turn.
const TURN_SUSPENDED: &str =
    "a sibling call suspended its turn, and its carrier ended this call with it";

/// How often a cancel note is written onto an admitted record before the
/// note is left to the next flush, and the backoff unit between tries.
const CANCEL_NOTE_ATTEMPTS: u32 = 3;
const CANCEL_NOTE_RETRY: std::time::Duration = std::time::Duration::from_millis(50);

/// Write the durable row that makes this batch a detached one. Before the call
/// answers, so there is never a moment when the batch runs with no record.
pub async fn record_detached(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    reason: &str,
) -> Result<DetachedRecord, String> {
    let _record_guard = control.record_gate.lock().await;
    if let Some(db) = control.recorded_db() {
        return Ok(DetachedRecord { db });
    }
    if request.run_id.is_none() {
        return Err("it belongs to no agent run".into());
    }
    let (ctx, db) = super::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|error| format!("its run could not be found ({error})"))?;
    // A cancelled writer can have committed its row just before its future
    // was dropped. Rejoin that exact durable request rather than inserting a
    // duplicate or exposing a base without authority.
    if let Some(existing) = detached::load(&db, &control.request_id).await? {
        if !matches!(
            existing.state,
            detached::DetachedState::Parked | detached::DetachedState::Running
        ) {
            return Err("this batch's durable authority was already retired".into());
        }
        control.row_written(db.clone());
        return Ok(DetachedRecord { db });
    }
    // A batch no machine has yet is parked; its admission
    // makes the row running (`BatchControl::admit`).
    let waiting_on = control.unplaced();
    let batch = detached::DetachedBatch {
        request_id: control.request_id.clone(),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        label: batch_label(&request.payload),
        identity: batch_identity(&request.payload).map(|identity| identity.to_string()),
        commits: control.commits,
        holds_branch: control.holds_branch(),
        state: match waiting_on {
            Some(_) => detached::DetachedState::Parked,
            None => detached::DetachedState::Running,
        },
        waiting_on: waiting_on.clone(),
        verdict: None,
        output: None,
        commit_id: None,
        reason: reason.to_string(),
        lost_evidence: None,
        created_ms: chrono::Utc::now().timestamp_millis(),
        settled_ms: None,
        notified_ms: None,
        settlement: control.persisted_for_record(&orch.fleet),
        late_report: None,
        published_ms: None,
        number: control.ledger.number(),
        owner_home: control.owner().and_then(|owner| owner.home),
    };
    detached::insert(&db, &batch).await?;
    let admitted = control.row_written(db.clone());
    control.flush_admitted_cancel_notes(&db).await;
    if admitted && waiting_on.is_some() {
        control.mark_row_admitted(&db).await;
    }
    Ok(DetachedRecord { db })
}

/// Settle a detached batch when it answers and hand its result to the job.
fn spawn_detached_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: DetachedRecord,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) {
    let orch = orch.clone();
    let live = detached::LiveResolver::claim(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let answer = rx.await.unwrap_or_else(|_| BatchAnswer::task_failed());
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        control.persist_snapshot(&record.db).await;
        detached::settle_and_deliver(&orch, &record.db, &control.request_id, &verdict, &output)
            .await;
    });
}

/// The open calls of an orchestrator's turns that a steered message may set
/// aside (tenet 1439), by key: `run` calls still waiting on their batches, and
/// inline waits (a `waitFor` inside its inline budget, a sub-agent task append
/// waiting on its tasks). A `run` call is entered once it is known to be one
/// its turn issued itself and leaves when it answers or is dropped; an inline
/// wait is entered for as long as its [`OpenInlineWait`] lives.
#[derive(Default)]
pub(crate) struct SteerableCalls(
    std::sync::Mutex<std::collections::HashMap<String, SteerableEntry>>,
);

/// One open call, the run whose turn issued it, and the provider's id for the
/// call when the callback carried one.
struct SteerableEntry {
    run_id: String,
    tool_use_id: Option<String>,
    call: SteerableCall,
}

/// The calls of a run still open in the registry: the provider ids known, and
/// whether any open call came without one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StillOpen {
    pub(crate) ids: std::collections::BTreeSet<String>,
    pub(crate) unidentified: bool,
}

impl StillOpen {
    pub(crate) fn is_empty(&self) -> bool {
        self.ids.is_empty() && !self.unidentified
    }
}

#[derive(Clone)]
enum SteerableCall {
    /// A `run` call: its batch's label and its batch.
    Batch {
        label: Option<String>,
        control: std::sync::Arc<BatchControl>,
    },
    /// An inline wait, ended by firing its handle.
    Wait(std::sync::Arc<InlineWait>),
}

/// What an inline wait is waiting on, as the sender is told it was set aside.
pub(crate) enum InlineWaitKind {
    /// A `waitFor`, by its label.
    WaitFor { label: String },
    /// A sub-agent task append, by each task's address.
    Tasks { addresses: Vec<String> },
}

/// Why an open call of a turn is set aside before it answers.
#[derive(Clone)]
pub(crate) enum SetAside {
    /// A steered message must reach the turn at its next tool boundary
    /// (tenet 1439).
    Message(crate::messages::delivery::MessageRef),
    /// The turn that made the call ended while the call was still open, so an
    /// answer on the call's socket would reach nobody. A wait is kept durably
    /// and a batch runs on detached; each reports to the job as a notice.
    TurnEnded,
}

impl SetAside {
    /// What set the call aside, for a log line.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Message(message) => format!("steered message {}", message.message_id),
            Self::TurnEnded => "the end of its turn".to_string(),
        }
    }
}

/// An inline wait's handle: setting it aside records the cause in
/// `steered_by` and fires `steered`, and the wait ends as that cause says.
pub(crate) struct InlineWait {
    what: InlineWaitKind,
    steered_by: std::sync::OnceLock<SetAside>,
    steered: tokio::sync::Notify,
}

impl InlineWait {
    fn steer(&self, cause: &SetAside) {
        let _ = self.steered_by.set(cause.clone());
        self.steered.notify_one();
    }

    /// Resolves once this wait is set aside, with the cause.
    pub(crate) async fn steered(&self) -> SetAside {
        loop {
            if let Some(cause) = self.steered_by.get() {
                return cause.clone();
            }
            self.steered.notified().await;
        }
    }
}

/// An inline wait entered in [`SteerableCalls`], which leaves it when dropped.
pub(crate) struct OpenInlineWait {
    calls: std::sync::Arc<SteerableCalls>,
    key: String,
    run_id: String,
    wait: std::sync::Arc<InlineWait>,
}

impl OpenInlineWait {
    /// Resolves once this wait is set aside, with the cause: a steered message,
    /// including one already waiting when the wait opened, or its turn's end.
    pub(crate) async fn steered(&self, orch: &Orchestrator, model_facing: bool) -> SetAside {
        tokio::select! {
            biased;
            cause = self.wait.steered() => return cause,
            pending = pending_steer_at_open(orch, &self.run_id), if model_facing => {
                if let Some(message) = pending {
                    self.wait.steer(&SetAside::Message(message));
                }
            }
        }
        self.wait.steered().await
    }
}

impl OpenInlineWait {
    /// What this wait was already set aside for, if anything, without waiting.
    pub(crate) fn set_aside_cause(&self) -> Option<SetAside> {
        self.wait.steered_by.get().cloned()
    }
}

impl Drop for OpenInlineWait {
    fn drop(&mut self) {
        self.calls.close(&self.key);
    }
}

impl SteerableCalls {
    fn open(
        &self,
        run_id: &str,
        tool_use_id: Option<String>,
        label: Option<String>,
        control: &std::sync::Arc<BatchControl>,
    ) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).insert(
            control.request_id.clone(),
            SteerableEntry {
                run_id: run_id.to_string(),
                tool_use_id,
                call: SteerableCall::Batch {
                    label,
                    control: control.clone(),
                },
            },
        );
    }

    /// Enter an inline wait of `run_id`'s turn until the returned handle drops.
    pub(crate) fn open_wait(
        self: &std::sync::Arc<Self>,
        run_id: &str,
        tool_use_id: Option<String>,
        what: InlineWaitKind,
    ) -> OpenInlineWait {
        let key = Uuid::new_v4().to_string();
        let wait = std::sync::Arc::new(InlineWait {
            what,
            steered_by: std::sync::OnceLock::new(),
            steered: tokio::sync::Notify::new(),
        });
        self.0.lock().unwrap_or_else(|p| p.into_inner()).insert(
            key.clone(),
            SteerableEntry {
                run_id: run_id.to_string(),
                tool_use_id: tool_use_id.filter(|id| !id.is_empty()),
                call: SteerableCall::Wait(wait.clone()),
            },
        );
        OpenInlineWait {
            calls: self.clone(),
            key,
            run_id: run_id.to_string(),
            wait,
        }
    }

    fn close(&self, key: &str) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).remove(key);
    }

    fn of_run(&self, run_id: &str) -> Vec<(Option<String>, SteerableCall)> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|entry| entry.run_id == run_id)
            .map(|entry| (entry.tool_use_id.clone(), entry.call.clone()))
            .collect()
    }

    /// Whether a call of `run_id`'s turn is still open: its process may yet
    /// have to carry that call's answer, or set it aside.
    pub(crate) fn has_open(&self, run_id: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|entry| entry.run_id == run_id)
    }

    /// The calls of `run_id` still open, by provider id where known.
    pub(crate) fn still_open(&self, run_id: &str) -> StillOpen {
        let mut open = StillOpen::default();
        for entry in self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|entry| entry.run_id == run_id)
        {
            match &entry.tool_use_id {
                Some(id) => {
                    open.ids.insert(id.clone());
                }
                None => open.unidentified = true,
            }
        }
        open
    }
}

/// Why a steered message did not answer a host batch's call early: every item
/// in it is capped at the call's window, so it answers within that window.
const UNSTEERED_CAPPED_HOST_BATCH: &str = "its batch runs inside Cairn on the runner (decide, embed or REPL items), which are capped at the call's window, so it answers within that window";

/// What a steered message did to a run's open calls.
#[derive(Debug, Default)]
pub(crate) struct Steering {
    /// Each `run` call answered early, by its batch's address beneath its
    /// owner's home, which the sender can read.
    pub(crate) detached: Vec<String>,
    /// Each `run` call left to answer in its own time, and why.
    pub(crate) kept: Vec<crate::messages::delivery::UnsteeredCall>,
    /// Each inline `waitFor` ended, by its label.
    pub(crate) ended_waits: Vec<String>,
    /// Each sub-agent task whose inline wait was set aside, by its address.
    pub(crate) set_aside_tasks: Vec<String>,
    /// Each `run` call asked to detach whose provider id is known, as
    /// `(tool_use_id, request_id)`: what the end-of-turn settlement reads its
    /// batch's state by.
    pub(crate) detaching: std::collections::BTreeMap<String, String>,
}

#[cfg(test)]
impl Steering {
    /// Whether the run had no open call to steer at all.
    pub(crate) fn is_empty(&self) -> bool {
        self.detached.is_empty()
            && self.kept.is_empty()
            && self.ended_waits.is_empty()
            && self.set_aside_tasks.is_empty()
    }
}

/// Set aside every open call of `run_id`'s turn that runs on by itself, for
/// `cause`: a steered message (tenet 1439), so the turn reaches the tool
/// boundary that carries the message instead of waiting out a declared timeout
/// or an inline budget, or the end of the turn itself, after which an answer on
/// the call's socket would reach nobody. Each `run` call answers now with its
/// batch's handle, and its batch keeps running detached exactly as a call that
/// cannot take its answer leaves it ([`CallAnswer::detach_for_message`]); a
/// batch still waiting for a machine keeps its place in the queue. Each inline
/// `waitFor` ends for a message, or becomes a durable wait whose result reaches
/// the job as a notice when its turn ended, and each inline task wait answers
/// while its tasks run on and report by notice. Reports each set-aside batch's
/// address beneath its owner's home, which a sender can read, each wait and
/// task set aside, and each call it left, with why and since when.
pub(crate) fn set_aside_open_calls(
    orch: &Orchestrator,
    run_id: &str,
    cause: &SetAside,
) -> Steering {
    let mut steering = Steering::default();
    for (tool_use_id, call) in orch.steerable_calls.of_run(run_id) {
        let (label, control) = match call {
            SteerableCall::Batch { label, control } => (label, control),
            SteerableCall::Wait(wait) => {
                wait.steer(cause);
                match &wait.what {
                    InlineWaitKind::WaitFor { label } => steering.ended_waits.push(label.clone()),
                    InlineWaitKind::Tasks { addresses } => {
                        steering.set_aside_tasks.extend(addresses.iter().cloned())
                    }
                }
                continue;
            }
        };
        let steered = control.steer(cause);
        if let (Ok(()), Some(tool_use_id)) = (&steered, tool_use_id) {
            steering
                .detaching
                .insert(tool_use_id, control.request_id.clone());
        }
        match steered {
            Ok(()) => steering
                .detached
                .push(match control.owner().and_then(|owner| owner.home) {
                    Some(home) => detached::batch_uri_under(
                        &home,
                        control.ledger.number(),
                        &control.request_id,
                    ),
                    None => control.handle(),
                }),
            Err(why) => steering
                .kept
                .push(crate::messages::delivery::UnsteeredCall {
                    label: label.unwrap_or_else(|| "run".to_string()),
                    why: why.to_string(),
                    queued: control.unplaced().is_some(),
                    since_ms: control.arrived_ms,
                }),
        }
    }
    steering
}

/// Check after publishing the registration: a send missed by this read can
/// already see the open call. Only check calls whose callback boundary can
/// deliver the message to the model; programmatic replies cannot claim it.
async fn pending_steer_at_open(
    orch: &Orchestrator,
    run_id: &str,
) -> Option<crate::messages::delivery::MessageRef> {
    match crate::messages::delivery::waiting_steered_message_for_run(orch, run_id).await {
        Ok(found) => found.map(|(_, message)| message),
        Err(error) => {
            log::warn!(
                "could not look for a steered message at call opening for run {run_id}: {error}"
            );
            None
        }
    }
}

/// Whether this call is one its turn issued itself, so a steered message
/// may answer it early. A call that carries its provider tool use id (the
/// Cairn-native loop's own id, or the one the MCP shim reads from the
/// provider's `_meta`, which only a model-issued tool call has) or arrives
/// from Codex (always a call of its own turn, nested in that turn's
/// `functions.exec` cell) is known at once; every other
/// call is the turn's own when its transcript records a `run` tool use of this
/// very batch ([`claim_batch_tool_use_id`], the correlation a park binds its
/// call by). A `cairn.run` from @cairn/sdk nested in a shell item appears
/// nowhere in the transcript, and answering it early would hand its script a
/// handle without bringing the turn any nearer its tool boundary.
pub(crate) fn known_own_call(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    request.tool_use_id.is_some()
        || request
            .run_id
            .as_deref()
            .is_some_and(|run_id| live_backend(orch, run_id).as_deref() == Some("codex"))
}

/// [`known_own_call`]'s transcript test. Two identical open `run` calls in the
/// turn (an ambiguous claim) still say this batch is one the turn issued:
/// nothing is answered on either's behalf here, only whether it may be.
async fn transcript_records_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    turn_id: Option<String>,
) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let Ok((_, db)) = super::run_context::lookup_run_routed(&orch.db, request).await else {
        return false;
    };
    let turn_id = match turn_id {
        Some(turn_id) => turn_id,
        None => match crate::mcp::handlers::durable_suspend::suspending_turn_id(orch, &db, run_id)
            .await
        {
            Some(turn_id) => turn_id,
            None => return false,
        },
    };
    !matches!(
        claim_batch_tool_use_id(&db, run_id, &turn_id, &request.payload).await,
        Claim::None
    )
}

/// The backend of `run_id`'s live process, if it has one here.
fn live_backend(orch: &Orchestrator, run_id: &str) -> Option<String> {
    orch.process_state
        .processes
        .lock()
        .ok()
        .and_then(|processes| processes.get(run_id).and_then(|run| run.backend.clone()))
}

/// Whether this call has no tool call of its own that a park could suspend
/// and later resume in place.
///
/// The backend stands in for that fact, which the request cannot state: every
/// Codex MCP call arrives nested inside a `functions.exec` cell. Parking sends
/// `turn/interrupt`, which ends the cell, and the resume prompt then reaches a
/// new turn rather than the cell, so a parked result has nowhere to land
/// (cairn/6145 specimens #586 and #606). A carried tool use id says nothing
/// about this: the MCP shim carries Codex's `callId` too, so only the backend
/// decides. The Cairn-native loop, which resumes in place, never runs as
/// Codex.
async fn cannot_resume_in_place(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let backend = match live_backend(orch, run_id) {
        Some(backend) => Some(backend),
        None => match super::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((_, db)) => db
                .query_opt(
                    "SELECT s.backend FROM runs r JOIN sessions s ON s.id = r.session_id WHERE r.id = ?1",
                    cairn_db::turso::params![run_id.to_string()],
                    |row| row.opt_text(0),
                )
                .await
                .ok()
                .flatten()
                .flatten(),
            Err(_) => None,
        },
    };
    backend.as_deref() == Some("codex")
}

/// Detach a batch whose transport went away before its call answered, so its
/// result still reaches the job.
async fn detach_dropped_call(
    orch: Orchestrator,
    control: std::sync::Arc<BatchControl>,
    request: McpCallbackRequest,
    recorded: Option<DetachedRecord>,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    let Some(rx) = rx else {
        return;
    };
    let record = match recorded {
        Some(record) => Ok(record),
        None => record_detached(&orch, &request, &control, TRANSPORT_CLOSED).await,
    };
    match record {
        Ok(record) => {
            if let Err(error) = detached::detach_inline(&record.db, &control.request_id, TRANSPORT_CLOSED).await {
                log::warn!("could not record run batch transport loss: {error}");
            }
            log::warn!(
                "run answer lost; batch {} keeps running detached",
                control.request_id
            );
            spawn_detached_resolver(&orch, control, record, rx);
        }
        Err(error) => log::warn!(
            "run answer lost; batch {} could not be recorded as detached ({error}); its result reaches only the log",
            control.request_id
        ),
    }
}

/// The call's own side of a `run` batch: wait for the batch, hold, park, or
/// cancel, and always answer before [`CallDeadlines::answer`].
///
/// Dropping it (the transport went away) never abandons a batch already
/// settling: the batch's task publishes regardless. A held call converts to a
/// park so its result still reaches the turn; an unheld host batch has its
/// response and MCP-tool items interrupted, since nobody is left to read them.
pub struct CallAnswer {
    pub orch: Orchestrator,
    pub request: McpCallbackRequest,
    pub control: std::sync::Arc<BatchControl>,
    pub deadlines: CallDeadlines,
    pub rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
    pub held: Option<HeldCall>,
    pub arming: Option<Arming>,
    /// The detached row written ahead of need for a call that can never park,
    /// so its batch has a durable record from grace on.
    pub detached: Option<DetachedRecord>,
    /// The call has no tool call of its own a park could resume in place.
    pub never_parks: bool,
    /// The turn the call came from, as the process reported it on arrival.
    pub turn_id: Option<String>,
    pub answered: bool,
}

/// The batch's answer from a receive bounded by a deadline: `None` when the
/// deadline came first, and a task failure when the batch's task died.
fn received(
    outcome: Result<
        Result<BatchAnswer, tokio::sync::oneshot::error::RecvError>,
        tokio::time::error::Elapsed,
    >,
) -> Option<BatchAnswer> {
    match outcome {
        Ok(Ok(answer)) => Some(answer),
        Ok(Err(_)) => Some(BatchAnswer::task_failed()),
        Err(_) => None,
    }
}

/// How long a held call waits before recording its inline answer again after
/// a failed attempt.
const HELD_DELIVERY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// Record a held call's inline answer again after a failed attempt, so its
/// row never stays pending behind a call that answered: a restart would
/// otherwise resume the turn with a result the agent already has.
fn retry_held_delivery(orch: &Orchestrator, held: HeldCall) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(HELD_DELIVERY_RETRY).await;
        if let Err(error) = crate::mcp::handlers::durable_suspend::deliver_held_inline(
            &orch,
            &held.db,
            &held.record,
        )
        .await
        {
            log::warn!(
                "held run batch {} still could not record its inline answer: {error}",
                held.record.id
            );
        }
    });
}

/// Settle the held row of a call a steered message answered early, and
/// try once more shortly when that write fails, so the row never stays
/// pending behind a call that answered: a restart would otherwise resume the
/// turn with a result its batch's notice also carries.
async fn release_steered_hold(orch: &Orchestrator, held: HeldCall) {
    use crate::mcp::handlers::durable_suspend::release_hold_answered_early;
    let Err(error) = release_hold_answered_early(orch, &held.db, &held.record).await else {
        return;
    };
    log::warn!(
        "held run batch {} answered early but could not settle its row: {error}",
        held.record.id
    );
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(HELD_DELIVERY_RETRY).await;
        if let Err(error) = release_hold_answered_early(&orch, &held.db, &held.record).await {
            log::warn!(
                "held run batch {} still could not settle its row after answering early: {error}",
                held.record.id
            );
        }
    });
}

/// A held call whose transport went away becomes the park it would have
/// been, and its batch's result reaches the turn when it settles, exactly
/// once.
async fn park_dropped_hold(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    held: HeldCall,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    match crate::mcp::handlers::durable_suspend::convert_hold_to_park(orch, &held.db, &held.record)
        .await
    {
        Ok(handoff) => {
            log::warn!(
                "run answer lost; held batch {} converted to park",
                control.request_id
            );
            if let Some(rx) = rx {
                spawn_parked_resolver(
                    orch,
                    control,
                    held.record,
                    held.db,
                    handoff,
                    ParkedAnswer::Pending(rx),
                );
            }
        }
        Err(error) => log::warn!(
            "run answer lost; held batch {} could not convert to park ({error}); it follows whatever settled its record",
            control.request_id
        ),
    }
}

impl CallAnswer {
    /// The batch's answer if it arrives by `deadline`.
    async fn wait_until(&mut self, deadline: tokio::time::Instant) -> Option<BatchAnswer> {
        let rx = self.rx.as_mut()?;
        received(tokio::time::timeout_at(deadline, rx).await)
    }

    /// Take an arming's outcome as this call's hold, when it wrote one.
    fn take_hold(
        &mut self,
        armed: Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>,
    ) {
        match armed {
            Ok(Ok((record, db, _))) => self.held = Some(HeldCall { record, db }),
            Ok(Err(reason)) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: {reason}",
                self.control.request_id
            ),
            Err(error) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: arming failed ({error})",
                self.control.request_id
            ),
        }
    }

    /// [`Self::wait_until`], answering the call early with its batch's handle
    /// when a steered message sets it aside ([`Self::detach_for_message`]).
    /// `Err` is that answer. The batch's own answer wins when both are ready.
    async fn wait_steerable(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        let control = self.control.clone();
        loop {
            let waited = tokio::select! {
                biased;
                answer = self.wait_until(deadline) => Some(answer),
                () = control.steered.notified() => None,
            };
            match waited {
                Some(answer) => return Ok(answer),
                None => {
                    if let Some(reply) = self.detach_for_message().await {
                        return Err(reply);
                    }
                }
            }
        }
    }

    /// Wait for the batch's answer until `deadline` while a hold is armed.
    /// The answer wins whenever it comes first: an arming still waiting on
    /// the store is let go, and one already writing is awaited so its row is
    /// settled with the answer. By the time this returns the arming has
    /// ended either way. A steered message ends the arming the same way
    /// and then answers the call with the batch's handle; `Err` is that
    /// answer.
    async fn race_arming(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        // Built and matched once on this stack frame and never stored, so the
        // size difference costs nothing a box would save.
        #[allow(clippy::large_enum_variant)]
        enum Race {
            Armed(Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>),
            Answered(Option<BatchAnswer>),
            Steered,
        }
        let control = self.control.clone();
        let race = {
            let task = &mut self
                .arming
                .as_mut()
                .expect("a hold being raced is being armed")
                .task;
            let rx = self
                .rx
                .as_mut()
                .expect("an unanswered call holds its receiver");
            tokio::select! {
                biased;
                outcome = tokio::time::timeout_at(deadline, rx) => Race::Answered(received(outcome)),
                armed = task => Race::Armed(armed),
                () = control.steered.notified() => Race::Steered,
            }
        };
        match race {
            Race::Armed(armed) => {
                self.arming = None;
                self.take_hold(armed);
                self.wait_steerable(deadline).await
            }
            Race::Answered(answer) => {
                if let Some(arming) = self.arming.take() {
                    if let Some(armed) = arming.settle().await {
                        self.take_hold(armed);
                    }
                }
                Ok(answer)
            }
            Race::Steered => {
                if let Some(arming) = self.arming.take() {
                    if let Some(armed) = arming.settle().await {
                        self.take_hold(armed);
                    }
                }
                if let Some(reply) = self.detach_for_message().await {
                    return Err(reply);
                }
                self.wait_steerable(deadline).await
            }
        }
    }

    fn finish(&mut self, outcome: AnswerOutcome, envelope: String) -> String {
        if matches!(outcome, AnswerOutcome::Cancelled) {
            // The reply can precede preparation's cancellation boundary. Drain
            // its real result so a capture row written after this reply still
            // retires quietly; cancellation already answered the call.
            if let Some(rx) = self.rx.take() {
                let (orch, control) = (self.orch.clone(), self.control.clone());
                let live = detached::LiveResolver::claim(&control.request_id);
                cairn_common::task::spawn(async move {
                    let _live = live;
                    let answer = rx.await.unwrap_or_else(|_| BatchAnswer::task_failed());
                    if let Some(db) = control.recorded_db() {
                        control.persist_snapshot(&db).await;
                        detached::settle_answered_inline(
                            &orch,
                            &db,
                            &control.request_id,
                            &control.verdict_for(&answer.resume_text),
                            &answer.resume_text,
                        )
                        .await;
                    }
                });
            }
        }
        self.answered = true;
        self.orch.steerable_calls.close(&self.control.request_id);
        self.control.record_phases();
        self.control.record_end(outcome, envelope.len());
        answer_timeline::set_outcome(outcome);
        envelope
    }

    /// Whether this call's reply would reach nobody: it cannot be resumed in
    /// place, and its turn is no longer running. A Codex call lives inside a
    /// `functions.exec` cell, and a sibling's park interrupts the turn, which
    /// ends the cell while the call's own socket stays open. A call that
    /// resumes in place (Claude's parallel tool calls) still has its reader:
    /// the CLI waits for every call of the batch it issued.
    async fn reply_has_no_reader(&self) -> bool {
        if !cannot_resume_in_place(&self.orch, &self.request).await {
            return false;
        }
        let Some(run_id) = self.request.run_id.as_deref() else {
            return false;
        };
        let Ok((_, db)) = super::run_context::lookup_run_routed(&self.orch.db, &self.request).await
        else {
            return false;
        };
        let turn_id = match self.turn_id.clone() {
            Some(turn_id) => turn_id,
            None => {
                match crate::mcp::handlers::durable_suspend::suspending_turn_id(
                    &self.orch, &db, run_id,
                )
                .await
                {
                    Some(turn_id) => turn_id,
                    None => return false,
                }
            }
        };
        match db
            .query_opt_text("SELECT state FROM turns WHERE id=?1", (turn_id,))
            .await
        {
            Ok(Some(state)) => state != "running",
            _ => false,
        }
    }

    /// Hand an answer whose call has no reader to the job instead: the batch
    /// becomes a detached one settled with this answer, its output kept on its
    /// row and announced as a notice. Gives the answer back when the row
    /// cannot be written, so the call still answers as before.
    async fn deliver_to_job(&mut self, answer: BatchAnswer) -> Result<String, Box<BatchAnswer>> {
        let _live = detached::LiveResolver::claim(&self.control.request_id);
        let record = match self.detached.take() {
            Some(record) => Ok(record),
            None => record_detached(&self.orch, &self.request, &self.control, TURN_SUSPENDED).await,
        };
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                log::warn!(
                    "run batch {} answered after its turn was suspended, but could not be recorded as detached ({error}); its answer goes to a call nobody reads",
                    self.control.request_id
                );
                return Err(Box::new(answer));
            }
        };
        if let Err(error) =
            detached::detach_inline(&record.db, &self.control.request_id, TURN_SUSPENDED).await
        {
            log::warn!("could not record run batch turn suspension: {error}");
        }
        log::info!(
            "run batch {} answered after its turn was suspended; its result goes to the job as a notice",
            self.control.request_id
        );
        let (verdict, output) = self.control.detached_settlement(&answer.resume_text);
        self.control.persist_snapshot(&record.db).await;
        detached::settle_and_deliver(
            &self.orch,
            &record.db,
            &self.control.request_id,
            &verdict,
            &output,
        )
        .await;
        let text = detached::turn_suspended_answer_text(&self.control.handle());
        Ok(self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new())))
    }

    /// Answer with the batch's own result, settling a held record first so
    /// that nothing wakes for this call later.
    async fn answer(&mut self, answer: BatchAnswer) -> String {
        use crate::mcp::handlers::durable_suspend::{self, HeldDelivery};

        // An item that suspended handed the call to its own wait (a fence
        // permission, an MCP continuation), so this reply is the suspension
        // marker, not the batch's result. The call has not ended: like a
        // park, the request ledger records no end for it, and the inner
        // wait's answer is what continues the turn.
        let handed_off = answer.item_suspended;
        let ended = |outcome: AnswerOutcome| {
            if handed_off {
                AnswerOutcome::Parked
            } else {
                outcome
            }
        };

        // A held call learns that its turn yielded from its own record
        // (`HeldDelivery::TurnYielded`); an unheld one asks the turn.
        let answer = if self.held.is_none()
            && !answer.item_suspended
            && self.control.cancelled_detail().is_none()
            && self.reply_has_no_reader().await
        {
            match self.deliver_to_job(answer).await {
                Ok(reply) => return reply,
                Err(answer) => *answer,
            }
        } else {
            answer
        };

        // A cancelled inline call may never have needed a durable wait.
        // Its answer retains the page using its own original request, so page
        // creation cannot race past completion and leave a running orphan.
        if self.control.cancelled_detail().is_some() && self.detached.is_none() {
            match record_detached(
                &self.orch,
                &self.request,
                &self.control,
                "its batch was explicitly cancelled",
            )
            .await
            {
                Ok(record) => self.detached = Some(record),
                Err(error) => log::warn!("could not retain cancelled batch page: {error}"),
            }
        }
        // The call carries the result itself, so a detached row written for
        // it (ahead of need, or by an abandonment that converted its wait)
        // settles without a notice.
        let detached_db = self
            .detached
            .take()
            .map(|record| record.db)
            .or_else(|| self.held.as_ref().map(|held| held.db.clone()))
            .or_else(|| self.control.stage().row.clone());
        if let Some(db) = detached_db {
            self.control.persist_snapshot(&db).await;
            detached::settle_answered_inline(
                &self.orch,
                &db,
                &self.control.request_id,
                &self.control.verdict_for(&answer.resume_text),
                &answer.resume_text,
            )
            .await;
        }
        let Some(held) = self.held.take() else {
            return self.finish(ended(AnswerOutcome::Answered), answer.envelope);
        };
        // On its own task, so a delivery that outlives the answer deadline
        // still lands instead of being dropped mid-write.
        let delivery = cairn_common::task::spawn({
            let (orch, db, record) = (self.orch.clone(), held.db.clone(), held.record.clone());
            async move { durable_suspend::deliver_held_inline(&orch, &db, &record).await }
        });
        let delivered = tokio::time::timeout_at(self.deadlines.answer, delivery).await;
        match delivered {
            Ok(Ok(Ok(HeldDelivery::Delivered))) => {
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::TurnYielded))) => {
                // A sibling call parked this turn while this one was held, so
                // the answer has to reach the turn durably, as a park.
                match durable_suspend::convert_hold_to_park(&self.orch, &held.db, &held.record)
                    .await
                {
                    Ok(handoff) => {
                        spawn_parked_resolver(
                            &self.orch,
                            self.control.clone(),
                            held.record,
                            held.db,
                            handoff,
                            ParkedAnswer::Ready(Box::new(answer)),
                        );
                        self.finish(
                            AnswerOutcome::Parked,
                            run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_string(), Vec::new()),
                        )
                    }
                    Err(error) => {
                        log::warn!(
                            "held run batch {} could not park its answer: {error}",
                            held.record.id
                        );
                        // Something else settled the row first, and the batch
                        // has answered, so its branch hold is over.
                        if held.record.condition.holds_branch() {
                            crate::orchestrator::base_advance::on_branch_hold_released(
                                &self.orch,
                                &held.record.job_id,
                            );
                        }
                        self.finish(ended(AnswerOutcome::Held), answer.envelope)
                    }
                }
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) if handed_off => {
                // The item's own wait took the record over and owns the
                // call. Settling the record later as delivered on this socket
                // would claim the marker answered it.
                self.finish(AnswerOutcome::Parked, answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) => {
                // An item's permission may have taken the record over and be
                // about to hand it back; settle it then, so a restart never
                // finds it pending.
                let orch = self.orch.clone();
                cairn_common::task::spawn(async move {
                    durable_suspend::await_inner_wait_release(&held.db, &held.record).await;
                    let _ =
                        durable_suspend::deliver_held_inline(&orch, &held.db, &held.record).await;
                });
                self.finish(AnswerOutcome::Held, answer.envelope)
            }
            Ok(Ok(Err(error))) => {
                log::warn!(
                    "held run batch {} could not record its inline answer: {error}",
                    held.record.id
                );
                retry_held_delivery(&self.orch, held);
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Ok(Err(error)) => {
                log::warn!(
                    "held run batch {} could not record its inline answer: its task failed ({error})",
                    held.record.id
                );
                retry_held_delivery(&self.orch, held);
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Err(_) => {
                log::warn!(
                    "held run batch {} was still recording its inline answer at its answer deadline; it lands when the write does",
                    held.record.id
                );
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
        }
    }

    /// Past the work deadline: park the call, converting its hold when it has
    /// one, or, when it cannot park, detach the batch and still answer in time.
    async fn park(&mut self, request: &McpCallbackRequest) -> String {
        let started = std::time::Instant::now();
        match self.control.facts().background {
            Background::Never => {}
            Background::PastWindow => return self.detach(UNDECLARED_PAST_WINDOW).await,
            Background::Now => return self.detach(BACKGROUND_REQUESTED).await,
        }
        if !self.control.facts().may_park {
            return self
                .cannot_park("its batch runs on the host and cannot suspend")
                .await;
        }
        if self.never_parks {
            return self.cannot_park(NO_RESUMABLE_CALL).await;
        }
        // Admission gives up early enough that a call that cannot park still
        // has time to detach its batch before it must answer.
        let admit_by = self.give_up();
        let parked = match self.held.take() {
            Some(held) => match tokio::time::timeout_at(
                admit_by,
                crate::mcp::handlers::durable_suspend::convert_hold_to_park(
                    &self.orch,
                    &held.db,
                    &held.record,
                ),
            )
            .await
            {
                Ok(Ok(handoff)) => Ok((held.record, held.db, handoff)),
                _ => Err("its held record was settled by something else first"),
            },
            None => match tokio::time::timeout_at(
                admit_by,
                establish_durable_record(
                    &self.orch,
                    request,
                    &self.control,
                    Durable::Park,
                    admit_by,
                    None,
                ),
            )
            .await
            {
                Ok(Ok((record, db, Some(handoff)))) => Ok((record, db, handoff)),
                Ok(Ok((_, _, None))) => Err("its durable record could not be written"),
                Ok(Err(reason)) => Err(reason),
                Err(_) => Err("the project store was busy past its answer deadline"),
            },
        };
        answer_timeline::record_phase("suspend", started.elapsed());
        match parked {
            Ok((record, db, handoff)) => {
                let rx = self
                    .rx
                    .take()
                    .expect("an unanswered call holds its receiver");
                spawn_parked_resolver(
                    &self.orch,
                    self.control.clone(),
                    record,
                    db,
                    handoff,
                    ParkedAnswer::Pending(rx),
                );
                self.finish(
                    AnswerOutcome::Parked,
                    run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_string(), Vec::new()),
                )
            }
            Err(reason) => self.cannot_park(reason).await,
        }
    }

    /// When a call that cannot park stops waiting for its batch.
    fn give_up(&self) -> tokio::time::Instant {
        (self.deadlines.answer - CANCEL_MARGIN).max(tokio::time::Instant::now())
    }

    /// A call that cannot park still answers by its deadline, and until
    /// shortly before it keeps waiting for its batch: an inline result beats a
    /// handle, and a sender that listens longer (the SDK states how long)
    /// gets its batch's real result.
    ///
    /// A batch that has not answered by then is detached, never cancelled: the
    /// executor is healthy, and failing to record a wait is no reason to kill
    /// its work. The call answers with the batch's handle, and the result
    /// reaches the job as a notice when it settles.
    ///
    /// A host batch is not detached here: it holds no tree and cannot commit,
    /// and its response and MCP-tool items are capped at the grace window
    /// instead, so it answers inline with the cap's reason (what the `run`
    /// description promises an SDK call nested in a shell item). One that goes
    /// to the background has already detached ([`Self::park`]).
    async fn cannot_park(&mut self, reason: &str) -> String {
        let facts = self.control.facts();
        if !facts.may_park || facts.host {
            return self.answer_capped(reason).await;
        }
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.detach(reason).await
    }

    /// Answer now with the batch's handle, for what set this call aside: a
    /// steered message (tenet 1439), so the turn reaches its next tool
    /// boundary and reads it, or the end of the turn that made the call, whose
    /// socket no longer leads to a reader. The batch becomes a detached one exactly as
    /// [`Self::detach`] makes it: it keeps running, a committing batch holds
    /// its branch through its row until it settles, and its result reaches the
    /// job as one notice. A held call's row is settled as answered on its
    /// socket, which it now is, after that row exists.
    ///
    /// `None` leaves the call waiting as it was. When the row cannot be
    /// written, the message waits for the call's return instead: a message is
    /// never a reason to cancel a batch, so this has no cancelling fallback.
    async fn detach_for_message(&mut self) -> Option<String> {
        use crate::mcp::handlers::durable_suspend::{
            STEERED_WHILE_RUNNING, TURN_ENDED_WHILE_RUNNING,
        };
        let cause = self.control.steered_by()?;
        self.rx.as_ref()?;
        let reason = match &cause {
            SetAside::Message(_) => STEERED_WHILE_RUNNING,
            SetAside::TurnEnded => TURN_ENDED_WHILE_RUNNING,
        };
        let record = match self.detached.take() {
            Some(record) => record,
            None => {
                let by = self
                    .deadlines
                    .answer
                    .checked_sub(DETACH_RECORD_RESERVE)
                    .unwrap_or(self.deadlines.answer);
                match tokio::time::timeout_at(
                    by,
                    record_detached(&self.orch, &self.request, &self.control, reason),
                )
                .await
                {
                    Ok(Ok(record)) => record,
                    Ok(Err(error)) => {
                        log::warn!(
                            "run batch {} keeps its call for {}: it could not be recorded as detached ({error})",
                            self.control.request_id,
                            cause.describe()
                        );
                        return None;
                    }
                    Err(_) => {
                        log::warn!(
                            "run batch {} keeps its call for {}: its detached record could not be written in time",
                            self.control.request_id,
                            cause.describe()
                        );
                        return None;
                    }
                }
            }
        };
        if let Err(error) =
            detached::detach_inline(&record.db, &self.control.request_id, reason).await
        {
            log::warn!("could not record run batch steering: {error}");
        }
        if let Some(held) = self.held.take() {
            release_steered_hold(&self.orch, held).await;
        }
        log::info!(
            "run batch {} answered its call early for {}; it keeps running detached",
            self.control.request_id,
            cause.describe()
        );
        let handle = self.control.handle();
        let text = match (&cause, self.control.unplaced()) {
            (SetAside::Message(message), Some(waiting)) => {
                detached::steered_unplaced_answer_text(&handle, &message.from, &waiting)
            }
            (SetAside::Message(message), None) => {
                detached::steered_answer_text(&handle, &message.from)
            }
            (SetAside::TurnEnded, _) => detached::turn_ended_answer_text(&handle),
        };
        let rx = self
            .rx
            .take()
            .expect("an unanswered call holds its receiver");
        let reply = self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new()));
        // At a turn's end, the call leaves the registry (above), its answer is
        // persisted, and only then does the batch's result become able to wake
        // the job: the end of the turn may have answered it already, or
        // stopped waiting for it to decide.
        if let (SetAside::TurnEnded, Some(run_id), Some(turn_id)) =
            (&cause, self.request.run_id.clone(), self.turn_id.clone())
        {
            crate::orchestrator::lifecycle::settle_late_set_aside(
                &self.orch,
                &run_id,
                &turn_id,
                self.request
                    .tool_use_id
                    .clone()
                    .map(|id| (id, self.control.request_id.clone())),
            )
            .await;
        }
        spawn_detached_resolver(&self.orch, self.control.clone(), record, rx);
        Some(reply)
    }

    /// Answer now with the batch's handle and let it run to its own end.
    async fn detach(&mut self, reason: &str) -> String {
        let record = match self.detached.take() {
            Some(record) => Ok(record),
            None => {
                let by = self
                    .deadlines
                    .answer
                    .checked_sub(DETACH_RECORD_RESERVE)
                    .unwrap_or(self.deadlines.answer);
                match tokio::time::timeout_at(
                    by,
                    record_detached(&self.orch, &self.request, &self.control, reason),
                )
                .await
                {
                    Ok(recorded) => recorded,
                    Err(_) => Err("its record could not be written in time".into()),
                }
            }
        };
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                log::warn!(
                    "run batch {} cannot be parked ({reason}) or detached ({error}); cancelling it so its call answers in time",
                    self.control.request_id
                );
                return self.cancel_in_time(reason).await;
            }
        };
        if let Err(error) =
            detached::detach_inline(&record.db, &self.control.request_id, reason).await
        {
            log::warn!("could not record run batch transport handoff: {error}");
        }
        let backgrounded = self.control.facts().background != Background::Never;
        let text = match self.control.unplaced() {
            _ if backgrounded => {
                log::info!(
                    "run batch {} goes to the background ({reason})",
                    self.control.request_id
                );
                detached::background_answer_text(&self.control.handle(), reason)
            }
            Some(waiting) => {
                log::info!(
                    "run batch {} cannot be parked ({reason}); it is detached unplaced, {waiting}",
                    self.control.request_id
                );
                detached::detach_answer_parked_text(&self.control.handle(), reason, &waiting)
            }
            None => {
                log::info!(
                    "run batch {} cannot be parked ({reason}); it keeps running detached",
                    self.control.request_id
                );
                detached::detach_answer_text(&self.control.handle(), reason)
            }
        };
        let rx = self
            .rx
            .take()
            .expect("an unanswered call holds its receiver");
        spawn_detached_resolver(&self.orch, self.control.clone(), record, rx);
        self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new()))
    }

    /// A host batch that can never park: its response and MCP-tool items are
    /// ended at the grace window with a bound failure that says why, and the
    /// call answers with the batch's real (capped) result.
    async fn answer_capped(&mut self, reason: &str) -> String {
        if self.control.facts().host {
            self.control.interrupt(Interruption::Capped {
                limit: self.deadlines.grace_window,
                name: "host-item cap",
                why: UNPARKED_HOST_BATCH_WHY,
            });
        }
        // Only the end of its turn sets such a call aside (a message cannot:
        // `BatchControl::steer` refuses it), and then it detaches.
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.cancel_in_time(reason).await
    }

    /// The only cancel left: a batch that could neither park nor be recorded
    /// as detached, which therefore has nowhere durable to report. It is
    /// cancelled before it publishes or, if it was already publishing, given
    /// until the deadline, and the call says exactly what that left behind.
    pub async fn cancel_in_time(&mut self, reason: &str) -> String {
        if self.control.abandon(&self.orch) {
            let failure = RunFailure::Cancelled(Some(format!(
                "Cairn could not park this call ({reason}) or record it to finish on its own, so it cancelled the batch; nothing from it was committed. Lifecycle: `{}`.",
                self.control.handle(),
            )));
            return self.finish(AnswerOutcome::Cancelled, failure.envelope());
        }
        // Settlement had already begun, so the batch's own result is the
        // truest answer if it arrives in time.
        if let Some(answer) = self.wait_until(self.deadlines.answer).await {
            return self.answer(answer).await;
        }
        let left = if self.control.commits {
            "so it may have committed; read `cairn:@/vcs/log?limit=5` before re-running"
        } else {
            "but it had no commit_msg, so it committed nothing"
        };
        let failure = RunFailure::Cancelled(Some(format!(
            "Cairn could not park this call ({reason}), and the batch was already publishing its result when the call had to answer, {left}. Lifecycle: `{}`.",
            self.control.handle(),
        )));
        self.finish(AnswerOutcome::Cancelled, failure.envelope())
    }
}

/// How long before its answer deadline a detaching call must have written its
/// row, so the answer still goes out in time if the write fails.
const DETACH_RECORD_RESERVE: std::time::Duration = std::time::Duration::from_millis(500);

impl Drop for CallAnswer {
    fn drop(&mut self) {
        self.orch.steerable_calls.close(&self.control.request_id);
        if self.answered || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        // The batch lives on (parked or detached below); the call did not.
        let stage = self.control.progress(&self.orch.fleet).stage();
        self.control
            .ledger
            .end(ledger::End::Dropped, Some(stage), None);
        let (held, arming) = (self.held.take(), self.arming.take());
        if held.is_some() || arming.is_some() {
            // The transport dropped a held call, or one whose hold was still
            // being armed. A hold that lands becomes the park it would have
            // been; an arming still waiting on the store writes nothing, and
            // its batch is detached instead.
            let (orch, control, rx, request) = (
                self.orch.clone(),
                self.control.clone(),
                self.rx.take(),
                self.request.clone(),
            );
            cairn_common::task::spawn(async move {
                let held = match (held, arming) {
                    (Some(held), _) => Some(held),
                    (None, Some(arming)) => match arming.settle().await {
                        Some(Ok(Ok((record, db, _)))) => Some(HeldCall { record, db }),
                        _ => None,
                    },
                    (None, None) => None,
                };
                match held {
                    Some(held) => park_dropped_hold(&orch, control, held, rx).await,
                    None if control.facts().host => {
                        control.interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()))
                    }
                    None => detach_dropped_call(orch, control, request, None, rx).await,
                }
            });
        } else if self.control.facts().host {
            self.control
                .interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()));
        } else {
            // Nobody is left to read the batch's answer on this call, so it
            // keeps running detached and its result reaches the job.
            cairn_common::task::spawn(detach_dropped_call(
                self.orch.clone(),
                self.control.clone(),
                self.request.clone(),
                self.detached.take(),
                self.rx.take(),
            ));
        }
    }
}

/// Answer a `run` call from its batch's task, within its deadlines.
pub async fn answer_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadlines: CallDeadlines,
    control: std::sync::Arc<BatchControl>,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) -> String {
    let mut call = CallAnswer {
        orch: orch.clone(),
        request: request.clone(),
        control,
        deadlines,
        rx: Some(rx),
        held: None,
        arming: None,
        detached: None,
        never_parks: false,
        turn_id: request
            .run_id
            .as_deref()
            .and_then(|run_id| orch.process_state.get_current_turn_id(run_id)),
        answered: false,
    };
    let control = call.control.clone();
    let turn_id = call.turn_id.clone();
    let register = async {
        let Some(run_id) = request.run_id.as_deref() else {
            return;
        };
        if !known_own_call(orch, request) && !transcript_records_call(orch, request, turn_id).await
        {
            return;
        }
        control.prepared_for_steering.notified().await;
        orch.steerable_calls.open(
            run_id,
            request.tool_use_id.clone(),
            batch_label(&request.payload),
            &control,
        );
        if !request.is_model_facing() {
            return;
        }
        if let Some(message) = pending_steer_at_open(orch, run_id).await {
            let _ = control.steer(&SetAside::Message(message));
        }
    };
    // Identification and the post-registration read run beside the same answer
    // owner across grace. The answer wins when ready and drops unfinished
    // registration work; neither lookup can hold the socket open.
    let mut answer = std::pin::pin!(serve_batch_call(&mut call, orch, request, deadlines));
    tokio::select! {
        biased;
        reply = &mut answer => reply,
        () = register => answer.await,
    }
}

async fn serve_batch_call(
    call: &mut CallAnswer,
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadlines: CallDeadlines,
) -> String {
    let first = if deadlines.holds_past_grace() {
        deadlines.grace
    } else {
        deadlines.work
    };
    // An item that asked for the background answers with the batch's handle
    // now instead of waiting for its window, and so does a steered message
    // when the call can be answered early for it.
    enum FirstWait {
        Waited(Option<Box<BatchAnswer>>),
        Background,
        Steered,
    }
    let control = call.control.clone();
    loop {
        let waited = tokio::select! {
            biased;
            answer = call.wait_until(first) => FirstWait::Waited(answer.map(Box::new)),
            () = control.backgrounded.notified() => FirstWait::Background,
            () = control.steered.notified() => FirstWait::Steered,
        };
        match waited {
            FirstWait::Waited(Some(answer)) => return call.answer(*answer).await,
            FirstWait::Waited(None) => break,
            FirstWait::Background => return call.detach(BACKGROUND_REQUESTED).await,
            FirstWait::Steered => {
                if let Some(reply) = call.detach_for_message().await {
                    return reply;
                }
            }
        }
    }
    call.never_parks = cannot_resume_in_place(orch, request).await;
    if deadlines.holds_past_grace() && call.control.facts().may_park && call.never_parks {
        // A call that can never park keeps waiting on its socket, but its
        // batch gets its durable record now rather than at the work deadline,
        // so the replay boundary and a restart both see it throughout. The
        // row settles quietly if the batch answers on the socket after all.
        match tokio::time::timeout_at(
            deadlines.work,
            record_detached(orch, request, &call.control, NO_RESUMABLE_CALL),
        )
        .await
        {
            Ok(Ok(record)) => call.detached = Some(record),
            Ok(Err(error)) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: {error}",
                call.control.request_id
            ),
            Err(_) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: its write outlived the work window",
                call.control.request_id
            ),
        }
        match call.wait_steerable(deadlines.work).await {
            Ok(Some(answer)) => return call.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
    } else if deadlines.holds_past_grace() && call.control.facts().may_park {
        // Past grace with work time left: stay on the socket, but under the
        // durable record a park would take, so a host restart resumes the
        // turn exactly once. Arming waits on the project store lock, which
        // can be held for minutes, so it runs on its own task while the call
        // keeps watching for its batch's answer. Arming that cannot finish
        // by the work deadline leaves the call without a record, as a call
        // that cannot be bound always has. The "hold" phase in the answer
        // log is the time this took.
        let started = std::time::Instant::now();
        let gate = std::sync::Arc::new(ArmGate::default());
        let task = cairn_common::task::spawn({
            let (orch, request, control, gate) = (
                orch.clone(),
                request.clone(),
                call.control.clone(),
                gate.clone(),
            );
            async move {
                establish_durable_record(
                    &orch,
                    &request,
                    &control,
                    Durable::Hold,
                    deadlines.work,
                    Some(&gate),
                )
                .await
            }
        });
        call.arming = Some(Arming { gate, task });
        let answer = call.race_arming(deadlines.work).await;
        answer_timeline::record_phase("hold", started.elapsed());
        match answer {
            Ok(Some(answer)) => return call.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
    }
    call.park(request).await
}

async fn settle_joined_batch(
    orch: &Orchestrator,
    handle: &str,
    settlement: &RunBatchSettlement,
    joined: Result<BatchAttempts, tokio::task::JoinError>,
    ceiling: Option<String>,
) -> SettledRunBatch {
    let BatchAttempts {
        placed,
        grant_without_result,
    } = match joined {
        Ok(attempts) => attempts,
        Err(error) => {
            let failure = placement_task_failure(&error);
            return SettledRunBatch::failure(failure.text(), failure.status());
        }
    };
    let commits = settlement.commit_msg.is_some();
    let refused = |detail: String| {
        let detail = match settlement.scratch_affinity.as_deref() {
            Some(note) => format!("{detail}\n\n{note}"),
            None => detail,
        };
        let detail = selector::with_default_suffix(settlement.node_default.as_ref(), detail);
        let failure = unexecuted_failure(handle, detail, grant_without_result.clone(), commits);
        SettledRunBatch::failure(failure.text(), failure.status())
    };
    let mut settled = match placed {
        PlacedBatch::Cell(outcome, residence, notes) => {
            let notes = PlacementNotes {
                scratch_affinity: settlement.scratch_affinity.clone(),
                ..*notes
            };
            off_frame(|| {
                settle_routed_run_batch(
                    orch,
                    handle,
                    settlement,
                    residence,
                    *outcome,
                    grant_without_result.clone(),
                    ceiling,
                    notes,
                )
            })
            .await
        }
        PlacedBatch::Refused(refusal) => refused(format!("{refusal}.")),
        PlacedBatch::NoEnvironment(diagnostic) => refused(no_environment_detail(&diagnostic)),
        PlacedBatch::NoRoom(detail) => refused(detail),
    };
    if !settled.suspended {
        settled.text = selector::with_clear_notice(
            settlement.default_clear_notice.as_deref(),
            std::mem::take(&mut settled.text),
        );
    }
    settled
}

/// The sentence for a batch whose environment could not be acquired. A project
/// config the build cannot load is not a machine fault, so that refusal is
/// stated as itself, without the stage labels in front of it.
fn no_environment_detail(diagnostic: &str) -> String {
    match diagnostic.find(crate::fleet::PROJECT_CONFIG_REFUSAL) {
        Some(start) => format!("{}.", &diagnostic[start..]),
        None => format!("this job's environment could not be reached ({diagnostic})."),
    }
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
                crate::mcp::handlers::fence::withheld_login_offer(orch, executor, command)
            })
        };
        if let Some(provider) = item.withheld_login_provider.as_deref() {
            if let Some(tool) = tools.iter().copied().find(|tool| tool.provider == provider) {
                // A held grant is the answer, so it replaces the run-request
                // offer; otherwise the filing sits beside it.
                let held = grant_hint.is_some_and(|hint| hint.held);
                process::append_withheld_login(
                    &mut item.body,
                    tool,
                    if held { None } else { offer() },
                );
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

/// Convert a routed cell outcome into item outcomes and settle it. Every routed
/// batch — fast or suspended — lands here, so there is exactly one publication
/// path and no second one to drift from it.
#[allow(clippy::too_many_arguments)]
async fn settle_routed_run_batch(
    orch: &Orchestrator,
    handle: &str,
    settlement: &RunBatchSettlement,
    residence: BatchResidence,
    outcome: CellOutcome,
    grant_without_result: Option<crate::fleet::GrantWithoutResult>,
    ceiling: Option<String>,
    mut notes: PlacementNotes,
) -> SettledRunBatch {
    if let CellOutcome::Unavailable { reason, diagnostic } = &outcome {
        // Only a structural refusal reaches here: a capacity-shaped one is a
        // wait, and `place_and_run_batch` presents the batch again rather than
        // settling it. Composing "this run could not execute" for a machine
        // that was merely busy is the defect CAIRN-3258 removed.
        debug_assert!(
            !crate::fleet::placement::classify_unavailable(reason, orch.fleet.link_restoration())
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
        request.attempt_id = attempt_id;
    }
    let (outcomes, routed_delta, routed_tracked_modifications) = match serde_json::from_str::<
        Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
    >(&output)
    {
        Ok(mut items) => {
            if let Some(run_context) = settlement.run_context.as_ref() {
                process::record_missed_cache_checkpoints(orch, &run_context.job_id, &items).await;
            }
            let typed: Vec<Option<String>> =
                super::parse_payload::<RunPayload>(&settlement.request)
                    .map(|payload| {
                        payload
                            .commands
                            .into_iter()
                            .map(|item| item.command)
                            .collect()
                    })
                    .unwrap_or_default();
            let refused = process::profile_refused_commands(&items, &typed);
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
                crate::standing_grants::record_uses(orch, cited, &ctx.run_id, "batch", &used).await;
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
                        .push_str(&crate::mcp::handlers::fence::profile_refusal_offer(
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
            (outcomes, mutation_delta, tracked_modifications)
        }
        Err(error) => {
            // The commands ran; only their result is unreadable, so this is a
            // publication failure and must classify as one.
            let failure =
                RunFailure::NotPublished(format!("their result could not be read back ({error})."));
            return SettledRunBatch::failure(failure.text(), failure.status());
        }
    };
    let notes = PlacementNotes {
        scratch: scratch_note,
        ..notes
    };
    off_frame(|| {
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
    .await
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
        CellOutcome::Unavailable { .. } => selector::with_default_suffix(default, text),
        _ => text,
    }
}

#[cfg(test)]
mod refusal_under_default_tests {
    use super::*;

    /// A defaulted batch refused because its machine is drained says the drain
    /// and then where the pin came from; one that ran and failed says nothing
    /// about the default.
    #[test]
    fn a_drained_default_refuses_with_the_drain_and_the_way_out() {
        let default = crate::fleet::placement_default::PlacementDefault {
            selector: ExecutorSelector {
                name: Some("bbs".into()),
                ..ExecutorSelector::default()
            },
            executor_id: Some("exec-bbs".into()),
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

fn environment_rebuild_text(eviction: &crate::fleet::EnvironmentEviction) -> String {
    let why = match &eviction.cause {
        crate::fleet::EvictionCause::Disconnected { absent_ms } => format!(
            "disconnected {} ago and did not come back",
            crate::fleet::describe_quiet_ms(*absent_ms)
        ),
        crate::fleet::EvictionCause::Silent { silent_ms, .. } => format!(
            "stopped answering for {} while still connected",
            crate::fleet::describe_quiet_ms(*silent_ms)
        ),
        crate::fleet::EvictionCause::CannotPrepareProject { project_id, detail } => {
            format!("cannot prepare cells for {project_id} ({detail})")
        }
        crate::fleet::EvictionCause::Drained => {
            "is drained by an operator and nothing live held the environment there".to_string()
        }
        crate::fleet::EvictionCause::CannotFence { detail } => {
            format!("cannot run fenced processes ({detail})")
        }
    };
    let lost = match (&eviction.cause, eviction.lost_processes.as_slice()) {
        // Released only because nothing was live in it, so there were no
        // processes to lose, and saying "terminals or REPLs" would send the
        // agent looking for ones that never existed.
        (crate::fleet::EvictionCause::Drained, []) => {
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
fn check_wait_ended_note(by: &str) -> String {
    format!(
        "when:write checks: the wait for them was ended by a cancel from {by}. The commit above stands. The checks keep running, and their summary reaches this job as a message when they finish."
    )
}

/// A routed committing batch's barrier has published what it carries, or
/// found nothing to publish, so its branch hold ends now
/// ([`detached::release_published`]) and not when its call answers.
async fn release_branch_after_barrier(orch: &Orchestrator, s: &RunBatchSettlement) {
    let (Some(_), Some(request)) = (s.commit_msg.as_ref(), s.routed_request.as_ref()) else {
        return;
    };
    let db = match super::run_context::lookup_run_routed(&orch.db, &s.request).await {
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
async fn settle_run_batch(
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
        crate::mcp::handlers::durable_images::promote_images(orch, &s.request, &mut body).await;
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
    crate::dispatch::claim_final_reminders(orch, run_structure_bytes(&outcomes)).await;
    let composed = compose_run_output(&outcomes, run_budget_for(orch, &s.request));
    let mut result = composed.output();
    let over_ceiling = composed.over_ceiling;
    // A citation the cap elided, or one an omitted or refused item carried,
    // is restored beside its image so the transcript still shows the image.
    // Each is one short line outside the result cap, as the image it names is.
    crate::mcp::handlers::durable_images::cite_stored_images(&mut result);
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
            if let Ok((_, db)) = super::run_context::lookup_run_routed(&orch.db, &s.request).await {
                if let Err(error) =
                    detached::record_snapshot(&db, &request.request_id, &attribution).await
                {
                    log::warn!("could not persist batch snapshot attribution: {error}");
                }
            }
            result.prepend(&format!("{}\n\n", attribution.line()));
        }
    }
    // Every batch a machine ran opens by naming it, selector or not, so a
    // batch is never somewhere its caller cannot see. Host items (MCP tools,
    // decide, REPL sends) run on the host and carry no line.
    if let Some(line) = notes.and_then(|notes| notes.ran_on.as_deref()) {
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
                    let routed = super::run_context::lookup_run_routed(&orch.db, &s.request)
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
                                    super::unpublished_commit_message(&head, &error)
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
                                    super::unpublished_commit_message(&landed.head, &error)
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
    if s.run_context.is_none() && s.commit_msg.is_some() && !crate::jj::is_jj_dir(checkout_path) {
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

/// The Cairn environment a placed process carries to whatever machine runs it.
///
/// A run batch is dispatched to a build cell, and that cell may be on this
/// machine or on an enrolled remote, so only facts that stay true wherever it
/// lands belong here. A resident terminal is placed the same way and states the
/// same identity through this function (see the terminal handler's
/// `terminal_process_env`); everything about the machine — `HOME`, `USER`,
/// `PATH`, `CAIRN_HOME`, XDG and toolchain variables — is the executor's own
/// environment, which it layers this vector over.
///
/// `CAIRN_RUN_ID` is the run whose authority the batch's commands act with. An
/// agent shell is expected to reach `cairn read|write|check run …` with no
/// setup, and the runner authenticates those calls against this run; without it
/// every in-batch CLI invocation is anonymous and every run-scoped tool refuses
/// it. [`process::build_agent_spawn_config`] states the same fact for a batch
/// the host spawns itself — placement must not be what decides whether an agent
/// shell knows who it is.
///
/// `CAIRN_HOME_URI` is the informational canonical job home, resolved by the
/// server. Clients still forward `cairn:~` unchanged.
///
/// `CAIRN_WORKTREE_BRANCH` is the branch a detached cell checkout cannot name
/// for itself, which branch-keyed tooling (`scripts/resolve-branch.ts`) reads.
///
/// `CAIRN_BATCH_EXECUTOR` is the batch's own placement pin, its machine name or
/// platform as JSON, so that a `cairn check run` (or an SDK `checkRun`) inside a
/// batch pinned `executor:{os:"linux"}` asks for a Linux verdict without being
/// told twice. Only `name` and `os` are inherited: what a check needs from a
/// machine is its configuration's to declare, never the batch's. A batch the
/// host spawns itself never carries a pin (the run tool places every pinned
/// process batch), so [`process::build_agent_spawn_config`] has nothing to
/// state here.
///
/// Transport is deliberately absent. The callback URL and the MCP secret
/// describe the machine the runner runs on, not the batch, and the CLI resolves
/// both from the environment it actually executes in. On a colocated executor
/// that resolves to this runner and the shell authenticates with nothing
/// plumbed through; on a remote executor nothing resolves and the CLI reports an
/// unreachable runner, which is true, rather than a loopback address naming a
/// different machine's runner.
pub(crate) fn placed_process_env(
    run_id: Option<&str>,
    home_uri: Option<&str>,
    branch_target_rev: Option<&str>,
    managed_workspace_branch: Option<&str>,
    batch_executor: Option<&cairn_common::executor_protocol::ExecutorSelector>,
) -> Vec<(String, String)> {
    let mut env = Vec::new();
    if let Some(run_id) = run_id.filter(|run_id| !run_id.is_empty()) {
        env.push(("CAIRN_RUN_ID".to_string(), run_id.to_string()));
        if let Some(home_uri) = home_uri {
            env.push(("CAIRN_HOME_URI".to_string(), home_uri.to_string()));
        }
    }
    if let Some(branch) = branch_target_rev.or(managed_workspace_branch) {
        env.push(("CAIRN_WORKTREE_BRANCH".to_string(), branch.to_string()));
    }
    if let Some(pin) = batch_executor.and_then(|selector| selector.placement_pin()) {
        env.push((
            cairn_common::executor_protocol::BATCH_EXECUTOR_ENV.to_string(),
            serde_json::to_string(&pin).expect("an executor selector serializes"),
        ));
    }
    env
}

/// The canonical home URI of a run's job, resolved through the database that
/// run routes to.
///
/// It is informational wherever it is stated (`CAIRN_HOME_URI` on a batch, a
/// terminal, or a REPL), so a failed lookup is logged and yields `None` rather
/// than refusing the spawn.
pub(crate) async fn job_home_uri(
    orch: &Orchestrator,
    run_id: &str,
    job_id: &str,
) -> Option<String> {
    let resolved = async {
        let db = crate::execution::routing::routing_db_for_id(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        crate::jobs::queries::home_uri_for_job(&db, job_id)
            .await
            .map_err(|error| error.to_string())
    }
    .await;
    resolved.unwrap_or_else(|error: String| {
        tracing::warn!(%job_id, %error, "could not resolve a job's home URI");
        None
    })
}

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_common::executor_protocol::CellCommandClass;

    pub fn named(name: &str) -> ExecutorSelector {
        ExecutorSelector {
            name: Some(name.into()),
            ..ExecutorSelector::default()
        }
    }

    pub fn test_placement(commit_present: bool) -> BatchPlacement {
        let mut template = identity_request("project", "project");
        template.mutation_policy = MutationPolicy::AllowDelta;
        template.executor = Some(named("local"));
        BatchPlacement {
            template,
            environment: None,
            residence: BatchResidence::Home,
            commit_present,
            capacity_wait_budget: None,
            ceiling_horizon_unix_ms: u64::MAX,
            node_default: false,
            home_selector: None,
            hermetic_pin: None,
        }
    }

    pub fn shell(timeout: Option<u32>) -> (String, Result<RunSpec, String>) {
        (
            "shell".into(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "true".into(),
                args: Vec::new(),
                timeout,
            }),
        )
    }

    pub fn identity_request(project_id: &str, repository_id: &str) -> CellRequest {
        CellRequest {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            project_id: project_id.into(),
            repository: cairn_common::executor_protocol::RepositoryLocator::ColocatedPath {
                project_id: project_id.into(),
                repository_id: repository_id.into(),
                absolute_path: "/repository".into(),
            },
            base_commit: "base".into(),
            command: "true".into(),
            command_class: CellCommandClass::Other,
            placement_work_class:
                cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
            owner: None,
            cwd: String::new(),
            env: Vec::new(),
            priority: CellPriority::AgentInteractive,
            wait_horizon_unix_ms: 1,
            waiting_since_unix_ms: 0,
            timeout_ms: 1,
            mutation_policy: MutationPolicy::PureVerdict,
            requesting_job_id: None,
            affinity_key: None,
            executor: None,
            pinned_executor_id: None,
            placement_mobility: Default::default(),
            verdict_platforms: Vec::new(),
            avoided_executor_ids: Vec::new(),
            project_requirements: Default::default(),
            sealed_workspace_check: None,
            command_resource_identity: None,
            resource_reservation: Default::default(),
            learned_estimate: None,
            scratch_sync: None,
            home_affinity: None,
            publication: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        }
    }

    /// A job home held by batch 1, whose request id no reply may name.
    pub fn busy_home() -> occupancy::Occupant {
        occupancy::Occupant {
            request_id: "batch-uuid-1".into(),
            handle: "cairn:~/batches/1".into(),
            executor_id: Some("bgsrv-mac".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;
    use cairn_common::executor_protocol::CellCommandClass;

    /// cairn/8669: a batch rejoining its job's existing home names the machine
    /// and what that machine says it waits behind, and is refused only once
    /// that wait outlasts its own declared bound; an undeclared batch keeps
    /// the ceiling.
    #[test]
    fn a_rejoining_batch_names_what_it_waits_behind_and_is_answered_past_its_bound() {
        let since = 1_765_234_480_000; // 2025-12-08T22:54:40Z
        let blocked = crate::fleet::HomeReattachment {
            executor_name: "bginf-studio".into(),
            since_unix_ms: since,
            phase: Some(
                "waiting for this execution environment's operation lock, held by the dependency catalog publication after batch 0b1961b2"
                    .into(),
            ),
        };
        let ten_minutes = Some(std::time::Duration::from_secs(600));
        let early = home_reattachment_wait(&blocked, ten_minutes, since + 60_000);
        assert_eq!(
            early.waiting,
            "acquiring the job's execution environment on bginf-studio: waiting for this execution environment's operation lock, held by the dependency catalog publication after batch 0b1961b2 (since 22:54:40Z)"
        );
        assert_eq!(early.refusal, None);
        let late = home_reattachment_wait(&blocked, ten_minutes, since + 600_001);
        assert_eq!(late.waiting, early.waiting, "the line does not churn");
        let refusal = late.refusal.expect("past its declared bound");
        assert!(refusal.contains("declared 10m timeout"), "{refusal}");
        assert!(
            refusal.contains("dependency catalog publication after batch 0b1961b2"),
            "{refusal}"
        );
        assert_eq!(
            home_reattachment_wait(&blocked, None, since + 6 * 3_600_000).refusal,
            None,
            "a batch that declared nothing waits on the ceiling"
        );
        let silent = crate::fleet::HomeReattachment {
            phase: None,
            ..blocked
        };
        assert!(home_reattachment_wait(&silent, None, since)
            .waiting
            .contains("bginf-studio has not answered yet"));
    }

    /// A committing batch behind an occupant that has not got the home yet
    /// says so, rather than that the occupant is running.
    #[test]
    fn a_home_wait_behind_an_unstarted_occupant_says_it_has_not_started() {
        let acquiring = occupancy::Occupant {
            executor_id: None,
            ..testing::busy_home()
        };
        let waiting = home_wait_sentence(&acquiring, None);
        assert!(waiting.contains("has not started"), "{waiting}");
        assert!(!waiting.contains("running"), "{waiting}");
    }

    /// A service's default branch is not a `branch:` the service asked for: it
    /// places a tree-bound batch on the base tip and leaves a host batch (an
    /// MCP tool, a machine service's included) on the host, verdict-only either way. A
    /// branch a caller names is still refused on a host batch.
    #[test]
    fn a_service_default_branch_applies_only_to_a_tree_bound_batch() {
        let main = || Some("main".to_string());
        assert_eq!(
            BatchCoordinate::decide(None, main(), true),
            Ok(BatchCoordinate {
                branch: main(),
                verdict_only: true,
                own_coordinate: false,
            }),
            "a service's code or shell batch runs on the default branch, verdict-only"
        );
        assert_eq!(
            BatchCoordinate::decide(None, main(), false),
            Ok(BatchCoordinate {
                branch: None,
                verdict_only: true,
                own_coordinate: false,
            }),
            "a service's host batch carries no branch and still publishes nothing"
        );
        assert_eq!(
            BatchCoordinate::decide(Some("agent/x".into()), main(), true),
            Ok(BatchCoordinate {
                branch: Some("agent/x".into()),
                verdict_only: true,
                own_coordinate: false,
            }),
            "a branch the service names wins over its default"
        );
        let refusal = BatchCoordinate::decide(Some("main".into()), main(), false).unwrap_err();
        assert_eq!(
            BatchCoordinate::decide(Some("main".into()), None, false),
            Err(refusal),
            "an explicit branch on a host batch is refused for anyone"
        );
        assert_eq!(
            BatchCoordinate::decide(None, None, false),
            Ok(BatchCoordinate {
                branch: None,
                verdict_only: false,
                own_coordinate: true,
            }),
            "an agent's host batch settles against its own coordinate, as before"
        );
        assert_eq!(
            BatchCoordinate::decide(Some("main".into()), None, true),
            Ok(BatchCoordinate {
                branch: Some("main".into()),
                verdict_only: true,
                own_coordinate: false,
            })
        );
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
    fn local_home() -> HomeExecutor {
        HomeExecutor {
            executor_id: "colocated".into(),
        }
    }
    #[test]
    fn only_home_batches_receive_the_home_pin() {
        assert_eq!(home_bound_pin(None), None);
        assert_eq!(
            home_bound_pin(Some(&local_home())),
            Some("colocated".to_string())
        );
    }
    /// The note says which way the machine was lost, because the two send an
    /// agent looking in different places, and it names what was running there
    /// rather than a generic "terminals or REPLs".
    #[test]
    fn the_rebuild_note_names_the_cause_and_the_processes_lost() {
        let silent = crate::fleet::EnvironmentEviction {
            executor: "bbs".into(),
            cause: crate::fleet::EvictionCause::Silent {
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
    /// A batch that executed and then failed still says where; one that never
    /// ran says nothing ran and names no machine as though it had.
    #[test]
    fn only_an_executed_outcome_names_the_machine_it_ran_on() {
        let notes = PlacementNotes {
            ran_on: Some("Ran on **bgsrv-ub** (linux).".into()),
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
    /// The environment on `bglab-mac`, which a selector for `local` does not
    /// match, with whatever is running in its tree.
    fn home_elsewhere(resident_processes: &[&str]) -> HomeFacts {
        HomeFacts {
            executor_name: "bglab-mac".into(),
            satisfies_selector: Some(false),
            resident_processes: resident_processes.iter().map(|p| p.to_string()).collect(),
            cannot_hold: None,
            outdated_protocol: None,
        }
    }
    /// An absent home asked for something only its live advertisement can say:
    /// a verdict batch goes where it asked, and a committing batch beside a live
    /// process stays home so acquisition can answer, never a refusal on a guess.
    #[test]
    fn uncertainty_about_an_absent_home_is_never_a_refusal() {
        let unknown = HomeFacts {
            satisfies_selector: None,
            ..home_elsewhere(&["terminal `dev`"])
        };
        let toolchains = ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        };
        assert_eq!(
            BatchResidence::decide(Some(&toolchains), Some(&unknown), false),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            BatchResidence::decide(Some(&toolchains), Some(&unknown), true),
            Ok(BatchResidence::Home)
        );
    }
    #[test]
    fn no_selector_or_a_matching_home_keeps_the_batch_home() {
        let home = home_elsewhere(&["terminal `dev`"]);
        assert_eq!(
            BatchResidence::decide(None, Some(&home), true),
            Ok(BatchResidence::Home)
        );
        assert_eq!(
            BatchResidence::decide(Some(&ExecutorSelector::default()), Some(&home), true),
            Ok(BatchResidence::Home)
        );
        let matching = HomeFacts {
            satisfies_selector: Some(true),
            ..home_elsewhere(&["terminal `dev`"])
        };
        assert_eq!(
            BatchResidence::decide(Some(&named("bglab-mac")), Some(&matching), true),
            Ok(BatchResidence::Home)
        );
        // No machine known to hold the environment: nothing to share.
        assert_eq!(
            BatchResidence::decide(Some(&named("local")), None, true),
            Ok(BatchResidence::Detached)
        );
    }
    /// cairn/4931 specimen B: bgsrv-ub, which holds the environment, can never
    /// hold this cargo test, and bglab-mac can. No selector is involved.
    fn home_too_small(resident_processes: &[&str]) -> HomeFacts {
        HomeFacts {
            executor_name: "bgsrv-ub".into(),
            satisfies_selector: Some(true),
            resident_processes: resident_processes.iter().map(|p| p.to_string()).collect(),
            cannot_hold: Some(CannotHold {
                ceiling: cairn_common::executor_protocol::MemoryCeiling {
                    estimate_bytes: 10_307_921_510,
                    ceiling_bytes: 8_282_086_656,
                    killed_here: None,
                },
                alternative_executor_id: "exec-bglab-mac".into(),
                alternative_executor_name: "bglab-mac".into(),
            }),
            outdated_protocol: None,
        }
    }

    /// fedora holds the environment and speaks the protocol just below what
    /// agent batches rely on; nothing about the batch's selector is involved.
    fn home_updating(resident_processes: &[&str]) -> HomeFacts {
        HomeFacts {
            executor_name: "fedora".into(),
            satisfies_selector: Some(true),
            resident_processes: resident_processes.iter().map(|p| p.to_string()).collect(),
            cannot_hold: None,
            outdated_protocol: Some(OutdatedHome {
                detail: "speaks v186; this needs v187 for bounded preparation".into(),
                alternative_executor_id: Some("bbs".into()),
            }),
        }
    }

    /// An executor update keeps the home and moves the batch: it leaves for
    /// the machine that can run it, pinned there, unless it would strand a live
    /// process, its selector names the machine, or no machine can; then it
    /// waits for the update saying what binds it, never refused.
    #[test]
    fn a_batch_leaves_a_home_too_old_for_it_unless_bound_and_then_waits_saying_why() {
        for (commit, live) in [(false, &["terminal `dev`"][..]), (true, &[][..])] {
            let home = home_updating(live);
            assert_eq!(
                BatchResidence::decide(None, Some(&home), commit),
                Ok(BatchResidence::Detached)
            );
            assert_eq!(
                update_gap(None, &home, BatchResidence::Detached, commit),
                Some(UpdateGap::LeavesFor {
                    executor_id: "bbs".into(),
                    detail: "speaks v186; this needs v187 for bounded preparation".into(),
                })
            );
        }
        // The colocated home of a single-machine setup: nowhere else to go,
        // so the batch stays warm and waits instead of a cold cell beside it.
        let mut alone = home_updating(&[]);
        alone
            .outdated_protocol
            .as_mut()
            .unwrap()
            .alternative_executor_id = None;
        assert_eq!(
            BatchResidence::decide(None, Some(&alone), true),
            Ok(BatchResidence::Home)
        );
        let Some(UpdateGap::Waits(wait)) = update_gap(None, &alone, BatchResidence::Home, true)
        else {
            panic!("the batch says what it waits for");
        };
        assert!(
            wait.ends_with("because no other connected machine can run it now"),
            "{wait}"
        );
        let bound = home_updating(&["terminal `dev`"]);
        assert_eq!(
            BatchResidence::decide(None, Some(&bound), true),
            Ok(BatchResidence::Home)
        );
        let wait = outdated_home_wait(None, &bound, true).unwrap();
        assert!(
            wait.starts_with("fedora holds this job's execution environment and speaks v186")
                && wait.ends_with("terminal `dev` is running in this job's working tree there"),
            "{wait}"
        );
        let fedora = named("fedora");
        let unbound = home_updating(&[]);
        assert_eq!(
            BatchResidence::decide(Some(&fedora), Some(&unbound), false),
            Ok(BatchResidence::Home)
        );
        let wait = outdated_home_wait(Some(&fedora), &unbound, false).unwrap();
        assert!(wait.ends_with("`executor` names that machine"), "{wait}");
        let note = outdated_home_note("fedora", "bbs", "speaks v186; this needs v187");
        assert!(
            note.starts_with("It ran on **bbs** because fedora's executor speaks v186")
                && note.contains("environment there is unchanged"),
            "{note}"
        );
    }
    /// A home that cannot hold the batch is a reason to leave exactly as a
    /// selector it fails is: verdict batches and committing batches with
    /// nothing live in the tree both run where placement says they fit.
    #[test]
    fn a_batch_its_home_cannot_hold_detaches_unless_it_would_strand_a_live_process() {
        assert_eq!(
            BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), false),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            BatchResidence::decide(None, Some(&home_too_small(&[])), true),
            Ok(BatchResidence::Detached)
        );
    }
    /// The one binding constraint is a live process sharing the tree, and the
    /// refusal names it and the numbers, never an "execution home".
    #[test]
    fn a_committing_batch_its_home_cannot_hold_beside_a_live_process_is_refused_by_name() {
        let refusal =
            BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), true)
                .expect_err("a commit elsewhere would strand the terminal's tree");
        assert!(refusal.contains("terminal `dev` is running"), "{refusal}");
    }
    /// cairn/6426 (a): a commitless batch whose job's home is running another
    /// batch is placed at once on a cell of its own: no environment to
    /// acquire, its edits discarded, pinned beside the home when it named no
    /// machine, and its result saying why.
    #[test]
    fn a_commitless_batch_beside_a_busy_home_runs_on_a_cell_of_its_own() {
        let mut placement = test_placement(false);
        placement.template.executor = None;
        let note = placement.go_hermetic(&busy_home(), Some("bgsrv-mac".into()), Some("bgsrv-mac"));
        assert!(placement.environment.is_none(), "nothing waits on the home");
        assert_eq!(placement.residence, BatchResidence::Detached);
        let request = placement.attempt(None, false, placement.residence);
        assert_eq!(request.pinned_executor_id.as_deref(), Some("bgsrv-mac"));
        assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);
        assert!(
            note.contains("working tree on bgsrv-mac was running batch `cairn:~/batches/1`"),
            "{note}"
        );
        assert!(!note.contains("batch-uuid-1"), "{note}");
        let notes = PlacementNotes {
            hermetic: Some(note.clone()),
            ..PlacementNotes::default()
        };
        assert_eq!(notes.executed().as_deref(), Some(note.as_str()));
        assert_eq!(notes.claimed().as_deref(), Some(note.as_str()));

        // One that named a machine keeps its own selector and gets no pin.
        let mut named = test_placement(false);
        named.go_hermetic(&busy_home(), Some("bgsrv-mac".into()), None);
        let request = named.attempt(None, false, named.residence);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&named_selector("local")));
    }
    fn named_selector(name: &str) -> ExecutorSelector {
        named(name)
    }
    #[test]
    fn a_home_attempt_is_pinned_and_keeps_its_commit() {
        let home = HomeExecutor {
            executor_id: "bglab-mac".into(),
        };
        let committing = test_placement(true);
        let request = committing.attempt(Some(&home), true, BatchResidence::Home);
        assert_eq!(request.pinned_executor_id.as_deref(), Some("bglab-mac"));
        assert_eq!(request.mutation_policy, MutationPolicy::AllowDelta);
        let detached = committing.attempt(Some(&home), true, BatchResidence::Detached);
        assert_eq!(detached.pinned_executor_id, None);
        assert_eq!(detached.mutation_policy, MutationPolicy::AllowDelta);
    }
    /// cairn/5360's acceptance, as the run path decides it: the job's
    /// environment is on bginf-halo and a batch names fedora. It goes to fedora
    /// (unpinned and carrying fedora's selector, so placement can choose nothing
    /// else), or it is refused naming bginf-halo and the live process. It is
    /// never pinned to bginf-halo while asking for fedora, except in the one
    /// uncertain case, where it still carries the selector and placement refuses
    /// the mismatch (`fleet::tests::a_batch_naming_another_machine_than_its_environment_runs_there_or_nowhere`).
    #[test]
    fn a_batch_pinning_b_beside_an_environment_on_a_runs_on_b_or_is_refused_naming_a() {
        let fedora = named("fedora");
        let on_halo = |live: &[&str]| HomeFacts {
            executor_name: "bginf-halo".into(),
            satisfies_selector: Some(false),
            resident_processes: live.iter().map(|p| p.to_string()).collect(),
            cannot_hold: None,
            outdated_protocol: None,
        };
        let halo = HomeExecutor {
            executor_id: "bginf-halo".into(),
        };
        let placement = |commit_present: bool| {
            let mut placement = test_placement(commit_present);
            placement.template.executor = Some(fedora.clone());
            placement
        };

        // A verdict-only batch goes where it asked, even beside a live terminal.
        let residence =
            BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), false)
                .unwrap();
        assert_eq!(residence, BatchResidence::Detached);
        let request = placement(false).attempt(Some(&halo), true, residence);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&fedora));
        assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);

        // A committing batch with nothing live in the environment goes too.
        let residence = BatchResidence::decide(Some(&fedora), Some(&on_halo(&[])), true).unwrap();
        assert_eq!(residence, BatchResidence::Detached);
        let request = placement(true).attempt(Some(&halo), true, residence);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&fedora));

        // A committing batch beside a live terminal is refused naming both.
        let refusal =
            BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), true)
                .unwrap_err();
        assert!(
            refusal.contains("terminal `lab` is running in this job's working tree on bginf-halo"),
            "{refusal}"
        );

        // Uncertain: the batch stays home, but its attempt keeps the selector.
        let unknown = HomeFacts {
            satisfies_selector: None,
            ..on_halo(&["terminal `lab`"])
        };
        let residence = BatchResidence::decide(Some(&fedora), Some(&unknown), true).unwrap();
        assert_eq!(residence, BatchResidence::Home);
        let request = placement(true).attempt(Some(&halo), true, residence);
        assert_eq!(request.pinned_executor_id.as_deref(), Some("bginf-halo"));
        assert_eq!(request.executor.as_ref(), Some(&fedora));
    }
    fn script(timeout: Option<u32>) -> (String, Result<RunSpec, String>) {
        (
            "script".into(),
            Ok(RunSpec::Script {
                admission: None,
                program: "true".into(),
                args: Vec::new(),
                timeout,
                stdin: None,
            }),
        )
    }
    fn process_timeout(spec: &(String, Result<RunSpec, String>)) -> Option<u32> {
        match &spec.1 {
            Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) => *timeout,
            _ => None,
        }
    }
    /// The single clamp, stated as the contract it enforces: an omitted bound
    /// means "run to completion", an explicit bound is honored, and only the
    /// batch ceiling shortens anything. A second, smaller bound underneath the
    /// ceiling is exactly the defect this replaces.
    #[test]
    fn an_omitted_timeout_runs_to_completion_and_only_the_ceiling_clamps() {
        assert_eq!(
            clamp_run_item_timeout_ms(Some(u32::MAX)),
            MAX_RUN_ITEM_TIMEOUT_MS
        );
        // The item bound and the batch ceiling are one number, so no layer can
        // kill an item before the batch's own loud guard would.
        assert_eq!(
            std::time::Duration::from_millis(u64::from(MAX_RUN_ITEM_TIMEOUT_MS)),
            RUN_BATCH_CEILING
        );
    }
    /// Every process item leaves the resolver carrying a settled bound, so no
    /// layer below re-derives one. An omitted bound becomes the ceiling; a
    /// fleet-configured default never appears.
    #[test]
    fn run_item_timeouts_settle_once_and_never_undercut_an_explicit_bound() {
        let mut resolved = vec![
            shell(None),
            script(None),
            shell(Some(1_800)),
            shell(Some(3_600_000)),
        ];

        apply_run_item_timeouts(&mut resolved);

        assert_eq!(process_timeout(&resolved[0]), Some(MAX_RUN_ITEM_TIMEOUT_MS));
        assert_eq!(process_timeout(&resolved[1]), Some(MAX_RUN_ITEM_TIMEOUT_MS));
        assert_eq!(process_timeout(&resolved[2]), Some(1_800));
        assert_eq!(process_timeout(&resolved[3]), Some(3_600_000));
    }
    /// A host-executed item (MCP tool call, REPL send) never enters the routed,
    /// suspendable path, so the ceiling above it is the grace window rather than
    /// the batch ceiling. Advertising the batch ceiling over it would promise a
    /// bound the transport underneath cannot honor: the call would still be
    /// attached when the socket gave up, and the whole batch's output would be
    /// discarded — the original defect, reached by a different door.
    #[test]
    fn a_host_item_is_bounded_by_what_its_transport_can_actually_honor() {
        assert_eq!(
            std::time::Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS)),
            RUN_GRACE_WINDOW
        );

        // An explicit bound is clamped to what the host path can deliver, so an
        // over-long ask becomes an honest item timeout instead of a transport
        // death that discards every other item's output too.
        assert_eq!(
            clamp_host_item_timeout_ms(Some(u32::MAX)),
            Some(MAX_HOST_ITEM_TIMEOUT_MS)
        );
        assert_eq!(clamp_host_item_timeout_ms(Some(5_000)), Some(5_000));

        // `None` is preserved, not filled: "runs to completion" is a promise only
        // the suspendable path can keep, and these items have their own defaults.
        assert_eq!(clamp_host_item_timeout_ms(None), None);

        // A response or decide item keeps its ask through the seam, so its
        // timeout can name both the ask and the cap that overrode it.
        let mut resolved = vec![(
            "response".into(),
            Ok(RunSpec::ResponseCall {
                response_id: "test".into(),
                project: None,
                args: serde_json::json!({}),
                timeout: Some(310_000),
                background: None,
            }),
        )];
        apply_run_item_timeouts(&mut resolved);
        assert!(matches!(
            &resolved[0].1,
            Ok(RunSpec::ResponseCall {
                timeout: Some(310_000),
                ..
            })
        ));
    }
    /// A model call's bound is the cap whenever the cap is what holds it, and
    /// then carries the ask it overrode; an ask under the cap is its own bound.
    #[test]
    fn a_model_items_bound_records_whether_the_cap_or_the_caller_set_it() {
        use std::time::Duration;
        let cap = Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS));

        let over = host_item_bound(Some(310_000));
        assert_eq!(over.limit, cap);
        let capped = over.cap.as_ref().expect("the cap decided it");
        assert_eq!(capped.requested, Some(Duration::from_secs(310)));

        let unasked = host_item_bound(None);
        assert_eq!(unasked.limit, cap);

        let under = host_item_bound(Some(300));
        assert_eq!(under.limit, Duration::from_millis(300));
        assert_eq!(under.cap, None);
    }
    /// `CellRequest.timeout_ms` is the request's own bound. Sequential items add
    /// up, parallel items overlap, and neither may exceed the ceiling the host
    /// enforces — a request claiming more time than the batch can legally take
    /// is the same class of disagreement that lost the original suite's output.
    fn payload(value: serde_json::Value) -> RunPayload {
        serde_json::from_value(value).expect("a run payload")
    }
    #[tokio::test]
    async fn an_exhausted_capacity_budget_links_its_request_lifecycle() {
        let mut wait = CapacityWait::new(Some(std::time::Duration::ZERO));
        let text = wait.hold("cairn:~/batches/5", "full").await.unwrap_err();
        assert!(text.contains("`cairn:~/batches/5`"), "{text}");
        let text = wait
            .hold_binding("cairn:~/batches/5", "store busy")
            .await
            .unwrap_err();
        assert!(
            text.contains("branch could not be bound at grant"),
            "{text}"
        );
        assert!(!text.contains("machine had no room"), "{text}");
    }
    #[test]
    fn a_declared_budget_counts_from_when_the_batch_starts_waiting_for_room() {
        let mut placement = test_placement(false);
        placement.capacity_wait_budget = Some(std::time::Duration::from_secs(1));
        placement.ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms();
        placement.template.wait_horizon_unix_ms = placement.ceiling_horizon_unix_ms;
        // Provisioning time passes before the home is in hand. None of it may
        // come out of the declared second.
        std::thread::sleep(std::time::Duration::from_millis(50));
        let before = crate::fleet::unix_time_ms();
        let wait = placement.begin_waiting_for_room();
        let after = crate::fleet::unix_time_ms();
        let horizon = placement.template.wait_horizon_unix_ms;
        assert!(
            (before + 1_000..=after + 1_000).contains(&horizon),
            "horizon {horizon} not one second from [{before}, {after}]"
        );
        assert_eq!(wait.budget, Some(std::time::Duration::from_secs(1)));
        // Every later presentation carries the same number.
        let home = HomeExecutor {
            executor_id: "local".into(),
        };
        let attempt = placement.attempt(Some(&home), true, BatchResidence::Home);
        assert_eq!(attempt.wait_horizon_unix_ms, horizon);
    }
    #[test]
    fn no_horizon_derived_for_a_batch_reaches_past_its_ceiling() {
        let now = crate::fleet::unix_time_ms();
        let ceiling = now + 500;
        assert_eq!(
            room_wait_horizon_unix_ms(Some(std::time::Duration::from_secs(60)), ceiling),
            ceiling
        );
        assert_eq!(room_wait_horizon_unix_ms(None, ceiling), ceiling);
        let declared =
            room_wait_horizon_unix_ms(Some(std::time::Duration::from_millis(1)), now + 60_000);
        assert!(declared < now + 60_000, "{declared}");
    }
    /// Waiting for room is bounded by what the agent itself declared, and only
    /// by that. "Run to completion" is a willingness to wait out a busy machine,
    /// so a batch that bounded nothing is held to the ceiling alone; a batch
    /// that bounded every item said what it is worth, and queueing past that
    /// would keep the letter of the bound and none of its meaning.
    /// The typed payload the host holds and the raw payload the client sent
    /// must yield the same need, or the two sides of the socket disagree about
    /// how long the call may stay open.
    #[test]
    fn the_host_and_the_client_compute_the_same_declared_need() {
        for (raw, sequential) in [
            (
                serde_json::json!({"commands":[{"command":"bun test"}]}),
                false,
            ),
            (
                serde_json::json!({"commands":[
                    {"command":"a","timeout":1000},
                    {"command":"b"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"commands":[
                    {"command":"a","timeout":1000},
                    {"command":"b","timeout":4000}
                ]}),
                false,
            ),
            (
                serde_json::json!({"sequential": true, "commands":[
                    {"command":"a","timeout":1000},
                    {"command":"b","timeout":4000}
                ]}),
                true,
            ),
            (
                serde_json::json!({"commands":[
                    {"target":"cairn://models/decide","timeout":600000},
                    {"code":"1","interpreter":"python","repl":"s","timeout":600000}
                ]}),
                false,
            ),
        ] {
            assert_eq!(
                cairn_common::run_contract::declared_need(
                    declared_items(&payload(raw.clone())),
                    sequential
                ),
                cairn_common::run_contract::declared_need_of_payload(&raw),
                "{raw}"
            );
        }
    }
    #[test]
    fn the_cell_request_budget_reflects_the_batch_not_a_fleet_default() {
        assert_eq!(
            batch_execution_budget_ms(&[shell(Some(3_000)), shell(Some(4_000))], true),
            7_000
        );
        assert_eq!(
            batch_execution_budget_ms(&[shell(Some(3_000)), shell(Some(4_000))], false),
            4_000
        );
        assert_eq!(
            batch_execution_budget_ms(&[shell(None)], false),
            MAX_RUN_ITEM_TIMEOUT_MS
        );
        // Three no-timeout items sequentially would be eighteen hours; the host
        // kills the batch at six, so the request may not claim more.
        assert_eq!(
            batch_execution_budget_ms(&[shell(None), shell(None), shell(None)], true),
            MAX_RUN_ITEM_TIMEOUT_MS
        );
    }
    /// The ceiling exists so a command that never exits fails loudly instead of
    /// parking its agent forever. Its failure must classify as a run failure (an
    /// action run reads outcomes by text) and must name the remedy, since the
    /// only batch that reaches six hours is one that should have been a terminal.
    #[test]
    fn the_batch_ceiling_fails_loudly_and_names_the_remedy() {
        // Far above any legitimate suite, and strictly below the transport
        // ceilings above it (a 6-day callback, a 7-day agent tool timeout), so a
        // wedged batch is always the layer that gives up first.
        assert!(RUN_BATCH_CEILING > RUN_GRACE_WINDOW);
        assert!(RUN_BATCH_CEILING < std::time::Duration::from_secs(6 * 24 * 60 * 60));
    }
    /// The grace window decides the shape of the call and nothing else, so a
    /// dev/test override must move it without touching any item's kill bound.
    /// The two sides of correlation never share a spelling: the transcript holds
    /// the JSON the model emitted, with every optional it did not use simply
    /// absent, while the callback payload arrives re-serialized by cairn-cmd,
    /// which writes those optionals out as explicit nulls. Identity has to be the
    /// batch itself, or a suspension would find no call and the whole grace
    /// contract would silently fall back to the inline await it replaced.
    #[test]
    fn a_batch_correlates_with_its_call_across_encodings() {
        let model_emitted = serde_json::json!({
            "commands": [{ "command": "bun run test:rust", "description": "the suite" }],
            "commit_msg": "land it"
        });
        let re_serialized = serde_json::json!({
            "commands": [{
                "command": "bun run test:rust",
                "description": "the suite",
                "timeout": null,
                "target": null,
                "payload": null,
                "code": null,
                "background": null,
                "interpreter": null,
                "repl": null,
                "waitFor": null
            }],
            "sequential": null,
            "stop_on_error": null,
            "commit_msg": "land it",
            "branch": null
        });
        let expected = batch_identity(&re_serialized).expect("the callback payload is a batch");
        for name in ["run", "mcp__cairn__run"] {
            for summary in [None, Some("Run the suite")] {
                let mut input = model_emitted.clone();
                if let Some(summary) = summary {
                    input["toolSummary"] = serde_json::json!(summary);
                }
                let event = serde_json::json!({"toolUses":[{
                    "id":"provider-run-id", "name":name, "input":input
                }]})
                .to_string();
                assert_eq!(
                    super::super::tool_use_correlation::claim_from_events(
                        &[event],
                        &std::collections::HashSet::new(),
                        |name, input| is_this_batchs_call(name, input, &expected),
                    ),
                    Claim::One("provider-run-id".into()),
                    "{name} carrying this batch must correlate whatever the encoding"
                );
            }
        }
    }
    /// Correlation stays an identity, not a category. Another `run` call in the
    /// same turn is a different call, and answering it would deliver this
    /// batch's result to the wrong tool use.
    #[test]
    fn a_different_batch_in_the_same_turn_is_not_this_call() {
        let expected = batch_identity(&serde_json::json!({
            "commands": [{ "command": "bun run test:rust" }]
        }))
        .expect("the callback payload is a batch");
        for (label, other) in [
            (
                "a different command",
                serde_json::json!({ "commands": [{ "command": "bun run check:rust" }] }),
            ),
            (
                "the same command under a different batch option",
                serde_json::json!({
                    "commands": [{ "command": "bun run test:rust" }],
                    "branch": "main"
                }),
            ),
            (
                "not a batch at all",
                serde_json::json!({ "paths": ["file:x"] }),
            ),
        ] {
            assert!(
                !is_this_batchs_call("run", &other, &expected),
                "{label} must not correlate"
            );
        }
        assert!(
            !is_this_batchs_call(
                "read",
                &serde_json::json!({ "commands": [{ "command": "bun run test:rust" }] }),
                &expected
            ),
            "only a run call can be a run batch's origin"
        );
    }
    #[test]
    fn the_grace_override_moves_only_the_call_shape() {
        assert_eq!(run_grace_window(), RUN_GRACE_WINDOW);
        std::env::set_var("CAIRN_RUN_GRACE_MS", "25");
        assert_eq!(run_grace_window(), std::time::Duration::from_millis(25));
        std::env::set_var("CAIRN_RUN_GRACE_MS", "not-a-number");
        assert_eq!(run_grace_window(), RUN_GRACE_WINDOW);
        std::env::remove_var("CAIRN_RUN_GRACE_MS");
    }
    /// An authenticated batch states its run wherever it is placed.
    ///
    /// A `cairn` invocation inside a batch shell authenticates against this and
    /// nothing else, so dropping it does not degrade the shell — it anonymizes
    /// it, and every run-scoped tool refuses an anonymous caller. That is how
    /// `cairn check run <suite>` came to answer "authenticated check_run request
    /// is missing its run ID" from a shell whose run was never in doubt
    /// (CAIRN-3381). The branch route travelling while the identity did not is
    /// the exact shape of the regression, so assert both together.
    #[test]
    fn a_placed_batch_carries_the_run_its_commands_act_with() {
        assert_eq!(
            placed_process_env(
                Some("run-7"),
                Some("cairn://p/cairn/thread"),
                None,
                Some("agent/cairn-3381-builder-0"),
                None
            ),
            [
                ("CAIRN_RUN_ID".into(), "run-7".into()),
                ("CAIRN_HOME_URI".into(), "cairn://p/cairn/thread".into()),
                (
                    "CAIRN_WORKTREE_BRANCH".into(),
                    "agent/cairn-3381-builder-0".into()
                )
            ]
        );
        // An attribution run (`cairn check run rust-tests --branch main`) reads another
        // revision but is still the caller's own run acting on it.
        assert_eq!(
            placed_process_env(
                Some("run-7"),
                Some("cairn://p/cairn/thread"),
                Some("main"),
                None,
                None
            ),
            [
                ("CAIRN_RUN_ID".into(), "run-7".into()),
                ("CAIRN_HOME_URI".into(), "cairn://p/cairn/thread".into()),
                ("CAIRN_WORKTREE_BRANCH".into(), "main".into())
            ]
        );
    }
    /// An unauthenticated batch claims no run rather than an empty one.
    ///
    /// `CAIRN_RUN_ID=""` would authenticate as far as the variable's presence
    /// and then fail deeper, where the diagnosis is worse; the CLI's own
    /// `run_id` is `Option`, so absence is representable and is the honest
    /// answer for a batch nobody owns.
    #[test]
    fn an_unowned_batch_states_no_run_at_all() {
        assert!(placed_process_env(None, None, None, None, None).is_empty());
        assert!(placed_process_env(Some(""), None, None, None, None).is_empty());
    }
    /// A batch pinned to a machine or a platform hands that pin to its shells,
    /// so a check started inside it asks for the same placement. Capability is
    /// never inherited, and a selector naming neither carries nothing.
    #[test]
    fn a_pinned_batch_hands_its_shells_its_name_or_platform_only() {
        use cairn_common::executor_protocol::ExecutorSelector;
        let pinned = |selector: ExecutorSelector| {
            placed_process_env(None, None, None, None, Some(&selector))
                .into_iter()
                .find(|(key, _)| key == "CAIRN_BATCH_EXECUTOR")
                .map(|(_, value)| value)
        };
        assert_eq!(
            pinned(ExecutorSelector {
                os: Some("linux".into()),
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            })
            .as_deref(),
            Some(r#"{"os":"linux"}"#)
        );
        assert_eq!(
            pinned(ExecutorSelector {
                name: Some("fedora".into()),
                ..ExecutorSelector::default()
            })
            .as_deref(),
            Some(r#"{"name":"fedora"}"#)
        );
        assert_eq!(
            pinned(ExecutorSelector {
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            }),
            None
        );
    }
    #[test]
    fn publication_identity_keeps_project_and_repository_ids_distinct() {
        let request = identity_request("project", "repository");
        assert!(validate_publication_identity("project", &request).is_ok());
        assert!(validate_publication_identity("other-project", &request).is_err());
    }
    #[test]
    fn described_recognized_check_keeps_display_and_executable_classification_separate() {
        let resolved = vec![(
            "Run Rust suite".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "cargo test --workspace".to_string(),
                args: Vec::new(),
                timeout: None,
            }),
        )];

        let (command, command_class) = build_slot_command_parts(&resolved);

        assert_eq!(command, "Run Rust suite");
        assert_eq!(command_class, CellCommandClass::CargoTest);
    }

    /// cairn/8888: a stated class at or below the command's own states
    /// nothing, and is taken off with an `Adjusted:` line; one above it stays.
    #[test]
    fn a_stated_class_that_does_not_raise_is_taken_off_and_named() {
        let mut payload = serde_json::json!({"commands": [
            {"command": "cargo test -p x", "admission": {"class": "cargoCheck"}},
            {"command": "cargo test -p x", "admission": {"class": "cargoTest", "exclusive": true}},
            {"command": "cargo check", "admission": {"class": "cargoTest"}},
            {"code": "x", "interpreter": "python", "admission": {"class": "vitest"}}
        ]});
        let mut adjustments = Vec::new();
        drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
        let items = payload["commands"].as_array().unwrap();
        assert!(items[0].get("admission").is_none(), "{payload}");
        assert_eq!(
            items[1]["admission"],
            serde_json::json!({"exclusive": true})
        );
        assert_eq!(
            items[2]["admission"],
            serde_json::json!({"class": "cargoTest"})
        );
        assert_eq!(
            items[3]["admission"],
            serde_json::json!({"class": "vitest"})
        );
        let lines: Vec<String> = adjustments.iter().map(ToString::to_string).collect();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines[0].contains("commands[0].admission.class")
                && lines[0].contains("the command classifies as cargoTest"),
            "{lines:?}"
        );
    }

    /// cairn/8888: inline code is classified by its program, never by its
    /// body, and a stated class raises the batch's class and never lowers it.
    #[test]
    fn a_batch_class_is_raised_by_a_stated_class_and_never_read_from_code() {
        use cairn_common::executor_protocol::StatedAdmission;
        let script =
            |program: &str, args: &[&str], stdin: Option<&str>, class: Option<CellCommandClass>| {
                Ok(RunSpec::Script {
                    program: program.into(),
                    args: args.iter().map(|arg| arg.to_string()).collect(),
                    timeout: None,
                    stdin: stdin.map(str::to_string),
                    admission: class.map(|class| StatedAdmission {
                        class: Some(class),
                        ..StatedAdmission::default()
                    }),
                })
            };
        let shell = |command: &str, class: Option<CellCommandClass>| {
            Ok(RunSpec::Shell {
                command: command.into(),
                timeout: None,
                args: Vec::new(),
                admission: class.map(|class| StatedAdmission {
                    class: Some(class),
                    ..StatedAdmission::default()
                }),
            })
        };
        let class = |items: Vec<Result<RunSpec, String>>| {
            let resolved: Vec<_> = items
                .into_iter()
                .map(|spec| ("item".to_string(), spec))
                .collect();
            build_slot_command_parts(&resolved).1
        };
        let body = "subprocess.run(['cargo', 'build', '--release', '-j4'])";
        assert_eq!(
            class(vec![script("uv", &["run", "-"], Some(body), None)]),
            CellCommandClass::Other
        );
        assert_eq!(
            class(vec![script(
                "uv",
                &["run", "-"],
                Some(body),
                Some(CellCommandClass::ReleaseBuild)
            )]),
            CellCommandClass::ReleaseBuild
        );
        for (program, flag) in [("python3", "-c"), ("bun", "-e")] {
            assert_eq!(
                class(vec![script(program, &[flag, "# cargo test"], None, None)]),
                CellCommandClass::Other,
                "{program}"
            );
        }
        // Raise-only, and a mixed batch resolves by rank.
        assert_eq!(
            class(vec![shell(
                "cargo test",
                Some(CellCommandClass::CargoCheck)
            )]),
            CellCommandClass::CargoTest
        );
        assert_eq!(
            class(vec![
                shell("cargo check", None),
                script(
                    "uv",
                    &["run", "-"],
                    Some(body),
                    Some(CellCommandClass::Vitest)
                ),
            ]),
            CellCommandClass::CargoCheck
        );
        assert_eq!(
            class(vec![
                shell("bunx vitest", None),
                script(
                    "uv",
                    &["run", "-"],
                    Some(body),
                    Some(CellCommandClass::CargoClippy)
                ),
            ]),
            CellCommandClass::CargoClippy
        );
    }
}

#[cfg(test)]
mod barrier_lock_scope_tests {
    /// The prepared barrier releases the store lock as soon as a routed
    /// publication has landed, been held, or been stranded, and the settlement
    /// arms that release staging files or push run only after it returned:
    /// housekeeping and network I/O stay outside the lock (I6). Pinned in source
    /// order because the barrier lives inside the run handler, which has no
    /// harness of its own.
    #[test]
    fn the_barrier_releases_the_store_lock_before_any_routed_arm_finalizes() {
        let source = include_str!("mod.rs");
        let start = source
            .find("async fn prepared_barrier(")
            .expect("the prepared barrier");
        let body = &source[start..];
        let body = &body[..body.find("\n}\n").expect("the barrier's body ends")];
        let landing = body
            .find("land_prepared_slot_delta(")
            .expect("the barrier lands a prepared delta under its guard");
        let release = landing
            + body[landing..]
                .find("drop(guard);")
                .expect("the barrier releases its guard after landing");
        let returned = release
            + body[release..]
                .find("PreparedBarrier {")
                .expect("and only then returns");
        assert!(landing < release && release < returned);
        assert!(!body.contains("finalize_delta_receipt("));
        assert!(!body.contains("climb_landing_rungs("));
        let settle = source
            .find("let (routed, barrier_drained, barrier_sealed) = logical_commit_barrier(")
            .expect("settlement publishes through the prepared barrier");
        let arms = settle
            + source[settle..]
                .find("match routed {")
                .expect("the routed arms follow the barrier");
        let finalize = arms
            + source[arms..]
                .find("finalize_delta_receipt(")
                .expect("routed arms finalize receipts");
        assert!(settle < arms && arms < finalize);
    }
}

/// `run cairn://models/decide` (and the response door beside it): resolution,
/// the batch it may sit in, the body it returns, and how a timeout releases the
/// caller and names what bounded it.
#[cfg(test)]
mod decide_door_tests {
    use super::resolve::resolve_run_item;
    use super::types::{RunItem, RunSpec};
    use crate::credentials::CustomProtocol;
    use crate::mcp::types::McpCallbackRequest;
    use crate::orchestrator::decide::DecideOutcome;
    use crate::orchestrator::decide_fixtures::{choosing_b, with_logprobs, workspace_with_server};
    use serde_json::{json, Value};

    fn request(payload: Value) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: None,
            tool: "run".to_string(),
            tool_use_id: None,
            payload,
            origin: None,
        }
    }

    fn decide_item(timeout: Option<u32>) -> Value {
        json!({
            "target": "cairn://models/decide",
            "payload": {"args_json": {
                "model": "qwen3",
                "input": "The checkout page times out for every customer.",
                "questions": [{"name": "scale", "type": "choice", "instructions": "How large is this issue?",
                               "options": [{"value": "small"}, {"value": "large"}]}]
            }},
            "timeout": timeout,
        })
    }

    /// The run result's text, out of its envelope.
    async fn run(orch: &crate::orchestrator::Orchestrator, commands: Value) -> String {
        let envelope = super::handle_run(orch, &request(json!({ "commands": commands }))).await;
        serde_json::from_str::<Value>(&envelope)
            .ok()
            .and_then(|value| value["text"].as_str().map(str::to_string))
            .unwrap_or(envelope)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn normalized_keys_are_reported_once_even_when_parsing_fails() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{"command": 9, "timout": 5}]})),
        )
        .await;
        let value: Value = serde_json::from_str(&envelope).expect("a run envelope");
        assert_eq!(value["invalid_input"], json!(true), "{envelope}");
        let text = value["text"].as_str().unwrap();
        assert!(
            text.matches("Adjusted:").count() == 1 && text.contains("commands[0].timout"),
            "{text}"
        );
    }

    /// Every advertised run target reaches its own dispatch arm, never the
    /// skill-script fallback: the table and the resolver cannot drift apart.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_run_target_resolves_to_its_own_spec() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        for target in cairn_common::contract::RUN_TARGETS {
            let sample = cairn_uri::samples::every_resource_variant()
                .into_iter()
                .find(|sample| sample.resource.kind() == target.kind)
                .expect("every run target has a URI");
            let item: RunItem = serde_json::from_value(json!({
                "target": sample.resource.to_uri(),
                "payload": {"args_json": {}},
                "timeout": 5000,
            }))
            .unwrap();
            let (_, spec) = resolve_run_item(&orch, &request(json!({})), None, &item).await;
            match spec {
                Ok(RunSpec::ModelDoor {
                    door,
                    args,
                    timeout,
                }) => {
                    assert_eq!(door.uri(), sample.resource.to_uri());
                    assert_eq!(args, json!({}));
                    assert_eq!(timeout, Some(5000));
                }
                Ok(_) => panic!("{:?} resolved to another spec", target.kind),
                Err(error) => panic!("{:?} did not resolve: {error}", target.kind),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_decide_item_returns_the_decision_and_stays_out_of_tree_bound_batches() {
        let (orch, server, key) = workspace_with_server(
            CustomProtocol::OpenAiChatCompletions,
            None,
            "qwen3",
            vec![with_logprobs(), choosing_b()],
        )
        .await;

        let text = run(&orch, json!([decide_item(None)])).await;
        let outcome: DecideOutcome = serde_json::from_str(&text)
            .unwrap_or_else(|error| panic!("the item body is a decision ({error}):\n{text}"));
        assert_eq!(outcome.offer.provider, key);
        assert_eq!(outcome.decision.answers[0].pick(), Some("large"));
        assert_eq!(server.calls(), 2);

        run(&orch, json!([decide_item(None), {"command": "true"}])).await;
        assert_eq!(server.calls(), 2, "a refused batch asks nothing");
    }

    /// An embed item answers whole in the envelope's `data`, which is what the
    /// SDKs read. This call has no run, so no node scratch to save into, and
    /// its text is the whole reply too (the saved case is `run/embed.rs`'s).
    #[tokio::test(flavor = "multi_thread")]
    async fn an_embed_item_returns_its_vectors_in_the_text_and_the_envelope_data() {
        use crate::orchestrator::embed::tests::{hub_reply, workspace_with_hub};
        use crate::orchestrator::embed::EmbedOutcome;
        let (orch, _, key) = workspace_with_hub(vec![hub_reply(2)]).await;
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{
                "target": "cairn://models/embed",
                "payload": {"args_json": {"model": "qwen/qwen3-embedding-4b", "input": ["a", "b"], "purpose": "query"}}
            }]})),
        )
        .await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        let data = envelope.data.expect("the envelope carries the item's data");
        let outcome: EmbedOutcome = serde_json::from_value(data[0].clone()).unwrap();
        assert_eq!(outcome.provider, key);
        assert_eq!((outcome.vectors.len(), outcome.dims), (2, 4));
        let text: EmbedOutcome = serde_json::from_str(&envelope.text).unwrap_or_else(|error| {
            panic!("a small reply is its own text ({error}): {}", envelope.text)
        });
        assert_eq!(text, outcome);

        // A refused item carries no data, so a script sees the refusal text.
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{"target": "cairn://models/embed",
                "payload": {"args_json": {"model": "big", "input": ["a"]}}}]})),
        )
        .await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        assert_eq!(envelope.data, None);
    }

    /// An unsaved embed reply is never truncated or summarised: three
    /// 1536-wide vectors run well past the cap that keeps command output
    /// readable, and the item's text still carries every number and parses.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_embed_reply_past_the_run_result_cap_arrives_whole_in_the_text() {
        use crate::orchestrator::embed::tests::workspace_with_hub_of;
        use crate::orchestrator::embed::EmbedOutcome;
        let vector = |seed: usize| -> Vec<f32> {
            (0..1536)
                .map(|i| ((seed * 1536 + i) as f32 * 0.618_034).sin() * 0.087_654_32)
                .collect()
        };
        let data: Vec<Value> = (0..3)
            .map(|index| json!({"index": index, "embedding": vector(index)}))
            .collect();
        let (orch, _, _) = workspace_with_hub_of(
            1536,
            vec![
                json!({"model": "qwen3-embedding-4b", "data": data, "usage": {"prompt_tokens": 3}}),
            ],
        )
        .await;
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{
                "target": "cairn://models/embed",
                "payload": {"args_json": {"model": "qwen/qwen3-embedding-4b", "input": ["one", "two", "three"]}}
            }]})),
        )
        .await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        assert!(
            envelope.text.len() > cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            "the reply is past the cap: {}",
            envelope.text.len()
        );
        let text: EmbedOutcome = serde_json::from_str(&envelope.text)
            .unwrap_or_else(|error| panic!("the text is the whole reply ({error})"));
        assert_eq!(text.dims, 1536);
        assert_eq!(text.vectors, (0..3).map(vector).collect::<Vec<_>>());
        let data: EmbedOutcome = serde_json::from_value(envelope.data.unwrap()[0].clone()).unwrap();
        assert_eq!(text, data);
    }
}

/// A batch holding a response item takes the durable-suspend path a long shell
/// batch takes, driven here directly with a short grace window and a stand-in
/// provider, against a seeded run whose turn can park.
/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod host_batch_testing {

    use super::types::RunSpec;
    use super::*;
    use crate::backends::openrouter::OPENROUTER_BACKEND_KEY;
    use crate::db::DbState;

    use crate::services::testing::TestServicesBuilder;
    use crate::storage::{LocalDb, SearchIndex};
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// One live run of the Cairn-native loop in a turn that can park, and a
    /// workspace response `slow` declaring 300 s.
    pub async fn env() -> Orchestrator {
        env_capturing().await.0
    }

    /// [`env`], and everything it emits to the frontend.
    pub async fn env_capturing() -> (
        Orchestrator,
        Arc<crate::services::testing::CapturingEmitter>,
    ) {
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("test.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let emitted = Arc::new(crate::services::testing::CapturingEmitter::new());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(emitted.clone())
                    .build(),
            ),
            root.join("config"),
            crate::resource_support::testing::port(),
        )
        .build();
        seed_parkable_run(&orch).await;
        let responses = orch.config_dir.join("responses");
        std::fs::create_dir_all(&responses).unwrap();
        std::fs::write(
            responses.join("slow.md"),
            "---\nname: Slow\ndescription: a reasoning call\nmodels: [openrouter/test-model]\ntimeout: 300s\n---\nLabel this.",
        )
        .unwrap();
        (orch, emitted)
    }

    /// The live native-loop run `run-1` in a turn that can park, seeded into any test
    /// orchestrator's database (its project `p` and workspace kept if present)
    /// with its process registered, so a host batch for it can suspend.
    pub async fn seed_parkable_run(orch: &Orchestrator) {
        let local = &orch.db.local;
        let project = format!(
            "INSERT OR IGNORE INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','{}',1,1)",
            tempfile::tempdir().unwrap().keep().join("repo").display()
        );
        for sql in [
            "INSERT OR IGNORE INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1)",
            project.as_str(),
            "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i','p',1,'T','active',1,1)",
            "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-1','e','i','p','Builder','running',1,1,'builder')",
            "INSERT INTO sessions (id,job_id,status,backend_id,backend,created_at,updated_at) VALUES ('session-1','job-1','open','handle-1','openrouter',1,1)",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-1','i','p','job-1','live','session-1',1,1)",
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('pred-turn','session-1','run-1','job-1',1,'running','initial',1,1)",
            "UPDATE jobs SET current_session_id='session-1', current_turn_id='pred-turn' WHERE id='job-1'",
        ] {
            local.execute(sql, ()).await.unwrap();
        }
        register_live_run(orch, OPENROUTER_BACKEND_KEY);
    }

    /// Make the fixture's live run a Codex run: every call it makes is nested
    /// in a `functions.exec` cell, so none can park, whether or not it carries
    /// Codex's `callId`. Its session row says Codex too, as a live Codex
    /// run's does.
    pub async fn carried_by_codex(orch: &Orchestrator) {
        orch.db
            .local
            .execute(
                "UPDATE sessions SET backend='codex' WHERE id='session-1'",
                (),
            )
            .await
            .unwrap();
        register_live_run(orch, "codex");
    }

    /// Register `run-1`'s live process, in its turn `pred-turn`, as `backend`.
    fn register_live_run(orch: &Orchestrator, backend: &str) {
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(None)),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some(backend.to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);
    }

    /// One item of any host kind, parkable as [`batch`] describes.
    pub async fn batch_of(
        orch: &Orchestrator,
        (header, spec): (String, RunSpec),
        parkable: bool,
    ) -> (RunBatchSettlement, HostBatch) {
        if !parkable {
            carried_by_codex(orch).await;
        }
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: Some("run-1".into()),
            tool: "run".into(),
            tool_use_id: parkable.then(|| "tool-1".to_string()),
            payload: json!({"commands": [{"target": "cairn://responses/slow"}]}),
            origin: None,
            callback_id: None,
        };
        let context = crate::mcp::handlers::run_context::lookup_run_by_id(&orch.db.local, "run-1")
            .await
            .unwrap();
        // A live job's batch settles against its branch resolution, which needs
        // a repository this fixture does not have. Verdict-only settles through
        // the same publication-free tail a host batch's result reaches anyway.
        let settlement = RunBatchSettlement {
            cited: None,
            request: request.clone(),
            run_context: Some(context.clone()),
            commit_msg: None,
            verdict_only: true,
            revision_label: None,
            logical_resolution: None,
            snapshot_attribution: Default::default(),
            store_lock: None,
            routed_request: None,
            cwd: request.cwd.clone(),
            tool_use_id: "tool-1".into(),
            cd_advisory: String::new(),
            interpreter_tip: None,
            vcs: None,
            status_before: None,
            marker_escape: None,
            node_scratch: None,
            scratch_affinity: None,
            node_default: None,
            default_clear_notice: None,
            machine_notes: Vec::new(),
            prior_publication_since_ms: None,
            item_count: 0,
        };
        let batch = HostBatch {
            request: request.clone(),
            cwd: request.cwd.clone(),
            tool_use_id: "tool-1".into(),
            run_context: Some(context),
            resolved: vec![(header, Ok(spec))],
            sequential: false,
            stop_on_error: true,
        };
        (settlement, batch)
    }

    /// What a scripted tool's first call answers once its delay has passed.
    #[derive(Clone)]
    pub enum FirstAnswer {
        Complete,
        /// The tool answers with this text.
        Text(String),
        /// The tool answers with this whole result, images and all.
        Result(crate::mcp::gateway::McpToolCallResult),
        InputRequired {
            input_requests: serde_json::Value,
            request_state: Option<String>,
        },
    }

    /// What a continuation round answers with, and what a polled task finishes
    /// with: the tool's final answer once it has what it asked for.
    pub const TOOL_FINISHED: &str = "the tool finished with its input";

    pub const TASK_FINISHED: &str = "the task finished its work";

    /// The message of the latest progress every scripted tool reports, as a
    /// careless or hostile server might send it: control and bidirectional
    /// characters, and far more than a progress line shows.
    pub fn slow_tool_progress() -> String {
        format!("thinking\u{7}\n hard\u{202E} {}", "x".repeat(300))
    }

    /// A stand-in external server. A tool named in `scripts` answers its first
    /// call after that delay with that answer; any other tool answers after
    /// `delay` with "the tool answered". Before it waits, a first call reports
    /// progress twice, the second ([`slow_tool_progress`]) the latest, so every
    /// test that checks an answer also checks progress stayed out of it. It
    /// records the bound the gateway was handed, whether the call asked for
    /// progress, whether a call was abandoned (its future dropped unanswered,
    /// which is what cancels the request at a real server), every continuation
    /// round it was sent, and every task poll.
    pub struct SlowTool {
        pub delay: Duration,
        pub scripts: std::collections::HashMap<String, (Duration, FirstAnswer)>,
        pub sent: Mutex<Option<Option<u32>>>,
        pub asked_progress: std::sync::atomic::AtomicBool,
        pub abandoned: Arc<std::sync::atomic::AtomicBool>,
        pub rounds: Mutex<Vec<(serde_json::Value, Option<String>)>>,
        pub polls: Mutex<Vec<String>>,
    }

    pub struct MarkAbandoned(Arc<std::sync::atomic::AtomicBool>, bool);

    impl Drop for MarkAbandoned {
        fn drop(&mut self) {
            if !self.1 {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::mcp::gateway::McpGateway for SlowTool {
        async fn list_tools(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
        ) -> Result<crate::mcp::gateway::McpToolCatalog, String> {
            Ok(Default::default())
        }
        async fn list_resources(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
        ) -> Result<Vec<crate::mcp::gateway::McpResourceDef>, String> {
            Ok(Vec::new())
        }
        async fn read_resource(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            _: &str,
        ) -> Result<String, String> {
            Ok(String::new())
        }
        async fn call_tool_once(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            tool: &str,
            _: serde_json::Value,
            input_responses: Option<serde_json::Value>,
            request_state: Option<String>,
            timeout_ms: Option<u32>,
            _: Option<&str>,
            progress: Option<crate::mcp::gateway::McpProgressSink>,
        ) -> Result<crate::mcp::gateway::McpCallOutcome, String> {
            use crate::mcp::gateway::{McpCallOutcome, McpProgress, McpToolCallResult};
            if let Some(input) = input_responses {
                self.rounds.lock().unwrap().push((input, request_state));
                return Ok(McpCallOutcome::Complete(McpToolCallResult::from_text(
                    TOOL_FINISHED,
                )));
            }
            *self.sent.lock().unwrap() = Some(timeout_ms);
            if let Some(progress) = progress {
                self.asked_progress
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                progress(McpProgress::from_server(1.0, Some(5.0), Some("starting")));
                progress(McpProgress::from_server(
                    2.0,
                    Some(5.0),
                    Some(&slow_tool_progress()),
                ));
            }
            let (delay, first) = self
                .scripts
                .get(tool)
                .cloned()
                .unwrap_or((self.delay, FirstAnswer::Complete));
            let mut pending = MarkAbandoned(self.abandoned.clone(), false);
            tokio::time::sleep(delay).await;
            pending.1 = true;
            Ok(match first {
                FirstAnswer::Complete => {
                    McpCallOutcome::Complete(McpToolCallResult::from_text("the tool answered"))
                }
                FirstAnswer::Text(text) => {
                    McpCallOutcome::Complete(McpToolCallResult::from_text(&text))
                }
                FirstAnswer::Result(result) => McpCallOutcome::Complete(result),
                FirstAnswer::InputRequired {
                    input_requests,
                    request_state,
                } => McpCallOutcome::InputRequired {
                    input_requests,
                    request_state,
                },
            })
        }
        async fn get_task(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            task_id: &str,
        ) -> Result<crate::mcp::gateway::McpTaskOutcome, String> {
            self.polls.lock().unwrap().push(task_id.to_string());
            Ok(crate::mcp::gateway::McpTaskOutcome::Complete(
                crate::mcp::gateway::McpToolCallResult::from_text(TASK_FINISHED),
            ))
        }
        async fn close_session(&self, _: &str) {}
    }

    /// Install a [`SlowTool`] whose tools answer as `scripts` say (any other
    /// tool answers after `delay`), and hand it back for its records.
    pub fn scripted_tool<'a>(
        orch: &Orchestrator,
        delay: Duration,
        scripts: impl IntoIterator<Item = (&'a str, Duration, FirstAnswer)>,
    ) -> Arc<SlowTool> {
        let tool = Arc::new(SlowTool {
            delay,
            scripts: scripts
                .into_iter()
                .map(|(name, delay, first)| (name.to_string(), (delay, first)))
                .collect(),
            sent: Mutex::new(None),
            asked_progress: std::sync::atomic::AtomicBool::new(false),
            abandoned: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rounds: Mutex::new(Vec::new()),
            polls: Mutex::new(Vec::new()),
        });
        assert!(orch.set_mcp_gateway(tool.clone()).is_ok());
        tool
    }

    pub fn mcp_item_named(tool: &str, timeout: Option<u32>) -> (String, RunSpec) {
        (
            format!("cairn://mcp/fake/{tool}"),
            RunSpec::McpCall(Box::new(super::types::McpCallSpec {
                server: "fake".into(),
                tool: tool.into(),
                args: json!({}),
                timeout,
                background: None,
                route: super::types::McpRoute::Gateway {
                    credential_key: "fake".into(),
                    config: Box::new(serde_json::from_value(json!({})).unwrap()),
                },
            })),
        )
    }

    pub const REMINDER: &str = "\n\n<system-reminder>\nnote\n</system-reminder>";

    /// `result` from a tool called `look`, through the whole run path as an
    /// agent receives it: a model-facing host batch (alone, or before a
    /// text-only `after` item), durable promotion, composition and
    /// settlement, then the MCP edge's split of the envelope around its
    /// images, after the edge appends a reminder.
    pub async fn delivered(
        result: crate::mcp::gateway::McpToolCallResult,
        beside_text: bool,
    ) -> (
        cairn_common::read::RunBatchEnvelope,
        cairn_common::read::AnchoredText,
    ) {
        let orch = env().await;
        scripted_tool(
            &orch,
            Duration::ZERO,
            [
                ("look", Duration::ZERO, FirstAnswer::Result(result)),
                ("after", Duration::ZERO, FirstAnswer::Text("after".into())),
            ],
        );
        let (mut settlement, mut batch) =
            batch_of(&orch, mcp_item_named("look", None), false).await;
        if beside_text {
            let (header, spec) = mcp_item_named("after", None);
            batch.resolved.push((header, Ok(spec)));
        }
        for payload in [&mut settlement.request.payload, &mut batch.request.payload] {
            cairn_common::protocol::stamp_callback_origin(
                payload,
                cairn_common::protocol::MODEL_FACING_ORIGIN,
            );
        }
        let envelope =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        let mut edge =
            cairn_common::read::AnchoredText::new(envelope.text.clone(), envelope.images.clone());
        edge.push_str(REMINDER);
        (envelope, edge)
    }

    /// Poll for up to `limit` until `found` yields something.
    pub async fn eventually<T, F, Fut>(limit: Duration, mut found: F) -> Option<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Option<T>>,
    {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(value) = found().await {
                return Some(value);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn tool_result_containing(orch: &Orchestrator, needle: &str) -> Option<String> {
        let needle = format!("%{needle}%");
        orch.db
            .local
            .query_text(
                "SELECT data FROM events WHERE event_type='tool_result' AND data LIKE ?1 LIMIT 1",
                (needle,),
            )
            .await
            .ok()
            .flatten()
    }

    pub fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    /// A `run` call from the fixture's live turn, bound to its tool call.
    pub fn call_request(mut payload: serde_json::Value) -> McpCallbackRequest {
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: Some("run-1".into()),
            tool: "run".into(),
            tool_use_id: Some("tool-1".into()),
            payload,
            origin: None,
        }
    }

    pub fn declared_payload() -> serde_json::Value {
        json!({"commands": [{"command": "cargo test", "timeout": 600_000}]})
    }

    pub fn batch_answer(text: &str) -> BatchAnswer {
        BatchAnswer::from_envelope(run_envelope(text.to_string(), Vec::new()))
    }

    pub async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_one(sql, (), |row| row.i64(0))
            .await
            .unwrap()
    }

    pub async fn successor_turns(orch: &Orchestrator) -> i64 {
        count(orch, "SELECT COUNT(*) FROM turns WHERE id <> 'pred-turn'").await
    }

    pub fn envelope_text(envelope: &str) -> String {
        serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(envelope)
            .map(|parsed| parsed.text)
            .unwrap_or_else(|_| envelope.to_string())
    }

    pub async fn detached_state(orch: &Orchestrator, request_id: &str) -> Option<String> {
        orch.db
            .local
            .query_text(
                "SELECT state FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
            )
            .await
            .ok()
            .flatten()
    }

    pub async fn run_batch_notices(orch: &Orchestrator) -> i64 {
        count(
            orch,
            "SELECT COUNT(*) FROM suppressed_wakes WHERE job_id='job-1' AND source_kind='run_batch'",
        )
        .await
    }

    /// Settle a detached batch and wait for its notice: the still-open row
    /// (parked without a grant, or running) settles with the batch's output,
    /// and exactly one notice reaches the job.
    pub async fn deliver_and_expect_one_notice(
        orch: &Orchestrator,
        request_id: &str,
        tx: tokio::sync::oneshot::Sender<BatchAnswer>,
        output: &str,
    ) {
        let open = detached_state(orch, request_id).await;
        assert!(
            matches!(open.as_deref(), Some("parked" | "running")),
            "{open:?}"
        );
        let _ = tx.send(batch_answer(output));
        eventually(Duration::from_secs(10), || async {
            (detached_state(orch, request_id).await.as_deref() == Some("settled")).then_some(())
        })
        .await
        .expect("the detached batch settles with its result");
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT output FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(stored.contains(output), "{stored}");
        eventually(Duration::from_secs(5), || async {
            (run_batch_notices(orch).await == 1).then_some(())
        })
        .await
        .expect("one notice reaches the job");
        tokio::time::sleep(ms(300)).await;
        assert_eq!(run_batch_notices(orch).await, 1, "delivered exactly once");
    }

    pub async fn detached_row(
        orch: &Orchestrator,
        request_id: &str,
    ) -> (String, i64, Option<String>) {
        orch.db
            .local
            .query_one(
                "SELECT state, holds_branch, waiting_on FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
                |r| Ok((r.text(0)?, r.i64(1)?, r.opt_text(2)?)),
            )
            .await
            .unwrap()
    }

    /// A routed batch's own task as `handle_run` spawns it, reduced to what a
    /// cancel meets. It is live in this runner until it has answered. Its
    /// machine work ends when the batch is stopped, as the fleet's `Cancel`
    /// ends it, or with `finish`'s text; and it settles through the routed
    /// tail's own detail ([`routed_cancel_detail`]), failure composition,
    /// gate, and verdict.
    pub fn simulated_routed_batch(
        control: std::sync::Arc<BatchControl>,
        tx: tokio::sync::oneshot::Sender<BatchAnswer>,
        mut finish: tokio::sync::oneshot::Receiver<String>,
    ) -> tokio::task::JoinHandle<()> {
        let live = detached::LiveBatch::claim(&control);
        cairn_common::task::spawn(async move {
            let _live = live;
            let text = loop {
                if control.stop_placement.is_stopped() {
                    break failure_without_result(
                        "r",
                        &CellOutcome::Cancelled {
                            request_id: control.request_id.clone(),
                            attempt_id: String::new(),
                        },
                        None,
                        control.commits,
                        routed_cancel_detail(&control, false),
                    )
                    .expect("a cancelled outcome is a failure")
                    .text();
                }
                match finish.try_recv() {
                    Ok(text) => break text,
                    Err(_) => tokio::time::sleep(ms(20)).await,
                }
            };
            assert!(control.begin_settling(), "nothing abandoned the batch");
            control.set_verdict(detached::verdict_from_text(&text));
            let _ = tx.send(batch_answer(&text));
        })
    }

    /// Park a commit-capable `run` call on `tool` whose batch is simulated.
    pub async fn park_simulated_batch(
        orch: &Orchestrator,
        tool: &str,
        control: &std::sync::Arc<BatchControl>,
    ) -> tokio::sync::oneshot::Sender<String> {
        let request = McpCallbackRequest {
            tool_use_id: Some(tool.into()),
            ..call_request(
                json!({"commands": [{"command": "cargo nextest run"}], "commit_msg": "verify"}),
            )
        };
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(300),
            ms(4_000),
            None,
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        simulated_routed_batch(control.clone(), tx, finish_rx);
        let text = answer_call(orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        finish_tx
    }

    pub const BUILDER: &str = "cairn://p/prj/1/1/builder";
}

#[cfg(test)]
pub(crate) mod host_batch_tests {
    pub use super::host_batch_testing::*;
    use super::tests::{named, shell, test_placement};
    use super::types::RunSpec;
    use super::*;

    use crate::mcp::handlers::durable_suspend;

    use serde_json::json;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    /// Run one host item for `run-1` as a parkable `run` call whose window
    /// closes after `grace`: the composed answer, or the suspended marker when
    /// it parked.
    pub(crate) async fn run_parkable_item(
        orch: &Orchestrator,
        header: &str,
        spec: RunSpec,
        grace: Duration,
    ) -> String {
        let (settlement, batch) = batch_of(orch, (header.to_string(), spec), true).await;
        run_suspendable_host_batch(orch, settlement, batch, grace).await
    }
    /// That report as the operator and the batch page see it: cleaned, cut to
    /// the display length, with its fraction.
    fn slow_tool_progress_line() -> String {
        let shown: String = format!("thinking hard {}", "x".repeat(300))
            .chars()
            .take(200)
            .collect();
        format!("{shown}\u{2026} (2/5)")
    }
    /// Install a [`SlowTool`] and hand back its records.
    fn slow_tool(
        orch: &Orchestrator,
        delay: Duration,
    ) -> (
        Arc<std::sync::atomic::AtomicBool>,
        impl Fn() -> Option<Option<u32>>,
    ) {
        let tool = scripted_tool(orch, delay, []);
        (tool.abandoned.clone(), move || *tool.sent.lock().unwrap())
    }
    fn mcp_item(timeout: Option<u32>) -> (String, RunSpec) {
        mcp_item_named("slow", timeout)
    }
    fn was(abandoned: &std::sync::atomic::AtomicBool) -> bool {
        abandoned.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// A tool's JSON reply past the model-context cap reaches a code caller
    /// (an `@cairn/sdk` script, which stamps no origin) whole, so it parses; a
    /// model-facing call of the same batch still arrives capped.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_mcp_item_result_past_45k_reaches_a_code_caller_whole() {
        let reports: Vec<serde_json::Value> = (0..600)
            .map(|id| json!({"id": id, "body": "r".repeat(100)}))
            .collect();
        let reply = json!({ "reports": reports }).to_string();
        assert!(reply.len() > 60_000);
        for model_facing in [false, true] {
            let orch = env().await;
            scripted_tool(
                &orch,
                Duration::ZERO,
                [("big", Duration::ZERO, FirstAnswer::Text(reply.clone()))],
            );
            let (mut settlement, mut batch) =
                batch_of(&orch, mcp_item_named("big", None), false).await;
            if model_facing {
                for payload in [&mut settlement.request.payload, &mut batch.request.payload] {
                    cairn_common::protocol::stamp_callback_origin(
                        payload,
                        cairn_common::protocol::MODEL_FACING_ORIGIN,
                    );
                }
            }
            let envelope =
                run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await;
            let envelope: cairn_common::read::RunBatchEnvelope =
                serde_json::from_str(&envelope).unwrap();
            assert_eq!(envelope.over_ceiling, None);
            if model_facing {
                assert!(
                    envelope.text.len() <= cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES
                );
            } else {
                let parsed: serde_json::Value = serde_json::from_str(&envelope.text)
                    .unwrap_or_else(|error| panic!("{error}: {}", &envelope.text[..200]));
                assert_eq!(parsed["reports"].as_array().map(Vec::len), Some(600));
            }
        }
    }
    /// Blocks as `T:<text>` / `I:<data>` labels.
    fn block_labels(edge: &cairn_common::read::AnchoredText) -> Vec<String> {
        edge.blocks()
            .into_iter()
            .map(|block| match block {
                cairn_common::read::OrderedBlock::Text(text) => format!("T:{text}"),
                cairn_common::read::OrderedBlock::Image(image) => format!("I:{}", image.data),
            })
            .collect()
    }
    /// The text blocks joined the way a model client keeps tool-result text.
    fn joined_text(edge: &cairn_common::read::AnchoredText) -> String {
        edge.blocks()
            .into_iter()
            .filter_map(|block| match block {
                cairn_common::read::OrderedBlock::Text(text) => Some(text),
                cairn_common::read::OrderedBlock::Image(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
    fn png_base64() -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfixture")
    }
    /// What the gateway renders for `[image, text]`: the image anchored at the
    /// start of the text that followed it.
    fn image_then_text() -> crate::mcp::gateway::McpToolCallResult {
        crate::mcp::gateway::McpToolCallResult {
            text: "its description".into(),
            images: vec![
                cairn_common::read::ImageBlock::inline("image/png", png_base64()).placed_at(0),
            ],
            links: Vec::new(),
        }
    }
    /// What the gateway renders for `[text, image, resource_link, text]`: the
    /// parts joined by newlines, the image anchored where the link starts.
    fn text_image_link_text() -> crate::mcp::gateway::McpToolCallResult {
        let text = "summary\n[linked resource] res://report\ntrailing prose";
        crate::mcp::gateway::McpToolCallResult {
            text: text.into(),
            images: vec![
                cairn_common::read::ImageBlock::inline("image/png", png_base64())
                    .placed_at("summary\n".len()),
            ],
            links: Vec::new(),
        }
    }
    /// The citation the run path wrote for the delivered image.
    fn citation(envelope: &cairn_common::read::RunBatchEnvelope) -> String {
        let uri = envelope.images[0]
            .uri
            .as_deref()
            .unwrap_or_else(|| panic!("the image was promoted: {}", envelope.text));
        format!("![image]({uri})")
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_image_before_its_text_reaches_the_agent_first_with_its_citation() {
        let png = png_base64();
        let (envelope, edge) = delivered(image_then_text(), false).await;
        let cite = citation(&envelope);
        assert_eq!(
            block_labels(&edge),
            [
                format!("T:{cite}"),
                format!("I:{png}"),
                format!("T:its description{REMINDER}"),
            ]
        );
        assert_eq!(joined_text(&edge), edge.text());

        let (envelope, edge) = delivered(image_then_text(), true).await;
        let cite = citation(&envelope);
        assert_eq!(
            block_labels(&edge),
            [
                format!("T:=== cairn://mcp/fake/look ===\n{cite}"),
                format!("I:{png}"),
                format!("T:its description\n=== cairn://mcp/fake/after ===\nafter{REMINDER}"),
            ]
        );
        assert_eq!(joined_text(&edge), edge.text());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_image_between_text_and_a_link_holds_its_place() {
        let png = png_base64();
        let (envelope, edge) = delivered(text_image_link_text(), false).await;
        let cite = citation(&envelope);
        assert_eq!(
            block_labels(&edge),
            [
                format!("T:summary\n{cite}"),
                format!("I:{png}"),
                format!("T:[linked resource] res://report\ntrailing prose{REMINDER}"),
            ]
        );
        assert_eq!(joined_text(&edge), edge.text());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_text_then_image_result_arrives_exactly_as_it_always_did() {
        let png = png_base64();
        let result = crate::mcp::gateway::McpToolCallResult {
            text: "AX tree".into(),
            images: vec![cairn_common::read::ImageBlock::inline(
                "image/png",
                png.clone(),
            )],
            links: Vec::new(),
        };
        let (envelope, edge) = delivered(result, false).await;
        let cite = citation(&envelope);
        assert_eq!(envelope.text, format!("AX tree\n{cite}"));
        assert_eq!(envelope.images[0].at, None);
        assert_eq!(
            block_labels(&edge),
            [format!("T:AX tree\n{cite}{REMINDER}"), format!("I:{png}")]
        );
    }
    /// A tool that asks for an approval 800 ms in, well after a 100 ms grace
    /// window has parked its batch.
    fn asks_after_park() -> (&'static str, Duration, FirstAnswer) {
        (
            "ask",
            Duration::from_millis(800),
            FirstAnswer::InputRequired {
                input_requests: json!([{"id": "approval"}]),
                request_state: Some("round-1".into()),
            },
        )
    }
    /// Wait for the batch's own row to leave `pending`, assert it handed its
    /// call over, and return the one active row that answers `tool-1` now.
    async fn handed_over(orch: &Orchestrator) -> String {
        let (id, state, kind, turn, resolution) = eventually(Duration::from_secs(10), || async {
            let row = orch
                .db
                .local
                .query_one(
                    "SELECT id, state, kind, predecessor_turn_id, resolution_json FROM agent_waits WHERE run_id='run-1' AND tool_use_id='tool-1'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.opt_text(4)?)),
                )
                .await
                .ok()?;
            (row.1 != "pending" || row.2 != "run_batch").then_some(row)
        })
        .await
        .expect("the batch's row changes");
        assert_eq!(
            (state.as_str(), kind.as_str()),
            ("pending", "mcp_continuation"),
            "the batch's row becomes the continuation; it settled with {resolution:?}"
        );
        assert_eq!(
            turn, "pred-turn",
            "the continuation answers the batch's turn"
        );
        id
    }
    /// The stop reaches the batch's one interrupter after a handoff too: an
    /// item still running beside the one that handed its call over is ended
    /// at once, rather than left to its own bound because the batch's row now
    /// reads resolved instead of cancelled.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_after_a_handoff_still_interrupts_the_rest_of_its_batch() {
        let orch = env().await;
        let tool = scripted_tool(&orch, Duration::from_secs(30), [asks_after_park()]);
        let (settlement, mut batch) =
            batch_of(&orch, mcp_item_named("ask", Some(60_000)), true).await;
        let (header, spec) = mcp_item(Some(60_000));
        batch.resolved.push((header, Ok(spec)));

        let text =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        handed_over(&orch).await;
        assert!(
            !was(&tool.abandoned),
            "the rest of the batch is still running"
        );

        crate::orchestrator::lifecycle::stop_active_turn_for_run(
            &orch,
            "run-1",
            crate::orchestrator::lifecycle::ExternalStop::Operator,
        );
        eventually(Duration::from_secs(5), || async {
            was(&tool.abandoned).then_some(())
        })
        .await
        .expect("the stop interrupts the batch's other item");
    }
    /// A machine-service call already routed to `machine`, for a test outside
    /// this module (whose fields it cannot name) to run through a batch.
    pub(crate) fn machine_service_spec(
        server: &str,
        tool: &str,
        timeout: Option<u32>,
        key: cairn_config::fleet::MachineServiceKey,
        machine: &str,
    ) -> RunSpec {
        RunSpec::McpCall(Box::new(super::types::McpCallSpec {
            server: server.into(),
            tool: tool.into(),
            args: json!({}),
            timeout,
            background: None,
            route: super::types::McpRoute::MachineService {
                key,
                machine: Some(machine.into()),
            },
        }))
    }
    /// A declared `timeout` kills the call at that bound, and the failure names
    /// it. An omitted one is handed the run-item ceiling, so a slow server is
    /// never cut off at a guessed bound and its work is never thrown away.
    /// Time is paused so the minutes pass at once.
    #[tokio::test]
    async fn an_mcp_call_runs_to_its_declared_bound_or_else_to_the_ceiling() {
        for timeout in [Some(45_000), None] {
            let orch = env().await;
            let (abandoned, sent) = slow_tool(&orch, Duration::from_secs(600));
            let (_, mut batch) = batch_of(&orch, mcp_item(timeout), true).await;
            // No run context: the item touches no database, so paused time
            // can advance freely.
            batch.run_context = None;

            tokio::time::pause();
            let started = tokio::time::Instant::now();
            let outcomes = run_host_items(&orch, batch, None, None).await;
            // Paused time advances to the timer wheel's next tick, a hair past.
            let elapsed = started.elapsed();
            tokio::time::resume();
            assert_eq!(outcomes.len(), 1);
            let body = &outcomes[0].body;
            match timeout {
                Some(_) => {
                    assert!(
                        elapsed >= Duration::from_secs(45) && elapsed < Duration::from_secs(46),
                        "{elapsed:?}"
                    );
                    assert!(!outcomes[0].succeeded);
                    assert!(
                        body.contains("timed out at the 45 s bound its caller requested."),
                        "{body}"
                    );
                    assert_eq!(sent(), Some(Some(45_000)));
                    assert!(
                        was(&abandoned),
                        "the timed-out call was dropped, so cancelled"
                    );
                }
                None => {
                    assert!(
                        elapsed >= Duration::from_secs(600) && elapsed < Duration::from_secs(601),
                        "{elapsed:?}"
                    );
                    assert!(outcomes[0].succeeded, "{body}");
                    assert_eq!(sent(), Some(Some(MAX_RUN_ITEM_TIMEOUT_MS)));
                    assert!(!was(&abandoned));
                }
            }
        }
    }
    /// Past its window, an MCP call that declared a `timeout` suspends with its
    /// batch. While it runs, its row's live stream and its batch's page both
    /// show the latest progress its server reported, cleaned and cut for
    /// display. A stop cancels the suspension row and nothing else: the batch's
    /// task notices, interrupts the MCP item, and the gateway call is dropped,
    /// which cancels the request at the server and ends the row's live stream.
    /// The stop already answered the call, so nothing resumes.
    ///
    /// One that declared no `timeout` is never killed for it. Its call answers
    /// with the batch's handle, which is not an error, its page shows its
    /// latest progress while it runs, and the result reaches the job as a
    /// notice. One that asked for `background: true` answers at once, and a
    /// cancel through its handle drops the call at the server.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_mcp_call_past_its_window_suspends_when_declared_and_goes_to_the_background_otherwise(
    ) {
        let (orch, emitted) = env_capturing().await;
        let tool = scripted_tool(&orch, Duration::from_secs(30), []);
        let abandoned = tool.abandoned.clone();
        let (settlement, batch) = batch_of(&orch, mcp_item(Some(60_000)), true).await;

        let text =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        assert!(was(&tool.asked_progress), "the call asked for progress");
        let line = slow_tool_progress_line();
        let progress: Vec<serde_json::Value> = emitted
            .events_named("run-output")
            .into_iter()
            .filter(|event| event["stream"] == "progress" && event["toolUseId"] == "tool-1:0")
            .collect();
        let latest = progress.last().expect("the row's stream carries progress");
        assert_eq!(latest["chunk"], line.as_str(), "{progress:?}");
        assert!(latest["startedMs"].is_i64(), "{latest}");
        let (_, condition) = wait_row(&orch).await;
        let condition: serde_json::Value = serde_json::from_str(&condition).unwrap();
        let request_id = condition["request_id"].as_str().expect("a run batch wait");
        let page = detached::live_progress(&orch, request_id)
            .expect("the parked batch is live")
            .describe(chrono::Utc::now().timestamp_millis());
        assert!(
            page.starts_with("now running item 1 of 1 (`cairn://mcp/fake/slow`) for ")
                && page.ends_with(&format!("; its server last reported \"{line}\"")),
            "{page}"
        );
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='cancelled' WHERE run_id='run-1' AND state='pending'",
                (),
            )
            .await
            .unwrap();

        eventually(Duration::from_secs(5), || async {
            was(&abandoned).then_some(())
        })
        .await
        .expect("the in-flight MCP request is cancelled");
        assert!(tool_result_containing(&orch, "tool-1").await.is_none());
        eventually(Duration::from_secs(5), || async {
            emitted
                .events_named("run-complete")
                .iter()
                .any(|event| event["toolUseId"] == "tool-1:0")
                .then_some(())
        })
        .await
        .expect("the row's live stream ends with the call");

        let only_row = |orch: Orchestrator| async move {
            orch.db
                .local
                .query_text("SELECT request_id FROM run_batch_detached", ())
                .await
                .unwrap()
                .expect("the batch has its detached row")
        };
        let settled = |orch: Orchestrator, request_id: String| async move {
            eventually(Duration::from_secs(10), || async {
                (detached_state(&orch, &request_id).await.as_deref() != Some("running"))
                    .then_some(())
            })
            .await
            .expect("the background batch settles");
        };

        // Undeclared: inline through the window, then the handle.
        let orch = env().await;
        let (abandoned, sent) = slow_tool(&orch, Duration::from_millis(1_500));
        let (settlement, batch) = batch_of(&orch, mcp_item(None), true).await;
        let envelope =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
        let answer: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
        assert!(!answer.is_error(), "{}", answer.text);
        for said in [
            "still running in the background",
            UNDECLARED_PAST_WINDOW,
            "Nothing was cancelled",
            "as a notice",
            "Do not call the tool again",
            "payload:{action:\"cancel\"}",
        ] {
            assert!(answer.text.contains(said), "{said}: {}", answer.text);
        }
        assert!(!was(&abandoned), "going to the background cancels nothing");
        let request_id = only_row(orch.clone()).await;
        let page = detached::live_progress(&orch, &request_id)
            .expect("the background batch is live")
            .describe(chrono::Utc::now().timestamp_millis());
        assert!(
            page.ends_with(&format!(
                "; its server last reported \"{}\"",
                slow_tool_progress_line()
            )),
            "{page}"
        );
        assert!(
            answer
                .text
                .contains(&format!("`cairn:~/batches/{request_id}`")),
            "{}",
            answer.text
        );
        settled(orch.clone(), request_id.clone()).await;
        assert_eq!(
            detached_state(&orch, &request_id).await.as_deref(),
            Some("settled")
        );
        assert_eq!(
            run_batch_notices(&orch).await,
            1,
            "its result reaches the job"
        );
        assert!(!was(&abandoned), "the call ran to its own answer");
        assert_eq!(sent(), Some(Some(MAX_RUN_ITEM_TIMEOUT_MS)));

        // Asked for the background: the handle at once, even with a declared
        // bound, and a cancel through it ends the call at the server.
        let orch = env().await;
        let (abandoned, _) = slow_tool(&orch, Duration::from_secs(30));
        let (header, mut spec) = mcp_item(Some(60_000));
        if let RunSpec::McpCall(call) = &mut spec {
            call.background = Some(true);
        }
        let (settlement, batch) = batch_of(&orch, (header, spec), true).await;
        let started = Instant::now();
        let text = envelope_text(
            &run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await,
        );
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "answered after {:?}",
            started.elapsed()
        );
        assert!(text.contains(BACKGROUND_REQUESTED), "{text}");
        let request_id = only_row(orch.clone()).await;
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &request_id,
            "operator",
            Duration::from_secs(5),
        )
        .await;
        assert!(
            matches!(report, cancel::CancelReport::Stopped { .. }),
            "{report:?}"
        );
        eventually(Duration::from_secs(5), || async {
            was(&abandoned).then_some(())
        })
        .await
        .expect("the cancel drops the call at the server");
        settled(orch.clone(), request_id).await;
        assert_eq!(
            run_batch_notices(&orch).await,
            1,
            "the cancel reaches the job"
        );
    }
    /// A host item cancelled by a principal names them in its own body, and
    /// that name survives composition for a model's context and for code alike,
    /// even beside a sibling large enough that the context budget elides it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_principal_cancel_names_its_canceller_under_either_output_budget() {
        let orch = env().await;
        let (abandoned, _) = slow_tool(&orch, Duration::from_secs(30));
        let (_, batch) = batch_of(&orch, mcp_item(Some(60_000)), true).await;
        let (interrupter, interrupt) = crate::responses::interruption();

        let (mut outcomes, ()) = tokio::join!(
            run_host_items(&orch, batch, Some(&interrupt), None),
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                interrupter.interrupt(Interruption::Cancelled("cancelled by operator".into()));
            }
        );
        assert!(was(&abandoned));
        let named = "stopped: cancelled by operator.";
        assert!(outcomes[0].body.contains(named), "{}", outcomes[0].body);
        outcomes.push(ItemOutcome {
            header: "cargo nextest run".into(),
            body: "x".repeat(200_000),
            succeeded: true,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: Vec::new(),
            tracked_modifications: None,
            data: None,
            whole: false,
        });

        for budget in [
            RunOutputBudget::Context {
                byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            },
            RunOutputBudget::Whole {
                byte_ceiling: 1 << 20,
                batch_wire_ceiling: 12 << 20,
            },
        ] {
            let composed = compose_run_output(&outcomes, budget);
            assert!(
                composed.text.contains(named),
                "{budget:?}: {}",
                composed.text
            );
            assert_eq!(composed.over_ceiling, None, "{budget:?}");
        }
    }
    /// A nested `cairn.run` has nothing to park on, so an MCP call it makes
    /// ends at the window with the same why a response gets, and is cancelled.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_cannot_park_ends_its_mcp_call_at_the_window_and_says_why() {
        let orch = env().await;
        let (abandoned, _) = slow_tool(&orch, Duration::from_secs(6));
        let (settlement, batch) = batch_of(&orch, mcp_item(Some(5_000)), false).await;

        run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(200)).await;
        assert!(was(&abandoned));
        let parked: i64 = orch
            .db
            .local
            .query_one("SELECT COUNT(*) FROM agent_waits", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(parked, 0, "nothing was parked");
    }
    pub(crate) async fn wait_row(orch: &Orchestrator) -> (String, String) {
        orch.db
            .local
            .query_one(
                "SELECT state, condition_json FROM agent_waits WHERE run_id='run-1'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    }
    /// Responses take the run-item ceiling; decide keeps the 120 s host-item
    /// cap and never makes its batch suspendable.
    #[test]
    fn a_response_is_bounded_by_the_ceiling_and_decide_by_the_host_item_cap() {
        let ceiling = Duration::from_millis(u64::from(MAX_RUN_ITEM_TIMEOUT_MS));
        let asked = response_item_bound(Some(310_000));
        assert_eq!(asked.limit, Duration::from_secs(310));
        assert_eq!(asked.cap, None, "an ask under the ceiling is its own bound");
        let unasked = response_item_bound(None);
        assert_eq!(unasked.limit, ceiling);
        assert_eq!(response_item_bound(Some(u32::MAX)).limit, ceiling);

        let host = |spec: RunSpec| HostBatch {
            request: McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: String::new(),
                run_id: None,
                tool: "run".into(),
                tool_use_id: None,
                payload: json!({}),
                origin: None,
                callback_id: None,
            },
            cwd: String::new(),
            tool_use_id: String::new(),
            run_context: None,
            resolved: vec![(String::new(), Ok(spec))],
            sequential: false,
            stop_on_error: true,
        };
        assert!(!host(RunSpec::ModelDoor {
            door: cairn_common::run_contract::ModelDoor::Decide,
            args: json!({}),
            timeout: None
        })
        .may_outlive_grace());
        assert!(!host(RunSpec::ModelDoor {
            door: cairn_common::run_contract::ModelDoor::Embed,
            args: json!({}),
            timeout: None
        })
        .may_outlive_grace());
        assert!(
            host(RunSpec::ModelDoor {
                door: cairn_common::run_contract::ModelDoor::Complete,
                args: json!({}),
                timeout: None
            })
            .may_outlive_grace(),
            "a completion suspends like the response item it is"
        );
        assert!(host(RunSpec::ResponseCall {
            response_id: "slow".into(),
            project: None,
            args: json!({}),
            timeout: None,
            background: None,
        })
        .may_outlive_grace());
        assert!(host(mcp_item(None).1).may_outlive_grace());
    }
    /// A call goes to the background at once when an MCP-tool or response item
    /// asks for it, past its window when an MCP-tool item declared neither
    /// `timeout` nor `background`, and otherwise never. One item decides it for
    /// the whole batch, whose handle it shares.
    #[test]
    fn a_host_batch_goes_to_the_background_when_asked_or_when_an_mcp_call_declared_no_bound() {
        let host = |specs: Vec<RunSpec>| {
            HostBatch {
                request: McpCallbackRequest {
                    answer_bound_ms: None,
                    thread_id: None,
                    cwd: String::new(),
                    run_id: None,
                    tool: "run".into(),
                    tool_use_id: None,
                    payload: json!({}),
                    origin: None,
                    callback_id: None,
                },
                cwd: String::new(),
                tool_use_id: String::new(),
                run_context: None,
                resolved: specs
                    .into_iter()
                    .map(|spec| (String::new(), Ok(spec)))
                    .collect(),
                sequential: false,
                stop_on_error: true,
            }
            .background()
        };
        let mcp = |timeout: Option<u32>, background: Option<bool>| {
            let (_, mut spec) = mcp_item(timeout);
            if let RunSpec::McpCall(call) = &mut spec {
                call.background = background;
            }
            spec
        };
        let response = |timeout: Option<u32>, background: Option<bool>| RunSpec::ResponseCall {
            response_id: "slow".into(),
            project: None,
            args: json!({}),
            timeout,
            background,
        };
        assert_eq!(host(vec![mcp(None, None)]), Background::PastWindow);
        assert_eq!(host(vec![mcp(Some(60_000), None)]), Background::Never);
        assert_eq!(host(vec![mcp(None, Some(false))]), Background::Never);
        assert_eq!(host(vec![mcp(Some(60_000), Some(true))]), Background::Now);
        assert_eq!(
            host(vec![response(None, None)]),
            Background::Never,
            "a response definition always declares its own timeout"
        );
        assert_eq!(host(vec![response(None, Some(true))]), Background::Now);
        assert_eq!(
            host(vec![mcp(Some(60_000), None), mcp(None, None)]),
            Background::PastWindow,
            "one undeclared call takes its declared sibling with it"
        );
        assert_eq!(
            host(vec![mcp(None, None), response(Some(1_000), Some(true))]),
            Background::Now
        );
        assert_eq!(
            host(vec![RunSpec::ModelDoor {
                door: cairn_common::run_contract::ModelDoor::Complete,
                args: json!({}),
                timeout: None,
            }]),
            Background::Never
        );
    }
    async fn held_row(orch: &Orchestrator) -> Option<String> {
        orch.db
            .local
            .query_text(
                "SELECT id FROM agent_waits WHERE run_id='run-1' AND state='pending' AND hold='inline'",
                (),
            )
            .await
            .ok()
            .flatten()
    }
    async fn tool_results_for_the_call(orch: &Orchestrator) -> i64 {
        count(
            orch,
            "SELECT COUNT(*) FROM events WHERE event_type='tool_result' AND data LIKE '%tool-1%'",
        )
        .await
    }
    /// Tenet 1297's main path: a batch that declared more than grace runs past
    /// grace on its socket under a durable hold, answers with its real result,
    /// and leaves nothing behind that could wake the turn later, even once the
    /// boot-time wait reconciler has run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_declared_batch_past_grace_answers_on_its_socket_and_leaves_no_wake() {
        let orch = env().await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(5_000),
            Some(ms(600_000)),
        );
        assert!(deadlines.holds_past_grace());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let batch = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                let held = eventually(Duration::from_secs(3), || held_row(&orch)).await;
                tokio::time::sleep(ms(300)).await;
                let _ = tx.send(batch_answer("the real result"));
                held
            }
        });

        let text = answer_call(&orch, &request, deadlines, BatchControl::new(false), rx).await;
        assert!(text.contains("the real result"), "{text}");
        assert!(
            batch.await.unwrap().is_some(),
            "past grace the call was held under a durable record"
        );

        let check = |orch: Orchestrator| async move {
            let (rows, state, resolution): (i64, String, String) = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*), MAX(state), MAX(resolution_json) FROM agent_waits WHERE run_id='run-1'",
                    (),
                    |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(rows, 1);
            assert_eq!(state, "resolved");
            assert_eq!(
                resolution,
                crate::mcp::handlers::durable_suspend::DELIVERED_INLINE_OUTCOME
            );
            assert_eq!(tool_results_for_the_call(&orch).await, 0);
            assert_eq!(successor_turns(&orch).await, 0);
        };
        check(orch.clone()).await;
        crate::mcp::handlers::durable_suspend::reconcile(&orch).await;
        check(orch.clone()).await;
    }
    /// cairn/6145 requirement 1: a park whose admission cannot get the store
    /// cannot park, and its batch is detached rather than cancelled. The call
    /// answers in time with the handle, nothing parks, and the batch's result
    /// reaches the job as one notice when it settles.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_park_the_store_refuses_detaches_the_batch_and_delivers_its_result() {
        let orch = env().await;
        let store = tempfile::tempdir().unwrap().keep();
        let request = call_request(json!({"commands": [{"command": "cargo build"}]}));
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(2_900),
            ms(3_000),
            None,
        );
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: Some(store.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let _held = orch
            .hold_jj_store_lock_on_another_task(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "test holds the store",
            )
            .await;
        let (tx, rx) = tokio::sync::oneshot::channel();

        let started = Instant::now();
        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(
            started.elapsed() < ms(3_000),
            "answered {:?} after arrival",
            started.elapsed()
        );
        assert_eq!(
            envelope_text(&text),
            detached::detach_answer_text(
                &control.handle(),
                "the project store was busy past its answer deadline"
            )
        );
        assert!(control.begin_settling(), "the batch was not cancelled");
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        deliver_and_expect_one_notice(
            &orch,
            &control.request_id,
            tx,
            "built after the call answered",
        )
        .await;
    }
    /// cairn/6145 requirement 2: a call with no tool call of its own that a
    /// park could resume in place (the Codex `functions.exec` carrier) never
    /// parks, though it carries Codex's `callId`. Its batch has a durable row
    /// from grace, the turn never yields, no wait is written, and at its work
    /// deadline it detaches.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_codex_nested_call_never_parks_and_detaches() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let request = call_request(declared_payload());
        assert!(request.tool_use_id.is_some(), "the shim carries callId");
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(1_500),
            Some(ms(600_000)),
        );
        assert!(deadlines.holds_past_grace());
        let control = BatchControl::new(true);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        eventually(Duration::from_secs(3), || async {
            (detached_state(&orch, &control.request_id).await.as_deref() == Some("running"))
                .then_some(())
        })
        .await
        .expect("the batch is recorded from grace on");
        let text = envelope_text(&call.await.unwrap());
        assert_eq!(
            text,
            detached::detach_answer_text(&control.handle(), NO_RESUMABLE_CALL)
        );
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        let turn_state = orch
            .db
            .local
            .query_text("SELECT state FROM turns WHERE id='pred-turn'", ())
            .await
            .unwrap();
        assert_eq!(
            turn_state.as_deref(),
            Some("running"),
            "the turn never yielded"
        );
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "tests passed").await;
    }
    /// Whether a call can park rests on its backend, never on a carried id:
    /// the native loop's call with its own id resumes in place, and a Codex
    /// call carrying its `callId` still cannot, read from the live process or,
    /// once that is gone, from the run's session. Either is its turn's own
    /// call.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_carried_id_leaves_a_native_call_parkable_and_a_codex_call_not() {
        let orch = env().await;
        let request = call_request(declared_payload());
        assert!(request.tool_use_id.is_some());
        assert!(!cannot_resume_in_place(&orch, &request).await);
        assert!(known_own_call(&orch, &request));
        carried_by_codex(&orch).await;
        assert!(cannot_resume_in_place(&orch, &request).await);
        assert!(known_own_call(&orch, &request));
        orch.process_state.processes.lock().unwrap().remove("run-1");
        assert!(cannot_resume_in_place(&orch, &request).await);
    }
    /// Sink #857: one turn holds two calls, a Codex nested `run` and a sibling
    /// `waitFor` that outlives its inline budget and parks the turn. The batch
    /// answers after the park and inside its window, so its call is still on
    /// its socket, but the park ended the cell it came from. The answer is not
    /// written there as delivered: the batch is detached, its output is kept on
    /// its row, and one notice reaches the job.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_answering_after_a_sibling_parked_its_codex_turn_reaches_the_job() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(json!({"commands": [{"command": "cargo test"}]}));
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(5_000),
            ms(500),
            ms(6_000),
            None,
        );
        assert!(!deadlines.holds_past_grace());
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, request, control) = (orch.clone(), request.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        tokio::time::sleep(ms(100)).await;
        // The sibling's park: its wait row and the turn's yield, in one write.
        orch.db
            .local
            .execute_script(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
                   VALUES('sibling-wait','job-1','run-1','session-1','pred-turn','sibling','{\"kind\":\"duration\"}','pending',1,'duration');
                 UPDATE turns SET state='yielded' WHERE id='pred-turn';",
            )
            .await
            .unwrap();
        let _ = tx.send(batch_answer("tests passed after the park"));
        let text = envelope_text(&call.await.unwrap());

        assert_eq!(
            text,
            detached::turn_suspended_answer_text(&control.handle())
        );
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT output FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(stored.contains("tests passed after the park"), "{stored}");
        eventually(Duration::from_secs(5), || async {
            (run_batch_notices(&orch).await == 1).then_some(())
        })
        .await
        .expect("one notice reaches the job");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM agent_waits WHERE id <> 'sibling-wait'"
            )
            .await,
            0,
            "the batch's result does not ride the sibling's resume"
        );
    }
    /// Home occupancy alone is not a machine grant. Even a vacant home leaves
    /// a committing batch parked and unheld until the fleet binds it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_committing_batch_with_a_vacant_home_waits_for_grant() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(declared_payload());
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(1_500),
            Some(ms(600_000)),
        );
        let control = BatchControl::new(true);
        control.begin_placement("waiting to be placed".into());
        let tenancy = match occupancy::claim(
            "job-vacant-control",
            &control.request_id,
            &control.handle(),
            true,
        ) {
            occupancy::HomeClaim::Tenant(tenancy) => tenancy,
            other => panic!("a vacant home is taken at once: {other:?}"),
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let text =
            envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
        assert_eq!(
            text,
            detached::detach_answer_parked_text(
                &control.handle(),
                NO_RESUMABLE_CALL,
                "waiting to be placed"
            )
        );
        let (state, holds, waiting) = detached_row(&orch, &control.request_id).await;
        assert_eq!(waiting.as_deref(), Some("waiting to be placed"));
        assert_eq!((state.as_str(), holds), ("parked", 0));
        assert!(!control.holds_branch());
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "committed").await;
        drop(tenancy);
    }
    /// A commitless batch on a cell of its own holds no branch even once a
    /// machine has it: it reads the committed tip and keeps nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_commitless_batch_on_its_own_cell_never_holds_its_branch() {
        let control = BatchControl::new(false);
        control.begin_placement("waiting to be placed".into());
        assert!(!control.holds_branch(), "nothing is held before admission");
        control.leave_home();
        assert!(!control.holds_branch());
        let home = BatchControl::new(false);
        home.begin_placement("waiting to be placed".into());
        assert!(
            !home.holds_branch(),
            "a commitless batch in the home never holds it"
        );
    }
    /// No phantom rows: a parked row whose batch task is gone (nothing in this
    /// process will ever hand it to a machine) is settled lost by the sweep,
    /// naming what it waited for, never left reading parked or running.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_parked_row_nothing_will_place_is_settled_never_placed() {
        let orch = env().await;
        orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms,waiting_on) VALUES('req-orphan','job-1','run-1','cargo test',1,0,'parked','x',1,'waiting for the job''s residency on bgsrv-mac: running `batch-1`')",
                (),
            )
            .await
            .unwrap();
        detached::sweep_unreported(&orch).await;
        let (state, evidence): (String, Option<String>) = orch
            .db
            .local
            .query_one(
                "SELECT state, lost_evidence FROM run_batch_detached WHERE request_id='req-orphan'",
                (),
                |r| Ok((r.text(0)?, r.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "lost");
        let evidence = evidence.unwrap();
        assert!(evidence.contains("running `batch-1`"), "{evidence}");
    }
    /// The same carrier's batch that answers on its socket after grace settles
    /// its row quietly: the call has the result, so no notice follows.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_codex_nested_call_answered_on_its_socket_sends_no_notice() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(declared_payload());
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(5_000),
            Some(ms(600_000)),
        );
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(ms(600)).await;
            let _ = tx.send(batch_answer("done on the socket"));
        });
        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains("done on the socket"), "{text}");
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        tokio::time::sleep(ms(300)).await;
        assert_eq!(run_batch_notices(&orch).await, 0);
    }
    /// An identical reissue while a batch runs detached is refused with its
    /// handle, so "do not re-run it" holds; once it settles, a re-run is not
    /// a reissue.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reissue_of_a_running_detached_batch_is_refused_with_its_handle() {
        let orch = env().await;
        let payload = declared_payload();
        orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,identity,commits,holds_branch,state,reason,created_ms) VALUES('req-d','job-1','run-1','cargo test',?1,0,1,'running','x',1)",
                (batch_identity(&payload).unwrap().to_string(),),
            )
            .await
            .unwrap();
        let refusal = reissue_refusal(&orch, &call_request(payload.clone())).await;
        let row = detached::load(&orch.db.local, "req-d")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            refusal.as_deref(),
            Some(
                detached::reissue_refusal_text(&row.handle(), &detached::live_state(&orch, &row))
                    .as_str()
            )
        );
        assert!(refusal.unwrap().contains("cairn:~/batches/req-d"));
        let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
        assert_eq!(reissue_refusal(&orch, &different).await, None);
        detached::settle_answered_inline(&orch, &orch.db.local, "req-d", "passed", "done").await;
        assert_eq!(reissue_refusal(&orch, &call_request(payload)).await, None);
    }
    fn pin_status_payload() -> serde_json::Value {
        json!({"commands": [{"command": "bun run codex:pin status", "timeout": 90_000}]})
    }
    /// The cairn/6349 specimen's start: a call whose transport closes before
    /// it answers, for a batch the fleet already has. Dropping the call's
    /// future detaches it, `running` with nothing yet settling it.
    async fn a_call_whose_transport_closed(
        orch: &Orchestrator,
    ) -> (
        std::sync::Arc<BatchControl>,
        tokio::sync::oneshot::Sender<BatchAnswer>,
    ) {
        let request = call_request(pin_status_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(5_000),
            ms(9_000),
            ms(10_000),
            None,
        );
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        tokio::time::sleep(ms(200)).await;
        call.abort();
        let _ = call.await;
        eventually(Duration::from_secs(5), || async {
            (detached_state(orch, &control.request_id).await.as_deref() == Some("running"))
                .then_some(())
        })
        .await
        .expect("the batch of a call whose transport closed is recorded as detached");
        let reason = orch
            .db
            .local
            .query_text(
                "SELECT reason FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap();
        assert_eq!(reason.as_deref(), Some(TRANSPORT_CLOSED));
        (control, tx)
    }
    async fn settled_verdict_and_output(orch: &Orchestrator, request_id: &str) -> (String, String) {
        eventually(Duration::from_secs(10), || async {
            (detached_state(orch, request_id).await.as_deref() == Some("settled")).then_some(())
        })
        .await
        .expect("the detached batch settles");
        orch.db
            .local
            .query_one(
                "SELECT verdict, output FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    }
    /// (a) The batch lived on after its call: its own result settles the row
    /// with its own verdict.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_settles_with_its_own_verdict_when_its_result_arrives() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.set_verdict("succeeded".to_string());
        let _ = tx.send(batch_answer("codex pin is current"));
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "succeeded");
        assert!(output.contains("codex pin is current"), "{output}");
    }
    /// (b) The specimen: admitted, the batch sits in the queue under its
    /// project's provisioning hold; a reissue is told which request to wait
    /// on and what holds it; and when the run ends before any machine claims
    /// it the row settles never placed, naming the hold.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_stopped_while_queued_settles_never_placed_naming_its_hold() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        let _queued =
            orch.fleet
                .decline_for_provisioning_for_test(&control.request_id, "holder-request", 1);
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            detached::live_state(&orch, &row),
            detached::LiveState::Unplaced { .. }
        ));
        let refusal = reissue_refusal(&orch, &call_request(pin_status_payload()))
            .await
            .expect("an identical batch is still in flight");
        assert!(
            refusal.contains(&format!("already in flight as `{}`", row.handle())),
            "{refusal}"
        );
        assert!(
            refusal.contains("provisioning another cell for this project"),
            "{refusal}"
        );
        assert!(refusal.contains("holder-request"), "{refusal}");

        // The run ends: its supervisor stops the batches it still holds.
        crate::project_services::authority::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(
            verdict.contains("provisioning another cell for this project"),
            "{verdict}"
        );
        assert!(verdict.contains("holder-request"), "{verdict}");
        assert!(output.contains("none of its commands ran"), "{output}");
    }
    /// A batch stopped while still parked (before the fleet had it) settles
    /// never placed with the stage's own wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_stopped_before_admission_settles_never_placed_with_its_stage_wait() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.begin_placement(
            "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        );
        crate::project_services::authority::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(verdict.contains("running `batch-1`"), "{verdict}");
    }
    /// The control: a batch a machine had claimed may have run, so stopping
    /// it settles as cancelled, never as never placed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_a_machine_claimed_settles_cancelled() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            detached::live_state(&orch, &row),
            detached::LiveState::Placed { .. }
        ));
        crate::project_services::authority::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "it was cancelled");
    }
    /// A one-item committing batch of job-1's, resolved as the run tool
    /// resolves it before placement.
    async fn real_placement_batch(orch: &Orchestrator) -> (RunBatchSettlement, ResolvedRunBatch) {
        let snapshot = json!({
            "recipe": {"id":"recipe", "name":"Recipe", "trigger":"manual", "nodes":[], "edges":[]},
            "agents": {"agent": {
                "id":"agent", "name":"Agent", "description":"Agent",
                "prompt":"prompt", "tools":[], "fence":"allow"
            }},
            "skills": {},
            "triggerContext": {"issueId":"i", "projectId":"p", "triggerType":"manual"},
            "delegatedPackets": [], "createdAt":1
        })
        .to_string();
        orch.db
            .local
            .execute(
                "UPDATE jobs SET agent_config_id='agent' WHERE id='job-1'",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE executions SET snapshot=?1 WHERE id='e'",
                (snapshot,),
            )
            .await
            .unwrap();
        let (mut settlement, _) =
            batch_of(orch, ("true".into(), shell(None).1.unwrap()), true).await;
        settlement.commit_msg = Some("verify".into());
        let batch = ResolvedRunBatch {
            request: settlement.request.clone(),
            run_context: settlement.run_context.clone(),
            resolved: vec![shell(None)],
            tool_use_id: "tool-1".into(),
            stop_on_error: true,
            originally_sequential: false,
            execution_residency: None,
            node_scratch: None,
            grant_widening: None,
        };
        (settlement, batch)
    }
    /// Start at routing rather than synthesizing a cancellation outcome: the
    /// real attempt loop must return before the routed settlement can answer.
    async fn park_real_placement(
        orch: &Orchestrator,
        control: &Arc<BatchControl>,
        mut placement: BatchPlacement,
        start: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> tokio::task::JoinHandle<()> {
        let (settlement, batch) = real_placement_batch(orch).await;
        placement.template.request_id = control.request_id.clone();
        let request = settlement.request.clone();
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(300),
            ms(10_000),
            None,
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let live = detached::LiveBatch::claim(control);
        let task_orch = orch.clone();
        let task_control = control.clone();
        let task = cairn_common::task::spawn(async move {
            let _live = live;
            if let Some(start) = start {
                start.await.unwrap();
            }
            let envelope = run_routed_batch(
                &task_orch,
                settlement,
                placement,
                batch,
                &task_control,
                deadlines,
            )
            .await;
            let _ = tx.send(BatchAnswer::from_envelope(envelope));
        });
        let text = answer_call(orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        task
    }
    async fn assert_real_placement_cancelled(
        orch: &Orchestrator,
        control: &Arc<BatchControl>,
        task: tokio::task::JoinHandle<()>,
    ) {
        // The settle includes the parked call's resolution, which first waits
        // out the park's fixed handoff grace and then resumes the job: about
        // 0.3 s on an idle host, and an order of magnitude more under a full
        // suite. The bound is the one an operator's cancel gets, so `settled`
        // here asserts the product's contract rather than a test-local guess.
        let report = cancel::cancel_batch(
            orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            cancel::CANCEL_SETTLE_WAIT,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::CancelledBeforeGrant);
        tokio::time::timeout(ms(1_000), task)
            .await
            .unwrap()
            .unwrap();
        eventually(Duration::from_secs(5), || {
            tool_result_containing(orch, "cancelled by operator before placement")
        })
        .await
        .expect("the durable waiting call resumes naming the canceller before placement");
        assert!(
            control.never_placed().is_some(),
            "no machine claimed any command"
        );
        assert_eq!(
            control.settled_verdict().as_deref(),
            Some("it was cancelled")
        );
        assert!(
            durable_suspend::pending_run_batch_wait(&orch.db.local, &control.request_id)
                .await
                .unwrap()
                .is_none()
        );
        crate::mcp::handlers::durable_suspend::reconcile(orch).await;
        assert_eq!(successor_turns(orch).await, 1);
        assert_eq!(tool_results_for_the_call(orch).await, 1);
        assert_eq!(run_batch_notices(orch).await, 0);
        assert!(!detached::batch_is_live(orch, &control.request_id));
        assert!(orch
            .fleet
            .claimed_executor_of(&control.request_id)
            .is_none());
        assert_eq!(
            count(
                orch,
                "SELECT COUNT(*) FROM run_batch_detached WHERE holds_branch=1 AND state IN ('parked','running')"
            )
            .await,
            0
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn real_placement_stopped_before_any_attempt_resumes_its_call_once() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let (start_tx, start_rx) = tokio::sync::oneshot::channel();
        let task = park_real_placement(&orch, &control, test_placement(true), Some(start_rx)).await;
        let release_control = control.clone();
        cairn_common::task::spawn(async move {
            release_control.stop_placement.stopped().await;
            start_tx.send(()).unwrap();
        });
        assert_real_placement_cancelled(&orch, &control, task).await;
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn real_placement_cancel_during_residency_acquisition_retracts_the_home() {
        use cairn_common::executor_protocol::{ExecutorMessage, ResidencyHolder};
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        orch.fleet.set_update_hold_for_test("exec-a", true);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.home_selector = Some(named("exec-a"));
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        let task = park_real_placement(&orch, &control, placement, None).await;
        let home_request = crate::fleet::residency_queue_entry_id(&ResidencyHolder::Job {
            job_id: "job-1".into(),
        });
        eventually(Duration::from_secs(5), || async {
            orch.fleet
                .snapshot()
                .queued_requests
                .iter()
                .any(|request| request.request_id == home_request)
                .then_some(())
        })
        .await
        .expect("the actual residency acquisition is queued behind the update hold");
        assert!(orch.fleet.claimed_executor_of(&home_request).is_none());
        assert!(
            durable_suspend::pending_run_batch_wait(&orch.db.local, &control.request_id)
                .await
                .unwrap()
                .is_some()
        );
        assert_real_placement_cancelled(&orch, &control, task).await;
        assert!(!orch
            .fleet
            .snapshot()
            .queued_requests
            .iter()
            .any(|request| request.request_id == home_request));
        orch.fleet.set_update_hold_for_test("exec-a", false);
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
                ),
                "{frame:?}"
            );
        }
        assert!(orch.fleet.claimed_executor_of(&home_request).is_none());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn real_placement_cancel_during_capacity_hold_does_not_retry() {
        use cairn_common::executor_protocol::{
            AdmissionRejectionReason, CellUnavailableReason, ExecutorMessage, ResidencyFailureKind,
            ResidencyResult,
        };
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.home_selector = Some(named("exec-a"));
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        let task = park_real_placement(&orch, &control, placement, None).await;
        let reply = async {
            loop {
                match frames.recv().await.unwrap() {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::ResidencyRequest { correlation_id, .. } => {
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result: ResidencyResult::Failed {
                                    kind: ResidencyFailureKind::Admission,
                                    diagnostic: "capacity acceptance refusal".into(),
                                    cell_outcome: Some(Box::new(CellOutcome::Unavailable {
                                        reason: CellUnavailableReason::AdmissionRejected {
                                            reason: AdmissionRejectionReason::QueueFull,
                                        },
                                        diagnostic: "capacity acceptance refusal".into(),
                                    })),
                                    contended: false,
                                },
                            },
                        );
                        break;
                    }
                    ExecutorMessage::DrainModeRequest { .. } => {}
                    other => panic!("unexpected acquisition frame: {other:?}"),
                }
            }
        };
        tokio::time::timeout(ms(5_000), reply).await.unwrap();
        eventually(Duration::from_secs(5), || async {
            control.unplaced().filter(|stage| {
                stage.starts_with("waiting for room:")
                    && stage.contains("capacity acceptance refusal")
            })
        })
        .await
        .expect("actual acquisition refusal reaches CapacityWait::hold");
        assert_real_placement_cancelled(&orch, &control, task).await;
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
                ),
                "{frame:?}"
            );
        }
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
    }
    /// The cairn/8397 specimen: a batch queued under its job's residency
    /// reaches the machine after that residency was re-established, and the
    /// machine refuses the old fence. The batch is presented again under the
    /// current residency's fence instead of settling.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_refused_on_a_superseded_residency_runs_under_the_current_one() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
        };
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.home_selector = Some(named("exec-a"));
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        placement.template.request_id = control.request_id.clone();
        // The scripted machine serves project `p`, and the batch names it.
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        // What `run_routed_batch` installs before placement, so the grant has
        // a settlement to bind.
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));
        let task = {
            let orch = orch.clone();
            let control = control.clone();
            cairn_common::task::spawn(async move {
                place_and_run_batch(&orch, placement, batch, control).await
            })
        };
        let mut incarnation = "incarnation-1";
        let mut repository = None;
        let mut granted = Vec::new();
        let mut seen: Vec<String> = Vec::new();
        let machine = async {
            loop {
                let frame = frames.recv().await.unwrap();
                let label = format!("{frame:?}");
                seen.push(label.chars().take(160).collect());
                match frame {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation,
                        ..
                    } => {
                        // The home holds whatever repository its acquisition
                        // named, as a machine's would.
                        if let ResidencyOperation::Acquire { request } = operation {
                            repository = Some(request.repository);
                        }
                        let mut cell = crate::fleet::Fleet::job_home_cell_for_test(
                            "exec-a",
                            "job-1",
                            incarnation,
                        );
                        if let (Some(residency), Some(repository)) =
                            (cell.residency.as_mut(), repository.clone())
                        {
                            residency.repository = repository;
                        }
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result: ResidencyResult::State { cell },
                            },
                        );
                    }
                    ExecutorMessage::Granted { request, batch, .. } => {
                        granted.push(
                            batch
                                .and_then(|batch| batch.execution_residency)
                                .map(|fence| fence.incarnation_id),
                        );
                        let outcome = if granted.len() == 1 {
                            // Re-established while the batch waited.
                            incarnation = "incarnation-2";
                            CellOutcome::Unavailable {
                                reason: CellUnavailableReason::ResidencySuperseded,
                                diagnostic: "replaced".into(),
                            }
                        } else {
                            CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: "reached the current home".into(),
                            }
                        };
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Result {
                                request_id: request.request_id,
                                attempt_id: request.attempt_id,
                                outcome,
                            },
                        );
                        if granted.len() == 2 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        };
        let mut task = task;
        let early = tokio::select! {
            _ = machine => None,
            finished = &mut task => Some(finished.unwrap()),
            _ = tokio::time::sleep(ms(20_000)) => panic!("the batch was not granted again in time"),
        };
        if let Some(attempts) = early {
            let placed = match attempts.placed {
                PlacedBatch::Cell(outcome, ..) => format!("cell {outcome:?}"),
                PlacedBatch::Refused(text) => format!("refused: {text}"),
                PlacedBatch::NoEnvironment(text) => format!("no environment: {text}"),
                PlacedBatch::NoRoom(text) => format!("no room: {text}"),
            };
            panic!("placement ended before the second grant: {placed}; granted {granted:?}, frames:\n{}", seen.join("\n"));
        }
        let attempts = tokio::time::timeout(ms(10_000), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            granted,
            vec![
                Some("incarnation-1".to_string()),
                Some("incarnation-2".to_string())
            ],
            "the second attempt carries the current residency's fence"
        );
        let PlacedBatch::Cell(outcome, residence, _) = attempts.placed else {
            panic!("the batch was not placed");
        };
        assert_eq!(residence, BatchResidence::Home);
        assert!(
            matches!(
                &*outcome,
                CellOutcome::Unavailable { diagnostic, .. } if diagnostic == "reached the current home"
            ),
            "{outcome:?}"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn real_placement_cancel_while_command_queued_on_update_resumes_once() {
        use cairn_common::executor_protocol::ExecutorMessage;
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        orch.fleet.set_update_hold_for_test("exec-a", true);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ScratchOnly {
            owner_id: "job-1".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.pinned_executor_id = Some("exec-a".into());
        let task = park_real_placement(&orch, &control, placement, None).await;
        eventually(Duration::from_secs(5), || async {
            orch.fleet
                .snapshot()
                .queued_requests
                .iter()
                .any(|request| request.request_id == control.request_id)
                .then_some(())
        })
        .await
        .expect("the actual command is queued unclaimed behind the update hold");
        assert!(orch
            .fleet
            .claimed_executor_of(&control.request_id)
            .is_none());
        assert_real_placement_cancelled(&orch, &control, task).await;
        orch.fleet.set_update_hold_for_test("exec-a", false);
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
                ),
                "{frame:?}"
            );
        }
    }
    /// A cancel that arrives once the runner's object server has seen the
    /// batch's result upload is recorded, not sent: the machine is not told to
    /// stop, nothing durable is invented for a parked call, and the call
    /// resumes once with the batch's own result.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cancel_after_the_upload_was_observed_leaves_the_result_to_settle() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let finish = park_simulated_batch(&orch, "tool-1", &control).await;
        orch.fleet
            .observe_result_upload(&control.request_id, "attempt-1", Some(12_000_000));

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            BUILDER,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(report, cancel::CancelReport::AlreadySettling);
        assert!(!control.stop_placement.is_stopped());
        assert!(!orch.fleet.was_retired_for_test(&control.request_id));
        assert_eq!(control.cancelled_detail(), None);
        assert!(
            detached::load(&orch.db.local, &control.request_id)
                .await
                .unwrap()
                .is_none(),
            "a late cancel writes no row for a parked call"
        );

        let _ = finish.send("cargo nextest run: ok\n\n\u{2713} Committed changes (abc1234)".into());
        let resumed = eventually(Duration::from_secs(10), || {
            tool_result_containing(&orch, "Committed changes (abc1234)")
        })
        .await
        .expect("the call resumes with the batch's own result");
        assert!(!resumed.contains(RUN_CANCELLED), "{resumed}");
        assert_eq!(
            run_batch_notices(&orch).await,
            0,
            "the result is delivered once"
        );
    }
    /// Every item reporting finished names the publishing phase before any
    /// upload is seen, an upload then adds its size from the same start, and
    /// a cancel in that phase is recorded rather than sent.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_last_finished_item_names_the_publishing_phase() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let _live = detached::LiveBatch::claim(&control);
        let now = chrono::Utc::now().timestamp_millis();
        let parallel = BatchControl::new(true);
        parallel.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        parallel.item_started(0, now);
        parallel.item_started(1, now);
        parallel.item_finished(0, false);
        assert!(
            !parallel.commands_ended(),
            "a parallel batch runs on past a failure"
        );
        let stopping = BatchControl::new(true);
        stopping.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        stopping.set_stops_at_first_failure(true);
        stopping.item_started(0, now);
        stopping.item_finished(0, true);
        assert!(!stopping.commands_ended(), "one item is still to run");
        stopping.item_started(1, now);
        stopping.item_finished(1, false);
        assert!(
            stopping.commands_ended(),
            "its failure was its last command"
        );
        let early = BatchControl::new(true);
        early.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        early.set_stops_at_first_failure(true);
        early.item_started(0, now);
        early.item_finished(0, false);
        assert!(early.commands_ended(), "the skipped item never reports");

        control.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        control.item_started(0, now);
        control.item_finished(0, true);
        assert!(!control.commands_ended(), "one item is still to run");
        control.item_started(1, now);
        control.item_finished(1, true);
        let since = match control.progress(&orch.fleet) {
            detached::BatchProgress::Publishing {
                delta_bytes: None,
                since_ms,
            } => since_ms,
            other => panic!("{other:?}"),
        };
        orch.fleet
            .observe_result_upload(&control.request_id, "attempt-1", Some(5_000_000));
        assert_eq!(
            control.progress(&orch.fleet),
            detached::BatchProgress::Publishing {
                delta_bytes: Some(5_000_000),
                since_ms: since,
            }
        );
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::AlreadySettling);
        assert!(!control.stop_placement.is_stopped());
    }
    /// A retried attempt runs its commands again: the lost attempt's finished
    /// items and upload do not make the retry's commands uncancellable, a late
    /// report from the lost attempt does not promote it, and a cancel that was
    /// left to the lost attempt's publication cancels the retry.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_attempts_upload_leaves_its_retry_cancellable() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let _live = detached::LiveBatch::claim(&control);
        control.set_items(vec!["cargo test".into()]);
        let now = chrono::Utc::now().timestamp_millis();
        assert_eq!(control.begin_attempt("attempt-1"), None);
        control.item_started(0, now);
        control.item_finished(0, true);
        orch.fleet
            .observe_result_upload(&control.request_id, "attempt-1", Some(1_000_000));
        assert!(control.commands_ended());
        // Its wait ends without an answer: the attempt is lost.
        orch.fleet
            .retire_attempt_publication(&control.request_id, "attempt-1");

        assert_eq!(control.begin_attempt("attempt-2"), None);
        assert!(!control.commands_ended());
        assert!(!orch.fleet.request_is_publishing(&control.request_id));
        detached::note_publishing(
            &control.request_id,
            &crate::fleet::ObservedPublication {
                attempt_id: "attempt-1".into(),
                delta_bytes: Some(1_000_000),
                since_ms: now,
            },
        );
        assert!(
            !control.commands_ended(),
            "a lost attempt's upload is not this one's"
        );
        control.item_started(0, now);
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Stopped { settled: false });
        assert!(control.stop_placement.is_stopped());

        control.record_late_cancel("operator", "left to publish".into());
        assert_eq!(
            control.begin_attempt("attempt-3").as_deref(),
            Some("operator"),
            "a cancel left to a lost attempt cancels its retry"
        );
        assert_eq!(control.late_cancel_note(), None);
    }
    /// The mixed fleet: a cancel reaches a machine before its upload is seen,
    /// and a machine without the publication fence still uploads and then
    /// answers Cancelled. The upload names the phase while it runs; the verdict
    /// comes from the Cancelled result and names the cancel, never a 403.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_upload_seen_after_a_cancel_names_the_phase_and_the_cancelled_result_names_the_cancel(
    ) {
        let orch = env().await;
        let control = BatchControl::new(true);
        let _live = detached::LiveBatch::claim(&control);
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Stopped { settled: false });
        assert!(control.stop_placement.is_stopped());

        let attempt_id = format!("{}-attempt", control.request_id);
        orch.fleet
            .observe_result_upload(&control.request_id, &attempt_id, Some(3_000_000));
        assert!(
            control.begin_settling(),
            "a principal's cancel never closes the settle gate"
        );
        let text = settled_failure_text(
            "r",
            &CellOutcome::Cancelled {
                request_id: control.request_id.clone(),
                attempt_id,
            },
            None,
            control.commits,
            routed_cancel_detail(&control, false),
            &PlacementNotes::default(),
        )
        .unwrap();
        assert!(text.contains("cancelled by operator at "), "{text}");
    }
    /// 4741's case: a batch still queued for admission, cancelled by the
    /// operator, settles as never placed with nothing run, naming the
    /// canceller, and the session and job are untouched.
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_a_queued_batch_says_nothing_ran_and_who_cancelled_it() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.begin_placement(
            "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        );
        let (_finish, finish_rx) = tokio::sync::oneshot::channel();
        simulated_routed_batch(control.clone(), tx, finish_rx);

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            cancel::CANCEL_SETTLE_WAIT,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::CancelledBeforeGrant);
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(output.contains("cancelled by operator"), "{output}");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM sessions WHERE id='session-1' AND status='open'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM jobs WHERE id='job-1' AND status='running'"
            )
            .await,
            1
        );
    }
    /// Comment 2's case: the batch's call is gone (it ran on detached). The
    /// cancel settles its row as cancelled and queues one notice for the job;
    /// it resolves no wait and mints no turn, so a live turn is undisturbed.
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_a_detached_batch_queues_its_notice_and_wakes_no_turn() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let (_finish, finish_rx) = tokio::sync::oneshot::channel();
        simulated_routed_batch(control.clone(), tx, finish_rx);

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            cancel::CANCEL_SETTLE_WAIT,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Stopped { settled: true });
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "it was cancelled");
        assert!(
            output.starts_with("Run cancelled: cancelled by operator at "),
            "{output}"
        );
        assert_eq!(run_batch_notices(&orch).await, 1);
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        assert_eq!(successor_turns(&orch).await, 0);
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM turns WHERE id='pred-turn' AND state='running'"
            )
            .await,
            1,
            "the live turn is not interrupted"
        );
    }
    /// A batch an earlier runner placed has no task here, only the fleet's
    /// request (what cairn/6612 makes common across an orderly restart). The
    /// cancel still reaches it, through the same `Cancel`, and its machine's
    /// report settles it. One with no task, no fleet binding and no durable
    /// record is refused as not live.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_held_only_by_the_fleet_is_cancelled_through_its_request() {
        let orch = env().await;
        let request_id = uuid::Uuid::new_v4().to_string();
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&request_id, "job-1", 1);
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Retracted);
        assert!(orch.fleet.was_retired_for_test(&request_id));

        let unknown = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            cancel::cancel_batch(&orch, &orch.db.local, &unknown, "operator", Duration::ZERO).await,
            cancel::CancelReport::NotLive
        );
    }
    /// Abandonment retains the identity of work still running, so a reissue is
    /// refused. Compact cancels that work, but until its cancellation lands the
    /// batch still runs in the residence, so the refusal holds there too and
    /// ends with the batch's settlement.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reissue_after_abandonment_is_refused_until_the_batch_settles() {
        for compact in [false, true] {
            let orch = env().await;
            let payload = declared_payload();
            let condition = json!({
                "kind": "run_batch",
                "request_id": "req-abandoned",
                "commits": false,
                "label": "cargo test",
                "host": false,
                "identity": batch_identity(&payload).unwrap().to_string(),
            })
            .to_string();
            // A reconstructed call has a new run: provider call IDs are unique
            // within a run even after its previous wait becomes terminal.
            orch.db
                .local
                .execute(
                    "INSERT INTO runs(id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('old-run','i','p','job-1','exited','session-1',1,1)",
                    (),
                )
                .await
                .unwrap();
            orch.db
                .local
                .execute(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('old-turn','session-1','old-run','job-1',0,'yielded','initial',1,1)",
                    (),
                )
                .await
                .unwrap();
            orch.db
                .local
                .execute(
                    "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at) VALUES('wait-c','job-1','old-run','session-1','old-turn','tool-1',?1,NULL,'pending',1)",
                    (condition,),
                )
                .await
                .unwrap();
            if compact {
                durable_suspend::abandon_job_waits_for_operator_compact(
                    &orch,
                    &orch.db.local,
                    "job-1",
                )
                .await
                .unwrap();
            } else {
                // The same provider call held on a later turn is direct
                // evidence of supersession, even if its batch is still live.
                let next = durable_suspend::Record {
                    id: "wait-next".into(),
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    session_id: "session-1".into(),
                    turn_id: "pred-turn".into(),
                    tool_use_id: "tool-1".into(),
                    condition: durable_suspend::Condition::Duration,
                    deadline: None,
                    created: 2,
                };
                durable_suspend::hold(&orch, &orch.db.local, &next)
                    .await
                    .unwrap();
            }
            assert_eq!(
                detached_state(&orch, "req-abandoned").await.as_deref(),
                Some("running"),
                "compact: {compact}"
            );
            assert!(
                !detached::load(&orch.db.local, "req-abandoned")
                    .await
                    .unwrap()
                    .unwrap()
                    .holds_branch,
                "commitless reissue exclusion is durable without a branch hold",
            );
            let mut reissue = call_request(payload);
            reissue.tool_use_id = Some("tool-2".into());
            let row = detached::load(&orch.db.local, "req-abandoned")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                reissue_refusal(&orch, &reissue).await,
                Some(detached::reissue_refusal_text(
                    &row.handle(),
                    &detached::live_state(&orch, &row),
                )),
                "compact: {compact}"
            );
            detached::settle_answered_inline(
                &orch,
                &orch.db.local,
                "req-abandoned",
                "cancelled",
                "cancelled",
            )
            .await;
            assert_eq!(
                reissue_refusal(&orch, &reissue).await,
                None,
                "a settled batch refuses nothing (compact: {compact})"
            );
        }
    }
    /// The only cancel left: a batch that can neither park nor be recorded as
    /// detached (it belongs to no run) is cancelled before it publishes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_that_cannot_be_recorded_is_still_cancelled_unpublished() {
        let orch = env().await;
        let store = tempfile::tempdir().unwrap().keep();
        let mut request = call_request(json!({"commands": [{"command": "cargo build"}]}));
        request.run_id = None;
        let deadlines =
            CallDeadlines::new(tokio::time::Instant::now(), ms(100), ms(700), ms(800), None);
        let control = BatchControl::new(true);
        control.set_facts(BatchFacts {
            store_lock: Some(store.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let _held = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "test holds the store",
                None,
            )
            .await
            .unwrap();
        // The batch never answers: it is still running when the call gives up.
        let (_tx, rx) = tokio::sync::oneshot::channel();

        let started = Instant::now();
        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(
            started.elapsed() < ms(1_300),
            "answered {:?} after arrival",
            started.elapsed()
        );
        assert!(
            text.contains("or record it to finish on its own, so it cancelled the batch; nothing from it was committed"),
            "{text}"
        );
        assert!(
            text.contains(&format!("Lifecycle: `{}`.", control.handle())),
            "{text}"
        );
        assert!(
            !control.begin_settling(),
            "the abandoned batch can no longer publish"
        );
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "nothing was parked"
        );
    }
    #[tokio::test]
    async fn a_park_failure_during_publication_links_its_request_lifecycle() {
        let orch = env().await;
        for commits in [false, true] {
            let control = BatchControl::new(commits);
            assert!(control.begin_settling());
            let (_tx, rx) = tokio::sync::oneshot::channel();
            let mut call = CallAnswer {
                orch: orch.clone(),
                request: call_request(json!({"commands": [{"command": "cargo build"}]})),
                control: control.clone(),
                deadlines: CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(0),
                    ms(0),
                    ms(0),
                    None,
                ),
                rx: Some(rx),
                held: None,
                arming: None,
                detached: None,
                never_parks: false,
                turn_id: None,
                answered: false,
            };
            let text = call.cancel_in_time("cannot park").await;
            assert!(text.contains("already publishing its result"), "{text}");
            assert!(
                text.contains(&format!("Lifecycle: `{}`.", control.handle())),
                "{text}"
            );
            assert!(
                text.contains(if commits {
                    "may have committed"
                } else {
                    "committed nothing"
                }),
                "{text}"
            );
        }
    }
    /// A client that states no answer bound is an older one whose socket was
    /// sized for grace, so even a batch that declared ten minutes parks at
    /// grace. Stating the bound the declared need implies is what lets the
    /// same batch hold past grace.
    #[test]
    fn an_unstated_bound_parks_a_declared_batch_at_grace() {
        let arrival = tokio::time::Instant::now();
        let unstated = call_request(declared_payload());
        let deadlines = CallDeadlines::for_request(arrival, &unstated);
        assert!(!deadlines.holds_past_grace());
        assert!(deadlines.work - arrival <= run_grace_window());

        let mut stated = unstated.clone();
        stated.answer_bound_ms = cairn_common::callback_contract::stated_answer_bound_ms(&stated);
        assert!(stated.answer_bound_ms.is_some());
        let deadlines = CallDeadlines::for_request(arrival, &stated);
        assert!(deadlines.holds_past_grace());
        assert!(deadlines.work - arrival >= Duration::from_secs(600));

        // The SDK states that it listens as long as the host takes. That
        // never holds a call past what its batch declared; it moves only the
        // answer deadline, which a call that cannot park waits until.
        let mut sdk = call_request(json!({"commands": [{"command": "bun test"}]}));
        sdk.tool_use_id = None;
        sdk.answer_bound_ms = Some(u64::MAX);
        let deadlines = CallDeadlines::for_request(arrival, &sdk);
        assert!(!deadlines.holds_past_grace());
        assert!(deadlines.work - arrival <= run_grace_window());
        assert_eq!(
            deadlines.answer - arrival,
            cairn_common::callback_contract::LONGEST_RUN_ANSWER_BOUND
        );
        sdk.payload = declared_payload();
        let deadlines = CallDeadlines::for_request(arrival, &sdk);
        assert_eq!(deadlines.work - arrival, Duration::from_secs(600));
    }
    /// An SDK call has no tool call of its own to park on. Its sender states
    /// that it can wait, so an undeclared batch that outlives grace is waited
    /// for and answers with its result, rather than being cancelled when the
    /// call fails to park.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_cannot_park_waits_for_its_batch_while_its_sender_listens() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(json!({"commands": [{"command": "bun test"}]}));
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(5_000),
            None,
        );
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(ms(800)).await;
            let _ = tx.send(batch_answer("the whole suite passed"));
        });

        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains("the whole suite passed"), "{text}");
        assert!(
            control.begin_settling(),
            "the batch was never abandoned, so it settles and publishes"
        );
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "there was nothing to park on"
        );
    }
    /// Arming a hold waits on the project store lock, which the issue's
    /// specimens show held for minutes. A batch that answers meanwhile answers
    /// at once, and the arming it overtook writes nothing, even once the lock
    /// frees.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_that_answers_while_its_hold_waits_on_the_store_answers_at_once() {
        let orch = env().await;
        let store = tempfile::tempdir().unwrap().keep();
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(10_000),
            Some(ms(600_000)),
        );
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: Some(store.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let held = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "test holds the store",
                None,
            )
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(ms(300)).await;
            let _ = tx.send(batch_answer("done while the store was busy"));
        });

        let text = answer_call(&orch, &request, deadlines, control, rx).await;
        assert!(text.contains("done while the store was busy"), "{text}");
        drop(held);
        tokio::time::sleep(ms(500)).await;
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "the overtaken arming wrote no row"
        );
    }
    /// A reissue of a batch still held for its turn (its answer was lost on
    /// the way back) is refused before anything is placed; a different batch,
    /// or the same batch once the first has answered, is not.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_reissued_while_its_twin_is_held_is_refused() {
        let orch = env().await;
        let payload = declared_payload();
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-1','run-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"toolUses": [{"toolUseId": "tool-1", "name": "run", "input": payload}]})
                    .to_string(),),
            )
            .await
            .unwrap();
        let condition = json!({
            "kind": "run_batch",
            "request_id": "req-held",
            "commits": false,
            "label": "cargo test",
            "host": false
        })
        .to_string();
        orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at,hold) VALUES('wait-held','job-1','run-1','session-1','pred-turn','tool-1',?1,NULL,'pending',1,'inline')",
                (condition,),
            )
            .await
            .unwrap();

        let mut reissue = call_request(payload.clone());
        reissue.tool_use_id = Some("tool-2".into());
        assert_eq!(
            reissue_refusal(&orch, &reissue).await.as_deref(),
            Some(RUN_BATCH_ALREADY_RUNNING)
        );
        let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
        assert_eq!(reissue_refusal(&orch, &different).await, None);

        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolved' WHERE id='wait-held'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            reissue_refusal(&orch, &reissue).await,
            None,
            "a sequential re-run after an answered call is not a reissue"
        );
    }
    /// The transport dropping a held call converts its hold to a park in
    /// place, and the batch's result then reaches the resumed turn exactly
    /// once: one tool result and one successor turn.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_held_call_parks_and_delivers_its_result_exactly_once() {
        let orch = env().await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(30_000),
            Some(ms(600_000)),
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { answer_call(&orch, &request, deadlines, BatchControl::new(false), rx).await }
        });
        let held = eventually(Duration::from_secs(3), || held_row(&orch))
            .await
            .expect("past grace the call is held");
        call.abort();
        let _ = call.await;

        let converted = eventually(Duration::from_secs(3), || async {
            let hold = orch
                .db
                .local
                .query_text(
                    "SELECT COALESCE(hold,'parked') FROM agent_waits WHERE id=?1 AND state='pending'",
                    (held.clone(),),
                )
                .await
                .ok()
                .flatten();
            (hold.as_deref() == Some("parked")).then_some(())
        })
        .await;
        assert!(converted.is_some(), "the dropped hold became a park");
        let turn_state = orch
            .db
            .local
            .query_text("SELECT state FROM turns WHERE id='pred-turn'", ())
            .await
            .unwrap();
        assert_ne!(turn_state.as_deref(), Some("running"), "the turn yielded");

        let _ = tx.send(batch_answer("settled after the drop"));
        eventually(Duration::from_secs(10), || {
            tool_result_containing(&orch, "settled after the drop")
        })
        .await
        .expect("the parked call resumes with the batch's result");
        // The resolver stores the result before it builds the successor turn,
        // so the turn's arrival is awaited; the window after it is only for a
        // duplicate of either to show up.
        eventually(Duration::from_secs(10), || async {
            (successor_turns(&orch).await == 1).then_some(())
        })
        .await
        .expect("the parked call's turn resumes");
        tokio::time::sleep(ms(500)).await;
        assert_eq!(tool_results_for_the_call(&orch).await, 1);
        assert_eq!(successor_turns(&orch).await, 1);
    }

    /// The message `durable_suspend::testing::seed_direct` stores, as the
    /// lookup names it.
    fn escalation() -> crate::messages::delivery::MessageRef {
        crate::messages::delivery::MessageRef {
            from: "cairn://p/prj/1/1/coordinator".into(),
            message_id: "msg-1".into(),
        }
    }

    /// The turn's transcript records its open `run` call `tool-1`, as a nudge
    /// reads a turn in a tool call.
    async fn seed_open_run_call(orch: &Orchestrator) {
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-open','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-1", "name": "mcp__cairn__run", "input": declared_payload()}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
    }

    /// A declared-timeout call held past grace on its socket, with a direct
    /// message sent to its job at `steer`, the urgency agents send at by
    /// default: the nudge's outcome, the call's answer, how long it took to
    /// come, and the held row's id.
    async fn escalate_to_a_held_call(
        orch: &Orchestrator,
        control: &std::sync::Arc<BatchControl>,
        rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
    ) -> (
        crate::messages::delivery::NudgeOutcome,
        String,
        Duration,
        String,
    ) {
        use crate::messages::delivery::nudge_job_for_urgency;
        use crate::messages::queued::DeliveryUrgency;
        control.prepared_for_steering.notify_one();
        seed_open_run_call(orch).await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        let held = eventually(Duration::from_secs(3), || held_row(orch))
            .await
            .expect("past grace the call is held on its socket");

        crate::mcp::handlers::durable_suspend::testing::seed_direct(orch, "steer").await;
        let escalated = Instant::now();
        let outcome = nudge_job_for_urgency(orch, "job-1", DeliveryUrgency::Steer).unwrap();
        let text = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call answers promptly, not at its declared timeout")
            .unwrap();
        (outcome, envelope_text(&text), escalated.elapsed(), held)
    }

    /// A `run` call open when its turn ends, ended through the real completion
    /// entry once `ready` says the call is where the test wants it: the call's
    /// answer, and every `tool_result` the transcript then holds as
    /// `(raw.reason, text)`, read the moment the turn is released.
    async fn end_the_turn_of_an_open_call(
        orch: &Orchestrator,
        control: &std::sync::Arc<BatchControl>,
        rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
        held: bool,
    ) -> (String, Vec<(Option<String>, Option<String>)>) {
        control.prepared_for_steering.notify_one();
        seed_open_run_call(orch).await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        if held {
            eventually(Duration::from_secs(3), || held_row(orch))
                .await
                .expect("past grace the call is held on its socket");
        } else {
            eventually(Duration::from_secs(3), || async {
                orch.steerable_calls.has_open("run-1").then_some(())
            })
            .await
            .expect("the call is open");
            // Past grace, where a capped host batch waits out its window.
            tokio::time::sleep(ms(400)).await;
        }
        let completed = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || crate::orchestrator::lifecycle::transition_to_warm_state(&orch, "run-1", None)
        })
        .await
        .unwrap();
        assert!(completed, "the turn completes");
        let answers = orch
            .db
            .local
            .query_all(
                "SELECT json_extract(data,'$.raw.reason'), json_extract(data,'$.toolResult') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        let text = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call answers once its turn ends")
            .unwrap();
        (envelope_text(&text), answers)
    }

    /// A `run` call held on its socket when its turn ends cleanly detaches:
    /// before the turn is released its call is answered `turn_ended` with the
    /// batch's handle, the batch is not cancelled, and its result reaches the
    /// job as exactly one notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_end_detaches_a_held_run_call_and_its_batch_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (text, answers) = end_the_turn_of_an_open_call(&orch, &control, rx, true).await;

        assert_eq!(text, detached::turn_ended_answer_text(&control.handle()));
        assert_eq!(answers.len(), 1, "{answers:?}");
        assert_eq!(answers[0].0.as_deref(), Some("turn_ended"));
        assert!(
            answers[0]
                .1
                .as_deref()
                .is_some_and(|text| text.contains("Cairn kept its batch running")),
            "{answers:?}"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the build finished").await;
    }

    /// A host batch of only items capped at the window keeps its call for a
    /// message, but the end of its turn leaves no tool boundary for that
    /// answer to reach: it detaches too, and its result reaches the job as
    /// exactly one notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_end_detaches_a_capped_host_batch_and_it_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: false,
            verdict_only: false,
            background: Background::Never,
        });
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (text, answers) = end_the_turn_of_an_open_call(&orch, &control, rx, false).await;

        assert_eq!(text, detached::turn_ended_answer_text(&control.handle()));
        assert_eq!(answers.len(), 1, "{answers:?}");
        assert_eq!(answers[0].0.as_deref(), Some("turn_ended"));
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "labelled").await;
    }

    /// A call whose handler is gone from both live registries, which the
    /// provider never answered (a read here), is found from the turn's own
    /// transcript and answered `turn_ended` before the turn is released.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_end_answers_a_call_only_its_transcript_still_shows_open() {
        let orch = env().await;
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-read','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-read", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
        assert!(!orch.steerable_calls.has_open("run-1"));

        let completed = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || crate::orchestrator::lifecycle::transition_to_warm_state(&orch, "run-1", None)
        })
        .await
        .unwrap();
        assert!(completed);

        let answers = orch
            .db
            .local
            .query_all(
                "SELECT json_extract(data,'$.toolUseId'), json_extract(data,'$.raw.reason') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            answers,
            vec![(
                Some("tool-read".to_string()),
                Some("turn_ended".to_string())
            )]
        );
    }

    /// Bug sink #865: an escalated message to a turn whose `run` call declared
    /// a timeout. The call is held open on its socket rather than parked, so
    /// only answering it early lets the turn reach the tool boundary that
    /// carries the message. It answers with the batch's handle, its held row
    /// settles as answered so nothing resumes the turn for it, the batch is
    /// not cancelled, and its result reaches the job as exactly one notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_answers_a_held_run_call_early_and_its_batch_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (outcome, text, took, held) = escalate_to_a_held_call(&orch, &control, rx).await;

        assert_eq!(
            outcome,
            crate::messages::delivery::NudgeOutcome::Steered {
                calls: vec!["run".into()],
                detached: vec![control.handle()],
                kept: Vec::new(),
                ended_waits: Vec::new(),
                set_aside_tasks: Vec::new(),
            }
        );
        assert_eq!(
            text,
            detached::steered_answer_text(&control.handle(), &escalation().from)
        );
        assert!(
            text.contains("still running")
                && text.contains("as a notice")
                && text.contains("a second time"),
            "the answer says the work runs on, where its result arrives, and that re-running duplicates it: {text}"
        );
        assert!(took < Duration::from_secs(5), "answered after {took:?}");
        let (state, resolution): (String, String) = orch
            .db
            .local
            .query_one(
                "SELECT state, resolution_json FROM agent_waits WHERE id=?1",
                (held,),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "resolved");
        assert_eq!(
            resolution,
            crate::mcp::handlers::durable_suspend::DELIVERED_INLINE_OUTCOME
        );
        assert_eq!(successor_turns(&orch).await, 0, "nothing resumes the turn");
        assert!(control.begin_settling(), "the batch was not cancelled");
        assert!(
            set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation())).is_empty(),
            "an answered call is no longer open to steer"
        );

        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the suite passed").await;
        crate::mcp::handlers::durable_suspend::reconcile(&orch).await;
        assert_eq!(successor_turns(&orch).await, 0);
        assert_eq!(tool_results_for_the_call(&orch).await, 0);
    }

    /// The same with a `commit_msg`: answering the call early hands the
    /// branch hold from the held row to the batch's detached row, which keeps
    /// it until the batch settles, and the commit the batch reports is the
    /// one its row and notice record.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_keeps_a_committing_batchs_branch_hold_until_it_settles() {
        let orch = env().await;
        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch='agent/steered' WHERE id='job-1'",
                (),
            )
            .await
            .unwrap();
        let holder = || async {
            crate::orchestrator::base_advance::inflight_run_batch_on_branch(
                &orch.db.local,
                "job-1",
                "agent/steered",
            )
            .await
            .unwrap()
            .map(|batch| batch.request_id)
        };
        let control = BatchControl::new(true);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (outcome, text, _, _) = escalate_to_a_held_call(&orch, &control, rx).await;

        assert!(
            matches!(&outcome, crate::messages::delivery::NudgeOutcome::Steered { detached, .. } if detached.len() == 1),
            "{outcome:?}"
        );
        assert!(text.contains(&control.handle()), "{text}");
        assert_eq!(
            holder().await.as_deref(),
            Some(control.request_id.as_str()),
            "the running batch still holds its branch after its call answered"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");

        let commit = "0123456789abcdef0123456789abcdef01234567";
        let output = format!("ok\n\u{2713} Committed changes ({commit}): steered work");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, &output).await;
        let recorded = orch
            .db
            .local
            .query_text(
                "SELECT commit_id FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap();
        assert_eq!(recorded.as_deref(), Some(commit));
        assert_eq!(holder().await, None, "settling released the hold");
    }

    /// `run-1` as a Claude CLI session: its `run` calls reach Cairn with no
    /// tool use id, and only its transcript says which call is the turn's own.
    fn as_claude_session(orch: &Orchestrator) {
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(None)),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("claude".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);
    }

    /// A call as a Claude CLI session sends it, held past grace on its socket.
    fn spawn_claude_call(
        orch: &Orchestrator,
        control: &std::sync::Arc<BatchControl>,
        rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
    ) -> tokio::task::JoinHandle<String> {
        let request = McpCallbackRequest {
            tool_use_id: None,
            ..call_request(declared_payload())
        };
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        })
    }

    /// The specimen of cairn/8426: a Claude session's `run` call whose batch
    /// is still waiting for a machine, bound for the colocated executor or a
    /// remote one. An escalated message answers the call with the batch's
    /// handle at once; the batch is not cancelled and keeps its place in the
    /// queue, its row reads parked until its placement admits it, and once it
    /// runs and settles its result reaches the job as one notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_answers_a_claude_call_whose_batch_is_still_queued() {
        use crate::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use crate::messages::queued::DeliveryUrgency;
        for waiting in [
            "waiting for room on `local`: no announced room fits",
            "waiting for room on `fedora`: its build slots are full",
        ] {
            let orch = env().await;
            as_claude_session(&orch);
            seed_open_run_call(&orch).await;
            let control = BatchControl::new(false);
            control.begin_placement(waiting.to_string());
            control.prepared_for_steering.notify_one();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let call = spawn_claude_call(&orch, &control, rx);
            eventually(Duration::from_secs(3), || held_row(&orch))
                .await
                .expect("past grace the call is held on its socket");

            crate::mcp::handlers::durable_suspend::testing::seed_direct(&orch, "interrupt").await;
            let outcome =
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap();
            assert_eq!(
                outcome,
                NudgeOutcome::Steered {
                    calls: vec!["run".into()],
                    detached: vec![control.handle()],
                    kept: Vec::new(),
                    ended_waits: Vec::new(),
                    set_aside_tasks: Vec::new(),
                },
                "{waiting}"
            );
            let text = tokio::time::timeout(Duration::from_secs(5), call)
                .await
                .expect("the call answers promptly, not when the batch is placed")
                .unwrap();
            assert_eq!(
                envelope_text(&text),
                detached::steered_unplaced_answer_text(
                    &control.handle(),
                    &escalation().from,
                    waiting
                )
            );
            assert_eq!(
                detached_state(&orch, &control.request_id).await.as_deref(),
                Some("parked"),
                "{waiting}: the batch is still queued"
            );
            assert_eq!(control.unplaced().as_deref(), Some(waiting));
            assert_eq!(successor_turns(&orch).await, 0, "nothing resumes the turn");

            assert!(control.begin_settling(), "the batch was not cancelled");
            deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the suite passed").await;
            assert_eq!(tool_results_for_the_call(&orch).await, 0);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_steer_answers_the_next_claude_batch_before_placement() {
        use crate::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use crate::messages::queued::DeliveryUrgency;
        use cairn_common::executor_protocol::ExecutorMessage;

        let orch = env().await;
        as_claude_session(&orch);
        let message =
            crate::mcp::handlers::durable_suspend::testing::seed_direct(&orch, "steer").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let control = BatchControl::new(false);
        let (mut settlement, batch) = real_placement_batch(&orch).await;
        settlement.commit_msg = None;
        let mut placement = test_placement(false);
        placement
            .template
            .request_id
            .clone_from(&control.request_id);
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let live = detached::LiveBatch::claim(&control);
        let batch_task = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let _live = live;
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(100),
                    ms(200),
                    ms(60_000),
                    Some(ms(600_000)),
                );
                let envelope =
                    run_routed_batch(&orch, settlement, placement, batch, &control, deadlines)
                        .await;
                tx.send(BatchAnswer::from_envelope(envelope)).ok().unwrap();
            }
        });
        // Withhold the executor claim until the callback has answered.
        let entry_id = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let ExecutorMessage::Offer { entry_id, .. } = frames.recv().await.unwrap() {
                    break entry_id;
                }
            }
        })
        .await
        .expect("the real batch reaches placement");
        assert!(orch.steerable_calls.of_run("run-1").is_empty());
        seed_open_run_call(&orch).await;
        let call = spawn_claude_call(&orch, &control, rx);

        let reply = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("the earlier message sets aside the call without a second nudge")
            .unwrap();
        let text = envelope_text(&reply);
        let handle = control.handle();
        for phrase in [
            handle.as_str(),
            "keeps its place in the queue",
            "as a notice when the batch settles",
            &message.from,
            "Running it again",
        ] {
            assert!(text.contains(phrase), "{text}");
        }
        assert!(!batch_task.is_finished());
        assert_eq!(run_batch_notices(&orch).await, 0);
        let mut budget = crate::dispatch::ReminderBudget::UNBOUNDED;
        let reminders =
            crate::dispatch::deliver_at_tool_boundary(&orch, "run-1", "job-1", &mut budget);
        assert_eq!(
            reminders
                .iter()
                .filter(|body| body.contains("stop waiting, the plan changed"))
                .count(),
            1,
            "{reminders:?}"
        );
        assert!(!control.stop_placement.is_stopped());
        assert!(!batch_task.is_finished());

        orch.fleet
            .handle_executor_message("exec-a", 1, ExecutorMessage::Claim { entry_id });
        let grant = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let ExecutorMessage::Granted { request, .. } = frames.recv().await.unwrap() {
                    break request;
                }
            }
        })
        .await
        .expect("the same queued batch receives a grant");
        assert_eq!(grant.request_id, control.request_id);
        let output = json!([{
            "header": "true", "body": "the suite passed", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        }]);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            ExecutorMessage::Result {
                request_id: grant.request_id.clone(),
                attempt_id: grant.attempt_id.clone(),
                outcome: CellOutcome::Completed {
                    request_id: grant.request_id,
                    attempt_id: grant.attempt_id,
                    exit_code: Some(0),
                    output: output.to_string(),
                    timed_out: false,
                    metadata: serde_json::from_value(json!({
                        "slotId": "probe", "cellEpoch": 1,
                        "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                    }))
                    .unwrap(),
                    mutation_delta: None,
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            },
        );
        tokio::time::timeout(Duration::from_secs(10), batch_task)
            .await
            .unwrap()
            .unwrap();
        eventually(Duration::from_secs(10), || async {
            (run_batch_notices(&orch).await == 1).then_some(())
        })
        .await
        .expect("the original batch reports once");
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT output FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(stored.contains("the suite passed"), "{stored}");
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(frame, ExecutorMessage::Granted { .. }),
                "{frame:?}"
            );
        }
        assert_eq!(successor_turns(&orch).await, 0);
        assert_eq!(tool_results_for_the_call(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_steer_during_preparation_waits_for_authoritative_host_facts() {
        use crate::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use crate::messages::queued::DeliveryUrgency;
        for may_park in [false, true] {
            let orch = env().await;
            let control = BatchControl::new(false);
            let request = call_request(declared_payload());
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(500),
                ms(200),
                ms(60_000),
                Some(ms(600_000)),
            );
            let (tx, rx) = tokio::sync::oneshot::channel();
            let mut call =
                std::pin::pin!(answer_call(&orch, &request, deadlines, control.clone(), rx));
            tokio::select! {
                biased;
                reply = &mut call => panic!("preparation is blocked: {reply}"),
                () = std::future::ready(()) => {}
            }
            let message =
                crate::mcp::handlers::durable_suspend::testing::seed_direct(&orch, "steer").await;
            assert_eq!(
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
                NudgeOutcome::QueuedForActiveTurn
            );
            control.set_facts(BatchFacts {
                store_lock: None,
                host: true,
                may_park,
                verdict_only: false,
                background: Background::Never,
            });
            let (interrupter, items) = crate::responses::interruption();
            control.set_interrupter(interrupter);
            let record_guard = control.record_gate.lock().await;
            control.prepared_for_steering.notify_one();
            // Poll registration with both signals possible before the answer
            // owner takes either. There is only one receiver to detach.
            tokio::select! {
                biased;
                reply = &mut call => panic!("the first registration poll cannot answer: {reply}"),
                () = std::future::ready(()) => {}
            }
            let steering =
                set_aside_open_calls(&orch, "run-1", &SetAside::Message(message.clone()));
            drop(record_guard);
            if may_park {
                assert_eq!(steering.detached, vec![control.handle()]);
                let reply = tokio::time::timeout(Duration::from_secs(10), call)
                    .await
                    .unwrap();
                assert_eq!(
                    envelope_text(&reply),
                    detached::steered_answer_text(&control.handle(), &message.from)
                );
                assert!(items.fired().is_none());
                assert!(control.begin_settling());
                deliver_and_expect_one_notice(&orch, &control.request_id, tx, "host result").await;
            } else {
                assert_eq!(steering.kept[0].why, UNSTEERED_CAPPED_HOST_BATCH);
                assert!(steering.detached.is_empty());
                assert!(control.steered_by().is_none());
                tx.send(batch_answer("host result")).ok().unwrap();
                assert_eq!(envelope_text(&call.await), "host result");
                assert_eq!(run_batch_notices(&orch).await, 0);
            }
            assert!(orch.steerable_calls.of_run("run-1").is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pending_nonsteering_messages_and_notice_wakes_leave_a_batch_inline() {
        use crate::messages::delivery::nudge_job_for_urgency;
        use crate::messages::queued::{enqueue_async, Delivery};
        let orch = env().await;
        let db = &orch.db.local;
        for urgency in [Delivery::Queue, Delivery::Passive] {
            enqueue_async(db, "job-1", "not a steer", urgency)
                .await
                .unwrap();
        }
        seed_open_run_call(&orch).await;
        let request = call_request(declared_payload());
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(100),
                    ms(200),
                    ms(60_000),
                    Some(ms(600_000)),
                );
                answer_call(&orch, &request, deadlines, control, rx).await
            }
        });
        eventually(Duration::from_secs(5), || held_row(&orch))
            .await
            .expect("the batch remains held on the socket after registration");
        // A wake at this urgency with no steered message behind it must not
        // be mistaken for steering, even with other pending rows.
        nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).unwrap();
        assert!(control.steered_by().is_none());
        assert!(!call.is_finished());
        assert!(tx.send(batch_answer("ordinary answer")).is_ok());
        assert_eq!(envelope_text(&call.await.unwrap()), "ordinary answer");
        assert_eq!(run_batch_notices(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_steer_does_not_take_a_codex_scripts_batch_result() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        crate::mcp::handlers::durable_suspend::testing::seed_direct(&orch, "steer").await;

        let request = McpCallbackRequest {
            payload: declared_payload(),
            tool_use_id: None,
            ..call_request(json!({}))
        };
        assert!(known_own_call(&orch, &request));
        assert!(!request.is_model_facing());
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(100),
                    ms(200),
                    ms(60_000),
                    Some(ms(600_000)),
                );
                answer_call(&orch, &request, deadlines, control, rx).await
            }
        });
        eventually(Duration::from_secs(5), || {
            detached_state(&orch, &control.request_id)
        })
        .await
        .expect("past grace the unparkable call has its durable batch row");
        assert!(control.steered_by().is_none());
        assert!(!call.is_finished());
        assert!(tx.send(batch_answer("the script's real result")).is_ok());
        assert_eq!(
            envelope_text(&call.await.unwrap()),
            "the script's real result"
        );
        assert!(pending_steer_at_open(&orch, "run-1").await.is_some());
        assert_eq!(run_batch_notices(&orch).await, 0);
    }

    /// A `cairn.run` from @cairn/sdk nested in a shell item is not a call its
    /// turn issued: nothing in the transcript records it, so an escalation
    /// leaves it to its script and answers nothing early.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_leaves_a_nested_sdk_call_to_its_script() {
        let orch = env().await;
        as_claude_session(&orch);
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let call = spawn_claude_call(&orch, &control, rx);
        eventually(Duration::from_secs(3), || held_row(&orch)).await;
        // The transcript read retries for a second before it settles on none.
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        assert!(set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation())).is_empty());
        assert!(!call.is_finished(), "the nested call keeps waiting");
        call.abort();
    }

    /// A turn that already parked on a batch still waiting for a machine:
    /// the escalation resumes it, the call's result says the batch has not
    /// started and keeps its place, the batch's new row reads parked until
    /// its own placement admits it, and its settlement reaches the job as a
    /// notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_steers_a_turn_parked_on_a_queued_batch() {
        use crate::mcp::handlers::durable_suspend::{self, testing as parked, Condition, Record};
        use crate::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use crate::messages::queued::DeliveryUrgency;
        let (orch, base, _) = parked::durable_env().await;
        let waiting = "waiting for room on `local`: no announced room fits";
        let control = BatchControl::new(false);
        control.begin_placement(waiting.to_string());
        let _live = detached::LiveBatch::claim(&control);
        let record = Record {
            condition: Condition::RunBatch {
                request_id: control.request_id.clone(),
                commits: false,
                label: Some("cargo test".into()),
                host: false,
                identity: None,
                verdict_only: false,
                settlement: None,
                bound: None,
            },
            deadline: None,
            ..base
        };
        durable_suspend::insert(&orch.db.local, &record)
            .await
            .unwrap();
        parked::register_warm(&orch);
        parked::seed_direct(&orch, "steer").await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["run: cargo test".into()]
            }
        );
        let result = eventually(Duration::from_secs(5), || async {
            orch.db
                .local
                .query_text("SELECT data FROM events WHERE event_type='tool_result'", ())
                .await
                .ok()
                .flatten()
        })
        .await
        .expect("the parked call is answered");
        assert!(
            result.contains("has not started yet")
                && result.contains("keeps its place in the queue"),
            "{result}"
        );
        eventually(Duration::from_secs(5), || async {
            (successor_turns(&orch).await == 1).then_some(())
        })
        .await
        .expect("the turn resumes with the message");
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("parked"),
            "the batch is still queued"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");

        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("parked"),
            "submission alone cannot admit the row it was steered into"
        );
        let persisted = PersistedSettlement::for_test(None, None, None);
        assert!(detached::bind_granted(
            &orch.db.local,
            &control.request_id,
            false,
            &serde_json::to_string(&persisted).unwrap(),
        )
        .await
        .unwrap());
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("running")
        );
        detached::settle_after_park(
            &orch,
            &orch.db.local,
            &control.request_id,
            detached::SUCCEEDED_VERDICT,
            "the suite passed",
        )
        .await;
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        assert_eq!(run_batch_notices(&orch).await, 1);
    }

    /// A host batch with an item allowed past the window (an MCP-tool call)
    /// is set aside like a routed one: its call answers with the handle, its
    /// items are never interrupted (the call has answered, so dropping it
    /// does not abandon them), and its result reaches the job as one notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_steered_message_answers_a_host_batchs_call_early_and_it_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let (interrupter, items) = crate::responses::interruption();
        control.set_interrupter(interrupter);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (outcome, text, took, _) = escalate_to_a_held_call(&orch, &control, rx).await;

        assert!(
            matches!(&outcome, crate::messages::delivery::NudgeOutcome::Steered { detached, kept, .. } if detached == &vec![control.handle()] && kept.is_empty()),
            "{outcome:?}"
        );
        assert_eq!(
            text,
            detached::steered_answer_text(&control.handle(), &escalation().from)
        );
        assert!(took < Duration::from_secs(5), "answered after {took:?}");
        tokio::time::sleep(ms(200)).await;
        assert!(
            items.fired().is_none(),
            "the host batch's items keep running after its call answered"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the review finished").await;
    }

    /// A host batch of only items capped at the window (decide, embed, REPL)
    /// keeps its call, and the sender is told which call holds the message,
    /// why, and for how long.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_steered_message_keeps_a_capped_host_batchs_call_and_says_why() {
        let orch = env().await;
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: false,
            verdict_only: false,
            background: Background::Never,
        });
        orch.steerable_calls
            .open("run-1", None, Some("classify".into()), &control);

        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
        assert!(steering.detached.is_empty());
        assert_eq!(
            steering.kept,
            vec![crate::messages::delivery::UnsteeredCall {
                label: "classify".into(),
                why: UNSTEERED_CAPPED_HOST_BATCH.into(),
                queued: false,
                since_ms: control.arrived_ms,
            }]
        );
        let said = steering.kept[0].describe(control.arrived_ms + 65_000);
        assert!(
            said.starts_with("a `run` call (`classify`) whose batch has been running for 1m 5s"),
            "{said}"
        );
        assert!(
            control.steered_by().is_none(),
            "nothing asked the call to answer"
        );
    }

    /// An inline wait in the registry ends for a steered message: a `waitFor`
    /// is reported by its label and a task wait by its tasks' addresses, and
    /// one that has closed is not reached.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_steered_message_ends_the_inline_waits_open_in_its_run() {
        let orch = env().await;
        let wait = orch.steerable_calls.open_wait(
            "run-1",
            None,
            InlineWaitKind::WaitFor {
                label: "waitFor: duration".into(),
            },
        );
        let tasks = orch.steerable_calls.open_wait(
            "run-1",
            None,
            InlineWaitKind::Tasks {
                addresses: vec!["cairn://p/prj/1/1/builder/task/probe".into()],
            },
        );
        let other_run = orch.steerable_calls.open_wait(
            "run-2",
            None,
            InlineWaitKind::WaitFor {
                label: "waitFor: duration".into(),
            },
        );

        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
        assert_eq!(steering.ended_waits, vec!["waitFor: duration".to_string()]);
        assert_eq!(
            steering.set_aside_tasks,
            vec!["cairn://p/prj/1/1/builder/task/probe".to_string()]
        );
        for open in [&wait, &tasks] {
            let cause = tokio::time::timeout(Duration::from_secs(1), open.steered(&orch, true))
                .await
                .expect("the wait is told at once");
            let SetAside::Message(message) = cause else {
                panic!("the wait was set aside for the message");
            };
            assert_eq!(message.message_id, "msg-1");
        }
        assert!(
            tokio::time::timeout(ms(100), other_run.steered(&orch, true))
                .await
                .is_err(),
            "another run's wait is not reached"
        );
        drop((wait, tasks));
        assert!(
            set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation())).is_empty(),
            "a closed wait is no longer open to steer"
        );
    }
}

#[cfg(test)]
mod delta_restriction_tests {
    use super::delta_paths_outside;

    /// What a regeneration may publish is what its rule's globs admit; every
    /// other path its delta changes is named, additions and deletions alike.
    #[test]
    fn a_delta_names_every_changed_path_its_restriction_refuses() {
        let repo = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(repo.path())
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        let write = |path: &str, text: &str| {
            let path = repo.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "tests@cairn.local"]);
        git(&["config", "user.name", "Cairn tests"]);
        write("gen/out", "old\n");
        write("src/a", "a\n");
        write("src/gone", "gone\n");
        git(&["add", "-A"]);
        git(&["commit", "-qm", "base"]);
        let base = git(&["rev-parse", "HEAD"]);
        write("gen/out", "new\n");
        write("gen/added", "added\n");
        write("src/a", "a changed\n");
        std::fs::remove_file(repo.path().join("src/gone")).unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-qm", "regenerated"]);
        let delta = crate::fleet::MutationDelta {
            base_commit: base,
            delta_commit: git(&["rev-parse", "HEAD"]),
            upload_receipt: None,
        };
        let admits = |path: &str| path.starts_with("gen/");
        assert_eq!(
            delta_paths_outside(repo.path(), &delta, &admits).unwrap(),
            ["src/a", "src/gone"]
        );
        let everything = |_: &str| true;
        assert!(delta_paths_outside(repo.path(), &delta, &everything)
            .unwrap()
            .is_empty());
    }
}
