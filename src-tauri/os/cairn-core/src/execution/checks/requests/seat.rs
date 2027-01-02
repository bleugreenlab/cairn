use super::{CheckRequestRow, ManualCheckRevision};
use crate::config::project_settings::{BatchCadenceContext, BranchCadence, CheckWhen};
use crate::execution::checks::batch_context::batch_cadence_context;
use crate::execution::checks::handoff::{BATCH, HANDOFF};
use crate::execution::checks_status::{self};
use crate::execution::lane_classification::classify_lane;
use crate::orchestrator::Orchestrator;
use cairn_checks::contract::{ExactRevisionKind, RevisionAuthority};
use cairn_checks::lane_snapshot::{NoVerdict, LANE_SNAPSHOT_BOUND};
use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
use cairn_core_base::storage::RowExt;
use cairn_fleet::seat::CheckSeat;

#[doc(hidden)]
pub struct RequestedSeat {
    pub seat: CheckSeat,
    pub reason: SeatReason,
}

impl RequestedSeat {
    fn of(reason: SeatReason) -> Self {
        let seat = if reason.promotes() {
            CheckSeat::Ordinary
        } else {
            CheckSeat::Deferred
        };
        Self { seat, reason }
    }

    pub(crate) fn seat_code(&self) -> &'static str {
        if self.reason.promotes() {
            "ordinary"
        } else {
            "deferred"
        }
    }
}

macro_rules! seat_reasons {
    ($($variant:ident => ($code:literal, $description:literal)),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[doc(hidden)]
        pub enum SeatReason { $($variant),+ }

        impl SeatReason {
            pub(crate) fn code(self) -> &'static str {
                match self { $(Self::$variant => $code),+ }
            }

            pub(super) fn explain(code: &str) -> Option<&'static str> {
                match code {
                    $($code => Some($description),)+
                    _ => None,
                }
            }
        }
    };
}

seat_reasons! {
    PacedRequester => ("paced-requester", "a turn running above the queue's seats on a paced grant filed it"),
    MissingVerdictOnHandedOffHead => ("missing-verdict-on-handed-off-head", "the handed-off head is missing a verdict"),
    NotANodeHead => ("not-a-node-head", "the revision does not name a node's head"),
    NodeNotHandedOff => ("node-not-handed-off", "the node has not handed off a pull request"),
    NodeResolved => ("node-resolved", "the node's issue is resolved"),
    NotABranchReviewSuite => ("not-a-branch-review-suite", "the suite is not declared for write, review or handoff, nor a batch suite this pull request runs, nor a main suite bound to one operating system"),
    NotApplicable => ("not-applicable", "the suite does not apply to the change"),
    VerdictOnHead => ("verdict-on-head", "the head already has a verdict or main owns the result"),
    AnswerInFlight => ("answer-in-flight", "an answer is already queued or running"),
    CannotRunHere => ("cannot-run-here", "the suite is unsupported here"),
    ProjectionUnreadable => ("projection-unreadable", "the head's check status could not be read"),
}

impl SeatReason {
    fn promotes(self) -> bool {
        self == Self::MissingVerdictOnHandedOffHead
    }
}

fn target_job<'a>(row: &'a CheckRequestRow, revision: &'a ManualCheckRevision) -> Option<&'a str> {
    match revision {
        ManualCheckRevision::OwnHead => row.subject_job_id.as_deref(),
        ManualCheckRevision::Managed(revision) => match &revision.authority {
            RevisionAuthority::Managed { owner_job_id, .. } => owner_job_id.as_deref(),
            RevisionAuthority::Exact { .. } => None,
        },
        ManualCheckRevision::OwnHeadLiteral | ManualCheckRevision::Captured(_) => None,
    }
}

fn names_exact_commit(filed: &ManualCheckRevision, judged: &ManualCheckRevision) -> bool {
    let (ManualCheckRevision::Captured(filed), ManualCheckRevision::Captured(judged)) =
        (filed, judged)
    else {
        return false;
    };
    let RevisionAuthority::Exact {
        rev,
        kind: ExactRevisionKind::Commit,
    } = &filed.revision.authority
    else {
        return false;
    };
    judged
        .commit_id
        .get(..rev.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(rev))
}

async fn paced_requester(orch: &Orchestrator, row: &CheckRequestRow) -> bool {
    let Ok(db) = super::request_db(orch, &row.project_id).await else {
        return true;
    };
    db.query_opt_i64(
        "SELECT paced_origin FROM check_requests WHERE id = ?1",
        (row.id.clone(),),
    )
    .await
    .map_or(true, |paced| paced.unwrap_or(0) != 0)
}

#[doc(hidden)]
pub struct SeatJudge {
    row: CheckRequestRow,
    target: JudgeTarget,
}

enum JudgeTarget {
    Decided(SeatReason),
    Job(String),
    NamedByCommit(String),
}

#[doc(hidden)]
pub async fn judge_for(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    revision: &ManualCheckRevision,
    redrive: bool,
) -> SeatJudge {
    let target = if paced_requester(orch, row).await {
        JudgeTarget::Decided(SeatReason::PacedRequester)
    } else {
        tokio::time::timeout(LANE_SNAPSHOT_BOUND, target(orch, row, revision, redrive))
            .await
            .unwrap_or(JudgeTarget::Decided(SeatReason::ProjectionUnreadable))
    };
    SeatJudge {
        row: row.clone(),
        target,
    }
}

async fn target(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    revision: &ManualCheckRevision,
    redrive: bool,
) -> JudgeTarget {
    if let Some(job_id) = target_job(row, revision) {
        return JudgeTarget::Job(job_id.to_string());
    }
    let Some(subject) = row.subject_job_id.as_deref() else {
        return JudgeTarget::Decided(SeatReason::NotANodeHead);
    };
    let recovered;
    let filed = match (redrive, revision) {
        (true, ManualCheckRevision::Captured(_)) => {
            recovered = match row.revision_spec.as_deref() {
                Some(spec) => super::super::classify_manual_check_revision(orch, subject, spec)
                    .await
                    .ok(),
                None if super::owns_managed_branch(orch, subject).await == Ok(true) => {
                    Some(ManualCheckRevision::OwnHead)
                }
                None => None,
            };
            let Some(filed) = recovered.as_ref() else {
                return JudgeTarget::Decided(SeatReason::NotANodeHead);
            };
            if let Some(job_id) = target_job(row, filed) {
                return JudgeTarget::Job(job_id.to_string());
            }
            filed
        }
        _ => revision,
    };
    if names_exact_commit(filed, revision) {
        if super::owns_managed_branch(orch, subject).await == Ok(true) {
            return JudgeTarget::Job(subject.to_string());
        }
        if let ManualCheckRevision::Captured(captured) = revision {
            return JudgeTarget::NamedByCommit(captured.commit_id.clone());
        }
    }
    JudgeTarget::Decided(SeatReason::NotANodeHead)
}

async fn open_pull_request_at(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    commit: &str,
) -> Option<String> {
    super::request_db(orch, &row.project_id)
        .await
        .ok()?
        .query_opt_text(
            "SELECT job_id FROM merge_requests
              WHERE project_id=?1 AND status='open' AND head_sha=?2
              ORDER BY opened_at, id LIMIT 1",
            (row.project_id.clone(), commit.to_string()),
        )
        .await
        .ok()
        .flatten()
}

async fn another_request_answers(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    commit: &str,
) -> Result<bool, String> {
    // WHY: Between waiting requests only the earlier counts, or each would defer to the other;
    // one still waiting in the deferred seat is no answer to wait for. A handoff or batch lane
    // never defers, so it counts whenever it was filed.
    super::request_db(orch, &row.project_id)
        .await?
        .query_opt_i64(
            format!(
                "SELECT 1 FROM check_requests
                  WHERE project_id=?1 AND suite=?2 AND commit_sha=?3 AND number<>?4
                    AND state IN {} AND cancel_requested_by IS NULL
                    AND (state IN ('granted','running')
                         OR ((number<?4 OR cadence IN (?5,?6))
                             AND COALESCE(seat,'')<>'deferred'))
                  LIMIT 1",
                super::OPEN_STATES
            ),
            cairn_db::turso::params![
                row.project_id.as_str(),
                row.suite.as_str(),
                commit,
                i64::try_from(row.number).unwrap_or(i64::MAX),
                HANDOFF,
                BATCH
            ],
        )
        .await
        .map(|found| found.is_some())
        .map_err(|error| error.to_string())
}

impl SeatJudge {
    #[doc(hidden)]
    pub async fn decide(&self, orch: &Orchestrator, judged_commit: &str) -> RequestedSeat {
        let reason = match &self.target {
            JudgeTarget::Decided(reason) => *reason,
            JudgeTarget::Job(job_id) => {
                bounded_reason(
                    LANE_SNAPSHOT_BOUND,
                    reason_at_head(orch, &self.row, job_id, judged_commit, false),
                )
                .await
            }
            JudgeTarget::NamedByCommit(commit) => {
                bounded_reason(LANE_SNAPSHOT_BOUND, async {
                    match open_pull_request_at(orch, &self.row, commit).await {
                        Some(job_id) => {
                            reason_at_head(orch, &self.row, &job_id, judged_commit, true).await
                        }
                        None => SeatReason::NotANodeHead,
                    }
                })
                .await
            }
        };
        RequestedSeat::of(reason)
    }
}

async fn bounded_reason(
    bound: std::time::Duration,
    reason: impl std::future::Future<Output = SeatReason>,
) -> SeatReason {
    tokio::time::timeout(bound, reason)
        .await
        .unwrap_or(SeatReason::ProjectionUnreadable)
}

async fn reason_at_head(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    job_id: &str,
    judged_commit: &str,
    os_bound_only: bool,
) -> SeatReason {
    use SeatReason::*;
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return ProjectionUnreadable;
    };
    match crate::orchestrator::lifecycle::job_has_handed_off(&db, job_id).await {
        Ok(true) => {}
        Ok(false) => return NodeNotHandedOff,
        Err(_) => return ProjectionUnreadable,
    }
    let status = db
        .query_opt(
            "SELECT i.status FROM jobs j JOIN issues i ON i.id=j.issue_id WHERE j.id=?1",
            (job_id.to_string(),),
            |r| r.text(0),
        )
        .await;
    match status {
        Ok(Some(status)) if matches!(status.as_str(), "merged" | "closed" | "done") => {
            return NodeResolved;
        }
        Ok(Some(_)) => {}
        Ok(None) | Err(_) => return ProjectionUnreadable,
    }
    let Ok(Some(coords)) = crate::execution::checks_turn_end::resolve_job_coords(&db, job_id).await
    else {
        return ProjectionUnreadable;
    };
    let Ok(head) = crate::execution::cache::resolve_job_logical_head(orch, job_id).await else {
        return ProjectionUnreadable;
    };
    if judged_commit != head {
        return NotANodeHead;
    }
    let Some((checks, applicable)) =
        checks_status::declared_and_applicable_at(orch, &db, job_id, &coords, &head).await
    else {
        return ProjectionUnreadable;
    };
    let Some(check) = checks.get(&row.suite) else {
        return NotABranchReviewSuite;
    };
    let context = match check.when {
        CheckWhen::Batch => batch_cadence_context(orch, job_id).await,
        _ => BatchCadenceContext::default(),
    };
    let os_bound_main =
        check.when == CheckWhen::Main && check.executor.as_ref().is_some_and(|on| on.os.is_some());
    let answered_by_request = match check.when.on_branch(context) {
        BranchCadence::Write | BranchCadence::Review => false,
        BranchCadence::Handoff | BranchCadence::Batch => true,
        BranchCadence::OnRequest if os_bound_main => true,
        BranchCadence::OnRequest => return NotABranchReviewSuite,
    };
    if os_bound_only && !os_bound_main {
        return NotANodeHead;
    }
    if applicable.is_some_and(|names| !names.contains(&row.suite)) {
        return NotApplicable;
    }
    let Some(mut status) = checks_status::node_check_statuses_at_head(orch, job_id, &head)
        .await
        .and_then(|lanes| lanes.into_iter().find(|lane| lane.name == row.suite))
    else {
        return ProjectionUnreadable;
    };
    if answered_by_request && status.state == NodeCheckState::NotApplicable {
        // WHY: A node's own status can call an unanswered main, handoff or batch lane not
        // applicable, and the diff was already found to apply above.
        status.state = NodeCheckState::Pending;
    }
    let reason = lane_reason(status, row.request_id.as_deref());
    if answered_by_request && reason == MissingVerdictOnHandedOffHead {
        // WHY: A node's own status does not show every request in flight for these suites.
        return match another_request_answers(orch, row, &head).await {
            Ok(false) => reason,
            Ok(true) => AnswerInFlight,
            Err(_) => ProjectionUnreadable,
        };
    }
    reason
}

pub(super) fn lane_reason(mut status: NodeCheckStatus, own_request: Option<&str>) -> SeatReason {
    use SeatReason::*;
    if own_request.is_some() && status.request_id.as_deref() == own_request {
        status.request_id = None;
    }
    if status.state == NodeCheckState::NotApplicable {
        return NotApplicable;
    }
    match classify_lane(&status, false, &Default::default()) {
        (_, Some(_)) | (None, _) => VerdictOnHead,
        (Some(NoVerdict::NeverRan | NoVerdict::Ended { .. }), None) => {
            MissingVerdictOnHandedOffHead
        }
        (Some(NoVerdict::Queued | NoVerdict::Running), None) => AnswerInFlight,
        (Some(NoVerdict::Unsupported { .. }), None) => CannotRunHere,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::checks_status::LaneProgress;
    use cairn_checks::status::lane::test_status;

    #[tokio::test]
    async fn an_expired_projection_is_unreadable() {
        assert_eq!(
            bounded_reason(std::time::Duration::ZERO, std::future::pending()).await,
            SeatReason::ProjectionUnreadable
        );
    }

    #[test]
    fn classifies_verdicts_in_flight_answers_and_our_own_old_request_id() {
        use NodeCheckState::*;
        use SeatReason::{
            AnswerInFlight, CannotRunHere, MissingVerdictOnHandedOffHead, VerdictOnHead,
        };

        for (state, fleet_id, own, expected) in [
            (Pending, None, None, MissingVerdictOnHandedOffHead),
            (Unverified, None, None, MissingVerdictOnHandedOffHead),
            (
                Pending,
                Some("mine"),
                Some("mine"),
                MissingVerdictOnHandedOffHead,
            ),
            (Pending, Some("other"), Some("mine"), AnswerInFlight),
            (Running, None, None, AnswerInFlight),
            (Passed, Some("mine"), Some("mine"), VerdictOnHead),
            (Failed, None, None, VerdictOnHead),
            (Unsupported, None, None, CannotRunHere),
            (NotApplicable, None, None, SeatReason::NotApplicable),
        ] {
            let mut status = test_status("rust-lint", "advisory", "review", state);
            status.request_id = fleet_id.map(str::to_string);
            assert_eq!(lane_reason(status, own), expected, "{state:?}");
        }
        let mut status = test_status("rust-lint", "advisory", "review", Pending);
        status.request_id = Some("mine".into());
        status.progress = Some(LaneProgress::Queued { behind: None });
        assert_eq!(lane_reason(status, Some("mine")), AnswerInFlight);

        let mut held = test_status("rust-lint", "advisory", "review", Unverified);
        held.failure_kind = Some(
            cairn_checks::failure::CheckFailureKind::BaseCompileHeld
                .as_str()
                .into(),
        );
        assert_eq!(lane_reason(held, None), VerdictOnHead);
    }
}
