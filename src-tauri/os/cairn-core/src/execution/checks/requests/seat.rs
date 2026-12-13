use super::{CheckRequestRow, ManualCheckRevision};
use crate::config::project_settings::CheckWhen;
use crate::execution::checks_status::{self, NodeCheckState, NodeCheckStatus};
use crate::fleet::seat::CheckSeat;
use crate::mcp::handlers::branch::RevisionAuthority;
use crate::orchestrator::Orchestrator;
use crate::pr_data::actions::resolution::{classify_lane, NoVerdict, LANE_SNAPSHOT_BOUND};
use crate::storage::RowExt;

pub(super) struct RequestedSeat {
    pub seat: CheckSeat,
    pub reason: SeatReason,
}

impl RequestedSeat {
    pub(super) fn seat_code(&self) -> &'static str {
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
        pub(super) enum SeatReason { $($variant),+ }

        impl SeatReason {
            pub(super) fn code(self) -> &'static str {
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
    NotABranchReviewSuite => ("not-a-branch-review-suite", "the suite is not declared for write or review"),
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

/// Whether a paced turn filed this request (`check_requests.paced_origin`,
/// decided at filing and cleared when ordinary demand joins it). A read that
/// fails answers paced.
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

/// Only a gap on a reviewable, open PR's head earns the ordinary seat, and
/// only for a request no paced turn filed: that requester's provenance is
/// the row's own, persisted at filing, so it holds on every re-drive and
/// whatever head the request targets. Otherwise this classifies the target
/// head, not the filing actor.
pub(super) async fn requested_seat(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    revision: &ManualCheckRevision,
    redrive: bool,
) -> RequestedSeat {
    if paced_requester(orch, row).await {
        return RequestedSeat {
            seat: CheckSeat::Deferred,
            reason: SeatReason::PacedRequester,
        };
    }
    let reason = bounded_reason(LANE_SNAPSHOT_BOUND, async {
        if let Some(job_id) = target_job(row, revision) {
            return reason_at_head(orch, row, job_id, None).await;
        }
        // A re-drive keeps its captured commit even if the branch moved.
        // Recover its original head authority only to decide the seat, and
        // only while the captured commit is still the target's logical head.
        if let (true, ManualCheckRevision::Captured(capture), Some(subject)) =
            (redrive, revision, row.subject_job_id.as_deref())
        {
            let original = match row.revision_spec.as_deref() {
                Some(spec) if spec.starts_with("cairn://") => {
                    super::super::classify_manual_check_revision(orch, subject, spec)
                        .await
                        .ok()
                }
                None if super::owns_managed_branch(orch, subject).await == Ok(true) => {
                    Some(ManualCheckRevision::OwnHead)
                }
                _ => None,
            };
            if let Some(job_id) = original.as_ref().and_then(|rev| target_job(row, rev)) {
                return reason_at_head(orch, row, job_id, Some(&capture.commit_id)).await;
            }
        }
        SeatReason::NotANodeHead
    })
    .await;
    let seat = if reason.promotes() {
        CheckSeat::Ordinary
    } else {
        CheckSeat::Deferred
    };
    RequestedSeat { seat, reason }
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
    pinned_head: Option<&str>,
) -> SeatReason {
    use SeatReason::*;
    let Ok(db) = crate::execution::routing::owning_db_for_job(&orch.db, job_id).await else {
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
    if pinned_head.is_some_and(|commit| commit != head) {
        return NotANodeHead;
    }
    let Some((checks, applicable)) =
        checks_status::declared_and_applicable_at(orch, &db, job_id, &coords, &head).await
    else {
        return ProjectionUnreadable;
    };
    if !matches!(
        checks.get(&row.suite).map(|check| check.when),
        Some(CheckWhen::Write | CheckWhen::Review)
    ) {
        return NotABranchReviewSuite;
    }
    if applicable.is_some_and(|names| !names.contains(&row.suite)) {
        return NotApplicable;
    }
    let Some(status) = checks_status::node_check_statuses_at_head(orch, job_id, &head)
        .await
        .and_then(|lanes| lanes.into_iter().find(|lane| lane.name == row.suite))
    else {
        return ProjectionUnreadable;
    };
    lane_reason(status, row.request_id.as_deref())
}

pub(super) fn lane_reason(mut status: NodeCheckStatus, own_request: Option<&str>) -> SeatReason {
    use SeatReason::*;
    // Suppress a request id only if the wave and this row share that fleet
    // id. Independent review or write board progress still counts.
    if own_request.is_some() && status.request_id.as_deref() == own_request {
        status.request_id = None;
    }
    if status.state == NodeCheckState::NotApplicable {
        return NotApplicable;
    }
    match classify_lane(&status, false) {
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
    use crate::execution::checks_status::{test_status, LaneProgress};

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
            crate::execution::checks::CheckFailureKind::BaseCompileHeld
                .as_str()
                .into(),
        );
        assert_eq!(lane_reason(held, None), VerdictOnHead);
    }
}
