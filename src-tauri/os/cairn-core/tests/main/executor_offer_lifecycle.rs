use crate::common;

use cairn_common::executor_protocol::{
    DeclineReason, ExecutorMessage, OfferSummary, RepositoryLocator, ResourceReservation,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_exec::{ExecutorRuntime, Fleet as ExecutorPool};

fn offer(request_id: &str, project_id: &str) -> OfferSummary {
    OfferSummary {
        shared_memory_grant_id: None,
        affinity_key: None,
        headroom: None,
        request_id: request_id.into(),
        attempt_id: "attempt".into(),
        project_id: project_id.into(),
        repository: RepositoryLocator::ScratchOnly {
            owner_id: project_id.into(),
        },
        base_commit: "base".into(),
        reservation: ResourceReservation {
            memory_bytes: 64,
            ..ResourceReservation::default()
        },
        admission_kind: CellAdmissionKind::Command,
        interactive: false,
        priority: CellPriority::ReviewCheck,
        waiting_since_unix_ms: 0,
        wait_horizon_unix_ms: common::unix_time_ms() + 60_000,
        predicted_cost_ms: None,
        execution_residency: None,
        command_class: Default::default(),
    }
}

fn answer(pool: &ExecutorPool, entry_id: &str, summary: &OfferSummary) -> ExecutorMessage {
    pool.answer_offer(entry_id.into(), summary).answer
}

fn pool() -> (tempfile::TempDir, ExecutorPool) {
    let temp = tempfile::tempdir().unwrap();
    let pool = ExecutorPool::new(ExecutorRuntime::new(temp.path().join("home")));
    (temp, pool)
}

#[test]
fn a_decline_leaves_no_identity_bound_and_the_reoffer_claims_after_capacity_returns() {
    let (_temp, pool) = pool();
    let occupying = offer("first", "project");
    assert!(matches!(
        answer(&pool, "entry-1", &occupying),
        ExecutorMessage::Claim { .. }
    ));
    let contended = offer("second", "project");
    match answer(&pool, "entry-2", &contended) {
        ExecutorMessage::Decline { reason, .. } => {
            assert_eq!(reason, DeclineReason::ProjectProvisioning)
        }
        other => panic!("expected a project-provisioning decline, got {other:?}"),
    }
    assert!(
        pool.bind_request_identity("second"),
        "a decline must not leave the request identity bound"
    );
    pool.release_request_identity("second");
    common::forget_lost_claim(&pool, "entry-1");
    assert!(
        matches!(
            answer(&pool, "entry-2b", &contended),
            ExecutorMessage::Claim { .. }
        ),
        "the reoffer after capacity returned must claim"
    );
}

#[test]
fn a_lost_claim_releases_its_identity_and_the_reoffer_claims() {
    let (_temp, pool) = pool();
    let summary = offer("request", "project");
    assert!(matches!(
        answer(&pool, "entry-1", &summary),
        ExecutorMessage::Claim { .. }
    ));
    common::forget_lost_claim(&pool, "entry-1");
    assert!(
        matches!(
            answer(&pool, "entry-2", &summary),
            ExecutorMessage::Claim { .. }
        ),
        "a request whose earlier claim was lost must be claimable again"
    );
}

#[test]
fn a_duplicate_identity_declines_for_constraint_and_keeps_the_live_binding() {
    let (_temp, pool) = pool();
    assert!(pool.bind_request_identity("held"));
    let summary = offer("held", "project");
    match answer(&pool, "entry-1", &summary) {
        ExecutorMessage::Decline { reason, .. } => assert_eq!(reason, DeclineReason::Constraint),
        other => panic!("expected a constraint decline, got {other:?}"),
    }
    assert!(
        !pool.bind_request_identity("held"),
        "the live binding must survive the duplicate's decline"
    );
    assert!(matches!(
        answer(&pool, "entry-2", &offer("other", "project")),
        ExecutorMessage::Claim { .. }
    ));
}
