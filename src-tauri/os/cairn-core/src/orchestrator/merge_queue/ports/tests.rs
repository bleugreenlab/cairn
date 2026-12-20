use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::sync::watch;

use super::*;
use crate::config::project_settings::MergeQueueLaneRole;
use crate::execution::checks::requests::MergeQueueLaneStatus;
use crate::orchestrator::lifecycle::review_push_testing::{test_db, test_orchestrator};
use crate::orchestrator::merge_queue::scope::LaneProof;

fn lane(suite: &str, selection: Option<MergeQueueSelection>, platform: Option<&str>) -> ScopedLane {
    ScopedLane {
        suite: suite.into(),
        role: MergeQueueLaneRole::Heavy,
        selection,
        platform: platform.map(str::to_string),
    }
}

#[test]
fn sealed_lanes_carry_selection_and_platform_exactly() {
    let scope = CandidateScope {
        protected_risk: false,
        pool: Some(Pool::H),
        all_scope_barrier: false,
        lanes: vec![
            lane("rust-lint", Some(MergeQueueSelection::Full), None),
            lane("rust-tests", None, None),
            lane("rust-tests", None, Some("windows")),
        ],
        identifier_rules: Default::default(),
        proof: LaneProof::Proven,
    };
    let sealed = sealed_lanes(&scope);
    let shape: Vec<_> = sealed
        .iter()
        .map(|lane| {
            (
                lane.lane_key.as_str(),
                lane.suite.as_str(),
                lane.selection,
                lane.executor
                    .as_ref()
                    .and_then(|selector| selector.os.clone()),
                lane.executor
                    .as_ref()
                    .is_some_and(|selector| selector.name.is_none()),
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            (
                "rust-lint",
                "rust-lint",
                RequestedSelection::Full,
                None,
                false
            ),
            (
                "rust-tests",
                "rust-tests",
                RequestedSelection::Related,
                None,
                false
            ),
            (
                "rust-tests@windows",
                "rust-tests",
                RequestedSelection::Related,
                Some("windows".to_string()),
                true
            ),
        ]
    );
    assert_eq!(isolation(Pool::H), MergeQueueIsolation::Batch);
    assert_eq!(isolation(Pool::M), MergeQueueIsolation::Shared);
}

struct Execution;

impl MergeQueueExecution for Execution {
    fn pool_ready<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: MergeQueueIsolation,
        _: &'a [SealedLane],
    ) -> BoxFuture<'a, Result<crate::execution::checks::requests::MergeQueueReadiness, String>>
    {
        Box::pin(async { Ok(crate::execution::checks::requests::MergeQueueReadiness::Ready) })
    }

    fn submit<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: MergeQueueBatchSubmission,
    ) -> BoxFuture<'a, Result<BTreeMap<String, String>, String>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }

    fn drain<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async { Ok(true) })
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, MergeQueueLaneStatus>, String>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }

    fn room_changes(&self, _: &Orchestrator) -> watch::Receiver<u64> {
        watch::channel(0).1
    }

    fn request_exact_base<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: &'a SealedLane,
    ) -> BoxFuture<'a, Result<ExactBaseFiling, String>> {
        Box::pin(async { Ok(ExactBaseFiling::Filed("request".into())) })
    }
}

struct Promotion {
    backstop: bool,
}

impl MergeQueuePromotion for Promotion {
    fn promote<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: TargetReceipt,
    ) -> BoxFuture<'a, Result<PromotionDisposition, PromotionError>> {
        Box::pin(async { Err(PromotionError::ObservationNotFound) })
    }

    fn exact_base_evidence<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<ExactBaseEvidence, String>> {
        Box::pin(async { Ok(ExactBaseEvidence::Absent) })
    }

    fn backstop_wired(&self, _: &Orchestrator) -> bool {
        self.backstop
    }
}

struct Risk;

impl MergeQueueRisk for Risk {
    fn evaluate_check_in<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: CheckInRiskKey,
        _: CheckInEvalMeta,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn attach_outcome<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: VerifiedOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

struct Sink;

impl MergeQueueOutcomeSink for Sink {
    fn on_queue_outcome<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: QueueOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

struct Regeneration;

impl MergeQueueRegeneration for Regeneration {
    fn regenerator(
        &self,
        _: &Orchestrator,
        _: &str,
    ) -> Result<Box<dyn CandidateRegenerator + Send>, String> {
        Err("not in this test".into())
    }
}

#[tokio::test]
async fn capabilities_name_every_missing_port_and_pass_only_when_all_are_wired() {
    let orch = test_orchestrator(test_db().await);
    let mut settings = MergeQueueSettings::default();
    assert_eq!(
        capabilities(&orch, &settings),
        Err(vec![
            MissingPort::NotEnabled,
            MissingPort::Execution,
            MissingPort::Promotion,
            MissingPort::Backstop,
            MissingPort::Risk,
            MissingPort::OutcomeSink,
            MissingPort::Regeneration,
        ])
    );
    settings.enabled = true;
    orch.set_merge_queue_execution(Arc::new(Execution)).ok();
    orch.set_merge_queue_promotion(Arc::new(Promotion { backstop: false }))
        .ok();
    orch.set_merge_queue_risk(Arc::new(Risk)).ok();
    orch.set_merge_queue_outcome_sink(Arc::new(Sink)).ok();
    orch.set_merge_queue_regeneration(Arc::new(Regeneration))
        .ok();
    assert_eq!(
        capabilities(&orch, &settings),
        Err(vec![MissingPort::NoticeThread, MissingPort::Backstop])
    );
    settings.notice_thread = Some("cairn://p/cairn/devops".into());
    assert_eq!(
        capabilities(&orch, &settings),
        Err(vec![MissingPort::Backstop])
    );

    let wired = test_orchestrator(test_db().await);
    wired.set_merge_queue_execution(Arc::new(Execution)).ok();
    wired
        .set_merge_queue_promotion(Arc::new(Promotion { backstop: true }))
        .ok();
    wired.set_merge_queue_risk(Arc::new(Risk)).ok();
    wired.set_merge_queue_outcome_sink(Arc::new(Sink)).ok();
    wired
        .set_merge_queue_regeneration(Arc::new(Regeneration))
        .ok();
    assert_eq!(capabilities(&wired, &settings), Ok(()));
    for missing in [MissingPort::Backstop, MissingPort::OutcomeSink] {
        assert!(!missing.to_string().is_empty());
    }
}
