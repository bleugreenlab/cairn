use cairn_common::executor_protocol::ObjectTransferCoordinate;
use cairn_core::runs::batches::adopted::*;
use cairn_core::runs::batches::{detached, PersistedSettlement};
use cairn_core::runs::publication::testing::identity_request;
use cairn_db::turso::params;

fn granted(request_id: &str) -> (detached::DetachedBatch, ObjectTransferCoordinate) {
    let mut request = identity_request("p", "repository");
    request.request_id = request_id.into();
    let coordinate = ObjectTransferCoordinate {
        repository: request.repository.identity(),
        request_id: request_id.into(),
        attempt_id: "granted".into(),
        executor_id: "exec-a".into(),
        connection_generation: 1,
    };
    let mut settlement = PersistedSettlement::for_test(Some("the batch"), Some(request), None);
    settlement.grant_for_test(Some(("granted", "exec-a", "base")));
    let batch = detached::DetachedBatch {
        commits: true,
        lost_evidence: None,
        settlement: Some(settlement),
        ..detached::testing::running(request_id)
    };
    (batch, coordinate)
}

#[tokio::test]
async fn only_the_live_granted_attempt_uploads_after_a_restart() {
    let orch = detached::testing::orch_with_job().await;
    crate::unit_defaults(&orch);
    let (batch, coordinate) = granted("row");
    let refusal = |batch: &detached::DetachedBatch, coordinate: &_, base: &str| {
        grant_refusal(&orch, batch, coordinate, base, true)
    };
    assert_eq!(refusal(&batch, &coordinate, "base"), None);
    assert!(refusal(&batch, &coordinate, "other").is_some());

    let mut superseded = coordinate.clone();
    superseded.attempt_id = "earlier".into();
    assert!(refusal(&batch, &superseded, "base")
        .unwrap()
        .contains("attempt granted"));
    let mut elsewhere = coordinate.clone();
    elsewhere.executor_id = "exec-b".into();
    assert!(refusal(&batch, &elsewhere, "base").is_some());
    let mut foreign = coordinate.clone();
    foreign.repository.repository_id = "other".into();
    assert!(refusal(&batch, &foreign, "base").is_some());

    for state in [
        detached::DetachedState::Parked,
        detached::DetachedState::Settled,
        detached::DetachedState::Lost,
    ] {
        let mut ended = batch.clone();
        ended.state = state;
        assert!(refusal(&ended, &coordinate, "base").is_some());
    }
    let mut published = batch.clone();
    published.published_ms = Some(1);
    assert!(refusal(&published, &coordinate, "base").is_some());
    let mut commitless = batch.clone();
    commitless.commits = false;
    assert!(refusal(&commitless, &coordinate, "base").is_some());
    assert_eq!(
        grant_refusal(&orch, &commitless, &coordinate, "base", false),
        None
    );
    let mut ungranted = batch.clone();
    ungranted.settlement.as_mut().unwrap().grant_for_test(None);
    assert!(refusal(&ungranted, &coordinate, "base").is_some());

    let mut cancelled = batch.clone();
    cancelled.settlement.as_mut().unwrap().cancelled =
        Some(cairn_core::runs::batches::DurableCancel::now("operator"));
    assert!(refusal(&cancelled, &coordinate, "base")
        .unwrap()
        .starts_with("cancelled by operator"));
    let mut late = batch;
    late.settlement.as_mut().unwrap().late_cancel = Some("left to publish".into());
    assert_eq!(
        refusal(&late, &coordinate, "base"),
        None,
        "a cancel that lost to publication leaves the commit standing"
    );
}

#[tokio::test]
async fn a_row_never_restores_authority_this_runner_retired_or_a_result_already_used() {
    let orch = detached::testing::orch_with_job().await;
    crate::unit_defaults(&orch);
    let db = &orch.db.local;
    for request_id in ["grant-placed-here", "grant-answered"] {
        let (batch, coordinate) = granted(request_id);
        detached::insert(db, &batch).await.unwrap();
        orch.authorizes_object_delta_upload(&coordinate, "base")
            .await
            .unwrap();
        if request_id == "grant-placed-here" {
            drop(detached::LiveBatch::claim_for_test(request_id));
        } else {
            db.execute(
                    "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES(?1,'granted','job','exec-a','exec-a','{}','received',1)",
                    params![request_id],
                )
                .await
                .unwrap();
        }
        assert!(
            orch.authorizes_object_delta_upload(&coordinate, "base")
                .await
                .is_err(),
            "{request_id}"
        );
    }
}

#[tokio::test]
async fn placing_again_withdraws_the_recorded_grant() {
    let orch = detached::testing::orch_with_job().await;
    crate::unit_defaults(&orch);
    let (batch, coordinate) = granted("grant-replaced");
    detached::insert(&orch.db.local, &batch).await.unwrap();
    let control = cairn_core::runs::batches::BatchControl::with_request_id("grant-replaced", true);
    control.set_persisted(batch.settlement.unwrap());
    control.row_written(orch.db.local.clone());
    orch.authorizes_object_delta_upload(&coordinate, "base")
        .await
        .unwrap();
    control
        .persist_recorded_settlement(&orch.fleet)
        .await
        .unwrap();
    assert!(orch
        .authorizes_object_delta_upload(&coordinate, "base")
        .await
        .is_err());
}
