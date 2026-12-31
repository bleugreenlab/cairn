use cairn_checks::status::lane::NodeCheckState;
use cairn_core::execution::checks::requests::{self, Coordinate, PIN_BUMP_CADENCE};
use cairn_core::execution::checks_settlement::{node_checks_settlement_reading, TurnReading};
use cairn_core::execution::checks_status::projection_testing::{submitted_node, HeadConfig};
use cairn_core::execution::checks_turn_end::{render_turn_end_checks_section, PlacementDetail};

use cairn_core::internal::runs::durable_suspend::{
    park_for_test, testing::durable_env, Condition, Record,
};
use std::time::Duration;

const CONFIG: &[u8] = b"checks:\n  managed-pins:\n    command: echo pins\n    when: main\n    mainCadence: {platforms: [linux, macos], notify: testing}\n";

#[tokio::test]
async fn pin_bump_platforms_project_and_hold_settlement_without_a_review_plan() {
    let node = submitted_node(HeadConfig::InTree(Some(CONFIG)))
        .await
        .expect("pinBump settlement test requires jj");
    let snapshot =
        || node_checks_settlement_reading(&node.orch, "job-a", None, TurnReading::OwnWaiter);
    let render = || render_turn_end_checks_section(&node.orch, "job-a", PlacementDetail::Full);
    let original = snapshot().await.unwrap();
    assert!(original.settlement.is_settled());
    assert_eq!(original.statuses[0].state, NodeCheckState::NotApplicable);
    assert!(render()
        .await
        .unwrap()
        .contains("main cadence only, not run on this branch"));

    for state in ["skipped", "cache_covered"] {
        node.db
            .execute(
                "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
                 VALUES(?1,'job-a',?1,1,1)",
                (state,),
            )
            .await
            .unwrap();
        node.db
            .execute(
                "UPDATE jobs SET turn_end_check_attempt_id=?1 WHERE id='job-a'",
                (state,),
            )
            .await
            .unwrap();
        let mut ids = Vec::new();
        for platform in ["linux", "macos"] {
            let mut spec = requests::testing::spec("managed-pins", Some(&node.head));
            spec.project_id = "project-a".into();
            spec.subject_job_id = "job-a".into();
            spec.requester_job_id = Some("job-a".into());
            spec.cadence = Some(PIN_BUMP_CADENCE);
            spec.placement = Some(
                cairn_core::execution::check_placement::CheckPlacementOverride::new(
                    cairn_common::executor_protocol::ExecutorSelector {
                        os: Some(platform.into()),
                        ..Default::default()
                    },
                    cairn_common::executor_protocol::CheckSelectorSource::Explicit,
                )
                .unwrap(),
            );
            let accepted = requests::accept(
                &node.db,
                &spec,
                &spec.suite,
                &Coordinate::Commit(node.head.clone()),
            )
            .await
            .unwrap();
            ids.push(accepted.id);
        }
        node.db
            .execute(
                "UPDATE check_requests SET state='running' WHERE id=?1",
                (ids[0].clone(),),
            )
            .await
            .unwrap();
        node.orch
            .node_check_status_cache
            .invalidate("job-a", "fixture accepted");
        let current = snapshot().await.unwrap();
        assert_eq!(current.wave_state.as_deref(), Some(state));
        assert!(!current.settlement.is_settled());
        assert_eq!(current.statuses.len(), 2);
        assert_eq!(current.statuses[0].state, NodeCheckState::Running);
        assert_eq!(current.statuses[1].state, NodeCheckState::Pending);
        let checks = render().await.unwrap();
        assert!(checks.contains("managed-pins (linux):"), "{checks}");
        assert!(checks.contains("managed-pins (macos):"), "{checks}");
        assert!(!checks.contains("main cadence only"), "{checks}");
        assert!(!checks.contains("no lane has run it"), "{checks}");

        let (waiter, base, _) = durable_env().await;
        let record = Record {
            condition: Condition::Checks {
                uri: "cairn://p/proj/1/1/builder/checks".into(),
                job_id: "job-a".into(),
                suite: None,
                own: true,
            },
            deadline: None,
            ..base
        };
        park_for_test(&waiter.db.local, &record).await.unwrap();
        let wait = cairn_core::internal::runs::owned_wait::trigger(
            node.orch.clone(),
            waiter.db.local.clone(),
            record,
        );
        tokio::pin!(wait);
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut wait)
            .await
            .is_err());

        for (id, passed) in ids.iter().zip([true, false]) {
            let row = requests::load_request(&node.db, "project-a", id)
                .await
                .unwrap()
                .unwrap();
            let result = serde_json::from_value(serde_json::json!({
                "checkName": "managed-pins", "commitSha": node.head,
                "treeHash": "tree", "inputHash": "input", "environmentFingerprint": "env",
                "reusable": true, "disposition": "fresh", "passed": passed, "verified": passed,
                "outputTail": ""
            }))
            .unwrap();
            requests::settle(
                &node.orch,
                &node.db,
                &row,
                requests::CheckRequestAnswer::Complete { result },
            )
            .await;
            let after = snapshot().await.unwrap();
            if passed {
                assert!(!after.settlement.is_settled(), "macos is still queued");
                let target = cairn_core::execution::checks_settlement::ChecksTarget {
                    uri: "cairn://p/proj/1/1/builder/checks".into(),
                    job_id: "job-a".into(),
                    label: "builder".into(),
                };
                cairn_core::internal::runs::owned_wait::own_checks_condition(
                    &node.orch, target, None, None,
                )
                .await
                .expect("a queued platform is already armed");
                assert_eq!(after.statuses[0].state, NodeCheckState::Passed);
                assert!(tokio::time::timeout(Duration::from_millis(100), &mut wait)
                    .await
                    .is_err());
            } else {
                assert!(after.settlement.is_settled());
                assert_eq!(after.verdict(), "failed");
                assert_eq!(after.statuses[1].state, NodeCheckState::Failed);
                let answer = tokio::time::timeout(Duration::from_secs(15), &mut wait)
                    .await
                    .expect("settled wait did not finish")
                    .unwrap();
                let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
                assert_eq!(answer["outcome"], "settled");
                assert_eq!(answer["verdict"], "failed");
            }
        }
    }
}
