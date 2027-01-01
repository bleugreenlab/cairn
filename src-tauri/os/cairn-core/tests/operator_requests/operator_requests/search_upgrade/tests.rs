use cairn_common::identity::PrincipalRef;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::operator_requests::search_upgrade::testing::*;
use cairn_core::operator_requests::search_upgrade::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::storage::requests as store;
use serde_json::json;
use std::sync::Arc;

async fn fixture() -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("search-upgrade.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    orch
}

async fn standing_card(orch: &Orchestrator) -> OperatorRequest {
    let target = DbState::SEARCH_UPGRADE_TARGET;
    let filed = store::file_system_request(
        &orch.db.local,
        &store::NormalizedRequest {
            workspace_id: cairn_core::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::SearchUpgrade,
            target: Some(target.into()),
            target_identity: target.into(),
            coalescing_key: Some(coalescing_key(target)),
            contribution: RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: ORIGIN.into(),
                run_id: String::new(),
                principal: PrincipalRef::Machine {
                    device_id: "device".into(),
                },
                wake_destination: ORIGIN.into(),
                owner_uri: ORIGIN.into(),
                answered_by_call: false,
                rationale: RATIONALE.into(),
                waiting: vec![],
                requirements: RequestRequirements::default(),
                minimum_target: None,
                normalized_target: json!({"target": target, "filing": {"target": target}}),
                active: true,
                satisfied_by_attempt: None,
                withdrawal: None,
                created_at: 0,
                filer_appearance: None,
            },
        },
        1,
    )
    .await
    .unwrap();
    filed.request
}

#[tokio::test]
async fn nothing_is_offered_while_nothing_is_pending() {
    let orch = fixture().await;
    assert!(!orch.db.search_upgrade_pending());
    assert!(ensure_filed(&orch).await.unwrap().is_none());

    let card = standing_card(&orch).await;
    let served = cairn_core::operator_requests::get(&orch, &card.id)
        .await
        .unwrap()
        .unwrap();
    assert!(!served.available);
    assert!(served
        .unavailable_reason
        .as_deref()
        .is_some_and(|why| why.contains("nothing to upgrade")));
    boot(&orch).await.unwrap();
    let after = store::get_request(&orch.db.local, &card.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.state, RequestState::Withdrawn);
    let [contribution] = after.requesters.as_slice() else {
        panic!("expected the stale card's contribution");
    };
    let withdrawal = contribution.withdrawal.as_ref().unwrap();
    assert_eq!(withdrawal.withdrawer_uri, ORIGIN);
    assert_eq!(
        withdrawal.principal,
        Some(PrincipalRef::Machine {
            device_id: orch.anon_device_manager.device_id(),
        })
    );
    assert_eq!(
        withdrawal.appearance,
        Some(installation_appearance(&orch, withdrawal.at).unwrap())
    );
    assert!(current(&orch).await.unwrap().is_none());
}

#[tokio::test]
async fn the_generic_filing_refuses_the_kind() {
    let orch = fixture().await;
    let refused = cairn_core::operator_requests::file(
        &orch,
        &CallbackRequest {
            run_id: Some("run".into()),
            ..Default::default()
        },
        FileOperatorRequest {
            kind: RequestKind::SearchUpgrade,
            act: None,
            draft: None,
            target: Some(json!(DbState::SEARCH_UPGRADE_TARGET)),
            rationale: "upgrade search please".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(refused.contains("filed by Cairn itself"), "{refused}");
}
