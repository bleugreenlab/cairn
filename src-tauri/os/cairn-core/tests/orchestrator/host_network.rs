use cairn_core::internal::orchestrator::host_network::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::services::host_network::RouteEvidence;
use cairn_core_base::services::host_network::LOCAL_HOST;
use cairn_core_base::storage::host_network::begin_host_network_episode;
use cairn_core_base::storage::host_network::open_host_network_episode;
use cairn_core_base::storage::host_network::HostNetworkNotice;
use cairn_core_base::storage::HostOfflineHold;

async fn fixture(name: &str) -> Orchestrator {
    use std::sync::Arc;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(&format!("{name}.db")).await);
    let root = tempfile::tempdir().unwrap().keep();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db, search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn an_outage_is_one_episode_announced_once_each_way() {
    let orch = fixture("host-network-episode").await;
    for at in [100, 102, 104, 106] {
        apply(&orch, &RouteEvidence::NoRoute, at).await;
    }
    let hold = orch.host_network.offline_hold().expect("offline");
    assert_eq!(hold.since, 100);
    let offline = snapshot(&orch).await.unwrap();
    assert_eq!(offline.connectivity, "offline");
    let episode = offline.episode.unwrap();
    assert!(episode.offline_notice_owed && !episode.recovery_notice_owed);
    let acked = acknowledge(&orch, &episode.id, HostNetworkNotice::Offline)
        .await
        .unwrap();
    assert!(!acked.episode.unwrap().offline_notice_owed);

    let now = chrono::Utc::now().timestamp();
    apply(&orch, &RouteEvidence::UsableRoute, now).await;
    apply(&orch, &RouteEvidence::UsableRoute, now + 5).await;
    assert!(orch.host_network.offline_hold().is_none());
    let back = snapshot(&orch).await.unwrap();
    let episode = back.episode.unwrap();
    assert_eq!(
        episode.id, hold.episode_id,
        "one episode for the whole outage"
    );
    assert_eq!(episode.ended_at_unix_ms, Some(now * 1_000));
    assert!(episode.recovery_notice_owed);
    acknowledge(&orch, &episode.id, HostNetworkNotice::Recovered)
        .await
        .unwrap();
    assert!(
        !snapshot(&orch)
            .await
            .unwrap()
            .episode
            .unwrap()
            .recovery_notice_owed
    );
}

#[tokio::test]
async fn startup_keeps_a_held_outage_and_closes_a_recovered_one() {
    let orch = fixture("host-network-restart").await;
    begin_host_network_episode(&orch.db.local, "prior", LOCAL_HOST, 50, "no_route")
        .await
        .unwrap();
    let scripted = |evidence: RouteEvidence| {
        std::sync::Arc::new(cairn_core_base::services::host_network::HostNetwork::new(
            Box::new(
                cairn_core_base::services::host_network::ScriptedRouteObserver(
                    std::sync::Mutex::new([evidence].into()),
                ),
            ),
        ))
    };
    let mut held = orch.clone();
    held.host_network = scripted(RouteEvidence::Unknown("denied".into()));
    reconcile_on_startup(&held, std::time::Duration::ZERO).await;
    assert_eq!(
        held.host_network.offline_hold(),
        Some(HostOfflineHold {
            episode_id: "prior".into(),
            since: 50
        }),
        "unknown evidence at startup recovers nothing"
    );
    let gap = open_host_network_episode(&orch.db.local, LOCAL_HOST)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gap.unobserved_gap_from, Some(50));

    let mut recovered = orch.clone();
    recovered.host_network = scripted(RouteEvidence::UsableRoute);
    reconcile_on_startup(&recovered, std::time::Duration::ZERO).await;
    assert!(recovered.host_network.offline_hold().is_none());
    assert!(open_host_network_episode(&orch.db.local, LOCAL_HOST)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_fresh_offline_boot_is_confirmed_before_reconciliation_completes() {
    let orch = fixture("host-network-fresh-boot").await;
    let scripted = |evidence: Vec<RouteEvidence>| {
        std::sync::Arc::new(cairn_core_base::services::host_network::HostNetwork::new(
            Box::new(
                cairn_core_base::services::host_network::ScriptedRouteObserver(
                    std::sync::Mutex::new(evidence.into()),
                ),
            ),
        ))
    };
    let mut offline = orch.clone();
    offline.host_network = scripted(vec![RouteEvidence::NoRoute, RouteEvidence::NoRoute]);
    reconcile_on_startup(&offline, std::time::Duration::ZERO).await;
    assert!(offline.host_network.is_reconciled());
    assert!(offline.host_network.offline_hold().is_some());
    assert!(open_host_network_episode(&orch.db.local, LOCAL_HOST)
        .await
        .unwrap()
        .is_some());

    let fresh = fixture("host-network-fresh-boot-blip").await;
    let mut blip = fresh.clone();
    blip.host_network = scripted(vec![RouteEvidence::NoRoute, RouteEvidence::UsableRoute]);
    reconcile_on_startup(&blip, std::time::Duration::ZERO).await;
    assert!(blip.host_network.offline_hold().is_none());
}

#[tokio::test]
async fn readiness_waits_for_a_sampler_reconciliation() {
    let orch = fixture("host-network-await").await;
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        orch.await_host_network_reconciled(),
    )
    .await
    .expect("no sampler, no wait");
    assert!(orch.host_network.claim_sampler());
    let waiting = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { orch.await_host_network_reconciled().await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "held until the sampler reconciles");
    orch.host_network.mark_reconciled();
    tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
        .await
        .expect("released once reconciled")
        .unwrap();
}

#[tokio::test]
async fn one_window_claims_each_announcement() {
    let orch = fixture("host-network-claim").await;
    for at in [100, 102] {
        apply(&orch, &RouteEvidence::NoRoute, at).await;
    }
    let id = orch.host_network.offline_hold().unwrap().episode_id;
    let first = claim(&orch, &id, HostNetworkNotice::Offline, "window-a")
        .await
        .unwrap();
    let second = claim(&orch, &id, HostNetworkNotice::Offline, "window-b")
        .await
        .unwrap();
    assert!(first && !second);
}
