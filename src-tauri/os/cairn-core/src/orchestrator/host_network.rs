//! The worker and surfaces around this machine's network authority
//! (`services::host_network`): sampling the route, persisting confirmed
//! episodes, promoting held launches once when the route returns, and the
//! snapshot the desktop announces from.

use super::Orchestrator;
use cairn_core_base::services::host_network::{
    Connectivity, EpisodeTransition, RouteEvidence, LOCAL_HOST,
};
use cairn_core_base::storage::host_network::{
    acknowledge_host_network_notice, begin_host_network_episode, end_host_network_episode,
    host_network_waiting_count, latest_host_network_episode, open_host_network_episode,
    record_host_network_gap, HostNetworkNotice,
};
use cairn_core_base::storage::{DbResult, HostOfflineHold};
use serde::Serialize;

/// Published with a fresh [`HostNetworkSnapshot`] on every change.
pub const HOST_NETWORK_EVENT: &str = "host-network-changed";

/// A recovery older than this is history, not news: a desktop opened later
/// does not announce it.
const RECOVERY_NOTICE_FRESH_S: i64 = 10 * 60;

/// What the desktop shows about this machine's network: the state, the latest
/// episode and which of its announcements are still owed.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostNetworkSnapshot {
    /// `online`, `offline` or `unknown`.
    pub connectivity: &'static str,
    pub episode: Option<HostNetworkEpisodeView>,
    /// Launches queued on the open episode.
    pub waiting_launches: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostNetworkEpisodeView {
    pub id: String,
    pub started_at_unix_ms: i64,
    pub ended_at_unix_ms: Option<i64>,
    /// The offline sentence has not been shown and the outage still holds.
    pub offline_notice_owed: bool,
    /// The recovery sentence has not been shown and the recovery is recent.
    pub recovery_notice_owed: bool,
}

pub async fn snapshot(orch: &Orchestrator) -> DbResult<HostNetworkSnapshot> {
    let db = &orch.db.local;
    let connectivity = match orch.host_network.connectivity() {
        Connectivity::Online => "online",
        Connectivity::Offline(_) => "offline",
        Connectivity::Unknown => "unknown",
    };
    let now = chrono::Utc::now().timestamp();
    let latest = latest_host_network_episode(db, LOCAL_HOST).await?;
    let waiting_launches = match latest.as_ref().filter(|episode| episode.ended_at.is_none()) {
        Some(open) => host_network_waiting_count(db, &open.id).await?,
        None => 0,
    };
    Ok(HostNetworkSnapshot {
        connectivity,
        waiting_launches,
        episode: latest.map(|episode| HostNetworkEpisodeView {
            offline_notice_owed: episode.ended_at.is_none()
                && episode.offline_notice_acked_at.is_none(),
            recovery_notice_owed: episode.recovery_notice_acked_at.is_none()
                && episode
                    .ended_at
                    .is_some_and(|ended| now - ended <= RECOVERY_NOTICE_FRESH_S),
            started_at_unix_ms: episode.started_at.saturating_mul(1_000),
            ended_at_unix_ms: episode.ended_at.map(|ended| ended.saturating_mul(1_000)),
            id: episode.id,
        }),
    })
}

/// Claim delivery of `notice` for one desktop window (`client`). Only the
/// window holding the claim shows it; see
/// [`cairn_core_base::storage::host_network::claim_host_network_notice`].
pub async fn claim(
    orch: &Orchestrator,
    episode_id: &str,
    notice: HostNetworkNotice,
    client: &str,
) -> DbResult<bool> {
    cairn_core_base::storage::host_network::claim_host_network_notice(
        &orch.db.local,
        episode_id,
        notice,
        client,
        chrono::Utc::now().timestamp(),
    )
    .await
}

/// Record that a desktop showed `notice`, then publish the snapshot so every
/// other window stops owing it too.
pub async fn acknowledge(
    orch: &Orchestrator,
    episode_id: &str,
    notice: HostNetworkNotice,
) -> DbResult<HostNetworkSnapshot> {
    let now = chrono::Utc::now().timestamp();
    if acknowledge_host_network_notice(&orch.db.local, episode_id, notice, now).await? {
        publish(orch).await;
    }
    snapshot(orch).await
}

async fn publish(orch: &Orchestrator) -> Option<HostNetworkSnapshot> {
    match snapshot(orch).await {
        Ok(snapshot) => {
            match serde_json::to_value(&snapshot) {
                Ok(value) => {
                    let _ = orch.services.emitter.emit(HOST_NETWORK_EVENT, value);
                }
                Err(error) => log::warn!("host network snapshot did not serialize: {error}"),
            }
            Some(snapshot)
        }
        Err(error) => {
            log::warn!("host network snapshot could not be read: {error}");
            None
        }
    }
}

/// Publish the snapshot only if it differs from `last`: during an outage the
/// held set grows and shrinks as launches queue, start and are cancelled, and
/// the banner's count follows it on the sampler's cadence.
async fn publish_if_changed(orch: &Orchestrator, last: &mut Option<HostNetworkSnapshot>) {
    let Ok(current) = snapshot(orch).await else {
        return;
    };
    if last.as_ref() != Some(&current) {
        if let Ok(value) = serde_json::to_value(&current) {
            let _ = orch.services.emitter.emit(HOST_NETWORK_EVENT, value);
        }
        *last = Some(current);
    }
}

/// Bring the authority up to date with what a previous process left: an open
/// episode is kept, dated where it began, unless a route is seen now; a
/// restart is never itself evidence of recovery. A first no-route sample with
/// no episode on record is confirmed (`confirm_after` later) before the
/// reconciliation completes, so a machine that boots offline holds its queue
/// from the start. Startup recovery awaits this before readiness opens any
/// launch path (`Orchestrator::await_host_network_reconciled`).
pub(crate) async fn reconcile_on_startup(orch: &Orchestrator, confirm_after: std::time::Duration) {
    let db = &orch.db.local;
    let now = chrono::Utc::now().timestamp();
    let evidence = orch.host_network.sample();
    match open_host_network_episode(db, LOCAL_HOST).await {
        Ok(Some(open)) => {
            let hold = HostOfflineHold {
                episode_id: open.id.clone(),
                since: open.started_at,
            };
            orch.host_network.with_tracker(|tracker| {
                *tracker = cairn_core_base::services::host_network::EpisodeTracker::resuming(hold)
            });
            if evidence == RouteEvidence::UsableRoute {
                apply(orch, &evidence, now).await;
            } else {
                // Nobody watched between the previous process's last sample
                // and now: the episode stays whole, but that stretch is
                // recorded as unobserved rather than proven offline.
                if let Err(error) =
                    record_host_network_gap(db, &open.id, open.started_at, now).await
                {
                    log::warn!("host network episode {} gap not recorded: {error}", open.id);
                }
                log::info!(
                    "host network: outage {} still open at startup ({})",
                    open.id,
                    evidence.describe()
                );
            }
        }
        Ok(None) => {
            apply(orch, &evidence, now).await;
            if orch
                .host_network
                .with_tracker(|tracker| tracker.confirming())
            {
                tokio::time::sleep(confirm_after).await;
                let network = orch.host_network.clone();
                let second = tokio::task::spawn_blocking(move || network.sample())
                    .await
                    .unwrap_or_else(|error| RouteEvidence::Unknown(error.to_string()));
                apply(orch, &second, chrono::Utc::now().timestamp()).await;
            }
        }
        Err(error) => log::warn!("host network: open episode unreadable at startup: {error}"),
    }
    orch.host_network.mark_reconciled();
    publish(orch).await;
}

/// Fold one observation into the authority and act on what it decided.
pub(crate) async fn apply(orch: &Orchestrator, evidence: &RouteEvidence, now: i64) {
    let transition = orch
        .host_network
        .with_tracker(|tracker| tracker.observe(evidence, now));
    match transition {
        None => {}
        Some(EpisodeTransition::Opened { since, evidence }) => {
            let id = uuid::Uuid::new_v4().to_string();
            match begin_host_network_episode(&orch.db.local, &id, LOCAL_HOST, since, &evidence)
                .await
            {
                Ok(episode) => {
                    log::warn!(
                        "host network: no usable route since {}; launches that need the network will wait (episode {})",
                        episode.started_at,
                        episode.id
                    );
                    orch.host_network.with_tracker(|tracker| {
                        tracker.opened(HostOfflineHold {
                            episode_id: episode.id,
                            since: episode.started_at,
                        })
                    });
                    publish(orch).await;
                }
                // The tracker forgot the confirmation, so the next two samples
                // try again.
                Err(error) => log::warn!("host network: outage not recorded: {error}"),
            }
        }
        Some(EpisodeTransition::Recovered { at, evidence }) => {
            match open_host_network_episode(&orch.db.local, LOCAL_HOST).await {
                Ok(Some(open)) => {
                    if let Err(error) =
                        end_host_network_episode(&orch.db.local, &open.id, at, &evidence).await
                    {
                        log::warn!(
                            "host network: recovery of {} not recorded: {error}",
                            open.id
                        );
                    }
                    log::info!("host network: route is back (episode {} closed)", open.id);
                }
                Ok(None) => {}
                Err(error) => log::warn!("host network: open episode unreadable: {error}"),
            }
            publish(orch).await;
            promote_after_recovery(orch);
        }
    }
}

/// One promotion of every lane, so each launch the outage held is leased by
/// the ordinary admission rules (capacity, memory, ownership) and started
/// once.
pub(crate) fn promote_after_recovery(orch: &Orchestrator) {
    let orch_for_pass = orch.clone();
    orch.spawn_blocking_detached(move || {
        crate::execution::jobs::promote_private_lanes_blocking(&orch_for_pass);
        crate::execution::jobs::promote_call_lanes(&orch_for_pass);
    });
}

/// Start sampling: reconcile once, then sample on the authority's cadence.
pub(crate) fn spawn(orch: &Orchestrator) {
    if !orch.host_network.claim_sampler() {
        return;
    }
    let orch = orch.clone();
    let task_orch = orch.clone();
    orch.spawn_detached(async move {
        let orch = task_orch;
        reconcile_on_startup(&orch, cairn_core_base::services::host_network::OUTAGE_POLL).await;
        let mut last = None;
        loop {
            tokio::time::sleep(orch.host_network.next_poll()).await;
            let network = orch.host_network.clone();
            let evidence = match tokio::task::spawn_blocking(move || network.sample()).await {
                Ok(evidence) => evidence,
                Err(error) => RouteEvidence::Unknown(format!("sampler failed: {error}")),
            };
            apply(&orch, &evidence, chrono::Utc::now().timestamp()).await;
            if orch.host_network.offline_hold().is_some() {
                publish_if_changed(&orch, &mut last).await;
            } else {
                last = None;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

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
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// Many no-route samples make one episode and one recovery; the snapshot
    /// owes each announcement once and stops owing it when acknowledged.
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

    /// A restart keeps an outage that still holds, dated where it began, and
    /// closes one whose route has returned.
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

    /// A machine that boots offline with nothing on record confirms its first
    /// no-route sample before reconciliation completes, so the queue is held
    /// from the moment readiness opens; a single no-route followed by a route
    /// holds nothing.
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

    /// Startup recovery waits for a running sampler's reconciliation and
    /// proceeds at once for a host that runs none.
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

    /// Two windows offered the same owed announcement: one delivers it.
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
}
