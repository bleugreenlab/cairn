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

pub const HOST_NETWORK_EVENT: &str = "host-network-changed";

const RECOVERY_NOTICE_FRESH_S: i64 = 10 * 60;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostNetworkSnapshot {
    pub connectivity: &'static str,
    pub episode: Option<HostNetworkEpisodeView>,
    pub waiting_launches: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostNetworkEpisodeView {
    pub id: String,
    pub started_at_unix_ms: i64,
    pub ended_at_unix_ms: Option<i64>,
    pub offline_notice_owed: bool,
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

#[doc(hidden)]
pub async fn reconcile_on_startup(orch: &Orchestrator, confirm_after: std::time::Duration) {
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

#[doc(hidden)]
pub async fn apply(orch: &Orchestrator, evidence: &RouteEvidence, now: i64) {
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

pub(crate) fn promote_after_recovery(orch: &Orchestrator) {
    let orch_for_pass = orch.clone();
    orch.spawn_blocking_detached(move || {
        crate::execution::jobs::promote_private_lanes_blocking(&orch_for_pass);
        crate::execution::jobs::promote_call_lanes(&orch_for_pass);
    });
}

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
