mod explain;
mod index;
mod policy;
mod render;
mod rows;
mod wake;

#[cfg(any(test, feature = "test-utils"))]
pub mod ambient_tests;
#[cfg(any(test, feature = "test-utils"))]
pub mod post_relevance_testing;
#[cfg(any(test, feature = "test-utils"))]
pub mod post_relevance_tests;
#[cfg(any(test, feature = "test-utils"))]
pub mod posts_testing;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

pub use explain::{addressed_via, explain_thread_triggers, ClauseVerdict};
pub(crate) use index::actor_home_recipient;
pub use policy::{EventLogPolicy, DAY_MS};
pub use rows::{event_uri, fact_row_uri, project_key, project_source};
pub use wake::{flush_due_wakes, flush_due_wakes_with};

use std::time::Duration;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::log::hydrate;
use cairn_core_base::storage::{route_state, FactRow};

use crate::RouteContext;
use index::index_row;

const INDEX_TICK: Duration = Duration::from_secs(2);
const PRUNE_EVERY: Duration = Duration::from_secs(3600);
const PRUNE_BATCH: i64 = 1000;

pub fn spawn_fact_log_worker(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let policy = EventLogPolicy::load(&orch.config_dir);
        let now = chrono::Utc::now().timestamp_millis();
        match cairn_core_base::storage::recover_fact_log(
            &orch.db.local,
            now,
            now.saturating_sub(policy.max_dispatch_age_ms),
        )
        .await
        {
            Ok(recovery)
                if recovery.interrupted
                    + recovery.stale
                    + recovery.reindexed
                    + recovery.requeued_wakes
                    + recovery.interrupted_firings
                    > 0 =>
            {
                log::info!(
                    "fact log recovered {} interrupted and {} stale rows and {} interrupted firings, re-indexes {} rows and re-delivers {} wakes",
                    recovery.interrupted,
                    recovery.stale,
                    recovery.interrupted_firings,
                    recovery.reindexed,
                    recovery.requeued_wakes
                )
            }
            Ok(_) => {}
            Err(error) => log::warn!("fact log recovery failed: {error}"),
        }
        cairn_common::task::spawn(index_loop(orch.clone(), policy.clone()));
        cairn_common::task::spawn(route_loop(orch, policy));
    });
}

async fn index_loop(orch: Orchestrator, policy: EventLogPolicy) {
    let mut last_prune: Option<std::time::Instant> = None;
    loop {
        let pass_orch = orch.clone();
        let pass_policy = policy.clone();
        let pass =
            cairn_core::internal::orchestrator::base_advance::supervised_sweep_pass(async move {
                if let Err(error) = index_pass(&pass_orch, &pass_policy).await {
                    log::warn!("fact log index pass failed: {error}");
                }
                let now = chrono::Utc::now().timestamp_millis();
                if let Err(error) = flush_due_wakes(&pass_orch, now).await {
                    log::warn!("fact log wake flush failed: {error}");
                }
            });
        if let Err(error) = pass.await {
            log::warn!("{error}");
        }
        if last_prune.is_none_or(|at| at.elapsed() >= PRUNE_EVERY) {
            last_prune = Some(std::time::Instant::now());
            if let Err(error) = prune_pass(&orch, &policy).await {
                log::warn!("fact log prune failed: {error}");
            }
        }
        tokio::select! {
            () = orch.fact_log.notify.notified() => {}
            () = tokio::time::sleep(INDEX_TICK) => {}
        }
    }
}

async fn route_loop(orch: Orchestrator, policy: EventLogPolicy) {
    loop {
        let pass_orch = orch.clone();
        let pass_policy = policy.clone();
        let pass =
            cairn_core::internal::orchestrator::base_advance::supervised_sweep_pass(async move {
                if let Err(error) = route_pass(&pass_orch, &pass_policy).await {
                    log::warn!("fact log route pass failed: {error}");
                }
            });
        if let Err(error) = pass.await {
            log::warn!("{error}");
        }
        tokio::select! {
            () = orch.fact_log.route_notify.notified() => {}
            () = tokio::time::sleep(INDEX_TICK) => {}
        }
    }
}

pub async fn index_pass(orch: &Orchestrator, policy: &EventLogPolicy) -> Result<usize, String> {
    let mut indexed = 0;
    while let Some(row) = cairn_core_base::storage::claim_for_index(
        &orch.db.local,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?
    {
        let id = row.id;
        if let Err(error) = index_row(orch, policy, row).await {
            cairn_core_base::storage::set_index_outcome(
                &orch.db.local,
                id,
                route_state::FAILED,
                Some(&format!("index: {error}")),
                None,
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        indexed += 1;
    }
    Ok(indexed)
}

pub(crate) async fn route_pass(
    orch: &Orchestrator,
    policy: &EventLogPolicy,
) -> Result<usize, String> {
    let mut claimed = 0;
    loop {
        let stale_before = chrono::Utc::now().timestamp_millis() - policy.max_dispatch_age_ms;
        let Some(row) = cairn_core_base::storage::claim_next_queued(&orch.db.local, stale_before)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Ok(claimed);
        };
        claimed += 1;
        let id = row.id;
        let (state, note) = run_route_row(orch, row, policy.dispatch_timeout).await;
        cairn_core_base::storage::finish_fact(&orch.db.local, id, state, note.as_deref())
            .await
            .map_err(|error| error.to_string())?;
    }
}

async fn run_route_row(
    orch: &Orchestrator,
    row: FactRow,
    timeout: Duration,
) -> (&'static str, Option<String>) {
    let hydrated = match hydrate(orch, &row).await {
        Ok(hydrated) => hydrated,
        Err(error) => return (route_state::FAILED, Some(format!("hydrate: {error}"))),
    };
    let source = match project_source(orch, row.project_id.as_deref()).await {
        Ok(source) => source,
        Err(error) => {
            return (
                route_state::FAILED,
                Some(format!("project config: {error}")),
            )
        }
    };
    let routes = match orch.fact_log.index.routes(
        &orch.config_dir,
        source.as_ref(),
        orch.services.clock.now(),
    ) {
        Ok(routes) => routes,
        Err(error) => return (route_state::FAILED, Some(format!("routes: {error}"))),
    };
    let event = event_uri(orch, &row).await;
    let result = tokio::time::timeout(
        timeout,
        crate::dispatcher::dispatch_row(
            orch,
            &hydrated.fact,
            hydrated.presence,
            RouteContext {
                project_id: row.project_id.as_deref(),
                project_path: source.as_ref().map(|source| source.checkout.as_path()),
                event: Some(crate::LoggedEvent {
                    id: row.id,
                    uri: &event,
                }),
            },
            &routes,
        ),
    )
    .await
    .unwrap_or_else(|_| Err("timeout".to_string()));
    if result.is_err() {
        let note = if result.as_ref().is_err_and(|error| error == "timeout") {
            "the dispatch timed out during this delivery"
        } else {
            "the dispatch failed during this delivery"
        };
        if let Err(error) = cairn_core_base::storage::interrupt_delivering_firings(
            &orch.db.local,
            Some(row.id),
            note,
        )
        .await
        {
            log::warn!("route firings of fact {} stay delivering: {error}", row.id);
        }
    }
    match result {
        Ok(()) => (route_state::DONE, None),
        Err(error) => (route_state::FAILED, Some(error)),
    }
}

async fn prune_pass(orch: &Orchestrator, policy: &EventLogPolicy) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp_millis();
    let mut selectors: Vec<(cairn_core_base::storage::PruneSelector, i64)> = policy
        .retention_ms
        .iter()
        .map(|(source, ms)| {
            (
                cairn_core_base::storage::PruneSelector::Source(source.clone()),
                *ms,
            )
        })
        .collect();
    selectors.push((
        cairn_core_base::storage::PruneSelector::Except(
            policy.retention_ms.keys().cloned().collect(),
        ),
        policy.default_retention_ms,
    ));
    for (selector, retention) in selectors {
        let cutoff = now.saturating_sub(retention);
        while cairn_core_base::storage::prune_facts(&orch.db.local, &selector, cutoff, PRUNE_BATCH)
            .await
            .map_err(|error| error.to_string())?
            == PRUNE_BATCH as u64
        {
            tokio::task::yield_now().await;
        }
        while cairn_core_base::storage::prune_fact_wakes(
            &orch.db.local,
            &selector,
            cutoff,
            PRUNE_BATCH,
        )
        .await
        .map_err(|error| error.to_string())?
            == PRUNE_BATCH as u64
        {
            tokio::task::yield_now().await;
        }
    }
    let receipt_cutoff = now.saturating_sub(policy.default_retention_ms);
    for db in orch.db.all_dbs().await {
        while cairn_core_base::storage::prune_delivery_receipts(&db, receipt_cutoff, PRUNE_BATCH)
            .await
            .map_err(|error| error.to_string())?
            == PRUNE_BATCH as u64
        {
            tokio::task::yield_now().await;
        }
    }
    let ingress_cutoff = now.saturating_sub(
        policy
            .retention_ms
            .get("ingress")
            .copied()
            .unwrap_or(policy.default_retention_ms),
    );
    while cairn_core_base::ingress::prune_events(&orch.db.local, ingress_cutoff, PRUNE_BATCH)
        .await?
        == PRUNE_BATCH as u64
    {
        tokio::task::yield_now().await;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn drain_fact_log(orch: &Orchestrator) {
    drain_fact_log_within(orch, EventLogPolicy::default().dispatch_timeout).await;
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn drain_fact_log_within(orch: &Orchestrator, dispatch_timeout: Duration) {
    let policy = EventLogPolicy {
        dispatch_timeout,
        ..EventLogPolicy::default()
    };
    for _ in 0..64 {
        let indexed = index_pass(orch, &policy).await.expect("index pass");
        let routed = route_pass(orch, &policy).await.expect("route pass");
        let flushed = flush_due_wakes(orch, i64::MAX).await.expect("wake flush");
        if indexed == 0 && routed == 0 && flushed == 0 {
            return;
        }
    }
}
