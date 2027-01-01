mod decisions;
mod engagement;
mod label;
mod readback;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

#[doc(hidden)]
pub use decisions::{
    citation_revision, delivered_decisions, delivered_threads, names_thread, routing_question,
    DeliveredDecision,
};
#[doc(hidden)]
pub use engagement::cites_event;
pub use label::{apply_label, labeller, LabelPayload, Labeller};
pub(crate) use readback::routings_for_subjects;
#[doc(hidden)]
pub use readback::{journaled_payload, no_routing_to_label, outcome_rows};

use std::time::Duration;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::route_feedback as feedback;
use cairn_core_base::storage::{route_state, FactRow, RouteFiringRecord};

use decisions::addressed_threads;
use engagement::check_engagement;
use readback::{event_at, has_thread_sink, rows_for};

pub const SWEEP_INTERVAL: Duration = Duration::from_secs(5 * 60);
pub const ENGAGEMENT_HORIZON_SECONDS: i64 = 48 * 60 * 60;
const SETTLE_SECONDS: i64 = 10 * 60;
const BATCH: i64 = 200;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SweepReport {
    pub inserted: u64,
    pub filled: u64,
    pub unrecorded: u64,
    pub engagement_checked: u64,
    pub held_at: Option<i64>,
}

pub fn spawn(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(SWEEP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let now = orch.services.clock.now();
            match sweep_once(&orch, now).await {
                Ok(report) if report != SweepReport::default() => {
                    log::info!("route feedback sweep: {report:?}")
                }
                Ok(_) => {}
                Err(error) => log::warn!("route feedback sweep failed: {error}"),
            }
        }
    });
}

pub async fn sweep_once(orch: &Orchestrator, now: i64) -> Result<SweepReport, String> {
    let mut report = sweep_outcomes(orch, now).await?;
    report.engagement_checked = check_engagement(orch, now).await?;
    Ok(report)
}

pub async fn current_routes(
    orch: &Orchestrator,
    fact: &FactRow,
    now: i64,
) -> Result<std::sync::Arc<cairn_core::routes::RouteSet>, String> {
    let source = crate::worker::project_source(orch, fact.project_id.as_deref()).await?;
    orch.fact_log
        .index
        .routes(&orch.config_dir, source.as_ref(), now)
}

fn feedback_firings(
    mut firings: Vec<RouteFiringRecord>,
    fact: &FactRow,
    routes: &cairn_core::routes::RouteSet,
) -> Vec<RouteFiringRecord> {
    let eligible: Vec<_> = firings
        .iter()
        .filter(|firing| {
            if !addressed_threads(std::slice::from_ref(firing)).is_empty() {
                return true;
            }
            match routes
                .routes_for(&fact.source)
                .find(|route| route.id == firing.route_id)
            {
                Some(route) => has_thread_sink(&route.definition),
                None => false,
            }
        })
        .map(|f| f.route_id.clone())
        .collect();
    firings.retain(|f| eligible.contains(&f.route_id));
    firings
}

async fn missing_decision_history(
    orch: &Orchestrator,
    fact: &FactRow,
    routes: &cairn_core::routes::RouteSet,
    registry: &cairn_core::routes::FactRegistry,
) -> Result<bool, String> {
    let clauses: Vec<_> = routes
        .routes_for(&fact.source)
        .filter(|route| {
            has_thread_sink(&route.definition)
                && route
                    .definition
                    .nodes
                    .iter()
                    .any(|n| n.config.is_decision())
        })
        .flat_map(|route| route.definition.triggers())
        .collect();
    if clauses.is_empty() {
        return Ok(false);
    }
    let needs_content = registry.source(&fact.source).is_some_and(|spec| {
        cairn_core::routes::log::clauses_need_hydration(spec, clauses.iter().copied())
    });
    let stored = cairn_core::routes::log::stored_fact(fact)?;
    let fields = if needs_content {
        match cairn_core::routes::log::hydrate(orch, fact).await {
            Ok(hydrated) => hydrated.fact.fields,
            Err(error) => {
                log::info!("route feedback: cannot estimate missing history for fact {} source {}: {error}", fact.id, fact.source);
                return Ok(false);
            }
        }
    } else {
        stored.fields
    };
    let candidate = cairn_core::routes::Fact {
        source: &fact.source,
        fields: &fields,
        presence: if fact.presence == "active" {
            cairn_core::routes::Presence::Active
        } else {
            cairn_core::routes::Presence::Away
        },
    };
    Ok(clauses
        .into_iter()
        .any(|clause| cairn_core::routes::matches(std::slice::from_ref(clause), &candidate)))
}

async fn sweep_outcomes(orch: &Orchestrator, now: i64) -> Result<SweepReport, String> {
    let registry = cairn_core::routes::FactRegistry::default();
    let local = &orch.db.local;
    let mut report = SweepReport::default();
    let mut cursor = feedback::sweep_cursor(local)
        .await
        .map_err(|error| error.to_string())?;
    loop {
        let facts = cairn_core_base::storage::list_all_facts_after(local, cursor, BATCH)
            .await
            .map_err(|error| error.to_string())?;
        let mut rows = Vec::new();
        let mut advanced = cursor;
        for fact in &facts {
            match fact.route_state.as_str() {
                route_state::PENDING | route_state::QUEUED | route_state::RUNNING => {
                    report.held_at = Some(fact.id);
                    break;
                }
                route_state::UNMATCHED | route_state::STALE | route_state::ROUTE_GENERATED => {
                    advanced = fact.id;
                    continue;
                }
                _ => {}
            }
            let raw = cairn_core_base::storage::list_firings_for_fact(local, fact.id)
                .await
                .map_err(|e| e.to_string())?;
            let raw_missing = raw.is_empty();
            let routes = current_routes(orch, fact, now).await?;
            let firings = feedback_firings(raw, fact, &routes);
            let missing =
                raw_missing && missing_decision_history(orch, fact, &routes, &registry).await?;
            if missing && now - event_at(fact) < SETTLE_SECONDS {
                report.held_at = Some(fact.id);
                break;
            }
            let Some(project_key) = crate::project_key(orch, fact).await else {
                advanced = fact.id;
                continue;
            };
            let produced = rows_for(&project_key, fact, &firings, &routes, now);
            if missing {
                log::info!("route feedback: fact {} source {} has no surviving decision journal; counted unrecorded without fabricating route identity", fact.id, fact.source);
                report.unrecorded += 1;
            }
            rows.extend(produced);
            advanced = fact.id;
        }
        if advanced > cursor || !rows.is_empty() {
            let counts = feedback::record_swept(local, rows, advanced)
                .await
                .map_err(|error| error.to_string())?;
            report.inserted += counts.inserted;
            report.filled += counts.filled;
            cursor = advanced;
        }
        if report.held_at.is_some() || (facts.len() as i64) < BATCH {
            return Ok(report);
        }
    }
}
