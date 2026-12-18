//! The fact log worker: consumes `fact_log` in id order through two lanes.
//!
//! The **index lane** visits every new row once. It wakes the threads whose
//! standing triggers match (through the ordinary targeted wake path, so
//! dormancy, fencing, and mute rules apply) and decides whether any route
//! trigger matches, queueing the row for the route lane if one does. It never
//! runs a route, so a slow route cannot delay a thread wake.
//!
//! The **route lane** runs matched rows one at a time, in id order, each
//! under a timeout. It hands the channel submissions a row produces to the
//! channel routers: the addressed conversation's provider, or every provider
//! for an undirected sink.
//!
//! A source may also declare **addressee** fields: URIs naming who a row is
//! for (a post's mentions, a commented post's author, a project, an issue). The
//! index lane hands them and the matching clause consumers to the one
//! recipient resolver (`cairn_attention::wakes::recipients`), which merges
//! every route by stable recipient (a thread, never one of its sessions) at
//! the highest level any route reached it at, keeping every reason.
//!
//! Each recipient a row is owed to gets one **delivery receipt** per row,
//! unique per (fact, recipient), and the row is folded into that recipient's
//! pending wake for the source (`fact_log_wakes`) in the same transaction.
//! Wakes are **coalesced**: the tick delivers a wake once its settle window
//! closes, so a 30-file commit is one wake, not 30, rendered from its
//! receipts as one line per fact (bounded, the rest counted and pointed at).
//! The session a wake lands on is resolved at delivery.
//!
//! Route dispatch is at-most-once: a row the runner was dispatching when it
//! stopped becomes `interrupted` on restart and is never re-fired. Indexing
//! and wake delivery are idempotent instead, because receipts are: a row
//! caught mid-index is indexed again, and a wake caught mid-delivery is
//! delivered again, into the same message if its receipts were already bound
//! to one.

use crate::config::project_source_context::ProjectSourceContext;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use serde_json::Value;

use cairn_attention::message_render::{render_project_line, render_wake_lines};
use cairn_attention::push::Wake;
use cairn_attention::runtime::{DeliveryOutcome, DeliveryRequest};
use cairn_attention::wakes::{
    receipt_state, Admission, Candidate, Coverage, DeferUntil, FactAudience, NewReceipt, Reached,
    Reason, Receipt, ReceiptWrite, SourceRef, StableRecipient,
};

use super::log::{clauses_need_hydration, hydrate, stored_fact, Hydrated};
use super::{matches, Fact, FactRegistry, RouteContext};
use crate::models::DeliveryUrgency;
use crate::orchestrator::wakes::{
    render_rebuild_firing, Addressed, MutedDelivery, WakeSubscriptionState,
    ADDRESSED_FACT_REF_PREFIX, PASSIVE_PROJECT_FACT_REF_PREFIX, REBUILD_WAKE_KEY_PREFIX,
    SOURCE_KIND_FACT,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{route_state, FactRow, FactWake, WakeMatch, WakeWindow};

const INDEX_TICK: Duration = Duration::from_secs(2);
const PRUNE_EVERY: Duration = Duration::from_secs(3600);
const PRUNE_BATCH: i64 = 1000;
const MAX_RECORDED_WAKES: usize = 32;
const DAY_MS: i64 = 86_400_000;

/// The worker's bounds, from the workspace `eventLog` settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventLogPolicy {
    pub(crate) default_retention_ms: i64,
    pub(crate) retention_ms: HashMap<String, i64>,
    pub(crate) dispatch_timeout: Duration,
    pub(crate) max_dispatch_age_ms: i64,
    pub(crate) default_wake_settle_ms: i64,
    pub(crate) wake_settle_ms: HashMap<String, i64>,
    pub(crate) wake_max_window_ms: i64,
}

impl Default for EventLogPolicy {
    fn default() -> Self {
        Self {
            default_retention_ms: 30 * DAY_MS,
            retention_ms: HashMap::from([("file_changed".to_string(), 14 * DAY_MS)]),
            dispatch_timeout: Duration::from_secs(120),
            max_dispatch_age_ms: 15 * 60_000,
            default_wake_settle_ms: 30_000,
            wake_settle_ms: HashMap::from([("file_changed".to_string(), 60_000)]),
            wake_max_window_ms: 5 * 60_000,
        }
    }
}

impl EventLogPolicy {
    pub(crate) fn load(config_dir: &std::path::Path) -> Self {
        let settings = crate::config::settings::load_event_log_settings(config_dir);
        let mut policy = Self::default();
        let parse =
            |key: &str, value: &str| match cairn_core_base::duration::parse_duration_ms(value) {
                Ok(ms) if ms > 0 => Some(ms.min(i64::MAX as u64) as i64),
                _ => {
                    log::warn!("ignoring eventLog.{key} = {value:?}: not a positive duration");
                    None
                }
            };
        let per_source = |key: &str,
                          values: &HashMap<String, String>,
                          default: &mut i64,
                          by_source: &mut HashMap<String, i64>| {
            for (source, value) in values {
                let Some(ms) = parse(&format!("{key}.{source}"), value) else {
                    continue;
                };
                if source == "default" {
                    *default = ms;
                } else {
                    by_source.insert(source.clone(), ms);
                }
            }
        };
        per_source(
            "retention",
            &settings.retention,
            &mut policy.default_retention_ms,
            &mut policy.retention_ms,
        );
        per_source(
            "wakeSettle",
            &settings.wake_settle,
            &mut policy.default_wake_settle_ms,
            &mut policy.wake_settle_ms,
        );
        if let Some(ms) = settings
            .wake_max_window
            .as_deref()
            .and_then(|value| parse("wakeMaxWindow", value))
        {
            policy.wake_max_window_ms = ms;
        }
        if let Some(ms) = settings
            .dispatch_timeout
            .as_deref()
            .and_then(|value| parse("dispatchTimeout", value))
        {
            policy.dispatch_timeout = Duration::from_millis(ms as u64);
        }
        if let Some(ms) = settings
            .max_dispatch_age
            .as_deref()
            .and_then(|value| parse("maxDispatchAge", value))
        {
            policy.max_dispatch_age_ms = ms;
        }
        policy
    }

    /// The settle window and cap for a coalesced wake on `source`.
    pub(crate) fn wake_window(&self, source: &str) -> WakeWindow {
        WakeWindow {
            settle_ms: self
                .wake_settle_ms
                .get(source)
                .copied()
                .unwrap_or(self.default_wake_settle_ms),
            max_window_ms: self.wake_max_window_ms,
        }
    }
}

/// Start both lanes and the hourly prune. Started once per runner.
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
        // Pending wakes persist, so the first pass after a restart delivers
        // whatever came due while the runner was down.
        let pass = crate::orchestrator::base_advance::supervised_sweep_pass(async move {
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
        let pass = crate::orchestrator::base_advance::supervised_sweep_pass(async move {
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

/// Index every unindexed row. Returns how many rows it indexed.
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

/// Dispatch every queued row. Returns how many rows it claimed.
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

/// The canonical URI of one fact log row.
pub fn fact_row_uri(project_key: Option<&str>, id: i64) -> String {
    match project_key {
        Some(project) => cairn_uri::build_project_event_uri(project, id),
        None => cairn_uri::build_workspace_event_uri(id),
    }
}

/// The canonical URI of one fact log row, attributed to the row's project:
/// what dispatch binds as [`EVENT_FIELD`](super::EVENT_FIELD).
pub async fn event_uri(orch: &Orchestrator, row: &FactRow) -> String {
    fact_row_uri(project_key(orch, row).await.as_deref(), row.id)
}

pub async fn project_key(orch: &Orchestrator, row: &FactRow) -> Option<String> {
    let project_id = row.project_id.clone()?;
    orch.db
        .local
        .query_opt_text("SELECT key FROM projects WHERE id = ?1", (project_id,))
        .await
        .ok()
        .flatten()
        .or_else(|| {
            serde_json::from_str::<HashMap<String, Value>>(&row.fields_json)
                .ok()
                .and_then(|fields| fields.get("project")?.as_str().map(str::to_owned))
        })
}

/// The config source a fact's project selects (`None` for a project-less
/// fact). A project whose source cannot be resolved is an error: its rows
/// must not be matched against the workspace's routes alone.
pub(super) async fn project_source(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> Result<Option<ProjectSourceContext>, String> {
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, project_id)
        .await
        .map(Some)
}

async fn index_row(
    orch: &Orchestrator,
    policy: &EventLogPolicy,
    row: FactRow,
) -> Result<(), String> {
    let registry = FactRegistry::default();
    let Some(spec) = registry.source(&row.source) else {
        cairn_core_base::storage::set_index_outcome(
            &orch.db.local,
            row.id,
            route_state::UNMATCHED,
            Some("source is not in the fact registry"),
            None,
        )
        .await
        .map_err(|error| error.to_string())?;
        return Ok(());
    };
    let source = project_source(orch, row.project_id.as_deref()).await?;
    let routes =
        orch.fact_log
            .index
            .routes(&orch.config_dir, source.as_ref(), orch.services.clock.now())?;
    let consumers = orch.fact_log.index.threads(&orch.db.local).await?;
    let presence = super::log::presence_from_str(&row.presence);
    let stored = stored_fact(&row)?;
    // Jurisdiction reads only stored fields (`project` is always stored), so
    // a consumer outside it never forces hydration.
    let threads: Vec<&super::index::ThreadConsumer> = {
        let stored = Fact {
            source: &stored.source,
            fields: &stored.fields,
            presence,
        };
        consumers
            .get(&row.source)
            .into_iter()
            .flatten()
            .filter(|consumer| consumer.admits(&stored, row.project_id.as_deref()))
            .collect()
    };

    let actors = actor_recipients(orch, &row, spec, &stored.fields).await;
    let window = policy.wake_window(&row.source);
    let host: std::sync::Arc<dyn cairn_attention::runtime::RecipientHost> =
        std::sync::Arc::new(crate::attention_host::CoreRecipients);
    let mut recipients = cairn_attention::wakes::Audience::default();
    // The addressee field that first reached each recipient: what the
    // recipient's wake reads as.
    let mut via: BTreeMap<StableRecipient, &'static str> = BTreeMap::new();
    let mut unresolved = Vec::new();
    for field in spec.addressees {
        for uri in addressee_uris(&stored.fields, field) {
            let mut audience = fact_audience(&row, &actors);
            let db = match crate::orchestrator::wakes::addressed(&orch.db, &uri).await {
                Ok(Addressed::Issue { db, uri }) => {
                    audience.source = Some(SourceRef::issue(&uri));
                    db
                }
                // Only a project-wide notice reaches the whole project; any
                // other row that names its `/all` address is citing it.
                Ok(Addressed::Project { db, project_id })
                    if row.source == crate::project_notice::PROJECT_NOTICE =>
                {
                    audience.project = Some(project_id);
                    db
                }
                Ok(Addressed::Project { .. }) => continue,
                Ok(Addressed::Home(recipient)) => {
                    audience.offered.push((
                        recipient,
                        Reason::Addressed {
                            field: field.to_string(),
                        },
                        Wake::Wake,
                    ));
                    orch.db.local.clone()
                }
                Ok(Addressed::Nothing) => continue,
                Err(error) => {
                    unresolved.push(format!("{field} {uri}: {error}"));
                    continue;
                }
            };
            match cairn_attention::wakes::resolve_recipients(host.clone(), &db, &audience).await {
                Ok(found) => absorb(&mut recipients, &mut via, found, Some(field)),
                Err(error) => unresolved.push(format!("{field} {uri}: {error}")),
            }
        }
    }

    let needs_content = clauses_need_hydration(
        spec,
        routes
            .clauses_for(&row.source)
            .chain(threads.iter().map(|consumer| &consumer.clause)),
    );
    let mut note = (!unresolved.is_empty())
        .then(|| format!("unresolved addressees: {}", unresolved.join("; ")));
    let fact = if needs_content {
        match hydrate(orch, &row).await {
            Ok(Hydrated { fact, .. }) => fact,
            Err(error) => {
                let hydration = format!("matched without hydrated fields: {error}");
                note = Some(match note {
                    Some(earlier) => format!("{earlier}; {hydration}"),
                    None => hydration,
                });
                stored
            }
        }
    } else {
        stored
    };
    let candidate = Fact {
        source: &fact.source,
        fields: &fact.fields,
        presence,
    };

    // Standing triggers: each consumer has already applied its own `project`
    // test (`ThreadConsumer::admits`), so its reason is not jurisdictional.
    let mut triggered = fact_audience(&row, &actors);
    let census_only = row.source == crate::project_notice::PROJECT_NOTICE;
    for consumer in threads.iter().filter(|_| !census_only) {
        if !matches(std::slice::from_ref(&consumer.clause), &candidate) {
            continue;
        }
        let recipient =
            cairn_attention::wakes::stable_recipient_for_job(&orch.db.local, &consumer.job_id)
                .await?;
        triggered.offered.push((
            recipient,
            Reason::Trigger {
                consumer: consumer.clause_ref.clone(),
            },
            Wake::Wake,
        ));
    }
    if !triggered.offered.is_empty() {
        let found =
            cairn_attention::wakes::resolve_recipients(host.clone(), &orch.db.local, &triggered)
                .await?;
        absorb(&mut recipients, &mut via, found, None);
    }

    let muted = spec.muted;
    let mut wakes = Vec::new();
    for candidate in recipients.into_candidates() {
        let Some(candidate) = apply_clause_rows(orch, &row, muted, candidate).await else {
            continue;
        };
        let clause_ref = wake_clause(
            &row.source,
            &candidate,
            via.get(&candidate.recipient).copied(),
        );
        let field = via.get(&candidate.recipient).copied();
        fold_wake(
            orch, &mut wakes, &row, &candidate, clause_ref, field, window,
        )
        .await;
    }

    let state = if fact.is_route_generated() {
        route_state::ROUTE_GENERATED
    } else if routes
        .clauses_for(&row.source)
        .any(|clause| matches(std::slice::from_ref(clause), &candidate))
    {
        route_state::QUEUED
    } else {
        route_state::UNMATCHED
    };
    let wakes_json = (!wakes.is_empty())
        .then(|| serde_json::to_string(&wakes))
        .transpose()
        .map_err(|error| error.to_string())?;
    cairn_core_base::storage::set_index_outcome(
        &orch.db.local,
        row.id,
        state,
        note.as_deref(),
        wakes_json.as_deref(),
    )
    .await
    .map_err(|error| error.to_string())?;
    if state == route_state::QUEUED {
        orch.fact_log.route_notify.notify_one();
    }
    Ok(())
}

/// The audience one row's routes share: its project for jurisdiction, and
/// its own actors excluded.
fn fact_audience(row: &FactRow, actors: &[StableRecipient]) -> FactAudience {
    let mut audience = FactAudience::new(&row.source, Wake::Wake, Wake::Wake);
    audience.project_id = row.project_id.clone();
    audience.exclude.recipients = actors.to_vec();
    audience.exclude.jurisdiction = true;
    audience
}

/// Merge one resolution into the row's recipients, remembering the addressee
/// field that first reached each.
fn absorb(
    recipients: &mut cairn_attention::wakes::Audience,
    via: &mut BTreeMap<StableRecipient, &'static str>,
    found: Vec<Candidate>,
    field: Option<&'static str>,
) {
    for candidate in found {
        if let Some(field) = field {
            via.entry(candidate.recipient.clone()).or_insert(field);
        }
        for reached in candidate.reasons {
            recipients.offer(candidate.recipient.clone(), reached.reason, reached.level);
        }
    }
}

/// The clause a trigger or addressee reason is a subscription of.
fn reason_clause(source: &str, reason: &Reason) -> Option<String> {
    match reason {
        Reason::Trigger { consumer } => Some(consumer.clone()),
        Reason::Addressed { field } => Some(format!("{ADDRESSED_FACT_REF_PREFIX}{source}.{field}")),
        _ => None,
    }
}

/// Apply the recipient's own persisted rows on a trigger or addressee clause:
/// a muted row lowers only its own reason (to passive when the source rides
/// along, away entirely otherwise), and an unsubscribed row removes it. Every
/// other reason stands. `None` when no reason is left.
async fn apply_clause_rows(
    orch: &Orchestrator,
    row: &FactRow,
    muted: MutedDelivery,
    mut candidate: Candidate,
) -> Option<Candidate> {
    let job = match &candidate.recipient {
        StableRecipient::Job(job) => Some(job.clone()),
        StableRecipient::Thread(thread_id) => {
            let thread_id = thread_id.clone();
            orch.db
                .local
                .read(move |conn| {
                    let thread_id = thread_id.clone();
                    Box::pin(async move {
                        cairn_attention::wakes::thread_session_conn(conn, &thread_id).await
                    })
                })
                .await
                .ok()
                .flatten()
        }
    };
    if let Some(job) = job {
        let mut kept = Vec::with_capacity(candidate.reasons.len());
        for mut reached in std::mem::take(&mut candidate.reasons) {
            let Some(clause) = reason_clause(&row.source, &reached.reason) else {
                kept.push(reached);
                continue;
            };
            let state = crate::orchestrator::wakes::matching_subscription(
                &orch.db.local,
                &job,
                SOURCE_KIND_FACT,
                Some(&clause),
                &row.source,
            )
            .await
            .ok()
            .flatten()
            .map(|subscription| subscription.state);
            match state {
                Some(WakeSubscriptionState::Unsubscribed) => continue,
                Some(WakeSubscriptionState::Muted) if muted == MutedDelivery::Drop => continue,
                Some(WakeSubscriptionState::Muted) => reached.level = Wake::Passive,
                _ => {}
            }
            kept.push(reached);
        }
        candidate.reasons = kept;
        candidate.level = candidate
            .reasons
            .iter()
            .map(|reached| reached.level)
            .max()
            .unwrap_or(Wake::Passive);
    }
    (!candidate.reasons.is_empty()).then_some(candidate)
}

fn is_project_notice_receipt(receipt: &Receipt) -> bool {
    receipt
        .fact_key
        .strip_prefix("fact_log:")
        .and_then(|rest| rest.strip_prefix(crate::project_notice::PROJECT_NOTICE))
        .is_some_and(|rest| rest.starts_with(':'))
}

/// The clause a recipient's wake reads as: its loudest reason, an addressee
/// field before the project before a subscription or the parent edge before a
/// trigger on a tie, so the delivered line names the most specific route.
///
/// A project-wide notice's thread takes [`PASSIVE_PROJECT_FACT_REF_PREFIX`]
/// under the field that named the project, so a node can mute project-wide
/// notices on their own.
fn wake_clause(source: &str, candidate: &Candidate, field: Option<&str>) -> String {
    let rank = |reason: &Reason| match reason {
        Reason::Addressed { .. } => 0,
        Reason::Project => 1,
        Reason::Subscription { .. } => 2,
        Reason::Parent { .. } => 3,
        Reason::Trigger { .. } => 4,
        Reason::Backfilled { .. } => 5,
    };
    let loudest = candidate.reasons.iter().max_by(|a, b| {
        a.level
            .cmp(&b.level)
            .then(rank(&b.reason).cmp(&rank(&a.reason)))
    });
    let field = field.unwrap_or("addressee");
    match loudest {
        Some(Reached {
            reason: Reason::Trigger { consumer },
            ..
        }) => consumer.clone(),
        Some(Reached {
            reason: Reason::Addressed { field },
            ..
        }) => format!("{ADDRESSED_FACT_REF_PREFIX}{source}.{field}"),
        Some(Reached {
            reason: Reason::Project,
            ..
        }) => format!("{PASSIVE_PROJECT_FACT_REF_PREFIX}{source}.{field}"),
        Some(Reached {
            reason: Reason::Backfilled { clause },
            ..
        }) => clause.clone(),
        Some(Reached {
            reason: Reason::Subscription { .. } | Reason::Parent { .. },
            ..
        })
        | None => format!("{ADDRESSED_FACT_REF_PREFIX}{source}.{field}"),
    }
}

/// The recipients whose own write a row is: the job that minted it, and the
/// home the source's declared actor field names. Both are stable recipients,
/// so a thread that rotated sessions between mint and indexing is not handed
/// its own writing on the new session.
async fn actor_recipients(
    orch: &Orchestrator,
    row: &FactRow,
    spec: &super::SourceSpec,
    fields: &BTreeMap<String, Value>,
) -> Vec<StableRecipient> {
    let mut actors = Vec::new();
    if let Some(job) = &row.actor_job_id {
        match cairn_attention::wakes::stable_recipient_for_job(&orch.db.local, job).await {
            Ok(recipient) => actors.push(recipient),
            Err(error) => log::warn!("could not resolve actor job of fact {}: {error}", row.id),
        }
    }
    match actor_home_recipient(orch, spec, fields).await {
        Ok(Some(recipient)) if !actors.contains(&recipient) => actors.push(recipient),
        Ok(_) => {}
        Err(error) => log::warn!(
            "could not resolve the actor home of fact {}: {error}",
            row.id
        ),
    }
    actors
}

/// The home a fact's declared actor field names, resolved to the stable
/// recipient it is now: the one resolution both the index lane and a route's
/// message sink compare against, so two URI forms of one home are one actor.
/// `None` when the source declares no actor field or the fact's names no home.
pub(super) async fn actor_home_recipient(
    orch: &Orchestrator,
    spec: &super::SourceSpec,
    fields: &BTreeMap<String, Value>,
) -> Result<Option<StableRecipient>, String> {
    let Some(home) = spec
        .actor_home
        .and_then(|field| fields.get(field))
        .and_then(Value::as_str)
    else {
        return Ok(None);
    };
    crate::orchestrator::wakes::home_recipient_for_uri(&orch.db.local, home)
        .await
        .map_err(|error| format!("actor home {home}: {error}"))
}

/// The URIs one addressee field of a stored fact holds: a scalar or a list.
fn addressee_uris(fields: &BTreeMap<String, Value>, field: &str) -> Vec<String> {
    match fields.get(field) {
        Some(Value::String(uri)) => vec![uri.clone()],
        Some(Value::Array(uris)) => uris
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

/// The receipt key of a logged fact: its source and row. A row is one fact;
/// a transition-deduped source records a state that recurs as a new row, so
/// the row, not the identity, is what tells a recurrence from a re-index.
pub(crate) fn fact_log_key(row: &FactRow) -> String {
    format!("fact_log:{}:{}", row.source, row.id)
}

/// Write the receipt `row` owes `candidate`, fold the row into its pending
/// wake, and record both on the row.
async fn fold_wake(
    orch: &Orchestrator,
    wakes: &mut Vec<Value>,
    row: &FactRow,
    candidate: &Candidate,
    clause_ref: String,
    via: Option<&str>,
    window: WakeWindow,
) {
    let fact_key = fact_log_key(row);
    let matched = WakeMatch {
        recipient_key: candidate.recipient.key(),
        source: row.source.clone(),
        clause_ref,
        level: candidate.level.as_str().to_string(),
        project_id: row.project_id.clone(),
        row_id: row.id,
        at_ms: row.minted_at,
    };
    let new = NewReceipt {
        fact_key: &fact_key,
        candidate,
        project_id: row.project_id.as_deref(),
        fact_row_id: Some(row.id),
        fact_json: None,
    };
    let (action, wake) =
        match cairn_attention::wakes::queue_fact_receipt(&orch.db.local, &new, &matched, window)
            .await
        {
            Ok((ReceiptWrite::Consumed(_), wake)) => ("already delivered".to_string(), wake),
            Ok((_, wake)) => ("coalesced".to_string(), wake),
            Err(error) => (format!("failed: {error}"), None),
        };
    if wakes.len() >= MAX_RECORDED_WAKES {
        return;
    }
    let job = recipient_job(orch, &candidate.recipient).await;
    let home = match &job {
        Some(job) => cairn_core_base::jobs::queries::home_uri_for_job(&orch.db.local, job)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let mut record = serde_json::json!({
        "job": job.unwrap_or_else(|| candidate.recipient.key()),
        "recipient": candidate.recipient.key(),
        "uri": home,
        "action": action,
        "wake": wake,
        "level": candidate.level.as_str(),
        "reasons": candidate.reasons,
    });
    if let Some(via) = via {
        record["via"] = Value::String(via.to_string());
    }
    wakes.push(record);
}

/// The job a recipient reads as now: a thread's current session, or the job.
async fn recipient_job(orch: &Orchestrator, recipient: &StableRecipient) -> Option<String> {
    match recipient {
        StableRecipient::Job(job) => Some(job.clone()),
        StableRecipient::Thread(thread_id) => {
            let thread_id = thread_id.clone();
            orch.db
                .local
                .read(move |conn| {
                    let thread_id = thread_id.clone();
                    Box::pin(async move {
                        cairn_attention::wakes::thread_session_conn(conn, &thread_id).await
                    })
                })
                .await
                .ok()
                .flatten()
        }
    }
}

/// Deliver every coalesced wake due by `due_by_ms`. Returns how many it
/// claimed. Each wake is claimed before it is sent; a claim a restart caught
/// is delivered again, and its receipts keep that from delivering anything
/// twice.
pub async fn flush_due_wakes(orch: &Orchestrator, due_by_ms: i64) -> Result<usize, String> {
    flush_due_wakes_with(orch, due_by_ms, &|recipient, project_id| {
        wake_deferral(orch, recipient, project_id)
    })
    .await
}

/// The predicate the drain asks whether to wake a recipient yet.
pub(crate) type DeferralFn<'a> =
    dyn Fn(&StableRecipient, Option<&str>) -> Option<DeferUntil> + Send + Sync + 'a;

/// [`flush_due_wakes`] under a given deferral predicate.
pub async fn flush_due_wakes_with(
    orch: &Orchestrator,
    due_by_ms: i64,
    deferral: &DeferralFn<'_>,
) -> Result<usize, String> {
    let mut flushed = 0;
    // A wake requeued during this pass is not claimed again in it, so a
    // recipient that cannot take its wake yet never spins the pass.
    let mut seen = std::collections::HashSet::new();
    while let Some(wake) = cairn_core_base::storage::claim_due_fact_wake(
        &orch.db.local,
        due_by_ms,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?
    {
        if !seen.insert(wake.id) {
            cairn_core_base::storage::requeue_fact_wake(
                &orch.db.local,
                wake.id,
                chrono::Utc::now()
                    .timestamp_millis()
                    .saturating_add(WAKE_RETRY_MS),
            )
            .await
            .map_err(|error| error.to_string())?;
            break;
        }
        flushed += 1;
        match deliver_wake(orch, &wake, deferral).await {
            WakeSettlement::Finished { action, job_id } => {
                cairn_core_base::storage::finish_fact_wake(
                    &orch.db.local,
                    wake.id,
                    &action,
                    job_id.as_deref(),
                )
                .await
                .map_err(|error| error.to_string())?
            }
            WakeSettlement::Requeued { at_ms } => cairn_core_base::storage::requeue_fact_wake(
                &orch.db.local,
                wake.id,
                at_ms.max(due_by_ms.saturating_add(1)),
            )
            .await
            .map_err(|error| error.to_string())?,
        }
    }
    Ok(flushed)
}

/// How long a wake the recipient could not take waits before the next
/// attempt.
const WAKE_RETRY_MS: i64 = 30_000;

/// How long a receipt is held across a reversible refusal before it is
/// dropped. A held receipt is not polled: its wake is parked until the
/// horizon and brought due by the reversal itself ([`rearm_held_wakes`], on a
/// thread reopening). At the horizon it gets one last attempt, and a recipient
/// still not deliverable then drops it, the drop listed on its `/wakes`.
pub const HELD_HORIZON_MS: i64 = 7 * 24 * 60 * 60_000;

/// Bring due now the pending wakes that carry `recipient`'s held receipts: the
/// reversal they wait for (a thread reopened) has happened.
pub async fn rearm_held_wakes(orch: &Orchestrator, recipient: &StableRecipient) {
    let now = chrono::Utc::now().timestamp_millis();
    let rearmed = orch
        .db
        .local
        .execute(
            "UPDATE fact_log_wakes SET deliver_after = MIN(deliver_after, ?3)
              WHERE delivered_at IS NULL AND id IN (
                SELECT wake_id FROM delivery_receipts
                 WHERE recipient_kind = ?1 AND recipient_id = ?2 AND state = 'queued'
                   AND last_refusal IS NOT NULL AND wake_id IS NOT NULL)",
            cairn_db::turso::params![recipient.kind(), recipient.id(), now],
        )
        .await;
    match rearmed {
        Ok(0) => {}
        Ok(_) => orch.fact_log.notify.notify_one(),
        Err(error) => log::warn!(
            "could not re-arm held wakes of {}: {error}",
            recipient.key()
        ),
    }
}

/// Whether a receipt waits out a reversible refusal instead of being dropped:
/// a one-shot subscription's firing, which a closed thread keeps until it
/// reopens. Every other fact a closed recipient was owed is not resurrected.
fn waits_out_refusal(receipt: &Receipt) -> bool {
    receipt.fact_key.starts_with(REBUILD_WAKE_KEY_PREFIX)
}

/// Refuse a wake's receipts: those that wait out a reversible refusal stay
/// queued with the reason (listed on the recipient's `/wakes`) and the wake is
/// asked again later, up to [`HELD_HORIZON_MS`]; every other receipt, and a
/// held one past the horizon, is dropped and never resurrected.
async fn refuse(
    db: &cairn_core_base::storage::LocalDb,
    receipts: &[Receipt],
    why: &str,
    reversible: bool,
    job_id: Option<String>,
) -> WakeSettlement {
    let now = chrono::Utc::now().timestamp_millis();
    let (held, dropped): (Vec<&Receipt>, Vec<&Receipt>) = receipts
        .iter()
        .partition(|receipt| reversible && waits_out_refusal(receipt));
    let (held, expired): (Vec<&Receipt>, Vec<&Receipt>) = held
        .into_iter()
        .partition(|receipt| now.saturating_sub(receipt.created_at) < HELD_HORIZON_MS);
    let ids = |receipts: &[&Receipt]| -> Vec<String> {
        receipts.iter().map(|receipt| receipt.id.clone()).collect()
    };
    let _ = cairn_attention::wakes::close_receipts(db, &ids(&dropped), receipt_state::DROPPED, why)
        .await;
    if !expired.is_empty() {
        let expired = ids(&expired);
        let _ = cairn_attention::wakes::unbind_receipts(db, &expired).await;
        let reason = format!(
            "held {} days and never deliverable ({why}); dropped",
            HELD_HORIZON_MS / (24 * 60 * 60_000)
        );
        let _ =
            cairn_attention::wakes::close_receipts(db, &expired, receipt_state::DROPPED, &reason)
                .await;
    }
    if held.is_empty() {
        return finished("dropped", job_id);
    }
    // Parked until the first held receipt's horizon, unless the reversal
    // re-arms it sooner.
    let horizon = held
        .iter()
        .map(|receipt| receipt.created_at.saturating_add(HELD_HORIZON_MS))
        .min()
        .unwrap_or(now);
    let held = ids(&held);
    let _ = cairn_attention::wakes::unbind_receipts(db, &held).await;
    let _ = cairn_attention::wakes::note_receipt_refusal(db, &held, why).await;
    WakeSettlement::Requeued { at_ms: horizon }
}

/// What delivering one claimed wake left it as.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WakeSettlement {
    Finished {
        action: String,
        job_id: Option<String>,
    },
    /// Owed again at `at_ms`: its recipient could not take it yet, or more
    /// receipts joined it while it was being delivered.
    Requeued { at_ms: i64 },
}

fn finished(action: &str, job_id: Option<String>) -> WakeSettlement {
    WakeSettlement::Finished {
        action: action.to_string(),
        job_id,
    }
}

/// The urgency a receipt level delivers at.
fn urgency_for(level: Wake) -> DeliveryUrgency {
    match level {
        Wake::Passive => DeliveryUrgency::Passive,
        Wake::Wake => DeliveryUrgency::Queue,
        Wake::Interrupt => DeliveryUrgency::Interrupt,
    }
}

/// Deliver one claimed wake from its receipts.
///
/// 1. A receipt already bound to a message (an attempt a crash or a failure
///    left unsettled) re-settles exactly that message first, alone.
/// 2. Each queued receipt's project reasons are re-validated against the
///    recipient as it stands now; a receipt left with no reason is withdrawn.
/// 3. The recipient's current session is resolved now, never at indexing.
/// 4. The existing gates refuse a closed, fenced, cancelled or resolved
///    recipient, whose receipts are dropped and never resurrected.
/// 5. A deferral (startup recovery, the boot ramp) holds a waking receipt
///    without touching its level, until it clears or its deadline passes; a
///    busy recipient sees it passively at its next boundary, which delivers it.
/// 6. One message carries the receipts, under an id derived from the
///    recipient and the sorted fact keys, settled with its push and receipts
///    in one transaction (`parent_wake::deliver_direct`).
async fn deliver_wake(
    orch: &Orchestrator,
    wake: &FactWake,
    deferral: &DeferralFn<'_>,
) -> WakeSettlement {
    let now = chrono::Utc::now().timestamp_millis();
    let retry = WakeSettlement::Requeued {
        at_ms: now.saturating_add(WAKE_RETRY_MS),
    };
    let db = &orch.db.local;
    let Some(recipient) = StableRecipient::parse(&wake.recipient_key) else {
        return finished("failed: unknown recipient", None);
    };
    let receipts = match cairn_attention::wakes::receipts_for_wake(db, wake.id).await {
        Ok(receipts) => receipts,
        Err(error) => {
            log::warn!("wake {}: could not read its receipts: {error}", wake.id);
            return retry;
        }
    };
    if receipts.is_empty() {
        return finished("delivered", wake.job_id.clone());
    }

    if let Some(message_id) = receipts
        .iter()
        .find(|receipt| receipt.state == receipt_state::DELIVERING)
        .and_then(|receipt| receipt.message_id.clone())
    {
        let bound: Vec<_> = receipts
            .iter()
            .filter(|receipt| receipt.message_id.as_deref() == Some(message_id.as_str()))
            .cloned()
            .collect();
        let level = bound
            .iter()
            .map(|receipt| receipt.level)
            .max()
            .unwrap_or(Wake::Passive);
        return send_wake(orch, wake, &recipient, &bound, level, &message_id, false).await;
    }

    let mut owed = Vec::new();
    for receipt in receipts {
        let reasons = {
            let (recipient, reasons) = (recipient.clone(), receipt.reasons.clone());
            db.read(move |conn| {
                let (recipient, reasons) = (recipient.clone(), reasons.clone());
                Box::pin(async move {
                    cairn_attention::wakes::revalidate_reasons_conn(conn, &recipient, reasons).await
                })
            })
            .await
        };
        let reasons = match reasons {
            Ok(reasons) => reasons,
            Err(error) => {
                log::warn!("wake {}: could not re-validate a receipt: {error}", wake.id);
                return retry;
            }
        };
        let reasons = if is_project_notice_receipt(&receipt) {
            reasons
                .into_iter()
                .filter(|reached| reached.reason == Reason::Project)
                .collect()
        } else {
            reasons
        };
        if reasons.is_empty() {
            let _ = cairn_attention::wakes::close_receipts(
                db,
                std::slice::from_ref(&receipt.id),
                receipt_state::WITHDRAWN,
                "every reason it was owed for is gone",
            )
            .await;
            continue;
        }
        let level = reasons
            .iter()
            .map(|reached| reached.level)
            .max()
            .unwrap_or(Wake::Passive);
        if level != receipt.level || reasons != receipt.reasons {
            let _ = cairn_attention::wakes::relevel_receipt(db, &receipt.id, level, &reasons).await;
        }
        owed.push(cairn_attention::wakes::Receipt {
            level,
            reasons,
            ..receipt
        });
    }
    if owed.is_empty() {
        return finished("withdrawn", None);
    }
    // A receipt for a row this recipient was already told about at least as
    // loudly (a firing delivered beside its project notice, then the notice
    // indexed) was carried by that message; it is settled, not sent again.
    let mut uncovered = Vec::with_capacity(owed.len());
    for receipt in owed {
        match cairn_attention::wakes::receipt_coverage(db, &receipt).await {
            Ok(Coverage::Owed) => uncovered.push(receipt),
            Ok(Coverage::Covered(by)) => {
                let _ = cairn_attention::wakes::settle_covered_receipt(db, &receipt.id, &by).await;
            }
            // The sibling is bound to its message; a failed settlement keeps
            // it bound and retries at the wake retry, so ask no sooner.
            Ok(Coverage::InFlight) => return retry,
            Err(error) => {
                log::warn!(
                    "wake {}: could not judge a receipt's coverage: {error}",
                    wake.id
                );
                return retry;
            }
        }
    }
    let owed = uncovered;
    if owed.is_empty() {
        return finished("delivered", wake.job_id.clone());
    }
    let ids: Vec<String> = owed.iter().map(|receipt| receipt.id.clone()).collect();
    let level = owed
        .iter()
        .map(|receipt| receipt.level)
        .max()
        .unwrap_or(Wake::Passive);

    let job_id = match deliverable_job(orch, &recipient, level.wakes_idle()).await {
        Ok(Ok(job_id)) => job_id,
        Ok(Err(why)) => return refuse(db, &owed, why.describe(), why.is_reversible(), None).await,
        Err(error) => {
            let _ = cairn_attention::wakes::note_receipt_refusal(db, &ids, &error).await;
            return retry;
        }
    };
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .unwrap_or_else(|_| db.clone());
    match crate::messages::delivery::delivery_refusal(&owning, &job_id).await {
        Ok(Some(refusal)) => {
            use crate::messages::delivery::DeliveryRefusal;
            let reversible = !matches!(
                refusal,
                DeliveryRefusal::Superseded | DeliveryRefusal::WorkflowRuntime
            );
            return refuse(db, &owed, refusal.describe(), reversible, Some(job_id)).await;
        }
        Ok(None) => {}
        Err(error) => {
            let _ = cairn_attention::wakes::note_receipt_refusal(db, &ids, &error).await;
            return retry;
        }
    }
    if job_issue_is_resolved(&owning, &job_id).await {
        // A resolved issue can reopen, so a firing waits for it.
        return refuse(db, &owed, "its issue is resolved", true, Some(job_id)).await;
    }

    let mut passive_now = false;
    if level.wakes_idle() {
        let decision = cairn_attention::wakes::admit_wake(
            now,
            [deferral(&recipient, wake.project_id.as_deref())],
        );
        if let Admission::Defer(defer) = decision {
            let busy = crate::messages::delivery::head_turn_active(&owning, &job_id)
                .await
                .unwrap_or(false);
            if !busy {
                let _ = cairn_attention::wakes::note_receipt_refusal(
                    db,
                    &ids,
                    &format!("deferred: {}", defer.reason),
                )
                .await;
                return WakeSettlement::Requeued {
                    at_ms: cairn_attention::wakes::deferral_recheck_at(now, &defer),
                };
            }
            passive_now = true;
        }
    }
    let mut keys: Vec<&str> = owed
        .iter()
        .map(|receipt| receipt.fact_key.as_str())
        .collect();
    keys.sort_unstable();
    let message_id = cairn_attention::wakes::delivery_message_id(&recipient, &keys);
    if let Err(error) = cairn_attention::wakes::bind_receipts(db, &ids, &message_id).await {
        log::warn!("wake {}: could not bind its receipts: {error}", wake.id);
        return retry;
    }
    let bound: Vec<_> = owed
        .into_iter()
        .map(|receipt| cairn_attention::wakes::Receipt {
            state: receipt_state::DELIVERING.to_string(),
            message_id: Some(message_id.clone()),
            ..receipt
        })
        .collect();
    send_wake(
        orch,
        wake,
        &recipient,
        &bound,
        level,
        &message_id,
        passive_now,
    )
    .await
}

/// Settle one message carrying `bound` receipts, then requeue the wake if
/// receipts joined it meanwhile, so they go in a later message alone.
async fn send_wake(
    orch: &Orchestrator,
    wake: &FactWake,
    recipient: &StableRecipient,
    bound: &[cairn_attention::wakes::Receipt],
    level: Wake,
    message_id: &str,
    passive_now: bool,
) -> WakeSettlement {
    let db = &orch.db.local;
    let now = chrono::Utc::now().timestamp_millis();
    let ids: Vec<String> = bound.iter().map(|receipt| receipt.id.clone()).collect();
    let job_id = match deliverable_job(orch, recipient, level.wakes_idle()).await {
        Ok(Ok(job_id)) => job_id,
        Ok(Err(why)) => return refuse(db, bound, why.describe(), why.is_reversible(), None).await,
        Err(_) => {
            return WakeSettlement::Requeued {
                at_ms: now.saturating_add(WAKE_RETRY_MS),
            }
        }
    };
    let text = wake_message(orch, wake, bound).await;
    let urgency = if passive_now {
        DeliveryUrgency::Passive
    } else {
        urgency_for(level)
    };
    let mut request = DeliveryRequest::new(
        &job_id,
        &text.message,
        urgency,
        crate::execution::jobs::WakeCause::System,
    );
    request.sender = text.sender.as_deref();
    request.message_id = Some(message_id);
    request.receipts = &ids;
    match crate::orchestrator::parent_wake::deliver_direct(orch, request).await {
        DeliveryOutcome::Persisted { job_id, .. } | DeliveryOutcome::Launched { job_id } => {
            let left = cairn_attention::wakes::receipts_for_wake(db, wake.id)
                .await
                .map(|receipts| !receipts.is_empty())
                .unwrap_or(false);
            if left {
                return WakeSettlement::Requeued { at_ms: now };
            }
            // A passive line rides along with the recipient's next run.
            let action = if urgency == DeliveryUrgency::Passive {
                "suppressed"
            } else {
                "delivered"
            };
            finished(action, Some(job_id))
        }
        // A settlement refusal carries no type to judge reversibility by; the
        // reversible refusals (a closed thread, no session) were caught by
        // `deliverable_job`'s typed gate above, so this one is final.
        DeliveryOutcome::Refused(why) => refuse(db, bound, &why, false, Some(job_id)).await,
        DeliveryOutcome::Failed(why) => {
            log::warn!("wake {} to {}: {why}", wake.id, recipient.key());
            WakeSettlement::Requeued {
                at_ms: now.saturating_add(WAKE_RETRY_MS),
            }
        }
    }
}

/// The job a delivery to `recipient` lands on now, in the recipient's own
/// database: a thread's newest session, established when it has none and the
/// delivery would wake it, or the job itself.
async fn deliverable_job(
    orch: &Orchestrator,
    recipient: &StableRecipient,
    establish: bool,
) -> Result<Result<String, cairn_attention::wakes::Undeliverable>, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, recipient.id())
        .await
        .map_err(|error| error.to_string())?;
    let recipient = recipient.clone();
    db.write(move |conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            cairn_attention::wakes::deliverable_job_conn(
                std::sync::Arc::new(crate::attention_host::CoreRecipients),
                conn,
                &recipient,
                establish,
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Whether the job belongs to a merged or closed issue. Fails closed.
async fn job_issue_is_resolved(db: &cairn_core_base::storage::LocalDb, job_id: &str) -> bool {
    use cairn_attention::runtime::RecipientHost;
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            crate::attention_host::CoreRecipients
                .job_issue_is_resolved(conn, &job_id)
                .await
        })
    })
    .await
    .unwrap_or(true)
}

/// Whether to wake `recipient` yet: the one deferral seam the drain asks.
///
/// Every source is bounded, so a predicate that never clears still admits at
/// its deadline. While the runner's startup recovery has not finished, a
/// wake waits for it, at most until the end of the boot ramp horizon. While
/// the boot ramp's spawn window is full, a wake that would launch another
/// process waits for a slot, bounded the same way. Only an authenticated
/// direct operator message is not deferred, and it never comes through here:
/// it is a direct delivery, not a fact.
pub(crate) fn wake_deferral(
    orch: &Orchestrator,
    _recipient: &StableRecipient,
    _project_id: Option<&str>,
) -> Option<DeferUntil> {
    let deadline_ms = orch
        .boot_at
        .saturating_mul(1000)
        .saturating_add(crate::execution::jobs::BOOT_RAMP_HORIZON.as_millis() as i64);
    if !orch.startup_readiness.is_ready() {
        return Some(DeferUntil {
            deadline_ms,
            reason: "startup recovery has not finished".to_string(),
        });
    }
    if crate::execution::jobs::boot_ramp_active(orch) && orch.private_lanes.spawn_window().is_full()
    {
        return Some(DeferUntil {
            deadline_ms,
            reason: "the boot ramp's spawn window is full".to_string(),
        });
    }
    None
}

/// What one wake says, and who says it.
struct WakeText {
    message: String,
    /// The writer, when every line is a project-wide notice one writer sent:
    /// the direct is persisted from them, so every surface names who wrote
    /// it. `None` sends it as the system's.
    sender: Option<String>,
}

/// A wake's message, rendered from the receipts it carries: one line per fact
/// (a recipient's receipts for one row are one fact, at their loudest), then
/// the writing the newest post row points at.
///
/// A project-wide notice that reached the recipient through its project reads
/// as a project line, and so does a rebuild firing beside its boot's rebuild
/// notice. A firing with no notice reads in its own words, and any other row
/// as an `[Event]` line. Past
/// [`cairn_attention::message_render::MAX_WAKE_LINES`] the rest is counted and
/// pointed at: the events view holding the wake's rows.
async fn wake_message(orch: &Orchestrator, wake: &FactWake, receipts: &[Receipt]) -> WakeText {
    use crate::orchestrator::wakes::{POST_COMMENTED, POST_CREATED};
    let mut groups: Vec<(Option<i64>, Vec<&Receipt>)> = Vec::new();
    for receipt in receipts {
        let joined = receipt
            .fact_row_id
            .and_then(|row| groups.iter().position(|(id, _)| *id == Some(row)));
        match joined {
            Some(at) => groups[at].1.push(receipt),
            None => groups.push((receipt.fact_row_id, vec![receipt])),
        }
    }
    let mut lines = Vec::with_capacity(groups.len());
    let mut authors = std::collections::BTreeSet::new();
    let mut all_notices = !groups.is_empty();
    let mut backfilled = false;
    let mut newest_post: Option<FactRow> = None;
    for (row_id, group) in &groups {
        backfilled |= group.iter().any(|receipt| {
            receipt
                .reasons
                .iter()
                .any(|reached| matches!(reached.reason, Reason::Backfilled { .. }))
        });
        let firing = group
            .iter()
            .find(|receipt| receipt.fact_key.starts_with(REBUILD_WAKE_KEY_PREFIX))
            .and_then(|receipt| receipt.fact_json.as_deref())
            .and_then(render_rebuild_firing);
        let row = match row_id {
            Some(id) => cairn_core_base::storage::get_fact(&orch.db.local, *id)
                .await
                .ok()
                .flatten(),
            None => None,
        };
        let Some(row) = row else {
            all_notices = false;
            lines.push(firing.unwrap_or_else(|| {
                format!("[Event] {} (no longer in the event log)", group[0].fact_key)
            }));
            continue;
        };
        let uri = fact_row_uri(project_key(orch, &row).await.as_deref(), row.id);
        let summary = row.summary.as_deref().unwrap_or(row.identity.as_str());
        let framed = firing.is_some() || project_reached(group);
        match row_notice(&row) {
            Some(notice) if framed => {
                lines.push(render_project_line(
                    &notice.project,
                    &notice.kind,
                    notice.author.as_deref(),
                    summary,
                    &uri,
                ));
                authors.insert(notice.author);
            }
            _ => {
                all_notices = false;
                lines.push(
                    firing.unwrap_or_else(|| format!("[Event] {summary} ({}): {uri}", row.source)),
                );
            }
        }
        let post = matches!(row.source.as_str(), POST_CREATED | POST_COMMENTED);
        if post && newest_post.as_ref().is_none_or(|newest| newest.id < row.id) {
            newest_post = Some(row);
        }
    }
    // Only an address is a sender: a notice the operator sent names them in
    // its line and is delivered as the system's, never as operator input.
    let sender = (all_notices && authors.len() == 1)
        .then(|| authors.into_iter().next().flatten())
        .flatten()
        .filter(|author| author.starts_with("cairn://"));
    let more_link = events_range_uri(orch, wake).await;
    // A wake pending before receipts carries its rows under one receipt.
    let hidden = if backfilled {
        usize::try_from(wake.count)
            .unwrap_or_default()
            .saturating_sub(groups.len())
    } else {
        0
    };
    let mut message = render_wake_lines(&lines, hidden, &more_link);
    if let Some(row) = newest_post {
        if let Some(body) =
            crate::orchestrator::wakes::render_post_wake(&orch.db.local, &row.record_ref).await
        {
            message = format!("{message}\n\n{body}");
        }
    }
    WakeText { message, sender }
}

/// Whether the project is what reaches the recipient with a fact's receipts,
/// as loudly as anything. Not when a louder route reached it, or a direct
/// address at the same level, so the line names the route that actually woke
/// it.
fn project_reached(receipts: &[&Receipt]) -> bool {
    let reasons = || receipts.iter().flat_map(|receipt| receipt.reasons.iter());
    let Some(loudest) = reasons().map(|reached| reached.level).max() else {
        return false;
    };
    let mut project = false;
    for reached in reasons().filter(|reached| reached.level == loudest) {
        match &reached.reason {
            Reason::Addressed { .. } => return false,
            Reason::Project => project = true,
            _ => {}
        }
    }
    project
}

/// What a project-wide notice row says about itself.
struct RowNotice {
    project: String,
    kind: String,
    author: Option<String>,
}

/// The project-wide notice a row is, when its source is `project_notice`.
fn row_notice(row: &FactRow) -> Option<RowNotice> {
    if row.source != crate::project_notice::PROJECT_NOTICE {
        return None;
    }
    let fields: BTreeMap<String, Value> = serde_json::from_str(&row.fields_json).ok()?;
    let text = |key: &str| fields.get(key).and_then(Value::as_str).map(str::to_owned);
    Some(RowNotice {
        project: text("project")?,
        kind: text("kind")?,
        author: text("author"),
    })
}

/// The events view holding every row a wake folded.
async fn events_range_uri(orch: &Orchestrator, wake: &FactWake) -> String {
    let project = match wake.project_id.clone() {
        Some(id) => orch
            .db
            .local
            .query_opt_text("SELECT key FROM projects WHERE id = ?1", (id,))
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let events = match project.as_deref() {
        Some(key) => cairn_uri::build_project_events_uri(key),
        None => cairn_uri::build_workspace_events_uri(),
    };
    format!(
        "{events}?source={}&from={}&to={}",
        wake.source, wake.first_row_id, wake.last_row_id
    )
}

/// One standing trigger clause of a thread, evaluated against one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClauseVerdict {
    pub clause_ref: String,
    /// Why the row would not wake the thread through this clause; empty when
    /// it would.
    pub reasons: Vec<String>,
}

/// Evaluate the standing triggers of the thread at `home_uri` on `row`'s
/// source exactly as the index lane would: the same consumers, hydration,
/// scope rule, and matcher, so a reason given here is the reason the lane
/// acted on. Empty when the thread has no trigger on the row's source.
pub async fn explain_thread_triggers(
    orch: &Orchestrator,
    row: &FactRow,
    home_uri: &str,
) -> Result<Vec<ClauseVerdict>, String> {
    let consumers = orch.fact_log.index.threads(&orch.db.local).await?;
    let mut own = Vec::new();
    for consumer in consumers.get(&row.source).into_iter().flatten() {
        let home =
            cairn_core_base::jobs::queries::home_uri_for_job(&orch.db.local, &consumer.job_id)
                .await
                .map_err(|error| error.to_string())?;
        if home.as_deref() == Some(home_uri) {
            own.push(consumer);
        }
    }
    if own.is_empty() {
        return Ok(Vec::new());
    }
    let registry = FactRegistry::default();
    let needs_content = registry.source(&row.source).is_some_and(|spec| {
        clauses_need_hydration(spec, own.iter().map(|consumer| &consumer.clause))
    });
    let fact = if needs_content {
        match hydrate(orch, row).await {
            Ok(Hydrated { fact, .. }) => fact,
            Err(_) => stored_fact(row)?,
        }
    } else {
        stored_fact(row)?
    };
    let actors = match registry.source(&row.source) {
        Some(spec) => actor_recipients(orch, row, spec, &stored_fact(row)?.fields).await,
        None => Vec::new(),
    };
    let candidate = Fact {
        source: &fact.source,
        fields: &fact.fields,
        presence: super::log::presence_from_str(&row.presence),
    };
    // The consumers whose thread is an actor of the row.
    let mut consumer_threads = std::collections::HashSet::new();
    for consumer in &own {
        if let Ok(recipient) =
            cairn_attention::wakes::stable_recipient_for_job(&orch.db.local, &consumer.job_id).await
        {
            if actors.contains(&recipient) {
                consumer_threads.insert(consumer.job_id.clone());
            }
        }
    }
    Ok(own
        .into_iter()
        .map(|consumer| {
            let mut reasons = super::explain_clause(
                &consumer.clause,
                &candidate,
                Some(&consumer.scope(row.project_id.as_deref())),
            );
            let own = row.actor_job_id.as_deref() == Some(consumer.job_id.as_str())
                || actors.iter().any(|actor| match actor {
                    StableRecipient::Job(job) => *job == consumer.job_id,
                    StableRecipient::Thread(_) => consumer_threads.contains(&consumer.job_id),
                });
            if own {
                reasons.insert(
                    0,
                    "the row is the thread's own write, which never wakes it".into(),
                );
            }
            ClauseVerdict {
                clause_ref: consumer.clause_ref.clone(),
                reasons,
            }
        })
        .collect())
}

/// The addressee field through which `row` names the home at `home_uri`, if
/// it names it at all. Such a home is woken by the row itself, whatever its
/// standing triggers say, subject to the same actor and jurisdiction rules.
pub async fn addressed_via(
    orch: &Orchestrator,
    row: &FactRow,
    home_uri: &str,
) -> Result<Option<&'static str>, String> {
    let registry = FactRegistry::default();
    let Some(spec) = registry.source(&row.source) else {
        return Ok(None);
    };
    let stored = stored_fact(row)?;
    let Some(home) =
        crate::orchestrator::wakes::home_recipient_for_uri(&orch.db.local, home_uri).await?
    else {
        return Ok(None);
    };
    let host: std::sync::Arc<dyn cairn_attention::runtime::RecipientHost> =
        std::sync::Arc::new(crate::attention_host::CoreRecipients);
    for field in spec.addressees {
        for uri in addressee_uris(&stored.fields, field) {
            let mut audience = FactAudience::new(&row.source, Wake::Wake, Wake::Wake);
            let db = match crate::orchestrator::wakes::addressed(&orch.db, &uri).await? {
                Addressed::Home(recipient) => {
                    if recipient == home {
                        return Ok(Some(field));
                    }
                    continue;
                }
                Addressed::Issue { db, uri } => {
                    audience.source = Some(SourceRef::issue(&uri));
                    db
                }
                Addressed::Project { db, project_id }
                    if row.source == crate::project_notice::PROJECT_NOTICE =>
                {
                    audience.project = Some(project_id);
                    db
                }
                Addressed::Project { .. } | Addressed::Nothing => continue,
            };
            let found =
                cairn_attention::wakes::resolve_recipients(host.clone(), &db, &audience).await?;
            if found.iter().any(|candidate| candidate.recipient == home) {
                return Ok(Some(field));
            }
        }
    }
    Ok(None)
}

/// Dispatch one claimed row; returns the state and note it settles in.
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
    // The submissions live outside the timed future: a timeout cancels the
    // route that hung, not the deliveries the routes before it prepared.
    let mut submissions = Vec::new();
    let event = event_uri(orch, &row).await;
    let result = tokio::time::timeout(
        timeout,
        super::dispatcher::dispatch_row(
            orch,
            &hydrated.fact,
            hydrated.presence,
            RouteContext {
                project_id: row.project_id.as_deref(),
                project_path: source.as_ref().map(|source| source.checkout.as_path()),
                event: Some(super::LoggedEvent {
                    id: row.id,
                    uri: &event,
                }),
            },
            &routes,
            &mut submissions,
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
    let handover = hand_over(orch, submissions).await;
    match (result, handover) {
        (Ok(()), Ok(())) => (route_state::DONE, None),
        (Err(error), _) | (Ok(()), Err(error)) => (route_state::FAILED, Some(error)),
    }
}

/// Give each channel submission to the channel routers. A sink addressed to
/// one conversation reaches that conversation's provider (the channel runtime
/// filters on the destination); an undirected sink reaches every provider.
/// Each provider's router gates, defers, delivers, and journals its own copy.
async fn hand_over(
    orch: &Orchestrator,
    submissions: Vec<super::ChannelSubmission>,
) -> Result<(), String> {
    for submission in submissions {
        if let Err(submission) = crate::channels::submit_route(submission) {
            super::record_channel_outcome(
                orch,
                &submission,
                Err("channel runtime is unavailable".into()),
            )
            .await?;
        }
    }
    Ok(())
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
    // A settled receipt is history once its fact is: the default retention.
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
    // The records `ingress` rows point at keep the rows' own retention.
    let ingress_cutoff = now.saturating_sub(
        policy
            .retention_ms
            .get("ingress")
            .copied()
            .unwrap_or(policy.default_retention_ms),
    );
    while crate::ingress::prune_events(&orch.db.local, ingress_cutoff, PRUNE_BATCH).await?
        == PRUNE_BATCH as u64
    {
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// Run both lanes until neither has work left, delivering every pending wake
/// as though its window had closed. Tests mint, then drain.
#[cfg(any(test, feature = "test-utils"))]
pub async fn drain_fact_log(orch: &Orchestrator) {
    drain_fact_log_within(orch, EventLogPolicy::default().dispatch_timeout).await;
}

/// [`drain_fact_log`] with the route lane bounded by `dispatch_timeout`.
#[cfg(any(test, feature = "test-utils"))]
pub async fn drain_fact_log_within(orch: &Orchestrator, dispatch_timeout: Duration) {
    let policy = EventLogPolicy {
        dispatch_timeout,
        ..EventLogPolicy::default()
    };
    // Bounded: a wake whose recipient never takes it is requeued forever, and
    // a drain that treats every wake as due would otherwise never settle.
    for _ in 0..64 {
        let indexed = index_pass(orch, &policy).await.expect("index pass");
        let routed = route_pass(orch, &policy).await.expect("route pass");
        let flushed = flush_due_wakes(orch, i64::MAX).await.expect("wake flush");
        if indexed == 0 && routed == 0 && flushed == 0 {
            return;
        }
    }
}

/// A project with an issue node that writes files and a thread that watches.
#[cfg(any(test, feature = "test-utils"))]
pub mod fixture {
    use std::path::Path;
    use std::sync::Arc;

    use crate::orchestrator::Orchestrator;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};

    pub const SQL: &str = "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',42,'Target','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','build','i','p','running',1,1);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES('writer','e','i','p','running','builder','builder',1,1);
         INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t','p','ui','active',1,1);
         INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher','t','p','running','thread',1,1);
         INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher-run','watcher','running',1,1);";

    pub async fn orchestrator(
        temp: &Path,
        routes: &[(&str, &str)],
    ) -> (Orchestrator, Arc<LocalDb>) {
        orchestrator_with(temp, routes, TestServicesBuilder::new()).await
    }

    /// [`orchestrator`] over the given services, for a test that needs a git
    /// or HTTP mock of its own.
    pub async fn orchestrator_with(
        temp: &Path,
        routes: &[(&str, &str)],
        services: TestServicesBuilder,
    ) -> (Orchestrator, Arc<LocalDb>) {
        orchestrator_with_ports(
            temp,
            routes,
            services,
            crate::surface_testing::surface_ports(),
        )
        .await
    }

    /// [`orchestrator_with`] over the given surface hosts, for a test whose
    /// flow reaches a surface (such as the pull-request host) in the
    /// background.
    pub async fn orchestrator_with_ports(
        temp: &Path,
        routes: &[(&str, &str)],
        services: TestServicesBuilder,
        ports: crate::surface_ports::SurfacePorts,
    ) -> (Orchestrator, Arc<LocalDb>) {
        let config = temp.join("config");
        // A bare config dir: no pack sync runs here, so the only routes are
        // the ones each test declares.
        std::fs::create_dir_all(config.join("routes")).unwrap();
        for (name, body) in routes {
            std::fs::write(config.join(format!("routes/{name}.yaml")), body).unwrap();
        }
        let db = Arc::new(
            migrated_test_db(&format!(
                "fact-log-{}.db",
                temp.file_name().unwrap().to_string_lossy()
            ))
            .await,
        );
        db.execute_batch(SQL).await.unwrap();
        let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(services.build()),
            config,
            ports,
        )
        .boot_at(0)
        .build();
        (orch, db)
    }

    /// Give `job` the thread standing triggers in `triggers` (JSON clauses).
    pub async fn standing_triggers(db: &LocalDb, job: &str, triggers: &str) {
        let triggers: Vec<crate::routes::TriggerClause> = serde_json::from_str(triggers).unwrap();
        let job = job.to_string();
        db.write(move |conn| {
            let triggers = triggers.clone();
            let job = job.clone();
            Box::pin(async move {
                crate::orchestrator::wakes::rebuild_derived_thread_subscriptions_conn(
                    conn, &job, &triggers,
                )
                .await
            })
        })
        .await
        .unwrap();
    }

    /// Record one agent write the way the write handler does and wait for its
    /// fact to land. Returns the `file_changes` id.
    pub async fn agent_write(
        orch: &Orchestrator,
        db: &Arc<LocalDb>,
        job: &str,
        path: &str,
    ) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        db.execute(
            "INSERT INTO file_changes(id,job_id,file_path,status,additions,deletions,previous_path,created_at) VALUES(?1,?2,?3,'modified',12,3,NULL,1)",
            (id.clone(), job.to_string(), path.to_string()),
        )
        .await
        .unwrap();
        crate::routes::file_changes::spawn_file_changed_mint(
            orch,
            db.clone(),
            crate::routes::file_changes::RecordedFileChange {
                id: id.clone(),
                job_id: job.to_string(),
                path: path.to_string(),
                previous_path: None,
                status: "modified".into(),
                additions: 12,
                deletions: 3,
            },
        );
        let identity = format!("file-change:{id}");
        for _ in 0..500 {
            if db
                .query_opt_i64(
                    "SELECT 1 FROM fact_log WHERE identity = ?1",
                    (identity.clone(),),
                )
                .await
                .unwrap()
                .is_some()
            {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the file_changed fact for {path} was never minted");
    }

    use std::time::Duration;
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "worker_posts_tests.rs"]
pub mod posts_tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod posts_testing {
    pub use super::fixture::*;
    use super::*;
    use crate::models::{CreatePost, CreatePostComment, Post, PostComment};
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    };
    use cairn_core_base::storage::{LocalDb, RowExt};

    pub const FEED: &str = r#"{"fact":"post_created"}"#;

    pub const WRITER_HOME: &str = "cairn://p/cairn/42/1/builder";

    /// Beside the fixture's `writer` node and `ui` thread (`watcher`): a run for
    /// the writer, two more threads in `cairn` (`other` is `watcher2`, `feed` is
    /// `reader`), and a project `other` whose `ui` thread is `outsider`.
    pub async fn homes(db: &LocalDb) {
        db.execute_batch(
            "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('writer-run','writer','running',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t2','p','other','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher2','t2','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher2-run','watcher2','running',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t3','p','feed','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('reader','t3','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('reader-run','reader','running',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('tq','q','ui','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('outsider','tq','q','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('outsider-run','outsider','running',1,1);",
        )
        .await
        .unwrap();
    }

    pub fn agent(node: &str) -> (PrincipalRef, AppearanceSnapshot) {
        let run = "d575806b-1a4d-4a1e-9b0e-2f3c4d5e6f70";
        let author = PrincipalRef::Agent {
            node: node.to_string(),
            run_id: Some(run.to_string()),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some(run.to_string()),
            None,
            VerificationStrength::new("session-bound").unwrap(),
            900,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::ResourcePatch,
            Address::Resource {
                node: node.to_string(),
            },
            verification,
            900,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None).unwrap();
        (author, appearance)
    }

    pub fn human() -> (PrincipalRef, AppearanceSnapshot) {
        let author = PrincipalRef::Human {
            issuer: "https://identity.example".to_string(),
            subject: "operator".to_string(),
            organization: None,
        };
        let verification = VerificationRecord::new(
            VerificationMethod::JwtOperator,
            VerificationStatus::Verified,
            Some("https://identity.example".to_string()),
            Some("operator".to_string()),
            None,
            None,
            VerificationStrength::new("strong").unwrap(),
            900,
            vec![cairn_common::identity::ProofAlgorithm::Ed25519],
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedOperator,
            Address::Invoke { origin: None },
            verification,
            900,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None).unwrap();
        (author, appearance)
    }

    /// Write a post the way the write sites do: the row, then its fact.
    pub async fn post(
        orch: &Orchestrator,
        project: Option<&str>,
        title: &str,
        content: &str,
        (author, appearance): (PrincipalRef, AppearanceSnapshot),
        actor: Option<&str>,
    ) -> Post {
        let post = orch
            .db
            .local
            .create_post(CreatePost {
                project_id: project.map(str::to_owned),
                title: Some(title.to_string()),
                content: content.to_string(),
                author,
                appearance,
            })
            .await
            .unwrap();
        let event = crate::orchestrator::wakes::mint_post_created(orch, &post, actor)
            .await
            .unwrap()
            .expect("a new post mints a row");
        let id = orch
            .db
            .local
            .query_opt_i64(
                "SELECT id FROM fact_log WHERE identity = ?1",
                (format!("cairn://posts/{}", post.id),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(event.ends_with(&format!("/events/{id}")), "{event}");
        post
    }

    pub async fn comment(
        orch: &Orchestrator,
        post: &Post,
        content: &str,
        (author, appearance): (PrincipalRef, AppearanceSnapshot),
        actor: Option<&str>,
    ) -> PostComment {
        let comment = orch
            .db
            .local
            .create_post_comment(CreatePostComment {
                post_id: post.id,
                content: content.to_string(),
                author,
                appearance,
            })
            .await
            .unwrap();
        crate::orchestrator::wakes::mint_post_commented(orch, post, &comment, actor)
            .await
            .unwrap()
            .expect("a new comment mints a row");
        comment
    }

    pub fn post_uri(post: &Post) -> String {
        format!("cairn://posts/{}", post.id)
    }

    pub async fn row_of(db: &LocalDb, identity: &str) -> FactRow {
        let id = db
            .query_opt_i64(
                "SELECT id FROM fact_log WHERE identity = ?1",
                (identity.to_string(),),
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("no fact row for {identity}"));
        cairn_core_base::storage::get_fact(db, id)
            .await
            .unwrap()
            .unwrap()
    }

    pub fn fields(row: &FactRow) -> BTreeMap<String, Value> {
        serde_json::from_str(&row.fields_json).unwrap()
    }

    /// Who a row woke, as `(job, via)` sorted by job: `via` names the addressee
    /// field that reached a job, `None` a standing trigger.
    pub async fn woke(db: &LocalDb, identity: &str) -> Vec<(String, Option<String>)> {
        let wakes: Vec<Value> = row_of(db, identity)
            .await
            .wakes_json
            .map(|json| serde_json::from_str(&json).unwrap())
            .unwrap_or_default();
        let mut woke: Vec<(String, Option<String>)> = wakes
            .iter()
            .map(|wake| {
                assert_eq!(wake["action"], "coalesced", "{wake}");
                (
                    wake["job"].as_str().unwrap().to_owned(),
                    wake["via"].as_str().map(str::to_owned),
                )
            })
            .collect();
        woke.sort();
        woke
    }

    pub fn job(name: &str, via: Option<&str>) -> (String, Option<String>) {
        (name.to_string(), via.map(str::to_owned))
    }

    pub async fn events_received(db: &LocalDb, run: &str) -> Vec<String> {
        db.query_all(
            "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) AND content LIKE '[Event]%' ORDER BY rowid",
            (run.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    pub async fn watch_posts(db: &LocalDb, job: &str) {
        crate::orchestrator::wakes::subscribe(
            db,
            job,
            "fact",
            Some(FEED),
            Some(&["post_created".to_string()]),
            "agent",
        )
        .await
        .unwrap();
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "worker_ambient_tests.rs"]
pub mod ambient_tests;

#[cfg(any(test, feature = "test-utils"))]
#[path = "worker_post_relevance_tests.rs"]
pub mod post_relevance_tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod post_relevance_testing {
    use super::posts_testing::post;
    use super::*;

    use crate::models::Post;
    use crate::orchestrator::decide_fixtures::{self, Scripted};
    use crate::routes::decision::revision;
    use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
    use cairn_core_base::storage::RowExt;

    use serde_json::json;
    use std::sync::Arc;

    /// The route's id: the shipped file's stem.
    pub const ROUTE: &str = "post-relevance";

    pub const PROJECT: &str = "cairn";

    pub const SENDER: &str = "route:post-relevance";

    pub const FEED: &str = r#"{"fact":"post_created"}"#;

    /// The project's chartered threads, in option (name) order.
    pub const CHARTERS: [(&str, &str); 10] = [
        ("api", "The public API."),
        ("billing", "Plans and invoices."),
        ("cli", "The command line."),
        ("design", "Visual design."),
        ("devops", "How the project builds and ships."),
        ("docs", "The documentation."),
        ("infra", "Servers and networks."),
        ("mobile", "The phone apps."),
        ("security", "Threats and secrets."),
        ("ui", "The interface."),
    ];

    pub fn charter(name: &str) -> &'static str {
        CHARTERS
            .iter()
            .find(|(chartered, _)| *chartered == name)
            .map(|(_, charter)| *charter)
            .unwrap()
    }

    /// The route exactly as the core pack ships it, read when the test runs.
    pub fn shipped_route() -> String {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packs/core/routes/post-relevance.yaml");
        std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("reading {}: {error}", path.display()))
    }

    pub fn session(thread: &str) -> String {
        format!("j-{thread}")
    }

    /// Project `cairn`, its ten chartered threads each with a running session,
    /// and `reader`, an unchartered thread that watches the Posts feed. The
    /// shipped route is installed as a workspace route when `with_route`.
    pub async fn install(orch: &Orchestrator, with_route: bool) {
        std::fs::create_dir_all(orch.config_dir.join("routes")).unwrap();
        if with_route {
            std::fs::write(
                orch.config_dir.join(format!("routes/{ROUTE}.yaml")),
                shipped_route(),
            )
            .unwrap();
        }
        let mut sql = String::from(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'w', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);",
        );
        let threads = CHARTERS
            .iter()
            .map(|(name, charter)| (*name, format!("'{charter}'")))
            .chain([("reader", "NULL".to_string())]);
        for (name, jurisdiction) in threads {
            sql.push_str(&format!(
                "INSERT INTO threads(id, project_id, name, jurisdiction, status, attention, created_at, updated_at)
                   VALUES('t-{name}', 'p', '{name}', {jurisdiction}, 'active', 'none', 1, 1);
                 INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, created_at, updated_at)
                   VALUES('j-{name}', 't-{name}', 'p', 'running', 'thread', 1, 1);
                 INSERT INTO runs(id, job_id, status, created_at, updated_at)
                   VALUES('r-{name}', 'j-{name}', 'running', 1, 1);"
            ));
        }
        orch.db.local.execute_batch(&sql).await.unwrap();
        super::fixture::standing_triggers(&orch.db.local, &session("reader"), &format!("[{FEED}]"))
            .await;
    }

    /// A workspace whose one decision offer is a native Decisions server answering
    /// from `replies`, with the route installed.
    pub async fn workspace(replies: Vec<Value>) -> (Orchestrator, Arc<Scripted>) {
        let (orch, scripted, _) = decide_fixtures::workspace_with_server(
            crate::credentials::CustomProtocol::Decisions,
            Some("gateway-key"),
            "typesafe-ai/jev",
            replies,
        )
        .await;
        install(&orch, true).await;
        (orch, scripted)
    }

    /// Every chartered thread's probability: `named` as given, the remaining mass
    /// spread evenly over the rest.
    pub fn distribution(named: &[(&str, f64)]) -> Vec<(&'static str, f64)> {
        let rest = (1.0 - named.iter().map(|(_, p)| p).sum::<f64>())
            / (CHARTERS.len() - named.len()) as f64;
        CHARTERS
            .iter()
            .map(|(name, _)| {
                let given = named.iter().find(|(named, _)| named == name);
                (*name, given.map_or(rest, |(_, p)| *p))
            })
            .collect()
    }

    /// A Decisions reply picking `choice` over [`distribution`]`(named)`.
    pub fn choice_reply(choice: &str, named: &[(&str, f64)]) -> Value {
        json!({
            "model": "typesafe-ai/jev",
            "answers": [{
                "type": "choice", "name": "route", "choice": choice,
                "probabilities": distribution(named).iter().map(|(value, probability)| json!({"value": value, "probability": probability})).collect::<Vec<_>>()
            }],
            "usage": {"input_tokens": 30, "output_tokens": 0}
        })
    }

    /// One post as the lane saw it.
    pub struct Published {
        pub post: Post,
        pub row: FactRow,
    }

    impl Published {
        pub fn uri(&self) -> String {
            format!("cairn://posts/{}", self.post.id)
        }

        pub fn event(&self) -> String {
            fact_row_uri(Some(PROJECT), self.row.id)
        }

        pub fn fields(&self) -> BTreeMap<String, Value> {
            serde_json::from_str(&self.row.fields_json).unwrap()
        }
    }

    /// Publish a post where posts are written, drain the log, and keep its row.
    /// The stored row never carries the writing: the lane hydrates `text`.
    pub async fn publish(
        orch: &Orchestrator,
        project: Option<&str>,
        content: &str,
        author: (PrincipalRef, AppearanceSnapshot),
    ) -> Published {
        let (post, id) = publish_undrained(orch, project, content, author).await;
        drain_fact_log(orch).await;
        let row = cairn_core_base::storage::get_fact(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap();
        Published { post, row }
    }

    pub async fn publish_undrained(
        orch: &Orchestrator,
        project: Option<&str>,
        content: &str,
        author: (PrincipalRef, AppearanceSnapshot),
    ) -> (Post, i64) {
        let post = post(orch, project, "Release notes", content, author, None).await;
        let subject = format!("cairn://posts/{}", post.id);
        let stored = cairn_core_base::storage::latest_fact_for_subject(
            &orch.db.local,
            "post_created",
            &subject,
        )
        .await
        .unwrap()
        .expect("the post's row");
        let stored_fields: BTreeMap<String, Value> =
            serde_json::from_str(&stored.fields_json).unwrap();
        assert!(
            !stored_fields.contains_key("text") && !stored.fields_json.contains(content),
            "the row stores pointers and labels, not the post: {}",
            stored.fields_json
        );
        (post, stored.id)
    }

    /// `(thread name, sender, content)` of every thread message, by name.
    pub async fn thread_messages(orch: &Orchestrator) -> Vec<(String, String, String)> {
        orch.db
            .local
            .query_all(
                "SELECT t.name, m.sender_name, m.content FROM messages m JOIN threads t ON t.id = m.channel_id
                  WHERE m.channel_type = 'thread' ORDER BY t.name, m.created_at",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap()
    }

    /// `(recipient job, urgency)` of every direct message `sender` wrote: the
    /// delivery a wake persists for a session.
    pub async fn directs_from(orch: &Orchestrator, sender: &str) -> Vec<(String, Option<String>)> {
        orch.db
            .local
            .query_all(
                "SELECT r.recipient_job_id, m.urgency FROM messages m JOIN message_recipients r ON r.message_id = m.id
                  WHERE m.channel_type = 'direct' AND m.sender_name = ?1 ORDER BY r.recipient_job_id",
                (sender.to_string(),),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
    }

    /// How many pushes marked their turn as the operator's own.
    pub async fn operator_pushes(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE '%:operator_message:%'",
                (),
            )
            .await
            .unwrap()
            .unwrap_or_default()
    }

    /// Who the row woke, as `(job, via)` sorted by job.
    pub fn woke(row: &FactRow) -> Vec<(String, Option<String>)> {
        let wakes: Vec<Value> = row
            .wakes_json
            .as_deref()
            .map(|json| serde_json::from_str(json).unwrap())
            .unwrap_or_default();
        let mut woke: Vec<_> = wakes
            .iter()
            .map(|wake| {
                (
                    wake["job"].as_str().unwrap().to_owned(),
                    wake["via"].as_str().map(str::to_owned),
                )
            })
            .collect();
        woke.sort();
        woke
    }

    pub async fn firings(orch: &Orchestrator) -> Vec<cairn_core_base::storage::RouteFiringRecord> {
        let mut firings =
            cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", ROUTE, 100)
                .await
                .unwrap();
        firings.sort_by_key(|firing| firing.seq);
        firings
    }

    /// The one decision record a firing's journal carries.
    pub fn decision_record(firing: &cairn_core_base::storage::RouteFiringRecord) -> Value {
        let history: Vec<Value> = serde_json::from_str(
            firing
                .transforms_json
                .as_deref()
                .expect("a journaled decision"),
        )
        .unwrap();
        let [entry] = history.as_slice() else {
            panic!("one decision on the path: {history:?}");
        };
        assert_eq!(entry["decision"], "relevance");
        assert_eq!(
            entry["asked"]["thresholds"],
            json!({"native": 0.4, "logprobs": 0.6}),
            "the route's own method-keyed floors"
        );
        entry.clone()
    }

    /// The one unrouted firing a non-admitted outcome journals, as
    /// `(outcome, reason)`.
    pub async fn one_unrouted(orch: &Orchestrator, published: &Published) -> (String, String) {
        let firings = firings(orch).await;
        let [firing] = firings.as_slice() else {
            panic!("exactly one journaled row: {firings:#?}");
        };
        assert_eq!(
            (
                firing.status.as_str(),
                firing.drop_reason.as_deref(),
                firing.fact_log_id
            ),
            ("dropped", Some("unrouted"), Some(published.row.id))
        );
        let answers = &decision_record(firing)["answers"]["route"];
        (
            answers["outcome"].as_str().unwrap().to_string(),
            answers["reason"].as_str().unwrap().to_string(),
        )
    }

    pub fn citation(name: &str, probability: &str, method: &str) -> String {
        format!(
            "{name} ({probability}, {method}, rev {})",
            revision(charter(name))
        )
    }

    /// The message the route delivers, whole.
    pub async fn delivered(orch: &Orchestrator, citations: &str, published: &Published) -> String {
        let text = crate::orchestrator::wakes::render_post_wake(&orch.db.local, &published.uri())
            .await
            .expect("the post renders");
        let (post, event) = (published.uri(), published.event());
        format!(
            "Decision: {citations}.\nPost {post} named no thread; this route judged it yours. Event {event}.\nIf this isn't yours, answer the event: write cairn:@/events/feedback {{event: \"{event}\", verdict: not_mine | reroute, to?}}.\n\n{text}\n"
        )
    }

    pub async fn assert_nothing_delivered(orch: &Orchestrator) {
        assert!(thread_messages(orch).await.is_empty());
        assert!(directs_from(orch, SENDER).await.is_empty());
    }

    pub const UNADDRESSED: &str = "The release notes build fails on every tag since Tuesday.";
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    pub use super::fixture::*;
    use super::*;

    use crate::routes::{Mint, Presence, RouteFact};
    use std::collections::BTreeMap;

    pub fn github_fact(comment: u64) -> RouteFact {
        RouteFact {
            source: "github_comment".into(),
            identity: format!("github-comment:{comment}"),
            fields: BTreeMap::from([
                ("project".into(), serde_json::json!("cairn")),
                (
                    "url".into(),
                    serde_json::json!(format!(
                        "https://github.com/o/r/issues/1#issuecomment-{comment}"
                    )),
                ),
                ("title".into(), serde_json::json!("GitHub mention")),
                ("text".into(), serde_json::json!("@cairn please look")),
            ]),
            origin: None,
            summary: Some(format!("GitHub mention {comment}")),
            route_provenance: None,
        }
    }

    pub async fn mint_github(orch: &Orchestrator, comment: u64) -> Option<i64> {
        crate::routes::mint(
            orch,
            Mint {
                record_ref: format!("https://github.com/o/r/issues/1#issuecomment-{comment}"),
                record_id: Some(comment.to_string()),
                fact: github_fact(comment),
                project_id: Some("p"),
                presence: Presence::Away,
                actor_job_id: None,
            },
        )
        .await
        .unwrap()
    }

    pub async fn row(db: &cairn_core_base::storage::LocalDb, id: i64) -> FactRow {
        cairn_core_base::storage::get_fact(db, id)
            .await
            .unwrap()
            .unwrap()
    }
}

#[cfg(test)]
mod tests {

    pub use super::testing::*;
    use super::*;

    use crate::routes::{Mint, Presence};
    use std::collections::BTreeMap;
    #[tokio::test]
    async fn a_thread_is_never_woken_by_its_own_write() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"file_changed","pathPrefix":"src/"}]"#,
        )
        .await;
        let own = agent_write(&orch, &db, "watcher", "src/a/x.rs").await;
        drain_fact_log(&orch).await;
        assert_eq!(
            db.query_opt_text(
                "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                (format!("file-change:{own}"),),
            )
            .await
            .unwrap(),
            None
        );
    }
    #[tokio::test]
    async fn a_file_changed_row_holds_pointers_and_registry_fields_only() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let id = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
        let stored = db
            .query_one(
                "SELECT fields_json, record_id, record_ref, actor_job_id FROM fact_log WHERE identity = ?1",
                (format!("file-change:{id}"),),
                |row| {
                    Ok((
                        cairn_core_base::storage::RowExt::text(row, 0)?,
                        cairn_core_base::storage::RowExt::text(row, 1)?,
                        cairn_core_base::storage::RowExt::text(row, 2)?,
                        cairn_core_base::storage::RowExt::text(row, 3)?,
                    ))
                },
            )
            .await
            .unwrap();
        let fields: BTreeMap<String, Value> = serde_json::from_str(&stored.0).unwrap();
        let registry = FactRegistry::default();
        let spec = registry.source("file_changed").unwrap();
        assert!(fields
            .keys()
            .all(|key| spec.fields.get(key.as_str()).is_some_and(|f| f.stored)));
        assert_eq!(
            fields.keys().map(String::as_str).collect::<Vec<_>>(),
            vec![
                "additions",
                "deletions",
                "node",
                "path",
                "project",
                "status"
            ]
        );
        assert_eq!(stored.1, id, "record_id is the file_changes row");
        assert_eq!(
            stored.2,
            "cairn://p/cairn/42/1/builder/changed?glob=src/a/x.rs"
        );
        assert_eq!(stored.3, "writer");
        assert_eq!(
            db.query_opt_i64("SELECT 1 FROM file_changes WHERE id = ?1", (stored.1,))
                .await
                .unwrap(),
            Some(1),
            "the pointer reaches the canonical row"
        );
    }
    /// The cache of thread consumers must follow an edit that keeps the same
    /// number of clauses, which a rebuild can store under the same rowids.
    #[tokio::test]
    async fn editing_a_standing_trigger_replaces_the_cached_clause() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"file_changed","pathPrefix":"old/"}]"#,
        )
        .await;
        agent_write(&orch, &db, "writer", "old/x.rs").await;
        drain_fact_log(&orch).await;

        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"file_changed","pathPrefix":"new/"}]"#,
        )
        .await;
        let moved = agent_write(&orch, &db, "writer", "new/x.rs").await;
        let replaced = agent_write(&orch, &db, "writer", "old/y.rs").await;
        drain_fact_log(&orch).await;

        let wakes = |file: String| {
            let db = db.clone();
            async move {
                db.query_opt_text(
                    "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                    (format!("file-change:{file}"),),
                )
                .await
                .unwrap()
            }
        };
        assert!(
            wakes(moved)
                .await
                .is_some_and(|wakes| wakes.contains("coalesced")),
            "the edited clause is live"
        );
        assert_eq!(wakes(replaced).await, None, "the replaced clause is gone");
    }
    /// A relayed comment has no other local record, so its row is the whole
    /// comment: a long mention must reach the bundled route's issue intact.
    #[tokio::test]
    async fn a_long_mention_reaches_its_issue_whole_and_is_stored_once() {
        let temp = tempfile::tempdir().unwrap();
        let shipped = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../packs/core/routes/github-mention.yaml"),
        )
        .expect("the core pack ships the mention route");
        let (orch, db) = orchestrator(temp.path(), &[("github-mention", &shipped)]).await;
        let text = format!("@cairn {}MARKER-PAST-2000", "a".repeat(2500));
        let comment = crate::github::relay::CommentTrigger {
            comment_id: 88,
            repository: "o/r".into(),
            number: 1,
            kind: "issue",
            author: "someone".into(),
            url: "https://github.com/o/r/issues/1#issuecomment-88".into(),
            body: text.clone(),
        };
        let origin = crate::routes::installation_machine_origin(&orch).unwrap();
        let id = crate::routes::mint(
            &orch,
            Mint {
                fact: crate::github::relay::comment_fact(&comment, "cairn", origin),
                record_ref: comment.url.clone(),
                record_id: Some("88".into()),
                project_id: Some("p"),
                presence: Presence::Away,
                actor_job_id: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
        drain_fact_log(&orch).await;

        let stored: BTreeMap<String, Value> =
            serde_json::from_str(&row(&db, id).await.fields_json).unwrap();
        assert!(!stored.contains_key("body"), "the comment is stored once");
        assert_eq!(stored["text"], text);
        let description = db
            .query_opt_text(
                "SELECT description FROM issues WHERE id != 'i' ORDER BY created_at DESC LIMIT 1",
                (),
            )
            .await
            .unwrap()
            .expect("the bundled mention route created an issue");
        assert!(
            description.starts_with("Repository: o/r\n"),
            "{description}"
        );
        assert!(description.ends_with("MARKER-PAST-2000"), "{description}");
    }
    #[tokio::test]
    async fn a_hung_route_delays_neither_producers_nor_thread_wakes() {
        let temp = tempfile::tempdir().unwrap();
        let hang = format!(
            "name: Hang\ndescription: never answers\nnodes:\n  - id: in\n    type: trigger\n    when: {{ fact: github_comment }}\n  - id: wait\n    type: response\n    response: {}\n  - id: out\n    type: sink\n    sink: {{ kind: message, target: 'cairn://p/cairn/42' }}\nedges:\n  - {{ from: in, to: wait }}\n  - {{ from: wait, to: out }}\n",
            crate::routes::dispatcher::HANGING_RESPONSE
        );
        let (orch, db) = orchestrator(temp.path(), &[("hang", &hang)]).await;
        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"file_changed","pathPrefix":"src/"}]"#,
        )
        .await;

        // The producer's whole obligation is one insert.
        let stuck = tokio::time::timeout(Duration::from_secs(1), mint_github(&orch, 1))
            .await
            .expect("minting never waits on a route")
            .unwrap();
        let policy = EventLogPolicy::default();
        index_pass(&orch, &policy).await.unwrap();
        assert_eq!(row(&db, stuck).await.route_state, route_state::QUEUED);

        let lane_orch = orch.clone();
        let lane = cairn_common::task::spawn(async move {
            let policy = EventLogPolicy {
                dispatch_timeout: Duration::from_secs(3600),
                ..EventLogPolicy::default()
            };
            route_pass(&lane_orch, &policy).await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(row(&db, stuck).await.route_state, route_state::RUNNING);

        // While the route lane is stuck, a later row still wakes its thread.
        let later = tokio::time::timeout(Duration::from_secs(5), async {
            let id = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
            index_pass(&orch, &policy).await.unwrap();
            assert_eq!(flush_due_wakes(&orch, i64::MAX).await.unwrap(), 1);
            id
        })
        .await
        .expect("the index lane does not wait for the route lane");
        assert!(db
            .query_opt_text(
                "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                (format!("file-change:{later}"),),
            )
            .await
            .unwrap()
            .is_some_and(|wakes| wakes.contains("coalesced")));
        assert_eq!(
            db.query_opt_text("SELECT delivered_action FROM fact_log_wakes", ())
                .await
                .unwrap()
                .as_deref(),
            Some("delivered")
        );
        lane.abort();

        // The route lane's own bound gives up on a hung row.
        let bounded = mint_github(&orch, 2).await.unwrap();
        index_pass(&orch, &policy).await.unwrap();
        let policy = EventLogPolicy {
            dispatch_timeout: Duration::from_millis(100),
            ..EventLogPolicy::default()
        };
        route_pass(&orch, &policy).await.unwrap();
        let settled = row(&db, bounded).await;
        assert_eq!(
            (settled.route_state.as_str(), settled.route_note.as_deref()),
            (route_state::FAILED, Some("timeout"))
        );
    }
    /// A second project, key `other`, with two thread sessions:
    /// `other-watcher` and `other-writer`.
    async fn other_project_thread(db: &cairn_core_base::storage::LocalDb) {
        db.execute_batch(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('tq','q','ui','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('other-watcher','tq','q','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('other-watcher-run','other-watcher','running',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('tq2','q','api','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('other-writer','tq2','q','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('other-writer-run','other-writer','running',1,1);",
        )
        .await
        .unwrap();
    }
    fn woken_jobs(wakes_json: Option<String>) -> Vec<String> {
        let wakes: Vec<Value> = wakes_json
            .map(|json| serde_json::from_str(&json).unwrap())
            .unwrap_or_default();
        let mut jobs: Vec<String> = wakes
            .iter()
            .map(|wake| {
                assert_eq!(wake["action"], "coalesced", "{wake}");
                assert!(wake["wake"].is_i64(), "{wake}");
                wake["job"].as_str().unwrap().to_owned()
            })
            .collect();
        jobs.sort();
        jobs
    }
    #[tokio::test]
    async fn a_project_scoped_row_wakes_only_threads_in_its_project() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        other_project_thread(&db).await;
        let clause = r#"[{"fact":"file_changed","pathPrefix":"src/"}]"#;
        standing_triggers(&db, "watcher", clause).await;
        standing_triggers(&db, "other-watcher", clause).await;

        let write = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
        drain_fact_log(&orch).await;

        let wakes = db
            .query_opt_text(
                "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                (format!("file-change:{write}"),),
            )
            .await
            .unwrap();
        assert_eq!(woken_jobs(wakes), vec!["watcher"]);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'other-watcher-run')",
                (),
            )
            .await
            .unwrap(),
            Some(0),
            "the other project's thread is never woken"
        );

        // The consumer's project comes from the index query's join, so the
        // check per row is a comparison.
        let consumers = orch.fact_log.index.threads(&db).await.unwrap();
        let mut projects: Vec<(&str, Option<&str>, Option<&str>)> = consumers["file_changed"]
            .iter()
            .map(|consumer| {
                (
                    consumer.job_id.as_str(),
                    consumer.project_id.as_deref(),
                    consumer.project_key.as_deref(),
                )
            })
            .collect();
        projects.sort();
        assert_eq!(
            projects,
            vec![
                ("other-watcher", Some("q"), Some("other")),
                ("watcher", Some("p"), Some("cairn"))
            ]
        );
    }
    async fn file_change_wakes(
        db: &cairn_core_base::storage::LocalDb,
        change: &str,
    ) -> Vec<String> {
        woken_jobs(
            db.query_opt_text(
                "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                (format!("file-change:{change}"),),
            )
            .await
            .unwrap(),
        )
    }
    /// Naming `project` replaces the own-project default rather than adding to
    /// it: the A thread watching B hears B and no longer hears A.
    #[tokio::test]
    async fn a_clause_naming_another_project_replaces_the_own_project_scope() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        other_project_thread(&db).await;
        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"file_changed","project":"other","pathPrefix":"src/"}]"#,
        )
        .await;

        let in_other = agent_write(&orch, &db, "other-writer", "src/b.rs").await;
        let in_own = agent_write(&orch, &db, "writer", "src/a.rs").await;
        drain_fact_log(&orch).await;

        assert_eq!(file_change_wakes(&db, &in_other).await, vec!["watcher"]);
        assert!(
            file_change_wakes(&db, &in_own).await.is_empty(),
            "an explicit project replaces the default scope"
        );
    }
    /// The thread-scoped explanation is reachable: an event read with
    /// `?explain=<thread>` names which scope kept the row out, or that it wakes.
    #[tokio::test]
    async fn a_clause_naming_a_list_of_projects_hears_each_of_them() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        other_project_thread(&db).await;
        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"file_changed","project":["cairn","other"],"pathPrefix":"src/"}]"#,
        )
        .await;

        let in_other = agent_write(&orch, &db, "other-writer", "src/b.rs").await;
        let in_own = agent_write(&orch, &db, "writer", "src/a.rs").await;
        drain_fact_log(&orch).await;

        assert_eq!(file_change_wakes(&db, &in_other).await, vec!["watcher"]);
        assert_eq!(file_change_wakes(&db, &in_own).await, vec!["watcher"]);
    }
    /// A project-less row reaches every consumer on the default scope, in any
    /// project, and no consumer that names projects, even when the row's own
    /// `project` field would pass that test.
    #[tokio::test]
    async fn a_project_less_row_wakes_default_scope_threads_in_every_project_only() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        other_project_thread(&db).await;
        let clause = r#"[{"fact":"github_comment"}]"#;
        standing_triggers(&db, "watcher", clause).await;
        standing_triggers(&db, "other-watcher", clause).await;
        standing_triggers(
            &db,
            "other-writer",
            r#"[{"fact":"github_comment","project":"cairn"}]"#,
        )
        .await;

        let id = crate::routes::mint(
            &orch,
            Mint {
                fact: github_fact(9),
                record_ref: "https://github.com/o/r/issues/1#issuecomment-9".into(),
                record_id: Some("9".into()),
                project_id: None,
                presence: Presence::Away,
                actor_job_id: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
        drain_fact_log(&orch).await;

        assert_eq!(
            woken_jobs(row(&db, id).await.wakes_json),
            vec!["other-watcher", "watcher"]
        );
    }
    #[test]
    fn policy_defaults_and_overrides_come_from_event_log_settings() {
        let temp = tempfile::tempdir().unwrap();
        assert_eq!(EventLogPolicy::load(temp.path()), EventLogPolicy::default());
        std::fs::write(
            temp.path().join("settings.yaml"),
            "eventLog:\n  retention: { default: 7d, attention: 2d, file_changed: nonsense }\n  dispatchTimeout: 5s\n",
        )
        .unwrap();
        let policy = EventLogPolicy::load(temp.path());
        assert_eq!(policy.default_retention_ms, 7 * DAY_MS);
        assert_eq!(policy.retention_ms["attention"], 2 * DAY_MS);
        assert_eq!(
            policy.retention_ms["file_changed"],
            14 * DAY_MS,
            "an unparseable value keeps the default"
        );
        assert_eq!(policy.dispatch_timeout, Duration::from_secs(5));
        assert_eq!(
            (
                policy.wake_window("github_comment"),
                policy.wake_window("file_changed")
            ),
            (
                WakeWindow {
                    settle_ms: 30_000,
                    max_window_ms: 300_000
                },
                WakeWindow {
                    settle_ms: 60_000,
                    max_window_ms: 300_000
                }
            ),
            "wake windows default to 30s (60s for file changes) under a 5m cap"
        );
        std::fs::write(
            temp.path().join("settings.yaml"),
            "eventLog:\n  wakeSettle: { default: 10s, attention: 2s }\n  wakeMaxWindow: 1m\n",
        )
        .unwrap();
        let policy = EventLogPolicy::load(temp.path());
        assert_eq!(policy.wake_window("attention").settle_ms, 2_000);
        assert_eq!(policy.wake_window("github_comment").settle_ms, 10_000);
        assert_eq!(policy.wake_window("file_changed").settle_ms, 60_000);
        assert_eq!(policy.wake_max_window_ms, 60_000);
    }
}
