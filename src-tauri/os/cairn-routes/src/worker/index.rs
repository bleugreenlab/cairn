use std::collections::BTreeMap;

use serde_json::Value;

use cairn_attention::push::Wake;
use cairn_attention::wakes::{
    Candidate, FactAudience, NewReceipt, Reached, Reason, ReceiptWrite, SourceRef, StableRecipient,
};
use cairn_core::internal::orchestrator::wakes::{
    Addressed, MutedDelivery, WakeSubscriptionState, ADDRESSED_FACT_REF_PREFIX,
    PASSIVE_PROJECT_FACT_REF_PREFIX, SOURCE_KIND_FACT,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::log::{clauses_need_hydration, hydrate, stored_fact, Hydrated};
use cairn_core::routes::{matches, Fact, FactRegistry};
use cairn_core_base::storage::{route_state, FactRow, WakeMatch, WakeWindow};

use super::policy::EventLogPolicy;
use super::rows::project_source;

const MAX_RECORDED_WAKES: usize = 32;

pub(super) async fn index_row(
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
    let presence = cairn_core::routes::log::presence_from_str(&row.presence);
    let stored = stored_fact(&row)?;
    let threads: Vec<&cairn_core::routes::ThreadConsumer> = {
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
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients);
    let mut recipients = cairn_attention::wakes::Audience::default();
    let mut via: BTreeMap<StableRecipient, &'static str> = BTreeMap::new();
    let mut unresolved = Vec::new();
    for field in spec.addressees {
        for uri in addressee_uris(&stored.fields, field) {
            let mut audience = fact_audience(&row, &actors);
            let db =
                match cairn_core::internal::orchestrator::wakes::addressed(&orch.db, &uri).await {
                    Ok(Addressed::Issue { db, uri }) => {
                        audience.source = Some(SourceRef::issue(&uri));
                        db
                    }
                    Ok(Addressed::Project { db, project_id })
                        if row.source == cairn_attention::message_render::PROJECT_NOTICE =>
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

    let mut triggered = fact_audience(&row, &actors);
    let census_only = row.source == cairn_attention::message_render::PROJECT_NOTICE;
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

fn fact_audience(row: &FactRow, actors: &[StableRecipient]) -> FactAudience {
    let mut audience = FactAudience::new(&row.source, Wake::Wake, Wake::Wake);
    audience.project_id = row.project_id.clone();
    audience.exclude.recipients = actors.to_vec();
    audience.exclude.jurisdiction = true;
    audience
}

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

fn reason_clause(source: &str, reason: &Reason) -> Option<String> {
    match reason {
        Reason::Trigger { consumer } => Some(consumer.clone()),
        Reason::Addressed { field } => Some(format!("{ADDRESSED_FACT_REF_PREFIX}{source}.{field}")),
        _ => None,
    }
}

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
            let state = cairn_core::internal::orchestrator::wakes::matching_subscription(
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

pub(super) async fn actor_recipients(
    orch: &Orchestrator,
    row: &FactRow,
    spec: &cairn_core::routes::SourceSpec,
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

pub(crate) async fn actor_home_recipient(
    orch: &Orchestrator,
    spec: &cairn_core::routes::SourceSpec,
    fields: &BTreeMap<String, Value>,
) -> Result<Option<StableRecipient>, String> {
    let Some(home) = spec
        .actor_home
        .and_then(|field| fields.get(field))
        .and_then(Value::as_str)
    else {
        return Ok(None);
    };
    cairn_core::internal::orchestrator::wakes::home_recipient_for_uri(&orch.db.local, home)
        .await
        .map_err(|error| format!("actor home {home}: {error}"))
}

pub(super) fn addressee_uris(fields: &BTreeMap<String, Value>, field: &str) -> Vec<String> {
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

pub(crate) fn fact_log_key(row: &FactRow) -> String {
    format!("fact_log:{}:{}", row.source, row.id)
}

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
