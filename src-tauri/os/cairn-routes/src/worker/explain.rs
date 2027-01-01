use cairn_attention::push::Wake;
use cairn_attention::wakes::{FactAudience, SourceRef, StableRecipient};
use cairn_core::internal::orchestrator::wakes::Addressed;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::log::{clauses_need_hydration, hydrate, stored_fact, Hydrated};
use cairn_core::routes::{Fact, FactRegistry};
use cairn_core_base::storage::FactRow;

use super::index::{actor_recipients, addressee_uris};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClauseVerdict {
    pub clause_ref: String,
    pub reasons: Vec<String>,
}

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
        presence: cairn_core::routes::log::presence_from_str(&row.presence),
    };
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
            let mut reasons = cairn_core::routes::explain_clause(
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
        cairn_core::internal::orchestrator::wakes::home_recipient_for_uri(&orch.db.local, home_uri)
            .await?
    else {
        return Ok(None);
    };
    let host: std::sync::Arc<dyn cairn_attention::runtime::RecipientHost> =
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients);
    for field in spec.addressees {
        for uri in addressee_uris(&stored.fields, field) {
            let mut audience = FactAudience::new(&row.source, Wake::Wake, Wake::Wake);
            let db =
                match cairn_core::internal::orchestrator::wakes::addressed(&orch.db, &uri).await? {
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
                        if row.source == cairn_attention::message_render::PROJECT_NOTICE =>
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
