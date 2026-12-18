use cairn_attention::push::{Boundary, Wake};

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

pub(crate) struct ChildFact<'a> {
    pub(crate) issue_id: &'a str,
    pub(crate) issue_uri: &'a str,
    pub(crate) node_uri: &'a str,
    pub(crate) key: String,
    pub(crate) fingerprint: String,
    pub(crate) wake: Wake,
}

pub(crate) async fn tell_child_watchers(
    db: &LocalDb,
    fact: &ChildFact<'_>,
) -> Result<Vec<String>, String> {
    let _ = fact.issue_id;
    let fact_kind = child_fact_kind(&fact.key);
    let mut audience = cairn_attention::wakes::FactAudience::new(fact_kind, fact.wake, fact.wake);
    audience.source = Some(cairn_attention::wakes::SourceRef::issue(fact.issue_uri));
    audience.exclude.subject_issue_jobs = true;
    let push = cairn_attention::delivery::AudiencePush {
        fact_key: format!("{}#{}", fact.key, fact.fingerprint),
        content: cairn_attention::delivery::PushContent::Fixed(fact.node_uri.to_string()),
        boundary: Boundary::Event,
        key: fact.key.clone(),
        fingerprint: Some(fact.fingerprint.clone()),
        guard: cairn_attention::delivery::PushGuard::None,
    };
    Ok(cairn_attention::delivery::push_to_audience(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        db,
        &audience,
        &push,
    )
    .await?
    .into_iter()
    .filter(|delivery| delivery.fresh && delivery.wake.wakes_idle())
    .map(|delivery| delivery.job_id)
    .collect())
}

fn child_fact_kind(key: &str) -> &'static str {
    use cairn_attention::push::{
        CHILD_STALL_PUSH_PREFIX, CHILD_UNHANDED_PUSH_PREFIX, CHILD_UNOWNED_PUSH_PREFIX,
        CHILD_UNPLACED_PUSH_PREFIX, CHILD_UNRESUMED_PUSH_PREFIX,
    };
    use cairn_attention::wakes::{
        FACT_KIND_CHILD_STALLED, FACT_KIND_CHILD_UNHANDED, FACT_KIND_CHILD_UNOWNED,
        FACT_KIND_CHILD_UNPLACED, FACT_KIND_CHILD_UNRESUMED,
    };
    match key.split_once(':').map_or(key, |(prefix, _)| prefix) {
        CHILD_UNRESUMED_PUSH_PREFIX => FACT_KIND_CHILD_UNRESUMED,
        CHILD_UNOWNED_PUSH_PREFIX => FACT_KIND_CHILD_UNOWNED,
        CHILD_UNHANDED_PUSH_PREFIX => FACT_KIND_CHILD_UNHANDED,
        CHILD_UNPLACED_PUSH_PREFIX => FACT_KIND_CHILD_UNPLACED,
        CHILD_STALL_PUSH_PREFIX => FACT_KIND_CHILD_STALLED,
        _ => FACT_KIND_CHILD_STALLED,
    }
}

pub(crate) fn wake_recipients(orch: &Orchestrator, recipients: &[String], label: &str) {
    orch.notifier.emit_change("attention_pushes");
    for recipient in recipients {
        if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
            orch,
            recipient,
            crate::messages::queued::DeliveryUrgency::Steer,
        ) {
            log::warn!(
                "{label} wake for {} failed: {error}",
                &recipient[..recipient.len().min(8)]
            );
        }
    }
}
