use cairn_uri::parse_uri;

use cairn_core::internal::orchestrator::{AttentionEvent, Orchestrator};
use cairn_core::models::Label;
use cairn_core::routes::RouteFact;

const ATTENTION_QUEUE: usize = 256;

fn label_values(labels: &[Label]) -> serde_json::Value {
    let mut seen = std::collections::HashSet::new();
    serde_json::Value::Array(
        labels
            .iter()
            .flat_map(|label| [&label.id, &label.name])
            .filter(|spelling| seen.insert(spelling.as_str()))
            .map(|spelling| serde_json::Value::String(spelling.clone()))
            .collect(),
    )
}

#[doc(hidden)]
pub fn attention_fact(
    event: AttentionEvent,
    project: &str,
    labels: &[Label],
    origin: cairn_core_base::issues::authorship::IssueAuthorship,
) -> RouteFact {
    let key = event.fact.key();
    let fact_json = serde_json::to_string(&event.fact).unwrap_or_default();
    let detail_uri = key
        .detail_uri
        .clone()
        .unwrap_or_else(|| event.issue_uri.clone());
    let summary = event.fact.summary();
    RouteFact {
        source: "attention".into(),
        identity: format!(
            "{}:{}:{}:{}:{}:{}",
            event.issue_uri, key.kind, event.attention, event.status, detail_uri, fact_json
        ),
        fields: std::collections::BTreeMap::from([
            ("project".into(), serde_json::Value::String(project.into())),
            (
                "attention".into(),
                serde_json::to_value(event.attention).unwrap_or(serde_json::Value::Null),
            ),
            (
                "status".into(),
                serde_json::to_value(event.status).unwrap_or(serde_json::Value::Null),
            ),
            ("label".into(), label_values(labels)),
            ("detailUri".into(), serde_json::Value::String(detail_uri)),
            ("text".into(), serde_json::Value::String(fact_json)),
        ]),
        origin: Some(origin),
        summary: Some(summary),
        route_provenance: event.route_provenance,
    }
}

pub async fn mint_attention(orch: &Orchestrator, event: AttentionEvent) -> Result<(), String> {
    let parsed = parse_uri(&event.issue_uri)
        .ok_or_else(|| format!("invalid attention issue URI: {}", event.issue_uri))?;
    let project = parsed
        .project()
        .ok_or_else(|| format!("attention issue has no project: {}", event.issue_uri))?
        .to_owned();
    let db = orch.db.for_project(&project).await;
    let project_id = db
        .query_opt(
            "SELECT p.id FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
            (event.issue_id.clone(),),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("could not resolve attention issue {}", event.issue_uri))?;
    let issue_id = event.issue_id.clone();
    let labels = db
        .read(move |conn| {
            Box::pin(async move {
                cairn_core_base::labels::attach::list_labels_for_issue(conn, &issue_id).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let issue_uri = event.issue_uri.clone();
    let issue_id = event.issue_id.clone();
    cairn_core::routes::mint(
        orch,
        cairn_core::routes::Mint {
            fact: attention_fact(
                event,
                &project,
                &labels,
                cairn_core::routes::installation_machine_origin(orch)?,
            ),
            record_ref: issue_uri,
            record_id: Some(issue_id),
            project_id: Some(&project_id),
            presence: cairn_core::routes::log::operator_presence().await,
            actor_job_id: None,
        },
    )
    .await?;
    Ok(())
}

pub fn spawn_attention_minter(orch: Orchestrator) {
    let (tx, mut rx) = tokio::sync::mpsc::channel(ATTENTION_QUEUE);
    let mut events = orch.attention_changed.subscribe();
    cairn_common::task::spawn(async move {
        loop {
            match events.recv().await {
                Ok(event) => match tx.try_send(event) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        log::warn!("attention route queue is full; dropping event")
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => break,
                },
                Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                    log::warn!("attention route subscriber lagged; skipped {count} events")
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    cairn_common::task::spawn(async move {
        while let Some(event) = rx.recv().await {
            if let Err(error) = mint_attention(&orch, event).await {
                log::warn!("attention fact could not be minted: {error}");
            }
        }
    });
}
