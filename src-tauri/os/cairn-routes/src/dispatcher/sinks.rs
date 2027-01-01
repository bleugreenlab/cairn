use std::collections::BTreeMap;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::definition::SinkUrgency;
use cairn_core::routes::{ArgumentBinding, RouteFact};
use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

use super::targets::MessageTarget;
use super::walk::Bindings;

pub(super) fn route_uri(route: &cairn_core::config::routes::FileRoute, fact: &RouteFact) -> String {
    match fact.fields.get("project").and_then(Value::as_str) {
        Some(project) if route.is_project_scoped() => {
            cairn_uri::build_project_route_uri(project, &route.id)
        }
        _ => cairn_uri::build_route_uri(&route.id),
    }
}

pub(super) async fn deliver_message(
    orch: &Orchestrator,
    route_id: &str,
    route_uri: &str,
    target: &MessageTarget,
    text: &str,
    urgency: SinkUrgency,
) -> Result<(), String> {
    match target {
        MessageTarget::Stream { project, number } => {
            cairn_core::messages::send::append_project_or_issue_message(
                orch,
                cairn_core::messages::send::MessageAuthor::Route(route_id),
                project,
                *number,
                text,
            )
            .await
            .map(|_| ())
        }
        MessageTarget::Thread { project, home } => {
            let db = orch.db.for_project(project).await;
            let project_id = db
                .query_text(
                    "SELECT id FROM projects WHERE UPPER(key) = UPPER(?1) LIMIT 1",
                    (project.clone(),),
                )
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("Project not found: {project}"))?;
            let thread = cairn_core_base::threads::queries::by_home(&db, &project_id, home)
                .await
                .map_err(|_| {
                    format!(
                        "Thread not found: {}",
                        cairn_uri::build_thread_uri(project, home)
                    )
                })?;
            cairn_core::messages::delivery::append_thread_message(
                orch,
                &db,
                &thread.id,
                cairn_core::messages::delivery::ThreadSender::Route {
                    route_id,
                    uri: route_uri,
                },
                text,
                urgency.delivery(),
            )
            .await
            .map(|_| ())
        }
    }
}

#[doc(hidden)]
pub async fn fire_issue_sink(
    orch: &Orchestrator,
    fields: &BTreeMap<String, Value>,
    labels: &[String],
    execution: Option<&cairn_core::models::ExecutionSettings>,
    origin: Option<&cairn_core_base::issues::authorship::IssueAuthorship>,
) -> Result<String, String> {
    let origin = origin
        .cloned()
        .ok_or("issue sink requires typed origin authorship")?;
    let project = fields
        .get("project")
        .and_then(Value::as_str)
        .ok_or("issue sink requires the fact's project field")?;
    let title = fields
        .get("title")
        .or_else(|| fields.get("text"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or("issue sink requires a non-empty title or text field")?;
    let description = fields
        .get("body")
        .or_else(|| fields.get("description"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let outcome = cairn_core::issues::mutations::create_issue_in_project(
        orch,
        project,
        title.to_owned(),
        description,
        Some(labels.to_vec()),
        None,
        None,
        None,
        origin,
    )
    .await?;
    if let Some(settings) = execution {
        cairn_core::execution::filing::start_execution_from_collection(
            orch,
            project,
            outcome.number,
            cairn_core::execution::filing::ExecutionFiling::new(settings.clone()),
            None,
            None,
            cairn_core::execution::recipe::LaunchIntent::NewAttempt,
            Vec::new(),
        )
        .await
        .map_err(|error| {
            format!(
                "{} was created, but execution start failed: {error}",
                outcome.uri
            )
        })?;
    }
    Ok(outcome.uri)
}

pub(super) async fn fire_label_sink(
    orch: &Orchestrator,
    bindings: Bindings<'_>,
    issue: &ArgumentBinding,
    labels: &[String],
) -> Result<String, String> {
    let uri = bindings.string(issue)?;
    let Some(CairnResource::Issue { project, number }) = parse_uri(&uri) else {
        return Err(format!(
            "label sink target must be a canonical issue URI: {uri}"
        ));
    };
    let canonical = cairn_uri::build_issue_uri(&project, number);
    let db = orch.db.for_project(&project).await;
    let target = canonical.clone();
    let labels = labels.to_vec();
    let (issue_id, project_id) = db
        .write(|conn| {
            let target = target.clone();
            let labels = labels.clone();
            Box::pin(async move {
                let resolved = cairn_core::issues::relations::resolve_issue_uri(conn, &target)
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("issue not found: {target}"))
                    })?;
                cairn_core_base::labels::attach::add_issue_labels(
                    conn,
                    &resolved.issue_id,
                    &labels,
                    chrono::Utc::now().timestamp(),
                )
                .await
                .map_err(cairn_core_base::storage::DbError::Row)?;
                let project_id = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT project_id FROM issues WHERE id = ?1",
                    cairn_db::turso::params![resolved.issue_id.as_str()],
                )
                .await?
                .ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(format!("issue not found: {target}"))
                })?;
                Ok((resolved.issue_id, project_id))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    orch.notifier.emit_change("labels");
    let emitter = &orch.services.emitter;
    let _ = emitter.emit(
        "db-change",
        cairn_core::internal::notify::issue_labels_db_change("insert", &issue_id, &project_id),
    );
    let _ = emitter.emit(
        "db-change",
        cairn_core::internal::notify::issue_db_change_ids("update", &issue_id, Some(&project_id)),
    );
    Ok(canonical)
}

pub(super) fn issue_payload(fields: &BTreeMap<String, Value>) -> Option<String> {
    fields
        .get("title")
        .or_else(|| fields.get("text"))
        .and_then(Value::as_str)
        .and_then(cairn_core_base::storage::firing_snapshot)
}
