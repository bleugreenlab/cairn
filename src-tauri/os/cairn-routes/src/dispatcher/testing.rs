pub use cairn_core::routes::definition::FIXTURE_B;

use std::collections::BTreeMap;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::{Presence, RouteFact};
use serde_json::Value;

use super::{dispatch_row, LoggedEvent, RouteContext};

pub async fn dispatch(
    orch: &Orchestrator,
    fact: RouteFact,
    presence: Presence,
    context: RouteContext<'_>,
) -> Result<(), String> {
    let source = crate::worker::project_source(orch, context.project_id).await?;
    let routes =
        orch.fact_log
            .index
            .routes(&orch.config_dir, source.as_ref(), orch.services.clock.now())?;
    dispatch_row(orch, &fact, presence, context, &routes).await
}

pub fn channel_fact(text: &str) -> RouteFact {
    RouteFact {
        source: "channel_message".into(),
        identity: "inbound:1".into(),
        fields: BTreeMap::from([
            ("project".into(), Value::String("cairn".into())),
            ("provider".into(), Value::String("telegram".into())),
            ("conversation".into(), Value::String("telegram:42".into())),
            ("bindingKind".into(), Value::String("ambient".into())),
            ("addressed".into(), Value::Bool(false)),
            ("target".into(), Value::String("cairn://p/cairn".into())),
            ("text".into(), Value::String(text.into())),
        ]),
        origin: None,
        summary: Some(text.into()),
        route_provenance: None,
    }
}

pub async fn logged(
    orch: &Orchestrator,
    fact: &RouteFact,
    project_id: Option<&str>,
) -> (i64, String) {
    let id = cairn_core_base::storage::insert_fact(
        &orch.db.local,
        cairn_core_base::storage::NewFact {
            project_id: project_id.map(str::to_owned),
            source: fact.source.clone(),
            identity: fact.identity.clone(),
            record_ref: "cairn://p/cairn/42".into(),
            record_id: None,
            fields_json: serde_json::to_string(&fact.fields).unwrap(),
            summary: fact.summary.clone(),
            presence: "away".into(),
            actor_job_id: None,
            origin_principal_json: None,
            origin_appearance_json: None,
            route_provenance: None,
            minted_at: 1,
        },
        cairn_core_base::storage::LogDedupe::Unique,
    )
    .await
    .unwrap()
    .expect("a fresh row");
    let row = cairn_core_base::storage::get_fact(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap();
    (id, crate::event_uri(orch, &row).await)
}

pub fn at_event<'a>(project_id: Option<&'a str>, id: i64, uri: &'a str) -> RouteContext<'a> {
    RouteContext {
        project_id,
        project_path: None,
        event: Some(LoggedEvent { id, uri }),
    }
}

pub const PROJECT_FIXTURE: &str =
    "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'w', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES('i', 'p', 42, 'Target', 'active', 1, 1);";

pub async fn deciding_workspace(
    replies: Vec<Value>,
    routes: &[(&str, &str)],
) -> (
    Orchestrator,
    std::sync::Arc<cairn_core::internal::orchestrator::decide_fixtures::Scripted>,
) {
    let (orch, scripted, _) =
        cairn_core::internal::orchestrator::decide_fixtures::workspace_with_server(
            cairn_core::credentials::CustomProtocol::Decisions,
            Some("gateway-key"),
            "typesafe-ai/jev",
            replies,
        )
        .await;
    std::fs::create_dir_all(orch.config_dir.join("routes")).unwrap();
    for (name, body) in routes {
        std::fs::write(orch.config_dir.join(format!("routes/{name}.yaml")), body).unwrap();
    }
    orch.db.local.execute_batch(PROJECT_FIXTURE).await.unwrap();
    orch.db
            .local
            .execute_batch(
                "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('i12', 'p', 12, 'Twelve', 'active', 1, 1), ('i34', 'p', 34, 'Thirty-four', 'active', 1, 1);",
            )
            .await
            .unwrap();
    (orch, scripted)
}

pub fn choice_reply(name: &str, choice: &str, probabilities: &[(&str, f64)]) -> Value {
    serde_json::json!({
        "model": "typesafe-ai/jev",
        "answers": [{
            "type": "choice", "name": name, "choice": choice,
            "probabilities": probabilities.iter().map(|(value, probability)| serde_json::json!({"value": value, "probability": probability})).collect::<Vec<_>>()
        }],
        "usage": {"input_tokens": 30, "output_tokens": 0}
    })
}

pub fn in_project() -> RouteContext<'static> {
    RouteContext {
        project_id: Some("p"),
        project_path: None,
        event: None,
    }
}
