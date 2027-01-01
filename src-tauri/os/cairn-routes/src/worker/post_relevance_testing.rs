use std::collections::BTreeMap;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::FactRow;
use serde_json::Value;

use super::posts_testing::post;
use super::{drain_fact_log, fact_row_uri};
use crate::decision::revision;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_core::internal::orchestrator::decide_fixtures::{self, Scripted};
use cairn_core::models::Post;
use cairn_core_base::storage::RowExt;

use serde_json::json;
use std::sync::Arc;

pub const ROUTE: &str = "post-relevance";

pub const PROJECT: &str = "cairn";

pub const SENDER: &str = "route:post-relevance";

pub const FEED: &str = r#"{"fact":"post_created"}"#;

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

pub fn shipped_route() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../packs/core/routes/post-relevance.yaml");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("reading {}: {error}", path.display()))
}

pub fn session(thread: &str) -> String {
    format!("j-{thread}")
}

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
    cairn_core::routes::fixture::standing_triggers(
        &orch.db.local,
        &session("reader"),
        &format!("[{FEED}]"),
    )
    .await;
}

pub async fn workspace(replies: Vec<Value>) -> (Orchestrator, Arc<Scripted>) {
    let (orch, scripted, _) = decide_fixtures::workspace_with_server(
        cairn_core::credentials::CustomProtocol::Decisions,
        Some("gateway-key"),
        "typesafe-ai/jev",
        replies,
    )
    .await;
    install(&orch, true).await;
    (orch, scripted)
}

pub fn distribution(named: &[(&str, f64)]) -> Vec<(&'static str, f64)> {
    let rest =
        (1.0 - named.iter().map(|(_, p)| p).sum::<f64>()) / (CHARTERS.len() - named.len()) as f64;
    CHARTERS
        .iter()
        .map(|(name, _)| {
            let given = named.iter().find(|(named, _)| named == name);
            (*name, given.map_or(rest, |(_, p)| *p))
        })
        .collect()
}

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
    let stored =
        cairn_core_base::storage::latest_fact_for_subject(&orch.db.local, "post_created", &subject)
            .await
            .unwrap()
            .expect("the post's row");
    let stored_fields: BTreeMap<String, Value> = serde_json::from_str(&stored.fields_json).unwrap();
    assert!(
        !stored_fields.contains_key("text") && !stored.fields_json.contains(content),
        "the row stores pointers and labels, not the post: {}",
        stored.fields_json
    );
    (post, stored.id)
}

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

pub async fn delivered(orch: &Orchestrator, citations: &str, published: &Published) -> String {
    let text = cairn_core::internal::orchestrator::wakes::render_post_wake(
        &orch.db.local,
        &published.uri(),
    )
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
