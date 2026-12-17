#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::*;
use crate::channels::bindings::{BindingKind, MESSAGE_CLASS_AGENT_TEXT};
use crate::channels::ledger::InboundRecord;
use crate::channels::RouteSubmissionCapture;
use crate::routes::{ChannelSubmission, Mint, Presence, RouteFact};
use cairn_core_base::storage::RowExt;
use cairn_uri::{build_project_uri, CairnResource};
use serde_json::json;
use std::collections::BTreeMap;
/// The route's id: the shipped file's stem.
pub const ROUTE: &str = "ambient-channel";
pub const PROJECT: &str = "cairn";
pub const FIRST: &str = "discord:1/2";
pub const SECOND: &str = "discord:3/4";
/// How the route's body names an ambient conversation of `PROJECT`.
pub const AMBIENT_LABEL: &str = "#ambient · cairn · Discord";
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
pub fn chartered() -> String {
    let rows: Vec<String> = CHARTERS
        .iter()
        .map(|(name, charter)| {
            format!("('t-{name}', 'p', '{name}', '{charter}', 'active', 'none', 1, 1)")
        })
        .collect();
    format!(
        "INSERT INTO threads(id, project_id, name, jurisdiction, status, attention, created_at, updated_at) VALUES {};",
        rows.join(", ")
    )
}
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
        .join("../../packs/core/routes/ambient-channel.yaml");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("reading {}: {error}", path.display()))
}
/// A workspace whose one decision offer is a native Decisions server answering
/// from `replies`, with project `cairn`, the shipped route installed, Discord
/// enabled, and both fixture conversations bound ambient to the project.
pub async fn ambient_workspace(
    replies: Vec<Value>,
    threads: &[&str],
) -> (
    Orchestrator,
    std::sync::Arc<crate::orchestrator::decide_fixtures::Scripted>,
) {
    let (orch, scripted, _) = crate::orchestrator::decide_fixtures::workspace_with_server(
        crate::credentials::CustomProtocol::Decisions,
        Some("gateway-key"),
        "typesafe-ai/jev",
        replies,
    )
    .await;
    install(&orch, threads).await;
    (orch, scripted)
}
pub async fn install(orch: &Orchestrator, threads: &[&str]) {
    std::fs::create_dir_all(orch.config_dir.join("routes")).unwrap();
    std::fs::write(
        orch.config_dir.join(format!("routes/{ROUTE}.yaml")),
        shipped_route(),
    )
    .unwrap();
    orch.db
        .local
        .execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'w', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);",
        )
        .await
        .unwrap();
    for batch in threads {
        orch.db.local.execute_batch(batch).await.unwrap();
    }
    // Merged into the settings the provider was saved in, so the decision
    // offer survives.
    let mut settings = crate::config::settings::load_settings(&orch.config_dir);
    settings.channels.discord.enabled = true;
    crate::config::settings::save_settings(&orch.config_dir, &settings).unwrap();
    for conversation in [FIRST, SECOND] {
        assert!(crate::channels::ledger::bind_target(
            &orch.db.local,
            "discord",
            conversation,
            &build_project_uri(PROJECT),
            BindingKind::Ambient,
            MESSAGE_CLASS_AGENT_TEXT,
            1,
        )
        .await
        .unwrap());
    }
}
/// One message as a channel router admits it.
pub struct Inbound<'a> {
    pub id: &'a str,
    provider: &'a str,
    pub conversation: &'a str,
    sender: &'a str,
    pub text: &'a str,
    binding_kind: &'a str,
    addressed: bool,
}
impl<'a> Inbound<'a> {
    pub fn ambient(id: &'a str, conversation: &'a str, sender: &'a str, text: &'a str) -> Self {
        Self {
            id,
            provider: "discord",
            conversation,
            sender,
            text,
            binding_kind: "ambient",
            addressed: false,
        }
    }
}
/// Record `inbound` and mint its `channel_message` the way the router's
/// admission does: the inbound row is the record, the fact names it.
pub async fn seed(orch: &Orchestrator, inbound: &Inbound<'_>) -> i64 {
    let received_at = 1_790_000_000_000;
    let target = build_project_uri(PROJECT);
    assert!(crate::channels::ledger::insert_inbound(
        &orch.db.local,
        &InboundRecord {
            id: inbound.id.into(),
            channel: inbound.provider.into(),
            provider_guid: None,
            sender: inbound.sender.into(),
            text: inbound.text.into(),
            received_at,
            rejection_reason: None,
            acknowledged_at: None,
            conversation: Some(inbound.conversation.into()),
            target_uri: Some(target.clone()),
            binding_kind: Some(inbound.binding_kind.into()),
            addressed_by: None,
            message_guid: None,
        },
    )
    .await
    .unwrap());
    let fields = BTreeMap::from([
        ("project".to_string(), json!(PROJECT)),
        ("provider".to_string(), json!(inbound.provider)),
        ("conversation".to_string(), json!(inbound.conversation)),
        ("conversationLabel".to_string(), json!(AMBIENT_LABEL)),
        ("sender".to_string(), json!(inbound.sender)),
        ("senderLabel".to_string(), json!("operator")),
        ("receivedAt".to_string(), json!(received_at)),
        ("bindingKind".to_string(), json!(inbound.binding_kind)),
        ("target".to_string(), json!(target)),
        ("addressed".to_string(), json!(inbound.addressed)),
        ("text".to_string(), json!(inbound.text)),
    ]);
    crate::routes::mint(
        orch,
        Mint {
            fact: RouteFact {
                source: "channel_message".into(),
                identity: format!("channel-message:{}", inbound.id),
                summary: None,
                fields,
                origin: None,
                route_provenance: None,
            },
            record_ref: CairnResource::ChannelsConversation {
                provider: "discord".into(),
                path: vec![PROJECT.into()],
            }
            .to_uri(),
            record_id: Some(inbound.id.into()),
            project_id: Some("p"),
            presence: Presence::Away,
            actor_job_id: None,
        },
    )
    .await
    .unwrap()
    .expect("a channel_message row")
}
/// What the lane did with one seeded message.
pub struct Routed {
    pub row: FactRow,
    /// This route's channel submissions, as handed to the Discord router.
    pub acknowledgements: Vec<ChannelSubmission>,
}
/// Seed `inbound`, drain the fact log, and keep what reached the router. The
/// stored row must not carry the message text: the lane hydrates it from the
/// inbound record.
pub async fn route(orch: &Orchestrator, inbound: &Inbound<'_>) -> Routed {
    let mut capture = RouteSubmissionCapture::new("discord").await;
    let id = seed(orch, inbound).await;
    let stored = cairn_core_base::storage::get_fact(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap();
    let stored_fields: BTreeMap<String, Value> = serde_json::from_str(&stored.fields_json).unwrap();
    assert!(
        !stored_fields.contains_key("text") && !stored.fields_json.contains(inbound.text),
        "the row stores pointers and labels, not the text: {}",
        stored.fields_json
    );
    drain_fact_log(orch).await;
    let acknowledgements = capture
        .take()
        .into_iter()
        .filter(|submission| submission.route_id == ROUTE)
        .collect();
    let row = cairn_core_base::storage::get_fact(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (row.route_state.as_str(), row.route_note.as_deref()),
        (route_state::DONE, None),
        "the row settles cleanly"
    );
    Routed {
        row,
        acknowledgements,
    }
}
/// `(thread name, route sender, content)` of every thread message, by name.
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
pub async fn route_messages(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE sender_name = ?1",
            (format!("route:{ROUTE}"),),
        )
        .await
        .unwrap()
        .unwrap_or_default()
}
pub async fn firings(orch: &Orchestrator) -> Vec<cairn_core_base::storage::RouteFiringRecord> {
    cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", ROUTE, 100)
        .await
        .unwrap()
}
pub fn delivered(citations: &str, event: &str, text: &str) -> String {
    format!(
        "Decision: {citations}.\nVia {AMBIENT_LABEL}, from operator. Event {event}.\nIf this isn't yours, answer the event: write cairn:@/events/feedback {{event: \"{event}\", verdict: not_mine | reroute, to?}}.\n\n{text}\n"
    )
}
/// A non-admitted outcome: no thread hears of it, and nothing is journaled as
/// delivered, dropped, or unrouted.
pub async fn assert_nothing_delivered(orch: &Orchestrator) {
    assert_eq!(route_messages(orch).await, 0);
    assert!(thread_messages(orch).await.is_empty());
    let firings = firings(orch).await;
    assert!(
        firings.is_empty(),
        "no delivery, and no dropped or unrouted firing: {firings:#?}"
    );
}
/// Addressed ambient text, unaddressed text in a structural conversation, and
/// ambient text on another provider are not this route's: nothing is asked,
/// delivered, acknowledged, or journaled.
#[tokio::test(flavor = "multi_thread")]
async fn messages_outside_unaddressed_ambient_discord_do_not_fire_the_route() {
    let (orch, server) = ambient_workspace(vec![], &[&chartered()]).await;
    let mut discord = RouteSubmissionCapture::new("discord").await;
    let mut telegram = RouteSubmissionCapture::new("telegram").await;
    let addressed = Inbound {
        addressed: true,
        ..Inbound::ambient("in-9", FIRST, "ada", "@devops is the build red?")
    };
    let structural = Inbound {
        binding_kind: "structural",
        ..Inbound::ambient("in-10", FIRST, "ada", "Is the build red?")
    };
    let elsewhere = Inbound {
        provider: "telegram",
        ..Inbound::ambient("in-11", "telegram:42", "ada", "Is the build red?")
    };
    let mut rows = Vec::new();
    for inbound in [&addressed, &structural, &elsewhere] {
        rows.push(seed(&orch, inbound).await);
    }
    drain_fact_log(&orch).await;
    for id in rows {
        let row = cairn_core_base::storage::get_fact(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (row.route_state.as_str(), row.route_note),
            (route_state::UNMATCHED, None),
            "no route's trigger matched, so the route lane never claimed it"
        );
    }
    let mut submitted = discord.take();
    submitted.extend(telegram.take());
    assert!(
        submitted
            .iter()
            .all(|submission| submission.route_id != ROUTE),
        "{submitted:#?}"
    );
    assert_eq!(server.calls(), 0);
    assert_nothing_delivered(&orch).await;
}
