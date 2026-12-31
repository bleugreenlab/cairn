use crate::common;

use std::sync::Arc;
use std::time::Duration;

use cairn_common::authorization::{
    AuthorityAudience, AuthorityLifetimeKind, AuthorityPrincipal, AuthorityProvenance,
};
use cairn_core::internal::authorization::permission::{
    resolve_permission_request, testing::desktop_approval, PermissionAnswer, PermissionDecision,
};
use cairn_core::internal::authorization::{self, normalize, GrantIssue, WORKSPACE_ID};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::served_api::{clients, ownership};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::served_api::ServedApiClient;
use cairn_mcp::handlers::write::handle_write;
use serde_json::{json, Value};

const ISSUE: &str = "run-issue";
const TASK: &str = "run-task";
const STRANGER: &str = "run-stranger";
const LEAD: &str = "run-lead";
const OTHER: &str = "run-other";

struct World {
    _temp: tempfile::TempDir,
    orch: Orchestrator,
    db: Arc<LocalDb>,
}

async fn world() -> World {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project = common::create_project(&db, "rvk").await;
    let snapshot = json!({
        "recipe": {"id": "r", "name": "r", "trigger": "manual", "nodes": [], "edges": []},
        "agents": {"builder": {"id": "builder", "name": "Builder", "description": "",
            "prompt": "", "tools": [], "models": [], "fence": "ask"}},
        "skills": {},
        "triggerContext": {"projectId": project, "triggerType": "manual"},
        "createdAt": 1
    })
    .to_string();
    let mut script = String::new();
    for thread in ["lead", "other"] {
        script.push_str(&format!(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('{thread}','{project}','{thread}','active','none',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot)
               VALUES('exec-{thread}','r','{project}','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,thread_id,project_id,agent_config_id,node_name,status,uri_segment,created_at,updated_at)
               VALUES('job-{thread}','exec-{thread}','{thread}','{project}','builder','Thread','running','thread',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('run-{thread}','{project}','job-{thread}','live',1,1);"
        ));
    }
    for (number, issue) in [(1, "issue"), (2, "stranger")] {
        script.push_str(&format!(
            "INSERT INTO issues(id,project_id,number,title,status,attention,parent_thread_id,created_at,updated_at)
               VALUES('i-{issue}','{project}',{number},'{issue}','active','none','lead',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('exec-{issue}','r','i-{issue}','{project}','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,issue_id,project_id,agent_config_id,node_name,status,uri_segment,created_at,updated_at)
               VALUES('job-{issue}','exec-{issue}','i-{issue}','{project}','builder','builder','running','builder',1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at)
               VALUES('run-{issue}','{project}','i-{issue}','job-{issue}','live',1,1);"
        ));
    }
    script.push_str(&format!(
        "INSERT INTO jobs(id,execution_id,issue_id,parent_job_id,project_id,agent_config_id,node_name,status,uri_segment,created_at,updated_at)
           VALUES('job-task','exec-issue','i-issue','job-issue','{project}','builder','task','running','task',1,1);
         INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at)
           VALUES('run-task','{project}','i-issue','job-task','live',1,1);"
    ));
    db.execute_script(script).await.unwrap();
    let orch = common::orchestrator(&temp, db.clone());
    World {
        _temp: temp,
        orch,
        db,
    }
}

fn request(run: &str, changes: Value) -> McpCallbackRequest {
    serde_json::from_value(json!({
        "cwd": "/tmp", "tool": "write", "run_id": run,
        "tool_use_id": uuid::Uuid::new_v4().to_string(),
        "payload": {"changes": changes}
    }))
    .unwrap()
}

fn listing(ids: &[&str]) -> Value {
    json!([{"target": "cairn://models/clients", "mode": "patch", "payload": {"revoke": ids}}])
}

fn single(id: &str) -> Value {
    json!([{
        "target": format!("cairn://models/clients/{id}"), "mode": "patch",
        "payload": {"revoke": true}
    }])
}

impl World {
    async fn minted_by(&self, run: &str, name: &str) -> (ServedApiClient, String) {
        let minter = ownership::minter(&self.orch, &request(run, json!([])))
            .await
            .unwrap();
        assert!(minter.is_some(), "{run} acts for a thread or an issue");
        clients::mint_client(
            &self.db,
            name,
            None,
            true,
            AuthorityProvenance::default(),
            minter.as_ref(),
        )
        .await
        .unwrap()
    }

    async fn unrecorded(&self, name: &str) -> (ServedApiClient, String) {
        clients::mint_client(
            &self.db,
            name,
            None,
            true,
            AuthorityProvenance::default(),
            None,
        )
        .await
        .unwrap()
    }

    async fn write(&self, run: &str, changes: Value) -> String {
        handle_write(&self.orch, &request(run, changes)).await
    }

    async fn cards(&self) -> i64 {
        self.db
            .query_opt_i64("SELECT COUNT(*) FROM permission_requests", ())
            .await
            .unwrap()
            .unwrap()
    }

    async fn answered(
        &self,
        run: &str,
        changes: Value,
        decision: PermissionDecision,
        lifetime: AuthorityLifetimeKind,
        while_waiting: impl std::future::Future<Output = ()>,
    ) -> (String, Value) {
        let answer = async {
            let pending = async {
                loop {
                    let card = self
                        .db
                        .query_opt(
                            "SELECT id, tool_input FROM permission_requests WHERE status='pending'",
                            (),
                            |row| Ok((row.text(0)?, row.text(1)?)),
                        )
                        .await
                        .unwrap();
                    if let Some(card) = card {
                        return card;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            let (id, input) = tokio::time::timeout(Duration::from_secs(20), pending)
                .await
                .expect("the write raises a card");
            while_waiting.await;
            resolve_permission_request(
                &self.orch,
                &id,
                PermissionAnswer::from_operator(decision, desktop_approval())
                    .with_lifetime(Some(lifetime)),
            )
            .await
            .unwrap();
            serde_json::from_str(&input).unwrap()
        };
        tokio::join!(self.write(run, changes), answer)
    }

    async fn record(&self, client: &ServedApiClient) -> (bool, String) {
        let client = clients::find(&self.db, &client.id).await.unwrap().unwrap();
        (
            client.revoked_at.is_some(),
            client.revoked_by.unwrap_or_default(),
        )
    }

    async fn works(&self, key: &str, client: &ServedApiClient) -> bool {
        let authenticates = clients::authenticate(&self.db, key)
            .await
            .unwrap()
            .is_some();
        let grants = clients::correspondence_grants(&self.db, client)
            .await
            .unwrap();
        assert_eq!(
            authenticates,
            !grants.is_empty(),
            "a key and its grants end together"
        );
        authenticates
    }
}

#[tokio::test]
async fn a_thread_or_issue_revokes_the_keys_minted_for_it_without_a_card() {
    let world = world().await;
    let (own, own_key) = world.minted_by(ISSUE, "own").await;
    let (tasks, tasks_key) = world.minted_by(TASK, "tasks").await;
    let (threads, threads_key) = world.minted_by(LEAD, "threads").await;
    let (finished, finished_key) = world.minted_by(ISSUE, "finished").await;
    let (moved, moved_key) = world.minted_by(ISSUE, "moved").await;

    world.write(ISSUE, single(&own.id)).await;
    world.write(ISSUE, listing(&[&tasks.id])).await;
    world.write(LEAD, single(&threads.id)).await;
    world
        .db
        .execute("UPDATE issues SET status='merged' WHERE id='i-issue'", ())
        .await
        .unwrap();
    world.write(LEAD, single(&finished.id)).await;
    world
        .db
        .execute(
            "UPDATE issues SET parent_thread_id='other' WHERE id='i-issue'",
            (),
        )
        .await
        .unwrap();
    world.write(OTHER, single(&moved.id)).await;

    assert_eq!(world.cards().await, 0);
    for (client, key, run) in [
        (&own, &own_key, ISSUE),
        (&tasks, &tasks_key, ISSUE),
        (&threads, &threads_key, LEAD),
        (&finished, &finished_key, LEAD),
        (&moved, &moved_key, OTHER),
    ] {
        let (revoked, by) = world.record(client).await;
        assert!(revoked && by.contains(run), "{}: {by}", client.name);
        assert!(!world.works(key, client).await);
        assert_eq!(
            cairn_db::storage::served_api::client_revoke_requester(&world.db, &client.id)
                .await
                .unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn one_card_covers_a_list_and_revokes_exactly_the_listed_clients() {
    let world = world().await;
    let (first, first_key) = world.unrecorded("first").await;
    let (second, second_key) = world.unrecorded("second").await;
    let (raced, _) = world.unrecorded("raced").await;
    let (issues, issues_key) = world.minted_by(ISSUE, "issues").await;
    let (unlisted, unlisted_key) = world.unrecorded("unlisted").await;
    let ids = [
        first.id.as_str(),
        second.id.as_str(),
        raced.id.as_str(),
        issues.id.as_str(),
    ];

    let (declined, card) = world
        .answered(
            STRANGER,
            listing(&ids),
            PermissionDecision::Deny,
            AuthorityLifetimeKind::Once,
            async {},
        )
        .await;
    assert_eq!(
        serde_json::from_str::<Value>(&declined).unwrap()["applied"],
        json!([])
    );
    let mut shown: Vec<&str> = card["authority"]["facts"]["client_revoke"]
        .as_array()
        .unwrap()
        .iter()
        .map(|client| client["id"].as_str().unwrap())
        .collect();
    shown.sort_unstable();
    let mut expected = ids.to_vec();
    expected.sort_unstable();
    assert_eq!(shown, expected);
    assert!(world.works(&first_key, &first).await);
    assert!(world.works(&second_key, &second).await);
    assert!(world.works(&issues_key, &issues).await);

    let mut reused = None;
    let (accepted, _) = world
        .answered(
            STRANGER,
            listing(&ids),
            PermissionDecision::Allow,
            AuthorityLifetimeKind::Standing,
            async {
                assert!(clients::revoke(&world.db, &raced, "Settings")
                    .await
                    .unwrap());
                reused = Some(world.unrecorded("raced").await);
            },
        )
        .await;
    assert_eq!(world.cards().await, 2, "one card for each request");
    assert!(accepted.contains("was already revoked"), "{accepted}");
    assert_eq!(world.record(&raced).await, (true, "Settings".to_string()));
    for (client, key) in [
        (&first, &first_key),
        (&second, &second_key),
        (&issues, &issues_key),
    ] {
        let (revoked, by) = world.record(client).await;
        assert!(revoked && by.starts_with("the operator"), "{by}");
        assert!(!world.works(key, client).await);
        let requester =
            cairn_db::storage::served_api::client_revoke_requester(&world.db, &client.id)
                .await
                .unwrap();
        assert!(
            serde_json::to_string(&requester)
                .unwrap()
                .contains(STRANGER),
            "{requester:?}"
        );
    }
    let (reused, reused_key) = reused.unwrap();
    assert!(world.works(&reused_key, &reused).await);
    assert!(world.works(&unlisted_key, &unlisted).await);
    let lifetimes = world
        .db
        .query_text(
            "SELECT group_concat(lifetime_kind) FROM authority_grants
              WHERE json_extract(principal_json,'$.run_id')='run-stranger'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(lifetimes.as_deref(), Some("once"));
}

#[tokio::test]
async fn an_accepted_card_is_the_operators_act_even_if_only_the_agents_own_key_is_left() {
    let world = world().await;
    let (own, own_key) = world.minted_by(ISSUE, "own").await;
    let (foreign, _) = world.unrecorded("foreign").await;
    world
        .answered(
            ISSUE,
            listing(&[&own.id, &foreign.id]),
            PermissionDecision::Allow,
            AuthorityLifetimeKind::Once,
            async {
                assert!(clients::revoke(&world.db, &foreign, "Settings")
                    .await
                    .unwrap());
            },
        )
        .await;
    assert!(!world.works(&own_key, &own).await);
    let (_, by) = world.record(&own).await;
    assert!(by.starts_with("the operator"), "{by}");
    let requester = cairn_db::storage::served_api::client_revoke_requester(&world.db, &own.id)
        .await
        .unwrap();
    assert!(serde_json::to_string(&requester).unwrap().contains(ISSUE));
    let unspent = world
        .db
        .query_opt_i64(
            "SELECT COUNT(*) FROM authority_grants
              WHERE lifetime_kind='once' AND consumed_at IS NULL",
            (),
        )
        .await
        .unwrap();
    assert_eq!(unspent, Some(0));
}

#[tokio::test]
async fn no_other_approval_covers_a_revoke_and_nobody_is_asked_twice_or_for_nothing() {
    let world = world().await;
    let (first, first_key) = world.unrecorded("first").await;
    let (second, second_key) = world.unrecorded("second").await;
    authorization::issue_grant(
        &world.db,
        GrantIssue {
            request: normalize::workspace_settings_write(WORKSPACE_ID, "servedApi").unwrap(),
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            lifetime: AuthorityLifetimeKind::Standing,
            request_id: None,
            turn_id: None,
            session_id: None,
            expires_at: None,
            provenance: AuthorityProvenance::default(),
            constraints: Default::default(),
        },
    )
    .await
    .unwrap();

    let separate = json!([single(&first.id)[0], single(&second.id)[0]]);
    let refused = world.write(STRANGER, separate).await;
    assert!(
        refused.contains(&first.id) && refused.contains(&second.id),
        "{refused}"
    );
    world
        .write(STRANGER, listing(&[&first.id, "cli_nobody"]))
        .await;
    assert_eq!(world.cards().await, 0);
    assert!(world.works(&first_key, &first).await);

    world
        .answered(
            STRANGER,
            single(&first.id),
            PermissionDecision::Deny,
            AuthorityLifetimeKind::Once,
            async {},
        )
        .await;
    assert!(world.works(&first_key, &first).await);
    assert!(world.works(&second_key, &second).await);

    clients::revoke(&world.db, &first, "Settings")
        .await
        .unwrap();
    let again = world.write(STRANGER, single(&first.id)).await;
    assert!(again.contains("was already revoked"), "{again}");
    assert_eq!(world.cards().await, 1);
}

#[tokio::test]
async fn a_failed_grant_write_keeps_that_client_live_and_a_retry_finishes_it() {
    let world = world().await;
    let (stuck, stuck_key) = world.minted_by(ISSUE, "stuck").await;
    let (fine, fine_key) = world.minted_by(ISSUE, "fine").await;
    world
        .db
        .execute_batch(&format!(
            "CREATE TRIGGER refuse_grant_revoke BEFORE UPDATE ON authority_grants
             WHEN json_extract(NEW.principal_json,'$.actor.id')='{}'
             BEGIN SELECT RAISE(ABORT,'grant write refused'); END;",
            stuck.id
        ))
        .await
        .unwrap();
    let report = world.write(ISSUE, listing(&[&stuck.id, &fine.id])).await;
    assert!(report.contains("not revoked"), "{report}");
    assert!(world.works(&stuck_key, &stuck).await);
    assert!(!world.works(&fine_key, &fine).await);

    world
        .db
        .execute_batch("DROP TRIGGER refuse_grant_revoke;")
        .await
        .unwrap();
    world.write(ISSUE, single(&stuck.id)).await;
    assert!(!world.works(&stuck_key, &stuck).await);
}

#[tokio::test]
async fn a_mint_records_the_run_that_asked_and_never_a_name_in_the_payload() {
    let world = world().await;
    let mint = json!([{
        "target": "cairn://models/clients", "mode": "append", "payload": {"name": "dig"}
    }]);
    world
        .answered(
            ISSUE,
            mint,
            PermissionDecision::Allow,
            AuthorityLifetimeKind::Once,
            async {},
        )
        .await;
    let claimed = json!([{
        "target": "cairn://models/clients", "mode": "append",
        "payload": {"name": "claimed", "minted_for_issue_id": "i-stranger", "minter": STRANGER}
    }]);
    let (refused, _) = world
        .answered(
            ISSUE,
            claimed,
            PermissionDecision::Allow,
            AuthorityLifetimeKind::Once,
            async {},
        )
        .await;
    assert!(refused.contains("Unknown payload key"), "{refused}");
    let minted = clients::list(&world.db).await.unwrap();
    assert_eq!(minted.len(), 1);
    let minter = cairn_db::storage::served_api::client_minter(&world.db, &minted[0].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        minter.minted_for,
        cairn_db::storage::served_api::MintedFor::Issue("i-issue".into())
    );
}
