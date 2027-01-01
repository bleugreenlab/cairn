use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use cairn_core::internal::orchestrator::{AttentionEvent, AttentionFact, Orchestrator};
use cairn_core::models::{IssueAttention, IssueStatus};
use cairn_core::routes::fixture::{orchestrator, orchestrator_with};
use cairn_core::routes::log::MintOwned;
use cairn_core::routes::{
    installation_machine_origin, mint, spawn_mint_deferred, with_provenance, Mint, Presence,
    RouteFact,
};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{route_state, LocalDb, RowExt};
use cairn_routes::worker::testing::{github_fact, mint_github};
use cairn_routes::{drain_fact_log, mint_attention};
use serde_json::Value;

const ON_COMMENT: &str = "name: comments\ndescription: test\nwhen:\n  - fact: github_comment\nto:\n  kind: message\n  target: cairn://p/cairn/42\n";
const ON_ATTENTION: &str = "name: attention\ndescription: test\nwhen:\n  - fact: attention\nto:\n  kind: message\n  target: cairn://p/cairn\n";

async fn firings(db: &LocalDb, route: &str) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM route_firings WHERE route_id = ?1 AND status = 'fired'",
        (route.to_string(),),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn newest(db: &LocalDb, source: &str) -> (Option<String>, String) {
    db.query_opt(
        "SELECT route_provenance, route_state FROM fact_log WHERE source = ?1 ORDER BY id DESC LIMIT 1",
        (source.to_string(),),
        |row| Ok((row.opt_text(0)?, row.text(1)?)),
    )
    .await
    .unwrap()
    .expect("a stored fact")
}

fn marked(route: &str) -> (Option<String>, String) {
    (
        Some(route.to_string()),
        route_state::ROUTE_GENERATED.to_string(),
    )
}

fn attention(status: IssueStatus) -> AttentionEvent {
    AttentionEvent {
        issue_id: "i".into(),
        issue_uri: "cairn://p/cairn/42".into(),
        fact: AttentionFact::AgentIdleWithWork {
            detail_uri: "cairn://p/cairn/42".into(),
        },
        attention: IssueAttention::Idle,
        status,
        updated_at: 1,
        route_provenance: None,
    }
}

#[tokio::test]
async fn a_fact_minted_inside_a_route_is_marked_and_fires_no_route() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[("comments", ON_COMMENT)]).await;
    crate::common::unit_test_defaults(&orch);

    mint_github(&orch, 1).await.unwrap();
    drain_fact_log(&orch).await;
    assert_eq!(
        newest(&db, "github_comment").await,
        (None, route_state::DONE.to_string())
    );
    assert_eq!(
        firings(&db, "comments").await,
        1,
        "the route matches this fact"
    );

    with_provenance("origin".into(), mint_github(&orch, 2))
        .await
        .unwrap();
    drain_fact_log(&orch).await;
    assert_eq!(newest(&db, "github_comment").await, marked("origin"));

    with_provenance("deferred".into(), async {
        spawn_mint_deferred(&orch, async {
            Ok(MintOwned {
                fact: github_fact(3),
                record_ref: "https://github.com/o/r/issues/1#issuecomment-3".into(),
                record_id: Some("3".into()),
                project_id: Some("p".into()),
                presence: Some(Presence::Away),
                actor_job_id: None,
            })
        });
    })
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while db
            .query_opt_i64(
                "SELECT 1 FROM fact_log WHERE identity = 'github-comment:3'",
                (),
            )
            .await
            .unwrap()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the deferred mint lands");
    drain_fact_log(&orch).await;
    assert_eq!(newest(&db, "github_comment").await, marked("deferred"));

    assert_eq!(
        firings(&db, "comments").await,
        1,
        "neither marked fact fires it"
    );
}

#[tokio::test]
async fn attention_raised_inside_a_route_stays_marked_across_the_minter_handoff() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[("attention", ON_ATTENTION)]).await;
    crate::common::unit_test_defaults(&orch);
    let mut events = orch.attention_changed.subscribe();

    orch.emit_attention_event(attention(IssueStatus::Waiting));
    mint_attention(&orch, events.recv().await.unwrap())
        .await
        .unwrap();
    drain_fact_log(&orch).await;
    assert_eq!(
        firings(&db, "attention").await,
        1,
        "the route matches this fact"
    );

    with_provenance("origin".into(), async {
        orch.emit_attention_event(attention(IssueStatus::Active));
    })
    .await;
    mint_attention(&orch, events.recv().await.unwrap())
        .await
        .unwrap();
    drain_fact_log(&orch).await;
    assert_eq!(newest(&db, "attention").await, marked("origin"));
    assert_eq!(firings(&db, "attention").await, 1);
}

struct AttentionOnChange {
    table: &'static str,
    orch: Arc<OnceLock<Orchestrator>>,
    raised: AtomicBool,
}

impl EventEmitter for AttentionOnChange {
    fn emit(&self, event: &str, payload: Value) -> Result<(), String> {
        if event == "db-change" && payload["table"] == self.table {
            if let Some(orch) = self.orch.get() {
                if !self.raised.swap(true, Ordering::SeqCst) {
                    orch.emit_attention_event(attention(IssueStatus::Active));
                }
            }
        }
        Ok(())
    }

    fn emit_empty(&self, _event: &str) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_sink_delivers_inside_the_provenance_the_engine_reads() {
    for (route, table, sink) in [
        (
            "by-message",
            "messages",
            "{ kind: message, target: 'cairn://p/cairn/42' }",
        ),
        (
            "by-label",
            "issue_labels",
            "{ kind: label, issue: { value: 'cairn://p/cairn/42' }, labels: [routed] }",
        ),
        (
            "by-issue",
            "issue_labels",
            "{ kind: issue, labels: [routed] }",
        ),
    ] {
        let definition = format!(
            "name: {route}\ndescription: test\nnodes:\n  - id: in\n    type: trigger\n    when: {{ fact: github_comment }}\n  - id: out\n    type: sink\n    sink: {sink}\nedges:\n  - {{ from: in, to: out }}\n"
        );
        let temp = tempfile::tempdir().unwrap();
        let raises_into = Arc::new(OnceLock::new());
        let (orch, db) = orchestrator_with(
            temp.path(),
            &[(route, &definition), ("attention", ON_ATTENTION)],
            TestServicesBuilder::new().with_emitter(AttentionOnChange {
                table,
                orch: raises_into.clone(),
                raised: AtomicBool::new(false),
            }),
        )
        .await;
        crate::common::unit_test_defaults(&orch);
        assert!(raises_into.set(orch.clone()).is_ok());
        let mut events = orch.attention_changed.subscribe();

        mint(
            &orch,
            Mint {
                fact: RouteFact {
                    origin: Some(installation_machine_origin(&orch).unwrap()),
                    ..github_fact(1)
                },
                record_ref: "https://github.com/o/r/issues/1#issuecomment-1".into(),
                record_id: Some("1".into()),
                project_id: Some("p"),
                presence: Presence::Away,
                actor_job_id: None,
            },
        )
        .await
        .unwrap();
        drain_fact_log(&orch).await;
        assert_eq!(firings(&db, route).await, 1, "{route} delivers");

        let raised = events.try_recv().expect("the sink announced its write");
        assert_eq!(raised.route_provenance.as_deref(), Some(route));
        mint_attention(&orch, raised).await.unwrap();
        drain_fact_log(&orch).await;
        assert_eq!(newest(&db, "attention").await, marked(route));
        assert_eq!(firings(&db, "attention").await, 0, "{route}");

        mint_attention(&orch, attention(IssueStatus::Waiting))
            .await
            .unwrap();
        drain_fact_log(&orch).await;
        assert_eq!(
            firings(&db, "attention").await,
            1,
            "the attention route fires for a fact no route caused"
        );
    }
}
