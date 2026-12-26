use cairn_core::internal::orchestrator::{AttentionEvent, AttentionFact, Orchestrator};
use cairn_core::models::{IssueAttention, IssueStatus, Label};
use cairn_core::routes::lifecycle::*;
use cairn_core::routes::Presence;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, SearchIndex};
use std::sync::Arc;

fn test_origin() -> cairn_core_base::issues::authorship::IssueAuthorship {
    cairn_core_base::issues::authorship::installation_machine_authorship("test-device", 1).unwrap()
}

#[test]
fn repeated_attention_observations_share_one_fact_identity() {
    let event = |updated_at| AttentionEvent {
        issue_id: "i".into(),
        issue_uri: "cairn://p/cairn/42".into(),
        fact: AttentionFact::AgentIdleWithWork {
            detail_uri: "cairn://p/cairn/42/1/builder/pr".into(),
        },
        attention: IssueAttention::NeedsApproval,
        status: IssueStatus::Waiting,
        updated_at,
        route_provenance: None,
    };

    assert_eq!(
        attention_fact(event(1), "cairn", &[], test_origin()).identity,
        attention_fact(event(999), "cairn", &[], test_origin()).identity,
        "poll timestamps must not mint new identities for one review-ready fact"
    );
}

#[tokio::test]
async fn attention_producer_carries_machine_origin_through_issue_sink() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config");
    std::fs::create_dir_all(config.join("routes")).unwrap();
    std::fs::write(
            config.join("routes/attention-issue.yaml"),
            "name: attention issue\ndescription: test\nwhen:\n  - fact: attention\nto:\n  kind: issue\n  labels: [routed]\n",
        )
        .unwrap();
    let db = Arc::new(migrated_test_db("attention-routes-issue-origin.db").await);
    db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',42,'Target','active',1,1);",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    let expected_device_id = orch.anon_device_manager.device_id();

    mint_attention(
        &orch,
        AttentionEvent {
            issue_id: "i".into(),
            issue_uri: "cairn://p/cairn/42".into(),
            fact: AttentionFact::AgentIdleWithWork {
                detail_uri: "cairn://p/cairn/42".into(),
            },
            attention: IssueAttention::Idle,
            status: IssueStatus::Waiting,
            updated_at: 2,
            route_provenance: None,
        },
    )
    .await
    .unwrap();
    cairn_core::routes::drain_fact_log(&orch).await;

    let (author, appearance) = db
            .query_opt(
                "SELECT author_principal_json, appearance_snapshot_json FROM issues WHERE id != 'i' ORDER BY created_at DESC LIMIT 1",
                (),
                |row| Ok((cairn_core_base::storage::RowExt::text(row, 0)?, cairn_core_base::storage::RowExt::text(row, 1)?)),
            )
            .await
            .unwrap()
            .expect("the real attention producer must reach the issue sink");
    let authorship = cairn_core_base::issues::authorship::decode_issue_authorship(
        Some(author),
        Some(appearance),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        authorship.author,
        cairn_common::identity::PrincipalRef::Machine {
            device_id: expected_device_id,
        }
    );
    assert_eq!(authorship.appearance.evidence().at, 0);
}

#[test]
fn content_change_at_one_uri_mints_a_new_fact_identity() {
    let event = |version| AttentionEvent {
        issue_id: "i".into(),
        issue_uri: "cairn://p/cairn/42".into(),
        fact: AttentionFact::ArtifactWritten {
            detail_uri: "cairn://p/cairn/42/1/builder/create-pr".into(),
            content: cairn_core::internal::orchestrator::attention::ArtifactSummary {
                output_name: "create-pr".into(),
                version,
                confirmed: true,
                title: Some("Review".into()),
                summary: None,
                artifact_type: "create-pr".into(),
            },
        },
        attention: IssueAttention::NeedsApproval,
        status: IssueStatus::Waiting,
        updated_at: i64::from(version),
        route_provenance: None,
    };

    assert_ne!(
        attention_fact(event(1), "cairn", &[], test_origin()).identity,
        attention_fact(event(2), "cairn", &[], test_origin()).identity,
        "content-bearing fact variants at one URI remain distinct"
    );
}

#[test]
fn a_clause_naming_any_attached_label_matches_by_slug_or_display_name() {
    let label = |id: &str, name: &str| Label {
        id: id.into(),
        workspace_id: "default".into(),
        name: name.into(),
        color: "#000000".into(),
        created_at: 1,
        updated_at: 1,
    };
    let fact = attention_fact(
        AttentionEvent {
            issue_id: "i".into(),
            issue_uri: "cairn://p/cairn/42".into(),
            fact: AttentionFact::AgentIdleWithWork {
                detail_uri: "cairn://p/cairn/42".into(),
            },
            attention: IssueAttention::Idle,
            status: IssueStatus::Waiting,
            updated_at: 1,
            route_provenance: None,
        },
        "cairn",
        &[label("needs-review", "Needs Review"), label("ui", "ui")],
        test_origin(),
    );

    assert_eq!(
        fact.fields["label"],
        serde_json::json!(["needs-review", "Needs Review", "ui"])
    );

    let clause = |yaml: &str| -> Vec<std::collections::BTreeMap<String, serde_json::Value>> {
        serde_yaml::from_str(yaml).unwrap()
    };
    let matches_clause = |yaml: &str| {
        cairn_core::routes::matches(
            &clause(yaml),
            &cairn_core::routes::Fact {
                source: &fact.source,
                fields: &fact.fields,
                presence: Presence::Away,
            },
        )
    };

    assert!(matches_clause(
        "- { fact: attention, label: [needs-review] }"
    ));
    assert!(matches_clause(
        "- { fact: attention, label: [Needs Review] }"
    ));
    assert!(matches_clause("- { fact: attention, label: [ui, absent] }"));
    assert!(!matches_clause("- { fact: attention, label: [absent] }"));
}

#[tokio::test]
async fn attention_state_is_recorded_once_per_transition() {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(migrated_test_db("attention-transitions.db").await);
    db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',42,'Target','active',1,1);",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    let event = |status, updated_at| AttentionEvent {
        issue_id: "i".into(),
        issue_uri: "cairn://p/cairn/42".into(),
        fact: AttentionFact::AgentIdleWithWork {
            detail_uri: "cairn://p/cairn/42".into(),
        },
        attention: IssueAttention::Idle,
        status,
        updated_at,
        route_provenance: None,
    };
    let rows = || async {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM fact_log WHERE source = 'attention'",
            (),
        )
        .await
        .unwrap()
    };

    mint_attention(&orch, event(IssueStatus::Waiting, 1))
        .await
        .unwrap();
    mint_attention(&orch, event(IssueStatus::Waiting, 2))
        .await
        .unwrap();
    assert_eq!(rows().await, Some(1), "two polls of one state are one row");
    mint_attention(&orch, event(IssueStatus::Active, 3))
        .await
        .unwrap();
    mint_attention(&orch, event(IssueStatus::Waiting, 4))
        .await
        .unwrap();
    assert_eq!(
        rows().await,
        Some(3),
        "A, B, then A again are three transitions"
    );
}

#[tokio::test]
async fn attention_message_sink_fires_without_channel_runtime() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config");
    std::fs::create_dir_all(config.join("routes")).unwrap();
    std::fs::write(
            config.join("routes/attention-message.yaml"),
            "name: attention message\ndescription: test\nwhen:\n  - fact: attention\nto:\n  kind: message\n  target: cairn://p/cairn/42\n",
        )
        .unwrap();
    let db = Arc::new(migrated_test_db("attention-routes-no-channel.db").await);
    db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',42,'Target','active',1,1);",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);

    mint_attention(
        &orch,
        AttentionEvent {
            issue_id: "i".into(),
            issue_uri: "cairn://p/cairn/42".into(),
            fact: AttentionFact::AgentIdleWithWork {
                detail_uri: "cairn://p/cairn/42".into(),
            },
            attention: IssueAttention::Idle,
            status: IssueStatus::Waiting,
            updated_at: 2,
            route_provenance: None,
        },
    )
    .await
    .unwrap();
    cairn_core::routes::drain_fact_log(&orch).await;

    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE channel_type='issue' AND channel_id='cairn/42'",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn label_filtered_attention_route_fires_only_for_the_labelled_issue() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config");
    std::fs::create_dir_all(config.join("routes")).unwrap();
    std::fs::write(
            config.join("routes/signal-only.yaml"),
            "name: signal only\ndescription: test\nwhen:\n  - fact: attention\n    label: [signal]\nto:\n  kind: message\n  target: cairn://p/cairn/42\n",
        )
        .unwrap();
    let db = Arc::new(migrated_test_db("attention-routes-label-filter.db").await);
    db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('labelled','p',42,'Labelled','active',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('bare','p',43,'Bare','active',1,1);
             INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at) VALUES('signal','w','signal','#000000',1,1);
             INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at) VALUES('noise','w','noise','#000000',1,1);
             INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES('labelled','noise',1);
             INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES('labelled','signal',1);",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);

    let event = |issue_id: &str, number: u32| AttentionEvent {
        issue_id: issue_id.into(),
        issue_uri: format!("cairn://p/cairn/{number}"),
        fact: AttentionFact::AgentIdleWithWork {
            detail_uri: format!("cairn://p/cairn/{number}"),
        },
        attention: IssueAttention::Idle,
        status: IssueStatus::Waiting,
        updated_at: 2,
        route_provenance: None,
    };
    let fired = || async {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE channel_type='issue' AND channel_id='cairn/42'",
            (),
        )
        .await
        .unwrap()
    };

    mint_attention(&orch, event("bare", 43)).await.unwrap();
    cairn_core::routes::drain_fact_log(&orch).await;
    assert_eq!(fired().await, Some(0), "an unlabelled issue must not fire");

    mint_attention(&orch, event("labelled", 42)).await.unwrap();
    cairn_core::routes::drain_fact_log(&orch).await;
    assert_eq!(
        fired().await,
        Some(1),
        "a route filtered on `signal` must fire for an issue carrying it"
    );
}
