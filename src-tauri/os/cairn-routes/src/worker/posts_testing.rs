pub use cairn_core::routes::fixture::*;

use std::collections::BTreeMap;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::FactRow;
use serde_json::Value;

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
    VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_core::models::{CreatePost, CreatePostComment, Post, PostComment};
use cairn_core_base::storage::{LocalDb, RowExt};

pub const FEED: &str = r#"{"fact":"post_created"}"#;

pub const WRITER_HOME: &str = "cairn://p/cairn/42/1/builder";

pub async fn homes(db: &LocalDb) {
    db.execute_batch(
            "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('writer-run','writer','running',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t2','p','other','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher2','t2','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher2-run','watcher2','running',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t3','p','feed','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('reader','t3','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('reader-run','reader','running',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('tq','q','ui','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('outsider','tq','q','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('outsider-run','outsider','running',1,1);",
        )
        .await
        .unwrap();
}

pub fn agent(node: &str) -> (PrincipalRef, AppearanceSnapshot) {
    let run = "d575806b-1a4d-4a1e-9b0e-2f3c4d5e6f70";
    let author = PrincipalRef::Agent {
        node: node.to_string(),
        run_id: Some(run.to_string()),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::NodeSession,
        VerificationStatus::Verified,
        None,
        None,
        Some(run.to_string()),
        None,
        VerificationStrength::new("session-bound").unwrap(),
        900,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ResourcePatch,
        Address::Resource {
            node: node.to_string(),
        },
        verification,
        900,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None).unwrap();
    (author, appearance)
}

pub fn human() -> (PrincipalRef, AppearanceSnapshot) {
    let author = PrincipalRef::Human {
        issuer: "https://identity.example".to_string(),
        subject: "operator".to_string(),
        organization: None,
    };
    let verification = VerificationRecord::new(
        VerificationMethod::JwtOperator,
        VerificationStatus::Verified,
        Some("https://identity.example".to_string()),
        Some("operator".to_string()),
        None,
        None,
        VerificationStrength::new("strong").unwrap(),
        900,
        vec![cairn_common::identity::ProofAlgorithm::Ed25519],
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedOperator,
        Address::Invoke { origin: None },
        verification,
        900,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None).unwrap();
    (author, appearance)
}

pub async fn post(
    orch: &Orchestrator,
    project: Option<&str>,
    title: &str,
    content: &str,
    (author, appearance): (PrincipalRef, AppearanceSnapshot),
    actor: Option<&str>,
) -> Post {
    let post = orch
        .db
        .local
        .create_post(CreatePost {
            project_id: project.map(str::to_owned),
            title: Some(title.to_string()),
            content: content.to_string(),
            author,
            appearance,
        })
        .await
        .unwrap();
    let event = cairn_core::internal::orchestrator::wakes::mint_post_created(orch, &post, actor)
        .await
        .unwrap()
        .expect("a new post mints a row");
    let id = orch
        .db
        .local
        .query_opt_i64(
            "SELECT id FROM fact_log WHERE identity = ?1",
            (format!("cairn://posts/{}", post.id),),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(event.ends_with(&format!("/events/{id}")), "{event}");
    post
}

pub async fn comment(
    orch: &Orchestrator,
    post: &Post,
    content: &str,
    (author, appearance): (PrincipalRef, AppearanceSnapshot),
    actor: Option<&str>,
) -> PostComment {
    let comment = orch
        .db
        .local
        .create_post_comment(CreatePostComment {
            post_id: post.id,
            content: content.to_string(),
            author,
            appearance,
        })
        .await
        .unwrap();
    cairn_core::internal::orchestrator::wakes::mint_post_commented(orch, post, &comment, actor)
        .await
        .unwrap()
        .expect("a new comment mints a row");
    comment
}

pub fn post_uri(post: &Post) -> String {
    format!("cairn://posts/{}", post.id)
}

pub async fn row_of(db: &LocalDb, identity: &str) -> FactRow {
    let id = db
        .query_opt_i64(
            "SELECT id FROM fact_log WHERE identity = ?1",
            (identity.to_string(),),
        )
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("no fact row for {identity}"));
    cairn_core_base::storage::get_fact(db, id)
        .await
        .unwrap()
        .unwrap()
}

pub fn fields(row: &FactRow) -> BTreeMap<String, Value> {
    serde_json::from_str(&row.fields_json).unwrap()
}

pub async fn woke(db: &LocalDb, identity: &str) -> Vec<(String, Option<String>)> {
    let wakes: Vec<Value> = row_of(db, identity)
        .await
        .wakes_json
        .map(|json| serde_json::from_str(&json).unwrap())
        .unwrap_or_default();
    let mut woke: Vec<(String, Option<String>)> = wakes
        .iter()
        .map(|wake| {
            assert_eq!(wake["action"], "coalesced", "{wake}");
            (
                wake["job"].as_str().unwrap().to_owned(),
                wake["via"].as_str().map(str::to_owned),
            )
        })
        .collect();
    woke.sort();
    woke
}

pub fn job(name: &str, via: Option<&str>) -> (String, Option<String>) {
    (name.to_string(), via.map(str::to_owned))
}

pub async fn events_received(db: &LocalDb, run: &str) -> Vec<String> {
    db.query_all(
            "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) AND content LIKE '[Event]%' ORDER BY rowid",
            (run.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

pub async fn watch_posts(db: &LocalDb, job: &str) {
    cairn_core::internal::orchestrator::wakes::subscribe(
        db,
        job,
        "fact",
        Some(FEED),
        Some(&["post_created".to_string()]),
        "agent",
    )
    .await
    .unwrap();
}
