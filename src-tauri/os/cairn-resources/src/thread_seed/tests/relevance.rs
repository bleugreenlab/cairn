use cairn_core_base::storage::{migrated_test_db, LocalDb};
use cairn_db::turso::params;
use cairn_tenets::{TenetStatus, TenetView};

use super::{tenet, with_recent_evidence};
use crate::thread_seed::tenets::{recency_rank, RelevanceSelector, TenetSelection, TenetSelector};

const RANK_NOW: i64 = 1_800_000_000;

async fn relevance_db(name: &str) -> LocalDb {
    let db = migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread', 'p', 'topic', 'active', 'none', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-other', 'p', 'other', 'active', 'none', 1, 1);",
    )
    .await
    .unwrap();
    db
}

async fn store_vector(db: &LocalDb, uri: &str, vector: &[f32]) {
    cairn_embeddings::queries::upsert_resource_embedding_async(
        db,
        uri,
        &cairn_embeddings::vector::to_bytes(vector),
        "cohere-embed-v4",
        vector.len() as i32,
    )
    .await
    .unwrap();
}

async fn other_thread_tenet(db: &LocalDb, number: i64, text: &str) {
    db.execute(
        "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement,
                 status, verdict, answer_source, answered_at, origin,
                 proposer_principal_json, created_at, updated_at)
             VALUES (?1, 'p', ?2, 't-other', ?3, 'approved', 'yes', 'device',
                 10, 'standing', '{\"kind\":\"agent\",\"node\":\"cairn://p/prj/t/other\",\"run_id\":null}', 1, 1)",
        params![format!("other-{number}"), number, text],
    )
    .await
    .unwrap();
}

async fn rank_with(db: &LocalDb, own: &[TenetView]) -> Vec<(i64, bool)> {
    RelevanceSelector
        .rank(
            db,
            &TenetSelection {
                thread_id: "thread",
                project_id: "p",
                project_key: "prj",
                own,
                vectors: db,
                now: RANK_NOW,
            },
        )
        .await
        .into_iter()
        .map(|ranked| (ranked.tenet.row.number, ranked.own))
        .collect()
}

async fn open_child_uri(db: &LocalDb) -> String {
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
               VALUES ('work', 'p', 39, 'Work', 'active', 'thread', 1, 1);",
    )
    .await
    .unwrap();
    "cairn://p/prj/39".to_string()
}

#[tokio::test]
async fn relevance_orders_own_tenets_by_score_then_appends_near_related_ones() {
    let db = relevance_db("seed-relevance-order.db").await;
    store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
    store_vector(&db, "cairn://p/prj/tenets/1", &[0.6, 0.8, 0.0]).await;
    store_vector(&db, "cairn://p/prj/tenets/2", &[1.0, 0.0, 0.0]).await;
    store_vector(&db, "cairn://p/prj/tenets/4", &[0.6, 0.8, 0.0]).await;
    other_thread_tenet(&db, 10, "Near rule").await;
    other_thread_tenet(&db, 11, "Far rule").await;
    store_vector(&db, "cairn://p/prj/tenets/10", &[0.8, 0.6, 0.0]).await;
    store_vector(&db, "cairn://p/prj/tenets/11", &[0.4, 0.9165, 0.0]).await;

    let own = vec![
        tenet(1, TenetStatus::Approved, "One"),
        tenet(2, TenetStatus::Approved, "Two"),
        tenet(3, TenetStatus::Approved, "Three, no vector yet"),
        with_recent_evidence(tenet(4, TenetStatus::Approved, "Four"), RANK_NOW - 86_400),
        tenet(5, TenetStatus::Declined, "Five"),
    ];
    assert_eq!(
        rank_with(&db, &own).await,
        [(2, true), (4, true), (1, true), (3, true), (10, false)],
        "#11 is below the related floor; #5 is not approved"
    );

    let mut stale = own.clone();
    stale[3] = with_recent_evidence(
        tenet(4, TenetStatus::Approved, "Four"),
        RANK_NOW - 30 * 86_400,
    );
    assert_eq!(
        rank_with(&db, &stale).await[..3],
        [(2, true), (1, true), (4, true)]
    );
}

#[tokio::test]
async fn a_vector_of_replaced_wording_does_not_rank_a_tenet() {
    let db = relevance_db("seed-relevance-stale.db").await;
    store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
    other_thread_tenet(&db, 10, "Near rule").await;
    let store_for = |text: &'static str| {
        let db = &db;
        async move {
            cairn_embeddings::queries::upsert_resource_embedding_for_text_async(
                db,
                "cairn://p/prj/tenets/10",
                &cairn_embeddings::vector::to_bytes(&[1.0, 0.0, 0.0]),
                "cohere-embed-v4",
                3,
                text,
            )
            .await
            .unwrap();
        }
    };
    let own = vec![tenet(1, TenetStatus::Approved, "One")];
    store_for("Old rule").await;
    assert_eq!(rank_with(&db, &own).await, [(1, true)]);
    store_for("Near rule").await;
    assert_eq!(rank_with(&db, &own).await, [(1, true), (10, false)]);
}

#[tokio::test]
async fn an_open_child_issue_counts_as_the_threads_work() {
    let db = relevance_db("seed-relevance-child.db").await;
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
               VALUES ('open', 'p', 40, 'Open', 'active', 'thread', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
               VALUES ('done', 'p', 41, 'Done', 'merged', 'thread', 1, 1);",
    )
    .await
    .unwrap();
    store_vector(&db, "cairn://p/prj/40", &[0.0, 1.0, 0.0]).await;
    store_vector(&db, "cairn://p/prj/41", &[1.0, 0.0, 0.0]).await;
    store_vector(&db, "cairn://p/prj/tenets/1", &[1.0, 0.0, 0.0]).await;
    store_vector(&db, "cairn://p/prj/tenets/2", &[0.0, 1.0, 0.0]).await;
    let own = vec![
        tenet(1, TenetStatus::Approved, "One"),
        tenet(2, TenetStatus::Approved, "Two"),
    ];
    assert_eq!(
        rank_with(&db, &own).await,
        [(2, true), (1, true)],
        "only the open child is work; the merged one is not"
    );
}

#[tokio::test]
async fn with_no_work_vectors_relevance_is_recency() {
    let db = relevance_db("seed-relevance-fallback.db").await;
    store_vector(&db, "cairn://p/prj/tenets/1", &[1.0, 0.0, 0.0]).await;
    let own: Vec<TenetView> = (1..=3)
        .map(|n| tenet(n, TenetStatus::Approved, "Rule"))
        .collect();
    let recency: Vec<(i64, bool)> = recency_rank(&own)
        .into_iter()
        .map(|ranked| (ranked.tenet.row.number, ranked.own))
        .collect();
    assert_eq!(rank_with(&db, &own).await, recency);
}

#[tokio::test]
async fn ranking_reads_stored_vectors_only_and_never_embeds() {
    let db = relevance_db("seed-relevance-no-network.db").await;
    store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
    let own: Vec<TenetView> = (1..=3)
        .map(|n| tenet(n, TenetStatus::Approved, "Rule"))
        .collect();
    assert_eq!(
        rank_with(&db, &own).await,
        [(3, true), (2, true), (1, true)],
        "tenets without vectors keep recency order"
    );
    assert_eq!(
        cairn_embeddings::queries::count_resource_embeddings_async(&db)
            .await
            .unwrap(),
        1
    );
}
