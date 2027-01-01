use cairn_core_base::storage::LocalDb;
use cairn_core_base::threads::compaction;
use cairn_db::turso::params;

use super::{insert_event, mark_done_child, thread_fixture, write_intent, NOW, THREAD_JOB};
use crate::thread_seed::compose::compose_thread_seed;

async fn rotate_session(db: &LocalDb, session_id: &str) {
    db.execute(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES (?1,'job-thread','claude','open',2,1,1)",
        params![session_id],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET current_session_id = ?1 WHERE id = 'job-thread'",
        params![session_id],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_intent_changes_the_seed_without_changing_the_chapters() {
    let db = thread_fixture("thread-seed-intent-independence.db").await;
    mark_done_child(&db).await;
    write_intent(&db, "FIRST INTENT").await;
    let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    write_intent(&db, "SECOND INTENT").await;
    let second = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    assert!(first.content.contains("FIRST INTENT"));
    assert!(second.content.contains("SECOND INTENT"));
    assert!(!second.content.contains("FIRST INTENT"));
    assert_eq!(first.entries, second.entries);
}

#[tokio::test]
async fn a_prior_table_of_contents_is_carried_forward_not_regenerated() {
    let db = thread_fixture("thread-seed-carry-forward.db").await;
    mark_done_child(&db).await;
    let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    compaction::persist_generation(
        &db,
        THREAD_JOB,
        &compaction::AppliedCompaction {
            trigger: compaction::CompactionTrigger::Expiry,
            source_session_id: first.source_session_id.clone(),
            entries: first.entries.clone(),
            seed_bytes: first.content.len() as i64,
            source_bytes: first.source_bytes,
            candidate_bytes: first.candidate_bytes,
            compacted_through_block: first.compacted_through_block,
            recency_start_block: first.recency_start_block,
            consumed_child_issue_ids: first.consumed_child_issue_ids.clone(),
            minted_eras: first.minted_eras.clone(),
            record_bytes: first.record_bytes,
            record_sections: first.record_sections,
            prefix_bytes: None,
            eras_through_seq: first.eras_through_seq,
            history_revision: first.history_revision,
        },
        1_000,
    )
    .await
    .unwrap();
    rotate_session(&db, "sess-2").await;

    let second = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    assert_eq!(
        second.entries, first.entries,
        "a second composition over the same transcript must reach the same table of contents"
    );
    assert_eq!(
        second.new_entries, 0,
        "turns already standing behind a chapter were compacted a second time"
    );
}

#[tokio::test]
async fn a_seed_whose_rotation_failed_recomposes_identically_while_still_warm() {
    let db = thread_fixture("thread-seed-retry-while-warm.db").await;
    mark_done_child(&db).await;
    let placement = cairn_attention::push::QueuePlacementSummary {
        job_id: "rescore:thread".into(),
        placements: Default::default(),
        generation: 1,
        text: "Queue placement: cairn/24 moved to queued 2.".into(),
    };
    cairn_core::internal::orchestrator::attention_delivery::testing::seed_queue_summary(
        &db,
        THREAD_JOB,
        "thread-owner",
        &placement,
    )
    .await
    .unwrap();
    let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert!(first.content.contains(&placement.text));
    compaction::persist_generation(
        &db,
        THREAD_JOB,
        &compaction::AppliedCompaction {
            trigger: compaction::CompactionTrigger::Capacity,
            source_session_id: first.source_session_id.clone(),
            entries: first.entries.clone(),
            seed_bytes: first.content.len() as i64,
            source_bytes: first.source_bytes,
            candidate_bytes: first.candidate_bytes,
            compacted_through_block: first.compacted_through_block,
            recency_start_block: first.recency_start_block,
            consumed_child_issue_ids: first.consumed_child_issue_ids.clone(),
            minted_eras: first.minted_eras.clone(),
            record_bytes: first.record_bytes,
            record_sections: first.record_sections,
            prefix_bytes: None,
            eras_through_seq: first.eras_through_seq,
            history_revision: first.history_revision,
        },
        1_000,
    )
    .await
    .unwrap();

    let retry = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    assert_eq!(retry.entries, first.entries);
    assert_eq!(retry.new_entries, first.new_entries);
    assert_eq!(
        retry.consumed_child_issue_ids, first.consumed_child_issue_ids,
        "the terminal child stopped counting toward the size trigger"
    );
    assert_eq!(
        (retry.source_bytes, retry.candidate_bytes),
        (first.source_bytes, first.candidate_bytes),
        "the prefix the trigger prices changed without a rotation"
    );
    assert_eq!(retry.content, first.content);
    assert_eq!(
        cairn_attention::push::pending_queue_placement_text(&db, THREAD_JOB)
            .await
            .unwrap(),
        placement.text,
        "persisting a seed for a failed rotation cannot acknowledge its placement update",
    );
}

#[tokio::test]
async fn a_nested_seed_event_never_re_expands() {
    let db = thread_fixture("thread-seed-nested.db").await;
    insert_event(
        &db,
        "ev-seed",
        145,
        "user:seed",
        &serde_json::json!({ "content": "HEADER\n\nEMBEDDED_PRIOR_SEED_BODY" }).to_string(),
        "turn-14",
    )
    .await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    assert!(!seed.content.contains("EMBEDDED_PRIOR_SEED_BODY"));
    assert!(seed.content.contains("[prior context compacted]"));
}
