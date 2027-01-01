use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::resource_support::values::SeedPolicy;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::threads::{
    compaction,
    compaction::{EntrySource, RecordSections, TocEntry},
};
use cairn_db::turso::params;

use super::{node_fixture, node_job, thread_fixture, write_intent, NOW, THREAD_JOB};
use crate::thread_seed::compose::compose_thread_seed_with_policy;
use crate::thread_seed::replacement::{
    compose_replacement_node_seed, compose_replacement_thread_seed, ReplacementSourceCut,
    REPLACEMENT_REBUILT_SEED_NOTICE,
};
use crate::transcript::EventItemBoundary;

async fn set_event_text(db: &LocalDb, id: &str, text: &str) {
    db.execute(
        "UPDATE events SET data = ?2 WHERE id = ?1",
        params![id, serde_json::json!({ "content": text }).to_string()],
    )
    .await
    .unwrap();
}

async fn cache_before_replacement(db: &LocalDb, eras: &[(i64, i64, &str)], entries: Vec<TocEntry>) {
    compaction::persist_generation(
        db,
        THREAD_JOB,
        &compaction::AppliedCompaction {
            trigger: compaction::CompactionTrigger::Expiry,
            source_session_id: "sess-0".into(),
            entries,
            seed_bytes: 0,
            source_bytes: 0,
            candidate_bytes: 0,
            compacted_through_block: None,
            recency_start_block: 0,
            consumed_child_issue_ids: Vec::new(),
            minted_eras: eras
                .iter()
                .map(|(start, end, summary)| compaction::EraMint {
                    start_block: *start,
                    end_block: *end,
                    started_at: start * 10,
                    ended_at: end * 10,
                    summary: (*summary).into(),
                    children: Vec::new(),
                })
                .collect(),
            record_bytes: 0,
            record_sections: RecordSections::default(),
            prefix_bytes: None,
            eras_through_seq: None,
            history_revision: 0,
        },
        1,
    )
    .await
    .unwrap();
}

async fn install_turn_ten_replacement(db: &LocalDb) {
    let abandoned: Vec<String> = (10..=14)
        .flat_map(|turn| [format!("ev-{turn}-user"), format!("ev-{turn}-assistant")])
        .collect();
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-fix','job-thread','claude','open',2,200,200);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-fix','job-thread','i-thread','running',200,200);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
               VALUES ('turn-fix','sess-fix','run-fix','job-thread',1,200,200);",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-fix','run-fix',1,200,'user',?1,200,'turn-fix')",
        params![serde_json::json!({ "content": "CORRECTED_MESSAGE" }).to_string()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO message_replacements (
                 id, job_id, idempotency_key, request_payload, expected_history_revision,
                 send_generation, target_delivery_id, target_revision, captured_turn_id,
                 old_session_id, replacement_payload, cut_event_id, cut_item_ordinal,
                 abandoned_event_ids, continuation, stage, new_session_id, new_turn_id,
                 new_run_id, replacement_event_id, installed_revision, created_at
             ) VALUES ('op-1','job-thread','key','{}',0,0,'q-10',0,'turn-14','sess-1','{}',
                       'ev-10-user',0,?1,'{}','installed','sess-fix','turn-fix',
                       'run-fix','ev-fix',1,200)",
        params![serde_json::to_string(&abandoned).unwrap()],
    )
    .await
    .unwrap();
}

fn chapter(overview: &str, start: i64, end: i64) -> TocEntry {
    TocEntry {
        source: EntrySource::Interstitial,
        overview: overview.into(),
        content_uri: format!("cairn://p/prj/t/platform/chat?offset={start}"),
        child_issue_id: None,
        start_block: start,
        end_block: end,
        start_turn_id: None,
        end_turn_id: None,
    }
}

#[tokio::test]
async fn a_thread_seed_never_reuses_cached_context_that_spans_a_replaced_message() {
    let db = thread_fixture("thread-seed-replaced-cache.db").await;
    set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
    set_event_text(&db, "ev-11-assistant", "CANARY_ABANDONED_ANSWER").await;
    cache_before_replacement(
        &db,
        &[(0, 3, "EARLY_ERA_SAFE"), (4, 11, "CANARY_STALE_ERA")],
        vec![
            chapter("SAFE_CHAPTER", 4, 6),
            chapter("CANARY_CHAPTER", 5, 11),
        ],
    )
    .await;
    install_turn_ten_replacement(&db).await;

    let seed = compose_thread_seed_with_policy(
        None,
        &db,
        THREAD_JOB,
        NOW,
        SeedPolicy {
            budget_tokens: 20_000,
            inline_eras: 3,
        },
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();

    assert_eq!(seed.history_revision, 1);
    assert!(seed.content.contains("EARLY_ERA_SAFE"), "{}", seed.content);
    assert!(
        seed.content.contains("CORRECTED_MESSAGE"),
        "{}",
        seed.content
    );
    for canary in ["CANARY_TYPO", "CANARY_ABANDONED_ANSWER", "CANARY_STALE_ERA"] {
        assert!(!seed.content.contains(canary), "{canary}: {}", seed.content);
    }
    assert!(seed
        .entries
        .iter()
        .any(|entry| entry.overview == "SAFE_CHAPTER"));
    assert!(!seed
        .entries
        .iter()
        .any(|entry| entry.overview.contains("CANARY")));
    let audit = cairn_core_base::threads::eras::list_eras(&db, THREAD_JOB, 10, 0)
        .await
        .unwrap();
    assert_eq!(audit.len(), 2, "superseded eras remain the audit record");
}

#[tokio::test]
async fn a_thread_replacement_seed_carries_only_the_prefix_and_pre_cut_context() {
    let db = thread_fixture("thread-replacement-seed.db").await;
    set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
    set_event_text(&db, "ev-12-assistant", "CANARY_ABANDONED_ANSWER").await;
    write_intent(&db, "CANARY_INTENT written by the replaced turn").await;
    cache_before_replacement(
        &db,
        &[(0, 3, "EARLY_ERA_SAFE"), (4, 10, "CANARY_ERA_OVER_CUT")],
        Vec::new(),
    )
    .await;
    db.execute(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
             VALUES ('i-late','p',30,'CANARY_CHILD','active','none',105,105,?1)",
        params![db.thread_id.as_str()],
    )
    .await
    .unwrap();

    let seed = compose_replacement_thread_seed(
        None,
        &db,
        THREAD_JOB,
        ReplacementSourceCut::Before {
            boundary: EventItemBoundary {
                event_id: "ev-10-user",
                item_ordinal: 0,
            },
            cut_at: 100,
        },
        NOW,
        SeedPolicy {
            budget_tokens: 20_000,
            inline_eras: 3,
        },
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();

    assert!(seed.starts_with("## Replacement"), "{seed}");
    assert!(seed.contains("recent turn 9"), "{seed}");
    assert!(seed.contains("EARLY_ERA_SAFE"), "{seed}");
    assert!(
        seed.contains("Running panel for the executor fleet"),
        "{seed}"
    );
    for canary in [
        "CANARY_TYPO",
        "CANARY_ABANDONED_ANSWER",
        "CANARY_ERA_OVER_CUT",
        "CANARY_INTENT",
        "CANARY_CHILD",
        "recent turn 11",
    ] {
        assert!(!seed.contains(canary), "{canary}: {seed}");
    }
}

#[tokio::test]
async fn a_thread_rebuilt_through_its_active_tip_carries_the_correction_once() {
    let db = thread_fixture("thread-replacement-active-tip.db").await;
    set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
    set_event_text(&db, "ev-11-assistant", "CANARY_ABANDONED_ANSWER").await;
    write_intent(&db, "CANARY_INTENT written by the replaced turn").await;
    install_turn_ten_replacement(&db).await;
    let policy = || SeedPolicy {
        budget_tokens: 20_000,
        inline_eras: 3,
    };

    let seed = compose_replacement_thread_seed(
        None,
        &db,
        THREAD_JOB,
        ReplacementSourceCut::ActiveTip { revision: 1 },
        NOW,
        policy(),
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();

    assert!(seed.contains(REPLACEMENT_REBUILT_SEED_NOTICE), "{seed}");
    assert_eq!(seed.matches("CORRECTED_MESSAGE").count(), 1, "{seed}");
    assert!(seed.contains("recent turn 9"), "{seed}");
    for canary in ["CANARY_TYPO", "CANARY_ABANDONED_ANSWER", "CANARY_INTENT"] {
        assert!(!seed.contains(canary), "{canary}: {seed}");
    }
    let stale = compose_replacement_thread_seed(
        None,
        &db,
        THREAD_JOB,
        ReplacementSourceCut::ActiveTip { revision: 0 },
        NOW,
        policy(),
        &WorkObserver::nothing(),
    )
    .await;
    assert!(
        stale
            .as_ref()
            .is_err_and(|error| error.contains("revision")),
        "{stale:?}"
    );
}

#[tokio::test]
async fn a_node_replacement_seed_ends_before_the_cut_and_omits_revised_documents() {
    let db = node_fixture("node-replacement-seed.db", 6, "body", true).await;
    db.execute_script(
        "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, confirmed)
               VALUES ('a-notes','job-node','notes',1,'{}',1,'notes',1,55,1);",
    )
    .await
    .unwrap();

    let seed = compose_replacement_node_seed(
        &db,
        &node_job(&db).await,
        ReplacementSourceCut::Before {
            boundary: EventItemBoundary {
                event_id: "ev-5-user",
                item_ordinal: 0,
            },
            cut_at: 50,
        },
        SeedPolicy::default().budget_tokens,
    )
    .await
    .unwrap();

    assert!(seed.starts_with("## Replacement"), "{seed}");
    assert!(seed.contains("Reply 4."), "{seed}");
    assert!(seed.contains("Artifact `plan`"), "{seed}");
    for absent in [
        "Step 5:",
        "Reply 5.",
        "NEWEST_TURN_MARKER",
        "Artifact `notes`",
    ] {
        assert!(!seed.contains(absent), "{absent}: {seed}");
    }
}
