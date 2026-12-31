use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

use super::{thread_fixture, NOW, THREAD_JOB};
use crate::thread_seed::compose::compose_thread_seed;

#[tokio::test]
async fn delivered_placement_is_not_republished_across_boots_or_unrelated_notes() {
    use cairn_attention::push::{self, Boundary, PushReceipt, Wake};
    use cairn_core::internal::execution::placement::{passive, projection::Owner};
    use cairn_core::internal::execution::queue;
    use cairn_core::internal::orchestrator::{
        attention_delivery, Orchestrator, OrchestratorBuilder,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    let fixture = thread_fixture("thread-seed-placement-once.db").await;
    let thread_id = fixture.thread_id.clone();
    let owner = Owner {
        project_id: "p".into(),
        thread_id: Some(thread_id.clone()),
    };
    let db = fixture.db.clone();
    let dir = tempfile::tempdir().unwrap();
    let search = Arc::new(SearchIndex::open_or_create(dir.path().join("search")).unwrap());
    let (effect_tx, mut effects) = tokio::sync::mpsc::unbounded_channel();
    let boot = |effect_tx: Option<tokio::sync::mpsc::UnboundedSender<_>>| {
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(db.clone(), search.clone())),
            Arc::new(TestServicesBuilder::new().build()),
            dir.path().join("config"),
            crate::test_support::test_surface_ports(),
        )
        .effect_tx(effect_tx)
        .build();
        orch.store_settings_unchecked_for_test(cairn_core::models::UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        });
        orch
    };
    for n in 30..=32 {
        let x = n - 30;
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,attention,created_at,updated_at,parent_thread_id)
                   VALUES('i-x{x}','p',{n},'Queued work {x}','active','none',1,1,'{thread_id}');
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
                   VALUES('x{x}','recipe','i-x{x}','p','running',{n},1);
                 INSERT INTO jobs(id,execution_id,issue_id,project_id,status,hold_standing,created_at,updated_at)
                   VALUES('j-x{x}','x{x}','i-x{x}','p','pending','queue',1,1);"
        ))
        .await
        .unwrap();
    }
    let mut orch = boot(Some(effect_tx.clone()));
    let state = queue::read(&orch).await.unwrap();
    assert_eq!(state.item("x2").and_then(|item| item.in_line()), Some(2));
    let carrier = format!("rescore:{}", owner.key());
    db.execute(
        "INSERT INTO queue_placement_jobs
             (id,project_id,owner_key,kind,state,summary_generation,created_at,updated_at,payload)
             VALUES(?1,'p',?2,'rescore','completed',1,1,1,?3)",
        params![
            carrier.as_str(),
            owner.key(),
            serde_json::json!({"queue_summary":{"items":{"x2":{"reference":"prj/32","position":2}}}})
                .to_string()
        ],
    )
    .await
    .unwrap();

    let bump = || async {
        db.execute(
            "UPDATE queue_placement_jobs SET summary_generation=summary_generation+1 WHERE id=?1",
            params![carrier.as_str()],
        )
        .await
        .unwrap();
    };
    let settled = || async {
        db.query_one(
            "SELECT summary_delivered_generation=summary_generation FROM queue_placement_jobs WHERE id=?1",
            params![carrier.as_str()],
            |row| row.i64(0),
        )
        .await
        .unwrap()
            == 1
    };
    let pending = || async {
        push::pending_queue_placement_text(&db, THREAD_JOB)
            .await
            .unwrap()
    };
    let push_count = || async {
        db.query_one("SELECT COUNT(*) FROM attention_pushes", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
    };
    let source_counts = || async {
        let mut counts = Vec::new();
        for sql in [
            "SELECT COUNT(*) FROM messages",
            "SELECT COUNT(*) FROM turns",
            "SELECT COUNT(*) FROM runs WHERE job_id='job-thread'",
            "SELECT COUNT(*) FROM delivery_receipts",
            "SELECT COUNT(*) FROM wake_subscriptions",
        ] {
            counts.push(db.query_one(sql, (), |row| row.i64(0)).await.unwrap());
        }
        counts
    };
    let carry = |orch: &Orchestrator, event_id: &'static str, sequence: i64| {
        let db = db.clone();
        let orch = orch.clone();
        async move {
            let pushes = push::list_pending_live(&db, THREAD_JOB).await.unwrap();
            assert_eq!(pushes.len(), 1, "exactly one summary is owed");
            let content = attention_delivery::render_pushes_resolved(&orch, &pushes)
                .await
                .unwrap();
            assert_eq!(
                push::list_pending_live(&db, THREAD_JOB)
                    .await
                    .unwrap()
                    .len(),
                1,
                "rendering the boundary spent the obligation"
            );
            let receipt = PushReceipt::from(&pushes[0]);
            let data = serde_json::json!({ "content": content }).to_string();
            db.write(move |conn| {
                let receipt = receipt.clone();
                let data = data.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
                             VALUES(?1,'run-1',?2,?3,'attention:briefing',?4,?3,'turn-14')",
                        params![event_id, sequence, NOW, data],
                    )
                    .await?;
                    assert_eq!(
                        push::stamp_delivered_conn(conn, &[receipt], event_id).await?,
                        1
                    );
                    Ok(())
                })
            })
            .await
            .unwrap();
            content
        }
    };
    let publish = |orch: &Orchestrator| {
        let orch = orch.clone();
        let owner = owner.clone();
        async move {
            passive::publish_summary_for_owner(&orch, &owner)
                .await
                .unwrap()
        }
    };

    assert_eq!(publish(&orch).await, 1);
    assert_eq!(pending().await, "prj/32: queued 2");
    carry(&orch, "placement-carry", 2001).await;
    assert_eq!(publish(&orch).await, 0);
    assert!(settled().await);

    orch = boot(Some(effect_tx.clone()));
    assert_eq!(publish(&orch).await, 0);
    assert!(pending().await.is_empty());
    assert!(settled().await);

    bump().await;
    assert_eq!(publish(&orch).await, 0);
    assert!(pending().await.is_empty());
    assert!(
        settled().await,
        "placement-only carrier regressed to pending"
    );
    assert_eq!(passive::publish_pending_summaries(&orch).await.unwrap(), 0);
    assert!(settled().await);

    let before = source_counts().await;
    let pushes_before = push_count().await;
    let note = "prj/21: premise may have changed: see PR #42.";
    let owner_for_write = owner.clone();
    db.write(move |conn| {
        let owner = owner_for_write.clone();
        Box::pin(async move { passive::queue_note(conn, &owner, note, NOW).await })
    })
    .await
    .unwrap();
    assert_eq!(
        push_count().await,
        pushes_before,
        "the worker records a carrier obligation, not an attention push"
    );
    assert_eq!(source_counts().await, before);
    assert!(effects.try_recv().is_err());

    orch = boot(Some(effect_tx.clone()));
    assert_eq!(publish(&orch).await, 1);
    assert_eq!(publish(&orch).await, 0);
    let pushes = push::list_pending_live(&db, THREAD_JOB).await.unwrap();
    assert_eq!(pushes.len(), 1);
    assert_eq!(pushes[0].wake, Wake::Passive);
    assert_eq!(pushes[0].boundary, Boundary::Event);
    assert!(pushes[0].key.starts_with(push::QUEUE_PLACEMENT_PREFIX));
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM attention_pushes WHERE key NOT LIKE ?1",
            params![format!("{}%", push::QUEUE_PLACEMENT_PREFIX)],
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        0,
        "no other push kind may accompany the summary"
    );
    assert!(!push::has_pending_waking_live(&db, THREAD_JOB)
        .await
        .unwrap());
    let summary: push::QueuePlacementSummary =
        serde_json::from_str(&pushes[0].content_ref).unwrap();
    assert_eq!(summary.text, note, "a delivered placement was replayed");
    for _ in 0..2 {
        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(seed.content.contains(note), "{}", seed.content);
        assert_eq!(pending().await, note);
    }
    let carried = carry(&orch, "note-carry", 2002).await;
    assert!(carried.contains(note), "{carried}");
    assert!(pending().await.is_empty());
    assert!(db
        .query_one("SELECT data FROM events WHERE id='note-carry'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap()
        .contains(note));
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM attention_pushes WHERE delivered_event_id='note-carry'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(publish(&orch).await, 0);
    assert!(settled().await);

    push::revert_delivery(&db, "note-carry").await.unwrap();
    assert_eq!(publish(&orch).await, 0);
    assert_eq!(pending().await, note);
    let recarried = carry(&orch, "note-recarry", 2003).await;
    assert!(recarried.contains(note), "{recarried}");
    assert_eq!(publish(&orch).await, 0);
    assert!(settled().await);
    assert_eq!(source_counts().await, before);
    assert!(effects.try_recv().is_err());

    db.execute_script(
        "UPDATE issues SET status='merged',completed_at=5000,merged_at=5000 WHERE id='i-x1';",
    )
    .await
    .unwrap();
    let state = queue::read(&orch).await.unwrap();
    assert_eq!(state.item("x2").and_then(|item| item.in_line()), Some(1));
    bump().await;
    assert_eq!(publish(&orch).await, 1);
    let moved = pending().await;
    assert_eq!(moved.matches("prj/32: queued 1").count(), 1, "{moved}");
    assert!(!moved.contains("queued 2"), "{moved}");
    assert!(!moved.contains("prj/31"), "{moved}");
    carry(&orch, "moved-carry", 2004).await;

    orch = boot(Some(effect_tx.clone()));
    assert_eq!(publish(&orch).await, 0);
    assert!(pending().await.is_empty());
    assert!(settled().await);
    assert_eq!(source_counts().await, before);
    assert!(effects.try_recv().is_err());
}
