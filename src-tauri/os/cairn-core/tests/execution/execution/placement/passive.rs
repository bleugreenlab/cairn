use cairn_attention::push;
use cairn_attention::push::QueuePlacementSummary;
use cairn_core::execution::placement::passive::summary_page_for_test as summary_page;
use cairn_core::execution::placement::passive::*;
use cairn_core::execution::placement::projection::Owner;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

mod tests {
    use super::*;

    #[tokio::test]
    async fn placement_receipts_survive_reopen_and_changed_position_is_novel_once() {
        use cairn_core::internal::orchestrator::attention_delivery::testing::seed;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("novelty.db");
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        seed(&db, "active", None, None).await;
        let carrier = serde_json::json!({"items":{"exec-1":"Old title: queued 3."}});
        let execution_ids = ["exec-1".to_owned()].into();
        let summary = QueuePlacementSummary {
            job_id: "rescore:owner".into(),
            generation: 1,
            placements: Default::default(),
            text: "Old title: queued 3.".into(),
        };
        cairn_core::internal::orchestrator::attention_delivery::publish_queue_summary(
            &db, "watcher", "owner", &summary,
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at)
             VALUES('carry-old','run-1',1,1,'attention:briefing','{}',1);
             UPDATE attention_pushes SET delivered_event_id='carry-old' WHERE recipient='watcher';",
        )
        .await
        .unwrap();
        drop(db);
        let db = LocalDb::open(&path).await.unwrap();
        let delivered = delivered_placements(&db, "watcher", "owner", &carrier, &execution_ids)
            .await
            .unwrap();
        assert_eq!(delivered.get("exec-1"), Some(&3));
        assert_ne!(delivered.get("exec-1"), Some(&2));
        let summary = QueuePlacementSummary {
            job_id: "rescore:owner".into(),
            generation: 2,
            placements: [(
                "exec-1".into(),
                push::QueuePlacement {
                    reference: "proj/2".into(),
                    position: 2,
                },
            )]
            .into(),
            text: String::new(),
        };
        assert_eq!(summary.render_text(), "proj/2: queued 2");
        cairn_core::internal::orchestrator::attention_delivery::publish_queue_summary(
            &db, "watcher", "owner", &summary,
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at)
             VALUES('carry-new','run-1',2,2,'attention:briefing','{}',2);
             UPDATE attention_pushes SET delivered_event_id='carry-new' WHERE delivered_event_id IS NULL;"
        ).await.unwrap();
        assert_eq!(
            delivered_placements(&db, "watcher", "owner", &carrier, &execution_ids)
                .await
                .unwrap()
                .get("exec-1"),
            Some(&2)
        );
        push::revert_delivery(&db, "carry-new").await.unwrap();
        assert_eq!(
            delivered_placements(&db, "watcher", "owner", &carrier, &execution_ids)
                .await
                .unwrap()
                .get("exec-1"),
            Some(&3)
        );
    }

    #[tokio::test]
    async fn notes_are_bounded_preserve_ranking_and_do_not_schedule_work() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(&temp.path().join("notes.db"))
            .await
            .unwrap();
        let owner = Owner {
            project_id: "p".into(),
            thread_id: Some("t".into()),
        };
        let key = owner.key();
        let id = format!("rescore:{key}");
        db.execute("INSERT INTO queue_placement_jobs(id,owner_key,kind,state,payload) VALUES(?1,?2,'rescore','completed',?3)",
            params![id.as_str(),key,serde_json::json!({"queue_summary":{"items":{"a":"A: queued 2."},"text":"A: queued 2."},"other":true}).to_string()]).await.unwrap();
        db.write(move |conn| {
            let owner = owner.clone();
            Box::pin(async move {
                for n in 0..10 {
                    queue_note(conn, &owner, &format!("note {n}"), n).await?;
                }
                queue_note(conn, &owner, "note 9", 11).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let payload = db.query_opt_text("SELECT payload FROM queue_placement_jobs WHERE id=?1 AND state='completed' AND summary_generation=10 AND generation=0",params![id]).await.unwrap().unwrap();
        let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(payload["queue_notes"].as_array().unwrap().len(), 8);
        assert_eq!(payload["queue_notes"][0], "note 2");
        assert_eq!(payload["other"], true);
        assert_eq!(
            payload["queue_summary"]["text"],
            "A: queued 2.\nnote 2\nnote 3\nnote 4\nnote 5\nnote 6\nnote 7\nnote 8\nnote 9"
        );
        assert!(cairn_core::execution::placement::store::due(&db, 100, 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn pages_are_bounded_fair_and_resume_after_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("summary-pages.db");
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        db.write(|conn| Box::pin(async move {
            for at in 0..40 {
                let id = format!("rescore:{at:03}");
                conn.execute(
                    "INSERT INTO queue_placement_jobs(id,owner_key,kind,summary_generation,summary_delivered_generation)
                     VALUES(?1,?1,'rescore',1,?2)",
                    params![id, if at < 20 { 0 } else { 1 }],
                ).await?;
            }
            Ok(())
        })).await.unwrap();
        let first = summary_page(&db, true).await.unwrap();
        assert_eq!(first.len(), 16);
        assert_eq!(first[0].0, "rescore:000");
        drop(db);
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        let second = summary_page(&db, true).await.unwrap();
        assert_eq!(second.len(), 4);
        assert_eq!(second[0].0, "rescore:016");
        assert!(summary_page(&db, true).await.unwrap().is_empty());
        assert_eq!(summary_page(&db, true).await.unwrap()[0].0, "rescore:000");
        let mut all = Vec::new();
        for _ in 0..3 {
            all.extend(summary_page(&db, false).await.unwrap());
        }
        assert_eq!(all.len(), 40);
        assert_eq!(
            all.last().unwrap().0,
            "rescore:039",
            "acknowledged carriers are revisited independently of pending backlog"
        );
        assert!(summary_page(&db, false).await.unwrap().is_empty());
        assert_eq!(summary_page(&db, false).await.unwrap()[0].0, "rescore:000");
    }
}
