//! Complete reconstructed job history, selected before any context projection.
//! The reader lives in cairn-db so crates below core share the one canonical
//! source; this module keeps core's established path.
pub use cairn_core_base::storage::events::job_history::{
    load_job_history, load_job_history_reporting, HistoryMode, LoadedJobHistory,
};
#[cfg(test)]
use cairn_core_base::storage::events::Reconstruction;

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::history_pack::testing::seed_fixture_execution;

    #[tokio::test]
    async fn active_projection_keeps_source_order_and_reconstruction_provenance() {
        let db = cairn_core_base::storage::migrated_test_db("active-history-source-proof").await;
        let fixture = seed_fixture_execution(&db, "active-history-source-proof").await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,status,parent_session_id,created_at,updated_at)
             VALUES ('sess-3','job-1','active','sess-2',30,30);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
             VALUES ('run-3','p','job-1','sess-3','exited',30,30);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,created_at,updated_at)
             VALUES ('turn-3','sess-3','run-3','job-1',1,'complete',30,30);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES ('corrected','run-3','sess-3','turn-3',1,30,'user','{\"content\":\"corrected\"}',30);",
        ).await.unwrap();
        let audit = load_job_history_reporting(&db, "job-1", HistoryMode::Audit)
            .await
            .unwrap();
        assert_eq!(audit.events[0].id, fixture.plain);
        assert_eq!(audit.events[1].id, fixture.tied);
        assert_eq!(
            audit.reconstruction[&fixture.degraded],
            Reconstruction::Degraded
        );
        assert_eq!(
            audit.reconstruction[&fixture.undecodable],
            Reconstruction::Undecodable
        );
        // The restored row displays after the cut but has an earlier sequence.
        let suffix = [
            &fixture.tied,
            &fixture.read_result,
            &fixture.degraded,
            &fixture.undecodable,
            &fixture.second_run,
            &fixture.second_session,
        ];
        let suffix = serde_json::to_string(&suffix).unwrap();
        db.execute(
            "INSERT INTO message_replacements
             (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
              target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
              cut_event_id,cut_item_ordinal,abandoned_event_ids,stage,new_session_id,new_turn_id,replacement_event_id,
              installed_revision,created_at,new_run_id,continuation)
             VALUES ('op','job-1','key','{}',0,0,'delivery',0,'turn-1','sess-1','{}',
                     ?1,0,?2,'installed','sess-3','turn-3','corrected',1,30,'run-3',?3)",
            cairn_db::turso::params![fixture.tied.as_str(), suffix,
                serde_json::json!({"kind":"cold","reason":"fixture","seed":""}).to_string()],
        ).await.unwrap();
        let active = load_job_history_reporting(&db, "job-1", HistoryMode::Active)
            .await
            .unwrap();
        assert_eq!(active.replacements.len(), 1);
        assert_eq!(
            active
                .events
                .iter()
                .map(|event| event.id.as_str())
                .collect::<Vec<_>>(),
            [
                fixture.plain.as_str(),
                "corrected",
                fixture.restored.as_str()
            ]
        );
        assert_eq!(
            active.reconstruction[&fixture.plain],
            Reconstruction::Stored
        );
        assert_eq!(
            active.reconstruction[&fixture.restored],
            audit.reconstruction[&fixture.restored]
        );
        let after = load_job_history(&db, "job-1", HistoryMode::Audit)
            .await
            .unwrap();
        assert_eq!(
            after
                .iter()
                .map(|event| (&event.id, &event.data))
                .collect::<Vec<_>>(),
            audit
                .events
                .iter()
                .map(|event| (&event.id, &event.data))
                .collect::<Vec<_>>()
        );
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES ('late-old-response','run-1','sess-1','turn-1',99,50,'assistant',
                     '{\"content\":\"ABANDONED_LATE_CANARY\"}',50)",
            (),
        ).await.unwrap();
        let late_active = load_job_history(&db, "job-1", HistoryMode::Active)
            .await
            .unwrap();
        assert_eq!(
            late_active
                .iter()
                .map(|event| event.id.as_str())
                .collect::<Vec<_>>(),
            [
                fixture.plain.as_str(),
                "corrected",
                fixture.restored.as_str()
            ]
        );
        let late_audit = load_job_history(&db, "job-1", HistoryMode::Audit)
            .await
            .unwrap();
        assert!(late_audit
            .iter()
            .any(|event| event.data.contains("ABANDONED_LATE_CANARY")));
    }
}
