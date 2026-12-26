use cairn_core::execution::placement::store::*;
use cairn_core_base::storage::LocalDb;

mod tests {
    use super::*;

    #[tokio::test]
    async fn reinsertion_reopens_completed_job_and_fences_stale_memberships() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(&temp.path().join("reinsertion.db"))
            .await
            .unwrap();
        db.execute("INSERT INTO run_queue(execution_id,issue_id,rank,added_at,membership_id,project_id,owner_key) VALUES('e','i',7,1,'m','new-project','new-owner')",()).await.unwrap();
        db.execute("INSERT INTO queue_placement_jobs(id,kind,execution_id,membership_id,state,progress) VALUES('j','insertion','e','m','completed','{\"old\":true}')",()).await.unwrap();
        db.write(|conn| {
            Box::pin(async move {
                request_reinsertion(conn, "e", "stale", "merge").await?;
                request_reinsertion(conn, "e", "m", "merge").await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(db.query_opt_text("SELECT progress FROM queue_placement_jobs WHERE id='j' AND generation=1 AND state='pending' AND project_id='new-project' AND owner_key='new-owner'",()).await.unwrap().as_deref(),Some("{}"));
        assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.cause') FROM queue_placements WHERE job_id='j' AND generation=1 AND status='provisional'",()).await.unwrap().as_deref(),Some("merge"));
        let lease = claim(&db, "j", chrono::Utc::now().timestamp(), 30)
            .await
            .unwrap()
            .unwrap();
        db.write(|conn| {
            Box::pin(async move { request_reinsertion(conn, "e", "m", "new premise").await })
        })
        .await
        .unwrap();
        release(&db, &lease, 100, 0, "{\"stale\":true}")
            .await
            .unwrap();
        assert_eq!(db.query_opt_text("SELECT progress FROM queue_placement_jobs WHERE id='j' AND generation=2 AND lease_owner IS NULL",()).await.unwrap().as_deref(),Some("{}"));
        assert_eq!(
            db.query_opt_text(
                "SELECT CAST(rank AS TEXT) FROM run_queue WHERE execution_id='e'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("7")
        );
    }
}
