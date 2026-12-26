use cairn_core::execution::review_verdict_delivery::*;
use cairn_core::internal::orchestrator::attention_push::direct_push_key;
use cairn_core_base::storage::DbResult;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

mod tests {
    use super::*;
    use cairn_core_base::storage::LocalDb;

    async fn execution() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("review_verdict_delivery").await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',7,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','build','i','p','running',1,1,'{}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,branch,created_at,updated_at)
               VALUES('builder','e','builder-node','i','p','Builder','builder','idle','work',1,1);
             INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,node_name,uri_segment,status,branch,rounds_run,created_at,updated_at)
               VALUES('reviewer','e','review-node','builder','i','p','Review','review','idle','work',2,2,2);",
        )
        .await
        .unwrap();
        db
    }

    async fn store(db: &LocalDb, data: &str) -> DbResult<String> {
        let data = data.to_owned();
        db.write(|conn| {
            let data = data.clone();
            Box::pin(async move {
                let artifact = cairn_core::artifacts::writes::insert_next_artifact_version(
                    conn,
                    "reviewer",
                    "review-verdict",
                    "verdict",
                    &data,
                    true,
                    Some("1234567890abcdef"),
                    Some("reviewer"),
                )
                .await?;
                record_conn(conn, &artifact.artifact_id).await?;
                Ok(artifact.artifact_id)
            })
        })
        .await
    }

    #[tokio::test]
    async fn each_version_projects_once_with_the_verdicts_urgency() {
        let db = execution().await;
        let fixes = store(
            &db,
            r#"{"verdict":"changes_requested","findings":[{"summary":"Missing data","detail":"Load the record","location":"src/lib.rs:7"}]}"#,
        )
        .await
        .unwrap();
        let count = db
            .query_one("SELECT COUNT(*) FROM comments", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(count, 0);
        let approved = store(&db, r#"{"verdict":"approved","notes":"Verified the fix."}"#)
            .await
            .unwrap();

        db.write(|conn| {
            let fixes = fixes.clone();
            let approved = approved.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM attention_pushes WHERE key = ?1",
                    params![direct_push_key(
                        &format!("review-verdict:{fixes}:message"),
                        None
                    )],
                )
                .await?;
                assert!(!record_conn(conn, &fixes).await?.planned_for_test().0);
                assert!(!record_conn(conn, &approved).await?.planned_for_test().1);
                Ok(())
            })
        })
        .await
        .unwrap();

        let rows = db
            .query_all(
                "SELECT m.sender_name, m.content, m.urgency, mr.recipient_job_id, mr.wake
               FROM messages m JOIN message_recipients mr ON mr.message_id = m.id
              WHERE m.id LIKE 'review-verdict:%'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows
            .iter()
            .all(|row| row.0.ends_with("/review") && row.3 == "builder"));
        let fixes = rows.iter().find(|row| row.2 == "steer").unwrap();
        assert_eq!(fixes.4, "wake");
        assert!(fixes.1.contains("Missing data") && fixes.1.contains("src/lib.rs:7"));
        assert!(fixes.1.contains("1234567890ab") && fixes.1.contains("round 2"));
        let approval = rows.iter().find(|row| row.2 == "passive").unwrap();
        assert_eq!(approval.4, "passive");
        assert!(approval
            .1
            .contains("[Verdict v2](cairn://p/proj/7/1/builder/task/review/verdict)"));
        let comments = db
            .query_all(
                "SELECT issue_id, content, source FROM comments",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(comments.len(), 1);
        assert_eq!(comments[0].0, "i");
        assert!(comments[0].1.contains(&approval.1));
        assert_eq!(comments[0].2, "agent");
        let pushes = db.query_all("SELECT recipient, wake FROM attention_pushes WHERE key LIKE 'direct:review-verdict:%'", (), |row| {
            Ok((row.text(0)?, row.text(1)?))
        }).await.unwrap();
        assert_eq!(pushes, vec![("builder".into(), "passive".into())]);
    }

    #[tokio::test]
    async fn an_approval_steers_the_builder_of_a_stewarding_execution() {
        let db = execution().await;
        db.execute_script(
            "UPDATE executions SET snapshot = '{\"contribution\":{\"contributionId\":\"c\"}}' WHERE id = 'e';",
        )
        .await
        .unwrap();
        store(&db, r#"{"verdict":"approved"}"#).await.unwrap();
        let rows = db
            .query_all(
                "SELECT m.urgency, mr.wake FROM messages m
                   JOIN message_recipients mr ON mr.message_id = m.id
                  WHERE m.id LIKE 'review-verdict:%'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(rows, vec![("steer".into(), "wake".into())]);
    }

    #[tokio::test]
    async fn comment_insert_failure_rolls_back_artifact_and_direct() {
        let db = execution().await;
        db.execute_script(
            "CREATE TRIGGER reject_review_comment BEFORE INSERT ON comments
                 BEGIN SELECT RAISE(ABORT, 'review comment failed'); END;",
        )
        .await
        .unwrap();
        let err = store(&db, r#"{"verdict":"approved"}"#).await.unwrap_err();
        assert!(err.to_string().contains("review comment failed"));
        let counts = db
            .query_one(
                "SELECT (SELECT COUNT(*) FROM artifacts),
                        (SELECT COUNT(*) FROM messages),
                        (SELECT COUNT(*) FROM attention_pushes)",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(counts, (0, 0, 0));
    }
}
