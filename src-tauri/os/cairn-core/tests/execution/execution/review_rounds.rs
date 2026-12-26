use cairn_core::execution::review_rounds::*;
use cairn_core::execution::review_rounds::{
    ask_for_round_for_test as ask_for_round, settle_conn_for_test as settle_conn,
};
use cairn_core::internal::orchestrator::attention_push::Wake;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use cairn_workflow::output_schemas::REVIEW_VERDICT_PRESET as VERDICT_TYPE;

mod tests {
    use super::*;
    use cairn_core_base::storage::LocalDb;

    async fn execution(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        let snapshot = serde_json::json!({
            "recipe": { "nodes": [
                { "id": "builder-node", "agentConfig": { "agentConfigId": "build" } },
                { "id": "review-node",
                  "agentConfig": { "agentConfigId": "pr-review", "rounds": 6 } }
            ] }
        });
        db.execute_script(format!(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('thread','p','topic','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at)
               VALUES('filer','thread','p','running','thread',1,1);
             INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,parent_job_id,created_at,updated_at)
               VALUES('i','p',7,'I','active','thread','filer',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','build','i','p','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('builder','e','builder-node','i','p','Builder','builder','idle',1,1);
             INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('review','e','review-node','builder','i','p','Review','review','idle',2,2);
             INSERT INTO turns(id,session_id,job_id,sequence,state,created_at,updated_at)
               VALUES('t1','s1','review',1,'completed',2,2);"
        ))
        .await
        .unwrap();
        db
    }

    async fn send(db: &LocalDb, from: Option<&str>, to: &str, wake: Wake) -> Rounds {
        let (from, to) = (from.map(str::to_string), to.to_string());
        db.write(|conn| {
            let (from, to) = (from.clone(), to.clone());
            Box::pin(async move { settle_conn(conn, from.as_deref(), &to, wake).await })
        })
        .await
        .unwrap()
    }

    async fn notices(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT m.content FROM messages m
               JOIN message_recipients mr ON mr.message_id = m.id
              WHERE mr.recipient_job_id = 'review' AND m.sender_name = 'system'
              ORDER BY m.created_at, m.rowid",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    async fn state(db: &LocalDb) -> (Option<i64>, Option<i64>, i64, bool) {
        db.query_one(
            "SELECT rounds_run, rounds_allowed, rounds_granted, rounds_stopped_at IS NOT NULL
               FROM jobs WHERE id = 'review'",
            (),
            |row| {
                Ok((
                    row.opt_i64(0)?,
                    row.opt_i64(1)?,
                    row.i64(2)?,
                    row.i64(3)? != 0,
                ))
            },
        )
        .await
        .unwrap()
    }

    async fn spend_six_rounds(db: &LocalDb) {
        for round in 2..=6 {
            assert_eq!(
                send(db, Some("builder"), "review", Wake::Wake).await,
                Rounds::Started { round, of: 6 }
            );
        }
    }

    #[tokio::test]
    async fn a_seventh_round_is_not_started_and_the_reviewer_is_told_to_hand_off_once() {
        let db = execution("review-rounds-seventh.db").await;
        spend_six_rounds(&db).await;
        assert!(notices(&db).await.is_empty());

        let seventh = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(
            seventh,
            Rounds::Stopped {
                rounds: 6,
                now: true
            }
        );
        assert_eq!(
            seventh.wake(Wake::Wake),
            Wake::Passive,
            "it must not wake the reviewer"
        );
        assert!(seventh
            .sender_note()
            .unwrap()
            .contains("Review has stopped"));
        assert_eq!(state(&db).await, (Some(6), None, 0, true));

        let told = notices(&db).await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(told[0].contains("6 review rounds"), "{}", told[0]);
        assert!(told[0].contains("Do not review again"), "{}", told[0]);
        assert!(
            told[0].contains("topic"),
            "names the filer's thread: {}",
            told[0]
        );

        let eighth = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(
            eighth,
            Rounds::Stopped {
                rounds: 6,
                now: false
            }
        );
        assert_eq!(eighth.wake(Wake::Wake), Wake::Passive);
        assert_eq!(notices(&db).await.len(), 1);

        assert_eq!(
            send(&db, Some("review"), "filer", Wake::Wake).await,
            Rounds::HandedOff
        );
        assert_eq!(state(&db).await, (Some(6), None, 0, true));
    }

    #[tokio::test]
    async fn a_filers_request_starts_exactly_one_more_round() {
        let db = execution("review-rounds-grant.db").await;
        spend_six_rounds(&db).await;
        send(&db, Some("builder"), "review", Wake::Wake).await;

        let granted = send(&db, Some("filer"), "review", Wake::Wake).await;
        assert_eq!(granted, Rounds::Granted { round: 7 });
        assert_eq!(
            granted.wake(Wake::Wake),
            Wake::Wake,
            "the filer's message wakes it"
        );
        assert_eq!(state(&db).await, (Some(7), Some(7), 1, false));

        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Stopped {
                rounds: 7,
                now: true
            }
        );
        let told = notices(&db).await;
        assert_eq!(told.len(), 2, "{told:?}");
        assert!(told[1].contains("7 review rounds"), "{}", told[1]);

        assert_eq!(
            send(&db, None, "review", Wake::Wake).await,
            Rounds::Granted { round: 8 }
        );
        assert_eq!(state(&db).await, (Some(8), Some(8), 2, false));
    }

    #[tokio::test]
    async fn a_nothing_new_hand_off_ends_review_whatever_the_round() {
        let db = execution("review-rounds-nothing-new.db").await;
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Started { round: 2, of: 6 }
        );

        let handed = send(&db, Some("review"), "filer", Wake::Wake).await;
        assert_eq!(handed, Rounds::HandedOff);
        assert!(handed.sender_note().unwrap().contains("review has stopped"));
        assert_eq!(state(&db).await, (Some(2), None, 0, true));

        let reply = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(
            reply,
            Rounds::Stopped {
                rounds: 2,
                now: false
            }
        );
        assert_eq!(reply.wake(Wake::Wake), Wake::Passive);
        assert!(
            notices(&db).await.is_empty(),
            "a hand-off is its own notice to the filer; the reviewer owes no other"
        );
    }

    async fn jobs(db: &LocalDb) -> Vec<(String, String)> {
        db.query_all("SELECT id, status FROM jobs ORDER BY id", (), |row| {
            Ok((row.text(0)?, row.text(1)?))
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn round_two_wakes_the_same_idle_builder() {
        let db = execution("review-rounds-idle-builder.db").await;
        db.execute_script(
            "UPDATE jobs SET branch = 'work' WHERE id IN ('builder', 'review');
             UPDATE jobs SET delivery_lifecycle = 1 WHERE id = 'builder';
             INSERT INTO turns(id,session_id,job_id,sequence,state,created_at,updated_at)
               VALUES('b1','sb','builder',1,'complete',1,1);",
        )
        .await
        .unwrap();
        let before = jobs(&db).await;

        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Started { round: 2, of: 6 }
        );
        let findings = send(&db, Some("review"), "builder", Wake::Wake).await;
        assert_eq!(findings, Rounds::Untouched);
        assert_eq!(
            findings.wake(Wake::Wake),
            Wake::Wake,
            "the findings wake the idle builder"
        );

        db.write(|conn| {
            Box::pin(async move {
                let verdict = cairn_core::artifacts::writes::insert_next_artifact_version(
                    conn,
                    "review",
                    VERDICT_TYPE,
                    "verdict",
                    r#"{"verdict":"changes_requested","findings":[{"summary":"Gap","detail":"Fix it"}]}"#,
                    true,
                    Some("1234567890abcdef"),
                    Some("review"),
                )
                .await?;
                cairn_core::execution::review_verdict_delivery::record_conn(conn, &verdict.artifact_id)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let delivered = db
            .query_all(
                "SELECT mr.recipient_job_id, mr.wake, m.content FROM messages m
                   JOIN message_recipients mr ON mr.message_id = m.id
                  WHERE m.id LIKE 'review-verdict:%'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        assert_eq!(
            (delivered[0].0.as_str(), delivered[0].1.as_str()),
            ("builder", "wake")
        );
        assert!(delivered[0].2.contains("round 2"), "{}", delivered[0].2);
        let pushes = db
            .query_all(
                "SELECT recipient, wake FROM attention_pushes
                  WHERE key LIKE 'direct:review-verdict:%'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(pushes, vec![("builder".into(), "wake".into())]);

        assert_eq!(
            jobs(&db).await,
            before,
            "no job is created and the builder still rests Idle"
        );
        assert_eq!(state(&db).await, (Some(2), None, 0, false));
        assert!(notices(&db).await.is_empty());
    }

    #[tokio::test]
    async fn running_round_joins_only_until_its_verdict() {
        let db = execution("review-rounds-running-verdict.db").await;
        db.execute(
            "UPDATE jobs SET status = 'running', rounds_run = 1, rounds_allowed = 1,
                             review_anchor_round = 1 WHERE id = 'review'",
            (),
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                let mut reviewer = node(conn, "review").await?.unwrap();
                reviewer.produces_verdict = true;
                assert_eq!(
                    ask_for_round(conn, "review", &reviewer, Wake::Wake).await?,
                    Rounds::Joined
                );
                conn.execute(
                    "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, version,
                                        written_by_job_id, review_round, created_at, updated_at)
                 VALUES ('v1', 'review', ?1, 'verdict', '{}', 1, 'review', 1, 1, 1)",
                    params![VERDICT_TYPE],
                )
                .await?;
                let mut reviewer = node(conn, "review").await?.unwrap();
                reviewer.produces_verdict = true;
                assert_eq!(
                    ask_for_round(conn, "review", &reviewer, Wake::Wake).await?,
                    Rounds::Stopped {
                        rounds: 1,
                        now: true
                    },
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_review_within_its_bound_behaves_as_today() {
        let db = execution("review-rounds-within.db").await;

        assert_eq!(
            send(&db, Some("review"), "builder", Wake::Wake).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("filer"), "builder", Wake::Wake).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Passive).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("filer"), "review", Wake::Wake).await,
            Rounds::Untouched
        );

        let started = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(started, Rounds::Started { round: 2, of: 6 });
        assert_eq!(started.wake(Wake::Wake), Wake::Wake);
        db.execute(
            "INSERT INTO attention_pushes(id,recipient,content_ref,wake,boundary,key,created_at)
             VALUES('pending','review','ref','wake','event','direct:m1',3)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Joined
        );
        assert_eq!(state(&db).await, (Some(2), None, 0, false));
        assert!(notices(&db).await.is_empty());

        db.execute("DELETE FROM turns", ()).await.unwrap();
        db.execute("DELETE FROM attention_pushes", ())
            .await
            .unwrap();
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Untouched
        );
    }
}
