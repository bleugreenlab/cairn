use cairn_core::execution::gates::resume_gate::*;
use cairn_core::execution::gates::resume_gate::{
    claim_confirmed_conn_for_test as claim_confirmed_conn,
    resume_confirmed_for_test as resume_confirmed,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::durable_suspend;
use cairn_core::runs::durable_suspend::{Condition, Record};
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use serde_json::Value;
use std::time::Duration;

mod tests {
    use super::*;
    use cairn_core::execution::approvals::testing::approvals_fixture;
    use cairn_core::execution::approvals::{pending_approvals, review_state_conn, ApprovalScope};
    use cairn_core::execution::checkpoints::{
        gated_chain_conn, validate_confirmable, Confirmability,
    };

    const GATE_WAIT: &str = "w-gate";

    fn gate_record() -> Record {
        Record {
            id: GATE_WAIT.into(),
            job_id: "j-plan".into(),
            run_id: "r".into(),
            session_id: "s".into(),
            turn_id: "t".into(),
            tool_use_id: "call".into(),
            condition: Condition::ArtifactGate {
                artifact_job_id: "j-plan".into(),
                output_name: "proposal".into(),
                version: 1,
                artifact_uri: "cairn://p/prj/4/1/planner/proposal".into(),
            },
            deadline: None,
            created: 1,
        }
    }

    async fn parked_gate(name: &str) -> LocalDb {
        let db = approvals_fixture(name).await;
        let condition = serde_json::to_string(&gate_record().condition).unwrap();
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j-plan','claude','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j-plan','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j-plan',1,'yielded','initial',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
               VALUES ('g1','j-plan','proposal','{}',1,'proposal',0,1,500,500);",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
             VALUES(?1,'j-plan','r','s','t','call',?2,'pending',1,'artifact_gate')",
            params![GATE_WAIT, condition],
        )
        .await
        .unwrap();
        db
    }

    async fn pending_ids(db: &LocalDb) -> Vec<String> {
        pending_approvals(db, ApprovalScope::Issues(vec!["i4".into()]))
            .await
            .unwrap()
            .into_iter()
            .map(|approval| approval.artifact_id)
            .collect()
    }

    #[tokio::test]
    async fn a_resume_gate_is_pending_only_while_its_write_is_parked() {
        let db = parked_gate("resume-gate-pending.db").await;
        assert_eq!(pending_ids(&db).await, vec!["g1"]);
        let chain = db
            .read(|conn| Box::pin(async move { gated_chain_conn(conn, "j-plan").await }))
            .await
            .unwrap();
        assert_eq!(chain.as_deref(), Some("proposal"));
        assert!(matches!(
            validate_confirmable(&db, "j-plan").await,
            Ok(Confirmability::Pending(_))
        ));

        db.execute(
            "UPDATE agent_waits SET state = 'resolved' WHERE id = ?1",
            params![GATE_WAIT],
        )
        .await
        .unwrap();
        assert!(
            pending_ids(&db).await.is_empty(),
            "answered: waits on no one"
        );
        assert!(
            !matches!(
                validate_confirmable(&db, "j-plan").await,
                Ok(Confirmability::Pending(_))
            ),
            "an answered resume-gate version is not a confirmable gate"
        );
        let state = db
            .read(|conn| {
                Box::pin(async move { review_state_conn(conn, "j-plan", Some("proposal")).await })
            })
            .await
            .unwrap();
        assert_eq!(
            state,
            Some(cairn_core::execution::approvals::ReviewState::Answered { version: 1 })
        );
    }

    #[tokio::test]
    async fn the_review_shows_the_awaited_version_not_the_newest_write() {
        let db = parked_gate("resume-gate-review.db").await;
        db.execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
             VALUES ('n1','j-plan','notes','{}',3,'notes',1,900,900)",
            (),
        )
        .await
        .unwrap();
        let (shown, awaiting) =
            cairn_core::execution::approvals::artifact_for_review(&db, "j-plan")
                .await
                .unwrap()
                .expect("an artifact to show");
        assert_eq!((shown.id.as_str(), awaiting), ("g1", true));

        db.execute(
            "UPDATE agent_waits SET state = 'resolved' WHERE id = ?1",
            params![GATE_WAIT],
        )
        .await
        .unwrap();
        let (shown, awaiting) =
            cairn_core::execution::approvals::artifact_for_review(&db, "j-plan")
                .await
                .unwrap()
                .expect("an artifact to show");
        assert_eq!((shown.id.as_str(), awaiting), ("n1", false));
    }

    #[tokio::test]
    async fn the_parked_write_answers_confirmed_from_the_row() {
        let db = parked_gate("resume-gate-confirmed.db").await;
        db.execute(
            "UPDATE artifacts SET confirmed = 1, updated_at = 900 WHERE id = 'g1'",
            (),
        )
        .await
        .unwrap();
        let answer: Value =
            serde_json::from_str(&trigger(&db, &gate_record()).await.unwrap()).unwrap();
        assert_eq!(answer["outcome"], "confirmed");
        assert_eq!(answer["version"], 1);
        assert_eq!(answer["artifact"], "cairn://p/prj/4/1/planner/proposal");
    }

    #[tokio::test]
    async fn a_resolved_issue_closes_the_parked_write() {
        let db = parked_gate("resume-gate-closed.db").await;
        db.execute("UPDATE issues SET status = 'done'", ())
            .await
            .unwrap();
        let answer: Value =
            serde_json::from_str(&trigger(&db, &gate_record()).await.unwrap()).unwrap();
        assert_eq!(answer["outcome"], "closed");
        assert_eq!(answer["reason"], "its issue was resolved");
    }

    mod parked_path {
        use super::super::*;
        use cairn_core::messages::delivery::MessageRef;
        use cairn_core::runs::durable_suspend::testing::{
            await_wait_state, durable_env, register_warm, tool_results, wait_resolved_turns,
        };

        async fn parked(stored: bool) -> (Orchestrator, Record) {
            let (orch, record) = parked_gate_producer(stored).await;
            register_warm(&orch);
            (orch, record)
        }

        async fn parked_gate_producer(stored: bool) -> (Orchestrator, Record) {
            let (orch, mut record, _) = durable_env().await;
            crate::execution::arm(&orch);
            record.condition = Condition::ArtifactGate {
                artifact_job_id: "job-1".into(),
                output_name: "proposal".into(),
                version: 1,
                artifact_uri: "cairn://p/prj/1/1/builder/proposal".into(),
            };
            record.deadline = None;
            durable_suspend::insert(&orch.db.local, &record)
                .await
                .unwrap();
            if stored {
                orch.db
                    .local
                    .execute(
                        "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                         VALUES ('g1','job-1','proposal','{}',1,'proposal',0,1,5,5)",
                        (),
                    )
                    .await
                    .unwrap();
            }
            (orch, record)
        }

        fn lead_snapshot() -> String {
            let nodes = serde_json::json!([
                {"id": "lead-node", "nodeType": "agent", "name": "Lead",
                 "position": {"x": 0, "y": 0}, "agentConfig": {"agentConfigId": "lead"}},
                {"id": "proposal-node", "nodeType": "artifact", "name": "Proposal",
                 "position": {"x": 0, "y": 100},
                 "artifactConfig": {"name": "proposal", "confirmPolicy": "user",
                                    "schema": {"type": "object"}}},
                {"id": "review-node", "nodeType": "agent", "name": "Review",
                 "position": {"x": 0, "y": 200}, "agentConfig": {"agentConfigId": "pr-review"}}
            ]);
            let edges = serde_json::json!([
                {"id": "self", "edgeType": "context", "sourceNodeId": "lead-node",
                 "sourceHandle": "context-self", "targetNodeId": "proposal-node",
                 "targetHandle": "context-in"},
                {"id": "ref", "edgeType": "context", "sourceNodeId": "proposal-node",
                 "sourceHandle": "context-out", "targetNodeId": "review-node",
                 "targetHandle": "context-ref"}
            ]);
            cairn_core::models::ExecutionSnapshot::new(
                cairn_core::models::RecipeSnapshot {
                    id: "lead".into(),
                    name: "Lead".into(),
                    description: None,
                    trigger: cairn_core::models::RecipeTrigger::Manual,
                    nodes: serde_json::from_value(nodes).unwrap(),
                    edges: serde_json::from_value(edges).unwrap(),
                },
                Default::default(),
                Default::default(),
                cairn_core::models::TriggerContext {
                    issue_id: Some("i".into()),
                    project_id: "p".into(),
                    trigger_type: cairn_core::models::TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
            )
            .to_json()
            .unwrap()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn confirming_a_resume_gate_delivers_it_to_its_consumers() {
            let (orch, mut record, _) = durable_env().await;
            crate::execution::arm(&orch);
            record.condition = Condition::ArtifactGate {
                artifact_job_id: "job-1".into(),
                output_name: "proposal".into(),
                version: 2,
                artifact_uri: "cairn://p/prj/1/1/builder/proposal".into(),
            };
            record.deadline = None;
            durable_suspend::insert(&orch.db.local, &record)
                .await
                .unwrap();
            let db = orch.db.local.clone();
            db.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
                params![lead_snapshot()],
            )
            .await
            .unwrap();
            db.execute_script(
                "UPDATE jobs SET recipe_node_id = 'lead-node' WHERE id = 'job-1';
                 INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                   VALUES ('g1','job-1','proposal','{\"content\":\"rule A\"}',1,'proposal',1,1,5,5),
                          ('g2','job-1','proposal','{\"content\":\"rule B\"}',2,'proposal',0,1,6,6);
                 INSERT INTO jobs (id,execution_id,recipe_node_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment)
                   VALUES ('job-2','e','review-node','i','p','Review','running',1,1,'review');
                 INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
                   VALUES ('session-2','job-2','open','handle-2',1,1);
                 INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at)
                   VALUES ('run-2','i','p','job-2','live','session-2',1,1);
                 INSERT INTO job_artifact_inputs (job_id, producer_job_id, output_name, version, updated_at)
                   VALUES ('job-2','job-1','proposal',1,1);",
            )
            .await
            .unwrap();
            register_warm(&orch);
            let held = || {
                db.query_one(
                    "SELECT version FROM job_artifact_inputs WHERE job_id = 'job-2'",
                    (),
                    |row| row.i64(0),
                )
            };
            let delivered = || {
                db.query_all(
                    "SELECT m.content FROM messages m
                       JOIN message_recipients mr ON mr.message_id = m.id
                      WHERE mr.recipient_run_id = 'run-2'",
                    (),
                    |row| row.text(0),
                )
            };

            assert_eq!(
                cairn_core::execution::artifact_revisions::deliver_artifact_revision(
                    &orch,
                    "job-1",
                    "proposal",
                    &[]
                )
                .await,
                Ok(0),
                "a pending version is delivered to nobody"
            );
            assert_eq!(held().await.unwrap(), 1);
            assert!(delivered().await.unwrap().is_empty());

            let confirmed =
                cairn_core::execution::checkpoints::confirm_artifact_for_test(&orch, &db, "job-1")
                    .await;
            assert!(confirmed.is_ok(), "the parked version confirms");
            assert_eq!(held().await.unwrap(), 2);
            let messages = delivered().await.unwrap();
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert!(
                messages[0].contains("is now version 2")
                    && messages[0].contains("rule B")
                    && !messages[0].contains("awaiting confirmation"),
                "{}",
                messages[0]
            );
        }

        async fn confirm(orch: &Orchestrator) -> Result<Option<(Record, String)>, String> {
            orch.db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        let artifact =
                            cairn_core::execution::checkpoints::confirm_latest_artifact_conn(
                                conn, "job-1", None,
                            )
                            .await?;
                        claim_confirmed_conn(conn, "job-1", &artifact).await
                    })
                })
                .await
                .map_err(|error| error.to_string())
        }

        async fn feedback(orch: &Orchestrator) -> Option<Vec<String>> {
            let (orch, db) = (orch.clone(), orch.db.local.clone());
            tokio::task::spawn_blocking(move || {
                durable_suspend::steer_gate_feedback_for_test(
                    &orch,
                    &db,
                    "job-1",
                    &MessageRef {
                        from: "cairn://p/prj/t/lead".into(),
                        message_id: "msg-1".into(),
                    },
                )
                .unwrap()
                .map(|(labels, _)| labels)
            })
            .await
            .unwrap()
        }

        async fn the_one_answer(orch: &Orchestrator) -> String {
            await_wait_state(orch, "wait-1", "resolved").await;
            let results = tool_results(orch).await;
            assert_eq!(results.len(), 1, "one answer for the call: {results:?}");
            assert_eq!(wait_resolved_turns(orch).await.len(), 1, "one continuation");
            results[0].1.clone()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_confirmation_resumes_the_parked_write_once() {
            let (orch, parked) = parked(true).await;
            let (record, result) = confirm(&orch).await.unwrap().expect("a resume gate");
            resume_confirmed(&orch, record, result);
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("confirmed"), "{answer}");
            let resumed = orch
                .db
                .local
                .query_one(
                    "SELECT session_id, job_id FROM turns WHERE start_reason = 'wait_resolved'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(resumed, (parked.session_id, parked.job_id));
            assert!(feedback(&orch).await.is_none(), "nothing is left to answer");
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn confirming_a_live_http_gate_resumes_on_a_fresh_run() {
            use cairn_core::credentials::{ApiProvider, ProviderAuth};
            use cairn_core::execution::checkpoints::{
                confirm_gated_artifact_as, ConfirmTarget, Confirmed, Confirmer,
            };
            use cairn_core::internal::agent_process::process::RunHandle;
            use cairn_core::internal::backends::http_loop::{
                scripted::{chat_text, ScriptedComplete},
                HttpTurnControl,
            };
            use cairn_core::internal::orchestrator::{lifecycle, provider_test_key_store};
            use cairn_core::models::RunStatus;
            use std::sync::{
                atomic::{AtomicBool, Ordering},
                Arc, Mutex,
            };

            let (mut orch, record) = parked_gate_producer(true).await;
            let (complete, requests) = ScriptedComplete::new(vec![chat_text("Gate received.")]);
            let mut runtime = orch.models_runtime().clone();
            runtime.complete = Arc::new(complete);
            orch.set_models_runtime_for_test(runtime);
            let mut credentials = provider_test_key_store();
            credentials.add_account(
                ApiProvider::OpenRouter,
                "Gate fixture".into(),
                ProviderAuth::ApiKey {
                    value: "test-openrouter-key".into(),
                },
                None,
                1,
            );
            orch.seed_provider_accounts(credentials.accounts).unwrap();

            let db = &orch.db.local;
            db.execute(
                "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
                (orch.config_dir.to_string_lossy().into_owned(),),
            )
            .await
            .unwrap();
            db.execute_script(
                "UPDATE jobs SET model = 'openrouter/auto', recipe_node_id = 'builder' WHERE id = 'job-1';
                 UPDATE sessions SET backend = 'openrouter', backend_id = id WHERE id = 'session-1';",
            )
            .await
            .unwrap();
            let snapshot = serde_json::json!({
                "recipe": {
                    "id": "recipe", "name": "Gate", "trigger": "manual",
                    "nodes": [
                        {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0, "y": 0}}
                    ],
                    "edges": []
                },
                "agents": {}, "skills": {},
                "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
                "delegatedPackets": [], "createdAt": 1
            });
            db.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
                (snapshot.to_string(),),
            )
            .await
            .unwrap();

            let cancel = Arc::new(AtomicBool::new(false));
            let mut handle = RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(Box::new(HttpTurnControl {
                    cancel: cancel.clone(),
                    provider: "OpenRouter".into(),
                })))),
                Some(record.session_id.clone()),
                Some(record.job_id.clone()),
            );
            handle.backend = Some("openrouter".into());
            handle.model = Some("openrouter/auto".into());
            handle.owns_turn_loop = true;
            orch.process_state
                .register_process(record.run_id.clone(), handle)
                .unwrap();
            let identity = orch
                .process_state
                .capture_process_identity(&record.run_id)
                .unwrap();

            let subscribers = orch.run_completions.receiver_count();
            let operator = Confirmer::Operator(cairn_common::identity::PrincipalRef::Machine {
                device_id: "desk".into(),
            });
            assert!(matches!(
                confirm_gated_artifact_as(
                    &orch,
                    &record.job_id,
                    &operator,
                    ConfirmTarget {
                        artifact_id: Some("g1".into()),
                        ..ConfirmTarget::default()
                    },
                )
                .await,
                Ok(Confirmed::Now { version: 1 })
            ));

            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    assert!(
                        wait_resolved_turns(&orch).await.is_empty(),
                        "approval created a successor before the HTTP predecessor finalized"
                    );
                    if orch.run_completions.receiver_count() > subscribers {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the resolver should wait for the predecessor's completion edge");
            assert!(
                !cancel.load(Ordering::SeqCst),
                "approval interrupted the HTTP run"
            );
            assert!(requests.lock().unwrap().is_empty());

            let finalizing = orch.clone();
            assert!(tokio::task::spawn_blocking(move || {
                lifecycle::finalize_owned_completion(
                    &finalizing,
                    &identity,
                    None,
                    RunStatus::Exited,
                    None,
                    None,
                    || {},
                )
            })
            .await
            .unwrap());

            let answer = the_one_answer(&orch).await;
            assert!(answer.contains("confirmed"), "{answer}");
            let (run, session, predecessor) = db
                .query_one(
                    "SELECT run_id, session_id, predecessor_id FROM turns WHERE start_reason = 'wait_resolved'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
                )
                .await
                .unwrap();
            assert_ne!(run, record.run_id);
            assert_eq!(session, record.session_id);
            assert_eq!(predecessor, record.turn_id);
            tokio::time::timeout(Duration::from_secs(10), async {
                while requests.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the fresh HTTP run should deliver the approval to the model");
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let request = requests[0]["messages"].to_string();
            assert!(
                request.contains("confirmed") && request.contains("/builder/proposal"),
                "{request}"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_confirmation_aimed_at_another_gate_is_refused() {
            use cairn_core::execution::checkpoints::{
                confirm_gated_artifact_as, ConfirmTarget, Confirmed, Confirmer,
            };
            let (orch, _) = parked(true).await;
            orch.db
                .local
                .execute(
                    "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                     VALUES ('n1','job-1','notes','{}',1,'notes',0,1,4,4)",
                    (),
                )
                .await
                .unwrap();
            let operator = Confirmer::Operator(cairn_common::identity::PrincipalRef::Machine {
                device_id: "desk".into(),
            });
            let stale_shown = ConfirmTarget {
                artifact_id: Some("n1".into()),
                ..ConfirmTarget::default()
            };
            let stale_chain = ConfirmTarget {
                version: Some(1),
                chain: Some("notes".into()),
                artifact_id: None,
            };
            for stale in [stale_shown, stale_chain] {
                assert!(
                    confirm_gated_artifact_as(&orch, "job-1", &operator, stale.clone())
                        .await
                        .is_err(),
                    "{stale:?}"
                );
            }
            let unconfirmed: i64 = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM artifacts WHERE confirmed = 0",
                    (),
                    |r| r.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(unconfirmed, 2, "nothing was confirmed");

            let shown = ConfirmTarget {
                artifact_id: Some("g1".into()),
                ..ConfirmTarget::default()
            };
            assert!(matches!(
                confirm_gated_artifact_as(&orch, "job-1", &operator, shown).await,
                Ok(Confirmed::Now { version: 1 })
            ));
            let answer = the_one_answer(&orch).await;
            assert!(answer.contains("confirmed"), "{answer}");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn feedback_first_refuses_the_confirmation() {
            let (orch, _) = parked(true).await;
            assert!(feedback(&orch).await.is_some());
            assert!(confirm(&orch).await.is_err());
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("changes_requested"), "{answer}");
            let confirmed: i64 = orch
                .db
                .local
                .query_one("SELECT confirmed FROM artifacts WHERE id='g1'", (), |r| {
                    r.i64(0)
                })
                .await
                .unwrap();
            assert_eq!(confirmed, 0);
        }

        async fn subscribe_gate_owner(db: &LocalDb) {
            db.execute_script(
                "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at)
                   VALUES ('parent','p',2,'Parent','active',1,1);
                 INSERT INTO jobs (id,project_id,issue_id,node_name,status,created_at,updated_at,uri_segment)
                   VALUES ('job-filer','p','parent','Coordinator','running',1,1,'coordinator');
                 INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
                   VALUES ('session-filer','job-filer','open','handle-filer',1,1);
                 INSERT INTO turns (id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                   VALUES ('turn-filer','session-filer','job-filer',1,'running','initial',1,1);
                 UPDATE jobs SET current_session_id = 'session-filer', current_turn_id = 'turn-filer'
                  WHERE id = 'job-filer';
                 UPDATE issues SET parent_issue_id = 'parent', parent_job_id = 'job-filer' WHERE id = 'i';
                 INSERT INTO wake_subscriptions (id, job_id, source_kind, source_ref, state, created_by,
                                                 created_at, updated_at, one_shot)
                   VALUES ('sub-filer','job-filer','issue','cairn://p/prj/1','active','agent',1,1,0);",
            )
            .await
            .unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn the_last_of_park_and_batch_cancellation_wakes_for_the_reopened_gate() {
            for cancel_first in [false, true] {
                let (orch, mut record, _) = durable_env().await;
                crate::execution::arm(&orch);
                let db = &orch.db.local;
                subscribe_gate_owner(db).await;
                db.execute_script(
                    "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment,parent_job_id)
                       VALUES ('child','e','i','p','Child','running',1,1,'child','job-1');
                     INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
                       VALUES ('mr','job-1','p','i','PR','feature','main','open',1,1);
                     INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,resumes_producer,created_at,updated_at)
                       VALUES ('g1','job-1','proposal','{}',1,'proposal',0,1,5,5),
                              ('g2','job-1','proposal','{}',2,'proposal',0,1,6,6),
                              ('pr','job-1','create-pr','{}',1,'create-pr',1,0,5,5);
                     INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
                       VALUES ('old-turn','session-1','run-1','job-1',2,'complete','initial',1,1);",
                ).await.unwrap();
                record.condition = Condition::ArtifactGate {
                    artifact_job_id: "job-1".into(),
                    output_name: "proposal".into(),
                    version: 2,
                    artifact_uri: "cairn://p/prj/1/1/builder/proposal".into(),
                };
                record.deadline = None;
                let sibling = Record {
                    id: "wait-2".into(),
                    tool_use_id: "tool-2".into(),
                    turn_id: "old-turn".into(),
                    ..durable_suspend::testing::run_batch_record(&record, false)
                };
                if cancel_first {
                    durable_suspend::insert(db, &sibling).await.unwrap();
                }
                let handoff = durable_suspend::suspend(&orch, db, &record).await.unwrap();
                if !cancel_first {
                    durable_suspend::insert(db, &sibling).await.unwrap();
                }
                if cancel_first {
                    Admitted::for_test(record.clone(), handoff, db.clone()).start(&orch);
                } else {
                    assert!(handoff.parked().await);
                }

                let evaluate = || {
                    cairn_core::internal::orchestrator::lifecycle::review_push::evaluate_resume_gate(
                        &orch, "i", "job-1",
                    )
                };
                let reviews = || {
                    db.query_all(
                        "SELECT content_ref, fingerprint FROM attention_pushes
                      WHERE recipient = 'job-filer' AND key = 'review:cairn://p/prj/1'",
                        (),
                        |row| Ok((row.text(0)?, row.text(1)?)),
                    )
                };
                if !cancel_first {
                    evaluate().await;
                    assert!(reviews().await.unwrap().is_empty());
                    durable_suspend::testing::supersede_test_batch(&orch, &record).await;
                }
                assert!(durable_suspend::was_cancelled(db, &sibling.id).await);
                tokio::time::timeout(Duration::from_secs(10), async {
                    while reviews().await.unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("the committed edge wakes the gate owner");
                tokio::join!(evaluate(), evaluate());
                assert_eq!(
                    reviews().await.unwrap(),
                    [(
                        "cairn://p/prj/1/1/builder/proposal".to_string(),
                        "artifact:2:6".to_string(),
                    )]
                );
                assert_eq!(
                    db.query_opt_text("SELECT status FROM jobs WHERE id = 'child'", ())
                        .await
                        .unwrap()
                        .as_deref(),
                    Some("running")
                );
            }
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_sibling_settling_beside_the_gate_wakes_its_gate_owner() {
            let (orch, record) = parked(true).await;
            let db = orch.db.local.clone();
            subscribe_gate_owner(&db).await;
            let sibling = Record {
                id: "wait-2".into(),
                tool_use_id: "tool-2".into(),
                condition: Condition::Duration,
                deadline: Some(chrono::Utc::now().timestamp_millis() - 1000),
                ..record
            };
            durable_suspend::insert(&db, &sibling).await.unwrap();
            let reviews = || {
                db.query_all(
                    "SELECT COALESCE(fingerprint, '') FROM attention_pushes
                      WHERE recipient = 'job-filer' AND key = 'review:cairn://p/prj/1'",
                    (),
                    |row| row.text(0),
                )
            };
            cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, "i")
                .await;
            assert!(
                reviews().await.unwrap().is_empty(),
                "a batch beside the gate is work in flight"
            );

            durable_suspend::drive_resolution(
                &orch,
                &db,
                &sibling,
                r#"{"outcome":"elapsed"}"#,
                false,
            )
            .await;
            let announced = match tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let found = reviews().await.unwrap();
                    if !found.is_empty() {
                        return found;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            {
                Ok(found) => found,
                Err(_) => {
                    let waits = db
                        .query_all("SELECT id, state FROM agent_waits ORDER BY id", (), |row| {
                            Ok((row.text(0)?, row.text(1)?))
                        })
                        .await
                        .unwrap();
                    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(
                        &orch, "i",
                    )
                    .await;
                    panic!(
                        "the stand-down woke no one; waits {waits:?}; a direct evaluation now gives {:?}",
                        reviews().await.unwrap()
                    );
                }
            };
            assert_eq!(announced.len(), 1, "{announced:?}");
            assert!(announced[0].starts_with("artifact:1:"), "{announced:?}");
            let gate: String = db
                .query_one(
                    "SELECT state FROM agent_waits WHERE id = 'wait-1'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(gate, "pending", "the gate still waits on its owner");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_competing_write_cannot_park_beside_the_first() {
            let (orch, record) = parked(true).await;
            let second = Record {
                id: "wait-2".into(),
                tool_use_id: "tool-2".into(),
                ..record
            };
            assert!(durable_suspend::insert(&orch.db.local, &second)
                .await
                .is_err());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn reconciliation_finds_a_confirmation_made_while_down() {
            let (orch, _) = parked(true).await;
            orch.db
                .local
                .execute("UPDATE artifacts SET confirmed = 1 WHERE id = 'g1'", ())
                .await
                .unwrap();
            durable_suspend::reconcile(&orch).await;
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("confirmed"), "{answer}");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn reconciliation_closes_a_wait_whose_version_was_never_stored() {
            let (orch, _) = parked(false).await;
            durable_suspend::reconcile(&orch).await;
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("never stored"), "{answer}");
        }
    }

    #[tokio::test]
    async fn a_resolver_stands_down_when_the_wait_was_answered_elsewhere() {
        let db = parked_gate("resume-gate-elsewhere.db").await;
        db.execute(
            "UPDATE agent_waits SET state = 'resolving' WHERE id = ?1",
            params![GATE_WAIT],
        )
        .await
        .unwrap();
        assert!(trigger(&db, &gate_record()).await.is_err());
    }

    #[test]
    fn a_write_call_is_matched_by_the_artifact_name_it_writes() {
        let input = serde_json::json!({"changes": [
            {"target": "cairn:~/proposal", "mode": "patch", "payload": {"content": "x"}}
        ]});
        assert!(writes_named_artifact("write", &input, "proposal"));
        assert!(writes_named_artifact(
            "mcp__cairn__write",
            &input,
            "proposal"
        ));
        assert!(!writes_named_artifact("write", &input, "plan"));
        let canonical = serde_json::json!({"changes": [
            {"target": "cairn://p/prj/1/1/lead/proposal", "mode": "create", "payload": {}}
        ]});
        assert!(writes_named_artifact("write", &canonical, "proposal"));
        let append = serde_json::json!({"changes": [
            {"target": "cairn:~/proposal", "mode": "append", "payload": {}}
        ]});
        assert!(!writes_named_artifact("write", &append, "proposal"));
    }
}
