use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
use cairn_core::error::CairnError;
use cairn_core::execution::placement::endorsement::{self, Support};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::issues::endorsement::{endorsing_thread, set, ONLY_THREAD, SERVICE};
use cairn_core_base::run_context;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::storage::RowExt;
use cairn_db::turso::params;
use std::sync::Arc;

async fn fixture() -> (tempfile::TempDir, Orchestrator) {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("test.db"))
            .await
            .unwrap(),
    );
    db.execute_script("
      INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
      INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','cairn','/tmp/p',1,1),('q','w','Q','other','/tmp/q',1,1);
      INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','harness',1,1);
      INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,parent_issue_id,created_at,updated_at) VALUES
      ('own','p',1,'Own','active','t',NULL,1,1),
      ('nested','p',2,'Nested','active',NULL,'own',1,1),
      ('orphan','p',3,'Orphan','active',NULL,NULL,1,1),
      ('a','p',4,'A','active',NULL,NULL,1,1),
      ('b','p',5,'B','failed',NULL,NULL,1,1),
      ('c','q',1,'C','active',NULL,NULL,1,1);
      INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','recipe','nested','p','completed',1,1),('eo','recipe','orphan','p','completed',1,1);
      INSERT INTO jobs(id,thread_id,project_id,node_name,agent_config_id,status,created_at,updated_at,uri_segment) VALUES('session','t','p','thread','thread','running',1,1,'thread');
      INSERT INTO jobs(id,thread_id,parent_job_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('tt','t','session','p','Task','running',1,1,'explore');
      INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('node','e','nested','p','Builder','running',1,1,'builder'),('orphan-node','eo','orphan','p','Builder','running',1,1,'builder');
      INSERT INTO jobs(id,execution_id,issue_id,parent_job_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('task','e','nested','node','p','Task','running',1,1,'child'),('deep','e','nested','task','p','Task','running',1,1,'deep');
      INSERT INTO jobs(id,project_id,node_name,agent_config_id,service_thread_id,status,created_at,updated_at,uri_segment) VALUES('service','p','Service','service',NULL,'running',1,1,'worker'),('thread-service','p','Service','service','t','running',1,1,'worker');
      INSERT INTO runs(id,project_id,job_id,issue_id,status,created_at,updated_at) SELECT 'r-'||id,project_id,id,issue_id,'live',1,1 FROM jobs;
    ").await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db, search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .boot_at(0)
    .build();
    (temp, orch)
}
fn request(job: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(format!("r-{job}")),
        thread_id: Some("forged".into()),
        payload: serde_json::json!({"thread_id":"forged","principal_key":"thread:forged"}),
        ..Default::default()
    }
}
async fn apply(
    orch: &Orchestrator,
    req: &CallbackRequest,
    id: &str,
    value: Option<bool>,
    reason: Option<&str>,
) -> Result<String, CairnError> {
    let issue = cairn_core::issues::crud::get(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap();
    set(orch, req, &issue, value, reason).await
}
async fn active(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT COUNT(*) FROM issue_endorsements WHERE ended_at IS NULL",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap()
}

#[cfg(test)]
#[tokio::test]
async fn callers_use_authenticated_thread_budget_and_canonical_actor() {
    let (_temp, orch) = fixture().await;
    for (job, home) in [
        ("session", "cairn://p/cairn/t/harness"),
        ("tt", "cairn://p/cairn/t/harness/task/explore"),
        ("node", "cairn://p/cairn/2/1/builder"),
        ("task", "cairn://p/cairn/2/1/builder/task/child"),
        ("deep", "cairn://p/cairn/2/1/builder/task/child/task/deep"),
    ] {
        let req = request(job);
        assert_eq!(endorsing_thread(&orch, &req).await.unwrap(), "t");
        apply(&orch, &req, "a", Some(true), Some(job))
            .await
            .unwrap();
        let (actor, appearance) = orch
            .db
            .local
            .query_one(
                "SELECT actor_json,appearance_json FROM issue_endorsement_events WHERE reason=?1",
                params![job],
                |r| Ok((r.text(0)?, r.text(1)?)),
            )
            .await
            .unwrap();
        let expected = cairn_common::identity::PrincipalRef::Agent {
            node: home.into(),
            run_id: Some(format!("r-{job}")),
        };
        assert_eq!(
            serde_json::from_str::<cairn_common::identity::PrincipalRef>(&actor).unwrap(),
            expected
        );
        let appearance: cairn_common::identity::AppearanceSnapshot =
            serde_json::from_str(&appearance).unwrap();
        let (expected_actor, expected_appearance) = run_context::AuthenticatedAgent {
            home: home.into(),
            run_id: format!("r-{job}"),
            job_id: job.into(),
        }
        .appearance(orch.services.clock.now())
        .unwrap();
        assert_eq!(expected_actor, expected);
        assert_eq!(appearance, expected_appearance);
    }
    assert_eq!(active(&orch).await, 1);
    let relay = cairn_common::protocol::RelayedProcess {
        relay_id: cairn_common::wire_vocabulary::ResidentRelayId("relay".into()),
        process_key: "terminal".into(),
    };
    let mut req = request("deep");
    req.origin = Some(DispatchOrigin::RelayedJobProcess(
        cairn_common::protocol::RelayedJobProcess {
            job_id: "deep".into(),
            process: relay.clone(),
        },
    ));
    assert_eq!(endorsing_thread(&orch, &req).await.unwrap(), "t");
    apply(&orch, &req, "a", Some(true), Some("relay"))
        .await
        .unwrap();
    let relay_actors = orch
        .db
        .local
        .query_all(
            "SELECT actor_json,appearance_json FROM issue_endorsement_events WHERE reason IN ('deep','relay') ORDER BY reason",
            (),
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(relay_actors.len(), 2);
    assert_eq!(relay_actors[0], relay_actors[1]);
    for job in ["service", "thread-service"] {
        assert_eq!(
            endorsing_thread(&orch, &request(job)).await.unwrap_err(),
            SERVICE
        );
    }
    assert!(endorsing_thread(&orch, &request("orphan-node"))
        .await
        .unwrap_err()
        .contains("belongs to no thread"));
    let (_, appearance) = run_context::AuthenticatedAgent {
        home: "cairn://p/cairn/t/harness".into(),
        run_id: "r-session".into(),
        job_id: "session".into(),
    }
    .appearance(1)
    .unwrap();
    let origins = vec![
        None,
        Some(DispatchOrigin::DesktopOperator),
        Some(DispatchOrigin::UnverifiedLocal),
        Some(DispatchOrigin::RelayedJobProcess(
            cairn_common::protocol::RelayedJobProcess {
                job_id: "deep".into(),
                process: relay.clone(),
            },
        )),
        Some(DispatchOrigin::RelayedRunLessProcess(relay)),
        Some(DispatchOrigin::ApiClient(Box::new(
            cairn_common::protocol::ApiClientOrigin {
                client_id: "external".into(),
                label: "External".into(),
                appearance,
            },
        ))),
    ];
    for origin in origins {
        for run_id in [None, Some("r-session".to_string())] {
            if run_id.is_some()
                && (origin.is_none()
                    || matches!(origin, Some(DispatchOrigin::RelayedJobProcess(_))))
            {
                continue;
            }
            let req = CallbackRequest {
                origin: origin.clone(),
                run_id,
                ..Default::default()
            };
            assert_eq!(
                endorsing_thread(&orch, &req).await.unwrap_err(),
                ONLY_THREAD
            );
        }
    }
    for id in ["own", "nested"] {
        assert!(apply(&orch, &request("session"), id, Some(true), None)
            .await
            .is_err());
        assert!(apply(&orch, &request("deep"), id, Some(true), None)
            .await
            .is_err());
    }
    assert_eq!(active(&orch).await, 1);
}

#[tokio::test]
async fn stamp_reuse_withdrawal_failed_retention_and_live_dilution_agree() {
    let (_temp, orch) = fixture().await;
    let req = request("session");
    for id in ["a", "b", "c"] {
        apply(&orch, &req, id, Some(true), Some("initial"))
            .await
            .unwrap();
    }
    let dbs = orch.db.all_dbs().await;
    let shares = endorsement::shares_of(&dbs, "t").await.unwrap();
    assert_eq!(shares.len(), 3);
    for share in &shares {
        assert_eq!(share.share, Support::share(3));
        assert_eq!(
            endorsement::support_for(&dbs, &share.issue_id)
                .await
                .unwrap()[0]
                .share,
            share.share
        );
        assert_eq!(
            endorsement::read(&dbs, std::slice::from_ref(&share.issue_id))
                .await
                .unwrap()[&share.issue_id]
                .0,
            share.share
        );
    }
    apply(&orch, &req, "a", Some(true), None).await.unwrap();
    apply(&orch, &req, "a", None, Some("updated"))
        .await
        .unwrap();
    apply(&orch, &req, "a", Some(false), None).await.unwrap();
    let shares = endorsement::shares_of(&dbs, "t").await.unwrap();
    assert_eq!(shares.len(), 2);
    assert!(shares.iter().all(|s| s.share == Support::share(2)));
    assert!(shares.iter().any(|s| s.issue_id == "b"));
    apply(&orch, &req, "a", Some(false), None).await.unwrap();
    assert!(apply(&orch, &req, "a", None, Some("refused"))
        .await
        .is_err());
    orch.db
        .local
        .execute(
            "UPDATE issue_endorsements SET since=123 WHERE issue_id='a'",
            (),
        )
        .await
        .unwrap();
    apply(&orch, &req, "a", Some(true), Some("again"))
        .await
        .unwrap();
    let stamp = orch
        .db
        .local
        .query_one(
            "SELECT since,ended_at,ended_by,reason FROM issue_endorsements WHERE issue_id='a'",
            (),
            |r| Ok((r.i64(0)?, r.opt_i64(1)?, r.opt_text(2)?, r.text(3)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        stamp,
        (orch.services.clock.now(), None, None, "again".into())
    );
    assert_eq!(
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM issue_endorsements WHERE issue_id='a'",
                (),
                |r| r.i64(0)
            )
            .await
            .unwrap(),
        1
    );
    let events = orch
        .db
        .local
        .query_all(
            "SELECT action,reason FROM issue_endorsement_events WHERE issue_id='a' ORDER BY rowid",
            (),
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        events,
        vec![
            ("endorse".into(), "initial".into()),
            ("reason".into(), "updated".into()),
            ("withdraw".into(), "updated".into()),
            ("endorse".into(), "again".into())
        ]
    );
    orch.db
        .local
        .execute("UPDATE threads SET name='renamed' WHERE id='t'", ())
        .await
        .unwrap();
    assert_eq!(endorsing_thread(&orch, &req).await.unwrap(), "t");
    let endorsers = endorsement::support_for(&dbs, "a").await.unwrap();
    assert_eq!(endorsers[0].thread_uri, "cairn://p/cairn/t/renamed");
    assert_eq!(endorsers[0].share, Support::share(3));
    assert_eq!(active(&orch).await, 3);
}
