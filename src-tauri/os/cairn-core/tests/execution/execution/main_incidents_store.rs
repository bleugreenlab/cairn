use cairn_checks::incident_evidence::IncidentLink;
use cairn_checks::incident_sources::*;
use cairn_core::execution::main_incidents_store::{
    compile_incident_owners_sql, drain_pending, filed_compile_observations,
    filed_observation_binds, ingest, open_filed_evidence_sql, open_identity_incident_sql,
    open_test_incidents, pending_status, source_health, IncidentDraft, COVERING_GENERATION_SQL,
    FILED_COMPILE_OBSERVATION_SQL, ISSUE_RESOLUTION_SQL, LEGACY_INFRASTRUCTURE_OWNER_SQL,
    LINKED_ISSUE_KEY_SQL, OPEN_REPAIR_SQL, SOURCE_GRACE_S, SOURCE_STUCK_ATTEMPTS,
};
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt as _};
use cairn_db::turso::params;

mod tests {
    use super::*;

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("incidents.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        (temp, db)
    }

    fn author() -> IssueAuthorship {
        cairn_core_base::issues::authorship::installation_machine_authorship("test-device", 1)
            .unwrap()
    }

    fn draft(fingerprint: &str, event: &str) -> IncidentDraft {
        IncidentDraft {
            fingerprint: fingerprint.into(),
            event_key: event.into(),
            identity: format!("cairn_core::test_{fingerprint}"),
            signature: fingerprint.into(),
            class: "test-failure".into(),
            title: "Main test failure".into(),
            body: format!("immutable snapshot for {fingerprint}/{event}"),
            owner_uri: None,
            existing_issue_uri: None,
            observation_id: Some(format!("observation-{event}")),
            observed_at: None,
        }
    }

    async fn count(db: &LocalDb, table: &str) -> i64 {
        db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn duplicate_event_preserves_snapshot_comment_and_backlog() {
        let (_temp, db) = fixture().await;
        let first = ingest(&db, "p", vec![draft("a", "e")], author(), 2)
            .await
            .unwrap();
        assert!(first[0].created);
        let mut replay = draft("a", "e");
        replay.body = "different redelivery body".into();
        let duplicate = ingest(&db, "p", vec![replay], author(), 3).await.unwrap();
        assert_eq!(duplicate[0].issue_uri, first[0].issue_uri);
        assert!(!duplicate[0].created);
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(count(&db, "executions").await, 0);
        assert_eq!(count(&db, "main_incident_evidence").await, 1);
        let (status, body) = db.query_one(
            "SELECT i.status,e.body FROM issues i JOIN main_incident_evidence e ON e.issue_id=i.id",
            (), |row| Ok((row.text(0)?,row.text(1)?)),
        ).await.unwrap();
        assert_eq!(status, "backlog");
        assert_eq!(body, "immutable snapshot for a/e");
        assert!(db
            .execute("UPDATE main_incident_evidence SET body='changed'", ())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn open_test_incidents_name_only_this_projects_unresolved_test_failures() {
        let (_temp, db) = fixture().await;
        db.execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('q','w','Other','other','/tmp/other',1,1)",
            (),
        )
        .await
        .unwrap();
        let mut lane = draft("lane", "e");
        lane.class = "lane-failure".into();
        let drafts = ["open", "closed", "merged", "done", "stamped"]
            .map(|name| draft(name, "e"))
            .into_iter()
            .chain([lane])
            .collect();
        ingest(&db, "p", drafts, author(), 2).await.unwrap();
        ingest(&db, "q", vec![draft("elsewhere", "e")], author(), 2)
            .await
            .unwrap();
        for (name, set) in [
            ("closed", "status='closed'"),
            ("merged", "status='merged'"),
            ("done", "status='done'"),
            ("stamped", "closed_at=3"),
        ] {
            db.execute(
                format!(
                    "UPDATE issues SET {set} WHERE id=
                     (SELECT issue_id FROM main_incidents WHERE fingerprint=?1)"
                ),
                params![name],
            )
            .await
            .unwrap();
        }
        let open = open_test_incidents(&db, "p").await.unwrap();
        assert_eq!(
            open.keys().collect::<Vec<_>>(),
            ["cairn_core::test_open"],
            "{open:?}"
        );
        let uris = &open["cairn_core::test_open"];
        assert_eq!(uris.len(), 1);
        assert!(uris[0].starts_with("cairn://p/proj/"), "{uris:?}");
    }

    #[tokio::test]
    async fn concurrent_deliveries_create_one_issue_and_one_comment() {
        let (_temp, db) = fixture().await;
        let projects = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = projects.clone();
        db.announcements()
            .set(std::sync::Arc::new(move |projection, project_id| {
                if projection == cairn_db::storage::main_incidents::CHANGED_PROJECTION {
                    captured.lock().unwrap().push(project_id.to_owned());
                }
            }));
        let (a, b) = tokio::join!(
            ingest(&db, "p", vec![draft("a", "e")], author(), 2),
            ingest(&db, "p", vec![draft("a", "e")], author(), 2)
        );
        assert_eq!(a.unwrap()[0].issue_uri, b.unwrap()[0].issue_uri);
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(count(&db, "main_incidents").await, 1);
        assert_eq!(*projects.lock().unwrap(), ["p"]);
        assert_eq!(count(&db, "executions").await, 0);
    }

    #[tokio::test]
    async fn changed_signature_of_an_open_test_attaches_under_its_own_fingerprint() {
        let (_temp, db) = fixture().await;
        let same_test = |fingerprint: &str, event: &str| IncidentDraft {
            identity: "cairn_core::test".into(),
            ..draft(fingerprint, event)
        };
        ingest(
            &db,
            "p",
            vec![same_test("sig-a", "e"), same_test("sig-b", "e")],
            author(),
            2,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "main_incidents").await, 2);
        db.query_one(
            "SELECT content FROM comments WHERE content LIKE '%Signature changed from%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
        db.execute("UPDATE issues SET status='closed',closed_at=3", ())
            .await
            .unwrap();
        let recurrence = ingest(&db, "p", vec![same_test("sig-b", "later")], author(), 4)
            .await
            .unwrap();
        assert!(recurrence[0].created);
        assert_eq!(count(&db, "issues").await, 2);
    }

    #[tokio::test]
    async fn intents_queued_behind_the_budget_for_one_test_file_one_incident() {
        let (_temp, db) = fixture().await;
        ingest(
            &db,
            "p",
            (0..10).map(|n| draft(&format!("other-{n}"), "e")).collect(),
            author(),
            2,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "issues").await, 10);
        let carried = |fingerprint: &str| IncidentDraft {
            identity: "cairn_core::carried".into(),
            ..draft(fingerprint, fingerprint)
        };
        ingest(&db, "p", vec![carried("row-1")], author(), 3)
            .await
            .unwrap();
        ingest(&db, "p", vec![carried("row-2")], author(), 4)
            .await
            .unwrap();
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 2);
        let links = drain_pending(&db, 3603).await.unwrap();
        assert_eq!(links.iter().filter(|link| link.created).count(), 1);
        assert_eq!(count(&db, "issues").await, 11);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
        let owners = db
            .query_all(
                "SELECT DISTINCT issue_uri FROM main_incident_evidence
                 WHERE fingerprint IN ('row-1','row-2')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(owners.len(), 1, "{owners:?}");
    }

    #[tokio::test]
    async fn closed_recurrence_keeps_historical_events_on_the_old_issue() {
        let (_temp, db) = fixture().await;
        let first = ingest(&db, "p", vec![draft("a", "old")], author(), 2)
            .await
            .unwrap();
        db.execute("UPDATE issues SET status='closed',closed_at=3", ())
            .await
            .unwrap();
        let duplicate = ingest(&db, "p", vec![draft("a", "old")], author(), 4)
            .await
            .unwrap();
        assert_eq!(duplicate[0].issue_uri, first[0].issue_uri);
        assert_eq!(count(&db, "issues").await, 1);
        let next = ingest(&db, "p", vec![draft("a", "new")], author(), 5)
            .await
            .unwrap();
        assert_ne!(next[0].issue_uri, first[0].issue_uri);
        assert!(next[0].created);
        let duplicate = ingest(&db, "p", vec![draft("a", "old")], author(), 6)
            .await
            .unwrap();
        assert_eq!(duplicate[0].issue_uri, first[0].issue_uri);
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "main_incidents").await, 2);
        assert_eq!(count(&db, "comments").await, 2);
        let mut delayed = draft("a", "unseen-delayed");
        delayed.observed_at = Some(2);
        let historical = ingest(&db, "p", vec![delayed], author(), 7).await.unwrap();
        assert_eq!(historical[0].issue_uri, first[0].issue_uri);
        assert!(!historical[0].created);
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 3);
    }

    #[tokio::test]
    async fn creation_limit_is_global_and_pending_survives_restart() {
        let (temp, db) = fixture().await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p2','w','Second','second','/tmp/second',1,1);",
        )
        .await
        .unwrap();
        ingest(
            &db,
            "p",
            (0..12).map(|n| draft(&format!("fp-{n:02}"), "e")).collect(),
            author(),
            2,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "issues").await, 10);
        let pending = pending_status(&db, "p").await.unwrap();
        assert_eq!(pending.count, 2);
        drop(db);
        let db = LocalDb::open_migrated_for_test(temp.path().join("incidents.db"))
            .await
            .unwrap();
        let links = ingest(
            &db,
            "p2",
            (0..12).map(|n| draft(&format!("fp-{n:02}"), "e")).collect(),
            author(),
            3,
        )
        .await
        .unwrap();
        assert_eq!(links.iter().filter(|link| link.created).count(), 10);
        assert_eq!(count(&db, "issues").await, 20);
        assert!(links
            .iter()
            .all(|link| link.issue_uri.starts_with("cairn://p/second/")));
        assert_eq!(pending_status(&db, "p2").await.unwrap().count, 2);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 2);
        assert!(drain_pending(&db, 4).await.unwrap().is_empty());
        drain_pending(&db, 3604).await.unwrap();
        assert_eq!(count(&db, "issues").await, 24);
        assert_eq!(pending_status(&db, "p2").await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn filing_failure_rolls_back_issue_allocation_but_retries_durable_intent() {
        let (temp, db) = fixture().await;
        db.execute_batch(
            "CREATE TRIGGER reject_incident_comment BEFORE INSERT ON comments
             BEGIN SELECT RAISE(ABORT,'injected comment failure'); END;",
        )
        .await
        .unwrap();
        assert!(ingest(&db, "p", vec![draft("a", "e")], author(), 2)
            .await
            .is_err());
        assert_eq!(count(&db, "issues").await, 0);
        assert_eq!(count(&db, "comments").await, 0);
        assert_eq!(count(&db, "main_incidents").await, 0);
        let pending = pending_status(&db, "p").await.unwrap();
        assert_eq!(pending.count, 1);
        assert!(pending.last_error.unwrap().contains("injected"));
        assert_eq!(
            db.query_one(
                "SELECT next_issue_number FROM projects WHERE id='p'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            1
        );
        db.execute_batch("DROP TRIGGER reject_incident_comment;")
            .await
            .unwrap();
        drop(db);
        let db = LocalDb::open_migrated_for_test(temp.path().join("incidents.db"))
            .await
            .unwrap();
        let links = drain_pending(&db, 3).await.unwrap();
        assert!(links[0].created);
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn resolved_generation_reuses_open_issue_naming_fingerprint() {
        let (_temp, db) = fixture().await;
        let first = ingest(&db, "p", vec![draft("F", "old")], author(), 2)
            .await
            .unwrap();
        assert_eq!(first[0].issue_uri, "cairn://p/proj/1");
        db.execute_script(
            "UPDATE issues SET status='closed',closed_at=3;
             INSERT INTO issues(id,project_id,number,title,description,status,progress,attention,created_at,updated_at)
             VALUES('human-opened','p',2,'Recurring failure F','Fingerprint: F','backlog','backlog','none',4,4);
             UPDATE projects SET next_issue_number=3 WHERE id='p';",
        )
        .await
        .unwrap();

        let mut recurrence = draft("F", "new");
        recurrence.observed_at = Some(5);
        recurrence.existing_issue_uri = Some("cairn://p/proj/2".into());
        let links = ingest(&db, "p", vec![recurrence], author(), 5)
            .await
            .unwrap();
        assert_eq!(
            links,
            vec![IncidentLink {
                issue_uri: "cairn://p/proj/2".into(),
                created: false,
            }]
        );
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(
            db.query_all(
                "SELECT generation,issue_id FROM main_incidents WHERE fingerprint='F' ORDER BY generation",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap(),
            vec![
                (1, db.query_one("SELECT id FROM issues WHERE number=1", (), |row| row.text(0)).await.unwrap()),
                (2, "human-opened".into()),
            ]
        );

        let followup = ingest(&db, "p", vec![draft("F", "followup")], author(), 6)
            .await
            .unwrap();
        assert_eq!(followup, links);
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 3);
        assert_eq!(
            db.query_all(
                "SELECT event_key,issue_uri,generation FROM main_incident_evidence ORDER BY event_key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap(),
            vec![
                ("followup".into(), "cairn://p/proj/2".into(), 2),
                ("new".into(), "cairn://p/proj/2".into(), 2),
                ("old".into(), "cairn://p/proj/1".into(), 1),
            ]
        );
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn existing_issue_is_same_project_and_fingerprint_wins() {
        let (_temp, db) = fixture().await;
        ingest(
            &db,
            "p",
            vec![draft("a", "first"), draft("b", "first")],
            author(),
            2,
        )
        .await
        .unwrap();
        let mut attachment = draft("c", "attached");
        attachment.existing_issue_uri = Some("cairn://p/proj/1".into());
        let links = ingest(&db, "p", vec![attachment], author(), 3)
            .await
            .unwrap();
        assert_eq!(links[0].issue_uri, "cairn://p/proj/1");
        assert!(!links[0].created);
        let mut same = draft("a", "second");
        same.existing_issue_uri = Some("cairn://p/proj/2".into());
        let links = ingest(&db, "p", vec![same], author(), 4).await.unwrap();
        assert_eq!(links[0].issue_uri, "cairn://p/proj/1");
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 4);
    }
}

mod rate_tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_host_rows_share_one_durable_creation_budget() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("rate.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let drafts = |host: &str| {
            (0..8)
                .map(|n| IncidentDraft {
                    fingerprint: format!("{host}-{n}"),
                    identity: format!("test-{n}"),
                    signature: "sig".into(),
                    class: "failure".into(),
                    title: "Incident".into(),
                    body: "snapshot".into(),
                    owner_uri: None,
                    existing_issue_uri: None,
                    event_key: format!("{host}-event"),
                    observation_id: None,
                    observed_at: None,
                })
                .collect()
        };
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        let (a, b) = tokio::join!(
            ingest(&db, "p", drafts("host-a"), author(), 2),
            ingest(&db, "p", drafts("host-b"), author(), 2)
        );
        a.unwrap();
        b.unwrap();
        let issues = db
            .query_one("SELECT COUNT(*) FROM issues", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(issues, 10);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 6);
        drain_pending(&db, 3).await.unwrap();
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 6);
        drain_pending(&db, 3602).await.unwrap();
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
    }
}

mod boundary_tests {
    use super::*;

    #[tokio::test]
    async fn attachments_bypass_a_full_overflow_page_and_cross_project_hints_do_not_attach() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("boundaries.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1),
                   ('other','w','Other','other','/tmp/other',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('external','other',1,'Existing','backlog','backlog','none',1,1);",
        ).await.unwrap();
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        let draft = |fingerprint: String, event: &str| IncidentDraft {
            fingerprint,
            identity: "test".into(),
            signature: "sig".into(),
            class: "failure".into(),
            title: "Incident".into(),
            body: "snapshot".into(),
            owner_uri: None,
            existing_issue_uri: None,
            event_key: event.into(),
            observation_id: None,
            observed_at: None,
        };
        let mut cross_project = draft("000".into(), "first");
        cross_project.existing_issue_uri = Some("cairn://p/other/1".into());
        let first = ingest(&db, "p", vec![cross_project], author(), 2)
            .await
            .unwrap();
        assert!(first[0].created);
        assert_eq!(first[0].issue_uri, "cairn://p/proj/1");
        ingest(
            &db,
            "p",
            (1..112)
                .map(|n| draft(format!("{n:03}"), "first"))
                .collect(),
            author(),
            3,
        )
        .await
        .unwrap();
        assert!(pending_status(&db, "p").await.unwrap().count > 100);
        let links = ingest(
            &db,
            "p",
            vec![draft("000".into(), "attachment")],
            author(),
            4,
        )
        .await
        .unwrap();
        assert_eq!(
            links,
            vec![IncidentLink {
                issue_uri: "cairn://p/proj/1".into(),
                created: false
            }]
        );
        let comments = db.query_one(
            "SELECT COUNT(*) FROM comments WHERE issue_id=(SELECT id FROM issues WHERE project_id='p' AND number=1)",
            (), |row|row.i64(0),
        ).await.unwrap();
        assert_eq!(comments, 2);
        for sql in [
            "UPDATE main_incident_evidence SET observation_id='changed'",
            "UPDATE main_incident_evidence SET issue_id='external' WHERE filed_at IS NOT NULL",
            "UPDATE main_incident_evidence SET comment_id='changed' WHERE filed_at IS NOT NULL",
            "UPDATE main_incidents SET issue_id='external'",
        ] {
            assert!(db.execute(sql, ()).await.is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn merged_issue_recurrence_does_not_move_old_evidence() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("merged.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let draft = |event: &str| IncidentDraft {
            fingerprint: "fp".into(),
            identity: "test".into(),
            signature: "sig".into(),
            class: "failure".into(),
            title: "Incident".into(),
            body: "saved output".into(),
            owner_uri: None,
            existing_issue_uri: None,
            event_key: event.into(),
            observation_id: Some("already-retained-away".into()),
            observed_at: None,
        };
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        ingest(&db, "p", vec![draft("first")], author(), 2)
            .await
            .unwrap();
        db.execute("UPDATE issues SET status='merged',merged_at=3", ())
            .await
            .unwrap();
        ingest(&db, "p", vec![draft("second")], author(), 4)
            .await
            .unwrap();
        let uris = db
            .query_all(
                "SELECT issue_uri,body FROM main_incident_evidence ORDER BY event_key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(uris[0], ("cairn://p/proj/1".into(), "saved output".into()));
        assert_eq!(uris[1], ("cairn://p/proj/2".into(), "saved output".into()));
    }
}

mod retry_tests {
    use super::*;

    #[tokio::test]
    async fn stale_owner_does_not_starve_later_valid_intents() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("retry.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let draft = |fp: &str, owner_uri| IncidentDraft {
            fingerprint: fp.into(),
            identity: "test".into(),
            signature: "sig".into(),
            class: "failure".into(),
            title: "Incident".into(),
            body: "saved snapshot".into(),
            owner_uri,
            existing_issue_uri: None,
            event_key: "event".into(),
            observation_id: None,
            observed_at: None,
        };
        let author =
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap();
        let result = ingest(
            &db,
            "p",
            vec![
                draft("a-stale", Some("cairn://p/proj/9999".into())),
                draft("b-valid", None),
            ],
            author,
            2,
        )
        .await;
        assert!(result.is_err());
        let issues = db
            .query_one("SELECT COUNT(*) FROM issues", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(issues, 1, "a stale owner must not starve later valid work");
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 1);
        let filed = db.query_one(
            "SELECT COUNT(*) FROM main_incident_evidence WHERE fingerprint='b-valid' AND filed_at IS NOT NULL",
            (),|row|row.i64(0),
        ).await.unwrap();
        assert_eq!(filed, 1);

        let bad = (0..100)
            .map(|n| {
                let mut bad = draft(&format!("bad-{n:03}"), Some("cairn://p/proj/9999".into()));
                bad.existing_issue_uri = Some("cairn://p/proj/9999".into());
                bad
            })
            .collect();
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        assert!(ingest(&db, "p", bad, author(), 3).await.is_err());
        assert!(
            ingest(&db, "p", vec![draft("z-unblocked", None)], author(), 4)
                .await
                .is_err()
        );
        let filed = db.query_one(
            "SELECT COUNT(*) FROM main_incident_evidence WHERE fingerprint='z-unblocked' AND filed_at IS NOT NULL",
            (),|row|row.i64(0),
        ).await.unwrap();
        assert_eq!(filed, 1, "attempt fairness outranks invalid hinted work");
    }
}

mod incident_health_tests {
    use super::*;

    #[tokio::test]
    async fn stuck_incident_delivery_reports_its_retention_hold_until_acknowledged() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("hold.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','Project','proj','/tmp/repo',1,1);
             INSERT INTO check_result_observations
               (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail)
               VALUES('held-red','p','commit','tree','rust-tests','input','env',1,'failed',0,0,1,1,1000,1,'main','raw failure');"
        ).await.unwrap();
        let in_flight = source_health(&db, Some("p"), None, 1 + SOURCE_GRACE_S - 1)
            .await
            .unwrap();
        assert!(!in_flight.backlogged(), "{in_flight}");
        let overdue = source_health(&db, Some("p"), None, 1 + SOURCE_GRACE_S)
            .await
            .unwrap();
        assert_eq!((overdue.pending, overdue.stuck), (1, 0), "{overdue}");
        let own = source_health(
            &db,
            Some("p"),
            Some("observation:held-red"),
            1 + SOURCE_GRACE_S,
        )
        .await
        .unwrap();
        assert!(!own.backlogged(), "{own}");
        for _ in 0..SOURCE_STUCK_ATTEMPTS {
            finish_source(
                &db,
                "p",
                "observation:held-red",
                Some("injected repeated filing failure".into()),
                2,
            )
            .await
            .unwrap();
        }
        db.execute(
            "DELETE FROM check_result_observations WHERE id='held-red'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM check_result_observations", (), |r| r
                .i64(0))
                .await
                .unwrap(),
            1
        );
        let health = source_health(&db, Some("p"), None, 3).await.unwrap();
        assert_eq!(
            (health.pending, health.held_observations, health.stuck),
            (1, 1, 1)
        );
        finish_source(&db, "p", "observation:held-red", None, 4)
            .await
            .unwrap();
        db.execute(
            "DELETE FROM check_result_observations WHERE id='held-red'",
            (),
        )
        .await
        .unwrap();
        let health = source_health(&db, None, None, 5).await.unwrap();
        assert_eq!(
            (health.pending, health.held_observations, health.stuck),
            (0, 0, 0)
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM check_result_observations", (), |r| r
                .i64(0))
                .await
                .unwrap(),
            0
        );
    }
}

mod filed_compile_observation_tests {
    use super::*;

    const URI: &str = "cairn://p/proj/check-observations/";

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("filed.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','Proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('open-a','p',1,'A','active','active','none',1,1),
                   ('open-b','p',2,'B','active','active','none',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at,closed_at)
             VALUES('closed','p',3,'C','closed','active','none',1,1,2);",
        )
        .await
        .unwrap();
        (temp, db)
    }

    fn observation_sql(
        id: &str,
        number: i64,
        handle: Option<&str>,
        commit: &str,
        verdict: &str,
        ran_at: i64,
    ) -> String {
        let handle = handle.map_or("NULL".to_string(), |h| format!("'{h}'"));
        let exit = if verdict == "failed" { 101 } else { 0 };
        format!(
            "INSERT INTO check_result_observations
               (id,project_id,number,public_handle,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                result_schema_version,ran_at,duration_ms,cadence,output_tail,verdict_platform,
                compile_diagnostic_json)
             VALUES('{id}','p',{number},{handle},'{commit}','tree','rust-lint','{id}','env',{exit},
                '{verdict}',1,1,1,1,{ran_at},5,'branch','','linux',
                '{{\"kind\":\"failed\",\"command\":\"cargo check\"}}');"
        )
    }

    fn evidence_sql(event: &str, issue: &str, observation: &str) -> String {
        format!(
            "INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,
                observation_id,author_principal_json,appearance_snapshot_json,created_at,issue_id,
                issue_uri,generation,comment_id,filed_at)
             VALUES('p','compile','{event}','{{}}','','{observation}','{{}}','{{}}',1,'{issue}',
                'cairn://p/proj/1',1,'c',1);"
        )
    }

    async fn filed(db: &LocalDb, ancestry: &[&str]) -> DbResult<Vec<(String, String)>> {
        let ancestry = ancestry.iter().map(|c| c.to_string()).collect::<Vec<_>>();
        Ok(filed_compile_observations(db, "p", &ancestry)
            .await?
            .into_iter()
            .map(|o| (o.issue_id, o.id))
            .collect())
    }

    #[tokio::test]
    async fn evidence_resolves_every_address_form_the_join_did() {
        let (_temp, db) = fixture().await;
        let mut script = [
            observation_sql("raw", 1, None, "c1", "failed", 100),
            observation_sql("numbered", 7, None, "c1", "failed", 200),
            observation_sql("handled", 0, Some("h-1"), "c1", "failed", 300),
            observation_sql("bare", -1, None, "c1", "failed", 400),
            observation_sql("numbered-handle", 11, Some("h-2"), "c1", "failed", 500),
            observation_sql("off-chain", 8, None, "c9", "failed", 600),
            observation_sql("passed", 9, None, "c1", "passed", 700),
        ]
        .concat();
        for (event, issue, observation) in [
            ("e1", "open-a", "raw".to_string()),
            ("e2", "open-a", format!("{URI}7")),
            ("e3", "open-a", format!("{URI}h-1")),
            ("e4", "open-a", format!("{URI}bare")),
            ("e5", "open-a", format!("{URI}h-2")),
            ("e6", "open-a", format!("{URI}07")),
            ("e7", "open-a", format!("{URI}8")),
            ("e8", "open-a", format!("{URI}9")),
            (
                "e9",
                "open-a",
                "cairn://p/other/check-observations/7".to_string(),
            ),
            ("e10", "open-b", format!("{URI}7")),
            ("e11", "open-a", format!("{URI}7")),
            ("e12", "open-b", "numbered".to_string()),
            ("e13", "closed", format!("{URI}11")),
        ] {
            script.push_str(&evidence_sql(event, issue, &observation));
        }
        db.execute_script(&script).await.unwrap();

        assert_eq!(
            filed(&db, &["c1", "c2"]).await.unwrap(),
            [
                ("open-a", "bare"),
                ("open-a", "handled"),
                ("open-a", "numbered"),
                ("open-b", "numbered"),
                ("open-a", "raw"),
            ]
            .map(|(i, o)| (i.to_string(), o.to_string()))
        );
        assert!(filed(&db, &[]).await.unwrap().is_empty());
        assert_eq!(
            filed(&db, &["c9"]).await.unwrap(),
            [("open-a".to_string(), "off-chain".to_string())]
        );
    }

    #[tokio::test]
    async fn resolved_incidents_hold_no_filed_evidence() {
        let (_temp, db) = fixture().await;
        db.execute_script(
            [
                observation_sql("raw", 1, None, "c1", "failed", 100),
                evidence_sql("e1", "closed", "raw"),
                evidence_sql("e2", "closed", &format!("{URI}1")),
            ]
            .concat(),
        )
        .await
        .unwrap();
        assert!(filed(&db, &["c1"]).await.unwrap().is_empty());
        let open = db
            .query_all(open_filed_evidence_sql(), params!["p"], |row| row.text(0))
            .await
            .unwrap();
        assert!(open.is_empty());
    }

    #[tokio::test]
    async fn more_than_the_advisory_bound_is_an_error() {
        let (_temp, db) = fixture().await;
        let mut script = String::new();
        for n in 1..=256 {
            script.push_str(&observation_sql(
                &format!("o{n}"),
                n,
                None,
                "c1",
                "failed",
                n,
            ));
            script.push_str(&evidence_sql(&format!("e{n}"), "open-a", &format!("o{n}")));
        }
        db.execute_script(&script).await.unwrap();
        assert_eq!(filed(&db, &["c1"]).await.unwrap().len(), 256);
        db.execute_script(evidence_sql("extra", "open-b", "o1"))
            .await
            .unwrap();
        let error = filed(&db, &["c1"]).await.unwrap_err();
        assert!(error.to_string().contains("advisory bound"), "{error}");
    }

    #[tokio::test]
    async fn every_issue_lookup_seeks_its_id() {
        use cairn_db::turso::Value;
        let (_temp, db) = fixture().await;
        let text = |v: &str| Value::Text(v.into());
        let reads: [(&str, String, Vec<Value>); 8] = [
            (
                "covering generation",
                COVERING_GENERATION_SQL.into(),
                vec![text("p"), text("fp"), Value::Integer(1)],
            ),
            (
                "identity owner",
                open_identity_incident_sql(),
                vec![text("p"), text("test-failure"), text("cairn_core::t")],
            ),
            (
                "open repair",
                OPEN_REPAIR_SQL.into(),
                vec![
                    text("p"),
                    text("o"),
                    text("cairn://p/proj/check-observations/o"),
                ],
            ),
            ("filed evidence", open_filed_evidence_sql(), vec![text("p")]),
            (
                "compile owners",
                compile_incident_owners_sql(),
                vec![text("p"), text("open-a")],
            ),
            (
                "linked issue key",
                LINKED_ISSUE_KEY_SQL.into(),
                vec![text("open-a"), text("p")],
            ),
            (
                "legacy infrastructure owner",
                LEGACY_INFRASTRUCTURE_OWNER_SQL.into(),
                vec![text("p"), text("lane")],
            ),
            (
                "issue resolution",
                ISSUE_RESOLUTION_SQL.into(),
                vec![text("open-a"), text("p")],
            ),
        ];
        for (name, sql, binds) in reads {
            let plan = db
                .query_all(format!("EXPLAIN QUERY PLAN {sql}"), binds, |row| {
                    row.text(3)
                })
                .await
                .unwrap();
            assert!(
                plan.iter()
                    .any(|line| line.contains("sqlite_autoindex_issues_1 (id=?)")),
                "{name}: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.contains("idx_issues_project")),
                "{name}: {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn every_observation_lookup_seeks_a_unique_index() {
        let (_temp, db) = fixture().await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {FILED_COMPILE_OBSERVATION_SQL}"),
                filed_observation_binds("p", "proj", &format!("{URI}7")),
                |row| row.text(3),
            )
            .await
            .unwrap();
        let lookups = plan
            .iter()
            .filter(|line| line.contains("check_result_observations"))
            .collect::<Vec<_>>();
        assert_eq!(lookups.len(), 4, "{plan:#?}");
        for line in lookups {
            assert!(
                line.starts_with("SEARCH")
                    && ["(id=?", "number=?", "public_handle=?"]
                        .iter()
                        .any(|seek| line.contains(seek)),
                "{plan:#?}"
            );
        }
    }
}
