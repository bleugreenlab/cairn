use cairn_core::threads::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::lineage::is_dormant_thread_session;

async fn seed(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-issue','p',1,'An ordinary issue','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-thread','p','topic','active','none',1,1);
             INSERT INTO executions(id, issue_id, project_id, recipe_id, status, started_at, seq)
               VALUES ('e-issue','i-issue','p','build','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-issue','e-issue','i-issue','p','running','builder','builder',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-thread','t-thread','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
    db
}

#[tokio::test]
async fn a_thread_job_compacts_and_an_ordinary_issue_job_does_not() {
    let db = seed("thread-capability-by-owner.db").await;

    assert_eq!(
        compaction_capability_for_job_for_test(&db, "j-issue").await,
        ThreadCompaction::Disabled
    );
}

#[tokio::test]
async fn a_thread_that_has_delegated_is_still_thread_owned() {
    let db = seed("thread-owner-after-delegation.db").await;
    db.execute_script(
        "INSERT INTO executions(id, project_id, recipe_id, status, started_at, seq)
               VALUES ('e-delegated','p','delegation','running',1,1);
             UPDATE jobs SET execution_id = 'e-delegated' WHERE id = 'j-thread';",
    )
    .await
    .unwrap();

    assert_eq!(
        compaction_capability_for_job_for_test(&db, "j-thread").await,
        ThreadCompaction::Enabled
    );
    assert!(
        commit_refusal_for_job_for_test(&db, "j-thread")
            .await
            .is_some(),
        "a thread still owns no branch after delegating"
    );
}

#[tokio::test]
async fn a_task_carrying_the_thread_id_is_not_mistaken_for_its_session() {
    let db = seed("thread-session-identity.db").await;
    db.execute_script(
        "INSERT INTO jobs(id, thread_id, parent_job_id, project_id, status, uri_segment,
                              node_name, created_at, updated_at)
               VALUES ('j-task','t-thread','j-thread','p','running','survey-agent','Survey',9,9);",
    )
    .await
    .unwrap();

    let session = db
        .read(|conn| {
            Box::pin(async move {
                cairn_core_base::threads::address::session_job_id_by_home_conn(
                    conn,
                    "prj",
                    &cairn_uri::ThreadHome::top("topic"),
                )
                .await
            })
        })
        .await
        .unwrap();
    assert_eq!(session.as_deref(), Some("j-thread"));
}

#[tokio::test]
async fn a_closed_thread_keeps_a_live_session_but_establishes_no_new_one() {
    let db = seed("thread-closed-session.db").await;
    assert_eq!(
        ensure_thread_session(&db, "t-thread").await.unwrap(),
        "j-thread"
    );

    db.execute("UPDATE threads SET status='closed' WHERE id='t-thread'", ())
        .await
        .unwrap();
    assert_eq!(
        ensure_thread_session(&db, "t-thread").await.unwrap(),
        "j-thread",
        "a turn already running keeps resolving its own session"
    );

    db.execute("UPDATE jobs SET status='complete' WHERE id='j-thread'", ())
        .await
        .unwrap();
    ensure_thread_session(&db, "t-thread")
        .await
        .expect_err("a closed thread establishes nothing");
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE thread_id='t-thread'", ())
            .await
            .unwrap(),
        Some(1),
        "a refused establishment creates no session job"
    );

    db.execute("UPDATE threads SET status='active' WHERE id='t-thread'", ())
        .await
        .unwrap();
    let recreated = ensure_thread_session(&db, "t-thread").await.unwrap();
    assert_ne!(recreated, "j-thread");
    assert_eq!(
        ensure_thread_session(&db, "t-thread").await.unwrap(),
        recreated,
        "and the reopened session is reused like any other"
    );
}

#[tokio::test]
async fn only_a_closed_threads_session_job_is_dormant() {
    let db = seed("thread-recipient-eligibility.db").await;
    db.execute_script(
        "INSERT INTO jobs(id, thread_id, parent_job_id, project_id, status, uri_segment,
                              node_name, created_at, updated_at)
               VALUES ('j-task','t-thread','j-thread','p','running','survey','Survey',9,9);",
    )
    .await
    .unwrap();

    assert!(!is_dormant_thread_session(&db, "j-thread").await);
    assert!(!is_dormant_thread_session(&db, "j-task").await);

    db.execute("UPDATE threads SET status='closed' WHERE id='t-thread'", ())
        .await
        .unwrap();
    assert!(is_dormant_thread_session(&db, "j-thread").await);
    assert!(
        !is_dormant_thread_session(&db, "j-task").await,
        "a task the thread spawned is an ordinary job and keeps its delivery"
    );
    assert!(
        !is_dormant_thread_session(&db, "j-issue").await,
        "an ordinary issue job is untouched"
    );
    assert!(
        !is_dormant_thread_session(&db, "no-such-job").await,
        "an unresolvable job keeps the behaviour every non-thread job has"
    );

    db.execute("UPDATE threads SET status='active' WHERE id='t-thread'", ())
        .await
        .unwrap();
    assert!(!is_dormant_thread_session(&db, "j-thread").await);
}

#[tokio::test]
async fn a_job_that_does_not_resolve_to_a_thread_commits_as_an_ordinary_issue() {
    let db = seed("thread-commit-refusal-unresolvable.db").await;
    assert_eq!(commit_refusal_for_job_for_test(&db, "j-issue").await, None);
    assert_eq!(
        commit_refusal_for_job_for_test(&db, "no-such-job").await,
        None
    );
}
