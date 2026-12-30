use cairn_core::execution::resolution_cleanups::testing::{
    fixture, fixture_with_done_job, orchestrator, record, schedule, NOW,
};
use cairn_core::execution::resolution_cleanups::{
    clear_calls, clear_issue, defer_issue, issue_enrolment, mark_resources_settled,
    mark_scratch_settled, mark_tail_settled, mark_teardown_settled, note_acquisition,
    note_acquisition_conn, record_issue,
};
use cairn_core::execution::teardown::reconcile_resolved_resources_at;
use cairn_core::execution::teardown::{reconcile_resolved_resources, settle_issue_resources};
use cairn_core::execution::terminal_refs::StopOutcome;
use cairn_core::internal::callback::{
    dispatch_types::DispatchOutput, port::CallbackPort, types::McpCallbackRequest,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::ObservedSafe;
use cairn_core::transitions::Resolution;
use cairn_core_base::storage::{LocalDb, RowExt};
use futures_util::future::BoxFuture;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

type Entry = (String, String, Option<String>, String, Option<i64>);

async fn entries(db: &LocalDb) -> Vec<Entry> {
    db.query_all(
        "SELECT kind,subject_id,run_id,resolution,resolution_generation
         FROM resolution_cleanups ORDER BY kind,subject_id",
        (),
        |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.opt_text(2)?,
                row.text(3)?,
                row.opt_i64(4)?,
            ))
        },
    )
    .await
    .unwrap()
}

fn issue_entry(issue: &str, resolution: &str, generation: i64) -> Entry {
    (
        "issue".into(),
        issue.into(),
        None,
        resolution.into(),
        Some(generation),
    )
}

fn calls_entry(turn: &str, run: &str, resolution: &str) -> Entry {
    (
        "calls".into(),
        turn.into(),
        Some(run.into()),
        resolution.into(),
        None,
    )
}

#[tokio::test]
async fn resolve_records_the_issue_and_reopen_retires_it_but_keeps_its_calls() {
    let db = fixture("cleanups-resolve.db").await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s','open-job','claude','open',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('r','p','open-job','live',1,1);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t','s','open-job','r',1,'running','initial',1,1);",
    )
    .await
    .unwrap();
    cairn_core::issues::crud::resolve(
        &db,
        &cairn_core_base::services::RealClock,
        "open",
        Resolution::Merged,
        "device",
    )
    .await
    .unwrap();
    assert!(entries(&db)
        .await
        .contains(&issue_entry("open", "merged", 0)));
    db.execute(
        "UPDATE turns SET state='cancelled', end_reason='issue_merged' WHERE id='t'",
        (),
    )
    .await
    .unwrap();
    cairn_core::issues::crud::unresolve(&db, &cairn_core_base::services::RealClock, "open")
        .await
        .unwrap();
    assert_eq!(
        entries(&db).await,
        vec![calls_entry("t", "r", "merged")],
        "reopen retires the issue's entry; its cancelled turn's calls are still owed"
    );
}

#[tokio::test]
async fn an_issue_entry_rolls_back_with_its_transaction() {
    let db = fixture("cleanups-rollback.db").await;
    let failed = db
        .write(|conn| {
            Box::pin(async move {
                record_issue(conn, "done", Resolution::Merged).await?;
                Err::<(), _>(cairn_core_base::storage::DbError::internal(
                    "the resolution write failed".to_string(),
                ))
            })
        })
        .await;
    assert!(failed.is_err());
    assert!(entries(&db).await.is_empty());
    record(&db, "open").await;
    assert!(
        entries(&db).await.is_empty(),
        "an issue that does not read resolved is owed nothing"
    );
}

#[tokio::test]
async fn only_a_resolution_cancel_records_a_turn_s_calls() {
    let db = fixture("cleanups-trigger.db").await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s','open-job','claude','open',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('r','p','open-job','live',1,1);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('user','s','open-job','r',1,'running','initial',1,1),
                 ('closed','s','open-job','r',2,'running','initial',1,1),
                 ('runless','s','open-job',NULL,3,'pending','initial',1,1);
         UPDATE turns SET state='cancelled', end_reason='user_stop' WHERE id='user';
         UPDATE turns SET state='cancelled', end_reason='issue_closed' WHERE id IN ('closed','runless');",
    )
    .await
    .unwrap();
    assert_eq!(
        entries(&db).await,
        vec![calls_entry("closed", "r", "closed")]
    );
    clear_calls(&db, "closed").await.unwrap();
    db.execute_script(
        "UPDATE turns SET end_reason='issue_closed', updated_at=5 WHERE id='closed';",
    )
    .await
    .unwrap();
    assert!(
        entries(&db).await.is_empty(),
        "rewriting a turn already cancelled for the same reason records nothing again"
    );
}

#[tokio::test]
async fn settlement_retires_the_entry_only_when_nothing_is_left() {
    let root = tempfile::tempdir().unwrap();
    let db = fixture("cleanups-settle.db").await;
    db.execute(
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
         VALUES('child-run','p','child','live',1,1)",
        (),
    )
    .await
    .unwrap();
    record(&db, "done").await;
    let orch = orchestrator(db, root.path());
    let db = &orch.db.local;
    settle_issue_resources(&orch, db, "done", Resolution::Merged).await;
    assert_eq!(
        entries(db).await,
        vec![issue_entry("done", "merged", 0)],
        "a descendant's agent process is still owed its stop"
    );
    db.execute("UPDATE runs SET status='exited' WHERE id='child-run'", ())
        .await
        .unwrap();
    settle_issue_resources(&orch, db, "done", Resolution::Merged).await;
    assert!(entries(db).await.is_empty());

    record(db, "done").await;
    let earlier = issue_enrolment(db, "done").await.unwrap().unwrap();
    db.execute(
        "UPDATE issues SET resolution_generation=3 WHERE id='done'",
        (),
    )
    .await
    .unwrap();
    record(db, "done").await;
    clear_issue(db, "done", &earlier).await.unwrap();
    assert_eq!(
        entries(db).await,
        vec![issue_entry("done", "merged", 3)],
        "a clear for an earlier enrolment keeps the later one"
    );
}

#[tokio::test]
async fn an_enrolment_written_during_settlement_survives_it() {
    let root = tempfile::tempdir().unwrap();
    let db = fixture("cleanups-interleave.db").await;
    db.execute_script(
        "INSERT INTO execution_outputs(id,terminal_id,job_id,project_id,slug,owner_uri,expiry_basis,capture,created_at,updated_at)
           VALUES('output','gone','done-job','p','watch','cairn://p/p/2/1/builder/terminal/watch/output','resolution','complete',1,1);
         CREATE TRIGGER enrol_mid_settlement AFTER UPDATE ON execution_outputs
         BEGIN
           UPDATE resolution_cleanups SET token='enrolled-during-settlement'
            WHERE kind='issue' AND subject_id='done';
         END;",
    )
    .await
    .unwrap();
    record(&db, "done").await;
    let orch = orchestrator(db, root.path());
    let db = &orch.db.local;
    let first = settle_issue_resources(&orch, db, "done", Resolution::Merged).await;
    assert!(
        !first.iter().any(|resource| resource.outcome
            == cairn_core::issues::status::SettlementOutcome::CleanupPending),
        "nothing is pending, so only the token can keep the entry: {first:?}"
    );
    assert_eq!(
        issue_enrolment(db, "done").await.unwrap().as_deref(),
        Some("enrolled-during-settlement"),
        "the settlement cleared only the enrolment it started from"
    );
    db.execute_script("DROP TRIGGER enrol_mid_settlement;")
        .await
        .unwrap();
    settle_issue_resources(&orch, db, "done", Resolution::Merged).await;
    assert!(
        entries(db).await.is_empty(),
        "the next settlement, starting from that enrolment, retires it"
    );
}

#[tokio::test]
async fn the_sweep_retires_a_calls_entry_once_its_calls_are_answered() {
    let root = tempfile::tempdir().unwrap();
    let db = fixture("cleanups-calls.db").await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s','done-job','claude','closed',1,1);
         INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
           VALUES('r','p','done-job','s','exited',1,1);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('quiet','s','done-job','r',1,'running','initial',1,1),
                 ('open-call','s','done-job','r',2,'running','initial',1,1);",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
         VALUES('call','r','open-call',1,1,'assistant',?1,1)",
        (serde_json::json!({
            "eventType":"assistant", "sessionId":"s", "isError":false,
            "toolUses":[{"id":"read-1","name":"read","input":{"paths":["file:a"]}}]
        })
        .to_string(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE turns SET state='cancelled', end_reason='issue_merged' WHERE run_id='r'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(entries(&db).await.len(), 2);
    let orch = orchestrator(db, root.path());
    reconcile_resolved_resources(&orch).await;
    let db = &orch.db.local;
    assert!(entries(db).await.is_empty());
    assert!(
        cairn_core::internal::orchestrator::lifecycle::unanswered_calls::open_call_names(
            db,
            "r",
            "open-call"
        )
        .await
        .unwrap()
        .is_empty()
    );
}

#[tokio::test]
async fn an_archived_turn_s_open_call_is_answered_before_it_is_packed_and_evicted() {
    use cairn_core_base::archival::pack::{run_pack_pass_at, PackBudget, PackPolicy};
    use cairn_db::storage::history_pack::testing::{archive_for_test, ARCHIVE_NOW};
    let policy = PackPolicy {
        window_secs: 30 * 86_400,
        bytes_per_row: Some(1_000),
    };
    let root = tempfile::tempdir().unwrap();
    let db = fixture("cleanups-archived-calls.db").await;
    db.execute_script(
        r#"INSERT INTO executions(id,recipe_id,status,started_at) VALUES('x','r','complete',1);
         UPDATE jobs SET execution_id='x' WHERE id='done-job';
         UPDATE issues SET completed_at=1 WHERE id='done';
         INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s','done-job','claude','closed',1,1);
         INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
           VALUES('r','p','done-job','s','exited',1,1);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t','s','done-job','r',1,'running','initial',1,1);
         INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
           VALUES('call','r','t',1,1,'assistant',
             '{"eventType":"assistant","isError":false,"toolUses":[{"id":"read-1","name":"read","input":{"paths":["file:a"]}}]}',1);
         UPDATE turns SET state='cancelled', end_reason='issue_merged' WHERE id='t';"#,
    )
    .await
    .unwrap();
    let archived = cairn_core_base::archival::archive_execution(
        &db,
        cairn_core_base::archival::ArchiveTarget {
            execution_id: "x".into(),
            ranges: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(archived.zstd, 1);
    db.execute("UPDATE events SET codec='none' WHERE id='call'", ())
        .await
        .unwrap();
    let orch = orchestrator(db, root.path());
    let db = &orch.db.local;

    reconcile_resolved_resources_at(&orch, NOW).await;
    let (attempts, _, reason) = schedule(db, "calls", "t").await;
    assert_eq!(attempts, 1);
    assert!(reason.unwrap().contains("cannot be read"));
    let held = cairn_core::execution::teardown::release_settled_job_environments(
        &orch,
        db,
        &["done-job".to_string(), "child".to_string()],
        "cairn://p/p/2",
    )
    .await;
    assert_eq!(
        held.len(),
        1,
        "only the unreadable turn's own job: {held:?}"
    );
    assert!(held[0].diagnostic.as_ref().unwrap().contains("unreadable"));
    let early = run_pack_pass_at(db, ARCHIVE_NOW, policy, PackBudget::PRODUCTION).await;
    assert_eq!(early.packed, 0, "{early}");
    assert!(
        early.skipped[0].reason.contains("owed answers"),
        "a pack made now would lack the answer: {early}"
    );

    db.execute("UPDATE events SET codec='zstd_v1' WHERE id='call'", ())
        .await
        .unwrap();
    reconcile_resolved_resources_at(
        &orch,
        NOW + cairn_core::execution::resolution_cleanups::RETRY_CAP_MS,
    )
    .await;
    assert!(entries(db).await.is_empty());
    let answered = db
        .query_all(
            "SELECT json_extract(data,'$.toolUseId') FROM events
             WHERE turn_id='t' AND event_type='tool_result'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(answered, ["read-1"]);

    let packed = run_pack_pass_at(db, ARCHIVE_NOW, policy, PackBudget::PRODUCTION).await;
    assert_eq!(packed.packed, 1, "{packed}");
    let tallies = archive_for_test(db).await;
    let hot = db
        .query_one("SELECT COUNT(*) FROM events WHERE run_id='r'", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    assert_eq!(hot, 0, "the answered execution is evicted: {tallies:?}");
    assert!(
        cairn_core::internal::orchestrator::lifecycle::unanswered_calls::open_call_names(
            db, "r", "t"
        )
        .await
        .unwrap()
        .is_empty(),
        "the pack holds the answer"
    );
}

#[tokio::test]
async fn an_idle_sweep_is_one_read_per_database() {
    let root = tempfile::tempdir().unwrap();
    let orch = orchestrator(fixture("cleanups-idle.db").await, root.path());
    let ((), reads) = orch
        .db
        .local
        .own_reads(reconcile_resolved_resources(&orch))
        .await;
    assert_eq!(reads.statements, 1);
}

struct UnansweredTerminals(Arc<dyn CallbackPort>);

impl CallbackPort for UnansweredTerminals {
    fn dispatch_tool<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, ObservedSafe<DispatchOutput>> {
        self.0.dispatch_tool(orch, request)
    }

    fn replay_approved_callback<'a>(
        &'a self,
        orch: &'a Orchestrator,
        verb: &'a str,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        self.0.replay_approved_callback(orch, verb, request)
    }

    fn read_for_page_owner<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        self.0.read_for_page_owner(orch, request)
    }

    fn write_gated_rows<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        self.0.write_gated_rows(orch, request)
    }

    fn stop_terminal_for_resolution<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Resolution,
    ) -> BoxFuture<'a, Result<StopOutcome, String>> {
        Box::pin(async { Err("no executor answers for the terminal".to_string()) })
    }

    fn finalize_exited_terminal_capture<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(async { Ok(None) })
    }

    fn stop_terminal_by_session<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<StopOutcome, String>> {
        self.0.stop_terminal_by_session(orch, session_id)
    }
}

fn terminal_orchestrator(db: LocalDb, root: &Path) -> Orchestrator {
    let tripwires = cairn_core::surface_testing::tripwires();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.to_path_buf(),
        cairn_core::internal::SurfacePorts {
            callbacks: Arc::new(UnansweredTerminals(tripwires.callbacks.clone())),
            ..tripwires
        },
    )
    .build()
}

#[tokio::test]
async fn the_reconcile_pass_skips_an_issue_under_its_resolution_guard() {
    let root = tempfile::tempdir().unwrap();
    let db = fixture("cleanups-guard.db").await;
    db.execute(
        "INSERT INTO job_terminals(id,job_id,project_id,session_id,command,status,created_at,slug)
         VALUES('terminal','done-job','p','session','sleep 100','running',1,'watch')",
        (),
    )
    .await
    .unwrap();
    record(&db, "done").await;
    let orch = terminal_orchestrator(db, root.path());
    let db = &orch.db.local;
    let guard = cairn_core::issues::crud::lock_resolution(db, "done").await;
    reconcile_resolved_resources_at(&orch, NOW).await;
    assert_eq!(schedule(db, "issue", "done").await, (0, None, None));
    assert_eq!(
        db.query_opt_text(
            "SELECT exit_reason FROM job_terminals WHERE id='terminal'",
            ()
        )
        .await
        .unwrap(),
        None,
        "no resource step ran"
    );
    drop(guard);
    reconcile_resolved_resources_at(&orch, NOW).await;
    assert_eq!(
        schedule(db, "issue", "done").await.0,
        1,
        "once the guard is free, the pass settles it"
    );
}

#[tokio::test]
async fn an_entry_clears_only_when_tail_teardown_and_resources_are_settled() {
    let db = fixture("cleanups-marks.db").await;
    for missing in MARKS {
        db.write(|conn| {
            Box::pin(async move { record_issue(conn, "done", Resolution::Merged).await })
        })
        .await
        .unwrap();
        let token = issue_enrolment(&db, "done").await.unwrap().unwrap();
        let mut cleared = false;
        for mark in MARKS {
            if mark != missing {
                cleared |= settle_mark(&db, mark, &token).await;
            }
        }
        assert!(!cleared, "{missing} is still owed");
        assert_eq!(entries(&db).await, vec![issue_entry("done", "merged", 0)]);
        assert!(
            settle_mark(&db, missing, &token).await,
            "{missing} was the last"
        );
        assert!(entries(&db).await.is_empty());
    }

    db.write(|conn| Box::pin(async move { record_issue(conn, "done", Resolution::Merged).await }))
        .await
        .unwrap();
    let earlier = issue_enrolment(&db, "done").await.unwrap().unwrap();
    assert_eq!(note_acquisition(&db, "child").await.unwrap(), 1);
    for mark in ["tail", "teardown", "scratch"] {
        settle_mark(&db, mark, &earlier).await;
    }
    assert!(
        !settle_mark(&db, "resources", &earlier).await,
        "the acquisition's newer enrolment is not marked by the earlier token"
    );
    let current = issue_enrolment(&db, "done").await.unwrap().unwrap();
    assert!(settle_mark(&db, "resources", &current).await);
}

const MARKS: [&str; 4] = ["resources", "tail", "teardown", "scratch"];

async fn settle_mark(db: &LocalDb, mark: &str, token: &str) -> bool {
    match mark {
        "resources" => mark_resources_settled(db, "done", token).await,
        "tail" => mark_tail_settled(db, "done", 0).await,
        "teardown" => mark_teardown_settled(db, "done", 0).await,
        _ => mark_scratch_settled(db, "done", 0).await,
    }
    .unwrap()
}

async fn enrol_resolution(db: &LocalDb, issue: &'static str) {
    db.write(|conn| Box::pin(async move { record_issue(conn, issue, Resolution::Merged).await }))
        .await
        .unwrap();
}

fn teardown_of(issue: &str, generation: i64) -> cairn_core::execution::teardown::TeardownScope {
    cairn_core::execution::teardown::TeardownScope::Issue {
        issue_id: issue.to_string(),
        generation,
    }
}

// WHY: test processes in one run share a scratch root, and other tests tear down `done-job`.
fn unique_done_job() -> String {
    format!("done-job-{}", uuid::Uuid::new_v4())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_or_unowed_teardown_does_nothing() {
    let root = tempfile::tempdir().unwrap();
    let done_job = unique_done_job();
    let db = fixture_with_done_job("cleanups-stale-teardown.db", &done_job).await;
    enrol_resolution(&db, "done").await;
    db.execute(
        "UPDATE issues SET resolution_generation = 1 WHERE id = 'done'",
        (),
    )
    .await
    .unwrap();
    enrol_resolution(&db, "done").await;
    let orch = orchestrator(db, root.path());
    let db = orch.db.local.clone();
    let residence = cairn_core::scratch::ensure_job_scratch_dir(&done_job, None);
    cairn_core::execution::teardown::cleanup_issue_jobs(
        &orch,
        teardown_of("done", 0),
        cairn_core::execution::teardown::TeardownReason::Discarded,
    )
    .await
    .unwrap();
    let entry = cairn_core::execution::resolution_cleanups::issue_entry(&db, "done")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.generation, 1);
    assert_eq!(
        entry.teardown_settled_at_ms, None,
        "generation 0's teardown did not run for generation 1"
    );
    assert!(residence.exists());

    db.execute("DELETE FROM resolution_cleanups", ())
        .await
        .unwrap();
    cairn_core::execution::teardown::cleanup_issue_jobs(
        &orch,
        teardown_of("done", 1),
        cairn_core::execution::teardown::TeardownReason::Discarded,
    )
    .await
    .unwrap();
    assert!(residence.exists(), "no entry owes a teardown, so none ran");
    cairn_core::scratch::remove_job_scratch_dir(&done_job);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scratch_left_by_a_teardown_is_removed_once_resources_settle() {
    let root = tempfile::tempdir().unwrap();
    let done_job = unique_done_job();
    let db = fixture_with_done_job("cleanups-scratch-owed.db", &done_job).await;
    db.execute(
        "INSERT INTO job_terminals(id,job_id,project_id,session_id,command,status,created_at,slug)
         VALUES('terminal',?1,'p','session','sleep 100','running',1,'watch')",
        (done_job.clone(),),
    )
    .await
    .unwrap();
    enrol_resolution(&db, "done").await;
    mark_tail_settled(&db, "done", 0).await.unwrap();
    let orch = terminal_orchestrator(db, root.path());
    let db = orch.db.local.clone();
    let residence = cairn_core::scratch::ensure_job_scratch_dir(&done_job, None);
    cairn_core::execution::teardown::cleanup_issue_jobs(
        &orch,
        teardown_of("done", 0),
        cairn_core::execution::teardown::TeardownReason::Merged,
    )
    .await
    .unwrap();
    let entry = cairn_core::execution::resolution_cleanups::issue_entry(&db, "done")
        .await
        .unwrap()
        .unwrap();
    assert!(entry.teardown_settled_at_ms.is_some());
    assert_eq!(
        entry.scratch_settled_at_ms, None,
        "the scratch is still owed"
    );
    assert!(residence.exists(), "a live terminal keeps the scratch");

    db.execute(
        "UPDATE job_terminals SET status='exited', exited_at=2 WHERE id='terminal'",
        (),
    )
    .await
    .unwrap();
    reconcile_resolved_resources_at(&orch, NOW).await;
    assert!(!residence.exists(), "{}", residence.display());
    assert!(entries(&db).await.is_empty(), "nothing is owed any more");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_waits_for_and_excludes_the_reconcile_pass() {
    let root = tempfile::tempdir().unwrap();
    let db = fixture("cleanups-teardown-guard.db").await;
    db.write(|conn| Box::pin(async move { record_issue(conn, "done", Resolution::Merged).await }))
        .await
        .unwrap();
    let token = issue_enrolment(&db, "done").await.unwrap().unwrap();
    mark_resources_settled(&db, "done", &token).await.unwrap();
    mark_tail_settled(&db, "done", 0).await.unwrap();
    let orch = orchestrator(db, root.path());
    let db = orch.db.local.clone();
    let guard = cairn_core::issues::crud::lock_resolution(&db, "done").await;
    let tearing = orch.clone();
    let teardown = cairn_common::task::spawn(async move {
        cairn_core::execution::teardown::cleanup_issue_jobs(
            &tearing,
            cairn_core::execution::teardown::TeardownScope::Issue {
                issue_id: "done".into(),
                generation: 0,
            },
            cairn_core::execution::teardown::TeardownReason::Merged,
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!teardown.is_finished(), "teardown waits for the guard");
    reconcile_resolved_resources_at(
        &orch,
        NOW + cairn_core::execution::teardown::TEARDOWN_GRACE_MS,
    )
    .await;
    assert_eq!(schedule(&db, "issue", "done").await, (0, None, None));
    drop(guard);
    teardown.await.unwrap().unwrap();
    assert!(
        entries(&db).await.is_empty(),
        "the teardown's mark retired it"
    );
}

async fn settlement_reads(name: &str, jobs: usize) -> usize {
    let root = tempfile::tempdir().unwrap();
    let db = fixture(name).await;
    let mut sql = String::new();
    for job in 0..jobs {
        sql.push_str(&format!(
            "INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
               VALUES('job-{job}','p','done','complete',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('run-{job}','p','job-{job}','exited',1,1);"
        ));
    }
    for batch in 0..20 {
        sql.push_str(&format!(
            "INSERT INTO run_batch_detached(request_id,job_id,run_id,commits,holds_branch,state,reason,created_ms)
               VALUES('batch-{batch}','open-job','run',1,1,'running','detached',1);"
        ));
    }
    db.execute_script(sql).await.unwrap();
    record(&db, "done").await;
    let orch = orchestrator(db, root.path());
    let (resources, reads) = orch
        .db
        .local
        .own_reads(settle_issue_resources(
            &orch,
            &orch.db.local,
            "done",
            Resolution::Merged,
        ))
        .await;
    assert!(
        !resources.iter().any(|resource| resource.outcome
            == cairn_core::issues::status::SettlementOutcome::CleanupPending),
        "{resources:?}"
    );
    reads.statements
}

#[tokio::test]
async fn settling_150_jobs_reads_a_constant_number_of_times() {
    let few = settlement_reads("cleanups-reads-few.db", 3).await;
    let many = settlement_reads("cleanups-reads-many.db", 150).await;
    assert_eq!(few, many, "3 jobs read {few} statements, 150 read {many}");
}

#[tokio::test]
async fn a_deferral_never_touches_a_newer_enrolment() {
    let db = fixture("cleanups-defer-token.db").await;
    record(&db, "done").await;
    let earlier = issue_enrolment(&db, "done").await.unwrap().unwrap();
    record(&db, "done").await;
    assert!(!defer_issue(&db, "done", &earlier, 0, NOW, "stale")
        .await
        .unwrap());
    assert_eq!(schedule(&db, "issue", "done").await, (0, None, None));
}

#[tokio::test]
async fn issue_resource_jobs_seek_their_indexes() {
    let db = fixture("cleanups-resource-jobs.db").await;
    let plan = db
        .query_all(
            format!(
                "EXPLAIN QUERY PLAN {}",
                cairn_core::execution::teardown::ISSUE_RESOURCE_JOBS_SQL
            ),
            ("done".to_string(),),
            |row| row.text(3),
        )
        .await
        .unwrap();
    assert!(
        !plan.iter().any(|step| step.starts_with("SCAN jobs")
            || step.starts_with("SCAN j ")
            || step == "SCAN j"
            || step.starts_with("SCAN source")),
        "{plan:#?}"
    );
    for index in ["idx_jobs_issue_id", "idx_jobs_project_base_branch"] {
        assert!(
            plan.iter().any(|step| step.contains(index)),
            "{index}: {plan:#?}"
        );
    }
    let mut done = cairn_core::execution::teardown::issue_resource_jobs(&db, "done")
        .await
        .unwrap();
    done.sort();
    assert_eq!(
        done,
        ["child", "dependent", "done-job"],
        "its own job, that job's delegated child, and work cut from its branch"
    );
    let mut open = cairn_core::execution::teardown::issue_resource_jobs(&db, "open")
        .await
        .unwrap();
    open.sort();
    assert_eq!(open, ["dependent", "open-job"]);
}

#[tokio::test]
async fn an_acquisition_records_only_a_resolved_owner() {
    let db = fixture("cleanups-acquire.db").await;
    assert_eq!(note_acquisition(&db, "open-job").await.unwrap(), 0);
    assert!(entries(&db).await.is_empty());
    assert_eq!(note_acquisition(&db, "child").await.unwrap(), 1);
    assert_eq!(entries(&db).await, vec![issue_entry("done", "merged", 0)]);
    db.execute("DELETE FROM resolution_cleanups", ())
        .await
        .unwrap();
    assert_eq!(
        note_acquisition(&db, "dependent").await.unwrap(),
        1,
        "work cut from a resolved issue's branch settles under that issue"
    );
    db.execute("DELETE FROM resolution_cleanups", ())
        .await
        .unwrap();
    db.write(|conn| Box::pin(async move { note_acquisition_conn(conn, "child").await }))
        .await
        .unwrap();
    assert_eq!(entries(&db).await, vec![issue_entry("done", "merged", 0)]);
}

#[tokio::test]
async fn the_line_600_owner_query_seeks_issues() {
    let db = fixture("cleanups-plan.db").await;
    let plan = db
        .query_all(
            format!(
                "EXPLAIN QUERY PLAN {}",
                cairn_core::execution::teardown::RESOLVED_RESOURCE_ISSUES_SQL
            ),
            ("child".to_string(),),
            |row| row.text(3),
        )
        .await
        .unwrap();
    assert!(
        !plan
            .iter()
            .any(|step| step.contains("SCAN issues") || step.contains("SCAN i")),
        "{plan:#?}"
    );
}

#[tokio::test]
async fn a_turn_s_recorded_calls_seek_its_own_events() {
    let db = fixture("cleanups-calls-plan.db").await;
    let plan = db
        .query_all(
            format!(
                "EXPLAIN QUERY PLAN {}",
                cairn_core::internal::orchestrator::lifecycle::unanswered_calls::RECORDED_CALLS_SQL
            ),
            ("r".to_string(), "t".to_string()),
            |row| row.text(3),
        )
        .await
        .unwrap();
    assert!(
        plan.iter().any(|step| step.contains("idx_events_turn_id")),
        "{plan:#?}"
    );
}

fn migration_sql(name: &str) -> String {
    let directory = workspace_crates()
        .parent()
        .unwrap()
        .join("turso_migrations");
    let file = std::fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| {
            path.file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.split_once('_'))
                .is_some_and(|(_, rest)| rest == name)
        })
        .unwrap_or_else(|| panic!("no migration named {name}"));
    std::fs::read_to_string(file).unwrap()
}

#[tokio::test]
async fn the_backfill_owes_what_held_evidence_and_cancelled_turns_say() {
    let db = fixture("cleanups-backfill.db").await;
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('term','p',3,'T','closed',1,1),('idle','p',4,'I','merged',1,1);
         INSERT INTO jobs(id,project_id,issue_id,branch,base_branch,status,created_at,updated_at)
           VALUES('term-job','p','term','agent/term','main','complete',1,1),
                 ('idle-job','p','idle','agent/idle','main','complete',1,1);
         INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s','done-job','claude','closed',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('child-run','p','child','live',1,1),('old','p','done-job','exited',1,1),
                 ('idle-run','p','idle-job','exited',1,1);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,end_reason,created_at,updated_at)
           VALUES('cut','s','done-job','old',1,'cancelled','initial','issue_merged',1,1),
                 ('stopped','s','done-job','old',2,'cancelled','initial','user_stop',1,1);
         INSERT INTO job_terminals(id,job_id,project_id,session_id,command,status,created_at,slug)
           VALUES('watch','term-job','p','sess','sleep 100','running',1,'watch');
         DELETE FROM resolution_cleanups;",
    )
    .await
    .unwrap();
    let shared = migration_sql("resolution_cleanups");
    let backfill = shared
        .split_once("\nEND;")
        .expect("the backfill follows the trigger")
        .1;
    db.execute_script(backfill).await.unwrap();
    db.execute_script(
        "CREATE VIEW terminal_outputs AS
           SELECT job_id, expiry_basis, resolved_at, capture FROM execution_outputs;",
    )
    .await
    .unwrap();
    db.execute_script(migration_sql("resolution_cleanups_host_local"))
        .await
        .unwrap();
    assert_eq!(
        entries(&db).await,
        vec![
            calls_entry("cut", "old", "merged"),
            issue_entry("done", "merged", 0),
            issue_entry("term", "closed", 0),
        ],
        "a delegated child's live run owes its source issue, a live terminal its own; \
         an issue holding nothing owes nothing"
    );
}

const SETTLED_TABLES: &[&str] = &[
    "runs",
    "job_terminals",
    "execution_outputs",
    "check_requests",
    "run_batch_detached",
];

enum Noted {
    Here,
    By(&'static str),
    ByAcrossFile(&'static str, &'static str),
    Never(&'static str),
}

struct Site {
    file: &'static str,
    function: &'static str,
    noted: Noted,
}

const SITES: &[Site] = &[
    Site {
        file: "cairn-core/src/execution/checks/requests.rs",
        function: "accept_row",
        noted: Noted::Here,
    },
    Site {
        file: "cairn-core/src/runs/batches/detached.rs",
        function: "insert",
        noted: Noted::Here,
    },
    Site {
        file: "cairn-core/src/runs/batches/detached.rs",
        function: "insert_converted_as",
        noted: Noted::Here,
    },
    Site {
        file: "cairn-mcp/src/terminal.rs",
        function: "insert_terminal_resource",
        noted: Noted::By("spawn_terminal_session"),
    },
    Site {
        file: "cairn-core-base/src/execution_outputs/rolling.rs",
        function: "register_in",
        noted: Noted::ByAcrossFile(
            "cairn-core/src/execution/resolution_cleanups.rs",
            "register_output_capture",
        ),
    },
    Site {
        file: "cairn-core-base/src/execution_outputs.rs",
        function: "attach_in",
        noted: Noted::Never(
            "a capture record is attached to a terminal row in that row's own transaction \
             (insert_terminal_resource, which is noted) or to a row re-adopted after a \
             restart, whose environment is noted when its executor re-advertises it",
        ),
    },
    Site {
        file: "cairn-core/src/execution/jobs/persistence.rs",
        function: "insert_run_conn",
        noted: Noted::Here,
    },
    Site {
        file: "cairn-core/src/execution/jobs/persistence.rs",
        function: "insert_child_job_session_run",
        noted: Noted::Here,
    },
    Site {
        file: "cairn-core/src/execution/jobs/calls.rs",
        function: "insert_restart_run_rows",
        noted: Noted::Here,
    },
    Site {
        file: "cairn-fleet/src/project_services/rows.rs",
        function: "mint_run",
        noted: Noted::ByAcrossFile("cairn-core/src/project_services/mod.rs", "mint_service_run"),
    },
    Site {
        file: "cairn-core/src/execution/jobs/mod.rs",
        function: "hold_start_for_reservation",
        noted: Noted::Never(CRASHED_RUN),
    },
    Site {
        file: "cairn-core/src/execution/jobs/mod.rs",
        function: "mark_job_start_failed",
        noted: Noted::Never(CRASHED_RUN),
    },
    Site {
        file: "cairn-core/src/orchestrator/wakes/provider_limits.rs",
        function: "record_supply_held_start_conn",
        noted: Noted::Never(CRASHED_RUN),
    },
    Site {
        file: "cairn-core/src/execution/primer.rs",
        function: "store_conn",
        noted: Noted::Never(
            "the run is inserted already `exited`: it holds a primer's stored conversation, \
             and no process ever runs under it",
        ),
    },
];

const CRASHED_RUN: &str = "the run is inserted already `crashed`: it records a start that was \
     refused, and no process ever runs under it";

fn workspace_crates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("cairn-core sits in the workspace's crate directory")
        .to_path_buf()
}

fn is_test_path(relative: &Path) -> bool {
    relative.components().any(|component| {
        matches!(
            component.as_os_str().to_str(),
            Some("tests" | "examples" | "benches" | "target")
        )
    }) || relative
        .file_stem()
        .and_then(|stem| stem.to_str())
        .is_some_and(|stem| {
            matches!(stem, "tests" | "testing" | "test_support" | "testsupport")
                || stem.ends_with("_tests")
                || stem.starts_with("test_")
        })
}

fn rust_files(root: &Path, directory: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let relative = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
        if path.is_dir() {
            if !matches!(
                entry.file_name().to_str(),
                Some("target" | "node_modules" | ".git")
            ) {
                rust_files(root, &path, out);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs") && !is_test_path(&relative) {
            out.push(path);
        }
    }
}

fn is_test_attribute(line: &str) -> bool {
    let line = line.trim();
    line == "#[cfg(test)]"
        || line.starts_with("#[cfg(any(test")
        || line.starts_with("#[cfg(all(test")
        || line == "#[test]"
        || line.starts_with("#[tokio::test")
}

#[derive(Default)]
struct Lexer {
    string: Option<Option<usize>>,
    block_comments: usize,
}

impl Lexer {
    fn brace_delta(&mut self, line: &str) -> (i64, bool) {
        let chars = line.chars().collect::<Vec<_>>();
        let mut delta = 0;
        let mut opened = false;
        let mut at = 0;
        while at < chars.len() {
            let c = chars[at];
            let next = chars.get(at + 1).copied();
            if self.block_comments > 0 {
                if c == '*' && next == Some('/') {
                    self.block_comments -= 1;
                    at += 1;
                } else if c == '/' && next == Some('*') {
                    self.block_comments += 1;
                    at += 1;
                }
            } else if let Some(raw) = self.string {
                match raw {
                    None if c == '\\' => at += 1,
                    None if c == '"' => self.string = None,
                    Some(hashes)
                        if c == '"'
                            && chars[at + 1..].iter().take_while(|h| **h == '#').count()
                                >= hashes =>
                    {
                        self.string = None;
                        at += hashes;
                    }
                    _ => {}
                }
            } else if c == '/' && next == Some('/') {
                break;
            } else if c == '/' && next == Some('*') {
                self.block_comments += 1;
                at += 1;
            } else if c == '"' {
                self.string = Some(None);
            } else if c == 'r'
                && (next == Some('"') || next == Some('#'))
                && !chars[..at]
                    .last()
                    .is_some_and(|p| p.is_alphanumeric() || *p == '_')
            {
                let hashes = chars[at + 1..].iter().take_while(|h| **h == '#').count();
                if chars.get(at + 1 + hashes) == Some(&'"') {
                    self.string = Some(Some(hashes));
                    at += 1 + hashes;
                }
            } else if c == '\'' {
                if next == Some('\\') {
                    at += chars[at + 2..]
                        .iter()
                        .position(|q| *q == '\'')
                        .map_or(0, |end| end + 2);
                } else if chars.get(at + 2) == Some(&'\'') {
                    at += 2;
                }
            } else if c == '{' {
                delta += 1;
                opened = true;
            } else if c == '}' {
                delta -= 1;
            }
            at += 1;
        }
        (delta, opened)
    }
}

fn production_lines(source: &str, file: &Path) -> (Vec<String>, Vec<PathBuf>) {
    let mut lines = source.lines().map(str::to_string).collect::<Vec<_>>();
    let mut children = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if !is_test_attribute(&lines[index]) {
            index += 1;
            continue;
        }
        let mut item = index + 1;
        let mut path_attribute = None;
        while item < lines.len() {
            let text = lines[item].trim();
            if let Some(rest) = text.strip_prefix("#[path = \"") {
                path_attribute = rest.split('"').next().map(str::to_string);
            }
            if !text.is_empty() && !text.starts_with("#[") {
                break;
            }
            item += 1;
        }
        if item >= lines.len() {
            break;
        }
        let text = lines[item].trim().to_string();
        let mut end = item;
        if text.ends_with(';') && !text.contains('{') {
            if let Some(name) = text
                .trim_end_matches(';')
                .split_whitespace()
                .skip_while(|word| *word != "mod")
                .nth(1)
            {
                let parent = file.parent().unwrap();
                let stem = file
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .unwrap_or("");
                let directory = if matches!(stem, "mod" | "lib" | "main") {
                    parent.to_path_buf()
                } else {
                    parent.join(stem)
                };
                match &path_attribute {
                    Some(path) => children.push(parent.join(path)),
                    None => {
                        children.push(directory.join(format!("{name}.rs")));
                        children.push(directory.join(name).join("mod.rs"));
                    }
                }
            }
        } else {
            let mut lexer = Lexer::default();
            let mut depth = 0_i64;
            let mut opened = false;
            for (at, line) in lines.iter().enumerate().skip(item) {
                let (delta, opens) = lexer.brace_delta(line);
                opened |= opens;
                depth += delta;
                end = at;
                let braceless_end =
                    !opened && lexer.string.is_none() && line.trim_end().ends_with(';');
                if braceless_end || (opened && depth <= 0) {
                    break;
                }
            }
        }
        for line in &mut lines[index..=end] {
            line.clear();
        }
        index = end + 1;
    }
    (lines, children)
}

#[test]
fn a_gated_item_without_braces_hides_only_itself() {
    let source = "#[cfg(all(test, not(feature = \"x\")))]\n\
        compile_error!(\n    \"a; b\"\n);\n\
        #[cfg(any(test, feature = \"x\"))]\n\
        pub mod fixtures;\n\
        fn production() {}\n";
    let (lines, children) = production_lines(source, Path::new("src/lib.rs"));
    assert!(children.contains(&PathBuf::from("src/fixtures.rs")));
    assert_eq!(lines.concat(), "fn production() {}");
}

#[test]
fn every_settled_resource_insert_notes_its_owner() {
    let root = workspace_crates();
    let mut files = Vec::new();
    rust_files(&root, &root, &mut files);
    assert!(files.len() > 100, "the scan found the workspace's sources");
    let mut sources = Vec::new();
    let mut test_modules = HashSet::new();
    for file in files {
        let Ok(source) = std::fs::read_to_string(&file) else {
            continue;
        };
        let (lines, children) = production_lines(&source, &file);
        test_modules.extend(children);
        sources.push((file, lines));
    }
    let insert =
        regex::Regex::new(r#"(?i)\bINSERT\s+(?:OR\s+\w+\s+)?INTO\s+"?([a-z_]+)"?[\s(]"#).unwrap();
    let function = regex::Regex::new(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)").unwrap();
    let mut used = vec![false; SITES.len()];
    let mut refused = Vec::new();
    let mut noting_by_file = HashMap::new();
    let mut cross_file = Vec::new();
    for (file, lines) in &sources {
        if test_modules.contains(file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let mut current = String::new();
        let mut noting = HashSet::new();
        let mut found = Vec::new();
        for (at, line) in lines.iter().enumerate() {
            if line.trim_start().starts_with("//") {
                continue;
            }
            if let Some(name) = function.captures(line) {
                current = name[1].to_string();
            }
            if line.contains("resolution_cleanups::note")
                || (relative == "cairn-core/src/execution/resolution_cleanups.rs"
                    && line.contains("note_acquisition_conn(conn, capture.job_id())"))
            {
                noting.insert(current.clone());
            }
            let window = lines[at..(at + 3).min(lines.len())].join(" ");
            for capture in insert.captures_iter(&window) {
                let table = capture[1].to_ascii_lowercase();
                if capture.get(0).unwrap().start() < line.len()
                    && SETTLED_TABLES.contains(&table.as_str())
                {
                    found.push((at + 1, current.clone(), table));
                }
            }
        }
        let by_function: HashMap<&str, usize> = SITES
            .iter()
            .enumerate()
            .filter(|(_, site)| site.file == relative)
            .map(|(index, site)| (site.function, index))
            .collect();
        for (line, function, table) in found {
            let Some(&index) = by_function.get(function.as_str()) else {
                refused.push(format!(
                    "{relative}:{line} fn {function} inserts into {table} and is not a listed site"
                ));
                continue;
            };
            used[index] = true;
            let noter = match SITES[index].noted {
                Noted::Here => Some(function.as_str()),
                Noted::By(caller) => Some(caller),
                Noted::ByAcrossFile(file, caller) => {
                    cross_file.push((relative.clone(), line, file, caller));
                    None
                }
                Noted::Never(reason) => {
                    if reason.trim().is_empty() {
                        refused.push(format!(
                            "{relative} fn {function} is exempt without a written reason"
                        ));
                    }
                    None
                }
            };
            if let Some(noter) = noter {
                if !noting.contains(noter) {
                    refused.push(format!(
                        "{relative}:{line} fn {function} inserts into {table}, but fn {noter} \
                         never calls resolution_cleanups::note_*"
                    ));
                }
            }
        }
        noting_by_file.insert(relative, noting);
    }
    for (source, line, file, caller) in cross_file {
        if !noting_by_file
            .get(file)
            .is_some_and(|noting| noting.contains(caller))
        {
            refused.push(format!(
                "{source}:{line} delegates acquisition to {file}::{caller}, which never calls resolution_cleanups::note_*"
            ));
        }
    }
    for (site, used) in SITES.iter().zip(used) {
        if !used {
            refused.push(format!(
                "{} fn {} is listed but inserts into no settled table any more; delete its entry",
                site.file, site.function
            ));
        }
    }
    assert!(
        refused.is_empty(),
        "A production insert into a table settlement reads must note its owner against \
         resolved issues (execution::resolution_cleanups::note_acquisition*), or be listed \
         in SITES with the reason its row can never need it:\n{}",
        refused.join("\n")
    );
}
