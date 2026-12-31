use std::collections::{BTreeMap, BTreeSet};

use tempfile::{tempdir, TempDir};

use super::*;

const NOW: i64 = 1_800_000_000;
const HOUR: i64 = 3_600;

const UNBOUNDED: EvictorBudget = EvictorBudget {
    pass_time: Duration::from_secs(600),
    pass_rows: usize::MAX,
    fold_at_log_bytes: u64::MAX,
    fold_work_target: None,
    folds_per_pass: 0,
    slow_write: Duration::MAX,
};

#[test]
fn the_evictor_runs_unless_the_operator_turns_it_off() {
    for on in [None, Some("typo")] {
        assert!(evictor_enabled(on), "{on:?}");
    }
    for off in ["off", "OFF", " off ", "0", "false", "no"] {
        assert!(!evictor_enabled(Some(off)), "{off:?}");
    }
}

async fn run(db: &LocalDb, budget: EvictorBudget, rules: &[Eviction]) -> PassReport {
    run_rules(db, NOW, budget, &mut EvictorState::default(), rules).await
}

async fn private_db() -> (TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("retention.db"))
        .await
        .unwrap();
    (temp, db)
}

async fn all_tables() -> BTreeSet<String> {
    let (_private_temp, private) = private_db().await;
    table_names(&private).await.unwrap().into_iter().collect()
}

#[tokio::test]
async fn every_table_has_a_retention_rule() {
    let tables = all_tables().await;
    assert_eq!(
        audit(&tables),
        RetentionAudit::default(),
        "every table needs exactly one rule in TABLE_RETENTION \
         (storage/retention.rs), and every rule must name a real table"
    );
}

#[tokio::test]
async fn a_table_without_a_rule_fails_the_audit() {
    let (_temp, db) = private_db().await;
    db.execute_script("CREATE TABLE injected_without_a_rule (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    assert_eq!(
        audit_tables(&db).await.unwrap().unruled,
        vec!["injected_without_a_rule"]
    );
}

async fn query_plan(db: &LocalDb, sql: &str, binds: usize) -> Vec<String> {
    let sql = format!("EXPLAIN QUERY PLAN {sql}");
    db.read(move |conn| {
        Box::pin(async move {
            let bound = vec![Value::Integer(1); binds];
            let mut rows = conn.query(&sql, bound).await?;
            let mut plan = Vec::new();
            while let Some(row) = rows.next().await? {
                plan.push(row.text(3)?);
            }
            Ok(plan)
        })
    })
    .await
    .unwrap()
}

async fn assert_seeks(db: &LocalDb, sql: &str, binds: usize, using: &str) {
    let plan = query_plan(db, sql, binds).await;
    assert!(
        plan.iter().any(|line| line.contains(using)),
        "expected `{using}` in the plan of {sql}: {plan:#?}"
    );
    assert!(
        !plan.iter().any(|line| line.starts_with("SCAN")),
        "{sql} scans: {plan:#?}"
    );
}

#[tokio::test]
async fn managed_cas_retention_keeps_live_and_legacy_bytes_across_pages() {
    let (_temp, db) = private_db().await;
    db.execute(crate::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
    let cutoff = NOW - INLINE_CONTENT_RECOVERY_AGE_S;
    let oldest = cutoff - 2;
    db.execute(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < ?1)
         INSERT INTO cas_cache(hash, content, fetched_at, managed)
         SELECT printf('live-%04d', n), x'01', ?2, 1 FROM seq",
        (PAGE_ROWS as i64, oldest),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO attachments(project_id, scope, scope_key, ordinal, content_hash,
                                 kind, file_name, created_at, retired_at)
         SELECT 'project', 'project', '', rowid, hash, 'file', 'file', 1, 1 FROM cas_cache",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO cas_cache (hash, content, fetched_at, managed) VALUES
           ('a-first-orphan', x'01', ?1, 1),
           ('z-same-age-orphan', x'01', ?1, 1),
           ('later-old-orphan', x'01', ?2, 1),
           ('at-boundary', x'01', ?3, 1),
           ('new', x'01', ?3 + 1, 1),
           ('legacy-only', x'01', ?2, 1),
           ('exact-alias', x'01', ?2, 1),
           ('shared', x'01', ?2, 1)",
        (oldest, cutoff - 1, cutoff),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO cas_cache (hash, content, fetched_at) VALUES ('historical-hash', x'01', ?1)",
        (oldest,),
    )
    .await
    .unwrap();
    db.exclusive(|conn| {
        Box::pin(async move {
            crate::storage::content_store::put_inline_content(conn, "historical-hash", b"\x01")
                .await
        })
    })
    .await
    .unwrap();
    db.execute(
        "INSERT INTO image_refs(project_id, issue_number, ordinal, content_hash, created_at) VALUES
           ('project', 7, 1, 'legacy-only', 1),
           ('project', 7, 2, 'exact-alias', 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO attachments(project_id, scope, scope_key, issue_number, ordinal, content_hash,
                                 kind, file_name, created_at, removed_at) VALUES
           ('project', 'issue', '7', 7, 1, 'different-hash', 'image', 'image', 1, 2),
           ('project', 'issue', '7', 7, 2, 'exact-alias', 'image', 'image', 1, 2),
           ('project', 'issue', '7', 7, 3, 'shared', 'image', 'image', 1, 2),
           ('project', 'issue', '7', 7, 4, 'shared', 'image', 'image', 1, NULL)",
        (),
    )
    .await
    .unwrap();

    let rules = [Eviction::OrphanedInlineContent];
    let budget = EvictorBudget {
        pass_rows: 1,
        ..UNBOUNDED
    };
    let mut state = EvictorState::default();
    let report = run_rules(&db, NOW, budget, &mut state, &rules).await;
    assert_eq!(report.end, PassEnd::RowBudget);
    assert_eq!(report.rules[0].error, None);
    assert!(!report.rules[0].finished);
    assert_eq!(report.rules[0].select_ms.len(), 1);
    assert_eq!(report.rows(), 1);
    assert_eq!(
        state.inline_content,
        Some((oldest, format!("live-{:04}", PAGE_ROWS - 1)))
    );

    let report = run_rules(&db, NOW, UNBOUNDED, &mut state, &rules).await;
    let rule = &report.rules[0];
    assert_eq!(rule.error, None);
    assert!(rule.finished);
    assert_eq!(rule.select_ms.len(), 1);
    assert!(state.inline_content.is_none());
    assert_eq!(rule.rows, 3);
    assert_eq!(rule.max_page_rows, 3);

    let remaining = db
        .query_all(
            "SELECT hash FROM cas_cache WHERE hash NOT LIKE 'live-%' ORDER BY hash",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        remaining,
        [
            "at-boundary",
            "historical-hash",
            "legacy-only",
            "new",
            "shared"
        ]
    );
    assert_eq!(
        db.query_opt(
            "SELECT managed FROM cas_cache WHERE hash = 'historical-hash'",
            (),
            |row| { row.i64(0) }
        )
        .await
        .unwrap(),
        Some(0)
    );
    assert_eq!(
        db.get_content("historical-hash").await.unwrap(),
        Some(vec![1])
    );

    for (sql, binds) in [
        (INLINE_CONTENT_FIRST, 2),
        (INLINE_CONTENT_SAME_AGE, 3),
        (INLINE_CONTENT_LATER, 3),
    ] {
        let plan = query_plan(&db, sql, binds).await;
        assert!(
            plan.iter()
                .any(|line| line.starts_with("SEARCH")
                    && line.contains("idx_cas_cache_fetched_hash")),
            "{sql}: {plan:?}"
        );
        assert!(
            !plan
                .iter()
                .any(|line| line.starts_with("SCAN") || line.contains("SORTER")),
            "{sql}: {plan:?}"
        );
    }
}

#[tokio::test]
async fn managed_cas_sweep_rechecks_keys_after_a_same_hash_write() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    let (_temp, db) = private_db().await;
    let db = Arc::new(db);
    db.execute(crate::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
    let cutoff = NOW - INLINE_CONTENT_RECOVERY_AGE_S;
    db.execute(
        "INSERT INTO cas_cache(hash, content, fetched_at, managed) VALUES
            ('same-hash', x'01', ?1, 1), ('freshened', x'01', ?1, 1), ('unmanaged', x'01', ?1, 1)",
        (cutoff - 1,),
    )
    .await
    .unwrap();
    let selected = Arc::new(Barrier::new(2));
    let committed = Arc::new(Barrier::new(2));
    let sweep = {
        let (db, selected, committed) = (db.clone(), selected.clone(), committed.clone());
        tokio::spawn(async move {
            let selection = select_inline_content(&db, cutoff, None).await;
            selected.wait().await;
            committed.wait().await;
            let (hashes, _, _) = selection.unwrap();
            assert_eq!(hashes, ["freshened", "same-hash", "unmanaged"]);
            sweep_inline_content(&db, cutoff, hashes).await.unwrap()
        })
    };
    selected.wait().await;
    db.exclusive(|conn| {
        Box::pin(async move {
            crate::storage::content_store::put_inline_content(conn, "same-hash", b"\x01").await?;
            conn.execute(
                "INSERT INTO attachments(project_id, scope, scope_key, ordinal, content_hash,
                                         kind, file_name, created_at)
                 VALUES ('project', 'project', '', 1, 'same-hash', 'file', 'file', 1)",
                (),
            )
            .await?;
            conn.execute(
                "UPDATE cas_cache SET fetched_at = ?1 WHERE hash = 'freshened'",
                (cutoff,),
            )
            .await?;
            conn.execute(
                "UPDATE cas_cache SET managed = 0 WHERE hash = 'unmanaged'",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    committed.wait().await;
    assert_eq!(sweep.await.unwrap(), 0);
    assert_eq!(db.get_content("same-hash").await.unwrap(), Some(vec![1]));
}

#[tokio::test]
async fn every_selection_and_delete_seeks() {
    let (_temp, db) = private_db().await;
    const ROWID: &str = "USING INTEGER PRIMARY KEY";
    for walk in [
        OUTBOX_WALK,
        SEARCH_OUTBOX_WALK,
        STREAM_WALK,
        CODEMAP_WALK,
        REGENERATION_WALK,
    ] {
        assert_seeks(&db, walk, 2, ROWID).await;
    }
    assert_seeks(
        &db,
        STREAM_CHUNKS,
        2,
        "idx_message_stream_chunks_stream_kind_index",
    )
    .await;
    assert_seeks(
        &db,
        CODEMAP_NEWEST,
        1,
        "idx_codemap_cache_project_computed_at",
    )
    .await;
    assert_seeks(&db, &live_branch_sql(), 2, "idx_jobs_project_branch").await;
    assert_seeks(&db, ARC_CHAINS, 2, "idx_artifacts_output_job_version").await;
    assert_seeks(&db, ARC_SUPERSEDED, 4, "idx_artifacts_output_job_version").await;
    assert_seeks(&db, ARC_PINNED, 1, "idx_job_artifact_inputs_producer").await;
    assert_seeks(
        &db,
        RESOLVED_NOTIFICATION_WALK,
        2,
        "idx_operator_notifications_prunable",
    )
    .await;
    assert_seeks(&db, METRIC_READING_WALK, 2, "idx_metric_readings_at").await;
    assert_seeks(
        &db,
        METRIC_ALERT_EVENT_WALK,
        2,
        "idx_metric_alert_events_recorded",
    )
    .await;
    assert_seeks(
        &db,
        OBJECT_GRANT_EVENT_WALK,
        2,
        "idx_object_grant_events_occurred",
    )
    .await;
    let plan = query_plan(&db, OBJECT_GRANT_EVENT_WALK, 2).await;
    assert!(
        !plan.iter().any(|line| crate::storage::plan_has_sort(line)),
        "{plan:#?}"
    );
    assert_seeks(&db, SEARCH_READ_WALK, 2, "idx_search_reads_created").await;
    assert_seeks(&db, SEARCH_RESULT_ROWS, 2, "search_results").await;
    let plan = query_plan(&db, SEARCH_READ_WALK, 2).await;
    assert!(
        !plan.iter().any(|line| crate::storage::plan_has_sort(line)),
        "{plan:#?}"
    );
    assert_seeks(
        &db,
        FILING_LOOKUP_WALK,
        2,
        "idx_issue_filing_lookups_replied",
    )
    .await;
    let plan = query_plan(&db, FILING_LOOKUP_WALK, 2).await;
    assert!(
        !plan.iter().any(|line| crate::storage::plan_has_sort(line)),
        "{plan:#?}"
    );
    for (walk, index) in [
        (
            TENET_LAUNCH_LOOKUP_WALK,
            "idx_tenet_launch_lookups_looked_up",
        ),
        (
            SKILL_LAUNCH_LOOKUP_WALK,
            "idx_skill_launch_lookups_looked_up",
        ),
    ] {
        assert_seeks(&db, walk, 2, index).await;
        let plan = query_plan(&db, walk, 2).await;
        assert!(
            !plan.iter().any(|line| crate::storage::plan_has_sort(line)),
            "{plan:#?}"
        );
    }
    for walk in [SETTLED_WAIT_WALK, UNSTAMPED_WAIT_WALK] {
        assert_seeks(&db, walk, 3, "idx_agent_waits_settled").await;
        let plan = query_plan(&db, walk, 3).await;
        assert!(
            !plan.iter().any(|line| crate::storage::plan_has_sort(line)),
            "{walk} sorts: {plan:#?}"
        );
    }
    let plan = query_plan(&db, HELD_TRANSFERRED_WAITS, 1).await;
    assert!(
        plan.iter().any(|line| line
            == "SCAN permission_requests AS p USING COVERING INDEX \
                idx_permission_requests_pending_tool_use"),
        "{plan:#?}"
    );
    assert!(
        plan.iter().any(|line| line.starts_with("SEARCH w USING ")),
        "{plan:#?}"
    );
    assert_eq!(
        plan.iter().filter(|line| line.starts_with("SCAN")).count(),
        1,
        "{plan:#?}"
    );
    for (walk, binds) in [
        (QUEUE_NEXT_INCARNATION, 1),
        (QUEUE_SETTLED_ENTRIES, 4),
        (QUEUE_INCARNATION_ROW, 1),
    ] {
        assert_seeks(&db, walk, binds, "idx_execution_queue_live").await;
    }
    assert_seeks(&db, QUEUE_SETTLED_ENTRIES, 4, "(entry_id=? AND sequence>?)").await;
    assert_seeks(&db, QUEUE_ENTRY_ROWS, 2, "(entry_id=?)").await;
    assert_seeks(&db, QUEUE_MARKER_WALK, 2, ROWID).await;
    assert_seeks(
        &db,
        WATCHDOG_WALK,
        3,
        "USING COVERING INDEX idx_codex_watchdog_lifecycle_retention",
    )
    .await;
    let plan = query_plan(&db, WATCHDOG_WALK, 3).await;
    assert!(
        !plan.iter().any(|line| crate::storage::plan_has_sort(line)),
        "{plan:#?}"
    );
    for walk in [AD_HOC_RESOURCE_WALK, AD_HOC_DURATION_WALK] {
        assert_seeks(&db, walk, 5, "USING INDEX").await;
    }
    for walk in [RUN_QUEUE_WALK, RESOLUTION_CLEANUP_WALK, PIN_MOVE_WALK] {
        assert_seeks(&db, walk, 3, ROWID).await;
    }
    assert_seeks(&db, &check_passes::backlog_walk_sql(), 3, ROWID).await;
    for walk in [CHECK_REQUEST_WALK, WRITE_WAVE_WALK] {
        assert_seeks(&db, walk, 2, ROWID).await;
    }
    assert_seeks(&db, WRITE_JOB_PENDING_WAVE, 1, "(job_id=?)").await;
    assert_seeks(&db, WRITE_WAVE_PENDING_BEFORE, 2, "(job_id=?)").await;
    for table in [
        "codex_watchdog_lifecycle",
        "effect_outbox",
        "search_outbox",
        "message_streams",
        "message_stream_chunks",
        "codemap_cache",
        "artifacts",
        "agent_waits",
        "branch_regenerations",
        "execution_queue",
        "execution_queue_closed_incarnations",
        "command_resource_profiles",
        "command_duration_profiles",
        "run_queue",
        "resolution_cleanups",
        "inference_pin_moves",
        "check_test_results",
        "check_requests",
        "write_check_waves",
    ] {
        let delete = format!("DELETE FROM {table} WHERE rowid IN ({})", placeholders(3));
        assert_seeks(&db, &delete, 3, ROWID).await;
    }
    for statement in [ARC_UNLINK, ARC_DANGLING] {
        assert_seeks(
            &db,
            &format!("{statement} (?1, ?2)"),
            2,
            "idx_artifacts_parent_version",
        )
        .await;
    }
}

async fn seed_owners(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
         INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','w','P','prj','/tmp/p',1,1);
         INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
             VALUES ('i','p',1,'T','active','none',1,1);
         INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at)
             VALUES ('j','i','p','running','b','b',1,1);
         INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at)
             VALUES ('consumer','i','p','running','c','c',1,1);
         INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('r','j','exited',1,1);",
    )
    .await
    .unwrap();
}

async fn ids(db: &LocalDb, sql: &'static str) -> Vec<String> {
    db.query_all(sql, (), |row| row.text(0)).await.unwrap()
}

async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

async fn insert_outbox(db: &LocalDb, id: &str, state: &str, created_at: i64, updated_at: i64) {
    db.execute(
        "INSERT INTO effect_outbox (id, kind, dedupe_key, payload_json, state, created_at, updated_at)
         VALUES (?1, 'embed_event', ?1, '{}', ?2, ?3, ?4)",
        (id.to_string(), state.to_string(), created_at, updated_at),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn done_outbox_entries_go_after_a_day_and_nothing_else_does() {
    let (_temp, db) = private_db().await;
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    insert_outbox(&db, "done-recently", "done", old, NOW - HOUR).await;
    insert_outbox(&db, "pending-old", "pending", old, old).await;
    insert_outbox(&db, "failed-old", "failed", old, old).await;
    insert_outbox(&db, "done-new", "done", NOW - HOUR, NOW - HOUR).await;

    let report = run(&db, UNBOUNDED, &[Eviction::DoneOutbox]).await;

    assert_eq!(report.end, PassEnd::Complete);
    assert!(report.rules[0].finished);
    assert_eq!(report.rows(), 1);
    assert_eq!(
        ids(&db, "SELECT id FROM effect_outbox ORDER BY id").await,
        vec!["done-new", "done-recently", "failed-old", "pending-old"]
    );
}

#[tokio::test]
async fn a_backlog_is_deleted_in_pages_of_at_most_500_rows() {
    let (_temp, db) = private_db().await;
    let old = NOW - 3 * 24 * HOUR;
    db.write(move |conn| {
        Box::pin(async move {
            for index in 0..1_201 {
                conn.execute(
                    "INSERT INTO effect_outbox (id, kind, dedupe_key, payload_json, state, created_at, updated_at)
                     VALUES (?1, 'embed_event', ?1, '{}', 'done', ?2, ?2)",
                    (format!("e{index}"), old),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();

    let report = run(&db, UNBOUNDED, &[Eviction::DoneOutbox]).await;

    let rule = &report.rules[0];
    assert_eq!((rule.rows, rule.pages, rule.max_page_rows), (1_201, 3, 500));
    assert_eq!(count(&db, "SELECT COUNT(*) FROM effect_outbox").await, 0);
}

#[tokio::test]
async fn a_capped_pass_rotates_so_every_rule_gets_a_page() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    insert_watchdog(&db, "watchdog-old", "phase_transition", NOW - 8 * DAY_S).await;
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    insert_stream(&db, "finalized-old", "finalized", old, Some(old), 2).await;
    let budget = EvictorBudget {
        fold_at_log_bytes: 0,
        folds_per_pass: 1,
        ..UNBOUNDED
    };
    let mut state = EvictorState::default();

    let served = |report: &PassReport| -> Vec<&'static str> {
        report
            .rules
            .iter()
            .filter(|rule| rule.rows > 0)
            .map(|rule| rule.eviction.name())
            .collect()
    };
    let first = run_pass(&db, NOW, budget, &mut state).await;
    assert_eq!(first.end, PassEnd::FoldBudget, "{first}");
    assert_eq!(served(&first), vec!["watchdog_lifecycle"], "{first}");
    assert_eq!(first.rules[0].eviction, Eviction::WatchdogLifecycle);

    let second = run_pass(&db, NOW, budget, &mut state).await;
    assert_eq!(second.end, PassEnd::FoldBudget, "{second}");
    assert_eq!(second.rules[0].eviction, Eviction::DoneOutbox, "{second}");
    assert_eq!(served(&second), vec!["done_outbox"], "{second}");

    let third = run_pass(&db, NOW, budget, &mut state).await;
    assert_eq!(third.end, PassEnd::FoldBudget, "{third}");
    assert_eq!(
        third.rules[0].eviction,
        Eviction::TerminalStreams,
        "{third}"
    );
    assert_eq!(served(&third), vec!["terminal_streams"], "{third}");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM message_streams").await, 0);
}

#[test]
fn the_next_pass_starts_where_this_one_was_cut_short() {
    let rule = |eviction| RuleReport {
        eviction,
        pages: 1,
        rows: 1,
        bytes: 0,
        max_page_rows: 1,
        select_ms: Vec::new(),
        write_ms: Vec::new(),
        finished: false,
        error: None,
        notes: Vec::new(),
    };
    let report = |end, served: &[Eviction]| PassReport {
        rules: served.iter().map(|eviction| rule(*eviction)).collect(),
        folds: Vec::new(),
        log_peak_bytes: 0,
        duration: Duration::ZERO,
        end,
        folds_skipped_for: None,
    };
    let mut rules = Eviction::ALL;
    rules.rotate_left(2);
    let mut state = EvictorState::default();

    state.advance(&rules, &report(PassEnd::Complete, &rules));
    assert_eq!(state.start, 0);
    state.advance(&rules, &report(PassEnd::FoldBudget, &rules[..3]));
    assert_eq!(state.start, 4, "resumes the rule it was cut short in");
    state.advance(&rules, &report(PassEnd::TimeBudget, &rules[..1]));
    assert_eq!(state.start, 3, "moves past a first rule that spent it all");
    let last = Eviction::ALL.len() - 1;
    state.advance(
        &Eviction::ALL[last..],
        &report(PassEnd::RowBudget, &Eviction::ALL[last..]),
    );
    assert_eq!(state.start, 0, "wraps past the end");
}

#[tokio::test]
async fn a_passs_first_fold_does_not_train_the_estimate() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let budget = EvictorBudget {
        fold_work_target: Some(Duration::from_millis(500)),
        folds_per_pass: 2,
        ..UNBOUNDED
    };

    let mut state = EvictorState::default();
    state.deleted_page(Eviction::DoneOutbox);
    let carried = run_rules(&db, NOW, budget, &mut state, &[Eviction::DoneOutbox]).await;
    assert_eq!(carried.folds.len(), 1, "{carried}");
    assert!(carried.folds[0].succeeded(), "{carried}");
    assert!(state.unfolded.is_none());
    assert_eq!(state.fold_ms_per_page(Eviction::DoneOutbox), None);

    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    insert_stream(&db, "finalized-old", "finalized", old, Some(old), 2).await;
    let report = run_rules(
        &db,
        NOW,
        budget,
        &mut state,
        &[
            Eviction::DoneOutbox,
            Eviction::TerminalStreams,
            Eviction::WatchdogLifecycle,
        ],
    )
    .await;
    assert_eq!(report.folds.len(), 2, "{report}");
    assert_eq!(
        state.fold_ms_per_page(Eviction::DoneOutbox),
        None,
        "the pass's first page was covered by its first fold: {report}"
    );
    assert!(
        state.fold_ms_per_page(Eviction::TerminalStreams).is_some(),
        "a window that began at the pass's own fold trains its rule: {report}"
    );
}

async fn insert_stream(
    db: &LocalDb,
    id: &'static str,
    status: &'static str,
    created_at: i64,
    finalized_at: Option<i64>,
    chunks: usize,
) {
    db.write(move |conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO message_streams (id, run_id, backend, sequence, status, created_at, updated_at, finalized_at)
                 VALUES (?1, 'r', 'claude', 0, ?2, ?3, ?3, ?4)",
                (id, status, created_at, finalized_at),
            )
            .await?;
            for index in 0..chunks {
                conn.execute(
                    "INSERT INTO message_stream_chunks (id, stream_id, kind, chunk_index, data, char_count, created_at)
                     VALUES (?1, ?2, 'content', ?3, 'x', 1, ?4)",
                    (format!("{id}-{index}"), id, index as i64, created_at),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn terminal_streams_go_with_their_chunks_a_day_after_they_end() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let old = NOW - 3 * 24 * HOUR;
    insert_stream(&db, "finalized-old", "finalized", old, Some(old), 3).await;
    insert_stream(&db, "long-old", "finalized", old, Some(old), 1_100).await;
    insert_stream(&db, "open-old", "open", old, None, 2).await;
    insert_stream(&db, "aborted-old", "aborted", old, Some(old), 1).await;
    insert_stream(
        &db,
        "finalized-recently",
        "finalized",
        old,
        Some(NOW - HOUR),
        2,
    )
    .await;
    insert_stream(
        &db,
        "finalized-new",
        "finalized",
        NOW - HOUR,
        Some(NOW - HOUR),
        2,
    )
    .await;

    let report = run(&db, UNBOUNDED, &[Eviction::TerminalStreams]).await;

    let rule = &report.rules[0];
    assert!(rule.finished);
    assert_eq!(rule.rows, 3 + 1_100 + 1 + 3);
    assert!(rule.max_page_rows <= PAGE_ROWS, "{rule:?}");
    assert_eq!(
        ids(&db, "SELECT id FROM message_streams ORDER BY id").await,
        vec!["finalized-new", "finalized-recently", "open-old"]
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM message_stream_chunks").await,
        6
    );
}

async fn insert_codemap(
    db: &LocalDb,
    sha: &'static str,
    computed_at: i64,
    invalidated_at: Option<i64>,
) {
    db.execute(
        "INSERT INTO codemap_cache (project_id, base_commit_sha, computed_at, invalidated_at, file_count, edge_count, codemap_json)
         VALUES ('p', ?1, ?2, ?3, 0, 0, '{}')",
        (sha, computed_at, invalidated_at),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn invalidated_codemaps_go_except_the_projects_newest() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let old = NOW - 3 * 24 * HOUR;
    insert_codemap(&db, "invalidated-1", old, Some(old)).await;
    insert_codemap(&db, "invalidated-2", old + 1, Some(old)).await;
    insert_codemap(&db, "invalidated-recently", old + 2, Some(NOW - HOUR)).await;
    insert_codemap(&db, "current", old - 10, None).await;
    insert_codemap(&db, "invalidated-newest", old + 3, Some(old)).await;

    let report = run(&db, UNBOUNDED, &[Eviction::InvalidatedCodemaps]).await;

    assert!(report.rules[0].finished);
    assert_eq!(
        ids(
            &db,
            "SELECT base_commit_sha FROM codemap_cache ORDER BY base_commit_sha"
        )
        .await,
        vec!["current", "invalidated-newest", "invalidated-recently"]
    );
}

#[tokio::test]
async fn arc_versions_beyond_the_newest_five_go_unless_pinned() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    db.write(|conn| {
        Box::pin(async move {
            for (kind, name) in [("arc", "arc"), ("plan", "plan")] {
                for version in 1..=8i64 {
                    let parent = (version > 1).then(|| format!("{name}-{}", version - 1));
                    conn.execute(
                        "INSERT INTO artifacts (id, job_id, artifact_type, data, version, parent_version_id, output_name, created_at, updated_at)
                         VALUES (?1, 'j', ?2, '{}', ?3, ?4, ?5, 1, 1)",
                        (format!("{name}-{version}"), kind, version, parent, name),
                    )
                    .await?;
                }
            }
            conn.execute(
                "INSERT INTO job_artifact_inputs (job_id, producer_job_id, output_name, version, updated_at)
                 VALUES ('consumer', 'j', 'arc', 2, 1)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let report = run(&db, UNBOUNDED, &[Eviction::SupersededArcVersions]).await;

    assert!(report.rules[0].finished, "{report}");
    assert_eq!(report.rows(), 2);
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM artifacts WHERE output_name = 'arc' ORDER BY version"
        )
        .await,
        vec!["arc-2", "arc-4", "arc-5", "arc-6", "arc-7", "arc-8"]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM artifacts WHERE output_name = 'arc' AND parent_version_id IS NULL ORDER BY version"
        )
        .await,
        vec!["arc-2", "arc-4"],
        "the oldest kept versions no longer point at deleted ones"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM artifacts WHERE output_name = 'plan'"
        )
        .await,
        8
    );
}

#[tokio::test]
async fn the_engine_seeks_self_referencing_children() {
    let (_temp, db) = private_db().await;
    let program = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("EXPLAIN DELETE FROM artifacts WHERE rowid = 1", ())
                    .await?;
                let mut ops = Vec::new();
                while let Some(row) = rows.next().await? {
                    ops.push(format!("{} {}", row.text(1)?, row.text(7)?));
                }
                Ok(ops)
            })
        })
        .await
        .unwrap();
    assert!(
        !program
            .iter()
            .any(|op| op.starts_with("Rewind") && op.contains("artifacts"))
            && program
                .iter()
                .any(|op| op.contains("idx_artifacts_parent_version")),
        "the self-reference check scans artifacts again: {program:#?}"
    );
}

#[tokio::test]
async fn applied_search_outbox_entries_go_after_a_day() {
    let (_temp, db) = private_db().await;
    let old = NOW - 3 * 24 * HOUR;
    for (id, status, created_at) in [
        ("applied-old", "applied", old),
        ("pending-old", "pending", old),
        ("applied-new", "applied", NOW - HOUR),
    ] {
        db.execute(
            "INSERT INTO search_outbox (id, source_table, source_id, content_type, op, status, created_at)
             VALUES (?1, 'events', 'e', 'event', 'upsert', ?2, ?3)",
            (id, status, created_at),
        )
        .await
        .unwrap();
    }

    let report = run(&db, UNBOUNDED, &[Eviction::AppliedSearchOutbox]).await;

    assert!(report.rules[0].finished);
    assert_eq!(
        ids(&db, "SELECT id FROM search_outbox ORDER BY id").await,
        vec!["applied-new", "pending-old"]
    );
}

const DAY_MS: i64 = 86_400_000;
const NOW_MS: i64 = NOW * 1_000;

async fn seed_wait_owners(db: &LocalDb) {
    seed_owners(db).await;
    db.execute_script(
        "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s', 'j', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES ('t', 's', 'r', 'j', 1, 'yielded', 1, 1);",
    )
    .await
    .unwrap();
}

async fn insert_wait(
    db: &LocalDb,
    id: &str,
    state: &str,
    resolution: Option<&str>,
    created_at: i64,
    resolved_at: Option<i64>,
) {
    db.execute(
        "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
             condition_json, state, resolution_json, created_at, resolved_at)
         VALUES (?1, 'j', 'r', 's', 't', ?1, '{}', ?2, ?3, ?4, ?5)",
        (
            id.to_string(),
            state.to_string(),
            resolution.map(str::to_string),
            created_at,
            resolved_at,
        ),
    )
    .await
    .unwrap();
}

async fn insert_permission(db: &LocalDb, tool_use_id: &str, status: &str) {
    db.execute(
        "INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
         VALUES (?1, 'r', ?1, 'Bash', '{}', ?2, 1)",
        (tool_use_id.to_string(), status.to_string()),
    )
    .await
    .unwrap();
}

async fn wait_ids(db: &LocalDb) -> Vec<String> {
    ids(db, "SELECT id FROM agent_waits ORDER BY id").await
}

#[tokio::test]
async fn settled_waits_go_a_week_after_they_settle_and_live_ones_never_do() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let created = NOW_MS - 40 * DAY_MS;
    let done = Some(r#"{"outcome":"ok"}"#);
    insert_wait(
        &db,
        "resolved-8d",
        "resolved",
        done,
        created,
        Some(NOW_MS - 8 * DAY_MS),
    )
    .await;
    insert_wait(
        &db,
        "cancelled-8d",
        "cancelled",
        None,
        created,
        Some(NOW_MS - 8 * DAY_MS),
    )
    .await;
    insert_wait(
        &db,
        "resolved-6d",
        "resolved",
        done,
        created,
        Some(NOW_MS - 6 * DAY_MS),
    )
    .await;
    insert_wait(&db, "pending-old", "pending", None, created, None).await;
    insert_wait(&db, "resolving-old", "resolving", None, created, None).await;
    insert_wait(&db, "unstamped-old", "cancelled", None, created, None).await;
    insert_wait(
        &db,
        "unstamped-new",
        "cancelled",
        None,
        NOW_MS - DAY_MS,
        None,
    )
    .await;

    let report = run(&db, UNBOUNDED, &[Eviction::SettledWaits]).await;

    assert!(report.rules[0].finished, "{report}");
    assert_eq!(report.rows(), 3);
    assert_eq!(
        wait_ids(&db).await,
        vec![
            "pending-old",
            "resolved-6d",
            "resolving-old",
            "unstamped-new"
        ]
    );
}

#[tokio::test]
async fn a_settled_wait_without_a_kind_is_evicted_by_age() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    insert_wait(
        &db,
        "legacy",
        "resolved",
        None,
        1,
        Some(NOW_MS - 8 * DAY_MS),
    )
    .await;
    db.execute("UPDATE agent_waits SET kind = NULL", ())
        .await
        .unwrap();

    run(&db, UNBOUNDED, &[Eviction::SettledWaits]).await;

    assert!(wait_ids(&db).await.is_empty());
}

#[tokio::test]
async fn a_transferred_wait_stays_while_its_permission_is_pending() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let settled = Some(NOW_MS - 30 * DAY_MS);
    let transferred = Some(TRANSFERRED_TO_INNER_WAIT);
    insert_wait(&db, "held", "resolved", transferred, 1, settled).await;
    insert_permission(&db, "held", "pending").await;
    insert_wait(&db, "answered", "resolved", transferred, 1, settled).await;
    insert_permission(&db, "answered", "allowed").await;
    insert_wait(&db, "orphaned", "resolved", transferred, 1, settled).await;
    insert_wait(&db, "other-call", "cancelled", None, 1, settled).await;
    insert_permission(&db, "other-call", "pending").await;

    run(&db, UNBOUNDED, &[Eviction::SettledWaits]).await;
    assert_eq!(wait_ids(&db).await, vec!["held"]);

    db.execute(
        "UPDATE permission_requests SET status = 'allowed' WHERE id = 'held'",
        (),
    )
    .await
    .unwrap();
    run(&db, UNBOUNDED, &[Eviction::SettledWaits]).await;
    assert!(wait_ids(&db).await.is_empty());
}

#[tokio::test]
async fn pages_full_of_held_waits_are_stepped_over() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let held = 2 * WAIT_PAGE_ROWS + 3;
    db.write(move |conn| {
        Box::pin(async move {
            for index in 0..held + 300 {
                let id = format!("w{index:04}");
                let resolution = (index < held).then_some(TRANSFERRED_TO_INNER_WAIT);
                conn.execute(
                    "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id,
                         tool_use_id, condition_json, state, resolution_json, created_at, resolved_at)
                     VALUES (?1, 'j', 'r', 's', 't', ?1, '{}', 'resolved', ?2, 1, ?3)",
                    (id.clone(), resolution, NOW_MS - 30 * DAY_MS + index as i64),
                )
                .await?;
                if index < held {
                    conn.execute(
                        "INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
                         VALUES (?1, 'r', ?1, 'Bash', '{}', 'pending', 1)",
                        (id,),
                    )
                    .await?;
                }
            }
            Ok(())
        })
    })
    .await
    .unwrap();

    let report = run(&db, UNBOUNDED, &[Eviction::SettledWaits]).await;

    let rule = &report.rules[0];
    assert!(rule.finished, "{report}");
    assert_eq!(rule.rows, 300);
    assert!(rule.max_page_rows <= WAIT_PAGE_ROWS, "{rule:?}");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM agent_waits").await,
        held as i64
    );
}

#[tokio::test]
async fn an_evicted_waits_mcp_prompts_go_with_it() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    insert_wait(&db, "old", "resolved", None, 1, Some(NOW_MS - 8 * DAY_MS)).await;
    db.execute_script(
        "INSERT INTO prompts (id, run_id, job_id, questions, created_at, mcp_wait_id)
             VALUES ('bound', 'r', 'j', '[]', 1, 'old');
         INSERT INTO prompts (id, run_id, job_id, questions, created_at)
             VALUES ('ordinary', 'r', 'j', '[]', 1);",
    )
    .await
    .unwrap();

    run(&db, UNBOUNDED, &[Eviction::SettledWaits]).await;

    assert!(wait_ids(&db).await.is_empty());
    assert_eq!(ids(&db, "SELECT id FROM prompts").await, vec!["ordinary"]);
}

#[tokio::test]
async fn a_wait_delete_reaches_its_prompts_through_the_index() {
    let (_temp, db) = private_db().await;
    let program = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("EXPLAIN DELETE FROM agent_waits WHERE rowid IN (1, 2)", ())
                    .await?;
                let mut ops = Vec::new();
                while let Some(row) = rows.next().await? {
                    ops.push(format!("{} {}", row.text(1)?, row.text(7)?));
                }
                Ok(ops)
            })
        })
        .await
        .unwrap();
    assert!(
        program.iter().any(|op| op.contains("fk cascade delete")),
        "the delete no longer cascades: {program:#?}"
    );
    assert!(
        !program
            .iter()
            .any(|op| op.starts_with("Rewind") && op.contains("prompts")),
        "the cascade scans prompts: {program:#?}"
    );
}

async fn insert_regeneration(
    db: &LocalDb,
    id: i64,
    bookmark: &str,
    paths: &str,
    state: &str,
    updated_s: i64,
) {
    db.execute(
        "INSERT INTO branch_regenerations
           (id, project_id, store_path, bookmark, install_group, rule_json, stale_json,
            installed_head, base_commit, state, created_ms, updated_ms)
         VALUES (?1, 'p', '/store', ?2, 'g', ?3, '[]', 'h', 'b', ?4, ?5, ?5)",
        (
            id,
            bookmark.to_string(),
            format!(r#"{{"paths":["{paths}"],"regenerate":"make"}}"#),
            state.to_string(),
            updated_s * 1_000,
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn settled_regenerations_go_a_week_after_no_live_job_holds_their_branch() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    db.execute_script(
        "UPDATE jobs SET branch = 'live' WHERE id = 'j';
         INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
             VALUES ('m','p',2,'M','merged','none',1,1);
         INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,branch,created_at,updated_at)
             VALUES ('gone','m','p','complete','g','g','merged',1,1);",
    )
    .await
    .unwrap();
    let days = |n: i64| NOW - n * DAY_S;
    insert_regeneration(&db, 1, "live", "wasm/*", "failed", days(12)).await;
    insert_regeneration(&db, 2, "live", "gen/*", "failed", days(30)).await;
    insert_regeneration(&db, 3, "live", "wasm/*", "superseded", NOW - 2 * HOUR).await;
    insert_regeneration(&db, 4, "live", "wasm/*", "running", days(10)).await;
    insert_regeneration(&db, 5, "merged", "wasm/*", "failed", days(8)).await;
    insert_regeneration(&db, 6, "merged", "gen/*", "succeeded", days(2)).await;
    insert_regeneration(&db, 7, "merged", "other/*", "pending", days(30)).await;

    let report = run(&db, UNBOUNDED, &[Eviction::SettledRegenerations]).await;

    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert_eq!(report.rows(), 1, "{report}");
    let kept: Vec<i64> = db
        .query_all(
            "SELECT id FROM branch_regenerations ORDER BY id",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(kept, vec![1, 2, 3, 4, 6, 7]);
}

async fn insert_check_request(
    db: &LocalDb,
    id: &str,
    consumer: &str,
    state: &str,
    (accepted_s, settled_s): (i64, i64),
    job: &str,
    context_bytes: usize,
) {
    db.execute(
        "INSERT INTO check_requests (id, project_id, suite, subject_job_id, consumer, requester_ref,
            priority, state, accepted_at_ms, state_since_ms, updated_ms)
         VALUES (?1, 'p', 'suite', ?2, ?3, 'node', 'write_check', ?4, ?5, ?6, ?6)",
        (
            id.to_string(),
            job.to_string(),
            consumer.to_string(),
            state.to_string(),
            accepted_s * 1_000,
            settled_s * 1_000,
        ),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO check_request_payloads (request_id, slot, payload_json)
         VALUES (?1, 'context', ?2)",
        (
            id.to_string(),
            format!(r#"{{"pad":"{}"}}"#, "x".repeat(context_bytes)),
        ),
    )
    .await
    .unwrap();
}

async fn insert_wave(db: &LocalDb, id: &str, job: &str, delivered: bool, created_s: i64) {
    db.execute(
        "INSERT INTO write_check_waves (id, project_id, job_id, run_id, tool_use_id, driven_by,
            snapshot_json, delivered, completed, created_at_ms)
         VALUES (?1, 'p', ?2, 'r', ?1, 'runner', '{}', ?3, ?3, ?4)",
        (
            id.to_string(),
            job.to_string(),
            i64::from(delivered),
            created_s * 1_000,
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn settled_check_requests_and_delivered_waves_go_and_live_ones_never_do() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let days = |n: i64| NOW - n * DAY_S;
    insert_wave(&db, "wave-pending", "j", false, days(3)).await;
    insert_wave(&db, "wave-after-pending", "j", true, days(2)).await;
    insert_wave(&db, "wave-delivered-old", "consumer", true, days(2)).await;
    insert_wave(&db, "wave-delivered-new", "consumer", true, NOW - HOUR).await;
    let request = |id, consumer, state, accepted, settled, job| {
        insert_check_request(&db, id, consumer, state, (accepted, settled), job, 16)
    };
    request(
        "write-old",
        "write",
        "recorded",
        days(3),
        days(2),
        "consumer",
    )
    .await;
    request("write-lost", "write", "lost", days(3), days(2), "consumer").await;
    request(
        "write-young",
        "write",
        "recorded",
        days(2),
        NOW - 12 * HOUR,
        "consumer",
    )
    .await;
    request("write-held", "write", "cancelled", days(3), days(2), "j").await;
    request(
        "write-open",
        "write",
        "running",
        days(3),
        days(3),
        "consumer",
    )
    .await;
    request(
        "requested-old",
        "requested",
        "recorded",
        days(9),
        days(8),
        "consumer",
    )
    .await;
    request(
        "requested-recent",
        "requested",
        "failed",
        days(4),
        days(3),
        "consumer",
    )
    .await;
    request(
        "requested-open",
        "requested",
        "queued",
        days(9),
        days(9),
        "consumer",
    )
    .await;
    request(
        "write-new",
        "write",
        "recorded",
        NOW - HOUR,
        NOW - HOUR,
        "consumer",
    )
    .await;

    let report = run(&db, UNBOUNDED, &[Eviction::SettledCheckRequests]).await;

    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert!(report.rules[0].finished, "{report}");
    assert_eq!(
        ids(&db, "SELECT id FROM check_requests ORDER BY id").await,
        vec![
            "requested-open",
            "requested-recent",
            "write-held",
            "write-new",
            "write-open",
            "write-young"
        ]
    );
    assert_eq!(
        ids(&db, "SELECT id FROM write_check_waves ORDER BY id").await,
        vec!["wave-after-pending", "wave-delivered-new", "wave-pending"]
    );
}

#[tokio::test]
async fn oversized_settled_check_requests_go_in_pages_of_a_few_megabytes() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let old = NOW - 3 * DAY_S;
    for id in ["a", "b", "c"] {
        insert_check_request(
            &db,
            id,
            "write",
            "recorded",
            (old, old),
            "consumer",
            3 << 20,
        )
        .await;
    }

    let report = run(&db, UNBOUNDED, &[Eviction::SettledCheckRequests]).await;

    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM check_requests").await, 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_request_payloads").await,
        0
    );
    let rule = &report.rules[0];
    assert_eq!((rule.rows, rule.pages), (3, 3), "{report}");
    assert!(rule.bytes >= 9 << 20, "{report}");
}

#[tokio::test]
async fn a_production_pass_over_an_empty_database_completes() {
    let (_temp, db) = private_db().await;
    let report = run_pass(
        &db,
        NOW,
        EvictorBudget::PRODUCTION,
        &mut EvictorState::default(),
    )
    .await;
    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert!(
        report
            .rules
            .iter()
            .all(|rule| rule.finished && rule.error.is_none()),
        "{report}"
    );
}

#[test]
fn folds_are_sized_by_the_measured_cost_of_each_rule() {
    let target = Duration::from_millis(500);
    let mut state = EvictorState::default();
    assert!(!state.fold_due(Eviction::DoneOutbox, target));
    state.deleted_page(Eviction::DoneOutbox);
    assert!(
        state.fold_due(Eviction::DoneOutbox, target),
        "unmeasured: one page"
    );

    state.folded(Duration::from_millis(250));
    assert_eq!(state.pages_per_fold(Eviction::DoneOutbox, target), 2);
    state.deleted_page(Eviction::DoneOutbox);
    assert!(!state.fold_due(Eviction::DoneOutbox, target));
    state.deleted_page(Eviction::DoneOutbox);
    assert!(state.fold_due(Eviction::DoneOutbox, target));
    assert!(
        state.fold_due(Eviction::TerminalStreams, target),
        "another rule's pages are folded before it starts"
    );

    state.folded(Duration::from_millis(30_000));
    assert_eq!(state.pages_per_fold(Eviction::DoneOutbox, target), 1);
}

#[tokio::test]
async fn a_slow_write_ends_the_pass() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    insert_stream(&db, "finalized-old", "finalized", old, Some(old), 2).await;
    let budget = EvictorBudget {
        slow_write: Duration::ZERO,
        ..UNBOUNDED
    };

    let report = run(
        &db,
        budget,
        &[
            Eviction::AppliedSearchOutbox,
            Eviction::DoneOutbox,
            Eviction::TerminalStreams,
        ],
    )
    .await;

    assert_eq!(report.end, PassEnd::SlowWrite, "{report}");
    assert_eq!(report.rows(), 1, "{report}");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM message_streams").await, 1);
}

#[tokio::test]
async fn a_slow_write_folds_what_is_due_then_ends_the_pass() {
    for (folds_per_pass, folds, carried) in [(8, 2, false), (1, 1, true)] {
        let (_temp, db) = private_db().await;
        seed_owners(&db).await;
        let old = NOW - 3 * 24 * HOUR;
        insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
        let budget = EvictorBudget {
            fold_at_log_bytes: 0,
            folds_per_pass,
            slow_write: Duration::ZERO,
            ..UNBOUNDED
        };
        let mut state = EvictorState::default();

        let report = run_rules(
            &db,
            NOW,
            budget,
            &mut state,
            &[Eviction::DoneOutbox, Eviction::AppliedSearchOutbox],
        )
        .await;

        assert_eq!(report.end, PassEnd::SlowWrite, "{report}");
        assert_eq!(report.folds.len(), folds, "{report}");
        assert_eq!(state.unfolded.is_some(), carried, "{report}");
    }
}

async fn hold_a_transaction(db: &LocalDb) -> (TrackedConnection, u32) {
    let line = line!() + 1;
    let holder = db.connect().await.unwrap();
    holder.execute(db.concurrent_begin(), ()).await.unwrap();
    let mut rows = holder
        .query("SELECT COUNT(*) FROM effect_outbox", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap();
    drop(rows);
    (holder, line)
}

#[tokio::test]
async fn a_held_connection_ends_the_pass_when_the_log_needs_the_fold() {
    let (_temp, db) = private_db().await;
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    let budget = EvictorBudget {
        fold_at_log_bytes: 0,
        folds_per_pass: 8,
        ..UNBOUNDED
    };

    let (holder, line) = hold_a_transaction(&db).await;
    let report = run(&db, budget, &[Eviction::DoneOutbox]).await;
    drop(holder);

    assert_eq!(report.end, PassEnd::FoldFailed, "{report}");
    assert_eq!(report.rows(), 0, "{report}");
    assert_eq!(report.folds.len(), 1, "{report}");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM effect_outbox").await, 1);
    let rendered = report.to_string();
    assert!(
        rendered.contains(&format!(
            "folds_failed=1 fold_failed=drain(still_open=1 oldest={}:{line}/",
            file!()
        )),
        "{rendered}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_whose_fold_fails_records_why_in_its_row() {
    let (_temp, db) = private_db().await;
    db.set_fold_required_at_for_test(0);
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    let budget = EvictorBudget {
        fold_at_log_bytes: 0,
        folds_per_pass: 8,
        ..UNBOUNDED
    };

    let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let held = {
        let release = release.clone();
        db.write(move |conn| {
            let release = release.clone();
            Box::pin(async move {
                // WHY: a read inside a write transaction pins a snapshot the fold cannot truncate
                // past; an idle transaction pins nothing.
                let mut rows = conn.query("SELECT COUNT(*) FROM effect_outbox", ()).await?;
                rows.next().await?;
                drop(rows);
                release.acquire().await.unwrap().forget();
                Ok(())
            })
        })
    };
    let pass = async {
        while db.live_connections() == 0 {
            tokio::task::yield_now().await;
        }
        let report = run(&db, budget, &[Eviction::DoneOutbox]).await;
        release.add_permits(1);
        report
    };
    let (report, held) = tokio::join!(pass, held);
    held.unwrap();

    assert_eq!(report.end, PassEnd::FoldFailed, "{report}");
    let row = report.to_json();
    assert_eq!(row["folds"], 1, "{row}");
    assert_eq!(row["folds_failed"], 1, "{row}");
    assert_eq!(row["folds_failed_required"], 1, "{row}");
    assert_eq!(row["fold_streak"], 1, "{row}");
    let failure = &row["fold_failures"][0];
    assert_eq!(failure["kind"], "drain", "{row}");
    assert!(failure["still_open"].as_u64().unwrap() >= 1, "{row}");
    assert_eq!(failure["required"], true, "{row}");
    assert_eq!(failure["oldest"]["kind"], "pooled_write", "{row}");
    assert_eq!(failure["oldest"]["ad_hoc"], false, "{row}");
    assert!(
        failure["oldest"]["site"]
            .as_str()
            .unwrap()
            .starts_with(file!()),
        "{row}"
    );
    assert!(
        row["fold_failed"]
            .as_str()
            .unwrap()
            .starts_with("drain(still_open="),
        "{row}"
    );
}

#[tokio::test]
async fn a_maintenance_read_skips_folds_and_the_pass_keeps_deleting() {
    let (_temp, db) = private_db().await;
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    let budget = EvictorBudget {
        fold_work_target: Some(Duration::ZERO),
        folds_per_pass: 8,
        ..UNBOUNDED
    };

    let sweep = db
        .connect_maintenance(MaintenanceRead::IntegritySweep)
        .await
        .unwrap();
    let report = run(
        &db,
        budget,
        &[Eviction::DoneOutbox, Eviction::TerminalStreams],
    )
    .await;
    drop(sweep);

    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert_eq!(report.folds.len(), 0, "{report}");
    assert_eq!(
        report.folds_skipped_for,
        Some(MaintenanceRead::IntegritySweep)
    );
    assert_eq!(report.rows(), 1, "{report}");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM effect_outbox").await, 0);
}

#[tokio::test]
async fn a_maintenance_read_ends_the_pass_when_the_log_needs_the_fold() {
    let (_temp, db) = private_db().await;
    let old = NOW - 3 * 24 * HOUR;
    insert_outbox(&db, "done-old", "done", old, NOW - 2 * 24 * HOUR).await;
    let budget = EvictorBudget {
        fold_at_log_bytes: 0,
        folds_per_pass: 8,
        ..UNBOUNDED
    };

    let sweep = db
        .connect_maintenance(MaintenanceRead::IntegritySweep)
        .await
        .unwrap();
    let report = run(&db, budget, &[Eviction::DoneOutbox]).await;
    drop(sweep);

    assert_eq!(report.end, PassEnd::MaintenanceRead, "{report}");
    assert_eq!(report.rows(), 0, "{report}");
    assert_eq!(report.folds.len(), 0, "{report}");

    let report = run(&db, budget, &[Eviction::DoneOutbox]).await;
    assert_eq!(report.folds_skipped_for, None, "{report}");
    assert!(!report.folds.is_empty(), "{report}");
    assert!(report.folds.iter().all(FoldRecord::succeeded), "{report}");
    assert_eq!(report.rows(), 1, "{report}");
}

fn fold_window(state: &mut EvictorState, rule: Eviction, pages: usize, work_ms: u64) {
    for _ in 0..pages {
        state.deleted_page(rule);
    }
    state.folded(Duration::from_millis(work_ms));
}

#[test]
fn the_floor_comes_out_of_a_rules_cost() {
    let mut state = EvictorState::default();
    fold_window(&mut state, Eviction::SupersededArcVersions, 1, 200);
    assert_eq!(
        state.fold_ms_per_page(Eviction::SupersededArcVersions),
        Some(200.0),
        "no floor yet: the whole fold is charged, which errs toward folding early"
    );

    fold_window(&mut state, Eviction::TerminalStreams, 4, 600);
    assert_eq!(
        state.fold_ms_per_page(Eviction::TerminalStreams),
        Some(100.0)
    );

    fold_window(&mut state, Eviction::TerminalStreams, 2, 300);
    assert_eq!(
        state.fold_ms_per_page(Eviction::TerminalStreams),
        Some(75.0),
        "(100 + (300 - 200) / 2) / 2"
    );
}

#[test]
fn the_floor_follows_the_host() {
    let mut state = EvictorState::default();
    fold_window(&mut state, Eviction::DoneOutbox, 1, 10);
    for _ in 0..FLOOR_SAMPLES {
        fold_window(&mut state, Eviction::DoneOutbox, 1, 1000);
    }

    fold_window(&mut state, Eviction::TerminalStreams, 1, 1100);
    assert_eq!(
        state.fold_ms_per_page(Eviction::TerminalStreams),
        Some(100.0)
    );
}

#[test]
fn a_floor_set_by_one_page_folds_still_settles_on_a_finite_window() {
    let target = Duration::from_millis(500);
    let rule = Eviction::TerminalStreams;
    let work = |pages: usize| 200 + 60 * pages as u64;
    let mut state = EvictorState::default();

    fold_window(&mut state, rule, 1, work(1));
    assert_eq!(state.pages_per_fold(rule, target), 1);
    fold_window(&mut state, rule, 1, work(1));
    assert_eq!(
        state.fold_ms_per_page(rule),
        Some(130.0),
        "the second sample read as zero and only halved the estimate"
    );

    let mut pages = state.pages_per_fold(rule, target);
    for _ in 0..16 {
        fold_window(&mut state, rule, pages, work(pages));
        let next = state.pages_per_fold(rule, target);
        assert!(next <= pages * MAX_WINDOW_GROWTH, "{pages} -> {next}");
        pages = next;
    }
    assert!(
        (8..=10).contains(&pages),
        "500 ms at 60 ms a page affords about 8: {pages}"
    );

    let other = Eviction::SettledWaits;
    fold_window(&mut state, other, 1, 100);
    assert_eq!(state.fold_ms_per_page(other), Some(0.0));
    assert_eq!(state.pages_per_fold(other, target), MAX_WINDOW_GROWTH);
}

#[test]
fn a_floor_above_the_target_does_not_pin_a_rule_to_one_page() {
    let target = Duration::from_millis(500);
    let rule = Eviction::TerminalStreams;
    let mut state = EvictorState::default();
    for _ in 0..16 {
        let pages = state.pages_per_fold(rule, target);
        fold_window(&mut state, rule, pages, 800 + 10 * pages as u64);
    }
    let pages = state.pages_per_fold(rule, target);
    assert!((32..=MAX_PAGES_PER_FOLD).contains(&pages), "{pages}");
}

#[test]
fn a_window_grows_at_most_fourfold_up_to_the_cap() {
    let target = Duration::from_millis(500);
    let rule = Eviction::InvalidatedCodemaps;
    let mut state = EvictorState::default();
    let mut windows = Vec::new();
    for _ in 0..4 {
        windows.push(state.pages_per_fold(rule, target));
        let pages = *windows.last().unwrap();
        fold_window(&mut state, rule, pages, 0);
    }
    windows.push(state.pages_per_fold(rule, target));
    assert_eq!(windows, vec![1, 4, 16, 64, 64]);

    fold_window(&mut state, rule, 64, 64_000);
    assert_eq!(state.pages_per_fold(rule, target), 1);
}

#[test]
fn quantiles_take_the_nearest_rank() {
    assert_eq!(quantile(&[], 0.5), 0);
    assert_eq!(quantile(&[5, 1, 3], 0.5), 3);
    assert_eq!(quantile(&[5, 1, 3], 0.99), 5);
}

#[tokio::test]
async fn only_aged_ad_hoc_command_profiles_are_evicted() {
    let (_temp, db) = private_db().await;
    let old_ms = (NOW - 31 * DAY_S) * 1_000;
    let fresh_ms = (NOW - 29 * DAY_S) * 1_000;
    let rows = [
        ("ad-hoc:old", old_ms),
        ("ad-hoc:fresh", fresh_ms),
        ("configured-check-key", old_ms),
    ];
    for (key, updated) in rows {
        db.execute(
            "INSERT INTO command_resource_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, sample_count, updated_at_unix_ms, confidence_millis)
             VALUES (1, ?1, 'device:executor', 'linux', 'x86_64', 'rust', 1, ?2, 200)",
            (key.to_string(), updated),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO command_duration_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, warmth, sample_count, updated_at_unix_ms)
             VALUES (1, ?1, 'device:executor', 'linux', 'x86_64', 'rust', 'cold', 1, ?2)",
            (key.to_string(), updated),
        )
        .await
        .unwrap();
    }
    for (key, updated) in [
        ("test-phase:1:ad-hoc:old", old_ms),
        ("test-phase:1:ad-hoc:fresh", fresh_ms),
        ("project/configured-suite", old_ms),
    ] {
        db.execute(
            "INSERT INTO suite_memory_evidence (suite_key, executor_class, os, arch, updated_at_unix_ms)
             VALUES (?1, 'device:executor', 'linux', 'x86_64', ?2)",
            (key.to_string(), updated),
        )
        .await
        .unwrap();
    }
    assert!(AD_HOC_COMMAND_KEY_PREFIX.ends_with(':'));
    let report = run(&db, UNBOUNDED, &[Eviction::AdHocCommandProfiles]).await;
    assert_eq!(report.rules[0].rows, 3, "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT suite_key FROM suite_memory_evidence ORDER BY suite_key"
        )
        .await,
        ["project/configured-suite", "test-phase:1:ad-hoc:fresh"]
    );
    for sql in [
        "SELECT command_identity FROM command_resource_profiles ORDER BY command_identity",
        "SELECT command_identity FROM command_duration_profiles ORDER BY command_identity",
    ] {
        assert_eq!(
            ids(&db, sql).await,
            ["ad-hoc:fresh", "configured-check-key"]
        );
    }
}

#[tokio::test]
async fn only_resolved_notifications_past_the_window_are_evicted() {
    let (_temp, db) = private_db().await;
    let old = NOW - 8 * DAY_S;
    let recent = NOW - 6 * DAY_S;
    for (source, cause_open, resolved_at, owed_until) in [
        ("resolved-old", 0, Some(old), None),
        ("resolved-recent", 0, Some(recent), None),
        ("open-old", 1, None, None),
        ("owed-old", 0, None, Some(old)),
    ] {
        db.execute(
            "INSERT INTO operator_notifications
                (kind, source_id, project_id, at, cause_open, resolved_at, owed_until)
             VALUES ('question', ?1, 'p', ?2, ?3, ?4, ?5)",
            (source.to_string(), old, cause_open, resolved_at, owed_until),
        )
        .await
        .unwrap();
    }
    for (source, closed_at) in [("review-closed-old", old), ("review-closed-recent", recent)] {
        db.execute(
            "INSERT INTO operator_notifications (kind, source_id, project_id, at, cause_open)
             VALUES ('awaiting_review', ?1, 'p', ?2, 1)",
            (source.to_string(), old),
        )
        .await
        .unwrap();
        let written = db
            .write(move |conn| {
                Box::pin(async move {
                    crate::stored_status::notifications::review_closed(conn, source, closed_at)
                        .await
                })
            })
            .await
            .unwrap();
        assert!(written.changed(), "closing {source} resolves its row");
    }
    let report = run(&db, UNBOUNDED, &[Eviction::ResolvedNotifications]).await;
    assert_eq!(report.rules[0].rows, 2, "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT source_id FROM operator_notifications ORDER BY source_id"
        )
        .await,
        [
            "open-old",
            "owed-old",
            "resolved-recent",
            "review-closed-recent"
        ]
    );
}

async fn insert_grant_events(db: &LocalDb, prefix: &str, count: usize, at: i64) {
    db.execute_script(format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {count})
         INSERT INTO object_grant_events (grant_id, kind, asserted_by_json, observed, occurred_at)
         SELECT '{prefix}-' || i, 'issued', '{{}}', 'first_hand', {} FROM n",
        at * 1_000
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn the_used_kind_rebuild_keeps_every_row_and_both_indexes() {
    use crate::storage::{MigrationRunner, TURSO_MIGRATIONS};

    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("pre-used.db"))
        .await
        .unwrap();
    let (used, before): (Vec<_>, Vec<_>) = TURSO_MIGRATIONS
        .iter()
        .copied()
        .partition(|migration| migration.name() == "object_grant_events_used");
    assert_eq!(used.len(), 1);
    MigrationRunner::new(before).run(&db).await.unwrap();
    insert_grant_events(&db, "kept", 3, NOW).await;
    MigrationRunner::new(used).run(&db).await.unwrap();

    assert_eq!(
        ids(
            &db,
            "SELECT grant_id FROM object_grant_events ORDER BY grant_id"
        )
        .await,
        ["kept-1", "kept-2", "kept-3"]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'object_grant_events' ORDER BY name"
        )
        .await,
        [
            "idx_object_grant_events_grant",
            "idx_object_grant_events_occurred"
        ]
    );
    db.execute_script(
        "INSERT INTO object_grant_events (grant_id, kind, asserted_by_json, observed, occurred_at)
         VALUES ('use-1', 'used', '{}', 'first_hand', 1)",
    )
    .await
    .unwrap();
    assert!(db
        .execute_script(
            "INSERT INTO object_grant_events (grant_id, kind, asserted_by_json, observed, occurred_at)
             VALUES ('bad-1', 'borrowed', '{}', 'first_hand', 1)",
        )
        .await
        .is_err());
}

#[tokio::test]
async fn object_grant_events_go_after_fourteen_days_in_pages() {
    let (_temp, db) = private_db().await;
    let expired = PAGE_ROWS * 2 + 7;
    insert_grant_events(&db, "old", expired, NOW - OBJECT_GRANT_EVENT_AGE_S - 1).await;
    insert_grant_events(&db, "kept", 3, NOW - OBJECT_GRANT_EVENT_AGE_S + 1).await;
    let report = run(&db, UNBOUNDED, &[Eviction::ObjectGrantEvents]).await;
    let rule = &report.rules[0];
    assert!(rule.error.is_none(), "{report}");
    assert_eq!(rule.rows, expired, "{report}");
    assert_eq!(rule.pages, 3, "{report}");
    assert_eq!(rule.max_page_rows, PAGE_ROWS, "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT grant_id FROM object_grant_events ORDER BY grant_id"
        )
        .await,
        ["kept-1", "kept-2", "kept-3"]
    );
}

async fn seed_js_cell_state(db: &LocalDb, at: i64) {
    seed_owners(db).await;
    db.execute_script(format!(
        "INSERT INTO js_cell_state_owners (job_id, updated_at_ms) VALUES ('j', {at_ms});
         INSERT INTO js_cell_state (job_id, key, bytes, updated_at_ms, value_json)
             VALUES ('j', 'old', 4, {at_ms}, '1');",
        at_ms = at * 1_000
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn js_cell_state_goes_thirty_days_after_its_last_update() {
    let (_temp, db) = private_db().await;
    seed_js_cell_state(&db, NOW - JS_CELL_STATE_AGE_S - 1).await;
    let fresh_ms = (NOW - JS_CELL_STATE_AGE_S + 1) * 1_000;
    db.execute(
        "INSERT INTO js_cell_state (job_id, key, bytes, updated_at_ms, value_json)
         VALUES ('j', 'fresh', 6, ?1, '1')",
        (fresh_ms,),
    )
    .await
    .unwrap();
    let report = run(&db, UNBOUNDED, &[Eviction::IdleJsCellState]).await;
    let rule = &report.rules[0];
    assert!(rule.error.is_none(), "{report}");
    assert_eq!(rule.rows, 2, "{report}");
    assert_eq!(ids(&db, "SELECT key FROM js_cell_state").await, ["fresh"]);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM js_cell_state_owners").await,
        0
    );
}

#[tokio::test]
async fn js_cell_state_refreshed_after_selection_is_kept() {
    let (_temp, db) = private_db().await;
    seed_js_cell_state(&db, NOW - JS_CELL_STATE_AGE_S - 1).await;
    let selection = select_idle_js_cell_state(&db, NOW).await.unwrap();
    assert_eq!(selection.rows(), 2);
    db.execute(
        "UPDATE js_cell_state SET updated_at_ms = ?1",
        (NOW * 1_000,),
    )
    .await
    .unwrap();
    let deletes = selection.deletes.clone();
    db.write(move |conn| {
        let deletes = deletes.clone();
        Box::pin(async move {
            for (table, rowids) in &deletes {
                delete_page_rows(conn, table, rowids, NOW).await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(ids(&db, "SELECT key FROM js_cell_state").await, ["old"]);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM js_cell_state_owners").await,
        0
    );
}

async fn insert_search_reads(db: &LocalDb, count: usize, at: i64) {
    db.execute_script(format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {count})
         INSERT INTO search_reads (created_at, scope_kind, mode, total_ms, cold,
                                   background_in_flight, hits)
         SELECT {}, 'project', 'lexical', 70, 0, 0, i FROM n",
        at * 1_000
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn search_reads_go_after_thirty_days_in_pages() {
    let (_temp, db) = private_db().await;
    let expired = PAGE_ROWS * 2 + 7;
    insert_search_reads(&db, expired, NOW - SEARCH_READ_AGE_S - 1).await;
    insert_search_reads(&db, 3, NOW - SEARCH_READ_AGE_S + 1).await;
    let report = run(&db, UNBOUNDED, &[Eviction::SearchReads]).await;
    let rule = &report.rules[0];
    assert!(rule.error.is_none(), "{report}");
    assert_eq!(rule.rows, expired, "{report}");
    assert_eq!(rule.pages, 3, "{report}");
    assert_eq!(rule.max_page_rows, PAGE_ROWS, "{report}");
    let kept: i64 = db
        .query_one("SELECT count(*) FROM search_reads", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(kept, 3);
}

#[tokio::test]
async fn retention_evicts_searches_and_their_results_in_pages() {
    let (_temp, db) = private_db().await;
    insert_search_reads(&db, 3, NOW - SEARCH_READ_AGE_S - 1).await;
    insert_search_reads(&db, 1, NOW - SEARCH_READ_AGE_S + 1).await;
    db.execute_script(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
         INSERT INTO search_results (search_id, rank, uri, kind)
         SELECT s.id, n.i, 'cairn://p/a/' || n.i, 'issue' FROM search_reads s, n",
    )
    .await
    .unwrap();
    let report = run(&db, UNBOUNDED, &[Eviction::SearchReads]).await;
    let rule = &report.rules[0];
    assert!(rule.error.is_none(), "{report}");
    assert_eq!(rule.rows, 900 + 3, "{report}");
    assert!(rule.max_page_rows <= PAGE_ROWS, "{report}");
    assert!(rule.pages >= 2, "{report}");
    let left: (i64, i64) = db
        .query_one(
            "SELECT (SELECT count(*) FROM search_reads), (SELECT count(*) FROM search_results)",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(left, (1, 300));
    let orphans: i64 = db
        .query_one(
            "SELECT count(*) FROM search_results r \
             WHERE NOT EXISTS (SELECT 1 FROM search_reads s WHERE s.id = r.search_id)",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(orphans, 0);
}

#[tokio::test]
async fn run_queue_rows_go_an_hour_after_their_execution_settles() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let terminal_plan = query_plan(&db, super::super::queue_evidence::TERMINAL_JOBS_SQL, 2).await;
    println!("QUEUE TERMINAL JOBS EXPLAIN: {terminal_plan:?}");
    assert!(
        terminal_plan
            .iter()
            .any(|p| p.contains("SEARCH queue_placement_jobs USING INDEX idx_queue_jobs_prune")),
        "{terminal_plan:?}"
    );
    assert!(
        !terminal_plan
            .iter()
            .any(|p| crate::storage::plan_has_sort(p)),
        "{terminal_plan:?}"
    );
    let retirement_plan =
        query_plan(&db, super::super::queue_evidence::RETIRE_INSERTION_SQL, 3).await;
    println!("QUEUE RETIRE INSERTION EXPLAIN: {retirement_plan:?}");
    assert!(
        retirement_plan
            .iter()
            .any(|p| p.contains("idx_queue_jobs_insertion")),
        "{retirement_plan:?}"
    );
    for (sql, binds, expected) in [
        ("UPDATE queue_placements SET terminal_at=COALESCE(terminal_at,?3) WHERE execution_id=?1 AND membership_id=?2", 3, "idx_queue_placements_membership"),
        ("SELECT context_version FROM queue_placements WHERE job_id=?1 AND status='applied' ORDER BY sequence DESC LIMIT 1", 1, "COVERING INDEX idx_queue_placements_job"),
        ("UPDATE queue_placements SET payload=json_set(payload,'$.cost_known_usd',(SELECT json_extract(payload,'$.cost_known_usd') FROM queue_placement_jobs WHERE id=?1),'$.cost_unknown_calls',(SELECT json_extract(payload,'$.cost_unknown_calls') FROM queue_placement_jobs WHERE id=?1)) WHERE job_id=?1", 1, "idx_queue_placements_job"),
        ("UPDATE queue_placements SET payload=json_set(payload,'$.decide_calls',(SELECT decide_calls FROM queue_placement_jobs WHERE id=?1),'$.input_tokens',(SELECT input_tokens FROM queue_placement_jobs WHERE id=?1),'$.output_tokens',(SELECT output_tokens FROM queue_placement_jobs WHERE id=?1)) WHERE job_id=?1", 1, "idx_queue_placements_job"),
        ("SELECT json_extract(payload,'$.forecast') FROM queue_placements WHERE execution_id=?1 AND membership_id=?2 AND json_type(payload,'$.forecast') IS NOT NULL ORDER BY sequence DESC LIMIT 1", 2, "idx_queue_placements_membership"),
        ("SELECT id,owner_key,summary_generation,summary_delivered_generation FROM queue_placement_jobs WHERE kind='rescore' AND summary_generation > 0 AND id > ?1 ORDER BY id LIMIT ?2", 2, "COVERING INDEX idx_queue_jobs_summary_page"),
        ("SELECT id,owner_key,summary_generation,summary_delivered_generation FROM queue_placement_jobs WHERE kind='rescore' AND summary_generation > 0 AND summary_delivered_generation < summary_generation AND id > ?1 ORDER BY id LIMIT ?2", 2, "COVERING INDEX idx_queue_jobs_summary_pending_page"),
        ("SELECT payload FROM queue_placement_jobs WHERE id=?1 AND summary_generation=?2", 2, "sqlite_autoindex_queue_placement_jobs_1"),
    ] {
        let plan = query_plan(&db, sql, binds).await;
        println!("QUEUE ACTUAL EXPLAIN {sql}: {plan:?}");
        assert!(plan.iter().any(|p| p.contains(expected)), "{sql}: {plan:?}");
        assert!(!plan.iter().any(|p| crate::storage::plan_has_sort(p)), "{sql}: {plan:?}");
    }
    for (sql, binds) in [
        ("SELECT p.id,p.membership_id,p.status,p.reason FROM queue_placements p WHERE p.execution_id=?1 AND p.membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1) AND p.scorer<>'demand' ORDER BY p.sequence DESC LIMIT 1", 1),
        ("SELECT p.reason FROM queue_placements p WHERE p.execution_id=?1 AND p.membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1) AND p.status='applied' AND p.scorer<>'demand' ORDER BY p.sequence DESC LIMIT 1", 1),
        ("UPDATE queue_placements SET payload=json_set(payload,'$.forecast_accounting',json(?2),'$.cost_known_usd',(SELECT json_extract(payload,'$.cost_known_usd') FROM queue_placement_jobs WHERE id=?1),'$.cost_unknown_calls',(SELECT json_extract(payload,'$.cost_unknown_calls') FROM queue_placement_jobs WHERE id=?1)) WHERE execution_id=(SELECT execution_id FROM queue_placement_jobs WHERE id=?1) AND membership_id=(SELECT membership_id FROM queue_placement_jobs WHERE id=?1)", 2),
    ] {
        let plan = query_plan(&db, sql, binds).await;
        println!("QUEUE SCALAR MEMBERSHIP EXPLAIN {sql}: {plan:?}");
        assert!(plan.iter().any(|p| p.contains("idx_queue_placements_membership")), "{sql}: {plan:?}");
        assert!(!plan.iter().any(|p| p.starts_with("SCAN") || crate::storage::plan_has_sort(p)), "{sql}: {plan:?}");
    }
    let (old, recent) = (NOW - 2 * HOUR, NOW - HOUR / 6);
    db.execute_script(format!(
        "INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at,merged_at)
             VALUES ('merged-old','p',2,'M','merged','none',1,1,{old}),
                    ('merged-recent','p',3,'R','merged','none',1,1,{recent});
         INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,lifecycle,completed_at)
             VALUES ('live','r','i','p','running',1,'canonical',NULL),
                    ('on-merged-old','r','merged-old','p','complete',1,'canonical',NULL),
                    ('on-merged-recent','r','merged-recent','p','complete',1,'canonical',NULL),
                    ('withdrawn-old','r','i','p','withdrawn',1,'withdrawn',{old}),
                    ('withdrawn-recent','r','i','p','withdrawn',1,'withdrawn',{recent}),
                    ('superseded-unstamped','r','i','p','superseded',1,'superseded',NULL);
         INSERT INTO run_queue (execution_id,issue_id,rank,parked_at,added_at)
             VALUES ('live','i',1,NULL,{old}),
                    ('on-merged-old','merged-old',2,NULL,{old}),
                    ('on-merged-recent','merged-recent',3,NULL,{old}),
                    ('withdrawn-old','i',4,{old},{old}),
                    ('withdrawn-recent','i',5,NULL,{old}),
                    ('superseded-unstamped','i',6,NULL,{old}),
                    ('in-another-database','elsewhere',7,NULL,{old});"
    ))
    .await
    .unwrap();

    db.execute_script(
        "INSERT INTO queue_comparisons(id, execution_id, membership_id, payload) VALUES
            ('removed-replay','withdrawn-old','','{\"input\":\"sanitized pair\"}'),
            ('team-replay','in-another-database','','{\"input\":\"team\"}');
         INSERT INTO queue_position_locks(execution_id,membership_id,actor_json,created_at) VALUES ('withdrawn-old','','{}',1);
         INSERT INTO queue_placement_jobs(id,execution_id,membership_id,state,payload) VALUES ('retiring','withdrawn-old','','pending','{\"work\":true}');"
    ).await.unwrap();
    let report = run(&db, UNBOUNDED, &[Eviction::FinishedRunQueueEntries]).await;

    assert_eq!(report.rules[0].rows, 3, "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT execution_id FROM run_queue ORDER BY execution_id"
        )
        .await,
        [
            "in-another-database",
            "live",
            "on-merged-recent",
            "withdrawn-recent"
        ]
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT terminal_at FROM queue_comparisons WHERE id='removed-replay'",
            ()
        )
        .await
        .unwrap(),
        Some(NOW)
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT terminal_at FROM queue_comparisons WHERE id='team-replay'",
            ()
        )
        .await
        .unwrap(),
        None
    );
    assert_eq!(
        db.query_opt_i64("SELECT count(*) FROM queue_position_locks", ())
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT count(*) FROM queue_overrides WHERE operation='membership_removed'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );

    if db.content_store().is_none() {
        assert!(db
            .set_private_content_store(std::sync::Arc::new(
                super::super::content_store::InMemoryContentStore::new()
            ))
            .is_ok());
    }
    db.write(|conn| {
        Box::pin(async move {
            super::super::queue_evidence::retire_membership_conn(
                conn,
                "in-another-database",
                "",
                NOW,
            )
            .await
        })
    })
    .await
    .unwrap();
    db.execute("INSERT INTO queue_overrides(id,execution_id,membership_id,actor_json,operation,comparison_ids_json,created_at) VALUES ('authored','in-another-database','','{}','move','[\"team-replay\"]',1)", ()).await.unwrap();
    db.execute("INSERT INTO queue_placement_jobs(id,kind,state,completed_at,last_rescore_started_at,decide_calls,payload,progress) VALUES ('throttle','rescore','completed',?1,?1,7,'{\"work\":true}','{\"cursor\":3}')", (NOW,)).await.unwrap();
    db.execute("INSERT INTO queue_placement_jobs(id,state,completed_at,summary_generation,payload) VALUES ('undelivered','completed',?1,1,'{\"summary\":true}')", (NOW,)).await.unwrap();
    db.execute(r#"INSERT INTO queue_placement_jobs(id,owner_key,kind,state,completed_at,summary_generation,summary_delivered_generation,payload) VALUES ('carrier','carrier-owner','rescore','completed',?1,1,1,'{"queue_summary":{"text":"placed"},"queue_notes":["premise may have changed"],"work":true}')"#, (NOW,)).await.unwrap();
    for kind in ["overlap", "premise"] {
        for membership in ["", "member"] {
            let id = format!("{kind}:{membership}");
            db.execute("INSERT INTO queue_placement_jobs(id,kind,execution_id,membership_id,state,completed_at,decide_calls,payload,progress) VALUES (?1,?2,?1,?3,'completed',?4,5,'{\"eligible\":5}','{\"cursor\":2}')", (id.clone(), kind, membership, NOW)).await.unwrap();
            db.execute("INSERT INTO queue_comparisons(id,job_id,execution_id,membership_id,scorer,payload,terminal_at) VALUES (?1,?1,?1,?2,'overlap','{\"result\":\"same\"}',?3)", (id.clone(), membership, NOW)).await.unwrap();
            db.execute("INSERT INTO queue_placement_jobs(id,kind,execution_id,membership_id,state,completed_at,summary_generation,payload) VALUES (?1,?2,?1,?3,'completed',?4,1,'{\"eligible\":5}')", (format!("undelivered:{id}"), kind, membership, NOW)).await.unwrap();
            db.execute("INSERT INTO queue_placement_jobs(id,kind,execution_id,membership_id,state,payload) VALUES (?1,?2,?1,?3,'pending','{\"eligible\":5}')", (format!("pending:{id}"), kind, membership)).await.unwrap();
        }
    }
    let baseline = r#"{"description_hash":"abc123","parent_issue_id":null,"parent_job_id":"owner","parent_thread_id":"thread","recorded_at":1800000000}"#;
    for (id, pending) in [("measured", 0), ("notes-pending", 1)] {
        db.execute("INSERT INTO queue_placement_jobs(id,kind,execution_id,state,completed_at,payload,progress) VALUES (?1,'overlap',?1,'completed',?2,json_object('measurement_baseline',json(?3),'floor',0.556,'effective_floor',0.556,'calibration','calibrated','linked',2,'eligible',5,'vectored',4,'unvectored',1,'filing_outcome',json_object('outcome','no_reply','pending',json('true'),'reason','deadline','recorded_at',1800000000),'notes_pending',?4,'active_candidates',json('[1]'),'notified',json('[2]')),'{\"cursor\":3}')", (id, NOW, baseline, pending)).await.unwrap();
    }
    db.execute("INSERT INTO queue_placement_jobs(id,kind,state,completed_at,payload) VALUES ('premise:no-issue','premise','completed',?1,json_object('skipped_no_issue',json('true'),'skip_reason','merge_without_issue'))", (NOW,)).await.unwrap();
    db.execute("INSERT INTO queue_placement_jobs(id,kind,state,completed_at,payload) VALUES ('reported','overlap','completed',?1,json_object('filing_outcome',json_object('outcome','answered','pending',json('false')),'reported_overlaps',json('[1]')))", (NOW,)).await.unwrap();
    db.execute("INSERT INTO queue_placement_jobs(id,kind,state,completed_at,payload) VALUES ('premise:missing-ref','premise','completed',?1,json_object('skipped',json('true'),'skip_reason','missing_pr_reference'))", (NOW,)).await.unwrap();
    let future = NOW + 40 * 86400;
    let changed = super::super::queue_evidence::maintain_page(&db, future, future - 30 * 86400)
        .await
        .unwrap();
    assert!(changed >= 14);
    assert_eq!(db.query_opt_i64("SELECT json_extract(payload,'$.reported_at_filing') FROM queue_placement_jobs WHERE id='reported' AND json_extract(payload,'$.passive_notice_recorded')=0 AND json_extract(payload,'$.notice_recorded')=1 AND json_type(payload,'$.reported_overlaps') IS NULL", ()).await.unwrap(), Some(1));
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.skip_reason') FROM queue_placement_jobs WHERE id='premise:missing-ref' AND json_extract(payload,'$.skipped')=1 AND operational_payload_pruned_at IS NOT NULL", ()).await.unwrap().as_deref(), Some("missing_pr_reference"));
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.skip_reason') FROM queue_placement_jobs WHERE id='premise:no-issue' AND json_extract(payload,'$.skipped_no_issue')=1 AND operational_payload_pruned_at IS NOT NULL", ()).await.unwrap().as_deref(), Some("merge_without_issue"));
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.measurement_baseline') FROM queue_placement_jobs WHERE id='measured' AND operational_payload_pruned_at IS NOT NULL AND progress='{}' AND json_type(payload,'$.active_candidates') IS NULL AND json_type(payload,'$.notified') IS NULL", ()).await.unwrap().as_deref(), Some(baseline));
    assert_eq!(db.query_opt_i64("SELECT json_extract(payload,'$.linked') FROM queue_placement_jobs WHERE id='measured' AND json_extract(payload,'$.filing_outcome.outcome')='no_reply' AND json_extract(payload,'$.reported_at_filing')=0 AND json_extract(payload,'$.passive_notice_recorded')=1 AND json_extract(payload,'$.floor')=0.556 AND json_extract(payload,'$.effective_floor')=0.556 AND json_extract(payload,'$.calibration')='calibrated' AND json_extract(payload,'$.notice_recorded')=1 AND json_extract(payload,'$.eligible')=5 AND json_extract(payload,'$.vectored')=4 AND json_extract(payload,'$.unvectored')=1", ()).await.unwrap(), Some(2));
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.filing_outcome.reason') FROM queue_placement_jobs WHERE id='measured' AND json_extract(payload,'$.filing_outcome.pending')=1", ()).await.unwrap().as_deref(), Some("deadline"));
    assert_eq!(db.query_opt_i64("SELECT json_extract(payload,'$.active_candidates[0]') FROM queue_placement_jobs WHERE id='notes-pending' AND operational_payload_pruned_at IS NULL AND json_extract(progress,'$.cursor')=3", ()).await.unwrap(), Some(1));
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.queue_notes[0]') FROM queue_placement_jobs WHERE id='carrier'", ()).await.unwrap().as_deref(), Some("premise may have changed"));
    for kind in ["overlap", "premise"] {
        for membership in ["", "member"] {
            let id = format!("{kind}:{membership}");
            assert_eq!(db.query_opt_i64("SELECT decide_calls FROM queue_placement_jobs WHERE id=?1 AND payload='{}' AND progress='{}' AND operational_payload_pruned_at IS NOT NULL", (id.clone(),)).await.unwrap(), Some(5));
            for prefix in ["pending", "undelivered"] {
                assert_eq!(db.query_opt_i64("SELECT json_extract(payload,'$.eligible') FROM queue_placement_jobs WHERE id=?1 AND operational_payload_pruned_at IS NULL", (format!("{prefix}:{id}"),)).await.unwrap(), Some(5));
            }
            let (payload, hash) = db
                .query_opt(
                    "SELECT payload,archive_hash FROM queue_comparisons WHERE id=?1",
                    (id,),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(payload, "{}");
            assert_eq!(
                super::super::queue_evidence::replay_payload(&db, &payload, Some(&hash))
                    .await
                    .unwrap(),
                r#"{"result":"same"}"#
            );
        }
    }
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.queue_summary.text') FROM queue_placement_jobs WHERE id='carrier' AND json_extract(payload,'$.work') IS NULL", ()).await.unwrap().as_deref(), Some("placed"));
    assert_eq!(
        super::super::queue_evidence::maintain_page(&db, future, future - 30 * 86400)
            .await
            .unwrap(),
        0,
        "retained carrier and pending notes must not be repeatedly selected"
    );
    db.execute("UPDATE queue_placement_jobs SET payload=json_set(payload,'$.notes_pending',0) WHERE id='notes-pending'", ()).await.unwrap();
    assert_eq!(
        super::super::queue_evidence::maintain_page(&db, future, future - 30 * 86400)
            .await
            .unwrap(),
        1,
        "reconciled notes release operational evidence for pruning"
    );
    assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.measurement_baseline') FROM queue_placement_jobs WHERE id='notes-pending' AND operational_payload_pruned_at IS NOT NULL AND progress='{}' AND json_type(payload,'$.active_candidates') IS NULL", ()).await.unwrap().as_deref(), Some(baseline));
    let (payload, hash) = db
        .query_opt(
            "SELECT payload,archive_hash FROM queue_comparisons WHERE id='team-replay'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload, "{}");
    assert_eq!(
        super::super::queue_evidence::replay_payload(&db, &payload, Some(&hash))
            .await
            .unwrap(),
        "{\"input\":\"team\"}"
    );
    assert_eq!(db.query_opt_i64("SELECT count(*) FROM queue_overrides WHERE id='authored' AND comparison_ids_json='[\"team-replay\"]'", ()).await.unwrap(), Some(1));
    assert_eq!(db.query_opt_i64("SELECT decide_calls FROM queue_placement_jobs WHERE id='throttle' AND payload='{}' AND progress='{}' AND last_rescore_started_at IS NOT NULL", ()).await.unwrap(), Some(7));
    assert_eq!(
        db.query_opt_i64(
            "SELECT count(*) FROM queue_placement_jobs WHERE id='undelivered' AND payload != '{}'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );

    db.execute("INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('gated-resolved-issue','p',40,'Gated','active',1,1)", ()).await.unwrap();
    for (n, id) in [
        "gated-live",
        "gated-resolved",
        "gated-superseded",
        "gated-withdrawn",
        "gated-complete",
        "gated-failed",
        "gated-cancelled",
    ]
    .into_iter()
    .enumerate()
    {
        let issue = if id == "gated-resolved" {
            "gated-resolved-issue".to_string()
        } else {
            let issue = format!("{id}-issue");
            db.execute("INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES(?1,\'p\',?2,\'Gated\',\'active\',1,1)", (issue.clone(), 41 + n as i64)).await.unwrap();
            issue
        };
        db.execute("INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at) VALUES(?1,'r',?2,'p','held',1)", (id, issue)).await.unwrap();
        db.execute("INSERT INTO execution_gates(id,execution_id,seq,predicate_json,created_at) VALUES(?1,?1,0,'{}',1)", (id,)).await.unwrap();
    }
    for table in ["queue_placements", "queue_comparisons"] {
        for n in 0..40 {
            db.execute(format!("INSERT INTO {table}(id,execution_id,membership_id,payload) VALUES(?1,'gated-live','','{{}}')"), (format!("gated-live-{n}"),)).await.unwrap();
        }
        for id in [
            "gated-resolved",
            "gated-superseded",
            "gated-withdrawn",
            "gated-complete",
            "gated-failed",
            "gated-cancelled",
            "gated-unknown",
        ] {
            db.execute(format!("INSERT INTO {table}(id,execution_id,membership_id,payload) VALUES(?1,?1,'','{{}}')"), (id,)).await.unwrap();
        }
    }
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM run_queue WHERE execution_id LIKE 'gated-%'"
        )
        .await,
        0
    );
    let mut state = EvictorState::default();
    let before = run_rules(
        &db,
        future,
        UNBOUNDED,
        &mut state,
        &[Eviction::QueueEvidence],
    )
    .await;
    assert!(before.rules[0].finished, "{before:?}");
    for table in ["queue_placements", "queue_comparisons"] {
        assert_eq!(db.query_opt_i64(format!("SELECT count(*) FROM {table} WHERE id LIKE 'gated-%' AND terminal_at IS NOT NULL"), ()).await.unwrap(), Some(0));
    }
    db.execute(
        "UPDATE issues SET status='closed',closed_at=?1 WHERE id='gated-resolved-issue'",
        (NOW,),
    )
    .await
    .unwrap();
    for lifecycle in ["superseded", "withdrawn"] {
        db.execute(
            "UPDATE executions SET lifecycle=?2,completed_at=?3 WHERE id=?1",
            (format!("gated-{lifecycle}"), lifecycle, NOW),
        )
        .await
        .unwrap();
    }
    for status in ["complete", "failed", "cancelled"] {
        db.execute(
            "UPDATE executions SET status=?2,completed_at=?3 WHERE id=?1",
            (format!("gated-{status}"), status, NOW),
        )
        .await
        .unwrap();
    }
    let after = run_rules(
        &db,
        future,
        UNBOUNDED,
        &mut state,
        &[Eviction::QueueEvidence],
    )
    .await;
    assert!(after.rules[0].finished, "{after:?}");
    for n in 0..65 {
        db.execute("INSERT INTO queue_placements(id,execution_id,membership_id,payload) VALUES(?1,'gated-complete','','{}')", (format!("resume-{n}"),)).await.unwrap();
    }
    let tiny = EvictorBudget {
        pass_rows: 1,
        ..UNBOUNDED
    };
    let first = run_rules(&db, future, tiny, &mut state, &[Eviction::QueueEvidence]).await;
    assert_eq!(first.end, PassEnd::RowBudget, "{first:?}");
    let retired = count(&db, "SELECT count(*) FROM queue_placements WHERE id LIKE 'resume-%' AND terminal_at IS NOT NULL").await;
    assert!(retired > 0 && retired < 65);
    let second = run_rules(&db, future, tiny, &mut state, &[Eviction::QueueEvidence]).await;
    assert_eq!(second.end, PassEnd::RowBudget, "{second:?}");
    assert!(count(&db, "SELECT count(*) FROM queue_placements WHERE id LIKE 'resume-%' AND terminal_at IS NOT NULL").await > retired);
    let mut finished = false;
    for _ in 0..12 {
        let resumed = run_rules(&db, future, tiny, &mut state, &[Eviction::QueueEvidence]).await;
        if resumed.rules[0].finished {
            finished = true;
            break;
        }
    }
    assert!(
        finished,
        "small passes must eventually finish retirement and archival"
    );
    assert_eq!(count(&db, "SELECT count(*) FROM queue_placements WHERE id LIKE 'resume-%' AND archive_hash IS NOT NULL").await, 65);
    for table in ["queue_placements", "queue_comparisons"] {
        assert_eq!(db.query_opt_i64(format!("SELECT count(*) FROM {table} WHERE id LIKE 'gated-%' AND terminal_at=?1 AND archive_hash IS NOT NULL"), (NOW,)).await.unwrap(), Some(6));
        assert_eq!(db.query_opt_i64(format!("SELECT count(*) FROM {table} WHERE id LIKE 'gated-%' AND terminal_at IS NULL AND archive_hash IS NULL"), ()).await.unwrap(), Some(41));
    }
}

#[tokio::test]
async fn resolution_cleanups_go_once_their_subject_is_gone() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let (old, recent) = (NOW - 2 * HOUR, NOW - HOUR / 6);
    db.execute_script(format!(
        "INSERT INTO resolution_cleanups (kind,subject_id,run_id,resolution,resolution_generation,token,recorded_at)
             VALUES ('issue','i',NULL,'merged',1,'k1',{old}),
                    ('issue','deleted-issue',NULL,'merged',1,'k2',{old}),
                    ('issue','deleted-just-now',NULL,'closed',1,'k3',{recent}),
                    ('calls','t','r','closed',NULL,NULL,{old}),
                    ('calls','deleted-turn','r','closed',NULL,NULL,{old});"
    ))
    .await
    .unwrap();

    let report = run(&db, UNBOUNDED, &[Eviction::GoneResolutionCleanups]).await;

    assert_eq!(report.rules[0].rows, 2, "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT kind || ':' || subject_id FROM resolution_cleanups ORDER BY 1"
        )
        .await,
        ["calls:t", "issue:deleted-just-now", "issue:i"]
    );
}

#[tokio::test]
async fn ended_pin_moves_go_after_a_week_once_their_candidate_is_gone() {
    let (_temp, db) = private_db().await;
    let (old, recent) = (NOW_MS - 8 * DAY_MS, NOW_MS - DAY_MS);
    let moves = [
        ("moved-old", "moved", Some(old), "removed-1"),
        ("failed-old", "failed", Some(old), "removed-2"),
        (
            "failed-old-candidate-left",
            "failed",
            Some(old),
            "left-behind",
        ),
        ("failed-recent", "failed", Some(recent), "removed-3"),
        ("verifying", "verifying", None, "removed-4"),
    ];
    db.execute(
        "INSERT INTO inference_profiles (id, source, body_json, created_at, updated_at)
         VALUES ('left-behind', 'cairn', '{}', 0, 0)",
        (),
    )
    .await
    .unwrap();
    for (id, state, finished_at, candidate) in moves {
        db.execute(
            "INSERT INTO inference_pin_moves (id, profile_id, candidate_id, pool_id, template_id,
                 from_engine, to_engine, profile_digest, candidate_digest, surface_digest,
                 governed, state, started_at, finished_at)
             VALUES (?1, ?1, ?2, 'pool', 'template', 'a', 'b', 'd', 'd', 'd', 0, ?3, ?4, ?5)",
            (
                id.to_string(),
                candidate.to_string(),
                state.to_string(),
                old - DAY_MS,
                finished_at.map_or(Value::Null, Value::Integer),
            ),
        )
        .await
        .unwrap();
    }

    let report = run(&db, UNBOUNDED, &[Eviction::EndedPinMoves]).await;

    assert_eq!(report.rules[0].rows, 2, "{report}");
    assert_eq!(
        ids(&db, "SELECT id FROM inference_pin_moves ORDER BY id").await,
        ["failed-old-candidate-left", "failed-recent", "verifying"]
    );
}

fn watchdog_eviction() -> Eviction {
    match retention_for("codex_watchdog_lifecycle").unwrap().rule {
        Retention::Evict(rule) => rule,
        other => panic!("watchdog lifecycle must be evicted, got {other:?}"),
    }
}

async fn insert_watchdog(db: &LocalDb, id: &str, kind: &str, created_at: i64) {
    db.execute(
        "INSERT INTO codex_watchdog_lifecycle
            (id, run_id, session_id, provider_turn_id, generation, kind, created_at)
         VALUES (?1, 'r', 's', 'provider-turn', 'generation', ?2, ?3)",
        (id.to_string(), kind.to_string(), created_at),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn watchdog_lifecycle_uses_seven_days_for_noise_and_thirty_for_recovery() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let recovery = [
        "expired",
        "heartbeat",
        "worker_panicked",
        "worker_exited_unexpectedly",
        "recovery_claimed",
        "successor_reserved",
        "successor_started",
        "successor_failed",
        "terminalization_succeeded",
        "terminalization_failed",
    ];
    for (days, suffix) in [(31, "old"), (30, "boundary"), (8, "kept")] {
        for kind in recovery {
            insert_watchdog(&db, &format!("{kind}-{suffix}"), kind, NOW - days * DAY_S).await;
        }
    }
    for kind in ["phase_transition", "armed", "disarmed"] {
        for (days, suffix) in [(8, "old"), (7, "boundary"), (6, "kept")] {
            insert_watchdog(&db, &format!("{kind}-{suffix}"), kind, NOW - days * DAY_S).await;
        }
    }
    insert_watchdog(&db, "budget-window", "successor_reserved", NOW - 29 * 60).await;

    let report = run(&db, UNBOUNDED, &[watchdog_eviction()]).await;

    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert!(report.rules[0].finished, "{report}");
    assert_eq!(report.rows(), recovery.len() + 3, "{report}");
    let remaining = ids(&db, "SELECT id FROM codex_watchdog_lifecycle ORDER BY id").await;
    assert_eq!(remaining.len(), 2 * recovery.len() + 7);
    assert!(remaining.iter().all(|id| !id.ends_with("-old")));
    assert!(remaining.contains(&"budget-window".to_string()));
}

#[tokio::test]
async fn watchdog_lifecycle_backlog_is_deleted_in_bounded_pages_and_passes() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    let kept = PAGE_ROWS + 3;
    let expired = 3 * PAGE_ROWS + 17;
    db.write(move |conn| {
        Box::pin(async move {
            for index in 0..kept + expired {
                conn.execute(
                    "INSERT INTO codex_watchdog_lifecycle
                        (id, run_id, session_id, provider_turn_id, generation, kind, created_at)
                     VALUES (?1, 'r', 's', 'provider-turn', 'generation', ?2, ?3)",
                    (
                        format!("watchdog-{index}"),
                        if index < kept {
                            "expired"
                        } else {
                            "phase_transition"
                        },
                        NOW - 8 * DAY_S,
                    ),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();

    let rule = watchdog_eviction();
    let budget = EvictorBudget {
        pass_rows: PAGE_ROWS,
        ..UNBOUNDED
    };
    let mut state = EvictorState::default();
    let mut deleted = 0;
    for pass in 0..4 {
        let report = run_rules(&db, NOW, budget, &mut state, &[rule]).await;
        assert_eq!(
            report.end,
            if pass < 3 {
                PassEnd::RowBudget
            } else {
                PassEnd::Complete
            },
            "{report}"
        );
        assert!(report.rules[0].error.is_none(), "{report}");
        assert!(report.rules[0].max_page_rows <= PAGE_ROWS, "{report}");
        deleted += report.rows();
    }
    assert_eq!(deleted, expired);
    assert_eq!(
        count(&db, "SELECT count(*) FROM codex_watchdog_lifecycle").await,
        kept as i64
    );
}

#[tokio::test]
async fn watchdog_lifecycle_finds_old_rows_behind_a_full_page_of_recent_insertions() {
    let (_temp, db) = private_db().await;
    seed_wait_owners(&db).await;
    db.write(|conn| {
        Box::pin(async move {
            for index in 0..PAGE_ROWS + 1 {
                conn.execute(
                    "INSERT INTO codex_watchdog_lifecycle
                        (id, run_id, session_id, provider_turn_id, generation, kind, created_at)
                     VALUES (?1, 'r', 's', 'provider-turn', 'generation', 'armed', ?2)",
                    (format!("recent-{index}"), NOW),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    insert_watchdog(&db, "late-routine", "phase_transition", NOW - 8 * DAY_S).await;
    insert_watchdog(&db, "late-recovery", "expired", NOW - 31 * DAY_S).await;

    let report = run(&db, UNBOUNDED, &[watchdog_eviction()]).await;

    assert_eq!(report.end, PassEnd::Complete, "{report}");
    assert_eq!(report.rows(), 2, "{report}");
    assert_eq!(
        count(&db, "SELECT count(*) FROM codex_watchdog_lifecycle").await,
        (PAGE_ROWS + 1) as i64,
    );
}

async fn insert_queue(
    db: &LocalDb,
    entry: &str,
    sequence: i64,
    incarnation: &str,
    state: &str,
    created_at_ms: i64,
) {
    insert_queue_scored(db, entry, sequence, state, created_at_ms, "{}", incarnation).await;
}

async fn insert_queue_scored(
    db: &LocalDb,
    entry: &str,
    sequence: i64,
    state: &str,
    created_at_ms: i64,
    scoring: &str,
    incarnation: &str,
) {
    db.execute(
        "INSERT INTO execution_queue (event_id, entry_id, sequence, runner_incarnation, request_id,
             attempt_id, project_id, state, constraints_json, scoring_json, horizon_unix_ms, created_at)
         VALUES (?1, ?2, ?3, ?4, ?2, 'attempt', 'p', ?5, '{}', ?7, 0, ?6)",
        (
            format!("{entry}:{sequence}"),
            entry.to_string(),
            sequence,
            incarnation.to_string(),
            state.to_string(),
            created_at_ms,
            scoring.to_string(),
        ),
    )
    .await
    .unwrap();
}

async fn insert_entry(
    db: &LocalDb,
    entry: &str,
    incarnation: &str,
    states: &[&str],
    created_at_ms: i64,
) {
    for (sequence, state) in states.iter().enumerate() {
        insert_queue(
            db,
            entry,
            sequence as i64,
            incarnation,
            state,
            created_at_ms,
        )
        .await;
    }
}

async fn close_incarnation(db: &LocalDb, incarnation: &str, closed_by: &str) {
    db.execute(
        "INSERT INTO execution_queue_closed_incarnations
             (runner_incarnation, closed_by, expired_entries, closed_at) VALUES (?1, ?2, 0, 0)",
        (incarnation.to_string(), closed_by.to_string()),
    )
    .await
    .unwrap();
}

async fn queue_entries(db: &LocalDb) -> Vec<String> {
    ids(
        db,
        "SELECT DISTINCT entry_id FROM execution_queue ORDER BY entry_id",
    )
    .await
}

async fn markers(db: &LocalDb) -> Vec<String> {
    ids(
        db,
        "SELECT runner_incarnation FROM execution_queue_closed_incarnations \
         ORDER BY runner_incarnation",
    )
    .await
}

#[tokio::test]
async fn settled_queue_entries_go_a_week_after_they_end_and_live_ones_never_do() {
    use crate::storage::log_census::{attribute, LogDecoder, Pending, SchemaMap, SchemaRow};

    let (_temp, db) = private_db().await;
    let fold = db
        .checkpoint(
            4,
            Duration::ZERO,
            crate::storage::DrainBudget::fixed(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert!(fold.succeeded(), "{fold}");
    let schema = {
        let conn = db.connect().await.unwrap();
        let mut rows = conn
            .query(
                "SELECT type, name, tbl_name, rootpage FROM sqlite_schema
                 WHERE tbl_name = 'execution_queue' AND rootpage <> 0",
                (),
            )
            .await
            .unwrap();
        let mut schema = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            schema.push(SchemaRow(
                row.get::<String>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<String>(2).unwrap(),
                row.get::<i64>(3).unwrap(),
            ));
        }
        SchemaMap::new([schema])
    };
    let queue_log = || {
        let mut decoder = LogDecoder::new();
        let bytes = std::fs::read(db.logical_log_path()).unwrap();
        assert_eq!(decoder.feed(&bytes, 0).unwrap(), Pending::None);
        attribute(&decoder.into_tally(), &schema, 0)
            .tables
            .into_iter()
            .find(|table| table.table == "execution_queue")
            .unwrap()
    };
    let old = NOW_MS - 8 * DAY_MS;
    let recent = NOW_MS - 2 * DAY_MS;
    close_incarnation(&db, "runner-1", "runner-2").await;
    let r1 = "runner-1";
    insert_entry(
        &db,
        "r1-completed",
        r1,
        &["queued", "offered", "claimed", "completed"],
        old,
    )
    .await;
    insert_entry(&db, "r1-cancelled", r1, &["queued", "cancelled"], old).await;
    insert_entry(&db, "admission-refusal:r1", r1, &["completed"], old).await;
    insert_entry(&db, "r1-expired", r1, &["queued", "offered"], old).await;
    insert_queue(&db, "r1-expired", 2, "runner-2", "expired", old).await;
    insert_entry(&db, "r1-open", r1, &["queued", "offered"], old).await;
    insert_entry(&db, "r2-recent", "runner-2", &["queued"], old).await;
    insert_queue(&db, "r2-recent", 1, "runner-2", "completed", recent).await;
    insert_entry(
        &db,
        "r2-live",
        "runner-2",
        &["queued", "offered", "claimed"],
        old,
    )
    .await;

    assert!(db
        .execute(
            "INSERT INTO execution_queue (event_id, entry_id, sequence, runner_incarnation,
                 request_id, attempt_id, project_id, state, constraints_json, scoring_json,
                 horizon_unix_ms, created_at)
             SELECT 'different-event', entry_id, sequence, runner_incarnation, request_id,
                 attempt_id, project_id, state, constraints_json, scoring_json,
                 horizon_unix_ms, created_at
             FROM execution_queue WHERE event_id = 'r1-completed:0'",
            (),
        )
        .await
        .is_err());

    let appended = queue_log();
    assert_eq!((appended.upserts, appended.deletes), (17, 0));
    assert_eq!(appended.index_ops, 5 * appended.upserts);

    let report = run(&db, UNBOUNDED, &[Eviction::SettledQueueEntries]).await;

    let rule = &report.rules[0];
    assert!(rule.finished, "{rule:?}");
    assert_eq!(rule.rows, 4 + 2 + 1 + 3, "{rule:?}");
    let pruned = queue_log();
    assert_eq!((pruned.upserts, pruned.deletes), (17, 10));
    assert_eq!(pruned.index_ops - appended.index_ops, 5 * pruned.deletes);
    assert_eq!(
        queue_entries(&db).await,
        vec!["r1-open", "r2-live", "r2-recent"]
    );
    assert_eq!(
        count(&db, "SELECT count(*) FROM execution_queue").await,
        2 + 3 + 2
    );
    assert_eq!(markers(&db).await, vec!["runner-1"]);
}

#[tokio::test]
async fn a_large_settled_entry_is_deleted_over_pages_terminal_row_last() {
    let (_temp, db) = private_db().await;
    let old = NOW_MS - 8 * DAY_MS;
    let mut states = vec!["queued"; 199];
    states.push("completed");
    insert_entry(&db, "big", "runner-1", &states, old).await;

    let mut cursor = Cursor::default();
    let mut pages = 0;
    loop {
        let page = Eviction::SettledQueueEntries
            .page(&db, NOW, &mut cursor)
            .await
            .unwrap();
        assert!(page.rows <= QUEUE_PAGE_ROWS, "{page:?}");
        if page.rows > 0 {
            pages += 1;
        }
        let left = count(&db, "SELECT count(*) FROM execution_queue").await;
        let terminal = count(
            &db,
            "SELECT count(*) FROM execution_queue WHERE state = 'completed'",
        )
        .await;
        assert_eq!(terminal, i64::from(left > 0), "{left} rows left");
        if page.done {
            break;
        }
        assert!(pages <= 200, "the walk does not end");
    }
    assert_eq!(pages, 200_usize.div_ceil(QUEUE_PAGE_ROWS));
    assert_eq!(count(&db, "SELECT count(*) FROM execution_queue").await, 0);
}

#[tokio::test]
async fn a_page_of_large_journal_rows_stops_at_its_byte_budget() {
    let (_temp, db) = private_db().await;
    let old = NOW_MS - 8 * DAY_MS;
    let megabyte = "x".repeat(1_000_000);
    for sequence in 0..10 {
        insert_queue_scored(&db, "wide", sequence, "queued", old, &megabyte, "r").await;
    }
    insert_queue(&db, "wide", 10, "r", "completed", old).await;
    let huge = "x".repeat(5_000_000);
    insert_queue_scored(&db, "huge", 0, "completed", old, &huge, "r").await;

    let mut cursor = Cursor::default();
    let mut pages = Vec::new();
    loop {
        let page = Eviction::SettledQueueEntries
            .page(&db, NOW, &mut cursor)
            .await
            .unwrap();
        if page.rows > 0 {
            pages.push((page.rows, page.bytes));
        }
        if page.done {
            break;
        }
        assert!(pages.len() <= 20, "the walk does not end: {pages:?}");
    }
    let rows: Vec<usize> = pages.iter().map(|(rows, _)| *rows).collect();
    assert_eq!(rows, vec![4, 4, 3, 1], "{pages:?}");
    for (rows, bytes) in &pages[..3] {
        assert!(*bytes <= QUEUE_PAGE_BYTES as u64, "{rows} rows, {bytes} B");
    }
    assert!(pages[3].1 >= 5_000_000);
    assert_eq!(count(&db, "SELECT count(*) FROM execution_queue").await, 0);

    let report = run(&db, UNBOUNDED, &[Eviction::SettledQueueEntries]).await;
    assert_eq!(report.rules[0].bytes, 0);
    assert_eq!(report.to_json()["rules"][0]["bytes"], 0);
}

#[tokio::test]
async fn a_closed_incarnation_marker_goes_only_once_its_rows_are_gone() {
    let (_temp, db) = private_db().await;
    let old = NOW_MS - 8 * DAY_MS;
    let recent = NOW_MS - 2 * DAY_MS;
    close_incarnation(&db, "runner-0", "runner-1").await;
    close_incarnation(&db, "runner-1", "runner-2").await;
    insert_entry(&db, "old", "runner-1", &["queued", "completed"], old).await;
    insert_entry(&db, "recent", "runner-1", &["queued", "completed"], recent).await;
    insert_entry(&db, "running", "runner-2", &["queued"], old).await;

    run(&db, UNBOUNDED, &[Eviction::SettledQueueEntries]).await;
    assert_eq!(queue_entries(&db).await, vec!["recent", "running"]);
    assert_eq!(markers(&db).await, vec!["runner-1"]);

    let later = NOW + 7 * 24 * HOUR;
    let mut state = EvictorState::default();
    let rules = [Eviction::SettledQueueEntries];
    run_rules(&db, later, UNBOUNDED, &mut state, &rules).await;
    assert_eq!(queue_entries(&db).await, vec!["running"]);
    assert_eq!(markers(&db).await, vec!["runner-1"]);
    run_rules(&db, later, UNBOUNDED, &mut state, &rules).await;
    assert_eq!(queue_entries(&db).await, vec!["running"]);
    assert_eq!(markers(&db).await, Vec::<String>::new());
}

async fn insert_observation(db: &LocalDb, id: &str) {
    db.execute(
        "INSERT INTO check_result_observations (id, project_id, commit_sha, tree_hash, check_name,
             input_hash, environment_fingerprint, exit_code, verdict, complete, reusable,
             parser_version, result_schema_version, ran_at, duration_ms, cadence, output_tail)
         VALUES (?1, 'p', 'c', 't', 'rust-tests', 'i', 'env', 0, 'passed', 1, 1, 1, 1, 1, 1, 'main', '')",
        (id.to_string(),),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_plain_pass_backlog_walk_crosses_sparse_history_and_then_stays_done() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    insert_observation(&db, "obs-old").await;
    insert_observation(&db, "obs-new").await;
    let gap = 3 * check_passes::BACKLOG_WINDOW_ROWIDS;
    let plain_new = check_passes::BACKLOG_PAGE_ROWS + 100;
    let mut script = format!(
        "INSERT INTO check_test_results
             (rowid, observation_id, test_id, status, duration_ms, attempt_count, flaky,
              failure_excerpt, started_offset_ms)
         VALUES (5, 'obs-old', 'kept-failed', 'failed', 9, 1, 0, 'boom', 3),
                (10, 'obs-old', 'old-pass', 'passed', 120, 1, 0, NULL, NULL),
                ({gap}, 'obs-old', 'kept-skip', 'skipped', NULL, 1, 0, NULL, NULL);
         INSERT INTO check_test_results
             (rowid, observation_id, test_id, status, duration_ms, attempt_count, flaky)
         VALUES "
    );
    let values: Vec<String> = (1..=plain_new)
        .map(|n| {
            format!(
                "({}, 'obs-new', 'new-{n:04}', 'passed', 40, 1, 0)",
                gap + n as i64
            )
        })
        .collect();
    script.push_str(&values.join(","));
    script.push(';');
    db.execute_script(script).await.unwrap();

    let mut pages = Vec::new();
    loop {
        let page = check_passes::fold_backlog_page(&db).await.unwrap();
        assert!(page.folded <= page.rows_asked, "{page:?}");
        assert!(
            page.rows_asked <= check_passes::BACKLOG_PAGE_ROWS,
            "{page:?}"
        );
        pages.push(page.folded);
        if page.completed {
            break;
        }
        assert!(pages.len() < 30, "the walk ends: {pages:?}");
    }
    assert_eq!(pages[..3], [1, 0, 0], "{pages:?}");
    assert_eq!(pages.iter().sum::<usize>(), plain_new + 1);

    let kept = db
        .query_all(
            "SELECT rowid, test_id, status, duration_ms, failure_excerpt, started_offset_ms
               FROM check_test_results ORDER BY rowid",
            (),
            |row| {
                Ok((
                    row.i64(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.opt_i64(3)?,
                    row.opt_text(4)?,
                    row.opt_i64(5)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        kept,
        vec![
            (
                5,
                "kept-failed".into(),
                "failed".into(),
                Some(9),
                Some("boom".into()),
                Some(3)
            ),
            (gap, "kept-skip".into(), "skipped".into(), None, None, None),
        ],
        "a failed or skipped row is kept unchanged"
    );
    let placed = where_tests_are(&db, "obs-new").await;
    assert_eq!(placed.len(), plain_new);
    assert!(placed.values().all(|(row, pass)| !row && *pass));
    let old = db
        .read(|conn| Box::pin(async move { check_passes::plain_passes_of(conn, "obs-old").await }))
        .await
        .unwrap();
    assert_eq!(old.len(), 1);
    let duration = old[0].duration_ms.unwrap();
    assert!((110..=130).contains(&duration), "{duration} ms");

    let state = check_passes::backlog_state(&db).await.unwrap();
    assert!(state.completed);
    assert_eq!(state.folded, plain_new as i64 + 1);
    assert_eq!(state.pages, pages.len() as i64);
    assert!(
        state.max_hold_ms >= 0 && state.resume_at.is_none(),
        "{state:?}"
    );

    db.execute(
        "INSERT INTO check_test_results (observation_id, test_id, status, attempt_count, flaky)
         VALUES ('obs-old', 'late', 'passed', 1, 0)",
        (),
    )
    .await
    .unwrap();
    let again = check_passes::fold_backlog_page(&db).await.unwrap();
    assert!(again.completed && again.folded == 0, "{again:?}");
    assert_eq!(check_passes::backlog_state(&db).await.unwrap(), state);
}

#[tokio::test]
async fn a_stalled_backlog_walk_waits_out_its_pause_then_resumes() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    insert_observation(&db, "obs").await;
    db.execute_script(
        "INSERT INTO check_test_results (observation_id, test_id, status, duration_ms, attempt_count, flaky)
         VALUES ('obs', 'a', 'passed', 5, 1, 0), ('obs', 'b', 'passed', 5, 1, 0);
         UPDATE check_pass_backlog_state SET resume_at = unixepoch() + 600;",
    )
    .await
    .unwrap();
    let paused = check_passes::fold_backlog_page(&db).await.unwrap();
    assert!(
        paused.paused && !paused.completed && paused.folded == 0,
        "{paused:?}"
    );
    let report = run(&db, UNBOUNDED, &[Eviction::PlainPassTestResults]).await;
    assert_eq!(report.rows(), 0, "{report}");
    assert!(report.rules[0].finished, "{report}");

    db.execute(
        "UPDATE check_pass_backlog_state SET resume_at = unixepoch() - 1",
        (),
    )
    .await
    .unwrap();
    let page = check_passes::fold_backlog_page(&db).await.unwrap();
    assert_eq!((page.folded, page.paused), (2, false), "{page:?}");
    let state = check_passes::backlog_state(&db).await.unwrap();
    assert_eq!(state.resume_at, None, "a page that did not stall clears it");
}

async fn where_tests_are(
    db: &LocalDb,
    observation: &'static str,
) -> BTreeMap<String, (bool, bool)> {
    let mut placed: BTreeMap<String, (bool, bool)> = BTreeMap::new();
    let rows = db
        .query_all(
            "SELECT test_id FROM check_test_results WHERE observation_id = ?1",
            (observation,),
            |row| row.text(0),
        )
        .await
        .unwrap();
    for test in rows {
        placed.entry(test).or_default().0 = true;
    }
    let passes = db
        .read(move |conn| {
            Box::pin(async move { check_passes::plain_passes_of(conn, observation).await })
        })
        .await
        .unwrap();
    for pass in passes {
        placed.entry(pass.test_id).or_default().1 = true;
    }
    placed
}

#[tokio::test]
async fn plain_pass_rows_fold_into_pass_sets_within_the_budget_and_resume() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    insert_observation(&db, "obs-a").await;
    insert_observation(&db, "obs-b").await;
    let plain_a = 2 * PAGE_ROWS + 7;
    let plain_b = 5;
    db.write(move |conn| {
        Box::pin(async move {
            for (observation, count) in [("obs-a", plain_a), ("obs-b", plain_b)] {
                for index in 0..count {
                    conn.execute(
                        "INSERT INTO check_test_results
                             (observation_id, test_id, status, duration_ms, attempt_count, flaky)
                         VALUES (?1, ?2, 'passed', ?3, 1, 0)",
                        (observation, format!("t{index:04}"), index as i64 * 10),
                    )
                    .await?;
                }
            }
            conn.execute(
                "INSERT INTO check_test_results
                     (observation_id, test_id, status, attempt_count, flaky, failure_excerpt, skip_reason)
                 VALUES ('obs-a', 'z-failed', 'failed', 1, 0, 'boom', NULL),
                        ('obs-a', 'z-flaky', 'passed', 2, 1, NULL, NULL),
                        ('obs-a', 'z-retried', 'passed', 2, 0, NULL, NULL),
                        ('obs-a', 'z-skipped', 'skipped', NULL, 0, NULL, 'jj-unavailable')",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let tests_before = where_tests_are(&db, "obs-a").await;
    assert_eq!(tests_before.len(), plain_a + 4);

    let budget = EvictorBudget {
        pass_rows: PAGE_ROWS,
        ..UNBOUNDED
    };
    let rule = [Eviction::PlainPassTestResults];
    let mut state = EvictorState::default();
    let plain_left = || {
        count(
            &db,
            "SELECT COUNT(*) FROM check_test_results
              WHERE status = 'passed' AND flaky = 0 AND attempt_count = 1",
        )
    };
    let mut folded = Vec::new();
    for pass in 0..3 {
        // WHY: a page whose write runs slow shrinks the next one, so an unpinned size makes the pass count depend on host load.
        db.execute(
            "UPDATE check_pass_backlog_state SET page_rows = ?1",
            (PAGE_ROWS as i64,),
        )
        .await
        .unwrap();
        let report = run_rules(&db, NOW, budget, &mut state, &rule).await;
        assert!(report.rules[0].error.is_none(), "{report}");
        assert!(report.rules[0].max_page_rows <= PAGE_ROWS, "{report}");
        let expected_end = if pass < 2 {
            PassEnd::RowBudget
        } else {
            PassEnd::Complete
        };
        assert_eq!(report.end, expected_end, "pass {pass}: {report}");
        folded.push(report.rows());
        let placed = where_tests_are(&db, "obs-a").await;
        assert_eq!(
            placed.keys().collect::<Vec<_>>(),
            tests_before.keys().collect::<Vec<_>>(),
            "pass {pass}: no test is lost"
        );
        assert!(
            placed.values().all(|(row, pass)| row != pass),
            "pass {pass}: every test is a row or a plain pass, never both"
        );
    }
    assert_eq!(
        folded,
        vec![PAGE_ROWS, PAGE_ROWS, plain_a + plain_b - 2 * PAGE_ROWS]
    );
    assert_eq!(plain_left().await, 0);
    assert_eq!(
        ids(
            &db,
            "SELECT test_id FROM check_test_results ORDER BY test_id"
        )
        .await,
        vec!["z-failed", "z-flaky", "z-retried", "z-skipped"]
    );
    assert_eq!(
        count(
            &db,
            "SELECT passed FROM check_observation_passes WHERE observation_id = 'obs-a'"
        )
        .await,
        plain_a as i64
    );
    assert_eq!(
        count(
            &db,
            "SELECT passed FROM check_observation_passes WHERE observation_id = 'obs-b'"
        )
        .await,
        plain_b as i64
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_test_roster").await,
        plain_a as i64
    );
    let passes = db
        .read(|conn| Box::pin(async move { check_passes::plain_passes_of(conn, "obs-a").await }))
        .await
        .unwrap();
    for pass in &passes {
        let index: i64 = pass.test_id[1..].parse().unwrap();
        let back = pass.duration_ms.unwrap() as f64;
        let recorded = (index * 10) as f64;
        assert!(
            (back - recorded).abs() <= 0.06 * (1.0 + recorded),
            "{}: {recorded} ms read back as {back}",
            pass.test_id
        );
    }

    let report = run_rules(&db, NOW, budget, &mut state, &rule).await;
    assert_eq!(
        (report.end, report.rows()),
        (PassEnd::Complete, 0),
        "{report}"
    );
}

async fn seed_past_age(db: &LocalDb, eviction: Eviction) {
    let old = NOW - 3 * 24 * HOUR;
    let days = |n: i64| NOW - n * DAY_S;
    match eviction {
        Eviction::OrphanedInlineContent => {
            db.execute(
                "INSERT INTO cas_cache(hash, content, fetched_at, managed) VALUES ('old', x'01', ?1, 1)",
                (old,),
            )
            .await
            .unwrap();
        }
        Eviction::WatchdogLifecycle => {
            seed_wait_owners(db).await;
            insert_watchdog(db, "watchdog-old", "phase_transition", days(8)).await;
        }
        Eviction::DoneOutbox => insert_outbox(db, "done-old", "done", old, days(2)).await,
        Eviction::TerminalStreams => {
            seed_owners(db).await;
            insert_stream(db, "finalized-old", "finalized", old, Some(old), 1).await;
        }
        Eviction::InvalidatedCodemaps => {
            seed_owners(db).await;
            insert_codemap(db, "invalidated-old", old, Some(old)).await;
            insert_codemap(db, "invalidated-newest", old + 1, Some(old)).await;
        }
        Eviction::SupersededArcVersions => {
            seed_owners(db).await;
            for version in 1..=6i64 {
                let parent = (version > 1).then(|| format!("arc-{}", version - 1));
                db.execute(
                    "INSERT INTO artifacts (id, job_id, artifact_type, data, version, parent_version_id, output_name, created_at, updated_at)
                     VALUES (?1, 'j', 'arc', '{}', ?2, ?3, 'arc', 1, 1)",
                    (format!("arc-{version}"), version, parent),
                )
                .await
                .unwrap();
            }
        }
        Eviction::AppliedSearchOutbox => db
            .execute(
                "INSERT INTO search_outbox (id, source_table, source_id, content_type, op, status, created_at)
                 VALUES ('applied-old', 'events', 'e', 'event', 'upsert', 'applied', ?1)",
                (old,),
            )
            .await
            .map(drop)
            .unwrap(),
        Eviction::SettledWaits => {
            seed_wait_owners(db).await;
            insert_wait(
                db,
                "resolved-old",
                "resolved",
                Some(r#"{"outcome":"ok"}"#),
                NOW_MS - 40 * DAY_MS,
                Some(NOW_MS - 8 * DAY_MS),
            )
            .await;
        }
        Eviction::SettledRegenerations => {
            seed_owners(db).await;
            db.execute_script(
                "INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
                     VALUES ('m','p',2,'M','merged','none',1,1);
                 INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,branch,created_at,updated_at)
                     VALUES ('gone','m','p','complete','g','g','merged',1,1);",
            )
            .await
            .unwrap();
            insert_regeneration(db, 1, "merged", "wasm/*", "failed", days(8)).await;
        }
        Eviction::OldCheckCache => {
            seed_owners(db).await;
            insert_retention_cache(db, "old", NOW_MS - 31 * DAY_MS, None, None).await;
        }
        Eviction::OldCheckObservations => {
            seed_owners(db).await;
            insert_retention_observation(db, "old", "write", 31, "failed").await;
        }
        Eviction::SettledCheckRequests => {
            seed_owners(db).await;
            insert_check_request(
                db,
                "requested-old",
                "requested",
                "recorded",
                (days(9), days(8)),
                "consumer",
                16,
            )
            .await;
        }
        Eviction::UnownedCheckTransports => db
            .execute_script(
                "INSERT INTO check_transport_payloads (project_id, digest, byte_len, created_at_ms, payload_json)
                     VALUES ('p', 'orphan', 2, 1, '[]');
                 INSERT INTO check_transport_pins (project_id, digest, attached_at_ms) VALUES ('p', 'orphan', 1);
                 INSERT INTO check_transport_owners (project_id, owner_kind, owner_id, slot, digest)
                     VALUES ('p', 'request', 'gone', 0, 'orphan');",
            )
            .await
            .unwrap(),
        Eviction::AdHocCommandProfiles => db
            .execute(
                "INSERT INTO command_resource_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, sample_count, updated_at_unix_ms, confidence_millis)
                 VALUES (1, 'ad-hoc:old', 'device:executor', 'linux', 'x86_64', 'rust', 1, ?1, 200)",
                (days(31) * 1_000,),
            )
            .await
            .map(drop)
            .unwrap(),
        Eviction::OldMetricReadings => {
            seed_owners(db).await;
            let observed = (NOW - METRIC_READING_AGE_S - DAY_S) * 1_000;
            db.execute_script(format!(
                "INSERT INTO metrics (id,project_id,name,owner_name,source_kind,created_by,created_at_ms,updated_at_ms)
                     VALUES (1,'p','old.metric','gone','push','user',{observed},{observed});
                 INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,value)
                     VALUES (1,1,'ok',{observed},{observed},1.5);
                 INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,started_at_ms)
                     VALUES (1,1,'running',{observed},{observed},{observed});"
            ))
            .await
            .unwrap();
        }
        Eviction::OldMetricAlertEvents => {
            seed_owners(db).await;
            let cutoff = metric_history_cutoff_ms(NOW);
            let older = cutoff - 1;
            db.execute_script(format!(
                "INSERT INTO metrics (id,project_id,name,owner_name,source_kind,created_by,created_at_ms,updated_at_ms)
                     VALUES (1,'p','old.metric','gone','push','user',{older},{older});
                 INSERT INTO metric_alert_events (id,metric_id,transition,reading_id,reading_at_ms,recorded_at_ms,generation,alert_op,alert_threshold,alert_consecutive)
                     VALUES (1,1,'onset',10,{older},{older},1,'>',1,1),
                            (2,1,'recovery',11,{older},{cutoff},1,'>',1,1);"
            ))
            .await
            .unwrap();
        }
        Eviction::ObjectGrantEvents => insert_grant_events(db, "old", 1, NOW - 15 * DAY_S).await,
        Eviction::SearchReads => insert_search_reads(db, 1, days(31)).await,
        Eviction::IdleJsCellState => seed_js_cell_state(db, days(31)).await,
        Eviction::FilingLookups => {
            seed_owners(db).await;
            db.execute(
                "INSERT INTO issue_filing_lookups (issue_id, outcome, gate, elapsed_ms, replied_at)
                 VALUES ('i', 'shown', 'g', 1, ?1)",
                (days(181),),
            )
            .await
            .unwrap();
        }
        Eviction::TenetLaunchLookups => {
            seed_owners(db).await;
            db.execute(
                "INSERT INTO tenet_launch_lookups (job_id, project_id, issue_id, execution_id, outcome,
                     input_hash, candidate_count, vector_count, elapsed_ms, looked_up_at)
                 VALUES ('j', 'p', 'i', 'e', 'empty', 'h', 0, 0, 1, ?1)",
                (days(181),),
            )
            .await
            .unwrap();
        }
        Eviction::SkillLaunchLookups => {
            seed_owners(db).await;
            db.execute(
                "INSERT INTO skill_launch_lookups (job_id, project_id, issue_id, execution_id, outcome,
                     input_hash, elapsed_ms, looked_up_at)
                 VALUES ('j', 'p', 'i', 'e', 'skipped_budget', 'h', 0, ?1)",
                (days(181),),
            )
            .await
            .unwrap();
        }
        Eviction::OutboundCalls => {
            db.execute(
                "INSERT INTO outbound_calls (created_at, principal, initiation, slot, provider, credential_ref, outcome, duration_ms)
                 VALUES (?1, 'agent', 'explicit', 'web-search', 'fixture', 'api-key', 'ok', 0)",
                (days(91) * 1_000,),
            ).await.unwrap();
        }
        Eviction::OldInstinctPredictions => {
            seed_owners(db).await;
            insert_shadow_prediction(db, "expired", days(31) * 1_000).await;
        }
        Eviction::ExpiredToolCalls => {
            db.execute(
                "INSERT INTO tool_calls (id, job_id, run_id, number, verb, payload_bytes, received_ms, expires_ms)
                 VALUES ('call-old', 'j', 'r', 1, 'read', 0, 1, ?1)",
                (days(1) * 1_000,),
            ).await.unwrap();
        }
        Eviction::StaleBatchPayloads => {
            db.execute(
                "INSERT INTO run_batch_payloads (request_id, job_id, payload_json, payload_bytes, received_ms)
                 VALUES ('payload-old', 'j', '{}', 2, ?1)",
                (days(15) * 1_000,),
            ).await.unwrap();
        }
        Eviction::ResolvedNotifications => db
            .execute(
                "INSERT INTO operator_notifications (kind, source_id, project_id, at, cause_open, resolved_at)
                 VALUES ('question', 'resolved-old', 'p', ?1, 0, ?1)",
                (days(8),),
            )
            .await
            .map(drop)
            .unwrap(),
        Eviction::QueueEvidence => {
            db.execute("INSERT INTO queue_placement_jobs(id,state,completed_at,payload) VALUES ('old-queue-job','completed',?1,'{\"work\":true}')", (days(8),)).await.unwrap();
        }
        Eviction::FinishedRunQueueEntries => {
            seed_owners(db).await;
            let old = NOW - 2 * HOUR;
            db.execute_script(format!(
                "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,lifecycle,completed_at)
                     VALUES ('withdrawn-old','r','i','p','withdrawn',1,'withdrawn',{old});
                 INSERT INTO run_queue (execution_id,issue_id,rank,parked_at,added_at)
                     VALUES ('withdrawn-old','i',1,NULL,{old});"
            ))
            .await
            .unwrap();
        }
        Eviction::GoneResolutionCleanups => {
            let old = NOW - 2 * HOUR;
            db.execute_script(format!(
                "INSERT INTO resolution_cleanups (kind,subject_id,run_id,resolution,resolution_generation,token,recorded_at)
                     VALUES ('issue','deleted-issue',NULL,'merged',1,'k',{old});"
            ))
            .await
            .unwrap();
        }
        Eviction::EndedPinMoves => {
            let finished = NOW_MS - 8 * DAY_MS;
            db.execute(
                "INSERT INTO inference_pin_moves (id, profile_id, candidate_id, pool_id, template_id,
                     from_engine, to_engine, profile_digest, candidate_digest, surface_digest,
                     governed, state, started_at, finished_at)
                 VALUES ('moved-old', 'moved-old', 'removed', 'pool', 'template', 'a', 'b', 'd', 'd', 'd', 0, 'moved', ?1, ?2)",
                (finished - DAY_MS, finished),
            )
            .await
            .unwrap();
        }
        Eviction::PlainPassTestResults => {
            seed_owners(db).await;
            insert_observation(db, "obs").await;
            db.execute(
                "INSERT INTO check_test_results (observation_id, test_id, status, duration_ms, attempt_count, flaky)
                 VALUES ('obs', 't', 'passed', 10, 1, 0)",
                (),
            )
            .await
            .unwrap();
        }
        Eviction::PackedHistory => {
            use crate::storage::history_pack::{evict::DRAIN_GRACE_SECS, testing};
            testing::seed_fixture_execution(db, "packed").await;
            testing::resolve_fixture_issue(db, 1).await;
            testing::publish_for_test(db, "exec-1").await;
            let marked_at = NOW - DRAIN_GRACE_SECS - 1;
            let rules = [Eviction::PackedHistory];
            run_rules(db, marked_at, UNBOUNDED, &mut EvictorState::default(), &rules).await;
        }
        Eviction::SettledQueueEntries => {
            close_incarnation(db, "runner-1", "runner-2").await;
            insert_entry(
                db,
                "ended-old",
                "runner-1",
                &["queued", "completed"],
                NOW_MS - 8 * DAY_MS,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn every_eviction_removes_rows_past_its_age() {
    let mut paper = Vec::new();
    for eviction in Eviction::ALL {
        let (_temp, db) = private_db().await;
        seed_past_age(&db, eviction).await;
        let report = run(&db, UNBOUNDED, &[eviction]).await;
        if eviction == Eviction::OldMetricAlertEvents {
            let kept = db
                .query_all("SELECT id FROM metric_alert_events", (), |row| row.i64(0))
                .await
                .unwrap();
            assert_eq!(kept, [2], "keep a transition exactly at the cutoff");
        }
        let rule = &report.rules[0];
        if rule.error.is_some() || rule.rows == 0 {
            paper.push(format!("{}: {report}", eviction.name()));
        }
    }
    assert!(
        paper.is_empty(),
        "these rules removed nothing past their age:\n{}",
        paper.join("\n")
    );
}

// WHY: the immutability trigger (0714_check_semantics_id.sql) reads tail expiry from
// wall-clock unixepoch(), so this fixture clock sits well before the present.
const OBS_NOW: i64 = 1_770_000_000;

async fn insert_retention_observation(
    db: &LocalDb,
    id: &str,
    cadence: &str,
    age_days: i64,
    verdict: &str,
) {
    insert_retention_observations(
        db,
        vec![(id.into(), cadence.into(), age_days, verdict.into())],
    )
    .await;
}

async fn insert_retention_observations(
    db: &LocalDb,
    observations: Vec<(String, String, i64, String)>,
) {
    db.write(move |conn| {
        let observations = observations.clone();
        Box::pin(async move {
            for (id, cadence, age_days, verdict) in observations {
                conn.execute(
                    "INSERT INTO check_result_observations
                        (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                         environment_fingerprint, exit_code, verdict, complete, reusable,
                         parser_version, result_schema_version, ran_at, duration_ms, cadence, output_tail)
                     VALUES (?1, 'p', 'c', 't', 'suite', ?1, 'env', 0, ?2, 1, 1, 1, 1, ?3, 1, ?4, 'retained output')",
                    (id, verdict, (OBS_NOW - age_days * DAY_S) * 1_000, cadence),
                ).await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn insert_retention_cache(
    db: &LocalDb,
    id: &str,
    ran_at: i64,
    job: Option<&str>,
    source: Option<&str>,
) {
    db.execute(
        "INSERT INTO check_result_cache
            (project_id, tree_hash, input_hash, check_name, exit_code, passed,
             output_tail, duration_ms, ran_at, job_id, source_observation_id)
         VALUES ('p', ?1, ?1, 'suite', 0, 1, 'cached output', 1, ?2, ?3, ?4)",
        (
            id.to_string(),
            ran_at,
            job.map(str::to_string),
            source.map(str::to_string),
        ),
    )
    .await
    .unwrap();
}

async fn run_observation_retention(db: &LocalDb) -> PassReport {
    run_rules(
        db,
        OBS_NOW,
        UNBOUNDED,
        &mut EvictorState::default(),
        &[Eviction::OldCheckObservations],
    )
    .await
}

async fn insert_shadow_prediction(db: &LocalDb, commit: &str, created_at: i64) {
    db.execute(
        "INSERT INTO instinct_shadow_predictions
            (project_id, commit_sha, base_sha, tree_hash, branch, job_id, run_id, model_id,
             segment_codec, segment_frame, calibrator_preset, operating_point, scoring_version,
             latency_ms, units_json, status, created_at)
         VALUES ('p', ?1, 'base', 't', 'branch', 'j', 'r', 'model', 'midloop_k322_v2',
                 'frame/2.4', 'model', 'recall_95', 1, 1, '[]', 'scored', ?2)",
        (commit.to_string(), created_at),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn instinct_shadow_predictions_join_checks_and_expire_at_thirty_days() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    insert_retention_observation(&db, "observed", "write", 1, "passed").await;
    for (commit, days) in [("expired", 31), ("boundary", 30), ("c", 1)] {
        insert_shadow_prediction(&db, commit, (OBS_NOW - days * DAY_S) * 1_000).await;
    }
    assert_eq!(
        ids(
            &db,
            "SELECT o.id FROM instinct_shadow_predictions p
             JOIN check_result_observations o USING (project_id, commit_sha)",
        )
        .await,
        ["observed"]
    );
    run_rules(
        &db,
        OBS_NOW,
        UNBOUNDED,
        &mut EvictorState::default(),
        &[Eviction::OldInstinctPredictions],
    )
    .await;
    assert_eq!(
        ids(
            &db,
            "SELECT commit_sha FROM instinct_shadow_predictions ORDER BY commit_sha",
        )
        .await,
        ["boundary", "c"]
    );
}

#[tokio::test]
async fn cache_retention_pins_only_the_newest_per_live_job_and_check() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    for (id, days, job) in [
        ("old", 45, Some("j")),
        ("tie-a", 40, Some("j")),
        ("tie-z", 40, Some("j")),
        ("other-job", 60, Some("consumer")),
        ("other-check", 60, Some("j")),
        ("unowned", 31, None),
        ("boundary", 30, None),
        ("recent", 29, None),
    ] {
        insert_retention_cache(&db, id, NOW_MS - days * DAY_MS, job, None).await;
    }
    db.execute_script(
        "UPDATE check_result_cache SET check_name = 'other' WHERE input_hash = 'other-check';",
    )
    .await
    .unwrap();
    let report = run(&db, UNBOUNDED, &[Eviction::OldCheckCache]).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT input_hash FROM check_result_cache ORDER BY input_hash"
        )
        .await,
        vec!["boundary", "other-check", "other-job", "recent", "tie-z"]
    );
    db.execute_script("UPDATE jobs SET status = 'complete', branch = 'pr-branch' WHERE id = 'j';
        INSERT INTO merge_requests (id,job_id,project_id,source_branch,target_branch,title,status,opened_at,updated_at)
            VALUES ('pr','j','p','pr-branch','main','PR','open',1,1);").await.unwrap();
    run(&db, UNBOUNDED, &[Eviction::OldCheckCache]).await;
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_result_cache WHERE job_id = 'j'"
        )
        .await,
        2
    );
    db.execute_script("UPDATE issues SET status = 'merged' WHERE id = 'i';")
        .await
        .unwrap();
    let report = run(&db, UNBOUNDED, &[Eviction::OldCheckCache]).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        ids(
            &db,
            "SELECT input_hash FROM check_result_cache ORDER BY input_hash"
        )
        .await,
        vec!["boundary", "recent"]
    );
}

#[tokio::test]
async fn observation_windows_cascade_but_do_not_delete_independent_receipts_or_pinned_cache() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let mut observations = Vec::new();
    for (cadence, window) in [
        ("main", 365),
        ("batch", 90),
        ("review", 90),
        ("manual", 90),
        ("write", 30),
        ("future-cadence", 30),
        ("", 30),
    ] {
        for (suffix, age) in [
            ("old", window + 1),
            ("boundary", window),
            ("young", window - 1),
        ] {
            observations.push((
                format!("{cadence}-{suffix}"),
                cadence.into(),
                age,
                "failed".into(),
            ));
        }
    }
    insert_retention_observations(&db, observations).await;
    db.execute_script("UPDATE main_incident_sources SET processed_at = 1;
        INSERT INTO check_test_results (observation_id,test_id,status) VALUES ('write-old','test','failed');
        INSERT INTO check_observation_passes (observation_id,passed,bitmap,durations) VALUES ('write-old',1,X'01',X'01');
        INSERT INTO check_deferred_tests (observation_id,test_id) VALUES ('write-old','deferred');
        INSERT INTO check_audit_findings (observation_id,finding_id,status,rule,table_name,file,statement)
            VALUES ('write-old','f','failed','rule','t','f.rs','s');
        INSERT INTO check_result_commit_aliases
            (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
            VALUES ('p','c','suite','env',1,'write-old','t','i','fresh',1);
        INSERT INTO check_observation_relabels (observation_id,project_id,executor_id,corrected_platform,corrected_arch,reason,corrected_at)
            VALUES ('write-old','p','e','linux','x86_64','corrected',1);").await.unwrap();
    insert_retention_cache(
        &db,
        "pin",
        (OBS_NOW - 31 * DAY_S) * 1_000,
        Some("j"),
        Some("write-old"),
    )
    .await;
    insert_check_request(
        &db,
        "receipt",
        "requested",
        "recorded",
        (OBS_NOW, OBS_NOW),
        "j",
        16,
    )
    .await;
    db.execute_script(
        "UPDATE check_requests SET observation_id = 'write-old' WHERE id = 'receipt';",
    )
    .await
    .unwrap();
    insert_check_request(
        &db,
        "open",
        "requested",
        "running",
        (OBS_NOW, OBS_NOW),
        "j",
        16,
    )
    .await;
    db.execute_script(
        "UPDATE check_requests SET observation_id = 'write-old', open_key = 'open',
             requester_job_id = 'j' WHERE id = 'open';",
    )
    .await
    .unwrap();
    db.write(|conn| {
        Box::pin(async move {
            let _ = crate::stored_status::jobs::add_open_check_requests(conn, "j", 1).await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let report = run_observation_retention(&db).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(report.rules[0].rows, 16, "{report}");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_result_observations").await,
        14
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_result_observations WHERE id LIKE '%-old'"
        )
        .await,
        0
    );
    for table in [
        "check_test_results",
        "check_observation_passes",
        "check_deferred_tests",
        "check_audit_findings",
        "check_result_commit_aliases",
        "check_observation_relabels",
    ] {
        let remaining = db
            .query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert_eq!(remaining, 0, "{table}");
    }
    assert_eq!(count(&db, "SELECT COUNT(*) FROM check_result_cache WHERE source_observation_id IS NULL AND source_observation_evicted = 1 AND job_id = 'j'").await, 1);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_requests WHERE id = 'receipt' AND observation_id IS NULL"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_requests WHERE id = 'open' AND open_key = 'open'
             AND state = 'running' AND observation_id IS NULL"
        )
        .await,
        1
    );
    assert_eq!(
        count(&db, "SELECT open_check_requests FROM jobs WHERE id = 'j'").await,
        1
    );
    assert!(db
        .query_all("PRAGMA foreign_key_check", (), |row| row.text(0))
        .await
        .unwrap()
        .is_empty());
    let report = run_rules(
        &db,
        OBS_NOW,
        UNBOUNDED,
        &mut EvictorState::default(),
        &[Eviction::OldCheckCache],
    )
    .await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_result_cache").await,
        1
    );
}

#[tokio::test]
async fn passed_tails_clear_after_seven_days_in_budgeted_pages_without_losing_tests_or_verdicts() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    let mut observations: Vec<_> = (0..CHECK_RETENTION_ROWS + 3)
        .map(|n| (format!("pass-{n}"), "review".into(), 8, "passed".into()))
        .collect();
    for (id, age, verdict) in [
        ("boundary", 7, "passed"),
        ("young", 6, "passed"),
        ("red", 8, "failed"),
    ] {
        observations.push((id.into(), "review".into(), age, verdict.into()));
    }
    insert_retention_observations(&db, observations).await;
    db.execute_script("INSERT INTO check_test_results (observation_id,test_id,status) VALUES ('pass-0','test','passed');
        INSERT INTO check_observation_passes (observation_id,passed,bitmap,durations) VALUES ('pass-0',1,X'01',X'01');").await.unwrap();
    let budget = EvictorBudget {
        pass_rows: 1,
        ..UNBOUNDED
    };
    let report = run_rules(
        &db,
        OBS_NOW,
        budget,
        &mut EvictorState::default(),
        &[Eviction::OldCheckObservations],
    )
    .await;
    assert_eq!(report.end, PassEnd::RowBudget, "{report}");
    assert_eq!(report.rules[0].rows, CHECK_RETENTION_ROWS, "{report}");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_result_observations WHERE output_tail = ''"
        )
        .await,
        CHECK_RETENTION_ROWS as i64
    );
    let report = run_observation_retention(&db).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_result_observations WHERE output_tail <> ''"
        )
        .await,
        3
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_result_observations WHERE verdict = 'passed'"
        )
        .await,
        CHECK_RETENTION_ROWS as i64 + 5
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_test_results").await,
        1
    );
    assert_eq!(
        count(&db, "SELECT passed FROM check_observation_passes").await,
        1
    );
    db.execute_script("INSERT INTO check_result_observations
        (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
         exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail)
        VALUES ('wall-clock-pass','p','c','t','suite','fresh','env',0,'passed',1,1,1,1,unixepoch()*1000,1,'write','fresh output');")
        .await.unwrap();
    for sql in [
        "UPDATE check_result_observations SET output_tail = '' WHERE id = 'wall-clock-pass'",
        "UPDATE check_result_observations SET output_tail = '', complete = 0 WHERE id = 'pass-0'",
        "UPDATE check_result_observations SET output_tail = '' WHERE id = 'red'",
        "UPDATE check_result_observations SET output_tail = 'replacement' WHERE id = 'pass-0'",
        "UPDATE check_result_observations SET output_tail = '', cell_class_age_ms = 1 WHERE id = 'pass-0'",
    ] {
        assert!(db.execute_script(sql).await.is_err(), "accepted {sql}");
    }
    let trigger = db
        .query_one(
            "SELECT sql FROM sqlite_master WHERE name = 'check_result_observations_immutable'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let columns = db
        .query_all("PRAGMA table_info(check_result_observations)", (), |row| {
            row.text(1)
        })
        .await
        .unwrap();
    for column in columns
        .into_iter()
        .filter(|column| !matches!(column.as_str(), "output_tail" | "cell_class_age_ms"))
    {
        assert!(
            trigger.contains(&format!("NEW.{column} IS OLD.{column}")),
            "immutable guard does not protect {column}"
        );
    }
}

#[tokio::test]
async fn pending_incident_evidence_survives_retention_until_acknowledged() {
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    insert_retention_observation(&db, "pending", "main", 366, "failed").await;
    insert_retention_cache(&db, "source", 1, Some("j"), Some("pending")).await;
    let report = run_observation_retention(&db).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_result_observations").await,
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM check_result_cache WHERE source_observation_id IS NOT NULL"
        )
        .await,
        1
    );
    db.execute_script("UPDATE main_incident_sources SET processed_at = 1;")
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO main_incident_evidence
        (project_id,fingerprint,event_key,draft_json,body,observation_id,
         author_principal_json,appearance_snapshot_json,created_at,
         issue_id,issue_uri,generation,comment_id,filed_at)
        VALUES ('p','fp','event','{}','main failure evidence','pending','{}','{}',1,
                'i','cairn://p/prj/1',1,'comment',1);",
    )
    .await
    .unwrap();
    let report = run_observation_retention(&db).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_result_observations").await,
        1
    );
    db.execute_script("DELETE FROM check_result_observations WHERE id = 'pending';")
        .await
        .unwrap();
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_result_observations").await,
        1
    );
    db.execute_script("UPDATE issues SET status = 'closed' WHERE id = 'i';")
        .await
        .unwrap();
    let report = run_observation_retention(&db).await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM check_result_observations").await,
        0
    );
}

#[tokio::test]
async fn check_retention_age_and_tie_pages_seek_their_indexes() {
    let (_temp, db) = private_db().await;
    for (cache, tails, index) in [
        (true, false, "idx_check_result_cache_project_ran_at"),
        (false, false, "idx_check_observations_retention"),
        (false, true, "idx_check_observations_passed_tails"),
    ] {
        for same_time in [false, true] {
            assert_seeks(
                &db,
                &check_retention_walk_sql(cache, tails, same_time),
                if same_time { 4 } else { 3 },
                index,
            )
            .await;
        }
    }
    assert_seeks(
        &db,
        &cache_pin_sql(),
        2,
        "idx_check_result_cache_job_check_recency",
    )
    .await;
}

async fn foreign_keys(db: &LocalDb) -> Vec<(String, String, String, String, String)> {
    db.query_all(
        "SELECT m.name, p.\"from\", p.\"table\", COALESCE(p.\"to\", ''), p.on_delete
           FROM sqlite_schema m, pragma_foreign_key_list(m.name) p
          WHERE m.type = 'table' ORDER BY 1, 2",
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
    .unwrap()
}

async fn unique_alone(db: &LocalDb, table: &str, column: &str) -> bool {
    db.query_one(
        "SELECT count(*) FROM pragma_index_list(?1) il
          WHERE il.\"unique\" = 1 AND il.partial = 0
            AND (SELECT count(*) FROM pragma_index_info(il.name)) = 1
            AND (SELECT name FROM pragma_index_info(il.name)) = ?2",
        (table.to_string(), column.to_string()),
        |row| row.i64(0),
    )
    .await
    .unwrap()
        > 0
}

#[tokio::test]
async fn an_unchecked_parent_names_every_child_in_the_schema() {
    let (_temp, db) = private_db().await;
    let keys = foreign_keys(&db).await;
    for parent in UNCHECKED_PARENTS {
        let schema: BTreeSet<(String, String)> = keys
            .iter()
            .filter(|(.., to, _, _)| to == parent.table)
            .map(|(child, column, _, to_column, _)| {
                assert!(
                    to_column.is_empty() || to_column == parent.key,
                    "{child}.{column} references {}.{to_column}, not its key {}",
                    parent.table,
                    parent.key
                );
                (child.clone(), column.clone())
            })
            .collect();
        let named: BTreeSet<(String, String)> = parent
            .children
            .iter()
            .map(|child| (child.table.to_string(), child.column.to_string()))
            .collect();
        assert_eq!(named, schema, "{} children", parent.table);
    }
}

const BOUNDED_PER_PARENT_IN_USE: &[(&str, &str, &str)] = &[
    (
        "agent_waits",
        "prompts",
        "an MCP continuation wait owns the one prompt that answers it",
    ),
    (
        "events",
        "message_streams",
        "a stream names one final event; SET NULL on that one row",
    ),
    (
        "issue_filing_lookups",
        "issue_filing_candidates",
        "a filing receipt names at most three candidates",
    ),
    (
        "tenet_launch_lookups",
        "tenet_launch_candidates",
        "a launch shortlists at most ten tenets, enforced by the rank check",
    ),
    (
        "skill_launch_lookups",
        "skill_launch_candidates",
        "a launch scores at most twenty skills, enforced by the rank check",
    ),
    (
        "check_requests",
        "check_request_payloads",
        "a request owns at most nine schema-enforced, individually unique slots",
    ),
];

#[tokio::test]
async fn every_cascade_from_a_retention_delete_is_paged_or_one_per_parent() {
    let (_temp, db) = private_db().await;
    let keys = foreign_keys(&db).await;
    let targets: BTreeSet<&str> = Eviction::ALL
        .iter()
        .flat_map(|rule| rule.tables().iter().copied())
        .collect();
    let mut unbounded = Vec::new();
    for (child, column, parent, _, on_delete) in &keys {
        if !targets.contains(parent.as_str())
            || matches!(on_delete.as_str(), "NO ACTION" | "RESTRICT")
        {
            continue;
        }
        let paged = unchecked_parent(parent).is_some_and(|unchecked| {
            unchecked
                .children
                .iter()
                .any(|named| named.table == child && named.column == column)
        });
        let in_use = BOUNDED_PER_PARENT_IN_USE
            .iter()
            .any(|(p, c, _)| p == parent && c == child);
        if !paged && !in_use && !unique_alone(&db, child, column).await {
            unbounded.push(format!("{parent} -> {child}.{column} ({on_delete})"));
        }
    }
    assert!(
        unbounded.is_empty(),
        "a retention delete cascades into unbounded children; page them in the rule \
         (UncheckedParent) or state the bound: {unbounded:#?}"
    );
}

const BOUNDED_WALKS: &[(&str, &str, &str)] = &[(
    "check_transport_payloads",
    "check_transport_owners",
    "one edge per open request or undelivered wave: tens of rows, ~0 on 12-10; the key \
     (project_id, digest) does not match idx_check_transport_owners_digest's column order",
)];

async fn delete_program(conn: &TrackedConnection, table: &str) -> Vec<(String, String)> {
    let mut rows = conn
        .query(
            &format!("EXPLAIN DELETE FROM {table} WHERE rowid IN (?1)"),
            vec![Value::Integer(1)],
        )
        .await
        .unwrap();
    let mut ops = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        ops.push((row.text(1).unwrap(), row.text(7).unwrap()));
    }
    ops
}

#[tokio::test]
async fn no_retention_delete_walks_a_table() {
    let (_temp, db) = private_db().await;
    let targets: BTreeSet<&str> = Eviction::ALL
        .iter()
        .flat_map(|rule| rule.tables().iter().copied())
        .collect();
    let mut walks = Vec::new();
    for table in targets {
        let conn = db.connect().await.unwrap();
        if unchecked_parent(table).is_some() {
            conn.execute("PRAGMA foreign_keys = OFF", ()).await.unwrap();
        }
        for (op, comment) in delete_program(&conn, table).await {
            let walked = comment.trim_start_matches("Rewind").trim();
            let bounded = BOUNDED_WALKS
                .iter()
                .any(|(parent, child, _)| *parent == table && *child == walked);
            if op == "Rewind" && !comment.contains("ephemeral") && !bounded {
                walks.push(format!("DELETE FROM {table}: {comment}"));
            }
        }
    }
    assert!(walks.is_empty(), "{walks:#?}");
}

#[tokio::test]
async fn an_unchecked_parents_children_are_reached_by_seek() {
    let (_temp, db) = private_db().await;
    for parent in UNCHECKED_PARENTS {
        for child in parent.children {
            assert_seeks(&db, &child_rows_sql(child), 2, "USING").await;
        }
    }
}

#[tokio::test]
async fn an_observation_with_20000_test_rows_is_removed_over_several_bounded_passes() {
    const TESTS: i64 = 20_000;
    let (_temp, db) = private_db().await;
    seed_owners(&db).await;
    insert_retention_observations(
        &db,
        vec![
            ("big".into(), "write".into(), 40, "failed".into()),
            ("bare".into(), "write".into(), 41, "failed".into()),
            ("young".into(), "write".into(), 10, "failed".into()),
        ],
    )
    .await;
    db.execute(
        "WITH RECURSIVE k(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM k WHERE x < ?1)
         INSERT INTO check_test_results (observation_id, test_id, status)
         SELECT 'big', 'crate::module::test_' || x, 'failed' FROM k",
        (TESTS - 1,),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO check_test_results (observation_id, test_id, status)
             VALUES ('young', 'a', 'failed'), ('young', 'b', 'skipped');
         INSERT INTO check_deferred_tests (observation_id, test_id) VALUES ('big', 'd1'), ('big', 'd2');
         INSERT INTO check_audit_findings (observation_id, finding_id, status, rule, table_name, file, statement)
             VALUES ('big', 'f', 'failed', 'rule', 't', 'f.rs', 's');
         INSERT INTO check_observation_passes (observation_id, passed, bitmap, durations)
             VALUES ('big', 1, X'01', X'01');
         INSERT INTO check_result_commit_aliases
             (project_id, commit_sha, check_name, environment_fingerprint, result_schema_version,
              source_observation_id, tree_hash, input_hash, disposition, evaluated_at)
             VALUES ('p', 'c', 'suite', 'env', 1, 'big', 't', 'i', 'fresh', 1);",
    )
    .await
    .unwrap();
    insert_retention_cache(&db, "verdict", (OBS_NOW - DAY_S) * 1_000, None, Some("big")).await;

    let budget = EvictorBudget {
        pass_rows: 3 * OBSERVATION_PAGE_ROWS,
        ..UNBOUNDED
    };
    let mut state = EvictorState::default();
    let mut passes = 0;
    let mut removed = 0;
    loop {
        passes += 1;
        assert!(passes <= 40, "retention does not converge");
        let report = run_rules(
            &db,
            OBS_NOW,
            budget,
            &mut state,
            &[Eviction::OldCheckObservations],
        )
        .await;
        let rule = &report.rules[0];
        assert!(rule.error.is_none(), "{report}");
        assert!(rule.max_page_rows <= OBSERVATION_PAGE_ROWS, "{report}");
        removed += rule.rows;
        if report.end == PassEnd::Complete {
            break;
        }
        assert_eq!(report.end, PassEnd::RowBudget, "{report}");
    }
    assert!(passes > 5, "{passes} passes");
    assert_eq!(removed, TESTS as usize + 2 + 1 + 1 + 1 + 1 + 2);
    assert_eq!(
        ids(&db, "SELECT id FROM check_result_observations ORDER BY id").await,
        vec!["young"]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT test_id FROM check_test_results ORDER BY test_id"
        )
        .await,
        vec!["a", "b"]
    );
    for table in [
        "check_deferred_tests",
        "check_audit_findings",
        "check_observation_passes",
        "check_result_commit_aliases",
    ] {
        let left = db
            .query_one(format!("SELECT count(*) FROM {table}"), (), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert_eq!(left, 0, "{table}");
    }
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM check_result_cache
              WHERE source_observation_id IS NULL AND source_observation_evicted = 1"
        )
        .await,
        1
    );
    assert!(db
        .query_all("PRAGMA foreign_key_check", (), |row| row.text(0))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(count(&db, "PRAGMA foreign_keys").await, 1);
}
