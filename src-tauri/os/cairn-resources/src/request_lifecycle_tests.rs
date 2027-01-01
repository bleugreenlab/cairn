use super::*;
use cairn_core::internal::runs::batches::ledger::{self, testing as seed, Description, End};
use cairn_fleet::handle::HealthFleetExt as _;
use cairn_fleet::handle::ListenerFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::handle::QueueTestingFleetExt as _;

const REQUEST: &str = "472b219b-3852-4a74-867a-df41db86dfa2";

async fn fixture(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
         INSERT INTO jobs (id, project_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('job', 'p', 'running', 'builder', 'builder', 1, 1);
         INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at) VALUES ('sess', 'job', 'open', 'h', 1, 1);
         INSERT INTO runs (id, project_id, job_id, status, session_id, created_at, updated_at) VALUES ('run', 'p', 'job', 'live', 'sess', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('turn', 'sess', 'run', 'job', 1, 'yielded', 'initial', 1, 1);",
    )
    .await
    .unwrap();
    db
}

async fn journal(
    db: &LocalDb,
    sequence: i64,
    state: &str,
    executor: Option<&str>,
    decline: Option<(&str, &str)>,
    at_ms: i64,
) {
    db.execute(
        "INSERT INTO execution_queue (event_id, entry_id, sequence, runner_incarnation, request_id, attempt_id, project_id, state, executor_id, generation, decline_reason, detail, constraints_json, scoring_json, horizon_unix_ms, created_at) \
         VALUES (?1, 'entry-1', ?2, 'incarnation-1', ?3, 'attempt-1', 'p', ?4, ?5, ?6, ?7, ?8, '{}', '{}', 0, ?9)",
        params![
            format!("event-{sequence}"),
            sequence,
            REQUEST,
            state,
            executor,
            executor.map(|_| 3_i64),
            decline.map(|(reason, _)| reason),
            decline.map(|(_, detail)| detail),
            at_ms,
        ],
    )
    .await
    .unwrap();
}

fn context() -> Context {
    Context {
        now_ms: 10_000_000,
        incarnation: Some("incarnation-1".into()),
        machines: BTreeMap::from([("exec-1".to_string(), "bginf-sp1".to_string())]),
        ..Context::default()
    }
}

async fn lifecycle(db: &LocalDb, id: &str, context: &Context) -> RequestLifecycle {
    let resolution = resolve(db, db, Some(db), "p", id).await.unwrap();
    let ids = resolution.request_ids();
    assert_eq!(ids.len(), 1, "{id} names one request: {ids:?}");
    let request_id = &ids[0];
    let facts = gather(
        db,
        db,
        request_id,
        resolution.waits.get(request_id).map(String::as_str),
    )
    .await
    .unwrap();
    build(
        "prj",
        request_id,
        resolution.kinds_for(request_id),
        resolution.check_request.clone(),
        facts,
        context,
    )
}

#[cfg(test)]
#[tokio::test]
async fn a_parked_then_placed_batch_renders_every_stage_with_its_time() {
    let db = fixture("lifecycle-happy.db").await;
    seed::seed(&db, REQUEST, "toolu_happy", "job", "run", "p", 1_000_000).await;
    seed::seed_description(
        &db,
        REQUEST,
        &Description {
            label: Some("cargo test -p cairn-core".into()),
            item_count: 1,
            sequential: false,
            declared_timeout_ms: Some(600_000),
            verdict_branch: None,
            cwd: "/tmp/wt".into(),
            selector_json: Some(r#"{"name":"bginf-sp1"}"#.into()),
            stated: None,
        },
    )
    .await;
    journal(&db, 1, "queued", None, None, 1_000_100).await;
    journal(
        &db,
        2,
        "queued",
        None,
        Some(("pressure", "bginf-sp1: measured CPU 94% is over its brake")),
        1_000_200,
    )
    .await;
    journal(&db, 3, "claimed", Some("exec-1"), None, 2_800_200).await;
    seed::seed_execution(
        &db,
        REQUEST,
        &ledger::Execution {
            attempt_id: "attempt-1".into(),
            executor_id: "exec-1".into(),
            machine: "bginf-sp1".into(),
            generation: Some(3),
            cell_id: Some("cell-7".into()),
            pid: Some(4242),
            started_ms: 2_800_300,
            cpu_milli: Some(1500),
            resident_bytes: Some(2 * 1024 * 1024),
            measured_ms: Some(2_830_000),
        },
    )
    .await;
    seed::seed_end(&db, REQUEST, End::Answered, None, 2_900_000).await;

    let lifecycle = lifecycle(&db, REQUEST, &context()).await;
    let text = render(&lifecycle);
    for expected in [
        "Matched as: run-batch request id.",
        "**delivered**: answered on its call at 1970-01-01 00:48:20Z (42 B of answer) (`run_batch_requests`)",
        "- Tool call: `toolu_happy`",
        "- Received: 1970-01-01 00:16:40Z",
        "- Label: cargo test -p cairn-core",
        "- Declared timeout: 10m",
        "held (pressure): bginf-sp1: measured CPU 94% is over its brake",
        "claimed by [bginf-sp1](cairn://executors/bginf-sp1) (link generation 3)",
        "- Waited 30m before a machine claimed it",
        "- Root pid: 4242",
        "- Cell: `cell-7`",
        "- Peak CPU: 1.5 cores; peak resident memory: 2.0 MiB",
    ] {
        assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
    }
    let json = serde_json::to_value(&lifecycle).unwrap();
    assert_eq!(json["end"]["kind"], "delivered");
    assert_eq!(json["placement"].as_array().unwrap().len(), 3);
    assert_eq!(json["execution"]["pid"], 4242);
    assert_eq!(json["ids"]["toolUseId"], "toolu_happy");
    assert_eq!(json["unplacedMs"], 1_800_100);

    db.execute_script(
        "INSERT INTO threads (id, project_id, name, jurisdiction, created_at, updated_at)
         VALUES ('thread', 'p', 'builder', 'test', 1, 1);
         UPDATE jobs SET thread_id='thread', uri_segment='thread', node_name='thread' WHERE id='job';
         UPDATE threads SET session_job_id='job' WHERE id='thread';
         INSERT INTO run_batch_detached (request_id, job_id, run_id, label, commits, holds_branch, state, reason, created_ms, output, commit_id)
         VALUES ('472b219b-3852-4a74-867a-df41db86dfa2', 'job', 'run', 'cargo test', 1, 1, 'settled', 'call could not suspend', 1000000, 'batch output', 'abcdef1234567890');",
    ).await.unwrap();
    let db = std::sync::Arc::new(db);
    let search = std::sync::Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
            .unwrap(),
    );
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        std::sync::Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    let adjusted = format!(
        "Adjusted: `address` `cairn://p/prj/t/builder/batches/{REQUEST}` → `cairn://p/prj/t/builder/calls/1` (a call has one address; the older one still resolves to it).\n\n"
    );
    for state in ["parked", "running", "settled", "lost"] {
        db.execute(
            "UPDATE run_batch_requests SET \"end\"=NULL, ended_ms=NULL WHERE request_id=?1",
            (REQUEST,),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE run_batch_detached SET state=?1, waiting_on='waiting for room', lost_evidence='machine enrolment gone' WHERE request_id=?2",
            (state, REQUEST),
        ).await.unwrap();
        let request_page = read_request(&orch, "prj", REQUEST, false).await.unwrap();
        let batch_page = super::super::node::read_node_batches(
            &orch,
            &db,
            "prj",
            0,
            0,
            "builder",
            None,
            Some(REQUEST),
        )
        .await
        .unwrap();
        let expected = if matches!(state, "parked" | "running") {
            format!(
                "{adjusted}{request_page}{}",
                super::super::node::unsettled_lines("cairn://p/prj/t/builder/calls/1")
            )
        } else {
            format!("{adjusted}{request_page}")
        };
        assert_eq!(batch_page, expected, "{state}");
        for stage in [
            "## Call",
            "## Batch",
            "## Placement",
            "## Execution",
            "## End",
            "## Delivery",
        ] {
            assert!(
                batch_page.contains(stage),
                "{state}: missing {stage}: {batch_page}"
            );
        }
        if matches!(state, "parked" | "running") {
            assert!(batch_page.contains("action:\"cancel\""), "{batch_page}");
        }
        if state == "settled" {
            assert!(
                batch_page.contains("## Output\n\nbatch output"),
                "{batch_page}"
            );
            assert!(batch_page.contains("commit abcdef123456"), "{batch_page}");
            assert!(!batch_page.contains("no turn received"), "{batch_page}");
            db.execute(
                "UPDATE run_batch_detached SET notice_undeliverable_ms=2000, notice_undeliverable_reason='its session is closed' WHERE request_id=?1",
                (REQUEST,),
            )
            .await
            .unwrap();
            let undelivered = read_request(&orch, "prj", REQUEST, false).await.unwrap();
            assert!(
                undelivered.contains("- Notice: no turn received its notice, which was settled undeliverable at 1970-01-01 00:00:02Z because the job can take no more turns (its session is closed)."),
                "{undelivered}"
            );
            assert!(
                undelivered.contains("## Output\n\nbatch output"),
                "{undelivered}"
            );
        }
    }
    db.execute_script(
        "INSERT INTO threads (id, project_id, name, jurisdiction, created_at, updated_at)
         VALUES ('other', 'p', 'other', 'test', 1, 1);
         INSERT INTO jobs (id, project_id, thread_id, status, node_name, uri_segment, created_at, updated_at)
         VALUES ('other-job', 'p', 'other', 'running', 'thread', 'thread', 1, 1);",
    ).await.unwrap();
    let redirect = super::super::node::read_node_batches(
        &orch,
        &db,
        "prj",
        0,
        0,
        "other",
        None,
        Some(REQUEST),
    )
    .await
    .unwrap_err();
    assert!(
        redirect.contains("belongs to a different job"),
        "{redirect}"
    );
    assert!(
        redirect.contains("cairn://p/prj/t/builder/calls/1"),
        "{redirect}"
    );
    assert!(!redirect.contains("batch output"), "{redirect}");

    const INLINE: &str = "0d1a4f61-0000-4000-8000-000000000002";
    const DETACHED: &str = "0d1a4f61-0000-4000-8000-000000000003";
    seed::seed(&db, INLINE, "toolu_inline", "job", "run", "p", 3_000_000).await;
    seed::seed_end(&db, INLINE, End::Answered, None, 3_000_100).await;
    seed::seed(
        &db,
        DETACHED,
        "toolu_detached",
        "job",
        "run",
        "p",
        3_100_000,
    )
    .await;
    db.execute(
        "INSERT INTO run_batch_detached (request_id, job_id, run_id, label, commits, holds_branch, state, reason, created_ms)
         VALUES (?1, 'job', 'run', 'rebuild uri-wasm', 0, 0, 'running', 'call could not suspend', 3100000)",
        (DETACHED,),
    )
    .await
    .unwrap();
    let home = "cairn://p/prj/t/builder";
    let collection =
        super::super::node::read_node_batches(&orch, &db, "prj", 0, 0, "builder", None, None)
            .await
            .unwrap();
    assert!(
        collection.contains(&format!("`{home}/calls/3` 'rebuild uri-wasm'")),
        "{collection}"
    );
    for (call, request) in [(1, REQUEST), (2, INLINE), (3, DETACHED)] {
        let page = crate::calls::read(
            &orch,
            &db,
            "prj",
            0,
            0,
            "builder",
            None,
            crate::calls::Asked::Number(call),
        )
        .await
        .unwrap();
        assert!(
            page.contains(&format!("# Request `{request}`")),
            "calls/{call}: {page}"
        );
        let handle = format!("{home}/calls/{call}");
        assert_eq!(
            page.contains(&super::super::node::unsettled_lines(&handle)),
            call == 3,
            "calls/{call}: {page}"
        );
    }

    db.execute(
        "UPDATE run_batch_requests SET number=9 WHERE request_id=?1",
        (INLINE,),
    )
    .await
    .unwrap();
    let old =
        super::super::node::read_node_batches(&orch, &db, "prj", 0, 0, "builder", None, Some("9"))
            .await
            .unwrap();
    assert!(
        old.starts_with(&format!(
            "Adjusted: `address` `{home}/batches/9` → `{home}/calls/2`"
        )),
        "an old batch number finds its call through the stored link: {old}"
    );
    let cancel = |segment: &str| {
        let item = cairn_common::contract::ChangeItem {
            target: format!("{home}/calls/{segment}"),
            mode: cairn_core::internal::callback::types::ChangeMode::Patch,
            payload: Some(serde_json::json!({"action": "cancel"})),
        };
        let orch = orch.clone();
        async move {
            let request = cairn_core::internal::callback::types::McpCallbackRequest {
                tool: "write".into(),
                origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
                ..Default::default()
            };
            crate::mutations::dispatch_resource_change(&orch, &request, 0, &item, true)
                .await
                .map(|applied| applied.summary)
                .map_err(|failure| failure.error)
        }
    };
    let detached = cancel("3")
        .await
        .unwrap_or_else(|refusal| panic!("{refusal}"));
    assert!(
        detached.starts_with("Would cancel run batch `cairn://p/prj/t/builder/calls/3`"),
        "{detached}"
    );
    let inline = cancel("2").await.unwrap_err();
    assert!(
        inline.contains("no run batch `cairn://p/prj/t/builder/calls/2` is in flight"),
        "the inline batch has ended: {inline}"
    );

    db.execute(
        "UPDATE run_batch_detached SET state='running', output=NULL WHERE request_id=?1",
        (REQUEST,),
    )
    .await
    .unwrap();
    {
        let live =
            cairn_core::internal::runs::batches::detached::LiveBatch::claim_for_test(REQUEST);
        live.begin_settling_for_test();
        cairn_core::internal::runs::batches::detached::note_publishing(
            REQUEST,
            &cairn_fleet::runtime::ObservedPublication {
                attempt_id: "attempt-1".into(),
                delta_bytes: Some(1_000_000),
                since_ms: 2_900_000,
            },
        );
        let request_page = read_request(&orch, "prj", REQUEST, false).await.unwrap();
        let batch_page = super::super::node::read_node_batches(
            &orch,
            &db,
            "prj",
            0,
            0,
            "builder",
            None,
            Some(REQUEST),
        )
        .await
        .unwrap();
        assert!(
            batch_page.starts_with(&format!("{adjusted}{request_page}")),
            "{batch_page}"
        );
        assert!(batch_page.contains("publishing"), "{batch_page}");
        assert!(
            batch_page.contains("branch releases when the result settles"),
            "{batch_page}"
        );
    }
    {
        use cairn_common::executor_protocol::{
            ExecutorSubstrateReport, FleetSnapshot, GrantedAttempt, PreparationPhase,
            PreparingCellRequest,
        };
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_executor(sender);
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(REQUEST, "job", generation);
        let attempt_id = format!("{REQUEST}-attempt");
        orch.fleet.apply_executor_snapshot(
            cairn_config::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                granted_attempts: vec![GrantedAttempt {
                    request_id: REQUEST.into(),
                    attempt_id: attempt_id.clone(),
                }],
                preparing_requests: vec![PreparingCellRequest {
                    request_id: REQUEST.into(),
                    attempt_id,
                    command: "cargo test --workspace".into(),
                    cell_id: Some("slot-490".into()),
                    phase: PreparationPhase::Setup,
                    detail: Some("bun install --frozen-lockfile".into()),
                    preparing_since_unix_ms: 2_900_000,
                    phase_since_unix_ms: 2_908_000,
                }],
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
        );
        let batch_page = super::super::node::read_node_batches(
            &orch,
            &db,
            "prj",
            0,
            0,
            "builder",
            None,
            Some(REQUEST),
        )
        .await
        .unwrap();
        for expected in [
            "is preparing it; none of its commands has started yet",
            "since 00:48:20 UTC",
            "no command has started: running project setup in cell `slot-490` (`bun install --frozen-lockfile`), for ",
        ] {
            assert!(
                batch_page.contains(expected),
                "missing {expected:?} in:\n{batch_page}"
            );
        }
        assert!(!batch_page.contains("per-item progress"), "{batch_page}");
        let collection =
            super::super::node::read_node_batches(&orch, &db, "prj", 0, 0, "builder", None, None)
                .await
                .unwrap();
        assert!(collection.contains("preparing on `"), "{collection}");
        orch.fleet.apply_executor_snapshot(
            cairn_config::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot::default(),
            ExecutorSubstrateReport::default(),
        );
    }
    db.execute_script(format!(
        r#"INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, resolution_json, created_at)
           VALUES ('wait-delivery', 'job', 'run', 'sess', 'turn', 'toolu_happy', '{{"kind":"run_batch","request_id":"{REQUEST}","commits":true,"settlement":{{"late_cancel":"cancel arrived while publishing"}}}}', 'resolving', 'durable result', 1000);"#
    )).await.unwrap();
    let project_page = read_request(&orch, "prj", REQUEST, false).await.unwrap();
    let batch_page = super::super::node::read_node_batches(
        &orch,
        &db,
        "prj",
        0,
        0,
        "builder",
        None,
        Some(REQUEST),
    )
    .await
    .unwrap();
    assert_eq!(batch_page, format!("{adjusted}{project_page}"));
    assert!(
        batch_page.contains("result is being delivered"),
        "{batch_page}"
    );
    assert!(batch_page.contains("durable result"), "{batch_page}");
    assert!(!batch_page.contains("action:\"cancel\""), "{batch_page}");
    for has_detached in [true, false] {
        if !has_detached {
            db.execute(
                "DELETE FROM run_batch_detached WHERE request_id=?1",
                (REQUEST,),
            )
            .await
            .unwrap();
        }
        db.execute(
            "UPDATE agent_waits SET state='pending', resolution_json=NULL WHERE id='wait-delivery'",
            (),
        )
        .await
        .unwrap();
        let project_page = read_request(&orch, "prj", REQUEST, false).await.unwrap();
        let batch_page = super::super::node::read_node_batches(
            &orch,
            &db,
            "prj",
            0,
            0,
            "builder",
            None,
            Some(REQUEST),
        )
        .await
        .unwrap();
        assert_eq!(
            batch_page,
            format!(
                "{adjusted}{project_page}{}",
                super::super::node::unsettled_lines("cairn://p/prj/t/builder/calls/1")
            )
        );
        assert!(
            batch_page.contains("Cancel: cancel arrived while publishing."),
            "{batch_page}"
        );
    }
}

#[tokio::test]
async fn a_call_whose_run_crashed_before_admission_reads_lost_with_the_runs_exit() {
    let db = fixture("lifecycle-crash.db").await;
    seed::seed(&db, REQUEST, "exec-fde657a4", "job", "run", "p", 1_000_000).await;
    seed::seed_end(
        &db,
        REQUEST,
        End::Dropped,
        Some("admission (waiting for room on bginf-sp1)"),
        1_044_000,
    )
    .await;
    db.execute(
        "UPDATE runs SET status='crashed', exit_reason='provider_silence_recovery', exited_at=1044 WHERE id='run'",
        (),
    )
    .await
    .unwrap();

    let lifecycle = lifecycle(&db, "exec-fde657a4", &context()).await;
    assert_eq!(lifecycle.end.kind, "lost");
    assert_eq!(lifecycle.matched_as, vec!["tool call id"]);
}

#[tokio::test]
async fn a_batch_whose_wait_was_abandoned_reads_still_running_and_quotes_the_wait() {
    let db = fixture("lifecycle-abandoned.db").await;
    db.execute_script(format!(
        r#"INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, resolution_json, created_at, resolved_at)
           VALUES ('wait-1', 'job', 'run', 'sess', 'turn', 'toolu_old', '{{"kind":"run_batch","request_id":"{REQUEST}","commits":false}}', 'cancelled', '{{"abandoned":"the turn was replaced"}}', 1000, 2000);
           INSERT INTO run_batch_detached (request_id, job_id, run_id, label, commits, holds_branch, state, reason, created_ms)
           VALUES ('{REQUEST}', 'job', 'run', 'cargo test', 0, 1, 'running', 'its wait was abandoned', 2000);"#
    ))
    .await
    .unwrap();

    let lifecycle = lifecycle(&db, "wait-1", &context()).await;
    assert_eq!(lifecycle.end.kind, "still_running");
    assert_eq!(
        lifecycle.end.quoted.as_deref(),
        Some(r#"{"abandoned":"the turn was replaced"}"#)
    );
}

#[tokio::test]
async fn every_id_kind_reaches_the_same_request_and_a_run_lists_its_batches() {
    let db = fixture("lifecycle-ids.db").await;
    seed::seed(&db, REQUEST, "toolu_ids", "job", "run", "p", 1_000).await;
    db.execute_script(format!(
        r#"INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at)
           VALUES ('wait-ids', 'job', 'run', 'sess', 'turn', 'toolu_ids', '{{"kind":"run_batch","request_id":"{REQUEST}"}}', 'resolved', 1000);"#
    ))
    .await
    .unwrap();
    journal(&db, 1, "queued", None, None, 1_100).await;
    for (id, kind) in [
        (REQUEST, "run-batch request id"),
        ("toolu_ids", "tool call id"),
        ("wait-ids", "wait id"),
        ("entry-1", "placement entry id"),
        ("attempt-1", "placement attempt id"),
        ("run", "run id"),
    ] {
        let resolution = resolve(&db, &db, Some(&db), "p", id).await.unwrap();
        assert_eq!(resolution.request_ids(), vec![REQUEST.to_string()], "{id}");
        assert!(
            resolution.kinds_for(REQUEST).contains(&kind),
            "{id} matched as {kind}"
        );
    }

    seed::seed(&db, "second-request", "toolu_two", "job", "run", "p", 2_000).await;
    let resolution = resolve(&db, &db, Some(&db), "p", "run").await.unwrap();
    assert_eq!(
        resolution.request_ids(),
        vec![REQUEST.to_string(), "second-request".to_string()]
    );
}

#[tokio::test]
async fn an_end_is_written_once() {
    let db = fixture("lifecycle-once.db").await;
    seed::seed(&db, REQUEST, "toolu_once", "job", "run", "p", 1_000).await;
    seed::seed_end(
        &db,
        REQUEST,
        End::Refused,
        Some("no machine matches `os: plan9`"),
        2_000,
    )
    .await;
    seed::seed_end(&db, REQUEST, End::Dropped, Some("received"), 3_000).await;
    let lifecycle = lifecycle(&db, REQUEST, &context()).await;
    assert_eq!(lifecycle.end.kind, "refused");
}

#[tokio::test]
async fn an_open_call_from_an_earlier_runner_reads_lost_to_that_runners_end() {
    let db = fixture("lifecycle-restart.db").await;
    seed::seed(&db, REQUEST, "toolu_restart", "job", "run", "p", 1_000).await;
    db.execute(
        "INSERT INTO runner_events (id, runner_incarnation, kind, occurred_at_ms) VALUES ('ev-1', 'incarnation-2', 'runner_started', 5000)",
        (),
    )
    .await
    .unwrap();
    let restarted = Context {
        incarnation: Some("incarnation-2".into()),
        ..context()
    };
    let lifecycle = lifecycle(&db, REQUEST, &restarted).await;
    assert_eq!(lifecycle.end.kind, "lost");
    let open = lifecycle_open(&db).await;
    assert_eq!(open, "open");
}

#[tokio::test]
async fn a_row_closed_after_its_runner_ended_names_that_end() {
    use cairn_core::internal::runs::batches::open_requests::RUNNER_ENDED;
    let db = fixture("lifecycle-closed-restart.db").await;
    seed::seed(&db, REQUEST, "toolu_restart", "job", "run", "p", 1_000).await;
    seed::seed_end(&db, REQUEST, End::Dropped, Some(RUNNER_ENDED), 5_000).await;
    let lifecycle = lifecycle(&db, REQUEST, &context()).await;
    assert_eq!(lifecycle.end.kind, "lost");
    assert_eq!(lifecycle.end.at_ms, Some(5_000));
    assert!(
        lifecycle.end.sentence.starts_with(RUNNER_ENDED),
        "{}",
        lifecycle.end.sentence
    );
}

#[tokio::test]
async fn a_row_closed_by_its_items_approval_still_reads_the_approval() {
    use cairn_core::internal::runs::batches::open_requests::APPROVAL_ENDED;
    for (end, state, started, kind) in [
        (End::Resumed, "running", Some(6_455), "delivered"),
        (End::Dropped, "cancelled", None, "lost"),
    ] {
        let db = fixture(&format!("lifecycle-closed-approval-{kind}.db")).await;
        seed::seed(&db, REQUEST, "toolu_fence", "job", "run", "p", 1_000_000).await;
        file_permission(&db, "toolu_fence", 1_001).await;
        answer_permission(&db, "denied", 6_454).await;
        continue_into(&db, state).await;
        db.execute(
            "UPDATE turns SET started_at=?1 WHERE id='successor'",
            (started,),
        )
        .await
        .unwrap();
        let detail = format!("{APPROVAL_ENDED}denied");
        seed::seed_end(&db, REQUEST, end, Some(&detail), 6_454_000).await;
        let lifecycle = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(lifecycle.end.kind, kind, "{:?}", lifecycle.end);
        assert!(
            lifecycle.end.sentence.contains("permission `perm-1`")
                && lifecycle.end.sentence.contains("turn `successor`"),
            "{}",
            lifecycle.end.sentence
        );
    }
}

async fn lifecycle_open(db: &LocalDb) -> &'static str {
    lifecycle(db, REQUEST, &context()).await.end.kind
}

const LOOKUPS: &[(&str, usize)] = &[
    ("SELECT request_id FROM run_batch_requests WHERE request_id=?1", 1),
    ("SELECT request_id FROM run_batch_detached WHERE request_id=?1", 1),
    ("SELECT request_id FROM run_batch_requests WHERE tool_use_id=?1", 1),
    ("SELECT request_id FROM run_batch_requests WHERE run_id=?1 ORDER BY received_ms", 1),
    ("SELECT id, condition_json FROM agent_waits WHERE tool_use_id=?1", 1),
    ("SELECT id, condition_json FROM agent_waits WHERE id=?1", 1),
    ("SELECT id, condition_json FROM agent_waits WHERE run_id=?1", 1),
    ("SELECT id, condition_json FROM agent_waits WHERE run_id=?1 AND tool_use_id=?2", 2),
    ("SELECT request_id FROM execution_queue WHERE entry_id=?1", 1),
    ("SELECT request_id FROM execution_queue WHERE attempt_id=?1", 1),
    ("SELECT request_id FROM execution_queue INDEXED BY idx_execution_queue_request WHERE request_id=?1 ORDER BY created_at, sequence", 1),
    ("SELECT id, suite, state, request_id FROM check_requests WHERE id=?1", 1),
    ("SELECT state FROM run_batch_adopted_outcomes WHERE request_id=?1", 1),
    ("SELECT status FROM runs WHERE id=?1", 1),
    ("SELECT request_id FROM run_batch_adopted_outcomes WHERE attempt_id=?1", 1),
    ("SELECT id, condition_json FROM agent_waits WHERE json_extract(condition_json, '$.request_id')=?1", 1),
    ("SELECT request_id FROM check_lane_adoptions WHERE request_id=?1", 1),
    ("SELECT request_id FROM check_lane_adoptions WHERE attempt_id=?1", 1),
    ("SELECT request_id FROM check_lane_adoptions WHERE observation_id=?1", 1),
    ("SELECT check_name FROM check_lane_adoption_waiters WHERE request_id=?1", 1),
    ("SELECT id FROM check_result_observations WHERE project_id=?1 AND public_handle=?2", 2),
    ("SELECT public_handle FROM check_result_observations WHERE id=?1", 1),
    ("SELECT occurred_at_ms FROM runner_events WHERE kind='runner_started' AND occurred_at_ms > ?1 ORDER BY occurred_at_ms LIMIT 1", 1),
    ("SELECT id, status, created_at, responded_at, turn_id, resume_error FROM permission_requests WHERE run_id=?1 AND tool_use_id=?2 ORDER BY created_at", 2),
    ("SELECT id FROM turns INDEXED BY idx_turns_predecessor_id WHERE predecessor_id=?1 AND start_reason='permission_response' ORDER BY created_at LIMIT 1", 1),
];

async fn file_permission(db: &LocalDb, tool_use_id: &str, created_at: i64) {
    db.execute(
        "INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id) \
         VALUES ('perm-1', 'run', ?1, 'run', '{}', 'pending', ?2, 'turn')",
        (tool_use_id, created_at),
    )
    .await
    .unwrap();
}

async fn answer_permission(db: &LocalDb, status: &str, responded_at: i64) {
    db.execute(
        "UPDATE permission_requests SET status=?1, responded_at=?2 WHERE id='perm-1'",
        (status, responded_at),
    )
    .await
    .unwrap();
}

async fn continue_into(db: &LocalDb, state: &str) {
    db.execute(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, predecessor_id, created_at, updated_at) \
         VALUES ('successor', 'sess', 'run', 'job', 2, ?1, 'permission_response', 'turn', 2, 2)",
        (state,),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_call_handed_to_its_items_permission_reads_the_permission_until_it_continues() {
    for held in [false, true] {
        let db = fixture(&format!("lifecycle-handoff-{held}.db")).await;
        seed::seed(&db, REQUEST, "toolu_fence", "job", "run", "p", 1_000_000).await;
        if held {
            db.execute_script(format!(
                r#"INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, resolution_json, created_at, resolved_at)
                   VALUES ('wait-held', 'job', 'run', 'sess', 'turn', 'toolu_fence', '{{"kind":"run_batch","request_id":"{REQUEST}"}}', 'resolved', '{{"outcome":"transferred_to_inner_wait"}}', 1000500, 1001000);"#
            ))
            .await
            .unwrap();
        }
        file_permission(&db, "toolu_fence", 1_001).await;

        let pending = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(pending.end.kind, "open", "held={held}: {:?}", pending.end);
        assert!(
            pending.end.sentence.contains("permission `perm-1`")
                && pending.end.sentence.contains("pending"),
            "held={held}: {}",
            pending.end.sentence
        );
        let restarted = Context {
            incarnation: Some("incarnation-2".into()),
            ..context()
        };
        assert_eq!(
            lifecycle(&db, REQUEST, &restarted).await.end.kind,
            "open",
            "held={held}: a restart leaves the pending permission the owner"
        );
        let in_flight = Context {
            in_flight: true,
            ..context()
        };
        assert_eq!(
            lifecycle(&db, REQUEST, &in_flight).await.end.kind,
            "still_running",
            "held={held}: a call that has not replied yet is still its batch's"
        );

        answer_permission(&db, "denied", 6_454).await;
        let stranded = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(stranded.end.kind, "open", "held={held}: {:?}", stranded.end);
        assert!(
            stranded.end.sentence.contains("denied")
                && stranded
                    .end
                    .sentence
                    .contains("no `permission_response` turn continues it"),
            "held={held}: {}",
            stranded.end.sentence
        );

        db.execute(
            "UPDATE permission_requests SET resume_error='its result could not be stored' WHERE id='perm-1'",
            (),
        )
        .await
        .unwrap();
        let undriven = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(undriven.end.kind, "lost", "held={held}: {:?}", undriven.end);
        assert_eq!(
            undriven.end.quoted.as_deref(),
            Some("its result could not be stored"),
            "held={held}"
        );
        db.execute(
            "UPDATE permission_requests SET resume_error=NULL WHERE id='perm-1'",
            (),
        )
        .await
        .unwrap();

        continue_into(&db, "pending").await;
        let minted = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(minted.end.kind, "open", "held={held}: {:?}", minted.end);
        assert!(
            minted
                .end
                .sentence
                .contains("turn `successor` has not started"),
            "held={held}: {}",
            minted.end.sentence
        );

        db.execute(
            "UPDATE turns SET state='cancelled', end_reason='stopped' WHERE id='successor'",
            (),
        )
        .await
        .unwrap();
        let stopped = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(stopped.end.kind, "lost", "held={held}: {:?}", stopped.end);
        assert!(
            stopped
                .end
                .sentence
                .contains("turn `successor` ended `cancelled` without starting"),
            "held={held}: {}",
            stopped.end.sentence
        );

        db.execute_script(
            "UPDATE turns SET end_reason='launch_refused' WHERE id='successor';
             INSERT INTO provider_limit_holds (id, job_id, turn_id, backend, boundary_source, kind, resume_json, created_at, updated_at)
             VALUES ('hold', 'job', 'successor', 'claude', 'queue', 'resume', '{\"carried_turns\":[\"successor\"]}', 3, 3);
             UPDATE jobs SET current_turn_id='successor' WHERE id='job';",
        )
        .await
        .unwrap();
        let queued = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(queued.end.kind, "open", "held={held}: {:?}", queued.end);
        assert!(
            queued.end.sentence.contains("denied") && queued.end.sentence.contains("admitted"),
            "held={held}: {}",
            queued.end.sentence
        );
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved' WHERE id='hold'",
            (),
        )
        .await
        .unwrap();
        let claimed = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(claimed.end.kind, "open", "held={held}: {:?}", claimed.end);
        db.execute_script(
            "UPDATE provider_limit_holds SET resume_json=json_set(resume_json,'$.continued_by','released') WHERE id='hold';
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, predecessor_id, created_at, started_at, updated_at)
             VALUES ('released', 'sess', 'run', 'job', 3, 'running', 'follow_up', 'successor', 4, 5, 5);",
        )
        .await
        .unwrap();
        let released = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(
            released.end.kind, "delivered",
            "held={held}: {:?}",
            released.end
        );
        db.execute_script(
            "UPDATE jobs SET current_turn_id=NULL WHERE id='job';
             DELETE FROM turns WHERE id='released';
             DELETE FROM provider_limit_holds WHERE id='hold';",
        )
        .await
        .unwrap();
        assert_eq!(
            stopped.end.quoted.as_deref(),
            Some("stopped"),
            "held={held}"
        );

        db.execute(
            "UPDATE turns SET state='running', end_reason=NULL, started_at=6455 WHERE id='successor'",
            (),
        )
        .await
        .unwrap();
        let continued = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(continued.end.kind, "delivered", "held={held}");
        assert_eq!(continued.end.at_ms, Some(6_455_000), "held={held}");
        assert!(
            continued.end.sentence.contains("as turn `successor`"),
            "held={held}: {}",
            continued.end.sentence
        );
        let text = render(&continued);
        assert!(
            text.contains("## Permissions (`permission_requests`)")
                && text.contains("- `perm-1`: denied, filed")
                && text.contains("continued by turn `successor` (running), started"),
            "held={held}: {text}"
        );

        db.execute(
            "INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id) \
             VALUES ('perm-2', 'run', 'toolu_fence', 'run', '{}', 'pending', 6456, 'successor')",
            (),
        )
        .await
        .unwrap();
        let resuspended = lifecycle(&db, REQUEST, &context()).await;
        assert_eq!(resuspended.end.kind, "delivered", "held={held}");
        assert!(
            resuspended.end.sentence.contains("permission `perm-1`"),
            "held={held}: {}",
            resuspended.end.sentence
        );
        assert_eq!(resuspended.permissions.len(), 2, "held={held}");
    }
}

#[tokio::test]
async fn a_call_recorded_answered_with_the_marker_reads_as_its_hand_off() {
    let db = fixture("lifecycle-handoff-answered.db").await;
    seed::seed(&db, REQUEST, "toolu_fence", "job", "run", "p", 1_000_000).await;
    file_permission(&db, "toolu_fence", 1_001).await;
    seed::seed_end(&db, REQUEST, End::Answered, None, 1_002_000).await;
    answer_permission(&db, "denied", 6_454).await;

    let marker = lifecycle(&db, REQUEST, &context()).await;
    assert!(
        marker
            .end
            .sentence
            .contains("with the item-suspension marker, not a result")
            && !marker.end.sentence.contains("answered on its call"),
        "{}",
        marker.end.sentence
    );
    assert_eq!(marker.end.kind, "open");

    answer_permission(&db, "allowed", 1_001).await;
    let real = lifecycle(&db, REQUEST, &context()).await;
    assert_eq!(real.end.kind, "delivered");
    assert!(
        real.end.sentence.starts_with("answered on its call"),
        "{}",
        real.end.sentence
    );

    answer_permission(&db, "denied", 1_002).await;
    let same_second = lifecycle(&db, REQUEST, &context()).await;
    assert!(
        same_second.end.sentence.starts_with("answered on its call"),
        "{}",
        same_second.end.sentence
    );
}

#[tokio::test]
async fn every_lookup_searches_an_index() {
    let db = fixture("lifecycle-plans.db").await;
    for (sql, binds) in LOOKUPS {
        let plan = cairn_db::storage::query_plan(
            &db,
            sql,
            vec![cairn_db::turso::Value::Text("x".into()); *binds],
        )
        .await;
        println!("{sql}\n  {}", plan.replace('\n', "\n  "));
        assert!(
            plan.lines()
                .all(|step| !step.trim_start().starts_with("SCAN")),
            "{sql} scans:\n{plan}"
        );
    }
}

#[tokio::test]
async fn a_batch_older_than_the_ledger_resolves_through_the_rows_it_left() {
    let db = fixture("lifecycle-legacy.db").await;
    db.execute_script(format!(
        r#"INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at, resolved_at, successor_turn_id)
           VALUES ('wait-old', 'job', 'run', 'sess', 'turn', 'toolu_old', '{{"kind":"run_batch","request_id":"{REQUEST}"}}', 'resolved', 1000, 9000, NULL);"#
    ))
    .await
    .unwrap();
    for id in [REQUEST, "toolu_old", "wait-old"] {
        let lifecycle = lifecycle(&db, id, &context()).await;
        assert_eq!(lifecycle.ids.wait_id.as_deref(), Some("wait-old"), "{id}");
        assert_eq!(lifecycle.end.kind, "delivered", "{id}");
        assert_eq!(lifecycle.end.source, "agent_waits", "{id}");
    }

    db.execute(
        "INSERT INTO run_batch_adopted_outcomes (request_id, attempt_id, job_id, executor_id, machine, outcome_json, state, received_ms, settled_ms) \
         VALUES ('adopted-request', 'adopted-attempt', 'job', 'exec-1', 'bginf-sp1', '{}', 'delivered', 5000, 6000)",
        (),
    )
    .await
    .unwrap();
    for id in ["adopted-request", "adopted-attempt"] {
        let lifecycle = lifecycle(&db, id, &context()).await;
        assert_eq!(lifecycle.request_id, "adopted-request", "{id}");
        assert_eq!(lifecycle.end.kind, "delivered", "{id}");
        assert_eq!(lifecycle.end.source, "run_batch_adopted_outcomes", "{id}");
    }
}

#[tokio::test]
async fn a_check_lane_reads_its_adoption_by_request_attempt_and_observation() {
    let db = fixture("lifecycle-lane.db").await;
    db.execute_script(
        "INSERT INTO check_lane_adoptions (request_id, attempt_id, project_id, check_names, platform, commit_sha, input_hashes, consumer, consumer_ref, executor_id, machine, granted_at_ms, state, stopped_at_ms, observation_id, updated_ms)
           VALUES ('lane-request', 'lane-attempt', 'p', 'rust-tests', 'linux', 'abc', '{}', 'turn_end', 'job', 'exec-1', 'bginf-sp1', 1000, 'recorded', 61000, 'obs-uuid', 61000);
         INSERT INTO check_lane_adoption_waiters (request_id, attempt_id, check_name, item_index, consumer, consumer_ref, state, updated_ms)
           VALUES ('lane-request', 'lane-attempt', 'rust-tests', 0, 'turn_end', 'job', 'delivered', 61000);",
    )
    .await
    .unwrap();
    for (id, kind) in [
        ("lane-request", "check lane request id"),
        ("lane-attempt", "check lane attempt id"),
        ("obs-uuid", "check observation id"),
    ] {
        let lifecycle = lifecycle(&db, id, &context()).await;
        assert_eq!(lifecycle.request_id, "lane-request", "{id}");
        assert!(
            lifecycle.matched_as.contains(&kind),
            "{id}: {:?}",
            lifecycle.matched_as
        );
        assert_eq!(lifecycle.end.kind, "delivered", "{id}");
        assert_eq!(
            lifecycle.end.sentence,
            "check lane on bginf-sp1 recorded observation `obs-uuid` at 1970-01-01 00:01:01Z"
        );
        let text = render(&lifecycle);
        assert!(
            text.contains("## Check lane (`check_lane_adoptions`)"),
            "{text}"
        );
        assert!(
            text.contains("  - Observation: `obs-uuid` (no number)"),
            "{text}"
        );
        assert!(
            text.contains("Waiter: rust-tests for turn_end `job`: delivered"),
            "{text}"
        );
    }

    db.execute_script(
        "INSERT INTO check_result_observations
           (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
            exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
            duration_ms,cadence,output_tail)
         VALUES('obs-uuid','p','abc','tree','rust-tests','input','env',0,'passed',1,1,1,1,
            61000,1,'turn_end','ok');",
    )
    .await
    .unwrap();
    let lifecycle = lifecycle(&db, "lane-request", &context()).await;
    assert_eq!(
        lifecycle.end.sentence,
        "check lane on bginf-sp1 recorded observation `1` at 1970-01-01 00:01:01Z"
    );
    let text = render(&lifecycle);
    assert!(
        text.contains("  - Observation 1: cairn://p/prj/check-observations/1"),
        "{text}"
    );
}

#[tokio::test]
async fn a_running_batch_offers_its_cancel_only_beneath_a_home_with_batches() {
    let db = fixture("lifecycle-owner-home.db").await;
    db.execute_script(format!(
        r#"INSERT INTO run_batch_detached (request_id, job_id, run_id, label, commits, holds_branch, state, reason, created_ms)
           VALUES ('{REQUEST}', 'job', 'run', 'cargo test', 0, 0, 'running', 'call could not suspend', 2000);"#
    ))
    .await
    .unwrap();
    seed::seed(&db, REQUEST, "toolu_owner", "job", "run", "p", 1_000).await;
    for (home, offered) in [
        ("cairn://p/prj/2/1/builder", true),
        ("cairn://p/prj/services/svc-1", false),
        ("cairn://p/prj/t/devops/services/monitor", false),
    ] {
        let context = Context {
            node: Some(home.into()),
            ..context()
        };
        let lifecycle = lifecycle(&db, REQUEST, &context).await;
        assert_eq!(lifecycle.end.kind, "still_running", "{home}");
        assert_eq!(
            lifecycle
                .actions
                .iter()
                .any(|action| action.contains(&format!("{home}/calls/"))),
            offered,
            "{home}: {:?}",
            lifecycle.actions
        );
    }
}

fn reported(phase: &str, current: u64, total: u64, message: Option<&str>) -> String {
    serde_json::json!([{
        "item": 1,
        "live": true,
        "receivedAtMs": 9_990_000,
        "snapshot": {
            "phase": phase,
            "current": current,
            "total": total,
            "unit": "prefixes",
            "message": message,
            "writtenAtUnixMs": 5_000,
            "sampledAtUnixMs": 7_000,
        },
    }])
    .to_string()
}

fn row_with(progress_json: Option<String>, item_count: i64) -> LedgerRow {
    LedgerRow {
        item_count: Some(item_count),
        progress_json,
        ..LedgerRow::default()
    }
}

#[test]
fn a_live_item_reports_its_progress_and_how_long_ago_it_wrote() {
    let row = row_with(
        Some(reported("prefill", 14_200, 22_054, Some("shard 9"))),
        1,
    );
    let facts = item_progress("no-writer-request", Some(&row), false, 10_000_000);
    assert_eq!(facts.len(), 1);
    assert!(facts[0].live && !facts[0].stale);
    assert_eq!(
        progress_line(&facts[0], true),
        "- Progress: prefill, 14,200 / 22,054 prefixes (64%), shard 9, written 12s ago"
    );
}

#[test]
fn a_live_item_with_no_recent_sample_says_its_machine_is_not_reporting() {
    let row = row_with(Some(reported("prefill", 1, 2, None)), 3);
    let facts = item_progress("no-writer-request", Some(&row), false, 10_170_000);
    assert!(facts[0].stale);
    assert_eq!(
        progress_line(&facts[0], false),
        "- Progress (item 2): prefill, 1 / 2 prefixes (50%), written 3m ago, no sample for 3m; its machine is not reporting"
    );
}

#[test]
fn a_settled_batch_shows_its_last_progress_and_none_without_a_report() {
    let row = row_with(Some(reported("done", 2, 2, None)), 1);
    let facts = item_progress("no-writer-request", Some(&row), true, 10_000_000);
    assert!(!facts[0].live);
    assert_eq!(
        progress_line(&facts[0], true),
        "- Last progress: done, 2 / 2 prefixes (100%)"
    );
    assert!(item_progress("no-writer-request", Some(&row_with(None, 1)), false, 0).is_empty());
}

#[test]
fn a_metered_item_shows_its_latest_values_and_never_its_series() {
    let row = row_with(
        Some(
            serde_json::json!([{
                "item": 0, "live": true, "receivedAtMs": 9_990_000,
                "snapshot": {"phase": "train", "metrics": {"loss": 0.37561, "ex_s": 5.2},
                             "writtenAtUnixMs": 5_000, "sampledAtUnixMs": 7_000},
                "series": {"originUnixMs": 0, "seq": 2, "stride": 1, "t": [0, 5],
                           "n": [null, null], "y": {"loss": [0.9, 0.37561]}}
            }])
            .to_string(),
        ),
        1,
    );
    let facts = item_progress("no-writer-request", Some(&row), false, 10_000_000);
    let line = progress_line(&facts[0], true);
    assert_eq!(
        line,
        "- Progress: train · ex_s 5.2 · loss 0.3756, written 12s ago"
    );
    let fact = serde_json::to_value(&facts[0]).unwrap();
    assert!(!fact.to_string().contains("series"), "{fact}");
}

#[cfg(test)]
#[tokio::test]
async fn a_settled_batch_page_carries_its_stored_last_progress() {
    let db = fixture("lifecycle-progress.db").await;
    seed::seed(&db, REQUEST, "toolu_progress", "job", "run", "p", 1_000_000).await;
    seed::seed_end(&db, REQUEST, End::Answered, None, 2_900_000).await;
    db.execute(
        "UPDATE run_batch_requests SET progress_json=?2 WHERE request_id=?1",
        params![REQUEST, reported("demo", 90, 90, Some("shard 90"))],
    )
    .await
    .unwrap();
    let text = render(&lifecycle(&db, REQUEST, &context()).await);
    assert!(
        text.contains("- Last progress: demo, 90 / 90 prefixes (100%), shard 90"),
        "{text}"
    );
}
