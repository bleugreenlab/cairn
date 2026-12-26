use super::*;
use cairn_core::runs::durable_suspend::{store_columns_for_test, Condition, ConditionColumns};
use cairn_core_base::storage::{DbError, DbResult, LocalDb};
use cairn_db::storage::TrackedConnection;

fn condition_json(state: &McpContinuationState) -> String {
    ConditionColumns::of(
        &Condition::McpContinuation {
            state: state.clone(),
        },
        state.deadline_ms,
    )
    .unwrap()
    .json
}

#[test]
fn the_continuation_answer_carries_the_calls_notes_once() {
    let line = "Adjusted: `executor` \"linux\" \u{2192} {\"os\":\"linux\"} (r).".to_string();
    assert_eq!(
        with_call_notes("done".into(), std::slice::from_ref(&line)),
        format!("done\n{line}")
    );
    assert_eq!(with_call_notes("done".into(), &[]), "done");
    let mut noted = state();
    noted.notes = vec![line];
    assert_eq!(decode(&condition_json(&noted)).unwrap(), noted);
    assert!(!condition_json(&state()).contains("notes"));
}

fn state() -> McpContinuationState {
    McpContinuationState {
        server: "mock".into(),
        session_key: "job".into(),
        config: serde_json::from_value(serde_json::json!({})).unwrap(),
        tool: "long_task".into(),
        arguments: serde_json::json!({"x": 1}),
        request_state: None,
        timeout_ms: None,
        pending_operation: None,
        pending_input_requests: None,
        task_input_pending: false,
        mrtr_round: 0,
        pending_prompt_id: None,
        task: None,
        next_poll_at_ms: None,
        deadline_ms: None,
        notes: Vec::new(),
    }
}

#[test]
fn the_persisted_row_holds_the_reference_and_never_the_resolved_value() {
    cairn_core::config::secrets::mock_keychain::install();
    let secret = "cont-Rt48Km19Zc03Qb";
    cairn_core::config::secrets::set_secret("mock", "CONT_TOKEN", secret).unwrap();

    let mut state = state();
    state.config = serde_json::from_value(serde_json::json!({
        "type": "http",
        "url": "https://example.test/mcp",
        "headers": {"Authorization": "Bearer ${CONT_TOKEN}"}
    }))
    .unwrap();

    let encoded = condition_json(&state);
    assert!(
        encoded.contains("${CONT_TOKEN}"),
        "the durable row must keep the reference: {encoded}"
    );
    assert!(
        !encoded.contains(secret),
        "the durable row must not carry the resolved value"
    );

    let brokered = futures_util::FutureExt::now_or_never(state.brokered("test"))
        .expect("expansion without a slot completes at once")
        .unwrap();
    assert_eq!(
        brokered
            .resolved_for_connect()
            .headers
            .get("Authorization")
            .unwrap(),
        &format!("Bearer {secret}")
    );
}

async fn db() -> LocalDb {
    let db = LocalDb::open(":memory:").await.unwrap();
    db.exclusive(|conn| Box::pin(async move {
            conn.execute_batch("CREATE TABLE agent_waits(id TEXT PRIMARY KEY,job_id TEXT,state TEXT NOT NULL,condition_json TEXT NOT NULL,deadline_ms INTEGER,created_at INTEGER DEFAULT 0,kind TEXT,due_at_ms INTEGER,next_poll_at_ms INTEGER,pending_prompt_id TEXT); CREATE TABLE jobs(id TEXT PRIMARY KEY,current_turn_id TEXT); CREATE TABLE turns(id TEXT PRIMARY KEY,job_id TEXT); CREATE TABLE prompts(id TEXT PRIMARY KEY,turn_id TEXT,response TEXT,answered_at INTEGER,mcp_wait_id TEXT REFERENCES agent_waits(id),mcp_consumed_at INTEGER,withdrawn_at INTEGER); CREATE TABLE parent_wakes(kind TEXT NOT NULL,source_id TEXT NOT NULL,state TEXT NOT NULL,finished_at INTEGER); CREATE TABLE operator_notifications(kind TEXT NOT NULL,source_id TEXT NOT NULL,project_id TEXT NOT NULL,job_id TEXT,cause_open INTEGER NOT NULL,resolved_at INTEGER,on_current_turn INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(kind,source_id));").await?;
            Ok(())
        })).await.unwrap();
    db
}

#[test]
fn old_optional_fields_default_and_malformed_state_is_rejected() {
    let json = serde_json::json!({"kind":"mcp_continuation","state":{"server":"s","session_key":"j","config":{},"tool":"t"}}).to_string();
    let decoded = decode(&json).unwrap();
    assert_eq!(decoded.mrtr_round, 0);
    assert!(decoded.task.is_none());
    assert!(decoded.pending_operation.is_none());
    assert!(decode(r#"{"kind":"mcp_continuation","state":{"server":"","session_key":"j","config":{},"tool":"t"}}"#).is_err());
}

#[test]
fn continuation_deadline_defaults_and_task_ttl_can_only_shorten_it() {
    let mut defaulted = state();
    ensure_deadline(&mut defaulted, 1_000);
    assert_eq!(
        defaulted.deadline_ms,
        Some(1_000 + DEFAULT_CONTINUATION_TTL_MS)
    );

    set_task(&mut defaulted, "task".into(), 100, 2_000, None);
    assert_eq!(
        defaulted.deadline_ms,
        Some(1_000 + DEFAULT_CONTINUATION_TTL_MS),
        "a server without a TTL must retain Cairn's maximum deadline"
    );
    set_task(&mut defaulted, "task".into(), 100, 2_000, Some(5_000));
    assert_eq!(defaulted.deadline_ms, Some(7_000));

    let mut excessive = state();
    ensure_deadline(&mut excessive, 1_000);
    set_task(
        &mut excessive,
        "task".into(),
        100,
        2_000,
        Some((DEFAULT_CONTINUATION_TTL_MS as u64) * 2),
    );
    assert_eq!(
        excessive.deadline_ms,
        Some(1_000 + DEFAULT_CONTINUATION_TTL_MS)
    );
}

#[tokio::test]
async fn legacy_row_without_deadline_receives_default_on_load() {
    let db = db().await;
    let json = condition_json(&state());
    db.write(|conn| {
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO agent_waits(id,state,condition_json,deadline_ms) VALUES('legacy','pending',?1,NULL)",
                    params![json],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let before = chrono::Utc::now().timestamp_millis();
    let loaded = load(&db, "legacy").await.unwrap().unwrap();
    let deadline = loaded.deadline_ms.unwrap();
    assert!(deadline >= before + DEFAULT_CONTINUATION_TTL_MS);
    assert!(deadline <= chrono::Utc::now().timestamp_millis() + DEFAULT_CONTINUATION_TTL_MS);
}

#[tokio::test]
async fn state_round_trips_and_updates_deadline() {
    let db = db().await;
    let initial = state();
    let json = condition_json(&initial);
    db.write(|conn| {
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO agent_waits(id,state,condition_json,deadline_ms) VALUES('w','pending',?1,NULL)",
                    params![json],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let mut changed = load(&db, "w").await.unwrap().unwrap();
    set_task(&mut changed, "task-1".into(), 1, 1_000, Some(5_000));
    assert!(store(&db, "w", &changed).await.unwrap());
    assert_eq!(load(&db, "w").await.unwrap(), Some(changed));
}

#[tokio::test]
async fn recording_an_owned_answer_claims_it_once_while_ordinary_prompts_stay_unclaimed() {
    let db = db().await;
    let json = condition_json(&state());
    db.write(|conn| {
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO agent_waits(id,state,condition_json,deadline_ms) VALUES('w','pending',?1,NULL)",
                    params![json],
                )
                .await?;
                conn.execute("INSERT INTO prompts(id,mcp_wait_id) VALUES('owned','w')", ())
                    .await?;
                conn.execute(
                    "INSERT INTO prompts(id) VALUES('ordinary')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO operator_notifications(kind,source_id,project_id,cause_open) VALUES('question','owned','p',1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    let one = |text: &str| {
        PromptAnswers::new(
            1,
            vec![cairn_core::models::question::QuestionAnswer {
                index: 0,
                answer: text.to_string(),
                selections: Vec::new(),
            }],
        )
        .unwrap()
    };
    let (yes, no, json_answer) = (one("yes"), one("no"), one(r#"{"approval":true}"#));
    let first = db
        .write(|conn| {
            let yes = yes.clone();
            Box::pin(async move { record_and_claim_answer_for_test(conn, "owned", &yes, 10).await })
        })
        .await
        .unwrap();
    assert!(
        matches!(first, Some(AnswerClaim::Claimed { wait_id, answer }) if wait_id == "w" && answer == serde_json::json!("yes"))
    );
    let stored = db
        .query_opt_text("SELECT response FROM prompts WHERE id='owned'", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored, yes.to_stored());
    assert_eq!(mcp_input_value(&stored), serde_json::json!("yes"));
    assert_eq!(
            db.query_opt_text(
                "SELECT cause_open || ':' || resolved_at FROM operator_notifications WHERE source_id='owned'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("0:0")
        );
    assert_eq!(
        mcp_input_value(&json_answer.to_stored()),
        serde_json::json!({"approval": true})
    );
    assert_eq!(
        mcp_input_value(r#"{"approval":true}"#),
        serde_json::json!({"approval": true}),
        "a legacy stored value is the single answer"
    );
    let duplicate = db
        .write(|conn| {
            let no = no.clone();
            Box::pin(async move { record_and_claim_answer_for_test(conn, "owned", &no, 11).await })
        })
        .await
        .unwrap();
    assert_eq!(
        duplicate,
        Some(AnswerClaim::AlreadyConsumed {
            wait_id: "w".into()
        })
    );
    let ordinary = db
        .write(|conn| {
            let yes = yes.clone();
            Box::pin(
                async move { record_and_claim_answer_for_test(conn, "ordinary", &yes, 12).await },
            )
        })
        .await
        .unwrap();
    assert_eq!(ordinary, None);
}

#[tokio::test]
async fn scheduler_selects_due_and_pending_operations_but_not_future_polls() {
    let db = db().await;
    let now = 10_000;
    let mut due = state();
    set_task(&mut due, "due".into(), 100, now - 200, Some(10_000));
    let mut future = state();
    set_task(&mut future, "future".into(), 5_000, now, Some(10_000));
    let mut operation = state();
    operation.pending_operation = Some(PendingOperation::ContinueTool {
        operation_id: "op".into(),
        input_responses: serde_json::json!({}),
        request_state: None,
    });
    for (id, value) in [("due", due), ("future", future), ("operation", operation)] {
        db.execute(
                "INSERT INTO agent_waits(id,state,condition_json,created_at) VALUES(?1,'pending','{}',1)",
                params![id],
            )
            .await
            .unwrap();
        assert!(store(&db, id, &value).await.unwrap());
    }

    let selected = due_wait_ids(&db, now).await.unwrap();
    assert!(selected.contains(&"due".to_string()), "{selected:?}");
    assert!(selected.contains(&"operation".to_string()), "{selected:?}");
    assert!(!selected.contains(&"future".to_string()), "{selected:?}");
}

#[test]
fn mrtr_and_polling_are_bounded() {
    let mut value = state();
    for _ in 0..MAX_MRTR_ROUNDS {
        advance_mrtr(&mut value, None).unwrap();
    }
    assert!(advance_mrtr(&mut value, None).is_err());
    set_task(&mut value, "task".into(), 0, 100, Some(150));
    assert_eq!(value.next_poll_at_ms, Some(200));
    assert!(schedule_next_poll(&mut value, 200).is_err());
    clear_task(&mut value);
    assert!(value.task.is_none());
}

const NOW: i64 = 10_000_000_000;

const PARENT_ROWS: [&str; 8] = [
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i','p',1,'T','active',1,1)",
        "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e','recipe','i','p','running',1,1)",
        "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-1','e','i','p','Builder','running',1,1,'builder')",
        "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-1','job-1','open','handle-1',1,1)",
        "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-1','i','p','job-1','live','session-1',1,1)",
        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('turn-1','session-1','run-1','job-1',1,'running','initial',1,1)",
    ];

async fn seed_parents(db: &LocalDb) {
    db.execute_script(PARENT_ROWS.join(";")).await.unwrap();
}

async fn migrated_db() -> LocalDb {
    let root = tempfile::tempdir().unwrap().keep();
    let db = LocalDb::open_migrated_for_test(root.join("test.db"))
        .await
        .unwrap();
    seed_parents(&db).await;
    db
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    ContinueTool,
    UpdateTask,
    InputUnasked,
    InputNull,
    AwaitingUnanswered,
    AwaitingAnswered,
    PollDue,
    PollFuture,
    TaskNoPoll,
    Idle,
    Complete,
    SecondRound,
    PollFutureAfterAnswer,
}

impl Shape {
    const AGREEING: [Shape; 10] = [
        Shape::ContinueTool,
        Shape::UpdateTask,
        Shape::InputUnasked,
        Shape::InputNull,
        Shape::AwaitingUnanswered,
        Shape::AwaitingAnswered,
        Shape::PollDue,
        Shape::PollFuture,
        Shape::TaskNoPoll,
        Shape::Idle,
    ];
    const INTENDED_DIFFERENCES: [Shape; 3] = [
        Shape::Complete,
        Shape::SecondRound,
        Shape::PollFutureAfterAnswer,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Mcp(Shape),
    Other(usize),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Deadline {
    None,
    Past,
    Future,
}

#[derive(Clone)]
struct Seed {
    id: String,
    kind: Kind,
    condition: Condition,
    deadline: Option<i64>,
    deadline_kind: Deadline,
    created: i64,
    inside_handoff: bool,
    row_state: &'static str,
    prompts: Vec<(String, bool)>,
}

fn other_condition(index: usize) -> Condition {
    match index {
        0 => Condition::Duration,
        1 => Condition::Terminal {
            uri: "cairn:~/terminal/t".into(),
            slug: "t".into(),
            owner: None,
            on: cairn_core::runs::batches::types::TerminalWaitEvent::Exit,
            phrase: None,
        },
        _ => Condition::RunBatch {
            request_id: "request".into(),
            commits: false,
            label: None,
            host: false,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        },
    }
}

fn mcp_condition(shape: Shape, id: &str, n: i64) -> (Condition, Vec<(String, bool)>) {
    let mut state = state();
    let mut prompts = Vec::new();
    let task = |state: &mut McpContinuationState, next: Option<i64>| {
        state.task = Some(McpTaskCoordinates {
            id: format!("{id}-task"),
            poll_interval_ms: 100,
        });
        state.next_poll_at_ms = next;
    };
    let future_poll = NOW + 500_000 + n;
    match shape {
        Shape::ContinueTool => {
            state.pending_operation = Some(PendingOperation::ContinueTool {
                operation_id: format!("{id}-op"),
                input_responses: serde_json::json!({}),
                request_state: None,
            })
        }
        Shape::UpdateTask => {
            task(&mut state, Some(future_poll));
            state.pending_operation = Some(PendingOperation::UpdateTask {
                operation_id: format!("{id}-op"),
                task_id: format!("{id}-task"),
                input_responses: serde_json::json!({}),
            });
        }
        Shape::InputUnasked => {
            state.pending_input_requests = Some(serde_json::json!([{"id": "q"}]))
        }
        Shape::InputNull => state.pending_input_requests = Some(serde_json::Value::Null),
        Shape::AwaitingUnanswered | Shape::AwaitingAnswered => {
            state.pending_input_requests = Some(serde_json::json!([{"id": "q"}]));
            state.pending_prompt_id = Some(format!("{id}-p"));
            prompts.push((format!("{id}-p"), shape == Shape::AwaitingAnswered));
        }
        Shape::PollDue => task(&mut state, Some(NOW - 100 - (n * 37) % 5_000)),
        Shape::PollFuture => task(&mut state, Some(future_poll)),
        Shape::TaskNoPoll => task(&mut state, None),
        Shape::Idle => {}
        Shape::Complete => {
            state.arguments = serde_json::json!({
                "__cairn_complete": cairn_core::internal::gateway::McpToolCallResult::from_text("done")
            })
        }
        Shape::SecondRound => {
            state.mrtr_round = 1;
            state.pending_input_requests = Some(serde_json::json!([{"id": "q2"}]));
            state.pending_prompt_id = Some(format!("{id}-p2"));
            prompts.push((format!("{id}-p1"), true));
            prompts.push((format!("{id}-p2"), false));
        }
        Shape::PollFutureAfterAnswer => {
            prompts.push((format!("{id}-p1"), true));
            task(&mut state, Some(future_poll));
        }
    }
    (Condition::McpContinuation { state }, prompts)
}

// WHY: Unique created_at values keep the fixture's ordering stable.
fn matrix(kinds: &[Kind], reps: usize) -> Vec<Seed> {
    let mut seeds = Vec::new();
    let (mut inside, mut outside, mut n) = (0_i64, 0_i64, 0_i64);
    for _ in 0..reps {
        for &kind in kinds {
            for row_state in ["pending", "resolving", "resolved", "cancelled"] {
                for deadline_kind in [Deadline::None, Deadline::Past, Deadline::Future] {
                    for inside_handoff in [false, true] {
                        n += 1;
                        let id = format!("w{n:05}");
                        let created = if inside_handoff {
                            inside += 1;
                            assert!(inside < INITIAL_PARK_HANDOFF_MS);
                            NOW - INITIAL_PARK_HANDOFF_MS + inside
                        } else {
                            outside += 1;
                            NOW - INITIAL_PARK_HANDOFF_MS - 1 - outside * 3
                        };
                        let deadline = match deadline_kind {
                            Deadline::None => None,
                            Deadline::Past => Some(NOW - 10 - n),
                            Deadline::Future => Some(NOW + 1_000_000 + n),
                        };
                        let (condition, prompts) = match kind {
                            Kind::Mcp(shape) => mcp_condition(shape, &id, n),
                            Kind::Other(index) => (other_condition(index), Vec::new()),
                        };
                        seeds.push(Seed {
                            id,
                            kind,
                            condition,
                            deadline,
                            deadline_kind,
                            created,
                            inside_handoff,
                            row_state,
                            prompts,
                        });
                    }
                }
            }
        }
    }
    seeds
}

// WHY: Seed in one transaction: a durable flush per statement makes the matrix
// prohibitively slow on hosts with high flush latency.
async fn write_seeds(db: &LocalDb, seeds: &[Seed]) {
    let seeds = Arc::new(seeds.to_vec());
    db.write(move |conn| {
            let seeds = seeds.clone();
            Box::pin(async move {
                for seed in seeds.iter() {
                    conn.execute(
                        "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES(?1,'job-1','run-1','session-1','turn-1',?1,'{}','pending',?2)",
                        params![seed.id.as_str(), seed.created],
                    )
                    .await?;
                    let columns = ConditionColumns::of(&seed.condition, seed.deadline)
                        .map_err(DbError::internal)?;
                    assert!(store_columns_for_test(conn, &seed.id, &columns, seed.deadline).await?);
                    write_prompts(conn, seed).await?;
                    if seed.row_state != "pending" {
                        conn.execute(
                            "UPDATE agent_waits SET state=?2 WHERE id=?1",
                            params![seed.id.as_str(), seed.row_state],
                        )
                        .await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap();
}

async fn write_prompts(conn: &TrackedConnection, seed: &Seed) -> DbResult<()> {
    for (prompt, answered) in &seed.prompts {
        conn.execute(
                "INSERT INTO prompts(id,run_id,questions,response,created_at,mcp_wait_id) VALUES(?1,'run-1','[]',?2,1,?3)",
                params![prompt.as_str(), answered.then_some("yes"), seed.id.as_str()],
            )
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn due_selection_differs_from_the_reference_only_where_intended() {
    let db = migrated_db().await;
    let kinds: Vec<Kind> = Shape::INTENDED_DIFFERENCES
        .into_iter()
        .map(Kind::Mcp)
        .collect();
    let seeds = matrix(&kinds, 1);
    write_seeds(&db, &seeds).await;

    let all = usize::MAX >> 1;
    let reference = query_due(&db, REFERENCE_DUE_SQL, NOW, all).await.unwrap();
    for _ in 0..2 {
        let selected = query_due(&db, DUE_SQL, NOW, all).await.unwrap();
        for seed in &seeds {
            let (in_reference, in_selected) =
                (reference.contains(&seed.id), selected.contains(&seed.id));
            let live = seed.row_state == "pending"
                && !seed.inside_handoff
                && seed.deadline_kind != Deadline::Past;
            match seed.kind {
                Kind::Mcp(Shape::Complete) if live => assert!(
                    !in_reference && in_selected,
                    "a stored completion is due at once: {}",
                    seed.id
                ),
                Kind::Mcp(Shape::SecondRound | Shape::PollFutureAfterAnswer) if live => {
                    assert!(
                        in_reference && !in_selected,
                        "an answer already consumed must not make {} ({:?}) due",
                        seed.id,
                        seed.kind
                    )
                }
                _ => assert_eq!(
                    in_reference, in_selected,
                    "{} ({:?}, {}, {:?}) must agree",
                    seed.id, seed.kind, seed.row_state, seed.deadline_kind
                ),
            }
        }
    }
}

#[tokio::test]
async fn the_backfill_derives_what_the_writer_derives() {
    use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("backfill.db")).await.unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "agent_waits_schedule_columns")
        .copied()
        .collect::<Vec<_>>();
    assert!(
        before.len() < TURSO_MIGRATIONS.len(),
        "the schedule-columns migration must be in the lineage"
    );
    MigrationRunner::new(before).run(&db).await.unwrap();
    seed_parents(&db).await;

    let kinds: Vec<Kind> = Shape::AGREEING
        .into_iter()
        .chain(Shape::INTENDED_DIFFERENCES)
        .map(Kind::Mcp)
        .chain((0..3).map(Kind::Other))
        .collect();
    let seeds = matrix(&kinds, 1);
    let transferred = seeds
        .iter()
        .position(|seed| seed.kind == Kind::Other(2) && seed.row_state == "resolved")
        .unwrap();
    let rows: Arc<Vec<(Seed, Option<&'static str>)>> = Arc::new(
        seeds
            .iter()
            .enumerate()
            .map(|(index, seed)| {
                let resolution = match seed.row_state {
                    "resolved" if index == transferred => {
                        Some(r#"{"outcome":"transferred_to_inner_wait"}"#)
                    }
                    "pending" => None,
                    _ => Some(r#"{"outcome":"elapsed"}"#),
                };
                (seed.clone(), resolution)
            })
            .collect(),
    );
    db.write(move |conn| {
            let rows = rows.clone();
            Box::pin(async move {
                for (seed, resolution) in rows.iter() {
                    let condition = serde_json::to_string(&seed.condition)
                        .map_err(|error| DbError::internal(error.to_string()))?;
                    conn.execute(
                        "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at,resolution_json) VALUES(?1,'job-1','run-1','session-1','turn-1',?1,?2,?3,?4,?5,?6)",
                        params![
                            seed.id.as_str(),
                            condition,
                            seed.deadline,
                            seed.row_state,
                            seed.created,
                            *resolution
                        ],
                    )
                    .await?;
                    write_prompts(conn, seed).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();

    for (index, seed) in seeds.iter().enumerate() {
        let stored = db
                .query_one(
                    "SELECT kind,due_at_ms,next_poll_at_ms,pending_prompt_id FROM agent_waits WHERE id=?1",
                    (seed.id.clone(),),
                    |row| {
                        Ok((
                            row.opt_text(0)?,
                            row.opt_i64(1)?,
                            row.opt_i64(2)?,
                            row.opt_text(3)?,
                        ))
                    },
                )
                .await
                .unwrap();
        let readable = matches!(seed.row_state, "pending" | "resolving") || index == transferred;
        let expected = if readable {
            let columns = ConditionColumns::of(&seed.condition, seed.deadline).unwrap();
            (
                Some(columns.kind.to_string()),
                columns.due_at_ms,
                columns.next_poll_at_ms,
                columns.pending_prompt_id,
            )
        } else {
            (None, None, None, None)
        };
        assert_eq!(
            stored, expected,
            "{} ({:?}, {})",
            seed.id, seed.kind, seed.row_state
        );
    }
}
