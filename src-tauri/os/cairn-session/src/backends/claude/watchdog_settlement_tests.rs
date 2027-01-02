use super::runtime::{
    ClaudeEof, ClaudeHost, ClaudeRuntime, NativeCompaction, ProviderLimitReport,
    CLAUDE_BACKEND_NAME,
};
use super::watchdog::{
    expire_claude_watchdog_lease, poll_claude_watchdog, settle_claude_watchdog_turn,
    ClaudeTurnProgressWatchdog, ClaudeWatchdogPoll, ClaudeWatchdogProcess,
    CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
};
use crate::agent_process::completion::{ClaudeTurnContext, ClaudeTurnOutcome};
use crate::agent_process::process::{AgentProcessState, RunOccupancy};
use crate::agent_process::stream::{TokenCounts, TranscriptEvent};
use crate::backends::run_state::run_backend_db;
use crate::runs::watchdog_ledger::WatchdogIdentity;
use crate::transcripts::stream_store::EventInsert;
use cairn_db::storage::LocalDb;
use cairn_db::storage::RowExt;
use cairn_domain::ContextTokenState;
use cairn_models::types::usage::ProviderUsageSnapshot;
use cairn_models::wire::claude_stream::RateLimitInfo;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Clock = Arc<Mutex<ClaudeTurnProgressWatchdog>>;
type Slot = Arc<Mutex<Option<WatchdogIdentity>>>;

async fn seeded_db(name: &str) -> Arc<LocalDb> {
    let db = Arc::new(cairn_db::storage::migrated_test_db(name).await);
    db.execute_batch(
        "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-1', 'chat', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run-1', 'live', 'sess-1', 1, 1, 'new');",
    )
    .await
    .unwrap();
    db
}

fn poll_decision(
    clock: &Clock,
    db: &Arc<LocalDb>,
    slot: &Slot,
    turn: &str,
    at: Instant,
) -> ClaudeWatchdogPoll {
    poll_occupancy(clock, db, slot, RunOccupancy::ServingTurn(turn.into()), at)
}

fn poll_occupancy(
    clock: &Clock,
    db: &Arc<LocalDb>,
    slot: &Slot,
    occupancy: RunOccupancy,
    at: Instant,
) -> ClaudeWatchdogPoll {
    poll_claude_watchdog(
        &mut clock.lock().unwrap(),
        Some(&occupancy),
        at,
        db,
        slot,
        ClaudeWatchdogProcess {
            run_id: "run-1",
            session_id: Some("sess-1"),
            boot_id: "boot-1",
        },
    )
}

fn awaiting_host(turn: &str) -> RunOccupancy {
    RunOccupancy::AwaitingHost {
        turn_id: turn.into(),
    }
}

fn slot_generation(slot: &Slot) -> String {
    slot.lock().unwrap().as_ref().unwrap().generation.clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_yielded_turn_holds_no_lease_and_its_successor_is_watched() {
    let db = seeded_db("claude-yield-successor.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    let polled = db.clone();
    tokio::task::spawn_blocking(move || {
        let db = polled;
        let now = Instant::now();
        assert_eq!(poll(&clock, &db, &slot, "turn-1", now), None);
        for waited in [Duration::from_secs(1), CLAUDE_TURN_NO_PROGRESS_TIMEOUT * 3] {
            assert_eq!(
                poll_occupancy(&clock, &db, &slot, awaiting_host("turn-1"), now + waited),
                ClaudeWatchdogPoll::Quiet
            );
            assert_eq!(slot_turn(&slot), None);
        }
        let resumed = now + CLAUDE_TURN_NO_PROGRESS_TIMEOUT * 4;
        assert_eq!(poll(&clock, &db, &slot, "turn-2", resumed), None);
        assert_eq!(slot_turn(&slot).as_deref(), Some("turn-2"));
        assert_eq!(
            poll(
                &clock,
                &db,
                &slot,
                "turn-2",
                resumed + CLAUDE_TURN_NO_PROGRESS_TIMEOUT
            )
            .as_deref(),
            Some("turn-2")
        );
    })
    .await
    .unwrap();
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "turn_yielded".into())
    );
    assert_eq!(lifecycle_count(&db, "turn-1", "armed").await, 1);
    assert_eq!(lifecycle_count(&db, "turn-1", "disarmed").await, 1);
    assert_eq!(lease(&db, "turn-2").await, ("active".into(), String::new()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_served_again_after_a_yield_is_rearmed_with_its_tools_still_pending() {
    let db = seeded_db("claude-yield-same-turn.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    let polled = db.clone();
    tokio::task::spawn_blocking(move || {
        let db = polled;
        let now = Instant::now();
        assert_eq!(poll(&clock, &db, &slot, "turn-1", now), None);
        let first = slot_generation(&slot);
        clock.lock().unwrap().set_pending_tool_count(1);
        let yielded = now + Duration::from_secs(1);
        poll_occupancy(&clock, &db, &slot, awaiting_host("turn-1"), yielded);
        assert_eq!(slot_turn(&slot), None);

        let resumed = yielded + Duration::from_secs(1);
        assert_eq!(poll(&clock, &db, &slot, "turn-1", resumed), None);
        assert_ne!(slot_generation(&slot), first);
        let silent = yielded + CLAUDE_TURN_NO_PROGRESS_TIMEOUT;
        assert_eq!(
            poll(&clock, &db, &slot, "turn-1", silent),
            None,
            "the outstanding tool still suppresses the clock"
        );
        clock.lock().unwrap().set_pending_tool_count(0);
        assert_eq!(
            poll(&clock, &db, &slot, "turn-1", silent).as_deref(),
            Some("turn-1")
        );
    })
    .await
    .unwrap();
    assert_eq!(lease(&db, "turn-1").await, ("active".into(), String::new()));
    assert_eq!(lifecycle_count(&db, "turn-1", "armed").await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_process_releases_its_lease_and_a_stale_one_is_replaced() {
    let db = seeded_db("claude-idle-release.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    let polled = db.clone();
    tokio::task::spawn_blocking(move || {
        let db = polled;
        let now = Instant::now();
        assert_eq!(poll(&clock, &db, &slot, "turn-1", now), None);
        poll_occupancy(&clock, &db, &slot, RunOccupancy::Idle, now);
        assert_eq!(slot_turn(&slot), None);

        assert_eq!(poll(&clock, &db, &slot, "turn-2", now), None);
        clock.lock().unwrap().observe_turn(Some("turn-3"), now);
        assert_eq!(slot_turn(&slot).as_deref(), Some("turn-2"));
        assert_eq!(poll(&clock, &db, &slot, "turn-3", now), None);
        assert_eq!(slot_turn(&slot).as_deref(), Some("turn-3"));
    })
    .await
    .unwrap();
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "turn_released".into())
    );
    assert_eq!(
        lease(&db, "turn-2").await,
        ("disarmed".into(), "provider_turn_replaced".into())
    );
}

fn rename_leases(db: &Arc<LocalDb>, from: &str, to: &str) {
    let db = db.clone();
    let sql = format!("ALTER TABLE {from} RENAME TO {to}");
    run_backend_db(CLAUDE_BACKEND_NAME, async move {
        db.execute_batch(&sql)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_release_that_failed_to_write_is_retried_while_yielded_and_on_resume() {
    let db = seeded_db("claude-release-retry.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    let polled = db.clone();
    tokio::task::spawn_blocking(move || {
        let db = polled;
        let now = Instant::now();
        let fail_release = |turn: &str| {
            assert_eq!(poll(&clock, &db, &slot, turn, now), None);
            let armed = slot_generation(&slot);
            rename_leases(&db, "codex_watchdog_leases", "unavailable_leases");
            for _ in 0..2 {
                poll_occupancy(&clock, &db, &slot, awaiting_host(turn), now);
                assert_eq!(slot_generation(&slot), armed, "the lease is still held");
            }
            rename_leases(&db, "unavailable_leases", "codex_watchdog_leases");
            armed
        };

        fail_release("turn-1");
        poll_occupancy(&clock, &db, &slot, awaiting_host("turn-1"), now);
        assert_eq!(slot_turn(&slot), None);

        let stale = fail_release("turn-2");
        assert_eq!(poll(&clock, &db, &slot, "turn-2", now), None);
        assert_eq!(slot_turn(&slot).as_deref(), Some("turn-2"));
        assert_ne!(slot_generation(&slot), stale);
    })
    .await
    .unwrap();
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "turn_yielded".into())
    );
    assert_eq!(lease(&db, "turn-2").await, ("active".into(), String::new()));
    assert_eq!(lifecycle_count(&db, "turn-2", "armed").await, 2);
    assert_eq!(lifecycle_count(&db, "turn-2", "disarmed").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_that_starts_on_a_yielded_turn_arms_nothing() {
    let db = seeded_db("claude-reader-starts-yielded.db").await;
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-1".to_string(),
        crate::agent_process::process::RunHandle::test_handle(Some("sess-1"), None),
    );
    assert!(process_state.yield_for_host("run-1", "turn-1"));
    let runtime = ClaudeRuntime {
        process_state: process_state.clone(),
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: Arc::new(HandoffHost {
            process_state,
            db: db.clone(),
            clear_flag_at_handoff: true,
            completes: Mutex::new(Vec::new()),
        }),
    };
    let stdout = concat!(
        r#"{"type":"assistant","uuid":"a1","session_id":"s1","message":{"role":"assistant","content":[{"type":"text","text":"waiting"}]}}"#,
        "\n"
    );
    let reader_db = db.clone();
    tokio::task::spawn_blocking(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-1",
            Some("sess-1".to_string()),
            None,
            false,
            Box::new(std::io::Cursor::new(stdout.as_bytes())),
            None,
            reader_db,
        );
    })
    .await
    .unwrap();
    assert_eq!(lifecycle_count(&db, "turn-1", "armed").await, 0);
}

struct ChannelStdout(std::sync::mpsc::Receiver<String>);

impl std::io::Read for ChannelStdout {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let Ok(line) = self.0.recv() else {
            return Ok(0);
        };
        buffer[..line.len()].copy_from_slice(line.as_bytes());
        Ok(line.len())
    }
}

async fn wait_for_lease(db: &LocalDb, turn: &str, state: &str, reason: &str) {
    let expected = (state.to_string(), reason.to_string());
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let found = db
            .query_opt(
                "SELECT state, COALESCE(terminal_reason, '') FROM codex_watchdog_leases
                      WHERE provider_turn_id = ?1",
                (turn.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        if found.as_ref() == Some(&expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{turn} is {found:?}, expected {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_process_releases_its_lease_before_the_late_result_and_rearms_on_resume() {
    let db = seeded_db("claude-park-reader.db").await;
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-1".to_string(),
        crate::agent_process::process::RunHandle::test_handle(Some("sess-1"), None),
    );
    process_state.set_current_turn_id("run-1", Some("turn-1"));
    let host = Arc::new(HandoffHost {
        process_state: process_state.clone(),
        db: db.clone(),
        clear_flag_at_handoff: true,
        completes: Mutex::new(Vec::new()),
    });
    let runtime = ClaudeRuntime {
        process_state: process_state.clone(),
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: host.clone(),
    };
    let (stdout, lines) = std::sync::mpsc::channel();
    let reader_db = db.clone();
    let reader = std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-1",
            Some("sess-1".to_string()),
            None,
            false,
            Box::new(std::io::BufReader::new(ChannelStdout(lines))),
            None,
            reader_db,
        );
    });
    let say = |line: &str| stdout.send(format!("{line}\n")).unwrap();

    say(
        r#"{"type":"assistant","uuid":"a1","session_id":"s1","message":{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"mcp__cairn__run","input":{}}]}}"#,
    );
    wait_for_lease(&db, "turn-1", "active", "").await;
    assert!(process_state.yield_for_host("run-1", "turn-1"));
    wait_for_lease(&db, "turn-1", "disarmed", "turn_yielded").await;

    assert!(process_state.transition_to_warm("run-1"));
    say(
        r#"{"type":"result","subtype":"error_during_execution","session_id":"s1","is_error":true}"#,
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while host.completes.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "the late result was not read");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    process_state.set_current_turn_id("run-1", Some("turn-2"));
    wait_for_lease(&db, "turn-2", "active", "").await;
    say(
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":false,"result":"done"}"#,
    );
    drop(stdout);
    tokio::task::spawn_blocking(move || reader.join().expect("reader thread"))
        .await
        .unwrap();

    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "turn_yielded".into())
    );
    assert_eq!(
        lease(&db, "turn-2").await,
        ("disarmed".into(), "provider_turn_completed".into())
    );
}

fn poll(clock: &Clock, db: &Arc<LocalDb>, slot: &Slot, turn: &str, at: Instant) -> Option<String> {
    match poll_decision(clock, db, slot, turn, at) {
        ClaudeWatchdogPoll::Quiet => None,
        ClaudeWatchdogPoll::Expired(identity) => Some(identity.provider_turn_id),
        ClaudeWatchdogPoll::Unleased(turn) => panic!("turn {turn} expired with no lease"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_settling_between_the_expiry_decision_and_the_expiry_wins() {
    let db = seeded_db("claude-settle-races-expiry.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    let (decided, raced, successor) = {
        let (db, clock, slot) = (db.clone(), clock.clone(), slot.clone());
        tokio::task::spawn_blocking(move || {
            let now = Instant::now();
            assert_eq!(poll(&clock, &db, &slot, "turn-1", now), None);
            let silent = now + CLAUDE_TURN_NO_PROGRESS_TIMEOUT;
            let ClaudeWatchdogPoll::Expired(decided) =
                poll_decision(&clock, &db, &slot, "turn-1", silent)
            else {
                panic!("turn-1 should have expired");
            };
            settle_claude_watchdog_turn(
                db.clone(),
                &clock,
                &slot,
                "turn-1",
                "provider_turn_completed",
            );
            let late = chrono::Utc::now().timestamp() + 3_600;
            let raced = expire_claude_watchdog_lease(db.clone(), &decided, late).unwrap();

            let next = silent + Duration::from_secs(1);
            assert_eq!(poll(&clock, &db, &slot, "turn-2", next), None);
            assert_eq!(slot_turn(&slot).as_deref(), Some("turn-2"));
            let ClaudeWatchdogPoll::Expired(successor) = poll_decision(
                &clock,
                &db,
                &slot,
                "turn-2",
                next + CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
            ) else {
                panic!("the successor is watched");
            };
            let successor_expired =
                expire_claude_watchdog_lease(db.clone(), &successor, late).unwrap();
            (decided, raced, (successor, successor_expired))
        })
        .await
        .unwrap()
    };
    assert_eq!(decided.provider_turn_id, "turn-1");
    assert!(!raced, "the expiry lost to the settlement");
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "provider_turn_completed".into())
    );
    assert_eq!(lifecycle_count(&db, "turn-1", "expired").await, 0);
    let (successor, successor_expired) = successor;
    assert_eq!(successor.provider_turn_id, "turn-2");
    assert!(successor_expired);
    assert_eq!(
        lease(&db, "turn-2").await,
        ("expired".into(), String::new())
    );
    assert_eq!(lifecycle_count(&db, "turn-2", "expired").await, 1);
}

struct HandoffHost {
    process_state: Arc<AgentProcessState>,
    db: Arc<LocalDb>,
    clear_flag_at_handoff: bool,
    completes: Mutex<Vec<(bool, Option<String>)>>,
}

impl HandoffHost {
    fn terminal_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.process_state
            .processes
            .lock()
            .unwrap()
            .get("run-1")
            .unwrap()
            .terminal_tool_called
            .clone()
    }
}

impl crate::transcripts::TranscriptHost for HandoffHost {
    fn insert_event(&self, event: EventInsert) -> Result<bool, String> {
        if event.event_type == "tool_result" {
            self.terminal_flag().store(true, Ordering::Release);
        }
        Ok(true)
    }
    fn finalize_stream(
        &self,
        _stream_id: &str,
        _version: i32,
        _event: Option<TranscriptEvent>,
        _counts: TokenCounts,
    ) -> Result<crate::transcripts::stream_store::FinalizedStream, String> {
        Err("no streaming in this script".to_string())
    }
    fn streams_changed(&self, _action: &str) {}
    fn event_committed(&self, _id: &str, _kind: &str, _data: &str, _counts: TokenCounts) {}
}

impl ClaudeHost for HandoffHost {
    fn transcripts(&self) -> &dyn crate::transcripts::TranscriptHost {
        self
    }
    fn error(&self, _message: &str) {}
    fn stop_process(&self) {}
    fn startup_rejected(&self, _message: &str) {}
    fn first_output(&self) {}
    fn initialized(&self) {}
    fn capture_output(&self, _output: serde_json::Value) {}
    fn rate_limit(&self, _snapshot: ProviderUsageSnapshot, _info: Option<&RateLimitInfo>) -> bool {
        false
    }
    fn provider_limit_result(&self, _report: ProviderLimitReport<'_>) -> bool {
        false
    }
    fn context_snapshot(&self, _snapshot: ContextTokenState) {}
    fn native_compaction(&self, _compaction: NativeCompaction) {}
    fn complete(&self, _outcome: ClaudeTurnOutcome, context: ClaudeTurnContext) {
        let db = self.db.clone();
        let follow_up = run_backend_db(CLAUDE_BACKEND_NAME, async move {
            db.query_opt(
                "SELECT state FROM codex_watchdog_leases WHERE provider_turn_id = 'turn-2'",
                (),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())
        })
        .unwrap();
        self.completes
            .lock()
            .unwrap()
            .push((context.terminal_interrupt_ack_pending, follow_up));
    }
    fn artifact_handoff(&self) {
        self.process_state
            .set_current_turn_id("run-1", Some("turn-2"));
        self.terminal_flag()
            .store(!self.clear_flag_at_handoff, Ordering::Release);
    }
    fn interrupt(&self) -> Result<(), String> {
        Ok(())
    }
    fn recover_watchdog(&self, _identity: &WatchdogIdentity, _now: i64) -> Result<(), String> {
        Ok(())
    }
    fn credential_rejected(&self) {}
    fn credential_acknowledged(&self, _generation: u64) {}
    fn eof(&self, _report: ClaudeEof) {}
}

async fn assert_handoff_ack_leaves_the_follow_up_to_its_own_result(clear_flag_at_handoff: bool) {
    let name = format!("claude-handoff-ack-{clear_flag_at_handoff}.db");
    let db = seeded_db(&name).await;
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-1".to_string(),
        crate::agent_process::process::RunHandle::test_handle(Some("sess-1"), None),
    );
    process_state.set_current_turn_id("run-1", Some("turn-1"));
    let host = Arc::new(HandoffHost {
        process_state: process_state.clone(),
        db: db.clone(),
        clear_flag_at_handoff,
        completes: Mutex::new(Vec::new()),
    });
    let runtime = ClaudeRuntime {
        process_state,
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: host.clone(),
    };
    let stdout = [
        r#"{"type":"assistant","uuid":"a1","session_id":"s1","message":{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"mcp__cairn__write","input":{}}]}}"#,
        r#"{"type":"user","uuid":"u1","session_id":"s1","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}}"#,
        r#"{"type":"result","subtype":"error_during_execution","session_id":"s1","is_error":true}"#,
        r#"{"type":"assistant","uuid":"a2","session_id":"s1","message":{"role":"assistant","content":[{"type":"text","text":"follow-up done"}]}}"#,
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":false,"result":"follow-up done"}"#,
    ]
    .join("\n")
        + "\n";
    let reader_db = db.clone();
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-1",
            Some("sess-1".to_string()),
            None,
            false,
            Box::new(std::io::Cursor::new(stdout.into_bytes())),
            None,
            reader_db,
        );
    })
    .join()
    .expect("reader thread");

    let completes = host.completes.lock().unwrap().clone();
    assert_eq!(
        completes,
        [
            (true, Some("active".to_string())),
            (false, Some("disarmed".to_string())),
        ],
        "the acknowledgement leaves the follow-up's lease live and is consumed"
    );
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "artifact_handoff".into())
    );
    assert_eq!(
        lease(&db, "turn-2").await,
        ("disarmed".into(), "provider_turn_completed".into())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handoff_ack_on_the_terminal_tool_path_is_consumed() {
    assert_handoff_ack_leaves_the_follow_up_to_its_own_result(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handoff_ack_on_the_ordinary_result_path_is_consumed() {
    assert_handoff_ack_leaves_the_follow_up_to_its_own_result(true).await;
}

fn slot_turn(slot: &Slot) -> Option<String> {
    slot.lock()
        .unwrap()
        .as_ref()
        .map(|identity| identity.provider_turn_id.clone())
}

async fn lease(db: &LocalDb, turn: &str) -> (String, String) {
    db.query_opt(
        "SELECT state, COALESCE(terminal_reason, '') FROM codex_watchdog_leases
              WHERE provider_turn_id = ?1",
        (turn.to_string(),),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn lifecycle_count(db: &LocalDb, turn: &str, kind: &str) -> i64 {
    db.query_opt(
        "SELECT COUNT(*) FROM codex_watchdog_lifecycle
              WHERE provider_turn_id = ?1 AND kind = ?2",
        (turn.to_string(), kind.to_string()),
        |row| Ok(row.get::<i64>(0)?),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_settled_turn_is_disarmed_and_its_lingering_marker_cannot_rearm_it() {
    let db = seeded_db("claude-settled-watchdog.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    {
        let (db, clock, slot) = (db.clone(), clock.clone(), slot.clone());
        tokio::task::spawn_blocking(move || {
            let now = Instant::now();
            assert_eq!(poll(&clock, &db, &slot, "turn-1", now), None);
            assert_eq!(slot_turn(&slot).as_deref(), Some("turn-1"));
            settle_claude_watchdog_turn(
                db.clone(),
                &clock,
                &slot,
                "turn-1",
                "provider_turn_completed",
            );
            assert_eq!(slot_turn(&slot), None);
            for later in [Duration::from_secs(1), CLAUDE_TURN_NO_PROGRESS_TIMEOUT * 2] {
                assert_eq!(poll(&clock, &db, &slot, "turn-1", now + later), None);
                assert_eq!(slot_turn(&slot), None, "the settled marker re-armed");
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "provider_turn_completed".into())
    );
    assert_eq!(lifecycle_count(&db, "turn-1", "armed").await, 1);
    assert_eq!(lifecycle_count(&db, "turn-1", "disarmed").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn settlement_reaches_only_the_live_lease_of_the_turn_it_names() {
    let db = seeded_db("claude-settled-watchdog-scope.db").await;
    let clock: Clock = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
        CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
    )));
    let slot: Slot = Arc::new(Mutex::new(None));
    let now = Instant::now();
    {
        let (db, clock, slot) = (db.clone(), clock.clone(), slot.clone());
        tokio::task::spawn_blocking(move || {
            assert_eq!(poll(&clock, &db, &slot, "turn-1", now), None);
            let later = now + Duration::from_secs(1);
            assert_eq!(poll(&clock, &db, &slot, "turn-2", later), None);
            settle_claude_watchdog_turn(
                db.clone(),
                &clock,
                &slot,
                "turn-1",
                "provider_turn_completed",
            );
            assert_eq!(slot_turn(&slot).as_deref(), Some("turn-2"));
            assert_eq!(
                poll(
                    &clock,
                    &db,
                    &slot,
                    "turn-2",
                    later + CLAUDE_TURN_NO_PROGRESS_TIMEOUT
                ),
                Some("turn-2".to_string()),
                "the next turn's clock kept running"
            );
        })
        .await
        .unwrap();
    }
    assert_eq!(
        lease(&db, "turn-1").await,
        ("disarmed".into(), "provider_turn_replaced".into())
    );
    assert_eq!(lease(&db, "turn-2").await, ("active".into(), String::new()));

    db.execute(
        "UPDATE codex_watchdog_leases SET state = 'recovery_claimed'
              WHERE provider_turn_id = 'turn-2'",
        (),
    )
    .await
    .unwrap();
    {
        let (db, clock, slot) = (db.clone(), clock.clone(), slot.clone());
        tokio::task::spawn_blocking(move || {
            settle_claude_watchdog_turn(
                db.clone(),
                &clock,
                &slot,
                "turn-2",
                "provider_turn_completed",
            );
        })
        .await
        .unwrap();
    }
    assert_eq!(
        lease(&db, "turn-2").await,
        ("recovery_claimed".into(), String::new())
    );
    assert_eq!(lifecycle_count(&db, "turn-2", "disarmed").await, 0);
}
