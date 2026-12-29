use cairn_core::models::SessionStatus;
use cairn_core::sessions::queries::testing::*;
use cairn_core::sessions::queries::*;
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

async fn seed_provider_change(file: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(file).await;
    db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES ('ws-pc', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('proj-pc', 'ws-pc', 'Project', 'PC', '/tmp/pc', 1, 1);
             INSERT INTO jobs(id, project_id, status, model, selection, current_session_id, created_at, updated_at)
              VALUES ('job-pc', 'proj-pc', 'running', 'claude-opus-4', '{}', 'sess-pc-1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sess-pc-1', 'job-pc', 'claude', 'open', 1, 1, 1);",
        )
        .await
        .expect("seed a node mid-conversation on claude");
    db
}

async fn job_model(db: &LocalDb) -> Option<String> {
    db.query_text("SELECT model FROM jobs WHERE id = 'job-pc'", ())
        .await
        .expect("read the job's model")
}

async fn job_selection(db: &LocalDb) -> Option<String> {
    db.query_opt_text("SELECT selection FROM jobs WHERE id = 'job-pc'", ())
        .await
        .expect("read the job's selection")
}

async fn current_session(db: &LocalDb) -> Option<String> {
    db.query_text(
        "SELECT current_session_id FROM jobs WHERE id = 'job-pc'",
        (),
    )
    .await
    .expect("read the job's current session")
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_all(sql, (), |row| row.i64(0))
        .await
        .expect("count rows")
        .first()
        .copied()
        .unwrap_or_default()
}

fn provider_change_to_codex() -> Option<RotationCommit> {
    Some(RotationCommit::provider_change(
        "claude",
        "codex",
        JobModelUpdate::Write("gpt-5-codex"),
        Some("run-pc".to_string()),
    ))
}

fn operator_compact_boundary(run_id: &str) -> Option<RotationCommit> {
    Some(RotationCommit {
        model: None,
        boundary: Some(BoundaryCommit {
            run_id: run_id.to_string(),
            turn_id: None,
            payload: serde_json::json!({
                "kind": "digest_reseed",
                "fromBackend": "claude",
                "toBackend": "claude",
                "model": null,
                "seedBytes": 42,
                "initiatedBy": "operator",
            }),
        }),
        adopt_pending_turn: None,
        successor_account: None,
    })
}

#[tokio::test]
async fn agy_successor_keeps_its_own_pin_and_no_provider_id() {
    let db = seed_provider_change("agy-account-rotation.db").await;
    db.execute_script(
        "UPDATE sessions SET backend='agy', account_id='first', backend_id='old-acp'
             WHERE id='sess-pc-1';",
    )
    .await
    .unwrap();
    let source = get(&db, "sess-pc-1").await.unwrap();
    let successor = rotate_job_session_with_backend(
        &db,
        &source,
        "job-pc",
        "agy",
        RotationReason::Reseed,
        Some(RotationCommit {
            successor_account: Some("second".into()),
            ..Default::default()
        }),
        &CapturingEmitter::new(),
    )
    .await
    .unwrap();

    let stored = get(&db, &successor.id).await.unwrap();
    assert_eq!(stored.account_id.as_deref(), Some("second"));
    assert_eq!(stored.backend_id, None);
    let predecessor = get(&db, &source.id).await.unwrap();
    assert_eq!(predecessor.account_id.as_deref(), Some("first"));
    assert_eq!(predecessor.backend_id.as_deref(), Some("old-acp"));
    assert_eq!(
        current_session(&db).await.as_deref(),
        Some(successor.id.as_str())
    );
}

#[tokio::test]
async fn an_operator_compact_closes_the_session_with_its_boundary() {
    let db = seed_provider_change("operator-compact-rotation.db").await;
    db.execute_script(
        "INSERT INTO runs(id, job_id, status, created_at, updated_at)
              VALUES ('run-pc', 'job-pc', 'exited', 1, 1);",
    )
    .await
    .expect("the job has a run whose transcript carries the boundary");
    let source = get(&db, "sess-pc-1").await.expect("source session");

    let successor = rotate_job_session_with_backend(
        &db,
        &source,
        "job-pc",
        "claude",
        RotationReason::OperatorCompact,
        operator_compact_boundary("run-pc"),
        &CapturingEmitter::new(),
    )
    .await
    .expect("the compaction rotates");

    assert_eq!(
        current_session(&db).await.as_deref(),
        Some(successor.id.as_str())
    );
    assert_eq!(
        db.query_text(
            "SELECT status || '/' || terminal_reason FROM sessions WHERE id = 'sess-pc-1'",
            ()
        )
        .await
        .expect("read the predecessor")
        .as_deref(),
        Some("closed/operator_compact")
    );
    let payload = db
            .query_text(
                "SELECT data FROM events WHERE event_type = 'system:session_boundary' AND session_id = 'sess-pc-1'",
                (),
            )
            .await
            .expect("read the boundary")
            .expect("exactly one boundary on the predecessor");
    let payload: serde_json::Value = serde_json::from_str(&payload).expect("boundary json");
    let raw = payload.get("raw").unwrap_or(&payload);
    assert_eq!(raw["kind"], "digest_reseed", "{payload}");
    assert_eq!(raw["initiatedBy"], "operator", "{payload}");
    assert_eq!(
        job_model(&db).await.as_deref(),
        Some("claude-opus-4"),
        "a compaction changes no model"
    );
}

#[tokio::test]
async fn a_provider_change_writes_the_model_and_boundary_with_the_swap() {
    let db = seed_provider_change("provider-change-writes-with-swap.db").await;
    db.execute_script(
        "INSERT INTO runs(id, job_id, status, created_at, updated_at)
              VALUES ('run-pc', 'job-pc', 'live', 1, 1);",
    )
    .await
    .expect("the job has a run whose transcript carries the boundary");
    let source = get(&db, "sess-pc-1").await.expect("source session");

    let successor = rotate_job_session_with_backend(
        &db,
        &source,
        "job-pc",
        "codex",
        RotationReason::ProviderChange,
        provider_change_to_codex(),
        &CapturingEmitter::new(),
    )
    .await
    .expect("the provider change commits");

    assert_eq!(successor.backend, "codex");
    assert_eq!(
        job_model(&db).await.as_deref(),
        Some("gpt-5-codex"),
        "the rotation must carry the model the successor will launch"
    );
    assert_eq!(job_selection(&db).await, None);
    assert_eq!(
        current_session(&db).await.as_deref(),
        Some(successor.id.as_str()),
        "the job must point at the successor"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:session_boundary'"
        )
        .await,
        1,
        "exactly one boundary marks the replacement"
    );
}

#[tokio::test]
async fn a_lost_swap_leaves_the_model_session_and_boundary_all_unchanged() {
    let db = seed_provider_change("provider-change-lost-swap.db").await;
    let source = get(&db, "sess-pc-1").await.expect("source session");

    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sess-pc-2', 'job-pc', 'claude', 'open', 2, 1, 1);
             UPDATE jobs SET current_session_id = 'sess-pc-2' WHERE id = 'job-pc';",
    )
    .await
    .expect("a concurrent rotation moves the job");

    rotate_job_session_with_backend(
        &db,
        &source,
        "job-pc",
        "codex",
        RotationReason::ProviderChange,
        provider_change_to_codex(),
        &CapturingEmitter::new(),
    )
    .await
    .expect_err("a rotation that lost the swap must fail");

    assert_eq!(
        job_model(&db).await.as_deref(),
        Some("claude-opus-4"),
        "the model must not survive the transition that failed to carry it"
    );
    assert_eq!(job_selection(&db).await.as_deref(), Some("{}"));
    assert_eq!(
        current_session(&db).await.as_deref(),
        Some("sess-pc-2"),
        "the losing rotation must not re-point the job"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM sessions WHERE backend = 'codex'").await,
        0,
        "no successor may be left on the new provider"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:session_boundary'"
        )
        .await,
        0,
        "a replacement that did not happen must not be announced"
    );
}

#[tokio::test]
async fn a_boundary_that_cannot_be_written_rolls_back_the_whole_transition() {
    let db = seed_provider_change("provider-change-unwritable-boundary.db").await;
    let source = get(&db, "sess-pc-1").await.expect("source session");

    rotate_job_session_with_backend(
        &db,
        &source,
        "job-pc",
        "codex",
        RotationReason::ProviderChange,
        provider_change_to_codex(),
        &CapturingEmitter::new(),
    )
    .await
    .expect_err("a rotation whose boundary cannot be written must fail");

    assert_eq!(
        job_model(&db).await.as_deref(),
        Some("claude-opus-4"),
        "the model must roll back with the rotation it belonged to"
    );
    assert_eq!(
        current_session(&db).await.as_deref(),
        Some("sess-pc-1"),
        "the job must still point at the session it never left"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM sessions").await,
        1,
        "the successor must not outlive the transaction that minted it"
    );
    let (status, backend) = db
        .query_all(
            "SELECT status, backend FROM sessions WHERE id = 'sess-pc-1'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .expect("read the predecessor")
        .pop()
        .expect("the predecessor still exists");
    assert_eq!(
        (status.as_str(), backend.as_str()),
        ("open", "claude"),
        "the predecessor must not be closed by a replacement that rolled back"
    );
}

#[tokio::test]
async fn rotating_the_active_session_announces_the_job_change() {
    let db = cairn_core_base::storage::migrated_test_db("session-rotation-emit.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES ('ws-rot', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('proj-rot', 'ws-rot', 'Project', 'ROT', '/tmp/rot', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
              VALUES ('job-rot', 'proj-rot', 'running', 'sess-rot-1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sess-rot-1', 'job-rot', 'claude', 'open', 1, 1, 1);",
    )
    .await
    .expect("seed a node on its first session");

    let source = get(&db, "sess-rot-1").await.expect("source session");
    let emitter = CapturingEmitter::new();
    let successor = rotate_job_session_with_backend(
        &db,
        &source,
        "job-rot",
        "claude",
        RotationReason::Reseed,
        None,
        &emitter,
    )
    .await
    .expect("rotation succeeds");

    assert_eq!(successor.parent_session_id.as_deref(), Some("sess-rot-1"));

    let changes = emitter.events_named("db-change");
    assert_eq!(changes.len(), 1, "exactly one announcement: {changes:?}");
    assert_eq!(changes[0]["table"], "jobs");
    assert_eq!(changes[0]["jobId"], "job-rot");
    // WHY: Frontend invalidation is keyed by project as well as job; it does not scan cached queries for matching IDs.
    assert_eq!(changes[0]["projectId"], "proj-rot");

    let current = db
        .query_one(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            params!["job-rot"],
            |row| row.text(0),
        )
        .await
        .expect("read back the active session");
    assert_eq!(current, successor.id);
}

#[tokio::test]
async fn session_rotation_inherits_channel_delivery_cursor() {
    let db = cairn_core_base::storage::migrated_test_db("session-rotation-channel-cursor.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('w', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'w', 'Project', 'proj', '/tmp/proj', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i', 'p', 1, 'Issue', 'active', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
               VALUES ('j', 'p', 'i', 'running', 's1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('s1', 'j', 'claude', 'open', 1, 1, 1);
             INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
               VALUES ('old', 'issue', 'proj/1', 'planner', 'before rotation', 2);
             UPDATE sessions
                SET channel_cursor_rowid = (SELECT rowid FROM messages WHERE id = 'old')
              WHERE id = 's1';",
        )
        .await
        .expect("seed a delivered channel message");

    let source = get(&db, "s1").await.expect("source session");
    let successor = rotate_job_session_with_backend(
        &db,
        &source,
        "j",
        "claude",
        RotationReason::Compaction,
        None,
        &CapturingEmitter::new(),
    )
    .await
    .expect("manual compaction rotates the session");

    let inherited_cursor = db
        .query_opt_i64(
            "SELECT channel_cursor_rowid FROM sessions WHERE id = ?1",
            params![successor.id.as_str()],
        )
        .await
        .expect("read successor cursor");
    assert!(
        inherited_cursor.is_some(),
        "successor forgot the delivery cursor"
    );

    let pending =
        cairn_core::internal::orchestrator::session::pending_channel_messages_for_job(&db, "j", 20)
            .await
            .expect("list pending messages after rotation");
    assert!(
        pending.is_empty(),
        "a message delivered before rotation was offered again"
    );

    db.execute(
        "INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
             VALUES ('new', 'issue', 'proj/1', 'planner', 'after rotation', 3)",
        (),
    )
    .await
    .expect("insert a post-rotation message");

    let pending =
        cairn_core::internal::orchestrator::session::pending_channel_messages_for_job(&db, "j", 20)
            .await
            .expect("list newly pending messages");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].content, "after rotation");
}

#[tokio::test]
async fn rotation_closes_the_session_it_replaced() {
    let db = cairn_core_base::storage::migrated_test_db("session-rotation-closes-source.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES ('ws', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('proj', 'ws', 'Project', 'proj', '/tmp/proj', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
              VALUES ('job', 'proj', 'running', 'sess-1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sess-1', 'job', 'claude', 'open', 1, 1, 1);",
    )
    .await
    .expect("seed a node on its first session");

    let source = get(&db, "sess-1").await.expect("source session");
    let successor = rotate_job_session_with_backend(
        &db,
        &source,
        "job",
        "codex",
        RotationReason::BackendChange,
        None,
        &CapturingEmitter::new(),
    )
    .await
    .expect("a cross-provider model change rotates the session");

    let replaced = get(&db, "sess-1").await.expect("read back the predecessor");
    assert_eq!(replaced.status, SessionStatus::Closed);
    assert_eq!(
        replaced.terminal_reason.as_deref(),
        Some("rotated_backend_change"),
        "the predecessor must name the rotation that ended it"
    );
    assert!(
        replaced.closed_at.is_some(),
        "a closed session records when it closed"
    );
    assert_eq!(
        replaced.replaced_by_id.as_deref(),
        Some(successor.id.as_str())
    );

    let live = get(&db, &successor.id)
        .await
        .expect("read back the successor");
    assert_eq!(
        live.status,
        SessionStatus::Open,
        "exactly one session of a lineage reads open, and it is the newest"
    );
    assert_eq!(
        live.backend, "codex",
        "the successor records the provider that will actually spawn"
    );
    assert!(
        live.backend_id.is_none(),
        "the provider handle is unknown until the successor starts"
    );
}

#[tokio::test]
async fn cross_provider_rotation_refuses_a_same_provider_target() {
    let db = cairn_core_base::storage::migrated_test_db("session-rotation-provider-guard.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj', 'ws', 'Project', 'proj', '/tmp/proj', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('job', 'proj', 'running', 'sess-1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
               VALUES ('sess-1', 'job', 'claude', 'native-handle', 'open', 1, 1, 1);",
        )
        .await
        .expect("seed an open Claude session");

    let source = get(&db, "sess-1").await.expect("source session");
    rotate_job_session_with_backend(
        &db,
        &source,
        "job",
        "claude",
        RotationReason::BackendChange,
        None,
        &CapturingEmitter::new(),
    )
    .await
    .expect_err("a claude-to-claude replacement is a lifecycle bug");

    let unchanged = get(&db, "sess-1").await.expect("source remains current");
    assert_eq!(unchanged.status, SessionStatus::Open);
    assert_eq!(unchanged.backend_id.as_deref(), Some("native-handle"));
    assert_eq!(
        db.query_opt_text("SELECT current_session_id FROM jobs WHERE id = 'job'", (),)
            .await
            .expect("read current session")
            .as_deref(),
        Some("sess-1")
    );
}

#[tokio::test]
async fn rotation_leaves_an_already_terminal_predecessor_its_own_reason() {
    let db = cairn_core_base::storage::migrated_test_db("session-rotation-keeps-reason.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES ('ws', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('proj', 'ws', 'Project', 'proj', '/tmp/proj', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
              VALUES ('job', 'proj', 'running', 'sess-1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason,
                                  sequence, created_at, closed_at, updated_at)
              VALUES ('sess-1', 'job', 'codex', 'closed',
                      'provider_silence_already_terminal_reconciled', 1, 1, 9, 9);",
    )
    .await
    .expect("seed a session an older build closed on provider silence");

    let source = get(&db, "sess-1").await.expect("source session");
    rotate_job_session_with_backend(
        &db,
        &source,
        "job",
        "codex",
        RotationReason::RecoveryReplacement,
        None,
        &CapturingEmitter::new(),
    )
    .await
    .expect("a continuation rotates off the reconciled session");

    let replaced = get(&db, "sess-1").await.expect("read back the predecessor");
    assert_eq!(
        replaced.terminal_reason.as_deref(),
        Some("provider_silence_already_terminal_reconciled"),
        "the rotation must not overwrite a real cause of death"
    );
    assert_eq!(
        replaced.closed_at,
        Some(9),
        "nor move when the conversation actually ended"
    );
}
