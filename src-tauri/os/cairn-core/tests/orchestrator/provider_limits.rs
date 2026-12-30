use cairn_core::internal::orchestrator::{wakes::*, Orchestrator};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_models::supply::CapacityRefusal;

fn hold() -> ProviderLimitHold {
    ProviderLimitHold {
        id: "stable-hold".into(),
        job_id: "j".into(),
        run_id: Some("r".into()),
        turn_id: Some("t".into()),
        kind: HoldKind::Yield,
        backend: "claude".into(),
        account_id: None,
        retry_not_before: Some(1000),
        boundary_source: "result_text".into(),
        observed_text: None,
        observed_count: 1,
        launch_attempts: 0,
        launch_failures_json: "[]".into(),
        state: "active".into(),
        created_at: 1,
        updated_at: 1,
        resolved_at: None,
        resume_gate: None,
        boundary_account_id: None,
        subject: None,
        resume_json: None,
    }
}

#[test]
fn a_launch_backoff_is_not_immediately_due() {
    for source in ["result_text", "account_switch", "recheck"] {
        let mut hold = hold();
        hold.boundary_source = source.into();
        hold.launch_attempts = 1;
        hold.launch_failures_json = r#"[{"at":1100,"retryable":true}]"#.into();
        if source == "recheck" {
            hold.retry_not_before = None;
            hold.updated_at = 1;
        }
        let backoff = hold.launch_backoff_until().unwrap();
        assert!(
            hold.next_due_at().unwrap() >= backoff,
            "the timer must not wake while resolve refuses launch backoff"
        );
        assert_eq!(hold.due_at(backoff - 1), None);
    }
}

#[test]
fn jitter_is_stable_bounded_and_a_gate_is_never_due() {
    let mut hold = hold();
    let due = hold.next_due_at().unwrap();
    assert!((1000..=1120).contains(&due));
    assert_eq!(hold.clone().next_due_at(), Some(due));
    assert_eq!(hold.due_at(due - 1), None);
    assert_eq!(hold.due_at(due), Some(due));
    hold.boundary_source = "account_switch".into();
    assert_eq!(
        hold.next_due_at(),
        Some(1000),
        "an account switch is not jittered"
    );
    hold.resume_gate = Some(RESUME_GATE_TOOL_IN_FLIGHT.into());
    assert_eq!(
        hold.due_at(i64::MAX),
        None,
        "a gated hold is never due, whatever its boundary"
    );
    assert!(!hold.releasable(), "nor released by a supply change");
    hold.resume_gate = Some(RESUME_GATE_LAUNCH_FAILED.into());
    assert_eq!(hold.due_at(i64::MAX), None);
}

#[test]
fn a_hold_with_no_reset_rechecks_on_a_bounded_clock() {
    for kind in [HoldKind::Yield, HoldKind::Launch, HoldKind::Resume] {
        let mut hold = hold();
        hold.kind = kind;
        hold.retry_not_before = None;
        hold.boundary_source = "recheck".into();
        hold.updated_at = 5_000;
        assert_eq!(hold.next_due_at(), Some(5_000 + SUPPLY_RECHECK_SECS));
        assert_eq!(hold.due_at(5_000 + SUPPLY_RECHECK_SECS - 1), None);
        assert!(hold.releasable());
        hold.state = "resolved".into();
        assert_eq!(hold.next_due_at(), None);
        assert!(!hold.releasable());
    }
}

#[test]
fn agy_holds_only_schedule_declared_resets() {
    for kind in [HoldKind::Yield, HoldKind::Launch, HoldKind::Resume] {
        let mut hold = hold();
        hold.backend = "agy".into();
        hold.kind = kind;
        hold.retry_not_before = None;
        assert_eq!(hold.next_due_at(), None);
        assert!(hold.releasable());
        hold.retry_not_before = Some(1000);
        assert!((1000..=1120).contains(&hold.next_due_at().unwrap()));
    }
}

const NOW: i64 = 10_000;

async fn loaded(db: &LocalDb, id: &str) -> ProviderLimitHold {
    let id = id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move { load_conn(conn, &id).await })
    })
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hold_writers_store_the_activity_they_leave() {
    use cairn_core::execution::queue::testing::{
        admit, assert_a_claim_spares, assert_activity, assert_job_facts, seed_project,
        seed_turn_job,
    };
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    seed_project(&db).await;
    seed_turn_job(&db, 1, "running", "running").await;
    assert_activity(&db, "e1", "active", "seeding").await;
    admit(&orch, "j1").await;
    let spares = |step: &'static str| assert_a_claim_spares(&orch, "e1", step);

    let armed = yield_and_arm_provider_limit_hold(
        &db,
        ProviderLimitObservation {
            job_id: "j1".into(),
            run_id: "r-j1".into(),
            turn_id: "t1".into(),
            backend: "claude".into(),
            account_id: None,
            retry_not_before: Some(NOW + 100),
            boundary_source: "rate_limit_event".into(),
            observed_text: None,
            resume_gate: None,
            boundary_account_id: None,
            now: NOW,
        },
    )
    .await
    .unwrap();
    assert_activity(&db, "e1", "active", "yield and arm").await;
    spares("with a timed provider hold armed").await;

    let (claimed, successor, _) = claim(&db, &armed.id, NOW, true).await.unwrap().unwrap();
    assert_activity(&db, "e1", "active", "claim (its successor is due)").await;
    spares("with the provider hold claimed").await;

    assert!(
        restore_after_launch_failure(&db, &claimed, &successor, NOW, "boom")
            .await
            .unwrap()
    );
    assert_activity(&db, "e1", "active", "restore after launch failure").await;
    spares("with the hold restored after a launch failure").await;

    hold_on_queue(&db, &loaded(&db, &armed.id).await, QUEUED, NOW)
        .await
        .unwrap();
    assert_activity(&db, "e1", "wanting", "hold on the queue").await;
    spares("with the release refused by the queue").await;

    rearm(&db, &loaded(&db, &armed.id).await, None, None, None, NOW)
        .await
        .unwrap();
    assert_job_facts(&db, "e1", "rearm with no reset").await;
    spares("with an ungated recheck armed").await;
    let queue_activity = db
        .read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
        .await
        .unwrap();
    assert_eq!(
        queue_activity.get("e1"),
        Some(&cairn_db::stored_status::jobs::Activity::Active),
        "an ungated recheck is still machine work even without a provider deadline"
    );

    let resume = arm_supply_hold(
        &db,
        SupplyRefusal {
            job_id: "j1".into(),
            kind: HoldKind::Resume,
            backend: "claude".into(),
            run_id: None,
            turn_id: Some("t1".into()),
            refusal: CapacityRefusal {
                subject: "claude/opus".into(),
                reason: "out of usage".into(),
                retry_at: Some(NOW + 50),
                retry_account: Some("acct".into()),
            },
            now: NOW,
        },
    )
    .await
    .unwrap();
    assert_eq!(loaded(&db, &armed.id).await.state, "superseded");
    assert_activity(&db, "e1", "active", "a supply hold supersedes the yield").await;
    spares("with a supply hold armed").await;

    assert!(claim_supply_hold(&db, &resume, NOW).await.unwrap());
    assert_job_facts(&db, "e1", "claim the supply hold").await;
    spares("with the supply hold claimed, before its successor owns the job").await;
    let claimed_activity = db
        .read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
        .await
        .unwrap();
    assert_eq!(
        claimed_activity.get("e1"),
        Some(&cairn_db::stored_status::jobs::Activity::Active),
        "the resolved claim still owes a successor"
    );

    let id = resume.id.clone();
    let restored = db
        .write(move |conn| {
            let id = id.clone();
            Box::pin(async move { restore_resume_claim_conn(conn, &id, NOW, "boom").await })
        })
        .await
        .unwrap();
    assert!(restored);
    assert_activity(&db, "e1", "active", "restore the resume claim").await;
    spares("with the resume claim restored").await;

    cancel_provider_limit_holds_for_job(&db, "j1")
        .await
        .unwrap();
    assert_activity(&db, "e1", "dormant", "cancel the job's holds").await;
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn this_machine() -> String {
    use cairn_models::accounts::crypto::{machine_marker, read_machine_id};
    machine_marker(&read_machine_id().unwrap())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn conversation_held_in(home: &std::path::Path) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let database = cairn_core::internal::backends::agy::retention::conversation_database(home, &id);
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    std::fs::write(database, "").unwrap();
    id
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_quota_hold_recovers_on_newer_positive_pinned_usage() {
    use cairn_core::execution::queue::testing::{seed_project, seed_turn_job};
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
    use std::os::unix::fs::DirBuilderExt;

    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    seed_project(&db).await;
    seed_turn_job(&db, 1, "running", "running").await;

    let uuid = uuid::Uuid::new_v4();
    let source = format!("acc_{uuid}");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(cairn_common::paths::agy_profile_home(uuid))
        .unwrap();
    let mut store =
        cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
    store
        .register_agy_profile(source.clone(), "pinned@example.test", None, NOW)
        .unwrap();
    let mut publish = |measured_at, remaining_percent| {
        store.accounts[0].health = Some(cairn_core::credentials::ProviderAccountHealth {
            windows: vec![ProviderUsageWindow {
                id: "weekly".into(),
                label: "Week".into(),
                scope: ProviderUsageScope::Weekly,
                scope_target: None,
                used_percent: 100.0 - remaining_percent,
                remaining_percent,
                resets_at: None,
                reset_at_text: None,
                window_duration_mins: None,
            }],
            blocked_until: None,
            blocked_until_declared: false,
            held: None,
            captured_at: measured_at,
            windows_captured_at: Some(measured_at),
        });
        orch.save_credential_store(store.clone()).unwrap();
    };
    publish(NOW, 50.0);
    orch.recover_agy_profiles().await.unwrap();
    db.execute(
        "UPDATE sessions SET backend='agy', account_id=?1, host_id=?2, backend_id=?3 WHERE id='s-j1'",
        (
            source.clone(),
            this_machine(),
            conversation_held_in(&cairn_common::paths::agy_profile_home(uuid)),
        ),
    )
    .await
    .unwrap();
    db.execute_script("UPDATE jobs SET current_session_id='s-j1' WHERE id='j1'")
        .await
        .unwrap();

    let hold = yield_and_arm_provider_limit_hold(
        &db,
        ProviderLimitObservation {
            job_id: "j1".into(),
            run_id: "r-j1".into(),
            turn_id: "t1".into(),
            backend: "agy".into(),
            account_id: Some(source.clone()),
            retry_not_before: None,
            boundary_source: "unknown".into(),
            observed_text: None,
            resume_gate: Some(RESUME_GATE_UNDECLARED_RESET),
            boundary_account_id: None,
            now: NOW,
        },
    )
    .await
    .unwrap();
    assert!(!hold_can_launch(&orch, &db, &hold, NOW + 1).await.unwrap());
    publish(NOW + 1, 0.0);
    assert!(!hold_can_launch(&orch, &db, &hold, NOW + 1).await.unwrap());
    publish(NOW + 2, 50.0);
    assert!(hold_can_launch(&orch, &db, &hold, NOW + 2).await.unwrap());

    let (_, successor, session) = claim(&db, &hold.id, NOW + 2, true).await.unwrap().unwrap();
    assert_eq!(session, "s-j1");
    assert!(
        !agy_successor_source_refused(&orch, &db, &successor, None, None, &source, NOW + 2,)
            .await
            .unwrap()
    );
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn holds_on_legacy_agy_conversations_release_by_residence() {
    use cairn_core::execution::queue::testing::{seed_project, seed_turn_job};
    use cairn_models::managed::{agy::AGY, testing::installed_release};
    use std::{os::unix::fs::DirBuilderExt, sync::Arc};

    let mut orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let root = tempfile::tempdir().unwrap();
    let tool = Arc::new(installed_release(&AGY, root.path(), "exit 0"));
    let mut runtime = orch.models_runtime().clone();
    runtime.managed.agy = tool.clone();
    orch.set_models_runtime_for_test(runtime);
    let db = orch.db.local.clone();
    seed_project(&db).await;
    seed_turn_job(&db, 1, "running", "complete").await;
    seed_turn_job(&db, 2, "running", "running").await;
    let uuid = uuid::Uuid::new_v4();
    let account = format!("acc_{uuid}");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(cairn_common::paths::agy_profile_home(uuid))
        .unwrap();
    let mut healthy =
        cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
    healthy
        .register_agy_profile(account.clone(), "profile@example.test", None, NOW)
        .unwrap();
    orch.save_credential_store(healthy.clone()).unwrap();
    orch.record_agy_quota_block(&account, NOW + 3600, NOW)
        .unwrap();
    let here = this_machine();
    let [first, second] = [(); 2].map(|()| conversation_held_in(&cairn_common::paths::agy_home()));
    db.execute_script(format!(
            "UPDATE sessions SET backend='agy', backend_id='{first}', host_id='{here}' WHERE id='s-j1';
             UPDATE sessions SET backend='agy', backend_id='{second}', account_id='{account}', host_id='{here}' WHERE id='s-j2';
             UPDATE jobs SET current_session_id='s-' || id WHERE id IN ('j1','j2');"
        ))
        .await
        .unwrap();

    let resume = arm_supply_hold(
        &db,
        SupplyRefusal {
            job_id: "j1".into(),
            kind: HoldKind::Resume,
            backend: "agy".into(),
            run_id: None,
            turn_id: Some("t1".into()),
            refusal: CapacityRefusal {
                subject: "agy/gemini-4-neon".into(),
                reason: "profiles are still recovering".into(),
                retry_at: None,
                retry_account: None,
            },
            now: NOW,
        },
    )
    .await
    .unwrap();
    assert!(!hold_can_launch(&orch, &db, &resume, NOW).await.unwrap());
    orch.recover_agy_profiles().await.unwrap();
    assert!(
        hold_can_launch(&orch, &db, &resume, NOW).await.unwrap(),
        "no profile can serve, so it resumes in the legacy home"
    );

    let armed = yield_and_arm_provider_limit_hold(
        &db,
        ProviderLimitObservation {
            job_id: "j2".into(),
            run_id: "r-j2".into(),
            turn_id: "t2".into(),
            backend: "agy".into(),
            account_id: Some(account.clone()),
            retry_not_before: Some(NOW + 3600),
            boundary_source: "result_text".into(),
            observed_text: None,
            resume_gate: None,
            boundary_account_id: Some(account.clone()),
            now: NOW,
        },
    )
    .await
    .unwrap();
    let clear_pins = cairn_core_base::storage::TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "clear_unhonoured_agy_pins")
        .unwrap();
    db.execute_script(clear_pins.sql()).await.unwrap();
    let held = loaded(&db, &armed.id).await;
    assert_eq!(
        (&held.account_id, &held.boundary_account_id),
        (&None, &None)
    );
    assert!(!hold_can_launch(&orch, &db, &held, NOW).await.unwrap());
    assert!(hold_can_launch(&orch, &db, &held, NOW + 3600)
        .await
        .unwrap());
    let current = tool.root().join("current.json");
    let ready_manifest = std::fs::read(&current).unwrap();
    let mut stale_manifest: serde_json::Value = serde_json::from_slice(&ready_manifest).unwrap();
    stale_manifest["integration"] = serde_json::json!(AGY.integration + 1);
    std::fs::write(&current, serde_json::to_vec(&stale_manifest).unwrap()).unwrap();
    assert!(tool.integration_update_reason().is_some());
    let reset = NOW + 3600;
    assert!(!hold_can_launch(&orch, &db, &held, reset).await.unwrap());
    let held = loaded(&db, &armed.id).await;
    assert_eq!(held.retry_not_before, Some(reset));
    std::fs::write(&current, ready_manifest).unwrap();
    assert!(hold_can_launch(&orch, &db, &held, reset).await.unwrap());

    orch.save_credential_store(healthy).unwrap();
    assert!(
        hold_can_launch(&orch, &db, &held, NOW).await.unwrap(),
        "the refusal was the legacy home's, so the profile can take over at once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_gated_refusal_arms_and_waits_for_the_operator() {
    use cairn_core::execution::queue::testing::{seed_project, seed_turn_job};
    for gate in [
        RESUME_GATE_AUTHENTICATION_REQUIRED,
        RESUME_GATE_UNDECLARED_RESET,
        RESUME_GATE_TOOL_IN_FLIGHT,
    ] {
        let db = cairn_core_base::storage::migrated_test_db(&format!("gate-{gate}.db")).await;
        seed_project(&db).await;
        seed_turn_job(&db, 1, "running", "running").await;
        let armed = yield_and_arm_provider_limit_hold(
            &db,
            ProviderLimitObservation {
                job_id: "j1".into(),
                run_id: "r-j1".into(),
                turn_id: "t1".into(),
                backend: "agy".into(),
                account_id: None,
                retry_not_before: None,
                boundary_source: "unknown".into(),
                observed_text: Some("authentication failed or timed out".into()),
                resume_gate: Some(gate),
                boundary_account_id: None,
                now: NOW,
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{gate}: {error}"));
        let hold = loaded(&db, &armed.id).await;
        assert_eq!(hold.resume_gate.as_deref(), Some(gate));
        assert_eq!(hold.due_at(i64::MAX), None, "{gate}");
        assert!(!hold.releasable(), "{gate}");
        let queue_activity = db
            .read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
            .await
            .unwrap();
        assert!(
            !queue_activity.contains_key("e1"),
            "{gate} waits on the operator"
        );
        assert_eq!(
            db.query_opt_text("SELECT hold_standing FROM jobs WHERE id='j1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("other"),
            "{gate}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_failed_gate_turns_a_working_hold_into_a_wait_on_the_operator() {
    use cairn_core::execution::queue::testing::{seed_project, seed_turn_job};
    let db = cairn_core_base::storage::migrated_test_db("gate-launch_failed.db").await;
    seed_project(&db).await;
    seed_turn_job(&db, 1, "running", "complete").await;
    db.execute_script("UPDATE jobs SET current_session_id='s-j1' WHERE id='j1';")
        .await
        .unwrap();
    let non_dormant = || async {
        db.read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
            .await
            .unwrap()
    };
    let held = arm_supply_hold(
        &db,
        SupplyRefusal {
            job_id: "j1".into(),
            kind: HoldKind::Resume,
            backend: "claude".into(),
            run_id: None,
            turn_id: Some("t1".into()),
            refusal: CapacityRefusal {
                subject: "claude/opus".into(),
                reason: "out of usage".into(),
                retry_at: None,
                retry_account: None,
            },
            now: NOW,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        non_dormant().await.get("e1"),
        Some(&cairn_db::stored_status::jobs::Activity::Active),
        "an ungated supply hold is machine work"
    );
    db.execute_script(
        "UPDATE sessions SET status='closed',terminal_reason='node_removed' WHERE id='s-j1';",
    )
    .await
    .unwrap();
    assert!(claim_supply_hold(&db, &held, NOW).await.unwrap());
    assert!(restore_resume(&db, &held.id).await);
    let hold = loaded(&db, &held.id).await;
    assert_eq!(hold.resume_gate.as_deref(), Some(RESUME_GATE_LAUNCH_FAILED));
    assert_eq!(hold.due_at(i64::MAX), None);
    assert!(
        !non_dormant().await.contains_key("e1"),
        "launch_failed waits on the operator"
    );
    assert_eq!(
        db.query_opt_text("SELECT hold_standing FROM jobs WHERE id='j1'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("other")
    );
}

async fn seeded(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
            r#"INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,model,selection,created_at,updated_at)
               VALUES('a','p','i','running','builder','builder','claude/opus','{"requirement":{"source":{"kind":"allotment"}}}',1,1),
                     ('b','p','i','running','reviewer','reviewer','claude/opus','{"requirement":{"source":{"kind":"pinned"}}}',1,1),
                     ('r','p','i','completed','other','other','claude/opus',NULL,1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session','r','claude','native','open',1,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run','p','i','r','session','exited','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('head','session','run','r',1,'completed','initial',1,1);
             UPDATE jobs SET current_turn_id='head' WHERE id='r';"#,
        )
        .await
        .unwrap();
    db
}

fn refused(job: &str, kind: HoldKind, retry_at: Option<i64>) -> SupplyRefusal {
    SupplyRefusal {
        job_id: job.into(),
        kind,
        backend: "claude".into(),
        run_id: None,
        turn_id: (kind == HoldKind::Resume).then(|| "head".into()),
        refusal: CapacityRefusal {
            subject: "claude/opus".into(),
            reason: "claude/opus cannot run now: every Claude account is out of usage".into(),
            retry_at,
            retry_account: retry_at.map(|_| "acct".into()),
        },
        now: NOW,
    }
}

async fn job(db: &LocalDb, id: &str) -> (String, Option<String>, Option<String>) {
    db.query_one(
        "SELECT status, model, selection FROM jobs WHERE id=?1",
        params![id],
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
    )
    .await
    .unwrap()
}

fn managed_hold_orch(
    db: std::sync::Arc<LocalDb>,
    root: &std::path::Path,
    tool: std::sync::Arc<cairn_models::managed::ManagedTool>,
) -> Orchestrator {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    let mut orch = Orchestrator::builder(
        Arc::new(DbState::new(
            db,
            Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        root.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let mut runtime = orch.models_runtime().clone();
    runtime.managed.claude = tool;
    orch.set_models_runtime_for_test(runtime);
    orch
}

fn add_managed_hold_account(orch: &Orchestrator) -> String {
    use cairn_core::credentials::{ApiProvider, ProviderAuth};

    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".into()]),
        ..Default::default()
    })
    .unwrap();
    orch.edit_account_store(|store| {
        Ok(store
            .add_account(
                ApiProvider::Anthropic,
                "Fixture".into(),
                ProviderAuth::ApiKey {
                    value: "sk-ant-hold-fixture".into(),
                },
                None,
                NOW,
            )
            .id)
    })
    .unwrap()
}

fn stale_claude_release(root: &std::path::Path) -> cairn_models::managed::ManagedTool {
    use cairn_models::managed::{claude::CLAUDE, testing::installed_release};

    let tool = installed_release(&CLAUDE, root, "exit 0");
    let current = tool.root().join("current.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&current).unwrap()).unwrap();
    manifest["integration"] = serde_json::json!(CLAUDE.integration + 1);
    std::fs::write(current, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(tool.integration_update_reason().is_some());
    tool
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_hold_settlement_notifies_only_for_cleared_integration_refusal() {
    use cairn_models::managed::{claude::CLAUDE, testing::installed_release};
    use std::{sync::Arc, time::Duration};

    for (integration_refused, release_installed) in [(false, true), (true, false), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(seeded("settled-launch-wake").await);
        db.execute(
            "UPDATE jobs SET model='opus', selection=NULL, agent_config_id='build' WHERE id='b'",
            (),
        )
        .await
        .unwrap();
        let tool = Arc::new(stale_claude_release(root.path()));
        let orch = managed_hold_orch(db.clone(), root.path(), tool);
        add_managed_hold_account(&orch);
        let probe = || {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::probe_launch(&orch, "b")
            })
        };
        let mut refused = refused("b", HoldKind::Launch, None);
        if integration_refused {
            refused.refusal = probe().await.unwrap().unwrap().supply.unwrap();
        }
        if release_installed {
            installed_release(&CLAUDE, root.path(), "exit 0");
            let ready = probe().await.unwrap().unwrap();
            assert!(ready.backend.is_some() && ready.supply.is_none());
        }
        let error = refused.refusal.reason.clone();
        let hold = arm_supply_hold(&db, refused).await.unwrap();
        let changed = orch.supply_changed();
        let _ = tokio::time::timeout(Duration::ZERO, changed.notified()).await;

        assert!(settle_supply_held_start(&orch, &db, "b", &error)
            .await
            .unwrap());
        assert_eq!(
            tokio::time::timeout(Duration::ZERO, changed.notified())
                .await
                .is_ok(),
            integration_refused && release_installed
        );
        assert_eq!(loaded(&db, &hold.id).await.state, "active");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_hold_wakes_from_disk_without_observing_installation() {
    use cairn_models::managed::{claude::CLAUDE, testing::installed_release};
    use std::sync::Arc;

    for lands_before_hold in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(seeded("managed-hold-disk").await);
        db.execute(
            "UPDATE jobs SET model='opus', selection=NULL, agent_config_id='build' WHERE id='b'",
            (),
        )
        .await
        .unwrap();
        let tool = Arc::new(stale_claude_release(root.path()));
        let orch = managed_hold_orch(db.clone(), root.path(), tool);
        add_managed_hold_account(&orch);
        let refusal = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::probe_launch(&orch, "b")
            })
            .await
            .unwrap()
            .unwrap()
            .supply
            .expect("the stale managed CLI blocks selection")
        };
        if lands_before_hold {
            installed_release(&CLAUDE, root.path(), "exit 0");
        }
        let hold = arm_supply_hold(
            &db,
            SupplyRefusal {
                refusal,
                ..refused("b", HoldKind::Launch, None)
            },
        )
        .await
        .unwrap();
        if !lands_before_hold {
            assert_eq!(release_holds_on_supply_change(&orch, NOW).await, 0);
            assert_eq!(loaded(&db, &hold.id).await.state, "active");
        }
        drop(orch);
        let tool = Arc::new(installed_release(&CLAUDE, root.path(), "exit 0"));
        assert!(tool.installed().is_some());
        let orch = managed_hold_orch(db.clone(), root.path(), tool);
        add_managed_hold_account(&orch);
        if lands_before_hold {
            let persisted = loaded(&db, &hold.id).await;
            assert!(resolve_provider_limit_hold(
                &orch,
                &persisted,
                persisted.next_due_at().unwrap()
            )
            .await
            .unwrap());
        } else {
            assert_eq!(release_holds_on_supply_change(&orch, NOW + 1).await, 1);
        }
        assert_eq!(loaded(&db, &hold.id).await.state, "resolved");
        assert_eq!(release_holds_on_supply_change(&orch, NOW + 2).await, 0);
    }
}

struct ManagedHoldDownload {
    package: Vec<u8>,
    attempt: std::sync::atomic::AtomicUsize,
    retrying: std::sync::mpsc::Sender<()>,
    finish: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl cairn_models::managed::Fetch for ManagedHoldDownload {
    fn download(
        &self,
        _url: &str,
        dest: &std::path::Path,
        _max_bytes: u64,
        _stop: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<(), cairn_models::managed::FetchError> {
        use cairn_models::managed::FetchError;
        use std::sync::atomic::Ordering;

        match self.attempt.fetch_add(1, Ordering::SeqCst) {
            0 => Err(FetchError::transient("fixture network offline")),
            1 => {
                self.retrying.send(()).unwrap();
                let _ = self.finish.lock().unwrap().recv();
                Err(FetchError::refused("fixture download refused"))
            }
            _ => std::fs::write(dest, &self.package)
                .map_err(|error| FetchError::refused(error.to_string())),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_resume_hold_records_retrying_and_terminal_install_reasons() {
    use cairn_models::managed::{claude::CLAUDE, testing, ManagedTool, RefusingSource};
    use std::sync::{mpsc, Arc, Mutex};
    use std::time::Duration;

    let root = tempfile::tempdir().unwrap();
    stale_claude_release(root.path());
    let version = "9.1.0";
    let package = testing::package_for(&CLAUDE, version, "echo '9.1.0 (Claude Code)'");
    let pin = testing::pin_for(&CLAUDE, version, &package);
    let (retrying, seen_retry) = mpsc::channel();
    let (finish, finishing) = mpsc::channel();
    let source = Arc::new(ManagedHoldDownload {
        package,
        attempt: Default::default(),
        retrying,
        finish: Mutex::new(finishing),
    });
    let tool = Arc::new(
        ManagedTool::new(
            &CLAUDE,
            root.path().join("tools").join(CLAUDE.name),
            root.path().join("bin"),
            Arc::new(RefusingSource),
            source,
        )
        .with_target(Some(
            (CLAUDE.host_target)().unwrap_or(CLAUDE.supported_targets[0]),
        ))
        .with_embedded_pin(pin)
        .with_backoff(vec![Duration::ZERO]),
    );
    let db = Arc::new(seeded("managed-hold-installer").await);
    let orch = managed_hold_orch(db.clone(), root.path(), tool.clone());
    let account = add_managed_hold_account(&orch);
    let hold = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
        .await
        .unwrap();
    let install = {
        let tool = tool.clone();
        tokio::task::spawn_blocking(move || tool.update())
    };
    tokio::task::spawn_blocking(move || seen_retry.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(release_holds_on_supply_change(&orch, NOW + 1).await, 0);
    let retrying = loaded(&db, &hold.id).await;
    assert_eq!(retrying.state, "active");
    assert!(retrying
        .observed_text
        .unwrap()
        .contains("fixture network offline"));

    finish.send(()).unwrap();
    assert!(install.await.unwrap().is_err());
    assert_eq!(release_holds_on_supply_change(&orch, NOW + 2).await, 0);
    let failed = loaded(&db, &hold.id).await;
    assert_eq!(failed.state, "active");
    assert!(failed
        .observed_text
        .unwrap()
        .contains("fixture download refused"));
    assert!(!provider_left_empty(&orch, &db, &hold, "claude")
        .await
        .unwrap());
    db.execute(
        "UPDATE jobs SET model='opus', selection=NULL, agent_config_id='build' WHERE id='a'",
        (),
    )
    .await
    .unwrap();
    let launch = arm_supply_hold(&db, refused("a", HoldKind::Launch, None))
        .await
        .unwrap();
    assert!(!release_on_supply_change(&orch, &launch, NOW + 2)
        .await
        .unwrap());
    let stopped = arm_supply_hold(&db, refused("b", HoldKind::Launch, None))
        .await
        .unwrap();
    cancel_provider_limit_holds_for_job(&db, "b").await.unwrap();
    assert!(tool.retry_if_idle().unwrap().is_ok());
    assert!(tool.installed().is_some());
    assert!(release_on_supply_change(&orch, &launch, NOW + 3)
        .await
        .unwrap());
    assert_eq!(loaded(&db, &launch.id).await.state, "resolved");

    orch.edit_account_store(|store| store.remove_account(&account).map(drop))
        .unwrap();
    assert!(provider_left_empty(&orch, &db, &hold, "claude")
        .await
        .unwrap());
    assert_eq!(release_holds_on_supply_change(&orch, NOW + 3).await, 0);
    assert_eq!(loaded(&db, &hold.id).await.state, "active");
    assert_eq!(loaded(&db, &stopped.id).await.state, "cancelled");
    assert_eq!(
        db.query_opt_text("SELECT current_turn_id FROM jobs WHERE id='r'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("head")
    );
}

#[tokio::test]
async fn a_launch_hold_returns_its_job_to_selection_and_coalesces() {
    let db = seeded("supply-hold-launch").await;
    let hold = arm_supply_hold(&db, refused("a", HoldKind::Launch, Some(NOW + 3600)))
        .await
        .unwrap();
    assert_eq!(hold.kind, HoldKind::Launch);
    assert_eq!(hold.boundary_source, "supply_reset");
    assert_eq!(hold.retry_not_before, Some(NOW + 3600));
    assert_eq!(hold.boundary_account_id.as_deref(), Some("acct"));
    assert_eq!(hold.subject.as_deref(), Some("claude/opus"));
    assert_eq!(hold.run_id, None, "a cold launch has no run yet");
    assert_eq!(
        job(&db, "a").await,
        ("pending".into(), None, None),
        "release selects afresh, so neither the selection nor the model it chose survives"
    );

    let again = arm_supply_hold(&db, refused("a", HoldKind::Launch, None))
        .await
        .unwrap();
    assert_eq!(again.id, hold.id, "one active hold per job");
    assert_eq!(again.observed_count, 2);
    assert_eq!(again.boundary_source, "recheck");
    assert_eq!(again.next_due_at(), Some(NOW + SUPPLY_RECHECK_SECS));
    assert_eq!(
        active_supply_hold(&db, "a").await.unwrap().map(|h| h.id),
        Some(hold.id)
    );
}

#[tokio::test]
async fn a_held_pin_stays_pinned() {
    let db = seeded("supply-hold-pin").await;
    arm_supply_hold(&db, refused("b", HoldKind::Launch, None))
        .await
        .unwrap();
    assert_eq!(
        job(&db, "b").await,
        ("pending".into(), Some("claude/opus".into()), None)
    );
}

async fn restore_resume(db: &LocalDb, id: &str) -> bool {
    let id = id.to_owned();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            restore_resume_claim_conn(conn, &id, NOW + 1, "temporary launch refusal").await
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_resume_hold_rests_on_its_head_and_leaves_the_job_alone() {
    let db = seeded("supply-hold-resume").await;
    let mut headless = refused("r", HoldKind::Resume, None);
    headless.turn_id = None;
    assert!(arm_supply_hold(&db, headless).await.is_err());
    assert!(arm_supply_hold(&db, refused("r", HoldKind::Yield, None))
        .await
        .is_err());

    let hold = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
        .await
        .unwrap();
    let payload =
        serde_json::json!({"cause":"addressed","message":"retained-inline-input"}).to_string();
    let captured =
        arm_supply_resume_hold(&db, refused("r", HoldKind::Resume, None), payload.clone())
            .await
            .unwrap();
    assert_eq!(captured.id, hold.id);
    assert_eq!(
        captured.resume_json.as_deref(),
        Some(payload.as_str()),
        "input and cause publish in the same arm transaction"
    );
    assert_eq!(hold.turn_id.as_deref(), Some("head"));
    assert_eq!(
        job(&db, "r").await,
        ("completed".into(), Some("claude/opus".into()), None)
    );
    db.execute(
        "UPDATE provider_limit_holds SET state='resolved',resolved_at=?2 WHERE id=?1",
        params![hold.id.as_str(), NOW],
    )
    .await
    .unwrap();
    assert!(
        restore_resume(&db, &hold.id).await,
        "failure before successor leaves a retryable hold"
    );
    assert_eq!(
        active_supply_hold(&db, "r")
            .await
            .unwrap()
            .unwrap()
            .turn_id
            .as_deref(),
        Some("head")
    );

    db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,end_reason,created_at,updated_at)
               VALUES('unserved','session','r',2,'head','cancelled','user','launch_refused',2,2);
             UPDATE jobs SET current_turn_id='unserved' WHERE id='r';"
        ).await.unwrap();
    db.execute(
        "UPDATE provider_limit_holds SET state='resolved' WHERE id=?1",
        (hold.id.clone(),),
    )
    .await
    .unwrap();
    assert!(restore_resume(&db, &hold.id).await);
    assert_eq!(
        db.query_opt_text("SELECT current_turn_id FROM jobs WHERE id='r'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("head")
    );
    assert!(db
        .query_opt_text("SELECT predecessor_id FROM turns WHERE id='unserved'", ())
        .await
        .unwrap()
        .is_none());

    db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('operator-head','session','r',3,'head','running','user',3,3);
             UPDATE jobs SET current_turn_id='operator-head' WHERE id='r';"
        ).await.unwrap();
    db.execute(
        "UPDATE provider_limit_holds SET state='resolved' WHERE id=?1",
        (hold.id.clone(),),
    )
    .await
    .unwrap();
    assert!(
        !restore_resume(&db, &hold.id).await,
        "never rewind an addressed running head"
    );

    db.execute_script(
            "UPDATE turns SET predecessor_id=NULL WHERE id='operator-head';
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,end_reason,created_at,updated_at)
               VALUES('wait-head','session','r',4,'head','cancelled','wait_resolved','launch_refused',4,4);
             UPDATE jobs SET current_turn_id='wait-head' WHERE id='r';
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,successor_turn_id,result_stored_at)
               VALUES('owned-wait','r','run','session','head','call','{}','resolving',1,'wait-head',1);"
        ).await.unwrap();
    db.execute(
        "UPDATE provider_limit_holds SET state='resolved',resume_json=?2 WHERE id=?1",
        params![hold.id.as_str(), r#"{"durable_wait":"owned-wait"}"#],
    )
    .await
    .unwrap();
    assert!(restore_resume(&db, &hold.id).await);
    let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
    assert_eq!(restored.turn_id.as_deref(), Some("wait-head"));
    assert_eq!(
        db.query_opt_text("SELECT state FROM turns WHERE id='wait-head'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("pending")
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT result_stored_at FROM agent_waits WHERE id='owned-wait'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        restored.created_at, hold.created_at,
        "retry keeps queue age"
    );
    for cause in ["system", "addressed"] {
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved',boundary_source='queue' WHERE id=?1",
            (hold.id.clone(),),
        )
        .await
        .unwrap();
        let input = serde_json::json!({"cause":cause,"message":"newer-input"}).to_string();
        db.execute(
                "INSERT INTO provider_limit_holds(id,job_id,turn_id,kind,backend,boundary_source,retry_not_before,state,created_at,updated_at,resume_json)
                 VALUES('replacement','r','wait-head','resume','claude','recheck',?1,'active',?2,?2,?3)",
                params![NOW+400,NOW+2,input.as_str()],
            ).await.unwrap();
        assert!(restore_resume(&db, &hold.id).await);
        let replacement = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert_eq!(replacement.resume_json.as_deref(), Some(input.as_str()));
        if cause == "addressed" {
            assert_eq!(replacement.boundary_source, "recheck");
            assert_eq!(replacement.retry_not_before, Some(NOW + 400));
            assert_eq!(replacement.created_at, NOW + 2);
        } else {
            assert_eq!(replacement.boundary_source, "queue");
            assert_eq!(replacement.retry_not_before, Some(NOW + 400));
            assert_eq!(replacement.created_at, hold.created_at);
            assert_eq!(replacement.launch_backoff_until(), Some(NOW + 301));
            assert!(!claim_supply_hold(&db, &replacement, NOW + 300)
                .await
                .unwrap());
            assert!(claim_supply_hold(&db, &replacement, NOW + 301)
                .await
                .unwrap());
        }
        db.execute(
            "DELETE FROM provider_limit_holds WHERE id='replacement'",
            (),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn finished_waits_never_become_failed_launches() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    for (wait_state, successor) in [
        ("resolved", Some("head")),
        ("resolved", None),
        ("cancelled", None),
    ] {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(seeded("finished-focus-wait").await);
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        let held = arm_supply_resume_hold(
            &db,
            refused("r", HoldKind::Resume, None),
            r#"{"durable_wait":"wait"}"#.into(),
        )
        .await
        .unwrap();
        db.execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,successor_turn_id,result_stored_at)
                 VALUES('wait','r','run','session','head','call','{}',?1,1,?2,1)",
                params![wait_state,successor],
            ).await.unwrap();
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved',boundary_source='queue' WHERE id=?1",
            params![held.id.as_str()],
        )
        .await
        .unwrap();
        for _ in 0..4 {
            assert!(!restore_resume(&db, &held.id).await);
            recover_undriven_resumes(&orch, &db, NOW).await.unwrap();
        }
        let row = db.query_one(
                "SELECT state,launch_attempts,launch_failures_json FROM provider_limit_holds WHERE id=?1",
                params![held.id.as_str()],
                |row| Ok((row.text(0)?,row.i64(1)?,row.text(2)?)),
            ).await.unwrap();
        assert_eq!(
            row,
            ("resolved".into(), 0, "[]".into()),
            "{wait_state} {successor:?}"
        );
        db.execute("UPDATE provider_limit_holds SET state='active',resume_gate='launch_failed',launch_attempts=3 WHERE id=?1", params![held.id.as_str()]).await.unwrap();
        recover_undriven_resumes(&orch, &db, NOW).await.unwrap();
        assert_eq!(
            db.query_opt_text(
                "SELECT state FROM provider_limit_holds WHERE id=?1",
                params![held.id.as_str()]
            )
            .await
            .unwrap()
            .as_deref(),
            Some("superseded")
        );
    }
}

#[tokio::test]
async fn transient_failures_keep_the_queue_and_history_without_a_terminal_gate() {
    let db = seeded("transient-focus-failures").await;
    let held = arm_supply_resume_hold(
        &db,
        refused("r", HoldKind::Resume, None),
        r#"{"cause":"system","message":"kept input"}"#.into(),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE provider_limit_holds SET boundary_source='queue' WHERE id=?1",
        params![held.id.as_str()],
    )
    .await
    .unwrap();
    for (index, cause) in [
        "launch contention",
        "capacity unavailable",
        "runner restarted",
    ]
    .into_iter()
    .enumerate()
    {
        let now = NOW + (index as i64) * 300;
        let hold = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert!(claim_supply_hold(&db, &hold, now).await.unwrap());
        let id = held.id.clone();
        db.write(move |conn| {
            let id = id.clone();
            Box::pin(async move { restore_resume_claim_conn(conn, &id, now, cause).await })
        })
        .await
        .unwrap();
        let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert!(restored.releasable());
        assert_eq!(restored.resume_gate, None);
        assert_eq!(restored.launch_attempts, index as i64 + 1);
        assert_eq!(restored.retry_not_before, Some(now + 300));
        assert_eq!(restored.launch_backoff_until(), Some(now + 300));
        assert!(
            !claim_supply_hold(&db, &hold, now + 299).await.unwrap(),
            "a stale release observation cannot bypass the durable backoff"
        );
        assert_eq!(restored.created_at, held.created_at);
        assert_eq!(restored.resume_json, held.resume_json);
        let failures: Vec<serde_json::Value> =
            serde_json::from_str(&restored.launch_failures_json).unwrap();
        assert_eq!(failures.len(), index + 1);
        assert_eq!(failures.last().unwrap()["cause"], cause);
        assert_eq!(failures.last().unwrap()["retryable"], true);
    }
    let hold = active_supply_hold(&db, "r").await.unwrap().unwrap();
    assert!(claim_supply_hold(&db, &hold, NOW + 900).await.unwrap());
}

#[tokio::test]
async fn a_terminal_session_gates_with_its_actual_cause() {
    let db = seeded("terminal-hold-session").await;
    let held = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
        .await
        .unwrap();
    db.execute_script("UPDATE jobs SET current_session_id='session' WHERE id='r'; UPDATE sessions SET status='closed',terminal_reason='node_removed' WHERE id='session';").await.unwrap();
    assert!(claim_supply_hold(&db, &held, NOW).await.unwrap());
    assert!(restore_resume(&db, &held.id).await);
    let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
    assert_eq!(
        restored.resume_gate.as_deref(),
        Some(RESUME_GATE_LAUNCH_FAILED)
    );
    let failures: Vec<serde_json::Value> =
        serde_json::from_str(&restored.launch_failures_json).unwrap();
    assert_eq!(failures[0]["retryable"], false);
    assert!(failures[0]["cause"]
        .as_str()
        .unwrap()
        .contains("closed (node_removed)"));
}

#[tokio::test]
async fn a_resolved_wait_with_an_unlaunched_successor_remains_retryable() {
    let db = seeded("resolved-wait-cold-refusal").await;
    let held = arm_supply_resume_hold(
        &db,
        refused("r", HoldKind::Resume, None),
        r#"{"durable_wait":"wait"}"#.into(),
    )
    .await
    .unwrap();
    db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('cold','session','r',2,'head','pending','wait_resolved',2,2);
             UPDATE jobs SET current_turn_id='cold' WHERE id='r';
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,successor_turn_id,result_stored_at)
               VALUES('wait','r','run','session','head','call','{}','resolved',1,'cold',1);",
        ).await.unwrap();
    db.execute(
        "UPDATE provider_limit_holds SET state='resolved',boundary_source='queue' WHERE id=?1",
        params![held.id.as_str()],
    )
    .await
    .unwrap();
    assert!(restore_provider_hold_after_admission_failure(
        &db,
        "cold",
        NOW,
        "session memory temporarily unavailable"
    )
    .await
    .unwrap());
    let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
    assert_eq!(restored.turn_id.as_deref(), Some("cold"));
    assert_eq!(restored.resume_gate, None);
    assert_eq!(restored.retry_not_before, Some(NOW + 300));
    assert_eq!(
        db.query_opt_text("SELECT state FROM agent_waits WHERE id='wait'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("resolving")
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT result_stored_at FROM agent_waits WHERE id='wait'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn each_kind_is_orphaned_by_its_own_rule() {
    let db = seeded("supply-hold-orphans").await;
    let launch = arm_supply_hold(&db, refused("a", HoldKind::Launch, None))
        .await
        .unwrap();
    let resume = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
        .await
        .unwrap();
    assert_eq!(
        supersede_orphaned_provider_limit_holds(&db, NOW)
            .await
            .unwrap(),
        0,
        "a pending launch and a resting head both still own their holds"
    );

    db.execute_script(
            "UPDATE jobs SET status='running' WHERE id='a';
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('next','session','run','r',2,'running','user',2,2);
             UPDATE jobs SET current_turn_id='next' WHERE id='r';",
        )
        .await
        .unwrap();
    assert_eq!(
        supersede_orphaned_provider_limit_holds(&db, NOW)
            .await
            .unwrap(),
        2
    );
    let active: Vec<String> = load_active_provider_limit_holds(&db)
        .await
        .unwrap()
        .into_iter()
        .map(|hold| hold.id)
        .collect();
    assert!(!active.contains(&launch.id) && !active.contains(&resume.id));
    assert!(active_supply_hold(&db, "a").await.unwrap().is_none());
}
