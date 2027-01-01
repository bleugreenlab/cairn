use crate::common;
use crate::mcp_run_execution_fixtures::*;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::RealProcessSpawner;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use cairn_mcp::handlers::run::handle_run;
use serde_json::{json, Value};
use tempfile::TempDir;

const TWO_WAVE_SCRIPT: &str = r#"import { parallel, output } from "@cairn/harness";
import { write } from "@cairn/sdk";
import { existsSync, writeFileSync } from "node:fs";

const wave = (n: number) =>
  parallel(
    [0, 1, 2].map((i) => () =>
      write({ target: "cairn:~/progress", mode: "append", payload: { kind: "log", text: `wave-${n}-${i}` } }),
    ),
  );

await wave(1);
writeFileSync(MARKER, "");
while (!existsSync(RELEASE)) await Bun.sleep(100);
await wave(2);
await output("both waves landed");
"#;

fn workflow_confines_here(test: &str) -> bool {
    let here = cairn_sandbox::nested_sandbox_here();
    if here.declines() {
        eprintln!("skipping {test}: {}", here.detail());
        cairn_common::skip_ledger::record_skip(test, "nested-sandbox-exec");
        return false;
    }
    if let Err(why) = cairn_sandbox::IsolatedChild::availability() {
        panic!("{test} needs a host that can confine a workflow runtime: {why}");
    }
    true
}

async fn run_story(db: &LocalDb, run_id: &str) -> String {
    db.query_opt_text(
        "SELECT COALESCE(r.status, '') || ' / ' || COALESCE(r.exit_reason, '') || ' / ' ||
                COALESCE(r.error_message, '') || ' / ' ||
                COALESCE((SELECT group_concat(data, ' | ') FROM events WHERE run_id = r.id), '')
         FROM runs r WHERE r.id = ?1",
        (run_id.to_string(),),
    )
    .await
    .unwrap()
    .unwrap_or_default()
}

async fn progress_entries(db: &LocalDb, job_id: &str, wave: &str) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM workflow_progress WHERE job_id = ?1 AND text LIKE ?2",
        (job_id.to_string(), format!("{wave}-%")),
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_two_wave_workflow_survives_its_children_settling_and_the_reaper() {
    use cairn_core::internal::runs::reap::{
        reap_stale_runs_for_job, STALE_RUN_EXIT_REASON, STALE_RUN_GRACE_SECS,
    };
    use cairn_workflow::delegated_packets;

    if !workflow_confines_here("a_two_wave_workflow_survives_its_children_settling_and_the_reaper")
    {
        return;
    }
    let (temp, db, orch, cwd) = setup("run-two-wave").await;
    let marker = temp.path().join("wave-1.done");
    let release = temp.path().join("wave-2.release");
    let package = temp
        .path()
        .join("config")
        .join("workflows")
        .join("two-wave");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("workflow.yaml"),
        "name: Two Wave\ndescription: Two waves of host calls.\nscript: main.ts\n",
    )
    .unwrap();
    std::fs::write(package.join("package.json"), "{}").unwrap();
    let js_path = |path: &Path| json!(path.display().to_string()).to_string();
    std::fs::write(
        package.join("main.ts"),
        TWO_WAVE_SCRIPT
            .replace("MARKER", &js_path(&marker))
            .replace("RELEASE", &js_path(&release)),
    )
    .unwrap();
    let invoke = request(
        &cwd,
        Some("run-two-wave"),
        json!({ "commands": [{ "target": "cairn://workflows/two-wave" }] }),
    );

    let drive = async {
        let deadline = Instant::now() + Duration::from_secs(60);
        let (job_id, run_id) = loop {
            let node = db
                .query_opt_text(
                    "SELECT j.id || ' ' || r.id FROM jobs j JOIN runs r ON r.job_id = j.id
                     WHERE j.agent_config_id = 'workflow'",
                    (),
                )
                .await
                .unwrap();
            if let Some((job, run)) = node.as_deref().and_then(|ids| ids.split_once(' ')) {
                break (job.to_string(), run.to_string());
            }
            assert!(
                Instant::now() < deadline,
                "the workflow node never appeared"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        while !marker.is_file() {
            assert!(
                Instant::now() < deadline,
                "the first wave never landed; the run: {}",
                run_story(&db, &run_id).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(progress_entries(&db, &job_id, "wave-1").await, 3);
        // WHY: the runtime can answer calls before its spawn returns; once the run reads live
        // the launch claim is gone and only the bound lease covers it, which the reaper must see.
        loop {
            let status = db
                .query_opt_text("SELECT status FROM runs WHERE id = ?1", (run_id.clone(),))
                .await
                .unwrap();
            if status.as_deref() == Some("live") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the run never went live; the run: {}",
                run_story(&db, &run_id).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            orch.claimed_launch_run(&job_id),
            None,
            "a live workflow run holds no launch claim"
        );

        let execution_id = db
            .query_opt_text(
                "SELECT execution_id FROM jobs WHERE id = ?1",
                (job_id.clone(),),
            )
            .await
            .unwrap()
            .expect("the workflow node has an execution");
        let turn_id = db
            .query_opt_text(
                "SELECT current_turn_id FROM jobs WHERE id = ?1",
                (job_id.clone(),),
            )
            .await
            .unwrap();
        db.execute(
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                               agent_config_id, parent_job_id, status, created_at, updated_at)
             SELECT 'wave-child', execution_id, issue_id, project_id, 'Explore', 'wave-child',
                    'Explore', id, 'complete', 1, 1
             FROM jobs WHERE id = ?1",
            params![job_id.as_str()],
        )
        .await
        .unwrap();
        delegated_packets::insert_db(
            &db,
            &execution_id,
            &serde_json::from_value(json!({
                "id": "wave-child-packet",
                "parentJobId": job_id,
                "parentTurnId": turn_id,
                "origin": "task_tool",
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "status": "running",
                "resultArtifactJobId": "wave-child",
                "background": true,
                "createdAt": 0
            }))
            .unwrap(),
        )
        .await
        .unwrap();
        cairn_core::internal::resume_parent_after_task_completion(&orch, "wave-child").unwrap();
        let child = delegated_packets::find_by_result_job_db(&db, &execution_id, "wave-child")
            .await
            .unwrap()
            .expect("the child's packet");
        assert_eq!(delegated_packets::status_str(&child.status), "completed");

        let long_ago = chrono::Utc::now().timestamp() - STALE_RUN_GRACE_SECS - 60;
        db.execute(
            "UPDATE runs SET created_at = ?1, started_at = ?1 WHERE id = ?2",
            params![long_ago, run_id.as_str()],
        )
        .await
        .unwrap();
        assert_eq!(
            reap_stale_runs_for_job(&orch, &db, &job_id, None),
            0,
            "a workflow run with its runtime alive is not stale"
        );

        std::fs::write(&release, "").unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let status = loop {
            let status = db
                .query_opt_text("SELECT status FROM runs WHERE id = ?1", (run_id.clone(),))
                .await
                .unwrap()
                .unwrap_or_default();
            if !["starting", "live"].contains(&status.as_str()) {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "the workflow never finished; the run: {}",
                run_story(&db, &run_id).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let story = run_story(&db, &run_id).await;
        assert_eq!(status, "exited", "the run: {story}");
        let exit_reason = db
            .query_opt_text(
                "SELECT exit_reason FROM runs WHERE id = ?1",
                (run_id.clone(),),
            )
            .await
            .unwrap();
        assert_ne!(
            exit_reason.as_deref(),
            Some(STALE_RUN_EXIT_REASON),
            "{story}"
        );
        assert_eq!(progress_entries(&db, &job_id, "wave-2").await, 3, "{story}");
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM artifacts WHERE job_id = ?1 AND output_name = 'return'",
                (job_id.clone(),),
            )
            .await
            .unwrap(),
            Some(1),
            "the output artifact is stored"
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM runs WHERE job_id = ?1",
                (job_id.clone(),)
            )
            .await
            .unwrap(),
            Some(1),
            "nothing resumed the script as an agent"
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let workflow = delegated_packets::find_by_result_job_db(&db, &execution_id, &job_id)
                .await
                .unwrap()
                .expect("the caller's packet for the workflow");
            if delegated_packets::status_str(&workflow.status) == "completed" {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the caller's packet never completed: {:?}",
                workflow.status
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let (answer, ()) = tokio::join!(handle_run(&orch, &invoke), drive);
    let answer = run_text(&answer);
    assert!(
        answer.contains("both waves landed") || answer.contains(DURABLE_SUSPEND),
        "{answer}"
    );
}

// WHY: a colocated test executor shares this process's HOME, so the composed specification
// is asserted rather than a child's environment.
#[tokio::test]
async fn a_repl_ships_only_cairn_identity_to_its_executor() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_mcp::repl;

    let run_id = "run-repl-env";
    let (_temp, _db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let repo_path = std::path::Path::new(&cwd)
        .parent()
        .unwrap()
        .join("project")
        .display()
        .to_string();

    let spec = repl::process_spec(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        &repo_path,
        Some("agent/RHG-1-builder-0"),
        Some(&ctx),
        ReplLang::Python,
        &["numpy".to_string()],
        "env",
    )
    .await
    .expect("a python REPL's process spec composes without an executor");

    let value = |key: &str| {
        spec.env
            .iter()
            .rev()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.clone())
    };
    assert_eq!(value("CAIRN_RUN_ID").as_deref(), Some(run_id));
    assert_eq!(
        value("CAIRN_HOME_URI").as_deref(),
        Some("cairn://p/rhg/1/1/builder")
    );
    assert_eq!(
        value("CAIRN_WORKTREE_BRANCH").as_deref(),
        Some("agent/RHG-1-builder-0")
    );
    let unexpected: Vec<&str> = spec
        .env
        .iter()
        .map(|(name, _)| name.as_str())
        .filter(|name| {
            !matches!(
                *name,
                "CAIRN_RUN_ID" | "CAIRN_HOME_URI" | "CAIRN_WORKTREE_BRANCH"
            )
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "a REPL must not carry the runner's environment: {unexpected:?}"
    );
    assert_eq!(
        spec.stdout_framing,
        cairn_common::executor_protocol::ResidentStreamFraming::Lines
    );
    assert_eq!(spec.program, "uv");
    assert!(spec.args.windows(2).any(|pair| pair == ["--with", "numpy"]));
}

#[tokio::test]
async fn a_repl_pinned_by_a_string_is_placed_by_its_object() {
    if common::skip_if_fenced("a_repl_pinned_by_a_string_is_placed_by_its_object") {
        return;
    }
    let run_id = "run-repl-shorthand";
    let (_temp, _db, orch, cwd) = setup(run_id).await;
    let mut refusals = Vec::new();
    for executor in [json!("windows"), json!({ "os": "windows" })] {
        let reply = tokio::time::timeout(
            Duration::from_secs(60),
            cairn_mcp::handlers::write::handle_write(
                &orch,
                &cairn_core::internal::callback::types::McpCallbackRequest {
                    tool: "write".into(),
                    cwd: cwd.clone(),
                    run_id: Some(run_id.into()),
                    payload: json!({ "changes": [{
                        "target": "cairn://p/rhg/1/1/builder/repl/probe",
                        "mode": "create",
                        "payload": { "interpreter": "python", "executor": executor }
                    }] }),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("placement answers a platform no machine has");
        let value: Value = serde_json::from_str(&reply).unwrap_or_else(|_| json!({}));
        let error = value["failures"][0]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("a windows REPL was not refused: {reply}"))
            .to_string();
        refusals.push(error);
    }
    assert_eq!(refusals[0], refusals[1]);
    assert!(refusals[0].contains("windows"), "{}", refusals[0]);
    assert!(
        !refusals[0].contains("committed head"),
        "the refusal must be placement's: {}",
        refusals[0]
    );
}

// WHY: one install in 256 draws an MCP secret whose first byte is `\n`; the scrubber withholds
// a trailing proper prefix of a registered form, so a REPL's response line would never
// complete. The registered guard lives for the test, which relies on nextest's process per test.
#[tokio::test]
async fn repl_answers_when_a_registered_secret_begins_with_a_newline() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::security::{registry, SecretCategory, SecretId, SecretMaterial};
    use cairn_mcp::repl;

    if cairn_sandbox::skip_without_nested_sandbox(
        "repl_answers_when_a_registered_secret_begins_with_a_newline",
    ) {
        return;
    }

    let _leading_newline = registry()
        .register(
            SecretId::new("test:leading-newline"),
            SecretCategory::CallbackCredential,
            "unit test",
            SecretMaterial::from_bytes(b"\nQ7m2Zx9-RedTeam-leading-newline"),
        )
        .expect("registerable");

    let run_id = "run-repl-leading-newline";
    let (_temp, _db, orch, cwd) = setup(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    if cairn_common::skip_ledger::skip_without_python() {
        return;
    }
    let session = repl::spawn_session(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        ReplLang::Python,
        "analysis",
        &[],
        None,
    )
    .await
    .expect("Python REPL starts");
    orch.repl_state
        .insert(ctx.job_id.clone(), "analysis".to_string(), session);

    let first = handle_run(
        &orch,
        &request(
            &cwd,
            Some(run_id),
            json!({ "commands": [{ "code": "x = 41\nx", "interpreter": "python", "repl": "analysis", "timeout": 15000 }] }),
        ),
    )
    .await;
    assert!(
        first.contains("41") && !first.contains("timed out"),
        "the first send did not answer (a timeout here means the newline was held back; a death names its exit): {first}"
    );

    let second = handle_run(
        &orch,
        &request(
            &cwd,
            Some(run_id),
            json!({ "commands": [{ "code": "x + 1", "interpreter": "python", "repl": "analysis", "timeout": 15000 }] }),
        ),
    )
    .await;
    assert!(second.contains("42"), "the session must survive: {second}");

    if let Some(session) = orch.repl_state.remove(&ctx.job_id, "analysis") {
        session.stop_and_release(&orch).await;
    }
}

// WHY: the deps guard fires before the bun probe, so this needs no bun installed.
#[tokio::test]
async fn repl_typescript_rejects_deps() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core_base::run_context::RunContext;
    use cairn_mcp::repl;

    let run_id = "run-repl-ts-deps";
    let (_temp, _db, orch, cwd) = setup(run_id).await;
    let ctx = RunContext {
        run_id: run_id.to_string(),
        job_id: format!("job-{run_id}"),
        exec_seq: Some(1),
        issue_id: Some(format!("issue-{run_id}")),
        issue_number: Some(1),
        thread_id: None,
        project_id: String::new(),
        project_key: "RHG".to_string(),
        job_name: Some("builder".to_string()),
        agent_config_id: None,
    };
    let result = repl::spawn_session(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        ReplLang::Typescript,
        "ts",
        &["react".to_string()],
        None,
    )
    .await;
    match result {
        Ok(session) => {
            session.stop_and_release(&orch).await;
            panic!("typescript deps must be rejected");
        }
        Err(err) => err,
    };
}

async fn setup_with_emitter(
    run_id: &str,
    emitter: Arc<cairn_core_base::services::testing::CapturingEmitter>,
) -> (TempDir, Arc<LocalDb>, Orchestrator, String) {
    use cairn_core_base::services::Services;

    let (temp, db) = common::migrated_db().await;
    let project_repo = temp.path().join("project");
    init_git_repo(&project_repo);
    let db = Arc::new(db);
    let project_id = common::insert_project_with_repo(&db, "rhg", &project_repo).await;
    let worktree = temp.path().join("worktree");
    let branch = "agent/RHG-1-builder-0";
    let base_commit = common::head_sha(&project_repo);
    seed_run(&db, &project_id, &worktree, branch, &base_commit, run_id).await;

    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db.clone(), search_index));
    // WHY: build() wraps its emitter in a fresh Arc, so struct update keeps this handle.
    let base = TestServicesBuilder::new()
        .with_process(RealProcessSpawner)
        .build();
    let services = Arc::new(Services {
        emitter: emitter.clone(),
        ..base
    });
    let orch = Orchestrator::builder(
        db_state,
        services,
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    common::load_fleet_settings(&orch);
    common::attach_test_executor(&orch);

    common::provision_jj_workspace(
        &temp.path().join("config"),
        &project_repo,
        &worktree,
        branch,
    );
    let cwd = worktree.display().to_string();
    (temp, db, orch, cwd)
}

#[tokio::test]
async fn repl_funnel_records_history_and_emits_events() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::{ReplExchangeStatus, ReplOrigin};
    use cairn_core_base::services::testing::CapturingEmitter;
    use cairn_mcp::repl;
    use cairn_mcp::repl::send::send_recorded;
    use cairn_mcp::repl_host;

    if cairn_sandbox::skip_without_nested_sandbox("repl_funnel_records_history_and_emits_events") {
        return;
    }

    let run_id = "run-repl-funnel";
    let emitter = Arc::new(CapturingEmitter::new());
    let (_temp, _db, orch, cwd) = setup_with_emitter(run_id, emitter.clone()).await;
    let ctx = repl_ctx(run_id, &cwd);

    if cairn_common::skip_ledger::skip_without_python() {
        return;
    }
    let session = repl::spawn_session(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        ReplLang::Python,
        "fn",
        &[],
        None,
    )
    .await
    .expect("Python REPL starts");
    orch.repl_state
        .insert(ctx.job_id.clone(), "fn".to_string(), session);

    let exchange = send_recorded(
        &orch,
        &ctx.job_id,
        "fn",
        "z = 7\nz + 1",
        Duration::from_secs(30),
        ReplOrigin::User,
        Some(ReplLang::Python),
    )
    .await
    .expect("a live session send should record an exchange");
    assert_eq!(exchange.status, ReplExchangeStatus::Success);
    assert_eq!(exchange.value.as_deref(), Some("8"));
    assert_eq!(exchange.origin, ReplOrigin::User);
    assert!(exchange.duration_ms.is_some());

    let changes = emitter.events_named("db-change");
    assert!(
        changes
            .iter()
            .filter(|e| e["table"] == "repl_exchanges")
            .count()
            >= 2,
        "expected a db-change per exchange phase: {changes:?}"
    );

    let history = repl_host::get_repl_history(&orch, ctx.job_id.clone(), "fn".to_string()).await;
    assert_eq!(
        history.len(),
        1,
        "the pending row must be updated in place, not duplicated"
    );
    assert_eq!(history[0].seq, exchange.seq);
    assert_eq!(history[0].status, ReplExchangeStatus::Success);
    assert_eq!(history[0].value.as_deref(), Some("8"));

    let record =
        cairn_core::internal::execution::repl::store::load(&orch.db.local, &ctx.job_id, "fn")
            .await
            .expect("row query")
            .expect("a live REPL has a durable row");
    assert_eq!(record.generation, 1);
    assert_eq!(
        record.status,
        cairn_core::internal::execution::repl::store::ReplRowStatus::Running
    );
    let z = record
        .bindings
        .iter()
        .find(|b| b.name == "z")
        .unwrap_or_else(|| panic!("expected z among bindings: {:?}", record.bindings));
    assert_eq!(z.kind, "int");
    assert_eq!(z.info.as_deref(), Some("7"));
    assert!(
        repl::render_status("fn", Some(&record), None).contains("z"),
        "the read banner must list bindings"
    );

    let mismatch = send_recorded(
        &orch,
        &ctx.job_id,
        "fn",
        "1",
        Duration::from_secs(5),
        ReplOrigin::Agent,
        Some(ReplLang::Typescript),
    )
    .await;
    assert!(mismatch.is_err(), "mismatched language must fail closed");
    assert_eq!(
        repl_host::get_repl_history(&orch, ctx.job_id.clone(), "fn".to_string())
            .await
            .len(),
        1,
        "a rejected mismatch must not append to history"
    );

    if let Some(session) = orch.repl_state.remove(&ctx.job_id, "fn") {
        session.stop_and_release(&orch).await;
    }
}

async fn seed_exchange(
    db: &cairn_core_base::storage::LocalDb,
    repl_id: &str,
    generation: i64,
    seq: u64,
) {
    use cairn_core::internal::execution::repl::store;
    use cairn_core::internal::execution::repl::{ReplExchange, ReplExchangeStatus, ReplOrigin};

    let mut exchange = ReplExchange {
        seq,
        generation,
        origin: ReplOrigin::Agent,
        code: format!("x = {seq}"),
        started_at: 1_000 + seq as i64,
        duration_ms: None,
        status: ReplExchangeStatus::Pending,
        value: None,
        stdout: None,
        stderr: None,
        error: None,
        note: None,
        truncated: false,
    };
    store::insert_pending(db, repl_id, None, &exchange)
        .await
        .expect("pending insert");
    exchange.status = ReplExchangeStatus::Success;
    exchange.duration_ms = Some(3);
    store::settle(db, repl_id, &exchange).await.expect("settle");
}

#[tokio::test]
async fn repl_row_outlives_the_process_and_resumes_as_a_new_generation() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};
    use cairn_mcp::repl_host;

    let run_id = "run-repl-durable";
    let (_temp, _db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let db = &orch.db.local;

    let record = store::begin(
        db,
        &ctx.job_id,
        None,
        "lex",
        ReplLang::Python,
        &["pandas".to_string()],
    )
    .await
    .expect("first create inserts the row");
    assert_eq!(record.generation, 1);
    seed_exchange(db, &record.id, 1, 0).await;
    seed_exchange(db, &record.id, 1, 1).await;

    store::mark_exited(db, &record.id, record.generation, ReplExitReason::Died)
        .await
        .expect("mark exited");
    let dead = store::load(db, &ctx.job_id, "lex")
        .await
        .expect("load")
        .expect("a dead REPL keeps its row");
    assert_eq!(dead.status, ReplRowStatus::Exited);
    assert_eq!(dead.exit_reason, Some(ReplExitReason::Died));
    assert_eq!(dead.exchange_count, 2, "the transcript survives death");

    repl_host::open_repl(
        &orch,
        &ctx.job_id,
        "",
        &cwd,
        Some(&ctx),
        "lex",
        Some(ReplLang::Typescript),
        None,
        None,
    )
    .await
    .expect_err("a different interpreter must be refused");

    let resumed = store::begin(db, &ctx.job_id, None, "lex", dead.interpreter, &dead.deps)
        .await
        .expect("resume");
    assert_eq!(resumed.id, dead.id, "a resume is the same logical REPL");
    assert_eq!(resumed.generation, 2);
    assert_eq!(resumed.status, ReplRowStatus::Running);
    assert_eq!(resumed.exit_reason, None);
    assert_eq!(resumed.deps, vec!["pandas".to_string()]);
    assert_eq!(resumed.exchange_count, 2);
    assert_eq!(
        store::next_seq(db, &resumed.id).await.expect("next seq"),
        2,
        "seq stays monotonic across generations"
    );
}

async fn project_id_for_job(db: &LocalDb, job_id: &str) -> String {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT project_id FROM jobs WHERE id = ?1", params![job_id])
                .await?;
            let row = rows.next().await?.expect("the seeded job exists");
            Ok(row.get_value(0)?.as_text().expect("project id").to_string())
        })
    })
    .await
    .expect("read project id")
}

async fn seed_thread_session_job(
    db: &LocalDb,
    project_id: &str,
    job_id: &str,
    execution: Option<(&str, &str)>,
) {
    let project_id = project_id.to_string();
    let job_id = job_id.to_string();
    let execution = execution.map(|(exec, run)| (exec.to_string(), run.to_string()));
    db.write(move |conn| {
        let project_id = project_id.clone();
        let job_id = job_id.clone();
        let execution = execution.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT OR IGNORE INTO threads (id, project_id, name, status, attention, created_at, updated_at)
                 VALUES ('thread-1', ?1, 'general', 'active', 'none', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, thread_id, project_id, node_name, uri_segment, status, created_at, updated_at)
                 VALUES (?1, 'thread-1', ?2, 'thread', 'thread', 'idle', 1, 1)",
                params![job_id.as_str(), project_id.as_str()],
            )
            .await?;
            if let Some((execution_id, run_id)) = execution {
                conn.execute(
                    "UPDATE jobs SET execution_id = ?1, agent_config_id = 'agent-1' WHERE id = ?2",
                    params![execution_id.as_str(), job_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at, start_mode)
                     VALUES (?1, ?2, ?3, 'live', 1, 1, 'resume')",
                    params![run_id.as_str(), project_id.as_str(), job_id.as_str()],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .expect("seed thread session job");
}

async fn repo_path_for_project(db: &LocalDb, project_id: &str) -> String {
    let project_id = project_id.to_string();
    db.read(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT repo_path FROM projects WHERE id = ?1",
                    params![project_id],
                )
                .await?;
            let row = rows.next().await?.expect("the seeded project exists");
            Ok(row.get_value(0)?.as_text().expect("repo path").to_string())
        })
    })
    .await
    .expect("read repo path")
}

async fn set_seeded_fence(db: &LocalDb, execution_id: &str, fence: &str) {
    let execution_id = execution_id.to_string();
    let fence = fence.to_string();
    let snapshot = db
        .read({
            let execution_id = execution_id.clone();
            move |conn| {
                let execution_id = execution_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT snapshot FROM executions WHERE id = ?1",
                            params![execution_id],
                        )
                        .await?;
                    let row = rows.next().await?.expect("the seeded execution exists");
                    Ok(row.get_value(0)?.as_text().expect("snapshot").to_string())
                })
            }
        })
        .await
        .expect("read snapshot");
    let mut parsed: Value = serde_json::from_str(&snapshot).expect("snapshot is json");
    parsed["agents"]["agent-1"]["fence"] = json!(fence);
    let updated = parsed.to_string();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
        params![updated.as_str(), execution_id.as_str()],
    )
    .await
    .expect("stamp fence");
}

#[tokio::test]
async fn repl_sandbox_follows_the_owner_fence_when_the_caller_has_no_run_context() {
    use cairn_common::executor_protocol::ProcessSandboxMode;
    use cairn_mcp::repl;

    let run_id = "run-repl-fence";
    let (_temp, db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let project_id = project_id_for_job(&db, &ctx.job_id).await;
    let repo_path = repo_path_for_project(&db, &project_id).await;
    set_seeded_fence(&db, &format!("exec-{run_id}"), "ask").await;

    let (mode, policy) = repl::repl_sandbox(
        &orch,
        &ctx.job_id,
        &project_id,
        &cwd,
        &repo_path,
        Some("agent/RHG-1-builder-0"),
        None,
    )
    .await
    .unwrap();
    let policy = policy.expect("a fenced owner must produce a policy without a caller run context");
    assert_eq!(mode, ProcessSandboxMode::Confined);
    assert!(
        policy.worktree_writable,
        "a REPL in the agent's own execution home writes that checkout"
    );

    seed_thread_session_job(
        &db,
        &project_id,
        "job-thread-fence",
        Some((&format!("exec-{run_id}"), "run-thread-fence")),
    )
    .await;
    let (mode, policy) = repl::repl_sandbox(
        &orch,
        "job-thread-fence",
        &project_id,
        &cwd,
        &repo_path,
        None,
        None,
    )
    .await
    .unwrap();
    let policy = policy.expect("a fenced branchless owner must produce a policy");
    assert_eq!(mode, ProcessSandboxMode::ReadOnlyCheckout);
    assert_eq!(policy.worktree, Path::new(&repo_path));
    assert!(
        !policy.worktree_writable,
        "a branchless REPL must not be able to write the operator's live checkout"
    );
    assert!(
        !policy
            .writable_paths()
            .iter()
            .any(|path| path.starts_with(&repo_path)),
        "nothing inside the live checkout may be writable"
    );
}

#[tokio::test]
async fn repl_startup_reap_marks_running_rows_and_settles_inflight_sends() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};
    use cairn_core::internal::execution::repl::{ReplExchange, ReplExchangeStatus, ReplOrigin};
    use cairn_mcp::repl_host;

    let run_id = "run-repl-reap";
    let (_temp, _db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let db = &orch.db.local;

    let record = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("create");
    let inflight = ReplExchange {
        seq: 0,
        generation: 1,
        origin: ReplOrigin::Agent,
        code: "slow()".into(),
        started_at: 1,
        duration_ms: None,
        status: ReplExchangeStatus::Pending,
        value: None,
        stdout: None,
        stderr: None,
        error: None,
        note: None,
        truncated: false,
    };
    store::insert_pending(db, &record.id, None, &inflight)
        .await
        .expect("pending insert");

    assert_eq!(
        repl_host::reap_orphaned_repls(&orch).await.expect("reap"),
        1
    );

    let row = store::load(db, &ctx.job_id, "lex")
        .await
        .expect("load")
        .expect("row");
    assert_eq!(row.status, ReplRowStatus::Exited);
    assert_eq!(row.exit_reason, Some(ReplExitReason::HostRestart));
    let history = store::history(db, &record.id).await.expect("history");
    assert_eq!(history[0].status, ReplExchangeStatus::Died);
    assert!(
        history[0].error.is_some(),
        "a reaped send must say what happened to it"
    );
}

#[tokio::test]
async fn repl_stop_keeps_the_transcript_and_resume_starts_an_empty_namespace() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};
    use cairn_core::internal::execution::repl::{ReplExchangeStatus, ReplOrigin};
    use cairn_mcp::repl::send::send_recorded;
    use cairn_mcp::repl_host::{self, ReplOpenKind};

    if cairn_sandbox::skip_without_nested_sandbox(
        "repl_stop_keeps_the_transcript_and_resume_starts_an_empty_namespace",
    ) {
        return;
    }

    let run_id = "run-repl-resume";
    let (_temp, _db, orch, cwd) = setup(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let db = &orch.db.local;

    if cairn_common::skip_ledger::skip_without_python() {
        return;
    }
    let opened = repl_host::open_repl(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        "lex",
        Some(ReplLang::Python),
        None,
        None,
    )
    .await
    .expect("Python REPL starts");
    assert_eq!(opened.kind, ReplOpenKind::Created);
    assert_eq!(opened.info.generation, 1);

    let bound = send_recorded(
        &orch,
        &ctx.job_id,
        "lex",
        "x = 41",
        Duration::from_secs(30),
        ReplOrigin::Agent,
        Some(ReplLang::Python),
    )
    .await
    .expect("send");
    assert_eq!(bound.status, ReplExchangeStatus::Success);

    repl_host::close_job_repl(&orch, ctx.job_id.clone(), "lex".to_string())
        .await
        .expect("stop");
    let row = store::load(db, &ctx.job_id, "lex")
        .await
        .expect("load")
        .expect("a stopped REPL keeps its row");
    assert_eq!(row.status, ReplRowStatus::Exited);
    assert_eq!(row.exit_reason, Some(ReplExitReason::Closed));
    assert_eq!(
        repl_host::get_repl_history(&orch, ctx.job_id.clone(), "lex".to_string())
            .await
            .len(),
        1,
        "stopping must not discard the transcript"
    );

    let resumed = repl_host::open_repl(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        "lex",
        None,
        None,
        None,
    )
    .await
    .expect("resume");
    assert_eq!(resumed.kind, ReplOpenKind::Resumed);
    assert_eq!(resumed.info.generation, 2);
    assert_eq!(resumed.info.interpreter, "python");

    let gone = send_recorded(
        &orch,
        &ctx.job_id,
        "lex",
        "x",
        Duration::from_secs(30),
        ReplOrigin::Agent,
        Some(ReplLang::Python),
    )
    .await
    .expect("send");
    assert_eq!(
        gone.status,
        ReplExchangeStatus::Error,
        "a resumed REPL starts with an empty namespace"
    );
    let history = repl_host::get_repl_history(&orch, ctx.job_id.clone(), "lex".to_string()).await;
    assert_eq!(history.len(), 2, "the transcript spans both generations");
    assert_eq!(history[0].seq, 0);
    assert_eq!(history[0].generation, 1);
    assert_eq!(history[1].seq, 1);
    assert_eq!(
        history[1].generation, 2,
        "the transcript records where the session restarted"
    );

    if let Some(session) = orch.repl_state.remove(&ctx.job_id, "lex") {
        session.stop_and_release(&orch).await;
    }
}

#[tokio::test]
async fn repl_registry_guards_close_recreate_during_inflight() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_mcp::repl;
    use std::sync::Arc;

    let run_id = "run-repl-recreate";
    let (_temp, _db, orch, cwd) = setup(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);

    if cairn_common::skip_ledger::skip_without_python() {
        return;
    }
    let a = repl::spawn_session(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        ReplLang::Python,
        "fn",
        &[],
        None,
    )
    .await
    .expect("Python REPL starts");
    orch.repl_state
        .insert(ctx.job_id.clone(), "fn".to_string(), a.clone());

    orch.repl_state.remove(&ctx.job_id, "fn");
    a.stop_and_release(&orch).await;

    let b = repl::spawn_session(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        ReplLang::Python,
        "fn",
        &[],
        None,
    )
    .await
    .expect("Python REPL restarts");
    assert!(orch
        .repl_state
        .insert_if_absent(ctx.job_id.clone(), "fn".to_string(), b.clone()));

    assert!(
        !orch.repl_state.remove_if(&ctx.job_id, "fn", &a),
        "an obsolete outcome must not evict the replacement generation"
    );
    let current = orch
        .repl_state
        .get(&ctx.job_id, "fn")
        .expect("B still registered");
    assert!(
        Arc::ptr_eq(&current, &b),
        "the replacement generation must survive"
    );

    assert!(
        !orch
            .repl_state
            .insert_if_absent(ctx.job_id.clone(), "fn".to_string(), a),
        "insert must refuse an occupied slot"
    );
    let current = orch
        .repl_state
        .get(&ctx.job_id, "fn")
        .expect("B still registered");
    assert!(Arc::ptr_eq(&current, &b));

    assert!(orch.repl_state.remove_if(&ctx.job_id, "fn", &b));
    b.stop_and_release(&orch).await;
}

#[tokio::test]
async fn repl_funnel_dead_session_unregisters_and_emits_exited() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};
    use cairn_core::internal::execution::repl::{ReplExchangeStatus, ReplOrigin};
    use cairn_core_base::services::testing::CapturingEmitter;
    use cairn_mcp::repl;
    use cairn_mcp::repl::send::send_recorded;

    let run_id = "run-repl-dead";
    let emitter = Arc::new(CapturingEmitter::new());
    let (_temp, _db, orch, cwd) = setup_with_emitter(run_id, emitter.clone()).await;
    let ctx = repl_ctx(run_id, &cwd);

    if cairn_common::skip_ledger::skip_without_python() {
        return;
    }
    let session = repl::spawn_session(
        &orch,
        &ctx.job_id,
        &ctx.project_id,
        &cwd,
        Some(&ctx),
        ReplLang::Python,
        "dead",
        &[],
        None,
    )
    .await
    .expect("Python REPL starts");
    session.stop_and_release(&orch).await;
    orch.repl_state
        .insert(ctx.job_id.clone(), "dead".to_string(), session);

    let exchange = send_recorded(
        &orch,
        &ctx.job_id,
        "dead",
        "1 + 1",
        Duration::from_secs(10),
        ReplOrigin::User,
        Some(ReplLang::Python),
    )
    .await
    .expect("a dead send still records an exchange");
    assert_eq!(exchange.status, ReplExchangeStatus::Died);
    assert!(
        !orch.repl_state.contains(&ctx.job_id, "dead"),
        "a dead session must be unregistered"
    );
    let row = store::load(&orch.db.local, &ctx.job_id, "dead")
        .await
        .expect("load")
        .expect("a dead REPL keeps its row");
    assert_eq!(row.status, ReplRowStatus::Exited);
    assert_eq!(row.exit_reason, Some(ReplExitReason::Died));

    let changes = emitter.events_named("db-change");
    assert!(
        changes
            .iter()
            .any(|e| e["table"] == "job_repls" && e["action"] == "update"),
        "a dead send must notify consumers of the REPL update: {changes:?}"
    );
}

#[tokio::test]
async fn repl_delete_discards_an_exited_repl_and_its_transcript() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason};
    use cairn_mcp::repl_host;

    let run_id = "run-repl-discard";
    let (_temp, _db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let db = &orch.db.local;

    let record = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("create");
    seed_exchange(db, &record.id, 1, 0).await;
    store::mark_exited(db, &record.id, record.generation, ReplExitReason::Closed)
        .await
        .expect("mark exited");

    repl_host::close_job_repl(&orch, ctx.job_id.clone(), "lex".to_string())
        .await
        .expect("discard");
    assert!(store::load(db, &ctx.job_id, "lex")
        .await
        .expect("load")
        .is_none());
    assert!(
        store::history(db, &record.id)
            .await
            .expect("history")
            .is_empty(),
        "the transcript is swept with the row"
    );

    repl_host::close_job_repl(&orch, ctx.job_id.clone(), "lex".to_string())
        .await
        .expect("idempotent");
}

mod callback_surface {
    use crate::common;
    use crate::mcp_run_execution_fixtures::*;
    use cairn_core::internal::agent_process::process::RunHandle;
    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core::models::Fence;
    use cairn_core_base::storage::{LocalDb, RowExt};
    use cairn_db::turso::params;
    use cairn_mcp::handlers::run::handle_run;
    use serde_json::json;
    use serde_json::Value;
    use std::sync::Arc;
    use tempfile::TempDir;

    const REACHED_PLACEMENT: &str = "environment could not be reached";

    fn one_command(command: &str) -> Value {
        json!({ "commands": [{ "command": command }] })
    }

    fn returned(cell: &cairn_common::js_call::CellEnvelope) -> &str {
        cell.text
            .split_once("\n\nCall cairn:~/calls/")
            .map_or(cell.text.as_str(), |(returned, _)| returned)
    }

    #[tokio::test]
    async fn read_shaped_items_are_served_as_labeled_reads_without_any_executor() {
        let (_temp, _db, orch, cwd) = setup_without_executor("run-read-served").await;
        let run = |payload: Value| {
            let request = request(&cwd, Some("run-read-served"), payload);
            let orch = &orch;
            async move { run_text(&handle_run(orch, &request).await) }
        };

        for (command, label, content) in [
            (
                "rg initial .",
                r#"↳ search {"items":[{"output_mode":"content","pattern":"initial"}]} [1 matches in 1 files]"#,
                "1:initial",
            ),
            (
                "grep -rn initial .",
                r#"↳ search {"items":[{"output_mode":"content","pattern":"initial"}]} [1 matches in 1 files]"#,
                "1:initial",
            ),
            ("cat README.md", "↳ read file:README.md", "initial"),
            (
                "find . -name '*.md'",
                r#"↳ search {"items":[{"glob":"**/*.md"}]} [1 files]"#,
                "README.md",
            ),
        ] {
            let text = run(one_command(command)).await;
            assert!(
                text.starts_with(label) && text.contains(content),
                "{command} should be served under {label:?}: {text}"
            );
            assert!(
                !text.contains(REACHED_PLACEMENT) && !text.contains("Exit code"),
                "{command} must be served, successfully, without placement: {text}"
            );
        }

        for (command, status) in [
            ("rg nomatch .", Some(1)),
            ("rg nomatch . | head -5", None),
            ("rg initial missing/", Some(2)),
            ("cat missing.txt", Some(1)),
        ] {
            let text = run(one_command(command)).await;
            match status {
                Some(code) => assert!(
                    text.starts_with(&format!("1 of 1 item failed: item 1 exited {code}.\n\n↳ "))
                        && text.ends_with(&format!("Exit code: {code}")),
                    "{command} should be served and exit {code}: {text}"
                ),
                None => assert!(
                    text.starts_with("↳ ") && !text.contains("Exit code"),
                    "{command} is served and exits 0: {text}"
                ),
            }
        }

        let text = run(json!({ "commands": [
        { "command": "rg initial ." },
        { "command": "cat README.md" },
    ] }))
        .await;
        assert!(
            text.starts_with("=== rg initial . ===\n↳ search ")
                && text.contains("\n=== cat README.md ===\n↳ read file:README.md"),
            "each item renders under its header: {text}"
        );

        let text = run(json!({
            "sequential": true,
            "stop_on_error": true,
            "commands": [{ "command": "rg nomatch ." }, { "command": "rg initial ." }],
        }))
        .await;
        assert!(
            text.ends_with("Exit code: 1") && !text.contains("1:initial"),
            "the batch stops after the miss: {text}"
        );
    }

    #[tokio::test]
    async fn a_served_read_past_the_context_frame_reaches_a_program_whole() {
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};

        let run_id = "run-read-whole";
        let (temp, _db, orch, cwd) = setup_without_executor(run_id).await;
        let big = temp.path().join("big.txt");
        let body: String = (0..20_000).map(|n| format!("line {n}\n")).collect();
        assert!(body.len() > 150_000);
        std::fs::write(&big, &body).unwrap();
        let run = |model_facing: bool| {
            let mut payload = one_command(&format!("cat {}", big.display()));
            if model_facing {
                stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
            }
            let request = request(&cwd, Some(run_id), payload);
            let orch = &orch;
            async move { run_text(&handle_run(orch, &request).await) }
        };

        let program = run(false).await;
        assert!(
            program.starts_with("↳ read "),
            "served: {}",
            &program[..200]
        );
        assert!(
            program.contains("line 0\n") && program.contains("line 19999"),
            "a program's served read is whole"
        );
        assert!(program.len() > body.len(), "{}", program.len());
        assert!(!program.contains("continue:"));

        let model = run(true).await;
        assert!(model.starts_with("↳ read "), "served: {}", &model[..200]);
        assert!(model.contains("line 0\n") && !model.contains("line 19999"));
        assert!(model.contains("continue:"), "the model's page is framed");
        assert!(model.len() < 60_000, "{}", model.len());
    }

    #[tokio::test]
    async fn javascript_read_composes_file_search_sql_and_state_without_placing_a_batch() {
        use cairn_common::js_call::CellEnvelope;
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};

        let run_id = "run-javascript-read";
        let planner = cairn_core::models::AgentSnapshot {
            name: "Planner".into(),
            ..agent_snapshot()
        };
        let (temp, db, orch, cwd) = setup_with_agent(run_id, false, planner).await;
        db.execute("UPDATE projects SET workspace_id = 'default' WHERE id = (SELECT project_id FROM runs WHERE id = ?1)", (run_id,)).await.unwrap();
        let title = format!("replyfixture {}", "sample ".repeat(18));
        let excerpt = format!("replyfixture {}", "description ".repeat(12));
        db.execute(
            "INSERT INTO issues (id, project_id, number, title, description, created_at, updated_at)
             WITH RECURSIVE seq(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM seq WHERE n < 2500)
             SELECT 'reply-fixture-' || n, runs.project_id, 1000 + n, ?1, ?2, 1, 1
             FROM seq CROSS JOIN runs WHERE runs.id = ?3",
            params![title, excerpt, run_id],
        )
        .await
        .unwrap();
        let index = orch.db.search_index();
        while index.apply_pending(&db).await.unwrap() > 0 {}
        let path = temp.path().join("javascript-input.log");
        let mut body = (0..20_000)
            .map(|i| format!("record {i}\n"))
            .collect::<String>();
        body.push_str("end-of-program-read\n");
        std::fs::write(&path, body).unwrap();
        let input = format!("file:{}", path.display());
        let code = r#"
            const uri: string = INPUT;
            const [file, search, rows, mixed] = await Promise.all([
                cairn.read(uri),
                cairn.search("replyfixture", {kind: "issue", limit: 2500, local: true}),
                cairn.db("SELECT NULL AS missing, 9007199254740993 AS exact", {allowScan: true}),
                cairn.readMany(["cairn://" + "mcp/axon", uri, "cairn:~/" + "browser"]),
            ]);
            if (file.error || search.error) throw new Error(JSON.stringify({file: file.error, search: search.error}));
            if (search.body.length <= 524288 || search.shownUnits !== 2500)
                throw new Error("search incomplete: " + search.body.length + " bytes, " + search.shownUnits + " hits");
            let denied = false;
            try { await cairn["write"]([]); } catch (error) { denied = String(error).includes("run({js})"); }
            const summary = {
                sentinel: file.body.includes("end-of-program-read"),
                denied,
                readEffectsDenied: mixed[0].error?.code === "topLevelOnly"
                    && mixed[1].body.includes("end-of-program-read")
                    && mixed[2].error?.code === "topLevelOnly",
                sql: rows[0].missing === null && rows[0].exact.$integer === "9007199254740993",
            };
            store("summary", summary);
            return summary;
        "#.replace("INPUT", &json!(input).to_string());

        let run_js = |tool: &str, source: &str| {
            let mut payload = json!({"js": source});
            stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
            let mut request = request(&cwd, Some(run_id), payload);
            request.origin = Some(cairn_common::protocol::DispatchOrigin::InProcessModel);
            request.tool = tool.into();
            let orch = &orch;
            async move {
                let answer = cairn_mcp::dispatch::dispatch_tool(orch, &request).await;
                assert!(answer.refusal.is_none(), "{}", answer.content);
                let cell: CellEnvelope =
                    serde_json::from_str(&answer.content).unwrap_or_else(|error| {
                        panic!("missing cell response: {error}: {}", answer.content)
                    });
                assert!(!cell.js_failed, "{}", cell.text);
                assert!(cell.text.len() < 256, "{}", cell.text.len());
                serde_json::from_str::<Value>(returned(&cell)).unwrap()
            }
        };

        let result = run_js("read_batch", &code).await;
        assert_eq!(
            result,
            json!({"sentinel": true, "denied": true, "readEffectsDenied": true, "sql": true})
        );
        let full = run_js(
            "run",
            r#"
                const state = load("summary");
                const answer = await cairn.waitFor({duration: "1ms"});
                let longWaitRefused = false;
                try { await cairn.waitFor({duration: "1h"}); }
                catch (error) { longWaitRefused = String(error).includes("top-level"); }
                let sqlStateRefused = false;
                try { await cairn.db("SELECT value_json FROM js_cell_state"); }
                catch (error) { sqlStateRefused = String(error).includes("cell state"); }
                const stateTable = await cairn.read("cairn://db/js_cell_state");
                return {state, waited: typeof answer === "string", longWaitRefused,
                        sqlStateRefused, tableStateRefused: !!stateTable.error};
            "#,
        )
        .await;
        assert_eq!(
            full,
            json!({
                "state": result,
                "waited": true,
                "longWaitRefused": true,
                "sqlStateRefused": true,
                "tableStateRefused": true
            })
        );

        use base64::Engine as _;
        let project_id = db
            .query_opt_text("SELECT project_id FROM runs WHERE id = ?1", (run_id,))
            .await
            .unwrap()
            .unwrap();
        let scope = cairn_core_base::attachments::AttachmentScope::new(&project_id, "RHG");
        let data = base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfixture");
        let image = cairn_core_base::attachments::store_image_base64(&db, &scope, &data)
            .await
            .unwrap();
        let code = r#"
            try { image("file:README.md"); throw new Error("accepted a file image"); }
            catch (e) { if (!String(e).includes("only a stored Cairn image URI")) throw e; }
            text("before");
            image(IMAGE);
            return "after";
        "#
        .replace("IMAGE", &json!(image).to_string());
        let mut req = request(&cwd, Some(run_id), json!({"js": code}));
        req.tool = "read_batch".into();
        let answer = cairn_mcp::dispatch::dispatch_tool(&orch, &req).await;
        assert!(answer.refusal.is_none(), "{}", answer.content);
        let cell: CellEnvelope = serde_json::from_str(&answer.content).unwrap();
        assert!(!cell.js_failed, "{}", cell.text);
        assert_eq!(cell.images.len(), 1);
        assert_eq!(cell.images[0].uri.as_deref(), Some(image.as_str()));
        assert_eq!(cell.images[0].data, data);
        let at = cell.images[0].at.unwrap();
        assert!(cell.text[..at].starts_with("before"));
        assert_eq!(cell.text[at..].trim(), "after");
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM run_batch_requests WHERE run_id = ?1",
                (run_id,)
            )
            .await
            .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn javascript_read_many_crosses_large_ordered_batches_in_both_profiles() {
        use cairn_common::js_call::CellEnvelope;
        use cairn_common::protocol::{stamp_callback_origin, DispatchOrigin, MODEL_FACING_ORIGIN};

        let run_id = "run-javascript-large-read";
        let (temp, _db, orch, cwd) = setup_with_agent(run_id, false, agent_snapshot()).await;
        let oversized = temp.path().join("oversized.log");
        std::fs::write(&oversized, "x".repeat((1 << 20) + 1)).unwrap();
        let oversized = format!("file:{}", oversized.display());

        for (count, kib) in [(16, 96), (32, 288), (1, 640)] {
            let bytes = kib * 1024;
            let mut paths = Vec::new();
            for index in 0..count {
                let marker = format!("record-{index}:");
                let path = temp.path().join(format!("{kib}-{index}.log"));
                let body = format!("{marker}{}", "x".repeat(bytes - marker.len() - 7));
                std::fs::write(&path, body).unwrap();
                paths.push(format!("file:{}", path.display()));
            }
            let rejected = if count == 16 {
                paths.insert(8, oversized.clone());
                8
            } else {
                -1
            };
            let code = r#"
                const paths = PATHS;
                const records = await cairn.readMany(paths);
                if (records.length !== paths.length) throw new Error("record count");
                if (paths.length === 1) {
                    const single = await cairn.read(paths[0]);
                    if (single.error || single.body !== records[0].body)
                        throw new Error("read differs from readMany");
                }
                let good = 0;
                for (let i = 0; i < records.length; i++) {
                    const record = records[i];
                    if (record.target !== paths[i]) throw new Error("target order: " + i);
                    if (i === REJECTED) {
                        if (record.error?.code !== "targetCeiling" || "body" in record)
                            throw new Error("oversized target: " + JSON.stringify(record.error));
                        continue;
                    }
                    const marker = "     1\trecord-" + good + ":";
                    if (record.error || record.body !== marker + "x".repeat(BYTES - marker.length))
                        throw new Error("body mismatch: " + i + " length " + record.body?.length);
                    good++;
                }
                return good;
            "#
            .replace("PATHS", &json!(paths).to_string())
            .replace("REJECTED", &rejected.to_string())
            .replace("BYTES", &bytes.to_string());

            let dispatch = |tool: &str, source: &str, origin: DispatchOrigin| {
                let model = origin == DispatchOrigin::InProcessModel;
                let mut payload = json!({"js": source});
                if model {
                    stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
                }
                let mut request = request(&cwd, model.then_some(run_id), payload);
                request.origin = Some(origin);
                request.tool = tool.into();
                let orch = &orch;
                async move {
                    let answer = cairn_mcp::dispatch::dispatch_tool(orch, &request).await;
                    assert!(answer.refusal.is_none(), "{}", answer.content);
                    assert!(answer.content.len() < 1024, "{}", answer.content.len());
                    serde_json::from_str::<CellEnvelope>(&answer.content).unwrap()
                }
            };

            for tool in ["read_batch", "run"] {
                let cell = dispatch(tool, &code, DispatchOrigin::InProcessModel).await;
                assert!(!cell.js_failed, "{tool}: {}", cell.text);
                assert_eq!(returned(&cell), count.to_string());

                if count == 1 {
                    let query = r#"
                        const rows = await cairn.db(
                            "WITH RECURSIVE seq(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM seq WHERE n < 3500) SELECT n AS numbered_value_for_the_middle_row_of_a_multi_thousand_row_javascript_database_reply FROM seq"
                        );
                        if (rows.length !== 3500 ||
                            rows[1749].numbered_value_for_the_middle_row_of_a_multi_thousand_row_javascript_database_reply !== 1750)
                            throw new Error("database rows missing");
                        return rows.length;
                    "#;
                    let cell = dispatch(tool, query, DispatchOrigin::DesktopOperator).await;
                    assert!(!cell.js_failed, "{tool}: {}", cell.text);
                    assert_eq!(returned(&cell), "3500");
                }
            }

            if count == 32 {
                let parallel = format!(
                    "const paths = {}; const batches = await Promise.all([cairn.readMany(paths), cairn.readMany(paths)]); return batches.flat().filter(r => r.body).length;",
                    json!(paths)
                );
                let cell = dispatch("read_batch", &parallel, DispatchOrigin::InProcessModel).await;
                assert!(!cell.js_failed, "{}", cell.text);
                assert_eq!(returned(&cell), "64");
            }
        }
    }

    #[tokio::test]
    async fn javascript_cells_finish_wide_reads_large_output_state_and_writes() {
        use cairn_common::js_call::CellEnvelope;
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};

        let run_id = "run-javascript-wide";
        let (_temp, _db, orch, cwd) = setup(run_id).await;
        let run_js = |source: &str| {
            let mut payload = json!({"js": source});
            stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
            let request = request(&cwd, Some(run_id), payload);
            let orch = &orch;
            async move {
                let answer = cairn_mcp::dispatch::dispatch_tool(orch, &request).await;
                assert!(answer.refusal.is_none(), "{}", answer.content);
                let cell: CellEnvelope = serde_json::from_str(&answer.content).unwrap();
                assert!(!cell.js_failed, "{}", cell.text);
                cell
            }
        };

        let wide = run_js(
            r#"
            const uris = Array(70).fill("file:README.md");
            const many = await cairn.readMany(uris);
            const each = await Promise.all(uris.map(uri => cairn.read(uri)));
            store("plan", "p".repeat(200000));
            return [many, each].map(all => all.filter(r => r.body?.includes("initial")).length);
            "#,
        )
        .await;
        assert_eq!(returned(&wide), "[70,70]");

        let state = run_js("return load('plan').length;").await;
        assert_eq!(returned(&state), "200000");

        let large = run_js("text('x\\n'.repeat(150000)); return 'the end';").await;
        assert!(large.text.len() <= 100_000, "{}", large.text.len());
        assert!(large.text.contains("tail kept below"));
        assert!(returned(&large).ends_with("the end"));

        let written = run_js(
            r#"
            const changes = ["a", "b"].map(name => ({
                target: "file:large-" + name + ".txt", mode: "create",
                payload: {content: (name.repeat(99) + "\n").repeat(7000)},
            }));
            const report = await cairn.write(changes, {commit_msg: "Add two large files"});
            return [report.applied.length, report.failures?.length ?? 0];
            "#,
        )
        .await;
        assert_eq!(returned(&written), "[2,0]");
    }

    #[tokio::test]
    async fn javascript_explore_reads_without_acquiring_run_or_write_authority() {
        use cairn_common::js_call::CellEnvelope;
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};

        let agent = cairn_core::models::AgentSnapshot {
            name: "Explore".into(),
            fence: Some(cairn_core::models::Fence::Ask),
            network: None,
            allowed_mcp_servers: None,
            ..agent_snapshot()
        };
        let run_id = "run-javascript-explore";
        let (_temp, db, orch, cwd) = setup_with_agent(run_id, false, agent).await;
        let mut payload = json!({"js": r#"
            const result = await cairn.read('file:README.md');
            const denied = [];
            for (const name of ['r' + 'un', 'wr' + 'ite', 'wait' + 'For']) {
                try { globalThis.cairn[name]([]); }
                catch (e) { denied.push(String(e).includes('run({js})')); }
            }
            return result.body.includes('initial') && denied.length === 3 && denied.every(Boolean);
        "#});
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let mut request = request(&cwd, Some(run_id), payload);
        request.tool = "read_batch".into();
        let answer = cairn_mcp::dispatch::dispatch_tool(&orch, &request).await;
        assert!(answer.refusal.is_none(), "{}", answer.content);
        let cell: CellEnvelope = serde_json::from_str(&answer.content).unwrap();
        assert!(!cell.js_failed, "{}", cell.text);
        assert_eq!(returned(&cell), "true");
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM run_batch_requests WHERE run_id = ?1",
                (run_id,),
            )
            .await
            .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn javascript_run_keeps_numbered_output_whole_and_reports_capture_overflow() {
        use cairn_common::js_call::CellEnvelope;
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};

        if cairn_sandbox::skip_without_nested_sandbox(
            "javascript_run_keeps_numbered_output_whole_and_reports_capture_overflow",
        ) {
            return;
        }

        let run_id = "run-javascript-whole-output";
        let (_temp, _db, orch, cwd) = setup(run_id).await;
        let numbered = r#"awk 'BEGIN { for (i=1; i<=100000; i++) printf "row-%06d: data\n", i }'; printf 'test-stderr\n' >&2; exit 7"#;
        let overflow = r#"awk 'BEGIN { for (i=1; i<=600000; i++) printf "row-%06d: data\n", i }'"#;
        let callback = |mut payload: Value| {
            stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
            let request = request(&cwd, Some(run_id), payload);
            let orch = &orch;
            async move { cairn_mcp::dispatch::dispatch_tool(orch, &request).await }
        };

        let source = r#"
            const child = await cairn.run([{command: NUMBERED}]);
            if (!child.settled || child.succeeded || child.items[0].exitCode !== 7)
                throw new Error("nested run lost its exit status");
            const start = child.text.indexOf("row-000001: data\n");
            const last = "row-100000: data\n";
            const end = child.text.indexOf(last) + last.length;
            const bytes = end - start;
            if (start < 0 || bytes !== 1700000
                || child.text.slice(start + 49999 * 17, start + 50000 * 17) !== "row-050000: data\n"
                || !child.text.includes("stderr:\ntest-stderr"))
                throw new Error("nested output was incomplete: " + bytes);
            const oversized = await cairn.run([{command: OVERFLOW}]);
            if (!oversized.settled || oversized.succeeded || oversized.items[0].exitCode !== 0
                || oversized.overCeiling?.ceiling_bytes !== 8388608
                || !oversized.handle?.includes("/calls/"))
                throw new Error("overflow was not recoverable: " + JSON.stringify(oversized));
            return bytes;
        "#
        .replace("NUMBERED", &json!(numbered).to_string())
        .replace("OVERFLOW", &json!(overflow).to_string());
        let answer = callback(json!({"js": source})).await;
        assert!(answer.refusal.is_none(), "{}", answer.content);
        let cell: CellEnvelope = serde_json::from_str(&answer.content).unwrap();
        assert!(!cell.js_failed, "{}", cell.text);
        assert_eq!(returned(&cell), "1700000");

        let top = callback(one_command(numbered)).await;
        assert!(top.refusal.is_none(), "{}", top.content);
        let text = run_text(&top.content);
        assert!(text.contains("row-000001: data"), "{text}");
        assert!(text.contains("row-100000: data"), "{text}");
        assert!(text.contains("test-stderr"), "{text}");
        assert!(text.contains("tail kept below"), "{text}");
        assert!(!text.contains("row-050000: data"), "{text}");

        let command = r#"head -c 7340032 /dev/zero | tr '\000' x"#;
        let source = format!(
            "const r = await cairn.run([{{command: {command}}}, {{command: {command}}}]); \
             return {{settled: r.settled, succeeded: r.succeeded, handle: r.handle, \
             overCeiling: r.overCeiling, items: r.items}};",
            command = json!(command),
        );
        let answer = callback(json!({"js": source})).await;
        assert!(answer.refusal.is_none(), "{}", answer.content);
        let cell: CellEnvelope = serde_json::from_str(&answer.content).unwrap();
        assert!(!cell.js_failed, "{}", cell.text);
        let result: Value = serde_json::from_str(returned(&cell)).unwrap();
        assert_eq!(result["settled"], true, "{result}");
        assert_eq!(result["succeeded"], false, "{result}");
        assert_eq!(
            result["overCeiling"]["batch_ceiling_bytes"], 12582912,
            "{result}"
        );
        assert_eq!(result["overCeiling"]["items"][0]["index"], 1, "{result}");
        assert_eq!(result["items"][0]["exitCode"], 0, "{result}");
        assert_eq!(result["items"][1]["exitCode"], 0, "{result}");
        assert!(result["handle"].as_str().unwrap().contains("/calls/"));
    }

    #[tokio::test]
    async fn javascript_full_seals_a_write_then_admits_independent_branch_and_main_runs() {
        if cairn_sandbox::skip_without_nested_sandbox(
            "javascript_full_seals_a_write_then_admits_independent_branch_and_main_runs",
        ) {
            return;
        }

        let run_id = "run-javascript-full";
        let (_temp, db, orch, cwd) = setup(run_id).await;
        let source = r#"
            const changes = [{target: "file:README.md", mode: "replace", payload: {content: "from cell\n"}}];
            await cairn.write(changes, {commit_msg: "Change README from a cell"});
            const commands = [{command: 'revision=$(git rev-parse HEAD); printf "%s\\n" "$revision"', timeout: 10000}];
            const [branch, main] = await Promise.all([
                cairn.run(commands),
                cairn.run(commands, {branch: "main"}),
            ]);
            const commit = (result: any) => result.text.match(/^[0-9a-f]{40}$/m)?.[0];
            const branchCommit = commit(branch);
            const mainCommit = commit(main);
            let refused = false;
            try {
                const verdict = await cairn.run(commands, {branch: "main", commit_msg: "must not publish"});
                refused = verdict.succeeded === false && verdict.text.includes("commit_msg");
            } catch (error) {
                refused = String(error).includes("commit_msg");
            }
            return {bothSettled: branch.settled && main.settled,
                    bothSucceeded: branch.succeeded && main.succeeded,
                    handles: [branch.handle, main.handle].every(handle => typeof handle === "string" && handle.includes("/calls/")) && branch.handle !== main.handle,
                    distinct: !!branchCommit && !!mainCommit && branchCommit !== mainCommit,
                    refused, mainHandle: main.handle};
        "#;
        let answer = cairn_mcp::dispatch::dispatch_tool(
            &orch,
            &request(&cwd, Some(run_id), json!({"js": source})),
        )
        .await;
        assert!(answer.refusal.is_none(), "{}", answer.content);
        let cell: cairn_common::js_call::CellEnvelope =
            serde_json::from_str(&answer.content).unwrap();
        assert!(!cell.js_failed, "{}", cell.text);
        let mut result: Value = serde_json::from_str(&cell.text).unwrap();
        let handle = result
            .as_object_mut()
            .unwrap()
            .remove("mainHandle")
            .unwrap();
        assert_eq!(
            result,
            json!({"bothSettled": true, "bothSucceeded": true, "handles": true, "distinct": true, "refused": true})
        );
        let number: i64 = handle
            .as_str()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let (project, request_id, verdict_branch) = db
            .query_one(
                "SELECT p.key, b.request_id, b.verdict_branch FROM run_batch_requests b \
                 JOIN projects p ON p.id = b.project_id WHERE b.run_id = ?1 AND b.call_number = ?2",
                params![run_id, number],
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(verdict_branch.as_deref(), Some("main"));
        let page = cairn_resources::testing::request_lifecycle::read_request(
            &orch,
            &project,
            &request_id,
            false,
        )
        .await
        .unwrap();
        assert!(page.contains("- Verdict-only against: `main`"), "{page}");
    }

    #[tokio::test]
    async fn a_failed_batch_is_rerun_by_handle_with_one_edit() {
        let run_id = "run-rerun";
        let (_temp, db, orch, cwd) = setup_without_executor(run_id).await;
        let call = |payload: Value| {
            let request = request(&cwd, Some(run_id), payload);
            let orch = &orch;
            async move {
                let answer = cairn_mcp::dispatch::dispatch_tool(orch, &request).await;
                serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&answer.content)
                    .map_or_else(
                        |_| answer.content.clone(),
                        |envelope| envelope.presented().0,
                    )
            }
        };
        let batches = || async {
            db.query_all(
                "SELECT request_id, replayed_from, input_bytes FROM run_batch_requests \
                 WHERE run_id=?1 ORDER BY call_number",
                params![run_id],
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
            )
            .await
            .unwrap()
        };

        let failed = call(one_command("cat missing.txt")).await;
        assert!(failed.starts_with("1 of 1 item failed"), "{failed}");
        assert_eq!(
            failed.matches("Call cairn:~/calls/1.").count(),
            1,
            "one address, once: {failed}"
        );
        let source = "cairn:~/calls/1";

        let fixed = call(json!({
            "from": source,
            "patch": [{"old_string": "missing.txt", "new_string": "README.md"}]
        }))
        .await;
        assert!(fixed.contains("Call cairn:~/calls/2."), "{fixed}");
        assert!(
            fixed.starts_with("↳ read file:README.md") && fixed.contains("initial"),
            "the edited command ran: {fixed}"
        );
        let rows = batches().await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[1].1.as_deref(), Some(rows[0].0.as_str()));
        assert!(
            rows[1].2.unwrap() < rows[0].2.unwrap() + 120,
            "a re-run's own input is its handle and edit: {rows:?}"
        );

        let project: String = db
            .query_one(
                "SELECT p.key FROM projects p JOIN run_batch_requests b ON b.project_id = p.id \
                 WHERE b.request_id=?1",
                params![rows[1].0.clone()],
                |row| row.text(0),
            )
            .await
            .unwrap();
        let page = cairn_resources::testing::request_lifecycle::read_request(
            &orch, &project, &rows[1].0, false,
        )
        .await
        .unwrap();
        for shown in [
            "## Commands",
            "cat README.md",
            "Re-run of `",
            "missing.txt",
            "run({from:\"",
        ] {
            assert!(page.contains(shown), "{shown}: {page}");
        }

        let missed = call(json!({
            "from": source,
            "patch": [{"old_string": "absent.txt", "new_string": "README.md"}]
        }))
        .await;
        assert!(missed.starts_with("patch[0] did not apply"), "{missed}");
        let unknown = call(json!({"from": "cairn:~/calls/99"})).await;
        assert!(unknown.contains("No call 99"), "{unknown}");
        assert_eq!(batches().await.len(), 2, "a refused re-run records nothing");
    }

    #[tokio::test]
    async fn shapes_without_a_read_equivalent_reach_placement() {
        let (_temp, _db, orch, cwd) = setup_without_executor("run-read-machine").await;

        let batches = [
            one_command("echo hello"),
            json!({ "commands": [{ "command": "rg initial ." }, { "command": "echo hello" }] }),
            one_command("rg initial . | awk '{print $1}'"),
            one_command("rg -m1 initial ."),
            one_command("rg initial . | sort"),
        ];
        for payload in batches {
            let result = handle_run(
                &orch,
                &request(&cwd, Some("run-read-machine"), payload.clone()),
            )
            .await;
            let text = run_text(&result);
            assert!(
                text.contains(REACHED_PLACEMENT),
                "{payload} must reach placement: {text}"
            );
        }
    }

    #[tokio::test]
    async fn a_read_that_would_need_a_fence_permission_goes_to_a_machine_unasked() {
        let mut agent = agent_snapshot();
        agent.fence = Some(Fence::Ask);
        let (_temp, db, orch, cwd) = setup_with_agent("run-read-fence", false, agent).await;
        let denied = cairn_sandbox::default_deny_read()
            .into_iter()
            .find(|path| path.ends_with(".ssh"))
            .expect("~/.ssh is denied by default")
            .join("cairn-run-read-probe");
        std::fs::create_dir_all(denied.parent().unwrap()).unwrap();
        std::fs::write(&denied, "probe\n").unwrap();

        let result = handle_run(
            &orch,
            &request(
                &cwd,
                Some("run-read-fence"),
                one_command(&format!("cat {}", denied.display())),
            ),
        )
        .await;
        let text = run_text(&result);
        assert!(
            text.contains(REACHED_PLACEMENT) && !text.contains(DURABLE_SUSPEND),
            "a fenced read goes to a machine rather than suspending: {text}"
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM permission_requests").await,
            0,
            "serving a run item as a read must never raise a permission request"
        );
    }

    // WHY: shortening grace process-wide is safe: a batch with no parkable run still awaits inline.
    const IMMEDIATE_GRACE_MS: &str = "1";

    // WHY: async because the guard is held across handle_run's await.
    static GRACE_OVERRIDE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    // WHY: `agent_waits` holds UNIQUE(run_id, tool_use_id), so an id reused across turns would
    // fail a second suspension on the constraint.
    fn provider_tool_use_id(turn_id: &str) -> String {
        format!("toolu-provider-{turn_id}")
    }

    async fn record_run_tool_call(db: &LocalDb, run_id: &str, turn_id: &str, batch: &Value) {
        let id = provider_tool_use_id(turn_id);
        record_run_tool_calls(db, run_id, turn_id, &[(&id, batch)]).await
    }

    async fn record_run_tool_calls(
        db: &LocalDb,
        run_id: &str,
        turn_id: &str,
        calls: &[(&str, &Value)],
    ) {
        let tool_uses: Vec<Value> = calls
            .iter()
            .map(|(id, batch)| {
                serde_json::json!({
                    "toolUseId": id,
                    "name": "mcp__cairn__run",
                    "input": batch,
                })
            })
            .collect();
        let event = serde_json::json!({ "toolUses": tool_uses }).to_string();
        let (id, run_id, turn_id) = (
            format!("event-{turn_id}"),
            run_id.to_string(),
            turn_id.to_string(),
        );
        db.write(move |conn| {
            let (id, run_id, turn_id, event) =
                (id.clone(), run_id.clone(), turn_id.clone(), event.clone());
            Box::pin(async move {
                conn.execute(
                "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
                 VALUES(?1,?2,?3,
                   (SELECT COALESCE(MAX(sequence), -1) + 1 FROM events WHERE run_id = ?2),
                   1,'assistant',?4,1)",
                params![id.as_str(), run_id.as_str(), turn_id.as_str(), event.as_str()],
            )
            .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn seed_suspendable_run(db: &LocalDb, orch: &Orchestrator, run_id: &str, batch: &Value) {
        seed_suspension_context(db, orch, run_id).await;
        record_run_tool_call(db, run_id, &format!("turn-{run_id}"), batch).await;
    }

    async fn seed_suspendable_run_with_calls(
        db: &LocalDb,
        orch: &Orchestrator,
        run_id: &str,
        calls: &[(&str, &Value)],
    ) {
        seed_suspension_context(db, orch, run_id).await;
        record_run_tool_calls(db, run_id, &format!("turn-{run_id}"), calls).await;
    }

    async fn seed_suspension_context(db: &LocalDb, orch: &Orchestrator, run_id: &str) {
        let job_id = format!("job-{run_id}");
        let session_id = format!("session-{run_id}");
        let turn_id = format!("turn-{run_id}");
        let (owned_job, owned_session, owned_turn, owned_run) = (
            job_id.clone(),
            session_id.clone(),
            turn_id.clone(),
            run_id.to_string(),
        );
        db.write(move |conn| {
        let (job_id, session_id, turn_id, run_id) = (
            owned_job.clone(),
            owned_session.clone(),
            owned_turn.clone(),
            owned_run.clone(),
        );
        Box::pin(async move {
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, backend_id, created_at, updated_at)
                 VALUES (?1, ?2, 'open', 'handle-1', 1, 1)",
                params![session_id.as_str(), job_id.as_str()],
            )
            .await?;
            conn.execute(
                "UPDATE runs SET session_id = ?2 WHERE id = ?1",
                params![run_id.as_str(), session_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 1, 'running', 'initial', 1, 1)",
                params![turn_id.as_str(), session_id.as_str(), run_id.as_str(), job_id.as_str()],
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET current_session_id = ?2, current_turn_id = ?3 WHERE id = ?1",
                params![job_id.as_str(), session_id.as_str(), turn_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

        {
            let mut processes = orch.process_state.processes.lock().unwrap();
            processes.register(
                run_id.to_string(),
                RunHandle::new(
                    Arc::new(std::sync::Mutex::new(None)),
                    Arc::new(std::sync::Mutex::new(None)),
                    Some(session_id),
                    None,
                ),
            );
        }
        orch.process_state.begin_turn(run_id, &turn_id);
    }

    async fn setup_impatient_machine(
        run_id: &str,
        memory_budget_bytes: u64,
        max_queue_entries: usize,
    ) -> (TempDir, Arc<LocalDb>, Orchestrator, String, String) {
        let (temp, db) = common::migrated_db().await;
        let project_repo = temp.path().join("project");
        init_git_repo(&project_repo);
        let db = Arc::new(db);
        let project_id = common::insert_project_with_repo(&db, "rhg", &project_repo).await;
        let worktree = temp.path().join("worktree");
        let branch = "agent/RHG-1-builder-0";
        let base_commit = common::head_sha(&project_repo);
        seed_run(&db, &project_id, &worktree, branch, &base_commit, run_id).await;
        let orch = orchestrator_without_executor(&temp, db.clone());
        common::attach_capacity_limited_test_executor(
            &orch,
            memory_budget_bytes,
            max_queue_entries,
        );
        let config = temp.path().join("config");
        common::provision_jj_workspace(&config, &project_repo, &worktree, branch);
        std::fs::write(
            config.join("settings.yaml"),
            "buildSlots:\n  acquisitionDeadlineSeconds: 1\n",
        )
        .unwrap();
        let cwd = worktree.display().to_string();
        (temp, db, orch, cwd, project_id)
    }

    #[tokio::test]
    async fn an_unsatisfiable_executor_selector_still_refuses_instead_of_queueing() {
        if common::skip_if_fenced(
            "an_unsatisfiable_executor_selector_still_refuses_instead_of_queueing",
        ) {
            return;
        }
        let (_temp, db, orch, cwd, _project_id) =
            setup_impatient_machine("run-unsatisfiable", u64::MAX, usize::MAX).await;
        let text = run_text(
            &handle_run(
                &orch,
                &request(
                    &cwd,
                    Some("run-unsatisfiable"),
                    json!({
                        "commands": [{ "command": "echo never" }],
                        "executor": { "os": "plan9" },
                    }),
                ),
            )
            .await,
        );
        assert!(
            text.contains("This run could not execute"),
            "an unsatisfiable executor selector must refuse: {text}"
        );
        assert!(
            text.contains("plan9"),
            "the refusal must name what could not be satisfied: {text}"
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "a structural refusal must answer its call rather than park it"
        );
    }

    #[tokio::test]
    async fn the_host_reads_a_string_selector_against_its_fleet() {
        if common::skip_if_fenced("the_host_reads_a_string_selector_against_its_fleet") {
            return;
        }
        let (_temp, db, orch, cwd, _project_id) =
            setup_impatient_machine("run-shorthand", u64::MAX, usize::MAX).await;
        let os = std::env::consts::OS;
        let ran = run_text(
            &handle_run(
                &orch,
                &request(
                    &cwd,
                    Some("run-shorthand"),
                    json!({
                        "commands": [{ "command": "echo shorthand-ran" }],
                        "executor": os.to_uppercase(),
                    }),
                ),
            )
            .await,
        );
        assert!(ran.contains("shorthand-ran"), "{ran}");
        assert!(ran.contains(&format!("{os} · ")), "{ran}");
        assert_eq!(
            ran.matches(&format!("\u{2192} {{\"os\":\"{os}\"}}"))
                .count(),
            1,
            "{ran}"
        );

        let refused = run_text(
            &handle_run(
                &orch,
                &request(
                    &cwd,
                    Some("run-shorthand"),
                    json!({
                        "commands": [{ "command": "echo never" }],
                        "executor": "nowhere",
                    }),
                ),
            )
            .await,
        );
        assert!(
            refused.contains("`executor` \"nowhere\"")
                && refused.contains("Omit `executor` to let Cairn place the batch")
                && !refused.contains("cairn://executors")
                && refused.contains("Nothing ran"),
            "{refused}"
        );
        assert!(!refused.contains("never\n"), "{refused}");
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "a refused string answers its call rather than park it"
        );
    }

    async fn convert_run_to_thread_session(db: &LocalDb, run_id: &str, thread_name: &str) {
        let issue_id = format!("issue-{run_id}");
        db.execute_script(format!(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) \
         SELECT id,project_id,'{thread_name}','active','none',created_at,updated_at \
         FROM issues WHERE id='{issue_id}'; \
         UPDATE jobs SET thread_id='{issue_id}',issue_id=NULL,\
         branch=NULL,base_commit=NULL,uri_segment='thread' \
         WHERE issue_id='{issue_id}'; \
         UPDATE runs SET issue_id=NULL WHERE issue_id='{issue_id}'; \
         UPDATE executions SET issue_id=NULL,seq=NULL WHERE issue_id='{issue_id}'; \
         DELETE FROM issues WHERE id='{issue_id}'"
        ))
        .await
        .unwrap();
        assert_eq!(
            common::scalar_text_by_id(
                db,
                "SELECT thread_id FROM jobs WHERE id = ?1",
                &format!("job-{run_id}")
            )
            .await
            .as_deref(),
            Some(issue_id.as_str()),
            "the job under test must actually belong to the thread"
        );
        db.execute(
            "INSERT INTO thread_intent(thread_id, id) SELECT ?1, 1
              WHERE NOT EXISTS (SELECT 1 FROM thread_intent WHERE thread_id = ?1)",
            (issue_id.as_str(),),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_thread_is_refused_before_a_workflow_target_can_suspend_the_caller() {
        let batch = json!({
            "commands": [{ "target": "cairn://workflows/deep-research" }],
            "commit_msg": "should never land",
        });

        let (_issue_temp, _issue_db, issue_orch, issue_cwd) =
            setup_without_executor("run-workflow-issue").await;
        let reached = run_text(
            &handle_run(
                &issue_orch,
                &request(&issue_cwd, Some("run-workflow-issue"), batch.clone()),
            )
            .await,
        );
        assert!(
            reached.contains("deep-research"),
            "an ordinary issue's batch must reach workflow dispatch, or this test proves nothing: {reached}"
        );

        let (_thread_temp, thread_db, thread_orch, thread_cwd) =
            setup_without_executor("run-workflow-thread").await;
        convert_run_to_thread_session(&thread_db, "run-workflow-thread", "workflow-thread").await;

        let refusal = run_text(
            &handle_run(
                &thread_orch,
                &request(&thread_cwd, Some("run-workflow-thread"), batch),
            )
            .await,
        );
        assert!(
            !refusal.contains("deep-research"),
            "the batch must never have reached workflow dispatch: {refusal}"
        );
        assert_eq!(
            count(&thread_db, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "a refused batch must not have suspended its caller: {refusal}"
        );
        assert_eq!(
            count(&thread_db, "SELECT COUNT(*) FROM jobs").await,
            1,
            "a refused batch must not have created a workflow node: {refusal}"
        );
    }

    async fn wait_rows(db: &LocalDb) -> Vec<(String, String, Option<String>)> {
        db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT tool_use_id, state, resolution_json FROM agent_waits ORDER BY created_at, rowid",
                    (),
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
    }

    #[tokio::test]
    async fn a_supplied_tool_use_id_is_used_as_given() {
        let (_temp, db, orch, cwd) = setup("run-native-loop").await;
        let mut batch = json!({ "commands": [{ "command": "echo native" }] });
        seed_suspendable_run(
            &db,
            &orch,
            "run-native-loop",
            &json!({ "commands": [{ "command": "echo unrelated" }] }),
        )
        .await;

        let marker = {
            let _serialized = GRACE_OVERRIDE.lock().await;
            std::env::set_var("CAIRN_RUN_GRACE_MS", IMMEDIATE_GRACE_MS);
            cairn_common::protocol::stamp_callback_origin(
                &mut batch,
                cairn_common::protocol::MODEL_FACING_ORIGIN,
            );
            let marker = run_text(
                &handle_run(
                    &orch,
                    &native_loop_request(&cwd, Some("run-native-loop"), batch),
                )
                .await,
            );
            std::env::remove_var("CAIRN_RUN_GRACE_MS");
            marker
        };

        assert!(
            marker.contains(DURABLE_SUSPEND),
            "a supplied tool-use id must still park the batch: {marker}"
        );
        let rows = wait_rows(&db).await;
        assert_eq!(
            rows.first().map(|row| row.0.as_str()),
            Some("toolu-native-loop"),
            "the supplied id must be used verbatim: {rows:?}"
        );
    }

    #[tokio::test]
    async fn a_suspension_binds_to_its_own_call_among_siblings() {
        let (_temp, db, orch, cwd) = setup("run-sibling").await;
        let mut mine = json!({ "commands": [{ "command": "sleep 6; echo mine" }] });
        let newest_sibling = json!({ "commands": [{ "command": "echo sibling" }] });
        seed_suspendable_run_with_calls(
            &db,
            &orch,
            "run-sibling",
            &[("toolu-mine", &mine), ("toolu-newest", &newest_sibling)],
        )
        .await;

        let marker = {
            let _serialized = GRACE_OVERRIDE.lock().await;
            std::env::set_var("CAIRN_RUN_GRACE_MS", IMMEDIATE_GRACE_MS);
            cairn_common::protocol::stamp_callback_origin(
                &mut mine,
                cairn_common::protocol::MODEL_FACING_ORIGIN,
            );
            let marker =
                run_text(&handle_run(&orch, &request(&cwd, Some("run-sibling"), mine)).await);
            std::env::remove_var("CAIRN_RUN_GRACE_MS");
            marker
        };

        assert!(
            marker.contains(DURABLE_SUSPEND),
            "the batch did not suspend: {marker}"
        );
        let rows = wait_rows(&db).await;
        assert_eq!(
            rows.first().map(|row| row.0.as_str()),
            Some("toolu-mine"),
            "the suspension bound to a sibling call instead of its own: {rows:?}"
        );
        kill_all_sessions(&orch);
    }

    #[tokio::test]
    async fn tree_bound_item_without_resolvable_context_fails_before_execution() {
        // WHY: under the agent worktree fence an inherited sandbox denial can win before the
        // timeout path.
        if common::skip_if_fenced(
            "tree_bound_item_without_resolvable_context_fails_before_execution",
        ) {
            return;
        }
        let (_temp, db, orch, _cwd) = setup("run-nokill").await;
        // WHY: the seeded repo is a worktree; only a loose repo with no job leaves no run context.
        let loose = tempfile::tempdir().unwrap();
        init_git_repo(loose.path());
        let cwd = loose.path().display().to_string();
        let payload = json!({
            "commands": [{ "command": "sleep 30", "timeout": 600 }],
        });
        handle_run(&orch, &request(&cwd, None, payload)).await;

        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM job_terminals").await,
            0,
            "no terminal row without executor repository authority"
        );
        assert!(
            orch.pty_state.sessions.lock().unwrap().is_empty(),
            "no promoted session without executor repository authority"
        );
    }
}
