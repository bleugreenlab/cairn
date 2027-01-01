use cairn_core::execution::jobs::{
    goal_intent_for_job, job_goal_state, set_job_goal_intent, GoalDisplay, GoalIntent, JobGoalState,
};
use cairn_core::internal::execution_testing::{apply_goal_intent_at_launch, record_goal_intent};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use serde_json::Value;
use std::sync::{Arc, Mutex};

type Requests = Arc<Mutex<Vec<Value>>>;

async fn goal_env(job_status: &str, backend: &str) -> (Orchestrator, Arc<LocalDb>) {
    let db = Arc::new(migrated_test_db("goal-intent").await);
    db.execute_script(format!(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,attention,created_at,updated_at)
           VALUES('i','p',1,'Ship it','active','none',1,1);
         INSERT INTO jobs(id,issue_id,project_id,status,node_name,current_session_id,created_at,updated_at)
           VALUES('j','i','p','{job_status}','builder','s',1,1);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('s','j','{backend}','native-thread','open',1,1,1);
         INSERT INTO runs(id,project_id,issue_id,job_id,status,session_id,created_at,updated_at)
           VALUES('r','p','i','j','live','s',1,1);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t','s','r','j',1,'running','initial',1,1);
         UPDATE jobs SET current_turn_id='t' WHERE id='j';"
    ))
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        db.clone(),
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let orch = Orchestrator::builder(
        state,
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    (crate::execution::armed(orch), db)
}

fn codex_control(
    status: &str,
) -> (
    Box<dyn cairn_core::internal::agent_process::process::SessionControl>,
    Arc<Mutex<String>>,
    Requests,
) {
    let goal = Arc::new(Mutex::new(status.to_string()));
    let provider_goal = goal.clone();
    let reply = |status: &str| {
        Ok(serde_json::json!({"result": {"goal": {
            "threadId": "native-thread", "objective": "Ship it", "status": status,
            "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
            "createdAt": 1, "updatedAt": 2
        }}}))
    };
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_responding(
            move |request| match request["method"].as_str().unwrap() {
                "thread/goal/get" => reply(&provider_goal.lock().unwrap()),
                "thread/goal/set" => {
                    let status = request["params"]["status"].as_str().unwrap().to_string();
                    *provider_goal.lock().unwrap() = status.clone();
                    reply(&status)
                }
                "turn/interrupt" => Ok(Value::Null),
                method => Err(format!("unexpected goal fixture method: {method}")),
            },
            requests.clone(),
        ),
    );
    let control = Box::new(cairn_models::session::codex::CodexControl::new(
        client,
        "native-thread".into(),
        "/tmp/p".into(),
        None,
        None,
        None,
        Arc::new(Mutex::new(Some("provider-live".into()))),
    ));
    (control, goal, requests)
}

fn register_codex(orch: &Orchestrator, run_id: &str, status: &str) -> Arc<Mutex<String>> {
    let (control, goal, _) = codex_control(status);
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(control))),
        Some("s".into()),
        Some("j".into()),
    );
    handle.backend = Some("codex".into());
    handle.begin_turn("t");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(run_id.into(), handle);
    goal
}

fn status(goal: &Arc<Mutex<String>>) -> String {
    goal.lock().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn toggling_off_pauses_the_running_goal_and_survives_process_replacement() {
    let (orch, db) = goal_env("running", "codex").await;
    let goal = register_codex(&orch, "r", "active");
    assert_eq!(
        job_goal_state(&orch, "j").unwrap(),
        JobGoalState {
            visible: true,
            intent: GoalIntent::On,
            state: GoalDisplay::On,
            waiting_on: None,
        }
    );

    let state = set_job_goal_intent(&orch, "j", GoalIntent::Off).unwrap();
    assert_eq!(state.state, GoalDisplay::Off);
    assert_eq!(status(&goal), "paused");
    assert_eq!(
        db.query_opt_text("SELECT goal_intent FROM jobs WHERE id='j'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("off")
    );

    orch.process_state.processes.lock().unwrap().remove("r");
    db.execute(
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,session_id,created_at,updated_at)
         VALUES('r2','p','i','j','live','s',2,2)",
        (),
    )
    .await
    .unwrap();
    let objective = cairn_models::interface::session::NativeGoal::Objective("Ship it".into());
    let (mut control, relaunched, _) = codex_control("active");
    apply_goal_intent_at_launch(&orch, "r2", &objective, control.as_mut()).unwrap();
    assert_eq!(status(&relaunched), "paused", "the relaunch starts paused");

    record_goal_intent(&orch, "j", GoalIntent::On).unwrap();
    let (mut control, untouched, requests) = codex_control("active");
    apply_goal_intent_at_launch(&orch, "r2", &objective, control.as_mut()).unwrap();
    assert_eq!(status(&untouched), "active");
    assert!(requests.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn toggling_on_reactivates_a_runnable_job() {
    let (orch, _db) = goal_env("running", "codex").await;
    let goal = register_codex(&orch, "r", "active");
    set_job_goal_intent(&orch, "j", GoalIntent::Off).unwrap();
    assert_eq!(status(&goal), "paused");

    let state = set_job_goal_intent(&orch, "j", GoalIntent::On).unwrap();
    assert_eq!(status(&goal), "active");
    assert_eq!(state.intent, GoalIntent::On);
    assert_eq!(state.state, GoalDisplay::On);
}

#[tokio::test(flavor = "multi_thread")]
async fn toggling_on_an_idle_job_waits_on_the_job_rather_than_running() {
    let (orch, _db) = goal_env("idle", "codex").await;
    let goal = register_codex(&orch, "r", "paused");
    record_goal_intent(&orch, "j", GoalIntent::Off).unwrap();

    let state = set_job_goal_intent(&orch, "j", GoalIntent::On).unwrap();
    assert_eq!(status(&goal), "paused");
    assert_eq!(state.state, GoalDisplay::Waiting);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unattributed_pause_reads_as_unknown_never_as_off() {
    let (orch, _db) = goal_env("running", "codex").await;
    register_codex(&orch, "r", "paused");
    let state = job_goal_state(&orch, "j").unwrap();
    assert_eq!(state.intent, GoalIntent::On);
    assert_eq!(state.state, GoalDisplay::Unknown);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_toggle_is_hidden_for_claude_sessions_and_standing_threads() {
    let (orch, _db) = goal_env("running", "claude").await;
    assert!(!job_goal_state(&orch, "j").unwrap().visible);

    let (orch, db) = goal_env("running", "codex").await;
    db.execute_batch(
        "INSERT INTO threads(id,project_id,name,created_at,updated_at)
           VALUES('thread-1','p','thread',1,1);
         UPDATE jobs SET thread_id='thread-1', uri_segment='thread' WHERE id='j';",
    )
    .await
    .unwrap();
    assert!(!job_goal_state(&orch, "j").unwrap().visible);
}

#[tokio::test(flavor = "multi_thread")]
async fn operator_stop_turns_the_goal_off() {
    let (orch, _db) = goal_env("running", "codex").await;
    let goal = register_codex(&orch, "r", "active");
    orch.process_state.set_current_turn_id("r", Some("t"));

    cairn_core::internal::orchestrator::lifecycle::operator_stop_job(
        &orch,
        "j",
        cairn_core::internal::orchestrator::lifecycle::StopOrigin::StopButton,
    )
    .unwrap();

    assert_eq!(goal_intent_for_job(&orch, "j").unwrap(), GoalIntent::Off);
    assert_eq!(status(&goal), "paused");
}
