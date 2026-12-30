use cairn_core::internal::execution::delegation::runtime::spawn::journal_replay_testing::*;
use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_testing::*;
use cairn_core::internal::execution::delegation::runtime::spawn::*;
use cairn_core::internal::execution::delegation::SpawnTaskPacketsInput;
use cairn_core::internal::orchestrator::Orchestrator;
use std::time::Duration;

mod replaced_task {
    pub use cairn_core::internal::agent_process::completion::ClaudeTurnOutcome;
    pub use cairn_core::internal::execution::delegation::runtime::return_followup_tests::{
        on_blocking_thread, write_return, RETURNED,
    };
    pub use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_tests::{
        await_successor, delivered_tool_result, spawn_and_park, successor_count,
    };
    pub use cairn_core::internal::orchestrator::lifecycle::{
        apply_claude_turn_completion, finalize_run, ClaudeTurnContext,
    };
    pub use cairn_core::messages::replacement_lifecycle_tests as replacement;
    pub use cairn_core::models::RunStatus;
    pub use cairn_core::runs::queries::restart_resume_tests::{
        install_recording_backend, seed_session_and_run, seed_turn,
    };
}

#[tokio::test]
async fn a_task_delegates_a_grandchild_under_itself_on_its_branch() {
    let (orch, executor) = parent_fixture("nested-delegation.db").await;
    orch.db
        .local
        .execute_script(
            "UPDATE jobs SET branch='agent/prj-7-builder' WHERE id='j-parent';
             INSERT INTO jobs(id,execution_id,project_id,issue_id,parent_job_id,status,uri_segment,
                              node_name,agent_config_id,branch,created_at,updated_at)
               VALUES('j-task','e','p','i','j-parent','running','bound-final','bound-final',
                      'Explore','agent/prj-7-builder',2,2);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-task','j-task','codex','task-thread','open',1,2,2);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-task','j-task','i','p','session-task','live','resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('TT1','session-task','run-task','j-task',1,'running','initial',2,2,2);
             UPDATE jobs SET current_session_id='session-task', current_turn_id='TT1'
              WHERE id='j-task';",
        )
        .await
        .unwrap();

    let outcome = spawn_task_packets_within(
        &orch,
        SpawnTaskPacketsInput {
            run_id: Some("run-task"),
            model_facing: true,
            cwd: "/tmp",
            payloads: &[explore_payload("budgeted reminder")],
            parent_tool_use_id: Some("tool-write"),
            background: true,
        },
        Duration::from_millis(50),
    )
    .await;

    assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
    let [task] = outcome.spawned.as_slice() else {
        panic!("one grandchild: {:?}", outcome.spawned);
    };
    let nested = "cairn://p/prj/7/1/builder/task/bound-final/task/budgeted-reminder";
    assert_eq!(task.task_uri.as_deref(), Some(nested));
    assert_eq!(
        text(
            &orch,
            &format!(
                "SELECT parent_job_id || ' ' || branch FROM jobs WHERE id = '{}'",
                task.job_id
            )
        )
        .await
        .as_deref(),
        Some("j-task agent/prj-7-builder"),
        "the grandchild is the task's child, on the task's branch"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        1,
        "the node gained no child of its own"
    );
    assert_eq!(*executor.started.lock().unwrap(), vec![task.job_id.clone()]);
    assert_eq!(
        cairn_core_base::jobs::queries::home_uri_for_job(&orch.db.local, &task.job_id)
            .await
            .unwrap()
            .as_deref(),
        Some(nested)
    );
    assert_eq!(
        cairn_core_base::jobs::queries::job_id_for_node_coordinate(
            &orch.db.local,
            "prj",
            7,
            1,
            "builder",
            Some("bound-final/task/budgeted-reminder"),
        )
        .await
        .unwrap(),
        Some(task.job_id.clone())
    );

    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        cwd: String::new(),
        run_id: Some("run-task".to_string()),
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        thread_id: None,
        origin: None,
        callback_id: None,
    };
    let collection =
        cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db,
            &request,
            "cairn:~/tasks",
        )
        .await
        .unwrap();
    assert_eq!(
        collection,
        "cairn://p/prj/7/1/builder/task/bound-final/tasks"
    );
    let listing = cairn_resources::testing::read_cairn_resource(&orch, &request, &collection).await;
    assert!(
        listing.contains(&format!("{nested}/chat")),
        "the task's collection lists its child at the nested address: {listing}"
    );
}

#[tokio::test]
async fn blocking_write_envelope_preserves_journal_replay_without_spawning() {
    let (orch, db) = orch_with_db().await;
    seed_workflow_run(&db).await;
    let prompt = "replay through the write handler";
    let before = job_count(&db).await;
    for (ordinal, status, stored, expected) in [
        (
            0,
            cairn_core::workflow_journal::JournalStatus::Success,
            Some(r#"{"failures":[{"error":"artifact data, not a host failure"}]}"#),
            r#"{"failures":[{"error":"artifact data, not a host failure"}]}"#,
        ),
        (
            1,
            cairn_core::workflow_journal::JournalStatus::Failure,
            None,
            CALL_FAILED_SENTINEL,
        ),
    ] {
        cairn_core::workflow_journal::store_entry(
            &db,
            "wf-run",
            ordinal,
            &cairn_core::workflow_journal::hash_prompt(prompt),
            stored,
            status,
        )
        .await
        .unwrap();
        let request = cairn_core::internal::callback::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/p".to_string(),
            run_id: Some("wf-run".to_string()),
            tool: "write".to_string(),
            tool_use_id: None,
            payload: serde_json::json!({
                "changes": [{
                    "target": "cairn://p/prj/7/1/flow/agent-calls",
                    "mode": "append",
                    "payload": { "prompt": prompt, "background": true, "ordinal": ordinal }
                }]
            }),
            origin: None,
            callback_id: None,
        };
        let result = cairn_mcp::handlers::write::handle_write(&orch, &request).await;
        let report: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert!(report.get("failures").is_none(), "{result}");
        let text = report["blocking"]["text"]
            .as_str()
            .expect("host blocking marker");
        let encoded = text
            .lines()
            .find_map(|line| line.strip_prefix(CALL_MEMO_RESULT_PREFIX))
            .expect("journal replay marker");
        assert_eq!(
            serde_json::from_str::<String>(encoded.trim()).unwrap(),
            expected
        );
        assert_eq!(job_count(&db).await, before, "a replay must not spawn");
    }
}

async fn write_tasks(
    orch: &Orchestrator,
    tool_use_id: &str,
    task: serde_json::Value,
) -> serde_json::Value {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some("run-parent".to_string()),
        tool: "write".to_string(),
        tool_use_id: Some(tool_use_id.to_string()),
        payload: serde_json::json!({
            "changes": [{
                "target": "cairn://p/prj/7/1/builder/tasks",
                "mode": "append",
                "payload": task
            }]
        }),
        origin: None,
        callback_id: None,
    };
    let result = cairn_mcp::handlers::write::handle_write(orch, &request).await;
    serde_json::Deserializer::from_str(&result)
        .into_iter::<serde_json::Value>()
        .next()
        .unwrap_or_else(|| panic!("no report: {result}"))
        .unwrap_or_else(|error| panic!("{error}: {result}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn task_appends_record_frozen_skill_choices_and_refuse_invalid_inputs() {
    let (orch, _) = parent_fixture("task-skill-admission.db").await;
    std::fs::write(
        orch.config_dir.join("agents/build.md"),
        "---\nname: Build\ndescription: Writes code\n---\n\nBuild it.\n",
    )
    .unwrap();
    let skill = orch.config_dir.join("skills/task-fixture");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: Fixture\ndescription: A task skill\n---\n\nFrozen task body.\n",
    )
    .unwrap();
    let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
    let packets = "SELECT COUNT(*) FROM delegated_packets";
    let task = |role: &str, title: &str, skills: Option<serde_json::Value>| {
        let mut payload = serde_json::json!({
            "subagentType": role,
            "description": title,
            "prompt": "Return the result.",
            "background": true
        });
        if let Some(skills) = skills {
            payload["skills"] = skills;
        }
        payload
    };

    for (index, names) in [
        serde_json::json!(["no-such-task-fixture"]),
        serde_json::json!(["../task-fixture"]),
        serde_json::json!(["task-fixture", "task-fixture"]),
    ]
    .into_iter()
    .enumerate()
    {
        let report = write_tasks(
            &orch,
            &format!("invalid-skills-{index}"),
            task("Explore", "invalid task skills", Some(names)),
        )
        .await;
        assert!(report["failures"].is_array(), "{report}");
    }
    assert_eq!(count(&orch, jobs).await, 0);
    assert_eq!(count(&orch, packets).await, 0);

    let report = write_tasks(&orch, "legacy", task("Explore", "legacy", None)).await;
    assert!(report.get("failures").is_none(), "{report}");
    orch.db.local.execute_script(
        r#"UPDATE executions SET resolved = '{"path":"declarative","allocator_version":"fixture","skills_pinned":[],"deliver":"none","plan":false,"review":false,"team":false,"models":[],"skills":[],"review_rounds":0,"source":{"deliver":"explicit","plan":"explicit","review":"explicit","team":"explicit","models":"explicit","skills":"explicit"}}',
          requested = '{}' WHERE id = 'e';"#,
    )
    .await
    .unwrap();

    let mut frozen = Vec::new();
    for (role, title, skills, expected) in [
        ("Build", "inherit", None, "inherit_execution"),
        (
            "Build",
            "clear",
            Some(serde_json::json!([])),
            "explicit_empty",
        ),
        (
            "Build",
            "replace",
            Some(serde_json::json!(["task-fixture"])),
            "explicit",
        ),
        ("Explore", "omit", None, "omitted_none"),
        (
            "Explore",
            "specify",
            Some(serde_json::json!(["task-fixture"])),
            "explicit",
        ),
    ] {
        if title == "specify" {
            std::fs::write(
                skill.join("SKILL.md"),
                "---\nname: Fixture\ndescription: A task skill\n---\n\nSecond task body.\n",
            )
            .unwrap();
        }
        let report = write_tasks(&orch, title, task(role, title, skills)).await;
        assert!(report.get("failures").is_none(), "{report}");
        let packet = text(&orch, &format!(
            "SELECT json_extract(spec, '$.taskSkills') FROM delegated_packets WHERE json_extract(spec, '$.title') = '{title}'",
        )).await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&packet).unwrap();
        assert_eq!(packet["kind"], expected);
        let snapshot = text(&orch, "SELECT snapshot FROM executions WHERE id = 'e'")
            .await
            .unwrap();
        let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
        let job_id = report["applied"][0]["data"]["jobId"].as_str().unwrap();
        let node_id = text(
            &orch,
            &format!("SELECT recipe_node_id FROM jobs WHERE id = '{job_id}'"),
        )
        .await
        .unwrap();
        assert_eq!(snapshot["taskSkills"][node_id], packet);
        if expected == "explicit" {
            let bytes: Vec<u8> = serde_json::from_value(
                packet["packages"]["task-fixture"]["files"]["SKILL.md"].clone(),
            )
            .unwrap();
            let expected_body = if title == "replace" {
                "Frozen task body."
            } else {
                "Second task body."
            };
            assert!(String::from_utf8_lossy(&bytes).contains(expected_body));
            let revision = packet["pins"]["task-fixture"]["revision"]
                .as_str()
                .unwrap()
                .to_owned();
            frozen.push((job_id.to_owned(), revision, bytes));
        }
    }
    std::fs::remove_file(skill.join("SKILL.md")).unwrap();
    assert_eq!(frozen.len(), 2);
    assert_ne!(frozen[0].1, frozen[1].1);
    for (job_id, revision, bytes) in frozen {
        let (pin, package) = cairn_core::execution::jobs::snapshots::pinned_skill_for_job(
            &orch.db.local,
            &job_id,
            "task-fixture",
        )
        .await
        .unwrap()
        .expect("task's frozen package remains readable after source removal");
        assert_eq!(pin.revision, revision);
        assert_eq!(package.files["SKILL.md"], bytes);
    }
    assert_eq!(count(&orch, jobs).await, 6);
    assert_eq!(count(&orch, packets).await, 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn background_spawn_report_lists_waiting_task_and_redelivery_replays_it() {
    let (orch, _executor) = parent_fixture("background-waiting-report.db").await;
    let task = serde_json::json!({
        "subagentType": "Explore",
        "description": "map the fleet",
        "prompt": "Trace how executors are placed.",
        "runInBackground": true
    });

    let report = write_tasks(&orch, "tool-bg", task.clone()).await;
    assert!(report.get("failures").is_none(), "{report}");
    let applied = &report["applied"][0];
    assert_eq!(applied["index"], 0, "{report}");
    assert_eq!(applied["kind"], "resource");
    assert_eq!(
        applied["data"]["launch"]["state"], "waiting_to_start",
        "{report}"
    );
    assert_eq!(applied["data"]["launch"]["stage"], "preparing", "{report}");
    let task_uri = applied["data"]["taskUri"]
        .as_str()
        .expect("task URI")
        .to_string();
    assert!(
        task_uri.starts_with("cairn://p/prj/7/1/builder/task/"),
        "{task_uri}"
    );
    let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
    assert_eq!(count(&orch, jobs).await, 1);
    let ledger = text(
        &orch,
        "SELECT report FROM write_replay_ledger WHERE run_id = 'run-parent' AND tool_use_id = 'tool-bg'",
    )
    .await
    .expect("the write is recorded for replay");
    assert!(ledger.contains(&task_uri), "{ledger}");

    let replay = write_tasks(&orch, "tool-bg", task).await;
    assert!(replay.get("replayed").is_some(), "{replay}");
    assert_eq!(replay["applied"], report["applied"]);
    assert_eq!(count(&orch, jobs).await, 1, "a redelivery creates nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spawned_task_is_linked_to_the_call_its_write_is_recorded_under() {
    let (orch, _executor) = parent_fixture("task-parent-identity.db").await;
    let task = serde_json::json!({
        "subagentType": "Explore",
        "description": "map the fleet",
        "prompt": "Trace how executors are placed.",
        "runInBackground": true
    });
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("session-parent"),
        Some("j-parent"),
    );
    handle.begin_turn("T1");
    orch.process_state
        .register_process("run-parent".into(), handle)
        .unwrap();
    let input = serde_json::json!({
        "changes": [{
            "target": "cairn://p/prj/7/1/builder/tasks",
            "mode": "append",
            "payload": task
        }]
    });
    let data = serde_json::json!({
        "toolUses": [{"id": "transcript-call", "name": "write", "input": input}]
    })
    .to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO events (id, run_id, turn_id, event_type, data, timestamp, sequence, created_at)
             VALUES ('ev-write', 'run-parent', 'T1', 'assistant', ?1, 1, 1, 1)",
            cairn_db::turso::params![data],
        )
        .await
        .unwrap();

    let report = write_tasks(&orch, "carried-call", task).await;

    assert!(report.get("failures").is_none(), "{report}");
    let ledger = text(
        &orch,
        "SELECT group_concat(tool_use_id) FROM write_replay_ledger WHERE run_id = 'run-parent'",
    )
    .await;
    assert_eq!(ledger.as_deref(), Some("transcript-call"));
    assert_eq!(
        text(
            &orch,
            "SELECT group_concat(parent_tool_use_id) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        ledger,
        "one delivery, one identity"
    );
}

#[tokio::test]
async fn a_task_append_that_creates_no_child_is_a_failure() {
    let (orch, _executor) = parent_fixture("append-no-child.db").await;
    let report = write_tasks(
        &orch,
        "tool-ghost",
        serde_json::json!({
            "subagentType": "Nonexistent",
            "description": "ghost",
            "prompt": "Do not spawn"
        }),
    )
    .await;
    assert_eq!(report["applied"], serde_json::json!([]), "{report}");
    assert!(report.get("blocking").is_none(), "{report}");
    assert_eq!(report["failures"][0]["index"], 0);
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM delegated_packets WHERE execution_id = 'e'"
        )
        .await,
        0
    );
}

fn parent_resumes(
    requests: &std::sync::Mutex<Vec<serde_json::Value>>,
    prompts: &std::sync::Mutex<Vec<String>>,
) -> usize {
    let warm = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "turn/start")
        .count();
    warm + replaced_task::replacement::occurrences(
        &prompts.lock().unwrap(),
        replaced_task::RETURNED,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_task_message_resumes_the_parked_parent_once() {
    use replaced_task::*;
    let (orch, child, requests) = spawn_and_park("replaced-task-parent-once.db").await;
    let (prompts, _starts, _backend) = install_recording_backend(&orch);
    let db = orch.db.local.clone();
    let packet_sql = format!(
        "SELECT id || '|' || parent_turn_id || '|' || result_artifact_job_id || '|' || status
           FROM delegated_packets WHERE result_artifact_job_id = '{child}'"
    );
    let packet = text(&orch, &packet_sql).await.expect("the task's packet");
    let home = cairn_core_base::jobs::queries::home_uri_for_job(&db, &child)
        .await
        .unwrap()
        .expect("the task's address");

    seed_session_and_run(&db, &child).await;
    let (run, session, turn) = (
        format!("r-{child}"),
        format!("s-{child}"),
        format!("turn-{child}"),
    );
    seed_turn(
        &db,
        &turn,
        &child,
        Some(&run),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    db.execute_script(format!(
        "UPDATE jobs SET status='running', started_at=10, model='opus', current_session_id='{session}'
          WHERE id='{child}'"
    ))
    .await
    .unwrap();
    replacement::answer_operator_message(&orch, &db, &child, &run, &session, &turn).await;
    let resumes_before = parent_resumes(&requests, &prompts);

    let request = replacement::edit_request(&orch, &child, "edit-task").await;
    let outcome = replacement::replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(
        outcome.stage,
        replacement::ReplacementStage::Installed,
        "{outcome:?}"
    );
    let installed = replacement::operations(&db, &child).await.remove(0);
    replacement::assert_adopted_once(&db, &prompts, &child, &installed).await;
    let new_run = installed.new_run_id.clone().unwrap();
    let new_session = installed.new_session_id.clone().unwrap();

    let status = text(
        &orch,
        &format!("SELECT status FROM jobs WHERE id='{child}'"),
    )
    .await
    .unwrap();
    assert!(
        !matches!(status.as_str(), "complete" | "failed" | "cancelled"),
        "the stop and install leave the task unsettled: {status}"
    );
    assert_eq!(
        text(&orch, &packet_sql).await.as_deref(),
        Some(packet.as_str())
    );
    assert_eq!(successor_count(&orch).await, 0, "the parent is not woken");
    assert_eq!(
        text(
            &orch,
            "SELECT state || '/' || yield_reason FROM turns WHERE id = 'T1'"
        )
        .await
        .as_deref(),
        Some("yielded/dependency_wait"),
        "the parent is still parked on the task"
    );
    let spawning_call_results = "SELECT COUNT(*) FROM events WHERE run_id='run-parent' \
         AND event_type='tool_result' AND json_extract(data,'$.toolUseId')='tool-write'";
    assert_eq!(count(&orch, spawning_call_results).await, 0);
    assert_eq!(parent_resumes(&requests, &prompts), resumes_before);

    write_return(&orch, &child, RETURNED).await;
    let (ending_run, ending_session) = (new_run.clone(), new_session.clone());
    on_blocking_thread(&orch, move |orch| {
        apply_claude_turn_completion(
            orch,
            &orch.services.emitter,
            &ending_run,
            Some(&ending_session),
            ClaudeTurnOutcome::Completed,
            ClaudeTurnContext {
                terminal_tool_completed: false,
                terminal_interrupt_ack_pending: false,
            },
        );
    })
    .await;
    await_successor(&orch).await;
    let result = delivered_tool_result(&orch)
        .await
        .expect("the spawning call is answered");
    assert!(result.contains(RETURNED), "{result}");

    let (again, again_run) = (child.clone(), new_run.clone());
    on_blocking_thread(&orch, move |orch| {
        cairn_core::internal::resume_parent_after_task_completion(orch, &again).unwrap();
        finalize_run(orch, &again_run, RunStatus::Exited);
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(successor_count(&orch).await, 1, "one dependency unblock");
    assert_eq!(count(&orch, spawning_call_results).await, 1, "one result");
    assert_eq!(
        parent_resumes(&requests, &prompts),
        resumes_before + 1,
        "the parent resumes once"
    );
    let settled = text(&orch, &packet_sql).await.unwrap();
    let (identity, _) = packet.rsplit_once('|').unwrap();
    assert!(
        settled.starts_with(&format!("{identity}|")),
        "the same packet, anchor and task: {settled} vs {packet}"
    );
    assert_eq!(
        cairn_core_base::jobs::queries::home_uri_for_job(&db, &child)
            .await
            .unwrap()
            .as_deref(),
        Some(home.as_str()),
        "the task keeps its address across the replacement"
    );
}

mod restart_park {
    use super::{count, text, Duration, Orchestrator};
    use cairn_core::internal::execution::delegation::runtime::resume::resume_stranded_markers;
    use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_tests::{
        await_successor, boot_recovery, delivered_tool_result, fail_next_parent_resume_prepare,
        spawn_and_park, stored_tool_result, strand_marker_with_dead_park_claim, successor_count,
    };
    use cairn_core::internal::runs::queries::resume_owed_restart_turns;

    async fn await_park_delivery(orch: &Orchestrator) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while text(
                orch,
                "SELECT CAST(delivered_at AS TEXT) FROM task_parks WHERE id = 'park-cut'",
            )
            .await
            .is_none()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the answer is recorded as delivered");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_park_whose_wake_was_lost_answers_the_parked_parent_once() {
        let (orch, child, _requests) = spawn_and_park("restart-park-lost-wake.db").await;
        orch.db
            .local
            .execute_script(format!(
                "INSERT OR IGNORE INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('session-cut','{child}','codex','open',1,3,3);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,exit_reason,start_mode,
                                  created_at,started_at,updated_at)
                   VALUES('run-cut','{child}','i','p','session-cut','exited','runner_shutdown','fresh',3,3,4);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,
                                   created_at,started_at,ended_at,updated_at)
                   VALUES('turn-cut','session-cut','run-cut','{child}',1,'interrupted','initial',
                          'host_restart',3,3,4,4);
                 UPDATE jobs SET status='pending', started_at=3, current_session_id='session-cut',
                        current_turn_id='turn-cut' WHERE id='{child}';
                 INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
                   VALUES('given-up-cut','run-cut','session-cut','turn-cut',1,5,
                          'system:restart_resume_given_up',
                          '{{\"eventType\":\"system:restart_resume_given_up\",\"raw\":{{\"reason\":\"no executor could place it\",\"attempts\":10,\"permanent\":false}}}}',
                          5);
                 INSERT INTO cut_resume_ledger(source_event_id,turn_id,created_at,timestamp,sequence,
                                               source_rowid,kind,reason,permanent,reported_attempts)
                   SELECT id,turn_id,created_at,timestamp,sequence,rowid,'give_up',
                          'no executor could place it',0,10
                     FROM events WHERE id = 'given-up-cut';
                 INSERT INTO task_parks(id,job_id,turn_id,parked_at,cause,reason)
                   VALUES('park-cut','{child}','turn-cut',5,'restart_resume_given_up',
                          'no executor could place it');"
            ))
            .await
            .unwrap();
        let pass = |now: i64| {
            let orch = orch.clone();
            async move {
                tokio::task::spawn_blocking(move || resume_owed_restart_turns(&orch, now))
                    .await
                    .unwrap()
            }
        };
        let told = "SELECT COUNT(*) FROM events WHERE turn_id = 'turn-cut'
                     AND event_type = 'system:restart_resume_told'";

        pass(1_000).await;
        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(
            delivered.contains("cut off, and Cairn gave up resuming it")
                && delivered.contains("no executor could place it"),
            "{delivered}"
        );
        assert!(
            text(
                &orch,
                "SELECT CAST(reported_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
            )
            .await
            .is_some(),
            "the park is reported"
        );

        await_park_delivery(&orch).await;
        pass(1_030).await;
        assert_eq!(count(&orch, told).await, 1, "the delivery is told");

        pass(1_060).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count(&orch, told).await, 1, "told exactly once");
        assert_eq!(successor_count(&orch).await, 1, "one answer");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_park_claimed_by_a_dead_process_is_answered_once() {
        let (orch, child, _requests) = spawn_and_park("park-dead-claim.db").await;
        orch.db
            .local
            .execute_script(format!(
                "INSERT OR IGNORE INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('session-cut','{child}','codex','open',1,3,3);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,exit_reason,start_mode,
                                  created_at,started_at,updated_at)
                   VALUES('run-cut','{child}','i','p','session-cut','exited','runner_shutdown','fresh',3,3,4);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,
                                   created_at,started_at,ended_at,updated_at)
                   VALUES('turn-cut','session-cut','run-cut','{child}',1,'interrupted','initial',
                          'host_restart',3,3,4,4);
                 UPDATE jobs SET status='pending', started_at=3, current_session_id='session-cut',
                        current_turn_id='turn-cut' WHERE id='{child}';
                 INSERT INTO task_parks(id,job_id,turn_id,parked_at,cause,reason,reported_at,
                                        report_claimant)
                   VALUES('park-cut','{child}','turn-cut',5,'restart_resume_given_up',
                          'no executor could place it',6,'a-process-that-died');"
            ))
            .await
            .unwrap();
        let sweep = || {
            let orch = orch.clone();
            async move { boot_recovery(&orch).await.1 }
        };

        assert_eq!(sweep().await, 1, "the dead claim's task is woken again");
        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(
            delivered.contains("cut off, and Cairn gave up resuming it")
                && delivered.contains("no executor could place it"),
            "{delivered}"
        );
        await_park_delivery(&orch).await;

        assert_eq!(sweep().await, 0, "a delivered park is never answered again");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(successor_count(&orch).await, 1, "exactly one answer");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resume_marker_a_dead_process_committed_is_answered_once() {
        let (orch, child, _requests) = spawn_and_park("park-dead-marker.db").await;
        strand_marker_with_dead_park_claim(&orch, &child).await;

        let (adopted, _) = boot_recovery(&orch).await;
        assert_eq!(adopted, 1, "the stranded marker is adopted");
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(
            delivered.contains("cut off, and Cairn gave up resuming it")
                && delivered.contains("no executor could place it"),
            "{delivered}"
        );
        await_park_delivery(&orch).await;

        assert_eq!(
            boot_recovery(&orch).await,
            (0, 0),
            "a delivered answer is never recovered again"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            successor_count(&orch).await,
            1,
            "one marker, never re-claimed"
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
                 AND json_extract(data,'$.toolUseId')='tool-write'"
            )
            .await,
            1,
            "exactly one answer"
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resume_that_fails_to_prepare_once_is_answered_by_the_next_sweep() {
        let (orch, child, _requests) = spawn_and_park("park-prepare-fails.db").await;
        strand_marker_with_dead_park_claim(&orch, &child).await;
        let sweep = || {
            let orch = orch.clone();
            async move {
                tokio::task::spawn_blocking(move || resume_stranded_markers(&orch))
                    .await
                    .unwrap()
            }
        };

        fail_next_parent_resume_prepare(&orch);
        assert_eq!(sweep().await, 1, "the marker is attempted");
        assert!(stored_tool_result(&orch).await.is_none());
        assert_eq!(
            text(
                &orch,
                "SELECT COALESCE(end_reason, 'owed') FROM turns WHERE id = 'marker-cut'"
            )
            .await
            .as_deref(),
            Some("owed"),
            "a failed preparation never retires the marker"
        );
        assert!(
            text(
                &orch,
                "SELECT CAST(delivered_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
            )
            .await
            .is_none(),
            "nothing is recorded delivered"
        );

        assert_eq!(sweep().await, 1, "the next sweep adopts it again");
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(
            delivered.contains("cut off, and Cairn gave up resuming it")
                && delivered.contains("no executor could place it"),
            "{delivered}"
        );
        await_park_delivery(&orch).await;
        assert_eq!(sweep().await, 0, "nothing is owed once it launched");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
                 AND json_extract(data,'$.toolUseId')='tool-write'"
            )
            .await,
            1,
            "exactly one answer"
        );
    }
}

mod launch_failure {
    use super::{count, text};
    use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_tests::{
        await_successor, delivered_tool_result, exhaust_launch_admission,
        outlived_spawning_turn_delivers_by_notice, spawn_and_park, successor_count,
    };
    use cairn_core::internal::execution::jobs::mark_job_start_failed;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_failure_of_a_never_started_child_reaches_its_parent() {
        for settles_inside_budget in [false, true] {
            outlived_spawning_turn_delivers_by_notice(settles_inside_budget).await;
        }

        let (orch, child, _requests) = spawn_and_park("unstarted-child-start-failure.db").await;
        assert_eq!(
            count(
                &orch,
                &format!("SELECT COUNT(*) FROM runs WHERE job_id = '{child}'")
            )
            .await,
            0,
            "the child never had a run"
        );

        mark_job_start_failed(
            &orch,
            &orch.db.local,
            &child,
            "branch preparation failed: store unavailable",
            true,
        )
        .await;

        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the wake delivers the failure to the spawning call");
        assert!(delivered.contains("failed"), "{delivered}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_launch_refused_through_every_attempt_fails_and_answers_the_parent() {
        let (orch, child, _requests) = spawn_and_park("refused-admission-exhausted.db").await;
        exhaust_launch_admission(&orch, &child);

        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the wake delivers the failure to the spawning call");
        assert!(delivered.contains("failed"), "{delivered}");
        assert_eq!(
            text(
                &orch,
                &format!("SELECT status FROM jobs WHERE id = '{child}'")
            )
            .await
            .as_deref(),
            Some("failed")
        );
        let reason = text(
            &orch,
            &format!("SELECT error_message FROM runs WHERE job_id = '{child}'"),
        )
        .await
        .unwrap_or_default();
        assert!(
            reason.contains("its launch was never admitted: 1 attempts were refused")
                && reason.contains("this launch waited 30 s"),
            "{reason}"
        );
        assert!(
            delivered.contains("infrastructure failure, not a failure of the task's own work")
                && delivered.contains("its launch was never admitted: 1 attempts were refused")
                && delivered.contains("Read it at cairn://p/prj/7/1/builder/task/"),
            "{delivered}"
        );
        assert!(orch.launch_admission_waits.get(&child).is_none());
    }
}
