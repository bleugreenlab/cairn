use cairn_core::config::agents as config_agents;
use cairn_core::execution::delegation::runtime::common::testing::{
    lookup_run_context, prepare_task_packet,
};
use cairn_core::execution::delegation::runtime::common::ParentRunContext;
use cairn_core::execution::delegation::runtime::results::task_has_settled;
use cairn_core::execution::delegation::runtime::spawn::testing::{
    classify_packet_launch, resolve_task_agent_config,
};
use cairn_core::execution::delegation::runtime::spawn::unstarted_child_tests::*;
use cairn_core::execution::delegation::runtime::spawn::*;
use cairn_core::execution::delegation::{DelegatedTaskPayload, SpawnTaskPacketsInput};
use cairn_core::execution::jobs::calls::prepare_call_run;
use cairn_core::execution::jobs::CreateCallRunInput;
use cairn_core_base::library_roots;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
async fn system_workers_are_not_delegable_or_advertised() {
    use cairn_config::library::{test_support, LibraryKind};
    let (orch, _executor) = parent_fixture("system-workers-not-delegable.db").await;
    crate::execution::arm(&orch);
    test_support::install_pack_lock(&orch.config_dir, "core", &[]);
    let core = test_support::pack_root(&orch.config_dir, "core");
    let parent = ParentRunContext {
        run_id: "run-parent".into(),
        job_id: "j-parent".into(),
        execution_id: Some("e".into()),
        project_id: "p".into(),
        project_key: "prj".into(),
    };
    let mut payload = explore_payload("Read the code");
    let id = "inference-profiler";
    let name = "Inference Profiler";
    test_support::write_item(
        &core,
        LibraryKind::Agent,
        id,
        &format!("---\nname: {name}\ndescription: System worker\nsystem: true\n---\nCore worker"),
    );
    for reference in [
        id.into(),
        name.into(),
        format!("cairn://packs/core/agents/{id}"),
    ] {
        payload.subagent_type = reference;
        let task = resolve_task_agent_config(&orch, &parent, None, &payload)
            .await
            .map(|_| ());
        let call = prepare_call_run(
            &orch,
            CreateCallRunInput {
                parent_job_id: parent.job_id.clone(),
                execution_id: parent.execution_id.clone(),
                subagent_type: payload.subagent_type.clone(),
                description: payload.description.clone(),
                prompt: payload.prompt.clone(),
                models: None,
                output_contract:
                    cairn_core::execution::delegation::resolve_delegated_output_contract(None)
                        .unwrap(),
                branch_policy: Default::default(),
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
                workflow_journal_link: None,
            },
        )
        .map(|_| ());
        let child = cairn_core::execution::jobs::create_child_task(
            &orch,
            cairn_core::execution::jobs::CreateChildTaskInput {
                parent_job_id: parent.job_id.clone(),
                subagent_type: payload.subagent_type.clone(),
                description: payload.description.clone(),
                prompt: payload.prompt.clone(),
                models: None,
            },
        )
        .map(|_| ());
        for (path, result) in [("task", task), ("call", call), ("cross-node task", child)] {
            assert_eq!(
                result.unwrap_err(),
                format!("Agent '{id}' is a system agent and cannot be delegated to"),
                "{path}: {}",
                payload.subagent_type
            );
        }
    }
    let prompt = cairn_core::internal::orchestrator::session::current_prompt(
        &orch,
        &parent.run_id,
        None,
        None,
        None,
    )
    .unwrap();
    let text = prompt
        .segments
        .iter()
        .map(|segment| segment.text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("Available Agents"), "{text}");
    assert!(!text.contains("Inference Profiler"));
}

#[tokio::test(flavor = "multi_thread")]
async fn delegated_explore_uses_the_reading_prompt() {
    let (orch, _executor) = parent_fixture("explore-reading.db").await;
    crate::execution::arm(&orch);
    let parent = ParentRunContext {
        run_id: "run-parent".into(),
        job_id: "j-parent".into(),
        execution_id: Some("e".into()),
        project_id: "p".into(),
        project_key: "prj".into(),
    };
    for (id, name) in [("explore", "Explore"), ("pr-review", "PR Review")] {
        std::fs::write(
            orch.config_dir.join("agents").join(format!("{id}.md")),
            format!(
                "---\nname: {name}\ndescription: Reads code\nreadOnly: true\n---\nRead the code.\n"
            ),
        )
        .unwrap();
    }
    let cases = [
        ("Explore", "explore"),
        ("EXPLORE", "explore"),
        ("PR Review", "pr-review"),
    ];
    let payloads = cases.map(|(reference, _)| DelegatedTaskPayload {
        subagent_type: reference.into(),
        ..explore_payload(&format!("Read the code as {reference}"))
    });
    let has_authoring = |run_id: &str, agent: Option<&cairn_core::models::AgentConfig>| {
        cairn_core::internal::orchestrator::session::current_prompt(
            &orch, run_id, agent, None, None,
        )
        .unwrap()
        .segments
        .iter()
        .any(|segment| segment.text.contains("## Placing What You Learn"))
    };
    assert!(has_authoring(&parent.run_id, None));
    for (payload, (_, expected_id)) in payloads.iter().zip(cases) {
        let (agent, _, _) = resolve_task_agent_config(&orch, &parent, None, payload)
            .await
            .unwrap();
        assert_eq!(agent.id, expected_id);
        assert!(agent.read_only);
        assert!(has_authoring(&parent.run_id, Some(&agent)));
    }

    let outcome = spawn_task_packets_within(
        &orch,
        SpawnTaskPacketsInput {
            run_id: Some(&parent.run_id),
            cwd: "/tmp",
            payloads: &payloads,
            parent_tool_use_id: None,
            background: true,
            model_facing: false,
        },
        Duration::from_secs(10),
    )
    .await;
    assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
    assert_eq!(outcome.spawned.len(), cases.len());

    for (id, name) in [("explore", "Explore"), ("pr-review", "PR Review")] {
        std::fs::write(
                orch.config_dir.join("agents").join(format!("{id}.md")),
                format!("---\nname: {name}\ndescription: Edits code\nreadOnly: false\n---\nEdit the code.\n"),
            )
            .unwrap();
    }

    for (index, task) in outcome.spawned.iter().enumerate() {
        let run_id = format!("run-reader-{index}");
        orch.db
            .local
            .execute_script(format!(
                "INSERT INTO runs(id,job_id,issue_id,project_id,status,created_at,updated_at)
                       VALUES('{run_id}','{}','i','p','live',1,1);",
                task.job_id
            ))
            .await
            .unwrap();
        assert!(!has_authoring(&run_id, None), "{run_id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn task_admission_uses_retired_name_policy_after_custom_lookup() {
    let (orch, _) = parent_fixture("retired-task-agents.db").await;
    crate::execution::arm(&orch);
    for id in ["agent", "review"] {
        std::fs::write(
            orch.config_dir.join("agents").join(format!("{id}.md")),
            format!("---\nname: {id}\ndescription: Task fixture\n---\nTask instructions."),
        )
        .unwrap();
    }
    let cases = [
        ("Build", Ok("agent")),
        ("LEAD-BUILDER", Ok("agent")),
        ("PR Review", Ok("review")),
        ("lead", Err("addons: [\"team\"]")),
        ("TaskPlanner", Err("addons: [\"team\"]")),
        ("executor", Err("addons: [\"team\"]")),
        ("planner", Err("addons: [\"plan\"]")),
        ("plan", Err("use `explore`")),
        ("coordinator", Err("addons: [\"coordinate\"]")),
        ("debug", Err("use `agent`")),
        ("report", Err("deliver: \"report\"")),
        ("investigate", Err("skills: [\"investigate\"]")),
        (
            "Cairn Setup",
            Err("skills: [\"setup\", \"project-config\"]"),
        ),
        ("proctor", Err("Agent config not found")),
    ];
    for (name, expected) in cases {
        let payload = DelegatedTaskPayload {
            subagent_type: name.into(),
            ..explore_payload(name)
        };
        let outcome = spawn_task_packets_within(
            &orch,
            SpawnTaskPacketsInput {
                run_id: Some("run-parent"),
                cwd: "/tmp",
                payloads: &[payload],
                parent_tool_use_id: None,
                background: true,
                model_facing: false,
            },
            Duration::from_secs(10),
        )
        .await;
        match expected {
            Ok(id) => {
                assert!(outcome.refused.is_empty(), "{name}: {:?}", outcome.refused);
                let task = &outcome.spawned[0];
                assert_eq!(task.description.matches("Adjusted:").count(), 1);
                assert!(task.description.contains(&format!("now runs as '{id}'")));
                assert_eq!(
                    orch.db
                        .local
                        .query_opt_text(
                            "SELECT agent_config_id FROM jobs WHERE id = ?1",
                            (task.job_id.clone(),),
                        )
                        .await
                        .unwrap()
                        .as_deref(),
                    Some(id)
                );
            }
            Err(hint) => {
                assert!(outcome.spawned.is_empty());
                assert!(
                    outcome.refused[0].1.contains(hint),
                    "{name}: {:?}",
                    outcome.refused
                );
            }
        }
    }
    std::fs::write(
        orch.config_dir.join("agents/custom-build.md"),
        "---\nname: Build\ndescription: Custom task fixture\n---\nCustom instructions.",
    )
    .unwrap();
    let resolved = config_agents::resolve_delegate_launch(
        &library_roots::roots(&orch.config_dir, None),
        "Build",
    )
    .unwrap();
    assert_eq!(resolved.agent.id, "custom-build");
    assert!(resolved.adjustment.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pending_composer_steer_ends_a_task_wait_and_the_child_reports_once() {
    use cairn_core::messages::queued::{enqueue_async, Delivery};

    let (orch, executor) = parent_fixture("queued-steer-task.db").await;
    crate::execution::arm(&orch);
    let _process = register_parent_process(&orch);
    enqueue_async(
        &orch.db.local,
        "j-parent",
        "change of plan",
        Delivery::Steer,
    )
    .await
    .unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        spawn(
            &orch,
            &[explore_payload("map the fleet")],
            Duration::from_secs(60),
        ),
    )
    .await
    .expect("the pending steer releases the blocking append");
    assert!(outcome.refused.is_empty());
    let task = &outcome.spawned[0];
    let response = outcome.response.unwrap().result;
    assert!(response.contains("still running"), "{response}");
    assert!(response.contains("as a notice"), "{response}");
    assert_eq!(*executor.started.lock().unwrap(), vec![task.job_id.clone()]);
    assert_eq!(successor_count(&orch).await, 0);
    assert!(!task_has_settled(&orch.db.local, &task.job_id).await);

    exhaust_launch_admission(&orch, &task.job_id);
    let notices =
        "SELECT COUNT(*) FROM attention_pushes WHERE recipient='j-parent' AND key='tasks:T1:wait'";
    tokio::time::timeout(Duration::from_secs(10), async {
        while count(&orch, notices).await == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the dispatched child reports its result by notice");
    assert_eq!(count(&orch, notices).await, 1);
    assert_eq!(successor_count(&orch).await, 0);
}

#[tokio::test]
pub async fn an_unknown_agent_refuses_the_batch_and_creates_nothing() {
    let (orch, executor) = parent_fixture("unstarted-child-unknown.db").await;
    crate::execution::arm(&orch);
    let mut ghost = explore_payload("ghost");
    ghost.subagent_type = "Nonexistent".to_string();

    let outcome = spawn(
        &orch,
        &[explore_payload("real"), ghost],
        Duration::from_millis(200),
    )
    .await;

    assert!(outcome.response.is_none());
    assert!(outcome.spawned.is_empty());
    assert_eq!(outcome.refused.len(), 2);
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM delegated_packets WHERE execution_id = 'e'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        0
    );
    assert!(executor.started.lock().unwrap().is_empty());
}

#[tokio::test]
pub async fn a_partial_advancement_classifies_each_packet_by_whether_its_job_exists() {
    let (orch, _executor) = parent_fixture("partial-advancement.db").await;
    crate::execution::arm(&orch);
    let created = spawn_task_packets_within(
        &orch,
        SpawnTaskPacketsInput {
            run_id: Some("run-parent"),
            cwd: "/tmp",
            payloads: &[explore_payload("Explore")],
            parent_tool_use_id: Some("tool-write"),
            background: true,
            model_facing: true,
        },
        Duration::from_millis(200),
    )
    .await;
    let child = created.spawned[0].job_id.clone();
    let db = orch.db.local.clone();
    let packets = cairn_workflow::delegated_packets::list_db(&db, "e")
        .await
        .unwrap();
    let packet_a = packets[0].id.clone();
    let lost = cairn_core::models::DelegatedWorkPacket {
        read_only: None,
        id: "pkt-b".into(),
        title: "lost".into(),
        problem_statement: Some("lost".into()),
        status: cairn_core::models::DelegatedStatus::Pending,
        result_artifact_job_id: None,
        materialized_node_ids: vec![],
        ..packets[0].clone()
    };
    let unlinked = cairn_core::models::DelegatedWorkPacket {
        read_only: None,
        id: "pkt-c".into(),
        title: "unlinked".into(),
        status: cairn_core::models::DelegatedStatus::Materialized,
        materialized_node_ids: vec![
            "delegated-pkt-c-trigger".into(),
            "delegated-pkt-c-context".into(),
            "delegated-pkt-c-agent".into(),
        ],
        ..lost.clone()
    };
    for packet in [&lost, &unlinked] {
        cairn_workflow::delegated_packets::insert_db(&db, "e", packet)
            .await
            .unwrap();
    }
    db.execute_script(
            "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,recipe_node_id,created_at,updated_at)
               VALUES('j-c','e','p','i','running','j-c','Explore','j-parent','delegated-pkt-c-agent',5,5);
             INSERT INTO runs(id,job_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('run-c','j-c','i','p','starting',6,6);",
        )
        .await
        .unwrap();
    let problem = StartProblem::Advancement("snapshot write failed".to_string());
    let problem = &problem;
    let classify = |packet: String, title: &'static str| {
        let orch = orch.clone();
        async move {
            classify_packet_launch(&orch, &orch.db.local, "e", &packet, title, Some(problem)).await
        }
    };

    match classify(packet_a, "Explore").await {
        PacketLaunch::Created { job_id, launch, .. } => {
            assert_eq!(job_id, child);
            assert!(
                matches!(
                    &launch,
                    TaskLaunch::WaitingToStart {
                        stage: StartStage::Preparing,
                        detail: Some(detail),
                        ..
                    } if detail.contains("advancement reported an error after creating it")
                ),
                "{launch:?}"
            );
        }
        PacketLaunch::Refused(error) => panic!("a handed-off child was refused: {error}"),
    }
    assert_eq!(
        text(
            &orch,
            &format!("SELECT status FROM jobs WHERE id = '{child}'")
        )
        .await
        .as_deref(),
        Some("running"),
        "a child its runner may still start is not failed"
    );

    match classify("pkt-b".to_string(), "lost").await {
        PacketLaunch::Refused(error) => assert_eq!(
            error,
            "no child job was created for task 'lost' (packet pkt-b): advancement did not \
                 materialize it: snapshot write failed"
        ),
        PacketLaunch::Created { launch, .. } => panic!("refused expected, got {launch:?}"),
    }
    assert_eq!(
        text(
            &orch,
            "SELECT status FROM delegated_packets WHERE execution_id = 'e' AND id = 'pkt-b'"
        )
        .await
        .as_deref(),
        Some("failed"),
        "a refused packet is retired, not left for a later advancement to expand"
    );

    match classify("pkt-c".to_string(), "unlinked").await {
        PacketLaunch::Created { job_id, launch, .. } => {
            assert_eq!(job_id, "j-c");
            assert_eq!(
                launch,
                TaskLaunch::Started {
                    run_id: "run-c".to_string(),
                    admission: None,
                },
                "a child that already has a run is started, not failed"
            );
        }
        PacketLaunch::Refused(error) => panic!("created expected: {error}"),
    }
    assert_eq!(
            text(
                &orch,
                "SELECT result_artifact_job_id FROM delegated_packets WHERE execution_id = 'e' AND id = 'pkt-c'"
            )
            .await
            .as_deref(),
            Some("j-c")
        );
}

#[tokio::test]
pub async fn a_dispatch_failure_fails_only_the_children_it_failed_to_hand_over() {
    let (orch, _executor) = parent_fixture("dispatch-failure.db").await;
    crate::execution::arm(&orch);
    let created = spawn_task_packets_within(
        &orch,
        SpawnTaskPacketsInput {
            run_id: Some("run-parent"),
            cwd: "/tmp",
            payloads: &[explore_payload("first"), explore_payload("second")],
            parent_tool_use_id: Some("tool-write"),
            background: true,
            model_facing: true,
        },
        Duration::from_millis(200),
    )
    .await;
    assert_eq!(created.spawned.len(), 2, "{:?}", created.refused);
    let packets = cairn_workflow::delegated_packets::list_db(&orch.db.local, "e")
        .await
        .unwrap();
    let packet_of = |job: &str| {
        packets
            .iter()
            .find(|packet| packet.result_artifact_job_id.as_deref() == Some(job))
            .unwrap()
            .id
            .clone()
    };
    let (stranded, handed) = (
        created.spawned[0].job_id.clone(),
        created.spawned[1].job_id.clone(),
    );
    let problem = StartProblem::Dispatch {
        error: "No executor configured for 1 ready delegated jobs".to_string(),
        undispatched: [stranded.clone()].into_iter().collect(),
    };

    match classify_packet_launch(
        &orch,
        &orch.db.local,
        "e",
        &packet_of(&stranded),
        "first",
        Some(&problem),
    )
    .await
    {
        PacketLaunch::Refused(error) => assert!(
            error.contains("was created but could not be dispatched")
                && error.contains("it was marked failed"),
            "{error}"
        ),
        PacketLaunch::Created { launch, .. } => panic!("refused expected, got {launch:?}"),
    }
    assert_eq!(
        text(
            &orch,
            &format!("SELECT status FROM jobs WHERE id = '{stranded}'")
        )
        .await
        .as_deref(),
        Some("failed"),
        "a child nothing will start is not left pending"
    );

    match classify_packet_launch(
        &orch,
        &orch.db.local,
        "e",
        &packet_of(&handed),
        "second",
        Some(&problem),
    )
    .await
    {
        PacketLaunch::Created { launch, .. } => assert!(
            matches!(launch, TaskLaunch::WaitingToStart { .. }),
            "{launch:?}"
        ),
        PacketLaunch::Refused(error) => panic!("a handed-off sibling was refused: {error}"),
    }
    assert_ne!(
        text(
            &orch,
            &format!("SELECT status FROM jobs WHERE id = '{handed}'")
        )
        .await
        .as_deref(),
        Some("failed"),
        "a sibling this dispatch did not own is not failed"
    );
}

#[tokio::test]
pub async fn a_claim_stranded_by_a_failed_advancement_is_handed_to_its_runner() {
    let (orch, executor) = parent_fixture("stranded-claim-handed.db").await;
    crate::execution::arm(&orch);
    break_advancement_after_its_claim(&orch).await;

    let outcome = spawn_background(&orch, "map the fleet").await;

    assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
    let task = &outcome.spawned[0];
    assert!(
        matches!(
            &task.launch,
            TaskLaunch::WaitingToStart {
                stage: StartStage::Preparing,
                detail: Some(detail),
                ..
            } if detail.contains("advancement reported an error after creating it")
                && detail.contains("Action node has no valid config")
        ),
        "{:?}",
        task.launch
    );
    assert_eq!(
        *executor.started.lock().unwrap(),
        vec![task.job_id.clone()],
        "the claimed child was handed to the runner despite the advancement error"
    );
}

#[tokio::test]
pub async fn a_stranded_claim_whose_handover_fails_is_failed_and_reported() {
    let orch = parent_fixture_with("stranded-claim-refused.db", Arc::new(RefusingExecutor)).await;
    crate::execution::arm(&orch);
    break_advancement_after_its_claim(&orch).await;

    let outcome = spawn_background(&orch, "map the fleet").await;

    assert!(outcome.spawned.is_empty(), "{:?}", outcome.spawned);
    assert!(outcome.response.is_none());
    let (index, error) = &outcome.refused[0];
    assert_eq!(*index, 0);
    assert!(
        error.contains("was created but failed before it started")
            && error.contains("handing it to a runner failed: the runner refused the start"),
        "{error}"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT status FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await
        .as_deref(),
        Some("failed")
    );
}

#[tokio::test(flavor = "multi_thread")]
pub async fn a_failed_background_tasks_pushed_address_reads_its_failure_reason() {
    let (orch, _executor) = parent_fixture("background-failure-address.db").await;
    crate::execution::arm(&orch);
    let outcome = spawn_background(&orch, "map the fleet").await;
    let task = &outcome.spawned[0];
    let task_uri = task.task_uri.clone().expect("the task's address");
    exhaust_launch_admission(&orch, &task.job_id);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let push = loop {
        let pushes = cairn_core::internal::orchestrator::attention_push::list_pending(
            &orch.db.local,
            "j-parent",
        )
        .await
        .unwrap();
        if let Some(push) = pushes
            .into_iter()
            .find(|push| push.key.starts_with("tasks:"))
        {
            break push;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the spawner was never told its background task settled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(push.content_ref, task_uri);
}

#[tokio::test(flavor = "multi_thread")]
pub async fn advancement_reduction_waits_for_the_execution_snapshot_lock() {
    let (orch, _executor) = parent_fixture("reduction-lock.db").await;
    crate::execution::arm(&orch);
    let parent = ParentRunContext {
        run_id: "run-parent".into(),
        job_id: "j-parent".into(),
        execution_id: Some("e".into()),
        project_id: "p".into(),
        project_key: "prj".into(),
    };
    let payload = explore_payload("map the fleet");
    let (agent, _, _) = resolve_task_agent_config(&orch, &parent, None, &payload)
        .await
        .unwrap();
    let (packet, _) = prepare_task_packet(
        &orch.db.local,
        &[],
        &parent,
        &payload,
        &agent,
        "/tmp",
        None,
        true,
        || Ok(Default::default()),
    )
    .await
    .unwrap();
    cairn_workflow::delegated_packets::insert_db(&orch.db.local, "e", &packet)
        .await
        .unwrap();

    let lock = orch.execution_lock("e");
    let held = lock.lock().await;
    let advancing = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            cairn_core::execution::advancement::advance_execution_with_actions(&orch, "e").await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
    assert_eq!(
        count(&orch, jobs).await,
        0,
        "expansion ran under a held lock"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT status FROM delegated_packets WHERE execution_id = 'e' ORDER BY seq LIMIT 1"
        )
        .await
        .as_deref(),
        Some("pending")
    );

    drop(held);
    advancing.await.unwrap().unwrap();
    assert_eq!(count(&orch, jobs).await, 1);
}

#[tokio::test]
async fn pending_task_materializes_its_admitted_package_after_source_removal() {
    use cairn_domain::TaskSkillSelection;
    let (orch, _) = parent_fixture("frozen-pending-task.db").await;
    crate::execution::arm(&orch);
    let parent = lookup_run_context(&orch.db.local, "run-parent")
        .await
        .unwrap();
    let skill = orch.config_dir.join("skills/frozen-pending");
    std::fs::create_dir_all(&skill).unwrap();
    let source = skill.join("SKILL.md");
    let original = "---\nname: Frozen\ndescription: Fixture\n---\n\nOriginal package.\n";
    std::fs::write(&source, original).unwrap();
    let mut payload = explore_payload("frozen package");
    payload.skills = Some(vec!["Frozen-Pending".into()]);
    let (agent, _, _) = resolve_task_agent_config(&orch, &parent, None, &payload)
        .await
        .unwrap();
    let roots = library_roots::roots(&orch.config_dir, None);
    let duplicates = ["Frozen-Pending".into(), "frozen-pending".into()];
    assert!(select_task_skills(&roots, Some(&duplicates), false, false)
        .unwrap_err()
        .contains("Duplicate task skill"));
    let (packet, _) = prepare_task_packet(
        &orch.db.local,
        &[],
        &parent,
        &payload,
        &agent,
        "/tmp",
        None,
        true,
        || select_task_skills(&roots, payload.skills.as_deref(), false, false),
    )
    .await
    .unwrap();
    cairn_workflow::delegated_packets::insert_db(&orch.db.local, "e", &packet)
        .await
        .unwrap();

    std::fs::remove_file(source).unwrap();
    let recorded = cairn_workflow::delegated_packets::list_db(&orch.db.local, "e")
        .await
        .unwrap();
    let (reused, created) = prepare_task_packet(
        &orch.db.local,
        &recorded,
        &parent,
        &payload,
        &agent,
        "/tmp",
        None,
        true,
        || panic!("reattach must not reread the source"),
    )
    .await
    .unwrap();
    assert!(!created);
    assert_eq!(reused.task_skills, packet.task_skills);

    let ready = cairn_core::execution::advancement::advance_execution_with_actions(&orch, "e")
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);
    let snapshot = text(&orch, "SELECT snapshot FROM executions WHERE id = 'e'")
        .await
        .unwrap();
    let snapshot: cairn_domain::ExecutionSnapshot = serde_json::from_str(&snapshot).unwrap();
    assert_eq!(snapshot.task_skills.len(), 1);
    let selection = snapshot.task_skills.values().next().unwrap();
    let TaskSkillSelection::Explicit { pins, packages } = selection else {
        panic!("expected frozen package");
    };
    assert_eq!(
        packages["frozen-pending"].files["SKILL.md"].as_slice(),
        original.as_bytes()
    );
    assert_eq!(&reused.task_skills, selection);
    let job_id = &ready[0].id;
    let launch = cairn_core::execution::jobs::snapshots::job_prompt_pins(&orch.db.local, job_id)
        .await
        .unwrap();
    let [launch_pin] = launch.skills.as_slice() else {
        panic!("launch must load exactly one pin");
    };
    let access = cairn_core::execution::jobs::snapshots::pinned_skill_for_job(
        &orch.db.local,
        job_id,
        "frozen-pending",
    )
    .await
    .unwrap()
    .expect("job-scoped package access must use the recorded pin");
    assert_eq!(&access, launch_pin);
    assert_eq!(access.0, pins["frozen-pending"]);
    assert_eq!(access.1, packages["frozen-pending"]);
    assert!(
        cairn_config::skills::pinned_skill_prompt(&access.0, &access.1)
            .unwrap()
            .contains("Original package.")
    );
}

#[test]
fn task_skill_admission_refuses_an_untrusted_project_package() {
    use cairn_config::library::{test_support, LibraryRoots, ProjectTrust};
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project");
    let skill = project.join(".cairn/skills/untrusted-task");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: Untrusted\ndescription: Fixture\n---\n\nSkill.\n",
    )
    .unwrap();
    let roots = LibraryRoots::workspace(dir.path().join("workspace")).with_project(
        test_support::project(&project, "project", ProjectTrust::Untrusted),
    );
    let error =
        select_task_skills(&roots, Some(&["untrusted-task".into()]), true, false).unwrap_err();
    assert!(error.to_lowercase().contains("trust"), "{error}");
}

#[tokio::test]
pub async fn a_cascading_reduction_that_fails_after_its_claim_hands_the_child_over() {
    let (orch, executor) = parent_fixture("cascading-claim.db").await;
    crate::execution::arm(&orch);
    persist_pending_packet(&orch).await;
    break_advancement_after_its_claim(&orch).await;

    let error = cairn_core::internal::effects::run::execute_effects(&orch, cascading_advance())
        .await
        .expect_err("the broken action node fails the cascading reduction");
    assert!(error.contains("Action node has no valid config"), "{error}");

    let child = text(
        &orch,
        "SELECT id FROM jobs WHERE parent_job_id = 'j-parent'",
    )
    .await
    .expect("the reduction created and claimed the child");
    assert_eq!(
        *executor.started.lock().unwrap(),
        vec![child.clone()],
        "the claimed child was handed to the runner"
    );
    assert_eq!(
        text(
            &orch,
            &format!("SELECT status FROM jobs WHERE id = '{child}'")
        )
        .await
        .as_deref(),
        Some("running")
    );
}

#[tokio::test(flavor = "multi_thread")]
pub async fn a_cascading_reduction_waits_for_the_execution_snapshot_lock() {
    let (orch, _executor) = parent_fixture("cascading-lock.db").await;
    crate::execution::arm(&orch);
    persist_pending_packet(&orch).await;

    let lock = orch.execution_lock("e");
    let held = lock.lock().await;
    let running = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            cairn_core::internal::effects::run::execute_effects(&orch, cascading_advance()).await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
    assert_eq!(
        count(&orch, jobs).await,
        0,
        "expansion ran under a held lock"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT status FROM delegated_packets WHERE execution_id = 'e' ORDER BY seq LIMIT 1"
        )
        .await
        .as_deref(),
        Some("pending")
    );

    drop(held);
    running.await.unwrap().unwrap();
    assert_eq!(count(&orch, jobs).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
pub async fn nested_reductions_and_concurrent_spawns_neither_deadlock_nor_lose_packets() {
    let executor = Arc::new(NestingExecutor::default());
    let orch = parent_fixture_with("nested-reductions.db", executor.clone()).await;
    crate::execution::arm(&orch);
    add_ready_action_node(
        &orch,
        Some(serde_json::json!({ "action": "noop", "actionParams": {} })),
    )
    .await;

    let mut work = Vec::new();
    {
        let orch = orch.clone();
        work.push(cairn_common::task::spawn(async move {
            cairn_core::execution::advancement::advance_execution_with_actions(&orch, "e")
                .await
                .map(|_| 0)
        }));
    }
    for spawner in 0..4 {
        let orch = orch.clone();
        work.push(cairn_common::task::spawn(async move {
            let payloads = [
                explore_payload(&format!("spawner {spawner} first")),
                explore_payload(&format!("spawner {spawner} second")),
            ];
            let outcome = spawn_task_packets_within(
                &orch,
                SpawnTaskPacketsInput {
                    run_id: Some("run-parent"),
                    cwd: "/tmp",
                    payloads: &payloads,
                    parent_tool_use_id: None,
                    background: true,
                    model_facing: false,
                },
                Duration::from_millis(200),
            )
            .await;
            if outcome.refused.is_empty() {
                Ok(outcome.spawned.len())
            } else {
                Err(format!("{:?}", outcome.refused))
            }
        }));
    }

    let finished = tokio::time::timeout(Duration::from_secs(120), async {
        let mut spawned = 0;
        for task in work {
            spawned += task.await.unwrap().expect("no reduction or spawn failed");
        }
        spawned
    })
    .await
    .expect("nested reductions and concurrent spawns deadlocked");

    assert_eq!(finished, 8, "every task of every spawn was created");
    assert!(
        *executor.actions.lock().unwrap() >= 1,
        "the action ran, so a cascading reduction followed it"
    );
    let packets = cairn_workflow::delegated_packets::list_db(&orch.db.local, "e")
        .await
        .unwrap();
    assert_eq!(packets.len(), 8, "no persisted packet was dropped");
    assert!(
        packets
            .iter()
            .all(|packet| packet.result_artifact_job_id.is_some()),
        "every packet is linked to its job: {packets:?}"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        8
    );
}

#[test]
pub fn launch_states_serialize_with_a_state_tag() {
    let waiting = TaskLaunch::WaitingToStart {
        since_unix: 1_792_263_908,
        stage: StartStage::Preparing,
        detail: Some("the project store lock that branch preparation needs is held by 'x'".into()),
    };
    let wire = serde_json::to_value(&waiting).unwrap();
    assert_eq!(wire["sinceUnix"], 1_792_263_908);
    let started = TaskLaunch::Started {
        run_id: "r".into(),
        admission: None,
    };
    assert_eq!(
        serde_json::to_value(&started).unwrap(),
        serde_json::json!({ "state": "started", "runId": "r" })
    );
}
