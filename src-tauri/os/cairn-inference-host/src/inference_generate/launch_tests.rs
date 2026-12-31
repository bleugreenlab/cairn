use super::admission::admit;
use super::*;
use cairn_core::internal::orchestrator::inference_records::insert_generation;
use cairn_core::internal::orchestrator::inference_records::RUNNING;

const SHIPPED: &str =
    include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/inference-generate.yaml");

fn shipped_snapshot() -> ExecutionSnapshot {
    let recipe = cairn_core::models::RecipeFile::from_yaml(SHIPPED)
        .expect("the shipped recipe parses")
        .into_recipe(Some("default".to_string()), None);
    ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        branch_target: Default::default(),
        continuity: Default::default(),
        recipe: cairn_core::models::RecipeSnapshot {
            id: RECIPE.into(),
            name: recipe.name,
            description: None,
            trigger: cairn_core::models::RecipeTrigger::Manual,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        agents: std::collections::HashMap::new(),
        skills: std::collections::HashMap::new(),
        trigger_context: cairn_core::models::TriggerContext {
            issue_id: Some("issue-1".into()),
            project_id: "proj-1".into(),
            trigger_type: cairn_core::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    }
}

#[test]
fn the_shipped_recipe_runs_one_inference_profiler_ending_in_the_profile_the_operator_confirms() {
    let snapshot = shipped_snapshot();
    let agent = sole_agent(&snapshot).expect("one agent");
    assert_eq!(
        agent
            .agent_config
            .as_ref()
            .and_then(|config| config.agent_config_id.as_deref()),
        Some("inference-profiler")
    );
    let profile = profile_node(&snapshot, agent).expect("the profile artifact");
    let config = profile.artifact_config.as_ref().unwrap();
    assert_eq!(config.name, PROFILE_ARTIFACT);
    assert_eq!(config.confirm_policy, ConfirmPolicy::User);
    assert!(!cairn_workflow::inputs::is_long_running_node(
        &snapshot, &agent.id, true
    ));
}

#[tokio::test]
async fn the_profiler_launch_uses_the_pinned_core_worker_over_a_leftover_workspace_file() {
    use cairn_config::library::{test_support, LibraryKind};
    use cairn_core::execution::recipe::start_prepared_execution;

    let env = cairn_core::execution::gates::sweep::testing::env("profiler-core-worker.db").await;
    let config = &env.orch.config_dir;
    test_support::install_pack_lock(config, "core", &[]);
    let core = test_support::pack_root(config, "core");
    test_support::write_item(
        &core,
        LibraryKind::Agent,
        "inference-profiler",
        include_str!("../../../../packs/core/agents/inference-profiler.md"),
    );
    test_support::write_item(
        config,
        LibraryKind::Agent,
        "inference-profiler",
        "---\nname: Shadow\ndescription: Leftover workspace agent\n---\nWrong worker body",
    );
    let pin = vec![cairn_config::allotment::AllotmentEntry::Pool("lg".into())];
    env.orch
        .update_agent_config(
            "inference-profiler",
            cairn_core::models::UpdateAgentConfig {
                models: Some(pin.clone()),
                ..Default::default()
            },
            None,
            Some("default"),
            None,
        )
        .unwrap();
    let agents = env.orch.list_agent_configs(None, None).unwrap();
    assert!(agents.iter().any(|agent| agent.id == "inference-profiler"
        && agent.classification == cairn_domain::AgentClassification::System));
    let invalid = env.orch.list_invalid_configs(None, None, None).unwrap();
    assert!(invalid.iter().any(|entry| entry.id == "inference-profiler"
        && entry.error.contains("reserved for the core pack")));
    let prepared = Box::new(prepare_generation(&env.orch, "p").await.unwrap());
    let agent = sole_agent(&prepared.1).unwrap().clone();
    assert!(profile_node(&prepared.1, &agent).is_ok());
    start_prepared_execution(
        &env.orch,
        "profile-run".into(),
        "i2",
        prepared,
        "p",
        Some("inference-generate"),
        cairn_core::models::TriggerType::Manual,
        cairn_core::execution::recipe::LaunchIntent::NewAttempt,
    )
    .await
    .unwrap();
    let snapshot =
        cairn_workflow::advancement::load_execution_snapshot(env.db.clone(), "profile-run")
            .unwrap();
    assert_eq!(ends_in_profile(&env.db, "profile-run").await, Some(true));
    let worker = &snapshot.agents["inference-profiler"];
    assert!(worker.prompt.starts_with("You are the one agent"));
    assert_eq!(worker.models, pin);
}

#[test]
fn the_profiler_is_told_to_draft_on_omlx_on_apple_silicon() {
    let prompt = launch_prompt("g1", "org/M", "studio", None, None);
    assert!(prompt.contains(APPLE_ENGINE_RULE), "{prompt}");
    let agent = include_str!("../../../../packs/core/agents/inference-profiler.md");
    for rule in [
        "On Apple silicon, draft on oMLX",
        "choose another engine only when oMLX cannot serve the model",
        "with a citation",
    ] {
        assert!(prompt.contains(rule), "launch prompt: {rule}");
        assert!(agent.contains(rule), "inference-profiler.md: {rule}");
    }
}

#[test]
fn a_second_agent_a_pr_no_agent_or_a_completing_agent_is_refused_whatever_produced_it() {
    let snapshot = shipped_snapshot();
    let agent = sole_agent(&snapshot).unwrap().clone();

    let mut two = snapshot.clone();
    let mut second = agent.clone();
    second.id = "reviewer-1".into();
    two.recipe.nodes.push(second);
    assert!(sole_agent(&two).unwrap_err().contains("exactly one agent"));

    let mut with_pr = snapshot.clone();
    let mut pr = agent.clone();
    pr.id = "pr-1".into();
    pr.name = "PR".into();
    pr.node_type = RecipeNodeType::Pr;
    with_pr.recipe.nodes.push(pr);
    assert!(sole_agent(&with_pr).unwrap_err().contains("PR"));

    let mut none = snapshot.clone();
    none.recipe
        .nodes
        .retain(|node| node.node_type != RecipeNodeType::Agent);
    assert!(sole_agent(&none).unwrap_err().contains("runs 0"));

    let mut completing = snapshot.clone();
    let mut onward = completing
        .recipe
        .edges
        .iter()
        .find(|edge| edge.edge_type == cairn_core::models::RecipeEdgeType::Control)
        .expect("the trigger's control edge")
        .clone();
    onward.source_node_id = agent.id.clone();
    completing.recipe.edges.push(onward);
    assert!(sole_agent(&completing)
        .unwrap_err()
        .contains("control edge leaves it"));

    let mut unended = snapshot.clone();
    unended
        .recipe
        .nodes
        .retain(|node| node.node_type != RecipeNodeType::Artifact);
    assert!(sole_agent(&unended)
        .unwrap_err()
        .contains("exactly one profile artifact"));
    let mut automatic = snapshot.clone();
    for node in &mut automatic.recipe.nodes {
        if let Some(config) = node.artifact_config.as_mut() {
            config.confirm_policy = ConfirmPolicy::Auto;
        }
    }
    assert!(sole_agent(&automatic)
        .unwrap_err()
        .contains("the operator confirms"));
    let mut unwritten = snapshot.clone();
    unwritten
        .recipe
        .edges
        .retain(|edge| edge.source_node_id != agent.id);
    assert!(sole_agent(&unwritten)
        .unwrap_err()
        .contains("must write the profile artifact"));
}

#[test]
fn only_a_backend_that_removes_native_tools_runs_the_generations_agent() {
    assert_eq!(native_tools_refusal("opus", "claude"), None);
    assert_eq!(native_tools_refusal("gpt-5.6-sol", "codex"), None);

    let agy = native_tools_refusal("gemini-4-neon-high", "agy").expect("agy is refused");
    assert!(agy.contains("gemini-4-neon-high on agy"), "{agy}");
    assert!(agy.contains("does not substitute"), "{agy}");

    for backend in [
        "openrouter",
        cairn_core::internal::backends::opencode::OPENCODE_BACKEND_KEY,
        "ollama",
        cairn_core::internal::backends::inference::INFERENCE_BACKEND_KEY,
    ] {
        assert!(
            native_tools_refusal("some-model", backend).is_some(),
            "{backend} has not shown it removes native tools"
        );
    }
}

fn target(body: &str) -> super::super::replacement::Target {
    super::super::replacement::Target {
        profile_id: "edited".into(),
        model: "Qwen/Qwen3-Embedding-4B".into(),
        prior_generation: "g-old".into(),
        prior_revision: 2,
        inventory_revision: 5,
        profile_digest: "d".repeat(64),
        surface_digest: "s".repeat(64),
        body: body.into(),
        updated_at: 9,
        captured_at: 10,
    }
}

#[test]
fn a_regeneration_keeps_the_ordinary_title_and_carries_its_saved_profile_literally() {
    let id = "8f899588-262a-43e7-95eb-36c4698298ae";
    let (title, ordinary) = filing("org/M", "bbs");
    assert_eq!(ordinary, "Cairn is working out how to run org/M on bbs.");
    assert!(!ordinary.contains(id));
    assert!(!ordinary
        .split(|c: char| !c.is_ascii_hexdigit() && c != '-')
        .any(|word| uuid::Uuid::parse_str(word).is_ok()));
    assert!(launch_prompt(id, "org/M", "bbs", None, None).contains(id));
    let chosen = launch_prompt(id, "org/M", "bbs", None, Some("mlx-community/M-4bit"));
    assert!(
        chosen.contains("`mlx-community/M-4bit`"),
        "a run's chosen build is the agent's to run: {chosen}"
    );
    assert_eq!(title, "Run org/M on bbs");
    assert!(!ordinary.contains("Regenerating"));

    let body = r#"{"id":"edited","engine":{"env":{"HF_TOKEN":"${secret:hf}"}},"note":"````"}"#;
    let description = launch_prompt("g1", "org/M", "bbs", Some(&target(body)), None);
    assert!(
        description.ends_with(&format!("`````json\n{body}\n`````\n")),
        "{description}"
    );
    for disclosed in [
        "Starting it does not change the saved profile",
        "The first accepted draft overwrites `edited`",
        "that draft is removed",
        "kept below, on this issue",
        "Starting a regeneration saves nothing a draft runs",
        "revision 2 of generation `g-old`",
        "inventory revision 5",
        &"d".repeat(64),
        &"s".repeat(64),
    ] {
        assert!(
            description.contains(disclosed),
            "{disclosed}: {description}"
        );
    }
    assert_eq!(longest_backtick_run("a``b```c"), 3);
    assert_eq!(longest_backtick_run("none"), 0);
}

#[tokio::test]
async fn a_runs_generation_is_bound_as_it_is_recorded_or_not_recorded() {
    let db = seeded("generation-record-run").await;
    let insert = |outcome: &'static str| {
        let db = &db;
        async move {
            db.query_one(
                    format!(
                        "INSERT INTO inference_runs (model, pool_id, requested_by, outcome, created_at, updated_at)
                         VALUES ('org/M', 'bbs', 'operator', {outcome}, 1, 1) RETURNING id"
                    ),
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
        }
    };
    let open = insert("NULL").await;
    let row = starting("exec-1");
    record(&db, &row, None, Some(open)).await.unwrap();
    let bound: Option<String> = db
        .query_one(
            "SELECT generation_id FROM inference_runs WHERE id = ?1",
            (open,),
            |r| r.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(bound.as_deref(), Some(row.id.as_str()));

    let ended = insert("'failed'").await;
    let mut other = starting("exec-2");
    other.id = "g-other".into();
    assert!(record(&db, &other, None, Some(ended)).await.is_err());
    assert!(
        cairn_core::internal::orchestrator::inference_records::get_generation(&db, "g-other")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_capture_that_does_not_hold_records_no_generation() {
    let db = seeded("generation-record-capture").await;
    let mut other_model = target("{}");
    other_model.model = "other/Model".into();
    assert!(record(&db, &starting("exec-1"), Some(&other_model), None)
        .await
        .is_err());
    assert!(
        cairn_core::internal::orchestrator::inference_records::get_generation(&db, "g1")
            .await
            .unwrap()
            .is_none()
    );

    record(&db, &starting("exec-1"), None, None).await.unwrap();
    assert_eq!(current(&db).await.state, STARTING);
}

#[tokio::test]
async fn a_regeneration_starts_only_once_its_snapshot_reads_back_from_its_issue() {
    let db = seeded("generation-snapshot-readback").await;
    let saved = target(r#"{"id":"edited"}"#);
    assert!(snapshot_on_issue(&db, "issue-1", &saved).await.is_err());
    assert!(snapshot_on_issue(&db, "no-such-issue", &saved)
        .await
        .is_err());

    let description = launch_prompt("g1", "m", "bbs", Some(&saved), None);
    db.execute(
            "INSERT INTO comments (id, issue_id, content, source, created_at) VALUES ('snapshot', 'issue-1', ?1, 'agent', 1)",
            params![description.as_str()],
        )
        .await
        .unwrap();
    snapshot_on_issue(&db, "issue-1", &saved).await.unwrap();
}

async fn seeded(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    let snapshot = shipped_snapshot();
    let agent_node = sole_agent(&snapshot).unwrap().id.clone();
    let snapshot = snapshot.to_json().unwrap();
    db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj-1', 'default', 'Cairn', 'cairn', '/tmp/cairn', 'main', 1, 1)",
            (),
        )
        .await
        .unwrap();
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'proj-1', 42, 'Generate profile: m on bbs', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
             VALUES ('exec-1', 'inference-generate', 'issue-1', 'proj-1', 'running', 1, 1, ?1)",
            params![snapshot.as_str()],
        )
        .await
        .unwrap();
    for (job, node, parent) in [
        ("j-agent", agent_node.as_str(), None),
        ("j-task", agent_node.as_str(), Some("j-agent")),
        ("j-other", "trigger-1", None),
    ] {
        db.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id,
                                   node_name, uri_segment, status, model, created_at, updated_at)
                 VALUES (?1, 'exec-1', ?2, ?3, 'issue-1', 'proj-1', ?1, ?1, 'running', 'opus', 1, 1)",
                params![job, node, parent],
            )
            .await
            .unwrap();
    }
    db
}

fn starting(execution: &str) -> GenerationRow {
    GenerationRow {
        id: "g1".into(),
        project_id: "proj-1".into(),
        issue_id: Some("issue-1".into()),
        job_id: String::new(),
        mode: AGENT_MODE.into(),
        execution_id: Some(execution.into()),
        attempts: 0,
        draft_revision: 0,
        draft_digest: None,
        verification_id: None,
        cleanup_pending: false,
        node_uri: String::new(),
        model: "Qwen/Qwen3-Embedding-4B".into(),
        pool: "bbs".into(),
        state: STARTING.into(),
        draft_profile: None,
        draft_written_at: None,
        profile_artifact_id: None,
        profile_revision: None,
        profile_surface_digest: None,
        profile_verification_id: None,
        profile_confirmed_at: None,
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: 1,
        finished_at: None,
    }
}

async fn current(db: &LocalDb) -> GenerationRow {
    cairn_core::internal::orchestrator::inference_records::get_generation(db, "g1")
        .await
        .unwrap()
        .unwrap()
}

async fn admit_as(db: &LocalDb, job: &str, backend: &str) -> Result<(), String> {
    let generation = current(db).await;
    admit(
        db,
        db,
        &cairn_core_base::services::RealClock,
        &generation,
        "exec-1",
        job,
        backend,
    )
    .await
}

async fn issue_comments(db: &LocalDb) -> Vec<String> {
    cairn_core_base::issues::comments::list(db, "issue-1")
        .await
        .unwrap()
        .into_iter()
        .map(|comment| comment.content)
        .collect()
}

#[tokio::test]
async fn a_failed_launch_is_told_on_its_issue_once() {
    let db = seeded("generation-launch-failed-note").await;
    insert_generation(&db, &starting("exec-1")).await.unwrap();
    assert!(issue_comments(&db).await.is_empty());

    assert!(admit_as(&db, "j-agent", "agy").await.is_err());
    assert_eq!(current(&db).await.state, LAUNCH_FAILED);
    let notes = issue_comments(&db).await;
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].starts_with("**Launch failed.**"), "{}", notes[0]);
    assert!(
        notes[0].contains("`g1` ended `launchFailed`"),
        "{}",
        notes[0]
    );
    assert!(notes[0].contains("agy"), "{}", notes[0]);
    assert!(!notes[0].contains("regenerated"), "{}", notes[0]);

    assert!(admit_as(&db, "j-agent", "agy").await.is_err());
    assert_eq!(issue_comments(&db).await.len(), 1);
}

#[tokio::test]
async fn an_unrecorded_regeneration_tells_its_issue_in_the_owning_database() {
    let private = cairn_core_base::storage::migrated_test_db("generation-note-private").await;
    let owning = seeded("generation-note-owning").await;
    note_failed_launch(
        &owning,
        &cairn_core_base::services::RealClock,
        "issue-1",
        "g1",
        false,
        Some("edited"),
        "the saved snapshot of profile edited is not readable from the issue",
    )
    .await
    .unwrap();
    let notes = issue_comments(&owning).await;
    assert_eq!(notes.len(), 1, "{notes:?}");
    for said in [
        "`g1` was never recorded, so it did not start",
        "not readable from the issue",
        "Profile `edited` was not changed and is not being regenerated",
        "Settings > Inference",
    ] {
        assert!(notes[0].contains(said), "{said}: {}", notes[0]);
    }
    let private_comments = private
        .query_opt_i64("SELECT COUNT(*) FROM comments", ())
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(private_comments, 0);
}

#[tokio::test]
async fn the_agents_first_launch_binds_its_exact_job_and_node_and_no_other_job_launches() {
    let db = seeded("generation-bind").await;
    insert_generation(&db, &starting("exec-1")).await.unwrap();

    assert!(admit_as(&db, "j-task", "claude").await.is_err());
    assert!(admit_as(&db, "j-other", "claude").await.is_err());
    assert_eq!(current(&db).await.state, STARTING);

    admit_as(&db, "j-agent", "claude").await.unwrap();
    let bound = current(&db).await;
    assert_eq!(bound.state, RUNNING);
    assert_eq!(bound.job_id, "j-agent");
    assert_eq!(bound.node_uri, "cairn://p/cairn/42/1/j-agent");
    assert_eq!(bound.execution_id.as_deref(), Some("exec-1"));

    admit_as(&db, "j-agent", "claude").await.unwrap();
    let refusal = admit_as(&db, "j-task", "claude").await.unwrap_err();
    assert!(refusal.contains("as job j-agent"), "{refusal}");
    assert_eq!(current(&db).await.job_id, "j-agent");
}

#[tokio::test]
async fn a_backend_that_keeps_native_tools_ends_a_starting_generation_and_never_binds() {
    let db = seeded("generation-bind-agy").await;
    insert_generation(&db, &starting("exec-1")).await.unwrap();

    let refusal = admit_as(&db, "j-agent", "agy").await.unwrap_err();
    assert!(refusal.contains("native shell"), "{refusal}");
    let ended = current(&db).await;
    assert_eq!(ended.state, LAUNCH_FAILED);
    assert_eq!(ended.job_id, "");
    assert!(ended.outcome.unwrap()["reason"]
        .as_str()
        .unwrap()
        .contains("agy"));
    assert!(admit_as(&db, "j-agent", "claude").await.is_err());
}

#[tokio::test]
async fn a_bound_agent_moved_onto_a_backend_with_native_tools_is_refused_at_relaunch() {
    let db = seeded("generation-relaunch-agy").await;
    insert_generation(&db, &starting("exec-1")).await.unwrap();
    admit_as(&db, "j-agent", "claude").await.unwrap();

    assert!(admit_as(&db, "j-agent", "agy").await.is_err());
    let generation = current(&db).await;
    assert_eq!(
        (generation.state.as_str(), generation.job_id.as_str()),
        (RUNNING, "j-agent")
    );
}

#[tokio::test]
async fn a_binding_never_commits_without_the_markers_of_its_issues_runs() {
    let db = seeded("generation-bind-markers").await;
    insert_generation(&db, &starting("exec-1")).await.unwrap();
    db.execute(
        "INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at)
             VALUES ('r-agent', 'proj-1', 'issue-1', 'j-agent', 'starting', 1, 1),
                    ('r-other', 'proj-1', NULL, 'j-other', 'live', 1, 1)",
        (),
    )
    .await
    .unwrap();
    async fn marked(db: &LocalDb) -> i64 {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM inference_generation_runs WHERE generation_id = 'g1'",
            (),
        )
        .await
        .unwrap()
        .unwrap_or(0)
    }

    db.execute_script(
        "CREATE TRIGGER refuse_markers BEFORE INSERT ON inference_generation_runs
             BEGIN SELECT RAISE(ABORT, 'marker refused'); END;",
    )
    .await
    .unwrap();
    assert!(admit_as(&db, "j-agent", "claude").await.is_err());
    let unbound = current(&db).await;
    assert_eq!(
        (unbound.state.as_str(), unbound.job_id.as_str()),
        (STARTING, "")
    );
    assert_eq!(marked(&db).await, 0);

    db.execute_script("DROP TRIGGER refuse_markers;")
        .await
        .unwrap();
    admit_as(&db, "j-agent", "claude").await.unwrap();
    assert_eq!(current(&db).await.job_id, "j-agent");
    assert_eq!(marked(&db).await, 2);
}

#[tokio::test]
async fn an_execution_with_no_generation_admits_every_launch() {
    let db = seeded("generation-none").await;
    assert_eq!(generation_for_execution(&db, "exec-1").await.unwrap(), None);
}

#[tokio::test]
async fn a_held_execution_keeps_waiting_and_a_missing_or_ended_one_fails_the_start() {
    let db = seeded("generation-reconcile").await;
    assert_eq!(
        execution_state(&db, "exec-1").await.unwrap(),
        ExecutionState::Live
    );
    assert_eq!(
        execution_state(&db, "exec-gone").await.unwrap(),
        ExecutionState::Missing
    );

    db.execute(
        "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-2', 'proj-1', 43, 'Generate profile: m on bbs', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-held', 'inference-generate', 'issue-2', 'proj-1', 'held', 1, 1)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        execution_state(&db, "exec-held").await.unwrap(),
        ExecutionState::Live
    );

    db.execute(
        "UPDATE jobs SET status = 'failed' WHERE execution_id = 'exec-1'",
        (),
    )
    .await
    .unwrap();
    assert!(matches!(
        execution_state(&db, "exec-1").await.unwrap(),
        ExecutionState::Ended(_)
    ));

    insert_generation(&db, &starting("exec-1")).await.unwrap();
    assert!(fail_starting(&db, "g1", "its execution ended")
        .await
        .unwrap());
    assert!(!fail_starting(&db, "g1", "again").await.unwrap());
    assert_eq!(current(&db).await.state, LAUNCH_FAILED);
}

#[tokio::test]
async fn one_generation_that_cannot_settle_does_not_stop_the_rest() {
    let rows: Vec<GenerationRow> = ["g-bad", "g2", "g3"]
        .into_iter()
        .map(|id| GenerationRow {
            id: id.into(),
            ..starting("exec-1")
        })
        .collect();
    let mut seen = Vec::new();
    let ended = settle_each(&rows, |generation| {
        seen.push(generation.id.clone());
        let poisoned = generation.id == "g-bad";
        async move {
            if poisoned {
                Err("its project's database is unreachable".to_string())
            } else {
                Ok(true)
            }
        }
    })
    .await;
    assert_eq!(seen, ["g-bad", "g2", "g3"]);
    assert_eq!(ended, 2);
}
