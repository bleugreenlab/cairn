use cairn_core::db_records::DbJob;
use cairn_core::execution::jobs::config_loading::load_agent_config;
use cairn_core::execution::jobs::node_selection::{choose_job_model, select_job_model};
use cairn_core::execution::jobs::persistence::load_job;
use cairn_core::execution::jobs::run_db;
use cairn_core::execution::model_selection::{SelectionRecord, SelectionRefusal};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_models::types::catalog::VerbKind;
use std::sync::Arc;

mod launch_selection_tests;

pub(super) mod tests {
    use super::*;
    use cairn_config::allotment::{model_ref, parse_model_ref, ModelsConfig, Pool, PoolKind, Rung};
    use cairn_core::internal::orchestrator::models::testing::bare_orchestrator;
    use cairn_core::models::UpdateSettings;
    use cairn_models::types::catalog::{claude_models, DiscoveredModel, ProviderModelCatalog};

    fn band(id: &str) -> Pool {
        Pool {
            id: id.into(),
            name: None,
            description: format!("{id} work"),
            kind: PoolKind::Band,
        }
    }

    fn rung(model: &str, band: &str) -> Rung {
        Rung {
            model: parse_model_ref(model).unwrap(),
            band: Some(band.into()),
            options: Default::default(),
        }
    }

    fn ladder(rungs: &[(&str, &str)]) -> ModelsConfig {
        ModelsConfig {
            pools: vec![band("lg"), band("md"), band("sm")],
            ladder: rungs
                .iter()
                .map(|(model, band)| rung(model, band))
                .collect(),
            ..ModelsConfig::default()
        }
    }

    pub(in crate::execution::jobs) fn two_makers() -> ModelsConfig {
        ladder(&[
            ("claude/haiku", "sm"),
            ("claude/sonnet", "md"),
            ("codex/gpt-5.6-terra", "md"),
            ("claude/opus", "lg"),
            ("codex/gpt-5.6-sol", "lg"),
        ])
    }

    pub(in crate::execution::jobs) fn codex_on_top() -> ModelsConfig {
        ladder(&[
            ("claude/haiku", "sm"),
            ("claude/sonnet", "md"),
            ("claude/opus", "md"),
            ("codex/gpt-5.6-sol", "lg"),
        ])
    }

    fn chat(id: &str) -> DiscoveredModel {
        let mut model = claude_models().remove(0);
        model.id = id.into();
        model.model = id.into();
        model.display_name = id.into();
        model.supported_reasoning_efforts = ["low", "medium", "high"]
            .into_iter()
            .map(
                |effort| cairn_models::types::catalog::DiscoveredReasoningEffort {
                    reasoning_effort: effort.into(),
                    description: None,
                },
            )
            .collect();
        model
    }

    fn agent_node(
        id: &str,
        agent: &str,
        models: Option<&[&str]>,
        upstream: Option<&str>,
    ) -> serde_json::Value {
        let mut config = serde_json::json!({ "agentConfigId": agent });
        if let Some(models) = models {
            config["models"] = serde_json::json!(models);
        }
        if let Some(upstream) = upstream {
            config["constraints"] =
                serde_json::json!({ "sameBandAs": upstream, "differentMakerFrom": upstream });
        }
        serde_json::json!({
            "id": id, "nodeType": "agent", "name": id,
            "position": { "x": 0.0, "y": 0.0 }, "agentConfig": config
        })
    }

    pub(in crate::execution::jobs) fn serve_claude_and_codex(
        orch: &Orchestrator,
        models: ModelsConfig,
    ) {
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec!["claude".into(), "codex".into()]),
            models: Some(models),
            ..Default::default()
        })
        .unwrap();
        for (backend, models) in [
            ("claude", claude_models()),
            ("codex", vec![chat("gpt-5.6-sol"), chat("gpt-5.6-terra")]),
        ] {
            orch.seed_model_catalog_for_test(ProviderModelCatalog {
                backend: backend.into(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            });
        }
    }

    pub(in crate::execution::jobs) const OLLAMA_TAG: &str = "qwen3.8:27b-mlx";

    pub(in crate::execution::jobs) fn serve_only_ollama(orch: &Orchestrator) {
        let member = format!("ollama/{OLLAMA_TAG}");
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec!["claude".into(), "ollama".into()]),
            models: Some(ladder(&[(member.as_str(), "lg")])),
            ..Default::default()
        })
        .unwrap();
        for (backend, models) in [
            ("claude", claude_models()),
            ("ollama", vec![chat(OLLAMA_TAG)]),
        ] {
            orch.seed_model_catalog_for_test(ProviderModelCatalog {
                backend: backend.into(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            });
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn spawned_tasks_select_independently_of_the_shared_agent_snapshot() {
        use cairn_core::execution::delegation::{
            runtime::spawn::{
                spawn_task_packets_within,
                unstarted_child_testing::{explore_payload, parent_fixture},
            },
            SpawnTaskPacketsInput,
        };
        use std::time::Duration;

        let (orch, _) = parent_fixture("delegated-task-models.db").await;
        crate::execution::arm(&orch);
        serve_claude_and_codex(&orch, codex_on_top());
        std::fs::write(
            orch.config_dir.join("agents/explore.md"),
            "---\nname: Explore\ndescription: Reads code\nmodels: [lg]\n---\nExplore the code.\n",
        )
        .unwrap();
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
               VALUES ('t', 'p', 'general', 'active', 1, 1);
             UPDATE jobs SET thread_id='t', issue_id=NULL WHERE id='j-parent';
             UPDATE runs SET issue_id=NULL WHERE id='run-parent';
             UPDATE executions SET issue_id=NULL WHERE id='e';",
        )
        .await
        .unwrap();
        let agent = serde_json::json!({
            "id": "explore", "name": "Explore", "description": "Reads code",
            "prompt": "Explore the code.", "tools": [], "models": ["lg"],
            "selection": {"backend": "claude", "model": "gemini-4-neon"},
            "editedKeys": []
        });
        db.execute(
            "UPDATE executions SET snapshot=json_set(snapshot, '$.agents.explore', json(?1))
             WHERE id='e'",
            params![agent.to_string()],
        )
        .await
        .unwrap();

        let mut opus = explore_payload("opus task");
        opus.models = Some(serde_json::from_value(serde_json::json!(["claude/opus"])).unwrap());
        let mut terra = explore_payload("terra task");
        terra.models =
            Some(serde_json::from_value(serde_json::json!(["codex/gpt-5.6-terra"])).unwrap());
        let mut fork = explore_payload("edited pin fork");
        fork.session = cairn_core::execution::delegation::DelegatedTaskSessionMode::Fork;
        let tasks = [
            (terra, "codex/gpt-5.6-terra", false),
            (explore_payload("default task"), "codex/gpt-5.6-sol", false),
            (fork, "claude/sonnet", true),
            (opus, "claude/opus", false),
        ];
        for (payload, expected, edited) in tasks {
            if edited {
                db.execute(
                    "UPDATE executions SET snapshot=json_set(snapshot,
                        '$.agents.explore.selection.model', 'sonnet',
                        '$.agents.explore.editedKeys', json('[\"selection\"]'))
                     WHERE id='e'",
                    (),
                )
                .await
                .unwrap();
            }
            let outcome = spawn_task_packets_within(
                &orch,
                SpawnTaskPacketsInput {
                    run_id: Some("run-parent"),
                    cwd: "/tmp",
                    payloads: &[payload],
                    parent_tool_use_id: None,
                    background: true,
                    model_facing: true,
                },
                Duration::from_millis(200),
            )
            .await;
            assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
            let child = &outcome.spawned[0].job_id;
            db.execute(
                "UPDATE jobs SET status = 'pending' WHERE id = ?1",
                params![child.as_str()],
            )
            .await
            .unwrap();
            let snapshot = cairn_core::execution::snapshot_edit::load_execution_snapshot(db, "e")
                .await
                .unwrap()
                .unwrap();
            if edited {
                db.execute(
                    "UPDATE jobs SET selection = '{\"chosen\":{\"backend\":\"codex\",\"model\":\"gpt-5.6-sol\"}}' WHERE id = ?1",
                    params![child.as_str()],
                )
                .await
                .unwrap();
            }
            cairn_core::execution::snapshot_edit::sync_pending_recipe_models(db, "e", &snapshot)
                .await
                .unwrap();
            if edited {
                assert!(orch.job_selection(child).unwrap().is_none());
            }
            if expected == "claude/opus" {
                cairn_core::execution::snapshot_edit::update_execution_agent(
                    &orch,
                    "e",
                    "explore",
                    serde_json::json!({
                        "selection": {"backend": "codex", "model": "gpt-5.6-terra"}
                    }),
                    None,
                    None,
                )
                .await
                .unwrap();
            }
            let pending = job(db, child);
            assert_eq!(pending.execution_id.as_deref(), Some("e"));
            assert_eq!(pending.thread_id.as_deref(), Some("t"));
            assert_eq!(pending.model.as_deref(), edited.then_some("sonnet"));
            let preview =
                cairn_core::execution::launch_preview::preview_execution(&orch, db, "e", "p")
                    .await
                    .unwrap();
            let step = preview
                .iter()
                .find(|step| Some(step.node_id.as_str()) == pending.recipe_node_id.as_deref())
                .unwrap();
            assert_eq!(step.model().as_deref(), Some(expected), "{}", step.line());
            assert_eq!(
                model_ref(&launch(&orch, db, child).unwrap().chosen),
                expected
            );
            let (provider, model) = expected.split_once('/').unwrap();
            let launched = job(db, child);
            assert_eq!(launched.model.as_deref(), Some(model));
            let backend = db
                .query_opt_text(
                    "SELECT backend FROM sessions WHERE id=?1",
                    params![launched.current_session_id.unwrap()],
                )
                .await
                .unwrap();
            assert_eq!(backend.as_deref(), Some(provider));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_bare_model_keeps_its_bound_session_provider_without_a_listing() {
        let (orch, db, _repo) = execution(two_makers(), &[("build-1", None, None)]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                VALUES('s','build-1','codex','native','open',1,1,1);
             UPDATE jobs SET current_session_id='s',model='unlisted' WHERE id='build-1';",
        )
        .await
        .unwrap();
        assert_eq!(
            model_ref(&launch(&orch, &db, "build-1").unwrap().chosen),
            "codex/unlisted"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_closed_session_does_not_override_an_edited_provider() {
        let (orch, db, _repo) = execution(two_makers(), &[("build-1", None, None)]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                VALUES('s','build-1','claude','native','closed',1,1,1);
             UPDATE jobs SET current_session_id='s',model='opus' WHERE id='build-1';",
        )
        .await
        .unwrap();
        assert_eq!(
            model_ref(&launch(&orch, &db, "build-1").unwrap().chosen),
            "claude/opus"
        );
        cairn_core::execution::snapshot_edit::update_execution_agent(
            &orch,
            "x",
            "build",
            serde_json::json!({
                "selection": {"backend": "codex", "model": "gpt-5.6-terra"}
            }),
            None,
            None,
        )
        .await
        .unwrap();

        let edited = job(&db, "build-1");
        assert_eq!(edited.current_session_id.as_deref(), Some("s"));
        assert_eq!(edited.model.as_deref(), Some("gpt-5.6-terra"));
        assert!(orch.job_selection("build-1").unwrap().is_none());
        let probe =
            cairn_core::execution::jobs::node_selection::probe_launch(&orch, "build-1").unwrap();
        assert_eq!(probe.backend.as_deref(), Some("codex"));
        assert_eq!(
            model_ref(&launch(&orch, &db, "build-1").unwrap().chosen),
            "codex/gpt-5.6-terra"
        );
    }

    async fn unmodelled_root() -> (Orchestrator, Arc<LocalDb>, String, String) {
        let orch = crate::execution::armed(bare_orchestrator().await);
        let agents = orch.config_dir.join("agents");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(
            agents.join("thread.md"),
            "---\nname: Thread\ndescription: Holds a topic\nmodels: [lg]\n---\nHold the topic.\n",
        )
        .unwrap();
        let db = orch.db.local.clone();
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1)",
            (),
        )
        .await
        .unwrap();
        let root = cairn_core::threads::root::initialize(
            &db,
            "p",
            cairn_core::threads::root::RootSource::Fresh {
                declined: Vec::new(),
            },
        )
        .await
        .unwrap()
        .thread;
        let session = cairn_core::threads::crud::session_job_id(&db, &root.id)
            .await
            .unwrap()
            .unwrap();
        (orch, db, root.id, session)
    }

    async fn session_provider(db: &LocalDb, job_id: &str) -> String {
        db.query_opt_text(
            "SELECT s.backend FROM jobs j JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            params![job_id],
        )
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_root_thread_born_with_no_provider_claims_none_and_launches_once_one_is_added() {
        use cairn_core::threads::{route_initial_provider, UNROUTED_PROVIDER};
        let (orch, db, root, session) = unmodelled_root().await;
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec!["ollama".into()]),
            ..Default::default()
        })
        .unwrap();
        route_initial_provider(&orch, &root).await;
        assert_eq!(session_provider(&db, &session).await, UNROUTED_PROVIDER);

        let refusal = launch(&orch, &db, &session).unwrap_err();
        assert!(!refusal.trim().is_empty());
        assert_eq!(job(&db, &session).model, None, "a refusal pins nothing");
        assert_eq!(session_provider(&db, &session).await, UNROUTED_PROVIDER);

        let member = format!("ollama/{OLLAMA_TAG}");
        orch.update_settings(UpdateSettings {
            models: Some(ladder(&[(member.as_str(), "lg")])),
            ..Default::default()
        })
        .unwrap();
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: "ollama".into(),
            models: vec![chat(OLLAMA_TAG)],
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
        assert_eq!(
            model_ref(&launch(&orch, &db, &session).unwrap().chosen),
            member
        );
        assert_eq!(session_provider(&db, &session).await, "ollama");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unmodelled_thread_defaults_to_its_pools_provider_and_the_first_turn_routes_again() {
        let (orch, db, root, session) = unmodelled_root().await;
        serve_only_ollama(&orch);
        cairn_core::threads::route_initial_provider(&orch, &root).await;
        assert_eq!(session_provider(&db, &session).await, "ollama");
        assert_eq!(job(&db, &session).model, None);
        assert!(orch.job_selection(&session).unwrap().is_none());

        serve_claude_and_codex(&orch, codex_on_top());
        assert_eq!(
            model_ref(&launch(&orch, &db, &session).unwrap().chosen),
            "codex/gpt-5.6-sol"
        );
        assert_eq!(session_provider(&db, &session).await, "codex");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_known_off_provider_pair_is_not_saved() {
        let (orch, db, _repo) = execution(two_makers(), &[("build-1", None, None)]).await;
        db.execute(
            "UPDATE jobs SET model='gemini-4-neon' WHERE id='build-1'",
            (),
        )
        .await
        .unwrap();

        let refusal = launch(&orch, &db, "build-1").unwrap_err();
        assert!(refusal.contains("only on Antigravity"), "{refusal}");
        assert!(orch.job_selection("build-1").unwrap().is_none());
    }

    type NodeSpec<'a> = (&'a str, Option<&'a [&'a str]>, Option<&'a str>);

    async fn execution(
        models: ModelsConfig,
        nodes: &[NodeSpec<'_>],
    ) -> (Orchestrator, Arc<LocalDb>, tempfile::TempDir) {
        let orch = crate::execution::armed(bare_orchestrator().await);
        serve_claude_and_codex(&orch, models);
        let agent = |id: &str| {
            serde_json::json!({
                "id": id, "name": id, "description": "", "prompt": "p",
                "tools": [], "models": ["sm", "md", "lg"]
            })
        };
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "build", "name": "Build", "description": null, "trigger": "manual",
                "nodes": nodes.iter().map(|(id, models, upstream)| {
                    let agent = if upstream.is_some() { "review" } else { "build" };
                    agent_node(id, agent, *models, *upstream)
                }).collect::<Vec<_>>(),
                "edges": nodes.iter().filter_map(|(id, _, upstream)| {
                    let upstream = (*upstream)?;
                    Some(serde_json::json!({
                        "id": format!("{upstream}-{id}"), "edgeType": "control",
                        "sourceNodeId": upstream, "sourceHandle": "control-out",
                        "targetNodeId": id, "targetHandle": "control-in"
                    }))
                }).collect::<Vec<_>>()
            },
            "agents": { "build": agent("build"), "review": agent("review") },
            "skills": {},
            "triggerContext": { "issueId": null, "projectId": "p", "triggerType": "manual" },
            "createdAt": 1
        });
        let repo = tempfile::tempdir().unwrap();
        let db = orch.db.local.clone();
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', ?1, 1, 1)",
            params![repo.path().to_string_lossy().to_string()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
             VALUES ('x', 'build', 'p', 'running', 1, ?1)",
            params![snapshot.to_string()],
        )
        .await
        .unwrap();
        for (index, (node, _, upstream)) in nodes.iter().enumerate() {
            let agent = if upstream.is_some() {
                "review"
            } else {
                "build"
            };
            db.execute(
                "INSERT INTO jobs (id, project_id, execution_id, recipe_node_id, agent_config_id,
                                   status, created_at, updated_at)
                 VALUES (?1, 'p', 'x', ?1, ?2, 'pending', ?3, ?3)",
                params![*node, agent, index as i64 + 1],
            )
            .await
            .unwrap();
        }
        (orch, db, repo)
    }

    fn job(db: &Arc<LocalDb>, id: &str) -> DbJob {
        run_db(load_job(db.clone(), id.to_string(), "test job")).unwrap()
    }

    fn launch(orch: &Orchestrator, db: &Arc<LocalDb>, id: &str) -> Result<SelectionRecord, String> {
        select_job_model(orch, db, &job(db, id))?;
        Ok(orch
            .job_selection(id)?
            .expect("a launched node stores its selection"))
    }

    fn unsubjected(mut record: SelectionRecord) -> SelectionRecord {
        record.subject = Default::default();
        record
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_preview_predicts_what_each_steps_launch_stores() {
        let exact: &[&str] = &["claude/sonnet"];
        let (orch, db, _repo) = execution(
            two_makers(),
            &[
                ("builder-1", Some(&["md"]), None),
                ("exact", Some(exact), None),
                ("pinned", None, None),
                ("review", None, Some("builder-1")),
            ],
        )
        .await;
        db.execute("UPDATE jobs SET model = 'opus' WHERE id = 'pinned'", ())
            .await
            .unwrap();
        let preview = || async {
            cairn_core::execution::launch_preview::preview_execution(&orch, &db, "x", "p")
                .await
                .unwrap()
        };
        let step = |steps: &[cairn_core::execution::launch_preview::StepPreview], id: &str| {
            steps
                .iter()
                .find(|step| step.node_id == id)
                .cloned()
                .unwrap()
        };

        let before = preview().await;
        let builder = step(&before, "builder-1");
        let review = step(&before, "review");
        let predicted_review = review.record().cloned().unwrap();

        assert_eq!(
            builder.record().unwrap().subject.job_id.as_deref(),
            Some("builder-1")
        );
        assert_eq!(predicted_review.subject.job_id.as_deref(), Some("review"));

        let launched = launch(&orch, &db, "builder-1").unwrap();
        assert_eq!(
            unsubjected(builder.record().cloned().unwrap()),
            unsubjected(launched.clone())
        );
        assert_eq!(
            unsubjected(step(&before, "exact").record().cloned().unwrap()),
            unsubjected(launch(&orch, &db, "exact").unwrap())
        );

        let after = preview().await;
        let review = step(&after, "review").record().cloned().unwrap();
        assert_eq!(review, predicted_review);
        assert_eq!(model_ref(&review.chosen), "codex/gpt-5.6-terra");
        assert_eq!(
            unsubjected(review),
            unsubjected(launch(&orch, &db, "review").unwrap())
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_stores_its_selection_at_launch_and_a_resumed_job_keeps_it() {
        let (orch, db, _repo) = execution(two_makers(), &[("builder-1", None, None)]).await;
        let stored = launch(&orch, &db, "builder-1").unwrap();
        assert_eq!(model_ref(&stored.chosen), "claude/opus");
        assert_eq!(stored.subject.job_id.as_deref(), Some("builder-1"));
        assert_eq!(job(&db, "builder-1").model.as_deref(), Some("opus"));

        orch.update_settings(UpdateSettings {
            models: Some(ladder(&[
                ("claude/opus", "md"),
                ("codex/gpt-5.6-sol", "lg"),
            ])),
            ..Default::default()
        })
        .unwrap();
        let now = orch
            .preview_selection(Some("p"), Some(&["lg".to_string()]), VerbKind::Session)
            .record
            .unwrap();
        assert_eq!(model_ref(&now.chosen), "codex/gpt-5.6-sol");

        select_job_model(&orch, &db, &job(&db, "builder-1")).unwrap();
        assert_eq!(
            orch.job_selection("builder-1").unwrap().as_ref(),
            Some(&stored)
        );
        db.execute("UPDATE jobs SET model = NULL WHERE id = 'builder-1'", ())
            .await
            .unwrap();
        select_job_model(&orch, &db, &job(&db, "builder-1")).unwrap();
        assert_eq!(
            orch.job_selection("builder-1").unwrap().as_ref(),
            Some(&stored)
        );
        let agent = load_agent_config(&orch, &job(&db, "builder-1"))
            .unwrap()
            .unwrap();
        assert_eq!(
            agent.selection.as_ref().map(model_ref).as_deref(),
            Some("claude/opus")
        );
        assert_eq!(agent.extras.as_ref(), Some(&stored.extras));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_forking_task_selects_on_its_forked_sessions_provider() {
        use cairn_models::managed::{claude::CLAUDE, testing};

        let codex_only: &[&str] = &["codex/gpt-5.6-sol"];
        let claude_only: &[&str] = &["claude/opus"];
        let (mut orch, db, _repo) = execution(
            codex_on_top(),
            &[
                ("task-fork", None, None),
                ("task-codex", Some(codex_only), None),
                ("updating-fork", None, None),
                ("claude-only", Some(claude_only), None),
                ("unbound", None, None),
            ],
        )
        .await;
        db.execute(
            "INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
             VALUES ('parent', 'p', 'running', 'ps', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at, backend_id)
             VALUES ('ps', 'parent', 'claude', 'open', 1, 1, 1, 'cli-1')",
            (),
        )
        .await
        .unwrap();
        for (job_id, session) in [
            ("task-fork", "fs1"),
            ("task-codex", "fs2"),
            ("updating-fork", "fs3"),
        ] {
            db.execute(
                "INSERT INTO sessions (id, job_id, backend, status, parent_session_id, sequence, created_at, updated_at)
                 VALUES (?1, ?2, 'claude', 'open', 'ps', 2, 1, 1)",
                params![session, job_id],
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE jobs SET current_session_id = ?1 WHERE id = ?2",
                params![session, job_id],
            )
            .await
            .unwrap();
        }

        let forked = launch(&orch, &db, "task-fork").unwrap();
        assert_eq!(model_ref(&forked.chosen), "claude/opus");

        launch(&orch, &db, "task-codex").unwrap_err();
        assert_eq!(orch.job_selection("task-codex").unwrap(), None);

        let release = tempfile::tempdir().unwrap();
        let claude = testing::installed_release(&CLAUDE, release.path(), "exit 1");
        assert!(claude.installed().is_some());
        let marker = release
            .path()
            .join("tools")
            .join(CLAUDE.name)
            .join("current.json");
        let mut current: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
        current["integration"] = serde_json::json!(CLAUDE.integration + 1);
        std::fs::write(marker, serde_json::to_vec(&current).unwrap()).unwrap();
        assert!(claude.installed().is_none());
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.claude = Arc::new(claude);
        orch.set_models_runtime_for_test(runtime);

        serve_claude_and_codex(
            &orch,
            ladder(&[("codex/gpt-5.6-sol", "md"), ("claude/opus", "lg")]),
        );
        let unbound = launch(&orch, &db, "unbound").unwrap();
        assert_eq!(model_ref(&unbound.chosen), "codex/gpt-5.6-sol");

        let refusals = ["claude-only", "updating-fork"].map(|id| {
            match choose_job_model(&orch, &db, &job(&db, id)) {
                Err(refusal) => refusal,
                Ok(_) => panic!("{id} must not select while Claude Code is updating"),
            }
        });
        assert!(
            refusals.iter().all(|refusal| matches!(
                refusal,
                SelectionRefusal::NoSupply(hold) if hold.reason.contains("Claude Code")
            )),
            "CLI-only and forked work must both get recoverable Claude Code holds: {refusals:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reviewer_reads_its_builders_stored_choice_and_relaxes_only_the_band() {
        let sonnet_lg: &[&str] = &["claude/sonnet", "lg"];
        let md_opus: &[&str] = &["md", "claude/opus"];
        let anthropic_only: &[&str] = &["claude/opus", "claude/sonnet"];
        let (orch, db, _repo) = execution(
            two_makers(),
            &[
                ("builder-1", Some(&["md"]), None),
                ("builder-2", Some(&["lg"]), None),
                ("review-same", None, Some("builder-1")),
                ("review-up", Some(sonnet_lg), Some("builder-1")),
                ("review-down", Some(md_opus), Some("builder-2")),
                ("review-none", Some(anthropic_only), Some("builder-2")),
                ("builder-pinned", None, None),
                ("review-pinned", None, Some("builder-pinned")),
            ],
        )
        .await;

        launch(&orch, &db, "review-same").unwrap_err();
        assert_eq!(orch.job_selection("review-same").unwrap(), None);

        assert_eq!(
            model_ref(&launch(&orch, &db, "builder-1").unwrap().chosen),
            "claude/sonnet"
        );
        assert_eq!(
            model_ref(&launch(&orch, &db, "builder-2").unwrap().chosen),
            "claude/opus"
        );

        let same = launch(&orch, &db, "review-same").unwrap();
        assert_eq!(model_ref(&same.chosen), "codex/gpt-5.6-terra");
        assert_eq!(same.band.as_deref(), Some("md"));
        assert!(same.relaxations.is_empty(), "{:?}", same.relaxations);

        let up = launch(&orch, &db, "review-up").unwrap();
        assert_eq!(model_ref(&up.chosen), "codex/gpt-5.6-sol");

        let down = launch(&orch, &db, "review-down").unwrap();
        assert_eq!(model_ref(&down.chosen), "codex/gpt-5.6-terra");

        db.execute(
            "UPDATE jobs SET model = 'opus' WHERE id = 'builder-pinned'",
            (),
        )
        .await
        .unwrap();
        let pin = launch(&orch, &db, "builder-pinned").unwrap();
        assert_eq!(model_ref(&pin.chosen), "claude/opus");
        assert_eq!(pin.band.as_deref(), Some("lg"));
        assert_eq!(pin.maker.as_deref(), Some("anthropic"));
        assert_eq!(job(&db, "builder-pinned").model.as_deref(), Some("opus"));
        let reads_pin = launch(&orch, &db, "review-pinned").unwrap();
        assert_eq!(model_ref(&reads_pin.chosen), "codex/gpt-5.6-sol");

        let open = launch(&orch, &db, "review-none").unwrap();
        assert_eq!(model_ref(&open.chosen), "claude/opus");
        assert_eq!(job(&db, "review-none").model.as_deref(), Some("opus"));
    }
}
