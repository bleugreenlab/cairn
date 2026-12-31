use cairn_config::library::LibraryRoots;
use cairn_core::db_records::DbJob;
use cairn_core::execution::jobs::load_job_conn;
use cairn_core::execution::jobs::snapshots::{
    ensure_host_agent_snapshot, ensure_job_agent_snapshot, host_skill_snapshots, job_prompt_pins,
    seat_job_selection, SnapshotFreshness,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ExecutionSnapshot, Model};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::path::PathBuf;

mod host_snapshot_tests {
    use super::*;
    use cairn_core::models::Fence;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};
    use std::sync::Arc;

    #[test]
    fn named_parent_snapshot_keeps_only_authored_instructions_after_child_edits() {
        let temp = tempfile::tempdir().unwrap();
        let roots = LibraryRoots::workspace(temp.path());
        let write = |id, markdown| {
            let dir = temp.path().join("skills").join(id);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("SKILL.md"), markdown).unwrap();
        };
        write(
            "guide",
            "---\nname: guide\ndescription: Parent\n---\n\nAuthored parent instructions.",
        );
        write(
            "topic",
            "---\nname: topic\ndescription: Original\nmetadata:\n  parent: guide\n---\n\nChild instructions.",
        );
        let agent = serde_json::from_value(serde_json::json!({
            "id": "builder", "name": "Builder", "description": "",
            "prompt": "Build", "skills": ["guide"]
        }))
        .unwrap();
        let pinned = host_skill_snapshots(&roots, &agent);
        assert_eq!(pinned.len(), 1);
        assert_eq!(
            pinned["guide"].prompt,
            cairn_core::models::SkillPrompt::inline("Authored parent instructions.")
        );

        write(
            "topic",
            "---\nname: topic\ndescription: Changed\nmetadata:\n  parent: guide\n---\n\nUpdated child instructions.",
        );
        let policy = cairn_core::config::contextual_packages::ContextualPackagesConfig::default();
        let live = cairn_config::skills::contextual_skill_groups(&roots, &policy).unwrap();
        assert_eq!(
            live.children("guide").next().unwrap().description,
            "Changed"
        );
        assert_eq!(
            serde_json::to_vec(&pinned["guide"]).unwrap(),
            serde_json::to_vec(&host_skill_snapshots(&roots, &agent)["guide"]).unwrap()
        );
    }

    fn thread_agent(prompt: &str) -> String {
        format!(
            "---\nname: Thread\ndescription: Holds an ongoing topic\ntools: mcp__cairn__read, mcp__cairn__run\nmodels: [lg]\nfence: allow\n---\n\n{prompt}\n"
        )
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        db: Arc<LocalDb>,
        orch: Orchestrator,
        agents_dir: PathBuf,
    }

    impl Fixture {
        fn write_agent(&self, id: &str, markdown: &str) {
            std::fs::write(self.agents_dir.join(format!("{id}.md")), markdown).unwrap();
        }

        async fn job(&self, job_id: &str) -> DbJob {
            let job_id = job_id.to_string();
            self.db
                .read(move |conn| {
                    let job_id = job_id.clone();
                    Box::pin(async move { load_job_conn(conn, &job_id).await })
                })
                .await
                .unwrap()
                .unwrap()
        }

        async fn job_execution_id(&self, job_id: &str) -> Option<String> {
            self.db
                .query_opt_text(
                    "SELECT execution_id FROM jobs WHERE id = ?1",
                    params![job_id],
                )
                .await
                .unwrap()
        }

        async fn snapshot(&self, execution_id: &str) -> ExecutionSnapshot {
            let json = self
                .db
                .query_opt_text(
                    "SELECT snapshot FROM executions WHERE id = ?1",
                    params![execution_id],
                )
                .await
                .unwrap()
                .expect("execution has a snapshot");
            cairn_core::config::snapshot_migrate::load(&json).unwrap()
        }

        async fn ensure(&self, job_id: &str, freshness: SnapshotFreshness) -> String {
            let job = self.job(job_id).await;
            ensure_host_agent_snapshot(&self.orch, &job, freshness)
                .await
                .unwrap()
                .expect("host execution")
        }
    }

    async fn fixture(name: &str) -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let agents_dir = config_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(
            agents_dir.join("thread.md"),
            thread_agent("Hold the topic."),
        )
        .unwrap();

        let db = Arc::new(migrated_test_db(name).await);
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = crate::execution::armed(
            Orchestrator::builder(
                Arc::new(DbState::new(db.clone(), search)),
                Arc::new(TestServicesBuilder::new().build()),
                config_dir,
                cairn_core::surface_testing::surface_ports(),
            )
            .build(),
        );

        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('t', 'p', 'general', 'active', 1, 1)",
            (),
        )
        .await
        .unwrap();

        Fixture {
            _temp: temp,
            db,
            orch,
            agents_dir,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_injects_the_original_skill_and_refuses_a_missing_or_corrupt_package() {
        use cairn_config::skills::capture_execution_skill;
        use cairn_core::execution::jobs::snapshots::pinned_skill_for_job;
        use cairn_core::models::{
            ExecutionGraphSpec, ExecutionProvenance, ExecutionSource, RecipeSnapshot,
            RequestedExecution, ResolvedExecution, TriggerContext, TriggerType,
        };

        let fx = fixture("execution-skill-restart.db").await;
        let config = &fx.orch.config_dir;
        let dir = config.join("skills/guide");
        std::fs::create_dir_all(dir.join("scripts")).unwrap();
        std::fs::create_dir_all(dir.join("references")).unwrap();
        let body = "---\nname: Guide\ndescription: Guide for the owner\n---\n\nOriginal";
        std::fs::write(dir.join("SKILL.md"), body).unwrap();
        std::fs::write(dir.join("scripts/check.sh"), "printf original").unwrap();
        std::fs::write(dir.join("references/guide.md"), "Original reference").unwrap();
        let (pin, package) = capture_execution_skill(
            &LibraryRoots::workspace(config),
            "guide",
            ExecutionSource::Preset,
        )
        .unwrap();
        let (settings, recipe) = ExecutionGraphSpec::compiled_for_test(
            "Report",
            serde_json::json!({"deliver": "report", "review": true, "skills": ["guide"]}),
        );
        let mut snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "report".into(),
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: None,
                project_id: "p".into(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snapshot.provenance = Some(ExecutionProvenance {
            requested: RequestedExecution {
                preset: Some("report".into()),
                ..Default::default()
            },
            resolved: ResolvedExecution::Declarative {
                allocator_version: "execution-contract-v1".into(),
                features: None,
                score: None,
                tier: None,
                effort: None,
                skills_pinned: vec![pin],
                settings: Box::new(settings),
            },
        });
        snapshot
            .pinned_skill_packages
            .insert("guide".into(), package);
        let owner = snapshot.declarative_owner().unwrap().to_owned();
        let (requested, resolved) =
            cairn_db::execution_provenance::encode(snapshot.provenance.as_ref().unwrap()).unwrap();
        fx.db.execute(
            "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, requested, resolved)
                VALUES ('e', 'report', 'p', 'running', 1, ?1, ?2, ?3)",
            params![snapshot.to_json().unwrap(), requested, resolved],
        )
        .await
        .unwrap();
        fx.db.execute(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, project_id, node_name, status, uri_segment, created_at, updated_at)
                VALUES ('owner','e',?1,'p','Builder','pending','builder',1,1)",
            params![owner.as_str()],
        )
        .await
        .unwrap();

        std::fs::write(dir.join("SKILL.md"), body.replace("Original", "Changed")).unwrap();
        std::fs::write(dir.join("scripts/check.sh"), "printf changed").unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(fx._temp.path().join("restart-index")).unwrap());
        let restarted = crate::execution::armed(
            Orchestrator::builder(
                Arc::new(DbState::new(fx.db.clone(), search)),
                Arc::new(TestServicesBuilder::new().build()),
                config.clone(),
                cairn_core::surface_testing::surface_ports(),
            )
            .build(),
        );
        let launch_pins = job_prompt_pins(&restarted.db.local, "owner").await.unwrap();
        let sections = launch_pins.owner_sections.as_deref().unwrap();
        assert!(sections.contains("cairn:~/report"));
        assert!(sections.contains("independent reviewer"));
        assert!(!sections.contains("pull request"));
        let reviewer_node = snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config.as_ref().is_some_and(|config| {
                    config.constraints.same_band_as.as_deref() == Some(owner.as_str())
                })
            })
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, project_id, node_name, status, uri_segment, created_at, updated_at)
                 VALUES ('reviewer','e',?1,'p','Review','pending','review',1,1)",
                params![reviewer_node.id.as_str()],
            )
            .await
            .unwrap();
        let reviewer = job_prompt_pins(&restarted.db.local, "reviewer")
            .await
            .unwrap();
        assert!(reviewer.owner_sections.is_none());
        assert!(reviewer.skills.is_empty());

        let [(pin, package)] = launch_pins.skills.as_slice() else {
            panic!("Expected one frozen owner skill");
        };
        let prompt = cairn_config::skills::pinned_skill_prompt(pin, package).unwrap();
        assert!(prompt.contains("Original"));
        assert!(!prompt.contains("Changed"));
        let (_, pinned) = pinned_skill_for_job(&fx.db, "owner", "guide")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pinned.files["scripts/check.sh"], b"printf original");
        assert_eq!(pinned.files["references/guide.md"], b"Original reference");

        for missing in [false, true] {
            if missing {
                snapshot.pinned_skill_packages.clear();
            } else {
                snapshot
                    .pinned_skill_packages
                    .get_mut("guide")
                    .unwrap()
                    .files
                    .insert("SKILL.md".into(), b"altered".to_vec());
            }
            fx.db
                .execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
                    params![snapshot.to_json().unwrap()],
                )
                .await
                .unwrap();
            let error = job_prompt_pins(&restarted.db.local, "owner")
                .await
                .err()
                .expect("Damaged pins must refuse launch");
            assert!(error.contains("guide"), "{error}");
            assert!(pinned_skill_for_job(&fx.db, "owner", "guide")
                .await
                .is_err());
        }
    }

    async fn seed_thread_session(fx: &Fixture, model: Option<&str>) {
        fx.db
            .execute(
                "INSERT INTO jobs (
                    id, thread_id, project_id, status, agent_config_id, current_session_id,
                    node_name, uri_segment, model, created_at, updated_at
                 ) VALUES ('j', 't', 'p', 'idle', 'thread', 's', 'thread', 'thread', ?1, 1, 1)",
                params![model],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                 VALUES('s','j','claude','open',1,1,1)",
                (),
            )
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thread_session_with_no_model_selects_from_its_agents_allotment() {
        use crate::execution::jobs::node_selection::tests as selection;
        use cairn_config::allotment::model_ref;
        use cairn_core::execution::jobs::config_loading::load_agent_config;
        use cairn_core::execution::jobs::node_selection::select_job_model;

        let fx = fixture("host-select-thread.db").await;
        seed_thread_session(&fx, None).await;
        selection::serve_claude_and_codex(&fx.orch, selection::codex_on_top());

        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        let stored = fx
            .orch
            .job_selection("j")
            .unwrap()
            .expect("a thread's first launch stores its selection");
        assert_eq!(model_ref(&stored.chosen), "codex/gpt-5.6-sol");
        assert_eq!(stored.extras.reasoning_effort, None, "{stored:?}");
        assert_eq!(fx.job("j").await.model.as_deref(), Some("gpt-5.6-sol"));
        assert_eq!(
            fx.db
                .query_opt_text("SELECT backend FROM sessions WHERE id = 's'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("codex"),
            "the unstarted session moves to the chosen provider"
        );

        fx.ensure("j", SnapshotFreshness::Tracking).await;
        let agent = load_agent_config(&fx.orch, &fx.job("j").await)
            .unwrap()
            .unwrap();
        assert_eq!(
            agent.selection.as_ref().map(model_ref).as_deref(),
            Some("codex/gpt-5.6-sol")
        );
        assert_eq!(agent.extras.as_ref(), Some(&stored.extras));

        selection::serve_claude_and_codex(&fx.orch, selection::two_makers());
        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        assert_eq!(fx.orch.job_selection("j").unwrap().as_ref(), Some(&stored));

        let mut pool_record = stored;
        pool_record.extras.reasoning_effort = Some("medium".into());
        let record_json = serde_json::to_string(&pool_record).unwrap();
        fx.db
            .execute(
                "UPDATE jobs SET selection = ?1 WHERE id = 'j'",
                params![record_json.as_str()],
            )
            .await
            .unwrap();
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
        cairn_core::execution::snapshot_edit::update_execution_agent(
            &fx.orch,
            &execution_id,
            "thread",
            serde_json::json!({ "prompt": "Revised thread prompt." }),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            fx.orch.job_selection("j").unwrap().as_ref(),
            Some(&pool_record)
        );
        seat_job_selection(&fx.orch, "j", &pool_record.chosen)
            .await
            .unwrap();
        assert_eq!(
            fx.orch.job_selection("j").unwrap().as_ref(),
            Some(&pool_record)
        );

        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        fx.ensure("j", SnapshotFreshness::Tracking).await;
        let agent = load_agent_config(&fx.orch, &fx.job("j").await)
            .unwrap()
            .unwrap();
        assert_eq!(agent.prompt, "Revised thread prompt.");
        assert_eq!(
            agent.extras.unwrap().reasoning_effort.as_deref(),
            Some("medium")
        );
        assert_eq!(
            fx.orch.job_selection("j").unwrap().as_ref(),
            Some(&pool_record)
        );

        let mut stale_job = fx.job("j").await;
        let custom = cairn_core::models::ModelSelection::new("custom", Model::new("gpt-5.6-sol"));
        seat_job_selection(&fx.orch, "j", &custom).await.unwrap();
        assert!(fx.orch.job_selection("j").unwrap().is_none());
        let agent = cairn_core::execution::jobs::config_loading::load_launch_agent_config(
            &fx.orch,
            &mut stale_job,
        )
        .unwrap()
        .unwrap();
        assert_eq!(agent.selection.as_ref(), Some(&custom));

        let neon = cairn_core::models::ModelSelection::new("agy", Model::new("gemini-4-neon-high"));
        for pin in [&custom, &neon] {
            seat_job_selection(&fx.orch, "j", pin).await.unwrap();
            let mut snapshot = serde_json::to_value(fx.snapshot(&execution_id).await).unwrap();
            snapshot["agents"]["thread"]
                .as_object_mut()
                .unwrap()
                .remove("editedKeys");
            fx.db
                .execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                    params![snapshot.to_string(), execution_id.as_str()],
                )
                .await
                .unwrap();
            fx.db
                .execute(
                    "UPDATE jobs SET selection = ?1 WHERE id = 'j'",
                    params![record_json.as_str()],
                )
                .await
                .unwrap();
            fx.ensure("j", SnapshotFreshness::Tracking).await;
            let snapshot = fx.snapshot(&execution_id).await;
            assert_eq!(snapshot.agents["thread"].selection.as_ref(), Some(pin));
            let agent = load_agent_config(&fx.orch, &fx.job("j").await)
                .unwrap()
                .unwrap();
            assert_eq!(agent.selection.as_ref(), Some(pin));
        }
        seat_job_selection(&fx.orch, "j", &neon).await.unwrap();
        let agent = cairn_core::execution::jobs::config_loading::load_launch_agent_config(
            &fx.orch,
            &mut stale_job,
        )
        .unwrap()
        .unwrap();
        assert_eq!(stale_job.model.as_deref(), Some("gemini-4-neon-high"));
        assert_eq!(
            cairn_core::internal::backends::effective_backend_name(
                agent.selection.as_ref(),
                stale_job.model.as_deref()
            )
            .as_deref(),
            Some("agy"),
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thread_keeps_the_provider_its_selection_chose_for_a_bare_tag() {
        use crate::execution::jobs::node_selection::tests as selection;
        use cairn_config::allotment::model_ref;
        use cairn_core::execution::jobs::config_loading::load_agent_config;
        use cairn_core::execution::jobs::node_selection::select_job_model;

        let fx = fixture("host-select-ollama.db").await;
        seed_thread_session(&fx, None).await;
        selection::serve_only_ollama(&fx.orch);
        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        assert_eq!(
            fx.job("j").await.model.as_deref(),
            Some(selection::OLLAMA_TAG)
        );

        for pass in ["created", "refreshed"] {
            fx.ensure("j", SnapshotFreshness::Tracking).await;
            let job = fx.job("j").await;
            let agent = load_agent_config(&fx.orch, &job).unwrap().unwrap();
            assert_eq!(
                agent.selection.as_ref().map(model_ref),
                Some(format!("ollama/{}", selection::OLLAMA_TAG)),
                "{pass}"
            );
            assert_eq!(
                cairn_core::internal::backends::effective_backend_name(
                    agent.selection.as_ref(),
                    job.model.as_deref()
                )
                .as_deref(),
                Some("ollama"),
                "{pass}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thread_that_already_ran_is_not_reselected() {
        use crate::execution::jobs::node_selection::tests as selection;
        use cairn_core::execution::jobs::node_selection::select_job_model;

        let fx = fixture("host-select-started.db").await;
        seed_thread_session(&fx, None).await;
        fx.db
            .execute(
                "UPDATE sessions SET backend_id = 'cli-1' WHERE id = 's'",
                (),
            )
            .await
            .unwrap();
        selection::serve_claude_and_codex(&fx.orch, selection::two_makers());

        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        assert_eq!(fx.orch.job_selection("j").unwrap(), None);
        assert_eq!(fx.job("j").await.model, None);
    }

    #[tokio::test]
    async fn thread_run_resolves_its_fence_through_the_ordinary_walk() {
        let fx = fixture("host-snapshot-fence-walk.db").await;
        let shipped = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../packs/core/agents/thread.md"),
        )
        .unwrap();
        fx.write_agent("thread", &shipped);
        seed_thread_session(&fx, None).await;
        fx.db
            .execute(
                "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
                 VALUES ('r', 'p', 'j', 'live', 1, 1, 'resume')",
                (),
            )
            .await
            .unwrap();

        assert_eq!(
            cairn_core::authorization::fence::resolve_fence_policy(&fx.orch, Some("r")).await,
            None,
            "before the ensure there is no snapshot to resolve through"
        );

        fx.ensure("j", SnapshotFreshness::Tracking).await;

        assert_eq!(
            cairn_core::authorization::fence::resolve_fence_policy(&fx.orch, Some("r")).await,
            Some(Fence::Ask),
            "a new thread takes the shipped definition's fence"
        );
    }

    async fn pin_existing_thread_fences(fx: &Fixture) {
        let migration = cairn_core_base::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "pin_existing_thread_fences")
            .expect("the migration is in the lineage");
        fx.db.execute_batch(migration.sql()).await.unwrap();
    }

    async fn stored_snapshot(fx: &Fixture, execution_id: &str) -> String {
        fx.db
            .query_opt_text(
                "SELECT snapshot FROM executions WHERE id = ?1",
                params![execution_id],
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn store_snapshot(fx: &Fixture, execution_id: &str, snapshot: &str) {
        fx.db
            .execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                params![snapshot, execution_id],
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_existing_thread_keeps_allow_and_still_follows_its_definition() {
        for (name, edited_keys, stamped, audited, thread_status, expected) in [
            (
                "pin-tracked.db",
                Some(serde_json::json!([])),
                false,
                false,
                "active",
                vec!["fence"],
            ),
            (
                "pin-edited.db",
                Some(serde_json::json!(["extras", "providerAccount"])),
                false,
                false,
                "closed",
                vec!["extras", "fence", "providerAccount"],
            ),
            (
                "pin-legacy.db",
                None,
                false,
                false,
                "active",
                vec!["extras", "fence", "providerAccount", "selection"],
            ),
            (
                "pin-legacy-audited.db",
                None,
                true,
                true,
                "active",
                vec![
                    "description",
                    "extras",
                    "fence",
                    "providerAccount",
                    "selection",
                ],
            ),
        ] {
            let fx = fixture(name).await;
            seed_thread_session(&fx, Some("sonnet")).await;
            let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
            let mut raw = serde_json::to_value(fx.snapshot(&execution_id).await).unwrap();
            let agent = raw["agents"]["thread"].as_object_mut().unwrap();
            assert_eq!(agent["fence"], "allow");
            agent.insert(
                "extras".into(),
                serde_json::json!({"reasoningEffort": "high"}),
            );
            agent.insert(
                "providerAccount".into(),
                serde_json::json!({"account": "chosen-account"}),
            );
            agent.remove("editedKeys");
            if let Some(keys) = &edited_keys {
                agent.insert("editedKeys".into(), keys.clone());
            }
            if stamped {
                agent.insert("editedAt".into(), 1.into());
            }
            store_snapshot(&fx, &execution_id, &raw.to_string()).await;
            if audited {
                fx.db.execute(
                    "INSERT INTO execution_agent_edits (id, execution_id, agent_id, created_at, changed, before, after) VALUES ('edit', ?1, 'thread', 1, ?2, '{}', '{}')",
                    params![execution_id.as_str(), r#"["description"]"#],
                ).await.unwrap();
            }
            fx.db
                .execute(
                    "UPDATE threads SET status = ?1 WHERE id = 't'",
                    params![thread_status],
                )
                .await
                .unwrap();

            pin_existing_thread_fences(&fx).await;
            let migrated = stored_snapshot(&fx, &execution_id).await;
            let mut wanted = raw.clone();
            wanted["agents"]["thread"]["editedKeys"] = serde_json::json!(expected);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&migrated).unwrap(),
                wanted,
                "{name}: only the edited keys change"
            );
            pin_existing_thread_fences(&fx).await;
            assert_eq!(
                stored_snapshot(&fx, &execution_id).await,
                migrated,
                "{name}"
            );

            fx.write_agent(
                "thread",
                &thread_agent("Hold the topic, revised.").replace("fence: allow\n", ""),
            );
            fx.ensure("j", SnapshotFreshness::Tracking).await;
            let snapshot = fx.snapshot(&execution_id).await;
            let agent = &snapshot.agents["thread"];
            assert_eq!(agent.fence, Some(Fence::Allow), "{name}");
            assert!(agent.prompt.contains("revised"), "{name}");
            assert_eq!(
                agent.selection.as_ref().unwrap().model.as_str(),
                "sonnet",
                "{name}"
            );
            if expected.contains(&"extras") {
                assert_eq!(
                    agent.extras.as_ref().unwrap().reasoning_effort.as_deref(),
                    Some("high"),
                    "{name}"
                );
                assert_eq!(
                    serde_json::to_value(&agent.provider_account).unwrap(),
                    serde_json::json!({"account": "chosen-account"}),
                    "{name}"
                );
            }
        }
    }

    #[tokio::test]
    async fn pinning_thread_fences_leaves_every_other_snapshot_alone() {
        let fx = fixture("pin-untouched.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
        fx.db
            .execute_script(format!(
                "INSERT INTO jobs (id, parent_job_id, thread_id, execution_id, project_id, status, agent_config_id, node_name, uri_segment, created_at, updated_at)
                   VALUES ('delegated', 'j', 't', '{execution_id}', 'p', 'idle', 'explore', 'explore', 'explore', 1, 1);
                 INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
                   VALUES ('ordinary', 'r', 'p', 'running', 1, '{{\"agents\":{{\"thread\":{{\"fence\":\"allow\",\"editedKeys\":[]}}}}}}', 'manual');
                 INSERT INTO jobs (id, execution_id, project_id, status, agent_config_id, node_name, uri_segment, created_at, updated_at)
                   VALUES ('builder', 'ordinary', 'p', 'idle', 'thread', 'builder', 'builder', 1, 1);"
            ))
            .await
            .unwrap();
        let ordinary = stored_snapshot(&fx, "ordinary").await;
        for thread in [
            r#"{"fence":"ask","editedKeys":[]}"#,
            r#"{"fence":"deny","editedKeys":["fence"]}"#,
            r#"{"editedKeys":[]}"#,
        ] {
            let snapshot = format!(
                r#"{{"agents":{{"thread":{thread},"explore":{{"fence":"allow","editedKeys":[]}}}}}}"#
            );
            store_snapshot(&fx, &execution_id, &snapshot).await;
            pin_existing_thread_fences(&fx).await;
            assert_eq!(stored_snapshot(&fx, &execution_id).await, snapshot);
        }
        store_snapshot(&fx, &execution_id, "not json").await;
        pin_existing_thread_fences(&fx).await;
        assert_eq!(stored_snapshot(&fx, &execution_id).await, "not json");
        assert_eq!(stored_snapshot(&fx, "ordinary").await, ordinary);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn held_and_in_progress_legacy_steps_load_their_frozen_instructions() {
        use cairn_core::execution::jobs::config_loading::load_launch_agent_config;

        let fx = fixture("retired-agent-frozen-launch.db").await;
        seed_thread_session(&fx, None).await;
        for (status, id, prompt, read_only) in [
            ("held", "Build", "Finish the held implementation.", false),
            (
                "running",
                "PR-Review",
                "Review the completed implementation.",
                true,
            ),
        ] {
            let snapshot = serde_json::json!({
                "recipe": {
                    "id": "build", "name": "Build", "description": null,
                    "trigger": "manual", "nodes": [], "edges": []
                },
                "agents": {
                    (id): { "id": id, "name": id, "description": "", "prompt": prompt,
                            "readOnly": read_only, "tools": [] }
                },
                "skills": {},
                "triggerContext": { "projectId": "p", "triggerType": "manual" },
                "createdAt": 1
            })
            .to_string();
            fx.db.execute(
                "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
                 VALUES (?1, 'build', 'p', ?1, 1, ?2, 'manual')",
                params![status, snapshot],
            ).await.unwrap();
            fx.db.execute(
                "UPDATE jobs SET thread_id = NULL, execution_id = ?1, agent_config_id = ?2 WHERE id = 'j'",
                params![status, id],
            ).await.unwrap();
            let mut job = fx.job("j").await;
            let agent = load_launch_agent_config(&fx.orch, &mut job)
                .unwrap()
                .unwrap();
            assert_eq!(agent.id, id);
            assert_eq!(agent.prompt, prompt);
            assert_eq!(agent.read_only, read_only);
        }
        fx.db
            .execute(
                "UPDATE jobs SET agent_config_id = 'Planner' WHERE id = 'j'",
                (),
            )
            .await
            .unwrap();
        let error = load_launch_agent_config(&fx.orch, &mut fx.job("j").await)
            .expect_err("an unsnapshotted retired agent must not start");
        assert!(error.contains("no saved instructions"), "{error}");
    }

    #[tokio::test]
    async fn backfill_repairs_a_delegation_only_snapshot_and_keeps_its_packets() {
        let fx = fixture("host-snapshot-backfill-delegation.db").await;
        seed_thread_session(&fx, Some("opus")).await;

        let delegated = serde_json::json!({
            "id": "pkt-1",
            "parentJobId": "j",
            "origin": "task_tool",
            "title": "Review",
            "problemStatement": "Review the change",
            "agentConfigId": "pr-review",
            "ownership": { "cwd": "/tmp/p" },
            "outputContract": { "schemaType": "return" },
            "status": "pending",
            "createdAt": 1
        });
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "host-j", "name": "Session Host", "description": null,
                "trigger": "manual", "nodes": [], "edges": []
            },
            "agents": {
                "pr-review": {
                    "id": "pr-review", "name": "PR Review", "description": "",
                    "prompt": "review", "tools": [], "disallowedTools": null, "skills": null
                }
            },
            "skills": {},
            "triggerContext": { "issueId": null, "projectId": "p", "triggerType": "manual" },
            "delegatedPackets": [delegated],
            "createdAt": 1
        })
        .to_string();
        fx.db
            .execute(
                "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
                 VALUES ('e', 'host-j', 'p', 'running', 1, ?1, 'manual')",
                params![snapshot.as_str()],
            )
            .await
            .unwrap();
        fx.db
            .execute("UPDATE jobs SET execution_id = 'e' WHERE id = 'j'", ())
            .await
            .unwrap();

        let stale_job = fx.job("j").await;
        let selection =
            cairn_core::models::ModelSelection::new("agy", Model::new("gemini-4-neon-high"));
        let execution_id = seat_job_selection(&fx.orch, "j", &selection).await.unwrap();
        fx.write_agent(
            "thread",
            &thread_agent("Revised while tracking.")
                .replace("models: [lg]", "models: [claude/gemini-4-neon-high]"),
        );
        ensure_host_agent_snapshot(&fx.orch, &stale_job, SnapshotFreshness::Tracking)
            .await
            .unwrap();

        assert_eq!(
            execution_id, "e",
            "the repair is in place, not a second host"
        );
        let repaired = fx.snapshot("e").await;
        assert_eq!(
            repaired.agents["thread"].selection.as_ref(),
            Some(&selection)
        );
        assert!(repaired.agents["thread"].edited_keys.is_empty());
        assert!(repaired.agents["thread"]
            .prompt
            .contains("Revised while tracking."));
        assert_eq!(
            fx.job("j").await.model.as_deref(),
            Some("gemini-4-neon-high")
        );
        assert!(
            repaired.agents.contains_key("pr-review"),
            "the delegated agent must survive the repair"
        );
        assert_eq!(
            repaired.inline_delegated_packets.len(),
            1,
            "the packets booked in this snapshot must survive the repair"
        );
    }

    #[tokio::test]
    async fn edited_model_and_account_keep_tracking_the_prompt() {
        use super::super::node_selection::tests as selection;
        let fx = fixture("host-snapshot-tracking-refresh.db").await;
        seed_thread_session(&fx, None).await;
        selection::serve_claude_and_codex(&fx.orch, selection::codex_on_top());
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
        let pin = cairn_core::models::ModelSelection::new("claude", Model::new("sonnet"));
        let account = serde_json::json!({"account": "chosen-account"});
        cairn_core::execution::snapshot_edit::update_execution_agent(
            &fx.orch,
            &execution_id,
            "thread",
            serde_json::json!({ "selection": pin, "providerAccount": account }),
            None,
            None,
        )
        .await
        .unwrap();
        fx.write_agent("thread", &thread_agent("Hold the topic, revised."));
        fx.ensure("j", SnapshotFreshness::Tracking).await;
        let snapshot = fx.snapshot(&execution_id).await;
        let agent = &snapshot.agents["thread"];
        assert!(agent.prompt.contains("revised"));
        assert_eq!(agent.selection.as_ref(), Some(&pin));
        assert_eq!(
            serde_json::to_value(&agent.provider_account).unwrap(),
            account
        );
        assert_eq!(
            agent.edited_keys,
            std::collections::BTreeSet::from([
                "selection".to_string(),
                "providerAccount".to_string(),
            ])
        );
    }

    #[tokio::test]
    async fn legacy_customization_metadata_does_not_freeze_the_prompt() {
        for (stamped, audited, name) in [
            (true, false, "legacy-unaudited.db"),
            (true, true, "legacy-audited.db"),
            (false, false, "legacy-unstamped.db"),
        ] {
            let fx = fixture(name).await;
            seed_thread_session(&fx, Some("sonnet")).await;
            let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
            let mut raw = serde_json::to_value(fx.snapshot(&execution_id).await).unwrap();
            let agent = raw["agents"]["thread"].as_object_mut().unwrap();
            agent.remove("editedKeys");
            agent.remove("editedAt");
            if stamped {
                agent.insert("editedAt".into(), 1.into());
            }
            agent.insert(
                "extras".into(),
                serde_json::json!({"reasoningEffort": "high"}),
            );
            agent.insert(
                "providerAccount".into(),
                serde_json::json!({"account": "chosen-account"}),
            );
            let json = raw.to_string();
            fx.db
                .execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                    params![json.as_str(), execution_id.as_str()],
                )
                .await
                .unwrap();
            if audited {
                fx.db.execute(
                    "INSERT INTO execution_agent_edits (id, execution_id, agent_id, created_at, changed, before, after) VALUES ('edit', ?1, 'thread', 1, ?2, '{}', '{}')",
                    params![execution_id.as_str(), r#"["selection","providerAccount"]"#],
                ).await.unwrap();
            }
            fx.write_agent("thread", &thread_agent("Current definition prompt."));
            fx.ensure("j", SnapshotFreshness::Tracking).await;
            let snapshot = fx.snapshot(&execution_id).await;
            let agent = &snapshot.agents["thread"];
            assert!(agent.prompt.contains("Current definition prompt."));
            assert_eq!(agent.selection.as_ref().unwrap().model.as_str(), "sonnet");
            assert_eq!(
                serde_json::to_value(&agent.provider_account).unwrap(),
                serde_json::json!({"account": "chosen-account"})
            );
            assert!(!agent.edited_keys.contains("prompt"));
            assert!(agent.edited_keys.contains("extras"));
            assert_eq!(
                agent.extras.as_ref().unwrap().reasoning_effort.as_deref(),
                Some("high")
            );
        }
    }

    #[tokio::test]
    async fn an_edited_prompt_stays_while_other_fields_follow_the_definition() {
        let fx = fixture("host-snapshot-edit-freezes.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;

        let mut edited = fx.snapshot(&execution_id).await.agents["thread"].clone();
        edited.prompt = "Customized for this thread.".to_string();
        cairn_core::execution::snapshot_edit::update_execution_agent(
            &fx.orch,
            &execution_id,
            "thread",
            serde_json::json!({ "prompt": edited.prompt }),
            None,
            None,
        )
        .await
        .unwrap();

        fx.write_agent(
            "thread",
            &thread_agent("Hold the topic, revised.").replace("fence: allow", "fence: ask"),
        );
        fx.ensure("j", SnapshotFreshness::Tracking).await;

        assert_eq!(
            fx.snapshot(&execution_id).await.agents["thread"].fence,
            Some(Fence::Ask)
        );
        assert_eq!(
            fx.snapshot(&execution_id).await.agents["thread"].prompt,
            "Customized for this thread.",
            "an explicit edit must not be reverted by a file change"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegated_recovery_keeps_the_selected_provider() {
        use cairn_config::allotment::AllotmentEntry;
        use cairn_core::execution::jobs::lifecycle::continue_job_launch_locked_for_recovery;
        use cairn_core::execution::model_selection::{
            Requirement, RequirementSource, SelectionRecord,
        };
        use cairn_core::models::ModelSelection;

        let fx = fixture("delegated-recovery-provider.db").await;
        seed_thread_session(&fx, None).await;
        let default = ModelSelection::new("claude", Model::new("sonnet"));
        let execution_id = seat_job_selection(&fx.orch, "j", &default).await.unwrap();
        fx.db
            .execute(
                "INSERT INTO jobs (
                    id, parent_job_id, execution_id, thread_id, project_id, status,
                    agent_config_id, current_session_id, node_name, uri_segment, model,
                    created_at, updated_at
                 ) VALUES ('child', 'j', ?1, 't', 'p', 'idle', 'thread', 'agy-session',
                           'child', 'child', 'gemini-4-neon', 1, 1)",
                params![execution_id],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO sessions (
                    id, job_id, backend, status, terminal_reason, sequence,
                    created_at, updated_at, closed_at
                 ) VALUES ('agy-session', 'child', 'agy', 'closed', ?1, 1, 1, 1, 1)",
                params![cairn_domain::ALREADY_TERMINAL_RECONCILED_REASON],
            )
            .await
            .unwrap();

        let chosen = ModelSelection::new("agy", Model::new("gemini-4-neon"));
        fx.orch
            .store_job_selection(
                "child",
                &SelectionRecord {
                    allotment: vec![AllotmentEntry::Model(chosen.clone())],
                    requirement: Requirement {
                        effort: None,
                        source: RequirementSource::AllotmentTop,
                        note: "delegated override".into(),
                    },
                    band: None,
                    candidates: vec![],
                    task: None,
                    chosen,
                    maker: None,
                    account: None,
                    extras: Default::default(),
                    relaxations: vec![],
                    provenance: "delegated override".into(),
                    subject: Default::default(),
                },
            )
            .unwrap();

        let lock = fx.orch.job_launch_lock("child");
        let launch =
            continue_job_launch_locked_for_recovery(&fx.orch, "child", None, lock.lock().unwrap());
        assert_eq!(
            fx.db
                .query_opt_text(
                    "SELECT s.backend FROM jobs j JOIN sessions s ON s.id = j.current_session_id
                     WHERE j.id = 'child' AND s.sequence = 2 AND s.parent_session_id = 'agy-session'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("agy"),
            "recovery must persist an Agy successor: {launch:?}"
        );
    }

    #[tokio::test]
    async fn an_execution_owned_snapshot_stays_frozen() {
        let fx = fixture("host-snapshot-frozen-execution.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;

        fx.write_agent("thread", &thread_agent("Hold the topic, revised."));
        fx.ensure("j", SnapshotFreshness::Frozen).await;

        assert!(
            !fx.snapshot(&execution_id).await.agents["thread"]
                .prompt
                .contains("revised"),
            "a frozen host must not pick up a file change"
        );
    }

    #[tokio::test]
    async fn an_agentless_job_still_gets_a_host_execution() {
        let fx = fixture("host-snapshot-agentless.db").await;
        fx.db
            .execute(
                "INSERT INTO jobs (id, project_id, status, node_name, uri_segment, created_at, updated_at)
                 VALUES ('j', 'p', 'running', 'flow', 'flow', 1, 1)",
                (),
            )
            .await
            .unwrap();

        let execution_id = fx.ensure("j", SnapshotFreshness::Frozen).await;

        assert_eq!(
            fx.job_execution_id("j").await.as_deref(),
            Some(execution_id.as_str())
        );
        assert!(fx.snapshot(&execution_id).await.agents.is_empty());
    }

    #[tokio::test]
    async fn an_unresolvable_agent_refuses_to_establish_the_invariant() {
        let fx = fixture("host-snapshot-unresolvable-agent.db").await;
        seed_thread_session(&fx, None).await;
        std::fs::remove_file(fx.agents_dir.join("thread.md")).unwrap();

        let job = fx.job("j").await;
        ensure_host_agent_snapshot(&fx.orch, &job, SnapshotFreshness::Tracking)
            .await
            .expect_err("an agent that cannot be resolved has no snapshot to stand in for it");

        assert_eq!(fx.job_execution_id("j").await, None);
    }

    #[tokio::test]
    async fn an_unresolvable_agent_keeps_a_snapshot_that_already_exists() {
        let fx = fixture("host-snapshot-unresolvable-refresh.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
        std::fs::remove_file(fx.agents_dir.join("thread.md")).unwrap();

        assert_eq!(
            fx.ensure("j", SnapshotFreshness::Tracking).await,
            execution_id
        );
        assert!(!fx.snapshot(&execution_id).await.agents["thread"]
            .prompt
            .is_empty());
    }

    #[tokio::test]
    async fn a_thread_is_configurable_before_its_first_turn() {
        let fx = fixture("host-snapshot-before-first-turn.db").await;
        seed_thread_session(&fx, None).await;
        assert_eq!(
            fx.job_execution_id("j").await,
            None,
            "a session job takes no execution until it launches or is edited"
        );

        let execution_id = ensure_job_agent_snapshot(&fx.orch, "j")
            .await
            .unwrap()
            .expect("host execution");

        assert_eq!(
            fx.job_execution_id("j").await.as_deref(),
            Some(execution_id.as_str())
        );
        assert!(fx
            .snapshot(&execution_id)
            .await
            .agents
            .contains_key("thread"));
    }
}

mod resolution_tests {
    #[test]
    fn completed_ask_event_metadata_keeps_canonical_receipt_provenance() {
        let receipt = cairn_db::models::ResolutionReceipt {
            id: Some("receipt-1".into()),
            surface: "channel_reply".into(),
            provider: Some("discord".into()),
            conversation: Some("discord:guild/channel".into()),
            actor: Some("discord:guild/channel:user-7".into()),
            resolved_at: 1_786_590_123,
        };
        let metadata = serde_json::json!({ "resolution": receipt });
        assert_eq!(metadata["resolution"]["provider"], "discord");
        assert_eq!(
            metadata["resolution"]["conversation"],
            "discord:guild/channel"
        );
        assert_eq!(
            metadata["resolution"]["actor"],
            "discord:guild/channel:user-7"
        );
        assert_eq!(metadata["resolution"]["resolvedAt"], 1_786_590_123_i64);
    }
}
