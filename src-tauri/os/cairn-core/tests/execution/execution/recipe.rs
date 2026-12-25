use cairn_config::allotment::{model_ref, AllotmentEntry};
use cairn_core::config::project_source_context::ProjectSourceContext;
use cairn_core::config::{agents as config_agents, library_roots};
use cairn_core::execution::canonical;
use cairn_core::execution::recipe::{
    build_execution_snapshot_from_files, carry_former_name, check_node_constraints,
    get_selected_recipe, insert_issue_execution_atomic, prepare_issue_launch,
    preview_execution_launch, resolve_execution_owner, resolve_launch_nodes, IssueLaunch,
    LaunchGates, LaunchIntent, LaunchOverrides, LaunchSelectionOverride, NewExecution,
    ResolvedLaunchNode,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{
    BranchTarget, ExecutionSnapshot, LaunchCustomization, ModelSelection, RecipeEdgeType,
    RecipeNode, RecipeNodeType, RecipeSnapshot, TriggerType,
};
use cairn_db::turso::params;
use std::sync::Arc;

mod tests {
    use super::*;
    use cairn_config::allotment::parse_model_ref;

    #[test]
    fn execution_owner_preflight_pins_addons_and_refuses_incompatible_roles() {
        use cairn_config::library::{test_support, LibraryKind, ProjectTrust};
        use cairn_domain::ExecutionSettings;
        use serde_json::json;

        let home = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        test_support::install_pack_lock(home.path(), "core", &[(LibraryKind::Addon, "removed")]);
        let roots = LibraryRoots::workspace(home.path()).with_project(test_support::project(
            repo.path(),
            "sample",
            ProjectTrust::Untrusted,
        ));
        let write = |kind, id, body| test_support::write_item(home.path(), kind, id, body);
        write(
            LibraryKind::Agent,
            "agent",
            "---\nname: Agent\ndescription: Fixture agent\nmodels: [sm]\n---\nOwner",
        );
        write(
            LibraryKind::Agent,
            "reader",
            "---\nname: Reader\ndescription: Fixture agent\nreadOnly: true\n---\nReader",
        );
        for (id, definition) in [
            (
                "plan",
                include_str!("../../../../../packs/core/addons/plan.md"),
            ),
            (
                "team",
                include_str!("../../../../../packs/core/addons/team.md"),
            ),
            (
                "coordinate",
                include_str!("../../../../../packs/core/addons/coordinate.md"),
            ),
        ] {
            write(LibraryKind::Addon, id, definition);
        }
        write(LibraryKind::Addon, "invalid", "---\nunknown: true\n---\n");
        test_support::write_pack_item(
            home.path(),
            "core",
            LibraryKind::Agent,
            "inference-profiler",
            "---\nname: Inference profiler\ndescription: Fixture agent\nsystem: true\n---\nSystem",
        );
        test_support::write_item(
            &repo.path().join(".cairn"),
            LibraryKind::Addon,
            "local-addon",
            "---\nname: Project addon\n---\nLocal",
        );

        let resolve = |input, target| {
            let mut settings = serde_json::from_value::<ExecutionSettings>(input)
                .unwrap()
                .resolve(&ExecutionSettings::default())
                .unwrap();
            resolve_execution_owner(&roots, &mut settings, None, target)?;
            Ok::<_, String>(settings)
        };
        let effective = resolve(
            json!({"agent":"reader","addons":["team","PLAN","team"]}),
            BranchTarget::New,
        )
        .unwrap();
        assert_eq!(effective.addons, ["plan", "team"]);
        assert_eq!(effective.models, [AllotmentEntry::Pool("lg".into())]);
        assert!(effective.addons_pinned.iter().all(|pin| {
            pin.address.starts_with("cairn://") && !pin.revision.is_empty() && !pin.body.is_empty()
        }));
        let refusals = [
            (
                json!({"agent":"reader","addons":[]}),
                BranchTarget::New,
                "read-only",
            ),
            (
                json!({"addons":["coordinate"],"deliver":"report"}),
                BranchTarget::New,
                "Use a Thread",
            ),
            (
                json!({"addons":["coordinate"]}),
                BranchTarget::Base,
                "Use a Thread",
            ),
            (
                json!({"addons":["coordinate","team"],"agent":"reader"}),
                BranchTarget::New,
                "Use a Thread",
            ),
            (
                json!({"agent":"inference-profiler","addons":[]}),
                BranchTarget::New,
                "system worker",
            ),
        ];
        for (input, target, expected) in refusals {
            let refusal = resolve(input, target).unwrap_err();
            assert!(refusal.contains(expected), "{refusal}");
        }
        for (id, expected) in [
            ("absent", "not found"),
            ("cairn://packs/core/addons/removed", "was removed"),
            ("invalid", "unknown"),
            ("local-addon", "has not been trusted"),
        ] {
            let refusal = resolve(json!({"addons":[id]}), BranchTarget::New)
                .unwrap_err()
                .to_ascii_lowercase();
            assert!(refusal.contains(expected), "{refusal}");
        }
    }

    #[test]
    fn a_former_name_is_carried_only_when_no_file_answers_it() {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        std::fs::write(
            config_dir.join("recipes/build.yaml"),
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"),
        )
        .unwrap();
        let roots = LibraryRoots::workspace(config_dir);
        assert_eq!(
            carry_former_name(&roots, "PlanBuild").unwrap(),
            ("build".to_string(), Some("PlanBuild".to_string()))
        );
        std::fs::write(
            config_dir.join("recipes/planbuild.yaml"),
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"),
        )
        .unwrap();
        assert_eq!(
            carry_former_name(&roots, "planbuild").unwrap(),
            ("planbuild".to_string(), None)
        );
    }
    use cairn_config::allotment::NodeConstraints;
    #[allow(unused_imports)]
    use cairn_config::library::{LibraryRoots, Origin};
    use cairn_core::execution::model_selection::testing::{run_entries, windows};
    use cairn_core::models::{AgentNodeConfig, Model, NodePosition, RecipeEdge, RecipeTrigger};

    fn install_declarative_fixture(orch: &Orchestrator) {
        for (path, body) in [
            (
                "agents/agent.md",
                include_str!("../../../../../packs/core/agents/agent.md"),
            ),
            (
                "agents/review.md",
                include_str!("../../../../../packs/core/agents/review.md"),
            ),
            (
                "addons/plan.md",
                include_str!("../../../../../packs/core/addons/plan.md"),
            ),
            (
                "recipes/build.yaml",
                include_str!("../../../../../packs/core/recipes/build.yaml"),
            ),
        ] {
            let path = orch.config_dir.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        }
    }

    #[tokio::test]
    async fn default_filing_and_preview_survive_exhausted_supply() {
        use cairn_core::execution::filing::{resolve_filing, start_execution_from_collection};
        use cairn_core::execution::gates::{
            authoring::parse_after,
            sweep::testing::{env, execution},
        };
        use cairn_core::execution::model_selection::testing::{band, discovered, rung};
        use cairn_models::types::{catalog::ProviderModelCatalog, usage::ProviderUsageSnapshot};
        use serde_json::json;

        let env = env("declarative-filing-supply.db").await;
        let orch = &env.orch;
        install_declarative_fixture(orch);
        orch.update_settings(cairn_core::models::UpdateSettings {
            enabled_providers: Some(vec!["openrouter".into()]),
            models: Some(cairn_config::allotment::ModelsConfig {
                pools: ["sm", "md", "lg"].into_iter().map(band).collect(),
                ladder: vec![rung("openrouter/fixture/model", "md")],
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: "openrouter".into(),
            models: vec![discovered("fixture/model", &[], None)],
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });

        let preview =
            || preview_execution_launch(orch, "p", Some("i2"), None, Default::default(), None);
        let available = preview().await.unwrap();
        assert!(available.model.is_some(), "{:?}", available.blocked_reason);
        let (_, snapshot) =
            prepare_issue_launch(orch, Some("i2"), "build", "p", None, None, None, None)
                .await
                .unwrap();
        assert!(matches!(
            snapshot.provenance.unwrap().resolved,
            cairn_domain::ResolvedExecution::Declarative {
                tier: None,
                effort: None,
                ..
            }
        ));
        let now = chrono::Utc::now().timestamp();
        let (mut window, _) = windows("claude").unwrap();
        window[0].used_percent = 100.0;
        window[0].remaining_percent = 0.0;
        window[0].resets_at = Some(now + 3600);
        orch.provider_usage_snapshots
            .record(
                None,
                ProviderUsageSnapshot {
                    backend: "openrouter".into(),
                    source: "fixture".into(),
                    captured_at: now,
                    windows: window,
                    ..Default::default()
                },
            )
            .unwrap();

        let exhausted = preview().await.unwrap();
        assert!(
            exhausted.blocked_reason.is_none(),
            "{:?}",
            exhausted.blocked_reason
        );
        assert!(exhausted.supply_reason.is_some());
        assert!(exhausted.model.is_none());
        assert_eq!(
            exhausted.resolved.unwrap().models,
            available.resolved.unwrap().models
        );

        let filing = resolve_filing(orch, "prj", 2, None, Default::default(), None)
            .await
            .unwrap();
        assert_eq!(filing.resolution.recipe, "build");
        let after = parse_after(
            Some(&json!([{
                "fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "merged"
            }])),
            "after",
        )
        .unwrap();
        start_execution_from_collection(
            orch,
            "prj",
            2,
            filing,
            None,
            None,
            None,
            LaunchIntent::NewAttempt,
            after,
        )
        .await
        .unwrap();
        let (id, status, released, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released, jobs), ("held", None, 0));
        let stored = env
            .db
            .query_opt_text("SELECT snapshot FROM executions WHERE id = ?1", (id,))
            .await
            .unwrap()
            .unwrap();
        let snapshot: ExecutionSnapshot = serde_json::from_str(&stored).unwrap();
        assert!(matches!(
            snapshot.provenance.unwrap().resolved,
            cairn_domain::ResolvedExecution::Declarative {
                tier: None,
                effort: None,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn standalone_base_preview_and_launch_agree_on_delivery() {
        use cairn_core::execution::gates::sweep::testing::env;
        use serde_json::json;

        let env = env("declarative-base-delivery.db").await;
        install_declarative_fixture(&env.orch);
        for (deliver, refused) in [
            (json!("pr"), true),
            (
                json!({"pr": true, "artifact": {"artifact": "result"}}),
                true,
            ),
            (json!("report"), false),
            (json!("none"), false),
        ] {
            let requested = cairn_domain::RequestedExecution {
                preset: None,
                settings: serde_json::from_value(json!({"deliver": deliver, "review": false}))
                    .unwrap(),
            };
            let preview = preview_execution_launch(
                &env.orch,
                "p",
                Some("i2"),
                None,
                requested.clone(),
                Some(BranchTarget::Base),
            )
            .await
            .unwrap();
            let launch = prepare_issue_launch(
                &env.orch,
                Some("i2"),
                "declarative",
                "p",
                Some(LaunchCustomization::Contract(requested)),
                Some(BranchTarget::Base),
                None,
                None,
            )
            .await;
            if refused {
                let Err(error) = launch else {
                    panic!("cannot publish a PR on base");
                };
                assert!(error.contains("requires a new branch"), "{error}");
                assert_eq!(preview.blocked_reason.as_deref(), Some(error.as_str()));
            } else {
                assert_eq!(launch.unwrap().1.branch_target, BranchTarget::Base);
                assert!(preview.resolved.is_some());
            }
        }
    }

    async fn pending_filing(
        env: &cairn_core::execution::gates::sweep::testing::Env,
        id: &str,
        intent: LaunchIntent,
        held: bool,
    ) -> Result<IssueLaunch, String> {
        insert_issue_execution_atomic(
            env.db.clone(),
            env.orch.db.clone(),
            "i2".into(),
            NewExecution {
                id: id.into(),
                recipe_id: "recipe".into(),
                issue_id: Some("i2".into()),
                project_id: Some("p".into()),
                status: if held { "held" } else { "running" }.into(),
                started_at: 1,
                completed_at: None,
                snapshot: None,
                seq: None,
                initiator: None,
                triggered_by: TriggerType::Manual.to_string(),
                runner_device_id: "test-device".into(),
                lifecycle: cairn_core::models::ExecutionLifecycle::Canonical,
            },
            intent,
            canonical::SupersessionActor {
                kind: "agent",
                reference: Some("filing-node".into()),
            },
            LaunchGates {
                predicates: if held {
                    vec![r#"{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}"#.into()]
                } else {
                    Vec::new()
                },
                filed_at: 10,
                ..Default::default()
            },
            None,
        )
        .await
    }

    async fn pending_state(
        env: &cairn_core::execution::gates::sweep::testing::Env,
        id: &str,
    ) -> String {
        env.db
            .query_opt_text(
                "SELECT lifecycle FROM executions WHERE id = ?1",
                params![id],
            )
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn plain_insert_rechecks_stewardship_after_preflight() {
        use cairn_core::execution::gates::sweep::testing::{count, env};
        use cairn_core::upstream_contributions::filing::admit_plain_launch;

        let env = env("remembered-admission.db").await;
        admit_plain_launch(&env.db, "i2").await.unwrap();

        pending_filing(&env, "steward", LaunchIntent::NewAttempt, false)
            .await
            .unwrap();
        pending_filing(&env, "ordinary", LaunchIntent::ParallelAlternative, false)
            .await
            .unwrap();
        env.db
            .execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'steward'",
                (r#"{"contribution":{"contributionId":"c","upstreamFullName":"a/b","prNumber":1,"headRepository":"fork/b","headRef":"topic","baseRef":"main"}}"#,),
            )
            .await
            .unwrap();

        let error = pending_filing(&env, "refused", LaunchIntent::NewAttempt, false)
            .await
            .err()
            .expect("stewardship must be checked inside the insert transaction");
        assert!(
            error.contains("stewards an upstream pull request"),
            "{error}"
        );
        assert_eq!(pending_state(&env, "steward").await, "canonical");
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM executions WHERE id = 'refused'").await,
            0
        );
        assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_supersessions WHERE successor_execution_id = 'refused'").await, 0);
    }

    #[tokio::test]
    async fn pending_succession_immediate_filing_replaces_a_held_attempt() {
        use cairn_core::execution::gates::sweep::testing::{count, env};
        let env = env("pending-immediate.db").await;
        pending_filing(&env, "held-a", LaunchIntent::NewAttempt, true)
            .await
            .unwrap();
        let next = pending_filing(&env, "immediate-b", LaunchIntent::NewAttempt, false)
            .await
            .unwrap();
        assert_eq!(next.seq, 2);
        assert_eq!(next.supersessions.len(), 1);
        assert!(next.supersessions[0].stop_targets.is_empty());
        assert_eq!(pending_state(&env, "held-a").await, "superseded");
        assert_eq!(pending_state(&env, "immediate-b").await, "canonical");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE execution_id = 'held-a'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM jobs WHERE execution_id = 'held-a'"
            )
            .await,
            0
        );
        assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_supersessions WHERE superseded_execution_id = 'held-a' AND successor_execution_id = 'immediate-b' AND reason = 'successor_created' AND actor_kind = 'agent' AND actor_ref = 'filing-node' AND created_at > 0").await, 1);
    }

    #[tokio::test]
    async fn pending_succession_concurrent_authored_holds_have_one_winner() {
        use cairn_core::execution::gates::sweep::testing::{count, env};
        let env = env("pending-concurrent.db").await;
        let (a, b) = tokio::join!(
            pending_filing(&env, "held-a", LaunchIntent::NewAttempt, true),
            pending_filing(&env, "held-b", LaunchIntent::NewAttempt, true),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(a.seq, b.seq);
        let (older, newer) = if a.seq < b.seq {
            ("held-a", "held-b")
        } else {
            ("held-b", "held-a")
        };
        assert_eq!(pending_state(&env, older).await, "superseded");
        assert_eq!(pending_state(&env, newer).await, "pending");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2' AND lifecycle = 'pending'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE execution_id IN ('held-a', 'held-b')"
            )
            .await,
            2
        );
        let audit = env.db.query_opt_text("SELECT successor_execution_id FROM execution_supersessions WHERE superseded_execution_id = ?1", params![older]).await.unwrap();
        assert_eq!(audit.as_deref(), Some(newer));
    }

    #[tokio::test]
    async fn pending_succession_failed_insert_rolls_back_the_fence_and_audit() {
        use cairn_core::execution::gates::sweep::testing::{count, env};
        let env = env("pending-rollback.db").await;
        pending_filing(&env, "held-a", LaunchIntent::NewAttempt, true)
            .await
            .unwrap();
        pending_filing(&env, "held-a", LaunchIntent::NewAttempt, false)
            .await
            .err()
            .unwrap();
        assert_eq!(pending_state(&env, "held-a").await, "pending");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE issue_id = 'i2'"
            )
            .await,
            0
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE execution_id = 'held-a'"
            )
            .await,
            1
        );
        let next = pending_filing(&env, "held-b", LaunchIntent::NewAttempt, true)
            .await
            .unwrap();
        assert_eq!(next.seq, 2, "a failed insertion consumes no sequence");
        assert_eq!(next.supersessions.len(), 1);
    }

    #[tokio::test]
    async fn pending_succession_parallel_and_automatic_do_not_replace_pending() {
        use cairn_core::execution::gates::sweep::testing::{count, env};
        let env = env("pending-independent.db").await;
        cairn_core::execution::gates::sweep::testing::file(
            &env,
            2,
            serde_json::json!([{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}]),
        )
        .await
        .unwrap();
        let held = cairn_core::execution::gates::sweep::testing::execution(&env, 2)
            .await
            .0;
        let parallel = pending_filing(&env, "parallel", LaunchIntent::ParallelAlternative, true)
            .await
            .unwrap();
        let automatic = pending_filing(&env, "automatic", LaunchIntent::AutomaticTrigger, false)
            .await
            .unwrap();
        let automatic_again = pending_filing(
            &env,
            "automatic-again",
            LaunchIntent::AutomaticTrigger,
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            parallel.lifecycle,
            cairn_core::models::ExecutionLifecycle::Parallel
        );
        assert_eq!(
            automatic.lifecycle,
            cairn_core::models::ExecutionLifecycle::Canonical
        );
        assert_eq!(
            automatic_again.lifecycle,
            cairn_core::models::ExecutionLifecycle::Parallel
        );
        assert!(parallel.supersessions.is_empty());
        assert!(automatic.supersessions.is_empty());
        assert!(automatic_again.supersessions.is_empty());
        assert_eq!(pending_state(&env, &held).await, "pending");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE issue_id = 'i2'"
            )
            .await,
            0
        );
        assert_eq!(
            count(
                &env,
                &format!("SELECT COUNT(*) FROM execution_gates WHERE execution_id IN ('{held}', 'parallel')")
            )
            .await,
            2
        );
        env.db
            .execute(
                "UPDATE execution_gates SET satisfied_at = 20 WHERE execution_id = ?1",
                params![held.as_str()],
            )
            .await
            .unwrap();
        assert_eq!(
            cairn_core::execution::gates::sweep::release(
                &env.orch,
                &held,
                cairn_core::execution::gates::sweep::ReleaseCause::Satisfied,
            )
            .await
            .unwrap(),
            cairn_core::execution::gates::sweep::ReleaseOutcome::Released,
            "an independent automatic canonical must not strand the held next attempt"
        );
        assert_eq!(pending_state(&env, &held).await, "canonical");
        assert_eq!(pending_state(&env, "automatic").await, "superseded");
        assert_eq!(pending_state(&env, "parallel").await, "parallel");
        assert_eq!(pending_state(&env, "automatic-again").await, "parallel");
        assert!(
            count(
                &env,
                &format!("SELECT COUNT(*) FROM jobs WHERE execution_id = '{held}'")
            )
            .await
                > 0
        );
    }

    fn agent_node(id: &str, agent_id: &str) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type: RecipeNodeType::Agent,
            name: format!("Node {id}"),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: Some(AgentNodeConfig {
                rounds: None,
                agent_config_id: Some(agent_id.to_string()),
                models: None,
                constraints: NodeConstraints::default(),
                output_schema: None,
                git_config: None,
            }),
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn reviewing(id: &str, builder: &str) -> RecipeNode {
        let mut node = agent_node(id, "review");
        node.agent_config.as_mut().unwrap().constraints = NodeConstraints {
            same_band_as: Some(builder.to_string()),
            different_maker_from: Some(builder.to_string()),
        };
        node
    }

    fn recipe(nodes: Vec<RecipeNode>, edges: &[(&str, &str)]) -> RecipeSnapshot {
        RecipeSnapshot {
            id: "r".to_string(),
            name: "R".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes,
            edges: edges
                .iter()
                .map(|(from, to)| RecipeEdge {
                    id: format!("{from}-{to}"),
                    edge_type: RecipeEdgeType::Control,
                    source_node_id: from.to_string(),
                    source_handle: "control-out".to_string(),
                    target_node_id: to.to_string(),
                    target_handle: "control-in".to_string(),
                })
                .collect(),
        }
    }

    fn file_agent(id: &str, models: &[&str]) -> config_agents::FileAgent {
        config_agents::FileAgent {
            id: id.to_string(),
            name: format!("Agent {id}"),
            description: String::new(),
            prompt: "do work".to_string(),
            models: cairn_config::allotment::parse_allotment(models).unwrap_or_default(),
            fence: None,
            skills: None,
            hooks: None,
            icon: None,
            bundles: Vec::new(),
            origin: Origin::Project { key: "demo".into() },
            file_path: std::path::PathBuf::new(),
            seed_budget_tokens: None,
            seed_eras: None,
            read_only: false,
            system: false,
        }
    }

    fn offered() -> Vec<ModelSelection> {
        ["claude/sonnet", "claude/opus", "codex/gpt-5.6-sol"]
            .into_iter()
            .map(|raw| parse_model_ref(raw).unwrap())
            .collect()
    }

    fn preview(
        recipe: &RecipeSnapshot,
        overrides: &LaunchOverrides,
        agent_models: &[&str],
        serves_session: impl Fn(&ModelSelection) -> Result<(), String>,
    ) -> Vec<ResolvedLaunchNode> {
        resolve_launch_nodes(
            recipe,
            overrides,
            &[AllotmentEntry::Pool("md".into())],
            offered(),
            |id| Ok((id != "ghost").then(|| file_agent(id, agent_models))),
            |allotment, constraints| {
                run_entries(allotment, constraints, &windows).map_err(String::from)
            },
            serves_session,
        )
    }

    fn chosen(row: &ResolvedLaunchNode) -> String {
        model_ref(&row.resolved.as_ref().expect("a preview").selection)
    }

    #[test]
    fn a_row_previews_the_pick_with_its_provenance() {
        let out = preview(
            &recipe(vec![agent_node("n1", "builder")], &[]),
            &LaunchOverrides::default(),
            &["lg"],
            |_| Ok(()),
        );
        let row = out[0].resolved.as_ref().unwrap();
        assert_eq!(chosen(&out[0]), "codex/gpt-5.6-sol");
        assert!(!row.preview.pinned);
        assert_eq!(
            row.preview.allotment,
            vec![AllotmentEntry::Pool("lg".into())]
        );
    }

    #[test]
    fn the_default_and_an_allotment_override_are_what_the_row_selects_within() {
        let nodes = recipe(vec![agent_node("n1", "builder")], &[]);
        let out = preview(&nodes, &LaunchOverrides::default(), &[], |_| Ok(()));
        assert_eq!(
            out[0].resolved.as_ref().unwrap().preview.allotment,
            vec![AllotmentEntry::Pool("md".into())]
        );
        let mut overrides = LaunchOverrides::default();
        overrides.nodes.insert(
            "n1".into(),
            LaunchSelectionOverride::Allotment(vec![AllotmentEntry::Pool("sm".into())]),
        );
        let out = preview(&nodes, &overrides, &["lg"], |_| Ok(()));
        assert_eq!(chosen(&out[0]), "claude/haiku");
    }

    #[test]
    fn an_unknown_pool_is_a_row_error_that_can_still_be_pinned() {
        let out = preview(
            &recipe(vec![agent_node("n1", "weird")], &[]),
            &LaunchOverrides::default(),
            &["xl"],
            |_| Ok(()),
        );
        assert!(out[0].resolved.is_none());
        assert!(!out[0].available.is_empty());
    }

    #[test]
    fn a_concrete_override_pins_verbatim_and_is_selectable() {
        let mut overrides = LaunchOverrides::default();
        let pin = ModelSelection::new("claude", Model::new("custom-xl"));
        overrides
            .nodes
            .insert("n1".into(), LaunchSelectionOverride::Concrete(pin.clone()));
        let out = preview(
            &recipe(vec![agent_node("n1", "builder")], &[]),
            &overrides,
            &["lg"],
            |_| Ok(()),
        );
        let row = out[0].resolved.as_ref().unwrap();
        assert_eq!(row.selection, pin);
        assert!(row.preview.pinned);
        assert!(out[0].available.contains(&pin));
    }

    #[test]
    fn a_constrained_row_depends_on_its_upstream_pick() {
        let out = preview(
            &recipe(
                vec![agent_node("n1", "builder"), reviewing("n2", "n1")],
                &[("n1", "n2")],
            ),
            &LaunchOverrides::default(),
            &["lg"],
            |_| Ok(()),
        );
        assert_eq!(chosen(&out[0]), "codex/gpt-5.6-sol");
        assert_eq!(chosen(&out[1]), "claude/opus");
        let review = &out[1].resolved.as_ref().unwrap().preview;
        assert_eq!(review.depends_on, vec!["Node n1"]);
    }

    #[test]
    fn a_constraint_naming_a_node_that_is_not_upstream_is_a_row_error() {
        let nodes = recipe(
            vec![agent_node("n1", "builder"), reviewing("n2", "n1")],
            &[("n2", "n1")],
        );
        let out = preview(&nodes, &LaunchOverrides::default(), &["lg"], |_| Ok(()));
        assert!(out[1]
            .error
            .as_ref()
            .unwrap()
            .contains("not an agent node upstream"));
        assert!(check_node_constraints(&nodes).is_err());
    }

    #[test]
    fn a_missing_agent_is_a_row_error() {
        let out = preview(
            &recipe(vec![agent_node("n1", "ghost")], &[]),
            &LaunchOverrides::default(),
            &["lg"],
            |_| Ok(()),
        );
        assert!(out[0].error.as_ref().unwrap().contains("not found"));
    }

    #[test]
    fn a_pin_that_cannot_hold_a_session_says_so() {
        let mut overrides = LaunchOverrides::default();
        overrides.nodes.insert(
            "n1".into(),
            LaunchSelectionOverride::Concrete(ModelSelection::new(
                "codex",
                Model::new("gpt-image-2"),
            )),
        );
        let out = preview(
            &recipe(vec![agent_node("n1", "builder")], &[]),
            &overrides,
            &["lg"],
            |selection| {
                if selection.model.as_str() == "gpt-image-2" {
                    Err("'gpt-image-2' on codex serves only image".to_string())
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(
            out[0].error.as_deref(),
            Some("codex/gpt-image-2: 'gpt-image-2' on codex serves only image")
        );
    }

    #[test]
    fn a_launch_override_round_trips_its_wire_shape() {
        let allotment: LaunchSelectionOverride =
            serde_json::from_value(serde_json::json!({"kind": "allotment", "value": ["lg"]}))
                .unwrap();
        assert!(matches!(allotment, LaunchSelectionOverride::Allotment(_)));
        let pin: LaunchSelectionOverride = serde_json::from_value(serde_json::json!({
            "kind": "concrete", "value": {"backend": "claude", "model": "opus"}
        }))
        .unwrap();
        assert!(matches!(pin, LaunchSelectionOverride::Concrete(_)));
        assert!(serde_json::from_value::<LaunchSelectionOverride>(
            serde_json::json!({"kind": "tier", "value": "lg"})
        )
        .is_err());
    }

    fn recipe_yaml(name: &str) -> String {
        format!(
            "cairnVersion: 1\nname: {name}\ntrigger: manual\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\nedges: []\n"
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pack_pinned_launch_snapshots_the_pinned_pack_s_recipe() {
        use cairn_config::library::{test_support, LibraryKind};
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("home");
        let project_dir = temp.path().join("repo");
        std::fs::create_dir_all(&project_dir).unwrap();
        test_support::install_pack_lock(&config_dir, "core", &[]);
        test_support::write_item(
            &test_support::pack_root(&config_dir, "core"),
            LibraryKind::Recipe,
            "build",
            &recipe_yaml("Core Build"),
        );
        test_support::write_item(
            &config_dir,
            LibraryKind::Recipe,
            "build",
            &recipe_yaml("My Build"),
        );

        let local = Arc::new(cairn_core_base::storage::migrated_test_db("pinned-launch.db").await);
        let index = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(temp.path().join("index"))
                .unwrap(),
        );
        let dbs = Arc::new(cairn_core_base::db::DbState::new(local, index));
        let services =
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
        let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
            dbs,
            services,
            config_dir.clone(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();

        let source = ProjectSourceContext {
            project_id: "p".into(),
            project_key: "p".into(),
            checkout: project_dir.clone(),
            workspace: None,
        };
        let snapshot_of = |reference: &str| {
            let recipe = get_selected_recipe(&config_dir, &source, reference)?;
            build_execution_snapshot_from_files(
                &orch,
                &library_roots::roots(&config_dir, Some(&source)),
                &recipe,
                None,
                "p",
                TriggerType::Manual,
                None,
                None,
                None,
            )
        };

        assert_eq!(snapshot_of("build").unwrap().recipe.name, "My Build");
        assert_eq!(
            snapshot_of("cairn://packs/core/recipes/build")
                .unwrap()
                .recipe
                .name,
            "Core Build"
        );

        let roots = LibraryRoots::workspace(&config_dir).with_project(test_support::project(
            &project_dir,
            "p",
            cairn_config::library::ProjectTrust::Trusted,
        ));
        test_support::write_item(
            &project_dir.join(".cairn"),
            LibraryKind::Agent,
            "agent",
            "---\nname: Project Builder\ndescription: Project implementation\n---\n\nUse the vocabulary from the project playbook.",
        );
        let cairn_domain::RecipeDefinition::Preset(preset) = cairn_domain::RecipeDefinition::parse(
            "cairnVersion: 1\nname: Project work\nexecution: {deliver: pr}",
        )
        .unwrap() else {
            panic!("Expected a declarative preset");
        };
        let settings = cairn_domain::ExecutionSettings::default()
            .resolve(&preset.execution)
            .unwrap();
        let recipe = preset.compile(&settings, None).unwrap();
        let provenance = cairn_domain::ExecutionProvenance {
            requested: Default::default(),
            resolved: cairn_domain::ResolvedExecution::Declarative {
                allocator_version: "fixture".into(),
                features: None,
                score: None,
                effort: None,
                tier: None,
                skills_pinned: vec![],
                settings: Box::new(settings.clone()),
            },
        };
        let snapshot = build_execution_snapshot_from_files(
            &orch,
            &roots,
            &recipe,
            None,
            "p",
            TriggerType::Manual,
            None,
            Some(provenance),
            None,
        )
        .unwrap();
        let owner = snapshot.declarative_owner().unwrap();
        let body = cairn_core::internal::orchestrator::session::declarative_owner_base(
            &snapshot.agents["agent"].prompt,
            snapshot.neutral_owner_body.as_deref(),
        );
        assert!(body.contains("Use the vocabulary from the project playbook."));
        assert!(
            cairn_core::internal::orchestrator::session::declarative_owner_sections(
                &snapshot, owner, &settings
            )
            .contains("cairn:~/create-pr")
        );

        std::fs::remove_file(config_dir.join("recipes/build.yaml")).unwrap();
        test_support::install_pack_lock(&config_dir, "extra", &[]);
        test_support::write_item(
            &test_support::pack_root(&config_dir, "extra"),
            LibraryKind::Recipe,
            "build",
            &recipe_yaml("Extra Build"),
        );
        assert!(snapshot_of("build").is_err());
        assert_eq!(
            snapshot_of("cairn://packs/core/recipes/build")
                .unwrap()
                .recipe
                .name,
            "Core Build"
        );
        assert_eq!(
            snapshot_of("cairn://packs/extra/recipes/build")
                .unwrap()
                .recipe
                .name,
            "Extra Build"
        );
    }
}
