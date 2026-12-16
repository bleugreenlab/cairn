//! Moved from cairn-core `execution/recipe_resolution.rs` (`tests`).

/// The doors themselves, over the gate-sweep world: a project `prj` whose
/// workspace has the pack's `build` (planner, builder, review) and `chore`
/// (builder only) recipes on disk, written to by a live coordinator's run.
mod doors {
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::execution::gates::sweep::testing::{count, Env};
    use serde_json::{json, Value};

    /// The sweep world, numbering new issues past the ones it seeds.
    async fn env(name: &str) -> Env {
        let env = cairn_core::internal::execution::gates::sweep::testing::env(name).await;
        env.db
            .execute(
                "UPDATE projects SET next_issue_number = 100 WHERE id = 'p'",
                (),
            )
            .await
            .unwrap();
        env
    }

    async fn write(env: &Env, target: &str, mode: &str, payload: Value) -> Value {
        write_as(env, "run-coord", target, mode, payload).await
    }

    async fn write_as(env: &Env, run: &str, target: &str, mode: &str, payload: Value) -> Value {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/".to_string(),
            run_id: Some(run.to_string()),
            tool: "write".to_string(),
            payload: json!({ "changes": [{ "target": target, "mode": mode, "payload": payload }] }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let raw = cairn_mcp::handlers::write::handle_write(&env.orch, &request).await;
        serde_json::from_str(&raw).unwrap_or_else(|_| panic!("{raw}"))
    }

    fn summary(report: &Value) -> String {
        report["applied"][0]["summary"]
            .as_str()
            .unwrap_or_else(|| panic!("nothing applied: {report}"))
            .to_string()
    }

    fn failure(report: &Value) -> String {
        report["failures"][0]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("nothing refused: {report}"))
            .to_string()
    }

    fn default_recipe(env: &Env, recipe: Option<&str>) {
        env.orch
            .update_settings(cairn_core::models::UpdateSettings {
                default_recipe: Some(recipe.map(str::to_string)),
                ..Default::default()
            })
            .unwrap();
    }

    async fn text(env: &Env, sql: &str) -> String {
        env.db.query_opt_text(sql, ()).await.unwrap().unwrap()
    }

    /// A step that has launched never selects again, so the hint for it
    /// is a `selection` patch (which moves it from its next turn), never a
    /// `models` patch that would be recorded and change nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_fix_hint_for_a_launched_step_moves_its_selection() {
        let env = env("resolution-launched-hint.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/4/executions",
                "append",
                json!({ "recipe": "chore" }),
            )
            .await,
        );
        let execution = text(&env, "SELECT id FROM executions WHERE issue_id = 'i4'").await;
        let preview = || async {
            cairn_core::internal::execution::launch_preview::preview_execution(
                &env.orch, &env.db, &execution, "p",
            )
            .await
        };
        // Store the step's prediction as its launch would.
        let record = preview().await.unwrap()[0].record().cloned().unwrap();
        env.db
            .execute(
                "UPDATE jobs SET selection = ?1, model = ?2 WHERE execution_id = ?3",
                cairn_db::turso::params![
                    serde_json::to_string(&record).unwrap(),
                    record.chosen.model.as_str(),
                    execution.as_str()
                ],
            )
            .await
            .unwrap();

        let filing = cairn_core::internal::execution::filing::resolve_filing(
            &env.orch,
            "prj",
            4,
            Some("chore"),
            Default::default(),
            None,
        )
        .await
        .unwrap();
        let steps = preview().await;
        let reply = cairn_core::internal::execution::filing::resolution_lines(
            &filing,
            None,
            &steps,
            "cairn://p/prj/4",
            1,
        );
        let fix = reply.lines().last().unwrap();
        assert!(reply.contains("\nBuilder chose: "), "{reply}");
        assert!(
            fix.starts_with(
                "move a launched or pinned step: patch cairn://p/prj/4/executions/1 \
                 {agent:\"build\",snapshot:{selection:"
            ),
            "{fix}"
        );
        assert!(!fix.contains("snapshot:{models"), "{fix}");
        assert!(fix.contains(" · re-run: append {recipe:\"chore\""), "{fix}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn execution_true_with_a_default_starts_and_says_the_default_chose() {
        let env = env("resolution-true.db").await;
        default_recipe(&env, Some("chore"));
        summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({ "title": "Child", "execution": true }),
            )
            .await,
        );
        assert_eq!(
            text(
                &env,
                "SELECT source || ' ' || resolved_recipe || ' ' || measured_by || ' ' || created_by_kind
                   FROM recipe_resolutions"
            )
            .await,
            "workspace_default chore defaultRecipe setting agent"
        );
        // The preview is stored, one entry per agent step.
        let preview: Value =
            serde_json::from_str(&text(&env, "SELECT preview FROM recipe_resolutions").await)
                .unwrap();
        assert_eq!(preview.as_array().map(Vec::len), Some(1), "{preview}");
        // Node ids are minted when the recipe loads; the model is the
        // step's prediction.
        assert!(preview[0]["model"].is_string(), "{preview}");
        // The option set is stored once, under the row's hash.
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM recipe_option_sets o JOIN recipe_resolutions r
                   ON r.project_id = o.project_id AND r.candidates_hash = o.candidates_hash"
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_named_recipe_is_run_exactly_and_says_so() {
        let env = env("resolution-named.db").await;
        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({ "title": "Child", "execution": { "recipe": "Chore" } }),
            )
            .await,
        );
        assert!(
            filed.starts_with("Filed prj/100 on recipe chore; "),
            "{filed}"
        );
        // A creator who wanted no PR is pointed at the pack's report recipe by
        // the execution's own read, where the one-sentence reply sends it.
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/".to_string(),
            run_id: Some("run-coord".to_string()),
            tool: "read".to_string(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let read = cairn_resources::testing::read_cairn_resource(
            &env.orch,
            &request,
            "cairn://p/prj/100/executions/1",
        )
        .await;
        assert!(
            read.contains(
                "publishes a PR · for a result with no PR, file on the pack recipe `report`"
            ),
            "{read}"
        );
        assert!(read.contains("\nBuilder at filing: "), "{read}");
        assert_eq!(
            text(
                &env,
                "SELECT source || ' ' || measured_by FROM recipe_resolutions"
            )
            .await,
            "named named by creator"
        );
    }

    /// The pack `report` recipe end to end: the filing reply names the
    /// report it hands off and offers no PR, and once the reporter writes
    /// its report the `user` policy holds the node for confirmation.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_report_filing_ends_in_a_report_that_waits_for_confirmation() {
        let env = env("resolution-report.db").await;
        let config = &env._temp.path().join("config");
        std::fs::write(
            config.join("recipes/report.yaml"),
            include_str!("../../../../../packs/core/recipes/report.yaml"),
        )
        .unwrap();
        // The recipe's flow is under test, not the agent's prose, so a
        // stand-in carries the `report` agent's id and allotment.
        std::fs::write(
            config.join("agents/report.md"),
            "---\nname: Report\ndescription: Hands off a report\nmodels: [md, lg]\n---\n\nReport.\n",
        )
        .unwrap();

        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/4/executions",
                "append",
                json!({ "recipe": "report" }),
            )
            .await,
        );
        assert!(
            filed.contains("ends in the report artifact · for a different handoff"),
            "{filed}"
        );
        assert!(!filed.contains("publishes a PR"), "{filed}");
        assert!(filed.contains("\nReporter "), "{filed}");

        let job = text(
            &env,
            "SELECT j.id FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE e.issue_id = 'i4' AND j.node_name = 'Reporter'",
        )
        .await;
        let segment = text(
            &env,
            &format!("SELECT uri_segment FROM jobs WHERE id = '{job}'"),
        )
        .await;
        // The reporter's turn, dated past the orchestrator's boot so its
        // write is served.
        let live = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 60;
        env.db
            .execute_script(format!(
                "UPDATE jobs SET status='running' WHERE id='{job}';
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at)
                   VALUES('reporter-run','p','i4','{job}','live',{live},{live});
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   created_at, updated_at)
                   VALUES('reporter-turn','reporter-session','reporter-run','{job}',1,
                          'running','initial',1,1);"
            ))
            .await
            .unwrap();
        summary(
            &write_as(
                &env,
                "reporter-run",
                &format!("cairn://p/prj/4/1/{segment}/report"),
                "create",
                json!({ "title": "Measured", "body": "What was asked, the evidence, the result." }),
            )
            .await,
        );
        env.db
            .execute_script(
                "UPDATE turns SET state='complete', ended_at=2, updated_at=2 WHERE id='reporter-turn';
                 UPDATE runs SET status='complete' WHERE id='reporter-run';",
            )
            .await
            .unwrap();
        cairn_core::internal::execution::advancement::recompute_job(&env.orch, &job).unwrap();

        assert_eq!(
            text(&env, &format!("SELECT status FROM jobs WHERE id = '{job}'")).await,
            "blocked",
            "an unconfirmed report under the user policy holds the reporter"
        );
        assert_eq!(
            text(
                &env,
                &format!(
                    "SELECT CAST(confirmed AS TEXT) FROM artifacts WHERE job_id = '{job}'
                      ORDER BY version DESC LIMIT 1"
                ),
            )
            .await,
            "0"
        );
    }

    /// The agent steps an issue's latest execution runs, in recipe order.
    async fn agent_steps(env: &Env, number: i64) -> String {
        text(
            env,
            &format!(
                "SELECT group_concat(json_extract(n.value, '$.agentConfig.agentConfigId'), ' > ')
                   FROM executions e JOIN issues i ON i.id = e.issue_id,
                        json_each(e.snapshot, '$.recipe.nodes') n
                  WHERE i.number = {number} AND e.seq = (SELECT MAX(seq) FROM executions
                                                          WHERE issue_id = i.id)
                    AND json_extract(n.value, '$.agentConfig.agentConfigId') IS NOT NULL"
            ),
        )
        .await
    }

    /// With no recipe named and no defaultRecipe set, the planned recipe runs;
    /// `build` runs it by name and `chore` runs the builder alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unnamed_or_build_filing_plans_first_and_chore_does_not() {
        let env = env("resolution-unset.db").await;
        for (number, execution) in [
            (100, json!(true)),
            (101, json!({ "recipe": "build" })),
            (102, json!({ "recipe": "chore" })),
        ] {
            let filed = summary(
                &write(
                    &env,
                    "cairn://p/prj/issues",
                    "append",
                    json!({ "title": format!("Child {number}"), "execution": execution }),
                )
                .await,
            );
            assert!(
                filed.starts_with(&format!("Filed prj/{number} on recipe ")),
                "{filed}"
            );
        }
        assert_eq!(agent_steps(&env, 100).await, "planner > build > pr-review");
        assert_eq!(agent_steps(&env, 101).await, "planner > build > pr-review");
        assert_eq!(agent_steps(&env, 102).await, "build");
        // Chore's builder publishes its PR, so it materializes as a
        // submission-gated delivery job.
        assert_eq!(
            text(
                &env,
                "SELECT j.delivery_lifecycle || ' ' || j.submission_gate
                   FROM jobs j JOIN issues i ON i.id = j.issue_id
                  WHERE i.number = 102 AND j.recipe_node_id IS NOT NULL
                    AND j.parent_job_id IS NULL"
            )
            .await,
            "1 1"
        );
        assert_eq!(
            text(
                &env,
                "SELECT group_concat(source || ' ' || resolved_recipe || ' ' || measured_by, '; ')
                   FROM (SELECT * FROM recipe_resolutions ORDER BY created_at, rowid)"
            )
            .await,
            "workspace_default build defaultRecipe unset; named build named by creator; \
             named chore named by creator"
        );

        // `false` is not a way to start.
        failure(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({ "title": "Child", "execution": false }),
            )
            .await,
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn filing_build_without_pr_releases_review_on_builder_completion() {
        use cairn_core::models::{RecipeEdgeType, RecipeNodeType, PUBLISH_HANDLE};
        use cairn_workflow::advancement::{is_action_node_ready, load_execution_snapshot};

        let env = env("resolution-without-pr.db").await;
        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({
                    "title": "Review without publishing",
                    "execution": { "recipe": "build", "overrides": { "without": ["pr"] } }
                }),
            )
            .await,
        );
        assert!(filed.starts_with("Filed prj/100 on recipe "), "{filed}");

        let execution_id = text(
            &env,
            "SELECT e.id FROM executions e JOIN issues i ON i.id = e.issue_id
              WHERE i.project_id = 'p' AND i.number = 100",
        )
        .await;
        let snapshot = load_execution_snapshot(env.db.clone(), &execution_id).unwrap();
        let recipe = &snapshot.recipe;
        assert!(recipe
            .nodes
            .iter()
            .all(|node| node.node_type != RecipeNodeType::Pr));
        let node_id = |name| {
            &recipe
                .nodes
                .iter()
                .find(|node| node.name == name)
                .unwrap()
                .id
        };
        let builder = node_id("Builder");
        let review = node_id("Review");
        let review_controls: Vec<_> = recipe
            .edges
            .iter()
            .filter(|edge| {
                edge.edge_type == RecipeEdgeType::Control && &edge.target_node_id == review
            })
            .map(|edge| {
                (
                    &edge.source_node_id,
                    edge.source_handle.as_str(),
                    edge.target_handle.as_str(),
                )
            })
            .collect();
        assert_eq!(review_controls, [(builder, "control-out", "control-in")]);
        assert!(recipe
            .edges
            .iter()
            .all(|edge| edge.source_handle != PUBLISH_HANDLE));

        let review_ready =
            || is_action_node_ready(env.db.clone(), &execution_id, review, &recipe.id).unwrap();
        assert!(!review_ready(), "Review must wait for Builder");

        let builder_job = text(
            &env,
            "SELECT j.id FROM jobs j JOIN issues i ON i.id = j.issue_id
              WHERE i.project_id = 'p' AND i.number = 100 AND j.node_name = 'Builder'",
        )
        .await;
        // Record a normal ended turn, with no publication artifact, and let
        // the same status reducer used at turn end settle the builder.
        env.db
            .execute_script(format!(
                "UPDATE jobs SET status = 'running' WHERE id = '{builder_job}';
                 INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                   VALUES ('builder-session', '{builder_job}', 'codex', 'open', 1, 1, 1);
                 INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason,
                                    created_at, ended_at, updated_at)
                   VALUES ('builder-turn', 'builder-session', '{builder_job}', 1, 'complete',
                           'initial', 1, 2, 2);"
            ))
            .await
            .unwrap();
        cairn_core::internal::execution::advancement::recompute_job(&env.orch, &builder_job)
            .unwrap();
        assert_eq!(
            text(
                &env,
                &format!("SELECT status FROM jobs WHERE id = '{builder_job}'")
            )
            .await,
            "complete"
        );
        assert!(review_ready(), "Builder completion alone releases Review");
    }

    /// `planbuild` is the planned recipe's former name: in any case it starts
    /// `build`, stores `build`, and the reply opens with the mapping.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_former_recipe_name_is_carried_to_build_and_said() {
        let env = env("resolution-former.db").await;
        for (number, name) in [(100, "planbuild"), (101, "PlanBuild")] {
            let filed = summary(
                &write(
                    &env,
                    "cairn://p/prj/issues",
                    "append",
                    json!({ "title": "Child", "execution": { "recipe": name } }),
                )
                .await,
            );
            assert!(
                filed.starts_with(&format!(
                    "Filed on `build`: `{name}` is its former name (since "
                )),
                "{filed}"
            );
            assert!(
                filed.contains(&format!("\nFiled prj/{number} on recipe build; ")),
                "{filed}"
            );
            assert_eq!(
                agent_steps(&env, number).await,
                "planner > build > pr-review"
            );
        }
        assert_eq!(
            text(
                &env,
                "SELECT group_concat(e.recipe_id || ' ' || r.resolved_recipe || ' ' || r.reason, '; ')
                   FROM executions e JOIN recipe_resolutions r ON r.execution_id = e.id
                   JOIN issues i ON i.id = e.issue_id WHERE i.number >= 100"
            )
            .await,
            "build build named `planbuild`, the former name of `build`; \
             build build named `PlanBuild`, the former name of `build`"
        );

        // A stale defaultRecipe gets the same carry, and the reply names the setting.
        default_recipe(&env, Some("planbuild"));
        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({ "title": "Child", "execution": true }),
            )
            .await,
        );
        assert!(
            filed.starts_with(
                "Filed on `build`: `planbuild` is its former name, which the workspace setting \
                 defaultRecipe still names"
            ),
            "{filed}"
        );
        assert_eq!(agent_steps(&env, 102).await, "planner > build > pr-review");

        // A recipe file of that name answers first, and nothing is carried.
        std::fs::write(
            env._temp.path().join("config/recipes/planbuild.yaml"),
            include_str!("../../../../../packs/core/recipes/chore.yaml"),
        )
        .unwrap();
        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({ "title": "Child", "execution": { "recipe": "planbuild" } }),
            )
            .await,
        );
        assert!(
            filed.starts_with("Filed prj/103 on recipe planbuild; "),
            "{filed}"
        );
        assert_eq!(agent_steps(&env, 103).await, "build");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_append_without_a_recipe_resolves_the_same_way() {
        let env = env("resolution-append.db").await;
        summary(&write(&env, "cairn://p/prj/1/executions", "append", json!({})).await);
        assert_eq!(agent_steps(&env, 1).await, "planner > build > pr-review");

        // A re-run is linked to the execution it superseded.
        let first = text(&env, "SELECT execution_id FROM recipe_resolutions").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({ "recipe": "chore", "overrides": { "agents": { "build": { "models": ["lg"] } } } }),
            )
            .await,
        );
        assert_eq!(
            text(
                &env,
                "SELECT supersedes_execution_id || ' ' || overrides FROM recipe_resolutions
                  WHERE supersedes_execution_id IS NOT NULL"
            )
            .await,
            format!("{first} {{\"agents\":{{\"build\":{{\"models\":[\"lg\"]}}}}}}")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_live_edit_is_recorded_and_the_execution_read_shows_it() {
        let env = env("resolution-edit.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/3/executions",
                "append",
                json!({ "recipe": "chore" }),
            )
            .await,
        );
        summary(
            &write(
                &env,
                "cairn://p/prj/3/executions/1",
                "patch",
                // The Builder's own allotment is [sm, md, lg].
                json!({ "agent": "build", "snapshot": { "models": ["sm"] } }),
            )
            .await,
        );
        assert_eq!(
            text(
                &env,
                "SELECT changed || ' ' || before || ' ' || after FROM execution_agent_edits"
            )
            .await,
            "[\"models\"] {\"models\":[\"sm\",\"md\",\"lg\"],\"selection\":null} \
             {\"models\":[\"sm\"],\"selection\":null}"
        );
    }
}
