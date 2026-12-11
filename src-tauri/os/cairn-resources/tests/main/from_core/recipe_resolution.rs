//! Moved from cairn-core `execution/recipe_resolution.rs` (`tests`).

/// The doors themselves, over the gate-sweep world: a project `prj` whose
/// workspace has the `build` recipe on disk (one agent step, Builder),
/// written to by a live coordinator's run.
mod doors {
    use cairn_core::internal::execution::gates::sweep::testing::{count, Env};
    use cairn_core::internal::mcp::types::McpCallbackRequest;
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
        let raw =
            cairn_core::internal::mcp::handlers::write::handle_write(&env.orch, &request).await;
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
                json!({ "recipe": "build" }),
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

        let filing = cairn_core::internal::mcp::handlers::executions::resolve_filing(
            &env.orch,
            "prj",
            4,
            Some("build"),
            Default::default(),
            None,
        )
        .await
        .unwrap();
        let steps = preview().await;
        let reply = cairn_core::internal::mcp::handlers::executions::resolution_lines(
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
        assert!(fix.contains(" · re-run: append {recipe:\"build\""), "{fix}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn execution_true_with_a_default_starts_and_says_the_default_chose() {
        let env = env("resolution-true.db").await;
        default_recipe(&env, Some("build"));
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
            "workspace_default build defaultRecipe setting agent"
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
                json!({ "title": "Child", "execution": { "recipe": "Build" } }),
            )
            .await,
        );
        assert!(
            filed.starts_with("Filed prj/100 on recipe build; "),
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

    #[tokio::test(flavor = "multi_thread")]
    async fn execution_true_without_a_default_is_refused_and_files_no_issue() {
        let env = env("resolution-refused.db").await;
        let issues = count(&env, "SELECT COUNT(*) FROM issues").await;
        failure(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({ "title": "Child", "execution": true }),
            )
            .await,
        );
        assert_eq!(count(&env, "SELECT COUNT(*) FROM issues").await, issues);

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
    async fn an_append_without_a_recipe_resolves_the_same_way() {
        let env = env("resolution-append.db").await;
        failure(&write(&env, "cairn://p/prj/1/executions", "append", json!({})).await);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i1'"
            )
            .await,
            0
        );

        default_recipe(&env, Some("build"));
        summary(&write(&env, "cairn://p/prj/1/executions", "append", json!({})).await);

        // A re-run is linked to the execution it superseded.
        let first = text(&env, "SELECT execution_id FROM recipe_resolutions").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({ "recipe": "build", "overrides": { "agents": { "build": { "models": ["lg"] } } } }),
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
                json!({ "recipe": "build" }),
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
