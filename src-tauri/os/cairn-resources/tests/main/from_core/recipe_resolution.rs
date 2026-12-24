mod doors {
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::execution::gates::sweep::testing::{count, Env};
    use serde_json::{json, Value};

    async fn env(name: &str) -> Env {
        let env = cairn_core::internal::execution::gates::sweep::testing::env(name).await;
        env.db
            .execute(
                "UPDATE projects SET next_issue_number = 100 WHERE id = 'p'",
                (),
            )
            .await
            .unwrap();
        let config = &env.orch.config_dir;
        std::fs::create_dir_all(config.join("addons")).unwrap();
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
        ] {
            std::fs::write(config.join(path), body).unwrap();
        }
        env
    }

    async fn preset_env(name: &str) -> Env {
        let env = env(name).await;
        let recipes = env._temp.path().join("config/recipes");
        std::fs::write(
            recipes.join("build.yaml"),
            include_str!("../../../../../packs/core/recipes/build.yaml"),
        )
        .unwrap();
        std::fs::write(
            recipes.join("chore.yaml"),
            include_str!("../../../../../packs/core/recipes/chore.yaml"),
        )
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

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unfinished_queue_fix_execution_stays_readable_and_stoppable() {
        use cairn_core::internal::orchestrator::lifecycle::{operator_stop_job, StopOrigin};
        use cairn_resources::testing::produce_cairn_resource;

        let env = env("historical-queue-fix.db").await;
        let snapshot = r#"{
            "recipe": {
                "id": "queue-fix", "name": "Queue fix", "trigger": "manual",
                "nodes": [{
                    "id": "builder-1", "nodeType": "agent", "name": "Queue fix",
                    "position": {"x": 0, "y": 0},
                    "agentConfig": {"agentConfigId": "queue-fix"}
                }],
                "edges": []
            },
            "agents": {
                "queue-fix": {
                    "id": "queue-fix", "name": "Queue fix",
                    "description": "Repair the existing branch",
                    "prompt": "Repair the checked-in head."
                }
            },
            "skills": {},
            "triggerContext": {"issueId": "i1", "projectId": "p", "triggerType": "manual"},
            "adoptedBranch": "feature",
            "createdAt": 1
        }"#;
        env.db
            .execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                   VALUES('legacy-repair', 'queue-fix', 'i1', 'p', 'running', 1, 1, ?1)",
                (snapshot,),
            )
            .await
            .unwrap();
        env.db
            .execute_script(
                r#"INSERT INTO jobs(id, execution_id, recipe_node_id, project_id, issue_id,
                                     node_name, agent_config_id, status, uri_segment, created_at, updated_at)
                     VALUES('repair-job','legacy-repair','builder-1','p','i1','Queue fix','queue-fix',
                            'running','builder',1,1);
                   INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                     VALUES('repair-session','repair-job','codex','old-session','open',1,1,1);
                   INSERT INTO runs(id,project_id,issue_id,job_id,status,session_id,created_at,updated_at)
                     VALUES('repair-run','p','i1','repair-job','complete','repair-session',1,1);
                   INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,
                                     created_at,ended_at,updated_at)
                     VALUES('repair-turn','repair-session','repair-run','repair-job',1,
                            'complete','initial',1,2,2);
                   INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,
                                     created_at,updated_at)
                     VALUES('repair-pending','repair-session','repair-job',2,'repair-turn',
                            'pending','follow_up',3,3);
                   INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,turn_id)
                     VALUES('repair-event','repair-run','repair-session',1,1,'user',
                            '{"content":"Repair the ejected head."}',1,'repair-turn');
                   UPDATE jobs SET current_session_id='repair-session', current_turn_id='repair-pending'
                     WHERE id='repair-job';"#,
            )
            .await
            .unwrap();

        let request = McpCallbackRequest::default();
        for (uri, expected) in [
            (
                "cairn://p/prj/1/executions/1",
                "name: Queue fix (queue-fix)",
            ),
            (
                "cairn://p/prj/1/executions/1",
                "builder-1 [Agent] Queue fix agent=queue-fix",
            ),
            ("cairn://p/prj/1/executions/1", "### queue-fix"),
            ("cairn://p/prj/1/1/builder", "1 turn · 1 run · 1 event"),
            (
                "cairn://p/prj/1/1/builder/chat/raw",
                "Repair the ejected head.",
            ),
        ] {
            let read = produce_cairn_resource(&env.orch, &request, uri).await;
            assert!(read.content.contains(expected), "{uri}: {}", read.content);
        }

        operator_stop_job(&env.orch, "repair-job", StopOrigin::StopButton).unwrap();
        assert_eq!(
            text(&env, "SELECT state FROM turns WHERE id = 'repair-pending'").await,
            "cancelled"
        );
        let chat =
            produce_cairn_resource(&env.orch, &request, "cairn://p/prj/1/1/builder/chat/raw").await;
        assert!(
            chat.content.contains("Repair the ejected head."),
            "{}",
            chat.content
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn declarative_append_routes_freeze_provenance_and_reject_missing_skills_before_filing() {
        let env = env("execution-contract-append.db").await;
        let config = &env.orch.config_dir;
        std::fs::write(
            config.join("recipes/inference-generate.yaml"),
            "cairnVersion: 1\nname: Workspace repair\nexecution: {deliver: none}",
        )
        .unwrap();
        let refused = failure(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({"title":"Unauthorized repair","execution":{"recipe":"inference-generate"}}),
            )
            .await,
        );
        assert!(refused.contains("system recipe"), "{refused}");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE title = 'Unauthorized repair'"
            )
            .await,
            0
        );
        let skill = config.join("skills/local-notes");
        std::fs::create_dir_all(skill.join("references")).unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: Local Notes\ndescription: Shared context\n---\n\nOriginal prompt",
        )
        .unwrap();
        std::fs::write(skill.join("references/memo.md"), "original memo").unwrap();
        let preset = config.join("recipes/pin-report.yaml");
        std::fs::write(
            &preset,
            "cairnVersion: 1\nname: Pin report\nexecution: {deliver: report, plan: true, skills: [local-notes]}",
        )
        .unwrap();
        let gate =
            json!([{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}]);
        summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({
                    "title": "Pinned report",
                    "execution": {"recipe":"pin-report","addons":"auto","after":gate}
                }),
            )
            .await,
        );
        summary(
            &write(
                &env,
                "cairn://p/prj/4/executions",
                "append",
                json!({"deliver":"none","addons":[],"skills":[],"after":gate}),
            )
            .await,
        );
        std::fs::write(
            &preset,
            "cairnVersion: 1\nname: Edited\nexecution: {deliver: none}",
        )
        .unwrap();
        std::fs::write(skill.join("references/memo.md"), "new memo").unwrap();
        let snapshot = text(
            &env,
            "SELECT e.snapshot FROM executions e JOIN issues i ON i.id = e.issue_id WHERE i.number = 100",
        )
        .await;
        let snapshot: cairn_core::models::ExecutionSnapshot =
            serde_json::from_str(&snapshot).unwrap();
        assert_eq!(
            snapshot.pinned_skill_packages["local-notes"].files["references/memo.md"],
            b"original memo"
        );
        let record = snapshot.provenance.unwrap();
        assert_eq!(
            serde_json::to_value(&record.requested).unwrap(),
            json!({"preset":"pin-report","addons":"auto"})
        );
        let resolved = serde_json::to_value(&record.resolved).unwrap();
        assert_eq!(
            resolved["source"],
            json!({"deliver":"preset","agent":"auto_policy","addons":"auto_policy","review":"auto_policy","models":"auto_policy","skills":"preset"})
        );
        assert_eq!(
            resolved["skills_pinned"][0]["uri"],
            "cairn://skills/local-notes"
        );
        assert_eq!(resolved["skills_pinned"][0]["source"], "preset");
        assert_eq!(resolved["allocator_version"], "execution-contract-v2");
        assert_eq!(resolved["addons"], json!([]));
        let explicit_empty: Value = serde_json::from_str(
            &text(
                &env,
                "SELECT requested FROM executions WHERE issue_id = 'i4'",
            )
            .await,
        )
        .unwrap();
        assert_eq!(explicit_empty["addons"], json!([]));
        for (title, execution, expected) in [
            (
                "Missing addon",
                json!({"addons":["no-such-addon"]}),
                "no-such-addon",
            ),
            (
                "Read-only PR",
                json!({"agent":"review","addons":[]}),
                "read-only",
            ),
        ] {
            let refused = failure(
                &write(
                    &env,
                    "cairn://p/prj/issues",
                    "append",
                    json!({"title":title,"execution":execution}),
                )
                .await,
            );
            assert!(refused.contains(expected), "{refused}");
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE title IN ('Missing addon','Read-only PR')"
            )
            .await,
            0,
        );
        let rendered = crate::callback_fixtures::read_resource_as_run(
            &env.orch,
            "cairn://p/prj/100/executions/1",
            Some("run-coord"),
        )
        .await;
        assert!(rendered.contains("Execution contract"), "{rendered}");
        assert!(rendered.contains("auto_policy"), "{rendered}");
        assert!(
            rendered.contains(resolved["skills_pinned"][0]["revision"].as_str().unwrap()),
            "{rendered}"
        );
        assert_eq!(
            text(
                &env,
                "SELECT json_extract(requested, '$.deliver') FROM executions WHERE issue_id = 'i4'"
            )
            .await,
            "none"
        );
        let malformed = failure(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({
                    "title": "Invalid delivery schema",
                    "execution": {"deliver": {"artifact": "memo", "schema": {"type": 42}}}
                }),
            )
            .await,
        );
        assert!(malformed.contains("Invalid delivery schema"), "{malformed}");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE title = 'Invalid delivery schema'"
            )
            .await,
            0
        );
        let refused = failure(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({"title":"Must roll back","execution":{"skills":["missing-skill"]}}),
            )
            .await,
        );
        assert!(refused.contains("missing-skill"), "{refused}");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE title = 'Must roll back'"
            )
            .await,
            0
        );
    }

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
        let preview: Value =
            serde_json::from_str(&text(&env, "SELECT preview FROM recipe_resolutions").await)
                .unwrap();
        assert_eq!(preview.as_array().map(Vec::len), Some(1), "{preview}");
        assert!(preview[0]["model"].is_string(), "{preview}");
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
        assert!(read.contains("name: Chore (chore)"), "{read}");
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

    #[tokio::test(flavor = "multi_thread")]
    async fn a_report_filing_ends_in_a_report_that_waits_for_confirmation() {
        let env = env("resolution-report.db").await;
        let config = &env._temp.path().join("config");
        std::fs::write(
            config.join("recipes/report.yaml"),
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml"),
        )
        .unwrap();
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

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unnamed_or_build_filing_plans_first_and_chore_does_not() {
        let env = preset_env("resolution-unset.db").await;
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
        assert_eq!(agent_steps(&env, 100).await, "agent > review");
        assert_eq!(agent_steps(&env, 101).await, "agent > review");
        assert_eq!(agent_steps(&env, 102).await, "agent");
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
    async fn legacy_build_without_pr_releases_review_on_builder_completion() {
        use cairn_core::models::{RecipeEdgeType, RecipeNodeType, PUBLISH_HANDLE};
        use cairn_workflow::advancement::{is_action_node_ready, load_execution_snapshot};

        let env = env("resolution-without-pr.db").await;
        std::fs::write(
            env._temp.path().join("config/recipes/legacy-build.yaml"),
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"),
        )
        .unwrap();
        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({
                    "title": "Review without publishing",
                    "execution": { "recipe": "legacy-build", "overrides": { "without": ["pr"] } }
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

    #[tokio::test(flavor = "multi_thread")]
    async fn a_former_recipe_name_is_carried_to_build_and_said() {
        let env = preset_env("resolution-former.db").await;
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
            assert_eq!(agent_steps(&env, number).await, "agent > review");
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
        assert_eq!(agent_steps(&env, 102).await, "agent > review");

        std::fs::write(
            env._temp.path().join("config/recipes/planbuild.yaml"),
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"),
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

        use cairn_config::library::{test_support, LibraryKind};

        let config = &env.orch.config_dir;
        test_support::install_pack_lock(config, "core", &[]);
        let core = test_support::pack_root(config, "core");
        test_support::write_item(
            &core,
            LibraryKind::Recipe,
            "setup",
            include_str!("../../../../../packs/core/recipes/setup.yaml"),
        );
        for (id, body) in [
            (
                "setup",
                include_str!("../../../../../packs/core/skills/setup/SKILL.md"),
            ),
            (
                "project-config",
                include_str!("../../../../../packs/core/skills/project-config/SKILL.md"),
            ),
        ] {
            test_support::write_item(&core, LibraryKind::Skill, id, body);
        }
        std::fs::write(
            config.join("recipes/setup.yaml"),
            "cairnVersion: 1\nname: Shadow\nexecution: {deliver: report}\n",
        )
        .unwrap();
        let setup = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({"title": "Set up project", "execution": {"recipe": "setup"}}),
            )
            .await,
        );
        assert!(
            setup.starts_with("Filed prj/104 on recipe setup; "),
            "{setup}"
        );
        assert_eq!(agent_steps(&env, 104).await, "agent");
        let issue_id = text(&env, "SELECT id FROM issues WHERE number = 104").await;
        use cairn_core::internal::execution::recipe::{start_recipe_execution_impl, LaunchIntent};
        let desktop = start_recipe_execution_impl(
            &env.orch,
            &issue_id,
            Some("setup"),
            "p",
            None,
            None,
            None,
            None,
            None,
            None,
            cairn_core::models::TriggerType::Manual,
            LaunchIntent::ParallelAlternative,
            true,
        )
        .await
        .unwrap();
        assert_eq!(desktop.execution.recipe_id, "setup");
        assert_eq!(
            text(
                &env,
                "SELECT CAST(COUNT(*) AS TEXT)
                   FROM executions JOIN issues ON executions.issue_id = issues.id
                  WHERE issues.number = 104
                    AND json_type(snapshot, '$.pinnedSkillPackages.setup') = 'object'
                    AND json_extract(snapshot, '$.recipe.name') = 'Setup'",
            )
            .await,
            "2"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retired_agent_names_have_the_same_policy_in_declarative_and_graph_filing() {
        let env = preset_env("retired-agent-filing.db").await;
        let config = &env.orch.config_dir;
        for id in ["build", "planner", "pr-review"] {
            let path = config.join(format!("agents/{id}.md"));
            if path.exists() {
                std::fs::remove_file(path).unwrap();
            }
        }
        let graph =
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml");
        let cases = [
            ("Build", Ok("agent")),
            ("Lead Builder", Ok("agent")),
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
            ("cairn-setup", Err("use the `setup` recipe")),
            ("proctor", Err("Agent config not found")),
        ];
        for (name, expected) in cases {
            std::fs::write(
                config.join("recipes/legacy-graph.yaml"),
                graph.replace("agent: build", &format!("agent: '{name}'")),
            )
            .unwrap();
            for execution in [
                json!({"agent": name, "deliver": "report", "addons": [], "review": false}),
                json!({"recipe": "legacy-graph"}),
            ] {
                let result = write(
                    &env,
                    "cairn://p/prj/issues",
                    "append",
                    json!({"title": format!("Launch {name}"), "execution": execution}),
                )
                .await;
                match expected {
                    Ok(id) => {
                        let reply = summary(&result);
                        assert!(reply.contains(&format!("now runs as '{id}'")), "{reply}");
                        let number =
                            text(&env, "SELECT CAST(MAX(number) AS TEXT) FROM issues").await;
                        assert_eq!(agent_steps(&env, number.parse().unwrap()).await, id);
                    }
                    Err(hint) => assert!(failure(&result).contains(hint), "{result}"),
                }
            }
        }
        std::fs::write(
            config.join("agents/build.md"),
            "---\nname: Custom build\ndescription: Project implementation\n---\nCustom instructions.",
        )
        .unwrap();
        let custom = summary(&write(
            &env, "cairn://p/prj/issues", "append",
            json!({"title": "Custom", "execution": {"agent": "build", "deliver": "report", "addons": []}}),
        ).await);
        assert!(!custom.contains("now runs as"), "{custom}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_append_without_a_recipe_resolves_the_same_way() {
        let env = preset_env("resolution-append.db").await;
        summary(&write(&env, "cairn://p/prj/1/executions", "append", json!({})).await);
        assert_eq!(agent_steps(&env, 1).await, "agent > review");

        let first = text(&env, "SELECT execution_id FROM recipe_resolutions").await;
        std::fs::write(
            env._temp.path().join("config/recipes/legacy-chore.yaml"),
            include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"),
        )
        .unwrap();
        summary(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({ "recipe": "legacy-chore", "overrides": { "agents": { "build": { "models": ["lg"] } } } }),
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
    async fn a_declarative_preset_refuses_graph_edits() {
        let env = preset_env("resolution-edited-preset.db").await;
        let error = failure(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({"recipe": "build", "overrides": {"without": ["pr"]}}),
            )
            .await,
        );
        assert!(
            error.contains("Graph overrides cannot edit a declarative execution preset"),
            "{error}"
        );
        let error = failure(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({"recipe": "build", "overrides": {"agents": {"build": {"prompt": "be brief"}}}}),
            )
            .await,
        );
        assert!(
            error.contains("Graph overrides cannot edit a declarative execution preset"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_declarative_preset_takes_a_model_allotment() {
        let env = preset_env("resolution-allotted-preset.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({"recipe": "build", "overrides": {"agents": {"agent": {"models": ["lg"]}}}}),
            )
            .await,
        );
        let snapshot = text(
            &env,
            "SELECT e.snapshot FROM executions e JOIN issues i ON i.id = e.issue_id WHERE i.number = 1",
        )
        .await;
        let snapshot: cairn_core::models::ExecutionSnapshot =
            serde_json::from_str(&snapshot).unwrap();
        assert!(snapshot.is_declarative());
        let build = &snapshot.agents["agent"];
        assert_eq!(serde_json::to_value(&build.models).unwrap(), json!(["lg"]));
        assert!(build.selection.is_none());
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
