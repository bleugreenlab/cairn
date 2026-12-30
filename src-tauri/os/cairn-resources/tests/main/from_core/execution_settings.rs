mod doors {
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::execution::gates::sweep::testing::{
        count, unplanned, unplanned_fields, Env,
    };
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

    async fn text(env: &Env, sql: &str) -> String {
        env.db.query_opt_text(sql, ()).await.unwrap().unwrap()
    }

    async fn read_as_run(env: &Env, uri: &str) -> String {
        crate::callback_fixtures::read_resource_as_run(&env.orch, uri, Some("run-coord")).await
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
    async fn true_empty_settings_and_an_empty_append_start_the_default_execution() {
        let env = env("settings-defaults.db").await;
        for (number, target, payload) in [
            (
                100,
                "cairn://p/prj/issues",
                json!({"title": "Child", "execution": true}),
            ),
            (
                101,
                "cairn://p/prj/issues",
                json!({"title": "Child", "execution": {}}),
            ),
            (4, "cairn://p/prj/4/executions", json!({})),
        ] {
            let filed = summary(&write(&env, target, "append", payload).await);
            assert!(filed.contains("PR · plan · review"), "{filed}");
            assert_eq!(agent_steps(&env, number).await, "agent > review");
            let stored = text(
                &env,
                &format!(
                    "SELECT requested || ' ' || json_extract(resolved, '$.path') || ' ' ||
                            json_extract(resolved, '$.review_rounds') || ' ' ||
                            json_extract(resolved, '$.addons')
                       FROM executions e JOIN issues i ON i.id = e.issue_id
                      WHERE i.number = {number}"
                ),
            )
            .await;
            assert_eq!(stored, r#"{} declarative 6 ["plan"]"#);
        }
        for table in ["recipe_resolutions", "recipe_option_sets"] {
            assert_eq!(
                count(&env, &format!("SELECT COUNT(*) FROM {table}")).await,
                0,
                "{table}"
            );
        }
        failure(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({"title": "Child", "execution": false}),
            )
            .await,
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_recipe_is_refused_with_its_settings_before_anything_is_filed() {
        use cairn_common::retired_recipes::{equivalent, names};

        let env = env("settings-recipe-refused.db").await;
        let general = "{agent?, deliver?, addons?, review?, models?, skills?}";
        let cases = names()
            .map(|name| (json!(name), equivalent(name).unwrap()))
            .chain([
                (json!("Chore"), equivalent("chore").unwrap()),
                (
                    json!("cairn://packs/core/recipes/report"),
                    equivalent("report").unwrap(),
                ),
                (json!("autoresearch"), general),
                (json!("inference-generate"), general),
                (json!(5), general),
                (Value::Null, general),
            ]);
        let before = (
            count(&env, "SELECT COUNT(*) FROM issues").await,
            count(&env, "SELECT COUNT(*) FROM executions").await,
        );
        for (recipe, settings) in cases {
            for (target, payload, key) in [
                (
                    "cairn://p/prj/issues",
                    json!({"title": "Child", "execution": {"recipe": recipe, "review": false}}),
                    "`payload.execution.recipe`",
                ),
                (
                    "cairn://p/prj/issues",
                    json!({"title": "Child", "execution": {}, "recipe": recipe}),
                    "`payload.recipe`",
                ),
                (
                    "cairn://p/prj/4/executions",
                    json!({"recipe": recipe}),
                    "`payload.recipe`",
                ),
            ] {
                let report = write(&env, target, "append", payload).await;
                let refused = failure(&report);
                assert!(
                    refused.starts_with(key)
                        && refused.contains(settings)
                        && refused.ends_with("Nothing was filed."),
                    "{recipe}: {refused}"
                );
                assert!(!refused.contains("cairn://recipes"), "{refused}");
                assert_eq!(
                    (
                        count(&env, "SELECT COUNT(*) FROM issues").await,
                        count(&env, "SELECT COUNT(*) FROM executions").await,
                    ),
                    before,
                    "{recipe} left something behind"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_settings_equivalent_starts() {
        use cairn_common::retired_recipes::{equivalent, names};

        let env = env("settings-equivalents.db").await;
        let config = &env.orch.config_dir;
        for (path, body) in [
            (
                "addons/team.md",
                include_str!("../../../../../packs/core/addons/team.md"),
            ),
            (
                "addons/coordinate.md",
                include_str!("../../../../../packs/core/addons/coordinate.md"),
            ),
            (
                "skills/setup/SKILL.md",
                include_str!("../../../../../packs/core/skills/setup/SKILL.md"),
            ),
            (
                "skills/project-config/SKILL.md",
                include_str!("../../../../../packs/core/skills/project-config/SKILL.md"),
            ),
        ] {
            let path = config.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        }
        for name in names() {
            let settings: Value = serde_json::from_str(equivalent(name).unwrap()).unwrap();
            let filed = summary(
                &write(
                    &env,
                    "cairn://p/prj/issues",
                    "append",
                    json!({"title": name, "execution": settings}),
                )
                .await,
            );
            let stored: Value = serde_json::from_str(
                &text(
                    &env,
                    &format!(
                        "SELECT requested FROM executions e JOIN issues i ON i.id = e.issue_id
                          WHERE i.title = '{name}'"
                    ),
                )
                .await,
            )
            .unwrap();
            assert_eq!(stored, settings, "{name}: {filed}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_filing_freezes_what_it_resolved_and_rejects_missing_definitions_first() {
        let env = env("settings-provenance.db").await;
        let skill = env.orch.config_dir.join("skills/local-notes");
        std::fs::create_dir_all(skill.join("references")).unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: Local Notes\ndescription: Shared context\n---\n\nOriginal prompt",
        )
        .unwrap();
        std::fs::write(skill.join("references/memo.md"), "original memo").unwrap();
        let gate =
            json!([{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}]);
        summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({
                    "title": "Pinned report",
                    "execution": {
                        "deliver": "report", "addons": "auto", "skills": ["local-notes"],
                        "after": gate
                    }
                }),
            )
            .await,
        );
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
            json!({"deliver":"report","addons":"auto","skills":["local-notes"]})
        );
        let resolved = serde_json::to_value(&record.resolved).unwrap();
        assert_eq!(
            resolved["source"],
            json!({"deliver":"explicit","agent":"auto_policy","addons":"auto_policy","review":"auto_policy","models":"auto_policy","skills":"explicit"})
        );
        assert_eq!(resolved["addons"], json!([]));
        let read = read_as_run(&env, "cairn://p/prj/100/executions/1").await;
        for expected in [
            "settings: deliver Report · addons none (default) · review none (default)",
            "skills local-notes",
            "filed by node cairn://p/prj/9/1/coordinator",
            "ends in the report artifact",
            resolved["skills_pinned"][0]["revision"].as_str().unwrap(),
        ] {
            assert!(read.contains(expected), "{expected}: {read}");
        }

        for (title, execution, expected) in [
            (
                "Missing addon",
                json!({"addons":["no-such-addon"]}),
                "no-such-addon",
            ),
            (
                "Missing skill",
                json!({"skills":["missing-skill"]}),
                "missing-skill",
            ),
            (
                "Read-only PR",
                json!({"agent":"review","addons":[]}),
                "read-only",
            ),
            (
                "Invalid schema",
                json!({"deliver": {"artifact": "memo", "schema": {"type": 42}}}),
                "Invalid delivery schema",
            ),
            ("Old switch", json!({"plan": true}), "no key `plan`"),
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
            assert!(refused.contains(expected), "{title}: {refused}");
            assert_eq!(
                count(
                    &env,
                    &format!("SELECT COUNT(*) FROM issues WHERE title = '{title}'")
                )
                .await,
                0,
                "{title}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_execution_filed_from_a_recipe_still_shows_its_recipe_line() {
        let env = env("settings-historical-line.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/3/executions",
                "append",
                unplanned_fields(),
            )
            .await,
        );
        env.db
            .execute_script(
                "INSERT INTO recipe_resolutions(id, project_id, issue_id, execution_id, created_at,
                        created_by, created_by_kind, source, resolved_recipe, measured_by, reason,
                        candidates_hash, preview)
                   SELECT 'r1', 'p', issue_id, id, 1, 'cairn://p/prj/t/planning', 'thread', 'named',
                          'chore', 'named by creator', 'named', 'h',
                          '[{\"node\":\"gone\",\"model\":\"claude/sonnet\"}]'
                     FROM executions WHERE issue_id = 'i3';",
            )
            .await
            .unwrap();
        let read = read_as_run(&env, "cairn://p/prj/3/executions/1").await;
        assert!(
            read.contains("recipe: chore · named · filed by thread cairn://p/prj/t/planning"),
            "{read}"
        );
        assert!(read.contains("gone at filing: claude/sonnet"), "{read}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_route_is_saved_only_when_its_execution_could_start() {
        let env = env("settings-route-save.db").await;
        let saved = env.orch.config_dir.join("routes/mentions.yaml");
        let route = |sink: Value| {
            json!({"definition": {
                "name": "Mentions", "description": "File mentions.", "enabled": true,
                "nodes": [
                    {"id": "mention", "type": "trigger", "when": {"fact": "github_comment"}},
                    {"id": "work", "type": "sink", "sink": sink}
                ],
                "edges": [{"from": "mention", "to": "work"}]
            }})
        };
        for (execution, expected) in [
            (json!({"agent": "absent"}), "absent"),
            (json!({"addons": ["absent"]}), "absent"),
            (json!({"skills": ["absent"]}), "absent"),
            (json!({"models": ["no-such-pool"]}), "no-such-pool"),
            (json!({"agent": "review", "addons": []}), "read-only"),
        ] {
            let refused = failure(
                &write(
                    &env,
                    "cairn://routes",
                    "create",
                    route(json!({"kind": "issue", "labels": ["github"], "execution": execution})),
                )
                .await,
            );
            assert!(refused.contains(expected), "{execution}: {refused}");
            assert!(!saved.exists(), "{execution}");
        }
        summary(
            &write(
                &env,
                "cairn://routes",
                "create",
                route(
                    json!({"kind": "issue", "labels": ["github"], "recipe": null, "execution": {}}),
                ),
            )
            .await,
        );
        let text = std::fs::read_to_string(&saved).unwrap();
        assert!(text.contains("execution: {}"), "{text}");
        assert!(!text.contains("recipe"), "{text}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn overrides_beside_settings_choose_models_and_nothing_else() {
        let env = env("settings-overrides.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/1/executions",
                "append",
                json!({
                    "addons": [],
                    "overrides": {"agents": {"agent": {"models": ["lg"]}, "review": {"models": ["md"]}}}
                }),
            )
            .await,
        );
        let snapshot: cairn_core::models::ExecutionSnapshot = serde_json::from_str(
            &text(
                &env,
                "SELECT snapshot FROM executions WHERE issue_id = 'i1'",
            )
            .await,
        )
        .unwrap();
        for (agent, pool) in [("agent", "lg"), ("review", "md")] {
            assert_eq!(
                serde_json::to_value(&snapshot.agents[agent].models).unwrap(),
                json!([pool]),
                "{agent}"
            );
        }
        for (overrides, expected) in [
            (json!({"without": ["pr"]}), "deliver"),
            (json!({"nodes": {"builder": {"agent": "review"}}}), "agent"),
            (
                json!({"agents": {"agent": {"prompt": "be brief"}}}),
                "not settable at launch",
            ),
            (
                json!({"agents": {"build": {"models": ["lg"]}}}),
                "it runs `agent`, `review`",
            ),
        ] {
            let refused = failure(
                &write(
                    &env,
                    "cairn://p/prj/issues",
                    "append",
                    json!({"title": "Overridden", "execution": {"overrides": overrides}}),
                )
                .await,
            );
            assert!(refused.contains(expected), "{overrides}: {refused}");
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE title = 'Overridden'"
            )
            .await,
            0
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retired_agent_names_run_as_their_successor_or_say_what_to_send() {
        let env = env("settings-retired-agents.db").await;
        for (name, expected) in [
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
            (
                "cairn-setup",
                Err("skills: [\"setup\", \"project-config\"]"),
            ),
            ("proctor", Err("Agent config not found")),
        ] {
            let result = write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({
                    "title": format!("Launch {name}"),
                    "execution": {"agent": name, "deliver": "report", "addons": [], "review": false}
                }),
            )
            .await;
            match expected {
                Ok(id) => {
                    let reply = summary(&result);
                    assert!(reply.contains(&format!("now runs as '{id}'")), "{reply}");
                    let number = text(&env, "SELECT CAST(MAX(number) AS TEXT) FROM issues").await;
                    assert_eq!(agent_steps(&env, number.parse().unwrap()).await, id);
                }
                Err(hint) => assert!(failure(&result).contains(hint), "{result}"),
            }
        }
        std::fs::write(
            env.orch.config_dir.join("agents/build.md"),
            "---\nname: Custom build\ndescription: Project implementation\n---\nCustom instructions.",
        )
        .unwrap();
        let custom = summary(
            &write(
                &env,
                "cairn://p/prj/issues",
                "append",
                json!({"title": "Custom", "execution": {"agent": "build", "deliver": "report"}}),
            )
            .await,
        );
        assert!(!custom.contains("now runs as"), "{custom}");
        assert!(custom.contains("build · Report"), "{custom}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_fix_hint_for_a_launched_step_moves_its_selection() {
        let env = env("resolution-launched-hint.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/4/executions",
                "append",
                unplanned_fields(),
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

        let filing = cairn_core::internal::execution::filing::ExecutionFiling::new(unplanned());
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
                 {agent:\"agent\",snapshot:{selection:"
            ),
            "{fix}"
        );
        assert!(!fix.contains("snapshot:{models"), "{fix}");
        assert!(
            fix.contains(" · re-run: append {addons:[],review:false,models:[...]} to "),
            "{fix}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_report_filing_ends_in_a_report_that_waits_for_confirmation() {
        let env = env("resolution-report.db").await;
        let filed = summary(
            &write(
                &env,
                "cairn://p/prj/4/executions",
                "append",
                json!({ "deliver": "report" }),
            )
            .await,
        );
        assert!(
            filed.contains("ends in the report artifact · for a different handoff"),
            "{filed}"
        );
        assert!(!filed.contains("publishes a PR"), "{filed}");
        assert!(filed.contains("\nBuilder "), "{filed}");

        let job = text(
            &env,
            "SELECT j.id FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE e.issue_id = 'i4' AND j.node_name = 'Builder'",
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

    #[tokio::test(flavor = "multi_thread")]
    async fn a_live_edit_is_recorded_and_the_execution_read_shows_it() {
        let env = env("resolution-edit.db").await;
        summary(
            &write(
                &env,
                "cairn://p/prj/3/executions",
                "append",
                unplanned_fields(),
            )
            .await,
        );
        summary(
            &write(
                &env,
                "cairn://p/prj/3/executions/1",
                "patch",
                json!({ "agent": "agent", "snapshot": { "models": ["sm"] } }),
            )
            .await,
        );
        let recorded = text(
            &env,
            "SELECT changed || ' ' || after FROM execution_agent_edits",
        )
        .await;
        assert_eq!(
            recorded,
            "[\"models\"] {\"models\":[\"sm\"],\"selection\":null}"
        );
        let read = read_as_run(&env, "cairn://p/prj/3/executions/1").await;
        assert!(read.contains("- agent edited (models)"), "{read}");
    }
}
