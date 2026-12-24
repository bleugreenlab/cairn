use crate::mcp_run_execution_fixtures::{request, setup};
use crate::scoped_tool_resources::change;
use cairn_common::js_call::CellEnvelope;
use cairn_common::read::RunBatchEnvelope;
use cairn_core::internal::callback::types::ChangeMode;
use cairn_core_base::storage::RowExt;
use cairn_mcp::dispatch::dispatch_tool;
use cairn_mcp::handlers::run::handle_run;
use serde_json::{json, Value};

#[tokio::test]
async fn scoped_tool_arguments_are_inert_through_public_and_js_runs_and_replay() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "scoped_tool_arguments_are_inert_through_public_and_js_runs_and_replay",
    ) {
        return;
    }
    let run_id = "run-scoped-tools";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let caller = request(&cwd, Some(run_id), json!({}));
    let target = "cairn://p/rhg/1/1/builder/tools";
    let shell = format!("{target}/shell-fixture");
    let inline = format!("{target}/inline-fixture");
    let params = json!({
        "sample": {"type": "string", "required": true},
        "file_only": {"type": "string", "required": true}
    });
    change(
        &orch,
        &caller,
        &shell,
        ChangeMode::Create,
        json!({
            "description": "shell fixture",
            "defaults": {"pinned_metrics": ["default_probe"], "timeout": "90s"},
            "command": r#"test -z "${CAIRN_PARAM_FILE_ONLY+x}" &&
                          printf '%s\n' '{"phase":"probe","metrics":{"fixture":1}}' > "$CAIRN_BATCH_PROGRESS" &&
                          printf 'ENV<%s>\n' "$CAIRN_PARAM_SAMPLE" &&
                          cat "$CAIRN_TOOL_PARAMS" &&
                          printf '\nEND OF FIXTURE\n'"#,
            "params": params
        }),
    )
    .await
    .unwrap();
    change(
        &orch,
        &caller,
        &inline,
        ChangeMode::Create,
        json!({
            "description": "inline fixture",
            "code": r#"const env = process.env;
                       if ("CAIRN_PARAM_FILE_ONLY" in env) throw Error("unexpected scalar");
                       const args = await Bun.file(env.CAIRN_TOOL_PARAMS).json();
                       console.log(JSON.stringify({args, sample: env.CAIRN_PARAM_SAMPLE}));"#,
            "interpreter": "javascript",
            "params": params
        }),
    )
    .await
    .unwrap();

    let sample = "first line\n雪 ' \" \\ $HOME $(printf substituted) ; & |";
    let args = json!({"sample": sample, "file_only": "preserve\u{0}exactly"});
    let invocation = |target: &str| json!({"target": target, "payload": {"args_json": args}});
    let call = |payload| {
        let req = request(&cwd, Some(run_id), payload);
        let orch = &orch;
        async move {
            let raw = dispatch_tool(orch, &req).await.into_inner().content;
            serde_json::from_str::<RunBatchEnvelope>(&raw)
                .unwrap_or_else(|error| panic!("{error}: {raw}"))
                .presented()
                .0
        }
    };
    let assert_shell = |output: &str| {
        let (header, tail) = output
            .split_once(&format!("ENV<{sample}>\n"))
            .unwrap_or_else(|| panic!("missing exact scalar in output: {output}"));
        let (file, _) = tail.split_once("\nEND OF FIXTURE").unwrap();
        assert_eq!(serde_json::from_str::<Value>(file).unwrap(), args);
        assert!(!header.contains("first line"), "{header}");
    };
    let mut initial = invocation("cairn:~/tools/shell-fixture");
    initial["pinned_metrics"] = json!(["fixture"]);
    let first = call(json!({"commands": [initial]})).await;
    assert_shell(&first);
    assert!(first.contains("Timeout: 90 s"), "{first}");
    let pins = db
        .query_one(
            "SELECT pinned_metrics_json FROM run_batch_requests WHERE run_id = ?1 AND scoped_tool = 1",
            cairn_db::turso::params![run_id],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&pins).unwrap(),
        json!({"0": ["fixture"]})
    );
    let handle = first
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("Batch "))
        .and_then(|line| line.strip_suffix('.'))
        .unwrap_or_else(|| panic!("missing batch handle: {first}"));

    for payload in [
        json!({"commands": [invocation(&shell)]}),
        json!({"from": handle}),
    ] {
        let raw = handle_run(&orch, &request(&cwd, None, payload)).await;
        assert!(!raw.contains("END OF FIXTURE"), "{raw}");
    }

    let source = format!(
        r#"const result = await cairn.run([{}]);
           if (!result.succeeded) throw Error(result.text);
           const line = result.text.split("\n").find(line => line.startsWith('{{"args":'));
           return JSON.parse(line);"#,
        invocation(&inline)
    );
    let answer = dispatch_tool(&orch, &request(&cwd, Some(run_id), json!({"js": source}))).await;
    assert!(answer.refusal.is_none(), "{}", answer.content);
    let cell: CellEnvelope = serde_json::from_str(&answer.content).unwrap();
    assert!(!cell.js_failed, "{}", cell.text);
    assert_eq!(
        serde_json::from_str::<Value>(&cell.text).unwrap(),
        json!({"args": args, "sample": sample})
    );

    change(
        &orch,
        &caller,
        &shell,
        ChangeMode::Patch,
        json!({"command": "printf 'changed tool body\\n'"}),
    )
    .await
    .unwrap();
    let fresh = call(json!({"commands": [invocation(&shell)]})).await;
    assert!(
        fresh.lines().any(|line| line == "changed tool body"),
        "{fresh}"
    );
    let replay = call(json!({"from": handle, "timeout": "15m"})).await;
    assert_shell(&replay);
    assert!(replay.contains("Timeout: 15 min"), "{replay}");
    change(&orch, &caller, &shell, ChangeMode::Delete, json!({}))
        .await
        .unwrap();
    assert_shell(&call(json!({"from": handle})).await);
}

#[tokio::test]
async fn scoped_tool_defaults_reach_batch_admission_without_widening_authority() {
    use crate::mcp_run_execution_fixtures::setup_without_executor;
    use std::time::Duration;

    const GIB: i64 = 1 << 30;
    let child = "run-scoped-admission";
    let (_temp, db, orch, cwd) = setup_without_executor(child).await;
    db.execute_script(
        "INSERT INTO threads (id, project_id, name, created_at, updated_at)
         SELECT 'scope-parent', project_id, 'roadmap', 1, 1 FROM runs WHERE id = 'run-scoped-admission';
         INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id,
                           status, created_at, updated_at, uri_segment)
         SELECT 'scope-parent-job', id, project_id, 'thread', 'thread', 'running', 1, 1, 'thread'
         FROM threads WHERE id = 'scope-parent';
         INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
         SELECT 'roadmap-run', project_id, id, 'live', 1, 1 FROM jobs WHERE id = 'scope-parent-job';
         INSERT INTO threads (id, project_id, name, created_at, updated_at)
         SELECT 'scope-unrelated', project_id, 'unrelated', 1, 1 FROM runs WHERE id = 'run-scoped-admission';
         INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id,
                           status, created_at, updated_at, uri_segment)
         SELECT 'scope-unrelated-job', id, project_id, 'thread', 'thread', 'running', 1, 1, 'thread'
         FROM threads WHERE id = 'scope-unrelated';
         INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
         SELECT 'roadmap-unrelated-run', project_id, id, 'live', 1, 1 FROM jobs WHERE id = 'scope-unrelated-job';
         UPDATE issues SET parent_thread_id = 'scope-parent' WHERE id = 'issue-run-scoped-admission';",
    )
    .await
    .unwrap();
    let owner = request(&cwd, Some("roadmap-run"), json!({}));
    let heavy = "cairn://p/rhg/roadmap/tools/heavy";
    let placed = "cairn://p/rhg/roadmap/tools/placed";
    let other = "cairn://p/rhg/roadmap/tools/other";
    let granted = "cairn://p/rhg/roadmap/tools/granted";
    for (target, defaults) in [
        (heavy, json!({"admission": {"memory": "8GiB"}})),
        (placed, json!({"executor": {"os": "linux"}})),
        (other, json!({"executor": {"os": "macos"}})),
        (granted, json!({"grants": ["parent-only"]})),
    ] {
        change(
            &orch,
            &owner,
            target,
            ChangeMode::Create,
            json!({"command": "true", "description": "scoped run fixture", "defaults": defaults}),
        )
        .await
        .unwrap();
    }

    let call = |run_id, payload| {
        let req = request(&cwd, Some(run_id), payload);
        let orch = &orch;
        async move {
            let raw = handle_run(orch, &req).await;
            serde_json::from_str::<RunBatchEnvelope>(&raw)
                .unwrap_or_else(|error| panic!("{error}: {raw}"))
        }
    };

    let assert_placement = |payload, selector: Value, expected_floor: Option<i64>| {
        let answer = call(child, payload);
        let db = &db;
        async move {
            let answer = answer.await;
            assert!(!answer.invalid_input, "{answer:?}");
            let answer = answer.presented().0;
            assert!(!answer.contains("parent-only"), "{answer}");
            // WHY: descriptions are written asynchronously by the batch ledger.
            let floor = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let rows = db
                        .query_all(
                            "SELECT selector_json, stated_floor_bytes FROM run_batch_requests
                             WHERE run_id = 'run-scoped-admission' AND scoped_tool = 1 AND selector_json IS NOT NULL",
                            (),
                            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
                        )
                        .await
                        .unwrap();
                    if let Some((_, floor)) = rows.into_iter().find(|(recorded, _)| {
                        let recorded = serde_json::from_str::<Value>(recorded).unwrap();
                        selector
                            .as_object()
                            .unwrap()
                            .iter()
                            .all(|(key, value)| recorded[key] == *value)
                    }) {
                        break floor;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("missing ledger description for {selector}: {answer}"));
            assert_eq!(floor, expected_floor, "{answer}");
        }
    };

    assert_placement(
        json!({"commands": [{"target": placed}]}),
        json!({"os": "linux"}),
        None,
    )
    .await;
    assert_placement(
        json!({"executor": {"name": "absent-override"}, "commands": [{"target": placed}]}),
        json!({"name": "absent-override"}),
        None,
    )
    .await;
    for (machine, commands, call_floor, expected) in [
        (
            "absent-parallel",
            json!([{"target": heavy}, {"target": heavy}]),
            "10GiB",
            16,
        ),
        (
            "absent-mixed",
            json!([{"target": heavy}, {"command": "true"}]),
            "2GiB",
            8,
        ),
        (
            "absent-item-override",
            json!([{"target": heavy, "admission": {"memory": "3GiB"}}, {"target": heavy}]),
            "5GiB",
            11,
        ),
        (
            "absent-call-floor",
            json!([{"target": heavy}, {"target": heavy}]),
            "20GiB",
            20,
        ),
    ] {
        assert_placement(
            json!({
                "executor": {"name": machine},
                "commands": commands,
                "admission": {"memory": call_floor}
            }),
            json!({"name": machine}),
            Some(expected * GIB),
        )
        .await;
    }

    for (run_id, payload, reason) in [
        (
            "roadmap-unrelated-run",
            json!({"commands": [{"command": "true"}, {"target": placed}]}),
            "cannot access the scoped tool address",
        ),
        (
            child,
            json!({"commands": [{"target": placed}, {"target": other}]}),
            "different executor defaults",
        ),
        (
            child,
            json!({
                "executor": {"name": "absent-call"},
                "commands": [{"target": placed, "executor": {"name": "absent-item"}}]
            }),
            "conflicts with batch-level executor",
        ),
        (
            child,
            json!({"grants": [], "commands": [{"target": granted, "grants": ["parent-only"]}]}),
            "conflicts with batch-level grants",
        ),
    ] {
        let answer = call(run_id, payload).await;
        assert!(answer.invalid_input, "{answer:?}");
        assert!(answer.items.is_empty(), "{answer:?}");
        assert!(answer.text.contains(reason), "{answer:?}");
    }

    let answer = call(child, json!({"commands": [{"target": granted}]})).await;
    assert!(
        answer
            .text
            .contains("`parent-only` is not a grant this run's project holds"),
        "{answer:?}"
    );
    assert_placement(
        json!({
            "grants": [],
            "executor": {"name": "absent-cleared-grant"},
            "commands": [{"target": granted}]
        }),
        json!({"name": "absent-cleared-grant"}),
        None,
    )
    .await;
}
