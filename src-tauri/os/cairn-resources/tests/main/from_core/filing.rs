//! Public filing responses across the engine's resource port.
use cairn_core::internal::execution::gates::sweep::testing::{env, execution, RECIPE};
use cairn_core::internal::execution::placement::filing::FilingSnapshot;
use serde_json::json;

#[tokio::test]
async fn public_batch_filing_lines_match_applied_snapshots() {
    let env = env("public-batch-filing.db").await;
    env.orch
        .fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    // The public write door: one batch files an issue with its execution
    // and starts another, sharing one enrichment scope; each resolved
    // line is the one its placement record carries. The issue target is
    // project-relative, canonicalized against the caller's home first.
    env.db
        .execute(
            "UPDATE projects SET next_issue_number = 10 WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
    let report = cairn_core::internal::mcp::handlers::write::handle_write(
        &env.orch,
        &cairn_core::internal::mcp::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().to_string(),
            run_id: Some("run-coord".to_string()),
            tool: "write".to_string(),
            payload: json!({"changes": [
                {"target": "cairn:@/issues", "mode": "append",
                 "payload": {"title": "Batch filed", "execution": {"recipe": RECIPE}}},
                {"target": "cairn://p/prj/3/executions", "mode": "append",
                 "payload": {"recipe": RECIPE}}
            ]}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        },
    )
    .await;
    let created = env
        .db
        .query_opt_i64("SELECT number FROM issues WHERE title = 'Batch filed'", ())
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("the batch created its issue: {report}"));
    for number in [created as i32, 3] {
        let (execution_id, ..) = execution(&env, number).await;
        let (state, _, placement) =
            cairn_core::internal::execution::queue::filing_snapshot(&env.orch, &execution_id)
                .await
                .unwrap();
        let placement = placement.expect("first membership records a placement");
        let persisted = env
            .db
            .query_opt_text(
            "SELECT json_extract(payload, '$.filing_snapshot') FROM queue_placements WHERE id = ?1",
            (placement.id,),
            )
            .await
            .unwrap()
            .expect("the reply snapshot is persisted");
        let snapshot: FilingSnapshot = serde_json::from_str(&persisted).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&report).unwrap();
        // The issue create answers with the short rendering, the executions
        // append with the full one; each is the resolved enriched text.
        let line = if number == created as i32 {
            snapshot.filing_line()
        } else {
            snapshot.line()
        };
        assert!(
            parsed["applied"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["summary"]
                    .as_str()
                    .is_some_and(|summary| summary.contains(&line))),
            "reply: {report}\nrecord: {line}"
        );
        assert_eq!(
            snapshot.queued,
            state.item(&execution_id).and_then(|item| item.in_line())
        );
        assert!(
            snapshot
                .execution_uri
                .starts_with(&format!("cairn://p/prj/{number}/executions/"))
                && !snapshot.line().contains(&execution_id),
            "the reply names the execution by its URI: {}",
            snapshot.line()
        );
        assert_eq!(
            snapshot.ranking_pending,
            placement.status == "provisional" && snapshot.queued.is_some()
        );
    }
}

/// The issue-filing door answers in one sentence plus a record: the address,
/// the recipe and where the execution stands, never the title back.
mod issue_filing_reply {
    use cairn_core::internal::execution::gates::sweep::testing::{env, Env, RECIPE};
    use serde_json::{json, Value};

    const TITLE: &str = "Sharpen the frobnicator's distinctive reply wording";

    async fn filed(name: &str) -> Env {
        let env = env(name).await;
        env.orch
            .fleet
            .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
        env.db
            .execute(
                "UPDATE projects SET next_issue_number = 100 WHERE id = 'p'",
                (),
            )
            .await
            .unwrap();
        env
    }

    async fn file(env: &Env, payload: Value) -> Value {
        let report = cairn_core::internal::mcp::handlers::write::handle_write(
            &env.orch,
            &cairn_core::internal::mcp::types::McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: "/".to_string(),
                run_id: Some("run-coord".to_string()),
                tool: "write".to_string(),
                payload: json!({"changes": [
                    {"target": "cairn://p/prj/issues", "mode": "append", "payload": payload}
                ]}),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            },
        )
        .await;
        let report: Value = serde_json::from_str(&report).unwrap_or_else(|_| panic!("{report}"));
        assert!(
            report["applied"][0].is_object(),
            "nothing applied: {report}"
        );
        report["applied"][0].clone()
    }

    /// Sentences outside the `Adjusted:` lines, which keep their own wording.
    fn sentences(summary: &str) -> usize {
        summary
            .lines()
            .filter(|line| !line.starts_with("Adjusted:"))
            .map(|line| {
                line.match_indices(['.', '!', '?'])
                    .filter(|(at, _)| matches!(line[at + 1..].chars().next(), None | Some(' ')))
                    .count()
            })
            .sum()
    }

    fn assert_reply(applied: &Value, standing: &str, state: &str) -> String {
        let summary = applied["summary"].as_str().unwrap().to_string();
        assert!(
            summary.starts_with(&format!(
                "Filed prj/100 on recipe {RECIPE}; it is {standing}"
            )),
            "{summary}"
        );
        assert_eq!(sentences(&summary), 1, "{summary}");
        assert!(!summary.contains(TITLE), "{summary}");
        let data = &applied["data"];
        assert_eq!(data["uri"], "cairn://p/prj/100", "{data}");
        assert_eq!(data["number"], 100, "{data}");
        let execution = &data["execution"];
        assert_eq!(execution["uri"], "cairn://p/prj/100/executions/1", "{data}");
        assert_eq!(execution["recipe"], RECIPE, "{data}");
        assert_eq!(execution["state"], state, "{data}");
        assert_eq!(execution["agent"], "build", "{data}");
        assert!(execution["model"].is_string(), "{data}");
        summary
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn started_at_once() {
        let env = filed("filing-reply-started.db").await;
        let applied = file(
            &env,
            json!({"title": TITLE, "description": "Body.", "execution": {"recipe": RECIPE}, "success": ["Keep the report short.", "Name the result."]}),
        )
        .await;
        let summary = assert_reply(&applied, "running ", "running");
        assert!(
            summary.lines().nth(1).unwrap().starts_with("Adjusted:"),
            "{summary}"
        );
        let description = env
            .db
            .query_opt_text(
                "SELECT description FROM issues WHERE project_id = 'p' AND number = 100",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            description.as_deref(),
            Some("Body.\n\n## Success criteria\n\nKeep the report short.\n\nName the result.")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn held_behind_a_gate() {
        let env = filed("filing-reply-held.db").await;
        let applied = file(
            &env,
            json!({"title": TITLE, "execution": {"recipe": RECIPE}, "after": [
                {"fact": "issue_merged", "issue": "cairn://p/prj/1"}
            ]}),
        )
        .await;
        let summary = assert_reply(&applied, "held until after ", "held");
        assert!(summary.contains("cairn://p/prj/1"), "{summary}");
        assert!(summary.contains("`after` → `execution.after`"), "{summary}");
        assert!(
            summary.contains("`issue_merged` → `issue_resolution` with `resolution: \"merged\"`"),
            "{summary}"
        );
        assert_eq!(summary.matches("Adjusted:").count(), 2, "{summary}");
    }

    /// A lifted key keeps its `Adjusted:` line, unshortened, after the reply.
    #[tokio::test(flavor = "multi_thread")]
    async fn filed_with_an_adjusted_key() {
        let env = filed("filing-reply-adjusted.db").await;
        let applied = file(
            &env,
            json!({"title": TITLE, "descriptoin": "Body.", "execution": {"recipe": RECIPE}}),
        )
        .await;
        let summary = assert_reply(&applied, "running ", "running");
        assert!(
            summary.contains("\nAdjusted: `changes[0].payload.descriptoin`"),
            "{summary}"
        );
    }
}

#[tokio::test]
async fn remembered_execution_append_refuses_invalid_or_live_rounds_without_writes() {
    let env = env("remembered-append-refusal.db").await;
    env.db
        .execute_script(
            r#"UPDATE issues SET parent_issue_id = NULL, parent_job_id = NULL WHERE id = 'i3';
               UPDATE projects SET upstream_full_name = 'a/b', upstream_default_branch = 'main',
                                   upstream_tracking = 1 WHERE id = 'p';
               INSERT INTO upstream_contributions(id,project_id,upstream_full_name,pr_number,
                       head_repository,head_ref,base_ref,provenance,imported_head_sha,filing_issue_id,
                       steward_execution_id,state,state_observed_at_ms,created_at_ms)
                 VALUES('c','p','a/b',1,'fork/b','topic','main','imported','tip','i3',
                        'steward','open',1,1);
               INSERT INTO threads(id,project_id,name,created_at,updated_at)
                 VALUES('t-steward','p','steward',1,1);
               INSERT INTO jobs(id,project_id,node_name,status,thread_id,uri_segment,created_at,updated_at)
                 VALUES('job-steward','p','Steward','running','t-steward','thread',1,1);
               INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
                 VALUES('run-steward','p','job-steward','live',1,1);
               INSERT INTO executions(id, recipe_id, issue_id, status, started_at, seq, snapshot)
                 VALUES('steward', 'build', 'i3', 'running', 1, 1,
                        '{"contribution":{"contributionId":"c","upstreamFullName":"a/b","prNumber":1,"headRepository":"fork/b","headRef":"topic","baseRef":"main"}}');"#,
        )
        .await
        .unwrap();
    for (payload, expected) in [
        (json!({"recipe": "chore", "contribution": null}), "verdict"),
        (
            json!({"recipe": "build", "overrides": {"without": ["Review", "Verdict"]}}),
            "verdict",
        ),
        (json!({"recipe": "build"}), "already has a live round"),
    ] {
        for preview in [true, false] {
            let report = cairn_core::internal::mcp::handlers::write::handle_write(
                &env.orch,
                &cairn_core::internal::mcp::types::McpCallbackRequest {
                    answer_bound_ms: None,
                    thread_id: None,
                    cwd: "/".to_string(),
                    run_id: Some("run-steward".to_string()),
                    tool: "write".to_string(),
                    payload: json!({"preview": preview, "changes": [
                        {"target": "cairn://p/prj/3/executions", "mode": "append", "payload": payload}
                    ]}),
                    tool_use_id: None,
                    origin: None,
                    callback_id: None,
                },
            )
            .await;
            assert!(report.contains(expected), "expected {expected}: {report}");
        }
        assert_eq!(
            env.db
                .query_opt_i64("SELECT COUNT(*) FROM executions WHERE issue_id = 'i3'", ())
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            env.db
                .query_opt_i64(
                    "SELECT COUNT(*) FROM issues WHERE id = 'i3' AND parent_thread_id IS NULL",
                    (),
                )
                .await
                .unwrap(),
            Some(1)
        );
        for (sql, expected) in [
            ("SELECT COUNT(*) FROM requests", 0),
            ("SELECT COUNT(*) FROM execution_gates", 0),
            ("SELECT COUNT(*) FROM execution_supersessions", 0),
            (
                "SELECT COUNT(*) FROM executions WHERE id = 'steward' AND status = 'running' AND lifecycle = 'canonical'",
                1,
            ),
            (
                "SELECT COUNT(*) FROM upstream_contributions WHERE id = 'c' AND steward_execution_id = 'steward' AND claim_execution_id IS NULL",
                1,
            ),
        ] {
            assert_eq!(
                env.db.query_opt_i64(sql, ()).await.unwrap(),
                Some(expected),
                "{sql}"
            );
        }
    }
}
