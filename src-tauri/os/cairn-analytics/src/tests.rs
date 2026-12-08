use super::*;
use crate::subscriptions::{
    plan_periods, reconcile_periods, HeldSubscription, PlanCount, UnpricedAccount,
};
use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use tempfile::tempdir;

async fn fixture_db() -> LocalDb {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("analytics-test.db"))
        .await
        .unwrap();
    // A claude job (sonnet/Builder) and a codex job (gpt-5/Planner-0), each
    // with billable turn events plus one event the backend rule must skip:
    // claude skips cumulative `result%`, codex skips `assistant`.
    db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'default', 'Proj', 'PRJ', '/tmp/prj', 1, 1);
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('job-claude', 'proj', 'merged', 'sonnet', 'builder', 'builder', 1, 1);
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('job-codex', 'proj', 'running', 'gpt-5', 'planner-0', 'planner-0', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-claude', 'job-claude', 'claude', 'open', 1, 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-codex', 'job-codex', 'codex', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-claude', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-codex', 'proj', 'job-codex', 'exited', 'sess-codex', 1, 1);

            -- Claude: two assistant events count (135 + 20 = 155); result skipped.
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('c1', 'run-claude', 'sess-claude', 1, 1, 'assistant', '{}',
                NULL, 90000, 10, 100, 20, 5, 3);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('c2', 'run-claude', 'sess-claude', 2, 2, 'assistant', '{}',
                NULL, 90001, 12, 0, 0, 8, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('c3', 'run-claude', 'sess-claude', 3, 3, 'result:success', '{}',
                NULL, 90002, 99999, 99999, 99999, 99999, 0);

            -- Codex: two result events count all disjoint components
            -- (160 + 300 = 460); assistant skipped.
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('x1', 'run-codex', 'sess-codex', 1, 1, 'result:success', '{}',
                NULL, 90000, 100, 50, 0, 10, 0);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('x2', 'run-codex', 'sess-codex', 2, 2, 'result:success', '{}',
                NULL, 90001, 200, 80, 0, 20, 0);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('x3', 'run-codex', 'sess-codex', 3, 3, 'assistant', '{}',
                NULL, 90002, 88888, 0, 0, 88888, 0);

            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                target_branch, status, opened_at, updated_at, merged_at, additions, deletions)
             VALUES ('mr1', 'job-claude', 'proj', NULL, 'PR', 'agent/x', 'main', 'merged',
                90100, 90100, 90100, 100, 55);
            ",
        )
        .await
        .unwrap();
    // These tests seed events via raw SQL, bypassing the per-event insert
    // seam that keeps the rollup current in production. The read paths no
    // longer fold on open, so run the one-time backfill once here — exactly
    // as startup does for pre-seam historical events.
    queries::fold_token_rollup(&db).await.unwrap();
    db
}

#[tokio::test]
async fn tool_summary_recovers_next_maximum_after_result_update() {
    let db = fixture_db().await;
    db.execute_script(
        "INSERT INTO tool_invocations(id,event_id,tool_use_id,run_id,ts,verb,tool_name,target_scheme,target_kind,target_path,is_error,result_ts)
         VALUES ('max-a','max-a','a','run-claude',90000,'read','read','file','rs','same.rs',0,90010),
                ('max-b','max-b','b','run-claude',90000,'read','read','file','rs','same.rs',0,90008);
         UPDATE tool_invocations SET result_ts = 90005 WHERE id = 'max-a';",
    ).await.unwrap();
    let max = db
        .query_opt_i64(
            "SELECT max_duration_s FROM tool_analytics_hourly WHERE target_path='same.rs'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(max, Some(8));
}

/// A tool result's update fires both `tool_analytics_*_update` triggers inside
/// the transcript writer's transaction, once per tool result, so their bodies
/// must seek. A `Rewind` over a real table, or the `MAX` recompute served from
/// the cross-run shape index, walks that table on every tool result: 84 s cold
/// on a production clone (cairn/5907). `EXPLAIN` inlines trigger subprograms
/// where `EXPLAIN QUERY PLAN` shows none, so the bytecode is the witness.
#[tokio::test]
async fn tool_result_update_seeks_its_buckets() {
    let db = fixture_db().await;
    let ops = db
        .query_all(
            format!("EXPLAIN {}", queries::TOOL_RESULT_UPDATE_SQL),
            params![
                "run-claude",
                "plan-tu",
                1i64,
                90010i64,
                "refused",
                "refused"
            ],
            |row| Ok((row.text(1)?, row.text(7)?)),
        )
        .await
        .unwrap();
    let listing = ops
        .iter()
        .map(|(op, comment)| format!("{op} {comment}"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        ops.iter().filter(|(op, _)| op == "Program").count() >= 2,
        "both update triggers should run as subprograms:\n{listing}"
    );
    assert!(
        !ops.iter()
            .any(|(op, comment)| op == "Rewind" && !comment.contains("ephemeral")),
        "a trigger body walks a table:\n{listing}"
    );
    assert!(
        !listing.contains("idx_tool_invocations_shape"),
        "the MAX recompute walks every run's invocations of the shape:\n{listing}"
    );
}

/// The zero-count delete is scoped to the bucket the update just decremented.
/// A lone invocation's bucket reaches zero, is deleted, and is rebuilt from the
/// updated fact, so the result lands as one bucket with the new measures.
#[tokio::test]
async fn tool_result_update_rebuilds_a_lone_bucket() {
    let db = fixture_db().await;
    db.execute_script(
        "INSERT INTO tool_invocations(id,event_id,tool_use_id,run_id,ts,verb,tool_name,target_scheme,target_kind,target_path,is_error,result_ts)
         VALUES ('lone','lone','lone-tu','run-claude',90000,'read','read','file','rs','lone.rs',0,NULL);",
    )
    .await
    .unwrap();
    db.execute(
        queries::TOOL_RESULT_UPDATE_SQL,
        params![
            "run-claude",
            "lone-tu",
            1i64,
            90007i64,
            "refused",
            "refused"
        ],
    )
    .await
    .unwrap();
    let buckets = db
        .query_all(
            "SELECT invocation_count, error_count, duration_count, duration_error_count,
                    duration_sum_s, max_duration_s
             FROM tool_analytics_hourly WHERE target_path = 'lone.rs'",
            (),
            |row| {
                Ok((
                    row.i64(0)?,
                    row.i64(1)?,
                    row.i64(2)?,
                    row.i64(3)?,
                    row.i64(4)?,
                    row.i64(5)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(buckets, vec![(1, 1, 1, 1, 7, 7)]);
}

#[tokio::test]
async fn same_group_inserts_do_not_scan_raw_facts() {
    let db = fixture_db().await;
    let plan = db.query_all(
        "EXPLAIN QUERY PLAN INSERT INTO tool_invocations(id,event_id,tool_use_id,run_id,ts,verb,tool_name,target_scheme,target_kind,target_path,is_error,result_ts)
         VALUES ('plan','plan','plan','run-claude',90000,'read','read','file','rs','same.rs',0,90001)",
        (), |row| row.text(3),
    ).await.unwrap().join(" ");
    assert!(
        !plan.contains("SCAN ti"),
        "insert trigger must not scan raw facts: {plan}"
    );
}

#[tokio::test]
async fn tool_queries_preserve_non_aligned_half_open_ranges() {
    let db = fixture_db().await;
    db.execute_script(
        "INSERT INTO tool_invocations(id,event_id,tool_use_id,run_id,ts,verb,tool_name,target_scheme,target_kind,target_path,is_error,result_ts)
         VALUES ('edge-a','edge-a','a','run-claude',37799,'read','read','file','rs','a.rs',0,37800),
                ('edge-b','edge-b','b','run-claude',37800,'read','read','file','rs','b.rs',1,37802),
                ('edge-c','edge-c','c','run-claude',37801,'run','run','shell','cargo','cargo test',0,37804);",
    ).await.unwrap();
    let range = TimeRange::new(Some(37800), Some(37801));
    let breakdown = target_breakdown(&db, &Scope::default(), &range)
        .await
        .unwrap();
    assert_eq!(breakdown.total, 1);
    assert_eq!(breakdown.shapes[0].error_count, 1);
    let errors = tool_error_rate(&db, &Scope::default(), &range, Bucket::Hour)
        .await
        .unwrap();
    assert_eq!((errors[0].total, errors[0].errors), (1, 1));
}

fn econ<'a>(rows: &'a [EconomicsRow], key: &str) -> &'a EconomicsRow {
    rows.iter()
        .find(|r| r.key == key)
        .unwrap_or_else(|| panic!("missing key {key}"))
}

#[tokio::test]
async fn tokens_per_loc_divides_billable_by_lines() {
    let db = fixture_db().await;
    let rows = tokens_per_loc(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r.job_id, "job-claude");
    assert_eq!(r.billable_tokens, 155);
    assert_eq!(r.lines_changed, 155);
    assert!((r.tokens_per_line - 1.0).abs() < 1e-9);
    assert_eq!(r.role, "Builder");
}

#[tokio::test]
async fn merged_pr_economics_normalizes_per_pr() {
    let db = fixture_db().await;
    let out = merged_pr_economics(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    // Only job-claude shipped a merged PR (mr1); job-codex produced none.
    let m = out
        .by_model
        .iter()
        .find(|r| r.key == "sonnet")
        .expect("sonnet model row");
    assert_eq!(m.pr_count, 1);
    assert_eq!(m.billable_tokens, 155);
    assert_eq!(m.lines_changed, 155);
    assert!((m.tokens_per_pr - 155.0).abs() < 1e-9);
    assert!((m.tokens_per_line - 1.0).abs() < 1e-9);
    assert!(m.cost_usd > 0.0);
    // One PR, so cost_per_pr equals the total cost.
    assert!((m.cost_per_pr - m.cost_usd).abs() < 1e-9);
    // Codex model never shipped a PR in the fixture.
    assert!(!out.by_model.iter().any(|r| r.key == "gpt-5"));
    // Role groups on agent_config_id ("builder" -> "Builder").
    let r = out
        .by_role
        .iter()
        .find(|r| r.key == "Builder")
        .expect("Builder role row");
    assert_eq!(r.pr_count, 1);
    assert_eq!(r.billable_tokens, 155);
}

#[tokio::test]
async fn merged_pr_cost_trend_buckets_by_merge_day() {
    let db = fixture_db().await;
    let pts = merged_pr_cost_trend(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();
    assert_eq!(pts.len(), 1);
    // mr1 merged_at 90100 falls in the day bucket starting at 86400.
    assert_eq!(pts[0].bucket_start, 86400);
    assert_eq!(pts[0].pr_count, 1);
    assert_eq!(pts[0].billable_tokens, 155);
    assert_eq!(pts[0].lines_changed, 155);
}

#[tokio::test]
async fn issue_lead_times_measures_open_to_first_merge() {
    let db = fixture_db().await;
    // Seed an issue whose PR merges 3600s after it opened. Its own job is
    // needed because merge_requests.job_id is UNIQUE (one PR per job), and
    // the fixture's mr1 has a NULL issue_id so it yields no lead-time point.
    db.execute_script(
            "
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('job-lead', 'proj', 'merged', 'sonnet', 'builder', 'builder', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss1', 'proj', 1, 'Feature', 'merged', 1000, 1000);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                target_branch, status, opened_at, updated_at, merged_at, additions, deletions)
             VALUES ('mr-lead', 'job-lead', 'proj', 'iss1', 'PR', 'agent/y', 'main', 'merged',
                2000, 4600, 4600, 10, 5);
            ",
        )
        .await
        .unwrap();
    let pts = issue_lead_times(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    assert_eq!(pts.len(), 1);
    assert_eq!(pts[0].lead_seconds, 3600); // 4600 - 1000
    assert_eq!(pts[0].merged_at, 4600);
}

#[tokio::test]
async fn scope_filter_restricts_to_project() {
    let db = fixture_db().await;
    let out = model_role_economics(
        &db,
        &Scope::new(Some("other-proj".to_string())),
        &TimeRange::default(),
    )
    .await
    .unwrap();
    assert!(out.by_model.is_empty());
}

#[tokio::test]
async fn tool_backfill_extracts_and_breaks_down_shapes() {
    let db = fixture_db().await;
    // An assistant event with two tool uses (a cairn file read + a shell
    // run), plus a tool_result marking the read as an error.
    db.execute_script(
            "
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-tools', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('ev-a', 'run-tools', 'sess-claude', 1, 1, 'assistant',
                '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"tu1\",\"name\":\"mcp__cairn__read\",\"input\":{\"paths\":[\"file:src/lib.rs\"]}},{\"id\":\"tu2\",\"name\":\"run\",\"input\":{\"commands\":[{\"command\":\"cargo test\"}]}}]}',
                NULL, 90000);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('ev-r', 'run-tools', 'sess-claude', 2, 2, 'tool_result',
                '{\"eventType\":\"tool_result\",\"toolUseId\":\"tu1\",\"toolName\":\"read\",\"toolResult\":\"boom\",\"isError\":true}',
                NULL, 90001);
            ",
        )
        .await
        .unwrap();

    let summary = backfill_tool_invocations(&db).await.unwrap();
    assert_eq!(summary.rows_written, 2);
    assert_eq!(summary.total_indexed, 2);

    // A second pass is a no-op: the run watermark has advanced.
    let again = backfill_tool_invocations(&db).await.unwrap();
    assert_eq!(again.runs_processed, 0);

    let breakdown = target_breakdown(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    assert_eq!(breakdown.total, 2);
    let read_shape = breakdown
        .shapes
        .iter()
        .find(|s| s.verb == "read" && s.scheme == "file")
        .expect("read/file shape");
    assert_eq!(read_shape.count, 1);
    assert_eq!(read_shape.error_count, 1);
    assert!((read_shape.error_rate - 1.0).abs() < 1e-9);
    assert!(breakdown
        .shapes
        .iter()
        .any(|s| s.verb == "run" && s.scheme == "shell"));
    assert!(breakdown
        .top_targets
        .iter()
        .any(|t| t.target == "src/lib.rs"));
}

#[tokio::test]
async fn tool_backfill_populates_result_timestamps() {
    let db = fixture_db().await;
    db.execute_script(
            r#"
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-result-ts', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('rt-a', 'run-result-ts', 'sess-claude', 1, 1, 'assistant',
                '{"eventType":"assistant","isError":false,"toolUses":[{"id":"rtu","name":"read","input":{"paths":["file:src/lib.rs"]}}]}',
                NULL, 91000);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('rt-r', 'run-result-ts', 'sess-claude', 2, 2, 'tool_result',
                '{"eventType":"tool_result","toolUseId":"rtu","toolName":"read","toolResult":"ok","isError":false}',
                'rtu', 91012);
            "#,
        )
        .await
        .unwrap();

    backfill_tool_invocations(&db).await.unwrap();
    let result_ts = db
        .query_one(
            "SELECT result_ts FROM tool_invocations WHERE tool_use_id = 'rtu'",
            (),
            |row| row.opt_i64(0),
        )
        .await
        .unwrap();
    assert_eq!(result_ts, Some(91012));
}

#[tokio::test]
async fn live_tool_maintenance_sets_result_timestamp() {
    let db = fixture_db().await;
    db.write(|conn| {
            Box::pin(async move {
                queries::maintain_rollups_on_insert(
                    conn,
                    "live-a",
                    "run-claude",
                    92000,
                    "assistant",
                    r#"{"eventType":"assistant","isError":false,"toolUses":[{"id":"live-tu","name":"run","input":{"commands":[{"command":"cargo test"}]}}]}"#,
                    None,
                )
                .await?;
                queries::maintain_rollups_on_insert(
                    conn,
                    "live-r",
                    "run-claude",
                    92009,
                    "tool_result",
                    r#"{"eventType":"tool_result","toolUseId":"live-tu","toolName":"run","toolResult":"ok","isError":true}"#,
                    None,
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    let row = db
        .query_one(
            "SELECT is_error, result_ts FROM tool_invocations WHERE tool_use_id = 'live-tu'",
            (),
            |row| Ok((row.i64(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(row, (1, Some(92009)));
}

/// A `tool_result` event's data as the transcript stores it.
fn tool_result_data(tool_use_id: &str, text: &str, is_error: bool) -> String {
    serde_json::json!({
        "eventType": "tool_result",
        "toolUseId": tool_use_id,
        "toolResult": text,
        "isError": is_error,
    })
    .to_string()
}

async fn error_text(db: &LocalDb, tool_use_id: &str) -> (Option<String>, Option<String>) {
    db.query_one(
        "SELECT error_excerpt, error_shape FROM tool_invocations WHERE tool_use_id = ?1",
        params![tool_use_id],
        |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
    )
    .await
    .unwrap()
}

const JOURNAL_REFUSAL: &str = r#"`journal.refs` holds a JSON array; got the plain string "cairn://p/a/1 cairn://p/a/2", which is not JSON; send `refs: ["…", "…"]`"#;
const JOURNAL_SHAPE: &str = r#"`journal.refs` holds a JSON array; got the plain string "…", which is not JSON; send `refs: ["…", "…"]`"#;

/// A failed call records its failure's own message and shape, the same for a
/// refusal sent alone as for one item of a partly applied batch; a call that
/// succeeded records neither.
#[tokio::test]
async fn live_tool_maintenance_records_what_a_failure_said() {
    let db = fixture_db().await;
    let other_refusal = r#"`journal.refs` holds a JSON array; got the plain string "cairn://p/cairn/8576, cairn://p/cairn/check-observations/291319"…, which is not JSON; send `refs: ["…", "…"]`"#;
    let report = serde_json::json!({
        "applied": [{ "index": 0, "target": "cairn://p/rs/1/messages", "mode": "append", "kind": "resource", "summary": "Sent" }],
        "failures": [{ "index": 1, "target": "cairn://p/rs/ironman/db/journal", "mode": "append", "kind": "resource", "error": other_refusal }],
        "partial_success": true
    });
    let batch = format!(
        "1 of 2 changes failed: [1] cairn://p/rs/ironman/db/journal append: {other_refusal}\n\n{report}"
    );
    let alone = format!(
        "1 of 1 changes failed: [0] cairn://p/rs/ironman/db/journal append: {JOURNAL_REFUSAL}"
    );
    let results = [
        ("ok-tu", "applied".to_string(), false),
        ("alone-tu", alone, true),
        ("batch-tu", batch, true),
    ];
    db.write(move |conn| {
        let results = results.clone();
        Box::pin(async move {
            let uses: Vec<_> = results
                .iter()
                .map(|(id, _, _)| {
                    serde_json::json!({
                        "id": id,
                        "name": "mcp__cairn__write",
                        "input": { "changes": [{ "target": "cairn://p/rs/ironman/db/journal", "mode": "append" }] }
                    })
                })
                .collect();
            let assistant = serde_json::json!({ "eventType": "assistant", "isError": false, "toolUses": uses });
            queries::maintain_rollups_on_insert(
                conn,
                "fail-a",
                "run-claude",
                94000,
                "assistant",
                &assistant.to_string(),
                None,
            )
            .await?;
            for (at, (id, text, is_error)) in results.iter().enumerate() {
                queries::maintain_rollups_on_insert(
                    conn,
                    &format!("fail-r{at}"),
                    "run-claude",
                    94001,
                    "tool_result",
                    &tool_result_data(id, text, *is_error),
                    None,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();

    assert_eq!(error_text(&db, "ok-tu").await, (None, None));
    assert_eq!(
        error_text(&db, "alone-tu").await,
        (
            Some(JOURNAL_REFUSAL.to_string()),
            Some(JOURNAL_SHAPE.to_string())
        )
    );
    assert_eq!(
        error_text(&db, "batch-tu").await,
        (
            Some(other_refusal.to_string()),
            Some(JOURNAL_SHAPE.to_string())
        )
    );
}

/// Failed calls indexed before the columns existed get their text from the
/// one-time startup pass, which reaches back 30 days.
#[tokio::test]
async fn startup_records_the_text_of_recent_failures_indexed_without_it() {
    let db = fixture_db().await;
    let now = chrono::Utc::now().timestamp();
    let recent = now - 86_400;
    let stale = now - 40 * 86_400;
    for (run, at) in [("run-recent-failure", recent), ("run-stale-failure", stale)] {
        let tool_use = format!("{run}-tu");
        let assistant = serde_json::json!({
            "eventType": "assistant",
            "isError": false,
            "toolUses": [{ "id": tool_use, "name": "write", "input": { "changes": [{ "target": "cairn://p/a/db/journal" }] } }]
        })
        .to_string();
        db.execute_script(&format!(
            "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
              VALUES ('{run}', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
             INSERT INTO tool_invocations(id, event_id, tool_use_id, run_id, ts, verb, tool_name,
                 target_scheme, target_kind, target_path, is_error, result_ts)
              VALUES ('{run}-a:{tool_use}', '{run}-a', '{tool_use}', '{run}', {at},
                 'write', 'write', 'cairn', 'db', 'cairn://p/a/db/journal', 1, {at});"
        ))
        .await
        .unwrap();
        for (seq, (id, kind, data)) in [
            (format!("{run}-a"), "assistant", assistant),
            (
                format!("{run}-r"),
                "tool_result",
                tool_result_data(&tool_use, JOURNAL_REFUSAL, true),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            db.execute(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                     parent_tool_use_id, created_at)
                 VALUES (?1, ?2, 'sess-claude', ?3, ?3, ?4, ?5, NULL, ?6)",
                params![id, run, seq as i64, kind, data, at],
            )
            .await
            .unwrap();
        }
    }
    db.execute_script(
        "UPDATE analytics_rollup_backfill_state
          SET backfilled_at = 1, tool_results_backfilled_at = 1,
              tool_error_text_backfilled_at = NULL
          WHERE id = 1;",
    )
    .await
    .unwrap();

    run_historical_backfill(&db).await.unwrap();

    assert_eq!(
        error_text(&db, "run-recent-failure-tu").await,
        (
            Some(JOURNAL_REFUSAL.to_string()),
            Some(JOURNAL_SHAPE.to_string())
        )
    );
    assert_eq!(error_text(&db, "run-stale-failure-tu").await, (None, None));
}

#[tokio::test]
async fn startup_reconciles_legacy_null_result_rows_after_historical_marker() {
    let db = fixture_db().await;
    db.execute_script(
            r#"
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-legacy-result-ts', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('legacy-a', 'run-legacy-result-ts', 'sess-claude', 1, 1, 'assistant',
                '{"eventType":"assistant","isError":false,"toolUses":[{"id":"legacy-tu","name":"read","input":{"paths":["file:src/lib.rs"]}}]}',
                NULL, 93000);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('legacy-r', 'run-legacy-result-ts', 'sess-claude', 2, 2, 'tool_result',
                '{"eventType":"tool_result","toolUseId":"legacy-tu","toolName":"read","toolResult":"boom","isError":true}',
                'legacy-tu', 93012);

            INSERT INTO tool_invocations(id, event_id, tool_use_id, run_id, ts, verb, tool_name,
                target_scheme, target_kind, target_path, is_error, result_ts)
             VALUES ('legacy-a:legacy-tu', 'legacy-a', 'legacy-tu', 'run-legacy-result-ts', 93000,
                'read', 'read', 'file', 'rs', 'src/lib.rs', 0, NULL);
            INSERT INTO tool_invocation_runs(run_id, processed_through, updated_at)
             VALUES ('run-legacy-result-ts', 93012, 93012);
            UPDATE analytics_rollup_backfill_state
             SET backfilled_at = 1, tool_results_backfilled_at = NULL
             WHERE id = 1;
            "#,
        )
        .await
        .unwrap();

    queries::backfill_tool_invocations(&db).await.unwrap();
    let before_reconcile = db
        .query_one(
            "SELECT result_ts FROM tool_invocations WHERE tool_use_id = 'legacy-tu'",
            (),
            |row| row.opt_i64(0),
        )
        .await
        .unwrap();
    assert_eq!(before_reconcile, None);

    run_historical_backfill(&db).await.unwrap();

    let row = db
        .query_one(
            "SELECT is_error, result_ts FROM tool_invocations WHERE tool_use_id = 'legacy-tu'",
            (),
            |row| Ok((row.i64(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(row, (1, Some(93012)));

    let marker = db
        .query_one(
            "SELECT tool_results_backfilled_at FROM analytics_rollup_backfill_state WHERE id = 1",
            (),
            |row| row.opt_i64(0),
        )
        .await
        .unwrap();
    assert!(marker.is_some());
}

#[tokio::test]
async fn tool_calls_per_session_averages_calls() {
    let db = fixture_db().await;
    // A run on sess-claude with two tool uses; backfill turns those into two
    // tool_invocations rows, so the session has 2 tool calls.
    db.execute_script(
            "
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-tools', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('ev-a', 'run-tools', 'sess-claude', 1, 1, 'assistant',
                '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"tu1\",\"name\":\"mcp__cairn__read\",\"input\":{\"paths\":[\"file:src/lib.rs\"]}},{\"id\":\"tu2\",\"name\":\"run\",\"input\":{\"commands\":[{\"command\":\"cargo test\"}]}}]}',
                NULL, 90000);
            ",
        )
        .await
        .unwrap();
    backfill_tool_invocations(&db).await.unwrap();

    let rows =
        avg_tool_calls_per_session(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].session_count, 1);
    assert!((rows[0].avg_calls - 2.0).abs() < 1e-9);
    // 90000s falls in the day bucket starting at 86400.
    assert_eq!(rows[0].bucket_start, 86400);
}

// --- Effective (subscription-normalized) cost ---

/// 2025-01-01 and 2025-02-01 00:00:00 UTC, the month-bucket boundaries used
/// by the effective-cost tests.
const JAN_2025: i64 = 1_735_689_600;
const FEB_2025: i64 = 1_738_368_000;

async fn cost_db() -> LocalDb {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("eff-cost-test.db"))
        .await
        .unwrap();
    db.execute(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'default', 'Proj', 'PRJ', '/tmp/prj', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db
}

/// Seed a job/session/run triple keyed by `suffix` for one backend+model.
async fn seed_run(db: &LocalDb, suffix: &str, backend: &str, model: &str) {
    db.execute_script(format!(
            "INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
              VALUES ('job-{s}', 'proj', 'running', '{model}', 'builder', 'builder', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sess-{s}', 'job-{s}', '{backend}', 'open', 1, 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
              VALUES ('run-{s}', 'proj', 'job-{s}', 'exited', 'sess-{s}', 1, 1);",
            s = suffix,
            model = model,
            backend = backend
        ))
        .await
        .unwrap();
}

/// Insert one event on `run-{suffix}` with the given type, timestamp, input
/// and output tokens, and optional real `cost_usd`.
#[allow(clippy::too_many_arguments)]
async fn add_event(
    db: &LocalDb,
    id: &str,
    suffix: &str,
    etype: &str,
    ts: i64,
    input: i64,
    output: i64,
    cost: Option<f64>,
) {
    let cost_sql = cost.map_or_else(|| "NULL".to_string(), |c| c.to_string());
    // `sequence` is allocated here rather than hardcoded so a run can carry more
    // than one seeded event: `events(run_id, sequence)` is UNIQUE (CAIRN-3290).
    db.execute_script(format!(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens, cost_usd)
             VALUES ('{id}', 'run-{suffix}', 'sess-{suffix}',
                (SELECT COALESCE(MAX(sequence), -1) + 1 FROM events WHERE run_id = 'run-{suffix}'),
                {ts}, '{etype}', '{{}}',
                NULL, {ts}, {input}, 0, 0, {output}, 0, {cost_sql});"
    ))
    .await
    .unwrap();
    // Raw-SQL seed bypasses the per-event insert seam; fold so the rollup
    // stays current the way the live insert path keeps it.
    queries::fold_token_rollup(db).await.unwrap();
}

/// Record that `account` held `plan_key` (labelled `plan`) on `backend` from
/// `from` until `to` (still held when `None`).
async fn hold(
    db: &LocalDb,
    account: &str,
    backend: &str,
    plan_key: Option<&str>,
    plan: &str,
    from: i64,
    to: Option<i64>,
) {
    db.execute(
        "INSERT INTO subscription_periods
            (id, account_id, provider, plan_key, plan_label, account_label, started_at, ended_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        cairn_db::turso::params![
            format!("{account}@{from}"),
            account,
            backend,
            plan_key.map(str::to_string),
            plan,
            format!("{account}@example.com"),
            from,
            to
        ],
    )
    .await
    .unwrap();
}

fn point<'a>(
    points: &'a [EffectiveCostPoint],
    month_start: i64,
    backend: &str,
) -> &'a EffectiveCostPoint {
    points
        .iter()
        .find(|p| p.month_start == month_start && p.backend == backend)
        .unwrap_or_else(|| panic!("missing point for {backend} @ {month_start}"))
}

#[tokio::test]
async fn claude_upgrade_within_a_month_counts_only_the_latest_plan_price() {
    let db = cost_db().await;
    let detected_at = JAN_2025 + 15 * 86400;
    hold(
        &db,
        "claude",
        "claude",
        Some("max_5x"),
        "Max 5x",
        JAN_2025,
        Some(detected_at),
    )
    .await;
    hold(
        &db,
        "claude",
        "claude",
        Some("max_20x"),
        "Max 20x",
        detected_at,
        None,
    )
    .await;
    seed_run(&db, "claude-run", "claude", "claude-sonnet-4-5").await;
    add_event(
        &db,
        "claude-event",
        "claude-run",
        "assistant",
        detected_at + 100,
        1000,
        1000,
        None,
    )
    .await;
    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "claude");
    assert_eq!(
        p.subscription_cost,
        Some(200.0),
        "not 100 + 200 or two monthly fees"
    );
    assert_eq!(p.billable_tokens, 2000);
    assert_eq!(
        p.plans,
        vec![PlanCount {
            label: "Max 20x".into(),
            count: 1
        }]
    );
    assert!(p.unpriced_accounts.is_empty());
}

fn held(account: &str, plan_key: Option<&str>, plan: &str, created_at: i64) -> HeldSubscription {
    HeldSubscription {
        account_id: account.to_string(),
        account_label: format!("{account}@example.com"),
        provider: "codex".to_string(),
        plan_key: plan_key.map(str::to_string),
        plan_label: plan.to_string(),
        created_at,
    }
}

#[tokio::test]
async fn periods_open_close_and_backfill_from_the_credential_lifecycle() {
    let db = cost_db().await;
    // First sight backfills from when each account was added.
    let now = FEB_2025;
    let both = [
        held("a", Some("plus"), "Plus", JAN_2025),
        held("b", None, "Pro", JAN_2025 + 5),
    ];
    assert!(reconcile_periods(&db, &both, now).await.unwrap());
    // Nothing changed: nothing written.
    assert!(!reconcile_periods(&db, &both, now + 1).await.unwrap());
    let periods = plan_periods(&db).await.unwrap();
    assert_eq!(
        periods
            .iter()
            .map(|p| (p.account_id.as_str(), p.started_at, p.ended_at))
            .collect::<Vec<_>>(),
        [("a", JAN_2025, None), ("b", JAN_2025 + 5, None)]
    );

    // b's plan is chosen: its period closes and a new one opens now; a
    // rename updates the open period in place.
    let mut renamed = held("a", Some("plus"), "Plus", JAN_2025);
    renamed.account_label = "ops@example.com".to_string();
    let chosen = [renamed, held("b", Some("pro_200"), "Pro 200", JAN_2025 + 5)];
    assert!(reconcile_periods(&db, &chosen, now + 100).await.unwrap());
    // a is removed.
    assert!(reconcile_periods(&db, &chosen[1..], now + 200)
        .await
        .unwrap());

    let periods = plan_periods(&db).await.unwrap();
    let shape: Vec<_> = periods
        .iter()
        .map(|p| {
            (
                p.account_id.as_str(),
                p.account_label.as_str(),
                p.plan_key.as_deref(),
                p.started_at,
                p.ended_at,
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (
                "a",
                "ops@example.com",
                Some("plus"),
                JAN_2025,
                Some(now + 200)
            ),
            ("b", "b@example.com", None, JAN_2025 + 5, Some(now + 100)),
            ("b", "b@example.com", Some("pro_200"), now + 100, None),
        ]
    );

    // An account that returns after its periods closed starts now, not at
    // its creation.
    let back = [
        held("a", Some("plus"), "Plus", JAN_2025),
        held("b", Some("pro_200"), "Pro 200", JAN_2025 + 5),
    ];
    assert!(reconcile_periods(&db, &back, now + 300).await.unwrap());
    let reopened = plan_periods(&db)
        .await
        .unwrap()
        .into_iter()
        .filter(|p| p.account_id == "a" && p.ended_at.is_none())
        .map(|p| p.started_at)
        .collect::<Vec<_>>();
    assert_eq!(reopened, [now + 300]);
}

#[tokio::test]
async fn row_grain_cost_keeps_unmetered_rows_in_a_metered_group() {
    let db = cost_db().await;
    seed_run(&db, "exact", "openrouter", "sonnet").await;
    seed_run(&db, "list", "openrouter", "sonnet").await;
    add_event(
        &db,
        "exact",
        "exact",
        "assistant",
        JAN_2025 + 10,
        1000,
        100,
        Some(0.42),
    )
    .await;
    add_event(
        &db,
        "list",
        "list",
        "assistant",
        JAN_2025 + 20,
        2000,
        200,
        None,
    )
    .await;

    let usage = pricing::TieredUsage {
        all: pricing::Components {
            input: 2000,
            output: 200,
            ..Default::default()
        },
        ..Default::default()
    };
    let expected = 0.42 + pricing::cost_usd("claude", Some("sonnet"), &usage);
    assert_row_grain_cost_views(&db, expected, 3300).await;
}

/// Both token events precede their settlement in the same hourly row; a count
/// of one metered event does not mean only one token event has been paid for.
/// Another hour on the same job remains independently list-priced.
#[tokio::test]
async fn row_grain_cost_partial_and_zero_metering_stays_exact_only() {
    for exact in [0.0, 0.42] {
        let db = cost_db().await;
        seed_run(&db, "partial", "openrouter", "haiku").await;
        add_event(
            &db,
            "p1",
            "partial",
            "assistant",
            JAN_2025 + 10,
            1000,
            100,
            None,
        )
        .await;
        add_event(
            &db,
            "p2",
            "partial",
            "assistant",
            JAN_2025 + 20,
            2000,
            200,
            None,
        )
        .await;
        add_event(
            &db,
            "settle",
            "partial",
            "result:success",
            JAN_2025 + 30,
            0,
            0,
            Some(exact),
        )
        .await;
        // One long-prompt request with disjoint cached input and cache writes.
        ins_ev(
            &db,
            "next",
            "run-partial",
            "sess-partial",
            3,
            "assistant",
            JAN_2025 + 3610,
            80_000,
            40_000,
            10_000,
            1_000,
            0,
            None,
        )
        .await;
        queries::fold_token_rollup(&db).await.unwrap();

        let counts = db.query_all(
            "SELECT token_event_count, exact_cost_count FROM token_rollup ORDER BY bucket_start",
            (), |row| Ok((row.i64(0)?, row.i64(1)?))
        ).await.unwrap();
        assert_eq!(counts, vec![(2, 1), (1, 0)]);
        let usage = pricing::Components {
            input: 80_000,
            cache_read: 40_000,
            cache_create: 10_000,
            output: 1_000,
        };
        let list = pricing::cost_usd(
            "claude",
            Some("haiku"),
            &pricing::TieredUsage {
                all: usage,
                long_prompt: usage,
            },
        );
        let points = cost_timeseries(&db, &Scope::default(), &TimeRange::default(), Bucket::Hour)
            .await
            .unwrap();
        assert_eq!(points.len(), 2);
        assert!((points[0].cost_usd - exact).abs() < 1e-12);
        assert!((points[1].cost_usd - list).abs() < 1e-12);
        assert_row_grain_cost_views(&db, exact + list, 134_300).await;
    }
}

/// OpenRouter's cache-write premium belongs to cache_create, not uncached
/// input. A provider settlement replaces the estimate, including a real zero.
#[tokio::test]
async fn openrouter_cache_writes_keep_their_premium_and_exact_cost() {
    let model = "anthropic/claude-haiku-5.5";
    for exact in [None, Some(0.0)] {
        let db = cost_db().await;
        seed_run(&db, "cache", "openrouter", model).await;
        ins_ev(
            &db,
            "cached",
            "run-cache",
            "sess-cache",
            0,
            "assistant",
            JAN_2025 + 10,
            1_000,
            20_000,
            10_000,
            500,
            100,
            None,
        )
        .await;
        // Result usage repeats the final generation, but must not repeat its
        // tokens in analytics; its cost is the per-turn provider settlement.
        ins_ev(
            &db,
            "settled",
            "run-cache",
            "sess-cache",
            1,
            "result:success",
            JAN_2025 + 20,
            1_000,
            20_000,
            10_000,
            500,
            100,
            exact,
        )
        .await;
        queries::fold_token_rollup(&db).await.unwrap();

        let scope = Scope::default();
        let range = TimeRange::default();
        let out = model_role_economics(&db, &scope, &range).await.unwrap();
        assert_eq!(out.by_model.len(), 1);
        let row = &out.by_model[0];
        assert_eq!(row.input_tokens, 1_000);
        assert_eq!(row.cache_read_tokens, 20_000);
        assert_eq!(row.cache_create_tokens, 10_000);
        assert_eq!(row.output_tokens, 500);
        assert_eq!(row.thinking_tokens, 100);
        assert_eq!(row.billable_tokens, 31_500);
        assert!((row.cache_hit_ratio - 20_000.0 / 31_000.0).abs() < 1e-12);
        // Per-million rates: input 0.10, read 0.01, write 0.125
        // (the explicit 1.25x premium), output 0.50. Thinking is inside output.
        let estimated = (1_000.0 * 0.10 + 20_000.0 * 0.01 + 10_000.0 * 0.125 + 500.0 * 0.50) / 1e6;
        let expected = exact.unwrap_or(estimated);
        assert!((row.cost_usd - expected).abs() < 1e-12);
        let points = cost_timeseries(&db, &scope, &range, Bucket::Hour)
            .await
            .unwrap();
        assert_eq!(points.len(), 1);
        assert!((points[0].cost_usd - expected).abs() < 1e-12);
        let provider = crate::cost::provider_model_costs(&db, "openrouter", &scope, &range)
            .await
            .unwrap();
        assert_eq!(provider.len(), 1);
        assert_eq!(provider[0].billable_tokens, 31_500);
        assert!((provider[0].cost_usd - expected).abs() < 1e-12);
    }
}

#[tokio::test]
async fn row_grain_cost_oracle_matches_nullable_dimensions() {
    let db = cost_db().await;
    seed_run(&db, "metered", "claude", "sonnet").await;
    seed_run(&db, "unmetered", "claude", "sonnet").await;
    db.execute_script(format!(
        "UPDATE jobs SET model = NULL, agent_config_id = NULL;
         INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type,
             data, created_at, input_tokens, cost_usd)
         VALUES ('m', 'run-metered', NULL, 0, {JAN_2025}, 'assistant', '{{}}', {JAN_2025}, 1000, 0.0),
                ('u', 'run-unmetered', NULL, 0, {JAN_2025}, 'assistant', '{{}}', {JAN_2025}, 2000, NULL)"
    )).await.unwrap();
    queries::fold_token_rollup(&db).await.unwrap();
    let scope = Scope::default();
    let range = TimeRange::default();
    for bucket in [Bucket::Hour, Bucket::Day, Bucket::Month] {
        let rows = queries::cost_components(&db, &scope, &range, bucket)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].model, None);
        assert_eq!(rows[0].usage.all.input, 3000);
        assert_eq!(rows[0].unmetered_usage.all.input, 2000);
        assert_eq!(rows[0].exact_cost_count, 1);
        assert_cost_components_eq(
            rows,
            queries::cost_components_live(&db, &scope, &range, bucket)
                .await
                .unwrap(),
            "nullable row dimensions",
        );
    }
}

/// These fixtures make every job ship a PR, so delivery views should reconcile
/// too. Production delivery filters and denominators remain their own.
async fn assert_row_grain_cost_views(db: &LocalDb, expected: f64, tokens: i64) {
    db.execute_script(format!(
        "INSERT INTO merge_requests(id, job_id, project_id, title, source_branch,
             target_branch, status, opened_at, updated_at, merged_at, additions, deletions)
         SELECT 'mr-' || id, id, project_id, 'PR', id, 'main', 'merged',
             {JAN_2025}, {JAN_2025}, {JAN_2025}, 10, 2 FROM jobs"
    ))
    .await
    .unwrap();
    let close = |actual: f64, label: &str| {
        assert!(
            (actual - expected).abs() < 1e-9,
            "{label}: got {actual}, expected {expected}"
        );
    };
    for scope in [Scope::default(), Scope::new(Some("proj".into()))] {
        let range = TimeRange::default();
        for bucket in [Bucket::Hour, Bucket::Day, Bucket::Week, Bucket::Month] {
            let card = cost_timeseries(db, &scope, &range, bucket).await.unwrap();
            close(card.iter().map(|r| r.cost_usd).sum(), "card");
            assert_eq!(card.iter().map(|r| r.billable_tokens).sum::<i64>(), tokens);
            let backends = cost_by_backend_timeseries(db, &scope, &range, bucket)
                .await
                .unwrap();
            close(backends.iter().map(|r| r.cost_usd).sum(), "backend");
            let models = tokens_by_model_timeseries(db, &scope, &range, bucket)
                .await
                .unwrap();
            close(models.iter().map(|r| r.cost_usd).sum(), "model chart");
            let spend = spend_by_thread(db, &scope, &range, bucket).await.unwrap();
            close(spend.total_cost_usd, "spend");
            assert_eq!(spend.billable_tokens, tokens);
            let effective = effective_cost(db, &scope, &range, bucket).await.unwrap();
            close(
                effective.iter().map(|r| r.effective_cost).sum(),
                "effective",
            );
            let trend = merged_pr_cost_trend(db, &scope, &range, bucket)
                .await
                .unwrap();
            close(trend.iter().map(|r| r.cost_usd).sum(), "delivery trend");
            assert_cost_components_eq(
                queries::cost_components(db, &scope, &range, bucket)
                    .await
                    .unwrap(),
                queries::cost_components_live(db, &scope, &range, bucket)
                    .await
                    .unwrap(),
                "row-grain",
            );
        }
        let projects = cost_by_project(db, &scope, &range).await.unwrap();
        close(projects.iter().map(|r| r.cost_usd).sum(), "project");
        let provider = provider_model_costs(db, "openrouter", &scope, &range)
            .await
            .unwrap();
        close(provider.iter().map(|r| r.cost_usd).sum(), "provider");
        assert_eq!(
            provider.iter().map(|r| r.billable_tokens).sum::<i64>(),
            tokens
        );
        let econ = model_role_economics(db, &scope, &range).await.unwrap();
        close(
            econ.by_model.iter().map(|r| r.cost_usd).sum(),
            "economics model",
        );
        close(
            econ.by_role.iter().map(|r| r.cost_usd).sum(),
            "economics role",
        );
        let loc = tokens_per_loc(db, &scope, &range).await.unwrap();
        close(loc.iter().map(|r| r.cost_usd).sum(), "LOC");
        let delivery = merged_pr_economics(db, &scope, &range).await.unwrap();
        close(
            delivery.by_model.iter().map(|r| r.cost_usd).sum(),
            "delivery model",
        );
        close(
            delivery.by_role.iter().map(|r| r.cost_usd).sum(),
            "delivery role",
        );
        assert_provider_eq(
            queries::provider_model_components(db, "openrouter", &scope, &range)
                .await
                .unwrap(),
            queries::provider_model_components_live(db, "openrouter", &scope, &range)
                .await
                .unwrap(),
            "row-grain",
        );
        assert_granular_eq(
            queries::economics_granular(db, &scope, &range)
                .await
                .unwrap(),
            queries::economics_granular_live(db, &scope, &range)
                .await
                .unwrap(),
            "row-grain",
        );
        assert_loc_eq(
            queries::tokens_per_loc(db, &scope, &range).await.unwrap(),
            queries::tokens_per_loc_live(db, &scope, &range)
                .await
                .unwrap(),
            "row-grain",
        );
    }
}

// --- Tier A token/cost rollup: oracle equality, idempotency, concurrency ---

/// Two UTC days used by the rollup oracle seed (day floors 86400 / 172800).
const DAY1: i64 = 100_000;
const DAY2: i64 = 180_000;

/// A workspace spanning two projects, two days, and the Claude / codex /
/// OpenRouter backends, including the two cost-population edge cases the
/// rollup must reproduce: a metered settlement event that is NOT a billable
/// token event (OpenRouter), and a (model, backend) group that has cost but
/// no billable tokens at all (the tok-side guard).
async fn oracle_db() -> LocalDb {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("rollup-oracle.db"))
        .await
        .unwrap();
    db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'default', 'P1', 'P1', '/tmp/p1', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p2', 'default', 'P2', 'P2', '/tmp/p2', 1, 1);

            -- claude (p1, sonnet, builder): two billable assistant turns spanning
            -- two days, plus a cumulative result the claude rule must skip.
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('jc', 'p1', 'merged', 'sonnet', 'builder', 'builder', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sc', 'jc', 'claude', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('rc', 'p1', 'jc', 'exited', 'sc', 1, 1);

            -- codex (p1, gpt-5, planner): two billable result turns, plus an
            -- assistant the codex rule must skip.
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('jx', 'p1', 'running', 'gpt-5', 'planner-0', 'planner-0', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sx', 'jx', 'codex', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('rx', 'p1', 'jx', 'exited', 'sx', 1, 1);

            -- openrouter (p1, sonnet, builder): a billable assistant on day 1, a
            -- settlement result carrying real cost on day 1 (same group, not a
            -- billable token event), and a cost-only settlement on day 2 (a
            -- group with cost but no billable tokens on that day).
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('jo', 'p1', 'running', 'sonnet', 'builder', 'builder', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('so', 'jo', 'openrouter', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('ro', 'p1', 'jo', 'exited', 'so', 1, 1);

            -- openrouter (p1, gemini, explore): ONLY a cost settlement event, no
            -- billable tokens. Locks the tok-side guard: this (model, backend)
            -- group must never surface in the token-driven views.
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('jg', 'p1', 'running', 'gemini', 'explore', 'explore', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sg', 'jg', 'openrouter', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('rg', 'p1', 'jg', 'exited', 'sg', 1, 1);

            -- p2 claude (opus, builder): a second project for scope filtering.
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('jp2', 'p2', 'merged', 'opus', 'builder', 'builder', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sp2', 'jp2', 'claude', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('rp2', 'p2', 'jp2', 'exited', 'sp2', 1, 1);

            -- claude (p1, claude-haiku-5-5, explore): one request at exactly the
            -- long-prompt threshold and one over it, so the long-prompt
            -- components the rollup splits out are non-zero and must match.
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('jh', 'p1', 'running', 'claude-haiku-5-5', 'explore', 'explore', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sh', 'jh', 'claude', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('rh', 'p1', 'jh', 'exited', 'sh', 1, 1);
            ",
        )
        .await
        .unwrap();

    // claude: c1 (day1) billable 160, c2 (day2) billable 240, c3 result skipped.
    ins_ev(
        &db,
        "c1",
        "rc",
        "sc",
        1,
        "assistant",
        DAY1,
        100,
        10,
        20,
        30,
        5,
        None,
    )
    .await;
    ins_ev(
        &db,
        "c2",
        "rc",
        "sc",
        2,
        "assistant",
        DAY2,
        200,
        0,
        0,
        40,
        2,
        None,
    )
    .await;
    ins_ev(
        &db,
        "c3",
        "rc",
        "sc",
        3,
        "result:success",
        DAY1,
        9999,
        9999,
        9999,
        9999,
        0,
        None,
    )
    .await;
    // codex: x1 (day1) billable 160, x2 (day2) billable 300, x3 assistant skipped.
    ins_ev(
        &db,
        "x1",
        "rx",
        "sx",
        1,
        "result:success",
        DAY1,
        100,
        50,
        0,
        10,
        0,
        None,
    )
    .await;
    ins_ev(
        &db,
        "x2",
        "rx",
        "sx",
        2,
        "result:success",
        DAY2,
        200,
        80,
        0,
        20,
        0,
        None,
    )
    .await;
    ins_ev(
        &db,
        "x3",
        "rx",
        "sx",
        3,
        "assistant",
        DAY1,
        8888,
        0,
        0,
        8888,
        0,
        None,
    )
    .await;
    // openrouter sonnet: o1 (day1) billable 2000; o2 (day1) settlement $0.42 on
    // a non-billable result; o3 (day2) cost-only $0.10 (no billable that day).
    ins_ev(
        &db,
        "o1",
        "ro",
        "so",
        1,
        "assistant",
        DAY1,
        1000,
        0,
        0,
        1000,
        0,
        None,
    )
    .await;
    ins_ev(
        &db,
        "o2",
        "ro",
        "so",
        2,
        "result:success",
        DAY1,
        0,
        0,
        0,
        0,
        0,
        Some(0.42),
    )
    .await;
    ins_ev(
        &db,
        "o3",
        "ro",
        "so",
        3,
        "result:success",
        DAY2,
        0,
        0,
        0,
        0,
        0,
        Some(0.10),
    )
    .await;
    // openrouter gemini: cost-only, no billable tokens anywhere.
    ins_ev(
        &db,
        "g1",
        "rg",
        "sg",
        1,
        "result:success",
        DAY1,
        0,
        0,
        0,
        0,
        0,
        Some(0.05),
    )
    .await;
    // p2 claude opus: billable 550 on day1.
    ins_ev(
        &db,
        "p1e",
        "rp2",
        "sp2",
        1,
        "assistant",
        DAY1,
        500,
        0,
        0,
        50,
        0,
        None,
    )
    .await;
    // p1 claude haiku 5.5: h1 (day1) a 100,000-token prompt, short; h2 (day2) a
    // 100,001-token prompt, long.
    ins_ev(
        &db,
        "h1",
        "rh",
        "sh",
        1,
        "assistant",
        DAY1,
        1_000,
        99_000,
        0,
        500,
        0,
        None,
    )
    .await;
    ins_ev(
        &db,
        "h2",
        "rh",
        "sh",
        2,
        "assistant",
        DAY2,
        1,
        90_000,
        10_000,
        500,
        0,
        None,
    )
    .await;

    db.execute_script(
        "INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
        VALUES ('ja', 'p1', 'running', 'gemini-4-neon-high', 1, 1);
        INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
        VALUES ('sa', 'ja', 'agy', 'open', 1, 1, 1);
        INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
        VALUES ('ra', 'p1', 'ja', 'exited', 'sa', 1, 1);",
    )
    .await
    .unwrap();
    ins_ev(
        &db,
        "agy-assistant",
        "ra",
        "sa",
        1,
        "assistant",
        DAY1,
        0,
        0,
        0,
        0,
        0,
        None,
    )
    .await;
    ins_ev(
        &db,
        "agy-result",
        "ra",
        "sa",
        2,
        "result:success",
        DAY1,
        100,
        200,
        0,
        30,
        0,
        None,
    )
    .await;

    // Merge requests for tokens_per_loc: jc opened day1, jo opened day2.
    db.execute_script(
            "
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                target_branch, status, opened_at, updated_at, additions, deletions)
             VALUES ('mrc', 'jc', 'p1', NULL, 'PR c', 'agent/c', 'main', 'merged', 100000, 100000, 100, 60);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                target_branch, status, opened_at, updated_at, additions, deletions)
             VALUES ('mro', 'jo', 'p1', NULL, 'PR o', 'agent/o', 'main', 'merged', 180000, 180000, 50, 50);
            ",
        )
        .await
        .unwrap();
    db
}

/// Insert one event with all token columns, a session id, and an optional
/// real `cost_usd`.
#[allow(clippy::too_many_arguments)]
async fn ins_ev(
    db: &LocalDb,
    id: &str,
    run: &str,
    sess: &str,
    seq: i64,
    etype: &str,
    ts: i64,
    input: i64,
    cread: i64,
    ccreate: i64,
    output: i64,
    thinking: i64,
    cost: Option<f64>,
) {
    let cost_sql = cost.map_or_else(|| "NULL".to_string(), |c| c.to_string());
    db.execute_script(format!(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens, cost_usd)
             VALUES ('{id}', '{run}', '{sess}', {seq}, {ts}, '{etype}', '{{}}',
                NULL, {ts}, {input}, {cread}, {ccreate}, {output}, {thinking}, {cost_sql});"
    ))
    .await
    .unwrap();
}

fn assert_cost_components_eq(
    rollup: Vec<queries::CostComponentRow>,
    live: Vec<queries::CostComponentRow>,
    ctx: &str,
) {
    let key = |r: &queries::CostComponentRow| {
        (
            r.bucket_start,
            r.model.clone().unwrap_or_default(),
            r.backend.clone(),
        )
    };
    let mut r = rollup;
    let mut l = live;
    r.sort_by_key(key);
    l.sort_by_key(key);
    assert_eq!(
        r.len(),
        l.len(),
        "cost_components len ({ctx}):\n{r:#?}\nvs\n{l:#?}"
    );
    for (a, b) in r.iter().zip(l.iter()) {
        assert_eq!(a.bucket_start, b.bucket_start, "{ctx}");
        assert_eq!(a.model, b.model, "{ctx}");
        assert_eq!(a.backend, b.backend, "{ctx}");
        assert_eq!(a.usage, b.usage, "{ctx}");
        assert_eq!(a.unmetered_usage, b.unmetered_usage, "{ctx} unmetered");
        assert_eq!(a.billable, b.billable, "{ctx}");
        assert!((a.exact_cost - b.exact_cost).abs() < 1e-9, "{ctx} cost");
        assert_eq!(a.exact_cost_count, b.exact_cost_count, "{ctx}");
    }
}

fn assert_token_components_eq(
    rollup: Vec<queries::TokenComponentRow>,
    live: Vec<queries::TokenComponentRow>,
    ctx: &str,
) {
    let mut r = rollup;
    let mut l = live;
    r.sort_by_key(|x| x.bucket_start);
    l.sort_by_key(|x| x.bucket_start);
    assert_eq!(
        r.len(),
        l.len(),
        "token_components len ({ctx}):\n{r:#?}\nvs\n{l:#?}"
    );
    for (a, b) in r.iter().zip(l.iter()) {
        assert_eq!(a.bucket_start, b.bucket_start, "{ctx}");
        assert_eq!(a.input, b.input, "{ctx}");
        assert_eq!(a.cache_read, b.cache_read, "{ctx}");
        assert_eq!(a.cache_create, b.cache_create, "{ctx}");
        assert_eq!(a.output, b.output, "{ctx}");
        assert_eq!(a.thinking, b.thinking, "{ctx}");
    }
}

fn assert_provider_eq(
    rollup: Vec<queries::ProviderModelComponentRow>,
    live: Vec<queries::ProviderModelComponentRow>,
    ctx: &str,
) {
    // One backend per call, so the model alone keys a row.
    let key = |r: &queries::ProviderModelComponentRow| r.model.clone().unwrap_or_default();
    let mut r = rollup;
    let mut l = live;
    r.sort_by_key(key);
    l.sort_by_key(key);
    assert_eq!(
        r.len(),
        l.len(),
        "provider len ({ctx}):\n{r:#?}\nvs\n{l:#?}"
    );
    for (a, b) in r.iter().zip(l.iter()) {
        assert_eq!(a.model, b.model, "{ctx}");
        assert_eq!(a.usage, b.usage, "{ctx}");
        assert_eq!(a.unmetered_usage, b.unmetered_usage, "{ctx} unmetered");
        assert_eq!(a.billable, b.billable, "{ctx}");
        assert_eq!(a.runs, b.runs, "{ctx}");
        assert!((a.exact_cost - b.exact_cost).abs() < 1e-9, "{ctx} cost");
        assert_eq!(a.exact_cost_count, b.exact_cost_count, "{ctx}");
    }
}

fn assert_granular_eq(
    rollup: Vec<queries::GranularRow>,
    live: Vec<queries::GranularRow>,
    ctx: &str,
) {
    // Rows are grouped per backend too, but carry no backend; the fixture's two
    // (sonnet, builder) groups, on claude and openrouter, differ in billable.
    let key = |r: &queries::GranularRow| {
        (
            r.model.clone().unwrap_or_default(),
            r.agent_config_id.clone().unwrap_or_default(),
            r.billable,
        )
    };
    let mut r = rollup;
    let mut l = live;
    r.sort_by_key(key);
    l.sort_by_key(key);
    assert_eq!(
        r.len(),
        l.len(),
        "granular len ({ctx}):\n{r:#?}\nvs\n{l:#?}"
    );
    for (a, b) in r.iter().zip(l.iter()) {
        assert_eq!(a.model, b.model, "{ctx}");
        assert_eq!(a.agent_config_id, b.agent_config_id, "{ctx}");
        assert_eq!(a.usage, b.usage, "{ctx}");
        assert_eq!(a.unmetered_usage, b.unmetered_usage, "{ctx} unmetered");
        assert_eq!(a.thinking, b.thinking, "{ctx}");
        assert_eq!(a.billable, b.billable, "{ctx}");
        assert_eq!(a.runs, b.runs, "{ctx}");
        assert!((a.exact_cost - b.exact_cost).abs() < 1e-9, "{ctx} cost");
        assert_eq!(a.exact_cost_count, b.exact_cost_count, "{ctx}");
    }
}

fn assert_session_eq(
    rollup: Vec<queries::SessionBucketRow>,
    live: Vec<queries::SessionBucketRow>,
    ctx: &str,
) {
    let mut r = rollup;
    let mut l = live;
    r.sort_by_key(|s| s.bucket_start);
    l.sort_by_key(|s| s.bucket_start);
    assert_eq!(r.len(), l.len(), "session len ({ctx}):\n{r:#?}\nvs\n{l:#?}");
    for (a, b) in r.iter().zip(l.iter()) {
        assert_eq!(a.bucket_start, b.bucket_start, "{ctx}");
        assert_eq!(a.session_count, b.session_count, "{ctx}");
        assert!((a.avg_tokens - b.avg_tokens).abs() < 1e-9, "{ctx} avg");
    }
}

fn assert_loc_eq(rollup: Vec<queries::LocRow>, live: Vec<queries::LocRow>, ctx: &str) {
    let mut r = rollup;
    let mut l = live;
    r.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    l.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    assert_eq!(r.len(), l.len(), "loc len ({ctx}):\n{r:#?}\nvs\n{l:#?}");
    for (a, b) in r.iter().zip(l.iter()) {
        assert_eq!(a.job_id, b.job_id, "{ctx}");
        assert_eq!(a.ts, b.ts, "{ctx}");
        assert_eq!(a.billable, b.billable, "{ctx}");
        assert_eq!(a.lines, b.lines, "{ctx}");
        assert_eq!(a.model, b.model, "{ctx}");
        assert_eq!(a.node_name, b.node_name, "{ctx}");
        assert_eq!(a.usage, b.usage, "{ctx}");
        assert_eq!(a.unmetered_usage, b.unmetered_usage, "{ctx} unmetered");
        assert!((a.exact_cost - b.exact_cost).abs() < 1e-9, "{ctx} cost");
        assert_eq!(a.exact_cost_count, b.exact_cost_count, "{ctx}");
    }
}

/// A stable snapshot of the rollup table (floats stringified for `Eq`), with
/// the long-prompt components as one `input/cache_read/cache_create/output`
/// string.
async fn dump_rollup(db: &LocalDb) -> Vec<(String, i64, i64, String, i64, String)> {
    db.query_all(
        "SELECT id, billable_tokens, token_event_count, exact_cost, exact_cost_count,
                long_input_tokens, long_cache_read_tokens, long_cache_create_tokens,
                long_output_tokens
             FROM token_rollup ORDER BY id",
        (),
        |row| {
            Ok((
                row.text(0)?,
                row.i64(1)?,
                row.i64(2)?,
                format!("{:.6}", row.opt_f64(3)?.unwrap_or(0.0)),
                row.i64(4)?,
                format!(
                    "{}/{}/{}/{}",
                    row.i64(5)?,
                    row.i64(6)?,
                    row.i64(7)?,
                    row.i64(8)?
                ),
            ))
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn rollup_matches_live_oracle() {
    let db = oracle_db().await;
    // oracle_db seeds via raw SQL (ins_ev), leaving the rollup cold so the
    // idempotency/concurrency tests below can fold it from scratch. Fold here
    // before asserting rollup == live, as the one-time backfill would.
    queries::fold_token_rollup(&db).await.unwrap();
    let scopes = [Scope::new(None), Scope::new(Some("p1".to_string()))];
    // Every range start is UTC-hour-aligned (here day-aligned), so the
    // hour-grain rollup matches the per-event live scan exactly at every
    // bucket -- including Hour, where bucket_expr on the hour-floored
    // bucket_start is the identity floor: unbounded, day-1 only, day-2 onward.
    let ranges = [
        TimeRange::new(None, None),
        TimeRange::new(Some(86_400), Some(172_800)),
        TimeRange::new(Some(172_800), None),
    ];
    let buckets = [Bucket::Hour, Bucket::Day, Bucket::Week, Bucket::Month];

    for scope in &scopes {
        for range in &ranges {
            for &bucket in &buckets {
                let ctx = format!(
                    "scope={:?} range={:?} bucket={:?}",
                    scope.project_id,
                    (range.start, range.end),
                    bucket
                );
                assert_cost_components_eq(
                    queries::cost_components(&db, scope, range, bucket)
                        .await
                        .unwrap(),
                    queries::cost_components_live(&db, scope, range, bucket)
                        .await
                        .unwrap(),
                    &ctx,
                );
                assert_session_eq(
                    queries::avg_tokens_per_session(&db, scope, range, bucket)
                        .await
                        .unwrap(),
                    queries::avg_tokens_per_session_live(&db, scope, range, bucket)
                        .await
                        .unwrap(),
                    &ctx,
                );
                assert_token_components_eq(
                    queries::token_components(&db, scope, range, bucket)
                        .await
                        .unwrap(),
                    queries::token_components_live(&db, scope, range, bucket)
                        .await
                        .unwrap(),
                    &ctx,
                );
            }
            let ctx = format!(
                "scope={:?} range={:?}",
                scope.project_id,
                (range.start, range.end)
            );
            assert_granular_eq(
                queries::economics_granular(&db, scope, range)
                    .await
                    .unwrap(),
                queries::economics_granular_live(&db, scope, range)
                    .await
                    .unwrap(),
                &ctx,
            );
            for backend in ["claude", "codex", "openrouter"] {
                assert_provider_eq(
                    queries::provider_model_components(&db, backend, scope, range)
                        .await
                        .unwrap(),
                    queries::provider_model_components_live(&db, backend, scope, range)
                        .await
                        .unwrap(),
                    &format!("{ctx} backend={backend}"),
                );
            }
            assert_loc_eq(
                queries::tokens_per_loc(&db, scope, range).await.unwrap(),
                queries::tokens_per_loc_live(&db, scope, range)
                    .await
                    .unwrap(),
                &ctx,
            );
        }
    }

    // The tok-side guard: the cost-only (gemini, openrouter) group never
    // appears in any token-driven view, even though it carries real cost.
    let costs =
        queries::cost_components(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    assert!(
        !costs.iter().any(|r| r.model.as_deref() == Some("gemini")),
        "cost-only group must be dropped from the token-driven view"
    );
    let provider = queries::provider_model_components(
        &db,
        "openrouter",
        &Scope::new(None),
        &TimeRange::default(),
    )
    .await
    .unwrap();
    assert!(
        !provider
            .iter()
            .any(|r| r.model.as_deref() == Some("gemini")),
        "cost-only group must be dropped from the provider view"
    );
}

// --- Per-event maintenance equality + sub-day (hourly) read path ---

#[derive(Clone)]
struct EventInsert {
    id: String,
    run_id: String,
    session_id: Option<String>,
    sequence: i32,
    timestamp: i32,
    event_type: String,
    data: String,
    parent_tool_use_id: Option<String>,
    created_at: i32,
    input_tokens: Option<i32>,
    cache_read_tokens: Option<i32>,
    cache_create_tokens: Option<i32>,
    output_tokens: Option<i32>,
    thinking_tokens: Option<i32>,
    turn_id: Option<String>,
    cost_usd: Option<f64>,
}

/// Exercise the same event insert and analytics maintenance transaction as the
/// production transcript seam without depending upward on cairn-core.
async fn seam_insert(db: &LocalDb, ev: EventInsert) {
    db.write(|conn| {
        let ev = ev.clone();
        Box::pin(async move {
            let reported_model = queries::reported_model_column(
                &ev.event_type,
                ev.parent_tool_use_id.as_deref(),
                &ev.data,
            );
            let stamps_account = queries::stamps_account(&ev.event_type, ev.cost_usd);
            let count = conn
                .execute(
                    &format!(
                        "INSERT INTO events(
                    id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens, turn_id, cost_usd,
                    reported_model, account_id
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, {account})",
                        account = queries::event_account_sql(2, 18)
                    ),
                    params![
                        ev.id.as_str(),
                        ev.run_id.as_str(),
                        ev.session_id.as_deref(),
                        ev.sequence,
                        ev.timestamp,
                        ev.event_type.as_str(),
                        ev.data.as_str(),
                        ev.parent_tool_use_id.as_deref(),
                        ev.created_at,
                        ev.input_tokens,
                        ev.cache_read_tokens,
                        ev.cache_create_tokens,
                        ev.output_tokens,
                        ev.thinking_tokens,
                        ev.turn_id.as_deref(),
                        ev.cost_usd,
                        reported_model.as_deref(),
                        i64::from(stamps_account)
                    ],
                )
                .await?;
            if count > 0 {
                queries::maintain_rollups_on_insert(
                    conn,
                    &ev.id,
                    &ev.run_id,
                    ev.created_at as i64,
                    &ev.event_type,
                    &ev.data,
                    ev.cost_usd,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn ev_insert(
    id: &str,
    run: &str,
    sess: &str,
    seq: i32,
    etype: &str,
    ts: i32,
    input: i32,
    cread: i32,
    ccreate: i32,
    output: i32,
    thinking: i32,
    cost: Option<f64>,
) -> EventInsert {
    EventInsert {
        id: id.to_string(),
        run_id: run.to_string(),
        session_id: Some(sess.to_string()),
        sequence: seq,
        timestamp: ts,
        event_type: etype.to_string(),
        data: "{}".to_string(),
        parent_tool_use_id: None,
        created_at: ts,
        input_tokens: Some(input),
        cache_read_tokens: Some(cread),
        cache_create_tokens: Some(ccreate),
        output_tokens: Some(output),
        thinking_tokens: Some(thinking),
        turn_id: None,
        cost_usd: cost,
    }
}

#[tokio::test]
async fn agy_results_count_once_and_legacy_zero_rows_refold() {
    let db = cost_db().await;
    seed_run(&db, "agy", "agy", "gemini-4-neon-high").await;
    seed_run(&db, "control", "claude", "sonnet").await;
    seam_insert(
        &db,
        ev_insert(
            "control",
            "run-control",
            "sess-control",
            1,
            "assistant",
            100,
            7,
            0,
            0,
            3,
            0,
            None,
        ),
    )
    .await;
    let mut assistant = ev_insert(
        "agy-a",
        "run-agy",
        "sess-agy",
        1,
        "assistant",
        100,
        0,
        0,
        0,
        0,
        0,
        None,
    );
    assistant.input_tokens = None;
    assistant.cache_read_tokens = None;
    assistant.cache_create_tokens = None;
    assistant.output_tokens = None;
    seam_insert(&db, assistant).await;
    for (seq, kind) in [(2, "result:success"), (3, "result:interrupted")] {
        seam_insert(
            &db,
            ev_insert(
                &format!("agy-{seq}"),
                "run-agy",
                "sess-agy",
                seq,
                kind,
                100,
                100,
                200,
                10,
                30,
                5,
                None,
            ),
        )
        .await;
    }
    let range = TimeRange::default();
    let scope = Scope::default();
    let rows = queries::cost_components(&db, &scope, &range, Bucket::Day)
        .await
        .unwrap();
    let agy = rows.iter().find(|r| r.backend == "agy").unwrap();
    assert_eq!(agy.billable, 680);
    assert_eq!(
        agy.usage.all,
        pricing::Components {
            input: 200,
            cache_read: 400,
            cache_create: 20,
            output: 60
        }
    );
    assert_cost_components_eq(
        rows,
        queries::cost_components_live(&db, &scope, &range, Bucket::Day)
            .await
            .unwrap(),
        "agy results",
    );
    let models = tokens_by_model_timeseries(&db, &scope, &range, Bucket::Day)
        .await
        .unwrap();
    let model = models
        .iter()
        .find(|r| r.model == "gemini-4-neon-high")
        .unwrap();
    assert_eq!(model.billable_tokens, 680);
    assert!((model.cost_usd - 0.00162).abs() < 1e-12);
    let economics = model_role_economics(&db, &scope, &range).await.unwrap();
    let model = econ(&economics.by_model, "gemini-4-neon-high");
    assert_eq!(model.billable_tokens, 680);
    assert!((model.cost_usd - 0.00162).abs() < 1e-12);
    let incremental = dump_rollup(&db).await;
    queries::fold_token_rollup(&db).await.unwrap();
    assert_eq!(dump_rollup(&db).await, incremental);

    // Simulate a completed old fold that selected only the empty assistant.
    db.execute_script(
        "UPDATE token_rollup SET input_tokens = 0, cache_read_tokens = 0,
        cache_create_tokens = 0, output_tokens = 0, thinking_tokens = 0,
        billable_tokens = 0, token_event_count = 1 WHERE backend = 'agy';
        UPDATE analytics_rollup_backfill_state SET backfilled_at = 1 WHERE id = 1;",
    )
    .await
    .unwrap();
    assert_eq!(queries::fold_token_rollup(&db).await.unwrap().folded, 0);
    db.execute_script(
        cairn_db::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "agy_token_rollup_results")
            .unwrap()
            .sql(),
    )
    .await
    .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM token_rollup_runs WHERE run_id = 'run-control'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM token_rollup_runs WHERE run_id = 'run-agy'"
        )
        .await,
        0
    );
    db.execute_script(
        cairn_db::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "reopen_agy_token_backfill")
            .unwrap()
            .sql(),
    )
    .await
    .unwrap();
    run_historical_backfill(&db).await.unwrap();
    assert_eq!(dump_rollup(&db).await, incremental);
}

#[tokio::test]
async fn per_event_rollup_matches_refold() {
    // Seed only dimension rows, then insert events through the real insert
    // seam so the per-event maintenance (not the fold) populates the rollup.
    let db = cost_db().await;
    seed_run(&db, "a", "claude", "claude-sonnet-4-5").await;
    seed_run(&db, "b", "codex", "gpt-5").await;
    seed_run(&db, "c", "openrouter", "sonnet").await;
    seed_run(&db, "d", "claude", "haiku").await;

    let events = [
        ev_insert(
            "a1",
            "run-a",
            "sess-a",
            1,
            "assistant",
            100,
            10,
            20,
            30,
            40,
            5,
            None,
        ),
        // claude skips a cumulative result event.
        ev_insert(
            "a2",
            "run-a",
            "sess-a",
            2,
            "result:success",
            110,
            9,
            9,
            9,
            9,
            0,
            None,
        ),
        // codex bills its result event.
        ev_insert(
            "b1",
            "run-b",
            "sess-b",
            1,
            "result:success",
            100,
            100,
            50,
            0,
            10,
            0,
            None,
        ),
        // codex skips assistant.
        ev_insert(
            "b2",
            "run-b",
            "sess-b",
            2,
            "assistant",
            110,
            8,
            0,
            0,
            8,
            0,
            None,
        ),
        ev_insert(
            "c1",
            "run-c",
            "sess-c",
            1,
            "assistant",
            100,
            1000,
            0,
            0,
            1000,
            0,
            None,
        ),
        // a metered settlement event: real cost but not a billable token event.
        ev_insert(
            "c2",
            "run-c",
            "sess-c",
            2,
            "result:success",
            150,
            0,
            0,
            0,
            0,
            0,
            Some(0.42),
        ),
        // A long-prompt request and a short one in the same hour row: the
        // per-event increments must split them exactly as the fold does.
        ev_insert(
            "d1",
            "run-d",
            "sess-d",
            1,
            "assistant",
            100,
            5,
            150_000,
            0,
            20,
            0,
            None,
        ),
        ev_insert(
            "d2",
            "run-d",
            "sess-d",
            2,
            "assistant",
            120,
            50,
            1_000,
            0,
            20,
            0,
            None,
        ),
    ];
    for ev in events {
        seam_insert(&db, ev).await;
    }

    let incremental = dump_rollup(&db).await;
    assert!(
        !incremental.is_empty(),
        "per-event maintenance populated the rollup"
    );

    // A full re-fold (delete + reinsert per run) must reproduce identical
    // rows: summing the per-event increments equals the batch fold.
    queries::fold_token_rollup(&db).await.unwrap();
    assert_eq!(
        incremental,
        dump_rollup(&db).await,
        "per-event rollup must equal a full re-fold"
    );
}

#[tokio::test]
async fn tokens_by_model_stacks_to_the_bucket_billable_total() {
    let db = oracle_db().await;
    queries::fold_token_rollup(&db).await.unwrap();
    let points =
        tokens_by_model_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    let blended = cost_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();

    // Every bucket's model stack sums to that bucket's blended billable total,
    // so the main chart's column heights are the same number the stat card is.
    for bucket in &blended {
        let stacked: i64 = points
            .iter()
            .filter(|p| p.bucket_start == bucket.bucket_start)
            .map(|p| p.billable_tokens)
            .sum();
        assert_eq!(
            stacked, bucket.billable_tokens,
            "bucket {} stack must equal the blended billable total",
            bucket.bucket_start
        );
    }

    // The seeded event timestamps floor onto these day buckets.
    let day1 = (DAY1 / 86_400) * 86_400;
    let day2 = (DAY2 / 86_400) * 86_400;
    let at = |bucket_start: i64, model: &str| -> i64 {
        points
            .iter()
            .filter(|p| p.bucket_start == bucket_start && p.model == model)
            .map(|p| p.billable_tokens)
            .sum()
    };
    // `sonnet` runs on both claude (160) and openrouter (2000) on day 1; the
    // fold is by model alias alone, so the two backends land in one column.
    assert_eq!(at(day1, "sonnet"), 2160);
    assert_eq!(at(day1, "gpt-5"), 160);
    assert_eq!(at(day1, "opus"), 550);
    assert_eq!(at(day2, "sonnet"), 240);
    assert_eq!(at(day2, "gpt-5"), 300);
    // `gemini` only ever carried a cost settlement, never a billable token, so
    // it must not appear as a zero-height stratum.
    assert!(
        !points.iter().any(|p| p.model == "gemini"),
        "a cost-only model must not surface in the token-volume view"
    );
    // Sorted by bucket, then model, for stable client-side series assembly.
    assert!(points
        .windows(2)
        .all(|w| (w[0].bucket_start, &w[0].model) <= (w[1].bucket_start, &w[1].model)));
}

#[tokio::test]
async fn tokens_by_model_honors_project_scope() {
    let db = oracle_db().await;
    queries::fold_token_rollup(&db).await.unwrap();
    let p2 = tokens_by_model_timeseries(
        &db,
        &Scope::new(Some("p2".to_string())),
        &TimeRange::default(),
        Bucket::Day,
    )
    .await
    .unwrap();
    // p2 runs only `opus`; p1's sonnet/gpt-5 usage must be filtered out.
    assert!(p2.iter().all(|p| p.model == "opus"), "scoped models {p2:?}");
    assert_eq!(p2.iter().map(|p| p.billable_tokens).sum::<i64>(), 550);
}

#[tokio::test]
async fn tool_error_rate_is_errors_over_total_per_bucket() {
    let db = fixture_db().await;
    // One assistant event with two tool uses, plus a tool_result marking one
    // as an error: total 2, errors 1 in the day-1 bucket.
    db.execute_script(
            "
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-tools', 'proj', 'job-claude', 'exited', 'sess-claude', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('ev-a', 'run-tools', 'sess-claude', 1, 1, 'assistant',
                '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"tu1\",\"name\":\"mcp__cairn__read\",\"input\":{\"paths\":[\"file:src/lib.rs\"]}},{\"id\":\"tu2\",\"name\":\"run\",\"input\":{\"commands\":[{\"command\":\"cargo test\"}]}}]}',
                NULL, 90000);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
             VALUES ('ev-r', 'run-tools', 'sess-claude', 2, 2, 'tool_result',
                '{\"eventType\":\"tool_result\",\"toolUseId\":\"tu1\",\"toolName\":\"read\",\"toolResult\":\"boom\",\"isError\":true}',
                NULL, 90001);
            ",
        )
        .await
        .unwrap();
    backfill_tool_invocations(&db).await.unwrap();
    let rows = tool_error_rate(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].bucket_start, 86400);
    assert_eq!(rows[0].total, 2);
    assert_eq!(rows[0].errors, 1);
    assert!((rows[0].error_rate - 0.5).abs() < 1e-9);
}

#[tokio::test]
async fn usage_heatmap_applies_tz_offset_to_local_day() {
    let db = cost_db().await;
    seed_run(&db, "h", "claude", "claude-sonnet-4-5").await;
    // 1970-01-04 (Sunday) 01:00:00 UTC = epoch 262800 (a whole-hour floor).
    // A claude assistant turn there: billable = input + output = 10 + 5 = 15.
    add_event(&db, "h1", "h", "assistant", 262800, 10, 5, None).await;
    // UTC: Sunday (dow 0) at 01:00 (hour 1), summing billable tokens.
    let utc = usage_heatmap(&db, &Scope::default(), &TimeRange::default(), 0)
        .await
        .unwrap();
    assert_eq!(utc.len(), 1);
    assert_eq!(utc[0].day_of_week, 0);
    assert_eq!(utc[0].hour, 1);
    assert_eq!(utc[0].tokens, 15);
    // UTC-2 shifts it back across the day boundary to Saturday (dow 6) at 23:00.
    let local = usage_heatmap(&db, &Scope::default(), &TimeRange::default(), -120)
        .await
        .unwrap();
    assert_eq!(local.len(), 1);
    assert_eq!(local[0].day_of_week, 6);
    assert_eq!(local[0].hour, 23);
    assert_eq!(local[0].tokens, 15);
}

#[tokio::test]
async fn usage_heatmap_sums_billable_tokens_per_cell() {
    let db = cost_db().await;
    seed_run(&db, "h", "claude", "claude-sonnet-4-5").await;
    // Two assistant turns in the same UTC hour (Sunday 01:00): 15 + 25 = 40.
    add_event(&db, "h1", "h", "assistant", 262800, 10, 5, None).await;
    add_event(&db, "h2", "h", "assistant", 262800 + 120, 20, 5, None).await;
    // A turn one hour later (Sunday 02:00): a separate cell of 30.
    add_event(&db, "h3", "h", "assistant", 262800 + 3600, 25, 5, None).await;
    // A cost-only settlement in the first hour contributes no billable tokens.
    add_event(
        &db,
        "h4",
        "h",
        "result:success",
        262800 + 200,
        0,
        0,
        Some(0.1),
    )
    .await;

    let cells = usage_heatmap(&db, &Scope::default(), &TimeRange::default(), 0)
        .await
        .unwrap();
    let sun_1 = cells
        .iter()
        .find(|c| c.day_of_week == 0 && c.hour == 1)
        .expect("sunday 01:00");
    let sun_2 = cells
        .iter()
        .find(|c| c.day_of_week == 0 && c.hour == 2)
        .expect("sunday 02:00");
    assert_eq!(sun_1.tokens, 40); // 15 + 25
    assert_eq!(sun_2.tokens, 30);
    // The cost-only settlement produces no zero-token cell.
    assert!(!cells.iter().any(|c| c.tokens == 0));
}

#[tokio::test]
async fn token_composition_sums_components_per_bucket() {
    let db = fixture_db().await;
    let rows =
        token_composition_timeseries(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    assert_eq!(rows.len(), 1, "single day bucket");
    let r = &rows[0];
    assert_eq!(r.bucket_start, 86400);
    // Claude c1 (10/100/20/5/3) + c2 (12/0/0/8/1); codex x1 (100/50/0/10/0)
    // + x2 (200/80/0/20/0). Columns are input/cache_read/cache_create/output/
    // thinking. Every backend stores and bills disjoint components.
    assert_eq!(r.input, 322); // 10 + 12 + 100 + 200
    assert_eq!(r.cache_read, 230); // 100 + 50 + 80
    assert_eq!(r.cache_create, 20); // 20 only
    assert_eq!(r.output, 43); // 5 + 8 + 10 + 20
    assert_eq!(r.thinking, 4); // 3 + 1
}

#[test]
fn bucket_parses_hour() {
    assert_eq!(Bucket::parse(Some("hour")), Bucket::Hour);
    assert_eq!(Bucket::parse(Some("week")), Bucket::Week);
}

// --- Model keys: one key per model, attributed when the job names none ---

/// Seed a job/session/run triple keyed by `suffix` with an explicit (possibly
/// NULL) model and stored selection, as SQL literals.
async fn seed_job(db: &LocalDb, suffix: &str, model_sql: &str, selection_sql: &str) {
    db.execute_script(format!(
        "INSERT INTO jobs(id, project_id, status, model, selection, node_name, agent_config_id,
                          created_at, updated_at)
          VALUES ('job-{suffix}', 'proj', 'running', {model_sql}, {selection_sql}, 'thread',
                  'thread', 1, 1);
         INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
          VALUES ('sess-{suffix}', 'job-{suffix}', 'claude', 'open', 1, 1, 1);
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
          VALUES ('run-{suffix}', 'proj', 'job-{suffix}', 'exited', 'sess-{suffix}', 1, 1);"
    ))
    .await
    .unwrap();
}

/// An assistant event on `run-{suffix}` carrying `data` and `tokens` of input.
fn assistant(id: &str, suffix: &str, seq: i32, ts: i32, tokens: i32, data: &str) -> EventInsert {
    let mut ev = ev_insert(
        id,
        &format!("run-{suffix}"),
        &format!("sess-{suffix}"),
        seq,
        "assistant",
        ts,
        tokens,
        0,
        0,
        0,
        0,
        None,
    );
    ev.data = data.to_string();
    ev
}

fn claude_message(model: &str) -> String {
    format!(r#"{{"eventType":"assistant","raw":{{"message":{{"model":"{model}"}}}}}}"#)
}

/// `(model, billable_tokens)` per model as the readers group the rollup: each
/// stored key through [`queries::model_read_key`].
async fn rollup_models(db: &LocalDb) -> Vec<(Option<String>, i64)> {
    db.query_all(
        format!(
            "SELECT {key}, SUM(billable_tokens) FROM token_rollup GROUP BY {key} ORDER BY 1",
            key = queries::model_read_key("model")
        ),
        (),
        |row| Ok((row.opt_text(0)?, row.i64(1)?)),
    )
    .await
    .unwrap()
}

/// Re-derive every run from `events`, as a reopened historical backfill does.
async fn refold(db: &LocalDb) {
    db.execute("DELETE FROM token_rollup_runs", ())
        .await
        .unwrap();
    queries::fold_token_rollup(db).await.unwrap();
}

/// One session whose model is named three ways over its life (the concrete id
/// the CLI reported while the job had no model, then `Opus` from a model edit,
/// then `opus`), beside another job on `opus[1m]`, is one Opus series: the
/// rollup keys all four under the catalog id, through the insert seam and
/// after a full re-fold alike.
#[tokio::test]
async fn split_model_labels_roll_up_under_one_key() {
    let db = cost_db().await;
    seed_job(&db, "s", "NULL", "NULL").await;
    seed_job(&db, "t", "'opus[1m]'", "NULL").await;

    seam_insert(
        &db,
        assistant("s1", "s", 1, 100, 10, &claude_message("claude-opus-5-5")),
    )
    .await;
    db.execute("UPDATE jobs SET model = 'Opus' WHERE id = 'job-s'", ())
        .await
        .unwrap();
    seam_insert(&db, assistant("s2", "s", 2, 110, 20, "{}")).await;
    db.execute("UPDATE jobs SET model = 'opus' WHERE id = 'job-s'", ())
        .await
        .unwrap();
    seam_insert(&db, assistant("s3", "s", 3, 120, 40, "{}")).await;
    seam_insert(&db, assistant("t1", "t", 1, 100, 80, "{}")).await;

    let expected = vec![(Some("opus".to_string()), 150)];
    assert_eq!(
        rollup_models(&db).await,
        expected,
        "through the insert seam"
    );
    let incremental = dump_rollup(&db).await;
    refold(&db).await;
    assert_eq!(rollup_models(&db).await, expected, "after a re-fold");
    assert_eq!(incremental, dump_rollup(&db).await);

    let points =
        tokens_by_model_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    assert!(points.iter().all(|p| p.model == "opus"), "{points:?}");
    assert_eq!(points.iter().map(|p| p.billable_tokens).sum::<i64>(), 150);
}

/// A launch that named the `fable` alias keeps the generation each event
/// reported, whatever `fable` means now. With the alias on 5.2, events that
/// reported 5.1 store, read and price as 5.1; an event with no report prices
/// as the alias's current generation; and the current generation's own id
/// reads as `fable` beside it, so the legend has one entry per generation.
#[tokio::test]
async fn alias_launches_price_by_the_generation_the_provider_reported() {
    let (_, current) = pricing::ALIAS_GENERATIONS
        .iter()
        .find(|(alias, _)| *alias == "fable")
        .unwrap();
    let db = cost_db().await;
    seed_job(&db, "f", "'fable'", "NULL").await;
    let data = claude_message("claude-fable-5-1");
    seam_insert(&db, assistant("f1", "f", 1, 100, 1_000, &data)).await;
    seam_insert(
        &db,
        assistant("f2", "f", 2, 110, 2_000, &claude_message(current)),
    )
    .await;
    seam_insert(&db, assistant("f3", "f", 3, 120, 4_000, "{}")).await;

    // The stored key names no current generation, so an alias move leaves it true.
    let stored = db
        .query_all("SELECT model FROM token_rollup ORDER BY model", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert_eq!(stored, ["claude-fable-5-1", current, "fable"]);
    assert_eq!(
        rollup_models(&db).await,
        vec![
            (Some("claude-fable-5-1".to_string()), 1_000),
            (Some("fable".to_string()), 6_000),
        ]
    );

    let points =
        tokens_by_model_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    let legend: Vec<(&str, i64)> = points
        .iter()
        .map(|p| (p.model.as_str(), p.billable_tokens))
        .collect();
    assert_eq!(legend, [("claude-fable-5-1", 1_000), ("fable", 6_000)]);

    let price = |model: &str, input: i64| {
        let usage = pricing::TieredUsage {
            all: pricing::Components {
                input,
                ..Default::default()
            },
            ..Default::default()
        };
        pricing::cost_usd("claude", Some(model), &usage)
    };
    let expected = price("claude-fable-5-1", 1_000) + price("fable", 6_000);
    let total: f64 = cost_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap()
        .iter()
        .map(|p| p.cost_usd)
        .sum();
    assert!((total - expected).abs() < 1e-12, "{total} vs {expected}");
}

/// `(account_id, billable_tokens)` per rollup account.
async fn rollup_accounts(db: &LocalDb) -> Vec<(Option<String>, i64)> {
    db.query_all(
        "SELECT account_id, SUM(billable_tokens) FROM token_rollup
         GROUP BY account_id ORDER BY account_id",
        (),
        |row| Ok((row.opt_text(0)?, row.i64(1)?)),
    )
    .await
    .unwrap()
}

/// Events with no account (stored before the column existed, or on a run that
/// recorded none) keep the rollup id they always had and stay unattributed
/// through a re-fold.
#[tokio::test]
async fn unattributed_events_keep_their_rollup_id() {
    let db = cost_db().await;
    seed_job(&db, "leg", "'sonnet'", "NULL").await;
    seam_insert(&db, assistant("l1", "leg", 1, 100, 7, "{}")).await;
    assert_eq!(rollup_accounts(&db).await, vec![(None, 7)]);
    refold(&db).await;
    assert_eq!(rollup_accounts(&db).await, vec![(None, 7)]);
}

// --- Spend by thread ---

/// An hour boundary (2023-11-14 22:00 UTC) the spend fixture's events sit
/// after, two hours before a day boundary.
const SPEND_T: i64 = 1_699_999_200;

/// Seed a job/session/run triple with explicit placement. An empty `project`
/// leaves the job off the run (a job-less run in `proj`).
#[allow(clippy::too_many_arguments)]
async fn seed_placed_run(
    db: &LocalDb,
    suffix: &str,
    project: &str,
    model: &str,
    issue: Option<&str>,
    thread: Option<&str>,
    parent_job: Option<&str>,
) {
    let sql = |v: Option<&str>| v.map_or_else(|| "NULL".to_string(), |v| format!("'{v}'"));
    db.execute_script(format!(
        "INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id,
                          issue_id, thread_id, parent_job_id, created_at, updated_at)
          VALUES ('job-{suffix}', '{project}', 'running', '{model}', 'builder', 'builder',
                  {issue}, {thread}, {parent}, 1, 1);
         INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
          VALUES ('sess-{suffix}', 'job-{suffix}', 'claude', 'open', 1, 1, 1);
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
          VALUES ('run-{suffix}', '{project}', 'job-{suffix}', 'exited', 'sess-{suffix}', 1, 1);",
        issue = sql(issue),
        thread = sql(thread),
        parent = sql(parent_job),
    ))
    .await
    .unwrap();
}

/// Two projects; thread `models` (PRJ) with child #1, grandchild #2 under #1,
/// a stale sub-agent task under #2's builder, and the thread's own session;
/// thread `general` (TWO) with child #1; unparented PRJ#3; a one-shot job; a
/// workflow job; and a job-less run. The hour at `SPEND_T` holds a sonnet group
/// mixing an unmetered job (#1), a metered one-shot ($0.05), and a cost-only
/// settlement on #3 ($0.07) with no billable tokens of its own.
async fn spend_db() -> LocalDb {
    let db = cost_db().await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES ('proj2', 'default', 'Two', 'TWO', '/tmp/two', 1, 1);
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
          VALUES ('t-models', 'proj', 'models', 1, 1);
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
          VALUES ('t-general', 'proj2', 'general', 1, 1);
         INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, parent_thread_id)
          VALUES ('i1', 'proj', 1, 'Child', 'active', 1, 1, 't-models');
         INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, parent_issue_id)
          VALUES ('i2', 'proj', 2, 'Grandchild', 'active', 1, 1, 'i1');
         INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
          VALUES ('u3', 'proj', 3, 'Loose', 'active', 1, 1);
         INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, parent_thread_id)
          VALUES ('g1', 'proj2', 1, 'Other project', 'active', 1, 1, 't-general');",
    )
    .await
    .unwrap();
    seed_placed_run(&db, "thread", "proj", "opus", None, Some("t-models"), None).await;
    seed_placed_run(&db, "child", "proj", "sonnet", Some("i1"), None, None).await;
    seed_placed_run(&db, "grand", "proj", "sonnet", Some("i2"), None, None).await;
    seed_placed_run(&db, "task", "proj", "sonnet", None, None, Some("job-grand")).await;
    seed_placed_run(&db, "loose", "proj", "sonnet", Some("u3"), None, None).await;
    seed_placed_run(&db, "oneshot", "proj", "sonnet", None, None, None).await;
    seed_placed_run(&db, "wf", "proj", "haiku", None, None, None).await;
    seed_placed_run(&db, "two", "proj2", "haiku", Some("g1"), None, None).await;
    db.execute_script(
        "INSERT INTO workflow_run(run_id, job_id, workflow_id, script_path, args_json,
                                  output_name, created_at)
          VALUES ('wf-run', 'job-wf', 'wf', 'main.ts', '{}', 'out', 1);
         INSERT INTO sessions(id, job_id, chat_id, backend, status, sequence, created_at, updated_at)
          VALUES ('sess-nojob', NULL, 'chat-nojob', 'claude', 'open', 1, 1, 1);
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
          VALUES ('run-nojob', 'proj', NULL, 'exited', 'sess-nojob', 1, 1);",
    )
    .await
    .unwrap();

    let t = SPEND_T;
    // Hour 0: the mixed sonnet group, plus opus on the thread session.
    add_event(
        &db,
        "s-child",
        "child",
        "assistant",
        t + 10,
        40_000,
        2_000,
        None,
    )
    .await;
    add_event(
        &db,
        "s-one",
        "oneshot",
        "assistant",
        t + 20,
        1_000,
        100,
        Some(0.05),
    )
    .await;
    add_event(
        &db,
        "s-loose",
        "loose",
        "result:success",
        t + 30,
        0,
        0,
        Some(0.07),
    )
    .await;
    add_event(
        &db,
        "s-thread",
        "thread",
        "assistant",
        t + 40,
        30_000,
        1_500,
        None,
    )
    .await;
    // Hour 1: unmetered sonnet across grandchild and its stale task; haiku on
    // the other project, the workflow, and the job-less run.
    add_event(
        &db,
        "s-grand",
        "grand",
        "assistant",
        t + 3_610,
        20_000,
        900,
        None,
    )
    .await;
    add_event(
        &db,
        "s-task",
        "task",
        "assistant",
        t + 3_620,
        10_000,
        400,
        None,
    )
    .await;
    add_event(
        &db,
        "s-two",
        "two",
        "assistant",
        t + 3_630,
        5_000,
        300,
        None,
    )
    .await;
    add_event(&db, "s-wf", "wf", "assistant", t + 3_640, 7_000, 200, None).await;
    add_event(
        &db,
        "s-nojob",
        "nojob",
        "assistant",
        t + 3_650,
        3_000,
        50,
        None,
    )
    .await;
    // Next UTC day: more thread-session spend, so day buckets differ.
    add_event(
        &db,
        "s-thread2",
        "thread",
        "assistant",
        t + 7_300,
        8_000,
        600,
        None,
    )
    .await;
    db
}

fn assert_children_partition(node: &SpendNode) {
    if node.children.is_empty() {
        return;
    }
    let cost: f64 = node.children.iter().map(|c| c.cost_usd).sum();
    let tokens: i64 = node.children.iter().map(|c| c.billable_tokens).sum();
    assert!(
        (cost - node.cost_usd).abs() < 1e-9,
        "{} costs {} but its children sum to {cost}",
        node.id,
        node.cost_usd
    );
    assert_eq!(tokens, node.billable_tokens, "{} tokens", node.id);
    node.children.iter().for_each(assert_children_partition);
}

fn spend_child<'a>(node: &'a SpendNode, id: &str) -> &'a SpendNode {
    node.children
        .iter()
        .find(|c| c.id == id)
        .unwrap_or_else(|| panic!("{} has no child {id}: {:#?}", node.id, node.children))
}

#[tokio::test]
async fn spend_by_thread_roots_sum_to_the_cost_card() {
    let db = spend_db().await;
    let scopes = [Scope::new(None), Scope::new(Some("proj".into()))];
    let ranges = [
        TimeRange::default(),
        TimeRange::new(Some(SPEND_T + 3_600), Some(SPEND_T + 7_200)),
    ];
    for bucket in [Bucket::Hour, Bucket::Day, Bucket::Week] {
        for scope in &scopes {
            for range in &ranges {
                let spend = spend_by_thread(&db, scope, range, bucket).await.unwrap();
                let card = cost_timeseries(&db, scope, range, bucket).await.unwrap();
                let card_cost: f64 = card.iter().map(|p| p.cost_usd).sum();
                let card_tokens: i64 = card.iter().map(|p| p.billable_tokens).sum();
                let root_cost: f64 = spend.roots.iter().map(|r| r.cost_usd).sum();
                let root_tokens: i64 = spend.roots.iter().map(|r| r.billable_tokens).sum();
                let ctx = format!("{bucket:?} {scope:?} {range:?}");
                assert!(card_cost > 0.0, "{ctx}: the fixture prices to something");
                assert!(
                    (root_cost - card_cost).abs() < 1e-9,
                    "{ctx}: roots {root_cost} vs card {card_cost}"
                );
                assert!((spend.total_cost_usd - root_cost).abs() < 1e-12, "{ctx}");
                assert_eq!(root_tokens, card_tokens, "{ctx}");
                assert_eq!(spend.billable_tokens, card_tokens, "{ctx}");
                spend.roots.iter().for_each(assert_children_partition);
            }
        }
    }
}

#[tokio::test]
async fn spend_by_thread_nests_issues_under_their_threads() {
    let db = spend_db().await;
    let spend = spend_by_thread(&db, &Scope::new(None), &TimeRange::default(), Bucket::Hour)
        .await
        .unwrap();
    let root = |id: &str| {
        spend
            .roots
            .iter()
            .find(|r| r.id == id)
            .unwrap_or_else(|| panic!("no root {id}: {:#?}", spend.roots))
    };

    let models = root("cairn://p/PRJ/models");
    assert_eq!(models.kind, SpendNodeKind::Thread);

    // The thread's own session is split out beside its child issue.
    let own = spend_child(models, "cairn://p/PRJ/models#own");
    assert_eq!(own.kind, SpendNodeKind::Own);
    assert_eq!(own.models[0].model, "opus");
    let child = spend_child(models, "cairn://p/PRJ/1");
    assert_eq!(child.number, Some(1));
    // #1 is unmetered, so its own list price survives the neighboring
    // one-shot's exact cost in the same hour.
    let child_own = spend_child(child, "cairn://p/PRJ/1#own");
    let usage = pricing::TieredUsage {
        all: pricing::Components {
            input: 40_000,
            output: 2_000,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(
        (child_own.cost_usd - pricing::cost_usd("claude", Some("sonnet"), &usage)).abs() < 1e-12
    );
    assert_eq!(child_own.billable_tokens, 42_000);
    // The grandchild carries its builder plus the stale task that walked
    // parent_job_id up to it.
    let grand = spend_child(child, "cairn://p/PRJ/2");
    assert!(grand.children.is_empty());
    assert_eq!(grand.billable_tokens, 20_900 + 10_400);

    // The cost-only settlement on an unparented issue survives.
    let loose = spend_child(root("unparented"), "cairn://p/PRJ/3");
    assert!((loose.cost_usd - 0.07).abs() < 1e-12);
    assert_eq!(loose.billable_tokens, 0);

    let other = root("other");
    assert!((spend_child(other, "other/unplaced").cost_usd - 0.05).abs() < 1e-12);
    assert!(spend_child(other, "other/workflow").billable_tokens > 0);
    assert!(spend_child(other, "other/no-job").billable_tokens > 0);

    // A project scope drops the other project's thread and its key prefix.
    let scoped = spend_by_thread(
        &db,
        &Scope::new(Some("proj".into())),
        &TimeRange::default(),
        Bucket::Hour,
    )
    .await
    .unwrap();
    let labels: Vec<&str> = scoped.roots.iter().map(|r| r.label.as_str()).collect();
    assert!(labels.contains(&"models"), "{labels:?}");
    assert!(!labels.iter().any(|l| l.contains("general")), "{labels:?}");
}

#[test]
fn window_scope_mirrors_the_page_range_selector() {
    let now = SPEND_T + 1_234;
    let (range, bucket) = Window::H24.scope_at(now);
    assert_eq!(bucket, Bucket::Hour);
    assert_eq!(range.start, Some(SPEND_T - 86_400));
    assert_eq!(range.end, None);
    let (range, bucket) = Window::D7.scope_at(now);
    assert_eq!(bucket, Bucket::Day);
    assert_eq!(range.start.unwrap() % 86_400, 0);
    assert_eq!(Window::All.scope_at(now).0.start, None);
    assert_eq!(Window::parse("1y"), None);
}

#[tokio::test]
async fn fold_token_rollup_concurrent_matches_single() {
    // A single fold defines the expected rollup contents.
    let single = oracle_db().await;
    queries::fold_token_rollup(&single).await.unwrap();
    let baseline = dump_rollup(&single).await;

    // Several folds racing on a cold rollup (as an analytics page's parallel
    // queries do) must converge on exactly the same rows -- no double
    // delete-then-reinsert, no PK conflict, no partial state.
    let concurrent = oracle_db().await;
    let (a, b, c, d) = tokio::join!(
        queries::fold_token_rollup(&concurrent),
        queries::fold_token_rollup(&concurrent),
        queries::fold_token_rollup(&concurrent),
        queries::fold_token_rollup(&concurrent),
    );
    a.unwrap();
    b.unwrap();
    c.unwrap();
    d.unwrap();
    assert_eq!(dump_rollup(&concurrent).await, baseline);
}

/// Every Claude alias folds its own spellings (upper case, its priced
/// generation's concrete id, that id date-stamped) and nothing else: an older
/// generation is another model at another price and keys under its own id.
#[tokio::test]
async fn every_claude_alias_keys_its_own_spellings_and_only_its_generation() {
    let db = cost_db().await;
    let mut expected: Vec<(Option<String>, i64)> = Vec::new();
    for (i, (alias, concrete)) in pricing::ALIAS_GENERATIONS.iter().enumerate() {
        let upper = alias.to_uppercase();
        seed_job(&db, &format!("{i}"), &format!("'{upper}'"), "NULL").await;
        seed_job(&db, &format!("{i}c"), "NULL", "NULL").await;
        seed_job(&db, &format!("{i}d"), "NULL", "NULL").await;
        seed_job(&db, &format!("{i}o"), "NULL", "NULL").await;
        let older = format!("claude-{alias}-1-0");
        for (id, suffix, data) in [
            (format!("u{i}"), format!("{i}"), "{}".to_string()),
            (format!("c{i}"), format!("{i}c"), claude_message(concrete)),
            (
                format!("d{i}"),
                format!("{i}d"),
                claude_message(&format!("{concrete}-20990101")),
            ),
            (format!("o{i}"), format!("{i}o"), claude_message(&older)),
        ] {
            seam_insert(&db, assistant(&id, &suffix, 1, 100, 1, &data)).await;
        }
        expected.push((Some(alias.to_string()), 3));
        expected.push((Some(older), 1));
    }
    expected.sort();
    assert_eq!(rollup_models(&db).await, expected);
}

#[tokio::test]
async fn cost_by_backend_sums_to_blended_total() {
    let db = oracle_db().await;
    queries::fold_token_rollup(&db).await.unwrap();
    let split =
        cost_by_backend_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
            .await
            .unwrap();
    let blended = cost_timeseries(&db, &Scope::new(None), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();
    let split_total: f64 = split.iter().map(|p| p.cost_usd).sum();
    let blended_total: f64 = blended.iter().map(|p| p.cost_usd).sum();
    assert!(
        (split_total - blended_total).abs() < 1e-9,
        "provider split {split_total} must sum to blended {blended_total}"
    );
    // OpenRouter settled $0.42 on a day-1 billable group; the $0.10 day-2
    // settlement has no billable token that day, so the token-side guard drops
    // it from this (and the blended) view. The metered $0.42 must still beat
    // the ~$0 price-table estimate.
    let or: f64 = split
        .iter()
        .filter(|p| p.backend == "openrouter")
        .map(|p| p.cost_usd)
        .sum();
    assert!((or - 0.42).abs() < 1e-9, "openrouter metered cost {or}");
}

#[tokio::test]
async fn cost_by_project_folds_prefers_exact_and_joins_names() {
    let db = oracle_db().await;
    queries::fold_token_rollup(&db).await.unwrap();
    let rows = cost_by_project(&db, &Scope::new(None), &TimeRange::default())
        .await
        .unwrap();
    let p1 = rows.iter().find(|r| r.project_id == "p1").expect("p1");
    let p2 = rows.iter().find(|r| r.project_id == "p2").expect("p2");
    assert_eq!(p1.project_name, "P1");
    assert_eq!(p2.project_name, "P2");
    // Sorted by cost descending.
    assert!(rows.windows(2).all(|w| w[0].cost_usd >= w[1].cost_usd));
}

/// `runs` claude runs (`run-cold{i}`), each with `per_run` billable assistant
/// events in separate hours, stored by raw SQL so the rollup stays cold until a
/// fold, as history from before the per-event seam is.
async fn seed_cold_runs(db: &LocalDb, runs: usize, per_run: usize) {
    for i in 0..runs {
        seed_run(db, &format!("cold{i}"), "claude", "claude-sonnet-4-5").await;
        let values: Vec<String> = (0..per_run)
            .map(|k| {
                let ts = 3600 * k + i;
                format!(
                    "('cold{i}-{k}', 'run-cold{i}', 'sess-cold{i}', {k}, {ts}, 'assistant', '{{}}',
                      NULL, {ts}, {input}, 1, 2, 3, 0)",
                    input = 10 + k
                )
            })
            .collect();
        db.execute_script(format!(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                 parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                 cache_create_tokens, output_tokens, thinking_tokens)
             VALUES {};",
            values.join(", ")
        ))
        .await
        .unwrap();
    }
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

/// The historical fold commits in chunks while live events land through the
/// insert seam, both on a run the fold never saw and on runs it is folding.
/// The fold completes, and the rollup it leaves equals the event scan and a
/// from-scratch re-fold of the same events.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fold_under_live_inserts_matches_event_scan_oracle() {
    let db = std::sync::Arc::new(cost_db().await);
    seed_cold_runs(&db, 3 * queries::FOLD_CHUNK_RUNS, 3).await;
    seed_run(&db, "live", "claude", "claude-sonnet-4-5").await;

    let fold = tokio::spawn({
        let db = db.clone();
        async move { queries::fold_token_rollup(&db).await.unwrap() }
    });
    let live = tokio::spawn({
        let db = db.clone();
        async move {
            for k in 0..60i32 {
                // Even inserts land on a run outside the fold; odd ones on a
                // cold run the fold is re-deriving, some in a bucket it also
                // writes (hour 0) and some in a new one.
                let suffix = if k % 2 == 0 {
                    "live".to_string()
                } else {
                    format!("cold{}", k * 2)
                };
                let ts = if k % 4 == 1 { 30 } else { 7200 * k };
                seam_insert(
                    &db,
                    ev_insert(
                        &format!("live-{k}"),
                        &format!("run-{suffix}"),
                        &format!("sess-{suffix}"),
                        100 + k,
                        "assistant",
                        ts,
                        5,
                        0,
                        0,
                        1,
                        0,
                        None,
                    ),
                )
                .await;
                tokio::task::yield_now().await;
            }
        }
    });
    let (progress, live) = tokio::join!(fold, live);
    live.unwrap();
    let progress = progress.unwrap();
    assert_eq!(progress.folded, progress.candidates, "{progress:?}");
    assert!(progress.chunks >= 3, "{progress:?}");
    assert!(progress.widest_chunk <= queries::FOLD_CHUNK_RUNS);

    let scope = Scope::new(None);
    let range = TimeRange::default();
    assert_token_components_eq(
        queries::token_components(&db, &scope, &range, Bucket::Hour)
            .await
            .unwrap(),
        queries::token_components_live(&db, &scope, &range, Bucket::Hour)
            .await
            .unwrap(),
        "fold under live inserts",
    );
    let folded = dump_rollup(&db).await;
    refold(&db).await;
    assert_eq!(dump_rollup(&db).await, folded);
}

/// A fold stopped after one chunk leaves each run either wholly folded with
/// its watermark or untouched, and the next fold takes up exactly the rest,
/// ending in the rollup an uninterrupted fold produces.
#[tokio::test]
async fn interrupted_fold_resumes_to_the_uninterrupted_rollup() {
    let runs = 2 * queries::FOLD_CHUNK_RUNS + 20;
    let whole = cost_db().await;
    seed_cold_runs(&whole, runs, 2).await;
    let uninterrupted = queries::fold_token_rollup(&whole).await.unwrap();
    assert_eq!(uninterrupted.folded, runs);

    let resumed = cost_db().await;
    seed_cold_runs(&resumed, runs, 2).await;
    let first = queries::fold_token_rollup_chunks(&resumed, Some(1))
        .await
        .unwrap();
    assert_eq!(first.chunks, 1);
    assert!((1..=queries::FOLD_CHUNK_RUNS).contains(&first.folded));
    assert_eq!(
        count(&resumed, "SELECT COUNT(*) FROM token_rollup_runs").await,
        first.folded as i64
    );
    assert_eq!(
        count(
            &resumed,
            "SELECT COUNT(*) FROM token_rollup
             WHERE run_id NOT IN (SELECT run_id FROM token_rollup_runs)"
        )
        .await,
        0,
        "a run's rows commit with its watermark"
    );

    let rest = queries::fold_token_rollup(&resumed).await.unwrap();
    assert_eq!(rest.candidates, runs - first.folded);
    assert_eq!(first.folded + rest.folded, runs);
    assert_eq!(dump_rollup(&resumed).await, dump_rollup(&whole).await);
}

/// The reported-model pass skips the runs its cursor says it finished, moves
/// the cursor past each run it does, and completing the backfill clears it.
#[tokio::test]
async fn reported_model_pass_resumes_after_its_cursor() {
    let db = cost_db().await;
    seed_job(&db, "a", "NULL", "NULL").await;
    seed_job(&db, "b", "NULL", "NULL").await;
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
             parent_tool_use_id, created_at, input_tokens)
         VALUES ('ea', 'run-a', 'sess-a', 1, 100, 'assistant', ?1, NULL, 100, 5),
                ('eb', 'run-b', 'sess-b', 1, 100, 'assistant', ?1, NULL, 100, 5)",
        (claude_message("claude-opus-5-5"),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE analytics_rollup_backfill_state SET reported_models_through = 'run-a' WHERE id = 1",
        (),
    )
    .await
    .unwrap();

    queries::backfill_reported_models(&db).await.unwrap();
    let reported = db
        .query_all(
            "SELECT id, reported_model FROM events ORDER BY id",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        reported,
        vec![
            ("ea".to_string(), None),
            ("eb".to_string(), Some("claude-opus-5-5".to_string())),
        ]
    );
    let cursor = || async {
        db.query_one(
            "SELECT reported_models_through FROM analytics_rollup_backfill_state WHERE id = 1",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
    };
    assert_eq!(cursor().await.as_deref(), Some("run-b"));

    run_historical_backfill(&db).await.unwrap();
    assert_eq!(cursor().await, None);
}

#[tokio::test]
async fn effective_cost_counts_a_removed_account_for_the_months_it_was_held() {
    let db = cost_db().await;
    max_20x(&db, "kept").await;
    // Removed on February 10th: it paid for January and February, not March.
    hold(
        &db,
        "removed",
        "claude",
        Some("max_5x"),
        "Max 5x",
        JAN_2025 - 86_400,
        Some(FEB_2025 + 9 * 86_400),
    )
    .await;
    let mar_2025 = FEB_2025 + 28 * 86_400;
    seed_run(&db, "c", "claude", "claude-sonnet-4-5").await;
    for (id, ts) in [
        ("j", JAN_2025 + 100),
        ("f", FEB_2025 + 100),
        ("m", mar_2025 + 100),
    ] {
        add_event(&db, id, "c", "assistant", ts, 1000, 1000, None).await;
    }

    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    assert_eq!(
        point(&points, JAN_2025, "claude").subscription_cost,
        Some(300.0)
    );
    let feb = point(&points, FEB_2025, "claude");
    assert_eq!(feb.subscription_cost, Some(300.0));
    assert_eq!(
        feb.plans
            .iter()
            .map(|plan| (plan.label.as_str(), plan.count))
            .collect::<Vec<_>>(),
        [("Max 20x", 1), ("Max 5x", 1)]
    );
    assert_eq!(
        point(&points, mar_2025, "claude").subscription_cost,
        Some(200.0)
    );
}

#[tokio::test]
async fn by_role_uses_agent_config_not_task_title() {
    let db = fixture_db().await;
    // A delegated task: node_name is a free-form task title, but the job's
    // agent_config_id names the real agent. The role breakdown must show the
    // agent ("Explore"), never the task title.
    db.execute_script(
            "
            INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id, created_at, updated_at)
             VALUES ('job-task', 'proj', 'running', 'sonnet', 'Trace the parser flow', 'explore', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-task', 'job-task', 'claude', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-task', 'proj', 'job-task', 'exited', 'sess-task', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                cache_create_tokens, output_tokens, thinking_tokens)
             VALUES ('tk1', 'run-task', 'sess-task', 1, 1, 'assistant', '{}',
                NULL, 90000, 10, 0, 0, 5, 0);
            ",
        )
        .await
        .unwrap();
    // Fold again so the after-fixture event (run-task) is in the rollup.
    queries::fold_token_rollup(&db).await.unwrap();

    let out = model_role_economics(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    assert!(out.by_role.iter().any(|r| r.key == "Explore"));
    assert!(!out.by_role.iter().any(|r| r.key == "Trace The Parser Flow"));
}

#[tokio::test]
async fn effective_cost_reports_an_unpriced_account_and_leaves_it_out_of_what_was_paid() {
    let db = cost_db().await;
    max_20x(&db, "priced").await;
    hold(
        &db,
        "seat",
        "claude",
        None,
        "Enterprise",
        JAN_2025 - 86_400,
        None,
    )
    .await;
    // A provider whose only subscription has no price shows its list value.
    hold(
        &db,
        "go",
        "opencode-go",
        None,
        "Go",
        JAN_2025 - 86_400,
        None,
    )
    .await;
    seed_run(&db, "c", "claude", "claude-sonnet-4-5").await;
    add_event(
        &db,
        "c1",
        "c",
        "assistant",
        JAN_2025 + 100,
        1_000_000,
        1_000_000,
        None,
    )
    .await;
    seed_run(&db, "g", "opencode-go", "sonnet").await;
    add_event(
        &db,
        "g1",
        "g",
        "assistant",
        JAN_2025 + 100,
        1_000_000,
        1_000_000,
        None,
    )
    .await;

    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let claude = point(&points, JAN_2025, "claude");
    assert_eq!(claude.subscription_cost, Some(200.0));
    assert_eq!(
        claude.unpriced_accounts,
        vec![UnpricedAccount {
            account_id: "seat".to_string(),
            label: "seat@example.com".to_string(),
            plan: "Enterprise".to_string(),
        }]
    );

    let go = point(&points, JAN_2025, "opencode-go");
    assert!(!go.metered, "a subscription, even without a price");
    assert_eq!(go.subscription_cost, None);
    assert_eq!(go.ratio, None);
    assert_eq!(go.unpriced_accounts.len(), 1);
    // Never a fabricated $0: the list value stands.
    assert!(go.effective_cost > 0.0);
    assert!((go.effective_cost - go.scoped_cost).abs() < 1e-9);
}

/// Events stored before `events.reported_model` existed are attributed by the
/// reopened historical backfill, archived ones included: their body is only an
/// envelope in `data`, so the backfill reads them reconstructed. A sub-agent's
/// event is not a billed turn and gets no column. The archived event is an
/// older Sonnet, so it keeps its own key (and price) rather than `sonnet`'s.
/// A job launched on the `fable` alias is attributed the same way, so its
/// archived 5.1 turn keeps 5.1 rather than the alias's current generation.
#[tokio::test]
async fn historical_backfill_attributes_report_keyed_runs_including_archived_events() {
    let db = cost_db().await;
    seed_job(&db, "old", "NULL", "NULL").await;
    seed_job(&db, "fab", "'fable'", "NULL").await;
    let fable_blob =
        cairn_db::storage::events::compress(claude_message("claude-fable-5-1").as_bytes()).unwrap();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
             parent_tool_use_id, created_at, input_tokens, storage_mode, data_blob, codec)
         VALUES ('fab-arch', 'run-fab', 'sess-fab', 1, 100, 'assistant',
             '{\"archived\":\"zstd\",\"eventType\":\"assistant\",\"toolUseId\":null}',
             NULL, 100, 11, 'zstd', ?1, 'zstd_v1')",
        (fable_blob,),
    )
    .await
    .unwrap();
    let archived_body = claude_message("claude-sonnet-4-5-20250929");
    let blob = cairn_db::storage::events::compress(archived_body.as_bytes()).unwrap();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
             parent_tool_use_id, created_at, input_tokens, storage_mode, data_blob, codec)
         VALUES ('arch', 'run-old', 'sess-old', 1, 100, 'assistant',
             '{\"archived\":\"zstd\",\"eventType\":\"assistant\",\"toolUseId\":null}',
             NULL, 100, 3, 'zstd', ?1, 'zstd_v1')",
        (blob,),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
             parent_tool_use_id, created_at, input_tokens)
         VALUES ('hot', 'run-old', 'sess-old', 2, 110, 'assistant', ?1, NULL, 110, 5),
                ('child', 'run-old', 'sess-old', 3, 120, 'assistant', ?1, 'tool-1', 120, 7)",
        (claude_message("claude-opus-5-5"),),
    )
    .await
    .unwrap();

    run_historical_backfill(&db).await.unwrap();

    let reported = db
        .query_all(
            "SELECT id, reported_model FROM events WHERE run_id = 'run-old' ORDER BY sequence",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        reported,
        vec![
            (
                "arch".to_string(),
                Some("claude-sonnet-4-5-20250929".to_string())
            ),
            ("hot".to_string(), Some("claude-opus-5-5".to_string())),
            ("child".to_string(), None),
        ]
    );
    let fable_reported = db
        .query_one(
            "SELECT reported_model FROM events WHERE id = 'fab-arch'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(fable_reported.as_deref(), Some("claude-fable-5-1"));
    assert_eq!(
        rollup_models(&db).await,
        vec![
            (Some("claude-fable-5-1".to_string()), 11),
            (Some("claude-sonnet-4-5-20250929".to_string()), 3),
            (Some("opus".to_string()), 5),
        ]
    );
}

#[tokio::test]
async fn duration_queries_aggregate_tool_and_session_time() {
    let db = fixture_db().await;
    db.execute_script(
            r#"
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-duration-a', 'job-claude', 'claude', 'open', 10, 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-duration-b', 'job-claude', 'claude', 'open', 11, 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-overrun', 'job-claude', 'claude', 'open', 12, 1, 1);

            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, started_at, exited_at, updated_at)
             VALUES ('run-duration-a', 'proj', 'job-claude', 'exited', 'sess-duration-a', 1, 90000, 90100, 90100);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, started_at, exited_at, updated_at)
             VALUES ('run-duration-b', 'proj', 'job-claude', 'exited', 'sess-duration-b', 1, 90020, 90040, 90040);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, started_at, exited_at, updated_at)
             VALUES ('run-overrun', 'proj', 'job-claude', 'exited', 'sess-overrun', 1, 200000, 200010, 200010);

            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
             VALUES ('dur-a1', 'run-duration-a', 'sess-duration-a', 1, 1, 'assistant',
                '{"eventType":"assistant","isError":false,"toolUses":[{"id":"dur-read","name":"read","input":{"paths":["file:src/lib.rs"]}},{"id":"dur-run","name":"run","input":{"commands":[{"command":"cargo test"}]}}]}',
                NULL, 90010);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
             VALUES ('dur-r1', 'run-duration-a', 'sess-duration-a', 2, 2, 'tool_result',
                '{"eventType":"tool_result","toolUseId":"dur-read","toolName":"read","toolResult":"ok","isError":false}',
                'dur-read', 90040);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
             VALUES ('dur-r2', 'run-duration-a', 'sess-duration-a', 3, 3, 'tool_result',
                '{"eventType":"tool_result","toolUseId":"dur-run","toolName":"run","toolResult":"ok","isError":true}',
                'dur-run', 90050);

            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
             VALUES ('over-a1', 'run-overrun', 'sess-overrun', 1, 1, 'assistant',
                '{"eventType":"assistant","isError":false,"toolUses":[{"id":"over-run","name":"run","input":{"commands":[{"command":"sleep 20"}]}}]}',
                NULL, 200000);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
             VALUES ('over-r1', 'run-overrun', 'sess-overrun', 2, 2, 'tool_result',
                '{"eventType":"tool_result","toolUseId":"over-run","toolName":"run","toolResult":"ok","isError":false}',
                'over-run', 200020);
            "#,
        )
        .await
        .unwrap();
    backfill_tool_invocations(&db).await.unwrap();

    let composition = time_composition(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();
    let first = composition
        .iter()
        .find(|p| p.bucket_start == 86400)
        .expect("first duration bucket");
    // One active minute (90000) each for run-claude, run-codex (fixture) and
    // run-duration-a; run-duration-b emitted no model output, so its wall time
    // counts for nothing.
    assert_eq!(first.active_s, 180);
    // run-duration-a's two concurrent calls (30s + 40s) overlap its one active
    // minute; per-minute tool time caps at the minute, so tool time can never
    // exceed agent time. Per-verb and command-duration queries below still
    // report raw per-call durations.
    assert_eq!(first.tool_s, 60);
    assert_eq!(first.model_overhead_s, 120);
    assert_eq!(first.run_count, 3);
    let overrun = composition
        .iter()
        .find(|p| p.bucket_start == 172800)
        .expect("overrun bucket");
    // Output at 200000 marks minute 199980; the 20s call overlaps 20s of it.
    assert_eq!(overrun.active_s, 60);
    assert_eq!(overrun.tool_s, 20);
    assert_eq!(overrun.model_overhead_s, 40);

    let mix = tool_time_mix(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();
    let read = mix
        .iter()
        .find(|p| p.bucket_start == 86400 && p.verb == "read")
        .expect("read time mix");
    assert_eq!(read.seconds, 30);
    assert_eq!(read.count, 1);
    let run = mix
        .iter()
        .find(|p| p.bucket_start == 86400 && p.verb == "run")
        .expect("run time mix");
    assert_eq!(run.seconds, 40);

    let commands = command_durations(&db, &Scope::default(), &TimeRange::default(), 10)
        .await
        .unwrap();
    let cargo = commands
        .iter()
        .find(|row| row.verb == "run" && row.kind == "cargo")
        .expect("cargo command duration");
    assert_eq!(cargo.total_s, 40);
    assert_eq!(cargo.max_s, 40);
    assert_eq!(cargo.error_count, 1);
    assert!((cargo.avg_s - 40.0).abs() < 1e-9);

    let sessions = session_durations(&db, &Scope::default(), &TimeRange::default(), Bucket::Day)
        .await
        .unwrap();
    let first_sessions = sessions
        .iter()
        .find(|p| p.bucket_start == 86400)
        .expect("session duration bucket");
    // sess-claude, sess-codex and sess-duration-a, one active minute each;
    // sess-duration-b has no model output.
    assert_eq!(first_sessions.session_count, 3);
    assert!((first_sessions.avg_s - 60.0).abs() < 1e-9);
}

#[tokio::test]
async fn effective_cost_metered_split_apportions_by_list_fraction() {
    let db = cost_db().await;
    // OpenRouter sonnet: 1M input + 1M output (list $3 + $15 = $18), settled at
    // a real $9. The real cost is apportioned by the list-price fraction:
    // input 3/18, output 15/18.
    seed_run(&db, "or", "openrouter", "sonnet").await;
    add_event(
        &db,
        "or1",
        "or",
        "assistant",
        JAN_2025 + 30,
        1_000_000,
        1_000_000,
        None,
    )
    .await;
    add_event(
        &db,
        "or2",
        "or",
        "result:success",
        JAN_2025 + 31,
        0,
        0,
        Some(9.0),
    )
    .await;

    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "openrouter");
    assert!(p.metered);
    assert!(
        (p.effective_cost - 9.0).abs() < 1e-9,
        "effective {}",
        p.effective_cost
    );
    assert!(
        (p.effective_input_cost - 9.0 * (3.0 / 18.0)).abs() < 1e-6,
        "input {}",
        p.effective_input_cost
    );
    assert!(
        (p.effective_output_cost - 9.0 * (15.0 / 18.0)).abs() < 1e-6,
        "output {}",
        p.effective_output_cost
    );
}

#[tokio::test]
async fn hourly_bucket_serves_subday_window_from_rollup() {
    let db = cost_db().await;
    seed_run(&db, "h", "claude", "claude-sonnet-4-5").await;
    // Three assistant turns one hour apart inside a 24h window. add_event
    // folds after each insert, so the hour rows are in the rollup. base is
    // hour-aligned so the rollup's bucket_start range filter includes the
    // first hour exactly, as the frontend's hour-floored window start does.
    let base: i64 = 1_700_000_000 / 3600 * 3600;
    add_event(&db, "h1", "h", "assistant", base, 1000, 100, None).await;
    add_event(&db, "h2", "h", "assistant", base + 3600, 1000, 100, None).await;
    add_event(&db, "h3", "h", "assistant", base + 7200, 1000, 100, None).await;

    // A 24h window at hour granularity yields one point per populated hour,
    // served DIRECTLY from the hour-grain rollup (bucket_expr(Hour) on the
    // hour-floored bucket_start is the identity floor).
    let rows = queries::cost_components(
        &db,
        &Scope::new(None),
        &TimeRange::new(Some(base), Some(base + 86_400)),
        Bucket::Hour,
    )
    .await
    .unwrap();
    let floor = |t: i64| (t / 3600) * 3600;
    let buckets: std::collections::BTreeSet<i64> = rows.iter().map(|r| r.bucket_start).collect();
    assert_eq!(buckets.len(), 3, "three distinct hourly buckets: {rows:#?}");
    assert!(buckets.contains(&floor(base)));
    assert!(buckets.contains(&floor(base + 3600)));
    assert!(buckets.contains(&floor(base + 7200)));
}

#[tokio::test]
async fn effective_cost_buckets_by_calendar_month_and_flags_provisional() {
    use chrono::{Datelike, TimeZone, Utc};
    let db = cost_db().await;
    seed_run(&db, "c", "claude", "claude-sonnet-4-5").await;
    // One event in January, one in February: two distinct month buckets.
    add_event(&db, "j", "c", "assistant", JAN_2025 + 100, 1000, 1000, None).await;
    add_event(&db, "f", "c", "assistant", FEB_2025 + 100, 1000, 1000, None).await;
    // One event in the current wall-clock month: must be flagged provisional.
    let now = Utc::now();
    let now_month = Utc
        .with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0)
        .single()
        .unwrap()
        .timestamp();
    add_event(
        &db,
        "n",
        "c",
        "assistant",
        now.timestamp(),
        1000,
        1000,
        None,
    )
    .await;

    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();

    assert!(!point(&points, JAN_2025, "claude").provisional);
    assert!(!point(&points, FEB_2025, "claude").provisional);
    assert!(point(&points, now_month, "claude").provisional);
}

#[tokio::test]
async fn effective_cost_zero_priced_usage_yields_no_ratio() {
    let db = cost_db().await;
    max_20x(&db, "acct-1").await;
    // An unpriced model: billable tokens exist but list cost is $0, so the
    // ratio is undefined rather than NaN/Inf.
    seed_run(&db, "m", "claude", "mystery-model").await;
    add_event(&db, "m1", "m", "assistant", JAN_2025 + 5, 1000, 1000, None).await;

    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "claude");
    assert!(p.ratio.is_none());
    assert_eq!(p.effective_cost, 0.0);
    assert_eq!(p.subscription_cost, Some(200.0));
}

#[tokio::test]
async fn economics_applies_backend_billable_rule() {
    let db = fixture_db().await;
    let out = model_role_economics(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();

    // Claude assistant billable = input + cache_read + cache_create + output.
    assert_eq!(econ(&out.by_model, "sonnet").billable_tokens, 155);
    // Codex result rows use the same disjoint component formula.
    assert_eq!(econ(&out.by_model, "gpt-5").billable_tokens, 460);
    assert_eq!(econ(&out.by_role, "Builder").billable_tokens, 155);
    assert_eq!(econ(&out.by_role, "Planner").billable_tokens, 460);
    assert_eq!(econ(&out.by_model, "sonnet").runs, 1);
    // Both priced models produce a positive cost.
    assert!(econ(&out.by_model, "sonnet").cost_usd > 0.0);
    assert!(econ(&out.by_model, "gpt-5").cost_usd > 0.0);
}

#[tokio::test]
async fn effective_cost_sums_to_fee_across_models() {
    let db = cost_db().await;
    max_20x(&db, "acct-1").await;
    // Two claude models in the same month roll up to one (month, backend)
    // point whose effective cost is exactly the fee.
    seed_run(&db, "son", "claude", "claude-sonnet-4-5").await;
    seed_run(&db, "op", "claude", "opus").await;
    add_event(
        &db,
        "s1",
        "son",
        "assistant",
        JAN_2025 + 10,
        1_000_000,
        1_000_000,
        None,
    )
    .await;
    add_event(
        &db,
        "o1",
        "op",
        "assistant",
        JAN_2025 + 20,
        1_000_000,
        1_000_000,
        None,
    )
    .await;

    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let claude: Vec<_> = points.iter().filter(|p| p.backend == "claude").collect();
    assert_eq!(claude.len(), 1, "one claude point per month");
    assert!((claude[0].effective_cost - 200.0).abs() < 1e-6);
}

/// §D acceptance guard: a metered settlement event that lands in a DIFFERENT
/// UTC hour than its turn's billable tokens must still have its cost counted
/// by the aggregate economics views. This FAILS on a naive hour-grain of the
/// old co-location gate (the cost-only hour row is dropped) and PASSES under
/// the independent-cost attribution -- the guard `rollup_matches_live_oracle`
/// structurally cannot be, since it re-grains both sides together.
#[tokio::test]
async fn economics_metered_cost_survives_cross_hour_settlement() {
    let db = cost_db().await;
    seed_run(&db, "or", "openrouter", "glm").await;
    // A billable turn at hour H, then a SEPARATE metered settlement event two
    // hours later (same UTC day, same run/session/model/agent). At the hour
    // grain these land in two distinct rollup rows: one with tokens/no cost,
    // one with cost/no tokens.
    let h: i64 = JAN_2025 + 100;
    add_event(&db, "or1", "or", "assistant", h, 1000, 500, None).await;
    add_event(
        &db,
        "or2",
        "or",
        "result:success",
        h + 7200,
        0,
        0,
        Some(0.50),
    )
    .await;

    let out = model_role_economics(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    // The metered $0.50 must appear in BOTH the by-model and by-role views.
    assert!(
        (econ(&out.by_model, "glm").cost_usd - 0.50).abs() < 1e-9,
        "by_model cost {}",
        econ(&out.by_model, "glm").cost_usd
    );
    assert!(
        (econ(&out.by_role, "Builder").cost_usd - 0.50).abs() < 1e-9,
        "by_role cost {}",
        econ(&out.by_role, "Builder").cost_usd
    );
    // cost_by_project (already independent-cost) must include it too.
    let projects = cost_by_project(&db, &Scope::default(), &TimeRange::default())
        .await
        .unwrap();
    let proj = projects
        .iter()
        .find(|p| p.project_id == "proj")
        .expect("proj");
    assert!(
        proj.cost_usd >= 0.50 - 1e-9,
        "project cost {}",
        proj.cost_usd
    );
}

/// One Max 20x account on claude since before January 2025.
async fn max_20x(db: &LocalDb, account: &str) {
    hold(
        db,
        account,
        "claude",
        Some("max_20x"),
        "Max 20x",
        JAN_2025 - 86_400,
        None,
    )
    .await;
}

// --- Archived history (cairn/7801) ---
//
// Once an execution is archived its events and tool invocations leave the hot
// table, a page at a time after the scope is marked. The rollups are kept, so a
// fold or a reconciliation must never re-derive an archived run from what is
// left of it.

use cairn_db::storage::history_pack::evict::{page, PackedWalk};
use cairn_db::storage::history_pack::testing::{
    archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution, ARCHIVE_NOW,
};

/// The history-pack fixture execution, resolved and packed, not yet archived.
async fn packed_execution_db(name: &str) -> (tempfile::TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join(format!("{name}.db")))
        .await
        .unwrap();
    seed_fixture_execution(&db, name).await;
    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    (temp, db)
}

/// The evictor's prove-and-mark pass alone: the scope is archived, its rows
/// are all still hot, and the drain has not started.
async fn mark_archived(db: &LocalDb) {
    let mut walk = PackedWalk::default();
    while !page(db, ARCHIVE_NOW, ARCHIVE_NOW - 30 * 86_400, &mut walk)
        .await
        .unwrap()
        .done
    {}
    assert_eq!(walk.tally.marked, 1, "{:?}", walk.tally);
}

async fn texts(db: &LocalDb, sql: &str) -> Vec<String> {
    db.query_all(sql, (), |row| row.text(0)).await.unwrap()
}

async fn token_rollup_rows(db: &LocalDb) -> Vec<String> {
    texts(
        db,
        "SELECT id || '|' || input_tokens || '|' || output_tokens || '|' || billable_tokens
                || '|' || token_event_count || '|' || exact_cost || '|' || exact_cost_count
         FROM token_rollup ORDER BY id",
    )
    .await
}

async fn tool_hourly_rows(db: &LocalDb) -> Vec<String> {
    texts(
        db,
        "SELECT bucket_start || '|' || verb || '|' || target_scheme || '|' || target_kind
                || '|' || invocation_count || '|' || error_count
                || '|' || duration_sum_s || '|' || duration_count
         FROM tool_analytics_hourly ORDER BY 1",
    )
    .await
}

async fn tool_watermark(db: &LocalDb) -> Option<i64> {
    db.query_opt_i64(
        "SELECT processed_through FROM tool_invocation_runs WHERE run_id = 'run-1'",
        (),
    )
    .await
    .unwrap()
}

/// A run archived mid-drain keeps the rollup it had: a re-fold (a reopened
/// historical backfill clears every watermark) neither re-derives it from the
/// events the drain has not reached yet nor drops it once they are all gone.
#[tokio::test]
async fn an_archived_run_keeps_its_token_rollup_through_a_refold() {
    let (_temp, db) = packed_execution_db("fold-archived").await;
    queries::fold_token_rollup(&db).await.unwrap();
    let before = token_rollup_rows(&db).await;
    assert!(
        before.iter().any(|row| row.contains("|7|11|")),
        "the fixture's token event is folded: {before:?}"
    );

    mark_archived(&db).await;
    // One drain page has taken the run's token-bearing event; the rest are hot.
    db.execute("DELETE FROM events WHERE id = 'fold-archived-restored'", ())
        .await
        .unwrap();
    refold(&db).await;
    assert_eq!(token_rollup_rows(&db).await, before, "mid-drain re-fold");

    archive_for_test(&db).await;
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM events", ())
            .await
            .unwrap(),
        Some(0)
    );
    refold(&db).await;
    assert_eq!(token_rollup_rows(&db).await, before, "drained re-fold");
}

/// Reconciliation leaves an archived run alone, whether the candidate read sees
/// it as archived or the run is marked after being chosen: its watermark never
/// moves back, no invocation is written into it, and `tool_analytics_hourly`,
/// which has no delete trigger, is exactly what it was before the drain.
#[tokio::test]
async fn an_archived_run_keeps_its_tool_reconciliation_and_hourly_rollup() {
    let (_temp, db) = packed_execution_db("tools-archived").await;
    // The fixture's one invocation has no result linked, so it is a
    // reconciliation candidate, and its run has already been processed.
    db.execute(
        "INSERT INTO tool_invocation_runs(run_id, processed_through, updated_at)
         VALUES ('run-1', 13, 1)",
        (),
    )
    .await
    .unwrap();
    let hourly = tool_hourly_rows(&db).await;
    assert!(!hourly.is_empty(), "the invocation is counted hourly");

    mark_archived(&db).await;
    // The drain has taken the run's events; it keeps the invocations.
    db.execute("DELETE FROM events WHERE run_id = 'run-1'", ())
        .await
        .unwrap();
    let reconciled = queries::reconcile_tool_invocation_results(&db)
        .await
        .unwrap();
    assert_eq!(reconciled.runs_processed, 0);
    // Chosen before the mark: the write itself declines.
    let raced = queries::backfill_tool_invocation_runs(&db, vec!["run-1".to_string()])
        .await
        .unwrap();
    assert_eq!((raced.runs_processed, raced.rows_written), (0, 0));
    assert_eq!(tool_watermark(&db).await, Some(13));
    assert_eq!(tool_hourly_rows(&db).await, hourly);

    archive_for_test(&db).await;
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM tool_invocations", ())
            .await
            .unwrap(),
        Some(1),
        "time composition still reads the archived run's tool spans"
    );
    queries::backfill_tool_invocations(&db).await.unwrap();
    queries::reconcile_tool_invocation_results(&db)
        .await
        .unwrap();
    assert_eq!(tool_watermark(&db).await, Some(13));
    assert_eq!(tool_hourly_rows(&db).await, hourly);
}

#[tokio::test]
async fn agy_effective_cost_requires_a_held_plan_and_uses_latest_fractional_price() {
    let db = cost_db().await;
    // Exercise subscription allocation from its rollup boundary independently
    // of which wire event carries a backend\'s tokens. Use a priced fixture
    // model so this also works before Gemini list pricing is installed.
    db.execute(
        "INSERT INTO token_rollup (id, bucket_start, project_id, run_id, model, backend,
            input_tokens, output_tokens, billable_tokens, token_event_count, exact_cost, exact_cost_count)
         VALUES (\'agy-cost\', ?1, \'proj\', \'agy-run\', \'claude-sonnet-4-5\', \'agy\',
            1000000, 1000000, 2000000, 1, 12.5, 1)",
        (JAN_2025,),
    ).await.unwrap();
    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "agy");
    assert!(p.metered);
    assert_eq!(p.subscription_cost, None);
    assert_eq!(p.effective_cost, 12.5);

    hold(
        &db,
        "google",
        "agy",
        Some("pro"),
        "Google AI Pro",
        JAN_2025,
        None,
    )
    .await;
    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "agy");
    assert!(!p.metered);
    assert_eq!(p.subscription_cost, Some(19.99));
    assert!((p.effective_cost - 19.99).abs() < 1e-9);
    assert_eq!(
        p.plans,
        vec![PlanCount {
            label: "Google AI Pro".into(),
            count: 1
        }]
    );

    let changed_at = JAN_2025 + 15 * 86400;
    db.execute(
        "UPDATE subscription_periods SET ended_at = ?1 WHERE account_id = 'google'",
        (changed_at,),
    )
    .await
    .unwrap();
    hold(
        &db,
        "google",
        "agy",
        Some("ultra_20x"),
        "Google AI Ultra 20x",
        changed_at,
        None,
    )
    .await;
    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "agy");
    assert!(!p.metered);
    assert_eq!(p.subscription_cost, Some(199.99));
    assert!((p.effective_cost - 199.99).abs() < 1e-9);
    assert_eq!(
        p.plans,
        vec![PlanCount {
            label: "Google AI Ultra 20x".into(),
            count: 1
        }]
    );

    db.execute(
        "UPDATE token_rollup SET model = \'unpriced-agy-fixture\', exact_cost = 0, exact_cost_count = 0",
        (),
    ).await.unwrap();
    let points = effective_cost(&db, &Scope::default(), &TimeRange::default(), Bucket::Month)
        .await
        .unwrap();
    let p = point(&points, JAN_2025, "agy");
    assert!(!p.metered);
    assert_eq!(p.subscription_cost, Some(199.99));
    assert_eq!(p.ratio, None);
    assert_eq!(p.effective_cost, 0.0);
}
