use cairn_common::query::QueryParam;
use cairn_common::read::NaturalUnit;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::sql_policy;
use cairn_core_base::resource_support::sql_policy::validate_read_only_sql;
use cairn_core_base::resource_support::sql_values::{render_sql_value, DB_SQL_MAX_LIMIT};
use cairn_core_base::storage::AdHocRead;
use cairn_uri::CairnResource;

use super::body::{render_help, render_resource_body};
use super::databases::{produce_db_sql_resource, thread_db_grant_documents};
use super::executors::{machine_services_section, parse_repository_rust_channel};
use super::produce::produce_cairn_resource;
use super::sql_projection::{
    parse_db_sql_projection_with, run_sql_projection, DbSqlFormat, DbSqlProjection,
};
use super::sql_read::{produce_sql_resource, slow_read_hint, SqlResourceMode, DB_SQL_READ_BOUND};
use super::window::{apply_line_char_offset, materialized_grep_params};
use cairn_common::query::parse_query_params;
use cairn_db::turso::Value;
use std::sync::Arc;

#[test]
fn symbol_card_grep_reaches_rows_after_the_display_cap() {
    let dir = tempfile::tempdir().unwrap();
    let source: String = (0..12)
        .map(|i| format!("fn use_{i}() {{ let needle_{i} = target; }}\n"))
        .collect();
    std::fs::write(dir.path().join("a.rs"), source).unwrap();
    let resource = CairnResource::ProjectSymbols {
        project: "TEST".into(),
        symbol: Some("target".into()),
    };
    let params = parse_query_params("grep=needle_11&head_limit=1").unwrap();
    let payload = cairn_mcp::handlers::search::body_grep_payload_with(&params, false, false)
        .unwrap()
        .unwrap();
    let render_params = materialized_grep_params(&resource, &params, false);
    let body = super::super::symbols::dispatch(
        dir.path(),
        Some("target"),
        &render_params,
        &cairn_core::symbols::walk::Unguarded,
    )
    .unwrap();
    let result = cairn_mcp::handlers::search::grep_materialized_body(&body, &payload).unwrap();
    assert_eq!(result.total_units, 1);
    assert!(result.body.contains("needle_11"));
}

#[test]
fn repository_rust_channel_parses_toml_and_distinguishes_unavailable() {
    assert_eq!(
        parse_repository_rust_channel(
            b"[toolchain]\nchannel = 'nightly-2026-11-01'\ncomponents = ['rustfmt']\n"
        )
        .unwrap(),
        Some("nightly-2026-11-01".into())
    );
    assert_eq!(
        parse_repository_rust_channel(b"[toolchain]\npath = '/custom/rust'").unwrap(),
        None
    );
    for invalid in [
        b"[toolchain".as_slice(),
        b"[toolchain]\nchannel = 123",
        b"[toolchain]\nchannel = ' '",
        b"[toolchain]",
        b"toolchain = 'stable'",
        b"\xff",
    ] {
        assert!(parse_repository_rust_channel(invalid).is_err());
    }
}

#[test]
fn raw_artifact_uses_shared_line_and_character_continuations() {
    use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};

    let raw = format!(
        "{{\"text\":\"{}é{}\"}}",
        "x".repeat(2_500),
        "y".repeat(2_500)
    );
    let mut meta = SegmentMeta::new(
        "cairn://p/prj/1/1/node/plan?format=json",
        SegmentKind::Resource,
        NaturalUnit::Line,
        cairn_common::read::BodyFormat::Text,
    );
    meta.total_units = Some(1);
    meta.shown_units = 1;
    meta.offset = 0;
    let first = cairn_core_base::storage::render::render_segment(
        ReadSegment::text(raw.clone(), meta),
        500,
        &cairn_core::token_meters::O200K_TOKEN_METER,
    );
    assert!(!first.text.contains('\u{fffd}'));
}

fn instance(
    machine: &str,
    state: cairn_fleet::project_services::machine::InstanceState,
    provenance: &str,
) -> cairn_fleet::project_services::machine::MachineServiceInstance {
    cairn_fleet::project_services::machine::MachineServiceInstance {
        key: "axon/axon".parse().unwrap(),
        machine: machine.into(),
        state,
        provenance: provenance.into(),
        installed_version: None,
        override_command: None,
        set_by: None,
        catalog: vec![cairn_config::mcp_tools::McpToolDef {
            name: "look".into(),
            description: None,
            input_schema: serde_json::json!({}),
        }],
        probed_at_ms: None,
        serves_mcp: true,
        facade: None,
        fleet: false,
        launch: None,
    }
}

#[test]
fn the_executor_page_says_what_runs_where_it_came_from_and_its_state() {
    use cairn_fleet::project_services::machine::InstanceState;
    let servers = std::collections::BTreeMap::from([(
        "axon/axon".parse().unwrap(),
        vec!["axon".to_string()],
    )]);
    let page = machine_services_section(
        "local",
        &[
            instance(
                "local",
                InstanceState::Ready,
                "override /Applications/Axon.app/Contents/Resources/bin/axon (set by the operator, the desktop operator (device-1), 11-12 01:10)",
            ),
            instance("local", InstanceState::Ready, "installed 0.3.6 (pack)"),
            instance(
                "local",
                InstanceState::NotInstalled {
                    reason: "artifact unavailable".into(),
                },
                "not installed: artifact unavailable",
            ),
        ],
        &servers,
    );
    for line in [
        "  - Runs: override /Applications/Axon.app/Contents/Resources/bin/axon (set by the operator, the desktop operator (device-1), 11-12 01:10)",
        "- axon/axon: not installed: artifact unavailable",
    ] {
        assert!(page.contains(line), "{line}\n{page}");
    }
}

#[test]
fn workspace_search_help_describes_its_views() {
    let params = [QueryParam {
        key: "kind".to_string(),
        value: "workspace-search".to_string(),
    }];
    let page = render_help(&params);
    let (prose, _) = page.split_once("### filters\n").expect("filters");
    assert!(prose.starts_with("## Workspace search\n\n"), "{page}");
    for expected in [
        "documents(key, uri, kind",
        "chat_turn",
        "hits('query'",
        "body, snippet and row are lazy",
        "must end in LIMIT n",
        "Example: SELECT",
    ] {
        assert!(prose.contains(expected), "{expected}: {page}");
    }
}

#[test]
fn no_reader_hands_its_failure_to_the_pager_as_content() {
    let sources = [
        ("read.rs", include_str!("../read.rs")),
        ("read/attachments.rs", include_str!("attachments.rs")),
        ("read/body.rs", include_str!("body.rs")),
        ("read/body/activity.rs", include_str!("body/activity.rs")),
        ("read/body/library.rs", include_str!("body/library.rs")),
        ("read/body/live.rs", include_str!("body/live.rs")),
        ("read/body/models.rs", include_str!("body/models.rs")),
        ("read/body/node.rs", include_str!("body/node.rs")),
        (
            "read/body/node_review.rs",
            include_str!("body/node_review.rs"),
        ),
        ("read/body/node_work.rs", include_str!("body/node_work.rs")),
        ("read/body/operator.rs", include_str!("body/operator.rs")),
        ("read/body/project.rs", include_str!("body/project.rs")),
        ("read/body/services.rs", include_str!("body/services.rs")),
        ("read/body/store.rs", include_str!("body/store.rs")),
        ("read/body/workspace.rs", include_str!("body/workspace.rs")),
        ("read/databases.rs", include_str!("databases.rs")),
        ("read/executors.rs", include_str!("executors.rs")),
        ("read/produce.rs", include_str!("produce.rs")),
        ("read/records.rs", include_str!("records.rs")),
        ("read/sql_projection.rs", include_str!("sql_projection.rs")),
        ("read/sql_read.rs", include_str!("sql_read.rs")),
        ("read/target.rs", include_str!("target.rs")),
        ("read/transcript.rs", include_str!("transcript.rs")),
        ("read/typed_sql.rs", include_str!("typed_sql.rs")),
        ("read/window.rs", include_str!("window.rs")),
        (
            "core/client_inbox.rs",
            include_str!("../../../cairn-core/src/messages/client_inbox.rs"),
        ),
        (
            "core/resource_notices.rs",
            include_str!("../../../cairn-core/src/resource_notices.rs"),
        ),
        ("channels.rs", include_str!("../channels.rs")),
        ("operator.rs", include_str!("../operator.rs")),
        ("headlines.rs", include_str!("../headlines.rs")),
        ("reporters.rs", include_str!("../reporters.rs")),
        ("packs.rs", include_str!("../packs.rs")),
        ("pack_items.rs", include_str!("../pack_items.rs")),
        ("grants.rs", include_str!("../grants.rs")),
        ("requests.rs", include_str!("../requests.rs")),
        ("rebuilds.rs", include_str!("../rebuilds.rs")),
        ("queue.rs", include_str!("../queue.rs")),
        ("settings.rs", include_str!("../settings.rs")),
        ("node.rs", include_str!("../node.rs")),
        ("node/artifacts.rs", include_str!("../node/artifacts.rs")),
        ("node/batches.rs", include_str!("../node/batches.rs")),
        ("node/chat.rs", include_str!("../node/chat.rs")),
        ("node/checks.rs", include_str!("../node/checks.rs")),
        ("node/dates.rs", include_str!("../node/dates.rs")),
        (
            "node/permissions.rs",
            include_str!("../node/permissions.rs"),
        ),
        ("node/questions.rs", include_str!("../node/questions.rs")),
        ("node/standing.rs", include_str!("../node/standing.rs")),
        ("node/summary.rs", include_str!("../node/summary.rs")),
        ("node/tasks.rs", include_str!("../node/tasks.rs")),
        ("node/todos.rs", include_str!("../node/todos.rs")),
        ("node/waits.rs", include_str!("../node/waits.rs")),
        ("node/wakes.rs", include_str!("../node/wakes.rs")),
        ("node/writes.rs", include_str!("../node/writes.rs")),
        ("routes.rs", include_str!("../routes.rs")),
        (
            "inference_generate.rs",
            include_str!("../inference_generate.rs"),
        ),
        ("responses.rs", include_str!("../responses.rs")),
        ("services.rs", include_str!("../services.rs")),
        ("symbols.rs", include_str!("../symbols.rs")),
        ("project.rs", include_str!("../project.rs")),
        ("event_endpoints.rs", include_str!("../event_endpoints.rs")),
        ("browsers.rs", include_str!("../browsers.rs")),
        ("eras.rs", include_str!("../eras.rs")),
        ("issue.rs", include_str!("../issue.rs")),
        ("check_requests.rs", include_str!("../check_requests.rs")),
        ("rebase.rs", include_str!("../rebase.rs")),
        ("inference_run.rs", include_str!("../inference_run.rs")),
        ("events.rs", include_str!("../events.rs")),
        ("check_results.rs", include_str!("../check_results.rs")),
        ("models.rs", include_str!("../models.rs")),
        ("agents.rs", include_str!("../agents.rs")),
        ("codemap.rs", include_str!("../codemap.rs")),
        ("diff.rs", include_str!("../diff.rs")),
        ("feed.rs", include_str!("../feed.rs")),
        ("files.rs", include_str!("../files.rs")),
        ("home.rs", include_str!("../home.rs")),
        ("labels.rs", include_str!("../labels.rs")),
        ("posts.rs", include_str!("../posts.rs")),
        ("project_map.rs", include_str!("../project_map.rs")),
        ("publications.rs", include_str!("../publications.rs")),
        ("spend.rs", include_str!("../spend.rs")),
        ("tenets.rs", include_str!("../tenets.rs")),
        ("threads.rs", include_str!("../threads.rs")),
        ("transcript.rs", include_str!("../transcript.rs")),
        ("workflows.rs", include_str!("../workflows.rs")),
        ("actions.rs", include_str!("../actions.rs")),
        ("dev_instances.rs", include_str!("../dev_instances.rs")),
        ("progress.rs", include_str!("../progress.rs")),
        (
            "request_lifecycle.rs",
            include_str!("../request_lifecycle.rs"),
        ),
        (
            "cairn-mcp/mcp_resources.rs",
            include_str!("../../../cairn-mcp/src/handlers/mcp_resources.rs"),
        ),
        (
            "cairn-mcp/skills_resources.rs",
            include_str!("../../../cairn-mcp/src/handlers/skills_resources.rs"),
        ),
        (
            "cairn-pages/render.rs",
            include_str!("../../../cairn-pages/src/render.rs"),
        ),
    ];
    let flattenings = [
        (
            r"Ok\(\w+\)\s*\|\s*Err\(\w+\)\s*=>\s*\w+\s*[,;}]",
            "success and failure folded into the same body",
        ),
        (
            r"unwrap_or_else\(\|\w+(?:\s*:\s*String)?\|\s*\w+\s*\)",
            "a Result unwrapped into its error body",
        ),
        (
            r"Err\((\w+)\)\s*=>\s*return\s+Ok\(\w+\)",
            "a failed read returned as successful content",
        ),
        (
            r"RenderedResource::line\(\s*BodyFormat::\w+,\s*(?:error|refusal|err|e|message)\b",
            "an error given to the line pager",
        ),
        (
            r"Err\(\w+\)\s*=>\s*(?:return\s+)?(?:error|refusal|err|e|message)(?:\.to_string\(\)|\.message\(\))?\s*[,;}]",
            "an Err arm whose value is its error text",
        ),
        (
            r"Err\(\w+\)\s*=>\s*(?:return\s+)?format!\(",
            "an Err arm that formats its error into a body",
        ),
        (
            r"Some\(error\)\s*=>\s*error\s*,",
            "a refusal returned as a body",
        ),
        (r"\{\s*error\s*\}\s*else", "a refusal returned as a body"),
        (
            r"\.await\s*\.content\b",
            "a produced resource read for its content, dropping `failed`",
        ),
        (
            r"map_or_else\(\|\w+\|\s*\w+\s*,",
            "a Result folded into one String",
        ),
    ];
    let content_diagnostics = [
        (
            "pack_items.rs",
            "resolution_line",
            1,
            "bare-definition shadowing annotation on a readable pinned item",
        ),
        (
            "rebase.rs",
            "render_node_rebase",
            1,
            "optional regeneration status",
        ),
        (
            "rebase.rs",
            "explicit_request_section",
            1,
            "optional replay request section",
        ),
        (
            "rebase.rs",
            "recovery_fence_section",
            1,
            "optional recovery fence section",
        ),
        (
            "rebase.rs",
            "render_request_section",
            1,
            "one replay request's status",
        ),
        (
            "rebase.rs",
            "render_closed_session",
            2,
            "session history inside the multi-section rebase page",
        ),
        (
            "rebase.rs",
            "catch_up_section",
            1,
            "optional catch-up mode section",
        ),
        (
            "rebase.rs",
            "render_summary",
            2,
            "parser diagnostics and unavailable optional collision policy inside a known conflict summary",
        ),
        (
            "diff.rs",
            "render_symbols",
            1,
            "one changed file's unavailable outline",
        ),
        (
            "threads.rs",
            "read_thread",
            1,
            "optional operator read-through cursor",
        ),
        (
            "dev_instances.rs",
            "pid_line",
            1,
            "one unavailable instance in a PID listing",
        ),
        (
            "event_endpoints.rs",
            "secret_line",
            1,
            "whether one endpoint's secret is held, on a page that is otherwise readable",
        ),
    ];
    let function =
        regex::Regex::new(r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)").unwrap();
    let mut observed = std::collections::BTreeMap::new();
    let mut found = Vec::new();
    for (name, source) in sources {
        let source = if name.starts_with("core/") || name.starts_with("cairn-mcp/") {
            source.split("#[cfg(test)]").next().unwrap()
        } else {
            source
        };
        for (pattern, what) in flattenings {
            for hit in regex::Regex::new(pattern).unwrap().find_iter(source) {
                let owner = function
                    .captures_iter(&source[..hit.start()])
                    .last()
                    .map(|capture| capture[1].to_owned())
                    .unwrap_or_default();
                if content_diagnostics
                    .iter()
                    .any(|(file, helper, _, _)| *file == name && *helper == owner)
                {
                    *observed.entry((name, owner)).or_insert(0) += 1;
                    continue;
                }
                let line = source[..hit.start()].lines().count() + 1;
                found.push(format!("{name}:{line}: {what}: `{}`", hit.as_str()));
            }
        }
    }
    for (file, helper, count, reason) in content_diagnostics {
        assert_eq!(
            observed
                .get(&(file, helper.to_owned()))
                .copied()
                .unwrap_or(0),
            count,
            "{file}::{helper}: review the content-only exception ({reason})",
        );
    }
    assert!(
        found.is_empty(),
        "return the failure as Err (RenderedResource::failed in a producer):\n{}",
        found.join("\n")
    );
}

fn db_params(query: &str) -> Vec<QueryParam> {
    parse_query_params(query).unwrap()
}

#[cfg(test)]
fn read_request() -> McpCallbackRequest {
    McpCallbackRequest {
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        ..Default::default()
    }
}

#[tokio::test]
async fn grant_overview_keeps_dropped_tables_and_counts_only_its_writers() {
    let main =
        std::sync::Arc::new(cairn_core_base::storage::migrated_test_db("grant-overview.db").await);
    let db = cairn_core_base::threads::testing::seed_record(&main, "thread").await;
    db.execute_script(
        "CREATE TABLE notes(id INTEGER PRIMARY KEY);
             CREATE TABLE dropped(id INTEGER PRIMARY KEY);
             DROP TABLE dropped;",
    )
    .await
    .unwrap();
    main.execute_script(
        "INSERT INTO thread_grant_writes(thread_id, id, grant_id, issue, node, table_name, action, changed) VALUES
                 ('thread', 1, 'g', 'i', 'cairn://p/test/42/1/a', 'notes', 'insert', 1),
                 ('thread', 2, 'other', 'i', 'not this grant', 'notes', 'insert', 1),
                 ('thread', 3, 'g', 'i', 'cairn://p/test/42/2/b', 'notes', 'insert', 1);",
    )
    .await
    .unwrap();
    let grant = crate::thread_db_grants::DbGrant {
        id: "g".into(),
        thread_id: "thread".into(),
        issue_id: "issue".into(),
        issue_uri: "cairn://p/test/42".into(),
        tables: vec!["NOTES".into(), "dropped".into()],
        table_grant_ids: [
            ("notes".into(), "g".into()),
            ("dropped".into(), "g2".into()),
        ]
        .into(),
        granted_by: "operator".into(),
        granted_at: 1_700_000_000,
    };
    let documents = thread_db_grant_documents(&db, vec![grant.clone()])
        .await
        .unwrap();
    assert_eq!(
        documents[0]["tables"],
        serde_json::json!([
            {"name": "NOTES", "missing": false}, {"name": "dropped", "missing": true}
        ])
    );
    assert_eq!(documents[0]["writeCount"], 2);
    assert_eq!(documents[0]["lastWriter"], "cairn://p/test/42/2/b");
    assert_eq!(documents[0]["issue"], grant.issue_uri);
    assert_eq!(documents[0]["grantedBy"], "operator");
    assert_eq!(
        documents[0]["grantedAtLocal"],
        cairn_platform::clock::stamp(grant.granted_at).unwrap()
    );
    main.execute("DELETE FROM thread_grant_writes", ())
        .await
        .unwrap();
    let documents = thread_db_grant_documents(&db, vec![grant]).await.unwrap();
    assert_eq!(documents[0]["writeCount"], 0);
    assert!(documents[0]["lastWriter"].is_null());
    assert!(thread_db_grant_documents(&db, vec![])
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_negative_message_offset_reads_the_newest_messages_as_a_forward_page() {
    let db = cairn_core_base::storage::migrated_test_db("message-tail.db").await;
    let mut script = String::new();
    for i in 0..23 {
        script.push_str(&format!(
            "INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at) \
             VALUES('m{i}','issue','p/1','peer','message {i:02}',{at});",
            at = 1_000 + i
        ));
    }
    db.execute_script(&script).await.unwrap();
    let orch = crate::test_support::test_orchestrator(db);
    let request = read_request();
    let read = |query: &'static str| {
        let orch = &orch;
        let request = &request;
        async move {
            produce_cairn_resource(orch, request, &format!("cairn://p/p/1/messages?{query}")).await
        }
    };

    let tail = read("offset=-3").await;
    let body = &tail.content;
    assert!(!tail.failed, "{body}");
    assert_eq!(
        (tail.offset, tail.shown_units, tail.total_units),
        (Some(20), Some(3), Some(23)),
        "{body}"
    );
    assert!(body.contains("messages 21\u{2013}23 of 23"), "{body}");
    assert!(!body.contains("message 19"), "{body}");
    let at = |text: &str| body.find(text).unwrap_or_else(|| panic!("{text}: {body}"));
    assert!(at("message 20") < at("message 21") && at("message 21") < at("message 22"));

    let all = read("offset=-90").await;
    assert!(!all.failed, "{}", all.content);
    assert_eq!(
        (all.offset, all.shown_units, all.total_units),
        (Some(0), Some(23), Some(23)),
        "{}",
        all.content
    );
    assert!(all.content.contains("23 message(s)"), "{}", all.content);

    let head_of_tail = read("offset=-5&limit=2").await;
    assert_eq!(
        (head_of_tail.offset, head_of_tail.shown_units),
        (Some(18), Some(2)),
        "the first 2 of the last 5, as a file reads them: {}",
        head_of_tail.content
    );
    assert!(head_of_tail.content.contains("message 18"));
    assert!(!head_of_tail.content.contains("message 20"));
}

#[test]
fn structured_transcript_char_offset_resumes_inside_event_line() {
    let body = "{\"payload\":{\"content\":\"abcdef\"}}\n{\"payload\":{\"content\":\"next\"}}";
    assert_eq!(
        apply_line_char_offset(body, 0, 11),
        "{\"content\":\"abcdef\"}}\n{\"payload\":{\"content\":\"next\"}}"
    );
    assert_eq!(
        apply_line_char_offset(body, 1, 11),
        "{\"payload\":{\"content\":\"abcdef\"}}\n{\"content\":\"next\"}}"
    );
}

#[test]
fn db_sql_validation_accepts_read_shapes() {
    validate_read_only_sql("SELECT id, title FROM issues").unwrap();
    validate_read_only_sql("WITH recent AS (SELECT id FROM issues) SELECT * FROM recent").unwrap();
    validate_read_only_sql("PRAGMA table_list").unwrap();
    validate_read_only_sql("EXPLAIN SELECT id FROM issues").unwrap();
    validate_read_only_sql("EXPLAIN QUERY PLAN SELECT id FROM runs WHERE session_id = 'x'")
        .unwrap();
}

#[test]
fn db_sql_validation_rejects_writes_and_statement_chains() {
    for sql in [
        "",
        "INSERT INTO issues(id) VALUES ('x')",
        "SELECT 1; SELECT 2",
        "WITH changed AS (DELETE FROM issues RETURNING id) SELECT * FROM changed",
        "EXPLAIN DELETE FROM issues",
        "EXPLAIN",
    ] {
        assert!(
            validate_read_only_sql(sql).is_err(),
            "expected rejection for {sql:?}"
        );
    }
}

#[test]
fn db_sql_validation_ignores_semicolons_and_keywords_inside_literals() {
    validate_read_only_sql("SELECT 'INSERT; still text';").unwrap();
    validate_read_only_sql("SELECT \"DELETE\" FROM issues").unwrap();
    validate_read_only_sql("SELECT 1 -- DROP TABLE no-op\n").unwrap();
}

#[test]
fn db_sql_projection_params_require_sql_and_cap_limit() {
    parse_db_sql_projection(&db_params("limit=5"), ReadLimits::Paged).unwrap_err();

    let parsed = parse_db_sql_projection(
        &db_params("sql=SELECT 1&offset=2&limit=5001"),
        ReadLimits::Paged,
    )
    .unwrap();
    assert_eq!(parsed.limit, Some(DB_SQL_MAX_LIMIT));
    let parsed = parse_db_sql_projection(
        &db_params("sql=SELECT 1&offset=2&limit=5001"),
        ReadLimits::Whole,
    )
    .unwrap();
    assert_eq!(parsed.limit, Some(5001));
    let parsed = parse_db_sql_projection(&db_params("sql=SELECT 1"), ReadLimits::Whole).unwrap();
    assert_eq!(parsed.limit, None);

    parse_db_sql_projection(&db_params("sql=SELECT 1&format=csv"), ReadLimits::Paged).unwrap_err();
}

#[test]
fn dev_db_projection_allows_at_and_keeps_db_unchanged() {
    parse_db_sql_projection_with(
        &db_params("at=foo"),
        &["at"],
        "cairn://dev/db",
        ReadLimits::Paged,
    )
    .unwrap_err();

    let parsed = parse_db_sql_projection_with(
        &db_params("sql=SELECT 1&at=main&offset=1&limit=10"),
        &["at"],
        "cairn://dev/db",
        ReadLimits::Paged,
    )
    .unwrap();
    assert_eq!(parsed.offset, 1);
    assert_eq!(parsed.limit, Some(10));

    let unknown = vec![
        QueryParam {
            key: "sql".to_string(),
            value: "SELECT 1".to_string(),
        },
        QueryParam {
            key: "bogus".to_string(),
            value: "1".to_string(),
        },
    ];
    assert!(
        parse_db_sql_projection_with(&unknown, &["at"], "cairn://dev/db", ReadLimits::Paged)
            .unwrap_err()
            .contains("bogus")
    );
    assert!(parse_db_sql_projection_with(
        &db_params("sql=DELETE FROM issues"),
        &["at"],
        "cairn://dev/db",
        ReadLimits::Paged
    )
    .is_err());

    let db_with_at = vec![
        QueryParam {
            key: "sql".to_string(),
            value: "SELECT 1".to_string(),
        },
        QueryParam {
            key: "at".to_string(),
            value: "x".to_string(),
        },
    ];
    assert!(parse_db_sql_projection(&db_with_at, ReadLimits::Paged)
        .unwrap_err()
        .contains("at"));
}

#[test]
fn sql_value_rendering_escapes_model_hostile_values() {
    assert_eq!(
        render_sql_value(Value::Text("a\tb\nc\\d".to_string()), ReadLimits::Paged),
        "a\\tb\\nc\\\\d"
    );
    let blob = Value::Blob((0u8..10).collect());
    assert_eq!(
        render_sql_value(blob.clone(), ReadLimits::Paged),
        "<blob 10 bytes hex=0001020304050607>"
    );
    assert_eq!(
        render_sql_value(blob, ReadLimits::Whole),
        "<blob 10 bytes hex=00010203040506070809>"
    );
}

#[tokio::test]
async fn authored_search_keeps_its_ranking_and_uses_the_same_sql_excerpt() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use cairn_search::{resource, stored};
    use std::time::Duration;

    let request = |run_id: &str| McpCallbackRequest {
        run_id: Some(run_id.to_string()),
        ..read_request()
    };
    let ranks = |body: &str| {
        body.lines()
            .filter(|line| {
                line.split_once(". ")
                    .is_some_and(|(n, _)| n.parse::<u32>().is_ok())
            })
            .map(str::to_string)
            .collect::<Vec<_>>()
    };

    let config = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(config.path().join("authored.db"))
        .await
        .unwrap();
    db.execute_script(
        r#"INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
               INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p', 'w', 'P', 'p', '/tmp/p', 1, 1);
               INSERT INTO threads(id, project_id, name, created_at, updated_at)
                 VALUES ('th', 'p', 'topic', 1, 1);
               INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
                 VALUES ('i', 'p', 1, 'Authored search', 1, 1);
               INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('x', 'recipe', 'i', 'p', 'running', 1, 1);
               INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment,
                                created_at, updated_at)
                 VALUES ('j', 'x', 'i', 'p', 'running', 'Builder', 'builder', 1, 1);
               INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('r', 'i', 'p', 'j', 'exited', 's', 1, 1),
                        ('r2', 'i', 'p', 'j', 'exited', 's2', 1, 1);
               INSERT INTO jobs(id, project_id, thread_id, status, created_at, updated_at)
                 VALUES ('thread-job', 'p', 'th', 'running', 1, 1);
               INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('thread-run', 'p', 'thread-job', 'exited', 'thread-session', 1, 1);
               INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
                 VALUES ('t1', 's', 'r', 'j', 1, 'done', 1, 1),
                        ('t3', 's2', 'r2', 'j', 3, 'done', 3, 3),
                        ('t5', 's', 'r', 'j', 5, 'done', 5, 5);
               INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                  created_at, turn_id)
                 VALUES ('annotated', 'r', 's', 1, 1, 'user',
                         '{"content":"quoteonly quill comment quill"}', 1, 't1'),
                        ('prose', 'r2', 's2', 3, 3, 'user',
                         '{"content":"prose quill"}', 3, 't3'),
                        ('legacy', 'r', 's', 5, 5, 'user',
                         '{"content":"legacy quill"}', 5, 't5'),
                        ('briefing', 'r', 's', 6, 6, 'attention:briefing',
                         '{"content":"system and operator","raw":{"delivery_items":[{"event_type":"system","content":"system"},{"event_type":"user","content":"wakeword","operator_message_id":"d3","operator_content_range":{"start":0,"end":8}}]}}',
                         6, NULL),
                        ('thread-event', 'thread-run', 'thread-session', 7, 7, 'user',
                         '{"content":"threadword"}', 7, NULL);
               INSERT INTO operator_deliveries(id, job_id, source_payload, author_provenance,
                                  event_id, item_ordinal, run_id, session_id, turn_id, delivery_order,
                                  created_at)
                 VALUES ('d1', 'j',
                         '{"text":"","generated":"quoteonly quill comment quill","attachmentUris":[],"commentRanges":[{"start":16,"end":29}]}',
                         '{"kind":"operator","principal":{"kind":"human","issuer":"test","subject":"operator"}}',
                         'annotated', 0, 'r', 's', 't1', 1, 1),
                        ('d2', 'j', '{"text":"prose quill","generated":"","attachmentUris":[]}',
                         '{"kind":"operator","principal":{"kind":"human","issuer":"test","subject":"operator"}}',
                         'prose', 0, 'r2', 's2', 't3', 2, 3),
                        ('d3', 'j', '{"text":"wakeword","generated":"","attachmentUris":[]}',
                         '{"kind":"operator","principal":{"kind":"human","issuer":"test","subject":"operator"}}',
                         'briefing', 1, 'r', 's', NULL, 3, 6),
                        ('thread-delivery', 'thread-job', '{"text":"threadword","generated":"","attachmentUris":[]}',
                         '{"kind":"operator","principal":{"kind":"human","issuer":"test","subject":"operator"}}',
                         'thread-event', 0, 'thread-run', 'thread-session', NULL, 1, 7);"#,
    )
    .await
    .unwrap();
    let index = SearchIndex::open_or_create(config.path().join("index")).unwrap();
    index.rebuild(&db).await.unwrap();
    let db = Arc::new(db);
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(db.clone(), Arc::new(index))),
        Arc::new(TestServicesBuilder::new().build()),
        config.path().to_path_buf(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    let scope = CairnResource::ProjectSearch {
        project: "p".to_string(),
    };
    let read = |query: &str| {
        let params = parse_query_params(query).unwrap();
        let orch = &orch;
        let scope = &scope;
        async move { resource::page(orch, &request("reader"), scope, &params).await }
    };

    let all = read("q=quill&authored=operator").await.unwrap();
    assert_eq!(all.shown, 2, "{}", all.body);
    assert!(!all.body.contains("quoteonly") && !all.body.contains("legacy"));
    let annotated_uri = "cairn://p/p/1/1/builder/chat/turn/1";
    assert!(all.body.contains(annotated_uri), "{}", all.body);
    let secondary_uri = "cairn://p/p/1/1/builder/chat/turn/8";
    assert!(all.body.contains(secondary_uri), "{}", all.body);
    let excerpt = all
        .body
        .lines()
        .find(|line| line.starts_with("   comment "))
        .unwrap()
        .trim();

    let sql = read(
        "sql=SELECT d.uri, a.snippet, o.snippet, d.body \
         FROM hits('quill', 'kind=chat_turn&authored=operator') a \
         JOIN hits('quill') o USING (key) JOIN documents d USING (key) \
         WHERE d.turn = 1 LIMIT 1",
    )
    .await
    .unwrap();
    assert_eq!(sql.shown, 1, "{}", sql.body);
    let mut columns = sql.body.lines().nth(2).unwrap().split('\t');
    assert_eq!(columns.next(), Some(annotated_uri));
    assert_eq!(columns.next(), Some(excerpt), "{}", sql.body);
    assert!(
        columns.next().unwrap().contains("quoteonly"),
        "{}",
        sql.body
    );
    assert_eq!(columns.next(), Some("quoteonly quill comment quill"));
    let sql_matches = read("sql=SELECT key FROM hits('quill', 'authored=operator')")
        .await
        .unwrap();
    assert_eq!(sql_matches.shown, 2, "{}", sql_matches.body);
    assert!(
        !sql_matches.body.contains("event:legacy"),
        "{}",
        sql_matches.body
    );

    let ordinary_docs = read("sql=SELECT key FROM documents WHERE kind = 'chat_turn'")
        .await
        .unwrap();
    assert_eq!(ordinary_docs.shown, 4, "{}", ordinary_docs.body);
    assert!(!ordinary_docs.body.contains("event:briefing"));
    let wake = read(
        "sql=SELECT d.key, d.uri, h.snippet, d.body \
         FROM hits('wakeword', 'authored=operator') h JOIN documents d USING (key) LIMIT 1",
    )
    .await
    .unwrap();
    assert_eq!(wake.shown, 1, "{}", wake.body);
    let row = wake.body.lines().nth(2).unwrap();
    let wake_uri = "cairn://p/p/1/1/builder/chat/1/6";
    assert!(
        row.starts_with(&format!("event:briefing\t{wake_uri}\t")),
        "{row}"
    );
    let thread = read("q=threadword&authored=operator").await.unwrap();
    let thread_uri = "cairn://p/p/t/topic/chat/1/7";
    assert!(thread.body.contains(thread_uri), "{}", thread.body);
    let thread_plain = read("q=threadword").await.unwrap();
    assert!(
        thread_plain.body.contains("cairn://p/p/t/topic/chat "),
        "{}",
        thread_plain.body
    );
    assert!(
        !thread_plain.body.contains(thread_uri),
        "{}",
        thread_plain.body
    );
    assert!(row.contains("wakeword") && row.ends_with("\tNULL"), "{row}");

    let ordinary = read("q=quoteonly&kind=chat_turn").await.unwrap();
    assert_eq!(ordinary.shown, 1, "{}", ordinary.body);
    assert!(ordinary.body.contains(annotated_uri), "{}", ordinary.body);
    let empty = read("q=quoteonly&authored=operator").await.unwrap();
    assert_eq!(empty.shown, 0, "{}", empty.body);
    assert!(
        empty.body.contains("no document contains: quoteonly"),
        "{}",
        empty.body
    );
    assert!(!empty.body.contains("&semantic"), "{}", empty.body);

    for (query, refusal) in [
        ("q=quill&authored=user", "use authored=operator"),
        ("q=quill&authored=operator&semantic", "remove &semantic"),
        (
            "q=quill&authored=operator&in=title",
            "cannot be combined with in=title",
        ),
        (
            "sql=SELECT key FROM hits('quill', 'in=title&authored=operator')",
            "cannot be combined with in=title in hits()",
        ),
    ] {
        let Err(error) = read(query).await else {
            panic!("accepted {query}");
        };
        assert!(error.contains(refusal), "{error}");
    }

    let continuation = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let first = read("q=quill&authored=operator&limit=1").await.unwrap();
            if let Some(continuation) = first.continue_at {
                break continuation;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("kept search continuation");
    let id: i64 = continuation
        .strip_prefix("cairn://searches/")
        .and_then(|tail| tail.strip_suffix("?limit=1"))
        .unwrap()
        .parse()
        .unwrap();
    let ranking = ranks(&all.body);
    let recorded = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let rows = db
                .query_all(
                    "SELECT filters FROM search_reads WHERE id = ?1",
                    [id],
                    |row| row.get::<String>(0).map_err(Into::into),
                )
                .await
                .unwrap();
            if !rows.is_empty() {
                break rows;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("kept search record");
    assert_eq!(recorded, ["authored=operator"]);
    let kept = stored::page(
        &orch,
        &request("later-reader"),
        &CairnResource::StoredSearch { id },
        &parse_query_params("offset=1&limit=1").unwrap(),
    )
    .await
    .unwrap();
    let second_uri = ranking[1].split_whitespace().nth(1).unwrap();
    assert!(ranks(&kept.body)[0].starts_with(&format!("2. {second_uri} ")));
    let full_kept = stored::page(
        &orch,
        &request("later-reader"),
        &CairnResource::StoredSearch { id },
        &[],
    )
    .await
    .unwrap();
    assert!(full_kept.body.contains(secondary_uri), "{}", full_kept.body);
    assert!(!full_kept.body.contains("(gone:"), "{}", full_kept.body);
    assert!(
        kept.body
            .contains(r#"{"authored":"operator","query":"quill","scope":"cairn://p/p"}"#),
        "{}",
        kept.body
    );
}

#[tokio::test]
async fn an_unparsed_address_fails_the_read_saying_why() {
    let local = cairn_core_base::storage::LocalDb::open_migrated_for_test(
        tempfile::tempdir().unwrap().keep().join("refusals.db"),
    )
    .await
    .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
            .unwrap(),
    );
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        Arc::new(cairn_core_base::db::DbState::new(Arc::new(local), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    let request = read_request();

    let garbled = produce_cairn_resource(&orch, &request, "cairn://posts//1").await;
    assert!(garbled.failed, "{}", garbled.content);
}

pub(super) async fn db_projection_orch() -> (Orchestrator, tempfile::TempDir) {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    let db_dir = tempfile::tempdir().unwrap();
    let local = LocalDb::open(db_dir.path().join("projection.db"))
        .await
        .unwrap();
    local
        .exclusive(|conn| {
            Box::pin(async move {
                conn.execute_batch(
                    "
                        CREATE TABLE db_projection_rows (
                            id INTEGER PRIMARY KEY,
                            label TEXT,
                            note TEXT,
                            data BLOB,
                            amount REAL
                        );
                        INSERT INTO db_projection_rows(id, label, note, data, amount)
                        VALUES
                            (1, 'alpha', NULL, X'', 1.25),
                            (2, 'bravo', 'line1
line2', X'0001020AFF', 2.5),
                            (3, 'charlie', 'tab	text', X'FF', 3.75);
                        ",
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let worktree = tempfile::tempdir().unwrap();
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        worktree.path().to_path_buf(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    (orch, db_dir)
}

#[tokio::test]
async fn single_row_markdown_adds_pointer_statuses_but_json_and_pages_do_not() {
    let (orch, _dir) = db_projection_orch().await;
    orch.db
        .local
        .execute(
            "UPDATE db_projection_rows SET note = 'cairn://p/prj/2 cairn://p/prj/2' WHERE id = 1",
            (),
        )
        .await
        .unwrap();
    let values = (1..=100)
        .map(|id| format!("({id}, 'cairn://p/prj/1 cairn://p/prj/2 cairn://p/prj/3 cairn://p/prj/4 cairn://p/prj/5 cairn://p/prj/6')"))
        .collect::<Vec<_>>()
        .join(",");
    orch.db
        .local
        .execute_batch(&format!(
            "CREATE TABLE pointer_page(id INTEGER PRIMARY KEY, note TEXT);
                 INSERT INTO pointer_page VALUES {values};"
        ))
        .await
        .unwrap();
    let request = read_request();
    let uri = "cairn://db/db_projection_rows/1";
    use cairn_core::internal::callback::answer_timeline::scope;
    let (rendered, timeline) = scope(produce_cairn_resource(&orch, &request, uri)).await;
    assert_eq!(
        timeline
            .phases
            .iter()
            .filter(|(name, _)| *name == "pointer_status_batch")
            .count(),
        1
    );
    let suffix = rendered
        .content
        .split_once("\n\n**Pointer statuses")
        .unwrap()
        .1;
    assert_eq!(suffix.matches("cairn://p/prj/2").count(), 1);
    assert!(suffix.contains("Status unavailable."));
    let row = CairnResource::DbRow {
        table: "db_projection_rows".into(),
        pk: "1".into(),
    };
    let direct = render_resource_body(&orch, &request, &row, vec![])
        .await
        .unwrap();
    assert!(direct.contains("Pointer statuses"));
    let json_uri = format!("{uri}?format=json");
    let (json_row, timeline) = scope(produce_cairn_resource(&orch, &request, &json_uri)).await;
    assert_eq!(
        json_row.content,
        serde_json::json!({
            "uri": uri,
            "table": "db_projection_rows",
            "primaryKey": "id",
            "row": {
                "id": 1,
                "label": "alpha",
                "note": "cairn://p/prj/2 cairn://p/prj/2",
                "data": {"$blob": {"encoding": "base64", "data": ""}},
                "amount": 1.25,
            },
        })
        .to_string()
    );
    assert!(timeline.phases.is_empty(), "{timeline:?}");
    for target in [
        "cairn://db/db_projection_rows".to_owned(),
        "cairn://db/db_projection_rows?format=json".to_owned(),
        "cairn://db/db_projection_rows/99".to_owned(),
        "cairn://db/pointer_page?limit=100".to_owned(),
        "cairn://db/pointer_page?limit=100&format=json".to_owned(),
        "cairn://db?sql=SELECT%20note%20FROM%20pointer_page%20WHERE%20id%3D1".to_owned(),
    ] {
        let (result, timeline) = scope(produce_cairn_resource(&orch, &request, &target)).await;
        if target.starts_with("cairn://db/pointer_page?") {
            assert_eq!(result.shown_units, Some(100), "{target}");
        }
        if target.starts_with("cairn://db?sql=") {
            assert_eq!(
                result.content,
                "note\ncairn://p/prj/1 cairn://p/prj/2 cairn://p/prj/3 cairn://p/prj/4 cairn://p/prj/5 cairn://p/prj/6"
            );
        }
        assert!(!result.content.contains("Pointer statuses"), "{target}");
        assert!(
            timeline
                .phases
                .iter()
                .all(|(name, _)| !matches!(*name, "row_pointer_scan" | "pointer_status_batch")),
            "{target}: {timeline:?}"
        );
    }
}

#[tokio::test]
async fn app_sql_preflights_large_unindexed_scans() {
    let db = cairn_core_base::storage::migrated_test_db("db-scan-guard.db").await;
    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute_batch(
                "CREATE TABLE scan_samples (id INTEGER PRIMARY KEY, tag TEXT, observed INTEGER);
                     CREATE INDEX scan_samples_tag ON scan_samples(tag);
                     INSERT INTO scan_samples VALUES (1, 'old', 0), (100000, 'new', 1);
                     CREATE TABLE small_samples (observed INTEGER);
                     INSERT INTO small_samples VALUES (1);
                     CREATE VIEW rare_samples AS SELECT observed FROM scan_samples WHERE observed > 10;",
            ).await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let read = |query: String| {
        let db = &db;
        async move {
            produce_sql_resource(
                db,
                &db_params(&query),
                None,
                "cairn://db",
                SqlResourceMode::App,
                AdHocRead {
                    bound: DB_SQL_READ_BOUND,
                    on_behalf_of: None,
                },
                ReadLimits::Paged,
            )
            .await
        }
    };
    let scan = "SELECT sum(observed) FROM scan_samples WHERE observed > 0";
    for sql in [
        scan,
        "SELECT sum(s.observed) FROM scan_samples AS s WHERE s.observed > 0",
        "SELECT observed FROM scan_samples WHERE observed > 10 LIMIT 10",
        "SELECT observed FROM rare_samples LIMIT 10",
        "SELECT observed FROM scan_samples ORDER BY observed LIMIT 10",
        "SELECT s.observed FROM small_samples AS t JOIN scan_samples AS s ON s.observed = t.observed",
        "SELECT sum(observed) FROM scan_samples LIMIT 10",
        "SELECT observed FROM scan_samples WHERE id < 10 UNION ALL SELECT observed FROM scan_samples",
        "SELECT observed, count(*) FROM scan_samples WHERE observed >= 0 GROUP BY observed",
        "WITH recent AS (SELECT observed FROM scan_samples WHERE observed > 0) SELECT sum(observed) FROM recent",
    ] {
        let refused = read(format!("sql={sql}&limit=1")).await;
        assert!(refused.failed, "{sql}: {}", refused.content);
        for expected in ["not run", "scan_samples", "100000", "scan_samples_tag (tag)", "allow_scan=true"] {
            assert!(refused.content.contains(expected), "{sql}: {}", refused.content);
        }
    }
    for (suffix, expected) in [
        (format!("{scan}&allow_scan=true"), "1"),
        (
            "SELECT sum(observed) FROM scan_samples WHERE tag = 'new'".to_owned(),
            "1",
        ),
        (
            "SELECT observed FROM scan_samples WHERE id = 100000".to_owned(),
            "1",
        ),
        ("SELECT observed FROM scan_samples LIMIT 10".to_owned(), "1"),
        ("SELECT observed FROM scan_samples ORDER BY rowid DESC LIMIT 1".to_owned(), "1"),
        ("SELECT observed FROM scan_samples ORDER BY id DESC LIMIT 1".to_owned(), "1"),
        ("SELECT substr('prefix' || observed, 1, 1) FROM scan_samples LIMIT 1".to_owned(), "\np"),
        ("SELECT s.observed FROM small_samples AS t JOIN scan_samples AS s ON s.id < 10".to_owned(), "\n0"),
        ("SELECT observed FROM small_samples WHERE observed IN (SELECT observed FROM scan_samples WHERE id < 10)".to_owned(), "observed"),
        ("SELECT sum(observed) FROM small_samples".to_owned(), "1"),
        (format!("EXPLAIN QUERY PLAN {scan}"), "SCAN"),
        (format!("EXPLAIN {scan}"), "OpenRead"),
        (
            "PRAGMA index_list(scan_samples)".to_owned(),
            "scan_samples_tag",
        ),
    ] {
        let result = read(format!("sql={suffix}")).await;
        assert!(
            !result.failed && result.content.contains(expected),
            "{suffix}: {}",
            result.content
        );
    }
}

#[tokio::test]
async fn a_db_sql_read_leaves_its_pooled_connection_writable() {
    let db = cairn_core_base::storage::migrated_test_db("db-sql-query-only.db").await;
    let projection = DbSqlProjection {
        sql: "SELECT 1".to_string(),
        offset: 0,
        limit: Some(10),
        format: DbSqlFormat::Text,
        allow_scan: false,
        limits: ReadLimits::Paged,
    };
    run_sql_projection(
        &db,
        &projection,
        AdHocRead {
            bound: DB_SQL_READ_BOUND,
            on_behalf_of: None,
        },
        true,
    )
    .await
    .unwrap();
    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("CREATE TABLE after_db_sql_read (x INTEGER)", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_db_sql_read_past_its_bound_is_cut_and_refused_instructively() {
    let db = cairn_core_base::storage::migrated_test_db("db-sql-bound.db").await;
    let sql = "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 1000000) \
               SELECT count(*) FROM n a, n b";
    let bound = std::time::Duration::from_millis(200);
    let cut = produce_sql_resource(
        &db,
        &db_params(&format!("sql={sql}&format=json&allow_scan=true")),
        None,
        "cairn://db",
        SqlResourceMode::App,
        AdHocRead {
            bound,
            on_behalf_of: Some("cairn://p/proj/1/1/builder".into()),
        },
        ReadLimits::Paged,
    )
    .await;

    assert_eq!(db.live_connections(), 0);
    let error: serde_json::Value = serde_json::from_str(&cut.content).unwrap();
    assert_eq!(error["type"], "error");
    assert!(error["error"].as_str().unwrap().contains("bounded at"));

    let overview = produce_sql_resource(
        &db,
        &[],
        None,
        "cairn://db",
        SqlResourceMode::App,
        AdHocRead {
            bound,
            on_behalf_of: None,
        },
        ReadLimits::Paged,
    )
    .await;
    assert_eq!(overview.unit_noun, Some("tables"), "{}", overview.content);
}

#[tokio::test]
async fn a_db_sql_reply_states_its_time_outside_the_body() {
    let db = cairn_core_base::storage::migrated_test_db("db-sql-elapsed.db").await;
    for query in ["sql=SELECT 1", "sql=SELECT 1&format=json"] {
        let rendered = produce_sql_resource(
            &db,
            &db_params(query),
            None,
            "cairn://db",
            SqlResourceMode::App,
            AdHocRead {
                bound: DB_SQL_READ_BOUND,
                on_behalf_of: None,
            },
            ReadLimits::Paged,
        )
        .await;
        assert!(!rendered.failed, "{}", rendered.content);
        assert!(rendered.elapsed.is_some(), "{query}");
        assert!(rendered.notes.is_empty(), "{:?}", rendered.notes);
        if query.ends_with("json") {
            parse_db_json_lines(&rendered.content);
        }
    }
}

#[test]
fn a_slow_reads_hint_names_its_cheaper_form() {
    let db = "cairn://db";
    let census = slow_read_hint("SELECT COUNT(*) FROM events", 1, Some(1), None, db).unwrap();
    assert!(census.contains("bare cairn://db overview"), "{census}");
    assert!(census.contains("max rowid"), "{census}");
    assert_eq!(
        slow_read_hint(
            "SELECT count(*) FROM events WHERE id > 5",
            1,
            Some(1),
            None,
            db
        ),
        None,
        "a filtered count is not a census"
    );

    let unlimited = slow_read_hint("SELECT id FROM events", 100, Some(3201), None, db).unwrap();
    assert!(unlimited.contains("add LIMIT"), "{unlimited}");
    assert_eq!(
        slow_read_hint("SELECT id FROM events LIMIT 100", 100, Some(101), None, db),
        None
    );
    assert_eq!(
        slow_read_hint("SELECT id FROM events", 100, Some(100), None, db),
        None,
        "every row was shown, so nothing was stepped past the page"
    );

    let plan = |lines: &[&str]| {
        lines
            .iter()
            .map(|line| line.to_string())
            .collect::<Vec<_>>()
    };
    let scan = plan(&["SCAN events"]);
    let scans =
        slow_read_hint("SELECT id FROM events LIMIT 5", 5, Some(6), Some(&scan), db).unwrap();
    assert!(scans.contains("It scans events"), "{scans}");
    assert!(scans.contains("cairn://db?table=events"), "{scans}");
    let seek = plan(&["SEARCH events USING INDEX idx_events_job (job_id=?)"]);
    assert_eq!(
        slow_read_hint("SELECT id FROM events LIMIT 5", 5, Some(6), Some(&seek), db),
        None
    );
    let covering = plan(&["SCAN events USING COVERING INDEX idx_events_job"]);
    assert_eq!(
        slow_read_hint(
            "SELECT id FROM events LIMIT 5",
            5,
            Some(6),
            Some(&covering),
            db
        ),
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_db_sql_read_interrupted_by_folds_says_so() {
    let sql = "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n) \
               SELECT count(*) FROM n";
    let encoded = sql.replace(' ', "%20").replace('+', "%2B");
    for (name, sql) in [("plain", sql.to_string()), ("encoded", encoded)] {
        interrupted_twice_by_folds(name, sql).await;
    }
}

async fn interrupted_twice_by_folds(name: &str, sql: String) {
    let db = std::sync::Arc::new(
        cairn_core_base::storage::migrated_test_db(&format!("db-sql-fold-{name}.db")).await,
    );
    let reading = {
        let db = db.clone();
        tokio::spawn(async move {
            produce_sql_resource(
                &db,
                &db_params(&format!("sql={sql}&format=json")),
                None,
                "cairn://db",
                SqlResourceMode::App,
                AdHocRead {
                    bound: DB_SQL_READ_BOUND,
                    on_behalf_of: None,
                },
                ReadLimits::Paged,
            )
            .await
        })
    };
    let fold = cairn_core_base::storage::DrainBudget::fixed(std::time::Duration::from_millis(500));
    for _ in 0..2 {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while db
            .overdue_holders(
                std::time::Duration::from_millis(100),
                std::time::Duration::ZERO,
            )
            .is_empty()
        {
            assert!(
                std::time::Instant::now() < deadline,
                "{name}: the read never started"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let report = db
            .checkpoint(1, std::time::Duration::ZERO, fold)
            .await
            .unwrap();
        assert_eq!(report.drain.ad_hoc_interrupted, 1, "{name}: {report}");
    }
    let failed = reading.await.unwrap();
    assert!(failed.failed, "{name}");
    let error: serde_json::Value = serde_json::from_str(&failed.content).unwrap();
    assert_eq!(error["type"], "error");
    let message = error["error"].as_str().unwrap();
    assert!(
        message.contains("interrupted twice by database maintenance"),
        "{message}"
    );
    assert!(message.contains("no partial result"), "{message}");
    assert_eq!(db.live_connections(), 0);
}

#[test]
fn a_retried_reads_note_says_what_the_fold_cost() {
    let note = cairn_core_base::resource_support::sql_values::maintenance_retry_note(
        &cairn_core_base::storage::MaintenanceRetry {
            interrupted_after: std::time::Duration::from_millis(41_700),
            added: std::time::Duration::from_secs(43),
        },
    );
    assert!(
        note.starts_with("Interrupted at 41.7s by database maintenance"),
        "{note}"
    );
    assert!(note.contains("that added 43.0s"), "{note}");
}

#[tokio::test]
async fn db_sql_projection_renders_rows_and_record_metadata() {
    let (orch, _db_dir) = db_projection_orch().await;
    let params = db_params(
        "sql=SELECT id, label, note, data FROM db_projection_rows ORDER BY id&offset=1&limit=2",
    );

    let rendered = produce_db_sql_resource(&orch, &read_request(), &params, None).await;

    assert_eq!(
        rendered.content,
        "id\tlabel\tnote\tdata\n2\tbravo\tline1\\nline2\t<blob 5 bytes hex=0001020aff>\n3\tcharlie\ttab\\ttext\t<blob 1 bytes hex=ff>"
    );
}

#[tokio::test]
async fn db_sql_projection_reports_empty_rows_with_header() {
    let (orch, _db_dir) = db_projection_orch().await;
    let params = db_params("sql=SELECT id, label FROM db_projection_rows WHERE id > 99");

    let rendered = produce_db_sql_resource(&orch, &read_request(), &params, None).await;

    assert_eq!(rendered.shown_units, Some(0));
}

fn parse_db_json_lines(body: &str) -> Vec<serde_json::Value> {
    body.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test]
async fn url_encoded_sql_runs_decoded_only_when_the_raw_text_is_not_sql() {
    let (orch, _db_dir) = db_projection_orch().await;
    let read = |query: &'static str| {
        let orch = &orch;
        async move { produce_db_sql_resource(orch, &read_request(), &db_params(query), None).await }
    };

    let encoded = read("sql=SELECT%201%20AS%20one&format=json").await;
    let lines = parse_db_json_lines(&encoded.content);
    assert_eq!(lines[0]["columns"], serde_json::json!(["one"]));
    assert_eq!(lines[1]["values"], serde_json::json!([1]));
    assert_eq!(encoded.adjustments.len(), 1, "{:?}", encoded.adjustments);
    assert!(encoded.adjustments[0].contains("URL-encoded SQL"));

    let literal = read("sql=SELECT '%41'&format=json").await;
    assert_eq!(
        parse_db_json_lines(&literal.content)[1]["values"],
        serde_json::json!(["%41"])
    );
    assert!(literal.adjustments.is_empty(), "{:?}", literal.adjustments);

    let neither = read("sql=SELEC%201").await;
    assert!(
        neither.content.contains(sql_policy::SQL_IS_LITERAL),
        "{}",
        neither.content
    );
    assert!(neither.adjustments.is_empty());
}

#[tokio::test]
async fn search_sql_runs_url_encoded_sql_decoded_only_when_the_raw_text_is_not_sql() {
    let orch = crate::test_support::bare_orchestrator().await;
    let note = sql_policy::url_decoded_sql_adjustment().to_string();
    let read = |query: &'static str| {
        let orch = &orch;
        async move {
            cairn_search::resource::page(
                orch,
                &read_request(),
                &CairnResource::WorkspaceSearch,
                &db_params(query),
            )
            .await
        }
    };

    let encoded = read("sql=SELECT%201%20AS%20one").await.unwrap().body;
    let row = encoded
        .find("one\n1")
        .unwrap_or_else(|| panic!("{encoded}"));
    let adjusted = encoded.find(&note).unwrap_or_else(|| panic!("{encoded}"));
    assert!(row < adjusted, "the note follows the rows: {encoded}");

    let literal = read("sql=SELECT '%41' AS v").await.unwrap().body;
    assert!(literal.contains("v\n%41"), "{literal}");
    assert!(!literal.contains("URL-encoded SQL"), "{literal}");

    let Err(neither) = read("sql=SELEC%201").await else {
        panic!("a statement invalid both ways must fail");
    };
    assert!(neither.contains(sql_policy::SQL_IS_LITERAL), "{neither}");
}

#[tokio::test]
async fn every_json_sql_failure_is_one_json_error_line() {
    let (orch, _db_dir) = db_projection_orch().await;
    for (query, says) in [
        (
            "sql=SELECT * FROM no_such_table&format=json",
            "no_such_table",
        ),
        ("sql=SELECT FROM WHERE&format=json", "SQL query failed"),
        ("sql=DELETE FROM db_projection_rows&format=json", ""),
        ("sql=SELECT 1; SELECT 2&format=json", "one statement"),
        ("sql=SELECT 1&offset=x&format=json", "offset"),
        ("sql=SELEC%201&format=json", sql_policy::SQL_IS_LITERAL),
    ] {
        let rendered =
            produce_db_sql_resource(&orch, &read_request(), &db_params(query), None).await;
        assert_eq!(
            rendered.content.lines().count(),
            1,
            "{query}: {}",
            rendered.content
        );
        let error: serde_json::Value = serde_json::from_str(&rendered.content)
            .unwrap_or_else(|_| panic!("{query}: {}", rendered.content));
        assert_eq!(error["type"], "error", "{query}");
        assert!(
            error["error"].as_str().unwrap().contains(says),
            "{query}: {error}"
        );
    }
    let text = produce_db_sql_resource(
        &orch,
        &read_request(),
        &db_params("sql=SELECT * FROM no_such_table"),
        None,
    )
    .await;
    assert!(
        text.content.starts_with("SQL query failed"),
        "{}",
        text.content
    );
}

#[tokio::test]
async fn db_sql_json_projection_preserves_columns_and_typed_values() {
    let (orch, _db_dir) = db_projection_orch().await;
    let params = db_params(
        "sql=SELECT a.id, b.id, a.note, 'null', 'NULL', a.amount, a.data FROM db_projection_rows a JOIN db_projection_rows b ON b.id = a.id WHERE a.id = 2&format=json",
    );

    let rendered = produce_db_sql_resource(&orch, &read_request(), &params, None).await;
    let lines = parse_db_json_lines(&rendered.content);

    assert_eq!(rendered.shown_units, Some(1));
    assert_eq!(rendered.total_units, Some(1));
    assert_eq!(
        lines[0],
        serde_json::json!({
            "type": "columns",
            "columns": ["id", "id", "note", "'null'", "'NULL'", "amount", "data"],
            "offset": 0,
            "limit": null,
            "hasMore": false,
        })
    );
    assert_eq!(
        lines[1],
        serde_json::json!({
            "type": "row",
            "values": [
                2,
                2,
                "line1\nline2",
                "null",
                "NULL",
                2.5,
                { "$blob": { "encoding": "base64", "data": "AAECCv8=" } },
            ],
        })
    );
}

#[tokio::test]
async fn db_sql_json_projection_distinguishes_null_and_round_trips_text() {
    let (orch, _db_dir) = db_projection_orch().await;
    let params = db_params(
        "sql=SELECT note, 'null', 'tab'||char(9)||'line'||char(10)||'\"quoted\"' FROM db_projection_rows WHERE id = 1&format=json",
    );

    let rendered = produce_db_sql_resource(&orch, &read_request(), &params, None).await;
    let lines = parse_db_json_lines(&rendered.content);

    assert_eq!(
        lines[1]["values"],
        serde_json::json!([null, "null", "tab\tline\n\"quoted\""])
    );
}

#[tokio::test]
async fn db_sql_json_projection_preserves_non_finite_reals() {
    let (orch, _db_dir) = db_projection_orch().await;
    let rendered = produce_db_sql_resource(
        &orch,
        &read_request(),
        &db_params("sql=SELECT 1e999, -1e999&format=json"),
        None,
    )
    .await;
    let lines = parse_db_json_lines(&rendered.content);

    assert_eq!(
        lines[1]["values"],
        serde_json::json!([
            { "$real": "Infinity" },
            { "$real": "-Infinity" },
        ])
    );
}

#[tokio::test]
async fn db_sql_json_projection_limit_zero_has_no_looping_continuation() {
    let (orch, _db_dir) = db_projection_orch().await;
    let page = produce_db_sql_resource(
        &orch,
        &read_request(),
        &db_params("sql=SELECT id FROM db_projection_rows ORDER BY id&limit=0&format=json"),
        None,
    )
    .await;
    let lines = parse_db_json_lines(&page.content);

    assert_eq!(page.shown_units, Some(0));
    assert_eq!(page.total_units, Some(3));
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["hasMore"], true);

    let mut meta = cairn_common::read::SegmentMeta::new(
        "cairn://db?sql=SELECT id FROM db_projection_rows ORDER BY id&limit=0&format=json",
        cairn_common::read::SegmentKind::Resource,
        NaturalUnit::Record,
        cairn_common::read::BodyFormat::Text,
    );
    meta.shown_units = 0;
    meta.total_units = page.total_units;
    meta.unit_noun = Some("rows".to_string());
    meta.limit = Some(0);
    meta.record_prelude_lines = page.record_prelude_lines;
    let rendered = cairn_core_base::storage::render::render_segment(
        cairn_common::read::ReadSegment::text(page.content, meta),
        10_000,
        &cairn_core::token_meters::O200K_TOKEN_METER,
    );
    assert!(rendered.text.contains("[0 of 3 rows] ==="));
    assert!(!rendered.text.contains("continue:"));
}

async fn render_db_test_uri(orch: &Orchestrator, uri: &str) -> String {
    render_db_test_uri_at(orch, uri, 10_000).await
}

#[cfg(test)]
async fn render_db_test_uri_at(orch: &Orchestrator, uri: &str, budget: u32) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        callback_id: None,
    };
    let rendered = produce_cairn_resource(orch, &request, uri).await;
    let mut meta = cairn_common::read::SegmentMeta::new(
        uri,
        cairn_common::read::SegmentKind::Resource,
        rendered.natural_unit,
        rendered.body_format,
    );
    meta.total_units = rendered.total_units;
    meta.shown_units = rendered.shown_units.unwrap_or(0);
    meta.offset = rendered.offset.unwrap_or(0).max(0) as usize;
    meta.limit = rendered.limit;
    meta.unit_noun = rendered.unit_noun.map(str::to_string);
    meta.record_prelude_lines = rendered.record_prelude_lines;
    cairn_core_base::storage::render::render_segment(
        cairn_common::read::ReadSegment::text(rendered.content, meta),
        budget,
        &cairn_core::token_meters::O200K_TOKEN_METER,
    )
    .text
}

#[tokio::test]
async fn db_sql_tsv_budget_cut_pages_every_row_exactly_once() {
    let (orch, _db_dir) = db_projection_orch().await;
    let sql = "SELECT a.id * 100 + b.id * 10 + c.id AS n, a.label || '-' || b.label || '-' || c.label AS name FROM db_projection_rows a, db_projection_rows b, db_projection_rows c ORDER BY n";
    let expected: Vec<String> = {
        let full = render_db_test_uri(&orch, &format!("cairn://db?sql={sql}&limit=1000")).await;
        full.lines()
            .filter(|line| {
                line.split('\t')
                    .next()
                    .is_some_and(|n| n.parse::<u32>().is_ok())
            })
            .map(str::to_string)
            .collect()
    };
    assert_eq!(expected.len(), 27);

    let mut uri = format!("cairn://db?sql={sql}&limit=1000&offset=0");
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages <= 27, "pager did not converge");
        let page = render_db_test_uri_at(&orch, &uri, 160).await;
        let rows: Vec<String> = page
            .lines()
            .filter(|line| {
                line.split('\t')
                    .next()
                    .is_some_and(|n| n.parse::<u32>().is_ok())
            })
            .map(str::to_string)
            .collect();
        seen.extend(rows);
        let marker = "continue: ";
        let Some(start) = page.find(marker).map(|at| at + marker.len()) else {
            break;
        };
        let end = page[start..].find(']').unwrap() + start;
        uri = page[start..end].to_string();
    }
    assert!(pages > 1, "the budget must cut the first page");
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn db_sql_json_continuation_uri_round_trips_through_resource_parser() {
    let (orch, _db_dir) = db_projection_orch().await;
    let first = render_db_test_uri(
        &orch,
        "cairn://db?sql=SELECT id FROM db_projection_rows ORDER BY id&limit=1&format=json",
    )
    .await;
    let marker = "continue: ";
    let start = first.find(marker).unwrap() + marker.len();
    let end = first[start..].find(']').unwrap() + start;
    let continuation = &first[start..end];

    let second = render_db_test_uri(&orch, continuation).await;
    let row = second
        .lines()
        .find(|line| line.starts_with("{\"type\":\"row\""))
        .unwrap();
    let row: serde_json::Value = serde_json::from_str(row).unwrap();
    assert_eq!(row["values"], serde_json::json!([2]));
}

#[tokio::test]
async fn db_sql_json_projection_reports_empty_rows_and_pagination() {
    let (orch, _db_dir) = db_projection_orch().await;
    let empty = produce_db_sql_resource(
        &orch,
        &read_request(),
        &db_params("sql=SELECT id, label FROM db_projection_rows WHERE id > 99&format=json"),
        None,
    )
    .await;
    let empty_lines = parse_db_json_lines(&empty.content);
    assert_eq!(empty.shown_units, Some(0));
    assert_eq!(empty.total_units, Some(0));
    assert_eq!(empty_lines.len(), 1);
    assert_eq!(
        empty_lines[0]["columns"],
        serde_json::json!(["id", "label"])
    );
    assert_eq!(empty_lines[0]["hasMore"], false);

    let page = produce_db_sql_resource(
        &orch,
        &read_request(),
        &db_params(
            "sql=SELECT id FROM db_projection_rows ORDER BY id&offset=1&limit=1&format=json",
        ),
        None,
    )
    .await;
    let page_lines = parse_db_json_lines(&page.content);
    assert_eq!(page.offset, Some(1));
    assert_eq!(page.limit, Some(1));
    assert_eq!(page.shown_units, Some(1));
    assert_eq!(page.total_units, Some(3));
    assert_eq!(page.record_prelude_lines, Some(1));
    assert_eq!(page_lines[0]["offset"], 1);
    assert_eq!(page_lines[0]["limit"], 1);
    assert_eq!(page_lines[0]["hasMore"], true);
    assert_eq!(page_lines[1]["values"], serde_json::json!([2]));
}

#[tokio::test]
async fn thread_descendants_read_with_their_node_familys_affordances() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    let dir = tempfile::tempdir().unwrap();
    let local = LocalDb::open_migrated_for_test(dir.path().join("thread-read.db"))
        .await
        .unwrap();
    local
        .execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
                 INSERT INTO threads (id, project_id, name, created_at, updated_at)
                 VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);
                 INSERT INTO thread_intent (thread_id, id) VALUES ('t-ux', 1);",
        )
        .await
        .unwrap();
    let job_id = cairn_core::threads::ensure_thread_session(&local, "t-ux")
        .await
        .unwrap();
    let stored_arc = r#"{"current_intent":"The canonical arc — café","rulings":[{"slug":"quoted-ruling","text":"Say \"yes\"\nthen proceed","status":"accepted","rationale":"nested provenance stays exact","provenance":["cairn://p/thr/1",{"uri":"cairn://p/thr/2","note":"résumé"}]}]}"#;
    local
        .execute(
            "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, created_at, updated_at) VALUES ('a-arc', ?1, 'document', 'arc', ?2, 3, 3)",
            (job_id.as_str(), stored_arc),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO jobs (id, parent_job_id, project_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-probe', ?1, 'p-thr', 'complete', 'probe', 'probe', 4, 5)",
            (job_id.as_str(),),
        )
        .await
        .unwrap();

    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    let imported = cairn_tenets::import_thread_rulings(
        &orch.db,
        &*orch.services.emitter,
        orch.services.clock.now(),
    )
    .await;
    assert!(imported.errors.is_empty(), "{:?}", imported.errors);
    assert_eq!(imported.inserted(), 1);
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };

    let tasks = produce_cairn_resource(&orch, &request, "cairn://p/thr/t/thread-ux/tasks").await;
    assert!(tasks.content.contains("probe"), "{}", tasks.content);

    let task =
        produce_cairn_resource(&orch, &request, "cairn://p/thr/t/thread-ux/task/probe").await;
    assert!(task.content.contains("probe"), "{}", task.content);
    let affordance = task.affordance.unwrap();
    assert_eq!(
        affordance.full_ref,
        "cairn://p/thr/t/thread-ux/task/probe?affordance=full"
    );
    assert!(affordance
        .block
        .contains("cairn://p/{project}/t/{name}/task/{task}/messages"));
    assert!(affordance.spec.unwrap().links.iter().any(|link| {
        link.uri.as_deref() == Some("cairn://p/thr/t/thread-ux/task/probe/messages")
    }));
    let full = produce_cairn_resource(&orch, &request, &affordance.full_ref).await;
    assert_eq!(full.affordance.unwrap().block, affordance.block);

    let arc = produce_cairn_resource(&orch, &request, "cairn://p/thr/t/thread-ux/arc").await;
    assert!(
        arc.content.contains("The canonical arc — café"),
        "{}",
        arc.content
    );

    let stored: serde_json::Value = serde_json::from_str(stored_arc).unwrap();
    let ruling = &stored["rulings"][0];
    let tenet = produce_cairn_resource(
        &orch,
        &request,
        "cairn://p/thr/tenets/quoted-ruling?format=json",
    )
    .await;
    let tenet: serde_json::Value = serde_json::from_str(&tenet.content)
        .unwrap_or_else(|error| panic!("{error}: {}", tenet.content));
    assert_eq!(tenet["slug"], ruling["slug"]);
    assert_eq!(tenet["statement"], "Say \"yes\"\nthen proceed");
    assert_eq!(tenet["statement"], ruling["text"]);
    assert_eq!(tenet["status"], "approved");
    assert_eq!(tenet["verdict"], "yes");
    assert_eq!(tenet["rationale"], ruling["rationale"]);
    assert!(tenet["legacy"].get("rationale").is_none(), "{tenet}");
    assert_eq!(tenet["legacy"]["provenance"], ruling["provenance"]);
}

#[cfg(test)]
fn parse_db_sql_projection(
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<DbSqlProjection, String> {
    parse_db_sql_projection_with(params, &[], "cairn://db", limits)
}
