use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_resources::testing::produce_cairn_resource;

fn request() -> McpCallbackRequest {
    McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        callback_id: None,
    }
}

#[tokio::test]
async fn a_table_found_by_what_it_holds_opens_to_the_same_description() {
    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core_base::storage::migrated_test_db("db-table-search.db").await,
    );
    let index = orch.db.search_index();
    cairn_core::search::sources::register(&index);
    index.rebuild(&orch.db.local).await.unwrap();
    let request = request();

    let found = produce_cairn_resource(
        &orch,
        &request,
        "cairn://search?q=how long did each search take&kind=db_table",
    )
    .await;
    let address = "cairn://db?table=search_reads";
    assert!(found.content.contains(address), "{}", found.content);

    let detail = produce_cairn_resource(&orch, &request, address).await;
    let (_, entry) = cairn_core::search::catalog::entry("search_reads").unwrap();
    let described: Vec<&str> = detail.content.lines().skip(1).take(2).collect();
    assert_eq!(described[0], format!("  {}", entry.about));
    assert!(described[1].starts_with("  times: "), "{}", detail.content);

    let mut overview = String::new();
    for offset in [0, 200, 400] {
        let page = produce_cairn_resource(
            &orch,
            &request,
            &format!("cairn://db?limit=200&offset={offset}"),
        )
        .await;
        overview.push_str(&page.content);
        overview.push('\n');
    }
    assert!(overview.contains(&described.join("\n")));

    let json = produce_cairn_resource(&orch, &request, &format!("{address}&format=json")).await;
    let json: serde_json::Value = serde_json::from_str(&json.content).unwrap();
    assert_eq!(json["tables"][0]["about"], entry.about);
    assert!(json["tables"][0]["references"].is_array());
    assert!(!json["tables"][0]["timeUnits"]
        .as_object()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn search_sql_lists_a_table_at_every_scope() {
    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core_base::storage::migrated_test_db("db-table-search-sql.db").await,
    );
    orch.db
        .local
        .execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i7', 'pa', 7, 'tool_invocations grows', 1, 1);",
        )
        .await
        .unwrap();
    let index = orch.db.search_index();
    cairn_core::search::sources::register(&index);
    index.rebuild(&orch.db.local).await.unwrap();
    let request = McpCallbackRequest {
        run_id: Some("run-3".to_string()),
        ..request()
    };

    let address = "cairn://db?table=tool_invocations";
    for scope in [
        "cairn://p/a/7/1/builder/search",
        "cairn://p/a/search",
        "cairn://search",
    ] {
        let found = produce_cairn_resource(
            &orch,
            &request,
            &format!(
                "{scope}?sql=SELECT uri FROM documents WHERE kind = 'db_table' AND uri = '{address}'"
            ),
        )
        .await;
        let rows: Vec<&str> = found.content.lines().skip(1).take(2).collect();
        assert_eq!(rows, ["uri", address], "{scope}: {}", found.content);
    }
}
