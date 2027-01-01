use super::local_time_tests::{ordered_places, FOUR};
use super::*;

#[tokio::test]
async fn a_dated_phrase_search_pages_from_the_first_mention() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;

    let config = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(config.path().join("dated-search.db"))
        .await
        .unwrap();
    let mut script = String::from(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('pa', 'w', 'A', 'a', '/tmp/a', 1, 1);",
    );
    let issue = |number: i64, title: &str| {
        let at = 1_700_000_000 + number * 86_400;
        format!(
            "INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i{number}', 'pa', {number}, '{title}', {at}, {at});"
        )
    };
    script.push_str(&issue(1, "quill and a kestrel"));
    script.push_str(&issue(2, &format!("{} sir quill", "unrelated ".repeat(40))));
    for number in 3..=150 {
        script.push_str(&issue(number, "Sir Quill"));
    }
    for number in 201..=330 {
        let title = if number <= 240 {
            format!("{} tied wren", "unrelated ".repeat(40))
        } else {
            "tied wren".to_string()
        };
        script.push_str(&format!(
            "INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i{number}', 'pa', {number}, '{title}', 1700000000, 1700000000);"
        ));
    }
    db.execute_script(&script).await.unwrap();
    let index = SearchIndex::open_or_create(config.path().join("index")).unwrap();
    index.rebuild(&db).await.unwrap();
    let loose = issue_matches(
        &index,
        "\"sir kestrel\"",
        &["pa".to_string()],
        None,
        Vec::new(),
        200,
    )
    .unwrap();
    assert_eq!(
        loose.matches.len(),
        150,
        "an issue's own quotes bind nothing"
    );

    let db = Arc::new(db);
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), Arc::new(index))),
        Arc::new(TestServicesBuilder::new().build()),
        config.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    reads::reserved(orch.search_records(), &db).await;
    let request = McpCallbackRequest {
        cwd: "/tmp".to_string(),
        run_id: Some("run-dated".to_string()),
        tool: "read".to_string(),
        payload: serde_json::Value::Null,
        tool_use_id: None,
        callback_id: None,
        thread_id: None,
        answer_bound_ms: None,
        origin: None,
    };
    let resource = CairnResource::ProjectSearch {
        project: "a".to_string(),
    };
    let ask_for = |query: &str, extra: &[(&str, &str)]| {
        let params: Vec<QueryParam> = [("q", query)]
            .iter()
            .chain(extra)
            .map(|(key, value)| QueryParam {
                key: key.to_string(),
                value: value.to_string(),
            })
            .collect();
        let (orch, request, resource) = (&orch, &request, &resource);
        async move { page(orch, request, resource, &params).await.unwrap() }
    };
    let ask = |extra: &[(&str, &str)]| ask_for("\"Sir Quill\"", extra);
    let numbers = |page: &RecordPage| -> Vec<i64> {
        page.body
            .lines()
            .filter_map(|line| line.split_once(". cairn://p/a/"))
            .filter_map(|(_, rest)| rest.split_whitespace().next()?.parse().ok())
            .collect()
    };

    let first = ask(&[("order", "oldest"), ("limit", "3"), ("semantic", "true")]).await;
    assert_eq!(numbers(&first), [2, 3, 4], "{}", first.body);
    assert!(
        first.body.contains("Ranked: oldest first."),
        "{}",
        first.body
    );
    assert!(
        first.body.contains("Lexical only: a quoted phrase"),
        "{}",
        first.body
    );
    assert!(first.continue_at.is_some());
    let next = ask(&[("order", "oldest"), ("limit", "3"), ("offset", "3")]).await;
    assert_eq!(numbers(&next), [5, 6, 7]);
    let deep = ask(&[("order", "oldest"), ("limit", "5"), ("offset", "146")]).await;
    assert_eq!(numbers(&deep), [148, 149, 150]);
    assert_eq!(deep.total, Some(149));
    let newest = ask(&[("order", "newest"), ("limit", "2")]).await;
    assert_eq!(numbers(&newest), [150, 149]);
    let best = ask(&[("limit", "100")]).await;
    assert!(!numbers(&best).contains(&2), "relevance alone cuts it");

    for order in ["oldest", "newest"] {
        let mut paged = Vec::new();
        for offset in ["0", "50", "100"] {
            let extra = [
                ("kind", "issue"),
                ("order", order),
                ("limit", "50"),
                ("offset", offset),
            ];
            paged.extend(numbers(&ask_for("\"tied wren\"", &extra).await));
        }
        let every: Vec<i64> = (201..=330).collect();
        assert_eq!(paged, every, "{order}: one date pages by address");
    }
}

#[test]
fn a_dated_order_leads_each_place_with_its_first_or_last_match() {
    let mut hits = [
        ("issue:i", "issue", "/7", 90.0, 1_050, 0b1111),
        ("event:a1", "chat_turn", "/chat/turn/3", 1.0, 1_000, 1),
        ("event:a2", "chat_turn", "/chat/turn/3", 9.0, 1_100, 1),
        ("artifact:v1", "artifact", "/8/1/b/artifact", 1.0, 900, 1),
        ("artifact:v2", "artifact", "/8/1/b/artifact", 5.0, 2_000, 1),
    ];
    let mut shape = |order: SearchOrder| -> Vec<(String, i64, Vec<String>)> {
        hits.sort_by_key(|hit| std::cmp::Reverse(order.precedence(hit.4)));
        ordered_places(&hits, FOUR, order)
            .into_iter()
            .map(|place| {
                let matched_at = place.earlier_version.unwrap_or(place.created_at);
                (place.kind, matched_at, place.keys)
            })
            .collect()
    };
    let both = || vec!["event:a1".to_string(), "event:a2".to_string()];
    let one = |key: &str| vec![key.to_string()];
    assert_eq!(
        shape(SearchOrder::Oldest),
        [
            ("artifact".to_string(), 900, one("artifact:v1")),
            ("chat_turn".to_string(), 1_000, both()),
            ("issue".to_string(), 1_050, one("issue:i")),
        ]
    );
    assert_eq!(
        shape(SearchOrder::Newest),
        [
            ("artifact".to_string(), 2_000, one("artifact:v2")),
            ("chat_turn".to_string(), 1_100, both()),
            ("issue".to_string(), 1_050, one("issue:i")),
        ]
    );
}

#[test]
fn an_order_by_date_refuses_a_search_of_undated_kinds_alone() {
    let parse = |pairs: &[(&'static str, &'static str)]| {
        FilterArgs::parse(pairs.iter().copied(), "q=").map(|args| args.order)
    };
    assert_eq!(parse(&[("order", "oldest")]), Ok(SearchOrder::Oldest));
    assert_eq!(
        parse(&[("kind", "file,issue"), ("order", "newest")]),
        Ok(SearchOrder::Newest)
    );
    assert!(parse(&[("kind", "file"), ("order", "relevance")]).is_ok());
    let refusal = parse(&[("kind", "file,help"), ("order", "newest")]).unwrap_err();
    assert!(refusal.contains("have no date"), "{refusal}");
    let refusal = parse(&[("order", "latest")]).unwrap_err();
    assert!(refusal.contains("oldest or newest"), "{refusal}");
}
