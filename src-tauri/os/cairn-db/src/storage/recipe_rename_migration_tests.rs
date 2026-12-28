use super::{LocalDb, MigrationRunner, RowExt, TURSO_MIGRATIONS};

fn snapshot(id: &str, name: &str, planner: bool) -> String {
    let mut nodes =
        vec![serde_json::json!({"id": "builder-1", "agentConfig": {"agentConfigId": "build"}})];
    if planner {
        nodes.insert(
            0,
            serde_json::json!({"id": "planner-1", "agentConfig": {"agentConfigId": "planner"}}),
        );
    }
    serde_json::json!({"version": 3, "recipe": {"id": id, "name": name, "nodes": nodes, "edges": []}})
        .to_string()
}

async fn migrate(db: &LocalDb, name: &str) -> Vec<String> {
    let migration = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .unwrap();
    MigrationRunner::new(vec![migration]).run(db).await.unwrap()
}

async fn texts(db: &LocalDb, sql: &str) -> Vec<String> {
    db.query_all(sql, (), |row| row.text(0)).await.unwrap()
}

#[tokio::test]
async fn executions_are_relabelled_by_what_they_ran_and_the_rest_by_the_mapping() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("recipe-rename.db"))
        .await
        .unwrap();
    db.execute_batch(
        "CREATE TABLE executions(id TEXT PRIMARY KEY, recipe_id TEXT NOT NULL, snapshot TEXT);
         CREATE TABLE recipe_resolutions(id TEXT PRIMARY KEY, execution_id TEXT NOT NULL,
             resolved_recipe TEXT NOT NULL, chooser_recipe TEXT, overrides TEXT);
         CREATE TABLE recipe_option_sets(project_id TEXT NOT NULL, candidates_hash TEXT NOT NULL,
             candidates TEXT NOT NULL, PRIMARY KEY (project_id, candidates_hash));
         CREATE TABLE issue_criteria(id INTEGER PRIMARY KEY, recipe TEXT, filed_recipe TEXT);
         CREATE TABLE trigger_accumulator_state(id TEXT PRIMARY KEY, recipe_id TEXT NOT NULL,
             group_key TEXT NOT NULL, scope_key TEXT NOT NULL);
         CREATE UNIQUE INDEX idx_accumulator_key
             ON trigger_accumulator_state(recipe_id, group_key, scope_key);",
    )
    .await
    .unwrap();
    let rows = [
        ("unplanned", "build", snapshot("build", "Build", false)),
        (
            "planned",
            "planbuild",
            snapshot("planbuild", "PlanBuild", true),
        ),
        (
            "early",
            "planbuild",
            snapshot("planbuild", "PlanBuild", false),
        ),
        (
            "cased",
            "PlanBuild",
            snapshot("PlanBuild", "PlanBuild", true),
        ),
        (
            "other",
            "quickbuild",
            snapshot("quickbuild", "Quick", false),
        ),
    ];
    for (id, recipe, snapshot) in &rows {
        db.execute(
            "INSERT INTO executions VALUES (?1, ?2, ?3)",
            (*id, *recipe, snapshot.as_str()),
        )
        .await
        .unwrap();
    }
    db.execute_batch(
        r#"INSERT INTO recipe_resolutions VALUES
             ('r-unplanned', 'unplanned', 'build', NULL, '{"agents":{"build":{"models":["lg"]}}}'),
             ('r-early', 'early', 'planbuild', 'build', NULL),
             ('r-gone', 'deleted', 'planbuild', NULL, NULL);
           INSERT INTO recipe_option_sets VALUES ('p', 'h1',
             '[{"id":"build","name":"Build","description":"quick"},{"id":"planbuild","name":"PlanBuild","description":"plan"},{"id":"report","name":"Report","description":null}]');
           INSERT INTO issue_criteria VALUES (1, 'build', NULL), (2, NULL, 'planbuild'), (3, NULL, 'host-1');
           INSERT INTO trigger_accumulator_state VALUES
             ('t-plan', 'planbuild', 'g', 's'), ('t-quick', 'build', 'g', 's'),
             ('t-held', 'build', 'h', 's'), ('t-chore', 'chore', 'h', 's');"#,
    )
    .await
    .unwrap();
    let graphs = "SELECT json_extract(snapshot, '$.recipe.nodes') FROM executions ORDER BY id";
    let graphs_before = texts(&db, graphs).await;

    assert_eq!(migrate(&db, "recipe_build_chore").await.len(), 1);

    let relabelled = "SELECT id || ' ' || recipe_id || ' ' || json_extract(snapshot, '$.recipe.id')
                        || ' ' || json_extract(snapshot, '$.recipe.name')
                       FROM executions ORDER BY id";
    let after = texts(&db, relabelled).await;
    assert_eq!(
        after,
        [
            "cased build build Build",
            "early chore chore Chore",
            "other quickbuild quickbuild Quick",
            "planned build build Build",
            "unplanned chore chore Chore",
        ]
    );
    assert_eq!(
        texts(&db, graphs).await,
        graphs_before,
        "what ran is unchanged"
    );
    assert_eq!(
        texts(
            &db,
            "SELECT id || ' ' || resolved_recipe || ' ' || COALESCE(chooser_recipe, '-') || ' '
                    || COALESCE(overrides, '-')
               FROM recipe_resolutions ORDER BY id"
        )
        .await,
        [
            "r-early chore chore -",
            "r-gone build - -",
            r#"r-unplanned chore - {"agents":{"build":{"models":["lg"]}}}"#,
        ]
    );
    assert_eq!(
        texts(
            &db,
            "SELECT candidates_hash || ' ' || candidates FROM recipe_option_sets"
        )
        .await,
        [
            r#"h1 [{"id":"build","name":"Build","description":"plan"},{"id":"chore","name":"Chore","description":"quick"},{"id":"report","name":"Report","description":null}]"#
        ]
    );
    assert_eq!(
        texts(
            &db,
            "SELECT COALESCE(recipe, '-') || ' ' || COALESCE(filed_recipe, '-')
               FROM issue_criteria ORDER BY id"
        )
        .await,
        ["chore -", "- build", "- host-1"]
    );
    assert_eq!(
        texts(
            &db,
            "SELECT id || ' ' || recipe_id FROM trigger_accumulator_state ORDER BY id"
        )
        .await,
        [
            "t-chore chore",
            "t-held retired:build",
            "t-plan build",
            "t-quick chore"
        ]
    );

    assert!(migrate(&db, "recipe_build_chore").await.is_empty());
    assert_eq!(texts(&db, relabelled).await, after);
    assert_eq!(
        texts(
            &db,
            "SELECT recipe_id FROM trigger_accumulator_state WHERE id = 't-plan'"
        )
        .await,
        ["build"]
    );
}

#[tokio::test]
async fn retiring_recipes_clears_their_notices_and_queued_index_work_only() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("retired-recipes.db"))
        .await
        .unwrap();
    db.execute_batch(
        "CREATE TABLE operator_upgrade_notices(entry_key TEXT PRIMARY KEY, category TEXT);
         CREATE TABLE search_outbox(id INTEGER PRIMARY KEY, content_type TEXT);
         INSERT INTO operator_upgrade_notices VALUES
             ('old', 'refused-recipes'), ('kept', 'custom-overrides');
         INSERT INTO search_outbox VALUES (1, 'recipe'), (2, 'agent');",
    )
    .await
    .unwrap();
    assert_eq!(migrate(&db, "retire_recipe_rows").await.len(), 1);
    assert_eq!(
        texts(&db, "SELECT entry_key FROM operator_upgrade_notices").await,
        ["kept"]
    );
    assert_eq!(
        texts(&db, "SELECT content_type FROM search_outbox").await,
        ["agent"]
    );
}
