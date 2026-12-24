use std::collections::BTreeSet;

use cairn_core::models::SearchFilters;
use cairn_core::search::catalog::{Coverage, Reason, SEARCH_CATALOG};
use cairn_core::search::resource::Names;
use cairn_core::search::sources::db_tables::{documents, sweep};
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::{migrated_test_db, RowExt, SearchIndex};

const SENTINEL: &str = "zyzzyvaquokka";

fn tables_only() -> Option<SearchFilters> {
    Some(SearchFilters {
        content_types: Some(vec!["db_table".to_string()]),
        ..Default::default()
    })
}

async fn addresses(db: &LocalDb, index: &SearchIndex, query: &str) -> Vec<String> {
    let hits = index.search(query, tables_only()).unwrap();
    let keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
    let rows = index.document_metadata(&keys).await.unwrap();
    let names = Names::load(db).await.unwrap();
    keys.iter()
        .filter_map(|key| names.uri(rows.get(key)?, None))
        .collect()
}

fn index() -> (tempfile::TempDir, SearchIndex) {
    let dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(dir.path()).unwrap();
    cairn_core::search::sources::register(&index);
    (dir, index)
}

async fn indexed_tables(index: &SearchIndex) -> BTreeSet<String> {
    index
        .metadata_db()
        .await
        .unwrap()
        .query_all(
            "SELECT uri_tail FROM search_documents WHERE kind = 'db_table'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|uri| uri.strip_prefix("cairn://db?table=").unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn every_user_facing_table_is_one_document_and_no_row_value_enters_any() {
    let db = migrated_test_db("search-db-tables.db").await;
    db.execute_script(format!(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', '{SENTINEL}', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'w', '{SENTINEL}', 'proj', '/tmp/{SENTINEL}', 1, 1);
         INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at)
           VALUES ('i', 'p', 7, '{SENTINEL}', '{SENTINEL}', 1, 1);
         INSERT INTO anon_device(device_id, jwt_encrypted, created_at, updated_at)
           VALUES ('{SENTINEL}', '{SENTINEL}', 1, 1);"
    ))
    .await
    .unwrap();
    let secret: BTreeSet<&str> = SEARCH_CATALOG
        .iter()
        .filter(|group| group.coverage == Coverage::Never(Reason::Secret))
        .flat_map(|group| group.tables.iter().map(|table| table.name))
        .collect();
    assert!(secret.contains("anon_device"));

    let (_dir, index) = index();
    index.rebuild(&db).await.unwrap();
    let cataloged: BTreeSet<String> = SEARCH_CATALOG
        .iter()
        .flat_map(|group| group.tables.iter().map(|table| table.name.to_string()))
        .filter(|table| table != "cairn_schema_migrations")
        .collect();
    let found = indexed_tables(&index).await;
    assert_eq!(found, cataloged);
    println!("{} tables indexed", found.len());

    for document in documents(&db).await.unwrap() {
        assert!(!document.title.contains(SENTINEL), "{}", document.key);
        assert!(!document.body.contains(SENTINEL), "{}", document.key);
    }
    assert!(addresses(&db, &index, SENTINEL).await.is_empty());
}

#[tokio::test]
async fn a_document_carries_keys_relations_units_ownership_and_the_better_read() {
    let db = migrated_test_db("search-db-tables-schema.db").await;
    db.execute_script(
        "CREATE TABLE pair_parent (b TEXT, a TEXT, PRIMARY KEY (a, b));
         CREATE TABLE pair_child (
           x TEXT, y TEXT, created_at INTEGER,
           FOREIGN KEY (x, y) REFERENCES pair_parent(a, b));
         CREATE TABLE implicit_child (x TEXT, y TEXT, FOREIGN KEY (x, y) REFERENCES pair_parent);",
    )
    .await
    .unwrap();
    let documents = documents(&db).await.unwrap();
    let body = |name: &str| {
        &documents
            .iter()
            .find(|document| document.key == name)
            .unwrap()
            .body
    };
    let parent = body("pair_parent");
    assert!(
        parent.contains("b TEXT, primary key 2\na TEXT, primary key 1\n"),
        "{parent}"
    );
    assert!(
        parent.contains("referenced by pair_child(x, y) -> (a, b)\n"),
        "{parent}"
    );
    assert!(
        parent.contains("referenced by implicit_child(x, y) -> (a, b)\n"),
        "{parent}"
    );
    assert!(body("pair_child").contains("references (x, y) -> pair_parent(a, b)\n"));

    let issues = body("issues");
    assert!(
        issues.contains("created_at INTEGER, epoch seconds\n"),
        "{issues}"
    );
    assert!(
        issues.contains("read its rows at cairn://p/PROJECT/N\n"),
        "{issues}"
    );
    assert!(issues.contains("rows belong to a project\n"), "{issues}");
    assert!(body("vibe_axes").contains("rows belong to the workspace\n"));
}

#[tokio::test]
async fn a_schema_change_resyncs_once_and_a_dropped_table_leaves_the_index() {
    let db = migrated_test_db("search-db-tables-sweep.db").await;
    let (_dir, index) = index();
    let pending = || async {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM search_outbox WHERE source_table = 'db_tables' AND status = 'pending'",
            (),
        )
        .await
        .unwrap()
    };
    db.execute_script("CREATE TABLE short_lived (id TEXT PRIMARY KEY)")
        .await
        .unwrap();
    sweep(&db).await.unwrap();
    sweep(&db).await.unwrap();
    assert_eq!(pending().await, Some(1));
    index.apply_pending(&db).await.unwrap();
    assert!(indexed_tables(&index).await.contains("short_lived"));

    db.execute_script("ALTER TABLE short_lived RENAME TO longer_lived")
        .await
        .unwrap();
    sweep(&db).await.unwrap();
    assert_eq!(pending().await, Some(1));
    index.apply_pending(&db).await.unwrap();
    let tables = indexed_tables(&index).await;
    assert!(tables.contains("longer_lived") && !tables.contains("short_lived"));
}
