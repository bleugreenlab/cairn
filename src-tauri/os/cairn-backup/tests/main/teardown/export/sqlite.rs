use cairn_backup::teardown::export::sqlite_testing::ExistingStore;
use cairn_core::security::export_scrub::ExportScrubSeed;
use cairn_core_base::threads::store;
use cairn_db::storage::LocalDb;
use cairn_db::turso::Builder;

#[tokio::test]
async fn unopened_thread_store_exports_rows_without_live_migrations_or_schema_sql() {
    let home = tempfile::tempdir().unwrap();
    let thread_root = cairn_common::paths::thread_db_dir_in(home.path());
    std::fs::create_dir_all(&thread_root).unwrap();
    let source_path = thread_root.join("orphan.db");
    let source = LocalDb::open_unsynced_for_test(&source_path).await.unwrap();
    let secret = "test-thread-export-secret-N8Mkq2";
    source
        .execute_batch(&format!(
            "CREATE TABLE notebook (body TEXT DEFAULT '{secret}', binary BLOB);
         INSERT INTO notebook(binary) VALUES (X'101112');
         CREATE VIEW presentation AS SELECT '{secret}';"
        ))
        .await
        .unwrap();
    drop(source);

    let stores = store::existing_stores(home.path()).await.unwrap();
    assert_eq!(stores.len(), 1);
    assert_eq!(stores[0].thread_id, "orphan");
    let source = Builder::new_local(source_path.to_str().unwrap())
        .read_only(true)
        .build()
        .await
        .unwrap();
    let reader = source.connect().unwrap();
    drop(source);
    let gate = store::lock_store_opens().await;
    let captured = ExistingStore::capture(reader, gate).await.unwrap();
    assert!(captured.holds_table("notebook"));
    assert!(!captured.holds_table("cairn_schema_migrations"));
    let mut seed = ExportScrubSeed::default();
    seed.add_sensitive(secret.as_bytes()).unwrap();
    let scrub = seed.finish().unwrap();
    let output = home.path().join("projection.db");
    assert_eq!(captured.project(&output, &scrub).await.unwrap(), 1);

    let projected =
        rusqlite::Connection::open_with_flags(&output, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let (body, binary): (String, Option<Vec<u8>>) = projected
        .query_row("SELECT body, binary FROM notebook", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert!(!body.contains(secret));
    assert_eq!(binary, None);
    let schema: String = projected
        .query_row("SELECT sql FROM sqlite_schema", [], |row| row.get(0))
        .unwrap();
    assert_eq!(schema, r#"CREATE TABLE "notebook" ("body","binary")"#);
    assert!(!std::fs::read(output)
        .unwrap()
        .windows(secret.len())
        .any(|part| part == secret.as_bytes()));
}
