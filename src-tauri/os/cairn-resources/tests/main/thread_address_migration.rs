use cairn_core::channels::ledger;
use cairn_core::internal::node_scratch::owner;
use cairn_core_base::storage::{migrated_test_db, LocalDb, TURSO_MIGRATIONS};
use cairn_db::storage::TEST_PROJECT_SQL;
use cairn_db::turso::params;

async fn seed_flat(db: &LocalDb, home: &str, tag: &str) {
    let flat = format!("cairn://p/project/{home}");
    let run = |sql: &'static str, address: String| {
        let tag = tag.to_string();
        async move { db.execute(sql, params![address, tag]).await.unwrap() }
    };
    run(
        "INSERT INTO node_scratches(id, project_id, owner_uri, created_at)
         VALUES (?2, 'project', ?1, 1)",
        flat.clone(),
    )
    .await;
    run(
        "INSERT INTO execution_outputs(id, project_id, slug, owner_uri, expiry_basis, created_at,
                                       updated_at, generation)
         VALUES (?2, 'project', 'dev', ?1, 'exit', 1, 1, 4)",
        format!("{flat}/terminal/dev/output"),
    )
    .await;
    run(
        "INSERT INTO page_calls(id, project_id, page_artifact_id, page_uri, page_version,
                                actor_json, verb, targets_json, outcome, detail, created_at)
         VALUES (?2, 'project', 'a', ?1, 1, '{}', 'read', '[]', 'ok', '', 1)",
        format!("{flat}/pages/board"),
    )
    .await;
    if !home.contains('/') {
        run(
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
                                                  binding_kind, message_classes, bound_at)
         VALUES ('telegram', 'telegram:' || ?2, ?1, 'structural', 1, 1)",
            flat.clone(),
        )
        .await;
    }
    run(
        "INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
         VALUES (?2, 'job', ?1, 'wake', 'turn', 'child-unhanded:' || ?1, 1)",
        flat.clone(),
    )
    .await;
    run(
        "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, match_phrase,
                                        created_at, updated_at)
         VALUES (?2, 'job', 'process', ?1, 'ready', 1, 1)",
        format!("{flat}/terminal/dev"),
    )
    .await;
}

#[tokio::test]
async fn rows_keyed_by_flat_thread_addresses_are_found_after_the_migration() {
    let db = migrated_test_db("thread-address-lookups.db").await;
    db.execute_script(TEST_PROJECT_SQL).await.unwrap();
    db.execute(
        "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
         VALUES ('job', 'project', 'running', 1, 1)",
        (),
    )
    .await
    .unwrap();
    let homes = [("general", "1"), ("general/latency", "2"), ("root", "3")];
    for (home, tag) in homes {
        seed_flat(&db, home, tag).await;
    }
    let migration = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "thread_addresses_under_t")
        .unwrap();
    db.execute_batch(migration.sql()).await.unwrap();

    for (home, tag) in homes {
        let uri = cairn_uri::build_thread_uri(
            "project",
            &cairn_uri::ThreadHome::parse_path(home).unwrap(),
        );
        assert_eq!(uri, format!("cairn://p/project/t/{home}"));

        let scratch = owner::open_by_uri(&db, &uri).await.unwrap().expect(home);
        assert_eq!(scratch.id, tag);

        let output = cairn_core_base::execution_outputs::load_newest_for_terminal_uri(
            &db,
            &format!("{uri}/terminal/dev"),
        )
        .await
        .unwrap()
        .expect(home);
        assert_eq!(output.id, tag);

        let calls = cairn_pages::log::list(&db, &format!("{uri}/pages/board"), None, None, None)
            .await
            .unwrap();
        assert_eq!(calls.len(), 1, "{home}");

        let conversation = format!("telegram:{tag}");
        // WHY: a channel binds only a top-level thread or an issue.
        assert!(
            home.contains('/')
                || ledger::unbind_target(&db, "telegram", &conversation, &uri, None)
                    .await
                    .unwrap(),
            "{home}"
        );
        assert!(
            cairn_attention::push::has_push_identity(&db, "job", &format!("child-unhanded:{uri}"))
                .await
                .unwrap(),
            "{home}"
        );
        assert_eq!(
            cairn_attention::wakes::store::delete_terminal_output_watchers(
                &db,
                "job",
                &format!("{uri}/terminal/dev"),
                None,
            )
            .await
            .unwrap(),
            1,
            "{home}"
        );
    }
}

#[tokio::test]
async fn a_flat_address_from_an_older_client_reaches_the_same_rows() {
    let db = migrated_test_db("thread-address-older-client.db").await;
    db.execute_script(TEST_PROJECT_SQL).await.unwrap();
    db.execute(
        "INSERT INTO node_scratches(id, project_id, owner_uri, created_at)
         VALUES ('s', 'project', 'cairn://p/project/t/general', 1)",
        (),
    )
    .await
    .unwrap();
    for uri in [
        "cairn://p/project/general",
        "cairn://p/project/general/task/x",
    ] {
        let scratch = owner::open_by_uri(&db, uri).await.unwrap().expect(uri);
        assert_eq!(scratch.id, "s");
    }

    db.execute(
        "INSERT INTO execution_outputs(id, project_id, slug, owner_uri, expiry_basis, created_at,
                                       updated_at, generation)
         VALUES ('o', 'project', 'dev', 'cairn://p/project/t/general/terminal/dev/output', 'exit', 1, 1, 4)",
        (),
    )
    .await
    .unwrap();
    let output = cairn_core_base::execution_outputs::load_newest_for_terminal_uri(
        &db,
        "cairn://p/project/general/terminal/dev",
    )
    .await
    .unwrap()
    .expect("the output named by its flat address");
    assert_eq!(output.id, "o");
}
