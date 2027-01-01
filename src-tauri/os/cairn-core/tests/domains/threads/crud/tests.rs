use cairn_core::models::{CreateThread, Thread, UpdateThread};
use cairn_core::threads::crud::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::threads::queries::{get, home_of, list};
use cairn_db::turso::params;

async fn db(name: &str) -> LocalDb {
    cairn_core_base::storage::migrated_test_db(name).await
}

async fn seed_project(db: &LocalDb, id: &str) {
    db.execute_script(format!(
        "INSERT OR IGNORE INTO projects
             (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('{id}', 'default', '{id}', '{id}', '/tmp/{id}', 1, 1);"
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn child_aggregates_include_finished_children_and_exclude_dismissed_children() {
    let db = db("thread-child-aggregates.db").await;
    seed_project(&db, "project-a").await;
    let thread = create(&db, input("project-a", "topic")).await.unwrap();
    db.execute_script(format!(
        "INSERT INTO issues(id, project_id, number, title, parent_thread_id, status, dismissed_at, closed_at, created_at, updated_at)
             VALUES ('finished', 'project-a', 1, 'Old finished child', '{0}', 'closed', NULL, 200, 1, 200),
                    ('active', 'project-a', 2, 'Active child', '{0}', 'active', NULL, NULL, 1, 20),
                    ('waiting', 'project-a', 3, 'Waiting child', '{0}', 'waiting', NULL, NULL, 1, 30),
                    ('dismissed', 'project-a', 4, 'Dismissed child', '{0}', 'active', 40, NULL, 1, 300);",
        thread.id
    )).await.unwrap();
    let rows = list(&db, "project-a").await.unwrap();
    assert_eq!(rows[0].last_child_activity_at, Some(200));
    assert_eq!(rows[0].active_child_count, 2);
    let detail = get(&db, &thread.id).await.unwrap().unwrap();
    assert_eq!(
        detail.last_child_activity_at,
        rows[0].last_child_activity_at
    );
    assert_eq!(detail.active_child_count, rows[0].active_child_count);
}

fn child(project_id: &str, parent: &Thread, name: &str) -> CreateThread {
    CreateThread {
        parent_thread_id: Some(parent.id.clone()),
        ..input(project_id, name)
    }
}

async fn resolve(db: &LocalDb, home: &cairn_uri::ThreadHome) -> Option<String> {
    cairn_core_base::threads::address::thread_id_in_project(db, "project-a", home)
        .await
        .unwrap()
}

fn rename(id: &str, name: &str) -> UpdateThread {
    UpdateThread {
        id: id.into(),
        name: Some(name.into()),
        jurisdiction: None,
        definition: None,
        status: None,
        model: None,
    }
}

async fn resolved(
    db: &LocalDb,
    home: &cairn_uri::ThreadHome,
) -> Option<cairn_db::lineage::ResolvedThread> {
    cairn_core_base::threads::address::resolve_thread_home(db, "project-a", home)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_renamed_threads_former_addresses_resolve_to_it_without_a_chain() {
    use cairn_db::lineage::AliasKind;
    use cairn_uri::ThreadHome;
    let db = db("thread-alias-rename.db").await;
    seed_project(&db, "project-a").await;
    let alpha = create(&db, input("project-a", "alpha")).await.unwrap();
    let probe = create(&db, child("project-a", &alpha, "probe"))
        .await
        .unwrap();

    update(&db, rename(&alpha.id, "beta")).await.unwrap();
    let via_old = resolved(&db, &ThreadHome::top("alpha")).await.unwrap();
    assert_eq!(via_old.thread_id, alpha.id);
    assert_eq!(via_old.canonical_home, ThreadHome::top("beta"));
    let note = via_old.via_alias.unwrap();
    assert_eq!(
        (note.old, note.kind),
        (ThreadHome::top("alpha"), AliasKind::Renamed)
    );
    let child_via_parent = resolved(&db, &ThreadHome::nested("alpha", "probe"))
        .await
        .unwrap();
    assert_eq!(child_via_parent.thread_id, probe.id);
    assert_eq!(
        child_via_parent.canonical_home,
        ThreadHome::nested("beta", "probe")
    );
    assert!(child_via_parent.via_alias.is_some());
    assert_eq!(
        resolved(&db, &ThreadHome::top("beta"))
            .await
            .unwrap()
            .via_alias,
        None
    );

    update(&db, rename(&alpha.id, "gamma")).await.unwrap();
    update(&db, rename(&probe.id, "sonde")).await.unwrap();
    for old in [ThreadHome::top("alpha"), ThreadHome::top("beta")] {
        let current = resolved(&db, &old).await.unwrap();
        assert_eq!(current.thread_id, alpha.id);
        assert_eq!(current.canonical_home, ThreadHome::top("gamma"));
    }
    assert_eq!(
        resolved(&db, &ThreadHome::nested("alpha", "probe"))
            .await
            .unwrap()
            .canonical_home,
        ThreadHome::nested("gamma", "sonde")
    );
    let holders = db
        .query_all(
            "SELECT thread_id FROM thread_address_aliases WHERE kind = 'renamed' ORDER BY name",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        holders,
        [alpha.id.clone(), alpha.id.clone(), probe.id.clone()]
    );

    update(&db, rename(&alpha.id, "alpha")).await.unwrap();
    assert_eq!(
        resolved(&db, &ThreadHome::top("alpha"))
            .await
            .unwrap()
            .via_alias,
        None
    );
    assert_eq!(
        resolved(&db, &ThreadHome::top("gamma"))
            .await
            .unwrap()
            .thread_id,
        alpha.id
    );
    assert!(resolved(&db, &ThreadHome::top("never")).await.is_none());
}

#[tokio::test]
async fn taking_a_former_address_retires_it_and_is_refused_while_a_channel_delivers_to_it() {
    use cairn_uri::ThreadHome;
    let db = db("thread-alias-takeover.db").await;
    seed_project(&db, "project-a").await;
    let alpha = create(&db, input("project-a", "alpha")).await.unwrap();
    let other = create(&db, input("project-a", "other")).await.unwrap();
    update(&db, rename(&alpha.id, "beta")).await.unwrap();
    let former = cairn_uri::build_thread_uri("project-a", &ThreadHome::top("alpha"));
    let current = cairn_uri::build_thread_uri("project-a", &ThreadHome::top("beta"));
    db.execute_script(format!(
        "INSERT INTO channel_conversation_binding
               (provider, conversation, target_uri, binding_kind, message_classes, bound_at)
             VALUES ('telegram', 'telegram:42', '{former}/chat', 'structural', 1, 1),
                    ('discord', 'discord:1/2', '{former}/chat', 'structural', 1, 1);"
    ))
    .await
    .unwrap();

    let refused = update(&db, rename(&other.id, "alpha"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains(&format!("former address of {current}"))
            && refused.contains("telegram:42"),
        "{refused}"
    );
    let refused = create(&db, input("project-a", "alpha"))
        .await
        .unwrap_err()
        .to_string();
    assert!(refused.contains("telegram:42"), "{refused}");
    assert_eq!(
        resolved(&db, &ThreadHome::top("alpha"))
            .await
            .unwrap()
            .thread_id,
        alpha.id
    );

    db.execute_script("DELETE FROM channel_conversation_binding WHERE provider = 'telegram';")
        .await
        .unwrap();
    let taken = update(&db, rename(&other.id, "alpha")).await.unwrap();
    assert_eq!(
        taken.took_former_address,
        Some(cairn_core_base::threads::aliases::TakenAddress {
            address: former,
            former_of: current,
        })
    );
    let now = resolved(&db, &ThreadHome::top("alpha")).await.unwrap();
    assert_eq!((now.thread_id, now.via_alias), (other.id.clone(), None));

    let collision = update(&db, rename(&other.id, "beta"))
        .await
        .unwrap_err()
        .to_string();
    assert!(collision.contains("already exists"), "{collision}");
}

#[tokio::test]
async fn a_top_level_thread_may_be_created_with_or_renamed_to_a_project_resources_name() {
    use cairn_uri::ThreadHome;
    let db = db("thread-project-nouns.db").await;
    seed_project(&db, "project-a").await;
    let topic = create(&db, input("project-a", "topic")).await.unwrap();
    for name in ["issues", "services", "roadmaps"] {
        let made = create(&db, input("project-a", name)).await.unwrap();
        assert_eq!(
            cairn_uri::build_thread_uri("project-a", &home_of(&made)),
            format!("cairn://p/project-a/t/{name}")
        );
        assert_eq!(resolve(&db, &ThreadHome::top(name)).await, Some(made.id));
    }
    update(&db, rename(&topic.id, "metrics")).await.unwrap();
    assert_eq!(
        resolve(&db, &ThreadHome::top("metrics")).await,
        Some(topic.id.clone())
    );
    for name in ["1234", "root", "t"] {
        assert!(
            create(&db, input("project-a", name)).await.is_err(),
            "{name}"
        );
        assert!(
            update(&db, rename(&topic.id, name)).await.is_err(),
            "{name}"
        );
    }
    for name in ["chat", "db", "threads", "root", "1234"] {
        assert!(
            create(&db, child("project-a", &topic, name)).await.is_err(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn child_threads_are_named_per_parent_and_one_level_deep() {
    let db = db("thread-children-names.db").await;
    seed_project(&db, "project-a").await;
    let execution = create(&db, input("project-a", "execution")).await.unwrap();
    let harness = create(&db, input("project-a", "harness")).await.unwrap();
    let top = create(&db, input("project-a", "latency")).await.unwrap();
    let under_execution = create(&db, child("project-a", &execution, "latency"))
        .await
        .unwrap();
    let under_harness = create(&db, child("project-a", &harness, "latency"))
        .await
        .unwrap();
    assert_eq!(under_execution.parent_name.as_deref(), Some("execution"));
    assert_eq!(home_of(&under_execution).path(), "execution/latency");

    let nested = |parent: &str| cairn_uri::ThreadHome::nested(parent, "latency");
    assert_eq!(
        resolve(&db, &cairn_uri::ThreadHome::top("latency")).await,
        Some(top.id)
    );
    assert_eq!(
        resolve(&db, &nested("execution")).await,
        Some(under_execution.id.clone())
    );
    assert_eq!(
        resolve(&db, &nested("harness")).await,
        Some(under_harness.id)
    );
    assert_eq!(resolve(&db, &nested("latency")).await, None);
    assert_eq!(
        resolve(&db, &cairn_uri::ThreadHome::top("execution:latency")).await,
        None
    );

    let duplicate = create(&db, child("project-a", &execution, "latency"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        duplicate.contains("already has a child thread named latency"),
        "{duplicate}"
    );
    let grandchild = create(&db, child("project-a", &under_execution, "deeper"))
        .await
        .unwrap_err()
        .to_string();
    assert!(grandchild.contains("one level deep"), "{grandchild}");
    let reserved = create(&db, child("project-a", &execution, "chat"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        reserved.contains("reserved") && reserved.contains("wakes"),
        "{reserved}"
    );
    seed_project(&db, "project-b").await;
    let elsewhere = create(&db, child("project-b", &execution, "other"))
        .await
        .unwrap_err()
        .to_string();
    assert!(elsewhere.contains("parent's project"), "{elsewhere}");
}

#[tokio::test]
async fn a_parent_closes_and_deletes_its_children_with_it() {
    let db = db("thread-children-lifecycle.db").await;
    seed_project(&db, "project-a").await;
    let parent = create(&db, input("project-a", "execution")).await.unwrap();
    let first = create(&db, child("project-a", &parent, "latency"))
        .await
        .unwrap();
    let second = create(&db, child("project-a", &parent, "throughput"))
        .await
        .unwrap();
    let status = |id: String, status| UpdateThread {
        id,
        name: None,
        jurisdiction: None,
        definition: None,
        status: Some(status),
        model: None,
    };
    use cairn_core::models::ThreadStatus::{Active, Closed};
    update(&db, status(second.id.clone(), Closed))
        .await
        .unwrap();
    let closed = update(&db, status(parent.id.clone(), Closed))
        .await
        .unwrap();
    assert_eq!(
        closed
            .closed_children
            .iter()
            .map(|(_, after)| after.name.as_str())
            .collect::<Vec<_>>(),
        vec!["latency"],
        "only the open child is closed by its parent"
    );
    let state = |id: String| {
        let db = &db;
        async move { get(db, &id).await.unwrap().unwrap().status }
    };
    assert_eq!(state(first.id.clone()).await, Closed);

    let refused = update(&db, status(first.id.clone(), Active))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("closed") && refused.contains("reopen"),
        "{refused}"
    );
    let refused = create(&db, child("project-a", &parent, "new"))
        .await
        .unwrap_err()
        .to_string();
    assert!(refused.contains("closed"), "{refused}");

    update(&db, status(parent.id.clone(), Active))
        .await
        .unwrap();
    assert_eq!(
        state(first.id.clone()).await,
        Closed,
        "reopening the parent leaves children closed"
    );
    update(&db, status(first.id.clone(), Active)).await.unwrap();
    assert_eq!(state(first.id.clone()).await, Active);

    let _ = delete(
        &db,
        &cairn_core_base::services::testing::CapturingEmitter::default(),
        &std::sync::Arc::default(),
        &parent.id,
        "device",
    )
    .await
    .unwrap();
    for id in [parent.id, first.id, second.id] {
        assert!(
            get(&db, &id).await.unwrap().is_none(),
            "{id} survives its parent"
        );
    }
}

#[tokio::test]
async fn a_refused_parent_deletion_leaves_its_children_and_their_records() {
    let db = db("thread-children-refused-delete.db").await;
    seed_project(&db, "project-a").await;
    let parent = create(&db, input("project-a", "execution")).await.unwrap();
    let child = create(&db, child("project-a", &parent, "latency"))
        .await
        .unwrap();
    db.execute_script(format!(
        "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, status, verdict,
                                 answered_at, origin, proposer_principal_json, created_at, updated_at)
               VALUES ('tn-1', 'project-a', 1, '{parent}', 'Answered.', 'approved', 'yes', 1, 'standing', '{{}}', 1, 1);
             INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
               VALUES ('child-message', 'thread', '{child}', 'system', 'hello', 1);",
        parent = parent.id,
        child = child.id,
    ))
    .await
    .unwrap();
    let child_session = session_job_id(&db, &child.id).await.unwrap();
    assert!(child_session.is_some());

    let refused = delete(
        &db,
        &cairn_core_base::services::testing::CapturingEmitter::default(),
        &std::sync::Arc::default(),
        &parent.id,
        "device",
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(refused.contains("close the thread instead"), "{refused}");
    assert!(get(&db, &parent.id).await.unwrap().is_some());
    assert!(get(&db, &child.id).await.unwrap().is_some());
    assert_eq!(session_job_id(&db, &child.id).await.unwrap(), child_session);
    let messages = db
        .query_opt_text(
            "SELECT id FROM messages WHERE channel_type = 'thread' AND channel_id = ?1",
            (child.id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(messages.as_deref(), Some("child-message"));
}

#[tokio::test]
async fn a_child_created_during_its_parents_deletion_is_never_orphaned() {
    let db = db("thread-children-delete-race.db").await;
    seed_project(&db, "project-a").await;
    for round in 0..8 {
        let parent = create(&db, input("project-a", &format!("parent-{round}")))
            .await
            .unwrap();
        let existing = create(&db, child("project-a", &parent, "existing"))
            .await
            .unwrap();
        let emitter = cairn_core_base::services::testing::CapturingEmitter::default();
        let process_state = std::sync::Arc::default();
        let (created, deleted) = tokio::join!(
            create(&db, child("project-a", &parent, "racer")),
            delete(&db, &emitter, &process_state, &parent.id, "device"),
        );
        let orphans = db
            .query_opt_text(
                "SELECT id FROM threads WHERE parent_thread_id IS NOT NULL
                       AND parent_thread_id NOT IN (SELECT id FROM threads)",
                (),
            )
            .await
            .unwrap();
        assert_eq!(orphans, None, "round {round}: an orphaned child");
        let parent_left = get(&db, &parent.id).await.unwrap().is_some();
        let existing_left = get(&db, &existing.id).await.unwrap().is_some();
        assert_eq!(
            parent_left, existing_left,
            "round {round}: the subtree was partly deleted"
        );
        assert_eq!(parent_left, deleted.is_err(), "round {round}");
        if let Ok(racer) = created {
            assert_eq!(
                get(&db, &racer.id).await.unwrap().is_some(),
                parent_left,
                "round {round}: the created child outlived or predeceased its parent"
            );
        }
    }
}

fn input(project_id: &str, name: &str) -> CreateThread {
    CreateThread {
        name: Some(name.into()),
        ..unnamed(project_id)
    }
}

fn unnamed(project_id: &str) -> CreateThread {
    CreateThread {
        parent_thread_id: None,
        project_id: project_id.into(),
        name: None,
        jurisdiction: Some("Own this topic".into()),
        definition: None,
        model: None,
    }
}

#[tokio::test]
async fn creation_writes_the_record_in_the_threads_own_transaction_and_no_file() {
    let db = db("thread-eager-database.db").await;
    seed_project(&db, "project-a").await;

    let thread = create(&db, input("project-a", "roadmap")).await.unwrap();
    cairn_core_base::threads::db_store::require_record(&db, &thread.id)
        .await
        .unwrap();
    let intent = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM thread_intent WHERE thread_id = ?1 AND updated_at IS NULL",
            (thread.id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(intent, Some(1));
    assert!(!cairn_core_base::threads::store::store_path(&thread.id).exists());
}

#[tokio::test]
async fn deleting_a_thread_drops_its_tables_and_leaves_another_threads_alone() {
    let db = std::sync::Arc::new(db("thread-delete-tables.db").await);
    seed_project(&db, "project-a").await;
    let doomed = create(&db, input("project-a", "doomed")).await.unwrap();
    let nested = create(&db, child("project-a", &doomed, "nested"))
        .await
        .unwrap();
    let kept = create(&db, input("project-a", "kept")).await.unwrap();
    for thread in [&doomed, &nested, &kept] {
        cairn_core_base::threads::db_store::ThreadStore::open(&db, &thread.id)
            .await
            .unwrap()
            .execute_script(
                "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT);
                     CREATE INDEX by_body ON notes(body);
                     INSERT INTO notes(body) VALUES ('mine');
                     INSERT INTO journal(kind, note) VALUES ('event', 'mine');",
            )
            .await
            .unwrap();
    }
    let _ = delete(
        &db,
        &cairn_core_base::services::testing::CapturingEmitter::new(),
        &std::sync::Arc::default(),
        &doomed.id,
        "device",
    )
    .await
    .unwrap();
    let count = |sql: &'static str| {
        let db = db.clone();
        async move { db.query_opt_i64(sql, ()).await.unwrap() }
    };
    assert_eq!(
        count("SELECT COUNT(*) FROM sqlite_schema WHERE name GLOB 'thread_obj_[0-9]*'").await,
        Some(2)
    );
    assert_eq!(count("SELECT COUNT(*) FROM thread_objects").await, Some(2));
    assert_eq!(
        count("SELECT COUNT(*) FROM thread_object_drops").await,
        Some(0)
    );
    assert_eq!(count("SELECT COUNT(*) FROM thread_journal").await, Some(1));
    let store = cairn_core_base::threads::db_store::ThreadStore::open(&db, &kept.id)
        .await
        .unwrap();
    assert_eq!(
        store
            .query_opt_text("SELECT body FROM notes", ())
            .await
            .unwrap()
            .as_deref(),
        Some("mine")
    );
}

#[tokio::test]
async fn an_absent_name_allocates_a_project_scoped_placeholder() {
    let db = db("thread-placeholder-allocation.db").await;
    seed_project(&db, "project-a").await;
    seed_project(&db, "project-b").await;

    create(&db, unnamed("project-a")).await.unwrap();
    create(&db, unnamed("project-a")).await.unwrap();
    assert_eq!(
        create(&db, unnamed("project-b")).await.unwrap().name,
        "thread-1"
    );

    assert_eq!(
        create(&db, input("project-a", "roadmap"))
            .await
            .unwrap()
            .name,
        "roadmap"
    );
    assert!(create(&db, input("project-a", "Roadmap")).await.is_err());
    create(&db, input("project-a", "roadmap"))
        .await
        .unwrap_err();
}

#[tokio::test]
async fn allocation_advances_past_the_highest_placeholder_and_ignores_lookalikes() {
    let db = db("thread-placeholder-max.db").await;
    seed_project(&db, "project-a").await;

    create(&db, input("project-a", "thread-41")).await.unwrap();
    create(&db, input("project-a", "thread-safety"))
        .await
        .unwrap();
    create(&db, input("project-a", "thread-9-notes"))
        .await
        .unwrap();
    assert_eq!(
        create(&db, unnamed("project-a")).await.unwrap().name,
        "thread-42"
    );
}

#[tokio::test]
async fn a_vacated_placeholder_is_never_reissued() {
    let db = db("thread-placeholder-durability.db").await;
    seed_project(&db, "project-a").await;

    let renamed = create(&db, unnamed("project-a")).await.unwrap();
    assert_eq!(renamed.name, "thread-1");
    update(
        &db,
        UpdateThread {
            id: renamed.id.clone(),
            name: Some("placement".into()),
            jurisdiction: None,
            definition: None,
            status: None,
            model: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        create(&db, unnamed("project-a")).await.unwrap().name,
        "thread-2",
        "renaming off thread-1 does not return that address to the pool"
    );

    let deleted = create(&db, unnamed("project-a")).await.unwrap();
    assert_eq!(deleted.name, "thread-3");
    let _ = delete(
        &db,
        &cairn_core_base::services::testing::CapturingEmitter::new(),
        &std::sync::Arc::default(),
        &deleted.id,
        "test-device",
    )
    .await
    .unwrap();
    assert_eq!(
        create(&db, unnamed("project-a")).await.unwrap().name,
        "thread-4",
        "deleting the newest thread does not reissue its address either"
    );
}

#[tokio::test]
async fn concurrent_unnamed_creates_allocate_a_contiguous_unique_run() {
    let db = std::sync::Arc::new(db("thread-placeholder-concurrent.db").await);
    seed_project(&db, "project-a").await;

    const LAUNCHES: usize = 8;
    let mut handles = Vec::new();
    for _ in 0..LAUNCHES {
        let db = db.clone();
        handles.push(cairn_common::task::spawn(async move {
            create(&db, unnamed("project-a")).await
        }));
    }
    let mut names = Vec::new();
    for handle in handles {
        names.push(
            handle
                .await
                .unwrap()
                .expect("every launch gets an address")
                .name,
        );
    }
    names.sort();
    names.dedup();
    let mut expected: Vec<String> = (1..=LAUNCHES).map(|n| format!("thread-{n}")).collect();
    expected.sort();
    assert_eq!(names, expected, "one contiguous run of unique placeholders");

    let sessions = db
        .query_one(
            format!(
                "SELECT COUNT(*) FROM sessions s JOIN jobs j ON j.id = s.job_id
                     WHERE j.thread_id IS NOT NULL AND {}",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        sessions, LAUNCHES as i64,
        "each allocated thread has one session"
    );
}

#[tokio::test]
async fn create_rolls_back_the_thread_row_when_session_establishment_fails() {
    let db = db("thread-create-atomicity.db").await;
    seed_project(&db, "project-a").await;

    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("ALTER TABLE sessions RENAME TO sessions_hidden", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let refused = create(&db, input("project-a", "roadmap")).await;
    assert!(refused.is_err(), "creation must fail without sessions");
    let leftover = db
        .query_one("SELECT COUNT(*) FROM threads", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(leftover, 0, "a failed create must leave no thread row");

    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("ALTER TABLE sessions_hidden RENAME TO sessions", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let thread = create(&db, input("project-a", "roadmap")).await.unwrap();
    let sessions = db
        .query_one(
            "SELECT COUNT(*) FROM sessions s JOIN jobs j ON j.id = s.job_id WHERE j.thread_id = ?1",
            params![thread.id],
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(sessions, 1, "retry creates thread and session together");
}

#[tokio::test]
async fn a_rolled_back_create_does_not_consume_the_allocated_suffix() {
    let db = db("thread-placeholder-rollback.db").await;
    seed_project(&db, "project-a").await;

    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("ALTER TABLE sessions RENAME TO sessions_hidden", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert!(create(&db, unnamed("project-a")).await.is_err());
    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("ALTER TABLE sessions_hidden RENAME TO sessions", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    assert_eq!(
        create(&db, unnamed("project-a")).await.unwrap().name,
        "thread-1",
        "the uncommitted suffix is still free"
    );
}

#[tokio::test]
async fn crud_roundtrip_and_project_scoped_uniqueness() {
    let db = db("thread-crud-roundtrip.db").await;
    seed_project(&db, "project-a").await;
    seed_project(&db, "project-b").await;

    let created = create(&db, input("project-a", "roadmap")).await.unwrap();
    let first_job = cairn_core::threads::ensure_thread_session(&db, &created.id)
        .await
        .unwrap();
    let second_job = cairn_core::threads::ensure_thread_session(&db, &created.id)
        .await
        .unwrap();
    assert_eq!(first_job, second_job, "a live thread session is reused");
    let shape: (Option<String>, Option<String>, Option<String>, String, String) = db
        .query_one(
            "SELECT execution_id, issue_id, thread_id, node_name, agent_config_id FROM jobs WHERE id = ?1",
            params![first_job],
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?, row.text(3)?, row.text(4)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        shape,
        (
            None,
            None,
            Some(created.id.clone()),
            "thread".into(),
            "thread".into()
        )
    );
    assert_eq!(get(&db, &created.id).await.unwrap(), Some(created.clone()));
    assert_eq!(list(&db, "project-a").await.unwrap(), vec![created]);
    assert!(create(&db, input("project-b", "roadmap")).await.is_ok());
}

#[tokio::test]
async fn reopening_rebuilds_the_derived_trigger_index_from_the_stored_definition() {
    let db = db("thread-reopen-triggers.db").await;
    seed_project(&db, "project-a").await;
    let thread = create(&db, input("project-a", "roadmap")).await.unwrap();

    let update =
        |definition: Option<&str>, status: Option<cairn_core::models::ThreadStatus>| UpdateThread {
            id: thread.id.clone(),
            name: None,
            jurisdiction: None,
            definition: definition.map(|value| Some(value.to_string())),
            status,
            model: None,
        };
    async fn derived_count(db: &LocalDb) -> i64 {
        db.query_one(
            "SELECT COUNT(*) FROM wake_subscriptions WHERE id LIKE 'derived:thread:%'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
    }

    update_thread(
        &db,
        update(None, Some(cairn_core::models::ThreadStatus::Closed)),
    )
    .await;

    let definition = serde_json::json!({
        "agent": "thread",
        "triggers": [{
            "fact": "attention",
            "detailUri": "cairn://p/project-a/9",
            "status": ["merged", "closed", "failed"]
        }]
    })
    .to_string();
    update_thread(&db, update(Some(&definition), None)).await;
    assert_eq!(
        derived_count(&db).await,
        0,
        "a closed thread establishes nothing, so it grows no standing routes"
    );

    update_thread(
        &db,
        update(None, Some(cairn_core::models::ThreadStatus::Active)),
    )
    .await;
    assert_eq!(
        derived_count(&db).await,
        1,
        "reopening rebuilds the index from the definition written while closed"
    );
}

async fn update_thread(db: &LocalDb, input: UpdateThread) {
    update(db, input).await.unwrap();
}

#[tokio::test]
async fn create_stamps_an_explicit_model_and_backend_on_the_session_job() {
    let db = db("thread-create-model.db").await;
    seed_project(&db, "project-a").await;
    let mut create_input = input("project-a", "roadmap");
    create_input.model = Some(cairn_core::models::ModelSelection::new(
        "codex",
        "gpt-5.6-sol".into(),
    ));
    let thread = create(&db, create_input).await.unwrap();
    let stamped: (Option<String>, String) = db
        .query_one(
            format!(
                "SELECT j.model, s.backend FROM jobs j
                     JOIN sessions s ON s.job_id = j.id
                     WHERE j.thread_id = ?1 AND {}",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            params![thread.id],
            |row| Ok((row.opt_text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(stamped, (Some("gpt-5.6-sol".into()), "codex".into()));
}

#[tokio::test]
async fn update_leaves_the_session_job_model_to_the_provider_change_transition() {
    let db = db("thread-update-model.db").await;
    seed_project(&db, "project-a").await;
    let thread = create(&db, input("project-a", "roadmap")).await.unwrap();
    db.execute_script(format!(
        "INSERT INTO jobs(id, thread_id, parent_job_id, project_id, node_name, uri_segment,
                              status, model, created_at, updated_at)
             VALUES ('task-1', '{}', (SELECT id FROM jobs WHERE thread_id = '{}' AND parent_job_id IS NULL),
                     'project-a', 'Survey', 'survey', 'complete', 'sonnet', 9, 9);",
        thread.id, thread.id
    ))
    .await
    .unwrap();

    let session_model_sql = format!(
        "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
        cairn_core::threads::SESSION_JOB_SHAPE
    );
    let model_before = db
        .query_one(&session_model_sql, params![thread.id.clone()], |row| {
            row.opt_text(0)
        })
        .await
        .unwrap();

    let updated = update(
        &db,
        UpdateThread {
            id: thread.id.clone(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: None,
            model: Some(cairn_core::models::ModelSelection::new(
                "codex",
                "gpt-5.6-sol".into(),
            )),
        },
    )
    .await
    .unwrap();

    assert_eq!(
        updated.thread.name, thread.name,
        "the thread row is untouched"
    );
    assert_eq!(updated.thread.jurisdiction, thread.jurisdiction);
    let session_model = db
        .query_one(
            format!(
                "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            params![thread.id],
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        session_model, model_before,
        "the model belongs to the provider-change transition, which commits it \
             with the session swap it has to agree with; writing it here too would \
             let it survive a rotation that failed"
    );
    let task_model = db
        .query_one("SELECT model FROM jobs WHERE id = 'task-1'", (), |row| {
            row.opt_text(0)
        })
        .await
        .unwrap();
    assert_eq!(
        task_model.as_deref(),
        Some("sonnet"),
        "a spawned task keeps the model it ran with"
    );
}

#[tokio::test]
async fn delete_explicitly_removes_direct_dependents() {
    let db = db("thread-crud-delete.db").await;
    seed_project(&db, "project-a").await;
    let thread = create(&db, input("project-a", "roadmap")).await.unwrap();

    db.execute_script(format!(
        "INSERT INTO comments(id, thread_id, content, source, created_at)
             VALUES ('comment-1', '{}', 'hello', 'user', 1);
             INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
             VALUES ('message-1', 'thread', '{}', 'system', 'hello', 1);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
             VALUES ('child-1', 'project-a', 1, 'Child', '{}', 1, 1);
             INSERT INTO jobs(id, thread_id, project_id, node_name, recipe_node_id, status, created_at, updated_at)
             VALUES ('job-1', '{}', 'project-a', 'thread', 'thread', 'pending', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('run-1', 'project-a', 'job-1', 'live', 1, 1, 'resume');
             INSERT INTO sessions(id, job_id, created_at, updated_at)
             VALUES ('session-1', 'job-1', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
             VALUES ('turn-1', 'session-1', 'run-1', 'job-1', 1, 1, 1);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('event-1', 'run-1', 1, 1, 'message', '{{}}', 1, 'turn-1');
             INSERT INTO thread_compactions(job_id, generation, source_session_id, recency_start_block, source_bytes, candidate_bytes, trigger, created_at)
             VALUES ('job-1', 1, 'session-1', 0, 10, 5, 'manual', 1);
             INSERT INTO thread_compaction_entries(job_id, generation, position, source_kind, overview, content_uri, start_block, end_block)
             VALUES ('job-1', 1, 1, 'interstitial', 'summary', 'cairn://p/p/1', 0, 1);
             UPDATE jobs SET current_turn_id = 'turn-1', resume_session_id = 'session-1' WHERE id = 'job-1';",
        thread.id, thread.id, thread.id, thread.id
    ))
    .await
    .unwrap();

    db.execute(
        "INSERT INTO issue_endorsements(issue_id,principal_key,reason,since)
             VALUES ('thread-deleted-work',?1,'remember',1)",
        params![format!("thread:{}", thread.id)],
    )
    .await
    .unwrap();
    assert!(
        delete(
            &db,
            &cairn_core_base::services::testing::CapturingEmitter::new(),
            &std::sync::Arc::default(),
            &thread.id,
            "test-device",
        )
        .await
        .unwrap()
        .0
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT ended_by FROM issue_endorsements WHERE issue_id='thread-deleted-work'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("thread_deleted")
    );
    assert_eq!(db.query_one(
        "SELECT COUNT(*) FROM issue_endorsement_events WHERE issue_id='thread-deleted-work' AND action='release' AND cause='thread_deleted'", (), |row| row.i64(0),
    ).await.unwrap(), 1);
    for table in [
        "comments",
        "messages",
        "events",
        "turns",
        "sessions",
        "runs",
        "thread_compaction_entries",
        "thread_compactions",
        "jobs",
        "threads",
    ] {
        let count = db
            .query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
    let parent = db
        .query_one(
            "SELECT parent_thread_id FROM issues WHERE id = 'child-1'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(parent, None);
}
