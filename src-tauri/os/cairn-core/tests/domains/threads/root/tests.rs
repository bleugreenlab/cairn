use cairn_core::models::{CreateThread, Thread, ThreadStatus, UpdateThread};
use cairn_core::threads::crud;
use cairn_core::threads::root::{self, RootSource};
use cairn_core_base::storage::{migrated_test_db, LocalDb, RowExt};

const PROJECT: &str = "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
     VALUES ('p', 'default', 'P', 'proj', '/tmp/p', 1, 1), ('q', 'default', 'Q', 'other', '/tmp/q', 1, 1);";

async fn seeded(name: &str) -> LocalDb {
    let db = migrated_test_db(name).await;
    db.execute_script(PROJECT).await.unwrap();
    db
}

fn input(project: &str, name: &str, parent: Option<&str>) -> CreateThread {
    CreateThread {
        project_id: project.into(),
        name: Some(name.into()),
        jurisdiction: None,
        definition: None,
        model: None,
        parent_thread_id: parent.map(str::to_string),
    }
}

async fn thread(db: &LocalDb, project: &str, name: &str) -> Thread {
    crud::create(db, input(project, name, None)).await.unwrap()
}

fn edit(id: &str) -> UpdateThread {
    UpdateThread {
        id: id.into(),
        name: None,
        jurisdiction: None,
        definition: None,
        status: None,
        model: None,
    }
}

fn fresh(declined: &[&Thread]) -> RootSource {
    RootSource::Fresh {
        declined: declined.iter().map(|thread| thread.id.clone()).collect(),
    }
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql.to_string(), ())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn the_root_thread_keeps_its_name_place_and_life_and_no_other_thread_takes_them() {
    let db = seeded("root-guards.db").await;
    let general = thread(&db, "p", "general").await;
    let root = root::initialize(&db, "p", fresh(&[&general]))
        .await
        .unwrap()
        .thread;
    assert!(root.is_root && root.parent_thread_id.is_none());
    assert!(!general.is_root);

    for refused in [
        crud::create(&db, input("p", "root", None)).await,
        crud::create(&db, input("p", "root", Some(&general.id))).await,
        crud::create(&db, input("q", "root", None)).await,
    ] {
        let error = refused.unwrap_err().to_string();
        assert!(error.contains("reserved"), "{error}");
    }
    let error = crud::create(&db, input("p", "latency", Some(&root.id)))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("takes no child threads"), "{error}");

    for (change, expected) in [
        (
            UpdateThread {
                name: Some("home-chat".into()),
                ..edit(&root.id)
            },
            "cannot be renamed",
        ),
        (
            UpdateThread {
                status: Some(ThreadStatus::Closed),
                ..edit(&root.id)
            },
            "cannot be closed",
        ),
        (
            UpdateThread {
                name: Some("root".into()),
                ..edit(&general.id)
            },
            "reserved",
        ),
    ] {
        let error = crud::update(&db, change).await.unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }
    let charter = crud::update(
        &db,
        UpdateThread {
            jurisdiction: Some(Some("Everything at once".into())),
            ..edit(&root.id)
        },
    )
    .await
    .unwrap();
    assert!(charter.thread.is_root);
    assert_eq!(
        charter.thread.jurisdiction.as_deref(),
        Some("Everything at once")
    );

    let listed = cairn_core_base::threads::queries::list(&db, "p")
        .await
        .unwrap();
    let roots: Vec<_> = listed
        .iter()
        .filter(|thread| thread.is_root)
        .map(|thread| thread.id.as_str())
        .collect();
    assert_eq!(roots, [root.id.as_str()]);
    assert_eq!(
        serde_json::to_value(&root).unwrap()["isRoot"],
        serde_json::json!(true)
    );
}

#[tokio::test]
async fn a_project_without_a_root_lists_its_active_general_and_main_threads() {
    let db = seeded("root-state.db").await;
    assert!(root::state(&db, "p").await.unwrap().candidates.is_empty());
    assert!(root::state(&db, "absent").await.is_err());

    let main = thread(&db, "p", "main").await;
    let general = thread(&db, "p", "general").await;
    let design = thread(&db, "p", "design").await;
    crud::create(&db, input("p", "main", Some(&design.id)))
        .await
        .unwrap();
    let state = root::state(&db, "p").await.unwrap();
    assert!(state.root.is_none());
    let ids: Vec<_> = state.candidates.iter().map(|found| &found.id).collect();
    assert_eq!(ids, [&general.id, &main.id]);
    assert_eq!(
        serde_json::to_value(&state).unwrap()["candidates"][0],
        serde_json::json!({
            "id": general.id, "name": "general", "updatedAt": general.updated_at
        })
    );

    crud::update(
        &db,
        UpdateThread {
            status: Some(ThreadStatus::Closed),
            ..edit(&main.id)
        },
    )
    .await
    .unwrap();
    let other = thread(&db, "q", "general").await;
    assert_eq!(root::state(&db, "p").await.unwrap().candidates.len(), 1);
    for thread_id in [main.id, design.id, other.id, "absent".to_string()] {
        let error = root::initialize(&db, "p", RootSource::Migrate { thread_id })
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("general or main"), "{error}");
    }
    assert!(root::find(&db, "p").await.unwrap().is_none());

    let error = root::initialize(&db, "p", fresh(&[]))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("active general thread"), "{error}");
    assert!(root::find(&db, "p").await.unwrap().is_none());

    root::initialize(&db, "p", fresh(&[&general]))
        .await
        .unwrap();
    let state = root::state(&db, "p").await.unwrap();
    assert!(state.root.is_some_and(|root| root.is_root));
    assert!(state.candidates.is_empty());
}

async fn record_of(db: &LocalDb, thread_id: &str) -> Vec<String> {
    let mut rows = Vec::new();
    for sql in [
        "SELECT json_array(name, status, parent_thread_id, updated_at, hierarchy_revision) FROM threads WHERE id = ?1",
        "SELECT json_array(current_intent, working, updated_at) FROM thread_intent WHERE thread_id = ?1",
        "SELECT json_array(id, kind, note, refs, resolution) FROM thread_journal WHERE thread_id = ?1 ORDER BY id",
        "SELECT json_array(id, line, ref, until) FROM thread_headlines WHERE thread_id = ?1 ORDER BY id",
        "SELECT json_array(id, content) FROM messages WHERE channel_id = ?1 ORDER BY id",
    ] {
        rows.extend(
            db.query_all(sql, (thread_id.to_string(),), |row| row.text(0))
                .await
                .unwrap(),
        );
    }
    rows
}

#[tokio::test]
async fn a_digest_carries_the_record_and_leaves_the_source_and_its_chat_alone() {
    let db = seeded("root-digest.db").await;
    let general = thread(&db, "p", "general").await;
    let session = crud::session_job_id(&db, &general.id)
        .await
        .unwrap()
        .unwrap();
    let id = &general.id;
    db.execute_script(format!(
        "UPDATE thread_intent SET current_intent = 'Ship the reader', working = 'Waiting on review of the parser' WHERE thread_id = '{id}';
         INSERT INTO thread_journal(thread_id, id, kind, note) VALUES
           ('{id}', 1, 'watch', 'Lease renewals'), ('{id}', 2, 'queue', 'Already handled'),
           ('{id}', 3, 'decision', 'Chose leases');
         UPDATE thread_journal SET resolution = 'done' WHERE thread_id = '{id}' AND id = 2;
         INSERT INTO thread_headlines(thread_id, id, ts, line, ref, until) VALUES
           ('{id}', 1, '2020-01-01T00:00:00Z', 'Long gone', 'cairn://p/proj/1', '2020-01-02T00:00:00Z'),
           ('{id}', 2, '2020-01-01T00:00:00Z', 'Parser landed', 'cairn://p/proj/2', '2999-01-01T00:00:00Z');
         INSERT INTO thread_eras(job_id, seq, start_block, end_block, started_at, ended_at, summary, summary_status, minted_generation, created_at) VALUES
           ('{session}', 1, 0, 9, 1, 2, 'The first era', 'generated', 1, 3),
           ('{session}', 2, 10, 19, 3, 4, 'The second era', 'generated', 1, 5);
         INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
           VALUES ('m1', 'thread', '{id}', 'operator', 'RAW CHAT TURN', 1);"
    ))
    .await
    .unwrap();
    let before = record_of(&db, id).await;

    let started = root::initialize(
        &db,
        "p",
        RootSource::Migrate {
            thread_id: id.clone(),
        },
    )
    .await
    .unwrap();
    assert!(started.created);
    assert_eq!(record_of(&db, id).await, before);

    let root_id = &started.thread.id;
    assert_eq!(
        db.query_opt_text(
            "SELECT current_intent FROM thread_intent WHERE thread_id = ?1",
            (root_id.clone(),),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("Ship the reader")
    );
    let entries = db
        .query_all(
            "SELECT kind, note FROM thread_journal WHERE thread_id = ?1",
            (root_id.clone(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    let [(kind, note)] = entries.as_slice() else {
        panic!("one digest entry: {entries:?}");
    };
    assert_eq!(kind, "reference", "the source still owns its open items");
    for carried in [
        "Waiting on review of the parser",
        "Lease renewals",
        "cairn://p/proj/t/general/db/journal/1",
        "Parser landed",
        "The second era",
    ] {
        assert!(note.contains(carried), "{carried} is missing: {note}");
    }
    for left in [
        "RAW CHAT TURN",
        "Already handled",
        "Long gone",
        "The first era",
    ] {
        assert!(!note.contains(left), "{left} came along: {note}");
    }
    for table in [
        format!("messages WHERE channel_id = '{root_id}'"),
        format!("runs r JOIN jobs j ON j.id = r.job_id WHERE j.thread_id = '{root_id}'"),
    ] {
        assert_eq!(
            count(&db, &format!("SELECT count(*) FROM {table}")).await,
            0
        );
    }

    let again = root::initialize(&db, "p", fresh(&[])).await.unwrap();
    assert!(!again.created);
    assert_eq!(&again.thread.id, root_id);
}

#[test]
fn racing_starts_leave_one_root_with_one_digest() {
    let runtime = cairn_core_base::storage::race_runtime();
    let db = runtime.block_on(migrated_test_db("root-race.db"));
    for round in 0..20 {
        let project = format!("p{round}");
        let source = runtime.block_on(async {
            db.execute_script(format!(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('{project}', 'default', 'P', 'proj{round}', '/tmp/p', 1, 1);"
            ))
            .await
            .unwrap();
            thread(&db, &project, "general").await.id
        });
        let (rt, db, project) = (&runtime, &db, project.as_str());
        let started = cairn_core_base::storage::race_on_threads((0..2).map(|_| {
            let thread_id = source.clone();
            move || {
                rt.block_on(root::initialize(
                    db,
                    project,
                    RootSource::Migrate { thread_id },
                ))
                .unwrap()
            }
        }));
        assert_eq!(
            started.iter().filter(|start| start.created).count(),
            1,
            "round {round}"
        );
        assert_eq!(started[0].thread.id, started[1].thread.id);
        assert_eq!(
            runtime.block_on(count(
                db,
                &format!(
                    "SELECT count(*) FROM thread_journal j JOIN threads t ON t.id = j.thread_id
                      WHERE t.project_id = '{project}'"
                )
            )),
            1,
            "round {round}"
        );
    }
}
