use std::collections::BTreeSet;

use super::*;

fn thread_addresses_migration() -> super::Migration {
    TURSO_MIGRATIONS[migration_position("thread_addresses_under_t")]
}

#[test]
fn the_thread_address_migration_spells_out_the_closed_name_list() {
    let sql = thread_addresses_migration().sql();
    let (_, list) = sql.split_once("(name) VALUES").unwrap();
    let (list, _) = list.split_once(';').unwrap();
    let listed: BTreeSet<&str> = list.split('\'').skip(1).step_by(2).collect();
    assert_eq!(
        listed,
        cairn_uri::thread_name::NAMES_NEVER_FLAT_THREADS
            .iter()
            .copied()
            .collect()
    );
}

#[tokio::test]
async fn the_thread_address_migration_marks_threads_and_nothing_else() {
    let db = crate::storage::migrated_test_db("thread-address-rule.db").await;
    let rewritten = [
        ("cairn://p/cairn/general", "cairn://p/cairn/t/general"),
        (
            "cairn://p/CAIRN/general/latency/chat?offset=1",
            "cairn://p/cairn/t/general/latency/chat?offset=1",
        ),
        ("cairn://p/cairn/root", "cairn://p/cairn/t/root"),
        (
            "message:9f:cairn://p/cairn/devops",
            "message:9f:cairn://p/cairn/t/devops",
        ),
        (
            "cairn://p/cairn/devops:event:12",
            "cairn://p/cairn/t/devops:event:12",
        ),
    ];
    // WHY: the project noun `channels` came after this migration, so the grammar now reads
    // these as the project's. Every row the migration met was written for the thread.
    let claimed_since = [
        (
            "message:9f:cairn://p/cairn/channels",
            "message:9f:cairn://p/cairn/t/channels",
        ),
        (
            "cairn://p/cairn/channels:event:12",
            "cairn://p/cairn/t/channels:event:12",
        ),
    ];
    let kept = [
        "cairn://p/cairn",
        "cairn://p/cairn/42/1/builder/task/x",
        "cairn://p/cairn/issues",
        "cairn://p/cairn/camps/base",
        "cairn://p/cairn/check-requests/7",
        "cairn://p/cairn/t/issues",
        "cairn://p/cairn/t/general/pages/board",
        "cairn://p/cairn/Not_A_Name",
        "cairn://p/cairn?next=a/b",
        "cairn://posts/3",
    ];
    // WHY: a twin already under `t` keeps its row, and the flat one stays readable.
    let twin = ["cairn://p/cairn/twin", "cairn://p/cairn/t/twin"];
    for uri in rewritten
        .iter()
        .chain(&claimed_since)
        .map(|(old, _)| *old)
        .chain(kept)
        .chain(twin)
    {
        db.execute(
            "INSERT INTO resource_embeddings(uri, embedding, model, dims, created_at, updated_at)
                 VALUES (?1, x'00', 'm', 1, 1, 1)",
            (uri,),
        )
        .await
        .unwrap();
        assert!(
            rewritten
                .iter()
                .all(|(old, new)| *old != uri || cairn_uri::canonicalize_uri_identity(old) == *new),
            "the migration and the grammar disagree on {uri}"
        );
    }
    db.execute_batch(thread_addresses_migration().sql())
        .await
        .unwrap();
    let stored: BTreeSet<String> = db
        .query_all("SELECT uri FROM resource_embeddings", (), |row| row.text(0))
        .await
        .unwrap()
        .into_iter()
        .collect();
    let expected: BTreeSet<String> = rewritten
        .iter()
        .chain(&claimed_since)
        .map(|(_, new)| *new)
        .chain(kept)
        .chain(twin)
        .map(str::to_string)
        .collect();
    assert_eq!(stored, expected);
}

#[tokio::test]
async fn shared_thread_records_preserve_thread_local_behavior() {
    use cairn_uri::{CairnResource, ThreadHome};

    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-records.db"))
        .await
        .unwrap();
    let (before, tail) = TURSO_MIGRATIONS.split_at(
        TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "thread_records")
            .unwrap(),
    );
    MigrationRunner::new(before.to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','alpha','/tmp/alpha',1,1),
                      ('q','default','Q','beta','/tmp/beta',1,1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('parent','p','parent',1,1), ('other','q','probe',1,1);
             INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES ('child','p','probe','parent',1,1);",
    )
    .await
    .unwrap();
    MigrationRunner::new(vec![tail[0]]).run(&db).await.unwrap();

    for (thread_id, project, home) in [
        ("parent", "alpha", ThreadHome::top("parent")),
        ("child", "alpha", ThreadHome::nested("parent", "probe")),
        ("other", "beta", ThreadHome::top("probe")),
    ] {
        let expected = CairnResource::ThreadDb {
            project: project.into(),
            home,
        }
        .to_uri();
        let actual = db
            .query_opt_text(
                "SELECT db_root FROM thread_db_roots WHERE thread_id = ?1 AND project = ?2",
                crate::turso::params![thread_id, project],
            )
            .await
            .unwrap();
        // WHY: this migration predates the `t` segment; a later one redefines the view.
        assert_eq!(actual, Some(expected.replace("/t/", "/")));
    }

    let tables = [
        "thread_intent",
        "thread_journal",
        "thread_headlines",
        "thread_grant_writes",
        "thread_objects",
    ];
    for table in tables {
        let sql = format!("SELECT count(*) FROM {table}");
        assert_eq!(
            db.query_opt_i64(&sql, ()).await.unwrap(),
            Some(0),
            "{table}"
        );
    }

    db.execute_script(
        "INSERT INTO thread_intent(thread_id, id) VALUES ('child',1), ('other',1);
             INSERT INTO thread_journal(thread_id,id,kind,note)
               VALUES ('child',1,'watch','child watch'), ('other',1,'watch','other watch');
             UPDATE thread_intent SET current_intent='changed' WHERE thread_id='child' AND id=1;
             UPDATE thread_journal SET resolution='done' WHERE thread_id='child' AND id=1;
             INSERT INTO thread_headlines(thread_id,id,ts,line,ref,until)
               VALUES ('child',1,'2026-01-01T00:00:00Z','retired','https://example.org','2026-01-01T00:00:00Z');
             WITH RECURSIVE ids(n) AS (SELECT 2 UNION ALL SELECT n+1 FROM ids WHERE n<11)
               INSERT INTO thread_headlines(thread_id,id,line,ref,until)
                 SELECT 'child',n,'live','https://example.org','9999-01-01T00:00:00Z' FROM ids;
             INSERT INTO thread_headlines(thread_id,id,line,ref)
               VALUES ('other',1,'other','https://example.org');
             INSERT INTO thread_grant_writes(thread_id,id,grant_id,issue,node,table_name,action,changed)
               VALUES ('child',1,'g','i','node','journal','update',1),
                      ('other',1,'g','i','node','journal','update',1);
             INSERT INTO thread_objects(thread_id,kind,name)
               VALUES ('child','table','Notes'), ('other','table','notes');",
    )
    .await
    .unwrap();

    for sql in [
        "SELECT count(*) FROM thread_intent WHERE thread_id='child' AND updated_at IS NOT NULL",
        "SELECT count(*) FROM thread_intent WHERE thread_id='other' AND updated_at IS NULL",
        "SELECT count(*) FROM thread_journal WHERE thread_id='child' AND resolved_at IS NOT NULL",
        "SELECT count(*) FROM thread_journal WHERE thread_id='other' AND resolved_at IS NULL",
        "SELECT count(*) FROM thread_objects WHERE thread_id='child' AND name='NOTES'",
    ] {
        assert_eq!(query_i64(&db, sql).await.unwrap(), 1, "{sql}");
    }

    for (sql, message) in [
        (
            "DELETE FROM thread_intent WHERE thread_id='child'",
            "intent is one row: patch cairn:~/db/intent/1 instead",
        ),
        (
            "INSERT INTO thread_headlines(thread_id,id,line,ref)
                VALUES ('child',12,'one too many','https://example.org')",
            "10 headlines are live: retire one with patch cairn:~/db/headlines/<id> {retire:true}",
        ),
        (
            "UPDATE thread_headlines SET ref='cairn:~/db' WHERE thread_id='other'",
            "a headline ref is one canonical link",
        ),
        (
            "UPDATE thread_headlines SET until='tomorrow' WHERE thread_id='other'",
            "a headline until is UTC to the second",
        ),
        (
            "INSERT INTO thread_objects(thread_id,kind,name) VALUES ('child','view','notes')",
            "UNIQUE constraint failed",
        ),
    ] {
        let error = db.execute_script(sql).await.unwrap_err();
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }

    let allocate_index = "INSERT INTO thread_objects(thread_id,kind,name,of_table)
            SELECT thread_id,'index','note_order',n FROM thread_objects
            WHERE thread_id='child' AND kind='table'";
    db.execute_script(allocate_index).await.unwrap();
    let index_number = query_i64(&db, "SELECT n FROM thread_objects WHERE kind='index'")
        .await
        .unwrap();
    db.execute_script("DELETE FROM thread_objects WHERE kind='index'")
        .await
        .unwrap();
    db.execute_script(allocate_index).await.unwrap();
    let replacement = query_i64(
        &db,
        "SELECT attached.n FROM thread_objects attached
             JOIN thread_objects owner ON owner.n=attached.of_table
             WHERE owner.name='Notes' AND owner.thread_id='child' AND attached.kind='index'",
    )
    .await
    .unwrap();
    assert!(replacement > index_number);

    let error = db
        .execute_script("DELETE FROM threads WHERE id='child'")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("FOREIGN KEY"), "{error}");
    db.execute_script(
        "DELETE FROM thread_objects WHERE thread_id='child';
             DELETE FROM threads WHERE id='child';",
    )
    .await
    .unwrap();
    for table in tables {
        for (owner, expected) in [("child", 0), ("other", 1)] {
            let sql = format!("SELECT count(*) FROM {table} WHERE thread_id=?1");
            assert_eq!(
                db.query_opt_i64(&sql, crate::turso::params![owner])
                    .await
                    .unwrap(),
                Some(expected),
                "{table}: {owner}",
            );
        }
    }
}

#[tokio::test]
async fn migrates_issue_backed_threads_to_first_class_ownership() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-cutover.turso.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.version != "0157")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','CAIRN','/tmp/cairn',1,1);
            INSERT INTO issues(id,project_id,number,title,status,kind,created_at,updated_at)
              VALUES('thread','p',3404,'General','active','thread',2,3);
            INSERT INTO issues(id,project_id,number,title,status,kind,created_at,updated_at)
              VALUES('fake','p',3443,'Settings','closed','issue',2,3);
            INSERT INTO issues(id,project_id,number,title,parent_issue_id,kind,created_at,updated_at)
              VALUES('child','p',4000,'Child','thread','issue',2,3);
            INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
              VALUES('exec','build','thread','p','running',4,1);
            INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at)
              VALUES('job','exec','thread','p','builder','running',4,4);
            INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
              VALUES('run','thread','p','job','running',4,4);
            INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
              VALUES('message','issue','CAIRN/3404','user','hello',5);
            INSERT INTO comments(id,issue_id,content,source,created_at)
              VALUES('comment','thread','note','user',5);
            INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at)
              VALUES('label','default','thread','#000000',5,5);
            INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES('thread','label',5);
            INSERT INTO issue_workspaces(issue_id,execution_id,surface,layout_json,schema_version,updated_at,revision)
              VALUES('thread','exec','desktop','{}',1,5,1);
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![
        TURSO_MIGRATIONS[migration_position("migrate_issue_threads")],
    ])
    .run(&db)
    .await
    .unwrap();

    assert_eq!(
        query_text(&db, "SELECT name FROM threads WHERE id='thread'")
            .await
            .unwrap(),
        "general"
    );
    assert_eq!(
        query_text(&db, "SELECT status FROM threads WHERE id='fake'")
            .await
            .unwrap(),
        "closed"
    );
    assert_eq!(
        query_text(&db, "SELECT thread_id FROM jobs WHERE id='job'")
            .await
            .unwrap(),
        "thread"
    );
    assert_eq!(
        query_text(&db, "SELECT channel_id FROM messages WHERE id='message'")
            .await
            .unwrap(),
        "thread"
    );
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM jobs WHERE id='job' AND issue_id IS NULL AND execution_id IS NULL").await.unwrap(), 1);
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM runs WHERE id='run' AND issue_id IS NULL"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        query_text(&db, "SELECT channel_type FROM messages WHERE id='message'")
            .await
            .unwrap(),
        "thread"
    );
    assert_eq!(
        query_text(&db, "SELECT thread_id FROM comments WHERE id='comment'")
            .await
            .unwrap(),
        "thread"
    );
    assert_eq!(
        query_text(&db, "SELECT parent_thread_id FROM issues WHERE id='child'")
            .await
            .unwrap(),
        "thread"
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM executions WHERE id='exec'")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM issues WHERE id IN ('thread','fake')"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM issue_labels WHERE issue_id='thread'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('issues') WHERE name='kind'"
        )
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn backfills_thread_ownership_onto_children_of_thread_jobs() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-child-backfill.turso.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.version != "0167")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','CAIRN','/tmp/cairn',1,1);
            INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
              VALUES('t','p','general','active','none',1,1);
            INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('session','t','p','idle','thread','Thread',1,1);
            INSERT INTO jobs(id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('task','session','p','complete','survey','Survey',2,2);
            INSERT INTO jobs(id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('subtask','task','p','complete','probe','Probe',3,3);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
              VALUES('i','p',1,'Work','active',1,1);
            INSERT INTO jobs(id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('builder','i','p','running','builder','Builder',1,1);
            INSERT INTO jobs(id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('issue-task','builder','i','p','complete','explore','Explore',2,2);
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![
        TURSO_MIGRATIONS[migration_position("inherit_thread_id_for_child_jobs")],
    ])
    .run(&db)
    .await
    .unwrap();

    assert_eq!(
        query_text(&db, "SELECT thread_id FROM jobs WHERE id='task'")
            .await
            .unwrap(),
        "t",
        "a task spawned by a thread's session belongs to that thread"
    );
    assert_eq!(
        query_text(&db, "SELECT thread_id FROM jobs WHERE id='subtask'")
            .await
            .unwrap(),
        "t",
        "ownership carries down every generation, not just the first"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM jobs WHERE thread_id IS NOT NULL AND id IN ('builder','issue-task')"
        )
        .await
        .unwrap(),
        0,
        "an issue execution's jobs belong to no thread"
    );
}
