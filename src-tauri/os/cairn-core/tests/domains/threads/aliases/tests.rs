use cairn_core::models::{CreateThread, UpdateThread};

const ALIAS_HITS: &str = "SELECT date(ti.ts,'unixepoch') day, a.kind, count(*) hits
        FROM thread_address_aliases a
        JOIN projects p ON p.id = a.project_id
        LEFT JOIN threads par ON par.id = a.parent_thread_id
        JOIN tool_invocations ti
          ON ti.target_scheme = 'cairn' AND ti.ts >= a.created_at AND ti.is_error = 0
         AND (ti.target_path IN ('cairn://p/' || p.key || '/' || coalesce(par.name || '/', '') || a.name,
                              'cairn://p/' || p.key || '/t/' || coalesce(par.name || '/', '') || a.name)
           OR ti.target_path LIKE 'cairn://p/' || p.key || '/' || coalesce(par.name || '/', '') || a.name || '/%'
           OR ti.target_path LIKE 'cairn://p/' || p.key || '/t/' || coalesce(par.name || '/', '') || a.name || '/%')
        WHERE ti.ts >= ?1 AND ti.ts < ?1 + 14*86400
        GROUP BY 1,2 ORDER BY 1";
const NOT_FOUND: &str = "SELECT date(ts,'unixepoch') day, count(*) n FROM tool_invocations
        WHERE is_error = 1 AND error_excerpt LIKE '%Thread ''%'' not found in %'
          AND ts >= ?1 AND ts < ?2 GROUP BY 1 ORDER BY 1";

#[tokio::test]
async fn the_alias_measure_queries_count_former_address_hits_and_not_found_failures() {
    let db = cairn_core_base::storage::migrated_test_db("thread-alias-measure.db").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'proj', '/tmp/p', 1, 1);",
    )
    .await
    .unwrap();
    let thread = cairn_core::threads::crud::create(
        &db,
        CreateThread {
            project_id: "p".into(),
            name: Some("alpha".into()),
            jurisdiction: None,
            definition: None,
            model: None,
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    cairn_core::threads::crud::update(
        &db,
        UpdateThread {
            id: thread.id,
            name: Some("beta".into()),
            jurisdiction: None,
            definition: None,
            status: None,
            model: None,
        },
    )
    .await
    .unwrap();
    let at = chrono::Utc::now().timestamp() + 60;
    db.execute_script(format!(
            "INSERT INTO tool_invocations
               (id, event_id, run_id, ts, verb, tool_name, target_scheme, target_kind, target_path, is_error, error_excerpt)
             VALUES ('hit', 'e1', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/t/alpha', 0, NULL),
                    ('beneath', 'e2', 'r', {at}, 'write', 'write', 'cairn', 'thread', 'cairn://p/proj/t/alpha/messages', 0, NULL),
                    ('lookalike', 'e3', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/t/alphabet', 0, NULL),
                    ('current', 'e4', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/t/beta', 0, NULL),
                    ('failed', 'e5', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/t/security', 1,
                     'Thread ''security'' not found in proj');"
        ))
        .await
        .unwrap();

    let hits = db
        .query_all(ALIAS_HITS, (at - 600,), |row| {
            Ok((row.get::<String>(1)?, row.get::<i64>(2)?))
        })
        .await
        .unwrap();
    assert_eq!(hits, [("renamed".to_string(), 2)]);
    let failures = db
        .query_all(
            NOT_FOUND,
            (at - 600, at + 600),
            |row| Ok(row.get::<i64>(1)?),
        )
        .await
        .unwrap();
    assert_eq!(failures, [1]);
}
