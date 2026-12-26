use cairn_core::companion_projection::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

async fn projection_db() -> Arc<LocalDb> {
    let dir = tempfile::tempdir().unwrap().keep();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(dir.join("projection.db"))
            .await
            .unwrap(),
    );
    db
}

fn active_graph_statements() -> Vec<(&'static str, String, Vec<cairn_db::turso::Value>)> {
    use cairn_db::turso::Value;
    let bounds =
        [MAX_ISSUES, MAX_EXECUTIONS, MAX_NODES, MAX_CHECKS].map(|n| Value::Integer(n as i64));
    vec![
        ("issues", issues_sql(), bounds[..1].to_vec()),
        ("executions", executions_sql(), bounds[..2].to_vec()),
        ("nodes", nodes_sql(), bounds[..3].to_vec()),
        ("checks", checks_sql(), bounds.to_vec()),
    ]
}

#[tokio::test]
async fn active_graph_reads_never_touch_an_execution_row() {
    use cairn_core::execution::approvals::testing::{
        assert_index_only, query_plan, steps_reaching,
    };
    let db = projection_db().await;
    for (name, sql, params) in active_graph_statements() {
        let plan = query_plan(&db, sql, params).await;
        assert_index_only(&plan, &["ex"]);
        let ex_steps = steps_reaching(&plan, "ex");
        assert!(
            ex_steps
                .iter()
                .all(|step| step.contains("USING COVERING INDEX idx_executions_live")),
            "{name}:\n{plan}"
        );
        assert!(
            ex_steps.iter().any(|step| step.starts_with("SCAN ")),
            "{name}: ranked_issues does not scan the live index:\n{plan}"
        );
        if name != "issues" {
            assert!(
                ex_steps
                    .iter()
                    .any(|step| step.starts_with("SEARCH ") && step.contains("(issue_id=?)")),
                "{name}: selected_executions does not seek the live index by issue:\n{plan}"
            );
        }
    }
}

#[tokio::test]
async fn finished_executions_neither_appear_nor_rank_issues() {
    let db = projection_db().await;
    db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','w',1,1); INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','p','p','/tmp/p',1,1); \
            INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'old live, newer finished','active',1,1),('k','p',2,'newer live','active',1,1),('d','p',3,'finished only','active',1,1); \
            INSERT INTO executions(id,recipe_id,issue_id,project_id,seq,status,started_at) VALUES('e','build','i','p',2,'running',1),('k1','build','k','p',1,'paused',5),('d1','build','d','p',1,'completed',200); \
            INSERT INTO executions(id,recipe_id,issue_id,project_id,seq,status,started_at,lifecycle) VALUES('done','build','i','p',1,'completed',100,'superseded');").await.unwrap();

    let snapshot = read_companion_snapshot(db.clone()).await.unwrap();
    assert_eq!(snapshot.executions.keys().collect::<Vec<_>>(), ["e", "k1"]);
    assert_eq!(snapshot.issues.keys().collect::<Vec<_>>(), ["i", "k"]);

    let ranked = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(&issues_sql(), params![MAX_ISSUES as i64])
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                Ok(ids)
            })
        })
        .await
        .unwrap();
    assert_eq!(ranked, ["k", "i"], "a finished execution ranked its issue");
}

#[tokio::test]
async fn many_projects_are_ranked_and_bounded_globally() {
    let db = projection_db().await;
    db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','w',1,1)")
        .await
        .unwrap();
    for project in 0..(MAX_ISSUES + 15) {
        let sql = format!("INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p{project}','w','p{project}','p{project}','/tmp/p{project}',1,1); INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i{project}','p{project}',1,'{}','active',1,{project}); INSERT INTO executions(id,recipe_id,issue_id,project_id,seq,status,started_at) VALUES('e{project}','build','i{project}','p{project}',1,'running',{project}); INSERT INTO jobs(id,project_id,execution_id,status,uri_segment,created_at,updated_at) VALUES('j{project}','p{project}','e{project}','running','node',{project},1);", "x".repeat(MAX_TEXT_CHARS));
        db.execute_script(&sql).await.unwrap();
    }
    let snapshot = read_companion_snapshot(db).await.unwrap();
    assert_eq!(snapshot.issues.len(), MAX_ISSUES);
    assert!(snapshot
        .issues
        .contains_key(&format!("i{}", MAX_ISSUES + 14)));
    assert!(!snapshot.issues.contains_key("i0"));
    assert!(snapshot.executions.len() <= MAX_EXECUTIONS && snapshot.nodes.len() <= MAX_NODES);
    assert!(serde_json::to_vec(&snapshot).unwrap().len() <= MAX_SNAPSHOT_BYTES);
    assert!(snapshot
        .executions
        .values()
        .all(|e| snapshot.issues.contains_key(&e.issue_id)));
    assert!(snapshot
        .nodes
        .values()
        .all(|n| snapshot.executions.contains_key(&n.execution_id)));
}

fn issue(id: &str, title: &str) -> CompanionIssue {
    CompanionIssue {
        id: id.into(),
        number: 1,
        title: title.into(),
        status: "active".into(),
    }
}

#[test]
fn diff_is_proportional() {
    let mut a = CompanionSnapshot::default();
    a.issues.insert("a".into(), issue("a", "old"));
    a.issues.insert("gone".into(), issue("gone", "x"));
    let mut b = CompanionSnapshot::default();
    b.issues.insert("a".into(), issue("a", "new"));
    let d = diff(&a, &b);
    assert_eq!(d.issues.upsert, vec![issue("a", "new")]);
    assert_eq!(d.issues.remove, vec!["gone"]);
}

#[test]
fn chunks_stay_below_ceiling() {
    let mut d = CompanionDelta::default();
    for n in 0..20 {
        d.issues.upsert.push(issue(&n.to_string(), &"x".repeat(80)))
    }
    let chunks = chunk_delta(&d, 500).unwrap();
    assert!(chunks.len() > 1);
    assert!(chunks
        .iter()
        .all(|c| serde_json::to_vec(c).unwrap().len() <= 500));
}

#[test]
fn oversized_entity_forces_recovery() {
    let mut d = CompanionDelta::default();
    d.issues.upsert.push(issue("a", &"x".repeat(500)));
    assert!(chunk_delta(&d, 100).is_err())
}

#[test]
fn lag_and_client_recovery_discard_baseline() {
    let mut s = ProjectionSequence::new();
    assert_eq!(s.next_delta(), Err(Continuity::Recover));
    assert_eq!(s.establish_baseline(), 1);
    assert_eq!(s.next_delta(), Ok(2));
    s.invalidate();
    assert_eq!(s.next_delta(), Err(Continuity::Recover));
    s.establish_baseline();
    assert_eq!(s.observe_client_request(true), Continuity::Recover);
    assert_eq!(s.next_delta(), Err(Continuity::Recover));
}

#[tokio::test]
async fn localized_refresh_only_reads_requested_section() {
    let db = projection_db().await;
    take_read_counts(&db);
    refresh_companion_snapshot(
        db.clone(),
        &CompanionSnapshot::default(),
        CompanionSections::FEED,
    )
    .await
    .unwrap();
    assert_eq!(take_read_counts(&db), (0, 0, 1));
    refresh_companion_snapshot(
        db.clone(),
        &CompanionSnapshot::default(),
        CompanionSections::CHECKS,
    )
    .await
    .unwrap();
    assert_eq!(take_read_counts(&db), (0, 1, 0));
    refresh_companion_snapshot(
        db.clone(),
        &CompanionSnapshot::default(),
        CompanionSections::GRAPH,
    )
    .await
    .unwrap();
    assert_eq!(take_read_counts(&db), (1, 1, 0));
}
