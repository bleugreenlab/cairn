use super::*;
use cairn_core_base::storage::migrated_test_db;

fn set(paths: &[&str]) -> BTreeSet<String> {
    paths.iter().copied().map(str::to_owned).collect()
}

#[test]
fn markdown_paths_are_exact_file_references() {
    let data = serde_json::json!({
        "title": "Not a path: src/title.rs",
        "content": "Edit src/new.rs, [tests](./test/case.rs), `file:Cargo.toml`, `file:Makefile`, `table.column`, `object.method`, `mod.rs`, ``docs/with spaces.md``, `src/lib.rs:42`, and `src/dir/`. Ignore https://example.com/src/page.rs, `/tmp/secret.rs`, `../outside.rs`, and similar prose."
    });
    assert_eq!(
        plan_paths(Some(&data.to_string())),
        set(&[
            "src/new.rs",
            "test/case.rs",
            "Cargo.toml",
            "Makefile",
            "docs/with spaces.md",
            "src/lib.rs"
        ])
    );
    assert!(plan_paths(Some("not valid JSON")).is_empty());
}

#[tokio::test]
async fn candidate_query_seeks_active_work_and_reads_only_plan_heads() {
    let db = migrated_test_db("active-overlap.db").await;
    db.execute_script(
        r#"INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','default','Test','test','/tmp/test',1,1),
                    ('q','default','Foreign','foreign','/tmp/foreign',1,1);
           INSERT INTO issues(id,project_id,number,title,status,closed_at,done_at,merged_at,created_at,updated_at)
             VALUES ('self','p',1,'Own work','active',NULL,NULL,NULL,1,1),
                    ('run','p',2,'Building','active',NULL,NULL,NULL,1,1),
                    ('wait','p',3,'Waiting','waiting',NULL,NULL,NULL,1,1),
                    ('closed','p',4,'Closed','active',5,NULL,NULL,1,1),
                    ('done','p',5,'Done','active',NULL,5,NULL,1,1),
                    ('merged','p',6,'Merged','active',NULL,NULL,5,1,1),
                    ('terminal','p',7,'Completed execution','waiting',NULL,NULL,NULL,1,1),
                    ('failed','p',11,'Failed execution','waiting',NULL,NULL,NULL,1,1),
                    ('cancelled','p',12,'Cancelled execution','waiting',NULL,NULL,NULL,1,1),
                    ('other','q',8,'Other project','active',NULL,NULL,NULL,1,1),
                    ('backlog','p',9,'Backlog','backlog',NULL,NULL,NULL,1,1),
                    ('paused','p',10,'Paused','waiting',NULL,NULL,NULL,1,1);
           INSERT INTO executions(id,recipe_id,issue_id,status,started_at,seq,lifecycle)
             VALUES ('self-e','r','self','running',1,1,'canonical'),
                    ('run-e','r','run','running',1,1,'canonical'),
                    ('wait-e','r','wait','held',1,1,'pending'),
                    ('closed-e','r','closed','running',1,1,'canonical'),
                    ('done-e','r','done','running',1,1,'canonical'),
                    ('merged-e','r','merged','running',1,1,'canonical'),
                    ('complete-e','r','terminal','complete',1,1,'canonical'),
                    ('failed-e','r','failed','failed',1,1,'canonical'),
                    ('cancelled-e','r','cancelled','cancelled',1,1,'canonical'),
                    ('superseded-e','r','terminal','running',1,4,'superseded'),
                    ('withdrawn-e','r','terminal','running',1,5,'withdrawn'),
                    ('other-e','r','other','running',1,1,'canonical'),
                    ('backlog-e','r','backlog','held',1,1,'pending'),
                    ('paused-e','r','paused','paused',1,1,'canonical');
           INSERT INTO execution_gates(id,execution_id,seq,predicate_json,created_at)
             VALUES ('wait-gate','wait-e',0,'{}',1), ('backlog-gate','backlog-e',0,'{}',1);
           INSERT INTO jobs(id,execution_id,issue_id,project_id,status,node_name,uri_segment,created_at,updated_at)
             SELECT e.id || '-job', e.id, e.issue_id, i.project_id, 'running', 'Builder', 'builder', 1, 1
               FROM executions e JOIN issues i ON e.issue_id = i.id WHERE e.id <> 'backlog-e';
           INSERT INTO jobs(id,execution_id,issue_id,project_id,status,node_name,uri_segment,created_at,updated_at)
             VALUES ('self-planner','self-e','self','p','complete','Planner','planner',1,1);
           INSERT INTO artifacts(id,job_id,artifact_type,output_name,version,confirmed,data,created_at,updated_at)
             VALUES ('self-old','self-planner','plan','plan',1,1,'{"content":"`src/old.rs`"}',1,1),
                    ('self-new','self-planner','plan','plan',2,0,'{"content":"`src/new.rs`"}',2,2),
                    ('other-output','self-planner','notes','notes',5,1,'{"content":"`src/notes.rs`"}',3,3),
                    ('run-old','run-e-job','plan','plan',1,1,'{"content":"`src/old.rs`"}',1,1),
                    ('run-new','run-e-job','plan','plan',2,0,'{"content":"`src/new.rs`"}',2,2),
                    ('wait-plan','wait-e-job','plan','plan',1,1,'{"content":"`src/new.rs`"}',1,1);"#,
    )
    .await
    .unwrap();

    let sql = format!("EXPLAIN QUERY PLAN {CANDIDATES_SQL}");
    let plan: Vec<String> = db
        .query_all(&sql, ("p", 1i64, "waiting"), |row| row.text(3))
        .await
        .unwrap();
    assert!(
        plan.iter().any(|step| step.contains(
            "SEARCH i USING INDEX idx_issues_project_status (project_id=? AND status=?)"
        )),
        "{plan:#?}",
    );
    assert!(
        plan.iter()
            .any(|step| step
                .contains("SEARCH e USING INDEX idx_executions_active_issue (issue_id=?)")),
        "{plan:#?}",
    );
    let paths = execution_plan_paths(&db, "self-e-job").await;
    assert_eq!(paths, set(&["src/new.rs"]));

    let rows = candidates(&db, "p".to_owned(), 1).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.number, row.status.as_str()))
            .collect::<BTreeSet<_>>(),
        [(2, "running"), (3, "held"), (10, "paused")]
            .into_iter()
            .collect(),
    );
    let mut overlaps = BTreeMap::new();
    for row in rows {
        if row.number == 2 {
            assert_eq!(plan_paths(row.plan.as_deref()), set(&["src/new.rs"]));
        }
        add_overlap(&mut overlaps, "test", &paths, row, Vec::new());
    }
    let overlaps = overlaps.into_values().collect::<Vec<_>>();
    let render = render(&overlaps);
    assert!(render.contains("[Building](cairn://p/test/2)"));
    assert!(render.contains("[Waiting](cairn://p/test/3)"));
    assert!(render.contains("held"));
    assert!(!render.contains("src/old.rs"));
    assert_eq!(overlaps.len(), 2);
}

#[test]
fn mixed_and_branch_only_hits_share_a_sorted_path_set() {
    let candidate = |plan: Option<&str>| Candidate {
        number: 2,
        title: "Candidate".to_owned(),
        execution_id: "candidate".to_owned(),
        execution: Some(1),
        status: "running".to_owned(),
        job_id: "builder".to_owned(),
        branch: Some("agent/candidate".to_owned()),
        plan: plan.map(str::to_owned),
        base: "main".to_owned(),
        is_task: false,
    };
    let mut task = candidate(Some(r#"{"content":"`src/task.rs`"}"#));
    task.job_id = "task".to_owned();
    task.is_task = true;
    let mut other_base = candidate(None);
    other_base.base = "release".to_owned();
    let work = branch_work(vec![task, candidate(None), other_base]).collect::<Vec<_>>();
    assert!(work[0].1 && work[1].1 && !work[2].1);
    assert_eq!(work[0].0.job_id, "builder");
    assert!(work[2].0.plan.is_some());

    let source = set(&["src/a.rs", "src/b.rs", "src/dir"]);
    let mut overlaps = BTreeMap::new();
    add_overlap(
        &mut overlaps,
        "test",
        &source,
        candidate(None),
        vec!["src/dir/x.rs".to_owned()],
    );
    assert!(render(&overlaps.into_values().collect::<Vec<_>>()).is_empty());

    let mut overlaps = BTreeMap::new();
    add_overlap(
        &mut overlaps,
        "test",
        &source,
        candidate(None),
        vec!["src/b.rs".to_owned()],
    );
    assert_eq!(overlaps.values().next().unwrap().paths, set(&["src/b.rs"]));
    add_overlap(
        &mut overlaps,
        "test",
        &source,
        candidate(Some(r#"{"content":"`src/a.rs` and `src/b.rs`"}"#)),
        vec!["src/b.rs".to_owned()],
    );
    let overlaps = overlaps.into_values().collect::<Vec<_>>();
    assert_eq!(overlaps[0].branches, set(&["agent/candidate"]));
    assert!(render(&overlaps).contains("`src/a.rs`, `src/b.rs`"));
}
