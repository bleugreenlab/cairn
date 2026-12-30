use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceTransport, VerificationMethod, VerificationRecord,
    VerificationStatus, VerificationStrength,
};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_core::issues::crud::*;
use cairn_core::models::CreateIssue;
use cairn_core::transitions::Resolution;
use cairn_core_base::issues::authorship::{
    decode_issue_authorship, encode_issue_authorship, installation_machine_authorship,
    IssueAuthorship,
};
use cairn_core_base::issues::queries::{
    ids_list_sql, issue_from_row, IssueListCursor, IssueListPage, IssueListQuery, ISSUE_COLUMNS,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

async fn window_db() -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("issue-window.db").await;
    let mut sql = String::from("INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p', 'default', 'P', 'P', '/tmp/p', 1, 1);");
    for (n, status) in [
        "backlog", "queued", "parked", "active", "waiting", "complete", "failed",
    ]
    .iter()
    .enumerate()
    {
        sql.push_str(&format!("INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('u{n}', 'p', {}, 'unfinished', '{status}', 'backlog', 'none', 1, 1);", n + 1));
    }
    for n in 10..20 {
        let status = if n % 2 == 0 { "merged" } else { "closed" };
        sql.push_str(&format!("INSERT INTO issues(id, project_id, number, title, status, progress, attention, merged_at, closed_at, created_at, updated_at) VALUES('f{n}', 'p', {n}, 'finished', '{status}', 'backlog', 'none', {}, {}, 1, 1);", n / 2, n / 3));
    }
    sql.push_str("INSERT INTO issues(id, project_id, number, title, status, progress, attention, dismissed_at, created_at, updated_at) VALUES('dismissed', 'p', 30, 'dismissed', 'backlog', 'backlog', 'none', 1, 1, 1), ('dismissed-finished', 'p', 31, 'dismissed finished', 'closed', 'complete', 'none', 1, 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('q', 'default', 'Q', 'Q', '/tmp/q', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('foreign', 'q', 1, 'other project', 'closed', 'complete', 'none', 1, 1);");
    db.execute_script(&sql).await.unwrap();
    db
}

#[tokio::test]
async fn finished_window_walk_and_id_lookup() {
    let db = window_db().await;
    let mut page = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
        .await
        .unwrap();
    assert_eq!(page.finished_totals.merged, 5);
    assert_eq!(page.finished_totals.closed, 5);
    assert_eq!(page.issues.len(), 10);
    assert_eq!(
        page.issues
            .iter()
            .filter(|i| !i.status.is_finished())
            .count(),
        7
    );
    assert_eq!(
        page.issues
            .iter()
            .filter(|i| i.status.is_finished())
            .map(|i| i.number)
            .collect::<Vec<_>>(),
        [19, 18, 17]
    );
    let mut seen = std::collections::HashSet::new();
    loop {
        for issue in page.issues {
            assert!(seen.insert(issue.id));
        }
        let Some(cursor) = page.older_cursor else {
            break;
        };
        page = list_page(
            &db,
            "p",
            &IssueListQuery::Older {
                cursor: cursor.parse().unwrap(),
                limit: 3,
            },
        )
        .await
        .unwrap();
        assert!(page.issues.iter().all(|i| i.status.is_finished()));
    }
    assert_eq!(seen.len(), 17);
    assert!(!seen.contains("dismissed"));
    let page = list_page(
        &db,
        "p",
        &IssueListQuery::Ids(vec![
            "dismissed".into(),
            "dismissed-finished".into(),
            "f10".into(),
            "u6".into(),
            "foreign".into(),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(page.issues.len(), 4);
    let numbers = page.issues.iter().map(|i| i.number).collect::<Vec<_>>();
    assert!(numbers.windows(2).all(|w| w[0] > w[1]), "{numbers:?}");
    let plan = db
        .query_all(
            format!("EXPLAIN QUERY PLAN {}", ids_list_sql(2)),
            params!["p", "f10", "u6"],
            |row| row.text(3),
        )
        .await
        .unwrap()
        .join("\n");
    assert!(
        plan.contains("USING INDEX sqlite_autoindex_issues_1 (id=?)"),
        "{plan}"
    );
    assert!(!plan.contains("idx_issues_project_id"), "{plan}");
    assert!(page.issues.iter().any(|i| i.id == "dismissed"));
    assert!(page.issues.iter().any(|i| i.id == "dismissed-finished"));
    assert!(!page.issues.iter().any(|i| i.id == "foreign"));
    assert!(page.older_cursor.is_none());
    assert!(list_page(&db, "p", &IssueListQuery::Ids(vec![]))
        .await
        .unwrap()
        .issues
        .is_empty());
    let wire = IssueListPage {
        issues: page.issues.iter().map(IssueListRow::from).collect(),
        older_cursor: page.older_cursor,
        finished_totals: page.finished_totals,
    };
    let json = serde_json::to_value(wire).unwrap();
    assert_eq!(json["finishedTotals"]["merged"], 5);
    assert!(json["olderCursor"].is_null());
    assert!(json["issues"][0].get("description").is_none());
}

#[tokio::test]
async fn same_second_finish_can_join_an_older_page_and_fresh_walk_is_unique() {
    let db = window_db().await;
    let head = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
        .await
        .unwrap();
    let cursor: IssueListCursor = head.older_cursor.unwrap().parse().unwrap();
    db.execute(
        "UPDATE issues SET status = 'closed', closed_at = ?1 WHERE id = 'u0'",
        params![cursor.finished_at],
    )
    .await
    .unwrap();
    let mut cursor = Some(cursor);
    let mut joined = 0;
    while let Some(older) = cursor {
        let page = list_page(
            &db,
            "p",
            &IssueListQuery::Older {
                cursor: older,
                limit: 3,
            },
        )
        .await
        .unwrap();
        joined += page.issues.iter().filter(|i| i.id == "u0").count();
        cursor = page.older_cursor.map(|value| value.parse().unwrap());
    }
    assert_eq!(joined, 1);
    let mut page = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
        .await
        .unwrap();
    let mut seen = std::collections::HashSet::new();
    loop {
        for issue in page.issues {
            assert!(seen.insert(issue.id));
        }
        let Some(cursor) = page.older_cursor else {
            break;
        };
        page = list_page(
            &db,
            "p",
            &IssueListQuery::Older {
                cursor: cursor.parse().unwrap(),
                limit: 3,
            },
        )
        .await
        .unwrap();
    }
    assert_eq!(seen.len(), 17);
}

#[tokio::test]
async fn finished_walk_survives_reopens_and_new_finishes() {
    let db = window_db().await;
    let page = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
        .await
        .unwrap();
    let mut seen = page
        .issues
        .iter()
        .filter(|i| i.status.is_finished())
        .map(|i| i.id.clone())
        .collect::<std::collections::HashSet<_>>();
    db.execute_script(
        "UPDATE issues SET status = 'active' WHERE id IN ('f10','f19');
            UPDATE issues SET status = 'closed', closed_at = 100 WHERE id = 'u0';",
    )
    .await
    .unwrap();
    let mut cursor = page.older_cursor;
    while let Some(older) = cursor {
        let page = list_page(
            &db,
            "p",
            &IssueListQuery::Older {
                cursor: older.parse().unwrap(),
                limit: 3,
            },
        )
        .await
        .unwrap();
        for issue in page.issues {
            assert_ne!(issue.id, "f10");
            assert_ne!(issue.id, "u0");
            assert!(seen.insert(issue.id));
        }
        cursor = page.older_cursor;
    }
    assert_eq!(seen.len(), 9);
    for n in 11..20 {
        assert!(seen.contains(&format!("f{n}")));
    }
    let fresh = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
        .await
        .unwrap();
    for id in ["f10", "f19"] {
        assert!(fresh
            .issues
            .iter()
            .any(|i| i.id == id && !i.status.is_finished()));
    }
    assert!(fresh
        .issues
        .iter()
        .any(|i| i.id == "u0" && i.status.is_finished()));
}

#[tokio::test]
async fn repeated_resolution_preserves_its_timestamp_and_evidence() {
    let db = cairn_core_base::storage::migrated_test_db("resolution-retry.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1);",
    )
    .await
    .unwrap();
    let mut clock = cairn_core_base::services::testing::MockClock::new();
    clock.expect_now().times(1).return_const(100_i64);
    assert!(
        resolve(&db, &clock, "i", Resolution::Merged, "device")
            .await
            .unwrap()
            .became_terminal
    );
    let before = db
        .query_one(
            "SELECT merged_at,completed_at,updated_at FROM issues WHERE id='i'",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .unwrap();
    let mut later = cairn_core_base::services::testing::MockClock::new();
    later.expect_now().times(1).return_const(200_i64);
    assert!(
        !resolve(&db, &later, "i", Resolution::Merged, "device")
            .await
            .unwrap()
            .became_terminal
    );
    let after = db
        .query_one(
            "SELECT merged_at,completed_at,updated_at FROM issues WHERE id='i'",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(before, (100, 100, 100));
    assert_eq!(after, before);
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM tenet_evidence_events WHERE source_uri='cairn://p/p/1'",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
}

fn authorship(author: PrincipalRef) -> IssueAuthorship {
    let verification = VerificationRecord::new(
        VerificationMethod::NodeSession,
        VerificationStatus::Verified,
        None,
        None,
        Some("session-1".into()),
        None,
        VerificationStrength::new("session-bound").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ResourcePatch,
        Address::Resource {
            node: "cairn://p/demo/1/1/builder".into(),
        },
        verification,
        2,
        None,
    )
    .unwrap();
    IssueAuthorship::new(
        author.clone(),
        AppearanceSnapshot::new(author, evidence, Vec::new(), None).unwrap(),
    )
    .unwrap()
}

#[test]
fn installation_machine_authorship_is_local_and_decision_timed() {
    let authorship = installation_machine_authorship("installation-1", 42).unwrap();
    assert_eq!(
        authorship.author,
        PrincipalRef::Machine {
            device_id: "installation-1".into()
        }
    );
    let evidence = authorship.appearance.evidence();
    assert_eq!(evidence.at, 42);
    assert_eq!(evidence.verification.verified_at(), 42);

    assert!(installation_machine_authorship("", 42).is_err());
    assert!(installation_machine_authorship("installation-1", -1).is_err());
}

#[test]
fn issue_authorship_codec_is_paired_and_fail_closed() {
    let valid = authorship(PrincipalRef::Agent {
        node: "cairn://p/demo/1/1/builder".into(),
        run_id: Some("run-1".into()),
    });
    let (author_json, appearance_json) = encode_issue_authorship(&valid).unwrap();
    assert_eq!(
        decode_issue_authorship(Some(author_json.clone()), Some(appearance_json.clone())).unwrap(),
        Some(valid)
    );
    assert_eq!(decode_issue_authorship(None, None).unwrap(), None);
    assert!(decode_issue_authorship(Some(author_json.clone()), None).is_err());
    assert!(decode_issue_authorship(None, Some(appearance_json.clone())).is_err());
    assert!(decode_issue_authorship(Some("{}".into()), Some(appearance_json.clone())).is_err());
    assert!(decode_issue_authorship(
        Some(
            serde_json::to_string(&PrincipalRef::Machine {
                device_id: "other".into()
            })
            .unwrap()
        ),
        Some(appearance_json)
    )
    .is_err());
    assert!(IssueAuthorship::new(
        PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: None,
        },
        authorship(PrincipalRef::Machine {
            device_id: "machine".into(),
        })
        .appearance,
    )
    .is_err());
}

#[tokio::test]
async fn canonical_create_retains_the_authenticated_filer_on_thread_children() {
    let db = cairn_core_base::storage::migrated_test_db("issue-create-thread-filer.db").await;
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, next_issue_number, created_at, updated_at)
            VALUES('p', 'default', 'P', 'prj', '/tmp/prj', 2, 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
            VALUES('t', 'p', 'topic', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
            VALUES('parent', 'p', 1, 'Parent', 1, 1);
            INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
            VALUES('session', 't', 'p', 'running', 'thread', 'Thread', 1, 1);
            ",
    )
    .await
    .unwrap();

    async fn file(
        db: &LocalDb,
        parent_uri: Option<&str>,
        inferred_thread: Option<&str>,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let context = IssueCreationContext {
            parent_uri: parent_uri.map(str::to_string),
            inferred_parent_thread_id: inferred_thread.map(str::to_string),
            parent_job_id: Some("session".into()),
        };
        {
            let (issue, _) = create_with_context(
                db,
                &cairn_core_base::services::RealClock,
                CreateIssue {
                    project_id: "p".into(),
                    title: "Filed".into(),
                    description: None,
                    backend_override: None,
                    label_ids: None,
                },
                authorship(PrincipalRef::Agent {
                    node: "cairn://p/prj/t/topic".into(),
                    run_id: Some("run-1".into()),
                }),
                context,
            )
            .await
            .unwrap();
            db.query_one(
                "SELECT parent_issue_id, parent_thread_id, parent_job_id
                     FROM issues WHERE id = ?1",
                params![issue.id.as_str()],
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
        }
    }
    let some = |value: &str| Some(value.to_string());

    assert_eq!(
        file(&db, Some("cairn://p/prj/t/topic"), None).await,
        (None, some("t"), some("session")),
        "an explicitly thread-parented child keeps its filer"
    );
    assert_eq!(
        file(&db, None, Some("t")).await,
        (None, some("t"), some("session")),
        "a child inferred onto the filing run's thread keeps its filer"
    );
    assert_eq!(
        file(&db, Some("cairn://p/prj/1"), None).await,
        (some("parent"), None, some("session")),
        "an issue-parented child keeps its filer"
    );
    assert_eq!(
        file(&db, None, None).await,
        (None, None, None),
        "an unparented child records no filer"
    );
}

#[tokio::test]
async fn sidebar_active_query_is_visible_ordered_and_bounded() {
    let db = cairn_core_base::storage::migrated_test_db("sidebar-active-query.db").await;
    db.execute_script(
        "
            INSERT INTO workspaces(id, name, created_at, updated_at)
            VALUES('team-1', 'Team', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, hidden, is_workspace, created_at, updated_at)
            VALUES
              ('alpha', 'default', 'Alpha', 'ALP', '/tmp/alpha', 0, 0, 1, 1),
              ('hidden', 'default', 'Hidden', 'HID', '/tmp/hidden', 1, 0, 1, 1),
              ('team-home', 'team-1', 'Team config', 'TEAM', '/tmp/team', 0, 1, 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES
              ('waiting-high', 'alpha', 99, 'Waiting high', 'waiting', 'waiting', 'none', 1, 1),
              ('active-low', 'alpha', 1, 'Active low', 'active', 'active', 'none', 1, 1),
              ('dismissed', 'alpha', 2, 'Dismissed', 'active', 'active', 'none', 1, 1),
              ('hidden-issue', 'hidden', 1, 'Hidden', 'active', 'active', 'none', 1, 1),
              ('team-home-issue', 'team-home', 1, 'Config', 'active', 'active', 'none', 1, 1);
            UPDATE issues SET dismissed_at = 2 WHERE id = 'dismissed';",
    )
    .await
    .unwrap();

    let rows = cairn_core_base::issues::queries::list_sidebar_active(&db, 2)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].issue_title, "Active low");
    assert_eq!(rows[1].issue_title, "Waiting high");
}

async fn seeded_relation_db() -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("issue-list-relations.db").await;
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p-one', 'default', 'One', 'ONE', '/tmp/one', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p-two', 'default', 'Two', 'TWO', '/tmp/two', 1, 1);

            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('i-one', 'p-one', 1, 'One', 'backlog', 'backlog', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('i-two', 'p-one', 2, 'Two', 'merged', 'complete', 'none', 2, 2);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('i-three', 'p-one', 3, 'Three', 'closed', 'complete', 'none', 3, 3);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('parent', 'p-one', 4, 'Parent', 'backlog', 'backlog', 'none', 4, 4);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('x-one', 'p-two', 1, 'External', 'active', 'active', 'none', 5, 5);
            UPDATE issues SET parent_issue_id = 'parent' WHERE id IN ('i-one', 'i-two');

            INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
            VALUES('label-zulu', 'default', 'zulu', '#111111', 1, 1);
            INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
            VALUES('label-alpha', 'default', 'Alpha', '#222222', 2, 2);
            INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
            VALUES('label-beta', 'default', 'Beta', '#333333', 3, 3);
            INSERT INTO issue_labels(issue_id, label_id, created_at)
            VALUES('i-one', 'label-zulu', 1);
            INSERT INTO issue_labels(issue_id, label_id, created_at)
            VALUES('i-one', 'label-alpha', 2);
            INSERT INTO issue_labels(issue_id, label_id, created_at)
            VALUES('i-two', 'label-beta', 3);
            ",
    )
    .await
    .unwrap();
    db
}

#[tokio::test]
async fn list_and_list_children_preserve_relation_semantics_and_ordering() {
    let db = seeded_relation_db().await;

    let issues = list_page(&db, "p-one", &IssueListQuery::default())
        .await
        .unwrap()
        .issues;
    assert_eq!(
        issues
            .iter()
            .map(|issue| issue.id.as_str())
            .collect::<Vec<_>>(),
        vec!["parent", "i-one", "i-three", "i-two"]
    );

    let issue_one = issues.iter().find(|issue| issue.id == "i-one").unwrap();
    assert_eq!(
        issue_one
            .labels
            .iter()
            .map(|label| label.name.as_str())
            .collect::<Vec<_>>(),
        vec!["Alpha", "zulu"]
    );

    let issue_two = issues.iter().find(|issue| issue.id == "i-two").unwrap();
    assert_eq!(issue_two.labels[0].name, "Beta");

    let single = get(&db, "i-one").await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_string(&single).unwrap(),
        serde_json::to_string(issue_one).unwrap()
    );

    let children = list_children(&db, "parent").await.unwrap();
    assert_eq!(
        children
            .iter()
            .map(|issue| issue.id.as_str())
            .collect::<Vec<_>>(),
        vec!["i-two", "i-one"]
    );
    assert_eq!(children[1].labels, issue_one.labels);
}

#[tokio::test]
async fn adoption_sets_a_thread_edge_only_where_none_exists() {
    let db = cairn_core_base::storage::migrated_test_db("issue-adopt-conditional.db").await;
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p', 'default', 'P', 'P', '/tmp/p', 1, 1),
                  ('q', 'default', 'Q', 'Q', '/tmp/q', 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
            VALUES('t-mine', 'p', 'mine', 1, 1), ('t-other', 'p', 'other', 1, 1),
                  ('t-foreign', 'q', 'mine', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
            VALUES('creator', 'p', 'running', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                               parent_job_id, created_at, updated_at)
            VALUES('loose', 'p', 1, 'Loose', 'active', 'active', 'none', 'creator', 1, 1),
                  ('raced', 'p', 2, 'Raced', 'active', 'active', 'none', NULL, 1, 1),
                  ('raced-issue', 'p', 3, 'Raced', 'active', 'active', 'none', NULL, 1, 1);
            ",
    )
    .await
    .unwrap();
    let adopt = |issue: &'static str, thread: &'static str| {
        let db = &db;
        async move {
            db.write(move |conn| {
                Box::pin(async move {
                    adopt_unparented_into_thread_conn(conn, "p", issue, thread, 7).await
                })
            })
            .await
        }
    };
    let edge = |issue: &'static str| {
        let db = &db;
        async move {
            db.query_one(
                "SELECT parent_issue_id, parent_thread_id, parent_job_id FROM issues WHERE id = ?1",
                params![issue],
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
        }
    };

    assert_eq!(
        adopt("loose", "t-mine").await.unwrap(),
        ThreadAdoption::Adopted("t-mine".into())
    );
    assert_eq!(
        edge("loose").await,
        (None, Some("t-mine".into()), Some("creator".into()))
    );

    db.execute(
        "UPDATE issues SET parent_thread_id = 't-other' WHERE id = 'raced'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        adopt("raced", "t-mine").await.unwrap(),
        ThreadAdoption::AlreadyParented(ParentEdge::Thread("t-other".into()))
    );
    assert_eq!(edge("raced").await.1.as_deref(), Some("t-other"));
    db.execute(
        "UPDATE issues SET parent_issue_id = 'loose' WHERE id = 'raced-issue'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        adopt("raced-issue", "t-mine").await.unwrap(),
        ThreadAdoption::AlreadyParented(ParentEdge::Issue("loose".into()))
    );
    assert_eq!(
        edge("raced-issue").await,
        (Some("loose".into()), None, None)
    );

    db.execute(
        "UPDATE issues SET parent_thread_id = NULL WHERE id = 'raced'",
        (),
    )
    .await
    .unwrap();
    assert!(adopt("raced", "t-foreign").await.is_err());
    assert_eq!(edge("raced").await, (None, None, None));
}

#[tokio::test]
async fn listed_issues_carry_their_parent_thread_on_the_wire() {
    let db = cairn_core_base::storage::migrated_test_db("issue-parent-thread.db").await;
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p-one', 'default', 'One', 'ONE', '/tmp/one', 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
            VALUES('t-one', 'p-one', 'thread-ux', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
            VALUES('child', 'p-one', 1, 'Thread child', 'active', 'active', 'none', 't-one', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('loose', 'p-one', 2, 'Unparented', 'active', 'active', 'none', 2, 2);
            ",
    )
    .await
    .unwrap();

    let issues = list_page(&db, "p-one", &IssueListQuery::default())
        .await
        .unwrap()
        .issues;
    let child = issues.iter().find(|issue| issue.id == "child").unwrap();
    let loose = issues.iter().find(|issue| issue.id == "loose").unwrap();
    assert_eq!(child.parent_thread_id.as_deref(), Some("t-one"));
    assert_eq!(child.parent_issue_id, None);
    assert_eq!(loose.parent_thread_id, None);

    let wire = serde_json::to_value(child).unwrap();
    assert_eq!(wire["parentThreadId"], serde_json::json!("t-one"));
    assert_eq!(wire["parentIssueId"], serde_json::Value::Null);

    let single = get(&db, "child").await.unwrap().unwrap();
    assert_eq!(single.parent_thread_id.as_deref(), Some("t-one"));
}

#[tokio::test]
async fn hydrated_issues_carry_their_held_executions() {
    use cairn_core::execution::gates::census::test_support::hold_execution;
    let db = seeded_relation_db().await;
    db.execute_script(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('e-done','r','i-one','p-one','complete',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-held','r','i-one','p-one','held',2,2);",
    )
    .await
    .unwrap();
    hold_execution(&db, "e-held").await;

    let (one, two) = db
        .read(|conn| {
            Box::pin(async move {
                Ok((
                    load_optional_conn(conn, "i-one").await?.unwrap(),
                    load_optional_conn(conn, "i-two").await?.unwrap(),
                ))
            })
        })
        .await
        .unwrap();
    assert_eq!(one.held_executions.len(), 1);
    assert_eq!(one.held_executions[0].execution_id, "e-held");
    assert_eq!(one.held_executions[0].seq, Some(2));
    assert!(two.held_executions.is_empty());
}

#[tokio::test]
async fn a_list_read_runs_only_its_stored_reads() {
    use cairn_core::execution::gates::census::{oracle, test_support::hold_execution};
    let db = cairn_core_base::storage::migrated_test_db("issue-list-statements.db").await;
    let mut script = String::from(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);",
    );
    for number in 1..=1_200 {
        script.push_str(&format!(
            "INSERT INTO issues(id, project_id, number, title, description, status, progress, attention, created_at, updated_at)
                   VALUES('i{number}', 'p', {number}, 'Issue {number}', 'A long description', 'backlog', 'backlog', 'none', 1, 1);"
        ));
    }
    script.push_str(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e3', 'r', 'i3', 'p', 'held', 1, 1), ('e900', 'r', 'i900', 'p', 'held', 1, 1);",
    );
    db.execute_script(&script).await.unwrap();
    hold_execution(&db, "e3").await;
    hold_execution(&db, "e900").await;

    let before = db.read_statement_count();
    let issues = list_page(&db, "p", &IssueListQuery::default())
        .await
        .unwrap()
        .issues;
    let after = db.read_statement_count();
    assert_eq!(issues.len(), 1_200);
    assert_eq!(
        after - before,
        11,
        "totals, unfinished, finished; three chunks of labels and standings, two gate reads"
    );
    let held: Vec<&str> = issues
        .iter()
        .filter(|issue| !issue.held_executions.is_empty())
        .map(|issue| issue.id.as_str())
        .collect();
    assert_eq!(held, vec!["i900", "i3"]);
    assert!(issues.iter().all(|issue| issue.description.is_empty()));

    let ids: Vec<String> = issues.iter().map(|issue| issue.id.clone()).collect();
    let before = db.read_statement_count();
    db.read(move |conn| {
        let ids = ids.clone();
        Box::pin(async move { oracle::gated_executions_for_issues_conn(conn, &ids).await })
    })
    .await
    .unwrap();
    assert_eq!(
        db.read_statement_count() - before,
        5,
        "the derivation: three census statements and two gate statements"
    );
}

#[tokio::test]
async fn a_list_row_is_the_issue_without_its_description() {
    let db = seeded_relation_db().await;
    db.execute(
        "UPDATE issues SET description = 'Body' WHERE id = 'i-one'",
        (),
    )
    .await
    .unwrap();
    let issue = get(&db, "i-one").await.unwrap().unwrap();
    assert_eq!(issue.description, "Body");
    let mut expected = serde_json::to_value(&issue).unwrap();
    expected.as_object_mut().unwrap().remove("description");
    assert_eq!(
        serde_json::to_value(IssueListRow::from(&issue)).unwrap(),
        expected
    );
}

#[tokio::test]
async fn relation_hydration_query_count_is_bounded_by_families() {
    let db = seeded_relation_db().await;

    let (all_queries, one_query) = db
        .read(|conn| {
            Box::pin(async move {
                let sql = format!(
                    "SELECT {ISSUE_COLUMNS} FROM issues WHERE project_id = ?1 ORDER BY number DESC"
                );
                let mut rows = conn.query(&sql, params!["p-one"]).await?;
                let mut issues = Vec::new();
                while let Some(row) = rows.next().await? {
                    issues.push(issue_from_row(&row)?);
                }

                let mut all_queries = Vec::new();
                hydrate_issue_relations_with_observer(conn, &mut issues, &mut |query| {
                    all_queries.push(query)
                })
                .await?;

                let mut one_issue = vec![issues
                    .into_iter()
                    .find(|issue| issue.id == "i-one")
                    .unwrap()];
                let mut one_query = Vec::new();
                hydrate_issue_relations_with_observer(conn, &mut one_issue, &mut |query| {
                    one_query.push(query)
                })
                .await?;
                Ok((all_queries, one_query))
            })
        })
        .await
        .unwrap();

    let expected = vec![RelationQuery::Labels, RelationQuery::HeldExecutions];
    assert_eq!(all_queries, expected);
    assert_eq!(one_query, expected);
}

#[tokio::test]
async fn delete_db_removes_full_run_subtree() {
    let db = cairn_core_base::storage::migrated_test_db("issue-delete-full-subtree.db").await;
    db.execute_script(
        "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'prj', '/tmp/prj', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Issue', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe', 'issue-1', 'project-1', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('job-1', 'exec-1', 'issue-1', 'project-1', 'builder', 'builder', 'complete', 1, 1);
            INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('run-1', 'project-1', 'issue-1', 'job-1', 'live', 1, 1, 'resume');
            INSERT INTO sessions(id, job_id, created_at, updated_at)
             VALUES ('sess-1', 'job-1', 1, 1);
            INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at)
             VALUES ('turn-1', 'sess-1', 'run-1', 1, 1, 1);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr-1', 'job-1', 'project-1', 'issue-1', 'PR', 'src', 'dst', 'open', 1, 1);
            INSERT INTO execution_trigger_sources(id, source_job_id, triggered_execution_id, created_at)
             VALUES ('ets-1', 'job-1', 'exec-1', 1);
            INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-1', 'run-1', 1, 1, 'message', '{}', 1, 'turn-1');
            INSERT INTO prompts(id, run_id, questions, created_at, turn_id)
             VALUES ('prompt-1', 'run-1', '[]', 1, 'turn-1');
            INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, created_at, turn_id)
             VALUES ('perm-1', 'run-1', 'tu-1', 'run', '{}', 1, 'turn-1');
            INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
             VALUES ('art-1', 'job-1', 'plan', '{}', 1, 1);
            INSERT INTO artifacts(id, job_id, artifact_type, data, parent_version_id, created_at, updated_at)
             VALUES ('art-2', 'job-1', 'plan', '{}', 'art-1', 1, 1);
            UPDATE jobs SET current_turn_id = 'turn-1', resume_session_id = 'sess-1' WHERE id = 'job-1';
            ",
    )
    .await
    .unwrap();

    endorsement_lifecycle_tests::seed(&db, "issue-1").await;
    assert!(delete_db(&db, "issue-1", "test-device").await.unwrap());
    endorsement_lifecycle_tests::assert_released(&db, "issue-1", "deleted").await;

    for (table, sql) in [
        ("issues", "SELECT COUNT(*) FROM issues WHERE id = 'issue-1'"),
        (
            "jobs",
            "SELECT COUNT(*) FROM jobs WHERE issue_id = 'issue-1'",
        ),
        (
            "runs",
            "SELECT COUNT(*) FROM runs WHERE issue_id = 'issue-1'",
        ),
        (
            "executions",
            "SELECT COUNT(*) FROM executions WHERE issue_id = 'issue-1'",
        ),
        (
            "sessions",
            "SELECT COUNT(*) FROM sessions WHERE id = 'sess-1'",
        ),
        ("turns", "SELECT COUNT(*) FROM turns WHERE id = 'turn-1'"),
        ("events", "SELECT COUNT(*) FROM events WHERE id = 'ev-1'"),
        (
            "prompts",
            "SELECT COUNT(*) FROM prompts WHERE id = 'prompt-1'",
        ),
        (
            "permission_requests",
            "SELECT COUNT(*) FROM permission_requests WHERE id = 'perm-1'",
        ),
        (
            "artifacts",
            "SELECT COUNT(*) FROM artifacts WHERE job_id = 'job-1'",
        ),
        (
            "merge_requests",
            "SELECT COUNT(*) FROM merge_requests WHERE id = 'mr-1'",
        ),
        (
            "execution_trigger_sources",
            "SELECT COUNT(*) FROM execution_trigger_sources WHERE id = 'ets-1'",
        ),
    ] {
        let count = db.query_one(sql, (), |row| row.i64(0)).await.unwrap();
        assert_eq!(count, 0, "{table} rows should be gone after delete");
    }
}
#[tokio::test]
async fn delete_db_removes_issue_run_without_job() {
    let db = cairn_core_base::storage::migrated_test_db("issue-delete-jobless-run.db").await;
    db.execute_script(
        "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-jobless', 'default', 'Project', 'JOBLESS', '/tmp/jobless', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-jobless', 'project-jobless', 1, 'Issue', 1, 1);
            INSERT INTO runs(id, project_id, issue_id, status, created_at, updated_at, start_mode)
             VALUES ('run-jobless', 'project-jobless', 'issue-jobless', 'live', 1, 1, 'resume');
            INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('event-jobless', 'run-jobless', 1, 1, 'message', '{}', 1);
            ",
    )
    .await
    .unwrap();

    delete_db(&db, "issue-jobless", "test-device")
        .await
        .unwrap();

    for table in ["events", "runs", "issues"] {
        let count = db
            .query_one(
                format!("SELECT COUNT(*) FROM {table} WHERE id LIKE '%jobless'"),
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
}
