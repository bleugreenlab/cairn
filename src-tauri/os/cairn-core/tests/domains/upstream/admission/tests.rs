use cairn_core::upstream::{remembered_for_issue, remembered_in, ContributionRef};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::upstream_contributions as store;
use serde_json::json;

fn named(repository: Option<&str>, number: i64) -> ContributionRef {
    ContributionRef {
        repository: repository.map(str::to_string),
        number,
    }
}

#[test]
fn a_later_round_remembers_the_pr_from_the_earlier_snapshot() {
    let snapshot = json!({
        "contribution": {
            "contributionId": "c", "upstreamFullName": "jundot/omlx", "prNumber": 5780,
            "headRepository": "bleugreen/omlx", "headRef": "perf/x", "baseRef": "main"
        }
    });
    assert_eq!(
        remembered_in(&snapshot.to_string()).unwrap(),
        Some(named(Some("jundot/omlx"), 5780))
    );
    assert_eq!(remembered_in("{}").unwrap(), None);
    assert!(remembered_in(r#"{"contribution":{}}"#).is_err());
}

async fn stewarded() -> (tempfile::TempDir, std::sync::Arc<LocalDb>) {
    let root = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(root.path().join("filing.db"))
        .await
        .unwrap();
    for statement in [
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) \
             VALUES('project','workspace','P','project','/tmp/filing',1,1)",
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) \
             VALUES('thread','project','t',1,1)",
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,\
             updated_at) VALUES('issue-a','project',1,'A','active','thread',1,1),\
             ('issue-b','project',2,'B','active','thread',1,1),\
             ('issue-c','project',3,'C','active','thread',1,1)",
    ] {
        db.execute(statement, ()).await.unwrap();
    }
    let first = store::claim(&db, &filed_from("issue-a"), "execution-a")
        .await
        .unwrap();
    assert!(matches!(first, store::Claim::Reserved { .. }), "{first:?}");
    assert!(store::settle_claim(&db, "row", "execution-a")
        .await
        .unwrap());
    (root, std::sync::Arc::new(db))
}

#[tokio::test]
async fn a_durable_steward_survives_its_snapshot_being_offloaded() {
    let (_root, db) = stewarded().await;
    db.execute_script(
            r#"INSERT INTO executions(id, recipe_id, issue_id, status, started_at, seq, lifecycle, snapshot)
                 VALUES ('previous', 'build', 'issue-a', 'complete', 1, 1, 'superseded',
                         '{"contribution":{"contributionId":"previous","upstreamFullName":"jundot/omlx","prNumber":1,"headRepository":"bleugreen/omlx","headRef":"perf/x","baseRef":"main"}}'),
                        ('execution-a', 'build', 'issue-a', 'complete', 1, 2, 'canonical', NULL);"#,
        )
        .await
        .unwrap();
    assert_eq!(
        remembered_for_issue(&db, "issue-a").await.unwrap(),
        Some(named(Some("jundot/omlx"), 5780))
    );
}

fn filed_from(issue_id: &str) -> store::ImportedPr {
    store::ImportedPr {
        id: "row".into(),
        project_id: "project".into(),
        upstream_full_name: "jundot/omlx".into(),
        pr_number: 5780,
        head_repository: "bleugreen/omlx".into(),
        head_ref: "perf/x".into(),
        base_ref: "main".into(),
        head_sha: "a".repeat(40),
        state: store::ContributionState::Open,
        filing_issue_id: issue_id.into(),
        observed_at_ms: 1,
    }
}
