use super::ContributionRef;
use crate::models::ContributionTarget;
use cairn_core_base::storage::LocalDb;

pub async fn remembered_for_issue(
    db: &LocalDb,
    issue_id: &str,
) -> cairn_core_base::storage::DbResult<Option<ContributionRef>> {
    let issue_id = issue_id.to_owned();
    db.read(move |conn| Box::pin(async move { remembered_conn(conn, &issue_id).await }))
        .await
}

pub(crate) async fn remembered_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    issue_id: &str,
) -> cairn_core_base::storage::DbResult<Option<ContributionRef>> {
    use cairn_core_base::storage::RowExt;

    // WHY: a durable steward row can stand in for its offloaded snapshot; sequences are compared
    // so an older, still-local round cannot hide the newer one.
    let mut rows = conn
        .query(
            "SELECT e.snapshot, NULL AS upstream, NULL AS pr, e.seq, 1 AS from_snapshot,
                    0 AS observed, e.id
               FROM executions e
              WHERE e.issue_id = ?1 AND json_type(e.snapshot, '$.contribution') <> 'null'
             UNION ALL
             SELECT NULL, c.upstream_full_name, c.pr_number, e.seq, 0,
                    c.created_at_ms, c.id
               FROM upstream_contributions c
               LEFT JOIN executions e ON e.id = c.steward_execution_id
              WHERE c.filing_issue_id = ?1
              ORDER BY seq DESC, from_snapshot DESC, observed DESC, id DESC LIMIT 1",
            (issue_id.to_string(),),
        )
        .await?;
    match rows.next().await? {
        Some(row) => match row.opt_text(0)? {
            Some(snapshot) => remembered_in(&snapshot)
                .map_err(|error| cairn_core_base::storage::DbError::internal(error.to_string())),
            None => Ok(Some(ContributionRef {
                repository: Some(row.text(1)?),
                number: row.i64(2)?,
            })),
        },
        None => Ok(None),
    }
}

fn remembered_in(snapshot: &str) -> Result<Option<ContributionRef>, serde_json::Error> {
    #[derive(serde::Deserialize)]
    struct Stewardship {
        contribution: Option<ContributionTarget>,
    }

    Ok(serde_json::from_str::<Stewardship>(snapshot)?
        .contribution
        .map(|target| ContributionRef {
            repository: Some(target.upstream_full_name),
            number: target.pr_number,
        }))
}

pub(crate) fn plain_launch_refusal() -> cairn_core_base::storage::DbError {
    cairn_core_base::storage::DbError::internal(
        "This issue stewards an upstream pull request. Start a stewarding round with Build instead. Automatic starts cannot file the operator's adoption request. Nothing was filed.",
    )
}

#[doc(hidden)]
pub async fn admit_plain_launch(db: &LocalDb, issue_id: &str) -> Result<(), String> {
    if remembered_for_issue(db, issue_id)
        .await
        .map_err(|error| error.to_string())?
        .is_some()
    {
        return Err(plain_launch_refusal().to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
