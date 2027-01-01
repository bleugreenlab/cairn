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

#[doc(hidden)]
pub fn remembered_in(snapshot: &str) -> Result<Option<ContributionRef>, serde_json::Error> {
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
