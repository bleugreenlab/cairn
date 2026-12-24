use super::{DbResult, RowExt, TrackedConnection};

pub const CHANGED_PROJECTION: &str = "main_incidents";

pub async fn announce_main_incident_issue(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT m.project_id FROM main_incidents m
             JOIN issues i ON i.id = m.issue_id AND +i.project_id = m.project_id
             WHERE m.issue_id = ?1 LIMIT 1",
            (issue_id,),
        )
        .await?;
    if let Some(row) = rows.next().await? {
        conn.announce_on_commit(CHANGED_PROJECTION, &row.text(0)?);
    }
    Ok(())
}
