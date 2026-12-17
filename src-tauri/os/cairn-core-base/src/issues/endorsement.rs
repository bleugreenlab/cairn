use crate::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

#[allow(clippy::too_many_arguments)]
pub async fn event_conn(
    conn: &TrackedConnection,
    issue: &str,
    principal: &str,
    action: &str,
    reason: &str,
    cause: Option<&str>,
    actor: &str,
    appearance: Option<&str>,
    now: i64,
) -> DbResult<()> {
    conn.execute("INSERT INTO issue_endorsement_events(id,issue_id,principal_key,action,reason,cause,actor_json,appearance_json,at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![uuid::Uuid::new_v4().to_string(),issue,principal,action,reason,cause,actor,appearance,now]).await?;
    Ok(())
}

pub async fn release_for_issue(
    conn: &TrackedConnection,
    issue: &str,
    cause: &str,
    now: i64,
    device_id: &str,
) -> DbResult<usize> {
    release_conn(conn, issue, false, cause, now, device_id).await
}
pub async fn release_for_thread(
    conn: &TrackedConnection,
    thread: &str,
    cause: &str,
    now: i64,
    device_id: &str,
) -> DbResult<usize> {
    release_conn(
        conn,
        &format!("thread:{thread}"),
        true,
        cause,
        now,
        device_id,
    )
    .await
}
async fn release_conn(
    conn: &TrackedConnection,
    key: &str,
    by_thread: bool,
    cause: &str,
    now: i64,
    device_id: &str,
) -> DbResult<usize> {
    let predicate = if by_thread {
        "principal_key"
    } else {
        "issue_id"
    };
    let mut rows = conn.query(&format!("SELECT issue_id,principal_key,reason FROM issue_endorsements WHERE {predicate}=?1 AND ended_at IS NULL"),params![key]).await?;
    let mut stamps = Vec::new();
    while let Some(row) = rows.next().await? {
        stamps.push((row.text(0)?, row.text(1)?, row.text(2)?));
    }
    drop(rows);
    if stamps.is_empty() {
        return Ok(0);
    }
    let authorship = super::authorship::installation_machine_authorship(device_id, now)?;
    let (actor, appearance) = super::authorship::encode_issue_authorship(&authorship)?;
    for (issue, principal, reason) in &stamps {
        conn.execute("UPDATE issue_endorsements SET ended_at=?1,ended_by=?2 WHERE issue_id=?3 AND principal_key=?4 AND ended_at IS NULL",params![now,cause,issue.as_str(),principal.as_str()]).await?;
        event_conn(
            conn,
            issue,
            principal,
            "release",
            reason,
            Some(cause),
            &actor,
            Some(&appearance),
            now,
        )
        .await?;
    }
    Ok(stamps.len())
}
