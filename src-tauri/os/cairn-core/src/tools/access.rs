use cairn_db::lineage::{issue_for_job_conn, issue_parent_thread_conn, session_thread_id_conn};
use cairn_db::scoped_tools::ToolOwner;
use cairn_db::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolAccess {
    OwnerOnly,
    IncludeReportingChildren,
}

pub async fn may_access_conn(
    conn: &TrackedConnection,
    caller_job: &str,
    owner: &ToolOwner,
    access: ToolAccess,
) -> DbResult<bool> {
    let Some(home_job) = caller_home_job(conn, caller_job).await? else {
        return Ok(false);
    };
    match owner {
        ToolOwner::Node(owner_job) => Ok(&home_job == owner_job),
        ToolOwner::Thread(owner_thread) => {
            if session_thread_id_conn(conn, &home_job).await?.as_ref() == Some(owner_thread) {
                return Ok(true);
            }
            if access == ToolAccess::OwnerOnly {
                return Ok(false);
            }
            let Some(issue) = issue_for_job_conn(conn, &home_job).await? else {
                return Ok(false);
            };
            Ok(issue_parent_thread_conn(conn, &issue)
                .await?
                .is_some_and(|(parent, _)| &parent == owner_thread))
        }
    }
}

async fn caller_home_job(conn: &TrackedConnection, caller_job: &str) -> DbResult<Option<String>> {
    let mut current = caller_job.to_owned();
    for _ in 0..64 {
        let mut rows = conn
            .query(
                "SELECT parent_job_id, agent_config_id FROM jobs WHERE id = ?1",
                params![current.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let parent = row.opt_text(0)?;
        let agent = row.opt_text(1)?;
        match (parent, agent.as_deref()) {
            (_, Some("service")) => return Ok(None),
            (Some(parent), agent) if agent != Some("workflow") => current = parent,
            _ => return Ok(Some(current)),
        }
    }
    Ok(None)
}
