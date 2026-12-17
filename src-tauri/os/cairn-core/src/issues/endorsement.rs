//! Thread budget stamps and immutable audit attribution.
//! thread:<id> must become principal-scoped before stamps enter a shared team store.
use crate::error::CairnError;
use crate::execution::placement::{demand::root_threads_conn, endorsement::shares_of};
use crate::models::Issue;
use crate::orchestrator::Orchestrator;
use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
use cairn_core_base::issues::endorsement::event_conn;
use cairn_core_base::run_context;
use cairn_core_base::storage::{DbError, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

pub type ThreadId = String;
pub type Refusal = String;
const ONLY_THREAD: &str = "Only a thread endorses; nothing was applied.";
const SERVICE: &str = "A service does not endorse; endorsing belongs to a thread turn.";

/// Why a request speaks for no thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotAThread {
    /// Not an authenticated thread or node run at all.
    Caller,
    /// A thread's service process.
    Service,
    /// A node or task run whose issue has no root thread; carries `PROJECT/N`.
    Unthreaded(String),
    /// The run's issue could not be read.
    Failed(String),
}

/// The thread an authenticated run speaks for: its own thread when it runs at
/// a thread home or thread task, else its issue's root thread.
pub(crate) async fn calling_thread(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<ThreadId, NotAThread> {
    if request.run_id.as_deref().is_none_or(str::is_empty)
        || request
            .origin
            .as_ref()
            .is_some_and(|origin| !matches!(origin, DispatchOrigin::RelayedJobProcess(_)))
    {
        return Err(NotAThread::Caller);
    }
    let agent = run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|_| NotAThread::Caller)?;
    let parsed = cairn_uri::parse_uri(&agent.home);
    let thread_home = match parsed.as_ref().and_then(cairn_uri::thread_home_path) {
        Some((_, _, path)) => {
            if path.first().is_some_and(|p| p == "services") {
                return Err(NotAThread::Service);
            }
            if !(path.is_empty() || path.first().is_some_and(|p| p == "task")) {
                return Err(NotAThread::Caller);
            }
            true
        }
        None => match parsed {
            Some(CairnResource::ProjectService { .. }) => return Err(NotAThread::Service),
            Some(CairnResource::Node { .. } | CairnResource::Task { .. }) => false,
            _ => return Err(NotAThread::Caller),
        },
    };
    let (context, db) = run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| NotAThread::Caller)?;
    if thread_home {
        return context.thread_id.ok_or(NotAThread::Caller);
    }
    let issue = context.issue_id.ok_or(NotAThread::Caller)?;
    let roots = db
        .read(|conn| {
            let issue = issue.clone();
            Box::pin(async move { root_threads_conn(conn, &[issue]).await })
        })
        .await
        .map_err(|e| NotAThread::Failed(e.to_string()))?;
    roots.get(&issue).cloned().ok_or_else(|| {
        NotAThread::Unthreaded(format!(
            "{}/{}",
            context.project_key,
            context.issue_number.unwrap_or_default()
        ))
    })
}

pub async fn endorsing_thread(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<ThreadId, Refusal> {
    calling_thread(orch, request).await.map_err(|why| match why {
        NotAThread::Caller => ONLY_THREAD.into(),
        NotAThread::Service => SERVICE.into(),
        NotAThread::Failed(error) => error,
        NotAThread::Unthreaded(label) => format!("{label} belongs to no thread, and only a thread endorses. Ask a thread to endorse it or to adopt {label}."),
    })
}

pub async fn set(
    orch: &Orchestrator,
    request: &CallbackRequest,
    issue: &Issue,
    endorse: Option<bool>,
    reason: Option<&str>,
) -> Result<String, CairnError> {
    let thread = endorsing_thread(orch, request)
        .await
        .map_err(CairnError::Internal)?;
    let agent = run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(CairnError::Internal)?;
    let now = orch.services.clock.now();
    let (actor, appearance) = agent.appearance(now).map_err(CairnError::Internal)?;
    let actor = serde_json::to_string(&actor)?;
    let appearance = serde_json::to_string(&appearance)?;
    let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, &issue.id).await?;
    let id = issue.id.clone();
    let name = orch
        .db
        .local
        .query_opt_text(
            "SELECT name FROM threads WHERE id=?1",
            params![thread.as_str()],
        )
        .await?
        .unwrap_or_else(|| thread.clone());
    let label = super::relations::issue_uri_for_id_db(&db, &id).await?;
    let label = label.trim_start_matches("cairn://p/").to_string();
    let principal = format!("thread:{thread}");
    let reason_owned = reason.map(str::to_string);
    let action = db.write(|conn| {
        let (id,thread,principal,reason,actor,appearance,label,name) = (id.clone(),thread.clone(),principal.clone(),reason_owned.clone(),actor.clone(),appearance.clone(),label.clone(),name.clone());
        Box::pin(async move {
            let status = cairn_core_base::storage::query_opt_text_conn(conn,"SELECT status FROM issues WHERE id=?1",params![id.as_str()]).await?.ok_or_else(||DbError::Internal(format!("{label} not found")))?;
            if matches!(status.as_str(),"merged"|"closed"|"done") {
                if endorse == Some(false) { return Ok(format!("resolved:{status}")); }
                return Err(DbError::Internal(format!("{label} is {status}; there is no work left to endorse. File a new issue for the remaining work, or reopen {label} first.")));
            }
            let mut rows = conn.query("SELECT reason FROM issue_endorsements WHERE issue_id=?1 AND principal_key=?2 AND ended_at IS NULL",params![id.as_str(),principal.as_str()]).await?;
            let previous = rows.next().await?.map(|row|row.text(0)).transpose()?;
            drop(rows);
            if endorse == Some(false) {
                if let Some(previous) = previous {
                    conn.execute("UPDATE issue_endorsements SET ended_at=?1,ended_by='withdrawn' WHERE issue_id=?2 AND principal_key=?3",params![now,id.as_str(),principal.as_str()]).await?;
                    event_conn(conn,&id,&principal,"withdraw",&previous,None,&actor,Some(&appearance),now).await?;
                    return Ok("withdraw".into());
                }
                return Ok("absent".into());
            }
            if previous.is_none() && endorse != Some(true) { return Err(DbError::Internal("reason needs endorse:true.".into())); }
            if root_threads_conn(conn,std::slice::from_ref(&id)).await?.get(&id) == Some(&thread) {
                return Err(DbError::Internal(format!("{label} is {name}'s own work; a thread does not endorse its own children. To run it sooner, move it: patch cairn:@/queue {{move:{{execution:\"cairn://p/{label}\", position:K}}}}.")));
            }
            if previous.is_some() && reason.is_none() { return Ok("already".into()); }
            let action = if previous.is_some() { "reason" } else { "endorse" };
            let reason = reason.unwrap_or_default();
            if action == "reason" {
                conn.execute("UPDATE issue_endorsements SET reason=?1 WHERE issue_id=?2 AND principal_key=?3",params![reason.as_str(),id.as_str(),principal.as_str()]).await?;
            } else {
                conn.execute("INSERT INTO issue_endorsements(issue_id,principal_key,reason,since) VALUES(?1,?2,?3,?4) ON CONFLICT(issue_id,principal_key) DO UPDATE SET reason=excluded.reason,since=excluded.since,ended_at=NULL,ended_by=NULL",params![id.as_str(),principal.as_str(),reason.as_str(),now]).await?;
            }
            event_conn(conn,&id,&principal,action,&reason,None,&actor,Some(&appearance),now).await?;
            Ok(action.to_string())
        })
    }).await?;
    if let Some(status) = action.strip_prefix("resolved:") {
        return Ok(format!(
            "{label} is {status}; its endorsements were already released."
        ));
    }
    if action == "absent" {
        return Ok(format!(
            "{label} is not endorsed by {name}; nothing changed."
        ));
    }
    if let Err(error) = crate::execution::queue::settle(orch).await {
        log::warn!("run queue could not settle after endorsement: {error}");
    }
    let shares = shares_of(&orch.db.all_dbs().await, &thread)
        .await
        .map_err(CairnError::Internal)?;
    let share = shares
        .first()
        .map(|s| s.share.display_share())
        .unwrap_or_else(|| "0/1".into());
    let others = shares
        .iter()
        .filter(|s| action == "withdraw" || s.issue_id != id)
        .map(|s| format!("{}/{}", s.project_key, s.issue_number))
        .collect::<Vec<_>>()
        .join(", ");
    let mut reply = match action.as_str() {
        "withdraw" if shares.is_empty() => format!("Withdrew {name}'s endorsement of {label}. {name} has no endorsements."),
        "withdraw" => format!("Withdrew {name}'s endorsement of {label}. {name}'s endorsements, now {share} each: {others}."),
        "already" => format!("{label} already endorsed by {name} ({share})."),
        "reason" => format!("Updated {name}'s endorsement reason for {label} ({share})."),
        _ => format!("Endorsed {label} as {name}: {share}."),
    };
    if action == "endorse" && !others.is_empty() {
        reply.push_str(&format!(
            " {name}'s other endorsements, now {share} each: {others}."
        ));
    }
    if action=="endorse" && orch.db.local.query_opt_text("SELECT execution_id FROM run_queue WHERE execution_id IN (SELECT id FROM executions WHERE issue_id=?1) LIMIT 1",params![id.as_str()]).await?.is_none() { reply.push_str(&format!(" {label} has no queued execution.")); }
    Ok(reply)
}

#[cfg(test)]
#[path = "endorsement_tests.rs"]
mod tests;
