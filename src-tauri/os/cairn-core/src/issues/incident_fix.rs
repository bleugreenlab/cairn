//! Linking a fix to a main incident (`fixedBy` on the incident's issue).
//!
//! A link grants the fix issue's queued work the run queue's head-of-line
//! tier while the incident is open (`execution::placement::head_of_line`), so
//! only the incident's owning thread, the root thread of its issue, or the
//! verified desktop operator may write one. A thread cannot promote its own
//! work by linking it to someone else's incident.

use cairn_common::protocol::CallbackRequest;

use super::endorsement::calling_thread;
use crate::execution::main_incidents_store::{self, FixLinkChange, FixStamp};
use crate::execution::placement::demand::root_threads_conn;
use crate::orchestrator::Orchestrator;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::run_context;
use cairn_core_base::storage::LocalDb;

/// Who is writing the link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stamper {
    Operator,
    Thread { id: String, name: String },
}

impl Stamper {
    fn by(&self) -> String {
        match self {
            Self::Operator => "the operator".into(),
            Self::Thread { name, .. } => name.clone(),
        }
    }
}

async fn thread_name(db: &LocalDb, orch: &Orchestrator, id: &str) -> String {
    for db in [db, &orch.db.local] {
        if let Ok(Some(name)) = db
            .query_opt_text("SELECT name FROM threads WHERE id = ?1", (id.to_string(),))
            .await
        {
            return name;
        }
    }
    id.to_string()
}

/// Admit the operator, or a run speaking for the incident issue's root
/// thread; refuse everyone else, naming who may.
pub async fn authorize(
    orch: &Orchestrator,
    request: &CallbackRequest,
    db: &LocalDb,
    incident_issue_id: &str,
    incident_label: &str,
) -> Result<Stamper, String> {
    if request.is_desktop_operator() {
        return Ok(Stamper::Operator);
    }
    let id = incident_issue_id.to_string();
    let owner = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move { root_threads_conn(conn, std::slice::from_ref(&id)).await })
        })
        .await
        .map_err(|error| error.to_string())?
        .remove(incident_issue_id);
    let Some(owner) = owner else {
        return Err(format!(
            "{incident_label} belongs to no thread, so only the operator links a fix to it; nothing was applied."
        ));
    };
    let name = thread_name(db, orch, &owner).await;
    match calling_thread(orch, request).await {
        Ok(caller) if caller == owner => Ok(Stamper::Thread { id: owner, name }),
        _ => Err(format!(
            "Only {name} ({incident_label}'s owning thread) or the operator links a fix to a main incident; nothing was applied."
        )),
    }
}

/// `PROJECT/N` of one `fixedBy` entry: an issue address, `PROJECT/N`, or a
/// bare `N` or `#N` of the incident's project.
fn parse_fix(raw: &str, project: &str) -> Result<(String, i32), String> {
    let refused = || {
        format!(
            "fixedBy names issues by address (cairn://p/PROJECT/N), PROJECT/N or N; '{raw}' is none of these, so nothing was applied."
        )
    };
    let rest = raw.trim();
    let rest = rest.strip_prefix("cairn://p/").unwrap_or(rest);
    let rest = rest.trim_start_matches('#');
    let (key, number) = match rest.split_once('/') {
        Some((key, number)) => (key, number),
        None => (project, rest),
    };
    let number = number.parse::<i32>().map_err(|_| refused())?;
    if key.is_empty() || number <= 0 {
        return Err(refused());
    }
    Ok((cairn_uri::canonical_project(key), number))
}

/// Replace the fixes linked to issue `project/number` with `fixed_by`; an
/// empty list clears them. Settles the run queue so the tier follows on the
/// next pass.
pub async fn set(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project: &str,
    number: i32,
    fixed_by: &[String],
) -> Result<String, String> {
    let project = cairn_uri::canonical_project(project);
    let label = format!("{project}/{number}");
    let db = orch.db.for_project(&project).await;
    let incident = super::relations::issue_id_for_project_number(&db, &project, number)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Issue {label} not found"))?;
    let stamper = authorize(orch, request, &db, &incident, &label).await?;
    let mut fixes = Vec::new();
    for raw in fixed_by {
        let (key, n) = parse_fix(raw, &project)?;
        let fix_label = format!("{key}/{n}");
        let fix_db = orch.db.for_project(&key).await;
        let id = super::relations::issue_id_for_project_number(&fix_db, &key, n)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("Issue {fix_label} not found; nothing was applied."))?;
        fixes.push((id, fix_label));
    }
    let now = orch.services.clock.now();
    let authorship = match &stamper {
        Stamper::Operator => crate::routes::installation_machine_origin(orch)?,
        Stamper::Thread { .. } => {
            let agent = run_context::authenticated_agent(&orch.db, request).await?;
            let (author, appearance) = agent.appearance(now)?;
            IssueAuthorship::new(author, appearance).map_err(|error| error.to_string())?
        }
    };
    let stamp = FixStamp {
        by: stamper.by(),
        authorship,
    };
    let change = db
        .write(|conn| {
            let (incident, label, fixes, stamp) = (
                incident.clone(),
                label.clone(),
                fixes.clone(),
                stamp.clone(),
            );
            Box::pin(async move {
                main_incidents_store::set_fix_links_conn(
                    conn, &incident, &label, &fixes, &stamp, now,
                )
                .await
            })
        })
        .await
        .map_err(|error| error.to_string())??;
    if let Err(error) = crate::execution::queue::settle(orch).await {
        log::warn!("run queue could not settle after a fix link: {error}");
    }
    Ok(reply(&label, &stamper.by(), &change))
}

fn reply(label: &str, by: &str, change: &FixLinkChange) -> String {
    let mut lines = Vec::new();
    if !change.added.is_empty() {
        lines.push(format!(
            "Linked {} as fixing {label} (by {by}); queued work on it leads the run queue while {label}'s incident is open.",
            change.added.join(", ")
        ));
    }
    if !change.kept.is_empty() {
        lines.push(format!("Still linked: {}.", change.kept.join(", ")));
    }
    if !change.cleared.is_empty() {
        lines.push(format!(
            "Cleared the link from {}.",
            change.cleared.join(", ")
        ));
    }
    if lines.is_empty() {
        lines.push(format!("{label} has no linked fixes; nothing changed."));
    }
    lines.join(" ")
}

#[cfg(test)]
#[path = "incident_fix_tests.rs"]
mod tests;
