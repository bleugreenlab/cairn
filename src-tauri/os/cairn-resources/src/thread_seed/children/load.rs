use std::collections::HashMap;

use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

use super::{CensusApproval, CensusMissingOutput, ChildStatus};
use crate::common::read_resource;
use crate::thread_seed::Orchestrator;

// WHY: Turso keeps no statistics. Left to choose, it drove these statements
// from the facet tables and scanned them whole, so each names the indexes that
// start from the thread's children and seek each facet per child.
pub(in crate::thread_seed) const CHILDREN_SQL: &str =
    "SELECT child.id, p.key, child.number, child.title, child.status,
            parent_project.key, parent.number,
            COALESCE(child.merged_at, child.closed_at, child.done_at, child.completed_at),
            child.done_title
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN projects p ON p.id = child.project_id
       LEFT JOIN issues parent ON parent.id = child.parent_issue_id
       LEFT JOIN projects parent_project ON parent_project.id = parent.project_id
      WHERE child.parent_thread_id = ?1
      ORDER BY child.number ASC";

pub(in crate::thread_seed) const CHILD_NODES_SQL: &str = concat!("SELECT child.id, COALESCE(j.node_name, j.uri_segment),
            CASE WHEN j.status = 'running'
                       AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id
                                         AND NOT ", cairn_db::primer_run_sql!("r"), ")
                 THEN 'not_launched' ELSE j.status END,
            j.id
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       CROSS JOIN jobs j INDEXED BY idx_jobs_issue_id ON j.issue_id = child.id
       CROSS JOIN executions e INDEXED BY idx_executions_hold_facts ON e.id = j.execution_id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (", cairn_db::resolved_issue_statuses_sql!(), ")
        AND j.parent_job_id IS NULL
        AND e.seq = (SELECT MAX(latest.seq) FROM executions latest
                      WHERE latest.issue_id = child.id)
        AND j.id = (SELECT latest.id FROM jobs latest
                     WHERE latest.execution_id = j.execution_id
                       AND COALESCE(latest.recipe_node_id, latest.uri_segment, latest.node_name, latest.id)
                         = COALESCE(j.recipe_node_id, j.uri_segment, j.node_name, j.id)
                     ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1)
      ORDER BY j.created_at ASC");

pub(in crate::thread_seed) const CHILD_PRS_SQL: &str = concat!(
    "SELECT child.id, m.github_pr_number, m.status, m.id
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN merge_requests m ON m.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
        AND (m.github_pr_number > 0 OR m.status = 'open')
      ORDER BY m.opened_at ASC, m.id"
);

pub(in crate::thread_seed) const CHILD_QUESTIONS_SQL: &str = concat!(
    concat!(
        "SELECT child.id, COUNT(*)
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN runs r INDEXED BY idx_runs_issue_id ON r.issue_id = child.id
       JOIN prompts p INDEXED BY idx_prompts_run_id ON p.run_id = r.id
       JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
       LEFT JOIN turns pt ON pt.id = p.turn_id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")
        AND p.answered_at IS NULL
        AND "
    ),
    cairn_db::pending_question_sql!(),
    "
      GROUP BY child.id"
);

pub(in crate::thread_seed) const CHILD_CHECKS_SQL: &str = concat!(
    "SELECT child.id, o.check_name, o.job_id, o.ran_at
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN jobs j ON j.issue_id = child.id
       JOIN check_result_observations o ON o.job_id = j.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
      ORDER BY o.ran_at ASC"
);

macro_rules! child_run_newest_event {
    () => {
        "(SELECT e.timestamp FROM events e INDEXED BY idx_events_run_sequence
              WHERE e.run_id = r.id
              ORDER BY e.sequence DESC LIMIT 1)"
    };
}

pub(in crate::thread_seed) const CHILD_ACTIVITY_SQL: &str = concat!(
    "SELECT child.id,
            COALESCE(
              (SELECT m.last_event_at FROM history_tier_runs m
                 JOIN history_tier h ON h.scope_id = m.scope_id
                WHERE m.run_id = r.id AND h.evicted_at IS NOT NULL),
              ",
    child_run_newest_event!(),
    concat!(
        ")
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN runs r ON r.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")"
    )
);

const CHILD_ACTIVITY_HOT_SQL: &str = concat!(
    "SELECT child.id, ",
    child_run_newest_event!(),
    concat!(
        "
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN runs r ON r.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")"
    )
);

pub(in crate::thread_seed) fn child_activity_sql(db: &LocalDb) -> &'static str {
    if cairn_core_base::storage::events::history::archived_run_sql(db, "r.id") == "0" {
        CHILD_ACTIVITY_HOT_SQL
    } else {
        CHILD_ACTIVITY_SQL
    }
}

#[track_caller]
pub(in crate::thread_seed) fn thread_rows<'s, T, F>(
    db: &'s LocalDb,
    sql: &'static str,
    thread_id: &str,
    row: F,
) -> impl std::future::Future<Output = Result<Vec<T>, String>> + 's
where
    T: Send + 'static,
    F: Fn(&cairn_db::turso::Row) -> DbResult<Option<T>> + Send + 'static,
{
    let thread_id = thread_id.to_owned();
    read_resource(db, move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(sql, params![thread_id])
                .await
                .map_err(|error| error.to_string())?;
            let mut out = Vec::new();
            while let Some(next) = rows.next().await.map_err(|error| error.to_string())? {
                if let Some(value) = row(&next).map_err(|error| error.to_string())? {
                    out.push(value);
                }
            }
            Ok(out)
        })
    })
}

pub(in crate::thread_seed) async fn hydrate_armed_merges(
    orch: Option<&Orchestrator>,
    db: &LocalDb,
    children: &mut [ChildStatus],
) {
    if let Some(orch) = orch {
        for child in children {
            for mr_id in &child.open_merge_requests {
                match cairn_pr::armed_merge::read_status(orch, db, mr_id).await {
                    Ok(Some(status)) => child.armed_merges.push(status.to_string()),
                    Ok(None) => {}
                    Err(error) => child
                        .armed_merges
                        .push(format!("Merge readiness unavailable: {error}")),
                }
            }
        }
    }
}

pub(in crate::thread_seed) async fn load_children(
    db: &LocalDb,
    thread_id: Option<&str>,
    _observer: &WorkObserver,
) -> Result<Vec<ChildStatus>, String> {
    let Some(thread_id) = thread_id else {
        return Ok(Vec::new());
    };
    let mut children: Vec<ChildStatus> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut approvers: HashMap<String, String> = HashMap::new();

    let enumerated = thread_rows(db, CHILDREN_SQL, thread_id, |row| {
        let approver = match (row.opt_text(5)?, row.opt_i64(6)?) {
            (Some(key), Some(number)) => Some(format!("{key}/{number}")),
            _ => None,
        };
        Ok(Some((
            row.text(0)?,
            cairn_uri::build_issue_uri(&row.text(1)?, row.i64(2)? as i32),
            row.text(3)?,
            row.text(4)?,
            approver,
            row.opt_i64(7)?,
            row.opt_text(8)?,
        )))
    })
    .await?;
    let parent_ids = enumerated
        .iter()
        .map(|row| row.0.clone())
        .collect::<Vec<_>>();
    let nested = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core_base::issues::queries::direct_children_conn(conn, &parent_ids)
                .await
                .map_err(|error| error.to_string())
        })
    })
    .await?;
    for (id, uri, title, status, approver, resolved_at, done_report) in enumerated {
        let child_progress = nested
            .get(&id)
            .and_then(|children| crate::issue::child_progress(children));
        if let Some(approver) = approver {
            approvers.insert(id.clone(), approver);
        }
        at.insert(id, children.len());
        let done_report = done_report.filter(|_| status == "done");
        children.push(ChildStatus {
            uri,
            title,
            status,
            child_progress,
            nodes: Vec::new(),
            failures: Vec::new(),
            pr: None,
            open_merge_requests: Vec::new(),
            armed_merges: Vec::new(),
            checks: Vec::new(),
            unanswered_questions: 0,
            last_activity_at: None,
            resolved_at,
            done_report,
            held: Vec::new(),
            wont_start: Vec::new(),
            approvals: Vec::new(),
            missing_outputs: Vec::new(),
        });
    }
    let unresolved: Vec<String> = at
        .iter()
        .filter(|(_, index)| !children[**index].is_resolved())
        .map(|(id, _)| id.clone())
        .collect();
    if unresolved.is_empty() {
        return Ok(children);
    }

    let ids = unresolved.clone();
    let gated = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::internal::execution::gates::census::gated_executions_for_issues_conn(
                conn, &ids,
            )
            .await
            .map_err(|error| error.to_string())
        })
    })
    .await?;
    for (issue_id, executions) in gated {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.held = executions.held.into_iter().map(|held| held.line).collect();
            child.wont_start = executions
                .wont_start
                .into_iter()
                .map(|held| held.line)
                .collect();
        }
    }

    let scope =
        cairn_core::internal::execution::approvals::ApprovalScope::Issues(unresolved.clone());
    if let Ok(blocked) = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::internal::execution::missing_output::blocked_on_output_conn(conn, &scope)
                .await
                .map_err(|error| error.to_string())
        })
    })
    .await
    {
        for missing in blocked {
            if let Some(child) = at.get(&missing.issue_id).map(|index| &mut children[*index]) {
                child.missing_outputs.push(CensusMissingOutput {
                    node: missing.node_name.clone(),
                    what: missing.what().to_string(),
                    since: missing.since,
                    unhanded: missing.unhanded_since.is_some(),
                });
            }
        }
    }

    let scope = cairn_core::internal::execution::approvals::ApprovalScope::Issues(unresolved);
    if let Ok(approvals) = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::internal::execution::approvals::pending_approvals_conn(conn, &scope)
                .await
                .map_err(|error| error.to_string())
        })
    })
    .await
    {
        for approval in approvals {
            if let Some(child) = at
                .get(&approval.issue_id)
                .map(|index| &mut children[*index])
            {
                child.approvals.push(CensusApproval {
                    node: approval.node_name.clone(),
                    what: approval.what().to_string(),
                    approver: approvers.get(&approval.issue_id).cloned(),
                    artifact_uri: approval.artifact_uri.clone(),
                    pending_since: approval.pending_since,
                    deferred_until: approval.deferral.map(|deferral| deferral.until_rendered),
                });
            }
        }
    }

    let nodes = thread_rows(db, CHILD_NODES_SQL, thread_id, |row| {
        Ok(
            match (row.text(0), row.opt_text(1), row.text(2), row.text(3)) {
                (Ok(issue_id), Ok(Some(name)), Ok(status), Ok(job_id)) => {
                    Some((issue_id, name, status, job_id))
                }
                _ => None,
            },
        )
    })
    .await
    .unwrap_or_default();
    for (issue_id, name, status, job_id) in nodes {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            if status == "failed" {
                let reason = read_resource(db, move |conn| {
                    Box::pin(async move {
                        cairn_attention::delivery::job_failure_reason_conn(conn, &job_id)
                            .await
                            .map_err(|error| error.to_string())
                    })
                })
                .await
                .ok()
                .flatten();
                child.failures.push(match reason {
                    Some(reason) => format!("{name} Failed: {reason}"),
                    None => format!("{name} Failed"),
                });
            }
            child.nodes.push((name, status));
        }
    }

    let prs = thread_rows(db, CHILD_PRS_SQL, thread_id, |row| {
        Ok(Some((
            row.text(0)?,
            row.opt_i64(1)?,
            row.text(2)?,
            row.text(3)?,
        )))
    })
    .await
    .unwrap_or_default();
    for (issue_id, number, status, mr_id) in prs {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            if status == "open" {
                child.open_merge_requests.push(mr_id);
            }
            if let Some(number) = number.filter(|number| *number > 0) {
                child.pr = Some((number, status));
            }
        }
    }

    let questions = thread_rows(db, CHILD_QUESTIONS_SQL, thread_id, |row| {
        Ok(match (row.text(0), row.i64(1)) {
            (Ok(issue_id), Ok(count)) => Some((issue_id, count)),
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    for (issue_id, count) in questions {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.unanswered_questions = count;
        }
    }

    let checks = thread_rows(db, CHILD_CHECKS_SQL, thread_id, |row| {
        Ok(match (row.text(0), row.text(1), row.text(2), row.i64(3)) {
            (Ok(issue_id), Ok(name), Ok(job_id), Ok(ran_at)) => {
                Some((issue_id, name, job_id, ran_at))
            }
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    let mut newest: Vec<(usize, String, String, i64)> = Vec::new();
    for (issue_id, name, job_id, ran_at) in checks {
        let Some(&index) = at.get(&issue_id) else {
            continue;
        };
        match newest
            .iter_mut()
            .find(|(child, known, _, _)| *child == index && *known == name)
        {
            Some(entry) => (entry.2, entry.3) = (job_id, ran_at),
            None => newest.push((index, name, job_id, ran_at)),
        }
    }
    let verdicts = cairn_checks::verdict::job_observation_verdicts(
        db,
        newest
            .iter()
            .map(|(_, name, job_id, ran_at)| (job_id.clone(), name.clone(), *ran_at))
            .collect(),
    )
    .await
    .unwrap_or_else(|error| {
        log::debug!("thread {thread_id} child checks unjudged: {error}");
        Vec::new()
    });
    for ((index, name, _, _), verdict) in newest.into_iter().zip(verdicts) {
        if let Some(verdict) = verdict {
            children[index].checks.push((name, verdict.state));
        }
    }

    let activity = thread_rows(db, child_activity_sql(db), thread_id, |row| {
        Ok(match (row.text(0), row.opt_i64(1)) {
            (Ok(issue_id), Ok(Some(timestamp))) => Some((issue_id, timestamp)),
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    for (issue_id, timestamp) in activity {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.last_activity_at = child.last_activity_at.max(Some(timestamp));
        }
    }

    Ok(children)
}
