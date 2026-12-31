use cairn_core_base::storage::{RowExt, TrackedConnection};

pub(crate) async fn dated_batch_rows(
    conn: &TrackedConnection,
    keys: Vec<(String, String)>,
) -> cairn_db::storage::DbResult<Vec<((String, String), String)>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let binds = vec!["(?,?)"; keys.len()].join(",");
    let sql = format!(
        "WITH asked(request_id, job_id) AS (VALUES {binds})
         SELECT a.request_id, COALESCE(t.name, j.uri_segment, a.job_id),
                CASE WHEN json_valid(p.payload_json)
                     THEN substr(json_extract(p.payload_json, '$.commands[0].description'), 1, 100)
                END,
                substr(r.machine, 1, 100),
                COALESCE(r.result_outcome, CASE WHEN d.state IN ('settled','lost') THEN substr(d.verdict, 1, 100) END),
                COALESCE(r.result_ms, CASE WHEN d.state IN ('settled','lost') THEN d.settled_ms END),
                COALESCE(substr(r.ran_commit, 1, 65), CASE WHEN json_valid(d.settlement_json)
                     THEN substr(json_extract(d.settlement_json, '$.snapshot_attribution.ran_commit'), 1, 65)
                END), r.started_ms, a.job_id
           FROM asked a
           LEFT JOIN run_batch_requests r ON r.request_id=a.request_id AND r.job_id=a.job_id
           LEFT JOIN run_batch_detached d ON d.request_id=a.request_id AND d.job_id=a.job_id
           LEFT JOIN run_batch_payloads p ON p.request_id=a.request_id AND p.job_id=a.job_id
           JOIN jobs j ON j.id=a.job_id
           LEFT JOIN threads t ON t.id=j.thread_id AND t.session_job_id=j.id
          WHERE r.request_id IS NOT NULL OR d.request_id IS NOT NULL"
    );
    let binds: Vec<_> = keys
        .into_iter()
        .flat_map(|(id, owner)| [id, owner])
        .collect();
    let mut rows = conn.query(&sql, binds).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        use crate::status::{dated_fact, label};
        let owner = label(&row.text(1)?);
        let name = row
            .opt_text(2)?
            .map(|name| label(&name))
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "Batch".into());
        let mut fact = format!("{name} · owner {owner}");
        if let Some(machine) = row.opt_text(3)? {
            fact.push_str(&format!(" · on {}", label(&machine)));
        }
        if let Some(commit) = row.opt_text(6)?.filter(|commit| {
            matches!(commit.len(), 40 | 64) && commit.bytes().all(|byte| byte.is_ascii_hexdigit())
        }) {
            fact.push_str(&format!(" · against {commit}"));
        }
        let settled_ms = row.opt_i64(5)?;
        let outcome = row.opt_text(4)?;
        let fact = if settled_ms.is_some() || outcome.is_some() {
            if let Some(outcome) = outcome {
                let outcome = match outcome.as_str() {
                    "succeeded"
                    | "failed"
                    | "timed out"
                    | "finished"
                    | "it was cancelled"
                    | "it could not execute"
                    | "its outcome is unknown"
                    | "its commands ran but their changes could not be published"
                    | "suspended on an item's own approval" => outcome.as_str(),
                    _ if recorded_item_failure(&outcome) => outcome.as_str(),
                    _ if outcome.starts_with("it was never placed") => "it was never placed",
                    _ => "no specific recorded outcome",
                };
                fact.push_str(&format!(" · {outcome}"));
            }
            dated_fact(fact, "settled", settled_ms.map(|ms| ms.div_euclid(1000)))
        } else {
            fact.push_str(" · no recorded outcome");
            dated_fact(
                fact,
                "started",
                row.opt_i64(7)?.map(|ms| ms.div_euclid(1000)),
            )
        };
        out.push(((row.text(0)?, row.text(8)?), fact));
    }
    Ok(out)
}

fn recorded_item_failure(outcome: &str) -> bool {
    let Some((failed, total)) = outcome
        .strip_suffix(" items failed")
        .and_then(|counts| counts.split_once(" of "))
    else {
        return false;
    };
    match (failed.parse::<usize>(), total.parse::<usize>()) {
        (Ok(failed), Ok(total)) => failed > 0 && failed <= total,
        _ => false,
    }
}

pub(crate) async fn dated_artifact_rows(
    conn: &TrackedConnection,
    ids: Vec<String>,
) -> cairn_db::storage::DbResult<Vec<(String, String)>> {
    use cairn_core::internal::clock::stamp;
    use cairn_core::internal::execution::approvals::{pending_approvals_conn, ApprovalScope};

    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = cairn_db::sql::placeholders(ids.len());
    let sql = format!(
        "SELECT a.id, a.job_id, a.output_name, a.version, a.created_at, a.confirmed,
                a.updated_at, m.status, m.opened_at, m.merged_at, m.closed_at, m.github_fetched_at
           FROM artifacts a LEFT JOIN merge_requests m ON a.output_name = 'create-pr' AND m.job_id = a.job_id
          WHERE a.id IN ({binds})"
    );
    let mut rows = conn.query(&sql, ids).await?;
    let mut versions = Vec::new();
    let mut jobs = std::collections::BTreeSet::new();
    while let Some(row) = rows.next().await? {
        jobs.insert(row.text(1)?);
        versions.push(row);
    }
    drop(rows);
    let pending: std::collections::BTreeMap<_, _> =
        pending_approvals_conn(conn, &ApprovalScope::Jobs(jobs.into_iter().collect()))
            .await?
            .into_iter()
            .map(|approval| (approval.artifact_id.clone(), approval))
            .collect();
    let mut out = Vec::new();
    for row in versions {
        let id = row.text(0)?;
        let name = row.opt_text(2)?.unwrap_or_else(|| "artifact".into());
        let version = row.i64(3)?;
        let status = if let Some(status) = row.opt_text(7)? {
            let (role, at) = match status.as_str() {
                "open" => ("opened", row.opt_i64(8)?),
                "merged" => ("merged", row.opt_i64(9)?),
                "closed" => ("closed", row.opt_i64(10)?),
                _ => ("observed", row.opt_i64(11)?),
            };
            at.and_then(stamp).map(|at| {
                if role == "observed" {
                    format!("{status}, observed {at}")
                } else {
                    format!("{role} {at}")
                }
            })
        } else if row.i64(5)? != 0 {
            stamp(row.i64(6)?).map(|at| format!("confirmed {at}"))
        } else if let Some(approval) = pending.get(&id) {
            match &approval.deferral {
                Some(deferral) => {
                    stamp(deferral.created_at).map(|at| format!("deferred since {at}"))
                }
                None => stamp(approval.pending_since)
                    .map(|at| format!("awaiting confirmation since {at}")),
            }
        } else {
            stamp(row.i64(4)?).map(|at| format!("written {at}"))
        };
        let fact = match status {
            Some(status) => format!("{} v{version} · {status}", crate::status::label(&name)),
            None => "Status unavailable: no persisted date for the artifact state.".into(),
        };
        out.push((id, fact));
    }
    Ok(out)
}
