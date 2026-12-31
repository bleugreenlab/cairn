use super::readdressed;

use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::HashSet;

pub(crate) const NO_WRITE_OUTCOME: &str = "No outcome record for this write in this job. Its effect is unknown: read the targets it named to establish what happened.";

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_job_write(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    write_id: &str,
) -> Result<String, String> {
    let job_id = resolve_node_or_task_job_id_for_read(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await?;
    let uri = match task_name {
        Some(task) => cairn_uri::build_task_write_uri(
            project_key,
            number,
            exec_seq,
            node_name,
            task,
            write_id,
        ),
        None => cairn_uri::build_node_write_uri(project_key, number, exec_seq, node_name, write_id),
    };
    let name = crate::calls::WriteName::SentOrToolUse;
    if let Some((address, page)) =
        crate::calls::write_named(orch, db, project_key, &job_id, write_id, name).await?
    {
        return Ok(match readdressed(&uri, &address) {
            Some(adjusted) => format!("{adjusted}\n\n{page}"),
            None => page,
        });
    }
    match write_outcome(db, &job_id, write_id, name).await? {
        Some(outcome) => Ok(format!("# {uri}\n\n{outcome}")),
        None => Err(NO_WRITE_OUTCOME.to_string()),
    }
}

pub(crate) async fn write_outcome(
    db: &LocalDb,
    job_id: &str,
    write_id: &str,
    name: crate::calls::WriteName,
) -> Result<Option<String>, String> {
    use cairn_core::internal::callback::write_replay as replay;
    let by_tool_use = name == crate::calls::WriteName::SentOrToolUse;
    let (job_id, write_id) = (job_id.to_string(), write_id.to_string());
    let found = db
        .read(move |conn| {
            let (job_id, write_id) = (job_id.clone(), write_id.clone());
            Box::pin(async move {
                if let Some(row) = cairn_db::storage::address_lookup::WRITE_BY_CALLBACK
                    .fetch_one(conn, (write_id.as_str(),))
                    .await?
                {
                    let run_id = row.text(0)?;
                    let owned = conn
                        .query(
                            "SELECT 1 FROM runs WHERE id = ?1 AND job_id = ?2",
                            (run_id.as_str(), job_id.as_str()),
                        )
                        .await?
                        .next()
                        .await?
                        .is_some();
                    if owned {
                        return Ok(Some((row.text(1)?, row.opt_text(2)?)));
                    }
                    return Ok(None);
                }
                if !by_tool_use {
                    return Ok(None);
                }
                let mut rows = conn
                    .query(
                        "SELECT l.report, l.descriptor
                           FROM runs r JOIN write_replay_ledger l
                             ON l.run_id = r.id AND l.tool_use_id = ?2
                          WHERE r.job_id = ?1
                          LIMIT 1",
                        (job_id.as_str(), write_id.as_str()),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok((row.text(0)?, row.opt_text(1)?)))
                    .transpose()
            })
        })
        .await
        .map_err(|error| format!("Could not read this write's outcome: {error}"))?;
    let Some((report, descriptor)) = found else {
        return Ok(None);
    };
    let mut out = String::new();
    if !replay::is_pending(&report) {
        out.push_str("settled\n\n");
        out.push_str(&cairn_common::delivery::change_result_text(&report).text);
        out.push('\n');
        return Ok(Some(out));
    }
    out.push_str(
        "in progress or interrupted: Cairn has recorded the call but not its final outcome. It may still be running, or it may have ended without recording one, so its effect is unknown and must not be assumed either way: read the targets below before repeating any part of it.\n",
    );
    let checkpoint = replay::blocking_checkpoint_report(&report);
    let unconfirmed = unconfirmed_items(checkpoint, descriptor.as_deref());
    if !unconfirmed.is_empty() {
        out.push_str("\nunconfirmed (read each target to establish what happened):\n");
        for (index, target, mode) in unconfirmed {
            out.push_str(&format!("- item {index}: {mode} `{target}`\n"));
        }
    }
    if let Some(checkpoint) = checkpoint {
        out.push_str("\nlast checkpoint:\n\n");
        out.push_str(&cairn_common::delivery::change_result_text(checkpoint).text);
        out.push('\n');
    }
    Ok(Some(out))
}

fn unconfirmed_items(
    checkpoint: Option<&str>,
    descriptor: Option<&str>,
) -> Vec<(usize, String, String)> {
    let Some(items) = descriptor
        .and_then(|descriptor| serde_json::from_str::<Vec<(String, String)>>(descriptor).ok())
    else {
        return Vec::new();
    };
    let report = checkpoint
        .and_then(|body| serde_json::from_str::<serde_json::Value>(body).ok())
        .unwrap_or(serde_json::Value::Null);
    let settled: HashSet<u64> = ["applied", "failures"]
        .iter()
        .filter_map(|key| report.get(*key).and_then(serde_json::Value::as_array))
        .flatten()
        .chain(
            report
                .get("unsettled")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter(|entry| {
                    matches!(
                        entry.get("state").and_then(serde_json::Value::as_str),
                        Some("not_started" | "not_applied")
                    )
                }),
        )
        .filter_map(|entry| entry.get("index").and_then(serde_json::Value::as_u64))
        .collect();
    items
        .into_iter()
        .enumerate()
        .filter(|(index, _)| !settled.contains(&(*index as u64)))
        .map(|(index, (target, mode))| (index, target, mode))
        .collect()
}
