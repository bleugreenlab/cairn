use super::readdressed;

use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core_base::storage::{LocalDb, RowExt};

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_node_batches(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    request_id: Option<&str>,
) -> Result<String, String> {
    use cairn_core::internal::runs::batches::detached;
    let job_id = match resolve_node_or_task_job_id_for_read(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await
    {
        Ok(job_id) => job_id,
        Err(error) => return Err(error),
    };
    let label = task_name.unwrap_or(node_name);
    let home = match cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id).await {
        Ok(Some(home)) => home,
        Ok(None) => return Err("Could not resolve this job's batch home.".to_string()),
        Err(error) => return Err(format!("Could not resolve this job's batch home: {error}")),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let in_flight = match open_batch_waits(db, &job_id).await {
        Ok(waits) => waits,
        Err(error) => {
            return Err(format!(
                "Could not read this job's in-flight batches: {error}"
            ))
        }
    };
    if let Some(segment) = request_id {
        use cairn_db::storage::address_numbers::{resolve, Numbered};
        let request_id = match resolve(db, Numbered::RunBatch, Some(&job_id), segment).await {
            Ok(resolved) => resolved.map_or_else(|| segment.to_string(), |resolved| resolved.id),
            Err(error) => return Err(format!("Could not read run batch {segment}: {error}")),
        };
        let received = format!("{home}/batches/{segment}");
        let handle = match detached::number_of_batch(db, &request_id).await? {
            Some(number) => detached::batch_uri_under(&home, Some(number), &request_id),
            None => received.clone(),
        };
        let page = batch_page(
            orch,
            db,
            project_key,
            &home,
            &job_id,
            (&request_id, &handle),
            &in_flight,
        )
        .await?;
        return Ok(match readdressed(&received, &handle) {
            Some(adjusted) => format!("{adjusted}\n\n{page}"),
            None => page,
        });
    }
    Ok(match detached::for_job(db, &job_id).await {
        Ok(batches) if batches.is_empty() && in_flight.is_empty() => format!(
            "# Batches ({label})\n\nNo run batch owned by this job is in flight or has kept running past its call. Tasks' batches live under each task's own `batches` collection.\n"
        ),
        Ok(batches) => {
            let mut out = format!("# Batches ({label})\n\nOnly this job's batches; tasks have their own `batches` collections.\n\n");
            if !in_flight.is_empty() {
                out.push_str("## In flight, their calls suspended\n\n");
                for wait in &in_flight {
                    let progress = detached::live_progress(orch, &wait.request_id)
                        .map(|progress| format!("; {}", progress.describe(now_ms)))
                        .unwrap_or_default();
                    out.push_str(&format!(
                        "- `{}` '{}'{progress}{}\n",
                        detached::batch_uri_under(&home, wait.number, &wait.request_id),
                        wait.label.as_deref().unwrap_or("unnamed"),
                        cairn_core::internal::runs::batches::progress::brief_suffix(
                            &wait.request_id
                        )
                    ));
                }
                out.push('\n');
            }
            if !batches.is_empty() {
                out.push_str("## Outlived their calls\n\n");
            }
            for batch in batches {
                let live = detached::live_state(orch, &batch);
                out.push_str(&format!(
                    "- {}\n",
                    detached::summary_line(&batch, &home, &live)
                ));
            }
            out.push_str("\nCancel one in flight with an `action:\"cancel\"` patch on its own address.\n");
            out
        }
        Err(error) => return Err(format!("Could not read this job's batches: {error}")),
    })
}

#[allow(clippy::too_many_arguments)]
async fn batch_page(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    home: &str,
    job_id: &str,
    (request_id, handle): (&str, &str),
    in_flight: &[OpenBatchWait],
) -> Result<String, String> {
    use cairn_core::internal::runs::batches::detached;
    let shown = format!("`{handle}`");
    let in_ledger = db
        .query_opt_text(
            "SELECT job_id FROM run_batch_requests WHERE request_id = ?1",
            (request_id.to_string(),),
        )
        .await
        .map_err(|error| format!("Could not read run batch {shown}: {error}"))?
        .is_some_and(|owner| owner == job_id);
    match detached::load(db, request_id).await {
        Ok(Some(batch)) if batch.job_id == job_id => {
            let cancellable = matches!(
                batch.state,
                detached::DetachedState::Parked | detached::DetachedState::Running
            ) && !in_flight
                .iter()
                .any(|wait| wait.request_id == request_id && wait.state == "resolving");
            render_batch(orch, project_key, (request_id, handle), cancellable).await
        }
        Ok(None) if in_flight.iter().any(|wait| wait.request_id == request_id) => {
            let cancellable = in_flight
                .iter()
                .any(|wait| wait.request_id == request_id && wait.state == "pending");
            render_batch(orch, project_key, (request_id, handle), cancellable).await
        }
        Ok(None)
            if detached::live_owner(request_id).is_some_and(|owner| owner.job_id == job_id) =>
        {
            render_batch(orch, project_key, (request_id, handle), true).await
        }
        Ok(None) if in_ledger => {
            render_batch(orch, project_key, (request_id, handle), false).await
        }
        Ok(Some(batch)) => Err(match cairn_core_base::jobs::queries::home_uri_for_job(db, &batch.job_id).await {
            Ok(Some(owner)) => format!(
                "Run batch {shown} belongs to a different job. Read `{}`. This collection lists only batches owned by `{home}`, not its tasks.",
                detached::batch_uri_under(&owner, batch.number, &batch.request_id)
            ),
            _ => format!("Run batch {shown} exists but belongs to a different job, not `{home}`."),
        }),
        Ok(None) => Err(format!(
            "No run batch {shown} was found. This collection lists only batches owned by `{home}`, not its tasks."
        )),
        Err(error) => Err(format!("Could not read run batch {shown}: {error}")),
    }
}

pub(crate) async fn run_page(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    home: &str,
    job_id: &str,
    (request_id, handle): (&str, &str),
) -> Result<String, String> {
    let in_flight = open_batch_waits(db, job_id).await?;
    batch_page(
        orch,
        db,
        project_key,
        home,
        job_id,
        (request_id, handle),
        &in_flight,
    )
    .await
}

struct OpenBatchWait {
    request_id: String,
    label: Option<String>,
    state: String,
    number: Option<cairn_core::internal::runs::batches::detached::BatchNumber>,
}

async fn open_batch_waits(db: &LocalDb, job_id: &str) -> Result<Vec<OpenBatchWait>, String> {
    db.query_all(
        "SELECT json_extract(w.condition_json, '$.request_id'), json_extract(w.condition_json, '$.label'), w.state,
                (SELECT r.number FROM run_batch_requests r
                  WHERE r.request_id = json_extract(w.condition_json, '$.request_id')),
                (SELECT r.call_number FROM run_batch_requests r
                  WHERE r.request_id = json_extract(w.condition_json, '$.request_id'))
           FROM agent_waits w
          WHERE w.job_id = ?1 AND w.state IN ('pending', 'resolving')
            AND json_extract(w.condition_json, '$.kind') = 'run_batch'
          ORDER BY w.created_at DESC",
        (job_id.to_string(),),
        |row| {
            Ok(OpenBatchWait {
                request_id: row.text(0)?,
                label: row.opt_text(1)?,
                state: row.text(2)?,
                number: cairn_core::internal::runs::batches::detached::BatchNumber::of(
                    row.opt_i64(4)?,
                    row.opt_i64(3)?,
                ),
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn unsettled_lines(handle: &str) -> String {
    format!(
        "\nCancel this batch only: `write({{changes:[{{target:\"{handle}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})`. A call waiting on it resumes with a cancelled result, and it releases its branch; a commit it is already writing stands. One that no runner task or machine holds (an earlier runner placed it) is settled as lost, with its outcome unknown.\n\n{}\n",
        cairn_core::internal::runs::batches::detached::wait_line(handle)
    )
}

async fn render_batch(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project: &str,
    (request_id, handle): (&str, &str),
    cancellable: bool,
) -> Result<String, String> {
    let mut out =
        crate::request_lifecycle::read_request_as(orch, project, request_id, false, Some(handle))
            .await?;
    if cancellable {
        out.push_str(&unsettled_lines(handle));
    }
    Ok(out)
}
