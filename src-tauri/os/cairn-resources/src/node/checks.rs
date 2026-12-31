use crate::common::{load_node_job, load_task_job};

use cairn_uri::{build_node_checks_uri, build_task_checks_uri};

pub(crate) async fn read_node_checks(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> Result<String, String> {
    let job = match load_node_job(&orch.db.local, project_key, number, exec_seq, node_name).await {
        Ok(job) => job,
        Err(error) => return Err(error),
    };
    let uri = build_node_checks_uri(project_key, number, exec_seq, node_name);
    let mut out = format!("# Checks \u{2014} {node_name}\n\n`{uri}`\n");
    if let cairn_uri::NodeAddress::Thread { home } =
        cairn_uri::NodeAddress::new(number, exec_seq, node_name)
    {
        out.push_str(&thread_checks_body(orch, project_key, &home.path(), &job.id).await);
        return Ok(out);
    }
    if cairn_core::internal::execution::checks_settlement::wave_in_flight(orch, &job.id)
        .await
        .unwrap_or(false)
    {
        out.push_str(&format!(
            "\nA check wave is in flight. Wait for it to settle instead of re-reading: `run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{uri}\",on:\"settled\"}}}}]}})`.\n"
        ));
    }
    match cairn_core::internal::execution::checks_turn_end::render_turn_end_checks_section(
        orch,
        &job.id,
        cairn_core::internal::execution::checks_turn_end::PlacementDetail::Full,
    )
    .await
    {
        Some(section) => {
            out.push('\n');
            out.push_str(section.trim_start_matches('\n'));
        }
        None => {
            let why = cairn_core::internal::execution::checks_turn_end::turn_end_checks_absence(
                orch, &job.id,
            )
            .await;
            out.push_str(&format!("\n{why}\n"));
        }
    }
    if let Some(requested) =
        crate::check_requests::requested_section(orch, project_key, &job.id).await
    {
        out.push_str(&requested);
    }
    Ok(out)
}

async fn thread_checks_body(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project_key: &str,
    thread: &str,
    job_id: &str,
) -> String {
    let ledger = cairn_uri::build_project_check_results_uri(project_key, "<revision>");
    let mut out = format!(
        "\nThread '{thread}' has no branch, so no turn-end checks run for it. It files check \
         requests that name a revision, and each records into the project ledger at `{ledger}` \
         (for example `{}`).\n",
        cairn_uri::build_project_check_results_uri(project_key, "main")
    );
    match crate::check_requests::requested_section(orch, project_key, job_id).await {
        Some(requested) => out.push_str(&requested),
        None => out.push_str(
            "\nNo check requests filed yet. File one with \
             write({changes:[{target:\"cairn:~/checks\",mode:\"append\",payload:{suite:\"<suite>\",revision:\"main\"}}]}).\n",
        ),
    }
    out
}

pub(crate) async fn read_task_checks(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> Result<String, String> {
    let (_parent_job, task_job) = match load_task_job(
        &orch.db.local,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await
    {
        Ok(resolved) => resolved,
        Err(error) => return Err(error),
    };
    let uri = build_task_checks_uri(project_key, number, exec_seq, node_name, task_name);
    let mut out = format!("# Checks — {task_name}\n\n{uri}\n");
    match cairn_core::internal::execution::checks_turn_end::render_turn_end_checks_section(
        orch,
        &task_job.id,
        cairn_core::internal::execution::checks_turn_end::PlacementDetail::Full,
    )
    .await
    {
        Some(section) => {
            out.push('\n');
            out.push_str(section.trim_start_matches('\n'));
        }
        None => {
            let why = cairn_core::internal::execution::checks_turn_end::turn_end_checks_absence(
                orch,
                &task_job.id,
            )
            .await;
            out.push_str(&format!("\n{why}\n"));
        }
    }
    if let Some(requested) =
        crate::check_requests::requested_section(orch, project_key, &task_job.id).await
    {
        out.push_str(&requested);
    }
    Ok(out)
}
