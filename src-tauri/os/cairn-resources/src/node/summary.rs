use super::artifacts::review_state;
use super::standing::{
    cut_turn_line, cut_turns_for_status, load_node_activity, load_standing_for_status,
    load_stuck_resolutions, push_missing_output, push_placement_default, render_job_summary_header,
    render_node_activity, NodeActivity, StoppedWork, WorkStanding,
};
use super::{format_node_timestamp, read_task_rows};

use crate::common::{
    find_action_run_by_node_name, find_job_by_node_name, get_direct_artifact_for_job,
    list_named_artifacts_for_job, read_resource, resolve_issue_id, visible_job_node_segment,
    ResourceActionRun, ResourceArtifact, ResourceJob,
};

use cairn_core::internal::runs::durable_suspend::{StuckPhase, StuckResolution};
use cairn_core_base::merge_requests::conflict as pr_conflict;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::job_head::CutTurns;
use cairn_uri::{
    build_node_artifact_uri_named, build_node_uri, build_task_artifact_uri_named,
    build_task_chat_uri,
};

fn describe_stuck_resolution(stuck: &StuckResolution) -> String {
    let since = format_node_timestamp(stuck.since_ms / 1_000);
    let (label, id) = (&stuck.label, &stuck.wait_id);
    match stuck.phase {
        StuckPhase::Delivering => format!(
            "**Stuck delivering a result.** Its `{label}` call settled at {since}, but handing the result back to the agent has failed since then (wait `{id}`). Cairn retries automatically every 30 seconds; the agent stays parked until it lands."
        ),
        StuckPhase::Resuming => format!(
            "**Stuck resuming.** Its `{label}` call settled at {since} and the result reached the agent's transcript, but resuming its turn has failed since then (wait `{id}`). Cairn retries automatically every 30 seconds; the agent stays parked until its turn resumes."
        ),
        StuckPhase::AwaitingContinuation => format!(
            "**Waiting for another continuation to start.** Its `{label}` call settled at {since} and the result reached the agent's transcript; its turn resumes through another continuation that has not started yet (wait `{id}`)."
        ),
    }
}

enum NodeSummaryRows {
    Job(Box<JobSummaryRows>),
    Action(ResourceActionRun),
    NotFound,
}

struct JobSummaryRows {
    job: ResourceJob,
    failure_reason: Option<String>,
    visible_node_segment: String,
    activity: Option<NodeActivity>,
    named_artifacts: Vec<ResourceArtifact>,
    pr: Option<NodePrRow>,
    work: WorkStanding,
    cut: Option<CutTurns>,
}

struct NodePrRow {
    number: Option<i32>,
    url: Option<String>,
    status: String,
    review_decision: Option<String>,
    mergeable: Option<String>,
    checks_status: Option<String>,
    additions: Option<i32>,
    deletions: Option<i32>,
    source_branch: String,
    target_branch: String,
    repo_path: String,
}

async fn load_node_pr_row(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<NodePrRow> {
    let mut rows = conn
        .query(
            "
            SELECT mr.github_pr_number, mr.github_pr_url, mr.status, mr.github_review,
                   mr.github_mergeable, mr.checks_status, mr.additions, mr.deletions,
                   mr.source_branch, mr.target_branch, p.repo_path
            FROM merge_requests mr
            JOIN projects p ON mr.project_id = p.id
            WHERE mr.job_id = ?1
            LIMIT 1
            ",
            (job_id,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok().flatten()?;
    Some(NodePrRow {
        number: row.opt_i64(0).ok()?.map(|value| value as i32),
        url: row.opt_text(1).ok()?,
        status: row.text(2).ok()?,
        review_decision: row.opt_text(3).ok()?,
        mergeable: row.opt_text(4).ok()?,
        checks_status: row.opt_text(5).ok()?,
        additions: row.opt_i64(6).ok()?.map(|value| value as i32),
        deletions: row.opt_i64(7).ok()?.map(|value| value as i32),
        source_branch: row.text(8).ok()?,
        target_branch: row.text(9).ok()?,
        repo_path: row.text(10).ok()?,
    })
}

pub(crate) async fn read_node(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    diff_full: bool,
) -> Result<String, String> {
    let routed_db = orch.db.for_project(project_key).await;
    let db = &*routed_db;
    let (key, segment) = (project_key.to_owned(), node_name.to_owned());
    let observer =
        match cairn_core::internal::execution::jobs::liveness::WorkObserver::read(orch).await {
            Ok(observer) => observer,
            Err(error) => return Err(format!("Failed to read node '{node_name}': {error}")),
        };
    let archived = cairn_core_base::storage::events::history::archived_run_sql(db, "r.id");
    let read = read_resource(db, move |conn| {
        let observer = observer.clone();
        let archived = archived.clone();
        Box::pin(async move {
            let (_, issue_id) = resolve_issue_id(conn, &key, number).await?;
            let Some(job) = find_job_by_node_name(conn, &issue_id, &segment, exec_seq).await else {
                return Ok(
                    match find_action_run_by_node_name(conn, &issue_id, &segment, exec_seq).await {
                        Some(action_run) => NodeSummaryRows::Action(action_run),
                        None => NodeSummaryRows::NotFound,
                    },
                );
            };
            let visible_node_segment = visible_job_node_segment(conn, &job).await;
            let activity = load_node_activity(conn, &job.id, &archived).await;
            let named_artifacts = list_named_artifacts_for_job(conn, &job.id).await;
            let pr = load_node_pr_row(conn, &job.id).await;
            let failure_reason = if job.status == "failed" {
                cairn_attention::delivery::job_failure_reason_conn(conn, &job.id)
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            let work = load_standing_for_status(conn, &job.id, &job.status, &observer).await;
            let cut = cut_turns_for_status(conn, &job.id, &job.status).await;
            Ok(NodeSummaryRows::Job(Box::new(JobSummaryRows {
                job,
                failure_reason,
                visible_node_segment,
                activity,
                named_artifacts,
                pr,
                work,
                cut,
            })))
        })
    });
    let JobSummaryRows {
        job,
        failure_reason,
        visible_node_segment,
        activity,
        named_artifacts,
        pr,
        work,
        cut,
    } = match read.await {
        Ok(NodeSummaryRows::Job(rows)) => *rows,
        Ok(NodeSummaryRows::Action(action_run)) => {
            return Ok(render_action_node(
                orch,
                project_key,
                number,
                exec_seq,
                node_name,
                &action_run,
                diff_full,
            )
            .await);
        }
        Ok(NodeSummaryRows::NotFound) => {
            return Err(format!(
                "Node '{}' not found for issue {}/{}",
                node_name, project_key, number
            ));
        }
        Err(error) => return Err(error),
    };

    let hold = cairn_core::messages::delivery::describe_hold(db, &job.id).await;
    let has_run = job.status == "running"
        && cairn_core_base::jobs::queries::latest_run_id_for_job(db, &job.id)
            .await
            .is_some();
    let never_launched = !has_run
        && cairn_core_base::jobs::queries::claim_predates_boot(
            &job.status,
            job.started_at.map(i64::from),
            orch.boot_at,
        );
    let admission_wait = orch.launch_admission_waits.get(&job.id);
    let launch = cairn_core::internal::execution::jobs::describe_job_launch(orch, &job.id).await;
    let preparation = orch.branch_preparation_wait(&job.id);
    let stopped =
        (hold.is_none() && admission_wait.is_none() && launch.is_none() && preparation.is_none())
            .then(|| StoppedWork::read(&job.status, work.0.as_ref(), work.1))
            .flatten();
    let mut output = render_job_summary_header(
        node_name,
        &job.status,
        job.started_at.map(i64::from),
        job.completed_at.map(i64::from),
        hold.as_ref(),
        never_launched,
        stopped.as_ref(),
    );
    if let Some(cuts) = &cut {
        output.push_str(&cut_turn_line(cuts, chrono::Utc::now().timestamp()));
    }
    push_missing_output(&mut output, db, &job.id).await;
    if !named_artifacts.is_empty() {
        if let Some(state) = review_state(db, &job.id, None).await {
            output.push_str(&state.line());
            output.push_str("\n\n");
        }
    }
    if let Some(reason) = failure_reason {
        output.push_str(&format!("Failure: {reason}\n\n"));
    }
    push_placement_default(&mut output, db, &job.id).await;
    if let Some(wait) = admission_wait.as_ref() {
        output.push_str(&wait.describe());
        output.push_str(".\n\n");
    } else if job.status == "pending" && job.started_at.is_none() {
        use cairn_core_base::jobs::queries::PendingDispatch;
        let pending = if job.delegated {
            PendingDispatch::Delegated
        } else {
            PendingDispatch::AfterRecipe
        };
        output.push_str(&cairn_core_base::jobs::queries::pending_dispatch_description(pending));
        output.push_str(".\n\n");
    }
    if let Some(launch) = launch.as_deref() {
        output.push_str(launch);
        output.push('\n');
    }
    if let Some((status, position, since_ms)) = preparation.as_ref() {
        output.push_str(
            &cairn_core::internal::orchestrator::describe_preparation_wait(
                status,
                *position,
                &format_node_timestamp(since_ms / 1_000),
            ),
        );
        output.push_str("\n\n");
    }
    if never_launched {
        output.push_str(cairn_core_base::jobs::queries::NEVER_LAUNCHED_DESCRIPTION);
        output.push_str("\n\n");
    } else if job.status == "running"
        && !has_run
        && launch.is_none()
        && preparation.is_none()
        && admission_wait.is_none()
    {
        output.push_str(cairn_core_base::jobs::queries::PREPARING_DESCRIPTION);
        output.push_str("\n\n");
    }
    let live = cairn_core::internal::runs::durable_suspend::live_resolvers(orch);
    for stuck in load_stuck_resolutions(db, std::slice::from_ref(&job.id), &live).await {
        output.push_str(&describe_stuck_resolution(&stuck));
        output.push_str("\n\n");
    }

    if let Some(activity) = &activity {
        output.push_str(&render_node_activity(activity));
        let waiting_seconds = db.query_opt(
            "SELECT unixepoch() - json_extract(e.detail_json, '$.call.eligible_since')
             FROM jobs j JOIN turns t ON t.id = j.current_turn_id
             JOIN runner_events e ON json_extract(e.detail_json, '$.turn_id') = t.id
             WHERE j.id = ?1 AND t.state = 'running' AND e.kind = 'tool_call_not_received'
               AND json_extract(e.detail_json, '$.arrived_late_after_s') IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM events a WHERE a.turn_id = t.id
                     AND +a.event_type = 'tool_result'
                     AND json_extract(a.data, '$.toolUseId') = json_extract(e.detail_json, '$.call.tool_use_id')
               )
             ORDER BY e.occurred_at_ms DESC LIMIT 1",
            (job.id.clone(),), |row| row.i64(0),
        ).await.ok().flatten();
        if let Some(seconds) = waiting_seconds {
            output.push_str(&format!(
                "\nWaiting on a tool call Cairn has no record of receiving ({} min).\n",
                seconds.max(0) / 60,
            ));
        }
        output.push('\n');
    }

    let base_uri = build_node_uri(project_key, number, exec_seq, &visible_node_segment);
    output.push_str("## Resources\n\n");
    output.push_str(&format!("- Chat: `{}/chat`\n", base_uri));

    let artifact_uris: Vec<String> = named_artifacts
        .iter()
        .map(|artifact| {
            build_node_artifact_uri_named(
                project_key,
                number,
                exec_seq,
                &visible_node_segment,
                artifact.schema_name(),
            )
        })
        .collect();
    match artifact_uris.as_slice() {
        [] => {}
        [single] => output.push_str(&format!("- Artifact: `{}`\n", single)),
        many => {
            output.push_str("- Artifacts:\n");
            for uri in many {
                output.push_str(&format!("  - `{}`\n", uri));
            }
        }
    }

    if let Some(NodePrRow {
        number: pr_number,
        url: pr_url,
        status: pr_status,
        review_decision,
        mergeable,
        checks_status,
        additions,
        deletions,
        source_branch,
        target_branch,
        repo_path,
    }) = pr
    {
        let bound = pr_number.filter(|number| *number > 0).zip(pr_url);
        if bound.is_none() && pr_status == "open" {
            output.push_str(&format!(
                "\n## Pull Request\n\nNot published: no pull request has been opened for `{source_branch}` yet. Refresh the node's PR artifact to re-check GitHub.\n"
            ));
        }
        if let Some((pr_num, url)) = bound {
            output.push_str("\n## Pull Request\n\n");
            output.push_str(&format!("PR #{}: {}\n", pr_num, url));
            output.push_str(&format!("Status: {}\n", pr_status));
            if let Some(line) = cairn_pr::submission::node_status_line(orch, db, &job.id).await {
                output.push_str(&line);
                output.push('\n');
            }

            let source_conflict: Option<pr_conflict::SourceConflicts> =
                (pr_status == "open").then(|| {
                    let view = pr_conflict::StoreView::capture(
                        &orch.jj_binary_path,
                        &orch.config_dir,
                        &repo_path,
                    );
                    pr_conflict::source_conflict_report(&view, &source_branch, Some(&target_branch))
                });
            let conflicted = source_conflict.as_ref().and_then(|c| c.report());
            let unknown = source_conflict.as_ref().and_then(|c| c.unknown());

            if let Some(review) = review_decision {
                output.push_str(&format!("Review: {}\n", review));
            }
            if conflicted.is_some() {
                output.push_str("Mergeable: CONFLICTING\n");
            } else if unknown.is_some() {
                match &mergeable {
                    Some(merge) => output.push_str(&format!(
                        "Mergeable: UNKNOWN (GitHub last reported {merge}, which cannot see a \
                         conflict recorded in the branch store)\n"
                    )),
                    None => output.push_str("Mergeable: UNKNOWN\n"),
                }
            } else if let Some(merge) = mergeable {
                output.push_str(&format!("Mergeable: {}\n", merge));
            }
            if let Some(checks) = checks_status {
                output.push_str(&format!("Checks: {}\n", checks));
            }
            if additions.is_some() || deletions.is_some() {
                let adds = additions.unwrap_or(0);
                let dels = deletions.unwrap_or(0);
                if conflicted.is_some() {
                    output.push_str(&format!(
                        "Changes: +{} -{} (stale — branch carries conflicts; resolve before trusting)\n",
                        adds, dels
                    ));
                } else {
                    output.push_str(&format!("Changes: +{} -{}\n", adds, dels));
                }
            }
            if let Some(reason) = unknown {
                output.push('\n');
                output.push_str(&pr_conflict::unknown_conflict_note(reason));
                output.push('\n');
            }
            if let Some(report) = conflicted {
                output.push_str("\n⛔ Conflicted history — cannot merge:\n");
                output.push_str(&pr_conflict::format_conflicted_commits(&report.commits));
                output.push('\n');
                output.push_str(&pr_conflict::conflict_recovery_hint(
                    &source_branch,
                    Some(&target_branch),
                ));
                output.push('\n');
            }
        }
    }

    if let Ok(todos) = cairn_core::todos::get_todos_for_job(db, &job.id).await {
        if !todos.is_empty() {
            let completed = todos.iter().filter(|t| t.status == "completed").count();
            output.push_str(&format!(
                "\n## Todos ({}/{} completed)\n\n",
                completed,
                todos.len()
            ));
            for todo in &todos {
                let icon = match todo.status.as_str() {
                    "completed" => "[✓]",
                    "in_progress" => "[→]",
                    _ => "[ ]",
                };
                let active = if todo.status == "in_progress" {
                    todo.active_form
                        .as_ref()
                        .map(|f| format!(" ({})", f))
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                output.push_str(&format!("- {} {}{}\n", icon, todo.content, active));
            }
        }
    }

    Ok(output)
}

async fn render_action_node(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    action_run: &ResourceActionRun,
    diff_full: bool,
) -> String {
    let status_icon = match action_run.status.as_str() {
        "complete" => "✓",
        "running" => "◐",
        "failed" => "✗",
        "blocked" => "◼",
        "pending" => "○",
        _ => "?",
    };
    let mut output = format!("# {} [{}]\n\n", node_name, status_icon);
    if action_run.status == "blocked" {
        let handed_off = cairn_core::internal::execution::actions::get_action_run_for_orchestrator(
            orch,
            &action_run.id,
        )
        .await
        .ok()
        .and_then(|run| cairn_upstream::cut::recorded_step(run.output.as_deref()));
        match handed_off {
            Some((state, detail)) => output.push_str(&format!(
                "{}\n\n",
                cairn_upstream::cut::describe_step(&state, &detail)
            )),
            None => output.push_str("Awaiting merge/close.\n\n"),
        }
    }

    output.push_str(&format!(
        "Created: {}\n",
        format_node_timestamp(action_run.created_at)
    ));
    if let Some(started) = action_run.started_at {
        output.push_str(&format!("Started: {}\n", format_node_timestamp(started)));
    }
    if let Some(completed) = action_run.completed_at {
        output.push_str(&format!(
            "Completed: {}\n",
            format_node_timestamp(completed)
        ));
    }
    output.push('\n');

    let node_uri = build_node_uri(project_key, number, exec_seq, node_name);

    match render_pr_publish_history(orch, &action_run.id, &node_uri).await {
        Ok(Some(history)) => output.push_str(&history),
        Ok(None) => {}
        Err(error) => output.push_str(&format!(
            "Publication attempt history unavailable: {error}\n\n"
        )),
    }

    match cairn_pr::actions::render_live_pr_section(
        orch,
        &action_run.id,
        &node_uri,
        diff_full,
        None,
    )
    .await
    {
        Some(section) => {
            output.push_str(&section);
        }
        None => {
            output.push_str(&format!("`{}`\n", node_uri));
        }
    }

    output
}

async fn render_pr_publish_history(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    action_run_id: &str,
    node_uri: &str,
) -> Result<Option<String>, String> {
    use cairn_workflow::pr_publish_attempts::{
        is_pr_publish_retry_eligible, list_publish_attempts, PR_PUBLISH_MAX_ATTEMPTS,
    };

    let action = cairn_core::internal::execution::actions::get_action_run_for_orchestrator(
        orch,
        action_run_id,
    )
    .await?;
    if action.action_config_id != "builtin:pr" {
        return Ok(None);
    }
    let node = cairn_workflow::effects::run::load_action_node(
        &cairn_core::internal::workflow_host::runtime(orch),
        action_run_id,
        &action.execution_id,
    )
    .await?;
    if node.node_type != cairn_core::models::RecipeNodeType::Pr {
        return Ok(None);
    }
    let db = cairn_core_base::routing::owning_db_for_action_run(&orch.db, action_run_id).await?;
    let attempts = list_publish_attempts(&db, action_run_id).await?;
    let mut output = String::from("## Publication attempts\n\n");
    for attempt in &attempts {
        output.push_str(&format!(
            "- Cycle {}, attempt {}: {}. {}\n",
            attempt.cycle,
            attempt.attempt,
            attempt.outcome.as_deref().unwrap_or("in flight"),
            attempt
                .detail
                .as_deref()
                .unwrap_or("No terminal cause recorded yet."),
        ));
    }
    if attempts.is_empty() {
        output.push_str("No publication attempt has been recorded for this node.\n");
    }
    if action.status == cairn_core::models::ActionRunStatus::Failed {
        if let Some(error) = &action.error_message {
            output.push_str(&format!("\nLast publication error: {error}\n"));
        }
        let current = orch.pr().pr_publish_input_revision(orch, &action).await?;
        let last = attempts
            .iter()
            .max_by_key(|attempt| (attempt.cycle, attempt.attempt));
        let last_revision = last.and_then(|attempt| attempt.input_revision.as_deref());
        let count = last.map_or(0, |attempt| attempt.attempt);
        let forge_retry =
            cairn_pr::actions::forge_wait::forge_retry_for(&attempts).map(|retry| retry.line());
        let reason = if let Some(line) = forge_retry.as_deref() {
            line
        } else if attempts.is_empty() {
            "Automatic retry has no attempt history from before publication journaling. Use action:\"retry\" once to establish a baseline."
        } else if count >= PR_PUBLISH_MAX_ATTEMPTS {
            "The automatic retry limit has been reached."
        } else if current.is_none() {
            "Automatic retry is waiting for resolvable Create-PR artifact and implementation branch inputs."
        } else if last_revision.is_none() {
            "Automatic retry has no recorded input revision to compare against."
        } else if is_pr_publish_retry_eligible(
            current.as_deref(),
            last_revision,
            count,
            PR_PUBLISH_MAX_ATTEMPTS,
        ) {
            "A new input revision is retry-eligible on the next workflow advance."
        } else {
            "Automatic retry is waiting on a new Create-PR handoff or a changed implementation branch head."
        };
        output.push_str(&format!(
            "\n{reason} Explicit retry starts a fresh attempt cycle without requiring changed inputs.\n\nRetry this failed PR node in place: `write({{changes:[{{target:\"{node_uri}\",mode:\"patch\",payload:{{action:\"retry\"}}}}]}})`.\n",
        ));
    } else if action.status == cairn_core::models::ActionRunStatus::Blocked {
        match cairn_upstream::cut::recorded_step(action.output.as_deref()) {
            Some(_) => output.push_str(
                "\nThis node opened no pull request: it handed its branch to the upstream \
                 contribution request, so there is nothing to retry or refresh here.\n",
            ),
            None => output.push_str("\nPublication succeeded; use `action:\"refresh\"` to refresh the existing PR, not retry.\n"),
        }
    }
    output.push('\n');
    Ok(Some(output))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_task(
    db: &LocalDb,
    admission_waits: &cairn_core::internal::orchestrator::wakes::LaunchAdmissionWaits,
    observer: &cairn_core::internal::execution::jobs::liveness::WorkObserver,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> Result<String, String> {
    let observer = observer.clone();
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        move |conn, parent_job, task_job| {
            let observer = observer.clone();
            Box::pin(async move {
                let parent_segment =
                    if task_job.status == "pending" && task_job.started_at.is_none() {
                        Some(visible_job_node_segment(conn, parent_job).await)
                    } else {
                        None
                    };
                let artifact = get_direct_artifact_for_job(conn, &task_job.id).await;
                let work =
                    load_standing_for_status(conn, &task_job.id, &task_job.status, &observer).await;
                let cut = cut_turns_for_status(conn, &task_job.id, &task_job.status).await;
                let failure_reason = if task_job.status == "failed" {
                    cairn_attention::delivery::job_failure_reason_conn(conn, &task_job.id)
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                };
                (parent_segment, artifact, work, failure_reason, cut)
            })
        },
    );
    let (_, task_job, (parent_segment, artifact, work, failure_reason, cut)) = read.await?;

    let hold = cairn_core::messages::delivery::describe_hold(db, &task_job.id).await;
    let admission_wait = admission_waits.get(&task_job.id);
    let stopped = (hold.is_none() && admission_wait.is_none())
        .then(|| StoppedWork::read(&task_job.status, work.0.as_ref(), work.1))
        .flatten();
    let mut output = render_job_summary_header(
        task_name,
        &task_job.status,
        task_job.started_at.map(i64::from),
        task_job.completed_at.map(i64::from),
        hold.as_ref(),
        false,
        stopped.as_ref(),
    );
    if let Some(cuts) = &cut {
        output.push_str(&cut_turn_line(cuts, chrono::Utc::now().timestamp()));
    }
    if let Some(reason) = failure_reason {
        output.push_str(&format!("Failure: {reason}\n\n"));
    }
    if task_job.status == "cancelled" {
        if let Some(stop) =
            cairn_core::internal::execution::delegation::task_stop_record(db, &task_job.id).await
        {
            output.push_str(&format!(
                "Stopped {} before it finished; it did not return a result.\n\n",
                stop.describe()
            ));
        }
    }
    if let Some(park) =
        cairn_core::internal::execution::delegation::latest_park(db, &task_job.id).await
    {
        let home = cairn_core_base::jobs::queries::home_uri_for_job(db, &task_job.id)
            .await
            .ok()
            .flatten();
        output.push_str(&park.summary_line(home.as_deref()));
    }
    push_placement_default(&mut output, db, &task_job.id).await;
    if let Some(wait) = admission_wait.as_ref() {
        output.push_str(&wait.describe());
        output.push_str(".\n\n");
    } else if let Some(parent_segment) = parent_segment {
        use cairn_core_base::jobs::queries::PendingDispatch;
        let pending = if task_job.delegated {
            PendingDispatch::Delegated
        } else {
            PendingDispatch::AfterParent(&parent_segment)
        };
        output.push_str(&cairn_core_base::jobs::queries::pending_dispatch_description(pending));
        output.push_str(".\n\n");
    } else if task_job.status == "running"
        && cairn_core_base::jobs::queries::latest_run_id_for_job(db, &task_job.id)
            .await
            .is_none()
    {
        output.push_str(cairn_core_base::jobs::queries::PREPARING_DESCRIPTION);
        output.push_str("\n\n");
    }

    let chat_uri = build_task_chat_uri(project_key, number, exec_seq, node_name, task_name);
    output.push_str("## Resources\n\n");
    output.push_str(&format!("- Chat: `{}`\n", chat_uri));
    if let Some(artifact) = artifact {
        output.push_str(&format!(
            "- Artifact: `{}`\n",
            build_task_artifact_uri_named(
                project_key,
                number,
                exec_seq,
                node_name,
                task_name,
                artifact.schema_name(),
            )
        ));
    }

    Ok(output)
}
