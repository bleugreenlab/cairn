use cairn_common::executor_protocol::{
    ExecutorSelector, ResidencyFence, ResidencyOperation, ResidentPtySize,
};
use cairn_core::execution::terminal_refs::lookup_terminal_for_wake_by_session_id;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use serde::Serialize;
use uuid::Uuid;

use super::finalize::remove_pty_session;
use super::recovery::RestartPolicy;
use super::session::{release_terminal_process, terminal_owns_residency_lifetime};
use super::spawn::spawn_terminal_session;
use super::target::{
    materialize_terminal_lease, resolve_terminal_resource_target, terminal_resource_for_job,
    terminal_resource_for_project, terminal_slug_live_for_job, terminal_slug_live_for_project,
    TerminalResourceTarget,
};
use super::wakes::{
    subscribe_terminal_exit_wake_once, subscribe_terminal_output_wake_once, TerminalWakeSpec,
    TerminalWakeSubscriptionOutcome,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CreationRollback {
    DeleteRow,
    KeepRow,
}

pub(super) async fn rollback_terminal_creation(
    orch: &Orchestrator,
    session_id: &str,
    fence: &ResidencyFence,
    rollback: CreationRollback,
) {
    if let Ok(mut handlers) = orch.pty_state.lifetime_handlers.lock() {
        handlers.remove(&(fence.holder.storage_key().clone(), session_id.to_string()));
    }
    remove_pty_session(&orch.pty_state, session_id);

    let session_id_owned = session_id.to_string();
    if rollback == CreationRollback::DeleteRow {
        match orch
            .db
            .local
            .write(|conn| {
                let session_id = session_id_owned.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT o.id FROM job_terminals t
                               JOIN execution_outputs o ON o.terminal_id = t.id
                              WHERE t.session_id = ?1",
                            (session_id.as_str(),),
                        )
                        .await?;
                    let mut outputs = Vec::new();
                    while let Some(row) = rows.next().await? {
                        outputs.push(row.text(0)?);
                    }
                    drop(rows);
                    for output_id in &outputs {
                        conn.execute(
                            "UPDATE execution_outputs
                                SET delete_requested_at = unixepoch(), capture = 'incomplete',
                                    capture_note = 'terminal creation was rolled back'
                              WHERE id = ?1",
                            (output_id.as_str(),),
                        )
                        .await?;
                    }
                    conn.execute(
                        "DELETE FROM job_terminals WHERE session_id = ?1",
                        (session_id.as_str(),),
                    )
                    .await?;
                    Ok(outputs)
                })
            })
            .await
        {
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%session_id, %error, "failed to remove terminal row during creation rollback");
            }
        }
    }

    let binding = cairn_core_base::services::LeaseTerminalBinding {
        fence: fence.clone(),
        process_key: session_id.to_string(),
        process_generation: 0,
    };
    let release_error = release_terminal_process(orch, &binding).await.err();
    let residency_holder = fence.holder.storage_key().clone();
    let has_siblings = orch
        .db
        .local
        .read(|conn| {
            let residency_holder = residency_holder.clone();
            let session_id = session_id_owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM job_terminals
                          WHERE residency_holder = ?1 AND status = 'running' AND session_id != ?2
                          LIMIT 1",
                        (residency_holder.as_str(), session_id.as_str()),
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .unwrap_or(true);
    if terminal_owns_residency_lifetime(&fence.holder) && !has_siblings {
        let release = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Release {
                    fence: fence.clone(),
                },
            )
            .await;
        tracing::debug!(residency_holder = %fence.holder.storage_key(), error = ?release_error, result = ?release, "terminal creation rollback released an owner lease with no persisted siblings");
    }
}

pub(crate) async fn create_interactive_terminal_from_resource(
    orch: &Orchestrator,
    resource: CairnResource,
    initial_command: Option<String>,
    title: String,
    shell: Option<String>,
    size: ResidentPtySize,
) -> Result<String, String> {
    let started_at = std::time::Instant::now();
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(job_id) = target.job_id.as_deref() {
        cairn_core::execution::queue::batched::refuse_new_work(&orch.db.local, job_id).await?;
    }
    let resolution_ms = started_at.elapsed().as_millis();
    ensure_terminal_slug_available(&orch.db.local, &target)
        .await
        .map_err(|error| error.to_string())?;
    let lease_started_at = std::time::Instant::now();
    let (target, _) =
        materialize_terminal_lease(orch, target, initial_command.as_deref().unwrap_or_default())
            .await?;
    let lease_ms = lease_started_at.elapsed().as_millis();
    let spawn_started_at = std::time::Instant::now();
    // WHY: the row's insert must carry the title: a host dying mid-spawn would leave
    // a titleless row that recovery re-runs as a one-shot.
    let session_id = spawn_terminal_session(
        orch,
        resource,
        target,
        initial_command.unwrap_or_default(),
        None,
        Some(title),
        shell,
        size,
    )
    .await?;
    let spawn_ms = spawn_started_at.elapsed().as_millis();
    let total_ms = started_at.elapsed().as_millis();
    if total_ms >= 2_000 {
        tracing::warn!(
            total_ms,
            resolution_ms,
            lease_ms,
            spawn_ms,
            "interactive terminal creation was slow"
        );
    }
    Ok(session_id)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentTerminalCreatedPayload {
    pub run_id: String,
    pub session_id: String,
    pub command: String,
    pub description: Option<String>,
}

pub(super) async fn ensure_terminal_slug_available(
    db: &LocalDb,
    target: &TerminalResourceTarget,
) -> DbResult<()> {
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let slug = target.slug.clone();
    db.read(|conn| {
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let slug = slug.clone();
        Box::pin(async move {
            let exists = match job_id.as_deref() {
                Some(job_id) => terminal_slug_live_for_job(conn, job_id, &slug).await?,
                None => terminal_slug_live_for_project(conn, &project_id, &slug).await?,
            };
            if exists {
                return Err(cairn_core_base::storage::DbError::Row(format!(
                    "A running terminal already exists in this scope: {slug}"
                )));
            }
            Ok(())
        })
    })
    .await
}

pub(super) fn new_capture(
    resource: &CairnResource,
    target: &TerminalResourceTarget,
) -> cairn_core_base::execution_outputs::NewCapture {
    cairn_core_base::execution_outputs::NewCapture {
        owner: cairn_uri::OutputOwner::for_terminal(resource)
            .expect("terminal capture has a terminal owner"),
        slug: target.slug.clone(),
        job_id: target.job_id.clone(),
        project_id: target.project_id.clone(),
        basis: cairn_core_base::execution_outputs::ExpiryBasis::for_resource(resource),
    }
}

pub(super) async fn insert_terminal_resource(
    db: &LocalDb,
    target: &TerminalResourceTarget,
    session_id: &str,
    command: &str,
    display: (Option<&str>, Option<&str>),
    capture: &cairn_core_base::execution_outputs::NewCapture,
    roots: cairn_core_base::execution_outputs::CaptureRoots,
) -> DbResult<String> {
    let _guard = cairn_core_base::execution_outputs::ownership_guard(&capture.owner.uri()).await;
    let capture = capture.clone();
    let (title, description) = display;
    let title = title.map(ToOwned::to_owned);
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let run_id = target.run_id.clone();
    let slug = target.slug.clone();
    let session_id = session_id.to_string();
    let command = command.to_string();
    let description = description.map(ToOwned::to_owned);
    let lease = target.lease.clone();
    let selector = cairn_core::internal::fleet::residency::persisted_resident_selector(
        target.selector.as_ref(),
    );
    let created_by_run_id = target.created_by_run_id.clone();
    let replaces = target.replaces.clone();
    let restart_policy = target.restart_policy.as_str();

    db.write(|conn| {
        let roots = roots.clone();
        let created_by_run_id = created_by_run_id.clone();
        let replaces = replaces.clone();
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let run_id = run_id.clone();
        let slug = slug.clone();
        let session_id = session_id.clone();
        let command = command.clone();
        let title = title.clone();
        let description = description.clone();
        let lease = lease.clone();
        let selector = selector.clone();
        let capture = capture.clone();
        let holder_key = lease.as_ref().map(|fence| fence.holder.storage_key());
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp() as i32;
            let id = Uuid::new_v4().to_string();
            // WHY: the availability read in ensure_terminal_slug_available runs before
            // this transaction; this recheck refuses the later of two racing creates.
            let (scope, scope_id) = match job_id.as_deref() {
                Some(job_id) => ("job_id = ?1", job_id),
                None => ("project_id = ?1 AND job_id IS NULL", project_id.as_str()),
            };
            let mut live = conn
                .query(
                    format!(
                        "SELECT 1 FROM job_terminals
                          WHERE {scope} AND slug = ?2 AND status != 'exited'
                            AND (?3 IS NULL OR id != ?3)
                          LIMIT 1"
                    ),
                    (scope_id, slug.as_str(), replaces.as_deref()),
                )
                .await?;
            if live.next().await?.is_some() {
                return Err(cairn_core_base::storage::DbError::Row(format!(
                    "A running terminal already exists in this scope: {slug}"
                )));
            }
            drop(live);
            conn.execute(
                format!(
                    "DELETE FROM job_terminals
                      WHERE {scope} AND slug = ?2 AND (status = 'exited' OR id = ?3)"
                ),
                (scope_id, slug.as_str(), replaces.as_deref()),
            )
            .await?;
            conn.execute(
                "
                INSERT INTO job_terminals (
                    id, job_id, project_id, run_id, session_id, command, title,
                    description, status, exit_code, created_at, exited_at, slug,
                    residency_holder, residency_incarnation_id, cell_epoch, executor_selector,
                    created_by_run_id, restart_policy
                )
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'running', NULL, ?9, NULL, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                ",
                params![
                    id.as_str(),
                    job_id.as_deref(),
                    if job_id.is_some() {
                        None
                    } else {
                        Some(project_id.as_str())
                    },
                    run_id.as_deref(),
                    session_id.as_str(),
                    command.as_str(),
                    title.as_deref(),
                    description.as_deref(),
                    now,
                    slug.as_str(),
                    holder_key.as_deref(),
                    lease.as_ref().map(|fence| fence.incarnation_id.as_str()),
                    lease.as_ref().map(|fence| fence.cell_epoch as i64),
                    selector.as_deref(),
                    created_by_run_id.as_deref(),
                    restart_policy,
                ],
            )
            .await?;
            cairn_core_base::execution_outputs::attach_in(
                conn,
                id.as_str(),
                replaces.as_deref(),
                &capture,
                &roots,
                i64::from(now),
            )
            .await
        })
    })
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLessTerminal {
    pub uri: String,
    pub created_by_run_id: Option<String>,
}

pub async fn run_less_terminal_for_session(
    db: &LocalDb,
    session_id: &str,
) -> Result<Option<RunLessTerminal>, String> {
    let session_id = session_id.to_string();
    let row = db
        .read(|conn| {
            let session_id = session_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id, project_id, slug, created_by_run_id
                         FROM job_terminals
                         WHERE session_id = ?1 AND status = 'running' AND run_id IS NULL
                         LIMIT 1",
                        (session_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                            row.text(2)?,
                            row.opt_text(3)?,
                        ))
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id, slug, created_by_run_id)) = row else {
        return Ok(None);
    };
    let resource = match (job_id, project_id) {
        (Some(job_id), _) => terminal_resource_for_job(db, &job_id, slug).await?,
        (None, Some(project_id)) => terminal_resource_for_project(db, &project_id, slug).await?,
        (None, None) => return Err("terminal row names no job and no project".to_string()),
    };
    Ok(Some(RunLessTerminal {
        uri: resource.to_uri(),
        created_by_run_id,
    }))
}

pub struct TerminalPlacement<'a> {
    pub caller_run_id: Option<&'a str>,
    pub selector: Option<&'a ExecutorSelector>,
    pub restart_policy: RestartPolicy,
}

#[allow(clippy::too_many_arguments)]
pub async fn create_terminal_from_resource(
    orch: &Orchestrator,
    resource: &CairnResource,
    command: &str,
    description: Option<&str>,
    wake: Option<TerminalWakeSpec>,
    placement: TerminalPlacement<'_>,
) -> Result<String, String> {
    let mut target = resolve_terminal_resource_target(&orch.db.local, resource)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(job_id) = target.job_id.as_deref() {
        cairn_core::execution::queue::batched::refuse_new_work(&orch.db.local, job_id).await?;
    }
    target.selector = placement.selector.cloned();
    target.created_by_run_id = placement.caller_run_id.map(ToOwned::to_owned);
    target.restart_policy = placement.restart_policy;
    let subscriber_job_id =
        match (&wake, target.job_id.as_deref()) {
            (Some(_), Some(job_id)) => Some(job_id.to_string()),
            (Some(_), None) => {
                let run_id = placement.caller_run_id.ok_or_else(|| {
                    "payload.wake requires an agent caller when creating a project terminal"
                        .to_string()
                })?;
                Some(job_id_for_run(&orch.db.local, run_id).await?.ok_or_else(|| {
                format!("payload.wake requires an agent caller; no job found for run {run_id}")
            })?)
            }
            (None, _) => None,
        };
    ensure_terminal_slug_available(&orch.db.local, &target)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(occupant) = target
        .job_id
        .as_deref()
        .filter(|_| target.branch.is_some())
        .and_then(crate::handlers::run::occupancy::occupant)
    {
        return Err(crate::handlers::run::occupancy::terminal_refusal(
            &target.slug,
            &occupant,
        ));
    }
    let (target, landing) = materialize_terminal_lease(orch, target, command).await?;
    let session_id = spawn_terminal_session(
        orch,
        resource.clone(),
        target,
        command.to_string(),
        description.map(ToOwned::to_owned),
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await?;

    let slug = resource_slug(resource);
    let uri = resource.to_uri();
    let started = format!("{slug}{}", landing.describe());
    let Some(wake) = wake else {
        return Ok(format!("Started terminal {started}"));
    };
    let job_id = subscriber_job_id.expect("wake subscriber resolved before spawn");
    let row = lookup_terminal_for_wake_by_session_id(&orch.db.local, &session_id)
        .await
        .map_err(|error| error.to_string());
    let wake_result = match (row.as_ref(), &wake) {
        (Ok(row), TerminalWakeSpec::Exit) => {
            subscribe_terminal_exit_wake_once(
                orch,
                &job_id,
                &slug,
                &uri,
                row.as_ref(),
                Some(&session_id),
                "agent",
            )
            .await
        }
        (Ok(row), TerminalWakeSpec::Output(phrase)) => {
            subscribe_terminal_output_wake_once(
                orch,
                &job_id,
                &slug,
                &uri,
                phrase,
                row.as_ref(),
                Some(&session_id),
                "agent",
            )
            .await
        }
        (Err(error), _) => Err(error.clone()),
    };

    match (&wake, wake_result) {
        (
            TerminalWakeSpec::Exit,
            Ok(
                TerminalWakeSubscriptionOutcome::ExitSubscribed
                | TerminalWakeSubscriptionOutcome::ExitAlreadyQueued,
            ),
        ) => Ok(format!(
            "Started terminal {started}; subscribed to exit — end your turn to resume when it finishes ({uri})"
        )),
        (
            TerminalWakeSpec::Output(phrase),
            Ok(TerminalWakeSubscriptionOutcome::ExitAlreadyQueued),
        ) => Ok(format!(
            "Started terminal {started}; it already exited before \"{phrase}\" appeared, so resume is queued for turn end ({uri})"
        )),
        (
            TerminalWakeSpec::Output(phrase),
            Ok(
                TerminalWakeSubscriptionOutcome::OutputRegistered
                | TerminalWakeSubscriptionOutcome::OutputPersisted,
            ),
        ) => Ok(format!(
            "Started terminal {started}; watching output for \"{phrase}\" (also wakes on exit) — end your turn to resume when it appears ({uri})"
        )),
        (
            TerminalWakeSpec::Output(phrase),
            Ok(TerminalWakeSubscriptionOutcome::OutputAlreadyQueued),
        ) => Ok(format!(
            "Started terminal {started}; output \"{phrase}\" already appeared, so resume is queued for turn end ({uri})"
        )),
        (_, Err(error)) => Ok(format!(
            "Started terminal {started}; automatic wake could not be registered ({error}). Subscribe via cairn:~/wakes: {{subscribe:{{kind:\"terminal\",ref:\"{uri}\",on:{}}}}}",
            match wake {
                TerminalWakeSpec::Exit => "\"exit\"".to_string(),
                TerminalWakeSpec::Output(phrase) => format!("\"output\",phrase:\"{phrase}\""),
            }
        )),
        _ => Ok(format!(
            "Started terminal {started}; automatic wake registered ({uri})"
        )),
    }
}

pub(super) async fn job_id_for_run(db: &LocalDb, run_id: &str) -> Result<Option<String>, String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            row.opt_text(0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) fn resource_slug(resource: &CairnResource) -> String {
    match resource {
        CairnResource::NodeTerminal { slug, .. }
        | CairnResource::ProjectTerminal { slug, .. }
        | CairnResource::TaskTerminal { slug, .. } => slug.clone(),
        _ => "terminal".to_string(),
    }
}
