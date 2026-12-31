use std::time::Duration;

use crate::repl::send::send_recorded;
use cairn_core::internal::callback::repl_lang::ReplLang;
use cairn_core::internal::execution::repl::store::{
    self, ReplExitReason, ReplListing, ReplRowStatus,
};
use cairn_core::internal::execution::repl::{
    emit_exchange_change, emit_repl_change, ReplExchange, ReplOrigin,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;

use crate::repl::{self, ReplInfo};

fn join_liveness(orch: &Orchestrator, rows: Vec<ReplListing>) -> Vec<ReplInfo> {
    let liveness = orch.repl_state.liveness();
    rows.into_iter()
        .map(|row| {
            let (alive, busy) = liveness
                .get(&(row.job_id.clone(), row.slug.clone()))
                .copied()
                .unwrap_or((false, false));
            ReplInfo {
                job_id: row.job_id,
                slug: row.slug,
                interpreter: row.interpreter.label().to_string(),
                created_at: row.created_at,
                generation: row.generation,
                status: row.status.as_str().to_string(),
                exit_reason: row.exit_reason.map(|reason| reason.as_str().to_string()),
                last_status: row.last_status,
                alive: alive && row.status == ReplRowStatus::Running,
                busy,
            }
        })
        .collect()
}

pub async fn get_job_repls(orch: &Orchestrator, job_id: String) -> Vec<ReplInfo> {
    let rows = store::list_for_job(&orch.db.local, &job_id)
        .await
        .unwrap_or_default();
    join_liveness(orch, rows)
}

pub async fn get_running_repls(orch: &Orchestrator) -> Vec<ReplInfo> {
    let rows = store::list_all(&orch.db.local).await.unwrap_or_default();
    join_liveness(orch, rows)
}

pub async fn get_repl_history(
    orch: &Orchestrator,
    job_id: String,
    slug: String,
) -> Vec<ReplExchange> {
    let Ok(Some(record)) = store::load(&orch.db.local, &job_id, &slug).await else {
        return Vec::new();
    };
    store::history(&orch.db.local, &record.id)
        .await
        .unwrap_or_default()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplOpenKind {
    Created,
    Resumed,
    AlreadyRunning,
}

#[derive(Debug, Clone)]
pub struct ReplOpen {
    pub info: ReplInfo,
    pub kind: ReplOpenKind,
    pub placement: String,
}

impl ReplOpen {
    pub fn summary(&self) -> String {
        let ReplOpen {
            info,
            kind,
            placement,
        } = self;
        match kind {
            ReplOpenKind::Created => {
                format!("Started {} REPL {}{placement}", info.interpreter, info.slug)
            }
            ReplOpenKind::Resumed => format!(
                "Resumed {} REPL {}{placement} as generation {} — the transcript continues, but the \
                 namespace starts EMPTY (nothing is rebound). Re-send the setup you need.",
                info.interpreter, info.slug, info.generation
            ),
            ReplOpenKind::AlreadyRunning => {
                format!(
                    "REPL {} is already running ({}){placement}",
                    info.slug, info.interpreter
                )
            }
        }
    }
}

async fn info_for(orch: &Orchestrator, job_id: &str, slug: &str) -> Result<ReplInfo, String> {
    get_job_repls(orch, job_id.to_string())
        .await
        .into_iter()
        .find(|info| info.slug == slug)
        .ok_or_else(|| format!("REPL '{slug}' vanished immediately after creation."))
}

#[allow(clippy::too_many_arguments)]
pub async fn open_repl(
    orch: &Orchestrator,
    job_id: &str,
    project_id: &str,
    cwd: &str,
    run_context: Option<&RunContext>,
    slug: &str,
    interpreter: Option<ReplLang>,
    deps: Option<Vec<String>>,
    selector: Option<&cairn_common::executor_protocol::ExecutorSelector>,
) -> Result<ReplOpen, String> {
    // WHY: the durable generation write and the registry claim are one step under this
    // lock, or a concurrent open bumps the generation and then loses its claim.
    let lifecycle = orch.repl_state.lifecycle_lock(job_id, slug);
    let _lifecycle = lifecycle.lock().await;

    if let Some(running) = orch.repl_state.get(job_id, slug) {
        let machine = cairn_core::internal::fleet::residency::verify_resident_landing(
            orch,
            running.holder(),
            selector,
            &format!("REPL `{slug}`"),
        )
        .map_err(|_| {
            format!(
                "REPL `{slug}` is already running on **{}**, which does not match the executor this create names. Stop it first (write cairn:~/repl/{slug} mode delete), or create it without `executor`.",
                running.landing().machine.as_deref().unwrap_or("another machine")
            )
        })?;
        return Ok(ReplOpen {
            info: info_for(orch, job_id, slug).await?,
            kind: ReplOpenKind::AlreadyRunning,
            placement: cairn_core::internal::fleet::residency::ResidentLanding {
                machine,
                rehomed_from: None,
                unfenced: running.landing().unfenced.clone(),
            }
            .describe(),
        });
    }
    cairn_core::execution::queue::batched::refuse_new_work(&orch.db.local, job_id).await?;
    let existing = store::load(&orch.db.local, job_id, slug)
        .await
        .map_err(|error| error.to_string())?;

    let interpreter = match (interpreter, existing.as_ref()) {
        (Some(requested), Some(record)) if record.interpreter != requested => {
            return Err(format!(
                "REPL '{slug}' is a {} session with {} recorded exchange(s); reopening it as {} \
                 would make its transcript incoherent. Discard it first (write cairn:~/repl/{slug} \
                 mode delete, once to stop and again to remove) or use a different slug.",
                record.interpreter.label(),
                record.exchange_count,
                requested.label()
            ));
        }
        (Some(requested), _) => requested,
        (None, Some(record)) => record.interpreter,
        (None, None) => {
            return Err(
                "payload.interpreter is required (python | typescript) for a new REPL".to_string(),
            )
        }
    };
    let deps = deps.unwrap_or_else(|| {
        existing
            .as_ref()
            .map(|record| record.deps.clone())
            .unwrap_or_default()
    });
    let resumed = existing.is_some();

    let session = repl::spawn_session(
        orch,
        job_id,
        project_id,
        cwd,
        run_context,
        interpreter,
        slug,
        &deps,
        selector,
    )
    .await?;
    let placement = session.landing().describe();
    if !orch
        .repl_state
        .insert_if_absent(job_id.to_string(), slug.to_string(), session.clone())
    {
        // WHY: unreachable under the lifecycle lock; a lost claim still marks this spawn's
        // generation exited rather than leave the row claiming a process about to be killed.
        let generation = session.generation;
        session.stop_and_release(orch).await;
        let _ = store::mark_exited(
            &orch.db.local,
            &session.repl_id,
            generation,
            ReplExitReason::Closed,
        )
        .await;
        return Ok(ReplOpen {
            info: info_for(orch, job_id, slug).await?,
            kind: ReplOpenKind::AlreadyRunning,
            placement: String::new(),
        });
    }
    emit_repl_change(orch, if resumed { "update" } else { "create" });
    Ok(ReplOpen {
        info: info_for(orch, job_id, slug).await?,
        kind: if resumed {
            ReplOpenKind::Resumed
        } else {
            ReplOpenKind::Created
        },
        placement,
    })
}

async fn resolve_job_residence(db: &LocalDb, job_id: &str) -> Result<(String, String), String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT project_id FROM jobs WHERE id = ?1 LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok((
                    row.text(0)?,
                    cairn_core::scratch::ensure_job_scratch_dir(&job_id, None)
                        .to_string_lossy()
                        .into_owned(),
                )),
                None => Err(DbError::Row(format!("Job not found: {job_id}"))),
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn create_job_repl(
    orch: &Orchestrator,
    job_id: String,
    slug: String,
    interpreter: ReplLang,
    deps: Vec<String>,
) -> Result<ReplInfo, String> {
    let (project_id, cwd) = resolve_job_residence(&orch.db.local, &job_id).await?;
    let opened = open_repl(
        orch,
        &job_id,
        &project_id,
        &cwd,
        None,
        &slug,
        Some(interpreter),
        (!deps.is_empty()).then_some(deps),
        None,
    )
    .await?;
    if opened.kind != ReplOpenKind::AlreadyRunning {
        cairn_core::messages::system::emit_repl_created(orch, &job_id, &slug, interpreter.label());
    }
    Ok(opened.info)
}

pub async fn close_job_repl(
    orch: &Orchestrator,
    job_id: String,
    slug: String,
) -> Result<String, String> {
    let lifecycle = orch.repl_state.lifecycle_lock(&job_id, &slug);
    let _lifecycle = lifecycle.lock().await;

    if let Some(session) = orch.repl_state.remove(&job_id, &slug) {
        let repl_id = session.repl_id.clone();
        let generation = session.generation;
        session.stop_and_release(orch).await;
        if let Err(error) =
            store::mark_exited(&orch.db.local, &repl_id, generation, ReplExitReason::Closed).await
        {
            tracing::warn!(%error, %slug, "failed to mark REPL exited");
        }
        emit_repl_change(orch, "update");
        return Ok(format!(
            "Stopped REPL {slug}. Its transcript stays readable; delete it again to discard it."
        ));
    }
    match store::load(&orch.db.local, &job_id, &slug)
        .await
        .map_err(|error| error.to_string())?
    {
        Some(record) => {
            store::remove(&orch.db.local, &record.id)
                .await
                .map_err(|error| error.to_string())?;
            emit_repl_change(orch, "delete");
            emit_exchange_change(orch);
            Ok(format!("Removed REPL {slug} and its transcript."))
        }
        None => Ok(format!(
            "No REPL named '{slug}' for this node (already removed or never created)"
        )),
    }
}

pub async fn reap_orphaned_repls(orch: &Orchestrator) -> Result<u64, String> {
    let reaped = store::reap_orphans(&orch.db.local)
        .await
        .map_err(|error| error.to_string())?;
    if reaped > 0 {
        emit_repl_change(orch, "update");
        emit_exchange_change(orch);
    }
    Ok(reaped)
}

pub async fn repl_send(
    orch: &Orchestrator,
    job_id: String,
    slug: String,
    code: String,
    timeout_ms: Option<u64>,
) -> Result<ReplExchange, String> {
    let timeout = Duration::from_millis(timeout_ms.unwrap_or(120_000).min(600_000));
    send_recorded(orch, &job_id, &slug, &code, timeout, ReplOrigin::User, None).await
}
