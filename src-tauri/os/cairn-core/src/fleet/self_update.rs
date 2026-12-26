use crate::fleet::*;

use cairn_common::identity::PrincipalRef;

use cairn_common::executor_protocol::{ResidencyHolder, ResidentNotice, ResidentProcessKind};

use super::rollout::{NoticeKind, OwnerNotice, Resident};
use super::{management, rollout::SelfUpdateDrain, FleetConfig};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use cairn_fleet::self_update::{
    apply_required_drains, holds_exact, notice_text, terminal_wait_cycling_result,
};

pub fn advance(orch: &Orchestrator, now_unix_ms: u64) -> Result<(), String> {
    if !orch.fleet.drain_projection_initialized() {
        return Err(match orch.fleet.drain_initialization_error() {
            Some(error) => format!("fleet initialization remains closed: {error}"),
            None => "fleet authoritative settings have not been initialized".into(),
        });
    }
    let notices = orch
        .fleet
        .advance_self_update_rollout(now_unix_ms, |required| {
            persist_required(orch, required, now_unix_ms)
        })?;
    if notices.is_empty() {
        return Ok(());
    }
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            let orch = orch.clone();
            cairn_common::task::spawn_on(&handle, async move {
                for notice in notices {
                    let outcome = deliver_owner_notice(&orch, &notice, unix_now_ms()).await;
                    orch.fleet.note_resident_notice(&notice, outcome);
                }
            });
        }
        Err(error) => log::warn!(
            "self-update: {} resident notice(s) not delivered, no runtime to deliver them on: {error}",
            notices.len()
        ),
    }
    Ok(())
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct ResidentOwner {
    job_id: Option<String>,
    session_id: Option<String>,
    uri: Option<String>,
}

async fn branch_owner_job(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    let (project_id, branch) = (project_id.to_string(), branch.to_string());
    orch.db
        .local
        .read(|conn| {
            let project_id = project_id.clone();
            let branch = branch.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs WHERE project_id = ?1 AND branch = ?2 ORDER BY created_at DESC LIMIT 1",
                        cairn_db::turso::params![project_id.as_str(), branch.as_str()],
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn resolve_owner(orch: &Orchestrator, resident: &Resident) -> Result<ResidentOwner, String> {
    let address = &resident.address;
    let holder_job = match &address.holder {
        Some(ResidencyHolder::Job { job_id }) => Some(job_id.clone()),
        _ => None,
    }
    .or_else(|| {
        address
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.clone())
    });
    let (job_id, session_id, path) = match &address.kind {
        Some(ResidentProcessKind::Terminal { slug }) => {
            let session = address.process_key.clone();
            let holder = address
                .holder
                .as_ref()
                .map(ResidencyHolder::storage_key)
                .unwrap_or_default();
            let slug_for_row = slug.clone();
            let row = orch
                .db
                .local
                .read(|conn| {
                    let session = session.clone();
                    let holder = holder.clone();
                    let slug = slug_for_row.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT job_id, session_id FROM job_terminals
                                 WHERE status IN ('running', 'recovering')
                                   AND (session_id = ?1 OR (residency_holder = ?2 AND slug = ?3))
                                 ORDER BY session_id = ?1 DESC, created_at DESC
                                 LIMIT 1",
                                cairn_db::turso::params![
                                    session.as_str(),
                                    holder.as_str(),
                                    slug.as_str()
                                ],
                            )
                            .await?;
                        match rows.next().await? {
                            Some(row) => Ok(Some((row.opt_text(0)?, row.text(1)?))),
                            None => Ok(None),
                        }
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            match row {
                Some((job, session)) => (
                    job.or(holder_job),
                    Some(session),
                    Some(format!("terminal/{slug}")),
                ),
                None => (holder_job, None, Some(format!("terminal/{slug}"))),
            }
        }
        Some(ResidentProcessKind::Repl { slug }) => {
            (holder_job, None, Some(format!("repl/{slug}")))
        }
        Some(ResidentProcessKind::DevInstance { .. }) => {
            let job = match (holder_job, &address.project_id, &address.selector) {
                (Some(job), ..) => Some(job),
                (None, Some(project), Some(branch)) => {
                    branch_owner_job(orch, project, branch).await?
                }
                _ => None,
            };
            (job, None, None)
        }
        _ => (holder_job, None, None),
    };
    let uri = match (&job_id, path) {
        (Some(job), Some(path)) => {
            cairn_core_base::jobs::queries::home_uri_for_job(&orch.db.local, job)
                .await
                .ok()
                .flatten()
                .map(|home| format!("{home}/{path}"))
        }
        _ => None,
    };
    Ok(ResidentOwner {
        job_id,
        session_id,
        uri,
    })
}

#[doc(hidden)]
pub async fn deliver_owner_notice(
    orch: &Orchestrator,
    notice: &OwnerNotice,
    now_unix_ms: u64,
) -> ResidentNotice {
    let not_yet = |error: String| {
        log::warn!(
            "self-update: could not look up the owner of {} on {}; retried next pass: {error}",
            notice.resident.label,
            notice.name
        );
        ResidentNotice::Pending
    };
    let owner = match resolve_owner(orch, &notice.resident).await {
        Ok(owner) => owner,
        Err(error) => return not_yet(error),
    };
    let (message, transcript) = notice_text(notice, owner.uri.as_deref());
    if let (Some(session), Some(line)) = (&owner.session_id, &transcript) {
        cairn_core_base::execution_outputs::announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            session,
            line,
        );
    }
    let run = match &owner.job_id {
        Some(job) => {
            match crate::messages::delivery::latest_run_for_job_async(&orch.db.local, job).await {
                Ok(run) => run,
                Err(error) => return not_yet(error),
            }
        }
        None => None,
    };
    let Some(run) = run else {
        log::info!(
            "self-update: no owner found for {} on {}; noted only in its own transcript where it has one",
            notice.resident.label,
            notice.name
        );
        return ResidentNotice::OwnerNotFound;
    };
    if let (Some(ResidentProcessKind::Terminal { slug }), Some(job_id)) = (
        notice.resident.address.kind.as_ref(),
        owner.job_id.as_deref(),
    ) {
        let result = terminal_wait_cycling_result(notice, slug, &message);
        let terminal = crate::runs::durable_suspend::CyclingTerminal {
            uri: owner.uri.as_deref(),
            job_id,
            slug,
        };
        match crate::runs::durable_suspend::supersede_terminal_waits(
            orch,
            &orch.db.local,
            job_id,
            &terminal,
            &result,
        )
        .await
        {
            Ok(ended) if !ended.is_empty() => log::info!(
                "self-update: ended {}'s parked {} so it reads the notice for {} now",
                job_id,
                ended.join(", "),
                notice.resident.label
            ),
            Ok(_) => {}
            Err(error) => log::warn!(
                "self-update: could not end the waits parked on {}; the notice is still queued: {error}",
                notice.resident.label
            ),
        }
    }
    let key = format!(
        "self-update:{}:{}:{}",
        notice.operation_id,
        notice.resident.key,
        match notice.kind {
            NoticeKind::Announced { .. } => "announced",
            NoticeKind::Ending => "ending",
        }
    );
    let queue_orch = orch.clone();
    let queued = tokio::task::spawn_blocking(move || {
        crate::messages::delivery::queue_system_direct_once(
            &queue_orch,
            &run,
            &message,
            DeliveryUrgency::Steer,
            &key,
        )
    })
    .await
    .map_err(|error| error.to_string())
    .and_then(|queued| queued);
    match queued {
        Ok(()) => ResidentNotice::Told {
            at_unix_ms: now_unix_ms,
        },
        Err(error) => {
            log::warn!(
                "self-update: could not tell the owner of {} on {}: {error}",
                notice.resident.label,
                notice.name
            );
            ResidentNotice::Pending
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn persist_required_for_test(
    orch: &Orchestrator,
    required: &[SelfUpdateDrain],
    now_unix_ms: u64,
) -> Result<(), String> {
    persist_required(orch, required, now_unix_ms)
}

fn persist_required(
    orch: &Orchestrator,
    required: &[SelfUpdateDrain],
    now_unix_ms: u64,
) -> Result<(), String> {
    let runtime = &orch.fleet.self_update_runtime;
    let principal = PrincipalRef::Machine {
        device_id: orch.anon_device_manager.device_id().to_string(),
    };
    let tokens = runtime.tokens.lock().unwrap().clone();
    if orch.fleet.with_committed_drain_records(|records| {
        holds_exact(records, required, &runtime.boot_id, &principal, &tokens)
    }) {
        return Ok(());
    }
    let next = management::mutate_fleet(orch, |config| {
        apply_required_drains(
            config,
            required,
            &runtime.boot_id,
            &principal,
            now_unix_ms
                .try_into()
                .map_err(|_| "self-update timestamp overflow")?,
            &tokens,
        )
    })?;
    *runtime.tokens.lock().unwrap() = next;
    Ok(())
}

#[doc(hidden)]
pub fn recover_orphans(config: &mut FleetConfig, fleet: &super::Fleet) -> Result<(), String> {
    cairn_fleet::self_update::recover_orphans(config, &fleet.self_update_runtime.boot_id)
}
