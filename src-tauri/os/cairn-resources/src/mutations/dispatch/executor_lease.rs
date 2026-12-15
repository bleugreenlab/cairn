//! `cairn://executors/<name>/lease`: acquire, renew, release and revoke a
//! whole-machine lease (docs/executor.md, "Machine leases").
//!
//! Parsing, authority and holder checks only. The lease itself, its placement
//! hold and its inference hold belong to `cairn_core::internal::fleet::leases`.
//! The holder is always derived from the calling run's own job, never from
//! the payload. Only the holder (its job or a descendant task) renews or
//! releases; the verified desktop operator ends any lease.

use super::super::build_failure;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::fleet::leases;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_db::storage::executor_leases::{LeaseState, ReleaseCause};
use cairn_uri::CairnResource;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Acquire {
    reason: String,
    ttl_minutes: Option<u64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Change {
    action: String,
    ttl_minutes: Option<u64>,
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct End {
    reason: Option<String>,
    /// The lease the caller saw. When given, a different lease standing now
    /// (the one seen ended and another holder took the machine) is refused.
    lease_id: Option<String>,
}

fn payload<T: serde::de::DeserializeOwned + Default>(item: &ChangeItem) -> Result<T, String> {
    match &item.payload {
        None => Ok(T::default()),
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| error.to_string()),
    }
}

fn required<T: serde::de::DeserializeOwned>(item: &ChangeItem) -> Result<T, String> {
    let value = item
        .payload
        .clone()
        .ok_or_else(|| "this mode requires a payload".to_string())?;
    serde_json::from_value(value).map_err(|error| error.to_string())
}

/// The authority an agent's acquire crosses: the operator's approval of this
/// lease, once, or a standing grant bound to the asking project or thread.
/// None when the asking family already holds the machine, which acquires
/// nothing.
pub(crate) async fn executor_lease_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<cairn_core::authorization::prepare::Prepared> {
    use cairn_core::authorization::prepare::Prepared;
    if item.mode != ChangeMode::Create || request.is_desktop_operator() {
        return None;
    }
    let CairnResource::ExecutorLease { name } =
        super::super::target_resource_for_request(orch, request, item)
            .await
            .ok()?
    else {
        return None;
    };
    let acquire: Acquire = match required(item) {
        Ok(acquire) => acquire,
        Err(error) => return Some(Prepared::Invalid(format!("invalid lease acquire: {error}"))),
    };
    let Some(run_id) = request.run_id.as_deref() else {
        return Some(Prepared::Refused(
            "a lease is held by a node's work, and this request comes from no run".to_string(),
        ));
    };
    let (executor_id, machine) = match leases::machine_of(orch, &name) {
        Ok(found) => found,
        Err(error) => return Some(Prepared::Invalid(error)),
    };
    let asker = match leases::asker_of_run(&orch.db.local, run_id).await {
        Ok(asker) => asker,
        Err(error) => return Some(Prepared::Refused(error)),
    };
    if orch
        .fleet
        .active_lease(&executor_id)
        .is_some_and(|view| view.family.contains(&asker.job_id))
    {
        return None;
    }
    Some(Prepared::Authority(leases::lease_request(
        orch,
        &executor_id,
        &machine,
        &asker,
        run_id,
        acquire.reason.trim(),
    )))
}

fn describe(view: &leases::LeaseView) -> String {
    let state = match view.lease.state {
        LeaseState::Active => "active (quiet)".to_string(),
        LeaseState::Quiescing => "quiescing: other work or model teardown is still finishing; start a benchmark only once it is active".to_string(),
        LeaseState::Released => "released".to_string(),
    };
    format!(
        "Lease {} on {} for {}: {state}; expires {} ({}). Read cairn://executors/{}/lease for what still runs there.",
        view.lease.id,
        view.lease.executor_name,
        view.lease.holder_node_uri,
        cairn_common::executor_protocol::describe_clock(view.expires_at_ms()),
        cairn_common::executor_protocol::describe_remaining(view.expires_at_ms()),
        view.lease.executor_name,
    )
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    callback: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let CairnResource::ExecutorLease { name } = resource else {
        return Ok(None);
    };
    let fail = |error: String| build_failure(index, item, error);
    let (executor_id, machine) = leases::machine_of(orch, name).map_err(fail)?;
    let current = orch.fleet.active_lease(&executor_id);
    let operator = callback.is_desktop_operator();
    let asker = if operator {
        None
    } else {
        let run_id = callback.run_id.as_deref().ok_or_else(|| {
            fail("a lease is held by a node's work, and this request comes from no run".into())
        })?;
        Some((
            run_id.to_string(),
            leases::asker_of_run(&orch.db.local, run_id)
                .await
                .map_err(fail)?,
        ))
    };
    let holds = |view: &leases::LeaseView| {
        asker
            .as_ref()
            .is_some_and(|(_, asker)| view.family.contains(&asker.job_id))
    };
    let summary = match item.mode {
        ChangeMode::Create => {
            let acquire: Acquire =
                required(item).map_err(|error| fail(format!("invalid lease acquire: {error}")))?;
            if acquire.reason.trim().is_empty() {
                return Err(fail("say what the machine is needed for in reason".into()));
            }
            let Some((run_id, asker)) = asker.as_ref() else {
                return Err(fail(
                    "the operator does not hold leases; an agent acquires one for its own work"
                        .into(),
                ));
            };
            if let Some(view) = current.as_ref().filter(|view| holds(view)) {
                return Ok(Some(format!("Already held: {}", describe(view))));
            }
            if dry_run {
                return Ok(Some(format!(
                    "Would lease {machine} to {} for: {}",
                    asker.node_uri,
                    acquire.reason.trim()
                )));
            }
            // The gate has asked the operator, or a grant covers it; this is
            // the decision that names which grant authorized the lease.
            let request = leases::lease_request(
                orch,
                &executor_id,
                &machine,
                asker,
                run_id,
                acquire.reason.trim(),
            );
            let actor = cairn_core::authorization::resolve_actor(orch, callback)
                .await
                .ok_or_else(|| fail("a lease needs an authenticated run".into()))?;
            let (decision, _) = cairn_core::authorization::authorize_recorded(&actor, &request)
                .await
                .map_err(fail)?;
            use cairn_common::authorization::AuthorityDecision;
            let grant_id = match decision {
                AuthorityDecision::AllowedByGrant { grant_id, .. } => grant_id,
                AuthorityDecision::Direct => {
                    return Err(fail("a machine lease was classified as direct work, which it never is; nothing changed".into()))
                }
                AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => {
                    return Err(fail(cairn_core::authorization::refusal_message(&request, reason)))
                }
            };
            let acquired = leases::acquire(
                orch,
                leases::AcquireRequest {
                    executor_id: executor_id.clone(),
                    executor_name: machine.clone(),
                    holder_job_id: asker.job_id.clone(),
                    reason: acquire.reason.trim().to_string(),
                    ttl_minutes: acquire.ttl_minutes,
                    principal: asker.node_uri.clone(),
                    grant_id: Some(grant_id),
                },
            )
            .await
            .map_err(fail)?;
            let lease_id = acquired.view().lease.id.clone();
            let view = match leases::await_active(
                orch,
                &executor_id,
                &lease_id,
                leases::ACQUIRE_HOLD,
            )
            .await
            {
                leases::Awaited::Standing(view) => view,
                leases::Awaited::Ended(cause) => {
                    return Err(fail(format!(
                        "lease {lease_id} on {machine} ended before the acquire returned ({}); nothing is held. Acquire again if the machine is still needed.",
                        cause.map_or("released", |cause| cause.as_str())
                    )))
                }
                leases::Awaited::Replaced(now) => {
                    return Err(fail(format!(
                        "lease {lease_id} on {machine} ended before the acquire returned, and {machine} is now leased to {} (lease {}); nothing is held by you",
                        now.lease.holder_node_uri, now.lease.id
                    )))
                }
            };
            let mut said = format!("Acquired. {}", describe(&view));
            if view.lease.state == LeaseState::Quiescing {
                if let Ok(still) = leases::unquiet(orch, &view).await {
                    for line in still.batches.iter().chain(&still.inference) {
                        said.push_str(&format!("\n- still running: {line}"));
                    }
                }
                said.push_str("\nA message tells you when it turns active.");
            }
            said
        }
        ChangeMode::Patch => {
            let change: Change =
                required(item).map_err(|error| fail(format!("invalid lease change: {error}")))?;
            let view = current
                .as_ref()
                .ok_or_else(|| fail(format!("{machine} is not leased")))?;
            if !holds(view) {
                return Err(fail(format!(
                    "only the holder ({}) renews or releases this lease; the operator ends it from Fleet",
                    view.lease.holder_node_uri
                )));
            }
            match change.action.as_str() {
                "renew" if dry_run => format!("Would renew lease {}", view.lease.id),
                "renew" => {
                    let renewed = leases::renew(orch, &executor_id, view.id(), change.ttl_minutes)
                        .await
                        .map_err(fail)?;
                    format!("Renewed. {}", describe(&renewed))
                }
                "release" if change.ttl_minutes.is_some() => {
                    return Err(fail("ttlMinutes goes with renew, not release".into()))
                }
                "release" if dry_run => format!("Would release lease {}", view.lease.id),
                "release" => {
                    let principal = asker.as_ref().map(|(_, asker)| asker.node_uri.as_str());
                    leases::release(
                        orch,
                        view.id(),
                        ReleaseCause::HolderRelease,
                        principal,
                        None,
                    )
                    .await
                    .map_err(fail)?;
                    format!("Released {machine}; other work admits there again.")
                }
                other => {
                    return Err(fail(format!(
                        "action must be renew or release, not '{other}'"
                    )))
                }
            }
        }
        ChangeMode::Delete => {
            let end: End =
                payload(item).map_err(|error| fail(format!("invalid lease end: {error}")))?;
            let view = current
                .as_ref()
                .ok_or_else(|| fail(format!("{machine} is not leased")))?;
            if let Some(seen) = end
                .lease_id
                .as_deref()
                .filter(|seen| *seen != view.lease.id)
            {
                return Err(fail(format!(
                    "lease {seen} has already ended; {machine} is now leased to {} (lease {}), which was not ended",
                    view.lease.holder_node_uri, view.lease.id
                )));
            }
            let (cause, principal) = if operator {
                (ReleaseCause::OperatorRevoke, "operator".to_string())
            } else if holds(view) {
                (
                    ReleaseCause::HolderRelease,
                    asker
                        .as_ref()
                        .map(|(_, asker)| asker.node_uri.clone())
                        .unwrap_or_default(),
                )
            } else {
                return Err(fail(format!(
                    "only the holder ({}) releases this lease; the operator ends it from Fleet",
                    view.lease.holder_node_uri
                )));
            };
            if dry_run {
                return Ok(Some(format!("Would end lease {}", view.lease.id)));
            }
            leases::release(
                orch,
                view.id(),
                cause,
                Some(&principal),
                end.reason.as_deref(),
            )
            .await
            .map_err(fail)?;
            match cause {
                ReleaseCause::OperatorRevoke => format!(
                    "Ended {}'s lease on {machine}; other work admits there again.",
                    view.lease.holder_node_uri
                ),
                _ => format!("Released {machine}; other work admits there again."),
            }
        }
        other => {
            return Err(fail(format!(
                "a machine lease is created, patched or deleted, not {}",
                other.as_str()
            )))
        }
    };
    Ok(Some(summary))
}
