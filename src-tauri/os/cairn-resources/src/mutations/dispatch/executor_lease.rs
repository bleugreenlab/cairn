use super::super::build_failure;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::fleet::leases::unquiet;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_db::storage::executor_leases::{CapacityReservation, LeaseState, ReleaseCause};
use cairn_fleet::drain_projection::LeaseView;
#[cfg(test)]
use cairn_fleet::handle::DrainProjectionFleetExt as _;
use cairn_fleet::handle::LeasesFleetExt as _;
use cairn_fleet::handle::ModelsFleetExt as _;
#[cfg(test)]
use cairn_fleet::handle::TestingFleetExt as _;
use cairn_fleet::leases;
use cairn_fleet::management::{lease_request, machine_of};
use cairn_uri::CairnResource;
use std::num::{NonZeroU32, NonZeroU64};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Acquire {
    reason: String,
    ttl_minutes: Option<u64>,
    scope: Option<Scope>,
    cores: Option<NonZeroU32>,
    memory_bytes: Option<NonZeroU64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Change {
    action: String,
    ttl_minutes: Option<u64>,
    lease_id: Option<String>,
    cores: Option<NonZeroU32>,
    memory_bytes: Option<NonZeroU64>,
}

#[derive(Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
enum Scope {
    Whole,
    Capacity,
}

fn reservation(
    cores: Option<NonZeroU32>,
    memory_bytes: Option<NonZeroU64>,
) -> Result<CapacityReservation, String> {
    if cores.is_none() && memory_bytes.is_none() {
        return Err("capacity requires cores or memoryBytes".into());
    }
    if memory_bytes.is_some_and(|bytes| i64::try_from(bytes.get()).is_err()) {
        return Err("memoryBytes is out of range".into());
    }
    Ok(CapacityReservation {
        cores,
        memory_bytes,
    })
}

impl Acquire {
    fn reservation(&self) -> Result<Option<CapacityReservation>, String> {
        match (
            self.scope,
            self.cores.is_some() || self.memory_bytes.is_some(),
        ) {
            (Some(Scope::Whole), true) => {
                Err("whole scope cannot specify cores or memoryBytes".into())
            }
            (Some(Scope::Capacity), _) | (None, true) => {
                reservation(self.cores, self.memory_bytes).map(Some)
            }
            _ => Ok(None),
        }
    }
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct End {
    reason: Option<String>,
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
    for key in ["scope", "cores", "memoryBytes"] {
        if value.get(key).is_some_and(serde_json::Value::is_null) {
            return Err(format!("{key} cannot be null"));
        }
    }
    serde_json::from_value(value).map_err(|error| error.to_string())
}

use cairn_common::authorization::{LeaseCapacity, LeaseOperation};
use cairn_core::internal::project_services::authority::{
    capacity_lease_request, standing_lease_actor, CapacityLeaseAct,
};
use cairn_db::storage::executor_leases::LeaseScope;

impl FromCapacity for CapacityReservation {
    fn authority_capacity(self) -> LeaseCapacity {
        LeaseCapacity {
            cores: self.cores.map(NonZeroU32::get),
            memory_bytes: self.memory_bytes.map(NonZeroU64::get),
        }
    }
}

trait FromCapacity {
    fn authority_capacity(self) -> LeaseCapacity;
}

fn capacity_change(
    view: &LeaseView,
    change: &Change,
) -> Result<Option<(LeaseOperation, CapacityReservation, Option<u64>)>, String> {
    let LeaseScope::Capacity {
        reservation: current,
        ..
    } = view.lease.scope
    else {
        return Err("expected a capacity lease".into());
    };
    if change.lease_id.as_deref() != Some(view.id()) {
        return Err("capacity changes require the current leaseId".into());
    }
    let has_dimensions = change.cores.is_some() || change.memory_bytes.is_some();
    let (operation, capacity, ttl) = match change.action.as_str() {
        "renew" if !has_dimensions => (
            LeaseOperation::Renew,
            current,
            Some(
                change
                    .ttl_minutes
                    .unwrap_or_else(|| leases::last_ttl_ms(&view.lease) / 60_000),
            ),
        ),
        "resize" => (
            LeaseOperation::Resize,
            reservation(change.cores, change.memory_bytes)?,
            change.ttl_minutes,
        ),
        "release" if !has_dimensions && change.ttl_minutes.is_none() => return Ok(None),
        _ => return Err("invalid capacity lease action or fields".into()),
    };
    if ttl.is_some() {
        leases::ttl_ms(ttl)?;
    }
    Ok(Some((operation, capacity, ttl)))
}

fn shrinking(
    view: &LeaseView,
    operation: LeaseOperation,
    next: CapacityReservation,
    ttl: Option<u64>,
) -> bool {
    let LeaseScope::Capacity {
        reservation: old, ..
    } = view.lease.scope
    else {
        return false;
    };
    operation == LeaseOperation::Resize
        && ttl.is_none()
        && next.cores <= old.cores
        && next.memory_bytes <= old.memory_bytes
        && old != next
}

pub(crate) async fn executor_lease_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<cairn_core::authorization::prepare::Prepared> {
    use cairn_core::authorization::prepare::Prepared;
    if !matches!(item.mode, ChangeMode::Create | ChangeMode::Patch) || request.is_desktop_operator()
    {
        return None;
    }
    let CairnResource::ExecutorLease { name } =
        super::super::target_resource_for_request(orch, request, item)
            .await
            .ok()?
    else {
        return None;
    };
    match standing_lease_actor(orch, request).await {
        Ok(Some(_)) => return None,
        Err(error) => return Some(Prepared::Refused(error)),
        Ok(None) => {}
    }
    let (executor_id, machine) = match machine_of(orch, &name) {
        Ok(found) => found,
        Err(error) => return Some(Prepared::Invalid(error)),
    };
    let current = orch.fleet.active_lease(&executor_id);
    let acquire: Option<Acquire> = if item.mode == ChangeMode::Create {
        match required(item) {
            Ok(value) => Some(value),
            Err(error) => return Some(Prepared::Invalid(error)),
        }
    } else {
        None
    };
    let (operation, capacity, ttl, lease_id, reason) = if let Some(acquire) = acquire.as_ref() {
        match acquire.reservation() {
            Ok(Some(capacity)) => {
                if let Some(view) = current.as_ref() {
                    return Some(Prepared::Refused(leases::held_by_another(view)));
                }
                if acquire.reason.trim().is_empty() {
                    return Some(Prepared::Invalid(
                        "provide a reason for the reservation".into(),
                    ));
                }
                let ttl = match leases::ttl_ms(acquire.ttl_minutes) {
                    Ok(ttl) => ttl / 60_000,
                    Err(error) => return Some(Prepared::Invalid(error)),
                };
                (
                    LeaseOperation::Acquire,
                    capacity,
                    Some(ttl),
                    None,
                    acquire.reason.trim(),
                )
            }
            Ok(None) => {
                let Some(run_id) = request.run_id.as_deref() else {
                    return Some(Prepared::Refused(
                        "a lease is held by a node's work, and this request comes from no run"
                            .to_string(),
                    ));
                };
                let asker = match leases::asker_of_run(&orch.db.local, run_id).await {
                    Ok(asker) => asker,
                    Err(error) => return Some(Prepared::Refused(error)),
                };
                if current.is_some_and(|view| view.family.contains(&asker.job_id)) {
                    return None;
                }
                return Some(Prepared::Authority(lease_request(
                    orch,
                    &executor_id,
                    &machine,
                    &asker,
                    run_id,
                    acquire.reason.trim(),
                )));
            }
            Err(error) => return Some(Prepared::Invalid(error)),
        }
    } else {
        let view = current.as_ref()?;
        let LeaseScope::Capacity {
            ref owner_principal,
            ..
        } = view.lease.scope
        else {
            return None;
        };
        let change: Change = match required(item) {
            Ok(change) => change,
            Err(error) => return Some(Prepared::Invalid(error)),
        };
        let (operation, capacity, ttl) = match capacity_change(view, &change) {
            Ok(parsed) => parsed?,
            Err(error) => return Some(Prepared::Invalid(error)),
        };
        let actor = cairn_core::authorization::resolve_actor(orch, request).await?;
        if actor.principal.node_uri.as_ref() != Some(owner_principal) {
            return Some(Prepared::Refused(
                "only the capacity lease owner may change it".into(),
            ));
        }
        if shrinking(view, operation, capacity, ttl) {
            return None;
        }
        (operation, capacity, ttl, Some(view.id()), "")
    };
    let actor = cairn_core::authorization::resolve_actor(orch, request).await?;
    Some(Prepared::Authority(capacity_lease_request(
        orch,
        &actor,
        CapacityLeaseAct {
            executor_id: &executor_id,
            machine: &machine,
            operation,
            lease_id,
            capacity: capacity.authority_capacity(),
            ttl_minutes: ttl,
            reason,
        },
    )))
}

fn describe(view: &LeaseView) -> String {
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

async fn dispatch_capacity(
    orch: &Orchestrator,
    callback: &McpCallbackRequest,
    item: &ChangeItem,
    executor_id: &str,
    machine: &str,
    dry_run: bool,
) -> Result<String, String> {
    use cairn_common::authorization::AuthorityDecision;
    use cairn_db::storage::{authority::CapacityGrantUse, executor_leases::ExecutorLease};

    let transition = leases::hold_transitions().await;
    let service = standing_lease_actor(orch, callback).await?;
    let actor = match service.as_ref() {
        Some(_) => None,
        None => cairn_core::authorization::resolve_actor(orch, callback).await,
    };
    let actor = service
        .as_ref()
        .map(|service| &service.actor)
        .or(actor.as_ref())
        .ok_or("capacity lease needs an authenticated caller")?;
    let owner = service
        .as_ref()
        .map(|service| service.owner.as_str())
        .or(actor.principal.node_uri.as_deref())
        .ok_or("capacity lease needs an authenticated node")?;
    let current = orch.fleet.active_lease(executor_id);
    let acquire: Option<Acquire> = if item.mode == ChangeMode::Create {
        Some(required(item)?)
    } else {
        None
    };
    let (operation, capacity, ttl, lease_id, reason) = if let Some(acquire) = acquire.as_ref() {
        let capacity = acquire
            .reservation()?
            .ok_or("expected a capacity reservation")?;
        if let Some(view) = current.as_ref() {
            return Err(leases::held_by_another(view));
        }
        if acquire.reason.trim().is_empty() {
            return Err("provide a reason for the reservation".into());
        }
        let ttl = leases::ttl_ms(acquire.ttl_minutes)? / 60_000;
        (
            LeaseOperation::Acquire,
            capacity,
            Some(ttl),
            None,
            acquire.reason.trim(),
        )
    } else {
        let view = current.as_ref().ok_or("no capacity lease stands")?;
        let LeaseScope::Capacity {
            owner_principal, ..
        } = &view.lease.scope
        else {
            return Err("expected a capacity lease".into());
        };
        if owner_principal != owner {
            return Err("only the capacity lease owner may change it".into());
        }
        let change = if item.mode == ChangeMode::Delete {
            let end: End = payload(item)?;
            Change {
                action: "release".to_owned(),
                lease_id: end.lease_id,
                ttl_minutes: None,
                cores: None,
                memory_bytes: None,
            }
        } else {
            required(item)?
        };
        let Some((operation, capacity, ttl)) = capacity_change(view, &change)? else {
            if !dry_run {
                leases::release_capacity(
                    &transition,
                    orch,
                    executor_id,
                    view.id(),
                    leases::CapacityReleaseActor::Owner(owner),
                    None,
                    service.as_ref().map(|service| &service.appearance),
                )
                .await?;
            }
            return Ok(format!(
                "{} capacity lease {} on {machine}.",
                if dry_run { "Would release" } else { "Released" },
                view.id()
            ));
        };
        (operation, capacity, ttl, Some(view.id()), "")
    };
    let _validation = cairn_fleet::models::lock_capacity_validation(&orch.fleet).await;
    let shrinks = current
        .as_ref()
        .is_some_and(|view| shrinking(view, operation, capacity, ttl));
    if !shrinks {
        orch.fleet.validate_capacity_reservation(
            executor_id,
            capacity.cores.map_or(0, NonZeroU32::get),
            capacity.memory_bytes.map_or(0, NonZeroU64::get),
        )?;
    }
    if dry_run {
        return Ok(format!(
            "Would {} capacity lease on {machine}.",
            operation.as_str()
        ));
    }
    let grant = if shrinks {
        None
    } else {
        let request = capacity_lease_request(
            orch,
            actor,
            CapacityLeaseAct {
                executor_id,
                machine,
                operation,
                lease_id,
                capacity: capacity.authority_capacity(),
                ttl_minutes: ttl,
                reason,
            },
        );
        let grant_id = match cairn_core::authorization::gate(actor, &request).await? {
            AuthorityDecision::AllowedByGrant { grant_id, .. } => grant_id,
            AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => {
                return Err(cairn_core::authorization::refusal_message(&request, reason))
            }
            AuthorityDecision::Direct => {
                return Err("capacity leasing requires an explicit grant".into())
            }
        };
        Some(CapacityGrantUse {
            grant_id,
            request,
            context: actor.context.clone(),
        })
    };
    if service.is_some()
        && standing_lease_actor(orch, callback)
            .await?
            .as_ref()
            .is_none_or(|now| now.owner != owner)
    {
        return Err("the service is no longer authorized to act as this owner".into());
    }
    let view = if let Some(view) = current.as_ref() {
        leases::publish_capacity_update(
            &transition,
            orch,
            view,
            owner,
            leases::CapacityChange {
                resize: (operation == LeaseOperation::Resize).then_some(capacity),
                ttl_minutes: ttl,
            },
            grant.as_ref(),
            service.as_ref().map(|service| &service.appearance),
        )
        .await?
    } else {
        let grant = grant.as_ref().ok_or("capacity acquire requires a grant")?;
        let run = callback
            .run_id
            .as_deref()
            .ok_or("capacity acquire requires a run")?;
        let (job_id, holder_node_uri, project_id, issue_number, thread_id) =
            if let Some(service) = service.as_ref() {
                (
                    service.job_id.clone(),
                    actor.principal.node_uri.clone().unwrap_or_default(),
                    service.project_id.clone(),
                    None,
                    Some(service.thread_id.clone()),
                )
            } else {
                let asker = leases::asker_of_run(&orch.db.local, run).await?;
                (
                    asker.job_id,
                    asker.node_uri,
                    asker.project_id,
                    asker.issue_number,
                    asker.thread_id,
                )
            };
        let now = cairn_fleet::unix_time_ms();
        let lease = ExecutorLease {
            scope: LeaseScope::Capacity {
                reservation: capacity,
                owner_principal: owner.to_owned(),
            },
            capacity_appearance: service.as_ref().map(|service| service.appearance.clone()),
            id: uuid::Uuid::new_v4().to_string(),
            executor_id: executor_id.to_owned(),
            executor_name: machine.to_owned(),
            holder_job_id: job_id,
            holder_node_uri,
            holder_project_id: project_id,
            holder_issue_number: issue_number,
            holder_thread_id: thread_id,
            reason: reason.to_owned(),
            state: LeaseState::Active,
            authorized_by_grant_id: Some(grant.grant_id.clone()),
            acquired_by_principal: owner.to_owned(),
            acquired_at_ms: now as i64,
            quiesced_at_ms: None,
            renewed_at_ms: now as i64,
            expires_at_ms: (now + leases::ttl_ms(ttl)?) as i64,
            released_at_ms: None,
            release_cause: None,
            released_by_principal: None,
        };
        leases::publish_capacity_acquire(&transition, orch, lease, grant).await?
    };
    Ok(format!(
        "Capacity lease {} on {machine}; expires {}. Read executor facts for enforcement status.",
        view.id(),
        cairn_common::executor_protocol::describe_remaining(view.expires_at_ms())
    ))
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
    let (executor_id, machine) = machine_of(orch, name).map_err(fail)?;
    let current = orch.fleet.active_lease(&executor_id);
    let operator = callback.is_desktop_operator();
    let capacity = match item.mode {
        ChangeMode::Create => required::<Acquire>(item)
            .and_then(|acquire| acquire.reservation())
            .map_err(fail)?
            .is_some(),
        ChangeMode::Patch | ChangeMode::Delete => current
            .as_ref()
            .is_some_and(|view| matches!(view.lease.scope, LeaseScope::Capacity { .. })),
        _ => false,
    };
    if capacity && !operator {
        return dispatch_capacity(orch, callback, item, &executor_id, &machine, dry_run)
            .await
            .map(Some)
            .map_err(fail);
    }
    if standing_lease_actor(orch, callback)
        .await
        .map_err(fail)?
        .is_some()
    {
        return Err(fail(
            "standing services may only mutate capacity leases".into(),
        ));
    }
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
    let holds = |view: &LeaseView| {
        asker
            .as_ref()
            .is_some_and(|(_, asker)| view.family.contains(&asker.job_id))
    };
    let summary = match item.mode {
        ChangeMode::Create => {
            let acquire: Acquire =
                required(item).map_err(|error| fail(format!("invalid lease acquire: {error}")))?;
            if acquire.reservation().map_err(fail)?.is_some() {
                return Err(fail("the operator does not acquire capacity leases".into()));
            }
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
            let request = lease_request(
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
                if let Ok(still) = unquiet(orch, &view).await {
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
            if change.lease_id.as_deref().is_some_and(|id| id != view.id()) {
                return Err(fail("the expected lease is no longer standing".into()));
            }
            if change.cores.is_some() || change.memory_bytes.is_some() {
                return Err(fail(
                    "only capacity resize takes cores or memoryBytes".into(),
                ));
            }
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
            if operator
                && matches!(
                    view.lease.scope,
                    cairn_db::storage::executor_leases::LeaseScope::Capacity { .. }
                )
            {
                let lease_id = end
                    .lease_id
                    .as_deref()
                    .ok_or_else(|| fail("ending a capacity lease requires leaseId".into()))?;
                if dry_run {
                    return Ok(Some(format!("Would end capacity lease {lease_id}")));
                }
                let transition = leases::hold_transitions().await;
                leases::release_capacity(
                    &transition,
                    orch,
                    &executor_id,
                    lease_id,
                    leases::CapacityReleaseActor::Operator,
                    end.reason.as_deref(),
                    None,
                )
                .await
                .map_err(fail)?;
                return Ok(Some(format!(
                    "Ended capacity lease {lease_id} on {machine}."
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_the_operator_can_end_another_owners_exact_capacity_lease() {
        use super::super::issue_mutation_tests::{
            change_item, request, seed_running_node, seeded_orch,
        };
        use cairn_common::protocol::DispatchOrigin;
        use cairn_db::storage::executor_leases::{by_id, ReleaseCause};
        use serde_json::json;

        let orch = seeded_orch().await;
        let (_, _, run_id) = seed_running_node(&orch).await;
        let asker = leases::asker_of_run(&orch.db.local, &run_id).await.unwrap();
        let machine = "capacity-fixture";
        let _link = orch.fleet.attach_reported_machine_for_test(machine, &[]);
        let (executor_id, public_name) = machine_of(&orch, machine).unwrap();
        let expires = (cairn_fleet::unix_time_ms() + 60_000) as i64;
        orch.db
            .local
            .execute(
                "INSERT INTO executor_leases (id, executor_id, executor_name, holder_job_id,
             holder_node_uri, holder_project_id, reason, state, acquired_by_principal,
             acquired_at_ms, renewed_at_ms, expires_at_ms, reserved_cores,
             capacity_owner_principal)
             VALUES ('lease-current', ?1, ?2, ?3, ?4, ?5, 'fixture', 'active',
             'different-owner', ?6 - 60000, ?6 - 60000, ?6, 2, 'different-owner')",
                cairn_db::turso::params![
                    executor_id.clone(),
                    public_name.clone(),
                    asker.job_id,
                    asker.node_uri,
                    asker.project_id,
                    expires
                ],
            )
            .await
            .unwrap();
        leases::rehydrate(&orch).await.unwrap();
        let reserved = || {
            orch.fleet
                .connections
                .lock()
                .get(&executor_id)
                .unwrap()
                .capacity_reservation
                .cores
        };
        assert_eq!(reserved(), 2);
        let end = |id| {
            change_item(
                &format!("cairn://executors/{public_name}/lease"),
                ChangeMode::Delete,
                Some(json!({"leaseId": id})),
            )
        };
        let agent = McpCallbackRequest {
            run_id: Some(run_id),
            ..request()
        };
        let operator = McpCallbackRequest {
            origin: Some(DispatchOrigin::DesktopOperator),
            ..request()
        };
        let mutate = super::super::dispatch_resource_change;
        assert!(mutate(&orch, &agent, 0, &end("lease-current"), false)
            .await
            .is_err());
        assert!(mutate(&orch, &operator, 0, &end("lease-stale"), false)
            .await
            .is_err());
        assert_eq!(reserved(), 2);
        mutate(&orch, &operator, 0, &end("lease-current"), false)
            .await
            .unwrap();
        assert!(orch.fleet.active_lease(&executor_id).is_none());
        assert_eq!(reserved(), 0);
        let row = by_id(&orch.db.local, "lease-current")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.release_cause, Some(ReleaseCause::OperatorRevoke));
        assert_eq!(row.released_by_principal.as_deref(), Some("operator"));
    }

    #[tokio::test]
    async fn operator_minted_capacity_grant_covers_service_acquire_and_renew() {
        use super::super::issue_mutation_tests::{change_item, seeded_orch};
        use cairn_common::{identity::*, protocol::DispatchOrigin};
        use cairn_core::internal::project_services::authority::{
            mint_capacity_grant, CapacityGrantApproval,
        };
        use cairn_fleet::project_services::{
            rows,
            runs::{ServiceRun, ServiceRunRole},
            ServiceOwner,
        };
        use serde_json::json;

        let orch = seeded_orch().await;
        let db = &orch.db.local;
        let thread = "4e5bea8e-cddb-4afa-9423-17a8bdd99c78";
        let record = "ef7a3645-608e-41e2-8324-fc88dd54ef42";
        db.execute_batch(&format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('{thread}', 'p', 'capacity', 'active', 1, 1);
             INSERT INTO thread_services (id, project_id, thread_id, name, version, data, source_hash, created_at)
             VALUES ('{record}', 'p', '{thread}', 'worker', 1, '{{}}', 'hash', 1);"
        )).await.unwrap();
        let owner = ServiceOwner::Thread {
            id: thread.into(),
            home: cairn_uri::ThreadHome::top("capacity"),
        };
        let job = rows::ensure_service_job(db, "p", &owner, "worker")
            .await
            .unwrap();
        let run_id = rows::mint_run(db, "p", &job).await.unwrap();
        orch.project_services.runs.insert(
            &run_id,
            ServiceRun {
                project_id: "p".into(),
                project_key: "cairn".into(),
                owner,
                service: "worker".into(),
                generation: 1,
                default_branch: "main".into(),
                lease_service_id: Some(record.into()),
                role: ServiceRunRole::Standing,
            },
        );
        let service_principal = format!("cairn://service-principals/{thread}/{record}");
        let machine = "capacity-grant-fixture";
        let _link = orch.fleet.attach_reported_machine_for_test(machine, &[]);
        let (executor_id, public_name) = machine_of(&orch, machine).unwrap();

        let operator = PrincipalRef::Machine {
            device_id: "operator-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "operator-device".into(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(operator, evidence, Vec::new(), None).unwrap();
        let approval = |principal: String| CapacityGrantApproval {
            executor_id: executor_id.clone(),
            service_run_id: run_id.clone(),
            service_principal: principal,
            max_cores: "2".into(),
            max_memory_bytes: "9007199254740993".into(),
        };
        assert!(
            mint_capacity_grant(&orch, approval("wrong".into()), appearance.clone())
                .await
                .is_err()
        );
        let callback = McpCallbackRequest {
            run_id: Some(run_id.clone()),
            origin: Some(DispatchOrigin::StandingService {
                run_id: run_id.clone(),
                generation: 1,
            }),
            ..Default::default()
        };
        let uri = format!("cairn://executors/{public_name}/lease");
        let acquire = |cores| {
            change_item(
                &uri,
                ChangeMode::Create,
                Some(json!({"scope":"capacity","reason":"fixture","cores":cores,"ttlMinutes":10})),
            )
        };
        let mutate = super::super::dispatch_resource_change;
        assert!(mutate(&orch, &callback, 0, &acquire(2), false)
            .await
            .is_err());
        let grant = mint_capacity_grant(&orch, approval(service_principal.clone()), appearance)
            .await
            .unwrap();
        assert!(matches!(
            grant.constraints.constraints.as_slice(),
            [
                cairn_common::authorization::AuthorityConstraint::LeaseCapacity {
                    max_cores: Some(2),
                    max_memory_bytes: Some(9007199254740993),
                }
            ]
        ));
        assert!(orch.fleet.active_lease(&executor_id).is_none());
        assert!(mutate(&orch, &callback, 0, &acquire(3), false)
            .await
            .is_err());
        mutate(&orch, &callback, 0, &acquire(2), false)
            .await
            .unwrap();
        let lease = orch.fleet.active_lease(&executor_id).unwrap();
        assert_eq!(
            lease.lease.authorized_by_grant_id.as_deref(),
            Some(grant.id.as_str())
        );
        assert_eq!(lease.lease.acquired_by_principal, service_principal);
        let renew = change_item(
            &uri,
            ChangeMode::Patch,
            Some(json!({"action":"renew","leaseId":lease.id(),"ttlMinutes":20})),
        );
        mutate(&orch, &callback, 0, &renew, false).await.unwrap();
        let renewed = orch.fleet.active_lease(&executor_id).unwrap();
        assert_eq!(renewed.id(), lease.id());
        assert!(renewed.expires_at_ms() > lease.expires_at_ms());

        {
            let _transition = leases::hold_transitions().await;
            orch.fleet.fence_admission_owned(
                &executor_id,
                cairn_common::workspace_teardown::WORKSPACE_TEARDOWN_FENCE_OWNER.into(),
                "workspace teardown in progress".into(),
            );
        }
        let resize = |cores| {
            change_item(
                &uri,
                ChangeMode::Patch,
                Some(json!({"action":"resize","leaseId":lease.id(),"cores":cores})),
            )
        };
        let sealed = "executor lease admission is sealed for workspace teardown";
        assert!(mutate(&orch, &callback, 0, &renew, false)
            .await
            .unwrap_err()
            .error
            .contains(sealed));
        assert_eq!(
            orch.fleet
                .active_lease(&executor_id)
                .unwrap()
                .expires_at_ms(),
            renewed.expires_at_ms()
        );
        mutate(&orch, &callback, 0, &resize(1), false)
            .await
            .unwrap();
        assert!(mutate(&orch, &callback, 0, &resize(2), false)
            .await
            .unwrap_err()
            .error
            .contains(sealed));
        let release = change_item(
            &uri,
            ChangeMode::Delete,
            Some(json!({"leaseId":lease.id()})),
        );
        mutate(&orch, &callback, 0, &release, false).await.unwrap();
        assert!(mutate(&orch, &callback, 0, &acquire(2), false)
            .await
            .unwrap_err()
            .error
            .contains(sealed));
        assert!(orch.fleet.active_lease(&executor_id).is_none());
        assert!(
            cairn_db::storage::executor_leases::active_for_executor(db, &executor_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn acquire_scope_follows_explicit_scope_or_capacity_dimensions() {
        fn parse(body: serde_json::Value) -> Result<Option<CapacityReservation>, String> {
            serde_json::from_value::<Acquire>(body)
                .map_err(|error| error.to_string())?
                .reservation()
        }

        use serde_json::json;
        assert!(parse(json!({"reason":"test"})).unwrap().is_none());
        assert!(parse(json!({"reason":"test","scope":"whole"}))
            .unwrap()
            .is_none());
        let memory_only = parse(json!({"reason":"test","memoryBytes":4096}))
            .unwrap()
            .unwrap();
        assert_eq!(memory_only.cores, None);
        assert_eq!(memory_only.memory_bytes.map(NonZeroU64::get), Some(4096));
        for body in [
            json!({"reason":"test","scope":"whole","cores":1}),
            json!({"reason":"test","scope":"capacity"}),
            json!({"reason":"test","cores":0}),
            json!({"reason":"test","cores":-1}),
            json!({"reason":"test","cores":1.25}),
            json!({"reason":"test","memoryBytes":u64::MAX}),
            json!({"reason":"test","cores":1,"owner":"forged"}),
        ] {
            assert!(parse(body.clone()).is_err(), "accepted {body}");
        }
    }
}
