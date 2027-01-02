use cairn_fleet::handle::LeasesFleetExt as _;

use super::text::bytes;

pub(crate) fn render_lease_line(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    executor_id: &str,
    name: &str,
) -> String {
    match orch.fleet.active_lease(executor_id) {
        None => format!("\nLease: none (cairn://executors/{name}/lease)\n"),
        Some(view) => format!(
            "\nLease: {} to {} until {} ({}); {} (cairn://executors/{name}/lease)\n",
            view.lease.state.as_str(),
            view.lease.holder_node_uri,
            cairn_common::executor_protocol::describe_clock(view.expires_at_ms()),
            cairn_common::executor_protocol::describe_remaining(view.expires_at_ms()),
            match &view.lease.scope {
                cairn_db::storage::executor_leases::LeaseScope::Whole => {
                    "whole machine: other callers' work waits".to_string()
                }
                cairn_db::storage::executor_leases::LeaseScope::Capacity {
                    reservation, ..
                } => {
                    format!("capacity reservation: {}", lease_capacity(*reservation))
                }
            },
        ),
    }
}

fn lease_capacity(reservation: cairn_db::storage::executor_leases::CapacityReservation) -> String {
    let mut dimensions = Vec::new();
    if let Some(cores) = reservation.cores {
        dimensions.push(format!("{cores} cores"));
    }
    if let Some(memory) = reservation.memory_bytes {
        dimensions.push(bytes(memory.get()));
    }
    dimensions.join(" / ")
}

fn lease_runtime(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    executor_id: &str,
    reservation: cairn_db::storage::executor_leases::CapacityReservation,
) -> (
    Option<usize>,
    Option<u64>,
    Option<cairn_common::executor_protocol::WorkPolicyStatus>,
    Option<String>,
) {
    let connections = orch.fleet.connections.lock();
    let Some(entry) = connections.get(executor_id) else {
        return (
            None,
            None,
            None,
            reservation
                .memory_bytes
                .map(|_| "executor disconnected; memory headroom unconfirmed".into()),
        );
    };
    let projected = entry.capacity_reservation;
    if projected.cores != reservation.cores.map_or(0, std::num::NonZeroU32::get)
        || projected.memory_bytes
            != reservation
                .memory_bytes
                .map_or(0, std::num::NonZeroU64::get)
    {
        return (
            None,
            None,
            Some(cairn_common::executor_protocol::WorkPolicyStatus::Pending),
            reservation
                .memory_bytes
                .map(|_| "waiting for the reservation projection".into()),
        );
    }
    let cores = entry.advertisement.capabilities.logical_cores;
    let reserved = entry.capacity_reservation.cores as usize;
    (
        (cores > 0).then(|| cores.saturating_sub(reserved)),
        cairn_fleet::connection::capacity_memory_room(entry).map(|(_, _, _, room)| room),
        Some(entry.work_policy_status()),
        cairn_fleet::connection::capacity_memory_drain_blocker(entry),
    )
}

pub(crate) fn render_lease_json(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    name: &str,
) -> Result<String, String> {
    let (executor_id, _) = cairn_fleet::management::machine_of(orch, name)?;
    let value = match orch.fleet.active_lease(&executor_id) {
        None => serde_json::json!({ "leased": false }),
        Some(view) => {
            use cairn_db::storage::executor_leases::LeaseScope;
            let mut facts = serde_json::json!({
                "leased": true,
                "id": view.lease.id,
                "state": view.lease.state.as_str(),
                "holder": view.lease.holder_node_uri,
                "expiresAtMs": view.expires_at_ms(),
                "waiting": orch.fleet.waiting_on_lease(&executor_id),
            });
            match &view.lease.scope {
                LeaseScope::Whole => facts["scope"] = serde_json::json!("whole"),
                LeaseScope::Capacity {
                    reservation,
                    owner_principal,
                } => {
                    facts["scope"] = serde_json::json!("capacity");
                    facts["ownerPrincipal"] = serde_json::json!(owner_principal);
                    facts["reserved"] = serde_json::json!({
                        "cores": reservation.cores,
                        "memoryBytes": reservation.memory_bytes,
                    });
                    let (cores, memory_bytes, enforcement, memory_blocker) =
                        lease_runtime(orch, &executor_id, *reservation);
                    facts["remaining"] = serde_json::json!({
                        "cores": cores,
                        "memoryBytes": memory_bytes,
                    });
                    facts["enforcement"] = serde_json::json!(enforcement);
                    facts["memoryBlocker"] = serde_json::json!(memory_blocker);
                }
            }
            facts
        }
    };
    serde_json::to_string_pretty(&value).map_err(|error| error.to_string())
}

pub(crate) async fn render_lease(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    name: &str,
) -> Result<String, String> {
    use std::fmt::Write as _;
    let (executor_id, machine) = cairn_fleet::management::machine_of(orch, name)?;
    let mut out = format!("# Machine lease on {machine}\n\n");
    let Some(view) = orch.fleet.active_lease(&executor_id) else {
        let _ = writeln!(
            out,
            "{machine} is unleased: placement admits every caller's work there as usual. Acquire it with the create action below; the operator approves it once, or always for your project or thread."
        );
        return Ok(out);
    };
    let lease = &view.lease;
    let clock =
        |ms: i64| cairn_common::executor_protocol::describe_clock(u64::try_from(ms).unwrap_or(0));
    if let cairn_db::storage::executor_leases::LeaseScope::Capacity {
        reservation,
        owner_principal,
    } = &lease.scope
    {
        let _ = writeln!(out, "- scope: capacity ({})", lease_capacity(*reservation));

        let _ = writeln!(
            out,
            "- owner: {owner_principal} ({})",
            lease.holder_node_uri
        );
        let _ = writeln!(out, "- reason: {}", lease.reason);
        let _ = writeln!(out, "- expires: {}", clock(lease.expires_at_ms));
        let (cores, memory, enforcement, memory_blocker) =
            lease_runtime(orch, &executor_id, *reservation);
        if let Some(blocker) = memory_blocker {
            let _ = writeln!(out, "- memory readiness: {blocker}");
        }
        let cores = cores
            .map(|cores| cores.to_string())
            .unwrap_or_else(|| "unknown".into());
        let memory = memory.map(bytes).unwrap_or_else(|| "unknown".into());
        let _ = writeln!(out, "- logical cores after reservation: {cores}");
        let _ = writeln!(out, "- memory room for new Cairn work: {memory}");
        use cairn_common::executor_protocol::WorkPolicyStatus;
        let enforcement = match enforcement {
            None => "executor disconnected; current enforcement unconfirmed".into(),
            Some(WorkPolicyStatus::Pending) => "awaiting executor confirmation".into(),
            Some(WorkPolicyStatus::Applied {
                max_cpu_cores,
                priority_pending,
            }) => {
                let quota = max_cpu_cores
                    .map(|cores| format!("hard CPU ceiling for executor work: {cores} cores"))
                    .unwrap_or_else(|| "no CPU quota requested".into());
                if priority_pending {
                    format!("{quota}; existing work not yet lowered")
                } else {
                    quota
                }
            }
            Some(WorkPolicyStatus::PriorityOnly {
                reason,
                priority_pending,
            }) => {
                let pending = if priority_pending {
                    "; existing work not yet lowered"
                } else {
                    ""
                };
                format!("priority only: {reason}{pending}")
            }
            Some(WorkPolicyStatus::Unsupported { reason }) => format!("placement only: {reason}"),
            Some(WorkPolicyStatus::Failed { reason }) => format!("failed: {reason}"),
        };
        let _ = writeln!(out, "- enforcement: {enforcement}");
        out.push_str(
            "\nCairn work that fits may still be placed here. Renew explicitly before expiry.\n",
        );
        return Ok(out);
    }
    out.push_str("- scope: whole machine\n");
    let state = match lease.state {
        cairn_db::storage::executor_leases::LeaseState::Active => format!(
            "active (quiet since {})",
            lease.quiesced_at_ms.map(clock).unwrap_or_default()
        ),
        cairn_db::storage::executor_leases::LeaseState::Quiescing => {
            "quiescing: other work or model teardown is still finishing; start a benchmark only once it is active".to_string()
        }
        cairn_db::storage::executor_leases::LeaseState::Released => "released".to_string(),
    };
    let _ = writeln!(out, "- state: {state}");
    let place = match (&lease.holder_issue_number, &lease.holder_thread_id) {
        (Some(number), _) => format!("issue {number}"),
        (None, Some(thread)) => format!("thread {thread}"),
        (None, None) => "no issue or thread".to_string(),
    };
    let _ = writeln!(
        out,
        "- holder: {} (project {}, {place}) and its sub-agent tasks",
        lease.holder_node_uri, lease.holder_project_id
    );
    let _ = writeln!(out, "- reason: {}", lease.reason);
    let _ = writeln!(
        out,
        "- authorized by: {} (acquired by {})",
        lease
            .authorized_by_grant_id
            .as_deref()
            .map(|grant| format!("grant {grant} (cairn://grants/{grant})"))
            .unwrap_or_else(|| "no recorded grant".to_string()),
        lease.acquired_by_principal
    );
    let _ = writeln!(
        out,
        "- acquired {}; renewed {}; expires {} ({})",
        clock(lease.acquired_at_ms),
        clock(lease.renewed_at_ms),
        clock(lease.expires_at_ms),
        cairn_common::executor_protocol::describe_remaining(view.expires_at_ms())
    );
    let still = cairn_core::internal::fleet::leases::unquiet(orch, &view).await?;
    if still.is_empty() {
        out.push_str("- other work in flight: none\n");
    } else {
        out.push_str("- still finishing (waited out, never cancelled by the lease):\n");
        for line in still.batches.iter().chain(&still.inference) {
            let _ = writeln!(out, "  - {line}");
        }
    }
    if let Ok(models) = cairn_fleet::models::view(orch).await {
        let evicted: Vec<String> = models
            .departures
            .iter()
            .filter(|departure| {
                departure.at >= lease.acquired_at_ms
                    && matches!(
                        &departure.why,
                        cairn_fleet::models::Left::MachineLeased { machines }
                            if machines.iter().any(|m| m == &machine)
                    )
            })
            .map(|departure| format!("{} (deployment {})", departure.model, departure.deployment))
            .collect();
        let _ = writeln!(
            out,
            "- inference evicted for it: {}",
            if evicted.is_empty() {
                "none".to_string()
            } else {
                evicted.join(", ")
            }
        );
    }
    let _ = writeln!(
        out,
        "- other callers' work waiting on it: {}",
        orch.fleet.waiting_on_lease(&executor_id)
    );
    out.push_str("\nThe holder's running work on the machine renews the lease; renew it explicitly otherwise. It is released when its holder ends.\n");
    Ok(out)
}
