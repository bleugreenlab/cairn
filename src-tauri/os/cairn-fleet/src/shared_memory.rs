use crate::unix_time_ms;
use crate::{connection::ExecutorConnectionState, runtime::FleetRuntime};
use std::collections::{HashMap, HashSet};

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    pub fn refresh_shared_host_budgets(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        dispatcher: &mut crate::dispatcher::Dispatcher,
        now: u64,
    ) {
        use crate::dispatcher::shared_room::SharedBudget;
        use crate::host_memory::STALE_MS;
        let projections = self
            .host_memory_history
            .lock()
            .unwrap()
            .projections(crate::host_memory::elapsed_ms());
        let configured = projections
            .iter()
            .map(|p| (p.group_id.clone(), p.member_ids.iter().cloned().collect()))
            .collect();
        if dispatcher.shared_memory.configure(configured).is_err() {
            return;
        }
        for projection in projections {
            // Whether the hour is warm decides only which ambient figure the
            // ceiling sets aside, never whether obligations are reconciled:
            // every member's identity, census and inventory is validated here
            // during warm-up and after gaps alike, so charges stay tracked.
            let mut unmatched = 0_u64;
            let mut latest_service_deductions = 0_u64;
            let mut valid = true;
            let mut raw_member_standing = Some(0_u64);
            for id in &projection.member_ids {
                let Some(entry) = connections.get(id) else {
                    valid = false;
                    break;
                };
                if entry.snapshots_received < 2
                    || now.saturating_sub(entry.last_progress_unix_ms) > STALE_MS
                {
                    valid = false;
                    break;
                }
                let Some(inventory) = &entry.health.shared_memory_commitments else {
                    valid = false;
                    break;
                };
                let Some(observation) = &entry.health.host.shared_memory else {
                    valid = false;
                    break;
                };
                let Some(account_uid) = supported_shared_account(entry, observation) else {
                    valid = false;
                    break;
                };
                if !observation.complete
                    || !inventory.complete
                    || !inventory.settlement_tracking_enabled
                    || inventory.version != 1
                    || inventory.sequence == 0
                    || inventory.rows.len() > 4096
                    || inventory.incarnation != observation.domain.incarnation
                    || now.saturating_sub(inventory.observed_at_unix_ms) > STALE_MS
                    || inventory.observed_at_unix_ms > now.saturating_add(1_000)
                {
                    valid = false;
                    break;
                }
                let mut associated = HashSet::new();
                let mut rows = Vec::with_capacity(inventory.rows.len());
                for row in &inventory.rows {
                    let latest = row
                        .subject
                        .as_ref()
                        .and_then(|s| entry.live_usage.get(s))
                        .filter(|s| {
                            now.saturating_sub(s.measured_at_unix_ms) <= STALE_MS
                                && s.measured_at_unix_ms <= now.saturating_add(1_000)
                        });
                    let from_inventory = row
                        .actual_bytes
                        .zip(row.actual_measured_at_unix_ms)
                        .filter(|(_, at)| {
                            now.saturating_sub(*at) <= STALE_MS && *at <= now.saturating_add(1_000)
                        });
                    let actual = match (latest, from_inventory) {
                        (Some(sample), Some((bytes, at))) if at > sample.measured_at_unix_ms => {
                            Some(bytes)
                        }
                        (Some(sample), _) => sample.resident_bytes,
                        (None, earlier) => earlier.map(|(bytes, _)| bytes),
                    };
                    if let (Some(subject), Some(_)) = (&row.subject, actual) {
                        if !associated.insert(subject.clone()) {
                            valid = false;
                            break;
                        }
                    } else if row.subject.is_some()
                        && !matches!(
                            row.kind.as_str(),
                            "claimed" | "preparing" | "provisioning" | "headroom"
                        )
                    {
                        valid = false;
                        break;
                    }
                    rows.push(crate::dispatcher::shared_room::InventoryRow {
                        acquisitions: row
                            .acquisitions
                            .iter()
                            .map(|acquisition| {
                                crate::dispatcher::shared_room::AcquisitionIdentity {
                                    entry_id: acquisition.entry_id.clone(),
                                    request_id: acquisition.request_id.clone(),
                                    attempt_id: acquisition.attempt_id.clone(),
                                    grant_id: acquisition.grant_id.clone(),
                                }
                            })
                            .collect(),
                        key: row.key.clone(),
                        entry_id: row.entry_id.clone(),
                        request_id: row.request_id.clone(),
                        attempt_id: row.attempt_id.clone(),
                        reservation_bytes: row.reservation_bytes,
                        actual_bytes: actual.unwrap_or(0),
                        headroom: row.kind == "headroom",
                    });
                }
                if !valid {
                    break;
                }
                let Some(usage) =
                    entry
                        .live_usage
                        .unmatched_resident_bytes(now, STALE_MS, &associated)
                else {
                    valid = false;
                    break;
                };
                let daemon = &entry.health.machine.process.resident_bytes;
                let Some(daemon_bytes) = daemon.value() else {
                    valid = false;
                    break;
                };
                if now.saturating_sub(daemon.measured_at_unix_ms) > STALE_MS {
                    valid = false;
                    break;
                }
                raw_member_standing = raw_member_standing
                    .zip(entry.health.memory_record.standing_bytes)
                    .map(|(largest, raw)| largest.max(raw));
                if dispatcher
                    .shared_memory
                    .confirm_host_boot(
                        id,
                        &observation.domain.host_id_hash,
                        &observation.domain.boot_id,
                        entry.generation,
                    )
                    .is_err()
                {
                    valid = false;
                    break;
                }
                if dispatcher
                    .shared_memory
                    .confirm_account_identity(id, entry.generation, account_uid)
                    .is_err()
                {
                    valid = false;
                    break;
                }
                if dispatcher
                    .shared_memory
                    .reconcile_inventory(
                        id,
                        entry.generation,
                        &inventory.incarnation,
                        inventory.sequence,
                        &rows,
                        &inventory.adopted_keys,
                        &inventory.settled_keys,
                    )
                    .is_err()
                {
                    valid = false;
                    break;
                }
                if observation.cgroup.is_some() {
                    latest_service_deductions =
                        latest_service_deductions.saturating_add(observation.attributed_bytes);
                }
                unmatched = unmatched
                    .saturating_add(usage)
                    .saturating_add(*daemon_bytes);
            }
            if !valid {
                dispatcher.shared_memory.invalidate(&projection.group_id);
                continue;
            }
            dispatcher.shared_memory.recover(&projection.group_id);
            let (Some(total), Some(ambient)) = (
                projection.total_bytes,
                shared_ambient_bytes(&projection, raw_member_standing),
            ) else {
                dispatcher.shared_memory.invalidate(&projection.group_id);
                continue;
            };
            let ceiling = total.saturating_sub(ambient);
            dispatcher.shared_memory.refresh(
                &projection.group_id,
                SharedBudget {
                    ceiling_bytes: ceiling,
                    unmatched_owned_bytes: unmatched,
                    sampled_owned_floor_bytes: projection
                        .current_service_deduction_bytes
                        .max(latest_service_deductions),
                    valid_until_unix_ms: now.saturating_add(
                        STALE_MS.saturating_sub(projection.newest_age_ms.unwrap_or(STALE_MS)),
                    ),
                },
            );
        }
    }
}

/// Memory a shared group's commitment ceiling sets aside as not Cairn's.
///
/// A warm hour supplies the reconciled hourly standing. Until then, or after a
/// gap, the ceiling falls back to the largest member's raw account-local
/// standing: each member's raw figure is the host's use less only its own
/// work, so every one of them already covers the ambient peak it sampled and
/// the largest covers them all. It also counts sibling work, which the ledger
/// charges again, so the fallback over-constrains while a sibling has been
/// busy within its raw window; it never under-counts. The reconciled peak
/// since warm-up began joins it, and the fresh current residual bounds both.
/// A member without a raw figure or a group without a fresh aligned residual
/// gives no ceiling, and the group holds.
fn shared_ambient_bytes(
    projection: &crate::host_memory::Projection,
    raw_member_standing: Option<u64>,
) -> Option<u64> {
    let current = projection.current_residual_bytes?;
    let historical = match projection.standing_bytes {
        Some(warm) => warm,
        None => raw_member_standing?.max(projection.observed_peak_bytes.unwrap_or(0)),
    };
    Some(historical.max(current))
}

pub fn supported_shared_account(
    entry: &ExecutorConnectionState,
    sample: &cairn_common::executor_protocol::SharedMemoryObservation,
) -> Option<u32> {
    if entry.colocated || entry.advertisement.capabilities.os != "linux" {
        return None;
    }
    crate::host_memory::census_account(sample)
}

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    /// Hydration configures groups before the first health or placement event.
    pub fn configure_shared_memory_groups(
        &self,
        groups: std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    ) -> Result<(), &'static str> {
        self.lock_placing().core.shared_memory.configure(groups)
    }

    pub fn tracks_shared_memory_executor(&self, executor: &str) -> bool {
        self.lock_placing()
            .core
            .shared_memory
            .tracks_executor(executor)
    }

    /// Caller authenticates the current link and validates fresh domain/UID and
    /// committed-prefix metadata before this independent admission-free path.
    #[allow(clippy::too_many_arguments)]
    pub fn process_shared_settlement_prefix(
        &self,
        executor: &str,
        generation: u64,
        host_hash: &str,
        boot_id: &str,
        account_uid: u32,
        inventory: &cairn_common::executor_protocol::SharedMemoryCommitments,
    ) -> Result<(), &'static str> {
        let present: Vec<_> = inventory.rows.iter().map(|row| row.key.clone()).collect();
        let identity = |a: &cairn_common::executor_protocol::SharedMemoryAcquisition| {
            crate::dispatcher::shared_room::AcquisitionIdentity {
                grant_id: a.grant_id.clone(),
                entry_id: a.entry_id.clone(),
                request_id: a.request_id.clone(),
                attempt_id: a.attempt_id.clone(),
            }
        };
        let settled_acquisitions: Vec<_> = inventory
            .settled_acquisitions
            .iter()
            .map(identity)
            .collect();
        let present_acquisitions: Vec<_> = inventory
            .rows
            .iter()
            .flat_map(|row| row.acquisitions.iter())
            .map(identity)
            .collect();
        let mut placing = self.lock_placing();
        let ledger = &mut placing.core.shared_memory;
        if !ledger.tracks_executor(executor) {
            return Ok(());
        }
        ledger.confirm_host_boot(executor, host_hash, boot_id, generation)?;
        ledger.confirm_account_identity(executor, generation, account_uid)?;
        ledger.accept_settlement_prefix(
            executor,
            generation,
            &crate::dispatcher::shared_room::SettlementPrefix {
                incarnation: &inventory.incarnation,
                inventory_sequence: inventory.sequence,
                boot_id,
                journal_id: inventory
                    .settlement_journal_id
                    .as_deref()
                    .ok_or("no valid durable settlement prefix")?,
                through_sequence: inventory.settlement_sequence,
                settled_keys: &inventory.settled_keys,
                present_keys: &present,
                settled_acquisitions: &settled_acquisitions,
                present_acquisitions: &present_acquisitions,
            },
        )
    }

    pub fn shared_memory_grant_id(
        &self,
        id: u64,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
    ) -> Option<String> {
        self.lock_placing()
            .core
            .shared_memory
            .obligations()
            .find(|o| {
                o.id == id
                    && o.entry_id == entry_id
                    && o.executor_id == executor_id
                    && o.generation == generation
            })
            .and_then(|o| o.grant_id.clone())
    }

    pub fn shared_memory_tracking(&self, executor: &str) -> bool {
        self.lock_placing()
            .core
            .shared_memory
            .tracking_required(executor)
    }

    /// Clone under placement only; release the guard before taking connections.
    pub fn shared_memory_settlement_ack(
        &self,
        executor: &str,
        generation: u64,
    ) -> Option<cairn_common::executor_protocol::SharedMemorySettlementAck> {
        let ack = self
            .lock_placing()
            .core
            .shared_memory
            .accepted_settlement_ack(executor, generation)?;
        Some(cairn_common::executor_protocol::SharedMemorySettlementAck {
            boot_id: ack.boot_id,
            journal_id: ack.journal_id,
            through_sequence: ack.through_sequence,
        })
    }

    pub fn shared_headroom_released(&self, entry_id: &str, executor_id: &str, generation: u64) {
        self.lock_placing()
            .core
            .shared_memory
            .headroom_released(entry_id, executor_id, generation);
    }

    /// A truthful, queue-validated refusal before grant, unlike timeout routing.
    pub fn shared_offer_refused(&self, entry_id: &str, executor_id: &str, generation: u64) {
        let mut placing = self.lock_placing();
        let Some(id) = placing
            .core
            .shared_memory
            .matching(entry_id, executor_id, generation)
        else {
            return;
        };
        if placing.core.reserved_on(entry_id) == Some(executor_id) {
            // The executor retains this designated hold after refusing its offer.
            placing.core.shared_memory.set_headroom(id, true);
        } else {
            placing.core.shared_memory.resolve(id);
        }
    }

    /// Result or causally witnessed absence for this physical execution attempt.
    /// Disconnect, local timeout and cancellation requests must never call this.
    pub fn shared_attempt_ended(&self, key: &(String, String), executor_id: &str, generation: u64) {
        let mut placing = self.lock_placing();
        let ids: Vec<u64> = placing
            .core
            .shared_memory
            .obligations()
            .filter(|o| {
                o.attempt.as_ref() == Some(key)
                    && o.executor_id == executor_id
                    && o.generation <= generation
            })
            .map(|o| o.id)
            .collect();
        for id in ids {
            placing.core.shared_memory.resolve(id);
        }
    }

    pub fn observe_shared_memory(&self, entry: &ExecutorConnectionState, now: u64) {
        self.observe_shared_settlements(entry, unix_time_ms());
        let mut history = self.host_memory_history.lock().unwrap();
        let id = &entry.identity.executor_id;
        if entry.advertisement.capabilities.os != "linux" {
            history.invalidate_member(
                id,
                &format!(
                    "member {id} uses {}; the shared-memory collector is Linux-only",
                    entry.advertisement.capabilities.os
                ),
            );
            return;
        }
        let Some(sample) = &entry.health.host.shared_memory else {
            history.invalidate_member(
                id,
                "member has no shared-memory observation (legacy or unavailable)",
            );
            return;
        };
        let Some(account_uid) = supported_shared_account(entry, sample) else {
            history.invalidate_member(
                id,
                "member has no verified own-account or memory-domain evidence",
            );
            return;
        };
        history.observe_census(id, account_uid, sample, now);
    }

    /// Durable exits must be acknowledged even while standing is warming or a
    /// process census has a gap; acknowledgment does not open admission.
    fn observe_shared_settlements(&self, entry: &ExecutorConnectionState, now: u64) {
        let Some(sample) = &entry.health.host.shared_memory else {
            return;
        };
        let Some(uid) = supported_shared_account(entry, sample) else {
            return;
        };
        let Some(inventory) = &entry.health.shared_memory_commitments else {
            return;
        };
        if inventory.version != 1
            || inventory.sequence == 0
            || inventory.incarnation != sample.domain.incarnation
            || inventory.rows.len() > 4096
            || inventory.settled_keys.len() > 4096
            || now.saturating_sub(inventory.observed_at_unix_ms) > crate::host_memory::STALE_MS
            || inventory.observed_at_unix_ms > now.saturating_add(1_000)
            || inventory
                .settlement_journal_id
                .as_ref()
                .is_none_or(|id| id.is_empty() || id.len() > 128)
        {
            return;
        }
        let id = &entry.identity.executor_id;
        if !self.tracks_shared_memory_executor(id) {
            return;
        }
        if let Err(error) = self.process_shared_settlement_prefix(
            id,
            entry.generation,
            &sample.domain.host_id_hash,
            &sample.domain.boot_id,
            uid,
            inventory,
        ) {
            log::debug!("shared-memory settlement prefix for {id} remains held: {error}");
        }
    }
}
