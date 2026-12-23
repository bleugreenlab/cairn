use crate::unix_time_ms;
use crate::{connection::ExecutorConnectionState, runtime::FleetRuntime};
use std::collections::{HashMap, HashSet};

impl<H> FleetRuntime<H> {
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

impl<H> FleetRuntime<H> {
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

    // WHY: lock order: clone under placement only, and release that guard
    // before taking connections.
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
            // WHY: the executor retains this designated hold after refusing its offer.
            placing.core.shared_memory.set_headroom(id, true);
        } else {
            placing.core.shared_memory.resolve(id);
        }
    }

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

#[cfg(test)]
mod shared_capacity_tests {
    use super::*;
    use crate::testing::fleet_entry;
    use cairn_common::wire_vocabulary::Measurement;
    use std::sync::{Arc, Mutex};

    fn ledger_member(
        id: &str,
        history: &Arc<Mutex<crate::host_memory::History>>,
        now: u64,
        raw: u64,
    ) -> ExecutorConnectionState {
        use cairn_common::executor_protocol::{
            HostMemoryDomain, SharedMemoryCommitments, SharedMemoryObservation,
        };
        let (_, mut entry) = fleet_entry(id, "linux", 0, &[]);
        entry.host_memory_history = history.clone();
        entry.snapshots_received = 2;
        entry.last_progress_unix_ms = now;
        entry
            .live_usage
            .adopt(&Measurement::measured(now, Vec::new()));
        let health = Arc::make_mut(&mut entry.health);
        health.memory_record.standing_bytes = Some(raw);
        health.machine.process.resident_bytes = Measurement::measured(now, 0);
        health.host.shared_memory = Some(SharedMemoryObservation {
            account_uid: Some(if id == "general" { 1000 } else { 1002 }),
            sequence: 1,
            start_boot_ms: 0,
            end_boot_ms: 10,
            domain: HostMemoryDomain {
                version: 1,
                host_id_hash: "0".repeat(64),
                boot_id: "boot".into(),
                kind: "linux-host-memavailable".into(),
                incarnation: id.into(),
            },
            total_bytes: 128 << 30,
            used_bytes: 0,
            attributed_bytes: 0,
            daemon_bytes: 0,
            complete: true,
            basis: "linux-private-anonymous-resident-v1".into(),
            cgroup: None,
            transient: None,
            gap: None,
            preceding: Vec::new(),
        });
        health.shared_memory_commitments = Some(SharedMemoryCommitments {
            settled_acquisitions: Vec::new(),
            settlement_tracking_enabled: true,
            adopted_keys: Vec::new(),
            settled_keys: Vec::new(),
            settlement_journal_id: None,
            settlement_sequence: 0,
            version: 1,
            incarnation: id.into(),
            sequence: 1,
            observed_at_unix_ms: now,
            complete: true,
            gap: None,
            rows: Vec::new(),
        });
        entry
    }

    #[test]
    fn shared_group_recovers_busy_work_then_waits_for_real_commitment_room() {
        use cairn_common::executor_protocol::{
            HostMemoryDomain, SharedMemoryCommitment, SharedMemoryCommitments,
            SharedMemoryObservation,
        };
        const GIB: u64 = 1 << 30;
        const HOUR: u64 = 3_600_000;
        let now = unix_time_ms();
        let history = Arc::new(Mutex::new(crate::host_memory::History::default()));
        history
            .lock()
            .unwrap()
            .configure(std::collections::BTreeMap::from([(
                "host".into(),
                vec!["general".into(), "publisher".into()],
            )]));
        let base = crate::host_memory::elapsed_ms() - HOUR;
        for at in (0..=HOUR).step_by(5_000) {
            for (id, own) in [("general", 100 * GIB), ("publisher", 0)] {
                history.lock().unwrap().observe(
                    id,
                    crate::host_memory::Observation {
                        account_uid: if id == "general" { 1000 } else { 1002 },
                        domain: "host/boot/source".into(),
                        incarnation: id.into(),
                        sequence: at / 5_000 + 1,
                        start_ms: at,
                        end_ms: at + 10,
                        total_bytes: 128 * GIB,
                        used_bytes: 110 * GIB,
                        attributed_bytes: own,
                        complete: true,
                        cgroup: None,
                    },
                    base + at,
                );
            }
        }
        let mut connections = HashMap::new();
        for id in ["general", "publisher"] {
            let (_, mut entry) = fleet_entry(id, "linux", 0, &[]);
            entry.host_memory_history = history.clone();
            entry.snapshots_received = 2;
            entry.last_progress_unix_ms = now;
            entry
                .live_usage
                .adopt(&Measurement::measured(now, Vec::new()));
            let health = Arc::make_mut(&mut entry.health);
            health.machine.process.resident_bytes = Measurement::measured(now, 1 << 20);
            health.host.shared_memory = Some(SharedMemoryObservation {
                account_uid: Some(if id == "general" { 1000 } else { 1002 }),
                sequence: 721,
                start_boot_ms: HOUR,
                end_boot_ms: HOUR + 10,
                domain: HostMemoryDomain {
                    version: 1,
                    host_id_hash: "0".repeat(64),
                    boot_id: "boot".into(),
                    kind: "linux-host-memavailable".into(),
                    incarnation: id.into(),
                },
                total_bytes: 128 * GIB,
                used_bytes: 110 * GIB,
                attributed_bytes: if id == "general" { 100 * GIB } else { 0 },
                daemon_bytes: 0,
                complete: true,
                basis: "linux-private-anonymous-resident-v1".into(),
                cgroup: None,
                transient: None,
                gap: None,
                preceding: Vec::new(),
            });
            health.shared_memory_commitments = Some(SharedMemoryCommitments {
                settled_acquisitions: Vec::new(),
                settlement_tracking_enabled: true,
                adopted_keys: Vec::new(),
                settled_keys: Vec::new(),
                settlement_journal_id: None,
                settlement_sequence: 0,
                version: 1,
                incarnation: id.into(),
                sequence: 1,
                observed_at_unix_ms: now,
                complete: true,
                gap: None,
                rows: if id == "general" {
                    vec![SharedMemoryCommitment {
                        acquisitions: Vec::new(),
                        key: "physical-general-work".into(),
                        entry_id: None,
                        request_id: Some("work".into()),
                        attempt_id: Some("attempt".into()),
                        reservation_bytes: 100 * GIB,
                        actual_bytes: Some(100 * GIB),
                        actual_measured_at_unix_ms: Some(now),
                        kind: "running".into(),
                        subject: Some(cairn_common::executor_protocol::LiveUsageSubject::Command {
                            request_id: "work".into(),
                            attempt_id: "attempt".into(),
                        }),
                    }]
                } else {
                    Vec::new()
                },
            });
            connections.insert(id.to_string(), entry);
        }
        let mut fleet = FleetRuntime::<()>::default();
        fleet.host_memory_history = history;
        let mut dispatcher = crate::dispatcher::Dispatcher::default();
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        let publication = 23 * GIB + GIB / 5;
        assert!(!dispatcher
            .shared_memory
            .can_charge("publish", "publisher", 1, publication, now));
        let general = connections.get_mut("general").unwrap();
        let inventory = Arc::make_mut(&mut general.health)
            .shared_memory_commitments
            .as_mut()
            .unwrap();
        inventory.sequence += 1;
        inventory.rows[0] = SharedMemoryCommitment {
            acquisitions: Vec::new(),
            key: "next-physical-attempt".into(),
            entry_id: None,
            request_id: Some("next".into()),
            attempt_id: Some("next-attempt".into()),
            reservation_bytes: 60 * GIB,
            actual_bytes: None,
            actual_measured_at_unix_ms: None,
            kind: "preparing".into(),
            subject: Some(cairn_common::executor_protocol::LiveUsageSubject::Command {
                request_id: "next".into(),
                attempt_id: "next-attempt".into(),
            }),
        };
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(dispatcher
            .shared_memory
            .can_charge("publish", "publisher", 1, publication, now));
        let inventory = Arc::make_mut(&mut connections.get_mut("general").unwrap().health)
            .shared_memory_commitments
            .as_mut()
            .unwrap();
        inventory.sequence += 1;
        inventory.rows[0].kind = "running".into();
        inventory.rows[0].actual_bytes = Some(100 * GIB);
        inventory.rows[0].actual_measured_at_unix_ms = Some(now);
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(!dispatcher
            .shared_memory
            .can_charge("publish", "publisher", 1, publication, now));
        let inventory = Arc::make_mut(&mut connections.get_mut("general").unwrap().health)
            .shared_memory_commitments
            .as_mut()
            .unwrap();
        inventory.sequence += 1;
        inventory.rows.clear();
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(dispatcher
            .shared_memory
            .can_charge("publish", "publisher", 1, publication, now));
    }

    #[test]
    fn a_poisoned_raw_standing_holds_the_publication_until_the_shared_hour_warms() {
        const GIB: u64 = 1 << 30;
        const HOUR: u64 = 3_600_000;
        let now = unix_time_ms();
        let history = Arc::new(Mutex::new(crate::host_memory::History::default()));
        history
            .lock()
            .unwrap()
            .configure(std::collections::BTreeMap::from([(
                "host".into(),
                vec!["general".into(), "publisher".into()],
            )]));
        let base = crate::host_memory::elapsed_ms() - HOUR;
        let slot = |boot_ms: u64| {
            let busy = boot_ms < 600_000;
            for id in ["general", "publisher"] {
                history.lock().unwrap().observe(
                    id,
                    crate::host_memory::Observation {
                        account_uid: if id == "general" { 1000 } else { 1002 },
                        domain: "host/boot/source".into(),
                        incarnation: id.into(),
                        sequence: boot_ms / 5_000 + 1,
                        start_ms: boot_ms,
                        end_ms: boot_ms + 10,
                        total_bytes: 128 * GIB,
                        used_bytes: if busy { 110 * GIB } else { 10 * GIB },
                        attributed_bytes: if busy && id == "general" {
                            100 * GIB
                        } else {
                            0
                        },
                        complete: true,
                        cgroup: None,
                    },
                    base + boot_ms,
                );
            }
        };
        for boot_ms in (0..HOUR).step_by(5_000) {
            slot(boot_ms);
        }
        let connections: HashMap<String, ExecutorConnectionState> =
            [("general", 10 * GIB), ("publisher", 110 * GIB)]
                .into_iter()
                .map(|(id, raw)| (id.to_string(), ledger_member(id, &history, now, raw)))
                .collect();
        let generation = connections["general"].generation;
        let mut fleet = FleetRuntime::<()>::default();
        fleet.host_memory_history = history.clone();
        let mut dispatcher = crate::dispatcher::Dispatcher::default();
        let publication = 23 * GIB + GIB / 5;

        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(dispatcher
            .shared_memory
            .can_charge("small", "general", generation, 4 * GIB, now));
        assert!(dispatcher
            .shared_memory
            .can_charge("leg", "publisher", generation, 18 * GIB, now));
        assert!(
            !dispatcher
                .shared_memory
                .can_charge("leg", "publisher", generation, publication, now),
            "one slot short of a warm hour, the poisoned raw standing still bounds it"
        );

        slot(HOUR);
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(dispatcher.shared_memory.can_charge(
            "leg",
            "publisher",
            generation,
            publication,
            now
        ));
        assert!(dispatcher.shared_memory.can_charge(
            "leg",
            "publisher",
            generation,
            118 * GIB,
            now
        ));
        assert!(!dispatcher.shared_memory.can_charge(
            "leg",
            "publisher",
            generation,
            119 * GIB,
            now
        ));
    }

    #[test]
    fn a_warming_shared_group_admits_fitting_work_on_raw_standing_and_keeps_its_charges() {
        const GIB: u64 = 1 << 30;
        let now = unix_time_ms();
        let history = Arc::new(Mutex::new(crate::host_memory::History::default()));
        history
            .lock()
            .unwrap()
            .configure(std::collections::BTreeMap::from([(
                "host".into(),
                vec!["general".into(), "publisher".into()],
            )]));
        let slot = |boot_ms: u64, at: u64| {
            for (id, own) in [("general", 8 * GIB), ("publisher", 2 * GIB)] {
                history.lock().unwrap().observe(
                    id,
                    crate::host_memory::Observation {
                        account_uid: if id == "general" { 1000 } else { 1002 },
                        domain: "host/boot/source".into(),
                        incarnation: id.into(),
                        sequence: boot_ms / 5_000 + 1,
                        start_ms: boot_ms,
                        end_ms: boot_ms + 10,
                        total_bytes: 128 * GIB,
                        used_bytes: 20 * GIB,
                        attributed_bytes: own,
                        complete: true,
                        cgroup: None,
                    },
                    at,
                );
            }
        };
        let base = crate::host_memory::elapsed_ms() - 10_000;
        for boot_ms in [0, 5_000, 10_000] {
            slot(boot_ms, base + boot_ms);
        }
        let mut connections: HashMap<String, ExecutorConnectionState> =
            [("general", 14 * GIB), ("publisher", 18 * GIB)]
                .into_iter()
                .map(|(id, raw)| (id.to_string(), ledger_member(id, &history, now, raw)))
                .collect();
        let generation = connections["general"].generation;
        let mut fleet = FleetRuntime::<()>::default();
        fleet.host_memory_history = history.clone();
        let mut dispatcher = crate::dispatcher::Dispatcher::default();
        let ledger = |d: &crate::dispatcher::Dispatcher, entry: &str, member: &str, bytes: u64| {
            d.shared_memory
                .can_charge(entry, member, generation, bytes, now)
        };

        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        let projection = history
            .lock()
            .unwrap()
            .projection("general", crate::host_memory::elapsed_ms())
            .unwrap();
        assert_eq!(projection.standing_bytes, None, "the hour is warming");
        assert!(
            dispatcher
                .shared_memory
                .charge("small", "general", generation, 4 * GIB, false, now)
                .unwrap()
                .is_some(),
            "the general member takes small fitting work while warming"
        );
        assert!(ledger(&dispatcher, "leg", "publisher", 106 * GIB));
        assert!(
            !ledger(&dispatcher, "leg", "publisher", 107 * GIB),
            "the sibling cannot spend the general member's charge"
        );

        let general = connections.get_mut("general").unwrap();
        let observation = Arc::make_mut(&mut general.health)
            .host
            .shared_memory
            .as_mut()
            .unwrap();
        let complete = observation.clone();
        observation.basis = cairn_common::executor_protocol::SHARED_MEMORY_CGROUP_BASIS.into();
        observation.cgroup = Some(cairn_common::executor_protocol::SharedMemoryCgroup {
            device: 1,
            inode: 1,
            path: cairn_common::executor_protocol::SharedMemoryCgroup::service_path(1000),
        });
        observation.used_bytes = 30 * GIB;
        observation.attributed_bytes = 25 * GIB;
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(ledger(&dispatcher, "leg", "publisher", 81 * GIB));
        assert!(!ledger(&dispatcher, "leg", "publisher", 82 * GIB));
        assert_eq!(dispatcher.shared_memory.obligations().count(), 1);

        let observation = Arc::make_mut(&mut connections.get_mut("general").unwrap().health)
            .host
            .shared_memory
            .as_mut()
            .unwrap();
        observation.attributed_bytes = 0;
        observation.complete = false;
        observation.transient =
            Some(cairn_common::executor_protocol::SharedMemoryTransient::AttributionBudgetExceeded);
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(!ledger(&dispatcher, "more", "general", 2 * GIB));
        assert_eq!(dispatcher.shared_memory.obligations().count(), 1);
        Arc::make_mut(&mut connections.get_mut("general").unwrap().health)
            .host
            .shared_memory = Some(complete);

        slot(20_000, crate::host_memory::elapsed_ms());
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        let projection = history
            .lock()
            .unwrap()
            .projection("general", crate::host_memory::elapsed_ms())
            .unwrap();
        assert_eq!(projection.coverage_ms, 0, "the gap restarted coverage");
        assert!(ledger(&dispatcher, "more", "general", 2 * GIB));
        assert!(ledger(&dispatcher, "leg", "publisher", 106 * GIB));
        assert!(!ledger(&dispatcher, "leg", "publisher", 107 * GIB));

        for id in ["general", "publisher"] {
            Arc::make_mut(&mut connections.get_mut(id).unwrap().health)
                .memory_record
                .standing_bytes = Some(GIB);
        }
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(ledger(&dispatcher, "leg", "publisher", 114 * GIB));
        assert!(!ledger(&dispatcher, "leg", "publisher", 115 * GIB));

        Arc::make_mut(&mut connections.get_mut("publisher").unwrap().health)
            .memory_record
            .standing_bytes = None;
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(!ledger(&dispatcher, "more", "general", 2 * GIB));
        assert!(!dispatcher
            .shared_memory
            .can_offer("chat", "general", generation, GIB, GIB, true, now));
        Arc::make_mut(&mut connections.get_mut("publisher").unwrap().health)
            .memory_record
            .standing_bytes = Some(GIB);

        let inventory = Arc::make_mut(&mut connections.get_mut("publisher").unwrap().health)
            .shared_memory_commitments
            .as_mut()
            .unwrap();
        inventory.sequence += 1;
        inventory.complete = false;
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(!ledger(&dispatcher, "more", "general", 2 * GIB));
        let inventory = Arc::make_mut(&mut connections.get_mut("publisher").unwrap().health)
            .shared_memory_commitments
            .as_mut()
            .unwrap();
        inventory.sequence += 1;
        inventory.complete = true;
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, now);
        assert!(ledger(&dispatcher, "more", "general", 2 * GIB));

        let later = now + 60_000;
        fleet.refresh_shared_host_budgets(&connections, &mut dispatcher, later);
        assert!(!dispatcher.shared_memory.can_charge(
            "more",
            "general",
            generation,
            2 * GIB,
            later
        ));
        assert_eq!(dispatcher.shared_memory.obligations().count(), 1);
    }
}
