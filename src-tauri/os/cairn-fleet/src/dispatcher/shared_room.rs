//! Serialized by the dispatcher's existing mutex. No sample or room frame
//! acknowledges a reservation: only a definitive obligation ending releases it.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AcquisitionIdentity {
    pub grant_id: String,
    pub entry_id: String,
    pub request_id: String,
    pub attempt_id: String,
}

impl AcquisitionIdentity {
    fn valid(&self) -> bool {
        [
            &self.grant_id,
            &self.entry_id,
            &self.request_id,
            &self.attempt_id,
        ]
        .iter()
        .all(|value| !value.is_empty() && value.len() <= 1024)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InventoryRow {
    pub acquisitions: Vec<AcquisitionIdentity>,
    pub key: String,
    pub entry_id: Option<String>,
    pub request_id: Option<String>,
    pub attempt_id: Option<String>,
    pub reservation_bytes: u64,
    pub actual_bytes: u64,
    pub headroom: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    Runner,
    Inventory { incarnation: String, key: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlementAck {
    pub boot_id: String,
    pub journal_id: String,
    pub through_sequence: u64,
}

pub struct SettlementPrefix<'a> {
    pub incarnation: &'a str,
    pub inventory_sequence: u64,
    pub boot_id: &'a str,
    pub journal_id: &'a str,
    pub through_sequence: u64,
    pub settled_keys: &'a [String],
    pub present_keys: &'a [String],
    pub settled_acquisitions: &'a [AcquisitionIdentity],
    pub present_acquisitions: &'a [AcquisitionIdentity],
}

#[derive(Debug)]
struct SettlementCursor {
    incarnation: String,
    generation: u64,
    inventory_sequence: u64,
    keys: BTreeSet<String>,
    present_keys: BTreeSet<String>,
    settled_acquisitions: BTreeSet<AcquisitionIdentity>,
    present_acquisitions: BTreeSet<AcquisitionIdentity>,
    journal_id: String,
    through_sequence: u64,
    ack: Option<SettlementAck>,
}

#[derive(Debug)]
struct InventoryCursor {
    incarnation: String,
    generation: u64,
    sequence: u64,
    rows: Vec<InventoryRow>,
    host_boot: Option<(String, String)>,
    account_uid: Option<u32>,
    adopted_keys: BTreeSet<String>,
    settled_keys: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Obligation {
    pub grant_id: Option<String>,
    pub id: u64,
    pub entry_id: String,
    pub executor_id: String,
    pub generation: u64,
    pub reservation_bytes: u64,
    pub actual_bytes: u64,
    pub attempt: Option<(String, String)>,
    pub headroom: bool,
    pub releasing: bool,
    pub origin: Origin,
    pub granted: bool,
}

/// The caller validates host identity, every member's freshness and complete
/// recovery of queue, resident and non-batch obligations before supplying this.
/// Ceiling is total minus max(historical standing, fresh ambient). The canonical
/// Need floor is checked at offer time, never added to the lifetime charge.
/// Unassociated occupancy (including the daemon) is additive, never an aggregate
/// credit against reservations. Associated occupancy belongs on each obligation.
#[derive(Debug, Clone)]
pub struct SharedBudget {
    pub ceiling_bytes: u64,
    pub unmatched_owned_bytes: u64,
    pub sampled_owned_floor_bytes: u64,
    pub valid_until_unix_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedRoomHold;

#[derive(Debug, Default)]
pub struct SharedRoomLedger {
    groups: BTreeMap<String, BTreeSet<String>>,
    budgets: BTreeMap<String, SharedBudget>,
    obligations: BTreeMap<u64, Obligation>,
    next_id: u64,
    recovered: BTreeSet<String>,
    inventories: BTreeMap<String, InventoryCursor>,
    host_boots: BTreeMap<String, (String, String, u64)>,
    settlements: BTreeMap<String, SettlementCursor>,
    accounts: BTreeMap<String, (String, u32)>,
    retired_incarnations: BTreeMap<String, BTreeSet<String>>,
}

impl SharedRoomLedger {
    /// Membership edits invalidate evidence, not debts. Removed/re-enrolled
    /// members keep their unresolved obligations; configuration cannot erase work.
    pub fn configure(
        &mut self,
        groups: BTreeMap<String, BTreeSet<String>>,
    ) -> Result<(), &'static str> {
        let mut members = BTreeSet::new();
        for group in groups.values() {
            if group.len() < 2 || group.iter().any(|id| !members.insert(id.clone())) {
                return Err("shared memory groups need disjoint member sets of at least two");
            }
        }
        if self.groups != groups {
            self.groups = groups;
            self.budgets.clear();
            self.recovered.clear();
            for cursor in self.settlements.values_mut() {
                cursor.ack = None;
            }
        }
        Ok(())
    }

    /// Caller proves authenticated host-level identity and the new connection's
    /// kernel boot. A daemon restart is not such proof. Fence old link generations
    /// before calling: no old-boot claim may still be granted after this event.
    pub fn confirm_host_boot(
        &mut self,
        executor: &str,
        host_hash: &str,
        boot_id: &str,
        generation: u64,
    ) -> Result<(), &'static str> {
        if !self.tracks_executor(executor) || host_hash.is_empty() || boot_id.is_empty() {
            return Err("invalid host boot identity");
        }
        if let Some((old_host, old_boot, old_generation)) = self.host_boots.get(executor) {
            if old_host != host_hash {
                return Err("host identity changed with unresolved accounting");
            }
            if generation < *old_generation {
                return Err("obsolete host boot generation");
            }
            if old_boot != boot_id {
                if generation <= *old_generation {
                    return Err("new boot requires a fenced new link");
                }
                self.obligations
                    .retain(|_, o| o.executor_id != executor || o.generation >= generation);
                self.inventories.remove(executor);
                self.settlements.remove(executor);
                self.retired_incarnations.remove(executor);
                self.accounts.remove(executor);
                if let Some(group) = self.group(executor).map(str::to_owned) {
                    self.recovered.remove(&group);
                    self.budgets.remove(&group);
                }
            }
        }
        self.host_boots.insert(
            executor.to_owned(),
            (host_hash.to_owned(), boot_id.to_owned(), generation),
        );
        Ok(())
    }

    pub fn confirm_account_identity(
        &mut self,
        executor: &str,
        generation: u64,
        account_uid: u32,
    ) -> Result<(), &'static str> {
        let (_, boot, link) = self
            .host_boots
            .get(executor)
            .ok_or("unconfirmed account host")?;
        if *link != generation {
            return Err("account identity generation mismatch");
        }
        if self
            .accounts
            .get(executor)
            .is_some_and(|(old_boot, old_uid)| old_boot == boot && *old_uid != account_uid)
        {
            return Err("same-boot executor account changed with unresolved accounting");
        }
        self.accounts
            .insert(executor.to_owned(), (boot.clone(), account_uid));
        Ok(())
    }

    /// Caller validates completeness, freshness, domain and actual-use samples.
    /// Same-incarnation absence ends inventory-origin rows. Across daemon
    /// incarnations, authority-backed adoption or durable verified settlement
    /// receipts must cover every old inventory key before opening recovery.
    #[allow(clippy::too_many_arguments)]
    pub fn reconcile_inventory(
        &mut self,
        executor: &str,
        generation: u64,
        incarnation: &str,
        sequence: u64,
        rows: &[InventoryRow],
        adopted_keys: &[String],
        settled_keys: &[String],
    ) -> Result<(), &'static str> {
        if self.group(executor).is_none()
            || incarnation.is_empty()
            || rows.len() > 4096
            || sequence == 0
        {
            return Err("invalid inventory membership, incarnation or size");
        }
        if self
            .retired_incarnations
            .get(executor)
            .is_some_and(|old| old.contains(incarnation))
        {
            return Err("retired daemon incarnation cannot reopen physical obligations");
        }
        if let Some(prefix) = self.settlements.get(executor) {
            if generation < prefix.generation
                || (generation == prefix.generation && incarnation != prefix.incarnation)
                || (incarnation == prefix.incarnation && sequence < prefix.inventory_sequence)
            {
                return Err("inventory predates accepted settlement prefix");
            }
        }
        let mut keys = BTreeSet::new();
        if rows.iter().any(|r| {
            r.key.is_empty()
                || r.key.len() > 1024
                || !keys.insert(r.key.as_str())
                || r.request_id.is_some() != r.attempt_id.is_some()
        }) {
            return Err("invalid or duplicate physical obligation identity");
        }
        if let Some(prefix) = self.settlements.get(executor) {
            if prefix.incarnation == incarnation
                && sequence == prefix.inventory_sequence
                && (keys.len() != prefix.present_keys.len()
                    || keys.iter().any(|key| !prefix.present_keys.contains(*key)))
            {
                return Err("inventory conflicts with accepted settlement prefix snapshot");
            }
        }
        if adopted_keys.len() > 4096 || settled_keys.len() > 4096 {
            return Err("reconciliation proof budget exceeded");
        }
        let adopted: BTreeSet<_> = adopted_keys.iter().cloned().collect();
        let settled: BTreeSet<_> = settled_keys.iter().cloned().collect();
        if adopted.len() != adopted_keys.len()
            || settled.len() != settled_keys.len()
            || adopted
                .iter()
                .chain(&settled)
                .any(|k| k.is_empty() || k.len() > 1024)
            || adopted.iter().any(|key| !keys.contains(key.as_str()))
            || settled.iter().any(|key| keys.contains(key.as_str()))
        {
            return Err("invalid, duplicate or contradictory reconciliation proof");
        }
        let account_uid = self.accounts.get(executor).map(|(_, uid)| *uid);
        let host_boot = self
            .host_boots
            .get(executor)
            .map(|(host, boot, _)| (host.clone(), boot.clone()));
        if let Some(old) = self.inventories.get(executor) {
            if generation < old.generation {
                return Err("obsolete inventory generation");
            }
            if old.incarnation != incarnation {
                if self
                    .retired_incarnations
                    .get(executor)
                    .is_some_and(|old| old.len() >= 4096)
                {
                    return Err("daemon epoch history budget exceeded");
                }
                if generation <= old.generation
                    || old.host_boot.is_none()
                    || old.host_boot != host_boot
                    || old.account_uid.is_none()
                    || old.account_uid != account_uid
                    || self
                        .host_boots
                        .get(executor)
                        .is_none_or(|(_, _, link)| *link != generation)
                {
                    return Err("incarnation transition lacks a fenced same-host boot proof");
                }
                if self.obligations.values().any(|o| o.executor_id == executor
                    && matches!(&o.origin, Origin::Inventory { incarnation: previous, key }
                        if previous != incarnation && !(adopted.contains(key) || settled.contains(key)))) {
                    return Err("incarnation changed with unresolved physical obligations");
                }
            } else {
                if sequence < old.sequence {
                    return Err("reordered inventory");
                }
                if sequence == old.sequence
                    && (rows.len() != old.rows.len()
                        || rows.iter().zip(&old.rows).any(|(a, b)| {
                            let mut a = a.clone();
                            a.actual_bytes = b.actual_bytes;
                            a != *b
                        })
                        || old.adopted_keys != adopted
                        || old.settled_keys != settled)
                {
                    return Err("conflicting inventory sequence");
                }
            }
        }
        if self.next_id.checked_add(rows.len() as u64).is_none() {
            return Err("obligation identity space exhausted");
        }
        let mut lineage = BTreeSet::new();
        let mut linked = BTreeMap::new();
        if rows
            .len()
            .saturating_add(rows.iter().map(|row| row.acquisitions.len()).sum::<usize>())
            > 4096
        {
            return Err("inventory lineage budget exceeded");
        }
        if rows.iter().any(|row| !row.acquisitions.is_empty())
            && (self
                .host_boots
                .get(executor)
                .is_none_or(|(_, _, link)| *link != generation)
                || !self.accounts.contains_key(executor))
        {
            return Err("unconfirmed acquisition inventory scope");
        }
        for row in rows {
            for acquisition in &row.acquisitions {
                if !acquisition.valid() || !lineage.insert(acquisition.clone()) {
                    return Err("invalid or multiply owned acquisition lineage");
                }
                if let Some(id) = self.acquisition_obligation(executor, generation, acquisition)? {
                    linked.insert(acquisition.clone(), id);
                }
            }
        }
        if let Some(prefix) = self.settlements.get(executor) {
            if prefix.incarnation == incarnation
                && sequence == prefix.inventory_sequence
                && lineage != prefix.present_acquisitions
            {
                return Err("inventory lineage conflicts with accepted prefix");
            }
        }
        let mut associated_ids = BTreeSet::new();
        for row in rows {
            // Durable producer lineage, not RPC response delivery, transfers a
            // logical acquisition into its single physical lifetime obligation.
            if !row.acquisitions.is_empty() {
                let existing = self
                    .obligations
                    .values()
                    .find(|o| {
                        o.executor_id == executor
                            && matches!(&o.origin,
                        Origin::Inventory { incarnation: inc, key }
                        if key == &row.key && (inc == incarnation || adopted.contains(key)))
                    })
                    .map(|o| o.id);
                let linked_ids: BTreeSet<_> = row
                    .acquisitions
                    .iter()
                    .filter_map(|a| linked.get(a).copied())
                    .collect();
                let reservation = linked_ids
                    .iter()
                    .chain(existing.iter())
                    .filter_map(|id| self.obligations.get(id))
                    .fold(row.reservation_bytes, |bytes, o| {
                        bytes.max(o.reservation_bytes)
                    });
                let id = if let Some(id) = existing {
                    id
                } else {
                    self.next_id += 1;
                    let id = self.next_id;
                    self.obligations.insert(
                        id,
                        Obligation {
                            grant_id: None,
                            id,
                            entry_id: row.key.clone(),
                            executor_id: executor.to_owned(),
                            generation,
                            reservation_bytes: reservation,
                            actual_bytes: row.actual_bytes,
                            attempt: None,
                            headroom: false,
                            releasing: false,
                            granted: true,
                            origin: Origin::Inventory {
                                incarnation: incarnation.to_owned(),
                                key: row.key.clone(),
                            },
                        },
                    );
                    id
                };
                for linked in linked_ids {
                    self.obligations.remove(&linked);
                }
                let physical = self.obligations.get_mut(&id).unwrap();
                physical.reservation_bytes = reservation;
                physical.actual_bytes = row.actual_bytes;
                physical.generation = generation;
                physical.origin = Origin::Inventory {
                    incarnation: incarnation.to_owned(),
                    key: row.key.clone(),
                };
                continue;
            }
            let existing = self
                .obligations
                .values()
                .find(|o| {
                    o.executor_id == executor
                        && matches!(&o.origin, Origin::Inventory { incarnation: inc, key }
                    if key == &row.key && (inc == incarnation || adopted.contains(key)))
                })
                .map(|o| o.id);
            let associated = {
                let mut matches = self.obligations.values().filter(|o| {
                    o.origin == Origin::Runner
                        && (if row.headroom {
                            o.headroom && !o.releasing
                        } else {
                            o.granted
                        })
                        && !associated_ids.contains(&o.id)
                        && o.executor_id == executor
                        && o.generation <= generation
                        && (if row.headroom {
                            row.entry_id.as_ref() == Some(&o.entry_id)
                        } else {
                            row.entry_id
                                .as_ref()
                                .is_none_or(|entry| entry == &o.entry_id)
                        })
                        && o.attempt.as_ref().is_some_and(|(request, attempt)| {
                            row.request_id.as_ref() == Some(request)
                                && row.attempt_id.as_ref() == Some(attempt)
                        })
                });
                let first = matches.next().map(|o| o.id);
                if matches.next().is_none() {
                    first
                } else {
                    None
                }
            };
            // Inventory can precede Claim on the runner's receive path. Once
            // exact grant evidence arrives, converge both views onto the runner
            // charge rather than preserving a duplicate physical obligation.
            let prior_reservation = existing
                .and_then(|id| self.obligations.get(&id))
                .map_or(0, |o| o.reservation_bytes);
            if let (Some(inventory), Some(runner)) = (existing, associated) {
                if inventory != runner {
                    self.obligations.remove(&inventory);
                }
            }
            let id = if let Some(id) = associated.or(existing) {
                id
            } else {
                self.next_id += 1;
                let id = self.next_id;
                self.obligations.insert(
                    id,
                    Obligation {
                        grant_id: None,
                        id,
                        entry_id: row.entry_id.clone().unwrap_or_else(|| row.key.clone()),
                        executor_id: executor.to_owned(),
                        generation,
                        reservation_bytes: row.reservation_bytes,
                        actual_bytes: row.actual_bytes,
                        attempt: row.request_id.clone().zip(row.attempt_id.clone()),
                        headroom: row.headroom,
                        releasing: false,
                        granted: !row.headroom,
                        origin: Origin::Inventory {
                            incarnation: incarnation.to_owned(),
                            key: row.key.clone(),
                        },
                    },
                );
                id
            };
            associated_ids.insert(id);
            let o = self.obligations.get_mut(&id).unwrap();
            o.reservation_bytes = o
                .reservation_bytes
                .max(row.reservation_bytes)
                .max(prior_reservation);
            o.actual_bytes = row.actual_bytes;
            if let Origin::Inventory {
                incarnation: previous,
                ..
            } = &mut o.origin
            {
                *previous = incarnation.to_owned();
                o.generation = generation;
                o.headroom = row.headroom;
                o.granted = !row.headroom;
            }
        }
        self.obligations.retain(|_, o| {
            o.executor_id != executor || !matches!(&o.origin,
                Origin::Inventory { incarnation: inc, key }
                    if !keys.contains(key.as_str()) && (inc == incarnation || settled.contains(key)))
        });
        if let Some(old) = self
            .inventories
            .get(executor)
            .filter(|old| old.incarnation != incarnation)
        {
            self.retired_incarnations
                .entry(executor.to_owned())
                .or_default()
                .insert(old.incarnation.clone());
        }
        self.inventories.insert(
            executor.to_owned(),
            InventoryCursor {
                incarnation: incarnation.to_owned(),
                generation,
                sequence,
                rows: rows.to_vec(),
                host_boot,
                account_uid,
                adopted_keys: adopted,
                settled_keys: settled,
            },
        );
        Ok(())
    }

    /// Accept a scoped, committed receipt prefix even while admission/history or
    /// the pool inventory is incomplete. Caller validates authenticated UID,
    /// host/boot, freshness, and that Some(journal_id) attests a durable prefix.
    pub fn accept_settlement_prefix(
        &mut self,
        executor: &str,
        generation: u64,
        prefix: &SettlementPrefix<'_>,
    ) -> Result<(), &'static str> {
        if !self.tracks_executor(executor)
            || prefix.incarnation.is_empty()
            || prefix.inventory_sequence == 0
            || prefix.journal_id.is_empty()
            || prefix.settled_keys.len() > 4096
            || prefix.present_keys.len() > 4096
            || prefix.through_sequence < prefix.settled_keys.len() as u64
        {
            return Err("invalid settlement prefix");
        }
        let host = self
            .host_boots
            .get(executor)
            .ok_or("unconfirmed settlement host")?;
        if host.1 != prefix.boot_id
            || host.2 != generation
            || self
                .accounts
                .get(executor)
                .is_none_or(|(boot, _)| boot != &host.1)
        {
            return Err("settlement prefix host boot or generation mismatch");
        }
        let keys: BTreeSet<_> = prefix.settled_keys.iter().cloned().collect();
        let present: BTreeSet<_> = prefix.present_keys.iter().cloned().collect();
        if keys.len() != prefix.settled_keys.len()
            || present.len() != prefix.present_keys.len()
            || keys
                .iter()
                .chain(&present)
                .any(|k| k.is_empty() || k.len() > 1024)
            || keys.iter().any(|key| present.contains(key))
        {
            return Err("invalid or contradictory settlement prefix keys");
        }
        if self
            .retired_incarnations
            .get(executor)
            .is_some_and(|old| old.contains(prefix.incarnation))
        {
            return Err("retired daemon settlement prefix");
        }
        let settled_acquisitions: BTreeSet<_> =
            prefix.settled_acquisitions.iter().cloned().collect();
        let present_acquisitions: BTreeSet<_> =
            prefix.present_acquisitions.iter().cloned().collect();
        if prefix
            .settled_keys
            .len()
            .saturating_add(prefix.settled_acquisitions.len())
            > 4096
            || prefix
                .present_keys
                .len()
                .saturating_add(prefix.present_acquisitions.len())
                > 4096
            || prefix.through_sequence
                < (prefix.settled_keys.len() + prefix.settled_acquisitions.len()) as u64
            || settled_acquisitions.len() != prefix.settled_acquisitions.len()
            || present_acquisitions.len() != prefix.present_acquisitions.len()
            || settled_acquisitions
                .iter()
                .chain(&present_acquisitions)
                .any(|a| !a.valid())
            || settled_acquisitions
                .iter()
                .any(|a| present_acquisitions.contains(a))
        {
            return Err("invalid or contradictory acquisition prefix");
        }
        let mut settled_ids = BTreeSet::new();
        for acquisition in &settled_acquisitions {
            if let Some(id) = self.acquisition_obligation(executor, generation, acquisition)? {
                settled_ids.insert(id);
            }
        }
        // Do not acknowledge ambiguous live lineage: the prefix is one atomic
        // proof boundary for physical and acquisition identities together.
        for acquisition in &present_acquisitions {
            self.acquisition_obligation(executor, generation, acquisition)?;
        }
        let mut retiring = BTreeSet::new();
        if let Some(old) = self.inventories.get(executor) {
            if generation < old.generation
                || (generation == old.generation && old.incarnation != prefix.incarnation)
                || (old.incarnation == prefix.incarnation
                    && prefix.inventory_sequence < old.sequence)
                || old.host_boot.as_ref() != Some(&(host.0.clone(), host.1.clone()))
            {
                return Err("settlement prefix predates accepted inventory epoch");
            }
            if old.incarnation == prefix.incarnation && old.sequence == prefix.inventory_sequence {
                let old_keys: BTreeSet<_> = old.rows.iter().map(|r| r.key.clone()).collect();
                let old_acquisitions: BTreeSet<_> = old
                    .rows
                    .iter()
                    .flat_map(|r| r.acquisitions.iter().cloned())
                    .collect();
                if old_keys != present || old_acquisitions != present_acquisitions {
                    return Err("settlement prefix conflicts with accepted inventory snapshot");
                }
            }
            if old.incarnation != prefix.incarnation {
                retiring.insert(old.incarnation.clone());
            }
        }
        if let Some(old) = self.settlements.get(executor) {
            if generation < old.generation
                || (generation == old.generation && old.incarnation != prefix.incarnation)
                || (old.incarnation == prefix.incarnation
                    && (prefix.inventory_sequence < old.inventory_sequence
                        || prefix.journal_id != old.journal_id
                        || prefix.through_sequence < old.through_sequence
                        || (prefix.inventory_sequence == old.inventory_sequence
                            && (keys != old.keys
                                || present != old.present_keys
                                || settled_acquisitions != old.settled_acquisitions
                                || present_acquisitions != old.present_acquisitions
                                || prefix.through_sequence != old.through_sequence))))
            {
                return Err("obsolete or conflicting settlement prefix");
            }
            if old.incarnation != prefix.incarnation {
                retiring.insert(old.incarnation.clone());
            }
        }
        let retired = self.retired_incarnations.get(executor);
        if retired.map_or(0, BTreeSet::len)
            + retiring
                .iter()
                .filter(|inc| retired.is_none_or(|old| !old.contains(*inc)))
                .count()
            > 4096
        {
            return Err("daemon epoch history budget exceeded");
        }
        // Physical receipts end physical debt; typed terminal acquisition
        // receipts independently end only their uniquely proven logical grant.
        self.obligations.retain(|id, o| {
            !settled_ids.contains(id)
                && (o.executor_id != executor
                    || !matches!(&o.origin, Origin::Inventory { key, .. } if keys.contains(key)))
        });
        self.retired_incarnations
            .entry(executor.to_owned())
            .or_default()
            .extend(retiring);
        self.settlements.insert(
            executor.to_owned(),
            SettlementCursor {
                incarnation: prefix.incarnation.to_owned(),
                generation,
                inventory_sequence: prefix.inventory_sequence,
                keys,
                present_keys: present,
                settled_acquisitions,
                present_acquisitions,
                journal_id: prefix.journal_id.to_owned(),
                through_sequence: prefix.through_sequence,
                ack: Some(SettlementAck {
                    boot_id: prefix.boot_id.to_owned(),
                    journal_id: prefix.journal_id.to_owned(),
                    through_sequence: prefix.through_sequence,
                }),
            },
        );
        Ok(())
    }

    fn acquisition_obligation(
        &self,
        executor: &str,
        generation: u64,
        acquisition: &AcquisitionIdentity,
    ) -> Result<Option<u64>, &'static str> {
        let mut matches = self.obligations.values().filter(|o| {
            o.origin == Origin::Runner
                && o.executor_id == executor
                && o.generation <= generation
                && o.entry_id == acquisition.entry_id
                && o.grant_id.as_ref() == Some(&acquisition.grant_id)
                && o.attempt.as_ref().is_some_and(|(request, attempt)| {
                    request == &acquisition.request_id && attempt == &acquisition.attempt_id
                })
        });
        let first = matches.next().map(|o| o.id);
        if matches.next().is_some() {
            Err("ambiguous acquisition grant lineage")
        } else {
            Ok(first)
        }
    }

    pub fn accepted_settlement_ack(
        &self,
        executor: &str,
        generation: u64,
    ) -> Option<SettlementAck> {
        let host = self.host_boots.get(executor)?;
        let cursor = self.settlements.get(executor)?;
        (host.2 == generation && cursor.generation == generation)
            .then(|| cursor.ack.clone().filter(|ack| ack.boot_id == host.1))
            .flatten()
    }

    pub fn tracks_executor(&self, executor: &str) -> bool {
        self.tracking_required(executor)
            || self.settlements.contains_key(executor)
            || self.host_boots.contains_key(executor)
    }

    pub fn tracking_required(&self, executor: &str) -> bool {
        self.group(executor).is_some()
            || self.obligations.values().any(|o| o.executor_id == executor)
    }

    pub fn mark_granted(&mut self, entry: &str, executor: &str, generation: u64) {
        if let Some(id) = self.matching(entry, executor, generation) {
            if let Some(o) = self.obligations.get_mut(&id) {
                o.granted = true;
                o.headroom = false;
            }
        }
    }

    /// Called only after complete causal reconstruction of pre-runner work.
    pub fn recover(&mut self, group: &str) {
        if self.groups.contains_key(group) {
            self.recovered.insert(group.to_owned());
        }
    }

    pub fn matching(&self, entry: &str, executor: &str, generation: u64) -> Option<u64> {
        let mut matches = self.obligations.values().filter(|o| {
            o.origin == Origin::Runner
                && o.entry_id == entry
                && o.executor_id == executor
                && o.generation == generation
        });
        let id = matches.next()?.id;
        matches.next().is_none().then_some(id)
    }

    pub fn release_headroom(&mut self, entry: &str, executor: &str, generation: u64) {
        if let Some(id) = self.matching(entry, executor, generation) {
            if let Some(o) = self.obligations.get_mut(&id).filter(|o| o.headroom) {
                o.releasing = true;
            }
        }
    }

    pub fn headroom_released(&mut self, entry: &str, executor: &str, generation: u64) {
        if let Some(id) = self.matching(entry, executor, generation) {
            if self
                .obligations
                .get(&id)
                .is_some_and(|o| o.headroom && o.releasing)
            {
                self.resolve(id);
            }
        }
    }

    pub fn set_headroom(&mut self, id: u64, headroom: bool) {
        if let Some(obligation) = self.obligations.get_mut(&id) {
            obligation.headroom = headroom;
        }
    }

    pub fn refresh(&mut self, group: &str, budget: SharedBudget) {
        if self.groups.contains_key(group) {
            self.budgets.insert(group.to_owned(), budget);
        }
    }

    pub fn invalidate(&mut self, group: &str) {
        self.budgets.remove(group);
    }

    pub fn obligations(&self) -> impl Iterator<Item = &Obligation> {
        self.obligations.values()
    }

    /// Definitive matching completion, refusal-before-grant or acknowledged exit
    /// only. A timeout, cancel request, disconnect or newer sample is not proof.
    /// The unique grant sender proves no grant was queued for this exact ID.
    /// A retained designated hold remains owed until release acknowledgment.
    pub fn abandon_ungranted(&mut self, id: u64) -> bool {
        if self
            .obligations
            .get(&id)
            .is_some_and(|o| o.origin == Origin::Runner && !o.headroom)
        {
            self.resolve(id)
        } else {
            false
        }
    }

    pub fn resolve(&mut self, id: u64) -> bool {
        self.obligations.remove(&id).is_some()
    }

    /// Bound once before an offer can reach a producer. A reused designated
    /// hold preserves its identity; a later retry obligation gets a new token.
    pub fn bind_grant_id(&mut self, id: u64, grant_id: String) {
        if let Some(o) = self.obligations.get_mut(&id) {
            o.grant_id.get_or_insert(grant_id);
        }
    }

    pub fn bind_attempt(&mut self, id: u64, key: (String, String)) {
        if let Some(obligation) = self.obligations.get_mut(&id) {
            obligation.attempt = Some(key);
        }
    }

    #[cfg(test)]
    pub fn observe_actual(&mut self, id: u64, actual_bytes: u64) -> bool {
        let Some(obligation) = self.obligations.get_mut(&id) else {
            return false;
        };
        obligation.actual_bytes = actual_bytes;
        true
    }

    fn group(&self, executor: &str) -> Option<&str> {
        self.groups
            .iter()
            .find_map(|(id, members)| members.contains(executor).then_some(id.as_str()))
    }

    fn hold(&self, entry: &str, executor: &str, generation: u64) -> Option<&Obligation> {
        self.obligations.values().find(|o| {
            o.origin == Origin::Runner
                && o.headroom
                && !o.releasing
                && o.entry_id == entry
                && o.executor_id == executor
                && o.generation == generation
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn can_charge(
        &self,
        entry: &str,
        executor: &str,
        generation: u64,
        bytes: u64,
        now: u64,
    ) -> bool {
        self.can_offer(entry, executor, generation, bytes, bytes, false, now)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn can_offer(
        &self,
        entry: &str,
        executor: &str,
        generation: u64,
        bytes: u64,
        required_memory_bytes: u64,
        exempt: bool,
        now: u64,
    ) -> bool {
        let Some(group) = self.group(executor) else {
            return true;
        };
        if !self.recovered.contains(group) {
            return false;
        }
        let Some(budget) = self
            .budgets
            .get(group)
            .filter(|b| now < b.valid_until_unix_ms)
        else {
            return false;
        };
        if exempt {
            return self.next_id < u64::MAX;
        }
        let used = self.charged_bytes(group, budget);
        let Some(used) = used else { return false };
        let held = self
            .hold(entry, executor, generation)
            .map_or(0, |o| o.reservation_bytes.max(o.actual_bytes));
        let required = held.max(bytes).max(required_memory_bytes);
        used.saturating_sub(held)
            .checked_add(required)
            .is_some_and(|total| total <= budget.ceiling_bytes)
            && self.next_id < u64::MAX
    }

    fn charged_bytes(&self, group: &str, budget: &SharedBudget) -> Option<u64> {
        let members = &self.groups[group];
        let (actual, reserved_above_actual) = self
            .obligations
            .values()
            .filter(|o| members.contains(&o.executor_id))
            .try_fold(
                (budget.unmatched_owned_bytes, 0_u64),
                |(actual, reserved), o| {
                    Some((
                        actual.checked_add(o.actual_bytes)?,
                        reserved.checked_add(o.reservation_bytes.saturating_sub(o.actual_bytes))?,
                    ))
                },
            )?;
        actual
            .max(budget.sampled_owned_floor_bytes)
            .checked_add(reserved_above_actual)
    }

    pub fn hold_detail(&self, executor: &str, now: u64) -> String {
        let Some(group) = self.group(executor) else {
            return "unshared executor".into();
        };
        if !self.recovered.contains(group) {
            return format!("shared-host group {group}: obligation accounting is unrecovered");
        }
        let Some(budget) = self
            .budgets
            .get(group)
            .filter(|b| now < b.valid_until_unix_ms)
        else {
            return format!("shared-host group {group}: accounting is stale or incomplete");
        };
        let charged = self.charged_bytes(group, budget);
        format!(
            "shared-host group {group}: commitment ceiling {} bytes, charged {} bytes; candidate reservation or canonical memory floor does not fit",
            budget.ceiling_bytes,
            charged.map_or_else(|| "overflow".into(), |n| n.to_string())
        )
    }

    /// Returns None for an ungrouped executor, Err when the group must hold.
    /// Called before emitting any assignment while the dispatcher mutex is held.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn charge(
        &mut self,
        entry: &str,
        executor: &str,
        generation: u64,
        bytes: u64,
        headroom: bool,
        now: u64,
    ) -> Result<Option<u64>, SharedRoomHold> {
        self.charge_offer(
            entry, executor, generation, bytes, bytes, false, headroom, now,
        )
    }

    pub fn shares_group(&self, first: &str, second: &str) -> bool {
        self.group(first)
            .is_some_and(|group| self.group(second) == Some(group))
    }

    pub fn resolve_inference_gang(&mut self, entry: &str) {
        self.obligations
            .retain(|_, obligation| obligation.entry_id != entry);
    }

    pub fn charge_inference_gang(
        &mut self,
        entry: &str,
        ranks: &[(String, u64, u64)],
        now: u64,
    ) -> Result<Vec<u64>, SharedRoomHold> {
        let mut groups = BTreeSet::new();
        for (executor, generation, bytes) in ranks {
            let group = self.group(executor).ok_or(SharedRoomHold)?;
            if *bytes == 0
                || !groups.insert(group.to_owned())
                || !self.can_offer(entry, executor, *generation, *bytes, *bytes, false, now)
            {
                return Err(SharedRoomHold);
            }
        }
        if ranks.is_empty() || u64::MAX.saturating_sub(self.next_id) < ranks.len() as u64 {
            return Err(SharedRoomHold);
        }
        let mut charged = Vec::with_capacity(ranks.len());
        for (executor, generation, bytes) in ranks {
            match self.charge_offer(
                entry,
                executor,
                *generation,
                *bytes,
                *bytes,
                false,
                false,
                now,
            ) {
                Ok(Some(id)) => charged.push(id),
                _ => {
                    for id in charged {
                        self.resolve(id);
                    }
                    return Err(SharedRoomHold);
                }
            }
        }
        Ok(charged)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn charge_offer(
        &mut self,
        entry: &str,
        executor: &str,
        generation: u64,
        bytes: u64,
        required_memory_bytes: u64,
        exempt: bool,
        headroom: bool,
        now: u64,
    ) -> Result<Option<u64>, SharedRoomHold> {
        if self.group(executor).is_none() {
            return Ok(None);
        }
        if !self.can_offer(
            entry,
            executor,
            generation,
            bytes,
            required_memory_bytes,
            exempt,
            now,
        ) {
            return Err(SharedRoomHold);
        }
        if let Some(id) = self.hold(entry, executor, generation).map(|o| o.id) {
            let obligation = self.obligations.get_mut(&id).unwrap();
            obligation.reservation_bytes = obligation.reservation_bytes.max(bytes);
            obligation.headroom = headroom;
            return Ok(Some(id));
        }
        self.next_id += 1;
        let id = self.next_id;
        self.obligations.insert(
            id,
            Obligation {
                grant_id: None,
                id,
                entry_id: entry.to_owned(),
                executor_id: executor.to_owned(),
                generation,
                reservation_bytes: bytes,
                actual_bytes: 0,
                attempt: None,
                headroom,
                releasing: false,
                origin: Origin::Runner,
                granted: false,
            },
        );
        Ok(Some(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger() -> SharedRoomLedger {
        let mut ledger = SharedRoomLedger::default();
        ledger
            .configure(BTreeMap::from([(
                "host".into(),
                BTreeSet::from(["a".into(), "b".into()]),
            )]))
            .unwrap();
        ledger.recover("host");
        ledger.refresh(
            "host",
            SharedBudget {
                ceiling_bytes: 100,
                unmatched_owned_bytes: 10,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: 1000,
            },
        );
        ledger
    }

    #[test]
    fn inference_start_and_dev_admission_spend_the_same_host_room() {
        let mut ledger = ledger();
        let charged = ledger
            .charge_inference_gang("inference-start", &[("b".into(), 1, 60)], 0)
            .unwrap();
        assert!(!ledger.can_charge("dev-batch", "a", 1, 31, 0));
        assert!(ledger.can_charge("dev-batch", "a", 1, 30, 0));
        assert!(ledger
            .charge_inference_gang("second-start", &[("a".into(), 1, 1), ("b".into(), 1, 1)], 0,)
            .is_err());
        assert_eq!(ledger.obligations().count(), 1);
        assert!(ledger.resolve(charged[0]));
        assert!(ledger.can_charge("dev-batch", "a", 1, 90, 0));
    }

    #[test]
    fn settling_an_obligation_does_not_release_the_sampled_service_floor() {
        let mut ledger = ledger();
        let claim = ledger.charge("one", "a", 1, 35, false, 0).unwrap().unwrap();
        assert!(ledger.observe_actual(claim, 20));
        ledger.refresh(
            "host",
            SharedBudget {
                ceiling_bytes: 100,
                unmatched_owned_bytes: 10,
                sampled_owned_floor_bytes: 60,
                valid_until_unix_ms: 1000,
            },
        );
        assert!(ledger.can_charge("two", "b", 1, 25, 0));
        assert!(!ledger.can_charge("two", "b", 1, 26, 0));
        assert!(ledger.resolve(claim));
        assert!(ledger.can_charge("two", "b", 1, 40, 0));
        assert!(!ledger.can_charge("two", "b", 1, 41, 0));
    }

    #[test]
    fn simultaneous_siblings_and_delayed_ack_cannot_spend_same_room() {
        for (a, b) in [("a", "b"), ("b", "a")] {
            let mut l = ledger();
            let first = l.charge("one", a, 1, 60, false, 0).unwrap().unwrap();
            assert!(l.charge("two", b, 1, 40, false, 0).is_err());
            // Newer host/room evidence never absorbs a full-lifetime debt.
            l.refresh(
                "host",
                SharedBudget {
                    ceiling_bytes: 100,
                    unmatched_owned_bytes: 0,
                    sampled_owned_floor_bytes: 0,
                    valid_until_unix_ms: 2000,
                },
            );
            assert!(l.charge("two", b, 1, 41, false, 0).is_err());
            assert!(l.resolve(first)); // definitive refusal before grant
            assert!(!l.resolve(first)); // duplicate/late release
            assert!(l.charge("two", b, 1, 90, false, 0).is_ok());
        }
    }

    #[test]
    fn hold_claim_cancel_retry_and_overrun_are_per_obligation() {
        let mut l = ledger();
        let held = l.charge("one", "a", 1, 30, true, 0).unwrap();
        assert_eq!(l.charge("one", "a", 1, 30, false, 0).unwrap(), held);
        let held = held.unwrap();
        // Claim and uncertain cancellation retain the charge. A physical retry
        // is a separate obligation even with the same queue identity.
        let retry = l.charge("one", "a", 1, 30, false, 0).unwrap().unwrap();
        assert_ne!(held, retry);
        assert!(l.observe_actual(held, 50));
        assert!(!l.can_charge("pending", "b", 1, 11, 0));
        assert!(l.observe_actual(held, 0)); // reservation never shrinks
        assert!(l.can_charge("pending", "b", 1, 30, 0));
        assert!(l.resolve(held)); // acknowledged exit
        assert!(l.obligations().any(|o| o.id == retry));
    }

    #[test]
    fn stale_unknown_and_recovery_hold_but_unrelated_hosts_are_unchanged() {
        let mut l = ledger();
        let id = l.charge("one", "a", 1, 30, false, 0).unwrap().unwrap();
        assert!(!l.can_charge("two", "b", 1, 1, 1000));
        l.invalidate("host");
        assert!(!l.can_charge("two", "b", 2, 1, 0));
        assert_eq!(
            l.charge("other", "unrelated", 1, u64::MAX, false, 0),
            Ok(None)
        );
        assert!(l.obligations().any(|o| o.id == id));
        // Disconnect/reconfigure/reconnect cannot remove an unresolved debt.
        l.configure(BTreeMap::new()).unwrap();
        l.configure(BTreeMap::from([(
            "host".into(),
            BTreeSet::from(["a".into(), "b".into()]),
        )]))
        .unwrap();
        assert!(!l.can_charge("two", "b", 2, 1, 0));
        l.recover("host");
        l.refresh(
            "host",
            SharedBudget {
                ceiling_bytes: 100,
                unmatched_owned_bytes: 10,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: 1000,
            },
        );
        assert!(!l.can_charge("two", "b", 2, 61, 0));
    }

    #[test]
    fn headroom_release_ack_cannot_release_promoted_or_retried_offer() {
        let mut l = ledger();
        let hold = l.charge("one", "a", 1, 30, true, 0).unwrap().unwrap();
        l.charge("one", "a", 1, 30, false, 0).unwrap();
        l.headroom_released("one", "a", 1);
        assert!(l.obligations().any(|o| o.id == hold));
        l.set_headroom(hold, true);
        l.release_headroom("one", "a", 1);
        let next = l.charge("one", "a", 1, 30, true, 0).unwrap().unwrap();
        assert_ne!(next, hold);
        l.headroom_released("one", "a", 1); // ambiguous old ack
        assert_eq!(l.obligations().count(), 2);
        assert_eq!(l.matching("one", "a", 1), None);
        assert_eq!(l.matching("one", "a", 2), None);
    }

    #[test]
    fn recovery_requires_explicit_complete_reconstruction() {
        let mut l = ledger();
        l.configure(BTreeMap::new()).unwrap();
        l.configure(BTreeMap::from([(
            "host".into(),
            BTreeSet::from(["a".into(), "b".into()]),
        )]))
        .unwrap();
        l.refresh(
            "host",
            SharedBudget {
                ceiling_bytes: 100,
                unmatched_owned_bytes: 10,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: 1000,
            },
        );
        assert!(!l.can_charge("new", "b", 1, 1, 0));
        l.reconcile_inventory("a", 1, "daemon", 1, &[row("resident", 60, 20)], &[], &[])
            .unwrap();
        let restored = l.obligations().next().unwrap().id;
        l.reconcile_inventory("a", 1, "daemon", 2, &[row("resident", 10, 0)], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().next().unwrap().id, restored);
        l.recover("host");
        assert!(l.can_charge("new", "b", 1, 30, 0));
        assert!(!l.can_charge("new", "b", 1, 31, 0));
    }

    fn row(key: &str, reservation_bytes: u64, actual_bytes: u64) -> InventoryRow {
        InventoryRow {
            acquisitions: vec![],
            key: key.into(),
            entry_id: None,
            request_id: None,
            attempt_id: None,
            reservation_bytes,
            actual_bytes,
            headroom: false,
        }
    }

    #[test]
    fn complete_inventory_recovery_preserves_reservations_and_only_releases_its_own_debts() {
        let mut l = ledger();
        let offer = l.charge("pending", "a", 1, 30, false, 0).unwrap().unwrap();
        l.reconcile_inventory("a", 1, "daemon", 1, &[row("resident", 20, 50)], &[], &[])
            .unwrap();
        assert!(!l.can_charge("new", "b", 1, 11, 0));
        l.reconcile_inventory("a", 1, "daemon", 2, &[row("resident", 5, 0)], &[], &[])
            .unwrap();
        assert_eq!(
            l.obligations()
                .find(|o| o.origin != Origin::Runner)
                .unwrap()
                .reservation_bytes,
            20
        );
        l.reconcile_inventory("a", 2, "daemon", 3, &[], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().map(|o| o.id).collect::<Vec<_>>(), [offer]);
        assert!(l
            .reconcile_inventory("a", 2, "daemon", 2, &[], &[], &[])
            .is_err());
        assert!(l
            .reconcile_inventory("a", 2, "new-daemon", 1, &[], &[], &[])
            .is_err());
        assert!(l.obligations().any(|o| o.id == offer));
    }

    #[test]
    fn inventory_requires_granted_exact_identity_and_never_releases_runner_origin() {
        let mut l = ledger();
        let offer = l.charge("entry", "a", 1, 30, false, 0).unwrap().unwrap();
        l.bind_attempt(offer, ("request".into(), "attempt".into()));
        let mut running = row("physical", 30, 50);
        running.entry_id = Some("entry".into());
        running.request_id = Some("request".into());
        running.attempt_id = Some("attempt".into());
        // Before runner grant, matching metadata is insufficient.
        l.reconcile_inventory("a", 1, "daemon", 1, &[running.clone()], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 2);
        l.reconcile_inventory("a", 1, "daemon", 2, &[], &[], &[])
            .unwrap();
        l.mark_granted("entry", "a", 1);
        l.reconcile_inventory("a", 1, "daemon", 3, &[running.clone()], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 1);
        assert_eq!(l.obligations().next().unwrap().actual_bytes, 50);
        running.actual_bytes = 60; // fresh usage joined onto the same inventory
        l.reconcile_inventory("a", 1, "daemon", 3, &[running.clone()], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().next().unwrap().actual_bytes, 60);
        running.reservation_bytes = 31;
        assert!(l
            .reconcile_inventory("a", 1, "daemon", 3, &[running], &[], &[])
            .is_err());
        l.reconcile_inventory("a", 1, "daemon", 4, &[], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().next().unwrap().id, offer);
    }

    #[test]
    fn inventory_before_claim_converges_without_losing_reservation_high_water() {
        let mut l = ledger();
        let offer = l.charge("entry", "a", 1, 30, false, 0).unwrap().unwrap();
        l.bind_attempt(offer, ("request".into(), "attempt".into()));
        let mut running = row("physical", 80, 50);
        running.entry_id = Some("entry".into());
        running.request_id = Some("request".into());
        running.attempt_id = Some("attempt".into());
        l.reconcile_inventory("a", 1, "daemon", 1, &[running.clone()], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 2);
        l.mark_granted("entry", "a", 1);
        // Running command rows leave the claim ticket behind, but retain the
        // stable physical request/attempt identity after entry_id disappears.
        running.entry_id = None;
        running.reservation_bytes = 20;
        l.reconcile_inventory("a", 1, "daemon", 2, &[running], &[], &[])
            .unwrap();
        let canonical = l.obligations().next().unwrap();
        assert_eq!(l.obligations().count(), 1);
        assert_eq!(canonical.id, offer);
        assert_eq!(canonical.reservation_bytes, 80);
        l.reconcile_inventory("a", 1, "daemon", 3, &[], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().next().unwrap().id, offer);
    }

    #[test]
    fn designated_runner_hold_and_matching_inventory_are_one_charge() {
        let mut l = ledger();
        let hold = l.charge("entry", "a", 1, 30, true, 0).unwrap().unwrap();
        l.bind_attempt(hold, ("request".into(), "attempt".into()));
        let mut held = row("physical", 30, 0);
        held.entry_id = Some("entry".into());
        held.request_id = Some("request".into());
        held.attempt_id = Some("attempt".into());
        held.headroom = true;
        l.reconcile_inventory("a", 1, "daemon", 1, &[held], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 1);
        assert_eq!(l.charge("entry", "a", 1, 30, false, 0), Ok(Some(hold)));
    }

    #[test]
    fn inventory_headroom_cannot_be_promoted_then_released_as_a_sample_credit() {
        let mut l = ledger();
        let mut held = row("headroom", 30, 0);
        held.headroom = true;
        held.entry_id = Some("entry".into());
        l.reconcile_inventory("a", 1, "daemon", 1, &[held.clone()], &[], &[])
            .unwrap();
        let offer = l.charge("entry", "a", 1, 30, false, 0).unwrap().unwrap();
        assert_eq!(l.obligations().count(), 2);
        l.reconcile_inventory("a", 1, "daemon", 2, &[], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().next().unwrap().id, offer);
        assert!(l
            .reconcile_inventory("a", 1, "daemon", 3, &[held.clone(), held], &[], &[])
            .is_err());
    }

    #[test]
    fn offer_floor_is_a_maximum_not_extra_reserve_or_lifetime_charge() {
        let mut l = ledger(); // 100 ceiling minus 10 unmatched
        assert!(l.can_offer("large", "a", 1, 90, 90, false, 0));
        assert!(!l.can_offer("small", "a", 1, 1, 91, false, 0));
        let hold = l.charge("held", "a", 1, 40, true, 0).unwrap().unwrap();
        assert!(l.can_offer("held", "a", 1, 40, 90, false, 0));
        assert_eq!(
            l.charge_offer("held", "a", 1, 40, 90, false, false, 0),
            Ok(Some(hold))
        );
        assert_eq!(l.obligations().next().unwrap().reservation_bytes, 40);
        assert!(l.can_offer("other", "b", 1, 50, 50, false, 0));
        assert!(l.can_offer("interactive", "b", 1, 1000, 1000, true, 0));
        l.charge_offer("interactive", "b", 1, 1000, 1000, true, false, 0)
            .unwrap();
        assert!(!l.can_offer("other", "b", 1, 1, 1, false, 0));
        l.invalidate("host");
        assert!(!l.can_offer("unknown", "b", 1, 0, 0, true, 0));
    }

    #[test]
    fn kernel_reboot_fences_old_debts_but_daemon_or_host_change_does_not() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot-one", 1).unwrap();
        let offered = l.charge("entry", "a", 1, 30, false, 0).unwrap().unwrap();
        l.reconcile_inventory(
            "a",
            1,
            "daemon-one",
            1,
            &[row("resident", 20, 10)],
            &[],
            &[],
        )
        .unwrap();
        assert!(l
            .reconcile_inventory("a", 2, "daemon-two", 1, &[], &[], &[])
            .is_err());
        assert!(l
            .confirm_host_boot("a", "other-host", "boot-two", 2)
            .is_err());
        assert!(l.confirm_host_boot("a", "host", "boot-two", 1).is_err());
        assert_eq!(l.obligations().count(), 2);
        l.confirm_host_boot("a", "host", "boot-two", 2).unwrap();
        assert!(!l.obligations().any(|o| o.id == offered));
        assert!(!l.can_charge("new", "b", 1, 1, 0)); // rebuild group evidence
        l.reconcile_inventory("a", 2, "daemon-two", 1, &[], &[], &[])
            .unwrap();
        l.recover("host");
        l.refresh(
            "host",
            SharedBudget {
                ceiling_bytes: 100,
                unmatched_owned_bytes: 10,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: 1000,
            },
        );
        assert!(l.can_charge("new", "b", 1, 90, 0));
    }

    #[test]
    fn restart_adopts_residency_and_settles_exact_old_resident_without_erasing_runner_debt() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        let offered = l.charge("runner", "a", 1, 10, false, 0).unwrap().unwrap();
        l.reconcile_inventory(
            "a",
            1,
            "old",
            1,
            &[row("resident", 20, 20), row("residency", 60, 0)],
            &[],
            &[],
        )
        .unwrap();
        let old_residency = l
            .obligations()
            .find(|o| {
                matches!(&o.origin,
            Origin::Inventory { key, .. } if key == "residency")
            })
            .unwrap()
            .id;
        l.confirm_host_boot("a", "host", "boot", 2).unwrap();
        let adopted = vec!["residency".into()];
        let settled = vec!["resident".into(), "runner".into()];
        l.reconcile_inventory(
            "a",
            2,
            "new",
            1,
            &[row("residency", 5, 0)],
            &adopted,
            &settled,
        )
        .unwrap();
        assert_eq!(l.obligations().count(), 2);
        let residency = l.obligations().find(|o| o.id == old_residency).unwrap();
        assert_eq!(residency.reservation_bytes, 60);
        assert_eq!(residency.generation, 2);
        assert!(
            matches!(&residency.origin, Origin::Inventory { incarnation, .. } if incarnation == "new")
        );
        assert!(l.obligations().any(|o| o.id == offered));
        l.reconcile_inventory(
            "a",
            2,
            "new",
            1,
            &[row("residency", 5, 0)],
            &adopted,
            &settled,
        )
        .unwrap();
        assert_eq!(l.obligations().count(), 2); // receipt replay is idempotent
        l.confirm_host_boot("a", "host", "boot", 3).unwrap();
        assert!(l
            .reconcile_inventory("a", 3, "old", 99, &[row("residency", 5, 0)], &adopted, &[])
            .is_err());
    }

    #[test]
    fn unknown_restart_debt_holds_atomically_until_same_generation_proof_arrives() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        l.reconcile_inventory(
            "a",
            1,
            "old",
            1,
            &[row("resident", 20, 20), row("residency", 60, 0)],
            &[],
            &[],
        )
        .unwrap();
        let before: Vec<_> = l.obligations().cloned().collect();
        l.confirm_host_boot("a", "host", "boot", 2).unwrap();
        assert!(l
            .reconcile_inventory(
                "a",
                2,
                "new",
                1,
                &[row("residency", 10, 0)],
                &["residency".into()],
                &[]
            )
            .is_err());
        assert_eq!(l.obligations().cloned().collect::<Vec<_>>(), before);
        // A failed frame/confirmed-host retry cannot advance the accepted cursor.
        l.confirm_host_boot("a", "host", "boot", 2).unwrap();
        l.reconcile_inventory(
            "a",
            2,
            "new",
            2,
            &[row("residency", 10, 0)],
            &["residency".into()],
            &["resident".into()],
        )
        .unwrap();
        assert_eq!(l.obligations().count(), 1);
    }

    #[test]
    fn restart_proofs_require_host_fence_and_reject_present_settled_contradictions() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        l.reconcile_inventory("a", 1, "old", 1, &[row("resident", 20, 20)], &[], &[])
            .unwrap();
        assert!(l
            .reconcile_inventory("a", 2, "new", 1, &[], &[], &["resident".into()])
            .is_err());
        l.confirm_host_boot("a", "host", "boot", 2).unwrap();
        assert!(l
            .reconcile_inventory(
                "a",
                2,
                "new",
                1,
                &[row("resident", 20, 0)],
                &["resident".into()],
                &["resident".into()]
            )
            .is_err());
        assert!(l
            .reconcile_inventory("a", 2, "new", 1, &[], &["resident".into()], &[])
            .is_err());
        assert_eq!(l.obligations().count(), 1);
        l.reconcile_inventory(
            "a",
            2,
            "new",
            1,
            &[row("resident", 5, 20)],
            &["resident".into()],
            &[],
        )
        .unwrap();
        assert_eq!(l.obligations().next().unwrap().reservation_bytes, 20);
        l.reconcile_inventory("a", 2, "new", 2, &[], &[], &["resident".into()])
            .unwrap();
        assert_eq!(l.obligations().count(), 0);
    }

    #[test]
    fn settlement_ack_is_bound_to_accepted_prefix_host_journal_and_generation() {
        let mut l = ledger();
        let ended = vec!["ended".into()];
        let mut prefix = SettlementPrefix {
            settled_acquisitions: &[],
            present_acquisitions: &[],
            incarnation: "old",
            inventory_sequence: 1,
            boot_id: "boot",
            journal_id: "journal",
            through_sequence: 3,
            settled_keys: &ended,
            present_keys: &[],
        };
        assert!(l.accept_settlement_prefix("a", 1, &prefix).is_err());
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        prefix.boot_id = "wrong";
        assert!(l.accept_settlement_prefix("a", 1, &prefix).is_err());
        prefix.boot_id = "boot";
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        prefix.through_sequence = 2;
        assert!(l.accept_settlement_prefix("a", 1, &prefix).is_err());
        assert_eq!(
            l.accepted_settlement_ack("a", 1).unwrap().through_sequence,
            3
        );
        prefix.through_sequence = 3;
        prefix.inventory_sequence = 2;
        prefix.journal_id = "wrong-journal";
        assert!(l.accept_settlement_prefix("a", 1, &prefix).is_err());
        prefix.journal_id = "journal";
        l.confirm_host_boot("a", "host", "boot", 2).unwrap();
        assert!(l.accepted_settlement_ack("a", 2).is_none());
        prefix.incarnation = "new";
        prefix.inventory_sequence = 1;
        l.accept_settlement_prefix("a", 2, &prefix).unwrap();
        assert_eq!(
            l.accepted_settlement_ack("a", 2).unwrap().through_sequence,
            3
        );
        l.configure(BTreeMap::new()).unwrap();
        assert!(l.accepted_settlement_ack("a", 2).is_none());
        assert!(!l.tracking_required("a"));
        assert!(l.tracks_executor("a")); // finish prefix GC after removal
        prefix.inventory_sequence = 2;
        prefix.settled_keys = &[];
        l.accept_settlement_prefix("a", 2, &prefix).unwrap();
        assert!(l.accepted_settlement_ack("a", 2).is_some());
        assert!(l
            .accept_settlement_prefix("never-grouped", 2, &prefix)
            .is_err());
    }

    #[test]
    fn receipt_prefix_progresses_during_warmup_or_inventory_gap_without_reopening_admission() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        let runner = l.charge("runner", "a", 1, 10, false, 0).unwrap().unwrap();
        l.reconcile_inventory("a", 1, "daemon", 1, &[row("resident", 20, 20)], &[], &[])
            .unwrap();
        l.invalidate("host");
        l.recovered.clear();
        let ended = vec!["resident".into(), "runner".into()];
        let mut prefix = SettlementPrefix {
            settled_acquisitions: &[],
            present_acquisitions: &[],
            incarnation: "daemon",
            inventory_sequence: 3,
            boot_id: "boot",
            journal_id: "journal",
            through_sequence: 2,
            settled_keys: &ended,
            present_keys: &[],
        };
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        assert_eq!(l.obligations().map(|o| o.id).collect::<Vec<_>>(), [runner]);
        assert_eq!(
            l.accepted_settlement_ack("a", 1).unwrap().through_sequence,
            2
        );
        assert!(!l.can_charge("new", "b", 1, 1, 0));
        assert!(l
            .reconcile_inventory("a", 1, "daemon", 2, &[row("resident", 20, 20)], &[], &[])
            .is_err());
        assert!(l
            .reconcile_inventory("a", 1, "daemon", 3, &[row("resident", 20, 20)], &[], &[])
            .is_err());
        // Producer GC after acknowledgment must not allow delayed resurrection.
        prefix.inventory_sequence = 4;
        prefix.settled_keys = &[];
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        assert!(l
            .reconcile_inventory("a", 1, "daemon", 3, &[row("resident", 20, 20)], &[], &[])
            .is_err());
        l.reconcile_inventory("a", 1, "daemon", 4, &[], &[], &[])
            .unwrap();
        assert!(!l.can_charge("new", "b", 1, 1, 0)); // evidence, not capacity relief
    }

    #[test]
    fn known_former_member_can_ack_first_prefix_without_enabling_tracking_or_new_debt() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        l.configure(BTreeMap::new()).unwrap();
        assert!(!l.tracking_required("a"));
        assert!(l.tracks_executor("a"));
        let ended = vec!["already-ended".into()];
        l.accept_settlement_prefix(
            "a",
            1,
            &SettlementPrefix {
                settled_acquisitions: &[],
                present_acquisitions: &[],
                incarnation: "daemon",
                inventory_sequence: 1,
                boot_id: "boot",
                journal_id: "journal",
                through_sequence: 1,
                settled_keys: &ended,
                present_keys: &[],
            },
        )
        .unwrap();
        assert_eq!(l.obligations().count(), 0);
        assert!(!l.tracking_required("a"));
        assert!(l.accepted_settlement_ack("a", 1).is_some());
        assert!(!l.tracks_executor("never-grouped"));
        assert!(l
            .confirm_host_boot("never-grouped", "host", "boot", 1)
            .is_err());
    }

    #[test]
    fn same_boot_uid_change_is_not_proof_old_account_processes_ended() {
        let mut l = ledger();
        l.confirm_host_boot("a", "host", "boot", 1).unwrap();
        l.confirm_account_identity("a", 1, 1000).unwrap();
        let debt = l.charge("runner", "a", 1, 10, false, 0).unwrap().unwrap();
        l.confirm_host_boot("a", "host", "boot", 2).unwrap();
        assert!(l.confirm_account_identity("a", 2, 1001).is_err());
        assert!(l.obligations().any(|o| o.id == debt));
        l.confirm_host_boot("a", "host", "new-boot", 3).unwrap();
        l.confirm_account_identity("a", 3, 1001).unwrap();
        assert!(!l.obligations().any(|o| o.id == debt));
    }

    #[test]
    fn definite_unsent_grant_releases_exact_retry_without_erasing_older_live_debt() {
        let mut l = ledger();
        let old = l.charge("entry", "a", 1, 20, false, 0).unwrap().unwrap();
        l.mark_granted("entry", "a", 1);
        let retry = l.charge("entry", "a", 1, 20, false, 0).unwrap().unwrap();
        assert!(l.abandon_ungranted(retry)); // cancellation before grant or send rejection
        assert_eq!(l.obligations().map(|o| o.id).collect::<Vec<_>>(), [old]);
        let hold = l.charge("held", "b", 1, 20, true, 0).unwrap().unwrap();
        assert!(!l.abandon_ungranted(hold)); // Requeued retained designated hold
        l.mark_granted("held", "b", 1); // same hold becomes a claimed allocation
        assert!(l.abandon_ungranted(hold)); // its grant was definitively never queued
        assert!(l.obligations().any(|o| o.id == old));
    }

    #[test]
    fn unmatched_occupancy_and_overflow_never_hide_pending_commitments() {
        let mut l = ledger();
        let one = l.charge("one", "a", 1, 20, false, 0).unwrap().unwrap();
        l.observe_actual(one, 60);
        l.charge("pending", "b", 1, 30, false, 0).unwrap();
        assert!(!l.can_charge("next", "b", 1, 1, 0));
        l.observe_actual(one, u64::MAX);
        assert!(!l.can_charge("next", "b", 1, 1, 0));
    }
    fn acquisition(entry: &str) -> AcquisitionIdentity {
        AcquisitionIdentity {
            grant_id: format!("grant-{entry}"),
            entry_id: entry.into(),
            request_id: format!("request-{entry}"),
            attempt_id: format!("attempt-{entry}"),
        }
    }

    fn acquisition_grant(
        l: &mut SharedRoomLedger,
        entry: &str,
        generation: u64,
        bytes: u64,
    ) -> u64 {
        let a = acquisition(entry);
        let id = l
            .charge(entry, "a", generation, bytes, false, 0)
            .unwrap()
            .unwrap();
        l.bind_grant_id(id, a.grant_id);
        l.bind_attempt(id, (a.request_id, a.attempt_id));
        id
    }

    fn acquisition_scope(l: &mut SharedRoomLedger, generation: u64) {
        l.confirm_host_boot("a", "host-hash", "boot", generation)
            .unwrap();
        l.confirm_account_identity("a", generation, 1000).unwrap();
    }

    #[test]
    fn durable_lineage_converges_multiple_acquisitions_before_or_after_claim() {
        let mut l = ledger();
        acquisition_scope(&mut l, 1);
        let first = acquisition_grant(&mut l, "first", 1, 40);
        let second = acquisition_grant(&mut l, "second", 1, 30);
        l.mark_granted("second", "a", 1);
        let mut footprint = row("residency-cell", 20, 25);
        footprint.acquisitions = vec![acquisition("first"), acquisition("second")];
        l.reconcile_inventory("a", 1, "daemon", 1, &[footprint.clone()], &[], &[])
            .unwrap();
        assert!(!l.obligations.contains_key(&first));
        assert!(!l.obligations.contains_key(&second));
        assert_eq!(l.obligations().count(), 1);
        assert_eq!(l.obligations().next().unwrap().reservation_bytes, 40);
        l.mark_granted("first", "a", 1); // delayed Claim/State is not a new charge
        l.reconcile_inventory("a", 1, "daemon", 1, &[footprint], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 1);
        l.reconcile_inventory("a", 1, "daemon", 2, &[], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 0);
    }

    #[test]
    fn terminal_acquisition_prefix_before_state_ack_and_gc_cannot_recreate_debt() {
        let mut l = ledger();
        acquisition_scope(&mut l, 1);
        acquisition_grant(&mut l, "first", 1, 40);
        let terminal = [acquisition("first")];
        let mut prefix = SettlementPrefix {
            incarnation: "daemon",
            inventory_sequence: 1,
            boot_id: "boot",
            journal_id: "journal",
            through_sequence: 1,
            settled_keys: &[],
            present_keys: &[],
            settled_acquisitions: &terminal,
            present_acquisitions: &[],
        };
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        assert_eq!(l.obligations().count(), 0);
        assert_eq!(
            l.accepted_settlement_ack("a", 1).unwrap().through_sequence,
            1
        );
        prefix.inventory_sequence = 2;
        prefix.settled_acquisitions = &[]; // producer GC after ACK
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        l.mark_granted("first", "a", 1); // delayed response path has no binding authority
        assert_eq!(l.obligations().count(), 0);
        let mut stale = row("residency-cell", 40, 40);
        stale.acquisitions = terminal.to_vec();
        assert!(l
            .reconcile_inventory("a", 1, "daemon", 1, &[stale], &[], &[])
            .is_err());
        assert_eq!(l.obligations().count(), 0);
    }

    #[test]
    fn ambiguous_retry_lineage_rejects_whole_prefix_without_ack_or_partial_release() {
        let mut l = ledger();
        acquisition_scope(&mut l, 1);
        acquisition_grant(&mut l, "first", 1, 20);
        acquisition_scope(&mut l, 2);
        acquisition_grant(&mut l, "first", 2, 20);
        let terminal = [acquisition("first")];
        let prefix = SettlementPrefix {
            incarnation: "daemon",
            inventory_sequence: 1,
            boot_id: "boot",
            journal_id: "journal",
            through_sequence: 1,
            settled_keys: &[],
            present_keys: &[],
            settled_acquisitions: &terminal,
            present_acquisitions: &[],
        };
        assert!(l.accept_settlement_prefix("a", 2, &prefix).is_err());
        assert_eq!(l.obligations().count(), 2);
        assert!(l.accepted_settlement_ack("a", 2).is_none());
        let mut footprint = row("residency-cell", 20, 10);
        footprint.acquisitions = terminal.to_vec();
        assert!(l
            .reconcile_inventory("a", 2, "daemon", 1, &[footprint], &[], &[])
            .is_err());
        assert_eq!(l.obligations().count(), 2);
        // Empty inventory/Failed RPC is not a certified cleanup of a grant.
        l.reconcile_inventory("a", 2, "daemon", 2, &[], &[], &[])
            .unwrap();
        assert_eq!(l.obligations().count(), 2);
    }
    #[test]
    fn terminal_receipt_replay_never_resolves_later_same_tuple_grant() {
        let mut l = ledger();
        acquisition_scope(&mut l, 1);
        acquisition_grant(&mut l, "first", 1, 20);
        let terminal = [acquisition("first")];
        let mut prefix = SettlementPrefix {
            incarnation: "daemon",
            inventory_sequence: 1,
            boot_id: "boot",
            journal_id: "journal",
            through_sequence: 1,
            settled_keys: &[],
            present_keys: &[],
            settled_acquisitions: &terminal,
            present_acquisitions: &[],
        };
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        let retry = l.charge("first", "a", 1, 20, false, 0).unwrap().unwrap();
        let mut retry_identity = acquisition("first");
        retry_identity.grant_id = "new-grant".into();
        l.bind_grant_id(retry, retry_identity.grant_id.clone());
        l.bind_attempt(
            retry,
            (
                retry_identity.request_id.clone(),
                retry_identity.attempt_id.clone(),
            ),
        );
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        assert!(l.obligations.contains_key(&retry));
        prefix.inventory_sequence = 2;
        prefix.through_sequence = 2; // unrelated new receipt advances watermark
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        assert!(l.obligations.contains_key(&retry));
        prefix.inventory_sequence = 3;
        prefix.settled_acquisitions = &[]; // old receipt garbage collected
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        prefix.inventory_sequence = 4;
        let new_terminal = [retry_identity];
        prefix.settled_acquisitions = &new_terminal;
        prefix.through_sequence = 3;
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        assert!(!l.obligations.contains_key(&retry));
    }
    #[test]
    fn grant_token_survives_hold_transfer_but_old_cross_link_receipt_cannot_end_retry() {
        let mut l = ledger();
        acquisition_scope(&mut l, 1);
        let hold = l.charge("first", "a", 1, 20, true, 0).unwrap().unwrap();
        l.bind_grant_id(hold, "old-grant".into());
        let promoted = l.charge("first", "a", 1, 20, false, 0).unwrap().unwrap();
        assert_eq!(hold, promoted);
        l.bind_grant_id(promoted, "must-not-replace".into());
        assert_eq!(l.obligations[&hold].grant_id.as_deref(), Some("old-grant"));
        let mut old = acquisition("first");
        old.grant_id = "old-grant".into();
        l.bind_attempt(hold, (old.request_id.clone(), old.attempt_id.clone()));
        let terminal = [old];
        let prefix = SettlementPrefix {
            incarnation: "daemon",
            inventory_sequence: 1,
            boot_id: "boot",
            journal_id: "journal",
            through_sequence: 1,
            settled_keys: &[],
            present_keys: &[],
            settled_acquisitions: &terminal,
            present_acquisitions: &[],
        };
        l.accept_settlement_prefix("a", 1, &prefix).unwrap();
        acquisition_scope(&mut l, 2);
        let retry = acquisition_grant(&mut l, "first", 2, 20);
        l.accept_settlement_prefix("a", 2, &prefix).unwrap();
        assert!(l.obligations.contains_key(&retry));
        assert_eq!(l.obligations().count(), 1);
    }
}
