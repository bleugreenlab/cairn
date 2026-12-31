use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::format::{GroupRecord, StoreFile};
use crate::model::{
    Family, GroupGeneration, Locator, MigrationState, Scope, SlotMeta, SlotState, SlotWrite,
    StoreError, Unavailable,
};
use crate::store::{lock, ReadBack, SealedFileStore};
use crate::BrokerKey;

pub type SourceGuard = Box<dyn Any>;

pub trait LegacySource: Send + Sync {
    fn name(&self) -> &'static str;

    fn families(&self) -> &'static [Family];

    fn group_prefixes(&self) -> &'static [&'static str] {
        &[]
    }

    fn keeps_originals(&self) -> bool {
        false
    }

    // WHY: a source that can come back, such as a database restored from an older backup, is never
    // marked done, so every launch lists it again. No deletion of its values is recorded in the store
    // either, because nothing there could tell an original not yet removed from a restored one: its
    // originals are removed through `forget` before the slot is.
    fn repeats(&self) -> bool {
        false
    }

    fn forget(&self, _locator: &Locator) -> Result<bool, String> {
        Ok(false)
    }

    fn lock(&self) -> Result<SourceGuard, Unavailable> {
        Ok(Box::new(()))
    }

    fn list(&self) -> Result<Listing, Unavailable>;

    fn read(&self, entry: &LegacyEntry) -> LegacyRead;

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>>;
}

pub enum Listing {
    Entries(Vec<LegacyEntry>),
    NoStore,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyEntry {
    pub id: String,
    pub label: String,
    pub targets: Vec<Target>,
    // WHY: set when `targets` are only the places it may belong to; it is then never read or
    // removed, and none of them reads as absent.
    pub unresolved: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Slot(Locator),
    Group(String),
}

pub struct GroupSeed {
    pub group: String,
    pub generation: GroupGeneration,
}

// WHY: no Debug: a value is plaintext.
pub enum LegacyRead {
    Value {
        slots: Vec<SlotWrite>,
        groups: Vec<GroupSeed>,
    },
    Gone,
    Discard(&'static str),
    Undecodable {
        reason: &'static str,
        provenance: Box<crate::Provenance>,
    },
    Unavailable(String),
}

#[derive(Debug, Clone)]
pub struct Moved {
    pub entry: LegacyEntry,
    pub slots: Vec<SlotMeta>,
}

pub trait MigrationObserver {
    fn sealing(&self, write: &SlotWrite);

    fn changed(&self) {}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutstandingState {
    Unlisted(Option<String>),
    Listing {
        since: Instant,
        last_error: Option<String>,
    },
    Waiting,
    Reading {
        since: Instant,
    },
    Failed(String),
    NeedsReentry(&'static str),
    OriginalRemains(Option<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outstanding {
    pub source: &'static str,
    pub label: Option<String>,
    pub state: OutstandingState,
}

impl OutstandingState {
    fn unmoved(&self) -> bool {
        matches!(self, Self::Waiting | Self::Reading { .. } | Self::Failed(_))
    }
}

struct Tracked {
    entry: LegacyEntry,
    state: OutstandingState,
    held: Vec<Target>,
}

struct Settled {
    entry: LegacyEntry,
    held: Vec<Target>,
}

enum Unproven {
    Missing,
    Unreadable(String),
}

impl ReadBack {
    fn prove(
        &self,
        gates: &Gates,
        source: &str,
        held: &[Target],
    ) -> Result<Vec<SlotMeta>, Unproven> {
        let mut slots = Vec::new();
        for target in held {
            match target {
                Target::Slot(at) => match self.open(at) {
                    Ok(Some((meta, _))) => slots.push(meta),
                    Ok(None) if gates.is_deleted(&self.file, source, at) => {}
                    Ok(None) => return Err(Unproven::Missing),
                    Err(error) => return Err(Unproven::Unreadable(error.reason().to_string())),
                },
                Target::Group(group) if self.file.group(group).is_some() => {}
                Target::Group(_) => return Err(Unproven::Missing),
            }
        }
        Ok(slots)
    }
}

enum Phase {
    Unlisted(Option<String>),
    NoStore,
    Listed(BTreeMap<String, Tracked>),
}

struct Gate {
    source: &'static str,
    families: &'static [Family],
    group_prefixes: &'static [&'static str],
    repeats: bool,
    phase: Phase,
    listing: Option<Instant>,
    // WHY: one per source, because a source can wait on a person and must not hold up the others.
    running: Arc<Mutex<()>>,
}

// WHY: lock order is a source's `running`, the store's lease, then `gates`; nothing takes either of
// the first two while holding `gates`.
#[derive(Default)]
pub(crate) struct Gates {
    gates: Mutex<Vec<Gate>>,
    // WHY: a pass may already have read an original that `forget` then removes. In memory is enough,
    // because the original is gone before the deletion is reported.
    forgotten: Mutex<Vec<(&'static str, Locator)>>,
}

fn is_done(file: &StoreFile, source: &str) -> bool {
    file.migrations.get(source) == Some(&MigrationState::Done)
}

fn still_moving(source: &str, detail: Option<&str>) -> Unavailable {
    let detail = detail
        .map(|detail| format!(": {detail}"))
        .unwrap_or_default();
    Unavailable::new(format!(
        "it is still being moved into the secret store from {source}{detail}"
    ))
}

impl Gate {
    fn blocks(
        &self,
        file: &StoreFile,
        entry: impl Fn(&LegacyEntry) -> bool,
    ) -> Result<(), Unavailable> {
        if is_done(file, self.source) {
            return Ok(());
        }
        match &self.phase {
            Phase::NoStore => Ok(()),
            Phase::Unlisted(reason) => Err(still_moving(self.source, reason.as_deref())),
            Phase::Listed(entries) => {
                let blocking = entries
                    .values()
                    .find(|tracked| tracked.state.unmoved() && entry(&tracked.entry));
                match blocking {
                    None => Ok(()),
                    Some(tracked) => Err(still_moving(
                        self.source,
                        match &tracked.state {
                            OutstandingState::Failed(reason) => Some(reason),
                            _ => None,
                        },
                    )),
                }
            }
        }
    }
}

impl Gates {
    fn is_forgotten(&self, source: &str, locator: &Locator) -> bool {
        lock(&self.forgotten)
            .iter()
            .any(|(from, at)| *from == source && at == locator)
    }

    fn is_deleted(&self, file: &StoreFile, source: &str, locator: &Locator) -> bool {
        file.is_deleted(source, locator) || self.is_forgotten(source, locator)
    }

    fn forget(&self, source: &'static str, locator: &Locator) {
        if !self.is_forgotten(source, locator) {
            lock(&self.forgotten).push((source, locator.clone()));
        }
    }

    fn remember(&self, source: &str, keep: impl Fn(&Locator) -> bool) {
        lock(&self.forgotten).retain(|(from, at)| *from != source || keep(at));
    }

    pub fn check_forgotten(&self, locator: &Locator) -> Result<(), Unavailable> {
        for gate in lock(&self.gates).iter() {
            let held = gate.repeats
                && gate.families.contains(&locator.family)
                && match &gate.phase {
                    Phase::Unlisted(_) => true,
                    Phase::NoStore => false,
                    Phase::Listed(entries) => entries
                        .values()
                        .any(|tracked| tracked.entry.targets_slot(locator)),
                };
            if held && !self.is_forgotten(gate.source, locator) {
                return Err(still_moving(gate.source, None));
            }
        }
        Ok(())
    }

    pub fn check_absent_slot(
        &self,
        file: &StoreFile,
        locator: &Locator,
    ) -> Result<(), Unavailable> {
        for gate in lock(&self.gates).iter() {
            if gate.families.contains(&locator.family)
                && !self.is_deleted(file, gate.source, locator)
            {
                gate.blocks(file, |entry| entry.targets_slot(locator))?;
            }
        }
        Ok(())
    }

    pub fn check_absent_group(&self, file: &StoreFile, group: &str) -> Result<(), Unavailable> {
        for gate in lock(&self.gates).iter() {
            if gate
                .group_prefixes
                .iter()
                .any(|prefix| group.starts_with(prefix))
            {
                gate.blocks(file, |entry| {
                    entry
                        .targets
                        .iter()
                        .any(|target| matches!(target, Target::Group(name) if name == group))
                })?;
            }
        }
        Ok(())
    }

    pub fn check_family(
        &self,
        file: &StoreFile,
        family: Family,
        scope: Option<&Scope>,
    ) -> Result<(), Unavailable> {
        for gate in lock(&self.gates).iter() {
            if gate.families.contains(&family) {
                // WHY: an unresolved entry is skipped, because deleting one of the projects it may
                // belong to lists that project's slots and is what settles whose it is.
                gate.blocks(file, |entry| {
                    entry.unresolved.is_none()
                        && entry.targets.iter().any(|target| {
                            matches!(target, Target::Slot(at) if at.family == family
                                && scope.is_none_or(|scope| &at.scope == scope)
                                && !file.has_slot(at)
                                && !self.is_deleted(file, gate.source, at))
                        })
                })?;
            }
        }
        Ok(())
    }

    pub fn originals_of(&self, file: &StoreFile, locator: &Locator) -> Vec<(&'static str, bool)> {
        lock(&self.gates)
            .iter()
            .filter(|gate| {
                !gate.repeats
                    && gate.families.contains(&locator.family)
                    && !is_done(file, gate.source)
            })
            .map(|gate| match &gate.phase {
                Phase::Unlisted(_) => (gate.source, !file.is_deleted(gate.source, locator)),
                Phase::NoStore => (gate.source, false),
                // WHY: named even with no tracked entry: a copied original is no longer tracked but
                // is still there, and the next listing would copy it in again.
                Phase::Listed(entries) => {
                    let unmoved = entries.values().any(|tracked| {
                        tracked.state.unmoved() && tracked.entry.targets_slot(locator)
                    });
                    (
                        gate.source,
                        unmoved && !file.is_deleted(gate.source, locator),
                    )
                }
            })
            .collect()
    }

    fn with<T>(&self, source: &str, apply: impl FnOnce(&mut Phase) -> T) -> Option<T> {
        lock(&self.gates)
            .iter_mut()
            .find(|gate| gate.source == source)
            .map(|gate| apply(&mut gate.phase))
    }

    fn running(&self, source: &str) -> Arc<Mutex<()>> {
        lock(&self.gates)
            .iter()
            .find(|gate| gate.source == source)
            .map(|gate| gate.running.clone())
            .expect("a governed source")
    }

    fn set_listing(&self, source: &str, since: Option<Instant>) {
        for gate in lock(&self.gates).iter_mut() {
            if gate.source == source {
                gate.listing = since;
            }
        }
    }

    fn track(&self, source: &str, id: &str, apply: impl FnOnce(&mut Tracked)) {
        self.with(source, |phase| {
            if let Phase::Listed(entries) = phase {
                if let Some(tracked) = entries.get_mut(id) {
                    apply(tracked);
                }
            }
        });
    }

    fn set_state(&self, source: &str, id: &str, state: OutstandingState) {
        self.track(source, id, |tracked| tracked.state = state);
    }

    fn settle(&self, source: &str, id: &str) {
        self.with(source, |phase| {
            if let Phase::Listed(entries) = phase {
                entries.remove(id);
            }
        });
    }
}

impl LegacyEntry {
    fn slots(&self) -> impl Iterator<Item = &Locator> {
        self.targets.iter().filter_map(|target| match target {
            Target::Slot(at) => Some(at),
            Target::Group(_) => None,
        })
    }

    fn targets_slot(&self, locator: &Locator) -> bool {
        self.slots().any(|at| at == locator)
    }

    fn refusal(&self) -> Option<String> {
        self.unresolved.clone().or_else(|| {
            self.targets
                .is_empty()
                .then(|| "its name cannot name a slot".to_string())
        })
    }
}

enum Next {
    Retire,
    Keep,
    Read,
}

fn next_step(gates: &Gates, file: &StoreFile, source: &str, entry: &LegacyEntry) -> Next {
    let mut unmoved = false;
    for target in &entry.targets {
        match target {
            Target::Slot(at) if gates.is_deleted(file, source, at) => {}
            Target::Slot(at) => match file.slots.iter().find(|slot| slot.is_at(at)) {
                Some(slot) if slot.state == SlotState::Unrecoverable => return Next::Keep,
                Some(_) => {}
                None => unmoved = true,
            },
            Target::Group(group) => unmoved |= file.group(group).is_none(),
        }
    }
    if unmoved {
        Next::Read
    } else {
        Next::Retire
    }
}

impl SealedFileStore {
    pub fn govern(&self, sources: &[&dyn LegacySource]) {
        let mut gates = lock(&self.shared.gates.gates);
        for source in sources {
            if gates.iter().all(|gate| gate.source != source.name()) {
                gates.push(Gate {
                    source: source.name(),
                    families: source.families(),
                    group_prefixes: source.group_prefixes(),
                    repeats: source.repeats(),
                    phase: Phase::Unlisted(None),
                    listing: None,
                    running: Arc::default(),
                });
            }
        }
    }

    pub fn forget_original(
        &self,
        source: &dyn LegacySource,
        locator: &Locator,
    ) -> Result<bool, StoreError> {
        if !source.repeats() || !source.families().contains(&locator.family) {
            return Ok(false);
        }
        let name = source.name();
        let removed = source.forget(locator).map_err(|error| {
            Unavailable::new(format!(
                "its original could not be removed from {name}: {error}"
            ))
        })?;
        // WHY: a running pass takes this as proof that the original may go, so it is recorded only
        // once the original has. A pass that seals the value before then is undone by the slot's
        // deletion, which follows.
        self.shared.gates.forget(name, locator);
        Ok(removed)
    }

    pub fn outstanding(&self) -> Result<Vec<Outstanding>, Unavailable> {
        let file = self.shared.snapshot()?;
        let mut found = Vec::new();
        for gate in lock(&self.shared.gates.gates).iter() {
            if is_done(&file, gate.source) {
                continue;
            }
            if let Some(since) = gate.listing {
                found.push(Outstanding {
                    source: gate.source,
                    label: None,
                    state: OutstandingState::Listing {
                        since,
                        last_error: match &gate.phase {
                            Phase::Unlisted(reason) => reason.clone(),
                            _ => None,
                        },
                    },
                });
            }
            match &gate.phase {
                Phase::NoStore => {}
                Phase::Unlisted(_) if gate.listing.is_some() => {}
                Phase::Unlisted(reason) => found.push(Outstanding {
                    source: gate.source,
                    label: None,
                    state: OutstandingState::Unlisted(reason.clone()),
                }),
                Phase::Listed(entries) => {
                    found.extend(entries.values().map(|tracked| Outstanding {
                        source: gate.source,
                        label: Some(tracked.entry.label.clone()),
                        state: tracked.state.clone(),
                    }))
                }
            }
        }
        Ok(found)
    }

    // WHY: blocks its thread for as long as a source waits on a person, so callers give it one.
    pub fn migrate(
        &self,
        _key: &BrokerKey,
        source: &dyn LegacySource,
        retry_failed: bool,
        observer: &dyn MigrationObserver,
    ) -> Result<(), StoreError> {
        self.govern(&[source]);
        let name = source.name();
        let gates = &self.shared.gates;
        let running = gates.running(name);
        let _running = lock(&running);
        if is_done(&*self.shared.snapshot()?, name) {
            return Ok(());
        }
        gates.set_listing(name, Some(Instant::now()));
        observer.changed();
        let listed = source.lock().and_then(|guard| Ok((guard, source.list()?)));
        gates.set_listing(name, None);
        let (_guard, entries) = match listed {
            Ok((guard, Listing::Entries(entries))) => (guard, entries),
            Ok((_, Listing::NoStore)) => {
                gates.with(name, |phase| *phase = Phase::NoStore);
                observer.changed();
                return Ok(());
            }
            Err(error) => {
                gates.with(name, |phase| {
                    if !matches!(phase, Phase::Listed(_)) {
                        *phase = Phase::Unlisted(Some(error.reason().to_string()));
                    }
                });
                observer.changed();
                return Err(error.into());
            }
        };
        gates.remember(name, |at| {
            entries.iter().any(|entry| entry.targets_slot(at))
        });
        gates.with(name, |phase| {
            let mut previous = match std::mem::replace(phase, Phase::NoStore) {
                Phase::Listed(entries) => entries,
                _ => BTreeMap::new(),
            };
            *phase = Phase::Listed(
                entries
                    .iter()
                    .map(|entry| {
                        let tracked = previous
                            .remove(&entry.id)
                            .filter(|tracked| &tracked.entry == entry)
                            .unwrap_or_else(|| Tracked {
                                entry: entry.clone(),
                                state: OutstandingState::Waiting,
                                held: Vec::new(),
                            });
                        (entry.id.clone(), tracked)
                    })
                    .collect(),
            );
        });
        observer.changed();

        let mut settled = Vec::new();
        for entry in entries {
            if let Some(refusal) = entry.refusal() {
                gates.set_state(name, &entry.id, OutstandingState::Failed(refusal));
                continue;
            }
            let file = self.shared.snapshot()?;
            match next_step(gates, &file, name, &entry) {
                Next::Retire => settled.push(Settled {
                    held: entry.targets.clone(),
                    entry,
                }),
                Next::Keep => gates.set_state(
                    name,
                    &entry.id,
                    OutstandingState::NeedsReentry("its original could not be read as a value"),
                ),
                Next::Read => {
                    let mut before = (OutstandingState::Waiting, Vec::new());
                    gates.track(name, &entry.id, |tracked| {
                        before = (tracked.state.clone(), tracked.held.clone());
                    });
                    match before {
                        (OutstandingState::Failed(_), _) if !retry_failed => {}
                        (OutstandingState::OriginalRemains(_), held) => {
                            settled.push(Settled { entry, held })
                        }
                        _ => {
                            if let Some(held) = self.move_entry(source, &entry, observer)? {
                                settled.push(Settled { entry, held });
                            }
                        }
                    }
                }
            }
        }
        self.retire(source, settled)?;
        if source.keeps_originals() {
            gates.with(name, |phase| {
                if let Phase::Listed(entries) = phase {
                    entries.retain(|_, tracked| {
                        !matches!(tracked.state, OutstandingState::NeedsReentry(_))
                    });
                }
            });
        }
        let finished = gates.with(
            name,
            |phase| matches!(phase, Phase::Listed(entries) if entries.is_empty()),
        );
        if finished == Some(true) && !source.repeats() {
            self.write(|tx| {
                tx.set_migration(name, MigrationState::Done);
                Ok(())
            })?;
        }
        observer.changed();
        Ok(())
    }

    fn move_entry(
        &self,
        source: &dyn LegacySource,
        entry: &LegacyEntry,
        observer: &dyn MigrationObserver,
    ) -> Result<Option<Vec<Target>>, StoreError> {
        let name = source.name();
        let gates = &self.shared.gates;
        gates.set_state(
            name,
            &entry.id,
            OutstandingState::Reading {
                since: Instant::now(),
            },
        );
        observer.changed();
        let mut held = Vec::new();
        let outcome = match source.read(entry) {
            LegacyRead::Value { slots, groups } if slots.is_empty() && groups.is_empty() => {
                OutstandingState::Failed("nothing in it could be moved".into())
            }
            LegacyRead::Value { slots, groups } => {
                held = slots
                    .iter()
                    .map(|write| Target::Slot(write.locator.clone()))
                    .chain(groups.iter().map(|seed| Target::Group(seed.group.clone())))
                    .collect();
                let empty: Vec<Locator> = entry
                    .slots()
                    .filter(|at| slots.iter().all(|write| &write.locator != *at))
                    .cloned()
                    .collect();
                held.extend(empty.iter().cloned().map(Target::Slot));
                match self.seal(source, slots, groups, &empty, observer) {
                    Ok(()) => OutstandingState::OriginalRemains(None),
                    Err(error) => OutstandingState::Failed(error.to_string()),
                }
            }
            LegacyRead::Discard(_) => {
                let empty: Vec<Locator> = entry.slots().cloned().collect();
                held = empty.iter().cloned().map(Target::Slot).collect();
                match self.seal(source, Vec::new(), Vec::new(), &empty, observer) {
                    Ok(()) => OutstandingState::OriginalRemains(None),
                    Err(error) => OutstandingState::Failed(error.to_string()),
                }
            }
            LegacyRead::Gone => {
                gates.settle(name, &entry.id);
                observer.changed();
                return Ok(None);
            }
            LegacyRead::Undecodable { reason, provenance } => {
                self.write(|tx| {
                    for target in &entry.targets {
                        if let Target::Slot(at) = target {
                            if !tx.file.has_slot(at) && !gates.is_deleted(&tx.file, name, at) {
                                tx.put_unrecoverable(
                                    at,
                                    crate::SlotKind::Secret,
                                    entry.label.clone(),
                                    (*provenance).clone(),
                                );
                            }
                        }
                    }
                    Ok(())
                })?;
                OutstandingState::NeedsReentry(reason)
            }
            LegacyRead::Unavailable(reason) => OutstandingState::Failed(reason),
        };
        let moved = matches!(outcome, OutstandingState::OriginalRemains(_));
        gates.set_state(name, &entry.id, outcome);
        observer.changed();
        Ok(moved.then_some(held))
    }

    fn seal(
        &self,
        source: &dyn LegacySource,
        slots: Vec<SlotWrite>,
        groups: Vec<GroupSeed>,
        empty: &[Locator],
        observer: &dyn MigrationObserver,
    ) -> Result<(), StoreError> {
        let name = source.name();
        let gates = &self.shared.gates;
        let mut written = Vec::new();
        let mut seeded: Vec<GroupRecord> = Vec::new();
        self.write(|tx| {
            for write in slots {
                if tx.file.has_slot(&write.locator)
                    || gates.is_deleted(&tx.file, name, &write.locator)
                {
                    continue;
                }
                observer.sealing(&write);
                let plaintext = write.value.encode();
                written.push((tx.put(write)?, plaintext));
            }
            for seed in groups {
                tx.seed_group(&seed.group, seed.generation);
                seeded.extend(tx.file.group(&seed.group).cloned());
            }
            // WHY: a signed-out record leaves its slot empty on purpose; without this a restart
            // could not tell that from a slot that never moved, and would read the original again.
            for at in empty {
                if source.repeats() {
                    gates.forget(name, at);
                } else if !tx.file.has_slot(at) {
                    tx.record_deleted(name, at);
                }
            }
            Ok(())
        })?;
        let back = self.shared.read_back()?;
        for expected in &seeded {
            let kept = back
                .file
                .group(&expected.group)
                .is_some_and(|found| found == expected || found.generation > expected.generation);
            if !kept {
                return Err(StoreError::Write(
                    "its credential history did not read back as it was written; its original is kept"
                        .into(),
                ));
            }
        }
        for (meta, plaintext) in &written {
            let matches = match back.open(&meta.locator) {
                Ok(Some((found, value))) => {
                    found.generation != meta.generation
                        || found.slot_ref != meta.slot_ref
                        || *value.encode() == **plaintext
                }
                Ok(None) => gates.is_deleted(&back.file, name, &meta.locator),
                Err(error) => return Err(error.into()),
            };
            if !matches {
                self.write(|tx| {
                    if tx.lookup(&meta.locator).as_ref() == Some(meta) {
                        tx.delete(&meta.locator);
                    }
                    Ok(())
                })?;
                return Err(StoreError::Write(
                    "a moved value did not read back as it was written; its original is kept"
                        .into(),
                ));
            }
        }
        Ok(())
    }

    fn retire(&self, source: &dyn LegacySource, settled: Vec<Settled>) -> Result<(), StoreError> {
        if settled.is_empty() {
            return Ok(());
        }
        let name = source.name();
        let gates = &self.shared.gates;
        let back = self.shared.read_back();
        let mut moved = Vec::new();
        for Settled { entry, held } in settled {
            let proof = match &back {
                Ok(back) => back.prove(gates, name, &held),
                Err(error) => Err(Unproven::Unreadable(error.reason().to_string())),
            };
            let state = match proof {
                Ok(slots) => {
                    gates.track(name, &entry.id, |tracked| tracked.held = held);
                    moved.push(Moved { entry, slots });
                    continue;
                }
                Err(Unproven::Missing) => {
                    OutstandingState::Failed("its copy is not in the secret store".into())
                }
                Err(Unproven::Unreadable(reason)) => {
                    OutstandingState::OriginalRemains(Some(reason))
                }
            };
            gates.track(name, &entry.id, |tracked| {
                tracked.held = held;
                tracked.state = state;
            });
        }
        if moved.is_empty() {
            return Ok(());
        }
        if source.keeps_originals() {
            for moved in &moved {
                gates.settle(name, &moved.entry.id);
            }
            return Ok(());
        }
        let mut results = source.retire(&moved).into_iter();
        for moved in &moved {
            match results.next() {
                Some(Ok(())) => gates.settle(name, &moved.entry.id),
                Some(Err(reason)) => gates.set_state(
                    name,
                    &moved.entry.id,
                    OutstandingState::OriginalRemains(Some(reason)),
                ),
                None => gates.set_state(
                    name,
                    &moved.entry.id,
                    OutstandingState::OriginalRemains(Some("its removal was not confirmed".into())),
                ),
            }
        }
        Ok(())
    }
}
