use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use cairn_common::identity::PrincipalRef;
use zeroize::Zeroizing;

use crate::custody::MemoryCustody;
use crate::lease::acquire_credential_lease;
use crate::*;

const SOURCE: &str = "the test keychain";
const GROUP: &str = "mcp/linear";

fn provenance() -> Provenance {
    Provenance {
        requester: None,
        supplier: None,
        supplier_appearance: None,
        writer: PrincipalRef::Machine {
            device_id: "dev_test".into(),
        },
        supplied_at: 1_764_979_200,
        via: Via::Migration,
    }
}

fn at(owner: &str) -> Locator {
    Locator::new(Family::Mcp, Scope::Workspace, owner, "KEY").unwrap()
}

fn write(owner: &str, value: &str) -> SlotWrite {
    SlotWrite {
        locator: at(owner),
        kind: SlotKind::Secret,
        label: owner.into(),
        provenance: provenance(),
        audience: None,
        value: SlotValue::single("value", Zeroizing::new(value.into())),
    }
}

fn legacy_generation() -> GroupGeneration {
    GroupGeneration {
        incarnation: "legacy-incarnation".into(),
        counter: 6,
    }
}

#[derive(Default)]
struct Legacy {
    values: Mutex<BTreeMap<String, String>>,
    denied: Mutex<BTreeSet<String>>,
    undeletable: Mutex<BTreeSet<String>>,
    reads: Mutex<Vec<String>>,
    unlistable: Mutex<bool>,
    no_store: Mutex<bool>,
    lists: AtomicUsize,
    list_waits: Mutex<Option<mpsc::Receiver<()>>>,
    keeps: bool,
    repeats: bool,
    read_waits: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    forget_fails: bool,
    forget_waits: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl Legacy {
    fn holding(owners: &[&str]) -> Self {
        let legacy = Self::default();
        for owner in owners {
            legacy
                .values
                .lock()
                .unwrap()
                .insert(owner.to_string(), format!("value-of-{owner}"));
        }
        legacy
    }

    fn left(&self) -> Vec<String> {
        self.values.lock().unwrap().keys().cloned().collect()
    }
}

impl LegacySource for Legacy {
    fn name(&self) -> &'static str {
        SOURCE
    }

    fn families(&self) -> &'static [Family] {
        &[Family::Mcp]
    }

    fn group_prefixes(&self) -> &'static [&'static str] {
        &["mcp/"]
    }

    fn keeps_originals(&self) -> bool {
        self.keeps
    }

    fn repeats(&self) -> bool {
        self.repeats
    }

    fn forget(&self, locator: &Locator) -> Result<bool, String> {
        if self.undeletable.lock().unwrap().contains(&locator.owner) {
            return Err("it could not be removed".into());
        }
        let removed =
            !self.forget_fails && self.values.lock().unwrap().remove(&locator.owner).is_some();
        if let Some((waiting, resume)) = self.forget_waits.lock().unwrap().take() {
            waiting.send(()).unwrap();
            resume.recv().unwrap();
        }
        if self.forget_fails {
            return Err("it could not be removed".into());
        }
        Ok(removed)
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        if let Some(answered) = self.list_waits.lock().unwrap().take() {
            answered.recv().unwrap();
        }
        if *self.unlistable.lock().unwrap() {
            return Err(Unavailable::new("locked"));
        }
        if *self.no_store.lock().unwrap() {
            return Ok(Listing::NoStore);
        }
        Ok(Listing::Entries(
            self.values
                .lock()
                .unwrap()
                .keys()
                .map(|owner| LegacyEntry {
                    id: owner.clone(),
                    label: owner.clone(),
                    targets: match owner.as_str() {
                        "witness" => vec![Target::Group(GROUP.into())],
                        "signed-out" => {
                            vec![Target::Slot(at(owner)), Target::Group(GROUP.into())]
                        }
                        owner => vec![Target::Slot(at(owner))],
                    },
                    unresolved: None,
                })
                .collect(),
        ))
    }

    fn read(&self, entry: &LegacyEntry) -> LegacyRead {
        self.reads.lock().unwrap().push(entry.id.clone());
        if self.denied.lock().unwrap().contains(&entry.id) {
            return LegacyRead::Unavailable("access was denied".into());
        }
        let Some(value) = self.values.lock().unwrap().get(&entry.id).cloned() else {
            return LegacyRead::Gone;
        };
        if let Some((reading, resume)) = self.read_waits.lock().unwrap().take() {
            reading.send(()).unwrap();
            resume.recv().unwrap();
        }
        match (entry.id.as_str(), value.as_str()) {
            ("witness" | "signed-out", _) => LegacyRead::Value {
                slots: Vec::new(),
                groups: vec![GroupSeed {
                    group: GROUP.into(),
                    generation: legacy_generation(),
                }],
            },
            (_, "expired") => LegacyRead::Discard("it can no longer be used"),
            (_, "corrupt") => LegacyRead::Undecodable {
                reason: "it is not text",
                provenance: Box::new(provenance()),
            },
            (owner, value) => LegacyRead::Value {
                slots: vec![write(owner, value)],
                groups: Vec::new(),
            },
        }
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        assert!(!self.keeps, "a copying source is never asked to remove");
        moved
            .iter()
            .map(|moved| {
                if self.undeletable.lock().unwrap().contains(&moved.entry.id) {
                    return Err("it could not be removed".into());
                }
                self.values.lock().unwrap().remove(&moved.entry.id);
                Ok(())
            })
            .collect()
    }
}

const ACCOUNTS: &str = "the test provider file";
const ACCOUNTS_GROUP: &str = "provider-accounts/import";

fn account() -> Locator {
    Locator::new(Family::Provider, Scope::Workspace, "account", "credential").unwrap()
}

struct Accounts {
    home: std::path::PathBuf,
    damaged: AtomicBool,
    retired: AtomicBool,
}

impl LegacySource for Accounts {
    fn name(&self) -> &'static str {
        ACCOUNTS
    }

    fn families(&self) -> &'static [Family] {
        &[Family::Provider]
    }

    fn group_prefixes(&self) -> &'static [&'static str] {
        &["provider-accounts/"]
    }

    fn lock(&self) -> Result<SourceGuard, Unavailable> {
        acquire_credential_lease(&self.home, "credentials", Duration::from_secs(10))
            .map(|lease| Box::new(lease) as SourceGuard)
            .map_err(|error| Unavailable::new(error.to_string()))
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        Ok(Listing::Entries(vec![LegacyEntry {
            id: "accounts".into(),
            label: "Provider accounts".into(),
            targets: vec![
                Target::Slot(account()),
                Target::Group(ACCOUNTS_GROUP.into()),
            ],
            unresolved: None,
        }]))
    }

    fn read(&self, _entry: &LegacyEntry) -> LegacyRead {
        if self.damaged.load(Ordering::SeqCst) {
            return LegacyRead::Unavailable("it cannot be read".into());
        }
        LegacyRead::Value {
            slots: vec![SlotWrite {
                locator: account(),
                ..write("account", "login")
            }],
            groups: vec![GroupSeed {
                group: ACCOUNTS_GROUP.into(),
                generation: legacy_generation(),
            }],
        }
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        self.retired.store(true, Ordering::SeqCst);
        moved.iter().map(|_| Ok(())).collect()
    }
}

struct Fixture {
    home: tempfile::TempDir,
    custody: Arc<MemoryCustody>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            home: tempfile::tempdir().unwrap(),
            custody: Arc::new(MemoryCustody::new()),
        }
    }

    fn open(&self, legacy: &Legacy) -> SealedFileStore {
        let store = SealedFileStore::open(
            self.home.path(),
            self.custody.clone(),
            Duration::from_secs(10),
        );
        store.govern(&[legacy]);
        store
    }
}

struct Quiet;

impl MigrationObserver for Quiet {
    fn sealing(&self, _write: &SlotWrite) {}
}

fn run(store: &SealedFileStore, legacy: &Legacy) {
    store
        .migrate(&BrokerKey::new(), legacy, false, &Quiet)
        .unwrap();
}

fn value(store: &SealedFileStore, owner: &str) -> Result<Option<String>, Unavailable> {
    let Some(meta) = store.lookup(&at(owner))? else {
        return Ok(None);
    };
    Ok(store
        .unseal_slot(&BrokerKey::new(), &meta.slot_ref)?
        .map(|unsealed| unsealed.value.field("value").unwrap().to_string()))
}

fn done(store: &SealedFileStore) -> bool {
    store.migration(SOURCE).unwrap() == Some(MigrationState::Done)
}

#[test]
fn a_complete_migration_moves_every_value_and_keeps_the_generation() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear", "github", "witness"]);
    let store = fixture.open(&legacy);
    assert!(
        store.lookup(&at("linear")).is_err(),
        "unlisted is never absent"
    );
    assert!(store.group_generation(GROUP).is_err());
    assert!(store.ensure_group(GROUP).is_err());

    run(&store, &legacy);
    assert_eq!(
        value(&store, "linear").unwrap().as_deref(),
        Some("value-of-linear")
    );
    assert_eq!(
        value(&store, "github").unwrap().as_deref(),
        Some("value-of-github")
    );
    assert_eq!(value(&store, "never-stored").unwrap(), None);
    assert_eq!(
        store.group_generation(GROUP).unwrap(),
        Some(legacy_generation())
    );
    assert!(legacy.left().is_empty());
    assert!(done(&store));
    assert_eq!(store.outstanding().unwrap(), Vec::new());

    let reopened = fixture.open(&legacy);
    assert_eq!(
        value(&reopened, "never-stored").unwrap(),
        None,
        "done needs no listing"
    );
}

#[test]
fn a_denied_entry_is_unavailable_while_the_rest_move_and_is_read_again_only_on_request() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear", "github"]);
    legacy.denied.lock().unwrap().insert("linear".into());
    let store = fixture.open(&legacy);
    run(&store, &legacy);

    assert!(value(&store, "linear")
        .unwrap_err()
        .reason()
        .contains("denied"));
    assert_eq!(
        value(&store, "github").unwrap().as_deref(),
        Some("value-of-github")
    );
    assert_eq!(value(&store, "other").unwrap(), None);
    assert!(
        store.list(Family::Mcp, None).is_err(),
        "a list would be incomplete"
    );
    assert_eq!(legacy.left(), ["linear"]);
    assert!(!done(&store));

    legacy.denied.lock().unwrap().clear();
    run(&store, &legacy);
    assert!(
        value(&store, "linear").is_err(),
        "not asked again on its own"
    );
    store
        .migrate(&BrokerKey::new(), &legacy, true, &Quiet)
        .unwrap();
    assert_eq!(
        value(&store, "linear").unwrap().as_deref(),
        Some("value-of-linear")
    );
    assert!(done(&store));
}

#[test]
fn an_unlistable_source_leaves_reads_unavailable_and_a_missing_one_leaves_them_absent() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear"]);
    *legacy.unlistable.lock().unwrap() = true;
    let store = fixture.open(&legacy);
    assert!(store
        .migrate(&BrokerKey::new(), &legacy, false, &Quiet)
        .is_err());
    assert!(value(&store, "linear")
        .unwrap_err()
        .reason()
        .contains("locked"));

    *legacy.unlistable.lock().unwrap() = false;
    *legacy.no_store.lock().unwrap() = true;
    run(&store, &legacy);
    assert_eq!(value(&store, "linear").unwrap(), None);
    assert!(!done(&store), "a store that appears later is still moved");
    store.put(write("linear", "entered"), &[GROUP]).unwrap();
    store.delete(&at("linear"), &[GROUP]).unwrap();

    *legacy.no_store.lock().unwrap() = false;
    let reopened = fixture.open(&legacy);
    run(&reopened, &legacy);
    assert_eq!(value(&reopened, "linear").unwrap(), None);
    assert!(legacy.left().is_empty());
}

#[test]
fn a_deleted_value_never_comes_back() {
    for stage in ["unlisted", "unmoved", "unretired"] {
        let fixture = Fixture::new();
        let legacy = Legacy::holding(&["linear"]);
        let store = fixture.open(&legacy);
        match stage {
            "unmoved" => {
                legacy.denied.lock().unwrap().insert("linear".into());
                run(&store, &legacy);
            }
            "unretired" => {
                legacy.undeletable.lock().unwrap().insert("linear".into());
                run(&store, &legacy);
                assert!(value(&store, "linear").unwrap().is_some());
            }
            _ => {}
        }
        assert!(store.delete(&at("linear"), &[GROUP]).unwrap(), "{stage}");
        assert_eq!(value(&store, "linear").unwrap(), None, "{stage}");

        legacy.denied.lock().unwrap().clear();
        legacy.undeletable.lock().unwrap().clear();
        let reopened = fixture.open(&legacy);
        run(&reopened, &legacy);
        assert_eq!(value(&reopened, "linear").unwrap(), None, "{stage}");
        assert!(legacy.left().is_empty(), "{stage}");
        assert!(done(&reopened), "{stage}");
    }
}

#[test]
fn a_repeating_source_loses_its_original_before_the_slot_and_a_restored_one_moves() {
    let fixture = Fixture::new();
    let mut legacy = Legacy::holding(&["linear", "other"]);
    legacy.repeats = true;
    legacy.denied.lock().unwrap().insert("other".into());
    legacy.undeletable.lock().unwrap().insert("linear".into());
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    assert!(value(&store, "linear").unwrap().is_some());

    assert!(store.delete(&at("linear"), &[]).is_err());
    assert!(store.forget_original(&legacy, &at("linear")).is_err());
    assert!(value(&store, "linear").unwrap().is_some());
    legacy.undeletable.lock().unwrap().clear();
    assert!(store.forget_original(&legacy, &at("linear")).unwrap());
    assert!(store.delete(&at("linear"), &[]).unwrap());
    run(&store, &legacy);
    assert_eq!(value(&store, "linear").unwrap(), None);
    drop(store);

    legacy
        .values
        .lock()
        .unwrap()
        .insert("linear".into(), "restored".into());
    let reopened = fixture.open(&legacy);
    run(&reopened, &legacy);
    assert_eq!(
        value(&reopened, "linear").unwrap().as_deref(),
        Some("restored")
    );
    assert_eq!(legacy.left(), ["other"]);
}

#[test]
fn a_value_deleted_while_a_pass_holds_it_is_not_sealed() {
    let fixture = Fixture::new();
    let mut legacy = Legacy::holding(&["linear"]);
    legacy.repeats = true;
    let (reading, started) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    *legacy.read_waits.lock().unwrap() = Some((reading, resumed));
    let store = fixture.open(&legacy);
    std::thread::scope(|threads| {
        let pass = threads.spawn(|| run(&store, &legacy));
        started.recv().unwrap();
        assert!(store.forget_original(&legacy, &at("linear")).unwrap());
        store.delete(&at("linear"), &[]).unwrap();
        resume.send(()).unwrap();
        pass.join().unwrap();
    });
    run(&store, &legacy);
    assert_eq!(value(&store, "linear").unwrap(), None);
    assert_eq!(store.outstanding().unwrap(), vec![]);
}

#[test]
fn a_deletion_that_fails_during_a_pass_loses_nothing() {
    let fixture = Fixture::new();
    let mut legacy = Legacy::holding(&["linear"]);
    legacy.repeats = true;
    legacy.forget_fails = true;
    let (forgetting, started) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    *legacy.forget_waits.lock().unwrap() = Some((forgetting, resumed));
    let store = fixture.open(&legacy);
    std::thread::scope(|threads| {
        let forget = threads.spawn(|| store.forget_original(&legacy, &at("linear")));
        started.recv().unwrap();
        run(&store, &legacy);
        resume.send(()).unwrap();
        assert!(forget.join().unwrap().is_err());
    });
    run(&store, &legacy);
    assert_eq!(
        value(&store, "linear").unwrap().as_deref(),
        Some("value-of-linear")
    );
    assert!(legacy.left().is_empty());
}

#[test]
fn a_value_sealed_while_its_original_is_being_removed_is_still_deleted() {
    let fixture = Fixture::new();
    let mut legacy = Legacy::holding(&["linear"]);
    legacy.repeats = true;
    let (reading, read) = mpsc::channel();
    let (resume_pass, pass_resumed) = mpsc::channel();
    *legacy.read_waits.lock().unwrap() = Some((reading, pass_resumed));
    let (forgetting, removed) = mpsc::channel();
    let (resume_forget, forget_resumed) = mpsc::channel();
    *legacy.forget_waits.lock().unwrap() = Some((forgetting, forget_resumed));
    let store = fixture.open(&legacy);
    std::thread::scope(|threads| {
        let pass = threads.spawn(|| run(&store, &legacy));
        read.recv().unwrap();
        let forget = threads.spawn(|| store.forget_original(&legacy, &at("linear")));
        removed.recv().unwrap();
        resume_pass.send(()).unwrap();
        pass.join().unwrap();
        assert!(value(&store, "linear").unwrap().is_some());
        resume_forget.send(()).unwrap();
        assert!(forget.join().unwrap().unwrap());
    });
    assert!(store.delete(&at("linear"), &[]).unwrap());
    run(&store, &legacy);
    assert_eq!(value(&store, "linear").unwrap(), None);
}

#[test]
fn a_value_entered_while_pending_wins_and_its_original_goes_unread() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear", "witness"]);
    legacy
        .denied
        .lock()
        .unwrap()
        .extend(["linear".to_string(), "witness".to_string()]);
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    store.put(write("linear", "entered"), &[GROUP]).unwrap();
    let entered = store.group_generation(GROUP).unwrap().unwrap();
    legacy.denied.lock().unwrap().clear();
    legacy.reads.lock().unwrap().clear();

    store
        .migrate(&BrokerKey::new(), &legacy, true, &Quiet)
        .unwrap();
    assert_eq!(value(&store, "linear").unwrap().as_deref(), Some("entered"));
    assert_eq!(store.group_generation(GROUP).unwrap(), Some(entered));
    assert!(legacy.reads.lock().unwrap().is_empty());
    assert!(legacy.left().is_empty());
}

#[test]
fn an_undecodable_value_needs_re_entry_and_keeps_its_original_until_then() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear"]);
    legacy
        .values
        .lock()
        .unwrap()
        .insert("linear".into(), "corrupt".into());
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    assert!(store.presence(&at("linear")).is_err());
    assert_eq!(legacy.left(), ["linear"]);
    assert!(!done(&store));

    store.put(write("linear", "entered"), &[]).unwrap();
    let reopened = fixture.open(&legacy);
    run(&reopened, &legacy);
    assert_eq!(
        value(&reopened, "linear").unwrap().as_deref(),
        Some("entered")
    );
    assert!(legacy.left().is_empty());
    assert!(done(&reopened));
}

#[test]
fn a_v2_store_opens_and_its_witness_gains_an_incarnation_on_the_next_change() {
    let fixture = Fixture::new();
    let legacy = Legacy::default();
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    store.put(write("linear", "kept"), &[GROUP]).unwrap();
    store.tamper_and_retag(|file| {
        file.version = 2;
        file.groups[0].incarnation = None;
    });
    let text = std::fs::read_to_string(store.path()).unwrap();
    assert!(text.contains("\nversion: 2\n"), "{text}");

    let reopened = fixture.open(&legacy);
    assert_eq!(value(&reopened, "linear").unwrap().as_deref(), Some("kept"));
    reopened.put(write("linear", "next"), &[GROUP]).unwrap();
    let group = reopened.group_generation(GROUP).unwrap().unwrap();
    assert_eq!(group.counter, 2);
    assert!(!group.incarnation.is_empty());
    let text = std::fs::read_to_string(reopened.path()).unwrap();
    assert!(text.contains("\nversion: 3\n"), "{text}");
}

#[test]
fn a_copying_source_leaves_every_original() {
    let fixture = Fixture::new();
    let legacy = Legacy {
        keeps: true,
        ..Legacy::holding(&["linear", "github"])
    };
    legacy.denied.lock().unwrap().insert("github".into());
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    store.delete(&at("github"), &[]).unwrap();

    legacy.denied.lock().unwrap().clear();
    let reopened = fixture.open(&legacy);
    run(&reopened, &legacy);
    assert_eq!(
        value(&reopened, "linear").unwrap().as_deref(),
        Some("value-of-linear")
    );
    assert_eq!(value(&reopened, "github").unwrap(), None);
    assert_eq!(legacy.left(), ["github", "linear"]);
    assert!(done(&reopened));
}

#[test]
fn a_conditional_write_refuses_a_rotated_deleted_or_recreated_slot() {
    let fixture = Fixture::new();
    let legacy = Legacy::default();
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    let first = store.put(write("linear", "one"), &[GROUP]).unwrap();
    let seen = Expected::from(&first);
    let second = store
        .put_if(write("linear", "two"), &[GROUP], &seen)
        .unwrap()
        .unwrap();
    assert!(store
        .put_if(write("linear", "stale"), &[GROUP], &seen)
        .unwrap()
        .is_none());
    store.delete(&at("linear"), &[GROUP]).unwrap();
    assert!(store
        .put_if(write("linear", "stale"), &[GROUP], &Expected::from(&second))
        .unwrap()
        .is_none());
    store.put(write("linear", "again"), &[GROUP]).unwrap();
    assert!(store
        .put_if(write("linear", "stale"), &[GROUP], &seen)
        .unwrap()
        .is_none());
    assert_eq!(value(&store, "linear").unwrap().as_deref(), Some("again"));
    assert_eq!(store.group_generation(GROUP).unwrap().unwrap().counter, 4);
}

#[test]
fn an_original_outlives_every_failed_read_back() {
    for owner in ["linear", "witness", "signed-out"] {
        for resumed in [false, true] {
            for damage in ["missing", "unreadable"] {
                let case = format!("{owner}, resumed: {resumed}, {damage}");
                let fixture = Fixture::new();
                let legacy = Legacy::holding(&[owner]);
                let store = fixture.open(&legacy);
                if resumed {
                    legacy.undeletable.lock().unwrap().insert(owner.into());
                    run(&store, &legacy);
                    legacy.undeletable.lock().unwrap().clear();
                }
                let undamaged = Arc::new(Mutex::new(Vec::new()));
                let fault = {
                    let (path, undamaged) = (store.path(), undamaged.clone());
                    let store = SealedFileStore {
                        shared: store.shared.clone(),
                    };
                    move || match damage {
                        "missing" => store.tamper_and_retag(|file| {
                            file.slots.clear();
                            file.groups.clear();
                            file.deleted.clear();
                        }),
                        _ => {
                            *undamaged.lock().unwrap() = std::fs::read(&path).unwrap();
                            std::fs::write(&path, "damaged").unwrap();
                        }
                    }
                };
                *store.shared.before_read_back.lock().unwrap() = Some(Box::new(fault));
                let _ = store.migrate(&BrokerKey::new(), &legacy, false, &Quiet);
                assert_eq!(legacy.left(), [owner], "{case}");
                match owner {
                    "witness" => assert!(store.group_generation(GROUP).is_err(), "{case}"),
                    _ => assert!(store.lookup(&at(owner)).is_err(), "{case}"),
                }

                if damage == "unreadable" {
                    std::fs::write(store.path(), &*undamaged.lock().unwrap()).unwrap();
                }
                store
                    .migrate(&BrokerKey::new(), &legacy, true, &Quiet)
                    .unwrap();
                assert!(legacy.left().is_empty(), "{case}");
                assert!(done(&store), "{case}");
                match owner {
                    "linear" => assert!(value(&store, owner).unwrap().is_some(), "{case}"),
                    _ => assert_eq!(
                        store.group_generation(GROUP).unwrap(),
                        Some(legacy_generation()),
                        "{case}"
                    ),
                }
            }
        }
    }
}

#[test]
fn an_original_that_leaves_its_slot_empty_is_not_read_again_after_a_restart() {
    for (owner, held) in [("signed-out", "tombstone"), ("linear", "expired")] {
        let fixture = Fixture::new();
        let legacy = Legacy::holding(&[owner]);
        legacy
            .values
            .lock()
            .unwrap()
            .insert(owner.into(), held.into());
        legacy.undeletable.lock().unwrap().insert(owner.into());
        run(&fixture.open(&legacy), &legacy);
        assert_eq!(legacy.left(), [owner]);

        legacy.denied.lock().unwrap().insert(owner.into());
        legacy.reads.lock().unwrap().clear();
        let reopened = fixture.open(&legacy);
        run(&reopened, &legacy);
        assert_eq!(reopened.lookup(&at(owner)).unwrap(), None, "{owner}");
        assert_eq!(legacy.left(), [owner]);

        legacy.undeletable.lock().unwrap().clear();
        let reopened = fixture.open(&legacy);
        run(&reopened, &legacy);
        assert_eq!(reopened.lookup(&at(owner)).unwrap(), None, "{owner}");
        assert_eq!(
            reopened.group_generation(GROUP).unwrap(),
            (owner == "signed-out").then(legacy_generation)
        );
        assert!(legacy.reads.lock().unwrap().is_empty(), "{owner}");
        assert!(legacy.left().is_empty(), "{owner}");
        assert!(done(&reopened), "{owner}");
    }
}

#[test]
fn a_blocked_listing_is_reported_while_it_waits() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear"]);
    let (answer, answered) = mpsc::channel();
    *legacy.list_waits.lock().unwrap() = Some(answered);
    let store = fixture.open(&legacy);
    let listing = || {
        store
            .outstanding()
            .unwrap()
            .iter()
            .any(|left| matches!(left.state, OutstandingState::Listing { .. }))
    };
    assert!(!listing());
    std::thread::scope(|scope| {
        scope.spawn(|| run(&store, &legacy));
        let started = std::time::Instant::now();
        while !listing() {
            assert!(started.elapsed() < Duration::from_secs(30));
            std::thread::yield_now();
        }
        assert!(value(&store, "linear").is_err());
        answer.send(()).unwrap();
    });
    assert!(done(&store));
    assert_eq!(store.outstanding().unwrap(), Vec::new());
}

#[test]
fn a_failed_source_is_retried_while_an_unrelated_one_waits_on_a_person() {
    for stage in ["list", "read"] {
        let fixture = Fixture::new();
        let legacy = Legacy::holding(&["linear"]);
        let accounts = Accounts {
            home: fixture.home.path().into(),
            damaged: AtomicBool::new(true),
            retired: AtomicBool::new(false),
        };
        let store = fixture.open(&legacy);
        store.govern(&[&accounts]);
        store
            .migrate(&BrokerKey::new(), &accounts, false, &Quiet)
            .unwrap();
        assert!(store.lookup(&account()).is_err(), "{stage}");
        accounts.damaged.store(false, Ordering::SeqCst);

        let (reading, _started) = mpsc::channel();
        let (answer, answered) = mpsc::channel();
        match stage {
            "list" => *legacy.list_waits.lock().unwrap() = Some(answered),
            _ => *legacy.read_waits.lock().unwrap() = Some((reading, answered)),
        }
        let entered = || match stage {
            "list" => legacy.lists.load(Ordering::SeqCst) == 1,
            _ => !legacy.reads.lock().unwrap().is_empty(),
        };
        let (finished, retried) = mpsc::channel();
        std::thread::scope(|threads| {
            threads.spawn(|| run(&store, &legacy));
            let started = std::time::Instant::now();
            while !entered() && started.elapsed() < Duration::from_secs(30) {
                std::thread::yield_now();
            }
            threads.spawn(|| {
                let moved = store.migrate(&BrokerKey::new(), &accounts, true, &Quiet);
                finished.send(moved).unwrap();
            });
            let retried = retried.recv_timeout(Duration::from_secs(30));
            let login = store.lookup(&account());
            let waiting = store.lookup(&at("linear"));
            // WHY: answered before anything is asserted, or a failure would leave the scope waiting.
            answer.send(()).unwrap();
            retried
                .expect("the retry finished while the other source waited")
                .unwrap();
            assert!(login.unwrap().is_some(), "{stage}");
            assert!(waiting.is_err(), "{stage}: still waiting, not absent");
        });

        assert!(accounts.retired.load(Ordering::SeqCst), "{stage}");
        assert_eq!(
            value(&store, "linear").unwrap().as_deref(),
            Some("value-of-linear"),
            "{stage}"
        );
        assert!(store.lookup(&account()).unwrap().is_some(), "{stage}");
        assert_eq!(
            store.group_generation(ACCOUNTS_GROUP).unwrap(),
            Some(legacy_generation()),
            "{stage}"
        );
        assert!(done(&store), "{stage}");
        assert_eq!(
            store.migration(ACCOUNTS).unwrap(),
            Some(MigrationState::Done),
            "{stage}"
        );
    }
}

#[test]
fn a_second_pass_over_one_source_waits_for_the_first() {
    let fixture = Fixture::new();
    let legacy = Legacy::holding(&["linear"]);
    let (reading, started) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    *legacy.read_waits.lock().unwrap() = Some((reading, resumed));
    let store = fixture.open(&legacy);
    let (finished, second) = mpsc::channel();
    std::thread::scope(|threads| {
        threads.spawn(|| run(&store, &legacy));
        started.recv().unwrap();
        threads.spawn(|| {
            run(&store, &legacy);
            finished.send(()).unwrap();
        });
        let early = second.recv_timeout(Duration::from_millis(500));
        let lists = legacy.lists.load(Ordering::SeqCst);
        resume.send(()).unwrap();
        assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
        assert_eq!(lists, 1);
    });
    assert_eq!(
        legacy.lists.load(Ordering::SeqCst),
        1,
        "the second pass finds the first one's work done"
    );
    assert_eq!(*legacy.reads.lock().unwrap(), ["linear"]);
    assert!(done(&store));
}

#[test]
fn a_copied_value_deleted_while_another_is_pending_stays_deleted() {
    let fixture = Fixture::new();
    let legacy = Legacy {
        keeps: true,
        ..Legacy::holding(&["linear", "github"])
    };
    legacy.denied.lock().unwrap().insert("github".into());
    let store = fixture.open(&legacy);
    run(&store, &legacy);
    assert!(value(&store, "linear").unwrap().is_some());
    assert!(store.delete(&at("linear"), &[]).unwrap());

    run(&store, &legacy);
    assert_eq!(value(&store, "linear").unwrap(), None);
    let reopened = fixture.open(&legacy);
    run(&reopened, &legacy);
    assert_eq!(value(&reopened, "linear").unwrap(), None);

    legacy.denied.lock().unwrap().clear();
    let reopened = fixture.open(&legacy);
    run(&reopened, &legacy);
    assert_eq!(value(&reopened, "linear").unwrap(), None);
    assert!(done(&reopened));
    assert_eq!(legacy.left(), ["github", "linear"]);
}
