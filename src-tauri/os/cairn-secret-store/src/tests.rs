use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::identity::PrincipalRef;
use zeroize::Zeroizing;

use crate::custody::{KeyCustody, MemoryCustody};
use crate::*;

const QUICK: Duration = Duration::from_millis(100);
const BOUND: Duration = Duration::from_secs(10);
const VALUE: &str = "lin_api_7Qp2xVb9Kd4mWz8Rt3Ny";

fn machine() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "dev_test".into(),
    }
}

fn provenance() -> Provenance {
    Provenance {
        requester: None,
        supplier: Some(machine()),
        supplier_appearance: None,
        writer: machine(),
        supplied_at: 1_764_979_200,
        via: Via::Settings,
    }
}

fn locator(owner: &str, field: &str) -> Locator {
    Locator::new(Family::Mcp, Scope::Workspace, owner, field).unwrap()
}

fn write(locator: Locator, value: &str) -> SlotWrite {
    SlotWrite {
        locator,
        kind: SlotKind::Secret,
        label: "Linear API key".into(),
        provenance: provenance(),
        audience: None,
        value: SlotValue::single("value", Zeroizing::new(value.to_string())),
    }
}

fn ready(home: &std::path::Path, custody: Arc<dyn KeyCustody>) -> SealedFileStore {
    let store = SealedFileStore::open(home, custody, BOUND);
    assert_eq!(store.state(), StoreState::Ready);
    store
}

fn plaintext(store: &SealedFileStore, slot: &SecretRef) -> Result<Option<String>, Unavailable> {
    Ok(store
        .unseal_slot(&BrokerKey::new(), slot)?
        .map(|unsealed| unsealed.value.field("value").unwrap().to_string()))
}

// WHY: on a coarse-timestamp filesystem a same-length in-place write inside one
// tick keeps the cache stamp, so the mtime is moved forward.
fn edit_store_file(path: &std::path::Path, contents: &str) {
    let before = std::fs::metadata(path).unwrap().modified().unwrap();
    std::fs::write(path, contents).unwrap();
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(before + Duration::from_secs(1))
        .unwrap();
}

fn until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + BOUND;
    while !condition() {
        assert!(Instant::now() < deadline, "condition did not become true");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_value_round_trips_and_the_file_holds_no_plaintext() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let meta = store
        .put(write(locator("linear", "LINEAR_API_KEY"), VALUE), &[])
        .unwrap();

    assert_eq!(meta.generation, 1);
    assert_eq!(
        plaintext(&store, &meta.slot_ref).unwrap().as_deref(),
        Some(VALUE)
    );
    assert_eq!(
        store
            .presence(&locator("linear", "LINEAR_API_KEY"))
            .unwrap(),
        Presence::Present
    );
    assert_eq!(
        store.presence(&locator("linear", "OTHER")).unwrap(),
        Presence::Absent
    );
    let text = std::fs::read_to_string(store.path()).unwrap();
    assert!(!text.contains(VALUE));
    assert!(text.starts_with("# Cairn secret store."));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(store.path())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[test]
fn rotation_keeps_the_ref_and_recreation_mints_a_new_one() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let at = locator("linear", "LINEAR_API_KEY");
    let first = store.put(write(at.clone(), VALUE), &[]).unwrap();
    let rotated = store
        .put(write(at.clone(), "lin_api_rotated_9Xc4Vb7Nm2Qw"), &[])
        .unwrap();
    assert_eq!(rotated.slot_ref, first.slot_ref);
    assert_eq!(rotated.generation, 2);

    assert!(store.delete(&at, &[]).unwrap());
    assert_eq!(plaintext(&store, &first.slot_ref).unwrap(), None);
    let recreated = store.put(write(at, VALUE), &[]).unwrap();
    assert_ne!(recreated.slot_ref, first.slot_ref);
    assert_eq!(recreated.generation, 1);
}

#[test]
fn a_conditional_delete_removes_only_the_exact_version_it_names() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let at = locator("linear", "LINEAR_API_KEY");
    let group = "mcp/linear";
    let first = store.put(write(at.clone(), VALUE), &[group]).unwrap();
    let rotated = store
        .put(write(at.clone(), "lin_api_rotated_9Xc4Vb7Nm2Qw"), &[group])
        .unwrap();
    let before = std::fs::read(store.path()).unwrap();
    assert!(!store
        .delete_if(&at, &[group], &Expected::from(&first))
        .unwrap());
    assert_eq!(std::fs::read(store.path()).unwrap(), before);

    let counter = || store.group_generation(group).unwrap().unwrap().counter;
    let signed_in = counter();
    assert!(store
        .delete_if(&at, &[group], &Expected::from(&rotated))
        .unwrap());
    assert_eq!(store.lookup(&at).unwrap(), None);
    assert_eq!(counter(), signed_in + 1);

    let recreated = store.put(write(at.clone(), VALUE), &[]).unwrap();
    assert_eq!(recreated.generation, first.generation);
    assert!(!store.delete_if(&at, &[], &Expected::from(&first)).unwrap());
    assert_eq!(store.lookup(&at).unwrap(), Some(recreated));
}

struct Unretired;

impl LegacySource for Unretired {
    fn name(&self) -> &'static str {
        "the unretired file"
    }

    fn families(&self) -> &'static [Family] {
        &[Family::Mcp]
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        Ok(Listing::Entries(vec![LegacyEntry {
            id: "linear".into(),
            label: "linear".into(),
            targets: vec![Target::Slot(locator("linear", "KEY"))],
            unresolved: None,
        }]))
    }

    fn read(&self, _entry: &LegacyEntry) -> LegacyRead {
        LegacyRead::Value {
            slots: vec![write(locator("linear", "KEY"), VALUE)],
            groups: Vec::new(),
        }
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        moved
            .iter()
            .map(|_| Err("it could not be rewritten".into()))
            .collect()
    }
}

impl MigrationObserver for Unretired {
    fn sealing(&self, _write: &SlotWrite) {}
}

#[test]
fn a_conditional_delete_is_not_undone_by_an_original_that_remains() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let at = locator("linear", "KEY");
    let migrated = || {
        let store = ready(home.path(), custody.clone());
        store
            .migrate(&BrokerKey::new(), &Unretired, false, &Unretired)
            .unwrap();
        store
    };
    let store = migrated();
    let moved = store.lookup(&at).unwrap().expect("the original moved");
    assert!(store.delete_if(&at, &[], &Expected::from(&moved)).unwrap());
    assert_eq!(migrated().lookup(&at).unwrap(), None);
}

#[test]
fn a_replacement_preflight_tells_superseded_from_unavailable_and_changes_nothing() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let store = ready(home.path(), custody.clone());
    let at = locator("linear", "LINEAR_API_KEY");
    let first = Expected::from(&store.put(write(at.clone(), VALUE), &[]).unwrap());
    let held = Expected::from(&store.put(write(at.clone(), VALUE), &[]).unwrap());
    let before = std::fs::read_to_string(store.path()).unwrap();
    let entries = || std::fs::read_dir(home.path()).unwrap().count();
    let files = entries();

    assert!(store.ready_to_replace(&at, &held).unwrap());
    assert!(!store.ready_to_replace(&at, &first).unwrap());
    assert_eq!(std::fs::read_to_string(store.path()).unwrap(), before);
    assert_eq!(entries(), files, "the staged file is gone");

    custody.stall();
    let locked = SealedFileStore::open(home.path(), custody.clone(), QUICK);
    assert!(matches!(
        locked.ready_to_replace(&at, &held),
        Err(StoreError::Unavailable(_))
    ));
    custody.release();

    edit_store_file(&store.path(), "damaged");
    assert!(matches!(
        store.ready_to_replace(&at, &held),
        Err(StoreError::Unavailable(_))
    ));
    edit_store_file(&store.path(), &before);
    assert!(store.ready_to_replace(&at, &held).unwrap());
}

#[cfg(unix)]
#[test]
fn a_replacement_preflight_fails_when_the_home_cannot_take_a_new_file() {
    use std::os::unix::fs::PermissionsExt;

    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let at = locator("linear", "LINEAR_API_KEY");
    let held = Expected::from(&store.put(write(at.clone(), VALUE), &[]).unwrap());
    let allow = |mode| {
        std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(mode)).unwrap()
    };
    allow(0o555);
    let refused = store.ready_to_replace(&at, &held);
    let readable = plaintext(&store, &held.slot_ref);
    allow(0o755);
    assert!(matches!(refused, Err(StoreError::Write(_))), "{refused:?}");
    assert_eq!(readable.unwrap().as_deref(), Some(VALUE));
    assert!(store.ready_to_replace(&at, &held).unwrap());
}

#[test]
fn minted_refs_are_identity_credential_refs() {
    let minted = SecretRef::mint();
    assert!(minted.as_str().starts_with("secret-store/sl_"));
    assert_eq!(SecretRef::parse(minted.as_str()).unwrap(), minted);
    cairn_common::identity::CredentialRef::new(minted.as_str()).unwrap();
    for bad in [
        "secret-store/linear",
        "secret-store/sl_ABCDEF0123456789abcdef0123456789",
        "other/sl_0123456789abcdef0123456789abcdef",
    ] {
        assert!(SecretRef::parse(bad).is_err(), "{bad}");
    }
}

#[test]
fn ciphertext_moved_between_slots_does_not_open() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let a = store.put(write(locator("a", "KEY"), VALUE), &[]).unwrap();
    let b = store
        .put(write(locator("b", "KEY"), "other_value_5Tg8Hj2Kl9Mn"), &[])
        .unwrap();
    store.tamper_and_retag(|file| {
        let sealed = file.slots[0].sealed.clone();
        file.slots[1].sealed = sealed;
    });
    assert_eq!(
        plaintext(&store, &a.slot_ref).unwrap().as_deref(),
        Some(VALUE)
    );
    let moved = plaintext(&store, &b.slot_ref).unwrap_err();
    assert!(moved.reason().contains("does not open"), "{moved}");
    assert_eq!(store.health().unwrap().kind, HealthKind::Corrupt);
}

#[test]
fn any_metadata_edit_fails_the_manifest_and_is_never_read_as_empty() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    store
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap();
    let path = store.path();
    let text = std::fs::read_to_string(&path).unwrap();
    edit_store_file(&path, &text.replace("Linear API key", "Linear API kez"));

    let error = store.lookup(&locator("linear", "KEY")).unwrap_err();
    assert!(error.reason().contains("manifest"), "{error}");
    let health = store.health().unwrap();
    assert_eq!(health.kind, HealthKind::Corrupt);
    assert!(health.released_at.is_none());
    assert!(matches!(
        store.put(write(locator("x", "Y"), VALUE), &[]),
        Err(StoreError::Unavailable(_))
    ));

    edit_store_file(&path, &text);
    store.lookup(&locator("linear", "KEY")).unwrap();
    assert!(store.health().unwrap().released_at.is_some());
}

#[test]
fn an_unknown_format_or_version_refuses() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let path = store.path();
    let text = std::fs::read_to_string(&path).unwrap();

    edit_store_file(
        &path,
        &text.replace("version: 3", "version: 4\nnewField: true"),
    );
    let newer = store.lookup(&locator("a", "b")).unwrap_err();
    assert!(newer.reason().contains("version 4"), "{newer}");

    edit_store_file(
        &path,
        &text.replace("cairn-secret-store\n", "something-else\n"),
    );
    let foreign = store.lookup(&locator("a", "b")).unwrap_err();
    assert!(
        foreign.reason().contains("not a secret store file"),
        "{foreign}"
    );
}

#[test]
fn a_store_sealed_under_another_key_refuses() {
    let home = tempfile::tempdir().unwrap();
    ready(home.path(), Arc::new(MemoryCustody::new()))
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap();
    let other = ready(
        home.path(),
        Arc::new(MemoryCustody::holding(Dek::generate())),
    );
    let error = other.lookup(&locator("linear", "KEY")).unwrap_err();
    assert!(error.reason().contains("different data key"), "{error}");
}

#[test]
fn a_staged_write_that_never_landed_leaves_the_previous_store() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let store = ready(home.path(), custody.clone());
    let meta = store
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap();
    std::fs::write(home.path().join(".secrets.sealed.crash.tmp"), "garbage").unwrap();

    let reopened = ready(home.path(), custody);
    assert_eq!(
        plaintext(&reopened, &meta.slot_ref).unwrap().as_deref(),
        Some(VALUE)
    );
}

#[test]
fn concurrent_writers_in_separate_stores_lose_no_update() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    ready(home.path(), custody.clone());
    let writers: Vec<_> = (0..2)
        .map(|writer| {
            let home = home.path().to_path_buf();
            let custody = custody.clone();
            std::thread::spawn(move || {
                let store = SealedFileStore::open(home, custody, BOUND);
                for index in 0..15 {
                    store
                        .put(
                            write(locator(&format!("w{writer}"), &format!("K{index}")), VALUE),
                            &["g"],
                        )
                        .unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }
    let store = ready(home.path(), custody);
    assert_eq!(store.list(Family::Mcp, None).unwrap().len(), 30);
    assert_eq!(store.group_generation("g").unwrap().unwrap().counter, 30);
}

#[test]
fn another_stores_write_is_seen_on_the_next_read() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let writer = ready(home.path(), custody.clone());
    let reader = ready(home.path(), custody);
    let at = locator("linear", "KEY");
    assert_eq!(reader.presence(&at).unwrap(), Presence::Absent);

    writer.put(write(at.clone(), VALUE), &[]).unwrap();
    assert_eq!(reader.lookup(&at).unwrap().unwrap().generation, 1);
    writer.put(write(at.clone(), VALUE), &[]).unwrap();
    assert_eq!(reader.lookup(&at).unwrap().unwrap().generation, 2);
}

#[test]
fn witness_groups_move_with_the_write_and_never_reuse_a_generation() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let at = locator("linear", "KEY");
    let group = || store.group_generation("mcp/workspace/linear").unwrap();
    assert_eq!(group(), None);
    store
        .put(write(at.clone(), VALUE), &["mcp/workspace/linear"])
        .unwrap();
    let first = group().unwrap();
    assert_eq!(first.counter, 1);
    store.delete(&at, &["mcp/workspace/linear"]).unwrap();
    assert_eq!(group().unwrap().counter, 2);
    store
        .put(write(at, VALUE), &["mcp/workspace/linear"])
        .unwrap();
    let third = group().unwrap();
    assert_eq!((third.counter, third.incarnation), (3, first.incarnation));
    assert_eq!(
        store.ensure_group("mcp/workspace/linear").unwrap(),
        group().unwrap()
    );
}

#[test]
fn an_unrecoverable_slot_is_unavailable_never_absent() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let at = locator("linear", "KEY");
    let meta = store
        .write(|tx| {
            Ok(tx.put_unrecoverable(&at, SlotKind::Secret, "Linear API key".into(), provenance()))
        })
        .unwrap();
    let presence = store.presence(&at).unwrap_err();
    assert!(presence.reason().contains("entered again"), "{presence}");
    assert!(plaintext(&store, &meta.slot_ref).is_err());

    let entered = store.put(write(at.clone(), VALUE), &[]).unwrap();
    assert_eq!(entered.slot_ref, meta.slot_ref);
    assert_eq!(store.presence(&at).unwrap(), Presence::Present);
}

#[test]
fn migration_progress_is_recorded_in_the_store() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    assert_eq!(store.migration("keychain").unwrap(), None);
    store
        .write(|tx| {
            tx.set_migration("keychain", MigrationState::Done);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.migration("keychain").unwrap(),
        Some(MigrationState::Done)
    );
}

#[test]
fn a_stalled_key_read_is_a_locked_state_within_the_deadline_then_recovers() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::holding(Dek::generate()));
    custody.stall();
    let started = Instant::now();
    let store = SealedFileStore::open(home.path(), custody.clone(), QUICK);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "open must not hang"
    );
    assert!(matches!(store.state(), StoreState::Locked(_)));
    let health = store.health().unwrap();
    assert_eq!(health.kind, HealthKind::Locked);
    assert!(health.released_at.is_none());
    assert!(
        health.reason.contains("did not answer"),
        "{}",
        health.reason
    );

    let read = store.presence(&locator("linear", "KEY")).unwrap_err();
    assert!(read.reason().contains("did not answer"), "{read}");
    assert_eq!(custody.loads(), 1, "one read in flight, never a second");

    custody.release();
    until(|| store.state() == StoreState::Ready);
    assert!(store.health().unwrap().released_at.is_some());
    assert_eq!(
        store.presence(&locator("linear", "KEY")).unwrap(),
        Presence::Absent
    );
}

#[test]
fn an_unavailable_key_is_retried_and_never_answers_absent() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::holding(Dek::generate()));
    custody.set_unavailable(Some("keychain storage cannot be accessed"));
    let store = SealedFileStore::open(home.path(), custody.clone(), BOUND);
    assert!(matches!(store.state(), StoreState::Locked(_)));
    let read = store.presence(&locator("linear", "KEY")).unwrap_err();
    assert!(read.reason().contains("cannot be accessed"), "{read}");
    assert!(
        !store.path().exists(),
        "nothing is minted or written while locked"
    );
    assert_eq!(custody.creates(), 0);

    custody.set_unavailable(None);
    assert_eq!(
        store.presence(&locator("linear", "KEY")).unwrap(),
        Presence::Absent
    );
    assert_eq!(store.state(), StoreState::Ready);
}

#[test]
fn a_missing_key_beside_an_existing_store_is_lost_and_nothing_is_minted() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    ready(home.path(), custody.clone())
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap();
    let before = std::fs::read(home.path().join(SECRET_STORE_FILE)).unwrap();
    custody.forget();

    let store = SealedFileStore::open(home.path(), custody.clone(), BOUND);
    assert_eq!(store.state(), StoreState::KeyLost);
    assert_eq!(store.health().unwrap().kind, HealthKind::KeyLost);
    assert!(store.presence(&locator("linear", "KEY")).is_err());
    assert!(
        custody.key().is_none(),
        "no key is minted over an existing store"
    );
    assert_eq!(std::fs::read(store.path()).unwrap(), before);

    let orphan = store.reset_after_key_loss().unwrap();
    assert_eq!(
        std::fs::read(&orphan).unwrap(),
        before,
        "the old store is kept"
    );
    assert_eq!(store.state(), StoreState::Ready);
    assert!(store.health().unwrap().released_at.is_some());
    assert_eq!(
        store.presence(&locator("linear", "KEY")).unwrap(),
        Presence::Absent
    );
    assert!(
        store.reset_after_key_loss().is_err(),
        "reset refuses once ready"
    );
}

#[test]
fn processes_racing_a_first_run_land_on_one_key() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let openers: Vec<_> = (0..4)
        .map(|_| {
            let home = home.path().to_path_buf();
            let custody = custody.clone();
            std::thread::spawn(move || {
                let store = SealedFileStore::open(home, custody, BOUND);
                assert_eq!(store.state(), StoreState::Ready);
                store.key_id().unwrap()
            })
        })
        .collect();
    let ids: Vec<String> = openers.into_iter().map(|o| o.join().unwrap()).collect();
    assert!(ids.windows(2).all(|pair| pair[0] == pair[1]), "{ids:?}");
    assert_eq!(custody.creates(), 1);
}

#[test]
fn homes_sharing_a_key_holder_mint_one_key() {
    let homes = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let custody = Arc::new(MemoryCustody::new());
    custody.overwrite_slowly(Duration::from_millis(200));
    let openers: Vec<_> = homes
        .iter()
        .flat_map(|home| [home.path().to_path_buf(), home.path().to_path_buf()])
        .map(|home| {
            let custody = custody.clone();
            std::thread::spawn(move || {
                let store = SealedFileStore::open(home, custody, BOUND);
                assert_eq!(store.state(), StoreState::Ready);
                store.key_id().unwrap()
            })
        })
        .collect();
    let ids: Vec<String> = openers.into_iter().map(|o| o.join().unwrap()).collect();
    assert!(ids.windows(2).all(|pair| pair[0] == pair[1]), "{ids:?}");
    assert_eq!(custody.creates(), 1);
    for home in &homes {
        let reopened = ready(home.path(), custody.clone());
        reopened.lookup(&locator("a", "b")).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn a_store_path_that_is_a_link_is_refused_and_left_in_place() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let path = store.path();
    std::fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(home.path().join("missing-target"), &path).unwrap();

    let read = store.presence(&locator("linear", "KEY")).unwrap_err();
    assert!(read.reason().contains("symbolic link"), "{read}");
    assert!(store.group_generation("g").is_err());
    assert!(matches!(
        store.put(write(locator("linear", "KEY"), VALUE), &["g"]),
        Err(StoreError::Unavailable(_))
    ));
    assert!(std::fs::symlink_metadata(&path)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(store.health().unwrap().kind, HealthKind::Corrupt);
}

#[test]
fn health_changes_reach_the_listener() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::holding(Dek::generate()));
    custody.stall();
    let store = SealedFileStore::open(home.path(), custody.clone(), QUICK);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = calls.clone();
    store.set_health_listener(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    custody.release();
    until(|| calls.load(std::sync::atomic::Ordering::SeqCst) >= 1);
    assert!(store.health().unwrap().released_at.is_some());
}

#[cfg(unix)]
mod reopen;

mod access;

#[cfg(unix)]
mod key_file {
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::custody::{KeyFileCustody, KeyRead};

    #[test]
    fn creates_a_private_key_and_reads_it_back() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn").join("secret-store-dev.key");
        let custody = KeyFileCustody::new(&path);
        assert!(matches!(custody.load(), KeyRead::Absent));
        custody.create(&Dek::generate()).unwrap();
        assert!(matches!(custody.load(), KeyRead::Present(_)));
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().unwrap()), 0o700);
        assert!(
            custody.create(&Dek::generate()).is_err(),
            "an existing key is never replaced"
        );
    }

    #[test]
    fn refuses_a_key_other_users_can_reach() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn").join("secret-store-dev.key");
        let custody = KeyFileCustody::new(&path);
        custody.create(&Dek::generate()).unwrap();

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let KeyRead::Unavailable(reason) = custody.load() else {
            panic!("a world-readable key must be refused");
        };
        assert!(reason.contains("644"), "{reason}");

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(
            path.parent().unwrap(),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        assert!(matches!(custody.load(), KeyRead::Unavailable(_)));
    }

    #[test]
    fn refuses_a_symlinked_key() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("cairn");
        let real = KeyFileCustody::new(dir.join("real.key"));
        real.create(&Dek::generate()).unwrap();
        std::os::unix::fs::symlink(dir.join("real.key"), dir.join("secret-store-dev.key")).unwrap();
        assert!(matches!(
            KeyFileCustody::new(dir.join("secret-store-dev.key")).load(),
            KeyRead::Unavailable(_)
        ));
    }

    #[test]
    fn a_store_sealed_under_a_keychain_key_opens_after_the_key_moves_to_the_file() {
        use crate::custody::adopting::AdoptingKeyFile;

        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let keychain = Arc::new(MemoryCustody::new());
        let meta = ready(&home, keychain.clone())
            .put(write(locator("linear", "KEY"), VALUE), &[])
            .unwrap();

        let path = root.path().join("key/secret-store-dev.key");
        let moved = ready(
            &home,
            Arc::new(AdoptingKeyFile::new(
                KeyFileCustody::new(&path),
                keychain.clone(),
            )),
        );
        assert_eq!(
            plaintext(&moved, &meta.slot_ref).unwrap().as_deref(),
            Some(VALUE)
        );
        assert!(path.exists());
        assert_eq!(keychain.creates(), 1, "only the original mint");
    }

    #[test]
    fn backs_a_store_end_to_end() {
        let root = tempfile::tempdir().unwrap();
        let custody = Arc::new(KeyFileCustody::new(
            root.path().join("key/secret-store-dev.key"),
        ));
        let home = root.path().join("home");
        let meta = ready(&home, custody.clone())
            .put(write(locator("linear", "KEY"), VALUE), &[])
            .unwrap();
        let reopened = ready(&home, custody);
        assert_eq!(
            plaintext(&reopened, &meta.slot_ref).unwrap().as_deref(),
            Some(VALUE)
        );
    }
}
