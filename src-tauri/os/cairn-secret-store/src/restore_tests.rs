//! Escrow, backup and restore, end to end over temporary homes.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use zeroize::Zeroizing;

use crate::custody::{KeyCustody, KeyRead, MemoryCustody};
use crate::format::{self, GroupRecord, SlotRecord, StoreFile};
use crate::restore::{
    open_backup, RestoreKind, RestoreOptions, RestoreRefusal, Unlock, VerifiedBackup,
};
use crate::seal::Keys;
use crate::*;

const BOUND: Duration = Duration::from_secs(10);
const VALUE: &str = "lin_api_7Qp2xVb9Kd4mWz8Rt3Ny";
/// A device id that appears only in the sealed issuer of escrow records.
const ISSUER_DEVICE: &str = "dev_issuer_only_8f3k2q";
/// The fixture's data key. Pinned: the fixture below was sealed under it.
const FIXTURE_DEK: &[u8; 32] = b"cairn-secret-store-v1-fixture-!!";

fn machine() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "dev_test".into(),
    }
}

fn issuer() -> IssuedBy {
    let principal = PrincipalRef::Machine {
        device_id: ISSUER_DEVICE.into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1_764_979_200_000,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: ISSUER_DEVICE.into(),
        },
        verification,
        1_764_979_200_000,
        None,
    )
    .unwrap();
    IssuedBy {
        appearance: AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap(),
        principal,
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

fn locator(owner: &str) -> Locator {
    Locator::new(Family::Mcp, Scope::Workspace, owner, "KEY").unwrap()
}

fn put(store: &SealedFileStore, owner: &str, value: &str) -> SlotMeta {
    store
        .put(
            SlotWrite {
                locator: locator(owner),
                kind: SlotKind::Secret,
                label: format!("{owner} key"),
                provenance: provenance(),
                audience: None,
                value: SlotValue::single("value", Zeroizing::new(value.to_string())),
            },
            &["mcp/workspace/servers"],
        )
        .unwrap()
}

fn ready(home: &Path, custody: Arc<dyn KeyCustody>) -> SealedFileStore {
    let store = SealedFileStore::open(home, custody, BOUND);
    assert_eq!(store.state(), StoreState::Ready);
    store
}

fn value_of(store: &SealedFileStore, owner: &str) -> Option<String> {
    let meta = store.lookup(&locator(owner)).unwrap()?;
    store
        .unseal_slot(&BrokerKey::new(), &meta.slot_ref)
        .unwrap()
        .map(|unsealed| unsealed.value.field("value").unwrap().to_string())
}

fn code(text: &str) -> Unlock {
    Unlock::recovery_code(text).unwrap()
}

fn open(bytes: &[u8], text: &str) -> Result<VerifiedBackup, RestoreRefusal> {
    open_backup(bytes, &code(text))
}

/// A store with two secrets and a code; answers the code and a backup.
fn source(home: &Path, custody: Arc<dyn KeyCustody>) -> (SealedFileStore, String, Vec<u8>) {
    let store = ready(home, custody);
    put(&store, "linear", VALUE);
    put(&store, "github", "ghp_source_value_4Xk9");
    let code = store
        .issue_recovery_code(&issuer(), None)
        .unwrap()
        .display()
        .to_string();
    let backup = store.snapshot_bytes().unwrap();
    (store, code, backup)
}

fn replacing() -> RestoreOptions {
    RestoreOptions {
        replace_existing: true,
        ..RestoreOptions::default()
    }
}

/// The issue's acceptance test: a store, a code and a backup on one machine
/// become a working store on a fresh one whose holder minted its own key.
#[test]
fn a_backup_and_its_code_restore_onto_a_fresh_install() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (old, code, backup) = source(a.path(), Arc::new(MemoryCustody::new()));
    let old_meta = old.lookup(&locator("linear")).unwrap().unwrap();

    let fresh = ready(b.path(), Arc::new(MemoryCustody::new()));
    assert!(fresh.escrow_status().unwrap().recovery_code.is_none());
    let verified = open(&backup, &code).unwrap();
    assert_eq!(verified.slot_count(), 2);
    assert_eq!(verified.recorded_in_backup(), &issuer());
    let outcome = fresh.restore(verified, RestoreOptions::default()).unwrap();

    assert_eq!(
        outcome.kind,
        RestoreKind::Resealed {
            under_backup_key: false
        }
    );
    assert_eq!(outcome.recorded_in_backup, issuer());
    assert_eq!(value_of(&fresh, "linear").as_deref(), Some(VALUE));
    assert_eq!(
        value_of(&fresh, "github").as_deref(),
        Some("ghp_source_value_4Xk9")
    );
    let restored = fresh.lookup(&locator("linear")).unwrap().unwrap();
    assert_eq!(restored.slot_ref, old_meta.slot_ref, "refs are kept");
    assert_eq!(
        restored.provenance, old_meta.provenance,
        "provenance is kept"
    );
    assert!(restored.generation > old_meta.generation);
    // Sealed under this machine's key, so the old key's escrow is dropped,
    // which is what raises the "set up a recovery code" notice.
    assert!(!outcome.recovery_code_kept);
    assert!(fresh.escrow_status().unwrap().recovery_code.is_none());
    // Witness groups moved past both sides, so catalog bindings refresh.
    assert!(fresh.group_generation("mcp/workspace/servers").unwrap() > 2);
}

/// An empty holder takes the backup's own key, so its escrow stays good and
/// the same code opens the restored store's own file.
#[test]
fn an_empty_holder_takes_the_backups_key_and_keeps_its_escrow() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_, code, backup) = source(a.path(), Arc::new(MemoryCustody::new()));
    let custody = Arc::new(MemoryCustody::new());
    // A lost key beside a store of another key with a secret in it.
    put(
        &ready(b.path(), custody.clone()),
        "other",
        "other_value_2Hj8",
    );
    custody.forget();
    let lost = SealedFileStore::open(b.path(), custody.clone(), BOUND);
    assert_eq!(lost.state(), StoreState::KeyLost);
    let before = std::fs::read(lost.path()).unwrap();

    assert_eq!(
        lost.restore(open(&backup, &code).unwrap(), RestoreOptions::default())
            .unwrap_err(),
        RestoreRefusal::WouldReplace { count: Some(1) }
    );
    assert_eq!(std::fs::read(lost.path()).unwrap(), before);
    assert!(custody.key().is_none());

    let outcome = lost
        .restore(open(&backup, &code).unwrap(), replacing())
        .unwrap();
    assert_eq!(
        outcome.kind,
        RestoreKind::Resealed {
            under_backup_key: true
        }
    );
    assert_eq!(
        std::fs::read(outcome.replaced.unwrap()).unwrap(),
        before,
        "the replaced store is kept"
    );
    assert_eq!(lost.state(), StoreState::Ready);
    assert!(lost.health().unwrap().released_at.is_some());
    assert_eq!(value_of(&lost, "linear").as_deref(), Some(VALUE));
    assert_eq!(
        Keys::derive(&custody.key().unwrap()).key_id,
        open(&backup, &code).unwrap().key_id()
    );
    assert!(outcome.recovery_code_kept);
    open(&lost.snapshot_bytes().unwrap(), &code).unwrap();
}

/// A lost key restored for the very file on disk: the key is installed and
/// the file kept byte for byte, generations and escrow included.
#[test]
fn a_lost_key_is_installed_for_the_local_file_unchanged() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let (store, code, _) = source(home.path(), custody.clone());
    let generation = store
        .lookup(&locator("linear"))
        .unwrap()
        .unwrap()
        .generation;
    drop(store);
    custody.forget();
    let lost = SealedFileStore::open(home.path(), custody, BOUND);
    assert_eq!(lost.state(), StoreState::KeyLost);
    let on_disk = std::fs::read(lost.path()).unwrap();

    let outcome = lost
        .restore(open(&on_disk, &code).unwrap(), RestoreOptions::default())
        .unwrap();
    assert_eq!(outcome.kind, RestoreKind::KeyInstalled);
    assert_eq!(lost.state(), StoreState::Ready);
    assert_eq!(std::fs::read(lost.path()).unwrap(), on_disk);
    assert_eq!(value_of(&lost, "linear").as_deref(), Some(VALUE));
    assert_eq!(
        lost.lookup(&locator("linear")).unwrap().unwrap().generation,
        generation
    );
    assert!(lost.escrow_status().unwrap().recovery_code.is_some());
}

/// Section 5a (a): an older backup on the same install lands above every
/// generation the install has seen, so a grant at the newer generation does
/// not match a restored value, and the next supply does not reuse it.
#[test]
fn an_older_backup_never_lands_on_a_granted_generation() {
    let home = tempfile::tempdir().unwrap();
    let (store, code, older) = source(home.path(), Arc::new(MemoryCustody::new()));
    let rotated = put(&store, "linear", "lin_api_rotated_value_9Xc4");
    let granted = rotated.generation;

    let stale = store
        .restore(open(&older, &code).unwrap(), replacing())
        .unwrap_err();
    assert!(matches!(stale, RestoreRefusal::Stale { .. }), "{stale}");
    let outcome = store
        .restore(
            open(&older, &code).unwrap(),
            RestoreOptions {
                allow_older: true,
                replace_existing: true,
                grant_generations: BTreeMap::from([(
                    rotated.slot_ref.as_str().to_string(),
                    granted,
                )]),
            },
        )
        .unwrap();
    assert!(outcome.recovery_code_kept, "same key: escrow stays");
    let restored = store.lookup(&locator("linear")).unwrap().unwrap();
    assert_eq!(value_of(&store, "linear").as_deref(), Some(VALUE));
    assert!(restored.generation > granted, "{}", restored.generation);
    let next = put(&store, "linear", "lin_api_next_value_3Fd7");
    assert_ne!(next.generation, granted);
    assert!(next.generation > granted);
}

/// Section 5a (b) and (c): a grant's generation, from the database, lifts a
/// restored slot above it even where nothing in either file shows it.
#[test]
fn a_grant_generation_lifts_the_restored_slot_ready_or_key_lost() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (old, code, backup) = source(a.path(), Arc::new(MemoryCustody::new()));
    let slot = old.lookup(&locator("linear")).unwrap().unwrap();
    let grants = BTreeMap::from([(slot.slot_ref.as_str().to_string(), 41)]);

    let fresh = ready(b.path(), Arc::new(MemoryCustody::new()));
    put(&fresh, "unrelated", "unrelated_value_6Gh1");
    fresh
        .restore(
            open(&backup, &code).unwrap(),
            RestoreOptions {
                replace_existing: true,
                grant_generations: grants.clone(),
                ..RestoreOptions::default()
            },
        )
        .unwrap();
    assert_eq!(
        fresh
            .lookup(&locator("linear"))
            .unwrap()
            .unwrap()
            .generation,
        42
    );

    let c = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    put(&ready(c.path(), custody.clone()), "x", "x_value_8Jk2");
    custody.forget();
    let lost = SealedFileStore::open(c.path(), custody, BOUND);
    lost.restore(
        open(&backup, &code).unwrap(),
        RestoreOptions {
            replace_existing: true,
            grant_generations: grants,
            ..RestoreOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        lost.lookup(&locator("linear")).unwrap().unwrap().generation,
        42
    );
}

#[test]
fn a_reissued_code_opens_only_backups_sealed_after_it() {
    let home = tempfile::tempdir().unwrap();
    let (store, first, before) = source(home.path(), Arc::new(MemoryCustody::new()));
    let first_id = code_id(&first);
    let second = store
        .issue_recovery_code(&issuer(), Some(&first_id))
        .unwrap()
        .display()
        .to_string();
    let after = store.snapshot_bytes().unwrap();

    open(&before, &first).unwrap();
    open(&after, &second).unwrap();
    let refused = open(&after, &first).unwrap_err();
    let RestoreRefusal::CodeNotForThisBackup {
        entered, expected, ..
    } = &refused
    else {
        panic!("{refused}");
    };
    assert_eq!(entered, &code_id(&first));
    assert_eq!(expected, &code_id(&second));
    assert!(
        refused.to_string().contains("use the older code"),
        "{refused}"
    );
    assert!(matches!(
        open(&before, &second).unwrap_err(),
        RestoreRefusal::CodeNotForThisBackup { .. }
    ));
    assert_eq!(
        store
            .escrow_status()
            .unwrap()
            .recovery_code
            .unwrap()
            .code_id,
        code_id(&second)
    );
}

/// Two issuances asked for against the same current code: the one that lands
/// first wins, and the late one (a timed-out invoke the runner still ran) is
/// refused, so the code on screen still opens the store.
#[test]
fn a_late_issuance_never_replaces_a_newer_code() {
    let home = tempfile::tempdir().unwrap();
    let (store, first, _) = source(home.path(), Arc::new(MemoryCustody::new()));
    let seen = code_id(&first);
    let b = store
        .issue_recovery_code(&issuer(), Some(&seen))
        .unwrap()
        .display()
        .to_string();
    let before = std::fs::read(store.path()).unwrap();

    let late = store
        .issue_recovery_code(&issuer(), Some(&seen))
        .err()
        .unwrap();
    assert!(late.to_string().contains("changed since"), "{late}");
    assert_eq!(
        std::fs::read(store.path()).unwrap(),
        before,
        "nothing written"
    );
    open(&store.snapshot_bytes().unwrap(), &b).unwrap();
    assert_eq!(
        store
            .escrow_status()
            .unwrap()
            .recovery_code
            .unwrap()
            .code_id,
        code_id(&b)
    );
    // Expecting no code where one exists is refused the same way.
    assert!(store.issue_recovery_code(&issuer(), None).is_err());
}

fn code_id(text: &str) -> String {
    recovery::parse(text).unwrap().code_id()
}

/// A copied backup names nobody: the issuer is sealed.
#[test]
fn a_backup_carries_no_issuer_in_the_clear() {
    let home = tempfile::tempdir().unwrap();
    let (_, code, backup) = source(home.path(), Arc::new(MemoryCustody::new()));
    let text = String::from_utf8(backup.clone()).unwrap();
    for needle in [
        ISSUER_DEVICE,
        "desktop_operator_credential",
        "authenticated_desktop",
    ] {
        assert!(!text.contains(needle), "{needle} is in the clear");
    }
    assert!(!text.contains(&code), "the code is never written");
    assert_eq!(
        open(&backup, &code).unwrap().recorded_in_backup(),
        &issuer()
    );
}

/// Each refusal names its reason and leaves the local store and its holder
/// exactly as they were.
#[test]
fn every_refusal_changes_nothing_local() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_, code, backup) = source(a.path(), Arc::new(MemoryCustody::new()));
    let (_, other_code, _) = source(
        tempfile::tempdir().unwrap().path(),
        Arc::new(MemoryCustody::new()),
    );
    let custody = Arc::new(MemoryCustody::new());
    let local = ready(b.path(), custody.clone());
    put(&local, "mine", "mine_value_1Qw3");
    let file_before = std::fs::read(local.path()).unwrap();
    let key_before = custody.key().unwrap().bytes().to_vec();
    let unchanged = || {
        assert_eq!(std::fs::read(local.path()).unwrap(), file_before);
        assert_eq!(custody.key().unwrap().bytes().to_vec(), key_before);
    };

    let text = String::from_utf8(backup.clone()).unwrap();
    let flip = |field: &str| -> Vec<u8> {
        let at = text.find(field).unwrap() + field.len() + 10;
        let mut bytes = text.clone().into_bytes();
        bytes[at] = if bytes[at] == b'A' { b'B' } else { b'A' };
        bytes
    };
    let corrupt = |bytes: &[u8], detail: &str| {
        match open(bytes, &code).unwrap_err() {
            RestoreRefusal::Corrupt(found) => assert!(found.contains(detail), "{found}"),
            other => panic!("{other}"),
        }
        unchanged();
    };
    corrupt(&flip("sealed: "), "altered or truncated");
    corrupt(&flip("manifest: "), "altered or truncated");
    corrupt(&flip("wrapped: "), "escrow record was altered");
    corrupt(&text.as_bytes()[..text.len() * 3 / 4], "");
    assert_eq!(
        open(b"key: [unclosed", &code).unwrap_err(),
        RestoreRefusal::NotAStore
    );
    assert_eq!(
        open(
            &text.replace("version: 2", "version: 9").into_bytes(),
            &code
        )
        .unwrap_err(),
        RestoreRefusal::UnknownVersion { version: 9 }
    );

    assert!(matches!(
        open(&backup, &other_code).unwrap_err(),
        RestoreRefusal::CodeNotForThisBackup { .. }
    ));
    let mut typo: Vec<char> = code.chars().collect();
    let at = "CAIRN1-00000-00".len();
    typo[at] = if typo[at] == 'X' { 'Y' } else { 'X' };
    let typo: String = typo.into_iter().collect();
    assert!(matches!(
        Unlock::recovery_code(&typo).err(),
        Some(RestoreRefusal::Code(recovery::CodeError::Mistyped {
            group: 2
        }))
    ));

    let bare = tempfile::tempdir().unwrap();
    let never = ready(bare.path(), Arc::new(MemoryCustody::new()));
    put(&never, "linear", VALUE);
    assert_eq!(
        open(&never.snapshot_bytes().unwrap(), &code).unwrap_err(),
        RestoreRefusal::NoEscrow {
            kind: EscrowKind::RecoveryCode
        }
    );

    assert_eq!(
        local
            .restore(open(&backup, &code).unwrap(), RestoreOptions::default())
            .unwrap_err(),
        RestoreRefusal::WouldReplace { count: Some(1) }
    );
    unchanged();
}

/// A stale backup by the local copy's epoch, refused until the operator says
/// to restore it anyway.
#[test]
fn a_stale_backup_is_refused_until_allowed() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let (store, code, older) = source(home.path(), custody.clone());
    put(&store, "later", "later_value_5Rt6");
    let before = std::fs::read(store.path()).unwrap();
    let refused = store
        .restore(open(&older, &code).unwrap(), replacing())
        .unwrap_err();
    let RestoreRefusal::Stale {
        this_epoch,
        newer_epoch,
        ..
    } = refused
    else {
        panic!("{refused}");
    };
    assert!(newer_epoch > this_epoch);
    assert_eq!(std::fs::read(store.path()).unwrap(), before);

    store
        .restore(
            open(&older, &code).unwrap(),
            RestoreOptions {
                allow_older: true,
                replace_existing: true,
                ..RestoreOptions::default()
            },
        )
        .unwrap();
    assert_eq!(value_of(&store, "later"), None);
    assert_eq!(value_of(&store, "linear").as_deref(), Some(VALUE));
}

/// A lost key's file is read without authentication, so its counters can be
/// anything. One at its maximum is refused, never wrapped below a grant, and
/// nothing local changes.
#[test]
fn altered_local_counters_at_their_maximum_are_refused_not_wrapped() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_, code, backup) = source(a.path(), Arc::new(MemoryCustody::new()));
    let custody = Arc::new(MemoryCustody::new());
    let mine = ready(b.path(), custody.clone());
    put(&mine, "linear", "local_value_7Yu2");
    drop(mine);
    custody.forget();
    let path = b.path().join(SECRET_STORE_FILE);
    let original = std::fs::read_to_string(&path).unwrap();
    let epoch_line = original
        .lines()
        .find(|line| line.starts_with("epoch: "))
        .unwrap()
        .to_string();
    const MAX: &str = "18446744073709551615";
    for altered in [
        // The slot's generation (its record, not its group's).
        original.replacen(
            "generation: 1\n  state",
            &format!("generation: {MAX}\n  state"),
            1,
        ),
        original.replacen(&epoch_line, &format!("epoch: {MAX}"), 1),
    ] {
        assert_ne!(altered, original);
        std::fs::write(&path, &altered).unwrap();
        let lost = SealedFileStore::open(b.path(), custody.clone(), BOUND);
        assert_eq!(lost.state(), StoreState::KeyLost);
        assert_eq!(
            lost.restore(open(&backup, &code).unwrap(), replacing())
                .unwrap_err(),
            RestoreRefusal::CountersExhausted
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), altered);
        assert!(custody.key().is_none());
    }
}

#[test]
fn a_damaged_live_file_is_never_snapshotted() {
    let home = tempfile::tempdir().unwrap();
    let (store, _, _) = source(home.path(), Arc::new(MemoryCustody::new()));
    let text = std::fs::read_to_string(store.path()).unwrap();
    std::fs::write(store.path(), text.replace("linear key", "linear kez")).unwrap();
    let refused = store.snapshot_bytes().unwrap_err();
    assert!(refused.reason().contains("manifest"), "{refused}");
}

#[test]
fn every_put_raises_a_high_water_mark_that_outlives_the_slot() {
    let home = tempfile::tempdir().unwrap();
    let store = ready(home.path(), Arc::new(MemoryCustody::new()));
    let first = put(&store, "linear", VALUE);
    put(&store, "linear", VALUE);
    store.delete(&locator("linear"), &[]).unwrap();
    let text = std::fs::read_to_string(store.path()).unwrap();
    let file = format::parse(&text).unwrap();
    assert_eq!(
        file.highest_generation(&first.slot_ref, &locator("linear")),
        2
    );
    assert!(file.written_at.is_some());
}

/// A store written by a v1 build reads, and the next write emits v2 with the
/// old values still opening. Pinned bytes: the v1 layout is what is on disk
/// on every install that ran a v1 build.
#[test]
fn a_v1_store_reads_and_is_upgraded_on_the_next_write() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join(SECRET_STORE_FILE), V1_FIXTURE).unwrap();
    let custody = Arc::new(MemoryCustody::holding(
        Dek::from_bytes(FIXTURE_DEK).unwrap(),
    ));
    let store = ready(home.path(), custody);
    assert_eq!(value_of(&store, "linear").as_deref(), Some(VALUE));
    assert_eq!(store.group_generation("mcp/workspace/linear").unwrap(), 2);
    let status = store.escrow_status().unwrap();
    assert_eq!((status.epoch, status.written_at), (3, None));

    store.issue_recovery_code(&issuer(), None).unwrap();
    let text = std::fs::read_to_string(store.path()).unwrap();
    assert!(text.contains("\nversion: 2\n"), "{text}");
    assert!(text.contains("cairn-secret-store v2"));
    assert_eq!(value_of(&store, "linear").as_deref(), Some(VALUE));
    assert_eq!(
        store
            .lookup(&locator("linear"))
            .unwrap()
            .unwrap()
            .generation,
        2
    );
}

const V1_FIXTURE: &str = r"# Cairn secret store. Sealed; do not edit. Requires a Cairn build that knows format cairn-secret-store v1.
format: cairn-secret-store
version: 1
keyId: k_897b7544ff7352847f447b4d56b47f0a
epoch: 3
migrations: {}
cleanupPending: []
groups:
- group: mcp/workspace/linear
  generation: 2
slots:
- ref: secret-store/sl_0123456789abcdef0123456789abcdef
  family: mcp
  scope: workspace
  owner: linear
  field: KEY
  kind: secret
  generation: 2
  state: present
  label: linear key
  provenance:
    supplier:
      kind: machine
      device_id: dev_test
    writer:
      kind: machine
      device_id: dev_test
    suppliedAt: 1764979200
    via: settings
  sealed: a8EWIYBVqXXO3PJZCOikt3X8P8tDFrHNbsXavPyazDfcnzuZy5vkt5qi3hmjGA5HUXfCDuW5nthGNuQZe430c3RNePS+yIP7OLT+d8dsSVs=
manifest: 1lHCIM+7cwm7FKdOluNzysHQZTzaQGT1dKbQx+wJScRbXY+vU7wltQ==
";

/// Writes the v1 fixture's layout. Kept to document how it was made, not
/// run: the pinned bytes are the point.
#[test]
#[ignore]
fn print_v1_fixture() {
    let keys = Keys::derive(&Dek::from_bytes(FIXTURE_DEK).unwrap());
    let mut file = StoreFile::empty(&keys.key_id);
    file.version = 1;
    file.epoch = 3;
    let mut slot = SlotRecord {
        slot_ref: SecretRef::parse("secret-store/sl_0123456789abcdef0123456789abcdef").unwrap(),
        family: Family::Mcp,
        scope: Scope::Workspace,
        owner: "linear".into(),
        field: "KEY".into(),
        kind: SlotKind::Secret,
        generation: 2,
        state: SlotState::Present,
        label: "linear key".into(),
        provenance: provenance(),
        audience: None,
        sealed: None,
    };
    let value = SlotValue::single("value", Zeroizing::new(VALUE.to_string()));
    slot.sealed = Some(keys.seal_value(&format::value_aad(&keys.key_id, &slot), &value.encode()));
    file.slots.push(slot);
    file.groups.push(GroupRecord {
        group: "mcp/workspace/linear".into(),
        generation: 2,
    });
    file.manifest = keys.manifest_tag(&format::manifest_aad(&file));
    print!(
        "{}",
        format::render(&file).unwrap().replace(
            "format cairn-secret-store v2",
            "format cairn-secret-store v1"
        )
    );
}

#[allow(dead_code)]
fn holder_is_empty(custody: &MemoryCustody) -> bool {
    matches!(custody.load(), KeyRead::Absent)
}
