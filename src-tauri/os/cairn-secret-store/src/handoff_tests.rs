use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_common::installation_move::{BoxOffer, KeyPacket, MoveBinding};

use crate::custody::{KeyCustody, MemoryCustody};
use crate::handoff::*;
use crate::restore::{open_backup, Unlock};
use crate::restore_tests::source;
use crate::*;

const BOUND: Duration = Duration::from_secs(10);

fn binding() -> MoveBinding {
    MoveBinding {
        move_id: "move-1".into(),
        installation_id: "dev_installation".into(),
        instance_id: "instance-1".into(),
    }
}

fn linear() -> Locator {
    Locator::new(Family::Mcp, Scope::Workspace, "linear", "KEY").unwrap()
}

fn offer(key: &RecipientKey) -> BoxOffer {
    BoxOffer {
        recipient_key: key.public().encode(),
        gui_certificate_pin: "pin".into(),
    }
}

fn release(store: &SealedFileStore, to: &RecipientKey) -> MovedStore {
    let offer = offer(to);
    store
        .seal_for_move(&offer, &offer.fingerprint(), &binding())
        .unwrap()
}

fn install(
    home: &Path,
    custody: &dyn KeyCustody,
    key: &RecipientKey,
    packet: &KeyPacket,
    store: &[u8],
) -> Result<InstalledStore, HandoffRefusal> {
    install_moved_store(home, custody, key, &binding(), packet, store)
}

#[test]
fn a_moved_store_keeps_its_bytes_generations_and_recovery_code() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (old, code, _) = source(a.path(), Arc::new(MemoryCustody::new()));
    let on_disk = std::fs::read(old.path()).unwrap();
    let before = old.lookup(&linear()).unwrap().unwrap();
    let key = RecipientKey::generate();
    let moved = release(&old, &key);
    assert_eq!(moved.store, on_disk);

    let custody = Arc::new(MemoryCustody::new());
    let installed = install(
        b.path(),
        custody.as_ref(),
        &key,
        &moved.packet,
        &moved.store,
    )
    .unwrap();
    assert!(!installed.key_was_held);
    assert_eq!(installed.slots, 2);

    let new = SealedFileStore::open(b.path(), custody, BOUND);
    assert_eq!(new.state(), StoreState::Ready);
    assert_eq!(std::fs::read(new.path()).unwrap(), on_disk);
    let after = new.lookup(&linear()).unwrap().unwrap();
    assert_eq!(after.slot_ref, before.slot_ref);
    assert_eq!(after.generation, before.generation);
    assert!(new
        .unseal_slot(&BrokerKey::new(), &after.slot_ref)
        .unwrap()
        .is_some());
    open_backup(
        &new.snapshot_bytes().unwrap(),
        &Unlock::recovery_code(&code).unwrap(),
    )
    .unwrap();
}

#[test]
fn the_packet_never_carries_the_key_in_the_clear() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let (store, _, _) = source(home.path(), custody.clone());
    let moved = release(&store, &RecipientKey::generate());
    let dek = custody.key().unwrap();
    let text = serde_json::to_string(&moved.packet).unwrap();
    let sealed = STANDARD.decode(&moved.packet.ciphertext).unwrap();
    assert!(!text.contains(&*dek.to_text()));
    assert!(!text.contains(&hex::encode(dek.bytes())));
    assert!(!sealed
        .windows(dek.bytes().len())
        .any(|window| window == dek.bytes()));
}

#[test]
fn the_key_is_released_only_to_the_approved_recipient() {
    let home = tempfile::tempdir().unwrap();
    let (store, _, _) = source(home.path(), Arc::new(MemoryCustody::new()));
    let approved = offer(&RecipientKey::generate());
    let another_key = offer(&RecipientKey::generate());
    let another_certificate = BoxOffer {
        gui_certificate_pin: "another pin".into(),
        ..approved.clone()
    };
    for offered in [another_key, another_certificate] {
        assert!(matches!(
            store.seal_for_move(&offered, &approved.fingerprint(), &binding()),
            Err(HandoffRefusal::RecipientNotApproved { .. })
        ));
    }
}

#[test]
fn every_install_refusal_leaves_the_home_and_holder_empty() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (old, _, _) = source(a.path(), Arc::new(MemoryCustody::new()));
    let key = RecipientKey::generate();
    let MovedStore { packet, store } = release(&old, &key);
    let custody = MemoryCustody::new();
    let refused = |key: &RecipientKey, packet: &KeyPacket, store: &[u8]| {
        let refusal = install(b.path(), &custody, key, packet, store).unwrap_err();
        assert!(!b.path().join(SECRET_STORE_FILE).exists());
        assert!(custody.key().is_none());
        refusal
    };

    assert!(matches!(
        refused(&RecipientKey::generate(), &packet, &store),
        HandoffRefusal::NotForThisMachine { .. }
    ));

    let mut changed = store.clone();
    changed.push(b'\n');
    assert_eq!(
        refused(&key, &packet, &changed),
        HandoffRefusal::StoreChanged
    );

    let mut replayed = packet.clone();
    replayed.binding.move_id = "move-0".into();
    assert_eq!(
        refused(&key, &replayed, &store),
        HandoffRefusal::AnotherMove
    );

    let mut epoch = packet.clone();
    epoch.epoch += 1;
    assert_eq!(refused(&key, &epoch, &store), HandoffRefusal::DoesNotOpen);

    let mut readdressed = packet.clone();
    let thief = RecipientKey::generate();
    readdressed.recipient_fingerprint = thief.public().fingerprint();
    assert_eq!(
        refused(&thief, &readdressed, &store),
        HandoffRefusal::DoesNotOpen
    );

    let mut version = packet.clone();
    version.version += 1;
    assert!(matches!(
        refused(&key, &version, &store),
        HandoffRefusal::Malformed(_)
    ));
}

#[test]
fn a_packet_relabelled_for_another_move_does_not_open_there() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (old, _, _) = source(a.path(), Arc::new(MemoryCustody::new()));
    let key = RecipientKey::generate();
    let MovedStore { mut packet, store } = release(&old, &key);
    let next = MoveBinding {
        move_id: "move-2".into(),
        ..binding()
    };
    packet.binding = next.clone();
    assert_eq!(
        install_moved_store(
            b.path(),
            &MemoryCustody::new(),
            &key,
            &next,
            &packet,
            &store
        ),
        Err(HandoffRefusal::DoesNotOpen)
    );
}

#[test]
fn an_interrupted_install_finishes_and_a_foreign_store_or_key_is_kept() {
    let a = tempfile::tempdir().unwrap();
    let (old, _, _) = source(a.path(), Arc::new(MemoryCustody::new()));
    let key = RecipientKey::generate();
    let MovedStore { packet, store } = release(&old, &key);

    let placed = tempfile::tempdir().unwrap();
    std::fs::write(placed.path().join(SECRET_STORE_FILE), &store).unwrap();
    let custody = MemoryCustody::new();
    assert!(
        !install(placed.path(), &custody, &key, &packet, &store)
            .unwrap()
            .key_was_held
    );
    assert!(
        install(placed.path(), &custody, &key, &packet, &store)
            .unwrap()
            .key_was_held
    );
    assert_eq!(custody.creates(), 1);

    let foreign = tempfile::tempdir().unwrap();
    let path = foreign.path().join(SECRET_STORE_FILE);
    std::fs::write(&path, "another store").unwrap();
    let empty = MemoryCustody::new();
    assert_eq!(
        install(foreign.path(), &empty, &key, &packet, &store),
        Err(HandoffRefusal::StoreExists)
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "another store");
    assert!(empty.key().is_none());

    let fresh = tempfile::tempdir().unwrap();
    let holding = MemoryCustody::holding(Dek::generate());
    assert_eq!(
        install(fresh.path(), &holding, &key, &packet, &store),
        Err(HandoffRefusal::AnotherKeyHeld)
    );
    assert!(!fresh.path().join(SECRET_STORE_FILE).exists());
}

#[cfg(unix)]
#[test]
fn a_key_file_install_sweeps_an_interrupted_staging() {
    use crate::custody::KeyFileCustody;
    use std::os::unix::fs::PermissionsExt;

    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (old, _, _) = source(a.path(), Arc::new(MemoryCustody::new()));
    let key = RecipientKey::generate();
    let MovedStore { packet, store } = release(&old, &key);

    let dir = b.path().join("config");
    let path = dir.join("secret-store-prod.key");
    let custody = KeyFileCustody::new(&path);
    custody.mint_lock().unwrap();
    let leftover = dir.join(".secret-store-prod.key.abandoned");
    let neighbour = dir.join(".secret-store-dev.key.staged");
    std::fs::write(&leftover, "half a key").unwrap();
    std::fs::write(&neighbour, "another store's key").unwrap();
    let home = b.path().join("home");
    install(&home, &custody, &key, &packet, &store).unwrap();
    assert!(!leftover.exists());
    for file in [path, home.join(SECRET_STORE_FILE)] {
        assert_eq!(
            std::fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    std::fs::write(&leftover, "half a key").unwrap();
    let opened = SealedFileStore::open(&home, Arc::new(custody), BOUND);
    assert_eq!(opened.state(), StoreState::Ready);
    assert!(!leftover.exists(), "a start sweeps it too");
    assert!(neighbour.exists(), "the dev store's staged key is not ours");
}

#[cfg(unix)]
#[test]
fn two_keys_in_one_directory_sweep_only_their_own_staging() {
    use crate::custody::private_file::PrivateFile;

    let root = tempfile::tempdir().unwrap();
    let names = [
        "secret-store-dev.key",
        "secret-store-prod.key",
        "move-recipient-dev.key",
        "move-recipient-prod.key",
    ];
    let dir = root.path().join("cairn");
    PrivateFile::new(dir.join(names[0])).ensure_dir().unwrap();
    let staged = names.map(|name| dir.join(format!(".{name}.staged")));
    for path in &staged {
        std::fs::write(path, "half a key").unwrap();
    }
    for (name, own) in names.iter().zip(&staged) {
        let file = PrivateFile::new(dir.join(name));
        assert_eq!(file.leftovers(), std::slice::from_ref(own));
    }

    RecipientKeyFile::new(dir.join(names[2])).create().unwrap();
    assert_eq!(
        staged.map(|path| path.exists()),
        [true, true, false, true],
        "only the dev recipient key's staging is swept"
    );
}

#[cfg(unix)]
#[test]
fn a_recipient_key_survives_a_restart_and_is_destroyed_once() {
    let root = tempfile::tempdir().unwrap();
    let file = RecipientKeyFile::new(root.path().join("cairn/move-recipient.key"));
    assert!(file.load().unwrap().is_none());
    let fingerprint = file.create().unwrap().public().fingerprint();
    assert_eq!(
        file.load().unwrap().unwrap().public().fingerprint(),
        fingerprint
    );
    assert!(file.create().is_err(), "a pending key is never replaced");
    file.destroy().unwrap();
    assert!(file.load().unwrap().is_none());
    file.destroy().unwrap();
}

#[test]
fn a_public_key_round_trips_as_text_and_refuses_anything_else() {
    let public = RecipientKey::generate().public();
    assert_eq!(RecipientPublicKey::parse(&public.encode()).unwrap(), public);
    assert!(RecipientPublicKey::parse("not a key").is_err());
    assert!(RecipientPublicKey::parse(&STANDARD.encode([7u8; 32])).is_err());
}
