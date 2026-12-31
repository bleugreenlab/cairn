use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::custody::adopting::AdoptingKeyFile;
use crate::custody::KeyFileCustody;

struct Home {
    root: tempfile::TempDir,
    slot: SecretRef,
    sealed: Vec<u8>,
}

impl Home {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let custody = Arc::new(KeyFileCustody::new(root.path().join("key/data.key")));
        let store = ready(&root.path().join("home"), custody);
        let slot = store
            .put(write(locator("linear", "KEY"), VALUE), &[])
            .unwrap()
            .slot_ref;
        let sealed = std::fs::read(store.path()).unwrap();
        Self { root, slot, sealed }
    }

    fn path(&self) -> PathBuf {
        self.root.path().join("home")
    }

    fn key(&self) -> PathBuf {
        self.root.path().join("key/data.key")
    }

    fn aside(&self) -> PathBuf {
        self.root.path().join("key/aside.key")
    }

    fn open(&self) -> SealedFileStore {
        SealedFileStore::open(
            self.path(),
            Arc::new(KeyFileCustody::new(self.key())),
            BOUND,
        )
    }

    fn assert_untouched(&self) {
        let names: Vec<_> = std::fs::read_dir(self.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with(SECRET_STORE_FILE))
            .collect();
        assert_eq!(names, [SECRET_STORE_FILE], "nothing was moved aside");
        assert_eq!(
            std::fs::read(self.path().join(SECRET_STORE_FILE)).unwrap(),
            self.sealed
        );
    }

    fn assert_opens(&self, store: &SealedFileStore) {
        let heard = Arc::new(AtomicUsize::new(0));
        let counted = heard.clone();
        store.set_health_listener(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(store.reopen_without_prompting(), Reopened::Open);
        assert_eq!(heard.load(Ordering::SeqCst), 1, "the opening is announced");
        assert_eq!(store.state(), StoreState::Ready);
        assert!(store.health().unwrap().released_at.is_some());
        assert_eq!(
            plaintext(store, &self.slot).unwrap().as_deref(),
            Some(VALUE)
        );
        self.assert_untouched();
    }
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn an_unreadable_key_file_opens_the_store_once_it_can_be_read() {
    let home = Home::new();
    set_mode(&home.key(), 0o644);
    let store = home.open();
    assert!(matches!(store.state(), StoreState::Locked(_)));
    assert_eq!(store.reopen_without_prompting(), Reopened::StillClosed);
    let refused = store.open_without_prompting().unwrap_err();
    assert!(refused.reason().contains("644"), "{refused}");

    set_mode(&home.key(), 0o600);
    home.assert_opens(&store);
}

#[test]
fn a_missing_key_file_opens_the_store_once_it_is_put_back() {
    let home = Home::new();
    std::fs::rename(home.key(), home.aside()).unwrap();
    let store = home.open();
    assert_eq!(store.state(), StoreState::KeyLost);
    assert_eq!(store.reopen_without_prompting(), Reopened::StillClosed);
    assert_eq!(store.state(), StoreState::KeyLost);
    assert!(!home.key().exists(), "no key is made");
    home.assert_untouched();

    std::fs::rename(home.aside(), home.key()).unwrap();
    home.assert_opens(&store);
}

#[test]
fn another_key_never_opens_the_store() {
    for lost in [true, false] {
        let home = Home::new();
        if lost {
            std::fs::rename(home.key(), home.aside()).unwrap();
        } else {
            set_mode(&home.key(), 0o644);
        }
        let store = home.open();
        let closed = store.state();
        assert_eq!(closed == StoreState::KeyLost, lost);

        let _ = std::fs::remove_file(home.key());
        KeyFileCustody::new(home.key())
            .create(&Dek::generate())
            .unwrap();
        assert_eq!(store.reopen_without_prompting(), Reopened::StillClosed);
        assert_eq!(store.state(), closed);
        home.assert_untouched();

        if lost {
            std::fs::rename(home.aside(), home.key()).unwrap();
            home.assert_opens(&store);
        }
    }
}

#[test]
fn a_damaged_or_missing_store_does_not_take_a_restored_key() {
    for damaged in [true, false] {
        let home = Home::new();
        std::fs::rename(home.key(), home.aside()).unwrap();
        let store = home.open();
        if damaged {
            std::fs::write(store.path(), "damaged").unwrap();
        } else {
            std::fs::remove_file(store.path()).unwrap();
        }
        std::fs::rename(home.aside(), home.key()).unwrap();
        assert_eq!(store.reopen_without_prompting(), Reopened::StillClosed);
        assert_eq!(store.state(), StoreState::KeyLost);
        assert_eq!(store.path().exists(), damaged, "no store is made");
    }
}

#[test]
fn a_locked_home_with_nothing_sealed_opens_empty_under_the_existing_key() {
    let home = Home::new();
    set_mode(&home.key(), 0o644);
    let fresh = home.root.path().join("fresh");
    let store = SealedFileStore::open(&fresh, Arc::new(KeyFileCustody::new(home.key())), BOUND);
    assert!(matches!(store.state(), StoreState::Locked(_)));
    set_mode(&home.key(), 0o600);
    assert_eq!(store.reopen_without_prompting(), Reopened::Open);
    assert_eq!(
        store.presence(&locator("linear", "KEY")).unwrap(),
        Presence::Absent
    );
    assert!(!store.path().exists(), "opening writes nothing");
}

#[test]
fn a_holder_that_can_prompt_is_read_only_when_asked_for() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::holding(Dek::generate()));
    custody.set_unavailable(Some("locked"));
    let store = SealedFileStore::open(home.path(), custody.clone(), BOUND);
    custody.set_unavailable(None);
    let asked = custody.loads();
    for _ in 0..3 {
        assert_eq!(store.reopen_without_prompting(), Reopened::NeedsPerson);
        assert!(store.open_without_prompting().is_err());
    }
    assert_eq!(custody.loads(), asked);
    assert!(matches!(store.state(), StoreState::Locked(_)));

    store.open_now().unwrap();
    assert_eq!(custody.loads(), asked + 1);
    assert_eq!(store.reopen_without_prompting(), Reopened::Open);
}

#[test]
fn an_adopting_holder_reads_its_file_and_never_the_keychain() {
    let home = Home::new();
    std::fs::rename(home.key(), home.aside()).unwrap();
    let keychain = Arc::new(MemoryCustody::holding(Dek::generate()));
    keychain.stall();
    let store = SealedFileStore::open(
        home.path(),
        Arc::new(AdoptingKeyFile::new(
            KeyFileCustody::new(home.key()),
            keychain.clone(),
        )),
        QUICK,
    );
    assert!(matches!(store.state(), StoreState::Locked(_)));
    assert_eq!(keychain.loads(), 1, "opening asks it once");
    assert_eq!(store.reopen_without_prompting(), Reopened::StillClosed);
    assert_eq!(keychain.loads(), 1);

    std::fs::rename(home.aside(), home.key()).unwrap();
    home.assert_opens(&store);
    assert_eq!(keychain.loads(), 1);

    keychain.set_unavailable(Some("denied"));
    keychain.release();
    until(|| !store.is_reading_key());
    assert_eq!(
        store.state(),
        StoreState::Ready,
        "a late answer from the prompt does not close it"
    );
}
