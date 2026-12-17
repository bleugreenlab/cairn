//! A key file that takes over a key the keychain already holds: macOS dev
//! mode's custody.
//!
//! macOS kept the dev data key in the login keychain until dev mode moved to a
//! key file. A machine with a dev store sealed under that key must keep it, so
//! an absent file is not yet an absent key: the keychain is read once (its
//! last prompt), the key is written to the file, and every later load answers
//! from the file alone. The keychain item is left where it is and never read
//! again once the file exists.
//!
//! No mint lock is taken here. `load` cannot take it: the store calls `load`
//! both without the lease (the first read at startup) and while holding it
//! (`first_run`, reset, restore), and the lease is not reentrant. Two homes
//! moving the key at once are safe without it: each stages the key in a file
//! that is `0600` from creation, syncs it, and places it with a no-clobber
//! rename, so the first one lands and every other's placement fails and it
//! reloads the winner's file. Every adopter writes the same key, read from one
//! keychain item, and a key is minted only after both holders answered absent.
//!
//! A dev build from before this custody still reads and mints in the keychain
//! item, so the item must stay while any such build is launched: deleted, an
//! old build on a fresh home would mint a second key there.

use std::sync::Arc;

use super::{KeyCustody, KeyFileCustody, KeyRead};
use crate::seal::Dek;

pub struct AdoptingKeyFile {
    file: KeyFileCustody,
    keychain: Arc<dyn KeyCustody>,
}

impl AdoptingKeyFile {
    pub fn new(file: KeyFileCustody, keychain: Arc<dyn KeyCustody>) -> Self {
        Self { file, keychain }
    }
}

impl KeyCustody for AdoptingKeyFile {
    fn describe(&self) -> String {
        self.file.describe()
    }

    fn load(&self) -> KeyRead {
        match self.file.load() {
            KeyRead::Absent => {}
            read => return read,
        }
        let dek = match self.keychain.load() {
            KeyRead::Present(dek) => dek,
            // In neither holder: a first run.
            KeyRead::Absent => return KeyRead::Absent,
            // Never a first run: the keychain may hold the key of an existing
            // store, and minting would orphan it.
            KeyRead::Unavailable(reason) => {
                return KeyRead::Unavailable(format!(
                "it is not in the file yet, and {} it would be moved from cannot be read: {reason}",
                self.keychain.describe()
            ))
            }
        };
        if let Err(error) = self.file.create(&dek) {
            return match self.file.load() {
                // Another home moved it first.
                KeyRead::Present(dek) => KeyRead::Present(dek),
                // The key is readable, so the store opens; the next launch
                // reads the keychain (and prompts) again.
                _ => {
                    log::warn!(
                        "the secret store data key was read from {} but could not be moved to {}: {error}",
                        self.keychain.describe(),
                        self.file.describe()
                    );
                    KeyRead::Present(dek)
                }
            };
        }
        log::info!(
            "moved the secret store data key from {} to {}",
            self.keychain.describe(),
            self.file.describe()
        );
        self.file.load()
    }

    fn create(&self, dek: &Dek) -> Result<(), String> {
        self.file.create(dek)
    }

    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String> {
        self.file.mint_lock()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::custody::MemoryCustody;
    use crate::seal::Keys;

    fn key_id(read: KeyRead) -> String {
        match read {
            KeyRead::Present(dek) => Keys::derive(&dek).key_id,
            other => panic!("expected a key, got {other:?}"),
        }
    }

    #[test]
    fn a_keychain_key_moves_to_the_file_with_one_keychain_read() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn/secret-store-dev.key");
        let dek = Dek::generate();
        let keychain = Arc::new(MemoryCustody::holding(dek.clone()));

        let first = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain.clone());
        assert_eq!(key_id(first.load()), Keys::derive(&dek).key_id);
        assert_eq!(
            key_id(KeyFileCustody::new(&path).load()),
            Keys::derive(&dek).key_id,
            "the file now holds the keychain's key"
        );

        let later = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain.clone());
        assert_eq!(key_id(later.load()), Keys::derive(&dek).key_id);
        assert_eq!(keychain.loads(), 1, "the keychain is read only to move it");
        assert!(
            keychain.key().is_some(),
            "the keychain item is left in place"
        );
    }

    #[test]
    fn an_unreadable_keychain_is_never_a_first_run() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn/secret-store-dev.key");
        let keychain = Arc::new(MemoryCustody::holding(Dek::generate()));
        keychain.set_unavailable(Some("access denied"));

        let custody = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain);
        assert!(matches!(custody.load(), KeyRead::Unavailable(_)));
        assert!(!path.exists());
    }

    #[test]
    fn a_key_that_cannot_be_written_to_the_file_is_still_used_and_never_reminted() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("cairn");
        std::fs::create_dir(&dir).unwrap();
        // Reachable by others, so the key file refuses to place a key here.
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = dir.join("secret-store-dev.key");
        let dek = Dek::generate();
        let keychain = Arc::new(MemoryCustody::holding(dek.clone()));

        let custody = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain.clone());
        assert_eq!(key_id(custody.load()), Keys::derive(&dek).key_id);
        assert!(!path.exists());
        assert_eq!(keychain.creates(), 0);
    }

    #[test]
    fn an_unusable_file_answers_before_the_keychain_is_read() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn/secret-store-dev.key");
        let keychain = Arc::new(MemoryCustody::holding(Dek::generate()));
        KeyFileCustody::new(&path).create(&Dek::generate()).unwrap();

        std::fs::write(&path, "not a key").unwrap();
        let malformed = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain.clone());
        assert!(matches!(malformed.load(), KeyRead::Unavailable(_)));

        KeyFileCustody::new(root.path().join("other/secret-store-dev.key"))
            .create(&Dek::generate())
            .unwrap();
        let reachable = root.path().join("other/secret-store-dev.key");
        std::fs::set_permissions(&reachable, std::fs::Permissions::from_mode(0o644)).unwrap();
        let wrong_mode = AdoptingKeyFile::new(KeyFileCustody::new(&reachable), keychain.clone());
        assert!(matches!(wrong_mode.load(), KeyRead::Unavailable(_)));

        assert_eq!(keychain.loads(), 0, "the keychain is never consulted");
    }

    #[test]
    fn a_first_run_mints_into_the_file_alone() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn/secret-store-dev.key");
        let keychain = Arc::new(MemoryCustody::new());

        let custody = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain.clone());
        assert!(matches!(custody.load(), KeyRead::Absent));
        custody.create(&Dek::generate()).unwrap();
        assert!(matches!(custody.load(), KeyRead::Present(_)));
        assert!(keychain.key().is_none());
        assert_eq!(keychain.creates(), 0);
    }
}
