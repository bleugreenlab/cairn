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

    // WHY: takes no mint lock: first_run, reset_after_key_loss and restore call this
    // holding it, and a second flock on a fresh open of that file blocks even
    // within one process.
    fn load(&self) -> KeyRead {
        match self.file.load() {
            KeyRead::Absent => {}
            read => return read,
        }
        let dek = match self.keychain.load() {
            KeyRead::Present(dek) => dek,
            KeyRead::Absent => return KeyRead::Absent,
            // WHY: never a first run: the keychain may hold an existing store's key, and
            // minting would orphan it.
            KeyRead::Unavailable(reason) => {
                return KeyRead::Unavailable(format!(
                "it is not in the file yet, and {} it would be moved from cannot be read: {reason}",
                self.keychain.describe()
            ))
            }
        };
        if let Err(error) = self.file.create(&dek) {
            return match self.file.load() {
                KeyRead::Present(dek) => KeyRead::Present(dek),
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

    fn load_without_prompting(&self) -> Option<KeyRead> {
        self.file.load_without_prompting()
    }

    fn create(&self, dek: &Dek) -> Result<(), String> {
        self.file.create(dek)
    }

    // WHY: the keychain goes first. A stop between the two would otherwise let the next load move
    // the keychain's copy back into the file.
    fn destroy(&self) -> Result<(), String> {
        self.keychain.destroy()?;
        self.file.destroy()
    }

    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String> {
        self.file.mint_lock()
    }

    fn leftovers(&self) -> Vec<std::path::PathBuf> {
        self.file.leftovers()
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
    fn a_destroyed_key_is_not_adopted_again_from_the_keychain() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cairn/secret-store-dev.key");
        let keychain = Arc::new(MemoryCustody::holding(Dek::generate()));
        let custody = AdoptingKeyFile::new(KeyFileCustody::new(&path), keychain.clone());
        assert!(matches!(custody.load(), KeyRead::Present(_)));

        custody.destroy().unwrap();
        assert!(keychain.key().is_none());
        assert!(!path.exists());
        assert!(matches!(custody.load(), KeyRead::Absent));
        custody.destroy().unwrap();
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
