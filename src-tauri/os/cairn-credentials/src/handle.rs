use std::path::{Path, PathBuf};
use std::sync::{Arc, LockResult, Mutex, MutexGuard};

use crate::store;
use crate::CredentialStore;

pub type ChangeListener = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone)]
pub struct CredentialStoreHandle {
    config_dir: PathBuf,
    cached: Arc<Mutex<Option<CredentialStore>>>,
    listener: Arc<Mutex<Option<ChangeListener>>>,
}

impl CredentialStoreHandle {
    pub fn new(config_dir: PathBuf, initial: Option<CredentialStore>) -> Self {
        Self {
            config_dir,
            cached: Arc::new(Mutex::new(initial)),
            listener: Arc::new(Mutex::new(None)),
        }
    }

    pub fn set_change_listener(&self, listener: ChangeListener) {
        if let Ok(mut guard) = self.listener.lock() {
            *guard = Some(listener);
        }
    }

    fn changed(&self) {
        let listener = self.listener.lock().ok().and_then(|guard| guard.clone());
        if let Some(listener) = listener {
            listener();
        }
    }

    pub fn config_dir(&self) -> &Path {
        &self.config_dir
    }

    pub fn lock(&self) -> LockResult<MutexGuard<'_, Option<CredentialStore>>> {
        self.cached.lock()
    }

    pub fn get(&self) -> Option<CredentialStore> {
        self.cached.lock().ok().and_then(|guard| guard.clone())
    }

    pub fn persist_locked(&self, store: &mut CredentialStore) -> Result<(), String> {
        store::save_credential_store(&self.config_dir, store)?;
        store.config_dir = self.config_dir.clone();
        self.changed();
        Ok(())
    }

    pub fn save(&self, mut store: CredentialStore) -> Result<(), String> {
        let mut guard = self.lock().map_err(|_| "Identity store lock poisoned")?;
        store::save_credential_store(&self.config_dir, &store)?;
        store.config_dir = self.config_dir.clone();
        *guard = Some(store);
        drop(guard);
        self.changed();
        Ok(())
    }

    pub fn update<T>(
        &self,
        mutate: impl FnOnce(&mut CredentialStore) -> Result<T, String>,
    ) -> Result<T, String> {
        self.update_or(|| None, mutate)
    }

    pub fn update_or<T, E: From<String>>(
        &self,
        fallback: impl FnOnce() -> Option<CredentialStore>,
        mutate: impl FnOnce(&mut CredentialStore) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut guard = self
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let (outcome, mut store) = store::update_credential_store(
            &self.config_dir,
            guard.clone().or_else(fallback),
            mutate,
        )?;
        store.config_dir = self.config_dir.clone();
        *guard = Some(store);
        drop(guard);
        self.changed();
        Ok(outcome)
    }

    pub fn update_if_changed<T>(
        &self,
        fallback: impl FnOnce() -> CredentialStore,
        mutate: impl FnOnce(&mut CredentialStore) -> Result<(T, bool), String>,
    ) -> Result<T, String> {
        let (outcome, store) = store::update_credential_store_if_changed(
            &self.config_dir,
            self.get(),
            fallback,
            mutate,
        )?;
        if let Some(mut store) = store {
            store.config_dir = self.config_dir.clone();
            if let Ok(mut guard) = self.cached.lock() {
                *guard = Some(store);
            }
            self.changed();
        }
        Ok(outcome)
    }

    pub fn durable(&self) -> Option<CredentialStore> {
        let mut guard = self.lock().ok()?;
        match store::load_credential_store(&self.config_dir) {
            Ok(Some(mut store)) => {
                store.config_dir = self.config_dir.clone();
                *guard = Some(store.clone());
                Some(store)
            }
            Ok(None) => guard.clone(),
            Err(e) => {
                log::warn!("Failed to re-read credentials.yaml; using this process's copy: {e}");
                guard.clone()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn empty_store(user_id: &str) -> CredentialStore {
        CredentialStore {
            user_id: user_id.to_string(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: PathBuf::new(),
        }
    }

    #[test]
    fn a_saved_store_is_stamped_with_the_root_it_was_written_to() {
        let home = tempfile::tempdir().unwrap();
        let handle = CredentialStoreHandle::new(home.path().to_path_buf(), None);
        handle.save(empty_store("first")).unwrap();
        let cached = handle.get().unwrap();
        assert_eq!(cached.config_dir, home.path());
    }

    #[test]
    fn durable_adopts_what_another_process_published() {
        let home = tempfile::tempdir().unwrap();
        let ours = CredentialStoreHandle::new(home.path().to_path_buf(), None);
        ours.save(empty_store("ours")).unwrap();
        let theirs = CredentialStoreHandle::new(home.path().to_path_buf(), None);
        theirs.save(empty_store("theirs")).unwrap();
        assert_eq!(ours.get().unwrap().user_id, "ours");
        assert_eq!(ours.durable().unwrap().user_id, "theirs");
        assert_eq!(ours.get().unwrap().user_id, "theirs");
    }

    #[test]
    fn update_mutates_the_file_rather_than_the_stale_copy() {
        let home = tempfile::tempdir().unwrap();
        let ours = CredentialStoreHandle::new(home.path().to_path_buf(), None);
        ours.save(empty_store("ours")).unwrap();
        CredentialStoreHandle::new(home.path().to_path_buf(), None)
            .save(empty_store("theirs"))
            .unwrap();
        let seen = ours
            .update(|store| {
                let seen = store.user_id.clone();
                store.user_id = format!("{seen}+updated");
                Ok(seen)
            })
            .unwrap();
        assert_eq!(seen, "theirs");
        let cached = ours.get().unwrap();
        assert_eq!(cached.user_id, "theirs+updated");
        assert_eq!(cached.config_dir, home.path());
    }

    #[test]
    fn every_write_through_any_clone_reaches_the_listener() {
        let home = tempfile::tempdir().unwrap();
        let handle = CredentialStoreHandle::new(home.path().to_path_buf(), None);
        let heard = Arc::new(AtomicUsize::new(0));
        let counter = heard.clone();
        handle.set_change_listener(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        let clone = handle.clone();
        clone.save(empty_store("a")).unwrap();
        handle.update(|_| Ok(())).unwrap();
        let mut store = handle.get().unwrap();
        handle.persist_locked(&mut store).unwrap();
        assert_eq!(heard.load(Ordering::SeqCst), 3);
        handle.get();
        handle.durable();
        assert_eq!(heard.load(Ordering::SeqCst), 3);
    }
}
