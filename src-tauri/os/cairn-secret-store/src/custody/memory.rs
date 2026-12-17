//! A custody held in memory, scriptable for tests: present, absent,
//! unavailable, stalled until released, or (like a real keychain) overwriting
//! on create, optionally slowly.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use super::{KeyCustody, KeyRead};
use crate::seal::Dek;

pub struct MemoryCustody {
    state: Mutex<State>,
    released: Condvar,
    loads: AtomicUsize,
    creates: AtomicUsize,
    /// Shared by every store using this custody, whatever its home.
    lock_dir: tempfile::TempDir,
}

#[derive(Default)]
struct State {
    key: Option<Dek>,
    unavailable: Option<String>,
    stalled: bool,
    overwriting: bool,
    create_delay: Duration,
}

impl Default for MemoryCustody {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryCustody {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State::default()),
            released: Condvar::new(),
            loads: AtomicUsize::new(0),
            creates: AtomicUsize::new(0),
            lock_dir: tempfile::tempdir().expect("a temp dir for the mint lock"),
        }
    }

    pub fn holding(dek: Dek) -> Self {
        let custody = Self::new();
        custody.state.lock().unwrap().key = Some(dek);
        custody
    }

    /// Every load answers `Unavailable(reason)` until cleared with `None`.
    pub fn set_unavailable(&self, reason: Option<&str>) {
        self.state.lock().unwrap().unavailable = reason.map(str::to_string);
    }

    /// Every load blocks until [`Self::release`].
    pub fn stall(&self) {
        self.state.lock().unwrap().stalled = true;
    }

    pub fn release(&self) {
        self.state.lock().unwrap().stalled = false;
        self.released.notify_all();
    }

    /// Create replaces an existing key instead of refusing, and takes
    /// `delay` first: the worst case a store must survive.
    pub fn overwrite_slowly(&self, delay: Duration) {
        let mut state = self.state.lock().unwrap();
        state.overwriting = true;
        state.create_delay = delay;
    }

    /// Drop the key, as a keychain reset would.
    pub fn forget(&self) {
        self.state.lock().unwrap().key = None;
    }

    pub fn key(&self) -> Option<Dek> {
        self.state.lock().unwrap().key.clone()
    }

    pub fn loads(&self) -> usize {
        self.loads.load(Ordering::SeqCst)
    }

    pub fn creates(&self) -> usize {
        self.creates.load(Ordering::SeqCst)
    }
}

impl KeyCustody for MemoryCustody {
    fn describe(&self) -> String {
        "an in-memory test key".into()
    }

    fn load(&self) -> KeyRead {
        self.loads.fetch_add(1, Ordering::SeqCst);
        let state = self
            .released
            .wait_while(self.state.lock().unwrap(), |state| state.stalled)
            .unwrap();
        if let Some(reason) = &state.unavailable {
            return KeyRead::Unavailable(reason.clone());
        }
        match &state.key {
            Some(dek) => KeyRead::Present(dek.clone()),
            None => KeyRead::Absent,
        }
    }

    fn create(&self, dek: &Dek) -> Result<(), String> {
        self.creates.fetch_add(1, Ordering::SeqCst);
        let delay = self.state.lock().unwrap().create_delay;
        std::thread::sleep(delay);
        let mut state = self.state.lock().unwrap();
        if state.key.is_some() && !state.overwriting {
            return Err("a key already exists".into());
        }
        state.key = Some(dek.clone());
        Ok(())
    }

    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String> {
        Ok((self.lock_dir.path().to_path_buf(), "memory-key".into()))
    }
}
