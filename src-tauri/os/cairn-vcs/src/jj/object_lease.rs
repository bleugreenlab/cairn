use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

pub const RECLAMATION_DEFERRED: &str = "store reclamation deferred";

pub(super) const RECLAMATION_PATIENCE: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
struct State {
    next_ticket: u64,
    live: BTreeSet<u64>,
    reclaiming: bool,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    released: Condvar,
}

impl Shared {
    // WHY: no critical section here can panic, so a poisoned lock still holds
    // consistent state, and refusing a writer over it would defeat the lease.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

fn shared(git_dir: &Path) -> Result<Arc<Shared>, String> {
    static STORES: OnceLock<Mutex<HashMap<PathBuf, Weak<Shared>>>> = OnceLock::new();
    let key = git_dir
        .canonicalize()
        .map_err(|error| format!("canonicalize object lease store: {error}"))?;
    let mut stores = STORES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    stores.retain(|_, shared| shared.strong_count() != 0);
    let entry = stores.entry(key).or_default();
    if let Some(shared) = entry.upgrade() {
        return Ok(shared);
    }
    let shared = Arc::new(Shared::default());
    *entry = Arc::downgrade(&shared);
    Ok(shared)
}

pub struct StoreObjectLease {
    _lease: ObjectLease,
}

impl StoreObjectLease {
    pub fn for_store(store: &Path) -> Result<Self, String> {
        let git_dir = super::store_git_dir(store)
            .ok_or_else(|| format!("resolve object lease store {}", store.display()))?;
        Self::for_git_dir(&git_dir)
    }

    pub fn for_git_dir(git_dir: &Path) -> Result<Self, String> {
        Ok(Self {
            _lease: ObjectLease::acquire(git_dir)?,
        })
    }
}

impl std::fmt::Debug for StoreObjectLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoreObjectLease")
            .finish_non_exhaustive()
    }
}

pub(super) struct ObjectLease {
    shared: Arc<Shared>,
    ticket: u64,
}

impl ObjectLease {
    pub(super) fn acquire(git_dir: &Path) -> Result<Self, String> {
        let shared = shared(git_dir)?;
        let ticket = {
            let mut state = shared.lock();
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            state.live.insert(ticket);
            ticket
        };
        Ok(Self { shared, ticket })
    }
}

impl Drop for ObjectLease {
    fn drop(&mut self) {
        self.shared.lock().live.remove(&self.ticket);
        self.shared.released.notify_all();
    }
}

pub(super) struct Reclamation(Arc<Shared>);

impl Reclamation {
    pub(super) fn begin(git_dir: &Path, patience: Duration) -> Result<Self, String> {
        let shared = shared(git_dir)?;
        let deadline = Instant::now() + patience;
        let mut state = shared.lock();
        if state.reclaiming {
            return Err(format!(
                "{RECLAMATION_DEFERRED}: another reclamation of this store is running"
            ));
        }
        let epoch = state.next_ticket;
        loop {
            let older = state.live.range(..epoch).count();
            if older == 0 {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(format!(
                    "{RECLAMATION_DEFERRED}: {older} object lease(s) taken before it began \
                     were still held after {}s",
                    patience.as_secs()
                ));
            }
            state = shared
                .released
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|error| error.into_inner())
                .0;
            if state.reclaiming {
                return Err(format!(
                    "{RECLAMATION_DEFERRED}: another reclamation of this store is running"
                ));
            }
        }
        state.reclaiming = true;
        drop(state);
        Ok(Self(shared))
    }

    pub(super) fn for_store(store: &Path, patience: Duration) -> Result<Self, String> {
        let git_dir = super::store_git_dir(store)
            .ok_or_else(|| format!("resolve object lease store {}", store.display()))?;
        Self::begin(&git_dir, patience)
    }
}

impl Drop for Reclamation {
    fn drop(&mut self) {
        self.0.lock().reclaiming = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Duration = Duration::ZERO;

    #[test]
    fn a_lease_is_granted_while_a_reclamation_runs() {
        let directory = tempfile::TempDir::new().unwrap();
        let reclamation = Reclamation::begin(directory.path(), NOW).unwrap();
        let started = Instant::now();
        let lease = ObjectLease::acquire(directory.path()).unwrap();
        assert!(started.elapsed() < Duration::from_millis(50));
        drop(lease);
        drop(reclamation);
    }

    #[test]
    fn a_reclamation_waits_only_for_the_leases_older_than_it() {
        let directory = tempfile::TempDir::new().unwrap();
        let older = ObjectLease::acquire(directory.path()).unwrap();
        let error = Reclamation::begin(directory.path(), NOW).err().unwrap();
        assert!(error.starts_with(RECLAMATION_DEFERRED), "{error}");
        assert!(error.contains("1 object lease(s)"), "{error}");

        let path = directory.path().to_path_buf();
        let waiting = std::thread::spawn(move || {
            let reclamation = Reclamation::begin(&path, Duration::from_secs(30)).unwrap();
            let granted = Instant::now();
            let _newer = ObjectLease::acquire(&path).unwrap();
            (granted, reclamation)
        });
        std::thread::sleep(Duration::from_millis(100));
        let newer = ObjectLease::acquire(directory.path()).unwrap();
        assert!(!waiting.is_finished(), "the older lease still holds it");
        let released = Instant::now();
        drop(older);
        let (granted, reclamation) = waiting.join().unwrap();
        assert!(
            granted >= released,
            "granted before the older lease was released"
        );
        drop(newer);
        drop(reclamation);
    }

    #[test]
    fn reclamations_of_one_store_exclude_each_other_only() {
        let first = tempfile::TempDir::new().unwrap();
        let second = tempfile::TempDir::new().unwrap();
        std::fs::create_dir(first.path().join("child")).unwrap();
        let alias = first.path().join("child").join("..");
        let reclamation = Reclamation::begin(first.path(), NOW).unwrap();
        let error = Reclamation::begin(&alias, NOW).err().unwrap();
        assert!(error.contains("another reclamation"), "{error}");
        let _other_store = Reclamation::begin(second.path(), NOW).unwrap();
        drop(reclamation);
        let _again = Reclamation::begin(&alias, NOW).unwrap();
    }

    #[test]
    fn public_store_leases_share_aliases_with_detached_ones() {
        let root = tempfile::TempDir::new().unwrap();
        let checkout = root.path().join("checkout");
        let git_dir = checkout.join(".git");
        let store = root.path().join("store");
        std::fs::create_dir_all(&git_dir).unwrap();
        let backend = store.join(".jj/repo/store");
        std::fs::create_dir_all(&backend).unwrap();
        std::fs::write(backend.join("git_target"), git_dir.to_str().unwrap()).unwrap();
        std::fs::create_dir(store.join("child")).unwrap();
        let alias = store.join("child/..");
        let public = crate::jj::StoreObjectLease::for_store(&alias).unwrap();
        assert!(Reclamation::for_store(&store, NOW).is_err());
        drop(public);
        let reclamation = Reclamation::for_store(&alias, NOW).unwrap();
        let _public = crate::jj::StoreObjectLease::for_store(&store).unwrap();
        let _detached = ObjectLease::acquire(&git_dir).unwrap();
        drop(reclamation);
    }
}
