//! Object leases: what store maintenance must not delete from under a writer.
//!
//! A writer that builds on store state no operation head names (a detached
//! advance's snapshot, a landing's unpublished prospect operation, commits set
//! aside between a fold and its undo) holds an [`ObjectLease`] from before its
//! first read of the store until its last use. Taking one never waits and never
//! fails on maintenance's account: maintenance is the party that yields.
//!
//! A [`Reclamation`] (the operation-store collection, the Git object reclaim)
//! begins by waiting for every lease taken before it began to end, and ignores
//! every lease taken after. That is enough because of what reclamation deletes:
//! operations and views unreachable from the heads it reads after that wait and
//! older than its grace, keep refs older than theirs, and Git objects
//! unreferenced for the retention window. A lease taken after the reclamation
//! began read the operation heads after any truncation's head swap, so what it
//! read is an ancestor of the heads the collection reads or was written after
//! the collection's cutoff, and what it writes itself is younger still. Only a
//! lease older than the reclamation can hold an operation a truncation orphaned,
//! or an unpublished operation older than the grace, and the reclamation reads
//! nothing until each of those has ended. A lease still held past
//! [`RECLAMATION_PATIENCE`] defers the reclamation, never the writer.
//!
//! The exclusion is in-process. The runner is the sole store owner, and manual
//! external jj/Git garbage collection is not part of its publication protocol.
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

/// Every deferred reclamation's error starts with this.
pub const RECLAMATION_DEFERRED: &str = "store reclamation deferred";

/// How long a reclamation waits for the leases taken before it to end. Every
/// lease taker is bounded by its own operation deadline well inside this; one
/// still held past it is a stall or a leak, which the deferral names.
pub(super) const RECLAMATION_PATIENCE: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
struct State {
    next_ticket: u64,
    /// Tickets of the leases held now. A reclamation waits only for those below
    /// the ticket that was next when it began.
    live: BTreeSet<u64>,
    reclaiming: bool,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    released: Condvar,
}

impl Shared {
    // Every critical section here is a few set operations that cannot panic,
    // so a poisoned lock still holds consistent state; refusing a writer over
    // it would be the refusal this module exists to remove.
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

/// Protect unpublished objects and their jj metadata from Cairn maintenance.
///
/// Acquire before the first read of the store and retain through the last use
/// of anything read or built, including any temporary operation rollback and
/// publication/recovery window. This is not a writer lock or a durable pin:
/// callers separately retain a named Git root for restart recovery.
pub struct StoreObjectLease {
    _lease: ObjectLease,
}

impl StoreObjectLease {
    /// Fails only when `store` names no Git repository.
    pub fn for_store(store: &Path) -> Result<Self, String> {
        let git_dir = super::store_git_dir(store)
            .ok_or_else(|| format!("resolve object lease store {}", store.display()))?;
        Self::for_git_dir(&git_dir)
    }

    /// Acquire from the Git common directory when the caller already has the
    /// project repository rather than its jj store.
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
    /// Fails only when `git_dir` cannot be resolved; never for maintenance.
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

/// One destructive maintenance step's claim on a store. Holding it excludes
/// only another reclamation of the same store.
pub(super) struct Reclamation(Arc<Shared>);

impl Reclamation {
    /// Begin reclaiming once every lease taken before now has ended, waiting
    /// at most `patience`. Leases taken meanwhile are neither waited for nor
    /// held off.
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
            // Leases taken while it waited, and while it runs, do not hold it.
            let _newer = ObjectLease::acquire(&path).unwrap();
            (granted, reclamation)
        });
        std::thread::sleep(Duration::from_millis(100));
        // Taken after the reclamation began waiting: granted, and not waited for.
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
