//! One cached, operation-validated jj repository per store, shared by every
//! in-process read through any of the store's workspaces.
//!
//! Opening a store (its Git backend and object database, operation store and
//! index store) and loading an operation's commit index are the expensive parts
//! of a jj read, and both are independent of which bookmark a caller asks
//! about. Each store is therefore opened once per process and its settled
//! operation, view and (on demand) index are kept until the operation head
//! moves.
//!
//! The cache never decides what "settled" means. Every call lists the store's
//! operation heads; when the one head is the cached operation the cached state
//! answers, and otherwise [`crate::settled_head_of`] chooses the operation
//! exactly as an uncached read would, a split log is refused without touching
//! the cache, and a new settled operation replaces the cached one. jj-lib
//! offers no reuse of index segments between operations, so each new operation
//! costs one full index load, and only for a caller that needs the index:
//! symbol resolution by name reads the view alone.
//!
//! A long-lived loader is the model jj-lib supports for most of what changes
//! behind it. Its Git backend re-reads the commit metadata table when a commit
//! another process wrote is missing from its copy, and gix finds a loose
//! object on its first read. Packs are the exception: gix sizes its table of
//! pack indexes once, when the store opens, and a store that has seen more new
//! packs than that table holds fails every read that needs one of them. The
//! store's identity therefore includes its Git pack directory, so a fetch or
//! repack that adds or replaces a pack reopens the store. A read that fails
//! across such a change is run once more against the reopened store
//! ([`read_with_retry`]).

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use jj_lib::git_backend::GitBackend;
use jj_lib::operation::Operation;
use jj_lib::repo::{ReadonlyRepo, RepoLoader};
use jj_lib::view::View;

use crate::{AncestorHeads, CoordinateResolutionError, OperationHeads};

/// Stores kept at once. A workspace has a few dozen projects, so the cap is a
/// backstop rather than a working limit.
const CAPACITY: usize = 64;
/// An idle store releases its commit index, the only large part of an entry.
const RELEASE_INDEX_AFTER: Duration = Duration::from_secs(10 * 60);
/// An idle store is closed entirely.
const EVICT_AFTER: Duration = Duration::from_secs(30 * 60);
/// The idle sweep runs at most this often, on the call path.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

static CACHE: LazyLock<RepoCache> = LazyLock::new(|| {
    // A test binary opens hundreds of short-lived stores in parallel. At the
    // production cap one test's store could be evicted by another's between
    // two assertions; the bounds are tested on their own instance.
    RepoCache::new(if cfg!(test) { 4096 } else { CAPACITY })
});

/// The store at `path`, opened once and reused while it is the same store on
/// disk. Fails as [`crate::load_workspace`] does when no store is there.
pub(crate) fn store(path: &Path) -> Result<Arc<CachedStore>, String> {
    CACHE.store(path)
}

/// Run `attempt` against the store at `path`; if it fails and that store is no
/// longer the store on disk (a pack landed or was repacked between the
/// identity check and the read), run it once more against the store there now.
///
/// A failed object read retries too, even when the store's identity is
/// unchanged: a directory's modification time advances in coarse ticks on some
/// filesystems, so two pack changes in one tick can leave the identity equal
/// while the open store can no longer read them. That store is closed first
/// (unless a racing reader has already replaced it), so the second attempt
/// reads a fresh one. An object that is genuinely absent is not a failed read
/// and never retries.
///
/// The attempt is handed the store it reads, so the decision is always about
/// that store, never about whatever the cache holds by the time it fails.
/// Only for reads: a mutation is never replayed.
pub(crate) async fn read_with_retry<T, E, F, Fut>(path: &Path, attempt: F) -> Result<T, E>
where
    E: ReadError,
    F: FnMut(Arc<CachedStore>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    CACHE.read_with_retry(path, attempt).await
}

/// An error a retried read can report.
pub(crate) trait ReadError {
    /// The store could not be opened.
    fn unavailable(diagnostic: String) -> Self;
    /// The repository's own diagnostic, when the error is a repository
    /// failure. Never text a caller supplied (a coordinate or a path), so a
    /// request cannot pass itself off as a failed read.
    fn repository_diagnostic(&self) -> Option<&str>;
}

/// Whether `error` is jj's failure to read an object it expected to find
/// (`BackendError::ReadObject`), as opposed to an object that is not there.
fn is_failed_object_read(error: &impl ReadError) -> bool {
    error
        .repository_diagnostic()
        .is_some_and(names_failed_object_read)
}

/// Whether `diagnostic` carries jj's rendering of a failed object read,
/// `Error when reading object <hex> of type <kind>`. The read paths here carry
/// their errors as text, so this is matched on the rendering.
fn names_failed_object_read(diagnostic: &str) -> bool {
    const PREFIX: &str = "Error when reading object ";
    diagnostic.match_indices(PREFIX).any(|(at, _)| {
        let rest = &diagnostic[at + PREFIX.len()..];
        let hex = rest.bytes().take_while(u8::is_ascii_hexdigit).count();
        hex > 0 && rest[hex..].starts_with(" of type ")
    })
}

/// The store's settled operation and its view, without loading the index.
pub(crate) async fn settled_view(path: &Path) -> Result<SettledView, CoordinateResolutionError> {
    CACHE.settled_view(path).await
}

/// The store at its settled operation, with its index.
pub(crate) async fn settled_repo(
    path: &Path,
) -> Result<Arc<ReadonlyRepo>, CoordinateResolutionError> {
    CACHE.settled_repo(path).await
}

/// Drop this process's cached repository for the store at `repository_path`.
///
/// Reads validate the cache against the operation heads and the store's
/// identity on disk, so this is never needed for correctness. It is for a pass
/// that rewrites or removes a store's operation log, which should not leave
/// the superseded operation and its index held in memory until the idle sweep.
pub fn forget_cached_store(repository_path: &Path) {
    CACHE.forget(repository_path);
}

/// A store's settled operation and its bookmark view.
pub(crate) struct SettledView {
    pub(crate) operation: Operation,
    pub(crate) view: Arc<View>,
}

struct RepoCache {
    stores: Mutex<HashMap<PathBuf, Arc<CachedStore>>>,
    capacity: usize,
    epoch: Instant,
    last_sweep: AtomicU64,
    #[cfg(test)]
    skew: AtomicU64,
}

/// What a sweep or an eviction took out of the map, dropped only after the map
/// lock is released: closing a store or freeing an index is the slow part.
#[derive(Default)]
struct Released {
    stores: Vec<Arc<CachedStore>>,
    repos: Vec<Arc<ReadonlyRepo>>,
}

impl RepoCache {
    fn new(capacity: usize) -> Self {
        Self {
            stores: Mutex::new(HashMap::new()),
            capacity,
            epoch: Instant::now(),
            last_sweep: AtomicU64::new(0),
            #[cfg(test)]
            skew: AtomicU64::new(0),
        }
    }

    /// Milliseconds since this cache was created.
    fn now(&self) -> u64 {
        let now = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        #[cfg(test)]
        let now = now + self.skew.load(Ordering::Relaxed);
        now
    }

    fn store(&self, path: &Path) -> Result<Arc<CachedStore>, String> {
        // Resolved on every call, so a workspace whose `.jj/repo` pointer is
        // retargeted or removed is read from where it points now.
        let resolved = repository_of(path);
        let now = self.now();
        let mut released = Released::default();
        let cached = {
            let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
            self.sweep(&mut stores, now, &mut released);
            resolved.as_ref().and_then(|key| stores.get(key).cloned())
        };
        if let (Some(key), Some(store)) = (&resolved, cached) {
            if StoreIdentity::read(key, store.pack_dir.as_deref())
                .is_ok_and(|identity| identity == store.identity)
            {
                store.last_used.store(now, Ordering::Relaxed);
                return Ok(store);
            }
            // Deleted, or replaced by a different store at the same path: the
            // old backend's handles must never answer for the new one.
            let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
            if stores
                .get(key)
                .is_some_and(|current| Arc::ptr_eq(current, &store))
            {
                released.stores.extend(stores.remove(key));
            }
        }

        // Opened outside the map lock, so a slow open never stalls another
        // store's reads. Two racing openers keep whichever entry landed first.
        // A path this module could not resolve fails here exactly as an
        // uncached read does, or names its repository through jj's own loader.
        let opened = Arc::new(CachedStore::open(path, now)?);
        let key = opened.repo_path.clone();
        let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
        let store = match stores.get(&key) {
            Some(existing) if existing.identity == opened.identity => existing.clone(),
            _ => {
                if !stores.contains_key(&key) && stores.len() >= self.capacity {
                    let least_recent = stores
                        .iter()
                        .min_by_key(|(_, store)| store.last_used.load(Ordering::Relaxed))
                        .map(|(key, _)| key.clone());
                    if let Some(least_recent) = least_recent {
                        released.stores.extend(stores.remove(&least_recent));
                    }
                }
                released.stores.extend(stores.insert(key, opened.clone()));
                opened
            }
        };
        drop(stores);
        Ok(store)
    }

    /// Release the index of stores idle past [`RELEASE_INDEX_AFTER`] and close
    /// those idle past [`EVICT_AFTER`]. A store whose state is in use right now
    /// is not idle and keeps its index.
    fn sweep(
        &self,
        stores: &mut HashMap<PathBuf, Arc<CachedStore>>,
        now: u64,
        released: &mut Released,
    ) {
        let every = duration_millis(SWEEP_EVERY);
        let last = self.last_sweep.load(Ordering::Relaxed);
        if now.saturating_sub(last) < every && last != 0 {
            return;
        }
        self.last_sweep.store(now.max(1), Ordering::Relaxed);
        let release_after = duration_millis(RELEASE_INDEX_AFTER);
        let evict_after = duration_millis(EVICT_AFTER);
        stores.retain(|_, store| {
            let idle = now.saturating_sub(store.last_used.load(Ordering::Relaxed));
            if idle >= evict_after {
                released.stores.push(store.clone());
                return false;
            }
            if idle >= release_after {
                if let Some(mut slot) = store.settled.try_lock() {
                    if let Some(repo) = slot.as_mut().and_then(|settled| settled.repo.take()) {
                        released.repos.push(repo);
                    }
                }
            }
            true
        });
    }

    fn forget(&self, path: &Path) {
        // A workspace that no longer names a repository has nothing to find;
        // its entry, if any, is closed by the identity check or the sweep.
        let Some(key) = repository_of(path) else {
            return;
        };
        let removed = self
            .stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&key);
        drop(removed);
    }

    /// Close `store` if it is still the entry for its repository, leaving any
    /// store a racing reader has opened in its place.
    fn forget_if_same(&self, store: &Arc<CachedStore>) {
        let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
        let removed = if stores
            .get(&store.repo_path)
            .is_some_and(|current| Arc::ptr_eq(current, store))
        {
            stores.remove(&store.repo_path)
        } else {
            None
        };
        drop(stores);
        drop(removed);
    }

    async fn read_with_retry<T, E, F, Fut>(&self, path: &Path, mut attempt: F) -> Result<T, E>
    where
        E: ReadError,
        F: FnMut(Arc<CachedStore>) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let read = self.store(path).map_err(E::unavailable)?;
        let error = match attempt(read.clone()).await {
            Ok(answer) => return Ok(answer),
            Err(error) => error,
        };
        if read.is_current() {
            if !is_failed_object_read(&error) {
                return Err(error);
            }
            self.forget_if_same(&read);
        }
        drop(read);
        // A store a racing reader opened in the meantime is reused here.
        attempt(self.store(path).map_err(E::unavailable)?).await
    }

    async fn settled_view(&self, path: &Path) -> Result<SettledView, CoordinateResolutionError> {
        self.store(path)
            .map_err(CoordinateResolutionError::Repository)?
            .settled_view(path)
            .await
    }

    async fn settled_repo(
        &self,
        path: &Path,
    ) -> Result<Arc<ReadonlyRepo>, CoordinateResolutionError> {
        self.store(path)
            .map_err(CoordinateResolutionError::Repository)?
            .settled_repo(path)
            .await
    }

    #[cfg(test)]
    fn advance(&self, by: Duration) {
        self.skew.fetch_add(duration_millis(by), Ordering::Relaxed);
    }

    #[cfg(test)]
    fn holds(&self, path: &Path) -> Option<Arc<CachedStore>> {
        self.stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&repository_of(path)?)
            .cloned()
    }
}

/// One open store and the state of its settled operation.
pub(crate) struct CachedStore {
    #[cfg(test)]
    key: PathBuf,
    repo_path: PathBuf,
    loader: RepoLoader,
    /// The `pack` directory of the Git object store the backend opened, as gix
    /// resolved it (an external `.git`, its common directory, or the store's
    /// own `store/git`). `None` for a backend that is not Git.
    ///
    /// The commit metadata table under `store/extra` is deliberately not part
    /// of the identity: the backend re-reads it on a miss, and an empty save
    /// of it (`MutableTable::save_in` with no entries) keeps the parent table
    /// and rewrites only its existing head file, so it adds no table to watch.
    pack_dir: Option<PathBuf>,
    identity: StoreIdentity,
    /// Held across a reload, so concurrent readers of one store wait for one
    /// index load rather than each doing their own. An async lock, because a
    /// single-threaded executor may run two reads of one store at once.
    settled: futures::lock::Mutex<Option<Settled>>,
    /// Milliseconds on the owning cache's clock.
    last_used: AtomicU64,
}

struct Settled {
    operation: Operation,
    view: Arc<View>,
    /// Filled on the first read that needs the index.
    repo: Option<Arc<ReadonlyRepo>>,
}

impl CachedStore {
    fn open(path: &Path, now: u64) -> Result<Self, String> {
        // The working copy is not kept: every cached read is of the store, so
        // every workspace of one store shares this entry.
        let workspace = crate::load_workspace(path)?;
        let repo_path = std::fs::canonicalize(workspace.repo_path())
            .unwrap_or_else(|_| workspace.repo_path().to_path_buf());
        let loader = workspace.repo_loader().clone();
        let pack_dir = loader
            .store()
            .backend_impl::<GitBackend>()
            .map(|git| git.git_repo().objects.store_ref().path().join("pack"));
        // Read after the store is loaded, since only the backend knows where
        // its packs are. A pack that lands in between is past the identity
        // yet maybe not in gix's table; the table's headroom (a tenth of the
        // packs, at least 32 slots) absorbs it, and `read_with_retry` covers
        // a read that does not fit.
        let identity = StoreIdentity::read(&repo_path, pack_dir.as_deref()).map_err(|error| {
            format!(
                "load the jj store at {}: read its identity: {error}",
                path.display()
            )
        })?;
        #[cfg(test)]
        counters::bump(&repo_path, |counters| counters.cold_opens += 1);
        Ok(Self {
            #[cfg(test)]
            key: repo_path.clone(),
            repo_path,
            loader,
            pack_dir,
            identity,
            settled: futures::lock::Mutex::new(None),
            last_used: AtomicU64::new(now),
        })
    }

    /// The store's `.jj/repo` directory.
    pub(crate) fn repo_path(&self) -> &Path {
        &self.repo_path
    }

    pub(crate) fn loader(&self) -> &RepoLoader {
        &self.loader
    }

    /// The store's settled operation and its view, without loading the index.
    /// `path` is the workspace the caller named, for diagnostics.
    pub(crate) async fn settled_view(
        &self,
        path: &Path,
    ) -> Result<SettledView, CoordinateResolutionError> {
        let (answer, displaced) = {
            let mut slot = self.settled.lock().await;
            let displaced = self.settle(path, &mut slot).await?;
            let settled = slot.as_ref().expect("a settle leaves a settled state");
            let answer = SettledView {
                operation: settled.operation.clone(),
                view: settled.view.clone(),
            };
            (answer, displaced)
        };
        drop(displaced);
        Ok(answer)
    }

    /// The store at its settled operation, with its index.
    pub(crate) async fn settled_repo(
        &self,
        path: &Path,
    ) -> Result<Arc<ReadonlyRepo>, CoordinateResolutionError> {
        let (repo, displaced) = {
            let mut slot = self.settled.lock().await;
            let displaced = self.settle(path, &mut slot).await?;
            let settled = slot.as_mut().expect("a settle leaves a settled state");
            let repo = self
                .repo_of(settled)
                .await
                .map_err(CoordinateResolutionError::Repository)?;
            (repo, displaced)
        };
        drop(displaced);
        Ok(repo)
    }

    /// Whether this is still the store on disk at its repository path.
    fn is_current(&self) -> bool {
        StoreIdentity::read(&self.repo_path, self.pack_dir.as_deref())
            .is_ok_and(|identity| identity == self.identity)
    }

    /// Bring `slot` to the store's settled operation, returning the state it
    /// displaced so the caller drops it after releasing the lock. A split log
    /// is refused and leaves the slot as it was: the last settled answer is
    /// never served for a store that is no longer settled.
    async fn settle(
        &self,
        path: &Path,
        slot: &mut Option<Settled>,
    ) -> Result<Option<Settled>, CoordinateResolutionError> {
        if let Some(settled) = slot.as_ref() {
            // One directory listing. An unlocked listing of exactly one head is
            // the same snapshot `settled_head_of` accepts without its lock.
            if let Ok(heads) = self.loader.op_heads_store().get_op_heads().await {
                if let [head] = heads.as_slice() {
                    if head == settled.operation.id() {
                        return Ok(None);
                    }
                }
            }
        }
        let operation =
            match crate::settled_head_of(&self.repo_path, &self.loader, AncestorHeads::Prune)
                .await
                .map_err(CoordinateResolutionError::Repository)?
            {
                OperationHeads::Settled(operation) => operation,
                OperationHeads::Split(heads) => {
                    crate::log_split(path, &heads);
                    return Err(CoordinateResolutionError::Unsettled { heads });
                }
            };
        if slot
            .as_ref()
            .is_some_and(|settled| settled.operation.id() == operation.id())
        {
            return Ok(None);
        }
        let view = self.view_of(&operation).await?;
        Ok(slot.replace(Settled {
            operation,
            view: Arc::new(view),
            repo: None,
        }))
    }

    async fn view_of(&self, operation: &Operation) -> Result<View, CoordinateResolutionError> {
        let view = operation
            .view()
            .await
            .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?;
        #[cfg(test)]
        counters::bump(&self.key, |counters| counters.view_loads += 1);
        Ok(view)
    }

    /// The repository at `settled`'s operation, loading its index once.
    async fn repo_of(&self, settled: &mut Settled) -> Result<Arc<ReadonlyRepo>, String> {
        if let Some(repo) = &settled.repo {
            return Ok(repo.clone());
        }
        let index = self
            .loader
            .index_store()
            .get_index_at_op(&settled.operation, self.loader.store())
            .await
            .map_err(|error| crate::error_chain(&error))?;
        #[cfg(test)]
        counters::bump(&self.key, |counters| counters.index_loads += 1);
        let repo =
            self.loader
                .create_from(settled.operation.clone(), View::clone(&settled.view), index);
        settled.repo = Some(repo.clone());
        Ok(repo)
    }

    /// The repository at `operation`, which a caller found among the store's
    /// heads. The cached repository answers when it is that operation. With
    /// `adopt`, the caller saw `operation` as the only head and it becomes the
    /// cached state (the next read revalidates it as always); without, an
    /// uncached operation (one side of a split log) is loaded and not kept.
    pub(crate) async fn repo_at(
        &self,
        operation: &Operation,
        adopt: bool,
    ) -> Result<Arc<ReadonlyRepo>, String> {
        let mut displaced = None;
        let repo = {
            let mut slot = self.settled.lock().await;
            let cached = slot
                .as_ref()
                .is_some_and(|settled| settled.operation.id() == operation.id());
            if !cached && !adopt {
                drop(slot);
                #[cfg(test)]
                counters::bump(&self.key, |counters| counters.index_loads += 1);
                return self
                    .loader
                    .load_at(operation)
                    .await
                    .map_err(|error| crate::error_chain(&error));
            }
            if !cached {
                let view = self
                    .view_of(operation)
                    .await
                    .map_err(|error| error.to_string())?;
                displaced = slot.replace(Settled {
                    operation: operation.clone(),
                    view: Arc::new(view),
                    repo: None,
                });
            }
            let settled = slot.as_mut().expect("the slot holds `operation`");
            self.repo_of(settled).await?
        };
        drop(displaced);
        Ok(repo)
    }
}

/// Which store is on disk at a repository path: the repository directory, the
/// file naming the store's Git repository, and that repository's pack
/// directory. A store deleted and recreated at the same path differs in at
/// least one, even where the filesystem reuses an inode, since a recreated
/// `git_target` is written anew. Git writes a pack under a temporary name and
/// renames it into place, and a repack unlinks the packs it replaces, so both
/// change the pack directory's modification time; loose objects do not.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StoreIdentity {
    repo_dir: FileIdentity,
    git_target: Option<FileIdentity>,
    packs: Option<FileIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    created: Option<SystemTime>,
    /// Only for a file written once; a directory's changes with its entries.
    modified: Option<SystemTime>,
}

impl StoreIdentity {
    fn read(repo_path: &Path, pack_dir: Option<&Path>) -> std::io::Result<Self> {
        let packs = match pack_dir {
            Some(pack_dir) => FileIdentity::if_present(pack_dir)?,
            None => None,
        };
        Ok(Self {
            repo_dir: FileIdentity::of(&std::fs::metadata(repo_path)?, false),
            git_target: FileIdentity::if_present(&repo_path.join("store").join("git_target"))?,
            packs,
        })
    }
}

impl FileIdentity {
    fn of(metadata: &std::fs::Metadata, with_modified: bool) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt as _;
        Self {
            #[cfg(unix)]
            device: metadata.dev(),
            #[cfg(unix)]
            inode: metadata.ino(),
            created: metadata.created().ok(),
            modified: with_modified.then(|| metadata.modified().ok()).flatten(),
        }
    }

    /// The identity, with its modification time, of what is at `path`, or
    /// `None` when nothing is.
    fn if_present(path: &Path) -> std::io::Result<Option<Self>> {
        match std::fs::metadata(path) {
            Ok(metadata) => Ok(Some(Self::of(&metadata, true))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// The canonical repository directory the workspace at `path` uses, resolved
/// the way jj's workspace loader does: `.jj/repo` itself, or the path a
/// `.jj/repo` pointer file names relative to `.jj`. `None` when that does not
/// name an existing directory, or names it in a form this does not decode;
/// the caller then defers to jj's own loader, which fails or answers.
fn repository_of(path: &Path) -> Option<PathBuf> {
    let jj_dir = path.join(".jj");
    let repo = jj_dir.join("repo");
    let metadata = std::fs::metadata(&repo).ok()?;
    let target = if metadata.is_dir() {
        repo
    } else {
        let pointer = String::from_utf8(std::fs::read(&repo).ok()?).ok()?;
        jj_dir.join(pointer)
    };
    let target = std::fs::canonicalize(target).ok()?;
    target.is_dir().then_some(target)
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Per-store load counts for tests, keyed by canonical repository path so
/// parallel tests on different stores never see each other's loads.
#[cfg(test)]
pub(crate) mod counters {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{LazyLock, Mutex};

    #[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct Counters {
        pub(crate) cold_opens: usize,
        pub(crate) view_loads: usize,
        pub(crate) index_loads: usize,
    }

    static COUNTERS: LazyLock<Mutex<HashMap<PathBuf, Counters>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(super) fn bump(key: &Path, update: impl FnOnce(&mut Counters)) {
        update(
            COUNTERS
                .lock()
                .unwrap()
                .entry(key.to_path_buf())
                .or_default(),
        );
    }

    pub(crate) fn read(path: &Path) -> Counters {
        COUNTERS
            .lock()
            .unwrap()
            .get(&super::repository_of(path).expect("a store is there"))
            .copied()
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
