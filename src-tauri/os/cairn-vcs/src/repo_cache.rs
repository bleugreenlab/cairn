use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use jj_lib::git_backend::GitBackend;
use jj_lib::op_store::{OperationId, RefTarget};
use jj_lib::operation::Operation;
use jj_lib::repo::{ReadonlyRepo, RepoLoader};
use jj_lib::view::View;

use crate::{AncestorHeads, CoordinateResolutionError, OperationHeads};

const CAPACITY: usize = 64;
const RELEASE_INDEX_AFTER: Duration = Duration::from_secs(10 * 60);
const EVICT_AFTER: Duration = Duration::from_secs(30 * 60);
const SWEEP_EVERY: Duration = Duration::from_secs(60);

// WHY: parallel tests share this cache, and the production cap would let one evict another's store.
static CACHE: LazyLock<RepoCache> =
    LazyLock::new(|| RepoCache::new(if cfg!(test) { 4096 } else { CAPACITY }));

pub(crate) fn store(path: &Path) -> Result<Arc<CachedStore>, String> {
    CACHE.store(path)
}

pub(crate) async fn read_with_retry<T, E, F, Fut>(path: &Path, attempt: F) -> Result<T, E>
where
    E: ReadError,
    F: FnMut(Arc<CachedStore>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    CACHE.read_with_retry(path, attempt).await
}

pub(crate) trait ReadError {
    fn unavailable(diagnostic: String) -> Self;
    fn repository_diagnostic(&self) -> Option<&str>;
}

fn is_failed_object_read(error: &impl ReadError) -> bool {
    error
        .repository_diagnostic()
        .is_some_and(names_failed_object_read)
}

fn names_failed_object_read(diagnostic: &str) -> bool {
    const PREFIX: &str = "Error when reading object ";
    diagnostic.match_indices(PREFIX).any(|(at, _)| {
        let rest = &diagnostic[at + PREFIX.len()..];
        let hex = rest.bytes().take_while(u8::is_ascii_hexdigit).count();
        hex > 0 && rest[hex..].starts_with(" of type ")
    })
}

pub(crate) async fn settled_view(path: &Path) -> Result<SettledView, CoordinateResolutionError> {
    CACHE.settled_view(path).await
}

pub(crate) async fn settled_repo(
    path: &Path,
) -> Result<Arc<ReadonlyRepo>, CoordinateResolutionError> {
    CACHE.settled_repo(path).await
}

// WHY: merging the heads would publish an operation from a read. One name's target follows from
// the views alone unless two heads moved that name apart, which stays an error.
pub(crate) async fn unsettled_target(
    path: &Path,
    heads: &[String],
    target: impl Fn(&View) -> RefTarget,
) -> Result<RefTarget, String> {
    let store = store(path)?;
    let target_at = async |operation: &Operation| {
        operation
            .view()
            .await
            .map(|view| target(&view))
            .map_err(|error| error.to_string())
    };
    let mut operations = Vec::with_capacity(heads.len());
    for head in heads {
        let id = OperationId::try_from_hex(head)
            .ok_or_else(|| format!("`{head}` is not a hexadecimal operation ID"))?;
        operations.push(crate::load_operation(&store.loader, &id).await?);
    }
    let Some(first) = operations.first() else {
        return Err("the store has no operation heads".into());
    };
    let mut merged = target_at(first).await?;
    for index in 1..operations.len() {
        let other = target_at(&operations[index]).await?;
        if other == merged {
            continue;
        }
        let ancestors = jj_lib::op_walk::closest_common_ancestors(
            operations[..index].iter().cloned(),
            [operations[index].clone()],
        )
        .await
        .map_err(|error| error.to_string())?;
        let mut unmoved = Vec::with_capacity(ancestors.len());
        for ancestor in &ancestors {
            unmoved.push(target_at(ancestor).await?);
        }
        if !unmoved.is_empty() && unmoved.iter().all(|base| *base == merged) {
            merged = other;
        } else if unmoved.is_empty() || unmoved.iter().any(|base| *base != other) {
            return Err(format!(
                "{} concurrent operations moved it to different commits ({})",
                heads.len(),
                heads.join(", ")
            ));
        }
    }
    Ok(merged)
}

pub fn forget_cached_store(repository_path: &Path) {
    CACHE.forget(repository_path);
}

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

    fn now(&self) -> u64 {
        let now = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        #[cfg(test)]
        let now = now + self.skew.load(Ordering::Relaxed);
        now
    }

    fn store(&self, path: &Path) -> Result<Arc<CachedStore>, String> {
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
            let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
            if stores
                .get(key)
                .is_some_and(|current| Arc::ptr_eq(current, &store))
            {
                released.stores.extend(stores.remove(key));
            }
        }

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

pub(crate) struct CachedStore {
    #[cfg(test)]
    key: PathBuf,
    repo_path: PathBuf,
    loader: RepoLoader,
    pack_dir: Option<PathBuf>,
    identity: StoreIdentity,
    settled: futures::lock::Mutex<Option<Settled>>,
    origin: Mutex<Option<(OriginConfig, bool)>>,
    last_used: AtomicU64,
}

#[derive(PartialEq, Eq)]
struct OriginConfig {
    git_dir: PathBuf,
    config: Vec<u8>,
    worktree_config: Option<Vec<u8>>,
}

impl OriginConfig {
    fn read(git_dir: PathBuf) -> std::io::Result<Self> {
        let config = std::fs::read(git_dir.join("config"))?;
        let worktree_config = match std::fs::read(git_dir.join("config.worktree")) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        Ok(Self {
            git_dir,
            config,
            worktree_config,
        })
    }
}

struct Settled {
    operation: Operation,
    view: Arc<View>,
    repo: Option<Arc<ReadonlyRepo>>,
}

impl CachedStore {
    fn open(path: &Path, now: u64) -> Result<Self, String> {
        let workspace = crate::load_workspace(path)?;
        let repo_path = std::fs::canonicalize(workspace.repo_path())
            .unwrap_or_else(|_| workspace.repo_path().to_path_buf());
        let loader = workspace.repo_loader().clone();
        let pack_dir = loader
            .store()
            .backend_impl::<GitBackend>()
            .map(|git| git.git_repo().objects.store_ref().path().join("pack"));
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
            origin: Mutex::new(None),
            last_used: AtomicU64::new(now),
        })
    }

    pub(crate) fn repo_path(&self) -> &Path {
        &self.repo_path
    }

    pub(crate) fn is_origin_authoritative(&self, workspace: &Path, branch: &str) -> bool {
        use crate::jj;
        let Ok(body) = std::fs::read_to_string(jj::origin_authority_file(workspace)) else {
            return false;
        };
        if !jj::branch_file_entries(&body).any(|entry| entry == branch) {
            return false;
        }
        let Some(git_dir) = jj::store_git_dir(workspace) else {
            return false;
        };
        let mut cached = self.origin.lock().unwrap_or_else(PoisonError::into_inner);
        let Ok(config) = OriginConfig::read(git_dir) else {
            return false;
        };
        if let Some((previous, has_origin)) = cached.as_ref() {
            if previous == &config {
                return *has_origin;
            }
        }
        *cached = None;
        let Ok(has_origin) = jj::git_dir_has_origin(&config.git_dir) else {
            return false;
        };
        if OriginConfig::read(config.git_dir.clone()).is_ok_and(|after| after == config) {
            *cached = Some((config, has_origin));
        }
        has_origin
    }

    pub(crate) fn loader(&self) -> &RepoLoader {
        &self.loader
    }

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

    fn is_current(&self) -> bool {
        StoreIdentity::read(&self.repo_path, self.pack_dir.as_deref())
            .is_ok_and(|identity| identity == self.identity)
    }

    async fn settle(
        &self,
        path: &Path,
        slot: &mut Option<Settled>,
    ) -> Result<Option<Settled>, CoordinateResolutionError> {
        if let Some(settled) = slot.as_ref() {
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

    fn if_present(path: &Path) -> std::io::Result<Option<Self>> {
        match std::fs::metadata(path) {
            Ok(metadata) => Ok(Some(Self::of(&metadata, true))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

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
