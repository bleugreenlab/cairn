use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};

use cairn_common::executor_protocol::CommandResourceIdentity;
use cairn_core_base::storage::LocalDb;

pub const PROFILE_READ_TTL_MS: u64 = 30_000;

const MAX_MEMOIZED: usize = 16_384;

struct Memo {
    revision: u64,
    read_at_unix_ms: u64,
    value: Arc<dyn Any + Send + Sync>,
}

#[derive(Default)]
struct Reads {
    revisions: HashMap<u64, u64>,
    needs_epochs: HashMap<u64, u64>,
    scopes: HashMap<(u64, String), u64>,
    memos: HashMap<(u64, String), Memo>,
}

impl Reads {
    fn revision(&self, instance: u64) -> u64 {
        self.revisions.get(&instance).copied().unwrap_or(0)
    }
}

static READS: LazyLock<Mutex<Reads>> = LazyLock::new(Default::default);

fn reads() -> MutexGuard<'static, Reads> {
    READS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub struct Lookup {
    instance: u64,
    key: String,
    revision: u64,
}

impl Lookup {
    pub fn new(db: &LocalDb, key: String) -> Self {
        let instance = db.instance();
        let revision = reads().revision(instance);
        Self {
            instance,
            key,
            revision,
        }
    }

    pub fn hit<T: Clone + 'static>(&self) -> Option<T> {
        let now = super::unix_time_ms();
        let reads = reads();
        let memo = reads.memos.get(&(self.instance, self.key.clone()))?;
        (memo.revision == self.revision
            && now.saturating_sub(memo.read_at_unix_ms) < PROFILE_READ_TTL_MS)
            .then(|| memo.value.downcast_ref::<T>().cloned())
            .flatten()
    }

    pub fn keep<T: Clone + Send + Sync + 'static>(self, read: &Result<T, String>) {
        let Ok(value) = read else {
            return;
        };
        let now = super::unix_time_ms();
        let mut reads = reads();
        let revision = reads.revision(self.instance);
        if revision != self.revision {
            return;
        }
        if reads.memos.len() >= MAX_MEMOIZED {
            let revisions = reads.revisions.clone();
            reads.memos.retain(|(instance, _), memo| {
                memo.revision == revisions.get(instance).copied().unwrap_or(0)
                    && now.saturating_sub(memo.read_at_unix_ms) < PROFILE_READ_TTL_MS
            });
            if reads.memos.len() >= MAX_MEMOIZED {
                reads.memos.clear();
            }
        }
        reads.memos.insert(
            (self.instance, self.key),
            Memo {
                revision,
                read_at_unix_ms: now,
                value: Arc::new(value.clone()),
            },
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeedsStamp {
    epoch: u64,
    scoped: u64,
}

pub fn identity_scope(identity: &CommandResourceIdentity) -> String {
    format!("identity\u{1f}{}:{}", identity.version, identity.key)
}

pub fn suite_scopes(suite_key: &str) -> Vec<String> {
    let mut scopes = vec![format!("suite\u{1f}{suite_key}")];
    if let Some((project_id, _)) = suite_key.split_once('/') {
        scopes.push(format!("project\u{1f}{project_id}"));
    }
    scopes
}

pub fn needs_stamp(db: &LocalDb, scopes: &[String]) -> NeedsStamp {
    let instance = db.instance();
    let reads = reads();
    NeedsStamp {
        epoch: reads.needs_epochs.get(&instance).copied().unwrap_or(0),
        scoped: scopes
            .iter()
            .map(|scope| {
                reads
                    .scopes
                    .get(&(instance, scope.clone()))
                    .copied()
                    .unwrap_or(0)
            })
            .sum(),
    }
}

static NEEDS_MOVED: LazyLock<tokio::sync::watch::Sender<u64>> =
    LazyLock::new(|| tokio::sync::watch::channel(0).0);

pub fn needs_moved() -> tokio::sync::watch::Receiver<u64> {
    NEEDS_MOVED.subscribe()
}

enum Taught {
    Anything,
    Scopes(Vec<String>),
    NoNeeds,
}

pub struct Writing {
    instance: u64,
    taught: Taught,
}

impl Writing {
    pub fn of(db: &LocalDb) -> Self {
        Self {
            instance: db.instance(),
            taught: Taught::Anything,
        }
    }

    pub fn teaching(db: &LocalDb, scopes: Vec<String>) -> Self {
        Self {
            instance: db.instance(),
            taught: Taught::Scopes(scopes),
        }
    }

    pub fn apart_from_needs(db: &LocalDb) -> Self {
        Self {
            instance: db.instance(),
            taught: Taught::NoNeeds,
        }
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        let mut reads = reads();
        *reads.revisions.entry(self.instance).or_default() += 1;
        match &self.taught {
            Taught::Anything => *reads.needs_epochs.entry(self.instance).or_default() += 1,
            Taught::Scopes(scopes) => {
                for scope in scopes {
                    *reads
                        .scopes
                        .entry((self.instance, scope.clone()))
                        .or_default() += 1;
                }
            }
            Taught::NoNeeds => return,
        }
        drop(reads);
        NEEDS_MOVED.send_modify(|moved| *moved = moved.wrapping_add(1));
    }
}
