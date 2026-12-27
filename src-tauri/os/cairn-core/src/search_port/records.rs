use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

pub const RECENT_PER_RUN: usize = 8;
const RECENT_RUNS: usize = 512;
const RECENT_TTL: Duration = Duration::from_secs(2 * 60 * 60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredResult {
    pub uri: String,
    pub kind: String,
}

pub fn section_rank(position: usize) -> i64 {
    -(position as i64 + 1)
}

pub fn short_commit(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

const VIEW_KEYS: &[&str] = &["offset", "limit", "format", "char_offset"];

pub fn normalise_for_match(uri: &str) -> String {
    let uri = uri.trim();
    let (base, query) = match uri.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (uri, None),
    };
    let base = cairn_uri::canonicalize_uri_identity(base.trim_end_matches('/'));
    let kept: Vec<&str> = query
        .into_iter()
        .flat_map(|query| query.split('&'))
        .filter(|pair| {
            let key = pair.split_once('=').map_or(*pair, |(key, _)| key);
            !pair.is_empty()
                && !VIEW_KEYS.contains(&key)
                && !cairn_common::query::GREP_MODIFIER_KEYS.contains(&key)
        })
        .collect();
    if kept.is_empty() {
        base
    } else {
        format!("{base}?{}", kept.join("&"))
    }
}

struct Remembered {
    id: i64,
    ranks: HashMap<String, i64>,
    committed: bool,
}

pub const RESERVE_BLOCK: i64 = 256;
const RESERVE_AHEAD: i64 = 64;

#[derive(Default)]
struct Minter {
    block: Option<Block>,
    reserving: bool,
}

struct Block {
    last: i64,
    reserved: i64,
}

struct RunSearches {
    touched: Instant,
    searches: VecDeque<Remembered>,
}

#[derive(Default)]
struct RecentSearches {
    runs: HashMap<String, RunSearches>,
    // WHY: Matched opens must survive recent-window eviction until the pending record write settles.
    pending: HashMap<i64, Vec<(i64, i64)>>,
}

#[derive(Default)]
pub struct SearchRecords {
    minter: Arc<Mutex<Minter>>,
    minted: AtomicI64,
    recent: Mutex<RecentSearches>,
    writing: Mutex<HashSet<i64>>,
    written: tokio::sync::Notify,
}

const WRITE_WAIT: Duration = Duration::from_secs(10);

impl SearchRecords {
    pub fn begin_write(&self, id: i64) {
        self.writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id);
    }

    pub fn end_write(&self, id: i64) {
        self.writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        self.written.notify_waiters();
    }

    pub async fn settled(&self, id: i64) {
        let settle = async {
            loop {
                let written = self.written.notified();
                tokio::pin!(written);
                written.as_mut().enable();
                if !self
                    .writing
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .contains(&id)
                {
                    return;
                }
                written.await;
            }
        };
        let _ = tokio::time::timeout(WRITE_WAIT, settle).await;
    }

    pub fn mint(&self, reserve: impl FnOnce(Reservation)) -> Option<i64> {
        let mut minter = self.minter.lock().unwrap_or_else(PoisonError::into_inner);
        let id = minter
            .block
            .as_mut()
            .filter(|block| block.last < block.reserved)
            .map(|block| {
                block.last += 1;
                block.last
            });
        let running_low = minter
            .block
            .as_ref()
            .is_none_or(|block| block.reserved - block.last <= RESERVE_AHEAD);
        if running_low && !minter.reserving {
            minter.reserving = true;
            let reservation = Reservation::new(&self.minter, &minter);
            drop(minter);
            reserve(reservation);
        } else {
            drop(minter);
        }
        if let Some(id) = id {
            self.minted.store(id, Ordering::SeqCst);
        }
        id
    }

    pub fn reserve_ahead(&self, reserve: impl FnOnce(Reservation)) {
        let mut minter = self.minter.lock().unwrap_or_else(PoisonError::into_inner);
        if minter.block.is_none() && !minter.reserving {
            minter.reserving = true;
            let reservation = Reservation::new(&self.minter, &minter);
            drop(minter);
            reserve(reservation);
        }
    }

    pub fn has_reserved_ids(&self) -> bool {
        self.minter
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .block
            .as_ref()
            .is_some_and(|block| block.last < block.reserved)
    }

    pub fn minted(&self) -> Option<i64> {
        Some(self.minted.load(Ordering::SeqCst)).filter(|id| *id > 0)
    }

    pub fn remember(&self, run_id: &str, id: i64, results: &[StoredResult]) {
        self.remember_from(run_id, id, 0, results, None);
    }

    pub fn remember_from(
        &self,
        run_id: &str,
        id: i64,
        first: usize,
        results: &[StoredResult],
        revision: Option<&str>,
    ) {
        let mut ranks = HashMap::new();
        for (position, result) in results.iter().enumerate() {
            let rank = (first + position) as i64 + 1;
            let address = normalise_for_match(&result.uri);
            if let Some((path, _)) = address
                .split_once("?branch=")
                .filter(|_| result.kind == "file")
            {
                ranks.entry(path.to_string()).or_insert(rank);
            }
            if let Some(revision) = revision {
                for commit in [revision, short_commit(revision)] {
                    ranks
                        .entry(format!("{address}?branch={commit}"))
                        .or_insert(rank);
                }
            }
            ranks.entry(address).or_insert(rank);
        }
        let now = Instant::now();
        let Ok(mut recent) = self.recent.lock() else {
            return;
        };
        let recent = &mut recent.runs;
        recent.retain(|_, run| now.duration_since(run.touched) < RECENT_TTL);
        if recent.len() >= RECENT_RUNS && !recent.contains_key(run_id) {
            if let Some(oldest) = recent
                .iter()
                .min_by_key(|(_, run)| run.touched)
                .map(|(run_id, _)| run_id.clone())
            {
                recent.remove(&oldest);
            }
        }
        let run = recent
            .entry(run_id.to_string())
            .or_insert_with(|| RunSearches {
                touched: now,
                searches: VecDeque::new(),
            });
        run.touched = now;
        run.searches.push_back(Remembered {
            id,
            ranks,
            committed: false,
        });
        while run.searches.len() > RECENT_PER_RUN {
            run.searches.pop_front();
        }
    }

    pub fn remember_section(&self, run_id: &str, id: i64, section: &[StoredResult]) {
        let Ok(mut recent) = self.recent.lock() else {
            return;
        };
        let Some(search) = recent
            .runs
            .get_mut(run_id)
            .and_then(|run| run.searches.iter_mut().find(|search| search.id == id))
        else {
            return;
        };
        for (position, result) in section.iter().enumerate() {
            search
                .ranks
                .entry(normalise_for_match(&result.uri))
                .or_insert(section_rank(position));
        }
    }

    pub fn searched(&self, run_id: &str) -> bool {
        self.recent
            .lock()
            .is_ok_and(|recent| recent.runs.contains_key(run_id))
    }

    pub fn note_open(&self, run_id: &str, uri: &str, at: i64) -> Option<(i64, i64)> {
        let mut recent = self.recent.lock().ok()?;
        let run = recent.runs.get_mut(run_id)?;
        if run.touched.elapsed() >= RECENT_TTL {
            return None;
        }
        let search = run
            .searches
            .iter_mut()
            .rev()
            .find(|search| search.ranks.contains_key(uri))?;
        let rank = search.ranks[uri];
        if search.committed {
            return Some((search.id, rank));
        }
        let id = search.id;
        let pending = recent.pending.entry(id).or_default();
        if !pending.iter().any(|(seen, _)| *seen == rank) {
            pending.push((rank, at));
        }
        None
    }

    pub fn committed(&self, run_id: &str, id: i64) -> Vec<(i64, i64)> {
        let Ok(mut recent) = self.recent.lock() else {
            return Vec::new();
        };
        if let Some(search) = recent
            .runs
            .get_mut(run_id)
            .and_then(|run| run.searches.iter_mut().find(|search| search.id == id))
        {
            search.committed = true;
        }
        recent.pending.remove(&id).unwrap_or_default()
    }

    pub fn failed(&self, run_id: &str, id: i64) {
        if let Ok(mut recent) = self.recent.lock() {
            if let Some(run) = recent.runs.get_mut(run_id) {
                run.searches.retain(|search| search.id != id);
            }
            recent.pending.remove(&id);
        }
    }
}

pub struct Reservation {
    minter: Arc<Mutex<Minter>>,
    floor: Option<i64>,
}

impl Reservation {
    fn new(minter: &Arc<Mutex<Minter>>, state: &Minter) -> Self {
        Self {
            minter: Arc::clone(minter),
            floor: state.block.as_ref().map(|block| block.reserved),
        }
    }

    pub fn floor(&self) -> Option<i64> {
        self.floor
    }

    pub fn high_watermark(&self, floor: i64) -> i64 {
        floor + RESERVE_BLOCK
    }

    pub fn complete(self, floor: i64) {
        let reserved = self.high_watermark(floor);
        let mut minter = self.minter.lock().unwrap_or_else(PoisonError::into_inner);
        match minter.block.as_mut() {
            Some(block) => block.reserved = block.reserved.max(reserved),
            None => {
                minter.block = Some(Block {
                    last: floor,
                    reserved,
                })
            }
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.minter
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reserving = false;
    }
}
