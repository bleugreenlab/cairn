use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use cairn_db::turso::Value;

use crate::embeddings::turns::{elapsed_ms, Decline, LaneTiming, QueryVector};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub(crate) const STORED_DEPTH: usize = 100;

const RECENT_PER_RUN: usize = 8;
const RECENT_RUNS: usize = 512;
const RECENT_TTL: Duration = Duration::from_secs(2 * 60 * 60);

#[derive(Debug, Clone)]
pub(crate) struct SearchTiming {
    started: Instant,
    pub lexical_ms: Option<u64>,
    pub embed_wait_ms: Option<u64>,
    pub embed_ms: Option<u64>,
    pub vector_load_ms: Option<u64>,
    pub scan_ms: Option<u64>,
    pub resolve_ms: Option<u64>,
    pub fuse_ms: Option<u64>,
    pub cold: bool,
    pub background_in_flight: bool,
    pub decline: Option<Decline>,
    pub query_vector: Option<QueryVector>,
    pub(super) web: WebAudit,
    pub(super) call: SearchCall,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Carrier {
    Search,
    Read,
}

impl Carrier {
    fn as_str(self) -> &'static str {
        match self {
            Self::Search => "search",
            Self::Read => "read",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchCall {
    pub carrier: Carrier,
    pub batch_size: usize,
}

impl Default for SearchCall {
    fn default() -> Self {
        Self {
            carrier: Carrier::Read,
            batch_size: 1,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TreeSearched {
    pub revision: Option<String>,
    pub files: usize,
    pub first: usize,
}

impl SearchTiming {
    pub(crate) fn starting_at(started: Instant) -> Self {
        Self {
            started,
            lexical_ms: None,
            embed_wait_ms: None,
            embed_ms: None,
            vector_load_ms: None,
            scan_ms: None,
            resolve_ms: None,
            fuse_ms: None,
            cold: false,
            background_in_flight: false,
            decline: None,
            query_vector: None,
            web: WebAudit::default(),
            call: super::run::current_call(),
        }
    }

    pub(crate) fn absorb(&mut self, lane: &LaneTiming) {
        self.embed_wait_ms = lane.embed_started.map(|sent| {
            u64::try_from(sent.saturating_duration_since(self.started).as_millis())
                .unwrap_or(u64::MAX)
        });
        self.embed_ms = lane.embed_ms;
        self.vector_load_ms = lane.vector_load_ms;
        self.scan_ms = lane.scan_ms;
        self.cold = lane.cold;
        self.background_in_flight = lane.background_in_flight;
        self.decline = lane.decline;
        self.query_vector = lane.query_vector.clone();
    }

    pub(crate) fn started(&self) -> Instant {
        self.started
    }

    pub(crate) fn total_ms(&self) -> u64 {
        elapsed_ms(self.started)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Blended,
    Lexical,
    Web,
    Pattern,
    Structure,
    Names,
}

impl Mode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Blended => "blended",
            Self::Lexical => "lexical",
            Self::Web => "web",
            Self::Pattern => "pattern",
            Self::Structure => "structure",
            Self::Names => "names",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct WebAudit {
    pub status: Option<&'static str>,
    pub refusal: Option<&'static str>,
    pub hits: Option<usize>,
    pub ms: Option<u64>,
    pub redirect: Option<cairn_uri::legacy::Legacy>,
    pub call: Option<OutboundCall>,
}

#[derive(Debug, Clone)]
pub(super) struct OutboundCall {
    pub at: i64,
    pub principal: String,
    pub run_id: String,
    pub automatic: bool,
    pub provider: String,
    pub credential: String,
    pub outcome: &'static str,
    pub duration_ms: u64,
    pub hits: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredResult {
    pub uri: String,
    pub kind: String,
}

#[derive(Debug, Clone)]
pub(crate) struct SearchRecord {
    pub id: i64,
    pub created_at: i64,
    pub scope_kind: &'static str,
    pub mode: Mode,
    pub timing: SearchTiming,
    pub total_ms: u64,
    pub hits: usize,
    pub run_id: Option<String>,
    pub project_id: Option<String>,
    pub scope_uri: String,
    pub query: String,
    pub filters: String,
    pub results: Vec<StoredResult>,
    pub section: Vec<StoredResult>,
    pub tree: Option<TreeSearched>,
}

fn section_rank(position: usize) -> i64 {
    -(position as i64 + 1)
}

pub(crate) fn caller_of(run_id: Option<&str>) -> Option<String> {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(run_id?.as_bytes());
    Some(
        digest[..8]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    )
}

pub(crate) fn query_key(query: &str) -> String {
    query
        .split_whitespace()
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) fn short_commit(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

const VIEW_KEYS: &[&str] = &["offset", "limit", "format", "char_offset"];

pub(crate) fn normalise_for_match(uri: &str) -> String {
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

const RESERVE_BLOCK: i64 = 256;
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
    fn begin_write(&self, id: i64) {
        self.writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id);
    }

    fn end_write(&self, id: i64) {
        self.writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        self.written.notify_waiters();
    }

    pub(crate) async fn settled(&self, id: i64) {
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

    pub(crate) fn mint(&self, db: &Arc<LocalDb>) -> Option<i64> {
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
            cairn_common::task::spawn(reserve(Arc::clone(&self.minter), Arc::clone(db)));
        }
        drop(minter);
        if let Some(id) = id {
            self.minted.store(id, Ordering::SeqCst);
        }
        id
    }

    pub(crate) fn reserve_ahead(&self, db: &Arc<LocalDb>) {
        let mut minter = self.minter.lock().unwrap_or_else(PoisonError::into_inner);
        if minter.block.is_none() && !minter.reserving {
            minter.reserving = true;
            cairn_common::task::spawn(reserve(Arc::clone(&self.minter), Arc::clone(db)));
        }
    }

    #[cfg(test)]
    pub(crate) async fn reserved(&self, db: &Arc<LocalDb>) {
        self.reserve_ahead(db);
        for _ in 0..500 {
            let free = {
                let minter = self.minter.lock().unwrap_or_else(PoisonError::into_inner);
                minter.block.as_ref().is_some_and(|b| b.last < b.reserved)
            };
            if free {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("no search id block was reserved");
    }

    pub(crate) fn minted(&self) -> Option<i64> {
        Some(self.minted.load(Ordering::SeqCst)).filter(|id| *id > 0)
    }

    pub(crate) fn remember(&self, run_id: &str, id: i64, results: &[StoredResult]) {
        self.remember_from(run_id, id, 0, results, None);
    }

    pub(crate) fn remember_from(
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
                .filter(|_| result.kind == super::grant::FILE_KIND)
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

    pub(crate) fn remember_section(&self, run_id: &str, id: i64, section: &[StoredResult]) {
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

    pub(crate) fn searched(&self, run_id: &str) -> bool {
        self.recent
            .lock()
            .is_ok_and(|recent| recent.runs.contains_key(run_id))
    }

    pub(crate) fn note_open(&self, run_id: &str, uri: &str, at: i64) -> Option<(i64, i64)> {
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

    fn committed(&self, run_id: &str, id: i64) -> Vec<(i64, i64)> {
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

    fn failed(&self, run_id: &str, id: i64) {
        if let Ok(mut recent) = self.recent.lock() {
            if let Some(run) = recent.runs.get_mut(run_id) {
                run.searches.retain(|search| search.id != id);
            }
            recent.pending.remove(&id);
        }
    }
}

pub(crate) fn record(db: Arc<LocalDb>, records: Arc<SearchRecords>, search: SearchRecord) {
    records.begin_write(search.id);
    cairn_common::task::spawn(async move {
        let (id, run_id) = (search.id, search.run_id.clone());
        let call = search.timing.web.call.clone();
        let saved = match insert(&db, search).await {
            Ok(()) => Some(id),
            Err(error) => {
                log::debug!("search: recording a search failed: {error}");
                None
            }
        };
        records.end_write(id);
        if let Some(run_id) = run_id {
            if saved.is_some() {
                for (rank, at) in records.committed(&run_id, id) {
                    mark_opened(db.clone(), id, rank, at);
                }
            } else {
                records.failed(&run_id, id);
            }
        }
        if let Some(call) = call {
            write_call(&db, &call, saved).await;
        }
    });
}

pub(super) fn record_call(db: Arc<LocalDb>, call: Option<OutboundCall>) {
    if let Some(call) = call {
        cairn_common::task::spawn(async move {
            write_call(&db, &call, None).await;
        });
    }
}

async fn write_call(db: &LocalDb, call: &OutboundCall, id: Option<i64>) {
    if let Err(error) = insert_call(db, call, id).await {
        log::warn!("search: recording an outbound call failed: {error}");
    }
}

async fn insert_call(
    db: &LocalDb,
    call: &OutboundCall,
    search_read_id: Option<i64>,
) -> DbResult<()> {
    let text = |s: &str| Value::Text(s.to_string());
    let hits = call.hits.map_or(Value::Null, |hits| {
        Value::Integer(i64::try_from(hits).unwrap_or(i64::MAX))
    });
    db.execute(
        "INSERT INTO outbound_calls (created_at, principal, run_id, initiation, slot, provider,
         credential_ref, outcome, result_count, duration_ms, search_read_id)
         VALUES (?1, ?2, ?3, ?4, 'web-search', ?5, ?6, ?7, ?8, ?9, ?10)",
        vec![
            Value::Integer(call.at),
            text(&call.principal),
            text(&call.run_id),
            text(if call.automatic {
                "automatic"
            } else {
                "explicit"
            }),
            text(&call.provider),
            text(&call.credential),
            text(call.outcome),
            hits,
            Value::Integer(i64::try_from(call.duration_ms).unwrap_or(i64::MAX)),
            search_read_id.map_or(Value::Null, Value::Integer),
        ],
    )
    .await
    .map(drop)
}

async fn reserve(minter: Arc<Mutex<Minter>>, db: Arc<LocalDb>) {
    let outcome = extend(&minter, &db).await;
    let mut minter = minter.lock().unwrap_or_else(PoisonError::into_inner);
    minter.reserving = false;
    match outcome {
        Ok((floor, reserved)) => match minter.block.as_mut() {
            Some(block) => block.reserved = block.reserved.max(reserved),
            None => {
                minter.block = Some(Block {
                    last: floor,
                    reserved,
                })
            }
        },
        Err(error) => log::debug!("search: reserving search ids failed: {error}"),
    }
}

async fn extend(minter: &Mutex<Minter>, db: &LocalDb) -> DbResult<(i64, i64)> {
    let current = minter
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .block
        .as_ref()
        .map(|block| block.reserved);
    let floor = match current {
        Some(reserved) => reserved,
        None => db
            .query_all(
                "SELECT MAX(COALESCE((SELECT high FROM search_id_watermark WHERE id = 1), 0), \
                 COALESCE((SELECT MAX(id) FROM search_reads), 0))",
                (),
                |row| row.i64(0),
            )
            .await?
            .into_iter()
            .next()
            .unwrap_or(0),
    };
    let reserved = floor + RESERVE_BLOCK;
    db.execute(
        "INSERT INTO search_id_watermark (id, high) VALUES (1, ?1) \
         ON CONFLICT(id) DO UPDATE SET high = MAX(high, excluded.high)",
        vec![Value::Integer(reserved)],
    )
    .await?;
    Ok((floor, reserved))
}

pub(crate) fn mark_opened(db: Arc<LocalDb>, search_id: i64, rank: i64, at: i64) {
    cairn_common::task::spawn(async move {
        if let Err(error) = write_opened(&db, search_id, rank, at).await {
            log::debug!("search: marking a result opened failed: {error}");
        }
    });
}

async fn write_opened(db: &LocalDb, search_id: i64, rank: i64, at: i64) -> DbResult<()> {
    db.execute(
        "UPDATE search_results SET opened_at = MIN(COALESCE(opened_at, ?1), ?1) \
         WHERE search_id = ?2 AND rank = ?3",
        vec![
            Value::Integer(at),
            Value::Integer(search_id),
            Value::Integer(rank),
        ],
    )
    .await
    .map(drop)
}

pub(crate) fn count_reread(db: Arc<LocalDb>, search_id: i64) {
    cairn_common::task::spawn(async move {
        if let Err(error) = db
            .execute(
                "UPDATE search_reads SET rereads = rereads + 1, last_reread_at = ?1 WHERE id = ?2",
                vec![Value::Integer(now_ms()), Value::Integer(search_id)],
            )
            .await
        {
            log::debug!("search: counting a stored search's read failed: {error}");
        }
    });
}

const RESULTS_PER_INSERT: usize = 100;

async fn insert(db: &LocalDb, search: SearchRecord) -> DbResult<()> {
    let job_id = match search.run_id.as_deref() {
        Some(run_id) => cairn_core_base::run_context::lookup_run_by_id(db, run_id)
            .await
            .ok()
            .map(|run| run.job_id),
        None => None,
    };
    let ms = |value: Option<u64>| {
        value.map_or(Value::Null, |ms| {
            Value::Integer(i64::try_from(ms).unwrap_or(i64::MAX))
        })
    };
    let text = |value: Option<String>| value.map_or(Value::Null, Value::Text);
    let timing = &search.timing;
    let query = (search.mode != Mode::Web
        && timing.web.status != Some("auto")
        && timing.web.call.is_none())
    .then(|| super::resource::Scrubber::new().scrub(&search.query));
    let (vector, model, dims) = match &timing.query_vector {
        Some(vector) => (
            Value::Blob(
                vector
                    .values
                    .iter()
                    .flat_map(|value| value.to_le_bytes())
                    .collect(),
            ),
            Value::Text(vector.model.clone()),
            Value::Integer(i64::from(vector.dims)),
        ),
        None => (Value::Null, Value::Null, Value::Null),
    };
    let params: Vec<Value> = vec![
        Value::Integer(search.id),
        Value::Integer(search.created_at),
        Value::Text(search.scope_kind.to_string()),
        Value::Text(search.mode.as_str().to_string()),
        ms(timing.lexical_ms),
        ms(timing.embed_wait_ms),
        ms(timing.embed_ms),
        ms(timing.vector_load_ms),
        ms(timing.scan_ms),
        ms(timing.resolve_ms),
        ms(timing.fuse_ms),
        ms(Some(search.total_ms)),
        Value::Integer(i64::from(timing.cold)),
        Value::Integer(i64::from(timing.background_in_flight)),
        text(timing.decline.map(|decline| decline.as_str().to_string())),
        Value::Integer(i64::try_from(search.hits).unwrap_or(i64::MAX)),
        text(caller_of(search.run_id.as_deref())),
        text(search.run_id.clone()),
        text(job_id),
        text(search.project_id.clone()),
        Value::Text(search.scope_uri.clone()),
        text(query.as_deref().map(query_key)),
        text(query),
        Value::Text(search.filters.clone()),
        Value::Integer(search.results.len() as i64),
        vector,
        model,
        dims,
        text(timing.web.status.map(str::to_string)),
        text(timing.web.refusal.map(str::to_string)),
        ms(timing.web.hits.and_then(|hits| u64::try_from(hits).ok())),
        ms(timing.web.ms),
        text(timing.web.redirect.map(|legacy| legacy.name().to_string())),
        Value::Text(timing.call.carrier.as_str().to_string()),
        Value::Integer(i64::try_from(timing.call.batch_size).unwrap_or(i64::MAX)),
        text(search.tree.as_ref().and_then(|tree| tree.revision.clone())),
        ms(search
            .tree
            .as_ref()
            .and_then(|tree| u64::try_from(tree.files).ok())),
    ];
    let id = search.id;
    let first = search.tree.as_ref().map_or(0, |tree| tree.first);
    let ranked: Vec<(i64, StoredResult)> = search
        .results
        .into_iter()
        .enumerate()
        .map(|(position, result)| ((first + position) as i64 + 1, result))
        .chain(
            search
                .section
                .into_iter()
                .enumerate()
                .map(|(position, result)| (section_rank(position), result)),
        )
        .collect();
    db.write(move |conn| {
        let params = params.clone();
        let ranked = ranked.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO search_reads (id, created_at, scope_kind, mode, lexical_ms, \
                 embed_wait_ms, embed_ms, vector_load_ms, scan_ms, resolve_ms, fuse_ms, total_ms, \
                 cold, background_in_flight, decline, hits, caller, run_id, job_id, project_id, \
                 scope_uri, query_key, query, filters, stored, query_vector, vector_model, \
                 vector_dims, web, web_refusal, web_hits, web_ms, redirected_from, carrier, \
                 batch_size, revision, matched_files) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, \
                 ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, \
                 ?34, ?35, ?36, ?37)",
                params,
            )
            .await?;
            for page in ranked.chunks(RESULTS_PER_INSERT) {
                let rows = vec!["(?, ?, ?, ?)"; page.len()].join(", ");
                let values: Vec<Value> = page
                    .iter()
                    .flat_map(|(rank, result)| {
                        [
                            Value::Integer(id),
                            Value::Integer(*rank),
                            Value::Text(result.uri.clone()),
                            Value::Text(result.kind.clone()),
                        ]
                    })
                    .collect();
                conn.execute(
                    &format!(
                        "INSERT INTO search_results (search_id, rank, uri, kind) VALUES {rows}"
                    ),
                    values,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_matches_its_result_whatever_page_or_view_it_names() {
        let stored = normalise_for_match("cairn://p/Cairn/9051/1/builder/chat/turn/3");
        for read in [
            "cairn://p/cairn/9051/1/builder/chat/turn/3?offset=10&limit=5",
            "cairn://p/cairn/9051/1/builder/chat/turn/3/",
            "cairn://p/CAIRN/9051/1/builder/chat/turn/3?grep=foo&-C=2",
        ] {
            assert_eq!(normalise_for_match(read), stored, "{read}");
        }
        assert_ne!(
            normalise_for_match("cairn://p/cairn/messages?issue=7"),
            normalise_for_match("cairn://p/cairn/messages"),
            "a key that names the target stays"
        );
    }

    #[test]
    fn a_run_remembers_its_newest_searches_only() {
        let records = SearchRecords::default();
        let result = |uri: &str| StoredResult {
            uri: uri.to_string(),
            kind: "issue".to_string(),
        };
        records.remember(
            "run",
            1,
            &[result("cairn://p/a/1"), result("cairn://p/a/2")],
        );
        records.remember("run", 2, &[result("cairn://p/a/2")]);
        for id in [1, 2] {
            records.committed("run", id);
        }
        assert_eq!(records.note_open("run", "cairn://p/a/2", 5), Some((2, 1)));
        assert_eq!(records.note_open("run", "cairn://p/a/1", 5), Some((1, 1)));
        assert_eq!(records.note_open("other", "cairn://p/a/1", 5), None);
        for id in 3..3 + RECENT_PER_RUN as i64 {
            records.remember("run", id, &[]);
        }
        assert_eq!(records.note_open("run", "cairn://p/a/1", 5), None);
    }

    #[test]
    fn a_file_result_is_opened_with_or_without_the_commit_searched() {
        let commit = "8cb642f6c8e3cacab731c6e4d115a772d9d86ada";
        let records = SearchRecords::default();
        let result = StoredResult {
            uri: "file:src/a.rs?offset=6".to_string(),
            kind: "file".to_string(),
        };
        records.remember_from("run", 1, 4, &[result], Some(commit));
        records.committed("run", 1);
        for read in [
            "file:src/a.rs?offset=2&limit=9".to_string(),
            format!("file:src/a.rs?branch={commit}"),
            "file:src/a.rs?branch=8cb642f6c8e3&offset=6".to_string(),
        ] {
            assert_eq!(
                records.note_open("run", &normalise_for_match(&read), 5),
                Some((1, 5)),
                "{read}"
            );
        }
        assert_eq!(
            records.note_open("run", "file:src/a.rs?branch=main", 5),
            None
        );
    }

    #[test]
    fn an_open_before_the_record_commits_waits_for_it() {
        let records = SearchRecords::default();
        let result = StoredResult {
            uri: "cairn://p/a/7".to_string(),
            kind: "issue".to_string(),
        };
        records.remember("run", 9, &[result]);
        assert_eq!(records.note_open("run", "cairn://p/a/7", 100), None);
        assert_eq!(records.note_open("run", "cairn://p/a/7", 200), None);
        assert_eq!(
            records.committed("run", 9),
            vec![(1, 100)],
            "the first open stands"
        );
        assert_eq!(records.note_open("run", "cairn://p/a/7", 300), Some((9, 1)));

        records.remember(
            "run",
            10,
            &[StoredResult {
                uri: "cairn://p/a/8".to_string(),
                kind: "issue".to_string(),
            }],
        );
        assert_eq!(records.note_open("run", "cairn://p/a/8", 400), None);
        for id in 11..11 + RECENT_PER_RUN as i64 {
            records.remember("run", id, &[]);
        }
        assert_eq!(records.note_open("run", "cairn://p/a/8", 500), None);
        assert_eq!(records.committed("run", 10), vec![(1, 400)]);
    }

    #[tokio::test]
    async fn the_earliest_open_stands_whichever_write_lands_first() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("opens.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO search_results (search_id, rank, uri, kind) VALUES (1, 1, 'cairn://p/a/7', 'issue')",
        )
        .await
        .unwrap();
        write_opened(&db, 1, 1, 200).await.unwrap();
        write_opened(&db, 1, 1, 100).await.unwrap();
        write_opened(&db, 1, 1, 300).await.unwrap();
        let opened: i64 = db
            .query_one("SELECT opened_at FROM search_results", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(opened, 100);
    }

    #[tokio::test]
    async fn minting_never_waits_on_the_reservation_write() {
        let config = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(config.path().join("mint.db"))
                .await
                .unwrap(),
        );
        let records = SearchRecords::default();
        // WHY: The current-thread runtime cannot run the spawned reservation until this task yields.
        assert_eq!(records.mint(&db), None, "no block is reserved yet");
        assert_eq!(records.mint(&db), None, "one reservation in flight");
        records.reserved(&db).await;
        let first = records.mint(&db).unwrap();
        let mut last = first;
        for _ in 1..(RESERVE_BLOCK * 2) {
            match records.mint(&db) {
                Some(id) => {
                    assert_eq!(id, last + 1);
                    last = id;
                }
                None => tokio::task::yield_now().await,
            }
        }
        assert!(
            last >= first + RESERVE_BLOCK,
            "the next block was reserved ahead"
        );
    }

    #[tokio::test]
    async fn a_minted_id_is_never_reused() {
        let config = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(config.path().join("mint.db"))
                .await
                .unwrap(),
        );
        let first = SearchRecords::default();
        first.reserved(&db).await;
        let a = first.mint(&db).unwrap();
        let b = first.mint(&db).unwrap();
        assert_eq!(b, a + 1);
        let restarted = SearchRecords::default();
        restarted.reserved(&db).await;
        let c = restarted.mint(&db).unwrap();
        assert!(c > b, "{c} after {b}");
        db.execute_script(format!(
            "INSERT INTO search_reads (id, created_at, scope_kind, mode, total_ms, cold, \
             background_in_flight, hits) VALUES ({c}, 1, 'project', 'lexical', 1, 0, 0, 0); \
             DELETE FROM search_reads;"
        ))
        .await
        .unwrap();
        let again = SearchRecords::default();
        again.reserved(&db).await;
        assert!(again.mint(&db).unwrap() > c);
    }
}
