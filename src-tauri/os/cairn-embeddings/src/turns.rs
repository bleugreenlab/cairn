use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use super::embedder::{Corpus, Embed, EmbedFailure, Embedded, Lane, Purpose, VectorKey};
use super::space::{Reconciled, SpaceKeeper, Trigger};
use super::turn_index::{self, TurnIndex};
use super::vector;
use super::{extract_embeddable_text, truncate_chars, EMBED_TEXT_BUDGET};
use cairn_core_base::storage::events::history::{
    archived_run_sql, archived_session_sql, HistoryReader,
};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Value};

#[doc(hidden)]
pub const EMBED_BATCH: usize = 16;

#[doc(hidden)]
pub const EMBED_BATCH_CHARS: usize = 48_000;

pub const SWEEP_LIMIT: usize = 64;

const SWEEP_IDLE_SECS: u64 = 60;

const SWEEP_BACKLOG_PAUSE_SECS: u64 = 2;

const BOUNDARY_RETRY_SECS: u64 = 300;

pub(crate) const REJECTED_PAUSE_SECS: u64 = 300;

#[doc(hidden)]
pub const DEFERRED_DIMS: i32 = -1;

const DEFERRED_RETRY_SECS: u64 = 1800;

#[doc(hidden)]
pub const WALK_WINDOW: usize = 1024;

#[doc(hidden)]
pub const OPEN_REVISIT: usize = 256;

const OPEN_HORIZON_SECS: i64 = 24 * 60 * 60;

const VISIBILITY_GRACE_SECS: i64 = 60;

#[doc(hidden)]
pub const CONTENT_EVENT_TYPES: &[&str] = &["assistant", "user", "text"];

fn archived_turn_sql(db: &LocalDb) -> String {
    if !db.has_evicted_history() {
        return "0".to_string();
    }
    format!(
        "({} OR (t.run_id IS NULL AND {}))",
        archived_run_sql(db, "t.run_id"),
        archived_session_sql(db, "t.session_id")
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTurn {
    pub turn_id: String,
    pub session_id: String,
    pub job_id: Option<String>,
    pub project_id: Option<String>,
    pub sequence: i32,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepSummary {
    pub embedded: usize,
    pub tombstoned: usize,
    pub deferred: usize,
    pub remaining: bool,
    pub last_turn: Option<String>,
    pub examined: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SweepError {
    Embedding(EmbedFailure),
    Storage(String),
}

impl std::fmt::Display for SweepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Embedding(failure) => failure.fmt(f),
            Self::Storage(error) => f.write_str(error),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassFailure {
    Gate,
    Refused,
    Storage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    Live {
        floor: Option<i64>,
    },
    History {
        floor: Option<i64>,
    },
    Deferred {
        since: Option<i64>,
        after: Option<String>,
    },
}

pub fn spawn_turn_embedding_sweep(
    keeper: Arc<SpaceKeeper>,
    consented: Arc<dyn Fn() -> bool + Send + Sync>,
) {
    cairn_common::task::spawn(async move {
        let mut sweep = TurnSweep::new(keeper.clone());
        loop {
            let wait = sweep.step(consented()).await;
            keeper.rest(Duration::from_secs(wait)).await;
        }
    });
}

#[doc(hidden)]
pub struct TurnSweep {
    keeper: Arc<SpaceKeeper>,
    generation: u64,
    last_retry: Option<std::time::Instant>,
    deferred_after: Option<String>,
}

impl TurnSweep {
    #[doc(hidden)]
    pub fn new(keeper: Arc<SpaceKeeper>) -> Self {
        Self {
            generation: keeper.generation(),
            keeper,
            last_retry: None,
            deferred_after: None,
        }
    }

    #[doc(hidden)]
    pub async fn step(&mut self, consented: bool) -> u64 {
        let db = self.keeper.db().clone();
        let embedder = self.keeper.embedder().clone();
        let embedder = embedder.as_ref();
        match self.keeper.reconcile(Trigger::Sweep).await {
            Ok(Reconciled::Unresolved) => return SWEEP_IDLE_SECS,
            Ok(Reconciled::Unchanged | Reconciled::Recorded | Reconciled::Switched) => {}
            Err(error) => {
                log::warn!("turn embeddings: reconciling the embedding space failed: {error}");
                return BOUNDARY_RETRY_SECS;
            }
        }

        let generation = self.keeper.generation();
        if generation != self.generation {
            self.generation = generation;
            self.last_retry = None;
            self.deferred_after = None;
        }

        let Some(boundary) = install_boundary(&db).await else {
            return BOUNDARY_RETRY_SECS;
        };
        if embedder.active(Corpus::Turns).is_none() {
            return SWEEP_IDLE_SECS;
        }
        let floor = (!consented).then_some(boundary);
        let paused = self.keeper.holds_backfill().await;

        let mut backlog = false;
        let mut failed: Option<u64> = None;
        let scopes = if paused {
            vec![Scope::Live { floor }]
        } else {
            vec![Scope::Live { floor }, Scope::History { floor }]
        };
        for scope in scopes {
            match run_pass(&db, embedder, scope).await {
                Ok(summary) => backlog |= summary.remaining,
                Err(failure) => {
                    failed = Some(failed.unwrap_or(0).max(failure_wait(embedder, failure)))
                }
            }
        }

        let retry_due = self
            .last_retry
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(DEFERRED_RETRY_SECS));
        if retry_due && !paused {
            self.last_retry = Some(std::time::Instant::now());
            let deferred = Scope::Deferred {
                since: floor,
                after: self.deferred_after.clone(),
            };
            match run_pass(&db, embedder, deferred).await {
                Ok(summary) => {
                    self.deferred_after = summary.remaining.then_some(summary.last_turn).flatten();
                }
                Err(failure) => {
                    failed = Some(failed.unwrap_or(0).max(failure_wait(embedder, failure)))
                }
            }
        }

        failed.unwrap_or(if backlog {
            SWEEP_BACKLOG_PAUSE_SECS
        } else {
            SWEEP_IDLE_SECS
        })
    }
}

fn failure_wait(embedder: &dyn Embed, failure: PassFailure) -> u64 {
    match failure {
        PassFailure::Gate => gate_wait(embedder),
        PassFailure::Refused => REJECTED_PAUSE_SECS,
        PassFailure::Storage => SWEEP_BACKLOG_PAUSE_SECS,
    }
}

pub(crate) fn gate_wait(embedder: &dyn Embed) -> u64 {
    embedder
        .health()
        .retry_at
        .and_then(|at| at.duration_since(SystemTime::now()).ok())
        .map_or(SWEEP_BACKLOG_PAUSE_SECS, |wait| {
            wait.as_secs().max(SWEEP_BACKLOG_PAUSE_SECS)
        })
}

#[doc(hidden)]
pub async fn install_boundary(db: &LocalDb) -> Option<i64> {
    match db
        .query_one(
            "SELECT install_boundary FROM embedding_state WHERE id = 1",
            (),
            |row| row.opt_i64(0),
        )
        .await
    {
        Ok(Some(boundary)) => return Some(boundary),
        Ok(None) => {}
        Err(error) => {
            log::warn!("turn embeddings: reading the install boundary failed: {error}");
            return None;
        }
    }

    let newest = match db
        .query_one("SELECT MAX(created_at) FROM turns", (), |row| {
            row.opt_i64(0)
        })
        .await
    {
        Ok(newest) => newest.unwrap_or(0),
        Err(error) => {
            log::warn!("turn embeddings: establishing the install boundary failed: {error}");
            return None;
        }
    };
    if let Err(error) = db
        .execute(
            "UPDATE embedding_state SET install_boundary = ?1 WHERE id = 1",
            params![newest],
        )
        .await
    {
        log::warn!("turn embeddings: recording the install boundary failed: {error}");
        return None;
    }
    Some(newest)
}

async fn run_pass(
    db: &LocalDb,
    embedder: &dyn Embed,
    scope: Scope,
) -> Result<SweepSummary, PassFailure> {
    match embed_pending(db, embedder, scope.clone(), SWEEP_LIMIT).await {
        Ok(Some(summary)) => {
            if summary.embedded > 0 || summary.tombstoned > 0 || summary.deferred > 0 {
                log::debug!(
                    "turn embeddings ({scope:?}): {} embedded, {} empty, {} deferred, more: {}",
                    summary.embedded,
                    summary.tombstoned,
                    summary.deferred,
                    summary.remaining,
                );
            }
            Ok(summary)
        }
        Ok(None) => Ok(SweepSummary::default()),
        Err(SweepError::Embedding(failure)) if failure.is_provider_outcome() => {
            log::debug!("turn embeddings ({scope:?}) stopped: {failure}");
            Err(PassFailure::Gate)
        }
        Err(SweepError::Embedding(failure)) => {
            log::warn!("turn embeddings ({scope:?}) failed: {failure}");
            Err(PassFailure::Refused)
        }
        Err(error @ SweepError::Storage(_)) => {
            log::warn!("turn embeddings ({scope:?}) failed: {error}");
            Err(PassFailure::Storage)
        }
    }
}

pub async fn embed_pending(
    db: &LocalDb,
    embedder: &dyn Embed,
    scope: Scope,
    limit: usize,
) -> Result<Option<SweepSummary>, SweepError> {
    if !embedder.ready() {
        let health = embedder.health();
        if !health.configured {
            return Ok(None);
        }
        return Err(SweepError::Embedding(EmbedFailure::Paused {
            retry_at: health.retry_at.unwrap_or_else(SystemTime::now),
        }));
    }

    let generation = embedder.generation();
    let Some(key) = embedder.active(Corpus::Turns) else {
        return Ok(None);
    };
    let retrying = matches!(scope, Scope::Deferred { .. });
    let lane = match scope {
        Scope::Live { .. } => Lane::Interactive,
        Scope::History { .. } | Scope::Deferred { .. } => Lane::Background,
    };
    let loading = |error: cairn_core_base::storage::DbError| {
        SweepError::Storage(format!("loading pending turns: {error}"))
    };
    let (pending, walk, mut summary) = match scope {
        Scope::Deferred { since, after } => {
            let page = load_deferred_turns(db, since, after, limit)
                .await
                .map_err(loading)?;
            let summary = SweepSummary {
                remaining: page.len() == limit,
                examined: page.len(),
                last_turn: page.last().map(|row| row.turn.turn_id.clone()),
                ..SweepSummary::default()
            };
            let pending = page
                .into_iter()
                .filter(|row| !row.archived)
                .map(|row| row.turn)
                .collect();
            (pending, None, summary)
        }
        Scope::Live { floor } | Scope::History { floor } => {
            let direction = if matches!(scope, Scope::Live { .. }) {
                Direction::Forward
            } else {
                Direction::Backward
            };
            let plan = plan_walk(db, &key, direction, floor, limit, unix_now())
                .await
                .map_err(loading)?;
            let summary = SweepSummary {
                remaining: plan.remaining,
                examined: plan.examined,
                last_turn: plan.pending.last().map(|turn| turn.turn_id.clone()),
                ..SweepSummary::default()
            };
            (plan.pending, Some((plan.epoch, plan.next)), summary)
        }
    };

    let mut settled = HashSet::new();
    let outcome = settle(
        db,
        embedder,
        lane,
        &key.model,
        generation,
        &pending,
        retrying,
        &mut summary,
        &mut settled,
    )
    .await;

    let Ok(_guard) = embedder.guard_generation(generation).await else {
        return Ok(None);
    };
    if let Some((epoch, mut next)) = walk {
        for turn in &pending {
            if !settled.contains(&turn.turn_id) {
                next.keep_open(&turn.turn_id);
            }
        }
        if let Err(error) = commit_walk(db, epoch, &next).await {
            let error = SweepError::Storage(format!("recording the walk: {error}"));
            outcome?;
            return Err(error);
        }
    }

    Ok(outcome?.then_some(summary))
}

#[allow(clippy::too_many_arguments)]
async fn settle(
    db: &LocalDb,
    embedder: &dyn Embed,
    lane: Lane,
    model: &str,
    generation: u64,
    pending: &[PendingTurn],
    retrying: bool,
    summary: &mut SweepSummary,
    settled: &mut HashSet<String>,
) -> Result<bool, SweepError> {
    if pending.is_empty() {
        return Ok(true);
    }
    let prose = load_turn_texts(db, pending)
        .await
        .map_err(|error| SweepError::Storage(format!("loading turn text: {error}")))?;

    let mut texts: HashMap<String, String> = HashMap::new();
    let mut with_text: Vec<PendingTurn> = Vec::new();
    let mut empty: Vec<PendingTurn> = Vec::new();
    let mut deferred: Vec<PendingTurn> = Vec::new();
    for turn in pending.iter().cloned() {
        match prose.get(&turn.turn_id) {
            Some(found) if !found.text.is_empty() => {
                texts.insert(turn.turn_id.clone(), found.text.clone());
                with_text.push(turn);
            }
            Some(found) if found.uncertain => deferred.push(turn),
            _ => empty.push(turn),
        }
    }

    let Ok(guard) = embedder.guard_generation(generation).await else {
        return Ok(false);
    };
    for turn in &deferred {
        defer(db, turn, model, retrying, summary, settled).await;
    }

    for turn in &empty {
        if let Err(error) = upsert_turn_vector(db, turn, &[], model, 0).await {
            log::warn!(
                "turn embeddings: tombstone for {} failed: {error}",
                turn.turn_id
            );
        } else {
            summary.tombstoned += 1;
            settled.insert(turn.turn_id.clone());
        }
    }

    drop(guard);
    for chunk in batches(&with_text, &texts) {
        if embedder.generation() != generation {
            return Ok(false);
        }
        let batch: Vec<String> = chunk
            .iter()
            .map(|turn| texts.remove(&turn.turn_id).unwrap_or_default())
            .collect();
        match embedder
            .embed_at(
                generation,
                lane,
                Corpus::Turns,
                Purpose::Document,
                batch.clone(),
            )
            .await
        {
            Ok(embedded) => {
                let Ok(_guard) = embedder.guard_generation(generation).await else {
                    return Ok(false);
                };
                store(db, chunk, &embedded, summary, settled).await;
            }
            Err(EmbedFailure::Unconfigured | EmbedFailure::Superseded) => return Ok(false),
            Err(EmbedFailure::Rejected(reason)) => {
                for (turn, text) in chunk.iter().zip(batch) {
                    if embedder.generation() != generation {
                        return Ok(false);
                    }
                    let alone = if chunk.len() == 1 {
                        Err(EmbedFailure::Rejected(reason.clone()))
                    } else {
                        embedder
                            .embed_at(
                                generation,
                                lane,
                                Corpus::Turns,
                                Purpose::Document,
                                vec![text],
                            )
                            .await
                    };
                    let Ok(_guard) = embedder.guard_generation(generation).await else {
                        return Ok(false);
                    };
                    match alone {
                        Ok(embedded) => {
                            store(db, std::slice::from_ref(turn), &embedded, summary, settled).await
                        }
                        Err(EmbedFailure::Rejected(reason)) => {
                            if !retrying {
                                log::warn!(
                                    "turn embeddings: turn {} was refused and is deferred: {reason}",
                                    turn.turn_id
                                );
                            }
                            defer(db, turn, model, retrying, summary, settled).await;
                        }
                        Err(EmbedFailure::Unconfigured | EmbedFailure::Superseded) => {
                            return Ok(false)
                        }
                        Err(failure) => return Err(SweepError::Embedding(failure)),
                    }
                }
            }
            Err(failure) => return Err(SweepError::Embedding(failure)),
        }
    }

    Ok(true)
}

async fn store(
    db: &LocalDb,
    turns: &[PendingTurn],
    embedded: &Embedded,
    summary: &mut SweepSummary,
    settled: &mut HashSet<String>,
) {
    for (turn, embedding) in turns.iter().zip(embedded.vectors.iter()) {
        let bytes = vector::to_bytes(embedding);
        match upsert_turn_vector(db, turn, &bytes, &embedded.model, embedding.len() as i32).await {
            Ok(()) => {
                summary.embedded += 1;
                settled.insert(turn.turn_id.clone());
            }
            Err(error) => log::warn!(
                "turn embeddings: upsert for {} failed: {error}",
                turn.turn_id
            ),
        }
    }
}

async fn defer(
    db: &LocalDb,
    turn: &PendingTurn,
    model: &str,
    retrying: bool,
    summary: &mut SweepSummary,
    settled: &mut HashSet<String>,
) {
    if retrying {
        summary.deferred += 1;
        return;
    }
    if let Err(error) = upsert_turn_vector(db, turn, &[], model, DEFERRED_DIMS).await {
        log::warn!(
            "turn embeddings: deferral for {} failed: {error}",
            turn.turn_id
        );
    } else {
        summary.deferred += 1;
        settled.insert(turn.turn_id.clone());
    }
}

#[doc(hidden)]
pub fn batches<'a>(
    turns: &'a [PendingTurn],
    texts: &HashMap<String, String>,
) -> Vec<&'a [PendingTurn]> {
    let mut batches = Vec::new();
    let mut start = 0;
    let mut chars = 0;
    for index in 0..turns.len() {
        let length = texts.get(&turns[index].turn_id).map_or(0, String::len);
        let full =
            index - start >= EMBED_BATCH || (index > start && chars + length > EMBED_BATCH_CHARS);
        if full {
            batches.push(&turns[start..index]);
            start = index;
            chars = 0;
        }
        chars += length;
    }
    if start < turns.len() {
        batches.push(&turns[start..]);
    }
    batches
}

const SETTLED: &str = "te.dims <= 0 OR (te.model = ?1 AND (?2 IS NULL OR te.dims = ?2))";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Direction {
    Forward,
    Backward,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct WalkState {
    #[doc(hidden)]
    pub head: Option<i64>,
    #[doc(hidden)]
    pub tail: Option<i64>,
    #[doc(hidden)]
    pub open: Vec<String>,
    consented: bool,
    #[doc(hidden)]
    pub epoch: i64,
}

impl WalkState {
    fn keep_open(&mut self, turn_id: &str) {
        if !self.open.iter().any(|open| open == turn_id) {
            self.open.push(turn_id.to_string());
        }
    }
}

#[doc(hidden)]
pub struct WalkPlan {
    #[doc(hidden)]
    pub pending: Vec<PendingTurn>,
    next: WalkState,
    epoch: i64,
    examined: usize,
    remaining: bool,
}

struct WalkRow {
    rowid: i64,
    turn: PendingTurn,
    in_flight: bool,
    created_at: i64,
    settled: bool,
    archived: bool,
}

#[doc(hidden)]
pub fn walk_sql(db: &LocalDb, filter: &str) -> String {
    let archived = archived_turn_sql(db);
    format!(
        "SELECT t.rowid, t.id, t.session_id, COALESCE(t.job_id, r.job_id), r.project_id,
                t.sequence, t.state IN ('pending', 'running'), t.created_at,
                EXISTS (SELECT 1 FROM turn_embeddings te
                         WHERE te.turn_id = t.id AND ({SETTLED})),
                {archived}
           FROM turns t
           LEFT JOIN runs r ON r.id = t.run_id
          {filter}"
    )
}

#[doc(hidden)]
pub const FORWARD: &str = "WHERE t.rowid > ?3 ORDER BY t.rowid ASC LIMIT ?4";

#[doc(hidden)]
pub const BACKWARD: &str = "WHERE t.rowid < ?3 ORDER BY t.rowid DESC LIMIT ?4";

fn walk_row(row: &cairn_db::turso::Row) -> DbResult<WalkRow> {
    Ok(WalkRow {
        rowid: row.i64(0)?,
        turn: PendingTurn {
            turn_id: row.text(1)?,
            session_id: row.text(2)?,
            job_id: row.opt_text(3)?,
            project_id: row.opt_text(4)?,
            sequence: row.i64(5)? as i32,
        },
        in_flight: row.i64(6)? != 0,
        created_at: row.i64(7)?,
        settled: row.i64(8)? != 0,
        archived: row.i64(9)? != 0,
    })
}

#[doc(hidden)]
pub fn space_params(key: &VectorKey) -> Vec<Value> {
    vec![
        Value::Text(key.model.clone()),
        key.dims
            .map_or(Value::Null, |dims| Value::Integer(i64::from(dims))),
    ]
}

#[doc(hidden)]
pub async fn load_walk(db: &LocalDb) -> DbResult<WalkState> {
    db.query_one(
        "SELECT turn_walk_head, turn_walk_tail, turn_walk_open, turn_walk_consented,
                turn_walk_epoch
           FROM embedding_state WHERE id = 1",
        (),
        |row| {
            let open = row.text(2)?;
            Ok(WalkState {
                head: row.opt_i64(0)?,
                tail: row.opt_i64(1)?,
                open: serde_json::from_str(&open).unwrap_or_default(),
                consented: row.i64(3)? != 0,
                epoch: row.i64(4)?,
            })
        },
    )
    .await
}

#[doc(hidden)]
pub async fn commit_walk(db: &LocalDb, epoch: i64, next: &WalkState) -> DbResult<()> {
    let open = serde_json::to_string(&next.open).unwrap_or_else(|_| "[]".to_string());
    db.execute(
        "UPDATE embedding_state
            SET turn_walk_head = ?1, turn_walk_tail = ?2, turn_walk_open = ?3,
                turn_walk_consented = ?4
          WHERE id = 1 AND turn_walk_epoch = ?5",
        params![next.head, next.tail, open, i64::from(next.consented), epoch],
    )
    .await
    .map(|_| ())
}

async fn begin_walk(
    db: &LocalDb,
    mut state: WalkState,
    consented: bool,
    now: i64,
) -> DbResult<WalkState> {
    if let Some(head) = state.head {
        let newest = db
            .query_one("SELECT COALESCE(MAX(rowid), 0) FROM turns", (), |row| {
                row.i64(0)
            })
            .await?;
        if newest < head {
            state.head = Some(settled_head(db, now).await?);
        }
    }
    if state.head.is_none() {
        let head = settled_head(db, now).await?;
        state.head = Some(head);
        state.tail = Some(head + 1);
        state.open.clear();
        state.consented = consented;
    } else if consented && !state.consented {
        state.tail = state.head.map(|head| head + 1);
        state.consented = true;
    } else if !consented {
        state.consented = false;
    }
    Ok(state)
}

#[doc(hidden)]
pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64)
}

async fn settled_head(db: &LocalDb, now: i64) -> DbResult<i64> {
    db.query_one(
        "SELECT COALESCE((SELECT rowid FROM turns WHERE created_at <= ?1
                           ORDER BY rowid DESC LIMIT 1), 0)",
        params![now - VISIBILITY_GRACE_SECS],
        |row| row.i64(0),
    )
    .await
}

#[doc(hidden)]
pub async fn plan_walk(
    db: &LocalDb,
    key: &VectorKey,
    direction: Direction,
    floor: Option<i64>,
    limit: usize,
    now: i64,
) -> DbResult<WalkPlan> {
    let loaded = load_walk(db).await?;
    let epoch = loaded.epoch;
    let mut next = begin_walk(db, loaded, floor.is_none(), now).await?;
    let in_scope = |created_at: i64| floor.is_none_or(|floor| created_at >= floor);
    let orphaned = |created_at: i64| created_at < now - OPEN_HORIZON_SECS;
    let carried = match direction {
        Direction::Forward => std::mem::take(&mut next.open),
        Direction::Backward => Vec::new(),
    };
    let mut plan = WalkPlan {
        pending: Vec::new(),
        next,
        epoch,
        examined: 0,
        remaining: false,
    };

    let cursor = match direction {
        Direction::Forward => plan.next.head,
        Direction::Backward => plan.next.tail.filter(|tail| *tail > 0),
    };
    if let Some(cursor) = cursor {
        let filter = match direction {
            Direction::Forward => FORWARD,
            Direction::Backward => BACKWARD,
        };
        let mut values = space_params(key);
        values.extend([Value::Integer(cursor), Value::Integer(WALK_WINDOW as i64)]);
        let rows = db.query_all(walk_sql(db, filter), values, walk_row).await?;
        plan.examined += rows.len();
        let window_full = rows.len() == WALK_WINDOW;

        let mut stopped = false;
        let mut passing = true;
        for row in rows {
            if plan.pending.len() == limit {
                stopped = true;
                break;
            }
            match direction {
                Direction::Forward => {
                    passing &= row.created_at <= now - VISIBILITY_GRACE_SECS;
                    if passing {
                        plan.next.head = Some(row.rowid);
                    }
                }
                Direction::Backward => plan.next.tail = Some(row.rowid),
            }
            if row.settled || row.archived || !in_scope(row.created_at) {
                continue;
            }
            if row.in_flight {
                if passing && !orphaned(row.created_at) {
                    plan.next.keep_open(&row.turn.turn_id);
                }
                continue;
            }
            plan.pending.push(row.turn);
        }
        plan.remaining = stopped || (window_full && passing);
        if direction == Direction::Backward && !plan.remaining {
            plan.next.tail = Some(0);
        }
    }

    if !carried.is_empty() {
        let (revisit, later) = carried.split_at(carried.len().min(OPEN_REVISIT));
        let placeholders = (0..revisit.len())
            .map(|index| format!("?{}", index + 3))
            .collect::<Vec<_>>()
            .join(", ");
        let mut values = space_params(key);
        values.extend(revisit.iter().map(|id| Value::Text(id.clone())));
        let rows = db
            .query_all(
                walk_sql(db, &format!("WHERE t.id IN ({placeholders})")),
                values,
                walk_row,
            )
            .await?;
        plan.examined += rows.len();
        let mut found: HashMap<String, WalkRow> = rows
            .into_iter()
            .map(|row| (row.turn.turn_id.clone(), row))
            .collect();
        let chosen: HashSet<String> = plan
            .pending
            .iter()
            .map(|turn| turn.turn_id.clone())
            .collect();
        let mut kept = Vec::new();
        for turn_id in revisit {
            let Some(row) = found.remove(turn_id) else {
                continue;
            };
            if row.settled || row.archived || !in_scope(row.created_at) || chosen.contains(turn_id)
            {
                continue;
            }
            if row.in_flight {
                if orphaned(row.created_at) {
                    log::debug!(
                        "turn embeddings: {turn_id} has run past the horizon; no longer held open"
                    );
                } else {
                    kept.push(turn_id);
                }
                continue;
            }
            if plan.pending.len() == limit {
                kept.push(turn_id);
                plan.remaining = true;
                continue;
            }
            plan.pending.push(row.turn);
        }
        for turn_id in later.iter().chain(kept) {
            plan.next.keep_open(turn_id);
        }
    }
    Ok(plan)
}

#[doc(hidden)]
pub struct DeferredRow {
    #[doc(hidden)]
    pub turn: PendingTurn,
    archived: bool,
}

#[doc(hidden)]
pub async fn load_deferred_turns(
    db: &LocalDb,
    since: Option<i64>,
    after: Option<String>,
    limit: usize,
) -> DbResult<Vec<DeferredRow>> {
    db.query_all(
        deferred_sql(db),
        params![
            since.unwrap_or(i64::MIN),
            after.unwrap_or_default(),
            limit as i64
        ],
        |row| {
            Ok(DeferredRow {
                turn: PendingTurn {
                    turn_id: row.text(0)?,
                    session_id: row.text(1)?,
                    job_id: row.opt_text(2)?,
                    project_id: row.opt_text(3)?,
                    sequence: row.i64(4)? as i32,
                },
                archived: row.i64(5)? != 0,
            })
        },
    )
    .await
}

#[doc(hidden)]
pub fn deferred_sql(db: &LocalDb) -> String {
    let archived = archived_turn_sql(db);
    format!(
        "SELECT t.id, t.session_id, COALESCE(t.job_id, r.job_id), r.project_id, t.sequence,
                {archived}
           FROM turn_embeddings te INDEXED BY idx_turn_embeddings_deferred
           JOIN turns t ON t.id = te.turn_id
           LEFT JOIN runs r ON r.id = t.run_id
          WHERE te.dims = {DEFERRED_DIMS} AND t.created_at >= ?1 AND te.turn_id > ?2
          ORDER BY te.turn_id ASC LIMIT ?3"
    )
}

#[doc(hidden)]
pub async fn load_turn_texts(
    db: &LocalDb,
    turns: &[PendingTurn],
) -> DbResult<HashMap<String, TurnProse>> {
    if turns.is_empty() {
        return Ok(HashMap::new());
    }
    let turn_ids: Vec<String> = turns.iter().map(|turn| turn.turn_id.clone()).collect();
    let events = load_turn_events(db, &turn_ids).await?;

    let (ids, events): (Vec<String>, Vec<cairn_domain::Event>) = events.into_iter().unzip();
    let events = cairn_core_base::storage::reconstruct_events_reporting(db, events).await;

    let mut parts: HashMap<String, Vec<String>> = HashMap::new();
    let mut uncertain: HashMap<String, bool> = HashMap::new();
    for (turn_id, (event, outcome)) in ids.into_iter().zip(events) {
        let text = extract_embeddable_text(&event.data)
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty());
        match text {
            Some(text) => parts.entry(turn_id).or_default().push(text),
            None => {
                let entry = uncertain.entry(turn_id).or_insert(false);
                *entry |= outcome == cairn_core_base::storage::Reconstruction::Undecodable;
            }
        }
    }

    let mut prose: HashMap<String, TurnProse> = parts
        .into_iter()
        .map(|(turn_id, parts)| {
            (
                turn_id,
                TurnProse {
                    text: fit_to_budget(parts, EMBED_TEXT_BUDGET),
                    uncertain: false,
                },
            )
        })
        .collect();
    for (turn_id, was_archived) in uncertain {
        prose.entry(turn_id).or_insert(TurnProse {
            text: String::new(),
            uncertain: was_archived,
        });
    }
    Ok(prose)
}

#[doc(hidden)]
pub struct TurnProse {
    #[doc(hidden)]
    pub text: String,
    #[doc(hidden)]
    pub uncertain: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnExcerpt {
    pub event_id: String,
    pub event_type: String,
    pub text: String,
}

pub async fn turn_excerpts(
    db: &LocalDb,
    turn_ids: &[String],
    excerpt_chars: usize,
) -> HashMap<String, TurnExcerpt> {
    if turn_ids.is_empty() {
        return HashMap::new();
    }
    let archived = match archived_turns(db, turn_ids).await {
        Ok(archived) => archived,
        Err(error) => {
            log::debug!("semantic search: resolving archived turns failed: {error}");
            return HashMap::new();
        }
    };
    let hot: Vec<String> = turn_ids
        .iter()
        .filter(|turn| !archived.contains(*turn))
        .cloned()
        .collect();
    let mut candidates: Vec<(String, cairn_domain::Event)> = Vec::new();
    if !hot.is_empty() {
        let events = match load_turn_events(db, &hot).await {
            Ok(events) => events,
            Err(error) => {
                log::debug!("semantic search: loading turn excerpts failed: {error}");
                return HashMap::new();
            }
        };
        let (ids, events): (Vec<String>, Vec<cairn_domain::Event>) = events.into_iter().unzip();
        let events = cairn_core_base::storage::reconstruct_events(db, events).await;
        candidates.extend(ids.into_iter().zip(events));
    }
    let mut reader = HistoryReader::new(db);
    for turn_id in turn_ids.iter().filter(|turn| archived.contains(*turn)) {
        match reader.turn_events(turn_id).await {
            Ok(page) => candidates.extend(
                page.into_events()
                    .into_iter()
                    .filter(|event| CONTENT_EVENT_TYPES.contains(&event.event_type.as_str()))
                    .map(|event| (turn_id.clone(), event)),
            ),
            Err(error) => {
                log::debug!("semantic search: reading archived turn {turn_id} failed: {error}")
            }
        }
    }

    let mut best: HashMap<String, TurnExcerpt> = HashMap::new();
    for (turn_id, event) in candidates {
        let Some(text) = extract_embeddable_text(&event.data) else {
            continue;
        };
        let text = text.trim();
        if text.is_empty() {
            continue;
        }
        let longer = best
            .get(&turn_id)
            .is_none_or(|current| current.text.len() < text.len());
        if longer {
            best.insert(
                turn_id,
                TurnExcerpt {
                    event_id: event.id.clone(),
                    event_type: event.event_type.clone(),
                    text: cairn_domain::Excerpt::head(text, excerpt_chars).text,
                },
            );
        }
    }
    best
}

async fn archived_turns(db: &LocalDb, turn_ids: &[String]) -> DbResult<HashSet<String>> {
    if turn_ids.is_empty() || !db.has_evicted_history() {
        return Ok(HashSet::new());
    }
    let mut archived = HashSet::new();
    for chunk in turn_ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let placeholders = (1..=chunk.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let rows = db
            .query_all(
                format!(
                    "SELECT t.id FROM turns t WHERE t.id IN ({placeholders}) AND {}",
                    archived_turn_sql(db)
                ),
                chunk
                    .iter()
                    .map(|id| Value::Text(id.clone()))
                    .collect::<Vec<_>>(),
                |row| row.text(0),
            )
            .await?;
        archived.extend(rows);
    }
    Ok(archived)
}

async fn load_turn_events(
    db: &LocalDb,
    turn_ids: &[String],
) -> DbResult<Vec<(String, cairn_domain::Event)>> {
    use cairn_db::storage::events::columns::{event_from_row, EVENT_COLUMN_COUNT};

    let mut events = Vec::new();
    for chunk in turn_ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let sql = turn_events_sql(chunk.len());
        let values: Vec<Value> = chunk
            .iter()
            .map(|id| Value::Text(id.clone()))
            .chain(
                CONTENT_EVENT_TYPES
                    .iter()
                    .map(|kind| Value::Text((*kind).to_string())),
            )
            .collect();
        events.extend(
            db.query_all(&sql, values, move |row| {
                let event = event_from_row(row)?;
                let turn_id = row.text(EVENT_COLUMN_COUNT)?;
                Ok((turn_id, event))
            })
            .await?,
        );
    }
    Ok(events)
}

#[doc(hidden)]
pub fn turn_events_sql(turn_count: usize) -> String {
    use cairn_db::storage::events::columns::EVENT_COLUMNS;

    let turn_placeholders = (1..=turn_count)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let type_placeholders = (1..=CONTENT_EVENT_TYPES.len())
        .map(|index| format!("?{}", index + turn_count))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT {EVENT_COLUMNS}, turn_id
           FROM events
          WHERE turn_id IN ({turn_placeholders})
            AND +event_type IN ({type_placeholders})
          ORDER BY sequence ASC"
    )
}

#[doc(hidden)]
pub fn fit_to_budget(parts: Vec<String>, budget: usize) -> String {
    const SEPARATOR: &str = "\n\n";
    if parts.is_empty() {
        return String::new();
    }
    let separators = SEPARATOR.len() * parts.len().saturating_sub(1);
    let content_budget = budget.saturating_sub(separators);
    if parts.iter().map(String::len).sum::<usize>() <= content_budget {
        return parts.join(SEPARATOR);
    }

    let mut order: Vec<usize> = (0..parts.len()).collect();
    order.sort_by_key(|index| parts[*index].len());
    let mut allowance = vec![0usize; parts.len()];
    let mut remaining_budget = content_budget;
    for (allotted, index) in order.into_iter().enumerate() {
        let share = remaining_budget / (parts.len() - allotted);
        let take = parts[index].len().min(share);
        allowance[index] = take;
        remaining_budget -= take;
    }

    parts
        .iter()
        .zip(allowance)
        .map(|(part, take)| truncate_chars(part, take))
        .collect::<Vec<_>>()
        .join(SEPARATOR)
}

#[doc(hidden)]
pub async fn upsert_turn_vector(
    db: &LocalDb,
    turn: &PendingTurn,
    embedding: &[u8],
    model: &str,
    dims: i32,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO turn_embeddings(
             turn_id, session_id, job_id, project_id, sequence,
             embedding, model, dims, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)
         ON CONFLICT(turn_id) DO UPDATE SET
             embedding = excluded.embedding,
             model = excluded.model,
             dims = excluded.dims,
             updated_at = excluded.updated_at",
        params![
            turn.turn_id.as_str(),
            turn.session_id.as_str(),
            turn.job_id.clone(),
            turn.project_id.clone(),
            turn.sequence as i64,
            embedding.to_vec(),
            model,
            dims as i64,
            now
        ],
    )
    .await
    .map(|_| ())
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScoredTurn {
    pub turn_id: String,
    pub session_id: String,
    pub job_id: Option<String>,
    pub sequence: i32,
    pub similarity: f32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decline {
    Unconfigured,
    Paused { retry_at: SystemTime },
    Slow { bound: Duration },
    NotReady,
    Warming,
    NoVectors,
    NoMatch,
    Filtered,
    Exact,
    Failed,
}

impl Decline {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unconfigured => "unconfigured",
            Self::Paused { .. } => "paused",
            Self::Slow { .. } => "slow",
            Self::NotReady => "not_ready",
            Self::Warming => "warming",
            Self::NoVectors => "no_vectors",
            Self::NoMatch => "no_match",
            Self::Filtered => "filtered",
            Self::Exact => "exact",
            Self::Failed => "failed",
        }
    }

    pub fn line(self) -> String {
        let why = match self {
            Self::Unconfigured => "no embedding model is configured on this device".to_string(),
            Self::Paused { retry_at } => {
                let at = retry_at
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map_or(0, |since| since.as_secs() as i64);
                format!(
                    "embedding is paused until {} after provider errors",
                    cairn_core_base::services::stamp(at).unwrap_or_else(|| at.to_string())
                )
            }
            Self::Slow { bound } => {
                format!("the query did not embed within {} ms", bound.as_millis())
            }
            Self::NotReady => "the embedding model is not loaded yet".to_string(),
            Self::Warming => "the turn vectors are still loading".to_string(),
            Self::NoVectors => "nothing in this scope has been embedded yet".to_string(),
            Self::NoMatch => "no embedded turn is similar to the query".to_string(),
            Self::Filtered => "role= and in=title cannot be matched by meaning".to_string(),
            Self::Exact => {
                "a quoted phrase and an order by date match the words themselves, never meaning"
                    .to_string()
            }
            Self::Failed => "embedding the query failed".to_string(),
        };
        format!("Lexical only: {why}.")
    }
}

#[derive(Debug, Clone, Default)]
pub struct LaneTiming {
    pub embed_started: Option<std::time::Instant>,
    pub embed_ms: Option<u64>,
    pub vector_load_ms: Option<u64>,
    pub scan_ms: Option<u64>,
    pub cold: bool,
    pub background_in_flight: bool,
    pub decline: Option<Decline>,
    pub query_vector: Option<QueryVector>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryVector {
    pub values: Vec<f32>,
    pub model: String,
    pub dims: u32,
}

pub fn elapsed_ms(since: std::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

pub const SEMANTIC_DEADLINE: Duration = Duration::from_millis(400);

const REFRESH_EVERY: Duration = Duration::from_secs(30);

const MEMBERSHIP_EVERY: u32 = 20;

const QUERY_VECTORS: usize = 256;

const SCAN_FLOOR: Duration = Duration::from_millis(150);

const SCAN_POLL: Duration = Duration::from_millis(5);

pub struct SemanticSearch {
    budget: usize,
    index: std::sync::RwLock<Option<Arc<TurnIndex>>>,
    superseded: std::sync::Mutex<Vec<std::sync::Weak<TurnIndex>>>,
    #[doc(hidden)]
    pub refreshing: tokio::sync::Mutex<()>,
    queries: std::sync::Mutex<std::collections::VecDeque<RememberedQuery>>,
}

type RememberedQuery = (u64, VectorKey, String, Arc<Vec<f32>>);

impl Default for SemanticSearch {
    fn default() -> Self {
        Self::new()
    }
}

impl SemanticSearch {
    pub fn new() -> Self {
        Self::with_budget(turn_index::INDEX_BUDGET)
    }

    #[doc(hidden)]
    pub fn with_budget(budget: usize) -> Self {
        Self {
            budget,
            index: std::sync::RwLock::new(None),
            superseded: std::sync::Mutex::new(Vec::new()),
            refreshing: tokio::sync::Mutex::new(()),
            queries: std::sync::Mutex::new(std::collections::VecDeque::new()),
        }
    }

    pub fn snapshot(&self) -> Option<Arc<TurnIndex>> {
        self.index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn publish(&self, index: Option<TurnIndex>) {
        let replaced = std::mem::replace(
            &mut *self
                .index
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            index.map(Arc::new),
        );
        self.superseded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend(replaced.as_ref().map(Arc::downgrade));
    }

    fn superseded_in_use(&self) -> bool {
        let mut superseded = self
            .superseded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        superseded.retain(|snapshot| snapshot.strong_count() > 0);
        !superseded.is_empty()
    }

    async fn searches_let_go(&self) {
        while self.superseded_in_use() {
            tokio::time::sleep(SCAN_POLL).await;
        }
    }

    async fn compact(&self, mut index: TurnIndex) -> TurnIndex {
        let run = turn_index::compaction_run(self.budget, index.dims());
        let mut at = 0;
        while at < index.chunk_count() {
            self.searches_let_go().await;
            at = index.compact_run(at, run);
            self.publish(Some(index.clone()));
        }
        index
    }

    pub fn spawn_keeper(self: &Arc<Self>, keeper: Arc<SpaceKeeper>) {
        let search = self.clone();
        cairn_common::task::spawn(async move {
            let mut refreshes: u32 = 0;
            loop {
                let generation = keeper.generation();
                let space = keeper.embedder().active(Corpus::Turns);
                let membership = refreshes % MEMBERSHIP_EVERY == MEMBERSHIP_EVERY - 1;
                if let Err(error) = search
                    .refresh(keeper.db(), space, generation, membership)
                    .await
                {
                    log::warn!("semantic search: refreshing the turn vectors failed: {error}");
                }
                refreshes = refreshes.wrapping_add(1);
                keeper.rest(REFRESH_EVERY).await;
            }
        });
    }

    pub async fn refresh(
        &self,
        db: &LocalDb,
        space: Option<VectorKey>,
        generation: u64,
        membership: bool,
    ) -> DbResult<()> {
        let _one = self.refreshing.lock().await;
        let Some(space) = space else {
            self.publish(None);
            return Ok(());
        };
        let current = self
            .snapshot()
            .filter(|index| index.space() == &space && index.generation() == generation);
        let Some(current) = current else {
            self.publish(None);
            self.searches_let_go().await;
            let started = std::time::Instant::now();
            let index = turn_index::load(db, &space, generation, self.budget).await?;
            log::info!(
                "semantic search: {} turn vectors of {} resident ({} MiB) after {} ms",
                index.len(),
                space.model,
                index.resident_bytes() / (1024 * 1024),
                elapsed_ms(started)
            );
            self.publish(Some(index));
            return Ok(());
        };
        let mut next = TurnIndex::clone(&current);
        let mut arrived = turn_index::arrivals(db, &mut next).await?;
        let mut changed = next.high_water() != current.high_water();
        let crowded = !arrived.is_empty() && !next.has_room(arrived.len(), self.budget);
        if membership || crowded {
            let admission = turn_index::admitted(db, &space, self.budget).await?;
            let held = next.rowids();
            let gone: HashSet<i64> = held.difference(&admission.rowids).copied().collect();
            arrived = admission.rowids.difference(&held).copied().collect();
            admission.admit(&mut next);
            changed |= !gone.is_empty();
            next = next.without(&gone);
            if next.wants_compaction() || !next.has_room(arrived.len(), self.budget) {
                drop(current);
                next = self.compact(next).await;
            }
        }
        if !arrived.is_empty() {
            self.searches_let_go().await;
            changed = true;
        }
        turn_index::load_into(db, &mut next, arrived, self.budget).await?;
        if changed {
            self.publish(Some(next));
        }
        Ok(())
    }

    fn remembered(&self, generation: u64, space: &VectorKey, query: &str) -> Option<Arc<Vec<f32>>> {
        let mut queries = self
            .queries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = queries.iter().position(|(epoch, held, text, _)| {
            *epoch == generation && held == space && text == query
        })?;
        let entry = queries.remove(at)?;
        let vector = entry.3.clone();
        queries.push_front(entry);
        Some(vector)
    }

    fn remember(&self, generation: u64, space: &VectorKey, query: &str, vector: Arc<Vec<f32>>) {
        let mut queries = self
            .queries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queries.push_front((generation, space.clone(), query.to_string(), vector));
        queries.truncate(QUERY_VECTORS);
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn rank_turns(
        &self,
        db: &LocalDb,
        embedder: &dyn Embed,
        project_id: Option<&str>,
        query: &str,
        top_k: Option<usize>,
        deadline: std::time::Instant,
        timing: &mut LaneTiming,
    ) -> Result<Vec<ScoredTurn>, Decline> {
        let ranked = self
            .rank(db, embedder, project_id, query, top_k, deadline, timing)
            .await;
        if let Err(decline) = ranked {
            timing.decline = Some(decline);
        }
        ranked
    }

    #[allow(clippy::too_many_arguments)]
    async fn rank(
        &self,
        db: &LocalDb,
        embedder: &dyn Embed,
        project_id: Option<&str>,
        query: &str,
        top_k: Option<usize>,
        deadline: std::time::Instant,
        timing: &mut LaneTiming,
    ) -> Result<Vec<ScoredTurn>, Decline> {
        if query.trim().is_empty() || top_k == Some(0) {
            return Ok(Vec::new());
        }
        let generation = embedder.generation();
        let health = embedder.health();
        let Some(active) = embedder.active(Corpus::Turns).filter(|_| health.configured) else {
            return Err(Decline::Unconfigured);
        };
        if let Some(retry_at) = health.retry_at.filter(|at| *at > SystemTime::now()) {
            return Err(Decline::Paused { retry_at });
        }
        let read = std::time::Instant::now();
        let index = self
            .snapshot()
            .filter(|index| index.generation() == generation && index.serves(&active));
        timing.vector_load_ms = Some(elapsed_ms(read));
        let Some(index) = index else {
            timing.cold = true;
            return Err(Decline::Warming);
        };
        if !index.holds(project_id) {
            return Err(Decline::NoVectors);
        }
        // WHY: a refresh waits for replaced snapshots to be let go, so none is held across the
        // query embed or the database read, only across the scan.
        let space = index.space().clone();
        drop(index);
        let query_vector = match self.remembered(generation, &space, query) {
            Some(vector) => vector,
            None => {
                timing.background_in_flight = embedder.background_in_flight();
                let started = std::time::Instant::now();
                timing.embed_started = Some(started);
                let within = deadline.saturating_duration_since(started);
                let embedded = if within.is_zero() {
                    Err(EmbedFailure::TimedOut(within))
                } else {
                    embedder
                        .embed_query_at(generation, Corpus::Turns, query.to_string(), within)
                        .await
                };
                timing.embed_ms = Some(elapsed_ms(started));
                let mut embedded = embedded.map_err(|failure| {
                    log::debug!("semantic search: the query did not embed: {failure}");
                    match failure {
                        EmbedFailure::Unconfigured => Decline::Unconfigured,
                        EmbedFailure::Superseded => Decline::Warming,
                        EmbedFailure::Paused { retry_at } => Decline::Paused { retry_at },
                        EmbedFailure::TimedOut(_) => Decline::Slow {
                            bound: SEMANTIC_DEADLINE,
                        },
                        EmbedFailure::NotReady(_) => Decline::NotReady,
                        EmbedFailure::Failed(_) | EmbedFailure::Rejected(_) => Decline::Failed,
                    }
                })?;
                let embedded_space = VectorKey {
                    model: embedded.model.clone(),
                    dims: Some(embedded.dims),
                };
                if !turn_index::serves(&space, &embedded_space) {
                    return Err(Decline::Warming);
                }
                let vector = Arc::new(embedded.vectors.pop().ok_or(Decline::Failed)?);
                let _guard = embedder
                    .guard_generation(generation)
                    .await
                    .map_err(|_| Decline::Warming)?;
                self.remember(generation, &space, query, vector.clone());
                vector
            }
        };
        let query_embedding = QueryVector {
            values: query_vector.as_ref().clone(),
            model: space.model.clone(),
            dims: query_vector.len() as u32,
        };
        let scan = std::time::Instant::now();
        let index = self
            .snapshot()
            .filter(|index| index.generation() == generation && index.space() == &space)
            .ok_or(Decline::Warming)?;
        let within = deadline.saturating_duration_since(scan).max(SCAN_FLOOR);
        let scored = tokio::time::timeout(
            within,
            turn_index::nearest(db, index, &query_vector, project_id, top_k),
        )
        .await
        .map_err(|_| Decline::Slow {
            bound: SEMANTIC_DEADLINE,
        })?
        .map_err(|error| {
            log::debug!("semantic search: ranking the turns failed: {error}");
            Decline::Failed
        })?;
        let _guard = embedder
            .guard_generation(generation)
            .await
            .map_err(|_| Decline::Warming)?;
        timing.query_vector = Some(query_embedding);
        timing.scan_ms = Some(elapsed_ms(scan));
        if scored.is_empty() {
            return Err(Decline::NoMatch);
        }
        Ok(scored)
    }
}

pub async fn pending_count(db: &LocalDb, key: &VectorKey) -> DbResult<i64> {
    let archived = archived_turn_sql(db);
    db.query_one(
        format!(
            "SELECT COUNT(*) FROM turns t
              WHERE t.state NOT IN ('pending', 'running')
                AND NOT EXISTS (SELECT 1 FROM turn_embeddings te
                                 WHERE te.turn_id = t.id AND ({SETTLED}))
                AND NOT {archived}"
        ),
        params![key.model.clone(), key.dims.map(i64::from)],
        |row| row.i64(0),
    )
    .await
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnProgress {
    pub embedded: u64,
    pub eligible: u64,
    pub deferred: u64,
}

pub async fn turn_progress(
    db: &LocalDb,
    key: &VectorKey,
    since: Option<i64>,
) -> DbResult<TurnProgress> {
    let archived = archived_turn_sql(db);
    let rows = match since {
        None => "FROM turn_embeddings te INDEXED BY idx_turn_embeddings_space WHERE ?1 IS NOT NULL",
        Some(_) => {
            "FROM turns t JOIN turn_embeddings te INDEXED BY idx_turn_embeddings_space
                 ON te.turn_id = t.id
              WHERE t.created_at >= ?1"
        }
    };
    db.query_one(
        format!(
            "SELECT
               (SELECT COUNT(*) FROM turns t
                 WHERE t.state NOT IN ('pending', 'running') AND t.created_at >= ?1
                   AND (EXISTS (SELECT 1 FROM turn_embeddings ta
                                 WHERE ta.turn_id = t.id
                                   AND (ta.dims <= 0
                                        OR (ta.model = ?2 AND (?3 IS NULL OR ta.dims = ?3))))
                        OR NOT {archived})),
               (SELECT COUNT(*) {rows} AND te.dims = 0),
               (SELECT COUNT(*) {rows} AND te.dims = ?4),
               (SELECT COUNT(*) {rows} AND te.dims > 0 AND te.model = ?2
                                AND (?3 IS NULL OR te.dims = ?3))"
        ),
        params![
            since.unwrap_or(i64::MIN),
            key.model.clone(),
            key.dims.map(i64::from),
            DEFERRED_DIMS as i64
        ],
        |row| {
            let (settled, tombstoned, deferred, embedded) =
                (row.i64(0)?, row.i64(1)?, row.i64(2)?, row.i64(3)?);
            Ok(TurnProgress {
                embedded: embedded.max(0) as u64,
                eligible: (settled - tombstoned - deferred).max(0) as u64,
                deferred: deferred.max(0) as u64,
            })
        },
    )
    .await
}
