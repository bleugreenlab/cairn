//! Per-turn semantic vectors: the corpus the search semantic lane retrieves
//! over, and the sweep that keeps it current.
//!
//! ## Why a turn
//!
//! A turn is the smallest stretch of a conversation that holds a complete
//! exchange — an ask and its answer. The two stores either side of it are the
//! wrong grain for "where did we discuss this?": `resource_embeddings` folds a
//! whole session into one vector, so a long session blurs every topic it
//! touched, while a single event is a fragment of a thought whose vocabulary
//! only makes sense beside its neighbors.
//!
//! ## Why the turn's text, not a pool of its events' vectors
//!
//! The embed worker already computes a vector per event, so pooling those would
//! be free on the live path. It is the wrong choice anyway, because the corpus
//! has to be built ONE way. Nothing persisted those per-event vectors, so
//! backfilling history by pooling would mean re-embedding every historical
//! event individually — more gateway calls than one per turn, not fewer, since
//! a turn holds many events. Pairing a pooled live path with a
//! single-embedding backfill instead would put two differently-constructed
//! vector families into one cosine-comparable space, and a query vector can
//! only be compared honestly against one construction.
//!
//! Embedding the turn's text also gives the model the turn as one document —
//! the question and its answer together — rather than a centroid that drifts
//! toward the corpus mean as a turn grows, which is exactly where a hotspot
//! matters most.
//!
//! ## One pass for live and history
//!
//! Because there is one construction there is one code path: [`embed_pending`]
//! takes turns that have ended and carry no vector yet, and embeds them. Live
//! and history differ only in where a pass looks, and both look through cursors
//! over `turns` in arrival (rowid) order, recorded in `embedding_state` so a
//! restart resumes rather than rescans:
//!
//! - The **forward** walk ([`Scope::Live`]) reads the turns that arrived since
//!   its head, so a turn becomes searchable within a loop of ending.
//! - The **backward** walk ([`Scope::History`]) starts where the forward walk
//!   began and reads history newest-first, once per embedding space, then
//!   stops.
//! - A turn either walk passes before it can be settled — still running, or its
//!   call or write failed — joins the **open set**, which the forward walk
//!   re-reads every pass. A turn that outlives a newer one is therefore picked
//!   up when it ends, without rescanning history to find it.
//!
//! Rowids are allocated at insert but become visible at commit, so a turn can
//! appear below one that is already visible. The forward walk therefore never
//! moves its head over a turn younger than [`VISIBILITY_GRACE_SECS`]: it
//! re-reads those every pass until they are old enough that every turn
//! allocated before them has committed.
//!
//! Every turn behind a cursor is settled, outside the consent scope, or open,
//! so a pass reads at most [`WALK_WINDOW`] rows plus the open set: what it costs
//! follows the work it finds, not the size of history. A switch of embedding
//! space clears the cursors in the transaction that purges the old vectors
//! ([`SpaceKeeper::reconcile`]), and the walks start over.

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

/// Ceiling on turns per embedding call.
const EMBED_BATCH: usize = 16;

/// Ceiling on characters per embedding call.
///
/// A call is also the unit the sweep persists: each finished call's vectors
/// are written before the next is sent, so a failure costs one call, never the
/// pass. Batching by count alone would make that unit enormous when sixteen
/// turns all sit at the per-turn budget; the facet bounds what one provider
/// request carries on its own, so this only bounds what one failure loses.
const EMBED_BATCH_CHARS: usize = 48_000;

/// Turns considered by one sweep pass. One pass is one bounded unit of work;
/// history is walked by repeating passes, not by one long one.
pub const SWEEP_LIMIT: usize = 64;

/// How long to wait after a pass that found nothing. This is the steady-state
/// cadence, so it also bounds how stale the lane can be: a turn becomes
/// semantically searchable within about a minute of ending.
const SWEEP_IDLE_SECS: u64 = 60;

/// How long to wait between passes while there is still history to walk. Short
/// enough that a first backfill finishes in well under an hour, long enough
/// that it does not monopolize the gateway that live embedding shares.
const SWEEP_BACKLOG_PAUSE_SECS: u64 = 2;

/// How long to wait when the install boundary cannot be read or recorded:
/// a database problem, which the next loop retries.
const BOUNDARY_RETRY_SECS: u64 = 300;

/// How long a consumer that cannot set a refused input aside waits after the
/// provider refused a request as written.
///
/// A refusal is about the input, so the gate stays open and would let the
/// consumer come straight back to the same refusal. The walks never wait it
/// out: they ask a refused call again item by item and defer the item
/// refused on its own, so one text cannot hold up the rest.
pub(crate) const REJECTED_PAUSE_SECS: u64 = 300;

/// `dims` marking a turn whose prose could not be established — an archived
/// event that did not reconstruct — or whose prose the provider refused to
/// embed on its own, however the facet cut it.
///
/// It has to be a ROW, not just a counter in the pass summary. The walks move
/// past every turn they read, so an unreadable turn left unmarked would be
/// lost behind the cursor; held in the open set instead it would be re-read
/// every loop, when its blobs arrive, if ever, on the timescale of archival
/// restores. The marker settles it as far as the walks are concerned and hands
/// it to [`Scope::Deferred`], which retries every marked turn on the slow
/// cadence.
///
/// Distinct from the `dims = 0` tombstone because it means the opposite thing:
/// a tombstone is a settled answer, this is an unsettled one. Both are excluded
/// from retrieval by `dims > 0`.
///
/// The marker is written once, when the turn is first found unreadable. A
/// retry that still cannot read it writes nothing: the retry walks a cursor
/// over turn ids, so nothing about the row has to change for the walk to move
/// on, and a pass that embeds nothing leaves no trace.
const DEFERRED_DIMS: i32 = -1;

/// How often the deferred turns are retried, after the first retry at start
/// and after a switch.
const DEFERRED_RETRY_SECS: u64 = 1800;

/// Rows one walk step reads from `turns`, at most. With [`OPEN_REVISIT`] it
/// bounds what a pass costs however much history exists; a first walk over a
/// large history is many cheap passes on the backlog cadence, not one long one.
pub(crate) const WALK_WINDOW: usize = 1024;

/// Open turns re-read per pass, at most. The open set holds the turns running
/// now plus the odd failed write, so this is a guard, not a working limit: any
/// beyond it wait for a later pass. A turn re-read and kept moves to the back,
/// so the set rotates and none waits behind the ones that never settle.
const OPEN_REVISIT: usize = 256;

/// How long a turn may run and still be held open. A turn running this long
/// is orphaned in practice (a crash mid-turn leaves its row `running`, and
/// nothing ends it), so it leaves the open set rather than being re-read for
/// the life of the install. One that does end later stays without a vector.
const OPEN_HORIZON_SECS: i64 = 24 * 60 * 60;

/// How young a turn must be for the forward head to stop short of it.
///
/// `turns` writes run as concurrent MVCC transactions, which take a rowid when
/// they insert and become visible when they commit, so a turn can become
/// visible below the head after a newer one moved it there. Turns created
/// within this long are re-read each pass instead of passed. Their cost is the
/// turns that arrived in the last minute, and it closes the gap for every
/// transaction that inserts a turn and commits within this long.
const VISIBILITY_GRACE_SECS: i64 = 60;

/// Event types whose prose describes what a turn was ABOUT.
///
/// Tool results are excluded deliberately: they are bulk (file contents,
/// command output, search results) that would swamp the turn's actual subject,
/// and they are the same rows the embed worker has always declined to embed.
/// `text` is the legacy spelling of an assistant message.
const CONTENT_EVENT_TYPES: &[&str] = &["assistant", "user", "text"];

/// An SQL predicate over `turns t`: the turn's history was archived out of the
/// hot table into a pack, resolved as the history seam resolves a turn, through
/// its run's mapping or, for a turn with no run, its session's.
///
/// Such a turn is not the sweep's to settle. Its events are no longer hot, so
/// reading them here would find no prose and tombstone it, and its vector, if
/// it had one when it was packed, is already kept. So the walks pass over it
/// as they pass a settled turn, the deferred retry leaves its marker alone, and
/// neither count calls it pending. Constant false until this database has
/// archived anything, so an install with no archive pays nothing for it.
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

/// A turn awaiting a vector, with the coordinates the stored row denormalizes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTurn {
    pub turn_id: String,
    pub session_id: String,
    pub job_id: Option<String>,
    pub project_id: Option<String>,
    pub sequence: i32,
}

/// One turn's vector as the query path reads it back.
#[derive(Debug, Clone)]
pub struct TurnVector {
    pub turn_id: String,
    pub session_id: String,
    pub job_id: Option<String>,
    pub sequence: i32,
    pub embedding: Vec<f32>,
}

/// What one sweep pass did, for the caller's log line.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepSummary {
    /// Turns that received a vector.
    pub embedded: usize,
    /// Turns recorded as carrying no embeddable prose.
    pub tombstoned: usize,
    /// Turns left pending because whether they carry prose could not be
    /// established — an archived event that did not reconstruct. Recording
    /// those as empty would erase them from the corpus permanently.
    pub deferred: usize,
    /// Turns still pending after this pass — true means there is more work, so
    /// the caller can keep passes coming.
    pub remaining: bool,
    /// The last turn the pass considered, in its scope's order: where a
    /// [`Scope::Deferred`] walk resumes.
    pub last_turn: Option<String>,
    /// Rows the pass read from `turns` to choose its work: the measure of
    /// what choosing cost, bounded by [`WALK_WINDOW`] plus [`OPEN_REVISIT`].
    pub examined: usize,
}

/// Why a sweep pass stopped short.
#[derive(Debug, Clone, PartialEq)]
pub enum SweepError {
    /// Embedding failed or is paused. The gate has already logged the outage;
    /// the turns not reached stay pending.
    Embedding(EmbedFailure),
    /// Reading the pass's turns failed.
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

/// Why a pass gave up, which decides how long the sweep waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassFailure {
    /// The provider failed or the gate is closed: wait for the gate.
    Gate,
    /// The provider refused the request as written: wait
    /// [`REJECTED_PAUSE_SECS`].
    Refused,
    /// Storage failed: retry on the backlog cadence.
    Storage,
}

/// Which turns a sweep pass will consider.
///
/// Two independent questions decide a pass, and conflating them strands turns:
///
/// - **Consent.** Uploading transcripts that predate this install is
///   irreversible, so [`ALL`] requires consent: a connected account,
///   or an embedding model the operator chose
///   (`Orchestrator::history_consented`). A turn this
///   install watched happen is different in kind: the embed worker already puts
///   every live event's text through the same gateway everywhere, which is how
///   vibe colors exist when logged out, so persisting the vector changes what
///   is KEPT, not what is sent.
/// - **Correctness.** A turn can miss the pass that reaches it — still running
///   at the time, unreadable, or its call or write failed. The walks keep such
///   a turn in their open set, or behind a deferral marker when it could not
///   be read, rather than counting on a later rescan to find it. Recovering it
///   is not a history upload and needs no account: it is a turn this install
///   already walked past.
///
/// `floor` is the walks' answer to the first question: `None` with consent,
/// so every turn is in scope, and otherwise this install's participation
/// boundary, below which a turn is passed over. Gaining consent restarts the
/// backward walk so that the turns it passed over are reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// The forward walk: turns that arrived since its head, then the open set.
    Live { floor: Option<i64> },
    /// The backward walk: history newest-first from where it last stopped,
    /// once per embedding space.
    History { floor: Option<i64> },
    /// Turns an earlier pass could not read, retried. They carry a marker row
    /// so the walks treat them as settled; see [`DEFERRED_DIMS`].
    ///
    /// `since` floors the retry at this install's boundary when no account is
    /// connected. A turn is deferred because an archived event would not
    /// reconstruct, and archival is what makes a turn old, so this population
    /// is overwhelmingly pre-boundary — the very transcripts [`ALL`] is
    /// gated to protect. Like every other scope, it has to answer both
    /// questions above, not just the correctness one.
    ///
    /// Walked in turn-id order from just past `after`, so successive passes
    /// rotate through every deferred turn without writing anything to mark
    /// where they have been. The caller holds the cursor and starts over when
    /// a page comes back short.
    Deferred {
        since: Option<i64>,
        after: Option<String>,
    },
}

/// Run the sweep forever on the current tokio runtime.
///
/// This is its own task rather than another arm of the embed worker's select
/// loop, because a first backfill walks tens of thousands of turns and that
/// must not stall the live coloring and position folding the worker owes each
/// incoming event.
///
/// The loop is self-pacing: while the backward walk has history left, or a
/// pass filled its page, it comes straight back for another pass, and once it
/// is caught up it settles onto the idle cadence, which is also the freshness
/// bound for newly ended turns. A caught-up loop reads the rows that arrived
/// since the last one and the open set, and nothing else.
/// `consented` is `Orchestrator::history_consented`: a connected account or
/// an explicitly chosen model, never merely a usable gateway token. Every
/// install registers an anonymous device token, so a token alone says
/// nothing about consent; see [`Scope`].
///
/// Each loop starts by reconciling the stored space with the selected offer
/// ([`SpaceKeeper::reconcile`]), so a model switch, from any source, is
/// noticed within one loop; a switch starts the walk over.
///
/// A failed pass waits out the embedding gate (see
/// [`super::embedder`]) rather than a cadence of its own: every consumer is
/// paused by the same outage, for the same time.
///
/// While the operator has paused the backfill
/// ([`SpaceKeeper::backfill_paused`]) only the forward walk runs: the
/// backward walk and the deferred retry keep their cursors and take no step,
/// so resuming continues where they stopped.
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

/// The turn sweep's state between loops. Held by its task; a test drives it
/// loop by loop.
pub(crate) struct TurnSweep {
    keeper: Arc<SpaceKeeper>,
    generation: u64,
    /// When the deferred retry last ran: `None` runs it on the next loop.
    last_retry: Option<std::time::Instant>,
    /// Where the deferred retry resumes; held here, never written.
    deferred_after: Option<String>,
}

impl TurnSweep {
    pub(crate) fn new(keeper: Arc<SpaceKeeper>) -> Self {
        Self {
            generation: keeper.generation(),
            keeper,
            last_retry: None,
            deferred_after: None,
        }
    }

    /// One loop of the sweep; returns how many seconds to rest before the
    /// next.
    pub(crate) async fn step(&mut self, consented: bool) -> u64 {
        let db = self.keeper.db().clone();
        let embedder = self.keeper.embedder().clone();
        let embedder = embedder.as_ref();
        match self.keeper.reconcile(Trigger::Sweep).await {
            // No offer to embed with: nothing to do until there is one.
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

        // Everything below is scoped by this boundary, so an install that
        // has not established one yet does nothing at all rather than
        // guessing. Re-read each loop because establishing it can fail.
        let Some(boundary) = install_boundary(&db).await else {
            return BOUNDARY_RETRY_SECS;
        };
        if embedder.active(Corpus::Turns).is_none() {
            return SWEEP_IDLE_SECS;
        }
        // Asked once, so every pass of a loop answers it the same way.
        let floor = (!consented).then_some(boundary);
        let paused = self.keeper.holds_backfill().await;

        let mut backlog = false;
        let mut failed: Option<u64> = None;
        // Forward first, so a turn that just ended becomes searchable ahead
        // of anything the backward walk is still reaching.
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

        // Retry whatever could not be read before. Bounded and out of the
        // way: these carry marker rows, so the walks pass over them.
        //
        // Floored by the same consent decision as the walks, and not merely
        // for symmetry: a turn is deferred because an archived event would
        // not reconstruct, and archival is what makes a turn old, so the
        // deferred population is overwhelmingly PRE-boundary. Unfloored,
        // disconnecting an account would leave this quietly retrying uploads
        // of exactly the transcripts the gate exists to protect. Being
        // history, it waits out a pause too.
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
                // A short page is the end of the walk: start over.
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

/// How long a sweep waits after a pass failed this way.
fn failure_wait(embedder: &dyn Embed, failure: PassFailure) -> u64 {
    match failure {
        PassFailure::Gate => gate_wait(embedder),
        PassFailure::Refused => REJECTED_PAUSE_SECS,
        PassFailure::Storage => SWEEP_BACKLOG_PAUSE_SECS,
    }
}

/// How long a failed pass waits: until the embedding gate opens, and never
/// less than the backlog pause.
pub(crate) fn gate_wait(embedder: &dyn Embed) -> u64 {
    embedder
        .health()
        .retry_at
        .and_then(|at| at.duration_since(SystemTime::now()).ok())
        .map_or(SWEEP_BACKLOG_PAUSE_SECS, |wait| {
            wait.as_secs().max(SWEEP_BACKLOG_PAUSE_SECS)
        })
}

/// When this install began participating in the transcript, established once on
/// first sweep and never moved. `None` means it is not established yet, so the
/// caller must do nothing this loop and try again.
///
/// Everything at or after it is this install's own region, which is reconciled
/// regardless of account. Everything before it is pre-existing history, which
/// is not uploaded without one.
///
/// Every read here is matched rather than flattened, because the boundary is
/// durable and a wrong one is not recoverable. A failed read must never look
/// like an empty `turns` table: both would yield `0`, and while `0` is exactly
/// right for a fresh install with nothing to protect, on an existing workspace
/// it means "all of history is in scope" — permanently inverting the operator's
/// ruling on the strength of one transient error. The seed row already
/// distinguishes the states: NULL is "not established", which is what a failure
/// must leave behind.
pub(crate) async fn install_boundary(db: &LocalDb) -> Option<i64> {
    match db
        .query_one(
            "SELECT install_boundary FROM embedding_state WHERE id = 1",
            (),
            |row| row.opt_i64(0),
        )
        .await
    {
        Ok(Some(boundary)) => return Some(boundary),
        // NULL: never established, so fall through and establish it.
        Ok(None) => {}
        Err(error) => {
            log::warn!("turn embeddings: reading the install boundary failed: {error}");
            return None;
        }
    }

    // First sweep on this install. Anchor to the newest turn that already
    // exists: everything up to here predates our participation. No turns at
    // all legitimately means zero — there is no history to protect.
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

/// Run one pass, logging what it did; the summary says whether work remains
/// in that scope.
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
        // Embedding is not configured on this device. The lane stays as
        // sparse as it is and search keeps answering from the full-text index
        // alone.
        Ok(None) => Ok(SweepSummary::default()),
        // A provider outage is logged once by the gate, not once per pass.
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

/// Embed the newest turns in `scope` that have ended and have no vector yet.
///
/// Returns `Ok(None)` when embedding is not configured on this device: nothing
/// is read, nothing is written, and the semantic lane simply stays as sparse as
/// it was. That is the silent degrade — search falls back to full text.
///
/// An embedding failure stops the pass where it is. Each finished call's
/// vectors are already written, and every turn not reached stays pending. That
/// is the point: a tombstone must mean "swept successfully, no prose found"
/// and nothing else, because nothing ever clears one.
///
/// A walk pass records where it got to however it ends, once its turns have
/// been read: every turn it chose and did not settle joins the open set, so
/// moving the cursor past it loses nothing.
pub async fn embed_pending(
    db: &LocalDb,
    embedder: &dyn Embed,
    scope: Scope,
    limit: usize,
) -> Result<Option<SweepSummary>, SweepError> {
    // Ask the cheap question first. Discovering a closed gate at the call
    // would mean loading and reconstructing a page of turns on every pass, for
    // as long as an outage lasts, to learn nothing.
    if !embedder.ready() {
        let health = embedder.health();
        if !health.configured {
            return Ok(None);
        }
        return Err(SweepError::Embedding(EmbedFailure::Paused {
            retry_at: health.retry_at.unwrap_or_else(SystemTime::now),
        }));
    }

    // What a settled turn's row is labelled with. Asked once, so a switch
    // mid-pass cannot write one pass's rows under two models.
    let generation = embedder.generation();
    let Some(key) = embedder.active(Corpus::Turns) else {
        return Ok(None);
    };
    let retrying = matches!(scope, Scope::Deferred { .. });
    // A turn that just ended is what someone searching now is looking for;
    // the history behind it waits its turn.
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
            // The cursor moves over the whole page, archived turns included,
            // so a page of them still advances the retry.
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
        // A failure to record costs a re-read, never a turn: the next pass
        // starts from wherever the walk was last recorded.
        if let Err(error) = commit_walk(db, epoch, &next).await {
            let error = SweepError::Storage(format!("recording the walk: {error}"));
            outcome?;
            return Err(error);
        }
    }

    Ok(outcome?.then_some(summary))
}

/// Settle `pending`: embed the turns that carry prose, tombstone those that
/// carry none, and mark those whose prose could not be read. Every turn that
/// now holds a row in the active space is added to `settled`.
///
/// `Ok(false)` means embedding was switched off mid-pass, and the turns not
/// reached were left as they were.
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
    // A read failure here must NOT reach the tombstone path below. Reporting
    // "these turns have no text" when the truth is "I could not tell you" would
    // erase a page of history from the corpus permanently, and the only trace
    // would be a log line.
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
            // Nothing extractable, and an archived event that did not
            // reconstruct could be the reason. Its blobs may arrive later, so
            // this is recorded as unsettled rather than as an answer.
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

    // A turn of pure tool results has nothing to embed. Record that fact so the
    // turn is not reconsidered by every future pass.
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
            // Embedding was switched off mid-pass: leave every remaining turn
            // pending and say so, rather than tombstoning turns we simply
            // could not reach.
            Err(EmbedFailure::Unconfigured | EmbedFailure::Superseded) => return Ok(false),
            // A text the provider will not take, however the facet cuts it,
            // must hold up neither the turns batched with it nor the walk
            // behind them. The call is asked again turn by turn, and a turn
            // refused on its own is deferred to the slow retry.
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

/// Write each turn's vector from `embedded`, in order.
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

/// Hand `turn` to the slow retry with a [`DEFERRED_DIMS`] marker. A turn
/// reached through its marker (`retrying`) already carries one, and
/// rewriting it would record a write for a pass that embedded nothing.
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
    // Rows that carry no vector are labelled with the model they were swept
    // for, like every other row.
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

/// Split turns into gateway calls bounded by BOTH count and total characters.
///
/// A single turn always forms a batch even if it alone exceeds the character
/// bound, because the per-turn budget already caps it and a turn that could
/// never be batched could never be embedded.
fn batches<'a>(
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

/// A turn is settled in the space `?1` (model) / `?2` (width, or NULL) when it
/// has a vector of that model and width, or a model-independent marker. A
/// vector of another model is not settled: it is a stray, written by a call
/// in flight across a switch, and the turn is embedded again over it.
const SETTLED: &str = "te.dims <= 0 OR (te.model = ?1 AND (?2 IS NULL OR te.dims = ?2))";

/// Which way a walk step moves through `turns`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    /// Up from the head: the turns that arrived since.
    Forward,
    /// Down from the tail: history, newest first, so a workspace's useful
    /// history becomes searchable before its archaeology.
    Backward,
}

/// Where the walks stand in the recorded space, as `embedding_state` keeps it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct WalkState {
    /// The highest rowid the forward walk has read; `None` until a walk has
    /// started in this space.
    head: Option<i64>,
    /// The backward walk reads rowids below this; `0` once it has reached the
    /// oldest turn.
    tail: Option<i64>,
    /// Turns behind a cursor that were not settled when it passed them.
    open: Vec<String>,
    /// Whether every pass so far had history consent.
    consented: bool,
    /// Bumped by every reset; a record carrying an older one is discarded.
    epoch: i64,
}

impl WalkState {
    fn keep_open(&mut self, turn_id: &str) {
        if !self.open.iter().any(|open| open == turn_id) {
            self.open.push(turn_id.to_string());
        }
    }
}

/// One walk step's choice of work, and the state to record once it is done.
struct WalkPlan {
    pending: Vec<PendingTurn>,
    next: WalkState,
    /// The epoch the state was read at.
    epoch: i64,
    examined: usize,
    remaining: bool,
}

/// A row of `turns` as a walk reads it.
struct WalkRow {
    rowid: i64,
    turn: PendingTurn,
    /// `pending` or `running`: it can still gain events, so embedding it now
    /// would capture half a thought. Every other state is terminal.
    in_flight: bool,
    created_at: i64,
    /// Holds a row in the active space: a vector, a tombstone or a deferral.
    settled: bool,
    /// Its history was archived; see [`archived_turn_sql`].
    archived: bool,
}

/// The columns a walk reads, filtered and ordered by `filter`. Binds `?1`
/// and `?2` for [`SETTLED`]; `filter` binds from `?3`.
fn walk_sql(db: &LocalDb, filter: &str) -> String {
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

/// A forward step: the rowid seek above the head.
const FORWARD: &str = "WHERE t.rowid > ?3 ORDER BY t.rowid ASC LIMIT ?4";

/// A backward step: the rowid seek below the tail.
const BACKWARD: &str = "WHERE t.rowid < ?3 ORDER BY t.rowid DESC LIMIT ?4";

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

fn space_params(key: &VectorKey) -> Vec<Value> {
    vec![
        Value::Text(key.model.clone()),
        key.dims
            .map_or(Value::Null, |dims| Value::Integer(i64::from(dims))),
    ]
}

async fn load_walk(db: &LocalDb) -> DbResult<WalkState> {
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
                // Written only by `commit_walk`, so this does not fail; were
                // it to, the open turns are found again by the next walk of
                // the space rather than never.
                open: serde_json::from_str(&open).unwrap_or_default(),
                consented: row.i64(3)? != 0,
                epoch: row.i64(4)?,
            })
        },
    )
    .await
}

/// Record `next`, unless the walks were reset since `epoch` was read.
async fn commit_walk(db: &LocalDb, epoch: i64, next: &WalkState) -> DbResult<()> {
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

/// The state a pass walks from: started if no walk has been, restarted below
/// the head if consent was gained since the last pass, and with the head
/// lowered if the turns it stood on are gone.
///
/// A new walk's forward cursor starts at the newest turn older than
/// [`VISIBILITY_GRACE_SECS`] and its backward cursor just above it, so between
/// them they cover every turn exactly once. Nothing is written here; the pass
/// records the state when it is done, and one that fails first simply starts
/// again.
async fn begin_walk(
    db: &LocalDb,
    mut state: WalkState,
    consented: bool,
    now: i64,
) -> DbResult<WalkState> {
    if let Some(head) = state.head {
        // The newest turns were deleted. After a restart the rowid allocator
        // seeds from the largest rowid left, so new turns would reuse rowids
        // at or below the head and the forward walk would never read them.
        // Seen before they climb back to the head, lowering it reaches them;
        // turns inserted between a restart and the first pass can still land
        // there unseen.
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
        // The walk passed over pre-boundary turns without consent. Walking
        // history again reaches them; everything it already settled is a
        // probe each.
        state.tail = state.head.map(|head| head + 1);
        state.consented = true;
    } else if !consented {
        state.consented = false;
    }
    Ok(state)
}

/// The clock in the seconds `created_at` holds.
fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64)
}

/// The newest rowid a head may stand on: that of the newest turn created
/// before the grace period, or `0`. Reads down from the top of `turns` only as
/// far as the turns created within it.
async fn settled_head(db: &LocalDb, now: i64) -> DbResult<i64> {
    db.query_one(
        "SELECT COALESCE((SELECT rowid FROM turns WHERE created_at <= ?1
                           ORDER BY rowid DESC LIMIT 1), 0)",
        params![now - VISIBILITY_GRACE_SECS],
        |row| row.i64(0),
    )
    .await
}

/// Choose one walk step's turns: at most `limit` ended turns without a row in
/// `key`'s space, reading at most [`WALK_WINDOW`] rows, plus (forward) up to
/// [`OPEN_REVISIT`] open turns.
///
/// `floor` is the consent floor; see [`Scope`]. A turn below it is passed over
/// without being recorded anywhere, which is what gaining consent restarts the
/// backward walk for. `now` is the clock, in the seconds `created_at` holds.
async fn plan_walk(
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
    // Carried apart from `next.open` so the turns this step newly passes are
    // not read a second time below.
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
        // Whether the cursor still moves: the forward head stops at the first
        // young turn, and every row from there is read again next pass.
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
                // Not yet passed, it is read again anyway.
                if passing && !orphaned(row.created_at) {
                    plan.next.keep_open(&row.turn.turn_id);
                }
                continue;
            }
            plan.pending.push(row.turn);
        }
        // A window the head stopped inside is read again from the young turn
        // on, so there is no more to come back for until they age.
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
        // A young turn the window just read is already chosen.
        let chosen: HashSet<String> = plan
            .pending
            .iter()
            .map(|turn| turn.turn_id.clone())
            .collect();
        let mut kept = Vec::new();
        for turn_id in revisit {
            // A turn packed away or deleted has nothing left to embed.
            let Some(row) = found.remove(turn_id) else {
                continue;
            };
            // Out of scope, consent was lost since it was opened. Gaining it
            // again restarts the backward walk, which reaches it.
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

/// A deferred turn as the retry reads it.
struct DeferredRow {
    turn: PendingTurn,
    /// Its history was archived; see [`archived_turn_sql`].
    archived: bool,
}

/// Deferred turns from just past `after` in turn-id order, floored at
/// `since`. Seeks `idx_turn_embeddings_deferred`, which holds only the
/// markers, so a page costs its own rows rather than the index up to them.
async fn load_deferred_turns(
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

/// The deferred page's statement. The marker value is a literal, not a bound
/// parameter, because a partial index is only chosen for a term that matches
/// its predicate as written.
fn deferred_sql(db: &LocalDb) -> String {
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

/// Assemble each turn's embeddable text from its content events.
///
/// Archived events reconstruct first — a compressed row's inline `data` holds a
/// stub, and embedding the stub would poison the vector with storage
/// bookkeeping instead of the conversation. This mirrors what the search index
/// does before indexing an archived event.
async fn load_turn_texts(
    db: &LocalDb,
    turns: &[PendingTurn],
) -> DbResult<HashMap<String, TurnProse>> {
    if turns.is_empty() {
        return Ok(HashMap::new());
    }
    let turn_ids: Vec<String> = turns.iter().map(|turn| turn.turn_id.clone()).collect();
    let events = load_turn_events(db, &turn_ids).await?;

    let (ids, events): (Vec<String>, Vec<crate::models::Event>) = events.into_iter().unzip();
    let events = cairn_core_base::storage::reconstruct_events_reporting(db, events).await;

    let mut parts: HashMap<String, Vec<String>> = HashMap::new();
    let mut uncertain: HashMap<String, bool> = HashMap::new();
    for (turn_id, (event, outcome)) in ids.into_iter().zip(events) {
        let text = extract_embeddable_text(&event.data)
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty());
        match text {
            Some(text) => parts.entry(turn_id).or_default().push(text),
            // An archived event yielding nothing is in doubt only when its
            // stored form would not decode. The archived shapes a content event
            // takes (`zstd`, and a `gitcoord` write) keep their prose in the
            // compressed remainder, so decoding it settles the question: a
            // restored tool call with no prose has none. A write `Degraded` by
            // an unresolvable commit lost only its regenerated diff, never its
            // prose. Counting every archived event as doubt instead left
            // tool-call-only turns deferred and retried forever.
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

/// A turn's embeddable text, and whether its absence can be trusted.
struct TurnProse {
    text: String,
    /// The turn yielded no text AND held an archived event whose stored form
    /// would not decode, so "no prose" may really be "could not read". Never
    /// tombstone on this.
    uncertain: bool,
}

/// A turn's most representative content event, for rendering a result row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnExcerpt {
    pub event_id: String,
    pub event_type: String,
    pub text: String,
}

/// The most substantial content event of each turn, with a plain excerpt.
///
/// The semantic lane retrieves a whole turn, but a result row shows a passage.
/// The turn's longest content event is its most representative one, and using
/// it also gives the row the event id every other transcript result carries,
/// so a semantic hit addresses its conversation exactly like a text hit does.
///
/// A turn whose history was archived keeps its vector, so it can still be
/// retrieved; its events are read from its pack through the history seam,
/// which reconstructs and gates them as a hot read does.
pub async fn turn_excerpts(
    db: &LocalDb,
    turn_ids: &[String],
    excerpt_chars: usize,
) -> HashMap<String, TurnExcerpt> {
    if turn_ids.is_empty() {
        return HashMap::new();
    }
    // A failure here drops the affected hits from the lane, which degrades the
    // answer to full text. That is safe in a way the sweep's equivalent is not:
    // nothing is persisted, so the next search simply tries again.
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
    let mut candidates: Vec<(String, crate::models::Event)> = Vec::new();
    if !hot.is_empty() {
        let events = match load_turn_events(db, &hot).await {
            Ok(events) => events,
            Err(error) => {
                log::debug!("semantic search: loading turn excerpts failed: {error}");
                return HashMap::new();
            }
        };
        let (ids, events): (Vec<String>, Vec<crate::models::Event>) = events.into_iter().unzip();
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
                    text: crate::models::Excerpt::head(text, excerpt_chars).text,
                },
            );
        }
    }
    best
}

/// Which of `turn_ids` had their history archived. One statement on the turns'
/// primary key, and none on a database that has archived nothing.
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

/// Load the content events of each turn in sequence order, paired with the turn
/// they belong to. Turns bind [`cairn_db::sql::IN_LIST_CHUNK`] at a time; a
/// turn's events all come from one chunk, so each turn stays in order.
async fn load_turn_events(
    db: &LocalDb,
    turn_ids: &[String],
) -> DbResult<Vec<(String, crate::models::Event)>> {
    use crate::runs::queries::{event_from_row, EVENT_COLUMN_COUNT};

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

/// The statement [`load_turn_events`] runs for `turn_count` turns: turn ids
/// bound first, then [`CONTENT_EVENT_TYPES`].
///
/// The unary `+` keeps `event_type` out of index selection. Given a long turn
/// list, Turso otherwise seeks `idx_events_type_run` on the type list, which
/// walks every content event in the database (seconds on a production
/// workspace) instead of the few thousand events the turns hold. `INDEXED BY
/// idx_events_turn_id` does not help: under the hint the planner scans the
/// whole index rather than seeking each listed turn.
fn turn_events_sql(turn_count: usize) -> String {
    use crate::runs::queries::EVENT_COLUMNS;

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

/// Join `parts` under a character budget, sharing it fairly.
///
/// Head-truncating the joined text would keep only a turn's opening, and a
/// turn's conclusion is often where its subject is actually named. So short
/// parts are kept whole and the remaining budget is divided among the long
/// ones: every part of the turn is represented, and no single long message
/// crowds the rest out.
fn fit_to_budget(parts: Vec<String>, budget: usize) -> String {
    const SEPARATOR: &str = "\n\n";
    if parts.is_empty() {
        return String::new();
    }
    let separators = SEPARATOR.len() * parts.len().saturating_sub(1);
    let content_budget = budget.saturating_sub(separators);
    if parts.iter().map(String::len).sum::<usize>() <= content_budget {
        return parts.join(SEPARATOR);
    }

    // Water-fill shortest first: each pass offers an equal share of what is
    // left, and whatever a short part does not use raises the share for the
    // parts still to be allotted.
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

/// Persist one turn's vector under `model`. An empty `embedding` with
/// `dims = 0` is the tombstone for a turn that carried no embeddable prose.
async fn upsert_turn_vector(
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

/// Every stored span vector in `key`'s space, optionally narrowed to one
/// project.
///
/// Tombstones (`dims = 0`) are excluded — they record a sweep, not a vector.
/// So is every vector of another model or width: two models' vectors are not
/// comparable even at one width, so only the query's own space is read, and
/// a switch degrades to "fewer semantic hits" until the sweep refills it,
/// never to nonsense similarities.
#[cfg(test)]
pub(crate) async fn load_vectors(
    db: &LocalDb,
    project_id: Option<&str>,
    key: &VectorKey,
) -> DbResult<Vec<TurnVector>> {
    let model = key.model.clone();
    let dims = key.dims.map(i64::from);
    let row_to_vector = |row: &cairn_db::turso::Row| {
        Ok(TurnVector {
            turn_id: row.text(0)?,
            session_id: row.text(1)?,
            job_id: row.opt_text(2)?,
            sequence: row.i64(3)? as i32,
            embedding: vector::from_bytes(&row.blob(4)?),
        })
    };
    const COLUMNS: &str = "SELECT turn_id, session_id, job_id, sequence, embedding
                             FROM turn_embeddings
                            WHERE dims > 0 AND model = ?1 AND (?2 IS NULL OR dims = ?2)";
    match project_id {
        Some(project_id) => {
            db.query_all(
                format!("{COLUMNS} AND project_id = ?3"),
                params![model, dims, project_id.to_string()],
                row_to_vector,
            )
            .await
        }
        None => {
            db.query_all(COLUMNS, params![model, dims], row_to_vector)
                .await
        }
    }
}

// ===== retrieval =====

/// One turn ranked against a query by cosine similarity.
#[derive(Debug, Clone, PartialEq)]
pub struct ScoredTurn {
    pub turn_id: String,
    pub session_id: String,
    pub job_id: Option<String>,
    pub sequence: i32,
    pub similarity: f32,
}

/// Why the semantic lane gave nothing. A blended search answered from text
/// alone says so in one line ([`Decline::line`]), and `search_reads` records
/// which ([`Decline::as_str`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decline {
    /// No embedding offer has a credential on this device.
    Unconfigured,
    /// The embedding gate is closed after provider failures until `retry_at`.
    Paused { retry_at: SystemTime },
    /// The query did not embed within `bound` of the search starting.
    Slow { bound: Duration },
    /// The selected model's deployment is not ready to serve.
    NotReady,
    /// The resident index of the active space is still loading.
    Warming,
    /// The scope holds no vectors in the active space.
    NoVectors,
    /// No stored turn is positively similar to the query.
    NoMatch,
    /// A filter the lane cannot express (`role=`, `in=title`) stood it down.
    Filtered,
    /// The embed, or resolving the hits, failed.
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
            Self::Failed => "failed",
        }
    }

    /// The line a blended search answered from text alone carries.
    pub fn line(self) -> String {
        let why = match self {
            Self::Unconfigured => "no embedding model is configured on this device".to_string(),
            Self::Paused { retry_at } => {
                let at = retry_at
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map_or(0, |since| since.as_secs() as i64);
                format!(
                    "embedding is paused until {} after provider errors",
                    crate::clock::stamp(at).unwrap_or_else(|| at.to_string())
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
            Self::Failed => "embedding the query failed".to_string(),
        };
        format!("Lexical only: {why}.")
    }
}

/// Where one [`SemanticSearch::rank_turns`] call spent its time.
#[derive(Debug, Clone, Default)]
pub struct LaneTiming {
    /// When the query was handed to the embedder.
    pub embed_started: Option<std::time::Instant>,
    pub embed_ms: Option<u64>,
    /// Taking the published index; a read never loads it.
    pub vector_load_ms: Option<u64>,
    pub scan_ms: Option<u64>,
    /// Whether the index of the active space was not yet loaded.
    pub cold: bool,
    /// Whether a background embedding request was in flight when the query
    /// was sent.
    pub background_in_flight: bool,
    pub decline: Option<Decline>,
    /// The query's embedding and the space it is in, once it embedded: a
    /// stored search keeps it, so later analysis can tell a query asked
    /// again in other words without embedding it again.
    pub query_vector: Option<QueryVector>,
}

/// One embedded query and the model space it was embedded in.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryVector {
    pub values: Vec<f32>,
    pub model: String,
    pub dims: u32,
}

/// Whole milliseconds since `since`.
pub fn elapsed_ms(since: std::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// How long the meaning lane of a blended search may take, from the moment
/// the search starts: past it the text lane's answer is returned alone, with
/// the line saying so. It bounds the query's embed, which is the only phase
/// that waits on anything; the scan of the resident index is arithmetic.
/// Set above the query embed's measured p99 on the live deployment.
pub const SEMANTIC_DEADLINE: Duration = Duration::from_millis(400);

/// How often the keeper reads the vectors stored since its index was built.
const REFRESH_EVERY: Duration = Duration::from_secs(30);

/// Every this many refreshes the keeper also checks which rows left
/// `turn_embeddings` (about every ten minutes).
const MEMBERSHIP_EVERY: u32 = 20;

/// Query vectors remembered, newest first: a repeated query (paging, a
/// palette re-render, a re-run) is neither embedded nor varied again.
const QUERY_VECTORS: usize = 256;

// This lane cannot tell you whether it found anything, and does not try.
//
// A dense retriever always returns nearest neighbors, and the geometry of
// "nearest" looks the same whether or not the query has a real answer. Both
// obvious guards were measured against this workspace's history, and both
// failed:
//
// - Absolute similarity. A nonsense query's best hit scored 0.308 while
//   genuine matches for a real query scored as low as 0.287. Cosine magnitude
//   tracks the query's own shape, not relevance, so scores are comparable
//   within a query and not across queries.
// - Prominence above the corpus. Normalizing to a z-score over the query's own
//   distribution fares no better: `asdfjkl qwertyuiop` peaked at +4.75 standard
//   deviations, above most genuine matches for a real query. The distributions
//   are simply the same shape.
//
// So there is no threshold to tune, and the judgment is made where the evidence
// exists: `crate::search` uses this lane only when the text index found
// something. A query whose words appear nowhere in the corpus gets silence,
// which is both the honest answer and the one search already gave.

/// The semantic lane's read side: the resident [`TurnIndex`] of the active
/// space, the query vectors it has embedded, and the ranking of one against
/// the other.
///
/// The index is loaded and kept current in the background
/// ([`Self::spawn_keeper`]); a query reads the snapshot published when it
/// starts and never waits on a load. Before the first load finishes, or while
/// a switch of space reloads it, the lane declines with [`Decline::Warming`].
pub struct SemanticSearch {
    index: std::sync::RwLock<Option<Arc<TurnIndex>>>,
    /// One refresh at a time.
    refreshing: tokio::sync::Mutex<()>,
    queries: std::sync::Mutex<std::collections::VecDeque<RememberedQuery>>,
}

/// A query's vector, by the space and the text it was embedded from.
type RememberedQuery = (u64, VectorKey, String, Arc<Vec<f32>>);

impl Default for SemanticSearch {
    fn default() -> Self {
        Self::new()
    }
}

impl SemanticSearch {
    pub fn new() -> Self {
        Self {
            index: std::sync::RwLock::new(None),
            refreshing: tokio::sync::Mutex::new(()),
            queries: std::sync::Mutex::new(std::collections::VecDeque::new()),
        }
    }

    /// The published index, if one is loaded.
    pub fn snapshot(&self) -> Option<Arc<TurnIndex>> {
        self.index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn publish(&self, index: Option<TurnIndex>) {
        *self
            .index
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = index.map(Arc::new);
    }

    /// Keep the index of the active space loaded and current for as long as
    /// the process runs: a first load, a refresh every [`REFRESH_EVERY`], a
    /// membership check every [`MEMBERSHIP_EVERY`] refreshes, and a full
    /// reload whenever the space or its generation changes.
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

    /// Bring the published index up to date with `db` for `space` at
    /// `generation`: load it whole when none is held for them, else append the
    /// rows stored since, and with `membership` also drop the rows that left
    /// and take any that appeared below the highest rowid held.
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
            // Another space's copy compares with nothing a query now embeds,
            // so it goes before the new one is read: never two resident.
            self.publish(None);
            let started = std::time::Instant::now();
            let index = turn_index::load(db, &space, generation).await?;
            log::info!(
                "semantic search: {} turn vectors of {} resident ({} MiB) after {} ms",
                index.len(),
                space.model,
                index.vector_bytes() / (1024 * 1024),
                elapsed_ms(started)
            );
            self.publish(Some(index));
            return Ok(());
        };
        let added = turn_index::load_after(db, &space, current.high_water()).await?;
        let mut next = (!added.is_empty()).then(|| current.with_rows(added));
        if membership {
            let base = next.as_ref().unwrap_or(&current);
            let stored = turn_index::load_rowids(db, &space).await?;
            let held = base.rowids();
            let gone: HashSet<i64> = held.difference(&stored).copied().collect();
            let mut appeared: Vec<i64> = stored.difference(&held).copied().collect();
            if !gone.is_empty() || !appeared.is_empty() {
                appeared.sort_unstable();
                let mut updated = base.without(&gone);
                updated.extend(turn_index::load_rows(db, &space, &appeared).await?);
                next = Some(updated);
            }
        }
        if let Some(next) = next {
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

    /// Rank stored turns against `query`, best first, within `project_id`
    /// (every project when `None`).
    ///
    /// `Err` is the lane declining, and every decline is the same instruction
    /// to the caller: serve the text answer unchanged, and say why. The query
    /// is embedded once, before `deadline` or not at all; nothing here waits
    /// on the index loading.
    ///
    /// It does NOT judge whether its answer is any good; it cannot. See the
    /// note on that above.
    ///
    /// `top_k: None` returns every turn with a positive similarity. `timing`
    /// receives where the call spent its time and any decline.
    pub async fn rank_turns(
        &self,
        embedder: &dyn Embed,
        project_id: Option<&str>,
        query: &str,
        top_k: Option<usize>,
        deadline: std::time::Instant,
        timing: &mut LaneTiming,
    ) -> Result<Vec<ScoredTurn>, Decline> {
        let ranked = self
            .rank(embedder, project_id, query, top_k, deadline, timing)
            .await;
        if let Err(decline) = ranked {
            timing.decline = Some(decline);
        }
        ranked
    }

    async fn rank(
        &self,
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
        // Nothing to compare against: answer without sending the query.
        if !index.holds(project_id) {
            return Err(Decline::NoVectors);
        }
        let query_vector = match self.remembered(generation, index.space(), query) {
            Some(vector) => vector,
            None => {
                timing.background_in_flight = embedder.background_in_flight();
                let started = std::time::Instant::now();
                timing.embed_started = Some(started);
                let within = deadline.saturating_duration_since(started);
                // Asymmetric embedding is the validated retrieval win: the
                // corpus is embedded as documents, the query as a query.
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
                // The space moved between reading the index and the answer.
                if !index.serves(&VectorKey {
                    model: embedded.model.clone(),
                    dims: Some(embedded.dims),
                }) {
                    return Err(Decline::Warming);
                }
                let vector = Arc::new(embedded.vectors.pop().ok_or(Decline::Failed)?);
                let _guard = embedder
                    .guard_generation(generation)
                    .await
                    .map_err(|_| Decline::Warming)?;
                self.remember(generation, index.space(), query, vector.clone());
                vector
            }
        };
        let query_embedding = QueryVector {
            values: query_vector.as_ref().clone(),
            model: index.space().model.clone(),
            dims: query_vector.len() as u32,
        };
        let scan = std::time::Instant::now();
        let project = project_id.map(str::to_string);
        let scored = tokio::task::spawn_blocking(move || {
            index.top(&query_vector, project.as_deref(), top_k)
        })
        .await
        .map_err(|_| Decline::Failed)?;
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

    /// A search over `db`'s vectors in `embedder`'s space, loaded.
    #[cfg(test)]
    pub(crate) async fn loaded(db: &LocalDb, embedder: &dyn Embed) -> Self {
        let search = Self::new();
        search
            .refresh(db, embedder.active(Corpus::Turns), 0, false)
            .await
            .expect("the turn vectors load");
        search
    }
}

/// How many turns have never been considered in `key`'s space. Excludes
/// turns already settled (a vector of that space or a tombstone), turns
/// marked deferred, which are retried through [`Scope::Deferred`] rather than
/// counted here, and archived turns, which the sweep never takes. Not on any
/// hot path.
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

/// The turn corpus's progress through one space, within a consent scope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnProgress {
    /// Turns holding a vector of the space.
    pub embedded: u64,
    /// Ended turns with prose to embed: neither tombstoned (no prose) nor
    /// deferred (prose not readable yet).
    pub eligible: u64,
    /// Turns whose prose could not be read yet, retried on the slow cadence.
    pub deferred: u64,
}

/// [`TurnProgress`] for `key`'s space over turns created at or after `since`
/// (`None`: all of them, when history is consented).
///
/// Every count is read from `idx_turn_embeddings_space`, never from the
/// vector rows (see the migration that adds it). A row exists only for a
/// turn that had ended when it was swept, so the consented counts need no
/// join; the scoped ones join from the `turns.created_at` range.
///
/// An archived turn not settled in this space is left out of the ended turns:
/// the sweep will never settle it, so counting it would hold the corpus short
/// of complete for good. One that is settled counts as its row says.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_part_is_trimmed_while_short_ones_survive_whole() {
        // The budget cannot hold everything, so the long part gives way — but
        // the short parts, which cost almost nothing, are kept intact. A plain
        // head truncation of the joined text would have dropped them entirely.
        let parts = vec![
            "short".to_string(),
            "x".repeat(500),
            "also short".to_string(),
        ];
        let fitted = fit_to_budget(parts, 100);
        assert!(fitted.starts_with("short\n\n"));
        assert!(fitted.ends_with("\n\nalso short"));
        assert!(fitted.len() <= 100);
    }

    #[test]
    fn every_part_is_represented_when_all_are_long() {
        let parts = vec!["a".repeat(400), "b".repeat(400), "c".repeat(400)];
        let fitted = fit_to_budget(parts, 90);
        assert!(fitted.contains('a'));
        assert!(fitted.contains('b'));
        assert!(fitted.contains('c'));
        assert!(fitted.len() <= 90);
    }

    #[test]
    fn batches_are_bounded_by_characters_not_only_by_count() {
        let turns: Vec<PendingTurn> = (0..4)
            .map(|index| PendingTurn {
                turn_id: format!("turn-{index}"),
                session_id: "s".to_string(),
                job_id: None,
                project_id: None,
                sequence: index,
            })
            .collect();
        let texts: HashMap<String, String> = turns
            .iter()
            .map(|turn| (turn.turn_id.clone(), "x".repeat(EMBED_BATCH_CHARS / 2 + 1)))
            .collect();

        // Four turns is well under the count ceiling, but two of them already
        // overflow the request.
        let batches = batches(&turns, &texts);
        assert_eq!(batches.len(), 4);
    }

    // ===== database-backed =====

    use crate::embeddings::embedder::stub::StubEmbed;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("cairn-turn-embeddings-turso.db").await
    }

    /// An install with no embedding credential at all.
    fn tokenless_client() -> StubEmbed {
        StubEmbed::unconfigured()
    }

    /// A working embedder, labelling vectors as the gateway's.
    fn tokened_client() -> StubEmbed {
        StubEmbed::cohere()
    }

    /// The gateway's space at any width: the key the seeded rows below,
    /// stored at toy widths, belong to.
    fn cohere_any() -> VectorKey {
        VectorKey {
            model: "cohere-embed-v4".to_string(),
            dims: None,
        }
    }

    /// The backward walk with consent: every turn, newest first.
    const ALL: Scope = Scope::History { floor: None };

    /// The turns a pass in `scope` would take, without taking them.
    async fn load_pending_turns(
        db: &LocalDb,
        scope: Scope,
        key: &VectorKey,
        limit: usize,
    ) -> DbResult<Vec<PendingTurn>> {
        match scope {
            Scope::Deferred { since, after } => Ok(load_deferred_turns(db, since, after, limit)
                .await?
                .into_iter()
                .map(|row| row.turn)
                .collect()),
            Scope::Live { floor } => {
                Ok(
                    plan_walk(db, key, Direction::Forward, floor, limit, unix_now())
                        .await?
                        .pending,
                )
            }
            Scope::History { floor } => {
                Ok(
                    plan_walk(db, key, Direction::Backward, floor, limit, unix_now())
                        .await?
                        .pending,
                )
            }
        }
    }

    async fn pending(db: &LocalDb, scope: Scope, limit: usize) -> DbResult<Vec<PendingTurn>> {
        load_pending_turns(db, scope, &cohere_any(), limit).await
    }

    /// One pass that must succeed and find embedding configured.
    async fn pass(db: &LocalDb, embedder: &dyn Embed, scope: Scope) -> SweepSummary {
        embed_pending(db, embedder, scope, SWEEP_LIMIT)
            .await
            .unwrap()
            .expect("embedding is configured")
    }

    async fn seed_project(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('workspace-1', 'Workspace', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'workspace-1', 'Project', 'proj', '/tmp/project', 1, 1);
            ",
        )
        .await
        .unwrap();
    }

    /// Seed one turn with `events` as `(event_type, content)`, at `created_at`.
    async fn seed_turn(
        db: &LocalDb,
        turn_id: &str,
        state: &str,
        created_at: i64,
        events: &[(&str, &str)],
    ) {
        seed_turn_row(db, turn_id, None, state, created_at, events).await;
    }

    /// [`seed_turn`] at a chosen rowid: a turn whose rowid was allocated
    /// before a turn that became visible first.
    async fn seed_turn_at(db: &LocalDb, turn_id: &str, rowid: i64, created_at: i64) {
        let events = [("assistant", "prose")];
        seed_turn_row(db, turn_id, Some(rowid), "complete", created_at, &events).await;
    }

    async fn seed_turn_row(
        db: &LocalDb,
        turn_id: &str,
        rowid: Option<i64>,
        state: &str,
        created_at: i64,
        events: &[(&str, &str)],
    ) {
        let run_id = format!("run-{turn_id}");
        let session_id = format!("session-{turn_id}");
        db.execute(
            "INSERT INTO runs(id, project_id, status, session_id, created_at, updated_at)
             VALUES (?1, 'project-1', 'live', ?2, ?3, ?3)",
            params![run_id.as_str(), session_id.as_str(), created_at],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO turns(rowid, id, session_id, run_id, sequence, state, created_at,
                               updated_at)
             VALUES (?6, ?1, ?2, ?3, 1, ?4, ?5, ?5)",
            params![
                turn_id,
                session_id.as_str(),
                run_id.as_str(),
                state,
                created_at,
                rowid
            ],
        )
        .await
        .unwrap();
        for (index, (event_type, content)) in events.iter().enumerate() {
            db.execute(
                "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                    event_type, data, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?6)",
                params![
                    format!("{turn_id}-event-{index}"),
                    run_id.as_str(),
                    session_id.as_str(),
                    turn_id,
                    index as i64,
                    created_at,
                    *event_type,
                    serde_json::json!({ "content": content }).to_string()
                ],
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pending_turns_are_ended_ones_without_a_vector_newest_first() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-new", "complete", 300, &[("assistant", "b")]).await;
        // Still in flight: it can gain more events, so embedding it now would
        // capture half a thought.
        seed_turn(&db, "turn-live", "running", 400, &[("assistant", "c")]).await;
        // Already embedded.
        seed_turn(&db, "turn-done", "complete", 200, &[("assistant", "d")]).await;
        upsert_turn_vector(
            &db,
            &PendingTurn {
                turn_id: "turn-done".to_string(),
                session_id: "session-turn-done".to_string(),
                job_id: None,
                project_id: Some("project-1".to_string()),
                sequence: 1,
            },
            &vector::to_bytes(&[0.5, 0.5]),
            "cohere-embed-v4",
            2,
        )
        .await
        .unwrap();

        let pending = pending(&db, ALL, 10).await.unwrap();
        let ids: Vec<&str> = pending.iter().map(|turn| turn.turn_id.as_str()).collect();
        assert_eq!(ids, vec!["turn-new", "turn-old"]);
        assert_eq!(pending[0].project_id.as_deref(), Some("project-1"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_tombstoned_turn_is_never_reconsidered() {
        let db = migrated_db().await;
        seed_project(&db).await;
        // Nothing but a tool result: no prose to embed, ever.
        seed_turn(
            &db,
            "turn-tools",
            "complete",
            100,
            &[("tool_result", "12345 rows")],
        )
        .await;

        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 1);
        let summary = embed_pending(&db, &tokened_client(), ALL, 10)
            .await
            .unwrap()
            .expect("a turn with no text needs no gateway call");
        assert_eq!(summary.tombstoned, 1);
        assert_eq!(summary.embedded, 0);
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);

        // The tombstone is not a vector: the scan must not return it.
        assert!(load_vectors(&db, Some("project-1"), &cohere_any())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn without_an_account_nothing_is_written_and_the_turn_stays_pending() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(
            &db,
            "turn-prose",
            "complete",
            100,
            &[("assistant", "scheduling fairness")],
        )
        .await;

        // The silent degrade: no token, no call, no tombstone. The turn must
        // stay pending so it is picked up once a token exists — recording it as
        // empty would lose it permanently.
        assert_eq!(
            embed_pending(&db, &tokenless_client(), ALL, 10)
                .await
                .unwrap(),
            None
        );
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_boundary_that_cannot_be_read_is_never_established() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-1", "complete", 100, &[("assistant", "a")]).await;
        // Force the read to fail. A discarded error here would be
        // indistinguishable from an empty `turns` table, and both would yield
        // 0 — which on a workspace with history means "all of it is in scope",
        // permanently, from one transient error.
        db.execute_batch("DROP TABLE embedding_state")
            .await
            .unwrap();

        assert_eq!(install_boundary(&db).await, None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_fresh_install_with_no_turns_legitimately_has_a_zero_boundary() {
        // The value an error must never be confused with: zero is correct here
        // precisely because there is no history to protect.
        let db = migrated_db().await;
        assert_eq!(install_boundary(&db).await, Some(0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deferred_retries_respect_the_consent_boundary() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-new", "complete", 500, &[("assistant", "b")]).await;
        for turn_id in ["turn-old", "turn-new"] {
            upsert_turn_vector(
                &db,
                &PendingTurn {
                    turn_id: turn_id.to_string(),
                    session_id: format!("session-{turn_id}"),
                    job_id: None,
                    project_id: Some("project-1".to_string()),
                    sequence: 1,
                },
                &[],
                "cohere-embed-v4",
                DEFERRED_DIMS,
            )
            .await
            .unwrap();
        }

        // Deferrals come from archived events that would not reconstruct, and
        // archival is what makes a turn old — so this population is mostly
        // pre-boundary. Unfloored, it would retry uploading exactly the
        // transcripts the account gate protects.
        let floored = pending(
            &db,
            Scope::Deferred {
                since: Some(300),
                after: None,
            },
            10,
        )
        .await
        .unwrap();
        assert_eq!(
            floored
                .iter()
                .map(|t| t.turn_id.as_str())
                .collect::<Vec<_>>(),
            vec!["turn-new"]
        );

        let unfloored = pending(&db, retry_from(None), 10).await.unwrap();
        assert_eq!(unfloored.len(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_install_boundary_is_written_once_and_never_moves() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-before", "complete", 100, &[("assistant", "a")]).await;

        // Anchored to what already existed: everything up to here predates
        // this install's participation.
        assert_eq!(install_boundary(&db).await, Some(100));

        // A turn arriving later must not move it, or the region needing
        // reconciliation would shrink out from under the turns inside it.
        seed_turn(&db, "turn-after", "complete", 500, &[("assistant", "b")]).await;
        assert_eq!(install_boundary(&db).await, Some(100));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unreadable_turn_is_never_tombstoned() {
        let db = migrated_db().await;
        seed_project(&db).await;
        // An archived event whose reconstruction failed yields no text, which
        // is indistinguishable from having none. Tombstoning it would erase a
        // recoverable turn from the corpus forever.
        seed_turn(&db, "turn-archived", "complete", 100, &[("assistant", "")]).await;
        db.execute(
            "UPDATE events SET storage_mode = 'zstd' WHERE turn_id = 'turn-archived'",
            (),
        )
        .await
        .unwrap();

        let summary = embed_pending(&db, &tokened_client(), ALL, 10)
            .await
            .unwrap()
            .expect("the pass itself succeeds");
        assert_eq!(summary.deferred, 1);
        assert_eq!(summary.tombstoned, 0);

        // Retryable, but through its own scope — not by sitting in the page.
        let retryable = pending(&db, retry_from(None), 10).await.unwrap();
        assert_eq!(retryable.len(), 1);
        assert_eq!(retryable[0].turn_id, "turn-archived");
        // And not a vector: a deferral is an unsettled answer, not a hit.
        assert!(load_vectors(&db, None, &cohere_any())
            .await
            .unwrap()
            .is_empty());
    }

    /// Archive one event of `turn_id` as a real `zstd` row: the original `data`
    /// compressed into `data_blob`, a label stub left inline.
    async fn archive_as_zstd(db: &LocalDb, event_id: &str, original: &str) {
        let blob = cairn_core_base::storage::compress(original.as_bytes()).unwrap();
        db.execute(
            "UPDATE events SET storage_mode = 'zstd', codec = 'zstd_v1', data_blob = ?1,
                               data = '{\"archived\":\"zstd\"}'
              WHERE id = ?2",
            params![Value::Blob(blob), event_id],
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_archived_turn_that_restores_without_prose_is_settled_not_deferred() {
        let db = migrated_db().await;
        seed_project(&db).await;
        // A turn of pure tool calls, archived cleanly. Its blob decodes, so
        // "no prose" is an answer, not doubt; deferring it would rotate it
        // through every reconcile forever without ever embedding anything.
        seed_turn(&db, "turn-tools", "complete", 100, &[("assistant", "")]).await;
        archive_as_zstd(
            &db,
            "turn-tools-event-0",
            r#"{"eventType":"assistant","toolUses":[{"id":"t1","name":"mcp__cairn__read","input":{"paths":["file:a.rs"]}}]}"#,
        )
        .await;

        let summary = embed_pending(&db, &tokened_client(), ALL, 10)
            .await
            .unwrap()
            .expect("the pass itself succeeds");
        assert_eq!(summary.tombstoned, 1);
        assert_eq!(summary.deferred, 0);
        let retryable = pending(&db, retry_from(None), 10).await.unwrap();
        assert!(retryable.is_empty(), "nothing left to retry");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn archived_prose_is_restored_into_the_turn_text() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-prose", "complete", 100, &[("assistant", "")]).await;
        archive_as_zstd(
            &db,
            "turn-prose-event-0",
            r#"{"eventType":"assistant","content":"the cache key now carries the filter"}"#,
        )
        .await;

        let turn = PendingTurn {
            turn_id: "turn-prose".to_string(),
            session_id: "session-turn-prose".to_string(),
            job_id: None,
            project_id: Some("project-1".to_string()),
            sequence: 1,
        };
        let prose = load_turn_texts(&db, &[turn]).await.unwrap();
        let found = &prose["turn-prose"];
        assert_eq!(found.text, "the cache key now carries the filter");
        assert!(!found.uncertain);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_deferred_turn_does_not_block_the_sweep_from_reaching_older_ones() {
        let db = migrated_db().await;
        seed_project(&db).await;
        // The newest turn is unreadable. The walk is newest-first, so a
        // deferral that stayed in its page would head every subsequent one
        // forever — fill the page with them and the sweep never reaches
        // anything else.
        seed_turn(
            &db,
            "turn-older",
            "complete",
            100,
            &[("tool_result", "bulk")],
        )
        .await;
        seed_unreadable(&db, "turn-unreadable", 300).await;

        // One pass, page size one: it can only reach the unreadable turn.
        let first = embed_pending(&db, &tokened_client(), ALL, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.deferred, 1);

        // The next pass must get PAST it. This is the claim that matters: the
        // deferral left the page rather than re-forming it.
        let second = embed_pending(&db, &tokened_client(), ALL, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.tombstoned, 1, "the sweep reached the older turn");
        assert_eq!(second.deferred, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_turn_still_running_when_the_walk_passes_it_is_embedded_once_it_ends() {
        let db = migrated_db().await;
        seed_project(&db).await;
        // The long turn was still running when the walk reached it, and a
        // shorter, newer turn ended first. In Cairn this is ordinary: a node's
        // turn is routinely outlived by the sub-agent turns it spawned.
        seed_turn(
            &db,
            "turn-long",
            "running",
            // Recent: a turn running past the horizon is let go as orphaned.
            unix_now() - 7200,
            &[("assistant", "substance")],
        )
        .await;
        seed_turn(
            &db,
            "turn-short",
            "complete",
            unix_now() - 3600,
            &[("assistant", "brief")],
        )
        .await;
        let embedder = tokened_client();
        // No account: recovering it must not need one, or an install that
        // never signed in would lose its longest turns permanently.
        let floor = Some(0);

        let walked = pass(&db, &embedder, Scope::History { floor }).await;
        assert_eq!(walked.embedded, 1);
        assert!(!walked.remaining, "the history walk is done");
        // Nothing rescans history now. The forward walk re-reads only the open
        // turn, for as long as it runs.
        let waiting = pass(&db, &embedder, Scope::Live { floor }).await;
        assert_eq!((waiting.embedded, waiting.examined), (0, 1));

        db.execute(
            "UPDATE turns SET state = 'complete' WHERE id = 'turn-long'",
            (),
        )
        .await
        .unwrap();
        let ended = pass(&db, &embedder, Scope::Live { floor }).await;
        assert_eq!(ended.embedded, 1);
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
        let idle = pass(&db, &embedder, Scope::Live { floor }).await;
        assert_eq!(idle.examined, 0, "settled, it leaves the open set");
    }

    /// The history-pack fixture execution, archived out of the hot table by the
    /// real evictor, with a hot session of the same job seeded beside it after.
    /// `turn-1` (holding a vector of model `m`) and `turn-2` are archived;
    /// `turn-3` and the run-less `turn-runless` are hot.
    async fn archived_fixture(name: &str) -> LocalDb {
        use cairn_db::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
            seed_hot_tail,
        };
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        seed_fixture_execution(&db, name).await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        archive_for_test(&db).await;
        assert_eq!(
            hot_events(&db).await,
            0,
            "the fixture's events left the table"
        );
        seed_hot_tail(&db, name).await;
        db
    }

    async fn hot_events(db: &LocalDb) -> i64 {
        db.query_one("SELECT COUNT(*) FROM events", (), |row| row.i64(0))
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn archived_turns_are_neither_embedded_nor_tombstoned_nor_pending() {
        let db = archived_fixture("turn-embeddings-archived.db").await;
        let key = cohere_any();
        assert_eq!(pending_count(&db, &key).await.unwrap(), 2);

        let walked = pass(&db, &tokened_client(), ALL).await;
        assert_eq!(
            (walked.embedded, walked.tombstoned, walked.deferred),
            (2, 0, 0)
        );
        let rows: HashMap<String, (String, i64)> = db
            .query_all(
                "SELECT turn_id, model, dims FROM turn_embeddings",
                (),
                |row| Ok((row.text(0)?, (row.text(1)?, row.i64(2)?))),
            )
            .await
            .unwrap()
            .into_iter()
            .collect();
        // The archived turns are as the archive left them: turn-1's vector
        // kept, turn-2 with no tombstone written over its missing prose.
        assert_eq!(rows.get("turn-1"), Some(&("m".to_string(), 1)));
        assert!(!rows.contains_key("turn-2"), "{rows:?}");
        assert!(rows.contains_key("turn-3") && rows.contains_key("turn-runless"));
        assert_eq!(pending_count(&db, &key).await.unwrap(), 0);
        let progress = turn_progress(&db, &key, None).await.unwrap();
        assert_eq!(
            (progress.embedded, progress.eligible),
            (2, 2),
            "archived turns the sweep will never settle do not hold the corpus short"
        );

        // A deferral on an archived turn is left alone by the retry, which
        // still moves its cursor past it.
        let marked = PendingTurn {
            turn_id: "turn-2".to_string(),
            session_id: "sess-2".to_string(),
            job_id: Some("job-1".to_string()),
            project_id: Some("p".to_string()),
            sequence: 1,
        };
        upsert_turn_vector(&db, &marked, &[], "cohere-embed-v4", DEFERRED_DIMS)
            .await
            .unwrap();
        let retried = pass(
            &db,
            &tokened_client(),
            Scope::Deferred {
                since: None,
                after: None,
            },
        )
        .await;
        assert_eq!(
            (retried.examined, retried.tombstoned, retried.embedded),
            (1, 0, 0)
        );
        assert_eq!(retried.last_turn.as_deref(), Some("turn-2"));
        let dims = db
            .query_one(
                "SELECT dims FROM turn_embeddings WHERE turn_id = 'turn-2'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(dims, i64::from(DEFERRED_DIMS));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_archived_turn_keeps_its_excerpt() {
        use cairn_db::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };
        let db = cairn_core_base::storage::migrated_test_db("turn-excerpts-archived.db").await;
        seed_fixture_execution(&db, "excerpt").await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        let turns = vec!["turn-1".to_string(), "turn-2".to_string()];
        let hot = turn_excerpts(&db, &turns, 150).await;
        assert_eq!(hot.len(), 2, "{hot:?}");

        archive_for_test(&db).await;
        assert_eq!(hot_events(&db).await, 0);
        assert_eq!(turn_excerpts(&db, &turns, 150).await, hot);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_turns_excerpt_is_its_longest_content_event() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(
            &db,
            "turn-1",
            "complete",
            100,
            &[
                ("user", "ok"),
                (
                    "assistant",
                    "the substantial answer that carries the subject",
                ),
                ("tool_result", &"noise".repeat(100)),
            ],
        )
        .await;

        let excerpts = turn_excerpts(&db, &["turn-1".to_string()], 150).await;
        let excerpt = excerpts.get("turn-1").expect("turn has content");
        assert_eq!(excerpt.event_type, "assistant");
        assert_eq!(
            excerpt.text,
            "the substantial answer that carries the subject"
        );
        // The tool result is longer than everything, and still excluded: it is
        // bulk, not subject.
        assert!(!excerpt.text.contains("noise"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stored_vectors_round_trip_through_the_project_scan() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-1", "complete", 100, &[("assistant", "a")]).await;
        upsert_turn_vector(
            &db,
            &PendingTurn {
                turn_id: "turn-1".to_string(),
                session_id: "session-turn-1".to_string(),
                job_id: Some("job-1".to_string()),
                project_id: Some("project-1".to_string()),
                sequence: 7,
            },
            &vector::to_bytes(&[0.25, -0.5, 1.0]),
            "cohere-embed-v4",
            3,
        )
        .await
        .unwrap();

        let scoped = load_vectors(&db, Some("project-1"), &cohere_any())
            .await
            .unwrap();
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].embedding, vec![0.25, -0.5, 1.0]);
        assert_eq!(scoped[0].sequence, 7);
        assert_eq!(scoped[0].job_id.as_deref(), Some("job-1"));

        assert!(load_vectors(&db, Some("other-project"), &cohere_any())
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            load_vectors(&db, None, &cohere_any()).await.unwrap().len(),
            1
        );
    }

    /// The unfloored deferred retry, resuming after `after`.
    fn retry_from(after: Option<&str>) -> Scope {
        Scope::Deferred {
            since: None,
            after: after.map(str::to_string),
        }
    }

    /// A turn whose one archived event did not reconstruct.
    async fn seed_unreadable(db: &LocalDb, turn_id: &str, created_at: i64) {
        seed_turn(db, turn_id, "complete", created_at, &[("assistant", "")]).await;
        db.execute(
            "UPDATE events SET storage_mode = 'zstd' WHERE turn_id = ?1",
            params![turn_id],
        )
        .await
        .unwrap();
    }

    async fn count_rows(db: &LocalDb, sql: &str) -> i64 {
        db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
    }

    /// Seed `turn_id`'s vector directly, in `model` at `dims`.
    async fn seed_vector(db: &LocalDb, turn_id: &str, model: &str, embedding: &[f32]) {
        upsert_turn_vector(
            db,
            &PendingTurn {
                turn_id: turn_id.to_string(),
                session_id: format!("session-{turn_id}"),
                job_id: None,
                project_id: Some("project-1".to_string()),
                sequence: 1,
            },
            &vector::to_bytes(embedding),
            model,
            embedding.len() as i32,
        )
        .await
        .unwrap();
    }

    async fn plan(db: &LocalDb, sql: &str, values: Vec<Value>) -> String {
        db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), values, |row| {
            row.text(3)
        })
        .await
        .unwrap()
        .join("\n")
    }

    /// A semantic search loads excerpts for up to a full page of turns. The
    /// turns hold a few thousand events between them; the database holds
    /// millions of content events. Probing the turn index visits the former,
    /// while seeking `idx_events_type_run` on the type list walks the latter,
    /// and Turso picks that plan once the turn list grows long.
    #[tokio::test(flavor = "current_thread")]
    async fn excerpts_for_a_full_page_of_turns_seek_the_turn_index() {
        let db = migrated_db().await;
        let turns = 100;
        let values: Vec<Value> = (0..turns)
            .map(|index| Value::Text(format!("turn-{index}")))
            .chain(
                CONTENT_EVENT_TYPES
                    .iter()
                    .map(|kind| Value::Text((*kind).to_string())),
            )
            .collect();
        let excerpts = plan(&db, &turn_events_sql(turns), values).await;
        assert!(
            excerpts.contains("idx_events_turn_id") && !excerpts.contains("idx_events_type_run"),
            "{excerpts}"
        );
    }

    /// A walk step seeks `turns` by rowid from its cursor, and its settled
    /// test reads `model` and `dims`, which sit after the vector blob: from the
    /// table that walks overflow pages for every turn probed, so the covering
    /// index keeps the probe off the row. The deferred page seeks the index
    /// that holds only the markers.
    #[tokio::test(flavor = "current_thread")]
    async fn a_walk_step_seeks_by_rowid_and_probes_only_the_space_index() {
        let db = migrated_db().await;
        for filter in [FORWARD, BACKWARD] {
            let mut values = space_params(&cohere_any());
            values.extend([Value::Integer(10), Value::Integer(WALK_WINDOW as i64)]);
            let walk = plan(&db, &walk_sql(&db, filter), values).await;
            assert!(
                walk.contains("INTEGER PRIMARY KEY") && walk.contains("idx_turn_embeddings_space"),
                "{walk}"
            );
        }
        let deferred = plan(
            &db,
            &deferred_sql(&db),
            vec![
                Value::Integer(0),
                Value::Text(String::new()),
                Value::Integer(64),
            ],
        )
        .await;
        assert!(
            deferred.contains("idx_turn_embeddings_deferred"),
            "{deferred}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_stray_vector_of_another_model_is_neither_read_nor_settled() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-new", "complete", 300, &[("assistant", "b")]).await;
        seed_turn(&db, "turn-stray", "complete", 200, &[("assistant", "a")]).await;
        seed_vector(&db, "turn-new", "m2", &[1.0, 0.0, 0.0]).await;
        // Written by a call in flight across the switch from m1, at the same
        // width: comparable by length, meaningless by content.
        seed_vector(&db, "turn-stray", "m1", &[1.0, 0.0, 0.0]).await;
        let m2 = VectorKey {
            model: "m2".into(),
            dims: Some(3),
        };

        let read: Vec<String> = load_vectors(&db, None, &m2)
            .await
            .unwrap()
            .into_iter()
            .map(|turn| turn.turn_id)
            .collect();
        assert_eq!(read, ["turn-new"]);
        assert_eq!(
            load_pending_turns(&db, ALL, &m2, 10)
                .await
                .unwrap()
                .into_iter()
                .map(|turn| turn.turn_id)
                .collect::<Vec<_>>(),
            ["turn-stray"],
            "the stray's turn is embedded again in m2"
        );
        assert_eq!(pending_count(&db, &m2).await.unwrap(), 1);

        // The ranker compares only within the query's space.
        let embedder = StubEmbed::new("m2", 3);
        let ranked = SemanticSearch::loaded(&db, &embedder)
            .await
            .rank_turns(
                &embedder,
                None,
                "anything",
                Some(5),
                far_deadline(),
                &mut LaneTiming::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            ranked.into_iter().map(|t| t.turn_id).collect::<Vec<_>>(),
            ["turn-new"]
        );
        // And the resident copy is per space: m1's search sees only m1.
        let m1 = StubEmbed::new("m1", 3);
        let ranked = SemanticSearch::loaded(&db, &m1)
            .await
            .rank_turns(
                &m1,
                None,
                "anything",
                Some(5),
                far_deadline(),
                &mut LaneTiming::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            ranked.into_iter().map(|t| t.turn_id).collect::<Vec<_>>(),
            ["turn-stray"]
        );
    }

    fn far_deadline() -> std::time::Instant {
        std::time::Instant::now() + Duration::from_secs(60)
    }

    /// A ranking records where its time went and why it gave nothing: it
    /// declines while the index is not loaded rather than loading it, and
    /// answers from the index once the keeper has.
    #[tokio::test(flavor = "current_thread")]
    async fn a_ranking_records_its_phases_and_why_it_declined() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_vector(&db, "turn-a", "m2", &[1.0, 0.0, 0.0]).await;
        let search = SemanticSearch::new();
        let embedder = StubEmbed::new("m2", 3);
        async fn rank(
            search: &SemanticSearch,
            embedder: &StubEmbed,
            query: &str,
            timing: &mut LaneTiming,
        ) -> Result<Vec<ScoredTurn>, Decline> {
            search
                .rank_turns(embedder, None, query, Some(5), far_deadline(), timing)
                .await
        }

        let mut cold = LaneTiming::default();
        assert_eq!(
            rank(&search, &embedder, "anything", &mut cold).await,
            Err(Decline::Warming)
        );
        assert!(cold.cold);
        assert_eq!(cold.decline, Some(Decline::Warming));
        assert_eq!(cold.embed_started, None, "nothing was sent");

        search
            .refresh(&db, embedder.active(Corpus::Turns), 0, false)
            .await
            .unwrap();
        let mut warm = LaneTiming::default();
        assert!(rank(&search, &embedder, "anything", &mut warm)
            .await
            .is_ok());
        assert!(!warm.cold);
        assert!(warm.embed_started.is_some());
        assert!(warm.embed_ms.is_some());
        assert!(warm.vector_load_ms.is_some());
        assert!(warm.scan_ms.is_some());
        assert_eq!(warm.decline, None);

        // The same query again is not embedded again.
        let sent = embedder.calls().len();
        let mut again = LaneTiming::default();
        assert!(rank(&search, &embedder, "anything", &mut again)
            .await
            .is_ok());
        assert_eq!(embedder.calls().len(), sent);
        assert_eq!(again.embed_started, None);

        embedder.set_paused(true);
        let mut paused = LaneTiming::default();
        assert!(matches!(
            rank(&search, &embedder, "anything else", &mut paused).await,
            Err(Decline::Paused { .. })
        ));
        assert_eq!(paused.scan_ms, None);
        embedder.set_paused(false);

        // A project with nothing embedded declines without sending.
        let sent = embedder.calls().len();
        let mut empty = LaneTiming::default();
        assert_eq!(
            search
                .rank_turns(
                    &embedder,
                    Some("no-such-project"),
                    "a third",
                    Some(5),
                    far_deadline(),
                    &mut empty
                )
                .await,
            Err(Decline::NoVectors)
        );
        assert_eq!(embedder.calls().len(), sent, "nothing was sent");

        let mut unconfigured = LaneTiming::default();
        assert_eq!(
            rank(
                &search,
                &StubEmbed::unconfigured(),
                "anything",
                &mut unconfigured
            )
            .await,
            Err(Decline::Unconfigured)
        );
    }

    /// The keeper's refresh appends what was stored since, drops what left
    /// `turn_embeddings`, and reloads whole when the space's generation
    /// moves; a query in between reads the last snapshot, never a load.
    #[tokio::test(flavor = "current_thread")]
    async fn the_index_follows_the_table_and_a_reload_never_blocks_a_query() {
        let db = migrated_db().await;
        seed_project(&db).await;
        for (turn, created) in [("turn-a", 100), ("turn-b", 200)] {
            seed_turn(&db, turn, "complete", created, &[("assistant", turn)]).await;
        }
        seed_vector(&db, "turn-a", "m2", &[1.0, 0.0, 0.0]).await;
        let embedder = StubEmbed::new("m2", 3);
        let space = embedder.active(Corpus::Turns);
        let search = SemanticSearch::loaded(&db, &embedder).await;
        let held = |search: &SemanticSearch| search.snapshot().map(|index| index.len());
        assert_eq!(held(&search), Some(1));

        seed_vector(&db, "turn-b", "m2", &[0.0, 1.0, 0.0]).await;
        search.refresh(&db, space.clone(), 0, false).await.unwrap();
        assert_eq!(held(&search), Some(2), "new rows are appended");

        db.execute("DELETE FROM turn_embeddings WHERE turn_id = 'turn-a'", ())
            .await
            .unwrap();
        search.refresh(&db, space.clone(), 0, false).await.unwrap();
        assert_eq!(
            held(&search),
            Some(2),
            "only a membership check sees a row leave"
        );
        search.refresh(&db, space.clone(), 0, true).await.unwrap();
        assert_eq!(held(&search), Some(1), "the evicted row is dropped");
        assert!(!search
            .snapshot()
            .unwrap()
            .rowids()
            .contains(&rowid_of_vector(&db, "turn-a").await.unwrap_or(-1)));

        // A refresh in flight holds the snapshot a query reads, not the
        // query: with the refresh lock taken, a ranking still answers.
        let guard = search.refreshing.lock().await;
        let ranked = search
            .rank_turns(
                &embedder,
                None,
                "anything",
                Some(5),
                far_deadline(),
                &mut LaneTiming::default(),
            )
            .await;
        assert_eq!(
            ranked
                .unwrap()
                .into_iter()
                .map(|turn| turn.turn_id)
                .collect::<Vec<_>>(),
            ["turn-b"]
        );
        drop(guard);

        let before = search.snapshot().unwrap();
        search.refresh(&db, space, 1, false).await.unwrap();
        let after = search.snapshot().unwrap();
        assert_eq!(after.generation(), 1, "a new generation reloads whole");
        assert!(!Arc::ptr_eq(&before, &after));
    }

    /// A [`StubEmbed`] whose every call takes `delay`.
    struct SlowEmbed(StubEmbed, Duration);

    #[async_trait::async_trait]
    impl Embed for SlowEmbed {
        async fn embed(
            &self,
            lane: Lane,
            corpus: Corpus,
            purpose: Purpose,
            texts: Vec<String>,
        ) -> Result<Embedded, EmbedFailure> {
            tokio::time::sleep(self.1).await;
            self.0.embed(lane, corpus, purpose, texts).await
        }
        fn active(&self, corpus: Corpus) -> Option<VectorKey> {
            self.0.active(corpus)
        }
        fn space(&self) -> Option<super::super::embedder::EmbedSpace> {
            self.0.space()
        }
        fn ready(&self) -> bool {
            self.0.ready()
        }
        fn health(&self) -> super::super::embedder::EmbedHealth {
            self.0.health()
        }
        fn reset_health(&self) {
            self.0.reset_health()
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_embed_returns_the_text_lane_within_the_deadline() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_vector(&db, "turn-a", "m2", &[1.0, 0.0, 0.0]).await;
        let slow = SlowEmbed(StubEmbed::new("m2", 3), Duration::from_secs(5));
        let search = SemanticSearch::loaded(&db, &slow).await;
        let started = std::time::Instant::now();
        let mut timing = LaneTiming::default();
        let ranked = search
            .rank_turns(
                &slow,
                None,
                "anything",
                Some(5),
                started + Duration::from_millis(100),
                &mut timing,
            )
            .await;
        assert_eq!(
            ranked,
            Err(Decline::Slow {
                bound: SEMANTIC_DEADLINE
            })
        );
        assert!(
            started.elapsed() < Duration::from_millis(600),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(timing.decline.map(Decline::as_str), Some("slow"));
        assert!(timing.embed_ms.is_some_and(|ms| ms >= 100));
    }

    async fn rowid_of_vector(db: &LocalDb, turn_id: &str) -> Option<i64> {
        db.query_one(
            "SELECT rowid FROM turn_embeddings WHERE turn_id = ?1",
            params![turn_id],
            |row| row.i64(0),
        )
        .await
        .ok()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_turn_is_deferred_and_the_turns_batched_with_it_are_embedded() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-poison", "complete", 200, &[("assistant", "x")]).await;
        seed_turn(&db, "turn-c", "complete", 300, &[("assistant", "c")]).await;
        let embedder = tokened_client();
        let refused = || Some(EmbedFailure::Rejected("too long".into()));
        // The batch is refused; asked again turn by turn, newest first, only
        // the poisoned turn is.
        embedder.script(vec![refused(), None, refused(), None]);
        let summary = embed_pending(&db, &embedder, ALL, 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((summary.embedded, summary.deferred), (2, 1));
        let calls = embedder.calls();
        assert_eq!(
            calls
                .iter()
                .map(|call| call.texts.len())
                .collect::<Vec<_>>(),
            [3, 1, 1, 1]
        );
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'turn-poison' AND dims = -1"
            )
            .await,
            1
        );
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
        assert!(embedder.ready(), "a refusal pauses nobody else");

        // The slow retry asks again, alone, and a refusal there leaves the
        // marker as it was rather than failing the pass.
        embedder.script(vec![refused()]);
        let retry = embed_pending(
            &db,
            &embedder,
            Scope::Deferred {
                since: None,
                after: None,
            },
            10,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!((retry.deferred, retry.embedded), (1, 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn progress_counts_the_active_space_within_the_consent_scope() {
        let db = migrated_db().await;
        seed_project(&db).await;
        for (turn, at) in [("t-old", 100), ("t-a", 300), ("t-b", 400), ("t-c", 500)] {
            seed_turn(&db, turn, "complete", at, &[("assistant", "prose")]).await;
        }
        seed_turn(&db, "t-tools", "complete", 600, &[("tool_result", "x")]).await;
        seed_turn(&db, "t-live", "running", 700, &[("assistant", "y")]).await;
        seed_unreadable(&db, "t-unread", 800).await;
        let embedder = tokened_client();
        let key = embedder.active(Corpus::Turns).unwrap();

        let before = turn_progress(&db, &key, None).await.unwrap();
        assert_eq!((before.embedded, before.eligible), (0, 6));

        // One page of two, then the rest: the counts follow each call.
        embed_pending(&db, &embedder, ALL, 2).await.unwrap();
        let after_one = turn_progress(&db, &key, None).await.unwrap();
        // The newest two are the unreadable turn (deferred) and the tool turn
        // (tombstoned): neither is eligible.
        assert_eq!(
            (after_one.embedded, after_one.eligible, after_one.deferred),
            (0, 4, 1)
        );
        embed_pending(&db, &embedder, ALL, 2).await.unwrap();
        let after_two = turn_progress(&db, &key, None).await.unwrap();
        assert_eq!((after_two.embedded, after_two.eligible), (2, 4));
        embed_pending(&db, &embedder, ALL, 10).await.unwrap();
        let done = turn_progress(&db, &key, None).await.unwrap();
        assert_eq!((done.embedded, done.eligible, done.deferred), (4, 4, 1));

        // Without consent only this install's own region counts.
        let scoped = turn_progress(&db, &key, Some(300)).await.unwrap();
        assert_eq!((scoped.embedded, scoped.eligible), (3, 3));
        // Another space has embedded nothing.
        let other = VectorKey {
            model: "m2".into(),
            dims: Some(1536),
        };
        assert_eq!(turn_progress(&db, &other, None).await.unwrap().embedded, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_paused_gate_sends_nothing_and_writes_nothing() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
        let embedder = tokened_client();
        embedder.set_paused(true);

        let error = embed_pending(&db, &embedder, ALL, 10).await.unwrap_err();
        assert!(
            matches!(error, SweepError::Embedding(EmbedFailure::Paused { .. })),
            "{error:?}"
        );
        assert!(embedder.calls().is_empty());
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 2);
        assert_eq!(
            count_rows(&db, "SELECT COUNT(*) FROM turn_embeddings").await,
            0
        );
    }

    /// A local embedder with every deployment down has no offer in the
    /// catalog, and one whose deployment fails to load answers with a
    /// failure. Either way the turns wait, untouched, and are embedded with
    /// the selected model once a deployment is back: never with another.
    #[tokio::test(flavor = "current_thread")]
    async fn turns_wait_while_the_selected_model_is_down_and_embed_with_it_when_it_returns() {
        const MODEL: &str = "nvidia/Nemotron-3-Embed-8B-BF16";
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
        let embedder = StubEmbed::new(MODEL, 8);
        let key = VectorKey {
            model: MODEL.to_string(),
            dims: Some(8),
        };

        embedder.set_unresolved();
        let outcome = embed_pending(&db, &embedder, ALL, SWEEP_LIMIT).await;
        assert!(matches!(outcome, Ok(None)), "{outcome:?}");
        embedder.set_space("cairn", MODEL, 8);
        embedder.script(vec![Some(EmbedFailure::Failed(format!(
            "{MODEL} did not load"
        )))]);
        let outcome = embed_pending(&db, &embedder, ALL, SWEEP_LIMIT).await;
        assert!(
            matches!(outcome, Err(SweepError::Embedding(EmbedFailure::Failed(_)))),
            "{outcome:?}"
        );
        assert_eq!(
            count_rows(&db, "SELECT COUNT(*) FROM turn_embeddings").await,
            0,
            "no vector, tombstone or deferral: the turns are untouched"
        );
        assert_eq!(pending_count(&db, &key).await.unwrap(), 2);

        // The failed pass left them in the open set, which the forward walk
        // re-reads every pass.
        let summary = embed_pending(&db, &embedder, Scope::Live { floor: None }, SWEEP_LIMIT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary.embedded, 2);
        assert_eq!(pending_count(&db, &key).await.unwrap(), 0);
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM turn_embeddings
                  WHERE model != 'nvidia/Nemotron-3-Embed-8B-BF16' OR dims != 8"
            )
            .await,
            0
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_call_keeps_the_calls_before_it_and_leaves_the_rest_pending() {
        let db = migrated_db().await;
        seed_project(&db).await;
        // Three calls' worth: 16, 16, then 1.
        for index in 0..(2 * EMBED_BATCH as i64 + 1) {
            seed_turn(
                &db,
                &format!("turn-{index:02}"),
                "complete",
                100 + index,
                &[("assistant", "prose")],
            )
            .await;
        }
        let embedder = tokened_client();
        embedder.script(vec![None, Some(EmbedFailure::Failed("HTTP 500".into()))]);

        let error = embed_pending(&db, &embedder, ALL, SWEEP_LIMIT)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            SweepError::Embedding(EmbedFailure::Failed("HTTP 500".into()))
        );
        let calls = embedder.calls();
        assert_eq!(calls.len(), 2, "nothing is sent after the failure");
        assert_eq!(calls[0].texts.len(), EMBED_BATCH);
        assert_eq!(
            (calls[0].corpus, calls[0].purpose),
            (Corpus::Turns, Purpose::Document)
        );
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM turn_embeddings
                  WHERE model = 'cohere-embed-v4' AND dims = 1536"
            )
            .await,
            EMBED_BATCH as i64,
            "the first call's vectors are kept, labelled with what made them"
        );
        assert_eq!(
            pending_count(&db, &cohere_any()).await.unwrap(),
            EMBED_BATCH as i64 + 1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_retry_that_still_cannot_read_a_turn_writes_nothing() {
        let db = migrated_db().await;
        seed_project(&db).await;
        for (index, turn_id) in ["turn-a", "turn-b", "turn-c"].into_iter().enumerate() {
            seed_unreadable(&db, turn_id, 100 + index as i64).await;
        }
        let embedder = tokened_client();
        let first = embed_pending(&db, &embedder, ALL, 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.deferred, 3);
        db.execute("UPDATE turn_embeddings SET updated_at = 5", ())
            .await
            .unwrap();
        let rows = || async {
            db.query_all(
                "SELECT turn_id, dims, model, created_at, updated_at
                   FROM turn_embeddings ORDER BY turn_id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.i64(1)?,
                        row.text(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap()
        };
        let before = rows().await;

        for _ in 0..2 {
            let retry = embed_pending(&db, &embedder, retry_from(None), 10)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (retry.deferred, retry.embedded, retry.tombstoned),
                (3, 0, 0)
            );
        }
        assert_eq!(rows().await, before, "two retries wrote nothing");
        assert!(embedder.calls().is_empty());

        // A turn that has become readable is embedded over its marker.
        db.execute(
            "UPDATE events SET storage_mode = NULL, data = '{\"content\":\"recovered\"}'
              WHERE turn_id = 'turn-b'",
            (),
        )
        .await
        .unwrap();
        let retry = embed_pending(&db, &embedder, retry_from(None), 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((retry.deferred, retry.embedded), (2, 1));
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'turn-b' AND dims = 1536"
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_deferred_walk_visits_every_marker_and_wraps() {
        let db = migrated_db().await;
        seed_project(&db).await;
        let ids: Vec<String> = (0..5).map(|index| format!("turn-d{index}")).collect();
        for (index, turn_id) in ids.iter().enumerate() {
            seed_unreadable(&db, turn_id, 100 + index as i64).await;
        }
        let embedder = tokened_client();
        embed_pending(&db, &embedder, ALL, 10)
            .await
            .unwrap()
            .unwrap();

        // The sweep loop's own cursor handling, page size two.
        let mut after: Option<String> = None;
        let mut pages: Vec<Vec<String>> = Vec::new();
        for _ in 0..4 {
            let scope = retry_from(after.as_deref());
            let page = pending(&db, scope.clone(), 2).await.unwrap();
            pages.push(page.into_iter().map(|turn| turn.turn_id).collect());
            let summary = embed_pending(&db, &embedder, scope, 2)
                .await
                .unwrap()
                .unwrap();
            after = summary.remaining.then_some(summary.last_turn).flatten();
        }
        assert_eq!(
            pages,
            [
                vec![ids[0].clone(), ids[1].clone()],
                vec![ids[2].clone(), ids[3].clone()],
                vec![ids[4].clone()],
                vec![ids[0].clone(), ids[1].clone()],
            ]
        );
    }

    /// Seed `count` ended turns in bulk, created from `created_at` up, each
    /// tombstoned when `settled`.
    async fn seed_bulk(db: &LocalDb, prefix: &str, count: usize, created_at: i64, settled: bool) {
        let ids: Vec<usize> = (0..count).collect();
        for chunk in ids.chunks(500) {
            let turns = chunk
                .iter()
                .map(|index| {
                    let at = created_at + *index as i64;
                    format!("('{prefix}-{index}', 's-{prefix}-{index}', 1, 'complete', {at}, {at})")
                })
                .collect::<Vec<_>>()
                .join(", ");
            let mut sql = format!(
                "INSERT INTO turns(id, session_id, sequence, state, created_at, updated_at)
                 VALUES {turns};"
            );
            if settled {
                let rows = chunk
                    .iter()
                    .map(|index| {
                        format!("('{prefix}-{index}', 's-{prefix}-{index}', 1, X'', 'cohere-embed-v4', 0, 1, 1)")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                sql.push_str(&format!(
                    "INSERT INTO turn_embeddings(turn_id, session_id, sequence, embedding, model,
                                                 dims, created_at, updated_at)
                     VALUES {rows};"
                ));
            }
            db.execute_script(sql).await.unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pass_reads_a_bounded_window_whatever_the_size_of_history() {
        let db = migrated_db().await;
        seed_project(&db).await;
        let embedder = tokened_client();
        // An install without consent, boundary at 1000. Below it, a backlog
        // the sweep may never take: the shape of the one that never drained.
        // Above it, a history several windows deep, all of it settled.
        let floor = Some(1000);
        let (held, history) = (300, 3 * WALK_WINDOW + 100);
        seed_bulk(&db, "held", held, 100, false).await;
        seed_bulk(&db, "done", history, 1000, true).await;

        // The first walk over it: a window per pass, never the whole table.
        let mut passes = 0;
        loop {
            let summary = pass(&db, &embedder, Scope::History { floor }).await;
            assert!(summary.examined <= WALK_WINDOW, "{summary:?}");
            assert_eq!(summary.embedded + summary.tombstoned + summary.deferred, 0);
            passes += 1;
            if !summary.remaining {
                break;
            }
        }
        assert_eq!(passes, (held + history).div_ceil(WALK_WINDOW));

        // Caught up, with the backlog still there: the sweep idles, and an
        // idle pass reads nothing at all. The cursors are re-read from the
        // database by every pass, as after a restart.
        for _ in 0..3 {
            for scope in [Scope::Live { floor }, Scope::History { floor }] {
                let summary = pass(&db, &embedder, scope.clone()).await;
                assert_eq!(
                    (summary.examined, summary.remaining),
                    (0, false),
                    "{scope:?}"
                );
            }
        }
        assert_eq!(
            pending_count(&db, &cohere_any()).await.unwrap(),
            held as i64
        );

        // New turns cost what they are: three that ended and one still running.
        // An hour old: past the visibility grace, within the open horizon.
        let at = unix_now() - 3600;
        for (index, turn) in ["new-a", "new-b", "new-c"].into_iter().enumerate() {
            let created_at = at + index as i64;
            seed_turn(&db, turn, "complete", created_at, &[("assistant", "prose")]).await;
        }
        seed_turn(
            &db,
            "new-live",
            "running",
            at + 3,
            &[("assistant", "prose")],
        )
        .await;
        let arrived = pass(&db, &embedder, Scope::Live { floor }).await;
        assert_eq!((arrived.examined, arrived.embedded), (4, 3));
        let open = pass(&db, &embedder, Scope::Live { floor }).await;
        assert_eq!((open.examined, open.embedded), (1, 0), "only the open turn");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_model_switch_restarts_the_walk() {
        use crate::embeddings::space::tests::keeper;

        let db = std::sync::Arc::new(migrated_db().await);
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
        let stub = std::sync::Arc::new(StubEmbed::new("m1", 4));
        let (keeper, _worker) = keeper(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();

        assert_eq!(pass(&db, stub.as_ref(), ALL).await.embedded, 2);
        assert_eq!(pass(&db, stub.as_ref(), ALL).await.examined, 0, "walked");
        let before_switch = load_walk(&db).await.unwrap();

        stub.set_space("cairn", "m2", 4);
        assert_eq!(
            keeper.reconcile(Trigger::Sweep).await.unwrap(),
            Reconciled::Switched
        );
        // A pass that read the state before the switch cannot put its
        // cursors back over the reset.
        commit_walk(&db, before_switch.epoch, &before_switch)
            .await
            .unwrap();
        assert_eq!(load_walk(&db).await.unwrap().head, None);

        assert_eq!(pass(&db, stub.as_ref(), ALL).await.embedded, 2);
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM turn_embeddings WHERE model = 'm2'"
            )
            .await,
            2
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_paused_backfill_holds_history_embeds_new_turns_and_resumes_where_it_stopped() {
        use crate::embeddings::space::tests::keeper as new_keeper;

        let db = std::sync::Arc::new(migrated_db().await);
        seed_project(&db).await;
        let history = SWEEP_LIMIT + 6;
        for index in 0..history {
            let turn = format!("turn-{index:03}");
            let text = format!("history {index}");
            seed_turn(
                &db,
                &turn,
                "complete",
                100 + index as i64,
                &[("assistant", &text)],
            )
            .await;
        }
        let stub = std::sync::Arc::new(StubEmbed::new("m1", 4));
        let (keeper, worker) = new_keeper(db.clone(), stub.clone());
        let keeper = std::sync::Arc::new(keeper);
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let mut sweep = TurnSweep::new(keeper.clone());
        let embedded = || count_rows(&db, "SELECT COUNT(*) FROM turn_embeddings WHERE dims > 0");

        // One loop: the backward walk embeds a pass of history.
        sweep.step(true).await;
        assert_eq!(embedded().await, SWEEP_LIMIT as i64);
        assert!(stub
            .calls()
            .iter()
            .all(|call| call.lane == Lane::Background));
        let stopped_at = load_walk(&db).await.unwrap().tail;

        keeper.set_backfill_paused(true).await.unwrap();
        drop(sweep);
        drop(keeper);
        drop(worker);

        let (keeper, _worker) = new_keeper(db.clone(), stub.clone());
        let keeper = std::sync::Arc::new(keeper);
        keeper.reconcile(Trigger::Startup).await.unwrap();
        assert!(keeper.backfill_paused().await.unwrap());
        assert_eq!(load_walk(&db).await.unwrap().tail, stopped_at);
        let mut sweep = TurnSweep::new(keeper.clone());
        let before = stub.calls().len();
        seed_turn(
            &db,
            "turn-new",
            "complete",
            unix_now() - 120,
            &[("assistant", "fresh turn")],
        )
        .await;
        sweep.step(true).await;
        let paused: Vec<_> = stub.calls().split_off(before);
        assert_eq!(paused.len(), 1, "only the turn that just ended: {paused:?}");
        assert_eq!(paused[0].lane, Lane::Interactive);
        assert!(paused[0].texts[0].contains("fresh turn"));
        assert_eq!(
            load_walk(&db).await.unwrap().tail,
            stopped_at,
            "history held"
        );
        let ranked = SemanticSearch::loaded(&db, stub.as_ref())
            .await
            .rank_turns(
                stub.as_ref(),
                None,
                "what happened",
                Some(3),
                far_deadline(),
                &mut LaneTiming::default(),
            )
            .await;
        assert!(ranked.is_ok_and(|turns| !turns.is_empty()));
        let query = stub.calls().pop().unwrap();
        assert_eq!(
            (query.lane, query.purpose),
            (Lane::Interactive, Purpose::Query)
        );

        keeper.set_backfill_paused(false).await.unwrap();
        let before = stub.calls().len();
        sweep.step(true).await;
        let resumed: Vec<String> = stub
            .calls()
            .split_off(before)
            .into_iter()
            .flat_map(|call| call.texts)
            .collect();
        assert_eq!(
            resumed.len(),
            6,
            "only the history not yet reached: {resumed:?}"
        );
        assert!(resumed.iter().all(|text| text.contains("history ")));
        assert_eq!(embedded().await, history as i64 + 1);
        let space = VectorKey {
            model: "m1".into(),
            dims: Some(4),
        };
        assert_eq!(pending_count(&db, &space).await.unwrap(), 0);
    }

    async fn rowid_of(db: &LocalDb, turn_id: &str) -> i64 {
        db.query_one(
            "SELECT rowid FROM turns WHERE id = ?1",
            params![turn_id],
            |row| row.i64(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_turn_that_becomes_visible_below_a_newer_one_is_still_reached() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
        let embedder = tokened_client();
        assert_eq!(pass(&db, &embedder, ALL).await.embedded, 1);
        let head = load_walk(&db).await.unwrap().head.unwrap();

        // Two turns insert concurrently. The first takes the lower rowid but
        // commits after the second, so a pass between the commits sees only
        // the higher one.
        let now = unix_now();
        seed_turn_at(&db, "turn-second", head + 2, now).await;
        let between = pass(&db, &embedder, Scope::Live { floor: None }).await;
        assert_eq!(between.embedded, 1);
        assert_eq!(
            load_walk(&db).await.unwrap().head,
            Some(head),
            "the head stops short of a young turn"
        );

        seed_turn_at(&db, "turn-first", head + 1, now).await;
        let after = pass(&db, &embedder, Scope::Live { floor: None }).await;
        assert_eq!((after.embedded, after.examined), (1, 2));
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_rowid_reused_below_the_head_is_still_reached() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
        let embedder = tokened_client();
        assert_eq!(pass(&db, &embedder, ALL).await.embedded, 2);
        let reused = rowid_of(&db, "turn-b").await;

        // The newest turn is deleted, and after a restart the allocator hands
        // its rowid out again.
        db.execute_script(
            "DELETE FROM events WHERE turn_id = 'turn-b';
             DELETE FROM turn_embeddings WHERE turn_id = 'turn-b';
             DELETE FROM turns WHERE id = 'turn-b';",
        )
        .await
        .unwrap();
        pass(&db, &embedder, Scope::Live { floor: None }).await;
        assert_eq!(
            load_walk(&db).await.unwrap().head,
            Some(rowid_of(&db, "turn-a").await)
        );
        seed_turn_at(&db, "turn-c", reused, 300).await;
        let reached = pass(&db, &embedder, Scope::Live { floor: None }).await;
        assert_eq!(reached.embedded, 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_open_set_lets_go_of_orphans_and_of_turns_consent_no_longer_covers() {
        let db = migrated_db().await;
        seed_project(&db).await;
        let now = unix_now();
        // Left `running` by a crash months ago; nothing will ever end it.
        seed_turn(&db, "turn-orphan", "running", 100, &[("assistant", "a")]).await;
        seed_turn(
            &db,
            "turn-live",
            "running",
            now - 600,
            &[("assistant", "b")],
        )
        .await;
        let embedder = tokened_client();

        pass(&db, &embedder, ALL).await;
        assert_eq!(load_walk(&db).await.unwrap().open, vec!["turn-live"]);
        let held = pass(&db, &embedder, Scope::Live { floor: None }).await;
        assert_eq!(held.examined, 1);

        // Consent is lost, and the open turn predates the boundary.
        let floor = Some(now);
        pass(&db, &embedder, Scope::Live { floor }).await;
        assert!(load_walk(&db).await.unwrap().open.is_empty());
        let idle = pass(&db, &embedder, Scope::Live { floor }).await;
        assert_eq!(idle.examined, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_open_set_rotates_so_none_waits_behind_turns_that_never_settle() {
        let db = migrated_db().await;
        seed_project(&db).await;
        let embedder = tokened_client();
        let count = OPEN_REVISIT + 44;
        seed_bulk(&db, "open", count, unix_now() - 3600, false).await;
        db.execute("UPDATE turns SET state = 'running'", ())
            .await
            .unwrap();
        // The backward walk opens them newest first, so `open-0` is last.
        pass(&db, &embedder, ALL).await;
        assert_eq!(load_walk(&db).await.unwrap().open.len(), count);
        // A revisit that finds them all still running.
        pass(&db, &embedder, Scope::Live { floor: None }).await;

        db.execute("UPDATE turns SET state = 'complete'", ())
            .await
            .unwrap();
        pass(&db, &embedder, Scope::Live { floor: None }).await;
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'open-0'"
            )
            .await,
            1,
            "the turns past the first revisit come next"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gaining_consent_walks_the_history_it_passed_over() {
        let db = migrated_db().await;
        seed_project(&db).await;
        seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
        seed_turn(&db, "turn-new", "complete", 500, &[("assistant", "b")]).await;
        let embedder = tokened_client();

        let without = pass(&db, &embedder, Scope::History { floor: Some(300) }).await;
        assert_eq!((without.embedded, without.remaining), (1, false));

        let with = pass(&db, &embedder, ALL).await;
        assert_eq!(with.embedded, 1, "the pre-boundary turn is reached");
        assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
    }
}
