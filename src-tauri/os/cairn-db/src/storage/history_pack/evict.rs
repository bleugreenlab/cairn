//! Packed history leaves the database (C2, cairn/7801): the retention
//! evictor's [`crate::storage::retention::Eviction::PackedHistory`] rule.
//!
//! A resolved execution's history is packed into the content store by the
//! pack pass ([`super::catalog::publish`]) and read through the history seam
//! ([`crate::storage::events::history`]). This rule is what then moves it out:
//! it archives, never deletes. A scope's hot rows go only when every one of
//! them is proven present in its pack, and a scope it cannot prove stays hot.
//!
//! # One scope, three steps
//!
//! 1. **Prove**, holding no write. The catalog row is past the window and not
//!    held ([`super::catalog::TierEntry::eviction_hold`]); every issue of the
//!    execution is still resolved at the time it was packed (a reopened or
//!    re-resolved issue is the pack pass's to repack); no run is live; and no
//!    wait, permission, question or batch publication of its jobs is open,
//!    because those readers correlate against hot transcript rows. The pack is
//!    fetched, must hash to its key, open, and verify every frame. Then, per
//!    run, the hot event rowids must equal the pack's.
//! 2. **Mark**, one short write: each run's packed row count and newest event
//!    time go onto its mapping, and `evicted_at` is set by a statement that
//!    re-states every condition of step 1 that another writer could change,
//!    including that the catalog still names the verified pack. From here on
//!    every read of the scope answers from the pack.
//! 3. **Drain**, after [`DRAIN_GRACE_SECS`] (so a read that resolved its
//!    source as hot just before the mark finishes against rows still there):
//!    pages of at most [`PAGE_EVENTS`] events, each with its `event_vibes` and
//!    `event_read_tokens`. Every row a page
//!    deletes must be in the pack, or the scope stops draining and says why.
//!    Each page's write also removes the search-outbox `delete` rows the
//!    events' delete trigger queued in it: an archived event keeps its search
//!    document. When nothing is left, `hot_drained_at` is stamped.
//!
//! Kept, deliberately: `turn_embeddings` (semantic search scans them hot),
//! `session_skyline_cache` with its chunks, and `session_skyline_watermarks` (an archived event
//! still exists, so no counter moves), `tool_invocation_runs` (the
//! reconciliation watermark), the rollups, and `tool_invocations`: the
//! time-composition view intersects their spans with `run_activity_minutes`
//! over windows of any length, and no rollup keeps tool seconds per run and
//! minute. The table is about 2% of the database; it can drain once such a
//! fact is kept.
//!
//! Only execution scopes are archived. Thread ranges are packed but stay hot
//! until the thread readers (unread watermarks, cold-resume clocks) read
//! through to packs.
//!
//! # Cost
//!
//! The walk reads `idx_history_tier_undrained`, which holds only scopes that
//! may still have hot rows, so a pass reads what is left to do, never the
//! catalog. Every hot statement is a seek on run or primary key. A page's write
//! deletes a few hundred rows by rowid.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value as Json;
use turso::Value;

use super::{HistoryPack, PackError, Section};
use crate::storage::content_store::content_hash;
use crate::storage::{ContentStoreError, DbError, DbResult, LocalDb, RowExt};

/// Events one drain page deletes at most, with their child rows.
pub const PAGE_EVENTS: usize = 200;
/// Event payload (`data` plus `data_blob`) one drain page deletes at most,
/// past its first event. A fold's work follows the payload the deletes freed,
/// and payloads run from bytes to megabytes, so pages bounded by rows alone
/// differ a hundredfold in what folding them costs and the evictor's learned
/// cost per page cannot predict the next window; on a production clone one
/// such window folded for 57 s.
pub const PAGE_BYTES: i64 = 1024 * 1024;
/// How long a marked scope's hot rows outlive the mark.
pub const DRAIN_GRACE_SECS: i64 = 120;
/// Notes one pass keeps for its report.
const NOTES_KEPT: usize = 20;

/// The catalog rows that may still hold hot rows, in archive order: every
/// evicted scope not yet drained, whatever its age, and every packed scope
/// past the cutoff, oldest first.
pub(crate) const UNDRAINED_WALK: &str = "SELECT scope_id, content_hash, resolved_at, evicted_at,
            reconstruction_unverified
     FROM history_tier
     WHERE kind = 'execution' AND hot_drained_at IS NULL
       AND (resolved_at > ?2 OR (resolved_at = ?2 AND scope_id > ?3))
       AND (resolved_at < ?1 OR evicted_at IS NOT NULL)
     ORDER BY kind, resolved_at, scope_id LIMIT 1";

/// Why an execution's issues do not allow it to leave the database: one with
/// no issue, or an issue reopened or resolved again since `?2` (the catalog
/// row's `resolved_at`).
pub(crate) const UNRESOLVED_SQL: &str = concat!(
    "SELECT CASE
         WHEN NOT EXISTS (SELECT 1 FROM jobs j WHERE j.execution_id = ?1 AND j.issue_id IS NOT NULL)
           THEN 'no issue'
         WHEN EXISTS (SELECT 1 FROM jobs j JOIN issues i ON i.id = j.issue_id
                      WHERE j.execution_id = ?1
                        AND (i.status NOT IN (",
    crate::resolved_issue_statuses_sql!(),
    ") OR i.completed_at IS NULL
                             OR i.completed_at > ?2))
           THEN 'issue reopened or resolved again since it was packed'
       END"
);

/// Whether any job of the execution still has a run, wait, permission,
/// question or batch publication open. Each probe is driven from `jobs` by
/// execution, through the child table's job or run index.
pub(crate) const OPEN_WORK_SQL: &str = concat!(
    "SELECT 1 FROM jobs j
     WHERE j.execution_id = ?1 AND (
       EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id AND r.status IN ('starting', 'live'))
       OR EXISTS (SELECT 1 FROM agent_waits w WHERE w.job_id = j.id
                  AND w.state IN ('pending', 'resolving'))
       OR EXISTS (SELECT 1 FROM run_batch_adopted_outcomes o WHERE o.job_id = j.id
                  AND o.state <> 'delivered')
       OR EXISTS (SELECT 1 FROM runs r JOIN permission_requests pr ON pr.run_id = r.id
                  WHERE r.job_id = j.id AND ",
    crate::pending_permission_card_sql!(),
    ")
       OR EXISTS (SELECT 1 FROM runs r JOIN prompts q ON q.run_id = r.id
                  WHERE r.job_id = j.id AND q.response IS NULL))
     LIMIT 1"
);

/// Set `evicted_at`, re-stating what another writer could have changed since
/// the proof: the catalog still names the verified pack, recorded as clean;
/// every issue is still resolved as packed; nothing of the execution is open.
pub(crate) const MARK_SQL: &str = concat!(
    "UPDATE history_tier SET evicted_at = ?3
     WHERE scope_id = ?1 AND content_hash = ?2 AND kind = 'execution'
       AND evicted_at IS NULL AND reconstruction_unverified = 0
       AND EXISTS (SELECT 1 FROM jobs j WHERE j.execution_id = ?1 AND j.issue_id IS NOT NULL)
       AND NOT EXISTS (SELECT 1 FROM jobs j JOIN issues i ON i.id = j.issue_id
                       WHERE j.execution_id = ?1
                         AND (i.status NOT IN (",
    crate::resolved_issue_statuses_sql!(),
    ") OR i.completed_at IS NULL
                              OR i.completed_at > history_tier.resolved_at))
       AND NOT EXISTS (SELECT 1 FROM jobs j
         WHERE j.execution_id = ?1 AND (
           EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id AND r.status IN ('starting', 'live'))
           OR EXISTS (SELECT 1 FROM agent_waits w WHERE w.job_id = j.id
                      AND w.state IN ('pending', 'resolving'))
           OR EXISTS (SELECT 1 FROM run_batch_adopted_outcomes o WHERE o.job_id = j.id
                      AND o.state <> 'delivered')
           OR EXISTS (SELECT 1 FROM runs r JOIN permission_requests pr ON pr.run_id = r.id
                      WHERE r.job_id = j.id AND ",
    crate::pending_permission_card_sql!(),
    ")
           OR EXISTS (SELECT 1 FROM runs r JOIN prompts q ON q.run_id = r.id
                      WHERE r.job_id = j.id AND q.response IS NULL)))"
);

/// One run's hot event rowids, on `idx_events_run_id`.
pub(crate) const RUN_ROWIDS: &str = "SELECT rowid FROM events WHERE run_id = ?1";
/// The next page of a run's hot events, with each one's payload size. Turso
/// reads the whole record to return any column, so the size costs nothing.
pub(crate) const RUN_PAGE: &str = "SELECT rowid, id, length(data) + COALESCE(length(data_blob), 0)
     FROM events WHERE run_id = ?1 ORDER BY rowid LIMIT ?2";
/// The search outbox's newest row, read in the page's write before its
/// deletes, so the rows the delete trigger adds are exactly those past it.
const OUTBOX_MARK: &str = "SELECT COALESCE(MAX(rowid), 0) FROM search_outbox";

/// What a pass archived, and what it could not, for its report.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ArchiveTally {
    /// Scopes whose `evicted_at` this pass set.
    pub marked: usize,
    /// Scopes whose last hot row this pass removed.
    pub drained: usize,
    /// Rows removed per table.
    pub events: u64,
    pub event_vibes: u64,
    pub event_read_tokens: u64,
    /// Event payload bytes removed.
    pub bytes: u64,
    /// Scopes passed over, each with why, the first [`NOTES_KEPT`].
    pub passed: Vec<String>,
    /// Scopes passed over in all.
    pub passed_count: usize,
    /// Why the walk stopped early, if it did.
    pub halted: Option<String>,
    /// The slowest prove step, which holds no write.
    pub prove_max: Duration,
}

impl ArchiveTally {
    fn pass(&mut self, scope_id: &str, reason: impl std::fmt::Display) {
        self.passed_count += 1;
        if self.passed.len() < NOTES_KEPT {
            self.passed.push(format!("{scope_id}: {reason}"));
        }
    }

    /// The tally as report lines.
    pub fn notes(&self) -> Vec<String> {
        let mut notes = vec![format!(
            "marked {} drained {} scopes; rows events {} event_vibes {} event_read_tokens {}; bytes {}; slowest proof {} ms",
            self.marked,
            self.drained,
            self.events,
            self.event_vibes,
            self.event_read_tokens,
            self.bytes,
            self.prove_max.as_millis()
        )];
        if let Some(halted) = &self.halted {
            notes.push(format!("halted: {halted}"));
        }
        if self.passed_count > 0 {
            notes.push(format!("{} scopes stay hot", self.passed_count));
            notes.extend(self.passed.iter().cloned());
        }
        notes
    }
}

/// Where the rule's walk stands within one pass.
#[derive(Debug, Default)]
pub struct PackedWalk {
    after: Option<(i64, String)>,
    draining: Option<Draining>,
    pub tally: ArchiveTally,
}

/// One scope being drained.
#[derive(Debug)]
struct Draining {
    scope_id: String,
    proof: Arc<PackProof>,
    runs: VecDeque<String>,
}

/// What a verified pack holds, keyed for the drain's membership checks.
#[derive(Debug, Default)]
struct PackProof {
    /// Run -> its event rowids.
    events: HashMap<String, HashSet<i64>>,
    /// Run -> its newest event's `created_at`.
    last_event_at: HashMap<String, i64>,
    /// Event ids with a packed `event_vibes` row.
    vibes: HashSet<String>,
    /// Event ids with a packed `event_read_tokens` row.
    read_tokens: HashSet<String>,
    /// The runs, in manifest order.
    runs: Vec<String>,
}

/// One page's outcome, for the evictor's report.
pub struct PackedPage {
    pub rows: usize,
    /// Event payload bytes the page removed.
    pub bytes: u64,
    pub select: Duration,
    pub write: Duration,
    pub done: bool,
}

struct Candidate {
    scope_id: String,
    content_hash: String,
    resolved_at: i64,
    evicted_at: Option<i64>,
    unverified: Option<i64>,
}

enum Proven {
    Proof(PackProof),
    Pass(String),
    Halt(String),
}

/// One step of the rule: a drain page of the scope in hand, or the proof and
/// mark of the next one. `cutoff` is `now` less the history window.
pub async fn page(
    db: &LocalDb,
    now: i64,
    cutoff: i64,
    walk: &mut PackedWalk,
) -> DbResult<PackedPage> {
    let started = Instant::now();
    if walk.draining.is_some() {
        return drain_page(db, now, walk, started).await;
    }
    let (after_at, after_id) = walk.after.clone().unwrap_or((i64::MIN, String::new()));
    let next = db
        .query_opt(UNDRAINED_WALK, (cutoff, after_at, after_id), |row| {
            Ok(Candidate {
                scope_id: row.text(0)?,
                content_hash: row.text(1)?,
                resolved_at: row.i64(2)?,
                evicted_at: row.opt_i64(3)?,
                unverified: row.opt_i64(4)?,
            })
        })
        .await?;
    let Some(candidate) = next else {
        return Ok(idle(started, true));
    };
    walk.after = Some((candidate.resolved_at, candidate.scope_id.clone()));
    if let Some(evicted_at) = candidate.evicted_at {
        if evicted_at > now - DRAIN_GRACE_SECS {
            return Ok(idle(started, false));
        }
    } else if let Some(reason) = hold(db, &candidate).await? {
        walk.tally.pass(&candidate.scope_id, reason);
        return Ok(idle(started, false));
    }
    let proving = Instant::now();
    let proven = prove(db, &candidate).await?;
    walk.tally.prove_max = walk.tally.prove_max.max(proving.elapsed());
    let proof = match proven {
        Proven::Proof(proof) => proof,
        Proven::Pass(reason) => {
            walk.tally.pass(&candidate.scope_id, reason);
            return Ok(idle(started, false));
        }
        Proven::Halt(reason) => {
            walk.tally.halted = Some(reason);
            return Ok(idle(started, true));
        }
    };
    let select = started.elapsed();
    let write_started = Instant::now();
    if candidate.evicted_at.is_none() {
        if !mark(db, &candidate, &proof, now).await? {
            walk.tally.pass(
                &candidate.scope_id,
                "changed after its proof; left for the next pass",
            );
            return Ok(idle(started, false));
        }
        walk.tally.marked += 1;
        // The scope drains on a later page once its grace has run.
        return Ok(PackedPage {
            rows: 0,
            bytes: 0,
            select,
            write: write_started.elapsed(),
            done: false,
        });
    }
    walk.draining = Some(Draining {
        scope_id: candidate.scope_id,
        runs: proof.runs.iter().cloned().collect(),
        proof: Arc::new(proof),
    });
    Ok(PackedPage {
        rows: 0,
        bytes: 0,
        select,
        write: Duration::ZERO,
        done: false,
    })
}

fn idle(started: Instant, done: bool) -> PackedPage {
    PackedPage {
        rows: 0,
        bytes: 0,
        select: started.elapsed(),
        write: Duration::ZERO,
        done,
    }
}

/// Why a scope not yet evicted must stay, read without opening its pack.
async fn hold(db: &LocalDb, candidate: &Candidate) -> DbResult<Option<String>> {
    match candidate.unverified {
        None => {
            return Ok(Some(
                "reconstruction not recorded; awaiting its repack".into(),
            ))
        }
        Some(unverified) if unverified > 0 => {
            return Ok(Some(format!(
                "{unverified} reconstructions do not match their recorded sha"
            )))
        }
        Some(_) => {}
    }
    let unresolved = db
        .query_opt(
            UNRESOLVED_SQL,
            (candidate.scope_id.clone(), candidate.resolved_at),
            |row| row.opt_text(0),
        )
        .await?
        .flatten();
    if unresolved.is_some() {
        return Ok(unresolved);
    }
    let open = db
        .query_opt(OPEN_WORK_SQL, (candidate.scope_id.clone(),), |row| {
            row.i64(0)
        })
        .await?;
    Ok(open.map(|_| "a run, wait, permission, question or publication is still open".into()))
}

/// Fetch, verify and index the pack, then check every run's hot rowids
/// against it: equal before the mark, contained after it.
async fn prove(db: &LocalDb, candidate: &Candidate) -> DbResult<Proven> {
    let Some(store) = db.content_store().cloned() else {
        return Ok(Proven::Halt("this database has no archive store".into()));
    };
    let bytes = match store.get(&candidate.content_hash).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            return Ok(Proven::Pass(format!(
                "pack {} is missing from the archive",
                candidate.content_hash
            )))
        }
        Err(ContentStoreError::Offline { path }) => {
            return Ok(Proven::Halt(format!("archive offline: {}", path.display())))
        }
        Err(error) => return Ok(Proven::Pass(format!("pack unreadable: {error}"))),
    };
    let expected = candidate.content_hash.clone();
    let indexed = tokio::task::spawn_blocking(move || index_pack(bytes, &expected))
        .await
        .map_err(|error| DbError::internal(format!("pack proof task failed: {error}")))?;
    let proof = match indexed {
        Ok(proof) => proof,
        Err(reason) => return Ok(Proven::Pass(reason)),
    };
    for run in &proof.runs {
        let hot: HashSet<i64> = db
            .query_all(RUN_ROWIDS, (run.clone(),), |row| row.i64(0))
            .await?
            .into_iter()
            .collect();
        let packed = proof.events.get(run).cloned().unwrap_or_default();
        let unpacked = hot.difference(&packed).count();
        if unpacked > 0 {
            return Ok(Proven::Pass(format!(
                "run {run}: {unpacked} hot events are not in the pack"
            )));
        }
        if candidate.evicted_at.is_none() && hot.len() != packed.len() {
            return Ok(Proven::Pass(format!(
                "run {run}: the pack holds {} events the database does not",
                packed.len() - hot.len()
            )));
        }
    }
    Ok(Proven::Proof(proof))
}

/// The stored bytes hash to their key, open, verify against their manifest,
/// and are indexed by run for the membership checks.
fn index_pack(bytes: Vec<u8>, expected: &str) -> Result<PackProof, String> {
    let _region = cairn_platform::runtime_regions::enter("archival/pack");
    let stored = content_hash(&bytes);
    if stored != expected {
        return Err(format!("pack bytes hash to {stored}, not their key"));
    }
    let pack = HistoryPack::open(bytes).map_err(|error| format!("pack does not open: {error}"))?;
    pack.verify()
        .map_err(|error| format!("pack does not verify: {error}"))?;
    proof_of(&pack).map_err(|error| format!("pack does not decode: {error}"))
}

fn proof_of(pack: &HistoryPack) -> Result<PackProof, PackError> {
    let corrupt = |what: &str| PackError::Corrupt(format!("a packed row without {what}"));
    let int = |row: &serde_json::Map<String, Json>, name: &str| {
        row.get(name)
            .and_then(Json::as_i64)
            .ok_or_else(|| corrupt(name))
    };
    let text = |row: &serde_json::Map<String, Json>, name: &str| {
        row.get(name)
            .and_then(Json::as_str)
            .map(str::to_string)
            .ok_or_else(|| corrupt(name))
    };
    let mut proof = PackProof::default();
    for run in &pack.manifest().runs {
        let mut rowids = HashSet::new();
        let mut newest = None::<i64>;
        for row in pack.rows(Section::Events, &run.id) {
            let row = row?;
            rowids.insert(int(&row, "rowid")?);
            let created_at = int(&row, "created_at")?;
            newest = Some(newest.map_or(created_at, |at| at.max(created_at)));
        }
        if rowids.len() as u64 != run.event_rows {
            return Err(PackError::Corrupt(format!(
                "run {} holds {} events, manifest says {}",
                run.id,
                rowids.len(),
                run.event_rows
            )));
        }
        for row in pack.rows(Section::EventVibes, &run.id) {
            proof.vibes.insert(text(&row?, "event_id")?);
        }
        for row in pack.rows(Section::EventReadTokens, &run.id) {
            proof.read_tokens.insert(text(&row?, "event_id")?);
        }
        if let Some(newest) = newest {
            proof.last_event_at.insert(run.id.clone(), newest);
        }
        proof.events.insert(run.id.clone(), rowids);
        proof.runs.push(run.id.clone());
    }
    Ok(proof)
}

/// Record each run's packed metadata and set `evicted_at`, in one write.
/// Returns whether the scope was marked.
async fn mark(db: &LocalDb, candidate: &Candidate, proof: &PackProof, now: i64) -> DbResult<bool> {
    let runs: Vec<(String, i64, Option<i64>)> = proof
        .runs
        .iter()
        .map(|run| {
            (
                run.clone(),
                proof.events.get(run).map_or(0, |rows| rows.len() as i64),
                proof.last_event_at.get(run).copied(),
            )
        })
        .collect();
    let scope_id = candidate.scope_id.clone();
    let hash = candidate.content_hash.clone();
    // Raised before the transaction can commit, so no reader takes the
    // hot-only shortcut once a scope reads from its pack.
    db.mark_history_evicted();
    db.write(move |conn| {
        let runs = runs.clone();
        let scope_id = scope_id.clone();
        let hash = hash.clone();
        Box::pin(async move {
            for (run, rows, last) in &runs {
                conn.execute(
                    "UPDATE history_tier_runs SET event_rows = ?3, last_event_at = ?4
                     WHERE run_id = ?1 AND scope_id = ?2",
                    vec![
                        Value::Text(run.clone()),
                        Value::Text(scope_id.clone()),
                        Value::Integer(*rows),
                        last.map_or(Value::Null, Value::Integer),
                    ],
                )
                .await?;
            }
            let marked = conn
                .execute(
                    MARK_SQL,
                    vec![
                        Value::Text(scope_id.clone()),
                        Value::Text(hash.clone()),
                        Value::Integer(now),
                    ],
                )
                .await?;
            if marked == 0 {
                // Roll the metadata back with the mark it belongs to.
                return Err(DbError::internal(NOT_MARKED));
            }
            Ok(())
        })
    })
    .await
    .map(|()| true)
    .or_else(|error| match &error {
        DbError::Internal(message) if message == NOT_MARKED => Ok(false),
        _ => Err(error),
    })
}

const NOT_MARKED: &str = "packed history: the scope changed after its proof";

/// One page of the scope in hand: its next events with their child rows.
async fn drain_page(
    db: &LocalDb,
    now: i64,
    walk: &mut PackedWalk,
    started: Instant,
) -> DbResult<PackedPage> {
    let draining = walk.draining.as_mut().expect("a scope in hand");
    let proof = draining.proof.clone();
    while let Some(run) = draining.runs.front().cloned() {
        let sized: Vec<(i64, String, i64)> = db
            .query_all(RUN_PAGE, (run.clone(), PAGE_EVENTS as i64), |row| {
                Ok((row.i64(0)?, row.text(1)?, row.opt_i64(2)?.unwrap_or(0)))
            })
            .await?;
        if !sized.is_empty() {
            let mut bytes = 0i64;
            let events: Vec<(i64, String)> = sized
                .into_iter()
                .enumerate()
                .take_while(|(at, (_, _, size))| {
                    let fits = *at == 0 || bytes + size <= PAGE_BYTES;
                    if fits {
                        bytes += size;
                    }
                    fits
                })
                .map(|(_, (rowid, id, _))| (rowid, id))
                .collect();
            let bytes = bytes.max(0) as u64;
            let packed = proof.events.get(&run).cloned().unwrap_or_default();
            if let Some((rowid, _)) = events.iter().find(|(rowid, _)| !packed.contains(rowid)) {
                let reason = format!("run {run}: hot event rowid {rowid} is not in the pack");
                return Ok(stop(walk, reason, started));
            }
            let ids: Vec<String> = events.iter().map(|(_, id)| id.clone()).collect();
            let vibes = children(db, "event_vibes", &ids).await?;
            let tokens = children(db, "event_read_tokens", &ids).await?;
            if let Some((_, id)) = vibes.iter().find(|(_, id)| !proof.vibes.contains(id)) {
                return Ok(stop(
                    walk,
                    format!("event {id}: its vibe is not in the pack"),
                    started,
                ));
            }
            if let Some((_, id)) = tokens
                .iter()
                .find(|(_, id)| !proof.read_tokens.contains(id))
            {
                let reason = format!("event {id}: its read tokens are not in the pack");
                return Ok(stop(walk, reason, started));
            }
            let select = started.elapsed();
            let write_started = Instant::now();
            let deleted = delete_events(db, &events, &vibes, &tokens).await?;
            walk.tally.events += events.len() as u64;
            walk.tally.event_vibes += vibes.len() as u64;
            walk.tally.event_read_tokens += tokens.len() as u64;
            walk.tally.bytes += bytes;
            return Ok(PackedPage {
                rows: deleted,
                bytes,
                select,
                write: write_started.elapsed(),
                done: false,
            });
        }
        draining.runs.pop_front();
    }
    let scope_id = draining.scope_id.clone();
    db.execute(
        "UPDATE history_tier SET hot_drained_at = ?2 WHERE scope_id = ?1 AND evicted_at IS NOT NULL",
        (scope_id, now),
    )
    .await?;
    walk.draining = None;
    walk.tally.drained += 1;
    Ok(idle(started, false))
}

/// Stop draining the scope in hand: it stays evicted, reads stay on its pack,
/// and the rows the pack does not hold stay where they are.
fn stop(walk: &mut PackedWalk, reason: String, started: Instant) -> PackedPage {
    if let Some(draining) = walk.draining.take() {
        walk.tally.pass(&draining.scope_id, reason);
    }
    idle(started, false)
}

/// `(rowid, event_id)` of a child table's rows for `ids`, by primary key.
async fn children(db: &LocalDb, table: &str, ids: &[String]) -> DbResult<Vec<(i64, String)>> {
    let placeholders = (1..=ids.len())
        .map(|at| format!("?{at}"))
        .collect::<Vec<_>>()
        .join(", ");
    db.query_all(
        format!("SELECT rowid, event_id FROM {table} WHERE event_id IN ({placeholders})"),
        ids.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
        |row| Ok((row.i64(0)?, row.text(1)?)),
    )
    .await
}

async fn delete_rowids(
    conn: &crate::storage::TrackedConnection,
    table: &str,
    rowids: &[i64],
) -> DbResult<u64> {
    if rowids.is_empty() {
        return Ok(0);
    }
    let placeholders = (1..=rowids.len())
        .map(|at| format!("?{at}"))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(conn
        .execute(
            &format!("DELETE FROM {table} WHERE rowid IN ({placeholders})"),
            rowids
                .iter()
                .copied()
                .map(Value::Integer)
                .collect::<Vec<_>>(),
        )
        .await?)
}

/// Delete one page's child rows and events, and the search-outbox deletes the
/// events' trigger queued, in one write. Returns the rows removed.
async fn delete_events(
    db: &LocalDb,
    events: &[(i64, String)],
    vibes: &[(i64, String)],
    tokens: &[(i64, String)],
) -> DbResult<usize> {
    let event_rowids: Vec<i64> = events.iter().map(|(rowid, _)| *rowid).collect();
    let event_ids: Vec<String> = events.iter().map(|(_, id)| id.clone()).collect();
    let vibe_rowids: Vec<i64> = vibes.iter().map(|(rowid, _)| *rowid).collect();
    let token_rowids: Vec<i64> = tokens.iter().map(|(rowid, _)| *rowid).collect();
    let rows = event_rowids.len() + vibe_rowids.len() + token_rowids.len();
    db.write(move |conn| {
        let event_rowids = event_rowids.clone();
        let event_ids = event_ids.clone();
        let vibe_rowids = vibe_rowids.clone();
        let token_rowids = token_rowids.clone();
        Box::pin(async move {
            let mark = {
                let mut rows = conn.query(OUTBOX_MARK, ()).await?;
                let mark = match rows.next().await? {
                    Some(row) => row.i64(0)?,
                    None => 0,
                };
                drop(rows);
                mark
            };
            delete_rowids(conn, "event_vibes", &vibe_rowids).await?;
            delete_rowids(conn, "event_read_tokens", &token_rowids).await?;
            let deleted = delete_rowids(conn, "events", &event_rowids).await?;
            if deleted != event_rowids.len() as u64 {
                return Err(DbError::internal(format!(
                    "packed history: deleted {deleted} events, selected {}",
                    event_rowids.len()
                )));
            }
            let placeholders = (2..=event_ids.len() + 1)
                .map(|at| format!("?{at}"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut binds = vec![Value::Integer(mark)];
            binds.extend(event_ids.iter().cloned().map(Value::Text));
            conn.execute(
                &format!(
                    "DELETE FROM search_outbox WHERE rowid > ?1 AND source_table = 'events'
                     AND op = 'delete' AND status = 'pending' AND source_id IN ({placeholders})"
                ),
                binds,
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(rows)
}

#[cfg(test)]
#[path = "evict_tests.rs"]
mod tests;

#[cfg(test)]
#[test]
fn job_wait_readers_share_the_permission_predicate() {
    let source = include_str!("evict.rs")
        .split("#[cfg(test)]\n#[test]\nfn job_wait_readers_share_the_permission_predicate")
        .next()
        .unwrap();
    let (_, query) = source.split_once("const OPEN_WORK_SQL").unwrap();
    assert!(query
        .lines()
        .take(45)
        .any(|line| line.contains("pending_permission_card_sql!()")));
}
