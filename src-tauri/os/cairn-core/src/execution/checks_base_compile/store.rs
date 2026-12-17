//! Durable records of automatic review lanes held on a recorded main compile
//! break (tenet 1230), one per producing job, sealed head, turn-end attempt
//! and lane.
//!
//! A hold is a non-verdict: it is never written to the observation or verdict
//! cache tables, and its `reusable` column is pinned to 0 by the schema.
//!
//! Each record moves forward through these states only:
//!
//! - **intent**: the transaction is preparing to omit the lane. The intent
//!   and its confirmation commit together, so a crash cannot strand an intent.
//! - **held**: the omission is confirmed. The record is now the obligation to re-arm, and its
//!   evidence is immutable (a schema trigger enforces it). Status reads see
//!   only this state.
//! - **rearm_pending**: [`request_rearm`] recorded successor demand with its
//!   coordinates: the head and merge-base to run on and a successor attempt id
//!   minted with the demand. A job has at most one pending demand; a newer one
//!   re-targets every pending lane of the job, and an identical one coalesces.
//! - **rearmed**: [`claim_rearm_conn`] claimed the demand. The caller runs it
//!   in the same transaction that creates the successor attempt row under the
//!   stored id, so an unclaimed demand always means no successor exists yet and
//!   a restart that finds one in [`pending_rearms`] re-creates the same attempt
//!   rather than a second.
//! - **retired**: no successor is owed (the job ended, or a newer evaluation
//!   superseded the hold).

use cairn_common::ids;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;

/// The coordinates a hold is keyed by.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct HoldKey {
    pub job_id: String,
    pub sealed_commit: String,
    pub attempt_id: String,
    pub check_name: String,
}

/// Whether the lane was held before placement, or its already-started result
/// was attributed to the base break.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HoldOrigin {
    Admission,
    /// `publication` names the shared execution whose result was attributed.
    /// A coalesced explicit request records that same run's verdict; that
    /// recording answers the request and does not retire the hold.
    Result {
        publication: Option<String>,
    },
}

impl HoldOrigin {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Admission => "admission",
            Self::Result { .. } => "result",
        }
    }

    fn publication(&self) -> Option<&str> {
        match self {
            Self::Admission => None,
            Self::Result { publication } => publication.as_deref(),
        }
    }

    fn parse(value: &str, publication: Option<String>) -> DbResult<Self> {
        match value {
            "admission" => Ok(Self::Admission),
            "result" => Ok(Self::Result { publication }),
            other => Err(DbError::Row(format!(
                "unknown compile hold origin `{other}`"
            ))),
        }
    }
}

/// What a hold cites. `fingerprint_json` is the evaluator's serialized
/// normalized compile fingerprint; storage does not interpret it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HoldEvidence {
    pub project_id: String,
    pub input_hash: String,
    pub origin: HoldOrigin,
    pub merge_base: String,
    pub observed_commit: String,
    pub fingerprint_json: String,
    pub observation_id: String,
    pub observation_uri: String,
    pub incident_uri: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HoldState {
    Intent,
    Held,
    RearmPending,
    Rearmed,
    Retired,
}

impl HoldState {
    fn parse(value: &str) -> DbResult<Self> {
        match value {
            "intent" => Ok(Self::Intent),
            "held" => Ok(Self::Held),
            "rearm_pending" => Ok(Self::RearmPending),
            "rearmed" => Ok(Self::Rearmed),
            "retired" => Ok(Self::Retired),
            other => Err(DbError::Row(format!(
                "unknown compile hold state `{other}`"
            ))),
        }
    }
}

/// Where a re-armed job's successor wave runs, and the attempt id it takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Successor {
    pub commit: String,
    pub merge_base: String,
    pub attempt_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HoldRecord {
    pub key: HoldKey,
    pub evidence: HoldEvidence,
    pub successor: Option<Successor>,
    pub rearm_reason: Option<String>,
    pub held_at_ms: Option<i64>,
}

/// One job's owed successor wave and the held lanes it answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RearmDemand {
    pub job_id: String,
    pub successor: Successor,
    pub reason: String,
    pub lanes: Vec<HoldKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RearmOutcome {
    pub successor: Successor,
    /// Held lanes this call moved to pending demand.
    pub newly_pending: u64,
    /// The job already owed a successor at these coordinates; its id is kept.
    pub coalesced: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimOutcome {
    /// This call claimed the demand for that many lanes.
    Claimed(u64),
    /// An earlier claim already took this successor id.
    AlreadyClaimed,
    /// No demand carries this id: it was re-targeted or retired. The caller
    /// must not create the successor.
    NoDemand,
}

const COLUMNS: &str = "job_id,sealed_commit,attempt_id,check_name,project_id,input_hash,origin,
    merge_base,observed_commit,fingerprint_json,observation_id,observation_uri,incident_uri,
    successor_commit,successor_merge_base,successor_attempt_id,rearm_reason,held_at_ms,
    source_publication_id";

const KEY_WHERE: &str = "job_id=?1 AND sealed_commit=?2 AND attempt_id=?3 AND check_name=?4";

fn record_row(row: &cairn_db::turso::Row) -> DbResult<HoldRecord> {
    let successor = match (row.opt_text(13)?, row.opt_text(14)?, row.opt_text(15)?) {
        (Some(commit), Some(merge_base), Some(attempt_id)) => Some(Successor {
            commit,
            merge_base,
            attempt_id,
        }),
        _ => None,
    };
    Ok(HoldRecord {
        key: HoldKey {
            job_id: row.text(0)?,
            sealed_commit: row.text(1)?,
            attempt_id: row.text(2)?,
            check_name: row.text(3)?,
        },
        evidence: HoldEvidence {
            project_id: row.text(4)?,
            input_hash: row.text(5)?,
            origin: HoldOrigin::parse(&row.text(6)?, row.opt_text(18)?)?,
            merge_base: row.text(7)?,
            observed_commit: row.text(8)?,
            fingerprint_json: row.text(9)?,
            observation_id: row.text(10)?,
            observation_uri: row.text(11)?,
            incident_uri: row.opt_text(12)?,
        },
        successor,
        rearm_reason: row.opt_text(16)?,
        held_at_ms: row.opt_i64(17)?,
    })
}

async fn state_conn(conn: &TrackedConnection, key: &HoldKey) -> DbResult<Option<HoldState>> {
    let mut rows = conn
        .query(
            format!("SELECT state FROM check_compile_holds WHERE {KEY_WHERE}"),
            params![
                key.job_id.as_str(),
                key.sealed_commit.as_str(),
                key.attempt_id.as_str(),
                key.check_name.as_str()
            ],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(HoldState::parse(&row.text(0)?)?)),
        None => Ok(None),
    }
}

/// Record (or retry) the intent to omit these lanes, in one transaction. An
/// intent's evidence is refreshed; a lane past intent keeps its record. The
/// returned states are in input order, so a caller sees which lanes an earlier
/// pass already confirmed.
#[cfg(test)]
async fn record_intent(
    db: &LocalDb,
    holds: &[(HoldKey, HoldEvidence)],
    now_ms: i64,
) -> DbResult<Vec<HoldState>> {
    let holds = holds.to_vec();
    db.write(|conn| {
        let holds = holds.clone();
        Box::pin(async move { record_intent_conn(conn, &holds, now_ms).await })
    })
    .await
}

async fn record_intent_conn(
    conn: &TrackedConnection,
    holds: &[(HoldKey, HoldEvidence)],
    now_ms: i64,
) -> DbResult<Vec<HoldState>> {
    let mut states = Vec::with_capacity(holds.len());
    for (key, evidence) in holds {
        let refreshed = conn
            .execute(
                format!(
                    "UPDATE check_compile_holds SET project_id=?5,input_hash=?6,origin=?7,
                     merge_base=?8,observed_commit=?9,fingerprint_json=?10,
                     observation_id=?11,observation_uri=?12,incident_uri=?13,
                     updated_at_ms=?14,source_publication_id=?15
                     WHERE {KEY_WHERE} AND state='intent'"
                ),
                params![
                    key.job_id.as_str(),
                    key.sealed_commit.as_str(),
                    key.attempt_id.as_str(),
                    key.check_name.as_str(),
                    evidence.project_id.as_str(),
                    evidence.input_hash.as_str(),
                    evidence.origin.as_str(),
                    evidence.merge_base.as_str(),
                    evidence.observed_commit.as_str(),
                    evidence.fingerprint_json.as_str(),
                    evidence.observation_id.as_str(),
                    evidence.observation_uri.as_str(),
                    evidence.incident_uri.as_deref(),
                    now_ms,
                    evidence.origin.publication()
                ],
            )
            .await?;
        if refreshed == 0 {
            conn.execute(
                "INSERT INTO check_compile_holds
                 (job_id,sealed_commit,attempt_id,check_name,project_id,input_hash,origin,
                  merge_base,observed_commit,fingerprint_json,observation_id,
                  observation_uri,incident_uri,state,created_at_ms,updated_at_ms,
                  source_publication_id)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,'intent',?14,?14,?15)
                 ON CONFLICT(job_id,sealed_commit,attempt_id,check_name) DO NOTHING",
                params![
                    key.job_id.as_str(),
                    key.sealed_commit.as_str(),
                    key.attempt_id.as_str(),
                    key.check_name.as_str(),
                    evidence.project_id.as_str(),
                    evidence.input_hash.as_str(),
                    evidence.origin.as_str(),
                    evidence.merge_base.as_str(),
                    evidence.observed_commit.as_str(),
                    evidence.fingerprint_json.as_str(),
                    evidence.observation_id.as_str(),
                    evidence.observation_uri.as_str(),
                    evidence.incident_uri.as_deref(),
                    now_ms,
                    evidence.origin.publication()
                ],
            )
            .await?;
        }
        let state = state_conn(conn, key)
            .await?
            .ok_or_else(|| DbError::Row("compile hold intent missing".into()))?;
        states.push(state);
    }
    Ok(states)
}

pub(crate) async fn settle(
    db: &LocalDb,
    key: HoldKey,
    evidence: HoldEvidence,
    now_ms: i64,
) -> DbResult<bool> {
    db.write(|conn| {
        let (key, evidence) = (key.clone(), evidence.clone());
        Box::pin(async move {
            let keys = [key.clone()];
            record_intent_conn(conn, &[(key, evidence)], now_ms).await?;
            Ok(!confirm_held_conn(conn, &keys, now_ms).await?.is_empty())
        })
    })
    .await
}

/// Confirm the omission of these lanes inside the caller's transaction:
/// every intent among them becomes held. Returns the keys now held, including
/// ones an earlier confirmation took; a lane with no intent is not held.
async fn confirm_held_conn(
    conn: &TrackedConnection,
    keys: &[HoldKey],
    now_ms: i64,
) -> DbResult<Vec<HoldKey>> {
    let mut held = Vec::with_capacity(keys.len());
    for key in keys {
        conn.execute(
            format!(
                "UPDATE check_compile_holds SET state='held',held_at_ms=?5,updated_at_ms=?5
                 WHERE {KEY_WHERE} AND state='intent'"
            ),
            params![
                key.job_id.as_str(),
                key.sealed_commit.as_str(),
                key.attempt_id.as_str(),
                key.check_name.as_str(),
                now_ms
            ],
        )
        .await?;
        if state_conn(conn, key).await? == Some(HoldState::Held) {
            held.push(key.clone());
        }
    }
    Ok(held)
}

/// [`confirm_held_conn`] in its own transaction: all of the lanes or none.
#[cfg(test)]
async fn confirm_held(db: &LocalDb, keys: &[HoldKey], now_ms: i64) -> DbResult<Vec<HoldKey>> {
    let keys = keys.to_vec();
    db.write(|conn| {
        let keys = keys.clone();
        Box::pin(async move { confirm_held_conn(conn, &keys, now_ms).await })
    })
    .await
}

/// Drop the intents of lanes that placed after all. Confirmed holds stay.
#[cfg(test)]
async fn abandon_intent(db: &LocalDb, keys: &[HoldKey]) -> DbResult<u64> {
    let keys = keys.to_vec();
    db.write(|conn| {
        let keys = keys.clone();
        Box::pin(async move {
            let mut removed = 0;
            for key in &keys {
                removed += conn
                    .execute(
                        format!(
                            "DELETE FROM check_compile_holds WHERE {KEY_WHERE} AND state='intent'"
                        ),
                        params![
                            key.job_id.as_str(),
                            key.sealed_commit.as_str(),
                            key.attempt_id.as_str(),
                            key.check_name.as_str()
                        ],
                    )
                    .await?;
            }
            Ok(removed)
        })
    })
    .await
}

/// The confirmed holds on one job's sealed head, across its attempts: what
/// `/checks`, the turn-end result and the settled wake project. Pending
/// intents and resolved holds are not shown.
pub(crate) async fn held_for_head(
    db: &LocalDb,
    job_id: &str,
    sealed_commit: &str,
) -> DbResult<Vec<HoldRecord>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM check_compile_holds
             WHERE job_id=?1 AND sealed_commit=?2 AND state='held'
             ORDER BY attempt_id,check_name"
        ),
        params![job_id.to_string(), sealed_commit.to_string()],
        record_row,
    )
    .await
}

pub(crate) async fn refresh_incident(
    db: &LocalDb,
    key: &HoldKey,
    incident: Option<&str>,
) -> DbResult<bool> {
    let changed = db
        .execute(
            format!(
                "UPDATE check_compile_holds SET incident_uri=?5
            WHERE {KEY_WHERE} AND state='held' AND incident_uri IS NOT ?5"
            ),
            params![
                key.job_id.as_str(),
                key.sealed_commit.as_str(),
                key.attempt_id.as_str(),
                key.check_name.as_str(),
                incident
            ],
        )
        .await?;
    Ok(changed != 0)
}

/// Confirmed holds awaiting re-evaluation (startup, incident close, a new
/// observation), for one project or every project.
pub(crate) async fn held(db: &LocalDb, project_id: Option<&str>) -> DbResult<Vec<HoldRecord>> {
    match project_id {
        Some(project_id) => {
            db.query_all(
                format!(
                    "SELECT {COLUMNS} FROM check_compile_holds INDEXED BY idx_check_compile_holds_project_state
                     WHERE project_id=?1 AND state='held'
                     ORDER BY job_id,sealed_commit,attempt_id,check_name"
                ),
                params![project_id.to_string()],
                record_row,
            )
            .await
        }
        None => {
            db.query_all(
                format!(
                    "SELECT {COLUMNS} FROM check_compile_holds INDEXED BY idx_check_compile_holds_state
                     WHERE state='held' ORDER BY job_id,sealed_commit,attempt_id,check_name"
                ),
                (),
                record_row,
            )
            .await
        }
    }
}

/// Record that these held lanes of one job are owed a successor wave at
/// `commit` / `merge_base`. Pending demand is persisted before anything is
/// published or claimed, so a crash leaves it for [`pending_rearms`]. Every
/// pending lane of the job is re-targeted to the newest coordinates under one
/// successor id; repeating identical coordinates keeps that id.
pub(crate) async fn request_rearm(
    db: &LocalDb,
    keys: &[HoldKey],
    commit: &str,
    merge_base: &str,
    reason: &str,
    now_ms: i64,
) -> DbResult<RearmOutcome> {
    let Some(job_id) = keys.first().map(|key| key.job_id.clone()) else {
        return Err(DbError::Row("rearm demand names no lanes".into()));
    };
    if keys.iter().any(|key| key.job_id != job_id) {
        return Err(DbError::Row("rearm demand spans several jobs".into()));
    }
    let keys = keys.to_vec();
    let (commit, merge_base, reason) = (
        commit.to_string(),
        merge_base.to_string(),
        reason.to_string(),
    );
    db.write(|conn| {
        let (keys, job_id) = (keys.clone(), job_id.clone());
        let (commit, merge_base, reason) = (commit.clone(), merge_base.clone(), reason.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT successor_attempt_id FROM check_compile_holds
                     WHERE job_id=?1 AND state='rearm_pending'
                       AND successor_commit=?2 AND successor_merge_base=?3
                     LIMIT 1",
                    params![job_id.as_str(), commit.as_str(), merge_base.as_str()],
                )
                .await?;
            let existing = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            let coalesced = existing.is_some();
            let attempt_id = existing.unwrap_or_else(|| ids::mint_child(&job_id));
            conn.execute(
                "UPDATE check_compile_holds
                 SET successor_commit=?2,successor_merge_base=?3,successor_attempt_id=?4,
                     rearm_reason=?5,updated_at_ms=?6
                 WHERE job_id=?1 AND state='rearm_pending'
                   AND (successor_commit<>?2 OR successor_merge_base<>?3
                        OR successor_attempt_id<>?4)",
                params![
                    job_id.as_str(),
                    commit.as_str(),
                    merge_base.as_str(),
                    attempt_id.as_str(),
                    reason.as_str(),
                    now_ms
                ],
            )
            .await?;
            let mut newly_pending = 0;
            for key in &keys {
                newly_pending += conn
                    .execute(
                        format!(
                            "UPDATE check_compile_holds
                             SET state='rearm_pending',successor_commit=?5,
                                 successor_merge_base=?6,successor_attempt_id=?7,
                                 rearm_reason=?8,updated_at_ms=?9
                             WHERE {KEY_WHERE} AND state='held'"
                        ),
                        params![
                            key.job_id.as_str(),
                            key.sealed_commit.as_str(),
                            key.attempt_id.as_str(),
                            key.check_name.as_str(),
                            commit.as_str(),
                            merge_base.as_str(),
                            attempt_id.as_str(),
                            reason.as_str(),
                            now_ms
                        ],
                    )
                    .await?;
            }
            Ok(RearmOutcome {
                successor: Successor {
                    commit: commit.clone(),
                    merge_base: merge_base.clone(),
                    attempt_id,
                },
                newly_pending,
                coalesced,
            })
        })
    })
    .await
}

/// Owed successor waves not yet claimed, one per job, for one project or
/// every project: what startup reconciliation re-issues.
pub(crate) async fn pending_rearms(
    db: &LocalDb,
    project_id: Option<&str>,
) -> DbResult<Vec<RearmDemand>> {
    let records = match project_id {
        Some(project_id) => {
            db.query_all(
                format!(
                    "SELECT {COLUMNS} FROM check_compile_holds INDEXED BY idx_check_compile_holds_project_state
                     WHERE project_id=?1 AND state='rearm_pending'
                     ORDER BY job_id,successor_attempt_id,sealed_commit,attempt_id,check_name"
                ),
                params![project_id.to_string()],
                record_row,
            )
            .await?
        }
        None => {
            db.query_all(
                format!(
                    "SELECT {COLUMNS} FROM check_compile_holds INDEXED BY idx_check_compile_holds_state
                     WHERE state='rearm_pending' ORDER BY job_id,successor_attempt_id,sealed_commit,attempt_id,check_name"
                ),
                (),
                record_row,
            )
            .await?
        }
    };
    let mut demands: Vec<RearmDemand> = Vec::new();
    for record in records {
        let successor = record
            .successor
            .ok_or_else(|| DbError::Row("pending compile rearm has no successor".into()))?;
        match demands.last_mut() {
            Some(demand) if demand.job_id == record.key.job_id && demand.successor == successor => {
                demand.lanes.push(record.key);
            }
            _ => demands.push(RearmDemand {
                job_id: record.key.job_id.clone(),
                successor,
                reason: record.rearm_reason.unwrap_or_default(),
                lanes: vec![record.key],
            }),
        }
    }
    Ok(demands)
}

/// Claim a job's pending demand for `successor_attempt_id` inside the
/// transaction that creates that successor attempt. Anything but
/// [`ClaimOutcome::Claimed`] means the caller must not create it.
pub(crate) async fn claim_rearm_conn(
    conn: &TrackedConnection,
    job_id: &str,
    successor_attempt_id: &str,
    now_ms: i64,
) -> DbResult<ClaimOutcome> {
    let claimed = conn
        .execute(
            "UPDATE check_compile_holds SET state='rearmed',updated_at_ms=?3
             WHERE job_id=?1 AND successor_attempt_id=?2 AND state='rearm_pending'",
            params![job_id, successor_attempt_id, now_ms],
        )
        .await?;
    if claimed > 0 {
        return Ok(ClaimOutcome::Claimed(claimed));
    }
    let mut rows = conn
        .query(
            "SELECT 1 FROM check_compile_holds
             WHERE job_id=?1 AND successor_attempt_id=?2 AND state='rearmed' LIMIT 1",
            params![job_id, successor_attempt_id],
        )
        .await?;
    Ok(if rows.next().await?.is_some() {
        ClaimOutcome::AlreadyClaimed
    } else {
        ClaimOutcome::NoDemand
    })
}

/// A fresh answer and retirement commit together, regardless of which check
/// consumer obtained the answer. The one recording that is not a fresh answer
/// is the verdict of the very execution a result-origin hold attributed
/// (`publication`): an explicit request coalesced onto that run gets its red,
/// and the review lane keeps its hold whichever subscriber reaches the store
/// first.
pub(crate) async fn retire_answered_conn(
    conn: &TrackedConnection,
    job: &str,
    head: &str,
    lane: &str,
    ran_at: i64,
    publication: Option<&str>,
) -> DbResult<()> {
    conn.execute(
        "UPDATE check_compile_holds
         SET state='retired',retire_reason='fresh verdict recorded',updated_at_ms=MAX(updated_at_ms,?4)
         WHERE job_id=?1 AND check_name=?3 AND held_at_ms<=?4
           AND (source_publication_id IS NULL OR source_publication_id IS NOT ?5)
           AND ((state='held' AND sealed_commit=?2)
             OR (state='rearm_pending' AND successor_commit=?2))",
        params![job, head, lane, ran_at, publication],
    )
    .await?;
    Ok(())
}

/// An ordinary wave can evaluate a newer head before reserved recovery can
/// claim the slot. Retire the work it superseded before releasing that slot,
/// without cancelling a demand targeting some other head or new evidence at
/// this same head.
pub(crate) async fn retire_superseded_conn(
    conn: &TrackedConnection,
    job: &str,
    attempt: &str,
) -> DbResult<()> {
    conn.execute(
        "UPDATE check_compile_holds
         SET state='retired',retire_reason='a review wave settled on the successor head',
             updated_at_ms=MAX(updated_at_ms,unixepoch()*1000)
         WHERE job_id=?1 AND EXISTS (
             SELECT 1 FROM turn_end_check_attempts a
             JOIN jobs j ON j.id=a.job_id AND j.turn_end_check_attempt_id=a.id
             WHERE a.id=?2 AND a.job_id=?1 AND a.sealed_commit<>check_compile_holds.sealed_commit
               AND (check_compile_holds.state='held' OR
                    (check_compile_holds.state='rearm_pending'
                     AND check_compile_holds.successor_commit=a.sealed_commit))
         )",
        params![job, attempt],
    )
    .await?;
    Ok(())
}

/// Retire unresolved records of these lanes: no successor is owed for them.
pub(crate) async fn retire(
    db: &LocalDb,
    keys: &[HoldKey],
    reason: &str,
    now_ms: i64,
) -> DbResult<u64> {
    let keys = keys.to_vec();
    let reason = reason.to_string();
    db.write(|conn| {
        let (keys, reason) = (keys.clone(), reason.clone());
        Box::pin(async move {
            let mut retired = 0;
            for key in &keys {
                retired += conn
                    .execute(
                        format!(
                            "UPDATE check_compile_holds
                             SET state='retired',retire_reason=?5,updated_at_ms=?6
                             WHERE {KEY_WHERE} AND state IN ('intent','held','rearm_pending')"
                        ),
                        params![
                            key.job_id.as_str(),
                            key.sealed_commit.as_str(),
                            key.attempt_id.as_str(),
                            key.check_name.as_str(),
                            reason.as_str(),
                            now_ms
                        ],
                    )
                    .await?;
            }
            Ok(retired)
        })
    })
    .await
}

/// Closing the review issue settles its unclaimed obligations, including
/// jobs whose last wave already released its slot.
pub(crate) async fn retire_issue(db: &LocalDb, issue_id: &str, now_ms: i64) -> DbResult<()> {
    db.execute(
        "UPDATE check_compile_holds
         SET state='retired',retire_reason='review issue resolved',updated_at_ms=?2
         WHERE job_id IN (SELECT id FROM jobs WHERE issue_id=?1)
           AND state IN ('intent','held','rearm_pending')",
        params![issue_id, now_ms],
    )
    .await?;
    Ok(())
}

/// Retire every unresolved record of a job, as when it ends.
pub(crate) async fn retire_job(
    db: &LocalDb,
    job_id: &str,
    reason: &str,
    now_ms: i64,
) -> DbResult<u64> {
    db.execute(
        "UPDATE check_compile_holds
         SET state='retired',retire_reason=?2,updated_at_ms=?3
         WHERE job_id=?1 AND state IN ('intent','held','rearm_pending')",
        params![job_id, reason, now_ms],
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn open(path: &std::path::Path) -> LocalDb {
        LocalDb::open_migrated_for_test(path.join("holds.db"))
            .await
            .unwrap()
    }

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let temp = tempfile::tempdir().unwrap();
        let db = open(temp.path()).await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
        )
        .await
        .unwrap();
        (temp, db)
    }

    fn key(check: &str) -> HoldKey {
        HoldKey {
            job_id: "j".into(),
            sealed_commit: "head".into(),
            attempt_id: "a1".into(),
            check_name: check.into(),
        }
    }

    fn evidence(incident: Option<&str>) -> HoldEvidence {
        HoldEvidence {
            project_id: "p".into(),
            input_hash: "input".into(),
            origin: HoldOrigin::Admission,
            merge_base: "base".into(),
            observed_commit: "1ee53567".into(),
            fingerprint_json: r#"{"crates":["cairn-core"],"signature":"E0308"}"#.into(),
            observation_id: "obs".into(),
            observation_uri: "cairn://p/proj/check-observations/335020".into(),
            incident_uri: incident.map(str::to_string),
        }
    }

    async fn hold(db: &LocalDb, checks: &[&str]) -> Vec<HoldKey> {
        let keys: Vec<_> = checks.iter().map(|check| key(check)).collect();
        let holds: Vec<_> = keys.iter().map(|k| (k.clone(), evidence(None))).collect();
        record_intent(db, &holds, 10).await.unwrap();
        assert_eq!(confirm_held(db, &keys, 11).await.unwrap(), keys);
        keys
    }

    /// The successor's creation and the claim of its demand, as one transaction.
    async fn claim_and_create(db: &LocalDb, successor: &str) -> ClaimOutcome {
        let successor = successor.to_string();
        db.write(|conn| {
            let successor = successor.clone();
            Box::pin(async move {
                let outcome = claim_rearm_conn(conn, "j", &successor, 31).await?;
                if matches!(outcome, ClaimOutcome::Claimed(_)) {
                    conn.execute(
                        "INSERT INTO turn_end_check_attempts
                         (id,job_id,state,sealed_commit,created_at,updated_at)
                         VALUES (?1,'j','requested','head2',31,31)",
                        params![successor.as_str()],
                    )
                    .await?;
                }
                Ok(outcome)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn intent_retries_refresh_until_confirmed_and_only_held_is_displayed() {
        let (_temp, db) = fixture().await;
        let lane = key("rust-tests");
        let states = record_intent(&db, &[(lane.clone(), evidence(None))], 10)
            .await
            .unwrap();
        assert_eq!(states, vec![HoldState::Intent]);
        let retried = record_intent(
            &db,
            &[(lane.clone(), evidence(Some("cairn://p/proj/9")))],
            12,
        )
        .await
        .unwrap();
        assert_eq!(retried, vec![HoldState::Intent]);
        assert!(held_for_head(&db, "j", "head").await.unwrap().is_empty());

        assert_eq!(
            confirm_held(&db, std::slice::from_ref(&lane), 13)
                .await
                .unwrap(),
            vec![lane.clone()]
        );
        assert_eq!(
            confirm_held(&db, std::slice::from_ref(&lane), 14)
                .await
                .unwrap(),
            vec![lane.clone()]
        );
        let shown = held_for_head(&db, "j", "head").await.unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].evidence, evidence(Some("cairn://p/proj/9")));
        assert_eq!(shown[0].held_at_ms, Some(13));
        assert_eq!(
            db.query_opt(
                "SELECT created_at_ms FROM check_compile_holds WHERE job_id='j'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            Some(10)
        );

        // A late retry cannot rewrite a confirmed hold, nor can a raw update.
        let late = record_intent(&db, &[(lane.clone(), evidence(None))], 15)
            .await
            .unwrap();
        assert_eq!(late, vec![HoldState::Held]);
        assert_eq!(
            held_for_head(&db, "j", "head").await.unwrap()[0]
                .evidence
                .incident_uri
                .as_deref(),
            Some("cairn://p/proj/9")
        );
        assert!(db
            .execute("UPDATE check_compile_holds SET observation_id='other'", ())
            .await
            .is_err());
        assert!(db
            .execute("UPDATE check_compile_holds SET reusable=1", ())
            .await
            .is_err());
        assert_eq!(
            db.query_one("SELECT reusable FROM check_compile_holds", (), |row| row
                .i64(0))
                .await
                .unwrap(),
            0
        );
        // A hold is not a verdict: no observation row stands for it.
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_result_observations",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn confirmation_is_all_or_nothing_and_abandon_drops_only_intents() {
        let (_temp, db) = fixture().await;
        let (a, b) = (key("rust-tests"), key("rust-lint"));
        record_intent(
            &db,
            &[(a.clone(), evidence(None)), (b.clone(), evidence(None))],
            10,
        )
        .await
        .unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_hold_confirm BEFORE UPDATE OF state ON check_compile_holds
             WHEN NEW.check_name='rust-lint'
             BEGIN SELECT RAISE(ABORT,'injected confirmation failure'); END;",
        )
        .await
        .unwrap();
        assert!(confirm_held(&db, &[a.clone(), b.clone()], 11)
            .await
            .is_err());
        assert!(held_for_head(&db, "j", "head").await.unwrap().is_empty());
        db.execute_batch("DROP TRIGGER reject_hold_confirm;")
            .await
            .unwrap();

        assert_eq!(
            confirm_held(&db, std::slice::from_ref(&a), 12)
                .await
                .unwrap(),
            vec![a.clone()]
        );
        // b placed after all: its intent goes, a's confirmed hold stays.
        assert_eq!(
            abandon_intent(&db, &[a.clone(), b.clone()]).await.unwrap(),
            1
        );
        assert_eq!(
            confirm_held(&db, std::slice::from_ref(&b), 13)
                .await
                .unwrap(),
            vec![]
        );
        let shown = held_for_head(&db, "j", "head").await.unwrap();
        assert_eq!(
            shown.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
            vec![a]
        );
    }

    #[tokio::test]
    async fn rearm_demand_survives_restart_and_claims_one_successor() {
        let (temp, db) = fixture().await;
        let lanes = hold(&db, &["rust-tests", "rust-lint"]).await;
        let first = request_rearm(&db, &lanes, "head2", "base2", "base advanced", 20)
            .await
            .unwrap();
        assert_eq!((first.newly_pending, first.coalesced), (2, false));
        let repeat = request_rearm(&db, &lanes, "head2", "base2", "base advanced", 21)
            .await
            .unwrap();
        assert_eq!((repeat.newly_pending, repeat.coalesced), (0, true));
        assert_eq!(repeat.successor, first.successor);
        // Pending demand is no longer displayed as held.
        assert!(held_for_head(&db, "j", "head").await.unwrap().is_empty());
        assert!(held(&db, Some("p")).await.unwrap().is_empty());

        drop(db);
        let db = open(temp.path()).await;
        let demands = pending_rearms(&db, None).await.unwrap();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].successor, first.successor);
        assert_eq!(demands[0].lanes.len(), 2);
        assert_eq!(pending_rearms(&db, Some("p")).await.unwrap(), demands);

        // The claim rides the successor's creation; a failure rolls both back.
        let successor = first.successor.attempt_id.clone();
        let failed = db
            .write(|conn| {
                let successor = successor.clone();
                Box::pin(async move {
                    claim_rearm_conn(conn, "j", &successor, 30).await?;
                    Err::<(), _>(DbError::Row("injected successor failure".into()))
                })
            })
            .await;
        assert!(failed.is_err());
        assert_eq!(pending_rearms(&db, None).await.unwrap().len(), 1);

        assert_eq!(
            claim_and_create(&db, &successor).await,
            ClaimOutcome::Claimed(2)
        );
        assert_eq!(
            claim_and_create(&db, &successor).await,
            ClaimOutcome::AlreadyClaimed
        );
        assert!(pending_rearms(&db, None).await.unwrap().is_empty());
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM turn_end_check_attempts WHERE job_id='j' AND sealed_commit='head2'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            1
        );
        // A claimed demand is not re-armed again.
        let after = request_rearm(&db, &lanes, "head2", "base2", "again", 40)
            .await
            .unwrap();
        assert_eq!((after.newly_pending, after.coalesced), (0, false));
        assert!(pending_rearms(&db, None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn newer_coordinates_retarget_the_one_pending_demand() {
        let (_temp, db) = fixture().await;
        let lanes = hold(&db, &["rust-tests", "rust-lint"]).await;
        let first = request_rearm(&db, &lanes[..1], "head2", "base2", "incident closed", 20)
            .await
            .unwrap();
        let second = request_rearm(&db, &lanes[1..], "head3", "base3", "base advanced", 21)
            .await
            .unwrap();
        assert_ne!(first.successor.attempt_id, second.successor.attempt_id);
        let demands = pending_rearms(&db, None).await.unwrap();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].successor, second.successor);
        assert_eq!(demands[0].reason, "base advanced");
        assert_eq!(demands[0].lanes, vec![lanes[1].clone(), lanes[0].clone()]);

        let stale = db
            .write(|conn| {
                let id = first.successor.attempt_id.clone();
                Box::pin(async move { claim_rearm_conn(conn, "j", &id, 30).await })
            })
            .await
            .unwrap();
        assert_eq!(stale, ClaimOutcome::NoDemand);
        let current = db
            .write(|conn| {
                let id = second.successor.attempt_id.clone();
                Box::pin(async move { claim_rearm_conn(conn, "j", &id, 31).await })
            })
            .await
            .unwrap();
        assert_eq!(current, ClaimOutcome::Claimed(2));
    }

    #[tokio::test]
    async fn retired_holds_owe_nothing_and_job_retirement_spares_claimed_records() {
        let (_temp, db) = fixture().await;
        let lanes = hold(&db, &["rust-tests", "rust-lint", "macos-compile"]).await;
        assert_eq!(retire(&db, &lanes[..1], "superseded", 20).await.unwrap(), 1);
        let rearm = request_rearm(&db, &lanes[..2], "head2", "base2", "repaired", 21)
            .await
            .unwrap();
        assert_eq!(rearm.newly_pending, 1);
        db.write(|conn| {
            let id = rearm.successor.attempt_id.clone();
            Box::pin(async move { claim_rearm_conn(conn, "j", &id, 22).await })
        })
        .await
        .unwrap();
        assert_eq!(retire_job(&db, "j", "job ended", 23).await.unwrap(), 1);
        let states = db
            .query_all(
                "SELECT check_name,state,retire_reason FROM check_compile_holds ORDER BY check_name",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            states,
            vec![
                (
                    "macos-compile".into(),
                    "retired".into(),
                    Some("job ended".into())
                ),
                ("rust-lint".into(), "rearmed".into(), None),
                (
                    "rust-tests".into(),
                    "retired".into(),
                    Some("superseded".into())
                ),
            ]
        );
        assert!(held(&db, None).await.unwrap().is_empty());
        assert!(pending_rearms(&db, None).await.unwrap().is_empty());
    }

    async fn answer(db: &LocalDb, lane: &str, publication: Option<&str>) {
        let (lane, publication) = (lane.to_string(), publication.map(str::to_string));
        db.write(|conn| {
            let (lane, publication) = (lane.clone(), publication.clone());
            Box::pin(async move {
                retire_answered_conn(conn, "j", "head", &lane, 20, publication.as_deref()).await
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_result_hold_outlives_its_own_runs_verdict_but_not_a_fresh_one() {
        let (_temp, db) = fixture().await;
        let attributed = HoldEvidence {
            origin: HoldOrigin::Result {
                publication: Some("shared-run".into()),
            },
            ..evidence(None)
        };
        for lane in ["rust-tests", "rust-lint"] {
            assert!(settle(&db, key(lane), attributed.clone(), 10)
                .await
                .unwrap());
        }
        assert!(settle(&db, key("macos-compile"), evidence(None), 10)
            .await
            .unwrap());

        // The attributed run's own verdict, recorded after the hold.
        answer(&db, "rust-tests", Some("shared-run")).await;
        // A hold taken before placement has no run of its own to exempt.
        answer(&db, "macos-compile", Some("shared-run")).await;
        // A different execution is a fresh answer.
        answer(&db, "rust-lint", Some("another-run")).await;
        let held = held_for_head(&db, "j", "head").await.unwrap();
        assert_eq!(
            held.iter()
                .map(|record| (record.key.check_name.as_str(), &record.evidence.origin))
                .collect::<Vec<_>>(),
            [("rust-tests", &attributed.origin)]
        );

        // An answer that names no publication is never the attributed run.
        answer(&db, "rust-tests", None).await;
        assert!(held_for_head(&db, "j", "head").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn status_and_reconciliation_reads_seek_their_indexes() {
        let (_temp, db) = fixture().await;
        for (sql, index) in [
            (
                format!("SELECT {COLUMNS} FROM check_compile_holds WHERE job_id='j' AND sealed_commit='h' AND state='held' ORDER BY attempt_id,check_name"),
                "sqlite_autoindex_check_compile_holds_1",
            ),
            (
                format!("SELECT {COLUMNS} FROM check_compile_holds INDEXED BY idx_check_compile_holds_project_state WHERE project_id='p' AND state='held' ORDER BY job_id,sealed_commit,attempt_id,check_name"),
                "idx_check_compile_holds_project_state",
            ),
            (
                format!("SELECT {COLUMNS} FROM check_compile_holds INDEXED BY idx_check_compile_holds_state WHERE state='rearm_pending' ORDER BY job_id,successor_attempt_id,sealed_commit,attempt_id,check_name"),
                "idx_check_compile_holds_state",
            ),
        ] {
            let plan = db
                .query_all(format!("EXPLAIN QUERY PLAN {sql}"), (), |row| row.text(3))
                .await
                .unwrap()
                .join("\n");
            assert!(plan.contains(index), "{sql}\n{plan}");
            assert!(!plan.contains("SCAN check_compile_holds"), "{sql}\n{plan}");
        }
    }
}
