//! Placement's model records in the orch's database: the requests
//! (`inference_requests`), the pins (`model_pins`) and each pool's
//! preferences (`model_pool_preferences`). The residents themselves are not
//! stored: they are rebuilt from the act side's phases, which are.

use std::collections::BTreeMap;

use cairn_db::turso::params;
use cairn_inference::DeploymentId;

use super::requests::{Request, RequestId, RequestState};
use super::rules::{Pin, Preference};
use super::settings::Ms;
use crate::fleet::pools::PoolKey;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// How long an answered request is kept as demand history and on the page.
pub const ANSWERED_KEPT_MS: Ms = 7 * 24 * 3_600_000;

fn stored_state(state: &str, at: Option<Ms>, reason: Option<String>) -> RequestState {
    let at = at.unwrap_or(0);
    match state {
        "ready" => RequestState::Ready { at },
        "failed" => RequestState::Failed {
            at,
            reason: reason.unwrap_or_default(),
        },
        "cancelled" => RequestState::Cancelled { at },
        _ => RequestState::Waiting,
    }
}

fn state_columns(state: &RequestState) -> (&'static str, Option<Ms>, Option<String>) {
    match state {
        RequestState::Waiting => ("waiting", None, None),
        RequestState::Ready { at } => ("ready", Some(*at), None),
        RequestState::Failed { at, reason } => ("failed", Some(*at), Some(reason.clone())),
        RequestState::Cancelled { at } => ("cancelled", Some(*at), None),
    }
}

// Every answered request is kept a week as demand history, and every model
// call makes one, so the table holds tens of thousands of rows. Each read below
// seeks an index rather than walking them (the `store` tests pin each plan).
// The pinned engine walks the whole table in rowid order for an `ORDER BY id`
// it cannot pair with a selective index (`WHERE state = 'waiting' ORDER BY id`
// scans), so the readers that want id order sort the few rows they get.

const REQUEST_BY_ID: &str =
    "SELECT id, pool, deployment, model, requester, created_at, state, state_at, reason
       FROM inference_requests WHERE id = ?1";
const WAITING: &str =
    "SELECT id, pool, deployment, model, requester, created_at, state, state_at, reason
       FROM inference_requests WHERE state = 'waiting'";
const RECENT_ANSWERED: &str =
    "SELECT id, pool, deployment, model, requester, created_at, state, state_at, reason
       FROM inference_requests WHERE state != 'waiting' ORDER BY id DESC LIMIT ?1";
// `+state` keeps the engine on the requester index: the state index matches
// nearly every row, and the engine picks it otherwise.
const NEWEST_OF: &str =
    "SELECT id, pool, deployment, model, requester, created_at, state, state_at, reason
       FROM inference_requests WHERE requester = ?1 ORDER BY id DESC LIMIT 1";
const NEWEST_LIVE_OF: &str =
    "SELECT id, pool, deployment, model, requester, created_at, state, state_at, reason
       FROM inference_requests WHERE requester = ?1 AND +state IN ('waiting', 'ready')
      ORDER BY id DESC LIMIT 1";
const LAST_ASKED_BY: &str = "SELECT MAX(created_at) FROM inference_requests
  WHERE requester = ?1 AND +deployment = ?2";
const OTHERS_ASKED_SINCE: &str = "SELECT 1 FROM inference_requests
  WHERE deployment = ?1 AND created_at >= ?2 AND requester != ?3 LIMIT 1";
const NEXT_DEPLOYMENT: &str = "SELECT deployment FROM inference_requests
  WHERE deployment > ?1 ORDER BY deployment LIMIT 1";
const LAST_READY: &str = "SELECT state_at FROM inference_requests
  WHERE deployment = ?1 AND state = 'ready' ORDER BY state_at DESC LIMIT 1";

fn request_from(row: &cairn_db::turso::Row) -> DbResult<Request> {
    Ok(Request {
        id: row.i64(0)?,
        pool: PoolKey(row.text(1)?),
        deployment: DeploymentId::from(row.text(2)?),
        model: row.text(3)?,
        requester: row.text(4)?,
        at: row.i64(5)?,
        state: stored_state(&row.text(6)?, row.opt_i64(7)?, row.opt_text(8)?),
    })
}

fn read_error(error: impl std::fmt::Display) -> String {
    format!("read inference_requests: {error}")
}

/// Request `id`, in whatever state it is.
pub async fn load_request(db: &LocalDb, id: RequestId) -> Result<Option<Request>, String> {
    db.query_opt(REQUEST_BY_ID, params![id], request_from)
        .await
        .map_err(read_error)
}

/// Every waiting request, oldest first.
pub async fn load_waiting(db: &LocalDb) -> Result<Vec<Request>, String> {
    let mut waiting = db
        .query_all(WAITING, (), request_from)
        .await
        .map_err(read_error)?;
    waiting.sort_by_key(|request| request.id);
    Ok(waiting)
}

/// The newest answered requests (ready, failed or cancelled), at most
/// `limit`, oldest first.
pub async fn recent_answered(db: &LocalDb, limit: usize) -> Result<Vec<Request>, String> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut answered = db
        .query_all(RECENT_ANSWERED, params![limit], request_from)
        .await
        .map_err(read_error)?;
    answered.reverse();
    Ok(answered)
}

/// The newest request `requester` made; with `live`, the newest still waiting
/// or answered ready.
pub async fn newest_request_of(
    db: &LocalDb,
    requester: &str,
    live: bool,
) -> Result<Option<Request>, String> {
    let sql = if live { NEWEST_LIVE_OF } else { NEWEST_OF };
    db.query_opt(sql, params![requester.to_string()], request_from)
        .await
        .map_err(read_error)
}

/// When `requester` last asked for `deployment`, in any state.
pub async fn last_asked_by(
    db: &LocalDb,
    requester: &str,
    deployment: &DeploymentId,
) -> Result<Option<Ms>, String> {
    db.query_opt(
        LAST_ASKED_BY,
        params![requester.to_string(), deployment.to_string()],
        |row| row.opt_i64(0),
    )
    .await
    .map(Option::flatten)
    .map_err(read_error)
}

/// Whether anyone but `requester` asked for `deployment` at or after `since`.
pub async fn others_asked_since(
    db: &LocalDb,
    deployment: &DeploymentId,
    requester: &str,
    since: Ms,
) -> Result<bool, String> {
    db.query_opt(
        OTHERS_ASKED_SINCE,
        params![deployment.to_string(), since, requester.to_string()],
        |row| row.i64(0),
    )
    .await
    .map(|found| found.is_some())
    .map_err(read_error)
}

/// When each deployment last answered a request ready: the clock its idle
/// window runs from, and its last use as the served API lists it. Only an
/// answered request counts; a waiting one holds its resident instead. A
/// deployment nothing asked for within [`ANSWERED_KEPT_MS`] has no entry.
///
/// Two index seeks per deployment ever asked for, stepping from one
/// deployment to the next, rather than an aggregate over every answered row.
pub async fn last_answered(db: &LocalDb) -> Result<BTreeMap<DeploymentId, Ms>, String> {
    let mut last = BTreeMap::new();
    let mut after = String::new();
    while let Some(deployment) = db
        .query_opt_text(NEXT_DEPLOYMENT, params![after.clone()])
        .await
        .map_err(read_error)?
    {
        let at = db
            .query_opt(LAST_READY, params![deployment.clone()], |row| {
                row.opt_i64(0)
            })
            .await
            .map_err(read_error)?
            .flatten();
        if let Some(at) = at {
            last.insert(DeploymentId::from(deployment.as_str()), at);
        }
        after = deployment;
    }
    Ok(last)
}

/// Every stored request, in id order. Unbounded: a test's view of the table.
#[cfg(any(test, feature = "test-utils"))]
pub async fn load_every_request(db: &LocalDb) -> Result<Vec<Request>, String> {
    db.query_all(
        "SELECT id, pool, deployment, model, requester, created_at, state, state_at, reason
           FROM inference_requests ORDER BY id",
        (),
        request_from,
    )
    .await
    .map_err(read_error)
}

pub async fn insert_request(
    db: &LocalDb,
    pool: &PoolKey,
    deployment: &DeploymentId,
    model: &str,
    requester: &str,
    at: Ms,
) -> Result<RequestId, String> {
    let row = (
        pool.to_string(),
        deployment.to_string(),
        model.to_string(),
        requester.to_string(),
    );
    db.write(move |conn| {
        let (pool, deployment, model, requester) = row.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "INSERT INTO inference_requests (pool, deployment, model, requester, created_at, state)
                     VALUES (?1, ?2, ?3, ?4, ?5, 'waiting') RETURNING id",
                    params![pool, deployment, model, requester, at],
                )
                .await?;
            let row = rows.next().await?.ok_or_else(|| {
                cairn_core_base::storage::DbError::Row("INSERT ... RETURNING id returned no row".into())
            })?;
            row.i64(0)
        })
    })
    .await
    .map_err(|error| format!("write inference_requests: {error}"))
}

/// Record that `settled` requests stopped waiting. A request already answered
/// (cancelled meanwhile) keeps its answer.
pub async fn settle(db: &LocalDb, settled: &[(RequestId, RequestState)]) -> Result<(), String> {
    for (id, state) in settled {
        let (state, at, reason) = state_columns(state);
        db.execute(
            "UPDATE inference_requests SET state = ?2, state_at = ?3, reason = ?4
              WHERE id = ?1 AND state = 'waiting'",
            params![*id, state, at, reason],
        )
        .await
        .map_err(|error| format!("write inference_requests: {error}"))?;
    }
    Ok(())
}

/// Cancel a waiting request.
pub async fn cancel_request(
    db: &LocalDb,
    id: RequestId,
    by: &str,
    now: Ms,
) -> Result<String, String> {
    let changed = db
        .execute(
            "UPDATE inference_requests SET state = 'cancelled', state_at = ?2, reason = ?3
              WHERE id = ?1 AND state = 'waiting'",
            params![id, now, format!("cancelled by {by}")],
        )
        .await
        .map_err(|error| format!("write inference_requests: {error}"))?;
    if changed == 0 {
        let state = db
            .query_opt_text(
                "SELECT state FROM inference_requests WHERE id = ?1",
                params![id],
            )
            .await
            .map_err(|error| format!("read inference_requests: {error}"))?;
        return Err(match state {
            Some(state) => format!("request #{id} is {state}, not waiting"),
            None => format!("there is no request #{id}"),
        });
    }
    Ok(format!("Cancelled request #{id}"))
}

pub async fn prune_answered(db: &LocalDb, now: Ms) -> Result<(), String> {
    db.execute(
        "DELETE FROM inference_requests WHERE state != 'waiting' AND state_at < ?1",
        params![now - ANSWERED_KEPT_MS],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("prune inference_requests: {error}"))
}

/// A pin as stored: the model's real name beside the lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPin {
    pub model: String,
    pub pin: Pin,
}

pub async fn load_pins(db: &LocalDb) -> Result<BTreeMap<DeploymentId, StoredPin>, String> {
    let rows = db
        .query_all(
            "SELECT deployment_id, model, holder, at FROM model_pins ORDER BY deployment_id",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)),
        )
        .await
        .map_err(|error| format!("read model_pins: {error}"))?;
    Ok(rows
        .into_iter()
        .map(|(id, model, holder, at)| {
            (
                DeploymentId::from(id),
                StoredPin {
                    model,
                    pin: Pin { holder, at },
                },
            )
        })
        .collect())
}

pub async fn save_pin(
    db: &LocalDb,
    deployment: &DeploymentId,
    pinned: &StoredPin,
) -> Result<(), String> {
    db.execute(
        "INSERT INTO model_pins (deployment_id, model, holder, at) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(deployment_id) DO UPDATE SET model = excluded.model,
           holder = excluded.holder, at = excluded.at",
        params![
            deployment.as_str(),
            pinned.model.as_str(),
            pinned.pin.holder.as_str(),
            pinned.pin.at
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write model_pins: {error}"))
}

pub async fn delete_pin(db: &LocalDb, deployment: &DeploymentId) -> Result<(), String> {
    db.execute(
        "DELETE FROM model_pins WHERE deployment_id = ?1",
        params![deployment.as_str()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write model_pins: {error}"))
}

pub async fn load_preferences(db: &LocalDb) -> Result<BTreeMap<PoolKey, Preference>, String> {
    let rows = db
        .query_all(
            "SELECT pool_key, warm_model, idle_override_secs FROM model_pool_preferences
              ORDER BY pool_key",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .map_err(|error| format!("read model_pool_preferences: {error}"))?;
    Ok(rows
        .into_iter()
        .map(|(pool, warm_model, idle)| {
            (
                PoolKey(pool),
                Preference {
                    warm_model,
                    idle_override_secs: idle.and_then(|secs| u64::try_from(secs).ok()),
                },
            )
        })
        .collect())
}

pub async fn save_preference(
    db: &LocalDb,
    pool: &PoolKey,
    preference: &Preference,
    at: Ms,
) -> Result<(), String> {
    if preference == &Preference::default() {
        return db
            .execute(
                "DELETE FROM model_pool_preferences WHERE pool_key = ?1",
                params![pool.as_str()],
            )
            .await
            .map(|_| ())
            .map_err(|error| format!("write model_pool_preferences: {error}"));
    }
    let idle = preference
        .idle_override_secs
        .map(|secs| i64::try_from(secs).unwrap_or(i64::MAX));
    db.execute(
        "INSERT INTO model_pool_preferences (pool_key, warm_model, idle_override_secs, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(pool_key) DO UPDATE SET warm_model = excluded.warm_model,
           idle_override_secs = excluded.idle_override_secs, updated_at = excluded.updated_at",
        params![pool.as_str(), preference.warm_model.clone(), idle, at],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write model_pool_preferences: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::{migrated_test_db, plan_has_sort, query_plan};

    const DECIDE: &str = "d-decide";

    /// `count` requests answered ready, one model call each, in one statement:
    /// the shape a week of decisions leaves behind.
    async fn seed_ready(db: &LocalDb, count: i64) {
        let rows: Vec<String> = (0..count)
            .map(|i| {
                let deployment = if i % 7 == 0 {
                    format!("d-{}", i % 3)
                } else {
                    DECIDE.to_string()
                };
                let (state, reason) = if i % 500 == 3 {
                    ("failed", "'it did not load'")
                } else {
                    ("ready", "NULL")
                };
                format!(
                    "('box', '{deployment}', 'm', 'a decision', {at}, '{state}', {answered}, {reason})",
                    at = i * 10,
                    answered = i * 10 + 5,
                )
            })
            .collect();
        db.execute(
            format!(
                "INSERT INTO inference_requests
                   (pool, deployment, model, requester, created_at, state, state_at, reason)
                 VALUES {}",
                rows.join(", ")
            ),
            (),
        )
        .await
        .unwrap();
    }

    async fn ask(db: &LocalDb, deployment: &str, requester: &str, at: Ms) -> RequestId {
        insert_request(db, &"box".into(), &deployment.into(), "m", requester, at)
            .await
            .unwrap()
    }

    /// Every read seeks an index or the primary key; none walks the table.
    /// The newest answered requests walk the rowid backwards and stop at the
    /// limit.
    #[tokio::test]
    async fn every_read_seeks_an_index() {
        let db = migrated_test_db("models-requests-plans").await;
        let text = |value: &str| cairn_db::turso::Value::from(value.to_string());
        for (sql, binds, step) in [
            (
                REQUEST_BY_ID,
                vec![1i64.into()],
                "SEARCH inference_requests USING INTEGER PRIMARY KEY",
            ),
            (
                WAITING,
                vec![],
                "SEARCH inference_requests USING INDEX idx_inference_requests_state",
            ),
            (
                NEWEST_OF,
                vec![text("run:1")],
                "USING INDEX idx_inference_requests_requester",
            ),
            (
                NEWEST_LIVE_OF,
                vec![text("run:1")],
                "USING INDEX idx_inference_requests_requester",
            ),
            (
                LAST_ASKED_BY,
                vec![text("trial:g"), text(DECIDE)],
                "USING INDEX idx_inference_requests_requester",
            ),
            (
                OTHERS_ASKED_SINCE,
                vec![text(DECIDE), 0i64.into(), text("trial:g")],
                "USING INDEX idx_inference_requests_asked",
            ),
            (NEXT_DEPLOYMENT, vec![text("")], "(deployment>?)"),
            (
                LAST_READY,
                vec![text(DECIDE)],
                "USING COVERING INDEX idx_inference_requests_answered (deployment=? AND state=?)",
            ),
        ] {
            let plan = query_plan(&db, sql, binds).await;
            assert!(plan.contains(step), "{sql}\n{plan}");
            assert!(!plan.contains("SCAN"), "{sql}\n{plan}");
            assert!(!plan_has_sort(&plan), "{sql}\n{plan}");
        }
        let recent = query_plan(&db, RECENT_ANSWERED, vec![10i64.into()]).await;
        assert_eq!(recent, "SCAN inference_requests", "{recent}");
    }

    /// Over thousands of answered requests and a few waiting ones, each read
    /// returns what a filter over the whole table would.
    #[tokio::test]
    async fn the_reads_answer_what_the_whole_table_says() {
        let db = migrated_test_db("models-requests-reads").await;
        seed_ready(&db, 3_000).await;
        let first = ask(&db, DECIDE, "run:1", 40_000).await;
        let second = ask(&db, "d-1", "trial:g", 40_001).await;
        let third = ask(&db, DECIDE, "run:1", 40_002).await;
        settle(&db, &[(third, RequestState::Ready { at: 40_010 })])
            .await
            .unwrap();
        let every = load_every_request(&db).await.unwrap();
        assert_eq!(every.len(), 3_003);

        let waiting: Vec<RequestId> = load_waiting(&db)
            .await
            .unwrap()
            .iter()
            .map(|r| r.id)
            .collect();
        assert_eq!(waiting, [first, second]);
        assert_eq!(
            load_request(&db, second).await.unwrap().as_ref(),
            every.iter().find(|r| r.id == second)
        );
        assert_eq!(load_request(&db, i64::MAX).await.unwrap(), None);

        let mut expected: BTreeMap<DeploymentId, Ms> = BTreeMap::new();
        for request in &every {
            if let RequestState::Ready { at } = request.state {
                let last = expected.entry(request.deployment.clone()).or_default();
                *last = (*last).max(at);
            }
        }
        assert_eq!(last_answered(&db).await.unwrap(), expected);
        assert_eq!(expected[&DeploymentId::from(DECIDE)], 40_010);

        let recent = recent_answered(&db, 5).await.unwrap();
        let newest: Vec<&Request> = every
            .iter()
            .filter(|r| r.state != RequestState::Waiting)
            .rev()
            .take(5)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        assert_eq!(recent.iter().collect::<Vec<_>>(), newest);

        assert_eq!(
            newest_request_of(&db, "run:1", false)
                .await
                .unwrap()
                .map(|r| r.id),
            Some(third)
        );
        cancel_request(&db, first, "operator", 40_020)
            .await
            .unwrap();
        db.execute(
            "UPDATE inference_requests SET state = 'failed', state_at = 1 WHERE id = ?1",
            params![third],
        )
        .await
        .unwrap();
        assert_eq!(
            newest_request_of(&db, "run:1", true).await.unwrap(),
            None,
            "a cancelled and a failed request are not live"
        );

        assert_eq!(
            last_asked_by(&db, "trial:g", &"d-1".into()).await.unwrap(),
            Some(40_001)
        );
        assert_eq!(
            last_asked_by(&db, "trial:g", &DECIDE.into()).await.unwrap(),
            None
        );
        assert!(others_asked_since(&db, &"d-1".into(), "trial:g", 0)
            .await
            .unwrap());
        assert!(
            !others_asked_since(&db, &"d-1".into(), "trial:g", 40_000)
                .await
                .unwrap(),
            "only the trial's own request is that recent"
        );
    }
}
