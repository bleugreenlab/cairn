//! Wave-level replay journal. Lane execution and fold evidence live only in check_requests.
//!
//! The launch transport of the wave's plan (slot 0) and of each fold's rekey
//! (slot `1 + index`) is stored once by content in `check_transport_payloads`
//! and named here by digest (cairn-db `storage::check_transports`). The wave
//! holds those edges until it is delivered, and releases them in the
//! transaction that marks it so.
use super::*;
use cairn_db::storage::check_transports::{
    self, rekey_slot, Attached, OwnerKind, TransportPayload, TransportReadError,
};

// A reservation is installed before a recovered task is spawned. Its destructor
// releases custody on completion, cancellation or panic; elapsed time never does.
static DRIVERS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<(usize, String)>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

pub(super) struct DriverGuard((usize, String));

impl DriverGuard {
    pub(super) fn acquire(db: &Arc<LocalDb>, id: &str) -> Option<Self> {
        let key = (Arc::as_ptr(db) as usize, id.to_string());
        let acquired = DRIVERS.lock().unwrap().insert(key.clone());
        acquired.then(|| Self(key))
    }
}

impl Drop for DriverGuard {
    fn drop(&mut self) {
        DRIVERS.lock().unwrap().remove(&self.0);
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Snapshot {
    pub run: RunContext,
    pub cwd: String,
    pub logical: crate::runs::branch::BranchResolution,
    pub base: String,
    pub planned: PlannedWriteWave,
    pub misses: Vec<usize>,
    pub split: WriteWaveSplit,
    pub only_suite: Option<String>,
    pub opened_at_ms: i64,
    /// The commit was paced work's ([`crate::execution::pacing`]), as it
    /// stood when the wave opened: every lane waits at the deferred seat.
    /// Fixed for the wave's life, never re-read from the job's later state.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paced: bool,
}

pub(super) fn key(job: &str, tool: &str) -> String {
    format!("write:{job}:{tool}")
}

pub(super) async fn retry<T, F, Fut>(context: &str, mut operation: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    loop {
        match operation().await {
            Ok(value) => return value,
            Err(error) => {
                log::error!("write-wave retains {context}, retrying: {error}");
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

// The opaque wave id and phase filing keys survive project/job rekeying.
pub(super) async fn resolve_key(db: &Arc<LocalDb>, job: &str, tool: &str) -> String {
    retry("wave identity", || async {
        db.query_text(
            "SELECT id FROM write_check_waves WHERE job_id=?1 AND tool_use_id=?2",
            (job.to_string(), tool.to_string()),
        )
        .await
        .map_err(|e| e.to_string())
    })
    .await
    .unwrap_or_else(|| key(job, tool))
}

pub(super) async fn load(db: &Arc<LocalDb>, id: &str) -> Result<Option<Snapshot>, String> {
    let row = db
        .query_opt(
            "SELECT snapshot_json,run_id FROM write_check_waves WHERE id=?1",
            (id.to_string(),),
            |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?)),
        )
        .await
        .map_err(|e| e.to_string())?;
    let Some((json, run_id)) = row else {
        return Ok(None);
    };
    let mut snapshot: Snapshot = serde_json::from_str(&json).map_err(|e| e.to_string())?;
    // Scalar row references are rekeyed with the project. Serialized identity is
    // historical context, never routing authority after that move.
    snapshot.run = cairn_core_base::run_context::lookup_run_by_id(db, &run_id).await?;
    snapshot.logical.project_id = snapshot.run.project_id.clone();
    Ok(Some(snapshot))
}

/// A recovered wave's plan with the transport it was planned with: the bytes
/// its reference names, or a pre-reference snapshot's inline pairs.
pub(super) async fn launch_planned(
    db: &Arc<LocalDb>,
    snapshot: &Snapshot,
) -> Result<PlannedWriteWave, TransportReadError> {
    let mut planned = snapshot.planned.clone();
    if let Some(digest) = &planned.transport_ref {
        planned.transport = check_transports::load(db, &snapshot.run.project_id, digest).await?;
    }
    Ok(planned)
}

/// Store a new wave's snapshot, naming its transport by reference, with the
/// payload and the wave's slot-0 edge in the same transaction. A wave already
/// stored keeps what it was stored with.
pub(super) async fn save(db: &Arc<LocalDb>, id: &str, snapshot: &Snapshot) -> Result<(), String> {
    let payload = TransportPayload::encode(&snapshot.planned.transport);
    let mut stored = snapshot.clone();
    stored.planned.transport_ref = Some(payload.digest().to_string());
    let json = serde_json::to_string(&stored).map_err(|e| e.to_string())?;
    let values: Vec<cairn_db::turso::Value> = cairn_db::turso::params![
        id,
        snapshot.run.project_id.as_str(),
        snapshot.run.job_id.as_str(),
        requests::this_runner(),
        json,
        snapshot.opened_at_ms,
        snapshot.run.run_id.as_str(),
        id.strip_prefix(&format!("write:{}:", snapshot.run.job_id))
            .unwrap_or(id)
    ]
    .into_iter()
    .collect::<Result<_, _>>()
    .map_err(|e| e.to_string())?;
    let (id, project_id) = (id.to_string(), snapshot.run.project_id.clone());
    db.write(move |conn| {
        let (values, id, project_id, payload) =
            (values.clone(), id.clone(), project_id.clone(), payload.clone());
        Box::pin(async move {
            let inserted = conn
                .execute(
                    "INSERT INTO write_check_waves(id,project_id,job_id,driven_by,snapshot_json,created_at_ms,run_id,tool_use_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(id) DO NOTHING",
                    values,
                )
                .await?;
            if inserted > 0 {
                // An edge already under this id belongs to a wave a cascade
                // deleted without releasing it.
                check_transports::release(conn, &project_id, OwnerKind::Wave, &id).await?;
                hold(conn, &project_id, &id, 0, &payload).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

/// Attach `payload` to the wave's `slot`, refusing to replace what the slot
/// already holds.
async fn hold(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    id: &str,
    slot: i64,
    payload: &TransportPayload,
) -> cairn_db::storage::DbResult<()> {
    match check_transports::attach(
        conn,
        project_id,
        OwnerKind::Wave,
        id,
        slot,
        payload,
        now_ms(),
    )
    .await?
    {
        Attached::New | Attached::Held => Ok(()),
        Attached::Conflict { held } => Err(cairn_db::storage::DbError::Internal(format!(
            "write wave {id} slot {slot} already holds launch transport {held}"
        ))),
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

pub(super) async fn complete(
    db: &Arc<LocalDb>,
    id: &str,
    summary: Option<&str>,
) -> Result<(), String> {
    db.execute(
        "UPDATE write_check_waves SET summary=?2,completed=1 WHERE id=?1",
        cairn_db::turso::params![id, summary],
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) async fn delivered(db: &Arc<LocalDb>, id: &str) -> Result<(), String> {
    settle_delivery(
        db,
        id,
        "UPDATE write_check_waves SET delivered=1 WHERE id=?1 OR (superseded=1
            AND job_id=(SELECT job_id FROM write_check_waves WHERE id=?1)
            AND created_at_ms <= (SELECT created_at_ms FROM write_check_waves WHERE id=?1))",
    )
    .await
}

pub(super) async fn superseded(db: &Arc<LocalDb>, id: &str) -> Result<(), String> {
    settle_delivery(
        db,
        id,
        "UPDATE write_check_waves SET superseded=1,delivered=EXISTS(
        SELECT 1 FROM write_check_waves newer WHERE newer.job_id=write_check_waves.job_id
        AND newer.created_at_ms>write_check_waves.created_at_ms AND newer.delivered=1)
        WHERE id=?1",
    )
    .await
}

/// A delivered wave as it is kept: its launch transport and fold rekeys go,
/// in the transaction that releases its transport edges.
///
/// A delivered wave is never driven again. Boot recovery reads it only as
/// ordering evidence for an older pending wave of its job (its job, sealed
/// commit and verdicts), and its transport (the executor's base-content bundle
/// when the wave planned the executor-protocol suite, by reference or, on a
/// wave stored before cairn/8783, inline) is read only to launch lanes.
const DELIVERED_SNAPSHOT: &str = "snapshot_json=json_remove(snapshot_json,\
     '$.planned.transport','$.planned.transport_ref'),rekeys_json='{}'";

/// Whether a delivered wave still holds what [`DELIVERED_SNAPSHOT`] drops.
const DELIVERED_COMPACTABLE: &str = "delivered=1 \
     AND (json_type(snapshot_json,'$.planned.transport') IS NOT NULL \
       OR json_type(snapshot_json,'$.planned.transport_ref') IS NOT NULL \
       OR rekeys_json<>'{}')";

/// Compact the waves matching `filter` that [`DELIVERED_COMPACTABLE`] selects,
/// releasing their transport edges first, inside the caller's transaction.
async fn compact_delivered(
    conn: &cairn_db::storage::TrackedConnection,
    filter: &str,
    params: Vec<cairn_db::turso::Value>,
) -> cairn_db::storage::DbResult<u64> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT rowid FROM write_check_waves WHERE {filter} AND {DELIVERED_COMPACTABLE}"
            ),
            params.clone(),
        )
        .await?;
    let mut delivered = Vec::new();
    while let Some(row) = rows.next().await? {
        delivered.push(row.i64(0)?);
    }
    drop(rows);
    if delivered.is_empty() {
        return Ok(0);
    }
    check_transports::release_owner_rows(conn, "write_check_waves", &delivered).await?;
    Ok(conn.execute(
        &format!(
            "UPDATE write_check_waves SET {DELIVERED_SNAPSHOT} WHERE {filter} AND {DELIVERED_COMPACTABLE}"
        ),
        params,
    )
    .await?)
}

/// Apply `update` to wave `id`, and in the same transaction compact every
/// wave of its job that is now delivered and, once none of the job's waves is
/// pending, the job's settled write requests
/// ([`requests::retire_settled_requests`]).
async fn settle_delivery(db: &Arc<LocalDb>, id: &str, update: &'static str) -> Result<(), String> {
    let id = id.to_string();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(update, (id.clone(),)).await?;
            let mut rows = conn
                .query(
                    "SELECT job_id FROM write_check_waves WHERE id=?1",
                    (id.clone(),),
                )
                .await?;
            let job = match rows.next().await? {
                Some(row) => row.text(0)?,
                None => return Ok(()),
            };
            drop(rows);
            compact_delivered(conn, "job_id=?1", vec![job.clone().into()]).await?;
            requests::retire_settled_requests(conn, &job).await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

/// Waves delivered before their delivery compacted them, two per transaction:
/// a pre-compaction snapshot is about 1.8 MB.
pub(super) async fn compact_delivered_backlog(orch: &Orchestrator, db: &Arc<LocalDb>) {
    let mut rewritten = 0u64;
    let mut after = 0i64;
    loop {
        if orch.fleet.runner_stopping_since().is_some() {
            return;
        }
        let page = match db
            .query_all(
                "SELECT rowid FROM write_check_waves WHERE rowid > ?1 ORDER BY rowid LIMIT 64",
                (after,),
                |row| row.i64(0),
            )
            .await
        {
            Ok(page) => page,
            Err(error) => {
                log::warn!("delivered write-wave compaction stopped: {error}");
                return;
            }
        };
        let Some(last) = page.last().copied() else {
            break;
        };
        for rowids in page.chunks(2) {
            let list = rowids
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let filter = format!("rowid IN ({list})");
            match db
                .write(move |conn| {
                    let filter = filter.clone();
                    Box::pin(async move { compact_delivered(conn, &filter, Vec::new()).await })
                })
                .await
            {
                Ok(count) => rewritten += count,
                Err(error) => log::warn!("delivered write-wave compaction: {error}"),
            }
            tokio::task::yield_now().await;
        }
        after = last;
    }
    if rewritten > 0 {
        log::info!("compacted {rewritten} delivered write-check waves");
    }
}

/// A fold's successor plan, cached so a replay after a crash launches what
/// the wave planned then rather than re-deriving it.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Rekey {
    keyed: Vec<(CheckPlan, String)>,
    tree_hash: String,
    invalidated: Vec<usize>,
    /// The folded commit's transport in memory, never written: the stored
    /// entry names it by `transport_ref`, and a rekey stored before cairn/8783
    /// carries it inline.
    #[serde(default, skip_serializing)]
    transport: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transport_ref: Option<String>,
}

impl Rekey {
    pub(super) fn capture(fixed: &FixedWave) -> (Self, TransportPayload) {
        let transport: Vec<(String, String)> = fixed
            .process_env
            .iter()
            .filter(|(name, _)| {
                CHECK_CONTENT_TRANSPORTS
                    .iter()
                    .any(|(content, _)| name == content)
            })
            .cloned()
            .collect();
        let payload = TransportPayload::encode(&transport);
        let rekey = Self {
            keyed: fixed.keyed.clone(),
            tree_hash: fixed.tree_hash.clone(),
            invalidated: fixed.invalidated.clone(),
            transport_ref: Some(payload.digest().to_string()),
            transport,
        };
        (rekey, payload)
    }

    pub(super) fn restore(self, cell_env: &[(String, String)]) -> FixedWave {
        FixedWave {
            keyed: self.keyed,
            tree_hash: self.tree_hash,
            invalidated: self.invalidated,
            process_env: write_check_transport_env(cell_env, self.transport),
        }
    }
}

/// The rekey cached for fold `index`, with the transport it was planned with.
///
/// The outer error is one a retry may outlive (the database did not answer);
/// the inner one is a cached rekey whose stored transport is gone or altered,
/// which no retry brings back.
pub(super) async fn rekey(
    db: &Arc<LocalDb>,
    id: &str,
    index: usize,
) -> Result<Option<Result<Rekey, String>>, String> {
    let row = db
        .query_opt(
            "SELECT project_id,json_extract(rekeys_json,?2) FROM write_check_waves WHERE id=?1",
            cairn_db::turso::params![id, format!("$.\"{index}\"")],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|e| e.to_string())?;
    let Some((project_id, Some(json))) = row else {
        return Ok(None);
    };
    let mut rekey: Rekey = serde_json::from_str(&json).map_err(|e| e.to_string())?;
    if let Some(digest) = &rekey.transport_ref {
        match check_transports::load(db, &project_id, digest).await {
            Ok(transport) => rekey.transport = transport,
            Err(TransportReadError::Db { source, .. }) => return Err(source.to_string()),
            Err(error) => return Ok(Some(Err(error.to_string()))),
        }
    }
    Ok(Some(Ok(rekey)))
}

/// Cache fold `index`'s rekey with its transport's payload and the wave's
/// edge for it, in one transaction. A rekey already cached for the fold stays
/// as it was sealed.
pub(super) async fn save_rekey(
    db: &Arc<LocalDb>,
    id: &str,
    index: usize,
    fixed: &FixedWave,
) -> Result<(), String> {
    let (rekey, payload) = Rekey::capture(fixed);
    let json = serde_json::to_string(&rekey).map_err(|e| e.to_string())?;
    let (id, path) = (id.to_string(), format!("$.\"{index}\""));
    db.write(move |conn| {
        let (id, path, json, payload) = (id.clone(), path.clone(), json.clone(), payload.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT project_id,json_type(rekeys_json,?2) FROM write_check_waves WHERE id=?1",
                    (id.as_str(), path.as_str()),
                )
                .await?;
            let found = match rows.next().await? {
                Some(row) => Some((row.text(0)?, row.opt_text(1)?)),
                None => None,
            };
            drop(rows);
            let Some((project_id, None)) = found else {
                return Ok(());
            };
            hold(conn, &project_id, &id, rekey_slot(index), &payload).await?;
            conn.execute(
                "UPDATE write_check_waves SET rekeys_json=json_set(rekeys_json,?2,json(?3)) WHERE id=?1",
                (id.as_str(), path.as_str(), json.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(super) async fn convergence(db: &Arc<LocalDb>, id: &str) -> Result<Option<Vec<usize>>, String> {
    db.query_opt_text(
        "SELECT convergence_json FROM write_check_waves WHERE id=?1",
        (id.to_string(),),
    )
    .await
    .map_err(|e| e.to_string())?
    .map(|json| serde_json::from_str(&json).map_err(|e| e.to_string()))
    .transpose()
}

pub(super) async fn save_convergence(
    db: &Arc<LocalDb>,
    id: &str,
    lanes: &[usize],
) -> Result<(), String> {
    let json = serde_json::to_string(lanes).map_err(|e| e.to_string())?;
    db.execute(
        "UPDATE write_check_waves SET convergence_json=?2 WHERE id=?1 AND convergence_json IS NULL",
        cairn_db::turso::params![id, json],
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) async fn save_verdicts(
    db: &Arc<LocalDb>,
    id: &str,
    verdicts: &[(String, bool)],
) -> Result<(), String> {
    let json = serde_json::to_string(verdicts).map_err(|e| e.to_string())?;
    db.execute(
        "UPDATE write_check_waves SET verdicts_json=?2 WHERE id=?1",
        cairn_db::turso::params![id, json],
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) async fn rearm(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        let rows = match db.query_all(
            "SELECT w.id,w.tool_use_id,w.completed,w.summary,w.verdicts_json,w.superseded,w.delivered,w.created_at_ms
             FROM write_check_waves w WHERE w.driven_by=?1 AND EXISTS(
                 SELECT 1 FROM write_check_waves pending WHERE pending.job_id=w.job_id
                   AND pending.driven_by=?1 AND pending.delivered=0 AND pending.created_at_ms<=w.created_at_ms)
             ORDER BY w.created_at_ms,w.id",
            (requests::this_runner(),),
            |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?, row.get::<i64>(2)?, row.get::<Option<String>>(3)?, row.get::<Option<String>>(4)?, row.get::<i64>(5)?, row.get::<i64>(6)?, row.get::<i64>(7)?))
        ).await {
            Ok(rows) => rows,
            Err(error) => { log::error!("write-wave recovery scan failed: {error}"); continue; }
        };
        // Restore ordering before any recovered wave can finish and supersede another.
        let mut recovered = Vec::new();
        let mut evidence = Vec::new();
        for (id, tool, completed, summary, verdicts, superseded, delivered, order) in rows {
            let driver = if delivered != 0 {
                None
            } else {
                let Some(driver) = DriverGuard::acquire(&db, &id) else {
                    continue;
                };
                Some(driver)
            };
            match load(&db, &id).await {
                Ok(Some(snapshot)) => {
                    let ticket = Arc::new(orch.late_write_checks.open_recovered(
                        &snapshot.run.job_id,
                        &tool,
                        order,
                    ));
                    ticket.planned(&snapshot.planned.sealed_commit);
                    if let Some(verdicts) = verdicts {
                        match serde_json::from_str::<Vec<(String, bool)>>(&verdicts) {
                            Ok(verdicts) => {
                                ticket.recorded(verdicts.iter().map(|(name, passed)| {
                                    (
                                        name.as_str(),
                                        if *passed {
                                            crate::execution::late_write_checks::LaneVerdict::Passed
                                        } else {
                                            crate::execution::late_write_checks::LaneVerdict::Failed
                                        },
                                    )
                                }))
                            }
                            Err(error) => {
                                log::error!(
                                    "write-wave {id} verdict aggregation unreadable: {error}"
                                );
                                continue;
                            }
                        }
                    }
                    if delivered != 0 {
                        evidence.push(ticket);
                        continue;
                    }
                    recovered.push((
                        id,
                        snapshot,
                        ticket,
                        completed != 0,
                        summary,
                        driver.expect("pending waves reserve their coordinator"),
                        superseded != 0,
                    ));
                }
                Ok(None) => {}
                Err(error) => log::error!("write-wave {id} snapshot unreadable: {error}"),
            }
        }
        for ticket in &evidence {
            ticket.restore_finished();
        }
        let evidence = Arc::new(evidence);
        for (_, snapshot, ticket, completed, summary, _, superseded) in &recovered {
            if *completed && *superseded {
                if let Some(summary) = summary {
                    deliver_late_write_check_summary(
                        orch.clone(),
                        snapshot.run.run_id.clone(),
                        ticket.clone(),
                        summary.clone(),
                    )
                    .await;
                }
            }
        }
        for (id, snapshot, ticket, completed, summary, driver, superseded) in recovered {
            if completed && superseded {
                continue;
            }
            let orch = orch.clone();
            let db = db.clone();
            let evidence = evidence.clone();
            cairn_common::task::spawn(async move {
                let _ordering_evidence = evidence;
                let _driver = driver;
                let summary = if completed {
                    summary
                } else {
                    let guard = WriteChecksInFlightGuard::new(&orch, &snapshot.run.job_id);
                    let claims = orch.lane_claims.open_wave(&snapshot.run.job_id);
                    let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
                    let result = run_owned_write_wave(
                        &orch,
                        Some(&snapshot.run),
                        &snapshot.cwd,
                        Some(&snapshot.logical),
                        progress,
                        claims,
                        &ticket,
                        snapshot.only_suite.as_deref(),
                        None,
                    )
                    .await;
                    drop(guard);
                    if let Err(error) = complete(&db, &id, result.as_deref()).await {
                        log::error!("write-wave {id} completion checkpoint failed: {error}");
                        return;
                    }
                    result
                };
                if let Some(summary) = summary {
                    deliver_late_write_check_summary(orch, snapshot.run.run_id, ticket, summary)
                        .await;
                } else if let Err(error) = delivered(&db, &id).await {
                    log::error!("write-wave {id} empty completion checkpoint failed: {error}");
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stored delivered wave, whatever its launch transport was.
    const DELIVERED_WAVE_BYTES: i64 = 4 * 1024;

    async fn wave(db: &LocalDb, id: &str, created_at_ms: i64) {
        // The shape that matters: `planned.transport` carries the executor's
        // base-content bundle (1.8 MB a wave on the 11-27 database).
        db.execute(
            "INSERT INTO write_check_waves(id,project_id,job_id,run_id,tool_use_id,driven_by,
                snapshot_json,rekeys_json,completed,created_at_ms)
             VALUES(?1,'p','j','r',?1,'runner',
                json_object('planned',json_object('sealed_commit','c','transport',
                    json_array(json_array('CAIRN_CHECK_BASE_CONTENT_CONTENT',?2)))),
                json_object('0',json_object('transport',json_array(json_array('X',?2)))),1,?3)",
            cairn_db::turso::params![id, "b".repeat(2 << 20), created_at_ms],
        )
        .await
        .unwrap();
    }

    async fn bytes(db: &LocalDb, sql: &str, id: &str) -> i64 {
        db.query_one(sql, (id.to_string(),), |row| row.i64(0))
            .await
            .unwrap()
    }

    async fn wave_bytes(db: &LocalDb, id: &str) -> i64 {
        bytes(
            db,
            "SELECT length(snapshot_json)+length(rekeys_json) FROM write_check_waves WHERE id=?1",
            id,
        )
        .await
    }

    async fn request_bytes(db: &LocalDb) -> i64 {
        bytes(
            db,
            "SELECT length(context_json) FROM check_requests WHERE id=?1",
            "settled",
        )
        .await
    }

    const SMALL_WAVE_BYTES: i64 = 8 * 1024;

    async fn seed(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/unused',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('r','j','exited',1,1);",
        )
        .await
        .unwrap();
    }

    fn bundle(base: &str) -> Vec<(String, String)> {
        vec![
            (
                "CAIRN_CHECK_CHANGED_FILES_CONTENT".into(),
                "a.rs\nümläut.rs".into(),
            ),
            (
                "CAIRN_CHECK_BASE_CONTENT_CONTENT".into(),
                format!("{}{base}✓", "b".repeat(1 << 20)),
            ),
            (
                crate::execution::lint_baseline::LINT_BASELINE_CONTENT_ENV.into(),
                String::new(),
            ),
        ]
    }

    fn snapshot(transport: Vec<(String, String)>, opened_at_ms: i64) -> Snapshot {
        Snapshot {
            run: RunContext {
                run_id: "r".into(),
                job_id: "j".into(),
                exec_seq: None,
                issue_id: None,
                issue_number: None,
                thread_id: None,
                project_id: "p".into(),
                project_key: "proj".into(),
                job_name: None,
                agent_config_id: None,
            },
            cwd: "/unused".into(),
            logical: crate::runs::branch::BranchResolution {
                project_id: "p".into(),
                repository_path: "/unused".into(),
                object_repository_path: "/unused".into(),
                rev: "c".into(),
                commit_id: "c".into(),
                default_commit_id: "base".into(),
                default_branch: "main".into(),
            },
            base: "base".into(),
            planned: PlannedWriteWave {
                keyed: Vec::new(),
                tree_hash: "t".into(),
                sealed_commit: "c".into(),
                governing_revision: None,
                transport,
                transport_ref: None,
            },
            misses: Vec::new(),
            split: WriteWaveSplit::default(),
            only_suite: None,
            opened_at_ms,
            paced: false,
        }
    }

    fn fixed(transport: Vec<(String, String)>) -> FixedWave {
        FixedWave {
            keyed: Vec::new(),
            tree_hash: "folded".into(),
            invalidated: vec![1],
            process_env: write_check_transport_env(&[("SLOT".into(), "cell".into())], transport),
        }
    }

    async fn count(db: &LocalDb, table: &str) -> i64 {
        db.query_one(format!("SELECT count(*) FROM {table}"), (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
    }

    async fn stored(db: &LocalDb, id: &str) -> Snapshot {
        serde_json::from_str(
            &db.query_text(
                "SELECT snapshot_json FROM write_check_waves WHERE id=?1",
                (id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap()
    }

    /// A wave's plan and its rekeys name their transport by reference, so
    /// the row stays small; identical content is stored once, a sealed rekey
    /// is never replaced, and recovery reads back the exact pairs. A
    /// supersession that leaves the wave replayable keeps them; delivery
    /// releases what no other owner holds.
    #[tokio::test]
    async fn a_waves_transport_is_held_by_reference_until_it_is_delivered() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("wave-transport.db").await);
        seed(&db).await;
        save(&db, "older", &snapshot(bundle(""), 1)).await.unwrap();
        save(&db, "newer", &snapshot(bundle(""), 2)).await.unwrap();
        save(&db, "older", &snapshot(bundle("recomputed"), 1))
            .await
            .unwrap();
        assert_eq!(count(&db, "check_transport_payloads").await, 1);
        assert_eq!(count(&db, "check_transport_owners").await, 2);
        assert!(wave_bytes(&db, "older").await < SMALL_WAVE_BYTES);
        let older = stored(&db, "older").await;
        assert!(older.planned.transport.is_empty());
        assert_eq!(
            launch_planned(&db, &older).await.unwrap().transport,
            bundle(""),
            "a stored wave relaunches with what it was first saved with"
        );

        save_rekey(&db, "older", 0, &fixed(bundle("")))
            .await
            .unwrap();
        assert_eq!(count(&db, "check_transport_payloads").await, 1);
        save_rekey(&db, "older", 1, &fixed(bundle("folded")))
            .await
            .unwrap();
        save_rekey(&db, "older", 1, &fixed(bundle("refolded")))
            .await
            .unwrap();
        assert_eq!(count(&db, "check_transport_payloads").await, 2);
        assert_eq!(count(&db, "check_transport_owners").await, 4);
        assert!(wave_bytes(&db, "older").await < SMALL_WAVE_BYTES);
        for (index, base) in [(0, ""), (1, "folded")] {
            let replayed = rekey(&db, "older", index).await.unwrap().unwrap().unwrap();
            assert_eq!(
                replayed
                    .restore(&[("SLOT".into(), "cell".into())])
                    .process_env,
                fixed(bundle(base)).process_env
            );
        }

        // Another owner of the first bundle, still open.
        db.write(|conn| {
            Box::pin(async move {
                check_transports::attach(
                    conn,
                    "p",
                    OwnerKind::Request,
                    "open-request",
                    0,
                    &TransportPayload::encode(&bundle("")),
                    1,
                )
                .await
            })
        })
        .await
        .unwrap();

        superseded(&db, "older").await.unwrap();
        assert_eq!(
            count(&db, "check_transport_payloads").await,
            2,
            "a superseded wave no newer delivery covers may still replay"
        );
        delivered(&db, "newer").await.unwrap();
        assert_eq!(count(&db, "check_transport_owners").await, 1);
        assert_eq!(
            count(&db, "check_transport_payloads").await,
            1,
            "the folded payload went with its wave; the open request keeps its own"
        );
        assert!(stored(&db, "older").await.planned.transport_ref.is_none());
    }

    #[tokio::test]
    async fn a_cached_rekey_whose_payload_is_gone_fails_closed() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("wave-rekey-missing.db").await);
        seed(&db).await;
        save(&db, "w", &snapshot(bundle(""), 1)).await.unwrap();
        save_rekey(&db, "w", 0, &fixed(bundle("folded")))
            .await
            .unwrap();
        db.execute_script(
            "DELETE FROM check_transport_owners; DELETE FROM check_transport_pins;
             DELETE FROM check_transport_payloads;",
        )
        .await
        .unwrap();
        assert!(matches!(rekey(&db, "w", 0).await, Ok(Some(Err(_)))));
        assert!(launch_planned(&db, &stored(&db, "w").await).await.is_err());
    }

    /// Delivering a wave compacts it in the same transaction; its job's
    /// settled write requests are retired once no wave of the job is pending,
    /// and not before.
    #[tokio::test]
    async fn a_delivered_wave_stores_kilobytes_and_retires_its_jobs_settled_requests() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("delivered-waves.db").await);
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/unused',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('r','j','exited',1,1);",
        )
        .await
        .unwrap();
        wave(&db, "older", 1).await;
        wave(&db, "newer", 2).await;
        db.execute(
            "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,
                priority,state,context_json,accepted_at_ms,state_since_ms,updated_ms)
             VALUES('settled','p','fix','j','write','w','write_check','recorded',
                json_object('write_lane',json_object('phase','fixer','transport',json_array()),
                    'returned',json_object('results',json_object('0',json_object('Ok',?1)),
                        'identity',json_array('physical','attempt'),'delta',NULL),
                    'recorded',json('true'),'terminal',json_object('outputTail',?1)),1,1,1)",
            ("o".repeat(40 << 10),),
        )
        .await
        .unwrap();
        let settled = request_bytes(&db).await;

        delivered(&db, "newer").await.unwrap();

        let newer = wave_bytes(&db, "newer").await;
        assert!(newer < DELIVERED_WAVE_BYTES, "{newer} bytes");
        assert!(
            wave_bytes(&db, "older").await > 2 << 20,
            "a pending wave keeps what its relaunch needs"
        );
        assert_eq!(
            request_bytes(&db).await,
            settled,
            "the pending wave may still replay the job's settled requests"
        );
        // Boot recovery reads a delivered wave's sealed commit as ordering
        // evidence; the rest of its snapshot is untouched.
        assert_eq!(
            db.query_text(
                "SELECT json_extract(snapshot_json,'$.planned.sealed_commit')||'/'||
                    coalesce(json_type(snapshot_json,'$.planned.transport'),'absent')||'/'||rekeys_json
                 FROM write_check_waves WHERE id='newer'",
                (),
            )
            .await
            .unwrap()
            .unwrap(),
            "c/absent/{}"
        );

        delivered(&db, "older").await.unwrap();

        assert!(wave_bytes(&db, "older").await < DELIVERED_WAVE_BYTES);
        let retired = request_bytes(&db).await;
        assert!(retired < 1024, "{retired} of {settled} bytes");
        let kept: serde_json::Value = serde_json::from_str(
            &db.query_text(
                "SELECT context_json FROM check_requests WHERE id='settled'",
                (),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(kept["returned"]["identity"][0], "physical");
        assert_eq!(kept["recorded"], true);
    }
}
