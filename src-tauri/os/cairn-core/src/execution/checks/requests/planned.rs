use super::super::{
    CheckConsumer, CheckExecMode, CheckGroupResults, CheckProducer, CheckRunCommit,
    PlannedCheckBatchItem, PlannedCheckBatchOutcome, PlannedCheckRequest,
};
use super::*;
use cairn_common::executor_protocol::{CellOwnerRef, MutationPolicy};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_db::storage::check_transports::{self, TransportPayload, TransportReadError};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WriteLanePhase {
    Fixer,
    Convergence,
    Verifier,
}

impl WriteLanePhase {
    fn mutation_policy(self) -> MutationPolicy {
        match self {
            Self::Fixer | Self::Convergence => MutationPolicy::AllowDelta,
            Self::Verifier => MutationPolicy::PureVerdict,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Snapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
    project_id: String,
    project_key: String,
    repository: String,
    store_dir: PathBuf,
    sealed_commit: String,
    requesting_job_id: String,
    owner: CellOwnerRef,
    priority: CellPriority,
    item: PlannedCheckBatchItem,
    #[serde(skip)]
    run_context: Option<cairn_core_base::run_context::RunContext>,
    #[serde(default, skip_serializing)]
    transport: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transport_ref: Option<String>,
    phase: WriteLanePhase,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    deferred: bool,
}

impl Snapshot {
    fn seat(&self) -> cairn_fleet::seat::CheckSeat {
        if self.deferred {
            cairn_fleet::seat::CheckSeat::Deferred
        } else {
            cairn_fleet::seat::CheckSeat::Ordinary
        }
    }

    fn rebind(&mut self, row: &CheckRequestRow) {
        self.project_id = row.project_id.clone();
        self.owner.project_id = row.project_id.clone();
        if let Some(job) = &row.subject_job_id {
            self.requesting_job_id = job.clone();
            self.owner.job_id = Some(job.clone());
            if let Some(recording) = &mut self.item.recording_plan {
                recording.job_id = job.clone();
            }
        }
    }
    fn capture(
        request: &PlannedCheckRequest,
        phase: WriteLanePhase,
    ) -> Result<(Self, TransportPayload), String> {
        let deferred = match request.seat {
            cairn_fleet::seat::CheckSeat::Ordinary => false,
            cairn_fleet::seat::CheckSeat::Deferred => true,
            cairn_fleet::seat::CheckSeat::Cadence { .. } => {
                return Err("a write lane never answers a cadence".into());
            }
        };
        if request.on_complete.is_some() || request.publication.is_some() {
            return Err(
                "a write cadence lane must not carry another execution or publication owner".into(),
            );
        }
        let recording = request
            .item
            .recording_plan
            .as_ref()
            .ok_or("a cadence request requires an immutable recording plan")?;
        if recording.evaluated_commit != request.sealed_commit
            || recording.input_hash != request.item.input_hash
            || recording.plan.name != request.item.name
        {
            return Err("cadence request and recording coordinates disagree".into());
        }
        let transport: Vec<(String, String)> = request
            .item
            .env
            .iter()
            .filter(|(name, _)| {
                cairn_fleet::check_declaration::CHECK_CONTENT_TRANSPORTS
                    .iter()
                    .any(|(content, _)| name == content)
            })
            .cloned()
            .collect();
        let payload = TransportPayload::encode(&transport);
        let snapshot = Self {
            project_caches: None,
            project_id: request.project_id.clone(),
            project_key: request
                .owner
                .project_key
                .clone()
                .ok_or("write request has no project key")?,
            repository: request.repository.clone(),
            store_dir: request.store_dir.clone(),
            sealed_commit: request.sealed_commit.clone(),
            requesting_job_id: request.requesting_job_id.clone(),
            owner: request.owner.clone(),
            priority: request.priority,
            item: request.item.clone(),
            run_context: request.run_context.clone(),
            phase,
            transport_ref: Some(payload.digest().to_string()),
            transport,
            deferred,
        };
        Ok((snapshot, payload))
    }

    fn holds_transport(&self) -> bool {
        self.transport_ref.is_some() || !self.transport.is_empty()
    }

    async fn launch_transport(
        &self,
        db: &LocalDb,
        project_id: &str,
    ) -> Result<Vec<(String, String)>, TransportReadError> {
        match &self.transport_ref {
            Some(digest) => check_transports::load(db, project_id, digest).await,
            None => Ok(self.transport.clone()),
        }
    }

    fn restore(
        &self,
        orch: &Orchestrator,
        id: &str,
        transport: Vec<(String, String)>,
    ) -> PlannedCheckRequest {
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let env = super::super::slot_check_env(jj.shell_env());
        let mut item = self.item.clone();
        item.env = super::super::write_check_transport_env(&env, transport);
        let producer = CheckProducer {
            consumer: CheckConsumer::Write,
            consumer_ref: id.to_string(),
            request_id: Some(id.to_string()),
        };
        if let Some(recording) = &mut item.recording_plan {
            recording.producer = producer.clone();
            recording.effective_env = item.env.clone();
        }
        PlannedCheckRequest {
            producer,
            project_id: self.project_id.clone(),
            repository: self.repository.clone(),
            store_dir: self.store_dir.clone(),
            sealed_commit: self.sealed_commit.clone(),
            requesting_job_id: self.requesting_job_id.clone(),
            owner: self.owner.clone(),
            priority: self.priority,
            env,
            item,
            run_context: self.run_context.clone(),
            status_board: None,
            on_complete: None,
            seat: self.seat(),
            publication: None,
        }
    }

    fn wire(
        &self,
        orch: &Orchestrator,
        id: &str,
        identity: &(String, String),
    ) -> cairn_common::executor_protocol::CellRequest {
        let request = self.restore(orch, id, Vec::new());
        let selector = request.item.executor.clone();
        let platforms = request.item.verdict_platforms.clone();
        let avoid = request.item.avoid_executor_ids.clone();
        let mut batch = request.into_batch(self.phase.mutation_policy());
        batch.project_caches = self.project_caches.clone();
        super::super::build_check_batch_wire(
            &batch,
            identity.0.clone(),
            identity.1.clone(),
            selector,
            platforms,
            avoid,
        )
        .request
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Returned {
    #[serde(default)]
    results: CheckGroupResults,
    identity: Option<(String, String)>,
    delta: Option<crate::fleet::MutationDelta>,
}

impl Returned {
    fn capture(outcome: &PlannedCheckBatchOutcome) -> Self {
        Self {
            results: outcome.results.clone(),
            identity: outcome
                .results
                .values()
                .filter_map(|r| r.as_ref().ok())
                .filter_map(|r| r.publication.as_ref())
                .find_map(|p| p.request_identity())
                .or_else(|| {
                    outcome
                        .request
                        .as_ref()
                        .map(|r| (r.request_id.clone(), r.attempt_id.clone()))
                }),
            delta: outcome.delta.clone(),
        }
    }
    fn outcome(
        &self,
        orch: &Orchestrator,
        id: &str,
        snapshot: &Snapshot,
    ) -> PlannedCheckBatchOutcome {
        let mut results = self.results.clone();
        if let Some(identity) = &self.identity {
            for result in results.values_mut().filter_map(|r| r.as_mut().ok()) {
                let publication = result.publication.take().unwrap_or_else(|| {
                    crate::fleet::PublicationCoordination::for_request(identity.clone())
                });
                result.publication = Some(publication.delivered_by_durable_request());
            }
        }
        PlannedCheckBatchOutcome {
            results,
            request: self
                .identity
                .as_ref()
                .map(|identity| snapshot.wire(orch, id, identity)),
            delta: self.delta.clone(),
            store_dir: Some(snapshot.store_dir.clone()),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Context {
    write_lane: Snapshot,
    #[serde(default)]
    returned: Option<Returned>,
    #[serde(default)]
    recorded: bool,
    #[serde(default)]
    local_observation: Option<cairn_domain::RecordedCheckObservation>,
    #[serde(default)]
    fold: Option<Result<Fold, String>>,
    #[serde(default)]
    final_recording: Option<super::super::CheckAdoptionRecordingPlan>,
    #[serde(default)]
    terminal: Option<super::super::ManualConfiguredCheckResult>,
    #[serde(default)]
    delivery_refused: Option<String>,
}

impl Context {
    fn with_withheld_fix(&self, mut outcome: PlannedCheckBatchOutcome) -> PlannedCheckBatchOutcome {
        let Some(Ok(fold)) = &self.fold else {
            return outcome;
        };
        if fold.withheld.is_empty() {
            return outcome;
        }
        let Some(note) = super::super::write_wave::format_withheld_fixes(&[(
            self.write_lane.item.name.clone(),
            fold.withheld.clone(),
        )]) else {
            return outcome;
        };
        for result in outcome.results.values_mut().filter_map(|r| r.as_mut().ok()) {
            if !result.output.is_empty() {
                result.output.push_str("\n\n");
            }
            result.output.push_str(&note);
            result
                .unapplied_changes
                .extend(fold.withheld.iter().cloned());
        }
        outcome
    }

    fn outcome_for_wave(
        &self,
        returned: &Returned,
        orch: &Orchestrator,
        id: &str,
    ) -> PlannedCheckBatchOutcome {
        let mut outcome = self.with_withheld_fix(returned.outcome(orch, id, &self.write_lane));
        if let Some(observation) = self
            .local_observation
            .as_ref()
            .filter(|_| self.recorded && returned.identity.is_none())
        {
            for result in outcome.results.values_mut().filter_map(|r| r.as_mut().ok()) {
                result.publication = Some(
                    crate::fleet::PublicationCoordination::already_published(observation.clone()),
                );
            }
        }
        outcome
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Fold {
    commit: String,
    patch: String,
    paths: Vec<String>,
    landed_on_tested_base: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    withheld: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unpublished: Option<String>,
}

use cairn_db::storage::check_request_payloads as payloads;

const SETTLED_STATES: &str = "('recorded','failed','cancelled','lost')";

pub(crate) async fn strip_request_transport(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
) -> cairn_core_base::storage::DbResult<()> {
    conn.execute(
        "UPDATE check_request_payloads SET payload_json=json_remove(payload_json,
             '$.write_lane.transport','$.write_lane.transport_ref')
         WHERE request_id=?1 AND slot='context' AND
             (json_type(payload_json,'$.write_lane.transport') IS NOT NULL
              OR json_type(payload_json,'$.write_lane.transport_ref') IS NOT NULL)",
        (id,),
    )
    .await?;
    Ok(())
}

fn retirable(allow_retirement: &str) -> String {
    let base = payloads::context_base("check_requests");
    format!(
        "(json_type({base},'$.write_lane.transport') IS NOT NULL
          OR json_type({base},'$.write_lane.transport_ref') IS NOT NULL
          OR (({allow_retirement}) AND (
              json_type(context_json,'$.returned.results') IS NOT NULL
              OR json_type(context_json,'$.returned.delta') IS NOT NULL
              OR json_type(context_json,'$.fold') IS NOT NULL
              OR json_type(context_json,'$.terminal') IS NOT NULL
              OR EXISTS(SELECT 1 FROM check_request_payloads p WHERE p.request_id=check_requests.id AND
                  (p.slot IN ('fold','terminal') OR (p.slot='returned' AND
                       (json_type(p.payload_json,'$.results') IS NOT NULL
                        OR json_type(p.payload_json,'$.delta') IS NOT NULL)))))))"
    )
}

const NO_PENDING_WAVE: &str = "NOT EXISTS(SELECT 1 FROM write_check_waves w
                         WHERE w.job_id=check_requests.subject_job_id AND w.delivered=0)";

async fn retire_context(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
    retire_checkpoints: bool,
) -> cairn_core_base::storage::DbResult<()> {
    payloads::normalize(conn, id).await?;
    strip_request_transport(conn, id).await?;
    if retire_checkpoints {
        // WHY: Checkpoint writers also write the parent, so retirement conflicts with a racing checkpoint even when its slot does not exist yet.
        conn.execute(
            "UPDATE check_requests SET updated_ms=updated_ms WHERE id=?1",
            (id,),
        )
        .await?;
        conn.execute(
            "DELETE FROM check_request_payloads WHERE request_id=?1
             AND slot IN ('fold','terminal','local_observation')",
            (id,),
        )
        .await?;
        conn.execute(
            "UPDATE check_request_payloads SET payload_json=json_remove(payload_json,'$.results','$.delta')
             WHERE request_id=?1 AND slot='returned'
               AND (json_type(payload_json,'$.results') IS NOT NULL
                 OR json_type(payload_json,'$.delta') IS NOT NULL)",
            (id,),
        ).await?;
    }
    Ok(())
}

pub(crate) async fn retire_settled_requests(
    conn: &cairn_core_base::storage::TrackedConnection,
    job: &str,
) -> cairn_core_base::storage::DbResult<u64> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT id FROM check_requests
          WHERE subject_job_id=?1 AND state IN {SETTLED_STATES} AND consumer='write'
            AND {NO_PENDING_WAVE} AND {}",
                retirable("1")
            ),
            (job,),
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        ids.push(row.text(0)?);
    }
    drop(rows);
    for id in &ids {
        retire_context(conn, id, true).await?;
    }
    Ok(ids.len() as u64)
}

const BACKLOG_WRITE_ROWS: usize = 2;

pub(crate) async fn compact_settled_backlog(orch: Orchestrator) {
    for db in orch.db.all_dbs().await {
        let mut rewritten = 0u64;
        let mut after = 0i64;
        loop {
            if orch.fleet.runner_stopping_since().is_some() {
                return;
            }
            let page = match db
                .query_all(
                    "SELECT rowid FROM check_requests WHERE rowid > ?1 ORDER BY rowid LIMIT 64",
                    (after,),
                    |row| row.i64(0),
                )
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    log::warn!("settled write-request compaction stopped: {error}");
                    break;
                }
            };
            let Some(last) = page.last().copied() else {
                break;
            };
            for rowids in page.chunks(BACKLOG_WRITE_ROWS) {
                match compact_settled_rows(&db, rowids).await {
                    Ok(count) => rewritten += count,
                    Err(error) => log::warn!("settled write-request compaction: {error}"),
                }
                tokio::task::yield_now().await;
            }
            after = last;
        }
        if rewritten > 0 {
            log::info!("compacted {rewritten} settled write-check requests");
        }
        super::super::write_wave::compact_delivered_backlog(&orch, &db).await;
    }
}

async fn compact_settled_rows(db: &LocalDb, rowids: &[i64]) -> Result<u64, String> {
    let list = rowids
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let eligible = retirable(NO_PENDING_WAVE);
    let matched = format!(
        "rowid IN ({list}) AND consumer='write' AND state IN {SETTLED_STATES} AND {eligible}"
    );
    db.write(move |conn| {
        let matched = matched.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT rowid,id,{NO_PENDING_WAVE} FROM check_requests WHERE {matched}"
                    ),
                    (),
                )
                .await?;
            let mut settled = Vec::new();
            while let Some(row) = rows.next().await? {
                settled.push((row.i64(0)?, row.text(1)?, row.i64(2)? != 0));
            }
            drop(rows);
            if settled.is_empty() {
                return Ok(0);
            }
            let rowids: Vec<_> = settled.iter().map(|(rowid, _, _)| *rowid).collect();
            check_transports::release_owner_rows(conn, "check_requests", &rowids).await?;
            for (_, id, retire) in &settled {
                retire_context(conn, id, *retire).await?;
            }
            Ok(settled.len() as u64)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn filing_id(_project_id: &str, key: &str) -> String {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(key.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

async fn context(db: &LocalDb, id: &str) -> Result<Option<Context>, String> {
    let value = payloads::read_context(db, id)
        .await
        .map_err(|error| error.to_string())?;
    parse_context(id, value.as_deref())
}

fn parse_context(id: &str, value: Option<&str>) -> Result<Option<Context>, String> {
    match value {
        Some(value)
            if serde_json::from_str::<serde_json::Value>(value)
                .ok()
                .is_some_and(|v| v.get("write_lane").is_some()) =>
        {
            serde_json::from_str(value)
                .map(Some)
                .map_err(|e| format!("invalid durable write lane {id}: {e}"))
        }
        _ => Ok(None),
    }
}

struct Lane {
    context: Context,
    state: String,
    evidence: Option<String>,
}

impl Lane {
    fn answer(&self) -> Option<Result<&Returned, String>> {
        let c = &self.context;
        if c.recorded || (c.write_lane.phase != WriteLanePhase::Verifier && c.returned.is_some()) {
            return Some(
                c.returned
                    .as_ref()
                    .ok_or_else(|| "recorded write request lost its raw answer".to_string()),
            );
        }
        (!is_open_state(&self.state)).then(|| {
            Err(self
                .evidence
                .clone()
                .unwrap_or_else(|| format!("write request settled {}", self.state)))
        })
    }
}

async fn lane_state(db: &LocalDb, id: &str) -> Result<Option<Lane>, String> {
    let row = db
        .query_opt(
            format!(
                "SELECT {},{},state,evidence FROM check_requests WHERE id=?1",
                payloads::context_base("check_requests"),
                payloads::checkpoints("check_requests")
            ),
            (id.to_string(),),
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    let Some((base, checkpoints, state, evidence)) = row else {
        return Ok(None);
    };
    let context = payloads::assemble(base, checkpoints.as_deref().unwrap_or("{}"))
        .map_err(|error| error.to_string())?;
    Ok(parse_context(id, context.as_deref())?.map(|context| Lane {
        context,
        state,
        evidence,
    }))
}

async fn checkpoint(
    db: &LocalDb,
    id: &str,
    field: &str,
    value: &impl Serialize,
) -> Result<(), String> {
    let value = serde_json::to_string(value).map_err(|e| e.to_string())?;
    let request = id.to_owned();
    let field = field.to_owned();
    let updated = db
        .write(move |conn| {
            let (id, field, value) = (request.clone(), field.clone(), value.clone());
            Box::pin(async move {
                payloads::normalize(conn, &id).await?;
                let mut changed = true;
                if field != "recorded" {
                    let mut rows = conn
                        .query(
                            "SELECT payload_json FROM check_request_payloads
                             WHERE request_id=?1 AND slot=?2",
                            (id.as_str(), field.as_str()),
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        let saved = row.text(0)?;
                        let parse = |json: &str| {
                            serde_json::from_str::<serde_json::Value>(json)
                                .map_err(|error| cairn_db::storage::DbError::Row(error.to_string()))
                        };
                        if saved == value || parse(&saved)? == parse(&value)? {
                            changed = false;
                        } else if saved != "null" {
                            return Err(cairn_db::storage::DbError::Row(format!(
                                "{field} checkpoint already holds a different value"
                            )));
                        }
                    }
                }
                let updated = conn
                    .execute(
                        "UPDATE check_requests SET updated_ms=?2 WHERE id=?1
                         AND EXISTS(SELECT 1 FROM check_request_payloads p WHERE p.request_id=?1
                            AND p.slot='context' AND json_type(p.payload_json,'$.write_lane')='object')",
                        (id.as_str(), now_ms()),
                    )
                    .await?;
                if updated == 1 && changed {
                    payloads::put(conn, &id, &field, &value).await?;
                }
                Ok(updated)
            })
        })
        .await
        .map_err(|e| format!("checkpoint write request {id}: {e}"))?;
    if updated != 1 {
        return Err(format!(
            "write request {id} has no durable execution context"
        ));
    }
    Ok(())
}

pub(crate) async fn planned_filing(
    orch: &Orchestrator,
    project_id: &str,
    key: &str,
) -> Result<(String, i64), String> {
    let db = request_db(orch, project_id).await?;
    let id = filing_id(project_id, key);
    let row = load_request(&db, project_id, &id)
        .await?
        .ok_or("write lane is not filed")?;
    Ok((id, row.accepted_at_ms))
}

pub(crate) async fn load_planned_fold(
    orch: &Orchestrator,
    project_id: &str,
    key: &str,
) -> Result<Option<Result<crate::runs::publication::PublishedSlotDelta, String>>, String> {
    let db = request_db(orch, project_id).await?;
    Ok(context(&db, &filing_id(project_id, key))
        .await?
        .and_then(|c| c.fold)
        .map(|r| {
            r.map(|f| crate::runs::publication::PublishedSlotDelta {
                commit: f.commit,
                patch: f.patch,
                paths: f.paths,
                landed_on_tested_base: f.landed_on_tested_base,
                withheld: f.withheld,
                unpublished: f.unpublished,
            })
        }))
}

pub(crate) async fn record_planned_fold(
    orch: &Orchestrator,
    project_id: &str,
    key: &str,
    fold: &Result<crate::runs::publication::PublishedSlotDelta, String>,
) -> Result<(), String> {
    let db = request_db(orch, project_id).await?;
    let id = filing_id(project_id, key);
    let context = context(&db, &id).await?.ok_or("write lane is not filed")?;
    if context.write_lane.phase != WriteLanePhase::Fixer {
        return Err("only the original fixer phase may fold a delta".into());
    }
    if context.returned.is_none() {
        return Err("a fold requires durable returned-delta custody".into());
    }
    if context.fold.is_some() {
        return Ok(());
    }
    let fold = fold.clone().map(|f| Fold {
        commit: f.commit,
        patch: f.patch,
        paths: f.paths,
        landed_on_tested_base: f.landed_on_tested_base,
        withheld: f.withheld,
        unpublished: f.unpublished,
    });
    checkpoint(&db, &id, "fold", &fold).await
}

pub(crate) async fn file_planned_check_request(
    orch: &Orchestrator,
    key: &str,
    request: PlannedCheckRequest,
    phase: WriteLanePhase,
    bound: &crate::runs::branch::BranchResolution,
) -> Result<PlannedCheckBatchOutcome, String> {
    let project_id = request.project_id.clone();
    let filed =
        file_with_cache_authority(orch, key.to_string(), request, phase, Some(bound)).await?;
    let db = request_db(orch, &project_id).await?;
    let mut settled = subscribe_settlements();
    loop {
        let lane = lane_state(&db, &filed.id)
            .await?
            .ok_or("write request lost its immutable context")?;
        if let Some(answer) = lane.answer() {
            return answer.map(|r| lane.context.outcome_for_wave(r, orch, &filed.id));
        }
        settled
            .changed()
            .await
            .map_err(|_| "write request settlement channel closed")?;
    }
}

pub(super) async fn file(
    orch: &Orchestrator,
    key: String,
    request: PlannedCheckRequest,
    phase: WriteLanePhase,
) -> Result<FiledRequest, String> {
    file_with_cache_authority(orch, key, request, phase, None).await
}

async fn file_with_cache_authority(
    orch: &Orchestrator,
    key: String,
    request: PlannedCheckRequest,
    phase: WriteLanePhase,
    bound: Option<&crate::runs::branch::BranchResolution>,
) -> Result<FiledRequest, String> {
    cairn_platform::stack::off_frame(|| file_inner(orch, key, request, phase, bound)).await
}

async fn file_inner(
    orch: &Orchestrator,
    key: String,
    request: PlannedCheckRequest,
    phase: WriteLanePhase,
    bound: Option<&crate::runs::branch::BranchResolution>,
) -> Result<FiledRequest, String> {
    let (mut snapshot, payload) = Snapshot::capture(&request, phase)?;
    let id = filing_id(&snapshot.project_id, &key);
    let db = request_db(orch, &snapshot.project_id).await?;
    if let Some(filed) = context(&db, &id).await? {
        snapshot.project_caches = filed.write_lane.project_caches;
    } else if let (Some(bound), Some(run)) = (bound, request.run_context.as_ref()) {
        if bound.project_id != request.project_id || bound.commit_id != request.sealed_commit {
            return Err("write cache authority does not match its sealed lane".into());
        }
        snapshot.project_caches = cairn_platform::stack::off_frame(|| {
            crate::runs::branch::resolve_bound_project_caches(orch, bound, run)
        })
        .await?;
    }
    let recording = snapshot.item.recording_plan.as_ref().unwrap();
    let spec = CheckRequestSpec {
        consumer: CheckConsumer::Write,
        cadence: Some("write"),
        priority: snapshot.priority,
        project_id: snapshot.project_id.clone(),
        project_key: snapshot.project_key.clone(),
        suite: snapshot.item.name.clone(),
        revision: Some(snapshot.sealed_commit.clone()),
        subject_job_id: snapshot.requesting_job_id.clone(),
        placement: None,
        retry: false,
        requester_ref: request.producer.consumer_ref.clone(),
        requester_job_id: Some(snapshot.requesting_job_id.clone()),
        selection: cairn_fleet::check_declaration::RequestedSelection::Related,
        paced_origin: false,
    };
    let serialized = serde_json::to_string(&Context {
        write_lane: snapshot.clone(),
        returned: None,
        recorded: false,
        local_observation: None,
        fold: None,
        final_recording: None,
        terminal: None,
        delivery_refused: None,
    })
    .map_err(|e| e.to_string())?;
    let accepted = accept_with_context(
        &db,
        &spec,
        &spec.suite,
        &Coordinate::Commit(snapshot.sealed_commit.clone()),
        Some(&id),
        Some((&serialized, &payload)),
    )
    .await?;
    if accepted.id != id {
        return Err("stable write filing joined a different request".into());
    }
    let persisted = context(&db, &id)
        .await?
        .ok_or("stable write filing has no immutable snapshot")?;
    if persisted.write_lane.phase != phase
        || persisted.write_lane.sealed_commit != snapshot.sealed_commit
        || persisted.write_lane.item.command != snapshot.item.command
        || persisted.write_lane.item.input_hash != snapshot.item.input_hash
        || persisted.write_lane.item.sealed_workspace_check != snapshot.item.sealed_workspace_check
    {
        return Err("stable write phase was retried with different execution coordinates".into());
    }
    if !accepted.joined {
        db.execute(
        "UPDATE check_requests SET tree_hash=?2,input_hash=?3,pinned_executor=?4 WHERE id=?1 AND tree_hash IS NULL",
        cairn_db::turso::params![
            id.as_str(),
            recording.tree_hash.as_str(),
            recording.input_hash.as_str(),
            snapshot.item.executor.as_ref().and_then(|s| s.name.clone())
        ],
    )
    .await
    .map_err(|e| e.to_string())?;
    }
    if !driving(&id) {
        let mut live = request;
        if accepted.joined {
            launch_as_filed(&mut live, &persisted.write_lane, &db, &spec.project_id).await?;
        }
        live.producer = CheckProducer {
            consumer: CheckConsumer::Write,
            consumer_ref: id.clone(),
            request_id: Some(id.clone()),
        };
        if let Some(recording) = &mut live.item.recording_plan {
            recording.producer = live.producer.clone();
        }
        spawn(orch, db, id.clone(), Drive::Planned(Some(Box::new(live))));
    }
    Ok(FiledRequest {
        uri: request_uri(&spec.project_key, accepted.number),
        id,
        suite: spec.suite,
        joined: accepted.joined,
        carry: None,
        replacements: Vec::new(),
    })
}

async fn launch_as_filed(
    live: &mut PlannedCheckRequest,
    filed: &Snapshot,
    db: &LocalDb,
    project_id: &str,
) -> Result<(), String> {
    if !filed.holds_transport() {
        return Ok(());
    }
    let transport = filed
        .launch_transport(db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    live.item.env = super::super::write_check_transport_env(&live.env, transport);
    if let Some(recording) = &mut live.item.recording_plan {
        recording.effective_env = live.item.env.clone();
    }
    Ok(())
}

pub(super) async fn rearm(orch: &Orchestrator, db: &Arc<LocalDb>, row: &CheckRequestRow) -> bool {
    match context(db, &row.id).await {
        Ok(Some(_)) => {
            spawn(orch, db.clone(), row.id.clone(), Drive::Planned(None));
            true
        }
        Ok(None) => false,
        Err(error) => {
            log::error!("{error}; keeping {} unanswered", row.id);
            true
        }
    }
}

fn unbacked_grant_evidence(
    row: &CheckRequestRow,
    foreign: Option<&cairn_core_base::storage::check_lane_adoptions::Claim>,
) -> String {
    match foreign {
        Some(claim) => format!(
            "the request was bound to lane {} attempt {} on {}, which runs {} and not {}; no lane of this request recorded a grant, so none will report its verdict",
            claim.request_id,
            claim.attempt_id,
            claim.machine,
            claim.check_names.join(", "),
            row.suite,
        ),
        None => format!(
            "the row reads {} but no grant was recorded for it (fleet request {}); no lane will report its verdict, and none is placed in its stead",
            row.state,
            row.request_id.as_deref().unwrap_or("never named"),
        ),
    }
}

async fn claim_for(
    orch: &Orchestrator,
    row: &CheckRequestRow,
) -> Result<Option<cairn_core_base::storage::check_lane_adoptions::Claim>, String> {
    let identity = orch.db.local.query_opt(
        "SELECT request_id,attempt_id FROM check_lane_adoption_waiters WHERE consumer='write' AND consumer_ref=?1 ORDER BY updated_ms DESC LIMIT 1",
        (row.id.clone(),), |r| Ok((r.text(0)?,r.text(1)?))
    ).await.map_err(|e|e.to_string())?;
    match identity {
        Some((request, attempt)) => cairn_core_base::storage::check_lane_adoptions::lookup(
            &orch.db.local,
            &request,
            &attempt,
        )
        .await
        .map_err(|e| e.to_string()),
        None => match &row.request_id {
            Some(request) => cairn_core_base::storage::check_lane_adoptions::latest_for_request(
                &orch.db.local,
                request,
            )
            .await
            .map_err(|e| e.to_string()),
            None => Ok(None),
        },
    }
}

pub(super) async fn withdraw_cancelled_write(
    orch: &Orchestrator,
    row: &CheckRequestRow,
) -> Result<(), String> {
    if let Some(claim) = claim_for(orch, row).await? {
        orch.fleet
            .withdraw_check_consumer(
                &(claim.request_id, claim.attempt_id),
                &row.suite,
                "write",
                &row.id,
                "write check request was cancelled",
            )
            .await?;
    }
    Ok(())
}

#[cfg(test)]
static DRIVE_PASSES: LazyLock<std::sync::Mutex<HashMap<String, usize>>> =
    LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) fn drive_passes_for_test(id: &str) -> usize {
    DRIVE_PASSES.lock().unwrap().get(id).copied().unwrap_or(0)
}

pub(super) async fn drive(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    live: Option<Box<PlannedCheckRequest>>,
) {
    let mut retained: Option<String> = None;
    loop {
        #[cfg(test)]
        {
            *DRIVE_PASSES
                .lock()
                .unwrap()
                .entry(id.to_string())
                .or_default() += 1;
        }
        match cairn_platform::stack::off_frame(|| drive_inner(orch, db.clone(), id, live.clone()))
            .await
        {
            Ok(()) => return,
            Err(error) => {
                if retained.as_deref() == Some(error.as_str()) {
                    log::debug!("write request {id}: still retained for retry: {error}");
                } else {
                    log::warn!(
                        "write request {id}: {error}; durable custody retained for retry every {:?}",
                        crate::fleet::RETAINED_RESULT_RETRY
                    );
                    let _=db.execute("UPDATE check_requests SET waiting_to_learn=?2 WHERE id=?1 AND state IN ('accepted','queued','granted','running')",
                        (id.to_string(),error.clone())).await;
                    retained = Some(error);
                }
                SETTLED.send_modify(|g| *g += 1);
                if orch.fleet.runner_stopping_since().is_some() {
                    return;
                }
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

async fn drive_inner(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    live: Option<Box<PlannedCheckRequest>>,
) -> Result<(), String> {
    let row = load_request_by_id(&db, id)
        .await?
        .ok_or("write request vanished")?;
    if row.state == "cancelled" {
        return withdraw_cancelled_write(orch, &row).await;
    }
    let mut c = Box::new(
        context(&db, id)
            .await?
            .ok_or("write request has no snapshot")?,
    );
    c.write_lane.rebind(&row);
    if let Some(recording) = &mut c.final_recording {
        recording.job_id = row
            .subject_job_id
            .clone()
            .ok_or("write request lost its owning job")?;
        recording.producer = CheckProducer {
            consumer: CheckConsumer::Write,
            consumer_ref: id.to_string(),
            request_id: Some(id.to_string()),
        };
    }
    if c.recorded {
        if let Some(mut terminal) = c.terminal.clone() {
            terminal.observation_id = row.observation_id.clone();
            settle(
                orch,
                &db,
                &row,
                CheckRequestAnswer::Complete {
                    result: Box::new(terminal.clone()),
                },
            )
            .await;
            deliver_checkpointed(orch, &db, &row, &c, terminal.observation_id.as_deref()).await?;
        }
        return Ok(());
    }
    let mut request = match live {
        Some(live) => *live,
        None => {
            let transport = if row.is_open() {
                match c.write_lane.launch_transport(&db, &row.project_id).await {
                    Ok(transport) => transport,
                    Err(TransportReadError::Db { source, .. }) => {
                        return Err(format!("read the write lane's launch transport: {source}"));
                    }
                    Err(error) => {
                        settle(
                            orch,
                            &db,
                            &row,
                            CheckRequestAnswer::Lost {
                                evidence: format!("the write lane cannot be relaunched: {error}"),
                            },
                        )
                        .await;
                        return Ok(());
                    }
                }
            } else {
                Vec::new()
            };
            c.write_lane.restore(orch, id, transport)
        }
    };
    request.project_id = row.project_id.clone();
    request.requesting_job_id = c.write_lane.requesting_job_id.clone();
    request.owner.project_id = row.project_id.clone();
    request.owner.job_id = row.subject_job_id.clone();
    let recording = request
        .item
        .recording_plan
        .as_ref()
        .ok_or("write request lost its sealed revision")?;
    recording
        .governing_revision
        .validate_for_project(&row.project_id)?;
    if matches!(
        &recording.governing_revision,
        cairn_config::project_source::ConfigRevision::WorkspaceCommit { .. }
    ) {
        let sealed = super::super::load_checks_contract_at_revision(
            &db,
            &orch.config_dir,
            &row.project_id,
            std::path::Path::new(&request.repository),
            &recording.evaluated_commit,
            &recording.governing_revision,
        )
        .await
        .map_err(|error| error.manual_diagnostic(&recording.evaluated_commit))?;
        if request.item.sealed_workspace_check != sealed.workspace_check_config() {
            return Err(
                "write request preparation disagrees with its immutable configuration".into(),
            );
        }
    } else if request.item.sealed_workspace_check.is_some() {
        return Err("InTree request carries a Workspace preparation seal".into());
    }
    if c.returned.is_none() {
        let (claim, foreign) = match claim_for(orch, &row).await? {
            Some(claim) if !claim.check_names.contains(&row.suite) => (None, Some(claim)),
            claim => (claim, None),
        };
        let outcome = match claim {
            Some(claim) if claim.state == "lost" || claim.state == "cancelled" => {
                let evidence = claim
                    .evidence
                    .clone()
                    .unwrap_or_else(|| "the granted lane ended".into());
                let answer = if claim.state == "lost" {
                    CheckRequestAnswer::Lost {
                        evidence: lost_evidence(&claim, &evidence),
                    }
                } else {
                    CheckRequestAnswer::Cancelled { reason: evidence }
                };
                settle(orch, &db, &row, answer).await;
                return Ok(());
            }
            Some(claim) => {
                let waiting = format!(
                    "running on {}; waiting for its retained result or explicit executor death evidence",
                    claim.machine
                );
                let advanced = db.execute(
                    format!("UPDATE check_requests SET state='running',request_id=?2,attempt_id=?3,executor=?4,waiting_to_learn=?5 WHERE id=?1 AND state IN {OPEN_STATES} AND cancel_requested_by IS NULL"),
                    cairn_db::turso::params![id,claim.request_id.as_str(),claim.attempt_id.as_str(),claim.machine.as_str(),waiting])
                    .await.map_err(|e|e.to_string())?;
                if advanced == 0 {
                    return withdraw_cancelled_write(orch, &row).await;
                }
                let identity = (claim.request_id.clone(), claim.attempt_id.clone());
                orch.fleet.defer_result_ack(&identity.0).retain();
                let executed = orch
                    .fleet
                    .bind_adopted(identity.clone(), &claim.executor_id)
                    .await;
                let current = cairn_core_base::storage::check_lane_adoptions::lookup(
                    &orch.db.local,
                    &identity.0,
                    &identity.1,
                )
                .await
                .map_err(|e| e.to_string())?
                .ok_or("adopted grant disappeared")?;
                if matches!(current.state.as_str(), "lost" | "cancelled") {
                    let evidence = current
                        .evidence
                        .clone()
                        .unwrap_or("adopted lane ended without a result".into());
                    let answer = if current.state == "lost" {
                        CheckRequestAnswer::Lost {
                            evidence: lost_evidence(&current, &evidence),
                        }
                    } else {
                        CheckRequestAnswer::Cancelled { reason: evidence }
                    };
                    settle(orch, &db, &row, answer).await;
                    return Ok(());
                }
                let ordinal = claim
                    .check_names
                    .iter()
                    .position(|name| name == &row.suite)
                    .ok_or("granted lane lost its suite")?;
                let recording = request
                    .item
                    .recording_plan
                    .as_ref()
                    .ok_or("granted lane lacks its recording contract")?;
                let (result, delta) = match recording.result_shape {
                    super::super::CheckAdoptionResultShape::Batch => {
                        let (mut results, delta) = super::super::split_write_check_batch_outcome(
                            executed.outcome,
                            &executed.account,
                            claim.check_names.len(),
                        );
                        (results.remove(ordinal), delta)
                    }
                    super::super::CheckAdoptionResultShape::Single => (
                        super::super::check_result_from_cell_outcome(
                            executed.outcome,
                            &executed.account,
                            None,
                        ),
                        None,
                    ),
                };
                PlannedCheckBatchOutcome {
                    results: HashMap::from([(request.item.index, result)]),
                    request: Some(c.write_lane.wire(orch, id, &identity)),
                    delta,
                    store_dir: Some(request.store_dir.clone()),
                }
            }
            None => {
                if matches!(row.state.as_str(), "running" | "granted") {
                    let evidence = unbacked_grant_evidence(&row, foreign.as_ref());
                    settle(orch, &db, &row, CheckRequestAnswer::Lost { evidence }).await;
                    return Ok(());
                }
                if let Some(by) = &row.cancel_requested_by {
                    settle(orch, &db, &row, cancelled_answer(&row, by)).await;
                    return Ok(());
                }
                request.producer = CheckProducer {
                    consumer: CheckConsumer::Write,
                    consumer_ref: id.to_string(),
                    request_id: Some(id.to_string()),
                };
                cairn_platform::stack::off_frame(|| {
                    submit_with_progress(
                        orch,
                        db.clone(),
                        id,
                        request.clone(),
                        c.write_lane.phase,
                        c.write_lane.project_caches.clone(),
                    )
                })
                .await?
            }
        };
        if outcome
            .results
            .values()
            .any(|r| matches!(r, Err(super::super::CheckExecutionFailure::LeftRunning(_))))
        {
            return Err(
                "the granted write lane is still running; waiting for its executor to report"
                    .into(),
            );
        }
        let stopping = orch.fleet.runner_stopping_since().is_some();
        if outcome.delta.is_none()
            && outcome
                .results
                .get(&request.item.index)
                .is_some_and(|r| super::super::StopEnding::of_result(r).ended_by_stop(stopping))
        {
            super::leave_for_next_boot(orch, &db, id).await;
            return Ok(());
        }
        let returned = Returned::capture(&outcome);
        checkpoint(&db, id, "returned", &returned).await?;
        c.returned = Some(returned);
    }
    if let Some(current) = load_request_by_id(&db, id).await? {
        if current.cancel_requested_by.is_some() || current.state == "cancelled" {
            return withdraw_cancelled_write(orch, &current).await;
        }
    }
    if c.write_lane.phase != WriteLanePhase::Verifier && c.final_recording.is_none() {
        SETTLED.send_modify(|g| *g += 1);
        return Ok(());
    }
    let returned = c.returned.as_ref().unwrap();
    let mut raw = c.with_withheld_fix(returned.outcome(orch, id, &c.write_lane));
    let recording = c
        .final_recording
        .clone()
        .or_else(|| request.item.recording_plan.clone())
        .ok_or("missing write recording plan")?;
    if c.final_recording.is_some() {
        cairn_db::storage::check_request_writes::write_check_request_change(
            &db,
            format!(
                "UPDATE check_requests SET commit_sha=?2,tree_hash=?3,input_hash=?4
              WHERE id=?1 AND {} IS NULL AND observation_id IS NULL",
                payloads::outcome("check_requests")
            ),
            cairn_db::turso::params![
                id,
                recording.evaluated_commit.as_str(),
                recording.tree_hash.as_str(),
                recording.input_hash.as_str(),
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
        &recording.evaluated_commit,
        recording.governing_revision.clone(),
        &recording.tree_hash,
        &recording.input_hash,
    );
    let result = raw
        .results
        .remove(&request.item.index)
        .ok_or("missing returned lane result")?;
    let outcomes = super::super::run_planned_checks_with_board(
        db.clone(),
        &row.project_id,
        CheckRunCommit {
            evaluated: &recording.evaluated_commit,
            governing_revision: &recording.governing_revision,
        },
        &recording.tree_hash,
        &recording.job_id,
        &[(recording.plan.clone(), recording.input_hash.clone())],
        &[coordinate],
        &[request.item.infra_scopes.clone()],
        &recording.tool_use_id,
        &request.producer,
        CheckExecMode::Shared,
        Some(orch),
        None,
        &request.item.env,
        true,
        move |_, _, _| {
            let result = result.clone();
            async move { result }
        },
        |_| {},
    )
    .await;
    let outcome = outcomes
        .into_iter()
        .next()
        .ok_or("write recorder returned no outcome")?;
    if let (None, Some(identity)) = (outcome.left_running.as_ref(), returned.identity.as_ref()) {
        let claim = cairn_core_base::storage::check_lane_adoptions::lookup(
            &orch.db.local,
            &identity.0,
            &identity.1,
        )
        .await
        .map_err(|error| error.to_string())?;
        if let Some(claim) = claim.filter(|claim| claim.state == "lost") {
            let evidence = claim
                .evidence
                .clone()
                .or_else(|| outcome.not_recorded.clone())
                .unwrap_or_else(|| "the lane's result was not recorded".into());
            settle(
                orch,
                &db,
                &row,
                CheckRequestAnswer::Lost {
                    evidence: lost_evidence(&claim, &evidence),
                },
            )
            .await;
            SETTLED.send_modify(|g| *g += 1);
            return Ok(());
        }
    }
    if super::super::StopEnding::of(&outcome)
        .ended_by_stop(orch.fleet.runner_stopping_since().is_some())
    {
        super::leave_for_next_boot(orch, &db, id).await;
        return Ok(());
    }
    if returned.identity.is_none() {
        checkpoint(&db, id, "local_observation", &outcome.recorded).await?;
    }
    let manual = super::super::manual::manual_configured_check_result(
        &row.suite,
        &c.write_lane.project_key,
        recording.evaluated_commit,
        recording.tree_hash,
        recording.input_hash,
        Some(&recording.plan.command),
        outcome,
    );
    // WHY: Checkpoint the answer before delivery can release custody of the returned result and
    // delta.
    checkpoint(&db, id, "terminal", &manual).await?;
    checkpoint(&db, id, "recorded", &true).await?;
    settle(
        orch,
        &db,
        &row,
        CheckRequestAnswer::Complete {
            result: Box::new(manual.clone()),
        },
    )
    .await;
    let c = context(&db, id)
        .await?
        .ok_or("write context disappeared after recording")?;
    deliver_checkpointed(orch, &db, &row, &c, manual.observation_id.as_deref()).await?;
    SETTLED.send_modify(|g| *g += 1);
    Ok(())
}

async fn deliver_checkpointed(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    c: &Context,
    observation: Option<&str>,
) -> Result<(), String> {
    use crate::execution::cache::ObservationWriteError;
    let Some(identity) = c.returned.as_ref().and_then(|r| r.identity.as_ref()) else {
        return Ok(());
    };
    // WHY: Withdrawal can commit the terminal consumer before claim settlement fails. Retry it
    // before the terminal shortcut so the machine can be acknowledged.
    if let Some(reason) = &c.delivery_refused {
        return withdraw_refused(orch, identity, row, reason).await;
    }
    let consumer = orch
        .fleet
        .check_consumer_state(identity, &row.suite, "write", &row.id)
        .await?;
    if consumer
        .as_deref()
        .is_some_and(|state| matches!(state, "recorded_undelivered" | "cancelled" | "lost"))
    {
        return Ok(());
    }
    let Some(observation) = observation else {
        return orch.fleet.withdraw_check_consumer(identity,&row.suite,"write",&row.id,
            "durable write result produced no accepted observation; its full result and delta remain on the request row").await;
    };
    if consumer
        .as_deref()
        .is_some_and(|state| matches!(state, "running" | "awaiting_adoption" | "joined"))
    {
        match orch
            .fleet
            .record_check_claim_observation(identity, &row.suite, observation)
            .await
        {
            Ok(()) => {}
            Err(ObservationWriteError::Transient(error)) => return Err(error),
            Err(ObservationWriteError::Refused(reason)) => {
                return refuse_delivery(orch, db, row, identity, observation, &reason).await;
            }
        }
    }
    match orch
        .fleet
        .deliver_check_consumer(identity, &row.suite, "write", &row.id, observation)
        .await
    {
        Ok(()) => Ok(()),
        Err(ObservationWriteError::Transient(error)) => Err(error),
        Err(ObservationWriteError::Refused(reason)) => {
            refuse_delivery(orch, db, row, identity, observation, &reason).await
        }
    }
}

async fn refuse_delivery(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    identity: &(String, String),
    observation: &str,
    reason: &str,
) -> Result<(), String> {
    log::warn!(
        "write request {}: delivery of observation {observation} was refused: {reason}; the request keeps its answer, is not delivered again, and withdraws from lane {}",
        row.id,
        identity.0
    );
    checkpoint(db, &row.id, "delivery_refused", &reason).await?;
    withdraw_refused(orch, identity, row, reason).await
}

async fn withdraw_refused(
    orch: &Orchestrator,
    identity: &(String, String),
    row: &CheckRequestRow,
    reason: &str,
) -> Result<(), String> {
    orch.fleet
        .withdraw_check_consumer(
            identity,
            &row.suite,
            "write",
            &row.id,
            &format!(
                "check request {} keeps its answer, but its delivery was refused: {reason}",
                row.id
            ),
        )
        .await
}

static FINALIZERS: LazyLock<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| tokio::sync::Mutex::new(HashMap::new()));

pub(crate) async fn finalize_planned_check_request(
    orch: &Orchestrator,
    key: &str,
    request: &PlannedCheckRequest,
) -> Result<PlannedCheckBatchOutcome, String> {
    let db = request_db(orch, &request.project_id).await?;
    let id = filing_id(&request.project_id, key);
    let lock = FINALIZERS
        .lock()
        .await
        .entry(id.clone())
        .or_default()
        .clone();
    let _guard = lock.lock().await;
    // WHY: Separate reads can straddle recording and settlement, hiding the checkpoint and causing
    // duplicate recording.
    let Lane {
        context: c, state, ..
    } = lane_state(&db, &id)
        .await?
        .ok_or("write phase has not been filed")?;
    if c.returned.is_none() {
        if !is_open_state(&state) {
            return Ok(PlannedCheckBatchOutcome {
                results: HashMap::new(),
                request: None,
                delta: None,
                store_dir: None,
            });
        }
        return Err("write phase has no durable result to finalize".into());
    }
    let mut recording = request
        .item
        .recording_plan
        .clone()
        .ok_or("final coordinate lacks its recording proof")?;
    if recording.plan.name != c.write_lane.item.name
        || recording.governing_revision
            != c.write_lane
                .item
                .recording_plan
                .as_ref()
                .unwrap()
                .governing_revision
    {
        return Err("final recording proof names a different suite or definition".into());
    }
    recording.producer = CheckProducer {
        consumer: CheckConsumer::Write,
        consumer_ref: id.clone(),
        request_id: Some(id.clone()),
    };
    if let Some(previous) = &c.final_recording {
        if previous.evaluated_commit != recording.evaluated_commit
            || previous.input_hash != recording.input_hash
        {
            return Err("a write phase already has a different final recording proof".into());
        }
    } else {
        checkpoint(&db, &id, "final_recording", &recording).await?;
    }
    cairn_platform::stack::off_frame(|| drive_inner(orch, db.clone(), &id, None)).await?;
    let c = context(&db, &id).await?.ok_or("write phase disappeared")?;
    if !c.recorded {
        return Err("write phase did not finish recording".into());
    }
    Ok(c.outcome_for_wave(c.returned.as_ref().unwrap(), orch, &id))
}

pub(crate) async fn supersede_planned_check_request(
    orch: &Orchestrator,
    project_id: &str,
    key: &str,
    reason: &str,
) -> Result<(), String> {
    let db = request_db(orch, project_id).await?;
    let id = filing_id(project_id, key);
    let Some(row) = load_request_by_id(&db, &id).await? else {
        return Ok(());
    };
    if !row.is_open() {
        return Ok(());
    }
    let c = context(&db, &id)
        .await?
        .ok_or("write phase lacks its execution context")?;
    settle(
        orch,
        &db,
        &row,
        CheckRequestAnswer::Cancelled {
            reason: reason.to_string(),
        },
    )
    .await;
    if let Some(identity) = c.returned.and_then(|r| r.identity) {
        orch.fleet
            .withdraw_check_consumer(&identity, &row.suite, "write", &id, reason)
            .await?;
    }
    Ok(())
}

pub(super) async fn rearm_deliveries(orch: &Orchestrator, db: &Arc<LocalDb>) {
    let rows=db.query_all(format!("SELECT {ROW_COLUMNS} FROM check_requests WHERE consumer='write' AND state IN ('recorded','cancelled') AND COALESCE(driven_by,?1)=?1"),
        (this_runner(),),CheckRequestRow::from_row).await;
    if let Ok(rows) = rows {
        for row in rows {
            if let Ok(Some(c)) = context(db, &row.id).await {
                if let Err(error) =
                    deliver_checkpointed(orch, db, &row, &c, row.observation_id.as_deref()).await
                {
                    log::warn!("write request {} retained delivery: {error}", row.id);
                }
            }
        }
    }
}

async fn submit_with_progress(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    mut request: PlannedCheckRequest,
    phase: WriteLanePhase,
    project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
) -> Result<PlannedCheckBatchOutcome, String> {
    if project_caches.as_ref().is_some_and(|dispatch| {
        dispatch.project_id != request.project_id || dispatch.revision != request.sealed_commit
    }) {
        return Err("write cache dispatch does not match its durable lane".into());
    }
    let (progress, writer) = progress_writer(orch, db, id.to_string(), None);
    let recording = request
        .item
        .recording_plan
        .as_ref()
        .ok_or("write request lacks recording plan")?;
    let mut board = request.status_board.clone().unwrap_or_else(|| {
        super::super::CheckStatusBoard::new([recording.plan.name.clone()], Arc::new(|_, _| {}))
    });
    report_progress(&mut board, progress);
    request.status_board = Some(board);
    let mut batch = request.into_batch(phase.mutation_policy());
    batch.project_caches = project_caches;
    let result = super::super::planning::submit_admitted_check_batch(orch, batch).await;
    let _ = writer.await;
    result
}

fn report_progress(
    board: &mut super::super::CheckStatusBoard,
    progress: super::super::manual::ManualCheckProgress,
) {
    let previous = board.notify.clone();
    let request_cell = board.request.clone();
    let own = board.own_report();
    board.notify = Arc::new(move |checks, phase| {
        let (own_checks, own_phase) = own(checks.clone(), phase.clone());
        progress(super::super::manual::manual_progress_update(
            &own_checks,
            own_phase,
            request_cell.lock().unwrap().clone(),
        ));
        previous(checks, phase);
    });
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) async fn install_granted_write_for_test(
    db: &LocalDb,
    id: &str,
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
) {
    let recording: super::super::CheckAdoptionRecordingPlan =
        serde_json::from_value(claim.recording_plans[0].clone()).unwrap();
    let plan = &recording.plan;
    let item = PlannedCheckBatchItem {
        explicit_executor_name: None,
        sealed_workspace_check: None,
        recording_plan: Some(recording.clone()),
        index: 0,
        name: plan.name.clone(),
        input_hash: recording.input_hash.clone(),
        resource_identity: crate::execution::wire::CheckResourceIdentityInput::Checkpoint {
            name: plan.name.clone(),
            command: plan.command.clone(),
        },
        command: plan.command.clone(),
        stream_id: recording.tool_use_id.clone(),
        env: Vec::new(),
        verdict_environment_names: plan.verdict_environment_names.clone(),
        timeout_ms: 0,
        executor: None,
        verdict_platforms: plan.verdict_platforms.clone(),
        resource_class: plan.resource_class,
        infra_scopes: crate::execution::cache::InfraScopes::head_only(
            &recording.job_id,
            &claim.commit_sha,
        ),
        avoid_executor_ids: Vec::new(),
    };
    let snapshot = Snapshot {
        project_caches: None,
        project_id: claim.project_id.clone(),
        project_key: "PA".into(),
        repository: "/fixture".into(),
        store_dir: PathBuf::from("/fixture"),
        sealed_commit: claim.commit_sha.clone(),
        requesting_job_id: recording.job_id.clone(),
        owner: CellOwnerRef {
            project_id: claim.project_id.clone(),
            project_key: Some("PA".into()),
            issue_number: None,
            job_id: Some(recording.job_id.clone()),
            execution_seq: None,
            node_kind: None,
        },
        priority: CellPriority::WriteCheck,
        item,
        run_context: None,
        transport: Vec::new(),
        transport_ref: None,
        phase: WriteLanePhase::Verifier,
        deferred: false,
    };
    let c = Context {
        write_lane: snapshot,
        returned: None,
        recorded: false,
        local_observation: None,
        fold: None,
        final_recording: None,
        terminal: None,
        delivery_refused: None,
    };
    db.execute(
        "UPDATE check_requests SET context_json=?2,commit_sha=?3 WHERE id=?1",
        cairn_db::turso::params![
            id,
            serde_json::to_string(&c).unwrap(),
            claim.commit_sha.clone()
        ],
    )
    .await
    .unwrap();
}
