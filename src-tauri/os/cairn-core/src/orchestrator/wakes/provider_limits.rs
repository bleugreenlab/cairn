use cairn_common::ids;
use cairn_db::turso::{params, Row};
use cairn_models::supply::CapacityRefusal;
use serde::{Deserialize, Serialize};

use crate::execution::jobs::ResumeContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldKind {
    Yield,
    Launch,
    Resume,
}

impl HoldKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Yield => "yield",
            Self::Launch => "launch",
            Self::Resume => "resume",
        }
    }

    fn parse(raw: &str) -> DbResult<Self> {
        match raw {
            "yield" => Ok(Self::Yield),
            "launch" => Ok(Self::Launch),
            "resume" => Ok(Self::Resume),
            other => Err(DbError::internal(format!("unknown hold kind {other}"))),
        }
    }

    pub fn is_supply(self) -> bool {
        matches!(self, Self::Launch | Self::Resume)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLimitHold {
    pub id: String,
    pub job_id: String,
    pub run_id: Option<String>,
    pub turn_id: Option<String>,
    pub kind: HoldKind,
    pub backend: String,
    pub account_id: Option<String>,
    pub retry_not_before: Option<i64>,
    pub boundary_source: String,
    pub observed_text: Option<String>,
    pub observed_count: i64,
    pub launch_attempts: i64,
    pub launch_failures_json: String,
    pub state: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub resolved_at: Option<i64>,
    pub resume_gate: Option<String>,
    pub boundary_account_id: Option<String>,
    pub subject: Option<String>,
    pub resume_json: Option<String>,
}

pub const RESUME_GATE_TOOL_IN_FLIGHT: &str = "tool_in_flight";

pub const RESUME_GATE_UNDECLARED_RESET: &str = "undeclared_reset";

pub const RESUME_GATE_AUTHENTICATION_REQUIRED: &str = "authentication_required";

pub const RESUME_GATE_LAUNCH_FAILED: &str = "launch_failed";

pub const SUPPLY_RECHECK_SECS: i64 = 900;

pub const OUTAGE_SUBJECT_PREFIX: &str = "outage:";

const INTEGRATION_UPDATE_SUBJECT_PREFIX: &str = "integration_update:";

pub(crate) fn integration_update_subject(model_ref: &str) -> String {
    format!("{INTEGRATION_UPDATE_SUBJECT_PREFIX}{model_ref}")
}

pub(crate) fn integration_update_model_ref(subject: &str) -> Option<&str> {
    subject.strip_prefix(INTEGRATION_UPDATE_SUBJECT_PREFIX)
}

impl ProviderLimitHold {
    fn launch_backoff_until(&self) -> Option<i64> {
        let failures: Vec<serde_json::Value> =
            serde_json::from_str(&self.launch_failures_json).ok()?;
        if self.state != "active" {
            return None;
        }
        let Some(last) = failures.last() else {
            return (self.launch_attempts > 0)
                .then_some(self.retry_not_before)
                .flatten();
        };
        last.get("retryable")?
            .as_bool()?
            .then(|| last.get("at")?.as_i64()?.checked_add(300))
            .flatten()
    }

    pub fn next_due_at(&self) -> Option<i64> {
        if self.state != "active" || self.resume_gate.is_some() || self.is_queue_held() {
            return None;
        }
        let due = if self.boundary_source == "account_switch"
            || self.subject.as_deref().is_some_and(|subject| {
                subject.starts_with(crate::backends::codex::THREAD_OWNERSHIP_HOLD_PREFIX)
            }) {
            self.retry_not_before?
        } else if let Some(at) = self.retry_not_before {
            let hash = self.id.bytes().fold(0xcbf29ce484222325_u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
            });
            at.checked_add((hash % 121) as i64)?
        } else if self.backend == "agy"
            && !self.is_provider_outage()
            && !(self.kind.is_supply() && self.boundary_source == "recheck")
        {
            return None;
        } else {
            self.updated_at.checked_add(SUPPLY_RECHECK_SECS)?
        };
        Some(
            self.launch_backoff_until()
                .map_or(due, |backoff| due.max(backoff)),
        )
    }

    pub fn due_at(&self, now: i64) -> Option<i64> {
        self.next_due_at().filter(|due| *due <= now)
    }

    pub fn releasable(&self) -> bool {
        self.state == "active" && self.resume_gate.is_none()
    }

    fn allows_agy_quota_rollover(&self) -> bool {
        self.state == "active"
            && self.backend == "agy"
            && self.kind == HoldKind::Yield
            && self.resume_gate.as_deref() == Some(RESUME_GATE_UNDECLARED_RESET)
    }

    pub fn is_queue_held(&self) -> bool {
        self.boundary_source == "queue"
    }

    pub fn is_provider_outage(&self) -> bool {
        self.kind == HoldKind::Resume
            && self
                .subject
                .as_deref()
                .is_some_and(|subject| subject.starts_with(OUTAGE_SUBJECT_PREFIX))
    }
}

#[derive(Clone, Debug)]
pub struct ProviderLimitObservation {
    pub job_id: String,
    pub run_id: String,
    pub turn_id: String,
    pub backend: String,
    pub account_id: Option<String>,
    pub retry_not_before: Option<i64>,
    pub boundary_source: String,
    pub observed_text: Option<String>,
    pub resume_gate: Option<&'static str>,
    pub boundary_account_id: Option<String>,
    pub now: i64,
}

const COLUMNS: &str = "id, job_id, run_id, turn_id, backend, account_id, retry_not_before, boundary_source, observed_text, observed_count, launch_attempts, state, created_at, updated_at, resolved_at, resume_gate, boundary_account_id, kind, subject, resume_json, launch_failures_json";

fn from_row(row: &Row) -> DbResult<ProviderLimitHold> {
    Ok(ProviderLimitHold {
        id: row.text(0)?,
        job_id: row.text(1)?,
        run_id: row.opt_text(2)?,
        turn_id: row.opt_text(3)?,
        backend: row.text(4)?,
        account_id: row.opt_text(5)?,
        retry_not_before: row.opt_i64(6)?,
        boundary_source: row.text(7)?,
        observed_text: row.opt_text(8)?,
        observed_count: row.i64(9)?,
        launch_attempts: row.i64(10)?,
        state: row.text(11)?,
        created_at: row.i64(12)?,
        updated_at: row.i64(13)?,
        resolved_at: row.opt_i64(14)?,
        resume_gate: row.opt_text(15)?,
        boundary_account_id: row.opt_text(16)?,
        kind: HoldKind::parse(&row.text(17)?)?,
        subject: row.opt_text(18)?,
        resume_json: row.opt_text(19)?,
        launch_failures_json: row.text(20)?,
    })
}

async fn load_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<ProviderLimitHold>> {
    let mut rows = conn
        .query(
            &format!("SELECT {COLUMNS} FROM provider_limit_holds WHERE id=?1"),
            (id,),
        )
        .await?;
    rows.next().await?.as_ref().map(from_row).transpose()
}

pub async fn yield_and_arm_provider_limit_hold(
    db: &LocalDb,
    observation: ProviderLimitObservation,
) -> Result<ProviderLimitHold, String> {
    let timerless = matches!(
        observation.boundary_source.as_str(),
        "unknown" | "credits_depleted"
    );
    if !matches!(
        observation.boundary_source.as_str(),
        "rate_limit_event" | "result_text" | "account_switch" | "credits_depleted" | "unknown"
    ) || (observation.boundary_account_id.is_none()
        && observation.retry_not_before.is_none() != timerless)
        || (observation.boundary_account_id.is_some() && observation.retry_not_before.is_none())
    {
        return Err("provider limit boundary and source disagree".into());
    }
    if observation.resume_gate.is_some_and(|gate| {
        !matches!(
            gate,
            RESUME_GATE_TOOL_IN_FLIGHT
                | RESUME_GATE_UNDECLARED_RESET
                | RESUME_GATE_AUTHENTICATION_REQUIRED
        )
    }) {
        return Err("unknown provider limit resume gate".into());
    }
    db.write(move |conn| {
        let observation = observation.clone();
        Box::pin(async move {
            let o = observation;
            let job_id = o.job_id.clone();
            crate::transitions::turn::yield_running_turn_conn(
                conn,
                &o.turn_id,
                crate::models::TurnYieldReason::ProviderLimit,
                o.now,
            )
            .await?;
            let mut rows = conn.query(
                "SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                 JOIN runs r ON r.id=?3 AND r.job_id=j.id
                 WHERE j.id=?1 AND t.id=?2 AND t.job_id=j.id
                   AND t.state='yielded' AND t.yield_reason='provider_limit'",
                params![o.job_id.as_str(), o.turn_id.as_str(), o.run_id.as_str()],
            ).await?;
            if rows.next().await?.is_none() {
                return Err(DbError::internal("provider limit no longer owns the yielded job head".to_string()));
            }
            drop(rows);
            conn.execute(
                "UPDATE provider_limit_holds SET state='superseded', updated_at=?1
                 WHERE job_id=?2 AND state='active'
                   AND (kind<>'yield' OR turn_id IS NULL OR turn_id<>?3)",
                params![o.now, o.job_id.as_str(), o.turn_id.as_str()],
            ).await?;
            let mut rows = conn.query(
                "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active'",
                (o.job_id.as_str(),),
            ).await?;
            let existing = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            let id = if let Some(id) = existing {
                let later = "?1 IS NOT NULL AND (retry_not_before IS NULL OR ?1 > retry_not_before)";
                conn.execute(
                    &format!("UPDATE provider_limit_holds SET
                       boundary_source=CASE WHEN {later} THEN ?2 ELSE boundary_source END,
                       boundary_account_id=CASE WHEN {later} THEN ?7 ELSE boundary_account_id END,
                       retry_not_before=CASE WHEN retry_not_before IS NULL THEN ?1 WHEN ?1 IS NULL THEN retry_not_before ELSE MAX(retry_not_before, ?1) END,
                       resume_gate=COALESCE(resume_gate, ?6),
                       observed_text=?3, observed_count=observed_count+1, updated_at=?4
                     WHERE id=?5 AND state='active'"),
                    params![o.retry_not_before, o.boundary_source, o.observed_text, o.now, id.as_str(), o.resume_gate, o.boundary_account_id],
                ).await?;
                id
            } else {
                let id = ids::mint_child(&o.job_id);
                conn.execute(
                    "INSERT INTO provider_limit_holds
                     (id,job_id,run_id,turn_id,backend,account_id,retry_not_before,boundary_source,observed_text,created_at,updated_at,resume_gate,boundary_account_id,kind)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11,?12,'yield')",
                    params![id.as_str(), o.job_id, o.run_id, o.turn_id, o.backend, o.account_id,
                        o.retry_not_before, o.boundary_source, o.observed_text, o.now, o.resume_gate,
                        o.boundary_account_id],
                ).await?;
                id
            };
            let _ = &job_id;
            let armed = load_conn(conn, &id).await?.ok_or_else(|| DbError::internal("armed hold disappeared".to_string()))?;
            store_active_standing(conn, &armed).await?;
            Ok(armed)
        })
    }).await.map_err(|error| error.to_string())
}

#[derive(Clone, Debug)]
pub struct SupplyRefusal {
    pub job_id: String,
    pub kind: HoldKind,
    pub backend: String,
    pub run_id: Option<String>,
    pub turn_id: Option<String>,
    pub refusal: CapacityRefusal,
    pub now: i64,
}

pub async fn arm_supply_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
) -> Result<ProviderLimitHold, String> {
    arm_job_hold(db, refused, None, None, None).await
}

pub async fn arm_supply_resume_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
    resume_json: String,
) -> Result<ProviderLimitHold, String> {
    arm_job_hold(db, refused, None, Some(resume_json), None).await
}

pub(crate) async fn arm_operator_supply_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
    resume_json: Option<String>,
) -> Result<ProviderLimitHold, String> {
    arm_job_hold(
        db,
        refused,
        None,
        resume_json,
        Some(RESUME_GATE_LAUNCH_FAILED),
    )
    .await
}

async fn arm_job_hold(
    db: &LocalDb,
    refused: SupplyRefusal,
    boundary: Option<&'static str>,
    resume_json: Option<String>,
    resume_gate: Option<&'static str>,
) -> Result<ProviderLimitHold, String> {
    if !refused.kind.is_supply() {
        return Err("a supply hold is a launch or a resume".into());
    }
    if refused.kind == HoldKind::Resume && refused.turn_id.is_none() {
        return Err("a resume hold owns the head it rests on".into());
    }
    db.write(move |conn| {
        let r = refused.clone();
        let resume_json=resume_json.clone();
        Box::pin(async move {
            let source = boundary.unwrap_or(if r.refusal.retry_at.is_some() { "supply_reset" } else { "recheck" });
            let mut rows = conn
                .query(
                    "SELECT id, kind FROM provider_limit_holds WHERE job_id=?1 AND state='active'",
                    (r.job_id.as_str(),),
                )
                .await?;
            let existing = match rows.next().await? {
                Some(row) => Some((row.text(0)?, row.text(1)?)),
                None => None,
            };
            drop(rows);
            let same = existing
                .as_ref()
                .filter(|(_, kind)| kind == r.kind.as_str())
                .map(|(id, _)| id.clone());
            if let (Some((id, _)), None) = (&existing, &same) {
                set_state_conn(conn, id, "superseded", r.now).await?;
            }
            let id = match same {
                Some(id) => {
                    conn.execute(
                        "UPDATE provider_limit_holds SET
                           run_id=COALESCE(?2, run_id), turn_id=COALESCE(?3, turn_id), backend=?4,
                           retry_not_before=?5, boundary_source=?6, boundary_account_id=?7,
                           observed_text=?8, observed_count=observed_count+1, updated_at=?9,
                           subject=?10
                         WHERE id=?1 AND state='active'",
                        params![id.as_str(), r.run_id.as_deref(), r.turn_id.as_deref(), r.backend.as_str(),
                            r.refusal.retry_at, source, r.refusal.retry_account.as_deref(),
                            r.refusal.reason.as_str(), r.now, r.refusal.subject.as_str()],
                    )
                    .await?;
                    id
                }
                None => {
                    let id = ids::mint_child(&r.job_id);
                    conn.execute(
                        "INSERT INTO provider_limit_holds
                         (id,job_id,run_id,turn_id,backend,retry_not_before,boundary_source,boundary_account_id,observed_text,created_at,updated_at,kind,subject)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11,?12)",
                        params![id.as_str(), r.job_id.as_str(), r.run_id.as_deref(), r.turn_id.as_deref(),
                            r.backend.as_str(), r.refusal.retry_at, source, r.refusal.retry_account.as_deref(),
                            r.refusal.reason.as_str(), r.now, r.kind.as_str(), r.refusal.subject.as_str()],
                    )
                    .await?;
                    id
                }
            };
            conn.execute(
                "UPDATE provider_limit_holds SET resume_json=COALESCE(?2,resume_json),
                   resume_gate=COALESCE(?3,resume_gate) WHERE id=?1",
                params![id.as_str(),resume_json.as_deref(),resume_gate],
            ).await?;
            if r.kind == HoldKind::Launch && boundary.is_none() {
                conn.execute(
                    "UPDATE jobs SET
                       model = CASE WHEN ?3 IS NULL AND selection IS NOT NULL
                                     AND COALESCE(json_extract(selection, '$.requirement.source.kind'), '') <> 'pinned'
                                    THEN NULL ELSE model END,
                       selection = CASE WHEN ?3 IS NULL THEN NULL ELSE selection END,
                       status = 'pending', updated_at = ?2
                     WHERE id = ?1 AND status IN ('pending', 'running')",
                    params![r.job_id.as_str(), r.now, resume_gate],
                )
                .await?;
            }
            if r.kind == HoldKind::Launch && boundary.is_some() {
                conn.execute("UPDATE jobs SET status='pending',updated_at=?2 WHERE id=?1 AND status IN ('pending','running')", params![r.job_id.as_str(),r.now]).await?;
            }
            let armed = load_conn(conn, &id)
                .await?
                .ok_or_else(|| DbError::internal("armed hold disappeared".to_string()))?;
            store_active_standing(conn, &armed).await?;
            Ok(armed)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn owns_held_job(orch: &Orchestrator, db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let row=db.query_opt("SELECT e.runner_device_id FROM jobs j LEFT JOIN executions e ON e.id=j.execution_id WHERE j.id=?1",(job_id.to_string(),),|row|row.opt_text(0)).await.map_err(|e|e.to_string())?;
    Ok(row.is_some_and(|owner| {
        owner.is_none_or(|owner| owner == orch.anon_device_manager.device_id())
    }))
}

pub const QUEUED: &str = "Queued";

pub async fn queue_job_refusal(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<String>, String> {
    let row = db
        .query_opt(
            "SELECT e.id,
                    EXISTS (SELECT 1 FROM queued_messages q
                             WHERE q.job_id = j.id AND q.kind = 'operator'
                               AND q.delivered_at IS NULL)
               FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE j.id = ?1 AND e.issue_id IS NOT NULL",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((execution, operator_message)) = row else {
        return Ok(None);
    };
    if operator_message {
        return Ok(None);
    }
    let state = crate::execution::queue::read_for_launch(orch, &execution, job_id).await?;
    Ok(state.held_label(&execution))
}

pub async fn arm_queue_hold(
    db: &LocalDb,
    job_id: &str,
    kind: HoldKind,
    resume_json: Option<String>,
    now: i64,
) -> Result<ProviderLimitHold, String> {
    let (backend, run_id, turn_id) = db
        .query_opt(
            "SELECT COALESCE(s.backend, 'claude'),
                    COALESCE((SELECT run_id FROM turns WHERE id = j.current_turn_id),
                             (SELECT id FROM runs WHERE job_id = j.id ORDER BY created_at DESC LIMIT 1)),
                    j.current_turn_id
               FROM jobs j LEFT JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "held job disappeared".to_string())?;
    if kind == HoldKind::Yield {
        return arm_queue_yield(db, job_id, backend, run_id, turn_id, resume_json, now).await;
    }
    arm_job_hold(
        db,
        SupplyRefusal {
            job_id: job_id.to_string(),
            kind,
            backend,
            run_id,
            turn_id: turn_id.filter(|_| kind == HoldKind::Resume),
            refusal: CapacityRefusal {
                subject: "queue".to_string(),
                reason: QUEUED.to_string(),
                retry_at: None,
                retry_account: None,
            },
            now,
        },
        Some("queue"),
        resume_json,
        None,
    )
    .await
}

async fn arm_queue_yield(
    db: &LocalDb,
    job_id: &str,
    backend: String,
    run_id: Option<String>,
    turn_id: Option<String>,
    seat_epoch: Option<String>,
    now: i64,
) -> Result<ProviderLimitHold, String> {
    let (Some(run_id), Some(turn_id)) = (run_id, turn_id) else {
        return Err("a queue yield owns the running head of a run".into());
    };
    let job = job_id.to_string();
    db.write(move |conn| {
        let (job, backend, run_id, turn_id) =
            (job.clone(), backend.clone(), run_id.clone(), turn_id.clone());
        let seat_epoch = seat_epoch.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active'",
                    (job.as_str(),),
                )
                .await?;
            let existing = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            let id = match existing {
                Some(id) => id,
                None => {
                    let id = ids::mint_child(&job);
                    let armed = conn
                        .execute(
                            "INSERT INTO provider_limit_holds
                             (id,job_id,run_id,turn_id,backend,boundary_source,observed_text,created_at,updated_at,kind,subject)
                             SELECT ?1,?2,?3,?4,?5,'queue',?6,?7,?7,'yield',?8
                              WHERE EXISTS (SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                                             WHERE j.id=?2 AND t.id=?4 AND t.state='running')",
                            params![id.as_str(), job.as_str(), run_id.as_str(), turn_id.as_str(),
                                backend.as_str(), QUEUED, now, seat_epoch.as_deref()],
                        )
                        .await?;
                    if armed == 0 {
                        return Err(DbError::internal(
                            "a queue yield owns a running head, and this job's head is not running"
                                .to_string(),
                        ));
                    }
                    id
                }
            };
            let _ = &job;
            let armed = load_conn(conn, &id)
                .await?
                .ok_or_else(|| DbError::internal("armed hold disappeared".to_string()))?;
            store_active_standing(conn, &armed).await?;
            Ok(armed)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn resume_queue_held(orch: &Orchestrator, execution_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let columns = qualified_columns("h");
    let held = db
        .query_all(
            format!(
                "SELECT {columns} FROM provider_limit_holds h JOIN jobs j ON j.id = h.job_id
                  WHERE j.execution_id = ?1 AND h.state = 'active' AND h.boundary_source = 'queue'
                  ORDER BY h.created_at, h.id"
            ),
            (execution_id.to_string(),),
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    let now = orch.services.clock.now();
    for hold in held {
        if hold.kind == HoldKind::Yield {
            let (_queue, boundary) =
                crate::execution::queue::displacement_boundary(orch, execution_id).await?;
            if boundary.is_none() {
                let hold_id = hold.id.clone();
                db.write(move |conn| {
                    let hold_id = hold_id.clone();
                    Box::pin(async move {
                        let mut live = conn.query(
                            "SELECT 1 FROM provider_limit_holds h JOIN turns t ON t.id=h.turn_id
                             JOIN jobs j ON j.id=h.job_id AND j.current_turn_id=t.id
                             WHERE h.id=?1 AND h.state='active' AND t.state='running'",
                            [hold_id.as_str()],
                        ).await?;
                        let still_running = live.next().await?.is_some();
                        drop(live);
                        if still_running {
                            set_state_conn(conn, &hold_id, "superseded", now).await?;
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            }
        }
        if let Err(error) = resolve(orch, &hold, now, Trigger::Queue).await {
            log::warn!("Queue hold {} could not release: {error}", hold.id);
        }
    }
    Ok(())
}

fn qualified_columns(table: &str) -> String {
    COLUMNS
        .split(", ")
        .map(|column| format!("{table}.{column}"))
        .collect::<Vec<_>>()
        .join(", ")
}

async fn queue_yield_in_handoff(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
) -> Result<bool, String> {
    use crate::agent_process::process::RunOccupancy;
    let Some(turn_id) = hold.turn_id.as_deref() else {
        return Ok(false);
    };
    let state = db
        .query_opt_text(
            "SELECT t.state FROM jobs j JOIN turns t ON t.id = j.current_turn_id
              WHERE j.id = ?1 AND t.id = ?2",
            (hold.job_id.clone(), turn_id.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    if state.as_deref() == Some("running") {
        return Ok(true);
    }
    Ok(hold.run_id.as_deref().is_some_and(|run_id| {
        match orch.process_state.get_occupancy(run_id) {
            Some(RunOccupancy::ServingTurn(serving)) => serving.as_str() == turn_id,
            Some(RunOccupancy::AwaitingHost { turn_id: serving }) => serving.as_str() == turn_id,
            _ => false,
        }
    }))
}

pub async fn admit_thread_launch(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    if active_supply_hold(&db, job_id).await?.is_some() {
        return Ok(false);
    }
    if queue_job_refusal(orch, &db, job_id).await?.is_some() {
        arm_queue_hold(
            &db,
            job_id,
            HoldKind::Launch,
            None,
            orch.services.clock.now(),
        )
        .await?;
        return Ok(false);
    }
    Ok(true)
}

pub async fn recover_held_work(orch: &Orchestrator, now: i64) -> Result<(), String> {
    for db in orch.db.all_dbs().await {
        recover_undriven_resumes(orch, &db, now).await?;
        supersede_orphaned_provider_limit_holds(&db, now).await?;
    }
    release_answered_outage_holds(orch, now).await;
    Ok(())
}

pub async fn release_answered_outage_holds(orch: &Orchestrator, now: i64) -> usize {
    let db = orch.db.local.clone();
    let holds = match load_active_provider_limit_holds(&db).await {
        Ok(holds) => holds,
        Err(error) => {
            log::error!("Failed to load provider-outage holds: {error}");
            return 0;
        }
    };
    let mut released = 0;
    for hold in holds.iter().filter(|hold| hold.is_provider_outage()) {
        let answered = db
            .query_opt_i64(
                "SELECT 1 FROM turns t JOIN sessions s ON s.id = t.session_id
                  WHERE s.backend = ?1 AND t.created_at >= ?2 - 86400
                    AND t.ended_at >= ?2
                    AND (t.state = 'complete'
                         OR (t.state = 'yielded'
                             AND COALESCE(t.yield_reason, '') <> 'provider_limit'))
                  LIMIT 1",
                params![hold.backend.as_str(), hold.created_at],
            )
            .await;
        match answered {
            Ok(Some(_)) => match resolve(orch, hold, now, Trigger::ProviderAnswered).await {
                Ok(true) => released += 1,
                Ok(false) => {}
                Err(error) => log::error!("Outage hold {} could not release: {error}", hold.id),
            },
            Ok(None) => {}
            Err(error) => log::error!(
                "Outage hold {} could not read its provider: {error}",
                hold.id
            ),
        }
    }
    released
}

async fn older_outage_hold(db: &LocalDb, hold: &ProviderLimitHold) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM provider_limit_holds
          WHERE state = 'active' AND kind = 'resume' AND backend = ?1
            AND subject LIKE 'outage:%' AND id <> ?2
            AND (created_at < ?3 OR (created_at = ?3 AND id < ?2))
          LIMIT 1",
        params![hold.backend.as_str(), hold.id.as_str(), hold.created_at],
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

pub async fn release_holds_on_supply_change(orch: &Orchestrator, now: i64) -> usize {
    let mut held = Vec::new();
    for db in orch.db.all_dbs().await {
        if let Err(error) = supersede_orphaned_provider_limit_holds(&db, now).await {
            log::error!("Failed to retire orphaned provider limit holds: {error}");
        }
        match load_active_provider_limit_holds(&db).await {
            Ok(loaded) => held.extend(loaded.into_iter().filter(|hold| {
                (hold.releasable() || hold.allows_agy_quota_rollover())
                    && !hold.is_queue_held()
                    && !hold.is_provider_outage()
            })),
            Err(error) => log::error!("Failed to load provider limit holds: {error}"),
        }
    }
    held.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    let mut released = 0;
    for hold in &held {
        match resolve(orch, hold, now, Trigger::SupplyChanged).await {
            Ok(true) => released += 1,
            Ok(false) => {}
            Err(error) => log::error!("Hold {} could not release: {error}", hold.id),
        }
    }
    released
}

const FINISHED_QUEUE_WAIT_HOLD: &str = "state='active' AND kind='resume' AND boundary_source='queue'
    AND EXISTS (SELECT 1 FROM agent_waits aw WHERE aw.id=json_extract(provider_limit_holds.resume_json,'$.durable_wait')
      AND (aw.state='cancelled' OR (aw.state='resolved' AND NOT EXISTS (
        SELECT 1 FROM turns wt JOIN jobs wj ON wj.current_turn_id=wt.id
         WHERE wt.id=aw.successor_turn_id AND wj.id=provider_limit_holds.job_id
           AND (wt.state='pending' OR (wt.state='cancelled' AND wt.end_reason='launch_refused'))))))";

async fn recover_undriven_resumes(
    orch: &Orchestrator,
    db: &LocalDb,
    now: i64,
) -> Result<(), String> {
    let finished = db
        .query_opt_i64(
            format!("SELECT 1 FROM provider_limit_holds WHERE {FINISHED_QUEUE_WAIT_HOLD} LIMIT 1"),
            (),
        )
        .await
        .map_err(|error| error.to_string())?;
    if finished.is_some() {
        retire_holds_where(db, "superseded", FINISHED_QUEUE_WAIT_HOLD, now).await?;
    }
    let candidates = db.query_all(
        "SELECT h.id,h.job_id FROM provider_limit_holds h
           JOIN jobs j ON j.id=h.job_id JOIN turns t ON t.id=j.current_turn_id
          WHERE h.state='resolved' AND h.kind='resume'
            AND ((h.resume_json IS NOT NULL AND h.boundary_source='queue')
                 OR h.boundary_source IN ('supply_reset','recheck'))
            AND NOT EXISTS (SELECT 1 FROM agent_waits aw WHERE aw.id=json_extract(h.resume_json,'$.durable_wait')
              AND (aw.state='cancelled' OR (aw.state='resolved' AND NOT (
                aw.successor_turn_id=t.id AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))))))
            AND ((t.id=h.turn_id AND t.state NOT IN ('running','pending'))
              OR ((t.id=h.turn_id OR t.predecessor_id=h.turn_id)
                  AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))))",
        (), |row| Ok((row.text(0)?,row.text(1)?)),
    ).await.map_err(|error|error.to_string())?;
    for (id, job_id) in candidates {
        if !owns_held_job(orch, db, &job_id).await? {
            continue;
        }
        let task_orch = orch.clone();
        let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        tokio::task::spawn_blocking(move || {
            let mutex = task_orch.job_launch_lock(&job_id);
            let _job = mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cairn_core_base::storage::run_db_blocking(|| async move {
                let head = owning
                    .query_opt(
                        "SELECT t.id,t.state,t.run_id,r.started_at FROM jobs j
                       JOIN turns t ON t.id=j.current_turn_id LEFT JOIN runs r ON r.id=t.run_id
                      WHERE j.id=?1",
                        (job_id.clone(),),
                        |row| {
                            Ok((
                                row.text(0)?,
                                row.text(1)?,
                                row.opt_text(2)?,
                                row.opt_i64(3)?,
                            ))
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let Some((turn, state, run, started)) = head else {
                    return Ok(());
                };
                if state == "pending" {
                    if started.is_some()
                        || run.as_deref().is_some_and(|run| {
                            task_orch.process_state.has_process(run).unwrap_or(false)
                        })
                    {
                        return Ok(());
                    }
                    let queued = task_orch
                        .db
                        .local
                        .query_opt_i64(
                            "SELECT 1 FROM prepared_ordinary_launches p
                           JOIN runtime_admission_requests r ON r.request_id=p.request_id
                          WHERE p.job_id=?1 AND p.turn_id=?2
                            AND r.state IN ('queued','leased','starting','active') LIMIT 1",
                            params![job_id, turn],
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    if queued.is_some() {
                        return Ok(());
                    }
                }
                owning
                    .write(move |conn| {
                        let id = id.clone();
                        Box::pin(async move {
                            restore_resume_claim_conn(conn, &id, now, "Runner recovery found an undriven held continuation without a live or queued launch").await?;
                            Ok(())
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
            })
        })
        .await
        .map_err(|error| error.to_string())??;
    }
    Ok(())
}

pub async fn active_supply_hold(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<ProviderLimitHold>, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { active_supply_hold_conn(conn, &job_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_supply_hold_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<ProviderLimitHold>> {
    let columns = COLUMNS
        .split(", ")
        .map(|column| format!("supply_hold.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut rows = conn
        .query(
            &format!(
                "SELECT {columns} FROM jobs j
                 JOIN provider_limit_holds supply_hold ON supply_hold.job_id = j.id
                 WHERE j.id = ?1 AND {}",
                cairn_db::supply_hold_owns_job_sql!()
            ),
            (job_id,),
        )
        .await?;
    rows.next().await?.as_ref().map(from_row).transpose()
}

pub const SUPPLY_HELD_EXIT_REASON: &str = "supply_held";

pub async fn settle_supply_held_start(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    error: &str,
) -> Result<bool, String> {
    let Some(hold) = active_supply_hold(db, job_id).await? else {
        return Ok(false);
    };
    let now = chrono::Utc::now().timestamp();
    let job = job_id.to_string();
    let error = error.to_string();
    let hold_id = hold.id.clone();
    let run_id = db
        .write(move |conn| {
            let (job, error, hold_id) = (job.clone(), error.clone(), hold_id.clone());
            Box::pin(async move {
                record_supply_held_start_conn(conn, &job, None, &hold_id, &error, now).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    log::info!(
        "Held job {job_id} for want of supply ({} hold {}); its start is recorded on run {run_id}",
        hold.kind.as_str(),
        hold.id
    );
    crate::execution::advancement::recompute_job(orch, job_id)?;
    let change = crate::notify::run_db_change_for_id(db, &run_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    let change = crate::notify::job_db_change_for_id(db, job_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    if hold.kind == HoldKind::Launch
        && hold.retry_not_before.is_none()
        && hold.releasable()
        && hold
            .subject
            .as_deref()
            .and_then(integration_update_model_ref)
            .is_some()
        && crate::orchestrator::models::managed_cli_backend(&hold.backend).is_some_and(|cli| {
            cli.tool(&orch.models_runtime().managed)
                .installed()
                .is_some()
        })
    {
        orch.supply_changed().notify_one();
    }
    Ok(true)
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RefusedLaunch<'a> {
    pub run_id: &'a str,
    pub turn_id: &'a str,
}

pub(crate) async fn record_supply_held_start_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job: &str,
    launch: Option<RefusedLaunch<'_>>,
    hold_id: &str,
    error: &str,
    now: i64,
) -> DbResult<String> {
    let latest = match launch {
        Some(launch) => {
            conn.execute(
                "UPDATE runs SET status='crashed', exit_reason=?2, error_message=?3,
                   exited_at=COALESCE(exited_at, ?4), updated_at=?4
                 WHERE id=?1 AND status IN ('starting', 'live')
                   AND NOT EXISTS (SELECT 1 FROM turns WHERE run_id=?1 AND id<>?5
                                     AND state IN ('pending', 'running'))",
                params![
                    launch.run_id,
                    SUPPLY_HELD_EXIT_REASON,
                    error,
                    now,
                    launch.turn_id
                ],
            )
            .await?;
            None
        }
        None => {
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id=?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    (job,),
                )
                .await?;
            let latest = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            Some(latest)
        }
    };
    let run_id = match (launch, latest) {
        (Some(launch), _) => launch.run_id.to_string(),
        (None, Some(Some(run_id))) => {
            conn.execute(
                "UPDATE runs SET status='crashed', exit_reason=?2, error_message=?3,
                   exited_at=COALESCE(exited_at, ?4), updated_at=?4
                 WHERE id=?1 AND status IN ('starting', 'live', 'crashed')",
                params![run_id.as_str(), SUPPLY_HELD_EXIT_REASON, error, now],
            )
            .await?;
            run_id
        }
        (None, _) => {
            let run_id = ids::mint_child(job);
            conn.execute(
                "INSERT INTO runs (id, job_id, status, error_message, exit_reason, created_at, updated_at, start_mode)
                 VALUES (?1, ?2, 'crashed', ?3, ?4, ?5, ?5, 'fresh')",
                params![run_id.as_str(), job, error, SUPPLY_HELD_EXIT_REASON, now],
            )
            .await?;
            run_id
        }
    };
    let mut cancelled = conn
        .query(
            "UPDATE turns SET state='cancelled', end_reason='launch_refused', failure_reason=?3,
                    ended_at=?2, updated_at=?2
             WHERE job_id=?1
               AND (state='pending' OR (state='running' AND start_reason='retry'))
               AND CASE WHEN ?4 IS NULL THEN id=(SELECT current_turn_id FROM jobs WHERE id=?1)
                        ELSE id=?4 AND run_id=?5 END
             RETURNING id",
            params![
                job,
                now,
                error,
                launch.map(|launch| launch.turn_id),
                launch.map(|launch| launch.run_id)
            ],
        )
        .await?;
    let cancelled_turn = match cancelled.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(cancelled);
    if let Some(turn_id) = cancelled_turn {
        crate::orchestrator::attention_push::revert_turn_deliveries_conn(
            conn,
            &turn_id,
            crate::orchestrator::attention_push::TurnDelivery::Unknown,
        )
        .await?;
        let _ = cairn_db::stored_status::notifications::turn_state_written(
            conn,
            &turn_id,
            cairn_db::stored_status::notifications::FailureOwner::Operator,
        )
        .await?;
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            &turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Idle,
            now,
        )
        .await?;
    }
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    conn.execute(
        "UPDATE provider_limit_holds SET run_id=COALESCE(run_id, ?2) WHERE id=?1",
        params![hold_id, run_id.as_str()],
    )
    .await?;
    Ok(run_id)
}

const ORPHANED_HOLD: &str = "state='active' AND (
           EXISTS (SELECT 1 FROM jobs j
             LEFT JOIN executions e ON e.id=j.execution_id
             LEFT JOIN issues i ON i.id=COALESCE(j.issue_id,e.issue_id)
             LEFT JOIN threads th ON th.id=j.thread_id
             WHERE j.id=provider_limit_holds.job_id
               AND (j.status='cancelled' OR i.merged_at IS NOT NULL
                    OR i.closed_at IS NOT NULL OR i.done_at IS NOT NULL
                     OR th.status<>'active'))
           OR (kind='yield' AND NOT EXISTS (
              SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id
              WHERE j.id=provider_limit_holds.job_id AND t.id=provider_limit_holds.turn_id
                AND ((t.state='yielded' AND t.yield_reason='provider_limit')
                  OR (provider_limit_holds.boundary_source='queue' AND t.state='running'))))
           OR (kind='launch' AND NOT EXISTS (
              SELECT 1 FROM jobs j WHERE j.id=provider_limit_holds.job_id AND j.status='pending'))
           OR (kind='resume' AND NOT EXISTS (
              SELECT 1 FROM jobs j WHERE j.id=provider_limit_holds.job_id
                AND j.current_turn_id=provider_limit_holds.turn_id AND j.status<>'cancelled')))";

pub async fn supersede_orphaned_provider_limit_holds(
    db: &LocalDb,
    now: i64,
) -> Result<u64, String> {
    let orphaned = db
        .query_opt_i64(
            format!("SELECT 1 FROM provider_limit_holds WHERE {ORPHANED_HOLD} LIMIT 1"),
            (),
        )
        .await
        .map_err(|error| error.to_string())?;
    if orphaned.is_none() {
        return Ok(0);
    }
    retire_holds_where(db, "superseded", ORPHANED_HOLD, now).await
}

async fn retire_holds_where(
    db: &LocalDb,
    state: &'static str,
    predicate: &'static str,
    now: i64,
) -> Result<u64, String> {
    db.write(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!(
                        "UPDATE provider_limit_holds SET state=?2, updated_at=?1 WHERE {predicate} RETURNING job_id"
                    ),
                    params![now, state],
                )
                .await?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next().await? {
                jobs.push(row.text(0)?);
            }
            drop(rows);
            for job in &jobs {
                store_no_hold(conn, job).await?;
            }
            Ok(jobs.len() as u64)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn load_active_provider_limit_holds(
    db: &LocalDb,
) -> Result<Vec<ProviderLimitHold>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM provider_limit_holds WHERE state='active'"),
        (),
        from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_provider_hold(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<ProviderLimitHold>, String> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM provider_limit_holds
              WHERE job_id = ?1 AND state = 'active' AND boundary_source <> 'queue'
              ORDER BY created_at DESC LIMIT 1"
        ),
        (job_id.to_string(),),
        from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn cancel_provider_limit_holds_for_job(db: &LocalDb, job_id: &str) -> Result<(), String> {
    let job_id = job_id.to_string();
    db.write(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let cancelled = conn
                .execute(
                    "UPDATE provider_limit_holds SET state='cancelled', updated_at=?1 WHERE job_id=?2 AND state='active'",
                    params![chrono::Utc::now().timestamp(), job_id.as_str()],
                )
                .await?;
            if cancelled > 0 {
                store_no_hold(conn, &job_id).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn cancel_provider_limit_holds_for_jobs_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_ids_json: &str,
    now: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "UPDATE provider_limit_holds SET state='cancelled', updated_at=?1
              WHERE job_id IN (SELECT value FROM json_each(?2)) AND state='active'
             RETURNING job_id",
            params![now, job_ids_json],
        )
        .await?;
    let mut held = Vec::new();
    while let Some(row) = rows.next().await? {
        let job: String = row.text(0)?;
        if !held.contains(&job) {
            held.push(job);
        }
    }
    drop(rows);
    for job in &held {
        store_no_hold(conn, job).await?;
    }
    Ok(())
}

pub(crate) async fn cancel_stale_queue_yield(
    db: &LocalDb,
    hold_id: &str,
    now: i64,
) -> Result<(), String> {
    let hold_id = hold_id.to_owned();
    db.write(move |conn| {
        let hold_id = hold_id.clone();
        Box::pin(async move { set_state_conn(conn, &hold_id, "superseded", now).await })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn set_state_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
    state: &str,
    now: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "UPDATE provider_limit_holds SET state=?1, updated_at=?2 WHERE id=?3 AND state='active'
             RETURNING job_id",
            params![state, now, id],
        )
        .await?;
    let retired = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    if let Some(job) = retired {
        store_no_hold(conn, &job).await?;
    }
    Ok(())
}

async fn job_ineligible_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT j.status, i.merged_at, COALESCE(i.closed_at, i.done_at), th.status
             FROM jobs j
             LEFT JOIN executions e ON e.id=j.execution_id
             LEFT JOIN issues i ON i.id=COALESCE(j.issue_id,e.issue_id)
             LEFT JOIN threads th ON th.id=j.thread_id
             WHERE j.id=?1",
            (job_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(true);
    };
    Ok(row.text(0)? == "cancelled"
        || row.opt_i64(1)?.is_some()
        || row.opt_i64(2)?.is_some()
        || row.opt_text(3)?.is_some_and(|status| status != "active"))
}

async fn store_active_standing(
    conn: &cairn_core_base::storage::TrackedConnection,
    hold: &ProviderLimitHold,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
    let standing = HoldStanding::of_active(
        &hold.boundary_source,
        hold.retry_not_before,
        hold.resume_gate.as_deref(),
    );
    let _ = set_hold_standing(conn, &hold.job_id, standing).await?;
    Ok(())
}

async fn store_no_hold(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
    let _ = set_hold_standing(conn, job_id, HoldStanding::None).await?;
    Ok(())
}

async fn store_returned_standing(
    conn: &cairn_core_base::storage::TrackedConnection,
    mut rows: cairn_core_base::storage::TrackedRows,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
    let mut left = Vec::new();
    while let Some(row) = rows.next().await? {
        left.push((
            row.text(0)?,
            row.text(1)?,
            row.opt_i64(2)?,
            row.opt_text(3)?,
        ));
    }
    drop(rows);
    for (job, source, retry, gate) in left {
        let _ = set_hold_standing(
            conn,
            &job,
            HoldStanding::of_active(&source, retry, gate.as_deref()),
        )
        .await?;
    }
    Ok(())
}

async fn claim(
    db: &LocalDb,
    id: &str,
    now: i64,
    forced: bool,
) -> Result<Option<(ProviderLimitHold, String, String)>, String> {
    let id = id.to_string();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let Some(hold) = load_conn(conn, &id).await? else { return Ok(None) };
            let ready = if forced { hold.releasable() || hold.allows_agy_quota_rollover() } else { hold.due_at(now).is_some() };
            if !ready || hold.launch_backoff_until().is_some_and(|at| at > now) { return Ok(None) }
            let Some(turn_id) = hold.turn_id.clone() else { return Ok(None) };
            let mut rows = conn.query(
                "SELECT t.session_id FROM jobs j JOIN turns t ON t.id=j.current_turn_id
                 WHERE j.id=?1 AND t.id=?2 AND t.state='yielded' AND t.yield_reason='provider_limit'",
                params![hold.job_id.as_str(), turn_id.as_str()],
            ).await?;
            let Some(row) = rows.next().await? else {
                drop(rows);
                set_state_conn(conn, &id, "superseded", now).await?;
                return Ok(None)
            };
            let session_id = row.text(0)?;
            drop(rows);
            if job_ineligible_conn(conn, &hold.job_id).await? {
                set_state_conn(conn, &id, "cancelled", now).await?;
                return Ok(None);
            }
            if crate::execution::canonical::fence_for_job_conn(conn, &hold.job_id).await?.is_superseded() {
                set_state_conn(conn, &id, "superseded", now).await?;
                return Ok(None);
            }
            let successor = ids::mint_child(&hold.job_id);
            conn.execute(
                "INSERT INTO turns (id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
                 SELECT ?1,?2,?3,COALESCE(MAX(sequence),0)+1,?4,'pending','wait_resolved',?5,?5 FROM turns WHERE session_id=?2",
                params![successor.as_str(), session_id.as_str(), hold.job_id.as_str(), turn_id.as_str(), now],
            ).await?;
            let changed = conn.execute(
                "UPDATE jobs SET current_turn_id=?1, updated_at=?2 WHERE id=?3 AND current_turn_id=?4",
                params![successor.as_str(), now, hold.job_id.as_str(), turn_id.as_str()],
            ).await?;
            if changed != 1 {
                return Err(DbError::internal("provider hold lost its head during claim".to_string()));
            }
            let _ = cairn_db::stored_status::notifications::turn_started(
                conn,
                &hold.job_id,
                &successor,
                now,
            )
            .await?;
            conn.execute(
                "UPDATE provider_limit_holds SET state='resolved', resolved_at=?1, updated_at=?1 WHERE id=?2",
                params![now, id],
            ).await?;
            store_no_hold(conn, &hold.job_id).await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Running,
                now,
            )
            .await?;
            Ok(Some((hold, successor, session_id)))
        })
    }).await.map_err(|error| error.to_string())
}

async fn claim_supply_hold(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    let hold = hold.clone();
    db.write(move |conn| {
        let hold = hold.clone();
        Box::pin(async move {
            let Some(current) = load_conn(conn, &hold.id).await? else { return Ok(false) };
            if !current.releasable() || current.launch_backoff_until().is_some_and(|at| at > now) { return Ok(false) }
            let waits = match hold.kind {
                HoldKind::Launch => {
                    "SELECT 1 FROM jobs WHERE id=?1 AND status='pending' AND ?2 IS NULL"
                }
                _ => "SELECT 1 FROM jobs WHERE id=?1 AND current_turn_id=?2",
            };
            let mut rows = conn
                .query(waits, params![hold.job_id.as_str(), hold.turn_id.as_deref().filter(|_| hold.kind == HoldKind::Resume)])
                .await?;
            let still = rows.next().await?.is_some();
            drop(rows);
            if !still {
                set_state_conn(conn, &hold.id, "superseded", now).await?;
                return Ok(false);
            }
            if job_ineligible_conn(conn, &hold.job_id).await? {
                set_state_conn(conn, &hold.id, "cancelled", now).await?;
                return Ok(false);
            }
            if crate::execution::canonical::fence_for_job_conn(conn, &hold.job_id).await?.is_superseded() {
                set_state_conn(conn, &hold.id, "superseded", now).await?;
                return Ok(false);
            }
            conn.execute(
                "UPDATE provider_limit_holds SET state='resolved', resolved_at=?1, updated_at=?1 WHERE id=?2 AND state='active'",
                params![now, hold.id.as_str()],
            )
            .await?;
            store_no_hold(conn, &hold.job_id).await?;
            Ok(true)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn restore_after_launch_failure(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    successor: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let hold = hold.clone();
    let successor = successor.to_string();
    let error = error.to_owned();
    db.write(move |conn| {
        let hold = hold.clone();
        let successor = successor.clone();
        let error = error.clone();
        Box::pin(async move {
            let Some(turn_id) = hold.turn_id.clone() else { return Ok(false) };
            let changed = conn.execute(
                "UPDATE turns SET state='cancelled', end_reason='launch_refused', failure_reason=?6,
                        ended_at=?1, updated_at=?1, predecessor_id=NULL
                 WHERE id=?2 AND (state='pending' OR (state='cancelled' AND end_reason='launch_refused'))
                   AND id=(SELECT current_turn_id FROM jobs WHERE id=?3)
                   AND EXISTS (SELECT 1 FROM turns WHERE id=?4 AND state='yielded' AND yield_reason='provider_limit')
                   AND EXISTS (SELECT 1 FROM provider_limit_holds WHERE id=?5 AND state='resolved')",
                params![now, successor.as_str(), hold.job_id.as_str(), turn_id.as_str(), hold.id.as_str(), error.as_str()],
            ).await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            if changed == 0 { return Ok(false) }
            let restored = conn.execute(
                "UPDATE jobs SET current_turn_id=?1, updated_at=?2 WHERE id=?3 AND current_turn_id=?4",
                params![turn_id.as_str(), now, hold.job_id.as_str(), successor.as_str()],
            ).await?;
            {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, &successor, stored::FailureOwner::Operator).await?;
                if restored > 0 {
                    let _ = stored::current_turn_moved(conn, &hold.job_id, Some(&turn_id)).await?;
                }
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            restore_failed_hold_conn(conn, &hold.id, now, &error).await?;
            Ok(true)
        })
    }).await.map_err(|error| error.to_string())
}

async fn restore_failed_hold_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    error: &str,
) -> DbResult<()> {
    let mut rows = conn.query(
        "SELECT s.status,s.terminal_reason,j.current_session_id,s.id FROM provider_limit_holds h
         JOIN jobs j ON j.id=h.job_id LEFT JOIN sessions s ON s.id=j.current_session_id WHERE h.id=?1",
        params![hold_id],
    ).await?;
    let terminal_session = if let Some(row) = rows.next().await? {
        let status = row.opt_text(0)?;
        let reason = row.opt_text(1)?;
        if row.opt_text(2)?.is_some() && row.opt_text(3)?.is_none() {
            Some("the current session is missing".to_string())
        } else if status.as_deref() == Some("failed")
            || (status.as_deref() == Some("closed")
                && reason.as_deref()
                    != Some(crate::orchestrator::lifecycle::ALREADY_TERMINAL_RECONCILED_REASON))
        {
            Some(format!(
                "the current session is {} ({})",
                status.unwrap_or_default(),
                reason.as_deref().unwrap_or("no terminal reason recorded")
            ))
        } else {
            None
        }
    } else {
        None
    };
    drop(rows);
    let permanent = terminal_session.is_some();
    let cause = match terminal_session {
        Some(reason) => format!("{error}; {reason}"),
        None => error.to_string(),
    };
    let failure = serde_json::json!({"at":now,"cause":cause,"retryable":!permanent}).to_string();
    let rows = conn
        .query(
            "UPDATE provider_limit_holds SET state='active',resolved_at=NULL,
               launch_attempts=launch_attempts+1,retry_not_before=?2,
               resume_gate=CASE WHEN ?3 THEN COALESCE(resume_gate,?4) ELSE resume_gate END,
               launch_failures_json=json_insert(launch_failures_json,'$[#]',json(?5)),updated_at=?6
             WHERE id=?1 AND state='resolved'
             RETURNING job_id, boundary_source, retry_not_before, resume_gate",
            params![
                hold_id,
                now.saturating_add(300),
                permanent,
                RESUME_GATE_LAUNCH_FAILED,
                failure,
                now
            ],
        )
        .await?;
    store_returned_standing(conn, rows).await
}

pub(crate) async fn restore_resume_hold_after_launch_failure(
    _orch: &Orchestrator,
    db: &LocalDb,
    hold_id: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let hold_id = hold_id.to_owned();
    let error = error.to_owned();
    db.write(move |conn| {
        let hold_id = hold_id.clone();
        let error = error.clone();
        Box::pin(async move { restore_resume_claim_conn(conn, &hold_id, now, &error).await })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn restore_resume_claim_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    error: &str,
) -> DbResult<bool> {
    restore_resume_claim_inner(conn, hold_id, now, error).await
}

async fn restore_resume_claim_inner(
    conn: &cairn_core_base::storage::TrackedConnection,
    hold_id: &str,
    now: i64,
    error: &str,
) -> DbResult<bool> {
    let Some(hold) = load_conn(conn, hold_id).await? else {
        return Ok(false);
    };
    if hold.kind != HoldKind::Resume || hold.state != "resolved" {
        return Ok(false);
    }
    if job_ineligible_conn(conn, &hold.job_id).await?
        || crate::execution::canonical::fence_for_job_conn(conn, &hold.job_id)
            .await?
            .is_superseded()
    {
        return Ok(false);
    }
    let mut active = conn
        .query(
            "SELECT id FROM provider_limit_holds WHERE job_id=?1 AND state='active' AND id<>?2",
            params![hold.job_id.as_str(), hold_id],
        )
        .await?;
    let active_id = active.next().await?.map(|row| row.text(0)).transpose()?;
    drop(active);
    if let Some(active_id) = active_id {
        let failure = serde_json::json!({"at":now,"cause":error,"retryable":true}).to_string();
        let carried = conn.query(
            "UPDATE provider_limit_holds SET resume_json=COALESCE(resume_json,?2),
               boundary_source=CASE WHEN ?3 AND COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN ?4 ELSE boundary_source END,
               created_at=CASE WHEN ?3 AND COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN ?5 ELSE created_at END,
               retry_not_before=CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN MAX(COALESCE(retry_not_before,0),?6) ELSE retry_not_before END,
               launch_attempts=launch_attempts+CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN 1 ELSE 0 END,
               launch_failures_json=CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN json_insert(launch_failures_json,'$[#]',json(?7)) ELSE launch_failures_json END,
               updated_at=CASE WHEN COALESCE(json_extract(resume_json,'$.cause'),'system') NOT IN ('addressed','operator') THEN ?8 ELSE updated_at END
             WHERE id=?1
             RETURNING job_id, boundary_source, retry_not_before, resume_gate",
            params![
                active_id,
                hold.resume_json.as_deref(),
                hold.is_queue_held(),
                hold.boundary_source.as_str(),
                hold.created_at,
                now.saturating_add(300),
                failure.as_str(),
                now,
            ],
        )
        .await?;
        store_returned_standing(conn, carried).await?;
        conn.execute(
            "UPDATE provider_limit_holds SET state='superseded',launch_attempts=launch_attempts+1,
               launch_failures_json=json_insert(launch_failures_json,'$[#]',json(?2)),updated_at=?3 WHERE id=?1 AND state='resolved'",
            params![hold_id,failure,now],
        ).await?;
        return Ok(true);
    }
    let Some(original) = hold.turn_id.as_deref() else {
        return Ok(false);
    };
    let mut heads = conn
        .query(
            "SELECT t.id,t.predecessor_id,t.state,t.end_reason FROM jobs j
           JOIN turns t ON t.id=j.current_turn_id WHERE j.id=?1",
            params![hold.job_id.as_str()],
        )
        .await?;
    let Some(head) = heads.next().await? else {
        return Ok(false);
    };
    let current = head.text(0)?;
    let predecessor = head.opt_text(1)?;
    let state = head.text(2)?;
    let end_reason = head.opt_text(3)?;
    drop(heads);
    let durable_wait = hold
        .resume_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .and_then(|value| {
            value
                .get("durable_wait")
                .and_then(|id| id.as_str())
                .map(str::to_owned)
        });
    if let Some(wait_id) = durable_wait.as_deref() {
        let mut waits = conn
            .query(
                "SELECT state,successor_turn_id FROM agent_waits WHERE id=?1",
                params![wait_id],
            )
            .await?;
        let wait = waits
            .next()
            .await?
            .map(|row| Ok::<_, DbError>((row.text(0)?, row.opt_text(1)?)))
            .transpose()?;
        drop(waits);
        if let Some((wait_state, successor)) = wait {
            if wait_state == "cancelled" {
                return Ok(false);
            }
            if wait_state == "resolved" {
                if successor.as_deref() != Some(current.as_str())
                    || !(state == "pending"
                        || (state == "cancelled"
                            && end_reason.as_deref() == Some("launch_refused")))
                {
                    return Ok(false);
                }
                let revived = conn.execute("UPDATE agent_waits SET state='resolving',resolved_at=NULL WHERE id=?1 AND state='resolved'", params![wait_id]).await?;
                if revived > 0 {
                    let _ =
                        cairn_db::stored_status::jobs::add_open_cairn_waits(conn, &hold.job_id, 1)
                            .await?;
                }
            }
        }
    }
    let mut resting_head = original.to_owned();
    if current == original && (state == "running" || (state == "pending" && durable_wait.is_none()))
    {
        return Ok(false);
    }
    if current != original {
        if predecessor.as_deref() != Some(original)
            || !(state == "pending"
                || (state == "cancelled" && end_reason.as_deref() == Some("launch_refused")))
        {
            return Ok(false);
        }
        crate::orchestrator::attention_push::revert_turn_deliveries_conn(
            conn,
            &current,
            crate::orchestrator::attention_push::TurnDelivery::NeverSent,
        )
        .await?;
        conn.execute(
            "UPDATE runs SET status='exited',exit_reason='launch_superseded',exited_at=?2,updated_at=?2
              WHERE id=(SELECT run_id FROM turns WHERE id=?1) AND status='starting' AND started_at IS NULL",
            params![current.as_str(),now],
        ).await?;
        if let Some(wait_id) = durable_wait {
            let changed = conn
                .execute(
                    "UPDATE turns SET state='pending',end_reason=NULL,ended_at=NULL,updated_at=?2
                  WHERE id=?1 AND EXISTS (SELECT 1 FROM agent_waits
                    WHERE id=?3 AND state='resolving' AND successor_turn_id=?1)",
                    params![current.as_str(), now, wait_id],
                )
                .await?;
            if changed == 0 {
                return Ok(false);
            }
            let _ = cairn_db::stored_status::notifications::turn_state_written(
                conn,
                &current,
                cairn_db::stored_status::notifications::FailureOwner::Operator,
            )
            .await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Running,
                now,
            )
            .await?;
            resting_head = current;
        } else {
            conn.execute(
                "UPDATE turns SET state='cancelled',end_reason='launch_refused',ended_at=?2,
                   updated_at=?2,predecessor_id=NULL,failure_reason=?3 WHERE id=?1",
                params![current.as_str(), now, error],
            )
            .await?;
            let restored = conn.execute(
                "UPDATE jobs SET current_turn_id=?2,updated_at=?3 WHERE id=?1 AND current_turn_id=?4",
                params![hold.job_id.as_str(),original,now,current.as_str()],
            ).await?;
            {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, &current, stored::FailureOwner::Operator)
                    .await?;
                if restored > 0 {
                    let _ = stored::current_turn_moved(conn, &hold.job_id, Some(original)).await?;
                }
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &hold.job_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
        }
    }
    conn.execute(
        "UPDATE provider_limit_holds SET turn_id=?2 WHERE id=?1 AND state='resolved'",
        params![hold_id, resting_head],
    )
    .await?;
    restore_failed_hold_conn(conn, hold_id, now, error).await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(true)
}

pub(crate) async fn restore_provider_hold_after_admission_failure(
    db: &LocalDb,
    successor: &str,
    now: i64,
    error: &str,
) -> Result<bool, String> {
    let successor_id = successor.to_string();
    let hold = db.read(move |conn| {
        let successor_id = successor_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT h.id FROM provider_limit_holds h
                 JOIN turns t ON t.job_id=h.job_id AND (t.predecessor_id=h.turn_id OR
                   (h.kind='resume' AND t.id=h.turn_id AND EXISTS (
                     SELECT 1 FROM agent_waits aw WHERE aw.job_id=h.job_id AND aw.successor_turn_id=t.id
                       AND aw.id=json_extract(h.resume_json,'$.durable_wait'))))
                 WHERE t.id=?1 AND h.state='resolved'
                   AND ((h.kind='yield' AND t.start_reason='wait_resolved') OR h.kind='resume')
                   AND (t.state='pending' OR (t.state='cancelled' AND t.end_reason='launch_refused'))
                 ORDER BY h.created_at DESC LIMIT 1",
                (successor_id.as_str(),),
            ).await?;
            let id = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            match id {
                Some(id) => load_conn(conn, &id).await,
                None => Ok(None),
            }
        })
    }).await.map_err(|error| error.to_string())?;
    let Some(hold) = hold else { return Ok(false) };
    if hold.kind == HoldKind::Resume {
        // WHY: The caller's launch lock prevents a successor from launching during restore.
        let (hold_id, job_id, successor) =
            (hold.id.clone(), hold.job_id.clone(), successor.to_owned());
        let error = error.to_owned();
        db.write(move |conn| {
            let error = error.clone();
            let (hold_id, job_id, successor) = (hold_id.clone(), job_id.clone(), successor.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM jobs WHERE id=?1 AND current_turn_id=?2",
                        params![job_id, successor],
                    )
                    .await?;
                let ours = rows.next().await?.is_some();
                drop(rows);
                if ours {
                    restore_resume_claim_conn(conn, &hold_id, now, &error).await?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())?;
        return Ok(true);
    }
    restore_after_launch_failure(db, &hold, successor, now, error).await?;
    Ok(true)
}

async fn rearm(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    at: Option<i64>,
    account: Option<String>,
    reason: Option<String>,
    now: i64,
) -> Result<(), String> {
    log::info!(
        "{} hold {} came due with nothing able to serve it; re-armed to {at:?}",
        hold.kind.as_str(),
        hold.id
    );
    let id = hold.id.clone();
    let supply = hold.kind.is_supply();
    let queue_held = hold.is_queue_held();
    db.write(move |conn| {
        let id = id.clone();
        let account = account.clone();
        let reason = reason.clone();
        Box::pin(async move {
            let source = if !supply && !queue_held {
                None
            } else if at.is_some() {
                Some("supply_reset")
            } else {
                Some("recheck")
            };
            let rows = conn
                .query(
                    "UPDATE provider_limit_holds SET retry_not_before=?1, boundary_account_id=?2,
                       boundary_source=COALESCE(?5, boundary_source),
                       observed_text=COALESCE(?6, observed_text), updated_at=?3
                     WHERE id=?4 AND state='active'
                     RETURNING job_id, boundary_source, retry_not_before, resume_gate",
                    params![at, account, now, id.as_str(), source, reason],
                )
                .await?;
            store_returned_standing(conn, rows).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn agy_source_refused(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    project_id: Option<&str>,
    model: Option<&str>,
    source: &str,
    now: i64,
) -> bool {
    if hold.account_id.as_deref() != Some(source) {
        return false;
    }
    if hold.boundary_account_id.as_deref() == Some(source)
        && hold.retry_not_before.is_some_and(|at| at > now)
    {
        return true;
    }
    if hold.resume_gate.as_deref() != Some(RESUME_GATE_UNDECLARED_RESET) {
        return false;
    }
    !orch.get_credential_store().is_some_and(|store| {
        store.routed_account_is_available(
            crate::credentials::RoutedProvider::Agy,
            project_id,
            source,
            model,
            now,
        ) && store.accounts.iter().any(|account| {
            account.id == source
                && account
                    .health
                    .as_ref()
                    .is_some_and(|health| newer_positive_quota(health, hold.created_at, model, now))
        })
    })
}

fn newer_positive_quota(
    health: &crate::credentials::ProviderAccountHealth,
    refused_at: i64,
    model: Option<&str>,
    now: i64,
) -> bool {
    let Some(measured_at) = health.windows_captured_at.filter(|at| *at > refused_at) else {
        return false;
    };
    let mut windows = health
        .windows
        .iter()
        .filter(|window| window.is_live_at(measured_at, now) && window.matches_model(model))
        .peekable();
    windows.peek().is_some()
        && windows
            .all(|window| window.remaining_percent.is_finite() && window.remaining_percent > 0.0)
}

pub(crate) async fn agy_successor_source_refused(
    orch: &Orchestrator,
    db: &LocalDb,
    turn: &str,
    project_id: Option<&str>,
    model: Option<&str>,
    source: &str,
    now: i64,
) -> Result<bool, String> {
    let hold = db
        .query_opt(
            format!(
                "SELECT {COLUMNS} FROM provider_limit_holds
                 WHERE turn_id=(SELECT predecessor_id FROM turns WHERE id=?1)
                   AND state='resolved' AND kind='yield' AND backend='agy'
                   AND account_id=?2
                 ORDER BY resolved_at DESC LIMIT 1"
            ),
            (turn.to_owned(), source.to_owned()),
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(hold.is_some_and(|hold| agy_source_refused(orch, &hold, project_id, model, source, now)))
}

async fn hold_can_launch(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    if let Some((thread, key)) = hold.subject.as_deref().and_then(|subject| {
        subject
            .strip_prefix(crate::backends::codex::THREAD_OWNERSHIP_HOLD_PREFIX)?
            .split_once('/')
    }) {
        if !orch.codex_pool.can_place_resume(key, thread) {
            rearm(
                db,
                hold,
                Some(now + crate::backends::codex::pool::SWEEP_INTERVAL.as_secs() as i64),
                None,
                None,
                now,
            )
            .await?;
            return Ok(false);
        }
        return Ok(true);
    }
    if hold.kind == HoldKind::Launch {
        let probe_orch = orch.clone();
        let job = hold.job_id.clone();
        let probe = tokio::task::spawn_blocking(move || {
            crate::execution::jobs::probe_launch(&probe_orch, &job)
        })
        .await
        .map_err(|error| format!("supply probe for hold {} failed: {error}", hold.id))??;
        return match probe.supply {
            None if match probe.backend.as_deref() {
                Some(backend) => provider_left_empty(orch, db, hold, backend).await?,
                None => false,
            } =>
            {
                rearm(db, hold, None, None, None, now).await?;
                Ok(false)
            }
            None => Ok(true),
            Some(refusal) => {
                rearm(
                    db,
                    hold,
                    refusal.retry_at,
                    refusal.retry_account,
                    Some(refusal.reason),
                    now,
                )
                .await?;
                Ok(false)
            }
        };
    }
    use crate::credentials::{RoutedAvailability, RoutedProvider};
    let Some(provider) = RoutedProvider::for_backend(&hold.backend) else {
        return Ok(true);
    };
    if provider != RoutedProvider::Agy && provider_left_empty(orch, db, hold, &hold.backend).await?
    {
        rearm(db, hold, None, None, None, now).await?;
        return Ok(false);
    }
    if let Some(reason) =
        crate::orchestrator::models::managed_cli_backend(&hold.backend).and_then(|cli| {
            cli.tool(&orch.models_runtime().managed)
                .integration_update_reason()
        })
    {
        let reset = hold.retry_not_before.filter(|at| {
            *at > now || (provider == RoutedProvider::Agy && hold.kind == HoldKind::Yield)
        });
        let boundary = reset.and(hold.boundary_account_id.clone());
        rearm(db, hold, reset, boundary, Some(reason), now).await?;
        return Ok(false);
    }
    let job = hold.job_id.clone();
    let Some((project_id, model, pinned, conversation)) = db
        .query_opt(
            "SELECT COALESCE(j.project_id, i.project_id), j.model, s.account_id, s.backend_id FROM jobs j
               LEFT JOIN issues i ON i.id = j.issue_id
               LEFT JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            (job,),
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(true);
    };
    let snapshot =
        crate::orchestrator::session::snapshot_account_override_for_job(orch, &hold.job_id)?;
    if provider == RoutedProvider::Agy {
        let policy = crate::orchestrator::session::AccountPolicy::resolve(
            orch,
            provider,
            project_id.as_deref(),
            snapshot.as_deref(),
        );
        let legacy = pinned.is_none() && conversation.is_some_and(|id| !id.is_empty());
        if pinned.is_some() || legacy {
            let source_refused = pinned.as_deref().is_some_and(|source| {
                agy_source_refused(
                    orch,
                    hold,
                    project_id.as_deref(),
                    model.as_deref(),
                    source,
                    now,
                )
            });
            use crate::orchestrator::session::{agy_residence, AgyResidence};
            match agy_residence(
                orch,
                &hold.job_id,
                project_id.as_deref(),
                model.as_deref(),
                pinned.as_deref(),
                source_refused,
                now,
            )? {
                AgyResidence::Resume if legacy && hold.kind == HoldKind::Yield => {
                    return Ok(
                        hold.is_queue_held() || hold.retry_not_before.is_some_and(|at| at <= now)
                    );
                }
                AgyResidence::Resume | AgyResidence::Replace(_) => return Ok(true),
                AgyResidence::Wait => {
                    let future = hold.retry_not_before.filter(|at| *at > now);
                    if hold.is_queue_held() || future.is_none() {
                        let boundary = future.and(hold.boundary_account_id.clone());
                        rearm(db, hold, future, boundary, None, now).await?;
                    }
                    return Ok(false);
                }
            }
        }
        let account = policy.explicit_id();
        let availability = orch.routed_availability(
            provider,
            project_id.as_deref(),
            account,
            model.as_deref(),
            now,
        );
        match availability {
            RoutedAvailability::Now(id)
                if !(hold.retry_not_before.is_some_and(|at| at > now)
                    && hold.boundary_account_id.as_deref() == Some(id.as_str())) =>
            {
                return Ok(true)
            }
            RoutedAvailability::At(at, id) if at > now => {
                rearm(db, hold, Some(at), Some(id), None, now).await?;
            }
            _ if hold.retry_not_before.is_none_or(|at| at <= now) => {
                rearm(db, hold, None, None, None, now).await?;
            }
            _ => {}
        }
        return Ok(false);
    }
    if crate::orchestrator::session::routed_session_can_launch(
        orch,
        provider,
        pinned.as_deref(),
        project_id.as_deref(),
        model.as_deref(),
        snapshot.as_deref(),
    ) {
        return Ok(true);
    }
    let policy = crate::orchestrator::session::AccountPolicy::resolve(
        orch,
        provider,
        project_id.as_deref(),
        snapshot.as_deref(),
    );
    let (at, account) = match orch.routed_availability(
        provider,
        project_id.as_deref(),
        policy.explicit_id(),
        model.as_deref(),
        now,
    ) {
        RoutedAvailability::Now(_) | RoutedAvailability::NoCandidates => return Ok(true),
        RoutedAvailability::At(at, _) if at <= now => return Ok(true),
        RoutedAvailability::At(at, account) => (Some(at), Some(account)),
        RoutedAvailability::Unknown => (None, None),
    };
    let account = account.filter(|account| hold.account_id.as_deref() != Some(account.as_str()));
    rearm(db, hold, at, account, None, now).await?;
    Ok(false)
}

async fn provider_left_empty(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    backend: &str,
) -> Result<bool, String> {
    let Some(provider) = crate::credentials::RoutedProvider::for_backend(backend) else {
        return Ok(false);
    };
    let store = orch.get_credential_store();
    let project_id = db
        .query_opt(
            "SELECT COALESCE(j.project_id, i.project_id) FROM jobs j
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE j.id = ?1",
            (hold.job_id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    let snapshot =
        crate::orchestrator::session::snapshot_account_override_for_job(orch, &hold.job_id)?;
    let policy = crate::orchestrator::session::AccountPolicy::resolve(
        orch,
        provider,
        project_id.as_deref(),
        snapshot.as_deref(),
    );
    Ok(
        crate::orchestrator::session::provider_has_no_account_in_scope(
            store.as_ref(),
            provider,
            project_id.as_deref(),
            policy.explicit_id(),
        ),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trigger {
    Timer,
    SupplyChanged,
    Queue,
    ProviderAnswered,
}

impl Trigger {
    fn label(self, hold: &ProviderLimitHold) -> &'static str {
        match self {
            Self::SupplyChanged => "supply_changed",
            Self::Queue => "queue",
            Self::ProviderAnswered => "provider_answered",
            Self::Timer if hold.retry_not_before.is_some() => "reset",
            Self::Timer => "recheck",
        }
    }
}

pub async fn resolve_provider_limit_hold(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    resolve(orch, hold, now, Trigger::Timer).await
}

pub async fn release_on_supply_change(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    resolve(orch, hold, now, Trigger::SupplyChanged).await
}

async fn resolve(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &hold.job_id)
        .await
        .map_err(|error| error.to_string())?;
    if !owns_held_job(orch, &db, &hold.job_id).await? {
        return Ok(false);
    }
    let ready = match trigger {
        Trigger::Timer => hold.due_at(now).is_some(),
        Trigger::SupplyChanged | Trigger::Queue => {
            (hold.releasable() || hold.allows_agy_quota_rollover()) && !hold.is_provider_outage()
        }
        Trigger::ProviderAnswered => hold.is_provider_outage() && hold.state == "active",
    };
    if !ready || hold.launch_backoff_until().is_some_and(|at| at > now) {
        return Ok(false);
    }
    if crate::execution::canonical::job_refusal(&db, &hold.job_id).is_some() {
        let id = hold.id.clone();
        db.write(move |conn| {
            let id = id.clone();
            Box::pin(async move { set_state_conn(conn, &id, "superseded", now).await })
        })
        .await
        .map_err(|error| error.to_string())?;
        return Ok(false);
    }
    if hold.kind == HoldKind::Yield
        && hold.is_queue_held()
        && queue_yield_in_handoff(orch, &db, hold).await?
    {
        return Ok(false);
    }
    if hold.is_provider_outage() {
        if trigger == Trigger::Timer && older_outage_hold(&db, hold).await? {
            rearm(&db, hold, None, None, None, now).await?;
            return Ok(false);
        }
    } else if !hold_can_launch(orch, &db, hold, now).await? {
        return Ok(false);
    }
    if queue_job_refusal(orch, &db, &hold.job_id).await?.is_some() {
        hold_on_queue(&db, hold, QUEUED, now).await?;
        return Ok(false);
    }
    match hold.kind {
        HoldKind::Yield => resolve_yield(orch, &db, hold, now, trigger).await,
        HoldKind::Launch | HoldKind::Resume => {
            resolve_supply_hold(orch, &db, hold, now, trigger).await
        }
    }
}

async fn hold_on_queue(
    db: &LocalDb,
    hold: &ProviderLimitHold,
    reason: &str,
    now: i64,
) -> Result<(), String> {
    if hold.is_queue_held() && hold.observed_text.as_deref() == Some(reason) {
        return Ok(());
    }
    let (id, job_id, reason) = (hold.id.clone(), hold.job_id.clone(), reason.to_string());
    db.write(move |conn| {
        let (id, job_id, reason) = (id.clone(), job_id.clone(), reason.clone());
        Box::pin(async move {
            let queued = conn
                .execute(
                    "UPDATE provider_limit_holds SET boundary_source='queue', retry_not_before=NULL,
                       boundary_account_id=NULL, observed_text=?2, updated_at=?3
                     WHERE id=?1 AND state='active'",
                    params![id.as_str(), reason.as_str(), now],
                )
                .await?;
            if queued > 0 {
                use cairn_db::stored_status::jobs::{set_hold_standing, HoldStanding};
                let _ = set_hold_standing(conn, &job_id, HoldStanding::Queue).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn resolve_yield(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    let Some((hold, successor, session)) =
        claim(db, &hold.id, now, trigger != Trigger::Timer).await?
    else {
        return Ok(false);
    };
    let note = if hold.boundary_source == "account_switch" {
        "Continuing the unfinished work on the replacement account."
    } else if trigger == Trigger::Queue {
        "The run queue admits this work again. Continuing the unfinished work."
    } else if trigger == Trigger::SupplyChanged {
        "An account can serve this work again. Continuing the unfinished work."
    } else {
        "The provider usage limit has reset. Continuing the unfinished work."
    };
    if let Some(run_id) = hold.run_id.as_deref() {
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            Some(&session),
            hold.turn_id.as_deref(),
            note,
            serde_json::json!({
                "provider": hold.backend,
                "kind": "provider_limit_resolved",
                "holdId": hold.id,
                "trigger": trigger.label(&hold),
            }),
        ) {
            log::warn!(
                "Failed to record provider hold resolution {}: {error}",
                hold.id
            );
        }
    }
    let result = crate::execution::jobs::continue_job_impl(
        crate::execution::jobs::WakeCause::System,
        orch,
        &hold.job_id,
        None,
        None,
        Some(ResumeContext {
            preclaimed_successor_turn_id: Some(successor.clone()),
            suppress_user_event: true,
            suppress_self_suspend_note: true,
            unwind_preclaimed_start_as: Some(crate::models::TurnEndReason::LaunchRefused),
            ..Default::default()
        }),
    );
    if let Err(error) = result {
        restore_after_launch_failure(db, &hold, &successor, now, &error).await?;
        crate::execution::advancement::recompute_job(orch, &hold.job_id)?;
        return Err(format!("Provider hold {} resume failed: {error}", hold.id));
    }
    Ok(true)
}

async fn resolve_supply_hold(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
    trigger: Trigger,
) -> Result<bool, String> {
    if !claim_supply_hold(db, hold, now).await? {
        return Ok(false);
    }
    if let Some(run_id) = hold.run_id.as_deref() {
        let note = match trigger {
            _ if hold.subject.as_deref().is_some_and(|subject| {
                subject.starts_with(crate::backends::codex::THREAD_OWNERSHIP_HOLD_PREFIX)
            }) =>
            {
                "The Codex thread is available to resume."
            }
            Trigger::SupplyChanged => "An account can serve this node again, so it resumes now.",
            Trigger::Queue => "The run queue admits this node again, so it resumes now.",
            Trigger::ProviderAnswered => "Its provider answers again, so this node resumes now.",
            Trigger::Timer if hold.is_provider_outage() => {
                "Cairn is trying this node again to see whether its provider answers."
            }
            Trigger::Timer if hold.retry_not_before.is_some() => {
                "The soonest usage reset has passed, so this node resumes now."
            }
            Trigger::Timer => "An account can serve this node again, so it resumes now.",
        };
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            None,
            hold.turn_id.as_deref(),
            note,
            serde_json::json!({
                "provider": hold.backend,
                "kind": "supply_hold_resolved",
                "holdId": hold.id,
                "holdKind": hold.kind.as_str(),
                "trigger": trigger.label(hold),
            }),
        ) {
            log::warn!(
                "Failed to record supply hold resolution {}: {error}",
                hold.id
            );
        }
    }
    let change = crate::notify::job_db_change_for_id(db, &hold.job_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    match hold.kind {
        HoldKind::Resume => {
            let resumed = if let Some(resume_json) = hold.resume_json.as_deref() {
                let wait_id = serde_json::from_str::<serde_json::Value>(resume_json)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("durable_wait")
                            .and_then(|id| id.as_str())
                            .map(str::to_owned)
                    });
                if let Some(wait_id) = wait_id {
                    crate::runs::durable_suspend::resume_queue_wait(orch, db, &wait_id, &hold.id)
                        .await
                } else {
                    crate::execution::jobs::resume_held_continuation(
                        orch,
                        &hold.job_id,
                        resume_json,
                        &hold.id,
                        crate::execution::jobs::WakeCause::System,
                    )
                    .map(|_| ())
                }
            } else {
                crate::execution::jobs::continue_job_impl(
                    crate::execution::jobs::WakeCause::System,
                    orch,
                    &hold.job_id,
                    None,
                    None,
                    Some(ResumeContext {
                        resolving_hold_id: Some(hold.id.clone()),
                        suppress_user_event: true,
                        ..Default::default()
                    }),
                )
                .map(|_| ())
            };
            if let Err(error) = resumed {
                let id = hold.id.clone();
                let failure = error.clone();
                db.write(move |conn| {
                    let id = id.clone();
                    let failure = failure.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT 1 FROM provider_limit_holds h JOIN jobs j ON j.id=h.job_id
                              WHERE h.id=?1 AND j.current_turn_id=h.turn_id",
                                params![id.as_str()],
                            )
                            .await?;
                        let unchanged = rows.next().await?.is_some();
                        drop(rows);
                        if unchanged {
                            restore_resume_claim_conn(conn, &id, now, &failure).await?;
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|restore| {
                    format!("resume failed: {error}; hold restoration failed: {restore}")
                })?;
                return Err(format!(
                    "Held continuation {} could not launch: {error}",
                    hold.id
                ));
            }
            Ok(true)
        }
        _ => {
            let execution = db
                .query_opt(
                    "SELECT execution_id FROM jobs WHERE id = ?1",
                    (hold.job_id.clone(),),
                    |row| row.opt_text(0),
                )
                .await
                .map_err(|error| error.to_string())?
                .flatten();
            let Some(execution) = execution else {
                return Ok(true);
            };
            let ready =
                crate::execution::advancement::advance_execution_with_actions(orch, &execution)
                    .await?;
            if !ready.is_empty() {
                let executor = orch
                    .executor
                    .get()
                    .ok_or_else(|| "no executor is configured".to_string())?;
                executor
                    .execute(
                        orch,
                        crate::effects::executor::Workload::AgentJobs {
                            jobs: ready,
                            cause: crate::execution::jobs::WakeCause::System,
                        },
                    )
                    .await?;
            }
            Ok(true)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hold() -> ProviderLimitHold {
        ProviderLimitHold {
            id: "stable-hold".into(),
            job_id: "j".into(),
            run_id: Some("r".into()),
            turn_id: Some("t".into()),
            kind: HoldKind::Yield,
            backend: "claude".into(),
            account_id: None,
            retry_not_before: Some(1000),
            boundary_source: "result_text".into(),
            observed_text: None,
            observed_count: 1,
            launch_attempts: 0,
            launch_failures_json: "[]".into(),
            state: "active".into(),
            created_at: 1,
            updated_at: 1,
            resolved_at: None,
            resume_gate: None,
            boundary_account_id: None,
            subject: None,
            resume_json: None,
        }
    }

    #[test]
    fn a_launch_backoff_is_not_immediately_due() {
        for source in ["result_text", "account_switch", "recheck"] {
            let mut hold = hold();
            hold.boundary_source = source.into();
            hold.launch_attempts = 1;
            hold.launch_failures_json = r#"[{"at":1100,"retryable":true}]"#.into();
            if source == "recheck" {
                hold.retry_not_before = None;
                hold.updated_at = 1;
            }
            let backoff = hold.launch_backoff_until().unwrap();
            assert!(
                hold.next_due_at().unwrap() >= backoff,
                "the timer must not wake while resolve refuses launch backoff"
            );
            assert_eq!(hold.due_at(backoff - 1), None);
        }
    }

    #[test]
    fn jitter_is_stable_bounded_and_a_gate_is_never_due() {
        let mut hold = hold();
        let due = hold.next_due_at().unwrap();
        assert!((1000..=1120).contains(&due));
        assert_eq!(hold.clone().next_due_at(), Some(due));
        assert_eq!(hold.due_at(due - 1), None);
        assert_eq!(hold.due_at(due), Some(due));
        hold.boundary_source = "account_switch".into();
        assert_eq!(
            hold.next_due_at(),
            Some(1000),
            "an account switch is not jittered"
        );
        hold.resume_gate = Some(RESUME_GATE_TOOL_IN_FLIGHT.into());
        assert_eq!(
            hold.due_at(i64::MAX),
            None,
            "a gated hold is never due, whatever its boundary"
        );
        assert!(!hold.releasable(), "nor released by a supply change");
        hold.resume_gate = Some(RESUME_GATE_LAUNCH_FAILED.into());
        assert_eq!(hold.due_at(i64::MAX), None);
    }

    #[test]
    fn a_hold_with_no_reset_rechecks_on_a_bounded_clock() {
        for kind in [HoldKind::Yield, HoldKind::Launch, HoldKind::Resume] {
            let mut hold = hold();
            hold.kind = kind;
            hold.retry_not_before = None;
            hold.boundary_source = "recheck".into();
            hold.updated_at = 5_000;
            assert_eq!(hold.next_due_at(), Some(5_000 + SUPPLY_RECHECK_SECS));
            assert_eq!(hold.due_at(5_000 + SUPPLY_RECHECK_SECS - 1), None);
            assert!(hold.releasable());
            hold.state = "resolved".into();
            assert_eq!(hold.next_due_at(), None);
            assert!(!hold.releasable());
        }
    }

    #[test]
    fn agy_holds_only_schedule_declared_resets() {
        for kind in [HoldKind::Yield, HoldKind::Launch, HoldKind::Resume] {
            let mut hold = hold();
            hold.backend = "agy".into();
            hold.kind = kind;
            hold.retry_not_before = None;
            assert_eq!(hold.next_due_at(), None);
            assert!(hold.releasable());
            hold.retry_not_before = Some(1000);
            assert!((1000..=1120).contains(&hold.next_due_at().unwrap()));
        }
    }

    const NOW: i64 = 10_000;

    async fn loaded(db: &LocalDb, id: &str) -> ProviderLimitHold {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move { load_conn(conn, &id).await })
        })
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_writers_store_the_activity_they_leave() {
        use crate::execution::queue::tests::{
            admit, assert_a_claim_spares, assert_activity, assert_job_facts, seed_project,
            seed_turn_job,
        };
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let db = orch.db.local.clone();
        seed_project(&db).await;
        seed_turn_job(&db, 1, "running", "running").await;
        assert_activity(&db, "e1", "active", "seeding").await;
        admit(&orch, "j1").await;
        let spares = |step: &'static str| assert_a_claim_spares(&orch, "e1", step);

        let armed = yield_and_arm_provider_limit_hold(
            &db,
            ProviderLimitObservation {
                job_id: "j1".into(),
                run_id: "r-j1".into(),
                turn_id: "t1".into(),
                backend: "claude".into(),
                account_id: None,
                retry_not_before: Some(NOW + 100),
                boundary_source: "rate_limit_event".into(),
                observed_text: None,
                resume_gate: None,
                boundary_account_id: None,
                now: NOW,
            },
        )
        .await
        .unwrap();
        assert_activity(&db, "e1", "active", "yield and arm").await;
        spares("with a timed provider hold armed").await;

        let (claimed, successor, _) = claim(&db, &armed.id, NOW, true).await.unwrap().unwrap();
        assert_activity(&db, "e1", "active", "claim (its successor is due)").await;
        spares("with the provider hold claimed").await;

        assert!(
            restore_after_launch_failure(&db, &claimed, &successor, NOW, "boom")
                .await
                .unwrap()
        );
        assert_activity(&db, "e1", "active", "restore after launch failure").await;
        spares("with the hold restored after a launch failure").await;

        hold_on_queue(&db, &loaded(&db, &armed.id).await, QUEUED, NOW)
            .await
            .unwrap();
        assert_activity(&db, "e1", "wanting", "hold on the queue").await;
        spares("with the release refused by the queue").await;

        rearm(&db, &loaded(&db, &armed.id).await, None, None, None, NOW)
            .await
            .unwrap();
        assert_job_facts(&db, "e1", "rearm with no reset").await;
        spares("with an ungated recheck armed").await;
        let queue_activity = db
            .read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
            .await
            .unwrap();
        assert_eq!(
            queue_activity.get("e1"),
            Some(&cairn_db::stored_status::jobs::Activity::Active),
            "an ungated recheck is still machine work even without a provider deadline"
        );

        let resume = arm_supply_hold(
            &db,
            SupplyRefusal {
                job_id: "j1".into(),
                kind: HoldKind::Resume,
                backend: "claude".into(),
                run_id: None,
                turn_id: Some("t1".into()),
                refusal: CapacityRefusal {
                    subject: "claude/opus".into(),
                    reason: "out of usage".into(),
                    retry_at: Some(NOW + 50),
                    retry_account: Some("acct".into()),
                },
                now: NOW,
            },
        )
        .await
        .unwrap();
        assert_eq!(loaded(&db, &armed.id).await.state, "superseded");
        assert_activity(&db, "e1", "active", "a supply hold supersedes the yield").await;
        spares("with a supply hold armed").await;

        assert!(claim_supply_hold(&db, &resume, NOW).await.unwrap());
        assert_job_facts(&db, "e1", "claim the supply hold").await;
        spares("with the supply hold claimed, before its successor owns the job").await;
        let claimed_activity = db
            .read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
            .await
            .unwrap();
        assert_eq!(
            claimed_activity.get("e1"),
            Some(&cairn_db::stored_status::jobs::Activity::Active),
            "the resolved claim still owes a successor"
        );

        let id = resume.id.clone();
        let restored = db
            .write(move |conn| {
                let id = id.clone();
                Box::pin(async move { restore_resume_claim_conn(conn, &id, NOW, "boom").await })
            })
            .await
            .unwrap();
        assert!(restored);
        assert_activity(&db, "e1", "active", "restore the resume claim").await;
        spares("with the resume claim restored").await;

        cancel_provider_limit_holds_for_job(&db, "j1")
            .await
            .unwrap();
        assert_activity(&db, "e1", "dormant", "cancel the job's holds").await;
    }

    #[cfg(target_os = "macos")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn agy_quota_hold_recovers_on_newer_positive_pinned_usage() {
        use crate::execution::queue::tests::{seed_project, seed_turn_job};
        use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
        use std::os::unix::fs::DirBuilderExt;

        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let db = orch.db.local.clone();
        seed_project(&db).await;
        seed_turn_job(&db, 1, "running", "running").await;

        let uuid = uuid::Uuid::new_v4();
        let source = format!("acc_{uuid}");
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(cairn_common::paths::agy_profile_home(uuid))
            .unwrap();
        let mut store =
            cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
        store
            .register_agy_profile(source.clone(), "pinned@example.test", None, NOW)
            .unwrap();
        let mut publish = |measured_at, remaining_percent| {
            store.accounts[0].health = Some(crate::credentials::ProviderAccountHealth {
                windows: vec![ProviderUsageWindow {
                    id: "weekly".into(),
                    label: "Week".into(),
                    scope: ProviderUsageScope::Weekly,
                    scope_target: None,
                    used_percent: 100.0 - remaining_percent,
                    remaining_percent,
                    resets_at: None,
                    reset_at_text: None,
                    window_duration_mins: None,
                }],
                blocked_until: None,
                blocked_until_declared: false,
                held: None,
                captured_at: measured_at,
                windows_captured_at: Some(measured_at),
            });
            orch.save_credential_store(store.clone()).unwrap();
        };
        publish(NOW, 50.0);
        orch.recover_agy_profiles().await.unwrap();
        db.execute(
            "UPDATE sessions SET backend='agy', account_id=?1 WHERE id='s-j1'",
            (source.clone(),),
        )
        .await
        .unwrap();
        db.execute_script("UPDATE jobs SET current_session_id='s-j1' WHERE id='j1'")
            .await
            .unwrap();

        let hold = yield_and_arm_provider_limit_hold(
            &db,
            ProviderLimitObservation {
                job_id: "j1".into(),
                run_id: "r-j1".into(),
                turn_id: "t1".into(),
                backend: "agy".into(),
                account_id: Some(source.clone()),
                retry_not_before: None,
                boundary_source: "unknown".into(),
                observed_text: None,
                resume_gate: Some(RESUME_GATE_UNDECLARED_RESET),
                boundary_account_id: None,
                now: NOW,
            },
        )
        .await
        .unwrap();
        assert!(!hold_can_launch(&orch, &db, &hold, NOW + 1).await.unwrap());
        publish(NOW + 1, 0.0);
        assert!(!hold_can_launch(&orch, &db, &hold, NOW + 1).await.unwrap());
        publish(NOW + 2, 50.0);
        assert!(hold_can_launch(&orch, &db, &hold, NOW + 2).await.unwrap());

        let (_, successor, session) = claim(&db, &hold.id, NOW + 2, true).await.unwrap().unwrap();
        assert_eq!(session, "s-j1");
        assert!(!agy_successor_source_refused(
            &orch,
            &db,
            &successor,
            None,
            None,
            &source,
            NOW + 2,
        )
        .await
        .unwrap());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn holds_on_legacy_agy_conversations_release_by_residence() {
        use crate::execution::queue::tests::{seed_project, seed_turn_job};
        use cairn_models::managed::{agy::AGY, testing::installed_release};
        use std::{os::unix::fs::DirBuilderExt, sync::Arc};

        let mut orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let root = tempfile::tempdir().unwrap();
        let tool = Arc::new(installed_release(&AGY, root.path(), "exit 0"));
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.agy = tool.clone();
        orch.set_models_runtime_for_test(runtime);
        let db = orch.db.local.clone();
        seed_project(&db).await;
        seed_turn_job(&db, 1, "running", "complete").await;
        seed_turn_job(&db, 2, "running", "running").await;
        let uuid = uuid::Uuid::new_v4();
        let account = format!("acc_{uuid}");
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(cairn_common::paths::agy_profile_home(uuid))
            .unwrap();
        let mut healthy =
            cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
        healthy
            .register_agy_profile(account.clone(), "profile@example.test", None, NOW)
            .unwrap();
        orch.save_credential_store(healthy.clone()).unwrap();
        orch.record_agy_quota_block(&account, NOW + 3600, NOW)
            .unwrap();
        db.execute_script(format!(
            "UPDATE sessions SET backend='agy', backend_id='legacy-1' WHERE id='s-j1';
             UPDATE sessions SET backend='agy', backend_id='legacy-2', account_id='{account}' WHERE id='s-j2';
             UPDATE jobs SET current_session_id='s-' || id WHERE id IN ('j1','j2');"
        ))
        .await
        .unwrap();

        let resume = arm_supply_hold(
            &db,
            SupplyRefusal {
                job_id: "j1".into(),
                kind: HoldKind::Resume,
                backend: "agy".into(),
                run_id: None,
                turn_id: Some("t1".into()),
                refusal: CapacityRefusal {
                    subject: "agy/gemini-4-neon".into(),
                    reason: "profiles are still recovering".into(),
                    retry_at: None,
                    retry_account: None,
                },
                now: NOW,
            },
        )
        .await
        .unwrap();
        assert!(!hold_can_launch(&orch, &db, &resume, NOW).await.unwrap());
        orch.recover_agy_profiles().await.unwrap();
        assert!(
            hold_can_launch(&orch, &db, &resume, NOW).await.unwrap(),
            "no profile can serve, so it resumes in the legacy home"
        );

        let armed = yield_and_arm_provider_limit_hold(
            &db,
            ProviderLimitObservation {
                job_id: "j2".into(),
                run_id: "r-j2".into(),
                turn_id: "t2".into(),
                backend: "agy".into(),
                account_id: Some(account.clone()),
                retry_not_before: Some(NOW + 3600),
                boundary_source: "result_text".into(),
                observed_text: None,
                resume_gate: None,
                boundary_account_id: Some(account.clone()),
                now: NOW,
            },
        )
        .await
        .unwrap();
        let clear_pins = cairn_core_base::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "clear_unhonoured_agy_pins")
            .unwrap();
        db.execute_script(clear_pins.sql()).await.unwrap();
        let held = loaded(&db, &armed.id).await;
        assert_eq!(
            (&held.account_id, &held.boundary_account_id),
            (&None, &None)
        );
        assert!(!hold_can_launch(&orch, &db, &held, NOW).await.unwrap());
        assert!(hold_can_launch(&orch, &db, &held, NOW + 3600)
            .await
            .unwrap());
        let current = tool.root().join("current.json");
        let ready_manifest = std::fs::read(&current).unwrap();
        let mut stale_manifest: serde_json::Value =
            serde_json::from_slice(&ready_manifest).unwrap();
        stale_manifest["integration"] = serde_json::json!(AGY.integration + 1);
        std::fs::write(&current, serde_json::to_vec(&stale_manifest).unwrap()).unwrap();
        assert!(tool.integration_update_reason().is_some());
        let reset = NOW + 3600;
        assert!(!hold_can_launch(&orch, &db, &held, reset).await.unwrap());
        let held = loaded(&db, &armed.id).await;
        assert_eq!(held.retry_not_before, Some(reset));
        std::fs::write(&current, ready_manifest).unwrap();
        assert!(hold_can_launch(&orch, &db, &held, reset).await.unwrap());

        orch.save_credential_store(healthy).unwrap();
        assert!(
            hold_can_launch(&orch, &db, &held, NOW).await.unwrap(),
            "the refusal was the legacy home's, so the profile can take over at once"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_operator_gated_refusal_arms_and_waits_for_the_operator() {
        use crate::execution::queue::tests::{seed_project, seed_turn_job};
        for gate in [
            RESUME_GATE_AUTHENTICATION_REQUIRED,
            RESUME_GATE_UNDECLARED_RESET,
            RESUME_GATE_TOOL_IN_FLIGHT,
        ] {
            let db = cairn_core_base::storage::migrated_test_db(&format!("gate-{gate}.db")).await;
            seed_project(&db).await;
            seed_turn_job(&db, 1, "running", "running").await;
            let armed = yield_and_arm_provider_limit_hold(
                &db,
                ProviderLimitObservation {
                    job_id: "j1".into(),
                    run_id: "r-j1".into(),
                    turn_id: "t1".into(),
                    backend: "agy".into(),
                    account_id: None,
                    retry_not_before: None,
                    boundary_source: "unknown".into(),
                    observed_text: Some("authentication failed or timed out".into()),
                    resume_gate: Some(gate),
                    boundary_account_id: None,
                    now: NOW,
                },
            )
            .await
            .unwrap_or_else(|error| panic!("{gate}: {error}"));
            let hold = loaded(&db, &armed.id).await;
            assert_eq!(hold.resume_gate.as_deref(), Some(gate));
            assert_eq!(hold.due_at(i64::MAX), None, "{gate}");
            assert!(!hold.releasable(), "{gate}");
            let queue_activity = db
                .read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
                .await
                .unwrap();
            assert!(
                !queue_activity.contains_key("e1"),
                "{gate} waits on the operator"
            );
            assert_eq!(
                db.query_opt_text("SELECT hold_standing FROM jobs WHERE id='j1'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("other"),
                "{gate}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_launch_failed_gate_turns_a_working_hold_into_a_wait_on_the_operator() {
        use crate::execution::queue::tests::{seed_project, seed_turn_job};
        let db = cairn_core_base::storage::migrated_test_db("gate-launch_failed.db").await;
        seed_project(&db).await;
        seed_turn_job(&db, 1, "running", "complete").await;
        db.execute_script("UPDATE jobs SET current_session_id='s-j1' WHERE id='j1';")
            .await
            .unwrap();
        let non_dormant = || async {
            db.read(|conn| Box::pin(cairn_db::stored_status::jobs::non_dormant_executions(conn)))
                .await
                .unwrap()
        };
        let held = arm_supply_hold(
            &db,
            SupplyRefusal {
                job_id: "j1".into(),
                kind: HoldKind::Resume,
                backend: "claude".into(),
                run_id: None,
                turn_id: Some("t1".into()),
                refusal: CapacityRefusal {
                    subject: "claude/opus".into(),
                    reason: "out of usage".into(),
                    retry_at: None,
                    retry_account: None,
                },
                now: NOW,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            non_dormant().await.get("e1"),
            Some(&cairn_db::stored_status::jobs::Activity::Active),
            "an ungated supply hold is machine work"
        );
        db.execute_script(
            "UPDATE sessions SET status='closed',terminal_reason='node_removed' WHERE id='s-j1';",
        )
        .await
        .unwrap();
        assert!(claim_supply_hold(&db, &held, NOW).await.unwrap());
        assert!(restore_resume(&db, &held.id).await);
        let hold = loaded(&db, &held.id).await;
        assert_eq!(hold.resume_gate.as_deref(), Some(RESUME_GATE_LAUNCH_FAILED));
        assert_eq!(hold.due_at(i64::MAX), None);
        assert!(
            !non_dormant().await.contains_key("e1"),
            "launch_failed waits on the operator"
        );
        assert_eq!(
            db.query_opt_text("SELECT hold_standing FROM jobs WHERE id='j1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("other")
        );
    }

    async fn seeded(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            r#"INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,model,selection,created_at,updated_at)
               VALUES('a','p','i','running','builder','builder','claude/opus','{"requirement":{"source":{"kind":"allotment"}}}',1,1),
                     ('b','p','i','running','reviewer','reviewer','claude/opus','{"requirement":{"source":{"kind":"pinned"}}}',1,1),
                     ('r','p','i','completed','other','other','claude/opus',NULL,1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session','r','claude','native','open',1,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run','p','i','r','session','exited','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('head','session','run','r',1,'completed','initial',1,1);
             UPDATE jobs SET current_turn_id='head' WHERE id='r';"#,
        )
        .await
        .unwrap();
        db
    }

    fn refused(job: &str, kind: HoldKind, retry_at: Option<i64>) -> SupplyRefusal {
        SupplyRefusal {
            job_id: job.into(),
            kind,
            backend: "claude".into(),
            run_id: None,
            turn_id: (kind == HoldKind::Resume).then(|| "head".into()),
            refusal: CapacityRefusal {
                subject: "claude/opus".into(),
                reason: "claude/opus cannot run now: every Claude account is out of usage".into(),
                retry_at,
                retry_account: retry_at.map(|_| "acct".into()),
            },
            now: NOW,
        }
    }

    async fn job(db: &LocalDb, id: &str) -> (String, Option<String>, Option<String>) {
        db.query_one(
            "SELECT status, model, selection FROM jobs WHERE id=?1",
            params![id],
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap()
    }

    fn managed_hold_orch(
        db: std::sync::Arc<LocalDb>,
        root: &std::path::Path,
        tool: std::sync::Arc<cairn_models::managed::ManagedTool>,
    ) -> Orchestrator {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let mut orch = Orchestrator::builder(
            Arc::new(DbState::new(
                db,
                Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            root.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.claude = tool;
        orch.set_models_runtime_for_test(runtime);
        orch
    }

    fn add_managed_hold_account(orch: &Orchestrator) -> String {
        use crate::credentials::{ApiProvider, ProviderAuth};

        orch.update_settings(crate::models::UpdateSettings {
            enabled_providers: Some(vec!["claude".into()]),
            ..Default::default()
        })
        .unwrap();
        orch.edit_account_store(|store| {
            Ok(store
                .add_account(
                    ApiProvider::Anthropic,
                    "Fixture".into(),
                    ProviderAuth::ApiKey {
                        value: "sk-ant-hold-fixture".into(),
                    },
                    None,
                    NOW,
                )
                .id)
        })
        .unwrap()
    }

    fn stale_claude_release(root: &std::path::Path) -> cairn_models::managed::ManagedTool {
        use cairn_models::managed::{claude::CLAUDE, testing::installed_release};

        let tool = installed_release(&CLAUDE, root, "exit 0");
        let current = tool.root().join("current.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&current).unwrap()).unwrap();
        manifest["integration"] = serde_json::json!(CLAUDE.integration + 1);
        std::fs::write(current, serde_json::to_vec(&manifest).unwrap()).unwrap();
        assert!(tool.integration_update_reason().is_some());
        tool
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn launch_hold_settlement_notifies_only_for_cleared_integration_refusal() {
        use cairn_models::managed::{claude::CLAUDE, testing::installed_release};
        use std::{sync::Arc, time::Duration};

        for (integration_refused, release_installed) in [(false, true), (true, false), (true, true)]
        {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(seeded("settled-launch-wake").await);
            db.execute(
                "UPDATE jobs SET model='opus', selection=NULL, agent_config_id='build' WHERE id='b'",
                (),
            )
            .await
            .unwrap();
            let tool = Arc::new(stale_claude_release(root.path()));
            let orch = managed_hold_orch(db.clone(), root.path(), tool);
            add_managed_hold_account(&orch);
            let probe = || {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    crate::execution::jobs::probe_launch(&orch, "b")
                })
            };
            let mut refused = refused("b", HoldKind::Launch, None);
            if integration_refused {
                refused.refusal = probe().await.unwrap().unwrap().supply.unwrap();
            }
            if release_installed {
                installed_release(&CLAUDE, root.path(), "exit 0");
                let ready = probe().await.unwrap().unwrap();
                assert!(ready.backend.is_some() && ready.supply.is_none());
            }
            let error = refused.refusal.reason.clone();
            let hold = arm_supply_hold(&db, refused).await.unwrap();
            let changed = orch.supply_changed();
            let _ = tokio::time::timeout(Duration::ZERO, changed.notified()).await;

            assert!(settle_supply_held_start(&orch, &db, "b", &error)
                .await
                .unwrap());
            assert_eq!(
                tokio::time::timeout(Duration::ZERO, changed.notified())
                    .await
                    .is_ok(),
                integration_refused && release_installed
            );
            assert_eq!(loaded(&db, &hold.id).await.state, "active");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn managed_hold_wakes_from_disk_without_observing_installation() {
        use cairn_models::managed::{claude::CLAUDE, testing::installed_release};
        use std::sync::Arc;

        for lands_before_hold in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(seeded("managed-hold-disk").await);
            db.execute(
                "UPDATE jobs SET model='opus', selection=NULL, agent_config_id='build' WHERE id='b'",
                (),
            )
            .await
            .unwrap();
            let tool = Arc::new(stale_claude_release(root.path()));
            let orch = managed_hold_orch(db.clone(), root.path(), tool);
            add_managed_hold_account(&orch);
            let refusal = {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    crate::execution::jobs::probe_launch(&orch, "b")
                })
                .await
                .unwrap()
                .unwrap()
                .supply
                .expect("the stale managed CLI blocks selection")
            };
            if lands_before_hold {
                installed_release(&CLAUDE, root.path(), "exit 0");
            }
            let hold = arm_supply_hold(
                &db,
                SupplyRefusal {
                    refusal,
                    ..refused("b", HoldKind::Launch, None)
                },
            )
            .await
            .unwrap();
            if !lands_before_hold {
                assert_eq!(release_holds_on_supply_change(&orch, NOW).await, 0);
                assert_eq!(loaded(&db, &hold.id).await.state, "active");
            }
            drop(orch);
            let tool = Arc::new(installed_release(&CLAUDE, root.path(), "exit 0"));
            assert!(tool.installed().is_some());
            let orch = managed_hold_orch(db.clone(), root.path(), tool);
            add_managed_hold_account(&orch);
            if lands_before_hold {
                let persisted = loaded(&db, &hold.id).await;
                assert!(resolve_provider_limit_hold(
                    &orch,
                    &persisted,
                    persisted.next_due_at().unwrap()
                )
                .await
                .unwrap());
            } else {
                assert_eq!(release_holds_on_supply_change(&orch, NOW + 1).await, 1);
            }
            assert_eq!(loaded(&db, &hold.id).await.state, "resolved");
            assert_eq!(release_holds_on_supply_change(&orch, NOW + 2).await, 0);
        }
    }

    struct ManagedHoldDownload {
        package: Vec<u8>,
        attempt: std::sync::atomic::AtomicUsize,
        retrying: std::sync::mpsc::Sender<()>,
        finish: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl cairn_models::managed::Fetch for ManagedHoldDownload {
        fn download(
            &self,
            _url: &str,
            dest: &std::path::Path,
            _max_bytes: u64,
            _stop: &std::sync::Arc<std::sync::atomic::AtomicBool>,
        ) -> Result<(), cairn_models::managed::FetchError> {
            use cairn_models::managed::FetchError;
            use std::sync::atomic::Ordering;

            match self.attempt.fetch_add(1, Ordering::SeqCst) {
                0 => Err(FetchError::transient("fixture network offline")),
                1 => {
                    self.retrying.send(()).unwrap();
                    let _ = self.finish.lock().unwrap().recv();
                    Err(FetchError::refused("fixture download refused"))
                }
                _ => std::fs::write(dest, &self.package)
                    .map_err(|error| FetchError::refused(error.to_string())),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn managed_resume_hold_records_retrying_and_terminal_install_reasons() {
        use cairn_models::managed::{claude::CLAUDE, testing, ManagedTool, RefusingSource};
        use std::sync::{mpsc, Arc, Mutex};
        use std::time::Duration;

        let root = tempfile::tempdir().unwrap();
        stale_claude_release(root.path());
        let version = "9.1.0";
        let package = testing::package_for(&CLAUDE, version, "echo '9.1.0 (Claude Code)'");
        let pin = testing::pin_for(&CLAUDE, version, &package);
        let (retrying, seen_retry) = mpsc::channel();
        let (finish, finishing) = mpsc::channel();
        let source = Arc::new(ManagedHoldDownload {
            package,
            attempt: Default::default(),
            retrying,
            finish: Mutex::new(finishing),
        });
        let tool = Arc::new(
            ManagedTool::new(
                &CLAUDE,
                root.path().join("tools").join(CLAUDE.name),
                root.path().join("bin"),
                Arc::new(RefusingSource),
                source,
            )
            .with_target(Some(
                (CLAUDE.host_target)().unwrap_or(CLAUDE.supported_targets[0]),
            ))
            .with_embedded_pin(pin)
            .with_backoff(vec![Duration::ZERO]),
        );
        let db = Arc::new(seeded("managed-hold-installer").await);
        let orch = managed_hold_orch(db.clone(), root.path(), tool.clone());
        let account = add_managed_hold_account(&orch);
        let hold = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
            .await
            .unwrap();
        let install = {
            let tool = tool.clone();
            tokio::task::spawn_blocking(move || tool.update())
        };
        tokio::task::spawn_blocking(move || seen_retry.recv_timeout(Duration::from_secs(10)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(release_holds_on_supply_change(&orch, NOW + 1).await, 0);
        let retrying = loaded(&db, &hold.id).await;
        assert_eq!(retrying.state, "active");
        assert!(retrying
            .observed_text
            .unwrap()
            .contains("fixture network offline"));

        finish.send(()).unwrap();
        assert!(install.await.unwrap().is_err());
        assert_eq!(release_holds_on_supply_change(&orch, NOW + 2).await, 0);
        let failed = loaded(&db, &hold.id).await;
        assert_eq!(failed.state, "active");
        assert!(failed
            .observed_text
            .unwrap()
            .contains("fixture download refused"));
        assert!(!provider_left_empty(&orch, &db, &hold, "claude")
            .await
            .unwrap());
        db.execute(
            "UPDATE jobs SET model='opus', selection=NULL, agent_config_id='build' WHERE id='a'",
            (),
        )
        .await
        .unwrap();
        let launch = arm_supply_hold(&db, refused("a", HoldKind::Launch, None))
            .await
            .unwrap();
        assert!(!release_on_supply_change(&orch, &launch, NOW + 2)
            .await
            .unwrap());
        let stopped = arm_supply_hold(&db, refused("b", HoldKind::Launch, None))
            .await
            .unwrap();
        cancel_provider_limit_holds_for_job(&db, "b").await.unwrap();
        assert!(tool.retry_if_idle().unwrap().is_ok());
        assert!(tool.installed().is_some());
        assert!(release_on_supply_change(&orch, &launch, NOW + 3)
            .await
            .unwrap());
        assert_eq!(loaded(&db, &launch.id).await.state, "resolved");

        orch.edit_account_store(|store| store.remove_account(&account).map(drop))
            .unwrap();
        assert!(provider_left_empty(&orch, &db, &hold, "claude")
            .await
            .unwrap());
        assert_eq!(release_holds_on_supply_change(&orch, NOW + 3).await, 0);
        assert_eq!(loaded(&db, &hold.id).await.state, "active");
        assert_eq!(loaded(&db, &stopped.id).await.state, "cancelled");
        assert_eq!(
            db.query_opt_text("SELECT current_turn_id FROM jobs WHERE id='r'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("head")
        );
    }

    #[tokio::test]
    async fn a_launch_hold_returns_its_job_to_selection_and_coalesces() {
        let db = seeded("supply-hold-launch").await;
        let hold = arm_supply_hold(&db, refused("a", HoldKind::Launch, Some(NOW + 3600)))
            .await
            .unwrap();
        assert_eq!(hold.kind, HoldKind::Launch);
        assert_eq!(hold.boundary_source, "supply_reset");
        assert_eq!(hold.retry_not_before, Some(NOW + 3600));
        assert_eq!(hold.boundary_account_id.as_deref(), Some("acct"));
        assert_eq!(hold.subject.as_deref(), Some("claude/opus"));
        assert_eq!(hold.run_id, None, "a cold launch has no run yet");
        assert_eq!(
            job(&db, "a").await,
            ("pending".into(), None, None),
            "release selects afresh, so neither the selection nor the model it chose survives"
        );

        let again = arm_supply_hold(&db, refused("a", HoldKind::Launch, None))
            .await
            .unwrap();
        assert_eq!(again.id, hold.id, "one active hold per job");
        assert_eq!(again.observed_count, 2);
        assert_eq!(again.boundary_source, "recheck");
        assert_eq!(again.next_due_at(), Some(NOW + SUPPLY_RECHECK_SECS));
        assert_eq!(
            active_supply_hold(&db, "a").await.unwrap().map(|h| h.id),
            Some(hold.id)
        );
    }

    #[tokio::test]
    async fn a_held_pin_stays_pinned() {
        let db = seeded("supply-hold-pin").await;
        arm_supply_hold(&db, refused("b", HoldKind::Launch, None))
            .await
            .unwrap();
        assert_eq!(
            job(&db, "b").await,
            ("pending".into(), Some("claude/opus".into()), None)
        );
    }

    async fn restore_resume(db: &LocalDb, id: &str) -> bool {
        let id = id.to_owned();
        db.write(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                restore_resume_claim_conn(conn, &id, NOW + 1, "temporary launch refusal").await
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_resume_hold_rests_on_its_head_and_leaves_the_job_alone() {
        let db = seeded("supply-hold-resume").await;
        let mut headless = refused("r", HoldKind::Resume, None);
        headless.turn_id = None;
        assert!(arm_supply_hold(&db, headless).await.is_err());
        assert!(arm_supply_hold(&db, refused("r", HoldKind::Yield, None))
            .await
            .is_err());

        let hold = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
            .await
            .unwrap();
        let payload =
            serde_json::json!({"cause":"addressed","message":"retained-inline-input"}).to_string();
        let captured =
            arm_supply_resume_hold(&db, refused("r", HoldKind::Resume, None), payload.clone())
                .await
                .unwrap();
        assert_eq!(captured.id, hold.id);
        assert_eq!(
            captured.resume_json.as_deref(),
            Some(payload.as_str()),
            "input and cause publish in the same arm transaction"
        );
        assert_eq!(hold.turn_id.as_deref(), Some("head"));
        assert_eq!(
            job(&db, "r").await,
            ("completed".into(), Some("claude/opus".into()), None)
        );
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved',resolved_at=?2 WHERE id=?1",
            params![hold.id.as_str(), NOW],
        )
        .await
        .unwrap();
        assert!(
            restore_resume(&db, &hold.id).await,
            "failure before successor leaves a retryable hold"
        );
        assert_eq!(
            active_supply_hold(&db, "r")
                .await
                .unwrap()
                .unwrap()
                .turn_id
                .as_deref(),
            Some("head")
        );

        db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,end_reason,created_at,updated_at)
               VALUES('unserved','session','r',2,'head','cancelled','user','launch_refused',2,2);
             UPDATE jobs SET current_turn_id='unserved' WHERE id='r';"
        ).await.unwrap();
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved' WHERE id=?1",
            (hold.id.clone(),),
        )
        .await
        .unwrap();
        assert!(restore_resume(&db, &hold.id).await);
        assert_eq!(
            db.query_opt_text("SELECT current_turn_id FROM jobs WHERE id='r'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("head")
        );
        assert!(db
            .query_opt_text("SELECT predecessor_id FROM turns WHERE id='unserved'", ())
            .await
            .unwrap()
            .is_none());

        db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('operator-head','session','r',3,'head','running','user',3,3);
             UPDATE jobs SET current_turn_id='operator-head' WHERE id='r';"
        ).await.unwrap();
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved' WHERE id=?1",
            (hold.id.clone(),),
        )
        .await
        .unwrap();
        assert!(
            !restore_resume(&db, &hold.id).await,
            "never rewind an addressed running head"
        );

        db.execute_script(
            "UPDATE turns SET predecessor_id=NULL WHERE id='operator-head';
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,end_reason,created_at,updated_at)
               VALUES('wait-head','session','r',4,'head','cancelled','wait_resolved','launch_refused',4,4);
             UPDATE jobs SET current_turn_id='wait-head' WHERE id='r';
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,successor_turn_id,result_stored_at)
               VALUES('owned-wait','r','run','session','head','call','{}','resolving',1,'wait-head',1);"
        ).await.unwrap();
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved',resume_json=?2 WHERE id=?1",
            params![hold.id.as_str(), r#"{"durable_wait":"owned-wait"}"#],
        )
        .await
        .unwrap();
        assert!(restore_resume(&db, &hold.id).await);
        let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert_eq!(restored.turn_id.as_deref(), Some("wait-head"));
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='wait-head'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("pending")
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT result_stored_at FROM agent_waits WHERE id='owned-wait'",
                ()
            )
            .await
            .unwrap(),
            Some(1)
        );
        assert_eq!(
            restored.created_at, hold.created_at,
            "retry keeps queue age"
        );
        for cause in ["system", "addressed"] {
            db.execute(
                "UPDATE provider_limit_holds SET state='resolved',boundary_source='queue' WHERE id=?1",
                (hold.id.clone(),),
            ).await.unwrap();
            let input = serde_json::json!({"cause":cause,"message":"newer-input"}).to_string();
            db.execute(
                "INSERT INTO provider_limit_holds(id,job_id,turn_id,kind,backend,boundary_source,retry_not_before,state,created_at,updated_at,resume_json)
                 VALUES('replacement','r','wait-head','resume','claude','recheck',?1,'active',?2,?2,?3)",
                params![NOW+400,NOW+2,input.as_str()],
            ).await.unwrap();
            assert!(restore_resume(&db, &hold.id).await);
            let replacement = active_supply_hold(&db, "r").await.unwrap().unwrap();
            assert_eq!(replacement.resume_json.as_deref(), Some(input.as_str()));
            if cause == "addressed" {
                assert_eq!(replacement.boundary_source, "recheck");
                assert_eq!(replacement.retry_not_before, Some(NOW + 400));
                assert_eq!(replacement.created_at, NOW + 2);
            } else {
                assert_eq!(replacement.boundary_source, "queue");
                assert_eq!(replacement.retry_not_before, Some(NOW + 400));
                assert_eq!(replacement.created_at, hold.created_at);
                assert_eq!(replacement.launch_backoff_until(), Some(NOW + 301));
                assert!(!claim_supply_hold(&db, &replacement, NOW + 300)
                    .await
                    .unwrap());
                assert!(claim_supply_hold(&db, &replacement, NOW + 301)
                    .await
                    .unwrap());
            }
            db.execute(
                "DELETE FROM provider_limit_holds WHERE id='replacement'",
                (),
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn finished_waits_never_become_failed_launches() {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        for (wait_state, successor) in [
            ("resolved", Some("head")),
            ("resolved", None),
            ("cancelled", None),
        ] {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(seeded("finished-focus-wait").await);
            let state = Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap()),
            ));
            let orch = Orchestrator::builder(
                state,
                Arc::new(TestServicesBuilder::new().build()),
                root.path().to_path_buf(),
                crate::surface_testing::surface_ports(),
            )
            .build();
            let held = arm_supply_resume_hold(
                &db,
                refused("r", HoldKind::Resume, None),
                r#"{"durable_wait":"wait"}"#.into(),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,successor_turn_id,result_stored_at)
                 VALUES('wait','r','run','session','head','call','{}',?1,1,?2,1)",
                params![wait_state,successor],
            ).await.unwrap();
            db.execute(
                "UPDATE provider_limit_holds SET state='resolved',boundary_source='queue' WHERE id=?1",
                params![held.id.as_str()],
            ).await.unwrap();
            for _ in 0..4 {
                assert!(!restore_resume(&db, &held.id).await);
                recover_undriven_resumes(&orch, &db, NOW).await.unwrap();
            }
            let row = db.query_one(
                "SELECT state,launch_attempts,launch_failures_json FROM provider_limit_holds WHERE id=?1",
                params![held.id.as_str()],
                |row| Ok((row.text(0)?,row.i64(1)?,row.text(2)?)),
            ).await.unwrap();
            assert_eq!(
                row,
                ("resolved".into(), 0, "[]".into()),
                "{wait_state} {successor:?}"
            );
            db.execute("UPDATE provider_limit_holds SET state='active',resume_gate='launch_failed',launch_attempts=3 WHERE id=?1", params![held.id.as_str()]).await.unwrap();
            recover_undriven_resumes(&orch, &db, NOW).await.unwrap();
            assert_eq!(
                db.query_opt_text(
                    "SELECT state FROM provider_limit_holds WHERE id=?1",
                    params![held.id.as_str()]
                )
                .await
                .unwrap()
                .as_deref(),
                Some("superseded")
            );
        }
    }

    #[tokio::test]
    async fn transient_failures_keep_the_queue_and_history_without_a_terminal_gate() {
        let db = seeded("transient-focus-failures").await;
        let held = arm_supply_resume_hold(
            &db,
            refused("r", HoldKind::Resume, None),
            r#"{"cause":"system","message":"kept input"}"#.into(),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE provider_limit_holds SET boundary_source='queue' WHERE id=?1",
            params![held.id.as_str()],
        )
        .await
        .unwrap();
        for (index, cause) in [
            "launch contention",
            "capacity unavailable",
            "runner restarted",
        ]
        .into_iter()
        .enumerate()
        {
            let now = NOW + (index as i64) * 300;
            let hold = active_supply_hold(&db, "r").await.unwrap().unwrap();
            assert!(claim_supply_hold(&db, &hold, now).await.unwrap());
            let id = held.id.clone();
            db.write(move |conn| {
                let id = id.clone();
                Box::pin(async move { restore_resume_claim_conn(conn, &id, now, cause).await })
            })
            .await
            .unwrap();
            let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
            assert!(restored.releasable());
            assert_eq!(restored.resume_gate, None);
            assert_eq!(restored.launch_attempts, index as i64 + 1);
            assert_eq!(restored.retry_not_before, Some(now + 300));
            assert_eq!(restored.launch_backoff_until(), Some(now + 300));
            assert!(
                !claim_supply_hold(&db, &hold, now + 299).await.unwrap(),
                "a stale release observation cannot bypass the durable backoff"
            );
            assert_eq!(restored.created_at, held.created_at);
            assert_eq!(restored.resume_json, held.resume_json);
            let failures: Vec<serde_json::Value> =
                serde_json::from_str(&restored.launch_failures_json).unwrap();
            assert_eq!(failures.len(), index + 1);
            assert_eq!(failures.last().unwrap()["cause"], cause);
            assert_eq!(failures.last().unwrap()["retryable"], true);
        }
        let hold = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert!(claim_supply_hold(&db, &hold, NOW + 900).await.unwrap());
    }

    #[tokio::test]
    async fn a_terminal_session_gates_with_its_actual_cause() {
        let db = seeded("terminal-hold-session").await;
        let held = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
            .await
            .unwrap();
        db.execute_script("UPDATE jobs SET current_session_id='session' WHERE id='r'; UPDATE sessions SET status='closed',terminal_reason='node_removed' WHERE id='session';").await.unwrap();
        assert!(claim_supply_hold(&db, &held, NOW).await.unwrap());
        assert!(restore_resume(&db, &held.id).await);
        let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert_eq!(
            restored.resume_gate.as_deref(),
            Some(RESUME_GATE_LAUNCH_FAILED)
        );
        let failures: Vec<serde_json::Value> =
            serde_json::from_str(&restored.launch_failures_json).unwrap();
        assert_eq!(failures[0]["retryable"], false);
        assert!(failures[0]["cause"]
            .as_str()
            .unwrap()
            .contains("closed (node_removed)"));
    }

    #[tokio::test]
    async fn a_resolved_wait_with_an_unlaunched_successor_remains_retryable() {
        let db = seeded("resolved-wait-cold-refusal").await;
        let held = arm_supply_resume_hold(
            &db,
            refused("r", HoldKind::Resume, None),
            r#"{"durable_wait":"wait"}"#.into(),
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('cold','session','r',2,'head','pending','wait_resolved',2,2);
             UPDATE jobs SET current_turn_id='cold' WHERE id='r';
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,successor_turn_id,result_stored_at)
               VALUES('wait','r','run','session','head','call','{}','resolved',1,'cold',1);",
        ).await.unwrap();
        db.execute(
            "UPDATE provider_limit_holds SET state='resolved',boundary_source='queue' WHERE id=?1",
            params![held.id.as_str()],
        )
        .await
        .unwrap();
        assert!(restore_provider_hold_after_admission_failure(
            &db,
            "cold",
            NOW,
            "session memory temporarily unavailable"
        )
        .await
        .unwrap());
        let restored = active_supply_hold(&db, "r").await.unwrap().unwrap();
        assert_eq!(restored.turn_id.as_deref(), Some("cold"));
        assert_eq!(restored.resume_gate, None);
        assert_eq!(restored.retry_not_before, Some(NOW + 300));
        assert_eq!(
            db.query_opt_text("SELECT state FROM agent_waits WHERE id='wait'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("resolving")
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT result_stored_at FROM agent_waits WHERE id='wait'",
                ()
            )
            .await
            .unwrap(),
            Some(1)
        );
    }

    #[tokio::test]
    async fn each_kind_is_orphaned_by_its_own_rule() {
        let db = seeded("supply-hold-orphans").await;
        let launch = arm_supply_hold(&db, refused("a", HoldKind::Launch, None))
            .await
            .unwrap();
        let resume = arm_supply_hold(&db, refused("r", HoldKind::Resume, None))
            .await
            .unwrap();
        assert_eq!(
            supersede_orphaned_provider_limit_holds(&db, NOW)
                .await
                .unwrap(),
            0,
            "a pending launch and a resting head both still own their holds"
        );

        db.execute_script(
            "UPDATE jobs SET status='running' WHERE id='a';
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('next','session','run','r',2,'running','user',2,2);
             UPDATE jobs SET current_turn_id='next' WHERE id='r';",
        )
        .await
        .unwrap();
        assert_eq!(
            supersede_orphaned_provider_limit_holds(&db, NOW)
                .await
                .unwrap(),
            2
        );
        let active: Vec<String> = load_active_provider_limit_holds(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|hold| hold.id)
            .collect();
        assert!(!active.contains(&launch.id) && !active.contains(&resume.id));
        assert!(active_supply_hold(&db, "a").await.unwrap().is_none());
    }
}
