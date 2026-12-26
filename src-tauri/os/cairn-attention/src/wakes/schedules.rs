use crate::runtime::AttentionRuntime;
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_domain::DeliveryUrgency;
use serde::{Deserialize, Serialize};

const MIN_EVERY_MS: i64 = 5 * 60 * 1_000;
const MAX_EVERY_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeSchedule {
    pub id: String,
    pub home_kind: String,
    pub home_id: String,
    pub every_ms: i64,
    pub anchor_at: i64,
    pub reason: String,
    pub state: String,
    pub last_fired_occurrence_at: Option<i64>,
    pub last_evaluated_at: Option<i64>,
    pub created_by: String,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_delay_secs: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_cancel_reason: Option<String>,
}

pub async fn thread_home_for_job(db: &LocalDb, job_id: &str) -> Result<String, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
        let mut rows = conn.query(
            "SELECT thread_id FROM jobs WHERE id = ?1",
            params![job_id.as_str()],
        ).await?;
        rows.next().await?
            .map(|row| row.opt_text(0))
            .transpose()?
            .flatten()
            .ok_or_else(|| DbError::Internal(
                "Recurring schedules are only supported on thread homes; create or use a thread and write its cairn:~/wakes resource".into()
            ))
        })
    }).await.map_err(|error| error.to_string())
}

impl WakeSchedule {
    pub fn live_due_at(&self) -> Option<i64> {
        self.live_at?.checked_add(self.live_delay_secs?)
    }

    pub fn next_due_at(&self, now: i64) -> Option<i64> {
        if self.live_target.is_some() {
            return self
                .live_due_at()
                .filter(|due| self.state == "active" && *due > now);
        }
        next_occurrence(self.anchor_at, self.every_ms, now)
    }

    pub fn due_at(&self, now: i64) -> Option<i64> {
        let due = if self.live_target.is_some() {
            self.live_due_at()
                .filter(|due| self.state == "active" && *due <= now)
        } else {
            due_occurrence(self.anchor_at, self.every_ms, now)
        };
        due.filter(|due| self.last_fired_occurrence_at.is_none_or(|last| *due > last))
    }
}

pub fn due_occurrence(anchor_at: i64, every_ms: i64, now: i64) -> Option<i64> {
    if every_ms <= 0 || now < anchor_at {
        return None;
    }
    let elapsed_ms = i128::from(now - anchor_at) * 1_000;
    let steps = elapsed_ms / i128::from(every_ms);
    let occurrence_ms = i128::from(anchor_at) * 1_000 + steps * i128::from(every_ms);
    i64::try_from(occurrence_ms / 1_000).ok()
}

pub fn next_occurrence(anchor_at: i64, every_ms: i64, now: i64) -> Option<i64> {
    if every_ms <= 0 {
        return None;
    }
    if now < anchor_at {
        return Some(anchor_at);
    }
    let elapsed_ms = i128::from(now - anchor_at) * 1_000;
    let steps = elapsed_ms / i128::from(every_ms) + 1;
    let occurrence_ms = i128::from(anchor_at) * 1_000 + steps * i128::from(every_ms);
    i64::try_from((occurrence_ms + 999) / 1_000).ok()
}

fn schedule_from_row(row: &cairn_db::turso::Row) -> Result<WakeSchedule, DbError> {
    Ok(WakeSchedule {
        id: row.text(0)?,
        home_kind: row.text(1)?,
        home_id: row.text(2)?,
        every_ms: row.i64(3)?,
        anchor_at: row.i64(4)?,
        reason: row.text(5)?,
        state: row.text(6)?,
        last_fired_occurrence_at: row.opt_i64(7)?,
        last_evaluated_at: row.opt_i64(8)?,
        created_by: row.text(9)?,
        created_at: row.i64(10)?,
        updated_at: row.i64(11)?,
        live_target: row.opt_text(12)?,
        live_project: row.opt_text(13)?,
        live_delay_secs: row.opt_i64(14)?,
        live_at: row.opt_i64(15)?,
        live_cancel_reason: row.opt_text(16)?,
    })
}

const SELECT_SCHEDULE: &str = "SELECT id, home_kind, home_id, every_ms, anchor_at, reason, state, last_fired_occurrence_at, last_evaluated_at, created_by, created_at, updated_at, live_target, live_project, live_delay_secs, live_at, live_cancel_reason FROM wake_schedules";

pub async fn list_wake_schedules(
    db: &LocalDb,
    thread_id: &str,
) -> Result<Vec<WakeSchedule>, String> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move {
        let mut rows = conn.query(
            &format!("{SELECT_SCHEDULE} WHERE home_kind = 'thread' AND home_id = ?1 ORDER BY created_at, id"),
            params![thread_id.as_str()],
        ).await?;
        let mut schedules = Vec::new();
        while let Some(row) = rows.next().await? { schedules.push(schedule_from_row(&row)?); }
        Ok(schedules)
        })
    }).await.map_err(|error| error.to_string())
}

pub async fn create_wake_schedule(
    db: &LocalDb,
    thread_id: &str,
    every_ms: i64,
    reason: &str,
    created_by: &str,
) -> Result<WakeSchedule, String> {
    if !(MIN_EVERY_MS..=MAX_EVERY_MS).contains(&every_ms) {
        return Err("Schedule interval must be between 5 minutes and 30 days".into());
    }
    persist_schedule(db, thread_id, every_ms, reason, created_by, None).await
}

pub async fn create_live_wake_schedule(
    db: &LocalDb,
    thread_id: &str,
    reason: &str,
    created_by: &str,
    target: &str,
    project: &str,
    delay_secs: i64,
) -> Result<WakeSchedule, String> {
    if delay_secs < 0 || target.trim().is_empty() || project.trim().is_empty() {
        return Err("A live wake requires a target, project, and nonnegative delay".into());
    }
    persist_schedule(
        db,
        thread_id,
        0,
        reason,
        created_by,
        Some((target, project, delay_secs)),
    )
    .await
}

async fn persist_schedule(
    db: &LocalDb,
    thread_id: &str,
    every_ms: i64,
    reason: &str,
    created_by: &str,
    live: Option<(&str, &str, i64)>,
) -> Result<WakeSchedule, String> {
    if reason.trim().is_empty() {
        return Err("Schedule reason cannot be empty".into());
    }
    if !matches!(created_by, "agent" | "user" | "system") {
        return Err("Schedule creator must be agent, user, or system".into());
    }
    let created_at = chrono::Utc::now().timestamp();
    let schedule = WakeSchedule {
        id: uuid::Uuid::new_v4().to_string(),
        home_kind: "thread".into(),
        home_id: thread_id.to_string(),
        every_ms,
        anchor_at: created_at + (every_ms + 999) / 1_000,
        reason: reason.trim().to_string(),
        state: "active".into(),
        last_fired_occurrence_at: None,
        last_evaluated_at: None,
        created_by: created_by.to_string(),
        created_at,
        updated_at: created_at,
        live_target: live.map(|(target, _, _)| target.to_string()),
        live_project: live.map(|(_, project, _)| project.to_string()),
        live_delay_secs: live.map(|(_, _, delay_secs)| delay_secs),
        live_at: None,
        live_cancel_reason: None,
    };
    db.write(move |conn| {
        let schedule = schedule.clone();
        Box::pin(async move {
            if !thread_is_active(conn, &schedule.home_id).await? {
                return Err(DbError::Internal(format!("thread is not active: {}", schedule.home_id)));
            }
            conn.execute(
                "INSERT INTO wake_schedules (id, home_kind, home_id, every_ms, anchor_at, reason, state, created_by, created_at, updated_at, live_target, live_project, live_delay_secs)
                 VALUES (?1, 'thread', ?2, ?3, ?4, ?5, 'active', ?6, ?7, ?7, ?8, ?9, ?10)",
                params![schedule.id.as_str(), schedule.home_id.as_str(), schedule.every_ms,
                    schedule.anchor_at, schedule.reason.as_str(), schedule.created_by.as_str(), schedule.created_at,
                    schedule.live_target.as_deref(), schedule.live_project.as_deref(), schedule.live_delay_secs],
            ).await?;
            Ok(schedule)
        })
    }).await.map_err(|error| error.to_string())
}

async fn thread_is_active(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> Result<bool, DbError> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
    Ok(status.as_deref() == Some("active"))
}

async fn set_schedule_state(
    db: &LocalDb,
    thread_id: &str,
    schedule_id: &str,
    state: &str,
) -> Result<bool, String> {
    let (thread_id, schedule_id, state) = (
        thread_id.to_string(),
        schedule_id.to_string(),
        state.to_string(),
    );
    db.write(move |conn| {
        let thread_id = thread_id.clone();
        let schedule_id = schedule_id.clone();
        let state = state.clone();
        Box::pin(async move {
        Ok(conn.execute(
            "UPDATE wake_schedules SET state = ?1, updated_at = unixepoch() WHERE id = ?2 AND home_kind = 'thread' AND home_id = ?3 AND state IN ('active', 'muted')",
            params![state.as_str(), schedule_id.as_str(), thread_id.as_str()],
        ).await? > 0)
        })
    }).await.map_err(|error| error.to_string())
}

pub async fn mute_wake_schedule(db: &LocalDb, thread_id: &str, id: &str) -> Result<bool, String> {
    set_schedule_state(db, thread_id, id, "muted").await
}
pub async fn unmute_wake_schedule(db: &LocalDb, thread_id: &str, id: &str) -> Result<bool, String> {
    let (thread_id, id) = (thread_id.to_string(), id.to_string());
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let thread_id = thread_id.clone();
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT anchor_at, every_ms FROM wake_schedules
             WHERE id = ?1 AND home_kind = 'thread' AND home_id = ?2 AND state IN ('active', 'muted')",
                    params![id.as_str(), thread_id.as_str()],
                )
                .await?;
            let occurrence = match rows.next().await? {
                Some(row) => Some(due_occurrence(row.i64(0)?, row.i64(1)?, now)),
                None => None,
            };
            drop(rows);
            let Some(occurrence) = occurrence else {
                return Ok(false);
            };
            Ok(conn
                .execute(
                    "UPDATE wake_schedules SET state = 'active',
                    last_fired_occurrence_at = CASE WHEN ?1 IS NULL THEN last_fired_occurrence_at
                        ELSE MAX(COALESCE(last_fired_occurrence_at, ?1), ?1) END,
                    updated_at = ?2
             WHERE id = ?3 AND home_kind = 'thread' AND home_id = ?4",
                    params![occurrence, now, id.as_str(), thread_id.as_str()],
                )
                .await?
                > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}
pub async fn delete_wake_schedule(db: &LocalDb, thread_id: &str, id: &str) -> Result<bool, String> {
    let (thread_id, id) = (thread_id.to_string(), id.to_string());
    db.write(move |conn| {
        let thread_id = thread_id.clone();
        let id = id.clone();
        Box::pin(async move {
            Ok(conn.execute(
            "DELETE FROM wake_schedules WHERE id = ?1 AND home_kind = 'thread' AND home_id = ?2",
            params![id.as_str(), thread_id.as_str()],
        ).await? > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn load_active_wake_schedules(db: &LocalDb) -> Result<Vec<WakeSchedule>, String> {
    load_schedules(
        db,
        "state = 'active' AND (live_target IS NULL OR live_at IS NOT NULL)",
    )
    .await
}

pub async fn load_pending_live_wake_schedules(db: &LocalDb) -> Result<Vec<WakeSchedule>, String> {
    load_schedules(
        db,
        "state IN ('active', 'muted') AND live_target IS NOT NULL AND live_at IS NULL",
    )
    .await
}

async fn load_schedules(db: &LocalDb, filter: &'static str) -> Result<Vec<WakeSchedule>, String> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!("{SELECT_SCHEDULE} WHERE {filter} ORDER BY anchor_at, id"),
                    (),
                )
                .await?;
            let mut schedules = Vec::new();
            while let Some(row) = rows.next().await? {
                schedules.push(schedule_from_row(&row)?);
            }
            Ok(schedules)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn latch_live_wake_schedule(
    db: &LocalDb,
    id: &str,
    live_at: i64,
) -> Result<bool, String> {
    let id = id.to_string();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            Ok(conn
                .execute(
                    "UPDATE wake_schedules SET live_at = ?1, updated_at = unixepoch()
                     WHERE id = ?2 AND state IN ('active', 'muted') AND live_target IS NOT NULL AND live_at IS NULL
                       AND live_delay_secs <= 9223372036854775807 - MAX(0, ?1)",
                    params![live_at, id.as_str()],
                )
                .await? > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn fire_wake_schedule(
    runtime: &AttentionRuntime,
    schedule: &WakeSchedule,
    now: i64,
) -> Result<bool, String> {
    let Some(due) = schedule.due_at(now) else {
        return Ok(false);
    };
    settle_wake_schedule(runtime, schedule, now, ScheduleSettlement::Due(due)).await
}

pub async fn cancel_live_wake_schedule(
    runtime: &AttentionRuntime,
    schedule: &WakeSchedule,
    reason: &str,
) -> Result<bool, String> {
    settle_wake_schedule(
        runtime,
        schedule,
        chrono::Utc::now().timestamp(),
        ScheduleSettlement::Cancel(reason.to_string()),
    )
    .await
}

#[derive(Clone)]
enum ScheduleSettlement {
    Due(i64),
    Cancel(String),
}

async fn settle_wake_schedule(
    runtime: &AttentionRuntime,
    schedule: &WakeSchedule,
    now: i64,
    settlement: ScheduleSettlement,
) -> Result<bool, String> {
    let schedule_id = schedule.id.clone();
    let thread_id = schedule.home_id.clone();
    let host = runtime.host.clone();
    let outcome = runtime.private_db.write(move |conn| {
        let host = host.clone();
        let schedule_id = schedule_id.clone();
        let thread_id = thread_id.clone();
        let settlement = settlement.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                &format!("{SELECT_SCHEDULE} WHERE id = ?1 AND home_kind = 'thread' AND home_id = ?2 AND state IN ('active', 'muted')"),
                params![schedule_id.as_str(), thread_id.as_str()],
            ).await?;
            let Some(row) = rows.next().await? else { return Ok((false, None)) };
            let current = schedule_from_row(&row)?;
            drop(rows);
            let is_live = current.live_target.is_some();
            let (due, cancel_reason) = match settlement {
                ScheduleSettlement::Due(due) if current.state == "active" && current.due_at(now) == Some(due) => (Some(due), None),
                ScheduleSettlement::Cancel(reason) if is_live && current.live_at.is_none() => (None, Some(reason)),
                _ => return Ok((false, None)),
            };
            let active = thread_is_active(conn, &thread_id).await?;
            let mut job_to_nudge = None;
            if active {
                let job_id = host.ensure_thread_session(conn, &thread_id).await?;
                let mut runs = conn.query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    params![job_id.as_str()],
                ).await?;
                let run_id = runs.next().await?.map(|row| row.text(0)).transpose()?;
                drop(runs);
                if let Some(reason) = &cancel_reason {
                    let content = format!(
                        "Scheduled wake `{}` ({}) was cancelled: {reason}",
                        current.id, current.reason,
                    );
                    crate::direct::settle_direct_for_job_conn(
                        conn, &job_id, run_id.as_deref(), "system", &content, DeliveryUrgency::Steer,
                        &uuid::Uuid::new_v4().to_string(), None, cairn_domain::WakeCause::System,
                    ).await?;
                } else if let Some(run_id) = run_id {
                    let skipped = match (due, current.last_fired_occurrence_at) {
                        (Some(due), Some(last)) if !is_live =>
                            ((due - last) * 1_000 / current.every_ms).saturating_sub(1),
                        _ => 0,
                    };
                    let content = if skipped > 0 {
                        format!(
                            "{}\n\n{skipped} scheduled occurrence(s) were skipped while this thread was unavailable.",
                            current.reason,
                        )
                    } else {
                        current.reason
                    };
                    let push_key = format!("schedule:{schedule_id}");
                    crate::direct::insert_system_direct_push_with_key_conn(
                        conn, &job_id, &run_id, &content, DeliveryUrgency::Steer, Some(&push_key),
                    ).await?;
                } else {
                    conn.execute(
                        "UPDATE wake_schedules SET last_evaluated_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now, schedule_id.as_str()],
                    ).await?;
                    return Ok((false, None));
                }
                job_to_nudge = Some(job_id);
            }
            let cancel_reason = cancel_reason.as_deref().or_else(||
                (is_live && !active).then_some("owning thread is not active")
            );
            let state = if cancel_reason.is_some() {
                "cancelled"
            } else if is_live {
                "fired"
            } else {
                "active"
            };
            conn.execute(
                "UPDATE wake_schedules SET last_fired_occurrence_at = ?1, last_evaluated_at = ?2,
                    updated_at = ?2, state = ?3, live_cancel_reason = ?4 WHERE id = ?5",
                params![due.filter(|_| cancel_reason.is_none()), now, state, cancel_reason, schedule_id.as_str()],
            ).await?;
            Ok((cancel_reason.is_some() || job_to_nudge.is_some(), job_to_nudge))
        })
    }).await.map_err(|error| error.to_string())?;
    if let Some(job_id) = outcome.1 {
        runtime.host.nudge(&job_id, DeliveryUrgency::Steer)?;
    }
    Ok(outcome.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    const EVERY_MS: i64 = 5 * 60 * 1_000;

    async fn schedule_fixture() -> (LocalDb, WakeSchedule) {
        let db = crate::storage::migrated_test_db("wake-schedules.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','P','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('thread','p','general','active','none',1,1);",
        )
        .await
        .unwrap();
        let schedule = create_wake_schedule(&db, "thread", EVERY_MS, "check later", "agent")
            .await
            .unwrap();
        (db, schedule)
    }

    #[test]
    fn fresh_schedule_is_not_due_until_one_interval_after_creation() {
        let created = 100;
        let anchor = created + EVERY_MS / 1_000;
        let schedule = WakeSchedule {
            id: "s".into(),
            home_kind: "thread".into(),
            home_id: "t".into(),
            every_ms: EVERY_MS,
            anchor_at: anchor,
            reason: "reason".into(),
            state: "active".into(),
            last_fired_occurrence_at: None,
            last_evaluated_at: None,
            created_by: "agent".into(),
            created_at: created,
            updated_at: created,
            live_target: None,
            live_project: None,
            live_delay_secs: None,
            live_at: None,
            live_cancel_reason: None,
        };
        assert_eq!(schedule.due_at(created), None);
        assert_eq!(schedule.due_at(anchor - 1), None);
        assert_eq!(schedule.due_at(anchor), Some(anchor));
        assert_eq!(
            schedule.next_due_at(anchor),
            Some(anchor + EVERY_MS / 1_000)
        );
    }

    #[tokio::test]
    async fn creation_persists_first_occurrence_one_interval_out() {
        let (db, created) = schedule_fixture().await;
        let persisted = list_wake_schedules(&db, "thread")
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(persisted.anchor_at, persisted.created_at + EVERY_MS / 1_000);
        assert_eq!(created, persisted);
        assert_eq!(persisted.due_at(persisted.created_at + 1), None);
        assert_live_schedule_deadline(&db, created).await;
    }

    #[tokio::test]
    async fn mute_and_unmute_before_first_occurrence_preserves_the_cursor() {
        let (db, created) = schedule_fixture().await;
        assert!(mute_wake_schedule(&db, "thread", &created.id)
            .await
            .unwrap());
        assert!(unmute_wake_schedule(&db, "thread", &created.id)
            .await
            .unwrap());
        let persisted = list_wake_schedules(&db, "thread")
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(persisted.state, "active");
        assert_eq!(persisted.last_fired_occurrence_at, None);
        assert_eq!(persisted.due_at(persisted.anchor_at - 1), None);
        assert_eq!(
            persisted.due_at(persisted.anchor_at),
            Some(persisted.anchor_at)
        );
    }
    async fn assert_live_schedule_deadline(db: &LocalDb, recurring: WakeSchedule) {
        let live =
            create_live_wake_schedule(db, "thread", "check logs", "agent", "target", "P", 900)
                .await
                .unwrap();
        assert_eq!(
            load_pending_live_wake_schedules(db).await.unwrap(),
            vec![live.clone()]
        );
        assert_eq!(
            load_active_wake_schedules(db).await.unwrap(),
            vec![recurring]
        );
        assert_eq!(live.due_at(i64::MAX), None);
        assert!(mute_wake_schedule(db, "thread", &live.id).await.unwrap());
        let muted = load_pending_live_wake_schedules(db).await.unwrap();
        assert_eq!(muted[0].id, live.id);
        assert_eq!(muted[0].state, "muted");
        assert!(latch_live_wake_schedule(db, &live.id, 100).await.unwrap());
        assert!(!latch_live_wake_schedule(db, &live.id, 200).await.unwrap());
        assert!(load_pending_live_wake_schedules(db)
            .await
            .unwrap()
            .is_empty());
        assert!(!load_active_wake_schedules(db)
            .await
            .unwrap()
            .iter()
            .any(|row| row.id == live.id));
        assert!(unmute_wake_schedule(db, "thread", &live.id).await.unwrap());
        let live = load_active_wake_schedules(db)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.id == live.id)
            .unwrap();
        assert_eq!(live.live_target.as_deref(), Some("target"));
        assert_eq!(live.live_project.as_deref(), Some("P"));
        assert_eq!(live.live_at, Some(100));
        assert_eq!(live.next_due_at(999), Some(1000));
        assert_eq!(live.due_at(999), None);
        assert_eq!(live.due_at(1000), Some(1000));
        assert_eq!(live.due_at(2000), Some(1000));
        assert_eq!(live.next_due_at(1000), None);
    }

    #[test]
    fn anchored_occurrences_do_not_drift_when_evaluated_late() {
        assert_eq!(due_occurrence(100, 10_000, 137), Some(130));
        assert_eq!(next_occurrence(100, 10_000, 137), Some(140));
    }
    #[test]
    fn exact_boundary_is_due_and_next_is_strictly_later() {
        assert_eq!(due_occurrence(100, 10_000, 130), Some(130));
        assert_eq!(next_occurrence(100, 10_000, 130), Some(140));
    }
    #[test]
    fn downtime_collapses_to_latest_occurrence() {
        assert_eq!(due_occurrence(0, 6 * 60 * 60 * 1_000, 86_401), Some(86_400));
    }
    #[test]
    fn cursor_suppresses_old_occurrences_after_unmute() {
        let schedule = WakeSchedule {
            id: "s".into(),
            home_kind: "thread".into(),
            home_id: "t".into(),
            every_ms: 10_000,
            anchor_at: 100,
            reason: "reason".into(),
            state: "active".into(),
            last_fired_occurrence_at: Some(130),
            last_evaluated_at: None,
            created_by: "agent".into(),
            created_at: 100,
            updated_at: 100,
            live_target: None,
            live_project: None,
            live_delay_secs: None,
            live_at: None,
            live_cancel_reason: None,
        };
        assert_eq!(schedule.due_at(139), None);
        assert_eq!(schedule.due_at(140), Some(140));
    }
}
