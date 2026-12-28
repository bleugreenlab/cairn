use crate::agent_process::process::{GoalPause, GoalPauseOwner, PauseIntent};
use crate::execution::jobs::GoalReactivation;
use crate::models::DelegatedStatus;
use crate::orchestrator::Orchestrator;
use cairn_common::ids;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

use super::common::{block_on, refresh_packet_state, select_optional_text, ParentRunContext};
use super::operator_park::{
    any_park_reported, claim_park_report, current_park, mark_parks_delivered,
    release_own_report_claims, OperatorPark,
};
use super::results::{render_task_result, task_artifact_uri, task_result};
use crate::orchestrator::attention_push::{
    latest_push_fingerprint, push_with_fingerprint, Boundary, Wake,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum DelegatedWaitPark {
    Parked,
    Superseded,
}

const SPAWNING_TURN_AT_HEAD: &str = "SELECT t.state, t.yield_reason
     FROM jobs j JOIN turns t ON t.id = j.current_turn_id
     WHERE j.id = ?1 AND t.id = ?2 LIMIT 1";

fn spawning_turn_can_park(state: &str, yield_reason: Option<&str>) -> bool {
    state == "running" || (state == "yielded" && yield_reason == Some("dependency_wait"))
}

#[doc(hidden)]
pub fn prepare_parent_for_delegated_wait(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    packet: &crate::models::DelegatedWorkPacket,
) -> Result<DelegatedWaitPark, String> {
    let pred_turn_id = packet
        .parent_turn_id
        .as_deref()
        .ok_or_else(|| "Cannot park delegated wait without a durable parent turn".to_string())?;
    let db = {
        let dbs = orch.db.clone();
        let job_id = parent_ctx.job_id.clone();
        block_on(async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        })?
    };
    let standing = block_on({
        let (db, job, turn) = (
            db.clone(),
            parent_ctx.job_id.clone(),
            pred_turn_id.to_string(),
        );
        async move {
            db.query_opt(SPAWNING_TURN_AT_HEAD, (job, turn), |row| {
                Ok((row.text(0)?, row.opt_text(1)?))
            })
            .await
            .map_err(|e| e.to_string())
        }
    })?;
    if !standing.is_some_and(|(state, reason)| spawning_turn_can_park(&state, reason.as_deref())) {
        return Ok(DelegatedWaitPark::Superseded);
    }

    // WHY: Codex may continue a goal as soon as it sees idle; pause it before publishing the yield.
    let goal_pause = crate::backends::stdin::pause_goal_for_durable_wait(
        &orch.process_state,
        &parent_ctx.run_id,
        PauseIntent::Stake(GoalPause::Owned(GoalPauseOwner::DependencyWait {
            parked_turn_id: pred_turn_id.to_string(),
        })),
    )?;
    let parked = block_on(prepare_parent_for_delegated_wait_db(
        db.clone(),
        pred_turn_id.to_string(),
        parent_ctx.job_id.clone(),
    ));
    if !matches!(parked, Ok(DelegatedWaitPark::Parked)) {
        if let Err(error) = crate::backends::stdin::restore_goal_after_failed_durable_wait(
            &orch.process_state,
            &parent_ctx.run_id,
            goal_pause,
        ) {
            log::warn!(
                "Could not restore the goal of run {} after its delegated wait did not park: {error}",
                parent_ctx.run_id
            );
        }
        return parked;
    }
    let change = block_on({
        let db = db.clone();
        let turn_id = pred_turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(DelegatedWaitPark::Parked)
}

#[doc(hidden)]
pub async fn prepare_parent_for_delegated_wait_db(
    db: std::sync::Arc<LocalDb>,
    pred_turn_id: String,
    parent_job_id: String,
) -> Result<DelegatedWaitPark, String> {
    db.write(|conn| {
        let pred_turn_id = pred_turn_id.clone();
        let parent_job_id = parent_job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    SPAWNING_TURN_AT_HEAD,
                    (parent_job_id.as_str(), pred_turn_id.as_str()),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(DelegatedWaitPark::Superseded);
            };
            let (turn_state, yield_reason) = (row.text(0)?, row.opt_text(1)?);
            drop(rows);
            if !spawning_turn_can_park(&turn_state, yield_reason.as_deref()) {
                return Ok(DelegatedWaitPark::Superseded);
            }

            if turn_state == "running" {
                let now = chrono::Utc::now().timestamp() as i32;
                conn.execute(
                    "
                    UPDATE turns
                    SET state = 'yielded',
                        yield_reason = 'dependency_wait',
                        ended_at = ?1,
                        updated_at = ?1
                    WHERE id = ?2
                    ",
                    (now, pred_turn_id.as_str()),
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::turn_state_written(
                    conn,
                    &pred_turn_id,
                    cairn_db::stored_status::notifications::FailureOwner::Operator,
                )
                .await?;
                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                    conn,
                    &pred_turn_id,
                    cairn_db::stored_status::jobs::HeadTurn::Idle,
                    i64::from(now),
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &parent_job_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                chrono::Utc::now().timestamp(),
            )
            .await?;
            Ok(DelegatedWaitPark::Parked)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn next_turn_sequence(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT MAX(sequence) FROM turns WHERE session_id = ?1",
            (session_id,),
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        cairn_core_base::storage::DbError::Row("missing turn sequence".to_string())
    })?;
    Ok(row.opt_i64(0)?.unwrap_or(0) + 1)
}

async fn query_successor_turn(
    conn: &cairn_core_base::storage::TrackedConnection,
    predecessor_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "
            SELECT id
            FROM turns
            WHERE predecessor_id = ?1
            ORDER BY sequence ASC
            LIMIT 1
            ",
            (predecessor_id,),
        )
        .await?;
    cairn_core_base::storage::next_text(&mut rows, 0).await
}

pub(super) fn schedule_deferred_parent_suspend_for_delegated_wait(
    orch: Orchestrator,
    parent_run_id: String,
    parent_job_id: String,
    child_job_id: String,
    turn_owner: Option<crate::agent_process::process::ProcessTurnOwner>,
) {
    let after_park_orch = orch.clone();
    crate::orchestrator::lifecycle::suspend_owned_run_after_handoff_then(
        &orch,
        &parent_run_id,
        "delegated_wait_suspended",
        turn_owner,
        move |parked| async move {
            if parked.is_err() {
                return;
            }
            let worker_orch = after_park_orch;
            let worker_parent_job_id = parent_job_id.clone();
            let worker_child_job_id = child_job_id.clone();
            let checked = tokio::task::spawn_blocking(move || {
                resume_suspended_parent_after_task_completion(&worker_orch, &worker_child_job_id)
            })
            .await;
            match checked {
                Ok(Ok(())) => {}
                Ok(Err(error)) => log::warn!(
                    "Post-suspend resume check failed for parent job {worker_parent_job_id} via child {child_job_id}: {error}"
                ),
                Err(join_error) => log::warn!(
                    "Post-suspend resume check panicked for parent job {worker_parent_job_id}: {join_error}"
                ),
            }
        },
    );
}

fn packet_ended(status: &DelegatedStatus) -> bool {
    matches!(
        status,
        DelegatedStatus::Completed | DelegatedStatus::Failed | DelegatedStatus::Cancelled
    )
}

async fn packet_park(
    db: &LocalDb,
    packet: &crate::models::DelegatedWorkPacket,
) -> Option<OperatorPark> {
    if packet_ended(&packet.status) {
        return None;
    }
    current_park(db, packet.result_artifact_job_id.as_deref()?).await
}

async fn packet_reportable(db: &LocalDb, packet: &crate::models::DelegatedWorkPacket) -> bool {
    packet_ended(&packet.status) || packet_park(db, packet).await.is_some()
}

async fn owe_packets_by_notice(db: &LocalDb, execution_id: &str, packet_ids: &[String]) {
    for packet_id in packet_ids {
        if let Err(error) = cairn_workflow::delegated_packets::update_db(
            db,
            execution_id,
            packet_id,
            &cairn_workflow::delegated_packets::PacketChange {
                owed_by_notice: true,
                ..Default::default()
            },
        )
        .await
        {
            log::warn!(
                "Could not record parked task packet {packet_id} as owed by notice: {error}"
            );
        }
    }
}

// WHY: Commit the resume marker before claiming parks, then record notice debt after those claims so a competing notice cannot report an untold park.
#[doc(hidden)]
pub async fn claim_parks_answered_by_resume(
    db: &LocalDb,
    execution_id: &str,
    packets: &[crate::models::DelegatedWorkPacket],
) -> Vec<String> {
    let mut parked = Vec::new();
    let mut claimed = Vec::new();
    for packet in packets {
        if let Some(park) = packet_park(db, packet).await {
            if claim_park_report(db, &park.id).await {
                claimed.push(park.id.clone());
            } else {
                log::error!(
                    "Task park {} of packet {} was reported by another path after this resume \
                     claimed its parent's dependency boundary; the parent may be told twice",
                    park.id,
                    packet.id
                );
            }
            parked.push(packet.id.clone());
        }
    }
    owe_packets_by_notice(db, execution_id, &parked).await;
    claimed
}

async fn delegated_result_text(
    db: &LocalDb,
    packet: &crate::models::DelegatedWorkPacket,
) -> String {
    let Some(job_id) = packet.result_artifact_job_id.as_deref() else {
        return format!(
            "Delegated task '{}' has no materialized result.",
            packet.title
        );
    };
    let result = match task_result(db, job_id, &packet.output_contract.artifact_name()).await {
        Ok(result) => result,
        Err(error) => return format!("Cannot read result for task '{}': {error}", packet.title),
    };
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await
        .ok()
        .flatten();
    let text = render_task_result(&packet.title, home.as_deref(), &result);
    cairn_common::delivery::cut_to_reference(
        &text,
        cairn_common::delivery::WINDOW_SHARE_MAX_DELIVERY_BYTES,
        &home.map_or_else(
            || cairn_common::delivery::TRANSCRIPT_ADDRESS.to_string(),
            |home| format!("{home}/artifact"),
        ),
    )
    .into_owned()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResumeMode {
    Live,
    Repair,
}

async fn task_finished_at(db: &LocalDb, job_id: &str) -> Result<Option<i64>, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT ended_at FROM turns
                     WHERE job_id = ?1
                     ORDER BY created_at DESC, sequence DESC LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.opt_i64(0),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| format!("Failed to load task completion time: {e}"))
}

fn delayed_delivery_notice(finished_at: Option<i64>) -> String {
    let when = finished_at
        .and_then(|secs| chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0))
        .map(|at| format!("at {}", at.format("%Y-%m-%d %H:%M UTC")))
        .unwrap_or_else(|| "long before this delivery".to_string());
    format!(
        "Delayed delivery: this task finished {when}. A defect (fixed in cairn/5058) kept \
         this thread from being woken when it finished; read this result as history, not \
         as fresh news."
    )
}

async fn render_delegated_results(
    db: &std::sync::Arc<LocalDb>,
    packets: Vec<crate::models::DelegatedWorkPacket>,
    mode: ResumeMode,
) -> Result<Vec<(crate::models::DelegatedWorkPacket, String)>, String> {
    let mut rendered = Vec::with_capacity(packets.len());
    for packet in packets {
        let result = delegated_result_text(db, &packet).await;
        let result = match (mode, packet.result_artifact_job_id.as_deref()) {
            (ResumeMode::Repair, Some(job_id)) => format!(
                "{}\n\n{}",
                delayed_delivery_notice(task_finished_at(db, job_id).await?),
                result
            ),
            _ => result,
        };
        rendered.push((packet, result));
    }
    Ok(rendered)
}

fn format_delegated_resume_message(
    packets: &[(crate::models::DelegatedWorkPacket, String)],
) -> String {
    if packets.len() == 1 {
        let (packet, result) = &packets[0];
        return format!("Delegated task '{}' result:\n\n{}", packet.title, result);
    }

    packets
        .iter()
        .enumerate()
        .map(|(i, (packet, result))| format!("## Task {}: {}\n\n{}", i + 1, packet.title, result))
        .collect::<Vec<_>>()
        .join("\n\n---\n\n")
}

fn format_delegated_tool_result(
    packets: &[(crate::models::DelegatedWorkPacket, String)],
) -> String {
    if packets.len() == 1 {
        return packets[0].1.clone();
    }
    format_delegated_resume_message(packets)
}

#[derive(Debug)]
#[doc(hidden)]
pub struct TaskToolResultDelivery {
    run_id: String,
    session_id: String,
    pub tool_use_id: String,
    pub content: String,
    is_error: bool,
}

// WHY: Recovery must see the delivery before its durable marker exists and through launch; an in-memory guard cannot survive its process.
#[derive(Debug, Clone, Default)]
pub struct ParentResumesInFlight {
    entries: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    #[cfg(any(test, feature = "test-utils"))]
    fail_next_prepare: std::sync::Arc<std::sync::atomic::AtomicBool>,
    #[cfg(any(test, feature = "test-utils"))]
    pause_before_claim: std::sync::Arc<std::sync::Mutex<Option<ClaimPause>>>,
    #[cfg(any(test, feature = "test-utils"))]
    pause_before_set_aside_launch: std::sync::Arc<std::sync::Mutex<Option<ClaimPause>>>,
}

#[cfg(any(test, feature = "test-utils"))]
type ClaimPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

impl ParentResumesInFlight {
    fn entries(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, usize>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn fail_next_prepare(&self) {
        self.fail_next_prepare
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn take_injected_prepare_failure(&self) -> bool {
        self.fail_next_prepare
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn pause_next_before_claim(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (paused, held) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        *self
            .pause_before_claim
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some((paused, resumed));
        (held, resume)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn take_pause_before_claim(&self) -> Option<ClaimPause> {
        self.pause_before_claim
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn pause_next_before_set_aside_launch(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (paused, held) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        *self
            .pause_before_set_aside_launch
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some((paused, resumed));
        (held, resume)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn take_pause_before_set_aside_launch(&self) -> Option<ClaimPause> {
        self.pause_before_set_aside_launch
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    fn begin(&self, parent_job_id: &str) -> InFlightResume {
        *self.entries().entry(parent_job_id.to_string()).or_default() += 1;
        InFlightResume {
            set: self.clone(),
            parent_job_id: parent_job_id.to_string(),
        }
    }

    fn begin_alone(&self, parent_job_id: &str) -> Option<InFlightResume> {
        let mut entries = self.entries();
        if entries.get(parent_job_id).is_some_and(|count| *count > 0) {
            return None;
        }
        entries.insert(parent_job_id.to_string(), 1);
        drop(entries);
        Some(InFlightResume {
            set: self.clone(),
            parent_job_id: parent_job_id.to_string(),
        })
    }
}

#[derive(Debug)]
struct InFlightResume {
    set: ParentResumesInFlight,
    parent_job_id: String,
}

impl Drop for InFlightResume {
    fn drop(&mut self) {
        let mut entries = self.set.entries();
        if let Some(count) = entries.get_mut(&self.parent_job_id) {
            *count -= 1;
            if *count == 0 {
                entries.remove(&self.parent_job_id);
            }
        }
    }
}

#[derive(Debug)]
struct TaskResumeDelivery {
    parent_job_id: String,
    parent_turn_id: String,
    marker_turn_id: String,
    message: String,
    tool_results: Vec<TaskToolResultDelivery>,
    claimed_parks: Vec<String>,
    _in_flight: InFlightResume,
}

#[derive(Debug)]
enum TaskCompletionOutcome {
    Resume(TaskResumeDelivery),
    Notify { recipient: String, wake_idle: bool },
}

async fn notify_spawner_of_task_completion(
    db: &LocalDb,
    execution_id: &str,
    trigger: &crate::models::DelegatedWorkPacket,
    sibling_ids: &[String],
    settled_wake: Wake,
    parks_claimed: bool,
) -> Result<Option<TaskCompletionOutcome>, String> {
    let total = sibling_ids.len();
    let mut ended = 0usize;
    let mut parks = Vec::new();
    for packet_id in sibling_ids {
        let packet = refresh_packet_state(db, execution_id, packet_id)
            .await?
            .ok_or_else(|| format!("Delegated packet disappeared: {}", packet_id))?;
        if packet_ended(&packet.status) {
            ended += 1;
        } else if let Some(park) = packet_park(db, &packet).await {
            parks.push(park.id);
        }
    }
    let settled_count = ended + parks.len();

    let recipient = trigger.parent_job_id.clone();
    if matches!(
        crate::execution::jobs::is_workflow_job(db, &recipient).await,
        Ok(true)
    ) {
        return Ok(None);
    }
    let anchor = trigger
        .parent_turn_id
        .as_deref()
        .unwrap_or(trigger.id.as_str());
    let key = if trigger.background {
        format!("tasks:{anchor}")
    } else {
        format!("tasks:{anchor}:wait")
    };
    let settled = settled_count >= total;

    let content_ref = if total <= 1 {
        let parked = !parks.is_empty();
        match trigger.result_artifact_job_id.as_deref() {
            Some(job_id)
                if parked
                    || matches!(
                        trigger.status,
                        DelegatedStatus::Failed | DelegatedStatus::Cancelled
                    ) =>
            {
                crate::messages::delivery::node_uri_for_job(db, job_id).await
            }
            Some(job_id) => task_artifact_uri(db, job_id).await,
            None => None,
        }
    } else {
        crate::messages::delivery::node_uri_for_job(db, &recipient)
            .await
            .map(|uri| format!("{uri}/tasks"))
    };
    let content_ref = content_ref.unwrap_or_else(|| recipient.clone());

    let (wake, fingerprint) = if ended >= total {
        (settled_wake, format!("complete:{total}"))
    } else if settled {
        if !parks_claimed {
            let mut told = false;
            for park in &parks {
                told |= claim_park_report(db, park).await;
            }
            if !told {
                return Ok(None);
            }
        }
        let wake = if super::operator_park::parent_stopped_by_operator(db, &recipient).await {
            Wake::Passive
        } else {
            settled_wake
        };
        (wake, format!("parked:{}", parks.join(",")))
    } else {
        (Wake::Passive, format!("progress:{settled_count}/{total}"))
    };

    let previous = match latest_push_fingerprint(db, &recipient, &key).await {
        Ok(previous) => previous,
        Err(error) => {
            release_own_report_claims(db, &parks).await;
            return Err(error.to_string());
        }
    };
    if previous.flatten().as_deref() == Some(fingerprint.as_str()) {
        mark_parks_delivered(db, &parks).await;
        return Ok(None);
    }

    let pushed = push_with_fingerprint(
        db,
        &recipient,
        &content_ref,
        wake,
        Boundary::Event,
        &key,
        Some(&fingerprint),
    )
    .await;
    let (_, effective) = match pushed {
        Ok(pushed) => pushed,
        Err(error) => {
            release_own_report_claims(db, &parks).await;
            return Err(error.to_string());
        }
    };
    mark_parks_delivered(db, &parks).await;

    Ok(Some(TaskCompletionOutcome::Notify {
        recipient,
        wake_idle: effective.wakes_idle(),
    }))
}

#[doc(hidden)]
pub async fn owed_batch_wake(
    db: &LocalDb,
    anchor: &str,
    park_reported: bool,
) -> Result<Option<Wake>, String> {
    let row = db
        .query_opt(
            "SELECT t.end_reason,
                    EXISTS (SELECT 1 FROM turns m
                            WHERE m.predecessor_id = t.id
                              AND m.start_reason = 'dependency_unblock')
             FROM turns t WHERE t.id = ?1",
            (anchor.to_string(),),
            |row| Ok((row.opt_text(0)?, row.i64(1)? != 0)),
        )
        .await
        .map_err(|e| format!("Failed to read the delegated wait's anchor: {e}"))?;
    Ok(match row {
        Some((_, true)) if !park_reported => None,
        Some((end_reason, false)) if end_reason.as_deref() == Some("user_stop") => {
            Some(Wake::Passive)
        }
        Some(_) | None => Some(Wake::Wake),
    })
}

pub(super) async fn spawning_turn_receives_answer(
    db: &LocalDb,
    parent_job_id: &str,
    turn_id: &str,
) -> bool {
    match db
        .query_opt(
            SPAWNING_TURN_AT_HEAD,
            (parent_job_id.to_string(), turn_id.to_string()),
            |row| row.text(0),
        )
        .await
    {
        Ok(state) => state.as_deref() == Some("running"),
        Err(error) => {
            log::warn!(
                "Could not read whether turn {turn_id} still heads job {parent_job_id}: {error}"
            );
            true
        }
    }
}

#[doc(hidden)]
pub fn mark_owed_by_notice(orch: &Orchestrator, children: Vec<(String, String)>) {
    if let Err(error) = try_mark_owed_by_notice(orch, children) {
        log::warn!("{error}");
    }
}

pub(super) fn try_mark_owed_by_notice(
    orch: &Orchestrator,
    children: Vec<(String, String)>,
) -> Result<(), String> {
    let mut failures = Vec::new();
    for (child_job_id, packet_id) in children {
        let dbs = orch.db.clone();
        let child = child_job_id.clone();
        let marked = block_on(async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &child)
                .await
                .map_err(|e| e.to_string())?;
            let Some(execution_id) =
                select_optional_text(&db, "SELECT execution_id FROM jobs WHERE id = ?1", &child)
                    .await
                    .map_err(|e| e.to_string())?
            else {
                return Ok(());
            };
            cairn_workflow::delegated_packets::update_db(
                &db,
                &execution_id,
                &packet_id,
                &cairn_workflow::delegated_packets::PacketChange {
                    owed_by_notice: true,
                    ..Default::default()
                },
            )
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
        });
        if let Err(error) = marked {
            failures.push(format!(
                "Could not record task {child_job_id}'s result as owed by notice: {error}"
            ));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

#[doc(hidden)]
pub fn set_aside_tasks_text(addresses: &[String], from: Option<&str>) -> String {
    let (tasks, are, them) = if addresses.len() == 1 {
        ("task", "is", "it")
    } else {
        ("tasks", "are", "them")
    };
    let at = if addresses.is_empty() {
        String::new()
    } else {
        format!(
            " ({})",
            addresses
                .iter()
                .map(|address| format!("`{address}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let Some(from) = from else {
        return format!(
            "Your turn ended before the wait on your sub-agent {tasks}{at} answered, so Cairn set the wait aside. The {tasks} {are} still running, and each address shows where its task stands now. Their results arrive in this job as a notice when they settle. Spawning {them} again would start the same work a second time."
        );
    };
    format!(
        "The wait on your sub-agent {tasks}{at} was set aside so a message from {from} could reach you, and that message follows. The {tasks} {are} still running, and each address shows where its task stands now. Their results arrive in this job as a notice when they settle. Spawning {them} again would start the same work a second time; if the message means you no longer need one, stop it at its address with action:\"stop\"."
    )
}

#[doc(hidden)]
pub fn release_task_wait_for_message(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    job_id: &str,
    anchor_turn_id: &str,
    message: &crate::messages::delivery::MessageRef,
) -> Result<Option<Vec<String>>, String> {
    if crate::threads::is_dormant_thread_session_sync(db, job_id) {
        return Ok(None);
    }
    let launch_lock = orch.job_launch_lock(job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let released = block_on({
        let (db, job, anchor) = (db.clone(), job_id.to_string(), anchor_turn_id.to_string());
        async move { release_task_wait_db(&db, &job, &anchor).await }
    })?;
    let Some(packets) = released else {
        return Ok(None);
    };
    let (addresses, origin_run_id, session_id, change) = block_on({
        let (db, job, anchor) = (db.clone(), job_id.to_string(), anchor_turn_id.to_string());
        let children: Vec<String> = packets
            .iter()
            .filter_map(|packet| packet.result_artifact_job_id.clone())
            .collect();
        async move {
            let mut addresses = Vec::with_capacity(children.len());
            for child in &children {
                if let Ok(Some(home)) =
                    cairn_core_base::jobs::queries::home_uri_for_job(&db, child).await
                {
                    addresses.push(home);
                }
            }
            let origin_run_id =
                select_optional_text(&db, "SELECT run_id FROM turns WHERE id = ?1", &anchor)
                    .await
                    .map_err(|e| format!("Failed to load anchor turn run: {e}"))?;
            let session_id = select_optional_text(
                &db,
                "SELECT current_session_id FROM jobs WHERE id = ?1",
                &job,
            )
            .await
            .map_err(|e| format!("Failed to load parent session: {e}"))?;
            let change = crate::notify::turn_db_change_for_id(&db, &anchor, "update").await;
            Ok::<_, String>((addresses, origin_run_id, session_id, change))
        }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    let text = set_aside_tasks_text(&addresses, Some(&message.from));
    let mut suppress_user_event = false;
    if let (Some(run_id), Some(session_id)) = (origin_run_id.as_deref(), session_id.as_deref()) {
        let now = chrono::Utc::now().timestamp() as i32;
        let mut answered = std::collections::HashSet::new();
        for tool_use_id in packets
            .iter()
            .filter_map(|packet| packet.parent_tool_use_id.as_deref())
        {
            if !answered.insert(tool_use_id) {
                continue;
            }
            let stored = block_on({
                let (db, run, tool) = (db.clone(), run_id.to_string(), tool_use_id.to_string());
                async move { Ok::<_, String>(tool_result_stored(&db, &run, &tool).await) }
            })
            .unwrap_or(false);
            if stored {
                continue;
            }
            match crate::execution::jobs::store_blocking_write_result_with_resolution(
                orch,
                run_id,
                session_id,
                tool_use_id,
                crate::resource_support::blocking::BlockingResult::from(text.clone()),
                false,
                now,
                Some(anchor_turn_id),
                None,
            ) {
                Ok(()) => suppress_user_event = true,
                Err(error) => {
                    log::warn!("Failed to store the set-aside task tool_result: {error}");
                    suppress_user_event = false;
                    break;
                }
            }
        }
    }
    #[cfg(any(test, feature = "test-utils"))]
    if let Some((paused, resume)) = orch
        .parent_resumes_in_flight
        .take_pause_before_set_aside_launch()
    {
        let _ = paused.send(());
        let _ = resume.blocking_recv();
    }
    let launched = crate::execution::jobs::continue_job_launch_locked_for_set_aside(
        orch,
        job_id,
        &text,
        crate::execution::jobs::ResumeContext {
            suppress_user_event,
            goal_reactivation: Some(GoalReactivation::OwnedConditionResolved(
                GoalPauseOwner::DependencyWait {
                    parked_turn_id: anchor_turn_id.to_string(),
                },
            )),
            ..Default::default()
        },
        launch_guard,
    );
    if let Some(child) = packets
        .iter()
        .find_map(|packet| packet.result_artifact_job_id.clone())
    {
        deliver_owed_batch_if_settled(orch.clone(), child);
    }
    launched.map_err(|error| {
        format!("its wait on its sub-agent tasks was set aside, but it did not continue: {error}")
    })?;
    Ok(Some(addresses))
}

#[doc(hidden)]
pub async fn release_task_wait_db(
    db: &LocalDb,
    job_id: &str,
    anchor_turn_id: &str,
) -> Result<Option<Vec<crate::models::DelegatedWorkPacket>>, String> {
    let (job, anchor) = (job_id.to_string(), anchor_turn_id.to_string());
    db.write(move |conn| {
        let (job, anchor) = (job.clone(), anchor.clone());
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            let ended = conn
                .execute(
                    "UPDATE turns SET state = 'complete', end_reason = ?3, updated_at = ?4
                      WHERE id = ?2 AND state = 'yielded' AND yield_reason = 'dependency_wait'
                        AND id = (SELECT current_turn_id FROM jobs WHERE id = ?1)",
                    cairn_db::turso::params![
                        job.as_str(),
                        anchor.as_str(),
                        crate::models::TurnEndReason::SetAsideForMessage.to_string(),
                        now
                    ],
                )
                .await?;
            if ended == 0 {
                return Ok(None);
            }
            let mut rows = conn
                .query(
                    "SELECT execution_id FROM jobs WHERE id = ?1",
                    cairn_db::turso::params![job.as_str()],
                )
                .await?;
            let execution_id = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            drop(rows);
            let execution_id = execution_id.ok_or_else(|| {
                cairn_core_base::storage::DbError::internal(format!(
                    "job {job} has no execution, so its tasks' results cannot be owed by notice"
                ))
            })?;
            let packets: Vec<_> = cairn_workflow::delegated_packets::list(conn, &execution_id)
                .await?
                .into_iter()
                .filter(|packet| {
                    packet.parent_job_id == job
                        && packet.parent_turn_id.as_deref() == Some(anchor.as_str())
                        && !packet.background
                })
                .collect();
            for packet in &packets {
                cairn_workflow::delegated_packets::update(
                    conn,
                    &execution_id,
                    &packet.id,
                    &cairn_workflow::delegated_packets::PacketChange {
                        owed_by_notice: true,
                        ..Default::default()
                    },
                )
                .await?;
            }
            let _ = cairn_db::stored_status::notifications::turn_state_written(
                conn,
                &anchor,
                cairn_db::stored_status::notifications::FailureOwner::Operator,
            )
            .await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &job,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            Ok(Some(packets))
        })
    })
    .await
    .map_err(|e| format!("Failed to set aside the task wait: {e}"))
}

pub(super) fn deliver_owed_batch_if_settled(orch: Orchestrator, child_job_id: String) {
    cairn_common::task::spawn(async move {
        let checked = tokio::task::spawn_blocking(move || {
            resume_suspended_parent_after_task_completion(&orch, &child_job_id)
                .map_err(|error| format!("via child {child_job_id}: {error}"))
        })
        .await;
        match checked {
            Ok(Ok(())) => {}
            Ok(Err(error)) => log::warn!("Owed task delivery check failed {error}"),
            Err(join_error) => log::warn!("Owed task delivery check panicked: {join_error}"),
        }
    });
}

#[doc(hidden)]
pub fn task_tool_result_deliveries(
    run_id: &str,
    session_id: &str,
    rendered_packets: &[(crate::models::DelegatedWorkPacket, String)],
    stopped: &[String],
) -> Option<Vec<TaskToolResultDelivery>> {
    let mut groups: Vec<(String, Vec<(crate::models::DelegatedWorkPacket, String)>)> = Vec::new();
    for (packet, result) in rendered_packets.iter().cloned() {
        let tool_use_id = packet.parent_tool_use_id.clone()?;
        if let Some((_, group)) = groups.iter_mut().find(|(id, _)| id == &tool_use_id) {
            group.push((packet, result));
        } else {
            groups.push((tool_use_id, vec![(packet, result)]));
        }
    }

    Some(
        groups
            .into_iter()
            .map(|(tool_use_id, group)| {
                let is_error = group.iter().any(|(packet, _)| {
                    matches!(
                        packet.status,
                        DelegatedStatus::Failed | DelegatedStatus::Cancelled
                    ) && !stopped.contains(&packet.id)
                });
                TaskToolResultDelivery {
                    run_id: run_id.to_string(),
                    session_id: session_id.to_string(),
                    tool_use_id,
                    content: format_delegated_tool_result(&group),
                    is_error,
                }
            })
            .collect(),
    )
}

#[doc(hidden)]
pub fn delegated_sibling_ids(
    packets: &[crate::models::DelegatedWorkPacket],
    trigger: &crate::models::DelegatedWorkPacket,
) -> Vec<String> {
    packets
        .iter()
        .filter(|candidate| {
            candidate.parent_job_id == trigger.parent_job_id
                && candidate.background == trigger.background
                && candidate.origin == trigger.origin
                && match trigger.parent_turn_id.as_deref() {
                    Some(anchor) => candidate.parent_turn_id.as_deref() == Some(anchor),
                    None => candidate.id == trigger.id,
                }
        })
        .map(|candidate| candidate.id.clone())
        .collect()
}

#[doc(hidden)]
pub async fn claim_dependency_unblock(
    db: &LocalDb,
    parent_job_id: &str,
    predecessor_id: &str,
) -> Result<Option<String>, String> {
    let parent_job_id = parent_job_id.to_string();
    let predecessor_id = predecessor_id.to_string();
    db.write(|conn| {
        let parent_job_id = parent_job_id.clone();
        let predecessor_id = predecessor_id.clone();
        Box::pin(async move {
            if let Some(successor_id) = query_successor_turn(conn, &predecessor_id).await? {
                let now = chrono::Utc::now().timestamp() as i32;
                let affected = conn
                    .execute(
                        "UPDATE turns SET state = 'complete', ended_at = ?1, updated_at = ?1
                     WHERE id = ?2 AND state = 'pending'
                       AND ?2 = (SELECT current_turn_id FROM jobs WHERE id = ?3)",
                        (now, successor_id.as_str(), parent_job_id.as_str()),
                    )
                    .await?;
                if affected == 1 {
                    let _ = cairn_db::stored_status::jobs::set_head_turn(
                        conn,
                        &parent_job_id,
                        cairn_db::stored_status::jobs::HeadTurn::ResumeOwed,
                        i64::from(now),
                    )
                    .await?;
                }
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                return Ok((affected == 1).then_some(successor_id));
            }
            let mut rows = conn
                .query(
                    "SELECT t.session_id, t.state, t.yield_reason
                     FROM turns t
                     JOIN jobs j ON j.id = ?1 AND j.current_turn_id = t.id
                     WHERE t.id = ?2 LIMIT 1",
                    (parent_job_id.as_str(), predecessor_id.as_str()),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let session_id = row.text(0)?;
            let state = row.text(1)?;
            let yield_reason = row.opt_text(2)?;
            if state != "yielded" || yield_reason.as_deref() != Some("dependency_wait") {
                return Ok(None);
            }

            let sequence = next_turn_sequence(conn, &session_id).await?;
            let now = chrono::Utc::now().timestamp() as i32;
            let successor_id = ids::mint_child(&parent_job_id);
            conn.execute(
                "INSERT INTO turns (
                    id, session_id, run_id, job_id, sequence, predecessor_id,
                    state, start_reason, created_at, started_at, ended_at, updated_at
                 ) VALUES (?1, ?2, NULL, ?3, ?4, ?5, 'complete',
                           'dependency_unblock', ?6, NULL, ?6, ?6)",
                (
                    successor_id.as_str(),
                    session_id.as_str(),
                    parent_job_id.as_str(),
                    sequence,
                    predecessor_id.as_str(),
                    now,
                ),
            )
            .await?;
            let affected = conn
                .execute(
                    "UPDATE jobs SET current_turn_id = ?1
                 WHERE id = ?2 AND current_turn_id = ?3",
                    (
                        successor_id.as_str(),
                        parent_job_id.as_str(),
                        predecessor_id.as_str(),
                    ),
                )
                .await?;
            if affected != 1 {
                return Err(cairn_core_base::storage::DbError::internal(
                    "dependency-unblock ownership changed during atomic claim".to_string(),
                ));
            }
            let _ = cairn_db::stored_status::notifications::turn_started(
                conn,
                &parent_job_id,
                &successor_id,
                i64::from(now),
            )
            .await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn(
                conn,
                &parent_job_id,
                cairn_db::stored_status::jobs::HeadTurn::ResumeOwed,
                i64::from(now),
            )
            .await?;
            Ok(Some(successor_id))
        })
    })
    .await
    .map_err(|e| format!("Failed to claim resume successor: {}", e))
}

async fn release_unlaunched_dependency_unblock(
    db: &LocalDb,
    parent_job_id: &str,
    marker_turn_id: &str,
) -> Result<bool, String> {
    let now = chrono::Utc::now().timestamp();
    let (job, marker) = (parent_job_id.to_string(), marker_turn_id.to_string());
    db.write(move |conn| {
        let (job, marker) = (job.clone(), marker.clone());
        Box::pin(async move {
            let released = conn
                .execute(
                    "UPDATE turns SET end_reason = 'launch_refused', updated_at = ?3,
                            failure_reason = 'the resume its finished tasks owed did not launch'
                      WHERE id = ?1 AND start_reason = 'dependency_unblock' AND end_reason IS NULL
                        AND id = (SELECT current_turn_id FROM jobs WHERE id = ?2)
                        AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                                         WHERE h.job_id = ?2 AND h.state = 'active' AND h.turn_id = ?1)",
                    cairn_db::turso::params![marker.as_str(), job.as_str(), now],
                )
                .await?
                == 1;
            if released {
                let _ = cairn_db::stored_status::jobs::set_head_turn(
                    conn,
                    &job,
                    cairn_db::stored_status::jobs::HeadTurn::Idle,
                    now,
                )
                .await?;
            }
            Ok(released)
        })
    })
    .await
    .map_err(|e| format!("Failed to release unlaunched dependency unblock: {e}"))
}

pub fn is_call_child(orch: &Orchestrator, job_id: &str) -> bool {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    block_on(async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        let Some(execution_id) =
            select_optional_text(&db, "SELECT execution_id FROM jobs WHERE id = ?1", &job_id)
                .await
                .map_err(|e| e.to_string())?
        else {
            return Ok(false);
        };
        let packet =
            cairn_workflow::delegated_packets::find_by_result_job_db(&db, &execution_id, &job_id)
                .await
                .map_err(|e| e.to_string())?;
        Ok(packet.is_some_and(|packet| packet.origin == crate::models::DelegationOrigin::CallTool))
    })
    .unwrap_or(false)
}

pub fn resume_suspended_parent_after_task_completion(
    orch: &Orchestrator,
    child_job_id: &str,
) -> Result<(), String> {
    resume_parent_after_task_settled(orch, child_job_id, ResumeMode::Live, None)
}

pub fn resume_parked_parent_after_repair(
    orch: &Orchestrator,
    child_job_id: &str,
) -> Result<(), String> {
    resume_parent_after_task_settled(orch, child_job_id, ResumeMode::Repair, None)
}

pub fn resume_stranded_markers(orch: &Orchestrator) -> usize {
    if !orch.startup_readiness.is_ready() {
        return 0;
    }
    let stranded = block_on({
        let db = orch.db.local.clone();
        async move {
            db.query_all(
                "SELECT j.id, m.id, MIN(p.result_artifact_job_id)
                   FROM jobs j
                   JOIN turns m ON m.id = j.current_turn_id
                   JOIN delegated_packets p
                     ON p.execution_id = j.execution_id
                    AND p.parent_job_id = j.id AND p.parent_turn_id = m.predecessor_id
                  WHERE j.status IN ('pending', 'running', 'blocked', 'idle')
                    AND j.head_turn = 'resume_owed'
                    AND m.state = 'complete' AND m.start_reason = 'dependency_unblock'
                    AND m.run_id IS NULL AND m.end_reason IS NULL
                    AND p.result_artifact_job_id IS NOT NULL
                    AND COALESCE(json_extract(p.spec, '$.background'), 0) = 0
                    AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                                     WHERE h.job_id = j.id AND h.state = 'active'
                                       AND h.turn_id = m.id)
                  GROUP BY j.id, m.id, json_extract(p.spec, '$.origin')",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .map_err(|e| e.to_string())
        }
    });
    let stranded = match stranded {
        Ok(stranded) => stranded,
        Err(error) => {
            log::warn!("Could not read resume markers a dead process left unlaunched: {error}");
            return 0;
        }
    };
    let launching = orch.claimed_launch_job_ids();
    let mut asked = 0;
    for (parent_job_id, marker, child_job_id) in stranded {
        if launching.contains(&parent_job_id) {
            continue;
        }
        let Some(_alone) = orch.parent_resumes_in_flight.begin_alone(&parent_job_id) else {
            continue;
        };
        log::info!(
            "Resume marker {marker} heads job {parent_job_id} unlaunched with no delivery in \
             flight; resuming the parent through task {child_job_id}"
        );
        asked += 1;
        if let Err(error) = resume_parent_after_task_settled(
            orch,
            &child_job_id,
            ResumeMode::Repair,
            Some(marker.clone()),
        ) {
            log::warn!("Could not resume the parent stranded on marker {marker}: {error}");
        }
    }
    asked
}

async fn marker_still_owed(
    db: &LocalDb,
    parent_job_id: &str,
    anchor: &str,
    marker: &str,
) -> Result<bool, String> {
    db.query_opt(
        "SELECT 1 FROM jobs j JOIN turns m ON m.id = j.current_turn_id
          WHERE j.id = ?1 AND m.id = ?2 AND m.predecessor_id = ?3
            AND m.state = 'complete' AND m.start_reason = 'dependency_unblock'
            AND m.run_id IS NULL AND m.end_reason IS NULL
            AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                             WHERE h.job_id = j.id AND h.state = 'active' AND h.turn_id = m.id)",
        (
            parent_job_id.to_string(),
            marker.to_string(),
            anchor.to_string(),
        ),
        |row| row.i64(0),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|e| format!("Failed to read resume marker {marker}: {e}"))
}

async fn tool_result_stored(db: &LocalDb, run_id: &str, tool_use_id: &str) -> bool {
    db.query_opt(
        "SELECT 1 FROM events WHERE run_id = ?1 AND event_type = 'tool_result'
            AND json_extract(data, '$.toolUseId') = ?2 LIMIT 1",
        (run_id.to_string(), tool_use_id.to_string()),
        |row| row.i64(0),
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

async fn prepare_resume(
    db: &std::sync::Arc<LocalDb>,
    parent_job_id: &str,
    parent_turn_id: &str,
    grouped_packets: Vec<crate::models::DelegatedWorkPacket>,
    mode: ResumeMode,
) -> Result<(String, Vec<TaskToolResultDelivery>), String> {
    let rendered_packets = render_delegated_results(db, grouped_packets, mode).await?;

    let full_combined = format_delegated_resume_message(&rendered_packets);
    let session_id = select_optional_text(
        db,
        "SELECT current_session_id FROM jobs WHERE id = ?1",
        parent_job_id,
    )
    .await
    .map_err(|e| format!("Failed to load parent session: {}", e))?;
    let origin_run_id =
        select_optional_text(db, "SELECT run_id FROM turns WHERE id = ?1", parent_turn_id)
            .await
            .map_err(|e| format!("Failed to load anchor turn run: {}", e))?;
    let origin_run_id = if origin_run_id.is_some() {
        origin_run_id
    } else if let Some(session_id) = session_id.as_deref() {
        select_optional_text(
            db,
            "SELECT id FROM runs WHERE session_id = ?1 ORDER BY created_at DESC LIMIT 1",
            session_id,
        )
        .await
        .map_err(|e| format!("Failed to load latest session run: {}", e))?
    } else {
        None
    };

    let mut stopped = Vec::new();
    for (packet, _) in &rendered_packets {
        if let Some(job_id) = packet.result_artifact_job_id.as_deref() {
            if super::spawner_stop::task_stop_record(db, job_id)
                .await
                .is_some()
            {
                stopped.push(packet.id.clone());
            }
        }
    }
    let tool_results = match (origin_run_id.as_deref(), session_id.as_deref()) {
        (Some(run_id), Some(session_id)) => {
            task_tool_result_deliveries(run_id, session_id, &rendered_packets, &stopped)
                .unwrap_or_default()
        }
        _ => Vec::new(),
    };
    Ok((full_combined, tool_results))
}

fn resume_parent_after_task_settled(
    orch: &Orchestrator,
    child_job_id: &str,
    mode: ResumeMode,
    stranded_marker: Option<String>,
) -> Result<(), String> {
    let db = {
        let dbs = orch.db.clone();
        let cjid = child_job_id.to_string();
        block_on(async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &cjid)
                .await
                .map_err(|e| e.to_string())
        })?
    };
    let child_job_id = child_job_id.to_string();
    let in_flight = orch.parent_resumes_in_flight.clone();
    let resume = block_on({
        let db = db.clone();
        async move {
            let execution_id = select_optional_text(
                &db,
                "SELECT execution_id FROM jobs WHERE id = ?1",
                &child_job_id,
            )
            .await
            .map_err(|e| format!("Failed to load child execution: {}", e))?;
            let Some(execution_id) = execution_id else {
                return Ok(None);
            };

            let Some(packet) = cairn_workflow::delegated_packets::find_by_result_job_db(
                &db,
                &execution_id,
                &child_job_id,
            )
            .await
            .map_err(|e| format!("Failed to load delegated packet: {}", e))?
            else {
                return Ok(None);
            };

            let refreshed_packet = refresh_packet_state(&db, &execution_id, &packet.id)
                .await?
                .ok_or_else(|| format!("Delegated packet disappeared: {}", packet.id))?;
            if !packet_reportable(&db, &refreshed_packet).await {
                return Ok(None);
            }

            let packets = cairn_workflow::delegated_packets::list_db(&db, &execution_id)
                .await
                .map_err(|e| format!("Failed to load delegated packets: {}", e))?;
            let sibling_ids = delegated_sibling_ids(&packets, &refreshed_packet);

            if refreshed_packet.background {
                if mode == ResumeMode::Repair {
                    return Ok(None);
                }
                return notify_spawner_of_task_completion(
                    &db,
                    &execution_id,
                    &refreshed_packet,
                    &sibling_ids,
                    Wake::Wake,
                    false,
                )
                .await;
            }

            let mut grouped_packets = Vec::with_capacity(sibling_ids.len());
            for packet_id in &sibling_ids {
                let packet = refresh_packet_state(&db, &execution_id, packet_id)
                    .await?
                    .ok_or_else(|| format!("Delegated packet disappeared: {}", packet_id))?;
                if !packet_reportable(&db, &packet).await {
                    log::debug!(
                        "Resume gate: parent job {} still waiting on sibling task {} (status {:?})",
                        refreshed_packet.parent_job_id,
                        packet.id,
                        packet.status
                    );
                    return Ok(None);
                }
                grouped_packets.push(packet);
            }

            let Some(parent_turn_id) = refreshed_packet.parent_turn_id.as_deref() else {
                log::warn!(
                    "Resume gate: delegated packet {} (parent job {}) has no anchor turn; \
                     parent cannot be resumed",
                    refreshed_packet.id,
                    refreshed_packet.parent_job_id
                );
                return Ok(None);
            };
            let in_flight = in_flight.begin(&refreshed_packet.parent_job_id);
            #[cfg(any(test, feature = "test-utils"))]
            if let Some((paused, resume)) = in_flight.set.take_pause_before_claim() {
                let _ = paused.send(());
                let _ = resume.await;
            }
            let marker = match stranded_marker.as_deref() {
                Some(marker) => {
                    marker_still_owed(&db, &refreshed_packet.parent_job_id, parent_turn_id, marker)
                        .await?
                        .then(|| marker.to_string())
                }
                None => {
                    claim_dependency_unblock(&db, &refreshed_packet.parent_job_id, parent_turn_id)
                        .await?
                }
            };
            let Some(marker_turn_id) = marker else {
                if stranded_marker.is_some() {
                    return Ok(None);
                }
                // WHY: A steered message can record notice debt after the snapshot but before this claim loses.
                let mut refreshed = Vec::with_capacity(grouped_packets.len());
                for packet in &grouped_packets {
                    refreshed.push(
                        refresh_packet_state(&db, &execution_id, &packet.id)
                            .await?
                            .unwrap_or_else(|| packet.clone()),
                    );
                }
                let grouped_packets = refreshed;
                let owed = grouped_packets.iter().any(|packet| packet.owed_by_notice);
                if mode == ResumeMode::Repair || !owed {
                    return Ok(None);
                }
                let mut park_reported = false;
                let mut untold_parks = Vec::new();
                for packet in &grouped_packets {
                    if let Some(job_id) = packet.result_artifact_job_id.as_deref() {
                        park_reported |= any_park_reported(&db, job_id).await;
                    }
                    if let Some(park) = packet_park(&db, packet).await {
                        if park.claimable() {
                            untold_parks.push(park.id);
                        }
                    }
                }
                let Some(wake) = owed_batch_wake(&db, parent_turn_id, park_reported).await? else {
                    return Ok(None);
                };
                if !grouped_packets
                    .iter()
                    .all(|packet| packet_ended(&packet.status))
                {
                    let mut told = false;
                    for park in &untold_parks {
                        told |= claim_park_report(&db, park).await;
                    }
                    if !told {
                        return Ok(None);
                    }
                }
                return notify_spawner_of_task_completion(
                    &db,
                    &execution_id,
                    &refreshed_packet,
                    &sibling_ids,
                    wake,
                    true,
                )
                .await;
            };

            grouped_packets.sort_by_key(|packet| (packet.task_index, packet.created_at));
            let claimed_parks =
                claim_parks_answered_by_resume(&db, &execution_id, &grouped_packets).await;
            let prepared = prepare_resume(
                &db,
                &refreshed_packet.parent_job_id,
                parent_turn_id,
                grouped_packets,
                mode,
            )
            .await;
            #[cfg(any(test, feature = "test-utils"))]
            let prepared = if in_flight.set.take_injected_prepare_failure() {
                Err("injected prepare failure".to_string())
            } else {
                prepared
            };
            let (message, tool_results) = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    release_own_report_claims(&db, &claimed_parks).await;
                    return Err(error);
                }
            };

            Ok(Some(TaskCompletionOutcome::Resume(TaskResumeDelivery {
                parent_job_id: refreshed_packet.parent_job_id,
                parent_turn_id: parent_turn_id.to_string(),
                marker_turn_id,
                message,
                tool_results,
                claimed_parks,
                _in_flight: in_flight,
            })))
        }
    })?;
    let resume = match resume {
        Some(TaskCompletionOutcome::Resume(resume)) => resume,
        Some(TaskCompletionOutcome::Notify {
            recipient,
            wake_idle,
        }) => {
            orch.notifier.emit_change("attention_pushes");
            if wake_idle {
                if let Err(e) = crate::messages::delivery::nudge_job_for_urgency(
                    orch,
                    &recipient,
                    crate::messages::queued::DeliveryUrgency::Steer,
                ) {
                    log::warn!("task completion wake for {} failed: {}", recipient, e);
                }
            }
            return Ok(());
        }
        None => return Ok(()),
    };
    let mut suppress_user_event = !resume.tool_results.is_empty();
    if suppress_user_event {
        let now = chrono::Utc::now().timestamp() as i32;
        for tool_result in &resume.tool_results {
            let stored = block_on({
                let (db, run, tool) = (
                    db.clone(),
                    tool_result.run_id.clone(),
                    tool_result.tool_use_id.clone(),
                );
                async move { Ok::<_, String>(tool_result_stored(&db, &run, &tool).await) }
            })
            .unwrap_or(false);
            if stored {
                continue;
            }
            if let Err(e) = crate::execution::jobs::store_blocking_write_result_with_resolution(
                orch,
                &tool_result.run_id,
                &tool_result.session_id,
                &tool_result.tool_use_id,
                crate::resource_support::blocking::BlockingResult::from(
                    tool_result.content.clone(),
                ),
                tool_result.is_error,
                now,
                Some(&resume.parent_turn_id),
                None,
            ) {
                log::warn!("Failed to store synthetic task tool_result: {}", e);
                suppress_user_event = false;
                break;
            }
        }
    }
    let resume_context = Some(crate::execution::jobs::ResumeContext {
        suppress_user_event,
        goal_reactivation: Some(GoalReactivation::OwnedConditionResolved(
            GoalPauseOwner::DependencyWait {
                parked_turn_id: resume.parent_turn_id.clone(),
            },
        )),
        ..Default::default()
    });
    let launched = crate::execution::jobs::continue_job_impl(
        crate::execution::jobs::WakeCause::System,
        orch,
        &resume.parent_job_id,
        Some(crate::execution::jobs::ResumeMessage::cairn(
            &resume.message,
        )),
        None,
        resume_context,
    );
    if !resume.claimed_parks.is_empty() {
        let (db, parks, ok) = (db.clone(), resume.claimed_parks.clone(), launched.is_ok());
        block_on(async move {
            if ok {
                mark_parks_delivered(&db, &parks).await;
            } else {
                release_own_report_claims(&db, &parks).await;
            }
            Ok::<_, String>(())
        })
        .ok();
    }
    if let Err(error) = &launched {
        let released = block_on({
            let (db, job, marker) = (
                db.clone(),
                resume.parent_job_id.clone(),
                resume.marker_turn_id.clone(),
            );
            async move { release_unlaunched_dependency_unblock(&db, &job, &marker).await }
        });
        match released {
            Ok(true) => {
                log::warn!(
                    "Resume of parent job {} after its tasks settled did not launch ({error}); \
                     its execution no longer holds a run-queue seat for it",
                    resume.parent_job_id
                );
                let orch = orch.clone();
                if let Err(e) =
                    block_on(async move { crate::execution::queue::settle(&orch).await })
                {
                    log::warn!("run queue could not settle after a refused resume: {e}");
                }
            }
            Ok(false) => {}
            Err(e) => log::warn!("{e}"),
        }
    }
    launched.map(|_| ())
}

#[cfg(any(test, feature = "test-utils"))]
pub mod background_completion_testing {

    use cairn_core_base::db::DbState;

    use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;

    pub const ANCHOR: &str = "T1";

    pub fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        cairn_core_base::identity::local::save_local_identity(
            &config_dir,
            &cairn_core_base::identity::UserIdentity {
                user_id: "test-user".into(),
                email: "test@example.com".into(),
                name: "Test User".into(),
                claude_auth: Some(crate::credentials::ClaudeAuth::ApiKey("test-key".into())),
                codex_auth: Some(crate::credentials::CodexAuth::ApiKey("test-key".into())),
                github_token: None,
            },
        )
        .unwrap();
        let credential_store =
            crate::credentials::store::load_credential_store(&config_dir).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .credential_store(credential_store)
        .build()
    }

    pub fn snapshot_json(children: &[(&str, &str, bool)]) -> String {
        let packets: Vec<serde_json::Value> = children
            .iter()
            .map(|(pid, cjob, bg)| {
                serde_json::json!({
                    "id": pid,
                    "parentJobId": "j-parent",
                    "parentTurnId": ANCHOR,
                    "origin": "task_tool",
                    "title": "Explore",
                    "problemStatement": "x",
                    "agentConfigId": "Explore",
                    "ownership": { "cwd": "/tmp" },
                    "outputContract": { "schemaType": "return" },
                    "status": "running",
                    "resultArtifactJobId": cjob,
                    "background": bg,
                    "createdAt": 0
                })
            })
            .collect();
        serde_json::json!({
            "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},
            "agents": {
                "Builder": {
                    "id": "Builder",
                    "name": "Builder",
                    "description": "",
                    "prompt": "Build the assigned change.",
                    "tools": [],
                    "disallowedTools": null,
                    "skills": null
                }
            },
            "skills": {},
            "triggerContext": {"issueId":"i","projectId":"p","triggerType":"manual"},
            "delegatedPackets": packets,
            "createdAt": 0
        })
        .to_string()
    }

    pub async fn seed(db: &LocalDb, children: &[(&str, &str, bool, &str)]) {
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','prj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);",
        )
        .await
        .unwrap();

        let snap = snapshot_json(
            &children
                .iter()
                .map(|(pid, cjob, bg, _)| (*pid, *cjob, *bg))
                .collect::<Vec<_>>(),
        );
        db.write(move |conn| {
            let snap = snap.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
                     VALUES('e','r','i','p','running',1,1,?1)",
                    (snap.as_str(),),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,created_at,updated_at)
                     VALUES('j-parent','e','p','i','running','builder','builder',1,1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        for (_, cjob, _, status) in children {
            let cjob = cjob.to_string();
            let status = status.to_string();
            db.write(move |conn| {
                let cjob = cjob.clone();
                let status = status.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,created_at,updated_at)
                         VALUES(?1,'e','p','i',?2,?1,'Explore','j-parent',1,1)",
                        (cjob.as_str(), status.as_str()),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
    }
}
