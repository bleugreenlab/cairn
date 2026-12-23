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
pub(super) enum DelegatedWaitPark {
    Parked,
    Superseded,
}

const SPAWNING_TURN_AT_HEAD: &str = "SELECT t.state, t.yield_reason
     FROM jobs j JOIN turns t ON t.id = j.current_turn_id
     WHERE j.id = ?1 AND t.id = ?2 LIMIT 1";

fn spawning_turn_can_park(state: &str, yield_reason: Option<&str>) -> bool {
    state == "running" || (state == "yielded" && yield_reason == Some("dependency_wait"))
}

pub(super) fn prepare_parent_for_delegated_wait(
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

async fn prepare_parent_for_delegated_wait_db(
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
async fn claim_parks_answered_by_resume(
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
    render_task_result(&packet.title, home.as_deref(), &result)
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
struct TaskToolResultDelivery {
    run_id: String,
    session_id: String,
    tool_use_id: String,
    content: String,
    is_error: bool,
}

// WHY: Recovery must see the delivery before its durable marker exists and through launch; an in-memory guard cannot survive its process.
#[derive(Debug, Clone, Default)]
pub struct ParentResumesInFlight {
    entries: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    #[cfg(any(test, feature = "test-utils"))]
    fail_next_prepare: std::sync::Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    pause_before_claim: std::sync::Arc<std::sync::Mutex<Option<ClaimPause>>>,
    #[cfg(test)]
    pause_before_set_aside_launch: std::sync::Arc<std::sync::Mutex<Option<ClaimPause>>>,
}

#[cfg(test)]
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

    #[cfg(test)]
    pub(crate) fn pause_next_before_claim(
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

    #[cfg(test)]
    fn take_pause_before_claim(&self) -> Option<ClaimPause> {
        self.pause_before_claim
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    #[cfg(test)]
    pub(crate) fn pause_next_before_set_aside_launch(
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

    #[cfg(test)]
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

async fn owed_batch_wake(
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

pub(super) fn mark_owed_by_notice(orch: &Orchestrator, children: Vec<(String, String)>) {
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

pub(super) fn set_aside_tasks_text(addresses: &[String], from: Option<&str>) -> String {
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

pub(crate) fn release_task_wait_for_message(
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
    #[cfg(test)]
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

async fn release_task_wait_db(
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

fn task_tool_result_deliveries(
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

fn delegated_sibling_ids(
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

async fn claim_dependency_unblock(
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
            #[cfg(test)]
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

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(
        id: &str,
        parent_job: &str,
        anchor: Option<&str>,
    ) -> crate::models::DelegatedWorkPacket {
        packet_with_tool(id, parent_job, anchor, None)
    }

    fn packet_origin(
        id: &str,
        parent_job: &str,
        anchor: Option<&str>,
        origin: &str,
    ) -> crate::models::DelegatedWorkPacket {
        let value = serde_json::json!({
            "id": id,
            "parentJobId": parent_job,
            "parentTurnId": anchor,
            "origin": origin,
            "title": "X",
            "problemStatement": "x",
            "agentConfigId": "A",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "completed",
            "createdAt": 0
        });
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn sibling_ids_partition_by_origin() {
        let task = packet_origin("t", "job", Some("T1"), "task_tool");
        let call = packet_origin("c", "job", Some("T1"), "call_tool");
        let packets = vec![task.clone(), call.clone()];
        assert_eq!(
            delegated_sibling_ids(&packets, &task),
            vec!["t".to_string()]
        );
        assert_eq!(
            delegated_sibling_ids(&packets, &call),
            vec!["c".to_string()]
        );
    }

    fn packet_with_tool(
        id: &str,
        parent_job: &str,
        anchor: Option<&str>,
        parent_tool_use_id: Option<&str>,
    ) -> crate::models::DelegatedWorkPacket {
        let mut value = serde_json::json!({
            "id": id,
            "parentJobId": parent_job,
            "parentTurnId": anchor,
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "completed",
            "createdAt": 0
        });
        if let Some(parent_tool_use_id) = parent_tool_use_id {
            value["parentToolUseId"] = serde_json::json!(parent_tool_use_id);
        }
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn task_tool_result_deliveries_group_by_originating_change() {
        let rendered = vec![
            (
                packet_with_tool("a", "builder", Some("T1"), Some("tool_a")),
                "one".to_string(),
            ),
            (
                packet_with_tool("b", "builder", Some("T1"), Some("tool_b")),
                "two".to_string(),
            ),
            (
                packet_with_tool("c", "builder", Some("T1"), Some("tool_a")),
                "three".to_string(),
            ),
        ];

        let deliveries = task_tool_result_deliveries("run", "sess", &rendered, &[]).unwrap();

        assert_eq!(deliveries.len(), 2);
        assert_eq!(deliveries[0].tool_use_id, "tool_a");
        assert!(deliveries[0].content.contains("## Task 1: Explore\n\none"));
        assert!(deliveries[0]
            .content
            .contains("## Task 2: Explore\n\nthree"));
        assert_eq!(deliveries[1].tool_use_id, "tool_b");
        assert_eq!(deliveries[1].content, "two");
    }

    #[test]
    fn task_tool_result_deliveries_falls_back_when_any_id_missing() {
        let rendered = vec![(packet("a", "builder", Some("T1")), "one".to_string())];
        assert!(task_tool_result_deliveries("run", "sess", &rendered, &[]).is_none());
    }

    #[test]
    fn siblings_share_parent_and_anchor_turn() {
        let trigger = packet("a", "builder", Some("T1"));
        let packets = vec![
            packet("a", "builder", Some("T1")),
            packet("b", "builder", Some("T1")),
            packet("c", "builder", Some("T2")),
            packet("d", "other", Some("T1")),
        ];
        let mut ids = delegated_sibling_ids(&packets, &trigger);
        ids.sort();
        assert_eq!(ids, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn unanchored_trigger_resumes_alone() {
        let trigger = packet("solo", "builder", None);
        let packets = vec![
            packet("solo", "builder", None),
            packet("other", "builder", None),
        ];
        assert_eq!(
            delegated_sibling_ids(&packets, &trigger),
            vec!["solo".to_string()]
        );
    }

    async fn migrated_db_with_dependency_anchor() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("agents-claim-test.db"))
            .await
            .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                     VALUES ('proj', 'default', 'P', 'proj', '/tmp/p', 0, 0)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, sequence, state, yield_reason, created_at, updated_at) \
                     VALUES ('anchor', 'sess', 1, 'yielded', 'dependency_wait', 0, 0)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, status, project_id, created_at, updated_at, current_turn_id) \
                     VALUES ('job', 'pending', 'proj', 0, 0, 'anchor')",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        db
    }

    async fn turn_state(db: &LocalDb, id: &str) -> String {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT state FROM turns WHERE id = ?1", (id.as_str(),))
                    .await?;
                rows.next().await?.unwrap().text(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn dependency_unblock_claim_is_won_once() {
        let db = migrated_db_with_dependency_anchor().await;
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_some());
        let successor_id = db
            .query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1",
                ("anchor".to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn_state(&db, &successor_id).await, "complete");
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_none());
    }

    async fn seed_anchor_packets(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','proj',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','r','i','proj','running',1,1,'{}');
             UPDATE jobs SET execution_id = 'e' WHERE id = 'job';",
        )
        .await
        .unwrap();
        let spec = |background: bool| {
            serde_json::json!({
                "origin": "task_tool",
                "title": "Explore",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "background": background,
            })
            .to_string()
        };
        for (seq, id, turn, status, background) in [
            (1, "p-run", "anchor", "running", false),
            (2, "p-done", "anchor", "completed", false),
            (3, "p-background", "anchor", "running", true),
            (4, "p-earlier", "earlier", "running", false),
        ] {
            db.execute(
                "INSERT INTO delegated_packets (execution_id, id, seq, parent_job_id, parent_turn_id, status, spec, created_at)
                 VALUES ('e', ?1, ?2, 'job', ?3, ?4, ?5, 1)",
                cairn_db::turso::params![id, seq, turn, status, spec(background)],
            )
            .await
            .unwrap();
        }
    }

    async fn owed_packets(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT id FROM delegated_packets
              WHERE json_extract(spec, '$.owedByNotice') = 1 ORDER BY id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_task_wait_release_and_the_unblock_claim_win_once_between_them() {
        let db = migrated_db_with_dependency_anchor().await;
        seed_anchor_packets(&db).await;

        let mut released: Vec<String> = release_task_wait_db(&db, "job", "anchor")
            .await
            .unwrap()
            .expect("the parked anchor is released")
            .into_iter()
            .map(|packet| packet.id)
            .collect();
        released.sort();
        assert_eq!(released, vec!["p-done", "p-run"]);
        assert_eq!(owed_packets(&db).await, vec!["p-done", "p-run"]);
        assert_eq!(turn_state(&db, "anchor").await, "complete");
        assert_eq!(
            db.query_opt_text("SELECT end_reason FROM turns WHERE id = 'anchor'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("set_aside_for_message")
        );
        assert!(
            claim_dependency_unblock(&db, "job", "anchor")
                .await
                .unwrap()
                .is_none(),
            "a child settling after the release resumes nothing"
        );
        assert!(matches!(
            owed_batch_wake(&db, "anchor", false).await.unwrap(),
            Some(Wake::Wake)
        ));
        assert!(release_task_wait_db(&db, "job", "anchor")
            .await
            .unwrap()
            .is_none());

        let db = migrated_db_with_dependency_anchor().await;
        seed_anchor_packets(&db).await;
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_some());
        assert!(
            release_task_wait_db(&db, "job", "anchor")
                .await
                .unwrap()
                .is_none(),
            "a message after the child won rides along on its resume"
        );
        assert!(owed_packets(&db).await.is_empty());
    }

    #[test]
    fn the_set_aside_text_says_the_tasks_run_on_and_not_to_spawn_them_again() {
        let text = set_aside_tasks_text(
            &["cairn://p/prj/1/1/builder/task/probe".into()],
            Some("the operator"),
        );
        for expected in [
            "`cairn://p/prj/1/1/builder/task/probe`",
            "a message from the operator",
            "The task is still running",
            "as a notice",
            "Spawning it again would start the same work a second time",
        ] {
            assert!(text.contains(expected), "{expected}: {text}");
        }
    }

    #[tokio::test]
    async fn operator_stop_prevents_dependency_unblock_claim() {
        let db = migrated_db_with_dependency_anchor().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "UPDATE turns SET state = 'cancelled', end_reason = 'user_stop' WHERE id = 'anchor'",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_none());
        assert!(db
            .query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1",
                ("anchor".to_string(),),
            )
            .await
            .unwrap()
            .is_none());
    }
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

#[cfg(test)]
pub(super) mod background_completion_tests {
    pub use super::background_completion_testing::*;
    use super::{
        prepare_parent_for_delegated_wait, prepare_parent_for_delegated_wait_db,
        resume_suspended_parent_after_task_completion,
    };
    use crate::agent_process::process::{GoalPauseOwner, RunHandle};

    use crate::orchestrator::attention_push::{list_pending, stamp_delivered, Push, Wake};
    use crate::orchestrator::Orchestrator;

    use cairn_core_base::storage::LocalDb;
    use std::sync::{Arc, Mutex};
    const TASKS_KEY: &str = "tasks:T1";
    async fn set_job_status(db: &LocalDb, job_id: &str, status: &str) {
        let job_id = job_id.to_string();
        let status = status.to_string();
        db.write(move |conn| {
            let job_id = job_id.clone();
            let status = status.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE jobs SET status = ?1 WHERE id = ?2",
                    (status.as_str(), job_id.as_str()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    async fn parent_pushes(orch: &Orchestrator) -> Vec<Push> {
        list_pending(&orch.db.local, "j-parent").await.unwrap()
    }
    async fn state_of_turn(db: &LocalDb, turn_id: &str) -> String {
        db.query_opt_text(
            "SELECT state FROM turns WHERE id = ?1",
            (turn_id.to_string(),),
        )
        .await
        .unwrap()
        .expect("turn exists")
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn blocking_task_wait_parks_then_unblocks_through_real_completion_launcher() {
        exercise_blocking_task_completion(None, false).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn resumed_task_report_shaped_artifact_stays_opaque_and_preserves_write_metadata() {
        exercise_blocking_task_completion(Some(
            r#"{"applied":[],"blocking":{"text":"Delegated task 'inner' suspended; the parent run will resume from the real child result(s)."}}"#,
        ), false).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_goal_event_write_keeps_the_delivered_turn() {
        exercise_blocking_task_completion(None, true).await;
    }
    async fn exercise_blocking_task_completion(
        child_artifact: Option<&str>,
        fail_goal_event: bool,
    ) {
        let db = cairn_core_base::storage::migrated_test_db("delegated-wait-launcher.db").await;
        let mut children = vec![("pkt-1", "j-c1", false, "running")];
        if child_artifact.is_none() {
            children.push(("pkt-2", "j-c2", false, "running"));
        }
        seed(&db, &children).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs
                SET current_session_id='session-parent', current_turn_id='T1',
                    agent_config_id='Builder', model='gpt-5.6-sol'
              WHERE id='j-parent';",
        )
        .await
        .unwrap();
        if let Some(child_artifact) = child_artifact {
            db.execute(
                "UPDATE executions SET snapshot=json_set(snapshot, '$.delegatedPackets[0].parentToolUseId', 'tool-write') WHERE id='e'",
                (),
            ).await.unwrap();
            db.execute(
                "INSERT INTO artifacts(id,job_id,artifact_type,data,version,created_at,updated_at) VALUES('child-result','j-c1','return',?1,1,1,1)",
                (serde_json::json!({"content": child_artifact}).to_string(),),
            ).await.unwrap();
            let report = serde_json::json!({
                "applied": [{"index": 0, "summary": "saved"}],
                "failures": [{"index": 1, "error": "refused"}],
                "partial_success": true, "commit": {"sha": "abc"},
                "blocking": {"text": "Delegated task 'Explore' suspended; the parent run will resume from the real child result(s)."}
            });
            db.execute(
                "INSERT INTO write_replay_ledger(run_id,tool_use_id,report,created_at) VALUES('run-parent','tool-write',?1,1)",
                (report.to_string(),),
            ).await.unwrap();
        }
        let orch = test_orchestrator(db);
        orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "codex".into(),
            models: Vec::new(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
        let (stdin, requests, provider_turn) =
            crate::backends::codex::scripted_delegated_wait_stdin_for_test(
                "native-thread",
                "provider-parent",
            );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-parent".into()),
            Some("j-parent".into()),
        );
        handle.backend = Some("codex".into());
        handle.model = Some("gpt-5.6-sol".into());
        handle.begin_turn(ANCHOR);
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-parent".into(), handle);
        orch.process_state
            .set_current_turn_id("run-parent", Some(ANCHOR));

        let parent = super::super::common::ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let waiting_packet = serde_json::from_value(serde_json::json!({
            "id": "pkt-1",
            "parentJobId": "j-parent",
            "parentTurnId": ANCHOR,
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "running",
            "resultArtifactJobId": "j-c1",
            "createdAt": 0
        }))
        .unwrap();
        prepare_parent_for_delegated_wait(&orch, &parent, &waiting_packet)
            .unwrap_or_else(|error| panic!("{error}; requests={:?}", requests.lock().unwrap()));

        assert_eq!(state_of_turn(&orch.db.local, ANCHOR).await, "yielded");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT yield_reason FROM turns WHERE id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("dependency_wait")
        );
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM turns WHERE predecessor_id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .is_none(),
            "parking a running child must not publish an unblock successor"
        );

        crate::orchestrator::lifecycle::suspend_run_for_durable_wait(
            &orch,
            "run-parent",
            "delegated_wait_suspended",
            GoalPauseOwner::DependencyWait {
                parked_turn_id: ANCHOR.to_string(),
            },
        )
        .unwrap();
        *provider_turn.lock().unwrap() = None;
        resume_suspended_parent_after_task_completion(&orch, "j-c1")
            .expect("a running child is an idempotent resume no-op");
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| request["method"] != "turn/start"));
        assert!(orch
            .db
            .local
            .query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1",
                (ANCHOR.to_string(),),
            )
            .await
            .unwrap()
            .is_none());
        assert_eq!(state_of_turn(&orch.db.local, ANCHOR).await, "yielded");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT end_reason FROM turns WHERE id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap(),
            None,
            "dependency suspension must not masquerade as user_stop"
        );

        if fail_goal_event {
            orch.db
                .local
                .execute_script(
                    "CREATE TRIGGER fail_goal_event BEFORE INSERT ON events
                       WHEN NEW.event_type = 'system:codex_goal_reactivated'
                     BEGIN SELECT RAISE(ABORT, 'scripted transcript failure'); END;",
                )
                .await
                .unwrap();
        }
        set_job_status(&orch.db.local, "j-c1", "complete").await;
        if child_artifact.is_none() {
            for _ in 0..2 {
                resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
            }
            assert!(
                orch.db
                    .local
                    .query_opt_text(
                        "SELECT id FROM turns WHERE predecessor_id = ?1",
                        (ANCHOR.to_string(),),
                    )
                    .await
                    .unwrap()
                    .is_none(),
                "a nonfinal child cannot publish an unblock"
            );
            assert!(requests
                .lock()
                .unwrap()
                .iter()
                .all(|r| r["method"] != "turn/start"));
            set_job_status(&orch.db.local, "j-c2", "cancelled").await;
            for _ in 0..2 {
                resume_suspended_parent_after_task_completion(&orch, "j-c2").unwrap();
            }
        }
        resume_suspended_parent_after_task_completion(&orch, "j-c1")
            .expect("the terminal child should launch its waiting parent");
        resume_suspended_parent_after_task_completion(&orch, "j-c1")
            .expect("duplicate completion notification is a no-op");

        if let Some(child_artifact) = child_artifact {
            let data = orch.db.local.query_opt_text(
                "SELECT data FROM events WHERE run_id='run-parent' AND event_type='tool_result' AND json_extract(data,'$.toolUseId')='tool-write'",
                (),
            ).await.unwrap().expect("actual completion producer stores a tool result");
            let event: serde_json::Value = serde_json::from_str(&data).unwrap();
            let report: serde_json::Value = serde_json::from_str(
                event["toolResult"]
                    .as_str()
                    .expect("synthetic tool result text"),
            )
            .unwrap();
            assert_eq!(report["blocking"]["text"], child_artifact);
            assert_eq!(report["applied"][0]["summary"], "saved");
            assert_eq!(report["failures"][0]["error"], "refused");
            assert_eq!(report["commit"]["sha"], "abc");
            assert_eq!(report["partial_success"], true);
        }

        let successor_id = orch.db.local.query_opt_text(
            "SELECT id FROM turns WHERE predecessor_id = ?1 AND start_reason = 'dependency_unblock'",
            (ANCHOR.to_string(),),
        ).await.unwrap().expect("final child completion creates the claimed marker");
        let successor_count = orch.db.local.query_opt_i64(
            "SELECT COUNT(*) FROM turns WHERE predecessor_id = ?1 AND start_reason = 'dependency_unblock'",
            (ANCHOR.to_string(),),
        ).await.unwrap();
        assert_eq!(
            successor_count,
            Some(1),
            "duplicate completion must not mint twice"
        );

        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 8, "{sent:?}");
            assert_eq!(sent[0]["method"], "thread/goal/get");
            assert_eq!(sent[1]["method"], "thread/goal/set");
            assert_eq!(sent[1]["params"]["status"], "paused");
            assert_eq!(sent[2]["method"], "thread/goal/get");
            assert_eq!(sent[3]["method"], "thread/goal/set");
            assert_eq!(sent[3]["params"]["status"], "paused");
            assert_eq!(sent[4]["method"], "turn/interrupt");
            assert_eq!(sent[5]["method"], "thread/goal/get");
            assert_eq!(sent[5]["params"]["threadId"], "native-thread");
            assert_eq!(sent[6]["method"], "turn/start");
            assert_eq!(sent[6]["params"]["threadId"], "native-thread");
            assert_eq!(sent[7]["method"], "thread/goal/set");
            assert_eq!(sent[7]["params"]["status"], "active");
            let prompt = sent[6]["params"]["input"][0]["text"].as_str().unwrap();
            if child_artifact.is_none() {
                assert!(prompt.contains("## Task 1: Explore"), "{prompt}");
                assert!(prompt.contains("## Task 2: Explore"), "{prompt}");
            } else {
                assert!(
                    prompt.contains("Delegated task 'Explore' result:"),
                    "{prompt}"
                );
            }
            assert_eq!(
                sent.iter()
                    .filter(|request| request["method"] == "turn/start")
                    .count(),
                1,
                "duplicate completion must not start a second provider turn"
            );
        }
        assert_eq!(
            provider_turn.lock().unwrap().as_deref(),
            Some("provider-unblocked")
        );
        assert_eq!(
            state_of_turn(&orch.db.local, &successor_id).await,
            "complete"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM turns WHERE job_id = 'j-parent' AND end_reason = 'launch_refused'",
                    (),
                )
                .await
                .unwrap(),
            Some(0),
            "the turn Codex accepted stays adopted"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE run_id = 'run-parent' AND event_type = 'system:codex_goal_reactivated'",
                    (),
                )
                .await
                .unwrap(),
            Some(if fail_goal_event { 0 } else { 1 })
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT backend_id FROM sessions WHERE id = ?1",
                    ("session-parent".to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("native-thread")
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_set_aside_release_owns_the_sole_successor_while_a_child_settles() {
        use crate::orchestrator::attention_push::{push, Boundary};
        let db = cairn_core_base::storage::migrated_test_db("set-aside-release-launch.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "running")]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs
                SET current_session_id='session-parent', current_turn_id='T1',
                    agent_config_id='Builder', model='gpt-5.6-sol'
              WHERE id='j-parent';
             UPDATE executions SET snapshot=json_set(snapshot, '$.delegatedPackets[0].parentToolUseId', 'tool-write') WHERE id='e';
             INSERT INTO messages (id, channel_type, sender_name, content, created_at, urgency)
               VALUES ('msg-1', 'direct', 'cairn://p/prj/7/1/coordinator', 'the plan changed', 1, 'steer');",
        )
        .await
        .unwrap();
        push(
            &db,
            "j-parent",
            "cairn://p/prj/7/1/builder",
            Wake::Wake,
            Boundary::Event,
            "direct:msg-1",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let (stdin, requests, provider_turn) =
            crate::backends::codex::scripted_delegated_wait_stdin_for_test(
                "native-thread",
                "provider-parent",
            );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-parent".into()),
            Some("j-parent".into()),
        );
        handle.backend = Some("codex".into());
        handle.model = Some("gpt-5.6-sol".into());
        handle.begin_turn(ANCHOR);
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-parent".into(), handle);
        orch.process_state
            .set_current_turn_id("run-parent", Some(ANCHOR));
        let parent = super::super::common::ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let waiting_packet = serde_json::from_value(serde_json::json!({
            "id": "pkt-1",
            "parentJobId": "j-parent",
            "parentTurnId": ANCHOR,
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "running",
            "resultArtifactJobId": "j-c1",
            "createdAt": 0
        }))
        .unwrap();
        prepare_parent_for_delegated_wait(&orch, &parent, &waiting_packet).unwrap();
        crate::orchestrator::lifecycle::suspend_run_for_durable_wait(
            &orch,
            "run-parent",
            "delegated_wait_suspended",
            GoalPauseOwner::DependencyWait {
                parked_turn_id: ANCHOR.to_string(),
            },
        )
        .unwrap();
        *provider_turn.lock().unwrap() = None;
        set_job_status(&orch.db.local, "j-c1", "complete").await;
        let turn_starts = || {
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["method"] == "turn/start")
                .count()
        };

        let (held, resume) = orch
            .parent_resumes_in_flight
            .pause_next_before_set_aside_launch();
        let release = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                let db = orch.db.local.clone();
                super::release_task_wait_for_message(
                    &orch,
                    &db,
                    "j-parent",
                    ANCHOR,
                    &crate::messages::delivery::MessageRef {
                        from: "cairn://p/prj/7/1/coordinator".into(),
                        message_id: "msg-1".into(),
                    },
                )
            }
        });
        held.await.expect("the release wrote and holds the launch");
        let completion = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || resume_suspended_parent_after_task_completion(&orch, "j-c1")
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            turn_starts(),
            0,
            "the settling child launched nothing while the release held the launch"
        );
        resume.send(()).unwrap();
        let addresses = release.await.unwrap().unwrap();
        assert!(addresses.is_some(), "the release won the parked anchor");
        completion.await.unwrap().unwrap();

        let sent = requests.lock().unwrap().clone();
        let starts: Vec<usize> = sent
            .iter()
            .enumerate()
            .filter(|(_, request)| request["method"] == "turn/start")
            .map(|(index, _)| index)
            .collect();
        assert_eq!(starts.len(), 1, "exactly one successor: {sent:?}");
        let prompt = sent[starts[0]]["params"]["input"][0]["text"]
            .as_str()
            .unwrap();
        assert!(
            prompt.contains("was set aside so a message from cairn://p/prj/7/1/coordinator"),
            "{prompt}"
        );
        let lifts_pause = |request: &serde_json::Value| {
            request["method"] == "thread/goal/set" && request["params"]["status"] == "active"
        };
        assert!(
            !sent[..starts[0]].iter().any(lifts_pause)
                && sent.get(starts[0] + 1).is_some_and(lifts_pause),
            "the dependency wait's goal pause is lifted only after the successor's turn/start: {sent:?}"
        );
        let answer = orch
            .db
            .local
            .query_opt_text(
                "SELECT data FROM events WHERE run_id='run-parent' AND event_type='tool_result' AND json_extract(data,'$.toolUseId')='tool-write'",
                (),
            )
            .await
            .unwrap()
            .expect("the spawning call is answered");
        assert!(answer.contains("was set aside"), "{answer}");
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM turns WHERE predecessor_id = ?1 AND start_reason = 'dependency_unblock'",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .is_none(),
            "the child did not resume the parent around the release"
        );
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT delivered_event_id FROM attention_pushes WHERE key = 'direct:msg-1'",
                    (),
                )
                .await
                .unwrap()
                .is_some(),
            "the steered message is delivered by the successor"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn operator_stop_with_running_child_never_publishes_dependency_unblock() {
        let db =
            cairn_core_base::storage::migrated_test_db("delegated-wait-operator-stop.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "running")]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs SET current_session_id='session-parent', current_turn_id='T1'
              WHERE id='j-parent';",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        prepare_parent_for_delegated_wait_db(
            orch.db.local.clone(),
            ANCHOR.to_string(),
            "j-parent".to_string(),
        )
        .await
        .unwrap();
        super::mark_owed_by_notice(&orch, vec![("j-c1".into(), "pkt-1".into())]);

        crate::orchestrator::lifecycle::stop_active_turn_for_run(
            &orch,
            "run-parent",
            crate::orchestrator::lifecycle::ExternalStop::Operator,
        );
        assert_eq!(state_of_turn(&orch.db.local, ANCHOR).await, "cancelled");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT end_reason FROM turns WHERE id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("user_stop")
        );

        set_job_status(&orch.db.local, "j-c1", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM turns WHERE predecessor_id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .is_none(),
            "operator stop must remain intentional after child completion"
        );
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, "tasks:T1:wait");
        assert_eq!(pushes[0].wake, Wake::Passive);
    }
    #[tokio::test]
    async fn single_background_task_wakes_spawner() {
        let db = cairn_core_base::storage::migrated_test_db("bg-single.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "complete")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();

        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Wake);
        assert!(
            pushes[0].content_ref.contains("/task/"),
            "content_ref = {}",
            pushes[0].content_ref
        );
    }
    #[tokio::test]
    async fn batch_is_passive_until_last_sibling_settles() {
        let db = cairn_core_base::storage::migrated_test_db("bg-batch.db").await;
        seed(
            &db,
            &[
                ("pkt-1", "j-c1", true, "running"),
                ("pkt-2", "j-c2", true, "running"),
                ("pkt-3", "j-c3", true, "running"),
            ],
        )
        .await;
        let orch = test_orchestrator(db);

        set_job_status(&orch.db.local, "j-c1", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Passive);
        assert!(
            pushes[0].content_ref.ends_with("/tasks"),
            "content_ref = {}",
            pushes[0].content_ref
        );

        set_job_status(&orch.db.local, "j-c2", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c2").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Passive);

        set_job_status(&orch.db.local, "j-c3", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c3").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    #[tokio::test]
    async fn redelivery_after_settled_does_not_double_wake() {
        let db = cairn_core_base::storage::migrated_test_db("bg-dedup.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "complete")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        stamp_delivered(&orch.db.local, &[pushes[0].id.clone()], "ev-1")
            .await
            .unwrap();

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(parent_pushes(&orch).await.is_empty());
    }
    #[tokio::test]
    async fn failed_child_still_fires_completion_wake() {
        let db = cairn_core_base::storage::migrated_test_db("bg-failed.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "failed")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    async fn parked_reported_at(db: &LocalDb) -> Option<String> {
        db.query_opt_text(
            "SELECT CAST(reported_at AS TEXT) FROM task_parks WHERE id = 'park-1'",
            (),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_park_is_told_once_when_the_durable_resume_and_a_notice_race() {
        let db = cairn_core_base::storage::migrated_test_db("park-race.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "running")]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','t-parent','open',1,1,1),
                     ('session-c1','j-c1','codex','t-c1','open',1,1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
               VALUES('T1','session-parent','j-parent',1,'yielded','dependency_wait','initial',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,end_reason,start_reason,created_at,updated_at)
               VALUES('turn-c1','session-c1','j-c1',1,'interrupted','user_stop','initial',2,2);
             UPDATE jobs SET current_session_id='session-parent', current_turn_id='T1' WHERE id='j-parent';
             UPDATE jobs SET current_session_id='session-c1', current_turn_id='turn-c1', started_at=2
              WHERE id='j-c1';
             INSERT INTO task_parks(id,job_id,turn_id,parked_at) VALUES('park-1','j-c1','turn-c1',5);",
        )
        .await
        .unwrap();
        cairn_workflow::delegated_packets::update_db(
            &db,
            "e",
            "pkt-1",
            &cairn_workflow::delegated_packets::PacketChange {
                owed_by_notice: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let db = orch.db.local.clone();

        assert!(super::claim_dependency_unblock(&db, "j-parent", "T1")
            .await
            .unwrap()
            .is_some());
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(
            parent_pushes(&orch).await.is_empty(),
            "the notice stood back"
        );
        assert_eq!(
            parked_reported_at(&db).await,
            None,
            "and left the park untold"
        );

        let packet = super::refresh_packet_state(&db, "e", "pkt-1")
            .await
            .unwrap()
            .unwrap();
        super::claim_parks_answered_by_resume(&db, "e", &[packet]).await;
        assert!(parked_reported_at(&db).await.is_some());
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(
            parent_pushes(&orch).await.is_empty(),
            "the park was already told"
        );
    }

    #[tokio::test]
    async fn cancelled_child_still_fires_completion_wake() {
        let db = cairn_core_base::storage::migrated_test_db("bg-cancelled.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "cancelled")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    #[tokio::test]
    async fn a_workflow_spawner_gets_no_completion_push() {
        let db = cairn_core_base::storage::migrated_test_db("bg-workflow.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "complete")]).await;
        db.execute_script(
            "UPDATE jobs SET agent_config_id='workflow' WHERE id='j-parent';
             INSERT INTO runs(id,job_id,issue_id,project_id,status,start_mode,created_at,updated_at)
               VALUES('run-workflow','j-parent','i','p','live','resume',1,1);",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();

        assert!(parent_pushes(&orch).await.is_empty());
        let packet =
            cairn_workflow::delegated_packets::find_by_result_job_db(&orch.db.local, "e", "j-c1")
                .await
                .unwrap()
                .expect("the packet is still there");
        assert_eq!(packet.status, super::DelegatedStatus::Completed);
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM runs WHERE job_id = 'j-parent'", ())
                .await
                .unwrap(),
            Some(1),
            "nothing resumed the workflow job"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_loses_its_claim_to_a_release_still_delivers_one_notice() {
        let db = cairn_core_base::storage::migrated_test_db("release-stale-snapshot.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "complete")]).await;
        db.execute_script(
            "INSERT INTO turns(id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
               VALUES ('T1', 's-parent', 'j-parent', 1, 'yielded', 'dependency_wait', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 'T1' WHERE id = 'j-parent';",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let db = orch.db.local.clone();
        let (held, resume) = orch.parent_resumes_in_flight.pause_next_before_claim();

        let completion = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || resume_suspended_parent_after_task_completion(&orch, "j-c1")
        });
        held.await.expect("the completion took its snapshot");
        let released = super::release_task_wait_db(&db, "j-parent", "T1")
            .await
            .unwrap()
            .expect("the release wins the parked anchor");
        assert_eq!(released.len(), 1);
        resume.send(()).unwrap();
        completion.await.unwrap().unwrap();

        let pushes = parent_pushes(&orch).await;
        assert_eq!(
            pushes
                .iter()
                .map(|push| push.key.as_str())
                .collect::<Vec<_>>(),
            vec!["tasks:T1:wait"],
            "the batch is delivered once"
        );
        assert!(pushes[0].wake == Wake::Wake, "the notice wakes the parent");
        assert_eq!(
            db.query_opt_text("SELECT id FROM turns WHERE predecessor_id = 'T1'", ())
                .await
                .unwrap(),
            None,
            "nothing resumed the parent for the batch"
        );
    }

    #[tokio::test]
    async fn blocking_batch_creates_no_tasks_push() {
        let db = cairn_core_base::storage::migrated_test_db("bg-blocking.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "complete")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(parent_pushes(&orch).await.is_empty());
    }
    #[tokio::test]
    async fn mixed_same_turn_group_isolates_background_from_blocking() {
        let db = cairn_core_base::storage::migrated_test_db("bg-mixed.db").await;
        seed(
            &db,
            &[
                ("pkt-bg", "j-bg", true, "complete"),
                ("pkt-fg", "j-fg", false, "running"),
            ],
        )
        .await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-bg").unwrap();

        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    fn mixed_origin_snapshot() -> String {
        let packet = |pid: &str, cjob: &str, origin: &str| {
            serde_json::json!({
                "id": pid,
                "parentJobId": "j-parent",
                "parentTurnId": ANCHOR,
                "origin": origin,
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "status": "materialized",
                "resultArtifactJobId": cjob,
                "background": false,
                "createdAt": 0
            })
        };
        serde_json::json!({
            "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId":"i","projectId":"p","triggerType":"manual"},
            "delegatedPackets": [
                packet("pkt-call", "j-call", "call_tool"),
                packet("pkt-task", "j-task", "task_tool"),
            ],
            "createdAt": 0
        })
        .to_string()
    }
    #[tokio::test]
    async fn is_call_child_distinguishes_call_from_task() {
        let db = cairn_core_base::storage::migrated_test_db("is-call-child.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','prj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);",
        )
        .await
        .unwrap();
        let snap = mixed_origin_snapshot();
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
                conn.execute(
                    "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,created_at,updated_at)
                     VALUES('j-call','e','p','i','complete','j-call','Explore','j-parent',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,created_at,updated_at)
                     VALUES('j-task','e','p','i','complete','j-task','Explore','j-parent',1,1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        assert!(super::is_call_child(&orch, "j-call"));
        assert!(!super::is_call_child(&orch, "j-task"));
        assert!(!super::is_call_child(&orch, "j-missing"));
    }
}
