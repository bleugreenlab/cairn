use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use super::capacity::{
    adds_resident_process, joins_shared_server, ChargeLedger, HostMemoryEnvelope, LaneCharge,
    LaneShortfall, SharedServerRoom, SpawnWindow,
};
use super::model::{AdmissionRequest, RuntimeResourceCapacity, RuntimeResourceClaim};
use super::pending::{PREPARED_LAUNCH_IS_READY_SQL, RUN_QUEUE_ALLOWS_ADMISSION_SQL};
use super::requests::get_admission_request;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;

pub const DEFAULT_URGENT_BURST: i64 = 3;

pub async fn lease_next_admission(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    owner: &str,
    now: i64,
    expires_at: i64,
) -> DbResult<Option<AdmissionRequest>> {
    lease_next_admission_with_capacity(
        db,
        workspace,
        lane,
        owner,
        now,
        expires_at,
        RuntimeResourceCapacity {
            resident_process_units: u32::MAX,
            logical_stream_units: u32::MAX,
        },
    )
    .await
}

pub async fn lease_next_admission_with_capacity(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    owner: &str,
    now: i64,
    expires_at: i64,
    capacity: RuntimeResourceCapacity,
) -> DbResult<Option<AdmissionRequest>> {
    Ok(
        match lease_next_admission_within(
            db,
            workspace,
            lane,
            owner,
            now,
            expires_at,
            capacity,
            None,
            None,
            MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await?
        {
            LeaseDecision::Leased(request) => Some(request),
            LeaseDecision::Empty | LeaseDecision::Blocked { .. } => None,
        },
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostOfflineHold {
    pub episode_id: String,
    pub since: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseDecision {
    Leased(AdmissionRequest),
    Empty,
    Blocked {
        head_request_id: String,
        shortfall: LaneShortfall,
        in_flight_requests: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPriority<'a> {
    Interactive,
    YieldsTo {
        workspace: &'a str,
        room: &'a SharedServerRoom,
    },
}

// WHY: Lanes write disjoint rows under BEGIN CONCURRENT. A shared write makes concurrent spawns conflict so a retry charges the winner's memory.
async fn guard_host_spawn(conn: &crate::storage::TrackedConnection) -> DbResult<()> {
    conn.execute(
        "INSERT INTO runtime_admission_host_guard(host,process_leases) VALUES('local',1) ON CONFLICT(host) DO UPDATE SET process_leases=process_leases+1",
        (),
    )
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn lease_next_admission_within(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    owner: &str,
    now: i64,
    expires_at: i64,
    capacity: RuntimeResourceCapacity,
    memory: Option<HostMemoryEnvelope>,
    spawn_window: Option<SpawnWindow>,
    priority: MemoryPriority<'_>,
    process_floor: Option<&cairn_common::pipe_health::PipeHealthAssessment>,
    host_offline: Option<&HostOfflineHold>,
    shared_room: Option<&SharedServerRoom>,
) -> DbResult<LeaseDecision> {
    let (workspace, lane, owner) = (workspace.to_string(), lane.to_string(), owner.to_string());
    let shared_room = shared_room.cloned();
    let process_floor = process_floor.filter(|floor| !floor.admits()).cloned();
    let host_offline = host_offline.cloned();
    let offline = host_offline.is_some();
    let held_offline = move |claim: &RuntimeResourceClaim| offline && claim.requires_network;
    let (yields_to, yielded_room) = match priority {
        MemoryPriority::Interactive => (None, SharedServerRoom::default()),
        MemoryPriority::YieldsTo { workspace, room } => (Some(workspace.to_string()), room.clone()),
    };
    enum Outcome {
        Leased(String),
        Empty,
        Blocked(String, LaneShortfall, u64),
    }
    let outcome = db.write(move |conn| { let (workspace,lane,owner,yields_to,yielded_room,process_floor,host_offline,shared_room)=(workspace.clone(),lane.clone(),owner.clone(),yields_to.clone(),yielded_room.clone(),process_floor.clone(),host_offline.clone(),shared_room.clone()); Box::pin(async move {
        conn.execute("INSERT OR IGNORE INTO runtime_admission_cursors(workspace_key,resource_lane) VALUES(?1,?2)", params![workspace.clone(),lane.clone()]).await?;
        let mut cursor = conn.query("SELECT urgent_streak FROM runtime_admission_cursors WHERE workspace_key=?1 AND resource_lane=?2", params![workspace.clone(),lane.clone()]).await?;
        let streak = cursor.next().await?.expect("cursor row").i64(0)?;
        let prefer_urgent = streak < DEFAULT_URGENT_BURST;
        let ledger = ChargeLedger::load(conn).await?;
        let LaneCharge {
            process_units: active_process_units,
            stream_units: active_stream_units,
            occupied,
            in_flight_requests,
            unit_keys,
            ..
        } = ledger.lane(&workspace, &lane);
        let in_flight_bytes = memory.map_or(0, |memory| ledger.in_flight_bytes(memory.unmeasured_claim_bytes));

        let interactive_room = match (memory, &yields_to) {
            (Some(memory), Some(interactive)) => {
                let interactive_sql = format!(
                    "SELECT claim_json FROM runtime_admission_requests
                     WHERE workspace_key=?1 AND state='queued' AND {RUN_QUEUE_ALLOWS_ADMISSION_SQL} AND {PREPARED_LAUNCH_IS_READY_SQL}
                     ORDER BY enqueue_seq"
                );
                let mut rows = conn.query(&interactive_sql, params![interactive.clone()]).await?;
                let mut charged = HashSet::new();
                let mut room = 0_u64;
                while let Some(row) = rows.next().await? {
                    let claim: RuntimeResourceClaim = serde_json::from_str(&row.text(0)?)
                        .map_err(|error| DbError::internal(format!("invalid interactive runtime resource claim: {error}")))?;
                    if held_offline(&claim)
                        || claim.resident_process_units == 0
                        || joins_shared_server(&claim, Some(&yielded_room))
                    {
                        continue;
                    }
                    let spawns = claim
                        .server_instance_key
                        .as_ref()
                        .is_none_or(|key| !ledger.has_spawned(key) && charged.insert(key.clone()));
                    if spawns {
                        room = room.saturating_add(memory.charge(&claim));
                    }
                }
                room.max(memory.unmeasured_claim_bytes)
            }
            _ => 0,
        };

        let candidates = format!(
            "SELECT request_id,priority,claim_json,
                (SELECT json_extract(p.session_start_json,'$.backend_id')
                 FROM prepared_ordinary_launches p
                 WHERE p.request_id=runtime_admission_requests.request_id
                   AND json_extract(p.session_start_json,'$.kind')='resume')
             FROM runtime_admission_requests
             WHERE workspace_key=?1 AND resource_lane=?2 AND state='queued'
               AND {RUN_QUEUE_ALLOWS_ADMISSION_SQL} AND {PREPARED_LAUNCH_IS_READY_SQL}
             ORDER BY CASE WHEN ?3=1 THEN priority ELSE 1-priority END DESC, enqueue_seq"
        );
        let mut rows = conn.query(&candidates, params![workspace.clone(),lane.clone(),i64::from(prefer_urgent)]).await?;
        let mut selected = None;
        let mut head: Option<(String, LaneShortfall)> = None;
        let mut memory_blocked = false;
        let mut network_held = Vec::new();
        while let Some(row) = rows.next().await? {
            let id = row.text(0)?;
            let candidate: RuntimeResourceClaim = serde_json::from_str(&row.text(2)?)
                .map_err(|error| DbError::internal(format!("invalid queued runtime resource claim: {error}")))?;
            if held_offline(&candidate) {
                network_held.push(id);
                continue;
            }
            let joins_loaded_owner = candidate.server_instance_key.is_some()
                && row.opt_text(3)?.as_deref().is_some_and(|thread| {
                    shared_room.as_ref().is_some_and(|room| room.admits_resume(thread))
                });
            let candidate_process_units = if !joins_loaded_owner
                && !joins_shared_server(&candidate, shared_room.as_ref())
                && adds_resident_process(&candidate, &unit_keys)
            {
                u64::from(candidate.resident_process_units)
            } else {
                0
            };
            let urgent = row.i64(1)? != 0;
            if let Some(window) = spawn_window.filter(SpawnWindow::is_full) {
                if !urgent && candidate.spawns_dedicated_process() {
                    if head.is_none() {
                        head = Some((id, LaneShortfall::Ramp { warming: window.warming, window: window.window }));
                    }
                    continue;
                }
            }
            let shortfall = if active_process_units + candidate_process_units > u64::from(capacity.resident_process_units) {
                Some(LaneShortfall::Units { active: active_process_units, ceiling: capacity.resident_process_units })
            } else if active_stream_units + u64::from(candidate.logical_stream_units) > u64::from(capacity.logical_stream_units) {
                Some(LaneShortfall::Streams { active: active_stream_units, ceiling: capacity.logical_stream_units })
            } else if let Some(assessment) = process_floor.as_ref().filter(|_| candidate_process_units > 0) {
                Some(LaneShortfall::PipeHealth { assessment: assessment.clone() })
            } else if candidate_process_units == 0 || (occupied == 0 && yields_to.is_none()) {
                None
            } else if memory_blocked {
                continue;
            } else {
                memory.and_then(|memory| {
                    let estimate = memory.charge(&candidate);
                    (memory.headroom(in_flight_bytes) < estimate.saturating_add(interactive_room)).then_some(LaneShortfall::Memory {
                        available_bytes: memory.available_bytes,
                        reserve_bytes: memory.reserve_bytes,
                        in_flight_bytes,
                        head_estimate_bytes: estimate,
                        interactive_room_bytes: interactive_room,
                    })
                })
            };
            match shortfall {
                None => {
                    selected = Some((id, urgent, candidate_process_units > 0));
                    break;
                }
                Some(shortfall) => {
                    memory_blocked |= matches!(shortfall, LaneShortfall::Memory { .. });
                    if head.is_none() {
                        head = Some((id, shortfall));
                    }
                }
            }
        }
        if let Some(hold) = host_offline.as_ref() {
            for id in &network_held {
                conn.execute("UPDATE runtime_admission_requests SET network_wait_episode_id=?2,network_wait_since=?3 WHERE request_id=?1 AND state='queued' AND network_wait_episode_id IS NOT ?2", params![id.clone(),hold.episode_id.clone(),now]).await?;
            }
        }
        let Some((id, urgent, adds_process)) = selected else {
            return Ok(match (head, network_held.first(), host_offline) {
                (Some((id, shortfall)), _, _) => Outcome::Blocked(id, shortfall, in_flight_requests),
                (None, Some(id), Some(hold)) => Outcome::Blocked(
                    id.clone(),
                    LaneShortfall::HostOffline {
                        episode_id: hold.episode_id,
                        since: hold.since,
                        held: network_held.len() as u64,
                    },
                    in_flight_requests,
                ),
                _ => Outcome::Empty,
            });
        };
        conn.execute("UPDATE runtime_admission_requests SET state='leased',lease_owner=?2,lease_generation=lease_generation+1,lease_expires_at=?3,updated_at=?4 WHERE request_id=?1 AND state='queued'", params![id.clone(),owner,expires_at,now]).await?;
        conn.execute("UPDATE runtime_admission_cursors SET urgent_streak=?3 WHERE workspace_key=?1 AND resource_lane=?2", params![workspace,lane,if urgent { streak+1 } else { 0 }]).await?;
        if adds_process {
            guard_host_spawn(conn).await?;
        }
        Ok(Outcome::Leased(id))
    })}).await?;
    if matches!(outcome, Outcome::Leased(_)) {
        db.provider_admission_changed();
    }
    match outcome {
        Outcome::Leased(id) => get_admission_request(db, &id)
            .await?
            .map(LeaseDecision::Leased)
            .ok_or_else(|| DbError::internal("leased admission request disappeared")),
        Outcome::Empty => Ok(LeaseDecision::Empty),
        Outcome::Blocked(head_request_id, shortfall, in_flight_requests) => {
            Ok(LeaseDecision::Blocked {
                head_request_id,
                shortfall,
                in_flight_requests,
            })
        }
    }
}
