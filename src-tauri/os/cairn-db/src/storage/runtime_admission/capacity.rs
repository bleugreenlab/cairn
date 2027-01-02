use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use super::model::{decode_json, RuntimeResourceCapacity, RuntimeResourceClaim};
use super::pending::CALL_ADMISSION_WORKSPACE;
use crate::storage::{DbResult, LocalDb, RowExt};
use crate::turso::params;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostMemoryEnvelope {
    pub available_bytes: u64,
    pub reserve_bytes: u64,
    pub unmeasured_claim_bytes: u64,
}

impl HostMemoryEnvelope {
    pub fn charge(&self, claim: &RuntimeResourceClaim) -> u64 {
        claim
            .estimated_memory_bytes
            .unwrap_or(self.unmeasured_claim_bytes)
    }

    pub fn headroom(&self, in_flight_bytes: u64) -> u64 {
        self.available_bytes
            .saturating_sub(self.reserve_bytes)
            .saturating_sub(in_flight_bytes)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LaneShortfall {
    #[serde(rename_all = "camelCase")]
    Memory {
        available_bytes: u64,
        reserve_bytes: u64,
        in_flight_bytes: u64,
        head_estimate_bytes: u64,
        #[serde(default)]
        interactive_room_bytes: u64,
    },
    #[serde(rename_all = "camelCase")]
    Units {
        active: u64,
        ceiling: u32,
    },
    #[serde(rename_all = "camelCase")]
    Streams {
        active: u64,
        ceiling: u32,
    },
    #[serde(rename_all = "camelCase")]
    Ramp {
        warming: u64,
        window: u32,
    },
    StartupRecovery,
    #[serde(rename_all = "camelCase")]
    PipeHealth {
        assessment: cairn_common::pipe_health::PipeHealthAssessment,
    },
    #[serde(rename_all = "camelCase")]
    MemoryUnmeasured {
        in_flight_requests: u64,
    },
    #[serde(rename_all = "camelCase")]
    HostOffline {
        episode_id: String,
        since: i64,
        held: u64,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SpawnWindow {
    pub warming: u64,
    pub window: u32,
}

impl SpawnWindow {
    pub fn is_full(&self) -> bool {
        self.warming >= u64::from(self.window)
    }
}

pub(super) fn adds_resident_process(
    claim: &RuntimeResourceClaim,
    resident_servers: &HashSet<String>,
) -> bool {
    claim.resident_process_units > 0
        && claim
            .server_instance_key
            .as_ref()
            .is_none_or(|key| !resident_servers.contains(key))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedServerRoom {
    pool_keys: HashSet<String>,
    released_threads: HashSet<String>,
}

impl SharedServerRoom {
    pub fn new(pool_keys: HashSet<String>) -> Self {
        Self {
            pool_keys,
            released_threads: HashSet::new(),
        }
    }

    pub fn with_released_threads(mut self, released_threads: HashSet<String>) -> Self {
        self.released_threads = released_threads;
        self
    }

    pub fn admits(&self, pool_key: &str) -> bool {
        self.pool_keys.contains(pool_key)
    }

    pub fn admits_resume(&self, thread_id: &str) -> bool {
        self.released_threads.contains(thread_id)
    }
}

pub(super) fn joins_shared_server(
    claim: &RuntimeResourceClaim,
    room: Option<&SharedServerRoom>,
) -> bool {
    claim.server_instance_key.as_deref().is_some_and(|key| {
        !key.contains(CONCRETE_KEY_SEPARATOR) && room.is_some_and(|room| room.admits(key))
    })
}

const CONCRETE_KEY_SEPARATOR: char = '#';

struct LiveClaim {
    workspace: String,
    lane: String,
    spawning: bool,
    claim: RuntimeResourceClaim,
}

#[derive(Debug, Clone, Default)]
pub(super) struct LaneCharge {
    pub(super) process_units: u64,
    pub(super) stream_units: u64,
    pub(super) occupied: u64,
    pub(super) in_flight_requests: u64,
    in_flight_estimated_bytes: u64,
    in_flight_unestimated: u64,
    pub(super) unit_keys: HashSet<String>,
}

impl LaneCharge {
    fn seeded(open_servers: Option<&HashSet<String>>) -> Self {
        let unit_keys = open_servers.cloned().unwrap_or_default();
        Self {
            process_units: unit_keys.len() as u64,
            unit_keys,
            ..Self::default()
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct ChargeLedger {
    lanes: HashMap<(String, String), LaneCharge>,
    open_servers: HashMap<String, HashSet<String>>,
    spawned_servers: HashSet<String>,
    in_flight_estimated_bytes: u64,
    in_flight_unestimated: u64,
}

impl ChargeLedger {
    fn new(open_servers: Vec<(String, String)>, claims: Vec<LiveClaim>) -> Self {
        let mut ledger = Self::default();
        for (lane, key) in open_servers {
            ledger.open_servers.entry(lane).or_default().insert(key);
        }
        ledger.spawned_servers = ledger
            .open_servers
            .values()
            .flatten()
            .cloned()
            .chain(
                claims
                    .iter()
                    .filter(|live| !live.spawning)
                    .filter_map(|live| live.claim.server_instance_key.clone()),
            )
            .collect();
        for live in claims {
            let open = ledger.open_servers.get(&live.lane);
            let entry = ledger
                .lanes
                .entry((live.workspace, live.lane.clone()))
                .or_insert_with(|| LaneCharge::seeded(open));
            let claim = &live.claim;
            entry.occupied += 1;
            entry.stream_units += u64::from(claim.logical_stream_units);
            if adds_resident_process(claim, &entry.unit_keys) {
                entry.process_units += u64::from(claim.resident_process_units);
                if let Some(key) = &claim.server_instance_key {
                    entry.unit_keys.insert(key.clone());
                }
            }
            if !live.spawning {
                continue;
            }
            entry.in_flight_requests += 1;
            let spawns = claim.resident_process_units > 0
                && claim
                    .server_instance_key
                    .as_ref()
                    .is_none_or(|key| ledger.spawned_servers.insert(key.clone()));
            if spawns {
                match claim.estimated_memory_bytes {
                    Some(bytes) => {
                        entry.in_flight_estimated_bytes =
                            entry.in_flight_estimated_bytes.saturating_add(bytes);
                        ledger.in_flight_estimated_bytes =
                            ledger.in_flight_estimated_bytes.saturating_add(bytes);
                    }
                    None => {
                        entry.in_flight_unestimated += 1;
                        ledger.in_flight_unestimated += 1;
                    }
                }
            }
        }
        ledger
    }

    pub(super) async fn load(conn: &crate::storage::TrackedConnection) -> DbResult<Self> {
        let mut rows = conn
            .query(
                "SELECT resource_lane,pool_key,server_id FROM codex_pool_servers WHERE exited_at IS NULL",
                (),
            )
            .await?;
        let mut open_servers = Vec::new();
        while let Some(row) = rows.next().await? {
            open_servers.push((
                row.text(0)?,
                format!("{}{CONCRETE_KEY_SEPARATOR}{}", row.text(1)?, row.text(2)?),
            ));
        }
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT workspace_key,resource_lane,state,claim_json FROM runtime_admission_requests
                  WHERE state IN ('leased','starting','active')
                  ORDER BY enqueue_seq,workspace_key,resource_lane,request_id",
                (),
            )
            .await?;
        let mut claims = Vec::new();
        while let Some(row) = rows.next().await? {
            claims.push(LiveClaim {
                workspace: row.text(0)?,
                lane: row.text(1)?,
                spawning: matches!(row.text(2)?.as_str(), "leased" | "starting"),
                claim: decode_json(&row.text(3)?, "live runtime resource claim")?,
            });
        }
        Ok(Self::new(open_servers, claims))
    }

    fn open_server_lanes(&self) -> impl Iterator<Item = &String> {
        self.open_servers.keys()
    }

    pub(super) fn lane(&self, workspace: &str, lane: &str) -> LaneCharge {
        self.lanes
            .get(&(workspace.to_string(), lane.to_string()))
            .cloned()
            .unwrap_or_else(|| LaneCharge::seeded(self.open_servers.get(lane)))
    }

    pub(super) fn has_spawned(&self, key: &str) -> bool {
        self.spawned_servers.contains(key)
    }

    pub(super) fn in_flight_bytes(&self, unmeasured_claim_bytes: u64) -> u64 {
        self.in_flight_estimated_bytes.saturating_add(
            self.in_flight_unestimated
                .saturating_mul(unmeasured_claim_bytes),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LaneOccupancy {
    pub lane: String,
    pub active_units: u64,
    pub in_flight_requests: u64,
    pub in_flight_estimated_bytes: u64,
    pub in_flight_unestimated: u64,
    pub queued: u64,
    pub typical_claim_bytes: Option<u64>,
}

pub async fn lane_occupancy(db: &LocalDb, workspace: &str) -> DbResult<Vec<LaneOccupancy>> {
    let workspace = workspace.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let ledger = ChargeLedger::load(conn).await?;
            let mut rows = conn
                .query(
                    "SELECT resource_lane,state,claim_json FROM runtime_admission_requests WHERE workspace_key=?1 AND state IN ('queued','leased','starting','active')",
                    params![workspace.clone()],
                )
                .await?;
            let mut lanes: BTreeMap<String, LaneOccupancy> = BTreeMap::new();
            if workspace != CALL_ADMISSION_WORKSPACE {
                for lane in ledger.open_server_lanes() {
                    lanes.insert(
                        lane.clone(),
                        LaneOccupancy {
                            lane: lane.clone(),
                            ..LaneOccupancy::default()
                        },
                    );
                }
            }
            while let Some(row) = rows.next().await? {
                let lane = row.text(0)?;
                let claim: RuntimeResourceClaim = decode_json(&row.text(2)?, "runtime resource claim")?;
                let entry = lanes.entry(lane.clone()).or_insert_with(|| LaneOccupancy {
                    lane,
                    ..LaneOccupancy::default()
                });
                entry.typical_claim_bytes = entry.typical_claim_bytes.max(claim.estimated_memory_bytes);
                if row.text(1)? == "queued" {
                    entry.queued += 1;
                }
            }
            Ok(lanes
                .into_values()
                .map(|mut occupancy| {
                    let charge = ledger.lane(&workspace, &occupancy.lane);
                    occupancy.active_units = charge.process_units;
                    occupancy.in_flight_requests = charge.in_flight_requests;
                    occupancy.in_flight_estimated_bytes = charge.in_flight_estimated_bytes;
                    occupancy.in_flight_unestimated = charge.in_flight_unestimated;
                    occupancy
                })
                .collect())
        })
    })
    .await
}

pub async fn host_in_flight_bytes(db: &LocalDb, unmeasured_claim_bytes: u64) -> DbResult<u64> {
    let ledger = db
        .read(|conn| Box::pin(async move { ChargeLedger::load(conn).await }))
        .await?;
    Ok(ledger.in_flight_bytes(unmeasured_claim_bytes))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LaneBudget {
    pub lane: String,
    pub active_units: u64,
    pub queued: u64,
    pub in_flight_bytes: u64,
    pub ceiling: Option<u32>,
    pub memory: Option<HostMemoryEnvelope>,
    pub measured_at: Option<i64>,
    pub per_process_bytes: u64,
    pub shortfall: Option<LaneShortfall>,
    pub boot_ramp: Option<SpawnWindow>,
}

impl LaneBudget {
    pub fn headroom_bytes(&self) -> Option<u64> {
        self.memory
            .map(|memory| memory.headroom(self.in_flight_bytes))
    }

    pub fn resident_process_units(&self) -> u32 {
        let measured = self.headroom_bytes().map(|headroom| {
            self.active_units
                .saturating_add(headroom / self.per_process_bytes.max(1))
        });
        let units = match (measured, self.ceiling) {
            (Some(units), Some(ceiling)) => units.min(u64::from(ceiling)),
            (Some(units), None) => units,
            (None, Some(ceiling)) => u64::from(ceiling),
            (None, None) => u64::from(u32::MAX),
        };
        u32::try_from(units).unwrap_or(u32::MAX)
    }

    pub fn capacity(&self) -> RuntimeResourceCapacity {
        RuntimeResourceCapacity {
            resident_process_units: self.resident_process_units(),
            logical_stream_units: u32::MAX,
        }
    }
}
