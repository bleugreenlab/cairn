mod entries;
mod fit;
mod guests;
mod headroom;
mod machines;
mod offers;
mod placement;
mod precedence;
mod queries;
pub mod shared_room;
#[cfg(any(test, feature = "internal-api"))]
mod stranding;
#[cfg(test)]
pub(crate) mod tests;

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};

use cairn_common::executor_protocol::{
    fits, queue_rank, AdmissionMode, AnnouncedRoom, HeadroomRoomHold, Need, ProvisioningRoomHold,
    QueueRank, RoomShort,
};
use cairn_common::wire_vocabulary::CellPriority;

use crate::seat::Seat;

pub type MachineId = String;
pub type EntryId = String;

const FIRST_ROOM_PREFERENCE_MS: u64 = 5_000;
const WARM_HANDOFF_MS: u64 = 15_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub need: Need,
    pub os: String,
    pub warm: bool,
    pub preference: Preference,
    pub key: HardKey,
    pub away: bool,
    pub idle_fallback: IdleFallback,
    pub hosted: Option<Need>,
}

#[allow(clippy::result_large_err)]
fn hosts(capacity: &AnnouncedRoom, candidate: &Candidate) -> Result<(), RoomShort> {
    candidate
        .hosted
        .as_ref()
        .map_or(Ok(()), |hosted| fits(capacity, hosted))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IdleFallback {
    #[default]
    Ineligible,
    Eligible,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Preference {
    pub restart_demoted: bool,
    pub role_affinity: bool,
    pub scratch_holder: bool,
}

impl Preference {
    fn order(self) -> (bool, bool, bool) {
        (
            self.restart_demoted,
            !self.role_affinity,
            !self.scratch_holder,
        )
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardKey {
    pub deferred: bool,
    pub unmeasured_capacity: Option<Option<u64>>,
    pub clamped: bool,
}

impl HardKey {
    fn order(&self) -> (bool, Reverse<Option<Option<u64>>>, bool) {
        (
            self.deferred,
            Reverse(self.unmeasured_capacity),
            self.clamped,
        )
    }

    fn disfavoured(&self) -> bool {
        self.deferred || self.clamped
    }

    fn no_less_safe_than(&self, other: &Self) -> bool {
        self.deferred <= other.deferred && self.clamped <= other.clamped
    }
}

#[derive(Debug, Clone)]
pub struct Waiting {
    pub entry_id: EntryId,
    pub seat: Seat,
    pub priority: CellPriority,
    pub queued_at_unix_ms: u64,
    pub sequence: u64,
    pub horizon_unix_ms: u64,
    pub reserve_from_unix_ms: u64,
    pub candidates: HashMap<MachineId, Candidate>,
    pub may_spill: bool,
    pub warm_home: Option<MachineId>,
    pub pinned_interactive_compile: Option<MachineId>,
}

impl Waiting {
    fn rank(&self, now_unix_ms: u64) -> (u8, QueueRank) {
        (
            self.seat.tier(now_unix_ms),
            queue_rank(
                self.priority,
                self.queued_at_unix_ms,
                self.sequence,
                now_unix_ms,
            ),
        )
    }

    fn entitled(&self, now_unix_ms: u64) -> bool {
        now_unix_ms >= self.reserve_from_unix_ms
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub entry_id: EntryId,
    pub executor_id: MachineId,
    pub generation: u64,
    pub seq: u64,
    pub reserve: bool,
    pub authorized_from_unix_ms: Option<u64>,
    pub shared_charge_id: Option<u64>,
    pub admission: AdmissionMode,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Effects {
    pub assigned: Vec<Assignment>,
    pub expired: Vec<EntryId>,
    pub released: Vec<(EntryId, MachineId, u64)>,
    pub unpinned: Vec<Unpinned>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unpinned {
    pub entry_id: EntryId,
    pub executor_id: MachineId,
    pub home_need: Option<Need>,
    pub home_clamped: bool,
    pub home_deferred: bool,
}

impl Effects {
    pub fn absorb(&mut self, other: Effects) {
        self.assigned.extend(other.assigned);
        self.expired.extend(other.expired);
        self.released.extend(other.released);
        self.unpinned.extend(other.unpinned);
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    pub passes: u64,
    pub fit_evaluations: u64,
}

#[derive(Debug, Clone)]
struct Announced {
    seq: u64,
    figures_seq: u64,
    since_unix_ms: u64,
    room: AnnouncedRoom,
    capacity: AnnouncedRoom,
    left: AnnouncedRoom,
    offered: HashMap<EntryId, Taken>,
    pending_cells: HashMap<EntryId, CellDebit>,
    claimed_cells: Vec<CellDebit>,
    claimed: Vec<Taken>,
    refused: Vec<Taken>,
    refusals: u32,
}

impl Announced {
    fn new(seq: u64, room: AnnouncedRoom, now_unix_ms: u64) -> Self {
        Self {
            seq,
            figures_seq: seq,
            since_unix_ms: now_unix_ms,
            capacity: room.capacity(),
            left: room.clone(),
            room,
            offered: HashMap::new(),
            pending_cells: HashMap::new(),
            claimed_cells: Vec::new(),
            claimed: Vec::new(),
            refused: Vec::new(),
            refusals: 0,
        }
    }

    fn left_without_refused(&self) -> AnnouncedRoom {
        let mut without = self.clone();
        without.refused.clear();
        without.recharge();
        without.left
    }

    fn accounts_for_claim(&self, entry: &str) -> bool {
        self.room
            .cell_room
            .as_ref()
            .is_some_and(|cells| cells.claims.iter().any(|id| id == entry))
    }

    fn recharge(&mut self) {
        let mut left = self.room.clone();
        let shares = || {
            self.offered
                .values()
                .chain(&self.claimed)
                .chain(&self.refused)
        };
        for share in shares() {
            if let Some((hold, hold_need)) = &share.hold {
                left.give_back(hold_need);
                left.holds.retain(|held| held.entry_id != hold.entry_id);
            }
        }
        for share in shares() {
            left.charge(&share.need);
        }
        for (entry, debit) in &self.pending_cells {
            if !self.accounts_for_claim(entry) {
                debit.charge(&mut left);
            }
        }
        for debit in &self.claimed_cells {
            debit.charge(&mut left);
        }
        self.left = left;
    }
}

#[derive(Debug, Clone)]
struct Machine {
    generation: u64,
    room: Option<Announced>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Standing {
    Waiting,
    Assigned {
        executor_id: MachineId,
        generation: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Taken {
    need: Need,
    hold: Option<(HeadroomRoomHold, Need)>,
}

#[derive(Clone, Debug)]
enum CellDebit {
    Warm {
        project_id: String,
        repository_key: String,
    },
    Cold(ProvisioningRoomHold),
}

impl CellDebit {
    fn charge(&self, room: &mut AnnouncedRoom) {
        match self {
            Self::Warm {
                project_id,
                repository_key,
            } => {
                let pool = room.cell_room.as_mut().and_then(|cells| {
                    cells.warm.iter_mut().find(|pool| {
                        &pool.project_id == project_id && &pool.repository_key == repository_key
                    })
                });
                if let Some(pool) = pool {
                    pool.available = pool.available.saturating_sub(1);
                }
            }
            Self::Cold(hold) => {
                if !room
                    .provisioning
                    .iter()
                    .any(|held| held.project_id == hold.project_id)
                {
                    room.provisioning.push(hold.clone());
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Reservation {
    executor_id: MachineId,
    generation: u64,
    settles_after: Option<u64>,
    confirmed: bool,
}

#[derive(Debug, Clone)]
struct Entry {
    waiting: Waiting,
    prefer_until_unix_ms: u64,
    standing: Standing,
    handoff: Option<(u64, Option<u64>)>,
    declined_at: HashMap<MachineId, u64>,
    turned_away: HashMap<MachineId, u64>,
    reserved_on: Option<Reservation>,
    hold_lost: HashMap<MachineId, u64>,
    guest_on: HashSet<MachineId>,
}

impl Entry {
    fn reserved_here(&self, executor_id: &str) -> bool {
        self.reserved_on
            .as_ref()
            .is_some_and(|reservation| reservation.executor_id == executor_id)
    }

    fn hold_lost_under(&self, executor_id: &str, figures_seq: u64) -> bool {
        self.hold_lost
            .get(executor_id)
            .is_some_and(|lost| *lost >= figures_seq)
    }

    fn refused_under(&self, executor_id: &str, seq: u64) -> bool {
        self.declined_at
            .get(executor_id)
            .is_some_and(|declined| *declined >= seq)
    }

    fn turned_away_under(&self, executor_id: &str, figures_seq: u64) -> bool {
        self.turned_away
            .get(executor_id)
            .is_some_and(|turned| *turned >= figures_seq)
    }
}

#[derive(Debug, Default)]
pub struct Dispatcher {
    machines: HashMap<MachineId, Machine>,
    entries: HashMap<EntryId, Entry>,
    eligible: HashMap<MachineId, HashSet<EntryId>>,
    deadlines: BTreeSet<(u64, EntryId)>,
    entitled: HashSet<EntryId>,
    work: Work,
    pub shared_memory: shared_room::SharedRoomLedger,
}
