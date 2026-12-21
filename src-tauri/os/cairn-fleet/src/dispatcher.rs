//! The room-driven dispatcher (cairn/7303): machines announce their room, and
//! the waiting work that fits it is handed to them.
//!
//! This replaced a per-request placement loop that re-surveyed and re-ranked
//! every machine for every waiting request four times a second and on every
//! status post from any machine. Its cost was the number of waiting requests
//! times the posting rate, however cheap each pass was made. Here nothing
//! runs while nothing changes: each mutator below is called from the event
//! that changed something, and matches only the (entry, machine) pairs whose
//! inputs that event changed.
//!
//! - [`Dispatcher::set_room`]: one machine's room, walked against the entries
//!   that may run there, stopping once the room is spent.
//! - [`Dispatcher::enqueue`], [`Dispatcher::set_candidates`]: one entry,
//!   matched against the rooms already announced.
//! - [`Dispatcher::decline`]: the declined entry, against the other
//!   machines; and on the machine's first refusal since its last claim
//!   under its figures, that machine, for the room the offer took and gives
//!   back.
//! - [`Dispatcher::requeue`]: the entry, and the machine its offer went to,
//!   for the room the offer took and gives back.
//! - [`Dispatcher::withdraw`]: the machine its offer went to, for the room
//!   the offer took and gives back.
//! - [`Dispatcher::claimed`]: nothing is matched. The machine's next
//!   announcement carries what changed.
//! - [`Dispatcher::deadline_reached`]: the entries whose entitlement to hold
//!   room, or whose horizon, has arrived.
//!
//! Whether an entry may go to a machine is a pure function of four values,
//! all private to this type: the entry's need on that machine, whether the
//! machine is eligible for it, the machine's room less what was assigned since
//! that room was announced, and the room seq at which the machine last
//! refused the entry. Every mutator ends by matching the pairs whose inputs it
//! changed, so at rest no waiting entry fits a machine's room unless it was
//! refused there under that room, the room is short of it only by the shares
//! that machine kept after refusing twice under it, or the assignment-time
//! check (`admit`) turned it away there under that room. [`Dispatcher::stranded`]
//! checks that, and the tests check it after every event of random sequences,
//! with an `admit` that sometimes says no.
//!
//! Admission stays the machine's (tenet 834): the room is what the machine
//! announced, and the fit is [`fits_offer`], the function the machine's own
//! claim uses. The announced room is net of the machine's protected headroom
//! hold; an entry that passes that hold (its own, or an entitled older entry
//! the drained room fits: [`passes_protected_hold`]) is judged with the
//! hold's need given back, exactly as the claim judges it. A refusal is the
//! machine's word on a room that moved between its announcement and the
//! offer; it is paced by room seq, never interpreted.
//!
//! This type holds no lock, does no I/O and reads no clock: the caller passes
//! `now`, and `admit` is the caller's last look at a pair before it is
//! assigned (a link gone stale, a pipe floor), which costs one call per
//! assignment rather than one per waiting entry.

#[path = "dispatcher/shared_room.rs"]
pub mod shared_room;

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};

use cairn_common::executor_protocol::{
    fits, fits_offer, passes_protected_hold, queue_rank, AdmissionMode, AnnouncedRoom,
    HeadroomRoomHold, Need, Precedence, ProvisioningRoomHold, QueueRank, RoomShort,
};
use cairn_common::wire_vocabulary::CellPriority;

use super::seat::Seat;

pub type MachineId = String;
pub type EntryId = String;

// Opening room frames race after attachment. A preference gets one short
// opportunity, even for immediately entitled lanes, never a wait for load.
const FIRST_ROOM_PREFERENCE_MS: u64 = 5_000;

/// What one entry needs on one machine it may run on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub need: Need,
    /// The machine's warm roots hold the request's base commit: preferred
    /// among machines whose room fits (tenet 1395), never required.
    pub warm: bool,
    pub preference: Preference,
    /// Where the machine stands among the entry's machines on what its
    /// memory can do for this work, before warmth or room.
    pub key: HardKey,
    /// Away for a reason that ends on its own (emptied for an executor
    /// update), or waiting for its figure at a changed slot width. Never
    /// offered the entry, and never asked to hold room for
    /// it; it can still keep a deferred or clamped entry off a machine its
    /// key ranks ahead of, until the entry's reserve-from instant.
    pub away: bool,
    /// Whether the machine may take the entry alone, idle, past its live
    /// memory and memory budget when no machine fits it ordinarily
    /// ([`AdmissionMode::IdleMemoryFallback`]).
    pub idle_fallback: IdleFallback,
    /// The need of the work a fresh home placed here would host, when the
    /// entry is one. While the machine's announced capacity (its room with
    /// nothing running and its standing residents still charged) does not
    /// fit this need, the machine is never chosen or held for the entry; it
    /// is judged again against every capacity the machine announces. `need`
    /// stays what the entry itself charges.
    pub hosted: Option<Need>,
}

/// Whether `candidate`'s hosted work fits `capacity`, the shortfall when it
/// does not. Work hosting nothing always does.
#[allow(clippy::result_large_err)]
fn hosts(capacity: &AnnouncedRoom, candidate: &Candidate) -> Result<(), RoomShort> {
    candidate
        .hosted
        .as_ref()
        .map_or(Ok(()), |hosted| fits(capacity, hosted))
}

/// Whether a candidate machine may admit its entry as an idle-memory
/// fallback, worked out once with the entry's needs: a fact about the
/// machine's platform, its single-process verdict and its protocol, never a
/// reading of its load.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IdleFallback {
    #[default]
    Ineligible,
    /// A macOS machine whose single-process verdict passed or was waived,
    /// speaking a protocol that admits the fallback.
    Eligible,
}

/// Affinities among machines whose room fits. Smaller is better. These do
/// not authorize waiting for a busy machine, unlike the memory-safety key.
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

/// The memory-safety order of fitting rooms and headroom choices. A preferred
/// host's empty capacity does not delay another host's fitting room
/// ([`Dispatcher::blocker`]). Each part is a fact about the
/// machine's size against this work, worked out once when the entry's needs
/// are, never a reading of its load.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardKey {
    /// The demand is a class prior, not a measurement of this work, and the
    /// machine cannot give one process that much: its first run there would
    /// be the measurement, and a likely kill.
    pub deferred: bool,
    /// The work compiles Rust and no single process of it was ever measured:
    /// what the machine can give one process (`Some(None)` while its total is
    /// unread), larger first. `None` for any other work.
    pub unmeasured_capacity: Option<Option<u64>>,
    /// The measured demand is above what the machine will ever reserve, so
    /// its need there is the clamp, not the demand.
    pub clamped: bool,
}

impl HardKey {
    /// Smaller is better: undeferred first, then the most single-process
    /// capacity for an unmeasured compile, then unclamped.
    fn order(&self) -> (bool, Reverse<Option<Option<u64>>>, bool) {
        (
            self.deferred,
            Reverse(self.unmeasured_capacity),
            self.clamped,
        )
    }

    /// The machine would run the work at a size it was not measured to hold.
    /// Its fitting room may wait briefly for a better host's opening frame.
    fn disfavoured(&self) -> bool {
        self.deferred || self.clamped
    }
}

/// An entry joining the dispatcher.
#[derive(Debug, Clone)]
pub struct Waiting {
    pub entry_id: EntryId,
    /// Where this work sits among kinds of waiting work, ranked ahead of the
    /// executor's own order (tenet 1502). A main-cadence lane's seat changes
    /// tier at its `reserve_from_unix_ms`, which is the instant its freshness
    /// ceiling passes, so that deadline is also its promotion.
    pub seat: Seat,
    pub priority: CellPriority,
    pub queued_at_unix_ms: u64,
    pub sequence: u64,
    pub horizon_unix_ms: u64,
    /// When this entry becomes entitled to hold room on a machine whose room
    /// it could fit once that machine's running work ends.
    pub reserve_from_unix_ms: u64,
    /// The machines this entry may run on, with its need on each. A machine
    /// missing here is one the entry can never be offered to.
    pub candidates: HashMap<MachineId, Candidate>,
    /// The caller left the machine to placement: neither pinned nor named,
    /// and free to move. Only such work waits for a better machine.
    pub may_spill: bool,
    /// The machine this entry is pinned to only because its work is warm
    /// there (tenet 1395). `candidates` then holds every machine the entry
    /// could run on with the pin lifted. The home is taken whenever it can
    /// take the entry; on any pass where it cannot and another candidate
    /// can, the entry is released ([`Effects::unpinned`]) rather than
    /// offered there, so the caller can run it away from its home. Room is
    /// only ever held for it on the home.
    pub warm_home: Option<MachineId>,
    pub pinned_interactive_compile: Option<MachineId>,
}

impl Waiting {
    /// Larger is earlier: the seat's tier, then the executor's own order.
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

/// An entry handed to a machine: the caller offers it there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub entry_id: EntryId,
    pub executor_id: MachineId,
    pub generation: u64,
    /// The room seq the assignment was made under.
    pub seq: u64,
    /// The entry fits no room, and this machine's room would fit it once its
    /// running work ended: the offer asks it to hold room (tenet 1444).
    pub reserve: bool,
    /// The offer carries the entry's headroom authorization: it asks to hold
    /// room, or goes to the machine already holding room for the entry. The
    /// machine judges an authorized offer's precedence over its protected
    /// hold by it, and keeps the entry's hold standing if it refuses.
    pub authorized_from_unix_ms: Option<u64>,
    /// Runner-local lifetime obligation; never sent as wire vocabulary.
    pub shared_charge_id: Option<u64>,
    /// How the machine is to admit the offer: the attempt's reservation
    /// carries it to the offer and its grant.
    pub admission: AdmissionMode,
}

/// What a mutator decided, for the caller to carry out.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Effects {
    pub assigned: Vec<Assignment>,
    /// Entries whose horizon arrived while they waited.
    pub expired: Vec<EntryId>,
    /// Headroom an entry no longer needs on a machine: the caller sends
    /// `ReleaseHeadroom`.
    pub released: Vec<(EntryId, MachineId, u64)>,
    /// Entries pinned only for warmth whose home could not take them while
    /// another machine could: they have left the dispatcher, and the caller
    /// tells each one where it can run instead.
    pub unpinned: Vec<Unpinned>,
}

/// A warmth-pinned entry released from its home ([`Waiting::warm_home`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unpinned {
    pub entry_id: EntryId,
    /// The machine that can take it, ranked best among those that can.
    pub executor_id: MachineId,
    /// Its need on its home, when the home was a candidate: what the caller
    /// words the home's shortfall against.
    pub home_need: Option<Need>,
    /// The home's room fit it, but only clamped below its measured demand,
    /// while `executor_id` runs it whole.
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

/// Work done, for [`runner counters`]: what the old loop
/// counted as passes and fit evaluations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    /// Matches run: one per walk of a machine, one per entry placed.
    pub passes: u64,
    pub fit_evaluations: u64,
}

#[derive(Debug, Clone)]
struct Announced {
    seq: u64,
    /// The seq of the frame that first announced these figures. A refusal
    /// given under it or later still stands: a frame repeating the figures
    /// moves `seq`, not this, and the machine would refuse the same need
    /// against the same figures again.
    figures_seq: u64,
    /// When a room with these figures was first announced: a later frame
    /// that repeats them moves the seq, not this.
    since_unix_ms: u64,
    room: AnnouncedRoom,
    /// [`AnnouncedRoom::capacity`] of `room`: whether this machine could ever
    /// hold a need, which is what keeps an entry off the machines behind it
    /// on the entry's hard key. It moves only with the machine's size and
    /// budgets, never with the work it runs or a brake.
    capacity: AnnouncedRoom,
    /// The room less every share taken from it: `offered`, `claimed` and
    /// `refused`.
    left: AnnouncedRoom,
    /// What each offer still out took from these figures. An offer that ends
    /// with neither a claim nor a refusal gives its share back: the machine
    /// never ran it, and never said its room could not.
    offered: HashMap<EntryId, Taken>,
    pending_cells: HashMap<EntryId, CellDebit>,
    claimed_cells: Vec<CellDebit>,
    /// The shares of offers the machine claimed under these figures: it runs
    /// them. Figures that count them replace this whole.
    claimed: Vec<Taken>,
    /// The shares of offers the machine refused under these figures with an
    /// earlier refusal and no claim between (cairn/7339 comment 11), kept
    /// until new figures replace them. The first refusal gives its share
    /// back: the machine may have refused for a reason of that entry's own,
    /// and keeping it would leave an idle machine unoffered the next entry
    /// that fits. One after it is the machine's word that its room is short;
    /// giving that back too would offer a machine refusing everything each
    /// waiting entry in turn. So these figures offer what they fit and one
    /// more, whatever is waiting.
    refused: Vec<Taken>,
    /// Refusals of offers that took a share of these figures, since the
    /// machine's last claim under them.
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

    /// What `left` would be with the refused shares given back.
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

    /// Work `left` out from the room and the shares taken from it: each
    /// passed hold given back, then each need charged, so a figure that
    /// saturates comes out the same whatever order the shares were taken in.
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
    /// Handed to a machine; the caller's offer is out. Nothing matches it
    /// until the machine answers.
    /// What it took from that machine's room is kept in the room's
    /// [`Announced::offered`].
    Assigned {
        executor_id: MachineId,
        generation: u64,
    },
}

/// What one offer took from the room it was assigned under: the entry's
/// need, and the entry's own protected hold, which its claim consumes.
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

/// A machine an entry could hold room on, in the order [`Dispatcher::reserve`]
/// prefers it.
struct HoldChoice {
    key: HardKey,
    holds_other_room: bool,
    holding_here: usize,
    committed_cores: u64,
    owed_memory: u64,
    executor_id: MachineId,
    generation: u64,
    seq: u64,
    need: Need,
}

impl HoldChoice {
    /// The hard key first (D3): a preference for an uncommitted machine never
    /// puts the hold on one that would clamp or defer the work.
    #[allow(clippy::type_complexity)]
    fn order(
        &self,
    ) -> (
        (bool, Reverse<Option<Option<u64>>>, bool),
        bool,
        usize,
        u64,
        u64,
        &str,
    ) {
        (
            self.key.order(),
            self.holds_other_room,
            self.holding_here,
            self.committed_cores,
            self.owed_memory,
            &self.executor_id,
        )
    }
}

/// Room one machine was asked to hold for an entry. Whether the machine holds
/// it is the machine's own word, the `holds` its room announces (tenet 834):
/// this is either an ask whose answer no room has announced yet, or a hold a
/// room has carried ([`Dispatcher::reconcile_holds`]).
#[derive(Debug, Clone)]
struct Reservation {
    executor_id: MachineId,
    generation: u64,
    /// `None` while the reserve offer is out. Once the machine refused it,
    /// the runner's room seq at the refusal: a room with a later seq was
    /// computed after the machine decided, so it carries the hold or the
    /// machine never installed it.
    settles_after: Option<u64>,
    /// A room has carried the hold since the ask, so one that stops carrying
    /// it means the machine dropped it.
    confirmed: bool,
}

#[derive(Debug, Clone)]
struct Entry {
    waiting: Waiting,
    prefer_until_unix_ms: u64,
    standing: Standing,
    /// Machine to the room seq it last refused this entry under. A refusal
    /// belongs to the process that gave it: it is forgotten when that
    /// machine's link ends or a new process attaches, whose room seq starts
    /// again from 1.
    declined_at: HashMap<MachineId, u64>,
    /// Machine to the figures seq under which `admit` last turned this entry
    /// away there (a stale link, a degraded pipe, room a resident model
    /// holds). Such a machine keeps the entry off the machines behind it no
    /// more than a silent one does ([`Dispatcher::blocker`]). It ends with
    /// the process. New figures and [`Dispatcher::rewalk`] ask `admit` again
    /// ([`Dispatcher::ask_admit_again`]): it is kept under the new figures
    /// while `admit` still turns the entry away, and forgotten once it does
    /// not.
    turned_away: HashMap<MachineId, u64>,
    /// The machine holding room for this entry, sticky while it stays
    /// eligible and its announced room keeps the hold.
    reserved_on: Option<Reservation>,
    /// Machine to the figures seq under which its announced room showed this
    /// entry's hold missing. It paces asking that machine again
    /// ([`Dispatcher::reserve`]): only once its figures move past the loss,
    /// so a machine that drops the hold under a brake is not asked on every
    /// frame. It ends with the process.
    hold_lost: HashMap<MachineId, u64>,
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

/// The placement state of every waiting entry and every attached machine.
#[derive(Debug, Default)]
pub struct Dispatcher {
    machines: HashMap<MachineId, Machine>,
    entries: HashMap<EntryId, Entry>,
    /// For each machine, the entries that may run there.
    eligible: HashMap<MachineId, HashSet<EntryId>>,
    /// Every entry's pending reserve-from and horizon instants.
    deadlines: BTreeSet<(u64, EntryId)>,
    /// The entries entitled to hold room: work whose reserve-from instant
    /// has passed. One holding none asks again when a
    /// machine it may run on announces new figures.
    entitled: HashSet<EntryId>,
    work: Work,
    /// Guarded by the same mutex as matching and assignment.
    pub shared_memory: shared_room::SharedRoomLedger,
}

/// What is left of `room` for other work once `need` is placed there: free
/// cores for compile work, which is sized in slots, otherwise free memory.
fn left_after(room: &AnnouncedRoom, need: &Need) -> u64 {
    let mut after = room.clone();
    after.charge(need);
    if need.compile {
        after.cores.free()
    } else {
        after.memory.map_or(0, |memory| memory.free_bytes())
    }
}

impl Dispatcher {
    pub fn take_work(&mut self) -> Work {
        std::mem::take(&mut self.work)
    }

    pub fn contains(&self, entry_id: &str) -> bool {
        self.entries.contains_key(entry_id)
    }

    /// The entries [`Self::deadline_reached`] at `now` would expire: their
    /// horizon has arrived.
    pub fn expiring(&self, now_unix_ms: u64) -> Vec<EntryId> {
        self.deadlines
            .iter()
            .take_while(|(at, _)| *at <= now_unix_ms)
            .filter(|(_, entry_id)| {
                self.entries
                    .get(entry_id)
                    .is_some_and(|entry| now_unix_ms >= entry.waiting.horizon_unix_ms)
            })
            .map(|(_, entry_id)| entry_id.clone())
            .collect()
    }

    /// The earliest instant [`Self::deadline_reached`] has work at.
    pub fn next_deadline(&self) -> Option<u64> {
        self.deadlines.first().map(|(at, _)| *at)
    }

    /// The room seq `executor_id` last refused `entry_id` under.
    pub fn declined_at(&self, entry_id: &str, executor_id: &str) -> Option<u64> {
        self.entries
            .get(entry_id)?
            .declined_at
            .get(executor_id)
            .copied()
    }

    /// The machine asked to hold room for `entry_id`, if one is.
    pub fn reserved_on(&self, entry_id: &str) -> Option<&str> {
        self.entries
            .get(entry_id)?
            .reserved_on
            .as_ref()
            .map(|reservation| reservation.executor_id.as_str())
    }

    /// The room seq under which `executor_id`'s announced room showed it no
    /// longer holds room for `entry_id`, while that stands: the entry holds
    /// no room there, and the machine still announces the figures the hold
    /// was lost under, so it is asked again only once they change.
    pub fn hold_lost(&self, entry_id: &str, executor_id: &str) -> Option<u64> {
        let entry = self.entries.get(entry_id)?;
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        let lost = *entry.hold_lost.get(executor_id)?;
        (!entry.reserved_here(executor_id) && lost >= announced.figures_seq).then_some(lost)
    }

    /// The entries `executor_id`'s link `generation` was asked to hold room
    /// for, whether or not its answer is announced yet. The machine keeps a
    /// hold only while the runner's waiting report names the hold's request.
    pub fn reserved_on_link(&self, executor_id: &str, generation: u64) -> Vec<EntryId> {
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|entry_id| {
                self.entries
                    .get(*entry_id)
                    .and_then(|entry| entry.reserved_on.as_ref())
                    .is_some_and(|reservation| {
                        reservation.executor_id == executor_id
                            && reservation.generation == generation
                    })
            })
            .cloned()
            .collect()
    }

    /// Whether the refusal `executor_id` gave `entry_id` still stands: it was
    /// given under the figures the machine still announces.
    pub fn refusal_stands(&self, entry_id: &str, executor_id: &str) -> bool {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return false;
        };
        entry.refused_under(executor_id, announced.figures_seq)
    }

    /// Whether `admit`'s turning `entry_id` away from `executor_id` stands:
    /// the entry may run there, and it was turned away under the figures
    /// the machine still announces.
    pub fn turned_away_stands(&self, entry_id: &str, executor_id: &str) -> bool {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return false;
        };
        entry.waiting.candidates.contains_key(executor_id)
            && entry.turned_away_under(executor_id, announced.figures_seq)
    }

    /// The seat and reserve-from instant `entry_id` is ranked and entitled by.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn seat_of(&self, entry_id: &str) -> Option<(Seat, u64)> {
        self.entries
            .get(entry_id)
            .map(|entry| (entry.waiting.seat, entry.waiting.reserve_from_unix_ms))
    }

    /// Every entitled waiting entry, with the machine holding room for it.
    #[cfg(test)]
    pub fn entitled_waiting(&self) -> HashMap<EntryId, Option<MachineId>> {
        self.entitled
            .iter()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                (entry.standing == Standing::Waiting).then(|| {
                    (
                        entry_id.clone(),
                        entry
                            .reserved_on
                            .as_ref()
                            .map(|reservation| reservation.executor_id.clone()),
                    )
                })
            })
            .collect()
    }

    /// When `executor_id`'s current room figures were first announced.
    pub fn room_since(&self, executor_id: &str) -> Option<u64> {
        self.machines
            .get(executor_id)?
            .room
            .as_ref()
            .map(|announced| announced.since_unix_ms)
    }

    /// The need `entry` would be offered `executor_id` at as an idle-memory
    /// fallback, when that is the only way it fits: the candidate is
    /// [`IdleFallback::Eligible`] and offerable, its ordinary need does not
    /// fit what is left of the room (an ordinary fit belongs to the ordinary
    /// tier, and is never marked), and the marked need does.
    fn idle_fallback_need(
        &self,
        entry: &Entry,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<Need> {
        let candidate = entry.waiting.candidates.get(executor_id)?;
        if candidate.away || candidate.idle_fallback != IdleFallback::Eligible {
            return None;
        }
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        if entry.refused_under(executor_id, announced.figures_seq)
            || self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            )
        {
            return None;
        }
        let need = candidate.need.as_idle_fallback();
        self.fits_left(entry, executor_id, &announced.left, &need, now_unix_ms)
            .then_some(need)
    }

    /// Whether `entry_id`'s need fits what is left of `executor_id`'s room at
    /// `now`, judged exactly as the walk judges it, with the shortfall when
    /// it does not. `None` when the entry may not run there or the machine
    /// has announced no room.
    pub fn shortfall(
        &self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<Result<(), RoomShort>> {
        let entry = self.entries.get(entry_id)?;
        let need = &entry.waiting.candidates.get(executor_id)?.need;
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        Some(self.fit_left(entry, executor_id, &announced.left, need, now_unix_ms))
    }

    /// The machine that keeps `entry_id` off `executor_id` now, if one does:
    /// see [`Self::blocker`].
    pub fn held_off_by(&self, entry_id: &str, executor_id: &str, now_unix_ms: u64) -> Option<&str> {
        let entry = self.entries.get(entry_id)?;
        self.blocker(entry, executor_id, now_unix_ms)
    }

    /// Remaining grace, preference reason, and its fixed end. The same
    /// deadline governs memory and affinity preferences over fitting room.
    pub fn first_room_wait(
        &self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<(u64, &'static str, u64)> {
        let entry = self.entries.get(entry_id)?;
        let by = self.blocker(entry, executor_id, now_unix_ms)?;
        let here = entry.waiting.candidates.get(executor_id)?;
        let preferred = entry.waiting.candidates.get(by)?;
        let reason = if here.key.order() != preferred.key.order() {
            "memory capacity"
        } else if here.preference.restart_demoted != preferred.preference.restart_demoted {
            "surviving runner restarts"
        } else if here.preference.role_affinity != preferred.preference.role_affinity {
            "its dedicated service or publication role"
        } else {
            "its live scratch holder"
        };
        Some((
            entry.prefer_until_unix_ms.saturating_sub(now_unix_ms),
            reason,
            entry.prefer_until_unix_ms,
        ))
    }

    /// The machine that keeps `entry` off `executor_id`: one ahead of it on
    /// the entry's hard key that could hold the entry. The best such machine
    /// is named, by key and then name. Nothing keeps off work its caller
    /// placed (pinned, named, or kept home).
    ///
    /// Fitting room takes precedence over a full preferred host. During the
    /// fixed opening grace only a preferred host whose remaining room fits,
    /// or a silent host for which this entry is next, may keep it off. After
    /// that grace no preference keeps fitting room idle.
    ///
    /// When this machine does not fit, hold choices still respect capacity:
    /// a preferred host whose capacity fits keeps
    /// the entry off; one that refused the entry under the figures it still
    /// announces does so only until the entry's reserve-from instant (D1), so
    /// a refusal that moves no figures cannot hold the entry to its horizon.
    ///
    /// A machine that cannot be offered the entry now stands as a silent one
    /// (D2): it keeps off only deferred or clamped work (what this machine
    /// would run at a size nobody measured it to hold), and only until the
    /// entry's reserve-from instant, which [`Self::deadline_reached`] places
    /// it at. That is one attached that has announced nothing yet (after a
    /// rebuild every machine re-attaches and announces in any order, and the
    /// small machine speaking first must not take work the large one,
    /// seconds from speaking, could hold), one away for an update, and one
    /// the caller's `admit` turned this entry away from under the figures it
    /// still announces. A machine with no link keeps nothing off.
    fn blocker<'a>(
        &'a self,
        entry: &'a Entry,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<&'a str> {
        let waiting = &entry.waiting;
        if !waiting.may_spill {
            return None;
        }
        let here = waiting.candidates.get(executor_id)?;
        let disfavoured = here.key.disfavoured();
        let early = now_unix_ms < waiting.reserve_from_unix_ms;
        let fits_here = self
            .machines
            .get(executor_id)
            .and_then(|m| m.room.as_ref())
            .is_some_and(|a| self.fits_left(entry, executor_id, &a.left, &here.need, now_unix_ms));
        // WHY: The opening-frame grace is fixed; later frames or refusals cannot renew it.
        if fits_here && now_unix_ms >= entry.prefer_until_unix_ms {
            return None;
        }
        waiting
            .candidates
            .iter()
            .filter(|(id, better)| {
                better.key.order() < here.key.order()
                    && self
                        .machines
                        .get(*id)
                        .is_some_and(|machine| match &machine.room {
                            None => {
                                disfavoured
                                    && early
                                    && (!fits_here || !better.away)
                                    && self.next_for_opening_room(entry, id, now_unix_ms)
                            }
                            Some(announced) => {
                                let silent = better.away
                                    || entry.turned_away_under(id, announced.figures_seq);
                                if fits_here {
                                    return !silent
                                        && !entry.refused_under(id, announced.figures_seq)
                                        && self.fits_left(
                                            entry,
                                            id,
                                            &announced.left,
                                            &better.need,
                                            now_unix_ms,
                                        );
                                }
                                fits(&announced.capacity, &better.need).is_ok()
                                    && hosts(&announced.capacity, better).is_ok()
                                    && if silent {
                                        disfavoured && early
                                    } else {
                                        early || !entry.refused_under(id, announced.figures_seq)
                                    }
                            }
                        })
            })
            .min_by(|a, b| a.1.key.order().cmp(&b.1.key.order()).then(a.0.cmp(b.0)))
            .map(|(id, _)| id.as_str())
            .or_else(|| {
                // An attached machine gets one bounded opportunity to announce
                // its first room. Once it speaks, affinity never waits for load.
                if now_unix_ms >= entry.prefer_until_unix_ms {
                    return None;
                }
                waiting
                    .candidates
                    .iter()
                    .filter(|(id, better)| {
                        !better.away
                            && better.key.order() == here.key.order()
                            && better.preference.order() < here.preference.order()
                            && self.machines.get(*id).is_some_and(|m| m.room.is_none())
                            && self.next_for_opening_room(entry, id, now_unix_ms)
                    })
                    .min_by(|a, b| {
                        a.1.preference
                            .order()
                            .cmp(&b.1.preference.order())
                            .then(a.0.cmp(b.0))
                    })
                    .map(|(id, _)| id.as_str())
            })
    }

    /// Whether `executor_id` is a machine `entry` may only be released to,
    /// never offered or held on: any but the home of a warmth-pinned entry.
    fn release_only(entry: &Entry, executor_id: &str) -> bool {
        entry
            .waiting
            .warm_home
            .as_deref()
            .is_some_and(|home| home != executor_id)
    }

    /// Release a warmth-pinned entry to `executor_id`, which can take it
    /// while its home cannot: it leaves the dispatcher as a withdrawal does.
    fn release_warmth(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let entry = &self.entries[entry_id];
        let home = entry
            .waiting
            .warm_home
            .as_ref()
            .and_then(|home| entry.waiting.candidates.get(home).map(|c| (home, c)));
        let home_need = home.map(|(_, candidate)| candidate.need.clone());
        let home_key = home
            .filter(|(home, _)| {
                self.shortfall(entry_id, home, now_unix_ms)
                    .is_some_and(|fit| fit.is_ok())
            })
            .map(|(_, candidate)| candidate.key)
            .unwrap_or_default();
        let target_key = entry
            .waiting
            .candidates
            .get(executor_id)
            .map(|candidate| candidate.key)
            .unwrap_or_default();
        let mut effects = self.withdraw(entry_id, now_unix_ms, admit);
        effects.unpinned.push(Unpinned {
            entry_id: entry_id.to_string(),
            executor_id: executor_id.to_string(),
            home_need,
            home_clamped: home_key.clamped && !target_key.clamped && !target_key.deferred,
            home_deferred: home_key.deferred && !target_key.deferred,
        });
        effects
    }

    /// A silent host gets grace for only its next waiting entry, not every
    /// request that could use its eventual room. Standing lanes lead as they
    /// do in an announced-room walk.
    fn next_for_opening_room(&self, entry: &Entry, executor_id: &str, now: u64) -> bool {
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .all(|id| {
                self.entries.get(id).is_none_or(|other| {
                    other.standing != Standing::Waiting
                        || other
                            .waiting
                            .candidates
                            .get(executor_id)
                            .is_none_or(|c| c.away)
                        || self.rank_on(other, executor_id, now)
                            <= self.rank_on(entry, executor_id, now)
                })
            })
    }

    /// Place again every waiting entry that may run on `executor_id` and on
    /// a machine behind it on the entry's hard key: whether this machine
    /// keeps the entry off that one turned on what just changed here (the
    /// capacity its room announces, or its link). Entries whose machines all
    /// stand level cannot be kept off by it and are not touched.
    fn place_behind(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut behind: Vec<((u8, QueueRank), EntryId)> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                let candidate = entry.waiting.candidates.get(executor_id)?;
                let here = (candidate.key.order(), candidate.preference.order());
                (entry.standing == Standing::Waiting
                    && entry.waiting.may_spill
                    && entry
                        .waiting
                        .candidates
                        .values()
                        .any(|other| (other.key.order(), other.preference.order()) > here))
                .then(|| (entry.waiting.rank(now_unix_ms), entry_id.clone()))
            })
            .collect();
        behind.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        for (_, entry_id) in behind {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    /// The latest room `executor_id` announced and what is left of it.
    pub fn room(&self, executor_id: &str) -> Option<(u64, &AnnouncedRoom, &AnnouncedRoom)> {
        self.machines
            .get(executor_id)?
            .room
            .as_ref()
            .map(|announced| (announced.seq, &announced.room, &announced.left))
    }

    /// The machines `entry_id` may run on, with its need on each.
    /// The entries still waiting (not offered) that may run on `executor_id`,
    /// oldest first, each with when it began waiting.
    pub fn waiting_on(&self, executor_id: &str) -> Vec<(EntryId, u64)> {
        let Some(eligible) = self.eligible.get(executor_id) else {
            return Vec::new();
        };
        let mut waiting: Vec<(EntryId, u64)> = eligible
            .iter()
            .filter_map(|id| {
                let entry = self.entries.get(id)?;
                (entry.standing == Standing::Waiting)
                    .then(|| (id.clone(), entry.waiting.queued_at_unix_ms))
            })
            .collect();
        waiting.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        waiting
    }

    /// The closures of `executor_id`'s announced room that hold `entry_id`:
    /// those whose scope covers what the entry needs there, exactly as
    /// admission ([`fits`]) judges them. Empty when none applies, when the
    /// entry may not run there, or when the machine has announced no room.
    pub fn holds_on(
        &self,
        entry_id: &str,
        executor_id: &str,
    ) -> Vec<cairn_common::executor_protocol::RoomClosure> {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return Vec::new();
        };
        let Some(candidate) = entry.waiting.candidates.get(executor_id) else {
            return Vec::new();
        };
        announced
            .room
            .closures
            .iter()
            .filter(|closure| closure.scope.covers(&candidate.need))
            .cloned()
            .collect()
    }

    /// For a waiting entry, each machine it may run on that has announced a
    /// room, with that link's generation and the closures holding the entry
    /// there (possibly none).
    pub fn holds_of(
        &self,
        entry_id: &str,
    ) -> Vec<(
        MachineId,
        u64,
        Vec<cairn_common::executor_protocol::RoomClosure>,
    )> {
        let Some(entry) = self
            .entries
            .get(entry_id)
            .filter(|entry| entry.standing == Standing::Waiting)
        else {
            return Vec::new();
        };
        entry
            .waiting
            .candidates
            .keys()
            .filter_map(|executor_id| {
                let machine = self.machines.get(executor_id)?;
                machine.room.as_ref()?;
                Some((
                    executor_id.clone(),
                    machine.generation,
                    self.holds_on(entry_id, executor_id),
                ))
            })
            .collect()
    }

    pub fn candidates(&self, entry_id: &str) -> Option<&HashMap<MachineId, Candidate>> {
        self.entries
            .get(entry_id)
            .map(|entry| &entry.waiting.candidates)
    }

    /// The link generation `executor_id` is attached on, if it is.
    pub fn generation(&self, executor_id: &str) -> Option<u64> {
        self.machines
            .get(executor_id)
            .map(|machine| machine.generation)
    }

    /// Walk `executor_id`'s room again as it stands. For the caller whose
    /// `admit` turned an entry away there for something that may have
    /// cleared since (a link that was stale and is fresh again): `admit` is
    /// asked again for each entry it turned away, so the machine keeps the
    /// entries it now takes off the machines behind it as its room says, and
    /// an entry holding room on one of those asks for room again, as on new
    /// figures.
    pub fn rewalk(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.ask_admit_again(executor_id, admit);
        let mut effects = self.reconsider_compile_holds(executor_id, now_unix_ms, admit);
        effects.absorb(self.walk(executor_id, now_unix_ms, admit));
        effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
        effects
    }

    /// Ask `admit` again about each entry it turned away from `executor_id`:
    /// the turning-away is kept, under the figures the machine announces
    /// now, for each it still turns away, and forgotten for the rest. A
    /// record that lapsed unasked would stand the machine as one that keeps
    /// entries off the machines behind it ([`Self::blocker`]) though `admit`
    /// still turns them away there: an entry holding room behind it would
    /// give that room up for a machine that will not take it.
    fn ask_admit_again(&mut self, executor_id: &str, admit: &mut impl FnMut(&str, &str) -> bool) {
        let Some(figures_seq) = self
            .machines
            .get(executor_id)
            .and_then(|machine| machine.room.as_ref())
            .map(|announced| announced.figures_seq)
        else {
            return;
        };
        let turned: Vec<EntryId> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|entry_id| {
                self.entries
                    .get(*entry_id)
                    .is_some_and(|entry| entry.turned_away.contains_key(executor_id))
            })
            .cloned()
            .collect();
        for entry_id in turned {
            let still = !admit(&entry_id, executor_id);
            if let Some(entry) = self.entries.get_mut(&entry_id) {
                if still {
                    entry
                        .turned_away
                        .insert(executor_id.to_string(), figures_seq);
                } else {
                    entry.turned_away.remove(executor_id);
                }
            }
        }
    }

    /// Remember that `admit` turned `entry_id` away from `executor_id` under
    /// the figures it announces. Whether that is news: the entry was not
    /// already turned away there under them.
    fn turn_away(&mut self, entry_id: &str, executor_id: &str) -> bool {
        let Some(figures_seq) = self
            .machines
            .get(executor_id)
            .and_then(|machine| machine.room.as_ref())
            .map(|announced| announced.figures_seq)
        else {
            return false;
        };
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return false;
        };
        entry
            .turned_away
            .insert(executor_id.to_string(), figures_seq)
            .is_none_or(|before| before < figures_seq)
    }

    /// A machine's link was made, or replaced by a new process. It has no
    /// room until it announces, and a new process has refused nothing yet
    /// and holds no room, so an entry that held room on the old one is
    /// placed again. The link already attached changes nothing: its room may
    /// have arrived first. A link that replaces one that had announced room
    /// no longer keeps entries off the machines behind it by that room, so
    /// they are placed again.
    pub fn attach_link(
        &mut self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let replaced = match self.machines.get(executor_id) {
            Some(machine) if machine.generation == generation => return Effects::default(),
            Some(machine) => machine.room.is_some(),
            None => false,
        };
        self.machines.insert(
            executor_id.to_string(),
            Machine {
                generation,
                room: None,
            },
        );
        self.forget_refusals(executor_id);
        let mut effects = self.drop_reservations_on(executor_id, now_unix_ms, admit);
        if replaced {
            effects.absorb(self.place_behind(executor_id, now_unix_ms, admit));
        }
        effects
    }

    /// Every entry holding room on `executor_id` holds none: the process it
    /// asked has ended. Each is placed again, and may hold room elsewhere.
    /// Nothing is released: no process holds the room.
    fn drop_reservations_on(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let reserving: Vec<EntryId> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|entry_id| {
                self.entries
                    .get(*entry_id)
                    .is_some_and(|entry| entry.reserved_here(executor_id))
            })
            .cloned()
            .collect();
        let mut effects = Effects::default();
        for entry_id in reserving {
            if let Some(entry) = self.entries.get_mut(&entry_id) {
                entry.reserved_on = None;
            }
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    /// [`Self::attach_link`] at time 0, admitting everything, for tests that
    /// attach a machine before anything waits.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn attach(&mut self, executor_id: &str, generation: u64) {
        self.attach_link(executor_id, generation, 0, &mut |_, _| true);
    }

    /// Every refusal `executor_id`'s process gave, every turning-away
    /// `admit` gave under its rooms, and every hold its rooms showed lost:
    /// it has ended. The process after it counts its room from 1 again, so a
    /// record kept by seq would stand over thousands of its rooms.
    fn forget_refusals(&mut self, executor_id: &str) {
        for entry in self.entries.values_mut() {
            entry.declined_at.remove(executor_id);
            entry.turned_away.remove(executor_id);
            entry.hold_lost.remove(executor_id);
        }
    }

    /// A machine's link ended. Entries reserving room there look elsewhere;
    /// entries offered there come back through [`Self::decline`] or
    /// [`Self::requeue`] as the queue ends the generation.
    pub fn detach(
        &mut self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        if !self
            .machines
            .get(executor_id)
            .is_some_and(|machine| machine.generation == generation)
        {
            return Effects::default();
        }
        self.machines.remove(executor_id);
        self.forget_refusals(executor_id);
        let mut effects = self.drop_reservations_on(executor_id, now_unix_ms, admit);
        // A machine with no link keeps nothing off the machines behind it.
        effects.absorb(self.place_behind(executor_id, now_unix_ms, admit));
        effects
    }

    /// A machine announced its room. A frame from a replaced link, or one no
    /// newer than the room held, changes nothing. Every newer frame first
    /// settles the reservations on this machine against the holds it carries
    /// ([`Self::reconcile_holds`]). A newer frame whose figures equal the
    /// room held then moves the seq and matches nothing: the machine's room
    /// did not change, so no refusal it gave can have stopped standing; an
    /// entry whose hold it showed lost asks for room again. New figures ask
    /// `admit` again about the entries it turned away here
    /// ([`Self::ask_admit_again`]) before anything is matched. Figures whose
    /// capacity moved (the first the link announces among them) also place
    /// again the entries this machine may keep off another.
    pub fn set_room(
        &mut self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: AnnouncedRoom,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(machine) = self
            .machines
            .get(executor_id)
            .filter(|machine| machine.generation == generation)
        else {
            return Effects::default();
        };
        let repeats = match machine.room.as_ref() {
            Some(held) if held.seq >= seq => return Effects::default(),
            Some(held) => (held.room == room).then_some(held.figures_seq),
            None => None,
        };
        let (lost, adopted) =
            self.reconcile_holds(executor_id, generation, seq, repeats.unwrap_or(seq), &room);
        if repeats.is_some() {
            if let Some(held) = self
                .machines
                .get_mut(executor_id)
                .and_then(|machine| machine.room.as_mut())
            {
                held.seq = seq;
            }
            let mut effects = Effects::default();
            for entry_id in adopted {
                effects.absorb(self.reserve(&entry_id, now_unix_ms, admit));
            }
            if lost {
                effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
            }
            return effects;
        }
        // A resident starting or ending changes the slot width, not the
        // reservation an offer already took. Only candidate needs are repriced;
        // Taken keeps the shares actually offered under earlier figures.
        let mut effects = Effects::default();
        for entry_id in self.eligible.get(executor_id).into_iter().flatten() {
            let Some(entry) = self.entries.get_mut(entry_id) else {
                continue;
            };
            let reserved_here = entry.reserved_here(executor_id);
            let Some(candidate) = entry.waiting.candidates.get_mut(executor_id) else {
                continue;
            };
            candidate.need = candidate.need.with_slots(room.slots);
            candidate.hosted = candidate.hosted.take().map(|h| h.with_slots(room.slots));
            if !reserved_here {
                continue;
            }
            let capacity = room.capacity();
            if fits(&capacity, &candidate.need).is_err()
                || hosts(&capacity, candidate).is_err()
                || (entry.waiting.pinned_interactive_compile.is_some()
                    && room.slots.slots != 1
                    && !entry.waiting.entitled(now_unix_ms))
            {
                entry.reserved_on = None;
                effects
                    .released
                    .push((entry_id.clone(), executor_id.to_string(), generation));
            }
        }
        let mut announced = Announced::new(seq, room, now_unix_ms);
        let machine = self
            .machines
            .get_mut(executor_id)
            .expect("the machine announcing");
        let capacity_moved = machine
            .room
            .as_ref()
            .is_none_or(|held| held.capacity != announced.capacity);
        if let Some(previous) = machine
            .room
            .as_mut()
            .filter(|_| announced.room.cell_room.is_some())
        {
            announced.pending_cells = std::mem::take(&mut previous.pending_cells);
            announced.recharge();
        }
        machine.room = Some(announced);
        self.ask_admit_again(executor_id, admit);
        effects.absorb(self.reconsider_compile_holds(executor_id, now_unix_ms, admit));
        for entry_id in adopted {
            effects.absorb(self.reserve(&entry_id, now_unix_ms, admit));
        }
        effects.absorb(self.walk(executor_id, now_unix_ms, admit));
        effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
        if capacity_moved {
            effects.absorb(self.place_behind(executor_id, now_unix_ms, admit));
        }
        effects
    }

    /// Settle each reservation on `executor_id` against the holds its room
    /// frame `seq` carries, which say whether the machine holds room for an
    /// entry (tenet 834). A reservation the frame carries is confirmed. One
    /// it lacks is lost when a room had carried it (the machine dropped the
    /// hold: evicted under a brake, say), when the frame was computed after
    /// the machine refused the reserve offer (it never installed the hold),
    /// or when an earlier process was asked; an ask whose answer the frame
    /// may predate is kept. A lost hold is recorded under `figures_seq`
    /// ([`Entry::hold_lost`]), and released nowhere: the machine lacks it.
    ///
    /// A frame carrying a hold for an entitled waiting entry that holds no
    /// room is adopted. The machine announces each room on its own task, so
    /// a frame computed before it installed the hold can arrive after its
    /// refusal, and read as the hold's loss; the next frame carries it. The
    /// caller passes each adopted entry through [`Self::reserve`], which
    /// keeps the hold only where it would have asked for it. An entry
    /// holding room elsewhere is left: the waiting report stops naming it
    /// here, and the machine drops the stray hold. Whether any was lost, and
    /// the entries adopted.
    fn reconcile_holds(
        &mut self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        figures_seq: u64,
        room: &AnnouncedRoom,
    ) -> (bool, Vec<EntryId>) {
        let carried: HashSet<&str> = room
            .holds
            .iter()
            .map(|hold| hold.entry_id.as_str())
            .collect();
        let mut lost_any = false;
        let mut adopted = Vec::new();
        for entry_id in self.eligible.get(executor_id).into_iter().flatten() {
            let Some(entry) = self.entries.get_mut(entry_id) else {
                continue;
            };
            if entry.standing != Standing::Waiting {
                continue;
            }
            let carries = carried.contains(entry_id.as_str());
            let pinned = entry.waiting.pinned_interactive_compile.as_deref() == Some(executor_id)
                && room.slots.slots == 1
                && entry
                    .waiting
                    .candidates
                    .get(executor_id)
                    .is_some_and(|candidate| !candidate.away && candidate.need.compile);
            match entry.reserved_on.as_mut() {
                Some(reservation) if reservation.executor_id == executor_id => {
                    let lost = reservation.generation != generation
                        || (!carries
                            && (reservation.confirmed
                                || reservation
                                    .settles_after
                                    .is_some_and(|refused| seq > refused)));
                    if lost {
                        entry.reserved_on = None;
                        entry.hold_lost.insert(executor_id.to_string(), figures_seq);
                        lost_any = true;
                    } else if carries {
                        reservation.confirmed = true;
                        entry.hold_lost.remove(executor_id);
                    }
                }
                None if carries && (pinned || self.entitled.contains(entry_id)) => {
                    entry.reserved_on = Some(Reservation {
                        executor_id: executor_id.to_string(),
                        generation,
                        settles_after: Some(seq),
                        confirmed: true,
                    });
                    entry.hold_lost.remove(executor_id);
                    adopted.push(entry_id.clone());
                }
                _ => {}
            }
        }
        (lost_any, adopted)
    }

    /// `executor_id` announced new figures, so what its drained room could
    /// hold may have changed: every entitled entry that may run there and
    /// holds no room asks for it again, oldest first. Without this an entry
    /// whose entitlement arrived while every drained room was closed (a
    /// momentary brake suffices) would not ask again until some event touched
    /// it, while younger work took the room machines freed (tenet 1444). An
    /// entry holding room on a machine this one now keeps it off (the
    /// refusal that let it go there no longer stands) asks again too. One
    /// look per entitled entry, not per waiting entry.
    fn ask_for_headroom(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut asking: Vec<((u8, QueueRank), EntryId)> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                let asks = match entry
                    .reserved_on
                    .as_ref()
                    .map(|reservation| reservation.executor_id.as_str())
                {
                    None => true,
                    Some(reserved) => {
                        reserved != executor_id
                            && self.blocker(entry, reserved, now_unix_ms).is_some()
                    }
                };
                (entry.standing == Standing::Waiting
                    && asks
                    && self.reserve_from_on(entry, executor_id) <= now_unix_ms)
                    .then(|| {
                        (
                            self.rank_on(entry, executor_id, now_unix_ms),
                            entry_id.clone(),
                        )
                    })
            })
            .collect();
        asking.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        for (_, entry_id) in asking {
            effects.absorb(self.reserve(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    fn price_candidates(&self, candidates: &mut HashMap<MachineId, Candidate>) {
        for (id, candidate) in candidates {
            if let Some(announced) = self
                .machines
                .get(id)
                .and_then(|machine| machine.room.as_ref())
            {
                candidate.need = candidate.need.with_slots(announced.room.slots);
                candidate.hosted = candidate
                    .hosted
                    .take()
                    .map(|hosted| hosted.with_slots(announced.room.slots));
            }
        }
    }

    /// An entry joins. It is matched once against the rooms already
    /// announced; after that only events that bear on it match it again.
    pub fn enqueue(
        &mut self,
        mut waiting: Waiting,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.price_candidates(&mut waiting.candidates);
        let entry_id = waiting.entry_id.clone();
        let mut effects = self.withdraw(&entry_id, now_unix_ms, admit);
        for executor_id in waiting.candidates.keys() {
            self.eligible
                .entry(executor_id.clone())
                .or_default()
                .insert(entry_id.clone());
        }
        self.deadlines
            .insert((waiting.horizon_unix_ms, entry_id.clone()));
        // The machine reads an authorization from this instant, and a
        // main-cadence lane's seat promotes at it.
        if waiting.reserve_from_unix_ms > now_unix_ms {
            self.deadlines
                .insert((waiting.reserve_from_unix_ms, entry_id.clone()));
        }
        if waiting.entitled(now_unix_ms) {
            self.entitled.insert(entry_id.clone());
        }
        let prefer_until_unix_ms = now_unix_ms.saturating_add(FIRST_ROOM_PREFERENCE_MS);
        // Candidates can arrive after enqueue. Arm the bound now so the
        // deadline task cannot sleep past it while awaiting the horizon.
        self.deadlines
            .insert((prefer_until_unix_ms, entry_id.clone()));
        let machines: Vec<MachineId> = waiting.candidates.keys().cloned().collect();
        self.entries.insert(
            entry_id.clone(),
            Entry {
                waiting,
                prefer_until_unix_ms,
                standing: Standing::Waiting,
                declined_at: HashMap::new(),
                turned_away: HashMap::new(),
                reserved_on: None,
                hold_lost: HashMap::new(),
            },
        );
        effects.absorb(self.release_yielding_holds(&entry_id, now_unix_ms, admit));
        effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        effects.absorb(self.walk_held_for(&entry_id, machines, now_unix_ms, admit));
        effects
    }

    /// `entry_id`'s seat changed: another request coalesced onto its
    /// execution. It is matched again at its new seat, and holds it now
    /// outranks give way. A main-cadence ceiling it took on is also its
    /// entitlement and promotion deadline, so its reserve-from instant moves
    /// no later than that.
    pub fn set_seat(
        &mut self,
        entry_id: &str,
        seat: Seat,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        if entry.waiting.seat == seat {
            return Effects::default();
        }
        entry.waiting.seat = seat;
        if let Some(entitled_from) = seat.entitled_from() {
            let stands = entitled_from.max(now_unix_ms);
            if stands < entry.waiting.reserve_from_unix_ms {
                self.deadlines
                    .remove(&(entry.waiting.reserve_from_unix_ms, entry_id.to_string()));
                entry.waiting.reserve_from_unix_ms = stands;
                if stands > now_unix_ms {
                    self.deadlines.insert((stands, entry_id.to_string()));
                } else {
                    self.entitled.insert(entry_id.to_string());
                }
            }
        }
        let mut effects = self.release_yielding_holds(entry_id, now_unix_ms, admit);
        effects.absorb(self.place(entry_id, now_unix_ms, admit));
        effects
    }

    fn pinned_compile_on(&self, entry: &Entry, executor_id: &str) -> bool {
        entry.waiting.pinned_interactive_compile.as_deref() == Some(executor_id)
            && entry
                .waiting
                .candidates
                .get(executor_id)
                .is_some_and(|c| !c.away && c.need.compile)
            && self
                .room(executor_id)
                .is_some_and(|(_, room, _)| room.slots.slots == 1)
    }

    fn reserve_from_on(&self, entry: &Entry, executor_id: &str) -> u64 {
        if self.pinned_compile_on(entry, executor_id) {
            entry.waiting.queued_at_unix_ms
        } else {
            entry.waiting.reserve_from_unix_ms
        }
    }

    fn rank_on(&self, entry: &Entry, executor_id: &str, now: u64) -> (u8, QueueRank) {
        let (tier, queue) = entry.waiting.rank(now);
        let tier = if tier < 4 && self.pinned_compile_on(entry, executor_id) {
            7
        } else {
            tier * 2
        };
        (tier, queue)
    }

    fn pinned_contest(&self, executor_id: &str) -> bool {
        self.room(executor_id)
            .is_some_and(|(_, room, _)| room.slots.slots == 1)
            && self
                .eligible
                .get(executor_id)
                .into_iter()
                .flatten()
                .any(|id| {
                    self.entries
                        .get(id)
                        .is_some_and(|entry| self.pinned_compile_on(entry, executor_id))
                })
    }

    fn compile_contest(&self, executor_id: &str) -> bool {
        self.pinned_contest(executor_id)
            || self
                .eligible
                .get(executor_id)
                .into_iter()
                .flatten()
                .any(|id| {
                    let entry = &self.entries[id];
                    matches!(entry.waiting.seat, Seat::MergeQueue { .. })
                        && entry
                            .waiting
                            .candidates
                            .get(executor_id)
                            .is_some_and(|candidate| {
                                !candidate.away
                                    && candidate.need.compile
                                    && candidate.need.exclusive
                            })
                })
    }

    fn yields_to(&self, entry: &Entry, other: &Entry, executor_id: &str, now: u64) -> bool {
        let seat = entry.waiting.seat;
        let other_seat = other.waiting.seat;
        let Some(candidate) = other
            .waiting
            .candidates
            .get(executor_id)
            .filter(|c| !c.away)
        else {
            return false;
        };
        let Some(own) = entry
            .waiting
            .candidates
            .get(executor_id)
            .filter(|c| !c.away)
        else {
            return false;
        };
        if own.need.compile
            && candidate.need.compile
            && self.rank_on(entry, executor_id, now).0 < self.rank_on(other, executor_id, now).0
            && (self.pinned_compile_on(other, executor_id)
                || (matches!(other_seat, Seat::MergeQueue { .. })
                    && (candidate.need.exclusive || self.pinned_contest(executor_id))))
        {
            let Some((machine, announced)) = self
                .machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref().map(|room| (machine, room)))
            else {
                return false;
            };
            return (other.standing == Standing::Waiting || other.reserved_here(executor_id))
                && !Self::release_only(other, executor_id)
                && !other.refused_under(executor_id, announced.figures_seq)
                && !other.turned_away_under(executor_id, announced.figures_seq)
                && fits(&announced.room.drained(), &candidate.need).is_ok()
                && hosts(&announced.capacity, candidate).is_ok()
                && self.blocker(other, executor_id, now).is_none()
                && self.shared_memory.can_offer(
                    &other.waiting.entry_id,
                    executor_id,
                    machine.generation,
                    candidate.need.budget_memory_bytes,
                    candidate.need.memory_bytes,
                    false,
                    now,
                );
        }
        seat.yields(now) && other_seat.tier(now) > seat.tier(now)
    }

    fn precedence_waits(
        &self,
        entry: &Entry,
        executor_id: &str,
        now: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> bool {
        if !entry
            .waiting
            .candidates
            .get(executor_id)
            .is_some_and(|c| !c.away && c.need.compile)
            || !self.compile_contest(executor_id)
        {
            return false;
        }
        let Some(announced) = self.machines.get(executor_id).and_then(|m| m.room.as_ref()) else {
            return false;
        };
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .any(|id| {
                let Some(other) = self.entries.get(id) else {
                    return false;
                };
                let Some(candidate) = other
                    .waiting
                    .candidates
                    .get(executor_id)
                    .filter(|c| !c.away)
                else {
                    return false;
                };
                if !self.yields_to(entry, other, executor_id, now) {
                    return false;
                }
                let need = &candidate.need;
                let releasing_hold = matches!(other.waiting.seat, Seat::MergeQueue { .. })
                    && announced.left.holds.iter().any(|hold| {
                        hold.protected
                            && self.entries.get(&hold.entry_id).is_some_and(|holder| {
                                holder
                                    .waiting
                                    .candidates
                                    .get(executor_id)
                                    .is_some_and(|held| {
                                        self.yields_to(holder, other, executor_id, now)
                                            && fits_offer(
                                                &announced.left,
                                                need,
                                                Precedence::Passes(&held.need),
                                            )
                                            .is_ok()
                                    })
                            })
                    });
                (releasing_hold
                    || (other.standing == Standing::Waiting
                        && self.fits_left(other, executor_id, &announced.left, need, now)))
                    && admit(id, executor_id)
            })
    }

    fn hold_yields_on(&self, entry: &Entry, executor_id: &str, now_unix_ms: u64) -> bool {
        if !entry.waiting.seat.yields(now_unix_ms) && !self.compile_contest(executor_id) {
            return false;
        }
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|other_id| **other_id != entry.waiting.entry_id)
            .filter_map(|other_id| self.entries.get(other_id))
            .any(|other| self.yields_to(entry, other, executor_id, now_unix_ms))
    }

    fn reconsider_compile_holds(
        &mut self,
        executor_id: &str,
        now: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        if !self.compile_contest(executor_id) {
            return Effects::default();
        }
        let contenders: Vec<_> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|id| {
                self.entries.get(*id).is_some_and(|entry| {
                    matches!(entry.waiting.seat, Seat::MergeQueue { .. })
                        && entry
                            .waiting
                            .candidates
                            .get(executor_id)
                            .is_some_and(|c| !c.away)
                })
            })
            .cloned()
            .collect();
        let mut effects = Effects::default();
        for id in contenders {
            effects.absorb(self.release_yielding_holds(&id, now, admit));
        }
        effects
    }

    /// Release the holds of waiting work that yields to `entry_id` on the
    /// machines it may run on, and place each released entry again: it keeps
    /// backfilling room that fits it, and holds room only where nothing above
    /// it waits ([`Self::hold_yields_on`]). Called when `entry_id` joins, its
    /// machines change, or its seat rises.
    fn release_yielding_holds(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.entries.get(entry_id) else {
            return Effects::default();
        };
        let mut yielded: Vec<(EntryId, MachineId)> = Vec::new();
        for (executor_id, candidate) in &entry.waiting.candidates {
            if candidate.away {
                continue;
            }
            for other_id in self.eligible.get(executor_id).into_iter().flatten() {
                let Some(other) = self.entries.get(other_id) else {
                    continue;
                };
                if other_id != entry_id
                    && other.standing == Standing::Waiting
                    && other.reserved_here(executor_id)
                    && (other.waiting.seat.yields(now_unix_ms)
                        || matches!(entry.waiting.seat, Seat::MergeQueue { .. }))
                    && self.yields_to(other, entry, executor_id, now_unix_ms)
                    && (!self.compile_contest(executor_id) || admit(entry_id, executor_id))
                {
                    yielded.push((other_id.clone(), executor_id.clone()));
                }
            }
        }
        let mut effects = Effects::default();
        for (other_id, executor_id) in &yielded {
            if let Some(other) = self.entries.get_mut(other_id) {
                other.reserved_on = None;
            }
            let generation = self.machines.get(executor_id).map_or(0, |m| m.generation);
            effects
                .released
                .push((other_id.clone(), executor_id.clone(), generation));
        }
        for (other_id, _) in yielded {
            effects.absorb(self.place(&other_id, now_unix_ms, admit));
        }
        effects
    }

    #[cfg(test)]
    pub(crate) fn compile_pin(&self, entry_id: &str) -> Option<&str> {
        self.entries
            .get(entry_id)?
            .waiting
            .pinned_interactive_compile
            .as_deref()
    }

    pub(crate) fn update_compile_pin(&mut self, entry_id: &str, pin: Option<MachineId>) -> bool {
        self.entries.get_mut(entry_id).is_some_and(|entry| {
            if entry.waiting.pinned_interactive_compile == pin {
                false
            } else {
                entry.waiting.pinned_interactive_compile = pin;
                true
            }
        })
    }

    /// What `entry_id` may run on, or needs there, changed: a figure was
    /// learned, or a machine's facts moved its eligibility. Only this entry is
    /// matched.
    pub fn set_candidates(
        &mut self,
        entry_id: &str,
        mut candidates: HashMap<MachineId, Candidate>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.price_candidates(&mut candidates);
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        let mut before: Vec<MachineId> = entry.waiting.candidates.keys().cloned().collect();
        entry.waiting.candidates = candidates;
        if entry.prefer_until_unix_ms > now_unix_ms
            && entry
                .waiting
                .candidates
                .values()
                .any(|c| c.preference != Preference::default() || c.key != HardKey::default())
        {
            self.deadlines
                .insert((entry.prefer_until_unix_ms, entry_id.to_string()));
        }
        // Nothing asks `admit` again on a machine the entry may not run on.
        let now_on = &entry.waiting.candidates;
        entry
            .turned_away
            .retain(|machine, _| now_on.contains_key(machine));
        entry
            .hold_lost
            .retain(|machine, _| now_on.contains_key(machine));
        let mut effects = Effects::default();
        let authorized_here = entry.reserved_on.as_ref().is_some_and(|reservation| {
            let id = &reservation.executor_id;
            now_on.get(id).is_some_and(|candidate| {
                !candidate.away
                    && (entry.waiting.entitled(now_unix_ms)
                        || (entry.waiting.pinned_interactive_compile.as_ref() == Some(id)
                            && candidate.need.compile
                            && self
                                .machines
                                .get(id)
                                .and_then(|m| m.room.as_ref())
                                .is_some_and(|room| room.room.slots.slots == 1)))
            })
        });
        if let Some(reserved) = entry.reserved_on.take_if(|_| !authorized_here) {
            let generation = self
                .machines
                .get(&reserved.executor_id)
                .map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved.executor_id, generation));
        }
        for executor_id in &before {
            if let Some(set) = self.eligible.get_mut(executor_id) {
                set.remove(entry_id);
            }
        }
        let now_eligible: Vec<MachineId> = self.entries[entry_id]
            .waiting
            .candidates
            .keys()
            .cloned()
            .collect();
        for executor_id in &now_eligible {
            self.eligible
                .entry(executor_id.clone())
                .or_default()
                .insert(entry_id.to_string());
        }
        // Holds of work that yields to it give way on the machines it may now
        // run on, and work it kept from holding room on the machines it left
        // may hold room there now.
        effects.absorb(self.release_yielding_holds(entry_id, now_unix_ms, admit));
        effects.absorb(self.place(entry_id, now_unix_ms, admit));
        before.extend(now_eligible);
        before.sort();
        before.dedup();
        let pin = self
            .entries
            .get(entry_id)
            .and_then(|entry| entry.waiting.pinned_interactive_compile.clone());
        effects.absorb(self.place_ungated(&before, pin.as_deref(), now_unix_ms, admit));
        effects.absorb(self.walk_held_for(entry_id, before, now_unix_ms, admit));
        effects
    }

    /// `executor_id` refused `entry_id` under room `seq`, or the runner gave
    /// up on an offer it sent there (its link closed, or it never answered).
    /// The entry is not offered there again until new figures are announced,
    /// and it is matched now against the other machines' rooms. What the
    /// offer took from those figures is given back on the machine's first
    /// refusal since its last claim under them, and the machine is walked
    /// for it; after that it is kept until new figures
    /// ([`Announced::refused`]), and no other entry is evaluated.
    ///
    /// A refusal from a machine the entry is no longer offered to (a second
    /// report of an offer that already ended: the machine's own Decline,
    /// then the offer's timeout) is recorded, and no refusal is counted
    /// against a room twice. While the entry is offered elsewhere nothing
    /// else changes: that offer and its share stand. While it waits, it is
    /// matched again as it stands, which assigns it only if `admit`'s answer
    /// moved since it was last matched.
    pub fn decline(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        seq: u64,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let attached = self.machines.get(executor_id).map(|m| m.generation);
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        // Only the process the offer went to can have refused it: an offer
        // out on a link a new process has since replaced says nothing about
        // the new one.
        let given_by_attached = match &entry.standing {
            Standing::Assigned {
                executor_id: on,
                generation,
                ..
            } if on == executor_id => attached == Some(*generation),
            _ => attached.is_some(),
        };
        if given_by_attached {
            let held = entry
                .declined_at
                .entry(executor_id.to_string())
                .or_insert(0);
            *held = (*held).max(seq);
        }
        // A refused reserve offer may still have installed the hold: the
        // first room computed after this refusal says which.
        if let Some(reservation) = entry.reserved_on.as_mut().filter(|reservation| {
            reservation.executor_id == executor_id && reservation.settles_after.is_none()
        }) {
            reservation.settles_after = Some(seq);
        }
        if matches!(&entry.standing, Standing::Assigned { executor_id: on, .. } if on != executor_id)
        {
            return Effects::default();
        }
        let standing = std::mem::replace(&mut entry.standing, Standing::Waiting);
        if !matches!(&standing, Standing::Assigned { executor_id: on, .. } if on == executor_id) {
            return self.offer_ended(entry_id, standing, now_unix_ms, admit);
        }
        let returned = self.refuse_share(entry_id, standing);
        let mut effects = self.place(entry_id, now_unix_ms, admit);
        if let Some(executor_id) = returned {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
        }
        effects
    }

    /// Settle what a refused offer took from the room it was assigned under,
    /// while those figures stand on the link the offer went to: given back
    /// on the machine's first such refusal since its last claim under them,
    /// kept among [`Announced::refused`] after that. The machine whose room
    /// got its share back.
    fn refuse_share(&mut self, entry_id: &str, standing: Standing) -> Option<MachineId> {
        let Standing::Assigned {
            executor_id,
            generation,
        } = standing
        else {
            return None;
        };
        let announced = self
            .machines
            .get_mut(&executor_id)
            .filter(|machine| machine.generation == generation)?
            .room
            .as_mut()?;
        let removed = announced.pending_cells.remove(entry_id).is_some();
        let Some(share) = announced.offered.remove(entry_id) else {
            return removed.then(|| {
                announced.recharge();
                executor_id
            });
        };
        announced.refusals = announced.refusals.saturating_add(1);
        if announced.refusals > 1 {
            announced.refused.push(share);
            announced.recharge();
            return None;
        }
        announced.recharge();
        Some(executor_id)
    }

    /// Keep what a claimed offer took from the room it was assigned under
    /// until new figures count it. The claim is the machine running work
    /// under these figures, so the refusals before it no longer run on.
    fn keep_claimed(&mut self, entry_id: &str, standing: Standing) {
        if let Standing::Assigned {
            executor_id,
            generation,
        } = &standing
        {
            self.shared_memory
                .mark_granted(entry_id, executor_id, *generation);
        }
        let Standing::Assigned {
            executor_id,
            generation,
        } = standing
        else {
            return;
        };
        if let Some(announced) = self
            .machines
            .get_mut(&executor_id)
            .filter(|machine| machine.generation == generation)
            .and_then(|machine| machine.room.as_mut())
        {
            announced.refusals = 0;
            if let Some(debit) = announced.pending_cells.remove(entry_id) {
                if !announced.accounts_for_claim(entry_id) {
                    announced.claimed_cells.push(debit);
                }
            }
            if let Some(share) = announced.offered.remove(entry_id) {
                announced.claimed.push(share);
            }
        }
    }

    /// An offer came back without a refusal (the machine never heard of it):
    /// the entry waits again and is matched as it stands, and what the offer
    /// took is given back as for [`Self::decline`]. A reserve offer the
    /// machine never heard installed no hold, so the entry holds no room.
    pub fn requeue(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        let standing = std::mem::replace(&mut entry.standing, Standing::Waiting);
        if let Standing::Assigned { executor_id, .. } = &standing {
            entry.reserved_on.take_if(|reservation| {
                reservation.executor_id == *executor_id && reservation.settles_after.is_none()
            });
        }
        self.offer_ended(entry_id, standing, now_unix_ms, admit)
    }

    /// `entry_id`, waiting again, is matched; and the machine its offer went
    /// to, when that offer's share of the room comes back, is walked.
    fn offer_ended(
        &mut self,
        entry_id: &str,
        standing: Standing,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let returned = self.give_back(entry_id, standing);
        let mut effects = self.place(entry_id, now_unix_ms, admit);
        if let Some(executor_id) = returned {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
        }
        effects
    }

    /// Give back what an offer that ended without a claim took from the
    /// room it was assigned under, while those figures still stand (new
    /// figures replace the shares whole). The machine whose room it was.
    fn give_back(&mut self, entry_id: &str, standing: Standing) -> Option<MachineId> {
        let Standing::Assigned {
            executor_id,
            generation,
        } = standing
        else {
            return None;
        };
        let announced = self
            .machines
            .get_mut(&executor_id)
            .filter(|machine| machine.generation == generation)?
            .room
            .as_mut()?;
        let removed = announced.pending_cells.remove(entry_id).is_some();
        if announced.offered.remove(entry_id).is_none() && !removed {
            return None;
        }
        announced.recharge();
        Some(executor_id)
    }

    /// A machine claimed the entry: it leaves the dispatcher, and any room
    /// held for it on another machine is released. What its offer took stays
    /// taken until the machine announces figures that count it, and the
    /// machine's count of refusals under its figures starts again. Work that
    /// yielded to it may hold room on its machines now.
    pub fn claimed(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let Some(entry) = self.remove(entry_id) else {
            return effects;
        };
        let machines: Vec<_> = entry.waiting.candidates.keys().cloned().collect();
        effects.absorb(self.place_ungated(
            &machines,
            entry.waiting.pinned_interactive_compile.as_deref(),
            now_unix_ms,
            admit,
        ));
        if let Some(reserved) = entry
            .reserved_on
            .map(|reservation| reservation.executor_id)
            .filter(|reserved| reserved != executor_id)
        {
            let generation = self.machines.get(&reserved).map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved, generation));
        }
        if matches!(&entry.standing, Standing::Assigned { executor_id: on, .. } if on == executor_id)
        {
            self.keep_claimed(entry_id, entry.standing);
        }
        effects
    }

    /// The entry left without a claim: settled, retired, cancelled, expired.
    /// Room held for it is released, and what an offer of it took is given
    /// back as for [`Self::decline`].
    pub fn withdraw(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let Some(entry) = self.remove(entry_id) else {
            return effects;
        };
        if let Some(reserved) = entry.reserved_on.map(|reservation| reservation.executor_id) {
            let generation = self.machines.get(&reserved).map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved, generation));
        }
        let machines: Vec<MachineId> = entry.waiting.candidates.keys().cloned().collect();
        if let Some(executor_id) = self.give_back(entry_id, entry.standing) {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
        }
        effects.absorb(self.place_ungated(
            &machines,
            entry.waiting.pinned_interactive_compile.as_deref(),
            now_unix_ms,
            admit,
        ));
        effects
    }

    /// Place again the entitled waiting work that yields and holds no room
    /// on `machines`: an entry that may have kept it from holding room there
    /// ([`Self::hold_yields_on`]) left, or may no longer run there.
    fn place_ungated(
        &mut self,
        machines: &[MachineId],
        changed_pin: Option<&str>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let mut reconsidered = HashSet::new();
        for executor_id in machines {
            if (changed_pin == Some(executor_id.as_str()) || self.pinned_contest(executor_id))
                && reconsidered.insert(executor_id)
            {
                effects.absorb(self.walk(executor_id, now_unix_ms, admit));
                effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
            }
        }
        let mut yielding: Vec<EntryId> = machines
            .iter()
            .filter(|executor_id| !reconsidered.contains(executor_id))
            .filter_map(|executor_id| self.eligible.get(executor_id))
            .flatten()
            .filter(|entry_id| {
                self.entitled.contains(*entry_id)
                    && self.entries.get(*entry_id).is_some_and(|entry| {
                        entry.standing == Standing::Waiting
                            && entry.reserved_on.is_none()
                            && entry.waiting.seat.yields(now_unix_ms)
                    })
            })
            .cloned()
            .collect();
        yielding.sort();
        yielding.dedup();
        for entry_id in yielding {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    fn remove(&mut self, entry_id: &str) -> Option<Entry> {
        let entry = self.entries.remove(entry_id)?;
        self.entitled.remove(entry_id);
        for executor_id in entry.waiting.candidates.keys() {
            if let Some(set) = self.eligible.get_mut(executor_id) {
                set.remove(entry_id);
            }
        }
        self.deadlines
            .remove(&(entry.waiting.horizon_unix_ms, entry_id.to_string()));
        self.deadlines
            .remove(&(entry.waiting.reserve_from_unix_ms, entry_id.to_string()));
        self.deadlines
            .remove(&(entry.prefer_until_unix_ms, entry_id.to_string()));
        Some(entry)
    }

    /// Every deadline at or before `now`: a horizon expires its entry, a
    /// reserve-from instant makes it entitled to hold room, and an opening
    /// preference deadline places it without that preference.
    pub fn deadline_reached(
        &mut self,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        while let Some((at, entry_id)) = self.deadlines.first().cloned() {
            if at > now_unix_ms {
                break;
            }
            self.deadlines.remove(&(at, entry_id.clone()));
            let Some(entry) = self.entries.get(&entry_id) else {
                continue;
            };
            if now_unix_ms >= entry.waiting.horizon_unix_ms {
                effects.absorb(self.withdraw(&entry_id, now_unix_ms, admit));
                effects.expired.push(entry_id);
            } else {
                // Ending a preference can only unlock fitting room, or room
                // an entitled entry holding none could hold. Do not re-place
                // other entries whose refusals still stand or whose hosts are
                // still full; their next room change will place them.
                let preference_only =
                    at == entry.prefer_until_unix_ms && at != entry.waiting.reserve_from_unix_ms;
                let may_hold = entry.waiting.entitled(now_unix_ms) && entry.reserved_on.is_none();
                if preference_only
                    && (entry.standing != Standing::Waiting
                        || (!may_hold
                            && !entry.waiting.candidates.iter().any(|(id, candidate)| {
                                !candidate.away
                                    && self
                                        .machines
                                        .get(id)
                                        .and_then(|m| m.room.as_ref())
                                        .is_some_and(|a| {
                                            !entry.refused_under(id, a.figures_seq)
                                                && self.fits_left(
                                                    entry,
                                                    id,
                                                    &a.left,
                                                    &candidate.need,
                                                    now_unix_ms,
                                                )
                                        })
                            })))
                {
                    continue;
                }
                if entry.waiting.entitled(now_unix_ms) {
                    self.entitled.insert(entry_id.clone());
                }
                // A main-cadence lane's reserve-from instant is also where its
                // seat stops yielding: holds it now outranks give way.
                effects.absorb(self.release_yielding_holds(&entry_id, now_unix_ms, admit));
                effects.absorb(self.place(&entry_id, now_unix_ms, admit));
            }
        }
        effects
    }

    /// Match one machine's room against the entries that may run there,
    /// oldest and most urgent first, subtracting each assignment. An entry
    /// `admit` newly turns away here no longer waits for this machine, so it
    /// is placed again.
    fn walk(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.work.passes += 1;
        let Some(machine) = self.machines.get(executor_id) else {
            return Effects::default();
        };
        let Some(announced) = machine.room.as_ref() else {
            return Effects::default();
        };
        let mut fitting = Vec::new();
        // Entries only an idle-memory fallback here would take: a room that
        // just became idle places them, and placing them tries every
        // ordinary fit first.
        let mut fallback = Vec::new();
        for entry_id in self.eligible.get(executor_id).into_iter().flatten() {
            let Some(entry) = self.entries.get(entry_id) else {
                continue;
            };
            if entry.standing != Standing::Waiting
                || entry.refused_under(executor_id, announced.figures_seq)
            {
                continue;
            }
            let Some(candidate) = entry
                .waiting
                .candidates
                .get(executor_id)
                .filter(|candidate| !candidate.away)
            else {
                continue;
            };
            self.work.fit_evaluations += 1;
            if self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            ) && self.blocker(entry, executor_id, now_unix_ms).is_none()
            {
                fitting.push((
                    self.rank_on(entry, executor_id, now_unix_ms),
                    entry_id.clone(),
                ));
            } else if self
                .idle_fallback_need(entry, executor_id, now_unix_ms)
                .is_some()
            {
                fallback.push((entry.waiting.rank(now_unix_ms), entry_id.clone()));
            }
        }
        fitting.sort_by(|a, b| b.cmp(a));
        fallback.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        let mut turned = Vec::new();
        for (_, entry_id) in fitting {
            self.work.fit_evaluations += 1;
            let Some(entry) = self
                .entries
                .get(&entry_id)
                .filter(|entry| entry.standing == Standing::Waiting)
            else {
                continue;
            };
            let Some(candidate) = entry
                .waiting
                .candidates
                .get(executor_id)
                .filter(|candidate| !candidate.away)
            else {
                continue;
            };
            let Some((generation, announced)) = self
                .machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref().map(|room| (machine.generation, room)))
            else {
                continue;
            };
            if entry.refused_under(executor_id, announced.figures_seq) {
                continue;
            }
            let seq = announced.seq;
            let need = candidate.need.clone();
            let left = &announced.left;
            if !self.fits_left(entry, executor_id, left, &need, now_unix_ms)
                || self.precedence_waits(entry, executor_id, now_unix_ms, admit)
            {
                continue;
            }
            // Only entries touched by this machine's walk are considered.
            // Use the same fitting-room ranking as join, including after
            // opening grace ends; announcement order must not erase it.
            let here = candidate;
            // A warmth-pinned entry fitting another machine is placed whole:
            // its home comes first, and this room only ever releases it.
            if Self::release_only(entry, executor_id)
                || entry.waiting.candidates.iter().any(|(id, other)| {
                    !other.away
                        && (other.key.order() < here.key.order()
                            || (other.key.order() == here.key.order()
                                && other.preference.order() < here.preference.order()))
                        && self.machines.contains_key(id)
                })
            {
                effects.absorb(self.place(&entry_id, now_unix_ms, admit));
                continue;
            }
            if !admit(&entry_id, executor_id) {
                if self.turn_away(&entry_id, executor_id) {
                    turned.push(entry_id);
                }
                continue;
            }
            effects.absorb(self.assign(
                &entry_id,
                executor_id,
                generation,
                seq,
                &need,
                false,
                now_unix_ms,
            ));
        }
        for entry_id in turned {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        for (_, entry_id) in fallback {
            if self
                .entries
                .get(&entry_id)
                .is_some_and(|entry| entry.standing == Standing::Waiting)
            {
                effects.absorb(self.place(&entry_id, now_unix_ms, admit));
            }
        }
        effects
    }

    /// Walk each of `machines` whose protected hold is `entry_id`'s: whether
    /// other entries pass that hold, and what passing it gives back, turn on
    /// this entry's presence and its need there.
    fn walk_held_for(
        &mut self,
        entry_id: &str,
        machines: Vec<MachineId>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        for executor_id in machines {
            let held = self
                .machines
                .get(&executor_id)
                .and_then(|machine| machine.room.as_ref())
                .is_some_and(|announced| {
                    announced
                        .left
                        .holds
                        .iter()
                        .any(|hold| hold.protected && hold.entry_id == entry_id)
                });
            if held {
                effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
            }
        }
        effects
    }

    /// The protected hold on `executor_id`'s room left-over that `entry`
    /// passes, with the hold's need there: the entry's own hold, or one the
    /// machine's claim lets it pass ([`passes_protected_hold`]) over the
    /// facts the offer carries. The offer carries the entry's authorization
    /// only to the machine holding room for it ([`Assignment::authorized`]),
    /// and seniority is the queue's waiting-since, the instant the offer
    /// states. An entry does not pass a hold whose entry this dispatcher
    /// does not hold, since it knows no need to give back for it.
    fn passed_hold<'a>(
        &'a self,
        entry: &Entry,
        executor_id: &str,
        left: &'a AnnouncedRoom,
        need: &Need,
        now_unix_ms: u64,
    ) -> Option<(&'a HeadroomRoomHold, &'a Need)> {
        let hold = left.holds.iter().find(|hold| hold.protected)?;
        let holder = self.entries.get(&hold.entry_id)?;
        let hold_need = &holder.waiting.candidates.get(executor_id)?.need;
        let waiting = &entry.waiting;
        let passes = hold.entry_id == waiting.entry_id || {
            let entitled = entry.reserved_here(executor_id)
                && waiting.horizon_unix_ms > now_unix_ms
                && self.reserve_from_on(entry, executor_id) <= now_unix_ms;
            passes_protected_hold(
                need.interactive,
                entitled && !need.interactive && fits(&left.drained(), need).is_ok(),
                (waiting.queued_at_unix_ms, &waiting.entry_id),
                (holder.waiting.queued_at_unix_ms, &hold.entry_id),
            )
        };
        passes.then_some((hold, hold_need))
    }

    /// Whether `need` fits `left`, `executor_id`'s room less what was
    /// assigned under it, the way the machine will judge `entry`'s offer.
    fn fits_left(
        &self,
        entry: &Entry,
        executor_id: &str,
        left: &AnnouncedRoom,
        need: &Need,
        now_unix_ms: u64,
    ) -> bool {
        self.fit_left(entry, executor_id, left, need, now_unix_ms)
            .is_ok()
    }

    /// Why `executor_id` may never take `entry` while its standing residents
    /// remain: its announced capacity cannot fit the work the entry's home
    /// would host there. `None` when it can, when the entry hosts nothing, or
    /// when the machine has announced no room.
    fn never_hosts(&self, entry: &Entry, executor_id: &str) -> Option<RoomShort> {
        let candidate = entry.waiting.candidates.get(executor_id)?;
        candidate.hosted.as_ref()?;
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        hosts(&announced.capacity, candidate).err()
    }

    // The shortfall carries the condition it is told from, as `fits` does.
    // A machine that never hosts the entry is short of its capacity first.
    #[allow(clippy::result_large_err)]
    fn fit_left(
        &self,
        entry: &Entry,
        executor_id: &str,
        left: &AnnouncedRoom,
        need: &Need,
        now_unix_ms: u64,
    ) -> Result<(), RoomShort> {
        if let Some(short) = self.never_hosts(entry, executor_id) {
            return Err(short);
        }
        let precedence = match self.passed_hold(entry, executor_id, left, need, now_unix_ms) {
            Some((_, hold_need)) => Precedence::Passes(hold_need),
            None => Precedence::Behind,
        };
        fits_offer(left, need, precedence)?;
        if self.shared_memory.can_offer(
            &entry.waiting.entry_id,
            executor_id,
            self.machines.get(executor_id).map_or(0, |m| m.generation),
            need.budget_memory_bytes,
            need.memory_bytes,
            need.interactive && !need.compile,
            now_unix_ms,
        ) {
            return Ok(());
        }
        Err(RoomShort::Closed(
            cairn_common::executor_protocol::RoomClosure {
                scope: cairn_common::executor_protocol::RoomScope::Everything,
                reason: cairn_common::executor_protocol::DeclineReason::Capacity,
                detail: Some(self.shared_memory.hold_detail(executor_id, now_unix_ms)),
                disk: None,
                conditions: Vec::new(),
            },
        ))
    }

    /// Match one waiting entry against every room it may use, and when none
    /// fits and it is entitled, hold room for it on one machine. Rooms are
    /// tried in hard-key order, but a blocked candidate does not end the
    /// search: a silent better machine can block a clamped candidate without
    /// blocking a later, unclamped candidate with less single-process capacity.
    fn place(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.work.passes += 1;
        let Some(entry) = self.entries.get(entry_id) else {
            return Effects::default();
        };
        if entry.standing != Standing::Waiting {
            return Effects::default();
        }
        type Fitting = (
            (bool, Reverse<Option<Option<u64>>>, bool),
            (bool, bool, bool, bool),
            u64,
            MachineId,
            u64,
            u64,
            Need,
        );
        let mut fitting: Vec<Fitting> = Vec::new();
        for (executor_id, candidate) in &entry.waiting.candidates {
            if candidate.away
                || !self.shared_memory.can_offer(
                    entry_id,
                    executor_id,
                    self.machines.get(executor_id).map_or(0, |m| m.generation),
                    candidate.need.budget_memory_bytes,
                    candidate.need.memory_bytes,
                    candidate.need.interactive && !candidate.need.compile,
                    now_unix_ms,
                )
            {
                continue;
            }
            let Some(machine) = self.machines.get(executor_id) else {
                continue;
            };
            let Some(announced) = machine.room.as_ref() else {
                continue;
            };
            if entry.refused_under(executor_id, announced.figures_seq) {
                continue;
            }
            self.work.fit_evaluations += 1;
            if self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            ) {
                fitting.push((
                    candidate.key.order(),
                    (
                        candidate.preference.restart_demoted,
                        !candidate.preference.role_affinity,
                        !candidate.preference.scratch_holder,
                        !candidate.warm,
                    ),
                    left_after(&announced.left, &candidate.need),
                    executor_id.clone(),
                    machine.generation,
                    announced.seq,
                    candidate.need.clone(),
                ));
            }
        }
        // Safety, restart exposure, role affinity, warmth, room left, name.
        // Restart exposure must beat even a warm colocated machine.
        fitting.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then(a.1.cmp(&b.1))
                .then(b.2.cmp(&a.2))
                .then(a.3.cmp(&b.3))
        });
        // A warmth-pinned entry tries its home right after the machines safer
        // for it than the home (undeferred, then unclamped) and before every
        // other. A home that has not announced room cannot take it on this
        // pass either, so it gets no opening grace: warmth never makes
        // fitting room wait.
        if let Some(home) = entry.waiting.warm_home.clone() {
            let safety = |fit: &Fitting| (fit.0 .0, fit.0 .2);
            if let Some(at) = fitting.iter().position(|fit| fit.3 == home) {
                let home_fit = fitting.remove(at);
                let at_home = safety(&home_fit);
                let (mut ordered, rest): (Vec<Fitting>, Vec<Fitting>) =
                    fitting.into_iter().partition(|fit| safety(fit) < at_home);
                ordered.push(home_fit);
                ordered.extend(rest);
                fitting = ordered;
            }
        }
        for (_, _, _, executor_id, generation, seq, need) in fitting {
            if self
                .blocker(&self.entries[entry_id], &executor_id, now_unix_ms)
                .is_some()
                || self.precedence_waits(&self.entries[entry_id], &executor_id, now_unix_ms, admit)
            {
                continue;
            }
            if admit(entry_id, &executor_id) {
                if Self::release_only(&self.entries[entry_id], &executor_id) {
                    return self.release_warmth(entry_id, &executor_id, now_unix_ms, admit);
                }
                return self.assign(
                    entry_id,
                    &executor_id,
                    generation,
                    seq,
                    &need,
                    false,
                    now_unix_ms,
                );
            }
            self.turn_away(entry_id, &executor_id);
        }
        if let Some(effects) = self.place_idle_fallback(entry_id, now_unix_ms, admit) {
            return effects;
        }
        self.reserve(entry_id, now_unix_ms, admit)
    }

    /// Offer an entry that fits no room ordinarily to an idle machine that
    /// may take it alone past its memory ([`IdleFallback::Eligible`]), in the
    /// order fitting rooms are tried. Only after every ordinary fit, and
    /// before a hold: a fallback is placed now, never held for. `None` when
    /// no fallback candidate is offered the entry.
    fn place_idle_fallback(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Option<Effects> {
        let entry = self.entries.get(entry_id)?;
        if entry.standing != Standing::Waiting {
            return None;
        }
        type Fallback = (
            (bool, Reverse<Option<Option<u64>>>, bool),
            (bool, bool, bool, bool),
            MachineId,
            u64,
            u64,
            Need,
        );
        let mut fallback: Vec<Fallback> = entry
            .waiting
            .candidates
            .iter()
            .filter(|(executor_id, _)| !Self::release_only(entry, executor_id))
            .filter_map(|(executor_id, candidate)| {
                let need = self.idle_fallback_need(entry, executor_id, now_unix_ms)?;
                let machine = self.machines.get(executor_id)?;
                Some((
                    candidate.key.order(),
                    (
                        candidate.preference.restart_demoted,
                        !candidate.preference.role_affinity,
                        !candidate.preference.scratch_holder,
                        !candidate.warm,
                    ),
                    executor_id.clone(),
                    machine.generation,
                    machine.room.as_ref()?.seq,
                    need,
                ))
            })
            .collect();
        self.work.fit_evaluations += fallback.len() as u64;
        fallback.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
        for (_, _, executor_id, generation, seq, need) in fallback {
            if self
                .blocker(&self.entries[entry_id], &executor_id, now_unix_ms)
                .is_some()
                || self.precedence_waits(&self.entries[entry_id], &executor_id, now_unix_ms, admit)
            {
                continue;
            }
            if admit(entry_id, &executor_id) {
                return Some(self.assign(
                    entry_id,
                    &executor_id,
                    generation,
                    seq,
                    &need,
                    false,
                    now_unix_ms,
                ));
            }
            self.turn_away(entry_id, &executor_id);
        }
        None
    }

    /// Hold room for an entitled entry that fits no room. The machine that
    /// already holds it keeps it while it stays eligible and nothing keeps
    /// the entry off it; otherwise the choice is by fact: the hard key, then
    /// a machine holding no other entry's room, then the least committed
    /// against its drained room, then the name. A machine kept off the entry
    /// is never asked, so while the better machine cannot hold room (away,
    /// silent, or braked) the entry holds none. Nor is a machine whose room
    /// showed the entry's hold lost under the figures it still announces
    /// ([`Entry::hold_lost`]): it is asked once those figures change, which a
    /// brake lifting does, not on every frame.
    fn reserve(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let entry = &self.entries[entry_id];
        if let Some(reserved) = entry
            .reserved_on
            .as_ref()
            .map(|reservation| reservation.executor_id.clone())
            .filter(|reserved| entry.waiting.candidates.contains_key(reserved))
        {
            // The machine keeping the entry off its hold is asked first: one
            // `admit` newly turns away stands as a silent one, and may keep
            // nothing off, so the hold is not given up for a machine that
            // will not take the entry. It may have been all that kept the
            // entry off a room that fits it now, too: placed, not held for.
            let mut turned = false;
            while let Some(by) = self
                .blocker(&self.entries[entry_id], &reserved, now_unix_ms)
                .map(str::to_string)
            {
                if admit(entry_id, &by) || !self.turn_away(entry_id, &by) {
                    break;
                }
                turned = true;
            }
            if turned {
                return self.place(entry_id, now_unix_ms, admit);
            }
            let entry = &self.entries[entry_id];
            let still_fits = self
                .machines
                .get(&reserved)
                .zip(entry.waiting.candidates.get(&reserved))
                .is_some_and(|(machine, candidate)| {
                    !candidate.away
                        && machine.room.as_ref().is_none_or(|announced| {
                            fits(&announced.capacity, &candidate.need).is_ok()
                                && hosts(&announced.capacity, candidate).is_ok()
                        })
                });
            if still_fits
                && self.reserve_from_on(entry, &reserved) <= now_unix_ms
                && self.blocker(entry, &reserved, now_unix_ms).is_none()
                && !self.hold_yields_on(entry, &reserved, now_unix_ms)
            {
                return effects;
            }
            let generation = self.machines.get(&reserved).map_or(0, |m| m.generation);
            if let Some(entry) = self.entries.get_mut(entry_id) {
                entry.reserved_on = None;
            }
            effects
                .released
                .push((entry_id.to_string(), reserved, generation));
        }
        let entry = &self.entries[entry_id];
        let holding: HashMap<&str, usize> = self
            .entries
            .values()
            .filter_map(|other| {
                other
                    .reserved_on
                    .as_ref()
                    .map(|reservation| reservation.executor_id.as_str())
            })
            .fold(HashMap::new(), |mut counts, machine| {
                *counts.entry(machine).or_default() += 1;
                counts
            });
        let mut choices: Vec<HoldChoice> = Vec::new();
        for (executor_id, candidate) in &entry.waiting.candidates {
            if candidate.away
                || Self::release_only(entry, executor_id)
                || !self.shared_memory.can_offer(
                    entry_id,
                    executor_id,
                    self.machines.get(executor_id).map_or(0, |m| m.generation),
                    candidate.need.budget_memory_bytes,
                    candidate.need.memory_bytes,
                    candidate.need.interactive && !candidate.need.compile,
                    now_unix_ms,
                )
            {
                continue;
            }
            let Some(machine) = self.machines.get(executor_id) else {
                continue;
            };
            let Some(announced) = machine.room.as_ref() else {
                continue;
            };
            if entry.refused_under(executor_id, announced.figures_seq)
                || entry.hold_lost_under(executor_id, announced.figures_seq)
                || self.reserve_from_on(entry, executor_id) > now_unix_ms
                || self.hold_yields_on(entry, executor_id, now_unix_ms)
            {
                continue;
            }
            self.work.fit_evaluations += 1;
            if (self.pinned_compile_on(entry, executor_id)
                && self.fits_left(
                    entry,
                    executor_id,
                    &announced.left,
                    &candidate.need,
                    now_unix_ms,
                ))
                || fits(&announced.left.drained(), &candidate.need).is_err()
                || hosts(&announced.capacity, candidate).is_err()
            {
                continue;
            }
            let ours = holding.get(executor_id.as_str()).copied().unwrap_or(0);
            let free_of_holds = announced.room.holds.is_empty() && ours == 0;
            let owed_memory = announced
                .room
                .memory
                .map_or(0, |memory| memory.owed_bytes)
                .saturating_add(announced.room.memory_budget.map_or(0, |b| b.committed));
            choices.push(HoldChoice {
                key: candidate.key,
                holds_other_room: !free_of_holds,
                holding_here: ours,
                committed_cores: announced.room.cores.committed,
                owed_memory,
                executor_id: executor_id.clone(),
                generation: machine.generation,
                seq: announced.seq,
                need: candidate.need.clone(),
            });
        }
        choices.sort_by(|a, b| a.order().cmp(&b.order()));
        for choice in choices {
            if self
                .blocker(&self.entries[entry_id], &choice.executor_id, now_unix_ms)
                .is_some()
            {
                continue;
            }
            if admit(entry_id, &choice.executor_id) {
                effects.absorb(self.assign(
                    entry_id,
                    &choice.executor_id,
                    choice.generation,
                    choice.seq,
                    &choice.need,
                    true,
                    now_unix_ms,
                ));
                return effects;
            }
            // A machine newly turned away may have been all that kept the
            // entry off a room that fits it now: placed, not held for.
            if self.turn_away(entry_id, &choice.executor_id) {
                effects.absorb(self.place(entry_id, now_unix_ms, admit));
                return effects;
            }
        }
        effects
    }

    /// Hand `entry_id` to `executor_id`. A fitting assignment takes its need
    /// from the room, and when the entry passes its own protected hold there,
    /// that hold too, which its claim consumes.
    #[allow(clippy::too_many_arguments)]
    fn assign(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
        seq: u64,
        need: &Need,
        reserve: bool,
        now_unix_ms: u64,
    ) -> Effects {
        let mut effects = Effects::default();
        let Ok(shared_charge_id) = self.shared_memory.charge_offer(
            entry_id,
            executor_id,
            generation,
            need.budget_memory_bytes,
            need.memory_bytes,
            need.interactive && !need.compile,
            reserve,
            now_unix_ms,
        ) else {
            return effects;
        };
        let share = if reserve {
            None
        } else {
            let entry = &self.entries[entry_id];
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref())
                .map(|announced| Taken {
                    need: need.clone(),
                    hold: self
                        .passed_hold(entry, executor_id, &announced.left, need, now_unix_ms)
                        .filter(|(hold, _)| hold.entry_id == entry_id)
                        .map(|(hold, hold_need)| (hold.clone(), hold_need.clone())),
                })
        };
        if let Some(announced) = self
            .machines
            .get_mut(executor_id)
            .and_then(|machine| machine.room.as_mut())
        {
            if let Some(share) = share {
                announced.offered.insert(entry_id.to_string(), share);
            }
            // WHY: a peer whose room carries no cell room never names its claims
            // in a frame, so a debit taken on it would outlive every claim.
            if let Some(project_id) = need
                .provisions
                .as_ref()
                .filter(|_| announced.room.cell_room.is_some())
            {
                let debit = if let Some(pool) = announced.left.warm_cell_index(need) {
                    let pool = &announced.left.cell_room.as_ref().unwrap().warm[pool];
                    CellDebit::Warm {
                        project_id: pool.project_id.clone(),
                        repository_key: pool.repository_key.clone(),
                    }
                } else {
                    CellDebit::Cold(ProvisioningRoomHold {
                        project_id: project_id.clone(),
                        request_id: entry_id.to_string(),
                        since_unix_ms: now_unix_ms,
                    })
                };
                announced.pending_cells.insert(entry_id.to_string(), debit);
            }
            announced.recharge();
        }
        let entry = &self.entries[entry_id];
        let authorized_from_unix_ms = (reserve || entry.reserved_here(executor_id))
            .then(|| self.reserve_from_on(entry, executor_id));
        let entry = self
            .entries
            .get_mut(entry_id)
            .expect("assigning a held entry");
        entry.turned_away.remove(executor_id);
        entry.standing = Standing::Assigned {
            executor_id: executor_id.to_string(),
            generation,
        };
        if reserve {
            entry.reserved_on = Some(Reservation {
                executor_id: executor_id.to_string(),
                generation,
                settles_after: None,
                confirmed: false,
            });
            entry.hold_lost.remove(executor_id);
        } else if let Some(reserved) = entry
            .reserved_on
            .take_if(|reservation| reservation.executor_id != executor_id)
        {
            let generation = self
                .machines
                .get(&reserved.executor_id)
                .map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved.executor_id, generation));
        }
        effects.assigned.push(Assignment {
            entry_id: entry_id.to_string(),
            executor_id: executor_id.to_string(),
            generation,
            seq,
            reserve,
            authorized_from_unix_ms,
            shared_charge_id,
            admission: need.admission,
        });
        effects
    }

    /// The entries whose offer is out to `executor_id`, on any link: what the
    /// queue hands back when that link ends, and what a machine lease waits
    /// out before it reads quiet.
    pub fn offered_on(&self, executor_id: &str) -> Vec<EntryId> {
        let mut offered: Vec<EntryId> = self
            .entries
            .iter()
            .filter(|(_, entry)| {
                matches!(&entry.standing, Standing::Assigned { executor_id: on, .. } if on == executor_id)
            })
            .map(|(entry_id, _)| entry_id.clone())
            .collect();
        offered.sort();
        offered
    }

    /// Whether `entry_id` waits on `executor_id` only for the shares that
    /// machine kept after refusing twice under the figures it still
    /// announces (cairn/7339 comment 11): what is left of its room does not
    /// fit the entry's need, and the room less its live offers and claims
    /// alone would. Its next announcement replaces those shares.
    pub fn kept_after_second_refusal(
        &self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> bool {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return false;
        };
        let Some(candidate) = entry.waiting.candidates.get(executor_id) else {
            return false;
        };
        !announced.refused.is_empty()
            && !self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            )
            && self.fits_left(
                entry,
                executor_id,
                &announced.left_without_refused(),
                &candidate.need,
                now_unix_ms,
            )
    }

    /// Every (entry, machine) pair that breaks the invariant: a waiting entry
    /// whose need fits an eligible machine's room at `now`, less what live
    /// offers and claims took from it, which it was not refused under and
    /// which is not the named exception below; an entitled waiting entry
    /// holding no room whose need an eligible machine's drained room fits,
    /// which it was not refused under; and an offer that has ended whose
    /// share of a room is still kept. A machine away, one `admit` turned the
    /// entry away from under the figures it still announces, or one a better
    /// machine keeps the entry off ([`Self::blocker`]), is owed neither; one
    /// whose room showed the entry's hold lost under the figures it still
    /// announces is owed no hold. An entry holds room only where the machine
    /// may hold it ([`Self::may_hold`]) and nothing keeps the entry off it,
    /// so a reservation the machine's announced holds deny counts as none. The one
    /// exception is an entry the room is short of only by the shares its
    /// machine kept after refusing twice under these figures
    /// ([`Self::kept_after_second_refusal`]): that machine is owed nothing
    /// more until it announces. So every waiting entry is placeable nowhere,
    /// held for a named better machine that could hold it, refused or turned
    /// away there under the current figures, or waiting for a machine that
    /// refused twice to announce. Empty at rest, whatever `admit` says.
    #[cfg(any(test, feature = "internal-api"))]
    pub fn stranded(&self, now_unix_ms: u64) -> Vec<(EntryId, MachineId)> {
        let mut stranded = Vec::new();
        let mut measured: HashMap<&str, AnnouncedRoom> = HashMap::new();
        for (executor_id, machine) in &self.machines {
            let Some(announced) = machine.room.as_ref() else {
                continue;
            };
            let mut live = announced.clone();
            let out_here = |entry_id: &EntryId| {
                self.entries.get(entry_id).is_some_and(|entry| {
                    entry.standing
                        == Standing::Assigned {
                            executor_id: executor_id.clone(),
                            generation: machine.generation,
                        }
                })
            };
            live.offered.retain(|entry_id, _| {
                let out = out_here(entry_id);
                if !out {
                    stranded.push((entry_id.clone(), executor_id.clone()));
                }
                out
            });
            live.pending_cells.retain(|entry_id, _| {
                let out = out_here(entry_id);
                if !out && !stranded.contains(&(entry_id.clone(), executor_id.clone())) {
                    stranded.push((entry_id.clone(), executor_id.clone()));
                }
                out
            });
            // Measured without the refused shares: an entry short only of
            // those is told apart below, by name.
            live.refused.clear();
            live.recharge();
            measured.insert(executor_id.as_str(), live.left);
        }
        for (entry_id, entry) in &self.entries {
            if entry.standing != Standing::Waiting {
                continue;
            }
            for (executor_id, candidate) in &entry.waiting.candidates {
                let (Some(announced), Some(left)) = (
                    self.machines
                        .get(executor_id)
                        .and_then(|machine| machine.room.as_ref()),
                    measured.get(executor_id.as_str()),
                ) else {
                    continue;
                };
                if candidate.away
                    || !self.shared_memory.can_offer(
                        entry_id,
                        executor_id,
                        self.machines[executor_id].generation,
                        candidate.need.budget_memory_bytes,
                        candidate.need.memory_bytes,
                        candidate.need.interactive && !candidate.need.compile,
                        now_unix_ms,
                    )
                    || entry.refused_under(executor_id, announced.figures_seq)
                    || entry.turned_away_under(executor_id, announced.figures_seq)
                    || self.blocker(entry, executor_id, now_unix_ms).is_some()
                {
                    continue;
                }
                let held = entry.reserved_on.as_ref().is_some_and(|reservation| {
                    self.may_hold(entry_id, reservation)
                        && self
                            .blocker(entry, &reservation.executor_id, now_unix_ms)
                            .is_none()
                });
                let unheld = self.reserve_from_on(entry, executor_id) <= now_unix_ms
                    && (!self.pinned_compile_on(entry, executor_id)
                        || !self.fits_left(
                            entry,
                            executor_id,
                            &announced.left,
                            &candidate.need,
                            now_unix_ms,
                        ))
                    && !held
                    && !entry.hold_lost_under(executor_id, announced.figures_seq)
                    && !self.hold_yields_on(entry, executor_id, now_unix_ms)
                    && fits(&announced.room.drained(), &candidate.need).is_ok()
                    && hosts(&announced.capacity, candidate).is_ok();
                let fits = self.fits_left(entry, executor_id, left, &candidate.need, now_unix_ms)
                    || self
                        .idle_fallback_need(entry, executor_id, now_unix_ms)
                        .is_some();
                // The named exception: the machine refused twice under these
                // figures with no claim between and keeps the second share,
                // so it is owed nothing more until it announces.
                let refused_twice =
                    fits && self.kept_after_second_refusal(entry_id, executor_id, now_unix_ms);
                if (unheld || (fits && !refused_twice))
                    && !self.precedence_waits(entry, executor_id, now_unix_ms, &mut |_, _| true)
                {
                    stranded.push((entry_id.clone(), executor_id.clone()));
                }
            }
        }
        stranded.sort();
        stranded
    }

    /// Whether `reservation`'s machine may hold room for `entry_id` by its
    /// own word: it is attached on the reservation's link, and its latest
    /// room carries the hold or may have been computed before it answered
    /// the ask.
    #[cfg(any(test, feature = "internal-api"))]
    fn may_hold(&self, entry_id: &str, reservation: &Reservation) -> bool {
        let Some(machine) = self
            .machines
            .get(&reservation.executor_id)
            .filter(|machine| machine.generation == reservation.generation)
        else {
            return false;
        };
        let Some(announced) = machine.room.as_ref() else {
            return true;
        };
        announced
            .room
            .holds
            .iter()
            .any(|hold| hold.entry_id == entry_id)
            || reservation
                .settles_after
                .is_none_or(|refused| announced.seq <= refused)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        Allowance, CellCommandClass, CompileSlots, DiskRoom, MemoryRoom, ResourceReservation,
        ResourceReservationSource,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use rand::{Rng, SeedableRng};

    const GIB: u64 = 1 << 30;
    const HOUR: u64 = 3_600_000;
    /// A main-cadence lane past its freshness ceiling.
    const STOOD: Seat = Seat::cadence(0);

    fn grouped_dispatcher() -> Dispatcher {
        let mut d = Dispatcher::default();
        d.shared_memory
            .configure(std::collections::BTreeMap::from([(
                "host".into(),
                BTreeSet::from(["a".into(), "b".into()]),
            )]))
            .unwrap();
        d.shared_memory.recover("host");
        d.shared_memory.refresh(
            "host",
            shared_room::SharedBudget {
                ceiling_bytes: 64 * GIB,
                unmatched_owned_bytes: 0,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: HOUR,
            },
        );
        for id in ["a", "b"] {
            d.attach(id, 1);
            d.set_room(id, 1, 1, room(32, 128), 0, &mut yes());
        }
        d
    }

    #[test]
    fn shared_sibling_offers_keep_debt_through_claim_new_room_and_disconnect() {
        for (first, second) in [("a", "b"), ("b", "a")] {
            let mut d = grouped_dispatcher();
            let offered = d.enqueue(waiting(0, &[first], &need(1, 40)), 0, &mut yes());
            let debt = offered.assigned[0].shared_charge_id.unwrap();
            assert!(d
                .enqueue(waiting(1, &[second], &need(1, 40)), 0, &mut yes())
                .assigned
                .is_empty());
            let short = d.shortfall("e1", second, 0).unwrap().unwrap_err();
            assert!(matches!(short, RoomShort::Closed(closure)
                if closure.detail.as_deref().is_some_and(|text| text.contains("shared-host group host"))));
            d.claimed("e0", first, 0, &mut yes());
            assert!(d
                .set_room(first, 1, 2, room(32, 127), 1, &mut yes())
                .assigned
                .is_empty());
            d.detach(first, 1, 2, &mut yes());
            assert!(d.rewalk(second, 2, &mut yes()).assigned.is_empty());
            assert!(d.shared_memory.resolve(debt)); // matching definitive completion
            assert_eq!(offered_ids(&d.rewalk(second, 3, &mut yes())), ["e1"]);
        }
    }

    fn offered_ids(effects: &Effects) -> Vec<&str> {
        effects
            .assigned
            .iter()
            .map(|a| a.entry_id.as_str())
            .collect()
    }

    #[test]
    fn shared_requeue_and_cancel_keep_uncertain_offer_until_matching_end() {
        let mut d = grouped_dispatcher();
        let first = d.enqueue(waiting(0, &["a"], &need(1, 40)), 0, &mut yes());
        let debt = first.assigned[0].shared_charge_id.unwrap();
        assert!(d.requeue("e0", 1, &mut yes()).assigned.is_empty());
        assert!(d.withdraw("e0", 2, &mut yes()).assigned.is_empty());
        assert!(d
            .enqueue(waiting(1, &["b"], &need(1, 40)), 2, &mut yes())
            .assigned
            .is_empty());
        assert!(d.shared_memory.obligations().any(|o| o.id == debt));
        d.shared_memory.resolve(debt); // definitive no-grant/exit evidence
        assert_eq!(offered_ids(&d.rewalk("b", 3, &mut yes())), ["e1"]);
    }

    #[test]
    fn shared_budget_does_not_propagate_sibling_compile_closures() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        for braked in ["a", "b"] {
            let mut d = grouped_dispatcher();
            let mut closed = room(32, 128);
            closed.closures.push(RoomClosure {
                scope: RoomScope::NonInteractiveCompile,
                reason: DeclineReason::Pressure,
                detail: None,
                disk: None,
                conditions: Vec::new(),
            });
            d.set_room(braked, 1, 2, closed, 0, &mut yes());
            let mut compile = need(1, 8);
            compile.compile = true;
            let assigned = d.enqueue(waiting(0, &["b"], &compile), 0, &mut yes());
            assert_eq!(assigned.assigned.is_empty(), braked == "b");
        }
    }

    pub(crate) fn room(cores: u64, memory_gib: u64) -> AnnouncedRoom {
        AnnouncedRoom {
            slots: CompileSlots::of(u32::try_from(cores).unwrap()),
            compiling: 0,
            test_cores: 0,
            standing: Default::default(),
            cores: Allowance {
                limit: cores,
                committed: 0,
            },
            memory: Some(MemoryRoom {
                available_bytes: memory_gib * GIB,
                owed_bytes: 0,
                total_bytes: memory_gib * GIB,
            }),
            memory_budget: None,
            disk: Some(DiskRoom {
                free_bytes: 1_000 * GIB,
                watermark_bytes: 10 * GIB,
                reserved_bytes: 0,
                inodes: None,
            }),
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    pub(crate) fn need(cores: u32, memory_gib: u64) -> Need {
        Need::of(
            &ResourceReservation {
                memory_bytes: memory_gib * GIB,
                disk_growth_bytes: GIB,
                concurrency_units: cores,
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            },
            CellCommandClass::Other,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            PipeFloorWork::Process,
            true,
            None,
            CompileSlots::of(8),
        )
    }

    fn waiting(id: usize, machines: &[&str], need: &Need) -> Waiting {
        Waiting {
            entry_id: format!("e{id}"),
            seat: Seat::Ordinary,
            priority: CellPriority::ReviewCheck,
            queued_at_unix_ms: 1_000 + id as u64,
            sequence: id as u64,
            horizon_unix_ms: 10 * HOUR,
            reserve_from_unix_ms: 5 * HOUR,
            pinned_interactive_compile: None,
            candidates: machines
                .iter()
                .map(|machine| {
                    (
                        (*machine).to_string(),
                        Candidate {
                            need: need.clone(),
                            warm: false,
                            preference: Preference::default(),
                            key: HardKey::default(),
                            away: false,
                            idle_fallback: Default::default(),
                            hosted: None,
                        },
                    )
                })
                .collect(),
            warm_home: None,
            may_spill: true,
        }
    }

    /// `room`, as a peer that announces its cell room does.
    fn with_cell_room(mut figures: AnnouncedRoom, claims: &[&str]) -> AnnouncedRoom {
        figures.cell_room = Some(cairn_common::executor_protocol::CellAdmissionRoom {
            warm: Vec::new(),
            claims: claims.iter().map(|claim| (*claim).to_string()).collect(),
        });
        figures
    }

    #[test]
    fn provisioning_offers_hold_project_room_until_the_executor_posts_it() {
        let room = |cores, memory_gib| with_cell_room(room(cores, memory_gib), &[]);
        let mut d = Dispatcher::default();
        d.attach("machine", 1);
        d.set_room("machine", 1, 1, room(8, 8), 0, &mut yes());

        let mut cold = need(1, 1);
        cold.provisions = Some("p".into());
        let first = d.enqueue(waiting(0, &["machine"], &cold), 1, &mut yes());
        assert_eq!(assigned_to(&first), [("e0", "machine")]);
        let second = d.enqueue(waiting(1, &["machine"], &cold), 2, &mut yes());
        assert!(second.assigned.is_empty());
        let warm = d.enqueue(waiting(2, &["machine"], &need(1, 1)), 3, &mut yes());
        assert_eq!(assigned_to(&warm), [("e2", "machine")]);

        let intervening = d.set_room("machine", 1, 2, room(9, 8), 4, &mut yes());
        assert!(intervening.assigned.is_empty());
        d.claimed("e0", "machine", 5, &mut yes());
        let mut held = room(8, 8);
        held.provisioning.push(ProvisioningRoomHold {
            project_id: "p".into(),
            request_id: "request-0".into(),
            since_unix_ms: 4,
        });
        let update = d.set_room("machine", 1, 3, held, 6, &mut yes());
        assert!(update.assigned.is_empty());
        let released = d.set_room("machine", 1, 4, room(8, 8), 7, &mut yes());
        assert_eq!(assigned_to(&released), [("e1", "machine")]);
    }

    #[test]
    fn a_claim_leaves_no_project_hold_that_no_frame_will_clear() {
        let mut cold = need(1, 1);
        cold.provisions = Some("p".into());

        let mut d = Dispatcher::default();
        d.attach("machine", 1);
        d.set_room("machine", 1, 1, room(8, 8), 0, &mut yes());
        let first = d.enqueue(waiting(0, &["machine"], &cold), 1, &mut yes());
        assert_eq!(assigned_to(&first), [("e0", "machine")]);
        d.claimed("e0", "machine", 2, &mut yes());
        let second = d.enqueue(waiting(1, &["machine"], &cold), 3, &mut yes());
        assert_eq!(assigned_to(&second), [("e1", "machine")]);
        assert!(d.stranded(4).is_empty());

        let mut d = Dispatcher::default();
        d.attach("machine", 1);
        d.set_room(
            "machine",
            1,
            1,
            with_cell_room(room(8, 8), &[]),
            0,
            &mut yes(),
        );
        let first = d.enqueue(waiting(0, &["machine"], &cold), 1, &mut yes());
        assert_eq!(assigned_to(&first), [("e0", "machine")]);
        assert!(d
            .enqueue(waiting(1, &["machine"], &cold), 2, &mut yes())
            .assigned
            .is_empty());
        let named = d.set_room(
            "machine",
            1,
            2,
            with_cell_room(room(8, 8), &["e0"]),
            3,
            &mut yes(),
        );
        assert_eq!(assigned_to(&named), [("e1", "machine")]);
        d.claimed("e0", "machine", 4, &mut yes());
        d.claimed("e1", "machine", 5, &mut yes());
        let third = d.enqueue(waiting(2, &["machine"], &cold), 6, &mut yes());
        assert!(third.assigned.is_empty());
        let settled = d.set_room(
            "machine",
            1,
            3,
            with_cell_room(room(8, 8), &[]),
            7,
            &mut yes(),
        );
        assert_eq!(assigned_to(&settled), [("e2", "machine")]);
        assert!(d.stranded(8).is_empty());
    }

    #[test]
    fn warm_inventory_is_debited_per_offer_and_reconciled_by_claim_id() {
        use cairn_common::executor_protocol::{CellAdmissionRoom, WarmCellRoom};

        let mut d = Dispatcher::default();
        d.attach("machine", 1);
        let announced = |available, claims| {
            let mut figures = room(8, 8);
            figures.cell_room = Some(CellAdmissionRoom {
                warm: vec![WarmCellRoom {
                    project_id: "p".into(),
                    repository_key: "path:/repo".into(),
                    available,
                }],
                claims,
            });
            figures
        };
        let mut figures = announced(2, Vec::new());
        figures.provisioning.push(ProvisioningRoomHold {
            project_id: "p".into(),
            request_id: "cold".into(),
            since_unix_ms: 0,
        });
        d.set_room("machine", 1, 1, figures.clone(), 0, &mut yes());
        let mut work = need(1, 1);
        work.provisions = Some("p".into());
        work.warm_repository_key = Some("path:/repo".into());

        for id in 0..2 {
            assert_eq!(
                d.enqueue(waiting(id, &["machine"], &work), 1, &mut yes())
                    .assigned
                    .len(),
                1
            );
        }
        assert!(d
            .enqueue(waiting(2, &["machine"], &work), 2, &mut yes())
            .assigned
            .is_empty());

        figures.cores.limit += 1;
        assert!(d
            .set_room("machine", 1, 2, figures.clone(), 3, &mut yes())
            .assigned
            .is_empty());
        let cell_room = figures.cell_room.as_mut().unwrap();
        cell_room.warm[0].available = 1;
        cell_room.claims.push("e0".into());
        assert!(d
            .set_room("machine", 1, 3, figures, 4, &mut yes())
            .assigned
            .is_empty());
        d.claimed("e0", "machine", 5, &mut yes());
        assert_eq!(
            assigned_to(&d.withdraw("e1", 6, &mut yes())),
            [("e2", "machine")]
        );
    }

    fn check_preference(favoured: Preference, disfavoured: Preference) {
        let entry = || {
            let mut w = waiting(0, &["favoured", "other"], &need(2, 2));
            w.seat = STOOD;
            w.reserve_from_unix_ms = 0;
            w.reserve_from_unix_ms = 0;
            w.candidates.get_mut("favoured").unwrap().preference = favoured;
            let other = w.candidates.get_mut("other").unwrap();
            other.preference = disfavoured;
            other.warm = true;
            w
        };
        // Even a warm disfavoured machine loses when both rooms fit at join.
        let mut d = Dispatcher::default();
        for id in ["favoured", "other"] {
            d.attach(id, 1);
            d.set_room(id, 1, 1, room(8, 8), 0, &mut yes());
        }
        assert_eq!(
            assigned_to(&d.enqueue(entry(), 0, &mut yes())),
            [("e0", "favoured")]
        );
        assert!(d.stranded(0).is_empty());

        // Both rooms fit, but admission initially turns the entry away.
        // Rewalking only the disfavoured machine still chooses the preferred
        // fitting room rather than treating the walk as permission to take it.
        let mut d = Dispatcher::default();
        for id in ["favoured", "other"] {
            d.attach(id, 1);
            d.set_room(id, 1, 1, room(8, 8), 0, &mut yes());
        }
        d.enqueue(entry(), 0, &mut |_, _| false);
        assert!(d.stranded(0).is_empty());
        assert_eq!(
            assigned_to(&d.rewalk("other", 1, &mut yes())),
            [("e0", "favoured")]
        );
        assert!(d.stranded(1).is_empty());

        // Opening frames may arrive in either order. The attached preferred
        // host gets a bounded opportunity to speak, not an indefinite pin.
        let mut d = Dispatcher::default();
        d.attach("favoured", 1);
        d.attach("other", 1);
        assert!(d.enqueue(entry(), 0, &mut yes()).assigned.is_empty());
        assert!(d
            .set_room("other", 1, 1, room(8, 8), 0, &mut yes())
            .assigned
            .is_empty());
        assert!(d.stranded(0).is_empty());
        assert_eq!(
            d.first_room_wait("e0", "other", 0)
                .map(|(remaining, _, _)| remaining),
            Some(FIRST_ROOM_PREFERENCE_MS)
        );
        assert_eq!(
            assigned_to(&d.set_room("favoured", 1, 1, room(8, 8), 1, &mut yes())),
            [("e0", "favoured")]
        );
        assert!(d.stranded(1).is_empty());

        // Neither eligibility nor attachment is invented by an affinity.
        for eligible in [false, true] {
            let mut d = Dispatcher::default();
            d.attach("other", 1);
            d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
            let mut w = entry();
            if !eligible {
                w.candidates.remove("favoured");
            }
            assert_eq!(assigned_to(&d.enqueue(w, 0, &mut yes())), [("e0", "other")]);
            assert!(d.stranded(0).is_empty());
        }

        // A silent host's opportunity ends without a post, independently of
        // standing work's immediate entitlement.
        let mut d = Dispatcher::default();
        d.attach("favoured", 1);
        d.attach("other", 1);
        d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
        assert!(d.enqueue(entry(), 0, &mut yes()).assigned.is_empty());
        assert_eq!(
            assigned_to(&d.deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes())),
            [("e0", "other")]
        );
        assert!(d.stranded(FIRST_ROOM_PREFERENCE_MS).is_empty());

        // Detaching during the opening grace releases the entry immediately.
        let mut d = Dispatcher::default();
        d.attach("favoured", 1);
        d.attach("other", 1);
        d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
        assert!(d.enqueue(entry(), 0, &mut yes()).assigned.is_empty());
        assert_eq!(
            assigned_to(&d.detach("favoured", 1, 1, &mut yes())),
            [("e0", "other")]
        );
        assert!(d.stranded(1).is_empty());

        // A first room that is too small also releases grace immediately.
        let mut d = Dispatcher::default();
        d.attach("favoured", 1);
        d.attach("other", 1);
        d.enqueue(entry(), 0, &mut yes());
        d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
        assert_eq!(
            assigned_to(&d.set_room("favoured", 1, 1, room(1, 1), 1, &mut yes())),
            [("e0", "other")]
        );
        assert!(d.stranded(1).is_empty());

        // A preferred host that has spoken but has no room does not pin work.
        let mut d = Dispatcher::default();
        d.attach("favoured", 1);
        d.attach("other", 1);
        d.set_room("favoured", 1, 1, busy(8, 8), 0, &mut yes());
        let mut unentitled = entry();
        unentitled.seat = Seat::Ordinary;
        unentitled.reserve_from_unix_ms = 5 * HOUR;
        assert!(d.enqueue(unentitled, 0, &mut yes()).assigned.is_empty());
        assert_eq!(
            assigned_to(&d.set_room("other", 1, 1, room(8, 8), 1, &mut yes())),
            [("e0", "other")]
        );
        assert!(d.stranded(1).is_empty());
    }

    #[test]
    fn restart_exposure_outranks_even_a_warm_colocated_machine() {
        check_preference(
            Preference::default(),
            Preference {
                restart_demoted: true,
                role_affinity: false,
                scratch_holder: false,
            },
        );
        check_preference(
            Preference::default(),
            Preference {
                restart_demoted: true,
                role_affinity: true,
                scratch_holder: false,
            },
        );
    }

    #[test]
    fn scratch_holder_is_preferred_but_a_full_holder_does_not_pin() {
        check_preference(
            Preference {
                scratch_holder: true,
                ..Preference::default()
            },
            Preference::default(),
        );
    }

    #[test]
    fn publication_legs_prefer_the_publisher_without_pinning() {
        check_preference(
            Preference {
                restart_demoted: false,
                role_affinity: true,
                scratch_holder: false,
            },
            Preference::default(),
        );
    }

    #[test]
    fn a_standalone_test_phase_releases_a_compile_slot_for_waiting_work() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let mut compiling = room(20, 64);
        compiling.cores.committed = 20;
        compiling.compiling = 2;
        assert_eq!(
            compiling.slots,
            CompileSlots {
                slots: 2,
                width: 10
            }
        );
        assert_eq!(compiling.free_slots(), 0);
        let compile = Need::of(
            &ResourceReservation {
                concurrency_units: 10,
                memory_bytes: GIB,
                ..ResourceReservation::default()
            },
            CellCommandClass::CargoTest,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            PipeFloorWork::Process,
            true,
            None,
            compiling.slots,
        );
        assert!(compile.compile);
        assert_eq!(compile.cores, 10);
        dispatcher.set_room("m", 1, 1, compiling.clone(), 0, &mut yes());
        assert!(dispatcher
            .enqueue(waiting(0, &["m"], &compile), 0, &mut yes())
            .assigned
            .is_empty());

        // One lane still compiles at width 10; the standalone test process
        // holds one core, but no compile slot.
        let mut testing = compiling;
        testing.cores.committed = 11;
        testing.compiling = 1;
        testing.test_cores = 1;
        assert_eq!(testing.free_slots(), 1);
        let effects = dispatcher.set_room("m", 1, 2, testing.clone(), 1, &mut yes());
        assert_eq!(offered(&effects), vec!["e0"]);
        assert!(!effects.assigned[0].reserve);
        assert_eq!(dispatcher.candidates("e0").unwrap()["m"].need.cores, 10);
        assert_eq!(dispatcher.room("m").unwrap().2.free_slots(), 0);

        dispatcher.claimed("e0", "m", 0, &mut yes());
        // The next announcement already includes the claim, so it must
        // replace the dispatcher's provisional charge rather than add to it.
        testing.charge(&compile);
        assert_eq!(testing.compiling, 2);
        assert_eq!(testing.cores.committed, 21);
        let effects = dispatcher.set_room("m", 1, 3, testing.clone(), 2, &mut yes());
        assert!(effects.assigned.is_empty());
        assert_eq!(dispatcher.room("m").unwrap().2, &testing);
        assert_eq!(dispatcher.room("m").unwrap().2.free_slots(), 0);
    }

    /// An agent's own compile is fitted as a lane is (cairn/8171): with no
    /// machine named it goes where its memory is free, and named to a busy
    /// machine it waits there, holding no room, until an announcement shows
    /// the room free.
    #[test]
    fn an_interactive_compile_waits_for_memory_or_goes_where_it_is_free() {
        let compile = Need::of(
            &ResourceReservation {
                memory_bytes: 28 * GIB,
                disk_growth_bytes: GIB,
                concurrency_units: 8,
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            },
            CellCommandClass::CargoTest,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            true,
            PipeFloorWork::Process,
            true,
            None,
            CompileSlots::of(32),
        );
        assert!(compile.compile && compile.interactive);
        let agent = |id: usize, machines: &[&str]| {
            let mut entry = waiting(id, machines, &compile);
            entry.priority = CellPriority::AgentInteractive;
            entry.reserve_from_unix_ms = entry.horizon_unix_ms;
            entry
        };
        // bbs on 12-04: a lint compiling, 27 GiB available and 5 owed.
        let mut linting = room(32, 46);
        linting.compiling = 1;
        linting.cores.committed = 8;
        linting.memory = Some(MemoryRoom {
            available_bytes: 27 * GIB,
            owed_bytes: 5 * GIB,
            total_bytes: 46 * GIB,
        });

        let mut d = Dispatcher::default();
        for (id, announced) in [("bbs", linting.clone()), ("fedora", room(32, 125))] {
            d.attach(id, 1);
            d.set_room(id, 1, 1, announced, 0, &mut yes());
        }
        assert_eq!(
            assigned_to(&d.enqueue(agent(0, &["bbs", "fedora"]), 0, &mut yes())),
            [("e0", "fedora")]
        );

        let mut d = Dispatcher::default();
        d.attach("bbs", 1);
        d.set_room("bbs", 1, 1, linting, 0, &mut yes());
        assert!(d
            .enqueue(agent(1, &["bbs"]), 0, &mut yes())
            .assigned
            .is_empty());
        assert_eq!(d.reserved_on("e1"), None);
        let effects = d.set_room("bbs", 1, 2, room(32, 46), 1, &mut yes());
        assert_eq!(assigned_to(&effects), [("e1", "bbs")]);
        assert!(!effects.assigned[0].reserve);
    }

    #[test]
    fn a_lane_larger_than_resident_net_capacity_never_holds_room() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("mac", 1);
        let mut idle = room(12, 32);
        idle.cores.committed = 2;
        idle.standing.cores = 2;
        idle.slots = CompileSlots::net(12, idle.standing.cores);
        dispatcher.set_room("mac", 1, 1, idle, 0, &mut yes());
        let mut impossible = waiting(0, &["mac"], &need(11, 1));
        impossible.seat = STOOD;
        impossible.reserve_from_unix_ms = 0;
        impossible.reserve_from_unix_ms = 0;
        let effects = dispatcher.enqueue(impossible, 0, &mut yes());
        assert!(
            effects.assigned.is_empty(),
            "impossible work must not reserve"
        );
        assert_eq!(dispatcher.reserved_on("e0"), None);
        let other = dispatcher.enqueue(waiting(1, &["mac"], &need(1, 1)), 0, &mut yes());
        assert_eq!(offered(&other), vec!["e1"]);
    }

    /// A machine whose standing residents hold `standing` of its `cores`
    /// units, every one of them committed.
    fn standing_room(cores: u64, standing: u32) -> AnnouncedRoom {
        let mut held = room(cores, 64);
        held.standing.cores = standing;
        held.cores.committed = u64::from(standing);
        held.slots = CompileSlots::net(u32::try_from(cores).unwrap(), standing);
        held
    }

    /// A fresh home: charged nothing, hosting `hosted` on each machine.
    fn home(id: usize, machines: &[&str], hosted: &Need) -> Waiting {
        let mut entry = waiting(id, machines, &need(0, 0));
        for candidate in entry.candidates.values_mut() {
            candidate.hosted = Some(hosted.clone());
        }
        entry
    }

    #[test]
    fn a_fresh_home_is_never_placed_where_standing_residents_fill_the_machine() {
        let mut d = Dispatcher::default();
        d.attach("local", 1);
        d.attach("remote", 1);
        // Residents hold every unit: the home's own zero charge fits what
        // is left, the unit it hosts never can.
        d.set_room("local", 1, 1, standing_room(14, 14), 0, &mut yes());
        d.set_room("remote", 1, 1, room(8, 64), 0, &mut yes());
        let warm_local = |mut entry: Waiting| {
            entry.candidates.get_mut("local").unwrap().warm = true;
            entry
        };
        let placed = d.enqueue(
            warm_local(home(0, &["local", "remote"], &need(1, 0))),
            0,
            &mut yes(),
        );
        assert_eq!(assigned_to(&placed), [("e0", "remote")]);
        // The same zero-unit entry hosting nothing takes the warm machine.
        let control = d.enqueue(
            warm_local(waiting(1, &["local", "remote"], &need(0, 0))),
            0,
            &mut yes(),
        );
        assert_eq!(assigned_to(&control), [("e1", "local")]);
        assert!(d.stranded(0).is_empty());
    }

    #[test]
    fn a_home_bound_to_a_full_machine_waits_holding_nothing_until_its_residents_leave() {
        let mut d = Dispatcher::default();
        d.attach("local", 1);
        d.set_room("local", 1, 1, standing_room(14, 14), 0, &mut yes());
        let mut entry = home(0, &["local"], &need(1, 0));
        entry.may_spill = false;
        entry.seat = STOOD;
        entry.reserve_from_unix_ms = 0;
        let effects = d.enqueue(entry, 0, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert_eq!(
            d.reserved_on("e0"),
            None,
            "no room is held it can never use"
        );
        assert!(matches!(d.shortfall("e0", "local", 0), Some(Err(_))));
        assert!(d.stranded(0).is_empty());

        let effects = d.set_room("local", 1, 2, room(14, 64), 0, &mut yes());
        assert_eq!(offered(&effects), vec!["e0"]);
        assert!(!effects.assigned[0].reserve);
    }

    #[test]
    fn a_home_no_machine_can_ever_host_is_offered_and_held_nowhere() {
        let mut d = Dispatcher::default();
        for machine in ["a", "b"] {
            d.attach(machine, 1);
            d.set_room(machine, 1, 1, standing_room(8, 8), 0, &mut yes());
        }
        let mut entry = home(0, &["a", "b"], &need(1, 0));
        entry.seat = STOOD;
        entry.reserve_from_unix_ms = 0;
        let effects = d.enqueue(entry, 0, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert_eq!(d.reserved_on("e0"), None);
        assert!(d.stranded(0).is_empty());
    }

    #[test]
    fn a_home_waits_out_a_machine_busy_only_with_running_work() {
        let mut d = Dispatcher::default();
        d.attach("local", 1);
        let mut busy = busy(14, 64);
        busy.cores.committed = 14;
        d.set_room("local", 1, 1, busy, 0, &mut yes());
        // Room left can take no unit, but capacity can: the home's own zero
        // charge fits now, so it is placed at once.
        let placed = d.enqueue(home(0, &["local"], &need(1, 0)), 0, &mut yes());
        assert_eq!(assigned_to(&placed), [("e0", "local")]);

        // Hosting work wider than what is left, it is held for, not skipped.
        let mut wide = home(1, &["local"], &need(1, 0));
        wide.candidates.get_mut("local").unwrap().need = need(4, 1);
        wide.seat = STOOD;
        wide.reserve_from_unix_ms = 0;
        let effects = d.enqueue(wide, 0, &mut yes());
        assert_eq!(d.reserved_on("e1"), Some("local"), "{effects:?}");
    }

    #[test]
    fn a_home_skips_a_machine_with_free_units_that_cannot_fit_its_batch() {
        // Units free after residents, but fewer than the batch asks.
        let mut d = Dispatcher::default();
        d.attach("narrow", 1);
        d.attach("wide", 1);
        let mut narrow = room(12, 64);
        narrow.standing.cores = 2;
        narrow.cores.committed = 2;
        d.set_room("narrow", 1, 1, narrow, 0, &mut yes());
        d.set_room("wide", 1, 1, room(32, 64), 0, &mut yes());
        let mut entry = home(0, &["narrow", "wide"], &need(11, 1));
        entry.candidates.get_mut("narrow").unwrap().warm = true;
        assert_eq!(
            assigned_to(&d.enqueue(entry, 0, &mut yes())),
            [("e0", "wide")]
        );
    }

    /// A compile batch's home, its hosted need assembled as live placement
    /// assembles it, on each machine at that machine's own slot width.
    fn compile_home(
        id: usize,
        machines: &[(&str, CompileSlots)],
        hosted: &crate::candidate::HostedWork,
    ) -> Waiting {
        let names: Vec<&str> = machines.iter().map(|(name, _)| *name).collect();
        let mut entry = waiting(id, &names, &need(0, 0));
        for (name, slots) in machines {
            let assembled =
                crate::candidate::assemble_candidate(crate::candidate::CandidateInputs {
                    reservation: &ResourceReservation {
                        concurrency_units: 0,
                        ..ResourceReservation::default()
                    },
                    command_class: CellCommandClass::Other,
                    admission_kind: cairn_common::wire_vocabulary::CellAdmissionKind::Residency,
                    interactive: false,
                    work: PipeFloorWork::Process,
                    needs_build_volume: true,
                    provisions: None,
                    slots: *slots,
                    warm: false,
                    key: HardKey::default(),
                    away: false,
                    idle_fallback: IdleFallback::Ineligible,
                    executor_id: name,
                    scratch_holder_executor_id: None,
                    publication: false,
                    work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
                    machine_role: cairn_common::executor_protocol::MachineRole::General,
                    hosted: Some(hosted),
                });
            entry.candidates.get_mut(*name).unwrap().hosted = assembled.hosted;
        }
        entry
    }

    /// A compile batch whose caller stated a memory floor: its home skips a
    /// warm machine whose residents leave units and a compile slot but not
    /// that much memory, and takes it once nothing states the floor.
    #[test]
    fn a_compile_batch_home_skips_a_machine_short_of_its_stated_floor() {
        let narrow_slots = CompileSlots::net(12, 2);
        let mut narrow = room(12, 64);
        narrow.standing.cores = 2;
        narrow.standing.memory_bytes = 32 * GIB;
        narrow.cores.committed = 2;
        narrow.slots = narrow_slots;
        let wide = room(12, 64);
        let machines = [("narrow", narrow_slots), ("wide", wide.slots)];
        let place = |hosted: &crate::candidate::HostedWork| {
            let mut d = Dispatcher::default();
            d.attach("narrow", 1);
            d.attach("wide", 1);
            d.set_room("narrow", 1, 1, narrow.clone(), 0, &mut yes());
            d.set_room("wide", 1, 1, wide.clone(), 0, &mut yes());
            let mut entry = compile_home(0, &machines, hosted);
            entry.candidates.get_mut("narrow").unwrap().warm = true;
            let hosted_there = entry.candidates["narrow"].hosted.clone().unwrap();
            let placed = d.enqueue(entry, 0, &mut yes());
            (
                hosted_there,
                assigned_to(&placed)
                    .into_iter()
                    .map(|(_, machine)| machine.to_string())
                    .collect::<Vec<_>>(),
            )
        };
        let stated = cairn_common::executor_protocol::StatedAdmission {
            class: None,
            memory_bytes: Some(40 * GIB),
            exclusive: false,
            companion_group: None,
        };
        let floored =
            crate::candidate::HostedWork::of_batch(CellCommandClass::CargoTest, Some(&stated));
        let (hosted, chosen) = place(&floored);
        assert!(hosted.compile && !hosted.interactive && hosted.stated);
        assert_eq!(
            hosted.cores, narrow_slots.width,
            "the machine's own slot width"
        );
        assert_eq!(hosted.memory_bytes, 40 * GIB, "the stated floor");
        assert_eq!(chosen, ["wide"]);

        let unstated = crate::candidate::HostedWork::of_batch(CellCommandClass::CargoTest, None);
        let (hosted, chosen) = place(&unstated);
        assert!(hosted.compile && !hosted.stated);
        assert_eq!(chosen, ["narrow"], "its net slot width fits its net units");
    }

    #[test]
    fn a_resident_change_reprices_a_waiting_compile() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("mac", 1);
        let mut occupied = room(12, 32);
        occupied.cores.committed = 12;
        occupied.compiling = occupied.slots.slots;
        let mut compile = need(1, 1);
        compile.compile = true;
        compile = compile.with_slots(occupied.slots);
        dispatcher.set_room("mac", 1, 1, occupied, 0, &mut yes());
        assert!(dispatcher
            .enqueue(waiting(0, &["mac"], &compile), 0, &mut yes())
            .assigned
            .is_empty());

        let mut idle = room(12, 32);
        idle.standing.cores = 2;
        idle.cores.committed = 2;
        idle.slots = CompileSlots::net(12, 2);
        let effects = dispatcher.set_room("mac", 1, 2, idle, 0, &mut yes());
        assert_eq!(offered(&effects), vec!["e0"]);
        assert_eq!(dispatcher.candidates("e0").unwrap()["mac"].need.cores, 10);
        assert!(!effects.assigned[0].reserve);
    }

    #[test]
    fn resident_growth_releases_a_hold_that_can_no_longer_fit() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("mac", 1);
        let mut occupied = room(12, 32);
        occupied.cores.committed = 12;
        dispatcher.set_room("mac", 1, 1, occupied, 0, &mut yes());
        let mut senior = waiting(0, &["mac"], &need(11, 1));
        senior.seat = STOOD;
        senior.reserve_from_unix_ms = 0;
        senior.reserve_from_unix_ms = 0;
        let held = dispatcher.enqueue(senior, 0, &mut yes());
        assert!(held.assigned[0].reserve);
        dispatcher.decline("e0", "mac", 1, 0, &mut yes());

        let mut idle = room(12, 32);
        idle.standing.cores = 2;
        idle.cores.committed = 2;
        idle.slots = CompileSlots::net(12, 2);
        // The machine still announces the hold, which its new capacity no
        // longer fits.
        let idle = also_holding(idle, 0, &need(11, 1));
        let effects = dispatcher.set_room("mac", 1, 2, idle, 0, &mut yes());
        assert_eq!(dispatcher.reserved_on("e0"), None);
        assert!(effects
            .released
            .iter()
            .any(|(id, machine, _)| id == "e0" && machine == "mac"));
        assert!(effects.assigned.is_empty());
        assert_eq!(
            offered(&dispatcher.enqueue(waiting(1, &["mac"], &need(1, 1)), 0, &mut yes())),
            vec!["e1"]
        );
    }

    fn yes() -> impl FnMut(&str, &str) -> bool {
        |_, _| true
    }

    fn offered(effects: &Effects) -> Vec<&str> {
        effects
            .assigned
            .iter()
            .map(|assignment| assignment.entry_id.as_str())
            .collect()
    }

    /// cairn/9596's Mac: 24 GiB, 18 GiB available, a planning budget of 85%
    /// of the machine, and no transient work.
    fn idle_mac() -> AnnouncedRoom {
        let mut mac = room(12, 24);
        mac.memory.as_mut().unwrap().available_bytes = 18 * GIB;
        mac.memory_budget = Some(Allowance {
            limit: 24 * GIB * 85 / 100,
            committed: 0,
        });
        mac.transient_work = Some(0);
        mac
    }

    fn need_bytes(memory_bytes: u64) -> Need {
        Need::of(
            &ResourceReservation {
                memory_bytes,
                disk_growth_bytes: GIB,
                concurrency_units: 4,
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            },
            CellCommandClass::Other,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            PipeFloorWork::Process,
            true,
            None,
            CompileSlots::of(8),
        )
    }

    /// An entry needing `bytes` on `machines`, `mac` among them.
    fn on_mac(id: usize, machines: &[&str], bytes: u64, mac: IdleFallback) -> Waiting {
        let mut entry = waiting(id, machines, &need_bytes(bytes));
        entry.candidates.get_mut("mac").unwrap().idle_fallback = mac;
        entry
    }

    const INCIDENT: u64 = 199 * GIB / 10;
    const SECOND_RUN: u64 = 22 * GIB;

    fn mac_dispatcher(rooms: &[(&str, AnnouncedRoom)]) -> Dispatcher {
        let mut d = Dispatcher::default();
        for (id, room) in rooms {
            d.attach(id, 1);
            d.set_room(id, 1, 1, room.clone(), 0, &mut yes());
        }
        d
    }

    #[test]
    fn a_sole_idle_mac_is_offered_work_past_its_memory_alone() {
        for bytes in [INCIDENT, SECOND_RUN] {
            let mut d = mac_dispatcher(&[("mac", idle_mac())]);
            let placed = d.enqueue(
                on_mac(0, &["mac"], bytes, IdleFallback::Eligible),
                0,
                &mut yes(),
            );
            assert_eq!(offered(&placed), ["e0"]);
            assert_eq!(
                placed.assigned[0].admission,
                AdmissionMode::IdleMemoryFallback
            );
            // Its whole charge and its hold are taken at once: nothing joins it.
            let small = d.enqueue(
                on_mac(1, &["mac"], GIB, IdleFallback::Eligible),
                0,
                &mut yes(),
            );
            assert!(small.assigned.is_empty());
            assert!(matches!(
                d.shortfall("e1", "mac", 0),
                Some(Err(RoomShort::Memory(_)))
            ));
            assert!(d.stranded(0).is_empty());
        }
        // Work that fits is never marked, whatever the machine supports.
        let mut d = mac_dispatcher(&[("mac", idle_mac())]);
        let placed = d.enqueue(
            on_mac(0, &["mac"], 4 * GIB, IdleFallback::Eligible),
            0,
            &mut yes(),
        );
        assert_eq!(placed.assigned[0].admission, AdmissionMode::Ordinary);
    }

    #[test]
    fn a_room_that_fits_beats_an_idle_mac_fallback() {
        for bytes in [INCIDENT, SECOND_RUN] {
            let mut d = mac_dispatcher(&[("mac", idle_mac()), ("studio", room(32, 96))]);
            let mut entry = on_mac(0, &["mac", "studio"], bytes, IdleFallback::Eligible);
            entry
                .candidates
                .get_mut("mac")
                .unwrap()
                .preference
                .role_affinity = true;
            let placed = d.enqueue(entry, 0, &mut yes());
            assert_eq!(placed.assigned[0].executor_id, "studio");
            assert_eq!(placed.assigned[0].admission, AdmissionMode::Ordinary);
        }
        // Turned away from the room that fits at its final look, the entry
        // falls back to the idle Mac.
        let mut d = mac_dispatcher(&[("mac", idle_mac()), ("studio", room(32, 96))]);
        let entry = on_mac(0, &["mac", "studio"], INCIDENT, IdleFallback::Eligible);
        let placed = d.enqueue(entry, 0, &mut |_: &str, machine: &str| machine != "studio");
        assert_eq!(placed.assigned[0].executor_id, "mac");
        assert_eq!(
            placed.assigned[0].admission,
            AdmissionMode::IdleMemoryFallback
        );
        // So does one whose larger machine is busy now.
        let mut busy = room(32, 96);
        busy.memory.as_mut().unwrap().available_bytes = 10 * GIB;
        let mut d = mac_dispatcher(&[("mac", idle_mac()), ("studio", busy)]);
        let entry = on_mac(0, &["mac", "studio"], INCIDENT, IdleFallback::Eligible);
        let placed = d.enqueue(entry, 0, &mut yes());
        assert_eq!(placed.assigned[0].executor_id, "mac");
    }

    #[test]
    fn an_idle_announcement_offers_work_only_a_fallback_takes() {
        let mut busy = idle_mac();
        busy.transient_work = Some(1);
        let mut d = mac_dispatcher(&[("mac", busy)]);
        let parked = d.enqueue(
            on_mac(0, &["mac"], INCIDENT, IdleFallback::Eligible),
            0,
            &mut yes(),
        );
        assert!(parked.assigned.is_empty());
        let woken = d.set_room("mac", 1, 2, idle_mac(), 0, &mut yes());
        assert_eq!(offered(&woken), ["e0"]);
        assert_eq!(
            woken.assigned[0].admission,
            AdmissionMode::IdleMemoryFallback
        );
    }

    /// `room`, net of a protected hold for entry `entry` needing `need`, as
    /// the machine announces it.
    fn holding(mut room: AnnouncedRoom, entry: usize, need: &Need) -> AnnouncedRoom {
        room.charge(need);
        room.holds.push(HeadroomRoomHold {
            entry_id: format!("e{entry}"),
            request_id: format!("r{entry}"),
            memory_bytes: need.memory_bytes,
            cores: need.cores,
            disk_bytes: need.disk_bytes,
            protected: true,
        });
        room
    }

    /// `room` also listing a standing hold for entry `entry` that its figures
    /// are not net of: a junior hold, as the machine announces it.
    fn also_holding(mut room: AnnouncedRoom, entry: usize, need: &Need) -> AnnouncedRoom {
        room.holds.push(HeadroomRoomHold {
            entry_id: format!("e{entry}"),
            request_id: format!("r{entry}"),
            memory_bytes: need.memory_bytes,
            cores: need.cores,
            disk_bytes: need.disk_bytes,
            protected: false,
        });
        room
    }

    /// The room a machine holds for an entry is the entry's: offered there,
    /// it is judged with its own hold given back, as the machine's claim
    /// sets the hold aside, and nobody else is (the cairn/7339 deadlock).
    #[test]
    fn an_entry_is_offered_into_its_own_hold() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let held = need(8, 40);
        dispatcher.enqueue(waiting(0, &["m"], &need(1, 30)), 0, &mut yes());
        dispatcher.enqueue(waiting(1, &["m"], &held), 0, &mut yes());
        let effects =
            dispatcher.set_room("m", 1, 1, holding(room(32, 64), 1, &held), 0, &mut yes());
        let assigned: Vec<_> = effects
            .assigned
            .iter()
            .map(|a| a.entry_id.as_str())
            .collect();
        assert_eq!(assigned, vec!["e1"], "24 GiB is left beside the hold");
        assert!(dispatcher.stranded(0).is_empty());
        let (_, announced, left) = dispatcher.room("m").unwrap();
        assert!(left.holds.is_empty(), "its claim consumes the hold");
        assert_eq!(left.memory, announced.memory);
    }

    /// An entitled entry that has waited longer than the entry a machine
    /// protects room for passes that hold where the drained room fits it,
    /// and its offer carries the authorization the machine judges that by.
    #[test]
    fn a_senior_entry_passes_a_junior_hold() {
        let now = 6 * HOUR;
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let mut busy = room(32, 64);
        busy.cores.committed = 32;
        dispatcher.set_room("m", 1, 1, busy, now, &mut yes());
        let each = need(8, 40);
        for id in [0, 5] {
            let effects = dispatcher.enqueue(waiting(id, &["m"], &each), now, &mut yes());
            assert!(
                effects.assigned[0].reserve
                    && effects.assigned[0].authorized_from_unix_ms.is_some()
            );
            dispatcher.decline(&format!("e{id}"), "m", 1, now, &mut yes());
        }
        // The machine holds both, protecting e5's.
        let both = also_holding(holding(room(32, 64), 5, &each), 0, &each);
        let effects = dispatcher.set_room("m", 1, 2, both, now, &mut yes());
        assert_eq!(effects.assigned.len(), 1);
        let offer = &effects.assigned[0];
        assert_eq!(offer.entry_id, "e0", "e0 has waited longer than e5");
        assert!(!offer.reserve && offer.authorized_from_unix_ms.is_some());
        assert!(dispatcher.stranded(now).is_empty());

        // Not yet entitled, the same entry waits behind the hold.
        let mut early = Dispatcher::default();
        early.attach("m", 1);
        early.enqueue(waiting(5, &["m"], &each), 0, &mut yes());
        early.decline("e5", "m", 1, 0, &mut yes());
        early.enqueue(waiting(0, &["m"], &each), 0, &mut yes());
        let effects = early.set_room("m", 1, 1, holding(room(32, 64), 5, &each), 0, &mut yes());
        assert_eq!(effects, Effects::default());
        assert!(early.stranded(0).is_empty());
    }

    fn single_slot_busy() -> AnnouncedRoom {
        let mut occupied = busy(8, 64);
        occupied.compiling = 1;
        occupied
    }

    fn pinned_preview(now: u64, need: &Need) -> Waiting {
        let mut interactive = need.clone();
        interactive.interactive = true;
        let mut preview = waiting(9, &["m"], &interactive);
        preview.priority = CellPriority::AgentInteractive;
        preview.pinned_interactive_compile = Some("m".into());
        preview.may_spill = false;
        preview.queued_at_unix_ms = now;
        preview.reserve_from_unix_ms = preview.horizon_unix_ms;
        preview
    }

    #[test]
    fn pinned_preview_takes_the_first_admissible_compile_vacancy() {
        let now = HOUR;
        let mut each = need(8, 16);
        each.compile = true;
        for (priority, seat) in [
            (CellPriority::ReviewCheck, Seat::Ordinary),
            (CellPriority::WriteCheck, Seat::Ordinary),
            (CellPriority::ReviewCheck, Seat::cadence(now + 100)),
            (CellPriority::ReviewCheck, Seat::cadence(now - 100)),
        ] {
            for exit in [None, Some(false), Some(true)] {
                let mut d = Dispatcher::default();
                d.attach("m", 1);
                d.set_room("m", 1, 1, single_slot_busy(), now, &mut yes());
                let mut check = waiting(0, &["m"], &each);
                check.priority = priority;
                check.seat = seat;
                check.reserve_from_unix_ms = now - 1;
                d.enqueue(check, now, &mut yes());
                d.decline("e0", "m", 1, now, &mut yes());
                d.set_room(
                    "m",
                    1,
                    2,
                    holding(single_slot_busy(), 0, &each),
                    now,
                    &mut yes(),
                );

                let mut preview = pinned_preview(now + 1, &each);
                if exit == Some(true) {
                    preview.horizon_unix_ms = now + 2;
                    preview.reserve_from_unix_ms = preview.horizon_unix_ms;
                }
                let joined = d.enqueue(preview, now + 1, &mut yes());
                assert_eq!(offered(&joined), ["e9"]);
                assert!(joined.assigned[0].reserve);
                assert_eq!(joined.assigned[0].authorized_from_unix_ms, Some(now + 1));
                d.decline("e9", "m", 2, now + 1, &mut yes());
                if let Some(expired) = exit {
                    let effects = if expired {
                        let effects = d.deadline_reached(now + 2, &mut yes());
                        assert_eq!(effects.expired, ["e9"]);
                        effects
                    } else {
                        d.withdraw("e9", now + 2, &mut yes())
                    };
                    for assignment in effects.assigned {
                        assert!(assignment.reserve);
                        d.decline(&assignment.entry_id, "m", 2, now + 2, &mut yes());
                    }
                }
                let opened = d.set_room(
                    "m",
                    1,
                    3,
                    holding(room(8, 64), 0, &each),
                    now + 3,
                    &mut yes(),
                );
                let claims: Vec<_> = opened
                    .assigned
                    .iter()
                    .filter(|a| !a.reserve)
                    .map(|a| a.entry_id.as_str())
                    .collect();
                assert_eq!(claims, [if exit.is_some() { "e0" } else { "e9" }]);
            }
        }
    }

    #[test]
    fn incomplete_compile_contest_cannot_release_a_protected_hold() {
        let now = HOUR;
        let mut each = need(8, 16);
        each.compile = true;
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, single_slot_busy(), now, &mut yes());
        d.enqueue(pinned_preview(now, &each), now, &mut yes());
        d.decline("e9", "m", 1, now, &mut yes());
        d.set_room(
            "m",
            1,
            2,
            holding(single_slot_busy(), 9, &each),
            now + 1,
            &mut yes(),
        );

        let mut merge = waiting(1, &["m"], &each);
        merge.seat = Seat::MergeQueue { recovery: false };
        d.enqueue(merge, now + 1, &mut |_, _| false);
        d.entries
            .get_mut("e1")
            .unwrap()
            .waiting
            .candidates
            .remove("m");
        let index = d.eligible.get_mut("m").unwrap();
        index.insert("missing".into());
        index.insert("e1".into());

        for step in 0..4 {
            match step {
                1 => {
                    d.eligible.remove("m");
                }
                2 => {
                    d.machines.get_mut("m").unwrap().room = None;
                }
                3 => {
                    d.machines.remove("m");
                }
                _ => {}
            }
            let preview = &d.entries["e9"];
            assert!(!d.yields_to(preview, &d.entries["e1"], "m", now + 2));
            assert!(!d.precedence_waits(preview, "m", now + 2, &mut yes()));
            let effects = d.reconsider_compile_holds("m", now + 2, &mut yes());
            assert!(effects.assigned.is_empty());
            assert!(effects.released.is_empty());
        }
    }

    #[test]
    fn a_stale_preview_hold_cannot_jump_the_merge_lane() {
        let now = HOUR;
        let mut each = need(8, 16);
        each.compile = true;
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, single_slot_busy(), now, &mut yes());
        let preview = pinned_preview(now, &each);
        d.enqueue(preview, now, &mut yes());
        d.decline("e9", "m", 1, now, &mut yes());
        d.set_room(
            "m",
            1,
            2,
            holding(single_slot_busy(), 9, &each),
            now + 1,
            &mut yes(),
        );
        for (id, recovery) in [(1, false), (2, true)] {
            let mut merge = waiting(id, &["m"], &each);
            merge.seat = Seat::MergeQueue { recovery };
            merge.queued_at_unix_ms = now + 2;
            merge.reserve_from_unix_ms = now + 2;
            let joined = d.enqueue(merge, now + 2, &mut yes());
            if id == 1 {
                assert!(joined.released.iter().any(|(id, _, _)| id == "e9"));
            }
            if joined
                .assigned
                .iter()
                .any(|a| a.entry_id == format!("e{id}"))
            {
                d.decline(&format!("e{id}"), "m", 2, now + 2, &mut yes());
            }
        }
        let stale = d.set_room(
            "m",
            1,
            3,
            holding(room(8, 64), 9, &each),
            now + 3,
            &mut yes(),
        );
        for assignment in stale.assigned {
            assert!(assignment.reserve, "no claim before the stale hold clears");
            d.decline(&assignment.entry_id, "m", 3, now + 3, &mut yes());
        }
        let opened = d.set_room("m", 1, 4, room(8, 64), now + 4, &mut yes());
        assert_eq!(offered(&opened).first(), Some(&"e2"));
        assert!(!opened.assigned[0].reserve);
        for assignment in &opened.assigned[1..] {
            assert_eq!(assignment.entry_id, "e1");
            assert!(assignment.reserve);
            d.decline(&assignment.entry_id, "m", 4, now + 4, &mut yes());
        }
        let claimed = d.claimed("e2", "m", now + 4, &mut yes());
        for assignment in claimed.assigned {
            assert!(assignment.reserve);
            d.decline(&assignment.entry_id, "m", 4, now + 4, &mut yes());
        }
        let opened = d.set_room(
            "m",
            1,
            5,
            holding(room(8, 64), 1, &each),
            now + 5,
            &mut yes(),
        );
        assert_eq!(offered(&opened), ["e1"]);
    }

    #[test]
    fn only_a_hard_pin_on_a_single_slot_entitles_interactive_compile_headroom() {
        let now = HOUR;
        let mut each = need(8, 16);
        each.compile = true;
        for (pin, cores) in [("hard", 8), ("hard", 16), ("none", 8), ("warm", 8)] {
            let mut d = Dispatcher::default();
            d.attach("m", 1);
            let mut occupied = busy(cores, 64);
            occupied.compiling = occupied.slots.slots;
            d.set_room("m", 1, 1, occupied, now, &mut yes());
            let mut preview = pinned_preview(now, &each);
            if pin != "hard" {
                preview.pinned_interactive_compile = None;
                preview.may_spill = pin == "none";
                if pin == "warm" {
                    preview.warm_home = Some("m".into());
                }
            }
            let local = preview.candidates["m"].clone();
            let joined = d.enqueue(preview, now, &mut yes());
            assert_eq!(
                joined.assigned.len(),
                usize::from(pin == "hard" && cores == 8)
            );
            assert!(joined.assigned.iter().all(|a| a.reserve));
            d.attach("peer", 1);
            assert!(d
                .set_room("peer", 1, 1, room(8, 64), now + 1, &mut yes())
                .assigned
                .is_empty());
            if pin == "none" {
                let widened = d.set_candidates(
                    "e9",
                    HashMap::from([("m".into(), local.clone()), ("peer".into(), local)]),
                    now + 2,
                    &mut yes(),
                );
                assert_eq!(assigned_to(&widened), [("e9", "peer")]);
                assert!(!widened.assigned[0].reserve);
            }
        }
    }

    const MINUTE: u64 = 60_000;

    /// A main-cadence lane before its freshness ceiling waits behind branch
    /// review for freed room, though it queued first, and holds no room while
    /// it yields: the review is entitled to hold room, it is not, and its
    /// ceiling is the deadline that promotes it (tenet 1502).
    #[test]
    fn a_fresh_cadence_lane_yields_room_to_a_waiting_review_check() {
        let now = HOUR;
        let each = need(16, 40);
        let fresh = || {
            let mut cadence = waiting(0, &["a"], &each);
            cadence.seat = Seat::cadence(now + 5 * MINUTE);
            cadence.reserve_from_unix_ms = now + 5 * MINUTE;
            cadence
        };

        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        assert_eq!(d.enqueue(fresh(), now, &mut yes()), Effects::default());
        assert_eq!(
            d.enqueue(waiting(1, &["a"], &each), now, &mut yes()),
            Effects::default()
        );
        let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
        assert_eq!(offered(&freed), ["e1"], "the review goes first");
        assert!(d.stranded(now).is_empty());

        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        assert_eq!(d.enqueue(fresh(), now, &mut yes()), Effects::default());
        let mut review = waiting(1, &["a"], &each);
        review.reserve_from_unix_ms = now;
        let joined = d.enqueue(review, now, &mut yes());
        assert_eq!(assigned_to(&joined), [("e1", "a")]);
        assert!(joined.assigned[0].reserve);
        d.decline("e1", "a", 1, now, &mut yes());
        assert_eq!(d.reserved_on("e1"), Some("a"));
        assert_eq!(d.reserved_on("e0"), None);
        assert!(!d.entitled_waiting().contains_key("e0"));
        d.deadline_reached(now + FIRST_ROOM_PREFERENCE_MS, &mut yes());
        assert_eq!(d.next_deadline(), Some(now + 5 * MINUTE));
        assert!(d.stranded(now + FIRST_ROOM_PREFERENCE_MS).is_empty());
    }

    /// Past its ceiling a main-cadence lane is entitled and holds room at
    /// once, and takes the freed room ahead of review work, both younger and
    /// older. A lane with no complete row stands from the moment it queues.
    #[test]
    fn a_cadence_lane_past_its_ceiling_stands_ahead_of_new_review_checks() {
        let now = HOUR;
        let ceiling = now + 5 * MINUTE;
        let each = need(16, 40);
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        let mut older = waiting(2, &["a"], &each);
        older.queued_at_unix_ms = 0;
        d.enqueue(older, now, &mut yes());
        let mut cadence = waiting(0, &["a"], &each);
        cadence.seat = Seat::cadence(ceiling);
        cadence.reserve_from_unix_ms = ceiling;
        assert_eq!(d.enqueue(cadence, now, &mut yes()), Effects::default());
        d.enqueue(waiting(1, &["a"], &each), now, &mut yes());

        let promoted = d.deadline_reached(ceiling, &mut yes());
        assert_eq!(assigned_to(&promoted), [("e0", "a")]);
        assert!(promoted.assigned[0].reserve);
        d.decline("e0", "a", 1, ceiling, &mut yes());
        let freed = d.set_room(
            "a",
            1,
            2,
            holding(room(32, 64), 0, &each),
            ceiling,
            &mut yes(),
        );
        assert_eq!(offered(&freed), ["e0"]);
        assert!(d.stranded(ceiling).is_empty());

        // A lane with no complete row stands from the moment it queues.
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        let mut older = waiting(2, &["a"], &each);
        older.queued_at_unix_ms = 0;
        d.enqueue(older, now, &mut yes());
        let mut stood = waiting(0, &["a"], &each);
        stood.seat = Seat::cadence(now);
        stood.reserve_from_unix_ms = now;
        let joined = d.enqueue(stood, now, &mut yes());
        assert_eq!(assigned_to(&joined), [("e0", "a")], "it holds room at once");
        assert!(joined.assigned[0].reserve);
        d.decline("e0", "a", 1, now, &mut yes());
        let freed = d.set_room("a", 1, 2, holding(room(32, 64), 0, &each), now, &mut yes());
        assert_eq!(offered(&freed), ["e0"]);
        assert!(d.stranded(now).is_empty());
    }

    /// A deliberate one-off run waits behind a review check that queued after
    /// it, though aging gives both the same priority and the executor's own
    /// order would put it first: the seat decides. Lifted out of the deferred
    /// seat, it goes first again.
    #[test]
    fn a_manual_request_waits_behind_review_even_after_aging() {
        let now = 60_000;
        let each = need(16, 40);
        let mut manual = waiting(0, &["a"], &each);
        manual.seat = Seat::Deferred;
        manual.queued_at_unix_ms = 0;
        let mut review = waiting(1, &["a"], &each);
        review.queued_at_unix_ms = 20_000;
        let (manual_rank, review_rank) = (manual.rank(now), review.rank(now));
        assert_eq!(manual_rank.1 .0, review_rank.1 .0, "aged to one priority");
        assert!(manual_rank.1 > review_rank.1, "the executor's order");
        assert!(manual_rank < review_rank, "the seat's");

        for lifted in [false, true] {
            let mut d = Dispatcher::default();
            d.attach("a", 1);
            d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
            d.enqueue(manual.clone(), now, &mut yes());
            d.enqueue(review.clone(), now, &mut yes());
            if lifted {
                d.set_seat("e0", Seat::Ordinary, now, &mut yes());
            }
            let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
            assert_eq!(offered(&freed), [if lifted { "e0" } else { "e1" }]);
            assert!(d.stranded(now).is_empty());
        }
    }

    /// A merge-queue lane takes freed room before an older, aged review entry
    /// and before a main-cadence lane past its ceiling, whatever their age.
    #[test]
    fn a_merge_queue_lane_goes_before_aged_review_and_a_standing_cadence_lane() {
        let now = 60_000;
        let each = need(16, 40);
        let mut review = waiting(0, &["a"], &each);
        review.queued_at_unix_ms = 0;
        let mut cadence = waiting(1, &["a"], &each);
        cadence.seat = Seat::cadence(0);
        cadence.queued_at_unix_ms = 1_000;
        let mut merge = waiting(2, &["a"], &each);
        merge.seat = Seat::MergeQueue { recovery: false };
        merge.queued_at_unix_ms = 50_000;
        assert!(merge.rank(now) > cadence.rank(now));
        assert!(cadence.rank(now) > review.rank(now));

        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        for entry in [review, cadence, merge] {
            d.enqueue(entry, now, &mut yes());
        }
        let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
        assert_eq!(offered(&freed), ["e2"]);
    }

    #[test]
    fn interactive_other_passes_waiting_merge_queue_headroom() {
        let now = 60_000;
        let batch = Need {
            compile: true,
            unclassified: false,
            exclusive: true,
            stated: true,
            companion_group: Some(7),
            ..need(8, 40)
        };
        let mut merge = waiting(0, &["a"], &batch);
        merge.seat = Seat::MergeQueue { recovery: false };
        merge.reserve_from_unix_ms = 0;
        assert_eq!(merge.seat.entitled_from(), Some(0));

        let mut d = Dispatcher::default();
        d.attach("a", 1);
        let mut full = busy(8, 64);
        full.compiling = full.slots.slots;
        full.memory.as_mut().unwrap().owed_bytes = 24 * GIB;
        d.set_room("a", 1, 1, full.clone(), now, &mut yes());
        let reserved = d.enqueue(merge, now, &mut yes());
        assert_eq!(offered(&reserved), ["e0"]);
        assert!(reserved.assigned[0].reserve);
        d.decline("e0", "a", 1, now, &mut yes());
        let held = holding(full, 0, &batch);
        assert_eq!(held.memory.unwrap().free_bytes(), 0);
        let updated = d.set_room("a", 1, 2, held, now, &mut yes());
        assert!(updated.assigned.iter().all(|assignment| assignment.reserve));
        assert!(d.waiting_on("a").iter().any(|(id, _)| id == "e0"));

        let interactive = Need {
            interactive: true,
            stated: true,
            ..need(1, 1)
        };
        let mut agent = waiting(1, &["a"], &interactive);
        agent.priority = CellPriority::AgentInteractive;
        let assigned = d.enqueue(agent, now, &mut yes());
        assert_eq!(offered(&assigned), ["e1"]);
        assert!(!assigned.assigned[0].reserve);
    }

    #[test]
    fn batch_claims_the_first_vacancy_before_outside_compile_work() {
        let now = 60_000;
        let outside = Need {
            compile: true,
            unclassified: false,
            ..need(8, 40)
        };
        let batch = Need {
            exclusive: true,
            stated: true,
            companion_group: Some(7),
            ..outside.clone()
        };
        for outside_alone in [false, true] {
            let mut d = Dispatcher::default();
            d.attach("a", 1);
            let mut idle = room(32, 64);
            idle.slots = CompileSlots { slots: 4, width: 8 };
            let mut full = idle.clone();
            full.compiling = 4;
            full.cores.committed = 32;
            if outside_alone {
                full = idle.admitting(&Need {
                    companion_group: None,
                    ..batch.clone()
                });
            }
            d.set_room("a", 1, 1, full.clone(), now, &mut yes());

            let mut cadence = waiting(1, &["a"], &outside);
            cadence.seat = Seat::cadence(0);
            cadence.reserve_from_unix_ms = 0;
            let hold = d.enqueue(cadence, now, &mut yes());
            assert_eq!(offered(&hold), ["e1"]);
            assert!(hold.assigned[0].reserve);
            d.decline("e1", "a", 1, now, &mut yes());
            d.set_room("a", 1, 2, holding(full, 1, &outside), now, &mut yes());
            let mut agent = waiting(0, &["a"], &outside);
            agent.priority = CellPriority::AgentInteractive;
            d.enqueue(agent, now, &mut yes());

            let mut merge = waiting(2, &["a"], &batch);
            merge.seat = Seat::MergeQueue { recovery: false };
            merge.reserve_from_unix_ms = 0;
            let joined = d.enqueue(merge, now, &mut yes());
            assert_eq!(joined.released, [("e1".into(), "a".into(), 1)]);
            assert_eq!(offered(&joined), ["e2"]);
            assert!(joined.assigned[0].reserve);
            d.decline("e2", "a", 2, now, &mut yes());

            let mut vacancy = idle.clone();
            if !outside_alone {
                vacancy.compiling = 3;
                vacancy.cores.committed = 24;
            }
            let first = d.set_room(
                "a",
                1,
                3,
                holding(vacancy.clone(), 2, &batch),
                now,
                &mut yes(),
            );
            assert_eq!(offered(&first), ["e2"]);
            assert!(!first.assigned[0].reserve);
            assert!(offered(&d.claimed("e2", "a", now, &mut yes())).is_empty());

            let claimed = vacancy.admitting(&batch);
            let draining = idle.admitting(&batch);
            for (seq, occupied) in [(4, claimed), (5, draining)] {
                assert!(fits(&occupied, &outside).is_err());
                let effects = d.set_room("a", 1, seq, occupied, now, &mut yes());
                for assignment in effects.assigned {
                    assert!(
                        assignment.reserve,
                        "outside work cannot refill the batch host"
                    );
                    d.decline(&assignment.entry_id, "a", seq, now, &mut yes());
                }
            }

            let mut companion = waiting(
                3,
                &["a"],
                &Need {
                    memory_bytes: 8 * GIB,
                    budget_memory_bytes: 8 * GIB,
                    ..batch.clone()
                },
            );
            companion.seat = Seat::MergeQueue { recovery: false };
            assert_eq!(offered(&d.enqueue(companion, now, &mut yes())), ["e3"]);
            assert!(offered(&d.claimed("e3", "a", now, &mut yes())).is_empty());
            assert!(d.offered_on("a").is_empty());
        }
    }

    /// Yielding never strands idle room: a lone one-off run is offered at
    /// once, and one backfills room too small for the review ahead of it.
    #[test]
    fn a_manual_request_admits_at_once_when_nothing_higher_waits() {
        let now = HOUR;
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, room(32, 64), now, &mut yes());
        let mut manual = waiting(0, &["a"], &need(16, 40));
        manual.seat = Seat::Deferred;
        assert_eq!(
            assigned_to(&d.enqueue(manual, now, &mut yes())),
            [("e0", "a")]
        );

        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(waiting(1, &["a"], &need(16, 40)), now, &mut yes());
        let mut small = waiting(0, &["a"], &need(4, 8));
        small.seat = Seat::Deferred;
        d.enqueue(small, now, &mut yes());
        let mut partly = room(32, 64);
        partly.cores.committed = 24;
        let freed = d.set_room("a", 1, 2, partly, now, &mut yes());
        assert_eq!(offered(&freed), ["e0"]);
        assert!(d.stranded(now).is_empty());
    }

    /// A one-off run's hold gives way to a review check that may run on the
    /// machine, so every hold a review waits behind is ordinary or standing
    /// work, judged by the executor's own seniority rule. Nor does a one-off
    /// run take a hold where a review waits; it still holds room elsewhere.
    #[test]
    fn a_turned_away_merge_joiner_releases_a_yielding_hold_without_a_preview() {
        let now = 6 * HOUR;
        let each = need(16, 40);
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        let mut manual = waiting(0, &["a"], &each);
        manual.seat = Seat::Deferred;
        assert!(d.enqueue(manual, now, &mut yes()).assigned[0].reserve);
        d.decline("e0", "a", 1, now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("a"));

        let mut merge = waiting(1, &["a"], &each);
        merge.seat = Seat::MergeQueue { recovery: false };
        let joined = d.enqueue(merge, now + 1, &mut |id, _| id != "e1");
        assert_eq!(joined.released, [("e0".to_string(), "a".to_string(), 1)]);
        assert_eq!(d.reserved_on("e0"), None);
        let opened = d.set_room("a", 1, 2, room(32, 64), now + 2, &mut yes());
        assert_eq!(offered(&opened).first(), Some(&"e1"));
        assert!(!opened.assigned[0].reserve);
    }

    #[test]
    fn a_manual_hold_gives_way_to_a_review_check() {
        let now = 6 * HOUR;
        let each = need(16, 40);
        let manual = || {
            let mut manual = waiting(0, &["a", "b"], &each);
            manual.seat = Seat::Deferred;
            manual
        };
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        let mut alone = manual();
        alone.candidates.remove("b");
        let joined = d.enqueue(alone, now, &mut yes());
        assert_eq!(assigned_to(&joined), [("e0", "a")]);
        assert!(joined.assigned[0].reserve);
        d.decline("e0", "a", 1, now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("a"));
        let review = d.enqueue(waiting(1, &["a"], &each), now, &mut yes());
        assert_eq!(review.released, [("e0".to_string(), "a".to_string(), 1)]);
        assert_eq!(assigned_to(&review), [("e1", "a")]);
        assert_eq!(d.reserved_on("e0"), None);
        d.decline("e1", "a", 1, now, &mut yes());
        assert!(d.stranded(now).is_empty());

        let mut d = Dispatcher::default();
        for machine in ["a", "b"] {
            d.attach(machine, 1);
            d.set_room(machine, 1, 1, busy(32, 64), now, &mut yes());
        }
        let mut review = waiting(1, &["a"], &each);
        review.reserve_from_unix_ms = now;
        d.enqueue(review, now, &mut yes());
        d.decline("e1", "a", 1, now, &mut yes());
        let joined = d.enqueue(manual(), now, &mut yes());
        assert_eq!(assigned_to(&joined), [("e0", "b")], "never on a");
        d.decline("e0", "b", 1, now, &mut yes());
        assert!(d.stranded(now).is_empty());
    }

    #[test]
    fn a_promoted_request_can_hold_and_runs_in_executor_order_with_review() {
        let now = 6 * HOUR;
        let big = need(16, 40);
        let mut exploratory = waiting(0, &["a"], &need(4, 8));
        exploratory.seat = Seat::Deferred;
        let promoted = waiting(1, &["a"], &big);
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        assert!(d.enqueue(exploratory.clone(), now, &mut yes()).assigned[0].reserve);
        d.decline("e0", "a", 1, now, &mut yes());

        let effects = d.enqueue(promoted.clone(), now, &mut yes());
        assert_eq!(effects.released, [("e0".into(), "a".into(), 1)]);
        assert_eq!(assigned_to(&effects), [("e1", "a")]);
        assert!(effects.assigned[0].reserve);
        d.decline("e1", "a", 1, now, &mut yes());
        let mut small_room = room(32, 64);
        small_room.cores.committed = 24;
        let partial = d.set_room("a", 1, 2, small_room, now, &mut yes());
        assert_eq!(offered(&partial), ["e0"]);

        for review_is_older in [false, true] {
            let now = HOUR;
            let mut d = Dispatcher::default();
            d.attach("a", 1);
            d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
            d.enqueue(exploratory.clone(), now, &mut yes());
            d.enqueue(promoted.clone(), now, &mut yes());
            let mut review = waiting(2, &["a"], &big);
            if review_is_older {
                review.queued_at_unix_ms = 0;
            }
            d.enqueue(review, now, &mut yes());
            let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
            assert_eq!(
                offered(&freed).first(),
                Some(&if review_is_older { "e2" } else { "e1" })
            );
        }
    }

    /// A refusal stands while the machine announces the figures it was given
    /// under: a frame repeating them moves the seq, yet neither the walk nor
    /// an entry's own deadline asks again, and nothing calls it superseded.
    /// New figures supersede it.
    #[test]
    fn a_refusal_stands_until_the_figures_it_was_given_under_change() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        dispatcher.set_room("m", 1, 1, room(32, 64), 0, &mut yes());
        let effects = dispatcher.enqueue(waiting(0, &["m"], &need(1, 8)), 0, &mut yes());
        assert_eq!(effects.assigned.len(), 1);
        dispatcher.decline("e0", "m", 1, 0, &mut yes());

        let effects = dispatcher.set_room("m", 1, 2, room(32, 64), 0, &mut yes());
        assert_eq!(effects, Effects::default());
        assert!(dispatcher.refusal_stands("e0", "m"));
        let effects = dispatcher.deadline_reached(5 * HOUR, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert!(dispatcher.stranded(5 * HOUR).is_empty());

        let effects = dispatcher.set_room("m", 1, 3, room(32, 48), 5 * HOUR, &mut yes());
        assert!(!dispatcher.refusal_stands("e0", "m"));
        assert_eq!(effects.assigned.len(), 1);
        assert_eq!(effects.assigned[0].seq, 3);
    }

    /// A refusal belongs to the process that gave it. An executor that
    /// restarts comes back on a new link and counts its room from 1 again, so
    /// a refusal its old process gave under room 6851 says nothing about the
    /// new one's room 1: the entry is offered there, and nothing calls the old
    /// refusal standing.
    #[test]
    fn a_restarted_machine_has_refused_nothing() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        dispatcher.set_room("m", 1, 6_851, room(32, 64), 0, &mut yes());
        let effects = dispatcher.enqueue(waiting(0, &["m"], &need(1, 8)), 0, &mut yes());
        assert_eq!(offered(&effects), vec!["e0"]);
        dispatcher.decline("e0", "m", 6_851, 0, &mut yes());
        assert!(dispatcher.refusal_stands("e0", "m"));

        dispatcher.detach("m", 1, 0, &mut yes());
        dispatcher.attach("m", 2);
        let effects = dispatcher.set_room("m", 2, 1, room(32, 64), 0, &mut yes());
        assert!(!dispatcher.refusal_stands("e0", "m"));
        assert_eq!(offered(&effects), vec!["e0"], "the new process is asked");
        assert!(dispatcher.stranded(0).is_empty());
    }

    /// An idle machine that refuses one entry for a reason of the entry's own
    /// (one its room does not show) gives the entry's share back: the next
    /// entry that fits is offered, and claimed, with no new announcement
    /// (cairn/7339 comment 11). A claim resets the count of refusals, so the
    /// refusal after it gives its share back too.
    #[test]
    fn an_idle_machine_refusing_one_entry_is_offered_the_next_that_fits() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let each = need(8, 8);
        for id in 0..4 {
            dispatcher.enqueue(waiting(id, &["m"], &each), 0, &mut yes());
        }
        let effects = dispatcher.set_room("m", 1, 1, room(16, 64), 0, &mut yes());
        assert_eq!(offered(&effects), vec!["e0", "e1"]);
        let effects = dispatcher.decline("e0", "m", 1, 0, &mut yes());
        assert_eq!(offered(&effects), vec!["e2"], "e0's share goes to e2");
        assert_eq!(
            dispatcher.claimed("e2", "m", 0, &mut yes()),
            Effects::default()
        );
        assert!(dispatcher.stranded(0).is_empty());
        let effects = dispatcher.decline("e1", "m", 1, 0, &mut yes());
        assert_eq!(
            offered(&effects),
            vec!["e3"],
            "the claim between the refusals reset their count"
        );
        assert!(dispatcher.stranded(0).is_empty());
    }

    /// An entitled entry that no machine could hold even drained when its
    /// entitlement arrived (a brake stood) asks for headroom as soon as a
    /// machine it may run on announces figures that could hold it, rather
    /// than waiting for an unrelated event while younger work takes the room
    /// that machine frees (tenet 1444).
    #[test]
    fn an_entitled_entry_asks_for_headroom_when_a_brake_lifts() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let mut busy = room(32, 128);
        busy.cores.committed = 32;
        let mut braked = busy.clone();
        braked.closures.push(RoomClosure {
            scope: RoomScope::NonInteractive,
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
            conditions: Vec::new(),
        });
        dispatcher.set_room("m", 1, 1, braked, 0, &mut yes());
        dispatcher.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
        let effects = dispatcher.deadline_reached(5 * HOUR, &mut yes());
        assert_eq!(
            effects,
            Effects::default(),
            "the brake leaves no room to hold"
        );

        let effects = dispatcher.set_room("m", 1, 2, busy, 5 * HOUR, &mut yes());
        assert_eq!(offered(&effects), vec!["e0"]);
        assert!(effects.assigned[0].reserve, "{effects:?}");
        assert_eq!(dispatcher.reserved_on("e0"), Some("m"));
    }

    /// What is parked against a braked machine reads back as waiting there,
    /// with the closure that holds it; an offered entry is not waiting.
    #[test]
    fn a_braked_machine_names_what_waits_on_it_and_why() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let mut braked = room(32, 128);
        braked.closures.push(RoomClosure {
            scope: RoomScope::NonInteractive,
            reason: DeclineReason::Pressure,
            detail: Some("cpu 94%".into()),
            disk: None,
            conditions: Vec::new(),
        });
        braked.cores.committed = 32;
        dispatcher.set_room("m", 1, 1, braked, 0, &mut yes());
        dispatcher.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
        let waiting: Vec<String> = dispatcher
            .waiting_on("m")
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(waiting, vec!["e0".to_string()]);
        let holds = dispatcher.holds_on("e0", "m");
        assert_eq!(holds.len(), 1);
        assert_eq!(holds[0].reason, DeclineReason::Pressure);
        assert_eq!(dispatcher.holds_of("e0"), vec![("m".to_string(), 1, holds)]);

        dispatcher.attach("n", 1);
        let offered = dispatcher.set_room("n", 1, 1, room(32, 128), 0, &mut yes());
        let mut placed = offered.assigned.iter().map(|a| a.entry_id.as_str());
        assert!(
            placed.all(|id| id != "e0") || dispatcher.waiting_on("m").is_empty(),
            "an offered entry is no longer waiting"
        );
    }

    /// A scoped closure holds only the work its scope covers: a compile brake
    /// is no cause of a plain request's wait for ordinary capacity, which
    /// waits on the same full machine with no closure of its own.
    #[test]
    fn a_scoped_closure_holds_only_the_work_it_covers() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let mut full = busy(32, 128);
        full.closures.push(RoomClosure {
            scope: RoomScope::NonInteractiveCompile,
            reason: DeclineReason::Pressure,
            detail: Some("compile brake".into()),
            disk: None,
            conditions: Vec::new(),
        });
        dispatcher.set_room("m", 1, 1, full, 0, &mut yes());
        let mut compile = need(8, 8);
        compile.compile = true;
        dispatcher.enqueue(waiting(0, &["m"], &compile), 0, &mut yes());
        dispatcher.enqueue(waiting(1, &["m"], &need(8, 8)), 0, &mut yes());
        assert_eq!(dispatcher.waiting_on("m").len(), 2);
        assert_eq!(
            dispatcher.holds_on("e0", "m").len(),
            1,
            "the compile is braked"
        );
        assert!(
            dispatcher.holds_on("e1", "m").is_empty(),
            "the plain request waits for capacity, not for the compile brake"
        );
    }

    /// An entitled entry that fits no room holds room on a machine chosen by
    /// fact: one holding no other entry's room before the alphabetically
    /// first one that does.
    #[test]
    fn headroom_goes_to_a_machine_holding_none_not_the_first_name() {
        let mut dispatcher = Dispatcher::default();
        for machine in ["bbs", "fedora"] {
            dispatcher.attach(machine, 1);
            let mut busy = room(32, 128);
            busy.cores.committed = 32;
            dispatcher.set_room(machine, 1, 1, busy, 0, &mut yes());
        }
        let mut first = waiting(0, &["bbs", "fedora"], &need(8, 16));
        first.seat = STOOD;
        first.reserve_from_unix_ms = 0;
        let mut second = waiting(1, &["bbs", "fedora"], &need(8, 16));
        second.seat = STOOD;
        second.reserve_from_unix_ms = 0;
        let a = dispatcher.enqueue(first, 0, &mut yes());
        assert_eq!(a.assigned[0].executor_id, "bbs");
        assert!(a.assigned[0].reserve);
        dispatcher.decline("e0", "bbs", 1, 0, &mut yes());
        let b = dispatcher.enqueue(second, 0, &mut yes());
        assert_eq!(b.assigned[0].executor_id, "fedora", "one hold per machine");
    }

    #[test]
    fn a_horizon_expires_its_entry_and_an_entitlement_reserves() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        let mut busy = room(32, 128);
        busy.cores.committed = 32;
        dispatcher.set_room("m", 1, 1, busy, 0, &mut yes());
        dispatcher.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
        assert_eq!(dispatcher.next_deadline(), Some(FIRST_ROOM_PREFERENCE_MS));
        assert!(dispatcher
            .deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes())
            .assigned
            .is_empty());
        assert_eq!(dispatcher.next_deadline(), Some(5 * HOUR));
        let effects = dispatcher.deadline_reached(5 * HOUR, &mut yes());
        assert!(effects.assigned[0].reserve);
        dispatcher.decline("e0", "m", 1, 5 * HOUR, &mut yes());
        let effects = dispatcher.deadline_reached(10 * HOUR, &mut yes());
        assert_eq!(effects.expired, vec!["e0".to_string()]);
        assert_eq!(effects.released.len(), 1);
        assert!(!dispatcher.entries.contains_key("e0"));
    }

    const CLAMPED: HardKey = HardKey {
        deferred: false,
        unmeasured_capacity: None,
        clamped: true,
    };
    const DEFERRED: HardKey = HardKey {
        deferred: true,
        unmeasured_capacity: None,
        clamped: false,
    };

    fn unmeasured(gib: u64) -> HardKey {
        HardKey {
            unmeasured_capacity: Some(Some(gib * GIB)),
            ..HardKey::default()
        }
    }

    /// `w` with machine `machine`'s place on the hard key set to `key`.
    fn keyed(mut w: Waiting, machine: &str, key: HardKey) -> Waiting {
        w.candidates.get_mut(machine).unwrap().key = key;
        w
    }

    /// A room of `cores` cores, every one given out.
    fn busy(cores: u64, memory_gib: u64) -> AnnouncedRoom {
        let mut busy = room(cores, memory_gib);
        busy.cores.committed = cores;
        busy
    }

    fn assigned_to(effects: &Effects) -> Vec<(&str, &str)> {
        effects
            .assigned
            .iter()
            .map(|a| (a.entry_id.as_str(), a.executor_id.as_str()))
            .collect()
    }

    /// An entry pinned to `home` only for warmth (tenet 1395), with every
    /// machine in `machines` a candidate it may be released to.
    fn warm(id: usize, machines: &[&str], need: &Need, home: &str) -> Waiting {
        let mut w = waiting(id, machines, need);
        w.may_spill = false;
        w.warm_home = Some(home.into());
        w
    }

    fn released_to(effects: &Effects) -> Vec<(&str, &str)> {
        effects
            .unpinned
            .iter()
            .map(|u| (u.entry_id.as_str(), u.executor_id.as_str()))
            .collect()
    }

    /// Two attached machines, `a` the home, each announcing `rooms`.
    fn homes(a: AnnouncedRoom, b: AnnouncedRoom) -> Dispatcher {
        let mut d = Dispatcher::default();
        for (id, room) in [("a", a), ("b", b)] {
            d.attach(id, 1);
            d.set_room(id, 1, 1, room, 0, &mut yes());
        }
        d
    }

    #[test]
    fn a_warm_home_that_cannot_take_the_entry_releases_it_to_one_that_can() {
        // Room short on the home, room elsewhere: released at once, nothing
        // offered anywhere, and the entry has left the dispatcher.
        let mut d = homes(room(8, 4), room(8, 64));
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert_eq!(released_to(&effects), [("e0", "b")]);
        assert!(!effects.unpinned[0].home_clamped);
        assert!(effects.unpinned[0].home_need.is_some());
        assert!(!d.contains("e0"));
        assert!(d.stranded(0).is_empty());

        // A home that fits takes it, however much roomier the other is.
        let mut d = homes(room(8, 64), room(32, 256));
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
        assert_eq!(assigned_to(&effects), [("e0", "a")]);
        assert!(effects.unpinned.is_empty());

        // Nothing else fits either: it waits for its home, holding nothing
        // and released nowhere.
        let mut d = homes(room(8, 4), room(8, 4));
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
        assert!(effects.assigned.is_empty() && effects.unpinned.is_empty());
        assert!(d.contains("e0"));
        assert!(d.stranded(0).is_empty());
    }

    #[test]
    fn a_warm_home_too_small_for_the_measured_demand_releases_to_one_that_holds_it_whole() {
        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", CLAMPED);
        let effects = d.enqueue(entry, 0, &mut yes());
        assert_eq!(released_to(&effects), [("e0", "b")]);
        assert!(effects.unpinned[0].home_clamped);

        // Clamped everywhere: the home is still where it goes.
        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(
            keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", CLAMPED),
            "b",
            CLAMPED,
        );
        assert_eq!(assigned_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "a")]);
    }

    #[test]
    fn a_deferred_warm_home_releases_to_an_undeferred_peer_unless_deferral_is_everywhere() {
        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", DEFERRED);
        let effects = d.enqueue(entry, 0, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert_eq!(released_to(&effects), [("e0", "b")]);
        assert!(effects.unpinned[0].home_deferred);
        assert!(!effects.unpinned[0].home_clamped);

        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(
            keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", DEFERRED),
            "b",
            CLAMPED,
        );
        assert_eq!(released_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "b")]);

        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(
            keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", DEFERRED),
            "b",
            DEFERRED,
        );
        let effects = d.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&effects), [("e0", "a")]);
        assert!(effects.unpinned.is_empty());
    }

    #[test]
    fn a_turned_away_safer_peer_leaves_the_warm_home_ahead_of_equally_deferred_ones() {
        let mut d = Dispatcher::default();
        for (id, room) in [("a", room(8, 64)), ("b", room(8, 64)), ("c", room(8, 128))] {
            d.attach(id, 1);
            d.set_room(id, 1, 1, room, 0, &mut yes());
        }
        let entry = keyed(
            keyed(warm(0, &["a", "b", "c"], &need(1, 8), "a"), "a", DEFERRED),
            "c",
            DEFERRED,
        );
        let effects = d.enqueue(entry, 0, &mut refuses("b"));
        assert_eq!(assigned_to(&effects), [("e0", "a")], "{effects:?}");
        assert!(effects.unpinned.is_empty());
    }

    #[test]
    fn a_release_names_the_home_deferred_or_clamped_only_when_the_target_is_not() {
        let released = |home: HardKey, peer: HardKey| {
            let mut d = homes(room(8, 64), room(8, 64));
            let entry = keyed(
                keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", home),
                "b",
                peer,
            );
            let effects = d.enqueue(entry, 0, &mut refuses("a"));
            assert_eq!(released_to(&effects), [("e0", "b")]);
            let unpinned = &effects.unpinned[0];
            (unpinned.home_deferred, unpinned.home_clamped)
        };
        let both = HardKey {
            deferred: true,
            clamped: true,
            ..HardKey::default()
        };
        assert_eq!(released(DEFERRED, DEFERRED), (false, false));
        assert_eq!(released(CLAMPED, CLAMPED), (false, false));
        assert_eq!(released(CLAMPED, DEFERRED), (false, false));
        assert_eq!(released(both, CLAMPED), (true, false));
        assert_eq!(released(both, HardKey::default()), (true, true));
    }

    #[test]
    fn a_clamped_warm_home_keeps_its_entry_over_a_deferred_peer() {
        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(
            keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", CLAMPED),
            "b",
            DEFERRED,
        );
        let effects = d.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&effects), [("e0", "a")]);
        assert!(effects.unpinned.is_empty());
    }

    #[test]
    fn warmth_release_can_remove_the_next_ranked_entry_in_a_nested_walk() {
        let mut d = homes(room(8, 4), room(8, 4));
        let mut first = warm(0, &["a", "b"], &need(1, 40), "a");
        first.pinned_interactive_compile = Some("b".into());
        d.enqueue(first, 0, &mut yes());
        d.enqueue(warm(1, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
        let effects = d.set_room("b", 1, 2, room(8, 64), 1, &mut yes());
        assert_eq!(released_to(&effects), [("e1", "b"), ("e0", "b")]);
        assert!(effects.assigned.is_empty());
        assert!(!d.contains("e0") && !d.contains("e1"));
    }

    #[test]
    fn a_waiting_warm_entry_is_released_when_another_machine_frees_or_joins() {
        // Both full at enqueue; then the other machine frees room.
        let mut d = homes(room(8, 4), room(8, 4));
        d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
        let effects = d.set_room("b", 1, 2, room(8, 64), 1, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert_eq!(released_to(&effects), [("e0", "b")]);
        assert!(d.stranded(1).is_empty());

        // Both full at enqueue; then a third machine attaches with room and
        // the entry's candidates are figured again to include it.
        let mut d = homes(room(8, 4), room(8, 4));
        let entry = warm(0, &["a", "b"], &need(1, 40), "a");
        let joined = warm(0, &["a", "b", "c"], &need(1, 40), "a").candidates;
        d.enqueue(entry, 0, &mut yes());
        d.attach("c", 1);
        assert!(released_to(&d.set_room("c", 1, 1, room(8, 64), 1, &mut yes())).is_empty());
        let effects = d.set_candidates("e0", joined, 2, &mut yes());
        assert_eq!(released_to(&effects), [("e0", "c")]);
        assert!(d.stranded(2).is_empty());
    }

    #[test]
    fn a_warm_home_that_is_away_braked_turned_away_or_gone_releases_the_entry() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        // Away (drained, or emptied for an executor update).
        let mut d = homes(room(8, 64), room(8, 64));
        let mut entry = warm(0, &["a", "b"], &need(1, 8), "a");
        entry.candidates.get_mut("a").unwrap().away = true;
        assert_eq!(released_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "b")]);

        // Braked: its room is closed for pressure.
        let mut braked = room(8, 64);
        braked.closures.push(RoomClosure {
            scope: RoomScope::Everything,
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
            conditions: Vec::new(),
        });
        let mut d = homes(braked, room(8, 64));
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut yes());
        assert_eq!(released_to(&effects), [("e0", "b")]);

        // The last look turns the home away (a stale link, a lease).
        let mut d = homes(room(8, 64), room(8, 64));
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut refuses("a"));
        assert_eq!(released_to(&effects), [("e0", "b")]);

        // Gone: the home is not attached at all.
        let mut d = Dispatcher::default();
        d.attach("b", 1);
        d.set_room("b", 1, 1, room(8, 64), 0, &mut yes());
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut yes());
        assert_eq!(released_to(&effects), [("e0", "b")]);
    }

    /// Warmth gets no opening grace: a home attached but silent cannot take
    /// the entry on this pass, so fitting room elsewhere releases it at once.
    #[test]
    fn a_warm_home_that_has_not_spoken_releases_the_entry_on_the_first_pass() {
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.attach("b", 1);
        d.set_room("b", 1, 1, room(8, 64), 0, &mut yes());
        let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut yes());
        assert!(effects.assigned.is_empty(), "{effects:?}");
        assert_eq!(released_to(&effects), [("e0", "b")]);
        assert!(d.stranded(0).is_empty());
    }

    #[test]
    fn a_busy_warm_home_releases_compile_and_other_work_at_once() {
        for class in [CellCommandClass::Other, CellCommandClass::CargoTest] {
            let mut need = need(1, 8);
            need.compile = class.is_compile_class();
            let mut d = homes(busy(8, 64), room(8, 64));
            let effects = d.enqueue(warm(0, &["a", "b"], &need, "a"), 0, &mut yes());
            assert!(effects.assigned.is_empty(), "{class:?}: {effects:?}");
            assert_eq!(released_to(&effects), [("e0", "b")], "{class:?}");

            let mut d = homes(room(8, 64), room(8, 64));
            let effects = d.enqueue(warm(0, &["a", "b"], &need, "a"), 0, &mut yes());
            assert_eq!(assigned_to(&effects), [("e0", "a")], "{class:?}");
        }
    }

    #[test]
    fn a_warm_entry_holds_room_only_on_its_home() {
        // Entitled, and both machines busy but able to hold it once their
        // running work ends: room is held on the home, never elsewhere.
        let mut d = homes(busy(8, 64), busy(8, 64));
        let mut entry = warm(0, &["a", "b"], &need(1, 8), "a");
        entry.reserve_from_unix_ms = 0;
        let effects = d.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&effects), [("e0", "a")]);
        assert!(effects.assigned[0].reserve);
        assert!(effects.unpinned.is_empty());
    }

    #[test]
    fn parked_requests_take_fitting_room_instead_of_a_full_memory_preferred_machine() {
        let mut d = Dispatcher::default();
        for id in ["big", "small"] {
            d.attach(id, 1);
        }
        d.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
        d.set_room("small", 1, 1, busy(32, 64), 0, &mut yes());
        for id in 0..4 {
            let mut w = keyed(
                keyed(
                    waiting(id, &["big", "small"], &need(8, 8)),
                    "big",
                    unmeasured(120),
                ),
                "small",
                unmeasured(12),
            );
            w.reserve_from_unix_ms = 0;
            if id == 3 {
                w.seat = STOOD;
            }
            let offered = d.enqueue(w, 0, &mut yes());
            for offer in offered.assigned {
                d.decline(
                    &offer.entry_id,
                    &offer.executor_id,
                    offer.seq,
                    0,
                    &mut yes(),
                );
            }
        }
        for id in 0..4 {
            assert_eq!(d.reserved_on(&format!("e{id}")), Some("big"));
        }
        // Changed figures retire the refusals, and still carry the four
        // holds. The sticky reservations must not pin all four entries here
        // again.
        let held = (0..4).fold(busy(32, 120), |room, id| {
            also_holding(room, id, &need(8, 8))
        });
        d.set_room("big", 1, 2, held, 1, &mut yes());
        for id in 0..4 {
            assert_eq!(d.reserved_on(&format!("e{id}")), Some("big"));
        }
        let freed = d.set_room("small", 1, 2, room(32, 64), 1, &mut yes());
        assert_eq!(freed.assigned.len(), 4);
        assert_eq!(freed.assigned[0].entry_id, "e3");
        assert!(freed
            .assigned
            .iter()
            .all(|a| a.executor_id == "small" && !a.reserve));
        assert!(d.stranded(1).is_empty());
    }

    /// A full preferred host never strands fitting room on a lower-ranked host.
    #[test]
    fn a_disfavoured_machine_takes_fitting_room_while_the_better_machine_is_busy() {
        for key in [CLAMPED, DEFERRED] {
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("big", 1);
            dispatcher.attach("small", 1);
            dispatcher.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
            let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", key);
            let joined = dispatcher.enqueue(entry, 0, &mut yes());
            let announced = dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
            assert_eq!(
                (assigned_to(&joined), assigned_to(&announced)),
                (vec![], vec![("e0", "small")]),
                "{key:?}: fitting room wins over full capacity"
            );
            assert!(dispatcher.stranded(0).is_empty());
            let freed = dispatcher.set_room("big", 1, 2, room(32, 128), 0, &mut yes());
            assert!(freed.assigned.is_empty());
        }
    }

    /// Warmth orders machines only within one hard key: a warm machine that
    /// would clamp the work loses to a cold one that holds it.
    #[test]
    fn warmth_does_not_cross_a_hard_key() {
        let mut dispatcher = Dispatcher::default();
        for machine in ["big", "small"] {
            dispatcher.attach(machine, 1);
            dispatcher.set_room(machine, 1, 1, room(32, 128), 0, &mut yes());
        }
        let mut entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        entry.candidates.get_mut("small").unwrap().warm = true;
        let joined = dispatcher.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "big")]);
    }

    /// An entitled entry held off a disfavoured machine holds room on the
    /// better one, ahead of any preference for the less committed machine.
    #[test]
    fn a_held_off_entitled_entry_holds_room_on_the_better_machine() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
        let mut half = room(32, 128);
        half.cores.committed = 16;
        dispatcher.set_room("small", 1, 1, half, 0, &mut yes());
        let mut entry = keyed(
            waiting(0, &["big", "small"], &need(24, 8)),
            "small",
            CLAMPED,
        );
        entry.seat = STOOD;
        entry.reserve_from_unix_ms = 0;
        let joined = dispatcher.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "big")]);
        assert!(joined.assigned[0].reserve);
        assert_eq!(dispatcher.reserved_on("e0"), Some("big"));
    }

    /// A refusal releases a fitting alternative immediately.
    #[test]
    fn a_refusing_better_machine_does_not_hold_off_fitting_room() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
        dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
        let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        let joined = dispatcher.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "big")]);
        let declined = dispatcher.decline("e0", "big", 1, 0, &mut yes());
        assert_eq!(assigned_to(&declined), vec![("e0", "small")]);
        assert!(!declined.assigned[0].reserve);
        assert!(dispatcher.stranded(0).is_empty());
    }

    /// Pressure or insufficient capacity on one host does not idle another.
    #[test]
    fn a_braked_better_machine_and_a_too_small_one_do_not_hold_off_fitting_room() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        let mut braked = room(32, 128);
        braked.closures.push(RoomClosure {
            scope: RoomScope::NonInteractive,
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
            conditions: Vec::new(),
        });
        for (big, held_off) in [(braked, false), (room(32, 16), false)] {
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("big", 1);
            dispatcher.attach("small", 1);
            dispatcher.set_room("big", 1, 1, big, 0, &mut yes());
            dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
            let entry = keyed(
                waiting(0, &["big", "small"], &need(8, 40)),
                "small",
                CLAMPED,
            );
            let joined = dispatcher.enqueue(entry, 0, &mut yes());
            let expected = if held_off {
                vec![]
            } else {
                vec![("e0", "small")]
            };
            assert_eq!(assigned_to(&joined), expected, "held off: {held_off}");
            assert!(dispatcher.stranded(0).is_empty());
        }
    }

    /// An away host cannot promise to take work next.
    #[test]
    fn an_away_machine_never_holds_off_fitting_room() {
        for (key_big, key_small, held_off) in [
            (HardKey::default(), CLAMPED, false),
            (unmeasured(120), unmeasured(12), false),
        ] {
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("big", 1);
            dispatcher.attach("small", 1);
            dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
            dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
            let mut entry = keyed(
                keyed(waiting(0, &["big", "small"], &need(8, 8)), "big", key_big),
                "small",
                key_small,
            );
            entry.candidates.get_mut("big").unwrap().away = true;
            let joined = dispatcher.enqueue(entry, 0, &mut yes());
            let expected = if held_off {
                vec![]
            } else {
                vec![("e0", "small")]
            };
            assert_eq!(assigned_to(&joined), expected, "held off: {held_off}");
            assert!(dispatcher.stranded(0).is_empty());
        }
    }

    /// Opening-frame ordering gets a fixed five-second grace, not reserve-from.
    #[test]
    fn a_silent_better_machine_holds_off_disfavoured_work_only_for_the_opening_grace() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
        let clamped = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        let compile = keyed(
            keyed(
                waiting(1, &["big", "small"], &need(8, 8)),
                "big",
                unmeasured(120),
            ),
            "small",
            unmeasured(12),
        );
        let mut joined = dispatcher.enqueue(clamped, 0, &mut yes());
        joined.absorb(dispatcher.enqueue(compile, 0, &mut yes()));
        let next = keyed(waiting(2, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        joined.absorb(dispatcher.enqueue(next, 0, &mut yes()));
        assert_eq!(assigned_to(&joined), vec![("e1", "small"), ("e2", "small")]);
        assert!(dispatcher.stranded(0).is_empty());
        assert_eq!(
            dispatcher.first_room_wait("e0", "small", 1),
            Some((
                FIRST_ROOM_PREFERENCE_MS - 1,
                "memory capacity",
                FIRST_ROOM_PREFERENCE_MS
            ))
        );
        assert!(dispatcher
            .deadline_reached(FIRST_ROOM_PREFERENCE_MS - 1, &mut yes())
            .assigned
            .is_empty());
        let entitled = dispatcher.deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes());
        assert_eq!(assigned_to(&entitled), vec![("e0", "small")]);
    }

    /// Known absence is not an opening-frame race.
    #[test]
    fn an_away_better_machine_does_not_delay_clamped_or_deferred_work() {
        for key in [CLAMPED, DEFERRED] {
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("big", 1);
            dispatcher.attach("small", 1);
            dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
            dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
            let mut entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", key);
            entry.candidates.get_mut("big").unwrap().away = true;
            let joined = dispatcher.enqueue(entry, 0, &mut yes());
            assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
            assert!(!joined.assigned[0].reserve);
            assert_eq!(dispatcher.held_off_by("e0", "small", 0), None);
            assert!(dispatcher.stranded(5 * HOUR).is_empty());
        }
    }

    /// An `admit` that turns away every pair on `machine`.
    fn refuses(machine: &'static str) -> impl FnMut(&str, &str) -> bool {
        move |_, executor_id| executor_id != machine
    }

    /// Last-look refusal immediately releases fitting alternatives.
    #[test]
    fn a_better_machine_admit_turns_away_does_not_delay_fitting_work() {
        for (key_big, key_small, may_spill) in [
            (unmeasured(120), unmeasured(12), true),
            (HardKey::default(), CLAMPED, true),
            (HardKey::default(), DEFERRED, true),
            (HardKey::default(), CLAMPED, false),
        ] {
            let case = format!("{key_small:?}, may spill: {may_spill}");
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("big", 1);
            dispatcher.attach("small", 1);
            dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
            dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
            let mut entry = keyed(
                keyed(waiting(0, &["big", "small"], &need(8, 8)), "big", key_big),
                "small",
                key_small,
            );
            entry.may_spill = may_spill;
            let joined = dispatcher.enqueue(entry, 0, &mut refuses("big"));
            assert_eq!(assigned_to(&joined), vec![("e0", "small")], "{case}");
            assert!(dispatcher.stranded(0).is_empty(), "{case}");
        }
    }

    /// The better machine's first room fits, but `admit` turns the entry
    /// away there: the opening preference ends in the same walk.
    #[test]
    fn a_newly_announced_better_machine_admit_turns_away_goes_to_the_next_at_once() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
        let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        assert_eq!(dispatcher.enqueue(entry, 0, &mut yes()), Effects::default());
        let freed = dispatcher.set_room("big", 1, 2, room(32, 128), 0, &mut refuses("big"));
        assert_eq!(assigned_to(&freed), vec![("e0", "small")]);
        assert!(dispatcher.stranded(0).is_empty());
    }

    /// An entitled entry clamped on the machine behind a better one that
    /// `admit` keeps turning away holds room behind it, and keeps that hold
    /// across the better machine's beat (the runner's rewalk) and its new
    /// figures: each asks `admit` again, and while it still says no the
    /// better machine stays turned away, so it keeps nothing off the hold.
    /// Once `admit` takes it there, the entry moves its hold to it.
    #[test]
    fn a_hold_behind_a_better_machine_admit_still_turns_away_is_kept() {
        let now = 6 * HOUR;
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, busy(32, 128), now, &mut yes());
        dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
        let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        let joined = dispatcher.enqueue(entry, now, &mut refuses("big"));
        assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
        assert!(joined.assigned[0].reserve);
        // The machine keeps the hold standing and refuses the offer.
        let declined = dispatcher.decline("e0", "small", 1, now, &mut refuses("big"));
        assert_eq!(declined, Effects::default());
        assert_eq!(dispatcher.reserved_on("e0"), Some("small"));

        let beat = dispatcher.rewalk("big", now, &mut refuses("big"));
        assert_eq!(beat, Effects::default(), "the beat leaves the hold");
        assert_eq!(dispatcher.reserved_on("e0"), Some("small"));
        let figures = dispatcher.set_room("big", 1, 2, busy(32, 120), now, &mut refuses("big"));
        assert_eq!(figures, Effects::default(), "new figures leave the hold");
        assert_eq!(dispatcher.reserved_on("e0"), Some("small"));
        assert!(dispatcher.stranded(now).is_empty());

        let admitted = dispatcher.rewalk("big", now, &mut yes());
        assert_eq!(
            admitted.released,
            vec![("e0".to_string(), "small".to_string(), 1)]
        );
        assert_eq!(assigned_to(&admitted), vec![("e0", "big")]);
        assert!(admitted.assigned[0].reserve);
        assert!(dispatcher.stranded(now).is_empty());
    }

    /// A better machine whose new figures first make it able to hold the
    /// entry keeps it off the room held behind it only if `admit` would take
    /// the entry there: asked before the hold is given up, it turns the
    /// entry away, and the hold stays.
    #[test]
    fn a_hold_is_kept_from_a_newly_able_better_machine_admit_turns_away() {
        let now = 6 * HOUR;
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, busy(32, 4), now, &mut yes());
        dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
        let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        let joined = dispatcher.enqueue(entry, now, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
        assert!(joined.assigned[0].reserve);
        dispatcher.decline("e0", "small", 1, now, &mut yes());
        assert_eq!(dispatcher.reserved_on("e0"), Some("small"));

        let grown = dispatcher.set_room("big", 1, 2, busy(32, 128), now, &mut refuses("big"));
        assert_eq!(grown, Effects::default(), "the hold stays on small");
        assert_eq!(dispatcher.reserved_on("e0"), Some("small"));
        assert!(dispatcher.turned_away_stands("e0", "big"));
        assert!(dispatcher.stranded(now).is_empty());
    }

    /// The better machine that kept an entry off a fitting room, turned away
    /// by `admit` as the entry asks whether to keep its hold, keeps it off
    /// nothing more: the entry is placed on the room that fits, not held.
    #[test]
    fn an_entry_a_turned_away_machine_kept_off_a_fitting_room_is_placed_there() {
        let now = 6 * HOUR;
        let mut dispatcher = Dispatcher::default();
        for machine in ["big", "small", "mid"] {
            dispatcher.attach(machine, 1);
        }
        dispatcher.set_room("big", 1, 1, busy(32, 128), now, &mut yes());
        dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
        dispatcher.set_room("mid", 1, 1, room(32, 64), now, &mut yes());
        let all = keyed(
            keyed(
                waiting(0, &["big", "small", "mid"], &need(8, 8)),
                "small",
                CLAMPED,
            ),
            "mid",
            CLAMPED,
        );
        let mut first = all.clone();
        first.candidates.retain(|machine, _| machine == "small");
        let joined = dispatcher.enqueue(first, now, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
        dispatcher.decline("e0", "small", 1, now, &mut yes());
        assert_eq!(dispatcher.reserved_on("e0"), Some("small"));

        let moved = dispatcher.set_candidates("e0", all.candidates, now, &mut refuses("big"));
        assert_eq!(assigned_to(&moved), vec![("e0", "mid")]);
        assert!(!moved.assigned[0].reserve);
        assert_eq!(
            moved.released,
            vec![("e0".to_string(), "small".to_string(), 1)]
        );
        assert!(dispatcher.stranded(now).is_empty());
    }

    /// `admit`'s turning an entry away from a machine it may no longer run
    /// on is forgotten: nothing would ask `admit` there again, so if the
    /// machine becomes a candidate again the entry is judged there afresh.
    #[test]
    fn a_machine_an_entry_may_no_longer_run_on_forgets_turning_it_away() {
        let now = 6 * HOUR;
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, busy(32, 128), now, &mut yes());
        dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
        let both = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
        let mut small_only = both.candidates.clone();
        small_only.remove("big");
        let joined = dispatcher.enqueue(both.clone(), now, &mut refuses("big"));
        assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
        dispatcher.decline("e0", "small", 1, now, &mut refuses("big"));
        assert!(dispatcher.turned_away_stands("e0", "big"));

        dispatcher.set_candidates("e0", small_only, now, &mut yes());
        let back = dispatcher.set_candidates("e0", both.candidates, now, &mut yes());
        assert_eq!(assigned_to(&back), vec![("e0", "big")]);
        assert!(back.assigned[0].reserve);
        assert_eq!(
            back.released,
            vec![("e0".to_string(), "small".to_string(), 1)]
        );
        assert!(dispatcher.stranded(now).is_empty());
    }

    /// The runner can report one refusal twice: the machine's own Decline
    /// lands and places the entry elsewhere, and the offer's timeout, which
    /// read the offer as still out, reports it again. The second report
    /// changes nothing: the entry stays offered where the first placed it,
    /// nothing is offered twice, and the refusal still stands.
    #[test]
    fn a_decline_after_the_offer_already_ended_changes_nothing() {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("m", 1);
        dispatcher.attach("n", 1);
        dispatcher.set_room("m", 1, 1, room(32, 64), 0, &mut yes());
        dispatcher.set_room("n", 1, 1, room(16, 64), 0, &mut yes());
        let joined = dispatcher.enqueue(waiting(0, &["m", "n"], &need(8, 8)), 0, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "m")]);
        let declined = dispatcher.decline("e0", "m", 1, 0, &mut yes());
        assert_eq!(assigned_to(&declined), vec![("e0", "n")]);
        let (_, _, left) = dispatcher.room("n").unwrap();
        let left = left.clone();

        let timed_out = dispatcher.decline("e0", "m", 1, 0, &mut yes());
        assert_eq!(timed_out, Effects::default(), "offered to n once");
        assert_eq!(dispatcher.offered_on("n"), vec!["e0".to_string()]);
        assert_eq!(
            dispatcher.room("n").unwrap().2,
            &left,
            "n's share stays taken"
        );
        assert!(dispatcher.refusal_stands("e0", "m"));
        assert!(dispatcher.stranded(0).is_empty());

        // The same order with nowhere else to go: the entry waits, refused.
        let mut alone = Dispatcher::default();
        alone.attach("m", 1);
        alone.set_room("m", 1, 1, room(32, 64), 0, &mut yes());
        alone.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
        assert_eq!(
            alone.decline("e0", "m", 1, 0, &mut yes()),
            Effects::default()
        );
        assert_eq!(
            alone.decline("e0", "m", 1, 0, &mut yes()),
            Effects::default()
        );
        assert!(alone.refusal_stands("e0", "m"));
        assert!(alone.stranded(0).is_empty());
    }

    /// A candidate with a random place on the hard key: deferred, clamped or
    /// neither, and for an unmeasured `compile` a random single-process
    /// capacity; now and then away for an update.
    fn random_candidate(rng: &mut rand::rngs::StdRng, compile: bool, need: Need) -> Candidate {
        Candidate {
            need,
            warm: rng.gen_bool(0.3),
            preference: Preference {
                restart_demoted: rng.gen_bool(0.3),
                role_affinity: rng.gen_bool(0.3),
                scratch_holder: false,
            },
            key: HardKey {
                deferred: rng.gen_bool(0.2),
                unmeasured_capacity: compile
                    .then(|| rng.gen_bool(0.9).then(|| rng.gen_range(1..4) * 16 * GIB)),
                clamped: rng.gen_bool(0.2),
            },
            away: rng.gen_bool(0.1),
            idle_fallback: Default::default(),
            hosted: None,
        }
    }

    #[test]
    fn a_silent_better_machine_blocks_a_clamped_candidate_but_not_an_unclamped_one() {
        for reserve in [false, true] {
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("a", 1);
            let a = if reserve { busy(17, 84) } else { room(17, 84) };
            dispatcher.set_room("a", 1, 1, a, 0, &mut yes());
            let mut w = waiting(0, &["a"], &need(3, 31));
            w.seat = STOOD;
            w.reserve_from_unix_ms = 0;
            w.candidates.get_mut("a").unwrap().key = HardKey {
                unmeasured_capacity: Some(Some(48 * GIB)),
                clamped: true,
                ..HardKey::default()
            };
            dispatcher.enqueue(w.clone(), 0, &mut refuses("a"));
            assert!(dispatcher.turned_away_stands("e0", "a"));

            dispatcher.attach("d", 1);
            dispatcher.attach("b", 1);
            let b = if reserve { busy(21, 33) } else { room(21, 33) };
            dispatcher.set_room("b", 1, 1, b, 0, &mut yes());
            let mut candidates = w.candidates;
            let mut silent = candidates["a"].clone();
            silent.key.clamped = false;
            candidates.insert("d".to_string(), silent);
            let mut unclamped = candidates["d"].clone();
            unclamped.key.unmeasured_capacity = Some(Some(32 * GIB));
            candidates.insert("b".to_string(), unclamped);
            let effects = dispatcher.set_candidates("e0", candidates, 0, &mut refuses("a"));
            assert_eq!(assigned_to(&effects), vec![("e0", "b")]);
            assert_eq!(effects.assigned[0].reserve, reserve);
            assert!(dispatcher.stranded(0).is_empty());
        }
    }

    /// Property 5: after every event of a random sequence, no waiting entry
    /// fits an eligible machine's room unless that machine refused it under
    /// that room, and every refusal that stands was given by the process the
    /// machine runs now. Machines restart (a new link whose room seq starts
    /// again from 1) and their links end with offers out.
    ///
    /// The runner's side of `admit` is modelled as the runner keeps it: the
    /// machines it turned work away from (`admit_refused`), which a beat
    /// walks again and a room frame clears, walking the machine when the
    /// frame repeats its figures. So every turning-away that stands has an
    /// event coming that asks `admit` again, and an entitled waiting entry
    /// holding room keeps it unless a machine `admit` would take it on, or
    /// a silent one before its reserve-from instant, keeps it off that
    /// room.
    #[test]
    fn nothing_is_stranded_after_any_event() {
        let machines = ["a", "b", "c", "d"];
        for seed in 0..64 {
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            let mut dispatcher = Dispatcher::default();
            let mut generation: HashMap<&str, u64> = HashMap::new();
            let mut attached: HashSet<&str> = HashSet::new();
            let mut seq: HashMap<&str, u64> = HashMap::new();
            // The link generation each refusal was given on.
            let mut refused_on: HashMap<(String, &str), u64> = HashMap::new();
            // The runner's `admit_refused`.
            let mut admit_refused: HashSet<String> = HashSet::new();
            // The holds each machine installed for a reserve offer it refused.
            let mut installed: HashMap<&str, BTreeSet<usize>> = HashMap::new();
            let mut next_entry = 0;
            let mut now = 0;
            for step in 0..400u64 {
                now += rng.gen_range(0..60_000);
                // The runner's last look turns some pairs away on some
                // machines, for spans of events at a time as a stale link or
                // a pipe floor does, and its answer moves between spans with
                // nothing telling the dispatcher.
                let span = step / 16;
                let takes = |entry_id: &str, executor_id: &str| {
                    use std::hash::{Hash, Hasher};
                    let mut strict = std::hash::DefaultHasher::new();
                    (seed, span, executor_id).hash(&mut strict);
                    let mut pair = std::hash::DefaultHasher::new();
                    (seed, span, entry_id, executor_id).hash(&mut pair);
                    strict.finish().is_multiple_of(2) || !pair.finish().is_multiple_of(4)
                };
                // The machines `admit` turned work away from in this step,
                // noted in `admit_refused` once the step's call returns.
                let turned_on: std::cell::RefCell<HashSet<String>> = Default::default();
                let mut admit = |entry_id: &str, executor_id: &str| {
                    let yes = takes(entry_id, executor_id);
                    if !yes {
                        turned_on.borrow_mut().insert(executor_id.to_string());
                    }
                    yes
                };
                // The runner arms a timer at the next deadline.
                dispatcher.deadline_reached(now, &mut admit);
                admit_refused.extend(turned_on.take());
                let held = dispatcher.entitled_waiting();
                let machine = machines[rng.gen_range(0..machines.len())];
                let event = rng.gen_range(0..14);
                // A room frame the machine sends, carried out below as the
                // runner's `dispatcher_room` carries it out.
                let mut frame = None;
                match event {
                    // A new process, replacing any link before it, counts
                    // its room from 1 again.
                    0 => {
                        let g = generation.entry(machine).or_insert(0);
                        *g += 1;
                        seq.insert(machine, 0);
                        attached.insert(machine);
                        installed.remove(machine);
                        dispatcher.attach_link(machine, *g, now, &mut admit);
                    }
                    // 9 and 11: a brake or a provisioning hold closes the
                    // room, or every core is given out on a machine whose
                    // size moved; the room's capacity is what keeps entries
                    // off the machines behind it.
                    1 | 2 | 9 | 11 => {
                        let event = rng.gen_range(0..3);
                        let g = generation.get(machine).copied().unwrap_or(0);
                        let s = seq.entry(machine).or_insert(0);
                        *s += 1;
                        let mut r = room(rng.gen_range(1..33), rng.gen_range(1..128));
                        r.standing.cores = rng.gen_range(0..=r.cores.limit as u32);
                        r.slots = CompileSlots::net(r.cores.limit as u32, r.standing.cores);
                        r.compiling = rng.gen_range(0..=r.slots.slots);
                        r.cores.committed =
                            rng.gen_range(u64::from(r.standing.cores)..=r.cores.limit);
                        match event {
                            0 => {
                                use cairn_common::executor_protocol::{
                                    DeclineReason, RoomClosure, RoomScope,
                                };
                                r.closures.push(RoomClosure {
                                    scope: RoomScope::NonInteractive,
                                    reason: DeclineReason::Pressure,
                                    detail: None,
                                    disk: None,
                                    conditions: Vec::new(),
                                });
                            }
                            1 => r.cores.committed = r.cores.limit,
                            _ => {}
                        }
                        // The machine keeps a hold only while the runner's
                        // waiting report names it, and now and then evicts
                        // one, as it does under a brake.
                        let kept = installed.entry(machine).or_default();
                        kept.retain(|entry| {
                            dispatcher.reserved_on(&format!("e{entry}")) == Some(machine)
                                && !rng.gen_bool(0.2)
                        });
                        let mut holds: Vec<usize> = kept.iter().copied().collect();
                        // Now and then a hold the runner holds no record of:
                        // one a frame computed before a refusal showed lost.
                        if next_entry > 0 && rng.gen_bool(0.2) {
                            holds.push(rng.gen_range(0..next_entry));
                        }
                        for (i, entry) in holds.into_iter().enumerate() {
                            let held = need(rng.gen_range(1..17), rng.gen_range(1..64));
                            r = if i == 0 {
                                holding(r, entry, &held)
                            } else {
                                also_holding(r, entry, &held)
                            };
                        }
                        frame = Some((g, *s, r));
                    }
                    // A frame repeating the figures the machine announces.
                    13 => {
                        if let Some((_, r, _)) = dispatcher.room(machine) {
                            let r = r.clone();
                            let g = generation.get(machine).copied().unwrap_or(0);
                            let s = seq.entry(machine).or_insert(0);
                            *s += 1;
                            frame = Some((g, *s, r));
                        }
                    }
                    3 | 4 => {
                        let eligible: Vec<&str> = machines
                            .iter()
                            .copied()
                            .filter(|_| rng.gen_bool(0.5))
                            .collect();
                        let mut w = waiting(
                            next_entry,
                            &eligible,
                            &need(rng.gen_range(1..17), rng.gen_range(1..64)),
                        );
                        w.queued_at_unix_ms = now;
                        w.horizon_unix_ms = now + rng.gen_range(1..HOUR);
                        w.reserve_from_unix_ms = now + rng.gen_range(0..HOUR);
                        // Every seat, with a main-cadence lane entitled from
                        // its ceiling as placement entitles it.
                        w.seat = match rng.gen_range(0..10) {
                            0..=1 => Seat::Deferred,
                            2 => {
                                let standing_from_unix_ms =
                                    now.saturating_sub(rng.gen_range(0..HOUR));
                                w.reserve_from_unix_ms = now;
                                Seat::cadence(standing_from_unix_ms)
                            }
                            3 => {
                                let standing_from_unix_ms = now + rng.gen_range(0..HOUR);
                                // Shared with review work, it is entitled
                                // no later than review work is.
                                let answers_ordinary = rng.gen_bool(0.5);
                                if !answers_ordinary {
                                    w.reserve_from_unix_ms = standing_from_unix_ms;
                                }
                                Seat::Cadence {
                                    standing_from_unix_ms,
                                    answers_ordinary,
                                }
                            }
                            _ => Seat::Ordinary,
                        };
                        w.may_spill = rng.gen_bool(0.9);
                        let compile = rng.gen_bool(0.3);
                        for candidate in w.candidates.values_mut() {
                            *candidate =
                                random_candidate(&mut rng, compile, candidate.need.clone());
                        }
                        next_entry += 1;
                        dispatcher.enqueue(w, now, &mut admit);
                    }
                    // Mostly the machine refuses an offer out to it, a hold
                    // offer among them; now and then any entry.
                    5 => {
                        let out = dispatcher.offered_on(machine);
                        let id = if !out.is_empty() && rng.gen_bool(0.7) {
                            out[rng.gen_range(0..out.len())].clone()
                        } else {
                            format!("e{}", rng.gen_range(0..next_entry.max(1)))
                        };
                        let s = seq.get(machine).copied().unwrap_or(0);
                        if attached.contains(machine) {
                            refused_on.insert((id.clone(), machine), generation[machine]);
                        }
                        let hold_offer =
                            out.contains(&id) && dispatcher.reserved_on(&id) == Some(machine);
                        dispatcher.decline(&id, machine, s, now, &mut admit);
                        // Refusing a reserve offer, the machine installs the
                        // hold, or finds its drained room no longer fits.
                        if hold_offer && rng.gen_bool(0.5) {
                            installed
                                .entry(machine)
                                .or_default()
                                .insert(id[1..].parse().unwrap());
                        }
                    }
                    // The entry leaves, or the machine its offer went to
                    // claims it.
                    6 => {
                        let id = format!("e{}", rng.gen_range(0..next_entry.max(1)));
                        let on = machines
                            .into_iter()
                            .find(|m| dispatcher.offered_on(m).contains(&id));
                        match on {
                            Some(on) if rng.gen_bool(0.5) => {
                                dispatcher.claimed(&id, on, now, &mut admit);
                            }
                            _ => {
                                dispatcher.withdraw(&id, now, &mut admit);
                            }
                        }
                    }
                    7 => {
                        let id = format!("e{}", rng.gen_range(0..next_entry.max(1)));
                        let mut candidates = HashMap::new();
                        let compile = rng.gen_bool(0.3);
                        for m in machines {
                            if rng.gen_bool(0.5) {
                                let need = need(rng.gen_range(1..17), rng.gen_range(1..64));
                                candidates.insert(
                                    m.to_string(),
                                    random_candidate(&mut rng, compile, need),
                                );
                            }
                        }
                        dispatcher.set_candidates(&id, candidates, now, &mut admit);
                    }
                    8 => {
                        let id = format!("e{}", rng.gen_range(0..next_entry.max(1)));
                        dispatcher.requeue(&id, now, &mut admit);
                    }
                    // The link ends, and the queue hands back the offers
                    // that were out on it.
                    10 => {
                        let g = generation.get(machine).copied().unwrap_or(0);
                        attached.remove(machine);
                        installed.remove(machine);
                        if dispatcher.generation(machine) == Some(g) {
                            admit_refused.remove(machine);
                        }
                        let out = dispatcher.offered_on(machine);
                        dispatcher.detach(machine, g, now, &mut admit);
                        for id in out {
                            dispatcher.requeue(&id, now, &mut admit);
                        }
                    }
                    // A beat: the runner walks the machine again when
                    // `admit` last turned work away there.
                    12 => {
                        if admit_refused.remove(machine) {
                            dispatcher.rewalk(machine, now, &mut admit);
                        }
                    }
                    _ => {
                        dispatcher.deadline_reached(now, &mut admit);
                    }
                }
                if let Some((g, s, r)) = frame.filter(|_| attached.contains(machine)) {
                    let turned_away = admit_refused.remove(machine);
                    let repeats = dispatcher
                        .room(machine)
                        .is_some_and(|(_, held, _)| *held == r);
                    dispatcher.set_room(machine, g, s, r, now, &mut admit);
                    if turned_away && repeats {
                        dispatcher.rewalk(machine, now, &mut admit);
                    }
                }
                admit_refused.extend(turned_on.take());
                assert_eq!(
                    dispatcher.stranded(now),
                    Vec::new(),
                    "seed {seed}, step {step}: event {event} on {machine}"
                );
                let still = dispatcher.entitled_waiting();
                for (id, on) in &held {
                    let (Some(on), Some(now_on)) = (on, still.get(id)) else {
                        continue;
                    };
                    let eligible = dispatcher.generation(on).is_some()
                        && dispatcher.candidates(id).is_some_and(|candidates| {
                            candidates.get(on).is_some_and(|candidate| {
                                !candidate.away
                                    && dispatcher.room(on).is_none_or(|(_, room, _)| {
                                        fits(&room.capacity(), &candidate.need).is_ok()
                                    })
                            })
                        });
                    if now_on.as_ref() == Some(on) || !eligible {
                        continue;
                    }
                    // The machine's own room says it holds no room for the
                    // entry, or a new process replaced the one that did.
                    if dispatcher.hold_lost(id, on).is_some()
                        || (event == 0 && on.as_str() == machine)
                    {
                        continue;
                    }
                    // Work that yields gives its hold up to higher-tier work
                    // that may run there (tenet 1502).
                    if dispatcher.hold_yields_on(&dispatcher.entries[id], on, now) {
                        continue;
                    }
                    // A silent machine (no room yet, away, or turned away
                    // by `admit`) keeps deferred or clamped work off until
                    // reserve-from whatever `admit` says there (D2).
                    let silent = |by: &str| {
                        dispatcher.machines[by].room.is_none()
                            || dispatcher.entries[id].waiting.candidates[by].away
                            || dispatcher.turned_away_stands(id, by)
                    };
                    let by = dispatcher.held_off_by(id, on, now);
                    assert!(
                        by.is_some_and(|by| takes(id, by) || silent(by)),
                        "seed {seed}, step {step}: event {event} on {machine}: {id} gave up the room {on} held for it, kept off it by {by:?}"
                    );
                }
                for id in 0..next_entry {
                    let id = format!("e{id}");
                    for machine in machines {
                        if dispatcher.turned_away_stands(&id, machine) {
                            assert!(
                                admit_refused.contains(machine),
                                "seed {seed}, step {step}: event {event}: {id} stands turned away on {machine}, and nothing will ask admit again"
                            );
                        }
                    }
                }
                for id in 0..next_entry {
                    let id = format!("e{id}");
                    for machine in machines {
                        if dispatcher.refusal_stands(&id, machine) {
                            assert_eq!(
                                refused_on.get(&(id.clone(), machine)),
                                generation.get(machine),
                                "seed {seed}: {id}'s refusal on {machine} stands on a link that never gave it"
                            );
                        }
                    }
                }
            }
        }
    }

    /// A reserve offer the machine refused, whose room computed after the
    /// refusal lacks the hold, holds nothing: the entry asks the next machine
    /// whose drained room fits at once, and the machine that lacks the hold
    /// only once its figures move past the room that showed it missing.
    #[test]
    fn a_hold_the_room_after_its_refusal_lacks_is_asked_for_elsewhere() {
        let now = 6 * HOUR;
        let each = need(8, 8);
        let mut d = Dispatcher::default();
        for machine in ["m", "n"] {
            d.attach(machine, 1);
            d.set_room(machine, 1, 1, busy(32, 64), now, &mut yes());
        }
        let joined = d.enqueue(waiting(0, &["m", "n"], &each), now, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "m")]);
        assert!(joined.assigned[0].reserve);
        d.decline("e0", "m", 1, now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("m"));
        let lacking = d.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
        assert_eq!(assigned_to(&lacking), vec![("e0", "n")]);
        assert!(lacking.assigned[0].reserve);
        assert_eq!(d.reserved_on("e0"), Some("n"));
        assert!(d.stranded(now).is_empty());

        let mut alone = Dispatcher::default();
        alone.attach("m", 1);
        alone.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        alone.enqueue(waiting(0, &["m"], &each), now, &mut yes());
        alone.decline("e0", "m", 1, now, &mut yes());
        let lacking = alone.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
        assert_eq!(
            lacking,
            Effects::default(),
            "not asked again under the figures that lack the hold"
        );
        assert_eq!(alone.reserved_on("e0"), None);
        assert_eq!(alone.hold_lost("e0", "m"), Some(2));
        assert!(alone.stranded(now).is_empty());
        let repeated = alone.set_room("m", 1, 3, busy(32, 60), now, &mut yes());
        assert_eq!(repeated, Effects::default());
        let moved = alone.set_room("m", 1, 4, busy(32, 56), now, &mut yes());
        assert_eq!(assigned_to(&moved), vec![("e0", "m")]);
        assert!(moved.assigned[0].reserve);
    }

    /// A hold a room carried and a later room lacks was dropped by the
    /// machine: the entry holds no room there and asks again.
    #[test]
    fn a_confirmed_hold_that_disappears_is_lost() {
        let now = 6 * HOUR;
        let each = need(8, 8);
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(waiting(0, &["m", "n"], &each), now, &mut yes());
        d.decline("e0", "m", 1, now, &mut yes());
        let held = d.set_room("m", 1, 2, holding(busy(32, 64), 0, &each), now, &mut yes());
        assert_eq!(held, Effects::default());
        assert_eq!(d.reserved_on("e0"), Some("m"));
        d.attach("n", 1);
        let other = d.set_room("n", 1, 1, busy(32, 64), now, &mut yes());
        assert_eq!(other, Effects::default(), "the hold on m stands");
        assert!(d.stranded(now).is_empty());

        let dropped = d.set_room("m", 1, 3, holding(busy(32, 64), 0, &each), now, &mut yes());
        assert_eq!(dropped, Effects::default(), "a repeated frame keeps it");
        let dropped = d.set_room("m", 1, 4, busy(32, 64), now, &mut yes());
        assert_eq!(assigned_to(&dropped), vec![("e0", "n")]);
        assert!(dropped.assigned[0].reserve);
        assert!(dropped.released.is_empty(), "m already lacks the hold");
        assert!(d.stranded(now).is_empty());
    }

    /// A machine that evicts a hold under a pressure brake is not asked for
    /// it again while the brake stands, however its figures move: its
    /// drained room keeps the brake. The brake lifting asks once.
    #[test]
    fn a_hold_lost_under_a_brake_is_not_asked_again_until_it_lifts() {
        use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
        let braked = |mut room: AnnouncedRoom| {
            room.closures.push(RoomClosure {
                scope: RoomScope::NonInteractive,
                reason: DeclineReason::Pressure,
                detail: None,
                disk: None,
                conditions: Vec::new(),
            });
            room
        };
        let now = 6 * HOUR;
        let each = need(8, 8);
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
        d.decline("e0", "m", 1, now, &mut yes());
        d.set_room("m", 1, 2, holding(busy(32, 64), 0, &each), now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("m"));
        for (seq, memory) in [(3, 64), (4, 64), (5, 60), (6, 56)] {
            let effects = d.set_room("m", 1, seq, braked(busy(32, memory)), now, &mut yes());
            assert_eq!(effects, Effects::default(), "room #{seq}");
            assert_eq!(d.reserved_on("e0"), None, "room #{seq}");
            assert!(d.stranded(now).is_empty(), "room #{seq}");
        }
        let lifted = d.set_room("m", 1, 7, busy(32, 56), now, &mut yes());
        assert_eq!(assigned_to(&lifted), vec![("e0", "m")]);
        assert!(lifted.assigned[0].reserve);
    }

    /// A hold the machine dropped and gave again protects the aged entry as
    /// before: room that frees enough for either it or a junior goes to the
    /// aged entry, through its own hold, and not to the junior that fits.
    #[test]
    fn a_restored_hold_admits_the_aged_entry_ahead_of_a_junior() {
        let now = 6 * HOUR;
        let aged = need(8, 40);
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(waiting(0, &["m"], &aged), now, &mut yes());
        d.decline("e0", "m", 1, now, &mut yes());
        d.set_room("m", 1, 2, holding(busy(32, 64), 0, &aged), now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("m"));

        let dropped = d.set_room("m", 1, 3, busy(32, 64), now, &mut yes());
        assert_eq!(dropped, Effects::default());
        assert_eq!(d.reserved_on("e0"), None);
        let asked = d.set_room("m", 1, 4, busy(32, 60), now, &mut yes());
        assert_eq!(assigned_to(&asked), vec![("e0", "m")]);
        assert!(asked.assigned[0].reserve);
        d.decline("e0", "m", 4, now, &mut yes());
        d.set_room("m", 1, 5, holding(busy(32, 60), 0, &aged), now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("m"));

        let mut junior = waiting(5, &["m"], &need(8, 30));
        junior.reserve_from_unix_ms = 9 * HOUR;
        assert_eq!(d.enqueue(junior, now, &mut yes()), Effects::default());
        let freed = d.set_room("m", 1, 6, holding(room(32, 64), 0, &aged), now, &mut yes());
        assert_eq!(assigned_to(&freed), vec![("e0", "m")]);
        assert!(!freed.assigned[0].reserve && freed.assigned[0].authorized_from_unix_ms.is_some());
        assert!(d.stranded(now).is_empty());
    }

    /// The invariant does not take a reservation's word over the machine's:
    /// one its announced room denies, as the runner kept before it read the
    /// holds, leaves its entry unheld.
    #[test]
    fn stranded_reports_a_reservation_its_machine_does_not_hold() {
        let now = 6 * HOUR;
        let each = need(8, 8);
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
        d.decline("e0", "m", 1, now, &mut yes());
        d.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
        assert_eq!(d.reserved_on("e0"), None);
        assert!(d.stranded(now).is_empty());

        let entry = d.entries.get_mut("e0").unwrap();
        entry.reserved_on = Some(Reservation {
            executor_id: "m".into(),
            generation: 1,
            settles_after: Some(1),
            confirmed: false,
        });
        entry.hold_lost.clear();
        assert_eq!(d.stranded(now), vec![("e0".to_string(), "m".to_string())]);
    }

    /// A room computed before the machine installed a hold can arrive after
    /// its refusal and read as the hold's loss. The next room carries the
    /// hold, which is adopted without asking again.
    #[test]
    fn a_room_carrying_an_unrecorded_hold_adopts_it() {
        let now = 6 * HOUR;
        let each = need(8, 8);
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
        d.decline("e0", "m", 1, now, &mut yes());
        d.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
        assert_eq!(d.reserved_on("e0"), None);

        let carried = d.set_room("m", 1, 3, holding(busy(32, 60), 0, &each), now, &mut yes());
        assert_eq!(carried, Effects::default(), "no second ask");
        assert_eq!(d.reserved_on("e0"), Some("m"));
        assert_eq!(d.hold_lost("e0", "m"), None);
        assert!(d.stranded(now).is_empty());
    }

    /// An entitled entry that a silent better machine kept off holding room
    /// during the opening grace asks for room when the grace ends, though no
    /// room fits it.
    #[test]
    fn an_entitled_entry_kept_off_a_hold_by_the_opening_grace_asks_when_it_ends() {
        let mut d = Dispatcher::default();
        d.attach("better", 1);
        d.attach("demoted", 1);
        d.set_room("demoted", 1, 1, busy(32, 64), 0, &mut yes());
        let mut entry = waiting(0, &["better", "demoted"], &need(8, 8));
        entry.seat = STOOD;
        entry.reserve_from_unix_ms = 0;
        entry
            .candidates
            .get_mut("demoted")
            .unwrap()
            .preference
            .restart_demoted = true;
        let joined = d.enqueue(entry, 0, &mut yes());
        assert_eq!(
            joined,
            Effects::default(),
            "the silent better machine keeps it off"
        );
        let ended = d.deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes());
        assert_eq!(assigned_to(&ended), vec![("e0", "demoted")]);
        assert!(ended.assigned[0].reserve);
        assert!(d.stranded(FIRST_ROOM_PREFERENCE_MS).is_empty());
    }

    /// A reserve offer the machine never heard installed nothing, so it is
    /// asked again; and a new process on the machine holds nothing its old
    /// one held, so the entry asks it again once it announces.
    #[test]
    fn an_unheard_reserve_offer_or_a_new_process_holds_no_room() {
        let now = 6 * HOUR;
        let each = need(8, 8);
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
        let joined = d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
        assert!(joined.assigned[0].reserve);
        let again = d.requeue("e0", now, &mut yes());
        assert_eq!(assigned_to(&again), vec![("e0", "m")]);
        assert!(again.assigned[0].reserve);

        d.decline("e0", "m", 1, now, &mut yes());
        d.set_room("m", 1, 2, holding(busy(32, 64), 0, &each), now, &mut yes());
        assert_eq!(d.reserved_on("e0"), Some("m"));
        assert_eq!(d.attach_link("m", 2, now, &mut yes()), Effects::default());
        assert_eq!(d.reserved_on("e0"), None);
        let announced = d.set_room("m", 2, 1, busy(32, 64), now, &mut yes());
        assert_eq!(assigned_to(&announced), vec![("e0", "m")]);
        assert!(announced.assigned[0].reserve);
        assert_eq!(announced.assigned[0].generation, 2);
    }
}
