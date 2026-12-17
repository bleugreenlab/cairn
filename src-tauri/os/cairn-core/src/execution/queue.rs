//! The run queue: the one authority on whether an issue execution runs.
//!
//! Each runner keeps one ordered list (`run_queue`, in its private database)
//! of every issue execution it wants to run, across all of its projects. An
//! execution joins at the end when it becomes runnable (filed with no `after:`
//! gate, or its last gate released) and leaves only when it stops being live:
//! superseded, withdrawn, or its issue merged or closed. Starting to run, and
//! finishing its recipe, do not remove it.
//!
//! Stored rank is durable priority, not seat order. The pure workflow decision
//! orders eligible rows in stable bands: incumbents with machine work and
//! authorized ready move claims, other incumbents, then the ordinary backlog.
//! The first entries, up to the fleet cap, hold the seats. Threads use
//! `after:` gates, not their own seat limit.
//!
//! Waking changes what an execution is doing, not whether it can claim an
//! occupied seat. A seated waiter keeps its seat; an unseated waiter waits
//! for a vacancy by durable rank. An explicit ready move inside the line
//! can take the lowest waiting incumbent's seat, or the lowest working
//! incumbent's if no waiter is seated. A cap reduction uses the same order.
//!
//! An unseated waiter has no machine work to stop. Displaced running work
//! yields at a safe tool boundary and keeps its session warm; a batch
//! already started runs to completion and keeps its result. An operator's
//! addressed turn runs wherever it is and is not displaced.
//!
//! What a reader sees is never the stored rank: a seated entry shows its seat
//! against the fleet cap, whatever it waits on (`running 4/25`,
//! `waiting on review 2/25`), a wanting entry below the line
//! its place in the one line (`queued 3`), and any other entry below the line
//! only what it waits on ([`QueueItem::state`]).
//!
//! Park is the only way out short of resolution: a parked row stays stored
//! (so nothing re-adds it) but takes no rank, and its running work is
//! displaced like any entry without a seat. Unpark returns it to the end.
//!
//! Every change to the list ends in [`settle`], which reads the list, decides,
//! and acts. The same pass runs at startup and on the gate sweep's cadence, so
//! a restart reproduces seats from committed membership, priority, and activity.
//!
//! Above the seats, a paced grant ([`super::pacing`]) may let report-shaped
//! work run on a subscription account behind pace on its weekly window. A
//! grant is decided after the seats and never changes them: `runs`, ranks,
//! moves and seat epochs know nothing of it. A granted entry is resumed and
//! not displaced like a seated one, and shows as paced, not queued.
//!
//! A settle pass also derives demand and exact endorsement support ([`demand`]).
//! Each entry records both facts, and movable waiting entries go by descending
//! (demand, support) before the pass decides. Seats, parks and pins never move for it.

pub mod demand;

/// Derived facts are not value-placement reasons.
pub const FACT_SCORERS: [&str; 3] = ["demand", "endorsement", "head_of_line"];

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use cairn_db::turso::params;
pub use cairn_workflow::queue::Activity;
use cairn_workflow::queue::{selection, Place, QueueEntry};
use serde::Serialize;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

/// Serializes every read-decide-write of the list on this runner. Held only
/// while the list is read and rewritten, never while acting on a decision.
static QUEUE_LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

/// Runs a fixture's hand-written list state under [`QUEUE_LOCK`], so a pass
/// spawned elsewhere (a cap change settles) sees all of it or none of it
/// rather than reading the list before the writes and the facts after.
#[cfg(test)]
pub(crate) async fn seeded_under_lock<T>(seed: impl std::future::Future<Output = T>) -> T {
    let _guard = QUEUE_LOCK.lock().await;
    seed.await
}

/// One stored row of the list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRow {
    pub execution_id: String,
    pub issue_id: String,
    pub rank: i64,
    pub parked: bool,
    /// Last committed seat; -1 marks a row present at the legacy migration.
    pub seat_place: i64,
    pub move_intent: bool,
    pub admitted_at: Option<i64>,
    pub external_wait: Option<String>,
    pub observed_group: Option<String>,
    /// Distinct other threads whose held work waits on this entry's issue, as
    /// the last settle derived it: its fact tier.
    pub demand: u32,
    pub support: super::placement::endorsement::Support,
    pub endorsed_by: Vec<String>,
    /// Why the entry leads the line, as the last settle derived it.
    pub head_of_line: Option<super::placement::head_of_line::HeadOfLine>,
}

impl StoredRow {
    /// The entry's fact tier: the one ordering definition the facts step,
    /// the placement projection and reinsertion all use.
    pub fn fact_tier(&self) -> super::placement::projection::FactTier {
        super::placement::projection::FactTier {
            head: self.head_of_line.is_some(),
            demand: self.demand,
            support: self.support.clone(),
        }
    }
}

/// What the owning database says about one execution on this runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionFact {
    pub project_id: String,
    pub issue_id: String,
    pub thread_id: Option<String>,
    /// Runnable and not yet in the list: it joins at the end.
    pub joinable: bool,
    /// When it became runnable, which orders a batch of joiners.
    pub since: i64,
    pub activity: Activity,
    pub external_wait: Option<&'static str>,
}

/// Where an entry is, and whether it runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueItem {
    pub execution_id: String,
    pub issue_id: String,
    pub thread_id: Option<String>,
    /// One-based index in the stored order, the key a move addresses; `None`
    /// when parked. Not shown: it counts entries that take no room.
    pub rank: Option<usize>,
    /// Holds a seat.
    pub runs: bool,
    /// Runs above the seats on a paced grant ([`super::pacing`]); never
    /// together with `runs`.
    pub paced: bool,
    pub parked: bool,
    pub activity: Activity,
    pub external_wait: Option<&'static str>,
    /// Its seat against the fleet cap, or its place in line below the line; `None` when parked, or below the line with no work due.
    pub place: Option<QueuePlace>,
}

/// [`Place`] as the queue's readers receive it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum QueuePlace {
    /// Seated: `place` of the fleet cap's `of` seats.
    Seat { place: usize, of: usize },
    /// Below the line and wanting a seat: `place` in the one line.
    Line { place: usize },
}

impl From<Place> for QueuePlace {
    fn from(place: Place) -> Self {
        match place {
            Place::Seat { place, of } => Self::Seat { place, of },
            Place::Line { place } => Self::Line { place },
        }
    }
}

impl QueueItem {
    /// Its place among those held for room, when it is held.
    pub fn in_line(&self) -> Option<usize> {
        match self.place {
            Some(QueuePlace::Line { place }) => Some(place),
            _ => None,
        }
    }

    /// Its place in line said in words, for replies that also print its list
    /// position: `13th in line for a seat`. `None` when it is not in line.
    pub fn in_line_phrase(&self) -> Option<String> {
        self.in_line().map(in_line_phrase)
    }

    /// What a launch held for this entry says: `Queued 2`.
    pub fn queued_label(&self) -> String {
        match self.in_line() {
            Some(place) => format!("Queued {place}"),
            None => "Queued".into(),
        }
    }

    /// The one plain state every queue surface shows for this entry, given
    /// what it waits on: `running 4/25`, `waiting on check 2/25`,
    /// `queued 3`, `waiting on review`, `idle`, `parked`. Only an
    /// entry that takes room carries a number.
    pub fn state(&self, waiting: Option<&str>) -> String {
        let seat = match self.place {
            Some(QueuePlace::Seat { place, of }) => format!(" {place}/{of}"),
            _ => String::new(),
        };
        match (self.parked, self.runs, self.activity, waiting) {
            (true, ..) => "parked".into(),
            (false, false, Activity::Active, _) if self.paced => "running paced".into(),
            (false, false, _, _) if self.paced => "paced".into(),
            (false, true, _, Some(waiting)) => format!("waiting on {waiting}{seat}"),
            (false, true, Activity::Dormant, None) => format!("idle{seat}"),
            (false, true, _, None) => format!("running{seat}"),
            (false, false, Activity::Wanting | Activity::Active, _) if self.in_line().is_some() => {
                self.queued_label().to_lowercase()
            }
            (false, false, _, Some(waiting)) => format!("waiting on {waiting}"),
            (false, false, _, None) => "idle".into(),
        }
    }
}

/// The list as one decision saw it: unparked entries in order, then parked.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueState {
    pub items: Vec<QueueItem>,
    pub global_cap: usize,
}

impl QueueState {
    pub fn shown_position(&self, execution_id: &str) -> Option<usize> {
        self.items
            .iter()
            .filter(|item| !item.parked)
            .position(|item| item.execution_id == execution_id)
            .map(|index| index + 1)
    }

    /// The shown one-based positions an owner can name in a move without
    /// approval, earliest first: the places its own unparked entries hold. A
    /// move to one of them permutes the owner's own slots; any other position
    /// is the operator's to approve. The filing reply's hint and the move's own
    /// decision both read this over the shown list, so on an unchanged queue
    /// they agree.
    pub fn free_positions(&self, owns: impl Fn(&QueueItem) -> bool) -> Vec<usize> {
        self.items
            .iter()
            .filter(|item| !item.parked)
            .enumerate()
            .filter(|(_, item)| owns(item))
            .map(|(index, _)| index + 1)
            .collect()
    }

    /// Whether `execution_id` holds a seat.
    pub fn runs(&self, execution_id: &str) -> bool {
        self.items
            .iter()
            .any(|item| item.runs && item.execution_id == execution_id)
    }

    pub fn item(&self, execution_id: &str) -> Option<&QueueItem> {
        self.items
            .iter()
            .find(|item| item.execution_id == execution_id)
    }

    /// What a launch of `execution_id` is told when the list gives it no
    /// seat: `Queued 2`, its place in the one line counting itself as wanting,
    /// which it is from the moment it asks. `None` when it is seated, paced,
    /// or not listed.
    pub fn held_label(&self, execution_id: &str) -> Option<String> {
        let at = self
            .items
            .iter()
            .position(|item| item.execution_id == execution_id)?;
        let item = &self.items[at];
        if item.runs || item.paced {
            return None;
        }
        if item.parked {
            return Some(item.queued_label());
        }
        let ahead = self.items[..at]
            .iter()
            .filter(|other| other.in_line().is_some())
            .count();
        Some(format!("Queued {}", ahead + 1))
    }
}

/// The list after membership is brought up to date: rows to keep in order,
/// rows to drop, and rows to add.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Membership {
    /// Unparked rows in list order, then parked rows.
    pub rows: Vec<StoredRow>,
    pub dropped: Vec<String>,
    /// New execution to the sibling whose list position it inherits.
    pub inherited: HashMap<String, String>,
    pub changed: bool,
}

/// Bring stored rows up to date with the executions' facts. A row whose
/// execution reads as not live (`absent` from `facts` but `known` to an open
/// database) leaves; a row no open database knows of stays, so an offline team
/// database never costs an entry its place. A joinable execution with no row
/// joins at the end, oldest first, or directly behind its issue's existing
/// row so a rerun of an issue inherits the place its old execution leaves.
pub fn plan_membership(
    stored: Vec<StoredRow>,
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
) -> Membership {
    let mut out = Membership::default();
    let mut kept: Vec<StoredRow> = Vec::with_capacity(stored.len());
    for row in stored {
        if !facts.contains_key(&row.execution_id) && known.contains(&row.execution_id) {
            out.dropped.push(row.execution_id);
            out.changed = true;
        } else {
            kept.push(row);
        }
    }
    kept.sort_by(|a, b| (a.rank, &a.execution_id).cmp(&(b.rank, &b.execution_id)));
    let present: HashSet<String> = kept.iter().map(|row| row.execution_id.clone()).collect();
    let mut joiners: Vec<(&String, &ExecutionFact)> = facts
        .iter()
        .filter(|(id, fact)| fact.joinable && !present.contains(*id))
        .collect();
    joiners.sort_by(|(a, fa), (b, fb)| (fa.since, *a).cmp(&(fb.since, *b)));
    for (id, fact) in joiners {
        let row = StoredRow {
            execution_id: id.clone(),
            issue_id: fact.issue_id.clone(),
            rank: 0,
            parked: false,
            seat_place: 0,
            move_intent: false,
            admitted_at: None,
            external_wait: None,
            observed_group: None,
            demand: 0,
            support: Default::default(),
            endorsed_by: Vec::new(),
            head_of_line: None,
        };
        match kept
            .iter()
            .rposition(|other| other.issue_id == fact.issue_id && !other.parked)
        {
            Some(at) => {
                out.inherited
                    .insert(id.clone(), kept[at].execution_id.clone());
                kept.insert(at + 1, row);
            }
            None => kept.push(row),
        }
        out.changed = true;
    }
    let (mut unparked, parked): (Vec<_>, Vec<_>) = kept.into_iter().partition(|row| !row.parked);
    unparked.extend(parked);
    for (index, row) in unparked.iter_mut().enumerate() {
        let rank = index as i64 + 1;
        if row.rank != rank {
            row.rank = rank;
            out.changed = true;
        }
    }
    out.rows = unparked;
    out
}

/// Decide the list: a parked row takes no position, and a row whose execution
/// no open database knows cannot run here, so it is never seated and takes no
/// seat from the rows below it.
pub fn decide(
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
) -> QueueState {
    let activity = |id: &str| {
        facts
            .get(id)
            .map_or(Activity::Dormant, |fact| fact.activity)
    };
    let listed: Vec<&StoredRow> = rows.iter().filter(|row| !row.parked).collect();
    let entries: Vec<QueueEntry> = listed
        .iter()
        .filter(|row| facts.contains_key(&row.execution_id))
        .map(|row| QueueEntry {
            execution_id: row.execution_id.clone(),
            activity: activity(&row.execution_id),
            incumbent: row.seat_place > 0,
            move_intent: row.move_intent,
        })
        .collect();
    let decisions: HashMap<_, _> = selection(&entries, cap)
        .into_iter()
        .enumerate()
        .map(|(index, (id, decision))| (id, (index, decision)))
        .collect();
    let mut items: Vec<QueueItem> = listed
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let decision = decisions
                .get(row.execution_id.as_str())
                .map(|(_, decision)| decision);
            QueueItem {
                execution_id: row.execution_id.clone(),
                issue_id: row.issue_id.clone(),
                thread_id: facts
                    .get(&row.execution_id)
                    .and_then(|fact| fact.thread_id.clone()),
                rank: Some(index + 1),
                runs: decision.is_some_and(|decision| decision.admitted),
                paced: false,
                parked: false,
                activity: activity(&row.execution_id),
                external_wait: facts
                    .get(&row.execution_id)
                    .and_then(|fact| fact.external_wait),
                place: decision
                    .and_then(|decision| decision.place)
                    .map(QueuePlace::from),
            }
        })
        .collect();
    items.sort_by_key(|item| {
        decisions
            .get(item.execution_id.as_str())
            .map_or(usize::MAX, |(index, _)| *index)
    });
    items.extend(rows.iter().filter(|row| row.parked).map(|row| {
        QueueItem {
            execution_id: row.execution_id.clone(),
            issue_id: row.issue_id.clone(),
            thread_id: facts
                .get(&row.execution_id)
                .and_then(|fact| fact.thread_id.clone()),
            rank: None,
            runs: false,
            paced: false,
            parked: true,
            activity: activity(&row.execution_id),
            external_wait: facts
                .get(&row.execution_id)
                .and_then(|fact| fact.external_wait),
            place: None,
        }
    }));
    QueueState {
        items,
        global_cap: cap,
    }
}

/// Mark only the legacy rows from which the positional policy would have
/// selected incumbents. The first queue mutation persists this alongside its
/// decision, so an interrupted bootstrap either commits all rows or none.
fn bootstrap(rows: &mut [StoredRow], facts: &HashMap<String, ExecutionFact>, cap: usize) {
    let mut place = 0;
    for row in rows.iter_mut().filter(|row| row.seat_place < 0) {
        row.seat_place = if !row.parked && place < cap && facts.contains_key(&row.execution_id) {
            place += 1;
            place as i64
        } else {
            0
        };
    }
}

/// The list in the order every surface shows it: the seated entries, working
/// ones first and each group in rank order, then everyone else in admission
/// order. An operator's move is judged in this order, never in stored rank.
fn shown(rows: &[StoredRow], facts: &HashMap<String, ExecutionFact>, cap: usize) -> QueueState {
    let mut state = decide(rows, facts, cap);
    let seat_count = state.items.iter().take_while(|item| item.runs).count();
    // Reproject only the funded prefix, without running another admission
    // decision.
    state.items[..seat_count].sort_by_key(|item| (item.activity == Activity::Dormant, item.rank));
    for (index, item) in state.items[..seat_count].iter_mut().enumerate() {
        item.place = Some(QueuePlace::Seat {
            place: index + 1,
            of: cap,
        });
    }
    state
}

fn update_seats(
    rows: &mut [StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
) -> QueueState {
    // Filling a vacancy promotes the selected entry to incumbency.
    let state = shown(rows, facts, cap);
    let seat_count = state.items.iter().take_while(|item| item.runs).count();
    let places: HashMap<_, _> = state.items[..seat_count]
        .iter()
        .enumerate()
        .map(|(index, item)| (item.execution_id.as_str(), index + 1))
        .collect();
    let mut eligible = 0;
    for row in rows {
        let fact = facts.get(&row.execution_id);
        if let Some(fact) = fact {
            row.external_wait = fact.external_wait.map(str::to_owned);
            row.observed_group = Some(
                match (fact.activity, fact.external_wait) {
                    (Activity::Dormant, Some(_)) => "external",
                    (Activity::Dormant, None) => "idle",
                    _ => "machine",
                }
                .into(),
            );
            if !row.parked {
                eligible += 1;
            }
        }
        row.seat_place = places.get(row.execution_id.as_str()).copied().unwrap_or(0) as i64;
        if row.parked || fact.is_none() || eligible > cap || row.seat_place == 0 {
            row.move_intent = false;
        }
    }
    state
}

/// Where an explicit move drops an entry, in the shown list.
#[derive(Debug, Clone, Copy)]
pub enum ShownTarget<'a> {
    /// One-based place among the unparked entries as the list shows them.
    Position(usize),
    /// Directly before or after another unparked entry.
    Beside { execution_id: &'a str, after: bool },
}

/// Plan an explicit, non-slice move as the list shows it. A drop among the
/// shown seats is an in-line move: an unseated entry that is due claims a
/// seat when `claim` allows, and a seated entry keeps its own. A drop in the
/// shown backlog only reorders, and a seated entry dropped there gives up its
/// seat. The entry then takes the stored rank that shows it where it was
/// dropped, as near as the shown order allows. A waiting entry never shows
/// above working seats, so a seated waiter dropped among them takes the rank
/// that shows it at the drop once it works again, and shows among the
/// waiting seats until then. Returns the shown one-based place it takes now.
pub fn plan_shown_move(
    rows: &mut Vec<StoredRow>,
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
    execution_id: &str,
    target: ShownTarget<'_>,
    claim: bool,
) -> Result<usize, String> {
    const ABSENT: &str = "Execution is absent or parked; unpark it before moving it.";
    let listed = |rows: &[StoredRow], facts: &HashMap<String, ExecutionFact>| -> Vec<QueueItem> {
        shown(rows, facts, cap)
            .items
            .into_iter()
            .filter(|item| !item.parked)
            .collect()
    };
    let before = listed(rows, facts);
    let seats = before.iter().filter(|item| item.runs).count();
    let working = before
        .iter()
        .take_while(|item| item.runs && item.activity != Activity::Dormant)
        .count();
    let moved = before
        .iter()
        .find(|item| item.execution_id == execution_id)
        .ok_or(ABSENT)?;
    let held = moved.runs;
    let waiting = moved.activity == Activity::Dormant;
    let others: Vec<&str> = before
        .iter()
        .map(|item| item.execution_id.as_str())
        .filter(|id| *id != execution_id)
        .collect();
    let to = match target {
        ShownTarget::Position(0) => return Err("Position must be positive.".into()),
        ShownTarget::Position(position) => (position - 1).min(others.len()),
        ShownTarget::Beside {
            execution_id: beside,
            ..
        } if beside == execution_id => {
            return Err("An execution cannot move relative to itself.".into())
        }
        ShownTarget::Beside {
            execution_id: beside,
            after,
        } => {
            others
                .iter()
                .position(|id| *id == beside)
                .ok_or("The execution is no longer in the queue.")?
                + usize::from(after)
        }
    };
    let from = rows
        .iter()
        .position(|row| row.execution_id == execution_id && !row.parked)
        .ok_or(ABSENT)?;
    let mut row = rows.remove(from);
    if to < seats {
        if !held && claim {
            row.move_intent = facts
                .get(execution_id)
                .is_some_and(|fact| fact.activity != Activity::Dormant);
        }
    } else {
        row.seat_place = 0;
        row.move_intent = false;
    }
    // A seated waiter cannot show among the working seats. Judge its slot as
    // if it worked, so it shows at the drop when it wakes rather than taking
    // the first stored rank merely to head the waiting seats now.
    let woken;
    let judged = if held && waiting && to < working {
        let mut awake = facts.clone();
        if let Some(fact) = awake.get_mut(execution_id) {
            fact.activity = Activity::Active;
        }
        woken = awake;
        &woken
    } else {
        facts
    };
    // Try every stored slot and keep the one that shows the entry closest to
    // its drop, preferring the slot next to the entry it was dropped before.
    let unparked = rows.iter().filter(|row| !row.parked).count();
    let anchor = others
        .get(to)
        .and_then(|next| rows.iter().position(|row| row.execution_id == *next))
        .unwrap_or(unparked);
    let place_of = |rows: &[StoredRow], facts| {
        listed(rows, facts)
            .iter()
            .position(|item| item.execution_id == execution_id)
            .expect("the moved entry stays listed")
    };
    let mut best: Option<((usize, usize), usize)> = None;
    for at in 0..=unparked {
        let mut trial = rows.clone();
        trial.insert(at, row.clone());
        renumber(&mut trial);
        let score = (place_of(&trial, judged).abs_diff(to), at.abs_diff(anchor));
        if best.is_none_or(|(best, _)| score < best) {
            best = Some((score, at));
        }
    }
    let (_, at) = best.expect("an unparked list has a slot");
    rows.insert(at, row);
    renumber(rows);
    Ok(place_of(rows, facts) + 1)
}

/// A place in line in words: `13th in line for a seat`. Replies print it
/// beside the list position a move names, so neither number is left bare.
pub fn in_line_phrase(place: usize) -> String {
    format!("{} in line for a seat", ordinal(place))
}

/// `1st`, `2nd`, `13th`.
pub fn ordinal(n: usize) -> String {
    let suffix = if (11..=13).contains(&(n % 100)) {
        "th"
    } else {
        match n % 10 {
            1 => "st",
            2 => "nd",
            3 => "rd",
            _ => "th",
        }
    };
    format!("{n}{suffix}")
}

/// The position in `free` nearest `position`, the earlier on a tie: for a move
/// up past every one, the earliest.
pub fn nearest_free_position(free: &[usize], position: usize) -> Option<usize> {
    free.iter()
        .copied()
        .min_by_key(|free| (free.abs_diff(position), *free))
}

/// Where an own-slice move went: the free position it aimed at (the one asked
/// for, or the nearest free one when retargeted) and the shown place it took.
/// The two differ when the entry takes an own slot whose seat the permutation
/// does not release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SlicePlan {
    target: usize,
    place: usize,
}

/// Where an own-slice move asks to go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SliceGoal {
    /// A one-based place in the shown list.
    Position(usize),
    /// The earliest of the owner's free positions that costs no other entry
    /// its seat ([`SlicePositions::front`]), resolved under the queue lock.
    Front,
    /// The seat this other own seated entry holds: the two trade stored slots
    /// and the seat goes with the mover.
    Swap(String),
}

/// An entry a move would cost its seat, and what it is doing, so a reply can
/// say whether work stops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatHolder {
    pub execution_id: String,
    pub issue_id: String,
    pub activity: Activity,
    pub external_wait: Option<&'static str>,
}

impl SeatHolder {
    fn of(item: &QueueItem) -> Self {
        Self {
            execution_id: item.execution_id.clone(),
            issue_id: item.issue_id.clone(),
            activity: item.activity,
            external_wait: item.external_wait,
        }
    }

    /// `running`, `waiting on review`, or `idle`.
    pub fn doing(&self) -> String {
        match (self.activity, self.external_wait) {
            (Activity::Dormant, Some(waiting)) => format!("waiting on {waiting}"),
            (Activity::Dormant, None) => "idle".into(),
            _ => "running".into(),
        }
    }

    /// Whether losing the seat stops machine work.
    pub fn working(&self) -> bool {
        self.activity != Activity::Dormant
    }
}

/// A free position whose slice move would cost other entries their seats.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatTaking {
    pub position: usize,
    pub holders: Vec<SeatHolder>,
}

/// One entry's free positions ([`QueueState::free_positions`]) by what a move
/// there would cost, judged by trying each move. Who pays is never simply the
/// entry shown at the position: the owner's slice shifts, and whichever of its
/// seated entries the shift pushes out loses its seat. The move, the filing
/// hint and every reply read this one computation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlicePositions {
    /// Positions a move to which leaves every other entry that runs now still
    /// running. The entry's own position is always one.
    pub seat_free: Vec<usize>,
    pub seat_taking: Vec<SeatTaking>,
    /// The front of the owner's line: the earliest place a seat-free move
    /// actually shows the entry at. A move aims at a free position but takes
    /// whichever own slot shows it nearest, so where it lands can differ from
    /// the number it aimed at; the front is the landing, never the aim.
    pub front_at: Option<usize>,
    /// The seat-free position whose move lands at `front_at`.
    pub front_target: Option<usize>,
}

impl SlicePositions {
    /// The front of the owner's line ([`Self::front_at`]).
    pub fn front(&self) -> Option<usize> {
        self.front_at
    }

    pub fn taking(&self, position: usize) -> Option<&SeatTaking> {
        self.seat_taking
            .iter()
            .find(|taking| taking.position == position)
    }

    fn free(&self) -> Vec<usize> {
        let mut free: Vec<usize> = self
            .seat_free
            .iter()
            .copied()
            .chain(self.seat_taking.iter().map(|taking| taking.position))
            .collect();
        free.sort_unstable();
        free
    }
}

/// `3`, `3 and 27`, `3, 5 and 27`.
pub fn and_list<T: std::fmt::Display>(items: &[T]) -> String {
    match items {
        [] => String::new(),
        [one] => one.to_string(),
        [init @ .., last] => format!(
            "{} and {last}",
            init.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// What the seat-taking positions would cost, one clause per set of entries
/// that would pay: `positions 3 and 27 would each cost p/9106 its seat`.
/// Each holder is already a label. `None` when no position takes a seat.
pub fn seat_cost_phrase(seat_taking: &[(usize, Vec<String>)]) -> Option<String> {
    let mut groups: Vec<(&Vec<String>, Vec<usize>)> = Vec::new();
    for (position, holders) in seat_taking {
        match groups.iter_mut().find(|(paying, _)| *paying == holders) {
            Some((_, positions)) => positions.push(*position),
            None => groups.push((holders, vec![*position])),
        }
    }
    let clauses: Vec<String> = groups
        .into_iter()
        .map(|(holders, positions)| {
            let seats = if holders.len() == 1 {
                "its seat"
            } else {
                "their seats"
            };
            if positions.len() == 1 {
                format!(
                    "position {} would cost {} {seats}",
                    positions[0],
                    and_list(holders)
                )
            } else {
                format!(
                    "positions {} would each cost {} {seats}",
                    and_list(&positions),
                    and_list(holders)
                )
            }
        })
        .collect();
    (!clauses.is_empty()).then(|| clauses.join("; "))
}

const ABSENT_FROM_SLICE: &str = "Execution is absent or parked; unpark it before moving it.";

/// One entry's own slice and the moves it can make, all judged against the
/// rows as they stand.
struct Slice<'a> {
    rows: &'a [StoredRow],
    facts: &'a HashMap<String, ExecutionFact>,
    cap: usize,
    execution_id: &'a str,
    /// Stored indices of the owner's unparked rows.
    slots: Vec<usize>,
    /// The mover's index in `slots`.
    from: usize,
    before: QueueState,
    /// The mover's shown position now.
    current: usize,
    free: Vec<usize>,
}

impl<'a> Slice<'a> {
    fn new(
        rows: &'a [StoredRow],
        facts: &'a HashMap<String, ExecutionFact>,
        cap: usize,
        owns: &dyn Fn(&str) -> bool,
        execution_id: &'a str,
    ) -> Result<Self, String> {
        let slots: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| (!row.parked && owns(&row.execution_id)).then_some(index))
            .collect();
        let from = slots
            .iter()
            .position(|index| rows[*index].execution_id == execution_id)
            .ok_or(ABSENT_FROM_SLICE)?;
        let now = shown(rows, facts, cap);
        let current = now.shown_position(execution_id).ok_or(ABSENT_FROM_SLICE)?;
        let free = now.free_positions(|item| owns(&item.execution_id));
        Ok(Self {
            rows,
            facts,
            cap,
            execution_id,
            slots,
            from,
            before: decide(rows, facts, cap),
            current,
            free,
        })
    }

    /// The rows with the mover in own slot `to`, its own slice shifted to make
    /// room, and the seats the shift released traded among its own entries.
    fn permuted(&self, to: usize) -> Vec<StoredRow> {
        let mut trial = self.rows.to_vec();
        let mut owned: Vec<StoredRow> = self
            .slots
            .iter()
            .map(|index| self.rows[*index].clone())
            .collect();
        let moved = owned.remove(self.from);
        owned.insert(to, moved);
        for (index, row) in self.slots.iter().zip(owned) {
            trial[*index] = row;
        }
        renumber(&mut trial);
        trade_slice_seats(&mut trial, self.facts, &self.before, self.cap);
        trial
    }

    fn place(&self, rows: &[StoredRow]) -> usize {
        shown(rows, self.facts, self.cap)
            .shown_position(self.execution_id)
            .expect("the moved entry stays listed")
    }

    /// The move to free position `target`: the rows after it and the place the
    /// entry shows at. Among slots that show it equally near, the stored slot
    /// nearest the number wins, so a waiter that cannot show above working
    /// seats shows at the place once it works again. A move to where it shows
    /// now may still re-rank it in stored order, but never at the cost of a
    /// seat: then it changes nothing, so its own position always takes none.
    fn trial(&self, target: usize) -> (Vec<StoredRow>, usize) {
        let to = (0..self.slots.len())
            .min_by_key(|to| {
                (
                    self.place(&self.permuted(*to)).abs_diff(target),
                    self.slots[*to].abs_diff(target - 1),
                )
            })
            .expect("the moved entry owns a slot");
        let rows = self.permuted(to);
        if target == self.current && !self.holders(&rows).is_empty() {
            return (self.rows.to_vec(), self.current);
        }
        let place = self.place(&rows);
        (rows, place)
    }

    /// Every other entry that runs now and would not run after `after`.
    fn holders(&self, after: &[StoredRow]) -> Vec<SeatHolder> {
        let after = decide(after, self.facts, self.cap);
        self.before
            .items
            .iter()
            .filter(|item| {
                item.runs
                    && item.execution_id != self.execution_id
                    && !after.runs(&item.execution_id)
            })
            .map(SeatHolder::of)
            .collect()
    }

    fn positions(&self) -> SlicePositions {
        let mut out = SlicePositions::default();
        for &position in &self.free {
            let (after, place) = self.trial(position);
            let holders = self.holders(&after);
            if holders.is_empty() {
                out.seat_free.push(position);
                if out.front_at.is_none_or(|front| place < front) {
                    out.front_at = Some(place);
                    out.front_target = Some(position);
                }
            } else {
                out.seat_taking.push(SeatTaking { position, holders });
            }
        }
        out
    }

    /// The owner's other seated entries: the ones a swap can name.
    fn seats(&self) -> Vec<SeatHolder> {
        self.slots
            .iter()
            .map(|index| &self.rows[*index].execution_id)
            .filter(|id| *id != self.execution_id)
            .filter_map(|id| self.before.item(id).filter(|item| item.runs))
            .map(SeatHolder::of)
            .collect()
    }

    /// The mover and `holder`, another own seated entry, trade stored slots,
    /// and the seat goes with the mover. `None` when `holder` is not one.
    fn swap(&self, holder: &str) -> Option<Vec<StoredRow>> {
        if holder == self.execution_id || !self.before.runs(holder) {
            return None;
        }
        let at = self
            .slots
            .iter()
            .copied()
            .find(|index| self.rows[*index].execution_id == holder)?;
        let mine = self.slots[self.from];
        let mut rows = self.rows.to_vec();
        rows.swap(mine, at);
        let (held, given) = (rows[mine].seat_place, rows[at].seat_place);
        rows[mine].seat_place = given;
        rows[at].seat_place = held;
        rows[mine].move_intent = false;
        rows[at].move_intent = false;
        renumber(&mut rows);
        Some(rows)
    }
}

/// The owner of `actor`'s slice: its project and thread.
fn actor_owns<'a>(
    actor: &'a super::placement::protection::Actor,
    facts: &'a HashMap<String, ExecutionFact>,
) -> impl Fn(&str) -> bool + 'a {
    move |id: &str| {
        facts.get(id).is_some_and(|fact| {
            actor.project_id.as_ref() == Some(&fact.project_id) && actor.thread_id == fact.thread_id
        })
    }
}

/// [`SlicePositions`] for `execution_id` in its own owner's slice (its
/// project and thread). `None` when it is parked or not listed.
pub fn slice_positions(
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
    execution_id: &str,
) -> Option<SlicePositions> {
    let owner = facts.get(execution_id)?;
    let owns = |id: &str| {
        facts.get(id).is_some_and(|fact| {
            fact.project_id == owner.project_id && fact.thread_id == owner.thread_id
        })
    };
    Slice::new(rows, facts, cap, &owns, execution_id)
        .ok()
        .map(|slice| slice.positions())
}

/// What planning an own-slice move found.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SliceOutcome {
    Planned(SlicePlan),
    /// The position is not free and the move does not retarget.
    NotFree,
    /// The move would cost these entries their seats and does not take seats.
    WouldTakeSeat {
        position: usize,
        holders: Vec<SeatHolder>,
        positions: SlicePositions,
    },
    /// A swap named an entry that is not one of the owner's other seated
    /// entries; these are.
    NotOwnSeat {
        seats: Vec<SeatHolder>,
    },
    /// A front move of an entry already at the front of its line.
    AlreadyFront {
        position: usize,
    },
}

impl SliceOutcome {
    #[cfg(test)]
    fn planned(self) -> Option<SlicePlan> {
        match self {
            Self::Planned(plan) => Some(plan),
            _ => None,
        }
    }
}

/// Permute the owner's own unparked slots without displacing another owner's
/// entry, trading only the seats the permutation releases. A position is a
/// one-based place in the shown list, as for every move: it is an own-slice
/// move when it is one of the owner's free positions, and the entry takes
/// whichever own slot shows it nearest that place. Any other place is
/// `NotFree`, or with `retarget` aims at the nearest free position instead.
/// Without `take_seat` no move costs another entry its seat: a free position
/// that would is refused as `WouldTakeSeat`, and a retarget considers only
/// positions that would not.
#[allow(clippy::too_many_arguments)]
fn plan_slice_move(
    rows: &mut Vec<StoredRow>,
    facts: &HashMap<String, ExecutionFact>,
    cap: usize,
    owns: &dyn Fn(&str) -> bool,
    execution_id: &str,
    goal: &SliceGoal,
    retarget: bool,
    take_seat: bool,
) -> Result<SliceOutcome, String> {
    if *goal == SliceGoal::Position(0) {
        return Err("Position must be positive.".into());
    }
    let slice = Slice::new(rows, facts, cap, owns, execution_id)?;
    let (after, plan) = match goal {
        SliceGoal::Swap(holder) => {
            let Some(after) = slice.swap(holder) else {
                return Ok(SliceOutcome::NotOwnSeat {
                    seats: slice.seats(),
                });
            };
            let place = slice.place(&after);
            (
                after,
                SlicePlan {
                    target: place,
                    place,
                },
            )
        }
        SliceGoal::Front => {
            let positions = slice.positions();
            let (front, target) = positions
                .front_at
                .zip(positions.front_target)
                .expect("the entry's own position takes no seat");
            if front == slice.current {
                return Ok(SliceOutcome::AlreadyFront { position: front });
            }
            let (after, place) = slice.trial(target);
            (after, SlicePlan { target, place })
        }
        SliceGoal::Position(position) => {
            let position = *position;
            let positions = slice.positions();
            let target = if let Some(taking) = positions.taking(position) {
                if !take_seat {
                    return Ok(SliceOutcome::WouldTakeSeat {
                        position,
                        holders: taking.holders.clone(),
                        positions,
                    });
                }
                position
            } else if positions.seat_free.contains(&position) {
                position
            } else if retarget {
                let pool = if take_seat {
                    positions.free()
                } else {
                    positions.seat_free.clone()
                };
                nearest_free_position(&pool, position).ok_or(ABSENT_FROM_SLICE)?
            } else {
                return Ok(SliceOutcome::NotFree);
            };
            let (after, place) = slice.trial(target);
            (after, SlicePlan { target, place })
        }
    };
    *rows = after;
    Ok(SliceOutcome::Planned(plan))
}

/// An owner can trade the seats its permutation released, not claim a
/// foreign seat. Newly funded entries enter the same selection as incumbents.
fn trade_slice_seats(
    rows: &mut [StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    before: &QueueState,
    cap: usize,
) {
    let mut freed = 0;
    let mut entrants = Vec::new();
    for (index, row) in rows
        .iter_mut()
        .filter(|row| !row.parked && facts.contains_key(&row.execution_id))
        .enumerate()
    {
        let Some(prior) = before.item(&row.execution_id).and_then(|item| item.rank) else {
            continue;
        };
        if row.rank as usize == prior {
            continue;
        }
        row.move_intent = false;
        if index >= cap && row.rank as usize > prior && row.seat_place > 0 {
            row.seat_place = 0;
            freed += 1;
        } else if index < cap && (row.rank as usize) < prior && row.seat_place == 0 {
            entrants.push(row);
        }
    }
    for row in entrants.into_iter().take(freed) {
        // The following decision assigns its actual display place.
        row.seat_place = 1;
    }
}

/// Park or unpark one row. Unparking returns it to the end of the list.
pub fn plan_park(rows: &mut Vec<StoredRow>, execution_id: &str, parked: bool) -> bool {
    let Some(from) = rows.iter().position(|row| row.execution_id == execution_id) else {
        return false;
    };
    if rows[from].parked == parked {
        return true;
    }
    let mut row = rows.remove(from);
    row.parked = parked;
    let listed = rows.iter().filter(|row| !row.parked).count();
    rows.insert(if parked { rows.len() } else { listed }, row);
    renumber(rows);
    true
}

fn renumber(rows: &mut [StoredRow]) {
    for (index, row) in rows.iter_mut().enumerate() {
        row.rank = index as i64 + 1;
    }
}

/// The fleet cap as settings hold it. Zero is not a setting: it clamps to one.
pub fn cap(orch: &Orchestrator) -> usize {
    orch.get_settings().max_concurrent_executions.max(1) as usize
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

const STORED_ROWS_SQL: &str =
    "SELECT execution_id, issue_id, rank, parked_at IS NOT NULL, project_id, owner_key, membership_id, demand, support, endorsed_by, seat_place, move_intent, admitted_at, external_wait, observed_group, head_of_line FROM run_queue ORDER BY rank, execution_id";

/// The live executions on this runner (`?1`) in one database that `$source`
/// names: each one's issue, its thread, and whether it is runnable now. A held
/// execution (waiting on an authored `after:` gate) is not read at all, so it
/// never joins the list until released, and a listed execution that is held
/// again before it launched leaves it. What each is doing is read beside it
/// from its jobs' stored activity. `$source` is the last conjunct, so a bound
/// list can follow it. `CROSS JOIN` keeps the executions driving the issue
/// lookup.
///
/// An execution the merge queue holds ([`merge_queue_held_sql!`]) is not
/// read either: dropping its fact is what releases its seat.
macro_rules! live_executions_sql {
    ($index:literal, $source:expr) => {
        concat!(
            "SELECT e.id, e.issue_id, i.parent_thread_id,
                    CASE WHEN ",
            cairn_db::runnable_execution_status_sql!(),
            " THEN 1 ELSE 0 END,
                    COALESCE(e.released_at, e.started_at), e.queue_state, i.project_id
               FROM executions e ",
            $index,
            " CROSS JOIN issues i ON i.id = e.issue_id
              WHERE e.lifecycle IN ('canonical', 'pending')
                AND COALESCE(e.runner_device_id, ?1) = ?1 AND ",
            cairn_db::live_execution_sql!(),
            " AND NOT (",
            cairn_db::gated_unreleased_sql!(),
            ") AND NOT (",
            merge_queue_held_sql!(),
            ") AND ",
            $source
        )
    };
}

/// True when execution `e`'s issue is in the merge queue's hands (tenet
/// 1547): it has an active entry (checked in, so nothing of the issue needs a
/// seat until it lands or is escalated), or an open queue fix whose repair is
/// another execution. The repair itself stays live. Expects an `executions`
/// row aliased `e`.
macro_rules! merge_queue_held_sql {
    () => {
        "EXISTS (SELECT 1 FROM merge_queue_entries held_entry
                  WHERE held_entry.issue_id = e.issue_id
                    AND held_entry.state IN ('queued', 'batched'))
         OR EXISTS (SELECT 1 FROM merge_queue_fixes held_fix
                     WHERE held_fix.issue_id = e.issue_id AND held_fix.state = 'open'
                       AND held_fix.execution_id <> e.id)"
    };
}

/// Whether execution `?2` of issue `?1` is held by the merge queue, the reason
/// a seated execution's loss is recorded as `merge_queue_checked_in`.
const MERGE_QUEUE_HELD_SQL: &str = concat!(
    "SELECT 1 FROM executions e WHERE e.id = ?2 AND e.issue_id = ?1 AND (",
    merge_queue_held_sql!(),
    ")"
);

/// The facts read touches only executions that can matter to the list. The
/// facts are consulted for a row the list already holds (to keep or drop it,
/// decide it, and record its state) and for a joiner, which must be runnable.
/// Any other live execution (complete, failed, cancelled or held, and not
/// listed) is never looked at, so reading it would only walk history. A
/// complete or failed execution on an unresolved issue does stay listed, since
/// its jobs can run again in place; it is read by its row's id.
///
/// The runnable half scans the partial `idx_executions_live`, whose predicate
/// the bound spells, so it costs the executions running now.
pub const RUNNABLE_EXECUTIONS_SQL: &str = live_executions_sql!(
    "INDEXED BY idx_executions_live",
    cairn_db::runnable_execution_status_sql!()
);

/// The listed half: the list's rows, by id, closed by [`listed_ids`]. No
/// `INDEXED BY`: the pinned Turso serves a forced index only through an
/// equality, and turns an `IN` list under the hint into a scan of the whole
/// index (docs/database.md). Unhinted, each id seeks the covering
/// `idx_executions_hold_facts`.
pub const LISTED_EXECUTIONS_SQL: &str = live_executions_sql!("", "e.id IN ");

/// Which of the listed ids this database knows at all, live or not, closed by
/// [`listed_ids`]. Unhinted for the same reason as [`LISTED_EXECUTIONS_SQL`].
pub const PRESENT_EXECUTIONS_SQL: &str = "SELECT e.id FROM executions e WHERE e.id IN ";

/// The bound id list that closes [`LISTED_EXECUTIONS_SQL`] or
/// [`PRESENT_EXECUTIONS_SQL`]: `count` values numbered from `?2`, after the
/// runner's `?1`.
pub fn listed_ids(count: usize) -> String {
    let markers: Vec<String> = (2..count + 2).map(|n| format!("?{n}")).collect();
    format!("({})", markers.join(", "))
}

#[derive(Debug, Clone)]
struct StoredMembership {
    project_id: String,
    owner_key: String,
    membership_id: String,
}

impl StoredMembership {
    fn needs_refresh(&self, fact: &ExecutionFact) -> bool {
        let owner = super::placement::projection::Owner {
            project_id: fact.project_id.clone(),
            thread_id: fact.thread_id.clone(),
        };
        self.membership_id.is_empty()
            || self.project_id != fact.project_id
            || self.owner_key != owner.key()
    }
}

async fn stored_state_conn(
    conn: &TrackedConnection,
) -> DbResult<(Vec<StoredRow>, HashMap<String, StoredMembership>)> {
    let mut rows = conn.query(STORED_ROWS_SQL, ()).await?;
    let mut out = Vec::new();
    let mut memberships = HashMap::new();
    while let Some(row) = rows.next().await? {
        let execution_id = row.text(0)?;
        memberships.insert(
            execution_id.clone(),
            StoredMembership {
                project_id: row.text(4)?,
                owner_key: row.text(5)?,
                membership_id: row.text(6)?,
            },
        );
        out.push(StoredRow {
            execution_id,
            issue_id: row.text(1)?,
            rank: row.i64(2)?,
            parked: row.i64(3)? != 0,
            seat_place: row.i64(10)?,
            move_intent: row.i64(11)? != 0,
            admitted_at: row.opt_i64(12)?,
            external_wait: row.opt_text(13)?,
            observed_group: row.opt_text(14)?,
            demand: u32::try_from(row.i64(7)?).unwrap_or(0),
            support: row.text(8)?.parse().unwrap_or_default(),
            endorsed_by: serde_json::from_str(&row.text(9)?).unwrap_or_default(),
            head_of_line: super::placement::head_of_line::HeadOfLine::decode(&row.text(15)?),
        });
    }
    Ok((out, memberships))
}

async fn stored_state(
    db: &LocalDb,
) -> DbResult<(Vec<StoredRow>, HashMap<String, StoredMembership>)> {
    db.read(|conn| Box::pin(async move { stored_state_conn(conn).await }))
        .await
}

pub async fn stored_rows(db: &LocalDb) -> DbResult<Vec<StoredRow>> {
    Ok(stored_state(db).await?.0)
}

/// The decision cause of an own-slice move. A seat it costs another entry is
/// an `own_slice_trade`, which the seat policy leaves no path to.
const SLICE_MOVE: &str = "slice_move";
/// The cause of an own-slice move allowed to take seats (`takeSeat`, or an
/// operator's approval): a seat it costs is `own_seat_taken`.
const SLICE_MOVE_TAKE_SEAT: &str = "slice_move_take_seat";

#[derive(Clone)]
struct DecisionStamp {
    runner_id: String,
    cause: &'static str,
    state: QueueState,
    /// The execution an explicit move named. Its own seat loss is the
    /// mover's choice, not a displacement by someone else.
    moved: Option<String>,
}

impl StoredMembership {
    fn thread(&self) -> Option<(String, String)> {
        serde_json::from_str::<super::placement::projection::Owner>(&self.owner_key)
            .ok()
            .and_then(|owner| owner.thread_id)
            .map(|thread| (self.project_id.clone(), thread))
    }
}

/// Seated entries waiting on someone, per (project, thread).
fn seated_waiters_by_thread(
    rows: &[StoredRow],
    memberships: &HashMap<String, StoredMembership>,
) -> HashMap<(String, String), i64> {
    let mut counts = HashMap::new();
    for row in rows
        .iter()
        .filter(|row| row.seat_place > 0 && row.external_wait.is_some())
    {
        if let Some(key) = memberships
            .get(&row.execution_id)
            .and_then(StoredMembership::thread)
        {
            *counts.entry(key).or_default() += 1;
        }
    }
    counts
}

async fn record_queue_decision_conn(
    conn: &TrackedConnection,
    previous: (Vec<StoredRow>, HashMap<String, StoredMembership>),
    stamp: &DecisionStamp,
    facts: &HashMap<String, ExecutionFact>,
    now: i64,
) -> DbResult<()> {
    let (mut before, old_memberships) = previous;
    for row in before.iter_mut().filter(|row| row.seat_place < 0) {
        if let Some(fact) = facts.get(&row.execution_id) {
            row.external_wait = fact.external_wait.map(str::to_owned);
            row.observed_group = Some(
                match (fact.activity, fact.external_wait) {
                    (Activity::Dormant, Some(_)) => "external",
                    (Activity::Dormant, None) => "idle",
                    _ => "machine",
                }
                .into(),
            );
        }
    }
    bootstrap(&mut before, facts, stamp.state.global_cap);
    let (after, memberships) = stored_state_conn(conn).await?;
    let old: HashMap<_, _> = before
        .iter()
        .map(|row| (row.execution_id.as_str(), row))
        .collect();
    let new: HashMap<_, _> = after
        .iter()
        .map(|row| (row.execution_id.as_str(), row))
        .collect();
    let external_total = |rows: &[StoredRow]| {
        rows.iter()
            .filter(|row| row.seat_place > 0 && row.external_wait.is_some())
            .count() as i64
    };
    let old_count = external_total(&before);
    let new_count = external_total(&after);
    let mut wakes = Vec::new();
    for row in &after {
        if let Some(prior) = old.get(row.execution_id.as_str()) {
            if prior.seat_place == 0
                && prior.external_wait.is_some()
                && row.observed_group.as_deref() == Some("machine")
                && row.external_wait.is_none()
                && !row.parked
            {
                wakes.push(row);
            }
        }
    }
    // `update_seats` renumbers seats by activity on every pass, so a seat
    // number moving is no decision. Only who holds a seat, how many seated
    // waiters each thread has, a wake, or the cap is journaled.
    let seated = |rows: &[StoredRow]| -> HashSet<String> {
        rows.iter()
            .filter(|row| row.seat_place > 0)
            .map(|row| row.execution_id.clone())
            .collect()
    };
    let seating_changed = seated(&before) != seated(&after);
    let old_pressure = seated_waiters_by_thread(&before, &old_memberships);
    let new_pressure = seated_waiters_by_thread(&after, &memberships);
    let mut last = conn
        .query(
            "SELECT cap FROM queue_decisions ORDER BY seq DESC LIMIT 1",
            (),
        )
        .await?;
    let last_cap = last.next().await?.map(|row| row.i64(0)).transpose()?;
    drop(last);
    let cap = stamp.state.global_cap as i64;
    if seating_changed || old_pressure != new_pressure || !wakes.is_empty() || last_cap != Some(cap)
    {
        let cause = match last_cap {
            Some(previous) if stamp.cause == "settle" && previous > cap => "cap_cut",
            Some(previous) if stamp.cause == "settle" && previous < cap => "cap_raise",
            _ => stamp.cause,
        };
        let mut inserted = conn.query(
            "INSERT INTO queue_decisions(runner_id,observed_at,cause,cap,prior_seated_external,seated_external)
             VALUES(?1,?2,?3,?4,?5,?6) RETURNING seq",
            params![stamp.runner_id.as_str(), now, cause, cap, old_count, new_count],
        ).await?;
        let seq = inserted
            .next()
            .await?
            .ok_or_else(|| {
                cairn_core_base::storage::DbError::internal(
                    "queue decision did not return its sequence",
                )
            })?
            .i64(0)?;
        drop(inserted);
        // The first decision records every known thread, zeros included;
        // after it, a thread gets a row only when its count changes, so its
        // latest row is always its current pressure.
        let threads: HashSet<(String, String)> = old_memberships
            .values()
            .chain(memberships.values())
            .filter_map(StoredMembership::thread)
            .chain(old_pressure.keys().cloned())
            .chain(new_pressure.keys().cloned())
            .collect();
        for (project, thread) in threads {
            let key = (project, thread);
            let count = new_pressure.get(&key).copied().unwrap_or(0);
            if last_cap.is_some() && old_pressure.get(&key).copied().unwrap_or(0) == count {
                continue;
            }
            let (project, thread) = key;
            conn.execute(
                "INSERT INTO queue_thread_pressure(seq,runner_id,project_id,thread_id,seated_external,observed_at)
                 VALUES(?1,?2,?3,?4,?5,?6)",
                params![seq, stamp.runner_id.as_str(), project, thread, count, now],
            ).await?;
        }
        for row in before.iter().filter(|row| row.seat_place > 0) {
            if new
                .get(row.execution_id.as_str())
                .is_some_and(|next| next.seat_place > 0)
            {
                continue;
            }
            let Some(member) = old_memberships.get(&row.execution_id) else {
                continue;
            };
            if member.membership_id.is_empty() {
                continue;
            }
            let next = new.get(row.execution_id.as_str());
            let place = stamp
                .state
                .item(&row.execution_id)
                .and_then(QueueItem::in_line)
                .map(|n| n as i64);
            let held = if facts.contains_key(&row.execution_id) {
                false
            } else {
                let mut found = conn
                    .query(
                        MERGE_QUEUE_HELD_SQL,
                        params![row.issue_id.as_str(), row.execution_id.as_str()],
                    )
                    .await?;
                found.next().await?.is_some()
            };
            let loss_cause = if held {
                "merge_queue_checked_in"
            } else if stamp.moved.as_deref() == Some(row.execution_id.as_str()) {
                "self_demotion"
            } else if stamp.cause == SLICE_MOVE_TAKE_SEAT {
                "own_seat_taken"
            } else if stamp.cause == SLICE_MOVE {
                "own_slice_trade"
            } else {
                "seat_displacement"
            };
            conn.execute(
                "INSERT INTO queue_seat_losses(loss_decision_id,runner_id,project_id,execution_id,
                    membership_id,seat_epoch,prior_place,effective_place,old_group,new_group,cause)
                 VALUES(?1,?2,?3,?4,?5,COALESCE((SELECT seat_epoch FROM run_queue WHERE execution_id=?4),0),?6,?7,?8,?9,?10)",
                params![seq, stamp.runner_id.as_str(), member.project_id.as_str(), row.execution_id.as_str(),
                    member.membership_id.as_str(), row.seat_place, place,
                    row.observed_group.as_deref().unwrap_or("unknown"),
                    next.and_then(|row| row.observed_group.as_deref()), loss_cause],
            ).await?;
        }
        for row in wakes {
            if let Some(member) = memberships.get(&row.execution_id) {
                conn.execute(
                    "INSERT INTO queue_unseated_wakes(runner_id,project_id,membership_id,wait_cycle,ready_at,seated_at)
                     VALUES(?1,?2,?3,?4,?5,CASE WHEN ?6>0 THEN ?5 END)",
                    params![stamp.runner_id.as_str(), member.project_id.as_str(), member.membership_id.as_str(),
                        seq, now, row.seat_place],
                ).await?;
            }
        }
    }
    for (id, member) in old_memberships {
        let next = new.get(id.as_str());
        let seated = next.is_some_and(|row| row.seat_place > 0);
        let abandoned = next.is_none_or(|row| row.parked || row.external_wait.is_some());
        if seated || abandoned {
            conn.execute(
                "UPDATE queue_unseated_wakes
                 SET seated_at=CASE WHEN ?3 THEN ?2 END, closed_at=CASE WHEN NOT ?3 THEN ?2 END
                 WHERE membership_id=?1 AND seated_at IS NULL AND closed_at IS NULL",
                params![member.membership_id.as_str(), now, i64::from(seated)],
            )
            .await?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write_rows(
    db: &LocalDb,
    rows: Vec<StoredRow>,
    dropped: Vec<String>,
    inherited: HashMap<String, String>,
    facts: HashMap<String, ExecutionFact>,
    demand: super::placement::demand::Effects,
    stamp: Option<DecisionStamp>,
    now: i64,
) -> DbResult<()> {
    db.write(move |conn| {
        let (rows, dropped, inherited, facts, demand) = (
            rows.clone(),
            dropped.clone(),
            inherited.clone(),
            facts.clone(),
            demand.clone(),
        );
        let stamp = stamp.clone();
        Box::pin(async move {
            let previous = stored_state_conn(conn).await?;
            write_rows_conn(conn, &rows, &dropped, &inherited, &facts, now).await?;
            if let Some(stamp) = stamp {
                record_queue_decision_conn(conn, previous, &stamp, &facts, now).await?;
            }
            super::placement::demand::record_conn(conn, &demand, now).await?;
            Ok(())
        })
    })
    .await
}

/// Persists the canonical list inside the caller's private transaction.
pub(super) async fn write_rows_conn(
    conn: &TrackedConnection,
    rows: &[StoredRow],
    dropped: &[String],
    inherited: &HashMap<String, String>,
    facts: &HashMap<String, ExecutionFact>,
    now: i64,
) -> DbResult<()> {
    let (previous, memberships) = stored_state_conn(conn).await?;
    let previous: HashMap<_, _> = previous
        .into_iter()
        .map(|row| (row.execution_id.clone(), row))
        .collect();
    for id in dropped {
        let mut memberships = conn
            .query(
                "SELECT membership_id FROM run_queue WHERE execution_id=?1",
                params![id.as_str()],
            )
            .await?;
        let membership = memberships
            .next()
            .await?
            .map(|row| row.text(0))
            .transpose()?;
        drop(memberships);
        if let Some(membership) = membership {
            cairn_db::storage::queue_evidence::retire_membership_conn(conn, id, &membership, now)
                .await?;
        }
        conn.execute(
            "DELETE FROM run_queue WHERE execution_id = ?1",
            params![id.as_str()],
        )
        .await?;
    }
    for row in rows {
        if previous.get(&row.execution_id) == Some(row) {
            continue;
        }
        // A fact change bumps the version like a move: it changes the
        // entry's tier, so an in-flight placement must retry.
        conn.execute(
            "INSERT INTO run_queue(execution_id, issue_id, rank, parked_at, added_at, demand, support, endorsed_by, seat_place, move_intent, external_wait, observed_group, head_of_line)
                     VALUES (?1, ?2, ?3, CASE WHEN ?4 THEN ?5 END, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                     ON CONFLICT(execution_id) DO UPDATE SET
                       version = run_queue.version + CASE WHEN run_queue.rank<>excluded.rank OR (run_queue.parked_at IS NULL)<> (?4=0) OR run_queue.demand<>excluded.demand OR run_queue.support<>excluded.support OR run_queue.endorsed_by<>excluded.endorsed_by OR run_queue.head_of_line<>excluded.head_of_line THEN 1 ELSE 0 END,
                       rank = excluded.rank,
                       demand = excluded.demand,
                       head_of_line = excluded.head_of_line,
                       support = excluded.support,
                       endorsed_by = excluded.endorsed_by,
                       seat_epoch = run_queue.seat_epoch + CASE WHEN
                         (run_queue.seat_place>0)<>(excluded.seat_place>0)
                         OR (run_queue.parked_at IS NULL)<>(?4=0) THEN 1 ELSE 0 END,
                       seat_place = excluded.seat_place,
                       move_intent = excluded.move_intent,
                       external_wait = excluded.external_wait,
                       observed_group = excluded.observed_group,
                       parked_at = CASE WHEN ?4 THEN COALESCE(run_queue.parked_at, ?5) END",
            params![
                row.execution_id.as_str(),
                row.issue_id.as_str(),
                row.rank,
                i64::from(row.parked),
                now,
                i64::from(row.demand),
                if row.support == Default::default() { String::new() } else { row.support.to_string() },
                serde_json::to_string(&row.endorsed_by).expect("thread ids serialize"),
                row.seat_place,
                i64::from(row.move_intent),
                row.external_wait.as_deref(),
                row.observed_group.as_deref(),
                super::placement::head_of_line::HeadOfLine::encode(row.head_of_line.as_ref()),
            ],
        )
        .await?;
    }
    for row in rows {
        if let Some(fact) = facts.get(&row.execution_id) {
            if memberships
                .get(&row.execution_id)
                .is_some_and(|membership| !membership.needs_refresh(fact))
            {
                continue;
            }
            super::placement::store::join_conn(
                conn,
                &row.execution_id,
                &row.issue_id,
                &super::placement::projection::Owner {
                    project_id: fact.project_id.clone(),
                    thread_id: fact.thread_id.clone(),
                },
                now,
                !previous.contains_key(&row.execution_id),
                inherited.get(&row.execution_id).map(String::as_str),
            )
            .await?;
        }
    }
    Ok(())
}

/// Where each live execution lives, and the queue state its row last
/// recorded (`executions.queue_state`).
pub(super) type Located = HashMap<String, (Arc<LocalDb>, Option<String>)>;

/// One live execution's fact and the queue state its row last recorded.
type LiveRow = (ExecutionFact, Option<String>);

async fn external_wait(
    conn: &TrackedConnection,
    id: &str,
    issue_id: &str,
) -> DbResult<Option<&'static str>> {
    let mut rows = conn
        .query(
            "SELECT CASE
               WHEN EXISTS (SELECT 1 FROM jobs j WHERE j.execution_id=?1
                   AND (j.open_questions>0 OR j.open_permissions>0 OR EXISTS (
                     SELECT 1 FROM agent_waits w WHERE w.job_id=j.id
                       AND w.kind='operator_request' AND w.state='pending'))) THEN 'person'
               WHEN EXISTS (SELECT 1 FROM jobs j JOIN provider_limit_holds h ON h.job_id=j.id
                   WHERE j.execution_id=?1 AND h.state='active' AND h.resume_gate IS NOT NULL)
                   THEN 'provider decision'
               WHEN EXISTS (SELECT 1 FROM merge_requests WHERE issue_id=?2 AND status='open')
                   THEN 'review'
             END",
            params![id, issue_id],
        )
        .await?;
    let reason = rows
        .next()
        .await?
        .map(|row| row.opt_text(0))
        .transpose()?
        .flatten();
    drop(rows);
    match reason.as_deref() {
        Some("person") => return Ok(Some("person")),
        Some("provider decision") => return Ok(Some("provider decision")),
        Some("review") => return Ok(Some("review")),
        _ => {}
    }
    let scope = super::approvals::ApprovalScope::Issues(vec![issue_id.to_owned()]);
    let approvals = super::approvals::pending_approvals_conn(conn, &scope).await?;
    Ok((!approvals.is_empty()).then_some("review"))
}

/// Read one statement's live executions into `live`. A runnable listed
/// execution comes back from both halves; it is the same row both times.
async fn read_live(
    conn: &TrackedConnection,
    sql: &str,
    values: Vec<cairn_db::turso::Value>,
    live: &mut HashMap<String, LiveRow>,
) -> DbResult<()> {
    let mut rows = conn.query(sql, values).await?;
    while let Some(row) = rows.next().await? {
        live.insert(
            row.text(0)?,
            (
                ExecutionFact {
                    issue_id: row.text(1)?,
                    project_id: row.text(6)?,
                    thread_id: row.opt_text(2)?,
                    joinable: row.i64(3)? != 0,
                    since: row.opt_i64(4)?.unwrap_or(0),
                    activity: Activity::Dormant,
                    external_wait: None,
                },
                row.opt_text(5)?,
            ),
        );
    }
    Ok(())
}

/// The live executions on this runner the list can need, across every open
/// database (see [`RUNNABLE_EXECUTIONS_SQL`]), and which of the listed
/// executions those databases know of at all.
pub async fn execution_facts(
    orch: &Orchestrator,
    stored: &[StoredRow],
) -> Result<(HashMap<String, ExecutionFact>, HashSet<String>, Located), String> {
    use cairn_db::turso::Value;
    let device = orch.anon_device_manager.device_id();
    let mut facts = HashMap::new();
    let mut known = HashSet::new();
    let mut located = Located::new();
    let ids: Vec<String> = stored.iter().map(|row| row.execution_id.clone()).collect();
    let admitted: HashSet<String> = stored
        .iter()
        .filter(|row| row.admitted_at.is_some())
        .map(|row| row.execution_id.clone())
        .collect();
    for db in orch.db.all_dbs().await {
        let (device, ids, admitted) = (device.clone(), ids.clone(), admitted.clone());
        let (live, present) = db
            .read(move |conn| {
                let (device, ids, admitted) = (device.clone(), ids.clone(), admitted.clone());
                Box::pin(async move {
                    let mut live = HashMap::new();
                    read_live(
                        conn,
                        RUNNABLE_EXECUTIONS_SQL,
                        vec![Value::Text(device.clone())],
                        &mut live,
                    )
                    .await?;
                    let mut present = Vec::new();
                    for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                        let values: Vec<Value> = std::iter::once(&device)
                            .chain(chunk)
                            .map(|value| Value::Text(value.clone()))
                            .collect();
                        let list = listed_ids(chunk.len());
                        read_live(
                            conn,
                            &format!("{LISTED_EXECUTIONS_SQL}{list}"),
                            values.clone(),
                            &mut live,
                        )
                        .await?;
                        let mut rows = conn
                            .query(&format!("{PRESENT_EXECUTIONS_SQL}{list}"), values)
                            .await?;
                        while let Some(row) = rows.next().await? {
                            present.push(row.text(0)?);
                        }
                    }
                    let doing = cairn_db::stored_status::jobs::non_dormant_executions(conn).await?;
                    for (id, (fact, _)) in &mut live {
                        if let Some(activity) = doing.get(id.as_str()) {
                            fact.activity = *activity;
                        } else if cairn_workflow::advancement::has_ready_pending_job_conn(conn, id)
                            .await?
                        {
                            fact.activity = if admitted.contains(id) {
                                Activity::Active
                            } else {
                                Activity::Wanting
                            };
                        } else if cairn_workflow::advancement::has_owed_action_conn(conn, id)
                            .await?
                        {
                            fact.activity = Activity::Active;
                        }
                        if fact.activity == Activity::Dormant {
                            fact.external_wait = external_wait(conn, id, &fact.issue_id).await?;
                        }
                    }
                    Ok((live, present))
                })
            })
            .await
            .map_err(|error| format!("failed to read the run queue's executions: {error}"))?;
        known.extend(present);
        for (id, (fact, queue_state)) in live {
            known.insert(id.clone());
            located.insert(id.clone(), (db.clone(), queue_state));
            facts.insert(id, fact);
        }
    }
    Ok((facts, known, located))
}

/// The queue state an issue's status projection reads from its execution:
/// `queued` while it is below the line with work due or being displaced,
/// `parked` when parked, none when it is seated, paced or has nothing due (it
/// then reads as what it waits on).
pub fn recorded_state(item: &QueueItem) -> Option<&'static str> {
    match (item.parked, item.runs, item.activity) {
        (true, _, _) => Some("parked"),
        (false, false, Activity::Wanting | Activity::Active) if !item.paced => Some("queued"),
        _ => None,
    }
}

/// Record each execution's queue state where its issue's status is projected,
/// and re-project that status, only where it changed. The queue is the one
/// writer of `executions.queue_state`. Returns how many it wrote.
async fn record_states(state: &QueueState, located: &Located) -> usize {
    let mut records = 0;
    for item in &state.items {
        let Some((db, recorded)) = located.get(&item.execution_id) else {
            continue;
        };
        let want = recorded_state(item);
        if recorded.as_deref() == want {
            continue;
        }
        let (execution, issue, want) = (
            item.execution_id.clone(),
            item.issue_id.clone(),
            want.map(str::to_owned),
        );
        let written = db
            .write(move |conn| {
                let (execution, issue, want) = (execution.clone(), issue.clone(), want.clone());
                Box::pin(async move {
                    conn.execute(
                        "UPDATE executions SET queue_state = ?2 WHERE id = ?1",
                        params![execution.as_str(), want.as_deref()],
                    )
                    .await?;
                    cairn_workflow::transitions::outcome::recompute_issue_status_conn(conn, &issue)
                        .await?;
                    Ok(())
                })
            })
            .await;
        match written {
            Ok(()) => records += 1,
            Err(error) => log::warn!(
                "run queue could not record the state of execution {}: {error}",
                item.execution_id
            ),
        }
    }
    records
}

/// Where one settle spent its time, for the gate sweep's pass line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SettleTimings {
    /// Waiting for [`QUEUE_LOCK`].
    pub wait_ms: u64,
    /// Holding it: reading, deciding and storing the list.
    pub lock_ms: u64,
    /// The part of `lock_ms` spent reading the executions' facts.
    pub facts_ms: u64,
    /// Acting on the decision, after the lock is released.
    pub act_ms: u64,
    /// Queue states projected during the locked pass.
    pub act_records: usize,
    /// Seated executions whose held work the act resumed.
    pub act_resumes: usize,
    /// The part of `act_ms` spent resuming them.
    pub act_resume_ms: u64,
    /// Unseated executions with active work the act displaced.
    pub act_displacements: usize,
}

fn elapsed_ms(since: std::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// What one locked pass found and how long it took.
struct Pass {
    state: QueueState,
    new_seat: bool,
    located: Located,
    timings: SettleTimings,
}

/// Read the list, bring its membership up to date,
/// derive demand when `derive_demand` (settle passes only), then store the
/// decision and settle the paced grants above it. A launch may contribute
/// readiness, never a competitive claim. `caller` names the pass in its DEBUG
/// timing line.
async fn under_lock(
    orch: &Orchestrator,
    caller: &'static str,
    derive_demand: bool,
    launch: Option<super::pacing::Launch<'_>>,
) -> Result<Pass, String> {
    let launching = launch.map(|launch| launch.execution_id);
    let waited = std::time::Instant::now();
    let _guard = QUEUE_LOCK.lock().await;
    let wait_ms = elapsed_ms(waited);
    let locked = std::time::Instant::now();
    let local = orch.db.local.clone();
    let (mut stored, memberships) = stored_state(&local)
        .await
        .map_err(|error| format!("failed to read the run queue: {error}"))?;
    let before = stored.clone();
    let facts_started = std::time::Instant::now();
    let (mut facts, known, located) = execution_facts(orch, &stored).await?;
    if let Some(fact) = launching.and_then(|id| facts.get_mut(id)) {
        if fact.activity == Activity::Dormant {
            fact.activity = Activity::Wanting;
        }
    }
    let facts_ms = elapsed_ms(facts_started);
    let fleet_cap = cap(orch);
    bootstrap(&mut stored, &facts, fleet_cap);
    let incumbent_before = stored.clone();
    let Membership {
        mut rows,
        dropped,
        inherited,
        ..
    } = plan_membership(stored, &facts, &known);
    let mut demand = super::placement::demand::Effects::default();
    if derive_demand {
        // A failed read leaves the order and the counts as they stand; the
        // next settle derives them again.
        match super::placement::demand::derive(
            orch,
            &incumbent_before,
            &mut rows,
            &facts,
            &known,
            &inherited,
            &located,
            fleet_cap,
        )
        .await
        {
            Ok(effects) => demand = effects,
            Err(error) => log::warn!("run queue could not derive demand: {error}"),
        }
    }
    let mut state = update_seats(&mut rows, &facts, fleet_cap);
    let metadata_changed = rows.iter().any(|row| {
        facts.get(&row.execution_id).is_some_and(|fact| {
            memberships
                .get(&row.execution_id)
                .is_none_or(|membership| membership.needs_refresh(fact))
        })
    });
    let cap_changed = local
        .query_opt_i64(
            "SELECT cap FROM queue_decisions ORDER BY seq DESC LIMIT 1",
            (),
        )
        .await
        .map_err(|error| format!("failed to read the last queue cap: {error}"))?
        != Some(fleet_cap as i64);
    if rows != before
        || !dropped.is_empty()
        || metadata_changed
        || !demand.is_empty()
        || cap_changed
    {
        // Inline under the lock: a caller under a deadline runs this whole
        // pass on its own task instead (`cairn_common::task::to_completion`).
        write_rows(
            &local,
            rows.clone(),
            dropped,
            inherited,
            facts.clone(),
            demand,
            Some(DecisionStamp {
                runner_id: orch.anon_device_manager.device_id(),
                cause: caller,
                state: state.clone(),
                moved: None,
            }),
            orch.services.clock.now(),
        )
        .await
        .map_err(|error| format!("failed to store the run queue: {error}"))?;
    }
    // A prepared or pending job is not evidence of admission. Only this
    // launch gate can establish it, after the decision commits its seat.
    if let Some(id) = launching.filter(|id| state.runs(id)) {
        local
            .execute(
                "UPDATE run_queue SET admitted_at=?2
                 WHERE execution_id=?1 AND membership_id<>'' AND seat_place>0
                   AND parked_at IS NULL AND admitted_at IS NULL",
                params![id, orch.services.clock.now()],
            )
            .await
            .map_err(|error| format!("failed to record first queue admission: {error}"))?;
    }
    let new_paced =
        match super::pacing::settle_grants(orch, &mut state, &facts, &located, launch).await {
            Ok(granted) => granted,
            Err(error) => {
                log::warn!("run queue could not settle paced grants: {error}");
                super::pacing::mark_stored(orch, &mut state).await;
                false
            }
        };
    // Readers of the reconciled list must not observe an older waiting-state
    // projection until a later settle happens to act on this same decision.
    let records = Box::pin(record_states(&state, &located)).await;
    let lock_ms = elapsed_ms(locked);
    log::debug!(
        "run queue pass caller={caller} wait_ms={wait_ms} lock_ms={lock_ms} facts_ms={facts_ms} live={}",
        facts.len()
    );
    let new_seat = new_paced
        || state.items.iter().filter(|item| item.runs).any(|item| {
            !incumbent_before
                .iter()
                .any(|row| row.execution_id == item.execution_id && row.seat_place > 0)
        });
    Ok(Pass {
        state,
        new_seat,
        located,
        timings: SettleTimings {
            wait_ms,
            lock_ms,
            facts_ms,
            act_records: records,
            ..SettleTimings::default()
        },
    })
}

/// The list as it stands, membership brought up to date. This is also the
/// decision a launch asks ([`crate::orchestrator::wakes::queue_job_refusal`])
/// and the one settle uses. Reads do not derive demand; they use the stored
/// priority and commit seat changes under the same lock as settle.
pub async fn read(orch: &Orchestrator) -> Result<QueueState, String> {
    Ok(under_lock(orch, "read", false, None).await?.state)
}

/// The decision a launch of `job_id` asks, which may grant or bind the
/// execution's paced admission on the account that job would run on.
pub(crate) fn read_for_launch<'a>(
    orch: &'a Orchestrator,
    execution_id: &'a str,
    job_id: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<QueueState, String>> + Send + 'a>> {
    Box::pin(async move {
        let launch = super::pacing::Launch {
            execution_id,
            job_id,
        };
        let pass = under_lock(orch, "launch", false, Some(launch)).await?;
        if pass.new_seat {
            let orch = orch.clone();
            // The caller may still own its job's launch lock. Do not await
            // effects that can acquire that lock while returning from the gate.
            cairn_common::task::spawn(async move {
                if let Err(error) = settle(&orch).await {
                    log::warn!("Queue settle after launch admission failed: {error}");
                }
            });
        }
        Ok(pass.state)
    })
}

/// A premise effect revalidates the seated set under the same authority as
/// placement. Keep this guard only through recording local obligations, never
/// through model work or an announcement.
pub(in crate::execution) async fn placement_boundary(
    orch: &Orchestrator,
) -> Result<(tokio::sync::MutexGuard<'static, ()>, QueueState), String> {
    let guard = QUEUE_LOCK.lock().await;
    let stored = stored_rows(&orch.db.local)
        .await
        .map_err(|error| error.to_string())?;
    let (facts, _, _) = execution_facts(orch, &stored).await?;
    let state = decide(&stored, &facts, cap(orch));
    Ok((guard, state))
}

/// The prepared launch is persisted on the runner that owns the queue.
pub(crate) async fn publish_prepared_admission(
    db: &LocalDb,
    request: cairn_core_base::storage::NewAdmissionRequest,
    launch: cairn_core_base::storage::PreparedOrdinaryLaunch,
    network_wait: Option<cairn_core_base::storage::HostOfflineHold>,
    route: Option<(&str, Option<&str>)>,
) -> DbResult<()> {
    let _queue = QUEUE_LOCK.lock().await;
    cairn_core_base::storage::enqueue_prepared_ordinary_launch(
        db,
        request,
        launch,
        network_wait,
        route,
    )
    .await
    .map(|_| ())
}

/// Fence a displacement against the current queue membership and the seat
/// epoch. Unseating again after a reseat must not authorize an old hold, and
/// a paced grant is not unseated work: it is never displaced for want of a
/// seat, and its queued launches promote.
pub(crate) async fn displacement_boundary(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<(tokio::sync::MutexGuard<'static, ()>, Option<(String, bool)>), String> {
    let guard = QUEUE_LOCK.lock().await;
    let boundary = orch
        .db
        .local
        .query_opt(
            "SELECT membership_id,seat_epoch,parked_at IS NOT NULL
             FROM run_queue WHERE execution_id=?1 AND membership_id<>'' AND seat_place=0
               AND (paced_grant IS NULL OR parked_at IS NOT NULL)",
            params![execution_id],
            |row| {
                Ok((
                    format!("{}:{}", row.text(0)?, row.i64(1)?),
                    row.i64(2)? != 0,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok((guard, boundary))
}

/// The paced delivery fence ([`super::pacing::fence`]) under the queue lock:
/// whether a launch of `job_id`'s `turn_id` may run on `account_id` as far as
/// a paced grant is concerned. `Err` carries the queue's refusal.
pub(crate) async fn paced_delivery_fence(
    orch: &Orchestrator,
    execution_id: &str,
    job_id: &str,
    turn_id: Option<&str>,
    account_id: Option<&str>,
) -> Result<super::pacing::Admitted, String> {
    let _guard = QUEUE_LOCK.lock().await;
    super::pacing::fence(orch, execution_id, job_id, turn_id, account_id).await
}

/// Run `claim`, the act that hands a prepared launch its turn, while the
/// queue's admission of it still stands: under the queue lock, the execution
/// must hold a seat or a paced grant the delivery fence upholds
/// ([`super::pacing::fence`], which also records the grant on `turn_id`).
/// `Ok(None)` when it no longer does, and nothing was claimed: a park, a lost
/// seat or a revoked grant that lands before the claim leaves the prompt
/// unsent, and one that lands after it finds the turn already claimed and
/// lets it drain. The caller holds the job's launch lock, taken before this
/// one everywhere.
pub(crate) fn claim_under_queue<T: Send>(
    orch: &Orchestrator,
    execution_id: &str,
    job_id: &str,
    turn_id: &str,
    account_id: Option<&str>,
    claim: impl FnOnce() -> Result<T, String> + Send,
) -> Result<Option<T>, String> {
    cairn_core_base::storage::run_db_blocking(|| async move {
        let (_queue, boundary) = displacement_boundary(orch, execution_id).await?;
        if boundary.is_some() {
            return Ok(None);
        }
        if super::pacing::fence(orch, execution_id, job_id, Some(turn_id), account_id)
            .await
            .is_err()
        {
            return Ok(None);
        }
        claim().map(Some)
    })
}

/// The move result reports lost seats from its own locked snapshot, never
/// from a second queue read after another mutation could have intervened.
#[derive(Debug)]
pub struct QueueChange {
    pub state: QueueState,
    pub lost_seats: Vec<QueueItem>,
    /// Entries the change seated that held no seat before it, such as the
    /// entry that fills a seat the moved entry gave up.
    pub gained_seats: Vec<QueueItem>,
    pub own_slice: bool,
    pub from_position: Option<usize>,
    pub ask_filed: bool,
    /// The free position an own-slice move aimed at in place of the one asked
    /// for, which was not free. When it is `from_position`, nothing moved.
    pub retargeted: Option<usize>,
    /// After an own-slice move, the moved entry's free positions by what a
    /// further move would cost, for the reply to offer.
    pub positions: Option<SlicePositions>,
}

/// What an own-slice move did.
#[derive(Debug)]
pub enum SliceMove {
    Applied(QueueChange),
    /// The position is not one of the owner's free positions and the move was
    /// exact: nothing was written.
    NeedsApproval,
    /// The move would cost `holders` their seats and did not carry
    /// `takeSeat`: nothing was written, pinned or asked. `positions` is the
    /// entry's free positions as they stand.
    WouldTakeSeat {
        position: usize,
        holders: Vec<SeatHolder>,
        positions: SlicePositions,
        /// Where the entry shows now.
        from: Option<usize>,
    },
    /// A swap named an entry that is not one of the owner's other seated
    /// entries; `seats` are. Nothing was written.
    NotOwnSeat {
        seats: Vec<SeatHolder>,
    },
    /// A `"front"` move of an entry already showing at the front of its
    /// line: nothing was written, re-ranked or pinned.
    AlreadyFront {
        position: usize,
    },
}

impl std::ops::Deref for QueueChange {
    type Target = QueueState;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

#[derive(Clone)]
pub(crate) struct VerifiedQueueStop {
    runner_id: String,
    project_id: String,
    membership_id: String,
    decision: i64,
    cause: String,
    waiters: i64,
}

/// Called with the queue guard from `displacement_boundary` still held. The
/// waiter count is the losing decision's: whether the rule held is a fact of
/// that decision, not of whatever the line looks like when the turn yields.
pub(crate) async fn verified_stop(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Option<VerifiedQueueStop>, String> {
    let evidence = orch
        .db
        .local
        .query_opt(
            "SELECT l.runner_id,l.project_id,l.membership_id,l.loss_decision_id,l.cause,
                 d.seated_external
         FROM run_queue q JOIN queue_seat_losses l
          ON l.membership_id=q.membership_id AND l.seat_epoch=q.seat_epoch
         JOIN queue_decisions d ON d.seq=l.loss_decision_id
         WHERE q.execution_id=?1 AND q.seat_place=0 AND q.parked_at IS NULL
         ORDER BY l.loss_decision_id DESC LIMIT 1",
            params![execution_id],
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.i64(3)?,
                    row.text(4)?,
                    row.i64(5)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((runner_id, project_id, membership_id, decision, cause, waiters)) = evidence else {
        return Ok(None);
    };
    Ok(Some(VerifiedQueueStop {
        runner_id,
        project_id,
        membership_id,
        decision,
        cause,
        waiters,
    }))
}

impl VerifiedQueueStop {
    pub(crate) async fn record_conn(
        &self,
        conn: &TrackedConnection,
        turn_id: &str,
        now: i64,
    ) -> DbResult<()> {
        conn.execute(
            "INSERT OR IGNORE INTO queue_turn_stop_outbox(turn_id,runner_id,project_id,membership_id,
                loss_decision_id,stopped_at,cause,seated_external_at_decision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![turn_id, self.runner_id.as_str(), self.project_id.as_str(), self.membership_id.as_str(),
                self.decision, now, self.cause.as_str(), self.waiters],
        ).await?;
        Ok(())
    }
}

const QUEUE_MEASUREMENT_RETENTION_SECONDS: i64 = 30 * 86_400;

async fn prune_queue_measurements(db: &LocalDb, cutoff: i64) -> DbResult<()> {
    db.write(move |conn| Box::pin(async move {
        for sql in [
            "DELETE FROM queue_coverage WHERE rowid IN
               (SELECT rowid FROM queue_coverage WHERE observed_through<?1 LIMIT 256)",
            "DELETE FROM queue_turn_stops WHERE turn_id IN
               (SELECT turn_id FROM queue_turn_stops WHERE stopped_at<?1 LIMIT 256)",
            "DELETE FROM queue_unseated_wakes WHERE rowid IN
               (SELECT rowid FROM queue_unseated_wakes WHERE COALESCE(seated_at,closed_at)<?1 LIMIT 256)",
            "DELETE FROM queue_thread_pressure WHERE rowid IN
               (SELECT p.rowid FROM queue_thread_pressure p WHERE p.observed_at<?1
                AND EXISTS (SELECT 1 FROM queue_thread_pressure n
                 WHERE n.project_id=p.project_id AND n.thread_id=p.thread_id
                   AND n.runner_id=p.runner_id AND n.seq>p.seq) LIMIT 256)",
            "DELETE FROM queue_decisions WHERE seq IN
               (SELECT d.seq FROM queue_decisions d WHERE d.observed_at<?1
                 AND NOT EXISTS (SELECT 1 FROM queue_unseated_wakes w WHERE w.wait_cycle=d.seq)
                 AND NOT EXISTS (SELECT 1 FROM queue_thread_pressure p WHERE p.seq=d.seq)
                 AND NOT EXISTS (SELECT 1 FROM queue_seat_losses l JOIN run_queue q
                 ON q.membership_id=l.membership_id AND q.seat_epoch=l.seat_epoch
                 WHERE l.loss_decision_id=d.seq) LIMIT 256)",
        ] {
            conn.execute(sql, params![cutoff]).await?;
        }
        Ok(())
    })).await
}

/// Extend this runner's current coverage interval to `now`, or start a new
/// one when the last observation is older than the sweeper's own stall
/// threshold. The gate sweep settles at least every minute, so a longer gap
/// is a stalled, sleeping or stopped runner: an outage, not an observed zero.
async fn observe_coverage(db: &LocalDb, runner: String, now: i64) -> DbResult<()> {
    let tolerance = super::gates::pulse::STALL_AFTER_S;
    db.write(move |conn| {
        let runner = runner.clone();
        Box::pin(async move {
            let advanced = conn.execute(
                "UPDATE queue_coverage SET observed_through=?2
                 WHERE runner_id=?1 AND started_at=(SELECT MAX(started_at) FROM queue_coverage WHERE runner_id=?1)
                   AND observed_through BETWEEN ?2-?3 AND ?2",
                params![runner.as_str(), now, tolerance],
            ).await?;
            if advanced == 0 {
                conn.execute(
                    "INSERT OR IGNORE INTO queue_coverage(runner_id,started_at,observed_through) VALUES(?1,?2,?2)",
                    params![runner.as_str(), now],
                ).await?;
            }
            Ok(())
        })
    }).await
}

/// Publish stop evidence and witness coverage. Coverage follows only this
/// runner's liveness: an entry no open database knows can be neither seated
/// nor stopped here, so it does not interrupt the witness.
async fn publish_queue_stops(orch: &Orchestrator) -> DbResult<()> {
    let runner = orch.anon_device_manager.device_id();
    let now = orch.services.clock.now();
    for db in orch.db.all_dbs().await {
        let rows = db.query_all(
            "SELECT turn_id,project_id,membership_id,loss_decision_id,stopped_at,cause,seated_external_at_decision
             FROM queue_turn_stop_outbox WHERE runner_id=?1 AND published_at IS NULL ORDER BY stopped_at LIMIT 256",
            params![runner.as_str()],
            |r| Ok((r.text(0)?, r.text(1)?, r.text(2)?, r.i64(3)?, r.i64(4)?, r.text(5)?, r.i64(6)?)),
        ).await?;
        for (turn, project, member, decision, stopped, cause, waiters) in rows {
            orch.db.local.execute(
                "INSERT OR IGNORE INTO queue_turn_stops(turn_id,runner_id,project_id,membership_id,
                   loss_decision_id,stopped_at,cause,seated_external_at_decision)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![turn.as_str(), runner.as_str(), project, member, decision, stopped, cause, waiters],
            ).await?;
            db.execute("UPDATE queue_turn_stop_outbox SET published_at=?2 WHERE turn_id=?1 AND published_at IS NULL",
                params![turn.as_str(), now],
            ).await?;
        }
        db.execute(
            "DELETE FROM queue_turn_stop_outbox WHERE turn_id IN (
                 SELECT turn_id FROM queue_turn_stop_outbox WHERE runner_id=?1 AND published_at<?2 LIMIT 256)",
            params![runner.as_str(), now - QUEUE_MEASUREMENT_RETENTION_SECONDS],
        ).await?;
    }
    prune_queue_measurements(&orch.db.local, now - QUEUE_MEASUREMENT_RETENTION_SECONDS).await?;
    observe_coverage(&orch.db.local, runner, now).await
}

/// Apply an authenticated explicit queue act and its protection under queue authority.
pub async fn apply_override(
    orch: &Orchestrator,
    actor: super::placement::protection::Actor,
    mutation: super::placement::protection::Mutation,
) -> Result<QueueState, String> {
    Ok(apply_override_with_delta(orch, actor, mutation, None)
        .await?
        .state)
}

pub async fn apply_override_with_delta(
    orch: &Orchestrator,
    actor: super::placement::protection::Actor,
    mutation: super::placement::protection::Mutation,
    target: Option<(&str, bool)>,
) -> Result<QueueChange, String> {
    match apply_override_scoped(orch, actor, mutation, OverrideMode::Full, target).await? {
        SliceMove::Applied(change) => Ok(change),
        _ => Err("Queue override was not applied.".into()),
    }
}

/// What an own-slice move does when the position it names is not one of the
/// owner's free positions ([`QueueState::free_positions`]).
pub enum SliceFallback<'a> {
    /// Nothing: [`move_within_slice`] returns [`SliceMove::NeedsApproval`].
    Exact,
    /// Take the nearest free position instead. Nothing is asked of anyone.
    Nearest,
    /// Take the nearest free position and file this ask for the named one,
    /// committing the move and the card together.
    Ask(&'a crate::authorization::authority_prompt::AuthorityPromptDetail),
}

/// Reorder only the authenticated owner's unparked slots. A position that is
/// not one of the owner's free positions is handled as `fallback` says. Unless
/// `take_seat`, the move never costs another entry its seat: a position that
/// would is refused, and a substitute position is always one that would not.
pub async fn move_within_slice(
    orch: &Orchestrator,
    actor: super::placement::protection::Actor,
    execution_id: String,
    goal: SliceGoal,
    take_seat: bool,
    fallback: SliceFallback<'_>,
) -> Result<SliceMove, String> {
    if actor.project_id.is_none() || actor.thread_id.is_none() {
        return Err("An own-slice move requires a project and thread.".into());
    }
    let fallback = match fallback {
        SliceFallback::Exact => OwnFallback::Exact,
        SliceFallback::Nearest => OwnFallback::Nearest,
        SliceFallback::Ask(detail) => OwnFallback::Ask(Box::new(
            crate::authorization::permission::QueueMoveAsk::new(detail)?,
        )),
    };
    let position = match goal {
        SliceGoal::Position(position) => position,
        // Replaced by the place the move takes once it is planned.
        SliceGoal::Front | SliceGoal::Swap(_) => 1,
    };
    apply_override_scoped(
        orch,
        actor,
        super::placement::protection::Mutation::Move {
            execution_id,
            position,
        },
        OverrideMode::OwnSlice {
            goal,
            take_seat,
            fallback,
        },
        None,
    )
    .await
}

pub async fn move_preview(
    db: &LocalDb,
    state: &QueueState,
    execution_id: &str,
    to: usize,
) -> Result<cairn_common::authorization::QueueMovePreview, String> {
    let subject = state
        .item(execution_id)
        .ok_or("Execution is not in the queue.")?;
    let from = state
        .shown_position(execution_id)
        .ok_or("Execution is parked.")?;
    let (issue_ref, issue_title, asking_thread) = db
        .query_opt(
            "SELECT p.key, i.number, i.title, COALESCE(t.name, i.parent_thread_id)
             FROM issues i JOIN projects p ON p.id=i.project_id
             LEFT JOIN threads t ON t.id=i.parent_thread_id WHERE i.id=?1",
            [subject.issue_id.clone()],
            |row| {
                Ok((
                    format!("{}/{}", row.text(0)?, row.i64(1)?),
                    row.text(2)?,
                    row.text(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("The queue entry's issue is no longer available.")?;
    let mut counts = std::collections::BTreeMap::new();
    let mut unowned_entries = 0;
    for (index, item) in state.items.iter().filter(|item| !item.parked).enumerate() {
        let position = index + 1;
        let displaced = (to <= position && position < from) || (from < position && position <= to);
        if displaced && item.thread_id != subject.thread_id {
            match item.thread_id.as_deref() {
                Some(id) => {
                    *counts.entry(id).or_insert(0) += 1;
                }
                None => unowned_entries += 1,
            }
        }
    }
    let mut displaced_threads = Vec::with_capacity(counts.len());
    for (id, entries) in counts {
        let name = db
            .query_opt_text("SELECT name FROM threads WHERE id=?1", [id.to_owned()])
            .await
            .map_err(|error| error.to_string())?;
        displaced_threads.push(cairn_common::authorization::QueueMoveImpact {
            thread: name.unwrap_or_else(|| id.to_owned()),
            entries,
        });
    }
    Ok(cairn_common::authorization::QueueMovePreview {
        asking_thread,
        issue_ref,
        issue_title,
        from,
        to,
        displaced_threads,
        unowned_entries,
        owner_thread: None,
    })
}

pub fn move_digest(execution_id: &str, position: usize) -> cairn_common::authorization::ActDigest {
    cairn_common::authorization::ActDigest::of("queue.move", |encoder| {
        encoder.sequence("executions", &[execution_id.to_owned()]);
        encoder.sequence("positions", &[position.to_string()]);
    })
}

/// Apply an independent approval only while its target is still waiting for
/// the move. Test and change the rank under the same queue lock.
/// `trade_own_slice` is false for a move of another thread's entry: the asker
/// has no slots of its own to trade, so the approval is a move in the shown
/// order, which carries the approved act's claim on a seat.
pub(crate) async fn move_on_approval(
    orch: &Orchestrator,
    actor: super::placement::protection::Actor,
    execution_id: String,
    position: usize,
    project_db: Arc<LocalDb>,
    filed_at: i64,
    trade_own_slice: bool,
) -> Result<usize, String> {
    let applied = apply_override_scoped(
        orch,
        actor,
        super::placement::protection::Mutation::Move {
            execution_id: execution_id.clone(),
            position,
        },
        OverrideMode::Approved {
            project_db,
            filed_at,
            trade_own_slice,
        },
        None,
    )
    .await?;
    match applied {
        SliceMove::Applied(change) => change.shown_position(&execution_id),
        _ => None,
    }
    .ok_or_else(|| "the execution is no longer in the queue.".into())
}

async fn approval_lifecycle_block(
    conn: &TrackedConnection,
    execution: &str,
    filed_at: i64,
) -> DbResult<Option<&'static str>> {
    let sql = concat!(
        "SELECT CASE
            WHEN i.status IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")
                 OR NOT (",
        cairn_db::live_execution_sql!(),
        ") THEN 'closed'
            WHEN e.status NOT IN ('running', 'paused') THEN 'finished'
            WHEN EXISTS (
                SELECT 1 FROM jobs j WHERE j.execution_id=e.id AND
                (j.started_at >= ?2 OR EXISTS (
                    SELECT 1 FROM turns t WHERE t.job_id=j.id AND
                    (t.started_at >= ?2 OR (t.state='running' AND t.started_at IS NOT NULL))
                ))
            ) THEN 'started running'
            END
         FROM executions e JOIN issues i ON i.id=e.issue_id WHERE e.id=?1"
    );
    let mut rows = conn.query(sql, params![execution, filed_at]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(Some("closed or removed"));
    };
    let status = row.opt_text(0)?;
    Ok(match status.as_deref() {
        Some("closed") => Some("the issue was closed or resolved"),
        Some("finished") => Some("the execution finished"),
        Some("started running") => Some("the execution started running"),
        _ => None,
    })
}

enum OverrideMode {
    Full,
    Approved {
        project_db: Arc<LocalDb>,
        filed_at: i64,
        trade_own_slice: bool,
    },
    OwnSlice {
        goal: SliceGoal,
        take_seat: bool,
        fallback: OwnFallback,
    },
}

enum OwnFallback {
    Exact,
    Nearest,
    Ask(Box<crate::authorization::permission::QueueMoveAsk>),
}

async fn apply_override_scoped(
    orch: &Orchestrator,
    actor: super::placement::protection::Actor,
    mut mutation: super::placement::protection::Mutation,
    mode: OverrideMode,
    target: Option<(&str, bool)>,
) -> Result<SliceMove, String> {
    use super::placement::protection;
    let guard = QUEUE_LOCK.lock().await;
    let mut stored = stored_rows(&orch.db.local)
        .await
        .map_err(|e| e.to_string())?;
    let (facts, known, located) = execution_facts(orch, &stored).await?;
    let mut local_approval = None;
    if let OverrideMode::Approved {
        project_db,
        filed_at,
        ..
    } = &mode
    {
        let protection::Mutation::Move { execution_id, .. } = &mutation else {
            return Err("An independent move approval can only move one entry.".into());
        };
        let id = execution_id.clone();
        let since = *filed_at;
        let block = project_db
            .read(move |conn| {
                let id = id.clone();
                Box::pin(async move { approval_lifecycle_block(conn, &id, since).await })
            })
            .await
            .map_err(|e| e.to_string())?;
        if let Some(block) = block {
            return Err(format!("{block}."));
        }
        if stored
            .iter()
            .any(|row| row.execution_id == *execution_id && row.parked)
        {
            return Err("the execution was parked.".into());
        }
        let parked = orch.db.local.query_opt_i64(
            "SELECT 1 FROM queue_overrides WHERE execution_id=?1 AND operation='park' AND created_at>=?2 LIMIT 1",
            params![execution_id.as_str(), filed_at],
        ).await.map_err(|e| e.to_string())?;
        if parked.is_some() {
            return Err("the execution was parked after the ask was filed.".into());
        }
        if Arc::ptr_eq(project_db, &orch.db.local) {
            local_approval = Some((execution_id.clone(), since));
        }
    }
    let fleet_cap = cap(orch);
    bootstrap(&mut stored, &facts, fleet_cap);
    protection::validate(&actor, &mutation, &facts)?;
    let Membership {
        mut rows,
        dropped,
        inherited,
        ..
    } = plan_membership(stored, &facts, &known);

    if let protection::Mutation::Unpin {
        execution_ids,
        membership_ids,
    } = &mutation
    {
        for (index, id) in execution_ids.iter().enumerate() {
            let expected = membership_ids.as_ref().and_then(|v| v.get(index)).cloned();
            let id_owned = id.clone();
            let current = orch.db.local.read(move |conn| {
                let id = id_owned.clone();
                Box::pin(async move {
                    let mut rows = conn.query(
                        "SELECT q.membership_id,q.issue_id FROM queue_position_locks l JOIN run_queue q ON q.execution_id=l.execution_id AND q.membership_id=l.membership_id WHERE l.execution_id=?1",
                        [id.as_str()]).await?;
                    let Some(row) = rows.next().await? else { return Ok(None); };
                    let membership = row.text(0)?;
                    let issue = row.text(1)?;
                    drop(rows);
                    if expected.is_some() {
                        let mut peers = conn.query(
                            "SELECT q.execution_id FROM run_queue q JOIN queue_position_locks l ON l.execution_id=q.execution_id AND l.membership_id=q.membership_id WHERE q.issue_id=?1",
                            [issue.as_str()]).await?;
                        let mut count = 0;
                        while peers.next().await?.is_some() { count += 1; }
                        if count != 1 { return Ok(None); }
                    }
                    Ok(Some(membership))
                })
            }).await.map_err(|e| e.to_string())?;
            if current.is_none()
                || membership_ids
                    .as_ref()
                    .is_some_and(|v| current.as_ref() != v.get(index))
            {
                return Err(format!("Execution {id}'s protection changed or is ambiguous; read the queue and name it again."));
            }
        }
    }
    if target.is_some() && !matches!(mutation, protection::Mutation::Move { .. }) {
        return Err("A queue target applies only to a move.".into());
    }
    let before = shown(&rows, &facts, fleet_cap);
    let lost_seats = before
        .items
        .iter()
        .filter(|item| {
            rows.iter()
                .any(|row| row.execution_id == item.execution_id && row.seat_place > 0)
        })
        .cloned()
        .collect::<Vec<_>>();
    let mut own_slice = false;
    let mut take_seat = false;
    let mut ask = None;
    let mut asked_position = None;
    let mut retargeted = None;
    let approved = matches!(mode, OverrideMode::Approved { .. });
    let moved_id = match &mutation {
        protection::Mutation::Move { execution_id, .. } => Some(execution_id.clone()),
        _ => None,
    };
    let from_position = moved_id.as_deref().and_then(|id| before.shown_position(id));
    if approved {
        let protection::Mutation::Move { position, .. } = &mutation else {
            return Err("Only a move can use an independent move approval.".into());
        };
        let current = from_position.ok_or("the execution is no longer in the queue.")?;
        if current <= *position {
            return Err(format!("the entry is already at position {current}, at or ahead of the approved position {position}."));
        }
    }

    if !matches!(mode, OverrideMode::Full) {
        let protection::Mutation::Move {
            execution_id,
            position,
        } = &mut mutation
        else {
            return Err("Only a move can reorder an own slice.".into());
        };
        let requested = *position;
        let owns = actor_owns(&actor, &facts);
        let actual = match mode {
            OverrideMode::Approved {
                trade_own_slice, ..
            } => {
                // The operator approved this exact act, seats included.
                let planned = if trade_own_slice {
                    plan_slice_move(
                        &mut rows,
                        &facts,
                        fleet_cap,
                        &owns,
                        execution_id,
                        &SliceGoal::Position(requested),
                        false,
                        true,
                    )?
                } else {
                    SliceOutcome::NotFree
                };
                match planned {
                    SliceOutcome::Planned(plan) => {
                        own_slice = true;
                        take_seat = true;
                        plan.place
                    }
                    _ => plan_shown_move(
                        &mut rows,
                        &facts,
                        fleet_cap,
                        execution_id,
                        ShownTarget::Position(requested),
                        true,
                    )?,
                }
            }
            OverrideMode::OwnSlice {
                goal,
                take_seat: takes,
                fallback,
            } => {
                own_slice = true;
                take_seat = takes || matches!(goal, SliceGoal::Swap(_));
                let retargets = !matches!(fallback, OwnFallback::Exact);
                let plan = match plan_slice_move(
                    &mut rows,
                    &facts,
                    fleet_cap,
                    &owns,
                    execution_id,
                    &goal,
                    retargets,
                    takes,
                )? {
                    SliceOutcome::Planned(plan) => plan,
                    SliceOutcome::NotFree => return Ok(SliceMove::NeedsApproval),
                    SliceOutcome::WouldTakeSeat {
                        position,
                        holders,
                        positions,
                    } => {
                        return Ok(SliceMove::WouldTakeSeat {
                            position,
                            holders,
                            positions,
                            from: from_position,
                        })
                    }
                    SliceOutcome::NotOwnSeat { seats } => {
                        return Ok(SliceMove::NotOwnSeat { seats })
                    }
                    SliceOutcome::AlreadyFront { position } => {
                        return Ok(SliceMove::AlreadyFront { position })
                    }
                };
                if matches!(goal, SliceGoal::Position(_)) && plan.target != requested {
                    retargeted = Some(plan.target);
                }
                match fallback {
                    OwnFallback::Nearest
                        if retargeted.is_some() && from_position == Some(plan.target) =>
                    {
                        // Already at the nearest free position: no write, no pin.
                        let positions = Slice::new(&rows, &facts, fleet_cap, &owns, execution_id)
                            .ok()
                            .map(|slice| slice.positions());
                        return Ok(SliceMove::Applied(QueueChange {
                            state: before,
                            lost_seats: Vec::new(),
                            gained_seats: Vec::new(),
                            own_slice: true,
                            from_position,
                            ask_filed: false,
                            retargeted,
                            positions,
                        }));
                    }
                    OwnFallback::Ask(card) if retargeted.is_some() && plan.place != requested => {
                        asked_position = Some((execution_id.clone(), requested));
                        ask = Some(card);
                    }
                    _ => {}
                }
                plan.place
            }
            OverrideMode::Full => unreachable!("a full move is planned in the shown order"),
        };
        *position = actual;
    } else if let protection::Mutation::Move {
        execution_id,
        position,
    } = &mut mutation
    {
        let shown_target = match target {
            Some((beside, after)) => ShownTarget::Beside {
                execution_id: beside,
                after,
            },
            None => ShownTarget::Position(*position),
        };
        *position = plan_shown_move(
            &mut rows,
            &facts,
            fleet_cap,
            execution_id,
            shown_target,
            true,
        )?;
    } else {
        protection::apply(&mut rows, &mutation)?;
    }
    if let protection::Mutation::Unpin { execution_ids, .. } = &mutation {
        for row in rows
            .iter_mut()
            .filter(|row| execution_ids.contains(&row.execution_id))
        {
            row.move_intent = false;
        }
    }
    let state = update_seats(&mut rows, &facts, fleet_cap);
    let positions = match (&mutation, own_slice) {
        (protection::Mutation::Move { execution_id, .. }, true) => {
            let owns = actor_owns(&actor, &facts);
            Slice::new(&rows, &facts, fleet_cap, &owns, execution_id)
                .ok()
                .map(|slice| slice.positions())
        }
        _ => None,
    };
    if approved {
        let from = from_position.expect("approval requires a current position");
        let to = moved_id.as_deref().and_then(|id| state.shown_position(id));
        if to.is_none_or(|position| position >= from) {
            return Err(format!(
                "the move would not advance the entry from position {from}."
            ));
        }
    }
    if let (Some(card), Some((execution, position))) = (&mut ask, asked_position) {
        let preview = move_preview(&orch.db.local, &state, &execution, position).await?;
        card.set_preview(&preview)?;
    }
    let after = state.clone();
    let before_state = before.clone();
    let stamp = DecisionStamp {
        runner_id: orch.anon_device_manager.device_id(),
        cause: match (own_slice, take_seat) {
            (true, true) => SLICE_MOVE_TAKE_SEAT,
            (true, false) => SLICE_MOVE,
            (false, _) => mutation.operation(),
        },
        state: state.clone(),
        moved: match &mutation {
            protection::Mutation::Move { execution_id, .. } => Some(execution_id.clone()),
            _ => None,
        },
    };
    let now = orch.services.clock.now();
    let asked = ask.is_some();
    let card = ask.clone();
    let (segment, readback) = orch
        .db
        .local
        .write(move |conn| {
            let ask = ask.clone();
            let local_approval = local_approval.clone();
            let (rows, dropped, actor, mutation, before, after) = (
                rows.clone(),
                dropped.clone(),
                actor.clone(),
                mutation.clone(),
                before.clone(),
                after.clone(),
            );
            let facts = facts.clone();
            let inherited = inherited.clone();
            let stamp = stamp.clone();
            Box::pin(async move {
                if let Some((execution, since)) = local_approval {
                    if let Some(block) = approval_lifecycle_block(conn, &execution, since).await? {
                        return Err(cairn_core_base::storage::DbError::Row(format!("{block}.")));
                    }
                }
                let previous = stored_state_conn(conn).await?;
                write_rows_conn(conn, &rows, &dropped, &inherited, &facts, now).await?;
                record_queue_decision_conn(conn, previous, &stamp, &facts, now).await?;
                protection::record_conn(conn, &actor, &mutation, &before, &after, &facts, now)
                    .await?;
                let segment = match ask {
                    Some(ask) => Some(ask.file_conn(conn, now).await?),
                    None => None,
                };
                // A reported approval outcome is a read of the rows written
                // in this transaction, not the target carried by the card.
                let readback = if approved {
                    let (written, _) = stored_state_conn(conn).await?;
                    Some(shown(&written, &facts, fleet_cap))
                } else {
                    None
                };
                Ok((segment, readback))
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    drop(guard);
    if let (Some(card), Some(segment)) = (card, segment) {
        card.announce(orch, &segment).await;
    }
    let state = readback.unwrap_or(state);
    act(orch, &state, &located).await;
    let gained_seats: Vec<QueueItem> = state
        .items
        .iter()
        .filter(|item| item.runs && !before_state.runs(&item.execution_id))
        .cloned()
        .collect();
    if !gained_seats.is_empty() {
        super::jobs::promote_private_queue_after_reseat(orch);
    }
    let lost_seats = lost_seats
        .into_iter()
        .filter(|item| !state.runs(&item.execution_id))
        .collect();
    Ok(SliceMove::Applied(QueueChange {
        state,
        lost_seats,
        gained_seats,
        own_slice,
        from_position,
        ask_filed: asked,
        retargeted,
        positions,
    }))
}

pub async fn move_to(
    orch: &Orchestrator,
    execution_id: &str,
    position: usize,
) -> Result<QueueState, String> {
    apply_override(
        orch,
        super::placement::protection::Actor {
            provenance: serde_json::json!({"source":"runner"}),
            project_id: None,
            thread_id: None,
        },
        super::placement::protection::Mutation::Move {
            execution_id: execution_id.into(),
            position,
        },
    )
    .await
}

pub async fn set_parked(
    orch: &Orchestrator,
    execution_id: &str,
    parked: bool,
) -> Result<QueueState, String> {
    apply_override(
        orch,
        super::placement::protection::Actor {
            provenance: serde_json::json!({"source":"runner"}),
            project_id: None,
            thread_id: None,
        },
        super::placement::protection::Mutation::Park {
            execution_id: execution_id.into(),
            parked,
        },
    )
    .await
}

/// Read and decide the list and act on it: the pass every change ends in,
/// and the startup and periodic backstop.
pub async fn settle(orch: &Orchestrator) -> Result<QueueState, String> {
    Ok(settle_timed(orch).await?.0)
}

/// [`settle`], with where its time went.
pub async fn settle_timed(orch: &Orchestrator) -> Result<(QueueState, SettleTimings), String> {
    let Pass {
        state,
        located,
        mut timings,
        new_seat,
    } = under_lock(orch, "settle", true, None).await?;
    let acted = std::time::Instant::now();
    let acts = act(orch, &state, &located).await;
    if new_seat {
        super::jobs::promote_private_queue_after_reseat(orch);
    }
    timings.act_ms = elapsed_ms(acted);
    timings.act_resumes = acts.resumes;
    timings.act_resume_ms = acts.resume_ms;
    timings.act_displacements = acts.displacements;
    if let Err(error) = publish_queue_stops(orch).await {
        log::warn!("Could not publish queue stop evidence: {error}");
    }
    Ok((state, timings))
}

/// What one act did.
struct Acts {
    resumes: usize,
    resume_ms: u64,
    displacements: usize,
}

/// Make the issues' statuses match the decision, resume the held work of
/// every seated or paced execution, and displace the active work of every
/// other one (below the line or parked). Idempotent: a seated execution with
/// nothing held, an unchanged state, and an unseated job already holding its
/// displacement are no-ops, so a repeated settle stops nothing twice.
async fn act(orch: &Orchestrator, state: &QueueState, located: &Located) -> Acts {
    let resuming = std::time::Instant::now();
    let mut resumes = 0;
    for item in state.items.iter().filter(|item| item.runs || item.paced) {
        resumes += 1;
        if let Err(error) =
            crate::orchestrator::wakes::resume_queue_held(orch, &item.execution_id).await
        {
            log::warn!(
                "run queue could not resume execution {}: {error}",
                item.execution_id
            );
        }
    }
    let resume_ms = elapsed_ms(resuming);
    let mut displacements = 0;
    for item in state
        .items
        .iter()
        .filter(|item| !item.runs && !item.paced && item.activity == Activity::Active)
        .filter(|item| located.contains_key(&item.execution_id))
    {
        displacements += 1;
        if let Err(error) =
            crate::orchestrator::lifecycle::displace_execution(orch, &item.execution_id).await
        {
            log::warn!(
                "run queue could not displace execution {}: {error}",
                item.execution_id
            );
        }
    }
    Acts {
        resumes,
        resume_ms,
        displacements,
    }
}

#[cfg(test)]
#[path = "queue_tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "queue_bootstrap_tests.rs"]
mod bootstrap_tests;

/// Immutable inputs for a proposal; only apply_placement may commit it.
#[derive(Debug, Clone)]
pub struct PlacementSnapshot {
    pub owner: super::placement::projection::Owner,
    pub projection: super::placement::projection::Projection,
    pub texts: HashMap<String, super::placement::scorer::IssueText>,
    pub context: super::placement::context::ContextSnapshot,
    pub queue_version: String,
}

pub async fn placement_snapshot(
    orch: &Orchestrator,
    owner: &super::placement::projection::Owner,
) -> Result<PlacementSnapshot, String> {
    let _guard = QUEUE_LOCK.lock().await;
    placement_snapshot_locked(orch, owner).await
}

/// A missing owner is terminal, unlike an unavailable owning database.
pub(crate) async fn placement_job_snapshot(
    orch: &Orchestrator,
    owner: &super::placement::projection::Owner,
    lease: &super::placement::store::Lease,
) -> Result<Option<PlacementSnapshot>, String> {
    let _guard = QUEUE_LOCK.lock().await;
    if lease.kind == "rescore"
        && !orch
            .db
            .local
            .query_opt(
                PLACEMENT_OWNER_EXISTS_SQL,
                params![lease.owner_key.as_str()],
                |r| r.i64(0),
            )
            .await
            .map_err(|e| e.to_string())?
            .is_some()
    {
        orch.db.local.execute(
            "UPDATE queue_placement_jobs SET state='cancelled',generation=generation+1,
             lease_owner=NULL,lease_expires_at=NULL,progress='{}',completed_at=?5,updated_at=?5
             WHERE id=?1 AND state='leased' AND lease_owner=?2 AND lease_generation=?3 AND generation=?4",
            params![lease.id.as_str(),lease.holder.as_str(),lease.lease_generation,
                lease.generation,orch.services.clock.now()],
        ).await.map_err(|e| e.to_string())?;
        return Ok(None);
    }
    placement_snapshot_locked(orch, owner).await.map(Some)
}

pub(crate) const PLACEMENT_OWNER_EXISTS_SQL: &str =
    "SELECT 1 FROM run_queue WHERE owner_key=?1 LIMIT 1";

/// One fleet census selects owners; direction reads never need issue prose.
pub(crate) const PLACEMENT_CONTEXT_OWNERS_SQL: &str =
    "SELECT q.owner_key,q.execution_id FROM run_queue q INDEXED BY idx_run_queue_owner
     WHERE q.owner_key>'' AND q.parked_at IS NULL AND NOT EXISTS
       (SELECT 1 FROM queue_position_locks l WHERE l.execution_id=q.execution_id AND l.membership_id=q.membership_id)";

pub(crate) async fn placement_context_owners(
    orch: &Orchestrator,
) -> Result<Vec<(super::placement::projection::Owner, Arc<LocalDb>)>, String> {
    use super::placement::projection::Owner;
    let _guard = QUEUE_LOCK.lock().await;
    let rows = stored_rows(&orch.db.local)
        .await
        .map_err(|e| e.to_string())?;
    let (facts, _, located) = execution_facts(orch, &rows).await?;
    let state = decide(&rows, &facts, cap(orch));
    let candidates = orch
        .db
        .local
        .query_all(PLACEMENT_CONTEXT_OWNERS_SQL, (), |r| {
            Ok((r.text(0)?, r.text(1)?))
        })
        .await
        .map_err(|e| e.to_string())?;
    let mut seen = HashSet::new();
    let mut owners = Vec::new();
    for (key, id) in candidates {
        let Some(fact) = facts.get(&id) else {
            continue;
        };
        let owner = Owner {
            project_id: fact.project_id.clone(),
            thread_id: fact.thread_id.clone(),
        };
        if state.runs(&id) || owner.key() != key || !seen.insert(key) {
            continue;
        }
        if let Some((db, _)) = located.get(&id) {
            owners.push((owner, db.clone()));
        }
    }
    Ok(owners)
}

async fn placement_snapshot_locked(
    orch: &Orchestrator,
    owner: &super::placement::projection::Owner,
) -> Result<PlacementSnapshot, String> {
    use super::placement::{
        context::{hash, ContextSnapshot},
        projection::{Entry, Owner, Projection},
        scorer::IssueText,
    };
    let rows = stored_rows(&orch.db.local)
        .await
        .map_err(|e| e.to_string())?;
    let (facts, _, located) = execution_facts(orch, &rows).await?;
    let fleet_cap = cap(orch);
    let state = decide(&rows, &facts, fleet_cap);
    let metadata = orch.db.local.read(|conn| Box::pin(async move {
        let mut rows = conn.query(
            "SELECT q.execution_id,q.membership_id,q.owner_key,q.version,
             EXISTS(SELECT 1 FROM queue_position_locks l WHERE l.execution_id=q.execution_id AND l.membership_id=q.membership_id)
             FROM run_queue q ORDER BY q.rank,q.execution_id", ()).await?;
        let mut out = HashMap::new();
        while let Some(row) = rows.next().await? {
            out.insert(row.text(0)?, (row.text(1)?, row.text(2)?, row.i64(3)?,row.i64(4)?!=0));
        }
        Ok(out)
    })).await.map_err(|e|e.to_string())?;
    let mut texts = HashMap::new();
    let mut entries = Vec::new();
    let mut versions = Vec::new();
    let mut context_db = None;
    let mut project_key = owner.project_id.clone();
    for row in &rows {
        let Some((membership_id, owner_key, version, pinned)) = metadata.get(&row.execution_id)
        else {
            continue;
        };
        let fact = facts.get(&row.execution_id);
        let entry_owner = fact
            .map(|f| Owner {
                project_id: f.project_id.clone(),
                thread_id: f.thread_id.clone(),
            })
            .or_else(|| serde_json::from_str(owner_key).ok())
            .unwrap_or_else(|| Owner {
                project_id: String::new(),
                thread_id: None,
            });
        let mut text_version = String::new();
        if &entry_owner == owner {
            if let Some((db, _)) = located.get(&row.execution_id) {
                let issue_id = row.issue_id.clone();
                let text = db.query_opt(
                    "SELECT i.title,COALESCE(i.description,''),p.key FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
                    params![issue_id.as_str()],
                    |r| Ok((r.text(0)?,r.text(1)?,r.text(2)?)),
                ).await.map_err(|e|e.to_string())?;
                if let Some((title, description, key)) = text {
                    let text = IssueText::new(row.issue_id.clone(), title, description);
                    text_version = text.text_hash.clone();
                    texts.insert(row.execution_id.clone(), text);
                    context_db = Some(db.clone());
                    project_key = key;
                }
            }
        }
        versions.push((&row.execution_id, membership_id, version, owner_key, pinned));
        entries.push(Entry {
            execution_id: row.execution_id.clone(),
            membership_id: membership_id.clone(),
            owner: entry_owner,
            tier: row.fact_tier(),
            known: fact.is_some(),
            seated: row.seat_place > 0 || (row.seat_place < 0 && state.runs(&row.execution_id)),
            parked: row.parked,
            pinned: *pinned,
            text_version,
        });
    }
    let db =
        context_db.ok_or_else(|| "Placement owner has no available issue database.".to_owned())?;
    let context = ContextSnapshot::load(
        &db,
        &owner.project_id,
        &project_key,
        owner.thread_id.as_deref(),
    )
    .await?;
    let queue_version =
        hash(&serde_json::to_string(&(fleet_cap, versions)).map_err(|e| e.to_string())?);
    Ok(PlacementSnapshot {
        owner: owner.clone(),
        projection: Projection {
            entries,
            cap: fleet_cap,
        },
        texts,
        context,
        queue_version,
    })
}

/// Revalidate the full bracket and context before touching any rank. The lease,
/// permutation, evidence receipt and passive summary commit in one private write.
pub async fn apply_placement(
    orch: &Orchestrator,
    snapshot: &PlacementSnapshot,
    lease: &super::placement::store::Lease,
    ordered: &[String],
    reason: &str,
) -> Result<bool, String> {
    apply_placement_at_boundary(
        orch,
        snapshot,
        lease,
        ordered,
        reason,
        std::future::ready(()),
    )
    .await
}

#[cfg(test)]
pub(crate) async fn apply_placement_with_precommit(
    orch: &Orchestrator,
    snapshot: &PlacementSnapshot,
    lease: &super::placement::store::Lease,
    ordered: &[String],
    before_commit: impl std::future::Future<Output = ()>,
) -> Result<bool, String> {
    apply_placement_at_boundary(orch, snapshot, lease, ordered, "", before_commit).await
}

async fn apply_placement_at_boundary(
    orch: &Orchestrator,
    snapshot: &PlacementSnapshot,
    lease: &super::placement::store::Lease,
    ordered: &[String],
    reason: &str,
    before_commit: impl std::future::Future<Output = ()>,
) -> Result<bool, String> {
    let _guard = QUEUE_LOCK.lock().await;
    let current = placement_snapshot_locked(orch, &snapshot.owner).await?;
    if current.queue_version != snapshot.queue_version
        || current.projection != snapshot.projection
        || current.context.version != snapshot.context.version
    {
        return Ok(false);
    }
    if lease.owner_key != current.owner.key() || lease.project_id != current.owner.project_id {
        return Ok(false);
    }
    if lease.kind == "insertion" {
        let subject = current
            .projection
            .entries
            .iter()
            .find(|entry| Some(entry.execution_id.as_str()) == lease.execution_id.as_deref());
        if !subject.is_some_and(|entry| {
            entry.known
                && entry.owner == current.owner
                && Some(entry.membership_id.as_str()) == lease.membership_id.as_deref()
        }) {
            return Ok(false);
        }
    }
    let projected = if lease.kind == "rescore" {
        current.projection.permute_bands(&snapshot.owner, ordered)?
    } else {
        current.projection.permute(
            &snapshot.owner,
            current.projection.lease_tier(lease.execution_id.as_deref()),
            ordered,
        )?
    };
    let rows = stored_rows(&orch.db.local)
        .await
        .map_err(|e| e.to_string())?;
    let (facts, _, _) = execution_facts(orch, &rows).await?;
    let fleet_cap = current.projection.cap;
    for entry in &current.projection.entries {
        let fact = facts.get(&entry.execution_id);
        if entry.known != fact.is_some()
            || fact.is_some_and(|fact| {
                fact.project_id != entry.owner.project_id || fact.thread_id != entry.owner.thread_id
            })
        {
            return Ok(false);
        }
    }
    let before = decide(&rows, &facts, fleet_cap);
    let by_id: HashMap<&str, &StoredRow> =
        rows.iter().map(|r| (r.execution_id.as_str(), r)).collect();
    let mut next = Vec::with_capacity(rows.len());
    for (at, entry) in projected.iter().enumerate() {
        let mut row = (*by_id
            .get(entry.execution_id.as_str())
            .ok_or_else(|| "Placement membership disappeared.".to_owned())?)
        .clone();
        row.rank = rows[at].rank;
        next.push(row);
    }
    let after = decide(&next, &facts, fleet_cap);
    let seated = |state: &QueueState| {
        state
            .items
            .iter()
            .filter(|item| item.runs)
            .map(|item| item.execution_id.clone())
            .collect::<HashSet<_>>()
    };
    if seated(&before) != seated(&after) || cap(orch) != fleet_cap {
        return Ok(false);
    }
    let mut references = HashMap::new();
    for db in orch.db.all_dbs().await {
        for item in &after.items {
            if let Some(reference) = db.query_opt_text(
                "SELECT p.key || '/' || i.number FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
                params![item.issue_id.as_str()],
            ).await.map_err(|e| e.to_string())? {
                references.insert(item.execution_id.clone(), reference);
            }
        }
    }
    before_commit.await;
    let changed = next != rows;
    let now = orch.services.clock.now();
    let ordered = ordered.to_vec();
    let (snapshot, lease, reason) = (snapshot.clone(), lease.clone(), reason.to_owned());
    orch.db.local.write(move |conn| {
        let (snapshot,lease,reason,next,before,after,projected)=(snapshot.clone(),lease.clone(),reason.clone(),next.clone(),before.clone(),after.clone(),projected.clone());
        let ordered = ordered.clone();
        let references = references.clone();
        Box::pin(async move {
            let mut leased=conn.query(
                "SELECT 1 FROM queue_placement_jobs WHERE id=?1 AND state='leased'
                 AND lease_owner=?2 AND lease_generation=?3 AND generation=?4 AND lease_expires_at>?5",
                params![lease.id.as_str(),lease.holder.as_str(),lease.lease_generation,lease.generation,now],
            ).await?;
            if leased.next().await?.is_none() {return Ok(false);}
            drop(leased);
            let key=format!("{}:{}:{}",lease.id,lease.generation,lease.lease_generation);
            let owner_key=snapshot.owner.key();
            for row in &next {
                conn.execute("UPDATE run_queue SET rank=?2,version=version+CASE WHEN rank<>?2 THEN 1 ELSE 0 END WHERE execution_id=?1",
                    params![row.execution_id.as_str(),row.rank]).await?;
            }
            #[cfg(test)]
            mid_apply::reached(&lease.id).await;
            let mut totals=conn.query(
                "SELECT decide_calls,input_tokens,output_tokens,payload FROM queue_placement_jobs WHERE id=?1",
                params![lease.id.as_str()],
            ).await?;
            let totals_row=totals.next().await?.expect("validated placement lease exists");
            let accounting=serde_json::json!({"decide_calls":totals_row.i64(0)?,
                "known_input_tokens":totals_row.i64(1)?,"known_output_tokens":totals_row.i64(2)?,
                "detail":serde_json::from_str::<serde_json::Value>(&totals_row.text(3)?).unwrap_or_default()});
            drop(totals);
            // Every affected membership owns its receipt, including a full
            // rescore; private retention cannot follow a blank execution id.
            for entry in &snapshot.projection.entries {
                if entry.owner != snapshot.owner || !entry.known { continue; }
                if lease.kind == "insertion" && lease.execution_id.as_deref() != Some(entry.execution_id.as_str()) { continue; }
                let application_key = format!("{key}:{}",entry.execution_id);
                let mut previous = conn.query(
                    "SELECT json_extract(payload,'$.forecast') FROM queue_placements
                     WHERE execution_id=?1 AND membership_id=?2
                     AND json_type(payload,'$.forecast') IS NOT NULL
                     ORDER BY sequence DESC LIMIT 1",
                    params![entry.execution_id.as_str(),entry.membership_id.as_str()],
                ).await?;
                let forecast = previous.next().await?.map(|row|row.opt_text(0)).transpose()?.flatten();
                drop(previous);
                let payload=serde_json::json!({"before":before,"after":after,"context":snapshot.context,
                    "raw_before":snapshot.projection,"raw_after":projected,"cause":lease.kind,
                    "ranking_pending":false,"accounting":accounting,
                    "forecast":forecast.and_then(|v|serde_json::from_str::<serde_json::Value>(&v).ok())}).to_string();
                conn.execute(
                    "INSERT OR IGNORE INTO queue_placements
                     (id,project_id,owner_key,execution_id,membership_id,job_id,generation,status,
                      context_version,reason,application_key,applied_at,created_at,payload)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,'applied',?8,?9,?1,?10,?10,?11)",
                    params![application_key.as_str(),snapshot.owner.project_id.as_str(),owner_key.as_str(),
                        entry.execution_id.as_str(),entry.membership_id.as_str(),lease.id.as_str(),lease.generation,
                        snapshot.context.version.as_str(),
                        if ordered.contains(&entry.execution_id) { reason.as_str() } else { "" },now,payload],
                ).await?;
            }
            conn.execute(
                "UPDATE queue_placement_jobs SET state='completed',completed_at=?2,updated_at=?2,
                 lease_owner=NULL,lease_expires_at=NULL,progress='{}',context_version=?3,
                 payload=json_set(payload,'$.application_key',?4)
                 WHERE id=?1",
                params![lease.id.as_str(),now,snapshot.context.version.as_str(),key.as_str()],
            ).await?;
            if changed {
                let carrier=format!("rescore:{owner_key}");
                let mut pending = conn.query(
                    "SELECT json_extract(payload,'$.queue_summary') FROM queue_placement_jobs
                     WHERE id=?1",
                    params![carrier.as_str()],
                ).await?;
                let previous = pending.next().await?.map(|row| row.opt_text(0)).transpose()?.flatten()
                    .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok());
                drop(pending);
                let mut items = previous.as_ref().and_then(|value| value.get("items"))
                    .and_then(|value| value.as_object()).cloned().unwrap_or_default();
                items.retain(|id, _| after.items.iter().any(|item| &item.execution_id == id && item.in_line().is_some()));
                for item in &after.items {
                    let moved = before.item(&item.execution_id)
                        .is_some_and(|old| old.in_line() != item.in_line());
                    if !(moved || items.contains_key(&item.execution_id)) { continue; }
                    let Some(position) = item.in_line() else { continue; };
                    let Some(reference) = references.get(&item.execution_id) else { continue; };
                    // Keep the exact historic sentence until its position changes:
                    // legacy carrying receipts have no execution identity of their own.
                    if items.get(&item.execution_id).and_then(|value| value.as_str())
                        .and_then(|text| text.rsplit_once(": queued "))
                        .and_then(|(_, n)| n.trim_end_matches('.').parse::<usize>().ok()) == Some(position) {
                        continue;
                    }
                    items.insert(item.execution_id.clone(), serde_json::json!({
                        "reference": reference, "position": position
                    }));
                }
                let mut notes_rows = conn.query("SELECT json_extract(payload,'$.queue_notes') FROM queue_placement_jobs WHERE id=?1", params![carrier.as_str()]).await?;
                let notes: Vec<serde_json::Value> = notes_rows.next().await?.map(|row| row.opt_text(0)).transpose()?.flatten()
                    .and_then(|text| serde_json::from_str(&text).ok()).unwrap_or_default();
                drop(notes_rows);
                let mut summary=serde_json::json!({"items":items});
                summary["text"] = serde_json::Value::String(super::placement::passive::summary_text(&summary, &notes));
                let summary = summary.to_string();
                conn.execute(
                    "INSERT INTO queue_placement_jobs
                     (id,project_id,owner_key,kind,state,context_version,summary_generation,created_at,updated_at,payload)
                     VALUES(?1,?2,?3,'rescore','completed',?4,1,?5,?5,json_object('queue_summary',json(?6)))
                     ON CONFLICT(id) DO UPDATE SET summary_generation=summary_generation+1,updated_at=?5,
                     payload=json_set(payload,'$.queue_summary',json(?6))",
                    params![carrier.as_str(),snapshot.owner.project_id.as_str(),owner_key.as_str(),
                        if lease.kind == "rescore" { snapshot.context.version.as_str() } else { "" },now,summary.as_str()],
                ).await?;
            }
            Ok(true)
        })
    }).await.map_err(|e|e.to_string())
}

#[derive(Debug, Clone)]
pub struct FilingPlacement {
    pub id: String,
    pub membership_id: String,
    pub status: String,
    pub reason: String,
}

/// The response and its evidence identity describe one locked queue decision.
/// External model/context work happens before this boundary, never under it.
pub async fn filing_snapshot(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<(QueueState, Option<SlicePositions>, Option<FilingPlacement>), String> {
    read(orch).await?;
    let _guard = QUEUE_LOCK.lock().await;
    let stored = stored_rows(&orch.db.local)
        .await
        .map_err(|e| e.to_string())?;
    let (facts, _, _) = execution_facts(orch, &stored).await?;
    let fleet_cap = cap(orch);
    // The shown order, which every move names its position in, and what a
    // move to each free position would cost: the move's own computation.
    let state = shown(&stored, &facts, fleet_cap);
    let positions = slice_positions(&stored, &facts, fleet_cap, execution_id);
    let placement = orch
        .db
        .local
        .query_opt(
            "SELECT p.id,p.membership_id,p.status,p.reason FROM queue_placements p
         WHERE p.execution_id=?1 AND p.membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1)
         AND p.scorer NOT IN (?2, ?3, ?4) ORDER BY p.sequence DESC LIMIT 1",
            params![execution_id, FACT_SCORERS[0], FACT_SCORERS[1], FACT_SCORERS[2]],
            |r| {
                Ok(FilingPlacement {
                    id: r.text(0)?,
                    membership_id: r.text(1)?,
                    status: r.text(2)?,
                    reason: r.text(3)?,
                })
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    Ok((state, positions, placement))
}

/// Holds a placement's apply inside its write transaction, after `BEGIN` and
/// its rank updates, so a test can let the job's slice run out mid-write.
#[cfg(test)]
pub(crate) mod mid_apply {
    use std::{future::Future, pin::Pin, sync::Mutex};

    type Pause = Pin<Box<dyn Future<Output = ()> + Send>>;
    static PAUSES: Mutex<Vec<(String, Pause)>> = Mutex::new(Vec::new());

    /// The next apply of job `job` waits on `pause` mid-transaction.
    pub(crate) fn pause(job: &str, pause: Pause) {
        PAUSES.lock().unwrap().push((job.to_owned(), pause));
    }

    pub(super) async fn reached(job: &str) {
        let pause = {
            let mut pauses = PAUSES.lock().unwrap();
            pauses
                .iter()
                .position(|(held, _)| held == job)
                .map(|at| pauses.remove(at).1)
        };
        if let Some(pause) = pause {
            pause.await;
        }
    }
}

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use std::collections::{HashMap, HashSet};

    pub const CAP: usize = 2;

    pub fn fact(issue: &str, thread: Option<&str>, joinable: bool, since: i64) -> ExecutionFact {
        ExecutionFact {
            issue_id: issue.into(),
            project_id: "project".into(),
            thread_id: thread.map(str::to_owned),
            joinable,
            since,
            activity: Activity::Wanting,
            external_wait: None,
        }
    }

    /// Executions `<id>` on issues `issue-<id>`, all live, in the given threads
    /// and doing the given things.
    pub fn facts(spec: &[(&str, Option<&str>, Activity)]) -> HashMap<String, ExecutionFact> {
        spec.iter()
            .enumerate()
            .map(|(at, (id, thread, activity))| {
                let mut fact = fact(&format!("issue-{id}"), *thread, true, at as i64);
                fact.activity = *activity;
                ((*id).to_string(), fact)
            })
            .collect()
    }

    pub fn known(facts: &HashMap<String, ExecutionFact>) -> HashSet<String> {
        facts.keys().cloned().collect()
    }

    pub fn order(rows: &[StoredRow]) -> Vec<&str> {
        rows.iter()
            .filter(|row| !row.parked)
            .map(|row| row.execution_id.as_str())
            .collect()
    }

    /// Derive queue activity from the source rows, independently of the stored
    /// projections. Production reads activity through `cairn_db::stored_status::jobs`.
    pub const ORACLE_ACTIVITY_SQL: &str = "CASE WHEN EXISTS (
            SELECT 1 FROM jobs aj LEFT JOIN turns ht ON ht.id = aj.current_turn_id
             WHERE aj.execution_id = e.id AND aj.status IN ('running', 'pending') AND (
                   ht.state IN ('pending', 'running')
                OR (ht.state = 'complete' AND ht.start_reason = 'dependency_unblock'
                    AND ht.run_id IS NULL AND ht.end_reason IS NULL)
                OR (aj.status = 'running' AND aj.current_turn_id IS NULL)
                OR EXISTS (SELECT 1 FROM agent_waits aw WHERE aw.job_id = aj.id
                             AND (aw.state = 'resolving'
                                  OR (aw.state = 'pending'
                                      AND COALESCE(aw.kind, json_extract(aw.condition_json, '$.kind'))
                                          NOT IN ('operator_request'))))
                OR EXISTS (SELECT 1 FROM provider_limit_holds ah WHERE ah.job_id = aj.id
                             AND ah.state = 'active' AND ah.boundary_source <> 'queue'
                             AND ah.resume_gate IS NULL)
                OR EXISTS (SELECT 1 FROM provider_limit_holds rh WHERE rh.job_id = aj.id
                             AND rh.turn_id = aj.current_turn_id AND rh.state = 'resolved'
                             AND rh.kind = 'resume' AND rh.boundary_source IN ('supply_reset', 'recheck')
                             AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                                              WHERE h.job_id = aj.id AND h.state = 'active'))))
          OR EXISTS (
            SELECT 1 FROM jobs cj
             WHERE cj.execution_id = e.id AND (
                   EXISTS (SELECT 1 FROM turn_end_check_attempts ta WHERE ta.id = cj.turn_end_check_attempt_id
                             AND ta.state IN ('requested', 'claimed', 'runtime_started', 'deferred', 'submitted'))
                OR EXISTS (SELECT 1 FROM check_requests cr WHERE cr.requester_job_id = cj.id
                             AND cr.state IN ('accepted', 'queued', 'granted', 'running'))))
         THEN 'active'
         WHEN EXISTS (
            SELECT 1 FROM jobs wj JOIN provider_limit_holds wh ON wh.job_id = wj.id
             WHERE wj.execution_id = e.id AND wh.state = 'active' AND wh.boundary_source = 'queue')
         THEN 'wanting'
         ELSE 'dormant' END";

    pub async fn oracle(db: &LocalDb, execution: &str) -> String {
        db.query_opt_text(
            format!("SELECT {ORACLE_ACTIVITY_SQL} FROM executions e WHERE e.id = ?1"),
            (execution.to_string(),),
        )
        .await
        .unwrap()
        .unwrap()
    }

    /// Each stored fact of `job` beside the value its source rows give it, as
    /// `(fact, stored, derived)`. The derivations are the oracle for the facts.
    pub const JOB_FACTS_SQL: &str = "SELECT j.head_turn,
            CASE WHEN t.state IN ('pending', 'running') THEN 'running'
                 WHEN t.state = 'complete' AND t.start_reason = 'dependency_unblock'
                      AND t.run_id IS NULL AND t.end_reason IS NULL THEN 'resume_owed'
                 ELSE 'idle' END,
            COALESCE(j.turn_end_attempt_state, '-'),
            COALESCE((SELECT ta.state FROM turn_end_check_attempts ta WHERE ta.id = j.turn_end_check_attempt_id), '-'),
            CAST(j.open_cairn_waits AS TEXT),
            CAST((SELECT COUNT(*) FROM agent_waits aw WHERE aw.job_id = j.id
                   AND (aw.state = 'resolving' OR (aw.state = 'pending' AND aw.kind NOT IN ('operator_request')))) AS TEXT),
            j.hold_standing,
            COALESCE((SELECT CASE WHEN h.boundary_source = 'queue' THEN 'queue'
                                  WHEN h.retry_not_before IS NOT NULL AND h.resume_gate IS NULL THEN 'timer'
                                  ELSE 'other' END
                        FROM provider_limit_holds h WHERE h.job_id = j.id AND h.state = 'active'), 'none'),
            CAST(j.open_check_requests AS TEXT),
            CAST((SELECT COUNT(*) FROM check_requests cr WHERE cr.requester_job_id = j.id
                   AND cr.state IN ('accepted', 'queued', 'granted', 'running')) AS TEXT)
       FROM jobs j LEFT JOIN turns t ON t.id = j.current_turn_id WHERE j.id = ?1";

    /// Assert every stored fact of every job of `execution` equals the value its
    /// source rows give it.
    pub async fn assert_job_facts(db: &LocalDb, execution: &str, step: &str) {
        let jobs = db
            .query_all(
                "SELECT id FROM jobs WHERE execution_id = ?1",
                (execution.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        for job in jobs {
            let pairs = db
                .query_one(JOB_FACTS_SQL, (job.clone(),), |row| {
                    (0..5)
                        .map(|i| Ok((row.text(2 * i)?, row.text(2 * i + 1)?)))
                        .collect::<cairn_db::storage::DbResult<Vec<_>>>()
                })
                .await
                .unwrap();
            for (fact, (stored, derived)) in [
                "head_turn",
                "turn_end_attempt_state",
                "open_cairn_waits",
                "hold_standing",
                "open_check_requests",
            ]
            .iter()
            .zip(pairs)
            {
                assert_eq!(stored, derived, "{fact} of {job} after {step}");
            }
        }
    }

    /// What the queue reads for `execution`.
    pub async fn stored(db: &LocalDb, execution: &str) -> String {
        let doing = db
            .read(|conn| {
                Box::pin(async move {
                    cairn_db::stored_status::jobs::non_dormant_executions(conn).await
                })
            })
            .await
            .unwrap();
        doing
            .get(execution)
            .copied()
            .unwrap_or(Activity::Dormant)
            .as_str()
            .to_string()
    }

    /// Admit `job`'s execution through the launch gate every launch and resume
    /// passes, so it holds a seat and its first admission is recorded.
    pub async fn admit(orch: &crate::orchestrator::Orchestrator, job: &str) {
        let db = orch.db.local.clone();
        assert_eq!(
            crate::orchestrator::wakes::queue_job_refusal(orch, &db, job)
                .await
                .unwrap(),
            None,
            "{job}'s launch is admitted"
        );
    }

    /// The queue decision an explicit move to the top makes on a full line, taken
    /// now and asserted to spare `incumbent`. Its activity and seat are what the
    /// queue itself reads at this instant (`execution_facts` over the stored
    /// rows); around it the line holds one seated entry waiting on review, ranked
    /// above it, and the moved claimant. Read as working, the incumbent keeps its
    /// seat and the waiter gives up its own. Read as waiting on someone, or as
    /// idle, it would rank below that waiter and be the one unseated.
    pub async fn assert_a_claim_spares(
        orch: &crate::orchestrator::Orchestrator,
        incumbent: &str,
        step: &str,
    ) {
        let stored = stored_rows(&orch.db.local).await.unwrap();
        let (mut facts, _, _) = execution_facts(orch, &stored).await.unwrap();
        let fact = facts
            .get(incumbent)
            .unwrap_or_else(|| panic!("{incumbent} is not live {step}"))
            .clone();
        assert!(
            fact.activity != Activity::Dormant && fact.external_wait.is_none(),
            "{incumbent} reads as waiting or idle {step}: {fact:?}"
        );
        let mut row = stored
            .iter()
            .find(|row| row.execution_id == incumbent)
            .unwrap_or_else(|| panic!("{incumbent} is not listed {step}"))
            .clone();
        assert!(row.seat_place > 0, "{incumbent} holds no seat {step}");
        let mut entrant = |id: &str, seat_place, activity, external_wait| {
            let mut other = row.clone();
            other.execution_id = id.into();
            other.issue_id = format!("issue-{id}");
            other.seat_place = seat_place;
            other.move_intent = false;
            let mut other_fact = fact.clone();
            other_fact.issue_id = other.issue_id.clone();
            other_fact.activity = activity;
            other_fact.external_wait = external_wait;
            facts.insert(id.into(), other_fact);
            other
        };
        let mut claimant = entrant("claimant", 0, Activity::Wanting, None);
        claimant.move_intent = true;
        let waiter = entrant("waiter", 1, Activity::Dormant, Some("review"));
        row.seat_place = 2;
        let state = decide(&[claimant, waiter, row], &facts, 2);
        assert!(
            state.runs("claimant") && state.runs(incumbent) && !state.runs("waiter"),
            "a claim {step} must unseat the waiter, not {incumbent}: {:?}",
            state.items
        );
    }

    /// Assert that `execution` reads as a seated issue waiting on review, as
    /// the queue itself reads it at this instant (`execution_facts` over the
    /// stored rows): Dormant, its external wait `review`, and holding a seat
    /// that the queue's own decision keeps (tenet 1521).
    pub async fn assert_a_seated_review_waiter(
        orch: &crate::orchestrator::Orchestrator,
        execution: &str,
        step: &str,
    ) {
        let stored = stored_rows(&orch.db.local).await.unwrap();
        let (facts, _, _) = execution_facts(orch, &stored).await.unwrap();
        let fact = facts
            .get(execution)
            .unwrap_or_else(|| panic!("{execution} is not live {step}"));
        assert_eq!(
            (fact.activity, fact.external_wait),
            (Activity::Dormant, Some("review")),
            "{execution} {step}"
        );
        let row = stored
            .iter()
            .find(|row| row.execution_id == execution)
            .unwrap_or_else(|| panic!("{execution} is not listed {step}"));
        assert!(row.seat_place > 0, "{execution} holds no seat {step}");
        let state = decide(&stored, &facts, cap(orch));
        assert!(
            state.runs(execution),
            "{execution} gives up its seat {step}: {:?}",
            state.items
        );
    }

    /// Give raw-seeded rows their stored facts (fixtures only; see
    /// `cairn_db::stored_status::jobs::seed_from_sources_for_test`).
    pub async fn seed_stored_status(db: &LocalDb) {
        cairn_db::stored_status::jobs::seed_from_sources_for_test(db)
            .await
            .unwrap();
    }

    pub async fn seed_project(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);",
        )
        .await
        .unwrap();
    }

    /// Execution `id` on issue `i-{id}`, number `n`.
    pub async fn seed_execution(db: &LocalDb, n: usize, id: &str) {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',1,1);"
        ))
        .await
        .unwrap();
    }

    /// Job `job` of `execution` in `status`, with session `s-{job}` and live run
    /// `r-{job}`, and no turn.
    pub async fn seed_job(db: &LocalDb, execution: &str, job: &str, status: &str) {
        db.execute_script(format!(
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('{job}','{execution}',(SELECT issue_id FROM executions WHERE id='{execution}'),'p','{status}',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-{job}','{job}','claude','native-{job}','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{job}','{job}','s-{job}','live',1,1);"
        ))
        .await
        .unwrap();
    }

    /// Assert that after `step` the queue reads `expected` for `execution`, that
    /// the read-time rule agrees, and that every stored fact of its jobs equals
    /// its source rows. Writer tests call this right after a production write,
    /// with nothing of their own written in between.
    pub async fn assert_activity(db: &LocalDb, execution: &str, expected: &str, step: &str) {
        assert_eq!(oracle(db, execution).await, expected, "rule after {step}");
        assert_eq!(stored(db, execution).await, expected, "stored after {step}");
        assert_job_facts(db, execution, step).await;
    }
}
