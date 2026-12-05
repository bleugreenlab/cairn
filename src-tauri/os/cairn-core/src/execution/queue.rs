//! The run queue: the one authority on whether an issue execution runs.
//!
//! Each runner keeps one ordered list (`run_queue`, in its private database)
//! of every issue execution it wants to run, across all of its projects. An
//! execution joins at the end when it becomes runnable (filed with no `after:`
//! gate, or its last gate released) and leaves only when it stops being live:
//! superseded, withdrawn, or its issue merged or closed. Starting to run, and
//! finishing its recipe, do not remove it.
//!
//! Seats go by position alone ([`cairn_workflow::queue::selection`]): the
//! first entries of the list, as many as the fleet cap
//! (`maxConcurrentExecutions`) allows, hold the seats, and that is the running
//! line. A thread has no cap of its own: it orders its children with `after:`
//! gates, which keep an execution out of the list until they release. Whatever an entry above
//! the line is doing, it keeps its seat: a turn in flight, its checks, a batch,
//! a timer, a provider limit, a question, a plan awaiting confirmation, an open
//! pull request. A seat frees only when an entry leaves the list (its issue
//! resolved) or is parked, or the cap rises. No timer and no age enter it.
//!
//! What an entry is doing (its [`Activity`], the greatest among its jobs, a
//! fixed `CASE` over facts each job row stores:
//! [`cairn_db::stored_status::jobs::QUEUE_ACTIVITY_SQL`]) decides only what
//! the queue does about a seat, never who has one. Above the line, the held
//! work of a seated entry is resumed. Below it (or parked), an entry whose work
//! is active is displaced: every running job of the execution, its sub-agent
//! tasks included, stops at its next tool boundary, resumably, through
//! [`crate::orchestrator::lifecycle::displace_execution`]. A batch it already
//! started runs to completion and keeps its result. A displaced entry keeps
//! its place and resumes by itself once the line reaches it again. A wanting
//! entry below the line reads as queued.
//!
//! So anything that changes the order or the cap can displace: a move, a
//! higher entry that wants its seat, a lowered cap. A new filing joins at the
//! end and so displaces no one. A launch asks [`read`], the same decision, so
//! no turn starts that its next boundary would cut. The operator's own message
//! runs the addressed agent wherever it is, and that turn is not displaced.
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
//! a restart reproduces the seats from the stored list alone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use cairn_db::turso::params;
pub use cairn_workflow::queue::Activity;
use cairn_workflow::queue::{selection, Place, QueueEntry};
use serde::Serialize;

use crate::orchestrator::Orchestrator;
use crate::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

/// Serializes every read-decide-write of the list on this runner. Held only
/// while the list is read and rewritten, never while acting on a decision.
static QUEUE_LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

/// One stored row of the list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRow {
    pub execution_id: String,
    pub issue_id: String,
    pub rank: i64,
    pub parked: bool,
}

/// What the owning database says about one execution on this runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionFact {
    pub issue_id: String,
    pub thread_id: Option<String>,
    /// Runnable and not yet in the list: it joins at the end.
    pub joinable: bool,
    /// When it became runnable, which orders a batch of joiners.
    pub since: i64,
    pub activity: Activity,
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
    pub parked: bool,
    pub activity: Activity,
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
            (false, true, _, Some(waiting)) => format!("waiting on {waiting}{seat}"),
            (false, true, _, _) => format!("running{seat}"),
            (false, false, Activity::Wanting, _) => self.queued_label().to_lowercase(),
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
    /// which it is from the moment it asks. `None` when it is seated or not
    /// listed.
    pub fn held_label(&self, execution_id: &str) -> Option<String> {
        let at = self
            .items
            .iter()
            .position(|item| item.execution_id == execution_id)?;
        let item = &self.items[at];
        if item.runs {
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
        };
        match kept
            .iter()
            .rposition(|other| other.issue_id == fact.issue_id && !other.parked)
        {
            Some(at) => kept.insert(at + 1, row),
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
        })
        .collect();
    let decisions: HashMap<&str, cairn_workflow::queue::QueueDecision> = entries
        .iter()
        .zip(selection(&entries, cap))
        .map(|(entry, decision)| (entry.execution_id.as_str(), decision))
        .collect();
    let mut items: Vec<QueueItem> = listed
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let decision = decisions.get(row.execution_id.as_str());
            QueueItem {
                execution_id: row.execution_id.clone(),
                issue_id: row.issue_id.clone(),
                thread_id: facts
                    .get(&row.execution_id)
                    .and_then(|fact| fact.thread_id.clone()),
                rank: Some(index + 1),
                runs: decision.is_some_and(|decision| decision.admitted),
                parked: false,
                activity: activity(&row.execution_id),
                place: decision
                    .and_then(|decision| decision.place)
                    .map(QueuePlace::from),
            }
        })
        .collect();
    items.extend(rows.iter().filter(|row| row.parked).map(|row| {
        QueueItem {
            execution_id: row.execution_id.clone(),
            issue_id: row.issue_id.clone(),
            thread_id: facts
                .get(&row.execution_id)
                .and_then(|fact| fact.thread_id.clone()),
            rank: None,
            runs: false,
            parked: true,
            activity: activity(&row.execution_id),
            place: None,
        }
    }));
    QueueState {
        items,
        global_cap: cap,
    }
}

/// Move one unparked row to one-based `position` (clamped to the list).
pub fn plan_move(rows: &mut Vec<StoredRow>, execution_id: &str, position: usize) -> bool {
    let Some(from) = rows
        .iter()
        .position(|row| row.execution_id == execution_id && !row.parked)
    else {
        return false;
    };
    let row = rows.remove(from);
    let listed = rows.iter().filter(|row| !row.parked).count();
    let to = position.saturating_sub(1).min(listed);
    rows.insert(to, row);
    renumber(rows);
    true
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
    "SELECT execution_id, issue_id, rank, parked_at IS NOT NULL FROM run_queue ORDER BY rank, execution_id";

/// The live executions on this runner (`?1`) in one database that `$source`
/// names: each one's issue, its thread, and whether it is runnable now. A held
/// execution (waiting on an authored `after:` gate) is not read at all, so it
/// never joins the list until released, and a listed execution that is held
/// again before it launched leaves it. What each is doing is read beside it
/// from its jobs' stored activity. `$source` is the last conjunct, so a bound
/// list can follow it. `CROSS JOIN` keeps the executions driving the issue
/// lookup.
macro_rules! live_executions_sql {
    ($index:literal, $source:expr) => {
        concat!(
            "SELECT e.id, e.issue_id, i.parent_thread_id,
                    CASE WHEN ",
            cairn_db::runnable_execution_status_sql!(),
            " THEN 1 ELSE 0 END,
                    COALESCE(e.released_at, e.started_at), e.queue_state
               FROM executions e ",
            $index,
            " CROSS JOIN issues i ON i.id = e.issue_id
              WHERE e.lifecycle IN ('canonical', 'pending')
                AND COALESCE(e.runner_device_id, ?1) = ?1 AND ",
            cairn_db::live_execution_sql!(),
            " AND NOT (",
            cairn_db::gated_unreleased_sql!(),
            ") AND ",
            $source
        )
    };
}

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

async fn stored_rows_conn(conn: &TrackedConnection) -> DbResult<Vec<StoredRow>> {
    let mut rows = conn.query(STORED_ROWS_SQL, ()).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(StoredRow {
            execution_id: row.text(0)?,
            issue_id: row.text(1)?,
            rank: row.i64(2)?,
            parked: row.i64(3)? != 0,
        });
    }
    Ok(out)
}

pub async fn stored_rows(db: &LocalDb) -> DbResult<Vec<StoredRow>> {
    db.read(|conn| Box::pin(async move { stored_rows_conn(conn).await }))
        .await
}

async fn write_rows(
    db: &LocalDb,
    rows: Vec<StoredRow>,
    dropped: Vec<String>,
    now: i64,
) -> DbResult<()> {
    db.write(move |conn| {
        let (rows, dropped) = (rows.clone(), dropped.clone());
        Box::pin(async move {
            for id in &dropped {
                conn.execute(
                    "DELETE FROM run_queue WHERE execution_id = ?1",
                    params![id.as_str()],
                )
                .await?;
            }
            for row in &rows {
                conn.execute(
                    "INSERT INTO run_queue(execution_id, issue_id, rank, parked_at, added_at)
                     VALUES (?1, ?2, ?3, CASE WHEN ?4 THEN ?5 END, ?5)
                     ON CONFLICT(execution_id) DO UPDATE SET
                       rank = excluded.rank,
                       parked_at = CASE WHEN ?4 THEN COALESCE(run_queue.parked_at, ?5) END",
                    params![
                        row.execution_id.as_str(),
                        row.issue_id.as_str(),
                        row.rank,
                        i64::from(row.parked),
                        now
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

/// Where each live execution lives, and the queue state its row last
/// recorded (`executions.queue_state`).
type Located = HashMap<String, (Arc<LocalDb>, Option<String>)>;

/// One live execution's fact and the queue state its row last recorded.
type LiveRow = (ExecutionFact, Option<String>);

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
                    thread_id: row.opt_text(2)?,
                    joinable: row.i64(3)? != 0,
                    since: row.opt_i64(4)?.unwrap_or(0),
                    activity: Activity::Dormant,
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
    for db in orch.db.all_dbs().await {
        let (device, ids) = (device.clone(), ids.clone());
        let (live, present) = db
            .read(move |conn| {
                let (device, ids) = (device.clone(), ids.clone());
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
/// `parked` when parked, none when it is seated or has nothing due (it then
/// reads as what it waits on).
pub fn recorded_state(item: &QueueItem) -> Option<&'static str> {
    match (item.parked, item.runs, item.activity) {
        (true, _, _) => Some("parked"),
        (false, false, Activity::Wanting | Activity::Active) => Some("queued"),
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
    /// Queue states recorded by the act.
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
    located: Located,
    timings: SettleTimings,
}

/// Read the list, bring its membership up to date, apply `change` to it, store
/// it, and decide it. `change` returns false when its subject is not in the
/// list, which fails the call without writing. `caller` names the pass in its
/// DEBUG timing line.
async fn under_lock(
    orch: &Orchestrator,
    caller: &'static str,
    change: impl FnOnce(&mut Vec<StoredRow>) -> Result<(), String>,
) -> Result<Pass, String> {
    let waited = std::time::Instant::now();
    let _guard = QUEUE_LOCK.lock().await;
    let wait_ms = elapsed_ms(waited);
    let locked = std::time::Instant::now();
    let local = orch.db.local.clone();
    let stored = stored_rows(&local)
        .await
        .map_err(|error| format!("failed to read the run queue: {error}"))?;
    let before = stored.clone();
    let facts_started = std::time::Instant::now();
    let (facts, known, located) = execution_facts(orch, &stored).await?;
    let facts_ms = elapsed_ms(facts_started);
    let Membership {
        mut rows, dropped, ..
    } = plan_membership(stored, &facts, &known);
    change(&mut rows)?;
    if rows != before || !dropped.is_empty() {
        write_rows(&local, rows.clone(), dropped, orch.services.clock.now())
            .await
            .map_err(|error| format!("failed to store the run queue: {error}"))?;
    }
    let state = decide(&rows, &facts, cap(orch));
    let lock_ms = elapsed_ms(locked);
    log::debug!(
        "run queue pass caller={caller} wait_ms={wait_ms} lock_ms={lock_ms} facts_ms={facts_ms} live={}",
        facts.len()
    );
    Ok(Pass {
        state,
        located,
        timings: SettleTimings {
            wait_ms,
            lock_ms,
            facts_ms,
            ..SettleTimings::default()
        },
    })
}

/// The list as it stands, membership brought up to date. This is also the
/// decision a launch asks ([`crate::orchestrator::wakes::queue_job_refusal`]):
/// the same one the settle that displaces work reads, and since it does not
/// depend on what any execution is doing, no settle between a launch's answer
/// and its first turn can read the seat differently.
pub async fn read(orch: &Orchestrator) -> Result<QueueState, String> {
    Ok(under_lock(orch, "read", |_| Ok(())).await?.state)
}

fn missing(execution_id: &str) -> String {
    format!("Execution {execution_id} is not in this runner's queue.")
}

/// Move an entry to one-based `position`, then act on what that changes: an
/// entry moved above the line starts, and whatever that pushes below it is
/// displaced.
pub async fn move_to(
    orch: &Orchestrator,
    execution_id: &str,
    position: usize,
) -> Result<QueueState, String> {
    let Pass { state, located, .. } = under_lock(orch, "move", |rows| {
        if rows
            .iter()
            .any(|row| row.execution_id == execution_id && row.parked)
        {
            return Err(format!(
                "Execution {execution_id} is parked; unpark it to put it back in the queue."
            ));
        }
        plan_move(rows, execution_id, position)
            .then_some(())
            .ok_or_else(|| missing(execution_id))
    })
    .await?;
    act(orch, &state, &located).await;
    Ok(state)
}

/// Park (`true`) or unpark an entry, then act on what that changes. A parked
/// entry has no seat, so its running work is displaced like any other entry
/// without one, and the entry below the line it frees a seat for starts.
pub async fn set_parked(
    orch: &Orchestrator,
    execution_id: &str,
    parked: bool,
) -> Result<QueueState, String> {
    let Pass { state, located, .. } = under_lock(orch, "park", |rows| {
        plan_park(rows, execution_id, parked)
            .then_some(())
            .ok_or_else(|| missing(execution_id))
    })
    .await?;
    act(orch, &state, &located).await;
    Ok(state)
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
    } = under_lock(orch, "settle", |_| Ok(())).await?;
    let acted = std::time::Instant::now();
    let acts = act(orch, &state, &located).await;
    timings.act_ms = elapsed_ms(acted);
    timings.act_records = acts.records;
    timings.act_resumes = acts.resumes;
    timings.act_resume_ms = acts.resume_ms;
    timings.act_displacements = acts.displacements;
    Ok((state, timings))
}

/// What one act did.
struct Acts {
    records: usize,
    resumes: usize,
    resume_ms: u64,
    displacements: usize,
}

/// Make the issues' statuses match the decision, resume the held work of
/// every seated execution, and displace the active work of every unseated
/// one (below the line or parked). Idempotent: a seated execution with
/// nothing held, an unchanged state, and an unseated job already holding its
/// displacement are no-ops, so a repeated settle stops nothing twice.
async fn act(orch: &Orchestrator, state: &QueueState, located: &Located) -> Acts {
    let records = record_states(state, located).await;
    let resuming = std::time::Instant::now();
    let mut resumes = 0;
    for item in state.items.iter().filter(|item| item.runs) {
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
        .filter(|item| !item.runs && item.activity == Activity::Active)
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
        records,
        resumes,
        resume_ms,
        displacements,
    }
}

#[cfg(test)]
#[path = "queue_tests.rs"]
pub(crate) mod tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use std::collections::{HashMap, HashSet};

    pub const CAP: usize = 2;

    pub fn fact(issue: &str, thread: Option<&str>, joinable: bool, since: i64) -> ExecutionFact {
        ExecutionFact {
            issue_id: issue.into(),
            thread_id: thread.map(str::to_owned),
            joinable,
            since,
            activity: Activity::Wanting,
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

    /// The rule the queue derived on every read until cairn/7675 stored its
    /// facts, kept here, in tests only, as the oracle every stored value is
    /// checked against. Production has no copy: `cairn_db::stored_status::jobs`
    /// is the one definition.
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
                             AND ah.retry_not_before IS NOT NULL AND ah.resume_gate IS NULL)))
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
