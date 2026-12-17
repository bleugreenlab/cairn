//! Derived demand: how many distinct other threads have held work waiting on
//! a run queue entry's issue.
//!
//! The edge is the gate row itself: `execution_gates.waits_on_issue`, set by
//! the one gate writer from the predicate's wait edge. Whether an edge still
//! counts, and whose thread it belongs to, is derived at read time from facts
//! every transition already writes: a satisfied or foreclosed gate leaves the
//! partial index, a released, withdrawn or superseded waiter fails the
//! execution conjuncts, a waiter whose own issue resolved is no longer
//! `gate_standing = 'held'`, and a reparented issue is walked to its root
//! thread afresh. So there is no second edge table to keep in step.
//!
//! [`derive`] runs once per settle pass, under the queue lock, between
//! membership and the decision; [`record_conn`] writes what it found in the
//! same private transaction as the list.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::turso::{params, Value};
use serde::Serialize;

use super::endorsement::{self, Endorser, Support};
use super::head_of_line::{self, HeadOfLine};
use super::projection::Owner;
use crate::execution::queue::{
    self,
    demand::{DemandStep, DerivedFacts},
    ExecutionFact, QueueState, StoredRow,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

/// How far up `parent_issue_id` a root-thread walk goes before giving up.
pub const ROOT_THREAD_DEPTH: i64 = 16;

/// Each issue's root thread: its own `parent_thread_id`, else the nearest
/// ancestor's by `parent_issue_id`, at most [`ROOT_THREAD_DEPTH`] hops up. An
/// issue with none is absent. Each step is a primary-key seek.
pub fn root_threads_sql(n: usize) -> String {
    format!(
        "WITH RECURSIVE up(start, parent, thread, depth) AS (
             SELECT id, parent_issue_id, parent_thread_id, 0 FROM issues WHERE id IN ({})
             UNION ALL
             SELECT up.start, p.parent_issue_id, p.parent_thread_id, up.depth + 1
               FROM up JOIN issues p ON p.id = up.parent
              WHERE up.thread IS NULL AND up.depth < {ROOT_THREAD_DEPTH}
         )
         SELECT start, thread FROM up WHERE thread IS NOT NULL",
        placeholders(n)
    )
}

/// The canonical-URI parts of each listed entry's issue, by primary key.
pub fn refs_sql(n: usize) -> String {
    format!(
        "SELECT i.id, p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
          WHERE i.id IN ({})",
        placeholders(n)
    )
}

/// The open gates of held, startable work waiting on any of `n` issues. The
/// `waits_on_issue IS NOT NULL` conjunct spells the partial index's
/// predicate so the planner can prove it.
pub fn demand_sql(n: usize) -> String {
    format!(
        "SELECT g.waits_on_issue, g.id, g.execution_id, g.predicate_json, e.issue_id
           FROM execution_gates g
           JOIN executions e ON e.id = g.execution_id
          WHERE g.waits_on_issue IN ({}) AND g.waits_on_issue IS NOT NULL
            AND g.satisfied_at IS NULL AND g.foreclosed_at IS NULL
            AND e.released_at IS NULL AND e.gate_standing = 'held'
            AND e.lifecycle IN ('canonical', 'pending')",
        placeholders(n)
    )
}

fn thread_names_sql(n: usize) -> String {
    format!(
        "SELECT id, name FROM threads WHERE id IN ({})",
        placeholders(n)
    )
}

fn text_values(values: &[String]) -> Vec<Value> {
    values
        .iter()
        .map(|value| Value::Text(value.clone()))
        .collect()
}

async fn pairs_conn(
    conn: &TrackedConnection,
    sql: impl Fn(usize) -> String,
    ids: &[String],
) -> DbResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    for chunk in ids.chunks(IN_LIST_CHUNK) {
        let mut rows = conn.query(&sql(chunk.len()), text_values(chunk)).await?;
        while let Some(row) = rows.next().await? {
            out.push((row.text(0)?, row.text(1)?));
        }
    }
    Ok(out)
}

/// Every issue's root thread among `issue_ids`, in one database.
pub async fn root_threads_conn(
    conn: &TrackedConnection,
    issue_ids: &[String],
) -> DbResult<HashMap<String, String>> {
    Ok(pairs_conn(conn, root_threads_sql, issue_ids)
        .await?
        .into_iter()
        .collect())
}

/// One open gate of another thread's held work on an entry's issue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Edge {
    pub gate_id: String,
    pub execution_id: String,
    pub fact: String,
}

/// The demand on one entry: the distinct waiting root threads (other than
/// the entry's own) and the edges that carry them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Demand {
    /// Thread id to its name, as the note names it.
    pub threads: BTreeMap<String, String>,
    pub edges: Vec<Edge>,
}

impl Demand {
    pub fn count(&self) -> u32 {
        u32::try_from(self.threads.len()).unwrap_or(u32::MAX)
    }
}

/// The blocker side of an entry: where its issue lives and whose it is.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Blocker {
    uri: String,
    /// `cairn/8448`, as notes write an issue.
    label: String,
    thread: Option<String>,
}

/// One waiting gate as its own database reads it.
struct Waiter {
    uri: String,
    edge: Edge,
    thread: Option<String>,
    thread_name: Option<String>,
}

async fn blockers_conn(
    conn: &TrackedConnection,
    issue_ids: &[String],
) -> DbResult<HashMap<String, Blocker>> {
    let mut uris = HashMap::new();
    for chunk in issue_ids.chunks(IN_LIST_CHUNK) {
        let mut rows = conn
            .query(&refs_sql(chunk.len()), text_values(chunk))
            .await?;
        while let Some(row) = rows.next().await? {
            let (id, key, number) = (row.text(0)?, row.text(1)?, row.i64(2)?);
            let number = i32::try_from(number).unwrap_or_default();
            let key = cairn_uri::canonical_project(&key);
            uris.insert(
                id,
                (
                    cairn_uri::build_issue_uri(&key, number),
                    format!("{key}/{number}"),
                ),
            );
        }
    }
    let threads = root_threads_conn(conn, issue_ids).await?;
    Ok(uris
        .into_iter()
        .map(|(id, (uri, label))| {
            let thread = threads.get(&id).cloned();
            (id, Blocker { uri, label, thread })
        })
        .collect())
}

async fn waiters_conn(conn: &TrackedConnection, refs: &[String]) -> DbResult<Vec<Waiter>> {
    let mut found = Vec::new();
    for chunk in refs.chunks(IN_LIST_CHUNK) {
        let mut rows = conn
            .query(&demand_sql(chunk.len()), text_values(chunk))
            .await?;
        while let Some(row) = rows.next().await? {
            let predicate = row.text(3)?;
            let fact = cairn_workflow::gates::store::waited_edge(&predicate)
                .map(|(fact, _)| fact)
                .unwrap_or_default();
            found.push((
                row.text(0)?,
                Edge {
                    gate_id: row.text(1)?,
                    execution_id: row.text(2)?,
                    fact,
                },
                row.opt_text(4)?,
            ));
        }
    }
    if found.is_empty() {
        return Ok(Vec::new());
    }
    let issues: Vec<String> = found
        .iter()
        .filter_map(|(_, _, issue)| issue.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let threads = root_threads_conn(conn, &issues).await?;
    let ids: Vec<String> = threads
        .values()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let names: HashMap<String, String> = pairs_conn(conn, thread_names_sql, &ids)
        .await?
        .into_iter()
        .collect();
    Ok(found
        .into_iter()
        .map(|(uri, edge, issue)| {
            let thread = issue.and_then(|issue| threads.get(&issue).cloned());
            let thread_name = thread.as_ref().and_then(|id| names.get(id).cloned());
            Waiter {
                uri,
                edge,
                thread,
                thread_name,
            }
        })
        .collect())
}

/// What the read found: each listed execution's demand (absent when none)
/// and its blocker label, for the notes.
#[derive(Debug, Default)]
pub struct Read {
    pub demand: HashMap<String, Demand>,
    labels: HashMap<String, String>,
}

/// Read the demand on every known entry of `rows` across the open databases
/// `dbs`: one refs read per database that holds entries, and, when any entry
/// has an issue, one demand read per database (a waiter may live in another
/// database than the issue it waits on).
pub async fn read(
    dbs: &[Arc<LocalDb>],
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    located: &HashMap<String, (Arc<LocalDb>, Option<String>)>,
) -> Result<Read, String> {
    // Each blocker issue's canonical URI and root thread, read where it lives.
    let mut blockers: HashMap<String, Blocker> = HashMap::new();
    for db in dbs {
        let issues: Vec<String> = rows
            .iter()
            .filter(|row| facts.contains_key(&row.execution_id))
            .filter(|row| {
                located
                    .get(&row.execution_id)
                    .is_some_and(|(owner, _)| Arc::ptr_eq(owner, db))
            })
            .map(|row| row.issue_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if issues.is_empty() {
            continue;
        }
        let found = db
            .read(move |conn| {
                let issues = issues.clone();
                Box::pin(async move { blockers_conn(conn, &issues).await })
            })
            .await
            .map_err(|error| format!("failed to read the run queue's issues: {error}"))?;
        blockers.extend(found);
    }
    let refs: Vec<String> = blockers
        .values()
        .map(|blocker| blocker.uri.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut out = Read::default();
    if refs.is_empty() {
        return Ok(out);
    }
    let mut waiters = Vec::new();
    for db in dbs {
        let refs = refs.clone();
        waiters.extend(
            db.read(move |conn| {
                let refs = refs.clone();
                Box::pin(async move { waiters_conn(conn, &refs).await })
            })
            .await
            .map_err(|error| format!("failed to read the run queue's demand: {error}"))?,
        );
    }
    let mut by_uri: HashMap<&str, Vec<&Waiter>> = HashMap::new();
    for waiter in &waiters {
        by_uri.entry(waiter.uri.as_str()).or_default().push(waiter);
    }
    for row in rows {
        let Some(blocker) = facts
            .contains_key(&row.execution_id)
            .then(|| blockers.get(&row.issue_id))
            .flatten()
        else {
            continue;
        };
        out.labels
            .insert(row.execution_id.clone(), blocker.label.clone());
        let mut demand = Demand::default();
        for waiter in by_uri.get(blocker.uri.as_str()).into_iter().flatten() {
            let Some(thread) = &waiter.thread else {
                continue;
            };
            if Some(thread) == blocker.thread.as_ref() {
                continue;
            }
            demand.threads.insert(
                thread.clone(),
                waiter.thread_name.clone().unwrap_or_else(|| thread.clone()),
            );
            demand.edges.push(waiter.edge.clone());
        }
        if !demand.threads.is_empty() {
            out.demand.insert(row.execution_id.clone(), demand);
        }
    }
    Ok(out)
}

/// `1 thread waiting`, `2 threads waiting`: the plain fact every surface shows.
pub fn phrase(count: u32) -> String {
    match count {
        1 => "1 thread waiting".into(),
        n => format!("{n} threads waiting"),
    }
}

/// One entry whose count or position the demand step changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub execution_id: String,
    /// The count recorded before this pass, so a passed entry (unchanged
    /// count, lower place) reads apart from one that lost its demand.
    pub from_count: u32,
    pub count: u32,
    pub threads: Vec<String>,
    pub edges: Vec<Edge>,
    /// Held a seat before this pass: demand found it already running.
    pub seated: bool,
    /// Holds a seat after this pass, by any route (a seat this pass freed
    /// and demand gave it included).
    pub seated_after: bool,
    pub from_rank: i64,
    pub to_rank: i64,
}

/// Exact endorsement evidence, separate from demand's measurement contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EndorsementReceipt {
    pub execution_id: String,
    pub from_support: Support,
    pub support: Support,
    pub threads: Vec<EndorsementShare>,
    pub seated: bool,
    pub seated_after: bool,
    pub from_rank: i64,
    pub to_rank: i64,
    #[serde(skip)]
    pub reason: String,
}

/// One entry whose head-of-line fact changed, or that a head entry passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadReceipt {
    pub execution_id: String,
    pub from: Option<HeadOfLine>,
    pub to: Option<HeadOfLine>,
    pub seated: bool,
    pub seated_after: bool,
    pub from_rank: i64,
    pub to_rank: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EndorsementShare {
    pub id: String,
    pub share: Support,
}

fn endorsement_phrase(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [name] => format!("endorsed by {name}"),
        [a, b] => format!("endorsed by {a}, {b}"),
        _ => format!("endorsed by {}", names.len()),
    }
}

/// What one demand step owes the private store, written beside the list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Effects {
    pub receipts: Vec<Receipt>,
    pub endorsements: Vec<EndorsementReceipt>,
    pub endorsement_reinsertions: Vec<String>,
    pub heads: Vec<HeadReceipt>,
    pub head_reinsertions: Vec<String>,
    /// Passive notes to blockers' owners whose count rose above zero.
    pub notes: Vec<(Owner, String)>,
    /// Owners of entries the step passed: their existing summary republishes.
    pub passed: Vec<Owner>,
    /// Movable entries whose tier changed into one their owner already holds
    /// another movable entry in: pairwise ranks them there.
    pub reinsertions: Vec<String>,
}

impl Effects {
    pub fn is_empty(&self) -> bool {
        self.receipts.is_empty()
            && self.endorsements.is_empty()
            && self.endorsement_reinsertions.is_empty()
            && self.heads.is_empty()
            && self.head_reinsertions.is_empty()
            && self.notes.is_empty()
            && self.passed.is_empty()
            && self.reinsertions.is_empty()
    }
}

fn owner_of(fact: &ExecutionFact) -> Owner {
    Owner {
        project_id: fact.project_id.clone(),
        thread_id: fact.thread_id.clone(),
    }
}

/// The effects of one step: `pre` is the list before it, `rows` after,
/// `before` the stored list (whose counts are the last recorded), `state` the
/// decision on `rows`.
#[allow(clippy::too_many_arguments)]
pub fn effects(
    pre: &[StoredRow],
    rows: &[StoredRow],
    before: &[StoredRow],
    read: &Read,
    endorsers: &HashMap<String, Vec<Endorser>>,
    step: &DemandStep,
    state: &QueueState,
    facts: &HashMap<String, ExecutionFact>,
) -> Effects {
    let recorded: HashMap<&str, u32> = before
        .iter()
        .map(|row| (row.execution_id.as_str(), row.demand))
        .collect();
    let ranks: HashMap<&str, i64> = pre
        .iter()
        .map(|row| (row.execution_id.as_str(), row.rank))
        .collect();
    let old: HashMap<&str, &StoredRow> = before
        .iter()
        .map(|row| (row.execution_id.as_str(), row))
        .collect();
    let mut out = Effects::default();
    let mut passed = HashSet::new();
    for row in rows {
        let Some(fact) = facts.get(&row.execution_id) else {
            continue;
        };
        let was = recorded
            .get(row.execution_id.as_str())
            .copied()
            .unwrap_or(0);
        let from_rank = ranks
            .get(row.execution_id.as_str())
            .copied()
            .unwrap_or(row.rank);
        let previous = old.get(row.execution_id.as_str());
        let from_support = previous.map(|row| row.support.clone()).unwrap_or_default();
        let from_head = previous.and_then(|row| row.head_of_line.clone());
        let demand_changed = was != row.demand;
        let support_changed = from_support != row.support;
        let head_changed = from_head != row.head_of_line;
        let rank_changed = from_rank != row.rank;
        // Attribute a merely passed entry by actual relative-order flips, not
        // by whether some unrelated fact happened to change in this pass.
        let passed_by = |changed: &dyn Fn(&StoredRow) -> bool| {
            rank_changed
                && rows.iter().any(|other| {
                    if other.execution_id == row.execution_id {
                        return false;
                    }
                    let other_from = ranks
                        .get(other.execution_id.as_str())
                        .copied()
                        .unwrap_or(other.rank);
                    let flipped = (other_from < from_rank) != (other.rank < row.rank);
                    flipped && changed(other)
                })
        };
        let passed_by_head = passed_by(&|other| {
            old.get(other.execution_id.as_str())
                .and_then(|row| row.head_of_line.as_ref())
                != other.head_of_line.as_ref()
        });
        let passed_by_demand = !passed_by_head
            && passed_by(&|other| {
                recorded
                    .get(other.execution_id.as_str())
                    .copied()
                    .unwrap_or(0)
                    != other.demand
            });
        let only_passed = !demand_changed && !support_changed && !head_changed && rank_changed;
        let seated = step.seated_before.contains(&row.execution_id);
        let seated_after = state.runs(&row.execution_id);
        // A receipt records the entry's own reason changing; an entry a head
        // entry merely passed gets none, so a non-empty `to` with an empty
        // `from` is exactly one gain.
        if head_changed {
            out.heads.push(HeadReceipt {
                execution_id: row.execution_id.clone(),
                from: from_head.clone(),
                to: row.head_of_line.clone(),
                seated,
                seated_after,
                from_rank,
                to_rank: row.rank,
            });
        }
        if let (None, Some(head)) = (&from_head, &row.head_of_line) {
            let label = read
                .labels
                .get(&row.execution_id)
                .cloned()
                .unwrap_or_else(|| row.issue_id.clone());
            let place = state
                .item(&row.execution_id)
                .map(|item| item.state(None))
                .unwrap_or_default();
            out.notes.push((
                owner_of(fact),
                format!("{label}: head of line, {}; {place}", head.phrase()),
            ));
        }
        let endorsement = endorsers.get(&row.issue_id);
        let names: Vec<String> = endorsement
            .into_iter()
            .flatten()
            .map(|e| e.thread_name.clone())
            .collect();
        let reason = if row.demand > 0 {
            phrase(row.demand)
        } else {
            endorsement_phrase(&names)
        };
        if support_changed || (only_passed && !passed_by_demand && !passed_by_head) {
            out.endorsements.push(EndorsementReceipt {
                execution_id: row.execution_id.clone(),
                from_support,
                support: row.support.clone(),
                threads: endorsement
                    .into_iter()
                    .flatten()
                    .map(|e| EndorsementShare {
                        id: e.thread_id.clone(),
                        share: e.share.clone(),
                    })
                    .collect(),
                seated: step.seated_before.contains(&row.execution_id),
                seated_after: state.runs(&row.execution_id),
                from_rank,
                to_rank: row.rank,
                reason,
            });
        }
        let gained: Vec<String> = endorsement
            .into_iter()
            .flatten()
            .filter(|e| previous.is_none_or(|old| !old.endorsed_by.contains(&e.thread_id)))
            .map(|e| e.thread_name.clone())
            .collect();
        if !gained.is_empty() {
            let label = read
                .labels
                .get(&row.execution_id)
                .cloned()
                .unwrap_or_else(|| row.issue_id.clone());
            out.notes.push((
                owner_of(fact),
                format!("{label}: {}", endorsement_phrase(&gained)),
            ));
        }
        let demand = read.demand.get(&row.execution_id);
        if demand_changed || (only_passed && passed_by_demand) {
            out.receipts.push(Receipt {
                execution_id: row.execution_id.clone(),
                from_count: was,
                count: row.demand,
                threads: demand
                    .map(|demand| demand.threads.keys().cloned().collect())
                    .unwrap_or_default(),
                edges: demand
                    .map(|demand| demand.edges.clone())
                    .unwrap_or_default(),
                seated,
                seated_after,
                from_rank,
                to_rank: row.rank,
            });
        }
        if row.rank > from_rank && passed.insert(owner_of(fact).key()) {
            out.passed.push(owner_of(fact));
        }
        if was != row.demand && row.demand > 0 {
            let names: Vec<&str> = demand
                .map(|demand| demand.threads.values().map(String::as_str).collect())
                .unwrap_or_default();
            let label = read
                .labels
                .get(&row.execution_id)
                .cloned()
                .unwrap_or_else(|| row.issue_id.clone());
            let place = state
                .item(&row.execution_id)
                .map(|item| item.state(None))
                .unwrap_or_default();
            out.notes.push((
                owner_of(fact),
                format!(
                    "{label}: {} ({}); {place}",
                    phrase(row.demand),
                    names.join(", ")
                ),
            ));
        }
        if (demand_changed || support_changed || head_changed)
            && step.movable.contains(&row.execution_id)
        {
            let owner = owner_of(fact);
            let tier = row.fact_tier();
            let shares_tier = rows.iter().any(|other| {
                other.execution_id != row.execution_id
                    && other.fact_tier() == tier
                    && step.movable.contains(&other.execution_id)
                    && facts
                        .get(&other.execution_id)
                        .is_some_and(|fact| owner_of(fact) == owner)
            });
            if shares_tier {
                if head_changed {
                    out.head_reinsertions.push(row.execution_id.clone());
                } else if support_changed {
                    out.endorsement_reinsertions.push(row.execution_id.clone());
                } else {
                    out.reinsertions.push(row.execution_id.clone());
                }
            }
        }
    }
    out
}

/// The entries an explicit move protects, by their current membership.
pub const PINNED_SQL: &str = "SELECT l.execution_id FROM queue_position_locks l
     JOIN run_queue q ON q.execution_id = l.execution_id AND q.membership_id = l.membership_id";

/// The demand step of one settle pass: read the demand, reorder `rows`, and
/// say what the private store owes for it.
#[allow(clippy::too_many_arguments)]
pub async fn derive(
    orch: &Orchestrator,
    before: &[StoredRow],
    rows: &mut [StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
    inherited: &HashMap<String, String>,
    located: &HashMap<String, (Arc<LocalDb>, Option<String>)>,
    cap: usize,
) -> Result<Effects, String> {
    let pins: HashSet<String> = orch
        .db
        .local
        .query_all(PINNED_SQL, (), |row| row.text(0))
        .await
        .map_err(|error| format!("failed to read the run queue's pins: {error}"))?
        .into_iter()
        .collect();
    let dbs = orch.db.all_dbs().await;
    let read = read(&dbs, rows, facts, located).await?;
    let issues: Vec<String> = rows
        .iter()
        .filter(|row| facts.contains_key(&row.execution_id))
        .map(|row| row.issue_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let endorsers = if issues.is_empty() {
        HashMap::new()
    } else {
        endorsement::read_endorsers(&dbs, &issues).await?
    };
    let endorsement: HashMap<String, (Support, Vec<String>)> = rows
        .iter()
        .filter(|row| facts.contains_key(&row.execution_id))
        .map(|row| {
            let entries = endorsers.get(&row.issue_id);
            let mut support = Support::default();
            let mut ids = Vec::new();
            for entry in entries.into_iter().flatten() {
                support += entry.share.clone();
                ids.push(entry.thread_id.clone());
            }
            (row.execution_id.clone(), (support, ids))
        })
        .collect();
    let derived = DerivedFacts {
        demand: read
            .demand
            .iter()
            .map(|(id, demand)| (id.clone(), demand.count()))
            .collect(),
        endorsement,
        head: head_of_line::read(&dbs, rows, facts, located).await?,
    };
    let pre = rows.to_vec();
    let step =
        queue::demand::plan_facts(rows, before, facts, known, inherited, &pins, &derived, cap);
    let state = queue::decide(rows, facts, cap);
    Ok(effects(
        &pre, rows, before, &read, &endorsers, &step, &state, facts,
    ))
}

/// Write `effects` in the transaction that stores the list: one
/// `scorer='demand'`, `'endorsement'` or `'head_of_line'` receipt per changed
/// entry, the owners' passive notes
/// (never a wake), the passed owners' summary republication, and the
/// reinsertion requests.
pub async fn record_conn(conn: &TrackedConnection, effects: &Effects, now: i64) -> DbResult<()> {
    for receipt in &effects.receipts {
        let mut rows = conn
            .query(
                "SELECT membership_id, project_id, owner_key FROM run_queue WHERE execution_id = ?1",
                params![receipt.execution_id.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let (membership, project, owner_key) = (row.text(0)?, row.text(1)?, row.text(2)?);
        drop(rows);
        let id = format!("demand:{}", uuid::Uuid::new_v4());
        let payload = serde_json::json!({
            "from_count": receipt.from_count,
            "count": receipt.count,
            "threads": receipt.threads,
            "edges": receipt.edges,
            "seated": receipt.seated,
            "seated_after": receipt.seated_after,
            "from_rank": receipt.from_rank,
            "to_rank": receipt.to_rank,
        });
        let reason = if receipt.count == 0 {
            String::new()
        } else {
            phrase(receipt.count)
        };
        conn.execute(
            "INSERT INTO queue_placements
             (id, project_id, owner_key, execution_id, membership_id, job_id, status, scorer,
              scorer_version, reason, application_key, applied_at, created_at, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, 'demand', 'applied', 'demand', 1, ?6, ?1, ?7, ?7, ?8)",
            params![
                id.as_str(),
                project.as_str(),
                owner_key.as_str(),
                receipt.execution_id.as_str(),
                membership.as_str(),
                reason.as_str(),
                now,
                payload.to_string()
            ],
        )
        .await?;
    }
    for receipt in &effects.endorsements {
        let mut rows = conn.query(
            "SELECT membership_id, project_id, owner_key FROM run_queue WHERE execution_id = ?1",
            params![receipt.execution_id.as_str()],
        ).await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let (membership, project, owner_key) = (row.text(0)?, row.text(1)?, row.text(2)?);
        drop(rows);
        let id = format!("endorsement:{}", uuid::Uuid::new_v4());
        let payload = serde_json::json!({
            "from_support": receipt.from_support, "support": receipt.support,
            "threads": receipt.threads, "seated": receipt.seated, "seated_after": receipt.seated_after,
            "from_rank": receipt.from_rank, "to_rank": receipt.to_rank,
        });
        conn.execute(
            "INSERT INTO queue_placements
             (id, project_id, owner_key, execution_id, membership_id, job_id, status, scorer,
              scorer_version, reason, application_key, applied_at, created_at, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, 'endorsement', 'applied', 'endorsement', 1, ?6, ?1, ?7, ?7, ?8)",
            params![id.as_str(), project.as_str(), owner_key.as_str(), receipt.execution_id.as_str(),
                membership.as_str(), receipt.reason.as_str(), now, payload.to_string()],
        ).await?;
    }
    for receipt in &effects.heads {
        let mut rows = conn
            .query(
                "SELECT membership_id, project_id, owner_key FROM run_queue WHERE execution_id = ?1",
                params![receipt.execution_id.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let (membership, project, owner_key) = (row.text(0)?, row.text(1)?, row.text(2)?);
        drop(rows);
        let id = format!("head_of_line:{}", uuid::Uuid::new_v4());
        let payload = serde_json::json!({
            "from": receipt.from, "to": receipt.to,
            "seated": receipt.seated, "seated_after": receipt.seated_after,
            "from_rank": receipt.from_rank, "to_rank": receipt.to_rank,
        });
        let reason = receipt
            .to
            .as_ref()
            .map(HeadOfLine::phrase)
            .unwrap_or_default();
        conn.execute(
            "INSERT INTO queue_placements
             (id, project_id, owner_key, execution_id, membership_id, job_id, status, scorer,
              scorer_version, reason, application_key, applied_at, created_at, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, 'head_of_line', 'applied', 'head_of_line', 1, ?6, ?1, ?7, ?7, ?8)",
            params![
                id.as_str(),
                project.as_str(),
                owner_key.as_str(),
                receipt.execution_id.as_str(),
                membership.as_str(),
                reason.as_str(),
                now,
                payload.to_string()
            ],
        )
        .await?;
    }
    for (owner, note) in &effects.notes {
        super::passive::queue_note(conn, owner, note, now).await?;
    }
    for owner in &effects.passed {
        conn.execute(
            "UPDATE queue_placement_jobs SET summary_generation = summary_generation + 1, updated_at = ?2
              WHERE id = ?1 AND kind = 'rescore' AND summary_generation > 0",
            params![format!("rescore:{}", owner.key()), now],
        )
        .await?;
    }
    for (execution_id, cause) in effects
        .reinsertions
        .iter()
        .map(|id| (id, "demand"))
        .chain(
            effects
                .endorsement_reinsertions
                .iter()
                .map(|id| (id, "endorsement")),
        )
        .chain(
            effects
                .head_reinsertions
                .iter()
                .map(|id| (id, "head_of_line")),
        )
    {
        let membership = cairn_core_base::storage::query_opt_text_conn(
            conn,
            "SELECT membership_id FROM run_queue WHERE execution_id = ?1",
            params![execution_id.as_str()],
        )
        .await?;
        if let Some(membership) = membership {
            super::store::request_reinsertion(conn, execution_id, &membership, cause).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "demand_tests.rs"]
mod tests;
