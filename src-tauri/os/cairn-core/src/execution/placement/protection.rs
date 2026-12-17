//! Explicit queue acts and their durable protection, shared by all mutation doors.
use std::collections::HashMap;

use cairn_db::turso::params;
use serde::Serialize;

use crate::execution::queue::{self, ExecutionFact, QueueState, StoredRow};
use cairn_core_base::storage::{DbResult, RowExt, TrackedConnection};

#[derive(Debug, Clone)]
pub struct Actor {
    pub provenance: serde_json::Value,
    pub project_id: Option<String>,
    pub thread_id: Option<String>,
}

#[derive(Debug, Clone)]
pub enum Mutation {
    Move {
        execution_id: String,
        position: usize,
    },
    Park {
        execution_id: String,
        parked: bool,
    },
    Unpin {
        execution_ids: Vec<String>,
        membership_ids: Option<Vec<String>>,
    },
}

impl Mutation {
    pub fn ids(&self) -> Vec<&str> {
        match self {
            Self::Move { execution_id, .. } | Self::Park { execution_id, .. } => vec![execution_id],
            Self::Unpin { execution_ids, .. } => execution_ids.iter().map(String::as_str).collect(),
        }
    }

    pub fn operation(&self) -> &'static str {
        match self {
            Self::Move { .. } => "move",
            Self::Park { parked: true, .. } => "park",
            Self::Park { parked: false, .. } => "unpark",
            Self::Unpin { .. } => "unpin",
        }
    }
}

/// Called only with fresh facts while the queue lock is held.
pub fn validate(
    actor: &Actor,
    mutation: &Mutation,
    facts: &HashMap<String, ExecutionFact>,
) -> Result<(), String> {
    if mutation.ids().is_empty() {
        return Err("Name at least one protected execution.".into());
    }
    // Unavailable owning databases leave stored members in the queue. Only
    // scoped actors need live ownership facts; apply still requires membership.
    if actor.project_id.is_none() && actor.thread_id.is_none() {
        return Ok(());
    }
    for id in mutation.ids() {
        let fact = facts
            .get(id)
            .ok_or_else(|| format!("Execution {id} is not available on this runner."))?;
        if actor
            .project_id
            .as_ref()
            .is_some_and(|project| project != &fact.project_id)
            || actor
                .thread_id
                .as_ref()
                .is_some_and(|thread| fact.thread_id.as_ref() != Some(thread))
        {
            return Err(
                "Refused: an agent may act only on executions in its own project's thread slice."
                    .into(),
            );
        }
    }
    Ok(())
}

/// Apply a park or unpin. A move is planned in the shown order by
/// `queue::plan_shown_move` or within an own slice, never here.
pub fn apply(rows: &mut Vec<StoredRow>, mutation: &Mutation) -> Result<(), String> {
    let found = match mutation {
        Mutation::Move { .. } => return Err("A move is planned in the shown order.".into()),
        Mutation::Park {
            execution_id,
            parked,
        } => queue::plan_park(rows, execution_id, *parked),
        Mutation::Unpin { execution_ids, .. } => execution_ids
            .iter()
            .all(|id| rows.iter().any(|row| &row.execution_id == id)),
    };
    found
        .then_some(())
        .ok_or_else(|| "Execution is absent or parked; unpark it before moving it.".into())
}

/// One side of an override's evidence. Both ranks are one-based.
#[derive(Serialize)]
struct Position {
    /// The stored `run_queue.rank`: unparked entries first, then parked ones,
    /// so a parked entry still has one.
    rank: Option<usize>,
    /// Place among unparked entries, the number a move names; `None` when parked.
    listed_rank: Option<usize>,
    visible: Option<queue::QueuePlace>,
    owner_ordinal: Option<usize>,
    owner_size: usize,
    parked: bool,
    fact: super::projection::FactTier,
}

fn position(
    state: &QueueState,
    id: &str,
    facts: &HashMap<String, ExecutionFact>,
    tier: &super::projection::FactTier,
) -> String {
    let item = state.item(id);
    let subject = facts.get(id);
    let owner_entries: Vec<_> = state
        .items
        .iter()
        .filter(|entry| {
            !entry.runs
                && !entry.parked
                && facts.get(&entry.execution_id).is_some_and(|fact| {
                    subject.is_some_and(|subject| {
                        fact.project_id == subject.project_id && fact.thread_id == subject.thread_id
                    })
                })
        })
        .collect();
    serde_json::to_string(&Position {
        rank: state
            .items
            .iter()
            .position(|item| item.execution_id == id)
            .map(|at| at + 1),
        listed_rank: item.and_then(|item| item.rank),
        visible: item.and_then(|item| item.place),
        owner_ordinal: owner_entries
            .iter()
            .position(|item| item.execution_id == id)
            .map(|at| at + 1),
        owner_size: owner_entries.len(),
        parked: item.is_some_and(|item| item.parked),
        fact: tier.clone(),
    })
    .expect("position is serializable")
}

/// Must run in the same private transaction as the rank writes. Even a no-op
/// move creates protection and evidence; parking never releases protection.
pub async fn record_conn(
    conn: &TrackedConnection,
    actor: &Actor,
    mutation: &Mutation,
    before: &QueueState,
    after: &QueueState,
    facts: &HashMap<String, ExecutionFact>,
    now: i64,
) -> DbResult<()> {
    for id in mutation.ids() {
        let mut rows = conn
            .query(
                "SELECT membership_id, project_id, owner_key, demand, support, head_of_line FROM run_queue WHERE execution_id=?1",
                params![id],
            )
            .await?;
        let row = rows
            .next()
            .await?
            .expect("validated queue member is persisted");
        let membership: String = row.text(0)?;
        let project: String = row.text(1)?;
        let owner: String = row.text(2)?;
        let tier = super::projection::FactTier {
            head: !row.text(5)?.is_empty(),
            demand: u32::try_from(row.i64(3)?).unwrap_or_default(),
            support: row.text(4)?.parse().unwrap_or_default(),
        };
        drop(rows);
        let mut locks = conn
            .query(
                "SELECT 1 FROM queue_position_locks WHERE execution_id=?1 AND membership_id=?2",
                params![id, membership.as_str()],
            )
            .await?;
        let was_pinned = locks.next().await?.is_some();
        drop(locks);
        let pinned = match mutation {
            Mutation::Move { .. } => true,
            Mutation::Unpin { .. } => false,
            Mutation::Park { .. } => was_pinned,
        };
        let actor_json = actor.provenance.to_string();
        if matches!(mutation, Mutation::Move { .. }) {
            conn.execute(
                "INSERT INTO queue_position_locks(execution_id,membership_id,project_id,owner_key,actor_json,created_at)
                 VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(execution_id) DO UPDATE SET
                 membership_id=excluded.membership_id,project_id=excluded.project_id,owner_key=excluded.owner_key,
                 actor_json=excluded.actor_json,created_at=excluded.created_at",
                params![id,membership.as_str(),project.as_str(),owner.as_str(),actor_json.as_str(),now],
            ).await?;
        } else if matches!(mutation, Mutation::Unpin { .. }) {
            conn.execute(
                "DELETE FROM queue_position_locks WHERE execution_id=?1 AND membership_id=?2",
                params![id, membership.as_str()],
            )
            .await?;
        }
        conn.execute(
            "UPDATE run_queue SET version=version+1 WHERE execution_id=?1",
            params![id],
        )
        .await?;
        let mut comparison_ids = Vec::<String>::new();
        if matches!(mutation, Mutation::Move { .. }) {
            let issue = &after.item(id).expect("validated member").issue_id;
            let mut comparisons = conn.query(
                "SELECT id FROM queue_comparisons WHERE issue_a=?1 UNION SELECT id FROM queue_comparisons WHERE issue_b=?1",
                params![issue.as_str()],
            ).await?;
            let mut candidates = Vec::<String>::new();
            while let Some(row) = comparisons.next().await? {
                candidates.push(row.text(0)?);
            }
            drop(comparisons);
            for candidate in candidates {
                let mut replay = conn
                    .query(
                        "SELECT payload FROM queue_comparisons WHERE id=?1",
                        params![candidate.as_str()],
                    )
                    .await?;
                if let Some(row) = replay.next().await? {
                    let payload: String = row.text(0)?;
                    if let Ok(evidence) =
                        serde_json::from_str::<super::scorer::ComparisonEvidence>(&payload)
                    {
                        if contradicts_move(&evidence, before, after) {
                            comparison_ids.push(candidate);
                        }
                    }
                }
            }
        }
        conn.execute(
            "INSERT INTO queue_overrides(id,execution_id,membership_id,project_id,owner_key,actor_json,operation,before_json,after_json,protection_before,protection_after,comparison_ids_json,created_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            params![uuid::Uuid::new_v4().to_string(),id,membership,project,owner,actor_json,mutation.operation(),
                position(before,id,facts,&tier),position(after,id,facts,&tier),i64::from(was_pinned),i64::from(pinned),
                serde_json::to_string(&comparison_ids).expect("ids serialize"),now],
        ).await?;
    }
    Ok(())
}

fn relative_order(state: &QueueState, a: &str, b: &str) -> Option<bool> {
    let ranks = |issue: &str| {
        let mut entries = state
            .items
            .iter()
            .filter(|item| item.issue_id == issue && !item.parked);
        let rank = entries.next()?.rank?;
        entries.next().is_none().then_some(rank)
    };
    Some(ranks(a)? < ranks(b)?)
}

fn contradicts_move(
    evidence: &super::scorer::ComparisonEvidence,
    before: &QueueState,
    after: &QueueState,
) -> bool {
    use super::scorer::Comparison;
    let preferred_a = match evidence.outcome {
        Comparison::Before => true,
        Comparison::After => false,
        Comparison::Tie | Comparison::Unavailable | Comparison::SliceExpired => return false,
    };
    let old = relative_order(before, &evidence.a, &evidence.b);
    let new = relative_order(after, &evidence.a, &evidence.b);
    old != new && new.is_some_and(|a_first| a_first != preferred_a)
}
