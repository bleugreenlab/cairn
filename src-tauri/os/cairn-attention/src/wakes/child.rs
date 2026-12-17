//! Child attention: which node currently coordinates a child issue.
//!
//! A child issue's question, permission, review, resolved, and message facts are
//! addressed to the node that **spawned** the child — the node that filed it owns
//! what it filed — falling back to whichever node is currently driving the parent
//! issue when there is no usable spawner.
//!
//! Both layers are resolved live, on every wake. `issues.parent_job_id` is a
//! durable fact (which node created this child), never a cached route: it names
//! the recipient only while it is still a valid target — live, sitting on the
//! child's *current* parent issue, and not stranded on a superseded execution.
//! That validation is what keeps CAIRN-3293's staleness out. Its two failure
//! modes are exactly the two checks: a coordinator whose execution has been
//! superseded stops receiving, and a job that filed a child under someone else's
//! parent never receives at all.
//!
//! Dropping the spawner entirely (CAIRN-3293's fix) traded that staleness for a
//! worse mis-delivery: `create_jobs_for_execution` mints every node of a graph in
//! one pass with one shared `created_at`, so on any multi-agent recipe
//! (plan>coordinator, build) a pure newest-first derivation resolved the tie
//! to whichever recipe-root sorted first — the upstream planner, not the
//! coordinator that actually spawned the children.
//!
//! A parent issue that is resolved (merged, closed, done), or that is open with
//! no live node able to act on it, owns none of its children's attention: the
//! rule is asked again one level up, of the parent's own parent edge, until an
//! unresolved issue with a live owner or an active thread answers. A resolved
//! issue's nodes can never run again, so naming one as a child's gate owner
//! leaves the gate waiting on nobody. When an issue resolves, attention its
//! nodes still owe for children reached this way moves to the new owner
//! ([`hand_off_child_attention`]).
//!
//! The scope of the watch is fixed (the child issue, plus
//! [`DEFAULT_CHILD_FACT_KINDS`]); only the recipient varies, so the recipient is
//! the only thing resolved live. A node that wants to opt out writes an explicit
//! row (`mute` or `unsubscribe`), and an explicit row always wins over the
//! derived watch — see the parent edge in [`super::recipients`].

use std::collections::{HashMap, HashSet};

use cairn_db::turso::params;

use crate::storage::{DbResult, LocalDb, RowExt};

/// The node that currently owns `child_issue_uri`'s attention, or `None` when
/// the issue has no parent edge (a root issue, or one orphaned by a patch) and
/// no node is driving it.
///
/// See [`coordinating_job_for_child`] for the resolution rule; this is its
/// URI-addressed entry point.
pub async fn coordinating_job_for_child_issue(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    child_issue_uri: &str,
) -> Result<Option<String>, String> {
    let child_issue_uri = child_issue_uri.to_string();
    db.write(|conn| {
        let host = host.clone();
        let child_issue_uri = child_issue_uri.clone();
        Box::pin(async move {
            let Some(child) =
                cairn_db::relations::resolve_issue_uri(conn, &child_issue_uri).await?
            else {
                return Ok(None);
            };
            coordinating_job_for_child(host.clone(), conn, &child.issue_id).await
        })
    })
    .await
    .map_err(|error| format!("Failed to resolve the coordinating job for a child issue: {error}"))
}

/// The canonical child-attention recipient for `child_issue_id`.
///
/// Layer 1 — the **spawning node** recorded in `issues.parent_job_id`, when it is
/// still a valid target ([`validated_spawning_job`]).
///
/// Layer 2 — no spawner recorded (a human-created child, a legacy row, an
/// adopted issue), or the recorded one is no longer valid: the node currently
/// driving the parent issue ([`coordinating_job_for_issue`]).
///
/// Both layers are asked only of an unresolved parent issue. A resolved one, or
/// one with neither layer live, passes the question to its own parent edge, and
/// so on up the ancestry.
///
/// A child linked to a thread instead resolves to that thread's canonical live
/// session, establishing one transactionally when the thread has none. A CLOSED
/// thread resolves to no coordinator at all: closure makes the thread dormant,
/// not the child issue, so the child's fact is still generated and still reaches
/// its explicit and issue-owned watchers — there is simply no derived recipient
/// on the thread axis until the thread is reopened.
///
/// Every child-attention path resolves through here — wake routing, the `/wakes`
/// projection, and `parent_wake::load_parent_job` — so the rule is stated once,
/// in [`gate_owner_for_child_conn`]; this only establishes the thread session
/// that owner names.
pub async fn coordinating_job_for_child(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    child_issue_id: &str,
) -> DbResult<Option<String>> {
    match gate_owner_for_child_conn(host.clone(), conn, child_issue_id).await? {
        GateOwner::Job(job_id) => Ok(Some(job_id)),
        // A child fact carries no model choice; a session established on this
        // path launches with the thread definition's default.
        GateOwner::Thread(thread_id) => {
            host.ensure_thread_session(conn, &thread_id).await.map(Some)
        }
        GateOwner::Operator => Ok(None),
    }
}

/// Who a child issue's gates (its question, approval and confirm gates) wait
/// on: the party [`coordinating_job_for_child`] routes them to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateOwner {
    /// An active parent thread, whatever session it currently runs in.
    Thread(String),
    /// The spawning node, or the node currently driving the nearest unresolved
    /// ancestor issue that has one.
    Job(String),
    /// No coordinating party: the ancestry ends without an unresolved issue
    /// that something drives or an active thread (no parent edge, a closed
    /// thread, a cycle). The operator answers.
    Operator,
}

/// The gate owner of `child_issue_id`, resolved without side effects: unlike
/// [`coordinating_job_for_child`] it never establishes a thread session, so an
/// evaluator or authorization check may ask it freely.
///
/// The gate owner is also who may confirm the child's gated artifact besides
/// the operator (see `docs/authorization.md`), so it reads the parent edges as
/// they stand, however they were made.
///
/// The walk climbs parent issues only. A thread ends it: thread parentage is
/// not issue ancestry, so a closed thread answers `Operator` rather than
/// passing the question on. An ancestry that loops back on itself answers
/// `Operator` too.
pub async fn gate_owner_for_child_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    child_issue_id: &str,
) -> DbResult<GateOwner> {
    let mut visited = HashSet::new();
    let mut current = child_issue_id.to_string();
    loop {
        if !visited.insert(current.clone()) {
            return Ok(GateOwner::Operator);
        }
        let Some((spawning_job_id, parent_issue_id, parent_thread_id)) =
            parent_edge(conn, &current).await?
        else {
            return Ok(GateOwner::Operator);
        };
        let Some(parent_issue_id) = parent_issue_id else {
            return thread_gate_owner(conn, parent_thread_id).await;
        };
        // Resolved first, so a resolved issue's spawner never wins.
        if !issue_is_resolved(conn, &parent_issue_id).await? {
            if let Some(spawning_job_id) = spawning_job_id {
                if let Some(job_id) =
                    validated_spawning_job(host.clone(), conn, &spawning_job_id, &parent_issue_id)
                        .await?
                {
                    return Ok(GateOwner::Job(job_id));
                }
            }
            if let Some(job_id) = coordinating_job_for_issue(conn, &parent_issue_id).await? {
                return Ok(GateOwner::Job(job_id));
            }
        }
        current = parent_issue_id;
    }
}

async fn thread_gate_owner(
    conn: &cairn_db::storage::TrackedConnection,
    parent_thread_id: Option<String>,
) -> DbResult<GateOwner> {
    match parent_thread_id {
        // A closed thread is "no derived coordinator", which routing drops
        // quietly, and not a routing failure, which it would log and treat as
        // breakage.
        Some(thread_id)
            if cairn_db::lineage::thread_status_conn(conn, &thread_id)
                .await?
                .is_some_and(|status| status.is_active()) =>
        {
            Ok(GateOwner::Thread(thread_id))
        }
        _ => Ok(GateOwner::Operator),
    }
}

/// The home a job's children hang from: the parent issue it runs on, or the
/// thread it is the session of. Each carries the home's canonical URI: an
/// issue's read lists every child it has ever had, and a thread's lists its
/// resolved ones under `?children=resolved`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildParent {
    Issue(String),
    Thread(String),
}

impl ChildParent {
    pub fn uri(&self) -> &str {
        match self {
            Self::Issue(uri) | Self::Thread(uri) => uri,
        }
    }
}

/// An unresolved child a job coordinates, with its issue status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoordinatedChild {
    pub uri: String,
    pub status: String,
}

/// The child attention a job holds, as the `/wakes` read projection shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoordinatedChildren {
    /// `None` when the job sits on neither an issue nor a thread.
    pub parent: Option<ChildParent>,
    /// Unresolved children whose facts reach this job, in issue-number order.
    pub open: Vec<CoordinatedChild>,
    /// Children of the same parent that are resolved (merged, closed, done).
    /// They are not listed: a resolved issue raises no question, permission,
    /// review or message fact, so naming one as a live watch would be false.
    pub resolved: u64,
}

impl CoordinatedChildren {
    pub fn open_uris(&self) -> Vec<String> {
        self.open.iter().map(|child| child.uri.clone()).collect()
    }
}

/// The unresolved child issues `job_id` currently coordinates, plus a count of
/// its parent's resolved children.
///
/// The exact inverse of the resolver's parent edge, for the `/wakes` read
/// projection: since the derived watch has no row, this is the only way a node
/// can see the child attention it is subscribed to. The candidates are the
/// unresolved children of the job's own issue or thread, plus the unresolved
/// issues beneath its resolved children, whose attention climbs past them
/// ([`reach_through_resolved_sql`]). It asks the resolver's question of each
/// candidate ([`gate_owner_for_child_conn`], compared as stable recipients),
/// so a node sees precisely the live children whose facts would reach it, and
/// asking never establishes a session. An open intermediate issue with no live
/// owner is not descended into: the resolver does pass over it, but that state
/// is transient and rare, and walking open issues would make every read pay for
/// it.
pub async fn coordinated_children_for_job(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    job_id: &str,
) -> Result<CoordinatedChildren, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let host = host.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            let (issue_id, thread_id) = job_parent_id(conn, &job_id).await?;
            let (parent_id, parent_column, parent) = if let Some(issue_id) = issue_id {
                let uri = cairn_db::relations::issue_uri_for_id(conn, &issue_id).await?;
                (issue_id, "parent_issue_id", ChildParent::Issue(uri))
            } else if let Some(thread_id) = thread_id {
                let uri = thread_uri(conn, &thread_id).await?;
                (thread_id, "parent_thread_id", ChildParent::Thread(uri))
            } else {
                return Ok(CoordinatedChildren::default());
            };
            let seed = format!("SELECT id, status FROM issues WHERE {parent_column} = ?1");
            let children: Vec<(String, CoordinatedChild)> =
                reach_through_resolved(conn, &seed, &parent_id)
                    .await?
                    .into_iter()
                    .filter(|issue| !issue.resolved)
                    .map(|issue| {
                        (
                            issue.id,
                            CoordinatedChild {
                                uri: cairn_uri::build_issue_uri(&issue.project_key, issue.number),
                                status: issue.status,
                            },
                        )
                    })
                    .collect();
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT COUNT(*) FROM issues
                         WHERE {parent_column} = ?1 AND status IN ({})",
                        cairn_db::resolved_issue_statuses_sql!()
                    ),
                    params![parent_id.as_str()],
                )
                .await?;
            let resolved = match rows.next().await? {
                Some(row) => row.i64(0)?.max(0) as u64,
                None => 0,
            };
            drop(rows);
            let me = super::recipients::stable_recipient_for_job_conn(conn, &job_id).await?;
            let mut open = Vec::new();
            for (child_issue_id, child) in children {
                let owner =
                    match gate_owner_for_child_conn(host.clone(), conn, &child_issue_id).await? {
                        GateOwner::Thread(thread_id) => {
                            Some(super::recipients::StableRecipient::Thread(thread_id))
                        }
                        GateOwner::Job(owner) => Some(
                            super::recipients::stable_recipient_for_job_conn(conn, &owner).await?,
                        ),
                        GateOwner::Operator => None,
                    };
                if owner.as_ref() == Some(&me) {
                    open.push(child);
                }
            }
            Ok(CoordinatedChildren {
                parent: Some(parent),
                open,
                resolved,
            })
        })
    })
    .await
    .map_err(|error| format!("Failed to list coordinated child issues: {error}"))
}

/// One issue [`reach_through_resolved`] reached.
struct ReachedIssue {
    id: String,
    status: String,
    resolved: bool,
    project_key: String,
    number: i32,
}

/// The issues `seed` selects (`id, status` rows, bound to `?1`) and every issue
/// beneath one of them through a chain of resolved issues: the population
/// whose child attention may have climbed past the resolved ones. The walk
/// descends only from resolved members, and `UNION` bounds a cyclic ancestry.
/// Each step is a seek on `idx_issues_parent_id`.
fn reach_through_resolved_sql(seed: &str) -> String {
    format!(
        "WITH RECURSIVE reach(id, status) AS (
             {seed}
             UNION
             SELECT c.id, c.status FROM issues c JOIN reach r ON c.parent_issue_id = r.id
              WHERE r.status IN ({resolved})
         )
         SELECT i.id, i.status, i.status IN ({resolved}), p.key, i.number
           FROM reach r
           JOIN issues i ON i.id = r.id
           JOIN projects p ON p.id = i.project_id
          ORDER BY i.number ASC",
        resolved = cairn_db::resolved_issue_statuses_sql!()
    )
}

async fn reach_through_resolved(
    conn: &cairn_db::storage::TrackedConnection,
    seed: &str,
    seed_param: &str,
) -> DbResult<Vec<ReachedIssue>> {
    let mut rows = conn
        .query(&reach_through_resolved_sql(seed), params![seed_param])
        .await?;
    let mut reached = Vec::new();
    while let Some(row) = rows.next().await? {
        reached.push(ReachedIssue {
            id: row.text(0)?,
            status: row.text(1)?,
            resolved: row.i64(2)? != 0,
            project_key: row.text(3)?,
            number: row.i64(4)? as i32,
        });
    }
    Ok(reached)
}

/// Whether `issue_id` is resolved (merged, closed, done). A missing row reads
/// as resolved: nothing on it can own anything, and the walk moves past it.
async fn issue_is_resolved(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ") FROM issues WHERE id = ?1 LIMIT 1"
            ),
            params![issue_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.i64(0)? != 0),
        None => Ok(true),
    }
}

/// Push keys whose obligation a child's coordinator holds until it is met: the
/// ones a resolved coordinator would strand.
const OWED_CHILD_PUSH_PREFIXES: [&str; 3] = ["review:", "question:", "permission:"];

/// What [`hand_off_child_attention`] did, and what it leaves to the caller.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ChildAttentionHandoff {
    /// The new owners a moved question or permission wakes.
    pub woken: Vec<String>,
    /// Children (by issue id) whose review a resolved issue's node held. The
    /// caller re-evaluates each child's review readiness, which emits the
    /// child's current review to its audience as it stands now.
    pub reviews_owed: Vec<String>,
}

/// Move the child attention `resolved_issue_id`'s nodes still owe to whoever
/// owns each child now.
///
/// Pushes are resolved to a recipient once, when they are raised, so a gate,
/// question or permission that reached a node before its issue resolved stays
/// addressed to that node, which can never run again. The resolver alone would
/// let the new owner confirm the gate; this tells it to.
///
/// The children are the unresolved issues beneath the resolved one through
/// resolved issues, and the pushes considered are those held by any job on one
/// of those resolved issues: an intermediate that resolved earlier may have
/// stranded attention that had nowhere better to go until now.
///
/// A review is not moved: a `review:` key carries successive generations, one
/// per reviewed head, and a stored row cannot say whether it is still the
/// current one. The child is returned in [`ChildAttentionHandoff::reviews_owed`]
/// instead, so the review path computes the current head and emits it, with
/// its own fingerprint dedupe, to the audience the resolver now names.
///
/// A `question:` or `permission:` key names a single ask, so it has no
/// generations. A live one moves, delivered or not (an ask a node saw before
/// it resolved but never answered is still owed), unless the owner already
/// holds a row for the key, in which case it already holds the ask. It moves at
/// the level a fresh emission would reach the owner at: the owner's mute
/// lowers it, and an unsubscribe leaves the push where it is. An undelivered
/// original is deleted once the owner holds the ask, and a receipt the
/// original settled is recorded again for the new owner. Running this again
/// moves nothing, because the owner then holds the key.
///
/// A child whose ancestry ends at the operator keeps its pushes where they
/// are.
pub async fn hand_off_child_attention(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    resolved_issue_id: &str,
) -> Result<ChildAttentionHandoff, String> {
    let root = resolved_issue_id.to_string();
    let (owed, reviews_owed) = db
        .read(move |conn| {
            let root = root.clone();
            Box::pin(async move { owed_child_pushes(conn, &root).await })
        })
        .await
        .map_err(|error| {
            format!("Failed to read child attention owed by {resolved_issue_id}: {error}")
        })?;
    let mut handoff = ChildAttentionHandoff {
        woken: Vec::new(),
        reviews_owed,
    };
    if owed.is_empty() {
        return Ok(handoff);
    }
    let pushes: Vec<crate::push::Push> = owed.iter().map(|owed| owed.push.clone()).collect();
    let verdicts = crate::push::resolve_verdicts(db, &pushes)
        .await
        .map_err(|error| format!("Failed to resolve owed child attention: {error}"))?;
    let live: Vec<OwedPush> = owed
        .into_iter()
        .zip(verdicts)
        .filter(|(_, verdict)| verdict.is_live())
        .map(|(owed, _)| owed)
        .collect();
    if live.is_empty() {
        return Ok(handoff);
    }
    handoff.woken = db
        .write(move |conn| {
            let host = host.clone();
            let live = live.clone();
            Box::pin(async move { move_owed_pushes(host, conn, &live).await })
        })
        .await
        .map_err(|error| {
            format!("Failed to hand off child attention owed by {resolved_issue_id}: {error}")
        })?;
    Ok(handoff)
}

/// A push held on a resolved issue's job about a child that outlived it.
#[derive(Clone, Debug)]
struct OwedPush {
    child_issue_id: String,
    child_issue_uri: String,
    push: crate::push::Push,
    fingerprint: Option<String>,
}

async fn owed_child_pushes(
    conn: &cairn_db::storage::TrackedConnection,
    root: &str,
) -> DbResult<(Vec<OwedPush>, Vec<String>)> {
    let reached =
        reach_through_resolved(conn, "SELECT id, status FROM issues WHERE id = ?1", root).await?;
    let mut resolved = Vec::new();
    let mut children: HashMap<(String, i32), String> = HashMap::new();
    for issue in reached {
        if issue.resolved {
            resolved.push(cairn_db::turso::Value::Text(issue.id));
        } else {
            children.insert(
                (
                    cairn_uri::canonical_project(&issue.project_key),
                    issue.number,
                ),
                issue.id,
            );
        }
    }
    if resolved.is_empty() || children.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let prefixes = OWED_CHILD_PUSH_PREFIXES
        .iter()
        .map(|prefix| format!("ap.\"key\" LIKE '{prefix}%'"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let sql = format!(
        "SELECT ap.id, ap.recipient, ap.content_ref, ap.wake, ap.boundary, ap.\"key\",
                ap.created_at, ap.delivered_event_id, ap.generation, ap.fingerprint
           FROM jobs j JOIN attention_pushes ap ON ap.recipient = j.id
          WHERE j.issue_id IN ({}) AND ap.retired_at IS NULL AND ({prefixes})
          ORDER BY ap.created_at ASC, ap.rowid ASC",
        vec!["?"; resolved.len()].join(", ")
    );
    let mut rows = conn.query(&sql, resolved).await?;
    let mut newest: HashMap<String, usize> = HashMap::new();
    let mut owed: Vec<Option<OwedPush>> = Vec::new();
    let mut reviews_owed: Vec<String> = Vec::new();
    while let Some(row) = rows.next().await? {
        let push = crate::push::push_from_row_offset(&row, 0)?;
        let Some(subject) = crate::push::push_subject_issue(&push.key, &push.content_ref) else {
            continue;
        };
        let Some(child_issue_id) = children.get(&subject).cloned() else {
            continue;
        };
        if crate::push::push_prefix(&push.key) == "review" {
            if !reviews_owed.contains(&child_issue_id) {
                reviews_owed.push(child_issue_id);
            }
            continue;
        }
        let child_issue_uri = cairn_uri::build_issue_uri(&subject.0, subject.1);
        if let Some(older) = newest.insert(push.key.clone(), owed.len()) {
            owed[older] = None;
        }
        owed.push(Some(OwedPush {
            child_issue_id,
            child_issue_uri,
            fingerprint: row.opt_text(9)?,
            push,
        }));
    }
    Ok((owed.into_iter().flatten().collect(), reviews_owed))
}

async fn move_owed_pushes(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    owed: &[OwedPush],
) -> DbResult<Vec<String>> {
    let mut owners: HashMap<String, Option<String>> = HashMap::new();
    let mut woken: Vec<String> = Vec::new();
    for OwedPush {
        child_issue_id,
        child_issue_uri,
        push,
        fingerprint,
    } in owed
    {
        let owner = match owners.get(child_issue_id) {
            Some(owner) => owner.clone(),
            None => {
                let owner = coordinating_job_for_child(host.clone(), conn, child_issue_id).await?;
                owners.insert(child_issue_id.clone(), owner.clone());
                owner
            }
        };
        let Some(owner) = owner.filter(|owner| *owner != push.recipient) else {
            continue;
        };
        // The owner hears the fact the way the next emission of it would
        // reach it: its own mute lowers the level, and an unsubscribe leaves
        // the push where it is.
        let Some(candidate) =
            owner_audience_conn(host.clone(), conn, &owner, child_issue_uri, push).await?
        else {
            continue;
        };
        // The key names one ask, so any row the owner holds for it, however
        // it got there, means the owner already holds the ask.
        let moved = if destination_holds_key(conn, &owner, &push.key).await? {
            None
        } else {
            crate::push::push_fingerprinted_conn(
                conn,
                &owner,
                &push.content_ref,
                candidate.level,
                push.boundary,
                &push.key,
                fingerprint.as_deref(),
                false,
            )
            .await?
        };
        if push.delivered_event_id.is_none() {
            conn.execute(
                "DELETE FROM attention_pushes
                  WHERE id = ?1 AND generation = ?2
                    AND delivered_event_id IS NULL AND retired_at IS NULL",
                params![push.id.as_str(), push.generation],
            )
            .await?;
        }
        let Some((moved_id, _)) = moved else {
            continue;
        };
        for receipt in
            super::store::receipts_for_job_push_conn(conn, &push.recipient, &push.id).await?
        {
            let written = super::store::upsert_receipt_conn(
                conn,
                &super::store::NewReceipt {
                    fact_key: &receipt.fact_key,
                    candidate: &candidate,
                    project_id: receipt.project_id.as_deref(),
                    fact_row_id: receipt.fact_row_id,
                    fact_json: receipt.fact_json.as_deref(),
                },
            )
            .await?;
            if written.is_owed() {
                super::store::settle_receipts_conn(
                    conn,
                    std::slice::from_ref(&written.receipt().id),
                    &owner,
                    None,
                    Some(&moved_id),
                )
                .await?;
            }
        }
        if candidate.level.wakes_idle() && !woken.contains(&owner) {
            woken.push(owner);
        }
    }
    Ok(woken)
}

/// The owner's place in the audience a fresh emission of `push`'s fact about
/// `child_issue_uri` would reach, resolved by the same policy as normal
/// delivery; `None` when that audience leaves the owner out.
async fn owner_audience_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    owner: &str,
    child_issue_uri: &str,
    push: &crate::push::Push,
) -> DbResult<Option<super::recipients::Candidate>> {
    // The emission's own defaults, never the stored row's level: that level
    // is what the old owner's subscriptions made of the fact.
    let fact_kind = crate::push::push_prefix(&push.key);
    let mut audience = super::recipients::FactAudience::new(
        fact_kind,
        crate::push::Wake::Wake,
        crate::push::Wake::Wake,
    );
    audience.source = Some(super::recipients::SourceRef::issue(child_issue_uri));
    let owner = super::recipients::stable_recipient_for_job_conn(conn, owner).await?;
    Ok(
        super::recipients::resolve_recipients_conn(host, conn, &audience)
            .await?
            .into_candidates()
            .into_iter()
            .find(|candidate| candidate.recipient == owner),
    )
}

/// Whether `owner` holds any row for `key`, delivered, retired or not.
async fn destination_holds_key(
    conn: &cairn_db::storage::TrackedConnection,
    owner: &str,
    key: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM attention_pushes WHERE recipient = ?1 AND \"key\" = ?2 LIMIT 1",
            params![owner, key],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

async fn thread_uri(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT p.key, t.name, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
             FROM threads t
             JOIN projects p ON p.id = t.project_id
             WHERE t.id = ?1
             LIMIT 1",
            params![thread_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(cairn_uri::build_thread_uri(
            &row.text(0)?,
            &cairn_db::lineage::thread_home(row.text(1)?, row.opt_text(2)?),
        )),
        None => Ok(format!("thread:{thread_id}")),
    }
}

/// A child issue's parent edge: `(spawning job, parent issue, parent thread)`.
/// `None` when the issue row itself is gone.
async fn parent_edge(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<(Option<String>, Option<String>, Option<String>)>> {
    let mut rows = conn
        .query(
            "SELECT parent_job_id, parent_issue_id, parent_thread_id FROM issues WHERE id = ?1 LIMIT 1",
            params![issue_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?))),
        None => Ok(None),
    }
}

/// `spawning_job_id` if it is still a valid recipient for a child now parented
/// under `parent_issue_id`; otherwise `None`, so resolution falls through to the
/// live derivation.
///
/// Four conditions, each answering a way a recorded spawner goes stale:
/// - it still exists, is not `failed`/`cancelled`, and has a session to resume —
///   a dead node cannot receive attention;
/// - it sits on the child's *current* parent issue — a job that filed the child
///   somewhere else, or under a parent since re-pointed, is not its owner;
/// - its execution still owns the parent issue's attempt — a superseded
///   coordinator is retired, and the parent's children move to whoever drives it
///   now.
///
/// That last condition used to be an inline "does a higher-seq sibling exist"
/// subquery, written once here for this one purpose. It is now
/// supplied by [`crate::runtime::RecipientHost::job_is_fenced`], which must use
/// the application's canonical fence so recipient lookup and turn admission
/// agree about supersession (CAIRN-4665).
async fn validated_spawning_job(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    spawning_job_id: &str,
    parent_issue_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT j.id
             FROM jobs j
             WHERE j.id = ?1
               AND j.issue_id = ?2
               AND j.status NOT IN ('failed', 'cancelled')
               AND j.current_session_id IS NOT NULL
             LIMIT 1",
            params![spawning_job_id, parent_issue_id],
        )
        .await?;
    let Some(job_id) = crate::storage::next_text(&mut rows, 0).await? else {
        return Ok(None);
    };
    if host.job_is_fenced(conn, &job_id).await? {
        return Ok(None);
    }
    Ok(Some(job_id))
}

async fn job_parent_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<(Option<String>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT issue_id, thread_id FROM jobs WHERE id = ?1 LIMIT 1",
            params![job_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?)),
        None => Ok((None, None)),
    }
}

/// The node currently driving `issue_id`: the newest live **recipe-root** job on
/// it. Recipe-root (`jobs.parent_job_id IS NULL`) excludes a coordinator's own
/// delegated sub-task jobs, which share its `issue_id` and would otherwise win on
/// recency.
///
/// "Newest" is start order first, creation order second. Every node of one
/// execution is minted in a single pass with one shared `created_at`
/// (`execution::advancement::job_creation`), so `created_at` alone cannot tell an
/// upstream planner from the downstream coordinator it feeds. `started_at` can:
/// it is stamped on Pending→Running, a downstream node starts strictly after its
/// upstream completes, and a NULL (never started) sorts last in SQLite's DESC —
/// so a pending coordinator never outranks the running planner, and a started one
/// always outranks the finished planner. `created_at DESC` then preserves
/// succession across executions, and `rowid DESC` makes a same-second tie
/// deterministic rather than insertion-ordered.
async fn coordinating_job_for_issue(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT id
             FROM jobs
             WHERE issue_id = ?1
               AND parent_job_id IS NULL
               AND status NOT IN ('failed', 'cancelled')
               AND current_session_id IS NOT NULL
             ORDER BY started_at DESC, created_at DESC, rowid DESC
             LIMIT 1",
            params![issue_id],
        )
        .await?;
    crate::storage::next_text(&mut rows, 0).await
}
