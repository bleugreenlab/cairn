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
//! (plan>coordinator, planbuild) a pure newest-first derivation resolved the tie
//! to whichever recipe-root sorted first — the upstream planner, not the
//! coordinator that actually spawned the children.
//!
//! The scope of the watch is fixed (the child issue, plus
//! [`DEFAULT_CHILD_FACT_KINDS`]); only the recipient varies, so the recipient is
//! the only thing resolved live. A node that wants to opt out writes an explicit
//! row (`mute` or `unsubscribe`), and an explicit row always wins over the
//! derived watch — see the parent edge in [`super::recipients`].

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
    /// The spawning node, or the node currently driving the parent issue.
    Job(String),
    /// No coordinating party: no parent edge, a closed thread, or a parent
    /// issue nothing is driving. The operator answers.
    Operator,
}

/// The gate owner of `child_issue_id`, resolved without side effects: unlike
/// [`coordinating_job_for_child`] it never establishes a thread session, so an
/// evaluator or authorization check may ask it freely.
///
/// The gate owner is also who may confirm the child's gated artifact besides
/// the operator (see `docs/authorization.md`), so it reads the parent edges as
/// they stand, however they were made.
pub async fn gate_owner_for_child_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    child_issue_id: &str,
) -> DbResult<GateOwner> {
    let Some((spawning_job_id, parent_issue_id, parent_thread_id)) =
        parent_edge(conn, child_issue_id).await?
    else {
        return Ok(GateOwner::Operator);
    };
    if let Some(parent_issue_id) = parent_issue_id {
        if let Some(spawning_job_id) = spawning_job_id {
            if let Some(job_id) =
                validated_spawning_job(host.clone(), conn, &spawning_job_id, &parent_issue_id)
                    .await?
            {
                return Ok(GateOwner::Job(job_id));
            }
        }
        return Ok(coordinating_job_for_issue(conn, &parent_issue_id)
            .await?
            .map_or(GateOwner::Operator, GateOwner::Job));
    }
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
/// can see the child attention it is subscribed to. It asks the same question
/// of each unresolved child of the job's own issue or thread
/// ([`gate_owner_for_child_conn`], compared as stable recipients), so a node
/// sees precisely the live children whose facts would reach it, and asking
/// never establishes a session. Resolved children are filtered in the query,
/// so a thread with hundreds of merged children pays for a count, not a walk.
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
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT i.id, p.key, i.number, i.status
                         FROM issues i
                         JOIN projects p ON p.id = i.project_id
                         WHERE i.{parent_column} = ?1
                           AND i.status NOT IN ({})
                         ORDER BY i.number ASC",
                        cairn_db::resolved_issue_statuses_sql!()
                    ),
                    params![parent_id.as_str()],
                )
                .await?;
            let mut children = Vec::new();
            while let Some(row) = rows.next().await? {
                children.push((
                    row.text(0)?,
                    CoordinatedChild {
                        uri: cairn_uri::build_issue_uri(&row.text(1)?, row.i64(2)? as i32),
                        status: row.text(3)?,
                    },
                ));
            }
            drop(rows);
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
