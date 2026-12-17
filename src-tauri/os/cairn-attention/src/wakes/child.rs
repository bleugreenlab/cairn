use std::collections::{HashMap, HashSet};

use cairn_db::turso::params;

use crate::storage::{DbResult, LocalDb, RowExt};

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

pub async fn coordinating_job_for_child(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    child_issue_id: &str,
) -> DbResult<Option<String>> {
    match gate_owner_for_child_conn(host.clone(), conn, child_issue_id).await? {
        GateOwner::Job(job_id) => Ok(Some(job_id)),
        GateOwner::Thread(thread_id) => {
            host.ensure_thread_session(conn, &thread_id).await.map(Some)
        }
        GateOwner::Operator => Ok(None),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateOwner {
    Thread(String),
    Job(String),
    Operator,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoordinatedChild {
    pub uri: String,
    pub status: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoordinatedChildren {
    pub parent: Option<ChildParent>,
    pub open: Vec<CoordinatedChild>,
    pub resolved: u64,
}

impl CoordinatedChildren {
    pub fn open_uris(&self) -> Vec<String> {
        self.open.iter().map(|child| child.uri.clone()).collect()
    }
}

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

struct ReachedIssue {
    id: String,
    status: String,
    resolved: bool,
    project_key: String,
    number: i32,
}

// WHY: `UNION`, not `UNION ALL`, is what bounds a cyclic ancestry.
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

const OWED_CHILD_PUSH_PREFIXES: [&str; 3] = ["review:", "question:", "permission:"];

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ChildAttentionHandoff {
    pub woken: Vec<String>,
    pub reviews_owed: Vec<String>,
}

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
        let Some(candidate) =
            owner_audience_conn(host.clone(), conn, &owner, child_issue_uri, push).await?
        else {
            continue;
        };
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

async fn owner_audience_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    owner: &str,
    child_issue_uri: &str,
    push: &crate::push::Push,
) -> DbResult<Option<super::recipients::Candidate>> {
    // WHY: the emission's defaults, not the stored level, which records what
    // the old owner's subscriptions made of the fact.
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
    // WHY: `job_is_fenced` must be the canonical fence turn admission uses, so
    // recipient lookup and admission agree on supersession.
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

// WHY: one execution's nodes share created_at, so started_at orders them, and
// SQLite sorts a NULL started_at (never started) last under DESC.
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
