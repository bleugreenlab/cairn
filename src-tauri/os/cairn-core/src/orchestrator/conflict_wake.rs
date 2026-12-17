//! A branch's unresolved conflict is one delivery episode, independent of
//! observation coordinates and of the owner's resolution session.
use super::Orchestrator;
use crate::messages::delivery::{delivery_refusal, system_direct_once_push_key};
use crate::messages::queued::DeliveryUrgency;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;
use cairn_db::turso::params;

#[derive(Clone, Copy)]
pub(crate) struct Observation<'a> {
    pub project_id: &'a str,
    pub branch: &'a str,
    pub source_head: &'a str,
    pub base_head: &'a str,
    pub paths: &'a [String],
    pub detail: Option<&'a str>,
}

#[cfg(test)]
pub(crate) async fn observe(
    orch: &Orchestrator,
    db: &LocalDb,
    observation: Observation<'_>,
) -> Result<(), String> {
    let ticket = begin(db, observation.project_id, observation.branch).await?;
    observe_ordered(orch, db, observation, ticket).await
}

pub(crate) async fn observe_ordered(
    orch: &Orchestrator,
    db: &LocalDb,
    observation: Observation<'_>,
    ticket: i64,
) -> Result<(), String> {
    let Observation {
        project_id, branch, ..
    } = observation;
    let before = status(db, project_id, branch).await?;
    let result = observe_inner(orch, db, observation, ticket).await;
    if let Ok(after) = status(db, project_id, branch).await {
        if after != before {
            changed(orch, project_id, branch);
        }
    }
    result
}

async fn observe_inner(
    orch: &Orchestrator,
    db: &LocalDb,
    observation: Observation<'_>,
    ticket: i64,
) -> Result<(), String> {
    let Observation {
        project_id,
        branch,
        source_head,
        base_head,
        paths,
        detail,
    } = observation;
    let accepted = db
        .write({
            let project = project_id.to_string();
            let branch = branch.to_string();
            let source = source_head.to_string();
            let base = base_head.to_string();
            let paths = serde_json::to_string(paths).map_err(|e| e.to_string())?;
            let detail = detail.map(str::to_string);
            move |conn| {
                let (project, branch, source, base, paths, detail) = (
                    project.clone(),
                    branch.clone(),
                    source.clone(),
                    base.clone(),
                    paths.clone(),
                    detail.clone(),
                );
                Box::pin(async move {
                    if !claim(conn, &project, &branch, ticket).await? {
                        return Ok(false);
                    }
                    conn.execute(
                        "INSERT OR IGNORE INTO branch_conflict_episodes
                     (id,project_id,branch,source_head,base_head,paths_json,detail,created_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                        params![
                            uuid::Uuid::new_v4().to_string(),
                            project,
                            branch,
                            source,
                            base,
                            paths,
                            detail,
                            chrono::Utc::now().timestamp()
                        ],
                    )
                    .await?;
                    Ok(true)
                })
            }
        })
        .await
        .map_err(|e| e.to_string())?;
    if !accepted {
        return Ok(());
    }
    let episode = db
        .query_opt(
            "SELECT id, delivery, owner_job_id, message_key FROM branch_conflict_episodes
         WHERE project_id=?1 AND branch=?2 AND closed_at IS NULL",
            params![project_id, branch],
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    let Some((id, state, owner, key)) = episode else {
        return Ok(());
    };
    if state == "delivered" {
        return Ok(());
    }
    let owner = match owner {
        Some(owner) => owner,
        None => {
            // The PR producer is authoritative even after it has finished.
            let producer = db
                .query_opt(
                    "SELECT job_id FROM merge_requests WHERE project_id=?1 AND source_branch=?2
                 AND job_id IS NOT NULL ORDER BY opened_at DESC LIMIT 1",
                    params![project_id, branch],
                    |row| row.text(0),
                )
                .await
                .map_err(|e| e.to_string())?;
            match producer {
                Some(owner) => owner,
                None => {
                    let jobs =
                        super::base_advance::load_on_branch_jobs(db, project_id, branch).await?;
                    let owners = super::base_advance::branch_owners(&jobs);
                    let Some(owner) = owners.first() else {
                        return mark(
                            db,
                            &id,
                            "undeliverable",
                            Some("No producing branch owner could be found"),
                        )
                        .await;
                    };
                    owner.id.clone()
                }
            }
        }
    };
    let key = key.unwrap_or_else(|| format!("conflict-episode:{id}"));
    db.execute(
        "UPDATE branch_conflict_episodes SET owner_job_id=?2, message_key=?3 WHERE id=?1",
        params![id.as_str(), owner.as_str(), key.as_str()],
    )
    .await
    .map_err(|e| e.to_string())?;
    match delivery_refusal(db, &owner).await {
        Ok(Some(refusal)) => return mark(db, &id, "undeliverable", Some(refusal.describe())).await,
        Err(error) => return mark(db, &id, "pending", Some(&error)).await,
        Ok(None) => {}
    }
    let push_key = system_direct_once_push_key(&key);
    let consumed = db
        .query_opt(
            "SELECT delivered_event_id FROM attention_pushes WHERE key=?1 AND recipient=?2
         AND delivered_event_id IS NOT NULL LIMIT 1",
            params![push_key.as_str(), owner.as_str()],
            |row| row.text(0),
        )
        .await
        .map_err(|e| e.to_string())?;
    if consumed.is_some() {
        return mark(db, &id, "delivered", None).await;
    }
    let files = if paths.is_empty() {
        "Conflicting paths could not be computed.".to_string()
    } else {
        format!("Conflicting paths: {}.", paths.join(", "))
    };
    let note = format!(
        "Your branch `{branch}` conflicts with its base (source {source_head}, base {base_head}). {files} {} Resolve it on this branch: read cairn:~/rebase for the current base, then commit or replay as usual.",
        detail.unwrap_or("Confirmed by an exact-head conflict observation.")
    );
    match enqueue_episode(db, &id, &owner, &note, &key).await {
        Ok(None) => Ok(()),
        Ok(Some(inserted)) => {
            if inserted {
                let _ = orch.services.emitter.emit(
                    "db-change",
                    serde_json::json!({"table":"messages","action":"insert"}),
                );
            }
            match crate::messages::delivery::nudge_job_for_urgency(
                orch,
                &owner,
                DeliveryUrgency::Steer,
            ) {
                Ok(crate::messages::delivery::NudgeOutcome::Refused(refusal)) => {
                    mark(db, &id, "undeliverable", Some(refusal.describe())).await?
                }
                Ok(crate::messages::delivery::NudgeOutcome::Declined(reason)) => {
                    mark(db, &id, "queued", Some(&reason)).await?
                }
                Err(error) => mark(db, &id, "queued", Some(&error)).await?,
                _ => {}
            }
            Ok(())
        }
        Err(error) => mark(db, &id, "pending", Some(&error)).await,
    }
}

async fn mark(db: &LocalDb, id: &str, delivery: &str, reason: Option<&str>) -> Result<(), String> {
    db.execute(
        "UPDATE branch_conflict_episodes SET delivery=?2, reason=?3 WHERE id=?1\n         AND (delivery<>\x27delivered\x27 OR ?2=\x27delivered\x27)",
        params![id, delivery, reason],
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn resolved(db: &LocalDb, project_id: &str, branch: &str) -> Result<(), String> {
    let ticket = begin(db, project_id, branch).await?;
    db.write({
        let (project, branch) = (project_id.to_string(), branch.to_string());
        move |conn| {
            let (project, branch) = (project.clone(), branch.clone());
            Box::pin(async move {
                if claim(conn, &project, &branch, ticket).await? {
                    close_episode_conn(conn, &project, &branch, None).await?;
                }
                Ok(())
            })
        }
    })
    .await
    .map_err(|e| e.to_string())
}

/// Only callers holding an exact-head clean proof may call this. A cached
/// clean result for the episode's original conflicting pair cannot close it.
#[cfg(test)]
pub(crate) async fn clean(
    _orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    source_head: &str,
    base_head: &str,
) -> Result<(), String> {
    let ticket = begin(db, project_id, branch).await?;
    clean_ordered(
        _orch,
        db,
        project_id,
        branch,
        source_head,
        base_head,
        ticket,
    )
    .await
}

pub(crate) async fn clean_ordered(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    source_head: &str,
    base_head: &str,
    ticket: i64,
) -> Result<(), String> {
    let before = status(db, project_id, branch).await?;
    let result = clean_inner(db, project_id, branch, source_head, base_head, ticket).await;
    if let Ok(after) = status(db, project_id, branch).await {
        if after != before {
            changed(orch, project_id, branch);
        }
    }
    result
}

async fn clean_inner(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    source_head: &str,
    base_head: &str,
    ticket: i64,
) -> Result<(), String> {
    db.write({
        let (project, branch, source, base) = (
            project_id.to_string(),
            branch.to_string(),
            source_head.to_string(),
            base_head.to_string(),
        );
        move |conn| {
            let (project, branch, source, base) = (
                project.clone(),
                branch.clone(),
                source.clone(),
                base.clone(),
            );
            Box::pin(async move {
                if claim(conn, &project, &branch, ticket).await? {
                    close_episode_conn(conn, &project, &branch, Some((&source, &base))).await?;
                }
                Ok(())
            })
        }
    })
    .await
    .map_err(|e| e.to_string())
}

/// Allocate before capturing coordinates, even when their probe is cached.
pub async fn begin(db: &LocalDb, project_id: &str, branch: &str) -> Result<i64, String> {
    db.write({
        let (project, branch) = (project_id.to_string(), branch.to_string());
        move |conn| {
            let (project, branch) = (project.clone(), branch.clone());
            Box::pin(async move {
                let mut rows = conn.query(
                    "INSERT INTO branch_conflict_clock(project_id,branch,sequence) VALUES (?1,?2,1)
                     ON CONFLICT(project_id,branch) DO UPDATE SET sequence=sequence+1 RETURNING sequence",
                    params![project, branch],
                ).await?;
                rows.next().await?.ok_or_else(|| cairn_core_base::storage::DbError::Row("missing observation ticket".into()))?.i64(0)
            })
        }
    }).await.map_err(|e| e.to_string())
}

async fn claim(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    branch: &str,
    ticket: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    Ok(conn.execute(
        "UPDATE branch_conflict_clock SET applied=?3 WHERE project_id=?1 AND branch=?2 AND applied<=?3",
        params![project_id, branch, ticket],
    ).await? > 0)
}

/// How far an open episode's notice to the branch's owner has got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NoticeDelivery {
    /// The owner's session carried the notice.
    Delivered,
    /// The notice is queued for the owner and its session was nudged to wake.
    Queued,
    /// The owner cannot be resumed (cancelled, superseded, a workflow runtime).
    Undeliverable,
    /// Not yet enqueued; a later observation retries it.
    Pending,
}

/// The open episode's owner notice, with the reason its delivery recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnerNotice {
    pub(crate) delivery: NoticeDelivery,
    pub(crate) reason: Option<String>,
}

/// The owner notice of `branch`'s open episode, or `None` when it has none.
pub(crate) async fn owner_notice(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<OwnerNotice>, String> {
    db.query_opt(
        "SELECT delivery, reason FROM branch_conflict_episodes
         WHERE project_id=?1 AND branch=?2 AND closed_at IS NULL",
        params![project_id, branch],
        |row| {
            let delivery = match row.text(0)?.as_str() {
                "delivered" => NoticeDelivery::Delivered,
                "queued" => NoticeDelivery::Queued,
                "undeliverable" => NoticeDelivery::Undeliverable,
                _ => NoticeDelivery::Pending,
            };
            Ok(OwnerNotice {
                delivery,
                reason: row.opt_text(1)?,
            })
        },
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn status(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    Ok(owner_notice(db, project_id, branch).await?.map(|notice| {
        let said = match notice.delivery {
            NoticeDelivery::Delivered => "Its owning agent received the conflict notice.",
            NoticeDelivery::Queued => "A conflict notice is queued for its owning agent.",
            NoticeDelivery::Undeliverable => "Its owning agent cannot be resumed.",
            NoticeDelivery::Pending => {
                "Its owning agent has not yet been notified; delivery will be retried."
            }
        };
        match notice.reason {
            Some(reason) => format!("This branch has conflicts. {said} Reason: {reason}"),
            None => format!("This branch has conflicts. {said}"),
        }
    }))
}

fn changed(orch: &Orchestrator, project_id: &str, branch: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({
            "table": "branch_conflict_episodes", "action": "update",
            "projectId": project_id, "branch": branch,
        }),
    );
}

/// Called only after the carrying event and its receipt have committed.
pub(crate) async fn consumed(
    orch: &Orchestrator,
    db: &LocalDb,
    push_ids: &[String],
    event_id: &str,
) {
    for id in push_ids {
        let episode = db
            .query_opt(
                "SELECT e.project_id,e.branch FROM attention_pushes p
             JOIN branch_conflict_episodes e ON p.key=?3 || e.message_key
             WHERE p.id=?1 AND p.delivered_event_id=?2",
                params![id.as_str(), event_id, system_direct_once_push_key("")],
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await;
        if let Ok(Some((project, branch))) = episode {
            changed(orch, &project, &branch);
        }
    }
}

/// The open-episode check and canonical direct insertion share one transaction:
/// a close either retires this notice or wins before it can exist.
pub(super) async fn enqueue_episode(
    db: &LocalDb,
    episode_id: &str,
    owner: &str,
    note: &str,
    key: &str,
) -> Result<Option<bool>, String> {
    let run = crate::messages::delivery::latest_run_for_job_async(db, owner).await?;
    db.write({
        let (id, owner, note, key) = (episode_id.to_string(), owner.to_string(), note.to_string(), key.to_string());
        move |conn| {
            let (id, owner, note, key, run) = (id.clone(), owner.clone(), note.clone(), key.clone(), run.clone());
            Box::pin(async move {
                let mut rows = conn.query(
                    "SELECT id FROM branch_conflict_episodes WHERE id=?1 AND owner_job_id=?2
                     AND message_key=?3 AND closed_at IS NULL",
                    params![id.as_str(), owner.as_str(), key.as_str()],
                ).await?;
                if rows.next().await?.is_none() { return Ok(None) }
                drop(rows);
                let (_, _, inserted) = crate::messages::delivery::insert_system_direct_push_once_conn(
                    conn, &owner, run.as_deref(), &note, DeliveryUrgency::Steer, &key,
                ).await?;
                conn.execute(
                    "UPDATE branch_conflict_episodes SET delivery=CASE WHEN EXISTS
                     (SELECT 1 FROM attention_pushes WHERE key=?2 AND delivered_event_id IS NOT NULL)
                     THEN 'delivered' ELSE 'queued' END, reason=NULL WHERE id=?1",
                    params![id.as_str(), system_direct_once_push_key(&key)],
                ).await?;
                Ok(Some(inserted))
            })
        }
    }).await.map_err(|e| e.to_string())
}

async fn close_episode_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project: &str,
    branch: &str,
    clean_pair: Option<(&str, &str)>,
) -> cairn_core_base::storage::DbResult<()> {
    let (source, base) = clean_pair
        .map(|(source, base)| (Some(source), Some(base)))
        .unwrap_or_default();
    let mut rows = conn
        .query(
            "SELECT id,message_key FROM branch_conflict_episodes
         WHERE project_id=?1 AND branch=?2 AND closed_at IS NULL
         AND (?3 IS NULL OR source_head<>?3 OR base_head<>?4)",
            params![project, branch, source, base],
        )
        .await?;
    let episode = match rows.next().await? {
        Some(row) => Some((row.text(0)?, row.opt_text(1)?)),
        None => None,
    };
    drop(rows);
    let Some((id, key)) = episode else {
        return Ok(());
    };
    let now = chrono::Utc::now().timestamp();
    conn.execute(
        "UPDATE branch_conflict_episodes SET closed_at=?2 WHERE id=?1",
        params![id, now],
    )
    .await?;
    if let Some(key) = key {
        conn.execute(
            "UPDATE attention_pushes SET retired_at=?2,retirement_reason=?3
             WHERE key=?1 AND delivered_event_id IS NULL AND retired_at IS NULL",
            params![
                system_direct_once_push_key(&key),
                now,
                super::attention_push::RetirementReason::ReviewResolved.as_str()
            ],
        )
        .await?;
    }
    Ok(())
}
