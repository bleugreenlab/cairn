use super::Orchestrator;
use crate::messages::delivery::{delivery_refusal, system_direct_once_push_key};
use crate::messages::queued::DeliveryUrgency;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;
use cairn_db::turso::params;

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct Observation<'a> {
    pub project_id: &'a str,
    pub branch: &'a str,
    pub source_head: &'a str,
    pub base_head: &'a str,
    pub paths: &'a [String],
    pub detail: Option<&'a str>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn observe(
    orch: &Orchestrator,
    db: &LocalDb,
    observation: Observation<'_>,
) -> Result<(), String> {
    let ticket = begin(db, observation.project_id, observation.branch).await?;
    observe_ordered(orch, db, observation, ticket).await
}

#[doc(hidden)]
pub async fn observe_ordered(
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
    // WHY: once the push exists, turn-end flushes and `sweep_undelivered` own its delivery; every
    // read of a conflicted pull request lands here and must not retry it.
    if state != "pending" {
        return Ok(());
    }
    let owner = match owner {
        Some(owner) => owner,
        None => {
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
    announce(orch, db, &id, &owner, &key, observation).await
}

async fn announce(
    orch: &Orchestrator,
    db: &LocalDb,
    id: &str,
    owner: &str,
    key: &str,
    observation: Observation<'_>,
) -> Result<(), String> {
    let Observation {
        branch,
        source_head,
        base_head,
        paths,
        detail,
        ..
    } = observation;
    match delivery_refusal(db, owner).await {
        Ok(Some(refusal)) => return mark(db, id, "undeliverable", Some(refusal.describe())).await,
        Err(error) => return mark(db, id, "pending", Some(&error)).await,
        Ok(None) => {}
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
    match enqueue_episode(db, id, owner, &note, key).await {
        Ok(Some(enqueued)) => {
            if enqueued.inserted {
                let _ = orch.services.emitter.emit(
                    "db-change",
                    serde_json::json!({"table":"messages","action":"insert"}),
                );
            }
            if enqueued.newly_queued {
                nudge(orch, db, id, owner).await
            } else {
                Ok(())
            }
        }
        Ok(None) => Ok(()),
        Err(error) => mark(db, id, "pending", Some(&error)).await,
    }
}

async fn nudge(orch: &Orchestrator, db: &LocalDb, id: &str, owner: &str) -> Result<(), String> {
    use crate::messages::delivery::NudgeOutcome;
    match crate::messages::delivery::nudge_job_for_urgency(orch, owner, DeliveryUrgency::Steer) {
        Ok(NudgeOutcome::Refused(refusal)) => {
            mark(db, id, "undeliverable", Some(refusal.describe())).await
        }
        Ok(NudgeOutcome::Declined(reason)) => mark(db, id, "queued", Some(&reason)).await,
        Err(error) => mark(db, id, "queued", Some(&error)).await,
        Ok(_) => mark(db, id, "queued", None).await,
    }
}

struct Undelivered {
    id: String,
    project_id: String,
    branch: String,
    source_head: String,
    base_head: String,
    paths: String,
    detail: Option<String>,
    delivery: String,
    owner: String,
    key: String,
    repo_path: String,
    target: String,
    push_pending: bool,
    push_delivered: bool,
}

const UNDELIVERED_SQL: &str = concat!(
    "SELECT e.id, e.project_id, e.branch, e.source_head, e.base_head, e.paths_json, e.detail,
            e.delivery, e.owner_job_id, e.message_key, p.repo_path,
            COALESCE((SELECT m.target_branch FROM merge_requests m
                       WHERE m.project_id = e.project_id AND m.source_branch = e.branch
                         AND m.status = 'open' ORDER BY m.opened_at DESC LIMIT 1),
                     j.base_branch, p.default_branch, ''),
            EXISTS (SELECT 1 FROM attention_pushes a
                     WHERE a.recipient = e.owner_job_id AND a.key = ?1 || e.message_key
                       AND a.delivered_event_id IS NULL AND a.retired_at IS NULL),
            EXISTS (SELECT 1 FROM attention_pushes a
                     WHERE a.recipient = e.owner_job_id AND a.key = ?1 || e.message_key
                       AND a.delivered_event_id IS NOT NULL)
       FROM branch_conflict_episodes e
       JOIN jobs j ON j.id = e.owner_job_id
       JOIN projects p ON p.id = e.project_id
       LEFT JOIN issues i ON i.id = j.issue_id
      WHERE e.closed_at IS NULL AND e.delivery <> 'delivered' AND e.message_key IS NOT NULL
        AND j.head_turn = 'idle'
        AND (i.id IS NULL OR i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    "))
        AND (NOT EXISTS (SELECT 1 FROM merge_requests m
                          WHERE m.project_id = e.project_id AND m.source_branch = e.branch)
             OR EXISTS (SELECT 1 FROM merge_requests m
                         WHERE m.project_id = e.project_id AND m.source_branch = e.branch
                           AND m.status = 'open'))"
);

pub(crate) async fn sweep_undelivered(orch: &Orchestrator) {
    if !orch.restart_resume_boot_pass_over() {
        return;
    }
    for db in orch.db.all_dbs().await {
        sweep_undelivered_in(orch, &db).await;
    }
}

#[doc(hidden)]
pub async fn sweep_undelivered_in(orch: &Orchestrator, db: &LocalDb) {
    let episodes = db
        .query_all(
            UNDELIVERED_SQL,
            params![system_direct_once_push_key("")],
            |row| {
                Ok(Undelivered {
                    id: row.text(0)?,
                    project_id: row.text(1)?,
                    branch: row.text(2)?,
                    source_head: row.text(3)?,
                    base_head: row.text(4)?,
                    paths: row.text(5)?,
                    detail: row.opt_text(6)?,
                    delivery: row.text(7)?,
                    owner: row.text(8)?,
                    key: row.text(9)?,
                    repo_path: row.text(10)?,
                    target: row.text(11)?,
                    push_pending: row.i64(12)? != 0,
                    push_delivered: row.i64(13)? != 0,
                })
            },
        )
        .await;
    let episodes = match episodes {
        Ok(episodes) => episodes,
        Err(error) => {
            log::warn!("undelivered conflict notices are unreadable: {error}");
            return;
        }
    };
    for episode in episodes {
        let (project, branch) = (episode.project_id.as_str(), episode.branch.as_str());
        let before = status(db, project, branch).await;
        if let Err(error) = redeliver(orch, db, &episode).await {
            log::warn!("conflict notice for `{branch}` was not redelivered: {error}");
        }
        if let (Ok(before), Ok(after)) = (before, status(db, project, branch).await) {
            if after != before {
                changed(orch, project, branch);
            }
        }
    }
}

async fn redeliver(orch: &Orchestrator, db: &LocalDb, episode: &Undelivered) -> Result<(), String> {
    let (id, owner) = (episode.id.as_str(), episode.owner.as_str());
    if episode.push_delivered {
        return mark(db, id, "delivered", None).await;
    }
    if let Some(refusal) = delivery_refusal(db, owner).await? {
        return mark(db, id, "undeliverable", Some(refusal.describe())).await;
    }
    if !crate::messages::delivery::can_resume_for_notice(db, owner).await? {
        return Ok(());
    }
    if episode.delivery == "queued" {
        return if episode.push_pending {
            nudge(orch, db, id, owner).await
        } else {
            Ok(())
        };
    }
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        std::path::Path::new(&episode.repo_path),
    );
    if super::base_advance::preparation::held_by_parent_conflict(
        db,
        &store,
        &episode.branch,
        &episode.target,
    )
    .await?
    .is_some()
    {
        return Ok(());
    }
    db.execute(
        "UPDATE branch_conflict_episodes SET delivery='pending', reason=NULL
         WHERE id=?1 AND delivery='undeliverable' AND closed_at IS NULL",
        params![id],
    )
    .await
    .map_err(|e| e.to_string())?;
    let paths: Vec<String> = serde_json::from_str(&episode.paths).map_err(|e| e.to_string())?;
    announce(
        orch,
        db,
        id,
        owner,
        &episode.key,
        Observation {
            project_id: &episode.project_id,
            branch: &episode.branch,
            source_head: &episode.source_head,
            base_head: &episode.base_head,
            paths: &paths,
            detail: episode.detail.as_deref(),
        },
    )
    .await
}

async fn mark(db: &LocalDb, id: &str, delivery: &str, reason: Option<&str>) -> Result<(), String> {
    db.execute(
        "UPDATE branch_conflict_episodes SET delivery=?2, reason=?3 WHERE id=?1
         AND (delivery<>'delivered' OR ?2='delivered')
         AND (delivery IS NOT ?2 OR reason IS NOT ?3)",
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn clean(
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

#[doc(hidden)]
pub async fn clean_ordered(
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

pub(crate) async fn claim_recovery(
    db: &LocalDb,
    project: &str,
    branch: &str,
    ticket: i64,
) -> Result<bool, String> {
    let (project, branch) = (project.to_string(), branch.to_string());
    db.write(move |conn| {
        let (project, branch) = (project.clone(), branch.clone());
        Box::pin(async move { claim(conn, &project, &branch, ticket).await })
    })
    .await
    .map_err(|error| error.to_string())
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

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum NoticeDelivery {
    Delivered,
    Queued,
    Undeliverable,
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct OwnerNotice {
    #[doc(hidden)]
    pub delivery: NoticeDelivery,
    #[doc(hidden)]
    pub reason: Option<String>,
}

#[doc(hidden)]
pub async fn owner_notice(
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct Enqueued {
    inserted: bool,
    newly_queued: bool,
}

#[doc(hidden)]
pub async fn enqueue_episode(
    db: &LocalDb,
    episode_id: &str,
    owner: &str,
    note: &str,
    key: &str,
) -> Result<Option<Enqueued>, String> {
    let run = crate::messages::delivery::latest_run_for_job_async(db, owner).await?;
    db.write({
        let (id, owner, note, key) = (
            episode_id.to_string(),
            owner.to_string(),
            note.to_string(),
            key.to_string(),
        );
        move |conn| {
            let (id, owner, note, key, run) = (
                id.clone(),
                owner.clone(),
                note.clone(),
                key.clone(),
                run.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM branch_conflict_episodes WHERE id=?1 AND owner_job_id=?2
                     AND message_key=?3 AND closed_at IS NULL",
                        params![id.as_str(), owner.as_str(), key.as_str()],
                    )
                    .await?;
                if rows.next().await?.is_none() {
                    return Ok(None);
                }
                drop(rows);
                let (_, _, inserted) =
                    crate::messages::delivery::insert_system_direct_push_once_conn(
                        conn,
                        &owner,
                        run.as_deref(),
                        &note,
                        DeliveryUrgency::Steer,
                        &key,
                    )
                    .await?;
                let push = system_direct_once_push_key(&key);
                let consumed = conn
                    .execute(
                        "UPDATE branch_conflict_episodes SET delivery='delivered', reason=NULL
                     WHERE id=?1 AND EXISTS (SELECT 1 FROM attention_pushes
                       WHERE key=?2 AND delivered_event_id IS NOT NULL)",
                        params![id.as_str(), push],
                    )
                    .await?;
                let newly_queued = consumed == 0
                    && conn
                        .execute(
                            "UPDATE branch_conflict_episodes SET delivery='queued', reason=NULL
                             WHERE id=?1 AND delivery='pending'",
                            params![id.as_str()],
                        )
                        .await?
                        > 0;
                Ok(Some(Enqueued {
                    inserted,
                    newly_queued,
                }))
            })
        }
    })
    .await
    .map_err(|e| e.to_string())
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
