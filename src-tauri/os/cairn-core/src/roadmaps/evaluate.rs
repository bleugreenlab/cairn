use cairn_core_base::storage::{DbError, DbResult, LocalDb};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use super::store::{ids_conn, load_conn, Roadmap, Slice};
use super::{RoadmapStatus, SliceState};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_attention::wakes::metrics::{deliver_to_thread_conn, nudge_all};

const GOAL_CHARS: usize = 600;

pub(super) type Nudge = (String, DeliveryUrgency);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Act {
    Complete,
    TellLead { wake: bool },
    Clear(usize),
    Begin(usize),
    Ready { slice: usize, wake: bool },
    Stall { slice: usize, wake: bool },
    Escalate(usize),
}

fn has_episode(slice: &Slice) -> bool {
    slice.ready_since.is_some()
        || slice.ready_notified_at.is_some()
        || slice.owner_stalled_at.is_some()
        || slice.lead_escalated_at.is_some()
}

fn plan(roadmap: &Roadmap, now: i64, actor: Option<&str>) -> Vec<Act> {
    let mut acts = Vec::new();
    let active = roadmap.status == RoadmapStatus::Active;
    let complete = active && roadmap.progress().is_complete();
    if complete {
        acts.push(Act::Complete);
    }
    let owed = complete
        || (roadmap.status == RoadmapStatus::Done && roadmap.completion_notified_at.is_none());
    let by_lead = actor == Some(roadmap.lead.id.as_str());
    if owed && (by_lead || roadmap.lead.active) {
        acts.push(Act::TellLead { wake: !by_lead });
    }
    let idle = roadmap.idle_after_seconds;
    for (index, slice) in roadmap.slices.iter().enumerate() {
        if !active || complete || slice.state != SliceState::Ready {
            if has_episode(slice) {
                acts.push(Act::Clear(index));
            }
            continue;
        }
        let since = slice.ready_since.unwrap_or_else(|| {
            acts.push(Act::Begin(index));
            now
        });
        let own_act = actor == Some(slice.owner.id.as_str());
        if slice.ready_notified_at.is_none() && (own_act || slice.owner.active) {
            acts.push(Act::Ready {
                slice: index,
                wake: !own_act,
            });
            continue;
        }
        match slice.owner_stalled_at {
            None if now - since >= idle => acts.push(Act::Stall {
                slice: index,
                wake: slice.owner.active,
            }),
            Some(stalled)
                if slice.lead_escalated_at.is_none()
                    && now - stalled >= idle
                    && roadmap.lead.active
                    && roadmap.lead.id != slice.owner.id =>
            {
                acts.push(Act::Escalate(index));
            }
            _ => {}
        }
    }
    acts
}

fn clipped(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", text[..end].trim_end()),
        None => text.to_string(),
    }
}

fn hours(seconds: i64) -> String {
    let hours = seconds as f64 / 3_600.0;
    if hours >= 1.0 {
        format!("{} h", (hours * 10.0).round() / 10.0)
    } else {
        format!("{} min", (seconds / 60).max(1))
    }
}

fn quoted(slugs: &[&str]) -> String {
    slugs
        .iter()
        .map(|slug| format!("`{slug}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn unblocked_by(roadmap: &Roadmap, slice: &Slice) -> String {
    let named = |dropped: bool| {
        slice
            .upstream
            .iter()
            .map(|index| &roadmap.slices[*index])
            .filter(|upstream| upstream.dropped == dropped)
            .map(|upstream| upstream.slug.as_str())
            .collect::<Vec<_>>()
    };
    let mut reasons = Vec::new();
    let (done, dropped) = (named(false), named(true));
    if !done.is_empty() {
        reasons.push(format!("done upstream: {}", quoted(&done)));
    }
    if !dropped.is_empty() {
        reasons.push(format!("dropped upstream: {}", quoted(&dropped)));
    }
    if reasons.is_empty() {
        "it waits on no other slice".to_string()
    } else {
        reasons.join("; ")
    }
}

fn issue_lines(slice: &Slice) -> String {
    if slice.issues.is_empty() {
        return "Issues: none attached yet.".to_string();
    }
    let issues = slice
        .issues
        .iter()
        .map(|issue| format!("{} ({})", issue.uri, issue.status))
        .collect::<Vec<_>>()
        .join(", ");
    format!("Issues: {issues}.")
}

fn next_step(roadmap: &Roadmap, slice: &Slice) -> String {
    format!(
        "Start an attached issue, or file one and attach it by patching {} with {{slices:[{{slug:\"{}\",attach:[\"<issue URI>\"]}}]}}. If it is no longer wanted, patch it dropped:true with a reason.",
        roadmap.uri(),
        slice.slug
    )
}

fn ready_message(roadmap: &Roadmap, slice: &Slice) -> String {
    let description = if slice.description.is_empty() {
        String::new()
    } else {
        format!("\n\n{}", slice.description)
    };
    format!(
        "Roadmap slice `{}` is ready for you: {}\nRoadmap: {} ({})\nGoal: {}{description}\n\nWhy now: {}. {}\n{}",
        slice.slug,
        slice.title,
        roadmap.title,
        roadmap.uri(),
        clipped(&roadmap.goal, GOAL_CHARS),
        unblocked_by(roadmap, slice),
        issue_lines(slice),
        next_step(roadmap, slice),
    )
}

fn stall_message(roadmap: &Roadmap, slice: &Slice, waited: i64) -> String {
    let next = if slice.owner.id == roadmap.lead.id {
        "This is the only reminder for this wait.".to_string()
    } else {
        format!(
            "If it is still idle in {}, its lead {} is told.",
            hours(roadmap.idle_after_seconds),
            roadmap.lead.uri
        )
    };
    format!(
        "Roadmap slice `{}` ({}) has been ready for {} and nothing is running on it.\nRoadmap: {} ({})\n{}\n{}\n{next}",
        slice.slug,
        slice.title,
        hours(waited),
        roadmap.title,
        roadmap.uri(),
        issue_lines(slice),
        next_step(roadmap, slice),
    )
}

fn escalation_message(roadmap: &Roadmap, slice: &Slice, waited: i64) -> String {
    let owner = if slice.owner.active {
        format!(
            "Its owner {} was reminded and has not started it.",
            slice.owner.uri
        )
    } else {
        format!("Its owner {} is closed.", slice.owner.uri)
    };
    format!(
        "Roadmap slice `{}` ({}) has been ready for {} and nothing is running on it. {owner}\nRoadmap you lead: {} ({})\n{}\nAsk the owner, give the slice to another thread (patch its owner), drop it, or pause the roadmap. You are not told again for this wait.",
        slice.slug,
        slice.title,
        hours(waited),
        roadmap.title,
        roadmap.uri(),
        issue_lines(slice),
    )
}

fn done_message(roadmap: &Roadmap) -> String {
    let progress = roadmap.progress();
    let dropped = match progress.dropped {
        0 => String::new(),
        n => format!(", {n} dropped"),
    };
    format!(
        "The roadmap you lead is done: {} ({}). Every slice landed{dropped}.\nGoal: {}",
        roadmap.title,
        roadmap.uri(),
        clipped(&roadmap.goal, GOAL_CHARS),
    )
}

pub(super) fn wake_key(subject: &str, kind: &str) -> String {
    format!("roadmap:{subject}:{kind}:{}", uuid::Uuid::new_v4())
}

async fn stamp_conn(
    conn: &TrackedConnection,
    column: &'static str,
    slice: &Slice,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        &format!("UPDATE roadmap_slices SET {column} = ?1 WHERE id = ?2"),
        params![now, slice.id.as_str()],
    )
    .await?;
    Ok(())
}

pub(super) async fn clear_episode_conn(conn: &TrackedConnection, slice_id: &str) -> DbResult<()> {
    conn.execute(
        "UPDATE roadmap_slices SET ready_since = NULL, ready_notified_at = NULL,
                owner_stalled_at = NULL, lead_escalated_at = NULL WHERE id = ?1",
        params![slice_id],
    )
    .await?;
    Ok(())
}

pub(super) async fn settle_conn(
    conn: &TrackedConnection,
    roadmap_id: &str,
    now: i64,
    actor: Option<&str>,
) -> DbResult<Option<(Roadmap, Vec<Nudge>)>> {
    // WHY: concurrent transactions conflict only on a row both write; this keeps an evaluation
    // from acting on a roadmap that a concurrent patch is pausing or rewiring.
    conn.execute(
        "UPDATE roadmaps SET updated_at = updated_at WHERE id = ?1",
        params![roadmap_id],
    )
    .await?;
    let Some(roadmap) = load_conn(conn, roadmap_id).await? else {
        return Ok(None);
    };
    let acts = plan(&roadmap, now, actor);
    if acts.is_empty() {
        return Ok(Some((roadmap, Vec::new())));
    }
    let mut nudges = Vec::new();
    for act in acts {
        match act {
            Act::Complete => {
                conn.execute(
                    "UPDATE roadmaps SET status = 'done', ended_at = ?1, updated_at = ?1 WHERE id = ?2",
                    params![now, roadmap_id],
                )
                .await?;
            }
            Act::TellLead { wake } => {
                conn.execute(
                    "UPDATE roadmaps SET completion_notified_at = ?1 WHERE id = ?2",
                    params![now, roadmap_id],
                )
                .await?;
                if wake {
                    nudges.extend(
                        deliver_to_thread_conn(
                            &crate::attention_host::CoreRecipients,
                            conn,
                            &roadmap.lead.id,
                            &done_message(&roadmap),
                            true,
                            &wake_key(&roadmap.id, "done"),
                        )
                        .await?,
                    );
                }
            }
            Act::Clear(index) => clear_episode_conn(conn, &roadmap.slices[index].id).await?,
            Act::Begin(index) => {
                stamp_conn(conn, "ready_since", &roadmap.slices[index], now).await?
            }
            Act::Ready { slice, wake } => {
                let slice = &roadmap.slices[slice];
                stamp_conn(conn, "ready_notified_at", slice, now).await?;
                if wake {
                    nudges.extend(
                        deliver_to_thread_conn(
                            &crate::attention_host::CoreRecipients,
                            conn,
                            &slice.owner.id,
                            &ready_message(&roadmap, slice),
                            true,
                            &wake_key(&slice.id, "ready"),
                        )
                        .await?,
                    );
                }
            }
            Act::Stall { slice, wake } => {
                let slice = &roadmap.slices[slice];
                stamp_conn(conn, "owner_stalled_at", slice, now).await?;
                if wake {
                    let waited = now - slice.ready_since.unwrap_or(now);
                    nudges.extend(
                        deliver_to_thread_conn(
                            &crate::attention_host::CoreRecipients,
                            conn,
                            &slice.owner.id,
                            &stall_message(&roadmap, slice, waited),
                            true,
                            &wake_key(&slice.id, "stall"),
                        )
                        .await?,
                    );
                }
            }
            Act::Escalate(index) => {
                let slice = &roadmap.slices[index];
                stamp_conn(conn, "lead_escalated_at", slice, now).await?;
                let waited = now - slice.ready_since.unwrap_or(now);
                nudges.extend(
                    deliver_to_thread_conn(
                        &crate::attention_host::CoreRecipients,
                        conn,
                        &roadmap.lead.id,
                        &escalation_message(&roadmap, slice, waited),
                        true,
                        &wake_key(&slice.id, "escalation"),
                    )
                    .await?,
                );
            }
        }
    }
    let settled = load_conn(conn, roadmap_id)
        .await?
        .ok_or_else(|| DbError::internal("a roadmap vanished while it was evaluated"))?;
    Ok(Some((settled, nudges)))
}

pub(super) fn announce(orch: &Orchestrator, project_id: &str, nudges: Vec<Nudge>) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "roadmaps", "action": "update", "projectId": project_id}),
    );
    if !nudges.is_empty() {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
    }
    nudge_all(&crate::attention_host::measurements(orch), nudges);
}

pub async fn sweep(orch: &Orchestrator) {
    sweep_at(orch, orch.services.clock.now()).await;
}

pub async fn sweep_at(orch: &Orchestrator, now: i64) {
    for db in orch.db.all_dbs().await {
        if let Err(error) = sweep_db(orch, &db, now).await {
            log::error!("roadmap sweep failed: {error}");
        }
    }
}

async fn sweep_db(orch: &Orchestrator, db: &LocalDb, now: i64) -> DbResult<()> {
    let ids = db
        .read(|conn| {
            Box::pin(async move {
                let mut ids = ids_conn(
                    conn,
                    "SELECT id FROM roadmaps WHERE status = 'active' ORDER BY id",
                    (),
                )
                .await?;
                ids.extend(
                    ids_conn(
                        conn,
                        "SELECT id FROM roadmaps INDEXED BY roadmaps_completion_owed
                          WHERE status = 'done' AND completion_notified_at IS NULL",
                        (),
                    )
                    .await?,
                );
                Ok(ids)
            })
        })
        .await?;
    for id in ids {
        if let Err(error) = sweep_one(orch, db, &id, now).await {
            log::error!("roadmap {id} could not be evaluated: {error}");
        }
    }
    Ok(())
}

async fn sweep_one(orch: &Orchestrator, db: &LocalDb, id: &str, now: i64) -> DbResult<()> {
    let id = id.to_string();
    let read = id.clone();
    let due = db
        .read(move |conn| {
            let id = read.clone();
            Box::pin(async move { load_conn(conn, &id).await })
        })
        .await?
        .is_some_and(|roadmap| !plan(&roadmap, now, None).is_empty());
    if !due {
        return Ok(());
    }
    let settled = db
        .write(move |conn| {
            let id = id.clone();
            Box::pin(async move { settle_conn(conn, &id, now, None).await })
        })
        .await?;
    if let Some((roadmap, nudges)) = settled {
        announce(orch, &roadmap.project_id, nudges);
    }
    Ok(())
}
