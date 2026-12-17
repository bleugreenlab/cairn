//! The dead-air sweep (tenet 1548): the periodic half of a recipe node's
//! missing-handoff follow-up, judged from durable rows at `now`.
//!
//! Each tick reads every recipe node resting idle after a work turn
//! ([`crate::execution::dead_air::candidates`]), skips the paused ones and
//! those that owe nothing, and then:
//!
//! - a node not yet marked idle without handoff is settled again exactly as a
//!   turn end would settle it ([`handoff_followup::settle_from_sweep`]): its
//!   first steer (woken at Queue urgency, since no idle flush follows), a
//!   re-steer, or the mark and its one parent notice;
//! - a marked node climbs the backoff ladder while its seat is held: each
//!   escalation re-pushes `child-unhanded:{node}` under a new fingerprint, and
//!   at the operator threshold one `child_dead_air` notification opens.
//!
//! Every rung that acts records one `dead_air_rung` runner event, keyed by job,
//! rung, step and anchor, which is what the dead-air metrics count. A
//! notification whose silence no longer stands (the node turned, handed off,
//! was paused, or lost its seat) is closed by the same tick.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use cairn_db::storage::QueryConn as _;
use cairn_db::turso::params;

use crate::execution::dead_air::{self, Candidate, LadderStep, PauseReason, DEAD_AIR_EVENT};
use crate::execution::handoff_followup::{self, MissingHandoff};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// A gated node's logical head, cached by the latest work turn it was read
/// after: the head moves when the node commits, which happens inside a turn,
/// so a node resting at the same turn is not re-read every tick.
static HEADS: LazyLock<Mutex<HashMap<String, HeadAtTurn>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The latest work turn a head was read after, and the head read.
type HeadAtTurn = (String, Option<String>);

/// What one tick decided about one node, before acting on it.
#[derive(Debug)]
enum Decision {
    Settle(Candidate, &'static str),
    Ladder {
        candidate: Candidate,
        step: LadderStep,
        owed: &'static str,
        marked_turn: String,
    },
}

/// The periodic pass, after this process's restart resume has had its chance.
/// Returns how many rungs acted.
pub(crate) fn sweep_dead_air(orch: &Orchestrator) -> usize {
    if !orch.restart_resume_boot_pass_over() {
        return 0;
    }
    sweep_dead_air_at(orch, chrono::Utc::now().timestamp())
}

/// [`sweep_dead_air`] at `now`, without the boot gate.
pub(crate) fn sweep_dead_air_at(orch: &Orchestrator, now: i64) -> usize {
    let dbs = {
        let orch = orch.clone();
        match cairn_core_base::storage::run_db_blocking(move || async move {
            Ok::<_, String>(orch.db.all_dbs().await)
        }) {
            Ok(dbs) => dbs,
            Err(error) => {
                log::error!("dead-air sweep could not list databases: {error}");
                return 0;
            }
        }
    };
    let mut acted = 0;
    for db in dbs {
        acted += sweep_db(orch, &db, now);
    }
    acted
}

fn sweep_db(orch: &Orchestrator, db: &LocalDb, now: i64) -> usize {
    let decisions = {
        let orch = orch.clone();
        cairn_core_base::storage::run_db_blocking(
            move || async move { decide(&orch, db, now).await },
        )
    };
    let (decisions, standing) = match decisions {
        Ok(decided) => decided,
        Err(error) => {
            log::error!("dead-air sweep failed to read nodes: {error}");
            return 0;
        }
    };
    let mut acted = 0;
    for decision in decisions {
        acted += match decision {
            Decision::Settle(candidate, owed) => settle(orch, &candidate, owed, now),
            Decision::Ladder {
                candidate,
                step,
                owed,
                marked_turn,
            } => climb(orch, db, &candidate, &step, owed, &marked_turn, now),
        };
    }
    close_lapsed(db, &standing, now);
    reconcile_reminder_wakes(orch, db);
    acted
}

/// Every idle watcher holding a dead-air reminder it has not been delivered,
/// at wake level. A reminder is pushed before its step is claimed and woken
/// after, so a tick that dies or fails anywhere between leaves the push
/// standing with nobody roused, and the claimed step is never fired again.
/// The wake owed is the stored push itself, so each tick re-derives it from
/// those rows rather than from the escalation counter. A woken watcher's turn
/// drains the push, which ends the obligation.
const OWED_REMINDER_WAKES_SQL: &str = "SELECT DISTINCT p.recipient
       FROM attention_pushes p
       JOIN jobs j ON j.id = p.recipient
      WHERE p.key LIKE 'child-unhanded:%' AND p.fingerprint LIKE '%#esc%'
        AND p.delivered_event_id IS NULL AND p.retired_at IS NULL AND p.wake = 'wake'
        AND j.head_turn = 'idle'
        AND j.status NOT IN ('failed', 'cancelled', 'complete')";

/// Rouse every watcher [`OWED_REMINDER_WAKES_SQL`] finds. Returns the ones
/// whose wake was accepted.
pub(crate) fn reconcile_reminder_wakes(orch: &Orchestrator, db: &LocalDb) -> Vec<String> {
    let owed = cairn_core_base::storage::run_db_blocking(move || async move {
        db.query_all(OWED_REMINDER_WAKES_SQL, (), |row| row.text(0))
            .await
            .map_err(|error| error.to_string())
    });
    let owed = match owed {
        Ok(owed) => owed,
        Err(error) => {
            log::warn!("dead air: could not read the reminders owed a wake: {error}");
            return Vec::new();
        }
    };
    let mut woken = Vec::new();
    for recipient in owed {
        match crate::messages::delivery::nudge_job_for_urgency(
            orch,
            &recipient,
            DeliveryUrgency::Steer,
        ) {
            Ok(_) => woken.push(recipient),
            Err(error) => log::warn!(
                "dead air: waking {} for a pending reminder failed; retried next tick: {error}",
                &recipient[..recipient.len().min(8)]
            ),
        }
    }
    if !woken.is_empty() {
        orch.notifier.emit_change("attention_pushes");
    }
    woken
}

/// Read every candidate in `db` and decide what each is owed. Also returns
/// the operator entries whose silence still stands.
async fn decide(
    orch: &Orchestrator,
    db: &LocalDb,
    now: i64,
) -> Result<(Vec<Decision>, HashSet<String>), String> {
    let claimed = orch.claimed_launch_job_ids();
    let candidates = db
        .read(move |conn| {
            let claimed = claimed.clone();
            Box::pin(async move { dead_air::candidates(conn, &claimed, now).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let mut decisions = Vec::new();
    let mut standing = HashSet::new();
    for candidate in candidates {
        let head = if candidate.gated {
            logical_head(orch, &candidate).await
        } else {
            None
        };
        let private_awaits = if handoff_followup::trial_running(&orch.db.local, &candidate.job_id)
            .await?
        {
            Some(PauseReason::Awaits)
        } else if handoff_followup::run_request_open(&orch.db.local, db, &candidate.job_id).await? {
            Some(PauseReason::RunRequest)
        } else {
            None
        };
        let judged = {
            let candidate = candidate.clone();
            let head = head.clone();
            db.read(move |conn| {
                let candidate = candidate.clone();
                let head = head.clone();
                Box::pin(async move {
                    let pause =
                        dead_air::paused(conn, &candidate, head.as_deref(), private_awaits, now)
                            .await?;
                    if pause.is_some() {
                        return Ok((pause, None, 0, None));
                    }
                    let owed = handoff_followup::owed_now(
                        conn,
                        &candidate.job_id,
                        head.as_deref(),
                        candidate.gated,
                    )
                    .await?
                    .map(|owed| owed.kind());
                    let parent_at = dead_air::latest_parent_action(conn, &candidate).await?;
                    let marked_turn = first_unhanded_fingerprint(conn, &candidate.node_uri)
                        .await?
                        .map(|fingerprint| {
                            super::child_unhanded::marked_turn_of(&fingerprint).to_string()
                        });
                    Ok((None, owed, parent_at, marked_turn))
                })
            })
            .await
            .map_err(|error| error.to_string())?
        };
        let (pause, owed, parent_at, marked_turn) = judged;
        if let Some(reason) = pause {
            log::trace!(
                "dead air: {} paused ({})",
                candidate.node_uri,
                reason.as_str()
            );
            continue;
        }
        let Some(owed) = owed else {
            continue;
        };
        if candidate.marked_at.is_none() {
            decisions.push(Decision::Settle(candidate, owed));
            continue;
        }
        let step = dead_air::ladder(
            &candidate,
            dead_air::fresh_anchor(&candidate, parent_at, now),
            now,
        );
        let told = candidate.operator_anchor == Some(step.anchor);
        if candidate.seat_held && (told || step.operator) {
            standing.insert(format!("{}:{}", candidate.job_id, step.anchor));
        }
        if step.escalate.is_some() || step.operator || step.reanchored {
            let marked_turn = marked_turn.unwrap_or_else(|| candidate.latest_turn_id.clone());
            decisions.push(Decision::Ladder {
                candidate,
                step,
                owed,
                marked_turn,
            });
        }
    }
    Ok((decisions, standing))
}

/// A gated node's logical head, read once per latest work turn.
async fn logical_head(orch: &Orchestrator, candidate: &Candidate) -> Option<String> {
    if let Some((turn, head)) = HEADS
        .lock()
        .ok()
        .and_then(|heads| heads.get(&candidate.job_id).cloned())
    {
        if turn == candidate.latest_turn_id {
            return head;
        }
    }
    let head = crate::execution::cache::resolve_job_logical_head(orch, &candidate.job_id)
        .await
        .ok();
    if let Ok(mut heads) = HEADS.lock() {
        heads.insert(
            candidate.job_id.clone(),
            (candidate.latest_turn_id.clone(), head.clone()),
        );
    }
    head
}

/// The fingerprint of the first `child-unhanded:` push about this node: the
/// turn it was marked on.
async fn first_unhanded_fingerprint(
    conn: &cairn_core_base::storage::TrackedConnection,
    node_uri: &str,
) -> cairn_core_base::storage::DbResult<Option<String>> {
    Ok(conn
        .query_first_row(
            "SELECT fingerprint FROM attention_pushes WHERE key = ?1
              ORDER BY created_at, rowid LIMIT 1",
            params![super::child_unhanded::unhanded_push_key(node_uri)],
        )
        .await?
        .map(|row| row.opt_text(0))
        .transpose()?
        .flatten())
}

/// Re-run the turn end's settlement for a node not yet marked.
fn settle(orch: &Orchestrator, candidate: &Candidate, owed: &str, now: i64) -> usize {
    let short = &candidate.job_id[..candidate.job_id.len().min(8)];
    let settled = match handoff_followup::settle_from_sweep(orch, &candidate.job_id) {
        Ok(Some(settled)) => settled,
        Ok(None) => return 0,
        Err(error) => {
            log::warn!("dead air: could not settle node {short}: {error}");
            return 0;
        }
    };
    let rung = match &settled {
        MissingHandoff::Asked => "nudge",
        MissingHandoff::Continued => "resteer",
        MissingHandoff::Unhanded(_) => "parent",
        MissingHandoff::NotOwed | MissingHandoff::AwaitingReply => return 0,
    };
    match settled {
        MissingHandoff::Unhanded(node) => {
            log::info!(
                "dead air: node {short} idle without handoff ({}); telling its watchers",
                node.reason.as_str()
            );
            super::child_unhanded::tell_parent_unhanded(orch, &candidate.job_id, &node);
        }
        _ => {
            log::info!("dead air: node {short} has sat idle owing its handoff; steered it");
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                orch,
                &candidate.job_id,
                DeliveryUrgency::Queue,
            ) {
                log::warn!("dead air: waking node {short} failed: {error}");
            }
        }
    }
    let nudges = nudges_of(orch, &candidate.job_id);
    record(
        orch,
        candidate,
        rung,
        nudges,
        candidate.latest_ended_at,
        owed,
        now,
    );
    1
}

fn nudges_of(orch: &Orchestrator, job_id: &str) -> i64 {
    let (orch, job_id) = (orch.clone(), job_id.to_string());
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.query_opt_i64(
            "SELECT handoff_followup_nudges FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await
        .map_err(|e| e.to_string())
    })
    .ok()
    .flatten()
    .unwrap_or(0)
}

/// One ladder step for a marked node: store a moved anchor, fire the due
/// escalation, tell the operator.
fn climb(
    orch: &Orchestrator,
    db: &LocalDb,
    candidate: &Candidate,
    step: &LadderStep,
    owed: &str,
    marked_turn: &str,
    now: i64,
) -> usize {
    let mut acted = 0;
    // The reminder is pushed before its step is claimed. The push is keyed on
    // its fingerprint (step and anchor), so a tick that dies between the two
    // or whose claim fails re-pushes nothing next time and claims then: a
    // claimed step has always been pushed.
    let pushed = match step.escalate {
        Some(k) => {
            let (child, marked) = (candidate.clone(), marked_turn.to_string());
            let told = cairn_core_base::storage::run_db_blocking(move || async move {
                super::child_unhanded::tell_watchers_again(
                    db,
                    &child.issue_id,
                    &child.issue_uri,
                    &child.node_uri,
                    &marked,
                    k,
                    step.anchor,
                )
                .await
            });
            match told {
                Ok(recipients) => Some((k, recipients)),
                Err(error) => {
                    log::warn!(
                        "dead air: reminder for {} failed; retried next tick: {error}",
                        candidate.node_uri
                    );
                    return 0;
                }
            }
        }
        None => None,
    };
    let claimed = {
        let (candidate, step) = (candidate.clone(), *step);
        cairn_core_base::storage::run_db_blocking(move || async move {
            db.write(move |conn| {
                let candidate = candidate.clone();
                Box::pin(async move {
                    match step.escalate {
                        Some(k) => dead_air::claim_escalation(conn, &candidate, &step, k).await,
                        None if step.reanchored => {
                            dead_air::reanchor(conn, &candidate, step.anchor).await?;
                            Ok(false)
                        }
                        None => Ok(false),
                    }
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
    };
    match (claimed, pushed) {
        (Ok(true), Some((k, fresh))) => {
            // Only this tick's fresh pushes are woken here. A replayed push,
            // or a wake lost after the claim, is owed by the reconcile every
            // tick ends with (`reconcile_reminder_wakes`).
            log::info!(
                "dead air: {} still idle without handoff; reminder {} to {} watcher(s)",
                candidate.node_uri,
                k + 1,
                fresh.len()
            );
            super::child_attention::wake_recipients(orch, &fresh, "dead-air");
            record(orch, candidate, "escalate", k, step.anchor, owed, now);
            acted += 1;
        }
        (Err(error), _) => {
            log::warn!(
                "dead air: ladder claim for {} failed: {error}",
                candidate.node_uri
            );
            return 0;
        }
        _ => {}
    }
    if step.operator {
        let opened = {
            let (candidate, anchor) = (candidate.clone(), step.anchor);
            cairn_core_base::storage::run_db_blocking(move || async move {
                db.write(move |conn| {
                    let candidate = candidate.clone();
                    Box::pin(async move {
                        dead_air::claim_operator(conn, &candidate, anchor, now).await
                    })
                })
                .await
                .map_err(|error| error.to_string())
            })
        };
        match opened {
            Ok(true) => {
                log::warn!(
                    "dead air: {} has sat idle without handoff since {}; told the operator",
                    candidate.node_uri,
                    step.anchor
                );
                record(orch, candidate, "operator", 0, step.anchor, owed, now);
                acted += 1;
            }
            Ok(false) => {}
            Err(error) => log::warn!(
                "dead air: operator notice for {} failed: {error}",
                candidate.node_uri
            ),
        }
    }
    acted
}

/// Close every open dead-air entry in `db` whose silence is not in
/// `standing`.
fn close_lapsed(db: &LocalDb, standing: &HashSet<String>, now: i64) {
    let standing = standing.clone();
    let closed = cairn_core_base::storage::run_db_blocking(move || async move {
        let open = db
            .query_all(
                "SELECT source_id FROM operator_notifications
                  WHERE kind = 'child_dead_air' AND cause_open = 1",
                (),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        let lapsed: Vec<String> = open
            .into_iter()
            .filter(|source| !standing.contains(source))
            .collect();
        if lapsed.is_empty() {
            return Ok(0);
        }
        db.write(move |conn| {
            let lapsed = lapsed.clone();
            Box::pin(async move {
                // By the silence's own id: a job's newer silence, opened by
                // this very tick, stays open.
                for source in &lapsed {
                    let _ = cairn_db::stored_status::notifications::child_dead_air_lapsed(
                        conn, source, now,
                    )
                    .await?;
                }
                Ok(lapsed.len())
            })
        })
        .await
        .map_err(|error| error.to_string())
    });
    if let Err(error) = closed {
        log::warn!("dead air: could not close lapsed operator notices: {error}");
    }
}

/// Record one rung that acted, once per job, rung, step and anchor.
fn record(
    orch: &Orchestrator,
    candidate: &Candidate,
    rung: &str,
    k: i64,
    anchor: i64,
    owed: &str,
    now: i64,
) {
    let orch = orch.clone();
    let job_id = candidate.job_id.clone();
    let detail = serde_json::json!({
        "job_id": candidate.job_id,
        "node_uri": candidate.node_uri,
        "rung": rung,
        "k": k,
        "idle_s": now - candidate.latest_ended_at,
        "anchor": anchor,
        "owed": owed,
        "gated": candidate.gated,
    });
    let rung = rung.to_string();
    let recorded = cairn_core_base::storage::run_db_blocking(move || async move {
        let open_todos = {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
                .await
                .map_err(|e| e.to_string())?;
            db.query_opt_i64(
                "SELECT count(*) FROM todos WHERE job_id = ?1 AND status <> 'completed'",
                params![job_id.clone()],
            )
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or(0)
        };
        let mut detail = detail;
        detail["open_todos"] = open_todos.into();
        let incarnation = orch.fleet.runner_incarnation().unwrap_or("embedded");
        orch.db
            .local
            .execute(
                "INSERT INTO runner_events(id, runner_incarnation, kind, occurred_at_ms, detail_json)
                 SELECT ?1, ?2, ?3, ?4, ?5
                  WHERE NOT EXISTS (
                    SELECT 1 FROM runner_events WHERE kind = ?3
                       AND json_extract(detail_json, '$.job_id') = ?6
                       AND json_extract(detail_json, '$.rung') = ?7
                       AND json_extract(detail_json, '$.k') = ?8
                       AND json_extract(detail_json, '$.anchor') = ?9)",
                params![
                    uuid::Uuid::now_v7().to_string(),
                    incarnation,
                    DEAD_AIR_EVENT,
                    now * 1000,
                    detail.to_string(),
                    job_id,
                    rung,
                    k,
                    anchor
                ],
            )
            .await
            .map_err(|e| e.to_string())
    });
    if let Err(error) = recorded {
        log::warn!("dead air: could not record a rung: {error}");
    }
}
