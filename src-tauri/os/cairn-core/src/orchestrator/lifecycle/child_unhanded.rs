//! Parent attention for a child recipe node that is idle without handoff: a
//! work turn ended without its terminal artifact, Cairn steered it, and a turn
//! that saw the steer ended without it too and was not steered again
//! (cairn/8038, cairn/9130).
//!
//! The notice says why, from the reason the mark recorded: the node stopped
//! with no new commits and nothing it waits on (`quiet`), it kept committing
//! past the re-steer cap (`progress_cap`), or its turns kept being cut off
//! (`cut`). The first two quote what the node last said and count its open
//! todos, so the parent can judge without opening the chat.
//!
//! The steer and the mark live in [`crate::execution::handoff_followup`], which
//! decides at the node's own turn end. This module is only how that decision
//! reaches the nodes watching the child: one `child-unhanded:{node}` push,
//! fingerprinted on the turn that ended without the artifact, so a replayed
//! turn end wakes nobody twice. It is observation, never authorization:
//! nothing here writes to the child, and the parent decides whether to message
//! it, replace it, or close it.
//!
//! While the child stays marked and holds its run-queue seat, the dead-air
//! sweep re-raises it on a backoff ladder (tenet 1548,
//! `execution::dead_air`): each reminder is the same key under a fingerprint
//! naming the marked turn, the step and the silence's anchor
//! (`{turn}#esc{k}@{anchor}`), so a new step is a new fact and a replayed one
//! is not. The body says how long the child has been idle, when the next
//! reminder and the operator's notice fall due, and the levers the parent has.

use cairn_attention::push::CHILD_UNHANDED_PUSH_PREFIX;
use cairn_uri::{parse_uri, CairnResource};

use crate::execution::handoff_followup::{UnhandedNode, UnwrittenReason};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

use super::child_attention::{tell_child_watchers, wake_recipients, ChildFact};

/// The push key of one child node. Canonical, because the store canonicalizes
/// the keys it writes.
pub(crate) fn unhanded_push_key(node_uri: &str) -> String {
    cairn_uri::canonicalize_uri_identity(&format!("{CHILD_UNHANDED_PUSH_PREFIX}:{node_uri}"))
}

/// The fingerprint of reminder `k` of the silence anchored at `anchor`, about
/// the turn `marked_turn` the child was marked on.
fn escalation_fingerprint(marked_turn: &str, k: i64, anchor: i64) -> String {
    format!("{marked_turn}#esc{k}@{anchor}")
}

/// The marked turn a push's fingerprint names: the whole of a first notice's,
/// the part before `#` of a reminder's.
pub(crate) fn marked_turn_of(fingerprint: &str) -> &str {
    fingerprint.split('#').next().unwrap_or(fingerprint)
}

/// The reminder step a push's fingerprint names, if it is a reminder.
fn escalation_of(fingerprint: &str) -> Option<i64> {
    let (_, rest) = fingerprint.split_once("#esc")?;
    rest.split('@').next()?.parse().ok()
}

/// Re-raise a still-marked child to its watchers: reminder `k` of the silence
/// anchored at `anchor`. Returns the watchers a wake should rouse.
pub(crate) async fn tell_watchers_again(
    db: &LocalDb,
    issue_id: &str,
    issue_uri: &str,
    node_uri: &str,
    marked_turn: &str,
    k: i64,
    anchor: i64,
) -> Result<Vec<String>, String> {
    tell_child_watchers(
        db,
        &ChildFact {
            issue_id,
            issue_uri,
            node_uri,
            key: unhanded_push_key(node_uri),
            fingerprint: escalation_fingerprint(marked_turn, k, anchor),
            wake: cairn_attention::push::Wake::Wake,
        },
    )
    .await
}

/// Tell the child's watchers that `node` is idle without handoff, and rouse
/// them. Best-effort: the node's own mark stands whether or not this lands.
pub(crate) fn tell_parent_unhanded(orch: &Orchestrator, job_id: &str, node: &UnhandedNode) {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    let owned = node.clone();
    let told = cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        tell_child_watchers(
            &db,
            &ChildFact {
                issue_id: &owned.issue_id,
                issue_uri: &owned.issue_uri,
                node_uri: &owned.node_uri,
                key: unhanded_push_key(&owned.node_uri),
                fingerprint: owned.turn_id.clone(),
                wake: cairn_attention::push::Wake::Wake,
            },
        )
        .await
    });
    match told {
        Ok(recipients) => {
            log::info!(
                "child {} is idle without handoff, telling {} watcher(s)",
                node.node_uri,
                recipients.len()
            );
            wake_recipients(orch, &recipients, "unhanded-child");
        }
        Err(error) => log::warn!(
            "could not tell the watchers of {} that it is idle without handoff: {error}",
            node.node_uri
        ),
    }
}

/// The top-level job a node URI names, if any.
async fn job_for_node_uri(db: &LocalDb, node_uri: &str) -> Option<String> {
    let CairnResource::Node {
        project,
        number,
        exec_seq,
        node_id,
    } = parse_uri(node_uri)?
    else {
        return None;
    };
    db.query_opt_text(
        "SELECT j.id FROM jobs j
           JOIN executions e ON e.id = j.execution_id
           JOIN issues i ON i.id = j.issue_id
           JOIN projects p ON p.id = i.project_id
          WHERE p.key = ?1 COLLATE NOCASE AND i.number = ?2 AND e.seq = ?3
            AND j.uri_segment = ?4 AND j.parent_job_id IS NULL
          ORDER BY j.created_at DESC
          LIMIT 1",
        (project, i64::from(number), i64::from(exec_seq), node_id),
    )
    .await
    .ok()
    .flatten()
}

/// What the notice reports about a marked child, read at delivery.
struct UnhandedFacts {
    reason: UnwrittenReason,
    /// Steers after the first one.
    resteers: i64,
    /// What the turn that caused the mark said, as one line.
    closing: Option<String>,
    open_todos: i64,
    /// The cut chain that turn heads, while it is still the job's head.
    cuts: Option<cairn_db::job_head::CutTurns>,
    /// That turn's own recorded cut, kept once later turns have followed it.
    marked_cut: Option<cairn_db::job_head::CutTurns>,
    /// The child has ended a work turn since the one that caused the mark.
    turned_since: bool,
    /// When its latest work turn ended.
    idle_since: Option<i64>,
    /// The reminder step the push being shown is, if it is a reminder.
    escalation: Option<i64>,
    /// The dead-air clock's anchor, once the sweep has stored one.
    anchor: Option<i64>,
    /// The operator was told of this silence.
    operator_told: bool,
}

/// The facts of child `job_id`'s mark, anchored on the turn that caused it:
/// the fingerprint of the push `recipient` is being shown for that child
/// (`key`). A delivery delayed past a later turn still quotes and diagnoses
/// the turn the mark is about, and says that the child has turned since.
async fn unhanded_facts(
    db: &LocalDb,
    job_id: &str,
    recipient: &str,
    key: &str,
) -> Option<UnhandedFacts> {
    use cairn_core_base::storage::RowExt;
    use cairn_db::storage::QueryConn as _;
    use cairn_db::turso::params;
    let owned = (job_id.to_string(), recipient.to_string(), key.to_string());
    let (reason, nudges, open_todos, marked_turn, latest_turn, cuts, marked_cut, clock) = db
        .read(|conn| {
            let (job_id, recipient, key) = owned.clone();
            Box::pin(async move {
                let row = conn
                    .query_first_row(
                        "SELECT handoff_unwritten_reason, handoff_followup_nudges,
                                (SELECT count(*) FROM todos
                                  WHERE job_id = ?1 AND status != 'completed'),
                                handoff_unwritten_at, dead_air_anchor_at, dead_air_operator_anchor
                           FROM jobs WHERE id = ?1",
                        params![job_id.as_str()],
                    )
                    .await?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let facts = (row.opt_text(0)?, row.i64(1)?, row.i64(2)?);
                let anchor = row.opt_i64(4)?.or(row.opt_i64(3)?);
                let operator_told = matches!(
                    (row.opt_i64(5)?, anchor),
                    (Some(told), Some(anchor)) if told == anchor
                );
                // The pending row is the one being shown; a delivered one is
                // the latest shown.
                let fingerprint = conn
                    .query_first_row(
                        "SELECT fingerprint FROM attention_pushes
                          WHERE recipient = ?1 AND key = ?2
                          ORDER BY delivered_event_id IS NULL DESC, created_at DESC LIMIT 1",
                        params![recipient.as_str(), key.as_str()],
                    )
                    .await?
                    .map(|row| row.opt_text(0))
                    .transpose()?
                    .flatten();
                let escalation = fingerprint.as_deref().and_then(escalation_of);
                let latest = crate::execution::delegation::latest_work_turn(conn, &job_id)
                    .await?
                    .map(|turn| turn.id);
                let idle_since = match &latest {
                    Some(turn_id) => conn
                        .query_first_row(
                            "SELECT COALESCE(ended_at, updated_at) FROM turns WHERE id = ?1",
                            params![turn_id.as_str()],
                        )
                        .await?
                        .map(|row| row.i64(0))
                        .transpose()?,
                    None => None,
                };
                let marked = fingerprint
                    .map(|fingerprint| marked_turn_of(&fingerprint).to_string())
                    .or_else(|| latest.clone());
                let cuts = cairn_db::job_head::cut_turns_at_head_conn(conn, &job_id)
                    .await?
                    .filter(|cuts| Some(&cuts.head().turn_id) == marked.as_ref());
                let marked_cut = match &marked {
                    Some(turn_id) => conn
                        .query_first_row(
                            "SELECT state, end_reason, COALESCE(ended_at, updated_at)
                               FROM turns WHERE id = ?1",
                            params![turn_id.as_str()],
                        )
                        .await?
                        .map(|row| -> cairn_core_base::storage::DbResult<_> {
                            let reason = row
                                .opt_text(1)?
                                .and_then(|reason| {
                                    reason.parse::<crate::models::TurnEndReason>().ok()
                                })
                                .filter(|reason| reason.truncates_work());
                            Ok((row.text(0)? == "interrupted")
                                .then_some(reason)
                                .flatten()
                                .map(|end_reason| cairn_db::job_head::CutTurns {
                                    turns: vec![cairn_db::job_head::CutTurn {
                                        turn_id: turn_id.clone(),
                                        ended_at: row.opt_i64(2).ok().flatten().unwrap_or(0),
                                        end_reason,
                                        silent_secs: None,
                                    }],
                                    retry_terminal: None,
                                }))
                        })
                        .transpose()?
                        .flatten(),
                    None => None,
                };
                Ok::<_, cairn_core_base::storage::DbError>(Some((
                    facts.0,
                    facts.1,
                    facts.2,
                    marked,
                    latest,
                    cuts,
                    marked_cut,
                    (idle_since, escalation, anchor, operator_told),
                )))
            })
        })
        .await
        .ok()??;
    let closing = match &marked_turn {
        Some(turn_id) => cairn_attention::delivery::turn_closing_line(db, turn_id).await,
        None => None,
    };
    Some(UnhandedFacts {
        reason: UnwrittenReason::from_stored(reason.as_deref()),
        resteers: (nudges - 1).max(0),
        closing,
        open_todos,
        cuts,
        marked_cut,
        turned_since: marked_turn.is_some() && latest_turn != marked_turn,
        idle_since: clock.0,
        escalation: clock.1,
        anchor: clock.2,
        operator_told: clock.3,
    })
}

fn utc(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0).map_or_else(
        || at.to_string(),
        |at| at.format("%Y-%m-%d %H:%M UTC").to_string(),
    )
}

fn duration(secs: i64) -> String {
    let secs = secs.max(0);
    match (secs / 3600, (secs % 3600) / 60) {
        (0, minutes) => format!("{minutes}m"),
        (hours, 0) => format!("{hours}h"),
        (hours, minutes) => format!("{hours}h {minutes}m"),
    }
}

/// How long the child has sat idle, which reminder this is, and when the next
/// one and the operator's notice fall due. Empty when nothing is known.
fn clock_line(facts: &UnhandedFacts, now: i64) -> String {
    use crate::execution::dead_air::{escalation_due, OPERATOR_AFTER_SECS};
    let mut said = String::new();
    if let Some(since) = facts.idle_since {
        said.push_str(&format!(" It has been idle for {}.", duration(now - since)));
    }
    let Some(anchor) = facts.anchor else {
        return said;
    };
    let next = match facts.escalation {
        Some(k) => {
            said.push_str(&format!(" This is reminder {}.", k + 1));
            k + 1
        }
        None => 0,
    };
    said.push_str(&format!(
        " While it holds its run-queue seat and nobody acts, the next reminder comes at {}",
        utc(escalation_due(anchor, next))
    ));
    if facts.operator_told {
        said.push_str(", and the operator has been told.");
    } else {
        said.push_str(&format!(
            ", and the operator is told at {}.",
            utc(anchor + OPERATOR_AFTER_SECS)
        ));
    }
    said
}

/// What the parent can do about the child, each lever by its exact call.
fn levers(node_uri: &str) -> String {
    format!(
        " Levers: message it at `{node_uri}/messages`; hold these reminders with `patch \
         {node_uri}` `{{action:\"defer\", until:\"4h\"}}`; stop it with `patch {node_uri}` \
         `{{action:\"stop\"}}`; mute its issue to stop hearing of it; or close the issue."
    )
}

/// " Its last words: \"…\". 2 of its todos are open.", each part left out when
/// there is nothing to say; the quote is the marked turn's, named as such once
/// the child has turned since.
fn closing_and_todos(facts: &UnhandedFacts) -> String {
    let mut said = String::new();
    match (&facts.closing, facts.turned_since) {
        (Some(closing), false) => said.push_str(&format!(" Its last words: \"{closing}\".")),
        (Some(closing), true) => said.push_str(&format!(
            " That turn's last words: \"{closing}\". It has ended another turn since, still \
             without it."
        )),
        (None, true) => said.push_str(" It has ended another turn since, still without it."),
        (None, false) => {}
    }
    match facts.open_todos {
        0 => {}
        1 => said.push_str(" 1 of its todos is open."),
        n => said.push_str(&format!(" {n} of its todos are open.")),
    }
    said
}

/// What a marked child has not handed off.
enum Unhanded {
    /// Its declared terminal artifact, by name.
    Artifact(String),
    /// A submission-gated child's committed head `head` (the one its last
    /// steer named), with its current submission's head and generation.
    Submission {
        head: Option<String>,
        submitted: Option<(String, i64)>,
    },
}

impl Unhanded {
    /// The gerund phrase for what the turn ended without, and the past
    /// participle for what the child has not done.
    fn phrases(&self) -> (String, String) {
        match self {
            Self::Artifact(what) => (format!("writing `{what}`"), format!("handed off `{what}`")),
            Self::Submission { head, submitted } => {
                let head = match head {
                    Some(head) => format!("its committed head `{}`", short_oid(head)),
                    None => "its committed head".to_string(),
                };
                let current = match submitted {
                    Some((oid, generation)) => format!(
                        "the submitted head is `{}` (generation {generation})",
                        short_oid(oid)
                    ),
                    None => "nothing is submitted yet".to_string(),
                };
                (
                    format!("submitting {head} for review ({current})"),
                    format!("submitted {head} for review ({current})"),
                )
            }
        }
    }
}

fn short_oid(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

/// A submission-gated child still marked idle without handoff, as the notice
/// names it. Its artifact exists and it rests Idle, so the missing-output
/// reader never lists it; what it owes is a submission of its head. `None`
/// for a child outside the submission contract, or one no longer marked.
async fn unsubmitted(db: &LocalDb, job_id: &str) -> Option<Unhanded> {
    use cairn_core_base::storage::RowExt;
    let head = db
        .query_opt(
            concat!(
                "SELECT j.handoff_followup_head FROM jobs j
                   JOIN issues i ON i.id = j.issue_id
                  WHERE j.id = ?1 AND j.submission_gate = 1
                    AND j.handoff_unwritten_at IS NOT NULL
                    AND j.status IN ('idle', 'blocked')
                    AND i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            (job_id.to_string(),),
            |row| row.opt_text(0),
        )
        .await
        .ok()??;
    let submitted = cairn_db::storage::pr_submissions::current_for_job(db, job_id)
        .await
        .ok()?
        .map(|current| (current.head.head_oid, current.head.generation));
    Some(Unhanded::Submission { head, submitted })
}

/// The notice for a child still marked: why it was marked, then its clock and
/// the parent's levers.
fn standing_body(node_uri: &str, unhanded: &Unhanded, facts: &UnhandedFacts) -> String {
    let now = chrono::Utc::now().timestamp();
    format!(
        "{}{}{}",
        why_marked(node_uri, unhanded, facts),
        clock_line(facts, now),
        levers(node_uri)
    )
}

/// Why a child still marked was marked.
fn why_marked(node_uri: &str, unhanded: &Unhanded, facts: &UnhandedFacts) -> String {
    use crate::messages::cut_turn::{cut_by, what_happened, what_next, NOTHING_CONTINUED};
    let (without, not_done) = unhanded.phrases();
    match facts.reason {
        UnwrittenReason::Quiet => format!(
            "Child `{node_uri}` is idle without handoff: a turn ended without {without}, \
             Cairn reminded it, and a later turn ended without it, with no new commits and \
             nothing it is waiting on.{said} Nothing will resume it automatically. Message it to \
             continue or finish, or replace or close it.",
            said = closing_and_todos(facts)
        ),
        UnwrittenReason::ProgressCap => format!(
            "Child `{node_uri}` has not {not_done}. After its first reminder Cairn \
             followed up {n} more times, each because a turn made commits or was cut off, and \
             with none left, the turn it was marked on made commits again without handing \
             off.{said} It \
             is not stuck on nothing, but it is not finishing: message it if it should hand off \
             what it has.",
            n = facts.resteers,
            said = closing_and_todos(facts)
        ),
        UnwrittenReason::Cut => {
            // Nothing continued the cut only while no turn has followed it.
            let happened = if facts.turned_since {
                let cause = facts.marked_cut.as_ref().map_or_else(
                    || "was cut off mid-work".to_string(),
                    |cut| format!("ended when {}", cut_by(cut)),
                );
                format!(
                    "the turn it was marked on {cause}, and it has ended another turn since, \
                     still without it"
                )
            } else {
                let cut = facts.cuts.as_ref().map_or_else(
                    || "its last turn was cut off mid-work".to_string(),
                    what_happened,
                );
                format!("{cut}, {NOTHING_CONTINUED}")
            };
            format!(
                "Child `{node_uri}` has not {not_done}: {happened}. {}",
                what_next(Some(node_uri))
            )
        }
    }
}

/// The body a `child-unhanded:` push renders at delivery, re-derived from the
/// live rows, so a child that has handed off since says so.
pub async fn render_unhanded_push_body(
    orch: &Orchestrator,
    recipient_job_id: &str,
    node_uri: &str,
) -> Option<String> {
    use crate::execution::approvals::ApprovalScope;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, recipient_job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let standing = match job_for_node_uri(&db, node_uri).await {
        Some(job_id) => {
            let unhanded = match unsubmitted(&db, &job_id).await {
                Some(unsubmitted) => Some(unsubmitted),
                None => crate::execution::missing_output::blocked_on_output(
                    &db,
                    ApprovalScope::Jobs(vec![job_id.clone()]),
                )
                .await
                .ok()
                .and_then(|blocked| blocked.into_iter().next())
                .filter(|missing| missing.unhanded_since.is_some())
                .map(|missing| Unhanded::Artifact(missing.what().to_string())),
            };
            match unhanded {
                Some(unhanded) => {
                    unhanded_facts(&db, &job_id, recipient_job_id, &unhanded_push_key(node_uri))
                        .await
                        .map(|facts| (unhanded, facts))
                }
                None => None,
            }
        }
        None => None,
    };
    Some(match standing {
        Some((unhanded, facts)) => standing_body(node_uri, &unhanded, &facts),
        None => format!(
            "Child `{node_uri}` was reported idle without handoff. It is no longer in that state: \
             it has written its handoff, started another turn, or its issue has resolved. Nothing \
             is owed here unless you want to check what it did."
        ),
    })
}
