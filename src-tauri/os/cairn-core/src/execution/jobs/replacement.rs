//! Installation and launch of a message replacement: the job-lifecycle half of
//! [`crate::messages::replacement`].
//!
//! Installation is one owning-database transaction. It mints the successor
//! Cairn session (linked to its predecessor), the pending successor turn, a
//! normal `starting` run, the physical corrected `user` event on that run, the
//! event's delivery-ledger row, and the journal's `installed` stage. Nothing
//! about the provider is touched there: the continuation was prepared while the
//! operation was reserved.
//!
//! The installed operation is the job's durable launch intent. Whichever launch
//! takes its pending turn (the one that follows installation, a held resume, or
//! boot recovery) finds it here, adopts the pre-allocated run instead of
//! inserting another, and delivers the corrected message with the persisted
//! continuation. Until that turn starts, the run counts as a launch claim (see
//! `message_replacements::installed_launch_run_ids_conn`), so neither the
//! stale-run reaper nor the boot sweep settles it.

use super::*;
use cairn_db::storage::message_replacements::{
    self as journal, ReplacementConflict, ReplacementOperation,
};
use cairn_session::agent_process::stream::TranscriptJson as _;

/// How the successor session reaches the context before the cut, chosen while
/// the operation was reserved. Every arm is safe to launch more than once: no
/// launch re-applies a rewind or resumes a conversation that still holds the
/// abandoned suffix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ReplacementContinuation {
    /// The provider conversation was rewound to just before the message, and
    /// the cut is durable (Codex). The Codex backend decides at the actual
    /// start of the prepared run ([`native_start_for_run`]): the first start
    /// in the boot that prepared it resumes the rewound conversation; any
    /// other start (a retry, a restart, another run) is a fresh conversation
    /// from `fallback_seed`, since the corrected message may already have
    /// reached the provider.
    Native {
        #[serde(rename = "conversationId")]
        conversation_id: String,
        #[serde(rename = "fallbackSeed")]
        fallback_seed: String,
        /// The boot that applied the rewind. A missing value never matches.
        #[serde(rename = "preparedBoot", default)]
        prepared_boot: i64,
    },
    /// A Claude process was opened at the rewind while the operation was
    /// reserved and is held, without input, for the successor run `run_id`
    /// ([`crate::backends::claude_held`]). Its cut lands only with the first
    /// message into that process, so the backend adopts it when the run
    /// actually starts; when it is gone, the launch is a fresh conversation
    /// from `fallback_seed`, composed while reserved.
    Held {
        #[serde(rename = "runId")]
        run_id: String,
        rewind: cairn_models::interface::rewind::NativeRewind,
        #[serde(rename = "fallbackSeed")]
        fallback_seed: String,
    },
    /// A fresh provider conversation seeded from active history before the cut.
    Cold { reason: String, seed: String },
}

impl ReplacementContinuation {
    pub(crate) fn start_mode(&self) -> &'static str {
        match self {
            Self::Native { .. } | Self::Held { .. } => "resume",
            Self::Cold { .. } => "new",
        }
    }

    /// The provider start a launch of the installed successor `session_id`
    /// makes, and the seed the launch delivers and records when that start is
    /// fresh. A held rewind is shaped as a fresh conversation, never a resume
    /// or a second rewind. When the launch starts the exact run the
    /// continuation was prepared for (`starts_prepared_run`), it carries no
    /// seed: the backend decides at the actual start (adopting the held Claude
    /// process, or claiming the one native Codex start) or prepends the
    /// recorded seed itself, and records which. Any other launch of the turn
    /// is seeded here like a cold replacement.
    pub(crate) fn launch_start(
        self,
        session_id: &str,
        starts_prepared_run: bool,
    ) -> (crate::backends::SessionStart, Option<String>) {
        let session_id = session_id.to_string();
        match self {
            Self::Native {
                conversation_id, ..
            } if starts_prepared_run => (
                crate::backends::SessionStart::Resume {
                    session_id,
                    backend_id: conversation_id,
                },
                None,
            ),
            Self::Native { fallback_seed, .. } => (
                crate::backends::SessionStart::New { session_id },
                Some(fallback_seed),
            ),
            Self::Held { fallback_seed, .. } => (
                crate::backends::SessionStart::New { session_id },
                (!starts_prepared_run).then_some(fallback_seed),
            ),
            Self::Cold { seed, .. } => (
                crate::backends::SessionStart::New { session_id },
                Some(seed),
            ),
        }
    }
}

pub(crate) struct Installed {
    pub(crate) session_id: String,
    pub(crate) turn_id: String,
    pub(crate) run_id: String,
    pub(crate) event_id: String,
}

/// Install `operation` (already prepared) in one transaction. A conflict is
/// returned before anything is written. The caller holds the job's launch lock.
pub(crate) async fn install(
    db: &LocalDb,
    operation: &ReplacementOperation,
    predecessor: &Session,
    text: &str,
    continuation: &ReplacementContinuation,
    run_id: &str,
    event_id: &str,
) -> Result<Result<Installed, ReplacementConflict>, String> {
    let operation = operation.clone();
    let predecessor = predecessor.clone();
    let source: cairn_db::operator_deliveries::OperatorSource =
        serde_json::from_str(&operation.replacement_payload)
            .map_err(|error| format!("replacement source is incomplete: {error}"))?;
    if source.text != text {
        return Err("replacement source changed before installation".into());
    }
    let text = source.compose();
    let start_mode = continuation.start_mode();
    let turn_id = ids::mint_child(&operation.job_id);
    let run_id = run_id.to_string();
    let event_id = event_id.to_string();
    let delivery_id = ids::mint_child(&operation.target_delivery_id);
    db.write(move |conn| {
        let operation = operation.clone();
        let predecessor = predecessor.clone();
        let text = text.clone();
        let (turn_id, run_id, event_id, delivery_id) = (
            turn_id.clone(),
            run_id.clone(),
            event_id.clone(),
            delivery_id.clone(),
        );
        Box::pin(async move {
            if let Err(conflict) = journal::validate_install_conn(conn, &operation.id).await? {
                return Ok(Err(conflict));
            }
            let job_id = operation.job_id.as_str();
            let target = cairn_db::operator_deliveries::latest_conn(conn, job_id)
                .await?
                .filter(|latest| latest.id == operation.target_delivery_id)
                .ok_or_else(|| DbError::Row("replacement target is no longer latest".into()))?;
            let session = crate::sessions::queries::rotate_session_conn(
                conn,
                &predecessor,
                job_id,
                &predecessor.backend,
                crate::sessions::queries::RotationReason::MessageReplacement,
                None,
            )
            .await?;
            create_successor_turn_conn(
                conn,
                &turn_id,
                &session.id,
                job_id,
                &operation.captured_turn_id,
                TurnStartReason::FollowUp,
            )
            .await?;
            // The new run belongs to the same issue and project as every run of
            // this job; the target's own run is the one certainly present.
            let mut rows = conn
                .query(
                    "SELECT issue_id, project_id FROM runs WHERE id = ?1",
                    params![target.run_id.as_str()],
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("replacement target run is absent".into()))?;
            let (issue_id, project_id) = (row.opt_text(0)?, row.opt_text(1)?);
            drop(rows);
            let now = chrono::Utc::now().timestamp() as i32;
            insert_run_conn(
                conn,
                &RunInsert {
                    run_id: run_id.clone(),
                    issue_id,
                    project_id,
                    job_id: Some(job_id.to_string()),
                    status: RunStatus::Starting.to_string(),
                    session_id: Some(session.id.clone()),
                    started_at: None,
                    created_at: now,
                    updated_at: now,
                    start_mode: Some(start_mode.to_string()),
                    warn_existing_active: false,
                },
            )
            .await?;
            let data = TranscriptEvent {
                event_type: "user".to_string(),
                session_id: Some(session.id.clone()),
                parent_tool_use_id: None,
                content: Some(text.clone()),
                thinking: None,
                tool_name: None,
                tool_input: None,
                tool_uses: None,
                tool_use_id: None,
                tool_result: None,
                is_error: false,
                thinking_ms: None,
                queued_message_id: None,
                raw: None,
            }
            .observed()
            .to_event_json();
            crate::transcripts::stream_store::insert_event_conn(
                conn,
                &EventInsert {
                    id: event_id.clone(),
                    run_id: run_id.clone(),
                    session_id: Some(session.id.clone()),
                    timestamp: now,
                    selected_model: None,
                    event_type: "user".to_string(),
                    data,
                    parent_tool_use_id: None,
                    created_at: now,
                    input_tokens: None,
                    cache_read_tokens: None,
                    cache_create_tokens: None,
                    output_tokens: None,
                    thinking_tokens: None,
                    turn_id: Some(turn_id.clone()),
                    cost_usd: None,
                },
            )
            .await?;
            // Validated above in this same transaction, so a conflict here is a
            // broken invariant; failing rolls every write above back.
            if let Err(conflict) = journal::install_conn(
                conn,
                &journal::InstallRecord {
                    operation_id: operation.id.clone(),
                    new_session_id: session.id.clone(),
                    new_turn_id: turn_id.clone(),
                    new_run_id: run_id.clone(),
                    replacement_event_id: event_id.clone(),
                },
            )
            .await?
            {
                return Err(DbError::Row(format!(
                    "replacement installation raced: {}",
                    conflict.code()
                )));
            }
            // Advance delivery identity only after the journal validates the
            // original target. Both writes remain in this transaction.
            cairn_db::operator_deliveries::record_replacement_conn(
                conn,
                &target,
                &delivery_id,
                &event_id,
                &run_id,
                &session.id,
                &turn_id,
                &operation.replacement_payload,
                i64::from(now),
            )
            .await?;
            Ok(Ok(Installed {
                session_id: session.id,
                turn_id,
                run_id,
                event_id,
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// What a launch of an installed replacement's pending turn delivers.
pub(crate) struct ReplacementLaunch {
    /// The pre-allocated run, when it is still `starting` and can be adopted.
    pub(crate) run_id: Option<String>,
    /// The effects notice as generated context, then the corrected text, then
    /// any operator message delivered after it into the recovered chain.
    pub(crate) message: String,
    pub(crate) continuation: ReplacementContinuation,
    /// No launch carrying the correction is known to have reached the model
    /// (a host restart cut it off, or admission withdrew it): the conversation
    /// that may hold it unanswered is never resumed, so this launch starts a
    /// fresh one, on a successor session, from the recorded safe prefix.
    pub(crate) recovered: bool,
}

/// Whether the boot restart pass, resuming `restart_turn_id` (the head it
/// compare-and-set under the job's launch lock), owes the job an installed
/// correction its interrupted chain left unanswered. When it does, the
/// follow-up is created as a correction-recovery turn, which owns the
/// correction durably from its first row. A chain past its bound is an error,
/// so the launch is refused before any turn is created.
pub(crate) fn owed_by_restart(
    db: &Arc<LocalDb>,
    job_id: &str,
    restart_turn_id: &str,
) -> Result<bool, String> {
    let db = db.clone();
    let (job_id, restart_turn_id) = (job_id.to_string(), restart_turn_id.to_string());
    run_db(async move {
        db.read(|conn| {
            let (job_id, restart_turn_id) = (job_id.clone(), restart_turn_id.clone());
            Box::pin(async move {
                journal::correction_for_restart_conn(conn, &job_id, &restart_turn_id).await
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .and_then(|binding| match binding {
        Some(journal::CorrectionBinding::Current(_)) => Ok(true),
        // The edit's own stop settles this head; the chain keeps its
        // ownership, so nothing launches over it meanwhile.
        Some(journal::CorrectionBinding::Blocked) => Err(RECOVERY_BLOCKED.to_string()),
        Some(journal::CorrectionBinding::Stale) | None => Ok(false),
    })
}

const RECOVERY_BLOCKED: &str =
    "An edit is reserved on this job; its unanswered correction is recovered once the edit settles.";

/// Cancel the job's pending correction-recovery head when its correction is no
/// longer the job's current history, so the launch that found it continues
/// from a fresh turn. A current or blocked recovery head is left alone.
pub(crate) fn settle_stale_recovery_head(db: &Arc<LocalDb>, job_id: &str) -> Result<(), String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.id FROM turns t JOIN jobs j ON j.current_turn_id = t.id
                          WHERE j.id = ?1 AND t.state = 'pending' AND t.start_reason = ?2",
                        params![job_id.as_str(), journal::CORRECTION_RECOVERY_START_REASON],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(());
                };
                let turn_id = row.text(0)?;
                drop(rows);
                if matches!(
                    journal::correction_for_pending_turn_conn(conn, &turn_id).await?,
                    Some(journal::CorrectionBinding::Stale)
                ) {
                    let now = chrono::Utc::now().timestamp();
                    let cancelled = conn
                        .execute(
                            "UPDATE turns SET state = 'cancelled', end_reason = 'launch_refused',
                                    failure_reason = 'its correction is no longer the current history',
                                    ended_at = ?2, updated_at = ?2, run_id = NULL
                              WHERE id = ?1 AND state = 'pending'",
                            params![turn_id.as_str(), now],
                        )
                        .await?;
                    if cancelled == 1 {
                        let _ = cairn_db::stored_status::notifications::turn_state_written(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::notifications::FailureOwner::Operator,
                        )
                        .await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            now,
                        )
                        .await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

/// The replacement a launch of `turn_id` must deliver, if the turn is an
/// installed operation's pending successor, or a pending correction-recovery
/// turn whose chain still binds the job's current correction
/// ([`journal::correction_for_pending_turn_conn`], revalidated on every
/// launch that takes it).
///
/// A launch already queued for admission carries the corrected message in its
/// prepared packet, so a second launch of the same turn is refused rather than
/// delivering it twice. The admission ledger is runner-local.
///
/// A held Claude continuation whose prepared run is no longer `starting` is
/// launched on another run, so the process held for the prepared run is
/// retired here ([`crate::backends::claude_held::retire_unused`]), after the
/// read and only under its exact key.
pub(crate) fn launch_for_turn(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    turn_id: &str,
) -> Result<Option<ReplacementLaunch>, String> {
    let db = db.clone();
    let local = orch.db.local.clone();
    let turn_id = turn_id.to_string();
    let found = run_db(async move {
        let found = db
            .read(|conn| {
                let turn_id = turn_id.clone();
                Box::pin(async move {
                    if let Some(operation) =
                        journal::installed_for_turn_conn(conn, &turn_id).await?
                    {
                        let mut rows = conn
                            .query(
                                "SELECT 1 FROM runs WHERE id = ?1 AND status = 'starting'",
                                params![operation.new_run_id.as_deref()],
                            )
                            .await?;
                        let adoptable = rows.next().await?.is_some();
                        let session = operation.new_session_id.clone();
                        return Ok(Ok(Some((operation, Vec::new(), adoptable, false, session))));
                    }
                    // A recovery turn owns its correction: one that cannot be
                    // delivered now is refused, never continued ordinarily
                    // over a conversation that may hold it unanswered.
                    Ok(match journal::correction_for_pending_turn_conn(conn, &turn_id).await? {
                        None => Ok(None),
                        Some(journal::CorrectionBinding::Current(recovered)) => {
                            let mut rows = conn
                                .query(
                                    "SELECT session_id FROM turns WHERE id = ?1",
                                    params![turn_id.as_str()],
                                )
                                .await?;
                            let session = match rows.next().await? {
                                Some(row) => Some(row.text(0)?),
                                None => None,
                            };
                            Ok(Some((recovered.operation, recovered.later, false, true, session)))
                        }
                        Some(journal::CorrectionBinding::Blocked) => {
                            Err(RECOVERY_BLOCKED.to_string())
                        }
                        Some(journal::CorrectionBinding::Stale) => Err(format!(
                            "correction recovery turn {turn_id} no longer binds the job's current correction"
                        )),
                    })
                })
            })
            .await
            .map_err(|error| error.to_string())??;
        let Some((operation, later, adoptable, recovered, session)) = found else {
            return Ok(None);
        };
        if let Some(session_id) = session.as_deref() {
            if let Some(run_id) =
                cairn_core_base::storage::awaiting_launch_run_for_session(&local, session_id)
                    .await
                    .map_err(|error| error.to_string())?
            {
                return Err(format!(
                    "This replacement's launch is already queued as run {run_id}."
                ));
            }
        }
        let continuation: ReplacementContinuation = operation
            .continuation
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| format!("replacement continuation is unreadable: {error}"))?
            .ok_or("installed replacement has no continuation")?;
        let mut message = delivered_message(&operation)?;
        for delivery in &later {
            let source: cairn_db::operator_deliveries::OperatorSource =
                serde_json::from_str(&delivery.source_payload).map_err(|error| {
                    format!("a later operator delivery's source is incomplete: {error}")
                })?;
            message.push_str("\n\n");
            message.push_str(&source.compose());
        }
        let unused_hold = match &continuation {
            ReplacementContinuation::Held { run_id, .. } if !adoptable => {
                Some(crate::backends::claude_held::HeldKey {
                    operation_id: operation.id.clone(),
                    job_id: operation.job_id.clone(),
                    run_id: run_id.clone(),
                })
            }
            _ => None,
        };
        Ok(Some((
            ReplacementLaunch {
                run_id: operation.new_run_id.filter(|_| adoptable),
                message,
                continuation,
                recovered,
            },
            unused_hold,
        )))
    })?;
    let Some((launch, unused_hold)) = found else {
        return Ok(None);
    };
    if let Some(key) = unused_hold {
        crate::backends::claude_held::retire_unused(orch, &key);
    }
    Ok(Some(launch))
}

/// What an installed replacement delivers: the effects notice as generated
/// context, then the corrected text.
fn delivered_message(operation: &ReplacementOperation) -> Result<String, String> {
    let source: cairn_db::operator_deliveries::OperatorSource =
        serde_json::from_str(&operation.replacement_payload)
            .map_err(|error| format!("installed replacement source is incomplete: {error}"))?;
    let text = source.compose();
    Ok(match operation.effects_notice.as_deref() {
        Some(notice) => format!("<system-reminder>\n{notice}\n</system-reminder>\n\n{text}"),
        None => text,
    })
}

fn continuation_of(
    operation: &ReplacementOperation,
) -> Result<Option<ReplacementContinuation>, String> {
    operation
        .continuation
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| format!("replacement continuation is unreadable: {error}"))
}

/// The held start of `run_id`, read when its process actually starts: present
/// only when the run is an installed replacement's successor whose
/// continuation is a held Claude rewind for exactly this run.
pub(crate) fn held_start_for_run(
    db: &Arc<LocalDb>,
    run_id: &str,
) -> Result<Option<crate::backends::claude_held::HeldReplacementStart>, String> {
    let db = db.clone();
    let run_id = run_id.to_string();
    run_db(async move {
        let operation = db
            .read(|conn| {
                let run_id = run_id.clone();
                Box::pin(async move { journal::installed_for_run_conn(conn, &run_id).await })
            })
            .await
            .map_err(|error| error.to_string())?;
        let Some(operation) = operation else {
            return Ok(None);
        };
        match continuation_of(&operation)? {
            Some(ReplacementContinuation::Held {
                run_id: held,
                fallback_seed,
                ..
            }) if held == run_id => Ok(Some(crate::backends::claude_held::HeldReplacementStart {
                operation_id: operation.id.clone(),
                job_id: operation.job_id.clone(),
                turn_id: operation
                    .new_turn_id
                    .clone()
                    .ok_or("installed replacement has no turn")?,
                fallback_seed,
            })),
            _ => Ok(None),
        }
    })
}

/// Retire the Claude process held for `run_id` once that run reads durably
/// terminal: a prepared successor run that ended without starting (a Stop of
/// its pending turn, a failed launch) can never adopt it. Only the installed
/// operation whose held continuation names exactly this run is retired, under
/// its full key; an adopted process is no longer held, so this is a no-op for
/// it, as for every ordinary run. Reads outside any transaction.
pub(crate) fn retire_held_for_terminal_run(orch: &Orchestrator, run_id: &str) {
    let found = {
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        run_db(async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            db.read(|conn| {
                let run_id = run_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT status FROM runs WHERE id = ?1",
                            params![run_id.as_str()],
                        )
                        .await?;
                    let terminal = match rows.next().await? {
                        Some(row) => row
                            .text(0)?
                            .parse::<crate::models::RunStatus>()
                            .is_ok_and(|status| status.is_terminal()),
                        None => false,
                    };
                    drop(rows);
                    if !terminal {
                        return Ok(None);
                    }
                    journal::installed_for_run_conn(conn, &run_id).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
    };
    let operation = match found {
        Ok(Some(operation)) => operation,
        Ok(None) => return,
        Err(error) => {
            log::warn!("could not read the held replacement of ended run {run_id}: {error}");
            return;
        }
    };
    match continuation_of(&operation) {
        Ok(Some(ReplacementContinuation::Held { run_id: held, .. })) if held == run_id => {
            crate::backends::claude_held::retire_unused(
                orch,
                &crate::backends::claude_held::HeldKey {
                    operation_id: operation.id.clone(),
                    job_id: operation.job_id.clone(),
                    run_id: held,
                },
            );
        }
        Ok(_) => {}
        Err(error) => {
            log::warn!("could not read the continuation of ended run {run_id}: {error}")
        }
    }
}

/// Record what the actual start of a held replacement's successor did, on its
/// turn: an adopted process continues the rewound conversation in a new
/// process; a lost one started fresh from the recorded seed, stored as the
/// turn's `user:seed` event (never an operator delivery). Reads and writes
/// nothing of the installed operation, which is immutable.
pub(crate) fn record_held_start(
    orch: &Orchestrator,
    start: &crate::backends::claude_held::HeldReplacementStart,
    run_id: &str,
    session_id: &str,
    model: Option<&str>,
    adopted: bool,
) -> Result<(), String> {
    record_prepared_start(
        orch,
        &start.operation_id,
        CLAUDE_HELD_BACKEND,
        &start.turn_id,
        &start.fallback_seed,
        run_id,
        session_id,
        model,
        adopted,
    )
}

/// The boundary, and for a fresh start the seed, of an installed
/// replacement's successor whose backend decided its own start.
///
/// Idempotent per (operation, run, outcome): a start that fails after
/// recording and is retried on the same run with the same outcome writes
/// nothing more. Both rows land in one transaction, so a start never leaves a
/// boundary without its seed. A retry that reaches the other outcome is a
/// different start and records its own boundary.
#[allow(clippy::too_many_arguments)]
fn record_prepared_start(
    orch: &Orchestrator,
    operation_id: &str,
    backend: &str,
    turn_id: &str,
    fallback_seed: &str,
    run_id: &str,
    session_id: &str,
    model: Option<&str>,
    native: bool,
) -> Result<(), String> {
    let events = prepared_start_events(
        &PreparedStart {
            operation_id,
            backend,
            turn_id,
            fallback_seed,
            run_id,
            session_id,
            model,
            native,
        },
        chrono::Utc::now().timestamp() as i32,
    );
    let owning = run_db({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let inserted = run_db(async move {
        owning
            .write(|conn| {
                let events = events.clone();
                Box::pin(async move { insert_absent_events_conn(conn, &events).await })
            })
            .await
            .map_err(|error| error.to_string())
    })?;
    if inserted > 0 {
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::event_db_change_for_run(
                orch.db.local.clone(),
                run_id,
                Some(session_id),
                "insert",
            ),
        );
    }
    Ok(())
}

/// What one actual start of a prepared successor decided.
struct PreparedStart<'a> {
    operation_id: &'a str,
    backend: &'a str,
    turn_id: &'a str,
    fallback_seed: &'a str,
    run_id: &'a str,
    session_id: &'a str,
    model: Option<&'a str>,
    native: bool,
}

/// The id of the `kind` row `start` records, fixed by its operation, run and
/// outcome: the same start always names the same rows.
fn prepared_start_event_id(start: &PreparedStart<'_>, kind: &str) -> String {
    use sha2::{Digest, Sha256};
    let outcome = if start.native { "native" } else { "fallback" };
    let digest = Sha256::digest(
        format!(
            "prepared-start\0{}\0{}\0{outcome}\0{kind}",
            start.operation_id, start.run_id
        )
        .as_bytes(),
    );
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Uuid::from_bytes(bytes).to_string()
}

fn prepared_start_events(start: &PreparedStart<'_>, now: i32) -> Vec<EventInsert> {
    let row =
        |kind: &str, event_type: &str, content: Option<String>, raw: Option<serde_json::Value>| {
            let data = TranscriptEvent {
                event_type: event_type.to_string(),
                session_id: Some(start.session_id.to_string()),
                parent_tool_use_id: None,
                content,
                thinking: None,
                tool_name: None,
                tool_input: None,
                tool_uses: None,
                tool_use_id: None,
                tool_result: None,
                is_error: false,
                thinking_ms: None,
                queued_message_id: None,
                raw,
            }
            .observed()
            .to_event_json();
            EventInsert {
                id: prepared_start_event_id(start, kind),
                run_id: start.run_id.to_string(),
                session_id: Some(start.session_id.to_string()),
                timestamp: now,
                selected_model: None,
                event_type: event_type.to_string(),
                data,
                parent_tool_use_id: None,
                created_at: now,
                input_tokens: None,
                cache_read_tokens: None,
                cache_create_tokens: None,
                output_tokens: None,
                thinking_tokens: None,
                turn_id: Some(start.turn_id.to_string()),
                cost_usd: None,
            }
        };
    let boundary = if start.native {
        super::lifecycle::SessionBoundary::native_resume(start.model, Some(start.backend))
    } else {
        super::lifecycle::SessionBoundary::digest_reseed(
            start.backend.to_string(),
            start.fallback_seed.len(),
        )
        .with_reason(super::lifecycle::REPLACEMENT_BOUNDARY_REASON)
    };
    let mut events = vec![row(
        "boundary",
        "system:session_boundary",
        None,
        Some(boundary.raw()),
    )];
    if !start.native {
        events.push(row(
            "seed",
            "user:seed",
            Some(start.fallback_seed.to_string()),
            None,
        ));
    }
    events
}

/// Insert each of `events` whose id is not already stored; how many landed.
async fn insert_absent_events_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    events: &[EventInsert],
) -> Result<usize, DbError> {
    let mut inserted = 0;
    for event in events {
        let mut rows = conn
            .query(
                "SELECT 1 FROM events WHERE id = ?1",
                params![event.id.as_str()],
            )
            .await?;
        let stored = rows.next().await?.is_some();
        drop(rows);
        if !stored {
            crate::transcripts::stream_store::insert_event_conn(conn, event).await?;
            inserted += 1;
        }
    }
    Ok(inserted)
}

/// The native start of `run_id`, read when its process actually starts:
/// present only when the run is the prepared successor of an installed
/// replacement whose continuation is a native rewind.
#[derive(Debug, Clone)]
pub(crate) struct NativeReplacementStart {
    pub(crate) operation_id: String,
    pub(crate) turn_id: String,
    pub(crate) conversation_id: String,
    pub(crate) fallback_seed: String,
    pub(crate) prepared_boot: i64,
}

pub(crate) fn native_start_for_run(
    db: &Arc<LocalDb>,
    run_id: &str,
) -> Result<Option<NativeReplacementStart>, String> {
    let db = db.clone();
    let run_id = run_id.to_string();
    run_db(async move {
        let operation = db
            .read(|conn| {
                let run_id = run_id.clone();
                Box::pin(async move { journal::installed_for_run_conn(conn, &run_id).await })
            })
            .await
            .map_err(|error| error.to_string())?;
        let Some(operation) = operation else {
            return Ok(None);
        };
        match continuation_of(&operation)? {
            Some(ReplacementContinuation::Native {
                conversation_id,
                fallback_seed,
                prepared_boot,
            }) => Ok(Some(NativeReplacementStart {
                operation_id: operation.id.clone(),
                turn_id: operation
                    .new_turn_id
                    .clone()
                    .ok_or("installed replacement has no turn")?,
                conversation_id,
                fallback_seed,
                prepared_boot,
            })),
            _ => Ok(None),
        }
    })
}

/// Whether this actual start of `run_id` in boot `boot_at` is the one that
/// may resume the rewound conversation: the boot that applied the rewind, and
/// the first start to claim it. Claiming before the process opens means a
/// start that fails afterwards leaves every later start fresh, even though the
/// corrected message may never have been sent: a fresh start from the safe
/// prefix is always correct, a second resume is not.
pub(crate) fn claim_native_start(
    db: &Arc<LocalDb>,
    start: &NativeReplacementStart,
    run_id: &str,
    boot_at: i64,
) -> Result<bool, String> {
    if start.prepared_boot != boot_at {
        return Ok(false);
    }
    let db = db.clone();
    let operation_id = start.operation_id.clone();
    let token = format!("{boot_at}:{run_id}");
    run_db(async move {
        db.write(|conn| {
            let (operation_id, token) = (operation_id.clone(), token.clone());
            Box::pin(
                async move { journal::claim_native_start_conn(conn, &operation_id, &token).await },
            )
        })
        .await
        .map_err(|error| error.to_string())
    })
}

/// The decision the actual start of `run_id` makes about a native
/// replacement: `None` unless the start is the unseeded resume of the rewound
/// thread the launch shapes for the prepared run (a launch that already chose
/// the fresh, seeded start is left as it is); otherwise the start and whether
/// it claimed the one native resume.
pub(crate) fn decide_native_start(
    db: &Arc<LocalDb>,
    run_id: &str,
    session_start: &crate::backends::SessionStart,
    boot_at: i64,
) -> Result<Option<(NativeReplacementStart, bool)>, String> {
    let crate::backends::SessionStart::Resume { backend_id, .. } = session_start else {
        return Ok(None);
    };
    let Some(native) =
        native_start_for_run(db, run_id)?.filter(|native| native.conversation_id == *backend_id)
    else {
        return Ok(None);
    };
    let claimed = claim_native_start(db, &native, run_id, boot_at)?;
    Ok(Some((native, claimed)))
}

/// Record what the actual start of a native replacement's successor did.
pub(crate) fn record_native_start(
    orch: &Orchestrator,
    start: &NativeReplacementStart,
    backend: &str,
    run_id: &str,
    session_id: &str,
    model: Option<&str>,
    native: bool,
) -> Result<(), String> {
    record_prepared_start(
        orch,
        &start.operation_id,
        backend,
        &start.turn_id,
        &start.fallback_seed,
        run_id,
        session_id,
        model,
        native,
    )
}

/// Only Claude holds a prepared process across installation.
const CLAUDE_HELD_BACKEND: &str = "claude";

/// The open-only launch of the process a reserved Claude rewind holds for the
/// successor run `run_id`, from the original launch alone: the replaced
/// response's run's own recorded system prompt, the job's home, residence,
/// model and agent settings, and the predecessor session's pinned account.
/// Nothing here reads the abandoned suffix or a current seed, and no row is
/// written; the bearer is minted for `run_id`, the run installation creates.
pub(crate) fn held_open_config(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    operation: &ReplacementOperation,
    predecessor: &Session,
    rewind: &cairn_models::interface::rewind::NativeRewind,
    run_id: &str,
) -> Result<
    (
        crate::backends::claude::ClaudeOpenConfig,
        Vec<crate::orchestrator::session::PromptSegment>,
    ),
    String,
> {
    let captured_run = operation
        .captured_run_id
        .clone()
        .ok_or("the replaced response has no launch to keep")?;
    let mut job = run_db(load_job(
        db.clone(),
        operation.job_id.clone(),
        "Job not found for a held replacement",
    ))?;
    let (home_uri, recorded) = {
        let db = db.clone();
        let job_id = job.id.clone();
        run_db(async move {
            db.read(|conn| {
                let (job_id, captured_run) = (job_id.clone(), captured_run.clone());
                Box::pin(async move {
                    let home = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?;
                    let mut rows = conn
                        .query(
                            "SELECT data FROM events WHERE run_id = ?1 AND event_type = 'system:prompt'
                             ORDER BY sequence DESC LIMIT 1",
                            params![captured_run.as_str()],
                        )
                        .await?;
                    let recorded = match rows.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    };
                    Ok((home, recorded))
                })
            })
            .await
            .map_err(|error| error.to_string())
        })?
    };
    let home_uri = home_uri.ok_or("the job has no home")?;
    let segments = recorded
        .as_deref()
        .and_then(crate::orchestrator::session::recorded_prompt_segments)
        .ok_or("the replaced response's launch prompt is not recorded exactly")?;
    let agent_config = super::config_loading::load_launch_agent_config(orch, &mut job)?;
    let extras = agent_config
        .as_ref()
        .and_then(|config| config.extras.clone())
        .unwrap_or_default();
    let fence = agent_config
        .as_ref()
        .and_then(|config| config.fence)
        .unwrap_or_default();
    let settings = crate::config::settings::load_settings(&orch.config_dir);
    let account = predecessor
        .account_id
        .as_deref()
        .ok_or("the session has no pinned Claude account")?;
    let identity = orch
        .resolve_available_routed_account(
            crate::credentials::RoutedProvider::Claude,
            Some(job.project_id.as_str()),
            account,
            job.model.as_deref(),
        )
        .ok_or_else(|| format!("Claude account {account} is not available"))?;
    let mcp = crate::config::mcp_setup::runner_stdio_attachment(orch, Some(&home_uri));
    let bearer = crate::callback::run_bearer::bearer_for_attachment(orch, &mcp, run_id, &home_uri)?;
    let working_dir = crate::scratch::ensure_job_scratch_dir(&job.id, Some(&home_uri))
        .to_string_lossy()
        .into_owned();
    Ok((
        crate::backends::claude::ClaudeOpenConfig {
            run_id: run_id.to_string(),
            working_dir,
            session_start: crate::backends::SessionStart::Rewind {
                session_id: predecessor.id.clone(),
                rewind: rewind.clone(),
            },
            model: job.model.as_deref().map(crate::models::Model::from),
            reasoning_effort: extras.reasoning_effort.clone(),
            max_thinking_tokens: extras.max_thinking_tokens.or(settings.max_thinking_tokens),
            permissions: crate::backends::AgentPermissions::new(fence),
            output_schema: None,
            mcp,
            mcp_bearer: Some(bearer),
            identity: Some(identity),
            one_shot_prompt: None,
            // The recorded segments are the prompt; nothing is re-assembled.
            prompt_profile: Default::default(),
            system_prompt_content: None,
            system_prompt_dynamic_tail: None,
            project_instructions: None,
        },
        segments,
    ))
}

/// The job's current session when its context was built for the newest
/// installed correction and no model is known to have received it
/// ([`journal::unproven_replacement_context_conn`]); an ordinary launch then
/// rebuilds from active history rather than resuming it.
pub(crate) fn unproven_replacement_context(
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<journal::UnprovenReplacementContext>, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move { journal::unproven_replacement_context_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

pub(crate) const UNPROVEN_COMPACT_REFUSAL: &str = "This conversation was rebuilt for a corrected message that no reply has confirmed yet, so it cannot be compacted. Send a message first; compact after the agent answers.";

/// Refuse an operator compaction while the job's current session holds a
/// correction's context no model is known to have received: a compaction
/// commits its own boundary and seed, which cannot carry that context safely.
/// A lineage that cannot be read refuses too.
pub(crate) fn refuse_unproven_correction_context(
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<(), String> {
    match unproven_replacement_context(db, job_id)? {
        Some(_) => Err(UNPROVEN_COMPACT_REFUSAL.to_string()),
        None => Ok(()),
    }
}

/// Whether a native continuation may have been changed by a replacement that
/// never installed; the next ordinary launch must then rebuild cold.
pub(crate) fn provider_continuation_unsafe(
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<bool, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move { journal::history_state_conn(conn, &job_id).await })
        })
        .await
        .map(|state| state.provider_continuation_unsafe)
        .map_err(|error| error.to_string())
    })
}

pub(crate) fn clear_provider_continuation_unsafe(
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<(), String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move { journal::clear_provider_unsafe_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

#[cfg(test)]
mod continuation_tests {
    use super::*;
    use crate::backends::SessionStart;

    fn claude_rewind() -> cairn_models::interface::rewind::NativeRewind {
        serde_json::from_value(serde_json::json!({
            "provider": "claude",
            "conversationId": "conversation",
            "resumeAt": "assistant-uuid",
        }))
        .unwrap()
    }

    // A held rewind lives only in the runner that prepared it. Every launch of
    // its turn, after a restart or admission delay included, is shaped as a
    // fresh conversation from the seed recorded while reserved: never a resume
    // of the uncut conversation, never a second rewind.
    #[test]
    fn a_held_rewind_launches_fresh_from_its_recorded_seed() {
        let held = ReplacementContinuation::Held {
            run_id: "run".to_string(),
            rewind: claude_rewind(),
            fallback_seed: "SAFE PREFIX".to_string(),
        };
        let encoded = serde_json::to_string(&held).unwrap();
        let held: ReplacementContinuation = serde_json::from_str(&encoded).unwrap();
        assert_eq!(held.start_mode(), "resume");
        let fresh = SessionStart::New {
            session_id: "successor".to_string(),
        };
        // Another run of the turn: seeded here, like a cold replacement.
        let (start, seed) = held.clone().launch_start("successor", false);
        assert_eq!(start, fresh);
        assert_eq!(seed.as_deref(), Some("SAFE PREFIX"));
        // The held run itself: unseeded, since the backend decides at start.
        let (start, seed) = held.launch_start("successor", true);
        assert_eq!(start, fresh);
        assert!(seed.is_none());
    }

    fn native(prepared_boot: i64) -> ReplacementContinuation {
        ReplacementContinuation::Native {
            conversation_id: "thread".to_string(),
            fallback_seed: "SAFE PREFIX".to_string(),
            prepared_boot,
        }
    }

    // Only a launch of the prepared run may resume the rewound thread, and
    // even then the backend decides at the actual start; any other launch of
    // the turn is seeded here.
    #[test]
    fn a_native_rewind_resumes_only_through_its_prepared_run() {
        let (start, seed) = native(7).launch_start("successor", true);
        assert!(matches!(start, SessionStart::Resume { backend_id, .. } if backend_id == "thread"));
        assert!(seed.is_none());
        let (start, seed) = native(7).launch_start("successor", false);
        assert_eq!(
            start,
            SessionStart::New {
                session_id: "successor".to_string()
            }
        );
        assert_eq!(seed.as_deref(), Some("SAFE PREFIX"));
        // A continuation recorded before the boot was kept never matches one.
        let legacy: ReplacementContinuation = serde_json::from_value(serde_json::json!({
            "kind": "native", "conversationId": "thread", "fallbackSeed": "SAFE PREFIX"
        }))
        .unwrap();
        assert_eq!(legacy, native(0));
    }

    // The actual start claims the one native start: only in the boot that
    // applied the rewind, and only once. A restart before the first start, a
    // queued launch replayed in a later boot, and a retry after a start that
    // failed once it had claimed all start fresh from the recorded seed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_native_start_is_claimed_once_in_its_preparing_boot() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("native-actual-start").await);
        seed_job(&db).await;
        installed(&db, "op-native", "run-native", &native(7)).await;
        installed(&db, "op-restarted", "run-restarted", &native(6)).await;
        installed(
            &db,
            "op-cold",
            "run-cold",
            &ReplacementContinuation::Cold {
                reason: "tool_work".to_string(),
                seed: "COLD".to_string(),
            },
        )
        .await;
        assert!(native_start_for_run(&db, "run-cold").unwrap().is_none());
        assert!(native_start_for_run(&db, "run-other").unwrap().is_none());
        let token = |db: &Arc<LocalDb>, id: &str| {
            let (db, id) = (db.clone(), id.to_string());
            run_db(async move {
                db.query_opt(
                    "SELECT native_start_token FROM message_replacements WHERE id = ?1",
                    (id,),
                    |row| row.opt_text(0),
                )
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap()
            .flatten()
        };

        // Restart before the first start: the rewind's boot is gone.
        let restarted = native_start_for_run(&db, "run-restarted").unwrap().unwrap();
        assert!(!claim_native_start(&db, &restarted, "run-restarted", 7).unwrap());
        assert_eq!(token(&db, "op-restarted"), None);

        let start = native_start_for_run(&db, "run-native").unwrap().unwrap();
        assert_eq!(
            (
                start.turn_id.as_str(),
                start.conversation_id.as_str(),
                start.fallback_seed.as_str()
            ),
            ("turn-op-native", "thread", "SAFE PREFIX")
        );
        // A queued launch replayed in a later boot, before any start.
        assert!(!claim_native_start(&db, &start, "run-native", 8).unwrap());
        // The first start in the preparing boot.
        assert!(claim_native_start(&db, &start, "run-native", 7).unwrap());
        assert_eq!(token(&db, "op-native").as_deref(), Some("7:run-native"));
        // Its retry after a failed start, in the same boot and run.
        assert!(!claim_native_start(&db, &start, "run-native", 7).unwrap());
        assert_eq!(token(&db, "op-native").as_deref(), Some("7:run-native"));

        // Admission withdrew the prepared run before any backend start, in
        // the preparing boot: its native start is spent.
        installed(&db, "op-withdrawn", "run-withdrawn", &native(7)).await;
        let spent = {
            let db = db.clone();
            run_db(async move {
                db.write(|conn| {
                    Box::pin(async move {
                        journal::spend_native_start_for_withdrawn_run_conn(conn, "run-withdrawn")
                            .await
                    })
                })
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap()
        };
        assert!(spent);
        let withdrawn = native_start_for_run(&db, "run-withdrawn").unwrap().unwrap();
        assert!(!claim_native_start(&db, &withdrawn, "run-withdrawn", 7).unwrap());
        assert_eq!(
            token(&db, "op-withdrawn").as_deref(),
            Some("withdrawn:run-withdrawn")
        );

        // A restart within the same second as the preparing boot: the boot
        // clock repeats, so only startup's spending of every unused native
        // start keeps the restarted host from resuming the rewound thread.
        installed(&db, "op-same-second", "run-same-second", &native(7)).await;
        journal::invalidate_native_starts_on_start(&db, 7)
            .await
            .unwrap();
        assert_eq!(token(&db, "op-restarted").as_deref(), Some("restart:7"));
        assert_eq!(
            token(&db, "op-withdrawn").as_deref(),
            Some("withdrawn:run-withdrawn")
        );
        let same_second = native_start_for_run(&db, "run-same-second")
            .unwrap()
            .unwrap();
        assert_eq!(same_second.prepared_boot, 7);
        assert!(!claim_native_start(&db, &same_second, "run-same-second", 7).unwrap());
        assert_eq!(token(&db, "op-same-second").as_deref(), Some("restart:7"));
        assert_eq!(token(&db, "op-native").as_deref(), Some("7:run-native"));
    }

    // The actual start decides only the unseeded resume of the rewound thread.
    // A start the launch already shaped fresh and seeded is left alone and
    // claims nothing, so its seed is delivered once and a later resume of the
    // prepared run could still claim; a resume of another conversation is not
    // this replacement's.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_actual_start_decides_only_the_unseeded_native_resume() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("native-start-shape").await);
        seed_job(&db).await;
        installed(&db, "op-native", "run-native", &native(7)).await;
        let fresh = SessionStart::New {
            session_id: "op-native".to_string(),
        };
        let resume = |backend_id: &str| SessionStart::Resume {
            session_id: "op-native".to_string(),
            backend_id: backend_id.to_string(),
        };
        assert!(decide_native_start(&db, "run-native", &fresh, 7)
            .unwrap()
            .is_none());
        assert!(decide_native_start(&db, "run-native", &resume("other"), 7)
            .unwrap()
            .is_none());
        assert!(decide_native_start(&db, "run-other", &resume("thread"), 7)
            .unwrap()
            .is_none());
        let (start, claimed) = decide_native_start(&db, "run-native", &resume("thread"), 7)
            .unwrap()
            .unwrap();
        assert!(claimed);
        assert_eq!(start.fallback_seed, "SAFE PREFIX");
        let (_, claimed) = decide_native_start(&db, "run-native", &resume("thread"), 7)
            .unwrap()
            .unwrap();
        assert!(!claimed, "a second actual start falls back");
    }

    // A start that recorded and then failed is retried on the same run: the
    // same outcome writes nothing more, in one transaction with its seed. The
    // other outcome is a different start and records its own boundary.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_retried_prepared_start_records_its_boundary_and_seed_once() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("prepared-start-once").await);
        seed_job(&db).await;
        let start = |native: bool| PreparedStart {
            operation_id: "op",
            backend: "claude",
            turn_id: "turn",
            fallback_seed: "SAFE PREFIX",
            run_id: "run",
            session_id: "session",
            model: Some("opus"),
            native,
        };
        let record = |native: bool| {
            let db = db.clone();
            let events = prepared_start_events(&start(native), 1);
            run_db(async move {
                db.write(|conn| {
                    let events = events.clone();
                    Box::pin(async move { insert_absent_events_conn(conn, &events).await })
                })
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap()
        };
        let rows = |event_type: &str| {
            let (db, event_type) = (db.clone(), event_type.to_string());
            run_db(async move {
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE turn_id = 'turn' AND event_type = ?1",
                    (event_type,),
                )
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap()
        };

        assert_eq!(record(false), 2, "boundary and seed");
        assert_eq!(record(false), 0, "the retry writes nothing");
        assert_eq!(rows("system:session_boundary"), Some(1));
        assert_eq!(rows("user:seed"), Some(1));

        assert_eq!(record(true), 1, "a native start is another outcome");
        assert_eq!(record(true), 0);
        assert_eq!(rows("system:session_boundary"), Some(2));
        assert_eq!(rows("user:seed"), Some(1));
    }

    /// The job, session, run and turn that the fixtures' replacement and event
    /// rows reference. Every pooled connection enforces foreign keys, so the
    /// parents must exist.
    async fn seed_job(db: &LocalDb) {
        db.execute_batch(&format!(
            "{}
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'job', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
               VALUES ('run', 'job', 'session', 'live', 1, 1);
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('turn', 'job', 'session', 'run', 1, 'running', 'initial', 1, 1);",
            cairn_core_base::storage::TEST_PROJECT_SQL
        ))
        .await
        .unwrap();
    }

    async fn installed(db: &LocalDb, id: &str, run: &str, continuation: &ReplacementContinuation) {
        db.execute(
            "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                 expected_history_revision, send_generation, target_delivery_id, target_revision,
                 captured_turn_id, old_session_id, replacement_payload, cut_event_id,
                 cut_item_ordinal, continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at)
             VALUES (?1, 'job', ?1, '{}', 0, 0, 'delivery', 0, 'old-turn', 'old-session',
                 '{\"text\":\"fixed\"}', 'cut', 0, ?2, 'installed', ?1, 'turn-' || ?1, ?3,
                 'event-' || ?1, (SELECT COUNT(*) + 1 FROM message_replacements), 1)",
            params![id, serde_json::to_string(continuation).unwrap(), run],
        )
        .await
        .unwrap();
    }

    // The actual start of the held run reads the installed operation itself,
    // so a launch that admission delayed or a restart replayed decides the
    // same way. With no held process in this runner it falls back: a fresh
    // conversation whose first input is the recorded seed and then the
    // launch's own composed message, every image kept.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_held_run_that_lost_its_process_starts_from_the_recorded_seed() {
        use crate::agent_process::stdin::{MessageContent, MessageImage};
        use crate::backends::claude_held::{launch, HeldLaunch};
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("held-actual-start").await);
        seed_job(&db).await;
        installed(
            &db,
            "op-held",
            "run-held",
            &ReplacementContinuation::Held {
                run_id: "run-held".to_string(),
                rewind: claude_rewind(),
                fallback_seed: "SAFE PREFIX".to_string(),
            },
        )
        .await;
        installed(
            &db,
            "op-cold",
            "run-cold",
            &ReplacementContinuation::Cold {
                reason: "tool_work".to_string(),
                seed: "COLD".to_string(),
            },
        )
        .await;

        assert!(held_start_for_run(&db, "run-cold").unwrap().is_none());
        assert!(held_start_for_run(&db, "run-other").unwrap().is_none());
        let start = held_start_for_run(&db, "run-held").unwrap().unwrap();
        assert_eq!(start.operation_id, "op-held");
        assert_eq!(start.turn_id, "turn-op-held");

        let composed = MessageContent {
            text: "stamp\n\nnotice\n\nfixed ![shot](cairn://p/P/images/1)".to_string(),
            images: vec![MessageImage {
                mime_type: "image/png".to_string(),
                bytes: vec![1, 2, 3],
                stored_uri: None,
            }],
        };
        let HeldLaunch::Fallback(first) = launch(&start, "run-held", &composed) else {
            panic!("no process is held in this runner");
        };
        assert_eq!(first.text, format!("SAFE PREFIX\n\n{}", composed.text));
        assert_eq!(
            first.text.matches("fixed").count(),
            1,
            "corrected exactly once"
        );
        assert_eq!(first.images.len(), 1);
        assert_eq!(first.images[0].bytes, vec![1, 2, 3]);
        assert_eq!(first.images[0].mime_type, "image/png");
    }
}
