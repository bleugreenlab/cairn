//! Terminal resource and PTY-session machinery for MCP handlers.
//!
//! Long-lived terminal resources are managed separately from synchronous `run`
//! batches, but share the same process/sandbox primitives where behavior overlaps.

use cairn_common::executor_protocol::{
    CellOwnerRef, ExecutorSelector, ResidencyAcquireRequest, ResidencyFence, ResidencyHolder,
    ResidencyOperation, ResidencyResult, ResidentProcessEvent, ResidentProcessEventKind,
    ResidentProcessIoMode, ResidentProcessKind, ResidentProcessSpec, ResidentProcessStatus,
    ResidentPtySize, ResidentStreamFraming, StorageStopEvidence, RESIDENT_PROCESS_DEFAULT_SHELL,
    RESIDENT_PROCESS_SHELL_COMMAND_FLAG,
};
use cairn_common::ids;
use cairn_core::execution::terminal_refs::TerminalOwner;
use cairn_core::execution::terminal_refs::{lookup_terminal_for_wake, TerminalWakeRow};
use cairn_core::execution::terminal_refs::{lookup_terminal_for_wake_by_session_id, StopOutcome};
use cairn_core::execution::terminal_refs::{terminal_machine_name, terminal_runtime_secs};
use cairn_core_base::services::OutputRing;
use cairn_core_base::services::{ensure_submitted_line, LeaseTerminalBinding, PtySession};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use serde::Serialize;
use std::sync::{atomic::Ordering, Arc, Mutex};
use std::time::SystemTime;
use uuid::Uuid;

use cairn_core::internal::orchestrator::Orchestrator;

use cairn_core_base::execution_outputs::{announce_in_terminal, emit_terminal_data};

/// Why a subscribed terminal with no row at all ended. Rendered as the exit
/// message's reason clause, so it is a lowercase clause with no full stop.
const UNRECOVERED_TERMINAL_REASON: &str =
    "Cairn did not recover this terminal after its runner or executor was lost";

/// The reason a reconciled exit wake states. A row carries its own reason (or
/// none, for an ordinary exit whose code says it); a terminal with no row is one
/// Cairn lost, and the wake must say so rather than report an unknown exit code.
fn reconciled_terminal_reason(row: Option<&TerminalWakeRow>) -> Option<&str> {
    match row {
        Some(row) => row.exit_reason.as_deref(),
        None => Some(UNRECOVERED_TERMINAL_REASON),
    }
}

/// How old a terminal's exit may be when Cairn finally settles its wake and still
/// wake the subscriber. An exit older than this is news nobody can act on: it is
/// delivered passively, recorded where the recipient reads and consuming the
/// one-shot, so settling a backlog of long-lost terminals spends no turns.
const STALE_TERMINAL_EXIT_SECS: i64 = 24 * 60 * 60;

/// The level a reconciled exit wake is delivered at. Staleness is measured from
/// the row's own exit; a terminal with no row is lost as of the moment the
/// reconciler finds it, so it is fresh.
fn reconciled_exit_urgency(
    row: Option<&TerminalWakeRow>,
    now: i64,
) -> cairn_core::messages::queued::DeliveryUrgency {
    use cairn_core::messages::queued::DeliveryUrgency;
    match row.and_then(|row| row.exited_at) {
        Some(exited_at) if now.saturating_sub(exited_at) > STALE_TERMINAL_EXIT_SECS => {
            DeliveryUrgency::Passive
        }
        _ => DeliveryUrgency::Queue,
    }
}

/// The terminal a canonical terminal URI names, as the node-family resource the
/// terminal stack answers for, with its slug. A thread's terminal parses as a
/// `Thread` path and names a terminal only once delegated, so a bare parse would
/// see no terminal there at all.
fn terminal_resource_from_uri(uri: &str) -> Option<(CairnResource, String)> {
    let resource = cairn_core::execution::terminal_refs::terminal_resource(uri)?;
    let slug = match &resource {
        CairnResource::NodeTerminal { slug, .. }
        | CairnResource::TaskTerminal { slug, .. }
        | CairnResource::ProjectTerminal { slug, .. } => slug.clone(),
        _ => return None,
    };
    Some((resource, slug))
}

/// Route the exit wake owed to the terminal at canonical `uri` if it has settled
/// or disappeared. Returns whether a wake was routed; a live terminal (running,
/// recovering, closing) owes nothing yet.
///
/// Resolution is by canonical resource identity: project terminals belong to a
/// project row but are subscribed by the creating job. Delivery is exactly once
/// because the router consumes a one-shot subscription on delivery, so a later
/// reconcile of the same URI finds nothing to match.
pub(crate) async fn reconcile_terminal_exit_wake(
    orch: &Orchestrator,
    uri: &str,
) -> Result<bool, String> {
    let Some((resource, slug)) = terminal_resource_from_uri(uri) else {
        return Ok(false);
    };
    let row = match resolve_terminal_resource_target(&orch.db.local, &resource).await {
        Ok(target) => lookup_terminal_for_wake_target(&orch.db.local, &target)
            .await
            .map_err(|error| error.to_string())?,
        // A deleted job/project is also a definitively absent terminal.
        Err(_) => None,
    };
    if row.as_ref().is_some_and(|row| row.status != "exited") {
        return Ok(false);
    }

    let runtime_secs = row.as_ref().and_then(|row| {
        row.exited_at
            .map(|exited| terminal_runtime_secs(row.created_at, Some(exited), row.lost_at, 0))
    });
    let retained = match row.as_ref() {
        Some(row) => retained_notice(orch, row.terminal_id.as_deref(), None).await,
        None => retained_notice(orch, None, Some(uri)).await,
    };
    cairn_core::internal::orchestrator::wakes::route_terminal_exit_at(
        orch,
        &slug,
        uri,
        row.as_ref().and_then(|row| row.exit_code),
        runtime_secs,
        row.as_ref().and_then(|row| row.output_tail.as_deref()),
        reconciled_terminal_reason(row.as_ref()),
        retained.as_ref(),
        reconciled_exit_urgency(row.as_ref(), chrono::Utc::now().timestamp()),
    )
    .await?;
    Ok(true)
}

/// The retained record an exit notification names: the one the terminal row
/// `terminal_id` captures into, or, for a terminal whose row is already gone,
/// the newest record created under its `terminal_uri`. `None` for a terminal
/// from before retained capture.
async fn retained_notice(
    orch: &Orchestrator,
    terminal_id: Option<&str>,
    terminal_uri: Option<&str>,
) -> Option<cairn_core_base::execution_outputs::RetainedNotice> {
    let db = &orch.db.local;
    let record = match (terminal_id, terminal_uri) {
        (Some(terminal_id), _) => {
            cairn_core_base::execution_outputs::load_for_terminal(db, terminal_id).await
        }
        (None, Some(uri)) => {
            cairn_core_base::execution_outputs::load_newest_for_terminal_uri(db, uri).await
        }
        (None, None) => Ok(None),
    };
    match record {
        Ok(record) => record.as_ref().map(Into::into),
        Err(error) => {
            tracing::warn!(%error, "could not load a terminal's retained output record");
            None
        }
    }
}

/// Re-drive durable terminal-exit subscriptions whose terminal has already
/// settled or disappeared. Normal PTY finalization routes immediately, but a
/// runner restart can lose that edge while both the terminal row and subscription
/// survive independently.
///
/// `skip_uri` is a terminal whose row reads `exited` only because recovery is
/// replacing it this moment: its wake belongs to the replacement process, so
/// retiring it here would leave the restarted terminal with no subscriber.
///
/// One terminal that cannot be reconciled is logged and passed over rather than
/// aborting the sweep, because terminal creation fails when this call does.
pub(crate) async fn reconcile_exited_terminal_wakes(
    orch: &Orchestrator,
    skip_uri: Option<&str>,
) -> Result<usize, String> {
    let uris = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT DISTINCT source_ref FROM wake_subscriptions
                         WHERE state = 'active' AND one_shot = 1
                           AND source_kind = 'process'
                           AND fact_kinds_json LIKE '%terminal_exit%'
                           AND source_ref LIKE '%/terminal/%'",
                        (),
                    )
                    .await?;
                let mut uris = Vec::new();
                while let Some(row) = rows.next().await? {
                    uris.push(row.text(0)?);
                }
                Ok(uris)
            })
        })
        .await
        .map_err(|error| error.to_string())?;

    let mut routed = 0;
    for uri in uris {
        if skip_uri == Some(uri.as_str()) {
            continue;
        }
        match reconcile_terminal_exit_wake(orch, &uri).await {
            Ok(true) => routed += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(terminal_uri = %uri, %error, "could not reconcile a terminal exit wake");
            }
        }
    }

    Ok(routed)
}

/// Whether recovery may run a terminal's command again after an involuntary
/// stop. Chosen at creation, written on the row, and carried to the row a
/// recovery restart re-mints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RestartPolicy {
    /// Recovery starts the command again (the #2802 rule).
    #[default]
    Auto,
    /// Recovery never runs the command again: for a command that drives
    /// external state a replay would spoil. A process that is still running is
    /// re-adopted, never stopped; one that is gone settles with its output kept.
    Never,
}

impl RestartPolicy {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Never => "never",
        }
    }

    /// The policy a create payload names, refusing anything else with both
    /// accepted values.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "auto" => Ok(Self::Auto),
            "never" => Ok(Self::Never),
            other => Err(format!(
                "payload.restart must be \"auto\" (start the command again after an involuntary stop; the default) or \"never\" (never run it again), not {other:?}"
            )),
        }
    }

    /// The policy a row states. An unrecognised value reads as the default,
    /// which is what every row older than the column already is.
    pub(crate) fn from_row(value: Option<&str>) -> Self {
        match value {
            Some("never") => Self::Never,
            _ => Self::Auto,
        }
    }
}

/// The one predicate every restart entry asks: does recovery run this
/// terminal's command again when it was lost?
pub(crate) fn terminal_restarts_on_loss(policy: RestartPolicy) -> bool {
    matches!(policy, RestartPolicy::Auto)
}

/// Why a `restart: never` terminal ended, as its exit reason, banner, exit wake
/// and `waitFor` all state it.
fn not_restarted_by_policy_reason(cause: &str) -> String {
    format!("not restarted by its own policy (restart: never): {cause}")
}

fn terminal_storage_reason(evidence: &StorageStopEvidence, exit_verified: bool) -> String {
    let exit = if exit_verified {
        "Terminal exit verified."
    } else {
        "Cairn attempted to stop this terminal but could not verify its exit."
    };
    format!(
        "{} {exit} Before restarting, free space on that filesystem or reduce or redirect the command's writes",
        evidence.owner_explanation()
    )
}

/// How a terminal's PTY runs the command it was created with.
///
/// This is the terminal's *lifetime* decision, and therefore what an exit wake
/// or a `waitFor … on:"exit"` observes: both fire on the death of the keyed
/// lifetime process, so which process that is decides what "exit" means for the
/// terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TerminalCommandMode {
    /// The command **is** the lifetime process (`shell -c <command>`), so the
    /// process exits exactly when the command finishes and carries its real
    /// status. Every agent/resource terminal: its identity is the command it was
    /// asked to run, and an agent asking when that command finished must not be
    /// answered about a shell that outlives it.
    LifetimeProcess,
    /// The command is submitted as a line to a live interactive shell that
    /// outlives it and returns to a prompt. Operator-facing terminals (and bare
    /// shells, which have no command at all), where the shell is the thing the
    /// human owns and "exit" honestly means the terminal closed.
    ShellInput,
}

impl TerminalCommandMode {
    /// The mode a terminal row states about itself. `title` is written by — and
    /// only by — the interactive creation path, so it is the durable record of
    /// which entry point minted the row.
    ///
    /// Creation and recovery both read the mode through here, off the same
    /// column, and `insert_terminal_resource` commits that column in the row it
    /// mints *before* any process exists. That ordering is the whole contract: a
    /// host that dies mid-spawn leaves behind exactly what recovery needs, and a
    /// restart cannot silently reclassify an operator's terminal as a one-shot
    /// and replay their command under `shell -c`.
    fn for_persisted_row(title: Option<&str>) -> Self {
        match title {
            Some(_) => Self::ShellInput,
            None => Self::LifetimeProcess,
        }
    }
}

/// What a failed terminal start does with the row it may already have inserted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreationRollback {
    /// A fresh create. Its caller hears the error synchronously and no exit wake
    /// is owed, so the row goes with the attempt.
    DeleteRow,
    /// A recovery restart. The row is the terminal's durable identity and the
    /// subscriber of its exit wake is still waiting, so the row stays for the
    /// caller to settle with the failure as its reason. Deleting it here is what
    /// left a lost terminal with no row and its wake armed forever.
    KeepRow,
}

/// Undo every runner- and executor-side artifact created while starting a
/// terminal. Creation owns the lease until it returns success, so no failure
/// path may leave retained admission or a half-bound terminal row behind.
async fn rollback_terminal_creation(
    orch: &Orchestrator,
    session_id: &str,
    fence: &ResidencyFence,
    rollback: CreationRollback,
) {
    if let Ok(mut handlers) = orch.pty_state.lifetime_handlers.lock() {
        handlers.remove(&(fence.holder.storage_key().clone(), session_id.to_string()));
    }
    remove_pty_session(&orch.pty_state, session_id);

    let session_id_owned = session_id.to_string();
    if rollback == CreationRollback::DeleteRow {
        // The capture record goes with the row: nothing ran that anyone was
        // told to read.
        match orch
            .db
            .local
            .write(|conn| {
                let session_id = session_id_owned.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT o.id FROM job_terminals t
                               JOIN execution_outputs o ON o.terminal_id = t.id
                              WHERE t.session_id = ?1",
                            (session_id.as_str(),),
                        )
                        .await?;
                    let mut outputs = Vec::new();
                    while let Some(row) = rows.next().await? {
                        outputs.push(row.text(0)?);
                    }
                    drop(rows);
                    for output_id in &outputs {
                        conn.execute(
                            "UPDATE execution_outputs
                                SET delete_requested_at = unixepoch(), capture = 'incomplete',
                                    capture_note = 'terminal creation was rolled back'
                              WHERE id = ?1",
                            (output_id.as_str(),),
                        )
                        .await?;
                    }
                    conn.execute(
                        "DELETE FROM job_terminals WHERE session_id = ?1",
                        (session_id.as_str(),),
                    )
                    .await?;
                    Ok(outputs)
                })
            })
            .await
        {
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%session_id, %error, "failed to remove terminal row during creation rollback");
            }
        }
    }

    let binding = cairn_core_base::services::LeaseTerminalBinding {
        fence: fence.clone(),
        process_key: session_id.to_string(),
        process_generation: 0,
    };
    let release_error = release_terminal_process(orch, &binding).await.err();
    let residency_holder = fence.holder.storage_key().clone();
    let has_siblings = orch
        .db
        .local
        .read(|conn| {
            let residency_holder = residency_holder.clone();
            let session_id = session_id_owned.clone();
            Box::pin(async move {
                // A kept row is this failed start's own, not a sibling.
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM job_terminals
                          WHERE residency_holder = ?1 AND status = 'running' AND session_id != ?2
                          LIMIT 1",
                        (residency_holder.as_str(), session_id.as_str()),
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .unwrap_or(true);
    if terminal_owns_residency_lifetime(&fence.holder) && !has_siblings {
        // No connected cell means there cannot be a visible sibling process to
        // preserve. Release is fenced and therefore harmless if the lease already
        // disappeared or was replaced concurrently.
        let release = orch
            .fleet
            .operate_residency(
                orch,
                ResidencyOperation::Release {
                    fence: fence.clone(),
                },
            )
            .await;
        tracing::debug!(residency_holder = %fence.holder.storage_key(), error = ?release_error, result = ?release, "terminal creation rollback released an owner lease with no persisted siblings");
    }
}

/// What a terminal says in its own transcript when the executor running it goes
/// away, and what it says when Cairn brings it back. A terminal that vanished
/// and reappeared with an empty screen and no explanation reads as lost work, so
/// every involuntary stop and every restart is stated where it happened. The
/// wording names what an operator sees rather than the machinery underneath.
fn executor_lost_notice(machine: Option<&str>) -> String {
    let running = match machine {
        Some(machine) => format!("The executor running this terminal ({machine})"),
        None => "The executor running this terminal".to_string(),
    };
    format!(
        "\r\n{running} went away. Cairn will start the terminal again when an executor takes the work back up.\r\n"
    )
}

fn terminal_restarted_notice(machine: Option<&str>, rehomed_from: Option<&str>) -> String {
    let mut notice = match machine {
        Some(machine) => format!("\r\nCairn started this terminal again, on {machine}."),
        None => "\r\nCairn started this terminal again.".to_string(),
    };
    if let Some(from) = rehomed_from {
        notice.push_str(&format!(
            " Its environment moved here from {from} to stay on the executor it was created for; uncommitted files and installed packages there did not move."
        ));
    }
    notice.push_str("\r\n");
    notice
}

const RESTART_DID_NOT_HOLD_NOTICE: &str = "\r\nThis terminal stopped again right after \
Cairn started it, so it has been left stopped.\r\n";

/// Whether an exited terminal is one to start again rather than finalize.
///
/// Only an involuntary death qualifies: a terminal that ran its command and
/// exited is finished, and starting it again would be Cairn inventing work
/// nobody asked for. The single exception among involuntary deaths is a restart
/// that did not hold — a terminal that died again before its restart settled has
/// shown it cannot stay up, and starting it a third time would only loop, so it
/// stays stopped and says so where it stopped.
fn terminal_should_recover(
    pty_state: &cairn_core_base::services::PtyState,
    executor_lost: bool,
    terminal_uri: &str,
) -> bool {
    executor_lost && !pty_state.terminal_restart_unsettled(terminal_uri)
}

/// What this delivery of a terminal's exit does with the terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExitDisposition {
    /// Hand it to recovery and say so. The environment stays held, because the
    /// restart recovery is about to make starts a terminal inside it.
    Recover,
    /// Do nothing at all. Another delivery of this same death already answered
    /// it, or the answer could not be written down — either way this delivery
    /// must not speak and must not release.
    LeaveAlone,
    /// Finish it. This is the only disposition that releases the environment.
    Finalize,
}

/// What a delivery of a terminal's exit does, from whether this terminal is one
/// recovery answers and what fencing it into recovery found.
///
/// Split out from the handler because the cases that matter most are the ones
/// hardest to reach from a test: a death delivered twice, and a database that
/// would not take the fence. Both must resolve to doing nothing. Treating
/// either as "recovery declined" would finalize the terminal and release the
/// environment a pending restart still needs — and an environment given back to
/// the pool cannot be reclaimed by a restart that was already in flight.
fn exit_disposition(
    should_recover: bool,
    fence: Option<DbResult<crate::terminal_host::TerminalRecovery>>,
) -> ExitDisposition {
    use crate::terminal_host::TerminalRecovery;
    // Not a death recovery answers: an ordinary exit, or a restart that did not
    // hold. Either way this terminal is over.
    let Some(fence) = fence else {
        return ExitDisposition::Finalize;
    };
    if !should_recover {
        return ExitDisposition::Finalize;
    }
    match fence {
        Ok(TerminalRecovery::Fenced) => ExitDisposition::Recover,
        Ok(TerminalRecovery::AlreadyRecovering) => ExitDisposition::LeaveAlone,
        Ok(TerminalRecovery::NotRecoverable) => ExitDisposition::Finalize,
        // Fail closed. A terminal left holding its environment can still be
        // recovered later; one whose environment was released on a transient
        // error cannot be given it back.
        Err(_) => ExitDisposition::LeaveAlone,
    }
}

/// Record that this terminal was started again, and say so where it happened.
/// The record is what bounds the next recovery: a terminal that dies again
/// before this restart settles is left stopped rather than started once more.
fn note_terminal_restart(
    orch: &Orchestrator,
    terminal_uri: &str,
    session_id: &str,
    rehomed_from: Option<&str>,
) {
    orch.pty_state.note_terminal_restart(terminal_uri);
    let notice = terminal_restarted_notice(
        terminal_machine_name(orch, session_id).as_deref(),
        rehomed_from,
    );
    announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        session_id,
        &notice,
    );
}

/// The `job_terminals` predicate (binding `?1`) that selects an owner's rows,
/// with the value it binds.
fn owner_row_scope(owner: &TerminalOwner) -> (&'static str, &str) {
    match owner {
        TerminalOwner::Job { job_id } => ("job_id = ?1", job_id.as_str()),
        TerminalOwner::Project { project_id } => {
            ("project_id = ?1 AND job_id IS NULL", project_id.as_str())
        }
    }
}

/// The one writer that settles a terminal Cairn lost: a refused recovery
/// restart, a recovery window that elapsed, a fence that can never match again,
/// and a `restart: never` terminal whose process is gone all end here, and the
/// exit wake its subscriber is owed is delivered.
///
/// The reason goes on the row, so a read of the terminal, its exit wake, and a
/// `waitFor` on its exit all carry it. The run clock stays where the loss
/// stopped it (`exited_at` keeps an earlier exit, then takes `lost_at` before
/// now), and the row's residency binding is cleared, since no restart will
/// start anything into it. Nothing is released here: whatever environment the
/// terminal was bound to belongs to its owner.
///
/// The write is confined to `expected_row`, the row the caller read, so a pass
/// cannot settle the replacement a concurrent restart minted under the same
/// slug. That row is settled while recovery still owns it: live, or exited by
/// the ordinary finalizer (which leaves the binding) and still bound to its
/// fence. Settling clears the binding, so a settled row is never selected or
/// rewritten again, and an exited row nobody binds keeps the reason it ended
/// with. `output_tail` keeps a live transcript's last output on the row.
///
/// Returns whether this call settled the row.
async fn settle_terminal_as_lost(
    orch: &Orchestrator,
    owner: &TerminalOwner,
    slug: &str,
    terminal_uri: &str,
    reason: &str,
    expected_row: &str,
    output_tail: Option<String>,
) -> Result<bool, String> {
    let owner = owner.clone();
    let slug = slug.to_string();
    let reason = reason.to_string();
    let expected_row = expected_row.to_string();
    let settled = orch
        .db
        .local
        .write(|conn| {
            let owner = owner.clone();
            let slug = slug.clone();
            let reason = reason.clone();
            let expected_row = expected_row.clone();
            let output_tail = output_tail.clone();
            Box::pin(async move {
                let (scope, scope_id) = owner_row_scope(&owner);
                let now = chrono::Utc::now().timestamp();
                Ok(conn
                    .execute(
                        format!(
                            "UPDATE job_terminals
                             SET status = 'exited', exited_at = COALESCE(exited_at, lost_at, ?4),
                                 exit_reason = ?3, output_tail = COALESCE(?6, output_tail),
                                 residency_holder = NULL, residency_incarnation_id = NULL,
                                 cell_epoch = NULL, process_generation = NULL
                             WHERE {scope} AND slug = ?2 AND id = ?5
                               AND (status IN ('running', 'recovering')
                                    OR (status = 'exited' AND residency_holder IS NOT NULL))"
                        ),
                        params![
                            scope_id,
                            slug.as_str(),
                            reason.as_str(),
                            now,
                            expected_row.as_str(),
                            output_tail.as_deref()
                        ],
                    )
                    .await?
                    > 0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if settled {
        finalize_lost_capture(orch, &expected_row, &reason).await;
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "job_terminals", "action": "update"}),
        );
    }
    reconcile_terminal_exit_wake(orch, terminal_uri).await?;
    Ok(settled)
}

/// Finalize the capture of a terminal Cairn settled as lost. No exit arrived
/// through its live stream, so the capture is recorded as incomplete; what was
/// delivered before the loss stays readable. A capture the ordinary finalizer
/// already ended is left as it is.
async fn finalize_lost_capture(orch: &Orchestrator, terminal_id: &str, reason: &str) {
    let end = cairn_core_base::execution_outputs::CaptureEnd {
        exit_code: None,
        exit_reason: Some(reason.to_string()),
        summary: None,
    };
    if let Err(error) = cairn_core_base::execution_outputs::finalize_terminal(
        &orch.db.local,
        &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        terminal_id,
        None,
        end,
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        tracing::warn!(%terminal_id, %error, "could not finalize a lost terminal's capture");
    }
}

/// Settle the recovering terminal row `terminal_id` as lost, for `reason`.
/// The lifecycle reconciler knows a row, not an owner, so this resolves the
/// owner, slug and URI the settlement writer is keyed on.
pub(crate) async fn settle_recovering_terminal(
    orch: &Orchestrator,
    terminal_id: &str,
    reason: &str,
) -> Result<bool, String> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, project_id, slug FROM job_terminals
             WHERE id = ?1 AND status = 'recovering'",
            params![terminal_id.to_string()],
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id, slug)) = row else {
        return Ok(false);
    };
    let (owner, resource) = match (job_id, project_id) {
        (Some(job_id), _) => (
            TerminalOwner::Job {
                job_id: job_id.clone(),
            },
            terminal_resource_for_job(&orch.db.local, &job_id, slug.clone()).await,
        ),
        (None, Some(project_id)) => (
            TerminalOwner::Project {
                project_id: project_id.clone(),
            },
            terminal_resource_for_project(&orch.db.local, &project_id, slug.clone()).await,
        ),
        (None, None) => return Err("terminal row names neither a job nor a project".into()),
    };
    // An owner that no longer resolves still has a row that must stop claiming
    // to recover; it settles with no URI to route a wake to.
    let uri = resource
        .map(|resource| resource.to_uri())
        .unwrap_or_default();
    settle_terminal_as_lost(orch, &owner, &slug, &uri, reason, terminal_id, None).await
}

/// Restart every terminal an execution environment still owes a shell, which is
/// what durable recovery asks for after an executor generation is lost.
///
/// One terminal that cannot be answered never stops its siblings: each is
/// restarted, re-adopted or settled on its own, and the first failure is
/// reported once all have been tried. `window_elapsed` says whether the
/// owner-recovery window has closed, which is when a terminal whose environment
/// no executor holds may be given a fresh one.
pub async fn restart_residency_terminals(
    orch: &Orchestrator,
    fence: ResidencyFence,
    window_elapsed: bool,
) -> Result<String, String> {
    let residency_holder = fence.holder.storage_key().clone();
    let restartable_processes: std::collections::HashSet<String> = orch
        .fleet
        .snapshot()
        .cells
        .into_iter()
        .filter(|cell| {
            cell.residency
                .as_ref()
                .is_some_and(|residency| residency.holder == fence.holder)
        })
        .flat_map(|cell| cell.occupancy.processes.into_iter())
        .filter_map(|(key, process)| match process.status {
            ResidentProcessStatus::Starting | ResidentProcessStatus::Running { .. } => Some(key),
            ResidentProcessStatus::Exited {
                restartable: true,
                executor_lost: true,
                ..
            } => Some(key),
            _ => None,
        })
        .collect();
    let slugs = terminal_slugs_for_lease(&orch.db.local, &fence, &restartable_processes).await?;
    if slugs.is_empty() {
        return Err(format!(
            "No terminal row is bound to lease {residency_holder}"
        ));
    }
    let mut sessions = Vec::with_capacity(slugs.len());
    let mut first_error = None;
    for slug in slugs {
        match restart_terminal_process(orch, fence.clone(), &slug, window_elapsed).await {
            Ok(Some(session)) => sessions.push(session),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%slug, %error, "terminal recovery could not answer one terminal; its siblings continue");
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(sessions.join(",")),
    }
}

async fn terminal_slugs_for_lease(
    db: &LocalDb,
    fence: &ResidencyFence,
    restartable_processes: &std::collections::HashSet<String>,
) -> Result<Vec<String>, String> {
    let fence = fence.clone();
    let restartable_processes = restartable_processes.clone();
    db.read(|conn| {
        let fence = fence.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT slug, status, session_id FROM job_terminals
                 WHERE residency_holder = ?1 AND residency_incarnation_id = ?2 AND cell_epoch = ?3
                   AND COALESCE(exit_reason,'') NOT LIKE 'issue resolved:%'
                 ORDER BY created_at, slug",
                    (
                        fence.holder.storage_key().as_str(),
                        fence.incarnation_id.as_str(),
                        fence.cell_epoch as i64,
                    ),
                )
                .await?;
            let mut slugs = Vec::new();
            while let Some(row) = rows.next().await? {
                let status = row.text(1)?;
                let session_id = row.text(2)?;
                if status != "closing"
                    && (status == "running"
                        || status == "recovering"
                        || restartable_processes.contains(&session_id))
                {
                    slugs.push(row.text(0)?);
                }
            }
            Ok(slugs)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// The terminal row a recovery restart reads.
struct RecoveryRow {
    id: String,
    job_id: Option<String>,
    project_id: Option<String>,
    slug: String,
    command: String,
    title: Option<String>,
    executor_selector: Option<String>,
    created_by_run_id: Option<String>,
    restart_policy: RestartPolicy,
    session_id: String,
    status: String,
    process_generation: Option<u64>,
}

/// Start a lost terminal again, or, for a `restart: never` terminal, answer
/// its loss without running its command. Returns the session now running the
/// terminal when this call started or re-adopted one.
async fn restart_terminal_process(
    orch: &Orchestrator,
    fence: ResidencyFence,
    slug: &str,
    window_elapsed: bool,
) -> Result<Option<String>, String> {
    let residency_holder = fence.holder.storage_key().clone();
    let incarnation_id = fence.incarnation_id.clone();
    let cell_epoch = fence.cell_epoch;
    let slug = slug.to_string();
    let row = orch
        .db
        .local
        .read(|conn| {
            let residency_holder = residency_holder.clone();
            let slug = slug.clone();
            let incarnation_id = incarnation_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id, project_id, slug, command, title, id, executor_selector,
                                created_by_run_id, restart_policy, session_id, status, process_generation
                 FROM job_terminals
                 WHERE slug = ?2 AND ((residency_holder = ?1 AND residency_incarnation_id = ?3 AND cell_epoch = ?4)
                    OR (status = 'exited'
                        AND ('terminal:' || COALESCE(job_id, project_id)) = ?1))
                 LIMIT 1",
                        (residency_holder.as_str(), slug.as_str(), incarnation_id.as_str(), cell_epoch as i64),
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(format!(
                        "No terminal row is bound to lease {residency_holder}"
                    ))
                })?;
                Ok(RecoveryRow {
                    job_id: row.opt_text(0)?,
                    project_id: row.opt_text(1)?,
                    slug: row.text(2)?,
                    command: row.text(3)?,
                    title: row.opt_text(4)?,
                    id: row.text(5)?,
                    executor_selector: row.opt_text(6)?,
                    created_by_run_id: row.opt_text(7)?,
                    restart_policy: RestartPolicy::from_row(row.opt_text(8)?.as_deref()),
                    session_id: row.text(9)?,
                    status: row.text(10)?,
                    process_generation: row.opt_i64(11)?.map(|generation| generation as u64),
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let terminal_id = row.id.clone();
    let (owner, resource) = terminal_owner_and_resource(
        &orch.db.local,
        row.job_id.as_deref(),
        row.project_id.as_deref(),
        &row.slug,
    )
    .await?;
    // The terminal's own URI is what a restart is recorded against: it outlives
    // the session id a restart replaces, and it is the key its exit wake holds.
    let terminal_uri = resource.to_uri();
    // The executor the terminal was created with is part of it for as long as
    // it lives: a restart places with it, and the row it re-mints keeps it.
    let selector = match cairn_core::internal::fleet::residency::resident_selector_from_row(
        row.executor_selector.as_deref(),
    ) {
        Ok(selector) => selector,
        Err(error) => {
            let reason = format!(
                    "recovery refused: terminal `{slug}` was not started again because {error}. Nothing was started."
                );
            settle_terminal_as_lost(
                orch,
                &owner,
                &slug,
                &terminal_uri,
                &reason,
                &terminal_id,
                None,
            )
            .await?;
            return Err(reason);
        }
    };
    let mut target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .map_err(|error| error.to_string())?;
    target.selector = selector;
    target.created_by_run_id = row.created_by_run_id.clone();
    target.replaces = Some(terminal_id.clone());
    target.restart_policy = row.restart_policy;
    // This is the fenced recovery of the row that already owns the slug, not a
    // competing create. New terminal creation performs the live-slug admission
    // check before it reaches this path.
    // Carrying the title forward is what keeps a restart honest: the re-inserted
    // row must make the same statement about itself as the one it replaces, or
    // the next recovery reclassifies an operator's terminal as a one-shot.
    let title = row.title.clone();
    // A shell-input terminal's command was typed into a shell the operator owns,
    // so a restart hands them a fresh prompt instead of replaying it; a
    // lifetime-process terminal *is* its command and restarts as that command.
    let command = match TerminalCommandMode::for_persisted_row(title.as_deref()) {
        TerminalCommandMode::ShellInput => String::new(),
        TerminalCommandMode::LifetimeProcess => row.command.clone(),
    };
    let cell = orch.fleet.snapshot().cells.into_iter().find(|cell| {
        cell.cell_epoch == fence.cell_epoch
            && cell.residency.as_ref().is_some_and(|residency| {
                residency.holder == fence.holder && residency.incarnation_id == fence.incarnation_id
            })
    });
    let Some(cell) = cell else {
        if !window_elapsed {
            return Err(
                "terminal lease fence is stale while its executor may still reclaim it".into(),
            );
        }
        // Acquiring a fresh environment would run the command again, which a
        // `restart: never` terminal forbids; nothing is left running to adopt.
        if !terminal_restarts_on_loss(row.restart_policy) {
            let reason = not_restarted_by_policy_reason(
                "no executor took its environment back up within the owner-recovery window",
            );
            settle_terminal_as_lost(
                orch,
                &owner,
                &slug,
                &terminal_uri,
                &reason,
                &terminal_id,
                None,
            )
            .await?;
            return Ok(None);
        }
        // The row keeps its binding until the replacement's insert removes it
        // by id (`target.replaces`), so a terminal whose re-materialisation
        // fails before that is still recovery's on the next pass, and a
        // sibling on the same fence is still found by it.
        // The environment is acquired again, by the rule the create used: on a
        // machine its selector accepts, or not at all. A terminal that cannot
        // come back where it was created to run ends here with the refusal as
        // its reason, rather than starting somewhere else or ending without
        // saying why.
        let (target, landing) = match materialize_terminal_lease(orch, target).await {
            Ok(placed) => placed,
            Err(refusal) => {
                settle_terminal_as_lost(
                    orch,
                    &owner,
                    &slug,
                    &terminal_uri,
                    &format!("recovery refused: {refusal}"),
                    &terminal_id,
                    None,
                )
                .await?;
                return Err(refusal);
            }
        };
        let session_id = restart_spawn_or_settle(
            orch,
            &owner,
            &slug,
            &terminal_uri,
            &terminal_id,
            spawn_terminal_session(
                orch,
                resource,
                target,
                command,
                None,
                title,
                None,
                ResidentPtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .await,
        )
        .await?;
        note_terminal_restart(
            orch,
            &terminal_uri,
            &session_id,
            landing.rehomed_from.as_deref(),
        );
        return Ok(Some(session_id));
    };
    let lease = cell
        .residency
        .as_ref()
        .ok_or("terminal lease has no lifetime state")?;
    if lease.phase == cairn_common::executor_protocol::ResidencyPhase::AwaitingReclaim {
        let reclaimed = orch
            .fleet
            .operate_residency(
                orch,
                ResidencyOperation::Reclaim {
                    fence: fence.clone(),
                },
            )
            .await;
        if !matches!(reclaimed, ResidencyResult::State { .. }) {
            return Err(format!("failed to reclaim terminal lease: {reclaimed:?}"));
        }
    }
    target.cwd = cell.path;
    target.lease = Some(fence.clone());
    let answer = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::Renew {
                fence: fence.clone(),
            },
        )
        .await;
    let observed_here = orch
        .pty_state
        .sessions
        .lock()
        .map(|sessions| sessions.contains_key(&row.session_id))
        .unwrap_or(false);
    match judge_surviving_process(&answer, &row.session_id, row.process_generation) {
        SurvivingProcess::Alive { .. } if observed_here => return Ok(None),
        SurvivingProcess::Alive { generation } => {
            return readopt_terminal_process(orch, resource, target, fence, &row, generation).await;
        }
        SurvivingProcess::Unknown => {
            tracing::info!(
                terminal = %terminal_uri, result = ?answer,
                "terminal executor did not say whether its process survives; asking again next pass"
            );
            return Ok(None);
        }
        SurvivingProcess::Gone => {}
    }
    if !terminal_restarts_on_loss(row.restart_policy) {
        return recover_without_restart(orch, &row, &owner, &terminal_uri, observed_here).await;
    }
    // Reconnecting to (or reclaiming) an existing lease can find a checkout the
    // bookmark advanced past while the executor was disconnected. Refresh to the
    // current tip before spawning so the terminal never reports running against
    // stale source. Project/user terminals (no branch) run in the live checkout and
    // skip the gate.
    if let Some(tip) = resolve_job_terminal_tip(orch, &target).await? {
        ensure_terminal_checkout_current(orch, &fence, &tip).await?;
    }
    target.lease = Some(fence);
    let session_id = restart_spawn_or_settle(
        orch,
        &owner,
        &slug,
        &terminal_uri,
        &terminal_id,
        spawn_terminal_session(
            orch,
            resource,
            target,
            command,
            None,
            title,
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await,
    )
    .await?;
    note_terminal_restart(orch, &terminal_uri, &session_id, None);
    Ok(Some(session_id))
}

/// What the executor holding a terminal's environment says,
/// asked under the terminal's own fence, about the terminal's process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SurvivingProcess {
    /// Still running, at this generation: re-adopt it.
    Alive { generation: u64 },
    /// Gone: the cell no longer runs it, or the fence can never match again.
    Gone,
    /// The executor did not answer in a way that says either.
    Unknown,
}

fn judge_surviving_process(
    answer: &ResidencyResult,
    session_id: &str,
    process_generation: Option<u64>,
) -> SurvivingProcess {
    match answer {
        ResidencyResult::State { cell } => match cell.occupancy.processes.get(session_id) {
            Some(process)
                if matches!(
                    process.status,
                    ResidentProcessStatus::Starting | ResidentProcessStatus::Running { .. }
                ) && process_generation.is_none_or(|bound| bound == process.generation) =>
            {
                SurvivingProcess::Alive {
                    generation: process.generation,
                }
            }
            Some(process)
                if process_generation.is_some_and(|bound| bound != process.generation) =>
            {
                // A different generation is not permission to start beside a
                // process still occupying this terminal's key.
                SurvivingProcess::Unknown
            }
            _ => SurvivingProcess::Gone,
        },
        ResidencyResult::Failed {
            kind:
                cairn_common::executor_protocol::ResidencyFailureKind::StaleEpoch
                | cairn_common::executor_protocol::ResidencyFailureKind::NotFound,
            ..
        } => SurvivingProcess::Gone,
        _ => SurvivingProcess::Unknown,
    }
}

/// Settle a `restart: never` terminal after the fenced probe proved it gone.
/// Keep its last output through the one settlement writer.
async fn recover_without_restart(
    orch: &Orchestrator,
    row: &RecoveryRow,
    owner: &TerminalOwner,
    terminal_uri: &str,
    observed_here: bool,
) -> Result<Option<String>, String> {
    let cause = if row.status == "recovering" && !observed_here {
        "the runner restarted"
    } else {
        "its executor went away"
    };
    let reason = not_restarted_by_policy_reason(cause);
    if observed_here && row.status == "running" {
        // A live transcript: the ordinary finalizer keeps its tail and
        // says in it where and why the terminal stopped.
        settle_lost_terminal(orch, &row.session_id, None, &reason).await?;
    } else {
        settle_terminal_as_lost(orch, owner, &row.slug, terminal_uri, &reason, &row.id, None)
            .await?;
    }
    Ok(None)
}

/// Re-adoption restores everything the runner holds for the process except its
/// callback relay. Every resident is relayed, colocated ones included, and
/// relay contexts are not persisted, so a re-adopted process keeps running but
/// its Cairn calls are refused until it is started again (cairn/5689 persists
/// them).
const READOPTED_NOTICE: &str =
    "\r\nCairn lost sight of this terminal and found its process still running, \
so it took it back up as it was. It was not started again. Cairn commands \
run inside it are refused until it is started again, because its callback relay did not \
survive the runner restart (cairn/5689).\r\n";

/// Take back a terminal whose process its executor kept
/// running while this runner could not observe it: the row returns to
/// `running` under the same session, and the runner-side session, heartbeat
/// and event handler a spawn would install are installed for the process that
/// is already there. Nothing is started and nothing is stopped.
async fn readopt_terminal_process(
    orch: &Orchestrator,
    resource: CairnResource,
    target: TerminalResourceTarget,
    fence: ResidencyFence,
    row: &RecoveryRow,
    generation: u64,
) -> Result<Option<String>, String> {
    let session_id = row.session_id.clone();
    let readopted = orch
        .db
        .local
        .execute(
            "UPDATE job_terminals
             SET status = 'running', lost_at = NULL, process_generation = ?3
             WHERE id = ?1 AND session_id = ?2 AND status = 'recovering'",
            params![row.id.clone(), session_id.clone(), generation as i64],
        )
        .await
        .map_err(|error| error.to_string())?;
    if readopted == 0 {
        return Ok(None);
    }
    // The same terminal continues, so its capture does too, with the gap the
    // runner's absence may have left stated on the record.
    let output_id = match cairn_core_base::execution_outputs::load_for_terminal(
        &orch.db.local,
        &row.id,
    )
    .await
    {
        Ok(Some(record)) => {
            if let Err(error) = cairn_core_base::execution_outputs::note_gap(
                &orch.db.local,
                &record.id,
                cairn_core_base::execution_outputs::READOPT_GAP_NOTE,
            )
            .await
            {
                tracing::warn!(%session_id, %error, "could not note a re-adopted terminal's capture gap");
            }
            Some(record.id)
        }
        Ok(None) => {
            let capture = new_capture(&resource, &target);
            match cairn_core_base::execution_outputs::attach_with_roots(
                &orch.db.local,
                &row.id,
                &capture,
                cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            )
            .await
            {
                Ok(output_id) => {
                    if let Some(job_id) = target.job_id.as_deref() {
                        cairn_core_base::execution_outputs::adopt_legacy_capture(
                            &orch.db.local,
                            &cairn_core_base::execution_outputs::CaptureRoots::configured(
                                &orch.config_dir,
                            ),
                            &cairn_core::scratch::legacy_terminal_log_path(job_id, &target.slug),
                            &output_id,
                        )
                        .await;
                    }
                    Some(output_id)
                }
                Err(error) => {
                    tracing::warn!(%session_id, %error, "could not attach a capture to a re-adopted terminal");
                    None
                }
            }
        }
        Err(error) => {
            tracing::warn!(%session_id, %error, "could not load a re-adopted terminal's capture");
            None
        }
    };
    let output_log = match output_id.as_deref() {
        Some(id) => {
            cairn_core_base::execution_outputs::TerminalLog::open_registered(
                orch.output_access(),
                id,
                orch.services.emitter.clone(),
            )
            .await
        }
        None => None,
    };
    ensure_lifetime_subscription(orch);
    let parts = TerminalSessionParts::new(&target, &fence, &session_id, generation, output_log);
    insert_terminal_session(orch, &session_id, &parts)?;
    spawn_terminal_heartbeat(orch, &session_id, &fence);
    install_terminal_event_handler(
        orch,
        &resource,
        &target,
        &session_id,
        &fence,
        &parts,
        &row.command,
        cairn_core_base::execution_outputs::StreamLedger::mid_stream(),
    )
    .await?;
    announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        &session_id,
        READOPTED_NOTICE,
    );
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": "update"}),
    );
    Ok(Some(session_id))
}

/// A recovery restart's spawn either started the terminal again or ended it.
///
/// A failed spawn is not retried. Its environment is reachable, so what failed
/// was the start itself, and starting it again every reconcile tick would only
/// loop; it is settled instead, which is what delivers the exit wake its
/// subscriber is still waiting on. Failures before the spawn that recovery may
/// still outlast (a stale fence, a reclaim, a checkout refresh) never reach here
/// and leave the row `recovering` for the next tick.
///
/// The spawn may have failed before or after its insert replaced
/// `replaced_row`, so the row to settle is `replaced_row` while it still holds
/// the slug, and otherwise the replacement the failed spawn left behind.
async fn restart_spawn_or_settle(
    orch: &Orchestrator,
    owner: &TerminalOwner,
    slug: &str,
    terminal_uri: &str,
    replaced_row: &str,
    spawned: Result<String, String>,
) -> Result<String, String> {
    let error = match spawned {
        Ok(session_id) => return Ok(session_id),
        Err(error) => error,
    };
    let reason =
        format!("Cairn could not start this terminal again after its executor was lost ({error})");
    let settle = |row: String| {
        let reason = reason.clone();
        async move {
            settle_terminal_as_lost(orch, owner, slug, terminal_uri, &reason, &row, None).await
        }
    };
    let settled = match settle(replaced_row.to_string()).await {
        Ok(false) => match failed_replacement_row(orch, owner, slug, replaced_row).await {
            Ok(Some(row)) => settle(row).await,
            Ok(None) => Ok(false),
            Err(error) => Err(error),
        },
        other => other,
    };
    if let Err(settle_error) = settled {
        tracing::warn!(%terminal_uri, %settle_error, "could not settle a terminal recovery failed to restart");
    }
    Err(error)
}

/// The replacement row a failed recovery restart of `replaced_row` left holding
/// `slug`, if it left one.
///
/// The unique `(scope, slug)` index leaves one row to look at. It is the failed
/// restart's own when it is not the row the restart replaced and its session is
/// not live: the spawn's rollback removed that session, while any other restart
/// registers its session before inserting its row, so a replacement still
/// starting or running is never taken for it.
async fn failed_replacement_row(
    orch: &Orchestrator,
    owner: &TerminalOwner,
    slug: &str,
    replaced_row: &str,
) -> Result<Option<String>, String> {
    let owner = owner.clone();
    let slug = slug.to_string();
    let replaced_row = replaced_row.to_string();
    let holder = orch
        .db
        .local
        .read(|conn| {
            let owner = owner.clone();
            let slug = slug.clone();
            let replaced_row = replaced_row.clone();
            Box::pin(async move {
                let (scope, scope_id) = owner_row_scope(&owner);
                let mut rows = conn
                    .query(
                        format!(
                            "SELECT id, session_id FROM job_terminals
                              WHERE {scope} AND slug = ?2 AND id != ?3
                              LIMIT 1"
                        ),
                        (scope_id, slug.as_str(), replaced_row.as_str()),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((id, session_id)) = holder else {
        return Ok(None);
    };
    let live = orch
        .pty_state
        .sessions
        .lock()
        .map(|sessions| sessions.contains_key(&session_id))
        .unwrap_or(true);
    Ok((!live).then_some(id))
}

pub(crate) async fn release_terminal_by_session(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<(), String> {
    let binding = terminal_binding_by_session(orch, session_id, BindingPurpose::Release).await?;
    release_terminal_process(orch, &binding).await?;
    if let Ok(mut sessions) = orch.pty_state.sessions.lock() {
        sessions.remove(session_id);
    }
    if let Ok(mut handlers) = orch.pty_state.lifetime_handlers.lock() {
        handlers.remove(&(
            binding.fence.holder.storage_key().clone(),
            binding.process_key.clone(),
        ));
    }
    Ok(())
}

// Job teardown owns the shared home used by terminals, batches, and REPLs.
fn terminal_owns_residency_lifetime(holder: &ResidencyHolder) -> bool {
    matches!(holder, ResidencyHolder::ProjectTerminals { .. })
}

async fn release_terminal_process(
    orch: &Orchestrator,
    binding: &cairn_core_base::services::LeaseTerminalBinding,
) -> Result<(), String> {
    let stop = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::StopProcess {
                fence: binding.fence.clone(),
                process_key: binding.process_key.clone(),
            },
        )
        .await;
    let cell = match stop {
        ResidencyResult::State { cell } => cell,
        ResidencyResult::Failed { diagnostic, .. } => {
            return Err(format!(
                "Failed to stop terminal before release: {diagnostic}"
            ));
        }
        other => orch
            .fleet
            .snapshot()
            .cells
            .into_iter()
            .find(|cell| {
                cell.cell_epoch == binding.fence.cell_epoch
                    && cell.residency.as_ref().is_some_and(|residency| {
                        residency.holder == binding.fence.holder
                            && residency.incarnation_id == binding.fence.incarnation_id
                    })
            })
            .ok_or_else(|| format!("Failed to stop terminal before release: {other:?}"))?,
    };
    // The stop may certify death before its exit record is persisted.
    // Keep the close pending until that record permits releasing the home.
    if cell
        .occupancy
        .live_processes()
        .any(|(key, _)| key == &binding.process_key)
    {
        return Err("Terminal exit is still being recorded; close will be retried".into());
    }
    // Only terminal-owned homes return to the pool when their last process stops.
    let release_group = terminal_owns_residency_lifetime(&binding.fence.holder)
        && cell.residency.is_some()
        && cell.occupancy.live_processes().next().is_none();
    if release_group {
        let release = orch
            .fleet
            .operate_residency(
                orch,
                ResidencyOperation::Release {
                    fence: binding.fence.clone(),
                },
            )
            .await;
        if !matches!(release, ResidencyResult::Released { .. }) {
            return Err(format!("Failed to release terminal lease: {release:?}"));
        }
    }
    Ok(())
}

pub(crate) async fn terminal_resource_for_cwd(
    db: &LocalDb,
    cwd: &str,
    slug: String,
) -> Result<CairnResource, String> {
    let cwd = cwd.to_string();
    let match_row = db
        .read(|conn| {
            let cwd = cwd.clone();
            Box::pin(async move {
                let mut projects = conn
                    .query(
                        "SELECT id FROM projects
                         WHERE ?1 = repo_path OR ?1 LIKE repo_path || '/%'
                         ORDER BY length(repo_path) DESC LIMIT 1",
                        (cwd.as_str(),),
                    )
                    .await?;
                projects.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if let Some(project_id) = match_row {
        terminal_resource_for_project(db, &project_id, slug).await
    } else {
        Err(format!(
            "Terminal cwd is not inside an explicit managed project: {cwd}"
        ))
    }
}

pub(crate) async fn resize_terminal_by_session(
    orch: &Orchestrator,
    session_id: &str,
    cols: u16,
    rows: u16,
) -> Result<(), String> {
    let binding = terminal_binding_by_session(orch, session_id, BindingPurpose::Operate).await?;
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::ResizePty {
                fence: binding.fence,
                process_key: binding.process_key,
                process_generation: binding.process_generation,
                size: ResidentPtySize {
                    rows,
                    cols,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            },
        )
        .await;
    if matches!(result, ResidencyResult::State { .. }) {
        Ok(())
    } else {
        Err(format!("Failed to resize terminal: {result:?}"))
    }
}

fn terminal_binding_from_cells(
    cells: &[cairn_common::executor_protocol::PersistentCellState],
    residency_holder: &str,
    incarnation_id: &str,
    cell_epoch: u64,
    slug: Option<&str>,
    process_generation: Option<u64>,
) -> Option<cairn_core_base::services::LeaseTerminalBinding> {
    cells.iter().find_map(|cell| {
        if cell.cell_epoch != cell_epoch {
            return None;
        }
        let residency = cell.residency.as_ref()?;
        if residency.holder.storage_key() != residency_holder
            || residency.incarnation_id != incarnation_id
        {
            return None;
        }
        // A resident process says which terminal it is, so a slug resolves
        // against the terminals in this cell rather than against every process
        // in it. The unique-match fallback below is for a row recorded before
        // its slug was known, and it now only ever considers terminals.
        let terminals = || {
            cell.occupancy
                .processes
                .iter()
                .filter(|(_, process)| matches!(process.kind, ResidentProcessKind::Terminal { .. }))
        };
        let process_key = slug
            .and_then(|slug| {
                terminals()
                    .find(|(key, process)| {
                        key.as_str() == slug
                            || matches!(
                                &process.kind,
                                ResidentProcessKind::Terminal { slug: process_slug }
                                    if process_slug == slug
                            )
                    })
                    .map(|(key, _)| key.clone())
            })
            .or_else(|| {
                let mut matches = terminals().filter(|(_, process)| {
                    process_generation.is_none_or(|generation| process.generation == generation)
                });
                let (process_key, _) = matches.next()?;
                matches.next().is_none().then(|| process_key.clone())
            })?;
        let process_generation = cell.occupancy.processes.get(&process_key)?.generation;
        Some(cairn_core_base::services::LeaseTerminalBinding {
            fence: ResidencyFence {
                holder: residency.holder.clone(),
                incarnation_id: residency.incarnation_id.clone(),
                cell_epoch: cell.cell_epoch,
            },
            process_key,
            process_generation,
        })
    })
}

/// Why a terminal session has no executor process to act on. Each variant's
/// text tells the caller what to do next; none of them is a storage failure.
#[derive(Debug)]
pub(crate) enum TerminalBindingError {
    /// The terminal has ended: its row has exited, is being removed, or is gone.
    /// The agent's move is to create it again, not to reason about what it lost.
    Ended {
        session_id: String,
        exited_at: Option<i64>,
    },
    /// The terminal still owes a process, but no advertised environment holds
    /// it right now (its executor is away, or recovery has not reclaimed it).
    Unreachable {
        session_id: String,
    },
    /// The terminal is being removed. Its slug stays taken until the removal
    /// completes, so creating it again would be refused until then.
    Closing {
        session_id: String,
    },
    Other(String),
}

impl std::fmt::Display for TerminalBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ended {
                session_id,
                exited_at,
            } => {
                let when = exited_at
                    .and_then(cairn_core::internal::clock::stamp)
                    .map(|stamp| format!(" (it exited at {stamp})"))
                    .unwrap_or_default();
                write!(
                    f,
                    "Terminal session {session_id} is no longer running{when}; create it again."
                )
            }
            Self::Unreachable { session_id } => write!(
                f,
                "Terminal session {session_id} is not reachable right now; retry, or create it again."
            ),
            Self::Closing { session_id } => write!(
                f,
                "Terminal session {session_id} is being removed; its slug frees once the removal completes."
            ),
            Self::Other(message) => f.write_str(message),
        }
    }
}

impl From<TerminalBindingError> for String {
    fn from(error: TerminalBindingError) -> Self {
        error.to_string()
    }
}

/// What a binding lookup is for, which decides the durable states that still
/// count as owning a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindingPurpose {
    /// Acting on the process (input, resize, stop): only a `running` terminal.
    Operate,
    /// Releasing it: a `closing` row keeps its process and fence until the
    /// release succeeds, and the release is exactly what it is waiting for.
    Release,
}

async fn persisted_terminal_binding_by_session(
    orch: &Orchestrator,
    session_id: &str,
    purpose: BindingPurpose,
) -> Result<cairn_core_base::services::LeaseTerminalBinding, TerminalBindingError> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT slug, residency_holder, residency_incarnation_id, cell_epoch,
                    process_generation, status, exited_at
             FROM job_terminals
             WHERE session_id = ?1
             LIMIT 1",
            params![session_id.to_string()],
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_i64(3)?.map(|value| value as u64),
                    row.opt_i64(4)?.map(|value| value as u64),
                    row.text(5)?,
                    row.opt_i64(6)?,
                ))
            },
        )
        .await
        .map_err(|error| TerminalBindingError::Other(error.to_string()))?;
    let ended = |exited_at| TerminalBindingError::Ended {
        session_id: session_id.to_string(),
        exited_at,
    };
    let Some((
        slug,
        residency_holder,
        incarnation_id,
        cell_epoch,
        process_generation,
        status,
        exited_at,
    )) = row
    else {
        return Err(ended(None));
    };
    match (status.as_str(), purpose) {
        ("running", _) | ("closing", BindingPurpose::Release) => {}
        ("closing", BindingPurpose::Operate) => {
            return Err(TerminalBindingError::Closing {
                session_id: session_id.to_string(),
            })
        }
        ("recovering", _) => {
            return Err(TerminalBindingError::Unreachable {
                session_id: session_id.to_string(),
            })
        }
        _ => return Err(ended(exited_at)),
    }
    // A terminal whose binding is gone reads as an ordinary ended session.
    let (Some(residency_holder), Some(incarnation_id), Some(cell_epoch)) =
        (residency_holder, incarnation_id, cell_epoch)
    else {
        return Err(ended(exited_at));
    };
    terminal_binding_from_cells(
        &orch.fleet.snapshot().cells,
        &residency_holder,
        &incarnation_id,
        cell_epoch,
        slug.as_deref(),
        process_generation,
    )
    .ok_or_else(|| TerminalBindingError::Unreachable {
        session_id: session_id.to_string(),
    })
}

async fn terminal_binding_by_session(
    orch: &Orchestrator,
    session_id: &str,
    purpose: BindingPurpose,
) -> Result<cairn_core_base::services::LeaseTerminalBinding, TerminalBindingError> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|error| TerminalBindingError::Other(error.to_string()))?
        .get(session_id)
        .cloned();
    if let Some(session) = session {
        return session
            .lock()
            .map_err(|error| TerminalBindingError::Other(error.to_string()))?
            .lease
            .clone()
            .ok_or_else(|| {
                TerminalBindingError::Other(
                    "This terminal has no executor process binding".to_string(),
                )
            });
    }
    persisted_terminal_binding_by_session(orch, session_id, purpose).await
}

/// Record the typed resolution before asking the executor to stop. Keep the
/// row running until the exit event or liveness reconciliation finalizes it.
pub async fn stop_terminal_for_resolution(
    orch: &Orchestrator,
    session_id: &str,
    resolution: cairn_core::transitions::Resolution,
) -> Result<StopOutcome, String> {
    let reason = match resolution {
        cairn_core::transitions::Resolution::Merged => "issue resolved: merged",
        cairn_core::transitions::Resolution::Closed => "issue resolved: closed",
        cairn_core::transitions::Resolution::Done => "issue resolved: done",
    };
    orch.db
        .local
        .execute(
            "UPDATE job_terminals SET exit_reason=?2, restart_policy='never',
             status=CASE WHEN status='recovering' THEN 'running' ELSE status END
         WHERE session_id=?1 AND status IN ('running','recovering')",
            (session_id.to_string(), reason.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    stop_terminal_by_session(orch, session_id).await
}

/// Stop a terminal's process. Stopping one that has already ended is not an
/// error: the caller wanted it not running, and it is not.
pub async fn stop_terminal_by_session(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<StopOutcome, String> {
    let binding = match terminal_binding_by_session(orch, session_id, BindingPurpose::Operate).await
    {
        Ok(binding) => binding,
        Err(TerminalBindingError::Ended { .. }) => return Ok(StopOutcome::AlreadyEnded),
        Err(error) => return Err(error.to_string()),
    };
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::StopProcess {
                fence: binding.fence,
                process_key: binding.process_key,
            },
        )
        .await;
    match result {
        ResidencyResult::State { .. } => Ok(StopOutcome::Stopped),
        ResidencyResult::Failed { diagnostic, .. } => {
            Err(format!("Failed to stop terminal: {diagnostic}"))
        }
        other => Err(format!("Failed to stop terminal: {other:?}")),
    }
}

/// The terminal resource that a slug names beneath a job, for the UI's create
/// path and for restart recovery.
///
/// Resolution is job → canonical home URI → the `terminal/<slug>` beneath it,
/// which is literally the address an agent writes as `cairn:~/terminal/<slug>`.
/// Both owners come out of [`cairn_core_base::jobs::queries::home_uri_for_job`] — an issue
/// node, a sub-agent task, and a thread session alike — so the UI path and the
/// agent path converge on one resource for one terminal instead of two ways of
/// naming it.
///
/// The issue-shaped query this replaced was one more copy of the job-coordinate
/// lookup that `home_uri_for_job` exists to be, and it inner-joined `issues` and
/// `executions`. A thread session job
/// is NULL on both, so it was dropped by the join and reported as "Job not
/// found": the + menu's Terminal (and any restart of an agent-made thread
/// terminal) died there, while the agent's own create — which never ran this
/// query — worked (CAIRN-3841).
pub(crate) async fn terminal_resource_for_job(
    db: &LocalDb,
    job_id: &str,
    slug: String,
) -> Result<CairnResource, String> {
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Job not found: {job_id}"))?;
    let uri = format!("{home}/terminal/{slug}");
    let resource = cairn_uri::parse_uri(&uri)
        .ok_or_else(|| format!("Job {job_id} has no addressable terminal at {uri}"))?;
    // A thread's home URI parses as a `Thread` with a `terminal/<slug>` path;
    // delegation turns it into the node-family resource the rest of the terminal
    // stack answers for. Every other owner is already node-family and passes
    // through untouched.
    cairn_uri::delegate_thread_descendant(resource)
}

/// A terminal row's owner and canonical resource, from the row's own job,
/// project, and slug columns. A job row is owned by its job; a row with no job
/// is its project's.
async fn terminal_owner_and_resource(
    db: &LocalDb,
    job_id: Option<&str>,
    project_id: Option<&str>,
    slug: &str,
) -> Result<(TerminalOwner, CairnResource), String> {
    if let Some(job_id) = job_id {
        return Ok((
            TerminalOwner::Job {
                job_id: job_id.to_string(),
            },
            terminal_resource_for_job(db, job_id, slug.to_string()).await?,
        ));
    }
    let project_id = project_id.ok_or("project terminal row has no project")?;
    Ok((
        TerminalOwner::Project {
            project_id: project_id.to_string(),
        },
        terminal_resource_for_project(db, project_id, slug.to_string()).await?,
    ))
}

pub(crate) async fn terminal_resource_for_project(
    db: &LocalDb,
    project_id: &str,
    slug: String,
) -> Result<CairnResource, String> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let slug = slug.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT key FROM projects WHERE id = ?1 LIMIT 1",
                    (project_id.as_str(),),
                )
                .await?;
            let row = rows.next().await?.ok_or_else(|| {
                cairn_core_base::storage::DbError::Row(format!("Project not found: {project_id}"))
            })?;
            Ok(CairnResource::ProjectTerminal {
                project: row.text(0)?,
                slug,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn create_interactive_terminal_from_resource(
    orch: &Orchestrator,
    resource: CairnResource,
    initial_command: Option<String>,
    title: String,
    shell: Option<String>,
    size: ResidentPtySize,
) -> Result<String, String> {
    let started_at = std::time::Instant::now();
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .map_err(|error| error.to_string())?;
    let resolution_ms = started_at.elapsed().as_millis();
    ensure_terminal_slug_available(&orch.db.local, &target)
        .await
        .map_err(|error| error.to_string())?;
    let lease_started_at = std::time::Instant::now();
    let (target, _) = materialize_terminal_lease(orch, target).await?;
    let lease_ms = lease_started_at.elapsed().as_millis();
    let spawn_started_at = std::time::Instant::now();
    // The title rides into the row's own insert rather than a follow-up update:
    // it is this terminal's durable statement that an operator owns its shell,
    // and recovery reads the command mode back off it. Set afterwards, a host
    // that died mid-spawn would leave a titleless row that recovery re-spawns as
    // a one-shot, replaying the operator's command under `shell -c`.
    let session_id = spawn_terminal_session(
        orch,
        resource,
        target,
        initial_command.unwrap_or_default(),
        None,
        Some(title),
        shell,
        size,
    )
    .await?;
    let spawn_ms = spawn_started_at.elapsed().as_millis();
    let total_ms = started_at.elapsed().as_millis();
    if total_ms >= 2_000 {
        tracing::warn!(
            total_ms,
            resolution_ms,
            lease_ms,
            spawn_ms,
            "interactive terminal creation was slow"
        );
    }
    Ok(session_id)
}

/// Acquire the environment a terminal runs in, on a machine that satisfies the
/// target's selector when it has one (see
/// `fleet::residency::place_for_resident_process` for the rule), and say where
/// it came up. Create and recovery both come through here, so a terminal that
/// comes back is placed exactly as it was first placed.
async fn materialize_terminal_lease(
    orch: &Orchestrator,
    mut target: TerminalResourceTarget,
) -> Result<
    (
        TerminalResourceTarget,
        cairn_core::internal::fleet::residency::ResidentLanding,
    ),
    String,
> {
    let selector = target.selector.clone();
    let selector = selector.as_ref();
    let mut request = terminal_residency_acquisition(orch, &target).await?;
    let holder = request.holder.clone();
    let surface = format!("terminal `{}`", target.slug);
    let rehomed_from = cairn_core::internal::fleet::residency::place_for_resident_process(
        orch,
        &orch.db.local,
        &holder,
        target.job_id.as_deref(),
        selector,
        &surface,
    )
    .await?;
    request.executor = selector.cloned();
    // The freshly resolved bookmark tip lives in the request before the fleet's
    // idempotent route resolution can overwrite initial_base_commit with an
    // existing residency's pinned commit. Capture it now so the gate below
    // refreshes to the true current head, not the pinned identity commit.
    let resolved_tip = request.initial_base_commit.clone();
    // Job terminals run in a managed cell (a resolved job branch); project/user
    // terminals run in the externally owned live checkout (ExistingCheckout), which
    // is at HEAD by definition and needs no residency gate.
    let job_terminal = target.branch.is_some();
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    let ResidencyResult::State { cell } = result else {
        log::warn!("terminal lease acquisition refused: {result:?}");
        // A placement refusal names the machines and what each answered, which
        // is what a create that named a machine needs to act on.
        return Err(
            match cairn_core::internal::fleet::residency::acquisition_refusal_text(&result) {
                Some(reason) => {
                    format!("Could not start {surface}: {reason}. Nothing was started.")
                }
                None => {
                    "Could not start the terminal: its environment did not become available. Retry."
                        .to_string()
                }
            },
        );
    };
    let fence = {
        let residency = cell.residency.as_ref().ok_or_else(|| {
            "Could not start the terminal: its environment did not become available. Retry."
                .to_string()
        })?;
        ResidencyFence {
            holder,
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: cell.cell_epoch,
        }
    };
    // Acquisition rejoins an environment wherever it already is, so the
    // selector is judged once more against the machine it actually came up on.
    // Nothing is released on a mismatch: the environment is the job's, and
    // whatever re-created it there may be using it.
    let machine = cairn_core::internal::fleet::residency::verify_resident_landing(
        orch,
        &fence.holder,
        selector,
        &surface,
    )?;
    let cwd = cell.path;
    if job_terminal {
        // Force the managed checkout to the current bookmark tip before the shell
        // spawns. The executor judges currency against the actual checkout HEAD and
        // is the residency authority, so send unconditionally and let it self-heal a
        // lease whose recorded base lies. Fail closed without spawning a stale
        // terminal, but preserve the shared home for the rest of the job.
        ensure_terminal_checkout_current(orch, &fence, &resolved_tip).await?;
    }
    target.cwd = cwd;
    target.lease = Some(fence);
    Ok((
        target,
        cairn_core::internal::fleet::residency::ResidentLanding {
            machine,
            rehomed_from,
        },
    ))
}

/// Force a job terminal's managed checkout to `tip` before its shell spawns. The
/// fleet pins a reused lease route to its originally declared commit for lease
/// identity, and the executor never re-materializes an idle cell beyond the acquire
/// binding, so without this gate a reconnected or reacquired terminal can run
/// against stale source. The executor is the residency authority (it judges the
/// request against the actual checkout HEAD); any failure propagates so terminal
/// creation aborts before the shell spawns and before a running row is inserted.
async fn ensure_terminal_checkout_current(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    tip: &str,
) -> Result<(), String> {
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::RefreshCheckout {
                fence: fence.clone(),
                base_commit: tip.to_string(),
                require_clean: false,
                hold_for_terminal_command: false,
            },
        )
        .await;
    match result {
        ResidencyResult::State { .. } => Ok(()),
        other => Err(format!(
            "failed to refresh terminal checkout to {tip}: {other:?}"
        )),
    }
}

/// Resolve the current committed tip of a job terminal's managed branch. Returns
/// `None` for project/user terminals (no branch), which run in the live checkout
/// and skip the residency gate.
async fn resolve_job_terminal_tip(
    orch: &Orchestrator,
    target: &TerminalResourceTarget,
) -> Result<Option<String>, String> {
    let Some(branch) = target.branch.as_deref() else {
        return Ok(None);
    };
    resolve_terminal_branch_tip(orch, &target.repo_path, branch)
        .await
        .map(Some)
}

/// Resolve the current committed tip of a terminal's managed branch. One
/// resolution serves the spawn gate and the delivery gate, so the two cannot come
/// to disagree about what "current" means.
async fn resolve_terminal_branch_tip(
    orch: &Orchestrator,
    repo_path: &str,
    branch: &str,
) -> Result<String, String> {
    let branch = branch.to_string();
    let repo_path = repo_path.to_string();
    let jj_binary_path = orch.jj_binary_path.clone();
    let config_dir = orch.config_dir.clone();
    let tip = tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        let store =
            cairn_core_base::jj::project_store_dir(&config_dir, std::path::Path::new(&repo_path));
        cairn_core_base::jj::bookmark_commit(&jj, &store, &branch).ok_or_else(|| {
            format!("agent terminal branch `{branch}` does not resolve to a committed head")
        })
    })
    .await
    .map_err(|error| format!("terminal branch resolution task failed: {error}"))??;
    Ok(tip)
}

/// What a live terminal session needs to be aligned: which terminal it is, and
/// which managed branch (if any) its checkout must follow.
struct TerminalDeliveryTarget {
    slug: String,
    /// `(branch, repo_path)`, absent for a project or user terminal. Such a
    /// terminal runs in the operator's own live checkout, which is not a
    /// Cairn-managed residence and has no logical head to align to — its row
    /// carries no job, so the absence IS the answer rather than a lookup failure.
    managed_branch: Option<(String, String)>,
}

/// Resolve a live session's alignment coordinates from its session id alone.
///
/// Every delivery surface has a session id; only the MCP path also has a resolved
/// resource target. Keying the lookup on the session id is what lets both surfaces
/// share one alignment gate.
async fn terminal_delivery_target(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Option<TerminalDeliveryTarget>> {
    let session_id = session_id.to_string();
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT t.slug, j.branch, p.repo_path
                    FROM job_terminals t
                    LEFT JOIN jobs j ON j.id = t.job_id
                    LEFT JOIN projects p ON p.id = j.project_id
                    WHERE t.session_id = ?1
                    LIMIT 1
                    ",
                    params![session_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let slug = row.text(0)?;
            let managed_branch = match (row.opt_text(1)?, row.opt_text(2)?) {
                (Some(branch), Some(repo_path)) => Some((branch, repo_path)),
                _ => None,
            };
            Ok(Some(TerminalDeliveryTarget {
                slug,
                managed_branch,
            }))
        })
    })
    .await
}

/// Which residency a terminal joins.
///
/// A terminal on a job's managed branch is not a separate execution surface: it
/// is another process in that job's one execution environment, sharing the cell
/// with the job's run batches and REPLs. A branchless owner — a project terminal,
/// which has no job at all, or a thread session, which has a job but no branch —
/// holds a residency over the project's live checkout instead, shared with that
/// owner's REPLs the same way.
async fn terminal_residency_acquisition(
    orch: &Orchestrator,
    target: &TerminalResourceTarget,
) -> Result<ResidencyAcquireRequest, String> {
    // A terminal on a job's managed branch is not a separate execution surface:
    // it is another process in that job's one execution home, sharing the cell
    // with the job's run batches and REPLs. It therefore presents the same
    // declaration they do, built from the job row so every caller converges.
    //
    // A THREAD session takes the branchless path below instead,
    // and that is deliberate rather than incidental: a thread is commit-fenced by
    // construction and owns no branch, so there is no managed checkout to
    // materialize. Its terminal therefore runs in the project's live checkout
    // under a `ProjectTerminals` holder, like a project terminal — with two
    // consequences worth knowing. What such a shell writes is not fenced to a
    // worktree, and slug uniqueness is keyed per job
    // (`ensure_terminal_slug_available`), so two threads can each hold a running
    // `terminal/dev` in that one shared directory where two project terminals
    // could not.
    //
    // Opening a terminal has no wait bound of its own beyond the machine-wide
    // default: a cold cell legitimately takes minutes to provision, and a caller
    // that gives up before then is reported by the liveness frame rather than
    // inferred from a thirty-second clock.
    let fleet_config = cairn_core::config::settings::load_fleet(&orch.config_dir);
    let wait_horizon_unix_ms =
        cairn_core::internal::fleet::default_wait_horizon_unix_ms(&fleet_config);
    if let (Some(job_id), Some(branch)) = (target.job_id.as_deref(), target.branch.as_deref()) {
        let base_commit = resolve_terminal_branch_tip(orch, &target.repo_path, branch).await?;
        return cairn_core::internal::fleet::residency::job_residency_request(
            &orch.db.local,
            job_id,
            &base_commit,
            wait_horizon_unix_ms,
            cairn_core::internal::fleet::unix_time_ms(),
        )
        .await;
    }
    let owner_id = target
        .job_id
        .clone()
        .unwrap_or_else(|| target.project_id.clone());
    cairn_core::internal::fleet::residency::live_checkout_residency_request(
        &owner_id,
        &target.project_id,
        &target.repo_path,
        target.owner_ref.clone(),
        wait_horizon_unix_ms,
    )
    .await
}

/// PTY exit event payload (mirrors Tauri-side PtyExitPayload)
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PtyExitPayload {
    pub session_id: String,
    pub exit_code: Option<i32>,
}

/// Event payload when agent spawns a background terminal.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentTerminalCreatedPayload {
    pub run_id: String,
    pub session_id: String,
    pub command: String,
    pub description: Option<String>,
}

/// The issue coordinate a terminal's owner ref carries, or `None` for an owner
/// that has no issue.
///
/// A thread session owns terminals exactly as an execution node does, but it
/// hangs off no issue and no execution — its coordinate is the reserved
/// `(0, 0, thread-name)` sentinel. `CellOwnerRef` makes both fields optional, so
/// the honest answer is to omit them rather than let a `0` placeholder travel
/// out to the executor and the UI as if it named issue zero.
fn owner_issue_coordinate(number: i32, exec_seq: i32, node_id: &str) -> (Option<i32>, Option<i32>) {
    match cairn_uri::NodeAddress::new(number, exec_seq, node_id) {
        cairn_uri::NodeAddress::Thread { .. } => (None, None),
        cairn_uri::NodeAddress::Node { .. } => (Some(number), Some(exec_seq)),
    }
}

#[derive(Clone)]
struct TerminalResourceTarget {
    slug: String,
    job_id: Option<String>,
    project_id: String,
    run_id: Option<String>,
    cwd: String,
    branch: Option<String>,
    repo_path: String,
    owner_ref: Option<CellOwnerRef>,
    lease: Option<ResidencyFence>,
    /// The `executor` the terminal was created with. Written on its row and
    /// read back by recovery, so it holds for the terminal's whole life.
    selector: Option<ExecutorSelector>,
    /// The run that created the terminal, written on its row and read back by
    /// recovery. A project terminal speaks for no run, so this is what says who
    /// is answerable for it.
    created_by_run_id: Option<String>,
    /// The row a recovery restart supersedes, which may still read `running`
    /// because its process died with the runner. A create replaces only exited
    /// rows of its slug and leaves this `None`.
    replaces: Option<String>,
    /// Whether recovery may run the command again, written on the row and
    /// carried by a restart to the row it re-mints.
    restart_policy: RestartPolicy,
}

async fn resolve_terminal_resource_target(
    db: &LocalDb,
    resource: &CairnResource,
) -> DbResult<TerminalResourceTarget> {
    let resource = resource.clone();
    db.read(|conn| {
        Box::pin(async move {
            match resource {
                CairnResource::NodeTerminal {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    slug,
                } => {
                    let address = cairn_uri::build_node_terminal_uri(
                        &project, number, exec_seq, &node_id, &slug,
                    );
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn, &project, number, exec_seq, &node_id, None,
                    )
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!(
                            "No job owns the terminal target {address}. {}",
                            cairn_core::internal::resource_support::node_owner::node_job_not_found_message(
                                &project, number, exec_seq, &node_id
                            )
                        ))
                    })?;
                    let (issue_number, execution_seq) =
                        owner_issue_coordinate(number, exec_seq, &node_id);
                    let mut rows = conn
                        .query(
                            "
                            SELECT j.project_id, r.id, j.branch, p.repo_path
                            FROM jobs j
                            JOIN projects p ON j.project_id = p.id
                            LEFT JOIN runs r ON r.job_id = j.id
                            WHERE j.id = ?1
                            ORDER BY r.created_at DESC
                            LIMIT 1
                            ",
                            (job_id.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("No job found for id {job_id}"))
                    })?;
                    Ok(TerminalResourceTarget {
                        slug,
                        job_id: Some(job_id.clone()),
                        project_id: row.text(0)?,
                        cwd: cairn_core::scratch::ensure_job_scratch_dir(&job_id, None)
                            .to_string_lossy()
                            .into_owned(),
                        run_id: row.opt_text(1)?,
                        branch: row.opt_text(2)?,
                        repo_path: row.text(3)?,
                        owner_ref: Some(CellOwnerRef {
                            project_id: row.text(0)?,
                            project_key: Some(project.clone()),
                            issue_number,
                            job_id: Some(job_id.clone()),
                            execution_seq,
                            node_kind: Some(node_id),
                        }),
                        lease: None,
                        selector: None,
                        created_by_run_id: None,
                        replaces: None,
                        restart_policy: RestartPolicy::Auto,
                    })
                }
                CairnResource::TaskTerminal {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    task_name,
                    slug,
                } => {
                    let address = cairn_uri::build_task_terminal_uri(
                        &project, number, exec_seq, &node_id, &task_name, &slug,
                    );
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                    )
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!(
                            "No job owns the terminal target {address}"
                        ))
                    })?;
                    let (issue_number, execution_seq) =
                        owner_issue_coordinate(number, exec_seq, &node_id);
                    let mut rows = conn
                        .query(
                            "
                            SELECT j.project_id, r.id, j.branch, p.repo_path
                            FROM jobs j
                            JOIN projects p ON j.project_id = p.id
                            LEFT JOIN runs r ON r.job_id = j.id
                            WHERE j.id = ?1
                            ORDER BY r.created_at DESC
                            LIMIT 1
                            ",
                            (job_id.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("No job found for id {job_id}"))
                    })?;
                    Ok(TerminalResourceTarget {
                        slug,
                        job_id: Some(job_id.clone()),
                        project_id: row.text(0)?,
                        cwd: cairn_core::scratch::ensure_job_scratch_dir(&job_id, None)
                            .to_string_lossy()
                            .into_owned(),
                        run_id: row.opt_text(1)?,
                        branch: row.opt_text(2)?,
                        repo_path: row.text(3)?,
                        owner_ref: Some(CellOwnerRef {
                            project_id: row.text(0)?,
                            project_key: Some(project.clone()),
                            issue_number,
                            job_id: Some(job_id.clone()),
                            execution_seq,
                            node_kind: Some(task_name),
                        }),
                        lease: None,
                        selector: None,
                        created_by_run_id: None,
                        replaces: None,
                        restart_policy: RestartPolicy::Auto,
                    })
                }
                CairnResource::ProjectTerminal { project, slug } => {
                    let lookup_key = cairn_uri::canonical_project(&project);
                    let mut rows = conn
                        .query(
                            "SELECT id, repo_path FROM projects WHERE key = ?1 LIMIT 1",
                            (lookup_key.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("No project found for key {project}"))
                    })?;
                    Ok(TerminalResourceTarget {
                        slug,
                        job_id: None,
                        project_id: row.text(0)?,
                        cwd: row.text(1)?,
                        run_id: None,
                        branch: None,
                        repo_path: row.text(1)?,
                        owner_ref: None,
                        lease: None,
                        selector: None,
                        created_by_run_id: None,
                        replaces: None,
                        restart_policy: RestartPolicy::Auto,
                    })
                }
                _ => Err(cairn_core_base::storage::DbError::Row(
                    "Resource is not a terminal URI".to_string(),
                )),
            }
        })
    })
    .await
}

async fn ensure_terminal_slug_available(
    db: &LocalDb,
    target: &TerminalResourceTarget,
) -> DbResult<()> {
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let slug = target.slug.clone();
    db.read(|conn| {
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let slug = slug.clone();
        Box::pin(async move {
            // Only a *running* terminal blocks the slug. Exited rows linger (for
            // post-exit reads and already-exited wake subscribes) and are
            // reclaimed on insert, so they must not block re-creating the slug.
            let exists = match job_id.as_deref() {
                Some(job_id) => terminal_slug_live_for_job(conn, job_id, &slug).await?,
                None => terminal_slug_live_for_project(conn, &project_id, &slug).await?,
            };
            if exists {
                return Err(cairn_core_base::storage::DbError::Row(format!(
                    "A running terminal already exists in this scope: {slug}"
                )));
            }
            Ok(())
        })
    })
    .await
}

/// What a terminal created under `resource` captures into.
fn new_capture(
    resource: &CairnResource,
    target: &TerminalResourceTarget,
) -> cairn_core_base::execution_outputs::NewCapture {
    cairn_core_base::execution_outputs::NewCapture {
        owner: cairn_uri::OutputOwner::for_terminal(resource)
            .expect("terminal capture has a terminal owner"),
        slug: target.slug.clone(),
        job_id: target.job_id.clone(),
        project_id: target.project_id.clone(),
        basis: cairn_core_base::execution_outputs::ExpiryBasis::for_resource(resource),
    }
}

/// Insert the terminal's row and attach its capture record in one write,
/// returning the record's id.
async fn insert_terminal_resource(
    db: &LocalDb,
    target: &TerminalResourceTarget,
    session_id: &str,
    command: &str,
    display: (Option<&str>, Option<&str>),
    capture: &cairn_core_base::execution_outputs::NewCapture,
    roots: cairn_core_base::execution_outputs::CaptureRoots,
) -> DbResult<String> {
    let _guard = cairn_core_base::execution_outputs::ownership_guard(&capture.owner.uri()).await;
    let capture = capture.clone();
    let (title, description) = display;
    let title = title.map(ToOwned::to_owned);
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let run_id = target.run_id.clone();
    let slug = target.slug.clone();
    let session_id = session_id.to_string();
    let command = command.to_string();
    let description = description.map(ToOwned::to_owned);
    let lease = target.lease.clone();
    let selector = cairn_core::internal::fleet::residency::persisted_resident_selector(
        target.selector.as_ref(),
    );
    let created_by_run_id = target.created_by_run_id.clone();
    let replaces = target.replaces.clone();
    let restart_policy = target.restart_policy.as_str();

    db.write(|conn| {
        let roots = roots.clone();
        let created_by_run_id = created_by_run_id.clone();
        let replaces = replaces.clone();
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let run_id = run_id.clone();
        let slug = slug.clone();
        let session_id = session_id.clone();
        let command = command.clone();
        let title = title.clone();
        let description = description.clone();
        let lease = lease.clone();
        let selector = selector.clone();
        let capture = capture.clone();
        let holder_key = lease.as_ref().map(|fence| fence.holder.storage_key());
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp() as i32;
            let id = Uuid::new_v4().to_string();
            // Free the slug in the unique (scope, slug) index: reclaim its
            // lingering exited rows and the row a restart supersedes, never
            // another live row. Creation's availability read runs before this
            // transaction, so two creates can both pass it; the recheck here
            // refuses the later one instead of deleting the earlier one's live
            // terminal, and the index makes a concurrent pair collide into it.
            let (scope, scope_id) = match job_id.as_deref() {
                Some(job_id) => ("job_id = ?1", job_id),
                None => ("project_id = ?1 AND job_id IS NULL", project_id.as_str()),
            };
            let mut live = conn
                .query(
                    format!(
                        "SELECT 1 FROM job_terminals
                          WHERE {scope} AND slug = ?2 AND status != 'exited'
                            AND (?3 IS NULL OR id != ?3)
                          LIMIT 1"
                    ),
                    (scope_id, slug.as_str(), replaces.as_deref()),
                )
                .await?;
            if live.next().await?.is_some() {
                return Err(cairn_core_base::storage::DbError::Row(format!(
                    "A running terminal already exists in this scope: {slug}"
                )));
            }
            drop(live);
            conn.execute(
                format!(
                    "DELETE FROM job_terminals
                      WHERE {scope} AND slug = ?2 AND (status = 'exited' OR id = ?3)"
                ),
                (scope_id, slug.as_str(), replaces.as_deref()),
            )
            .await?;
            conn.execute(
                "
                INSERT INTO job_terminals (
                    id, job_id, project_id, run_id, session_id, command, title,
                    description, status, exit_code, created_at, exited_at, slug,
                    residency_holder, residency_incarnation_id, cell_epoch, executor_selector,
                    created_by_run_id, restart_policy
                )
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'running', NULL, ?9, NULL, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                ",
                params![
                    id.as_str(),
                    job_id.as_deref(),
                    if job_id.is_some() {
                        None
                    } else {
                        Some(project_id.as_str())
                    },
                    run_id.as_deref(),
                    session_id.as_str(),
                    command.as_str(),
                    title.as_deref(),
                    description.as_deref(),
                    now,
                    slug.as_str(),
                    holder_key.as_deref(),
                    lease.as_ref().map(|fence| fence.incarnation_id.as_str()),
                    lease.as_ref().map(|fence| fence.cell_epoch as i64),
                    selector.as_deref(),
                    created_by_run_id.as_deref(),
                    restart_policy,
                ],
            )
            .await?;
            cairn_core_base::execution_outputs::attach_in(
                conn,
                id.as_str(),
                replaces.as_deref(),
                &capture,
                &roots,
                i64::from(now),
            )
            .await
        })
    })
    .await
}

/// A running terminal that speaks for no run: its URI, and the run that created it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLessTerminal {
    pub uri: String,
    pub created_by_run_id: Option<String>,
}

/// The running, run-less terminal whose process is `session_id`, if there is one.
pub async fn run_less_terminal_for_session(
    db: &LocalDb,
    session_id: &str,
) -> Result<Option<RunLessTerminal>, String> {
    let session_id = session_id.to_string();
    let row = db
        .read(|conn| {
            let session_id = session_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id, project_id, slug, created_by_run_id
                         FROM job_terminals
                         WHERE session_id = ?1 AND status = 'running' AND run_id IS NULL
                         LIMIT 1",
                        (session_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        Ok((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                            row.text(2)?,
                            row.opt_text(3)?,
                        ))
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id, slug, created_by_run_id)) = row else {
        return Ok(None);
    };
    let resource = match (job_id, project_id) {
        (Some(job_id), _) => terminal_resource_for_job(db, &job_id, slug).await?,
        (None, Some(project_id)) => terminal_resource_for_project(db, &project_id, slug).await?,
        (None, None) => return Err("terminal row names no job and no project".to_string()),
    };
    Ok(Some(RunLessTerminal {
        uri: resource.to_uri(),
        created_by_run_id,
    }))
}

/// Whether a live terminal with this slug exists in the job scope. Only a
/// definitively exited row is reclaimable; recovering and closing rows still own
/// their process or teardown fence.
async fn terminal_slug_live_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    slug: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM job_terminals
             WHERE job_id = ?1 AND slug = ?2 AND status != 'exited'",
            (job_id, slug),
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        cairn_core_base::storage::DbError::Row("missing terminal count".to_string())
    })?;
    Ok(row.i64(0)? > 0)
}

async fn terminal_slug_live_for_project(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    slug: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM job_terminals
             WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2 AND status != 'exited'",
            (project_id, slug),
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        cairn_core_base::storage::DbError::Row("missing terminal count".to_string())
    })?;
    Ok(row.i64(0)? > 0)
}

async fn lookup_terminal_for_wake_target(
    db: &LocalDb,
    target: &TerminalResourceTarget,
) -> DbResult<Option<TerminalWakeRow>> {
    let owner = match &target.job_id {
        Some(job_id) => TerminalOwner::Job {
            job_id: job_id.clone(),
        },
        None => TerminalOwner::Project {
            project_id: target.project_id.clone(),
        },
    };
    lookup_terminal_for_wake(db, &owner, &target.slug).await
}

pub async fn subscribe_terminal_exit_wake_once(
    orch: &Orchestrator,
    job_id: &str,
    slug: &str,
    uri: &str,
    row: Option<&TerminalWakeRow>,
    session_id: Option<&str>,
    created_by: &str,
) -> Result<TerminalWakeSubscriptionOutcome, String> {
    // Store the canonical terminal URI as the source ref, not the bare slug:
    // slugs are unique only per job, so a slug ref would cross-match other jobs'
    // same-slug terminals. The route side keys on the same canonical URI.
    let fact_kinds =
        vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
    cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
        &orch.db.local,
        job_id,
        "process",
        Some(uri),
        Some(&fact_kinds),
        created_by,
    )
    .await?;

    // Re-read status AFTER persisting the subscription to close the spawn/persist
    // race: a process that exits before this persist routes its exit wake with no
    // subscriber (dropped), and the pre-persist `row` still reads `running`. Since
    // finalize commits `status='exited'` before routing the exit wake, a fresh
    // read here observes that exit and re-routes it, so the agent is never
    // stranded when the process dies before the subscription exists.
    //
    // Propagate a read failure rather than swallowing it: when the exit already
    // fired and was dropped before the subscription persisted, this read is the
    // only recovery path, so treating an error as "still running" would report
    // an active wake that no future exit event will ever satisfy. Surfacing the
    // error lets the caller tell the agent to subscribe manually instead.
    let fresh = match session_id {
        Some(session_id) => lookup_terminal_for_wake_by_session_id(&orch.db.local, session_id)
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    let exited = fresh
        .as_ref()
        .filter(|row| row.status == "exited")
        .or_else(|| row.filter(|row| row.status == "exited"));
    if let Some(exit_row) = exited {
        let runtime_secs = exit_row.exited_at.map(|exited| {
            terminal_runtime_secs(exit_row.created_at, Some(exited), exit_row.lost_at, 0)
        });
        let retained = retained_notice(orch, exit_row.terminal_id.as_deref(), None).await;
        cairn_core::internal::orchestrator::wakes::route_terminal_exit_async(
            orch,
            slug,
            uri,
            exit_row.exit_code,
            runtime_secs,
            exit_row.output_tail.as_deref(),
            exit_row.exit_reason.as_deref(),
            retained.as_ref(),
        )
        .await?;
        Ok(TerminalWakeSubscriptionOutcome::ExitAlreadyQueued)
    } else {
        Ok(TerminalWakeSubscriptionOutcome::ExitSubscribed)
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn subscribe_terminal_output_wake_once(
    orch: &Orchestrator,
    job_id: &str,
    slug: &str,
    uri: &str,
    phrase: &str,
    row: Option<&TerminalWakeRow>,
    session_id: Option<&str>,
    created_by: &str,
) -> Result<TerminalWakeSubscriptionOutcome, String> {
    // Persist first: the subscription is a durable, terminal-scoped property,
    // not bound to whichever PTY session is live right now. A (re)starting
    // session hydrates it, so it survives the worktree-fence approval respawn.
    let sub = cairn_core::internal::orchestrator::wakes::subscribe_terminal_output_one_shot(
        &orch.db.local,
        job_id,
        uri,
        phrase,
        created_by,
    )
    .await?;

    // Re-read the terminal's status AFTER persisting the subscription to close a
    // spawn/persist race: a process that exits between the PTY start and this
    // persist routes its exit wake before any subscriber exists (dropped), and
    // the pre-persist `row` snapshot still reads `running`. Because finalize
    // commits `status='exited'` before routing the exit wake, a fresh read here
    // is guaranteed to observe that exit, so we re-route it and the agent waiting
    // on a phrase is never stranded when the build dies before the phrase prints.
    //
    // Propagate a read failure rather than swallowing it: this read is the sole
    // recovery path when the exit fired and was dropped before the subscription
    // persisted, so treating an error as "still running" would falsely report an
    // active output wake that no future exit event will satisfy.
    let fresh = match session_id {
        Some(session_id) => lookup_terminal_for_wake_by_session_id(&orch.db.local, session_id)
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    let exited = fresh
        .as_ref()
        .filter(|row| row.status == "exited")
        .or_else(|| row.filter(|row| row.status == "exited"));
    if let Some(exit_row) = exited {
        let runtime_secs = exit_row.exited_at.map(|exited| {
            terminal_runtime_secs(exit_row.created_at, Some(exited), exit_row.lost_at, 0)
        });
        let retained = retained_notice(orch, exit_row.terminal_id.as_deref(), None).await;
        cairn_core::internal::orchestrator::wakes::route_terminal_exit_async(
            orch,
            slug,
            uri,
            exit_row.exit_code,
            runtime_secs,
            exit_row.output_tail.as_deref(),
            exit_row.exit_reason.as_deref(),
            retained.as_ref(),
        )
        .await?;
        return Ok(TerminalWakeSubscriptionOutcome::ExitAlreadyQueued);
    }

    let live_session_id = session_id.or_else(|| row.and_then(|row| row.session_id.as_deref()));
    if let Some(session_id) = live_session_id {
        match register_terminal_output_watcher(orch, session_id, &sub.id, job_id, phrase, uri) {
            OutputWatchRegistration::AlreadyPresent { excerpt } => {
                cairn_core::internal::orchestrator::wakes::route_terminal_output_async(
                    orch,
                    job_id,
                    &sub.id,
                    slug,
                    uri,
                    phrase,
                    excerpt.as_deref(),
                )
                .await?;
                return Ok(TerminalWakeSubscriptionOutcome::OutputAlreadyQueued);
            }
            OutputWatchRegistration::Registered => {
                return Ok(TerminalWakeSubscriptionOutcome::OutputRegistered);
            }
            OutputWatchRegistration::NotLive => {}
        }
    }

    Ok(TerminalWakeSubscriptionOutcome::OutputPersisted)
}

fn block_on_background_db<T, F>(fut: F) -> DbResult<T>
where
    T: Send,
    F: std::future::Future<Output = DbResult<T>> + Send,
{
    // Lifetime events are delivered from the runner's Tokio transport, where a
    // nested runtime would panic, so the finalizer crosses a real thread
    // boundary while keeping its synchronous exactly-once contract.
    cairn_core_base::storage::run_db_blocking(move || async move { Ok(fut.await) }).unwrap_or_else(
        |error| {
            Err(cairn_core_base::storage::DbError::internal(format!(
                "terminal finalizer: {error}"
            )))
        },
    )
}

/// Context loaded while marking a terminal exited: the row's `created_at` (for
/// runtime) and, for a nonzero exit on a job-owned terminal, the injection
/// target (the owning job's current session + the exit code).
struct TerminalExitContext {
    exit_reason: Option<String>,
    created_at: Option<i64>,
    injection: Option<(String, i32)>,
}

/// Mark a terminal row exited and retain its output tail (always), and load the
/// context the exit path needs. Supersedes the old delete-on-exit: the row now
/// lingers as `status='exited'` so post-exit reads and already-exited wake
/// subscribes can still see it. Mark-exited is decoupled from the nonzero-only
/// injection-target lookup so the two concerns are independent.
///
/// The UPDATE is gated on `status='running'`: it is the single idempotency guard
/// for finalize. Returns `Ok(None)` when no running row matched (already exited
/// or gone), so every caller — the reader EOF, the promoted watcher, and the
/// external kill entry point — converges here without ever finalizing twice with
/// different codes.
async fn mark_terminal_exited_and_load_context(
    db: Arc<LocalDb>,
    terminal_session_id: String,
    job_id: Option<String>,
    exit_code: Option<i32>,
    output_tail: Option<String>,
    exit_reason: Option<String>,
) -> DbResult<Option<TerminalExitContext>> {
    db.write(|conn| {
        let terminal_session_id = terminal_session_id.clone();
        let job_id = job_id.clone();
        let output_tail = output_tail.clone();
        let exit_reason = exit_reason.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            let transitioned = conn
                .execute(
                    "UPDATE job_terminals
                 SET status = 'exited', exit_code = ?2, exited_at = ?3, output_tail = ?4,
                     exit_reason = COALESCE(exit_reason, ?5)
                 WHERE session_id = ?1 AND status = 'running'",
                    params![
                        terminal_session_id.as_str(),
                        exit_code.map(|code| code as i64),
                        now,
                        output_tail.as_deref(),
                        exit_reason.as_deref()
                    ],
                )
                .await?;
            if transitioned == 0 {
                return Ok(None);
            }

            let mut rows = conn
                .query(
                    "SELECT created_at, exit_reason FROM job_terminals WHERE session_id = ?1 LIMIT 1",
                    params![terminal_session_id.as_str()],
                )
                .await?;
            let row = rows.next().await?;
            let created_at = row.as_ref().map(|row| row.i64(0)).transpose()?;
            let exit_reason = row.as_ref().map(|row| row.opt_text(1)).transpose()?.flatten();
            drop(rows);

            // Nonzero-exit injection target: the owning job's current session.
            let injection = match (job_id, exit_code.filter(|code| *code != 0)) {
                (Some(job_id), Some(code)) => {
                    let mut rows = conn
                        .query(
                            "SELECT current_session_id FROM jobs WHERE id = ?1 LIMIT 1",
                            params![job_id.as_str()],
                        )
                        .await?;
                    rows.next()
                        .await?
                        .map(|row| row.opt_text(0))
                        .transpose()?
                        .flatten()
                        .map(|session_id| (session_id, code))
                }
                _ => None,
            };

            Ok(Some(TerminalExitContext {
                exit_reason,
                created_at,
                injection,
            }))
        })
    })
    .await
}

/// Capture the last ~2000 chars of a terminal's buffer for the retained
/// `output_tail` and the wake message.
fn capture_output_tail(buffer: &Arc<Mutex<OutputRing>>) -> Option<String> {
    let bytes: Vec<u8> = buffer
        .lock()
        .map(|b| b.iter().copied().collect())
        .unwrap_or_default();
    if bytes.is_empty() {
        return None;
    }
    let text = String::from_utf8_lossy(&bytes);
    let chars: Vec<char> = text.chars().collect();
    let start = chars.len().saturating_sub(2000);
    let tail: String = chars[start..].iter().collect();
    if tail.trim().is_empty() {
        None
    } else {
        Some(tail)
    }
}

/// Outcome of registering an output-phrase watcher on a live terminal session.
pub(crate) enum OutputWatchRegistration {
    /// The phrase is already present in the terminal's current buffer; the
    /// caller should fire the wake immediately rather than register a watcher.
    AlreadyPresent { excerpt: Option<String> },
    /// A live watcher was registered; it fires when the phrase next appears.
    Registered,
    /// No live agent PTY session backs this terminal, so its output cannot be
    /// watched (e.g. a promoted-run or already-finalized session).
    NotLive,
}

/// Register a phrase watcher on a live terminal session, after first scanning
/// the session's current output buffer so an already-printed phrase fires
/// immediately instead of waiting for new output.
pub(crate) fn register_terminal_output_watcher(
    orch: &Orchestrator,
    session_id: &str,
    subscription_id: &str,
    job_id: &str,
    phrase: &str,
    terminal_uri: &str,
) -> OutputWatchRegistration {
    let session_arc = {
        let Ok(sessions) = orch.pty_state.sessions.lock() else {
            return OutputWatchRegistration::NotLive;
        };
        match sessions.get(session_id) {
            Some(arc) => arc.clone(),
            None => return OutputWatchRegistration::NotLive,
        }
    };
    let (watchers, buffer) = {
        let Ok(session) = session_arc.lock() else {
            return OutputWatchRegistration::NotLive;
        };
        let Some(watchers) = session.output_watchers.clone() else {
            return OutputWatchRegistration::NotLive;
        };
        (watchers, session.output_buffer.clone())
    };
    if let Some(buffer) = buffer {
        let bytes: Vec<u8> = buffer
            .lock()
            .map(|b| b.iter().copied().collect())
            .unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        let scan = cairn_core_base::services::scan_for_phrase("", &text, phrase);
        if scan.matched_excerpt.is_some() {
            return OutputWatchRegistration::AlreadyPresent {
                excerpt: scan.matched_excerpt,
            };
        }
    }
    // Bind to a local so the lock-guard temporary drops here, before the
    // function's `watchers`/`buffer` locals (a tail-position match would keep
    // the guard's borrow alive past their drop — E0597).
    let outcome = match watchers.lock() {
        Ok(mut guard) => {
            // Keep the partial match when hydration or a repeated subscribe already attached it.
            if guard.iter().any(|w| w.subscription_id == subscription_id) {
                return OutputWatchRegistration::Registered;
            }
            guard.push(cairn_core_base::services::TerminalOutputWatcher {
                subscription_id: subscription_id.to_string(),
                job_id: job_id.to_string(),
                phrase: phrase.to_string(),
                carry: String::new(),
                terminal_uri: terminal_uri.to_string(),
            });
            OutputWatchRegistration::Registered
        }
        Err(_) => OutputWatchRegistration::NotLive,
    };
    outcome
}

/// The durable row a terminal resource names within its own scope.
struct TerminalTargetRow {
    id: String,
    session_id: String,
    status: String,
    exit_code: Option<i32>,
    exited_at: Option<i64>,
}

async fn lookup_terminal_row_for_target(
    db: &LocalDb,
    target: &TerminalResourceTarget,
) -> DbResult<Option<TerminalTargetRow>> {
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let slug = target.slug.clone();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = if let Some(job_id) = job_id {
                conn.query(
                    "
                    SELECT id, session_id, status, exit_code, exited_at
                    FROM job_terminals
                    WHERE job_id = ?1 AND slug = ?2
                    LIMIT 1
                    ",
                    (job_id.as_str(), slug.as_str()),
                )
                .await?
            } else {
                conn.query(
                    "
                    SELECT id, session_id, status, exit_code, exited_at
                    FROM job_terminals
                    WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2
                    LIMIT 1
                    ",
                    (project_id.as_str(), slug.as_str()),
                )
                .await?
            };
            rows.next()
                .await?
                .map(|row| {
                    Ok(TerminalTargetRow {
                        id: row.text(0)?,
                        session_id: row.text(1)?,
                        status: row.text(2)?,
                        exit_code: row.opt_i64(3)?.map(|code| code as i32),
                        exited_at: row.opt_i64(4)?,
                    })
                })
                .transpose()
        })
    })
    .await
}

/// Remove an exited terminal's row, freeing its slug.
///
/// An exited terminal holds nothing live: when its process ended, the lifetime
/// handler dropped the session and released the environment if nothing else ran
/// in it, and the fence columns the row keeps are cleared by the owner-recovery
/// sweep. Removal is therefore only the row. The slug-keyed transcript log in the
/// owner's scratch stays, because a re-created terminal of the same slug appends
/// to it. A waiter still subscribed to this terminal's exit is settled first,
/// while the row still records how the terminal ended: after the delete, the
/// only answer left for it would be that the terminal was lost.
///
/// The delete is conditional on `exited` so it cannot remove a row that a
/// concurrent create has already replaced. Returns whether a row was removed.
pub(crate) async fn remove_exited_terminal(
    orch: &Orchestrator,
    terminal_id: &str,
) -> Result<bool, String> {
    let terminal_id = terminal_id.to_string();
    let identity = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, project_id, slug FROM job_terminals WHERE id = ?1",
            params![terminal_id.as_str()],
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    if let Some((job_id, project_id, slug)) = identity {
        let (_, resource) = terminal_owner_and_resource(
            &orch.db.local,
            job_id.as_deref(),
            project_id.as_deref(),
            &slug,
        )
        .await?;
        reconcile_terminal_exit_wake(orch, &resource.to_uri()).await?;
    }
    let removed = orch
        .db
        .local
        .write(|conn| {
            let terminal_id = terminal_id.clone();
            Box::pin(async move {
                Ok(conn
                    .execute(
                        "DELETE FROM job_terminals WHERE id = ?1 AND status = 'exited'",
                        params![terminal_id.as_str()],
                    )
                    .await?
                    > 0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if removed {
        crate::terminal_host::emit_terminal_change(orch, "delete");
    }
    Ok(removed)
}

/// Remove a dead terminal session from the live PTY map without killing (the
/// child has already exited). Idempotent: removing an absent session no-ops.
fn remove_pty_session(pty_state: &cairn_core_base::services::PtyState, session_id: &str) {
    if let Ok(mut sessions) = pty_state.sessions.lock() {
        sessions.remove(session_id);
    }
}

/// The single terminal end-of-life sink. Attempts the conditional mark-exited
/// first; on a real `running`→`exited` transition it emits `pty-exit` +
/// `db-change`, routes the rich `terminal_exit` wake, runs nonzero-exit
/// injection, and finally drops the dead session from the live map. When no row
/// transitioned (already exited, or gone) it is a pure no-op beyond dropping the
/// session — no second `pty-exit`, wake, or injection. This makes finalize
/// idempotent across every caller (reader EOF, promoted watcher, external kill,
/// fence-deny, reader-error, proven process loss) at the DB boundary.
///
/// `exit_reason` is recorded only when the exit code cannot explain the end on
/// its own. Returns whether this call performed the transition.
#[allow(clippy::too_many_arguments)]
fn finalize_terminal_session(
    orch: &Orchestrator,
    session_id: &str,
    exit_code: Option<i32>,
    buffer: &Arc<Mutex<OutputRing>>,
    command: &str,
    job_id: Option<String>,
    process_ref: &str,
    detail_uri: &str,
    exit_reason: Option<&str>,
) -> bool {
    let output_tail = capture_output_tail(buffer);

    // Persist the capture before recording the exit. The handler that calls
    // this tees each delivered chunk before it handles the process's next
    // event, so every chunk delivered ahead of the exit is already on disk;
    // what the record states about the capture must be settled before anyone
    // is told to read it.
    let record = match block_on_background_db(finalize_session_capture(
        orch.db.local.clone(),
        cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        session_id.to_string(),
        live_capture(orch, session_id),
        exit_code,
        exit_reason.map(ToOwned::to_owned),
    )) {
        Ok(record) => record,
        Err(error) => {
            log::warn!("failed to finalize the capture of {process_ref}: {error}");
            None
        }
    };

    let context = match block_on_background_db(mark_terminal_exited_and_load_context(
        orch.db.local.clone(),
        session_id.to_string(),
        job_id,
        exit_code,
        output_tail.clone(),
        exit_reason.map(ToOwned::to_owned),
    )) {
        Ok(context) => context,
        Err(error) => {
            log::warn!("failed to mark terminal exited for {process_ref}: {error}");
            None
        }
    };
    // Neither the row nor the capture transitioned: another path already
    // finalized. Stay idempotent — drop the dead session and return without a
    // second pty-exit/wake/injection. A capture that transitioned while its row
    // was already gone (released by teardown before the exit arrived) is still
    // an exit its subscriber is owed.
    if context.is_none() && record.is_none() {
        remove_pty_session(&orch.pty_state, session_id);
        return false;
    }

    let _ = orch.services.emitter.emit(
        "pty-exit",
        serde_json::to_value(PtyExitPayload {
            session_id: session_id.to_string(),
            exit_code,
        })
        .unwrap_or_default(),
    );

    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": "update"}),
    );

    let exit_reason = context
        .as_ref()
        .and_then(|context| context.exit_reason.as_deref())
        .or(exit_reason);
    let runtime_secs = context
        .as_ref()
        .and_then(|context| context.created_at)
        .or_else(|| record.as_ref().map(|record| record.created_at))
        .map(|created| (chrono::Utc::now().timestamp() - created).max(0));
    let retained = record
        .as_ref()
        .map(cairn_core_base::execution_outputs::RetainedNotice::from);

    if let Err(error) = cairn_core::internal::orchestrator::wakes::route_terminal_exit(
        orch,
        process_ref,
        detail_uri,
        exit_code,
        runtime_secs,
        output_tail.as_deref(),
        exit_reason,
        retained.as_ref(),
    ) {
        log::warn!("failed to route terminal-exit wake for {process_ref}: {error}");
    }

    if let Some((injection_session_id, code)) = context.and_then(|context| context.injection) {
        send_terminal_exit_context(
            orch,
            &injection_session_id,
            session_id,
            code,
            buffer,
            command,
        );
    }

    // The process is dead and finalize has captured everything it needs from the
    // session (buffer/exit were passed in). Drop it from the live map.
    remove_pty_session(&orch.pty_state, session_id);
    true
}

struct LiveCapture {
    terminal_id: String,
    id: String,
    summary: cairn_core_base::execution_outputs::CaptureSummary,
}

/// Use the ownership recorded when the writer opened, even after the
/// terminal row has been removed or a successor has taken over the capture.
fn live_capture(orch: &Orchestrator, session_id: &str) -> Option<LiveCapture> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .ok()?
        .get(session_id)?
        .clone();
    let log = session.lock().ok()?.output_log.clone()?;
    let mut guard = log.lock().ok()?;
    let log = guard.as_mut()?;
    log.flush();
    Some(LiveCapture {
        terminal_id: log.terminal_id()?.to_owned(),
        id: log.output_id().to_owned(),
        summary: log.summary(),
    })
}

/// Finalize the record `session_id` captures into: from its live capture when
/// attached, otherwise found through its row and marked incomplete.
/// Retry metadata finalization after the terminal's exit was recorded but its
/// capture write failed. Reuse the capture finalizer; no exit code or complete
/// output claim is inferred from a stop acknowledgement.
pub async fn finalize_exited_terminal_capture(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<Option<String>, String> {
    let exit = orch
        .db
        .local
        .query_opt(
            "SELECT exit_code,exit_reason,exited_at FROM job_terminals
         WHERE session_id=?1 AND status='exited'",
            (session_id.to_string(),),
            |row| Ok((row.opt_i64(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Terminal {session_id} has no confirmed exit"))?;
    let Some(mut record) =
        cairn_core_base::execution_outputs::load_for_session(&orch.db.local, session_id)
            .await
            .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    if record.is_capturing() {
        let summary = live_capture(orch, session_id)
            .filter(|live| live.id == record.id)
            .map(|live| live.summary);
        if let Some(finalized) = cairn_core_base::execution_outputs::finalize_terminal(
            &orch.db.local,
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            record
                .terminal_id
                .as_deref()
                .expect("capture loaded by terminal session"),
            Some(&record.id),
            cairn_core_base::execution_outputs::CaptureEnd {
                exit_code: exit.0.map(|code| code as i32),
                exit_reason: exit.1,
                summary,
            },
            exit.2.unwrap_or_else(|| chrono::Utc::now().timestamp()),
        )
        .await
        .map_err(|error| error.to_string())?
        {
            record = finalized;
        } else {
            record = cairn_core_base::execution_outputs::load(&orch.db.local, &record.id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| {
                    "Retained terminal output disappeared during finalization".to_string()
                })?;
        }
    }
    if record.is_capturing() {
        return Err(format!(
            "Terminal output {} is still awaiting finalization",
            record.retained_uri()
        ));
    }
    Ok(record.disclosure())
}

async fn finalize_session_capture(
    db: Arc<LocalDb>,
    roots: cairn_core_base::execution_outputs::CaptureRoots,
    session_id: String,
    live: Option<LiveCapture>,
    exit_code: Option<i32>,
    exit_reason: Option<String>,
) -> DbResult<Option<cairn_core_base::execution_outputs::OutputRecord>> {
    let (terminal_id, id, summary) = if let Some(live) = live {
        (live.terminal_id, live.id, Some(live.summary))
    } else {
        let Some(record) =
            cairn_core_base::execution_outputs::load_for_session(&db, &session_id).await?
        else {
            return Ok(None);
        };
        let Some(terminal_id) = record.terminal_id else {
            return Ok(None);
        };
        (terminal_id, record.id, None)
    };
    let exit_reason = db
        .query_opt(
            "SELECT exit_reason FROM job_terminals WHERE session_id=?1",
            (session_id,),
            |row| row.opt_text(0),
        )
        .await?
        .flatten()
        .or(exit_reason);
    let end = cairn_core_base::execution_outputs::CaptureEnd {
        exit_code,
        exit_reason,
        summary,
    };
    cairn_core_base::execution_outputs::finalize_terminal(
        &db,
        &roots,
        &terminal_id,
        Some(&id),
        end,
        chrono::Utc::now().timestamp(),
    )
    .await
}

/// Settle a running terminal whose process Cairn has proven gone although its
/// exit never arrived, recording `reason` as why it ended.
///
/// This is the ordinary end of a terminal reached by another route, so it runs
/// through the one finalizer: the row becomes `exited`, `pty-exit` and the
/// `terminal_exit` wake fire, and a `waitFor` on the exit resolves — each
/// carrying the reason. The reason is also written into the transcript, so a
/// later read of the terminal shows where it stopped and why. Nothing is
/// released: the process is already gone, and the environment it ran in belongs
/// to its owner, not to this terminal.
///
/// Returns whether this call settled the terminal; `false` means another path
/// already ended it.
pub(crate) async fn settle_lost_terminal(
    orch: &Orchestrator,
    session_id: &str,
    exit_code: Option<i32>,
    reason: &str,
) -> Result<bool, String> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, project_id, slug, command, residency_holder
             FROM job_terminals WHERE session_id = ?1 AND status = 'running'",
            params![session_id.to_string()],
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id, slug, command, residency_holder)) = row else {
        return Ok(false);
    };
    let resource = match (job_id.as_deref(), project_id.as_deref()) {
        (Some(job_id), _) => terminal_resource_for_job(&orch.db.local, job_id, slug.clone()).await,
        (None, Some(project_id)) => {
            terminal_resource_for_project(&orch.db.local, project_id, slug.clone()).await
        }
        (None, None) => Err("terminal row names neither a job nor a project".into()),
    };
    // An owner that no longer resolves still has a running row that must stop
    // claiming to run; it settles with nothing to route the wake to.
    let (process_ref, detail_uri) = match resource {
        Ok(resource) => (resource_slug(&resource), resource.to_uri()),
        Err(error) => {
            tracing::warn!(%session_id, %error, "settling a lost terminal whose owner no longer resolves");
            (slug.clone(), String::new())
        }
    };

    let transcript = orch
        .pty_state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(session_id).cloned())
        .and_then(|session| {
            let session = session.lock().ok()?;
            Some((session.output_buffer.clone()?, session.output_log.clone()?))
        });
    let buffer = match transcript {
        Some((buffer, log)) => {
            emit_terminal_data(
                &*orch.services.emitter,
                session_id,
                &format!("\r\nCairn ended this terminal: {reason}.\r\n"),
                &buffer,
                &log,
            );
            buffer
        }
        None => Arc::new(Mutex::new(OutputRing::default())),
    };
    if let Some(holder) = residency_holder {
        if let Ok(mut handlers) = orch.pty_state.lifetime_handlers.lock() {
            handlers.remove(&(holder, session_id.to_string()));
        }
    }
    orch.pty_state.forget_terminal_restart(&detail_uri);

    let finalize_orch = orch.clone();
    let session_id = session_id.to_string();
    let reason = reason.to_string();
    tokio::task::spawn_blocking(move || {
        finalize_terminal_session(
            &finalize_orch,
            &session_id,
            exit_code,
            &buffer,
            &command,
            job_id,
            &process_ref,
            &detail_uri,
            Some(&reason),
        )
    })
    .await
    .map_err(|error| format!("terminal settle task failed: {error}"))
}

#[derive(Clone, Debug)]
pub enum TerminalWakeSpec {
    Exit,
    Output(String),
}

impl TerminalWakeSpec {
    pub fn dry_run_suffix(&self) -> String {
        match self {
            Self::Exit => " (wake on exit)".to_string(),
            Self::Output(phrase) => format!(" (wake on output \"{phrase}\")"),
        }
    }
}

pub enum TerminalWakeSubscriptionOutcome {
    ExitSubscribed,
    ExitAlreadyQueued,
    OutputRegistered,
    OutputAlreadyQueued,
    OutputPersisted,
}

/// Who asked for a terminal and where and how it runs: what creation records
/// on the target beyond the resource it names.
pub struct TerminalPlacement<'a> {
    pub caller_run_id: Option<&'a str>,
    pub selector: Option<&'a ExecutorSelector>,
    pub restart_policy: RestartPolicy,
}

#[allow(clippy::too_many_arguments)]
pub async fn create_terminal_from_resource(
    orch: &Orchestrator,
    resource: &CairnResource,
    command: &str,
    description: Option<&str>,
    wake: Option<TerminalWakeSpec>,
    placement: TerminalPlacement<'_>,
) -> Result<String, String> {
    let mut target = resolve_terminal_resource_target(&orch.db.local, resource)
        .await
        .map_err(|e| e.to_string())?;
    target.selector = placement.selector.cloned();
    target.created_by_run_id = placement.caller_run_id.map(ToOwned::to_owned);
    target.restart_policy = placement.restart_policy;
    let subscriber_job_id =
        match (&wake, target.job_id.as_deref()) {
            (Some(_), Some(job_id)) => Some(job_id.to_string()),
            (Some(_), None) => {
                let run_id = placement.caller_run_id.ok_or_else(|| {
                    "payload.wake requires an agent caller when creating a project terminal"
                        .to_string()
                })?;
                Some(job_id_for_run(&orch.db.local, run_id).await?.ok_or_else(|| {
                format!("payload.wake requires an agent caller; no job found for run {run_id}")
            })?)
            }
            (None, _) => None,
        };
    ensure_terminal_slug_available(&orch.db.local, &target)
        .await
        .map_err(|e| e.to_string())?;
    // A job terminal lives in the job's home, whose acquisition waits for a
    // batch running there; an accepted create answers with a row or a refusal,
    // never a wait nobody sees (cairn/6426).
    if let Some(occupant) = target
        .job_id
        .as_deref()
        .filter(|_| target.branch.is_some())
        .and_then(crate::handlers::run::occupancy::occupant)
    {
        return Err(crate::handlers::run::occupancy::terminal_refusal(
            &target.slug,
            &occupant,
        ));
    }
    let (target, landing) = materialize_terminal_lease(orch, target).await?;
    let session_id = spawn_terminal_session(
        orch,
        resource.clone(),
        target,
        command.to_string(),
        description.map(ToOwned::to_owned),
        // No title: an agent terminal is its command, and the row says so.
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await?;

    let slug = resource_slug(resource);
    let uri = resource.to_uri();
    // Where it runs, said at the moment it starts, in every shape of reply.
    let started = format!("{slug}{}", landing.describe());
    let Some(wake) = wake else {
        return Ok(format!("Started terminal {started}"));
    };
    let job_id = subscriber_job_id.expect("wake subscriber resolved before spawn");
    let row = lookup_terminal_for_wake_by_session_id(&orch.db.local, &session_id)
        .await
        .map_err(|error| error.to_string());
    let wake_result = match (row.as_ref(), &wake) {
        (Ok(row), TerminalWakeSpec::Exit) => {
            subscribe_terminal_exit_wake_once(
                orch,
                &job_id,
                &slug,
                &uri,
                row.as_ref(),
                Some(&session_id),
                "agent",
            )
            .await
        }
        (Ok(row), TerminalWakeSpec::Output(phrase)) => {
            subscribe_terminal_output_wake_once(
                orch,
                &job_id,
                &slug,
                &uri,
                phrase,
                row.as_ref(),
                Some(&session_id),
                "agent",
            )
            .await
        }
        (Err(error), _) => Err(error.clone()),
    };

    match (&wake, wake_result) {
        (
            TerminalWakeSpec::Exit,
            Ok(
                TerminalWakeSubscriptionOutcome::ExitSubscribed
                | TerminalWakeSubscriptionOutcome::ExitAlreadyQueued,
            ),
        ) => Ok(format!(
            "Started terminal {started}; subscribed to exit — end your turn to resume when it finishes ({uri})"
        )),
        (TerminalWakeSpec::Output(phrase), Ok(TerminalWakeSubscriptionOutcome::ExitAlreadyQueued)) => Ok(format!(
            "Started terminal {started}; it already exited before \"{phrase}\" appeared, so resume is queued for turn end ({uri})"
        )),
        (TerminalWakeSpec::Output(phrase), Ok(TerminalWakeSubscriptionOutcome::OutputRegistered | TerminalWakeSubscriptionOutcome::OutputPersisted)) => Ok(format!(
            "Started terminal {started}; watching output for \"{phrase}\" (also wakes on exit) — end your turn to resume when it appears ({uri})"
        )),
        (TerminalWakeSpec::Output(phrase), Ok(TerminalWakeSubscriptionOutcome::OutputAlreadyQueued)) => Ok(format!(
            "Started terminal {started}; output \"{phrase}\" already appeared, so resume is queued for turn end ({uri})"
        )),
        (_, Err(error)) => Ok(format!(
            "Started terminal {started}; automatic wake could not be registered ({error}). Subscribe via cairn:~/wakes: {{subscribe:{{kind:\"terminal\",ref:\"{uri}\",on:{}}}}}",
            match wake {
                TerminalWakeSpec::Exit => "\"exit\"".to_string(),
                TerminalWakeSpec::Output(phrase) => format!("\"output\",phrase:\"{phrase}\""),
            }
        )),
        _ => Ok(format!(
            "Started terminal {started}; automatic wake registered ({uri})"
        )),
    }
}

async fn job_id_for_run(db: &LocalDb, run_id: &str) -> Result<Option<String>, String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            row.opt_text(0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn resource_slug(resource: &CairnResource) -> String {
    match resource {
        CairnResource::NodeTerminal { slug, .. }
        | CairnResource::ProjectTerminal { slug, .. }
        | CairnResource::TaskTerminal { slug, .. } => slug.clone(),
        _ => "terminal".to_string(),
    }
}

/// Route every resident process event to the lifetime handler registered for
/// its process, installed once per runner.
fn ensure_lifetime_subscription(orch: &Orchestrator) {
    if orch
        .pty_state
        .lifetime_subscription_installed
        .swap(true, Ordering::SeqCst)
    {
        return;
    }
    let state = orch.pty_state.clone();
    orch.fleet
        .subscribe_resident_process_events(move |event| {
            let handler = state.lifetime_handlers.lock().ok().and_then(|handlers| {
                handlers
                    .get(&(
                        event.holder.storage_key().clone(),
                        event.process_key.clone(),
                    ))
                    .cloned()
            });
            if let Some(handler) = handler {
                handler(event);
            }
        })
        .detach();
}

/// The runner-side half of a terminal: the session a read or a write reaches,
/// and the transcript its output streams into. A spawn builds it for a process
/// it is about to start; a re-adoption builds it for one an executor kept
/// running while this runner was away.
struct TerminalSessionParts {
    session: Arc<Mutex<PtySession>>,
    output_buffer: Arc<Mutex<OutputRing>>,
    last_output_at: Arc<Mutex<SystemTime>>,
    output_watchers: Arc<Mutex<Vec<cairn_core_base::services::TerminalOutputWatcher>>>,
    terminal_log: Arc<Mutex<Option<cairn_core_base::execution_outputs::TerminalLog>>>,
}

impl TerminalSessionParts {
    /// `output_id` is the retained record the session captures into. A new
    /// terminal passes `None` and opens its capture once the record exists.
    fn new(
        _target: &TerminalResourceTarget,
        fence: &ResidencyFence,
        session_id: &str,
        process_generation: u64,
        output_log: Option<cairn_core_base::execution_outputs::TerminalLog>,
    ) -> Self {
        let output_buffer = Arc::new(Mutex::new(OutputRing::default()));
        let last_output_at = Arc::new(Mutex::new(SystemTime::now()));
        let output_watchers = Arc::new(Mutex::new(Vec::new()));
        let terminal_log = Arc::new(Mutex::new(output_log));
        let session = Arc::new(Mutex::new(PtySession {
            master: None,
            writer: None,
            lease: Some(cairn_core_base::services::LeaseTerminalBinding {
                fence: fence.clone(),
                process_key: session_id.to_string(),
                process_generation,
            }),
            child: Box::new(cairn_core_base::services::RemoteTerminalChild),
            output_buffer: Some(output_buffer.clone()),
            is_agent_spawned: true,
            last_output_at: Some(last_output_at.clone()),
            command_state: None,
            output_watchers: Some(output_watchers.clone()),
            output_log: Some(terminal_log.clone()),
        }));
        Self {
            session,
            output_buffer,
            last_output_at,
            output_watchers,
            terminal_log,
        }
    }
}

fn insert_terminal_session(
    orch: &Orchestrator,
    session_id: &str,
    parts: &TerminalSessionParts,
) -> Result<(), String> {
    orch.pty_state
        .sessions
        .lock()
        .map(|mut sessions| {
            sessions.insert(session_id.to_string(), parts.session.clone());
        })
        .map_err(|error| error.to_string())
}

/// Renew the terminal's residency for as long as this runner holds its
/// session under the same fence. Without it the executor reaps the residency,
/// and the process with it, once the heartbeat timeout runs out.
fn spawn_terminal_heartbeat(orch: &Orchestrator, session_id: &str, fence: &ResidencyFence) {
    let heartbeat_orch = orch.clone();
    let heartbeat_session = session_id.to_string();
    let heartbeat_fence = fence.clone();
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        interval.tick().await;
        loop {
            interval.tick().await;
            let still_bound = heartbeat_orch
                .pty_state
                .sessions
                .lock()
                .ok()
                .and_then(|sessions| sessions.get(&heartbeat_session).cloned())
                .and_then(|session| session.lock().ok().and_then(|guard| guard.lease.clone()))
                .is_some_and(|binding| binding.fence == heartbeat_fence);
            if !still_bound {
                break;
            }
            let renewed = heartbeat_orch
                .fleet
                .operate_residency(
                    &heartbeat_orch,
                    ResidencyOperation::Renew {
                        fence: heartbeat_fence.clone(),
                    },
                )
                .await;
            if !matches!(renewed, ResidencyResult::State { .. }) {
                tracing::warn!(
                    residency_holder = %heartbeat_fence.holder,
                    result = ?renewed,
                    "terminal lease heartbeat failed"
                );
                break;
            }
        }
    });
}

/// Register the handler that turns the terminal process's events into its
/// transcript, its output wakes, and its end: recovery for an involuntary
/// death its restart policy allows, finalization for every other.
#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
async fn install_terminal_event_handler(
    orch: &Orchestrator,
    resource: &CairnResource,
    target: &TerminalResourceTarget,
    session_id: &str,
    fence: &ResidencyFence,
    parts: &TerminalSessionParts,
    command: &str,
    stream: cairn_core_base::execution_outputs::StreamLedger,
) -> Result<(), String> {
    let detail_uri = resource.to_uri();
    if let Ok(persisted) = cairn_core::internal::orchestrator::wakes::list_terminal_output_watchers(
        &orch.db.local,
        &detail_uri,
    )
    .await
    {
        if let Ok(mut watchers) = parts.output_watchers.lock() {
            for (subscription_id, job_id, phrase, terminal_uri) in persisted {
                watchers.push(cairn_core_base::services::TerminalOutputWatcher {
                    subscription_id,
                    job_id,
                    phrase,
                    carry: String::new(),
                    terminal_uri,
                });
            }
        }
    }
    let event_orch = orch.clone();
    let event_sid = session_id.to_string();
    let event_fence = fence.clone();
    let event_session = parts.session.clone();
    let event_buffer = parts.output_buffer.clone();
    let event_last = parts.last_output_at.clone();
    let event_watchers = parts.output_watchers.clone();
    let event_log = parts.terminal_log.clone();
    let event_command = command.to_string();
    let event_job = target.job_id.clone();
    let event_process_ref = resource_slug(resource);
    let event_uri = detail_uri.clone();
    let event_policy = target.restart_policy;
    let event_stream = Mutex::new(stream);
    // Read while the executor holding the terminal is attached: whether a
    // missing end at the exit means lost output or only that this executor
    // never reports one.
    let reports_end = orch.fleet.reports_resident_output_end(&fence.holder);
    let handler = Arc::new(move |event: ResidentProcessEvent| {
        if event.incarnation_id != event_fence.incarnation_id
            || event.cell_epoch != event_fence.cell_epoch
        {
            return;
        }
        let matches = event_session
            .lock()
            .ok()
            .and_then(|s| s.lease.as_ref().map(|l| l.process_generation))
            .is_some_and(|generation| generation == 0 || generation == event.process_generation);
        if !matches {
            return;
        }
        match event.event {
            ResidentProcessEventKind::StorageStopped { evidence } => {
                // Failed settlement must not release ownership or claim exit.
                let reason = terminal_storage_reason(&evidence, false);
                let text = format!("\r\nCairn: {reason}.\r\n");
                emit_terminal_data(
                    &*event_orch.services.emitter,
                    &event_sid,
                    &text,
                    &event_buffer,
                    &event_log,
                );
                cairn_core::internal::orchestrator::wakes::scan_and_route_terminal_output(
                    &event_orch,
                    &event_watchers,
                    &text,
                );
            }
            ResidentProcessEventKind::Output { sequence, data, .. } => {
                // A tail the runner's scrubber released at exit is numbered
                // apart from the executor's chunks and is never a repeat.
                let fresh = cairn_core::internal::fleet::output_guard::is_released_tail(sequence)
                    || event_stream
                        .lock()
                        .map_or(true, |mut stream| stream.accept(sequence));
                if !fresh || data.is_empty() {
                    return;
                }
                let text = String::from_utf8_lossy(&data).into_owned();
                emit_terminal_data(
                    &*event_orch.services.emitter,
                    &event_sid,
                    &text,
                    &event_buffer,
                    &event_log,
                );
                if let Ok(mut last) = event_last.lock() {
                    *last = SystemTime::now();
                }
                cairn_core::internal::orchestrator::wakes::scan_and_route_terminal_output(
                    &event_orch,
                    &event_watchers,
                    &text,
                );
            }
            ResidentProcessEventKind::State {
                status:
                    ResidentProcessStatus::Exited {
                        exit_code,
                        executor_lost,
                        evidence,
                        ..
                    },
            } => {
                // A protective storage stop is infrastructure failure, not an
                // executor loss that should restart into the same pressure.
                let executor_lost = executor_lost && evidence.is_none();
                // A terminal someone asked to keep running has not finished
                // just because the executor under it went away, so an
                // involuntary death is handed back to recovery rather than
                // finalized: `reconcile_terminal_lifecycle` starts it again as
                // soon as an executor advertises the environment holding it.
                // Two involuntary deaths are not recovery's: a terminal whose
                // own policy says never to run it again, and a restart that did
                // not hold — a terminal that dies inside the settle window
                // after Cairn started it has shown it cannot stay up, and
                // starting it again would only loop. Both settle as an exit and
                // stay stopped, saying so where they stopped.
                let declined_by_policy = executor_lost && !terminal_restarts_on_loss(event_policy);
                let should_recover = !declined_by_policy
                    && terminal_should_recover(&event_orch.pty_state, executor_lost, &event_uri);
                let fence = should_recover.then(|| {
                    block_on_background_db(crate::terminal_host::mark_terminal_recovering(
                        event_orch.db.local.clone(),
                        event_sid.clone(),
                    ))
                });
                if let Some(Err(error)) = fence.as_ref() {
                    tracing::warn!(
                        session_id = %event_sid, %error,
                        "could not hand a terminal to recovery; leaving its environment held \
                         rather than releasing what a later recovery would need"
                    );
                }
                let restart_did_not_hold = executor_lost && !should_recover && !declined_by_policy;
                match exit_disposition(should_recover, fence) {
                    // Another delivery of this same death already answered it,
                    // or the answer could not be recorded. Say nothing, finalize
                    // nothing, release nothing.
                    ExitDisposition::LeaveAlone => return,
                    ExitDisposition::Recover => {
                        let notice = executor_lost_notice(
                            cairn_core::internal::fleet::residency::residency_machine_name(
                                &event_orch,
                                &event.holder,
                            )
                            .as_deref(),
                        );
                        emit_terminal_data(
                            &*event_orch.services.emitter,
                            &event_sid,
                            &notice,
                            &event_buffer,
                            &event_log,
                        );
                        if let Ok(mut handlers) = event_orch.pty_state.lifetime_handlers.lock() {
                            handlers.remove(&(event_fence.holder.storage_key(), event_sid.clone()));
                        }
                        // The environment stays held. Releasing it here would
                        // take the cell away from the restart about to start a
                        // terminal inside it, and the executor's own reaper is
                        // what gives the environment up if no executor returns.
                        remove_pty_session(&event_orch.pty_state, &event_sid);
                        let _ = event_orch.services.emitter.emit(
                            "db-change",
                            serde_json::json!({"table": "job_terminals", "action": "update"}),
                        );
                        return;
                    }
                    ExitDisposition::Finalize => {}
                }
                let policy_reason = evidence
                    .as_ref()
                    .map(|evidence| terminal_storage_reason(evidence, true))
                    .or_else(|| {
                        declined_by_policy
                            .then(|| not_restarted_by_policy_reason("its executor went away"))
                    });
                if let Some(reason) = policy_reason.as_deref() {
                    let intro = if evidence.is_some() {
                        "Cairn:"
                    } else {
                        "Cairn ended this terminal:"
                    };
                    emit_terminal_data(
                        &*event_orch.services.emitter,
                        &event_sid,
                        &format!("\r\n{intro} {reason}.\r\n"),
                        &event_buffer,
                        &event_log,
                    );
                }
                if restart_did_not_hold {
                    emit_terminal_data(
                        &*event_orch.services.emitter,
                        &event_sid,
                        RESTART_DID_NOT_HOLD_NOTICE,
                        &event_buffer,
                        &event_log,
                    );
                }
                if let Ok(mut handlers) = event_orch.pty_state.lifetime_handlers.lock() {
                    handlers.remove(&(event_fence.holder.storage_key(), event_sid.clone()));
                }
                event_orch.pty_state.forget_terminal_restart(&event_uri);
                let verdict = event_stream
                    .lock()
                    .ok()
                    .map(|stream| stream.verdict(reports_end, executor_lost));
                if let (Some(verdict), Ok(mut log)) = (verdict, event_log.lock()) {
                    if let Some(log) = log.as_mut() {
                        log.settle_stream(verdict);
                    }
                }
                finalize_terminal_session(
                    &event_orch,
                    &event_sid,
                    exit_code,
                    &event_buffer,
                    &event_command,
                    event_job.clone(),
                    &event_process_ref,
                    &event_uri,
                    policy_reason.as_deref(),
                );
                let release_orch = event_orch.clone();
                let release_binding = cairn_core_base::services::LeaseTerminalBinding {
                    fence: event_fence.clone(),
                    process_key: event_sid.clone(),
                    process_generation: event.process_generation,
                };
                cairn_common::task::spawn(async move {
                    if let Err(error) =
                        release_terminal_process(&release_orch, &release_binding).await
                    {
                        tracing::warn!(process_key = %release_binding.process_key, %error, "failed to release settled terminal process");
                    }
                });
            }
            ResidentProcessEventKind::OutputEnded {
                sequence,
                still_open,
            } => {
                let end = if still_open {
                    cairn_core_base::execution_outputs::StreamEnd::StillOpen
                } else {
                    cairn_core_base::execution_outputs::StreamEnd::Closed
                };
                if let Ok(mut stream) = event_stream.lock() {
                    stream.end(sequence, end);
                }
            }
            ResidentProcessEventKind::State { .. } => {}
        }
    });
    orch.pty_state
        .lifetime_handlers
        .lock()
        .map(|mut handlers| {
            handlers.insert(
                (fence.holder.storage_key().clone(), session_id.to_string()),
                handler,
            );
        })
        .map_err(|error| error.to_string())
}

/// `title` is the operator-facing title, present iff this is an interactive
/// terminal. It is persisted with the row this spawn inserts, and read back by
/// [`TerminalCommandMode::for_persisted_row`] here and in recovery, so the
/// spawn's shape and the row's account of itself are one decision.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn spawn_terminal_session(
    orch: &Orchestrator,
    resource: CairnResource,
    target: TerminalResourceTarget,
    command: String,
    description: Option<String>,
    title: Option<String>,
    shell: Option<String>,
    size: ResidentPtySize,
) -> Result<String, String> {
    let command_mode = TerminalCommandMode::for_persisted_row(title.as_deref());
    let fence = target
        .lease
        .clone()
        .ok_or("terminal directory has no residency")?;
    // A job terminal uses its node's scratch. Resolve it before creating a
    // terminal row; a refusal must not leave a process or relay to roll back.
    let node_scratch = match target.job_id.as_deref() {
        Some(job_id) => {
            cairn_core::internal::node_scratch::grant_for_run(
                orch,
                target.run_id.as_deref(),
                job_id,
            )
            .await?
        }
        None => None,
    };
    // A recovery restart's replacement row is the terminal itself: when its start
    // fails, the row stays for recovery to settle, so its exit wake is delivered.
    let rollback = if target.replaces.is_some() {
        CreationRollback::KeepRow
    } else {
        CreationRollback::DeleteRow
    };
    ensure_lifetime_subscription(orch);

    let session_id = ids::mint_session_id().into_string();
    let parts = TerminalSessionParts::new(&target, &fence, &session_id, 0, None);
    let session = parts.session.clone();
    if let Err(error) = insert_terminal_session(orch, &session_id, &parts) {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(error);
    }

    // Retire any durable exit subscription belonging to a previous incarnation
    // before replacing its exited row. Otherwise slug reuse would attach the old
    // one-shot wake to this new process. A recovery restart is the exception:
    // the row it replaces may already read `exited`, but it is this same
    // terminal, and its wake must survive onto the process started for it.
    let own_wake = target.replaces.is_some().then(|| resource.to_uri());
    if let Err(error) = reconcile_exited_terminal_wakes(orch, own_wake.as_deref()).await {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(format!(
            "Could not reconcile previous terminal wake: {error}"
        ));
    }

    // The durable binding must predate handler registration and StartProcess.
    // An executor may emit Exited before StartProcess returns; the finalizer
    // therefore needs a running row to transition before any event can arrive.
    let capture = new_capture(&resource, &target);
    let output_id = match insert_terminal_resource(
        &orch.db.local,
        &target,
        &session_id,
        &command,
        (title.as_deref(), description.as_deref()),
        &capture,
        cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
    )
    .await
    {
        Ok(output_id) => output_id,
        Err(error) => {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(format!("Database error: {error}"));
        }
    };
    if let Some(job_id) = target.job_id.as_deref() {
        cairn_core::execution::resolution_cleanups::note_job_acquisition(&orch.db, job_id).await;
    }
    // A recovery restart of a terminal from before retained capture takes its
    // scratch log along, since it is the same terminal continuing.
    if let (Some(_), Some(job_id)) = (target.replaces.as_ref(), target.job_id.as_deref()) {
        cairn_core_base::execution_outputs::adopt_legacy_capture(
            &orch.db.local,
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            &cairn_core::scratch::legacy_terminal_log_path(job_id, &target.slug),
            &output_id,
        )
        .await;
    }
    // The capture opens only once its record exists, so a start refused before
    // this point leaves no file behind. No event reaches the session before the
    // handler below is installed, so nothing delivered goes uncaptured.
    let output_log = cairn_core_base::execution_outputs::TerminalLog::open_registered(
        orch.output_access(),
        &output_id,
        orch.services.emitter.clone(),
    )
    .await;
    if let Ok(mut log) = parts.terminal_log.lock() {
        *log = output_log;
    }
    spawn_terminal_heartbeat(orch, &session_id, &fence);
    if let Err(error) = install_terminal_event_handler(
        orch,
        &resource,
        &target,
        &session_id,
        &fence,
        &parts,
        &command,
        cairn_core_base::execution_outputs::StreamLedger::from_first_chunk(),
    )
    .await
    {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(error);
    }

    let home_uri = match (target.run_id.as_deref(), target.job_id.as_deref()) {
        (Some(run_id), Some(job_id)) => {
            cairn_core::runs::batches::process_env::job_home_uri(orch, run_id, job_id).await
        }
        _ => None,
    };
    let env = terminal_process_env(
        target.run_id.as_deref(),
        home_uri.as_deref(),
        target.branch.as_deref(),
        &session_id,
    );
    // A PTY reaches this runner through its executor's resident relay, with a
    // capability for this one process.
    let (env, relay) = match cairn_core::internal::fleet::residency::route_resident_callbacks(
        orch,
        &fence.holder,
        &session_id,
        target.job_id.as_deref(),
        target.run_id.as_deref(),
        env,
    ) {
        Ok(routed) => (routed.env, Some(routed.relay)),
        Err(error) => {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(error);
        }
    };
    // A job terminal is a process in its job's execution home — the agent's own
    // writable checkout, however little a detached cell looks like one on disk.
    // A project terminal runs in the project's live checkout, read-only.
    let checkout_kind = if target.branch.is_some() {
        cairn_core::runs::batches::sandbox_policy::RunCheckout::AgentOwned
    } else {
        cairn_core::runs::batches::sandbox_policy::RunCheckout::ProjectLive
    };
    // An omitted shell is an intent, not a runner-local path. The executor may
    // live on another platform, so only the machine that owns the PTY can turn
    // this marker into its user's shell. Explicit shell configuration remains a
    // concrete program and is validated by that same spawn site.
    let program = shell.unwrap_or_else(|| RESIDENT_PROCESS_DEFAULT_SHELL.to_string());
    // A terminal is an agent's process whoever owns its row: a project terminal
    // an agent created has no run identity to resolve a fence from, and it still
    // carries the operator credential boundary.
    let confinement = cairn_core::runs::batches::sandbox_policy::resolve_resident_run_confinement(
        orch,
        &target.cwd,
        checkout_kind,
        target.run_id.as_deref(),
        Some(&target.project_id),
        (!command.is_empty()).then_some(command.as_str()),
    )
    .await;
    let sandbox_mode = confinement.sandbox_mode(checkout_kind);
    // Shell-state and default grants are resolved from the executor's account.
    let sandbox_policy = confinement.fenced().map(|(policy, _)| {
        cairn_core::runs::batches::sandbox_policy::resident_sandbox_policy(policy)
    });
    // The mode decides which process the terminal's lifetime IS. A
    // lifetime-process terminal hands its command to the shell as the shell's
    // own argument, so the PTY dies exactly when the command finishes and the
    // executor reports the command's real status as the process exit. A
    // shell-input terminal spawns a bare shell and submits the command below as a
    // typed line, which the shell survives. With no command there is nothing to
    // bind either way, and both modes are the same bare shell.
    let args = match command_mode {
        TerminalCommandMode::LifetimeProcess if !command.is_empty() => vec![
            RESIDENT_PROCESS_SHELL_COMMAND_FLAG.to_string(),
            command.clone(),
        ],
        _ => Vec::new(),
    };
    let result = orch
        .fleet
        .operate_residency_as(
            orch,
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: session_id.clone(),
                kind: ResidentProcessKind::Terminal {
                    slug: target.slug.clone(),
                },
                // A terminal shell declares nothing: a prompt sitting idle and a
                // `cargo test` compiling are the same live PTY, so a declared
                // charge would tax the idle prompt at a compile's rate.
                reservation: None,
                process: Box::new(ResidentProcessSpec {
                    preview: None,
                    stdout_framing: ResidentStreamFraming::Bytes,
                    runtime_packages: Vec::new(),
                    program,
                    args,
                    launch_command: (!command.is_empty()).then_some(command.clone()),
                    cwd: String::new(),
                    cwd_root: cairn_common::executor_protocol::ResidentProcessCwdRoot::Checkout,
                    env,
                    sandbox_mode,
                    sandbox_policy,
                    runtime_assets: Vec::new(),
                    io: ResidentProcessIoMode::Pty { size },
                    node_scratch,
                    relay,
                }),
            },
            // The job that asked, from its authenticated run, never the
            // residency's holder: a lease admits the start by this.
            target.job_id.clone(),
        )
        .await;
    let ResidencyResult::State { cell } = result else {
        let error = format!("failed to start terminal PTY: {result:?}");
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(error);
    };
    let Some(generation) = cell
        .residency
        .as_ref()
        .and_then(|_| cell.occupancy.processes.get(&session_id))
        .map(|process| process.generation)
    else {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err("terminal PTY start returned no process generation".to_string());
    };
    if let Ok(mut guard) = session.lock() {
        if let Some(binding) = guard.lease.as_mut() {
            binding.process_generation = generation;
        }
    }

    if let Err(error) =
        persist_terminal_process_generation(&orch.db.local, &target, generation).await
    {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(format!("Database error: {error}"));
    }
    if matches!(command_mode, TerminalCommandMode::ShellInput) && !command.is_empty() {
        let input = ensure_submitted_line(&command).into_owned();
        if let Err(error) = write_terminal_input_by_session(orch, &session_id, &input).await {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(error);
        }
    }

    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": "update"}),
    );
    if let Some(run_id) = target.run_id.clone() {
        let _ = orch.services.emitter.emit(
            "agent-terminal-created",
            serde_json::to_value(AgentTerminalCreatedPayload {
                run_id,
                session_id: session_id.clone(),
                command,
                description,
            })
            .unwrap_or_default(),
        );
    }
    Ok(session_id)
}

/// The environment a terminal hands to whichever machine runs its PTY.
///
/// A terminal can be placed on any executor, so like a placed batch it states
/// only what stays true wherever it lands: the run identity both share
/// ([`cairn_core::runs::batches::process_env::placed_process_env`]) and what is the terminal's own. The
/// machine half — `HOME`, `USER`, `SHELL`, `PATH`, `CAIRN_HOME`, the XDG and
/// toolchain variables — belongs to the executor, which layers this vector over
/// its own process environment exactly as it does for a batch item. Seeding the
/// vector from this runner's environment instead put the operator's home paths
/// and shell state on every remote terminal, where anything keyed on them wrote
/// outside that machine's home.
///
/// Two runner-local values are deliberately absent. `CAIRN_WORKTREE` would be
/// the directory this runner resolved for the terminal, but the executor roots
/// the PTY in its own checkout, so it named somewhere the shell is not.
/// `UV_CACHE_DIR` is `<cairn_home>/uv-cache` on this machine, a directory an
/// executor elsewhere does not have.
///
/// Transport is added afterwards. A batch reaches the runner through a
/// per-batch relay capability its executor injects; a terminal, on any
/// machine, through its executor's resident relay with a capability for this
/// one process ([`cairn_core::internal::fleet::residency::route_resident_callbacks`]).
fn terminal_process_env(
    run_id: Option<&str>,
    home_uri: Option<&str>,
    managed_branch: Option<&str>,
    session_id: &str,
) -> Vec<(String, String)> {
    // A terminal carries no batch pin: it was placed for its job, not asked to
    // run anywhere in particular.
    let mut env = cairn_core::runs::batches::process_env::placed_process_env(
        run_id,
        home_uri,
        None,
        managed_branch,
        None,
    );
    // Child tooling can carry the exact tracked-terminal relationship across a
    // launcher handoff. This is provenance only; it grants no terminal control.
    env.push(("CAIRN_TERMINAL_SESSION_ID".into(), session_id.to_string()));
    // A PTY needs a terminal type, and the only true one is the type the
    // frontend emulates. Whatever TERM the executor process happens to carry
    // describes no terminal this PTY is attached to; without one at all, every
    // shell opens by complaining it could not set up the terminal.
    env.push(("TERM".into(), "xterm-256color".into()));
    env
}

async fn persist_terminal_process_generation(
    db: &LocalDb,
    target: &TerminalResourceTarget,
    generation: u64,
) -> DbResult<()> {
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let slug = target.slug.clone();
    db.write(|conn| {
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let slug = slug.clone();
        Box::pin(async move {
        let updated = if let Some(job_id) = job_id.as_deref() {
            conn.execute(
                "UPDATE job_terminals SET process_generation = ?1 WHERE job_id = ?2 AND slug = ?3",
                params![generation as i64, job_id, slug.as_str()],
            ).await?
        } else {
            conn.execute(
                "UPDATE job_terminals SET process_generation = ?1 WHERE project_id = ?2 AND job_id IS NULL AND slug = ?3",
                params![generation as i64, project_id.as_str(), slug.as_str()],
            ).await?
        };
        if updated != 1 {
            return Err(cairn_core_base::storage::DbError::Row(format!(
                "terminal generation binding disappeared for slug {slug}"
            )));
        }
        Ok(())
        })
    }).await
}

/// The executor process binding a live terminal session writes through.
///
/// Hoisted out of [`write_terminal_input_by_session`] because the delivery path
/// needs the same fence BEFORE it writes: aligning the checkout a command is
/// about to run against is a residency operation on that fence.
pub(crate) fn terminal_session_binding(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<LeaseTerminalBinding, String> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|e| format!("Failed to access sessions: {e}"))?
        .get(session_id)
        .cloned()
        .ok_or_else(|| format!("Terminal session not running: {session_id}"))?;
    let guard = session
        .lock()
        .map_err(|e| format!("Failed to lock terminal session: {e}"))?;
    guard
        .lease
        .clone()
        .ok_or_else(|| "This terminal has no executor process binding".to_string())
}

pub(crate) async fn write_terminal_input_by_session(
    orch: &Orchestrator,
    session_id: &str,
    content: &str,
) -> Result<(), String> {
    let binding = terminal_session_binding(orch, session_id)?;
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::WriteProcessInput {
                fence: binding.fence,
                process_key: binding.process_key,
                process_generation: binding.process_generation,
                data: content.as_bytes().to_vec(),
            },
        )
        .await;
    if matches!(result, ResidencyResult::State { .. }) {
        Ok(())
    } else {
        Err(format!("Failed to write terminal input: {result:?}"))
    }
}

/// Whether this input completes a command line, and so delivers a command the
/// shell is about to execute.
///
/// A submitted append always does. Raw input does whenever it carries a line
/// delimiter ANYWHERE (`\n`, or the `\r` an Enter key sends) — not merely at the
/// end. A pasted `"cargo check\npartial"` runs `cargo check` the moment the shell
/// reads it and leaves `partial` buffered, so judging only the tail would let a
/// real command through unaligned. Multi-line pastes are the ordinary user-reachable
/// form of this.
///
/// Content with no delimiter at all is a fragment — an agent building a line up in
/// pieces, or a keystroke — and resolving the logical head per fragment would cost
/// a branch resolution per character while telling nobody anything, because no
/// command runs until a line is closed.
fn delivery_completes_a_command(content: &str, submit: bool) -> bool {
    submit || content.contains(['\n', '\r'])
}

/// Align a job terminal's checkout to the logical head before its shell executes
/// a newly delivered command.
///
/// A terminal on a job branch is not a separate residence: it shares one cell with
/// the job's run batches and REPLs. Alignment used to happen only at spawn and
/// restart, so a write could advance the logical head, an agent could type
/// `cargo check` into a long-lived shell, and it would compile the pre-write tree
/// with nothing reporting the disagreement. Delivery time is where the invariant
/// actually bites, which is also what keeps the non-materializing write intact: a
/// write still does not touch the checkout.
///
/// A process already mid-execution keeps whatever it saw when it started — that is
/// inherent to processes, not a divergence Cairn can close.
///
/// Project and user terminals resolve no branch and are skipped: they run in the
/// operator's own live checkout, which is not a Cairn-managed residence and has no
/// logical head to align to.
async fn align_terminal_before_delivery(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<(), String> {
    let target = terminal_delivery_target(&orch.db.local, session_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Terminal session not found: {session_id}"))?;
    let Some((branch, repo_path)) = target.managed_branch else {
        return Ok(());
    };
    let tip = resolve_terminal_branch_tip(orch, &repo_path, &branch).await?;
    let binding = terminal_session_binding(orch, session_id)?;
    ensure_terminal_checkout_current(orch, &binding.fence, &tip)
        .await
        .map_err(|error| {
            format!(
                "terminal {} was not sent input because its checkout could not be aligned to the \
                 logical head {tip}: {error}",
                target.slug
            )
        })
}

/// The one way a newly delivered command line reaches a terminal's shell.
///
/// Both delivery surfaces route through here — an agent's `write` append and an
/// operator's keystrokes from the terminal pane — because a second surface that
/// wrote to the PTY directly is exactly how the alignment gate came to be
/// bypassable. The raw [`write_terminal_input_by_session`] stays for writes that
/// are not command delivery: the initial command a spawn types into its own shell,
/// which spawn has already aligned.
///
/// Returns the byte count actually written, so a caller can report it without
/// re-deriving the submitted form.
pub(crate) async fn deliver_terminal_input(
    orch: &Orchestrator,
    session_id: &str,
    content: &str,
    submit: bool,
) -> Result<usize, String> {
    // Fail closed: input that would execute against a checkout nobody could align
    // is not delivered at all.
    if delivery_completes_a_command(content, submit) {
        align_terminal_before_delivery(orch, session_id).await?;
    }
    let to_write = if submit {
        ensure_submitted_line(content)
    } else {
        std::borrow::Cow::Borrowed(content)
    };
    write_terminal_input_by_session(orch, session_id, &to_write).await?;
    Ok(to_write.len())
}

pub async fn append_terminal_input(
    orch: &Orchestrator,
    resource: &CairnResource,
    content: &str,
    submit: bool,
) -> Result<String, String> {
    let target = resolve_terminal_resource_target(&orch.db.local, resource)
        .await
        .map_err(|e| e.to_string())?;
    let session_id = lookup_terminal_row_for_target(&orch.db.local, &target)
        .await
        .map_err(|e| e.to_string())?
        .map(|row| row.session_id)
        .ok_or_else(|| format!("Terminal not found: {}", target.slug))?;

    let written = deliver_terminal_input(orch, &session_id, content, submit).await?;

    Ok(format!(
        "Sent {} chars to terminal {}",
        written, target.slug
    ))
}

/// A terminal resource's `delete`, which is two-stage like a REPL's.
///
/// On a running terminal it stops the process and keeps the row: the executor's
/// exit event finalizes it as `exited`, so the final output and exit status stay
/// readable and an exit wake fires as for any other end. On an exited terminal it
/// removes the row. Removal is not what makes a slug reusable (creating a slug
/// again already replaces its exited row); it is for clearing a terminal away,
/// such as one that shadows a same-slug terminal in another scope.
pub async fn delete_terminal_by_resource(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<String, String> {
    let target = resolve_terminal_resource_target(&orch.db.local, resource)
        .await
        .map_err(|e| e.to_string())?;
    let slug = target.slug.as_str();
    let row = lookup_terminal_row_for_target(&orch.db.local, &target)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Terminal not found: {slug}"))?;

    match row.status.as_str() {
        "running" => match stop_terminal_by_session(orch, &row.session_id).await? {
            StopOutcome::Stopped => Ok(format!(
                "Stopped terminal {slug}; its output stays readable. Delete again to remove it."
            )),
            // The process ended on its own between the lookup and the stop.
            StopOutcome::AlreadyEnded => Ok(format!(
                "Terminal {slug} had already exited; delete again to remove it."
            )),
        },
        "exited" => {
            if remove_exited_terminal(orch, &row.id).await? {
                Ok(format!(
                    "Removed terminal {slug}{}.",
                    exit_summary(row.exit_code, row.exited_at)
                ))
            } else {
                Err(format!(
                    "Terminal {slug} changed while it was being removed; read it to see its state."
                ))
            }
        }
        "closing" => Ok(format!("Terminal {slug} is already being removed.")),
        // No process is bound yet, so there is nothing to stop and keep: the
        // close path fences the row as `closing`, and its stop, release and
        // delete finish now if the environment is advertised, or once it is.
        "recovering" => {
            crate::terminal_host::close_job_terminal(orch, row.id).await?;
            let remaining = lookup_terminal_row_for_target(&orch.db.local, &target)
                .await
                .map_err(|e| e.to_string())?;
            Ok(match remaining {
                None => format!("Removed terminal {slug}."),
                Some(_) => {
                    format!("Removing terminal {slug}; it completes once its executor reconnects.")
                }
            })
        }
        other => Err(format!("Terminal {slug} is in an unknown state: {other}")),
    }
}

/// ` (exited 3 at 2026-11-12 14:03 PST)` for a removal reply.
fn exit_summary(exit_code: Option<i32>, exited_at: Option<i64>) -> String {
    let code = exit_code.map(|code| format!(" {code}")).unwrap_or_default();
    let at = exited_at
        .and_then(cairn_core::internal::clock::stamp)
        .map(|stamp| format!(" at {stamp}"))
        .unwrap_or_default();
    format!(" (exited{code}{at})")
}

/// Get exit code from PTY session using non-blocking try_wait.
/// Send terminal context to Claude via stdin when a background process exits with error.
fn send_terminal_exit_context(
    orch: &Orchestrator,
    session_id: &str,
    _terminal_session_id: &str,
    exit_code: i32,
    buffer: &Arc<Mutex<OutputRing>>,
    command: &str,
) {
    // Get recent output from buffer
    let output = {
        let buf_guard = buffer.lock().unwrap();
        let bytes: Vec<u8> = buf_guard.iter().copied().collect();
        String::from_utf8_lossy(&bytes).to_string()
    };

    // Truncate for display
    let cmd_display: String = command.chars().take(100).collect();
    let truncated_output: String = output.chars().take(2000).collect();

    let content = format!(
        "[Terminal Update] Background command '{}' exited with code {}:\n```\n{}\n```",
        cmd_display, exit_code, truncated_output
    );

    // Find the process and send via stdin
    let process_state = orch.process_state.clone();

    let run_id = match process_state.find_process_by_session(session_id) {
        Some(rid) => rid,
        None => {
            log::info!(
                "No active process for session {}, skipping terminal context",
                &session_id[..8.min(session_id.len())]
            );
            return;
        }
    };

    // Written mid-turn, this would run as a turn of its own that Cairn never
    // opened; such an agent reads the terminal itself instead.
    if cairn_core::internal::backends::run_takes_input_only_between_turns(&process_state, &run_id) {
        log::info!(
            "Run {run_id} takes input only between turns; not writing the terminal update to it"
        );
        return;
    }

    match cairn_core::internal::backends::stdin::send_user_message(
        &process_state,
        &run_id,
        &cairn_core::internal::agent_process::stdin::MessageContent::text(&content),
        session_id,
        None,
        cairn_models::interface::session::InputAuthor::Cairn,
    ) {
        Ok(()) => {
            log::info!(
                "Sent terminal context to session {}: command='{}' exit_code={}",
                &session_id[..8.min(session_id.len())],
                cmd_display,
                exit_code
            );
        }
        Err(e) => {
            log::warn!("Failed to send terminal context: {}", e);
        }
    }
}

#[cfg(test)]
mod delivery_predicate_tests {
    use super::{delivery_completes_a_command, terminal_storage_reason, StorageStopEvidence};

    #[test]
    fn storage_attempt_does_not_claim_a_verified_exit() {
        let evidence: StorageStopEvidence = serde_json::from_value(serde_json::json!({
            "stage": "runtimeGuard",
            "kind": "runtimeFloor",
            "volumeId": "home-device",
            "sampledRoot": "/volume/sample",
            "freeBytes": 80,
            "thresholdBytes": 100,
            "attribution": "protectiveUnknown",
            "survivors": [],
            "unobservableDescendants": true
        }))
        .unwrap();

        let attempted = terminal_storage_reason(&evidence, false);
        let verified = terminal_storage_reason(&evidence, true);
        assert!(attempted.contains("could not verify its exit"));
        assert!(!attempted.contains("Terminal exit verified"));
        assert!(verified.contains("Terminal exit verified"));
        for reason in [attempted, verified] {
            assert!(reason.contains("filesystem sampled at \"/volume/sample\""));
            assert!(reason.contains("80 bytes free, 100 bytes required"));
            assert!(reason.contains("could not verify that the workload was quiet"));
            assert!(reason.contains("free space on that filesystem"));
        }
    }

    #[test]
    fn a_submitted_append_delivers_a_command_whatever_it_ends_with() {
        assert!(delivery_completes_a_command("cargo check", true));
    }

    #[test]
    fn raw_input_that_closes_the_line_itself_delivers_a_command() {
        assert!(delivery_completes_a_command("cargo check\n", false));
        // The byte an Enter key sends through a PTY.
        assert!(delivery_completes_a_command("cargo check\r", false));
    }

    /// A paste is the user-reachable form of this: the shell runs every complete
    /// line it reads and buffers the remainder, so a delimiter anywhere in the
    /// content means a command is about to execute. Judging only the tail let a
    /// real command through unaligned.
    #[test]
    fn a_paste_whose_last_line_is_partial_still_delivers_its_complete_lines() {
        assert!(delivery_completes_a_command("cargo check\npartial", false));
    }

    #[test]
    fn a_partial_line_delivers_nothing_and_resolves_no_head() {
        assert!(!delivery_completes_a_command("cargo che", false));
    }
}

/// Start `resource`'s terminal for job `job_id` inside the residency `fence`
/// through the real spawn path, so it holds a live session, a lease, and the
/// exit handler that settles its row. Returns its session id, which is also its
/// process key on the executor.
#[cfg(test)]
pub(crate) async fn spawn_job_terminal_for_test(
    orch: &Orchestrator,
    resource: CairnResource,
    job_id: &str,
    command: &str,
    fence: ResidencyFence,
) -> Result<String, String> {
    let target = TerminalResourceTarget {
        slug: resource_slug(&resource),
        job_id: Some(job_id.into()),
        project_id: "p".into(),
        run_id: None,
        cwd: "/cell".into(),
        branch: None,
        repo_path: "/tmp/p".into(),
        owner_ref: None,
        lease: Some(fence),
        selector: None,
        created_by_run_id: None,
        replaces: None,
        restart_policy: RestartPolicy::Auto,
    };
    spawn_terminal_session(
        orch,
        resource,
        target,
        command.into(),
        None,
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
}

#[cfg(test)]
mod terminal_finalize_tests {
    use super::*;
    use cairn_common::executor_protocol::ProcessSandboxMode;
    use cairn_common::executor_protocol::{
        CellCheckoutKind, CellResidency, ExecutorMessage, ExecutorSubstrateReport, FleetSnapshot,
        OwnerDeathPolicy, PersistentCellLifecycle, PersistentCellState, RepositoryLocator,
        ResidencyFailureKind, ResidencyFootprint, ResidencyHolder, ResidencyPhase, ResidentProcess,
    };
    use cairn_core::internal::fleet::Fleet;
    use cairn_core::models::Fence;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    use cairn_core_base::storage::SearchIndex;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Arc;
    use tempfile::tempdir;
    use tokio::sync::mpsc;

    fn git(path: &std::path::Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    fn init_git_checkout(path: &std::path::Path) -> String {
        git(path, &["init", "-q", "-b", "main"]);
        git(path, &["config", "user.email", "test@cairn.local"]);
        git(path, &["config", "user.name", "Cairn Test"]);
        std::fs::write(path.join("README"), "fixture\n").unwrap();
        git(path, &["add", "README"]);
        git(path, &["commit", "-q", "-m", "fixture"]);
        git(path, &["rev-parse", "HEAD"])
    }

    fn lease_target(
        repo_path: &std::path::Path,
        branch: Option<String>,
        owner_ref: CellOwnerRef,
    ) -> TerminalResourceTarget {
        TerminalResourceTarget {
            slug: "direct".into(),
            job_id: Some("job-7".into()),
            project_id: "p".into(),
            run_id: Some("run-7".into()),
            cwd: repo_path.to_string_lossy().into_owned(),
            branch,
            repo_path: repo_path.to_string_lossy().into_owned(),
            owner_ref: Some(owner_ref),
            lease: None,
            selector: None,
            created_by_run_id: None,
            replaces: None,
            restart_policy: RestartPolicy::Auto,
        }
    }

    /// A thread session owns terminals, and resolving one is what was broken:
    /// `write cairn:~/terminal/smoke` from a thread reached a resolver with no
    /// arm for an owner that has no issue, so the mutation was judged against the
    /// thread resource itself and rejected.
    ///
    /// The target it resolves to must carry the SESSION's job (so the terminal is
    /// owned by the thread, not orphaned), a real job-keyed working directory,
    /// and an owner ref that omits the issue coordinate rather than reporting
    /// issue zero.
    #[tokio::test]
    async fn a_thread_session_resolves_its_own_terminal_target() {
        let db = cairn_core_base::storage::migrated_test_db("term_thread_target.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);",
        )
        .await
        .unwrap();
        let job_id = cairn_core::threads::ensure_thread_session(&db, "t-ux")
            .await
            .unwrap();

        let resource = cairn_uri::parse_uri("cairn://p/thr/thread-ux/terminal/smoke")
            .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
            .expect("a thread terminal path normalizes");
        assert!(matches!(resource, CairnResource::NodeTerminal { .. }));

        let target = resolve_terminal_resource_target(&db, &resource)
            .await
            .expect("a thread session's terminal target resolves");

        assert_eq!(target.slug, "smoke");
        assert_eq!(target.job_id.as_deref(), Some(job_id.as_str()));
        // A thread session carries no branch, so its terminal takes the
        // branchless residency path and ends up in the project's live checkout;
        // `materialize_terminal_lease` overwrites this pre-lease cwd with the
        // cell path, so what matters here is only that resolution produced a
        // target at all.
        assert!(target.branch.is_none(), "a thread session owns no branch");
        let owner = target.owner_ref.expect("a thread terminal has an owner");
        assert_eq!(owner.job_id.as_deref(), Some(job_id.as_str()));
        assert_eq!(owner.node_kind.as_deref(), Some("thread-ux"));
        assert_eq!(
            (owner.issue_number, owner.execution_seq),
            (None, None),
            "a thread has no issue and no execution; the owner ref must say so \
             rather than report zero"
        );
    }

    /// A terminal addressed on a thread that has never run reports the thread,
    /// not a missing node under issue zero.
    #[tokio::test]
    async fn a_dormant_threads_terminal_target_names_the_thread() {
        let db = cairn_core_base::storage::migrated_test_db("term_thread_dormant.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);",
        )
        .await
        .unwrap();
        let resource = cairn_uri::parse_uri("cairn://p/thr/thread-ux/terminal/smoke")
            .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
            .unwrap();
        resolve_terminal_resource_target(&db, &resource)
            .await
            .err()
            .expect("a thread with no session has no terminal target");
    }

    /// The UI's + menu resolves a terminal from the pane's JOB, and every owner
    /// a pane can show must come out of it: an issue node, a sub-agent task
    /// beneath one, and a thread session.
    ///
    /// The thread arm is the regression. A thread session job has NULL
    /// `issue_id` and NULL `execution_id`, so the issue-shaped query this
    /// resolution used to run dropped it and answered "Job not found" — the
    /// frontend mutation rejected, the rejection was swallowed, and the menu
    /// item did nothing at all (CAIRN-3841). The shape it must produce is the
    /// reserved `(0, 0, thread-name)` coordinate, the very resource the thread's
    /// own agent gets from `cairn:~/terminal/<slug>`, so both paths address one
    /// terminal.
    #[tokio::test]
    async fn every_owner_of_a_pane_resolves_its_terminal_resource() {
        let db = cairn_core_base::storage::migrated_test_db("term_resource_for_job.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('i-9', 'p-thr', 9, 'Node work', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('e-9', 'build', 'i-9', 'p-thr', 'running', 1, 2);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
             VALUES ('j-node', 'e-9', 'i-9', 'p-thr', 'running', 'builder', 'Builder', 1, 1);
             INSERT INTO jobs (id, parent_job_id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
             VALUES ('j-task', 'j-node', 'e-9', 'i-9', 'p-thr', 'running', 'probe', 'Explore', 2, 2);
             INSERT INTO jobs (id, parent_job_id, execution_id, issue_id, project_id, agent_config_id, status, uri_segment, node_name, created_at, updated_at)
             VALUES ('j-flow', 'j-node', 'e-9', 'i-9', 'p-thr', 'workflow', 'running', 'ship', 'Workflow', 3, 3);",
        )
        .await
        .unwrap();
        let session_job = cairn_core::threads::ensure_thread_session(&db, "t-ux")
            .await
            .unwrap();

        let node = terminal_resource_for_job(&db, "j-node", "smoke".to_string())
            .await
            .expect("an issue node resolves its terminal");
        assert!(
            matches!(
                &node,
                CairnResource::NodeTerminal { project, number: 9, exec_seq: 2, node_id, slug }
                    if project == "thr" && node_id == "builder" && slug == "smoke"
            ),
            "{node:?}"
        );

        let task = terminal_resource_for_job(&db, "j-task", "smoke".to_string())
            .await
            .expect("a sub-agent task resolves its terminal");
        assert!(
            matches!(
                &task,
                CairnResource::TaskTerminal { project, number: 9, exec_seq: 2, node_id, task_name, slug }
                    if project == "thr" && node_id == "builder" && task_name == "probe" && slug == "smoke"
            ),
            "{task:?}"
        );

        // A workflow is a child job for the delegation tree, yet it is addressed
        // as a node by its own segment. This resolution now says so: deciding
        // "task" from merely having a parent named a workflow's terminal one way
        // here and another way in the workflow agent's own cairn:~/terminal.
        // Both forms resolve back to this same job, and the terminal row is keyed
        // by (job_id, slug), so what changes is only that one address is now the
        // single one.
        let workflow = terminal_resource_for_job(&db, "j-flow", "smoke".to_string())
            .await
            .expect("a workflow resolves its terminal");
        assert!(
            matches!(
                &workflow,
                CairnResource::NodeTerminal { project, number: 9, exec_seq: 2, node_id, slug }
                    if project == "thr" && node_id == "ship" && slug == "smoke"
            ),
            "a workflow is a node by its own segment, not a task under its parent: {workflow:?}"
        );

        let thread = terminal_resource_for_job(&db, &session_job, "smoke".to_string())
            .await
            .expect("a thread session resolves its terminal instead of 'Job not found'");
        assert!(
            matches!(
                &thread,
                CairnResource::NodeTerminal { project, number: 0, exec_seq: 0, node_id, slug }
                    if project == "thr" && node_id == "thread-ux" && slug == "smoke"
            ),
            "{thread:?}"
        );
        // The two creation paths must name the same terminal, or a UI create and
        // an agent read would address different things.
        assert_eq!(
            thread.to_uri(),
            "cairn://p/thr/thread-ux/terminal/smoke",
            "the UI path lands on the address the agent writes"
        );
        // And it resolves back to the session that owns it.
        let target = resolve_terminal_resource_target(&db, &thread)
            .await
            .expect("the resolved resource round-trips to its owning job");
        assert_eq!(target.job_id.as_deref(), Some(session_job.as_str()));

        terminal_resource_for_job(&db, "nope", "smoke".to_string())
            .await
            .expect_err("an unknown job is still an error");
    }

    #[tokio::test]
    async fn ambient_job_terminal_acquisition_preserves_owner_and_uses_live_checkout_head() {
        let db = cairn_core_base::storage::migrated_test_db("term_ambient_acquire.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        let head = init_git_checkout(checkout.path());
        let owner_ref = CellOwnerRef {
            project_id: "p".into(),
            project_key: Some("p".into()),
            issue_number: Some(7),
            job_id: Some("job-7".into()),
            execution_seq: Some(2),
            node_kind: Some("builder".into()),
        };
        let target = lease_target(checkout.path(), None, owner_ref.clone());

        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();

        assert_eq!(
            request.holder,
            ResidencyHolder::ProjectTerminals {
                project_id: "job-7".into()
            },
            "a terminal with no managed branch holds a residency over the live checkout"
        );
        assert_eq!(request.owner_ref, Some(owner_ref));
        assert_eq!(request.initial_base_commit, head);
        assert_eq!(
            request.repository,
            RepositoryLocator::ExistingCheckout {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: checkout.path().to_string_lossy().into_owned(),
            }
        );
    }

    /// A terminal on a job's managed branch asks for the job's execution home,
    /// not a terminal-specific lease: the declaration it presents is the one the
    /// job's run batches and REPLs present, so all three land in one cell.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn managed_job_terminal_acquisition_declares_the_job_execution_home() {
        let db = cairn_core_base::storage::migrated_test_db("term_managed_acquire.db").await;
        let checkout = tempdir().unwrap();
        init_git_checkout(checkout.path());
        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','{}',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',7,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','rec','i','p','running',1,2);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, node_name, status, created_at, updated_at) VALUES('job-7','p','i','e','builder','builder','running',1,1);
            INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-7','p','i','job-7','live',1,1);
            ",
            checkout.path().to_string_lossy()
        ))
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
        let expected = cairn_core_base::jj::bookmark_commit(&jj, &store, "main").unwrap();
        let target = lease_target(
            checkout.path(),
            Some("main".into()),
            CellOwnerRef::default(),
        );

        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();

        assert_eq!(
            request.holder,
            ResidencyHolder::Job {
                job_id: "job-7".into()
            },
            "a terminal on a job's managed branch joins that job's environment"
        );
        assert_eq!(request.initial_base_commit, expected);
        // The owner reference is read from the job row, not from whatever the
        // caller happened to hold, so every surface builds the same attribution.
        assert_eq!(
            request.owner_ref,
            Some(CellOwnerRef {
                project_id: "p".into(),
                project_key: Some("p".into()),
                issue_number: Some(7),
                job_id: Some("job-7".into()),
                execution_seq: Some(2),
                node_kind: Some("builder".into()),
            })
        );
        assert_eq!(
            request.repository,
            RepositoryLocator::ColocatedPath {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: checkout.path().to_string_lossy().into_owned(),
            }
        );
    }

    /// Every surface of a job must name the same residency, or the two acquirers
    /// land in separate cells and the shared execution environment stops being
    /// shared.
    #[tokio::test]
    async fn every_surface_of_a_job_declares_the_same_execution_home() {
        let db = cairn_core_base::storage::migrated_test_db("term_home_convergence.db").await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',7,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','rec','i','p','running',1,2);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, node_name, status, created_at, updated_at) VALUES('job-7','p','i','e','builder','builder','running',1,1);
            INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-7','p','i','job-7','live',1,1);
            ",
        )
        .await
        .unwrap();

        let from_run = cairn_core::internal::fleet::residency::job_residency_request(
            &db, "job-7", "commit-a", 9_000, 1_000,
        )
        .await
        .unwrap();
        let from_terminal = cairn_core::internal::fleet::residency::job_residency_request(
            &db, "job-7", "commit-b", 5_000, 2_000,
        )
        .await
        .unwrap();

        // Only the first materialization commit may differ, and it is not part
        // of residency identity: the two requests name one environment.
        assert_eq!(
            from_run.holder, from_terminal.holder,
            "a moving coordinate must not read as a second environment"
        );
        assert_eq!(
            from_run.repository.identity(),
            from_terminal.repository.identity()
        );
        assert_eq!(from_run.owner_ref, from_terminal.owner_ref);
        assert_eq!(from_run.footprint, from_terminal.footprint);
        assert_eq!(from_run.death_policy, from_terminal.death_policy);
    }

    struct SharedCapturingEmitter(Arc<CapturingEmitter>);

    impl cairn_core_base::services::EventEmitter for SharedCapturingEmitter {
        fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
            self.0.emit(event, payload)
        }

        fn emit_empty(&self, event: &str) -> Result<(), String> {
            self.0.emit_empty(event)
        }
    }

    /// Run an async block on a throwaway current-thread runtime. Each call
    /// creates and drops its own runtime, so the test thread carries no ambient
    /// runtime between calls — finalize's internal `block_on` then runs safely.
    fn block_on<T>(fut: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut)
    }

    fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let temp = tempdir().unwrap();
        let config_dir = temp.keep();
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = Orchestrator::builder(
            db_state,
            services,
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(test_jj_binary_path())
        .build();
        // Outside core's own unit tests the fleet starts closed until its
        // settings are published, as a booting server publishes them.
        orch.fleet
            .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
        orch
    }

    fn test_jj_binary_path() -> &'static str {
        struct PinnedJj {
            _temp: tempfile::TempDir,
            path: String,
        }

        static PINNED: std::sync::OnceLock<PinnedJj> = std::sync::OnceLock::new();
        &PINNED
            .get_or_init(|| {
                let source = test_jj_candidate().unwrap_or_else(|| {
                    panic!(
                        "jj-backed terminal tests require a host sidecar, CAIRN_JJ_BIN, or jj on PATH; run `bun run fetch:jj` or install jj"
                    )
                });
                let mut source_file =
                    std::fs::File::open(&source).expect("open jj executable snapshot");
                let permissions = source_file
                    .metadata()
                    .expect("read jj executable metadata")
                    .permissions();
                let temp = tempdir().expect("create pinned jj directory");
                let target = temp.path().join(source.file_name().unwrap_or_default());
                let mut target_file =
                    std::fs::File::create(&target).expect("create pinned jj executable");
                std::io::copy(&mut source_file, &mut target_file)
                    .expect("snapshot jj executable");
                std::fs::set_permissions(&target, permissions)
                    .expect("preserve jj executable permissions");
                drop(target_file);
                let probe = std::process::Command::new(&target)
                    .arg("--version")
                    .output()
                    .expect("run pinned jj executable");
                assert!(
                    probe.status.success(),
                    "pinned jj --version must succeed: {}",
                    String::from_utf8_lossy(&probe.stderr)
                );
                PinnedJj {
                    _temp: temp,
                    path: target.to_string_lossy().into_owned(),
                }
            })
            .path
    }

    fn test_jj_candidate() -> Option<std::path::PathBuf> {
        let triple = match (std::env::consts::OS, std::env::consts::ARCH) {
            ("macos", "aarch64") => "aarch64-apple-darwin",
            ("macos", "x86_64") => "x86_64-apple-darwin",
            ("linux", "aarch64") => "aarch64-unknown-linux-gnu",
            ("linux", "x86_64") => "x86_64-unknown-linux-gnu",
            ("windows", "aarch64") => "aarch64-pc-windows-msvc",
            ("windows", "x86_64") => "x86_64-pc-windows-msvc",
            _ => return None,
        };
        let suffix = if cfg!(windows) { ".exe" } else { "" };
        let bundled = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../binaries")
            .join(format!("jj-{triple}{suffix}"));
        bundled.is_file().then_some(bundled).or_else(|| {
            std::env::var("CAIRN_JJ_BIN")
                .ok()
                .map(std::path::PathBuf::from)
                .filter(|path| path.is_file())
                .or_else(|| cairn_common::toolchain_path::locate_program("jj"))
        })
    }

    fn test_orchestrator_with_emitter(db: LocalDb) -> (Orchestrator, Arc<CapturingEmitter>) {
        let temp = tempdir().unwrap();
        let config_dir = temp.keep();
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let emitter = Arc::new(CapturingEmitter::new());
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_emitter(SharedCapturingEmitter(emitter.clone()))
                .build(),
        );
        let orch = Orchestrator::builder(
            db_state,
            services,
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(test_jj_binary_path())
        .build();
        // Outside core's own unit tests the fleet starts closed until its
        // settings are published, as a booting server publishes them.
        orch.fleet
            .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
        (orch, emitter)
    }

    async fn seed(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',7,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','rec','i','p','running',1,2);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, status, created_at, updated_at) VALUES('j','p','i','e','builder','running',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, parent_job_id, uri_segment, status, created_at, updated_at) VALUES('task-j','p','i','e','j','Explore','running',1,1);
            INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug) VALUES('t','j','s1','sleep 100','running',1,'run-1');
            INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug) VALUES('task-t','task-j','task-s1','sleep 100','running',1,'run-1');
            ",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn retained_capture_preserves_resolution_cause_from_terminal_row() {
        for reason in ["issue resolved: merged", "issue resolved: closed"] {
            let db = Arc::new(
                cairn_core_base::storage::migrated_test_db("capture-resolution-cause.db").await,
            );
            seed(&db).await;
            db.execute(
                "UPDATE job_terminals SET exit_reason=?1 WHERE id='t'",
                (reason.to_string(),),
            )
            .await
            .unwrap();
            db.execute_script(
                "INSERT INTO execution_outputs(id,terminal_id,job_id,project_id,slug,owner_uri,expiry_basis,created_at,updated_at)
                 VALUES('output','t','j','p','run-1','cairn://p/p/7/2/builder/terminal/run-1/output','resolution',1,1);"
            ).await.unwrap();
            let record = finalize_session_capture(
                db,
                cairn_core_base::execution_outputs::CaptureRoots::home_only(),
                "s1".into(),
                None,
                Some(143),
                None,
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(record.exit_reason.as_deref(), Some(reason));
            assert_eq!(record.exit_code, Some(143));
            assert_eq!(
                record.capture, "incomplete",
                "no live capture is not complete output"
            );
        }
    }

    async fn seed_terminal_fence(orch: &Orchestrator, fence: Fence) {
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "rec",
                "name": "Recipe",
                "description": null,
                "trigger": "manual",
                "nodes": [],
                "edges": []
            },
            "agents": {
                "build": {
                    "id": "build",
                    "name": "Build",
                    "description": "Build",
                    "prompt": "prompt",
                    "tools": [],
                    "disallowedTools": null,
                    "skills": null,
                    "fence": fence
                }
            },
            "skills": {},
            "triggerContext": {
                "issueId": "i",
                "projectId": "p",
                "triggerType": "manual"
            },
            "delegatedPackets": [],
            "createdAt": 1
        })
        .to_string();
        orch.db
            .local
            .execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
                params![snapshot.as_str()],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE jobs SET agent_config_id = 'build' WHERE id = 'j'",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
                 VALUES('run-terminal-policy','i','p','j','running',1,1)",
                (),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn shared_lease_restart_excludes_completed_one_shots() {
        let db = cairn_core_base::storage::migrated_test_db("term_shared_restart_set.db").await;
        seed(&db).await;
        db.execute_script(
            "UPDATE job_terminals SET status = 'exited', residency_holder = 'job:j', residency_incarnation_id = 'inc', cell_epoch = 7 WHERE id = 't';
             INSERT INTO job_terminals(id, job_id, session_id, command, title, status, created_at, slug, residency_holder)
             VALUES('interactive','j','s2','','Shell','running',2,'shell','job:j');
             INSERT INTO job_terminals(id, job_id, session_id, command, title, status, created_at, slug, residency_holder)
             VALUES('watch','j','s3','bun test --watch','Watch','running',3,'watch','job:j');",
        )
        .await
        .unwrap();

        db.execute_script("UPDATE job_terminals SET residency_incarnation_id = 'inc', cell_epoch = 7 WHERE residency_holder = 'job:j';").await.unwrap();
        let fence = ResidencyFence {
            holder: ResidencyHolder::Job { job_id: "j".into() },
            incarnation_id: "inc".into(),
            cell_epoch: 7,
        };
        let slugs = terminal_slugs_for_lease(&db, &fence, &std::collections::HashSet::new())
            .await
            .unwrap();

        assert_eq!(slugs, vec!["shell", "watch"]);
    }

    async fn read_terminal(
        db: &LocalDb,
        session_id: &str,
    ) -> (String, Option<i32>, Option<String>) {
        let session_id = session_id.to_string();
        db.query_opt(
            "SELECT status, exit_code, output_tail FROM job_terminals WHERE session_id = ?1",
            params![session_id.as_str()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_i64(1)?.map(|v| v as i32),
                    row.opt_text(2)?,
                ))
            },
        )
        .await
        .unwrap()
        .expect("terminal row present")
    }

    fn node_uri() -> String {
        cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "run-1")
    }

    #[derive(Clone, Copy)]
    enum FakeTerminalStart {
        ImmediateExit,
        /// Start succeeds and the process keeps running, so a shell-input
        /// terminal can submit its command line into a live session.
        StaysRunning,
        /// Like `StaysRunning`, but first records what the terminal's durable row
        /// already says about itself. Everything committed by the time a process
        /// exists is everything recovery will have if the host dies here.
        RecordRowAtStart,
        FailStart,
        DeleteBindingBeforeResponse,
        FailRefresh,
    }

    fn test_terminal_target(slug: &str) -> (TerminalResourceTarget, ResidencyFence) {
        let fence = ResidencyFence {
            holder: ResidencyHolder::Job { job_id: "j".into() },
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
        };
        (
            TerminalResourceTarget {
                slug: slug.into(),
                job_id: Some("j".into()),
                project_id: "p".into(),
                run_id: None,
                cwd: "/cell".into(),
                branch: Some("branch".into()),
                repo_path: "/tmp".into(),
                owner_ref: None,
                lease: Some(fence.clone()),
                selector: None,
                created_by_run_id: None,
                replaces: None,
                restart_policy: RestartPolicy::Auto,
            },
            fence,
        )
    }

    /// A terminal an agent job owns. The seeded run identity is what carries the
    /// agent's fence dial into the spawn; a target left without one models the
    /// operator's own terminal, which no dial stands behind.
    async fn spawn_and_capture_terminal_process(
        orch: &Orchestrator,
        mut target: TerminalResourceTarget,
        fence: ResidencyFence,
        command: &str,
    ) -> ResidentProcessSpec {
        target.run_id = Some("run-terminal-policy".into());
        spawn_and_capture_started_process(
            orch,
            target,
            fence,
            command,
            None,
            FakeTerminalStart::ImmediateExit,
        )
        .await
    }

    async fn spawn_and_capture_started_process(
        orch: &Orchestrator,
        target: TerminalResourceTarget,
        fence: ResidencyFence,
        command: &str,
        title: Option<String>,
        behavior: FakeTerminalStart,
    ) -> ResidentProcessSpec {
        let (executor, _, _, start_process) = attach_fake_terminal_executor(orch, fence, behavior);
        spawn_terminal_session(
            orch,
            node_terminal_resource(&target.slug),
            target,
            command.to_string(),
            None,
            title,
            Some("/bin/sh".into()),
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();
        let process = start_process
            .lock()
            .unwrap()
            .clone()
            .expect("terminal spawn must submit a process specification");
        executor.abort();
        process
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn omitted_terminal_shell_crosses_the_wire_as_spawn_side_intent() {
        let db = cairn_core_base::storage::migrated_test_db("term_default_shell_intent.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("default-shell-intent");
        target.cwd = checkout.path().to_string_lossy().into_owned();
        target.run_id = Some("run-terminal-policy".into());
        let (executor, _, _, start_process) =
            attach_fake_terminal_executor(&orch, fence, FakeTerminalStart::ImmediateExit);

        spawn_terminal_session(
            &orch,
            node_terminal_resource(&target.slug),
            target,
            "echo ready".into(),
            None,
            None,
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

        let process = start_process.lock().unwrap().clone().unwrap();
        executor.abort();
        assert_eq!(process.program, RESIDENT_PROCESS_DEFAULT_SHELL);
        assert!(!process.program.starts_with('/'));
        assert_eq!(process.launch_command.as_deref(), Some("echo ready"));
    }

    /// An agent's terminal *is* the command it was asked to run: the executor
    /// receives that command as the shell's own argument, so the keyed process
    /// dies exactly when the command finishes and reports its real status. Typing
    /// the command into a shell that survives it — the pre-CAIRN-3153 shape — is
    /// what left `waitFor … on:"exit"` suspended forever, because the wait
    /// observes the death of the lifetime process and that shell never died.
    #[tokio::test(flavor = "multi_thread")]
    async fn agent_terminal_binds_its_lifetime_process_to_the_command() {
        let db = cairn_core_base::storage::migrated_test_db("term_mode_agent.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("mode-agent");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process = spawn_and_capture_terminal_process(&orch, target, fence, "bun test").await;

        assert_eq!(
            process.args,
            vec![
                RESIDENT_PROCESS_SHELL_COMMAND_FLAG.to_string(),
                "bun test".to_string()
            ],
            "an agent terminal must run its command as the lifetime process"
        );
        assert_eq!(process.launch_command.as_deref(), Some("bun test"));
    }

    /// The operator's side of the same seam: an interactive terminal spawns a
    /// bare shell and gets its command as typed input, so the shell outlives the
    /// command and hands the human a live prompt back when it finishes.
    #[tokio::test(flavor = "multi_thread")]
    async fn operator_terminal_keeps_the_shell_as_its_lifetime_process() {
        let db = cairn_core_base::storage::migrated_test_db("term_mode_operator.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("mode-operator");
        target.cwd = checkout.path().to_string_lossy().into_owned();
        target.run_id = Some("run-terminal-policy".into());

        let process = spawn_and_capture_started_process(
            &orch,
            target,
            fence,
            "bun dev:instance",
            Some("Dev".into()),
            FakeTerminalStart::StaysRunning,
        )
        .await;

        assert!(
            process.args.is_empty(),
            "an operator's terminal must spawn a bare shell, not its command: {:?}",
            process.args
        );
        assert_eq!(
            process.launch_command.as_deref(),
            Some("bun dev:instance"),
            "shell-input terminals must carry the same executor launch metadata"
        );
    }

    /// A terminal with no command has nothing to bind a lifetime to, so both
    /// modes are the same bare shell and process exit stays the honest meaning.
    #[tokio::test(flavor = "multi_thread")]
    async fn commandless_terminal_spawns_a_bare_shell_in_either_mode() {
        let db = cairn_core_base::storage::migrated_test_db("term_mode_bare.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("mode-bare");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process = spawn_and_capture_terminal_process(&orch, target, fence, "").await;

        assert!(process.args.is_empty(), "{:?}", process.args);
        assert!(process.launch_command.is_none());
    }

    /// A restart must re-spawn a terminal the way it was first spawned, and the
    /// row's `title` — written by, and only by, the interactive creation path — is
    /// the durable record of which entry point minted it.
    #[test]
    fn persisted_mode_follows_the_creating_entry_point() {
        assert_eq!(
            TerminalCommandMode::for_persisted_row(None),
            TerminalCommandMode::LifetimeProcess
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_honors_fence_allow_as_unconfined() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_allow.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("policy-allow");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process =
            spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

        assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
        assert!(process.sandbox_policy.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_honors_fence_ask_as_worktree_confined() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_ask.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Ask).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("policy-ask");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process =
            spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

        assert_eq!(process.sandbox_mode, ProcessSandboxMode::Confined);
        let policy = process
            .sandbox_policy
            .expect("ask fence must carry a policy");
        assert_eq!(policy.worktree, checkout.path().to_string_lossy());
        assert!(policy.worktree_writable);
    }

    /// `ask` keeps the project's live checkout read-only, and a user-accepted dev
    /// command does not re-open it: acceptance widens what a *fenced* spawn may
    /// touch, never what the live checkout may become.
    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_keeps_branchless_live_checkout_read_only_under_ask() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_readonly.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Ask).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".cairn")).unwrap();
        std::fs::write(
            checkout.path().join(".cairn/config.yaml"),
            "terminalCommands:\n  - name: Dev\n    command: bun dev:instance\n",
        )
        .unwrap();
        // Shortcuts are read from the project's own trusted checkout.
        orch.db
            .local
            .execute(
                "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
                params![checkout.path().to_string_lossy().as_ref()],
            )
            .await
            .unwrap();
        cairn_core::projects::library_trust::trust_for_test(&orch.db.local, "p").await;
        cairn_core::config::settings::set_accepted_fence_command(
            &orch.config_dir,
            "p",
            "bun dev:instance",
            true,
        )
        .unwrap();
        let (mut target, fence) = test_terminal_target("policy-readonly");
        target.cwd = checkout.path().to_string_lossy().into_owned();
        target.branch = None;

        let process =
            spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

        assert_eq!(process.sandbox_mode, ProcessSandboxMode::ReadOnlyCheckout);
        let policy = process
            .sandbox_policy
            .expect("live checkout must carry a read-only policy");
        assert!(!policy.worktree_writable);
    }

    /// The dial is the whole gate on the fence, including on the project's live
    /// checkout: an `allow` agent's terminal there gets no fence profile. The
    /// live checkout used to be confined structurally, regardless of the dial,
    /// which is one of the surfaces that made `allow` a lie (CAIRN-3227). The
    /// operator credential boundary is not the dial's to lift.
    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_leaves_the_live_checkout_unfenced_under_allow() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_live_allow.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        let (mut target, fence) = test_terminal_target("policy-live-allow");
        target.cwd = checkout.path().to_string_lossy().into_owned();
        target.branch = None;

        let process = spawn_and_capture_terminal_process(&orch, target, fence, "cargo test").await;

        assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
        assert!(
            process.sandbox_policy.is_none(),
            "an allow agent's terminal must carry no fence policy anywhere"
        );
    }

    /// A project terminal has no agent run behind it, so there is no dial to
    /// consult and no fence profile. The seam once reached for the
    /// read-only-checkout profile purely because the cwd was the live checkout
    /// (the CAIRN-3119 family). It is still not Cairn's own process: an agent can
    /// create one and read everything it prints, which is how an agent shell
    /// read a dev instance's operator credential (cairn/5217), so it carries the
    /// operator credential boundary.
    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_without_a_run_behind_it_is_unfenced_but_floored() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_no_run.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Deny).await;
        let checkout = tempdir().unwrap();
        let (mut target, fence) = test_terminal_target("policy-no-run");
        target.cwd = checkout.path().to_string_lossy().into_owned();
        target.branch = None;
        target.run_id = None;

        let process = spawn_and_capture_started_process(
            &orch,
            target,
            fence,
            "",
            None,
            FakeTerminalStart::ImmediateExit,
        )
        .await;

        assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
        assert!(
            process.sandbox_policy.is_none(),
            "a shell with no agent behind it must never carry a fence profile"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_runs_accepted_dev_command_unconfined_before_shell_start() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_dev_unconfined.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Ask).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        std::fs::create_dir(checkout.path().join(".cairn")).unwrap();
        std::fs::write(
            checkout.path().join(".cairn/config.yaml"),
            "terminalCommands:\n  - name: Dev\n    command: bun dev:instance\n",
        )
        .unwrap();
        // Shortcuts are read from the project's own trusted checkout.
        orch.db
            .local
            .execute(
                "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
                params![checkout.path().to_string_lossy().as_ref()],
            )
            .await
            .unwrap();
        cairn_core::projects::library_trust::trust_for_test(&orch.db.local, "p").await;
        cairn_core::config::settings::set_accepted_fence_command(
            &orch.config_dir,
            "p",
            "bun dev:instance",
            true,
        )
        .unwrap();
        let (mut target, fence) = test_terminal_target("policy-dev-unconfined");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process =
            spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

        // Acceptance lifts the fence for the operator's own command; the
        // operator credential is not part of what it lifts.
        assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
        assert!(process.sandbox_policy.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_names_the_terminal_type_and_leaves_the_machine_to_the_executor() {
        let db = cairn_core_base::storage::migrated_test_db("term_env_terminal_type.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Allow).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("env-terminal-type");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process = spawn_and_capture_terminal_process(&orch, target, fence, "").await;

        let value = |key: &str| {
            process
                .env
                .iter()
                .rev()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.clone())
        };
        // Without TERM a shell opens by reporting that it could not set up the
        // terminal, then guesses a type.
        assert_eq!(value("TERM").as_deref(), Some("xterm-256color"));
        assert_eq!(
            value("CAIRN_RUN_ID").as_deref(),
            Some("run-terminal-policy")
        );
        assert_eq!(value("CAIRN_WORKTREE_BRANCH").as_deref(), Some("branch"));
        // The vector crosses to whichever machine holds the cell, so it names
        // Cairn's own keys and nothing else. HOME, CAIRN_HOME, USER, PATH and
        // the XDG variables are that machine's, supplied by its executor; a
        // runner value here would override them (the shell's own HOME check
        // lives with the executor's PTY test).
        let shipped: Vec<&str> = process.env.iter().map(|(name, _)| name.as_str()).collect();
        let unexpected: Vec<&str> = shipped
            .iter()
            .copied()
            .filter(|name| {
                !matches!(
                    *name,
                    "CAIRN_RUN_ID"
                        | "CAIRN_HOME_URI"
                        | "CAIRN_WORKTREE_BRANCH"
                        | "CAIRN_TERMINAL_SESSION_ID"
                        | "CAIRN_CALLBACK_URL"
                        | "CAIRN_MCP_SECRET"
                        | "TERM"
                )
            })
            .collect();
        assert!(
            unexpected.is_empty(),
            "a terminal must not carry the runner's environment: {unexpected:?}"
        );
        for machine_fact in ["HOME", "CAIRN_HOME", "USER", "PATH", "UV_CACHE_DIR"] {
            assert!(value(machine_fact).is_none(), "{machine_fact} crossed");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_spawn_leaves_shell_state_resolution_to_the_executor() {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_shell_state.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, Fence::Ask).await;
        let checkout = tempdir().unwrap();
        std::fs::create_dir(checkout.path().join(".jj")).unwrap();
        let (mut target, fence) = test_terminal_target("policy-shell-state");
        target.cwd = checkout.path().to_string_lossy().into_owned();

        let process =
            spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

        assert_eq!(process.sandbox_mode, ProcessSandboxMode::Confined);
        let policy = process
            .sandbox_policy
            .expect("ask fence must carry a policy");
        assert!(
            cairn_core_base::services::sandbox::interactive_shell_state_dirs("/bin/sh")
                .into_iter()
                .all(|dir| !policy
                    .writable_extra
                    .contains(&dir.to_string_lossy().into_owned())),
            "runner-local shell state paths must not cross to another machine"
        );
    }

    fn test_terminal_slot(fence: &ResidencyFence) -> PersistentCellState {
        let residency = CellResidency {
            shared_memory_acquisitions: Vec::new(),
            retirement: None,
            holder: fence.holder.clone(),
            repository: RepositoryLocator::ExistingCheckout {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: "/tmp".into(),
            },
            owner_ref: None,
            selector: None,
            incarnation_id: fence.incarnation_id.clone(),
            current_base_commit: "base".into(),
            phase: ResidencyPhase::Active,
            last_heartbeat_unix_ms: 1,
            reclaim_deadline_unix_ms: 0,
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 60_000,
                reclaim_grace_ms: 60_000,
            },
            footprint: ResidencyFootprint {
                memory_bytes: 1,
                disk_growth_bytes: 1,
            },
            state_revision: 1,
            events: Vec::new(),
        };
        PersistentCellState {
            observed_head: None,
            size_bytes: 0,
            class_completions: Vec::new(),
            executor_id: String::new(),
            executor_display_name: None,
            project_id: "p".into(),
            cell_id: "cell".into(),
            path: "/cell".into(),
            workspace_name: "cell".into(),
            repository: "/tmp".into(),
            checkout_kind: CellCheckoutKind::ExistingCheckout,
            git_common_dir: None,
            authority_path: "/cell/.authority".into(),
            lifecycle: PersistentCellLifecycle::Active,
            cell_epoch: fence.cell_epoch,
            last_sealed_commit: Some("base".into()),
            last_distance: None,
            quarantine_reason: None,
            last_used_unix_ms: 1,
            last_affinity_key: None,
            preparation_fingerprint: None,
            residency: Some(residency),
            occupancy: cairn_common::executor_protocol::CellOccupancy {
                command: None,
                command_ownership: None,
                draining: None,
                processes: std::collections::BTreeMap::from([(
                    "main".into(),
                    ResidentProcess {
                        recorded_descendants: Vec::new(),
                        generation: 1,
                        kind: ResidentProcessKind::Terminal {
                            slug: "fast".into(),
                        },
                        spec: None,
                        status: ResidentProcessStatus::Starting,
                        reservation: None,
                        live_usage: None,
                        charge: None,
                    },
                )]),
                clone_source: None,
            },
            seeded_from: None,
            sticky_until_unix_ms: None,
        }
    }

    #[test]
    fn persisted_terminal_binding_recovers_without_an_in_memory_session() {
        let (_, fence) = test_terminal_target("fast");
        let cell = test_terminal_slot(&fence);

        let binding = terminal_binding_from_cells(
            &[cell],
            &fence.holder.storage_key(),
            &fence.incarnation_id,
            fence.cell_epoch,
            Some("fast"),
            Some(1),
        )
        .expect("retained executor cell should recover the terminal binding");

        assert_eq!(binding.fence, fence);
        assert_eq!(binding.process_key, "main");
        assert_eq!(binding.process_generation, 1);
    }

    fn fence_from_cell(cell: &PersistentCellState) -> ResidencyFence {
        let residency = cell
            .residency
            .as_ref()
            .expect("terminal fixture cell is held by a residency");
        ResidencyFence {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: cell.cell_epoch,
        }
    }

    /// A cell held by the residency `request` names, so the fleet's acquire-route
    /// resolution treats a pre-registered fake as the same identity the runner is
    /// acquiring — letting a test drive a real Acquire.
    fn terminal_slot_for_request(
        request: &ResidencyAcquireRequest,
        path: &std::path::Path,
    ) -> PersistentCellState {
        let base = request.initial_base_commit.clone();
        let mut cell = test_terminal_slot(&ResidencyFence {
            holder: request.holder.clone(),
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
        });
        cell.path = path.to_string_lossy().into_owned();
        cell.repository = path.to_string_lossy().into_owned();
        cell.last_sealed_commit = Some(base.clone());
        if let Some(residency) = cell.residency.as_mut() {
            residency.repository = request.repository.clone();
            residency.owner_ref = request.owner_ref.clone();
            residency.current_base_commit = base;
        }
        cell
    }

    type FakeTerminalExecutor = (
        tokio::task::JoinHandle<()>,
        Arc<AtomicUsize>,
        Arc<Mutex<Vec<String>>>,
        Arc<Mutex<Option<ResidentProcessSpec>>>,
    );

    fn attach_fake_terminal_executor(
        orch: &Orchestrator,
        fence: ResidencyFence,
        behavior: FakeTerminalStart,
    ) -> FakeTerminalExecutor {
        attach_fake_terminal_executor_with_cell(orch, test_terminal_slot(&fence), behavior)
    }

    fn attach_fake_terminal_executor_with_cell(
        orch: &Orchestrator,
        cell: PersistentCellState,
        behavior: FakeTerminalStart,
    ) -> FakeTerminalExecutor {
        attach_fake_terminal_executor_signaling_stop(orch, cell, behavior, None)
    }

    // Production terminal tasks precede the test fixture. The runtime-scoped
    // task census lets an exit test join the otherwise detached cleanup without
    // mistaking receipt of StopProcess for completion of its caller.
    const TERMINAL_TEST_TASK_BOUNDARY: u32 = line!();

    fn attach_fake_terminal_executor_signaling_stop(
        orch: &Orchestrator,
        mut cell: PersistentCellState,
        behavior: FakeTerminalStart,
        mut stop_seen: Option<tokio::sync::oneshot::Sender<Vec<u32>>>,
    ) -> FakeTerminalExecutor {
        let fence = fence_from_cell(&cell);
        let pool: Arc<Fleet> = orch.fleet.clone();
        let db = orch.db.local.clone();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let connection_generation = pool.attach_executor(sender);
        assert!(pool.set_executor_snapshot(
            "colocated",
            connection_generation,
            FleetSnapshot {
                cells: vec![cell.clone()],
                ..Default::default()
            },
            ExecutorSubstrateReport::default(),
        ));
        let releases = Arc::new(AtomicUsize::new(0));
        let release_count = releases.clone();
        let ops = Arc::new(Mutex::new(Vec::<String>::new()));
        let ops_log = ops.clone();
        let start_process: Arc<Mutex<Option<ResidentProcessSpec>>> = Arc::new(Mutex::new(None));
        let start_process_log = start_process.clone();
        let process_template = cell.occupancy.processes.get("main").unwrap().clone();
        let task = cairn_common::task::spawn(async move {
            let mut tasks_before_exit = Vec::new();
            while let Some(message) = receiver.recv().await {
                let ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    config: _,
                    operation,
                    granted_entry_id: _,
                    object_routes: _,
                } = message
                else {
                    continue;
                };
                ops_log.lock().unwrap().push(
                    match &operation {
                        ResidencyOperation::Acquire { .. } => "Acquire",
                        ResidencyOperation::RefreshCheckout { .. } => "RefreshCheckout",
                        ResidencyOperation::StartProcess { .. } => "StartProcess",
                        ResidencyOperation::Release { .. } => "Release",
                        ResidencyOperation::StopProcess { .. } => "StopProcess",
                        _ => "Other",
                    }
                    .to_string(),
                );
                if let ResidencyOperation::StartProcess { process, .. } = &operation {
                    *start_process_log.lock().unwrap() = Some(*process.clone());
                }
                let stopping = matches!(&operation, ResidencyOperation::StopProcess { .. });
                let result = match operation {
                    ResidencyOperation::RefreshCheckout {
                        fence: requested, ..
                    } if cell.residency.is_none() || requested != fence => {
                        ResidencyResult::Failed {
                            kind: ResidencyFailureKind::NotFound,
                            diagnostic: "residency not found for fence".into(),
                            cell_outcome: None,
                            contended: false,
                        }
                    }
                    ResidencyOperation::RefreshCheckout { .. }
                        if matches!(behavior, FakeTerminalStart::FailRefresh) =>
                    {
                        ResidencyResult::Failed {
                            kind: ResidencyFailureKind::Cleanup,
                            diagnostic: "injected refresh failure".into(),
                            cell_outcome: None,
                            contended: false,
                        }
                    }
                    ResidencyOperation::StartProcess { process_key, .. } => match behavior {
                        FakeTerminalStart::FailStart | FakeTerminalStart::FailRefresh => {
                            ResidencyResult::Failed {
                                kind: ResidencyFailureKind::Process,
                                diagnostic: "injected start failure".into(),
                                cell_outcome: None,
                                contended: false,
                            }
                        }
                        FakeTerminalStart::RecordRowAtStart | FakeTerminalStart::StaysRunning => {
                            if matches!(behavior, FakeTerminalStart::RecordRowAtStart) {
                                // The process key IS the terminal's session id.
                                let observed: Option<String> = db
                                    .query_opt(
                                        "SELECT title FROM job_terminals WHERE session_id = ?1",
                                        params![process_key.clone()],
                                        |row| row.opt_text(0),
                                    )
                                    .await
                                    .unwrap()
                                    .flatten();
                                ops_log
                                    .lock()
                                    .unwrap()
                                    .push(format!("row_title={observed:?}"));
                            }
                            let mut started_slot = cell.clone();
                            started_slot.occupancy.processes.remove("main");
                            let process = process_template.clone();
                            started_slot
                                .occupancy
                                .processes
                                .insert(process_key.clone(), process);
                            assert!(pool.set_executor_snapshot(
                                "colocated",
                                connection_generation,
                                FleetSnapshot {
                                    cells: vec![started_slot.clone()],
                                    ..Default::default()
                                },
                                ExecutorSubstrateReport::default(),
                            ));
                            ResidencyResult::State { cell: started_slot }
                        }
                        FakeTerminalStart::ImmediateExit => {
                            let mut started_slot = cell.clone();
                            started_slot.occupancy.processes.remove("main");
                            let process = process_template.clone();
                            started_slot
                                .occupancy
                                .processes
                                .insert(process_key.clone(), process);
                            assert!(pool.set_executor_snapshot(
                                "colocated",
                                connection_generation,
                                FleetSnapshot {
                                    cells: vec![started_slot.clone()],
                                    ..Default::default()
                                },
                                ExecutorSubstrateReport::default(),
                            ));
                            let event = ResidentProcessEvent {
                                holder: fence.holder.clone(),
                                incarnation_id: fence.incarnation_id.clone(),
                                cell_epoch: fence.cell_epoch,
                                process_key: process_key.clone(),
                                process_generation: 1,
                                event: ResidentProcessEventKind::State {
                                    status: ResidentProcessStatus::Exited {
                                        finished_at_unix_ms: 2,
                                        exit_code: Some(0),
                                        restartable: true,
                                        executor_lost: false,
                                        evidence: None,
                                    },
                                },
                            };
                            tasks_before_exit = cairn_common::task::snapshot(
                                &tokio::runtime::Handle::current(),
                                usize::MAX,
                            )
                            .top_sites
                            .into_iter()
                            .map(|site| (site.file, site.line))
                            .collect();
                            // Delivery before StartProcess responds is the race
                            // that creation must tolerate. A duplicate proves
                            // finalization and event emission remain idempotent.
                            pool.handle_executor_message(
                                "colocated",
                                connection_generation,
                                ExecutorMessage::ResidentProcessEvent {
                                    event: event.clone(),
                                },
                            );
                            pool.handle_executor_message(
                                "colocated",
                                connection_generation,
                                ExecutorMessage::ResidentProcessEvent { event },
                            );
                            ResidencyResult::State { cell: started_slot }
                        }
                        FakeTerminalStart::DeleteBindingBeforeResponse => {
                            db.execute(
                                "DELETE FROM job_terminals WHERE slug = ?1",
                                params!["fast"],
                            )
                            .await
                            .unwrap();
                            let mut started_slot = cell.clone();
                            started_slot.occupancy.processes.remove("main");
                            let process = process_template.clone();
                            started_slot
                                .occupancy
                                .processes
                                .insert(process_key, process);
                            ResidencyResult::State { cell: started_slot }
                        }
                    },
                    ResidencyOperation::StopProcess {
                        fence: requested, ..
                    } => {
                        assert_eq!(requested, fence);
                        cell.occupancy.processes.clear();
                        ResidencyResult::State { cell: cell.clone() }
                    }
                    ResidencyOperation::Release { fence: requested } => {
                        assert_eq!(requested, fence);
                        release_count.fetch_add(1, AtomicOrdering::SeqCst);
                        cell.residency = None;
                        cell.occupancy.processes.clear();
                        ResidencyResult::Released {
                            holder: fence.holder.clone(),
                            cell_epoch: fence.cell_epoch,
                        }
                    }
                    _ => ResidencyResult::State { cell: cell.clone() },
                };
                if let ResidencyResult::State { cell: updated } = &result {
                    cell = updated.clone();
                }
                // The return value reports a changed snapshot, not acceptance:
                // Acquire and failed operations can leave the account unchanged.
                pool.set_executor_snapshot(
                    "colocated",
                    connection_generation,
                    FleetSnapshot {
                        cells: vec![cell.clone()],
                        ..Default::default()
                    },
                    ExecutorSubstrateReport::default(),
                );
                let cleanup_sites = if stopping {
                    cairn_common::task::snapshot(&tokio::runtime::Handle::current(), usize::MAX)
                        .top_sites
                        .into_iter()
                        .filter(|site| {
                            site.file == file!()
                                && site.line < TERMINAL_TEST_TASK_BOUNDARY
                                && !tasks_before_exit.contains(&(site.file, site.line))
                        })
                        .map(|site| site.line)
                        .collect()
                } else {
                    Vec::new()
                };
                pool.handle_executor_message(
                    "colocated",
                    connection_generation,
                    ExecutorMessage::ResidencyResponse {
                        correlation_id,
                        result,
                    },
                );
                if stopping {
                    if let Some(stop_seen) = stop_seen.take() {
                        let _ = stop_seen.send(cleanup_sites);
                    }
                }
            }
        });
        (task, releases, ops, start_process)
    }

    async fn await_settled_terminal_cleanup(stop_seen: tokio::sync::oneshot::Receiver<Vec<u32>>) {
        // The channel proves the detached cleanup actually ran. Receipt alone
        // does not prove it has consumed the response and decided about Release.
        // Census retirement proves that decision is complete, including any
        // Release response. Each test has its own runtime, so parallel tests
        // cannot satisfy or delay this condition.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let cleanup_sites = stop_seen.await.expect("executor must observe StopProcess");
            assert!(
                !cleanup_sites.is_empty(),
                "cleanup must be live while awaiting StopProcess"
            );
            // Exclude pre-existing terminal heartbeats: only tasks born during
            // exit delivery can be the detached cleanup awaiting this response.
            let runtime = tokio::runtime::Handle::current();
            loop {
                let census = cairn_common::task::snapshot(&runtime, usize::MAX);
                if !census
                    .top_sites
                    .iter()
                    .any(|site| site.file == file!() && cleanup_sites.contains(&site.line))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("terminal background cleanup must finish");
    }

    async fn terminal_ownership_lifecycle_case(immediate_exit: bool) {
        for project_terminal in [false, true] {
            let db =
                cairn_core_base::storage::migrated_test_db("term_ownership_lifecycle.db").await;
            let orch = test_orchestrator(db);
            seed(&orch.db.local).await;
            let (mut target, mut fence) = test_terminal_target("ownership");
            if project_terminal {
                fence.holder = ResidencyHolder::ProjectTerminals {
                    project_id: "p".into(),
                };
                target.lease = Some(fence.clone());
            }
            let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
            let (executor, releases, ops, _) = attach_fake_terminal_executor_signaling_stop(
                &orch,
                test_terminal_slot(&fence),
                if immediate_exit {
                    FakeTerminalStart::ImmediateExit
                } else {
                    FakeTerminalStart::StaysRunning
                },
                Some(stop_tx),
            );
            let session_id = spawn_terminal_session(
                &orch,
                node_terminal_resource("ownership"),
                target,
                String::new(),
                None,
                None,
                None,
                ResidentPtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .await
            .unwrap();

            if immediate_exit {
                await_settled_terminal_cleanup(stop_rx).await;
                let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
                assert_eq!(status, "exited");
                assert_eq!(code, Some(0));
            } else {
                release_terminal_by_session(&orch, &session_id)
                    .await
                    .unwrap();
                stop_rx.await.unwrap();
            }
            assert!(!orch
                .pty_state
                .sessions
                .lock()
                .unwrap()
                .contains_key(&session_id));
            assert!(!orch
                .pty_state
                .lifetime_handlers
                .lock()
                .unwrap()
                .contains_key(&(fence.holder.storage_key(), session_id)));
            assert_eq!(
                releases.load(AtomicOrdering::SeqCst),
                usize::from(project_terminal)
            );
            assert_eq!(
                *ops.lock().unwrap(),
                if project_terminal {
                    vec!["StartProcess", "StopProcess", "Release"]
                } else {
                    vec!["StartProcess", "StopProcess"]
                }
            );

            // Reuse the exact acquired fence, not a newly acquired environment.
            // The fixture invalidates it on Release, so an accidental job
            // release cannot hide behind a permissive fake refresh response.
            let followup = orch
                .fleet
                .operate_residency(
                    &orch,
                    ResidencyOperation::RefreshCheckout {
                        fence: fence.clone(),
                        base_commit: "followup".into(),
                        require_clean: false,
                        hold_for_terminal_command: false,
                    },
                )
                .await;
            if project_terminal {
                assert!(
                    matches!(followup, ResidencyResult::Failed { .. }),
                    "{followup:?}"
                );
                assert!(!orch.fleet.snapshot().cells.iter().any(|cell| {
                    cell.residency
                        .as_ref()
                        .is_some_and(|residency| residency.holder == fence.holder)
                }));
            } else {
                let ResidencyResult::State { cell } = followup else {
                    panic!("job home must remain usable with its original fence: {followup:?}");
                };
                assert_eq!(fence_from_cell(&cell), fence);
                assert!(cell.occupancy.live_processes().next().is_none());
                assert_eq!(ops.lock().unwrap().last().unwrap(), "RefreshCheckout");
            }
            executor.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn settled_terminal_exit_respects_residency_ownership() {
        terminal_ownership_lifecycle_case(true).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn explicit_terminal_stop_respects_residency_ownership() {
        terminal_ownership_lifecycle_case(false).await;
    }

    // Reuse the real logical-checkout and executor transport fixtures above: a
    // boolean-only test cannot detect a surviving runtime blocking refresh.
    async fn workflow_spawn_transport_case(replace_existing: bool, fail_stop: bool) {
        use cairn_core::internal::backends::workflow_testing::{
            spawn_workflow_process, WorkflowSpawnParams,
        };
        use std::time::Duration;
        use tokio::sync::oneshot;

        let db = cairn_core_base::storage::migrated_test_db("workflow_redispatch.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let run_id = "workflow-redispatch";
        orch.db
            .local
            .execute(
                "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
             VALUES('workflow-redispatch','p','j','starting',1,1)",
                (),
            )
            .await
            .unwrap();
        let package = tempdir().unwrap();
        std::fs::write(package.path().join("package.json"), "{}").unwrap();
        let script = package.path().join("main.ts");
        let old_source = "throw new Error('old approval protocol');";
        let new_source = "export const approvalProtocol = 'current surface digest';";
        std::fs::write(
            &script,
            if replace_existing {
                old_source
            } else {
                new_source
            },
        )
        .unwrap();
        let tip = cairn_core::internal::fleet::residency::resolve_logical_commit(
            &orch,
            checkout.path(),
            "main",
        )
        .await
        .unwrap();
        let fence = ResidencyFence {
            holder: ResidencyHolder::Workflow {
                run_id: run_id.into(),
            },
            incarnation_id: "surviving-incarnation".into(),
            cell_epoch: 7,
        };
        let mut cell = test_terminal_slot(&fence);
        cell.path = checkout.path().to_string_lossy().into_owned();
        cell.repository = cell.path.clone();
        cell.last_sealed_commit = Some(tip.clone());
        let residency = cell.residency.as_mut().unwrap();
        residency.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: cell.path.clone(),
        };
        residency.current_base_commit = tip;
        let mut old_process = cell.occupancy.processes.remove("main").unwrap();
        old_process.kind = ResidentProcessKind::WorkflowRuntime {
            workflow: "redispatch-fixture".into(),
        };
        if replace_existing {
            cell.occupancy
                .processes
                .insert(run_id.into(), old_process.clone());
        }
        let pool = orch.fleet.clone();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let connection_generation = pool.attach_executor(sender);
        assert!(pool.set_executor_snapshot(
            "colocated",
            connection_generation,
            FleetSnapshot {
                cells: vec![cell.clone()],
                ..Default::default()
            },
            ExecutorSubstrateReport::default(),
        ));
        let operations = Arc::new(Mutex::new(Vec::new()));
        let logged = operations.clone();
        let captured = Arc::new(Mutex::new(None::<ResidentProcessSpec>));
        let started = captured.clone();
        let (stop_seen_tx, stop_seen_rx) = oneshot::channel();
        let (stop_ack_tx, mut stop_ack_rx) = oneshot::channel();
        let mut stop_seen_tx = Some(stop_seen_tx);
        let updated_script = script.clone();
        let executor = cairn_common::task::spawn(async move {
            let mut surviving = replace_existing;
            while let Some(message) = receiver.recv().await {
                let ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation,
                    ..
                } = message
                else {
                    continue;
                };
                let result = match operation {
                    ResidencyOperation::Acquire { request } => {
                        assert_eq!(request.holder, fence.holder);
                        logged.lock().unwrap().push("Acquire");
                        ResidencyResult::State { cell: cell.clone() }
                    }
                    ResidencyOperation::StopProcess {
                        fence: actual,
                        process_key,
                    } => {
                        assert_eq!(actual, fence);
                        assert_eq!(process_key, run_id);
                        assert!(surviving, "initial dispatch must not stop a process");
                        logged.lock().unwrap().push("StopProcess");
                        stop_seen_tx.take().unwrap().send(()).unwrap();
                        // Process a second request while stop is held, so a
                        // fire-and-forget stop cannot masquerade as awaiting it.
                        tokio::select! {
                            result = &mut stop_ack_rx => result.unwrap(),
                            message = receiver.recv() => panic!("operation before stop acknowledgement: {message:?}"),
                        }
                        if fail_stop {
                            ResidencyResult::Failed {
                                kind: ResidencyFailureKind::Process,
                                diagnostic: "injected stop failure".into(),
                                cell_outcome: None,
                                contended: false,
                            }
                        } else {
                            surviving = false;
                            cell.occupancy.processes.clear();
                            std::fs::write(&updated_script, new_source).unwrap();
                            // The old exit must not finalize the replacement.
                            pool.handle_executor_message(
                                "colocated",
                                connection_generation,
                                ExecutorMessage::ResidentProcessEvent {
                                    event: ResidentProcessEvent {
                                        holder: fence.holder.clone(),
                                        incarnation_id: fence.incarnation_id.clone(),
                                        cell_epoch: fence.cell_epoch,
                                        process_key,
                                        process_generation: 1,
                                        event: ResidentProcessEventKind::State {
                                            status: ResidentProcessStatus::Exited {
                                                finished_at_unix_ms: 2,
                                                exit_code: Some(1),
                                                restartable: true,
                                                executor_lost: false,
                                                evidence: None,
                                            },
                                        },
                                    },
                                },
                            );
                            logged.lock().unwrap().push("StopAcknowledged");
                            ResidencyResult::State { cell: cell.clone() }
                        }
                    }
                    ResidencyOperation::RefreshCheckout { .. } => {
                        assert!(!surviving, "refresh cannot run while old workflow is alive");
                        logged.lock().unwrap().push("RefreshCheckout");
                        ResidencyResult::State { cell: cell.clone() }
                    }
                    ResidencyOperation::StartProcess {
                        process_key,
                        kind,
                        process,
                        ..
                    } => {
                        assert!(!surviving, "same-key workflow is still alive");
                        assert_eq!(process_key, run_id);
                        assert_eq!(kind, old_process.kind);
                        logged.lock().unwrap().push("StartProcess");
                        *started.lock().unwrap() = Some(*process);
                        old_process.generation = 2;
                        cell.occupancy
                            .processes
                            .insert(process_key, old_process.clone());
                        ResidencyResult::State { cell: cell.clone() }
                    }
                    ResidencyOperation::Release { .. } => {
                        logged.lock().unwrap().push("Release");
                        ResidencyResult::Released {
                            holder: fence.holder.clone(),
                            cell_epoch: fence.cell_epoch,
                        }
                    }
                    other => panic!("unexpected workflow operation: {other:?}"),
                };
                pool.handle_executor_message(
                    "colocated",
                    connection_generation,
                    ExecutorMessage::ResidencyResponse {
                        correlation_id,
                        result,
                    },
                );
            }
        });
        let spawn_orch = orch.clone();
        let params = WorkflowSpawnParams {
            run_id: run_id.into(),
            workflow_id: "redispatch-fixture".into(),
            project_id: "p".into(),
            repository_path: checkout.path().into(),
            anchor_branch: "main".into(),
            branch_mode: "inherit".into(),
            package_path: package.path().into(),
            script_path: script,
            args_json: "{}".into(),
            turn_id: "unused-turn".into(),
            session_id: None,
            output_name: "return".into(),
            replace_existing,
        };
        let mut spawn =
            cairn_common::task::spawn(
                async move { spawn_workflow_process(&spawn_orch, params).await },
            );
        if replace_existing {
            tokio::time::timeout(Duration::from_secs(10), stop_seen_rx)
                .await
                .unwrap()
                .unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(50), &mut spawn)
                .await
                .is_err());
            assert_eq!(*operations.lock().unwrap(), ["Acquire", "StopProcess"]);
            stop_ack_tx.send(()).unwrap();
        }
        let result = tokio::time::timeout(Duration::from_secs(10), spawn)
            .await
            .unwrap()
            .unwrap();
        if fail_stop {
            assert!(result.unwrap_err().contains("injected stop failure"));
            assert_eq!(
                *operations.lock().unwrap(),
                ["Acquire", "StopProcess", "Release"]
            );
            assert!(captured.lock().unwrap().is_none());
        } else {
            result.unwrap();
            let expected = if replace_existing {
                vec![
                    "Acquire",
                    "StopProcess",
                    "StopAcknowledged",
                    "RefreshCheckout",
                    "StartProcess",
                ]
            } else {
                vec!["Acquire", "RefreshCheckout", "StartProcess"]
            };
            assert_eq!(*operations.lock().unwrap(), expected);
            let process = captured.lock().unwrap().take().unwrap();
            let asset = process
                .runtime_assets
                .iter()
                .find(|asset| asset.path == "workflow/main.ts")
                .unwrap();
            assert_eq!(
                asset.data,
                new_source.as_bytes(),
                "replacement must ship current package bytes"
            );
            assert!(process.args[1].contains("/workflow/main.ts"));
            assert_eq!(
                orch.db
                    .local
                    .query_text("SELECT status FROM runs WHERE id = ?1", (run_id,))
                    .await
                    .unwrap(),
                Some("live".into()),
                "the stopped runtime's exit must not finalize its replacement",
            );
        }
        executor.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn workflow_transport_redispatch_awaits_stop_before_refresh_and_ships_updated_assets() {
        workflow_spawn_transport_case(true, false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn workflow_transport_initial_dispatch_does_not_stop_a_process() {
        workflow_spawn_transport_case(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn workflow_transport_redispatch_stop_failure_releases_without_refresh_or_start() {
        workflow_spawn_transport_case(true, true).await;
    }

    async fn terminal_row_count(db: &LocalDb, slug: &str) -> i64 {
        db.query_one(
            "SELECT COUNT(*) FROM job_terminals WHERE slug = ?1",
            params![slug],
            |row| row.i64(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn immediate_executor_exit_finalizes_the_preinserted_terminal_once() {
        let db = cairn_core_base::storage::migrated_test_db("term_immediate_exit.db").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("fast");
        let (executor, _, _, _) =
            attach_fake_terminal_executor(&orch, fence, FakeTerminalStart::ImmediateExit);

        let session_id = spawn_terminal_session(
            &orch,
            CairnResource::NodeTerminal {
                project: "p".into(),
                number: 7,
                exec_seq: 2,
                node_id: "builder".into(),
                slug: "fast".into(),
            },
            target,
            String::new(),
            None,
            None,
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();

        let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
        assert_eq!(status, "exited");
        assert_eq!(code, Some(0));
        assert_eq!(emitter.events_named("pty-exit").len(), 1);
        executor.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn start_failure_rolls_back_row_session_handler_and_retained_lease() {
        for project_terminal in [false, true] {
            let db = cairn_core_base::storage::migrated_test_db("term_start_rollback.db").await;
            let orch = test_orchestrator(db);
            seed(&orch.db.local).await;
            let (mut target, mut fence) = test_terminal_target("fast");
            if project_terminal {
                fence.holder = ResidencyHolder::ProjectTerminals {
                    project_id: "p".into(),
                };
                target.lease = Some(fence.clone());
            }
            let residency_holder = fence.holder.storage_key().clone();
            let (executor, releases, _, _) =
                attach_fake_terminal_executor(&orch, fence, FakeTerminalStart::FailStart);

            let result = spawn_terminal_session(
                &orch,
                CairnResource::NodeTerminal {
                    project: "p".into(),
                    number: 7,
                    exec_seq: 2,
                    node_id: "builder".into(),
                    slug: "fast".into(),
                },
                target,
                String::new(),
                None,
                None,
                None,
                ResidentPtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .await;
            assert!(result.is_err());
            assert_eq!(terminal_row_count(&orch.db.local, "fast").await, 0);
            assert!(orch.pty_state.sessions.lock().unwrap().is_empty());
            assert!(!orch
                .pty_state
                .lifetime_handlers
                .lock()
                .unwrap()
                .keys()
                .any(|(candidate, _)| candidate == &residency_holder));
            if project_terminal {
                // Stopping the last process releases first; creation rollback
                // also attempts its fenced fallback release with no siblings.
                assert!(releases.load(AtomicOrdering::SeqCst) > 0);
            } else {
                assert_eq!(releases.load(AtomicOrdering::SeqCst), 0);
            }
            assert!(orch.pty_state.lifetime_handlers.lock().unwrap().is_empty());
            executor.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn missing_generation_binding_rolls_back_started_process_and_lease() {
        for project_terminal in [false, true] {
            let db = cairn_core_base::storage::migrated_test_db("term_persist_rollback.db").await;
            let orch = test_orchestrator(db);
            seed(&orch.db.local).await;
            let (mut target, mut fence) = test_terminal_target("fast");
            if project_terminal {
                fence.holder = ResidencyHolder::ProjectTerminals {
                    project_id: "p".into(),
                };
                target.lease = Some(fence.clone());
            }
            let (executor, releases, _, _) = attach_fake_terminal_executor(
                &orch,
                fence,
                FakeTerminalStart::DeleteBindingBeforeResponse,
            );

            let result = spawn_terminal_session(
                &orch,
                CairnResource::NodeTerminal {
                    project: "p".into(),
                    number: 7,
                    exec_seq: 2,
                    node_id: "builder".into(),
                    slug: "fast".into(),
                },
                target,
                String::new(),
                None,
                None,
                None,
                ResidentPtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .await;
            assert!(result
                .unwrap_err()
                .contains("terminal generation binding disappeared"));
            assert_eq!(terminal_row_count(&orch.db.local, "fast").await, 0);
            assert!(orch.pty_state.sessions.lock().unwrap().is_empty());
            if project_terminal {
                // Stopping the last process releases first; creation rollback
                // also attempts its fenced fallback release with no siblings.
                assert!(releases.load(AtomicOrdering::SeqCst) > 0);
            } else {
                assert_eq!(releases.load(AtomicOrdering::SeqCst), 0);
            }
            assert!(orch.pty_state.lifetime_handlers.lock().unwrap().is_empty());
            executor.abort();
        }
    }

    /// Point project `p` and job `j` at a real jj checkout so a NodeTerminal
    /// resolves to a managed job terminal on branch `main`.
    async fn seed_managed_job_terminal_checkout(orch: &Orchestrator, checkout: &std::path::Path) {
        seed(&orch.db.local).await;
        init_git_checkout(checkout);
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout);
        cairn_core_base::jj::ensure_project_store(&jj, &store, checkout).unwrap();
        let cp = checkout.to_string_lossy().into_owned();
        orch.db
            .local
            .execute(
                "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
                params![cp.as_str()],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET branch = 'main' WHERE id = 'j'", ())
            .await
            .unwrap();
    }

    fn node_terminal_resource(slug: &str) -> CairnResource {
        CairnResource::NodeTerminal {
            project: "p".into(),
            number: 7,
            exec_seq: 2,
            node_id: "builder".into(),
            slug: slug.into(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn create_job_terminal_acquires_refreshes_then_starts_in_order() {
        let db = cairn_core_base::storage::migrated_test_db("term_create_order.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let resource = node_terminal_resource("direct");
        let target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();
        let cell = terminal_slot_for_request(&request, checkout.path());
        let (executor, _releases, ops, start_process) =
            attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::ImmediateExit);

        create_interactive_terminal_from_resource(
            &orch,
            resource,
            None,
            "t".into(),
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .expect("creating a job terminal at a current head should succeed");

        let recorded = ops.lock().unwrap().clone();
        assert!(
            recorded.len() >= 3,
            "expected acquire, refresh, and start: {recorded:?}"
        );
        assert_eq!(
            &recorded[..3],
            &[
                "Acquire".to_string(),
                "RefreshCheckout".to_string(),
                "StartProcess".to_string()
            ],
            "the shell must not spawn until the checkout is refreshed to the tip"
        );
        // The managed cell is a detached-HEAD checkout, so the spawned shell must
        // carry the job's branch via CAIRN_WORKTREE_BRANCH for branch-keyed
        // tooling (`bun run changelog`) to resolve it. Pinned at the executor
        // boundary, mirroring the run path.
        let env = start_process
            .lock()
            .unwrap()
            .clone()
            .expect("StartProcess must carry a process specification")
            .env;
        // The env block appends over an inherited base (like PATH), so the last
        // occurrence is the effective value the executor applies.
        let branch = env
            .iter()
            .rev()
            .find(|(key, _)| key == "CAIRN_WORKTREE_BRANCH")
            .map(|(_, value)| value.as_str());
        assert_eq!(
            branch,
            Some("main"),
            "a job terminal's shell env must export the job's branch"
        );
        executor.abort();
    }

    /// The crash boundary this reconstruction exists to serve. An operator's
    /// terminal must be recognizable as one from the moment a process exists,
    /// because a host that dies mid-spawn leaves recovery nothing but the row.
    /// Titling the row in a follow-up update after the spawn returned left a
    /// window where a crash produced a titleless row, which recovery re-spawns as
    /// a one-shot — replaying the operator's command under `shell -c` and closing
    /// their terminal when it finished.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn interactive_terminal_row_states_its_mode_before_its_process_exists() {
        let db = cairn_core_base::storage::migrated_test_db("term_title_atomic.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let resource = node_terminal_resource("direct");
        let target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();
        let cell = terminal_slot_for_request(&request, checkout.path());
        let (executor, _releases, ops, _) = attach_fake_terminal_executor_with_cell(
            &orch,
            cell,
            FakeTerminalStart::RecordRowAtStart,
        );

        create_interactive_terminal_from_resource(
            &orch,
            resource,
            Some("bun dev:instance".into()),
            "Dev".into(),
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .expect("creating an operator terminal at a current head should succeed");

        let recorded = ops.lock().unwrap().clone();
        assert!(
            recorded.contains(&"row_title=Some(\"Dev\")".to_string()),
            "the row must already name its operator title when the process starts: {recorded:?}"
        );
        executor.abort();
    }

    /// The same contract one step later: a restart must re-mint a row that makes
    /// the same statement as the one it replaces. The re-insert hardcoded a NULL
    /// title, so an operator's terminal came back titleless even on an ordinary
    /// recovery — and the next one, reading that row, would take it for an agent
    /// one-shot and replay their command under `shell -c`.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn restarted_operator_terminal_keeps_its_title_and_its_bare_shell() {
        let db = cairn_core_base::storage::migrated_test_db("term_restart_title.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let resource = node_terminal_resource("direct");
        let target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();
        let cell = terminal_slot_for_request(&request, checkout.path());
        let fence = fence_from_cell(&cell);
        let (executor, _releases, _ops, start_process) =
            attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::StaysRunning);

        create_interactive_terminal_from_resource(
            &orch,
            resource,
            Some("bun dev:instance".into()),
            "Dev".into(),
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .expect("creating an operator terminal should succeed");

        // A host restart: the new runner holds no live session for the durable
        // row, so startup fences it into recovery before reconciling it.
        orch.pty_state.sessions.lock().unwrap().clear();
        crate::terminal_host::prepare_terminal_recovery(&orch)
            .await
            .unwrap();
        restart_terminal_process(&orch, fence, "direct", false)
            .await
            .expect("recovery restarts the terminal");

        let title: Option<String> = orch
            .db
            .local
            .query_opt(
                "SELECT title FROM job_terminals WHERE slug = 'direct'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten();
        assert_eq!(
            title.as_deref(),
            Some("Dev"),
            "a restarted operator terminal must still say it is one"
        );
        let spec = start_process
            .lock()
            .unwrap()
            .clone()
            .expect("the restart starts a process");
        assert!(
            spec.args.is_empty(),
            "a restarted operator terminal must come back as a bare shell, not a replay of their command: {:?}",
            spec.args
        );
        executor.abort();
    }

    /// A restart replaces the row and its session, and the terminal still answers
    /// to the run that created it.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_restarted_terminal_still_names_the_run_that_created_it() {
        let db = cairn_core_base::storage::migrated_test_db("term_restart_creator.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let resource = node_terminal_resource("direct");
        let target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();
        let cell = terminal_slot_for_request(&request, checkout.path());
        let fence = fence_from_cell(&cell);
        let (executor, _releases, _ops, _start_process) =
            attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::StaysRunning);

        create_terminal_from_resource(
            &orch,
            &resource,
            "sleep 100",
            None,
            None,
            TerminalPlacement {
                caller_run_id: Some("run-creator"),
                selector: None,
                restart_policy: RestartPolicy::Auto,
            },
        )
        .await
        .expect("creating an agent terminal should succeed");

        let creator = |orch: Orchestrator| async move {
            orch.db
                .local
                .query_opt(
                    "SELECT created_by_run_id FROM job_terminals WHERE slug = 'direct'",
                    (),
                    |row| row.opt_text(0),
                )
                .await
                .unwrap()
                .flatten()
        };
        assert_eq!(creator(orch.clone()).await.as_deref(), Some("run-creator"));

        orch.pty_state.sessions.lock().unwrap().clear();
        crate::terminal_host::prepare_terminal_recovery(&orch)
            .await
            .unwrap();
        restart_terminal_process(&orch, fence, "direct", false)
            .await
            .expect("recovery restarts the terminal");

        assert_eq!(creator(orch.clone()).await.as_deref(), Some("run-creator"));
        executor.abort();
    }

    async fn persisted_terminal_selector(db: &LocalDb, slug: &str) -> Option<ExecutorSelector> {
        let column: Option<String> = db
            .query_opt(
                "SELECT executor_selector FROM job_terminals WHERE slug = ?1",
                params![slug.to_string()],
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten();
        cairn_core::internal::fleet::residency::resident_selector_from_row(column.as_deref())
            .unwrap()
    }

    /// The executor a terminal was created with is part of it for as long as it
    /// lives. Its row carries the selector from the create, and a restart
    /// re-mints a row that still carries it, so the recovery after that one is
    /// placed by the same rule.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_terminal_keeps_the_executor_it_was_created_with_across_a_restart() {
        let db = cairn_core_base::storage::migrated_test_db("term_restart_selector.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let resource = node_terminal_resource("direct");
        let target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();
        let cell = terminal_slot_for_request(&request, checkout.path());
        let fence = fence_from_cell(&cell);
        let (executor, _releases, _ops, _start_process) =
            attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::StaysRunning);
        let selector = ExecutorSelector {
            os: Some(std::env::consts::OS.to_string()),
            ..ExecutorSelector::default()
        };

        create_terminal_from_resource(
            &orch,
            &resource,
            "sleep 100",
            None,
            None,
            TerminalPlacement {
                caller_run_id: None,
                selector: Some(&selector),
                restart_policy: RestartPolicy::Auto,
            },
        )
        .await
        .expect("a create naming the platform its environment is on starts");
        assert_eq!(
            persisted_terminal_selector(&orch.db.local, "direct").await,
            Some(selector.clone()),
            "the create must write the selector on the terminal's row"
        );

        orch.pty_state.sessions.lock().unwrap().clear();
        crate::terminal_host::prepare_terminal_recovery(&orch)
            .await
            .unwrap();
        restart_terminal_process(&orch, fence, "direct", false)
            .await
            .expect("recovery restarts the terminal");
        assert_eq!(
            persisted_terminal_selector(&orch.db.local, "direct").await,
            Some(selector),
            "a restarted terminal must still carry the executor it was created with"
        );
        executor.abort();
    }

    /// What a restart says where it happened: the machine it came back on, and,
    /// when honouring the terminal's selector moved its environment, where from.

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn create_job_terminal_fails_closed_without_spawning_on_refresh_failure() {
        let db = cairn_core_base::storage::migrated_test_db("term_create_fail_closed.db").await;
        let orch = test_orchestrator(db);
        let checkout = tempdir().unwrap();
        seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
        let resource = node_terminal_resource("direct");
        let target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        let request = terminal_residency_acquisition(&orch, &target)
            .await
            .unwrap();
        let cell = terminal_slot_for_request(&request, checkout.path());
        let (executor, releases, ops, start_process) =
            attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::FailRefresh);

        let result = create_interactive_terminal_from_resource(
            &orch,
            resource,
            None,
            "t".into(),
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await;

        assert!(
            result.is_err(),
            "a stale-head refresh failure must fail creation"
        );
        let recorded = ops.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec!["Acquire".to_string(), "RefreshCheckout".to_string()],
            "a failed refresh must leave the job home held"
        );
        assert_eq!(
            terminal_row_count(&orch.db.local, "direct").await,
            0,
            "no running terminal row may be inserted when creation fails closed"
        );
        assert_eq!(releases.load(AtomicOrdering::SeqCst), 0);
        assert!(start_process.lock().unwrap().is_none());
        assert!(orch.pty_state.sessions.lock().unwrap().is_empty());
        assert!(orch.pty_state.lifetime_handlers.lock().unwrap().is_empty());
        executor.abort();
    }

    #[test]
    fn finalize_marks_exited_retains_tail_and_is_idempotent() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_finalize_a.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));

        let mut ring = OutputRing::default();
        ring.push(b"all done\n");
        let buffer = Arc::new(Mutex::new(ring));
        let uri = node_uri();
        finalize_terminal_session(
            &orch,
            "s1",
            Some(0),
            &buffer,
            "sleep 100",
            Some("j".to_string()),
            "run-1",
            &uri,
            None,
        );

        let (status, code, tail) = block_on(read_terminal(&orch.db.local, "s1"));
        assert_eq!(status, "exited");
        assert_eq!(code, Some(0));
        assert!(tail.unwrap_or_default().contains("all done"));

        // A second finalize with a different code must not re-transition the row.
        finalize_terminal_session(
            &orch,
            "s1",
            Some(99),
            &buffer,
            "sleep 100",
            Some("j".to_string()),
            "run-1",
            &uri,
            None,
        );
        let (status2, code2, _) = block_on(read_terminal(&orch.db.local, "s1"));
        assert_eq!(status2, "exited");
        assert_eq!(
            code2,
            Some(0),
            "idempotent finalize must not overwrite the recorded exit code"
        );
    }

    /// Give job `j` a live agent session + run + active turn so a routed wake has
    /// a delivery target (mirrors the integration `seed_node`).
    async fn seed_live_turn(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO sessions(id, job_id, status, created_at, updated_at) VALUES('sess-live','j','active',1,1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode) VALUES('run-live','p','j','live','sess-live',1,1,'resume');
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at) VALUES('turn-live','sess-live','run-live','j',1,'running',1,1);
            UPDATE jobs SET current_session_id='sess-live', current_turn_id='turn-live' WHERE id='j';
            ",
        )
        .await
        .unwrap();
    }

    /// The output-wake subscribe must recover an exit that finalize already routed
    /// (and dropped) before the subscription existed. The caller's pre-persist
    /// `row` snapshot is stale (`None` here), so ONLY the post-persist status
    /// re-read can observe the exit. Removing that re-read makes this fail: the
    /// subscribe would register a watcher on the dead session and return
    /// `OutputPersisted`, leaving the one-shot subscription unconsumed.
    #[test]
    fn output_wake_reroutes_exit_observed_only_after_persist() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_output_reread.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        block_on(seed_live_turn(&orch.db.local));
        block_on(orch.db.local.execute(
            "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50, output_tail='boom' WHERE session_id='s1'",
            (),
        ))
        .unwrap();

        let uri = node_uri();
        let outcome = block_on(subscribe_terminal_output_wake_once(
            &orch,
            "j",
            "run-1",
            &uri,
            "ready",
            None,
            Some("s1"),
            "agent",
        ))
        .unwrap();
        assert!(
            matches!(outcome, TerminalWakeSubscriptionOutcome::ExitAlreadyQueued),
            "post-persist re-read must observe the already-exited terminal and route its exit"
        );

        let subs = block_on(
            cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
                &orch.db.local,
                "j",
            ),
        )
        .unwrap();
        assert!(
            !subs
                .iter()
                .any(|s| s.match_phrase.as_deref() == Some("ready")),
            "the routed exit must consume the newly persisted one-shot output subscription"
        );
    }

    /// The exit-only subscribe has the same recovery obligation: a fast exit that
    /// was routed-and-dropped before the subscription persisted must be recovered
    /// by the post-persist re-read, not left as a live `ExitSubscribed`.
    #[test]
    fn exit_wake_reroutes_exit_observed_only_after_persist() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_exit_reread.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        block_on(seed_live_turn(&orch.db.local));
        block_on(orch.db.local.execute(
            "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50, output_tail='boom' WHERE session_id='s1'",
            (),
        ))
        .unwrap();

        let uri = node_uri();
        let outcome = block_on(subscribe_terminal_exit_wake_once(
            &orch,
            "j",
            "run-1",
            &uri,
            None,
            Some("s1"),
            "agent",
        ))
        .unwrap();
        assert!(
            matches!(outcome, TerminalWakeSubscriptionOutcome::ExitAlreadyQueued),
            "post-persist re-read must observe the already-exited terminal and route its exit"
        );

        let subs = block_on(
            cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
                &orch.db.local,
                "j",
            ),
        )
        .unwrap();
        assert!(
            !subs.iter().any(|s| s.source_kind == "process"),
            "the routed exit must consume the newly persisted one-shot exit subscription"
        );
    }

    /// A runner-local PTY cannot survive runner replacement. Its durable row and
    /// one-shot exit subscription do survive, so startup must settle the row and
    /// replay the exit fact rather than waiting for an event from a dead reader.
    #[test]
    fn startup_reconciles_subscribed_runner_local_terminal_exit() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_startup_exit_reconcile.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        block_on(seed_live_turn(&orch.db.local));

        let uri = node_uri();
        let row = block_on(lookup_terminal_for_wake(
            &orch.db.local,
            &TerminalOwner::Job { job_id: "j".into() },
            "run-1",
        ))
        .unwrap()
        .unwrap();
        let outcome = block_on(subscribe_terminal_exit_wake_once(
            &orch,
            "j",
            "run-1",
            &uri,
            Some(&row),
            row.session_id.as_deref(),
            "agent",
        ))
        .unwrap();
        assert!(matches!(
            outcome,
            TerminalWakeSubscriptionOutcome::ExitSubscribed
        ));

        assert!(block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap() >= 1);
        let terminal = block_on(lookup_terminal_for_wake(
            &orch.db.local,
            &TerminalOwner::Job { job_id: "j".into() },
            "run-1",
        ))
        .unwrap()
        .unwrap();
        assert_eq!(terminal.status, "exited");
        assert!(terminal.exited_at.is_some());

        let subs = block_on(
            cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
                &orch.db.local,
                "j",
            ),
        )
        .unwrap();
        assert!(
            !subs
                .iter()
                .any(|sub| sub.source_ref.as_deref() == Some(uri.as_str())),
            "startup replay must consume the terminal's one-shot subscription"
        );
    }

    /// Project terminals are owned by the project row but their exit wake belongs
    /// to the creating agent job. Canonical-resource reconciliation must bridge
    /// that ownership split after a runner restart.
    #[test]
    fn startup_reconciles_subscribed_project_terminal_exit() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_project_startup_exit_reconcile.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        block_on(seed_live_turn(&orch.db.local));
        block_on(orch.db.local.execute(
            "INSERT INTO job_terminals
             (id, project_id, session_id, command, status, created_at, slug)
             VALUES('project-term', 'p', 'project-session', 'watch', 'running', 20, 'watch')",
            (),
        ))
        .unwrap();

        let uri = "cairn://p/p/terminal/watch";
        let facts =
            vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
        block_on(
            cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
                &orch.db.local,
                "j",
                "process",
                Some(uri),
                Some(&facts),
                "agent",
            ),
        )
        .unwrap();

        block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();
        let subs = block_on(
            cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
                &orch.db.local,
                "j",
            ),
        )
        .unwrap();
        assert!(
            !subs
                .iter()
                .any(|sub| sub.source_ref.as_deref() == Some(uri)),
            "project-terminal startup exit must consume the creating job's wake"
        );
    }

    /// Two creates of one slug that each passed the availability read, which
    /// runs before the insert's transaction. Whichever inserts second, in
    /// sequence or in a race the unique index settles, must be refused rather
    /// than delete the first one's running row as if it were a lingering exited
    /// one (cairn/6166). Looped, from two OS threads: two tasks on one test
    /// runtime did not interleave these transactions when measured.
    #[test]
    fn racing_creates_of_one_slug_never_delete_the_running_row() {
        use cairn_core_base::storage::RowExt;
        let runtime = cairn_core_base::storage::race_runtime();
        let db = runtime.block_on(cairn_core_base::storage::migrated_test_db(
            "term_slug_create_race.db",
        ));
        runtime.block_on(seed(&db));
        for round in 0..100 {
            let slug = format!("race-{round}");
            let (target, _) = test_terminal_target(&slug);
            let capture = new_capture(&node_terminal_resource(&slug), &target);
            let (rt, db_ref, target_ref, capture_ref) = (&runtime, &db, &target, &capture);
            let created: Vec<String> =
                cairn_core_base::storage::race_on_threads(["a", "b"].map(|who| {
                    let session = format!("{slug}-{who}");
                    move || {
                        rt.block_on(insert_terminal_resource(
                            db_ref,
                            target_ref,
                            &session,
                            "sleep 100",
                            (None, None),
                            capture_ref,
                            cairn_core_base::execution_outputs::CaptureRoots::home_only(),
                        ))
                        .map(|_| session)
                    }
                }))
                .into_iter()
                .filter_map(Result::ok)
                .collect();
            let running = runtime
                .block_on(db.query_all(
                    "SELECT session_id FROM job_terminals
                      WHERE job_id = 'j' AND slug = ?1 AND status = 'running'",
                    (slug.clone(),),
                    |row| row.text(0),
                ))
                .unwrap();
            assert_eq!(
                created.len(),
                1,
                "round {round}: exactly one create of a slug succeeds, got {created:?}"
            );
            assert_eq!(
                running, created,
                "round {round}: the create that succeeded owns the running row"
            );
        }
    }

    /// Reusing a slug must not transfer a prior incarnation's wake to the new
    /// process. Creation runs this reconciliation before replacing the exited row.
    #[test]
    fn terminal_slug_reuse_retires_previous_incarnation_wake() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_slug_reuse_wake_reconcile.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        block_on(seed_live_turn(&orch.db.local));

        let uri = node_uri();
        let resource = cairn_uri::parse_uri(&uri).unwrap();
        let target = block_on(resolve_terminal_resource_target(&orch.db.local, &resource)).unwrap();
        block_on(orch.db.local.execute(
            "UPDATE job_terminals SET status='recovering' WHERE session_id='s1'",
            (),
        ))
        .unwrap();
        assert!(
            block_on(ensure_terminal_slug_available(&orch.db.local, &target)).is_err(),
            "a recovering terminal still owns its slug and recovery fence"
        );

        block_on(orch.db.local.execute(
            "UPDATE job_terminals SET status='exited', exited_at=30 WHERE session_id='s1'",
            (),
        ))
        .unwrap();
        assert!(
            block_on(ensure_terminal_slug_available(&orch.db.local, &target)).is_ok(),
            "only an exited terminal releases its slug for replacement"
        );

        let facts =
            vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
        block_on(
            cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
                &orch.db.local,
                "j",
                "process",
                Some(&uri),
                Some(&facts),
                "agent",
            ),
        )
        .unwrap();
        assert_eq!(
            block_on(reconcile_exited_terminal_wakes(&orch, None)).unwrap(),
            1
        );

        block_on(
            orch.db
                .local
                .execute("DELETE FROM job_terminals WHERE session_id='s1'", ()),
        )
        .unwrap();
        block_on(orch.db.local.execute(
            "INSERT INTO job_terminals
             (id, job_id, session_id, command, status, created_at, slug)
             VALUES('replacement', 'j', 's2', 'new command', 'running', 40, 'run-1')",
            (),
        ))
        .unwrap();

        let subs = block_on(
            cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
                &orch.db.local,
                "j",
            ),
        )
        .unwrap();
        assert!(
            !subs
                .iter()
                .any(|sub| sub.source_ref.as_deref() == Some(uri.as_str())),
            "the replacement process must not inherit the prior incarnation's wake"
        );
    }

    const THREAD_TERMINAL_URI: &str = "cairn://p/p/thread-ux/terminal/origin-watch";

    /// Thread `thread-ux` in project `p`, its session job, and a live turn on
    /// that session, so a wake routed to the thread persists as a queued message.
    /// Returns the session job's id.
    async fn seed_live_thread(db: &LocalDb) -> String {
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
             VALUES('t-ux', 'p', 'thread-ux', 'active', 'none', 2, 2);",
        )
        .await
        .unwrap();
        let job_id = cairn_core::threads::ensure_thread_session(db, "t-ux")
            .await
            .unwrap();
        db.execute(
            "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
             SELECT 'run-thread', 'p', id, 'live', current_session_id, 1, 1, 'resume' FROM jobs WHERE id = ?1",
            params![job_id.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             SELECT 'turn-thread', current_session_id, 'run-thread', id, 1, 'running', 1, 1 FROM jobs WHERE id = ?1",
            params![job_id.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET current_turn_id = 'turn-thread' WHERE id = ?1",
            params![job_id.as_str()],
        )
        .await
        .unwrap();
        job_id
    }

    async fn subscribe_terminal_exit(db: &LocalDb, job_id: &str, uri: &str) {
        let facts =
            vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            db,
            job_id,
            "process",
            Some(uri),
            Some(&facts),
            "agent",
        )
        .await
        .unwrap();
    }

    async fn exit_wake_armed(db: &LocalDb, job_id: &str, uri: &str) -> bool {
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(db, job_id)
            .await
            .unwrap()
            .iter()
            .any(|sub| sub.source_ref.as_deref() == Some(uri))
    }

    /// The wake level of every terminal-exit message delivered to `job_id`,
    /// oldest first: `wake` for one that rouses its recipient, `passive` for one
    /// that only rides along with its next run.
    async fn terminal_exit_wake_levels(db: &LocalDb, job_id: &str) -> Vec<String> {
        db.query_all(
            "SELECT r.wake FROM messages m
               JOIN message_recipients r ON r.message_id = m.id
              WHERE r.recipient_job_id = ?1 AND m.content LIKE '%[Terminal exit]%'
              ORDER BY m.created_at, m.rowid",
            params![job_id.to_string()],
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    /// Every terminal-exit wake delivered to `job_id`, oldest first. A routed
    /// wake is persisted as a direct message addressed to its recipient.
    async fn terminal_exit_messages(db: &LocalDb, job_id: &str) -> Vec<String> {
        db.query_all(
            "SELECT m.content FROM messages m
               JOIN message_recipients r ON r.message_id = m.id
              WHERE r.recipient_job_id = ?1 AND m.content LIKE '%[Terminal exit]%'
              ORDER BY m.created_at, m.rowid",
            params![job_id.to_string()],
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    /// The production shape (cairn/4816): a thread's terminal whose row is gone,
    /// with its subscriber's one-shot exit wake still armed. The reconciler
    /// parsed thread terminal URIs as a `Thread` path and skipped every one, so
    /// the wake stayed armed across every restart. Startup must deliver it once,
    /// saying the terminal was lost, and a second startup must deliver nothing.
    #[test]
    fn startup_settles_absent_thread_terminal_wake_once() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_thread_absent_wake.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        let thread_job = block_on(seed_live_thread(&orch.db.local));
        block_on(subscribe_terminal_exit(
            &orch.db.local,
            &thread_job,
            THREAD_TERMINAL_URI,
        ));

        block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();

        assert!(
            !block_on(exit_wake_armed(
                &orch.db.local,
                &thread_job,
                THREAD_TERMINAL_URI
            )),
            "startup must consume a thread terminal's orphaned exit wake"
        );
        let messages = block_on(terminal_exit_messages(&orch.db.local, &thread_job));
        assert_eq!(messages.len(), 1, "exactly one exit wake: {messages:?}");

        block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();
        // Lost as of now, so the loss is fresh news and wakes its subscriber.
        assert_eq!(
            block_on(terminal_exit_wake_levels(&orch.db.local, &thread_job)),
            vec!["wake".to_string()]
        );

        block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();
        assert_eq!(
            block_on(terminal_exit_messages(&orch.db.local, &thread_job)).len(),
            1,
            "a second startup must not deliver the same exit again"
        );
    }

    /// A thread's session with an exited `origin-watch` terminal whose exit
    /// landed `exited_ago` seconds ago and whose exit wake is still armed.
    /// Returns the session job.
    fn seed_exited_thread_terminal(orch: &Orchestrator, exited_ago: i64) -> String {
        block_on(seed(&orch.db.local));
        let thread_job = block_on(seed_live_thread(&orch.db.local));
        let exited_at = chrono::Utc::now().timestamp() - exited_ago;
        block_on(orch.db.local.execute(
            "INSERT INTO job_terminals
             (id, job_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
             VALUES('thread-term', ?1, 'thread-session', 'watch', 'exited', 0, ?2, ?3, 'origin-watch', 'last line')",
            params![thread_job.as_str(), exited_at - 10, exited_at],
        ))
        .unwrap();
        block_on(subscribe_terminal_exit(
            &orch.db.local,
            &thread_job,
            THREAD_TERMINAL_URI,
        ));
        thread_job
    }

    /// The binding no-flood rule (cairn/4816 #2): an exit more than a day old
    /// when Cairn finally settles it is delivered passively. It is recorded
    /// where the recipient reads and consumes the one-shot, but wakes nothing,
    /// so the first startup's backlog of weeks-old exits spends no turns.
    #[test]
    fn startup_settles_a_stale_thread_terminal_exit_passively() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_thread_stale_exit_wake.db",
        ));
        let orch = test_orchestrator(db);
        let thread_job = seed_exited_thread_terminal(&orch, 2 * 24 * 60 * 60);

        block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();

        assert!(
            !block_on(exit_wake_armed(
                &orch.db.local,
                &thread_job,
                THREAD_TERMINAL_URI
            )),
            "a passive settlement must still consume the one-shot"
        );
        let messages = block_on(terminal_exit_messages(&orch.db.local, &thread_job));
        assert_eq!(messages.len(), 1, "exactly one exit message: {messages:?}");
        assert_eq!(
            block_on(terminal_exit_wake_levels(&orch.db.local, &thread_job)),
            vec!["passive".to_string()],
            "a stale exit must ride along, not wake its recipient"
        );
    }

    /// The `rs/host` shape: a thread terminal whose row survived as `exited`
    /// while its exit wake never routed. Startup replays the row's own exit,
    /// and an exit inside the staleness window wakes its subscriber.
    #[test]
    fn startup_settles_exited_thread_terminal_wake() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_thread_exited_wake.db",
        ));
        let orch = test_orchestrator(db);
        let thread_job = seed_exited_thread_terminal(&orch, 60);

        block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();

        assert!(!block_on(exit_wake_armed(
            &orch.db.local,
            &thread_job,
            THREAD_TERMINAL_URI
        )));
        let messages = block_on(terminal_exit_messages(&orch.db.local, &thread_job));
        assert_eq!(messages.len(), 1, "exactly one exit wake: {messages:?}");
        assert!(messages[0].contains("last line"), "{}", messages[0]);
        assert_eq!(
            block_on(terminal_exit_wake_levels(&orch.db.local, &thread_job)),
            vec!["wake".to_string()],
            "an exit inside the staleness window wakes its recipient"
        );
    }

    /// A terminal owned by job `j` (an issue node) or by the `thread-ux` thread's
    /// session, as `(owner job, resource, residency fence)`.
    async fn recoverable_terminal_owner(
        orch: &Orchestrator,
        on_thread: bool,
    ) -> (String, CairnResource, ResidencyFence) {
        seed_node_with_live_turn(orch).await;
        let (job_id, resource) = if on_thread {
            let job_id = seed_live_thread(&orch.db.local).await;
            let resource = cairn_uri::parse_uri("cairn://p/p/thread-ux/terminal/watch")
                .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
                .unwrap();
            (job_id, resource)
        } else {
            ("j".to_string(), node_terminal_resource("watch"))
        };
        let fence = ResidencyFence {
            holder: ResidencyHolder::Job {
                job_id: job_id.clone(),
            },
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
        };
        (job_id, resource, fence)
    }

    async fn seed_node_with_live_turn(orch: &Orchestrator) {
        seed(&orch.db.local).await;
        seed_live_turn(&orch.db.local).await;
    }

    async fn terminal_row_by_slug(
        db: &LocalDb,
        job_id: &str,
        slug: &str,
    ) -> Option<(String, String, Option<String>)> {
        db.query_opt(
            "SELECT status, session_id, exit_reason FROM job_terminals WHERE job_id = ?1 AND slug = ?2",
            params![job_id.to_string(), slug.to_string()],
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap()
    }

    /// The loss path behind cairn/4816. Recovery's restart replaced the
    /// terminal's row, the start failed, and rollback deleted the replacement:
    /// no row, an armed wake, and a reconcile loop that only logged the failure.
    /// A restart that cannot start the terminal must instead leave it `exited`
    /// with the failure as its reason and deliver its exit wake once.
    async fn failed_recovery_restart_case(on_thread: bool, db_name: &str) {
        let db = cairn_core_base::storage::migrated_test_db(db_name).await;
        let orch = test_orchestrator(db);
        let (job_id, resource, fence) = recoverable_terminal_owner(&orch, on_thread).await;
        let uri = resource.to_uri();
        let (executor, _, _, _) =
            attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
        spawn_job_terminal_for_test(&orch, resource, &job_id, "sleep 100", fence.clone())
            .await
            .expect("the terminal starts");
        subscribe_terminal_exit(&orch.db.local, &job_id, &uri).await;

        // A runner restart: the durable row survives, its session does not.
        orch.pty_state.sessions.lock().unwrap().clear();
        crate::terminal_host::prepare_terminal_recovery(&orch)
            .await
            .unwrap();
        // The executor comes back holding the environment, but the terminal
        // will not start in it again.
        executor.abort();
        let (executor, _, _, _) =
            attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::FailStart);
        crate::terminal_host::reconcile_terminal_lifecycle(&orch)
            .await
            .unwrap();

        let (status, _, reason) = terminal_row_by_slug(&orch.db.local, &job_id, "watch")
            .await
            .expect("a failed restart must keep the terminal's row, not delete it");
        assert_eq!(status, "exited");
        reason.expect("the settled row says why it ended");
        assert!(
            !exit_wake_armed(&orch.db.local, &job_id, &uri).await,
            "the failed restart must consume the terminal's exit wake"
        );
        let messages = terminal_exit_messages(&orch.db.local, &job_id).await;
        let watch: Vec<_> = messages
            .iter()
            .filter(|message| message.contains("`watch`"))
            .collect();
        assert_eq!(watch.len(), 1, "exactly one exit wake: {messages:?}");

        // The settled terminal is history now: another tick delivers nothing.
        crate::terminal_host::reconcile_terminal_lifecycle(&orch)
            .await
            .unwrap();
        assert_eq!(
            terminal_exit_messages(&orch.db.local, &job_id)
                .await
                .iter()
                .filter(|message| message.contains("`watch`"))
                .count(),
            1
        );
        executor.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failed_recovery_restart_settles_the_terminal_instead_of_deleting_it() {
        failed_recovery_restart_case(false, "term_failed_restart_node.db").await;
    }

    /// A failed restart whose row a concurrent restart already replaced settles
    /// nothing: the live replacement under the slug is that other restart's
    /// terminal, not the row this one failed to start.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_restart_never_settles_a_live_replacement_under_its_slug() {
        let db =
            cairn_core_base::storage::migrated_test_db("term_failed_restart_live_peer.db").await;
        let orch = test_orchestrator(db);
        let (job_id, resource, fence) = recoverable_terminal_owner(&orch, false).await;
        let uri = resource.to_uri();
        let (executor, _, _, _) =
            attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
        let live = spawn_job_terminal_for_test(&orch, resource, &job_id, "sleep 100", fence)
            .await
            .expect("the terminal starts");
        let owner = TerminalOwner::Job {
            job_id: job_id.clone(),
        };

        let refused = restart_spawn_or_settle(
            &orch,
            &owner,
            "watch",
            &uri,
            "t-replaced-already",
            Err("start refused".into()),
        )
        .await;

        assert_eq!(refused, Err("start refused".to_string()));
        let (status, session_id, reason) = terminal_row_by_slug(&orch.db.local, &job_id, "watch")
            .await
            .expect("the live terminal keeps its row");
        assert_eq!(status, "running");
        assert_eq!(session_id, live);
        assert_eq!(reason, None);
        executor.abort();
    }

    /// A restart that succeeds keeps the terminal's exit wake: the subscription
    /// is keyed on the terminal's canonical URI, which outlives the session the
    /// restart replaces, and the restarted process's exit delivers it once.
    #[tokio::test(flavor = "multi_thread")]
    async fn recovered_terminal_keeps_its_exit_wake_across_the_new_session() {
        let db = cairn_core_base::storage::migrated_test_db("term_rearm_keeps_wake.db").await;
        let orch = test_orchestrator(db);
        let (job_id, resource, fence) = recoverable_terminal_owner(&orch, false).await;
        let uri = resource.to_uri();
        let (executor, _, _, _) =
            attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
        let first =
            spawn_job_terminal_for_test(&orch, resource, &job_id, "sleep 100", fence.clone())
                .await
                .expect("the terminal starts");
        subscribe_terminal_exit(&orch.db.local, &job_id, &uri).await;

        // Recovery re-adopts a surviving process rather than restarting it.
        // Model the lost process explicitly so this exercises a new session.
        let stopped = orch
            .fleet
            .operate_residency(
                &orch,
                ResidencyOperation::StopProcess {
                    fence: fence.clone(),
                    process_key: first.clone(),
                },
            )
            .await;
        assert!(matches!(stopped, ResidencyResult::State { .. }));
        orch.pty_state.sessions.lock().unwrap().clear();
        crate::terminal_host::prepare_terminal_recovery(&orch)
            .await
            .unwrap();
        crate::terminal_host::reconcile_terminal_lifecycle(&orch)
            .await
            .unwrap();

        let (status, restarted, _) = terminal_row_by_slug(&orch.db.local, &job_id, "watch")
            .await
            .expect("the restarted terminal has a row");
        assert_eq!(status, "running");
        assert_ne!(restarted, first, "the restart runs a new session");
        assert!(
            exit_wake_armed(&orch.db.local, &job_id, &uri).await,
            "the restart must leave the terminal's exit wake armed"
        );
        assert!(terminal_exit_messages(&orch.db.local, &job_id)
            .await
            .iter()
            .all(|message| !message.contains("`watch`")));

        // The restarted process exits, delivered as the fleet delivers it.
        let handler = orch
            .pty_state
            .lifetime_handlers
            .lock()
            .unwrap()
            .get(&(fence.holder.storage_key(), restarted.clone()))
            .cloned()
            .expect("the restarted session has an exit handler");
        handler(ResidentProcessEvent {
            holder: fence.holder.clone(),
            incarnation_id: fence.incarnation_id.clone(),
            cell_epoch: fence.cell_epoch,
            process_key: restarted.clone(),
            process_generation: 1,
            event: ResidentProcessEventKind::State {
                status: ResidentProcessStatus::Exited {
                    finished_at_unix_ms: 2,
                    exit_code: Some(0),
                    restartable: true,
                    executor_lost: false,
                    evidence: None,
                },
            },
        });

        assert!(!exit_wake_armed(&orch.db.local, &job_id, &uri).await);
        let messages = terminal_exit_messages(&orch.db.local, &job_id).await;
        let watch: Vec<_> = messages
            .iter()
            .filter(|message| message.contains("`watch`"))
            .collect();
        assert_eq!(watch.len(), 1, "exactly one exit wake: {messages:?}");
        executor.abort();
    }

    /// The re-arm a recovery restart makes after the owner was proven gone: the
    /// row it replaces already reads `exited`. Creation's slug-reuse reconcile
    /// used to treat that as a previous incarnation and spend the wake before
    /// the restarted process existed, leaving it with no subscriber.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovery_restart_does_not_retire_its_own_terminals_wake() {
        let db = cairn_core_base::storage::migrated_test_db("term_rearm_own_wake.db").await;
        let orch = test_orchestrator(db);
        let (job_id, resource, fence) = recoverable_terminal_owner(&orch, false).await;
        let uri = resource.to_uri();
        let (executor, _, _, _) =
            attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
        let first = spawn_job_terminal_for_test(
            &orch,
            resource.clone(),
            &job_id,
            "sleep 100",
            fence.clone(),
        )
        .await
        .expect("the terminal starts");
        subscribe_terminal_exit(&orch.db.local, &job_id, &uri).await;
        orch.db
            .local
            .execute(
                "UPDATE job_terminals SET status = 'exited', exited_at = 30 WHERE session_id = ?1",
                params![first.as_str()],
            )
            .await
            .unwrap();
        let replaced: String = orch
            .db
            .local
            .query_one(
                "SELECT id FROM job_terminals WHERE session_id = ?1",
                params![first.as_str()],
                |row| row.text(0),
            )
            .await
            .unwrap();

        let mut target = resolve_terminal_resource_target(&orch.db.local, &resource)
            .await
            .unwrap();
        target.lease = Some(fence.clone());
        target.cwd = "/cell".into();
        target.replaces = Some(replaced);
        spawn_terminal_session(
            &orch,
            resource,
            target,
            "sleep 100".into(),
            None,
            None,
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .expect("the restart starts the terminal again");

        assert!(
            exit_wake_armed(&orch.db.local, &job_id, &uri).await,
            "a recovery restart must not spend its own terminal's exit wake"
        );
        assert!(terminal_exit_messages(&orch.db.local, &job_id)
            .await
            .iter()
            .all(|message| !message.contains("`watch`")));
        executor.abort();
    }

    #[test]
    fn resolve_task_terminal_targets_child_job_and_scopes_slug_collisions() {
        let db = block_on(cairn_core_base::storage::migrated_test_db(
            "term_resolve_task.db",
        ));
        let orch = test_orchestrator(db);
        block_on(seed(&orch.db.local));
        let resource = CairnResource::TaskTerminal {
            project: "p".to_string(),
            number: 7,
            exec_seq: 2,
            node_id: "builder".to_string(),
            task_name: "Explore".to_string(),
            slug: "run-1".to_string(),
        };

        let target = block_on(resolve_terminal_resource_target(&orch.db.local, &resource)).unwrap();
        assert_eq!(target.job_id.as_deref(), Some("task-j"));
        assert_eq!(target.slug, "run-1");
        assert!(block_on(ensure_terminal_slug_available(&orch.db.local, &target)).is_err());

        let parent_resource = CairnResource::NodeTerminal {
            project: "p".to_string(),
            number: 7,
            exec_seq: 2,
            node_id: "builder".to_string(),
            slug: "task-only".to_string(),
        };
        let parent_target = block_on(resolve_terminal_resource_target(
            &orch.db.local,
            &parent_resource,
        ))
        .unwrap();
        assert!(block_on(ensure_terminal_slug_available(
            &orch.db.local,
            &parent_target
        ))
        .is_ok());
    }

    /// Regression: synthetic Cairn messages (fence denials, restart notices) are
    /// emitted through `emit_terminal_data`, which must tee them into the
    /// persisted log too — otherwise a post-exit read, which prefers the log over
    /// `output_tail`, would drop exactly the diagnostic output that explains a
    /// fence denial.
    #[test]
    fn emit_terminal_data_tees_into_the_log() {
        use cairn_core_base::services::testing::CapturingEmitter;

        let output_id = cairn_core_base::execution_outputs::mint_output_id();
        let emitter = CapturingEmitter::new();
        let buffer = Arc::new(Mutex::new(OutputRing::default()));
        let log = Arc::new(Mutex::new(Some(
            cairn_core_base::execution_outputs::TerminalLog::open(&output_id),
        )));

        let denial = "\r\nDenied by agent fence policy (fence: deny): touch /etc/x\r\n";
        emit_terminal_data(&emitter, "sess", denial, &buffer, &log);
        if let Ok(mut guard) = log.lock() {
            if let Some(l) = guard.as_mut() {
                l.flush();
            }
        }

        // Landed in the ring buffer (and hence `output_tail`)...
        let buffered: Vec<u8> = buffer.lock().unwrap().iter().copied().collect();
        assert!(String::from_utf8_lossy(&buffered).contains("Denied by agent fence policy"));
        // ...and in the retained capture, so a post-exit read still shows it.
        let logged = cairn_core_base::execution_outputs::read_capture(&output_id).unwrap();
        assert!(
            String::from_utf8_lossy(&logged).contains("Denied by agent fence policy"),
            "synthetic fence message must persist to the capture"
        );
        cairn_core_base::execution_outputs::remove_capture_file(&output_id);
    }

    /// The disposition of an involuntarily stopped terminal, stated as one rule.
    /// A terminal someone asked to keep running is started again by the
    /// substrate when its executor comes back, which is why no surface offers to
    /// do it by hand — and the rule is bounded, so a terminal that dies of its
    /// own restart is left stopped rather than started forever.
    #[test]
    fn recovery_answers_an_executor_loss_once_and_then_leaves_the_terminal_stopped() {
        let pty_state = cairn_core_base::services::PtyState::default();
        let terminal = "cairn://p/cairn/1/1/builder/terminal/tests";

        // An ordinary exit is a terminal that finished, not one to start again.
        assert!(!terminal_should_recover(&pty_state, false, terminal));
        // An executor going away is not the terminal finishing.
        assert!(terminal_should_recover(&pty_state, true, terminal));

        // Once Cairn has started it again, the next involuntary death inside the
        // settle window is that restart failing, and it stays stopped.
        pty_state.note_terminal_restart(terminal);
        assert!(!terminal_should_recover(&pty_state, true, terminal));

        // A sibling terminal in the same environment is judged on its own
        // history, not on this one's.
        assert!(terminal_should_recover(
            &pty_state,
            true,
            "cairn://p/cairn/1/1/builder/terminal/dev"
        ));
    }

    /// One death can be delivered more than once: the fleet synthesizes a
    /// process event from every snapshot still carrying the exited entry, and
    /// the executor reports the exit itself. Only the first delivery finds a
    /// running row to move, so the danger is that every later one reads its own
    /// no-op as recovery declining the terminal — and finalizing releases the
    /// environment, which is the one step of this that cannot be undone: a cell
    /// handed back to the pool is not something an in-flight restart can
    /// reclaim. Every answer other than a successful fence therefore has to
    /// leave the terminal alone.
    #[test]
    fn only_the_delivery_that_fences_a_terminal_may_act_on_it() {
        use crate::terminal_host::TerminalRecovery;

        // The delivery that moves the row owns the outcome.
        assert_eq!(
            exit_disposition(true, Some(Ok(TerminalRecovery::Fenced))),
            ExitDisposition::Recover
        );

        // A second delivery of the same death finds the terminal already
        // recovering. It must not finalize, must not release the environment
        // the pending restart starts into, and must not announce a stop that
        // the first delivery already announced differently.
        assert_eq!(
            exit_disposition(true, Some(Ok(TerminalRecovery::AlreadyRecovering))),
            ExitDisposition::LeaveAlone
        );

        // A database that would not take the fence is answered the same way and
        // for the stronger reason: a terminal still holding its environment can
        // be recovered later, one whose environment was released cannot.
        assert_eq!(
            exit_disposition(
                true,
                Some(Err(cairn_core_base::storage::DbError::Row(
                    "database is locked".into()
                )))
            ),
            ExitDisposition::LeaveAlone
        );

        // A row that settled by some other path is genuinely nothing recovery
        // holds, so the ordinary ending applies.
        assert_eq!(
            exit_disposition(true, Some(Ok(TerminalRecovery::NotRecoverable))),
            ExitDisposition::Finalize
        );

        // An ordinary exit, or a restart that did not hold, never consults
        // recovery at all: the terminal is over.
        assert_eq!(exit_disposition(false, None), ExitDisposition::Finalize);
    }

    use crate::terminal_host::{
        confirm_suspected_loss, judge_terminal_process, reconcile_running_terminal_liveness,
        ProcessLoss, ProcessLossWatch, ResidentTerminalBinding, TerminalLiveness,
    };
    use cairn_core::internal::fleet::SnapshotReceipt;

    /// The cell an executor advertises for the terminal fixture's environment,
    /// holding one process at `epoch` in `status`.
    fn cell_holding(
        fence: &ResidencyFence,
        process_key: &str,
        epoch: u64,
        generation: u64,
        status: ResidentProcessStatus,
    ) -> PersistentCellState {
        let mut cell = test_terminal_slot(fence);
        cell.cell_epoch = epoch;
        cell.executor_id = "colocated".into();
        cell.executor_display_name = Some("bgsrv-ub".into());
        let mut process = cell
            .occupancy
            .processes
            .remove("main")
            .expect("terminal fixture process");
        process.generation = generation;
        process.status = status;
        cell.occupancy
            .processes
            .insert(process_key.to_string(), process);
        cell
    }

    fn running_status() -> ResidentProcessStatus {
        ResidentProcessStatus::Running {
            started_at_unix_ms: 1,
            process_group_id: Some(4242),
            ownership: None,
        }
    }

    /// The fixture environment before any terminal has started in it.
    fn pre_start_cell(fence: &ResidencyFence) -> PersistentCellState {
        let mut cell = test_terminal_slot(fence);
        cell.occupancy.processes.clear();
        cell
    }

    /// Answer one fenced operation from the executor's own state, the way
    /// `cairn-exec` does: a fence naming no residency here is `NotFound`, one
    /// naming another epoch or incarnation is `StaleEpoch`, a renewal of a
    /// residency that is not active is refused, and anything else answers with
    /// the cell as it is now.
    fn answer_fenced(
        cell: &mut PersistentCellState,
        operation: ResidencyOperation,
    ) -> ResidencyResult {
        let failed = |kind, diagnostic: &str| ResidencyResult::Failed {
            kind,
            diagnostic: diagnostic.into(),
            cell_outcome: None,
            contended: false,
        };
        let fence = match &operation {
            ResidencyOperation::StartProcess { fence, .. }
            | ResidencyOperation::Renew { fence }
            | ResidencyOperation::StopProcess { fence, .. }
            | ResidencyOperation::Release { fence } => fence.clone(),
            _ => return ResidencyResult::State { cell: cell.clone() },
        };
        let active = match cell
            .residency
            .as_ref()
            .filter(|residency| residency.holder == fence.holder)
        {
            None => return failed(ResidencyFailureKind::NotFound, "residency not found"),
            Some(residency)
                if cell.cell_epoch != fence.cell_epoch
                    || residency.incarnation_id != fence.incarnation_id =>
            {
                return failed(ResidencyFailureKind::StaleEpoch, "stale residency fence")
            }
            Some(residency) => residency.phase == ResidencyPhase::Active,
        };
        match operation {
            ResidencyOperation::StartProcess { process_key, .. } => {
                let mut process = test_terminal_slot(&fence)
                    .occupancy
                    .processes
                    .remove("main")
                    .expect("terminal fixture process");
                process.status = running_status();
                cell.occupancy.processes.insert(process_key, process);
                if let Some(residency) = cell.residency.as_mut() {
                    residency.state_revision += 1;
                }
            }
            ResidencyOperation::Renew { .. } if !active => {
                return failed(
                    ResidencyFailureKind::InvalidState,
                    "only an active residency may be renewed",
                )
            }
            _ => {}
        }
        ResidencyResult::State { cell: cell.clone() }
    }

    /// A fake executor that keeps one cell's real state and answers fenced
    /// operations from it, but advertises that state only when the test calls
    /// [`Self::post`]. Withholding snapshots is how a test leaves the fleet's
    /// cached advertisement stale while the executor itself moves on.
    struct StatefulExecutor {
        orch: Orchestrator,
        generation: u64,
        cell: Arc<Mutex<PersistentCellState>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl StatefulExecutor {
        /// An executor that ends each resident PTY's output, as every current
        /// executor does.
        fn attach(orch: &Orchestrator, cell: PersistentCellState) -> Self {
            Self::attach_reporting(orch, cell, true)
        }

        /// An executor built before the output end, which never sends one.
        fn attach_predating_output_end(orch: &Orchestrator, cell: PersistentCellState) -> Self {
            Self::attach_reporting(orch, cell, false)
        }

        fn attach_reporting(
            orch: &Orchestrator,
            cell: PersistentCellState,
            ends_output: bool,
        ) -> Self {
            let pool: Arc<Fleet> = orch.fleet.clone();
            let (sender, mut receiver) = mpsc::unbounded_channel();
            let generation = if ends_output {
                pool.attach_executor_ending_output(sender)
            } else {
                pool.attach_executor(sender)
            };
            let cell = Arc::new(Mutex::new(cell));
            let state = cell.clone();
            let task = cairn_common::task::spawn(async move {
                while let Some(message) = receiver.recv().await {
                    let ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation,
                        ..
                    } = message
                    else {
                        continue;
                    };
                    let result = answer_fenced(&mut state.lock().unwrap(), operation);
                    pool.handle_executor_message(
                        "colocated",
                        generation,
                        ExecutorMessage::ResidencyResponse {
                            correlation_id,
                            result,
                        },
                    );
                }
            });
            let executor = Self {
                orch: orch.clone(),
                generation,
                cell,
                task,
            };
            executor.post();
            executor
        }

        /// Deliver one snapshot of the executor's current state.
        fn post(&self) {
            let cell = self.cell.lock().unwrap().clone();
            self.orch.fleet.set_executor_snapshot(
                "colocated",
                self.generation,
                FleetSnapshot {
                    cells: vec![cell],
                    ..Default::default()
                },
                ExecutorSubstrateReport::default(),
            );
        }

        /// Change the executor's own state without advertising it.
        fn mutate(&self, change: impl FnOnce(&mut PersistentCellState)) {
            change(&mut self.cell.lock().unwrap());
        }
    }

    impl Drop for StatefulExecutor {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn spawn_node_terminal(
        orch: &Orchestrator,
        target: TerminalResourceTarget,
        command: &str,
    ) -> String {
        spawn_terminal_session(
            orch,
            CairnResource::NodeTerminal {
                project: "p".into(),
                number: 7,
                exec_seq: 2,
                node_id: "builder".into(),
                slug: target.slug.clone(),
            },
            target,
            command.into(),
            None,
            None,
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap()
    }

    async fn exit_reason(db: &LocalDb, session_id: &str) -> Option<String> {
        db.query_opt(
            "SELECT exit_reason FROM job_terminals WHERE session_id = ?1",
            params![session_id.to_string()],
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten()
    }

    /// The review finding on cairn/4977. The fleet's cached advertisement can
    /// predate a terminal's start and then stop refreshing while the link stays
    /// up, so it shows the new process as absent for as long as nothing new
    /// arrives. Re-reading that same cache is not evidence, however long it
    /// goes on: only the executor's own fresh answer is. When that answer later
    /// says the process really is gone, the terminal settles.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stale_pre_start_snapshot_never_settles_a_live_terminal() {
        let db = cairn_core_base::storage::migrated_test_db("term_stale_pre_start.db").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("tests");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, target, "cargo test --release").await;

        // The executor runs the process; the cached advertisement, taken before
        // the start and never refreshed, does not show it.
        assert!(
            executor
                .cell
                .lock()
                .unwrap()
                .occupancy
                .processes
                .contains_key(&session_id),
            "the executor's own state holds the live terminal's process"
        );
        assert!(
            !orch.fleet.snapshot().cells[0]
                .occupancy
                .processes
                .contains_key(&session_id),
            "the cached advertisement predates the start"
        );

        let mut watch = ProcessLossWatch::default();
        for _ in 0..5 {
            assert_eq!(
                reconcile_running_terminal_liveness(&orch, &mut watch)
                    .await
                    .unwrap(),
                0,
                "a stale advertisement is a suspicion the executor answers, not a verdict"
            );
        }
        assert_eq!(
            read_terminal(&orch.db.local, &session_id).await.0,
            "running"
        );
        assert_eq!(exit_reason(&orch.db.local, &session_id).await, None);
        assert!(emitter.events_named("pty-exit").is_empty());

        // Now the process is genuinely gone from the executor, still with no
        // snapshot to say so.
        executor.mutate(|cell| {
            cell.occupancy.processes.remove(&session_id);
        });
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            1
        );
        let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
        assert_eq!(status, "exited");
        assert_eq!(code, None);
        exit_reason(&orch.db.local, &session_id).await.unwrap();
        assert_eq!(emitter.events_named("pty-exit").len(), 1);
    }

    /// cairn/4977, replayed. An executor restarts under a running `cargo test`:
    /// the restarted executor adopts the environment's cell at the next epoch and
    /// reports the process lost, but only under that new epoch, which the
    /// terminal's own exit handler (fenced to the epoch it started in) discards.
    /// Nothing else ever looked at a running row, so the terminal said
    /// `running` indefinitely and an agent waiting on its exit waited with it.
    /// The executor's refusal of the terminal's stale fence confirms the loss,
    /// and the terminal settles with a typed reason that releases the wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_terminal_whose_executor_restarted_under_it_settles_as_process_lost() {
        let db = cairn_core_base::storage::migrated_test_db("term_process_lost.db").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("tests");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id =
            spawn_node_terminal(&orch, target, "cargo test provider_limit_holds").await;
        executor.post();

        let wait = cairn_common::task::spawn(crate::handlers::owned_wait::trigger(
            orch.clone(),
            orch.db.local.clone(),
            cairn_core::runs::durable_suspend::Record {
                id: "wait-1".into(),
                job_id: "j".into(),
                run_id: "run-1".into(),
                session_id: "session-1".into(),
                turn_id: "turn-1".into(),
                tool_use_id: "tool-1".into(),
                condition: cairn_core::runs::durable_suspend::Condition::Terminal {
                    uri: cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "tests"),
                    slug: "tests".into(),
                    owner: None,
                    on: cairn_core::internal::runs::batches::types::TerminalWaitEvent::Exit,
                    phrase: None,
                },
                deadline: None,
                created: chrono::Utc::now().timestamp_millis(),
            },
        ));
        let mut watch = ProcessLossWatch::default();
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            0
        );
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!wait.is_finished(), "a running terminal has not exited");

        // The executor restarts: same incarnation, next cell epoch, the
        // terminal's process reported lost, the cell idle and reclaimable.
        executor.mutate(|cell| {
            cell.cell_epoch += 1;
            cell.lifecycle = PersistentCellLifecycle::Idle;
            cell.residency.as_mut().unwrap().phase = ResidencyPhase::AwaitingReclaim;
            cell.occupancy
                .processes
                .get_mut(&session_id)
                .unwrap()
                .status = ResidentProcessStatus::Exited {
                finished_at_unix_ms: 2,
                exit_code: None,
                restartable: true,
                executor_lost: true,
                evidence: None,
            };
        });
        executor.post();

        // The lost-process event the fleet synthesizes from that snapshot
        // carries the new epoch and does not reach the terminal. This is the gap.
        assert_eq!(
            read_terminal(&orch.db.local, &session_id).await.0,
            "running",
            "the re-epoched exit is fenced out of the terminal's own handler"
        );

        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            1
        );
        let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
        assert_eq!(status, "exited");
        assert_eq!(code, None, "a lost process has no exit status to report");
        exit_reason(&orch.db.local, &session_id)
            .await
            .expect("a settled lost terminal records why it ended");
        assert_eq!(emitter.events_named("pty-exit").len(), 1);

        let resolved = tokio::time::timeout(std::time::Duration::from_secs(5), wait)
            .await
            .expect("the exit wait resolves once the terminal settles")
            .unwrap()
            .unwrap();
        let resolved: serde_json::Value = serde_json::from_str(&resolved).unwrap();
        assert_eq!(resolved["outcome"], "exited");
        assert!(
            resolved["exitReason"]
                .as_str()
                .is_some_and(|reason| reason.starts_with("process lost:")),
            "the waiting agent is told why: {resolved}"
        );

        // Settling is idempotent: a later pass finds nothing running.
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            0
        );
        assert_eq!(emitter.events_named("pty-exit").len(), 1);
    }

    /// Silence is not death. A process its executor reports running stays
    /// running however many passes go by with no output, and an executor that
    /// has merely gone away (its route still recorded, its cells no longer
    /// advertised) proves nothing either.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_silent_live_terminal_is_never_settled() {
        let db = cairn_core_base::storage::migrated_test_db("term_silent_live.db").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("tests");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, target, "cargo test --release").await;
        executor.post();

        let mut watch = ProcessLossWatch::default();
        for _ in 0..5 {
            executor.post();
            assert_eq!(
                reconcile_running_terminal_liveness(&orch, &mut watch)
                    .await
                    .unwrap(),
                0
            );
        }

        assert!(orch
            .fleet
            .disconnect_advertised_executor("colocated", executor.generation));
        for _ in 0..5 {
            assert_eq!(
                reconcile_running_terminal_liveness(&orch, &mut watch)
                    .await
                    .unwrap(),
                0
            );
        }
        assert_eq!(
            read_terminal(&orch.db.local, &session_id).await.0,
            "running"
        );
        assert_eq!(exit_reason(&orch.db.local, &session_id).await, None);
        assert!(emitter.events_named("pty-exit").is_empty());
    }

    /// A lease the executor gave up, with nothing left to probe: no connected
    /// executor advertises it and no route records one. Its absence is acted on
    /// only once it survives two snapshots received after it was first seen.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_released_lease_settles_only_after_fresh_snapshots_agree() {
        let db = cairn_core_base::storage::migrated_test_db("term_lease_gone.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("tests");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, target, "bun run dev").await;
        executor.post();

        executor.mutate(|cell| {
            cell.residency = None;
            cell.occupancy.processes.clear();
        });
        executor.post();

        let mut watch = ProcessLossWatch::default();
        for expected_settled in [0, 0, 1] {
            assert_eq!(
                reconcile_running_terminal_liveness(&orch, &mut watch)
                    .await
                    .unwrap(),
                expected_settled
            );
            executor.post();
        }
        assert_eq!(read_terminal(&orch.db.local, &session_id).await.0, "exited");
    }

    /// A terminal row as recovery tests read it.
    #[derive(Debug)]
    struct RecoveryState {
        status: String,
        session_id: String,
        exit_reason: Option<String>,
        residency_holder: Option<String>,
        exited_at: Option<i64>,
        lost_at: Option<i64>,
        restart_policy: String,
    }

    async fn recovery_state(db: &LocalDb, slug: &str) -> RecoveryState {
        db.query_one(
            "SELECT status, session_id, exit_reason, residency_holder, exited_at, lost_at, restart_policy
             FROM job_terminals WHERE job_id = 'j' AND slug = ?1",
            params![slug.to_string()],
            |row| {
                Ok(RecoveryState {
                    status: row.text(0)?,
                    session_id: row.text(1)?,
                    exit_reason: row.opt_text(2)?,
                    residency_holder: row.opt_text(3)?,
                    exited_at: row.opt_i64(4)?,
                    lost_at: row.opt_i64(5)?,
                    restart_policy: row.text(6)?,
                })
            },
        )
        .await
        .unwrap()
    }

    /// The runner restarts: the new process holds no session, no handler and no
    /// resident relay context, and startup fences every executor-backed
    /// terminal into recovery.
    async fn restart_the_runner(orch: &Orchestrator) {
        orch.pty_state.sessions.lock().unwrap().clear();
        orch.pty_state.lifetime_handlers.lock().unwrap().clear();
        *orch.fleet.resident_relays() = Default::default();
        crate::terminal_host::prepare_terminal_recovery(orch)
            .await
            .unwrap();
    }

    fn terminal_wait(
        orch: &Orchestrator,
        slug: &str,
        on: cairn_core::internal::runs::batches::types::TerminalWaitEvent,
        phrase: Option<&str>,
    ) -> tokio::task::JoinHandle<Result<String, String>> {
        cairn_common::task::spawn(crate::handlers::owned_wait::trigger(
            orch.clone(),
            orch.db.local.clone(),
            cairn_core::runs::durable_suspend::Record {
                id: format!("wait-{slug}-{on:?}"),
                job_id: "j".into(),
                run_id: "run-1".into(),
                session_id: "session-1".into(),
                turn_id: "turn-1".into(),
                tool_use_id: format!("tool-{on:?}"),
                condition: cairn_core::runs::durable_suspend::Condition::Terminal {
                    uri: cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", slug),
                    slug: slug.into(),
                    owner: None,
                    on,
                    phrase: phrase.map(ToOwned::to_owned),
                },
                deadline: None,
                created: chrono::Utc::now().timestamp_millis(),
            },
        ))
    }

    async fn resolved_wait(
        wait: tokio::task::JoinHandle<Result<String, String>>,
    ) -> serde_json::Value {
        let resolved = tokio::time::timeout(std::time::Duration::from_secs(5), wait)
            .await
            .expect("the wait resolves once the terminal settles")
            .unwrap()
            .unwrap();
        serde_json::from_str(&resolved).unwrap()
    }

    /// cairn/7082 required 2. After a runner restart the terminal's executor
    /// comes back having re-adopted its environment under the next epoch, so
    /// the terminal's fence can never match again. The row settles on the next
    /// reconcile instead of waiting out the window, through the one settlement
    /// writer: the clock stays where it was lost, the fence is cleared, and a
    /// wait on its exit or on its output resolves naming the loss.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovering_terminal_whose_holder_re_epoched_settles_at_once_and_releases_its_waits()
    {
        let db = cairn_core_base::storage::migrated_test_db("term_recovering_re_epoched.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("proof2");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        spawn_node_terminal(&orch, target, "./prove --world shared").await;
        executor.post();

        restart_the_runner(&orch).await;
        let recovering = recovery_state(&orch.db.local, "proof2").await;
        assert_eq!(recovering.status, "recovering");
        let lost_at = recovering
            .lost_at
            .expect("entering recovery stamps the moment of loss");

        use cairn_core::internal::runs::batches::types::TerminalWaitEvent;
        let on_exit = terminal_wait(&orch, "proof2", TerminalWaitEvent::Exit, None);
        let on_output = terminal_wait(&orch, "proof2", TerminalWaitEvent::Output, Some("PROVED"));
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!on_exit.is_finished() && !on_output.is_finished());

        // The executor restarted too: same incarnation, next epoch.
        executor.mutate(|cell| {
            cell.cell_epoch += 1;
            cell.residency.as_mut().unwrap().phase = ResidencyPhase::AwaitingReclaim;
        });
        executor.post();

        assert_eq!(
            crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
                .await
                .unwrap(),
            1,
            "a fence that can never match again settles inside the window"
        );
        let settled = recovery_state(&orch.db.local, "proof2").await;
        assert_eq!(settled.status, "exited");
        settled.exit_reason.unwrap();
        assert_eq!(settled.residency_holder, None, "the fence is cleared");
        assert_eq!(
            settled.exited_at,
            Some(lost_at),
            "the clock stays frozen at the loss"
        );

        let exit = resolved_wait(on_exit).await;
        assert_eq!(exit["outcome"], "exited");
        let output = resolved_wait(on_output).await;
        assert_eq!(output["outcome"], "terminal_exited");
    }

    /// An executor that has not re-advertised yet may still bring the process
    /// back, so the terminal keeps the whole window, and settles once it closes
    /// with a reason that says so.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovering_terminal_nobody_re_advertised_keeps_the_window_then_settles() {
        let db = cairn_core_base::storage::migrated_test_db("term_recovering_window.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("regate");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        spawn_node_terminal(&orch, target, "bun run gate").await;
        executor.post();

        restart_the_runner(&orch).await;
        assert!(orch
            .fleet
            .disconnect_advertised_executor("colocated", executor.generation));
        let lost_at = recovery_state(&orch.db.local, "regate").await.lost_at;

        for _ in 0..3 {
            assert_eq!(
                crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
                    .await
                    .unwrap(),
                0
            );
        }
        assert_eq!(
            recovery_state(&orch.db.local, "regate").await.status,
            "recovering"
        );

        assert_eq!(
            crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, true)
                .await
                .unwrap(),
            1
        );
        let settled = recovery_state(&orch.db.local, "regate").await;
        assert_eq!(settled.status, "exited");
        assert_eq!(settled.exited_at, lost_at);
        assert_eq!(settled.residency_holder, None);
    }

    #[test]
    fn recovery_requires_conclusive_process_evidence() {
        let (_, fence) = test_terminal_target("probe");
        for generation in [6, 7, 8] {
            let cell = cell_holding(
                &fence,
                "session",
                fence.cell_epoch,
                generation,
                running_status(),
            );
            let expected = if generation == 7 {
                SurvivingProcess::Alive { generation: 7 }
            } else {
                SurvivingProcess::Unknown
            };
            assert_eq!(
                judge_surviving_process(&ResidencyResult::State { cell }, "session", Some(7)),
                expected
            );
        }
        assert_eq!(
            judge_surviving_process(
                &ResidencyResult::State {
                    cell: pre_start_cell(&fence)
                },
                "session",
                Some(7)
            ),
            SurvivingProcess::Gone
        );
        assert_eq!(
            judge_surviving_process(
                &ResidencyResult::Failed {
                    kind: ResidencyFailureKind::InvalidState,
                    diagnostic: "renewal refused".into(),
                    cell_outcome: None,
                    contended: false,
                },
                "session",
                Some(7)
            ),
            SurvivingProcess::Unknown
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_inconclusive_auto_probe_waits_until_a_later_probe_proves_loss() {
        let db = cairn_core_base::storage::migrated_test_db("term_auto_probe.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("watch");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "bun test --watch").await;
        executor.post();
        restart_the_runner(&orch).await;
        let lost_at = recovery_state(&orch.db.local, "watch").await.lost_at;

        // The advertisement still matches, but the fresh renewal is refused.
        // A refusal contains no process-liveness verdict.
        executor.mutate(|cell| {
            cell.residency.as_mut().unwrap().phase = ResidencyPhase::AwaitingReclaim;
        });
        restart_residency_terminals(&orch, fence.clone(), false)
            .await
            .unwrap();
        let pending = recovery_state(&orch.db.local, "watch").await;
        assert_eq!(pending.status, "recovering");
        assert_eq!(pending.session_id, session);
        assert_eq!(pending.lost_at, lost_at);
        assert_eq!(executor.cell.lock().unwrap().occupancy.processes.len(), 1);

        executor.mutate(|cell| {
            cell.residency.as_mut().unwrap().phase = ResidencyPhase::Active;
            cell.occupancy.processes.remove(&session);
        });
        restart_residency_terminals(&orch, fence, false)
            .await
            .unwrap();
        let restarted = recovery_state(&orch.db.local, "watch").await;
        assert_eq!(restarted.status, "running");
        assert_ne!(restarted.session_id, session);
        assert_eq!(executor.cell.lock().unwrap().occupancy.processes.len(), 1);
    }

    /// cairn/7082 required 3. Two terminals share one environment when the
    /// runner restarts and neither process survives: `auto` is started again;
    /// `restart: never` is not, and settles with its policy as
    /// the reason and its last output still readable.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_never_terminal_whose_process_is_gone_settles_while_its_auto_sibling_restarts() {
        let db = cairn_core_base::storage::migrated_test_db("term_never_gone.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (watch, fence) = test_terminal_target("watch-7082");
        let (mut proof, _) = test_terminal_target("proof-7082");
        proof.restart_policy = RestartPolicy::Never;
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let watch_session = spawn_node_terminal(&orch, watch, "bun test --watch").await;
        let proof_session = spawn_node_terminal(&orch, proof, "./prove --world shared").await;
        executor.post();
        assert_eq!(
            recovery_state(&orch.db.local, "proof-7082")
                .await
                .restart_policy,
            "never"
        );
        assert!(announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            &proof_session,
            "round 3 of 5 proved\r\n"
        ));

        restart_the_runner(&orch).await;
        // Neither process survived while the runner was away.
        executor.mutate(|cell| {
            cell.occupancy.processes.remove(&proof_session);
            cell.occupancy.processes.remove(&watch_session);
        });
        executor.post();

        restart_residency_terminals(&orch, fence, false)
            .await
            .expect("recovery answers both terminals");

        let proof = recovery_state(&orch.db.local, "proof-7082").await;
        assert_eq!(proof.status, "exited");
        assert_eq!(
            proof.session_id, proof_session,
            "nothing was started for it"
        );
        // Its last output is kept in its retained record, which says the
        // capture is incomplete: the process was lost, not seen to exit.
        let record = cairn_core_base::execution_outputs::load_newest_for_terminal_uri(
            &orch.db.local,
            &cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "proof-7082"),
        )
        .await
        .unwrap()
        .expect("the proof terminal has a retained record");
        assert_eq!(record.capture, "incomplete");
        assert_eq!(record.exit_reason.as_deref(), proof.exit_reason.as_deref());
        let logged = String::from_utf8(
            cairn_core_base::execution_outputs::read_capture(&record.id).unwrap_or_default(),
        )
        .unwrap();
        assert!(
            logged.contains("round 3 of 5 proved"),
            "its last output is kept: {logged:?}"
        );

        let watch = recovery_state(&orch.db.local, "watch-7082").await;
        assert_eq!(watch.status, "running");
        assert_ne!(
            watch.session_id, watch_session,
            "the auto terminal was started again"
        );
        assert_eq!(watch.restart_policy, "auto", "a restart keeps the policy");
        let processes = executor.cell.lock().unwrap().occupancy.processes.clone();
        assert!(!processes.contains_key(&proof_session));
        assert_eq!(
            processes
                .keys()
                .filter(|key| **key != watch_session)
                .count(),
            1,
            "only the auto terminal's restart started a process: {:?}",
            processes.keys()
        );
    }

    /// bug sink #544: teardown released a terminal's row while its process was
    /// still stopping. The exit that arrives afterwards still finalizes the
    /// capture, with what was delivered before it, and the record outlives the
    /// row.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_exit_after_teardown_released_the_row_still_finalizes_its_capture() {
        let db = cairn_core_base::storage::migrated_test_db("term_late_exit_capture.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("headless-green");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "headless-green");
        assert!(announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            &session,
            "Compiling cairn-core\r\n"
        ));
        assert!(announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            &session,
            "test result: FAILED. 3 failed\r\n"
        ));

        orch.db
            .local
            .execute("DELETE FROM job_terminals WHERE job_id = 'j'", ())
            .await
            .unwrap();
        let (late_orch, late_session, late_uri) = (orch.clone(), session.clone(), uri.clone());
        let finalized = tokio::task::spawn_blocking(move || {
            finalize_terminal_session(
                &late_orch,
                &late_session,
                Some(100),
                &Arc::new(Mutex::new(OutputRing::default())),
                "cargo test",
                Some("j".into()),
                "headless-green",
                &late_uri,
                None,
            )
        })
        .await
        .unwrap();
        assert!(
            finalized,
            "the capture transitioned although its row is gone"
        );

        let record =
            cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, &uri)
                .await
                .unwrap()
                .expect("the record outlives the row");
        assert_eq!(record.capture, "complete");
        assert_eq!(record.exit_code, Some(100));
        let path = cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir)
            .record_path(&record)
            .unwrap();
        let captured = std::fs::read_to_string(path).unwrap();
        assert!(captured.contains("test result: FAILED"), "{captured:?}");
        executor.task.abort();
    }

    /// One resident event for terminal `session`, sent the way an executor
    /// sends it: through the fleet's ingest, which checks the link and the
    /// fence, runs the scrubber, and dispatches to the terminal's handler.
    fn deliver(
        orch: &Orchestrator,
        link: u64,
        fence: &ResidencyFence,
        session: &str,
        process_generation: u64,
        event: ResidentProcessEventKind,
    ) {
        orch.fleet.handle_executor_message(
            "colocated",
            link,
            ExecutorMessage::ResidentProcessEvent {
                event: ResidentProcessEvent {
                    holder: fence.holder.clone(),
                    incarnation_id: fence.incarnation_id.clone(),
                    cell_epoch: fence.cell_epoch,
                    process_key: session.to_string(),
                    process_generation,
                    event,
                },
            },
        );
    }

    fn pty_chunk(sequence: u64, text: &str) -> ResidentProcessEventKind {
        ResidentProcessEventKind::Output {
            sequence,
            stream: cairn_common::executor_protocol::ResidentProcessStream::Pty,
            data: text.as_bytes().to_vec(),
        }
    }

    fn pty_end(sequence: u64) -> ResidentProcessEventKind {
        ResidentProcessEventKind::OutputEnded {
            sequence,
            still_open: false,
        }
    }

    fn pty_exit(exit_code: i32) -> ResidentProcessEventKind {
        ResidentProcessEventKind::State {
            status: ResidentProcessStatus::Exited {
                finished_at_unix_ms: 2,
                exit_code: Some(exit_code),
                restartable: true,
                executor_lost: false,
                evidence: None,
            },
        }
    }

    fn process_generation(executor: &StatefulExecutor, session: &str) -> u64 {
        executor.cell.lock().unwrap().occupancy.processes[session].generation
    }

    /// The newest record under `uri` once its capture has settled.
    async fn settled_capture(
        orch: &Orchestrator,
        uri: &str,
    ) -> cairn_core_base::execution_outputs::OutputRecord {
        for _ in 0..100 {
            if let Some(record) = cairn_core_base::execution_outputs::load_newest_for_terminal_uri(
                &orch.db.local,
                uri,
            )
            .await
            .unwrap()
            {
                if !record.is_capturing() {
                    return record;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the capture under {uri} never settled");
    }

    fn captured_text(record: &cairn_core_base::execution_outputs::OutputRecord) -> String {
        String::from_utf8_lossy(
            &cairn_core_base::execution_outputs::read_capture(&record.id).unwrap(),
        )
        .into_owned()
    }

    async fn captured_text_at(orch: &Orchestrator, uri: &str) -> String {
        let Some(CairnResource::ExecutionOutput { owner }) = cairn_uri::parse_uri(uri) else {
            panic!("expected an execution output address: {uri}");
        };
        let capture =
            cairn_core_base::execution_outputs::read_owner(orch.output_access(), &owner, None)
                .await
                .unwrap()
                .unwrap();
        String::from_utf8(capture.bytes).unwrap()
    }

    /// An exit that reaches the runner without the stream's end may have
    /// overtaken the final output, so the capture never claims to be complete,
    /// and a chunk that straggles in after the exit changes nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_exit_that_overtakes_the_end_of_output_is_never_recorded_complete() {
        let db = cairn_core_base::storage::migrated_test_db("term_overtaken_exit.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("overtaken");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "overtaken");

        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "Compiling\r\n"),
        );
        deliver(&orch, link, &fence, &session, generation, pty_exit(0));
        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(2, "STRAGGLER\r\n"),
        );

        let record = settled_capture(&orch, &uri).await;
        assert_eq!(record.capture, "incomplete");
        let captured = captured_text(&record);
        assert!(captured.contains("Compiling"), "{captured:?}");
        assert!(!captured.contains("STRAGGLER"), "{captured:?}");
    }

    /// The control for the output end. An executor built before it never sends
    /// one, so its missing end proves nothing: the capture's completeness is
    /// not reported, and it is never recorded `incomplete` for that alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_executor_predating_the_output_end_leaves_completeness_unreported() {
        let db = cairn_core_base::storage::migrated_test_db("term_unreported_end.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("older");
        let executor = StatefulExecutor::attach_predating_output_end(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "older");

        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "OLDER_SENTINEL\r\n"),
        );
        deliver(&orch, link, &fence, &session, generation, pty_exit(0));

        let record = settled_capture(&orch, &uri).await;
        assert_eq!(record.capture, "unreported", "{:?}", record.capture_note);
        assert_eq!(record.capture_note, None);
        assert!(captured_text(&record).contains("OLDER_SENTINEL"));
    }

    /// An exit the executor announced at its drain bound, with the terminal
    /// still held open, carries that cause by name, not the overtaking one.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_exit_at_the_drain_bound_names_the_output_still_open() {
        let db = cairn_core_base::storage::migrated_test_db("term_drain_bound.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("held-open");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test &").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "held-open");

        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "BACKGROUNDED\r\n"),
        );
        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            ResidentProcessEventKind::OutputEnded {
                sequence: 1,
                still_open: true,
            },
        );
        deliver(&orch, link, &fence, &session, generation, pty_exit(0));

        let record = settled_capture(&orch, &uri).await;
        assert_eq!(record.capture, "incomplete");
    }

    /// bug sink #544 end to end. A merge resolves the issue while a test
    /// terminal is running. The resolution teardown stops it, and the stop's
    /// reply comes back ahead of the final output and the exit, as it can on a
    /// real link where replies and process events travel on separate queues.
    /// Teardown retains the pending capture until exit is proven. The final output
    /// and exit still land in the retained record, and the URI
    /// the exit notification names reads the final sentinel.
    ///
    /// The subscriber is a node on another, still-active issue: a resolved
    /// issue's own nodes are not woken, by the attention layer's design.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_teardown_of_a_live_terminal_keeps_its_final_output_at_the_notified_uri() {
        let db = cairn_core_base::storage::migrated_test_db("term_merge_teardown_live.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute_script(
                "
                INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i2','p',8,'Waiting','active','active','none',1,1);
                INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e2','rec','i2','p','running',1,1);
                INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, branch, status, current_session_id, created_at, updated_at) VALUES('j2','e2','builder','i2','p','builder','builder','agent/waiting','running','s2',1,1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at) VALUES('s2','j2','claude','open',1,1,1);
                INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, created_at, updated_at) VALUES('r2','p','i2','j2','s2','live',1,1);
                INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at) VALUES('t2','s2','r2','j2',1,'running','initial',1,1,1);
                UPDATE jobs SET current_turn_id = 't2' WHERE id = 'j2';
                ",
            )
            .await
            .unwrap();
        let (target, fence) = test_terminal_target("headless-green");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "headless-green");
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j2",
            "process",
            Some(&uri),
            Some(&[cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()]),
            "agent",
        )
        .await
        .unwrap();
        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "EARLY_SENTINEL Compiling cairn-core\r\n"),
        );

        orch.db
            .local
            .execute(
                "UPDATE issues SET status = 'merged', completed_at = 1000 WHERE id = 'i'",
                (),
            )
            .await
            .unwrap();
        // The resolution enrols the issue and settles its resources;
        // teardown follows it.
        cairn_core::execution::teardown::settle_issue_resources_for_test(
            &orch,
            "i",
            0,
            cairn_core::transitions::Resolution::Merged,
        )
        .await;
        cairn_core::execution::teardown::cleanup_issue_jobs(
            &orch,
            cairn_core::execution::teardown::TeardownScope::Issue {
                issue_id: "i".into(),
                generation: 0,
            },
            cairn_core::execution::teardown::TeardownReason::Merged,
        )
        .await
        .unwrap();
        let rows: i64 = orch
            .db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM job_terminals WHERE job_id = 'j' AND session_id = ?1 AND status != 'exited'",
                (session.clone(),),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            rows > 0,
            "teardown retains the terminal until exit is proven"
        );
        let capturing =
            cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, &uri)
                .await
                .unwrap()
                .expect("the pending output is retained");
        assert_eq!(capturing.capture, "capturing");

        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(2, "test result: FAILED. 3 failed\r\nFINAL_SENTINEL\r\n"),
        );
        deliver(&orch, link, &fence, &session, generation, pty_end(2));
        deliver(&orch, link, &fence, &session, generation, pty_exit(100));

        let record = settled_capture(&orch, &uri).await;
        assert_eq!(record.capture, "complete", "{:?}", record.capture_note);
        assert_eq!(record.exit_code, Some(100));
        assert_eq!(record.resolved_at, Some(1000));
        let exited_at = record.exited_at.unwrap();
        assert_eq!(
            record.expires_at,
            Some(exited_at.max(1000) + cairn_core_base::execution_outputs::RETENTION_SECS)
        );

        let notices: Vec<String> = orch
            .db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'r2')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let notice = notices
            .iter()
            .find(|content| content.contains("headless-green"))
            .unwrap_or_else(|| panic!("the exit was notified: {notices:?}"));
        let retained = record.retained_uri();
        assert!(notice.contains(&retained), "{notice}");

        let output = captured_text_at(&orch, &retained).await;
        assert!(output.contains("EARLY_SENTINEL"), "{output}");
        assert!(output.contains("FINAL_SENTINEL"), "{output}");
    }

    /// An executor drops what a terminal writes while its link is down. After
    /// the link comes back, the chunk numbers jump, so the capture says how
    /// many chunks never arrived instead of claiming to be complete, and
    /// nothing the old link still carried is taken from it.
    #[tokio::test(flavor = "multi_thread")]
    async fn chunks_lost_while_the_link_was_down_make_the_capture_incomplete() {
        let db = cairn_core_base::storage::migrated_test_db("term_link_gap.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("flaky");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let old_link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "flaky");
        deliver(
            &orch,
            old_link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "FIRST\r\n"),
        );

        let cell = executor.cell.lock().unwrap().clone();
        drop(executor);
        let executor = StatefulExecutor::attach(&orch, cell);
        let link = executor.generation;
        assert_ne!(link, old_link, "the link reconnected");
        deliver(
            &orch,
            old_link,
            &fence,
            &session,
            generation,
            pty_chunk(2, "STALE\r\n"),
        );
        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(4, "LAST_SENTINEL\r\n"),
        );
        deliver(&orch, link, &fence, &session, generation, pty_end(4));
        deliver(&orch, link, &fence, &session, generation, pty_exit(0));

        let record = settled_capture(&orch, &uri).await;
        assert_eq!(record.capture, "incomplete");
        let captured = captured_text(&record);
        assert!(
            captured.contains("FIRST") && captured.contains("LAST_SENTINEL"),
            "{captured:?}"
        );
        assert!(!captured.contains("STALE"), "{captured:?}");
    }

    /// A chunk, an end or an exit delivered twice is captured and settled once.
    #[tokio::test(flavor = "multi_thread")]
    async fn events_delivered_twice_are_captured_once() {
        let db = cairn_core_base::storage::migrated_test_db("term_duplicate_events.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("echoed");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "echoed");

        for _ in 0..2 {
            deliver(
                &orch,
                link,
                &fence,
                &session,
                generation,
                pty_chunk(1, "ONCE_SENTINEL\r\n"),
            );
        }
        for _ in 0..2 {
            deliver(&orch, link, &fence, &session, generation, pty_end(1));
        }
        deliver(&orch, link, &fence, &session, generation, pty_exit(0));
        let record = settled_capture(&orch, &uri).await;
        deliver(&orch, link, &fence, &session, generation, pty_exit(1));

        assert_eq!(record.capture, "complete", "{:?}", record.capture_note);
        assert_eq!(captured_text(&record).matches("ONCE_SENTINEL").count(), 1);
        let after = cairn_core_base::execution_outputs::load(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after.exit_code,
            Some(0),
            "the repeated exit settled nothing"
        );
        assert_eq!(after.exited_at, record.exited_at);
    }

    /// A capture the disk refused is never recorded complete, whatever the
    /// stream says.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_capture_the_disk_refused_is_never_recorded_complete() {
        let db = cairn_core_base::storage::migrated_test_db("term_refused_capture.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("diskfull");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "diskfull");

        // The capture's file becomes a directory, so reopening it fails the way
        // a full or read-only volume would.
        let output_id = live_capture(&orch, &session).unwrap().id;
        let record = cairn_core_base::execution_outputs::load(&orch.db.local, &output_id)
            .await
            .unwrap()
            .unwrap();
        let path = cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir)
            .record_path(&record)
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir_all(&path).unwrap();
        let log = orch.pty_state.sessions.lock().unwrap()[&session]
            .lock()
            .unwrap()
            .output_log
            .clone()
            .unwrap();
        *log.lock().unwrap() = Some(cairn_core_base::execution_outputs::TerminalLog::open(
            &output_id,
        ));

        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "UNWRITTEN\r\n"),
        );
        deliver(&orch, link, &fence, &session, generation, pty_end(1));
        deliver(&orch, link, &fence, &session, generation, pty_exit(0));

        let record = settled_capture(&orch, &uri).await;
        std::fs::remove_dir_all(&path).unwrap();
        assert_eq!(record.capture, "incomplete");
    }

    /// verification 3 across a restart. A terminal the executor kept running
    /// while the runner was away is re-adopted under the record it had, and its
    /// exit afterwards finalizes that same record: the URI from before the
    /// restart reads the output from both sides of it. The capture says it may
    /// have a gap, since the runner heard nothing while it was down.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_terminal_re_adopted_after_a_runner_restart_keeps_one_record_through_its_exit() {
        let db = cairn_core_base::storage::migrated_test_db("term_readopt_retained.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (mut target, fence) = test_terminal_target("survivor");
        target.restart_policy = RestartPolicy::Never;
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session = spawn_node_terminal(&orch, target, "cargo test").await;
        executor.post();
        let generation = process_generation(&executor, &session);
        let link = executor.generation;
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "survivor");
        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "BEFORE_RESTART\r\n"),
        );
        let before =
            cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, &uri)
                .await
                .unwrap()
                .unwrap();

        restart_the_runner(&orch).await;
        assert_eq!(
            crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
                .await
                .unwrap(),
            1
        );
        let adopted = recovery_state(&orch.db.local, "survivor").await;
        assert_eq!(adopted.status, "running");
        assert_eq!(adopted.session_id, session, "the same process, re-adopted");

        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(7, "AFTER_RESTART FINAL_SENTINEL\r\n"),
        );
        deliver(&orch, link, &fence, &session, generation, pty_end(7));
        deliver(&orch, link, &fence, &session, generation, pty_exit(3));

        let record = settled_capture(&orch, &uri).await;
        assert_eq!(record.id, before.id, "one record across the restart");
        assert_eq!(record.exit_code, Some(3));
        assert_eq!(record.capture, "incomplete");
        let output = captured_text_at(&orch, &before.retained_uri()).await;
        assert!(output.contains("BEFORE_RESTART"), "{output}");
        assert!(output.contains("FINAL_SENTINEL"), "{output}");
    }

    /// `never` forbids a replay, never a survivor. A `restart: never` terminal
    /// whose executor kept its process running while the runner was away is
    /// taken back up as it was, under its own session, and nothing is started
    /// or stopped. When that executor later goes away under it, the terminal
    /// is finalized with its policy as the reason rather than fenced into
    /// recovery.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_never_terminal_that_survived_is_re_adopted_and_an_executor_loss_then_ends_it() {
        let db = cairn_core_base::storage::migrated_test_db("term_never_alive.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (mut proof, fence) = test_terminal_target("proof");
        proof.restart_policy = RestartPolicy::Never;
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, proof, "./prove --world shared").await;
        let (watch, _) = test_terminal_target("watch");
        let watch_session = spawn_node_terminal(&orch, watch, "bun test --watch").await;
        let before = executor.cell.lock().unwrap().occupancy.processes.clone();
        executor.post();

        restart_the_runner(&orch).await;
        assert_eq!(
            recovery_state(&orch.db.local, "proof").await.status,
            "recovering"
        );
        assert_eq!(
            crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
                .await
                .unwrap(),
            2
        );
        let watch = recovery_state(&orch.db.local, "watch").await;
        assert_eq!(watch.status, "running");
        assert_eq!(watch.session_id, watch_session);
        let after = executor.cell.lock().unwrap().occupancy.processes.clone();
        assert_eq!(after.len(), 2, "neither survivor was replayed or stopped");
        for key in [&session_id, &watch_session] {
            assert_eq!(after[key].generation, before[key].generation);
            assert!(matches!(
                after[key].status,
                ResidentProcessStatus::Running { .. }
            ));
        }

        let adopted = recovery_state(&orch.db.local, "proof").await;
        assert_eq!(adopted.status, "running");
        assert_eq!(
            adopted.session_id, session_id,
            "the same process, not a new one"
        );
        assert_eq!(adopted.lost_at, None, "its process never stopped");
        assert!(orch
            .pty_state
            .sessions
            .lock()
            .unwrap()
            .contains_key(&session_id));
        let processes = executor.cell.lock().unwrap().occupancy.processes.clone();
        assert_eq!(
            processes.len(),
            2,
            "nothing was started: {:?}",
            processes.keys()
        );
        assert!(matches!(
            processes[&session_id].status,
            ResidentProcessStatus::Running { .. }
        ));

        // The executor goes away under it.
        orch.fleet.handle_executor_message(
            "colocated",
            executor.generation,
            ExecutorMessage::ResidentProcessEvent {
                event: ResidentProcessEvent {
                    holder: fence.holder.clone(),
                    incarnation_id: fence.incarnation_id.clone(),
                    cell_epoch: fence.cell_epoch,
                    process_key: session_id.clone(),
                    process_generation: processes[&session_id].generation,
                    event: ResidentProcessEventKind::State {
                        status: ResidentProcessStatus::Exited {
                            finished_at_unix_ms: 2,
                            exit_code: None,
                            restartable: true,
                            executor_lost: true,
                            evidence: None,
                        },
                    },
                },
            },
        );
        let mut ended = recovery_state(&orch.db.local, "proof").await;
        for _ in 0..50 {
            if ended.status == "exited" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            ended = recovery_state(&orch.db.local, "proof").await;
        }
        assert_eq!(
            ended.status, "exited",
            "finalized, not fenced into recovery"
        );
    }

    /// The limit re-adoption ships with, by execution's ruling on cairn/7082:
    /// a fresh runner holds no relay context for a process it did not start, so
    /// the executor's re-announcement of the survivor's relay is ignored and
    /// every Cairn call from it is refused as unknown. The process still runs
    /// and Cairn still owns it. cairn/5689 persists relay contexts; when it
    /// lands, this call is authorized and this test is flipped to say so.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_re_adopted_terminals_callbacks_are_refused_until_relay_contexts_persist() {
        readopted_relay_refusal(RestartPolicy::Never).await;
    }

    async fn readopted_relay_refusal(policy: RestartPolicy) {
        let db = cairn_core_base::storage::migrated_test_db("term_readopt_relay.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let (mut proof, fence) = test_terminal_target("proof");
        proof.restart_policy = policy;
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, proof, "./prove --world shared").await;
        executor.post();
        let relay_id = orch
            .fleet
            .resident_relays()
            .relay_of_process(&fence.holder, &session_id)
            .expect("a started terminal is relayed");
        let generation = executor.cell.lock().unwrap().occupancy.processes[&session_id].generation;

        restart_the_runner(&orch).await;
        // The executor's next link re-announces the relay it still serves.
        orch.fleet.resident_relays().reattach(
            "colocated",
            executor.generation,
            &[cairn_common::executor_protocol::RelayIdentity::Resident {
                relay_id: relay_id.clone(),
                holder: fence.holder.clone(),
                process_key: session_id.clone(),
                process_generation: generation,
            }],
        );
        crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
            .await
            .unwrap();
        assert_eq!(
            recovery_state(&orch.db.local, "proof").await.status,
            "running",
            "the survivor is re-adopted"
        );

        let adopted = recovery_state(&orch.db.local, "proof").await;
        assert_eq!(
            adopted.session_id, session_id,
            "the same session is adopted"
        );
        assert_eq!(adopted.lost_at, None);
        let processes = executor.cell.lock().unwrap().occupancy.processes.clone();
        assert_eq!(processes.len(), 1, "no replacement process was spawned");
        assert!(matches!(
            processes[&session_id].status,
            ResidentProcessStatus::Running { .. }
        ));
        assert_eq!(processes[&session_id].generation, generation);
        assert!(orch
            .pty_state
            .sessions
            .lock()
            .unwrap()
            .contains_key(&session_id));

        let mut request = cairn_core::internal::callback::types::McpCallbackRequest {
            cwd: "/".into(),
            tool: "read_batch".into(),
            payload: serde_json::json!({"paths": ["cairn:~"]}),
            ..Default::default()
        };
        cairn_core::internal::fleet::resident_relay::authorize_resident_relay(
            &orch,
            "colocated",
            executor.generation,
            &cairn_core::internal::fleet::resident_relay::ResidentRelayCall {
                relay_id: &relay_id,
                holder: &fence.holder,
                process_key: &session_id,
                process_generation: generation,
                authorization: &cairn_common::executor_protocol::RelayAuthorization(
                    "Bearer whatever-it-was-started-with".into(),
                ),
            },
            &mut request,
        )
        .expect_err("cairn/5689 has not landed: the survivor's relay is unknown");
    }

    /// Review finding on PR #5278. Two terminals share a fence whose cell no
    /// executor holds once the window has closed. Recovery answers each on its
    /// own: the first terminal's refused re-materialisation neither stops the
    /// second nor strips its binding, so both settle with the refusal and no
    /// row is left recovering where nothing will ever look at it again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_rematerialisation_never_strands_its_sibling() {
        let db = cairn_core_base::storage::migrated_test_db("term_rematerialise_siblings.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        let selector = cairn_core::internal::fleet::residency::persisted_resident_selector(Some(
            &ExecutorSelector {
                name: Some("nowhere-7082".into()),
                ..ExecutorSelector::default()
            },
        ));
        for (id, slug, created_at) in [("t-a", "alpha", 1), ("t-b", "beta", 2)] {
            orch.db
                .local
                .execute(
                    "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                         residency_holder, residency_incarnation_id, cell_epoch, process_generation,
                         executor_selector, lost_at)
                     VALUES (?1, 'j', ?1, 'sleep 100', 'recovering', ?3, ?2, 'job:j', 'inc', 7, 1, ?4, 5)",
                    params![id, slug, created_at, selector.clone()],
                )
                .await
                .unwrap();
        }
        let fence = ResidencyFence {
            holder: ResidencyHolder::Job { job_id: "j".into() },
            incarnation_id: "inc".into(),
            cell_epoch: 7,
        };

        let answered = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            restart_residency_terminals(&orch, fence, true),
        )
        .await
        .expect("recovery answers rather than waiting on a machine that is not there");
        assert!(answered.is_err(), "the refusal is reported");

        for slug in ["alpha", "beta"] {
            let state = recovery_state(&orch.db.local, slug).await;
            assert_eq!(state.status, "exited", "{slug}: {state:?}");
            assert_eq!(
                state.exited_at,
                Some(5),
                "{slug}: the clock stays at the loss"
            );
        }
    }

    /// A pass that read a recovering row settles that row or nothing: when a
    /// concurrent restart has already replaced it with a new row under the same
    /// slug, the pinned settle leaves the replacement running and bound.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pinned_settle_never_touches_the_replacement_under_its_slug() {
        let db = cairn_core_base::storage::migrated_test_db("term_settle_replacement.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     residency_holder, residency_incarnation_id, cell_epoch, process_generation)
                 VALUES ('t-new', 'j', 's-new', 'sleep 100', 'running', 2, 'swap', 'job:j', 'inc', 8, 1)",
                (),
            )
            .await
            .unwrap();
        let owner = TerminalOwner::Job { job_id: "j".into() };
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "swap");

        let settled = settle_terminal_as_lost(
            &orch,
            &owner,
            "swap",
            &uri,
            "lost: the replaced row",
            "t-old",
            None,
        )
        .await
        .unwrap();

        assert!(!settled, "the row the pass read is gone");
        let replacement = recovery_state(&orch.db.local, "swap").await;
        assert_eq!(replacement.status, "running");
        assert_eq!(replacement.session_id, "s-new");
        assert_eq!(replacement.exit_reason, None);
        assert_eq!(replacement.exited_at, None);
        assert_eq!(replacement.residency_holder.as_deref(), Some("job:j"));
    }

    /// Settling is once: a second settle of a row already settled, by either
    /// pinned entry point, answers false and leaves its reason and its stopped
    /// clock as the first settle wrote them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_repeated_settle_is_a_no_op() {
        let db = cairn_core_base::storage::migrated_test_db("term_settle_twice.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     residency_holder, residency_incarnation_id, cell_epoch, process_generation, lost_at)
                 VALUES ('t-once', 'j', 's-once', 'sleep 100', 'recovering', 2, 'once', 'job:j', 'inc', 7, 1, 5)",
                (),
            )
            .await
            .unwrap();
        let owner = TerminalOwner::Job { job_id: "j".into() };
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "once");

        assert!(settle_terminal_as_lost(
            &orch,
            &owner,
            "once",
            &uri,
            "lost: first",
            "t-once",
            None
        )
        .await
        .unwrap());
        let first = recovery_state(&orch.db.local, "once").await;
        assert_eq!(first.status, "exited");
        assert_eq!(first.exit_reason.as_deref(), Some("lost: first"));
        assert_eq!(first.exited_at, Some(5));
        assert_eq!(first.residency_holder, None);

        assert!(!settle_terminal_as_lost(
            &orch,
            &owner,
            "once",
            &uri,
            "lost: second",
            "t-once",
            None
        )
        .await
        .unwrap());
        assert!(!settle_recovering_terminal(&orch, "t-once", "lost: third")
            .await
            .unwrap());
        let after = recovery_state(&orch.db.local, "once").await;
        assert_eq!(after.status, "exited");
        assert_eq!(after.exit_reason.as_deref(), Some("lost: first"));
        assert_eq!(after.exited_at, Some(5));
    }

    /// The ordinary finalizer ends a terminal but leaves it bound to its fence,
    /// and recovery reads such a row when its executor reports the process
    /// restartable. When that restart is refused, the refusal is the row's
    /// reason and the binding is cleared, once: the next pass no longer selects
    /// the row, so it is never refused, or rewritten, again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_restart_of_an_exited_bound_terminal_settles_it_once() {
        let db = cairn_core_base::storage::migrated_test_db("term_refused_exited_bound.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     residency_holder, residency_incarnation_id, cell_epoch, process_generation,
                     executor_selector, exit_reason, exited_at)
                 VALUES ('t-done', 'j', 's-done', 'sleep 100', 'exited', 2, 'done', 'job:j', 'inc', 7, 1,
                         '{not json', 'exited with code 1', 9)",
                (),
            )
            .await
            .unwrap();
        let fence = ResidencyFence {
            holder: ResidencyHolder::Job { job_id: "j".into() },
            incarnation_id: "inc".into(),
            cell_epoch: 7,
        };
        let restartable = std::collections::HashSet::from(["s-done".to_string()]);
        assert_eq!(
            terminal_slugs_for_lease(&orch.db.local, &fence, &restartable)
                .await
                .unwrap(),
            vec!["done".to_string()],
            "recovery selects the exited row while it is bound"
        );

        let refusal = restart_terminal_process(&orch, fence.clone(), "done", true)
            .await
            .unwrap_err();
        let settled = recovery_state(&orch.db.local, "done").await;
        assert_eq!(settled.status, "exited");
        assert_eq!(settled.exit_reason.as_deref(), Some(refusal.as_str()));
        assert_eq!(settled.residency_holder, None);
        assert_eq!(settled.exited_at, Some(9), "the clock stays at the exit");

        assert!(
            terminal_slugs_for_lease(&orch.db.local, &fence, &restartable)
                .await
                .unwrap()
                .is_empty(),
            "the next pass does not select the settled row"
        );
        assert!(restart_terminal_process(&orch, fence, "done", true)
            .await
            .is_err());
        let after = recovery_state(&orch.db.local, "done").await;
        assert_eq!(after.exit_reason, settled.exit_reason);
        assert_eq!(after.exited_at, Some(9));
    }

    /// An exited row no fence binds is no longer recovery's: no settle path
    /// selects it, and it keeps the reason it ended with.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_exited_unbound_terminal_keeps_its_reason_on_every_settle_path() {
        let db = cairn_core_base::storage::migrated_test_db("term_settle_exited_unbound.db").await;
        let (orch, _emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     executor_selector, exit_reason, exited_at, lost_at)
                 VALUES ('t-ended', 'j', 's-ended', 'sleep 100', 'exited', 2, 'ended',
                         '{not json', 'exited with code 0', 9, 5)",
                (),
            )
            .await
            .unwrap();
        let owner = TerminalOwner::Job { job_id: "j".into() };
        let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "ended");
        let fence = ResidencyFence {
            holder: ResidencyHolder::Job { job_id: "j".into() },
            incarnation_id: "inc".into(),
            cell_epoch: 7,
        };

        assert!(!settle_terminal_as_lost(
            &orch,
            &owner,
            "ended",
            &uri,
            "lost: rewritten",
            "t-ended",
            None
        )
        .await
        .unwrap());
        assert!(
            !settle_recovering_terminal(&orch, "t-ended", "lost: rewritten")
                .await
                .unwrap()
        );
        assert!(restart_terminal_process(&orch, fence, "ended", true)
            .await
            .is_err());

        let after = recovery_state(&orch.db.local, "ended").await;
        assert_eq!(after.status, "exited");
        assert_eq!(after.exit_reason.as_deref(), Some("exited with code 0"));
        assert_eq!(after.exited_at, Some(9));
    }

    #[test]
    fn a_restart_policy_is_auto_or_never_and_nothing_else() {
        RestartPolicy::parse("forever").unwrap_err();
    }

    fn binding(fence: &ResidencyFence) -> ResidentTerminalBinding {
        ResidentTerminalBinding {
            id: "t".into(),
            session_id: "sess".into(),
            holder: fence.holder.storage_key(),
            incarnation_id: fence.incarnation_id.clone(),
            cell_epoch: fence.cell_epoch,
            process_generation: 2,
        }
    }

    /// Each verdict an advertisement can produce. Only a statement that
    /// contradicts the terminal being alive is a loss; whatever cannot answer,
    /// or belongs to recovery, is `Unknown`.
    #[test]
    fn liveness_is_judged_only_from_what_the_executor_states() {
        let (_, fence) = test_terminal_target("tests");
        let terminal = binding(&fence);
        let at = |epoch, generation, status| {
            vec![cell_holding(&fence, "sess", epoch, generation, status)]
        };
        let exited = |executor_lost| ResidentProcessStatus::Exited {
            finished_at_unix_ms: 1,
            exit_code: Some(101),
            restartable: true,
            executor_lost,
            evidence: None,
        };

        assert_eq!(
            judge_terminal_process(&terminal, &at(7, 2, running_status()), true),
            TerminalLiveness::Alive
        );
        assert_eq!(
            judge_terminal_process(&terminal, &at(7, 2, ResidentProcessStatus::Starting), true),
            TerminalLiveness::Alive
        );
        // An advertisement from before this generation started proves nothing.
        assert_eq!(
            judge_terminal_process(&terminal, &at(7, 1, running_status()), true),
            TerminalLiveness::Unknown
        );
        assert_eq!(
            judge_terminal_process(&terminal, &at(7, 3, running_status()), true),
            TerminalLiveness::Lost(ProcessLoss::GenerationSuperseded {
                executor: "bgsrv-ub".into(),
                from: 2,
                to: 3
            })
        );
        assert_eq!(
            judge_terminal_process(&terminal, &at(7, 2, exited(false)), true),
            TerminalLiveness::Lost(ProcessLoss::ExitUndelivered {
                executor: "bgsrv-ub".into(),
                exit_code: Some(101)
            })
        );
        // A same-epoch death the executor blames on losing itself is the
        // terminal handler's to hand to recovery, which may restart it.
        assert_eq!(
            judge_terminal_process(&terminal, &at(7, 2, exited(true)), true),
            TerminalLiveness::Unknown
        );
        assert_eq!(
            judge_terminal_process(&terminal, &at(8, 2, running_status()), true),
            TerminalLiveness::Lost(ProcessLoss::EpochAdvanced {
                executor: "bgsrv-ub".into(),
                from: 7,
                to: 8
            })
        );

        let mut absent = cell_holding(&fence, "other-terminal", 7, 2, running_status());
        assert_eq!(
            judge_terminal_process(&terminal, std::slice::from_ref(&absent), true),
            TerminalLiveness::Lost(ProcessLoss::ProcessAbsent {
                executor: "bgsrv-ub".into()
            })
        );
        absent.residency.as_mut().unwrap().incarnation_id = "replacement".into();
        assert_eq!(
            judge_terminal_process(&terminal, std::slice::from_ref(&absent), true),
            TerminalLiveness::Lost(ProcessLoss::EnvironmentReplaced {
                executor: "bgsrv-ub".into()
            })
        );

        // Nothing advertised: a recorded route is a machine that is away, no
        // route at all is a lease that looks gone.
        assert_eq!(
            judge_terminal_process(&terminal, &[], true),
            TerminalLiveness::Unknown
        );
        assert_eq!(
            judge_terminal_process(&terminal, &[], false),
            TerminalLiveness::Lost(ProcessLoss::LeaseGone { executor: None })
        );
        // An advertisement from an older epoch is not a contradiction.
        assert_eq!(
            judge_terminal_process(&terminal, &at(6, 2, running_status()), true),
            TerminalLiveness::Unknown
        );

        // A retired environment ends a process its record still shows running,
        // and names the executor's cause; an exit it recorded stays the answer.
        let retired = |status| {
            let mut cell = cell_holding(&fence, "sess", 7, 2, status);
            cell.residency.as_mut().unwrap().retirement = Some("teardown unverified".into());
            vec![cell]
        };
        let retirement = TerminalLiveness::Lost(ProcessLoss::EnvironmentRetired {
            executor: "bgsrv-ub".into(),
            diagnostic: "teardown unverified".into(),
        });
        assert_eq!(
            judge_terminal_process(&terminal, &retired(running_status()), true),
            retirement
        );
        assert_eq!(
            judge_terminal_process(&terminal, &retired(exited(true)), true),
            retirement
        );
        assert_eq!(
            judge_terminal_process(&terminal, &retired(exited(false)), true),
            TerminalLiveness::Lost(ProcessLoss::ExitUndelivered {
                executor: "bgsrv-ub".into(),
                exit_code: Some(101)
            })
        );
        let TerminalLiveness::Lost(loss) = retirement else {
            unreachable!()
        };
        assert_eq!(
            loss.reason(),
            "process lost: executor bgsrv-ub retired this terminal's environment: \
             teardown unverified"
        );
    }

    /// What the executor's fresh answer to a fenced renewal does with a
    /// suspicion: its current cell is judged afresh, a refused stale fence or
    /// an absent residency confirms the loss, and an answer that says nothing
    /// about the process (unreachable, not active) confirms nothing.
    #[test]
    fn a_fresh_executor_answer_decides_a_suspicion() {
        let (_, fence) = test_terminal_target("tests");
        let terminal = binding(&fence);
        let suspected = ProcessLoss::ProcessAbsent {
            executor: "bgsrv-ub".into(),
        };
        let failed = |kind| ResidencyResult::Failed {
            kind,
            diagnostic: "x".into(),
            cell_outcome: None,
            contended: false,
        };

        let mut running = cell_holding(&fence, "sess", 7, 2, running_status());
        running.executor_id = String::new();
        running.executor_display_name = None;
        assert_eq!(
            confirm_suspected_loss(
                &terminal,
                &suspected,
                &ResidencyResult::State {
                    cell: running.clone()
                }
            ),
            None,
            "the executor still runs it"
        );
        running.occupancy.processes.clear();
        assert_eq!(
            confirm_suspected_loss(
                &terminal,
                &suspected,
                &ResidencyResult::State { cell: running }
            ),
            Some(suspected.clone()),
            "a fresh cell without the process confirms it, named after the advertisement"
        );

        let advanced = ProcessLoss::EpochAdvanced {
            executor: "bgsrv-ub".into(),
            from: 7,
            to: 8,
        };
        assert_eq!(
            confirm_suspected_loss(
                &terminal,
                &advanced,
                &failed(ResidencyFailureKind::StaleEpoch)
            ),
            Some(advanced.clone())
        );
        assert_eq!(
            confirm_suspected_loss(
                &terminal,
                &suspected,
                &failed(ResidencyFailureKind::StaleEpoch)
            ),
            Some(ProcessLoss::EnvironmentReplaced {
                executor: "bgsrv-ub".into()
            })
        );
        assert_eq!(
            confirm_suspected_loss(
                &terminal,
                &suspected,
                &failed(ResidencyFailureKind::NotFound)
            ),
            Some(ProcessLoss::LeaseGone {
                executor: Some("bgsrv-ub".into())
            })
        );
        for kind in [
            ResidencyFailureKind::Unavailable,
            ResidencyFailureKind::InvalidState,
            ResidencyFailureKind::Admission,
        ] {
            assert_eq!(
                confirm_suspected_loss(&terminal, &suspected, &failed(kind)),
                None
            );
        }

        // A retirement is confirmed by the refusal a retired residency gives a
        // renewal, and survives the husk being swept.
        let retired = ProcessLoss::EnvironmentRetired {
            executor: "bgsrv-ub".into(),
            diagnostic: "teardown unverified".into(),
        };
        for kind in [
            ResidencyFailureKind::InvalidState,
            ResidencyFailureKind::NotFound,
        ] {
            assert_eq!(
                confirm_suspected_loss(&terminal, &retired, &failed(kind)),
                Some(retired.clone())
            );
        }
        assert_eq!(
            confirm_suspected_loss(
                &terminal,
                &retired,
                &failed(ResidencyFailureKind::Unavailable)
            ),
            None
        );
    }

    /// An unprobeable absence needs two snapshots from every connected
    /// executor after it was first seen; a link opened since counts from zero.
    #[test]
    fn an_unroutable_loss_waits_for_two_fresh_snapshots_from_every_executor() {
        let receipts = |entries: &[(&str, u64, u64)]| {
            entries
                .iter()
                .map(|(executor, generation, received)| {
                    (
                        executor.to_string(),
                        SnapshotReceipt {
                            generation: *generation,
                            received: *received,
                        },
                    )
                })
                .collect::<std::collections::HashMap<_, _>>()
        };
        let mut watch = ProcessLossWatch::default();
        assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 10), ("b", 1, 4)])));
        assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 11), ("b", 1, 6)])));
        assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 12), ("b", 2, 1)])));
        assert!(watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 12), ("b", 2, 2)])));

        // Seen alive in between: the count starts over.
        watch.clear("t");
        assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 12)])));
        assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 13)])));
        // No connected executor can ever vouch for an absence.
        assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[])));
    }

    async fn terminal_status(db: &LocalDb, terminal_id: &str) -> Option<String> {
        db.query_opt(
            "SELECT status FROM job_terminals WHERE id = ?1",
            params![terminal_id.to_string()],
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    async fn exit_seeded_node_terminal(db: &LocalDb) {
        db.execute(
            "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50 WHERE session_id='s1'",
            (),
        )
        .await
        .unwrap();
    }

    /// cairn/4537. Delete used to only stop, so an exited terminal could not be
    /// deleted at all: the stop's binding lookup raised a storage row-conversion
    /// error, and a same-slug collision could never be cleared.
    #[tokio::test(flavor = "multi_thread")]
    async fn deleting_an_exited_node_terminal_removes_it() {
        let db = cairn_core_base::storage::migrated_test_db("term_delete_exited_node.db").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db);
        seed(&orch.db.local).await;
        exit_seeded_node_terminal(&orch.db.local).await;

        delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
            .await
            .unwrap();
        assert_eq!(terminal_status(&orch.db.local, "t").await, None);
        // The task's terminal of the same slug belongs to another owner.
        assert_eq!(
            terminal_status(&orch.db.local, "task-t").await.as_deref(),
            Some("running")
        );
        assert!(emitter
            .events_named("db-change")
            .iter()
            .any(|event| event["table"] == "job_terminals" && event["action"] == "delete"));

        delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
            .await
            .unwrap_err();
    }

    /// A waiter still armed on a terminal's exit when the terminal is removed
    /// hears how it actually ended, not that Cairn lost it.
    #[tokio::test(flavor = "multi_thread")]
    async fn removing_an_exited_terminal_settles_its_exit_waiter_with_the_real_exit() {
        let db = cairn_core_base::storage::migrated_test_db("term_remove_settles_waiter.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_live_turn(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50, output_tail='boom'
                 WHERE session_id='s1'",
                (),
            )
            .await
            .unwrap();
        let uri = node_uri();
        let facts =
            vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some(&uri),
            Some(&facts),
            "agent",
        )
        .await
        .unwrap();

        delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
            .await
            .unwrap();

        let exits = orch
            .db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_type='direct'
                   AND content LIKE '[Terminal exit]%'
                   AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-live')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(exits.len(), 1, "{exits:?}");
        assert!(exits[0].contains("boom"), "{}", exits[0]);
        let subs = cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
            &orch.db.local,
            "j",
        )
        .await
        .unwrap();
        assert!(
            !subs
                .iter()
                .any(|sub| sub.source_ref.as_deref() == Some(uri.as_str())),
            "the removal must consume the one-shot exit subscription"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn deleting_an_exited_project_terminal_removes_it() {
        let db = cairn_core_base::storage::migrated_test_db("term_delete_exited_project.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id, project_id, session_id, command, status, exit_code, created_at, exited_at, slug)
                 VALUES('proj-t', 'p', 'proj-s', 'true', 'exited', 0, 1, 60, 'proj')",
                (),
            )
            .await
            .unwrap();

        delete_terminal_by_resource(
            &orch,
            &CairnResource::ProjectTerminal {
                project: "p".into(),
                slug: "proj".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(terminal_status(&orch.db.local, "proj-t").await, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_ended_terminal_stops_idempotently_and_reports_why_it_cannot_act() {
        let db = cairn_core_base::storage::migrated_test_db("term_stop_ended.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        exit_seeded_node_terminal(&orch.db.local).await;

        assert_eq!(
            stop_terminal_by_session(&orch, "s1").await,
            Ok(StopOutcome::AlreadyEnded)
        );
        assert_eq!(
            stop_terminal_by_session(&orch, "no-such-session").await,
            Ok(StopOutcome::AlreadyEnded)
        );
        resize_terminal_by_session(&orch, "s1", 80, 24)
            .await
            .unwrap_err();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn deleting_a_closing_terminal_succeeds_and_a_missing_one_is_not_found() {
        let db = cairn_core_base::storage::migrated_test_db("term_delete_closing.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "UPDATE job_terminals SET status='closing' WHERE session_id='s1'",
                (),
            )
            .await
            .unwrap();

        delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
            .await
            .unwrap();
        assert_eq!(
            terminal_status(&orch.db.local, "t").await.as_deref(),
            Some("closing")
        );
        // Create refuses the slug until the removal completes, so acting on a
        // closing terminal must not advise creating it again.
        resize_terminal_by_session(&orch, "s1", 80, 24)
            .await
            .unwrap_err();

        delete_terminal_by_resource(&orch, &node_terminal_resource("nope"))
            .await
            .unwrap_err();
    }

    /// The first delete keeps the stop-then-read workflow: the process is
    /// stopped, the row is finalized by the exit like any other end, and only a
    /// second delete removes it.
    #[tokio::test(flavor = "multi_thread")]
    async fn deleting_a_running_terminal_stops_it_and_a_second_delete_removes_it() {
        let db = cairn_core_base::storage::migrated_test_db("term_delete_two_stage.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("dev");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, target, "sleep 600").await;
        executor.post();

        delete_terminal_by_resource(&orch, &node_terminal_resource("dev"))
            .await
            .unwrap();
        // Stopping is not ending: the row waits for the process's exit.
        assert_eq!(
            read_terminal(&orch.db.local, &session_id).await.0,
            "running"
        );

        assert!(
            settle_lost_terminal(&orch, &session_id, Some(143), "stopped")
                .await
                .unwrap()
        );
        let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
        assert_eq!((status.as_str(), code), ("exited", Some(143)));

        delete_terminal_by_resource(&orch, &node_terminal_resource("dev"))
            .await
            .unwrap();
        let remaining = orch
            .db
            .local
            .query_opt(
                "SELECT id FROM job_terminals WHERE session_id = ?1",
                params![session_id.clone()],
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(remaining, None);
    }

    /// The UI's close dropped an exited tab from its cache but left the row, so
    /// the tab came back on the next refetch: the release it attempted could
    /// never find a running terminal.
    #[tokio::test(flavor = "multi_thread")]
    async fn closing_an_exited_terminal_tab_removes_its_row() {
        let db = cairn_core_base::storage::migrated_test_db("term_close_exited_tab.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        exit_seeded_node_terminal(&orch.db.local).await;

        crate::terminal_host::close_job_terminal(&orch, "t".into())
            .await
            .unwrap();
        assert_eq!(terminal_status(&orch.db.local, "t").await, None);
    }

    /// After a host restart a terminal is `recovering` with no live session.
    /// Deleting it closes it through its persisted fence, which the release
    /// lookup must accept for the `closing` row the close leaves behind.
    #[tokio::test(flavor = "multi_thread")]
    async fn deleting_a_recovering_terminal_closes_it_through_its_persisted_fence() {
        let db = cairn_core_base::storage::migrated_test_db("term_delete_recovering.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        let (target, fence) = test_terminal_target("dev");
        let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
        let session_id = spawn_node_terminal(&orch, target, "sleep 600").await;
        executor.post();
        orch.pty_state.sessions.lock().unwrap().clear();
        orch.db
            .local
            .execute(
                format!(
                    "UPDATE job_terminals SET status='recovering' WHERE session_id='{session_id}'"
                ),
                (),
            )
            .await
            .unwrap();
        let waiting = terminal_wait(
            &orch,
            "dev",
            cairn_core::internal::runs::batches::types::TerminalWaitEvent::Exit,
            None,
        );

        delete_terminal_by_resource(&orch, &node_terminal_resource("dev"))
            .await
            .unwrap();
        assert_eq!(
            read_terminal(&orch.db.local, &session_id).await.0,
            "closing"
        );
        executor.mutate(|cell| {
            cell.occupancy
                .processes
                .get_mut(&session_id)
                .unwrap()
                .status = ResidentProcessStatus::Stopped;
        });
        crate::terminal_host::reconcile_terminal_lifecycle(&orch)
            .await
            .unwrap();
        // A wait on the closed terminal answers rather than polling a row that
        // is gone: nothing can make it exit now.
        let answered = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
            .await
            .expect("a wait on a closed terminal answers")
            .unwrap();
        assert!(
            answered
                .as_ref()
                .is_err_and(|error| error.contains("no longer exists")),
            "{answered:?}"
        );
    }

    /// With its executor away, a recovering terminal's delete fences it as
    /// `closing` and says the removal finishes when the executor returns.
    #[tokio::test(flavor = "multi_thread")]
    async fn deleting_a_recovering_terminal_whose_executor_is_away_leaves_it_closing() {
        let db = cairn_core_base::storage::migrated_test_db("term_delete_recovering_away.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        orch.db
            .local
            .execute(
                "UPDATE job_terminals SET status='recovering', residency_holder='terminal:j',
                     residency_incarnation_id='inc', cell_epoch=1
                 WHERE session_id='s1'",
                (),
            )
            .await
            .unwrap();

        delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
            .await
            .unwrap();
        assert_eq!(
            terminal_status(&orch.db.local, "t").await.as_deref(),
            Some("closing")
        );
    }
}

/// A job's terminal cell on a colocated executor that answers every residency
/// operation, for tests in this crate and in the transport that compose a
/// terminal's lifecycle through the installed hosts.
#[cfg(any(test, feature = "test-utils"))]
pub mod terminal_testing {
    use cairn_core::internal::orchestrator::Orchestrator;
    use std::sync::{Arc, Mutex};

    /// A cell held by job `job`'s residency over the checkout at `repository`,
    /// with no process in it yet.
    pub fn terminal_cell(
        job: &str,
        repository: &str,
    ) -> cairn_common::executor_protocol::PersistentCellState {
        use cairn_common::executor_protocol::*;
        PersistentCellState {
            observed_head: None,
            size_bytes: 0,
            class_completions: Vec::new(),
            executor_id: String::new(),
            executor_display_name: None,
            project_id: "p".into(),
            cell_id: "cell".into(),
            path: "/cell".into(),
            workspace_name: "cell".into(),
            repository: repository.into(),
            checkout_kind: CellCheckoutKind::ExistingCheckout,
            git_common_dir: None,
            authority_path: "/cell/.authority".into(),
            lifecycle: PersistentCellLifecycle::Active,
            cell_epoch: 7,
            last_sealed_commit: Some("base".into()),
            last_distance: None,
            quarantine_reason: None,
            last_used_unix_ms: 1,
            last_affinity_key: None,
            preparation_fingerprint: None,
            residency: Some(CellResidency {
                shared_memory_acquisitions: Vec::new(),
                retirement: None,
                holder: ResidencyHolder::Job { job_id: job.into() },
                repository: RepositoryLocator::ExistingCheckout {
                    project_id: "p".into(),
                    repository_id: "p".into(),
                    absolute_path: repository.into(),
                },
                owner_ref: None,
                selector: None,
                incarnation_id: "incarnation".into(),
                current_base_commit: "base".into(),
                phase: ResidencyPhase::Active,
                last_heartbeat_unix_ms: 1,
                reclaim_deadline_unix_ms: 0,
                death_policy: OwnerDeathPolicy {
                    heartbeat_timeout_ms: 60_000,
                    reclaim_grace_ms: 60_000,
                },
                footprint: ResidencyFootprint {
                    memory_bytes: 1,
                    disk_growth_bytes: 1,
                },
                state_revision: 1,
                events: Vec::new(),
            }),
            occupancy: CellOccupancy::default(),
            seeded_from: None,
            sticky_until_unix_ms: None,
        }
    }
    /// Attach a colocated executor reporting `cell`, and answer every residency
    /// operation that reaches its link the way an executor does: a start puts a
    /// terminal process named `slug` in the cell, and a stop reports the cell and
    /// then the process's exit. Each operation is logged by name, a start or stop
    /// as `StartProcess:<process key>` / `StopProcess:<process key>`.
    pub fn attach_answering_executor(
        orch: &Orchestrator,
        mut cell: cairn_common::executor_protocol::PersistentCellState,
        slug: &str,
    ) -> Arc<Mutex<Vec<String>>> {
        use cairn_common::executor_protocol::*;
        let fleet = orch.fleet.clone();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let generation = fleet.attach_executor(sender);
        assert!(fleet.set_executor_snapshot(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                cells: vec![cell.clone()],
                ..Default::default()
            },
            ExecutorSubstrateReport::default(),
        ));
        let operations = Arc::new(Mutex::new(Vec::new()));
        let log = operations.clone();
        let slug = slug.to_string();
        cairn_common::task::spawn(async move {
            while let Some(message) = receiver.recv().await {
                let ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation,
                    ..
                } = message
                else {
                    continue;
                };
                let stopped = match &operation {
                    ResidencyOperation::StartProcess { process_key, .. } => {
                        log.lock()
                            .unwrap()
                            .push(format!("StartProcess:{process_key}"));
                        cell.occupancy.processes.insert(
                            process_key.clone(),
                            ResidentProcess {
                                recorded_descendants: Vec::new(),
                                generation: 1,
                                kind: ResidentProcessKind::Terminal { slug: slug.clone() },
                                spec: None,
                                status: ResidentProcessStatus::Starting,
                                reservation: None,
                                live_usage: None,
                                charge: None,
                            },
                        );
                        assert!(fleet.set_executor_snapshot(
                            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                            generation,
                            FleetSnapshot {
                                cells: vec![cell.clone()],
                                ..Default::default()
                            },
                            ExecutorSubstrateReport::default(),
                        ));
                        None
                    }
                    ResidencyOperation::StopProcess { fence, process_key } => {
                        log.lock()
                            .unwrap()
                            .push(format!("StopProcess:{process_key}"));
                        Some((fence.clone(), process_key.clone()))
                    }
                    other => {
                        let name = format!("{other:?}");
                        log.lock()
                            .unwrap()
                            .push(name.split([' ', '{']).next().unwrap_or_default().into());
                        None
                    }
                };
                fleet.handle_executor_message(
                    cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::ResidencyResponse {
                        correlation_id,
                        result: ResidencyResult::State { cell: cell.clone() },
                    },
                );
                if let Some((fence, process_key)) = stopped {
                    fleet.handle_executor_message(
                        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::ResidentProcessEvent {
                            event: ResidentProcessEvent {
                                holder: fence.holder,
                                incarnation_id: fence.incarnation_id,
                                cell_epoch: fence.cell_epoch,
                                process_key,
                                process_generation: 1,
                                event: ResidentProcessEventKind::State {
                                    status: ResidentProcessStatus::Exited {
                                        finished_at_unix_ms: 2,
                                        exit_code: Some(143),
                                        restartable: true,
                                        executor_lost: false,
                                        evidence: None,
                                    },
                                },
                            },
                        },
                    );
                }
            }
        });
        operations
    }
}

/// A retire of an idle warm process is a release, never a stop of the job's
/// terminal; an operator Stop is the control that does stop it. These drive the
/// engine's retire and stop paths, which reach the terminal through the
/// callback surface this crate implements.
#[cfg(test)]
mod release_keeps_terminal_tests {
    use super::terminal_testing::{attach_answering_executor, terminal_cell};
    use cairn_core::internal::agent_process::process::RunHandle;
    use cairn_core::runs::queries::restart_resume_tests::{
        await_prompts, host_recording, launch_prompts, seed_node_job, seed_turn, text,
    };
    use std::sync::Arc;

    /// What retires the idle warm process in
    /// [`a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session`].
    #[derive(Clone, Copy, Debug)]
    enum IdleRelease {
        /// A direct retire on these grounds, recorded as this cause.
        Retire(
            cairn_core::internal::orchestrator::lifecycle::RetireGrounds,
            cairn_core::internal::orchestrator::lifecycle::RetireCause,
        ),
        /// The warm collector's memory eviction, forced by a host with no memory
        /// available.
        MemoryEviction,
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pipe_pressure_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
    ) {
        a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
            IdleRelease::Retire(
                cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipePressure,
                cairn_core::internal::orchestrator::lifecycle::RetireCause::PipePressure,
            ),
            "pipe_pressure_release",
        )
        .await;
    }

    /// cairn/9043: a retire to the idle pipe budget is invisible to the job in
    /// the same way. The job settles as `complete`, as after any Keep retire of a
    /// job whose turn finished, never failed or cancelled; nothing reads the exit
    /// as a loss (no turn is minted for it); its terminal keeps running; and the
    /// next message resumes the persisted session cold.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pipe_budget_retire_is_invisible_and_the_next_message_resumes_the_session() {
        a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
            IdleRelease::Retire(
                cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipeBudget,
                cairn_core::internal::orchestrator::lifecycle::RetireCause::PipeBudget,
            ),
            "pipe_budget_idle",
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_memory_eviction_keeps_the_bound_terminal_and_the_next_message_resumes_the_session() {
        a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
            IdleRelease::MemoryEviction,
            "warm_evict",
        )
        .await;
    }

    /// Retiring an idle warm process, under pipe or memory pressure, is a release,
    /// not a stop. The job's dev-server terminal, bound to a live process on an
    /// executor, receives no stop and keeps running; the next message is delivered
    /// through the ordinary continuation and resumes the same persisted session.
    /// An operator Stop of the same job is the control: it does send the
    /// terminal's process a stop, and the terminal ends.
    async fn a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
        release: IdleRelease,
        exit_reason: &str,
    ) {
        use cairn_core::internal::orchestrator::lifecycle::{
            kill_session_with_reason, retire_unowned_idle, TerminalPolicy,
        };
        let (mut orch, db, prompts, starts, _backend) =
            host_recording(&format!("release-composed-{exit_reason}"), false).await;
        orch.warm_gc = Some(Arc::new(match release {
            IdleRelease::Retire(..) => {
                cairn_core::internal::agent_process::gc::WarmProcessGC::new(6)
            }
            IdleRelease::MemoryEviction => {
                cairn_core::internal::agent_process::gc::WarmProcessGC::with_memory_for_test(
                    6,
                    cairn_core::internal::agent_process::memory::SystemMemory {
                        total: 8 * cairn_session::agent_process::gc::GIB,
                        available: 0,
                    },
                )
            }
        }));
        seed_node_job(&db, "j", 1, "active").await;
        seed_turn(
            &db,
            "turn-j",
            "j",
            Some("r-j"),
            1,
            "complete",
            "initial",
            None,
        )
        .await;

        // The dev server, started through the terminal spawn path on an executor
        // holding the job's cell: a live session whose lease names that cell's
        // process, and the exit handler that settles its row.
        let repository = text(&db, "SELECT repo_path FROM projects WHERE id = ?1", "p")
            .await
            .expect("the project row");
        let operations = attach_answering_executor(&orch, terminal_cell("j", &repository), "dev");
        let terminal = super::spawn_job_terminal_for_test(
            &orch,
            cairn_uri::CairnResource::NodeTerminal {
                project: "p".into(),
                number: 1,
                exec_seq: 1,
                node_id: "builder".into(),
                slug: "dev".into(),
            },
            "j",
            "bun dev",
            cairn_common::executor_protocol::ResidencyFence {
                holder: cairn_common::executor_protocol::ResidencyHolder::Job {
                    job_id: "j".into(),
                },
                incarnation_id: "incarnation".into(),
                cell_epoch: 7,
            },
        )
        .await
        .expect("the dev server starts");
        assert_eq!(
            *operations.lock().unwrap(),
            [format!("StartProcess:{terminal}")]
        );
        let terminal_status = || {
            text(
                &db,
                "SELECT status FROM job_terminals WHERE session_id = ?1",
                &terminal,
            )
        };
        assert_eq!(terminal_status().await.as_deref(), Some("running"));
        let stops = || {
            operations
                .lock()
                .unwrap()
                .iter()
                .filter(|operation| operation.starts_with("StopProcess"))
                .cloned()
                .collect::<Vec<_>>()
        };

        orch.process_state
            .register_process("r-j".into(), RunHandle::test_handle(Some("s-j"), Some("j")))
            .unwrap();
        orch.process_state.transition_to_warm("r-j");

        let releasing = orch.clone();
        match release {
            IdleRelease::Retire(grounds, cause) => {
                let retired = tokio::task::spawn_blocking(move || {
                    retire_unowned_idle(&releasing, "r-j", grounds)
                })
                .await
                .unwrap()
                .expect("idle, unowned and unprotected");
                assert_eq!(retired.cause, cause);
            }
            IdleRelease::MemoryEviction => {
                let evicted = tokio::task::spawn_blocking(move || {
                    releasing.collect_warm_for_test(
                        cairn_core::internal::agent_process::gc::SpawnRoom::None,
                    )
                })
                .await
                .unwrap();
                assert_eq!(evicted, vec!["r-j".to_string()]);
            }
        }
        assert!(!orch.process_state.has_process("r-j").unwrap_or(false));
        assert_eq!(
            text(&db, "SELECT exit_reason FROM runs WHERE id = ?1", "r-j")
                .await
                .as_deref(),
            Some(exit_reason)
        );
        // Nothing reads the exit as a loss: the job settles as complete (its
        // turn had finished and its process is gone, as after any Keep retire),
        // the run exited rather than failed, and no turn was minted to report it.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            text(&db, "SELECT status FROM jobs WHERE id = ?1", "j")
                .await
                .as_deref(),
            Some("complete")
        );
        assert_eq!(
            text(&db, "SELECT status FROM runs WHERE id = ?1", "r-j")
                .await
                .as_deref(),
            Some("exited")
        );
        assert_eq!(
            text(
                &db,
                "SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE job_id = ?1",
                "j"
            )
            .await
            .as_deref(),
            Some("1")
        );

        let woken = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::continue_job_impl(
                cairn_core::execution::jobs::WakeCause::Addressed,
                &woken,
                "j",
                Some(cairn_core::execution::jobs::ResumeMessage::authored(
                    "next message",
                )),
                None,
                None,
            )
        })
        .await
        .unwrap()
        .expect("the message is delivered");
        await_prompts(&prompts, 1).await;
        let prompt = launch_prompts(&db, &prompts, "j").await;
        assert!(prompt.contains("next message"), "{prompt}");
        assert_eq!(
            *starts.lock().unwrap(),
            [cairn_core::internal::backends::SessionStart::Resume {
                session_id: "s-j".into(),
                backend_id: "handle-j".into(),
            }],
            "the delivery resumes the persisted session natively"
        );
        assert_eq!(
            text(&db, "SELECT status FROM sessions WHERE id = ?1", "s-j")
                .await
                .as_deref(),
            Some("open")
        );
        assert_eq!(
            text(
                &db,
                "SELECT current_session_id FROM jobs WHERE id = ?1",
                "j"
            )
            .await
            .as_deref(),
            Some("s-j")
        );

        // Nothing the release or the delivery did reached the terminal's process.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(stops().is_empty(), "{:?}", operations.lock().unwrap());
        assert_eq!(
            terminal_status().await.as_deref(),
            Some("running"),
            "the dev server survives the release"
        );
        assert!(orch
            .pty_state
            .sessions
            .lock()
            .unwrap()
            .contains_key(&terminal));

        // The control: an operator Stop of the resumed run ends the job's work.
        let resumed = text(
            &db,
            "SELECT id FROM runs WHERE job_id = ?1 AND id != 'r-j'",
            "j",
        )
        .await
        .expect("the delivery launched a run");
        let stopping = orch.clone();
        tokio::task::spawn_blocking(move || {
            kill_session_with_reason(&stopping, &resumed, "user_stop", TerminalPolicy::Finalize)
        })
        .await
        .unwrap()
        .unwrap();
        // The Stop's own stop goes out first; the exit it produces settles the
        // terminal, whose handler then releases the exited process with another.
        let expected = format!("StopProcess:{terminal}");
        let sent = stops();
        assert!(
            !sent.is_empty() && sent.iter().all(|stop| *stop == expected),
            "{sent:?}"
        );
        for _ in 0..500 {
            if terminal_status().await.as_deref() != Some("running") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            terminal_status().await.as_deref(),
            Some("exited"),
            "the operator's Stop ends the terminal"
        );
    }
}
