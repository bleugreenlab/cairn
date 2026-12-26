use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use cairn_db::turso::params;
use cairn_workflow::gates::store::{
    latch_foreclosure_conn, list_gates_conn, list_gates_for_executions_conn,
    list_held_executions_conn, list_waiting_gate_predicates_conn, record_outcome_conn,
    record_query_observation_conn, release_execution_conn, HeldExecution,
};
use tokio::sync::mpsc;

use super::authoring::{gate_vocabulary, is_query_clause};
use super::query::{QueryReadError, QuerySpec};
use super::vocabulary::{GateContext, GateOutcome, GateVocabulary};
use crate::messages::queued::DeliveryUrgency;
use crate::models::ExecutionGate;
use crate::orchestrator::Orchestrator;
use crate::routes::TriggerClause;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

const QUERY_CADENCE_SECS: i64 = 30;
const QUERY_READS_PER_PASS: usize = 4;

static NOTIFY: OnceLock<Mutex<Option<mpsc::UnboundedSender<()>>>> = OnceLock::new();

fn notifier() -> &'static Mutex<Option<mpsc::UnboundedSender<()>>> {
    NOTIFY.get_or_init(|| Mutex::new(None))
}

pub fn notify_gate_evidence_changed() {
    if let Ok(sender) = notifier().lock() {
        if let Some(sender) = sender.as_ref() {
            let _ = sender.send(());
        }
    }
}

pub(crate) fn install_sweep_notifier(orch: Orchestrator) {
    let (tx, rx) = mpsc::unbounded_channel();
    if let Ok(mut sender) = notifier().lock() {
        *sender = Some(tx);
    }
    cairn_db::admission_hint::install(notify_gate_evidence_changed);
    cairn_common::task::spawn(super::pulse::run_gate_sweep_loop(
        orch,
        rx,
        super::pulse::SweepLoopConfig::default(),
    ));
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReleaseCause {
    Satisfied,
    Override { principal: serde_json::Value },
    GatesRemoved,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReleaseOutcome {
    Released,
    NotHeld,
}

impl ReleaseOutcome {
    pub fn released(&self) -> bool {
        matches!(self, Self::Released)
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    pub released: Vec<String>,
    pub foreclosed: Vec<String>,
    pub evaluated: usize,
    pub candidates: usize,
    pub clauses: BTreeMap<(String, &'static str), usize>,
    pub asks: super::ask_conditions::AskSweepReport,
    pub queue: crate::execution::queue::SettleTimings,
}

pub async fn sweep(orch: &Orchestrator) -> Result<SweepReport, String> {
    sweep_at(orch, orch.services.clock.now()).await
}

pub async fn sweep_at(orch: &Orchestrator, now: i64) -> Result<SweepReport, String> {
    sweep_with(orch, &gate_vocabulary(), now).await
}

#[doc(hidden)]
pub async fn sweep_with(
    orch: &Orchestrator,
    vocabulary: &GateVocabulary,
    now: i64,
) -> Result<SweepReport, String> {
    crate::notifications::open_lapsed_recoveries(orch, now).await;
    crate::notifications::parent_wakes::deliver_due(orch, now).await;
    crate::threads::moves::deliver_pending_move_notices(orch).await;
    crate::orchestrator::wakes::recover_held_work(orch, now).await?;
    let mut report = SweepReport::default();
    let mut held = Vec::new();
    for (db_index, db) in orch.db.all_dbs().await.into_iter().enumerate() {
        let listed = db
            .read(|conn| Box::pin(async move { held_with_gates_conn(conn).await }))
            .await
            .map_err(|error| format!("failed to list held executions: {error}"))?;
        held.extend(
            listed
                .into_iter()
                .map(|(execution, gates)| (db_index, db.clone(), execution, gates)),
        );
    }
    held.sort_by(|(a_db, _, a, _), (b_db, _, b, _)| {
        (
            a.held_since,
            a_db,
            a.issue_number.is_none(),
            a.issue_number,
            a.seq,
            &a.execution_id,
        )
            .cmp(&(
                b.held_since,
                b_db,
                b.issue_number.is_none(),
                b.issue_number,
                b.seq,
                &b.execution_id,
            ))
    });
    report.evaluated = held.len();
    let held_ids: HashSet<String> = held
        .iter()
        .map(|(_, _, execution, _)| execution.execution_id.clone())
        .collect();
    let query_reads = due_query_reads(held.iter().flat_map(|(_, _, _, gates)| gates), now);
    let mut candidates = Vec::new();
    for (_, db, execution, gates) in held {
        match resolve_gates(orch, &db, vocabulary, &execution, &gates, &query_reads, now).await {
            Ok(resolved) => {
                orch.sweep_pulse
                    .note_evaluated(&execution.execution_id, now);
                for (fact, outcome) in resolved.outcomes {
                    *report.clauses.entry((fact, outcome)).or_default() += 1;
                }
                report.foreclosed.extend(resolved.evaluation.foreclosed);
                if resolved.all_satisfied {
                    candidates.push(Candidate {
                        db,
                        execution,
                        gates_moved: resolved.gates_moved,
                    });
                } else if resolved.gates_moved {
                    announce_gates_moved(orch, &db, &execution.execution_id).await;
                }
            }
            Err(error) => log::error!(
                "gate sweep could not evaluate held execution {}: {error}",
                execution.execution_id
            ),
        }
    }
    report.candidates = candidates.len();
    release_candidates(orch, &candidates, now, &mut report).await;
    report.queue = crate::execution::queue::settle_timed(orch).await?.1;
    if let Err(error) = crate::execution::placement::jobs::sweep(orch).await {
        log::warn!("queue placement sweep: {error}");
    }
    orch.sweep_pulse.retain_evaluated(&held_ids);
    report.asks = super::ask_conditions::sweep_ask_conditions(orch, vocabulary, now).await;
    crate::threads::headlines::announce_expired(&orch.db.local, now).await;
    Ok(report)
}

struct Candidate {
    db: Arc<LocalDb>,
    execution: HeldExecution,
    gates_moved: bool,
}

async fn release_candidates(
    orch: &Orchestrator,
    candidates: &[Candidate],
    now: i64,
    report: &mut SweepReport,
) {
    for candidate in candidates {
        let id = &candidate.execution.execution_id;
        match release_in(orch, &candidate.db, id, ReleaseCause::Satisfied, now).await {
            Ok(ReleaseOutcome::Released) => report.released.push(id.clone()),
            Ok(ReleaseOutcome::NotHeld) => {
                if candidate.gates_moved {
                    announce_gates_moved(orch, &candidate.db, id).await;
                }
            }
            Err(error) => log::error!("gate sweep could not release {id}: {error}"),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Evaluation {
    pub released: bool,
    pub foreclosed: Vec<String>,
    pub waiting: Vec<String>,
}

pub async fn evaluate_execution(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Evaluation, String> {
    evaluate_execution_at(orch, execution_id, orch.services.clock.now()).await
}

pub(crate) async fn evaluate_execution_at(
    orch: &Orchestrator,
    execution_id: &str,
    now: i64,
) -> Result<Evaluation, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let wanted = execution_id.to_string();
    let held = db
        .read(|conn| Box::pin(async move { list_held_executions_conn(conn).await }))
        .await
        .map_err(|error| format!("failed to list held executions: {error}"))?
        .into_iter()
        .find(|held| held.execution_id == wanted);
    match held {
        Some(held) => evaluate_held(orch, &db, &gate_vocabulary(), &held, now).await,
        None => Ok(Evaluation::default()),
    }
}

async fn gates_of(db: &LocalDb, execution_id: &str) -> Result<Vec<ExecutionGate>, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move { list_gates_conn(conn, &execution_id).await })
    })
    .await
    .map_err(|error| format!("failed to list gates: {error}"))
}

async fn evaluate_held(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    vocabulary: &GateVocabulary,
    execution: &HeldExecution,
    now: i64,
) -> Result<Evaluation, String> {
    let gates = gates_of(db, &execution.execution_id).await?;
    evaluate_gates(orch, db, vocabulary, execution, &gates, now).await
}

async fn held_with_gates_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
) -> DbResult<Vec<(HeldExecution, Vec<ExecutionGate>)>> {
    let held = list_held_executions_conn(conn).await?;
    let ids: Vec<String> = held
        .iter()
        .map(|execution| execution.execution_id.clone())
        .collect();
    let mut gates = list_gates_for_executions_conn(conn, &ids).await?;
    Ok(held
        .into_iter()
        .map(|execution| {
            let listed = gates.remove(&execution.execution_id).unwrap_or_default();
            (execution, listed)
        })
        .collect())
}

#[doc(hidden)]
pub async fn evaluate_gates(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    vocabulary: &GateVocabulary,
    execution: &HeldExecution,
    gates: &[ExecutionGate],
    now: i64,
) -> Result<Evaluation, String> {
    let query_reads = due_query_reads(gates.iter(), now);
    let Resolved {
        mut evaluation,
        all_satisfied,
        gates_moved,
        ..
    } = resolve_gates(orch, db, vocabulary, execution, gates, &query_reads, now).await?;
    if all_satisfied {
        match release_in(
            orch,
            db,
            &execution.execution_id,
            ReleaseCause::Satisfied,
            now,
        )
        .await?
        {
            ReleaseOutcome::Released => evaluation.released = true,
            ReleaseOutcome::NotHeld => {}
        }
    }
    if gates_moved && !evaluation.released {
        announce_gates_moved(orch, db, &execution.execution_id).await;
    }
    Ok(evaluation)
}

struct Resolved {
    evaluation: Evaluation,
    all_satisfied: bool,
    gates_moved: bool,
    outcomes: Vec<(String, &'static str)>,
}

async fn announce_gates_moved(orch: &Orchestrator, db: &LocalDb, execution_id: &str) {
    let change =
        crate::notify::execution_gates_db_change_for_execution(db, execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
}

fn query_due_at(checked_at: Option<i64>, now: i64) -> i64 {
    checked_at.map_or(now, |at| at.saturating_add(QUERY_CADENCE_SECS))
}

fn due_query_reads<'a>(
    gates: impl Iterator<Item = &'a ExecutionGate>,
    now: i64,
) -> HashSet<String> {
    let mut due: Vec<_> = gates
        .filter(|gate| {
            !gate.is_satisfied()
                && query_due_at(gate.query_checked_at, now) <= now
                && serde_json::from_str(&gate.predicate_json)
                    .as_ref()
                    .is_ok_and(is_query_clause)
        })
        .map(|gate| (gate.query_checked_at, gate.id.as_str()))
        .collect();
    due.sort_unstable();
    due.into_iter()
        .take(QUERY_READS_PER_PASS)
        .map(|(_, id)| id.to_owned())
        .collect()
}

fn query_reading_matches(gate: &ExecutionGate, now: i64, after: Option<i64>) -> bool {
    gate.last_outcome.as_deref() == Some("satisfied")
        && gate.query_checked_at.is_some_and(|at| {
            query_due_at(Some(at), now) > now && after.is_none_or(|after| at >= after)
        })
}

async fn resolve_gates(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    vocabulary: &GateVocabulary,
    execution: &HeldExecution,
    gates: &[ExecutionGate],
    query_reads: &HashSet<String>,
    now: i64,
) -> Result<Resolved, String> {
    let ctx = GateContext::new(orch, now);
    let mut evaluation = Evaluation::default();
    let mut all_satisfied = true;
    let mut gates_moved = false;
    let mut outcomes = Vec::new();
    for gate in gates {
        if gate.is_satisfied() {
            continue;
        }
        let clause: TriggerClause = match serde_json::from_str(&gate.predicate_json) {
            Ok(clause) => clause,
            Err(error) => {
                all_satisfied = false;
                log::error!("gate {} has an unreadable predicate: {error}", gate.id);
                continue;
            }
        };
        if is_query_clause(&clause) {
            let mut current = gate.clone();
            if query_reads.contains(gate.id.as_str()) {
                let reading = match QuerySpec::parse(&clause) {
                    Ok(spec) => spec
                        .read(&orch.db.local)
                        .await
                        .map(|value| (value, spec.matches(value))),
                    Err(error) => Err(QueryReadError::Query(error)),
                };
                let reading = match reading {
                    Ok(reading) => Ok(reading),
                    Err(QueryReadError::Query(error)) => Err(error),
                    Err(QueryReadError::Deferred) => {
                        all_satisfied = false;
                        outcomes.push(("query".into(), "deferred"));
                        evaluation.waiting.push(format!(
                            "{} (database unavailable for a reading; will retry)",
                            vocabulary.render(&clause)
                        ));
                        continue;
                    }
                };
                db.write(|conn| {
                    let reading = reading.clone();
                    let id = gate.id.clone();
                    Box::pin(async move {
                        record_query_observation_conn(
                            conn,
                            &id,
                            now,
                            reading.as_ref().copied().map_err(String::as_str),
                        )
                        .await
                    })
                })
                .await
                .map_err(|error| format!("could not record query gate {}: {error}", gate.id))?;
                current.query_checked_at = Some(now);
                match reading {
                    Ok((value, matched)) => {
                        current.last_outcome =
                            Some(if matched { "satisfied" } else { "refuted" }.into());
                        current.last_reading = Some(value);
                        current.last_reading_at = Some(now);
                        current.query_error = None;
                    }
                    Err(error) => {
                        current.last_outcome = Some("errored".into());
                        current.query_error = Some(error);
                    }
                }
                gates_moved = true;
            }
            let matched = query_reading_matches(&current, now, None);
            let outcome = match current.last_outcome.as_deref() {
                Some("errored") => "errored",
                Some("refuted") => "refuted",
                _ if matched => "satisfied",
                _ => "no_evidence",
            };
            outcomes.push(("query".into(), outcome));
            if current.query_error.is_some() && query_reads.contains(gate.id.as_str()) {
                if let Err(error) =
                    deliver_query_error(orch, db, execution, &current, &clause).await
                {
                    log::warn!("could not deliver query gate {} error: {error}", gate.id);
                }
            }
            if !matched {
                all_satisfied = false;
                let entry = super::census::render_gate(vocabulary, &current);
                evaluation
                    .waiting
                    .push(format!("{} ({})", entry.predicate, entry.evidence));
            }
            continue;
        }
        let outcome = match vocabulary.resolve(&ctx, &clause).await {
            Ok(outcome) => outcome,
            Err(error) => {
                all_satisfied = false;
                log::warn!("gate {} could not be resolved: {error}", gate.id);
                continue;
            }
        };
        if outcome == GateOutcome::Satisfied {
            if let Err(error) = deliver_tenet_decision(orch, db, execution, &clause, now).await {
                all_satisfied = false;
                log::warn!(
                    "gate {} holds until its tenet's decision is delivered: {error}",
                    gate.id
                );
                continue;
            }
        }
        gates_moved |= record_outcome(db, gate, outcome, now).await?;
        let fact = clause
            .get("fact")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        if outcome == GateOutcome::Satisfied {
            outcomes.push((fact, outcome.as_str()));
            continue;
        }
        all_satisfied = false;
        evaluation.waiting.push(format!(
            "{} ({})",
            vocabulary.render(&clause),
            outcome.evidence_phrase()
        ));
        let mut latched_now = false;
        let reason = match &gate.foreclosed_reason {
            Some(reason) if gate.is_foreclosed() => Some(reason.clone()),
            _ if gate.is_foreclosed() => Some("it can never be satisfied".to_string()),
            _ => match vocabulary.foreclosed(&ctx, &clause).await {
                Ok(Some(reason)) => {
                    latched_now = latch_foreclosure(db, gate, &reason, now).await?;
                    gates_moved |= latched_now;
                    if latched_now {
                        evaluation.foreclosed.push(gate.id.clone());
                    }
                    Some(reason)
                }
                Ok(None) => None,
                Err(error) => {
                    log::warn!("gate {} foreclosure could not be read: {error}", gate.id);
                    None
                }
            },
        };
        outcomes.push((
            fact,
            if reason.is_some() {
                "foreclosed"
            } else {
                outcome.as_str()
            },
        ));
        if let Some(reason) = reason {
            let rendered = vocabulary.render(&clause);
            deliver_foreclosure(
                orch,
                db,
                execution,
                gate,
                gates,
                &rendered,
                &reason,
                latched_now,
            )
            .await?;
        }
    }

    Ok(Resolved {
        evaluation,
        all_satisfied,
        gates_moved,
        outcomes,
    })
}

async fn deliver_tenet_decision(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &HeldExecution,
    clause: &TriggerClause,
    now: i64,
) -> Result<(), String> {
    let is_tenet = clause.get("fact").and_then(serde_json::Value::as_str)
        == Some(crate::tenets::TENET_GATE_FACT);
    let (true, Some(issue_id)) = (is_tenet, execution.issue_id.as_deref()) else {
        return Ok(());
    };
    if crate::tenets::ensure_decision_comment(db, clause, issue_id, now).await? {
        orch.notifier.emit_change("comments");
    }
    Ok(())
}

async fn record_outcome(
    db: &LocalDb,
    gate: &ExecutionGate,
    outcome: GateOutcome,
    now: i64,
) -> Result<bool, String> {
    let satisfied_at = (outcome == GateOutcome::Satisfied).then_some(now);
    if satisfied_at.is_none() && gate.last_outcome.as_deref() == Some(outcome.as_str()) {
        return Ok(false);
    }
    let gate_id = gate.id.clone();
    db.write(|conn| {
        let gate_id = gate_id.clone();
        Box::pin(async move {
            record_outcome_conn(conn, &gate_id, outcome.as_str(), satisfied_at).await
        })
    })
    .await
    .map(|()| true)
    .map_err(|error| format!("failed to record gate outcome: {error}"))
}

pub async fn release(
    orch: &Orchestrator,
    execution_id: &str,
    cause: ReleaseCause,
) -> Result<ReleaseOutcome, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    release_in(orch, &db, execution_id, cause, orch.services.clock.now()).await
}

async fn release_in(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    cause: ReleaseCause,
    now: i64,
) -> Result<ReleaseOutcome, String> {
    let defaults = crate::execution::creation::project_default_branches(&orch.config_dir);
    let execution = execution_id.to_string();
    let outcome = db
        .write(|conn| {
            let defaults = defaults.clone();
            let execution_id = execution.clone();
            let cause = cause.clone();
            Box::pin(
                async move { release_conn(conn, &*defaults, &execution_id, now, &cause).await },
            )
        })
        .await
        .map_err(|error| format!("failed to release execution {execution_id}: {error}"))?;
    match outcome {
        ConnRelease::Released(released) => {
            log::info!("released held execution {execution_id} ({cause:?})");
            announce_release(orch, db, execution_id, released).await;
            Ok(ReleaseOutcome::Released)
        }
        ConnRelease::NotHeld => Ok(ReleaseOutcome::NotHeld),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Released {
    issue_id: Option<String>,
    supersessions: Vec<crate::execution::canonical::Supersession>,
}

pub(crate) async fn announce_release(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    released: Released,
) {
    let Released {
        issue_id,
        supersessions,
    } = released;
    crate::execution::recipe::stop_superseded_agents(orch, &supersessions);
    if let Err(error) = crate::execution::queue::settle(orch).await {
        log::error!("could not settle queue after release {execution_id}: {error}");
    }
    let execution_change =
        crate::notify::execution_db_change_for_id(db, execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", execution_change);
    for change in crate::notify::job_db_changes_for_execution(db, execution_id, "insert").await {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    if let Err(error) = crate::workflow_host::runtime(orch)
        .enqueue_advance(execution_id)
        .await
    {
        log::error!("Could not persist the advance of released execution {execution_id}: {error}");
        if let Some(tx) = orch.effect_tx.as_ref() {
            let _ = tx.send(crate::effects::types::WorkflowEffect::AdvanceDag {
                execution_id: execution_id.to_string(),
                outbox_entry_id: None,
            });
        }
    }
    if let Some(issue_id) = issue_id {
        orch.invalidate_sidebar_active_issues();
        orch.wake_for_issue(&issue_id).await;
    }
}

#[derive(Debug)]
pub(crate) enum ConnRelease {
    Released(Released),
    NotHeld,
}

pub(crate) async fn release_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    defaults: &dyn cairn_workflow::advancement::ProjectDefaultBranches,
    execution_id: &str,
    now: i64,
    cause: &ReleaseCause,
) -> DbResult<ConnRelease> {
    use cairn_workflow::gates::store;

    if !store::release_eligible_conn(conn, execution_id).await? {
        return Ok(ConnRelease::NotHeld);
    }
    let (authored, _) = store::gate_counts_conn(conn, execution_id).await?;
    let existing = list_gates_conn(conn, execution_id).await?;
    let ordinary_satisfied_at = existing
        .iter()
        .filter(|gate| gate.query_checked_at.is_none())
        .filter_map(|gate| gate.satisfied_at)
        .max();
    let live_queries = || existing.iter().filter(|gate| !gate.is_satisfied());
    let authorized = match cause {
        ReleaseCause::Satisfied => {
            !existing.is_empty()
                && live_queries()
                    .all(|gate| query_reading_matches(gate, now, ordinary_satisfied_at))
                && (live_queries().next().is_none()
                    || live_queries().any(|gate| gate.query_checked_at == Some(now)))
        }
        ReleaseCause::GatesRemoved => authored == 0,
        ReleaseCause::Override { .. } => true,
    };
    if !authorized {
        return Ok(ConnRelease::NotHeld);
    }
    let override_json = match cause {
        ReleaseCause::Override { principal } => {
            Some(serde_json::json!({ "principal": principal, "at": now }).to_string())
        }
        ReleaseCause::Satisfied | ReleaseCause::GatesRemoved => None,
    };
    if release_execution_conn(conn, execution_id, now, override_json.as_deref()).await? == 0 {
        return Ok(ConnRelease::NotHeld);
    }
    if matches!(cause, ReleaseCause::Satisfied) {
        for gate in existing.iter().filter(|gate| !gate.is_satisfied()) {
            record_outcome_conn(conn, &gate.id, "satisfied", Some(now)).await?;
        }
    }
    let mut rows = conn
        .query(
            "SELECT e.issue_id, e.lifecycle, e.seq, i.project_id
               FROM executions e LEFT JOIN issues i ON i.id = e.issue_id
              WHERE e.id = ?1",
            params![execution_id],
        )
        .await?;
    let (issue_id, lifecycle, seq, project_id) = match rows.next().await? {
        Some(row) => (
            row.opt_text(0)?,
            row.text(1)?,
            row.opt_i64(2)?,
            row.opt_text(3)?,
        ),
        None => return Ok(ConnRelease::NotHeld),
    };
    drop(rows);
    let project_id = project_id.as_deref();
    let _ =
        cairn_db::stored_status::executions::set_ungated(conn, execution_id, project_id).await?;
    let mut supersessions = Vec::new();
    if let (Some(issue_id), "pending") = (issue_id.as_deref(), lifecycle.as_str()) {
        let actor = match cause {
            ReleaseCause::Override { principal, .. } => {
                crate::execution::canonical::SupersessionActor {
                    kind: "gate-override",
                    reference: Some(principal.to_string()),
                }
            }
            ReleaseCause::Satisfied | ReleaseCause::GatesRemoved => {
                crate::execution::canonical::SupersessionActor {
                    kind: "gate-release",
                    reference: Some(execution_id.to_string()),
                }
            }
        };
        supersessions = crate::execution::canonical::supersede_canonical_conn(
            conn,
            issue_id,
            execution_id,
            &actor,
            now,
        )
        .await?;
        for supersession in &supersessions {
            let _ = cairn_db::stored_status::executions::set_superseded(
                conn,
                &supersession.superseded_execution_id,
                project_id,
                seq,
            )
            .await?;
        }
        conn.execute(
            "UPDATE executions SET lifecycle = 'canonical' WHERE id = ?1",
            params![execution_id],
        )
        .await?;
    }

    crate::execution::advancement::create_jobs_for_execution_conn(conn, defaults, execution_id)
        .await?;
    crate::transitions::outcome::recompute_execution_status_conn(conn, execution_id).await?;
    if let Some(issue_id) = issue_id.as_deref() {
        crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id).await?;
    }
    Ok(ConnRelease::Released(Released {
        issue_id,
        supersessions,
    }))
}

async fn latch_foreclosure(
    db: &LocalDb,
    gate: &ExecutionGate,
    reason: &str,
    now: i64,
) -> Result<bool, String> {
    let gate_id = gate.id.clone();
    let reason = reason.to_string();
    db.write(|conn| {
        let gate_id = gate_id.clone();
        let reason = reason.clone();
        Box::pin(async move { latch_foreclosure_conn(conn, &gate_id, now, &reason).await })
    })
    .await
    .map_err(|error| format!("failed to latch gate foreclosure: {error}"))
}

fn foreclosure_message_id(gate_id: &str) -> String {
    wake_message_id("gate-foreclosure", gate_id)
}

pub(crate) fn wake_message_id(domain: &str, id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{domain}:{id}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

pub(crate) async fn wake_already_sent_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    message_id: &str,
) -> DbResult<bool> {
    Ok(cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM messages WHERE id = ?1",
        params![message_id],
    )
    .await?
    .is_some())
}

pub(crate) async fn recipient_run_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    recipient: &str,
) -> DbResult<Option<String>> {
    cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
        params![recipient],
    )
    .await
}

pub(crate) async fn send_wake_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    recipient: &str,
    recipient_run: &str,
    content: &str,
    push_key: &str,
    message_id: &str,
) -> DbResult<()> {
    cairn_attention::direct::insert_system_direct_push_with_message_id_conn(
        conn,
        recipient,
        recipient_run,
        content,
        DeliveryUrgency::Steer,
        Some(push_key),
        message_id,
    )
    .await
    .map(|_| ())
}

pub(crate) fn nudge_woken(orch: &Orchestrator, recipient: &str, what: &str) {
    if let Err(error) =
        crate::messages::delivery::nudge_job_for_urgency(orch, recipient, DeliveryUrgency::Steer)
    {
        log::warn!("{what} wake for {recipient} is queued but the nudge failed: {error}");
    }
}

async fn deliver_query_error(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &HeldExecution,
    gate: &ExecutionGate,
    clause: &TriggerClause,
) -> Result<(), String> {
    let Some(issue_id) = execution.issue_id.as_deref() else {
        return Ok(());
    };
    let rendered = gate_vocabulary().render(clause);
    let seq = execution.seq;
    let delivered = db
        .write(|conn| {
            let gate_id = gate.id.clone();
            let issue_id = issue_id.to_owned();
            let rendered = rendered.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT query_error, query_error_since FROM execution_gates
                          WHERE id = ?1 AND last_outcome = 'errored'",
                        params![gate_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let error = row.text(0)?;
                let since = row.i64(1)?;
                drop(rows);
                let episode = format!("{gate_id}:{since}:{error}");
                let message_id = wake_message_id("gate-query-error", &episode);
                if wake_already_sent_conn(conn, &message_id).await? {
                    return Ok(None);
                }
                let Some(recipient) =
                    crate::orchestrator::wakes::coordinating_job_for_child(conn, &issue_id).await?
                else {
                    return Ok(None);
                };
                let Some(run) = recipient_run_conn(conn, &recipient).await? else {
                    return Ok(None);
                };
                let issue = crate::issues::relations::issue_uri_for_id(conn, &issue_id).await?;
                let target = seq.map_or_else(|| issue.clone(), |seq| format!("{issue}/executions/{seq}"));
                let content = format!(
                    "{target} is still held: {rendered} errored.\n\n{error}\n\nReview the query against the current schema or replace the execution's after gates."
                );
                send_wake_conn(conn, &recipient, &run, &content, &message_id, &message_id).await?;
                Ok(Some(recipient))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if let Some(recipient) = delivered {
        nudge_woken(orch, &recipient, "SQL execution gate error");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn deliver_foreclosure(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &HeldExecution,
    gate: &ExecutionGate,
    gates: &[ExecutionGate],
    rendered: &str,
    reason: &str,
    latched_now: bool,
) -> Result<(), String> {
    let execution = execution.clone();
    let gate_id = gate.id.clone();
    let remaining: Vec<serde_json::Value> = gates
        .iter()
        .filter(|other| other.id != gate.id)
        .filter_map(|other| serde_json::from_str(&other.predicate_json).ok())
        .collect();
    let rendered = rendered.to_string();
    let reason = reason.to_string();
    let tenet_clause = serde_json::from_str::<TriggerClause>(&gate.predicate_json)
        .ok()
        .filter(|clause| {
            clause.get("fact").and_then(serde_json::Value::as_str)
                == Some(crate::tenets::TENET_GATE_FACT)
        });
    let delivered = db
        .write(|conn| {
            let execution = execution.clone();
            let gate_id = gate_id.clone();
            let remaining = remaining.clone();
            let rendered = rendered.clone();
            let reason = reason.clone();
            let tenet_clause = tenet_clause.clone();
            Box::pin(async move {
                let push_key = format!("gate:{gate_id}");
                let message_id = foreclosure_message_id(&gate_id);
                if wake_already_sent_conn(conn, &message_id).await? {
                    return Ok(None);
                }
                let Some(issue_id) = execution.issue_id.as_deref() else {
                    return Ok(None);
                };
                let recipient = match tenet_clause.as_ref() {
                    Some(clause) => tenet_proposer_session_conn(conn, clause).await?,
                    None => None,
                };
                let recipient = match recipient {
                    Some(TenetRecipient::Session(job)) => Some(job),
                    Some(TenetRecipient::Dormant) => None,
                    None => {
                        crate::orchestrator::wakes::coordinating_job_for_child(conn, issue_id)
                            .await?
                    }
                };
                let Some(recipient) = recipient else {
                    if latched_now {
                        log::warn!(
                            "gate {gate_id} foreclosed, but issue {issue_id} has no filing thread to wake yet; the wake stays owed"
                        );
                    }
                    return Ok(None);
                };
                let Some(recipient_run) = recipient_run_conn(conn, &recipient).await? else {
                    if latched_now {
                        log::warn!(
                            "gate {gate_id} foreclosed, but its recipient has no run to address yet; the wake stays owed"
                        );
                    }
                    return Ok(None);
                };
                let content = foreclosure_message(
                    conn,
                    &execution,
                    issue_id,
                    &rendered,
                    &reason,
                    &remaining,
                    tenet_clause.as_ref(),
                )
                .await?;
                send_wake_conn(
                    conn,
                    &recipient,
                    &recipient_run,
                    &content,
                    &push_key,
                    &message_id,
                )
                .await?;
                Ok(Some(recipient))
            })
        })
        .await
        .map_err(|error| format!("failed to deliver gate foreclosure: {error}"))?;

    if let Some(recipient) = delivered {
        nudge_woken(orch, &recipient, "gate foreclosure");
    }
    Ok(())
}

enum TenetRecipient {
    Session(String),
    Dormant,
}

async fn tenet_proposer_session_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    clause: &TriggerClause,
) -> DbResult<Option<TenetRecipient>> {
    let Some(Ok((project, number))) = clause
        .get("tenet")
        .and_then(serde_json::Value::as_str)
        .map(super::vocabulary::parse_tenet_uri)
    else {
        return Ok(None);
    };
    let crate::tenets::TenetLookup::Found(tenet) =
        crate::tenets::lookup_conn(conn, &project, number).await?
    else {
        return Ok(None);
    };
    let active = crate::threads::thread_status_conn(conn, &tenet.proposing_thread_id)
        .await?
        .is_some_and(|status| status.is_active());
    if !active {
        return Ok(Some(TenetRecipient::Dormant));
    }
    crate::threads::ensure_thread_session_conn(conn, &tenet.proposing_thread_id, None)
        .await
        .map(|job| Some(TenetRecipient::Session(job)))
}

async fn foreclosure_message(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution: &HeldExecution,
    issue_id: &str,
    rendered: &str,
    reason: &str,
    remaining: &[serde_json::Value],
    tenet_clause: Option<&TriggerClause>,
) -> DbResult<String> {
    let issue_uri = crate::issues::relations::issue_uri_for_id(conn, issue_id).await?;
    let seq = execution
        .seq
        .map(|seq| seq.to_string())
        .unwrap_or_else(|| "?".to_string());
    let execution_uri = format!("{issue_uri}/executions/{seq}");
    if let Some(clause) = tenet_clause {
        let tenets_uri = match clause
            .get("tenet")
            .and_then(serde_json::Value::as_str)
            .map(super::vocabulary::parse_tenet_uri)
        {
            Some(Ok((project, _))) => cairn_uri::build_project_tenets_uri(&project),
            _ => "cairn://p/PROJECT/tenets".to_string(),
        };
        let mut regated = clause.clone();
        regated.insert(
            "tenet".into(),
            serde_json::Value::String(format!("{tenets_uri}/NEW")),
        );
        let mut gates = remaining.to_vec();
        gates.push(
            serde_json::to_value(&regated)
                .map_err(|error| DbError::internal(format!("unserializable gate: {error}")))?,
        );
        let gates = serde_json::to_string(&gates)
            .map_err(|error| DbError::internal(format!("unserializable gates: {error}")))?;
        return Ok(format!(
            "Held execution {seq} on {issue_uri} can no longer start on its own: its gate \
             `after {rendered}` is foreclosed \u{2014} {reason}.\n\n\
             It stays held (not released, not cancelled). The verdict is the operator's, so do \
             not release the work around it. Either:\n\
             - ask again: propose a new tenet with write({{changes:[{{target:\"{tenets_uri}\",mode:\"append\",payload:{{statement:\"...\"}}}}]}}), then hold this execution on it (NEW is the new tenet's number): write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{after:{gates}}}}}]}})\n\
             - or drop the work: close {issue_uri}."
        ));
    }
    let remaining = serde_json::to_string(remaining)
        .map_err(|error| DbError::internal(format!("unserializable gates: {error}")))?;
    Ok(format!(
        "Held execution {seq} on {issue_uri} can no longer start on its own: its gate \
         `after {rendered}` is foreclosed \u{2014} {reason}.\n\n\
         It stays held (not released, not cancelled) until you decide. Either:\n\
         - patch the gate off: write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{after:{remaining}}}}}]}})\n\
         - or release it early: write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{release:true}}}}]}})"
    ))
}

pub async fn next_gate_due_after(orch: &Orchestrator, now: i64) -> Option<i64> {
    let vocabulary = gate_vocabulary();
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        let predicates = db
            .read(|conn| {
                Box::pin(async move { list_waiting_gate_predicates_conn(conn, None).await })
            })
            .await
            .unwrap_or_else(|error| {
                log::error!("failed to read waiting gates for the sweep loop's bound: {error}");
                Vec::new()
            });
        for (_, predicate_json, checked_at) in predicates {
            let Ok(clause) = serde_json::from_str::<TriggerClause>(&predicate_json) else {
                continue;
            };
            let due = if is_query_clause(&clause) {
                Some(query_due_at(checked_at, now).max(now.saturating_add(1)))
            } else {
                vocabulary.next_due_at(&clause).filter(|due| *due > now)
            };
            if let Some(due) = due {
                soonest = Some(soonest.map_or(due, |current| current.min(due)));
            }
        }
    }
    [
        soonest,
        super::ask_conditions::next_condition_due_after(orch, now).await,
        crate::threads::headlines::next_expiry_after(now),
        crate::notifications::next_recovery_due_after(orch, now).await,
        crate::notifications::parent_wakes::next_due_after(orch, now).await,
    ]
    .into_iter()
    .flatten()
    .min()
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::effects::types::WorkflowEffect;
    use cairn_core_base::db::DbState;

    use crate::execution::filing::start_execution_from_collection;
    use crate::execution::recipe::LaunchIntent;
    use crate::orchestrator::OrchestratorBuilder;

    use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
    use cairn_core_base::storage::{RowExt, SearchIndex};

    use serde_json::Value;

    pub struct Env {
        pub _temp: tempfile::TempDir,
        pub orch: Orchestrator,
        pub db: Arc<LocalDb>,
        pub effects: mpsc::UnboundedReceiver<WorkflowEffect>,
    }

    pub async fn env(name: &str) -> Env {
        let temp = tempfile::tempdir().unwrap();
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        env_over(temp, db).await
    }

    pub fn restarted(env: Env) -> Env {
        let Env { _temp, db, .. } = env;
        let (orch, effects) = orchestrator_over(_temp.path(), "search-restarted", db.clone());
        Env {
            _temp,
            orch,
            db,
            effects,
        }
    }

    pub async fn file(env: &Env, number: i32, after: Value) -> Result<String, String> {
        let clauses = super::super::authoring::parse_after(Some(&after), "after")?;
        let filing = crate::execution::filing::resolve_filing(
            &env.orch,
            "prj",
            number,
            Some(RECIPE),
            Default::default(),
            None,
        )
        .await?;
        start_execution_from_collection(
            &env.orch,
            "prj",
            number,
            filing,
            None,
            None,
            None,
            LaunchIntent::NewAttempt,
            clauses,
        )
        .await
    }

    pub async fn resolve_issue(env: &Env, number: i32, status: &str) {
        env.db
            .execute(
                format!("UPDATE issues SET status = ?1, {status}_at = 5 WHERE number = ?2"),
                (status.to_string(), number),
            )
            .await
            .unwrap();
    }

    pub async fn execution(env: &Env, number: i32) -> (String, String, Option<i64>, i64) {
        env.db
            .read(move |conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT e.id, e.status, e.released_at,
                                    (SELECT COUNT(*) FROM jobs j WHERE j.execution_id = e.id)
                               FROM executions e JOIN issues i ON i.id = e.issue_id
                              WHERE i.number = ?1 ORDER BY e.seq DESC LIMIT 1",
                            params![number],
                        )
                        .await?;
                    let row = rows.next().await?.unwrap();
                    Ok((row.text(0)?, row.text(1)?, row.opt_i64(2)?, row.i64(3)?))
                })
            })
            .await
            .unwrap()
    }

    pub async fn count(env: &Env, sql: &str) -> i64 {
        env.db.query_opt_i64(sql, ()).await.unwrap().unwrap()
    }

    pub fn advanced(env: &mut Env) -> Vec<String> {
        let mut advanced = Vec::new();
        while let Ok(effect) = env.effects.try_recv() {
            if let WorkflowEffect::AdvanceDag { execution_id, .. } = effect {
                advanced.push(execution_id);
            }
        }
        advanced
    }

    pub const NOW: i64 = 1_900_000_000;

    pub fn now() -> i64 {
        NOW
    }

    pub const RECIPE: &str = "chore";

    pub async fn env_over(temp: tempfile::TempDir, db: Arc<LocalDb>) -> Env {
        let config_dir = temp.path().join("config");
        let project_dir = temp.path().join("project");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        std::fs::create_dir_all(project_dir.join(".cairn/agents")).unwrap();
        for (path, body) in [
            (
                "recipes/chore.yaml",
                include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"),
            ),
            (
                "recipes/build.yaml",
                include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"),
            ),
            (
                "agents/build.md",
                include_str!("../../../../cairn-domain/tests/fixtures/legacy-agents/build.md"),
            ),
            (
                "agents/planner.md",
                include_str!("../../../../cairn-domain/tests/fixtures/legacy-agents/planner.md"),
            ),
            (
                "agents/pr-review.md",
                include_str!("../../../../cairn-domain/tests/fixtures/legacy-agents/pr-review.md"),
            ),
        ] {
            std::fs::write(config_dir.join(path), body).unwrap();
        }

        let mut seed = format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'Project', 'prj', '{}', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('ip', 'p', 9, 'Parent', 'active', 'active', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('ep', 'recipe', 'ip', 'p', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
               VALUES('coord', 'ep', 'p', 'ip', 'Coordinator', 'running', 'sess', 'coordinator', 1, 1);
             INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
               VALUES('run-coord', 'p', 'coord', 'ip', 'live', 1, 1);",
            project_dir.display()
        );
        for number in 1..=5 {
            seed.push_str(&format!(
                "INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, parent_job_id, created_at, updated_at)
                   VALUES('i{number}', 'p', {number}, 'Issue {number}', 'active', 'active', 'none', 'ip', 'coord', 1, 1);"
            ));
        }
        db.execute_script(&seed).await.unwrap();
        let (orch, effects) = orchestrator_over(temp.path(), "search", db.clone());
        db.execute(
            "UPDATE jobs SET started_at = ?1 WHERE id = 'coord'",
            (orch.boot_at,),
        )
        .await
        .unwrap();
        Env {
            _temp: temp,
            orch,
            db,
            effects,
        }
    }

    pub fn orchestrator_over(
        root: &std::path::Path,
        search_dir: &str,
        db: Arc<LocalDb>,
    ) -> (Orchestrator, mpsc::UnboundedReceiver<WorkflowEffect>) {
        let config_dir = root.join("config");
        let search = Arc::new(SearchIndex::open_or_create(root.join(search_dir)).unwrap());
        let mut clock = cairn_core_base::services::testing::MockClock::new();
        clock.expect_now().returning(|| NOW);
        clock.expect_now_u64().returning(|| NOW as u64);
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_clock(clock)
                .with_process(RecordingProcessSpawner::new().clone())
                .build(),
        );
        let (tx, effects) = mpsc::unbounded_channel();
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(db.clone(), search)),
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .effect_tx(Some(tx))
        .build();
        (orch, effects)
    }
}
