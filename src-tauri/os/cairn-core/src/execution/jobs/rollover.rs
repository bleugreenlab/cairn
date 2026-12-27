use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use cairn_db::storage::message_replacements::{installed_revision, JournalPosition};
use cairn_db::storage::session_rollovers::{
    self as store, NewRollover, RolloverCost, RolloverEdge, RolloverTrigger,
};
use cairn_models::continuation::{
    prompt_cache_horizon_secs, window_pressure_reached, ResumeBackend, COLD_RESEED_MIN_PREFIX_BYTES,
};
use cairn_models::interface::session::ProcessHandle;
use cairn_models::session::one_shot::{await_one_shot_with, OneShotAllow, OneShotTurn};
use cairn_models::types::usage::{BillingUnit, Charge};

use super::replacement::{recorded_open_config, recorded_settings, RecordedLaunch};
use super::*;

// WHY: 70% of the window at the default 80% cutover; a share of the cutover cannot cross it
// when the operator changes the setting.
const SNAPSHOT_SHARE_OF_CUTOVER: f64 = 0.875;

// WHY: a snapshot taken 55 minutes after the parent's last request still read 99.9% of its
// input from Claude's one-hour cache, so ten minutes leaves room to spare.
const EXPIRY_LEAD_SECS: i64 = 10 * 60;

const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_CONCURRENT_SNAPSHOTS: usize = 2;
const MAX_REFUSED_CALLS: u32 = 3;
const NEAR_LIMIT_PERCENT: f64 = 90.0;
const OWNER_POLL: Duration = Duration::from_secs(2);

const SNAPSHOT_RUN_PREFIX: &str = "rollover:";

const TOOL_REFUSAL: &str = "This is a background copy of the session, made only to write its handoff. It can't use tools, and nothing in this call was applied. Reply with the handoff as plain text.";

const HANDOFF_REQUEST: &str = "This session is about to continue in a fresh one. Write the handoff for the agent who takes over, which will be you without this conversation's memory.

It will already have the issue, plan, todos and branch, an index of these turns, and every later turn. It can open any earlier turn and any file. Don't repeat what those hold: no recap of what was done, no file contents, diffs or command output.

Write what it couldn't get from them, or would have to work out again:
- what you now believe about the problem and how sure you are, separating what you tested from what you infer
- approaches you ruled out, and the reason, where the transcript doesn't state it plainly
- constraints and connections you noticed but never wrote down
- what you were about to do next, and why that comes first

When a detail matters, point to it by file and line, commit or turn address. Leave out anything you don't have. A few sentences is fine. Don't call any tools; reply with the handoff only.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotUse {
    Seeds,
    Measures { window: i64, idle: i64 },
}

// WHY: Codex snapshots match their parent's request in the contract suite, but how much of one a
// ChatGPT account reads from cache is unmeasured. Most Codex rollovers are cache expiries, so
// most of its readings are taken there.
fn snapshot_use(backend: &str) -> Option<SnapshotUse> {
    match backend {
        crate::backends::CLAUDE_FAMILY_BACKEND => Some(SnapshotUse::Seeds),
        CODEX_BACKEND => Some(SnapshotUse::Measures { window: 3, idle: 7 }),
        _ => None,
    }
}

const CODEX_BACKEND: &str = "codex";

// WHY: a failed snapshot may have read the whole conversation first, so failures are bounded too.
const ATTEMPTS_PER_READING: i64 = 3;

fn reading_still_needed(db: &Arc<LocalDb>, plan: &SnapshotPlan) -> Result<bool, String> {
    let Some(SnapshotUse::Measures { window, idle }) = snapshot_use(&plan.rollover.backend) else {
        return Ok(true);
    };
    let trigger = plan.rollover.trigger;
    let wanted = match trigger {
        RolloverTrigger::Window => window,
        RolloverTrigger::Idle => idle,
    };
    let (db, backend) = (db.clone(), plan.rollover.backend.clone());
    run_db(async move {
        wants_reading(&db, &backend, trigger, wanted)
            .await
            .map_err(|error| error.to_string())
    })
}

async fn wants_reading(
    db: &LocalDb,
    backend: &str,
    trigger: RolloverTrigger,
    wanted: i64,
) -> DbResult<bool> {
    let taken = store::measured(db, backend, trigger).await?;
    Ok(taken.readings < wanted && taken.attempts < wanted * ATTEMPTS_PER_READING)
}

static RUNNING: AtomicUsize = AtomicUsize::new(0);

struct Slot;

impl Slot {
    fn take() -> Option<Self> {
        RUNNING
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |running| {
                (running < MAX_CONCURRENT_SNAPSHOTS).then_some(running + 1)
            })
            .ok()
            .map(|_| Slot)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        RUNNING.fetch_sub(1, Ordering::SeqCst);
    }
}

fn snapshot_run_id(rollover_id: &str) -> String {
    format!("{SNAPSHOT_RUN_PREFIX}{rollover_id}")
}

#[doc(hidden)]
pub fn refuse_tool_call(
    request: &crate::callback::types::McpCallbackRequest,
) -> Option<&'static str> {
    request
        .run_id
        .as_deref()
        .is_some_and(|run| run.starts_with(SNAPSHOT_RUN_PREFIX))
        .then_some(TOOL_REFUSAL)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct SnapshotPlan {
    #[doc(hidden)]
    pub rollover: NewRollover,
    source_backend_id: String,
    pin: Option<String>,
    recorded_run: String,
    account: String,
}

#[doc(hidden)]
pub fn after_turn(orch: &Orchestrator, job_id: &str, turn_id: &str) {
    let db = orch.db.local.clone();
    let planned = plan_snapshot(orch, &db, job_id, turn_id, RolloverTrigger::Window);
    let plan = match planned {
        Ok(Some(plan)) => plan,
        Ok(None) => return,
        Err(error) => {
            log::warn!("No rollover snapshot for job {job_id}: {error}");
            return;
        }
    };
    let cutover = orch.get_settings().thread_compact_threshold;
    let occupancy = super::lifecycle::session_occupancy(orch, &plan.rollover.source_session_id);
    if window_pressure_reached(occupancy, cutover * SNAPSHOT_SHARE_OF_CUTOVER) {
        start(orch, &db, plan);
    }
}

pub(crate) fn nears_cache_expiry(
    backend: &str,
    last_provider_request_at: Option<i64>,
    now: i64,
) -> bool {
    let horizon = prompt_cache_horizon_secs(ResumeBackend::from_key(backend));
    horizon
        .zip(last_provider_request_at)
        .is_some_and(|(horizon, last)| {
            (horizon - EXPIRY_LEAD_SECS..horizon).contains(&now.saturating_sub(last))
        })
}

pub(crate) fn before_expiry(orch: &Orchestrator, job_id: &str) {
    if let Err(error) = snapshot_before_expiry(orch, job_id) {
        log::warn!("No pre-expiry snapshot for job {job_id}: {error}");
    }
}

fn snapshot_before_expiry(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let db = orch.db.local.clone();
    let turn_id = {
        let (db, job_id) = (db.clone(), job_id.to_string());
        run_db(async move {
            db.query_opt_text(
                "SELECT current_turn_id FROM jobs
                 WHERE id = ?1 AND current_turn_id IS NOT NULL
                   AND status NOT IN ('complete', 'failed', 'cancelled')",
                (job_id,),
            )
            .await
            .map_err(|error| error.to_string())
        })?
    };
    let Some(turn_id) = turn_id else {
        return Ok(());
    };
    let Some(plan) = plan_snapshot(orch, &db, job_id, &turn_id, RolloverTrigger::Idle)? else {
        return Ok(());
    };
    let attempted = {
        let (db, rollover) = (db.clone(), plan.rollover.clone());
        run_db(async move {
            store::attempted_through(
                &db,
                &rollover.job_id,
                &rollover.source_session_id,
                rollover.through.position,
            )
            .await
            .map_err(|error| error.to_string())
        })?
    };
    if attempted {
        return Ok(());
    }
    let history = super::lifecycle::verbatim_prefix_bytes(orch.resources(), &db, job_id)?;
    if history.is_some_and(|bytes| bytes >= COLD_RESEED_MIN_PREFIX_BYTES) {
        start(orch, &db, plan);
    }
    Ok(())
}

#[doc(hidden)]
pub fn plan_snapshot(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    turn_id: &str,
    trigger: RolloverTrigger,
) -> Result<Option<SnapshotPlan>, String> {
    if super::lifecycle::thread_compaction_capability(db, job_id).is_enabled() {
        return Ok(None);
    }
    let now = orch.services.clock.now();
    let (db, job_id, turn_id) = (db.clone(), job_id.to_string(), turn_id.to_string());
    let plan = run_db(async move {
        let revision = installed_revision(&db, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        db.read(|conn| {
            let (job_id, turn_id) = (job_id.clone(), turn_id.clone());
            Box::pin(
                async move { plan_conn(conn, &job_id, &turn_id, trigger, revision, now).await },
            )
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    Ok(plan.and_then(|mut plan| {
        plan.pin = plan
            .pin
            .or_else(|| delivered_codex_turn(orch, &plan.recorded_run, &plan.source_backend_id));
        plan.pin.is_some().then_some(plan)
    }))
}

// WHY: the receipt names the last turn delivered, which the next turn may already have
// replaced. Codex refuses to fork at a turn still running, so that race fails the snapshot.
fn delivered_codex_turn(orch: &Orchestrator, run_id: &str, thread: &str) -> Option<String> {
    use cairn_models::interface::rewind::DeliveryReceipt;
    match crate::backends::stdin::delivery_receipt(&orch.process_state, run_id)? {
        DeliveryReceipt::Codex {
            thread_id, turn_id, ..
        } => (thread_id == thread).then_some(turn_id),
    }
}

async fn plan_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
    trigger: RolloverTrigger,
    history_revision: i64,
    now: i64,
) -> DbResult<Option<SnapshotPlan>> {
    let mut rows = conn
        .query(
            "SELECT s.id, s.backend, s.backend_id, s.account_id, j.model, t.run_id, r.run_seq,
                    s.last_model_request_at
             FROM turns t
             JOIN jobs j ON j.id = t.job_id AND j.current_session_id = t.session_id
             JOIN sessions s ON s.id = t.session_id
             JOIN runs r ON r.id = t.run_id
             WHERE t.id = ?1 AND t.job_id = ?2 AND t.state = 'complete'
               AND j.parent_job_id IS NULL AND j.status <> 'cancelled' AND s.status = 'open'",
            params![turn_id, job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (session_id, backend) = (row.text(0)?, row.text(1)?);
    let (backend_id, account) = (row.opt_text(2)?, row.opt_text(3)?);
    let (model, run_id, run_seq) = (row.opt_text(4)?, row.text(5)?, row.i64(6)?);
    let idle_secs = row.opt_i64(7)?.map(|last| now.saturating_sub(last));
    drop(rows);
    let Some(usage) = snapshot_use(&backend) else {
        return Ok(None);
    };
    let (Some(source_backend_id), Some(account)) = (backend_id, account) else {
        return Ok(None);
    };

    // WHY: a late tool result can be recorded under this turn after the next one began, and a range
    // ending there would cover the start of a turn the fork never saw.
    let mut rows = conn
        .query(
            "SELECT id, sequence FROM events WHERE run_id = ?1 AND turn_id = ?2
               AND sequence < COALESCE(
                   (SELECT MIN(e.sequence) FROM turns later
                    JOIN events e ON e.turn_id = later.id AND e.run_id = ?1
                    WHERE later.session_id = ?3
                      AND later.sequence > (SELECT sequence FROM turns WHERE id = ?2)),
                   ?4)
             ORDER BY sequence DESC LIMIT 1",
            params![run_id.as_str(), turn_id, session_id.as_str(), i64::MAX],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let through = RolloverEdge {
        event_id: row.text(0)?,
        position: JournalPosition {
            run_seq,
            sequence: row.i64(1)?,
        },
    };
    drop(rows);

    let pin = if backend == crate::backends::CLAUDE_FAMILY_BACKEND {
        let Some(anchor) = claude_anchor(conn, &run_id, turn_id).await? else {
            return Ok(None);
        };
        Some(anchor)
    } else {
        None
    };

    let Some(from) = covered_from(conn, job_id, &session_id).await? else {
        return Ok(None);
    };
    Ok(Some(SnapshotPlan {
        rollover: NewRollover {
            id: uuid::Uuid::new_v4().to_string(),
            job_id: job_id.to_string(),
            source_session_id: session_id,
            trigger,
            from,
            through,
            through_turn_id: turn_id.to_string(),
            history_revision,
            backend,
            model,
            account_id: Some(account.clone()),
            idle_secs,
            measure_only: usage != SnapshotUse::Seeds,
            created_at: now,
        },
        source_backend_id,
        pin,
        recorded_run: run_id,
        account,
    }))
}

async fn claude_anchor(
    conn: &cairn_core_base::storage::TrackedConnection,
    run_id: &str,
    turn_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT data FROM events
             WHERE run_id = ?1 AND turn_id = ?2 AND event_type = 'assistant'
               AND parent_tool_use_id IS NULL
             ORDER BY sequence DESC LIMIT 1",
            params![run_id, turn_id],
        )
        .await?;
    let data = match rows.next().await? {
        Some(row) => row.text(0)?,
        None => return Ok(None),
    };
    drop(rows);
    Ok(serde_json::from_str::<TranscriptEvent>(&data)
        .ok()
        .and_then(|event| event.claude_assistant_anchor().map(str::to_string)))
}

// WHY: turns carried over verbatim after an earlier handoff belong to no block yet, so the next
// range starts right after that handoff rather than at the session's first event.
async fn covered_from(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    session_id: &str,
) -> DbResult<Option<RolloverEdge>> {
    let mut rows = conn
        .query(
            "SELECT through_run_seq, through_sequence FROM session_rollovers
             WHERE job_id = ?1 AND successor_session_id = ?2 AND status = 'applied'",
            params![job_id, session_id],
        )
        .await?;
    let after = match rows.next().await? {
        Some(row) => Some((row.i64(0)?, row.i64(1)?)),
        None => None,
    };
    drop(rows);
    let (first_run, after_sequence) = match after {
        Some(after) => after,
        None => {
            let mut rows = conn
                .query(
                    "SELECT MIN(run_seq) FROM runs WHERE session_id = ?1",
                    params![session_id],
                )
                .await?;
            let first = match rows.next().await? {
                Some(row) => row.opt_i64(0)?,
                None => None,
            };
            let Some(first) = first else {
                return Ok(None);
            };
            (first, -1)
        }
    };
    let mut rows = conn
        .query(
            "SELECT id, run_seq FROM runs WHERE job_id = ?1 AND run_seq >= ?2 ORDER BY run_seq",
            params![job_id, first_run],
        )
        .await?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next().await? {
        runs.push((row.text(0)?, row.i64(1)?));
    }
    drop(rows);
    for (run_id, run_seq) in runs {
        let after = if run_seq == first_run {
            after_sequence
        } else {
            -1
        };
        let mut rows = conn
            .query(
                "SELECT id, sequence FROM events WHERE run_id = ?1 AND sequence > ?2
                 ORDER BY sequence LIMIT 1",
                params![run_id.as_str(), after],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            return Ok(Some(RolloverEdge {
                event_id: row.text(0)?,
                position: JournalPosition {
                    run_seq,
                    sequence: row.i64(1)?,
                },
            }));
        }
    }
    Ok(None)
}

const INDEXED_TURNS: usize = 60;
const INDEX_LINE_CHARS: usize = 100;

fn handoff_request(db: &Arc<LocalDb>, plan: &SnapshotPlan) -> String {
    let (db, rollover) = (db.clone(), plan.rollover.clone());
    let index = run_db(async move {
        db.read(|conn| {
            let rollover = rollover.clone();
            Box::pin(async move { turn_index(conn, &rollover).await })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .unwrap_or_else(|error| {
        log::warn!("Writing a handoff without its turn index: {error}");
        String::new()
    });
    if index.is_empty() {
        HANDOFF_REQUEST.to_string()
    } else {
        format!("{HANDOFF_REQUEST}\n\nThe turns this handoff covers, by address:\n{index}")
    }
}

async fn turn_index(
    conn: &cairn_core_base::storage::TrackedConnection,
    rollover: &NewRollover,
) -> DbResult<String> {
    let numbers =
        cairn_db::storage::address_lookup::job_turn_number_map(conn, &rollover.job_id).await?;
    let mut rows = conn
        .query(
            "SELECT id, run_seq, session_id FROM runs
             WHERE job_id = ?1 AND run_seq <= ?2 ORDER BY run_seq",
            params![rollover.job_id.as_str(), rollover.through.position.run_seq],
        )
        .await?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next().await? {
        runs.push((row.text(0)?, row.i64(1)?, row.opt_text(2)?));
    }
    drop(rows);
    let (from, through) = (rollover.from.position, rollover.through.position);
    let unseen = store::unseen_runs(
        &rollover.source_session_id,
        from,
        through,
        runs.iter()
            .map(|(_, run_seq, session)| (*run_seq, session.as_deref())),
    );
    runs.retain(|(_, run_seq, _)| *run_seq >= from.run_seq && !unseen.contains(run_seq));
    let mut listed = std::collections::HashSet::new();
    let mut lines = Vec::new();
    for (run, run_seq, _) in runs {
        let first = if run_seq == from.run_seq {
            from.sequence
        } else {
            i64::MIN
        };
        let last = if run_seq == through.run_seq {
            through.sequence
        } else {
            i64::MAX
        };
        let mut rows = conn
            .query(
                "SELECT turn_id, data FROM events
                 WHERE run_id = ?1 AND event_type = 'user' AND turn_id IS NOT NULL
                   AND sequence BETWEEN ?2 AND ?3
                 ORDER BY sequence",
                params![run.as_str(), first, last],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            let turn = row.text(0)?;
            let Some(number) = numbers.get(&turn) else {
                continue;
            };
            if !listed.insert(turn) {
                continue;
            }
            let opening = serde_json::from_str::<serde_json::Value>(&row.text(1)?)
                .ok()
                .and_then(|event| event["content"].as_str().map(str::to_string))
                .unwrap_or_default();
            let opening = opening.split_whitespace().collect::<Vec<_>>().join(" ");
            let opening: String = opening.chars().take(INDEX_LINE_CHARS).collect();
            lines.push(format!("- `cairn:~/chat/turn/{number}`: {opening}"));
        }
    }
    Ok(lines
        .split_off(lines.len().saturating_sub(INDEXED_TURNS))
        .join("\n"))
}

fn account_near_limit(orch: &Orchestrator, plan: &SnapshotPlan) -> bool {
    let key = (plan.rollover.backend.clone(), Some(plan.account.clone()));
    let now = orch.services.clock.now();
    orch.provider_usage_snapshots
        .read()
        .ok()
        .and_then(|snapshots| snapshots.get(&key).cloned())
        .is_some_and(|snapshot| {
            snapshot.windows.iter().any(|window| {
                window.is_live_at(snapshot.captured_at, now)
                    && window.matches_model(plan.rollover.model.as_deref())
                    && window.used_percent >= NEAR_LIMIT_PERCENT
            })
        })
}

fn start(orch: &Orchestrator, db: &Arc<LocalDb>, plan: SnapshotPlan) {
    match reading_still_needed(db, &plan) {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            log::warn!("Could not count rollover readings: {error}");
            return;
        }
    }
    if account_near_limit(orch, &plan) {
        log::info!(
            "No rollover snapshot for job {}: its account is near a usage limit",
            plan.rollover.job_id
        );
        return;
    }
    let Some(slot) = Slot::take() else {
        return;
    };
    let begun = {
        let (db, rollover) = (db.clone(), plan.rollover.clone());
        run_db(async move {
            store::begin(&db, &rollover)
                .await
                .map_err(|error| error.to_string())
        })
    };
    match begun {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            log::warn!(
                "Could not record a rollover snapshot for job {}: {error}",
                plan.rollover.job_id
            );
            return;
        }
    }
    let (worker, worker_db) = (orch.clone(), db.clone());
    let id = plan.rollover.id.clone();
    let spawned = std::thread::Builder::new()
        .name("session-rollover".to_string())
        .spawn(move || {
            let _slot = slot;
            let started = Instant::now();
            let outcome = take_snapshot(&worker, &worker_db, &plan);
            settle(
                &worker,
                &worker_db,
                &plan.rollover.id,
                outcome,
                started.elapsed(),
            );
        });
    if let Err(error) = spawned {
        settle(
            orch,
            db,
            &id,
            Err(format!("the snapshot thread did not start: {error}")),
            Duration::ZERO,
        );
    }
}

fn settle(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    id: &str,
    outcome: Result<OneShotTurn, String>,
    elapsed: Duration,
) {
    let refused_calls = outcome.as_ref().map_or(0, |turn| turn.refused_calls);
    let outcome = outcome.and_then(|turn| turn.reply.map_err(|error| error.to_string()));
    let metered = outcome
        .as_ref()
        .ok()
        .and_then(|reply| reply.usage.as_ref())
        .map(cairn_models::usage::metered)
        .unwrap_or_default();
    let tokens = |quantity: Option<u64>| quantity.and_then(|count| i64::try_from(count).ok());
    let cost = RolloverCost {
        latency_ms: i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX),
        input_tokens: tokens(metered.prompt_tokens()),
        cached_tokens: tokens(metered.quantity(Charge::CacheRead, BillingUnit::Tokens)),
        output_tokens: tokens(metered.quantity(Charge::Output, BillingUnit::Tokens)),
        cost_usd: outcome.as_ref().ok().and_then(|reply| reply.cost_usd),
        refused_calls: i64::from(refused_calls),
    };
    let handoff = outcome.and_then(|reply| {
        let text = reply.text.trim().to_string();
        if text.is_empty() {
            Err("the snapshot wrote no handoff".to_string())
        } else {
            Ok(text)
        }
    });
    if let Err(error) = &handoff {
        log::warn!("Rollover snapshot {id} failed: {error}");
    }
    let now = orch.services.clock.now();
    let (db, id) = (db.clone(), id.to_string());
    let settled = run_db(async move {
        let outcome = handoff.as_deref().map_err(String::as_str);
        store::settle(&db, &id, outcome, cost, now)
            .await
            .map_err(|error| error.to_string())
    });
    if let Err(error) = settled {
        log::warn!("Could not settle a rollover snapshot: {error}");
    }
}

pub(crate) fn cutover_ready(db: &Arc<LocalDb>, job_id: &str, session_id: &str) -> bool {
    let (db, job, session) = (db.clone(), job_id.to_string(), session_id.to_string());
    run_db(async move {
        store::window_handoff_ready(&db, &job, &session)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap_or_else(|error| {
        log::warn!("Could not read the handoff of job {job_id}; continuing as it is: {error}");
        false
    })
}

fn take_snapshot(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    plan: &SnapshotPlan,
) -> Result<OneShotTurn, String> {
    let run_id = snapshot_run_id(&plan.rollover.id);
    let pin = plan
        .pin
        .as_deref()
        .ok_or("the covered turn has no provider id")?;
    let request = handoff_request(db, plan);
    let owner = SnapshotOwner {
        db,
        rollover_id: &plan.rollover.id,
    };
    if plan.rollover.backend == CODEX_BACKEND {
        let settings = recorded_settings(
            orch,
            db,
            &plan.rollover.job_id,
            &plan.recorded_run,
            crate::credentials::RoutedProvider::Codex,
            &plan.account,
        )?;
        return crate::backends::codex::backend_impl::snapshot_pooled_thread(
            orch,
            crate::backends::codex::backend_impl::ThreadSnapshot {
                settings: &settings,
                account: &plan.account,
                source_thread: &plan.source_backend_id,
                through_turn: pin,
                run_id: &run_id,
                prompt: &request,
                timeout: SNAPSHOT_TIMEOUT,
                refused_calls: MAX_REFUSED_CALLS,
                owner,
            },
        );
    }
    let (open, segments) = recorded_open_config(
        orch,
        db,
        RecordedLaunch {
            job_id: &plan.rollover.job_id,
            recorded_run: &plan.recorded_run,
            account: &plan.account,
            run_id: &run_id,
            session_start: crate::backends::SessionStart::Snapshot {
                session_id: uuid::Uuid::new_v4().to_string(),
                source_backend_id: plan.source_backend_id.clone(),
                through: Some(pin.to_string()),
            },
            one_shot_prompt: Some(request),
        },
    )?;
    let residence = PathBuf::from(&open.working_dir);
    let turn = crate::backends::claude::open_claude(orch, &open, segments, Instant::now())
        .map_err(|failure| failure.to_string())
        .map(|opened| {
            let _watch = owner.watch(kill_process(opened.launched.process.clone()));
            await_one_shot_with(
                opened.launched,
                SNAPSHOT_TIMEOUT,
                OneShotAllow::RefusedCalls(MAX_REFUSED_CALLS),
            )
        });
    orch.run_bearers
        .revoke_run(&run_id, "the session snapshot finished");
    crate::orchestrator::session::cleanup_prompt_file(&residence, &run_id);
    turn
}

fn kill_process(process: ProcessHandle) -> impl Fn() + Send + 'static {
    move || {
        if let Ok(mut guard) = process.lock() {
            if let Some(child) = guard.as_mut() {
                let _ = child.kill();
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SnapshotOwner<'a> {
    db: &'a Arc<LocalDb>,
    rollover_id: &'a str,
}

impl SnapshotOwner<'_> {
    pub(crate) fn watch(self, stop: impl Fn() + Send + 'static) -> OwnerWatch {
        let done = Arc::new(AtomicBool::new(false));
        let (finished, db, id) = (done.clone(), self.db.clone(), self.rollover_id.to_string());
        std::thread::spawn(move || loop {
            std::thread::sleep(OWNER_POLL);
            if finished.load(Ordering::SeqCst) {
                return;
            }
            if !still_wanted(&db, &id) {
                stop();
            }
        });
        OwnerWatch(done)
    }
}

pub(crate) struct OwnerWatch(Arc<AtomicBool>);

impl Drop for OwnerWatch {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

// WHY: a failed read is no evidence the job ended, so the snapshot runs on to its own timeout.
fn still_wanted(db: &Arc<LocalDb>, rollover_id: &str) -> bool {
    let (db, id) = (db.clone(), rollover_id.to_string());
    run_db(async move {
        db.query_opt_i64(
            "SELECT 1 FROM session_rollovers x
             JOIN jobs j ON j.id = x.job_id
             JOIN sessions s ON s.id = x.source_session_id
             WHERE x.id = ?1 AND x.status = 'pending'
               AND j.status <> 'cancelled' AND s.status = 'open'",
            (id,),
        )
        .await
        .map_err(|error| error.to_string())
    })
    .map_or(true, |found| found.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    async fn fixture(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(cairn_db::storage::TEST_PROJECT_SQL)
            .await
            .unwrap();
        db.execute_script(
            r#"INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('j', 'project', 'running', 1, 1);
               INSERT INTO sessions (id, job_id, backend, backend_id, account_id, status, sequence, created_at, updated_at)
               VALUES ('s0', 'j', 'claude', 'b0', 'acc', 'closed', 1, 1, 1),
                      ('s1', 'j', 'claude', 'b1', 'acc', 'open', 2, 2, 2);
               UPDATE jobs SET current_session_id = 's1' WHERE id = 'j';
               INSERT INTO runs (id, job_id, session_id, project_id, status, run_seq, created_at, updated_at)
               VALUES ('r1', 'j', 's0', 'project', 'exited', 1, 1, 1),
                      ('r2', 'j', 's1', 'project', 'live', 2, 2, 2);
               INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t0', 's0', 'j', 'r1', 1, 'complete', 'initial', 1, 1),
                      ('t1', 's1', 'j', 'r2', 1, 'complete', 'follow_up', 2, 2),
                      ('t2', 's1', 'j', 'r2', 2, 'running', 'follow_up', 3, 3);
               INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('a0', 'r1', 's0', 't0', 0, 1, 'user', '{}', 1),
                      ('a7', 'r1', 's0', 't0', 7, 1, 'assistant', '{}', 1),
                      ('b0', 'r2', 's1', NULL, 0, 2, 'user:seed', '{}', 2),
                      ('b1', 'r2', 's1', 't1', 1, 2, 'assistant',
                       '{"eventType":"assistant","content":"done","isError":false,"raw":{"uuid":"anchor-1"}}', 2),
                      ('b2', 'r2', 's1', 't1', 2, 2, 'result', '{}', 2),
                      ('b3', 'r2', 's1', 't2', 3, 3, 'assistant',
                       '{"eventType":"assistant","content":"next","isError":false,"raw":{"uuid":"anchor-2"}}', 3);"#,
        )
        .await
        .unwrap();
        db
    }

    async fn plan(db: &LocalDb, turn: &str) -> Option<SnapshotPlan> {
        let turn = turn.to_string();
        db.read(|conn| {
            let turn = turn.clone();
            Box::pin(
                async move { plan_conn(conn, "j", &turn, RolloverTrigger::Window, 0, 9).await },
            )
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_snapshot_covers_its_session_through_the_completed_turn_and_no_further() {
        let db = fixture("rollover-plan").await;
        let plan = plan(&db, "t1").await.unwrap();
        assert_eq!(plan.rollover.from.event_id, "b0");
        assert_eq!(plan.rollover.through.event_id, "b2");
        assert_eq!(
            plan.rollover.through.position,
            JournalPosition {
                run_seq: 2,
                sequence: 2
            }
        );
        assert_eq!(plan.pin.as_deref(), Some("anchor-1"));
        assert!(!plan.rollover.measure_only);
        assert_eq!(plan.source_backend_id, "b1");
    }

    #[tokio::test]
    async fn a_late_row_of_the_covered_turn_does_not_stretch_its_range_over_the_next() {
        let db = fixture("rollover-plan-late").await;
        db.execute(
            "INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('b4', 'r2', 's1', 't1', 4, 3, 'tool_result', '{}', 3)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            plan(&db, "t1").await.unwrap().rollover.through.event_id,
            "b2"
        );
    }

    async fn index_of(db: &LocalDb, rollover: &NewRollover) -> String {
        db.read(|conn| {
            let rollover = rollover.clone();
            Box::pin(async move { turn_index(conn, &rollover).await })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn the_handoff_request_stops_at_the_end_of_its_range() {
        let db = fixture("rollover-plan-index-end").await;
        db.execute_script(
            r#"UPDATE events SET event_type = 'user', turn_id = 't1', data = '{"content":"covered prompt"}'
               WHERE id = 'b0';
               UPDATE events SET event_type = 'user', data = '{"content":"next prompt"}'
               WHERE id = 'b3';"#,
        )
        .await
        .unwrap();
        let rollover = plan(&db, "t1").await.unwrap().rollover;
        let index = index_of(&db, &rollover).await;
        assert!(index.contains("covered prompt"), "{index}");
        assert!(!index.contains("next prompt"), "{index}");
    }

    #[tokio::test]
    async fn the_handoff_request_lists_no_turn_its_session_never_saw() {
        let db = fixture("rollover-plan-index").await;
        db.execute_script(
            r#"INSERT INTO runs (id, job_id, session_id, project_id, status, run_seq, created_at, updated_at)
               VALUES ('r3', 'j', 's0', 'project', 'exited', 3, 4, 4),
                      ('r4', 'j', 's1', 'project', 'live', 4, 5, 5);
               INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t3', 's0', 'j', 'r3', 2, 'complete', 'follow_up', 4, 4),
                      ('t4', 's1', 'j', 'r4', 3, 'complete', 'follow_up', 5, 5);
               INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('c0', 'r3', 's0', 't3', 0, 4, 'user', '{"content":"elsewhere"}', 4),
                      ('d0', 'r4', 's1', 't4', 0, 5, 'user', '{"content":"back again"}', 5),
                      ('d1', 'r4', 's1', 't4', 1, 5, 'assistant',
                       '{"eventType":"assistant","content":"done","isError":false,"raw":{"uuid":"anchor-4"}}', 5);"#,
        )
        .await
        .unwrap();
        let rollover = plan(&db, "t4").await.unwrap().rollover;
        assert_eq!(rollover.from.event_id, "b0");
        let index = index_of(&db, &rollover).await;
        assert!(index.contains("back again"), "{index}");
        assert!(!index.contains("elsewhere"), "{index}");
    }

    #[tokio::test]
    async fn a_second_range_starts_right_after_the_handoff_that_seeded_its_session() {
        let db = fixture("rollover-plan-second").await;
        db.execute(
            "INSERT INTO session_rollovers (id, job_id, source_session_id, successor_session_id,
                 status, trigger, from_run_seq, from_sequence, from_event_id, through_run_seq,
                 through_sequence, through_event_id, through_turn_id, history_revision, summary,
                 backend, created_at)
             VALUES ('x', 'j', 's0', 's1', 'applied', 'window', 1, 0, 'a0', 1, 5, 'a5', 't0', 0,
                     'handoff', 'claude', 2)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(plan(&db, "t1").await.unwrap().rollover.from.event_id, "a7");
    }

    #[tokio::test]
    async fn no_snapshot_is_planned_for_work_it_must_not_copy() {
        let db = fixture("rollover-plan-declined").await;
        assert_eq!(plan(&db, "t2").await, None, "a running turn");
        assert_eq!(plan(&db, "t0").await, None, "a session already left");
        for (change, undo) in [
            ("backend = 'openrouter'", "backend = 'claude'"),
            ("backend_id = NULL", "backend_id = 'b1'"),
            ("account_id = NULL", "account_id = 'acc'"),
        ] {
            let set =
                |assignment: &str| format!("UPDATE sessions SET {assignment} WHERE id = 's1'");
            db.execute(set(change), ()).await.unwrap();
            assert_eq!(plan(&db, "t1").await, None, "{change}");
            db.execute(set(undo), ()).await.unwrap();
        }
        assert!(plan(&db, "t1").await.is_some());
        db.execute("UPDATE jobs SET status = 'cancelled' WHERE id = 'j'", ())
            .await
            .unwrap();
        assert_eq!(plan(&db, "t1").await, None, "a cancelled job");
    }

    #[tokio::test]
    async fn a_codex_snapshot_only_measures() {
        let db = fixture("rollover-plan-codex").await;
        db.execute(
            "UPDATE sessions SET backend = 'codex', last_model_request_at = 4 WHERE id = 's1'",
            (),
        )
        .await
        .unwrap();
        let plan = plan(&db, "t1").await.unwrap();
        assert!(plan.rollover.measure_only);
        assert_eq!(plan.rollover.idle_secs, Some(5));
        assert_eq!(plan.pin, None, "the live control names the Codex turn");
    }

    #[tokio::test]
    async fn collection_stops_when_every_attempt_fails() {
        let db = fixture("rollover-attempts").await;
        db.execute("UPDATE sessions SET backend = 'codex' WHERE id = 's1'", ())
            .await
            .unwrap();
        let first = plan(&db, "t1").await.unwrap().rollover;
        let mut attempts = 0;
        while wants_reading(&db, "codex", RolloverTrigger::Window, 3)
            .await
            .unwrap()
        {
            attempts += 1;
            assert!(attempts <= 9, "failures are still being retried");
            let mut attempt = first.clone();
            attempt.id = format!("attempt-{attempts}");
            attempt.through.position.sequence += attempts;
            assert!(store::begin(&db, &attempt).await.unwrap());
            store::settle(
                &db,
                &attempt.id,
                Err("timed out"),
                RolloverCost::default(),
                9,
            )
            .await
            .unwrap();
        }
        assert_eq!(attempts, 9);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelling_the_job_interrupts_only_the_snapshots_codex_turn() {
        let db = Arc::new(fixture("rollover-owner").await);
        let rollover = plan(&db, "t1").await.unwrap().rollover;
        assert!(store::begin(&db, &rollover).await.unwrap());
        let requests = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let client = Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_responding(
                |_| Ok(serde_json::Value::Null),
                requests.clone(),
            ),
        );
        let stop = crate::backends::codex::backend_impl::interrupt_thread(
            client,
            "fork".to_string(),
            Arc::new(Mutex::new(Some("fork-turn".to_string()))),
        );
        let _watch = SnapshotOwner {
            db: &db,
            rollover_id: &rollover.id,
        }
        .watch(stop);
        tokio::time::sleep(OWNER_POLL + Duration::from_millis(500)).await;
        assert!(requests.lock().unwrap().is_empty(), "its job still runs");

        db.execute("UPDATE jobs SET status = 'cancelled' WHERE id = 'j'", ())
            .await
            .unwrap();
        let deadline = Instant::now() + 5 * OWNER_POLL;
        while requests.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline, "the snapshot was never stopped");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let sent = requests.lock().unwrap()[0].clone();
        assert_eq!(sent["method"], "turn/interrupt");
        assert_eq!(
            sent["params"],
            serde_json::json!({"threadId": "fork", "turnId": "fork-turn"})
        );
    }

    #[test]
    fn only_the_last_minutes_of_a_known_cache_horizon_near_expiry() {
        let nears =
            |backend: &str, idle: i64| nears_cache_expiry(backend, Some(1_000), 1_000 + idle);
        assert!(!nears("claude", 49 * 60));
        assert!(nears("claude", 50 * 60));
        assert!(nears("claude", 59 * 60));
        assert!(!nears("claude", 60 * 60), "the cache is already cold");
        assert!(!nears("openrouter", 50 * 60), "no known horizon");
        assert!(!nears_cache_expiry("claude", None, 50 * 60));
    }

    #[test]
    fn only_a_snapshots_tool_calls_are_refused() {
        let request = |run: Option<&str>| -> crate::callback::types::McpCallbackRequest {
            serde_json::from_value(serde_json::json!({
                "cwd": "/tmp", "run_id": run, "tool": "write", "payload": {}
            }))
            .unwrap()
        };
        assert_eq!(
            refuse_tool_call(&request(Some(&snapshot_run_id("x")))),
            Some(TOOL_REFUSAL)
        );
        assert_eq!(refuse_tool_call(&request(Some("run-1"))), None);
        assert_eq!(refuse_tool_call(&request(None)), None);
    }
}
