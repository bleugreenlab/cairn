//! Model-facing reminder claims shared by callback dispatch and batch settlement.

use super::delivery::{current_delivery, ReplyOwner};
use super::dispatch_types::{ReminderBudget, ReminderFit};
use super::types::McpCallbackRequest;

/// One model-facing call's final delivery: the declared limit its final text
/// is held to ([`crate::backends::tool_result_delivery_bytes_for_run`]) and
/// the reminders claimed for it. The final text is ordered mandatory
/// structure, then reminders, then water-filled content: a composer claims the
/// reminders once, just before it composes, naming the structure its result
/// cannot do without, and composes under what they leave
/// ([`claimed_final_framing`]). A call whose handler composed nothing claims
/// them after it, beside the content it returned.
pub struct FinalDelivery {
    limit: usize,
    request: McpCallbackRequest,
    reminders: tokio::sync::Mutex<Option<Vec<String>>>,
    framing: std::sync::atomic::AtomicUsize,
}

tokio::task_local! {
    static FINAL_DELIVERY: std::sync::Arc<FinalDelivery>;
}

impl FinalDelivery {
    pub fn limit(&self) -> usize {
        self.limit
    }

    pub async fn scope<T>(
        self: &std::sync::Arc<Self>,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        FINAL_DELIVERY
            .scope(std::sync::Arc::clone(self), work)
            .await
    }

    pub fn new(limit: usize, request: McpCallbackRequest) -> Self {
        Self {
            limit,
            request,
            reminders: tokio::sync::Mutex::new(None),
            framing: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Claim this call's reminders, once: those waiting at this tool boundary
    /// in delivery order while they fit beside `structure_bytes`, then the poll
    /// nudges the same way. Returns the bytes they add to the final text.
    pub async fn claim(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        structure_bytes: usize,
    ) -> usize {
        use std::sync::atomic::Ordering;
        let mut slot = self.reminders.lock().await;
        // A call whose transport already answered without it (its deadline
        // passed, its connection closed) has no result left to carry
        // reminders: claiming them now would mark them delivered and lose
        // them. They wait for the next boundary instead.
        let answered_elsewhere = current_delivery()
            .is_some_and(|delivery| delivery.reply_owner() != ReplyOwner::Pending);
        if slot.is_none() && answered_elsewhere {
            *slot = Some(Vec::new());
        }
        if slot.is_none() {
            let mut budget = ReminderBudget {
                available: self.limit.saturating_sub(structure_bytes),
                limit: self.limit,
                // Only a reminder that cannot fit the limit even alone goes by
                // reference; one this call's structure crowds out waits for a
                // lighter boundary or the turn end.
                inline_ceiling: self.limit,
            };
            let mut reminders = Vec::new();
            augment_with_queued_dms(orch, &self.request, &mut reminders, &mut budget).await;
            let mut nudges = Vec::new();
            augment_with_poll_nudge(orch, &self.request, &mut nudges).await;
            for nudge in nudges {
                let bytes = cairn_common::delivery::framed_reminder_bytes(&nudge);
                if bytes > budget.available {
                    break;
                }
                budget.available -= bytes;
                reminders.push(nudge);
            }
            self.framing.store(
                cairn_common::delivery::reminder_framing_bytes(&reminders),
                Ordering::Release,
            );
            *slot = Some(reminders);
        }
        self.framing.load(Ordering::Acquire)
    }

    pub async fn take_reminders(&self) -> Vec<String> {
        self.reminders.lock().await.take().unwrap_or_default()
    }
}

/// Claim the reminders of the model-facing call this task serves, reserving
/// `structure_bytes` for what its result cannot do without, and return the
/// bytes they add to its final text. Idempotent: a later call returns the
/// first claim's framing. Outside a model-facing call there is nothing to
/// claim and this returns 0.
pub async fn claim_final_reminders(
    orch: &crate::orchestrator::Orchestrator,
    structure_bytes: usize,
) -> usize {
    let Ok(slot) = FINAL_DELIVERY.try_with(std::sync::Arc::clone) else {
        return 0;
    };
    slot.claim(orch, structure_bytes).await
}

/// The bytes the reminders already claimed for this task's call add to its
/// final text: what a composer keeps under the declared limit for them.
pub(crate) fn claimed_final_framing() -> usize {
    FINAL_DELIVERY
        .try_with(|slot| slot.framing.load(std::sync::atomic::Ordering::Acquire))
        .unwrap_or(0)
}

/// Reads of the same terminal within one turn before nudging the agent to set a
/// wake instead of polling. Re-fires every multiple thereafter (the 3rd, 6th,
/// 9th… read). Conservative to start; tune from the `terminal_poll_nudge`
/// telemetry.
const TERMINAL_POLL_NUDGE_COUNT: u32 = 3;

/// Nudge an agent that is busy-polling a still-moving resource -- a running
/// terminal, or a node's unsettled check lanes -- toward waiting on it instead.
///
/// Busy-poll detection uses a content-independent call count per target and
/// turn, tracked via [`crate::agent_process::process::ProcessState::record_repeat`].
///
/// A poll loop is a single turn (an agent that reads a still-running terminal and
/// *ends* its turn goes idle, and with no wake nothing resumes it), so the
/// per-turn grain is exactly right. The nudge rides [`DispatchOutput::reminders`](super::dispatch_types::DispatchOutput::reminders)
/// as a `<system-reminder>`, leaving the structured read envelope untouched, and
/// never blocks the read: the agent always gets the live terminal output plus the
/// reminder, so a single confirming read is never penalized.
async fn augment_with_poll_nudge(
    orch: &crate::orchestrator::Orchestrator,
    request: &McpCallbackRequest,
    reminders: &mut Vec<String>,
) {
    // Advice for the model doing the polling: a program's read neither earns a
    // nudge nor counts toward the model's.
    if !request.is_model_facing() {
        return;
    }
    let Some(run_id) = request.run_id.as_deref() else {
        return;
    };
    // Collect targets from the read-batch (`paths`) and single-read
    // (`uri`/`path`) payload shapes; a call naming neither kind costs two
    // prefix scans and nothing else.
    let targets = collect_terminal_targets(&request.payload);
    augment_with_checks_poll_nudge(orch, run_id, &request.payload, reminders).await;

    for (identity, slug) in targets {
        // Content-independent: key on the query-stripped identity so `?new=true`
        // and a plain read of the same terminal count as one target.
        let fingerprint = format!("terminal_poll\u{1}{identity}");
        let count = orch.process_state.record_repeat(run_id, &fingerprint);
        // Fire on the Nth read and every multiple thereafter (3rd, 6th, 9th…),
        // not on every read past the threshold.
        if count < TERMINAL_POLL_NUDGE_COUNT || !count.is_multiple_of(TERMINAL_POLL_NUDGE_COUNT) {
            continue;
        }
        // The agent that already subscribed a wake on this terminal is doing the
        // right thing (a single confirming read) -> do not nudge.
        if terminal_wake_active(orch, run_id, &slug).await {
            continue;
        }
        log::info!("terminal_poll_nudge: run={run_id} slug={slug} count={count}");
        reminders.push(build_terminal_poll_nudge(&identity, count));
    }
}

/// Nudge an agent that is busy-polling a node's check lanes toward waiting on
/// them instead.
///
/// Uses the same per-target, per-turn call count as the terminal nudge.
async fn augment_with_checks_poll_nudge(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    payload: &serde_json::Value,
    reminders: &mut Vec<String>,
) {
    let targets = collect_checks_targets(payload);
    if targets.is_empty() {
        return;
    }
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return;
    };
    let home = cairn_core_base::jobs::queries::home_uri_for_job(&orch.db.local, &job_id)
        .await
        .ok()
        .flatten();
    for identity in targets {
        let fingerprint = format!("checks_poll\u{1}{identity}");
        let count = orch.process_state.record_repeat(run_id, &fingerprint);
        if count < TERMINAL_POLL_NUDGE_COUNT || !count.is_multiple_of(TERMINAL_POLL_NUDGE_COUNT) {
            continue;
        }
        let Ok(coords) =
            crate::execution::checks_settlement::checks_coords(&identity, home.as_deref())
        else {
            continue;
        };
        // Already waiting on this node the right way -> a confirming read is
        // not a poll loop.
        if checks_wake_active(orch, &job_id, &coords.canonical).await {
            continue;
        }
        // A node reading its OWN lanes can wait on them inline only while a
        // wave is in flight; with none, the next wave is armed by its turn
        // ENDING, and the wake is the shape that serves it.
        let own = home
            .as_deref()
            .is_some_and(|home| coords.canonical == format!("{home}/checks"));
        let waitable = !own
            || crate::execution::checks_settlement::wave_in_flight(orch, &job_id)
                .await
                .unwrap_or(false);
        log::info!(
            "checks_poll_nudge: run={run_id} checks={} count={count}",
            coords.canonical
        );
        reminders.push(build_checks_poll_nudge(&coords.canonical, waitable, count));
    }
}

/// Whether the agent's job already holds an active settled-checks subscription
/// on this node. Fail-open, like [`terminal_wake_active`]: the only failure
/// direction is a nudge that fires when it need not have.
async fn checks_wake_active(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    checks_uri: &str,
) -> bool {
    let (job_id, checks_uri) = (job_id.to_string(), checks_uri.to_string());
    orch.db
        .local
        .read(move |conn| {
            let (job_id, checks_uri) = (job_id.clone(), checks_uri.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM wake_subscriptions
                         WHERE job_id = ?1 AND state = 'active'
                           AND source_kind = 'condition' AND source_ref = ?2
                         LIMIT 1",
                        cairn_db::turso::params![job_id.as_str(), checks_uri.as_str()],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .unwrap_or(false)
}

/// Build the checks-poll nudge: name the node and the poll count, then give the
/// copy-pasteable call that actually waits. `waitable` is false only for a
/// node's own lanes with no wave in flight, whose next wave its turn's end arms.
fn build_checks_poll_nudge(checks_uri: &str, waitable: bool, count: u32) -> String {
    let head = format!(
        "You've read `{checks_uri}` {count} times this turn and its lanes haven't settled. Polling spends the current turn waiting."
    );
    if !waitable {
        return format!(
            "{head}\n\nThese are your OWN lanes and no wave is in flight: the next one is armed by this turn ENDING, so a wait inside this turn would never see it settle. Subscribe and end your turn:\n  write({{changes:[{{target:\"cairn:~/wakes\",mode:\"append\",payload:{{subscribe:{{kind:\"checks\"}}}}}}]}})\n\n{}",
            crate::runs::owned_wait::OWN_CHECKS_NEXT_TURN
        );
    }
    format!(
        "{head}\n\nWait for every lane to settle:\n  run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{checks_uri}\",on:\"settled\"}}}}]}})\n\nWait for one suite:\n  run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{checks_uri}\",on:\"verdict\",suite:\"<name>\"}}}}]}})\n\nUse `cairn:~/wakes` ({{subscribe:{{kind:\"checks\",ref:\"{checks_uri}\"}}}}) only if your turn is otherwise complete and you want a later notification. Do not keep reading the checks resource."
    )
}

/// Every read target named by a tool payload, across the read-batch (`paths`)
/// and single-read (`uri`/`path`) shapes.
pub fn read_targets(payload: &serde_json::Value) -> Vec<String> {
    let mut raw: Vec<String> = Vec::new();
    if let Some(paths) = payload.get("paths").and_then(|value| value.as_array()) {
        raw.extend(
            paths
                .iter()
                .filter_map(|entry| entry.as_str().map(str::to_string)),
        );
    }
    for key in ["uri", "path"] {
        if let Some(target) = payload.get(key).and_then(|value| value.as_str()) {
            raw.push(target.to_string());
        }
    }
    raw
}

/// Collect distinct checks read targets from a tool payload, query-stripped.
///
/// Deliberately syntactic: the coordinates are only resolved once a target has
/// actually crossed the poll threshold, so the hot path costs a prefix test.
fn collect_checks_targets(payload: &serde_json::Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for target in read_targets(payload) {
        let identity = target.split('?').next().unwrap_or(&target).trim();
        let names_checks = identity == "cairn:~/checks"
            || matches!(
                cairn_uri::parse_uri(identity),
                Some(
                    cairn_uri::CairnResource::NodeChecks { .. }
                        | cairn_uri::CairnResource::TaskChecks { .. }
                )
            );
        if names_checks && !out.iter().any(|existing| existing == identity) {
            out.push(identity.to_string());
        }
    }
    out
}

/// Collect distinct terminal read targets from a tool payload as
/// `(query-stripped identity, slug)` pairs. Any non-terminal target is skipped.
fn collect_terminal_targets(payload: &serde_json::Value) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for target in read_targets(payload) {
        if let Some((identity, slug)) = terminal_identity_and_slug(&target) {
            // The same terminal listed twice in one call is one read of it.
            if !out.iter().any(|(existing, _)| existing == &identity) {
                out.push((identity, slug));
            }
        }
    }
    out
}

/// Resolve a read target to its `(query-stripped identity, terminal slug)` when
/// it names a terminal, else `None`.
///
/// Handles both the agent-facing home-relative `cairn:~/terminal/<slug>` form —
/// which `parse_uri` does **not** resolve, yet is exactly what agents type — and
/// a canonical `.../terminal/<slug>` URI (node, task, or project terminal).
fn terminal_identity_and_slug(target: &str) -> Option<(String, String)> {
    let identity = target.split('?').next().unwrap_or(target).trim();
    if identity.is_empty() {
        return None;
    }
    // Home-relative `cairn:~/terminal/<slug>` (exactly one trailing segment).
    if let Some(rest) = identity.strip_prefix("cairn:~/terminal/") {
        if rest.is_empty() || rest.contains('/') {
            return None;
        }
        return Some((identity.to_string(), rest.to_string()));
    }
    // Canonical node/task/project terminal URIs.
    match cairn_uri::parse_uri(identity) {
        Some(
            cairn_uri::CairnResource::NodeTerminal { slug, .. }
            | cairn_uri::CairnResource::TaskTerminal { slug, .. }
            | cairn_uri::CairnResource::ProjectTerminal { slug, .. },
        ) => Some((identity.to_string(), slug)),
        _ => None,
    }
}

/// Whether the agent's job already holds an active wake subscription on this
/// terminal. A best-effort, fail-open check: a slug-suffix match against the
/// `process`-kind subscriptions avoids re-deriving the full canonical URI while
/// staying specific (subscriptions store the canonical `.../terminal/<slug>` URI
/// as `source_ref`). Any query error or unresolved job returns `false` so the
/// nudge still fires rather than being silently swallowed.
async fn terminal_wake_active(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    slug: &str,
) -> bool {
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return false;
    };
    // Escape LIKE metacharacters in the slug so a slug containing `_` or `%`
    // (e.g. `my_dev`) matches literally rather than as a wildcard — a raw slug
    // here could otherwise suppress the nudge for a *different* terminal whose
    // slug differs only at that position. (Two same-slug terminals across nodes
    // in one job still cross-suppress via this suffix match; that is acceptable:
    // the only failure direction is a missed nudge, never a wrong one, and it
    // avoids re-deriving the full canonical URI here.)
    let escaped = slug
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    let pattern = format!("%/terminal/{escaped}");
    orch.db
        .local
        .read(move |conn| {
            let job_id = job_id.clone();
            let pattern = pattern.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM wake_subscriptions
                         WHERE job_id = ?1 AND state = 'active'
                           AND source_kind = 'process'
                           AND source_ref LIKE ?2 ESCAPE '\\'
                         LIMIT 1",
                        cairn_db::turso::params![job_id.as_str(), pattern.as_str()],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .unwrap_or(false)
}

/// Build the terminal-poll nudge: name the terminal and the poll count, then give
/// copy-pasteable subscribe calls for both the finishing-command (exit) and
/// never-exiting-process (output phrase) cases. Repeats the ref exactly as the
/// agent read it: a terminal ref resolves only in the scope it names, so
/// rewriting a project terminal's URI as `cairn:~/terminal/<slug>` would point
/// the suggested wait at the agent's own same-slug terminal.
fn build_terminal_poll_nudge(reference: &str, count: u32) -> String {
    format!(
        "You've read `{reference}` {count} times this turn and it hasn't finished. Polling spends the current turn waiting.\n\nWait for exit:\n  run({{commands:[{{waitFor:{{kind:\"terminal\",ref:\"{reference}\",on:\"exit\"}}}}]}})\n\nWait for readiness output:\n  run({{commands:[{{waitFor:{{kind:\"terminal\",ref:\"{reference}\",on:\"output\",phrase:\"<ready line>\"}}}}]}})\n\nUse `cairn:~/wakes` only if your turn is otherwise complete and you want a later notification. Do not keep reading the terminal."
    )
}

/// Where this run's transcript events are addressed, `{home}/chat/{run_seq}/`,
/// looked up once and only when an oversized reminder needs a reference.
struct EventHome<'a> {
    orch: &'a crate::orchestrator::Orchestrator,
    run_id: &'a str,
    prefix: Option<Option<String>>,
}

impl EventHome<'_> {
    async fn prefix(&mut self) -> Option<&str> {
        if self.prefix.is_none() {
            let uri = crate::messages::transcript::build_current_event_uri(
                &self.orch.db.local,
                self.run_id,
                0,
            )
            .await;
            self.prefix = Some(uri.and_then(|uri| uri.strip_suffix('0').map(str::to_string)));
        }
        self.prefix.as_ref().and_then(|prefix| prefix.as_deref())
    }

    /// For an oversized `body`, the longest address an event of this run could
    /// have, which sizes its reference before the event exists.
    async fn reference_bound(&mut self, budget: &ReminderBudget, body: &str) -> Option<String> {
        if !budget.is_oversized(body) {
            return None;
        }
        let prefix = self.prefix().await?;
        Some(format!("{prefix}{}", i32::MAX))
    }

    fn at(&self, sequence: i32) -> Option<String> {
        let prefix = self.prefix.as_ref()?.as_deref()?;
        Some(format!("{prefix}{sequence}"))
    }
}

/// The reminder for an item claimed with `fit` whose delivery was recorded as
/// `event`, spent from `budget`. `None` when it goes by reference and there is
/// no recorded event to point to.
fn claimed_reminder(
    budget: &mut ReminderBudget,
    home: &EventHome<'_>,
    fit: ReminderFit,
    body: String,
    event: Option<&crate::messages::transcript::RecordedEvent>,
) -> Option<String> {
    let reminder = match fit {
        ReminderFit::Inline => body,
        ReminderFit::Reference => budget.reference(&body, &home.at(event?.sequence)?),
    };
    budget.spend(&reminder);
    Some(reminder)
}

/// Deliver what waits for this agent into a tool result: the user's `steer`
/// follow-ups, child side-channel notices, and live attention pushes, one
/// reminder body per item, claimed only while they fit `budget`. Each pushed
/// entry is the inner reminder text; the CLI wraps it in the
/// `<system-reminder>` envelope.
async fn augment_with_queued_dms(
    orch: &crate::orchestrator::Orchestrator,
    request: &McpCallbackRequest,
    reminders: &mut Vec<String>,
    budget: &mut ReminderBudget,
) {
    // Claiming stamps an item delivered, and only a model-facing call hands its
    // reminders to a model. A program's call under the same run (the SDK,
    // inline code, a service, the CLI) would claim and then drop them, so it
    // leaves them pending for the enclosing turn's next model-facing boundary
    // or for the turn end.
    if !request.is_model_facing() {
        return;
    }
    let Some(run_id) = request.run_id.as_deref() else {
        return;
    };
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return;
    };
    crate::orchestrator::lifecycle::displace_at_tool_boundary(orch, run_id, &job_id).await;
    if !tool_boundary_has_pending(orch, &job_id).await {
        return;
    }
    reminders.extend(deliver_at_tool_boundary(orch, run_id, &job_id, budget));
}

/// Whether anything waits for `job_id` at a tool boundary. Usually nothing
/// does, and finding that out costs three reads and no lock. A read that fails
/// answers yes, so the delivery itself runs and reports the failure.
async fn tool_boundary_has_pending(orch: &crate::orchestrator::Orchestrator, job_id: &str) -> bool {
    let db = &orch.db.local;
    let steers = crate::messages::queued::peek_tool_boundary_pending_async(db, job_id).await;
    let notices =
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, job_id).await;
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        db,
        job_id,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await;
    !matches!(steers, Ok(false))
        || !notices.is_ok_and(|notices| notices.is_empty())
        || !pushes.is_ok_and(|pushes| pushes.is_empty())
}

/// Deliver at a tool boundary of `run_id`, fenced against the job's launch.
///
/// Claiming stamps an item delivered, so it must reach a live turn of this run
/// or not be claimed at all. Two things hold for the whole claim-and-record:
///
/// - The job's launch lock. A launch claims every pending item for the turn it
///   starts, and an operator Compact holds the lock from its first teardown
///   step through its successor's launch. When either holds it, nothing is
///   claimed here and the items stay pending for that launch.
/// - A running turn on `run_id`. A Compact settles every turn of the session it
///   tears down, so a tool call that outlives the Compact (its boundary
///   arriving after the lock is released) finds no running turn and claims
///   nothing.
///
/// Neither fence drops anything: a deferred item is delivered at a later
/// boundary or turn end. Nor does `budget`: what does not fit stays pending
/// the same way. The lock is a std mutex, so the guarded work runs to
/// completion on a database runtime rather than across an `.await`.
pub fn deliver_at_tool_boundary(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    budget: &mut ReminderBudget,
) -> Vec<String> {
    let lock = orch.job_launch_lock(job_id);
    let _launch = match lock.try_lock() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(std::sync::TryLockError::WouldBlock) => return Vec::new(),
    };
    cairn_core_base::storage::run_db_blocking(|| async move {
        if !run_has_running_turn(orch, run_id).await? {
            return Ok(Vec::new());
        }
        Ok(drain_tool_boundary(orch, run_id, job_id, budget).await)
    })
    .unwrap_or_else(|error| {
        log::warn!("Tool-boundary delivery for run {run_id} was skipped: {error}");
        Vec::new()
    })
}

async fn run_has_running_turn(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<bool, String> {
    use cairn_core_base::storage::RowExt;
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_one(
        "SELECT EXISTS(SELECT 1 FROM turns WHERE run_id = ?1 AND state = 'running')",
        cairn_db::turso::params![run_id.to_string()],
        |row| row.i64(0),
    )
    .await
    .map(|running| running != 0)
    .map_err(|error| error.to_string())
}

/// Claim, record, and render what is pending at this boundary, in delivery
/// order (the user's follow-ups, then side-channel notices, then attention
/// pushes) and only as far as each fits `budget`. The first item that does not
/// fit, and everything after it, stays pending with no stamp and no transcript
/// event. Each item is peeked and rendered, then claimed by id, atomically, so
/// the Claude hook path can't double-deliver it; an item another claim took
/// first is skipped.
async fn drain_tool_boundary(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    budget: &mut ReminderBudget,
) -> Vec<String> {
    let short_job = &job_id[..job_id.len().min(8)];
    let db = &orch.db.local;
    // CAIRN-1309: the user's `steer` follow-ups are delivered at the tool
    // boundary, mid-turn. `queue` rows are intentionally left pending for the
    // turn-end/resume sweep in `continue_job_impl`.
    let steers = crate::messages::queued::peek_tool_boundary_for_job_async(db, job_id)
        .await
        .unwrap_or_else(|e| {
            log::warn!("Failed to read steer queued messages for job {short_job}: {e}");
            Vec::new()
        });
    let notices =
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, job_id)
            .await
            .unwrap_or_else(|e| {
                log::warn!("Failed to read pending side-channel notices for job {short_job}: {e}");
                Vec::new()
            });
    // Every live push for this busy agent rides the event boundary, regardless
    // of wake level. The running job is the recipient. Wake level governs whether
    // an *idle* agent is roused, not whether an active one sees a push: `passive`
    // pushes never *woke* this agent (it is already running), but they ride along
    // at the next tool-call return just like rousing pushes. Lazy-resolved so a
    // push whose referent already resolved is skipped.
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        db,
        job_id,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap_or_else(|e| {
        log::warn!("Failed to read attention pushes for job {short_job}: {e}");
        Vec::new()
    });

    let mut reminders = Vec::new();
    if steers.is_empty() && notices.is_empty() && pushes.is_empty() {
        return reminders;
    }

    // Each claimed item records the same transcript event the Claude hook
    // writes when it claims, so cross-agent communication shows up in the
    // transcript view whichever boundary delivered it. The CLI wraps each
    // reminder body in a `<system-reminder>` envelope.
    let session_id =
        crate::messages::transcript::run_session_for_event(&orch.db.local, run_id).await;
    let mut home = EventHome {
        orch,
        run_id,
        prefix: None,
    };
    let mut steered = false;
    'claims: {
        for msg in &steers {
            let body = msg.render();
            let bound = home.reference_bound(budget, &body).await;
            let Some(fit) = budget.fit(&body, bound.as_deref()) else {
                break 'claims;
            };
            match crate::messages::queued::claim_tool_boundary_by_id_async(db, msg).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    log::warn!("Failed to claim steer {} for job {short_job}: {e}", msg.id);
                    break 'claims;
                }
            }
            steered = true;
            let event = crate::messages::transcript::insert_queued_user_event(
                orch,
                run_id,
                session_id.as_deref(),
                msg,
                fit == ReminderFit::Reference,
            )
            .await;
            let Some(reminder) = claimed_reminder(budget, &home, fit, body, event.as_ref()) else {
                // Unrecorded, a reference would point at nothing: hand it back.
                if let Err(e) = crate::messages::queued::restore_claimed_async(
                    db,
                    std::slice::from_ref(&msg.id),
                )
                .await
                {
                    log::warn!("Failed to return steer {} to pending: {e}", msg.id);
                }
                break 'claims;
            };
            reminders.push(reminder);
        }

        for notice in &notices {
            let body = notice.render();
            let bound = home.reference_bound(budget, &body).await;
            let Some(fit) = budget.fit(&body, bound.as_deref()) else {
                break 'claims;
            };
            match crate::messages::side_channel::claim_pending_side_channel_by_id_async(db, notice)
                .await
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    log::warn!(
                        "Failed to claim notice {} for job {short_job}: {e}",
                        notice.id
                    );
                    break 'claims;
                }
            }
            let event = crate::messages::transcript::insert_side_channel_event(
                orch,
                run_id,
                session_id.as_deref(),
                notice,
                fit == ReminderFit::Reference,
            )
            .await;
            let Some(reminder) = claimed_reminder(budget, &home, fit, body, event.as_ref()) else {
                if let Err(e) = crate::orchestrator::wakes::unclaim_live_side_channel_by_id_async(
                    db, &notice.id,
                )
                .await
                {
                    log::warn!("Failed to return notice {} to pending: {e}", notice.id);
                }
                break 'claims;
            };
            reminders.push(reminder);
        }

        claim_pushes(
            orch,
            run_id,
            job_id,
            session_id.as_deref(),
            &pushes,
            budget,
            &mut home,
            &mut reminders,
        )
        .await;
    }

    if steered {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "queued_messages", "action": "update"}),
        );
    }
    reminders
}

/// Claim the leading `pushes` that fit `budget` under one carrying event that
/// holds only them, stamped delivered by it atomically (CAIRN-1881).
///
/// CAIRN-1891: the reminder carries the push's referent content resolved inline
/// (the PR summary/diff, plan, question, or permission) so the agent acts
/// without a round-trip read, and the carrying event keeps that same resolved
/// text beside the lean card for the detail modal, which is also what a
/// by-reference reminder points at. Each push is resolved once, in order, and
/// only until one does not fit.
#[allow(clippy::too_many_arguments)]
async fn claim_pushes(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    session_id: Option<&str>,
    pushes: &[crate::orchestrator::attention_push::Push],
    budget: &mut ReminderBudget,
    home: &mut EventHome<'_>,
    reminders: &mut Vec<String>,
) {
    use crate::messages::transcript::PushCarry;
    let mut trial = *budget;
    let mut claim = Vec::new();
    for push in pushes {
        let item = cairn_attention::delivery::render_push_resolved_item(
            &crate::attention_host::runtime(orch),
            push,
        )
        .await;
        let resolved = item.content();
        let bound = home.reference_bound(&trial, resolved).await;
        let Some(fit) = trial.fit(resolved, bound.as_deref()) else {
            break;
        };
        let cost = match (fit, bound.as_deref()) {
            (ReminderFit::Reference, Some(bound)) => trial.reference(resolved, bound),
            _ => resolved.to_owned(),
        };
        trial.spend(&cost);
        claim.push((push.clone(), item, fit));
    }

    while !claim.is_empty() {
        let carried: Vec<_> = claim.iter().map(|(push, _, _)| push.clone()).collect();
        let resolved = claim
            .iter()
            .map(|(_, resolved, _)| resolved.clone())
            .collect::<Vec<_>>();
        let by_reference: Vec<String> = claim
            .iter()
            .filter(|(_, _, fit)| *fit == ReminderFit::Reference)
            .map(|(push, _, _)| push.id.clone())
            .collect();
        match crate::messages::transcript::insert_attention_push_events(
            orch,
            run_id,
            session_id,
            &carried,
            &resolved,
            &by_reference,
        )
        .await
        {
            PushCarry::Carried(event) => {
                for (_, resolved, fit) in claim {
                    if let Some(reminder) =
                        claimed_reminder(budget, home, fit, resolved.into_content(), Some(&event))
                    {
                        reminders.push(reminder);
                    }
                }
                return;
            }
            // Nothing was written: another delivery stamped one of them first,
            // or one was superseded in place after it was rendered. Carry the
            // ones still pending at the generation rendered here; a superseded
            // push drops out of this claim, and its newer content rides the
            // next drain.
            PushCarry::Lost | PushCarry::Superseded => {
                let Ok(still) = crate::orchestrator::attention_push::pending_deliverable_live(
                    &orch.db.local,
                    job_id,
                    crate::orchestrator::attention_push::Boundary::Event,
                )
                .await
                else {
                    return;
                };
                let before = claim.len();
                claim.retain(|(push, _, _)| {
                    still
                        .iter()
                        .any(|live| live.id == push.id && live.generation == push.generation)
                });
                if claim.len() == before {
                    return;
                }
            }
            PushCarry::Failed => return,
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::McpCallbackRequest;

    /// Build an orchestrator over a fresh migrated db with one tracked process
    /// serving `turn_id`, the minimal state the nudge augmentation reads.
    pub async fn orch_with_tracked_turn(
        run_id: &str,
        turn_id: &str,
    ) -> crate::orchestrator::Orchestrator {
        use crate::orchestrator::Orchestrator;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let db = cairn_core_base::storage::migrated_test_db("dispatch_terminal_nudge.db").await;
        let dir = tempfile::tempdir().unwrap().keep();
        let index = Arc::new(SearchIndex::open_or_create(dir.join("idx.db")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), index));
        let orch = Orchestrator::builder(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            dir,
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.process_state.processes.lock().unwrap().register(
            run_id.to_string(),
            crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
        );
        orch.process_state
            .set_current_turn_id(run_id, Some(turn_id));
        orch
    }

    pub fn terminal_read_request(run_id: &str, paths: serde_json::Value) -> McpCallbackRequest {
        let mut payload = serde_json::json!({ "paths": paths });
        cairn_common::protocol::stamp_callback_origin(
            &mut payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: Some(run_id.to_string()),
            tool: "read_batch".to_string(),
            payload,
            tool_use_id: None,
            origin: None,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::testing::*;
    use super::*;

    #[test]
    fn terminal_identity_and_slug_handles_home_relative_and_canonical() {
        // Query is stripped from the identity; slug preserved.
        assert_eq!(
            terminal_identity_and_slug("cairn:~/terminal/dev?new=true"),
            Some(("cairn:~/terminal/dev".to_string(), "dev".to_string()))
        );
        // Canonical node terminal URI.
        assert_eq!(
            terminal_identity_and_slug("cairn://p/cairn/1/1/builder/terminal/build"),
            Some((
                "cairn://p/cairn/1/1/builder/terminal/build".to_string(),
                "build".to_string()
            ))
        );
        // Non-terminal targets and deeper home-relative shapes are rejected.
        assert_eq!(terminal_identity_and_slug("cairn:~/terminal/a/b"), None);
        assert_eq!(terminal_identity_and_slug("cairn:~/todos"), None);
    }

    async fn nudge_for(
        orch: &crate::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> Vec<String> {
        let mut reminders = Vec::new();
        augment_with_poll_nudge(orch, request, &mut reminders).await;
        reminders
    }

    #[tokio::test]
    async fn a_code_callers_terminal_reads_neither_nudge_nor_count() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let model = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        let mut code = model.clone();
        code.payload
            .as_object_mut()
            .unwrap()
            .remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);

        for _ in 0..3 {
            assert!(nudge_for(&orch, &code).await.is_empty());
        }
        // The model's own count starts from its own reads.
        assert!(nudge_for(&orch, &model).await.is_empty(), "model read 1");
        assert!(nudge_for(&orch, &model).await.is_empty(), "model read 2");
        assert_eq!(nudge_for(&orch, &model).await.len(), 1, "model read 3");
    }

    #[tokio::test]
    async fn no_terminal_nudge_for_non_terminal_reads() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request(
            "run-1",
            serde_json::json!(["file:src/lib.rs", "cairn://p/cairn/1"]),
        );
        for _ in 0..5 {
            assert!(nudge_for(&orch, &req).await.is_empty());
        }
    }

    #[tokio::test]
    async fn terminal_poll_nudge_for_a_project_terminal_suggests_its_own_uri() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request(
            "run-1",
            serde_json::json!(["cairn://p/cairn/terminal/dev?new=true"]),
        );
        nudge_for(&orch, &req).await;
        nudge_for(&orch, &req).await;
        let fired = nudge_for(&orch, &req).await;
        assert_eq!(fired.len(), 1, "read 3 should nudge");
        assert!(
            fired[0].contains("ref:\"cairn://p/cairn/terminal/dev\""),
            "{}",
            fired[0]
        );
        assert!(
            !fired[0].contains("cairn:~/terminal/dev"),
            "a node-relative ref would name a different terminal: {}",
            fired[0]
        );
    }

    #[tokio::test]
    async fn terminal_poll_nudge_refires_on_every_third_read() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        let mut fired = Vec::new();
        for _ in 1..=6 {
            fired.push(!nudge_for(&orch, &req).await.is_empty());
        }
        // Fires on the 3rd and 6th read, not on 1, 2, 4, or 5.
        assert_eq!(fired, vec![false, false, true, false, false, true]);
    }

    #[tokio::test]
    async fn active_subscription_suppresses_terminal_poll_nudge() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        // job_id_for_run reads the `runs` table; seed the parent chain plus a run
        // mapping run-1 -> job j, then an active terminal-exit subscription whose
        // canonical source_ref ends with /terminal/dev.
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','running','s',1,1);
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-1','p','i','j','running',1,1);",
            )
            .await
            .unwrap();
        crate::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some("cairn://p/p/1/1/builder/terminal/dev"),
            Some(&["terminal_exit".to_string()]),
            "agent",
        )
        .await
        .unwrap();

        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        for _ in 0..3 {
            assert!(
                nudge_for(&orch, &req).await.is_empty(),
                "an active wake on the terminal should suppress the nudge"
            );
        }
    }

    #[tokio::test]
    async fn underscore_slug_does_not_cross_match_via_like_wildcard() {
        // A subscription on terminal `axb` must NOT suppress the nudge for a
        // *different* terminal `a_b`: the `_` is a LIKE wildcard and would match
        // `axb` unless it is escaped. Regression test for the suppression query.
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','running','s',1,1);
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-1','p','i','j','running',1,1);",
            )
            .await
            .unwrap();
        // Active subscription is on `axb`, not `a_b`.
        crate::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some("cairn://p/p/1/1/builder/terminal/axb"),
            Some(&["terminal_exit".to_string()]),
            "agent",
        )
        .await
        .unwrap();

        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/a_b"]));
        assert!(nudge_for(&orch, &req).await.is_empty(), "read 1");
        assert!(nudge_for(&orch, &req).await.is_empty(), "read 2");
        // The `axb` subscription must not match `a_b`, so the nudge still fires.
        assert_eq!(
            nudge_for(&orch, &req).await.len(),
            1,
            "an unrelated same-shape slug must not suppress via a LIKE wildcard"
        );
    }
}
