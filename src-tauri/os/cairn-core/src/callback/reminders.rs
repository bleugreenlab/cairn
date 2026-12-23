use super::delivery::{current_delivery, ReplyOwner};
use super::dispatch_types::{ReminderBudget, ReminderFit};
use super::types::McpCallbackRequest;

pub struct FinalDelivery {
    limit: usize,
    reserved: usize,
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
            reserved: 0,
            request,
            reminders: tokio::sync::Mutex::new(None),
            framing: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub fn reserving(mut self, bytes: usize) -> Self {
        self.reserved = bytes;
        self
    }

    pub async fn claim(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        structure_bytes: usize,
    ) -> usize {
        use std::sync::atomic::Ordering;
        let mut slot = self.reminders.lock().await;
        let answered_elsewhere = current_delivery()
            .is_some_and(|delivery| delivery.reply_owner() != ReplyOwner::Pending);
        if slot.is_none() && answered_elsewhere {
            *slot = Some(Vec::new());
        }
        if slot.is_none() {
            let mut budget = ReminderBudget {
                available: self
                    .limit
                    .saturating_sub(self.reserved)
                    .saturating_sub(structure_bytes),
                limit: self.limit,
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
                self.reserved + cairn_common::delivery::reminder_framing_bytes(&reminders),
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

pub async fn claim_final_reminders(
    orch: &crate::orchestrator::Orchestrator,
    structure_bytes: usize,
) -> usize {
    let Ok(slot) = FINAL_DELIVERY.try_with(std::sync::Arc::clone) else {
        return 0;
    };
    slot.claim(orch, structure_bytes).await
}

pub(crate) fn claimed_final_framing() -> usize {
    FINAL_DELIVERY
        .try_with(|slot| slot.framing.load(std::sync::atomic::Ordering::Acquire))
        .unwrap_or(0)
}

const TERMINAL_POLL_NUDGE_COUNT: u32 = 3;

async fn augment_with_poll_nudge(
    orch: &crate::orchestrator::Orchestrator,
    request: &McpCallbackRequest,
    reminders: &mut Vec<String>,
) {
    if !request.is_model_facing() {
        return;
    }
    let Some(run_id) = request.run_id.as_deref() else {
        return;
    };
    let targets = collect_terminal_targets(&request.payload);
    augment_with_checks_poll_nudge(orch, run_id, &request.payload, reminders).await;

    for (identity, slug) in targets {
        let fingerprint = format!("terminal_poll\u{1}{identity}");
        let count = orch.process_state.record_repeat(run_id, &fingerprint);
        if count < TERMINAL_POLL_NUDGE_COUNT || !count.is_multiple_of(TERMINAL_POLL_NUDGE_COUNT) {
            continue;
        }
        if terminal_wake_active(orch, run_id, &slug).await {
            continue;
        }
        log::info!("terminal_poll_nudge: run={run_id} slug={slug} count={count}");
        reminders.push(build_terminal_poll_nudge(&identity, count));
    }
}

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
        if checks_wake_active(orch, &job_id, &coords.canonical).await {
            continue;
        }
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

fn collect_terminal_targets(payload: &serde_json::Value) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for target in read_targets(payload) {
        if let Some((identity, slug)) = terminal_identity_and_slug(&target) {
            if !out.iter().any(|(existing, _)| existing == &identity) {
                out.push((identity, slug));
            }
        }
    }
    out
}

fn terminal_identity_and_slug(target: &str) -> Option<(String, String)> {
    let identity = target.split('?').next().unwrap_or(target).trim();
    if identity.is_empty() {
        return None;
    }
    if let Some(rest) = identity.strip_prefix("cairn:~/terminal/") {
        if rest.is_empty() || rest.contains('/') {
            return None;
        }
        return Some((identity.to_string(), rest.to_string()));
    }
    match cairn_uri::parse_uri(identity) {
        Some(
            cairn_uri::CairnResource::NodeTerminal { slug, .. }
            | cairn_uri::CairnResource::TaskTerminal { slug, .. }
            | cairn_uri::CairnResource::ProjectTerminal { slug, .. },
        ) => Some((identity.to_string(), slug)),
        _ => None,
    }
}

async fn terminal_wake_active(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    slug: &str,
) -> bool {
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return false;
    };
    // WHY: A wildcard in a terminal slug could suppress advice for a different terminal; match the suffix literally.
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

fn build_terminal_poll_nudge(reference: &str, count: u32) -> String {
    format!(
        "You've read `{reference}` {count} times this turn and it hasn't finished. Polling spends the current turn waiting.\n\nWait for exit:\n  run({{commands:[{{waitFor:{{kind:\"terminal\",ref:\"{reference}\",on:\"exit\"}}}}]}})\n\nWait for readiness output:\n  run({{commands:[{{waitFor:{{kind:\"terminal\",ref:\"{reference}\",on:\"output\",phrase:\"<ready line>\"}}}}]}})\n\nUse `cairn:~/wakes` only if your turn is otherwise complete and you want a later notification. Do not keep reading the terminal."
    )
}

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

async fn augment_with_queued_dms(
    orch: &crate::orchestrator::Orchestrator,
    request: &McpCallbackRequest,
    reminders: &mut Vec<String>,
    budget: &mut ReminderBudget,
) {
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

// WHY: Compact holds the launch lock through teardown and successor launch; after it releases, a late callback from the old run must still fail the running-turn check before stamping reminders delivered.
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

async fn drain_tool_boundary(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    budget: &mut ReminderBudget,
) -> Vec<String> {
    let short_job = &job_id[..job_id.len().min(8)];
    let db = &orch.db.local;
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
        assert_eq!(
            terminal_identity_and_slug("cairn:~/terminal/dev?new=true"),
            Some(("cairn:~/terminal/dev".to_string(), "dev".to_string()))
        );
        assert_eq!(
            terminal_identity_and_slug("cairn://p/cairn/1/1/builder/terminal/build"),
            Some((
                "cairn://p/cairn/1/1/builder/terminal/build".to_string(),
                "build".to_string()
            ))
        );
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
        assert_eq!(fired, vec![false, false, true, false, false, true]);
    }

    #[tokio::test]
    async fn active_subscription_suppresses_terminal_poll_nudge() {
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
        assert_eq!(
            nudge_for(&orch, &req).await.len(),
            1,
            "an unrelated same-shape slug must not suppress via a LIKE wildcard"
        );
    }
}
