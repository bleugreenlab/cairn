use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::orchestrator::lifecycle::{
    apply_claude_artifact_handoff, apply_claude_turn_completion, was_host_interrupted,
    ClaudeTurnContext,
};
use cairn_models::interface::session::{
    ClaudeMode, ClaudeSpec, ProviderSpec, SecretEnv, SessionError, SessionEvents, SessionSpec,
};
use cairn_models::wire::claude_stream::{
    terms_acceptance_refusal, ProviderDepletion, RateLimitInfo, StreamEvidence,
};

use super::run_state::{
    is_task_spawned_run, record_run_account, resolve_run_db, run_backend_db, run_job_id,
    run_status, transition_run_to_live,
};

use crate::credentials::{
    AccountBlock, AccountHoldKind, ApiProvider, CredentialAccess, LoginError, RoutedProvider,
    SecretRef,
};
use crate::models::{ContextTokenState, RunStatus, TurnEndReason};
use crate::orchestrator::session::{
    assemble_prompt_segments, flatten_prompt_segments, insert_error_event,
    persist_system_prompt_event, select_routed_serving_identity, system_prompt_placement,
    SelectionMode,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::identity::{CredentialStoreExt, RuntimeIdentity};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_models::types::catalog::{
    OptionChoice, OptionKind, ProviderOptionDescriptor, ProviderOptionKey,
};
use cairn_models::types::usage::ProviderUsageSnapshot;
use std::collections::BTreeMap;
use std::io::BufRead;
use std::sync::{Arc, Mutex};
use std::thread;

use super::{
    AgentBackend, BackendFailure, CompletionError, CompletionFailure, CompletionOutcome,
    CompletionRequest, SessionConfig,
};
use cairn_models::types::catalog::DiscoveredModel;

use cairn_session::backends::claude::*;
pub use cairn_session::backends::claude::{
    dispatch_claude_result, log_claude_call_admission, ClaudeResultContext, CLAUDE_CALL_CONCURRENCY,
};

#[doc(hidden)]
pub const NO_CLAUDE_CREDENTIAL: &str = "No Claude account is configured. Sign in to a Claude account, or add an Anthropic API key, in Settings → Providers.";

#[derive(Debug)]
#[doc(hidden)]
pub struct ClaudeLaunchCredential {
    pub(crate) secrets: SecretEnv,
    pub(crate) generation: Option<u64>,
    pub(crate) config_dir: std::path::PathBuf,
}

#[doc(hidden)]
pub fn claude_launch_credential(
    orch: &Orchestrator,
    user: &RuntimeIdentity,
    access: CredentialAccess,
) -> Result<ClaudeLaunchCredential, LoginError> {
    use cairn_models::claude::api_key::{api_key_launch, prepare_api_key_home};
    match &user.claude_auth {
        Some(crate::credentials::ClaudeAuth::ApiKey(reference)) => {
            let leased = lease_api_key(orch, reference, access)?;
            let home = prepare_api_key_home(orch.credential_store_handle().config_dir())?;
            Ok(ClaudeLaunchCredential {
                secrets: api_key_launch(&leased, &home),
                generation: None,
                config_dir: home,
            })
        }
        Some(crate::credentials::ClaudeAuth::ManagedProfile { account_id }) => {
            let subscriptions = orch.subscriptions();
            let credential = subscriptions.claude_session_credential(orch, account_id, access)?;
            let config_dir = subscriptions
                .claude_home(orch, account_id)
                .ok_or_else(|| format!("Claude profile {account_id} has no home"))?;
            // WHY: Check before launch so an older profile cannot sweep the shared transcript store on the CLI's default schedule.
            if let Err(error) = cairn_models::claude::settings::ensure_cleanup_period(&config_dir) {
                log::warn!("Claude profile {account_id}: {error}");
            }
            Ok(ClaudeLaunchCredential {
                secrets: credential.env,
                generation: Some(credential.generation),
                config_dir,
            })
        }
        None => Err(NO_CLAUDE_CREDENTIAL.into()),
    }
}

fn lease_api_key(
    orch: &Orchestrator,
    reference: &SecretRef,
    access: CredentialAccess,
) -> Result<String, LoginError> {
    use crate::security::broker::{backend, CredentialSource};

    let provider = ApiProvider::Anthropic;
    let key = orch
        .resolve_provider_api_key_with_access(provider, reference, "claude session launch", access)
        .map_err(|error| {
            let reason = format!("The selected Anthropic API key could not be opened: {error}");
            match error {
                LoginError::Unavailable(_) => LoginError::Unavailable(reason),
                LoginError::Other(_) => LoginError::Other(reason),
            }
        })?;
    let lease = || {
        backend::agent_credential(
            provider.as_str(),
            reference.as_str(),
            backend::CLAUDE_ROLE,
            key.expose(),
        )
    };
    let leased = lease()?;
    if leased == key.expose() {
        return Ok(leased);
    }
    // WHY: a slot keeps its reference when its key is replaced, so a live lease can still hold the old key.
    crate::security::lease::leases().revoke_source(&CredentialSource::ModelBackend {
        provider: provider.as_str().to_string(),
        account_id: reference.as_str().to_string(),
    });
    Ok(lease()?)
}

// WHY: The host can decline digest recovery; the diagnostic must not promise it.
fn session_unresolvable_message(predates_api_key_home: bool) -> &'static str {
    if predates_api_key_home {
        "The provider could not resolve this session's conversation handle, so the resume produced no output. Cairn's own transcript is intact. API-key Claude sessions now keep their conversations in Cairn's own Claude directory instead of ~/.claude, so a conversation started before that change can't be resumed by the provider."
    } else {
        "The provider could not resolve this session's conversation handle, so the resume produced no output. Cairn's own transcript is intact."
    }
}

#[doc(hidden)]
pub fn claude_launch_env(run_id: &str, user: &RuntimeIdentity) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("CAIRN_RUN_ID".to_string(), run_id.to_string()),
        ("GIT_AUTHOR_NAME".to_string(), user.name.clone()),
        ("GIT_AUTHOR_EMAIL".to_string(), user.email.clone()),
        ("GIT_COMMITTER_NAME".to_string(), user.name.clone()),
        ("GIT_COMMITTER_EMAIL".to_string(), user.email.clone()),
    ])
}

// WHY: Arbitrary error prose does not prove a retryable refusal; require a terminal HTTP 429 first.
#[doc(hidden)]
pub fn parse_claude_reset_boundary(text: &str, now: i64) -> Option<i64> {
    let clause = [
        "You've hit your session limit",
        "You've hit your usage limit",
        "You've hit your weekly limit",
    ]
    .into_iter()
    .find_map(|prefix| text.trim().strip_prefix(prefix))?
    .trim()
    .strip_prefix('·')?
    .trim()
    .strip_prefix("resets ")?;
    let (clock, zone) = match clause.split_once(" (") {
        Some((clock, zone)) => (clock, Some(zone.strip_suffix(')')?)),
        None => (clause, None),
    };
    let (digits, meridiem) = if let Some(clock) = clock.strip_suffix("am") {
        (clock, Some(false))
    } else if let Some(clock) = clock.strip_suffix("pm") {
        (clock, Some(true))
    } else {
        (clock, None)
    };
    let (hour, minute) = match digits.split_once(':') {
        Some((hour, minute)) if minute.len() == 2 => (hour, minute),
        None if meridiem.is_some() => (digits, "00"),
        _ => return None,
    };
    if hour.is_empty()
        || hour.len() > 2
        || !hour
            .bytes()
            .chain(minute.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut hour: u32 = hour.parse().ok()?;
    let minute: u32 = minute.parse().ok()?;
    if let Some(pm) = meridiem {
        if !(1..=12).contains(&hour) {
            return None;
        }
        hour = hour % 12 + if pm { 12 } else { 0 };
    }
    let time = chrono::NaiveTime::from_hms_opt(hour, minute, 0)?;
    match zone {
        Some(zone) => next_reset_in_zone(time, now, zone.parse::<chrono_tz::Tz>().ok()?),
        None => next_reset_in_zone(time, now, chrono::Local),
    }
}

fn next_reset_in_zone<T: chrono::TimeZone>(
    time: chrono::NaiveTime,
    now: i64,
    zone: T,
) -> Option<i64> {
    use chrono::TimeZone;
    let today = chrono::Utc
        .timestamp_opt(now, 0)
        .single()?
        .with_timezone(&zone)
        .date_naive();
    let latest = now.checked_add(7 * 24 * 60 * 60)?;
    for days in 0..=7 {
        let date = today.checked_add_days(chrono::Days::new(days))?;
        let local = zone.from_local_datetime(&date.and_time(time));
        // WHY: A repeated wall-clock time can name two instants; choose the earliest one still in the future.
        let candidates = match local {
            chrono::LocalResult::Single(value) => vec![value.timestamp()],
            chrono::LocalResult::Ambiguous(a, b) => vec![a.timestamp(), b.timestamp()],
            chrono::LocalResult::None => return None,
        };
        if let Some(at) = candidates
            .into_iter()
            .filter(|at| *at > now && *at <= latest)
            .min()
        {
            return Some(at);
        }
    }
    None
}

fn account_hold_kind(depletion: ProviderDepletion) -> Option<AccountHoldKind> {
    match depletion {
        ProviderDepletion::RollingWindow { .. } => None,
        ProviderDepletion::Credits => Some(AccountHoldKind::Credits),
        ProviderDepletion::TermsAcceptance => Some(AccountHoldKind::TermsAcceptance),
    }
}

fn signed_in_as(orch: &Orchestrator, account_id: &str) -> String {
    orch.provider_metadata()
        .ok()
        .flatten()
        .and_then(|metadata| {
            let account = metadata.accounts.iter().find(|a| a.id == account_id)?;
            Some(account.email.as_ref().unwrap_or(&account.label).clone())
        })
        .unwrap_or_else(|| account_id.to_string())
}

const TERMS_REFUSAL_UNSEEN: &str = "Anthropic's updated Consumer Terms and Privacy Policy must be accepted in claude.ai before this account can be used.";

fn hold_claude_provider_limit(
    host: &ClaudeReaderHost,
    report: ProviderLimitReport<'_>,
) -> Result<bool, String> {
    use crate::orchestrator::wakes::yield_and_arm_provider_limit_hold;
    use cairn_attention::wakes::provider_limits::{
        ProviderLimitObservation, RESUME_GATE_TOOL_IN_FLIGHT,
    };
    let ProviderLimitReport {
        result_text: text,
        depletion,
        block_recorded,
        blocking_reset,
        tool_in_flight,
        now,
    } = report;
    let parsed = text.and_then(|text| parse_claude_reset_boundary(text, now));
    let (reset, source) = if let Some(reset) = blocking_reset {
        (Some(reset), "rate_limit_event")
    } else if let Some(reset) = parsed {
        (Some(reset), "result_text")
    } else {
        (None, "unknown")
    };
    let credits = matches!(depletion, ProviderDepletion::Credits);
    let hold_kind = account_hold_kind(depletion);
    let rotation = rotate_depleted_account(
        &host.orch,
        &host.run_db,
        &host.run_id,
        host.session_id.as_deref(),
        match depletion {
            ProviderDepletion::RollingWindow { .. } => {
                ProviderDepletion::RollingWindow { resets_at: reset }
            }
            held => held,
        },
        text,
        block_recorded,
    );
    let quarantined = rotation.is_some();
    let switched = rotation
        .as_ref()
        .is_some_and(|rotation| rotation.replacement.is_some());
    let (mut reset, source) = if switched {
        (Some(now), "account_switch")
    } else if credits {
        (None, "credits_depleted")
    } else if hold_kind.is_some() {
        (None, "unknown")
    } else {
        (reset, source)
    };
    let mut boundary_account: Option<String> = None;
    if let Some(rotation) = rotation
        .as_ref()
        .filter(|rotation| rotation.replacement.is_none() && !rotation.explicitly_pinned)
    {
        if let crate::credentials::RoutedAvailability::At(at, account) =
            host.orch.routed_availability(
                RoutedProvider::Claude,
                rotation.target.project_id.as_deref(),
                rotation.explicit_policy.as_deref(),
                rotation.target.model.as_deref(),
                now,
            )
        {
            if account != rotation.target.account_id {
                reset = Some(at);
                boundary_account = Some(account);
            }
        }
    }
    let db = host.run_db.clone();
    let run = host.run_id.clone();
    let (job_id, turn_id, pinned_account) = run_backend_db(CLAUDE_BACKEND_NAME, async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.job_id, t.id, s.account_id FROM runs r
                 JOIN turns t ON t.run_id = r.id
                 LEFT JOIN sessions s ON s.id = r.session_id
                 WHERE r.id = ?1 ORDER BY t.sequence DESC LIMIT 1",
                        (run.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::internal("provider hold has no owning turn"))?;
                Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?))
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    // WHY: Failover may already have moved the pin; attribute the hold to the refused account.
    let account_id = rotation
        .as_ref()
        .map(|rotation| rotation.target.account_id.clone())
        .or_else(|| host.orch.process_state.get_account_id(&host.run_id))
        .or(pinned_account);
    let observation = ProviderLimitObservation {
        job_id,
        run_id: host.run_id.clone(),
        turn_id: turn_id.clone(),
        backend: "claude".to_string(),
        account_id,
        retry_not_before: reset,
        boundary_source: source.to_string(),
        observed_text: text.map(str::to_string),
        resume_gate: tool_in_flight.then_some(RESUME_GATE_TOOL_IN_FLIGHT),
        boundary_account_id: boundary_account,
        now,
    };
    let db = host.run_db.clone();
    let emitter = host.orch.services.emitter.clone();
    run_backend_db(CLAUDE_BACKEND_NAME, async move {
        yield_and_arm_provider_limit_hold(&db, observation).await?;
        let change = cairn_db::changes::turn_db_change_for_id(&db, &turn_id, "update").await;
        let _ = emitter.emit("db-change", change);
        Ok::<_, String>(())
    })?;
    crate::orchestrator::lifecycle::warm_provider_held_run(&host.orch, &host.run_id);
    // WHY: A warm process retains the exhausted account's credentials.
    if switched
        && matches!(
            host.orch.process_state.get_occupancy(&host.run_id),
            Some(crate::agent_process::process::RunOccupancy::Idle)
        )
    {
        crate::orchestrator::lifecycle::release_and_stop_process(&host.orch, &host.run_id);
    }
    Ok(quarantined)
}

fn stored_run_is_active(run_status: Option<&str>) -> bool {
    run_status
        .and_then(|status| status.parse::<RunStatus>().ok())
        .is_some_and(|status| status.is_active())
}

#[doc(hidden)]
pub fn should_finalize_task_run_on_terminal_tool_eof(
    terminal_tool_called: bool,
    run_status: Option<&str>,
    is_task_spawned: bool,
) -> bool {
    terminal_tool_called && stored_run_is_active(run_status) && is_task_spawned
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum EofVerdict {
    Exited,
    Crashed,
    AlreadyTerminal,
}

#[doc(hidden)]
pub fn classify_eof(
    was_warm: bool,
    saw_terminal_result: bool,
    saw_blocking_rate_limit: bool,
    run_status: Option<&str>,
    terminal_tool_called: bool,
    is_task_spawned: bool,
) -> EofVerdict {
    if was_warm || (saw_terminal_result && !saw_blocking_rate_limit) {
        return EofVerdict::Exited;
    }
    if should_finalize_task_run_on_terminal_tool_eof(
        terminal_tool_called,
        run_status,
        is_task_spawned,
    ) {
        return EofVerdict::Exited;
    }
    // WHY: Treating EOF without a result as completion would advance downstream work on an unfinished turn.
    if stored_run_is_active(run_status) {
        return EofVerdict::Crashed;
    }
    EofVerdict::AlreadyTerminal
}

#[derive(Debug)]
struct RateLimitRetryTarget {
    session_id: String,
    project_id: Option<String>,
    account_id: String,
    model: Option<String>,
}

fn rate_limit_retry_target(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
) -> Result<Option<RateLimitRetryTarget>, String> {
    let db = db.clone();
    let run = run_id.to_string();
    let session = session_id.map(str::to_string);
    let row = run_backend_db(CLAUDE_BACKEND_NAME, async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT s.id, COALESCE(r.project_id, i.project_id),
                        COALESCE(r.account_id, s.account_id), j.model
                   FROM runs r
                   JOIN jobs j ON j.id = r.job_id
                   LEFT JOIN issues i ON i.id = r.issue_id
                   JOIN sessions s ON s.id = COALESCE(?2, j.current_session_id)
                  WHERE r.id = ?1
                  LIMIT 1",
                        (run.as_str(), session.as_deref()),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                )))
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    let Some((session_id, project_id, launch_account_id, model)) = row else {
        return Ok(None);
    };
    let Some(account_id) = orch
        .process_state
        .get_account_id(run_id)
        .or(launch_account_id)
    else {
        return Ok(None);
    };
    Ok(Some(RateLimitRetryTarget {
        session_id,
        project_id,
        account_id,
        model,
    }))
}

struct AccountRotation {
    target: RateLimitRetryTarget,
    replacement: Option<String>,
    explicitly_pinned: bool,
    explicit_policy: Option<String>,
}

// WHY: Persist health before repinning so replacement routing cannot select the refused account again.
fn rotate_depleted_account(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    depletion: ProviderDepletion,
    observed_text: Option<&str>,
    health_recorded: bool,
) -> Option<AccountRotation> {
    let Ok(Some(target)) = rate_limit_retry_target(orch, run_db, run_id, session_id) else {
        return None;
    };
    let persisted = match depletion {
        ProviderDepletion::Credits => orch
            .record_account_hold(
                &target.account_id,
                AccountHoldKind::Credits,
                "credits_required".to_string(),
            )
            .map(|_| ()),
        ProviderDepletion::TermsAcceptance => orch
            .record_account_hold(
                &target.account_id,
                AccountHoldKind::TermsAcceptance,
                observed_text
                    .and_then(terms_acceptance_refusal)
                    .unwrap_or(TERMS_REFUSAL_UNSEEN)
                    .to_string(),
            )
            .map(|_| ()),
        ProviderDepletion::RollingWindow { .. } if health_recorded => Ok(()),
        ProviderDepletion::RollingWindow { resets_at } => orch
            .record_account_health(
                &target.account_id,
                Vec::new(),
                Some(match resets_at {
                    Some(at) => AccountBlock::Declared(at),
                    None => AccountBlock::Reprobe(
                        chrono::Utc::now().timestamp()
                            + TERMINAL_429_REPROBE_AFTER.as_secs() as i64,
                    ),
                }),
            )
            .map(|_| ()),
    };
    if let Err(error) = persisted {
        log::warn!("Failed to persist Claude account depletion: {error}");
        return None;
    }

    let snapshot_override = crate::orchestrator::session::snapshot_account_override(orch, run_id)
        .ok()
        .flatten();
    let policy = crate::orchestrator::session::AccountPolicy::resolve(
        orch,
        RoutedProvider::Claude,
        target.project_id.as_deref(),
        snapshot_override.as_deref(),
    );
    let explicit_policy = policy.explicit_id();
    let explicitly_pinned = explicit_policy == Some(target.account_id.as_str());
    let replacement = (!explicitly_pinned)
        .then(|| {
            orch.select_routed_identity(
                RoutedProvider::Claude,
                target.project_id.as_deref(),
                explicit_policy,
                Some(&target.account_id),
                target.model.as_deref(),
            )
        })
        .flatten();
    let replacement = if let Some((replacement_id, _)) = replacement {
        let repinned = cairn_core_base::storage::run_db_blocking({
            let db = run_db.clone();
            let session_id = target.session_id.clone();
            let expected_id = target.account_id.clone();
            let replacement_id = replacement_id.clone();
            move || async move {
                crate::sessions::queries::compare_and_set_account_id(
                    &db,
                    &session_id,
                    &expected_id,
                    &replacement_id,
                )
                .await
            }
        });
        match repinned {
            Ok(true) => Some(replacement_id),
            Ok(false) => cairn_core_base::storage::run_db_blocking({
                let db = run_db.clone();
                let session_id = target.session_id.clone();
                move || async move { crate::sessions::queries::get(&db, &session_id).await }
            })
            .ok()
            .and_then(|session| session.account_id),
            Err(error) => {
                log::warn!("Failed to atomically repin depleted Claude account: {error}");
                return None;
            }
        }
    } else {
        None
    };
    let explicit_policy = explicit_policy.map(str::to_string);
    Some(AccountRotation {
        target,
        replacement,
        explicitly_pinned,
        explicit_policy,
    })
}

fn run_job_execution(db: &Arc<LocalDb>, run_id: &str) -> (Option<String>, Option<String>) {
    let db = db.clone();
    let run_id = run_id.to_string();
    run_backend_db(CLAUDE_BACKEND_NAME, async move {
        db.read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT jobs.id, jobs.execution_id
                         FROM runs INNER JOIN jobs ON jobs.id = runs.job_id
                         WHERE runs.id = ?1",
                        params![run_id.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok::<_, DbError>((row.opt_text(0)?, row.opt_text(1)?)))
                    .transpose()
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .ok()
    .flatten()
    .unwrap_or((None, None))
}

fn hook_settings_file(mcp_callback_port: u16) -> cairn_models::interface::session::PlacedFile {
    // WHY: A development instance must not place launch hooks in the production Cairn home.
    let cairn_dir = cairn_common::paths::cairn_home();

    let hook_command = format!(
        "curl -sf -X POST http://127.0.0.1:{}/api/hooks -H 'Content-Type: application/json' -d @- 2>/dev/null || true",
        mcp_callback_port
    );

    let hook_entry = serde_json::json!([{
        "hooks": [{
            "type": "command",
            "command": hook_command
        }]
    }]);

    let settings = serde_json::json!({
        "hooks": {
            "PostToolUse": hook_entry,
            "PostToolUseFailure": hook_entry,
            "UserPromptSubmit": hook_entry,
        }
    });

    cairn_models::interface::session::PlacedFile {
        dir: cairn_dir.to_string_lossy().into_owned(),
        name: "hook-settings.json".to_string(),
        contents: serde_json::to_string_pretty(&settings).expect("a JSON value always serializes"),
    }
}

pub struct ClaudeBackend;

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ClaudeOpenConfig {
    #[doc(hidden)]
    pub run_id: String,
    #[doc(hidden)]
    pub working_dir: String,
    #[doc(hidden)]
    pub session_start: crate::backends::SessionStart,
    #[doc(hidden)]
    pub model: Option<crate::models::Model>,
    #[doc(hidden)]
    pub reasoning_effort: Option<String>,
    #[doc(hidden)]
    pub max_thinking_tokens: Option<i32>,
    #[doc(hidden)]
    pub permissions: super::AgentPermissions,
    #[doc(hidden)]
    pub output_schema: Option<serde_json::Value>,
    #[doc(hidden)]
    pub mcp: cairn_models::session::mcp::McpServer,
    #[doc(hidden)]
    pub mcp_bearer: Option<crate::callback::run_bearer::RunBearer>,
    #[doc(hidden)]
    pub identity: Option<RuntimeIdentity>,
    #[doc(hidden)]
    pub credential_access: CredentialAccess,
    #[doc(hidden)]
    pub one_shot_prompt: Option<String>,
    #[doc(hidden)]
    pub prompt_profile: crate::system_prompt::PromptProfile,
    #[doc(hidden)]
    pub system_prompt_content: Option<String>,
    #[doc(hidden)]
    pub system_prompt_dynamic_tail: Option<String>,
    #[doc(hidden)]
    pub project_preferences: Option<String>,
    #[doc(hidden)]
    pub project_instructions: Option<String>,
}

impl ClaudeOpenConfig {
    fn of(config: &SessionConfig) -> Self {
        Self {
            run_id: config.run_id.clone(),
            working_dir: config.working_dir.clone(),
            session_start: config.session_start.clone(),
            model: config.model.clone(),
            reasoning_effort: config.reasoning_effort.clone(),
            max_thinking_tokens: config.max_thinking_tokens,
            permissions: config.permissions.clone(),
            output_schema: config.output_schema.clone(),
            mcp: config.mcp.clone(),
            mcp_bearer: config.mcp_bearer.clone(),
            identity: config.identity.clone(),
            credential_access: config.credential_access,
            one_shot_prompt: (!config.bidirectional).then(|| config.prompt.clone()),
            prompt_profile: config.prompt_profile,
            system_prompt_content: config.system_prompt_content.clone(),
            system_prompt_dynamic_tail: config.system_prompt_dynamic_tail.clone(),
            project_preferences: config.project_preferences.clone(),
            project_instructions: config.project_instructions.clone(),
        }
    }

    #[doc(hidden)]
    pub fn prompt_segments(&self) -> Vec<crate::orchestrator::session::PromptSegment> {
        let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
        assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(self.prompt_profile),
            workspace_instructions.as_deref(),
            self.project_preferences.as_deref(),
            self.project_instructions.as_deref(),
            self.system_prompt_content.as_deref(),
            self.system_prompt_dynamic_tail.as_deref(),
        )
    }
}

pub(crate) struct OpenedClaude {
    pub(crate) launched: cairn_models::interface::session::LaunchedSession,
    pub(crate) prompt_segments: Vec<crate::orchestrator::session::PromptSegment>,
    effective_model: Option<String>,
    credential_generation: Option<u64>,
    resume_predates_api_key_home: bool,
}

#[derive(Debug)]
pub(crate) enum OpenFailure {
    Spawn(String),
    Refused(String),
}

impl std::fmt::Display for OpenFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Spawn(reason) => {
                write!(f, "{}", SessionError::Spawn(reason.clone()))
            }
            Self::Refused(reason) => f.write_str(reason),
        }
    }
}

impl From<String> for OpenFailure {
    fn from(reason: String) -> Self {
        Self::Refused(reason)
    }
}

pub(crate) fn open_claude(
    orch: &Orchestrator,
    open: &ClaudeOpenConfig,
    prompt_segments: Vec<crate::orchestrator::session::PromptSegment>,
    start_time: std::time::Instant,
) -> Result<OpenedClaude, OpenFailure> {
    let session_id = Some(open.session_start.session_id().to_string());
    let effective_model = open.model.as_ref().map(|m| m.as_str().to_string());
    let start_folder = cairn_common::agent_start::ready()?;
    let system_prompt = system_prompt_placement(
        std::path::Path::new(&open.working_dir),
        &open.run_id,
        flatten_prompt_segments(&prompt_segments),
    );

    let mcp_bearer = open
        .mcp_bearer
        .as_ref()
        .ok_or_else(|| format!("run {} has no MCP bearer to attach Cairn with", open.run_id))?;
    let mcp_credential = crate::callback::run_bearer::mcp_credential_env(&open.mcp, mcp_bearer)?;

    let identity = match &open.identity {
        Some(identity) => Some(identity.clone()),
        None => orch
            .provider_metadata()?
            .map(|metadata| metadata.resolve(None, None)),
    };

    let managed_account = identity.as_ref().and_then(|user| match &user.claude_auth {
        Some(crate::credentials::ClaudeAuth::ManagedProfile { account_id }) => {
            Some(account_id.clone())
        }
        _ => None,
    });

    let user = identity.ok_or_else(|| NO_CLAUDE_CREDENTIAL.to_string())?;
    let on_api_key = matches!(
        user.claude_auth,
        Some(crate::credentials::ClaudeAuth::ApiKey(_))
    );
    let mut secrets = match mcp_credential {
        Some((var, value)) => {
            log::info!("Using {} for run {}", var, open.run_id);
            SecretEnv::new().with(var, value)
        }
        None => SecretEnv::new(),
    };
    let ClaudeLaunchCredential {
        secrets: credential,
        generation: credential_generation,
        config_dir: claude_config_dir,
    } = claude_launch_credential(orch, &user, open.credential_access).map_err(|error| {
        if matches!(error, LoginError::Unavailable(_)) {
            orch.start_attempts.login_was_unavailable(&open.run_id);
        }
        error.to_string()
    })?;
    secrets.extend(credential);

    log::info!(
        "Injected user identity into session: {} <{}>",
        user.name,
        user.email
    );

    let spec = SessionSpec {
        start: open.session_start.clone(),
        model: open.model.as_ref().map(|model| model.to_string()),
        effort: open
            .reasoning_effort
            .clone()
            .or_else(|| open.max_thinking_tokens.map(|_| "high".to_string())),
        approval: super::approval_mode(open.permissions.fence),
        output_schema: open.output_schema.clone(),
        cwd: start_folder.clone(),
        env: claude_launch_env(&open.run_id, &user),
        mcp: Some(super::cairn_servers(&open.mcp)),
        secrets,
        account_id: managed_account,
        provider: ProviderSpec::Claude(ClaudeSpec {
            system_prompt,
            hook_settings: Some(hook_settings_file(orch.mcp_callback_port)),
            mode: match &open.one_shot_prompt {
                None => ClaudeMode::Interactive,
                Some(prompt) => ClaudeMode::OneShot {
                    prompt: prompt.clone(),
                },
            },
        }),
    };

    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("claude_args_ready").elapsed(start_time);
    event.run_id = Some(&open.run_id);
    event.session_id = session_id.as_deref();
    event.emit();

    // WHY: Repair an invalid persisted prompt before the CLI opens the transcript; otherwise every resume can repeat the provider's rejection.
    let mut resume_predates_api_key_home = false;
    if let Some(backend_id) = open.session_start.replayed_backend_id() {
        let repair_started = std::time::Instant::now();
        let repair = super::claude_transcript::repair_before_resume(
            &claude_config_dir,
            std::path::Path::new(&start_folder),
            backend_id,
        );
        resume_predates_api_key_home = on_api_key && !repair.transcript_found;
        let mut event = crate::resume_timing::ResumeTimingEvent::new("claude_transcript_repair")
            .elapsed(repair_started);
        event.run_id = Some(&open.run_id);
        event.session_id = session_id.as_deref();
        event.mode = Some(if repair.used_full_scan {
            "full"
        } else {
            "incremental"
        });
        event.count = Some(repair.lines_parsed);
        event.bytes = Some(repair.bytes_read.min(usize::MAX as u64) as usize);
        event.emit();
    }

    orch.collect_warm_if_needed();
    let spawn_started = std::time::Instant::now();

    let runtime = orch.models_runtime();
    crate::orchestrator::models::resolve_managed_cli(
        orch,
        runtime.host.as_ref(),
        cairn_models::interface::session::Cli::Claude,
        &open.run_id,
        session_id.as_deref(),
    )?;
    let root = orch.run_bearers.pending_root(
        &open.mcp,
        crate::callback::run_bearer::BearerScope::Run(open.run_id.clone()),
    );
    let launched =
        runtime
            .claude
            .open(runtime.host.as_ref(), spec)
            .map_err(|error| match error {
                SessionError::Spawn(reason) => {
                    log::debug!("ClaudeBackend: spawn failed: {}", reason);
                    OpenFailure::Spawn(reason)
                }
                other => OpenFailure::Refused(other.to_string()),
            })?;
    orch.run_bearers.record_root(
        root,
        launched
            .process
            .lock()
            .ok()
            .and_then(|child| child.as_ref().map(|child| child.id())),
    );
    let mut event = crate::resume_timing::ResumeTimingEvent::new("claude_process_spawned")
        .elapsed(spawn_started);
    event.run_id = Some(&open.run_id);
    event.session_id = session_id.as_deref();
    event.emit();
    Ok(OpenedClaude {
        launched,
        prompt_segments,
        effective_model,
        credential_generation,
        resume_predates_api_key_home,
    })
}

fn start_fresh(
    orch: &Orchestrator,
    config: &SessionConfig,
    run_db: Arc<LocalDb>,
    first_input: &crate::agent_process::stdin::MessageContent,
    start_time: std::time::Instant,
) -> Result<(), String> {
    let session_id = Some(config.session_start.session_id().to_string());
    let open = ClaudeOpenConfig::of(config);
    let prompt_segments = open.prompt_segments();
    persist_system_prompt_event(
        orch,
        &config.run_id,
        session_id.as_deref(),
        "claude",
        &prompt_segments,
    );
    orch.start_attempts.handshake_began(&config.run_id);
    if !config.bidirectional {
        orch.start_attempts.delivering_input(&config.run_id);
    }
    let opened = open_claude(orch, &open, prompt_segments, start_time).map_err(|failure| {
        if let OpenFailure::Spawn(reason) = &failure {
            insert_error_event(
                orch,
                &config.run_id,
                session_id.as_deref(),
                &format!("Failed to start Claude: {}", reason),
            );
        }
        failure.to_string()
    })?;
    attach_claude(orch, config, opened, run_db, first_input, start_time)
}

fn attach_claude(
    orch: &Orchestrator,
    config: &SessionConfig,
    opened: OpenedClaude,
    run_db: Arc<LocalDb>,
    first_input: &crate::agent_process::stdin::MessageContent,
    start_time: std::time::Instant,
) -> Result<(), String> {
    let session_id = Some(config.session_start.session_id().to_string());
    let OpenedClaude {
        launched,
        prompt_segments: _,
        effective_model,
        credential_generation,
        resume_predates_api_key_home,
    } = opened;
    let bidirectional = config.bidirectional;

    if let Err(e) = transition_run_to_live(CLAUDE_BACKEND_NAME, orch, &run_db, &config.run_id) {
        log::warn!("Failed to transition run to running: {}", e);
    }

    let SessionEvents::ClaudeStream { stdout, stderr } = launched.events else {
        return Err("the Claude CLI opened a session with no stream-json output".to_string());
    };
    let confirm_backend_id_after_init = should_confirm_backend_id_after_init(&config.session_start);

    // WHY: The reader must see a typed refusal emitted on stderr before it classifies stdout EOF.
    let stderr_watch = stderr.map(StderrWatch::spawn);

    let control = Arc::new(Mutex::new(Some(launched.control)));

    let process_job_id: Option<String> = run_job_id(CLAUDE_BACKEND_NAME, &run_db, &config.run_id);

    {
        let mut active_process = crate::agent_process::process::ActiveProcess::new(
            launched.process,
            control.clone(),
            session_id.clone(),
            process_job_id,
        );
        active_process.model = effective_model.clone();
        active_process.account_id = config.account_id.clone();
        record_run_account(
            CLAUDE_BACKEND_NAME,
            &run_db,
            &config.run_id,
            config.account_id.as_deref(),
        );
        let fed_account = launched.facts.account_id.clone();
        active_process.facts = Some(launched.facts);
        // WHY: A process without live stdin cannot receive a renewed credential.
        active_process.credential_feed = credential_generation
            .filter(|_| bidirectional)
            .zip(fed_account)
            .map(|(generation, account)| {
                orch.claude_feeds().register(
                    config.run_id.clone(),
                    account,
                    generation,
                    control.clone(),
                )
            });
        orch.process_state
            .register_process(config.run_id.clone(), active_process)?;
    }

    if bidirectional {
        let mut guard = control.lock().map_err(|e| e.to_string())?;
        if let Some(control) = guard.as_mut() {
            orch.start_attempts.delivering_input(&config.run_id);
            let opened = control.open_turn(first_input, config.opening_author);
            orch.start_attempts.input_answered(&config.run_id, opened)?;
            super::rewind_checkpoint::bind_delivered_turn(
                &run_db,
                &config.run_id,
                None,
                control.delivery_receipt(),
            );
            let mut event =
                crate::resume_timing::ResumeTimingEvent::new("claude_initial_stdin_written")
                    .elapsed(start_time);
            event.run_id = Some(&config.run_id);
            event.session_id = session_id.as_deref();
            event.emit();
            log::info!(
                "Sent initial prompt via stdin ({} chars)",
                first_input.text.len()
            );
        }
    }

    let run_id = config.run_id.clone();
    let orch = orch.clone();
    let emitter = orch.services.emitter.clone();

    let thread_session_id = session_id.clone();

    // WHY: Set this before the reader starts or start returns, so boot-ramp promotion
    // waits for reader output rather than registration alone.
    crate::execution::jobs::spawn_reports_first_output(&orch, &run_id);

    thread::spawn(move || {
        ClaudeBackend::reader_thread(
            &orch,
            &emitter,
            &run_id,
            thread_session_id,
            effective_model,
            confirm_backend_id_after_init,
            resume_predates_api_key_home,
            stdout,
            stderr_watch,
            run_db,
        );
    });

    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("claude_reader_started").elapsed(start_time);
    event.run_id = Some(&config.run_id);
    event.session_id = session_id.as_deref();
    event.emit();
    Ok(())
}

#[doc(hidden)]
pub fn should_confirm_backend_id_after_init(session_start: &crate::backends::SessionStart) -> bool {
    matches!(
        session_start,
        crate::backends::SessionStart::New { .. }
            | crate::backends::SessionStart::Rewind { .. }
            | crate::backends::SessionStart::Fork { .. }
    )
}

impl AgentBackend for ClaudeBackend {
    fn name(&self) -> &str {
        "Claude"
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::window_share_delivery_bytes(context_window_tokens)
    }

    fn is_available(&self) -> Result<(), String> {
        cairn_models::managed::claude::CLAUDE
            .host_supported()
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    // WHY: a contained cell has no host route by design; its CLI reaches the provider through the loopback relay.
    fn launch_needs_host_network(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _model: Option<&str>,
    ) -> bool {
        !cairn_models::managed::claude::contained_mode()
    }

    fn serves(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Vec<cairn_models::types::catalog::ServedVerb> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        ServedVerb::conversation(Wire::ClaudeStreamJson)
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err("Claude discovery requires the configured accounts".to_string())
    }

    fn option_descriptors(&self) -> Vec<ProviderOptionDescriptor> {
        vec![ProviderOptionDescriptor {
            key: ProviderOptionKey::ReasoningEffort,
            label: "Effort".to_string(),
            kind: OptionKind::Enum,
            choices: cairn_models::types::catalog::CLAUDE_EFFORT
                .levels
                .iter()
                .copied()
                .map(|value| OptionChoice {
                    value: value.to_string(),
                    label: value.to_string(),
                })
                .collect(),
            default: None,
        }]
    }

    fn native_tools_removed(&self) -> Result<(), String> {
        Ok(())
    }

    fn start_session(
        &self,
        mut config: SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        let start_time = std::time::Instant::now();
        let session_id = Some(config.session_start.session_id().to_string());
        let mut event = crate::resume_timing::ResumeTimingEvent::new("claude_prepare_start");
        event.run_id = Some(&config.run_id);
        event.session_id = session_id.as_deref();
        event.mode = Some(if config.session_start.replayed_backend_id().is_some() {
            "resume"
        } else {
            "new"
        });
        event.bytes = Some(config.prompt.len());
        event.emit();

        let run_db = resolve_run_db(CLAUDE_BACKEND_NAME, orch, &config.run_id)?;

        if let Some(held) =
            crate::execution::jobs::replacement::held_start_for_run(&run_db, &config.run_id)?
        {
            if !matches!(
                config.session_start,
                crate::backends::SessionStart::New { .. }
            ) {
                return Err(
                    "a held replacement's fallback must be a fresh conversation, never a resume of the uncut one"
                        .to_string(),
                );
            }
            let successor = config.session_start.session_id().to_string();
            let model = config
                .model
                .as_ref()
                .map(|model| model.as_str().to_string());
            match super::claude_held::launch(
                &held,
                &config.run_id,
                &config.message_content,
                config.opening_author,
            ) {
                super::claude_held::HeldLaunch::Adopt(opened, first_input) => {
                    persist_system_prompt_event(
                        orch,
                        &config.run_id,
                        session_id.as_deref(),
                        "claude",
                        &opened.prompt_segments,
                    );
                    crate::execution::jobs::replacement::record_held_start(
                        orch,
                        &held,
                        &config.run_id,
                        &successor,
                        model.as_deref(),
                        true,
                    )?;
                    return attach_claude(orch, &config, opened, run_db, &first_input, start_time);
                }
                super::claude_held::HeldLaunch::Fallback(first_input) => {
                    log::warn!(
                        "replacement {} for run {}: its prepared Claude process is gone; starting from the recorded safe prefix",
                        held.operation_id,
                        config.run_id
                    );
                    crate::execution::jobs::replacement::record_held_start(
                        orch,
                        &held,
                        &config.run_id,
                        &successor,
                        model.as_deref(),
                        false,
                    )?;
                    config.opening_author = cairn_models::interface::session::InputAuthor::Cairn;
                    return start_fresh(orch, &config, run_db, &first_input, start_time);
                }
            }
        }
        start_fresh(orch, &config, run_db, &config.message_content, start_time)
    }

    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<(), String> {
        use cairn_models::interface::session::Cli;
        let selection = select_routed_serving_identity(
            orch,
            RoutedProvider::Claude,
            project_id,
            None,
            SelectionMode::Probe,
        )?;
        orch.models_runtime()
            .host
            .resolve_cli(Cli::Claude)
            .map_err(String::from)?;
        if let Some(crate::credentials::ClaudeAuth::ManagedProfile { account_id }) =
            &selection.identity.claude_auth
        {
            if !orch.subscriptions().claude_home_signed_in(orch, account_id) {
                return Err("The Claude account Cairn would use is not signed in. Re-authenticate it in Settings → Providers.".to_string());
            }
        }
        Ok(())
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        select_routed_serving_identity(
            orch,
            RoutedProvider::Claude,
            project_id,
            Some(model),
            SelectionMode::Probe,
        )
        .map(|_| ())
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        if request.messages.is_empty() {
            return Err(CompletionError::InvalidRequest(
                "at least one message is required".to_string(),
            )
            .into());
        }
        // WHY: Usage alone does not reveal a terms refusal. Each retry excludes the newly held account, bounding the loop.
        let mut refused: Vec<String> = Vec::new();
        loop {
            let selection = match select_routed_serving_identity(
                orch,
                RoutedProvider::Claude,
                request.project_id.as_deref(),
                Some(&request.model),
                SelectionMode::Serve,
            ) {
                Ok(selection) => selection,
                Err(reason) => {
                    return Err(CompletionFailure {
                        error: CompletionError::Upstream(reason),
                        account_id: refused.pop(),
                    })
                }
            };
            let account_id = selection.account_id.clone();
            let served = serve_one_shot(orch, &request, selection);
            let refusal = match &served {
                Err(CompletionError::Upstream(text)) => {
                    terms_acceptance_refusal(text).map(str::to_string)
                }
                _ => None,
            };
            let (Some(sentence), Some(id)) = (refusal, account_id.clone()) else {
                return served.map_err(CompletionFailure::on_account(account_id));
            };
            let held = !refused.contains(&id)
                && orch
                    .record_account_hold(&id, AccountHoldKind::TermsAcceptance, sentence.clone())
                    .inspect_err(|error| log::warn!("Failed to hold Claude account {id}: {error}"))
                    .is_ok();
            if !held {
                let action =
                    AccountHoldKind::TermsAcceptance.operator_action(&signed_in_as(orch, &id));
                return Err(CompletionFailure {
                    error: CompletionError::Upstream(format!("{sentence} {action}")),
                    account_id: Some(id),
                });
            }
            log::warn!(
                "Claude account {id} refused a response until its owner accepts Anthropic's updated Consumer Terms; it is held out of rotation"
            );
            refused.push(id);
        }
    }

    fn supports_resume(&self) -> bool {
        true
    }

    fn fresh_start_claims_session_id(&self) -> bool {
        true
    }

    fn supports_warm_processes(&self) -> bool {
        true
    }

    fn runtime_launch_capability(
        &self,
        _launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        use crate::backends::{
            RuntimeClass, RuntimeHostKind, RuntimeHostRequirement, RuntimeLane,
            RuntimeLaunchCapability, RuntimeResourceClaim,
        };
        Ok(RuntimeLaunchCapability {
            class: RuntimeClass::DedicatedProcess,
            lane: RuntimeLane::new("claude-cli"),
            host_requirement: RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Runner),
            claim: RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: Some(CLAUDE_PROCESS_RSS_ESTIMATE),
            },
            supports_warm_reuse: true,
        })
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::DedicatedProcess,
            max_concurrency: Some(CLAUDE_CALL_CONCURRENCY),
        }
    }
}

fn serve_one_shot(
    orch: &Orchestrator,
    request: &CompletionRequest,
    selection: crate::orchestrator::session::RoutedSelection,
) -> Result<CompletionOutcome, CompletionError> {
    use super::one_shot::{
        instructions, map_one_shot_error, map_open_error, one_shot_timeout, response_scratch_dir,
    };
    use cairn_models::interface::session::{ApprovalMode, PlacedFile, SessionStart};
    use cairn_models::session::one_shot::await_one_shot;

    let secrets =
        claude_launch_credential(orch, &selection.identity, CredentialAccess::PromptAllowed)
            .map_err(|error| CompletionError::Upstream(error.to_string()))?
            .secrets;
    let metered = matches!(
        selection.identity.claude_auth,
        Some(crate::credentials::ClaudeAuth::ApiKey(_))
    );
    let scratch = response_scratch_dir()?;
    let extras = request.options.clone();
    let spec = SessionSpec {
        start: SessionStart::New {
            session_id: uuid::Uuid::new_v4().to_string(),
        },
        model: Some(request.model.clone()),
        effort: extras
            .reasoning_effort
            .or_else(|| extras.max_thinking_tokens.map(|_| "high".to_string())),
        approval: ApprovalMode::Deny,
        output_schema: request.output_schema.clone(),
        cwd: cairn_common::agent_start::ready().map_err(CompletionError::Upstream)?,
        env: BTreeMap::new(),
        mcp: None,
        secrets,
        account_id: selection.account_id.clone(),
        provider: ProviderSpec::Claude(ClaudeSpec {
            system_prompt: PlacedFile {
                dir: scratch.path(),
                name: "system-prompt.md".to_string(),
                contents: instructions(request),
            },
            hook_settings: None,
            mode: ClaudeMode::OneShot {
                prompt: request.single_prompt(),
            },
        }),
    };
    let started = std::time::Instant::now();
    let runtime = orch.models_runtime();
    let launched = runtime
        .claude
        .open(runtime.host.as_ref(), spec)
        .map_err(map_open_error)?;
    let reply = await_one_shot(launched, one_shot_timeout(request)).map_err(map_one_shot_error)?;
    let latency_ms = started.elapsed().as_millis() as u64;
    drop(scratch);

    let (text, parsed) = if request.output_schema.is_some() {
        let structured = reply.structured.ok_or_else(|| {
            CompletionError::InvalidResponse(
                "Claude returned no structured output for the requested schema".to_string(),
            )
        })?;
        let text = serde_json::to_string(&structured)
            .map_err(|error| CompletionError::InvalidResponse(error.to_string()))?;
        (text, Some(structured))
    } else {
        (reply.text, None)
    };
    Ok(CompletionOutcome {
        text,
        reasoning: None,
        parsed,
        model: request.model.clone(),
        usage: reply
            .usage
            .as_ref()
            .map(cairn_models::usage::metered)
            .unwrap_or_default()
            .with_cost(reply.cost_usd.filter(|_| metered)),
        latency_ms,
        account_id: selection.account_id,
        segment_stats: None,
    })
}

#[doc(hidden)]
pub fn discover_catalog_blocking(
    orch: &Orchestrator,
) -> (
    Vec<DiscoveredModel>,
    Option<cairn_models::discovery::DiscoveryFailure>,
) {
    match usable_claude_credential(orch) {
        Ok(()) => (cairn_models::types::catalog::claude_models(), None),
        Err(error) => (
            Vec::new(),
            Some(cairn_models::discovery::DiscoveryFailure::settled(error)),
        ),
    }
}

fn usable_claude_credential(orch: &Orchestrator) -> Result<(), String> {
    const NO_ACCOUNT: &str =
        "No Claude account is configured. Sign in with a Claude subscription or add an API key.";
    let metadata = orch.provider_metadata()?.ok_or(NO_ACCOUNT)?;
    let accounts: Vec<_> = metadata
        .accounts
        .iter()
        .filter(|account| account.api_provider == ApiProvider::Anthropic)
        .collect();
    if accounts.iter().any(|account| {
        matches!(
            account.auth,
            crate::credentials::ProviderAuth::ApiKey { .. }
        )
    }) {
        return Ok(());
    }
    let profiles: Vec<_> = accounts
        .iter()
        .filter(|account| {
            matches!(
                account.auth,
                crate::credentials::ProviderAuth::ClaudeProfile { .. }
            )
        })
        .collect();
    if profiles.is_empty() {
        return Err(NO_ACCOUNT.to_string());
    }
    let claude = &orch.models_runtime().managed.claude;
    if claude.installed().is_none() {
        return Err(match claude.status() {
            cairn_models::managed::ManagedToolStatus::Failed(refusal) => refusal,
            cairn_models::managed::ManagedToolStatus::Installing { .. } => {
                "Cairn is installing Claude Code; its models appear once the install finishes."
                    .to_string()
            }
            _ => "Claude Code is not installed. Install it in its provider section.".to_string(),
        });
    }
    let signed_in = profiles.iter().any(|account| {
        orch.subscriptions()
            .claude_home_signed_in(orch, &account.id)
    });
    if signed_in {
        Ok(())
    } else {
        Err(
            "No configured Claude profile is signed in. Re-authenticate one to use Claude."
                .to_string(),
        )
    }
}

impl ClaudeBackend {
    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    pub fn reader_thread(
        orch: &Orchestrator,
        emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
        run_id: &str,
        session_id: Option<String>,
        selected_model: Option<String>,
        confirm_backend_id_after_init: bool,
        resume_predates_api_key_home: bool,
        stdout: Box<dyn BufRead + Send>,
        stderr_watch: Option<StderrWatch>,
        run_db: Arc<LocalDb>,
    ) {
        let runtime = launched_claude_runtime(
            orch,
            emitter,
            run_id,
            session_id.clone(),
            run_db.clone(),
            resume_predates_api_key_home,
        );
        ClaudeRuntime::reader_thread(
            &runtime,
            run_id,
            session_id,
            selected_model,
            confirm_backend_id_after_init,
            stdout,
            stderr_watch,
            run_db,
        );
    }
}
struct ClaudeReaderHost {
    transcripts: super::transcript_host::SessionTranscriptHost,
    resume_predates_api_key_home: bool,
}

impl std::ops::Deref for ClaudeReaderHost {
    type Target = super::transcript_host::SessionTranscriptHost;
    fn deref(&self) -> &Self::Target {
        &self.transcripts
    }
}

impl ClaudeHost for ClaudeReaderHost {
    fn transcripts(&self) -> &dyn cairn_session::transcripts::TranscriptHost {
        &self.transcripts
    }
    fn error(&self, message: &str) {
        insert_error_event(
            &self.orch,
            &self.run_id,
            self.session_id.as_deref(),
            message,
        );
    }
    fn stop_process(&self) {
        crate::orchestrator::lifecycle::release_and_stop_process(&self.orch, &self.run_id);
    }
    fn startup_rejected(&self, message: &str) {
        if settle_active_run_as_crashed(
            &self.orch,
            &self.run_id,
            BackendFailure::StartupRejected.exit_reason(),
            message,
        ) {
            self.error(message);
            crate::orchestrator::lifecycle::finalize_run(
                &self.orch,
                &self.run_id,
                RunStatus::Crashed,
            );
        }
    }
    fn first_output(&self) {
        crate::execution::jobs::spawn_produced_first_output(&self.orch, &self.run_id);
    }
    fn initialized(&self) {
        let orch = &self.orch;
        let run_db = self.run_db.clone();
        let run_id = self.run_id.as_str();
        if let Ok(Some(target)) =
            rate_limit_retry_target(orch, &run_db, run_id, self.session_id.as_deref())
        {
            orch.capture_claude_usage_after_launch(target.account_id);
        }
    }
    fn capture_output(&self, structured: serde_json::Value) {
        let orch = &self.orch;
        let run_id = self.run_id.as_str();
        let orch_capture = orch.clone();
        let run_id_capture = run_id.to_string();
        match run_backend_db(CLAUDE_BACKEND_NAME, async move {
            crate::artifacts::writes::capture_call_structured_output(
                &orch_capture,
                &run_id_capture,
                structured,
            )
            .await
        }) {
            Ok(_) => {}
            Err(e) => log::warn!(
                "Failed to capture structured_output for run {}: {}",
                &run_id[..run_id.len().min(8)],
                e
            ),
        }
    }
    fn rate_limit(&self, snapshot: ProviderUsageSnapshot, info: Option<&RateLimitInfo>) -> bool {
        self.orch.store_provider_usage_snapshot(snapshot.clone());
        if info.is_some_and(|info| !info.is_blocking()) {
            return false;
        }
        let Ok(Some(target)) = rate_limit_retry_target(
            &self.orch,
            &self.run_db,
            &self.run_id,
            self.session_id.as_deref(),
        ) else {
            return false;
        };
        let provider_reset = info.and_then(|info| info.resets_at.or(info.overage_resets_at));
        let blocked_until = Some(match provider_reset {
            Some(at) => AccountBlock::Declared(at),
            None => AccountBlock::Reprobe(
                snapshot.captured_at + TERMINAL_429_REPROBE_AFTER.as_secs() as i64,
            ),
        });
        let health_windows = if provider_reset.is_some() {
            snapshot.windows
        } else {
            Vec::new()
        };
        match self
            .orch
            .record_account_health(&target.account_id, health_windows, blocked_until)
        {
            Ok(_) => true,
            Err(error) => {
                log::warn!("Failed to record Claude account block: {error}");
                false
            }
        }
    }
    fn provider_limit_result(&self, report: ProviderLimitReport<'_>) -> bool {
        let tool_in_flight = report.tool_in_flight;
        match hold_claude_provider_limit(self, report) {
            Ok(quarantined) => quarantined,
            Err(error) => {
                crate::orchestrator::lifecycle::interrupt_run_for_provider_depletion(
                    &self.orch,
                    &self.run_id,
                    tool_in_flight,
                );
                self.error(&format!(
                    "Could not persist the provider limit hold: {error}. Work remains unfinished."
                ));
                false
            }
        }
    }
    fn provider_refusal(&self, refusal: &cairn_models::wire::ProviderRefusal) -> bool {
        if was_host_interrupted(&self.orch, &self.run_id) {
            return false;
        }
        let Some(identity) = self
            .orch
            .process_state
            .capture_process_identity(&self.run_id)
        else {
            return false;
        };
        let Some(owner) = self
            .orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
        else {
            return false;
        };
        crate::execution::jobs::handle_provider_refusal(
            &self.orch,
            &self.run_db,
            crate::execution::jobs::RefusedTurn {
                run_id: &self.run_id,
                session_id: self.session_id.as_deref(),
                provider: CLAUDE_BACKEND_NAME,
                owner: &owner,
                refusal,
                // WHY: Claude Code retries a refused request by itself, so a process left alive can
                // still run tools for the turn another provider has taken.
                process: crate::orchestrator::lifecycle::ProcessAfterTurn::Stopped,
            },
        )
    }
    fn context_snapshot(&self, snapshot: ContextTokenState) {
        self.orch.store_context_token_snapshot(snapshot);
    }
    fn native_compaction(&self, compaction: NativeCompaction) {
        let Some(job_id) = run_job_id(CLAUDE_BACKEND_NAME, &self.run_db, &self.run_id) else {
            return;
        };
        crate::execution::jobs::warn_native_thread_compaction(
            &self.orch,
            &self.run_db,
            &job_id,
            self.session_id.as_deref(),
            compaction.trigger.as_deref(),
            compaction.pre_tokens,
        );
    }
    fn complete(&self, outcome: ClaudeTurnOutcome, context: ClaudeTurnContext) {
        apply_claude_turn_completion(
            &self.orch,
            &self.emitter,
            &self.run_id,
            self.session_id.as_deref(),
            outcome,
            context,
        );
    }
    fn artifact_handoff(&self) {
        apply_claude_artifact_handoff(&self.orch, &self.emitter, &self.run_id);
    }
    fn interrupt(&self) -> Result<(), String> {
        crate::backends::stdin::send_interrupt(
            &self.orch.process_state,
            &self.run_id,
            crate::agent_process::process::PauseIntent::Reassert,
            cairn_models::interface::session::InterruptCause::ArtifactHandoff,
        )
    }
    fn credential_rejected(&self) {
        let orch = self.orch.clone();
        let run_id = self.run_id.clone();
        thread::spawn(move || orch.claude_credential_rejected(&run_id));
    }
    fn credential_acknowledged(&self, generation: u64) {
        self.orch
            .claude_credential_acknowledged(&self.run_id, generation);
    }
    fn recover_watchdog(
        &self,
        identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String> {
        crate::orchestrator::lifecycle::recover_provider_watchdog(&self.orch, identity, now)
            .map(|_| ())
    }

    fn eof(&self, report: ClaudeEof) {
        let ClaudeEof {
            evidence,
            persisted_rate_limit_quarantine,
            pending_depletion,
            depletion_handled,
            turn_block_recorded,
            blocking_reset,
            tool_in_flight,
            terminal_tool_called,
            backend_failure,
            stderr,
        } = report;
        let StreamEvidence {
            saw_terminal_result,
            saw_rate_limit_event,
            saw_blocking_rate_limit,
            last_event_kind,
        } = evidence;
        let orch = &self.orch;
        let run_db = self.run_db.clone();
        let run_id = self.run_id.as_str();
        let session_id = self.session_id.clone();
        // WHY: A self-crash still has its registered handle here. Host teardown removes it before EOF,
        // so settling as a crash can incorrectly cascade failure through a yielded turn.
        let was_warm = was_host_interrupted(orch, run_id)
            || orch.process_state.get_occupancy(run_id).is_none();
        let run_status_val = run_status(CLAUDE_BACKEND_NAME, &run_db, run_id);

        let task_spawned = is_task_spawned_run(CLAUDE_BACKEND_NAME, &run_db, run_id);

        match classify_eof(
            was_warm,
            saw_terminal_result,
            saw_blocking_rate_limit,
            run_status_val.as_deref(),
            terminal_tool_called,
            task_spawned,
        ) {
            EofVerdict::Exited => {
                log::info!(
                    "Process {} reached EOF in a completed state, finalizing as Exited",
                    &run_id[..run_id.len().min(8)]
                );
                crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Exited);
            }
            EofVerdict::Crashed => {
                let (job_id, execution_id) = run_job_execution(&run_db, run_id);
                let turn_id = orch.process_state.get_current_turn_id(run_id);
                log::warn!(
                    "Claude process EOF without terminal result — finalizing Crashed (running turn interrupted, resumable). \
                     run_id={run_id} job_id={job_id:?} execution_id={execution_id:?} \
                     turn_id={turn_id:?} last_event={last_event_kind} \
                     saw_rate_limit_event={saw_rate_limit_event} \
                     saw_blocking_rate_limit={saw_blocking_rate_limit} run_status={run_status_val:?}"
                );

                let mut persisted_rate_limit_quarantine = persisted_rate_limit_quarantine;
                if saw_blocking_rate_limit && !depletion_handled {
                    let held = hold_claude_provider_limit(
                        self,
                        ProviderLimitReport {
                            result_text: None,
                            depletion: pending_depletion
                                .unwrap_or(ProviderDepletion::RollingWindow { resets_at: None }),
                            block_recorded: turn_block_recorded,
                            blocking_reset,
                            tool_in_flight,
                            now: chrono::Utc::now().timestamp(),
                        },
                    );
                    match held {
                        Ok(_) => {
                            log::info!(
                                "Claude process {} exited at a provider limit; the turn is held",
                                &run_id[..run_id.len().min(8)]
                            );
                            crate::orchestrator::lifecycle::finalize_run(
                                orch,
                                run_id,
                                RunStatus::Exited,
                            );
                            return;
                        }
                        Err(error) => {
                            log::warn!("Could not hold the provider-limited run {run_id}: {error}");
                            persisted_rate_limit_quarantine |= turn_block_recorded;
                        }
                    }
                }

                // WHY: Claude refused to start on this session, so no work ran, and recovery reads the diagnosis.
                if backend_failure.is_none()
                    && crate::orchestrator::lifecycle::fail_dead_one_shot(
                        orch,
                        run_id,
                        session_id.as_deref(),
                        |exit| {
                            let summary = one_shot_death_summary(
                                saw_blocking_rate_limit.then_some(persisted_rate_limit_quarantine),
                                exit.map(|exit| (exit.code, exit.signal)),
                            );
                            match stderr {
                                Some(tail) => tail.reason_on_one_line(&summary),
                                None => summary,
                            }
                        },
                    )
                {
                    return;
                }

                let error_message = if saw_blocking_rate_limit && persisted_rate_limit_quarantine {
                    "Process exited after the account rate limit was reached, before completing the turn. The exhausted profile was quarantined; continue once provider capacity is available to resume safely."
                } else if saw_blocking_rate_limit {
                    "Process exited after the account rate limit was reached, but Cairn could not persist the account quarantine. The turn remains interrupted on its existing profile; retry after provider capacity returns."
                } else if backend_failure == Some(BackendFailure::SessionUnresolvable) {
                    session_unresolvable_message(self.resume_predates_api_key_home)
                } else if backend_failure == Some(BackendFailure::SessionIdInUse) {
                    "Claude refused to start this session because an earlier, unconfirmed launch already created it under this id. Cairn's own transcript is intact."
                } else {
                    "Process terminated unexpectedly without completing"
                };

                // WHY: Lifecycle reactions read the durable diagnosis. Claim only active runs so a competing finalizer keeps its cause.
                let crash_reason = TurnEndReason::Crash.to_string();
                let exit_reason = backend_failure
                    .map(|failure| failure.exit_reason())
                    .unwrap_or(crash_reason.as_str());
                if settle_active_run_as_crashed(orch, run_id, exit_reason, error_message) {
                    insert_error_event(orch, run_id, session_id.as_deref(), error_message);
                    crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Crashed);
                }
            }
            EofVerdict::AlreadyTerminal => {}
        }
    }
}

#[doc(hidden)]
pub fn one_shot_death_summary(
    rate_limit_quarantined: Option<bool>,
    exit: Option<(Option<i32>, Option<i32>)>,
) -> String {
    match rate_limit_quarantined {
        Some(true) => return "Claude stopped because the account reached its rate limit. The account is set aside until its limit resets.".to_string(),
        Some(false) => return "Claude stopped because the account reached its rate limit. Cairn could not record the limit on the account.".to_string(),
        None => {}
    }
    let Some((code, signal)) = exit else {
        return "The Claude process closed its output before finishing.".to_string();
    };
    let was = if code.is_none() && signal.is_some() {
        "was "
    } else {
        ""
    };
    format!(
        "The Claude process {was}{} before finishing.",
        cairn_common::process_exit::describe_exit(code, signal)
    )
}

fn settle_active_run_as_crashed(
    orch: &Orchestrator,
    run_id: &str,
    exit_reason: &str,
    error_message: &str,
) -> bool {
    match crate::orchestrator::lifecycle::record_run_failure_if_active(
        orch,
        run_id,
        Some(exit_reason),
        error_message,
    ) {
        Ok(owned) => owned,
        Err(error) => {
            log::warn!("Failed to record exit reason for run {run_id}: {error}");
            true
        }
    }
}

pub fn claude_runtime(
    orch: &Orchestrator,
    emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
    run_id: &str,
    session_id: Option<String>,
    run_db: Arc<LocalDb>,
) -> ClaudeRuntime {
    launched_claude_runtime(orch, emitter, run_id, session_id, run_db, false)
}

fn launched_claude_runtime(
    orch: &Orchestrator,
    emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
    run_id: &str,
    session_id: Option<String>,
    run_db: Arc<LocalDb>,
    resume_predates_api_key_home: bool,
) -> ClaudeRuntime {
    ClaudeRuntime {
        process_state: orch.process_state.clone(),
        emitter: emitter.clone(),
        boot_id: orch.boot_at.to_string(),
        host: Arc::new(ClaudeReaderHost {
            transcripts: super::transcript_host::SessionTranscriptHost {
                orch: orch.clone(),
                emitter: emitter.clone(),
                run_id: run_id.to_string(),
                session_id: session_id.clone(),
                run_db: run_db.clone(),
            },
            resume_predates_api_key_home,
        }),
    }
}

#[cfg(test)]
mod api_key_launch_tests {
    use super::*;
    use crate::credentials::{provider_slot, ProviderAuth};
    use crate::orchestrator::models::testing::bare_orchestrator;
    use cairn_secret_store::{Expected, Locator, SlotValue, Via};

    fn add_key(orch: &Orchestrator, key: &str) -> String {
        orch.add_account(
            ApiProvider::Anthropic,
            "Key".to_string(),
            ProviderAuth::ApiKey {
                value: key.to_string(),
            },
            None,
        )
        .unwrap()
        .id
    }

    fn identity(orch: &Orchestrator, account_id: &str) -> RuntimeIdentity {
        orch.provider_metadata()
            .unwrap()
            .unwrap()
            .resolve_with_provider_account("claude", account_id)
            .unwrap()
    }

    fn locator(orch: &Orchestrator, account_id: &str) -> Locator {
        let metadata = orch.provider_metadata().unwrap().unwrap();
        let account = metadata
            .accounts
            .iter()
            .find(|account| account.id == account_id)
            .unwrap();
        provider_slot(account).unwrap().0
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_account_launches_on_its_own_key() {
        let orch = bare_orchestrator().await;
        let (first, second) = ("sk-ant-first-7Hq2Vx9Lm", "sk-ant-second-4Tz8Wc3Np");
        let accounts = [
            (add_key(&orch, first), first),
            (add_key(&orch, second), second),
        ];
        for (account_id, key) in &accounts {
            let launch = claude_launch_credential(
                &orch,
                &identity(&orch, account_id),
                CredentialAccess::PromptAllowed,
            )
            .unwrap();
            assert!(launch.secrets.contains_value(key));
            assert_eq!(launch.generation, None);
            assert!(launch.config_dir.starts_with(&orch.config_dir));
        }
    }

    async fn restarted_on_a_closed_store() -> (
        Orchestrator,
        Arc<cairn_secret_store::custody::MemoryCustody>,
        String,
    ) {
        use cairn_secret_store::{SealedFileStore, SecretBackend, StoreState, DEFAULT_DEADLINE};
        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let home = root.join("config");
        std::fs::create_dir_all(&home).unwrap();
        let custody = Arc::new(cairn_secret_store::custody::MemoryCustody::new());
        let started = |data: &'static str, store: SealedFileStore| {
            let (data, home) = (root.join(data), home.clone());
            async move {
                std::fs::create_dir_all(&data).unwrap();
                let db = LocalDb::open_migrated_for_test(data.join("orch.db"))
                    .await
                    .unwrap();
                let search =
                    cairn_core_base::storage::SearchIndex::open_or_create(data.join("search"))
                        .unwrap();
                crate::orchestrator::OrchestratorBuilder::new(
                    Arc::new(cairn_core_base::db::DbState::new(
                        Arc::new(db),
                        Arc::new(search),
                    )),
                    Arc::new(
                        cairn_core_base::services::testing::TestServicesBuilder::new().build(),
                    ),
                    home,
                    crate::surface_testing::surface_ports(),
                )
                .provider_secrets(Arc::new(
                    crate::security::broker::store::BrokerAccountSecrets::over(Arc::new(store)),
                ))
                .build()
            }
        };
        let open = || SealedFileStore::open(&home, custody.clone(), DEFAULT_DEADLINE);
        let account_id = add_key(&started("before", open()).await, CLOSED_STORE_KEY);
        custody.set_unavailable(Some("the keychain is locked"));
        let closed = open();
        assert_ne!(closed.state(), StoreState::Ready);
        custody.set_unavailable(None);
        (started("after", closed).await, custody, account_id)
    }

    const CLOSED_STORE_KEY: &str = "sk-ant-closed-5Mn8Rw2Kc";

    #[tokio::test(flavor = "multi_thread")]
    async fn a_held_launch_on_a_closed_store_asks_nobody_and_reports_the_wait() {
        let (orch, custody, account_id) = restarted_on_a_closed_store().await;
        let user = identity(&orch, &account_id);
        let mut config =
            crate::orchestrator::models::testing::config("run-held", "sess-held", "sonnet", false);
        config.identity = Some(user.clone());
        config.credential_access = CredentialAccess::NoPrompt;
        orch.start_attempts.open("run-held");
        let asked = custody.loads();

        let refused = open_claude(
            &orch,
            &ClaudeOpenConfig::of(&config),
            Vec::new(),
            std::time::Instant::now(),
        );

        assert!(matches!(refused, Err(OpenFailure::Refused(_))));
        assert!(orch.start_attempts.found_login_unavailable("run-held"));
        assert_eq!(custody.loads(), asked, "nobody was asked for the key");

        let launch =
            claude_launch_credential(&orch, &user, CredentialAccess::PromptAllowed).unwrap();
        assert!(launch.secrets.contains_value(CLOSED_STORE_KEY));
        assert_eq!(custody.loads(), asked + 1, "a person's launch may ask");
        claude_launch_credential(&orch, &user, CredentialAccess::NoPrompt)
            .expect("an open store serves a held launch");
        assert_eq!(custody.loads(), asked + 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_launch_with_no_account_is_not_reported_as_an_unreadable_login() {
        let orch = bare_orchestrator().await;
        let account_id = add_key(&orch, "sk-ant-unused-3Hb7");
        let mut config =
            crate::orchestrator::models::testing::config("run-none", "sess-none", "sonnet", false);
        config.identity = Some(RuntimeIdentity {
            claude_auth: None,
            ..identity(&orch, &account_id)
        });
        config.credential_access = CredentialAccess::NoPrompt;
        orch.start_attempts.open("run-none");

        let refused = open_claude(
            &orch,
            &ClaudeOpenConfig::of(&config),
            Vec::new(),
            std::time::Instant::now(),
        );

        assert!(matches!(refused, Err(OpenFailure::Refused(_))));
        assert!(!orch.start_attempts.found_login_unavailable("run-none"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_replaced_key_is_used_while_the_old_lease_is_live() {
        let orch = bare_orchestrator().await;
        let (old, new) = ("sk-ant-old-6Rk1Yb5Qs", "sk-ant-new-9Dw3Jf7Gt");
        let account_id = add_key(&orch, old);
        let user = identity(&orch, &account_id);
        let before =
            claude_launch_credential(&orch, &user, CredentialAccess::PromptAllowed).unwrap();
        assert!(before.secrets.contains_value(old));

        orch.provider_secret_backend()
            .unwrap()
            .put(
                ApiProvider::Anthropic.as_str(),
                locator(&orch, &account_id),
                "Key".to_string(),
                SlotValue::single(
                    crate::credentials::API_KEY_FIELD,
                    zeroize::Zeroizing::new(new.to_string()),
                ),
                crate::security::broker::store::from_this_machine(Via::Settings).unwrap(),
            )
            .unwrap();

        let after =
            claude_launch_credential(&orch, &user, CredentialAccess::PromptAllowed).unwrap();
        assert!(after.secrets.contains_value(new));
        assert!(!after.secrets.contains_value(old));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_slot_is_refused_as_itself_and_never_served_from_a_lease() {
        let orch = bare_orchestrator().await;
        let key = "sk-ant-gone-2Xv6Pn8Zk";
        let account_id = add_key(&orch, key);
        let user = identity(&orch, &account_id);
        claude_launch_credential(&orch, &user, CredentialAccess::PromptAllowed).unwrap();

        let locator = locator(&orch, &account_id);
        let broker = orch.provider_secret_backend().unwrap();
        let slot = broker.lookup(&locator).unwrap().unwrap();
        let expected = Expected {
            slot_ref: slot.slot_ref,
            generation: slot.generation,
        };
        assert!(broker.remove_if(&locator, &expected).unwrap());

        let missing = claude_launch_credential(&orch, &user, CredentialAccess::PromptAllowed)
            .unwrap_err()
            .to_string();
        assert_ne!(missing, NO_CLAUDE_CREDENTIAL);
        assert!(!missing.contains(key));

        let absent = RuntimeIdentity {
            claude_auth: None,
            ..user
        };
        assert_eq!(
            claude_launch_credential(&orch, &absent, CredentialAccess::PromptAllowed).unwrap_err(),
            LoginError::from(NO_CLAUDE_CREDENTIAL)
        );
    }
}
