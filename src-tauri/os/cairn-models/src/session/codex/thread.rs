use std::time::{Duration, Instant};

use crate::codex::app_server::AppServerClient;
use crate::interface::session::{CodexResumeLaunch, InterruptCause, SessionStart};
use crate::session::mcp::McpServers;
use crate::wire::codex_app_server::goal::{
    parse_response, GoalClearResponse, GoalResponse, GoalStatus,
};

use crate::wire::codex_app_server::errors::{
    is_missing_thread_error, is_no_active_turn_error, json_rpc_error_message,
};
use crate::wire::codex_app_server::thread::{
    ThreadLoadedListResponse, ThreadReadResponse, ThreadTurnStatus, ThreadUnsubscribeResponse,
    ThreadUnsubscribeStatus,
};

pub fn verify_resumed_thread_binding(
    session_start: &SessionStart,
    thread_id: &str,
) -> Result<(), String> {
    if let Some(backend_id) = session_start.backend_id() {
        if backend_id != thread_id {
            return Err(format!(
                "Codex resume returned thread {thread_id}, but the Cairn session is durably bound to {backend_id}"
            ));
        }
    }
    Ok(())
}

pub fn apply_thread_revert(
    client: &AppServerClient,
    thread_id: &str,
    before_turn_id: &str,
    folder: &str,
) -> Result<serde_json::Value, String> {
    let found = match recorded_folder(client, thread_id) {
        Ok(recorded) if names_folder(&recorded, std::path::Path::new(folder)) => None,
        Ok(recorded) => Some(format!("it was recorded in {}", recorded.display())),
        Err(error) => Some(error),
    };
    if let Some(found) = found {
        return Err(format!(
            "{NOT_SHOWN_RECORDED_HERE}: thread {thread_id}, folder {folder}: {found}"
        ));
    }
    let response = client.send_request(
        "thread/revert",
        super::params::build_thread_revert_params(thread_id, before_turn_id),
    )?;
    verify_reverted_thread(&response, thread_id)?;
    Ok(response)
}

const NOT_SHOWN_RECORDED_HERE: &str =
    "Codex was not asked to rewind a thread that was not shown to be recorded in its folder";

pub fn is_recorded_elsewhere_error(error: &str) -> bool {
    error.contains(NOT_SHOWN_RECORDED_HERE)
}

// WHY: thread/revert runs git in the folder named by the header of the thread's current rollout,
// whatever folder the thread was resumed with. thread/read's own cwd is the resumed one, and after a
// revert the file name no longer carries the thread id.
fn recorded_folder(
    client: &AppServerClient,
    thread_id: &str,
) -> Result<std::path::PathBuf, String> {
    let response = client.send_request(
        "thread/read",
        serde_json::json!({ "threadId": thread_id, "includeTurns": false }),
    )?;
    let rollout = parse_response::<ThreadReadResponse>("thread/read", response)?
        .thread
        .path
        .ok_or("Codex named no rollout for it")?;
    super::retention::recorded_folder(&rollout, thread_id)
        .ok_or_else(|| format!("{} does not say where", rollout.display()))
}

// WHY: the recorded path is never resolved. An agent may be able to replace an old job folder with a
// link here, and repoint it between this check and the git that the rewind runs.
fn names_folder(recorded: &std::path::Path, folder: &std::path::Path) -> bool {
    recorded == folder || folder.canonicalize().is_ok_and(|folder| recorded == folder)
}

pub fn verify_reverted_thread(response: &serde_json::Value, thread_id: &str) -> Result<(), String> {
    let thread = response
        .get("thread")
        .ok_or("Codex thread/revert response missing thread")?;
    let reverted = thread.get("id").and_then(serde_json::Value::as_str);
    if reverted != Some(thread_id) {
        return Err(format!(
            "Codex thread/revert answered thread {reverted:?}, not the reverted thread {thread_id}"
        ));
    }
    let mode = crate::interface::rewind::CodexHistoryMode::from_thread_response(response);
    if mode != crate::interface::rewind::CodexHistoryMode::Paginated {
        return Err(format!(
            "Codex thread/revert answered history mode {mode:?}, not paginated"
        ));
    }
    Ok(())
}

pub fn reconcile_goal(
    client: &AppServerClient,
    thread_id: &str,
    expected_objective: Option<&str>,
    clear_native_goal: bool,
) -> Result<(), String> {
    if clear_native_goal {
        let response = client.send_request(
            "thread/goal/get",
            serde_json::json!({ "threadId": thread_id }),
        )?;
        if parse_response::<GoalResponse>("thread/goal/get", response)?
            .goal
            .is_some()
        {
            let response = client.send_request(
                "thread/goal/clear",
                serde_json::json!({ "threadId": thread_id }),
            )?;
            if !parse_response::<GoalClearResponse>("thread/goal/clear", response)?.cleared {
                return Err("Codex standing-thread goal could not be cleared".to_string());
            }
        }
        return Ok(());
    }
    let Some(expected_objective) = expected_objective else {
        return Ok(());
    };
    let response = client.send_request(
        "thread/goal/get",
        serde_json::json!({ "threadId": thread_id }),
    )?;
    let current = parse_response::<GoalResponse>("thread/goal/get", response)?.goal;
    if let Some(goal) = current {
        if goal.objective == expected_objective {
            return Ok(());
        }
        let params = serde_json::json!({
            "threadId": thread_id,
            "objective": expected_objective
        });
        let response = client.send_request("thread/goal/set", params)?;
        let reconciled = parse_response::<GoalResponse>("thread/goal/set", response)?
            .goal
            .ok_or_else(|| "Invalid Codex thread/goal/set response: missing goal".to_string())?;
        if reconciled.objective != expected_objective || reconciled.status != goal.status {
            return Err("Codex goal reconciliation returned unexpected state".to_string());
        }
        return Ok(());
    }

    let response = client.send_request(
        "thread/goal/set",
        serde_json::json!({
            "threadId": thread_id,
            "objective": expected_objective,
            "status": "active"
        }),
    )?;
    let goal = parse_response::<GoalResponse>("thread/goal/set", response)?
        .goal
        .ok_or_else(|| "Invalid Codex thread/goal/set response: missing goal".to_string())?;
    if goal.objective != expected_objective || goal.status != GoalStatus::Active {
        return Err("Codex goal reconciliation returned unexpected state".to_string());
    }
    Ok(())
}

pub fn unsubscribe_thread(
    client: &AppServerClient,
    thread_id: &str,
) -> Result<ThreadUnsubscribeStatus, String> {
    let response = client.send_request(
        "thread/unsubscribe",
        serde_json::json!({ "threadId": thread_id }),
    )?;
    Ok(parse_response::<ThreadUnsubscribeResponse>("thread/unsubscribe", response)?.status)
}

pub fn pause_active_goal(
    client: &AppServerClient,
    thread_id: &str,
    step: std::time::Duration,
) -> Result<bool, String> {
    let current = client.send_request_within(
        "thread/goal/get",
        serde_json::json!({ "threadId": thread_id }),
        std::time::Instant::now() + step,
    )?;
    let active = parse_response::<GoalResponse>("thread/goal/get", current)?
        .goal
        .is_some_and(|goal| goal.status == GoalStatus::Active);
    if active {
        send_goal_pause(client, thread_id, std::time::Instant::now() + step)?;
    }
    Ok(active)
}

fn send_goal_pause(
    client: &AppServerClient,
    thread_id: &str,
    deadline: Instant,
) -> Result<(), String> {
    let reply = client.send_request_within(
        "thread/goal/set",
        serde_json::json!({ "threadId": thread_id, "status": GoalStatus::Paused }),
        deadline,
    )?;
    let still_active = parse_response::<GoalResponse>("thread/goal/set", reply)?
        .goal
        .is_some_and(|goal| goal.status == GoalStatus::Active);
    if still_active {
        return Err(format!(
            "Codex goal pause was not acknowledged: thread {thread_id}'s goal is still active"
        ));
    }
    Ok(())
}

pub fn unsubscribe_thread_within(
    client: &AppServerClient,
    thread_id: &str,
    deadline: std::time::Instant,
) -> Result<ThreadUnsubscribeStatus, String> {
    let response = client.send_request_within(
        "thread/unsubscribe",
        serde_json::json!({ "threadId": thread_id }),
        deadline,
    )?;
    Ok(parse_response::<ThreadUnsubscribeResponse>("thread/unsubscribe", response)?.status)
}

pub fn turns_in_progress_within(
    client: &AppServerClient,
    thread_id: &str,
    deadline: Instant,
) -> Result<Vec<String>, String> {
    let response = client.send_request_within(
        "thread/read",
        serde_json::json!({ "threadId": thread_id, "includeTurns": true }),
        deadline,
    )?;
    Ok(
        parse_response::<ThreadReadResponse>("thread/read", response)?
            .thread
            .turns
            .into_iter()
            .filter(|turn| turn.status == ThreadTurnStatus::InProgress)
            .map(|turn| turn.id)
            .collect(),
    )
}

pub const SPAWNED_GOAL_TURN_SETTLE: Duration = Duration::from_secs(5);

const SPAWNED_GOAL_TURN_POLL: Duration = Duration::from_millis(200);

#[derive(Debug)]
pub struct ReleaseOutcome {
    pub goal_paused: Result<bool, String>,
    pub interrupted: Vec<String>,
    pub control_confirmed: bool,
    pub live_turn_unresolved: bool,
    pub search_unresolved: bool,
    pub unsubscribed: Result<ThreadUnsubscribeStatus, String>,
}

pub fn release_thread(
    client: &AppServerClient,
    thread_id: &str,
    live_turn: Option<&str>,
    step: Duration,
    superseded: &dyn Fn() -> bool,
) -> ReleaseOutcome {
    release_thread_owing(client, thread_id, live_turn, step, superseded, false)
}

pub fn release_thread_owing(
    client: &AppServerClient,
    thread_id: &str,
    live_turn: Option<&str>,
    step: Duration,
    superseded: &dyn Fn() -> bool,
    owes_spawn_search: bool,
) -> ReleaseOutcome {
    let mut goal_paused = pause_active_goal(client, thread_id, step);
    let ephemeral = goal_paused.as_ref().is_err_and(|error| {
        json_rpc_error_message(error)
            == format!("ephemeral thread does not support goals: {thread_id}")
    });
    if ephemeral {
        goal_paused = Ok(false);
    }
    let mut live_turn_unresolved = false;
    let mut interrupted = Vec::new();
    if let Some(turn) = live_turn {
        match interrupt_for_release(client, thread_id, turn, step) {
            ReleaseInterrupt::Interrupted => interrupted.push(turn.to_string()),
            ReleaseInterrupt::NotRunning => {}
            ReleaseInterrupt::Unconfirmed => live_turn_unresolved = true,
        }
    }
    let pause_outcome_unknown = goal_paused.is_err();
    let mut search_unresolved = pause_outcome_unknown;
    if !ephemeral
        && (goal_paused == Ok(true) || pause_outcome_unknown || owes_spawn_search)
        && interrupted.is_empty()
    {
        let (spawned, confirmed) = stop_spawned_goal_turn(client, thread_id, step, superseded);
        interrupted = spawned;
        search_unresolved |= !confirmed;
    }
    let unsubscribed = unsubscribe_thread_within(client, thread_id, Instant::now() + step);
    if matches!(unsubscribed, Ok(ThreadUnsubscribeStatus::NotLoaded)) {
        live_turn_unresolved = false;
        search_unresolved = false;
        if goal_paused.as_ref().is_err_and(|error| {
            json_rpc_error_message(error) == format!("thread not found: {thread_id}")
        }) {
            goal_paused = Ok(false);
        }
    }
    ReleaseOutcome {
        control_confirmed: goal_paused.is_ok() && !live_turn_unresolved && !search_unresolved,
        goal_paused,
        interrupted,
        live_turn_unresolved,
        search_unresolved,
        unsubscribed,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseInterrupt {
    Interrupted,
    NotRunning,
    Unconfirmed,
}

fn interrupt_for_release(
    client: &AppServerClient,
    thread_id: &str,
    turn_id: &str,
    step: Duration,
) -> ReleaseInterrupt {
    match client.interrupt_turn(
        thread_id,
        turn_id,
        InterruptCause::ThreadRelease,
        Some(Instant::now() + step),
    ) {
        Ok(_) => ReleaseInterrupt::Interrupted,
        Err(error) if is_no_active_turn_error(&error) => ReleaseInterrupt::NotRunning,
        Err(error) => {
            log::warn!(
                "codex release: interrupting turn {turn_id} on thread {thread_id} failed: {error}"
            );
            ReleaseInterrupt::Unconfirmed
        }
    }
}

fn stop_spawned_goal_turn(
    client: &AppServerClient,
    thread_id: &str,
    step: Duration,
    superseded: &dyn Fn() -> bool,
) -> (Vec<String>, bool) {
    let settled = Instant::now() + SPAWNED_GOAL_TURN_SETTLE;
    loop {
        let running = match turns_in_progress_within(client, thread_id, Instant::now() + step) {
            Ok(running) => running,
            Err(error) => {
                log::warn!("codex release: reading thread {thread_id}'s turns after pausing its goal failed: {error}");
                return (Vec::new(), false);
            }
        };
        if superseded() {
            log::info!(
                "codex release: thread {thread_id} has a newer owner; leaving its turns to it"
            );
            return (Vec::new(), true);
        }
        if !running.is_empty() {
            let mut confirmed = true;
            let stopped = running
                .into_iter()
                .filter(|turn| match interrupt_for_release(client, thread_id, turn, step) {
                    ReleaseInterrupt::Interrupted => {
                        log::info!("codex release: interrupted goal turn {turn} that thread {thread_id} spawned before its goal paused");
                        true
                    }
                    ReleaseInterrupt::NotRunning => false,
                    ReleaseInterrupt::Unconfirmed => {
                        confirmed = false;
                        false
                    }
                })
                .collect();
            return (stopped, confirmed);
        }
        let now = Instant::now();
        if now >= settled {
            return (Vec::new(), true);
        }
        std::thread::sleep(SPAWNED_GOAL_TURN_POLL.min(settled - now));
    }
}

pub fn loaded_threads(client: &AppServerClient) -> Result<Vec<String>, String> {
    loaded_threads_until(client, None)
}

pub fn loaded_threads_within(
    client: &AppServerClient,
    deadline: Instant,
) -> Result<Vec<String>, String> {
    loaded_threads_until(client, Some(deadline))
}

fn loaded_threads_until(
    client: &AppServerClient,
    deadline: Option<Instant>,
) -> Result<Vec<String>, String> {
    let mut threads = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut params = serde_json::json!({});
        if let Some(cursor) = &cursor {
            params["cursor"] = serde_json::json!(cursor);
        }
        let response = match deadline {
            Some(deadline) => client.send_request_within("thread/loaded/list", params, deadline)?,
            None => client.send_request("thread/loaded/list", params)?,
        };
        let page = parse_response::<ThreadLoadedListResponse>("thread/loaded/list", response)?;
        threads.extend(page.data);
        match page.next_cursor {
            Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
            _ => return Ok(threads),
        }
    }
}

pub fn resume_with_goal_paused(
    client: &AppServerClient,
    thread_id: &str,
    resume_params: serde_json::Value,
    deadline: Instant,
) -> Result<(serde_json::Value, bool), String> {
    let current = client.send_request_within(
        "thread/goal/get",
        serde_json::json!({ "threadId": thread_id }),
        deadline,
    )?;
    let active = parse_response::<GoalResponse>("thread/goal/get", current)?
        .goal
        .is_some_and(|goal| goal.status == GoalStatus::Active);
    if active {
        send_goal_pause(client, thread_id, deadline)?;
    }
    let resumed = retry_resume(
        client,
        thread_id,
        resume_params,
        Instant::now(),
        deadline,
        None,
    )?;
    let resumed_id = resumed
        .get("thread")
        .and_then(|thread| thread.get("id"))
        .and_then(serde_json::Value::as_str);
    if resumed_id != Some(thread_id) {
        return Err(format!(
            "Codex resumed thread {resumed_id:?}, not the recovered thread {thread_id}"
        ));
    }
    Ok((resumed, active))
}

pub(super) fn resume_ordinary_thread(
    client: &AppServerClient,
    backend_id: &str,
    resume_params: serde_json::Value,
    clear_native_goal: bool,
    launch: Option<&CodexResumeLaunch>,
) -> Result<serde_json::Value, String> {
    let deadline = launch.map_or_else(|| client.request_deadline(), |launch| launch.deadline);
    let still_wanted = launch.map(|launch| launch.still_wanted.as_ref());
    if still_wanted.is_some_and(|wanted| !wanted()) {
        return Err("Codex resume launch is no longer wanted".into());
    }
    prepare_resume(client, backend_id, clear_native_goal)?;
    let started = Instant::now();
    retry_resume(
        client,
        backend_id,
        resume_params,
        started,
        deadline,
        still_wanted,
    )
}

fn retry_resume(
    client: &AppServerClient,
    backend_id: &str,
    params: serde_json::Value,
    started: Instant,
    deadline: Instant,
    still_wanted: Option<&(dyn Fn() -> bool + Send)>,
) -> Result<serde_json::Value, String> {
    let message = format!("thread {backend_id} already has an active writer");
    let mut backoff = Duration::from_millis(50);
    let mut contention = None;
    loop {
        let limit = contention.as_ref().map_or(deadline, |(until, _)| *until);
        if Instant::now() >= limit {
            return Err(match contention {
                Some((_, conflict)) => format!(
                    "{conflict}; Codex resume still contended after {:.2?}",
                    started.elapsed()
                ),
                None => "Codex resume start budget exhausted".into(),
            });
        }
        let error = match client.request_reply_until(
            "thread/resume",
            params.clone(),
            limit,
            still_wanted,
        ) {
            Err(error) if crate::codex::app_server::is_request_timeout(&error) => {
                return Err(match contention {
                    Some((_, conflict)) => format!(
                        "{conflict}; Codex resume went unanswered after {:.2?}: {error}",
                        started.elapsed()
                    ),
                    None => error,
                });
            }
            Ok(reply) => return Ok(reply["result"].clone()),
            Err(error) => error,
        };
        let is_writer_conflict =
            serde_json::from_str::<serde_json::Value>(&error).is_ok_and(|rpc| {
                rpc["code"].as_i64() == Some(-32600)
                    && rpc["message"].as_str() == Some(message.as_str())
            });
        if !is_writer_conflict {
            return Err(error);
        }
        let (until, last) = contention.get_or_insert_with(|| {
            (
                deadline.min(Instant::now() + Duration::from_secs(30)),
                String::new(),
            )
        });
        *last = error;
        std::thread::sleep(backoff.min(until.saturating_duration_since(Instant::now())));
        backoff = (backoff * 2).min(Duration::from_millis(500));
    }
}

fn prepare_resume(
    client: &AppServerClient,
    backend_id: &str,
    clear_native_goal: bool,
) -> Result<(), String> {
    if clear_native_goal {
        match reconcile_goal(client, backend_id, None, true) {
            Ok(()) => {}
            Err(error) if is_missing_thread_error(&error, backend_id) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub fn mcp_status(
    client: &AppServerClient,
    thread_id: &str,
    servers: &McpServers,
) -> Result<(), String> {
    let response = client.send_request(
        "mcpServerStatus/list",
        serde_json::json!({
            "threadId": thread_id,
            "detail": "toolsAndAuthOnly",
        }),
    )?;
    let registry = response
        .get("data")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "malformed mcpServerStatus/list response: missing data array".to_string())?;
    for server in servers {
        let name = server.name.as_str();
        let entry = registry
            .iter()
            .find(|entry| entry.get("name").and_then(serde_json::Value::as_str) == Some(name))
            .ok_or_else(|| format!("{name} server is absent from the thread MCP registry"))?;
        if server.required_tools.is_empty() {
            continue;
        }
        let tools = entry
            .get("tools")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| format!("{name} server status is missing its tool inventory"))?;
        let mut advertised = tools.keys().map(String::as_str).collect::<Vec<_>>();
        advertised.sort_unstable();
        let mut required = server
            .required_tools
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        required.sort_unstable();
        if advertised != required {
            return Err(format!(
                "{name} server advertised tools [{}], required exactly [{}]",
                advertised.join(", "),
                required.join(", ")
            ));
        }
    }

    Ok(())
}

pub fn verify_resumed_thread_with_fallback<StartReplacement, Persist, ReportError>(
    client: &AppServerClient,
    servers: &McpServers,
    resumed_thread_id: &str,
    start_replacement: StartReplacement,
    mut persist: Persist,
    mut report_error: ReportError,
) -> Result<String, String>
where
    StartReplacement: FnOnce() -> Result<String, String>,
    Persist: FnMut(&str) -> Result<(), String>,
    ReportError: FnMut(&str),
{
    let result: Result<String, String> = (|| {
        if ensure_mcp_attached(client, resumed_thread_id, "resume", servers).is_ok() {
            persist(resumed_thread_id)?;
            return Ok(resumed_thread_id.to_string());
        }

        let replacement_thread_id = start_replacement()?;
        ensure_mcp_attached(
            client,
            &replacement_thread_id,
            "resume-transcript-fallback",
            servers,
        )
        .map_err(|reason| {
            format!(
                "replacement thread {replacement_thread_id} for resumed thread {resumed_thread_id} failed attachment: {reason}"
            )
        })?;
        persist(&replacement_thread_id)?;
        Ok(replacement_thread_id)
    })();
    if let Err(error) = &result {
        report_error(error);
    }
    result
}

pub fn ensure_mcp_attached(
    client: &AppServerClient,
    thread_id: &str,
    resume_mode: &str,
    servers: &McpServers,
) -> Result<(), String> {
    let names = servers.names().join(",");
    match mcp_status(client, thread_id, servers) {
        Ok(()) => {
            log::info!(
                "Codex MCP attachment verified: thread_id={} resume_mode={} server={} startup_state=ready",
                thread_id,
                resume_mode,
                names
            );
            return Ok(());
        }
        Err(first_reason) => log::warn!(
            "Codex MCP attachment unavailable; refreshing once: thread_id={} resume_mode={} server={} startup_state=unavailable reason={}",
            thread_id,
            resume_mode,
            names,
            first_reason
        ),
    }

    client
        .send_request("config/mcpServer/reload", serde_json::Value::Null)
        .map_err(|reason| format!("{names} MCP refresh failed for thread {thread_id}: {reason}"))?;
    mcp_status(client, thread_id, servers).map_err(|reason| {
        format!("{names} MCP attachment failed after refresh for thread {thread_id}: {reason}")
    })?;
    log::info!(
        "Codex MCP attachment recovered: thread_id={} resume_mode={} server={} startup_state=ready",
        thread_id,
        resume_mode,
        names
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::mcp::McpServer;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    fn http_server(url: &str) -> McpServer {
        McpServer {
            name: crate::session::mcp::CAIRN_SERVER_NAME.to_string(),
            transport: crate::session::mcp::McpTransport::Http {
                url: url.to_string(),
                bearer_env: Some("FIXTURE_MCP_TOKEN".to_string()),
            },
            required_tools: crate::session::mcp::CAIRN_TOOLS
                .iter()
                .map(|tool| tool.to_string())
                .collect(),
        }
    }

    fn cairn() -> McpServers {
        McpServers::new(vec![http_server("https://orch.example/mcp")]).unwrap()
    }

    fn ready_mcp_status() -> serde_json::Value {
        json!({
            "result": {
                "data": [{
                    "name": "cairn",
                    "tools": {
                        "read": {"name": "read"},
                        "search": {"name": "search"},
                        "write": {"name": "write"},
                        "run": {"name": "run"}
                    }
                }]
            }
        })
    }

    fn request_methods(requests: &Arc<Mutex<Vec<serde_json::Value>>>) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter_map(|request| request["method"].as_str().map(str::to_string))
            .collect()
    }

    fn goal(objective: &str, status: &str, token_budget: Option<u64>) -> serde_json::Value {
        json!({
            "threadId": "thread-1", "objective": objective, "status": status,
            "tokenBudget": token_budget, "tokensUsed": 7, "timeUsedSeconds": 8,
            "createdAt": 1, "updatedAt": 2
        })
    }

    #[test]
    fn a_recovery_resume_pauses_an_active_goal_before_resuming() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"goal": goal("keep going", "active", None)}})),
                Ok(json!({"result": {}})),
                Ok(writer_conflict(-32600, "thread-1")),
                Ok(json!({"result": {"thread": {"id": "thread-1"}}})),
            ],
            Arc::clone(&requests),
        );
        let (_, paused) = resume_with_goal_paused(
            &client,
            "thread-1",
            json!({"threadId": "thread-1"}),
            deadline,
        )
        .unwrap();
        assert!(paused);
        assert_eq!(
            request_methods(&requests),
            [
                "thread/goal/get",
                "thread/goal/set",
                "thread/resume",
                "thread/resume"
            ]
        );
        assert_eq!(requests.lock().unwrap()[1]["params"]["status"], "paused");

        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"goal": goal("keep going", "active", None)}})),
                Err("goal store unavailable".to_string()),
            ],
            Arc::clone(&requests),
        );
        assert!(resume_with_goal_paused(
            &client,
            "thread-1",
            json!({"threadId": "thread-1"}),
            deadline
        )
        .is_err());
        assert_eq!(
            request_methods(&requests),
            ["thread/goal/get", "thread/goal/set"],
            "no resume follows a failed pause"
        );
    }

    #[test]
    fn a_release_is_unconfirmed_while_the_goal_still_answers_active() {
        for (answer, confirmed) in [("active", false), ("complete", true), ("paused", true)] {
            let client = AppServerClient::for_test_responding(
                move |request| {
                    Ok(match request["method"].as_str() {
                        Some("thread/goal/get") => {
                            json!({"result": {"goal": goal("keep going", "active", None)}})
                        }
                        Some("thread/goal/set") => {
                            json!({"result": {"goal": goal("keep going", answer, None)}})
                        }
                        Some("thread/unsubscribe") => {
                            json!({"result": {"status": "unsubscribed"}})
                        }
                        _ => json!({"result": {}}),
                    })
                },
                Arc::new(Mutex::new(Vec::new())),
            );
            let outcome = release_thread(
                &client,
                "thread-1",
                Some("turn-1"),
                Duration::from_secs(1),
                &|| false,
            );
            assert_eq!(
                outcome.control_confirmed, confirmed,
                "{answer}: {outcome:?}"
            );
        }
    }

    #[test]
    fn clearing_the_goal_of_a_pruned_thread_still_asks_for_the_resume() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Err("thread not found: thread-gone".to_string()),
                Err("no rollout found for thread id thread-gone".to_string()),
            ],
            Arc::clone(&requests),
        );
        let error = resume_ordinary_thread(
            &client,
            "thread-gone",
            json!({"threadId": "thread-gone"}),
            true,
            None,
        )
        .unwrap_err();
        assert!(is_missing_thread_error(&error, "thread-gone"), "{error}");
        assert_eq!(
            request_methods(&requests),
            ["thread/goal/get", "thread/resume"]
        );
    }

    #[test]
    fn reconciliation_refreshes_objective_without_activating_paused_goal() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"goal": goal("old projection", "paused", Some(500))}})),
                Ok(json!({"result": {"goal": goal("new projection", "paused", Some(500))}})),
            ],
            Arc::clone(&requests),
        );
        reconcile_goal(&client, "thread-1", Some("new projection"), false).unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(requests[1]["params"]["objective"], "new projection");
        assert!(requests[1]["params"].get("status").is_none());
        assert!(requests[1]["params"].get("tokenBudget").is_none());
    }

    #[test]
    fn reconciliation_avoids_provider_write_when_objective_is_current() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![Ok(
                json!({"result": {"goal": goal("current", "active", None)}}),
            )],
            Arc::clone(&requests),
        );
        reconcile_goal(&client, "thread-1", Some("current"), false).unwrap();
        assert_eq!(request_methods(&requests), vec!["thread/goal/get"]);
    }

    #[test]
    fn a_revert_must_answer_the_same_paginated_thread_forked_or_not() {
        let answer =
            |thread: serde_json::Value| json!({ "thread": thread, "turnsBackwardsCursor": null });
        for source in [json!(null), json!("thread-r")] {
            verify_reverted_thread(
                &answer(
                    json!({"id": "thread-s", "forkedFromId": source, "historyMode": "paginated"}),
                ),
                "thread-s",
            )
            .unwrap();
        }
        for wrong in [
            json!({"id": "thread-t", "historyMode": "paginated"}),
            json!({"id": "thread-t", "forkedFromId": "thread-s", "historyMode": "paginated"}),
            json!({"id": "thread-s", "forkedFromId": "thread-r", "historyMode": "legacy"}),
            json!({"id": "thread-s", "historyMode": "legacy"}),
            json!({"id": "thread-s"}),
        ] {
            assert!(
                verify_reverted_thread(&answer(wrong.clone()), "thread-s").is_err(),
                "{wrong}"
            );
        }
        assert!(verify_reverted_thread(&json!({}), "thread-s").is_err());
    }

    #[test]
    fn resumed_thread_must_match_durable_session_binding() {
        let start = SessionStart::Resume {
            session_id: "session-1".to_string(),
            backend_id: "owned-thread".to_string(),
        };
        verify_resumed_thread_binding(&start, "owned-thread").unwrap();
        let error = verify_resumed_thread_binding(&start, "foreign-thread").unwrap_err();
        assert!(error.contains("durably bound to owned-thread"));
    }

    #[test]
    fn absent_objective_bypasses_native_goal_reconciliation() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(Vec::new(), Arc::clone(&requests));

        reconcile_goal(&client, "nodeless-call", None, false).unwrap();

        assert!(request_methods(&requests).is_empty());
    }

    #[test]
    fn standing_thread_reconciliation_leaves_native_goal_absent() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![Ok(json!({"result": {"goal": null}}))],
            Arc::clone(&requests),
        );

        reconcile_goal(&client, "standing-thread", None, true).unwrap();

        assert_eq!(request_methods(&requests), ["thread/goal/get"]);
    }

    #[test]
    fn standing_thread_reconciliation_clears_a_legacy_native_goal() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"goal": {
                    "threadId": "standing-thread", "objective": "Tend forever",
                    "status": "active", "tokenBudget": null, "tokensUsed": 0,
                    "timeUsedSeconds": 0, "createdAt": 1, "updatedAt": 1
                }}})),
                Ok(json!({"result": {"cleared": true}})),
            ],
            Arc::clone(&requests),
        );

        reconcile_goal(&client, "standing-thread", None, true).unwrap();

        assert_eq!(
            request_methods(&requests),
            ["thread/goal/get", "thread/goal/clear"]
        );
    }

    #[test]
    fn standing_thread_goal_is_cleared_before_native_resume() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"goal": {
                    "threadId": "standing-thread", "objective": "Tend forever",
                    "status": "active", "tokenBudget": null, "tokensUsed": 0,
                    "timeUsedSeconds": 0, "createdAt": 1, "updatedAt": 1
                }}})),
                Ok(json!({"result": {"cleared": true}})),
                Ok(json!({"result": {"thread": {"id": "standing-thread"}}})),
            ],
            Arc::clone(&requests),
        );

        resume_ordinary_thread(
            &client,
            "standing-thread",
            json!({"threadId": "standing-thread"}),
            true,
            None,
        )
        .unwrap();

        assert_eq!(
            request_methods(&requests),
            ["thread/goal/get", "thread/goal/clear", "thread/resume"]
        );
    }

    fn writer_conflict(code: i32, thread: &str) -> serde_json::Value {
        json!({"error": {
            "code": code,
            "message": format!("thread {thread} already has an active writer"),
        }})
    }

    #[test]
    fn ordinary_resume_retries_only_the_matching_rpc_refusal() {
        let conflict = writer_conflict(-32600, "t");
        let success = json!({"result": {"thread": {"id": "t"}}});
        for (first, retry) in [
            (Ok(conflict.clone()), true),
            (Ok(writer_conflict(-32600, "other")), false),
            (Ok(writer_conflict(-32601, "t")), false),
            (Err("thread t already has an active writer".into()), false),
        ] {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let client = AppServerClient::for_test_scripted(
                vec![first, Ok(success.clone())],
                requests.clone(),
            );
            let result =
                resume_ordinary_thread(&client, "t", json!({"threadId": "t"}), false, None);
            assert_eq!(result.is_ok(), retry);
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), if retry { 2 } else { 1 });
            assert!(requests.iter().all(|r| r["method"] == "thread/resume"));
            assert!(requests.iter().all(|r| r["params"]["threadId"] == "t"));
        }
    }

    #[test]
    fn ordinary_resume_reports_the_conflict_when_the_budget_expires() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_responding(
            |_| Ok(writer_conflict(-32600, "t")),
            requests.clone(),
        );
        let started = Instant::now();
        let error = retry_resume(
            &client,
            "t",
            json!({"threadId": "t"}),
            started,
            started + Duration::from_millis(140),
            None,
        )
        .unwrap_err();
        assert!(
            error.contains("thread t already has an active writer"),
            "{error}"
        );
        assert!(error.contains("contended after"), "{error}");
        assert!(requests.lock().unwrap().len() >= 2);
    }

    #[test]
    fn healthy_thread_verifies_without_refresh() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client =
            AppServerClient::for_test_scripted(vec![Ok(ready_mcp_status())], Arc::clone(&requests));

        ensure_mcp_attached(&client, "thread-new", "new", &cairn()).unwrap();

        assert_eq!(request_methods(&requests), vec!["mcpServerStatus/list"]);
        assert_eq!(
            requests.lock().unwrap()[0]["params"]["threadId"],
            "thread-new"
        );
    }

    #[test]
    fn empty_resume_status_refreshes_then_recovers() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"data": []}})),
                Ok(json!({"result": {}})),
                Ok(ready_mcp_status()),
            ],
            Arc::clone(&requests),
        );

        ensure_mcp_attached(&client, "thread-resume", "resume", &cairn()).unwrap();

        assert_eq!(
            request_methods(&requests),
            vec![
                "mcpServerStatus/list",
                "config/mcpServer/reload",
                "mcpServerStatus/list"
            ]
        );
    }

    #[test]
    fn persistent_callback_failure_never_sends_turn_start() {
        let callback_error =
            json!({"error": {"code": -32000, "message": "callback connection refused"}});
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(callback_error.clone()),
                Ok(json!({"result": {}})),
                Ok(callback_error),
            ],
            Arc::clone(&requests),
        );

        let reported = Arc::new(Mutex::new(Vec::<String>::new()));
        let error = verify_resumed_thread_with_fallback(
            &client,
            &cairn(),
            "thread-offline",
            || Err("replacement app-server unavailable".to_string()),
            |_| Ok(()),
            {
                let reported = Arc::clone(&reported);
                move |error| reported.lock().unwrap().push(error.to_string())
            },
        )
        .unwrap_err();

        assert!(error.contains("replacement app-server unavailable"));
        assert_eq!(reported.lock().unwrap().as_slice(), [error.as_str()]);
        assert!(!request_methods(&requests).contains(&"turn/start".to_string()));
    }

    #[test]
    fn resumed_thread_fallback_persists_replacement_before_turn_start() {
        let empty_status = json!({"result": {"data": []}});
        let requests = Arc::new(Mutex::new(Vec::new()));
        let persisted = Arc::new(Mutex::new(Vec::<String>::new()));
        let errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(empty_status.clone()),
                Ok(json!({"result": {}})),
                Ok(empty_status),
                Ok(json!({"result": {"thread": {"id": "replacement-thread"}}})),
                Ok(ready_mcp_status()),
                Ok(json!({"result": {"turn": {"id": "turn-1"}}})),
            ],
            Arc::clone(&requests),
        );

        let verified_thread = verify_resumed_thread_with_fallback(
            &client,
            &cairn(),
            "stale-thread",
            || {
                let replacement =
                    client.send_request("thread/start", json!({"cwd": "/tmp/worktree"}))?;
                replacement["thread"]["id"]
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "replacement missing id".to_string())
            },
            {
                let persisted = Arc::clone(&persisted);
                move |thread_id| {
                    persisted.lock().unwrap().push(thread_id.to_string());
                    Ok(())
                }
            },
            {
                let errors = Arc::clone(&errors);
                move |error| errors.lock().unwrap().push(error.to_string())
            },
        )
        .unwrap();
        assert_eq!(verified_thread, "replacement-thread");
        assert_eq!(persisted.lock().unwrap().as_slice(), ["replacement-thread"]);
        assert!(errors.lock().unwrap().is_empty());

        client
            .send_request(
                "turn/start",
                json!({"threadId": verified_thread, "input": []}),
            )
            .unwrap();

        assert_eq!(
            request_methods(&requests),
            vec![
                "mcpServerStatus/list",
                "config/mcpServer/reload",
                "mcpServerStatus/list",
                "thread/start",
                "mcpServerStatus/list",
                "turn/start",
            ]
        );
    }

    #[test]
    fn missing_core_mcp_verb_is_rejected_after_one_refresh() {
        let status = json!({
            "result": {
                "data": [{
                    "name": "cairn",
                    "tools": {
                        "read": {"name": "read"},
                        "write": {"name": "write"}
                    }
                }]
            }
        });
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![Ok(status.clone()), Ok(json!({"result": {}})), Ok(status)],
            Arc::clone(&requests),
        );

        let error = ensure_mcp_attached(&client, "thread-broken", "resume", &cairn()).unwrap_err();

        assert!(error.contains("required exactly [read, run, search, write]"));
        assert_eq!(
            request_methods(&requests),
            vec![
                "mcpServerStatus/list",
                "config/mcpServer/reload",
                "mcpServerStatus/list"
            ]
        );
    }

    #[test]
    fn every_named_server_must_be_attached() {
        let servers = McpServers::new(vec![
            McpServer {
                name: "tm".to_string(),
                required_tools: Vec::new(),
                ..http_server("http://x")
            },
            McpServer {
                name: "deck".to_string(),
                required_tools: vec!["get".to_string()],
                ..http_server("http://y")
            },
        ])
        .unwrap();
        let tm_only = json!({"result": {"data": [{"name": "tm", "tools": {"anything": {}}}]}});
        let both = json!({"result": {"data": [
            {"name": "tm", "tools": {}},
            {"name": "deck", "tools": {"get": {}}}
        ]}});
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![Ok(tm_only.clone()), Ok(json!({"result": {}})), Ok(tm_only)],
            Arc::clone(&requests),
        );
        let error = ensure_mcp_attached(&client, "t", "new", &servers).unwrap_err();
        assert!(error.contains("deck server is absent"), "{error}");

        let client =
            AppServerClient::for_test_scripted(vec![Ok(both)], Arc::new(Mutex::new(Vec::new())));
        ensure_mcp_attached(&client, "t", "new", &servers).unwrap();
    }
}
