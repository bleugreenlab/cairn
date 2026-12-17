//! Opening a Codex thread on an app-server: resume, the MCP attachment check,
//! and native-goal reconciliation.

use std::time::{Duration, Instant};

use crate::codex::app_server::AppServerClient;
use crate::interface::session::{InterruptCause, SessionStart};
use crate::session::mcp::McpServers;
use crate::wire::codex_app_server::goal::{
    parse_response, GoalClearResponse, GoalResponse, GoalStatus,
};

use crate::wire::codex_app_server::errors::{is_missing_thread_error, is_no_active_turn_error};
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

/// Check a `thread/revert` answer: the same thread, not a fork of it, still
/// paginated. Anything else means the provider did something other than the
/// measured revert, and the replacement must not continue on it.
pub fn apply_thread_revert(
    client: &AppServerClient,
    thread_id: &str,
    before_turn_id: &str,
) -> Result<serde_json::Value, String> {
    let response = client.send_request(
        "thread/revert",
        super::params::build_thread_revert_params(thread_id, before_turn_id),
    )?;
    verify_reverted_thread(&response, thread_id)?;
    Ok(response)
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
    if let Some(forked_from) = thread.get("forkedFromId").filter(|value| !value.is_null()) {
        return Err(format!(
            "Codex thread/revert answered a thread forked from {forked_from}"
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

/// End this client's subscription to `thread_id`. A running turn keeps
/// running: interrupt it first.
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

/// Pause `thread_id`'s native goal if it is active, and say whether it was.
/// An active goal keeps starting turns on an unsubscribed thread, so a
/// thread being let go has its goal paused first.
/// Each request is given up at its own `step` past when it is sent.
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
        client.send_request_within(
            "thread/goal/set",
            serde_json::json!({ "threadId": thread_id, "status": GoalStatus::Paused }),
            std::time::Instant::now() + step,
        )?;
    }
    Ok(active)
}

/// [`unsubscribe_thread`], given up at `deadline`.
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

/// The turns the server's own history of `thread_id` records in progress,
/// given up at `deadline`. A client unsubscribed from the thread learns
/// nothing of the turns its goal starts, so this is how it names one.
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

/// How long [`release_thread`] keeps looking for a goal turn Codex spawned
/// just before the pause took hold. A pause stops the goal starting turns,
/// not a turn already spawned, and `thread/read` shows that turn only once
/// its start is recorded. On a loaded host its provider request has gone out
/// 3.4 s after the pause returned, with the thread reading idle for part of
/// that time (cairn/8141); the start is recorded before the request, so this
/// covers it with room to spare.
pub const SPAWNED_GOAL_TURN_SETTLE: Duration = Duration::from_secs(5);

/// How often [`release_thread`] reads the thread while it settles.
const SPAWNED_GOAL_TURN_POLL: Duration = Duration::from_millis(200);

/// What [`release_thread`] did.
#[derive(Debug)]
pub struct ReleaseOutcome {
    /// Whether an active goal was paused; an error when Codex did not say.
    pub goal_paused: Result<bool, String>,
    /// The turns interrupted while still running, the live turn included.
    pub interrupted: Vec<String>,
    /// Whether every control step is known to have taken hold: the goal
    /// pause answered, the live turn's interrupt answered or found no active
    /// turn, and the search for a spawned goal turn completed. Unsubscribing
    /// stops neither a turn nor a goal, so a confirmed unsubscribe alone does
    /// not make the thread safe to hand to another owner.
    pub control_confirmed: bool,
    /// The live turn's interrupt went unconfirmed: a retry must interrupt it
    /// again.
    pub live_turn_unresolved: bool,
    /// The search for a goal turn spawned before the pause did not complete:
    /// a retry must search again, even once the goal reads paused.
    pub search_unresolved: bool,
    pub unsubscribed: Result<ThreadUnsubscribeStatus, String>,
}

/// Let `thread_id` go on a shared server: pause an active goal, interrupt
/// `live_turn` and any goal turn the pause did not stop, and unsubscribe, in
/// that order, because unsubscribing stops neither a running turn nor an
/// active goal's next one. Each request is given up `step` after it is sent.
///
/// A goal turn spawned just before the pause is one `live_turn` cannot
/// name, so after pausing an active goal the release asks the server which
/// turn is running, re-reading for up to [`SPAWNED_GOAL_TURN_SETTLE`] while
/// none is. A goal continues only on an idle thread and the pause stops it
/// continuing again, so there is at most one such turn and the search ends
/// at the first it sees. A live turn that was still running when interrupted
/// proves the thread was never idle after the pause, so none was spawned and
/// nothing is read; a thread with no active goal pays nothing either.
///
/// `superseded` says whether another owner holds the thread now. A turn the
/// search finds then may be that owner's, so it is left alone.
pub fn release_thread(
    client: &AppServerClient,
    thread_id: &str,
    live_turn: Option<&str>,
    step: Duration,
    superseded: &dyn Fn() -> bool,
) -> ReleaseOutcome {
    release_thread_owing(client, thread_id, live_turn, step, superseded, false)
}

/// [`release_thread`] for a release that is retrying one that went
/// unconfirmed: `live_turn` is the turn it still owes an interrupt, and
/// `search_spawned` says it still owes the search for a goal turn spawned
/// before the pause, which a goal that now reads paused would otherwise skip.
pub fn release_thread_owing(
    client: &AppServerClient,
    thread_id: &str,
    live_turn: Option<&str>,
    step: Duration,
    superseded: &dyn Fn() -> bool,
    search_spawned: bool,
) -> ReleaseOutcome {
    let goal_paused = pause_active_goal(client, thread_id, step);
    let mut live_turn_unresolved = false;
    let mut interrupted = Vec::new();
    if let Some(turn) = live_turn {
        match interrupt_for_release(client, thread_id, turn, step) {
            ReleaseInterrupt::Interrupted => interrupted.push(turn.to_string()),
            ReleaseInterrupt::NotRunning => {}
            ReleaseInterrupt::Unconfirmed => live_turn_unresolved = true,
        }
    }
    // A pause that went unanswered may still have taken hold, after a goal
    // turn spawned: search now, and keep the search owed, since this release
    // cannot prove the goal had not spawned one before it paused.
    let pause_ambiguous = goal_paused.is_err();
    let mut search_unresolved = pause_ambiguous;
    if (goal_paused == Ok(true) || pause_ambiguous || search_spawned) && interrupted.is_empty() {
        let (spawned, confirmed) = stop_spawned_goal_turn(client, thread_id, step, superseded);
        interrupted = spawned;
        search_unresolved |= !confirmed;
    }
    let unsubscribed = unsubscribe_thread_within(client, thread_id, Instant::now() + step);
    ReleaseOutcome {
        control_confirmed: goal_paused.is_ok() && !live_turn_unresolved && !search_unresolved,
        goal_paused,
        interrupted,
        live_turn_unresolved,
        search_unresolved,
        unsubscribed,
    }
}

/// What interrupting one turn for a release established.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseInterrupt {
    Interrupted,
    /// Codex said the turn is not the active one: nothing to stop.
    NotRunning,
    /// No answer, or another failure: the turn may still be running.
    Unconfirmed,
}

/// Interrupt `turn_id` for a release.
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

/// Find the goal turn Codex spawned on `thread_id` before its goal paused,
/// and interrupt it; see [`release_thread`]. Answers the turns interrupted
/// and whether the search reached a confirmed end.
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
        // Checked after the read: a turn it found began before any newer
        // owner, which routes the thread before starting a turn, held it.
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

/// Every thread the server holds loaded, across all pages. Takes no
/// server-wide permit, so it answers while threads are busy: what a liveness
/// probe asks.
pub fn loaded_threads(client: &AppServerClient) -> Result<Vec<String>, String> {
    loaded_threads_until(client, None)
}

/// [`loaded_threads`], every page given up at `deadline`: the pool's liveness
/// probe, which must say "no answer" in bounded time on a server that has
/// stopped answering.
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

/// Resume `thread_id` on a server that succeeded one that died, with its
/// native goal paused first. A goal left active continues on its own the
/// moment the thread is resumed, a turn nobody asked for; the pinned Codex
/// accepts the pause for a thread it has not loaded yet (the codex-contract
/// probe `pool_active_goal_paused_before_resume_after_server_loss`), so the
/// pause is sent before `thread/resume` and the resume is never sent if the
/// pause fails. Unlike [`resume_thread`]'s clear, the goal survives: an
/// operator's Continue reactivates it.
///
/// Every request is given up at `deadline`. Answers the `thread/resume`
/// response and whether a goal was paused.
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
        client.send_request_within(
            "thread/goal/set",
            serde_json::json!({ "threadId": thread_id, "status": GoalStatus::Paused }),
            deadline,
        )?;
    }
    let resumed = client.send_request_within("thread/resume", resume_params, deadline)?;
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

pub fn resume_thread(
    client: &AppServerClient,
    backend_id: &str,
    resume_params: serde_json::Value,
    clear_native_goal: bool,
) -> Result<serde_json::Value, String> {
    if clear_native_goal {
        match reconcile_goal(client, backend_id, None, true) {
            Ok(()) => {}
            Err(error) if is_missing_thread_error(&error, backend_id) => {
                // A thread Codex no longer has has no live provider goal to
                // contain. Let the ordinary resume path discover the stale id
                // and rebuild from Cairn's transcript.
            }
            Err(error) => return Err(error),
        }
    }
    client.send_request("thread/resume", resume_params)
}

/// Check every server in `servers` against the thread's MCP registry: each
/// must be present, and one with `required_tools` must advertise exactly them.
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

/// Confirm the thread carries every server in `servers`, reloading the
/// app-server's MCP servers once and checking again before giving up.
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

    /// Recovery on a successor pauses an active goal before the resume is
    /// sent, never clears it, and sends no resume when the pause fails.
    #[test]
    fn a_recovery_resume_pauses_an_active_goal_before_resuming() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(
            vec![
                Ok(json!({"result": {"goal": goal("keep going", "active", None)}})),
                Ok(json!({"result": {}})),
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
            ["thread/goal/get", "thread/goal/set", "thread/resume"]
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

    /// A thread pruned from the Codex home answers `thread/goal/get` with
    /// "thread not found"; clearing its goal must not stop the resume from
    /// reaching `thread/resume`, whose own refusal triggers the rebuild.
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
        let error = resume_thread(
            &client,
            "thread-gone",
            json!({"threadId": "thread-gone"}),
            true,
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
    fn a_revert_must_answer_the_same_unforked_paginated_thread() {
        let answer =
            |thread: serde_json::Value| json!({ "thread": thread, "turnsBackwardsCursor": null });
        assert!(verify_reverted_thread(
            &answer(json!({"id": "thread-s", "forkedFromId": null, "historyMode": "paginated"})),
            "thread-s"
        )
        .is_ok());
        for wrong in [
            json!({"id": "thread-t", "historyMode": "paginated"}),
            json!({"id": "thread-s", "forkedFromId": "thread-r", "historyMode": "paginated"}),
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

        resume_thread(
            &client,
            "standing-thread",
            json!({"threadId": "standing-thread"}),
            true,
        )
        .unwrap();

        assert_eq!(
            request_methods(&requests),
            ["thread/goal/get", "thread/goal/clear", "thread/resume"]
        );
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

        assert!(error.contains("required exactly [read, run, write]"));
        assert_eq!(
            request_methods(&requests),
            vec![
                "mcpServerStatus/list",
                "config/mcpServer/reload",
                "mcpServerStatus/list"
            ]
        );
    }

    /// A host's own servers: every one must be present, and one with no
    /// required tools is checked for presence only.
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
