//! CLI subcommands (thin client: forward to the running app, print to stdout).
//! `read`/`write`/`watch` build a callback request, forward it over the same
//! HTTP callback the MCP server uses, and print the result.
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use std::env;
use std::time::Duration;

use cairn_common::executor_protocol::{CheckSelectorSource, ExecutorSelector, BATCH_EXECUTOR_ENV};
use cairn_common::protocol::CallbackRequest;
use cairn_mcp_server::output::assemble_reminders;
use cairn_mcp_server::schemas::{ChangeInput, ChangeItemInput, ReadFileInput};
use cairn_mcp_server::CairnMcpServer;

use crate::http_sink::fixed_server;

// ============================================================================
// CLI subcommands (thin client: forward to the running app, print to stdout)
// ============================================================================

pub(crate) fn default_callback_url() -> String {
    // The runner owns the local MCP callback endpoint after the daemon cutover.
    // Agent-spawned processes still receive CAIRN_CALLBACK_URL explicitly, but
    // bare CLI and externally installed MCP invocations should target the runner
    // transport by convention.
    let port = cairn_common::paths::runner_port();
    format!("http://127.0.0.1:{}/api/mcp", port)
}

/// A check request's answer, from a read of `<request URI>?format=json`. The
/// read returns the request's object alone; anything around it is tolerated.
/// An answer with no object in it at all is the runner refusing the read, and
/// is reported as that refusal, verbatim.
#[allow(
    clippy::string_slice,
    reason = "both bounds come from find/rfind of ASCII braces"
)]
fn parse_check_run_observation(raw: &str) -> Result<serde_json::Value, String> {
    let body = match (raw.find('{'), raw.rfind('}')) {
        (Some(start), Some(end)) if end > start => &raw[start..=end],
        _ => return Err(refused_read(raw, None)),
    };
    let value: serde_json::Value = serde_json::from_str(body).map_err(|error| {
        format!(
            "invalid observation response: {error}; body: {:?}",
            cairn_mcp_server::output::truncate_chars(raw, 1000)
        )
    })?;
    if !value
        .get("ok")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        return Err(value
            .get("error")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("check request read failed")
            .to_string());
    }

    let observation = value
        .get("observation")
        .ok_or_else(|| "observation response did not contain an observation".to_string())?;
    match observation.get("state").and_then(serde_json::Value::as_str) {
        Some(
            "queued"
            | "running"
            | "parked"
            | "complete"
            | "failed"
            | "conflictsWithBase"
            | "regenerationPending"
            | "cancelled"
            | "lost",
        ) => Ok(observation.clone()),
        Some(state) => Err(format!(
            "observation response contained unknown state {state:?}"
        )),
        None => Err("observation response did not contain a state".to_string()),
    }
}

/// A read of one check request as JSON: what `cairn check watch` polls.
fn check_run_status_request(client: &CairnMcpServer, request_uri: &str) -> CallbackRequest {
    CallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: client.cwd().to_string(),
        run_id: client.run_id().map(ToString::to_string),
        tool: "read".to_string(),
        payload: serde_json::json!({ "path": format!("{request_uri}?format=json") }),
        tool_use_id: None,
        callback_id: None,
        origin: None,
    }
}

/// The exact `run` item that waits for a check request's verdict, holding no
/// batch, slot or branch while it waits.
fn wait_line(request_uri: &str) -> String {
    format!(
        "run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{request_uri}\",on:\"verdict\"}}}}]}})"
    )
}

/// Callback URL for CLI use: explicit env var (set by the runner or a remote
/// executor relay for in-run invocations), else the local runner transport port.
pub(crate) fn cli_callback_url() -> String {
    select_callback_url(env::var("CAIRN_CALLBACK_URL").ok())
}

fn select_callback_url(explicit: Option<String>) -> String {
    explicit.unwrap_or_else(default_callback_url)
}

/// The client key file `--client-key-file` named, set once at startup.
static CLIENT_KEY_FILE: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// Record the `--client-key-file` this invocation was given.
pub(crate) fn set_client_key_file(path: std::path::PathBuf) {
    let _ = CLIENT_KEY_FILE.set(path);
}

/// The client key file to present, if any: `--client-key-file`, else
/// `CAIRN_CLIENT_KEY_FILE`. A path only; the key stays in the file.
pub(crate) fn client_key_file() -> Option<std::path::PathBuf> {
    CLIENT_KEY_FILE.get().cloned().or_else(|| {
        env::var_os(cairn_common::auth::CLIENT_KEY_FILE_ENV)
            .filter(|path| !path.is_empty())
            .map(std::path::PathBuf::from)
    })
}

/// The credential this process presents at the callback: a client key when
/// one is named (outside a run only), else the run's bearer or this home's
/// machine credential. A refusal is printed and the process exits, since no
/// call can be made as what it asked to be.
pub(crate) fn callback_credential(run_id: Option<&str>) -> Option<String> {
    match cairn_common::auth::client_callback_token(
        client_key_file().as_deref(),
        env::var("CAIRN_MCP_SECRET").ok(),
        run_id,
        cairn_common::auth::load_local_mcp_token,
    ) {
        Ok(token) => token,
        Err(refusal) => {
            eprintln!("cairn: {refusal}");
            std::process::exit(2);
        }
    }
}

/// Build a thin server client from the environment for CLI forwarding.
///
/// A process named a lineage callback socket calls it, with no credential: it
/// never reads `CAIRN_MCP_SECRET` or the machine credential on disk. Such a
/// process is inside a run, so a client key it names is refused.
pub(crate) fn build_cli_client(callback_url: String) -> CairnMcpServer {
    let cwd = env::current_dir()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let run_id = env::var("CAIRN_RUN_ID").ok();
    #[cfg(unix)]
    if let Some(socket) = crate::http_sink::callback_socket() {
        refuse_client_key_in_a_run();
        return crate::http_sink::fixed_server_on_socket(socket, cwd, run_id);
    }
    let mcp_secret = callback_credential(run_id.as_deref());
    fixed_server(callback_url, cwd, run_id, mcp_secret)
}

/// A process on a lineage callback socket is inside a run, where a client key
/// is never used.
#[cfg(unix)]
pub(crate) fn refuse_client_key_in_a_run() {
    if client_key_file().is_some() {
        eprintln!(
            "cairn: this process is inside a Cairn run, and a client key is never used inside a run: \
             unset {} and --client-key-file",
            cairn_common::auth::CLIENT_KEY_FILE_ENV
        );
        std::process::exit(2);
    }
}

/// Extract printable text and the error flag from a tool result
/// (version-tolerant: reads the serialized JSON rather than rmcp internals).
/// Text blocks join with newlines, the inverse of how the edge splits a result
/// around its images, so a split result prints as the text the host composed.
fn tool_result_text(result: &CallToolResult) -> (String, bool) {
    let value = serde_json::to_value(result).unwrap_or_default();
    let is_error = value
        .get("isError")
        .or_else(|| value.get("is_error"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let out = value
        .get("content")
        .and_then(|c| c.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("text").and_then(|t| t.as_str()))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    (out, is_error)
}

/// Print a `read` or `write` result and return the exit code: 2 when the
/// runner refused the call before any handler ran (nothing it asked for was
/// done), 1 for any other failure, 0 on success. The class is read first, so
/// refusal prose never passes as an answer.
fn tool_result_exit_code(result: &CallToolResult) -> i32 {
    let ok = emit_tool_result(result);
    if cairn_mcp_server::output::refusal_class(result).is_some() {
        2
    } else if ok {
        0
    } else {
        1
    }
}

/// Print tool output to the right stream and return success.
fn emit_tool_result(result: &CallToolResult) -> bool {
    let (text, is_error) = tool_result_text(result);
    if is_error {
        if !text.is_empty() {
            eprint!("{text}");
            if !text.ends_with('\n') {
                eprintln!();
            }
        }
    } else {
        print!("{text}");
        if !text.ends_with('\n') {
            println!();
        }
    }
    !is_error
}

/// Parse `host`/`port` from a callback URL.
fn callback_host_port(callback_url: &str) -> Option<(String, u16)> {
    let parsed = url::Url::parse(callback_url).ok()?;
    let host = parsed.host_str()?.to_string();
    let port = parsed.port().unwrap_or(80);
    Some((host, port))
}

/// True if something is listening on the callback endpoint.
fn probe_callback(callback_url: &str) -> bool {
    use std::net::{TcpStream, ToSocketAddrs};
    let Some((host, port)) = callback_host_port(callback_url) else {
        return false;
    };
    (host.as_str(), port)
        .to_socket_addrs()
        .ok()
        .and_then(|mut addrs| addrs.next())
        .map(|addr| TcpStream::connect_timeout(&addr, Duration::from_millis(300)).is_ok())
        .unwrap_or(false)
}

/// Ensure the local MCP callback endpoint is reachable: the lineage callback
/// socket when this process was named one, else the URL.
pub(crate) async fn ensure_callback_reachable(callback_url: &str) -> bool {
    #[cfg(unix)]
    if let Some(socket) = crate::http_sink::callback_socket() {
        return std::os::unix::net::UnixStream::connect(socket).is_ok();
    }
    probe_callback(callback_url)
}

pub(crate) fn print_unreachable_callback(callback_url: &str) {
    if let Some(socket) = crate::http_sink::callback_socket() {
        eprintln!(
            "cairn: nothing answers at the callback socket {} (CAIRN_CALLBACK_SOCKET); the \
             runner or executor that started this process is not serving it.",
            socket.display()
        );
        return;
    }
    eprintln!("{}", unreachable_callback_message(callback_url));
}

pub(crate) fn unreachable_callback_message(callback_url: &str) -> String {
    match operator_stop_explanation(callback_url) {
        Some(refusal) => format!("cairn: {refusal}"),
        None => format!(
            "cairn: requires a running Cairn runner or server at {callback_url} (set CAIRN_CALLBACK_URL to override)."
        ),
    }
}

/// Why a local callback is not answering, when the reason is a person's stop.
///
/// A stopped orchestrator is a state someone chose, not a fault, and the useful
/// answer names it and who can lift it. Only a loopback callback is explained
/// this way: the stop recorded in this machine's Cairn home says nothing about
/// a server elsewhere.
pub(crate) fn operator_stop_explanation(callback_url: &str) -> Option<String> {
    stop_explanation_for(
        callback_url,
        cairn_common::operator_stop::read(&cairn_common::paths::cairn_home()),
        cairn_common::operator_stop::unix_time_ms(),
    )
}

fn stop_explanation_for(
    callback_url: &str,
    stop: Option<cairn_common::operator_stop::OperatorStop>,
    now_unix_ms: u64,
) -> Option<String> {
    let (host, _) = callback_host_port(callback_url)?;
    let loopback = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if !loopback {
        return None;
    }
    stop.map(|stop| stop.refusal(now_unix_ms))
}

/// The write payload's shape and where each target's keys are listed, shown
/// under `cairn write --help` and after a payload that does not parse.
pub(crate) const WRITE_PAYLOAD_HELP: &str = "\
Payload shape:
  {\"changes\":[{\"target\":URI,\"mode\":\"create|append|patch|replace|delete\",\"payload\":{...}}]}
  (or the bare changes array). File edits also need --commit-msg.

The payload keys a target accepts are listed in the `actions` block at the end of
`cairn read <target>`, each with a copy-ready example. `cairn read cairn://help` documents
write mechanics and every resource.

Example (message an issue's channel):
  cairn write --json '{\"changes\":[{\"target\":\"cairn://p/PROJECT/NUMBER/messages\",\"mode\":\"append\",\"payload\":{\"content\":\"hello\"}}]}'";

/// What `cairn write` prints for a payload that does not parse: the parser's
/// complaint, then the shape it expected.
fn invalid_write_json(error: &str) -> String {
    format!("cairn write: invalid JSON: {error}\n\n{WRITE_PAYLOAD_HELP}")
}

/// Parse a `ChangeInput` from a JSON object (with `changes`) or a bare array.
fn parse_change_input(raw: &str) -> Result<ChangeInput, String> {
    let value: serde_json::Value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
    if value.is_array() {
        let changes: Vec<ChangeItemInput> =
            serde_json::from_value(value).map_err(|e| e.to_string())?;
        Ok(ChangeInput {
            changes: Some(changes),
            commit_msg: None,
            preview: None,
            atomic: None,
            conflict_markers_reason: None,
        })
    } else {
        serde_json::from_value(value).map_err(|e| e.to_string())
    }
}

/// `cairn read`: the exit code [`tool_result_exit_code`] gives.
pub(crate) async fn run_cli_read(
    targets: &[String],
    offset: Option<usize>,
    limit: Option<usize>,
) -> i32 {
    // --offset/--limit are a single-target human convenience: fold them into the
    // lone target's query string. With multiple targets they are ambiguous, so
    // scope must be expressed per-URI in each target's query.
    let paths = match fold_cli_scope(targets, offset, limit) {
        Ok(paths) => paths,
        Err(message) => {
            eprintln!("cairn read: {message}");
            return 1;
        }
    };

    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        return 1;
    }
    cli_read(
        &build_cli_client(callback_url),
        ReadFileInput::for_paths(paths),
    )
    .await
}

async fn cli_read(client: &CairnMcpServer, input: ReadFileInput) -> i32 {
    match client.read_cli(input).await {
        Ok(result) => tool_result_exit_code(&result),
        Err(e) => {
            eprintln!("cairn read failed: {e}");
            1
        }
    }
}

/// Fold CLI `--offset`/`--limit` flags into a single target's query string.
/// Errors if either flag is given alongside multiple targets.
fn fold_cli_scope(
    targets: &[String],
    offset: Option<usize>,
    limit: Option<usize>,
) -> Result<Vec<String>, String> {
    if offset.is_none() && limit.is_none() {
        return Ok(targets.to_vec());
    }
    if targets.len() != 1 {
        return Err(
            "--offset/--limit require exactly one target; scope each target via its own query string (e.g. 'file:x.rs?offset=10&limit=20')".to_string(),
        );
    }
    let mut extra: Vec<String> = Vec::new();
    if let Some(offset) = offset {
        extra.push(format!("offset={offset}"));
    }
    if let Some(limit) = limit {
        extra.push(format!("limit={limit}"));
    }
    let target = &targets[0];
    let separator = if target.contains('?') { '&' } else { '?' };
    Ok(vec![format!("{target}{separator}{}", extra.join("&"))])
}

/// Block until an issue needs attention or is done, re-issuing the long-poll
/// transparently.
///
/// Each iteration is a real server-side broadcast await (no client polling); on
/// a `pending` sentinel the loop re-calls carrying the latest `updated_at` as
/// `--since`, so a change that lands between chunks is caught by the next call's
/// current-state check. Returns when the issue is `actionable` (needs the
/// driver) or `resolved` (reached a terminal status — merged/closed/failed).
pub(crate) async fn run_cli_watch(issue_uri: String, since: Option<i64>) -> bool {
    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        return false;
    }
    let client = build_cli_client(callback_url);
    let mut cursor = since;
    loop {
        let payload = match cursor {
            Some(s) => serde_json::json!({ "issue_uri": issue_uri, "since": s }),
            None => serde_json::json!({ "issue_uri": issue_uri }),
        };
        let request = CallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: client.cwd().to_string(),
            run_id: client.run_id().map(ToString::to_string),
            tool: "watch".to_string(),
            payload,
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let outcome = client.callback(&request).await;
        if !outcome.transport_ok {
            eprintln!("cairn watch: {}", outcome.result.trim_end());
            return false;
        }
        if let Some(class) = outcome.refusal {
            eprintln!(
                "cairn watch: the runner refused this watch ({}):\n{}",
                class.word(),
                outcome.result.trim()
            );
            return false;
        }
        let value: serde_json::Value = match serde_json::from_str(&outcome.result) {
            Ok(v) => v,
            Err(_) => {
                eprintln!("cairn watch: {}", outcome.result.trim_end());
                return false;
            }
        };
        // Augmentation reminders (e.g. a queued DM to the watcher's run) ride as
        // data alongside the JSON event; surface them so they are not lost.
        if !outcome.reminders.is_empty() {
            eprintln!(
                "cairn watch:{}",
                assemble_reminders(String::new(), &outcome.reminders)
            );
        }
        match value.get("status").and_then(|s| s.as_str()) {
            // The issue needs the driver (a question, gated artifact, review),
            // or it reached a terminal status (merged/closed/failed). Either
            // ends the loop: print the typed event JSON the server returned.
            // The `fact` block carries the inline content (question text,
            // permission tool, artifact summary, PR state) so the caller does
            // not have to do a follow-up `read` to act.
            Some("actionable") | Some("resolved") => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&value).unwrap_or(outcome.result)
                );
                return true;
            }
            Some("pending") => {
                // Advance the cursor and re-issue; the server call blocks, so
                // there is no client-side sleep or poll here.
                cursor = value.get("updated_at").and_then(|u| u.as_i64()).or(cursor);
                continue;
            }
            _ => {
                eprintln!("cairn watch: {}", outcome.result.trim_end());
                return false;
            }
        }
    }
}

/// Where a check lane was asked to run, and who asked.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckPlacement {
    selector: ExecutorSelector,
    source: CheckSelectorSource,
}

/// The placement this invocation requests, in precedence order: an explicit
/// `--os`/`--executor`, then the pin of the batch whose shell this is
/// (`CAIRN_BATCH_EXECUTOR`), then none. An inherited value that does not parse
/// as a placement pin is ignored rather than refused: the shell did not write
/// it, and the check can still run where its configuration says.
fn check_placement(
    os: Option<String>,
    executor: Option<String>,
    inherited: Option<String>,
) -> Option<CheckPlacement> {
    if os.is_some() || executor.is_some() {
        return Some(CheckPlacement {
            selector: ExecutorSelector {
                name: executor,
                os,
                ..ExecutorSelector::default()
            },
            source: CheckSelectorSource::Explicit,
        });
    }
    let selector = serde_json::from_str::<ExecutorSelector>(inherited?.trim()).ok()?;
    let selector = selector.placement_pin()?;
    selector.validate_placement_pin().ok()?;
    Some(CheckPlacement {
        selector,
        source: CheckSelectorSource::Inherited,
    })
}

/// The write `cairn check run` is: one append to the run's own node's checks,
/// filing one request per suite.
fn check_request_filing(
    client: &CairnMcpServer,
    suites: &[String],
    branch: Option<String>,
    retry: bool,
    full: bool,
    placement: Option<&CheckPlacement>,
) -> CallbackRequest {
    let mut filing = serde_json::json!({ "suites": suites });
    if let Some(branch) = branch {
        filing["revision"] = serde_json::Value::String(branch);
    }
    if retry {
        filing["retry"] = serde_json::Value::Bool(true);
    }
    if full {
        filing["selection"] = serde_json::Value::String("full".into());
    }
    if let Some(placement) = placement {
        filing["executor"] =
            serde_json::to_value(&placement.selector).expect("an executor selector serializes");
        filing["selectorSource"] =
            serde_json::to_value(placement.source).expect("a selector source serializes");
    }
    let mut payload = serde_json::json!({
        "changes": [{ "target": "cairn:~/checks", "mode": "append", "payload": filing }]
    });
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    CallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: client.cwd().to_string(),
        run_id: client.run_id().map(ToString::to_string),
        tool: "write".to_string(),
        payload,
        tool_use_id: None,
        callback_id: None,
        origin: None,
    }
}

#[derive(Debug)]
struct FiledChecks {
    requests: Vec<serde_json::Value>,
    refused: Vec<String>,
}

/// What a filing answered: the requests it filed, or why it filed none. The
/// runner's refusal class is read first, so a refusal is never mistaken for a
/// malformed report.
fn filing_result(outcome: &cairn_mcp_server::CallbackOutcome) -> Result<FiledChecks, String> {
    match outcome.refusal {
        Some(class) => Err(refused_before_filing(&outcome.result, Some(class))),
        None => filed_requests(&outcome.result),
    }
}

/// A filing the runner refused before any handler ran. Every filing answers
/// with a change report, so an answer that is not one (an older runner's
/// untyped refusal) means the same thing: nothing was filed.
fn refused_before_filing(
    text: &str,
    class: Option<cairn_common::protocol::RefusalClass>,
) -> String {
    let class = class
        .map(|class| format!(" ({})", class.word()))
        .unwrap_or_default();
    format!(
        "nothing was filed: the runner refused the request{class}, so no check started:\n{}",
        text.trim()
    )
}

/// A read the runner refused, as the line that precedes how to resume.
fn refused_read(text: &str, class: Option<cairn_common::protocol::RefusalClass>) -> String {
    let class = class
        .map(|class| format!(" ({})", class.word()))
        .unwrap_or_default();
    format!("the runner refused this read{class}:\n{}", text.trim())
}

/// The requests a filing's change report names, or why it filed none.
fn filed_requests(raw: &str) -> Result<FiledChecks, String> {
    let report: serde_json::Value =
        serde_json::from_str(raw).map_err(|_| refused_before_filing(raw, None))?;
    if let Some(data) = report["applied"]
        .as_array()
        .and_then(|applied| applied.first())
    {
        let data = &data["data"];
        if let Some(requests) = data["requests"].as_array() {
            let refused = data["refused"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|reason| reason.as_str().map(str::to_string))
                .collect();
            return Ok(FiledChecks {
                requests: requests.clone(),
                refused,
            });
        }
    }
    let failure = report["failures"].as_array().and_then(|f| f.first());
    Err(failure
        .and_then(|failure| {
            ["error", "message", "reason"]
                .iter()
                .find_map(|key| failure[*key].as_str())
        })
        .map(str::to_string)
        .unwrap_or_else(|| raw.trim().to_string()))
}

/// One filed request as `cairn check run` prints it: its address, where it
/// stands, and the wait that holds nothing.
fn filed_request_line(request: &serde_json::Value) -> String {
    let text = |key: &str| request[key].as_str().unwrap_or_default();
    let uri = text("uri");
    let joined = if request["joined"].as_bool() == Some(true) {
        " (already open; this is the same request)"
    } else {
        ""
    };
    let carry = request["carry"]
        .as_str()
        .map(|carry| format!("; {carry}"))
        .unwrap_or_default();
    match request["verdict"].as_str() {
        Some(verdict) => format!("{}: {uri}{joined}: {verdict}{carry}", text("suite")),
        None => format!(
            "{}: {uri} is {}{joined}{carry}; nothing is placed for you but the check, and it runs to its verdict whatever this shell does. End your turn and its outcome wakes you when it settles, or stay in the turn and\n  wait for it: {}",
            text("suite"),
            text("state"),
            wait_line(uri)
        ),
    }
}

/// Why `cairn check run` cannot file from a shell with no run.
const CHECK_RUN_NEEDS_A_RUN: &str = "cairn check run files check requests on the node whose run this shell belongs to, and this shell carries no run. File on a node's checks directly: cairn write '{\"changes\":[{\"target\":\"cairn://p/PROJECT/ISSUE/EXEC/NODE/checks\",\"mode\":\"append\",\"payload\":{\"suite\":\"<suite>\"}}]}'";

/// Why `cairn check watch` refuses inside an agent's run batch: the batch
/// would hold a slot and the branch for as long as the check takes, which is
/// exactly what a check request exists not to do.
fn watch_refusal(run_id: Option<&str>, request_uri: &str) -> Option<String> {
    run_id.filter(|run| !run.is_empty()).map(|_| {
        format!(
            "cairn check watch waits inside this run batch, and a batch that waits holds a slot and your branch for as long as the check takes. Wait without holding anything: {}",
            wait_line(request_uri)
        )
    })
}

/// The machine a verdict came from, as the result line names it: `fedora
/// (linux, bun 1.4.4)` for a run, `reused from fedora (linux, bun 1.4.4)` for a
/// cached verdict. The runtime rides with the platform because a verdict under
/// one Bun is not the verdict under another.
fn check_machine_clause(result: &serde_json::Value, disposition: &str) -> Option<String> {
    let executor = result.get("executor").filter(|value| !value.is_null())?;
    let name = executor.get("name").and_then(serde_json::Value::as_str)?;
    let described = [
        executor.get("os").and_then(serde_json::Value::as_str),
        result.get("runtime").and_then(serde_json::Value::as_str),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    let machine = if described.is_empty() {
        name.to_string()
    } else {
        format!("{name} ({})", described.join(", "))
    };
    Some(if disposition == "cached" || disposition == "recorded" {
        format!("reused from {machine}")
    } else {
        machine
    })
}

/// What the runner left out of a check result, as something the caller can act on.
fn incomplete_check_result(field: &str) -> String {
    format!("Cairn's runner left {field} out of its check result. Run the command again.")
}

/// Render one manual configured-check reply.
///
/// Three different things come back here and each has to read as itself: a
/// verdict about the tree, a run that produced NO verdict because Cairn's own
/// machinery failed, and a verdict Cairn holds but will not reuse. Returns the
/// text to print and whether the command succeeded.
fn render_check_run_response(raw: &str) -> Result<(String, bool), String> {
    let envelope: serde_json::Value = serde_json::from_str(raw)
        .map_err(|_| format!("invalid response from runner: {}", raw.trim_end()))?;
    if !envelope
        .get("ok")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        return Err(envelope
            .get("error")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("configured check failed")
            .to_string());
    }
    if let Some(conflict) = envelope.get("conflictsWithBase") {
        let text = |key: &str| conflict[key].as_str().unwrap_or("unknown");
        let paths = conflict["paths"]
            .as_array()
            .map(|paths| {
                paths
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default();
        return Ok((format!(
            "Conflicts with base: {}: branch `{}` at {} conflicts with base `{}` at {}{}; no test verdict (observation {})",
            envelope["suite"].as_str().unwrap_or("check"),
            text("branch"), text("head"), text("baseBranch"), text("baseCommit"),
            if paths.is_empty() { String::new() } else { format!(": {paths}") },
            envelope["handle"].as_str().unwrap_or("unknown"),
        ), false));
    }
    let result = envelope
        .get("result")
        .ok_or_else(|| incomplete_check_result("the check result"))?;
    let suite = result
        .get("checkName")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| incomplete_check_result("the check name"))?;
    let commit = result
        .get("commitSha")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| incomplete_check_result("the commit"))?;
    let short_commit = commit.get(..12).unwrap_or(commit);
    let disposition = result
        .get("disposition")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| incomplete_check_result("the disposition"))?;
    let cache_line = match disposition {
        "cached" => {
            "cache hit: suite input tree, verdict environment, schema, and reusable verdict matched"
        }
        "recorded" => {
            "answered from the record: a complete red is already recorded for this suite at this exact commit, so nothing was placed; --retry runs it afresh"
        }
        _ => {
            "cache miss: no reusable verdict matched suite input tree, verdict environment, and schema"
        }
    };
    // An inherited batch pin the suite's configuration overruled is stated
    // before anything else, so a lane that landed elsewhere says why.
    let cache = match result
        .get("placementNote")
        .and_then(serde_json::Value::as_str)
    {
        Some(note) => format!("{note}\n{cache_line}"),
        None => cache_line.to_string(),
    };
    let machine = check_machine_clause(result, disposition)
        .map(|machine| format!(" · {machine}"))
        .unwrap_or_default();

    // A verdict from a placement the request did not demand is not its
    // answer, whatever it says about the tree, so it never renders as one.
    if let Some(unmet) = result
        .get("placementUnmet")
        .and_then(serde_json::Value::as_str)
    {
        let observation = result
            .get("observationRef")
            .and_then(serde_json::Value::as_str)
            .map(|reference| format!(" · {reference}"))
            .unwrap_or_default();
        return Ok((
            format!(
                "{cache}\n⚠ {suite} has no verdict for the placement you asked for on \
                 {short_commit} ({disposition}){machine}{observation} — {unmet}. Run the \
                 command again."
            ),
            false,
        ));
    }

    // A run that produced no verdict is a fact about Cairn, never a red against
    // the tree, so it renders from its own named cause instead of a ✗ line.
    if let Some(no_verdict) = result.get("noVerdict").filter(|value| !value.is_null()) {
        let cause = no_verdict
            .get("cause")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("Cairn recorded no cause for this failure.");
        let kind = no_verdict.get("kind").and_then(serde_json::Value::as_str);
        if kind == Some("unknown_executor_name") {
            return Ok((
                format!("⚠ {suite} did not run at {short_commit}.\n{cause}"),
                false,
            ));
        }
        let headline = match kind {
            Some("suppressed") => {
                let after = no_verdict
                    .get("afterFailures")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or_default();
                format!(
                    "⚠ Cairn did not run {suite} at {short_commit}. Cairn stops a check after \
                     {after} infrastructure failures in a row. Ask an operator to read the cause \
                     below."
                )
            }
            Some("killed") => format!(
                "⚠ {suite} at {short_commit} was killed before it reached a verdict, so this \
                 is not a result about your change. Run the command again; if it is killed \
                 again, read the cause below."
            ),
            Some("empty") => format!(
                "⚠ {suite} at {short_commit} selected no tests, so it has no verdict about your \
                 change. The cause is below."
            ),
            Some("infrastructure") | None => format!(
                "⚠ Cairn ran {suite} at {short_commit} and got no verdict. Cairn's own machinery \
                 failed, so this says nothing about your change. Run the command again."
            ),
            Some(kind) => format!(
                "⚠ {suite} at {short_commit} ended without a verdict ({kind}). Read the cause \
                 below before treating it as a result about your change."
            ),
        };
        let reference = result
            .get("observationRef")
            .and_then(serde_json::Value::as_str)
            .map(|reference| format!("\n{reference}"))
            .unwrap_or_default();
        return Ok((format!("{cache}\n{headline}\n{cause}{reference}"), false));
    }

    let passed = result
        .get("passed")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| incomplete_check_result("the verdict"))?;
    let not_recorded = result
        .get("notRecorded")
        .and_then(serde_json::Value::as_str);
    if passed
        && !result
            .get("verified")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    {
        let reason = result
            .get("unverifiedReason")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("the runner supplied no coverage evidence");
        let reference = result
            .get("observationRef")
            .and_then(serde_json::Value::as_str)
            .map(|reference| format!(" · {reference}"))
            .unwrap_or_default();
        return Ok((
            format!(
                "{cache}\n⚠ {suite} is unverified on {short_commit} ({disposition}){machine} — {reason}{reference}"
            ),
            false,
        ));
    }
    let observation = match result
        .get("observationRef")
        .and_then(serde_json::Value::as_str)
    {
        Some(reference) => {
            let ran_at = result
                .get("ranAt")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("time unavailable");
            format!("{suite}@{short_commit} · {ran_at} · {reference}")
        }
        None => {
            let cause = not_recorded.ok_or_else(|| {
                incomplete_check_result("the observation recording failure cause")
            })?;
            format!("Cairn recorded no observation for this run: {cause}")
        }
    };
    // Recording failures are supplied by the producer that observed them. An
    // empty fingerprint is not evidence of any particular failure mode. A cause
    // already rendered beside a missing citation must not be repeated as a suffix.
    let reuse = match (
        not_recorded,
        result
            .get("observationRef")
            .and_then(serde_json::Value::as_str),
    ) {
        (Some(reason), Some(_)) => format!(" · {reason}"),
        (Some(_), None) => String::new(),
        (None, _)
            if passed
                && !result
                    .get("reusable")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false) =>
        {
            " · Cairn will not reuse this verdict".to_string()
        }
        (None, _) => String::new(),
    };
    // A fast-tier or related-selection verdict names its population on the
    // verdict line itself, so a green there never reads as a whole-suite one.
    let tier = ["tier", "selection"]
        .iter()
        .filter_map(|key| result.get(*key).and_then(serde_json::Value::as_str))
        .map(|population| format!(" · {population}"))
        .collect::<String>();
    Ok((
        format!(
            "{cache}\n{suite} {} on {short_commit} ({disposition}){machine}{tier} · {observation}{reuse}",
            if passed { "✓" } else { "✗" }
        ),
        passed,
    ))
}

/// File one check request per suite and exit. Nothing waits here: the
/// request is durable from the moment it is filed, and an agent waits for it
/// with the `waitFor` line printed for each.
pub(crate) async fn run_cli_check(
    suites: Vec<String>,
    branch: Option<String>,
    retry: bool,
    full: bool,
    os: Option<String>,
    executor: Option<String>,
) -> i32 {
    if env::var("CAIRN_RUN_ID")
        .ok()
        .filter(|run| !run.is_empty())
        .is_none()
    {
        eprintln!("cairn check run: {CHECK_RUN_NEEDS_A_RUN}");
        return 2;
    }
    let placement = check_placement(os, executor, env::var(BATCH_EXECUTOR_ENV).ok());
    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        return 2;
    }
    let client = build_cli_client(callback_url);
    let outcome = client
        .callback(&check_request_filing(
            &client,
            &suites,
            branch,
            retry,
            full,
            placement.as_ref(),
        ))
        .await;
    if !outcome.transport_ok {
        eprintln!("cairn check run: {}", outcome.result.trim_end());
        return 2;
    }
    match filing_result(&outcome) {
        Ok(filing) => {
            for request in &filing.requests {
                println!("{}", filed_request_line(request));
            }
            for reason in &filing.refused {
                eprintln!("cairn check run: refused {reason}");
            }
            if filing.refused.is_empty() {
                0
            } else {
                2
            }
        }
        Err(error) => {
            eprintln!("cairn check run: {error}");
            2
        }
    }
}

/// Follow one check request to its answer, for a person at a terminal. An
/// agent waits with `run` waitFor instead, which holds nothing.
pub(crate) async fn run_cli_check_watch(request: String) -> i32 {
    if let Some(refusal) = watch_refusal(env::var("CAIRN_RUN_ID").ok().as_deref(), &request) {
        eprintln!("cairn check watch: {refusal}");
        return 2;
    }
    if !(request.starts_with("cairn://") && request.contains("/check-requests/")) {
        eprintln!("cairn check watch: pass the check request URI cairn check run printed (cairn://p/PROJECT/check-requests/<id>)");
        return 2;
    }
    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        eprintln!("cairn check watch: stopped waiting; resume with cairn check watch {request}");
        return 2;
    }
    let client = build_cli_client(callback_url);
    follow_check_runs(&client, &[("check".into(), request)], 0).await
}

/// Exit 1 requires an observed failed check. Exit 2 means the requested
/// evidence was not obtained, including an abandoned or broken observation.
async fn follow_check_runs(
    client: &CairnMcpServer,
    started: &[(String, String)],
    exit_code: i32,
) -> i32 {
    let stop = stop_requested();
    tokio::pin!(stop);
    follow_check_runs_until_stop(client, started, exit_code, &mut stop).await
}

async fn follow_check_runs_until_stop(
    client: &CairnMcpServer,
    started: &[(String, String)],
    exit_code: i32,
    stop: &mut (impl std::future::Future<Output = i32> + Unpin),
) -> i32 {
    follow_check_runs_reporting(client, started, exit_code, stop, |line| {
        eprintln!("cairn check watch: {line}");
    })
    .await
}

async fn follow_check_runs_reporting(
    client: &CairnMcpServer,
    started: &[(String, String)],
    mut exit_code: i32,
    stop: &mut (impl std::future::Future<Output = i32> + Unpin),
    mut report: impl FnMut(String),
) -> i32 {
    use futures::{stream::FuturesUnordered, StreamExt};

    let states: Vec<_> = started
        .iter()
        .map(|_| std::sync::Mutex::new(None))
        .collect();
    let mut unsettled = vec![true; started.len()];
    let mut follows: FuturesUnordered<_> = started
        .iter()
        .zip(&states)
        .enumerate()
        .map(|(index, ((suite, handle), last))| async move {
            (index, watch_check_run(client, suite, handle, last).await)
        })
        .collect();
    while !follows.is_empty() {
        let (index, final_response) = tokio::select! {
            settled = follows.next() => settled.expect("an outstanding check"),
            code = &mut *stop => {
                let now = unix_now_ms();
                for (index, (suite, handle)) in started.iter().enumerate() {
                    if unsettled[index] {
                        let last = states[index]
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        report(check_run_stop_line(last.as_ref(), suite, handle, now));
                    }
                }
                // The signal describes this client, never a backend verdict.
                return code;
            }
        };
        unsettled[index] = false;
        let (suite, handle) = &started[index];
        let final_response = match final_response {
            Ok(response) => response,
            Err(error) => {
                let last = states[index]
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                report(format!(
                    "{error}\n{}",
                    check_run_stop_line(last.as_ref(), suite, handle, unix_now_ms())
                ));
                exit_code = 2;
                continue;
            }
        };
        match render_check_run_response(&final_response) {
            Ok((summary, passed)) => {
                println!("{summary}");
                exit_code = exit_code.max(check_response_exit_code(&final_response, passed));
            }
            Err(error) => {
                report(format!(
                    "{error}\n{}",
                    check_run_stop_line(None, suite, handle, unix_now_ms())
                ));
                exit_code = 2;
            }
        }
    }
    exit_code
}

fn check_response_exit_code(raw: &str, passed: bool) -> i32 {
    if passed {
        return 0;
    }
    let value: serde_json::Value = serde_json::from_str(raw).unwrap_or_default();
    let result = &value["result"];
    if result["passed"] == false
        && result["noVerdict"].is_null()
        && result["placementUnmet"].is_null()
    {
        1
    } else {
        2
    }
}

/// How often a waiting `cairn check run` restates where its check stands. A
/// requester can be killed without warning (a run item's timeout, SIGKILL), so
/// this bounds how stale the last line it printed can be.
const CHECK_RUN_HEARTBEAT: Duration = Duration::from_secs(10 * 60);

/// Where one manual check stands, as its requester last observed it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckWatch {
    state: String,
    diagnostic: String,
    executor: Option<String>,
    since_unix_ms: Option<u64>,
}

impl CheckWatch {
    /// `None` for a settled observation.
    fn from_observation(observation: &serde_json::Value) -> Option<Self> {
        let state = observation.get("state")?.as_str()?;
        if !matches!(state, "queued" | "running" | "parked") {
            return None;
        }
        let text = |key: &str| {
            observation
                .get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        };
        Some(Self {
            state: state.to_string(),
            diagnostic: text("diagnostic").unwrap_or_else(|| state.to_string()),
            executor: text("executor"),
            since_unix_ms: observation
                .get("sinceUnixMs")
                .and_then(serde_json::Value::as_u64),
        })
    }

    /// The state, the machine, or the start time moved since `previous`.
    fn is_news_after(&self, previous: Option<&Self>) -> bool {
        previous.is_none_or(|previous| {
            previous.state != self.state
                || previous.executor != self.executor
                || previous.since_unix_ms != self.since_unix_ms
        })
    }

    /// Where the check stands, for a line that may be the last one printed:
    /// `RUNNING on fedora since 09:48:09Z (1h10m elapsed)`.
    fn standing(&self, now_unix_ms: u64) -> String {
        let state = self.state.to_uppercase();
        match (&self.executor, self.since_unix_ms) {
            (Some(executor), Some(since)) if self.state == "running" => format!(
                "{state} on {executor} since {} ({} elapsed)",
                clock_utc(since),
                describe_elapsed(now_unix_ms.saturating_sub(since)),
            ),
            (_, Some(since)) => format!(
                "{state} since {} ({} elapsed): {}",
                clock_utc(since),
                describe_elapsed(now_unix_ms.saturating_sub(since)),
                self.diagnostic,
            ),
            (_, None) => format!("{state}: {}", self.diagnostic),
        }
    }

    fn heartbeat_line(&self, suite: &str, now_unix_ms: u64) -> String {
        format!("{suite} is still {}", self.standing(now_unix_ms))
    }
}

fn check_run_stop_line(
    last: Option<&CheckWatch>,
    suite: &str,
    handle: &str,
    now_unix_ms: u64,
) -> String {
    let standing = last.map_or_else(
        || "was started".to_string(),
        |watch| format!("is {}", watch.standing(now_unix_ms)),
    );
    format!(
        "stopped waiting; {suite} {standing}; stopping this client does not stop the check (request {handle}); read its outcome with: cairn check watch {handle}"
    )
}

/// Poll one observation until it settles, or return why observation stopped.
/// `last` always holds the latest unsettled
/// observation, for the line printed if the wait is abandoned.
async fn watch_check_run(
    client: &CairnMcpServer,
    suite: &str,
    handle: &str,
    last: &std::sync::Mutex<Option<CheckWatch>>,
) -> Result<String, String> {
    let mut last_printed = tokio::time::Instant::now();
    loop {
        let status = client
            .callback(&check_run_status_request(client, handle))
            .await;
        if !status.transport_ok {
            return Err(status.result.trim_end().to_string());
        }
        if let Some(class) = status.refusal {
            return Err(refused_read(&status.result, Some(class)));
        }
        let observation = parse_check_run_observation(&status.result)?;
        if let Some(watch) = CheckWatch::from_observation(&observation) {
            let mut last = last
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if watch.is_news_after(last.as_ref()) {
                eprintln!("cairn check watch: {suite}: {}", watch.diagnostic);
                last_printed = tokio::time::Instant::now();
            } else if last_printed.elapsed() >= CHECK_RUN_HEARTBEAT {
                eprintln!(
                    "cairn check watch: {}",
                    watch.heartbeat_line(suite, unix_now_ms())
                );
                last_printed = tokio::time::Instant::now();
            }
            *last = Some(watch);
        }
        match observation.get("state").and_then(serde_json::Value::as_str) {
            Some("complete") => {
                return Ok(serde_json::json!({
                    "ok": true,
                    "result": observation.get("result").cloned().unwrap_or_default()
                })
                .to_string())
            }
            Some("conflictsWithBase") => {
                return Ok(serde_json::json!({
                    "ok": true, "conflictsWithBase": observation,
                    "suite": suite, "handle": handle,
                })
                .to_string());
            }
            Some("failed") => {
                return Err(observation
                    .get("error")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("the check request ended without a result")
                    .to_string());
            }
            // Neither is a verdict, and neither is a failed check: the lane
            // was withdrawn, or the machine running it is gone.
            Some("cancelled") => {
                return Err(format!(
                    "no verdict: {}",
                    observation["reason"].as_str().unwrap_or("cancelled")
                ));
            }
            Some("lost") => {
                return Err(format!(
                    "lost, no verdict and not a failed check: {}",
                    observation["evidence"]
                        .as_str()
                        .unwrap_or("its lane is gone")
                ));
            }
            Some("regenerationPending") => {
                return Err(
                    "no verdict owed: the branch conflicts with its base only in regenerable paths"
                        .to_string(),
                );
            }
            _ => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

/// Resolves when this process is asked to stop, with the exit code a process
/// ended by that signal reports: 130 for Ctrl-C, 143 for SIGTERM. SIGKILL
/// cannot be caught, which is why [`CHECK_RUN_HEARTBEAT`] exists. A signal that
/// cannot be registered never resolves, rather than reading as a request to
/// stop.
async fn stop_requested() -> i32 {
    const INTERRUPTED: i32 = 130;
    async fn interrupted() {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
    #[cfg(unix)]
    {
        const TERMINATED: i32 = 143;
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            return tokio::select! {
                () = interrupted() => INTERRUPTED,
                _ = terminate.recv() => TERMINATED,
            };
        }
    }
    interrupted().await;
    INTERRUPTED
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// `09:48:09Z`, the form the runner's own check diagnostics use.
fn clock_utc(unix_ms: u64) -> String {
    let seconds = unix_ms / 1_000 % 86_400;
    format!(
        "{:02}:{:02}:{:02}Z",
        seconds / 3_600,
        seconds % 3_600 / 60,
        seconds % 60
    )
}

fn describe_elapsed(elapsed_ms: u64) -> String {
    let seconds = elapsed_ms / 1_000;
    match (seconds / 3_600, seconds % 3_600 / 60) {
        (0, 0) => format!("{seconds}s"),
        (0, minutes) => format!("{minutes}m"),
        (hours, minutes) => format!("{hours}h{minutes}m"),
    }
}

/// `cairn write`: the exit code [`tool_result_exit_code`] gives.
pub(crate) async fn run_cli_change(json: Option<String>, commit_msg: Option<String>) -> i32 {
    let raw = match json {
        Some(j) => j,
        None => {
            use std::io::Read;
            let mut buf = String::new();
            if std::io::stdin().read_to_string(&mut buf).is_err() {
                eprintln!("cairn write: failed to read JSON from stdin");
                return 1;
            }
            buf
        }
    };
    let mut input = match parse_change_input(&raw) {
        Ok(input) => input,
        Err(e) => {
            eprintln!("{}", invalid_write_json(&e));
            return 1;
        }
    };
    if commit_msg.is_some() {
        input.commit_msg = commit_msg;
    }
    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        return 1;
    }
    cli_change(&build_cli_client(callback_url), input).await
}

async fn cli_change(client: &CairnMcpServer, input: ChangeInput) -> i32 {
    match client.write_cli(Parameters(input)).await {
        Ok(result) => tool_result_exit_code(&result),
        Err(e) => {
            eprintln!("cairn write failed: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// While a person's stop stands, an agent or CLI call to the local runner
    /// learns that state and who can lift it, not a connection error. A remote
    /// callback is never explained by this machine's stop.
    #[test]
    fn a_local_runner_stopped_by_a_person_is_named_as_stopped() {
        let stop = cairn_common::operator_stop::OperatorStop {
            at_unix_ms: 1_000,
            via: "the Cairn app's quit dialog".to_string(),
        };
        for local in [
            "http://127.0.0.1:3849/api/mcp",
            "http://localhost:3849/api/mcp",
            "http://[::1]:3849/api/mcp",
        ] {
            let refusal = stop_explanation_for(local, Some(stop.clone()), 61_000)
                .unwrap_or_else(|| panic!("{local} is the local runner"));
            assert!(refusal.contains("is stopped"), "{refusal}");
            assert!(refusal.contains("cairn-orch start"), "{refusal}");
        }
        assert_eq!(
            stop_explanation_for("https://runner.example.com/api/mcp", Some(stop), 61_000),
            None
        );
        assert_eq!(
            stop_explanation_for("http://127.0.0.1:3849/api/mcp", None, 61_000),
            None
        );
    }

    #[test]
    fn explicit_relay_callback_and_capability_win_unchanged() {
        let callback = "http://127.0.0.1:49152/api/mcp".to_string();

        assert_eq!(select_callback_url(Some(callback.clone())), callback);
    }

    #[test]
    fn unconfigured_shell_retains_local_runner_fallbacks() {
        assert_eq!(select_callback_url(None), default_callback_url());
    }

    #[test]
    fn an_unparseable_write_says_the_shape_it_expected() {
        let error = parse_change_input("{not json").unwrap_err();
        let message = invalid_write_json(&error);
        assert!(
            message.starts_with("cairn write: invalid JSON: "),
            "{message}"
        );
        assert!(message.contains("Payload shape:"), "{message}");
        assert!(message.contains("`actions` block"), "{message}");
        // The example the hint offers is itself a write that parses.
        let example = WRITE_PAYLOAD_HELP
            .split("--json '")
            .nth(1)
            .and_then(|rest| rest.split('\'').next())
            .expect("the hint carries a --json example");
        let input = parse_change_input(example).expect("the example parses");
        assert_eq!(input.changes.map(|changes| changes.len()), Some(1));
    }

    #[test]
    fn fold_cli_scope_folds_single_target() {
        let paths = fold_cli_scope(&["file:x.rs".to_string()], Some(10), Some(20)).unwrap();
        assert_eq!(paths, vec!["file:x.rs?offset=10&limit=20".to_string()]);
    }

    #[test]
    fn fold_cli_scope_appends_with_ampersand_when_query_present() {
        let paths = fold_cli_scope(&["file:x.rs?grep=foo".to_string()], Some(10), None).unwrap();
        assert_eq!(paths, vec!["file:x.rs?grep=foo&offset=10".to_string()]);
    }

    #[test]
    fn fold_cli_scope_passes_targets_through_without_flags() {
        let targets = vec!["file:a.rs".to_string(), "file:b.rs".to_string()];
        let paths = fold_cli_scope(&targets, None, None).unwrap();
        assert_eq!(paths, targets);
    }

    #[test]
    fn fold_cli_scope_rejects_flags_with_multiple_targets() {
        let targets = vec!["file:a.rs".to_string(), "file:b.rs".to_string()];
        let err = fold_cli_scope(&targets, Some(10), None).unwrap_err();
        assert!(err.contains("exactly one target"));
    }

    fn filing_client() -> CairnMcpServer {
        fixed_server(
            "http://localhost".into(),
            "/repo".into(),
            Some("run-1".into()),
            None,
        )
    }

    /// `cairn check run` is one write to the run's own node's checks: every
    /// suite in one append, and nothing else.
    #[test]
    fn check_run_is_one_write_to_the_nodes_checks() {
        let request = check_request_filing(
            &filing_client(),
            &["rust-tests".into(), "lint".into()],
            None,
            false,
            false,
            None,
        );
        assert_eq!(request.tool, "write");
        assert_eq!(request.run_id.as_deref(), Some("run-1"));
        let change = &request.payload["changes"][0];
        assert_eq!(change["target"], "cairn:~/checks");
        assert_eq!(change["mode"], "append");
        assert_eq!(
            change["payload"],
            serde_json::json!({ "suites": ["rust-tests", "lint"] })
        );
        let retried = check_request_filing(
            &filing_client(),
            &["rust-tests".into()],
            Some("main@origin".into()),
            true,
            false,
            None,
        );
        assert_eq!(
            retried.payload["changes"][0]["payload"],
            serde_json::json!({ "suites": ["rust-tests"], "revision": "main@origin", "retry": true })
        );
        let full = check_request_filing(
            &filing_client(),
            &["rust-tests".into()],
            None,
            false,
            true,
            None,
        );
        assert_eq!(
            full.payload["changes"][0]["payload"],
            serde_json::json!({ "suites": ["rust-tests"], "selection": "full" })
        );
    }

    /// The filing prints each request's address and the exact wait that holds
    /// nothing; a verdict the ledger already had is printed instead.
    #[test]
    fn check_run_prints_each_request_and_its_wait_line() {
        let report = serde_json::json!({"applied":[{"index":0,"data":{"requests":[
            {"id":"a","uri":"cairn://p/proj/check-requests/a","suite":"rust-lint","state":"queued","joined":false,"verdict":null},
            {"id":"b","uri":"cairn://p/proj/check-requests/b","suite":"lint","state":"recorded","joined":false,"verdict":"recorded passed (cached), cairn://p/proj/check-observations/x","carry":"a review wave is active on this head"}
        ], "refused":["rust-tests: cannot produce a verdict on macos"]}}]})
        .to_string();
        let filing = filed_requests(&report).unwrap();
        assert_eq!(
            filing.refused,
            ["rust-tests: cannot produce a verdict on macos"]
        );
        let requests = filing.requests;
        let queued = filed_request_line(&requests[0]);
        assert!(
            queued.contains("cairn://p/proj/check-requests/a is queued"),
            "{queued}"
        );
        assert!(
            queued.contains(
                "run({commands:[{waitFor:{kind:\"checks\",ref:\"cairn://p/proj/check-requests/a\",on:\"verdict\"}}]})"
            ),
            "{queued}"
        );
        let recorded = filed_request_line(&requests[1]);
        assert!(recorded.contains("recorded passed (cached)"), "{recorded}");
        assert!(!recorded.contains("waitFor"), "{recorded}");
        assert!(
            recorded.contains("a review wave is active on this head"),
            "{recorded}"
        );

        let refused = serde_json::json!({"applied":[],"failures":[{"index":0,"error":"configured suite name must not be empty"}]}).to_string();
        assert_eq!(
            filed_requests(&refused).unwrap_err(),
            "configured suite name must not be empty"
        );
    }

    /// Waiting inside an agent's batch is the wrapper this replaced: refused,
    /// naming the wait that holds nothing.
    #[test]
    fn check_watch_refuses_inside_an_agent_batch_and_names_the_wait() {
        let uri = "cairn://p/proj/check-requests/a";
        let refusal = watch_refusal(Some("run-1"), uri).unwrap();
        assert!(
            refusal.contains("holds a slot and your branch"),
            "{refusal}"
        );
        assert!(refusal.contains(&wait_line(uri)), "{refusal}");
        assert_eq!(watch_refusal(None, uri), None);
        assert_eq!(watch_refusal(Some(""), uri), None);
    }

    #[test]
    fn check_placement_prefers_an_explicit_flag_then_the_batch_pin() {
        let pinned = Some(r#"{"os":"linux"}"#.to_string());
        let explicit = check_placement(None, Some("bgsrv".into()), pinned.clone()).unwrap();
        assert_eq!(explicit.source, CheckSelectorSource::Explicit);
        assert_eq!(explicit.selector.name.as_deref(), Some("bgsrv"));
        assert_eq!(explicit.selector.os, None);

        let inherited = check_placement(None, None, pinned).unwrap();
        assert_eq!(inherited.source, CheckSelectorSource::Inherited);
        assert_eq!(inherited.selector.os.as_deref(), Some("linux"));

        assert_eq!(check_placement(None, None, None), None);
        assert_eq!(
            check_placement(None, None, Some("not json".into())),
            None,
            "an unparseable inherited pin is ignored, never refused"
        );
        assert_eq!(
            check_placement(
                None,
                None,
                Some(r#"{"requiredToolchains":["rust"]}"#.into())
            ),
            None,
            "a pin with no name or platform carries nothing to inherit"
        );
    }

    #[test]
    fn check_run_filing_carries_the_selector_and_its_source() {
        let suites = ["rust-tests".to_string()];
        let placement = check_placement(Some("linux".into()), None, None).unwrap();
        let request = check_request_filing(
            &filing_client(),
            &suites,
            None,
            false,
            false,
            Some(&placement),
        );
        assert_eq!(
            request.payload["changes"][0]["payload"],
            serde_json::json!({
                "suites": ["rust-tests"],
                "executor": { "os": "linux" },
                "selectorSource": "explicit"
            })
        );
        let inherited = check_placement(None, None, Some(r#"{"name":"fedora"}"#.into())).unwrap();
        let request = check_request_filing(
            &filing_client(),
            &suites,
            None,
            false,
            false,
            Some(&inherited),
        );
        let filing = &request.payload["changes"][0]["payload"];
        assert_eq!(filing["selectorSource"], "inherited");
        assert_eq!(filing["executor"], serde_json::json!({ "name": "fedora" }));
    }

    /// Watching reads the request resource as JSON; it never files anything.
    #[test]
    fn check_watch_reads_the_request_resource_as_json() {
        let request = check_run_status_request(&filing_client(), "cairn://p/proj/check-requests/a");
        assert_eq!(request.tool, "read");
        assert_eq!(
            request.payload,
            serde_json::json!({ "path": "cairn://p/proj/check-requests/a?format=json" })
        );
    }

    struct CheckPolls(std::sync::Mutex<std::collections::VecDeque<(bool, String)>>);

    impl cairn_mcp_server::CallbackSink for CheckPolls {
        fn describe(&self) -> &str {
            "manual check test"
        }

        fn call<'a>(
            &'a self,
            request: &'a CallbackRequest,
        ) -> cairn_mcp_server::BoxFuture<'a, cairn_mcp_server::CallbackOutcome> {
            Box::pin(async move {
                assert_eq!(request.tool, "read", "watch must never start work");
                assert!(request.payload["path"]
                    .as_str()
                    .is_some_and(|path| path.ends_with("?format=json")));
                let (transport_ok, result) = self.0.lock().unwrap().pop_front().expect("one poll");
                cairn_mcp_server::CallbackOutcome {
                    result,
                    transport_ok,
                    reminders: Vec::new(),
                    failure: None,
                    refusal: None,
                }
            })
        }
    }

    fn check_poll_client(responses: Vec<(bool, String)>) -> CairnMcpServer {
        CairnMcpServer::new(
            std::sync::Arc::new(CheckPolls(std::sync::Mutex::new(responses.into()))),
            cairn_mcp_server::Caller::Fixed {
                run_id: Some("run-1".into()),
                cwd: "/repo".into(),
            },
        )
    }

    fn settled_check(passed: bool) -> String {
        serde_json::json!({
            "ok": true, "observation": {
                "state": "complete", "result": {
                    "checkName": "validator", "commitSha": "1234567890abcdef",
                    "disposition": "fresh", "passed": passed, "verified": true,
                    "reusable": true, "observationRef": "cairn://p/cairn/check-observations/1234567890abcdef12345678"
                }
            }
        }).to_string()
    }

    #[tokio::test]
    async fn check_run_interruption_names_every_unsettled_suite_and_its_latest_state() {
        struct ConcurrentPolls;
        impl cairn_mcp_server::CallbackSink for ConcurrentPolls {
            fn describe(&self) -> &str {
                "concurrent check follow test"
            }

            fn call<'a>(
                &'a self,
                request: &'a CallbackRequest,
            ) -> cairn_mcp_server::BoxFuture<'a, cairn_mcp_server::CallbackOutcome> {
                Box::pin(async move {
                    let handle = request.payload["path"]
                        .as_str()
                        .unwrap()
                        .trim_end_matches("?format=json");
                    let result = match handle {
                        "request-fast" => settled_check(true),
                        "request-slow" | "request-other" => serde_json::json!({
                            "ok": true,
                            "observation": {
                                "state": "running",
                                "executor": format!("machine-{handle}"),
                                "sinceUnixMs": CLAIMED_AT,
                                "diagnostic": "running"
                            }
                        })
                        .to_string(),
                        _ => panic!("unexpected handle {handle}"),
                    };
                    cairn_mcp_server::CallbackOutcome {
                        result,
                        transport_ok: true,
                        reminders: Vec::new(),
                        failure: None,
                        refusal: None,
                    }
                })
            }
        }

        for code in [130, 143] {
            let client = CairnMcpServer::new(
                std::sync::Arc::new(ConcurrentPolls),
                cairn_mcp_server::Caller::Fixed {
                    run_id: Some("run-1".into()),
                    cwd: "/repo".into(),
                },
            );
            let stop = async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                code
            };
            tokio::pin!(stop);
            let mut lines = Vec::new();
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                follow_check_runs_reporting(
                    &client,
                    &[
                        ("slow".into(), "request-slow".into()),
                        ("other".into(), "request-other".into()),
                        ("fast".into(), "request-fast".into()),
                    ],
                    0,
                    &mut stop,
                    |line| lines.push(line),
                ),
            )
            .await
            .expect("stopping a client must not wait for its checks");
            assert_eq!(result, code);
            assert_eq!(lines.len(), 2, "{lines:?}");
            for (suite, handle) in [("slow", "request-slow"), ("other", "request-other")] {
                let line = lines
                    .iter()
                    .find(|line| line.contains(&format!("{suite} is RUNNING")))
                    .unwrap();
                assert!(line.contains(&format!("machine-{handle}")), "{line}");
                assert!(
                    line.contains(&format!("cairn check watch {handle}")),
                    "{line}"
                );
            }
            assert!(lines.iter().all(|line| !line.contains("request-fast")));
        }
    }

    #[tokio::test]
    async fn check_run_a_lost_wait_is_not_a_failed_check() {
        for response in [
            (true, "Refused: callback context expired".into()),
            (false, "Error calling runner: connection lost".into()),
            (
                true,
                r#"{"ok":false,"error":"observation unavailable"}"#.into(),
            ),
        ] {
            let client = check_poll_client(vec![response]);
            assert_eq!(
                follow_check_runs(&client, &[("validator".into(), "request-1".into())], 0).await,
                2
            );
        }
    }

    #[tokio::test]
    async fn check_run_conflicts_with_base_names_coordinates_and_exits_two() {
        let response = serde_json::json!({
            "ok": true,
            "observation": {
                "state": "conflictsWithBase",
                "branch": "agent/branch", "head": "literal-head",
                "baseBranch": "stacked-parent", "baseCommit": "current-base",
                "paths": ["src/one.rs", "src/two.rs"]
            }
        })
        .to_string();
        assert_eq!(
            parse_check_run_observation(&response).unwrap()["state"],
            "conflictsWithBase"
        );
        let client = check_poll_client(vec![(true, response.clone())]);
        let terminal = watch_check_run(
            &client,
            "rust-tests",
            "request-1",
            &std::sync::Mutex::new(None),
        )
        .await
        .unwrap();
        let (error, passed) = render_check_run_response(&terminal).unwrap();
        assert!(!passed);
        assert_eq!(check_response_exit_code(&terminal, passed), 2);
        assert!(!error.contains("stopped waiting"));
        for expected in [
            "Conflicts with base",
            "agent/branch",
            "literal-head",
            "stacked-parent",
            "current-base",
            "src/one.rs",
            "src/two.rs",
            "no test verdict",
        ] {
            assert!(error.contains(expected), "{error}");
        }
        let client = check_poll_client(vec![(true, response)]);
        assert_eq!(
            follow_check_runs(&client, &[("rust-tests".into(), "request-1".into())], 0).await,
            2
        );
    }

    #[tokio::test]
    async fn check_run_a_lost_request_is_not_a_check_failure() {
        let response = serde_json::json!({
            "ok": true,
            "observation": {
                "state": "lost",
                "evidence": "lost on bginf-sp2 (request r attempt a); last sign of life 2026-11-17 09:14:00Z: its first report does not list the request"
            }
        }).to_string();
        let client = check_poll_client(vec![(true, response.clone())]);
        let last = std::sync::Mutex::new(None);
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            watch_check_run(&client, "rust-tests", "request-1", &last),
        )
        .await
        .expect("a lost request must terminate the wait")
        .unwrap_err();
        assert!(error.contains("not a failed check"), "{error}");
        assert!(error.contains("bginf-sp2"), "{error}");

        let client = check_poll_client(vec![(true, response)]);
        assert_eq!(
            follow_check_runs(&client, &[("rust-tests".into(), "request-1".into())], 0).await,
            2
        );
        let recovery = check_run_stop_line(None, "rust-tests", "request-1", unix_now_ms());
        assert!(recovery.contains("stopped waiting"));
        assert!(recovery.contains("cairn check watch request-1"));
    }

    #[tokio::test]
    async fn check_run_a_missing_outcome_takes_precedence_over_an_observed_red() {
        let client = check_poll_client(vec![
            (true, settled_check(false)),
            (false, "connection lost".into()),
        ]);
        assert_eq!(
            follow_check_runs(
                &client,
                &[
                    ("validator".into(), "request-1".into()),
                    ("tests".into(), "request-2".into()),
                ],
                0
            )
            .await,
            2
        );
    }

    #[tokio::test]
    async fn check_run_only_an_observed_red_exits_one() {
        for (passed, expected) in [(true, 0), (false, 1)] {
            let client = check_poll_client(vec![(true, settled_check(passed))]);
            assert_eq!(
                follow_check_runs(&client, &[("validator".into(), "request-1".into())], 0).await,
                expected
            );
        }
    }

    #[test]
    fn check_run_no_verdict_exits_two() {
        let response = serde_json::json!({"result": {
            "passed": false, "noVerdict": {"kind":"infrastructure", "cause":"machine lost"}
        }})
        .to_string();
        assert_eq!(check_response_exit_code(&response, false), 2);
        assert_eq!(
            check_response_exit_code(r#"{"result":{"passed":true,"verified":false}}"#, false),
            2
        );
    }

    #[test]
    fn check_run_invalid_observation_keeps_the_runner_body() {
        let body = "{ok: maybe}";
        let error = parse_check_run_observation(body).unwrap_err();
        assert!(error.contains("invalid observation response"), "{error}");
        assert!(error.contains(body), "{error}");

        // A body with no object in it is a refusal, and says so verbatim.
        let refused = "Refused: callback context expired";
        let error = parse_check_run_observation(refused).unwrap_err();
        assert!(error.starts_with("the runner refused this read"), "{error}");
        assert!(error.ends_with(refused), "{error}");
        assert!(!error.contains("invalid observation"), "{error}");
    }

    /// The fence's own sentence for a terminal whose run had finalized
    /// (cairn/5944 on bgsrv-ub2), as an older runner sends it: prose in
    /// `result`, with no refusal class.
    const FINALIZED_REFUSAL: &str = "This run is no longer served. This run has already been finalized, so nothing is recording this session's transcript.";

    /// cairn/6113: a filing the runner refused says nothing was filed and no
    /// check started, then gives the refusal verbatim, never as a parse error.
    #[test]
    fn check_run_a_refused_filing_prints_the_refusal_and_says_nothing_started() {
        let error = filed_requests(FINALIZED_REFUSAL).unwrap_err();
        assert!(error.starts_with("nothing was filed"), "{error}");
        assert!(error.contains("no check started"), "{error}");
        assert!(error.ends_with(FINALIZED_REFUSAL), "{error}");
        for parse_error in ["invalid", "expected value", "\\\""] {
            assert!(!error.contains(parse_error), "{error}");
        }
    }

    /// The typed class decides, whatever the text looks like, and is named.
    #[test]
    fn check_run_a_typed_refusal_is_read_before_the_report() {
        let outcome = cairn_mcp_server::CallbackOutcome {
            result: "{\"applied\":[]} looks like a report but is a refusal".into(),
            transport_ok: true,
            refusal: Some(cairn_common::protocol::RefusalClass::JobEnded),
            ..Default::default()
        };
        let error = filing_result(&outcome).unwrap_err();
        assert!(
            error.starts_with("nothing was filed: the runner refused the request (job_ended)"),
            "{error}"
        );
        assert!(
            error.ends_with("looks like a report but is a refusal"),
            "{error}"
        );

        let filed = cairn_mcp_server::CallbackOutcome {
            result: serde_json::json!({"applied":[{"index":0,"data":{"requests":[{"uri":"u"}]}}]})
                .to_string(),
            transport_ok: true,
            ..Default::default()
        };
        assert_eq!(filing_result(&filed).unwrap().requests.len(), 1);
    }

    /// A sink that answers every call with one refusal.
    struct Refusing(Option<cairn_common::protocol::RefusalClass>);

    impl cairn_mcp_server::CallbackSink for Refusing {
        fn describe(&self) -> &str {
            "refusing test sink"
        }

        fn call<'a>(
            &'a self,
            _: &'a CallbackRequest,
        ) -> cairn_mcp_server::BoxFuture<'a, cairn_mcp_server::CallbackOutcome> {
            Box::pin(async move {
                cairn_mcp_server::CallbackOutcome {
                    result: FINALIZED_REFUSAL.into(),
                    transport_ok: true,
                    refusal: self.0,
                    ..Default::default()
                }
            })
        }
    }

    /// cairn/6113: a `cairn read` or `cairn write` the runner refused exits 2,
    /// whatever the refusal's sentence looks like, so a script never takes a
    /// refused mutation for a done one.
    #[tokio::test]
    async fn a_refused_read_or_write_exits_two() {
        let client = CairnMcpServer::new(
            std::sync::Arc::new(Refusing(Some(
                cairn_common::protocol::RefusalClass::RunNotServed,
            ))),
            cairn_mcp_server::Caller::Fixed {
                run_id: Some("run-1".into()),
                cwd: "/repo".into(),
            },
        );
        let read = ReadFileInput::for_paths(vec!["cairn:~/todos".into()]);
        assert_eq!(cli_read(&client, read).await, 2);
        let change = parse_change_input(
            r#"{"changes":[{"target":"cairn:~/todos","mode":"append","payload":{"todos":[{"content":"x","status":"pending"}]}}]}"#,
        )
        .unwrap();
        assert_eq!(cli_change(&client, change).await, 2);
    }

    /// A refused poll ends the wait with the refusal and the way back to the
    /// check, which a refused read does not stop; typed or not, exit 2.
    #[tokio::test]
    async fn check_run_a_refused_poll_keeps_the_handle_and_names_the_watch() {
        for class in [
            None,
            Some(cairn_common::protocol::RefusalClass::RunNotServed),
        ] {
            let client = CairnMcpServer::new(
                std::sync::Arc::new(Refusing(class)),
                cairn_mcp_server::Caller::Fixed {
                    run_id: Some("run-1".into()),
                    cwd: "/repo".into(),
                },
            );
            let mut lines = Vec::new();
            let code = follow_check_runs_reporting(
                &client,
                &[("rust-tests".into(), "request-1".into())],
                0,
                &mut std::future::pending::<i32>(),
                |line| lines.push(line),
            )
            .await;
            assert_eq!(code, 2, "{lines:?}");
            let report = lines.join("\n");
            assert!(report.contains("the runner refused this read"), "{report}");
            assert!(report.contains(FINALIZED_REFUSAL), "{report}");
            assert!(
                report.contains("does not stop the check (request request-1)"),
                "{report}"
            );
            assert!(report.contains("cairn check watch request-1"), "{report}");
            assert!(!report.contains("invalid observation"), "{report}");
            if class.is_some() {
                assert!(report.contains("(run_not_served)"), "{report}");
            }
        }
    }

    #[test]
    fn check_run_unknown_handle_is_terminal() {
        let error = parse_check_run_observation(
            r#"{"ok":false,"error":"manual check observation missing is unknown or expired"}"#,
        )
        .unwrap_err();
        assert!(error.contains("unknown or expired"));
    }

    /// 2026-10-19T09:48:09Z.
    const CLAIMED_AT: u64 = 1_792_403_289_000;

    fn running_on_fedora() -> CheckWatch {
        CheckWatch::from_observation(&serde_json::json!({
            "state": "running",
            "diagnostic": "running on fedora since 09:48:09Z",
            "executor": "fedora",
            "sinceUnixMs": CLAIMED_AT,
        }))
        .unwrap()
    }

    #[test]
    fn check_run_news_is_a_move_of_state_machine_or_since() {
        let running = running_on_fedora();
        assert!(running.is_news_after(None));
        assert!(!running.is_news_after(Some(&running)));
        let mut parked = running.clone();
        parked.state = "parked".into();
        parked.executor = None;
        assert!(running.is_news_after(Some(&parked)));
        let mut reworded = running.clone();
        reworded.diagnostic = "another wording".into();
        assert!(
            !running.is_news_after(Some(&reworded)),
            "a reworded diagnostic waits for the heartbeat"
        );
    }

    #[test]
    fn check_run_heartbeat_counts_from_the_claim() {
        let line = running_on_fedora().heartbeat_line("rust-tests", CLAIMED_AT + 70 * 60_000);
        assert_eq!(
            line,
            "rust-tests is still RUNNING on fedora since 09:48:09Z (1h10m elapsed)"
        );
        let parked = CheckWatch::from_observation(&serde_json::json!({
            "state": "parked",
            "diagnostic": "parked since 09:48:09Z; wait unpredictable (forecast 4m52s at 09:48:09Z, waited 10m)",
            "sinceUnixMs": CLAIMED_AT,
        }))
        .unwrap();
        assert_eq!(
            parked.heartbeat_line("rust-tests", CLAIMED_AT + 12 * 60_000),
            "rust-tests is still PARKED since 09:48:09Z (12m elapsed): parked since 09:48:09Z; wait unpredictable (forecast 4m52s at 09:48:09Z, waited 10m)"
        );
    }

    /// The line a requester leaves behind says the check goes on, and never
    /// that it timed out.
    #[test]
    fn check_run_stop_line_says_the_check_goes_on() {
        let line = check_run_stop_line(
            Some(&running_on_fedora()),
            "rust-tests",
            "obs-1",
            CLAIMED_AT + 3 * 3_600_000 + 5 * 60_000,
        );
        assert_eq!(
            line,
            "stopped waiting; rust-tests is RUNNING on fedora since 09:48:09Z (3h5m elapsed); stopping this client does not stop the check (request obs-1); read its outcome with: cairn check watch obs-1"
        );
        assert!(!line.contains("timed out"));
        assert_eq!(
            check_run_stop_line(None, "lint", "obs-2", CLAIMED_AT),
            "stopped waiting; lint was started; stopping this client does not stop the check (request obs-2); read its outcome with: cairn check watch obs-2"
        );
    }

    /// A runner that predates the machine and the start time still renders.
    #[test]
    fn check_run_observation_without_since_still_reads() {
        let watch = CheckWatch::from_observation(&serde_json::json!({
            "state": "running",
            "diagnostic": "running configured check",
        }))
        .unwrap();
        assert_eq!(
            watch.standing(CLAIMED_AT),
            "RUNNING: running configured check"
        );
        assert!(
            CheckWatch::from_observation(&serde_json::json!({ "state": "complete" })).is_none()
        );
    }

    #[test]
    fn check_run_unknown_state_is_terminal() {
        let error = parse_check_run_observation(r#"{"ok":true,"observation":{"state":"mystery"}}"#)
            .unwrap_err();
        assert!(error.contains("unknown state"));
    }

    #[test]
    fn check_run_response_prints_a_script_verdict_public_handle() {
        let reference = "cairn://p/cairn/check-observations/1234567890abcdef12345678";
        for (suite, disposition) in ["licenses", "frontend-build", "smoke"]
            .into_iter()
            .flat_map(|suite| {
                ["fresh", "cached"]
                    .into_iter()
                    .map(move |disposition| (suite, disposition))
            })
        {
            let response = serde_json::json!({
                "ok": true, "result": {
                    "checkName": suite, "commitSha": "1234567890abcdef",
                    "disposition": disposition, "passed": true, "verified": true,
                    "exitCode": 0, "reusable": true, "observationRef": reference
                }
            })
            .to_string();
            let (summary, passed) = render_check_run_response(&response).unwrap();
            assert!(passed, "{summary}");
            assert_eq!(check_response_exit_code(&response, passed), 0, "{summary}");
            assert!(summary.contains(&format!("{suite} ✓")), "{summary}");
            assert!(summary.contains(reference), "{summary}");
            assert!(!summary.contains("unverified"), "{summary}");
        }
    }

    #[test]
    fn check_run_response_renders_hit_and_its_observation() {
        let rendered = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "cached",
                    "passed": true,
                    "verified": true,
                    "reusable": true,
                    "environmentFingerprint": "env-local",
                    "observationRef": "cairn://p/CAIRN/check-observations/EjRWeJCrze8SNFZ4kKvN7w",
                    "ranAt": "2026-08-03 11:12 PDT"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            rendered,
            (
                "cache hit: suite input tree, verdict environment, schema, and reusable verdict matched\nrust-tests ✓ on 1234567890ab (cached) · rust-tests@1234567890ab · 2026-08-03 11:12 PDT · cairn://p/CAIRN/check-observations/EjRWeJCrze8SNFZ4kKvN7w".to_string(),
                true,
            )
        );
    }

    /// A run names the machine it ran on, a reused verdict names its source's,
    /// and a batch pin the suite overruled says so first.
    #[test]
    fn check_run_response_names_the_machine_and_an_unapplied_pin() {
        let render = |disposition: &str, note: Option<&str>| {
            render_check_run_response(
                &serde_json::json!({
                    "ok": true,
                    "result": {
                        "checkName": "rust-tests",
                        "commitSha": "abc1234567890",
                        "disposition": disposition,
                        "passed": true,
                        "verified": true,
                        "reusable": true,
                        "observationRef": "cairn://p/CAIRN/check-observations/h",
                        "ranAt": "t",
                        "executor": { "name": "fedora", "os": "linux" },
                        "verdictPlatform": "linux",
                        "placementNote": note,
                    }
                })
                .to_string(),
            )
            .unwrap()
            .0
        };
        let fresh = render("fresh", None);
        assert!(
            fresh.ends_with("rust-tests ✓ on abc123456789 (fresh) · fedora (linux) · rust-tests@abc123456789 · t · cairn://p/CAIRN/check-observations/h"),
            "{fresh}"
        );
        let cached = render("cached", None);
        assert!(
            cached.contains("(cached) · reused from fedora (linux) ·"),
            "{cached}"
        );
        let noted = render("fresh", Some("batch pin os=windows not applied: no"));
        assert!(
            noted.starts_with("batch pin os=windows not applied: no\ncache miss"),
            "{noted}"
        );
    }

    /// A verdict names the runtime it was produced under beside its platform,
    /// so a red under one Bun and a reused green under another read as
    /// different verdicts rather than as a regression.
    #[test]
    fn check_run_response_names_the_runtime_beside_the_platform() {
        let rendered = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "api",
                    "commitSha": "abc1234567890",
                    "disposition": "cached",
                    "passed": true,
                    "verified": true,
                    "reusable": true,
                    "observationRef": "cairn://p/CAIRN/check-observations/h",
                    "ranAt": "t",
                    "executor": { "name": "bginf-sp2", "os": "linux" },
                    "verdictPlatform": "linux",
                    "runtime": "bun 1.4.4",
                }
            })
            .to_string(),
        )
        .unwrap()
        .0;
        assert!(
            rendered.contains("(cached) · reused from bginf-sp2 (linux, bun 1.4.4) ·"),
            "{rendered}"
        );
    }

    /// A verdict produced for another placement than the one demanded never
    /// reads as this request's fresh answer, and the command does not succeed.
    #[test]
    fn check_run_response_refuses_a_verdict_for_another_placement() {
        let (rendered, ok) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "f69ed3b1ed36aa",
                    "disposition": "unmet",
                    "passed": false,
                    "verified": false,
                    "reusable": false,
                    "observationRef": "cairn://p/cairn/check-observations/h",
                    "executor": { "name": "fedora", "os": "linux" },
                    "verdictPlatform": "linux",
                    "placementUnmet": "this verdict was produced on fedora for linux, but this request counts only verdicts for macos",
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!ok);
        assert!(!rendered.contains("(fresh)"), "{rendered}");
        assert!(
            rendered.contains("⚠ rust-tests has no verdict for the placement you asked for on f69ed3b1ed36 (unmet) · fedora (linux) · cairn://p/cairn/check-observations/h — this verdict was produced on fedora for linux, but this request counts only verdicts for macos."),
            "{rendered}"
        );
    }

    #[test]
    fn check_run_response_names_a_fast_tier_population_on_the_verdict_line() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": true,
                    "verified": true,
                    "reusable": true,
                    "tier": "fast tier: 8501 ran, 3596 deferred",
                    "observationRef": "cairn://p/CAIRN/check-observations/h",
                    "ranAt": "t"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(passed);
        assert!(
            summary.contains(
                "rust-tests ✓ on 1234567890ab (fresh) · fast tier: 8501 ran, 3596 deferred · "
            ),
            "{summary}"
        );
    }

    #[test]
    fn check_run_response_refuses_to_render_an_empty_selection_as_green() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": true,
                    "verified": false,
                    "unverifiedReason": "no tests matched the selection",
                    "observationRef": "cairn://p/cairn/check-observations/1234567890abcdef12345678",
                    "reusable": false
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!passed);
        assert!(summary.contains("⚠ rust-tests is unverified"), "{summary}");
        assert!(!summary.contains("rust-tests ✓"), "{summary}");
        assert!(
            summary.contains("cairn://p/cairn/check-observations/1234567890abcdef12345678"),
            "{summary}"
        );
    }

    #[test]
    fn check_run_response_preserves_a_failed_verdict() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "reusable": false,
                    "environmentFingerprint": "env-local",
                    "observationRef": "cairn://p/CAIRN/check-observations/EjRWeJCrze8SNFZ4kKvN7w",
                    "ranAt": "2026-08-03 11:12 PDT"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            summary,
            "cache miss: no reusable verdict matched suite input tree, verdict environment, and schema\nrust-tests ✗ on 1234567890ab (fresh) · rust-tests@1234567890ab · 2026-08-03 11:12 PDT · cairn://p/CAIRN/check-observations/EjRWeJCrze8SNFZ4kKvN7w"
        );
        assert!(
            !passed,
            "a rendered red verdict must produce a nonzero CLI exit"
        );
    }

    /// The specimen this rendering exists for: a check that ran on another
    /// machine. Its verdict comes back like any other, and the producer carries
    /// the concrete reason it could not become reusable evidence.
    #[test]
    fn check_run_response_returns_a_remotely_executed_verdict() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": true,
                    "verified": true,
                    "reusable": false,
                    "environmentFingerprint": "",
                    "notRecorded": "the selected legacy executor did not report a complete verdict environment identity",
                    "observationRef": "cairn://p/CAIRN/check-observations/782ri3MzIRCrS7e-3avq_w",
                    "ranAt": "2026-08-03 11:12 PDT"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(passed, "a remote green is still a green");
        assert!(summary.contains("rust-tests ✓ on 1234567890ab (fresh) · rust-tests@1234567890ab"));
        assert!(!summary.contains("obs-remote"));
        assert!(
            summary
                .contains("legacy executor did not report a complete verdict environment identity"),
            "an unreusable green must say why: {summary}"
        );
    }

    #[test]
    fn check_run_response_names_the_substrate_cause_of_a_no_verdict_run() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "reusable": false,
                    "environmentFingerprint": "",
                    "observationId": "obs-infra",
                    "noVerdict": {
                        "kind": "infrastructure",
                        "afterFailures": null,
                        "cause": "Cairn could not reach the machine that was running this check."
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!passed);
        assert!(
            summary.contains("got no verdict") && summary.contains("Run the command again"),
            "an infrastructure failure must render as itself: {summary}"
        );
        assert!(
            summary.contains("could not reach the machine"),
            "the named substrate cause must survive to the reader: {summary}"
        );
        assert!(
            !summary.contains('✗'),
            "a run with no verdict must not render as a red against the tree: {summary}"
        );
    }

    #[test]
    fn check_run_response_shows_an_unknown_executor_pin_as_unattempted() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "noVerdict": {
                        "kind": "unknown_executor_name",
                        "cause": "Configuration error: Unknown executor.name 'fedora'."
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!passed);
        assert!(summary.contains("rust-tests did not run"));
        assert!(summary.contains("Configuration error: Unknown executor.name 'fedora'."));
        assert!(!summary.contains("cache miss") && !summary.contains('✗'));
    }

    /// cairn/4650: a run killed by a signal, or one whose selection matched
    /// nothing, renders as what happened to it, never as a red against the tree.
    #[test]
    fn check_run_response_renders_a_killed_or_empty_run_as_itself() {
        for (kind, headline) in [
            ("killed", "was killed before it reached a verdict"),
            ("empty", "selected no tests"),
            ("environment", "ended without a verdict (environment)"),
        ] {
            let (summary, passed) = render_check_run_response(
                &serde_json::json!({
                    "ok": true,
                    "result": {
                        "checkName": "rust-tests",
                        "commitSha": "1234567890abcdef",
                        "disposition": "fresh",
                        "passed": false,
                        "reusable": false,
                        "environmentFingerprint": "",
                        "observationId": "obs",
                        "noVerdict": {
                            "kind": kind,
                            "afterFailures": null,
                            "cause": "Cairn: check process was terminated by SIGTERM (exit 143)"
                        }
                    }
                })
                .to_string(),
            )
            .unwrap();
            assert!(!passed);
            assert!(summary.contains(headline), "{kind}: {summary}");
            assert!(
                summary.contains("terminated by SIGTERM"),
                "{kind}: {summary}"
            );
            assert!(!summary.contains('✗'), "{kind}: {summary}");
        }
    }

    #[test]
    fn check_run_response_reports_a_suppressed_check_as_not_run() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "reusable": false,
                    "environmentFingerprint": "",
                    "observationId": null,
                    "noVerdict": {
                        "kind": "suppressed",
                        "afterFailures": 3,
                        "cause": "the last failure was a spawn error"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!passed);
        assert!(
            summary.contains("did not run rust-tests") && summary.contains("3 infrastructure"),
            "a suppressed check must say Cairn declined to run it: {summary}"
        );
    }

    #[test]
    fn check_run_response_states_when_no_observation_was_recorded() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": true,
                    "verified": true,
                    "reusable": false,
                    "environmentFingerprint": "",
                    "observationId": null,
                    "notRecorded": "the observation write failed: database is read-only"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(passed, "an unrecorded verdict is still the verdict");
        assert!(
            summary.contains("recorded no observation"),
            "an unrecorded run must say so instead of failing: {summary}"
        );
        assert!(summary.contains("observation write failed: database is read-only"));
    }

    #[test]
    fn check_run_response_names_a_cited_red_non_reuse_cause() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-lint",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "reusable": false,
                    "environmentFingerprint": "",
                    "observationRef": "cairn://p/CAIRN/check-observations/782ri3MzIRCrS7e-3avq_w",
                    "ranAt": "2026-08-03 11:12 PDT",
                    "notRecorded": "the selected legacy executor did not report a complete verdict environment identity"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!passed, "a cited remote red remains a red verdict");
        assert!(summary.contains("cairn://p/CAIRN/check-observations/782ri3MzIRCrS7e-3avq_w"));
        assert!(summary.contains(
            "the selected legacy executor did not report a complete verdict environment identity"
        ));
    }

    #[test]
    fn check_run_response_names_a_red_observation_write_failure() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-lint",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "reusable": false,
                    "environmentFingerprint": "env-local",
                    "observationId": null,
                    "notRecorded": "the observation write failed: transaction conflict"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(!passed, "an unrecorded red remains a red verdict");
        assert!(summary.contains(
            "Cairn recorded no observation for this run: the observation write failed: transaction conflict"
        ));
    }

    #[test]
    fn check_run_response_refuses_a_bare_missing_observation() {
        let error = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-lint",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": false,
                    "reusable": false,
                    "environmentFingerprint": "env-local",
                    "observationId": null
                }
            })
            .to_string(),
        )
        .unwrap_err();
        assert!(error.contains("observation recording failure cause"));
    }

    #[test]
    fn check_run_response_does_not_infer_a_reason_from_an_empty_fingerprint() {
        let (summary, passed) = render_check_run_response(
            &serde_json::json!({
                "ok": true,
                "result": {
                    "checkName": "rust-tests",
                    "commitSha": "1234567890abcdef",
                    "disposition": "fresh",
                    "passed": true,
                    "verified": true,
                    "reusable": false,
                    "environmentFingerprint": "",
                    "observationRef": "cairn://p/CAIRN/check-observations/782ri3MzIRCrS7e-3avq_w"
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(passed);
        assert!(summary.contains("Cairn will not reuse this verdict"));
        assert!(!summary.contains("another machine"));
    }

    #[test]
    fn check_run_response_propagates_unknown_suite_as_failure() {
        let error = render_check_run_response(
            &serde_json::json!({
                "ok": false,
                "error": "configured check unknown was not found"
            })
            .to_string(),
        )
        .unwrap_err();
        assert!(error.contains("unknown"));
    }
}
