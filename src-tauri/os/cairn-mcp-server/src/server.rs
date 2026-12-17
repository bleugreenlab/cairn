//! The Cairn MCP server: the `CairnMcpServer` service, its three `#[tool]`
//! verbs (`write`/`read`/`run`), and the `ServerHandler` implementation (tool
//! listing, resource reads).
//!
//! One implementation serves every transport. `cairn-cmd mcp` serves it over
//! stdio and forwards each call to the runner's HTTP callback; the orchestrator
//! serves it over streamable HTTP at `/mcp` and dispatches in process. The two
//! differ only in the [`CallbackSink`] that executes a call and in where the
//! run identity comes from ([`Caller`]), so tool descriptions, validation,
//! target resolution, reminder assembly, and output caps cannot drift apart.
use rmcp::{
    handler::server::{
        tool::{ToolCallContext, ToolRouter},
        wrapper::Parameters,
    },
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, DiscoverResult,
        ErrorCode, ErrorData, Extensions, Implementation, ListToolsResult, PaginatedRequestParams,
        ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, ResourceContents,
        ServerCapabilities, ServerConfig,
    },
    service::{MaybeSendFuture, RequestContext},
    tool, tool_router, RoleServer, ServerHandler,
};
use std::{borrow::Cow, future::Future, sync::Arc, time::Duration};

use cairn_common::protocol::{stamp_callback_origin, CallbackRequest, MODEL_FACING_ORIGIN};
use cairn_common::read::{ReadBatchEnvelope, RunBatchEnvelope};
use cairn_common::uri_refusal::{refusal_data, refusal_message};
use cairn_uri::classify_uri;

/// Provider correlation assertion only; never used to select the caller's run.
///
/// A blank id is no id: it would key every such call of the run to the same
/// ledger row, so the second would be refused as a different input. Blank under
/// one key falls through to the other, as a missing or non-string value does.
fn provider_tool_use_id(meta: &rmcp::model::RequestMetaObject) -> Option<String> {
    ["claudecode/toolUseId", "callId"]
        .into_iter()
        .find_map(|key| {
            meta.get(key)
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.trim().is_empty())
        })
        .map(str::to_owned)
}

use crate::heartbeat::{with_heartbeat, HEARTBEAT_INTERVAL};
use crate::output::{
    assemble_reminders, change_callback_result, handler_panic_result, read_transport_error_text,
    redact_command, run_transport_error_result, tool_result_blocks, truncate_chars,
    CallbackOutcome,
};
use crate::panic_guard::{catch_panic, mark_dispatched};
use crate::schemas::{validate_raw_run_input, ChangeInput, RawRunInput, ReadFileInput};
use crate::sink::{CallbackSink, RequestCaller};

/// Every tool's `_meta`: the client carries its results inline up to
/// [`AGENT_TOOL_RESULT_CHAR_CEILING`] rather than moving a long one to a file,
/// so the host's own composer, sized to the session's window
/// ([`window_share_delivery_bytes`]), decides what a result shows.
///
/// [`AGENT_TOOL_RESULT_CHAR_CEILING`]: cairn_common::delivery::AGENT_TOOL_RESULT_CHAR_CEILING
/// [`window_share_delivery_bytes`]: cairn_common::delivery::window_share_delivery_bytes
fn tool_result_size_meta() -> rmcp::model::MetaObject {
    let mut meta = serde_json::Map::new();
    meta.insert(
        "anthropic/maxResultSizeChars".into(),
        cairn_common::delivery::AGENT_TOOL_RESULT_CHAR_CEILING.into(),
    );
    rmcp::model::MetaObject(meta)
}

/// Where a server learns which run each tool call belongs to.
#[derive(Clone, Debug)]
pub enum Caller {
    /// The process speaks for one run for its whole life. The stdio server and
    /// the `cairn` CLI read the run id and residence from their environment. A
    /// pooled Codex app-server names a different thread per call via
    /// `_meta.threadId`, which the host maps back to that thread's run; a per-run
    /// Codex session sends one too, and the host drops it.
    Fixed { run_id: Option<String>, cwd: String },
    /// Every request names its own caller through the [`RequestCaller`] the
    /// HTTP layer attached after verifying that request's credential: a run,
    /// or an enrolled outside agent. The server holds no caller of its own,
    /// and a request without one is refused.
    /// `_meta.threadId` is ignored: honoring a client-chosen thread would let
    /// one run's bearer act as another run.
    PerRequest,
}

/// Cairn's MCP server. See the module docs for how transports share it.
#[derive(Clone)]
pub struct CairnMcpServer {
    sink: Arc<dyn CallbackSink>,
    per_request: bool,
    /// Process residence forwarded for diagnostics and explicit host operations.
    cwd: Arc<String>,
    /// Authenticated run identity for project-scoped agent operations.
    run_id: Option<Arc<String>>,
    /// The enrolled outside agent this request was authenticated as, stamped
    /// on every callback it makes. Set only per request, from the HTTP layer.
    client: Option<Arc<cairn_common::protocol::ApiClientOrigin>>,
    tool_router: Arc<ToolRouter<Self>>,
    /// How often a held call that carried a progress token reports progress.
    heartbeat_every: Duration,
    /// The file written each time this server answers `tools/list`, named by
    /// the launcher in `cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV`.
    tools_listed_file: Option<Arc<std::path::PathBuf>>,
}

#[tool_router]
impl CairnMcpServer {
    pub fn new(sink: Arc<dyn CallbackSink>, caller: Caller) -> Self {
        let (per_request, run_id, cwd) = match caller {
            Caller::Fixed { run_id, cwd } => (false, run_id, cwd),
            // Process location is not callback authority, and a remote caller's
            // would name a directory on another machine: report none.
            Caller::PerRequest => (true, None, String::new()),
        };
        Self {
            sink,
            per_request,
            cwd: Arc::new(cwd),
            run_id: run_id.map(Arc::new),
            client: None,
            tool_router: Arc::new(Self::tool_router()),
            heartbeat_every: HEARTBEAT_INTERVAL,
            tools_listed_file: None,
        }
    }

    /// Write `path` each time this server answers `tools/list`, so the process
    /// that launched it can tell its tools are listed
    /// (`cairn_common::mcp_readiness`).
    pub fn with_tools_listed_file(mut self, path: std::path::PathBuf) -> Self {
        self.tools_listed_file = Some(Arc::new(path));
        self
    }

    /// The origin every callback this server builds carries: the enrolled
    /// outside agent it answers as, if any.
    fn origin(&self) -> Option<cairn_common::protocol::DispatchOrigin> {
        self.client.as_ref().map(|client| {
            cairn_common::protocol::DispatchOrigin::ApiClient(Box::new((**client).clone()))
        })
    }

    #[cfg(test)]
    pub(crate) fn with_heartbeat_interval(mut self, every: Duration) -> Self {
        self.heartbeat_every = every;
        self
    }

    /// Apply ordered file and resource mutations through the canonical change carrier.
    #[tool(
        description = r#"Apply ordered file and resource mutations through one carrier. Items in `changes` apply in input order.

Targets:
- File: `file:path/to/file` (worktree-relative; bare `file:` is the worktree root, `file:/abs` is absolute). Every item carries its keys under `payload`: create/replace/append take `payload:{content}`; patch takes `payload:{diff}` OR `payload:{old_string, new_string}` (optional `replace_all`); unified_patch takes `payload:{patch}` containing a native `*** Begin Patch` envelope with add/update/delete sections; delete needs no payload; `rename` takes `payload:{new_name, and exactly one of old_name | symbol_at}` and performs an ast-grep-backed structural rename of an identifier across the worktree, applying every edit site (and any module file move) as one commit. A bare `rename` returns a preview by default; land it with the `apply` round-trip. For a structural gap in a patch, put `~~*~~` in `old_string` between a head and tail anchor to replace everything in between — span by default, balanced only with the contiguous delimiter-pair token (`{~~*~~}`, delimiters immediately adjacent to the marker; the own-line `{\n~~*~~\n}` form spans). Multiple `~~*~~` markers span non-contiguous regions; escape a literal marker with a leading backslash. Example: `payload:{old_string: "fn validate(t) {~~*~~}", new_string: "fn validate(t) { verify(t); }"}`.
- Resource: canonical `cairn://p/PROJECT/...`, node-relative `cairn:~/...`, or project-relative `cairn:@/...`. Modes: create, append, patch, replace, delete.

Don't guess a resource's payload: `read` the target URI first — its affordance block lists each action (mode, address, required/optional keys with their types) and its read filters, and names where every key's meaning and a copy-paste example read (`cairn://help?kind=<slug>`, or the address with `?affordance=full`). If a mutation is unsupported, missing a required key or carries an unknown one, the rejection enumerates what the resource accepts, with notes, the example and that address.

Notes: `atomic` defaults to false: matching items apply, failed items are reported in `failures`, and `commit_msg` commits only files that applied; set `atomic:true` for fail-fast apply behavior. `cairn:~/...` resolves against your running node and `cairn:@/...` against its project; `preview:true` returns an `apply_uri` to re-submit with `mode=apply`; `commit_msg` names the one commit a batch with file targets makes; without one, the message is written from the targets and the report says so (`\"^\"` commits with the previous commit's description; on an agent branch this always creates a new commit and never rewrites the previous commit in place). A mode synonym (`update`, `add`, `insert`, `remove`) is carried out as the mode it means, reported as an `Adjusted:` line; task and question appends (`cairn:~/tasks`, `cairn:~/questions`) and a waiting `cairn://requests` append (`fenced_command` waits by default) block until results return; a write to an operator-gated place suspends your turn until the operator answers, and that place's affordance action says so. Change reports list per-item `applied` and `failures`."#,
        meta = tool_result_size_meta()
    )]
    pub(crate) async fn write(
        &self,
        params: Parameters<ChangeInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        self.write_with_origin(params, meta, false).await
    }

    pub async fn write_cli(
        &self,
        params: Parameters<ChangeInput>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        self.write_with_origin(params, rmcp::model::RequestMetaObject::default(), true)
            .await
    }

    async fn write_with_origin(
        &self,
        params: Parameters<ChangeInput>,
        meta: rmcp::model::RequestMetaObject,
        standalone_cli: bool,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let input = params.0;
        // Pooled Codex calls inject the originating thread as `_meta.threadId` so
        // the host can select the run. Deictic targets are always forwarded raw
        // and the host expands them from that run.
        let thread_id = self.thread_id(&meta);

        // Validate the raw input ourselves, in one pass, before any rewrite or
        // forward. This owns the error text the model sees (the rmcp-facing
        // struct is lenient precisely so control reaches here) and returns every
        // problem at once with no server round-trip.
        let raw = serde_json::to_value(&input).unwrap_or(serde_json::Value::Null);
        let payload_bytes = serde_json::to_vec(&input).map(|v| v.len()).unwrap_or(0);
        let change_count = input.changes.as_ref().map(|c| c.len()).unwrap_or(0);
        let changes_present = input.changes.is_some();
        tracing::info!(
            "write called: {} changes, changes_present={}, payload {} bytes",
            change_count,
            changes_present,
            payload_bytes
        );

        // Validated in the form the host will serve: a mode synonym or a
        // missing commit_msg the host carries out (and reports) is not a
        // problem to refuse here. The call is forwarded as written, so the
        // host's report names the adjustments.
        let mut raw = raw;
        cairn_common::change_validation::normalize_change_value(&mut raw);
        let validation_errors = cairn_common::change_validation::validate_change_value(&raw);
        if !validation_errors.is_empty() {
            let text =
                cairn_common::change_validation::render_validation_errors(&validation_errors);
            return Ok(CallToolResult::success(vec![ContentBlock::text(text)]));
        }

        let rewritten = match self.rewrite_change_targets(&input) {
            Ok(rewritten) => rewritten,
            Err(message) => return Ok(CallToolResult::success(vec![ContentBlock::text(message)])),
        };

        let mut payload = serde_json::to_value(&rewritten).unwrap_or_default();
        let origin = if standalone_cli {
            "cli"
        } else {
            MODEL_FACING_ORIGIN
        };
        stamp_callback_origin(&mut payload, origin);
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: self.cwd.to_string(),
            run_id: self.run_id.as_ref().map(|r| r.to_string()),
            tool: "write".to_string(),
            payload,
            tool_use_id: provider_tool_use_id(&meta),
            thread_id,
            origin: self.origin(),
            // Minted once, before the first transmission; the sink's retries
            // resend this same request, so they keep it. A run-less call has
            // no outcome record to name.
            callback_id: self
                .run_id
                .is_some()
                .then(cairn_common::protocol::mint_callback_id),
        };

        let outcome = self.callback(&request).await;
        Ok(change_callback_result(
            outcome,
            self.sink.describe(),
            "write",
            &request.payload,
            request.callback_id.as_deref(),
        ))
    }

    /// Read one or more files, directories, or Cairn resources in a single call.
    #[tool(
        description = r#"Read one or more files, directories, or Cairn resources in a single call. `paths` is an ordered, non-empty array of target URIs; results return in order, each under a `=== <uri> [suffix] ===` header.

Instead of paths, pass `js` with an async JavaScript or TypeScript body. Use `await cairn.read(uri)`, `await cairn.readMany(uris)`, `await cairn.search(query, options?)`, or `await cairn.db(sql)` to work with results in-process; `await cairn.ask(prompt, {views?, schema?, model?, effort?})` is a bounded cheap-model completion (lowest band by default) over views that returns `{ok, data, text}`. Only `text(value)`, `image(storedRef)`, and a non-undefined return value reach model context. Read cells cannot write, run, or wait; use run({js}) when the task needs those capabilities.

Targets (mix freely within one call):
- File: `file:` (worktree root), `file:src/lib.rs` (worktree-relative), `file:/abs/path` (absolute / global)
- Resource: canonical `cairn://p/PROJECT[/NUMBER[/EXEC/NODE[/sub]]]` and the other `cairn://` families (posts, executors, models, inference, skills, help); `cairn:~/...` resolves against the run home. Source-control questions need no checkout: `cairn:@/vcs/diff`, `/vcs/ancestry` (fork point, ahead/behind, is X in main), `/vcs/log` and `/vcs/blame` answer from the store; they name revisions with `to=`/`from=` (`commit=` on diff, `rev=` on blame), each taking any ref `branch=` accepts. Services are project-declared supervised processes at `cairn://p/PROJECT/services/<name>` (with `/status` and `/log`): a `write` patch `{action:"start"|"stop"|"restart"}` controls one, and an append `{method, params}` calls it. Every resource read returns a short affordance block listing its filters, links, and actions (each with its mode, address and typed keys) and the address of its full contract; `?affordance=full` on a resource read returns that full block in place.
- Web: `http(s)://...` returns Markdown (including remote PDFs). GitHub PRs, issues, their listings and releases use GitHub's public API; `?full` reads the page. Local `file:` PDFs return text. Web search: `cairn://search/web?q=QUERY`.
- Images: reading an image (an image file, `cairn:~/browser?screenshot`, a stored image URI) shows it to BOTH you and the user, and a durable `![label](cairn://p/PROJECT/ISSUE/images/N)` reference renders in the transcript to carry the image forward.

Per-target scoping rides in each URI's query string — append `?key=value&...`:
- Files: `offset=N` skips N leading lines; `limit=N` returns N lines; `offset=-N` tails. `branch=REF` reads content as of another revision (a branch name, commit, or node URI) without switching branches. `glob=PATTERN` selects matched files. `issue_history=true|verbose` appends issues that touched the file.
- Status: append bare `?status` to Cairn addresses (for example `cairn:@/123?status`) to read their dated stored state without the full body. Batch up to 128 status targets in one read, including beside ordinary targets. Do not combine the flag with other query keys; `?status=active` on a collection is still a filter.
- Metrics: collection JSON accepts `trend=true` for the latest 24 attempts on each metric in the page. Detail history accepts `since`, `until`, and a reading `cursor`. Detail JSON adds alert and prediction ledgers with `alerts=true` and `predictions=true`; follow their independent `alert_cursor` and `prediction_cursor`.
- Grep is universal: `grep=REGEX` matches over ANY target's rendered text. Results group by file the way `rg --heading` does: the path on its own line, then its matches beneath it as `N:text` (context lines as `N-text`), a blank line before the next file. Modifiers: `-i`, `-A=N`/`-B=N`/`-C=N`, `output_mode=files_with_matches|content|count`, `head_limit=N` to cap matches (matches, not rendered lines — context does not count against it) and `head_offset=N` to skip that many, bare `only_matching` to print just each matched text (ripgrep's `-o`, for pulling fields out of JSON). A line over 400 characters prints as windows around its matches with a `[line N: L chars …]` marker. A capped grep reports the FULL result's counts and marks itself partial (`[23 matches in 6 files; 8 of 23 matches shown]`) with a `continue:` footer that advances `head_offset` and returns only the next matches, so a windowed enumeration is never mistaken for a complete one and no match arrives twice. Page grep results with `head_offset`/`head_limit`; beside grep, `offset`/`limit` choose the lines grep searches, or, on a resource whose own `offset` pages its records (vcs/log, /issues, db rows), the page it searches. `&` and `+` are literal inside a value; use `%26` for a literal `&` that immediately precedes a recognized key token.
- Structural code: `ast=PATTERN` runs an ast-grep pattern (real code with `$VAR`/`$$$` metavariables, e.g. `ast=console.log($$$)`) over any file/dir target; `outline` (bare flag) renders a signature skeleton. Symbol navigation lives on `cairn:~/symbols/{name}?op=definition|references|callers|implementations` (`in=GLOB` scopes it).
- Resources: `offset`/`limit` page rendered lines, and each collection takes its own keys (e.g. `/issues?status=active&limit=20`, `/messages?since=EPOCH`); the affordance block lists them. Full-text search is its own resource: `cairn:@/search?q=QUERY` (project), `cairn:~/search` (your thread or issue), `cairn://search` (workspace), with `sql=` for read-only SQL over its `documents`/`thread_rows` views and `hits()`. A `q=` reply names the search's kept address `cairn://searches/<id>`, and its next page reads from it rather than searching again (`cairn:~/searches` lists yours). Raw transcripts (`/chat/raw?format=json`) return JSONL, one event per line.

Partial failures never abort: a failed target stays in place under an `[error]` header. A read's budget is the largest result your client delivers to the model whole, so nothing spills to a file you cannot open; it is not a ration on your context. Batch everything you might need into one read. Small targets come back whole, and each large one shows its head with its own `continue:` footer. Then follow only the continuations you still need, together in one read."#,
        meta = tool_result_size_meta()
    )]
    pub(crate) async fn read(
        &self,
        params: Parameters<ReadFileInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        self.read_with_origin(params.0, meta, false).await
    }

    pub async fn read_cli(&self, input: ReadFileInput) -> Result<CallToolResult, rmcp::ErrorData> {
        self.read_with_origin(input, rmcp::model::RequestMetaObject::default(), true)
            .await
    }

    async fn read_with_origin(
        &self,
        input: ReadFileInput,
        meta: rmcp::model::RequestMetaObject,
        standalone_cli: bool,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let thread_id = self.thread_id(&meta);
        let raw = serde_json::json!(&input);
        match cairn_common::js_call::source(&raw) {
            Ok(Some(_)) => tracing::info!("read called: JavaScript body"),
            Ok(None) if input.paths.as_ref().is_some_and(|paths| !paths.is_empty()) => {
                tracing::info!(
                    "read called: {} paths",
                    input.paths.as_ref().map_or(0, Vec::len)
                );
            }
            Ok(None) => {
                return Ok(CallToolResult::error(vec![ContentBlock::text(
                    "read requires a non-empty `paths` array or `js`.",
                )]));
            }
            Err(message) => {
                return Ok(CallToolResult::error(vec![ContentBlock::text(message)]));
            }
        }

        let outcome = self
            .read_batch(
                &input,
                thread_id,
                provider_tool_use_id(&meta),
                standalone_cli,
            )
            .await;
        // Before any fallback that shows the raw text: a read whose answer
        // was lost is an error, never a successful read of the failure text.
        if !outcome.transport_ok {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                read_transport_error_text(&outcome, self.sink.describe()),
            )]));
        }
        if let Some(class) = outcome.refusal {
            return Ok(crate::output::refused_callback_result(outcome, class));
        }

        if input.js.is_some() {
            return Ok(crate::output::js_cell_result(
                &outcome.result,
                &outcome.reminders,
            ));
        }

        // The handler content is the bare envelope JSON — augmentation reminders
        // ride separately, so this parses cleanly with no trailing-text split.
        let envelope = match serde_json::from_str::<ReadBatchEnvelope>(&outcome.result) {
            Ok(envelope) => envelope,
            Err(_) => {
                // A delivered answer that is not an envelope: show it as text.
                return Ok(CallToolResult::success(vec![ContentBlock::text(
                    outcome.result,
                )]));
            }
        };
        Ok(CallToolResult::success(tool_result_blocks(
            envelope.text,
            envelope.images,
            &outcome.reminders,
        )))
    }

    /// Issue one `read_batch` callback for `input`.
    ///
    /// The single request builder behind every read: the MCP tool, the `cairn
    /// read` subcommand, and the shell all reach the backend through here, so
    /// they cannot resolve targets or frame the call differently from one
    /// another.
    async fn read_batch(
        &self,
        input: &ReadFileInput,
        thread_id: Option<String>,
        tool_use_id: Option<String>,
        standalone_cli: bool,
    ) -> CallbackOutcome {
        // Resolve each target client-side (home-URI + base-URI shorthand). Web
        // URLs pass through unresolved — the backend classifies and fetches them.
        // A target that fails resolution is forwarded as-is so the backend emits
        // it as that target's inline error block (partial failure never aborts).
        let resolved: Vec<String> = input
            .paths
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|path| {
                if path.starts_with("http://") || path.starts_with("https://") {
                    path.clone()
                } else {
                    self.resolve_read_target(path)
                        .unwrap_or_else(|_| path.clone())
                }
            })
            .collect();

        // The MCP tool's result lands in the model's context; the CLI and the
        // shell print theirs for whoever ran them.
        let mut payload = match &input.js {
            Some(js) => serde_json::json!({ "js": js }),
            None => serde_json::json!({ "paths": resolved }),
        };
        let origin = if standalone_cli {
            "cli"
        } else {
            MODEL_FACING_ORIGIN
        };
        stamp_callback_origin(&mut payload, origin);
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: self.cwd.to_string(),
            run_id: self.run_id.as_ref().map(|r| r.to_string()),
            tool: "read_batch".to_string(),
            payload,
            tool_use_id,
            thread_id,
            origin: self.origin(),
            callback_id: None,
        };
        self.callback(&request).await
    }

    /// Read one target and hand back the envelope itself.
    ///
    /// The shell needs both halves of a read: the composed text to print, which
    /// is byte-identical to what `cairn read` prints, and the structured
    /// affordances, which are its command set at that location. A tool result
    /// carries only the first, so the shell takes the envelope directly rather
    /// than parsing the rendered markdown back apart.
    pub async fn read_envelope(&self, target: &str) -> Result<ReadBatchEnvelope, String> {
        let input = ReadFileInput::for_paths(vec![target.to_string()]);
        let outcome = self.read_batch(&input, None, None, true).await;
        if !outcome.transport_ok {
            return Err(read_transport_error_text(&outcome, self.sink.describe()));
        }
        match serde_json::from_str::<ReadBatchEnvelope>(&outcome.result) {
            Ok(envelope) => Ok(envelope),
            Err(_) => Err(outcome.result),
        }
    }

    /// Execute an ordered batch of shell commands, inline code, and skill-script
    /// invocations, synchronously. Parallel by default; `sequential: true` runs
    /// in order. Long-running terminals are managed by `write` on terminals.
    #[tool(
        description = r#"Execute an ordered batch of synchronous invocations, or suspend this turn on a sole `waitFor` item. Each item in `commands` is exactly one of: a shell `command`; a `target` skill-script URI (cairn://skills/<id>/scripts/<name>) with optional `payload.args`; a `target` external MCP tool (cairn://mcp/<server>/<tool>) with named arguments in `payload.args_json` (read cairn://mcp/<server> for each tool's arg shape); or inline `code` with a required `interpreter` (`typescript`/`javascript` via bun, `python` via uv, `matlab`). Inline code is the default way to run code that isn't a CLI invocation — the interpreter execs the source directly, so there is no shell and no quoting; keep it synchronous and run-to-completion, and put long-running or background processes in a terminal resource via `write`. Add `repl:<slug>` to an inline item to evaluate it in a stateful REPL session created at `cairn:~/repl/<slug>`. A batch may not mix tree-bound items (shell, inline code, skill scripts) with MCP or REPL items.

Instead of commands or from, pass `js` with an async JavaScript or TypeScript body. The cell runs in-process; it has no shell, filesystem, or network globals. Use `cairn.write(changes, options?)`, `cairn.run(commands, options?)`, and `cairn.waitFor(condition)` for authorized child calls, and the same read bindings as read({js}). Put batch options on the child call. This is distinct from commands[].code, which still runs on an executor.

Items run in PARALLEL by default; `sequential:true` runs in order (fail-fast unless `stop_on_error:false`). Output composes under `=== <header> ===` headers in input order. One call in, one final result out, in the same turn whenever it can be. A batch in which every item declares a `timeout` stays open for their parallel maximum or sequential sum (at least the 120-second synchronous window, at most the 6-hour batch ceiling). Only a batch that outlives its window suspends: one with an item that omits `timeout` after 120 seconds, or a declared one past its sum; it resumes with the finished result. A batch that outlives its window but whose call cannot suspend (a call nested in another tool's cell, or one whose wait could not be recorded in time) keeps running instead of being cancelled: the call answers with a `cairn:~/batches/<id>` handle, Cairn delivers the batch's result to this job as a notice when it settles (wait on it with `{waitFor:{kind:"batch",ref:<handle>}}`), and the batch must not be re-run. An item's `timeout` (ms) kills that item at the bound and reports whatever output it produced rather than terminating the call. For a tree-bound batch in which every item declares a timeout, those bounds also limit how long the batch waits for a busy machine (the parallel maximum or sequential sum, capped at the 6-hour batch ceiling) and tell a remote executor how long to hold its queue place; if any item omits one, the batch may wait up to that ceiling. An omitted timeout also lets a tree-bound item run to completion under the ceiling. A response item (`cairn://responses/...`) runs to its `timeout`, or without one to its definition's declared timeout, under the same ceiling, and its batch suspends past the window like a long shell batch. An MCP-tool item runs to its declared `timeout` under the same ceiling and suspends the same way. Without a `timeout` it is never cut short: it runs inline through the 120-second window, and if it is still running then, the call answers with its batch's `cairn:~/batches/<id>` handle (not an error) while the call keeps running up to the ceiling. Your turn continues, and the result arrives as a notice. Do not call the tool again, since that starts the same work twice; cancel it with `write {target:<handle>, mode:"patch", payload:{action:"cancel"}}`. `background:true` on an MCP-tool or response item answers with that handle at once, and `background:false` waits and suspends as a declared `timeout` does; one item that goes to the background takes its whole batch, whose other items report in the same notice. Stopping the run cancels an in-flight MCP request. A `cairn.run` of a response or MCP-tool item from @cairn/sdk inside a shell item has no call of its own to suspend on: one with a declared `timeout` ends at 120 seconds, and one that goes to the background answers with its handle there. REPL, decide (`cairn://models/decide`), and embed (`cairn://models/embed`) items execute on the host inside the 120-second window, and a longer `timeout` is cut to 120 seconds; a complete (`cairn://models/complete`) item runs like a response item.

If a batch leaves tracked changes, `commit_msg` commits them once when the batch settles (`^` amends), whatever its items' exit codes: a failed item does not prevent the commit, and the result then opens with the failure and names the commit that landed (`⚠️ Committed changes (<sha>) — despite item failure`). A committing batch is not a gate, so run checks without `commit_msg` when a verdict must come first. Without `commit_msg`, a managed batch's changes are discarded rather than published, and an ambient checkout is left as the batch left it. `branch` runs the batch against another revision — a branch name, a commit, or a node URI — to tell a regression from a failure already on the base (read `cairn:@/check-results/<base>?suite=S&environment=current` first: the ledger may already hold that verdict, and diffs and ancestry are `cairn:@/vcs/...` reads, not branch runs); it is verdict-only: tracked writes persist across its items and are discarded once when the batch ends (its `$TMPDIR` is still the node's scratch, so writes there persist), and commit_msg, MCP, and REPL items are rejected. A branch a live job owns (by name or node URI, yours or another agent's) is first carried onto its own base once, and the batch runs on that one captured commit; a conflict there installs nothing, wakes no one, and is reported as `conflicts with base` with the paths, not as a test verdict. A commit id, the default branch, and any ref no job owns are exact snapshots that are never carried, and a commit id equal to a managed branch's head is still exact. `executor` places the batch on a specific machine (`{name:"..."}`) or platform (`{os:"linux"}`), optionally refined by `requiredToolchains`; a string that names exactly one platform or one machine (`executor:"linux"`, `executor:"bginf-studio"`) means that object, and a string that could mean both is refused with the two objects to choose between: the batch runs on a machine that satisfies it or is refused naming what prevents it, never quietly elsewhere. It is a call-level option beside `commands` (one batch runs on one machine), and a selector inside every item moves beside `commands` when all items name the same selector (different machines require separate calls); read cairn://executors for what is available, and omit it otherwise. On a batch of machine-service MCP calls (a server many machines run, such as `cairn://mcp/axon/<tool>` for desktop automation) `executor:{name}` or `{os}` instead chooses which machine serves every call in the batch: it may be omitted when exactly one machine serves the server, is required when several do, and the node default never chooses it; read `cairn://mcp/<server>` for each machine's tools. `admission:{memory, class, exclusive}` beside `commands` states what Cairn cannot see inside inline code or a script: `memory` (`"19GiB"` or bytes) is a floor for the whole batch, `class` (`releaseBuild`, `cargoClippy`, `cargoTest`, `cargoCheck`, `build`, `typecheck`, `vitest`) only raises what the commands classify as, and `exclusive:true` holds the machine alone and delays every other agent's compile work, so state it only for work Cairn cannot see; a result that ran far above its reservation names the `admission` to state next time. Every result opens with its batch's handle (`Batch cairn:~/batches/5.`); the next line names the machine the batch ran on, unless an item failed: then the result is `isError:true` and that line names each failed item ahead of it (`1 of 2 items failed: item 2 exited 1.`). A failed item is a non-zero exit, a timeout, a kill, a cancel, or a loss. Code that needs each item's `{exitCode, ended, succeeded}` calls `run` through `@cairn/sdk`, whose result carries them as typed `items`. A node may set a default machine with `write cairn:~ patch {executor:{...}}`; a call that names none inherits it (the result says `(node default)`), and sub-agent tasks and check lanes never do.

Re-run a recorded batch by its handle instead of sending its commands again: `run({from:"cairn:~/batches/5", patch:[{old_string:"rows[0]", new_string:"rows[1]"}]})`. `patch` edits the recorded items' `command`/`code` text in order; each edit must match in exactly one item or name it with `item` (0-based), and an edit that does not apply refuses the call with nothing run. A call-level `timeout` sets every item's. The re-run inherits the source's `executor`, `branch`, `sequential`, `stop_on_error`, `grants` and `admission` unless the call names them (`run({from, branch:"main"})` checks the same batch against main, `run({from, executor:{name:"..."}})` runs it elsewhere), and commits only when the call itself passes `commit_msg`. It is a new batch with its own handle; the source keeps running if it still is (cancel it at its handle). `read` a batch's handle to see the commands it ran; what a batch ran is kept 14 days.

A sole `{waitFor:...}` item suspends until the thing it names happens, and resumes the moment it does. Wait on the event first: a run batch settling (`{kind:"batch",ref:"cairn:~/batches/3"}`, any node's or task's batch handle, resuming with the batch's result); check lanes settling (`{kind:"checks",ref:"cairn://p/CAIRN/123/1/builder/checks",on:"settled"}`, or `on:"verdict",suite:"..."` for one suite: any node's lanes, your own `cairn:~/checks` while a wave is in flight, or a check request's URI or `<node>/checks/requests`), resuming with the verdicts; or a terminal exiting or printing a phrase (`{kind:"terminal",ref:"cairn:~/terminal/dev",on:"output",phrase:"ready"}`). `{duration:"3m"}` is for a state that is only about time (pacing, a cooldown, an external host with nothing to name); it ends early when anything Cairn owes you arrives (a batch, check or task result, a review, a subscribed terminal match) or a steered message does, answering `superseded_by_notice` or `superseded_by_message`. A wait on your own lanes with no wave in flight is refused, because their next wave is armed by this turn ending: end the turn on `write cairn:~/wakes {subscribe:{kind:"checks"}}` instead."#,
        meta = tool_result_size_meta()
    )]
    async fn run(
        &self,
        params: Parameters<RawRunInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let Parameters(RawRunInput(input)) = params;
        let thread_id = self.thread_id(&meta);
        if let Err(message) = validate_raw_run_input(&input) {
            return Ok(CallToolResult::error(vec![ContentBlock::text(message)]));
        }

        let commands = input.get("commands").and_then(serde_json::Value::as_array);
        let first = commands
            .and_then(|items| items.first())
            .and_then(|item| item.get("command").or_else(|| item.get("target")))
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        tracing::info!(
            "run called: {} item(s), first={}",
            commands.map_or(0, Vec::len),
            truncate_chars(&redact_command(first), 100)
        );

        // Preserve raw keys through transport; only the host normalizes them.
        let mut payload = input.clone();
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: self.cwd.to_string(),
            run_id: self.run_id.as_ref().map(|r| r.to_string()),
            tool: "run".to_string(),
            payload,
            tool_use_id: provider_tool_use_id(&meta),
            thread_id,
            origin: self.origin(),
            callback_id: None,
        };

        let outcome = self.callback(&request).await;
        // A call the host refused before any handler ran is an error carrying
        // its class, as `read` and `write` answer one: nothing ran.
        if let Some(class) = outcome.refusal {
            return Ok(crate::output::refused_callback_result(outcome, class));
        }
        if input.get("js").is_some() && outcome.transport_ok {
            return Ok(crate::output::js_cell_result(
                &outcome.result,
                &outcome.reminders,
            ));
        }
        // The run handler returns a RunBatchEnvelope (composed text + image
        // content blocks) like read_batch; parse it and lift each image into its
        // own content block at its place in the text, so an image-bearing MCP
        // tool result (e.g. an Axon look screenshot) reaches the agent in order.
        let envelope = match serde_json::from_str::<RunBatchEnvelope>(&outcome.result) {
            Ok(envelope) => envelope,
            // No host answer arrived: an error, with the one line that says
            // what the batch may have done and what to do next.
            Err(_) if !outcome.transport_ok => {
                let normalized = cairn_common::run_grammar::normalize_run_input(&input)
                    .map(|(value, _)| value)
                    .unwrap_or_else(|_| input.clone());
                let is_wait = normalized["commands"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|item| item.get("waitFor").is_some()));
                return Ok(run_transport_error_result(
                    &outcome,
                    self.sink.describe(),
                    is_wait,
                    normalized["commit_msg"].as_str(),
                ));
            }
            Err(_) => RunBatchEnvelope::text(outcome.result.clone()),
        };
        Ok(run_tool_result(envelope, &outcome.reminders))
    }
}

/// A run batch's answer as an MCP tool result. `isError` is the envelope's
/// one rule ([`RunBatchEnvelope::is_error`]): a malformed call, or an item or
/// batch that did not succeed. The text is the result's only payload: it
/// carries no `structuredContent`, because the Claude and Codex clients show
/// the model `structuredContent` in place of the text whenever it is present.
/// A failed item reaches the agent as `isError` plus the text's first-line
/// summary; typed per-item statuses reach code through the SDK's `items`.
/// Core composes the text within its own cap, and a model door's reply must
/// arrive whole, so the edge passes the text through untouched.
fn run_tool_result(envelope: RunBatchEnvelope, reminders: &[String]) -> CallToolResult {
    let is_error = envelope.is_error();
    let (text, images) = envelope.presented();
    let blocks = tool_result_blocks(text, images, reminders);
    if is_error {
        CallToolResult::error(blocks)
    } else {
        CallToolResult::success(blocks)
    }
}

#[cfg(test)]
mod run_result_tests {
    use super::*;
    use crate::test_support::get_text;
    use cairn_common::read::{RunItemEnd, RunItemStatus};

    /// A run result's only model-visible payload is its text: a client shows
    /// the model `structuredContent` instead of the text when it is present.
    fn assert_text_only(result: &CallToolResult, text: &str) {
        assert_eq!(result.structured_content, None);
        assert_eq!(result.content.len(), 1);
        assert_eq!(get_text(result), text);
    }

    fn status(exit_code: Option<i32>, ended: RunItemEnd) -> RunItemStatus {
        RunItemStatus {
            exit_code,
            ended,
            succeeded: exit_code == Some(0),
        }
    }

    #[test]
    fn an_item_that_exits_one_is_an_error_whose_only_payload_is_its_text() {
        let text = "1 of 2 items failed: item 2 exited 1.\n\nRan on x.";
        let envelope = RunBatchEnvelope {
            items: vec![
                status(Some(0), RunItemEnd::Exited),
                status(Some(1), RunItemEnd::Exited),
            ],
            ..RunBatchEnvelope::text(text.into())
        };
        let result = run_tool_result(envelope, &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, text);
    }

    /// A failed committing batch reports both outcomes: the failure first, and
    /// the commit that landed after it. The edge passes both through as one
    /// error result.
    #[test]
    fn a_failed_batch_that_committed_is_an_error_carrying_both_outcomes() {
        let text = "1 of 2 items failed: item 2 exited 1.\n\nRan on x.\n\n\u{26a0}\u{fe0f} Committed changes (0123abcd4567) +2/-1 — despite item failure";
        let envelope = RunBatchEnvelope {
            items: vec![
                status(Some(0), RunItemEnd::Exited),
                status(Some(1), RunItemEnd::Exited),
            ],
            ..RunBatchEnvelope::text(text.into())
        };
        let result = run_tool_result(envelope, &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, text);
    }

    #[test]
    fn a_timeout_and_a_lost_batch_are_errors() {
        let timed_out = RunBatchEnvelope {
            items: vec![status(None, RunItemEnd::TimedOut)],
            ..RunBatchEnvelope::text("timed out".into())
        };
        let result = run_tool_result(timed_out, &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, "timed out");
        let lost = RunBatchEnvelope {
            batch: Some(RunItemStatus::failed(RunItemEnd::Lost)),
            ..RunBatchEnvelope::text("lost".into())
        };
        let result = run_tool_result(lost, &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, "lost");
    }

    #[test]
    fn a_successful_or_untyped_batch_is_not_an_error() {
        let ok = RunBatchEnvelope {
            items: vec![status(Some(0), RunItemEnd::Exited)],
            ..RunBatchEnvelope::text("ok".into())
        };
        let result = run_tool_result(ok, &[]);
        assert_eq!(result.is_error, Some(false));
        assert_text_only(&result, "ok");
        let refusal = run_tool_result(RunBatchEnvelope::text("no items".into()), &[]);
        assert_eq!(refusal.is_error, Some(false));
        assert_text_only(&refusal, "no items");
        let malformed = RunBatchEnvelope {
            invalid_input: true,
            ..RunBatchEnvelope::text("bad shape".into())
        };
        assert_eq!(run_tool_result(malformed, &[]).is_error, Some(true));
    }
}

impl CairnMcpServer {
    /// Process residence reported with each callback.
    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    /// The run this server speaks for, when it has a fixed one.
    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref().map(String::as_str)
    }

    /// Extract Codex's per-call thread id from a `tools/call` request's `_meta`
    /// (CAIRN-2549). Codex injects it under the `"threadId"` key for every tool
    /// call, pooled or not; other callers send no such meta and this returns
    /// `None`. The host resolves it only for a pool credential and drops it for
    /// every other. A per-request server never honors it (see
    /// [`Caller::PerRequest`]).
    fn thread_id(&self, meta: &rmcp::model::RequestMetaObject) -> Option<String> {
        if self.per_request {
            return None;
        }
        meta.get("threadId")
            .and_then(|v| v.as_str())
            .map(str::to_string)
    }

    /// Execute one callback through this server's sink and return the full
    /// outcome (handler result plus augmentation reminders). Verbs assemble
    /// reminders into the model-visible text at the edge, after parsing any
    /// structured result.
    pub async fn callback(&self, request: &CallbackRequest) -> CallbackOutcome {
        // From here a panic can no longer claim the call was not sent, and its
        // answer can name the outcome handle the call carries.
        mark_dispatched(request.callback_id.as_deref());
        self.sink.call(request).await
    }

    /// `call_tool` without its panic boundary.
    async fn answer_tool_call(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let server = self.for_request(&context.extensions)?;
        // Every verb can be held open; a client that asked for progress hears
        // a heartbeat while it waits (see `heartbeat`).
        let beat = context.meta.get_progress_token().map(|token| {
            (
                context.peer.clone(),
                token,
                context.ct.clone().cancelled_owned(),
            )
        });
        let tool = request.name.clone();
        let tcc = ToolCallContext::new(server.as_ref(), request, context);
        with_heartbeat(
            server.tool_router.call(tcc),
            beat,
            server.heartbeat_every,
            &tool,
        )
        .await
    }

    /// `read_resource` without its panic boundary.
    async fn answer_resource_read(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, rmcp::ErrorData> {
        let server = self.for_request(&context.extensions)?;
        let uri = &request.uri;
        let thread_id = server.thread_id(&context.meta);
        tracing::info!("read_resource called: uri={}", uri);

        if !uri.starts_with("cairn://") {
            return Err(rmcp::ErrorData::invalid_request(
                format!("Unknown resource scheme: {}", uri),
                None,
            ));
        }
        if let Err(refusal) = classify_uri(uri) {
            return Err(rmcp::ErrorData::invalid_request(
                refusal_message(uri, &refusal),
                Some(refusal_data(&refusal)),
            ));
        }

        // Resource reads use the same composer as the read tool. The host
        // reserves reminders against the receiving backend's limit; re-capping
        // here would cut notices whose delivery has already been recorded.
        let mut payload = serde_json::json!({ "paths": [uri] });
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let callback_request = CallbackRequest {
            answer_bound_ms: None,
            cwd: server.cwd.to_string(),
            run_id: server.run_id.as_ref().map(|r| r.to_string()),
            tool: "read_batch".to_string(),
            payload,
            tool_use_id: provider_tool_use_id(&context.meta),
            thread_id,
            origin: server.origin(),
            callback_id: None,
        };
        let response = server.callback(&callback_request).await;
        let content = serde_json::from_str::<ReadBatchEnvelope>(&response.result)
            .map(|envelope| envelope.text)
            .unwrap_or(response.result);
        let rendered = assemble_reminders(content, &response.reminders);
        let contents = vec![ResourceContents::text(rendered, uri)];
        Ok(ReadResourceResult::new(contents).into())
    }

    /// The server that answers one request. A fixed server answers as itself. A
    /// per-request server answers as the caller the HTTP layer authenticated
    /// for this request, and refuses a request that carries none.
    fn for_request(&self, extensions: &Extensions) -> Result<Cow<'_, Self>, ErrorData> {
        if !self.per_request {
            return Ok(Cow::Borrowed(self));
        }
        let caller = extensions
            .get::<http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<RequestCaller>())
            .ok_or_else(|| {
                ErrorData::invalid_request(
                    "this request carries no authenticated Cairn caller; present a run's bearer token or a client key",
                    None,
                )
            })?;
        let mut server = self.clone();
        match caller {
            RequestCaller::Run { run_id } => server.run_id = Some(Arc::new(run_id.clone())),
            RequestCaller::ApiClient(origin) => {
                server.run_id = None;
                server.client = Some(Arc::new((**origin).clone()));
            }
        }
        Ok(Cow::Owned(server))
    }
}

impl ServerHandler for CairnMcpServer {
    fn discover(
        &self,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<DiscoverResult, ErrorData>> + MaybeSendFuture + '_ {
        // Cairn selects classic initialization. HTTP discovery is stateless;
        // stdio must decline it in classic_stdio_transport before rmcp locks
        // the connection into requiring inline metadata.
        std::future::ready(Err(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            "Method not found",
            None,
        )))
    }

    fn get_info(&self) -> ServerConfig {
        let instructions = "Cairn MCP server for agent orchestration. Three batch verbs: \
             `read` (files, directories, cairn:// resources, and web targets, with per-target \
             `?query` scoping), `write` (ordered file and cairn:// resource mutations; \
             `commit_msg` commits file edits), and `run` (shell commands, inline code, and \
             skill scripts). Each tool's description carries its full contract; reading a \
             cairn:// resource returns its affordances inline."
            .to_string();

        let mut info = ServerConfig::default();
        info.capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_resources()
            .build();
        info.server_info = Implementation::new("cairn", env!("CARGO_PKG_VERSION"));
        info.instructions = Some(instructions);
        info
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let result = ListToolsResult::with_all_items(self.tool_router.list_all());
        // Best-effort and tiny: a launcher that cannot see the file times out
        // on its own, and `tools/list` is answered either way.
        if let Some(path) = &self.tools_listed_file {
            if let Err(error) = std::fs::write(path.as_path(), b"") {
                tracing::warn!(
                    "could not write the tools/list readiness file {}: {error}",
                    path.display()
                );
            }
        }
        Ok(result)
    }

    /// Every return and `?` in the handler yields a `Result`, which rmcp
    /// answers either way; a panic is the one exit that would leave the call
    /// unanswered, so it is caught here and answered as a tool error.
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let tool = request.name.clone();
        // Only a write's answer draws recovery reads from what it submitted.
        let submitted = (tool == "write")
            .then(|| request.arguments.clone().map(serde_json::Value::Object))
            .flatten();
        match catch_panic(self.answer_tool_call(request, context)).await {
            Ok(response) => response,
            Err(panic) => {
                tracing::error!(
                    tool = %tool,
                    dispatched = panic.dispatched,
                    panic = %panic.message,
                    "tool call handler panicked; answered as an internal error"
                );
                Ok(handler_panic_result(
                    &tool,
                    &panic.message,
                    panic.dispatched,
                    submitted.as_ref(),
                    panic.callback_id.as_deref(),
                )
                .into())
            }
        }
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, rmcp::ErrorData> {
        match catch_panic(self.answer_resource_read(request, context)).await {
            Ok(response) => response,
            Err(panic) => {
                tracing::error!(
                    panic = %panic.message,
                    "resource read handler panicked; answered as an internal error"
                );
                Err(rmcp::ErrorData::internal_error(
                    format!(
                        "Cairn's tool shim hit an internal error reading this resource. A read changes nothing, so it is safe to retry. internal error: {}",
                        truncate_chars(&redact_command(&panic.message), 300)
                    ),
                    None,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{get_text, test_server, RecordingSink};
    use rmcp::{
        model::ClientConfig, ClientHandler, ClientLifecycleMode, ClientServiceExt, ServiceExt,
    };

    #[derive(Clone)]
    struct LifecycleClient;

    impl ClientHandler for LifecycleClient {
        fn get_info(&self) -> ClientConfig {
            let mut info = ClientConfig::default();
            info.protocol_version = rmcp::model::ProtocolVersion::V_2025_11_25;
            info
        }
    }

    #[tokio::test]
    async fn discovery_declines_negotiated_lifecycle_and_classic_init_lists_core_tools() {
        let body = "r".repeat(12_000);
        let reminders = vec!["Keep this claimed reminder intact.".to_string()];
        let expected = assemble_reminders(body.clone(), &reminders);
        let sink = RecordingSink::answering(CallbackOutcome {
            result: serde_json::json!({
                "text": body, "images": [], "segments": []
            })
            .to_string(),
            reminders,
            transport_ok: true,
            ..Default::default()
        });
        let mcp = CairnMcpServer::new(
            sink.clone(),
            Caller::Fixed {
                run_id: Some("run-1".to_string()),
                cwd: "/test/path".to_string(),
            },
        );
        let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            let _ = mcp
                .serve(crate::classic_stdio_transport(server_transport))
                .await
                .expect("server should start")
                .waiting()
                .await;
        });
        let client = LifecycleClient
            .serve_with_lifecycle(
                client_transport,
                ClientLifecycleMode::Auto {
                    preferred_versions: vec![rmcp::model::ProtocolVersion::V_2026_07_28],
                    legacy_version: Some(rmcp::model::ProtocolVersion::V_2025_11_25),
                },
            )
            .await
            .expect("auto client should fall back to classic initialization");
        assert_eq!(
            client
                .peer_info()
                .expect("initialized server info")
                .protocol_version,
            rmcp::model::ProtocolVersion::V_2025_11_25
        );
        let mut names = client
            .list_tools(None)
            .await
            .expect("tools/list after same-connection fallback")
            .tools
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(names, ["read", "run", "write"]);

        let uri = "cairn://p/cairn/1";
        let resource = client
            .read_resource(ReadResourceRequestParams::new(uri))
            .await
            .expect("resource read through the host composer");
        let resource = serde_json::to_value(resource).unwrap();
        let text = resource["contents"][0]["text"].as_str().unwrap();
        assert_eq!(text, expected);
        assert!(text.len() > cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES);
        let requests = sink.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].tool, "read_batch");
        assert_eq!(requests[0].payload["paths"][0], uri);
        assert!(requests[0].is_model_facing());

        client.cancel().await.expect("classic client should cancel");
        server.await.expect("server task");
    }

    /// Claude moves a tool result past about 50,000 characters to a file unless
    /// the tool declares a larger size, so every tool declares the ceiling and
    /// the host's composer, not the client, decides what a result shows.
    #[test]
    fn every_tool_declares_its_result_size() {
        let key = "anthropic/maxResultSizeChars";
        let tools = test_server().tool_router.list_all();
        assert!(!tools.is_empty());
        for tool in tools {
            let declared = tool.meta.as_ref().and_then(|meta| meta.0.get(key));
            assert_eq!(
                declared,
                Some(&serde_json::json!(
                    cairn_common::delivery::AGENT_TOOL_RESULT_CHAR_CEILING
                )),
                "{}",
                tool.name
            );
        }
    }

    /// Antigravity (`agy acp`) injects `toolSummary` into every eager MCP
    /// tool's `required` list; if a tool schema already declares `toolSummary`,
    /// `agy` silently ends the turn. Guard every Cairn MCP tool schema
    /// recursively against declaring `toolSummary` in any `properties` or
    /// `required` field.
    #[test]
    fn no_tool_schema_declares_tool_summary() {
        fn assert_no_tool_summary(tool_name: &str, path: &str, value: &serde_json::Value) {
            match value {
                serde_json::Value::Object(map) => {
                    if let Some(serde_json::Value::Object(props)) = map.get("properties") {
                        assert!(
                            !props.contains_key("toolSummary"),
                            "tool `{tool_name}` declares `toolSummary` in properties at `{path}`"
                        );
                    }
                    if let Some(serde_json::Value::Array(req)) = map.get("required") {
                        assert!(
                            !req.iter().any(|item| item.as_str() == Some("toolSummary")),
                            "tool `{tool_name}` declares `toolSummary` in required at `{path}`"
                        );
                    }
                    for (k, v) in map {
                        let next_path = if path.is_empty() {
                            k.clone()
                        } else {
                            format!("{path}.{k}")
                        };
                        assert_no_tool_summary(tool_name, &next_path, v);
                    }
                }
                serde_json::Value::Array(items) => {
                    for (idx, item) in items.iter().enumerate() {
                        assert_no_tool_summary(tool_name, &format!("{path}[{idx}]"), item);
                    }
                }
                _ => {}
            }
        }

        let tools = test_server().tool_router.list_all();
        assert!(!tools.is_empty());
        for tool in tools {
            let schema = serde_json::to_value(&tool.input_schema)
                .expect("tool input_schema should serialize to JSON");
            assert_no_tool_summary(&tool.name, "", &schema);
        }
    }

    /// `tools/list` writes the readiness file it was given, and is answered
    /// all the same when that file cannot be written.
    #[tokio::test]
    async fn list_tools_writes_its_readiness_file_and_answers_when_it_cannot() {
        let dir = std::env::temp_dir().join(format!(
            "tools-listed-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let writable = dir.join("launch-cairn");
        let unwritable = dir.join("no-such-dir").join("launch-cairn");

        for (path, written) in [(&writable, true), (&unwritable, false)] {
            let mcp = test_server().with_tools_listed_file(path.clone());
            let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
            let server = tokio::spawn(async move {
                let service = mcp.serve(server_transport).await.expect("serve mcp");
                let _ = service.waiting().await;
            });
            let client = LifecycleClient
                .serve_with_lifecycle(
                    client_transport,
                    ClientLifecycleMode::Auto {
                        preferred_versions: vec![rmcp::model::ProtocolVersion::V_2025_11_25],
                        legacy_version: None,
                    },
                )
                .await
                .expect("client connect");
            assert!(!path.exists(), "written before tools/list: {path:?}");

            let listed = client.list_tools(None).await.expect("tools/list");
            assert!(!listed.tools.is_empty());
            assert_eq!(path.exists(), written, "{path:?}");

            client.cancel().await.expect("client cancel");
            server.await.expect("server join");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The `run` tool's advertised timeout contract is prose in two places — the
    /// tool description and the `RunItemInput.timeout` schema description — while
    /// the bound is enforced in cairn-core. They drifted once already: both
    /// surfaces promised a 600,000 ms maximum that no layer enforced, so an agent
    /// asking for an hour had no way to know whether it would get one. Bind the
    /// advertised text to the shared constant so it cannot silently rot again.
    #[test]
    fn the_advertised_run_timeout_contract_matches_the_enforced_ceiling() {
        use cairn_common::run_contract::{RUN_BATCH_CEILING_HOURS, RUN_GRACE_WINDOW_MS};

        let mcp = test_server();
        let run = mcp
            .tool_router
            .list_all()
            .into_iter()
            .find(|tool| tool.name == "run")
            .expect("run tool should exist");

        let ceiling = format!("{RUN_BATCH_CEILING_HOURS}-hour");
        // Both surfaces must name the grace window, but prose reads it either as
        // "120 seconds" or "120-second" depending on position. Normalize the
        // hyphen so the assertion pins the number and unit, not the grammar.
        let grace = format!("{} second", RUN_GRACE_WINDOW_MS / 1_000);
        let normalize = |text: &str| text.replace('-', " ");
        let description = run
            .description
            .as_ref()
            .expect("run tool should be described")
            .to_string();
        assert!(
            description.contains(&ceiling),
            "the run description must name the enforced ceiling ({ceiling}): {description}"
        );
        assert!(
            normalize(&description).contains(&grace),
            "the run description must name the grace window ({grace}): {description}"
        );
        // Tenet 1297: a fully declared batch stays open for its declared need,
        // and only a batch past its window suspends.
        assert!(
            description.contains("every item declares a `timeout` stays open")
                && description.contains("Only a batch that outlives its window suspends"),
            "the run description must state the declared-need hold: {description}"
        );

        let schema = serde_json::Value::Object((*run.input_schema).clone());
        let timeout = run_item_timeout_description(&schema);
        assert!(
            timeout.contains(&ceiling),
            "RunItemInput.timeout must name the enforced ceiling ({ceiling}): {timeout}"
        );
        assert!(
            timeout.to_lowercase().contains("omit"),
            "RunItemInput.timeout must say what omitting it means: {timeout}"
        );

        // Host items that cannot suspend (REPL sends, decide items) are bounded
        // by the grace window, not the batch ceiling. Advertising one generic
        // bound over both classes is what made the contract describe states the
        // system cannot reach.
        for surface in [&description, &timeout] {
            assert!(
                normalize(surface).contains(&grace),
                "the host-item bound ({grace}) must be advertised alongside the batch ceiling: {surface}"
            );
        }

        // MCP-tool items suspend with their batch, so no surface may claim the
        // host-item cap cuts them.
        for surface in [&description, &timeout] {
            assert!(
                !surface.contains("MCP-tool, REPL"),
                "MCP-tool items are no longer capped at the window: {surface}"
            );
        }

        // The retired maximum. Any layer re-advertising it is advertising a bound
        // nothing enforces, which is the exact defect being fixed here.
        for surface in [&description, &timeout] {
            assert!(
                !surface.contains("600000") && !surface.contains("600,000"),
                "the retired 600000 ms maximum must not be advertised: {surface}"
            );
        }
    }

    /// A committing batch commits what it left whatever its items' exit codes,
    /// so neither the run description nor the `commit_msg` field may promise a
    /// commit only after success: an agent reading that uses a committing batch
    /// as a gate and lands a failing tree.
    #[test]
    fn the_advertised_commit_msg_contract_commits_despite_failed_items() {
        let run = test_server()
            .tool_router
            .list_all()
            .into_iter()
            .find(|tool| tool.name == "run")
            .expect("run tool should exist");
        let description = run.description.as_deref().unwrap_or_default().to_string();
        let schema = serde_json::Value::Object((*run.input_schema).clone());
        let field = schema
            .pointer("/properties/commit_msg/description")
            .and_then(|value| value.as_str())
            .unwrap_or_else(|| panic!("commit_msg description missing: {schema}"))
            .to_string();
        for surface in [&description, &field] {
            assert!(
                surface.contains("a failed item does not prevent the commit"),
                "{surface}"
            );
            for promise in ["once after success", "commits once after success"] {
                assert!(!surface.contains(promise), "{promise}: {surface}");
            }
        }
    }

    /// Pull `RunItemInput.timeout`'s description out of the generated schema,
    /// tolerating either schemars definition key. A panic here means the schema
    /// shape moved and the assertion above stopped covering anything.
    fn run_item_timeout_description(schema: &serde_json::Value) -> String {
        for defs in ["definitions", "$defs"] {
            if let Some(description) = schema
                .pointer(&format!(
                    "/{defs}/RunItemInput/properties/timeout/description"
                ))
                .and_then(|value| value.as_str())
            {
                return description.to_string();
            }
        }
        panic!("RunItemInput.timeout description missing from the run tool schema: {schema}");
    }

    #[test]
    fn test_unified_edit_tool_visible() {
        let mcp = test_server();

        let all_tools = mcp.tool_router.list_all();
        let all_names: Vec<&str> = all_tools.iter().map(|t| t.name.as_ref()).collect();

        assert!(
            all_names.contains(&"write"),
            "write tool should be in tool router"
        );
        assert!(
            !all_names.contains(&"edit"),
            "edit tool should not exist after replacement"
        );
        assert!(
            !all_names.contains(&"message"),
            "message tool should not exist after replacement"
        );
        assert!(
            !all_names.contains(&"add_comment"),
            "add_comment tool should not exist after replacement"
        );
        assert!(
            !all_names.contains(&"update_issue"),
            "update_issue tool should not exist after replacement"
        );
    }
    #[test]
    fn only_a_fixed_server_honors_the_pooled_thread_id() {
        // Codex injects `_meta.threadId` on every pooled tool call (CAIRN-2549);
        // other callers send no such key.
        let mut meta = rmcp::model::RequestMetaObject::default();
        assert_eq!(test_server().thread_id(&meta), None);
        meta.insert(
            "threadId".to_string(),
            serde_json::Value::String("thread-xyz".to_string()),
        );
        assert_eq!(
            test_server().thread_id(&meta).as_deref(),
            Some("thread-xyz")
        );

        // A per-request server answers only as its authenticated run, so a
        // client-chosen thread never reaches the host.
        let per_request = CairnMcpServer::new(
            RecordingSink::answering(CallbackOutcome::default()),
            Caller::PerRequest,
        );
        assert_eq!(per_request.thread_id(&meta), None);
    }

    #[tokio::test]
    async fn read_rejects_empty_paths() {
        let mcp = test_server();
        let result = mcp
            .read(
                Parameters(ReadFileInput::for_paths(vec![])),
                rmcp::model::RequestMetaObject::default(),
            )
            .await
            .unwrap();
        assert!(result.is_error.unwrap_or(false));
        assert!(get_text(&result).contains("non-empty"));
    }

    #[tokio::test]
    async fn read_returns_callback_text_byte_exact() {
        let canonical = "cairn://p/CAIRN/4297/1/builder";
        let envelope = serde_json::json!({
            "text": canonical,
            "images": [],
            "segments": []
        })
        .to_string();
        let sink = RecordingSink::answering(CallbackOutcome {
            result: envelope,
            reminders: Vec::new(),
            transport_ok: true,
            failure: None,
            refusal: None,
        });
        let mcp = CairnMcpServer::new(
            sink.clone(),
            Caller::Fixed {
                run_id: None,
                cwd: "/test/path".to_string(),
            },
        );
        let result = mcp
            .read(
                Parameters(ReadFileInput::for_paths(vec![
                    "cairn:~/db/intent/1?format=json".to_string(),
                ])),
                rmcp::model::RequestMetaObject::default(),
            )
            .await
            .expect("read result");

        assert_eq!(get_text(&result), canonical);
        // The home shorthand is forwarded raw; the host resolves it from the run.
        assert_eq!(
            sink.requests()[0].payload["paths"][0],
            "cairn:~/db/intent/1?format=json"
        );
    }

    /// The host collapses repeated affordance blocks only for reads marked
    /// model-facing, so the MCP tool
    /// must mark its reads and the CLI must not.
    #[tokio::test]
    async fn the_read_tool_marks_its_reads_model_facing_and_the_cli_does_not() {
        let envelope = serde_json::json!({"text": "body", "images": [], "segments": []});
        let sink = RecordingSink::answering(CallbackOutcome {
            result: envelope.to_string(),
            reminders: Vec::new(),
            transport_ok: true,
            failure: None,
            refusal: None,
        });
        let mcp = CairnMcpServer::new(
            sink.clone(),
            Caller::Fixed {
                run_id: Some("run-1".to_string()),
                cwd: "/test/path".to_string(),
            },
        );
        let input = || ReadFileInput::for_paths(vec!["https://example.com/hiscores".to_string()]);
        mcp.read(
            Parameters(input()),
            rmcp::model::RequestMetaObject::default(),
        )
        .await
        .expect("tool read");
        mcp.read_cli(input()).await.expect("cli read");

        let requests = sink.requests();
        assert!(requests[0].is_model_facing(), "{:?}", requests[0].payload);
        assert!(!requests[1].is_model_facing(), "{:?}", requests[1].payload);
        assert_eq!(requests[1].payload["_cairn_origin"], "cli");
    }

    /// The host claims a run's queued deliveries only at a model-facing tool
    /// boundary, so the write and run tools must mark their calls too, or
    /// Codex's mid-turn steers would wait for the turn end. The CLI's write is
    /// not model-facing.
    #[tokio::test]
    async fn the_write_and_run_tools_mark_their_calls_model_facing_and_the_cli_does_not() {
        let sink = RecordingSink::answering(CallbackOutcome {
            result: "ok".to_string(),
            transport_ok: true,
            ..Default::default()
        });
        let mcp = CairnMcpServer::new(
            sink.clone(),
            Caller::Fixed {
                run_id: Some("run-1".to_string()),
                cwd: "/test/path".to_string(),
            },
        );
        let change = || {
            Parameters(
                serde_json::from_value::<ChangeInput>(serde_json::json!({
                    "changes": [{
                        "target": "cairn://p/CAIRN/1/messages",
                        "mode": "append",
                        "payload": {"content": "hi"}
                    }]
                }))
                .expect("valid ChangeInput"),
            )
        };
        mcp.write(change(), rmcp::model::RequestMetaObject::default())
            .await
            .expect("tool write");
        mcp.write_cli(change()).await.expect("cli write");
        mcp.run(
            Parameters(RawRunInput(
                serde_json::json!({"commands": [{"command": "true"}]}),
            )),
            rmcp::model::RequestMetaObject::default(),
        )
        .await
        .expect("tool run");

        let requests = sink.requests();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[0].tool, "write");
        assert!(requests[0].is_model_facing(), "{:?}", requests[0].payload);
        assert!(!requests[1].is_model_facing(), "{:?}", requests[1].payload);
        assert_eq!(requests[1].payload["_cairn_origin"], "cli");
        assert_eq!(requests[2].tool, "run");
        assert!(requests[2].is_model_facing(), "{:?}", requests[2].payload);
        // What the host's front door will see: the stamp passes the grammar.
        assert!(
            cairn_common::run_grammar::normalize_run_input(&requests[2].payload)
                .expect("origin stamp is accepted")
                .1
                .is_empty()
        );
    }

    fn lost_answer(kind: crate::output::CallbackFailureKind, elapsed_secs: u64) -> CallbackOutcome {
        CallbackOutcome {
            result: format!(
                "Error calling Tauri: {}: cause [after {elapsed_secs}.0s; x]",
                kind.word()
            ),
            failure: Some(crate::output::CallbackFailure {
                kind,
                elapsed: std::time::Duration::from_secs(elapsed_secs),
            }),
            ..Default::default()
        }
    }

    fn server_over(sink: Arc<RecordingSink>) -> CairnMcpServer {
        CairnMcpServer::new(
            sink,
            Caller::Fixed {
                run_id: Some("run-1".to_string()),
                cwd: "/test/path".to_string(),
            },
        )
    }

    /// A lost read answer used to come back as a SUCCESSFUL read whose text
    /// was the transport string, because the envelope parse fell back to raw
    /// text. Transport failure is checked first, on the tool and the shell's
    /// envelope path alike; a delivered non-envelope answer still shows as
    /// text.
    #[tokio::test]
    async fn a_lost_read_answer_is_an_error_never_a_successful_read() {
        use crate::output::CallbackFailureKind::Timeout;
        let mcp = server_over(RecordingSink::answering(lost_answer(Timeout, 195)));
        let input = || ReadFileInput::for_paths(vec!["cairn:~/tasks".to_string()]);
        let result = mcp
            .read(
                Parameters(input()),
                rmcp::model::RequestMetaObject::default(),
            )
            .await
            .expect("read result");
        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(
            text.contains("class: timeout") && text.contains("retrying it is safe"),
            "{text}"
        );
        assert!(mcp
            .read_cli(input())
            .await
            .unwrap()
            .is_error
            .unwrap_or(false));
        let envelope = mcp.read_envelope("cairn:~/tasks").await;
        assert!(
            envelope
                .as_ref()
                .is_err_and(|text| text.contains("No result was delivered")),
            "{envelope:?}"
        );

        let malformed = server_over(RecordingSink::answering(CallbackOutcome {
            result: "not an envelope".to_string(),
            transport_ok: true,
            ..Default::default()
        }));
        let result = malformed
            .read(
                Parameters(input()),
                rmcp::model::RequestMetaObject::default(),
            )
            .await
            .unwrap();
        assert!(!result.is_error.unwrap_or(false));
        assert_eq!(get_text(&result), "not an envelope");
        assert_eq!(
            malformed.read_envelope("cairn:~/tasks").await.unwrap_err(),
            "not an envelope"
        );
    }

    /// A write whose answer was lost forbids its own repeat and names the
    /// reads that settle it, drawn from the targets it sent.
    #[tokio::test]
    async fn a_lost_write_answer_names_its_recovery_reads() {
        use crate::output::CallbackFailureKind::Reset;
        let mcp = server_over(RecordingSink::answering(lost_answer(Reset, 30)));
        let change = serde_json::from_value::<ChangeInput>(serde_json::json!({
            "changes": [
                {"target": "cairn:~/terminal/dev", "mode": "create", "payload": {"command": "x"}},
                {"target": "file:src/a.rs", "mode": "create", "payload": {"content": "x"}}
            ],
            "commit_msg": "add a"
        }))
        .expect("valid ChangeInput");
        let result = mcp
            .write(
                Parameters(change),
                rmcp::model::RequestMetaObject::default(),
            )
            .await
            .unwrap();
        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(text.contains("Do not repeat this write"), "{text}");
        assert!(
            text.contains(
                r#"read({paths:["cairn:~/terminal/dev","cairn:~/terminal","cairn:@/vcs/log?limit=5","cairn:@/vcs/diff"]})"#
            ),
            "{text}"
        );
        assert!(text.contains("`add a` is not proof"), "{text}");
    }

    async fn run_through_failure(
        kind: crate::output::CallbackFailureKind,
        elapsed_secs: u64,
        input: serde_json::Value,
    ) -> CallToolResult {
        let sink = RecordingSink::answering(CallbackOutcome {
            result: format!(
                "Error calling Tauri: {}: cause [after 1.0s; x]",
                kind.word()
            ),
            failure: Some(crate::output::CallbackFailure {
                kind,
                elapsed: std::time::Duration::from_secs(elapsed_secs),
            }),
            ..Default::default()
        });
        let mcp = CairnMcpServer::new(
            sink,
            Caller::Fixed {
                run_id: None,
                cwd: "/test/path".to_string(),
            },
        );
        mcp.run(
            Parameters(RawRunInput(input)),
            rmcp::model::RequestMetaObject::default(),
        )
        .await
        .expect("run result")
    }

    /// A lost `run` answer used to come back as a SUCCESSFUL tool result whose
    /// text was the transport string. It is an error now, carrying the verdict
    /// line that tells the agent what its batch may have done.
    #[tokio::test]
    async fn a_run_transport_failure_is_an_error_with_its_verdict() {
        use crate::output::CallbackFailureKind::*;
        let wait = run_through_failure(
            Reset,
            2,
            serde_json::json!({"commands": [{"waitFor": {"duration": "3m"}}]}),
        )
        .await;
        assert!(wait.is_error.unwrap_or(false));
        assert!(get_text(&wait).contains("NOT armed"), "{}", get_text(&wait));
        assert!(get_text(&wait).contains("class: reset"));

        let commit = run_through_failure(
            Reset,
            30,
            serde_json::json!({"commands": [{"command": "x"}], "commit_msg": "tighten parser"}),
        )
        .await;
        assert!(commit.is_error.unwrap_or(false));
        let text = get_text(&commit);
        assert!(
            text.contains("cairn:@/vcs/log?limit=5") && text.contains("tighten parser"),
            "{text}"
        );

        let late = run_through_failure(
            Timeout,
            195,
            serde_json::json!({"commands": [{"command": "x"}]}),
        )
        .await;
        assert!(late.is_error.unwrap_or(false));
        let text = get_text(&late);
        assert!(
            text.contains("may still be holding this batch durably"),
            "{text}"
        );
    }
}
