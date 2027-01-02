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
use crate::schemas::{RawChangeInput, RawReadInput, RawRunInput, RawSearchInput, ReadFileInput};
use crate::sink::{CallbackSink, RequestCaller};

fn tool_result_size_meta() -> rmcp::model::MetaObject {
    let mut meta = serde_json::Map::new();
    meta.insert(
        "anthropic/maxResultSizeChars".into(),
        cairn_common::delivery::AGENT_TOOL_RESULT_CHAR_CEILING.into(),
    );
    rmcp::model::MetaObject(meta)
}

#[derive(Clone, Debug)]
pub enum Caller {
    Fixed { run_id: Option<String>, cwd: String },
    PerRequest,
}

#[derive(Clone)]
pub struct CairnMcpServer {
    sink: Arc<dyn CallbackSink>,
    per_request: bool,
    cwd: Arc<String>,
    run_id: Option<Arc<String>>,
    client: Option<Arc<cairn_common::protocol::ApiClientOrigin>>,
    tool_router: Arc<ToolRouter<Self>>,
    heartbeat_every: Duration,
    tools_listed_file: Option<Arc<std::path::PathBuf>>,
}

#[tool_router]
impl CairnMcpServer {
    pub fn new(sink: Arc<dyn CallbackSink>, caller: Caller) -> Self {
        let (per_request, run_id, cwd) = match caller {
            Caller::Fixed { run_id, cwd } => (false, run_id, cwd),
            // WHY: a per-request caller's process location would name a directory on another machine.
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

    pub fn with_tools_listed_file(mut self, path: std::path::PathBuf) -> Self {
        self.tools_listed_file = Some(Arc::new(path));
        self
    }

    fn origin(&self) -> Option<cairn_common::protocol::DispatchOrigin> {
        use cairn_common::protocol::DispatchOrigin;

        if let Some(client) = &self.client {
            Some(DispatchOrigin::ApiClient(Box::new((**client).clone())))
        } else if self.per_request && self.run_id.is_some() {
            Some(DispatchOrigin::RunCredential)
        } else {
            None
        }
    }

    #[cfg(test)]
    pub(crate) fn with_heartbeat_interval(mut self, every: Duration) -> Self {
        self.heartbeat_every = every;
        self
    }

    #[tool(
        description = r#"Apply ordered file and resource mutations through one carrier. Items in `changes` apply in input order.

Targets:
- File: `file:path/to/file` (worktree-relative; bare `file:` is the worktree root, `file:/abs` is absolute). create/replace/append take `payload:{content}`; patch takes `payload:{diff}` OR `payload:{old_string, new_string}` (optional `replace_all`); unified_patch takes `payload:{patch}` containing a native `*** Begin Patch` envelope with add/update/delete sections; delete needs no payload; `rename` takes `payload:{new_name, and exactly one of old_name | symbol_at}` and performs an ast-grep-backed structural rename of an identifier across the worktree as one commit; it never moves or renames files, and it previews unless the call has `preview:false`: land the preview with `mode:"apply"`. `revert` takes exactly `payload:{commit}`, a full commit id, on bare `file:` as the sole change; it always creates a new child commit and supports neither `preview` nor `atomic:false`. For a structural gap in a patch, put `~~*~~` in `old_string` between a head and tail anchor to replace everything in between: span by default, balanced only with the contiguous delimiter-pair token (`{~~*~~}`, delimiters immediately adjacent to the marker; the own-line `{\n~~*~~\n}` form spans). The head must match exactly once, even with `replace_all`. Multiple `~~*~~` markers span non-contiguous regions; escape a literal marker with a leading backslash. Example: `payload:{old_string: "fn validate(t) {~~*~~}", new_string: "fn validate(t) { verify(t); }"}`.
- Resource: canonical `cairn://p/PROJECT/...`, `cairn:~/...` for your running node, or `cairn:@/...` for its project. Modes: create, append, patch, replace, delete.

Don't guess a resource's payload: `read` the target first. Its affordance block lists each action (mode, address, typed keys) and names where every key's meaning and an example read (`cairn://help?kind=<slug>`, or the address with `?affordance=full`). A refused mutation lists what the resource accepts, with the example and that address.

A mode synonym (`update`, `add`, `insert`, `remove`) is carried out as the mode it means, reported as an `Adjusted:` line. Task and question appends (`cairn:~/tasks`, `cairn:~/questions`) and a waiting `cairn://requests` append (`fenced_command` waits by default) block until results return; a write to an operator-gated place suspends your turn until the operator answers, and that place's affordance action says so. Change reports list per-item `applied` and `failures`. To fix a refused or partly applied write, send it again rather than retyping it: `write({from:"cairn:~/calls/12", only:"failed", patch:[{old_string:"body", new_string:"note"}]})`. A write that applied anything is sent again only with `only`, or with those items in `drop`."#,
        meta = tool_result_size_meta()
    )]
    pub(crate) async fn write(
        &self,
        params: Parameters<RawChangeInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let Parameters(RawChangeInput(input)) = params;
        self.write_with_origin(input, meta, false).await
    }

    pub async fn write_cli(
        &self,
        input: serde_json::Value,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        // WHY: only judged here; the host normalizes the call it is sent and reports each change.
        let mut judged = input.clone();
        cairn_common::change_validation::normalize_change_value(&mut judged);
        let errors = cairn_common::change_validation::validate_change_value(&judged);
        if !errors.is_empty() {
            let text = cairn_common::change_validation::render_validation_errors(&errors);
            return Ok(CallToolResult::success(vec![ContentBlock::text(text)]));
        }
        if let Err(message) = self.check_change_targets(&judged) {
            return Ok(CallToolResult::success(vec![ContentBlock::text(message)]));
        }
        self.write_with_origin(input, rmcp::model::RequestMetaObject::default(), true)
            .await
    }

    async fn write_with_origin(
        &self,
        mut payload: serde_json::Value,
        meta: rmcp::model::RequestMetaObject,
        standalone_cli: bool,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let thread_id = self.thread_id(&meta);
        tracing::info!(
            "write called: {} changes, payload {} bytes",
            payload["changes"].as_array().map_or(0, Vec::len),
            payload.to_string().len()
        );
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
            // WHY: minted once, before the first send: the sink's retries resend this request and must
            // keep its id.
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

    #[tool(
        description = r#"Read one or more files, directories, or Cairn resources in a single call. `paths` is an ordered, non-empty array of target URIs; results return in order, each under a `=== <uri> [suffix] ===` header. Read opens an address you hold; `search` finds the ones you do not.

Instead of paths, `js` takes an async JavaScript or TypeScript body for Cairn reads, SQL, and bounded asks, with no executor (cairn://skills/js-cells). `run({js})` adds admitted mutations and waits.

Targets (mix freely within one call):
- File: `file:` (worktree root), `file:src/lib.rs` (worktree-relative), `file:/abs/path` (absolute / global)
- Resource: canonical `cairn://p/PROJECT[/NUMBER[/EXEC/NODE[/sub]]]` and the other `cairn://` families (posts, executors, models, inference, skills, help); `cairn:~/...` resolves against the run home. Source-control questions need no checkout: `cairn:@/vcs/diff`, `/vcs/ancestry` (fork point, ahead/behind, is X in main), `/vcs/log` and `/vcs/blame` answer from the store; they name revisions with `to=`/`from=` (`commit=` on diff, `rev=` on blame), each taking any ref `branch=` accepts. `cairn:~/impact` ranks the files your branch is likely to affect, with reasons; `cairn:@/impact?files=a.rs,b.rs` asks the same of files you name; both accept `symbols=Foo,bar`. `cairn:~/relevant` lists the files, issues, tenets, docs and skills that bear on what you are doing now and that you have not opened, each with its reason. Services are project-declared supervised processes at `cairn://p/PROJECT/services/<name>` (with `/status` and `/log`), controlled with a `write` patch `{action:"start"|"stop"|"restart"}` and called with an append `{method, params}`. A thread's durable files live in its buckets at `cairn://p/PROJECT/t/THREAD/buckets/<name>/<path>`: a read lists a folder or returns an object's text (grep works on it), and `cairn bucket get|put` moves large files. Every resource read returns a short affordance block listing its filters, links, and actions; `?affordance=full` returns the full contract in place.
- Web: `http(s)://...` returns Markdown (including remote PDFs). GitHub PRs, issues, their listings and releases use GitHub's public API; `?full` reads the page. Local `file:` PDFs return text.
- Images: reading an image (an image file, `cairn:~/browser?screenshot`, a stored image URI) shows it to BOTH you and the user, and a durable `![label](cairn://p/PROJECT/ISSUE/images/N)` reference renders in the transcript to carry the image forward.

Per-target scoping rides in each URI's query string — append `?key=value&...`:
- Files: `offset=N` skips N leading lines; `limit=N` returns N lines; `offset=-N` tails. `branch=REF` reads content as of another revision (a branch name, commit, or node URI) without switching branches. `issue_history=true|verbose` appends issues that touched the file.
- Status: append bare `?status` to Cairn addresses (for example `cairn:@/123?status`) to read their dated stored state without the full body. Batch up to 128 status targets in one read, including beside ordinary targets. Do not combine the flag with other query keys; `?status=active` on a collection is still a filter.
- Upstream sync: the node that owns an open sync issue's branch reads `cairn:~/upstream-sync` (`?format=json` for data) and patches the same address with the returned merge coordinate and its decisions.
- Metrics: collection JSON accepts `trend=true` for the latest 24 attempts on each metric in the page. Detail history accepts `since`, `until`, and a reading `cursor`. Detail JSON adds alert and prediction ledgers with `alerts=true` and `predictions=true`; follow their independent `alert_cursor` and `prediction_cursor`.
- Grep: `grep=REGEX` filters any one target's rendered text to its matching lines, as `N:text` (context lines as `N-text`). Modifiers: `-i`, `-A=N`/`-B=N`/`-C=N`, `output_mode=count`, `head_limit=N` to cap matches (context lines do not count) and `head_offset=N` to skip that many, bare `only_matching` to print just each matched text (for pulling fields out of JSON), `exclude=REGEX` to drop lines matching a second pattern before counting and `head_limit` (honours `-i`; needs `grep=`, so `grep=^&exclude=B` reads all but B). A line over 400 characters prints as windows around its matches with a `[line N: L chars …]` marker. A capped grep reports the FULL result's counts and marks itself partial (`8 of 23 matches shown`) with a `continue:` footer that returns only the next matches. Beside grep, `offset`/`limit` choose the lines grep searches, or, on a resource whose own `offset` pages its records (vcs/log, /issues, db rows), the page it searches. `&` and `+` are literal inside a value; use `%26` for a literal `&` that immediately precedes a recognized key token.
- Structure: `outline` (bare flag) renders the signature skeleton of a file or directory; `ast=PATTERN` filters one file by an ast-grep pattern (real code with `$VAR`/`$$$` metavariables, e.g. `ast=console.log($$$)`). `symbol=NAME` reads one declaration in a single file (e.g. `symbol=Client.fetch`, optionally with `branch=REF`). Symbol navigation lives on `cairn:~/symbols/{name}?op=definition|references|callers|implementations` (`in=GLOB` scopes it).
- Resources: `offset`/`limit` page rendered lines, and each collection takes its own keys (e.g. `/issues?status=active&limit=20`, `/messages?since=EPOCH`); the affordance block lists them. `sql=` on `cairn:~/search`, `cairn:@/search` or `cairn://search` runs read-only SQL over what search indexes (`cairn://help?kind=workspace-search`). Raw transcripts (`/chat/raw?format=json`) return JSONL, one event per line.

Partial failures never abort: a failed target stays in place under an `[error]` header. A read's budget is the largest result your client delivers to the model whole; it is not a ration on your context. Batch everything you might need into one read: small targets come back whole, and each large one shows its head with its own `continue:` footer. Then follow only the continuations you still need, together in one read.

Every `read`, `search`, `write` and `run` reply ends with that call's address (`Call cairn:~/calls/12.`): read it to see what the call sent and what each item did, or send it again, edited, with the same verb and `from`."#,
        meta = tool_result_size_meta()
    )]
    pub(crate) async fn read(
        &self,
        params: Parameters<RawReadInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let Parameters(RawReadInput(input)) = params;
        self.read_with_origin(input, meta, false).await
    }

    pub async fn read_cli(&self, input: ReadFileInput) -> Result<CallToolResult, rmcp::ErrorData> {
        self.read_with_origin(
            serde_json::json!(input),
            rmcp::model::RequestMetaObject::default(),
            true,
        )
        .await
    }

    async fn read_with_origin(
        &self,
        input: serde_json::Value,
        meta: rmcp::model::RequestMetaObject,
        standalone_cli: bool,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let thread_id = self.thread_id(&meta);
        tracing::info!(
            "read called: {} paths",
            input["paths"].as_array().map_or(0, Vec::len)
        );

        let outcome = self
            .read_batch(
                &input,
                thread_id,
                provider_tool_use_id(&meta),
                standalone_cli,
            )
            .await;
        if !outcome.transport_ok {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                read_transport_error_text(&outcome, self.sink.describe()),
            )]));
        }
        if let Some(class) = outcome.refusal {
            return Ok(crate::output::refused_callback_result(outcome, class));
        }

        if is_cell(&outcome.result) {
            return Ok(crate::output::js_cell_result(
                &outcome.result,
                &outcome.reminders,
                &outcome.reminder_images,
            ));
        }

        let envelope = match serde_json::from_str::<ReadBatchEnvelope>(&outcome.result) {
            Ok(envelope) => envelope,
            Err(_) => {
                return Ok(CallToolResult::success(tool_result_blocks(
                    outcome.result,
                    Vec::new(),
                    &outcome.reminders,
                    &outcome.reminder_images,
                )));
            }
        };
        Ok(CallToolResult::success(tool_result_blocks(
            envelope.text,
            envelope.images,
            &outcome.reminders,
            &outcome.reminder_images,
        )))
    }

    async fn read_batch(
        &self,
        input: &serde_json::Value,
        thread_id: Option<String>,
        tool_use_id: Option<String>,
        standalone_cli: bool,
    ) -> CallbackOutcome {
        let mut payload = input.clone();
        if let Some(fields) = payload.as_object_mut() {
            // WHY: Cairn's own readers ask the host for bodies this way; it is no option of a call.
            fields.remove("include_bodies");
        }
        let paths = payload.get_mut("paths").and_then(|p| p.as_array_mut());
        for path in paths.into_iter().flatten() {
            let resolved = path
                .as_str()
                .filter(|path| !path.starts_with("http://") && !path.starts_with("https://"))
                .and_then(|path| self.resolve_read_target(path).ok());
            if let Some(resolved) = resolved {
                *path = resolved.into();
            }
        }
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

    pub async fn read_envelope(&self, target: &str) -> Result<ReadBatchEnvelope, String> {
        let input = serde_json::json!(ReadFileInput::for_paths(vec![target.to_string()]));
        let outcome = self.read_batch(&input, None, None, true).await;
        if !outcome.transport_ok {
            return Err(read_transport_error_text(&outcome, self.sink.describe()));
        }
        match serde_json::from_str::<ReadBatchEnvelope>(&outcome.result) {
            Ok(envelope) => Ok(envelope),
            Err(_) => Err(outcome.result),
        }
    }

    #[tool(
        description = r#"Find things whose address you do not hold: Cairn's records (issues, chats, posts, artifacts, skills, help, database tables), files, and the web. `items` is an ordered batch that runs together and answers in order. Every hit is an address `read` opens as it stands.

Each item looks for one thing:
- `query`: words, ranked. Returns the best matches, not every match. Put in whatever keywords you have; this is the first move when you do not know where something is.
- `pattern`: a regex over file contents. Returns every match, so you can trust it for a rename.
- `ast`: an ast-grep pattern (real code with `$VAR`/`$$$` metavariables). Returns every match.
- `glob` alone: files by name. Returns every match.

"Every match" is found, counted and kept; a reply shows the first 30 matches or 50 files unless you give `limit`, states the total, and names the address that continues.

Where to look: `scope` is `project` (the default), `here` (your thread or issue), `workspace`, `web`, `files`, or the address of a project, issue or thread. `path` and `glob` narrow the search to files. `pattern`, `ast` and `glob` search your branch at its current commit, or `revision`; a ranked `query` sees files as indexed from the default branch.

Each reply names the address that keeps the search, `cairn://searches/<id>`: `read` it for the next page or to hand it on (`cairn:~/searches` lists yours). To filter one file or resource you already hold, `read` it with `grep=`.

Example: `{"items":[{"query":"merge queue ejection"},{"pattern":"fn eject","path":"src-tauri","glob":"*.rs","output_mode":"content"}]}`"#,
        meta = tool_result_size_meta()
    )]
    async fn search(
        &self,
        params: Parameters<RawSearchInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let Parameters(RawSearchInput(mut payload)) = params;
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: self.cwd.to_string(),
            run_id: self.run_id.as_ref().map(|r| r.to_string()),
            tool: "search".to_string(),
            payload,
            tool_use_id: provider_tool_use_id(&meta),
            thread_id: self.thread_id(&meta),
            origin: self.origin(),
            callback_id: None,
        };
        let outcome = self.callback(&request).await;
        if !outcome.transport_ok {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                read_transport_error_text(&outcome, self.sink.describe()),
            )]));
        }
        if let Some(class) = outcome.refusal {
            return Ok(crate::output::refused_callback_result(outcome, class));
        }
        Ok(
            match serde_json::from_str::<ReadBatchEnvelope>(&outcome.result) {
                Ok(envelope) => CallToolResult::success(tool_result_blocks(
                    envelope.text,
                    envelope.images,
                    &outcome.reminders,
                    &outcome.reminder_images,
                )),
                Err(_) => CallToolResult::error(tool_result_blocks(
                    outcome.result,
                    Vec::new(),
                    &outcome.reminders,
                    &outcome.reminder_images,
                )),
            },
        )
    }

    #[tool(
        description = r#"Execute an ordered batch, or suspend this turn on a sole `waitFor` item. Each item in `commands` is exactly one of:
- `command`: a shell command.
- `code` with a required `interpreter` (`typescript`/`javascript` via bun, `python` via uv with PEP 723 dependencies and the project environment, `matlab`): the default way to run code that isn't a CLI invocation, because the interpreter execs the source directly, with no shell and no quoting. Add `repl:<slug>` to evaluate it in a stateful session, in that session's language; create the session first with a `write` to `cairn:~/repl/<slug>`.
- `target`: a skill script (`cairn://skills/<id>/scripts/<name>`) with positional `payload.args`; or an external MCP tool (`cairn://mcp/<server>/<tool>`), scoped tool (`cairn:~/tools/<name>`), workflow, response or model verb (`cairn://models/decide`) with named arguments in `payload.args_json`. Read the target (`cairn://mcp/<server>` for MCP tools) for its arguments. They are kept with the batch for replay, so never pass secrets.

A batch may not mix tree-bound items (shell, inline code, skill scripts) with MCP or REPL items. Every item runs to completion: a server, watcher or other background process belongs in a terminal resource (`cairn:~/terminal/<slug>`), created with `write`. A long item reports progress through `$CAIRN_BATCH_PROGRESS`, with charted metrics (cairn://skills/batch-progress).

Instead of commands, `js` takes an async JavaScript or TypeScript body for Cairn computation and admitted child writes, runs, and waits, with no executor (cairn://skills/js-cells). Batch options go on a nested `cairn.run`, not beside `js`.

Items run in PARALLEL by default; `sequential:true` runs them in order and stops at a failure unless `stop_on_error:false`. Output composes under `=== <header> ===` headers in input order. A result opens with the platform and duration; a failed item (non-zero exit, timeout, kill, cancel or loss) makes it `isError:true` with a first line naming each one. `read` the call's address for the machine. Code that needs each item's `{exitCode, ended, succeeded}` calls `run` through `@cairn/sdk`.

**Timeouts.** An item's `timeout` (`"15m"`, `"90s"`; suffixes ms, s, m, h, d; a bare integer is milliseconds) kills that item and reports what it produced. For shell, code and skill-script items it counts from when a machine is granted the batch, so preparing the checkout is charged to it and queueing is not. A batch's timeouts are one schedule from that grant: an item whose share is spent by the items before it is reported timed out without starting. Omit it to let the item run to completion under the 6-hour ceiling, which also clamps a larger value. A response item without one uses its definition's, and a `cairn://models/complete` item runs like a response item. REPL, decide and embed items are cut to 120 seconds.

A batch in which every item declares a `timeout` stays open for their parallel maximum or sequential sum (at least the 120-second window, at most the ceiling), and waits no longer than that for a busy machine. Only a batch that outlives its window suspends, and it resumes with the finished result. A batch whose call cannot suspend, or that holds an MCP-tool item with no `timeout`, instead keeps running past the window: the call answers with its address and the result arrives as a notice. Never re-run it, since that does the same work twice: wait on its address, or cancel it with `write {target:"cairn:~/calls/<n>", mode:"patch", payload:{action:"cancel"}}`. `background:true` on an MCP-tool or response item answers that way at once, taking its whole batch along; `background:false` waits. A workflow must be the only item in its batch: it suspends this turn until it finishes, or with `background:true` answers with the workflow's own URI and wakes you when it completes. cairn://skills/cairn-verbs has the edge cases.

**Commits.** `commit_msg` commits the batch's tracked changes once, when it settles, whatever its exit codes: a failed item does not prevent the commit, and the result opens with the failure and names the commit. So run checks without `commit_msg` when a verdict must come first. `"^"` commits with the previous commit's description; on an agent branch this always creates a new commit and never rewrites the previous one. Without `commit_msg`, a managed batch's changes are discarded and an ambient checkout is left as the batch left it. A commit containing literal Git conflict markers is refused without a `conflict_markers_reason`, which is only for a deliberate example in documentation or a test fixture.

**`branch`** runs the batch against another revision (a branch name, a commit, or a node URI) to tell a regression from a failure already on the base. Read `cairn:@/check-results/<base>?suite=S&environment=current` first, since it may already hold that verdict; diffs and ancestry are `cairn:@/vcs/...` reads. It is verdict-only: tracked writes persist across its items and are discarded when it ends (`$TMPDIR` writes stay), and commit_msg, MCP, and REPL items are rejected. A branch a live job owns is first carried onto its own base, and a conflict there is reported as `conflicts with base`, not as a test verdict. A commit id, the default branch, and any ref no job owns run exactly as they are.

**`executor`** sits beside `commands` and overrides the node default: one batch runs on one machine, and different machines take separate calls. Omit it by default: Cairn places the batch on the best machine that fits, and every machine works in the node's checkout with its synced `$TMPDIR`. Name a platform (`{os:"linux"}`, optionally with `arch` or `requiredToolchains`) only when the work needs it. Name one machine (`{name:"..."}`, never with `os`) only to debug that host, or to choose which machine serves a batch of machine-service MCP calls (`cairn://mcp/axon/<tool>`): there a selector is required when several machines serve the server, and the node default never chooses. State that must stay on one host belongs in a terminal or REPL. A selector is satisfied or the batch is refused, never quietly run elsewhere. `write cairn:~ patch {executor:{os:"..."}}` sets a default platform for this node's calls; sub-agent tasks and check lanes do not inherit it.

**`grants`** cites standing grants by label (`cairn://grants?view=reach`): the batch runs on the grant's machine with that reach added to your own fence, with no card. A label your project does not hold, a revoked one, or an `executor` naming another machine is refused.

**`admission`** `{memory, class, exclusive}` states heavy work Cairn cannot see inside inline code or a script. `memory` (`"19GiB"` or bytes) is a floor; `class` (`releaseBuild`, `cargoClippy`, `cargoTest`, `cargoCheck`, `build`, `typecheck`, `vitest`) only raises; `exclusive:true` holds the machine alone and delays every other agent's compile work. A result that ran far above its reservation names what to state next time.

**`buckets`** `[{uri, as?}]` gives tree-bound items read-only thread-bucket folders at `$CAIRN_BUCKETS_DIR/<alias>` (by default the last path component), up to 1,024 files and 16 GiB. A replay inherits them; `[]` clears them.

**Sending a batch again.** `run({from:"cairn:~/calls/12", patch:[{old_string:"rows[0]", new_string:"rows[1]"}]})` keeps the recorded options except `commit_msg` and a shell or code batch's machine name (pass `executor:{name}` to reproduce on that host). A call-level `timeout` then sets every item's, and `run({from, branch:"main"})` checks the same batch against main. The source keeps running if it still is. For a parameterized command you repeat, create a scoped tool with typed `params` and bound `defaults` (`executor` as a platform or toolchains, never a machine name; `grants`, `timeout`, `pinned_metrics`).

**Waiting.** A sole `{waitFor:...}` item resumes the moment what it names happens. Wait on the event first:
- A run batch: `{kind:"batch",ref:"cairn:~/calls/3"}`, any node's or task's, resuming with its result.
- Checks: `{kind:"checks",ref:"cairn://p/CAIRN/123/1/builder/checks",on:"settled"}`, or `on:"verdict",suite:"..."` for one suite. It resumes with the verdicts. `ref` is any node's lanes, your own `cairn:~/checks` while a wave is in flight, a check request, or `<node>/checks/requests`. If no machine takes the work for 20 minutes it resumes with `outcome:"not_placed"` and the work stays queued.
- A terminal: `{kind:"terminal",ref:"cairn:~/terminal/dev",on:"output",phrase:"ready"}`, or `on:"exit"`.
- `{duration:"3m"}`, only for a state that is about time. It ends early, as `superseded_by_notice` or `superseded_by_message`, when anything Cairn owes you or a steered message arrives.

A wait on your own lanes with no wave in flight is refused, because their next wave is armed by this turn ending: end the turn on `write cairn:~/wakes {subscribe:{kind:"checks"}}` instead."#,
        meta = tool_result_size_meta()
    )]
    async fn run(
        &self,
        params: Parameters<RawRunInput>,
        meta: rmcp::model::RequestMetaObject,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let Parameters(RawRunInput(input)) = params;
        let thread_id = self.thread_id(&meta);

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
        if let Some(class) = outcome.refusal {
            return Ok(crate::output::refused_callback_result(outcome, class));
        }
        if outcome.transport_ok && is_cell(&outcome.result) {
            return Ok(crate::output::js_cell_result(
                &outcome.result,
                &outcome.reminders,
                &outcome.reminder_images,
            ));
        }
        let envelope = match serde_json::from_str::<RunBatchEnvelope>(&outcome.result) {
            Ok(envelope) => envelope,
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
        Ok(run_tool_result(
            envelope,
            &outcome.reminders,
            &outcome.reminder_images,
        ))
    }
}

pub fn served_tools() -> Vec<rmcp::model::Tool> {
    CairnMcpServer::tool_router().list_all()
}

fn is_cell(result: &str) -> bool {
    serde_json::from_str::<cairn_common::js_call::CellEnvelope>(result).is_ok()
}

fn run_tool_result(
    envelope: RunBatchEnvelope,
    reminders: &[String],
    reminder_images: &[cairn_common::read::ImageBlock],
) -> CallToolResult {
    let is_error = envelope.is_error();
    let (text, images) = envelope.presented();
    let blocks = tool_result_blocks(text, images, reminders, reminder_images);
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
        let result = run_tool_result(envelope, &[], &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, text);
    }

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
        let result = run_tool_result(envelope, &[], &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, text);
    }

    #[test]
    fn a_timeout_and_a_lost_batch_are_errors() {
        let timed_out = RunBatchEnvelope {
            items: vec![status(None, RunItemEnd::TimedOut)],
            ..RunBatchEnvelope::text("timed out".into())
        };
        let result = run_tool_result(timed_out, &[], &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, "timed out");
        let lost = RunBatchEnvelope {
            batch: Some(RunItemStatus::failed(RunItemEnd::Lost)),
            ..RunBatchEnvelope::text("lost".into())
        };
        let result = run_tool_result(lost, &[], &[]);
        assert_eq!(result.is_error, Some(true));
        assert_text_only(&result, "lost");
    }

    #[test]
    fn a_successful_or_untyped_batch_is_not_an_error() {
        let ok = RunBatchEnvelope {
            items: vec![status(Some(0), RunItemEnd::Exited)],
            ..RunBatchEnvelope::text("ok".into())
        };
        let result = run_tool_result(ok, &[], &[]);
        assert_eq!(result.is_error, Some(false));
        assert_text_only(&result, "ok");
        let refusal = run_tool_result(RunBatchEnvelope::text("no items".into()), &[], &[]);
        assert_eq!(refusal.is_error, Some(false));
        assert_text_only(&refusal, "no items");
        let malformed = RunBatchEnvelope {
            invalid_input: true,
            ..RunBatchEnvelope::text("bad shape".into())
        };
        assert_eq!(run_tool_result(malformed, &[], &[]).is_error, Some(true));
    }
}

impl CairnMcpServer {
    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref().map(String::as_str)
    }

    fn thread_id(&self, meta: &rmcp::model::RequestMetaObject) -> Option<String> {
        if self.per_request {
            return None;
        }
        meta.get("threadId")
            .and_then(|v| v.as_str())
            .map(str::to_string)
    }

    pub async fn callback(&self, request: &CallbackRequest) -> CallbackOutcome {
        mark_dispatched(request.callback_id.as_deref());
        self.sink.call(request).await
    }

    async fn answer_tool_call(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let server = self.for_request(&context.extensions)?;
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

        // WHY: no re-cap here: the host already reserved these reminders, and cutting them would lose
        // notices recorded as delivered.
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
        let mut contents = vec![ResourceContents::text(rendered, uri)];
        contents.extend(response.reminder_images.iter().map(|image| {
            ResourceContents::blob(image.data.clone(), image.uri.as_deref().unwrap_or(uri))
                .with_mime_type(image.mime_type.clone())
        }));
        Ok(ReadResourceResult::new(contents).into())
    }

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
        std::future::ready(Err(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            "Method not found",
            None,
        )))
    }

    fn get_info(&self) -> ServerConfig {
        let instructions = "Cairn MCP server for agent orchestration. Four batch verbs: \
             `read` (open files, directories, cairn:// resources, and web pages, with per-target \
             `?query` scoping), `search` (find what you hold no address for: Cairn's records, \
             files, and the web), `write` (ordered file and cairn:// resource mutations; \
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

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let tool = request.name.clone();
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
        assert_eq!(names, ["read", "run", "search", "write"]);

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

        let invalid_uri = "cairn://recipes/chore?x=1";
        let retired = client
            .read_resource(ReadResourceRequestParams::new(invalid_uri))
            .await
            .expect_err("a retired address is refused")
            .to_string();
        assert!(
            retired.contains(r#"`execution: {"addons":[],"review":false}`"#),
            "{retired}"
        );
        assert_eq!(sink.requests().len(), 1, "refused before the host");

        client.cancel().await.expect("classic client should cancel");
        server.await.expect("server task");
    }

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
        assert!(
            description.contains("every item declares a `timeout` stays open")
                && description.contains("Only a batch that outlives its window suspends"),
            "the run description must state the declared-need hold: {description}"
        );

        assert!(
            description.contains("Omit it to let the item run to completion"),
            "the run description must say what omitting a timeout means: {description}"
        );

        let schema = serde_json::Value::Object((*run.input_schema).clone());
        let timeout = run_item_timeout_description(&schema);
        for surface in [&description, &timeout] {
            assert!(
                !surface.contains("MCP-tool, REPL"),
                "MCP-tool items are no longer capped at the window: {surface}"
            );
            assert!(
                !surface.contains("600000") && !surface.contains("600,000"),
                "the retired 600000 ms maximum must not be advertised: {surface}"
            );
        }
    }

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
        assert!(
            description.contains("a failed item does not prevent the commit"),
            "{description}"
        );
        for surface in [&description, &field] {
            for promise in ["once after success", "commits once after success"] {
                assert!(!surface.contains(promise), "{promise}: {surface}");
            }
        }
    }

    #[test]
    fn the_advertised_caret_never_promises_a_rewrite() {
        for name in ["write", "run"] {
            let tool = test_server()
                .tool_router
                .list_all()
                .into_iter()
                .find(|tool| tool.name == name)
                .unwrap_or_else(|| panic!("{name} tool should exist"));
            let description = tool.description.as_deref().unwrap_or_default().to_string();
            let schema = serde_json::Value::Object((*tool.input_schema).clone());
            let field = schema
                .pointer("/properties/commit_msg/description")
                .and_then(|value| value.as_str())
                .unwrap_or_else(|| panic!("commit_msg description missing: {schema}"));
            let home = if name == "run" {
                description.as_str()
            } else {
                field
            };
            assert!(
                home.contains("the previous commit's description")
                    && home.contains("always creates a new commit"),
                "{name}: {home}"
            );
            for surface in [description.as_str(), field] {
                assert!(!surface.contains("amend"), "{name}: {surface}");
            }
        }
    }

    #[test]
    fn schemas_that_hold_parameter_rules_keep_them_in_codex() {
        // WHY: Codex strips every description from a tool schema over this many compact bytes, so a
        // parameter rule can live in a schema only while that schema fits. The run schema does not.
        const CODEX_COMPACT_SCHEMA_BYTES: usize = 5_000;
        for tool in test_server().tool_router.list_all() {
            if tool.name == "run" {
                continue;
            }
            let bytes = serde_json::to_vec(&*tool.input_schema)
                .expect("a tool schema serializes")
                .len();
            assert!(
                bytes <= CODEX_COMPACT_SCHEMA_BYTES,
                "{}: {bytes}",
                tool.name
            );
        }
    }

    #[test]
    fn the_advertised_rename_does_not_promise_a_file_move() {
        let write = test_server()
            .tool_router
            .list_all()
            .into_iter()
            .find(|tool| tool.name == "write")
            .expect("write tool should exist");
        let description = write.description.as_deref().unwrap_or_default();
        assert!(!description.contains("file move"), "{description}");
        assert!(
            description.contains("it never moves or renames files"),
            "{description}"
        );
    }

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

        let per_request = CairnMcpServer::new(
            RecordingSink::answering(CallbackOutcome::default()),
            Caller::PerRequest,
        );
        assert_eq!(per_request.thread_id(&meta), None);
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
            reminder_images: Vec::new(),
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
                Parameters(RawReadInput(serde_json::json!({
                    "paths": ["cairn:~/db/intent/1?format=json"]
                }))),
                rmcp::model::RequestMetaObject::default(),
            )
            .await
            .expect("read result");

        assert_eq!(get_text(&result), canonical);
        assert_eq!(
            sink.requests()[0].payload["paths"][0],
            "cairn:~/db/intent/1?format=json"
        );
    }

    #[tokio::test]
    async fn the_read_tool_marks_its_reads_model_facing_and_the_cli_does_not() {
        let envelope = serde_json::json!({"text": "body", "images": [], "segments": []});
        let sink = RecordingSink::answering(CallbackOutcome {
            result: envelope.to_string(),
            reminder_images: Vec::new(),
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
            Parameters(RawReadInput(serde_json::json!(input()))),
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
            serde_json::json!({
                "changes": [{
                    "target": "cairn://p/CAIRN/1/messages",
                    "mode": "append",
                    "payload": {"content": "hi"}
                }]
            })
        };
        mcp.write(
            Parameters(RawChangeInput(change())),
            rmcp::model::RequestMetaObject::default(),
        )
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
        assert!(
            cairn_common::run_grammar::normalize_run_input(&requests[2].payload)
                .expect("origin stamp is accepted")
                .1
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_cli_write_is_judged_in_shape_and_sent_as_written() {
        let sink = RecordingSink::answering(CallbackOutcome {
            result: "ok".to_string(),
            transport_ok: true,
            ..Default::default()
        });
        let mcp = server_over(sink.clone());
        let beside = serde_json::json!({"changes": [
            {"target": "cairn:~/plan", "mode": "create", "title": "T"}
        ]});
        let string = serde_json::json!({"changes": beside["changes"].to_string()});
        for sent in [&beside, &string] {
            mcp.write_cli(sent.clone()).await.unwrap();
        }
        for (request, sent) in sink.requests().iter().zip([&beside, &string]) {
            assert_eq!(request.payload["changes"], sent["changes"]);
        }
        let conflicting = serde_json::json!({"changes": [
            {"target": "cairn:~/plan", "mode": "create", "title": "T", "payload": {"title": "U"}}
        ]});
        let refused = mcp.write_cli(conflicting).await.unwrap();
        assert!(get_text(&refused).contains("`title` is given twice"));
        assert_eq!(sink.requests().len(), 2);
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

    #[tokio::test]
    async fn a_lost_read_answer_is_an_error_never_a_successful_read() {
        use crate::output::CallbackFailureKind::Timeout;
        let mcp = server_over(RecordingSink::answering(lost_answer(Timeout, 195)));
        let input = || ReadFileInput::for_paths(vec!["cairn:~/tasks".to_string()]);
        let result = mcp
            .read(
                Parameters(RawReadInput(serde_json::json!(input()))),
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
                Parameters(RawReadInput(serde_json::json!(input()))),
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

    #[tokio::test]
    async fn a_lost_write_answer_names_its_recovery_reads() {
        use crate::output::CallbackFailureKind::Reset;
        let mcp = server_over(RecordingSink::answering(lost_answer(Reset, 30)));
        let change = RawChangeInput(serde_json::json!({
            "changes": [
                {"target": "cairn:~/terminal/dev", "mode": "create", "payload": {"command": "x"}},
                {"target": "file:src/a.rs", "mode": "create", "payload": {"content": "x"}}
            ],
            "commit_msg": "add a"
        }));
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

    #[tokio::test]
    async fn a_malformed_or_replayed_call_reaches_the_host_as_it_was_sent() {
        let sink = RecordingSink::answering(CallbackOutcome {
            result: "refused".to_string(),
            transport_ok: true,
            ..Default::default()
        });
        let mcp = server_over(sink.clone());
        let meta = rmcp::model::RequestMetaObject::default;
        let malformed = serde_json::json!({"changes": "[{\"mode\":\"bogus\"}]"});
        let replay = serde_json::json!({
            "from": "cairn:~/calls/3", "only": "failed",
            "patch": [{"old_string": "body", "new_string": "note"}]
        });
        for payload in [&malformed, &replay] {
            mcp.write(Parameters(RawChangeInput(payload.clone())), meta())
                .await
                .unwrap();
        }
        mcp.read(Parameters(RawReadInput(replay.clone())), meta())
            .await
            .unwrap();
        mcp.search(Parameters(RawSearchInput(replay.clone())), meta())
            .await
            .unwrap();
        mcp.run(Parameters(RawRunInput(replay.clone())), meta())
            .await
            .unwrap();
        for (request, sent) in sink
            .requests()
            .iter()
            .zip([&malformed, &replay, &replay, &replay, &replay])
        {
            let mut payload = request.payload.clone();
            payload.as_object_mut().unwrap().remove("_cairn_origin");
            assert_eq!(&payload, sent, "{}", request.tool);
        }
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
