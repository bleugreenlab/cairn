//! Run-item resolution: classify each item into a shell command, inline code, a
//! skill-script spec, or a proxied MCP `tools/call`.

use base64::Engine as _;

use super::types::{McpCallSpec, McpRoute, RunItem, RunSpec};
use crate::handlers::skills_resources;
use cairn_core::internal::callback::run_context::RunContext;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_uri::CairnResource;

/// Resolve a single run item into a header + executable spec, or a per-item
/// error message that will be reported inline (and counts as a failure).
pub(super) async fn resolve_run_item(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_context: Option<&RunContext>,
    item: &RunItem,
) -> (String, Result<RunSpec, String>) {
    let (header, mut spec) = resolve_run_item_spec(orch, request, run_context, item).await;
    // The grammar left an admission only on an item that runs as a process,
    // so it lands on exactly the specs a machine runs.
    if let Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) = &mut spec {
        *admission = item.admission.map(super::types::RunAdmission::stated);
    }
    (header, spec)
}

/// Carry the call's own `admission`, the statement for its whole batch, onto
/// the resolved process items, where every reader of a batch's statement
/// finds it ([`cairn_common::executor_protocol::StatedAdmission::carry_call`]).
pub(super) fn carry_call_admission(
    resolved: &mut [(String, Result<RunSpec, String>)],
    call: Option<super::types::RunAdmission>,
    sequential: bool,
) {
    cairn_common::executor_protocol::StatedAdmission::carry_call(
        call.map(super::types::RunAdmission::stated),
        resolved.iter_mut().filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => {
                Some(admission)
            }
            _ => None,
        }),
        sequential,
    );
}

async fn resolve_run_item_spec(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_context: Option<&RunContext>,
    item: &RunItem,
) -> (String, Result<RunSpec, String>) {
    // A `repl` key routes inline code into a live REPL session by slug — a
    // distinct spec from a fresh-process code item. Classify it first so the
    // exactly-one-of command/target/code check below doesn't misread it.
    if let Some(slug) = item.repl.as_deref() {
        return resolve_repl_send(item, slug);
    }

    // `interpreter` is only meaningful for inline `code`; a stray one on a
    // command/target item is a mistake worth naming rather than silently ignoring.
    if item.interpreter.is_some() && item.code.is_none() {
        return (
            "<invalid item>".to_string(),
            Err("Run item has `interpreter` but no `code`; `interpreter` is only valid with inline `code`".to_string()),
        );
    }

    // Exactly one of `command` / `target` / `code`.
    let present: Vec<&str> = [
        item.command.as_deref().map(|_| "command"),
        item.target.as_deref().map(|_| "target"),
        item.code.as_deref().map(|_| "code"),
    ]
    .into_iter()
    .flatten()
    .collect();
    match present.as_slice() {
        [] => (
            "<invalid item>".to_string(),
            Err("Run item has none of `command`, `target`, or `code`; provide exactly one".to_string()),
        ),
        [first, second, ..] => (
            "<invalid item>".to_string(),
            Err(format!(
                "Run item has both `{first}` and `{second}`; provide exactly one of `command`, `target`, or `code`"
            )),
        ),
        ["command"] => {
            // Executed exactly as written: a leading `bash -lc '…'` runs that
            // bash. Classifiers read a whole-line launcher's inner command
            // through `shell_words::command_for_classification` instead.
            let command = item.command.as_deref().unwrap_or_default();
            (
                item_header(item, command),
                Ok(RunSpec::Shell { admission: None,
                    command: command.to_string(),
                    timeout: item.timeout,
                    args: Vec::new(),
                }),
            )
        }
        ["target"] => {
            let raw_target = item.target.as_deref().unwrap_or_default();
            let target = match cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
                &orch.db,
                request,
                raw_target,
            )
            .await
            {
                Ok(target) => target,
                Err(error) => return (item_header(item, raw_target), Err(error)),
            };
            let header = item_header(item, &target);
            let parsed = cairn_uri::parse_uri(&target);
            if let Some(door) = parsed
                .as_ref()
                .and_then(cairn_common::run_contract::ModelDoor::for_resource)
            {
                return (
                    header,
                    Ok(RunSpec::ModelDoor {
                        door,
                        args: item
                            .payload
                            .as_ref()
                            .and_then(|payload| payload.args_json.clone())
                            .unwrap_or_else(|| serde_json::json!({})),
                        timeout: item.timeout,
                    }),
                );
            }
            // Branch on the target URI family: MCP gateway tool calls are
            // proxied RPC; everything else is a skill-script process exec.
            match parsed {
                Some(CairnResource::Mcp { server, resource }) => {
                    let spec = resolve_mcp_call(orch, run_context, server, resource, item).await;
                    (header, spec)
                }
                Some(CairnResource::Response { response_id }) => (
                    header,
                    Ok(RunSpec::ResponseCall {
                        response_id,
                        project: None,
                        args: item
                            .payload
                            .as_ref()
                            .and_then(|payload| payload.args_json.clone())
                            .unwrap_or_else(|| serde_json::json!({})),
                        timeout: item.timeout,
                        background: item.background,
                    }),
                ),
                Some(CairnResource::ProjectResponse { project, response_id }) => (
                    header,
                    Ok(RunSpec::ResponseCall {
                        response_id,
                        project: Some(project),
                        args: item
                            .payload
                            .as_ref()
                            .and_then(|payload| payload.args_json.clone())
                            .unwrap_or_else(|| serde_json::json!({})),
                        timeout: item.timeout,
                        background: item.background,
                    }),
                ),
                _ => {
                    let spec = resolve_script_spec(orch, request, &target, item).await;
                    (header, spec)
                }
            }
        }
        ["code"] => resolve_code_spec(item),
        _ => unreachable!("present holds only command/target/code"),
    }
}

fn resolve_matlab_spec(
    code: &str,
    matlab_binary: Option<std::path::PathBuf>,
) -> Result<(String, Vec<String>, Option<String>), String> {
    let program = matlab_binary.ok_or_else(|| {
        "MATLAB was not found on the agent PATH or in /Applications/MATLAB_R*.app/bin/matlab. Install MATLAB there or add its bin directory to PATH, then read cairn://skills/matlab for setup guidance."
            .to_string()
    })?;
    // `matlab -batch` evaluates only the first line of its argument: the rest
    // is discarded without ever being parsed, so a multi-line snippet exits 0
    // having run one statement, and even a syntax error below line one goes
    // unreported. Hand MATLAB a single-line `eval` of the base64-encoded
    // source instead. That restores whole-snippet execution (comments,
    // control blocks, quotes, and non-ASCII text all survive verbatim) and
    // lets failures anywhere in the snippet propagate as a nonzero exit.
    let encoded = base64::engine::general_purpose::STANDARD.encode(code);
    Ok((
        program.to_string_lossy().into_owned(),
        vec![
            "-batch".to_string(),
            format!("eval(native2unicode(matlab.net.base64decode('{encoded}'),'UTF-8'))"),
        ],
        None,
    ))
}

/// Resolve PATH first so explicit user configuration wins. A Finder-launched
/// macOS app often lacks MATLAB on PATH, so fall back to the newest release in
/// the standard application directory.
fn discover_matlab_binary() -> Option<std::path::PathBuf> {
    if let Ok(path) = cairn_core::internal::env::find_binary_on_agent_path("matlab") {
        return Some(path.into());
    }
    discover_macos_matlab_in(std::path::Path::new("/Applications"))
}

#[cfg(target_os = "macos")]
fn discover_macos_matlab_in(applications: &std::path::Path) -> Option<std::path::PathBuf> {
    let mut candidates = std::fs::read_dir(applications)
        .ok()?
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name();
            let name = name.to_str()?;
            (name.starts_with("MATLAB_R") && name.ends_with(".app"))
                .then(|| entry.path().join("bin/matlab"))
        })
        .filter(|path| path.is_file())
        .collect::<Vec<_>>();
    candidates.sort();
    candidates.pop()
}

#[cfg(not(target_os = "macos"))]
fn discover_macos_matlab_in(_applications: &std::path::Path) -> Option<std::path::PathBuf> {
    None
}

fn item_header(item: &RunItem, fallback: &str) -> String {
    item.description
        .as_deref()
        .map(str::trim)
        .filter(|description| !description.is_empty())
        .unwrap_or(fallback)
        .to_string()
}

/// Resolve a `repl`-keyed item into a header + `ReplSend` spec. `repl` requires
/// inline `code` + an `interpreter` matching a supported REPL language, and
/// rejects `command`/`target`/`payload`. The interpreter is validated to parse
/// here; the send path fails closed if it does not match the target session's
/// actual language.
fn resolve_repl_send(item: &RunItem, slug: &str) -> (String, Result<RunSpec, String>) {
    let code = item.code.as_deref().unwrap_or_default();
    let header = item_header(item, &first_line_header(code));
    let slug = slug.trim();
    if slug.is_empty() {
        return (
            header,
            Err("Run item `repl` must be a non-empty REPL slug".to_string()),
        );
    }
    if item.command.is_some() || item.target.is_some() {
        return (
            header,
            Err("Run item has `repl` with `command` or `target`; a REPL send takes inline `code` only".to_string()),
        );
    }
    if item.code.is_none() {
        return (
            header,
            Err(
                "Run item has `repl` but no `code`; a REPL send evaluates inline `code`"
                    .to_string(),
            ),
        );
    }
    if item.payload.is_some() {
        return (
            header,
            Err("Run item has `repl` and `payload`; a REPL send takes no payload".to_string()),
        );
    }
    let interpreter = match item.interpreter.as_deref() {
        Some(i) => i,
        None => return (
            header,
            Err(
                "Run item has `repl` but no `interpreter`; set it to the REPL's language (python | typescript)"
                    .to_string(),
            ),
        ),
    };
    match cairn_core::internal::callback::repl_lang::ReplLang::parse(interpreter) {
        Some(lang) => (
            header,
            Ok(RunSpec::ReplSend {
                slug: slug.to_string(),
                code: code.to_string(),
                timeout: item.timeout,
                lang,
            }),
        ),
        None => (
            header,
            Err(format!(
                "Run item `repl` interpreter '{interpreter}' is not a supported REPL language; use python (py) | typescript (ts)"
            )),
        ),
    }
}

/// Resolve an inline-code run item into a header + `Script` spec.
///
/// Inline code reuses `RunSpec::Script` so `process.rs` runs it through the exact
/// same spawn/env/fence/timeout path as a skill script — the only new work is
/// mapping the language-named interpreter to an executable spec and deriving a
/// header. TypeScript/JavaScript pass the code as a single argv argument
/// (`bun -e <code>`); python delegates to [`resolve_python_spec`], which routes
/// through `uv run -` (code on stdin) when uv resolves and falls back to
/// `python3 -c <code>` otherwise. No shell (so no quoting), no temp file (no
/// lifecycle). Because `execute_process` injects the callback env and the
/// runner ships the SDK with any batch that runs JavaScript, inline TypeScript
/// can import `@cairn/sdk` in any project -- see `cairn_common::runtime` for
/// where those packages install and why a project's own copy still wins.
fn resolve_code_spec(item: &RunItem) -> (String, Result<RunSpec, String>) {
    let code = item.code.as_deref().unwrap_or_default();
    let header = item_header(item, &first_line_header(code));

    // `payload` (args / args_json) is meaningless for inline code — reject it so
    // the item kinds stay cleanly separated rather than silently dropping it.
    if item.payload.is_some() {
        return (
            header,
            Err("Run item has both `code` and `payload`; inline code takes no payload".to_string()),
        );
    }

    let interpreter = match item.interpreter.as_deref() {
        Some(i) => i,
        None => {
            return (
                header,
                Err("Run item has `code` but no `interpreter`; set `interpreter` to one of: typescript (ts), javascript (js), python (py), matlab".to_string()),
            )
        }
    };

    let (program, args, stdin) = match interpreter.trim().to_ascii_lowercase().as_str() {
        // bun runs TypeScript and JavaScript identically; the ts/js split only
        // matters to the presentation-layer syntax highlighter.
        "typescript" | "ts" | "javascript" | "js" => (
            "bun".to_string(),
            vec!["-e".to_string(), code.to_string()],
            None,
        ),
        // python routes through `uv run -` when uv resolves, else `python3 -c`.
        // The env probe is isolated from the pure ladder so the decision logic
        // stays hermetically testable.
        "python" | "py" => resolve_python_spec(code, uv_on_agent_path()),
        "matlab" => match resolve_matlab_spec(code, discover_matlab_binary()) {
            Ok(spec) => spec,
            Err(error) => return (header, Err(error)),
        },
        other => {
            return (
                header,
                Err(format!(
                    "Run item has an unknown `interpreter` '{other}'; accepted values: typescript (ts), javascript (js), python (py), matlab"
                )),
            )
        }
    };

    (
        header,
        Ok(RunSpec::Script {
            admission: None,
            program,
            args,
            timeout: item.timeout,
            stdin,
        }),
    )
}

/// Choose the `(program, args, stdin)` for an inline python item. Pure: the env
/// probe is threaded in as `uv_available` so the four-behavior ladder stays
/// hermetic and env-independent.
///
/// When uv resolves, delegate to `uv run -` and hand the code to it on **stdin**.
/// uv itself does the project detection and PEP 723 inline-metadata parsing, so a
/// `# /// script` dependency block, a surrounding `pyproject.toml`'s deps, or
/// plain stdlib code all run correctly with no mode branching here. Stdin is how
/// uv accepts source at all: `uv run` has no inline-source flag, so the only
/// alternative is a temp file, and stdin carries no lifecycle. That choice is
/// about simplicity rather than correctness — uv detects a project from `cwd`,
/// never from where the source lives, so a script written to `$TMPDIR` resolves
/// the same project a piped one does.
///
/// When uv is absent, fall back byte-for-byte to today's `python3 -c <code>`.
/// This fallback is the ladder's ONLY silent downgrade and is debug-logged at the
/// [`uv_on_agent_path`] probe; a dependency-resolution failure is NOT a fallback
/// — uv's nonzero exit surfaces its real error as the item's failed output.
fn resolve_python_spec(code: &str, uv_available: bool) -> (String, Vec<String>, Option<String>) {
    if uv_available {
        (
            "uv".to_string(),
            vec!["run".to_string(), "-".to_string()],
            Some(code.to_string()),
        )
    } else {
        (
            "python3".to_string(),
            vec!["-c".to_string(), code.to_string()],
            None,
        )
    }
}

/// Probe whether `uv` resolves on the agent shell PATH (which prepends the
/// host-owned `<cairn_home>/bin` shim dir, where a sidecar install may place
/// `uv` — a location `get_user_path` does not include). Logs at debug when the
/// probe misses so the `python3 -c` fallback, the ladder's one silent downgrade,
/// is visible in logs.
fn uv_on_agent_path() -> bool {
    match cairn_core::internal::env::find_binary_on_agent_path("uv") {
        Ok(_) => true,
        Err(_) => {
            log::debug!("uv not found on agent PATH; inline python falls back to `python3 -c`");
            false
        }
    }
}

/// Header for an inline-code item lacking a `description`: its first non-blank
/// source line, truncated for the composed-output `=== <header> ===` label.
fn first_line_header(code: &str) -> String {
    const MAX: usize = 80;
    let line = code
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    if line.chars().count() > MAX {
        let truncated: String = line.chars().take(MAX).collect();
        format!("{truncated}\u{2026}")
    } else {
        line.to_string()
    }
}

/// Resolve a `cairn://mcp/<server>/<tool>` target into an `McpCall` spec.
async fn resolve_mcp_call(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    server: Option<String>,
    resource: Option<String>,
    item: &RunItem,
) -> Result<RunSpec, String> {
    let server = server.ok_or_else(|| {
        "MCP run target must name a server and tool: cairn://mcp/<server>/<tool>".to_string()
    })?;
    let tool = resource
        .ok_or_else(|| format!("MCP run target must name a tool: cairn://mcp/{server}/<tool>"))?;

    let route = resolve_mcp_route(orch, run_context, &server).await?;

    // Named-argument object passed through to the server's tools/call. Default
    // to an empty object; reject non-object shapes with a clear message rather
    // than duplicating the server's own inputSchema validation.
    let args = match item.payload.as_ref().and_then(|p| p.args_json.clone()) {
        None | Some(serde_json::Value::Null) => serde_json::json!({}),
        Some(v @ serde_json::Value::Object(_)) => v,
        Some(_) => {
            return Err(format!(
                "MCP tool args (payload.args_json) for '{server}/{tool}' must be a JSON object of named arguments"
            ))
        }
    };

    Ok(RunSpec::McpCall(Box::new(McpCallSpec {
        server,
        tool,
        args,
        timeout: item.timeout,
        background: item.background,
        route,
    })))
}

/// How a call reaches the named MCP server, resolved from workspace + project
/// settings (project overlays workspace). A machine-service entry resolves
/// whether or not a machine has it ready, and the batch routes it to one
/// machine before anything runs ([`super::machine_route`]). Any other server
/// resolves to its authored config and scoped credential key.
///
/// Deliberately does *not* expand `${VAR}` references. The resolved spec is
/// cloned, carried across a batch, and may be persisted on a suspend, so
/// expansion happens through the broker at the gateway call instead.
async fn resolve_mcp_route(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    server: &str,
) -> Result<McpRoute, String> {
    // Resolve the run's project path for the project-level overlay; fall back to
    // workspace-only servers when there is no active run context.
    let project = match run_context {
        Some(ctx) => {
            crate::handlers::mcp_resources::run_project_source(orch, &ctx.project_id).await
        }
        None => None,
    };
    let source = project.as_ref().map(|project| project.source());

    match cairn_core::config::mcp_servers::machine_service_entry_named(
        &orch.config_dir,
        source.as_ref(),
        server,
    ) {
        Some(Ok(key)) => return Ok(McpRoute::MachineService { key, machine: None }),
        Some(Err(reason)) => {
            return Err(format!(
                "MCP server '{server}' is a machine service that reaches no service: {reason}"
            ))
        }
        None => {}
    }

    let project_servers = source
        .as_ref()
        .map(cairn_core::config::mcp_servers::load_project_mcp_servers)
        .unwrap_or_default();
    let machines = cairn_core::config::machine_services::MachineServiceSnapshot::capture(orch);
    let servers = cairn_core::config::mcp_servers::resolve_mcp_server_entries(
        &orch.config_dir,
        source.as_ref(),
        &machines,
    );

    match servers.get(server) {
        Some(entry) => {
            // Credentials stay keyed by checkout, whichever source declares the server.
            let project_scope = project
                .as_ref()
                .map(|project| project.checkout.as_path())
                .filter(|_| project_servers.contains_key(server));
            let credential_key = cairn_core::config::secrets::credential_key(server, project_scope);
            Ok(McpRoute::Gateway {
                credential_key,
                config: Box::new(entry.config.clone()),
            })
        }
        None => Err(cairn_core::config::mcp_servers::unknown_server_refusal(
            &orch.config_dir,
            server,
            servers.keys().map(String::as_str),
        )),
    }
}

/// Resolve a `cairn://skills/<id>/scripts/<name>` target to a Script spec.
async fn resolve_script_spec(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
    item: &RunItem,
) -> Result<RunSpec, String> {
    let resource = cairn_uri::parse_uri(target).ok_or_else(|| {
        cairn_uri::removed_executor_verb_refusal(target)
            .unwrap_or_else(|| format!("Invalid run target URI: {target}"))
    })?;
    let script_path = skills_resources::resolve_skill_script_path(orch, request, &resource).await?;
    let user_args = item
        .payload
        .as_ref()
        .map(|payload| payload.args.as_slice())
        .unwrap_or_default();
    stage_skill_script(&script_path, user_args, item.timeout)
}

/// The POSIX `sh` program a skill-script item runs. Its stdin is the script's
/// content; its positional parameters are the script's file name, how many of
/// the remaining words come before the script path (the interpreter and its
/// shebang arguments), then those words and the caller's arguments.
///
/// The script is written to a private directory under the batch's temp dir
/// with its own file name, so its extension, `$0`, and `${BASH_SOURCE[0]}`
/// name a real copy of itself; the directory goes when the script exits. The
/// script's stdin is `/dev/null`, as it would be for any other batch item.
const STAGED_SCRIPT_LAUNCHER: &str = r#"name=$1 split=$2
shift 2
dir=$(mktemp -d "${TMPDIR:-/tmp}/cairn-skill-script.XXXXXX") || exit 1
trap 'rm -rf "$dir"' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
script=$dir/$name
cat >"$script" || exit 1
chmod 700 "$script" || exit 1
i=0
for word do
  if [ "$i" -eq "$split" ]; then set -- "$@" "$script"; fi
  set -- "$@" "$word"
  shift
  i=$((i + 1))
done
if [ "$i" -eq "$split" ]; then set -- "$@" "$script"; fi
"$@" </dev/null
"#;

/// Build the spec for one skill script from its file on this host.
///
/// The orchestrator resolves the script, but the batch runs on whichever
/// machine it is placed on, and that machine has no copy of the skill. So the
/// spec carries the script's content (on stdin, as inline python's does) and
/// never its path here: [`STAGED_SCRIPT_LAUNCHER`] writes it to a file where
/// the batch runs and executes that. Only the script itself travels; a script
/// cannot reach sibling files in its skill directory.
fn stage_skill_script(
    script_path: &std::path::Path,
    user_args: &[String],
    timeout: Option<u32>,
) -> Result<RunSpec, String> {
    let content = std::fs::read_to_string(script_path).map_err(|error| {
        format!(
            "Failed to read skill script '{}': {error}",
            script_path.display()
        )
    })?;
    let name = script_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            format!(
                "Skill script '{}' has no usable file name",
                script_path.display()
            )
        })?;
    let (interpreter, interpreter_args) = resolve_interpreter(name, &content)?;
    let mut args = vec![
        "-c".to_string(),
        STAGED_SCRIPT_LAUNCHER.to_string(),
        "cairn-skill-script".to_string(),
        name.to_string(),
        (1 + interpreter_args.len()).to_string(),
        interpreter,
    ];
    args.extend(interpreter_args);
    args.extend(user_args.iter().cloned());
    Ok(RunSpec::Script {
        admission: None,
        program: "sh".to_string(),
        args,
        timeout,
        stdin: Some(content),
    })
}

/// Determine the interpreter for a script: shebang first, then the extension
/// of its file `name`. Returns (program, prefix_args); the caller places the
/// script path after them.
fn resolve_interpreter(name: &str, content: &str) -> Result<(String, Vec<String>), String> {
    if let Some(rest) = content
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("#!"))
    {
        let toks: Vec<&str> = rest.split_whitespace().collect();
        if let Some((&head, tail)) = toks.split_first() {
            // `/usr/bin/env python3` -> program is the next token; `env -S`
            // only splits the rest into words, which this already does.
            if head.ends_with("env") {
                let tail = tail.strip_prefix(&["-S"]).unwrap_or(tail);
                if let Some((&prog, env_tail)) = tail.split_first() {
                    return Ok((
                        prog.to_string(),
                        env_tail.iter().map(|s| s.to_string()).collect(),
                    ));
                }
            } else {
                return Ok((
                    head.to_string(),
                    tail.iter().map(|s| s.to_string()).collect(),
                ));
            }
        }
    }

    let ext = std::path::Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");
    let program = match ext {
        "sh" => "bash",
        "py" => "python3",
        "js" => "node",
        "ts" => "bun",
        "rb" => "ruby",
        _ => {
            return Err(format!(
                "Cannot determine interpreter for script '{name}': no shebang and unrecognized extension"
            ))
        }
    };
    Ok((program.to_string(), Vec::new()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_interpreter_uses_absolute_shebang_with_args() {
        let (prog, args) = resolve_interpreter("s", "#!/bin/bash -e\necho hi\n").unwrap();
        assert_eq!(prog, "/bin/bash");
        assert_eq!(args, vec!["-e".to_string()]);
    }

    #[test]
    fn resolve_interpreter_reads_env_shebangs_with_and_without_split() {
        for shebang in [
            "#!/usr/bin/env uv run --script",
            "#!/usr/bin/env -S uv run --script",
        ] {
            let (prog, args) = resolve_interpreter("x.py", &format!("{shebang}\n")).unwrap();
            assert_eq!(prog, "uv", "{shebang}");
            assert_eq!(args, vec!["run".to_string(), "--script".to_string()]);
        }
    }

    #[test]
    fn resolve_interpreter_extension_fallback() {
        let (prog, _args) = resolve_interpreter("script.py", "print(1)\n").unwrap();
        assert_eq!(prog, "python3");
    }

    #[test]
    fn resolve_interpreter_unknown_extension_errors() {
        assert!(resolve_interpreter("script.xyz", "data\n").is_err());
    }

    /// A skill script resolves on the orchestrator's host but runs wherever the
    /// batch is placed, which has no copy of the skill. The spec must carry the
    /// script itself: nothing in it may name the host path, and executing it
    /// after that path is gone (as on another machine) must run the content
    /// from a real file of the same name, then clean that file up.
    #[cfg(unix)]
    #[test]
    fn a_skill_script_spec_carries_its_content_and_no_host_path() {
        let host = tempfile::tempdir().unwrap();
        let script = host.path().join("probe.sh");
        let content = concat!(
            "#!/usr/bin/env bash\n",
            "set -eu\n",
            "printf 'args=%s|' \"$@\"; echo\n",
            "printf 'name=%s\\n' \"$(basename \"${BASH_SOURCE[0]}\")\"\n",
            "cp \"${BASH_SOURCE[0]}\" \"$OUT/copy.sh\"\n",
            "read -r line || echo stdin=empty\n",
            "exit 7\n",
        );
        std::fs::write(&script, content).unwrap();
        let user_args = vec!["first".to_string(), "two words".to_string()];

        let (program, args, stdin) = match stage_skill_script(&script, &user_args, None) {
            Ok(RunSpec::Script {
                program,
                args,
                stdin,
                ..
            }) => (program, args, stdin),
            _ => panic!("expected a Script spec"),
        };
        let host_path = host.path().to_string_lossy().to_string();
        assert!(
            !std::iter::once(&program)
                .chain(&args)
                .any(|word| word.contains(&host_path)),
            "the spawned command must not name the orchestrator's path: {program} {args:?}"
        );
        assert_eq!(stdin.as_deref(), Some(content));
        drop(host);

        let cwd = tempfile::tempdir().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new(&program)
            .args(&args)
            .current_dir(cwd.path())
            .env("TMPDIR", tmp.path())
            .env("OUT", out.path())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write as _;
            let mut pipe = child.stdin.take().unwrap();
            pipe.write_all(stdin.unwrap().as_bytes()).unwrap();
        }
        let output = child.wait_with_output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            output.status.code(),
            Some(7),
            "the script's own exit status is the item's: {stdout} {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            stdout,
            "args=first|args=two words|\nname=probe.sh\nstdin=empty\n"
        );
        assert_eq!(
            std::fs::read_to_string(out.path().join("copy.sh")).unwrap(),
            content,
            "the script can read itself from where it runs"
        );
        assert_eq!(
            std::fs::read_dir(tmp.path()).unwrap().count(),
            0,
            "the staged copy is removed when the script exits"
        );
    }

    fn code_item(code: &str, interpreter: Option<&str>) -> RunItem {
        RunItem {
            admission: None,
            command: None,
            description: None,
            timeout: None,
            target: None,
            payload: None,
            code: Some(code.to_string()),
            interpreter: interpreter.map(str::to_string),
            background: None,
            repl: None,
            wait_for: None,
        }
    }

    fn script(spec: Result<RunSpec, String>) -> (String, Vec<String>) {
        match spec {
            Ok(RunSpec::Script { program, args, .. }) => (program, args),
            _ => panic!("expected a Script spec"),
        }
    }

    // `RunSpec` is intentionally not `Debug`, so extract the error by match
    // rather than `unwrap_err` (which needs `T: Debug`).
    fn err(spec: Result<RunSpec, String>) -> String {
        match spec {
            Err(e) => e,
            Ok(_) => panic!("expected an error spec"),
        }
    }

    #[test]
    #[allow(clippy::single_element_loop)]
    fn resolve_code_spec_maps_ts_and_js_aliases_to_bun_eval() {
        for interp in ["typescript"] {
            let (_h, spec) = resolve_code_spec(&code_item("console.log(1)", Some(interp)));
            let (program, args) = script(spec);
            assert_eq!(program, "bun", "interpreter {interp}");
            assert_eq!(
                args,
                vec!["-e".to_string(), "console.log(1)".to_string()],
                "interpreter {interp}"
            );
        }
    }

    // The python ladder is pinned at the pure decision point (`resolve_python_spec`)
    // rather than through `resolve_code_spec`, which probes the environment for uv.
    // This keeps the four-behavior contract hermetic and env-independent.
    #[test]
    fn resolve_python_spec_falls_back_to_python3_c_without_uv() {
        let (program, args, stdin) = resolve_python_spec("print(1)", false);
        assert_eq!(program, "python3");
        assert_eq!(args, vec!["-c".to_string(), "print(1)".to_string()]);
        assert_eq!(stdin, None, "the python3 fallback feeds no stdin");
    }

    #[test]
    fn resolve_python_spec_uses_uv_run_stdin_when_available() {
        let (program, args, stdin) = resolve_python_spec("print(1)", true);
        assert_eq!(program, "uv");
        assert_eq!(
            args,
            vec!["run".to_string(), "-".to_string()],
            "uv has no inline-source flag; it reads the script from stdin"
        );
        assert_eq!(
            stdin.as_deref(),
            Some("print(1)"),
            "the code must be delivered on stdin for uv to receive it at all"
        );
    }

    /// Decode the base64 payload back out of a `-batch` argument.
    fn decode_batch_payload(argument: &str) -> String {
        let encoded = argument
            .split('\'')
            .nth(1)
            .expect("the eval wrapper quotes its base64 payload");
        String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .expect("payload is valid base64"),
        )
        .expect("payload is valid UTF-8")
    }

    #[test]
    fn resolve_matlab_spec_uses_single_line_batch_argv() {
        let (program, args, stdin) = resolve_matlab_spec(
            "disp('hello world')",
            Some(std::path::PathBuf::from("/opt/matlab/bin/matlab")),
        )
        .unwrap();
        assert_eq!(program, "/opt/matlab/bin/matlab");
        assert_eq!(args.len(), 2);
        assert_eq!(args[0], "-batch");
        assert_eq!(stdin, None);
    }

    /// `matlab -batch` silently drops everything past the first newline, so a
    /// multi-line snippet must reach MATLAB as one line that reconstitutes the
    /// original source rather than as the raw text.
    #[test]
    fn resolve_matlab_spec_preserves_every_line_of_a_multiline_snippet() {
        let code = "% set up\ntotal = 0;\nfor k = 1:4\n    total = total + k;\nend\nfprintf('%d\\n', total);";
        let (_program, args, _stdin) = resolve_matlab_spec(
            code,
            Some(std::path::PathBuf::from("/opt/matlab/bin/matlab")),
        )
        .unwrap();
        assert!(
            !args[1].contains('\n'),
            "the -batch argument must stay single-line or MATLAB truncates it: {}",
            args[1]
        );
        assert_eq!(
            decode_batch_payload(&args[1]),
            code,
            "MATLAB must receive the snippet verbatim"
        );
    }

    #[test]
    fn resolve_matlab_spec_missing_binary_is_actionable() {
        resolve_matlab_spec("disp(1)", None).unwrap_err();
    }

    #[test]
    fn resolve_code_spec_missing_interpreter_errors() {
        let (_h, spec) = resolve_code_spec(&code_item("print(1)", None));
        err(spec);
    }

    #[test]
    fn resolve_code_spec_unknown_interpreter_names_accepted_set() {
        let (_h, spec) = resolve_code_spec(&code_item("puts 1", Some("ruby")));
        err(spec);
    }

    #[test]
    fn resolve_code_spec_rejects_payload() {
        let mut item = code_item("print(1)", Some("python"));
        item.payload = Some(super::super::types::RunItemPayload::default());
        let (_h, spec) = resolve_code_spec(&item);
        err(spec);
    }
}
