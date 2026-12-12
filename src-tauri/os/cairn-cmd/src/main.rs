//! `cairn-cmd` binary entry point: argument dispatch and module wiring.
//!
//! The MCP server itself (tool surface, schemas, resolution, output shaping)
//! lives in the `cairn-mcp-server` crate, shared with the orchestrator's HTTP
//! endpoint. This binary supplies its stdio transport and HTTP callback sink
//! (`http_sink`), the `cairn` CLI subcommands (`cli`), and the
//! interactive shell (`shell`).
//!
//! `clippy::string_slice` is denied as in `cairn-mcp-server`: a byte-index
//! slice inside a multi-byte character panics, and in the MCP server that is a
//! call nobody answers.
#![deny(clippy::string_slice)]
use anyhow::Result;
use clap::Parser;
use std::{env, io::IsTerminal};

use rmcp::ServiceExt;

use cairn_uri::parse_uri as parse_cairn_uri;

mod auth;
mod cli;
mod executor;
mod http_sink;
mod invoke_client;
mod shell;
mod storage;

use cli::{
    default_callback_url, run_cli_change, run_cli_check, run_cli_check_watch, run_cli_read,
    run_cli_watch,
};

cairn_common::sidecar_version_stamp!();

/// Cairn's command line: read, write, and watch Cairn resources, run project
/// checks, and manage executors and provider sign-in.
#[derive(Parser)]
#[command(name = "cairn-cmd", version, after_help = RESOURCE_MODEL_HELP)]
struct Args {
    /// Subcommand. When omitted, opens the interactive Cairn shell.
    #[command(subcommand)]
    command: Option<Command>,
    /// Call Cairn as an enrolled outside agent with the served-API client key
    /// in this file (also `CAIRN_CLIENT_KEY_FILE`). Only the path is passed;
    /// the key is read from the file. Outside a Cairn run only.
    #[arg(long, global = true, value_name = "PATH")]
    client_key_file: Option<std::path::PathBuf>,
}

/// The resource model, shown under `cairn --help`. A caller arriving with only
/// the CLI has no other way to learn that URIs are the whole surface or where
/// their reference lives.
const RESOURCE_MODEL_HELP: &str = "\
Everything in Cairn is a resource addressed by a URI, reached with `cairn read` and `cairn write`:
  cairn://p/PROJECT/...   a project's issues, threads, messages, terminals, and nodes
  file:PATH               a file in the worktree

Start here:
  cairn read cairn://help        the URI grammar and every resource, with filters and write payloads
  cairn read cairn://projects    every project with its canonical URI
  cairn read cairn://p/PROJECT   a project's overview, linking its issues, threads, and messages

Every resource read ends with an affordance block listing its filters, its links, and the exact
`cairn write` payloads it accepts. Home paths (`cairn:~/...`) name your own node and resolve only
inside a Cairn run; from outside one, address `cairn://p/PROJECT/...`.";

const BARE_NON_TTY_ERROR: &str = "cairn: the MCP server has moved to `cairn mcp`.\n\
Update your MCP client's command to add the `mcp` argument, or re-run Cairn's\n\
external MCP setup to rewrite the registration.";

#[cfg(test)]
mod cli_parse_tests {
    use super::*;

    #[test]
    fn check_watch_accepts_a_request_handle_without_a_suite() {
        let args = Args::try_parse_from(["cairn", "check", "watch", "request-1"]).unwrap();
        assert!(
            matches!(args.command, Some(Command::Check { command: CheckCommand::Watch { handle } }) if handle == "request-1")
        );
        assert!(Args::try_parse_from(["cairn", "check", "watch"]).is_err());
    }

    #[test]
    fn check_run_accepts_one_or_more_suites_and_optional_branch() {
        let current = Args::try_parse_from(["cairn", "check", "run", "rust-tests"]).unwrap();
        let Some(Command::Check {
            command:
                CheckCommand::Run {
                    suites,
                    branch,
                    retry,
                    full,
                    os,
                    executor,
                },
        }) = current.command
        else {
            panic!("expected check run")
        };
        assert_eq!(suites, ["rust-tests"]);
        assert_eq!(branch, None);
        assert!(!retry);
        assert!(!full);
        assert_eq!(os, None);
        assert_eq!(executor, None);

        let explicit = Args::try_parse_from([
            "cairn",
            "check",
            "run",
            "rust-tests",
            "lint",
            "--branch",
            "main",
        ])
        .unwrap();
        let Some(Command::Check {
            command:
                CheckCommand::Run {
                    suites,
                    branch,
                    retry,
                    ..
                },
        }) = explicit.command
        else {
            panic!("expected check run")
        };
        assert_eq!(suites, ["rust-tests", "lint"]);
        assert_eq!(branch.as_deref(), Some("main"));
        assert!(!retry);
    }

    #[test]
    fn bare_non_tty_error_explains_the_mcp_migration() {
        assert_eq!(
            BARE_NON_TTY_ERROR,
            "cairn: the MCP server has moved to `cairn mcp`.\nUpdate your MCP client's command to add the `mcp` argument, or re-run Cairn's\nexternal MCP setup to rewrite the registration."
        );
    }

    fn rendered_help(path: &[&str]) -> String {
        use clap::CommandFactory;
        let mut command = Args::command();
        for name in path {
            command = command
                .find_subcommand(name)
                .unwrap_or_else(|| panic!("no `{name}` subcommand"))
                .clone();
        }
        command.render_long_help().to_string()
    }

    /// `cairn --help` is the whole entry point for a caller with only the CLI:
    /// it must name the resource model and where its reference lives.
    #[test]
    fn top_level_help_names_the_resource_model_and_its_reference() {
        let help = rendered_help(&[]);
        assert!(help.contains("cairn read cairn://help"), "{help}");
        assert!(help.contains("cairn read cairn://projects"), "{help}");
        assert!(help.contains("cairn://p/PROJECT/..."), "{help}");
        assert!(help.contains("affordance block"), "{help}");
        assert!(help.contains("inside a Cairn run"), "{help}");
        assert!(!help.contains("MCP Server - tools for Claude"), "{help}");
    }

    /// `cairn write --help` gives the payload shape and says where each
    /// target's keys are listed, rather than naming a type the reader cannot see.
    #[test]
    fn write_help_gives_the_payload_shape_and_where_keys_are_listed() {
        let help = rendered_help(&["write"]);
        assert!(help.contains(r#"{"changes":[{"target":"#), "{help}");
        assert!(help.contains("`actions` block"), "{help}");
        assert!(help.contains("cairn read cairn://help"), "{help}");
        assert!(!help.contains("ChangeInput"), "{help}");
    }

    #[test]
    fn check_run_accepts_retry() {
        let args =
            Args::try_parse_from(["cairn", "check", "run", "rust-tests", "--retry"]).unwrap();
        let Some(Command::Check {
            command: CheckCommand::Run { retry, .. },
        }) = args.command
        else {
            panic!("expected check run")
        };
        assert!(retry);
    }

    #[test]
    fn check_run_accepts_a_platform_or_a_machine_but_not_both() {
        let args =
            Args::try_parse_from(["cairn", "check", "run", "rust-tests", "--os", "linux"]).unwrap();
        let Some(Command::Check {
            command: CheckCommand::Run { os, executor, .. },
        }) = args.command
        else {
            panic!("expected check run")
        };
        assert_eq!(os.as_deref(), Some("linux"));
        assert_eq!(executor, None);

        let args = Args::try_parse_from([
            "cairn",
            "check",
            "run",
            "rust-tests",
            "--executor",
            "fedora",
        ])
        .unwrap();
        let Some(Command::Check {
            command: CheckCommand::Run { os, executor, .. },
        }) = args.command
        else {
            panic!("expected check run")
        };
        assert_eq!(os, None);
        assert_eq!(executor.as_deref(), Some("fedora"));

        assert!(Args::try_parse_from([
            "cairn",
            "check",
            "run",
            "rust-tests",
            "--os",
            "linux",
            "--executor",
            "fedora",
        ])
        .is_err());
        assert!(
            Args::try_parse_from(["cairn", "check", "run", "rust-tests", "--os", "plan9",])
                .is_err()
        );
    }

    #[test]
    fn check_run_rejects_missing_suite() {
        assert!(Args::try_parse_from(["cairn", "check", "run"]).is_err());
    }

    #[test]
    fn executor_add_accepts_one_liner_and_repeatable_overrides() {
        let args = Args::try_parse_from([
            "cairn",
            "executor",
            "add",
            "dev@builder.local",
            "--project",
            "CAIRN",
            "--project",
            "WEB",
            "--ssh-arg=-4",
        ])
        .unwrap();
        let Some(Command::Executor {
            command:
                executor::ExecutorCommand::Add {
                    target,
                    projects,
                    extra_ssh_args,
                    ..
                },
        }) = args.command
        else {
            panic!("expected executor add")
        };
        assert_eq!(target, "dev@builder.local");
        assert_eq!(projects, ["CAIRN", "WEB"]);
        assert_eq!(extra_ssh_args, ["-4"]);
    }

    #[test]
    fn auth_login_claude_accepts_account_and_project() {
        let bare = Args::try_parse_from(["cairn", "auth", "login", "claude"]).unwrap();
        let Some(Command::Auth {
            command:
                auth::AuthCommand::Login {
                    provider,
                    account,
                    project,
                },
        }) = bare.command
        else {
            panic!("expected auth login")
        };
        assert_eq!(provider, auth::AuthProvider::Claude);
        assert_eq!(account, None);
        assert_eq!(project, None);

        let reauth = Args::try_parse_from([
            "cairn",
            "auth",
            "login",
            "claude",
            "--account",
            "acc_1",
            "--project",
            "p1",
        ])
        .unwrap();
        let Some(Command::Auth {
            command: auth::AuthCommand::Login {
                account, project, ..
            },
        }) = reauth.command
        else {
            panic!("expected auth login")
        };
        assert_eq!(account.as_deref(), Some("acc_1"));
        assert_eq!(project.as_deref(), Some("p1"));
    }

    #[test]
    fn auth_login_rejects_unknown_or_missing_provider() {
        assert!(Args::try_parse_from(["cairn", "auth", "login"]).is_err());
        assert!(Args::try_parse_from(["cairn", "auth", "login", "gemini"]).is_err());
    }
}

/// Top-level CLI subcommands.
///
/// The `cairn` binary is a thin client: `read`/`write` build a callback
/// request and forward it to the running Cairn app over the same HTTP callback
/// the MCP server uses, then print the result to stdout. The binary never opens
/// the database itself (Turso holds a process-exclusive lock; the app is the
/// sole owner). It never starts the runner: an unreachable runner is reported,
/// and one a person stopped is named as stopped.
#[derive(clap::Subcommand)]
enum Command {
    /// Run the stdio MCP server.
    Mcp,
    /// Read one or more files or Cairn resources and print them to stdout (pipeable).
    Read {
        /// One or more targets: `file:path` (worktree-relative), `file:/abs/path`, `cairn://p/PROJECT/...`,
        /// or `cairn:~/...` (inside a Cairn run only). `cairn read cairn://help` lists every resource.
        /// Node workspace changes are available at `cairn:~/diff` with summary,
        /// commits, patch, and check views. Append `?key=value` for scoping.
        #[arg(required = true, num_args = 1..)]
        targets: Vec<String>,
        /// Start reading from this line number. Single-target convenience: folded
        /// into that target's query string. Rejected with multiple targets
        /// (scope each target via its own query string instead).
        #[arg(long)]
        offset: Option<usize>,
        /// Read at most this many lines. Single-target convenience (see --offset).
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Run a configured project check against an immutable logical tree.
    Check {
        #[command(subcommand)]
        command: CheckCommand,
    },
    /// Manage runner-supervised SSH remote executors.
    Executor {
        #[command(subcommand)]
        command: executor::ExecutorCommand,
    },
    /// Sign provider subscriptions into the runner (works headless and over SSH).
    Auth {
        #[command(subcommand)]
        command: auth::AuthCommand,
    },
    /// Back up to the S3 backend and restore from it.
    Storage {
        #[command(subcommand)]
        command: storage::StorageCommand,
    },
    /// Apply ordered file/resource mutations (JSON via --json or stdin).
    #[command(alias = "change", after_help = cli::WRITE_PAYLOAD_HELP)]
    Write {
        /// The write as JSON: an object with `changes`, or a bare `changes` array
        /// (shape below). If omitted, JSON is read from stdin.
        #[arg(long)]
        json: Option<String>,
        /// Commit message for file-target changes (`^` to amend).
        #[arg(long = "commit-msg")]
        commit_msg: Option<String>,
    },
    /// Block until an issue needs attention (no polling), then print it and exit.
    ///
    /// A single `cairn watch` is one continuous blocking call to the caller: it
    /// long-polls the running app and transparently re-issues across the server
    /// budget, carrying the last-seen cursor as `--since` so nothing is missed.
    Watch {
        /// Issue URI, e.g. `cairn://p/PROJECT/NUMBER`.
        issue_uri: String,
        /// Only return attention newer than this issue `updated_at` (unix seconds).
        #[arg(long)]
        since: Option<i64>,
    },
}

#[derive(clap::Subcommand)]
enum CheckCommand {
    /// Follow one check request to its answer, at a terminal. An agent waits
    /// with run waitFor on the request URI instead; inside an agent's batch
    /// this refuses and prints that wait.
    Watch {
        /// The check request URI cairn check run printed.
        handle: String,
    },
    /// File one check request per named configured suite and exit, printing
    /// each request URI and the run waitFor line that waits for its verdict.
    /// Nothing waits here; a reusable recorded verdict answers at once.
    Run {
        /// Suite names from the project's `.cairn/config.yaml` `checks` contract.
        #[arg(required = true, num_args = 1..)]
        suites: Vec<String>,
        /// Revision to check: a branch name, a commit id, or a node URI
        /// (cairn://p/PROJECT/ISSUE/EXEC/NODE). Defaults to the current logical head.
        #[arg(long)]
        branch: Option<String>,
        /// Force a fresh execution even when an exact reusable verdict exists.
        #[arg(long)]
        retry: bool,
        /// Run the whole suite. Without it, a branch revision runs the change's
        /// related selection (what its review lane runs), and a revision its
        /// integration target already contains runs the whole suite.
        #[arg(long)]
        full: bool,
        /// Run the lane on a machine of this platform. The suite must count this
        /// platform's verdict (`verdictPlatforms`), or the request is refused.
        /// Without this flag or `--executor`, a shell inside a batch pinned to a
        /// machine or platform inherits that pin.
        #[arg(long, value_parser = ["linux", "macos", "windows"], conflicts_with = "executor")]
        os: Option<String>,
        /// Run the lane on this machine, by the public name `cairn://executors` lists.
        #[arg(long)]
        executor: Option<String>,
    },
}

fn main() -> Result<()> {
    retain_sidecar_version_stamp();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async_main())
}

async fn async_main() -> Result<()> {
    let args = Args::parse();
    if let Some(path) = &args.client_key_file {
        cli::set_client_key_file(path.clone());
    }

    // CLI subcommands (read/write) keep stderr clean for piping — logs go to
    // the file only. The MCP server path also logs to stderr.
    // The shell shares this: a log line written to stderr lands in the middle of
    // the prompt.
    let is_cli = matches!(
        args.command,
        Some(Command::Read { .. })
            | Some(Command::Write { .. })
            | Some(Command::Watch { .. })
            | Some(Command::Check { .. })
            | Some(Command::Executor { .. })
            | Some(Command::Auth { .. })
            | Some(Command::Storage { .. })
            | None
    );
    // `None` level: the spawning app injects `CAIRN_LOG_LEVEL`, which the filter
    // resolution picks up; a directly-launched cairn-cmd falls back to Standard.
    let _log_guard = cairn_common::logging::init(cairn_common::logging::LogConfig {
        process: cairn_common::logging::ProcessTag::Cmd,
        log_dir: None,
        stderr: !is_cli,
        level: None,
        stderr_level: None,
        retention_days: None,
    })
    .expect("Failed to initialize logging");

    // CLI subcommands: thin forward to the running app, print to stdout, exit
    // with a code reflecting success. The MCP server path falls through below.
    match &args.command {
        Some(Command::Read {
            targets,
            offset,
            limit,
        }) => {
            std::process::exit(run_cli_read(targets, *offset, *limit).await);
        }
        Some(Command::Check {
            command:
                CheckCommand::Run {
                    suites,
                    branch,
                    retry,
                    full,
                    os,
                    executor,
                },
        }) => {
            let code = run_cli_check(
                suites.clone(),
                branch.clone(),
                *retry,
                *full,
                os.clone(),
                executor.clone(),
            )
            .await;
            std::process::exit(code);
        }
        Some(Command::Check {
            command: CheckCommand::Watch { handle },
        }) => {
            std::process::exit(run_cli_check_watch(handle.clone()).await);
        }
        Some(Command::Executor { command }) => {
            let ok = executor::run(command.clone()).await;
            std::process::exit(if ok { 0 } else { 1 });
        }
        Some(Command::Auth { command }) => {
            std::process::exit(auth::run(command.clone()).await);
        }
        Some(Command::Storage { command }) => {
            std::process::exit(storage::run(command.clone()).await);
        }
        Some(Command::Write { json, commit_msg }) => {
            std::process::exit(run_cli_change(json.clone(), commit_msg.clone()).await);
        }
        Some(Command::Watch { issue_uri, since }) => {
            let ok = run_cli_watch(issue_uri.clone(), *since).await;
            std::process::exit(if ok { 0 } else { 1 });
        }
        Some(Command::Mcp) => {}
        None => {
            // A terminal gets the shell; anything else is an MCP client that has
            // not been told the server moved.
            if std::io::stdin().is_terminal() {
                let ok = shell::run().await;
                std::process::exit(if ok { 0 } else { 1 });
            }
            anyhow::bail!(BARE_NON_TTY_ERROR);
        }
    }

    // Callback URL - passed from main app via MCP config env var.
    // If omitted, fall back to the build-profile default app port.
    let callback_url = env::var("CAIRN_CALLBACK_URL").unwrap_or_else(|_| default_callback_url());
    // Get current working directory - fallback for run identification
    let cwd = env::current_dir()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    // Run ID - preferred method for accurate run identification (avoids cwd ambiguity)
    let run_id = env::var("CAIRN_RUN_ID").ok();
    let socket = http_sink::callback_socket();
    // Stable home URI for client-side Cairn shorthand resolution.
    let home_uri = env::var("CAIRN_HOME_URI").ok().and_then(|uri| {
        if parse_cairn_uri(&uri).is_some() {
            Some(uri)
        } else {
            tracing::warn!("Ignoring invalid CAIRN_HOME_URI: {}", uri);
            None
        }
    });

    tracing::info!("Starting cairn-cmd server");
    tracing::info!("Callback URL: {}", callback_url);
    tracing::info!("Working directory: {}", cwd);
    if let Some(ref id) = run_id {
        tracing::info!("Run ID: {}", id);
    }
    if let Some(ref uri) = home_uri {
        tracing::info!("Home URI: {}", uri);
    }

    // Named a lineage callback socket, this process calls it with no
    // credential. Otherwise (Windows, or outside Cairn) it presents the run's
    // bearer, or, outside any run, this home's machine credential.
    let service = match socket {
        #[cfg(unix)]
        Some(socket) => {
            tracing::info!("Callback socket: {}", socket.display());
            cli::refuse_client_key_in_a_run();
            http_sink::fixed_server_on_socket(socket, cwd, run_id)
        }
        _ => {
            let mcp_secret = cli::callback_credential(run_id.as_deref());
            http_sink::fixed_server(callback_url, cwd, run_id, mcp_secret)
        }
    };
    let service = match std::env::var_os(cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV)
        .filter(|path| !path.is_empty())
    {
        Some(path) => service.with_tools_listed_file(path.into()),
        None => service,
    };

    // Create stdio transport and run the server
    let transport = cairn_mcp_server::classic_stdio_transport(rmcp::transport::stdio());
    let server = service.serve(transport).await?;

    // Wait for the server to complete
    server.waiting().await?;

    Ok(())
}
