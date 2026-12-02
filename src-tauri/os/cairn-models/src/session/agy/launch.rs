//! What one `agy` process is started with, and the files it reads.
//!
//! ```text
//! agy --input-format stream-json --output-format stream-json \
//!     --model <selected slug> --settings <permissions> [--conversation <id>]
//! ```
//!
//! What a launch never carries, each for a measured reason:
//!
//! - `--print-timeout`: when it fires the CLI reports `SUCCESS` with a
//!   partial response while a tool still runs. Cairn's own watchdog bounds a
//!   turn instead.
//! - `--dangerously-skip-permissions`: it switches the process to
//!   `always-proceed`, approving every native tool. Permission is the deny
//!   and allow rules below, under the default `request-review` mode, which
//!   `init` reports and the session checks.
//! - `--agent`: an ordinary agent loop runs without it, and its billing has
//!   not been established.
//! - `--continue` or a most-recent resume: a conversation resumes only by the
//!   exact id Cairn recorded.
//! - A default model: the selected slug passes through unchanged, and no
//!   selection is an error rather than a quiet choice.
//!
//! # Permissions
//!
//! Every launch, new or resumed, carries the same per-invocation settings:
//! seven deny rules covering native shell, file, and URL access, and one
//! allow rule per attached MCP server (Cairn attaches only `cairn`, so
//! `mcp(cairn/*)`). Deny rules refuse native tools; they do not remove them,
//! and the CLI still declares its whole native inventory. Native web search
//! is not covered by any rule and completed under these denies; the operator
//! accepted that difference from Claude and Codex sessions.
//!
//! # Files
//!
//! Antigravity reads MCP servers from `.agents/mcp_config.json` and always-on
//! rules from `AGENTS.md`, both in its working directory. Both are written
//! whole on every launch, so an instruction is never appended a second time
//! on resume, and they belong in the session's own residence directory, never
//! in a checkout. Global rules, skills, and MCP servers the operator
//! configured for agy are cumulative with these and still load.

use std::collections::BTreeMap;

use crate::interface::session::{PlacedFile, SessionError, SessionStart};
use crate::session::mcp::McpServers;

/// Native actions every launch denies.
pub const DENY_RULES: [&str; 7] = [
    "command(*)",
    "unsandboxed(*)",
    "write_file(*)",
    "read_file(*)",
    "read_url(*)",
    "execute_url(*)",
    "download_url(*)",
];

/// The always-on rules file agy loads from its working directory.
pub const RULES_FILE: &str = "AGENTS.md";
/// The directory, under the working directory, holding [`MCP_CONFIG_FILE`].
pub const MCP_CONFIG_DIR: &str = ".agents";
pub const MCP_CONFIG_FILE: &str = "mcp_config.json";

/// How the process opens its conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyStart {
    /// A new conversation. agy mints its id and reports it in `init`; there
    /// is no flag to choose it.
    New,
    /// The conversation with exactly this id.
    Resume { conversation_id: String },
}

impl AgyStart {
    /// The start a [`SessionStart`] asks for. agy cannot fork a conversation,
    /// so a fork is refused rather than run as something else.
    pub fn from_session(start: &SessionStart) -> Result<Self, SessionError> {
        match start {
            SessionStart::New { .. } => Ok(Self::New),
            SessionStart::Resume { backend_id, .. } if !backend_id.trim().is_empty() => {
                Ok(Self::Resume {
                    conversation_id: backend_id.clone(),
                })
            }
            SessionStart::Resume { .. } => Err(SessionError::Setup(
                "An Antigravity session can resume only by its recorded conversation id, and none was recorded"
                    .to_string(),
            )),
            SessionStart::Fork { .. } => Err(SessionError::Setup(
                "Antigravity cannot fork a conversation".to_string(),
            )),
        }
    }
}

/// The model a launch runs: the selected slug, unchanged. A missing or
/// malformed selection is an error, never a reason to pick one.
pub fn selected_model(model: Option<&str>) -> Result<String, SessionError> {
    let model = model.map(str::trim).unwrap_or_default();
    if model.is_empty() {
        return Err(SessionError::Setup(
            "No Antigravity model was selected for this session".to_string(),
        ));
    }
    if model.starts_with('-') || model.chars().any(char::is_whitespace) {
        return Err(SessionError::Setup(format!(
            "{model:?} is not an Antigravity model slug"
        )));
    }
    Ok(model.to_string())
}

/// The `--settings` value: the deny rules and an allow rule for each attached
/// server.
pub fn permission_settings(servers: &McpServers) -> String {
    let allow: Vec<String> = servers
        .iter()
        .map(|server| format!("mcp({}/*)", server.name))
        .collect();
    serde_json::json!({"permissions": {"deny": DENY_RULES, "allow": allow}}).to_string()
}

/// The arguments for one process.
pub fn build_agy_args(model: &str, start: &AgyStart, settings: &str) -> Vec<String> {
    let mut args = vec![
        "--input-format".to_string(),
        "stream-json".to_string(),
        "--output-format".to_string(),
        "stream-json".to_string(),
        "--model".to_string(),
        model.to_string(),
        "--settings".to_string(),
        settings.to_string(),
    ];
    if let AgyStart::Resume { conversation_id } = start {
        args.push("--conversation".to_string());
        args.push(conversation_id.clone());
    }
    args
}

/// The two files placed in `residence` before the process starts: the
/// assembled instructions as the always-on rules file, and the MCP config.
/// Empty instructions are refused: a session without Cairn's instructions
/// must not start.
pub fn residence_files(
    residence: &str,
    instructions: &str,
    servers: &McpServers,
    launch_env: &BTreeMap<String, String>,
) -> Result<Vec<PlacedFile>, SessionError> {
    if instructions.trim().is_empty() {
        return Err(SessionError::Setup(
            "An Antigravity session needs its instructions, and they were empty".to_string(),
        ));
    }
    let mcp_config = servers
        .agy_mcp_config(launch_env)
        .map_err(SessionError::Setup)?;
    let mcp_dir = std::path::Path::new(residence)
        .join(MCP_CONFIG_DIR)
        .to_string_lossy()
        .into_owned();
    Ok(vec![
        PlacedFile {
            dir: residence.to_string(),
            name: RULES_FILE.to_string(),
            contents: instructions.to_string(),
        },
        PlacedFile {
            dir: mcp_dir,
            name: MCP_CONFIG_FILE.to_string(),
            contents: mcp_config,
        },
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::mcp::McpServer;

    fn cairn() -> McpServers {
        McpServers::new(vec![McpServer::cairn_stdio(
            "/bin/cairn-cmd",
            BTreeMap::from([(
                "CAIRN_HOME_URI".to_string(),
                "cairn://p/x/1/1/b".to_string(),
            )]),
        )])
        .unwrap()
    }

    fn launch_env() -> BTreeMap<String, String> {
        BTreeMap::from([("CAIRN_RUN_ID".to_string(), "run-1".to_string())])
    }

    fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        let index = args.iter().position(|arg| arg == flag)?;
        args.get(index + 1).map(String::as_str)
    }

    const NEON: [&str; 4] = [
        "gemini-4-neon-low",
        "gemini-4-neon-medium",
        "gemini-4-neon-high",
        "gemini-4-neon-xhigh",
    ];

    #[test]
    fn every_neon_level_reaches_agy_unchanged_on_new_and_resume() {
        let settings = permission_settings(&cairn());
        let starts = [
            AgyStart::New,
            AgyStart::Resume {
                conversation_id: "43b217be-91bb-4a48-93f0-2f0ba1ae04f5".to_string(),
            },
        ];
        for slug in NEON {
            for start in &starts {
                let model = selected_model(Some(slug)).unwrap();
                let args = build_agy_args(&model, start, &settings);
                assert_eq!(flag_value(&args, "--model"), Some(slug));
                assert_eq!(args.iter().filter(|arg| *arg == "--model").count(), 1);
            }
        }
    }

    #[test]
    fn no_launch_carries_a_timeout_blanket_approval_agent_or_recency_resume() {
        let settings = permission_settings(&cairn());
        for start in [
            AgyStart::New,
            AgyStart::Resume {
                conversation_id: "c".to_string(),
            },
        ] {
            let args = build_agy_args("gemini-4-neon-high", &start, &settings);
            for forbidden in [
                "--print-timeout",
                "--dangerously-skip-permissions",
                "--agent",
                "--continue",
                "-p",
                "--print",
            ] {
                assert!(
                    !args.iter().any(|arg| arg == forbidden),
                    "{forbidden} in {args:?}"
                );
            }
            assert_eq!(flag_value(&args, "--input-format"), Some("stream-json"));
            assert_eq!(flag_value(&args, "--output-format"), Some("stream-json"));
        }
    }

    #[test]
    fn resume_names_exactly_the_recorded_conversation() {
        let start = AgyStart::from_session(&SessionStart::Resume {
            session_id: "cairn-session".to_string(),
            backend_id: "43b217be-91bb-4a48-93f0-2f0ba1ae04f5".to_string(),
        })
        .unwrap();
        let args = build_agy_args("gemini-4-neon-low", &start, "{}");
        assert_eq!(
            flag_value(&args, "--conversation"),
            Some("43b217be-91bb-4a48-93f0-2f0ba1ae04f5")
        );
        let new = AgyStart::from_session(&SessionStart::New {
            session_id: "cairn-session".to_string(),
        })
        .unwrap();
        assert!(!build_agy_args("m", &new, "{}").contains(&"--conversation".to_string()));
    }

    #[test]
    fn fork_and_an_unrecorded_resume_are_refused() {
        assert!(AgyStart::from_session(&SessionStart::Fork {
            session_id: "s".to_string(),
            source_backend_id: "c".to_string(),
        })
        .is_err());
        assert!(AgyStart::from_session(&SessionStart::Resume {
            session_id: "s".to_string(),
            backend_id: " ".to_string(),
        })
        .is_err());
    }

    #[test]
    fn no_selection_is_an_error_not_a_default() {
        assert!(selected_model(None).is_err());
        assert!(selected_model(Some("  ")).is_err());
        assert!(selected_model(Some("--agent")).is_err());
        assert!(selected_model(Some("gemini 4")).is_err());
        assert_eq!(
            selected_model(Some(" gemini-4-neon-xhigh ")).unwrap(),
            "gemini-4-neon-xhigh"
        );
    }

    #[test]
    fn settings_deny_the_seven_native_actions_and_allow_only_cairn() {
        let settings: serde_json::Value =
            serde_json::from_str(&permission_settings(&cairn())).unwrap();
        assert_eq!(
            settings,
            serde_json::json!({"permissions": {
                "deny": ["command(*)", "unsandboxed(*)", "write_file(*)", "read_file(*)",
                         "read_url(*)", "execute_url(*)", "download_url(*)"],
                "allow": ["mcp(cairn/*)"],
            }})
        );
    }

    #[cfg(unix)]
    #[test]
    fn residence_holds_the_whole_instructions_and_the_cairn_server() {
        let instructions = "# Cairn\n\nYou are an agent.\n\n## Project\n\nBuild carefully.\n";
        let files = residence_files("/scratch/run", instructions, &cairn(), &launch_env()).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].dir, "/scratch/run");
        assert_eq!(files[0].name, "AGENTS.md");
        assert_eq!(files[0].contents, instructions);
        assert_eq!(files[1].dir, "/scratch/run/.agents");
        assert_eq!(files[1].name, "mcp_config.json");
        let config: serde_json::Value = serde_json::from_str(&files[1].contents).unwrap();
        assert_eq!(
            config["mcpServers"]["cairn"]["env"]["CAIRN_RUN_ID"],
            "run-1"
        );
        assert_eq!(
            config["mcpServers"]["cairn"]["timeoutSeconds"],
            cairn_common::callback_contract::AGENT_MCP_TOOL_TIMEOUT.as_secs()
        );
    }

    #[test]
    fn empty_instructions_are_refused() {
        assert!(residence_files("/scratch/run", " \n", &cairn(), &launch_env()).is_err());
    }
}
