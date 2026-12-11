//! CLI argument building for Claude process
//!
//! This module handles the construction of command-line arguments for the Claude CLI,
//! including model selection, tool permissions, session resumption, and reasoning effort.

use crate::interface::session::SessionStart;
use crate::wire::claude_stream::init::CORE_VERBS;
use cairn_domain::Model;
use std::path::PathBuf;

/// The flag whose value names the session a Claude process is created as.
/// The startup orphan sweep identifies a surviving process by this value, so
/// it must stay the one place the flag is spelled.
pub const SESSION_ID_FLAG: &str = "--session-id";

/// The flag whose value names the session a Claude process resumes; read by
/// the orphan sweep alongside [`SESSION_ID_FLAG`].
pub const RESUME_FLAG: &str = "--resume";

/// With [`RESUME_FLAG`], the assistant event a resumed session continues
/// from, inclusive: everything the session recorded after it is left out of
/// the conversation. Not in the CLI's help; measured on the pinned release
/// (`crate::interface::rewind`).
pub const RESUME_AT_FLAG: &str = "--resume-session-at";

/// Configuration for building Claude CLI arguments.
#[derive(Debug, Clone)]
pub struct ClaudeArgsConfig {
    /// The `--mcp-config` value: a self-contained JSON string (Claude CLI accepts
    /// the config inline, not just a file path).
    pub mcp_config: String,
    pub skip_permissions: bool,
    pub model: Option<String>,
    pub session_start: SessionStart,
    pub effort: Option<String>, // Reasoning effort: low|medium|high|xhigh (None = CLI default)
    pub system_prompt_file: Option<PathBuf>, // Path to file replacing Claude's default system prompt via --system-prompt-file
    pub settings_path: Option<PathBuf>,      // Path to additional settings JSON via --settings
    pub bidirectional: bool, // Enable stdin streaming with --input-format stream-json
    /// Resolved JSON Schema to constrain output via the CLI's built-in
    /// StructuredOutput tool (`--json-schema`). `Some` only for schema-
    /// constrained ephemeral calls; the structured result rides the terminal
    /// `result` event's `structured_output` (CAIRN-2505). `None` leaves output
    /// unconstrained (every non-call session). StructuredOutput is the CLI's
    /// own mechanism rather than a built-in, so `--tools ""` leaves it in
    /// place (the claude-contract suite pins this).
    pub json_schema: Option<serde_json::Value>,
    /// A tool-free one-shot: nothing saved to resume
    /// (`--no-session-persistence`, print mode only). Built-in tools are off
    /// for every launch, tool-free or not.
    pub tool_free: bool,
}

/// Build Claude CLI arguments from configuration.
/// Returns a vector of owned Strings for flexibility.
pub fn build_claude_args(config: &ClaudeArgsConfig) -> Vec<String> {
    let mut args = vec![
        "--output-format".to_string(),
        "stream-json".to_string(),
        "--mcp-config".to_string(),
        config.mcp_config.clone(),
        // Only the inline cairn server is configured. Without strict mode, Claude
        // Code also loads the user's global ~/.claude.json and any project
        // .mcp.json mcpServers, giving spawned agents native MCP servers. External
        // MCP must flow through the cairn gateway, so suppress those native paths.
        "--strict-mcp-config".to_string(),
        // Restrict Claude Code's settings + memory auto-discovery to the user
        // level: do NOT auto-load project/local settings.json or, crucially,
        // project/local CLAUDE.md memory. That native memory is injected as
        // context OUTSIDE the system prompt, so it would not appear in the
        // persisted `system:prompt` segments and would double-feed the project
        // instructions Cairn assembles itself (the `project` segment, read from
        // the store at the run's coordinate). Cairn owns that layer and supplies
        // hooks via --settings and MCP via --mcp-config, so project/local
        // sources are pure redundancy. Verified
        // against the Claude CLI: `--setting-sources user` suppresses a
        // project-local CLAUDE.md while leaving --mcp-config attachment and
        // user-level auth/settings intact (unlike --bare/--safe-mode, which also
        // disable hooks, MCP, and keychain/OAuth that Cairn depends on).
        "--setting-sources".to_string(),
        "user".to_string(),
    ];

    // Enable bidirectional stdin streaming
    if config.bidirectional {
        args.push("--input-format".to_string());
        args.push("stream-json".to_string());
    }

    // Set reasoning effort if specified (replaces the removed --max-thinking-tokens flag)
    if let Some(ref effort) = config.effort {
        args.push("--effort".to_string());
        args.push(effort.clone());
    }

    // Add model flag if specified
    if let Some(ref model) = config.model {
        args.push("--model".to_string());
        // `opus[1m]` asks for Opus's 1M window on every CLI Cairn meets: 2.1.220
        // resolves bare `opus` to `claude-opus-5` at 200k, while 2.1.302+
        // resolves it to `claude-opus-5-5`, already 1M, where the suffix only
        // adds the long-context beta header. The other aliases stay bare: on the
        // older CLI `haiku` is Haiku 4.5, which has no 1M window to ask for.
        // Revisit once the CLI is pinned (cairn/5106) past 2.1.302.
        let model_str = if model.as_str() == Model::OPUS {
            "opus[1m]".to_string()
        } else {
            model.to_string()
        };
        args.push(model_str);
    }

    // Replace Claude's default system prompt entirely with the assembled stack.
    if let Some(ref file_path) = config.system_prompt_file {
        args.push("--system-prompt-file".to_string());
        args.push(file_path.to_string_lossy().to_string());
    }

    // Add settings file if specified (e.g., memory hooks)
    if let Some(ref settings_path) = config.settings_path {
        args.push("--settings".to_string());
        args.push(settings_path.to_string_lossy().to_string());
    }

    // Permission handling: allow mode auto-approves with
    // --dangerously-skip-permissions; ask/deny rely on the worktree fence inside
    // the verb handlers, so no CLI permission flag is emitted.
    if config.skip_permissions {
        args.push("--dangerously-skip-permissions".to_string());
    }

    // Which tools run without a permission prompt. This governs permission
    // only; which tools exist at all is `--tools` below. Every agent is granted
    // exactly the three Cairn verbs and nothing else is grantable, so the list
    // is fixed; a tool-free launch has no Cairn server and names nothing.
    args.push("--allowedTools".to_string());
    args.push(if config.tool_free {
        String::new()
    } else {
        CORE_VERBS.join(",")
    });

    // Constrain output to a JSON Schema via the CLI's built-in StructuredOutput
    // tool. The schema-valid object comes back on the terminal `result` event as
    // `structured_output`, which Cairn captures server-side as the call's return
    // artifact (CAIRN-2505). Emitted only for schema-constrained ephemeral calls.
    if let Some(schema) = &config.json_schema {
        args.push("--json-schema".to_string());
        args.push(crate::wire::schema_order::ordered_schema_json(schema));
    }

    match &config.session_start {
        SessionStart::New { session_id } => {
            args.push(SESSION_ID_FLAG.to_string());
            args.push(session_id.clone());
        }
        SessionStart::Resume { backend_id, .. } => {
            args.push(RESUME_FLAG.to_string());
            args.push(backend_id.clone());
        }
        SessionStart::Rewind { rewind, .. } => {
            args.push(RESUME_FLAG.to_string());
            args.push(rewind.conversation_id().to_string());
            // The launch refuses a rewind that is not Claude's before it gets
            // here; were one to arrive, an empty anchor fails the launch
            // rather than resuming the uncut conversation.
            args.push(RESUME_AT_FLAG.to_string());
            args.push(rewind.claude_resume_at().unwrap_or_default().to_string());
        }
        SessionStart::Fork {
            session_id,
            source_backend_id,
        } => {
            args.push(RESUME_FLAG.to_string());
            args.push(source_backend_id.clone());
            args.push(SESSION_ID_FLAG.to_string());
            args.push(session_id.clone());
            args.push("--fork-session".to_string());
        }
    }

    // Add print mode with verbose for stream-json compatibility
    args.push("--print".to_string());
    args.push("--verbose".to_string());
    if config.tool_free {
        args.push("--no-session-persistence".to_string());
    }
    // `--tools` is an allowlist of built-ins, and it is empty: no built-in is
    // declared to the model, including ones a later CLI adds, and their
    // definitions stay out of the prompt. Every tool Cairn offers is an MCP
    // tool, which this does not touch.
    args.push("--tools".to_string());
    args.push(String::new());

    // Enable partial message streaming for real-time token display
    args.push("--include-partial-messages".to_string());

    // The prompt never rides the argument vector: in bidirectional mode it is
    // a stream-json message, and in print mode the CLI reads it as plain text
    // from stdin. An argument would cap it at the platform's command-line
    // limit (about 32K characters on Windows), far below a model's context.
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> ClaudeArgsConfig {
        ClaudeArgsConfig {
            mcp_config: "{\"mcpServers\":{}}".to_string(),
            skip_permissions: false,
            model: None,
            session_start: SessionStart::New {
                session_id: "cairn-uuid".to_string(),
            },
            effort: None,
            system_prompt_file: None,
            settings_path: None,
            bidirectional: false,
            json_schema: None,
            tool_free: false,
        }
    }

    /// No launch relies on naming built-ins to switch them off: every one
    /// carries `--tools ""`, the CLI's allowlist of built-ins, so a built-in a
    /// CLI update adds is off before anyone has heard of it. A tool-free
    /// launch differs only in not being saved to resume.
    #[test]
    fn every_claude_launch_offers_an_explicit_builtin_allowlist() {
        let starts = [
            SessionStart::New {
                session_id: "cairn-uuid".to_string(),
            },
            SessionStart::Resume {
                session_id: "cairn-uuid".to_string(),
                backend_id: "claude-thread".to_string(),
            },
            SessionStart::Fork {
                session_id: "cairn-fork".to_string(),
                source_backend_id: "claude-thread".to_string(),
            },
        ];
        let schemas = [None, Some(serde_json::json!({"type": "object"}))];
        for start in &starts {
            for interactive in [true, false] {
                for with_mcp in [true, false] {
                    for schema in &schemas {
                        let config = ClaudeArgsConfig {
                            mcp_config: if with_mcp {
                                r#"{"mcpServers":{"cairn":{"type":"http","url":"http://o/mcp"}}}"#
                                    .to_string()
                            } else {
                                r#"{"mcpServers":{}}"#.to_string()
                            },
                            session_start: start.clone(),
                            bidirectional: interactive,
                            json_schema: schema.clone(),
                            tool_free: !with_mcp,
                            ..base_config()
                        };
                        let args = build_claude_args(&config);
                        let case = format!(
                            "{start:?}, interactive={interactive}, mcp={with_mcp}, schema={}",
                            schema.is_some()
                        );
                        assert_eq!(
                            args.iter().filter(|arg| *arg == "--tools").count(),
                            1,
                            "{case}: {args:?}"
                        );
                        assert_eq!(flag_value(&args, "--tools"), Some(""), "{case}");
                        assert_eq!(
                            args.contains(&"--no-session-persistence".to_string()),
                            !with_mcp,
                            "{case}: only a tool-free launch goes unsaved"
                        );
                    }
                }
            }
        }
    }

    /// Every launch with Cairn's server allows exactly the three verbs without
    /// a prompt and disallows nothing by name; a tool-free launch allows none.
    #[test]
    fn the_allow_list_is_the_fixed_three_verb_floor() {
        let with_mcp = build_claude_args(&base_config());
        assert_eq!(
            flag_value(&with_mcp, "--allowedTools"),
            Some("mcp__cairn__read,mcp__cairn__write,mcp__cairn__run")
        );
        assert!(!with_mcp.contains(&"--disallowedTools".to_string()));
        let tool_free = build_claude_args(&ClaudeArgsConfig {
            tool_free: true,
            ..base_config()
        });
        assert_eq!(flag_value(&tool_free, "--allowedTools"), Some(""));
        assert!(!tool_free.contains(&"--disallowedTools".to_string()));
        assert_eq!(flag_value(&tool_free, "--tools"), Some(""));
    }

    fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|argument| argument == flag)
            .and_then(|index| args.get(index + 1))
            .map(String::as_str)
    }

    #[test]
    fn new_resume_and_fork_use_identical_strict_mcp_policy() {
        let mut new_config = base_config();
        new_config.mcp_config =
            r#"{"mcpServers":{"cairn":{"command":"cairn-cmd","args":["mcp"]}}}"#.to_string();
        let mut resume_config = new_config.clone();
        resume_config.session_start = SessionStart::Resume {
            backend_id: "claude-thread".to_string(),
            session_id: "cairn-uuid".to_string(),
        };
        let mut fork_config = new_config.clone();
        fork_config.session_start = SessionStart::Fork {
            session_id: "cairn-fork".to_string(),
            source_backend_id: "claude-thread".to_string(),
        };

        let new_args = build_claude_args(&new_config);
        let resume_args = build_claude_args(&resume_config);
        let fork_args = build_claude_args(&fork_config);
        for candidate in [&resume_args, &fork_args] {
            assert_eq!(
                flag_value(&new_args, "--mcp-config"),
                flag_value(candidate, "--mcp-config")
            );
            assert!(candidate.contains(&"--strict-mcp-config".to_string()));
            assert_eq!(
                flag_value(&new_args, "--allowedTools"),
                flag_value(candidate, "--allowedTools")
            );
        }
    }

    #[test]
    fn test_json_schema_absent_by_default() {
        let args = build_claude_args(&base_config());
        assert!(!args.contains(&"--json-schema".to_string()));
    }

    #[test]
    fn test_json_schema_emitted_when_present() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["title"],
            "properties": {"answer": {"type": "string"}, "title": {"type": "string"}}
        });
        let config = ClaudeArgsConfig {
            json_schema: Some(schema.clone()),
            ..base_config()
        };
        let args = build_claude_args(&config);
        let idx = args
            .iter()
            .position(|x| x == "--json-schema")
            .expect("--json-schema flag missing");
        // The value is the compact JSON of the schema, in the same
        // required-first property order every other native constraint uses.
        assert_eq!(
            args[idx + 1],
            r#"{"properties":{"title":{"type":"string"},"answer":{"type":"string"}},"required":["title"],"type":"object"}"#
        );
    }

    #[test]
    fn test_basic_args() {
        let args = build_claude_args(&base_config());
        assert!(args.contains(&"--output-format".to_string()));
        assert!(args.contains(&"stream-json".to_string()));
        assert!(args.contains(&"--print".to_string()));
        assert!(args.contains(&"--verbose".to_string()));
    }

    #[test]
    fn test_setting_sources_restricted_to_user() {
        // Project/local CLAUDE.md memory must not be natively auto-loaded: Cairn
        // assembles the project segment itself from the repository's AGENTS.md,
        // and native memory would be injected outside the persisted
        // system-prompt segments.
        let args = build_claude_args(&base_config());
        let idx = args
            .iter()
            .position(|x| x == "--setting-sources")
            .expect("--setting-sources flag missing");
        assert_eq!(args[idx + 1], "user");
    }

    #[test]
    fn test_strict_mcp_config_present() {
        // Spawned agents must have exactly one MCP server (cairn). Strict mode
        // prevents Claude Code from layering in native global/project servers.
        let args = build_claude_args(&base_config());
        assert!(args.contains(&"--strict-mcp-config".to_string()));
    }

    #[test]
    fn test_skip_permissions() {
        let config = ClaudeArgsConfig {
            skip_permissions: true,
            ..base_config()
        };
        let args = build_claude_args(&config);
        assert!(args.contains(&"--dangerously-skip-permissions".to_string()));
    }

    #[test]
    fn test_model_flag() {
        let config = ClaudeArgsConfig {
            model: Some(Model::OPUS.to_string()),
            ..base_config()
        };
        let args = build_claude_args(&config);
        assert!(args.contains(&"--model".to_string()));
        assert!(args.contains(&"opus[1m]".to_string()));
    }

    #[test]
    fn test_effort() {
        let config = ClaudeArgsConfig {
            effort: Some("high".to_string()),
            ..base_config()
        };
        let args = build_claude_args(&config);
        let idx = args
            .iter()
            .position(|x| x == "--effort")
            .expect("--effort flag missing");
        assert_eq!(args[idx + 1], "high");
    }

    #[test]
    fn test_effort_absent_by_default() {
        let args = build_claude_args(&base_config());
        assert!(!args.contains(&"--effort".to_string()));
        // The removed --max-thinking-tokens flag must never be emitted.
        assert!(!args.contains(&"--max-thinking-tokens".to_string()));
    }

    #[test]
    fn test_bidirectional_mode() {
        let config = ClaudeArgsConfig {
            bidirectional: true,
            ..base_config()
        };
        let args = build_claude_args(&config);
        assert!(args.contains(&"--input-format".to_string()));
        assert!(!args.contains(&"--".to_string()));
    }

    /// Print mode reads its prompt from stdin; nothing follows the flags.
    #[test]
    fn print_mode_puts_no_prompt_in_the_arguments() {
        let args = build_claude_args(&base_config());
        assert!(!args.contains(&"--input-format".to_string()));
        assert!(!args.contains(&"--".to_string()));
        assert_eq!(
            args.last().map(String::as_str),
            Some("--include-partial-messages")
        );
    }

    /// Why a prompt edit does not need a fresh session on Claude (CAIRN-4618).
    ///
    /// The system prompt is not fixed at session creation: the spawn reassembles
    /// the whole stack and hands it over as a file on every start, and `--resume`
    /// carries it exactly as a new session does. An edited agent prompt therefore
    /// takes effect on the existing conversation's next turn, so replacing that
    /// conversation to deliver it discards context for nothing.
    #[test]
    fn a_resumed_session_still_receives_the_assembled_system_prompt() {
        let mut config = base_config();
        config.session_start = SessionStart::Resume {
            session_id: "cairn-uuid".to_string(),
            backend_id: "session-abc".to_string(),
        };
        config.system_prompt_file = Some(std::path::PathBuf::from("/tmp/run/system-prompt.md"));
        let resumed = build_claude_args(&config);

        assert!(resumed.contains(&"--resume".to_string()));
        assert_eq!(
            flag_value(&resumed, "--system-prompt-file"),
            Some("/tmp/run/system-prompt.md"),
            "a resumed session was spawned without the current system prompt"
        );

        // And it is the same delivery a fresh session gets, so the two cannot
        // drift into one carrying the edit and the other not.
        let mut fresh = config.clone();
        fresh.session_start = SessionStart::New {
            session_id: "cairn-uuid".to_string(),
        };
        assert_eq!(
            flag_value(&build_claude_args(&fresh), "--system-prompt-file"),
            flag_value(&resumed, "--system-prompt-file")
        );
    }

    #[test]
    fn test_resume_excludes_session_id() {
        let config = ClaudeArgsConfig {
            session_start: SessionStart::Resume {
                session_id: "cairn-uuid".to_string(),
                backend_id: "backend-uuid".to_string(),
            },
            ..base_config()
        };
        let args = build_claude_args(&config);
        assert!(args.contains(&"--resume".to_string()));
        assert!(args.contains(&"backend-uuid".to_string()));
        assert!(!args.contains(&"--session-id".to_string()));
    }

    #[test]
    fn test_new_session_uses_session_id() {
        let config = ClaudeArgsConfig {
            session_start: SessionStart::New {
                session_id: "cairn-uuid".to_string(),
            },
            ..base_config()
        };
        let args = build_claude_args(&config);
        assert!(args.contains(&"--session-id".to_string()));
        assert!(args.contains(&"cairn-uuid".to_string()));
        assert!(!args.contains(&"--resume".to_string()));
    }

    /// A rewind continues the same Claude session from the recorded
    /// assistant event, and never forks or mints a new session id. An
    /// ordinary resume never carries the anchor.
    #[test]
    fn a_rewind_resumes_the_same_session_at_its_anchor() {
        use crate::interface::rewind::{
            select_rewind, BoundCheckpoint, BoundaryEvidence, DeliveryPosition, ExchangeOutcome,
            LiveConversation, ProviderCheckpoint, ProviderPin, RewindProvider, RewindSelection,
        };
        let pin = ProviderPin::built(RewindProvider::Claude).expect("Claude has a pin");
        let RewindSelection::Native(rewind) = select_rewind(
            Some(&BoundCheckpoint {
                delivery_id: "delivery-b".to_string(),
                checkpoint: ProviderCheckpoint::Claude {
                    pin: pin.clone(),
                    conversation_id: "claude-session".to_string(),
                    retained_assistant_uuid: "assistant-a".to_string(),
                },
            }),
            &BoundaryEvidence {
                delivery_id: "delivery-b".to_string(),
                position: DeliveryPosition::TurnOpening,
                preceding_exchange: ExchangeOutcome::Completed,
                excluded_exchange: ExchangeOutcome::Completed,
                tool_free: true,
                source_complete: true,
            },
            &LiveConversation {
                provider: RewindProvider::Claude,
                conversation_id: Some("claude-session".to_string()),
                pin: Some(pin),
            },
        ) else {
            panic!("a verified boundary selects native rewind");
        };
        let args = build_claude_args(&ClaudeArgsConfig {
            session_start: SessionStart::Rewind {
                session_id: "cairn-replacement".to_string(),
                rewind,
            },
            ..base_config()
        });
        assert_eq!(flag_value(&args, RESUME_FLAG), Some("claude-session"));
        assert_eq!(flag_value(&args, RESUME_AT_FLAG), Some("assistant-a"));
        assert!(!args.contains(&SESSION_ID_FLAG.to_string()));
        assert!(!args.contains(&"--fork-session".to_string()));

        let resumed = build_claude_args(&ClaudeArgsConfig {
            session_start: SessionStart::Resume {
                session_id: "cairn-uuid".to_string(),
                backend_id: "claude-session".to_string(),
            },
            ..base_config()
        });
        assert!(!resumed.contains(&RESUME_AT_FLAG.to_string()));
    }

    #[test]
    fn test_system_prompt_file_absent_by_default() {
        let args = build_claude_args(&base_config());
        assert!(!args.contains(&"--system-prompt-file".to_string()));
    }

    #[test]
    fn test_fork_session_includes_resume_and_new_session() {
        let config = ClaudeArgsConfig {
            session_start: SessionStart::Fork {
                session_id: "cairn-child".to_string(),
                source_backend_id: "claude-parent".to_string(),
            },
            ..base_config()
        };
        let args = build_claude_args(&config);
        assert!(args.contains(&"--resume".to_string()));
        assert!(args.contains(&"claude-parent".to_string()));
        assert!(args.contains(&"--session-id".to_string()));
        assert!(args.contains(&"cairn-child".to_string()));
        assert!(args.contains(&"--fork-session".to_string()));
    }
}
