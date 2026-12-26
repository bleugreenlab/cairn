use crate::interface::session::SessionStart;
use crate::wire::claude_stream::init::CORE_VERBS;
use cairn_domain::Model;
use std::path::PathBuf;

pub const SESSION_ID_FLAG: &str = "--session-id";

pub const RESUME_FLAG: &str = "--resume";

// WHY: absent from the CLI's help; its behaviour was measured on the pinned release.
pub const RESUME_AT_FLAG: &str = "--resume-session-at";

const SWITCH_MODELS_ON_FLAG: &str = "switchModelsOnFlag";

pub fn launch_settings(base: serde_json::Map<String, serde_json::Value>) -> String {
    let mut settings = base;
    settings.insert(SWITCH_MODELS_ON_FLAG.to_string(), false.into());
    serde_json::Value::Object(settings).to_string()
}

#[derive(Debug, Clone)]
pub struct ClaudeArgsConfig {
    pub mcp_config: String,
    pub skip_permissions: bool,
    pub model: Option<String>,
    pub session_start: SessionStart,
    pub effort: Option<String>,
    pub system_prompt_file: Option<PathBuf>,
    pub settings_path: Option<PathBuf>,
    pub bidirectional: bool,
    pub json_schema: Option<serde_json::Value>,
    pub tool_free: bool,
}

pub fn build_claude_args(config: &ClaudeArgsConfig) -> Vec<String> {
    let mut args = vec![
        "--output-format".to_string(),
        "stream-json".to_string(),
        "--mcp-config".to_string(),
        config.mcp_config.clone(),
        "--strict-mcp-config".to_string(),
        "--setting-sources".to_string(),
        "user".to_string(),
    ];

    if config.bidirectional {
        args.push("--input-format".to_string());
        args.push("stream-json".to_string());
    }

    if let Some(ref effort) = config.effort {
        args.push("--effort".to_string());
        args.push(effort.clone());
    }

    if let Some(ref model) = config.model {
        args.push("--model".to_string());
        // WHY: bare opus is 200k on CLI 2.1.220 and 1M from 2.1.302; the [1m] suffix gets the
        // 1M window on every CLI Cairn meets.
        let model_str = if model.as_str() == Model::OPUS {
            "opus[1m]".to_string()
        } else {
            model.to_string()
        };
        args.push(model_str);
    }

    if let Some(ref file_path) = config.system_prompt_file {
        args.push("--system-prompt-file".to_string());
        args.push(file_path.to_string_lossy().to_string());
    }

    args.push("--settings".to_string());
    args.push(match &config.settings_path {
        Some(path) => path.to_string_lossy().to_string(),
        None => launch_settings(serde_json::Map::new()),
    });

    if config.skip_permissions {
        args.push("--dangerously-skip-permissions".to_string());
    }

    args.push("--allowedTools".to_string());
    args.push(if config.tool_free {
        String::new()
    } else {
        CORE_VERBS.join(",")
    });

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
        SessionStart::Snapshot {
            session_id,
            source_backend_id,
            through,
        } => {
            args.push(RESUME_FLAG.to_string());
            args.push(source_backend_id.clone());
            if let Some(through) = through {
                args.push(RESUME_AT_FLAG.to_string());
                args.push(through.clone());
            }
            args.push(SESSION_ID_FLAG.to_string());
            args.push(session_id.clone());
            args.push("--fork-session".to_string());
        }
    }

    args.push("--print".to_string());
    args.push("--verbose".to_string());
    if config.tool_free || matches!(config.session_start, SessionStart::Snapshot { .. }) {
        args.push("--no-session-persistence".to_string());
    }
    args.push("--tools".to_string());
    args.push(String::new());

    args.push("--include-partial-messages".to_string());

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

    #[test]
    fn the_allow_list_is_the_fixed_three_verb_floor() {
        let with_mcp = build_claude_args(&base_config());
        assert_eq!(
            flag_value(&with_mcp, "--allowedTools"),
            Some("mcp__cairn__read,mcp__cairn__search,mcp__cairn__write,mcp__cairn__run")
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
        let args = build_claude_args(&base_config());
        let idx = args
            .iter()
            .position(|x| x == "--setting-sources")
            .expect("--setting-sources flag missing");
        assert_eq!(args[idx + 1], "user");
    }

    #[test]
    fn a_launch_without_a_settings_file_still_turns_model_switching_off() {
        let args = build_claude_args(&base_config());
        assert_eq!(
            flag_value(&args, "--settings"),
            Some(r#"{"switchModelsOnFlag":false}"#)
        );
        let args = build_claude_args(&ClaudeArgsConfig {
            settings_path: Some(PathBuf::from("/home/hook-settings.json")),
            ..base_config()
        });
        assert_eq!(
            flag_value(&args, "--settings"),
            Some("/home/hook-settings.json")
        );
        assert_eq!(args.iter().filter(|arg| *arg == "--settings").count(), 1);
    }

    #[test]
    fn launch_settings_keep_the_hooks_and_override_model_switching() {
        let serde_json::Value::Object(base) =
            serde_json::json!({"hooks": {"PostToolUse": []}, "switchModelsOnFlag": true})
        else {
            unreachable!()
        };
        let settings: serde_json::Value = serde_json::from_str(&launch_settings(base)).unwrap();
        assert_eq!(
            settings,
            serde_json::json!({"hooks": {"PostToolUse": []}, "switchModelsOnFlag": false})
        );
    }

    #[test]
    fn test_strict_mcp_config_present() {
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
