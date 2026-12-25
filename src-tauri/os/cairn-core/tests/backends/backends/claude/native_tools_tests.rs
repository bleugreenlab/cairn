use cairn_core::internal::backends::claude::*;
use cairn_core::internal::backends::AgentBackend;
use cairn_models::interface::session::SessionStart;
use cairn_models::session::claude::args::{build_claude_args, ClaudeArgsConfig};

#[test]
fn claudes_native_tools_claim_holds_for_every_launch_shape_the_builder_takes() {
    assert!(ClaudeBackend.native_tools_removed().is_ok());
    let starts = [
        SessionStart::New {
            session_id: "s".into(),
        },
        SessionStart::Resume {
            session_id: "s".into(),
            backend_id: "b".into(),
        },
        SessionStart::Fork {
            session_id: "s".into(),
            source_backend_id: "b".into(),
        },
    ];
    for start in starts {
        for flags in 0u8..8 {
            let bit = |n: u8| flags & (1 << n) != 0;
            let config = ClaudeArgsConfig {
                mcp_config: "{}".into(),
                skip_permissions: bit(0),
                model: Some("opus".into()),
                session_start: start.clone(),
                effort: Some("high".into()),
                system_prompt_file: None,
                settings_path: None,
                bidirectional: bit(1),
                json_schema: None,
                tool_free: bit(2),
            };
            let args = build_claude_args(&config);
            let at: Vec<usize> = args
                .iter()
                .enumerate()
                .filter(|(_, arg)| *arg == "--tools")
                .map(|(index, _)| index)
                .collect();
            assert_eq!(at.len(), 1, "{start:?} flags {flags}: {args:?}");
            assert_eq!(
                args.get(at[0] + 1).map(String::as_str),
                Some(""),
                "{start:?} flags {flags}: {args:?}"
            );
        }
    }
}
