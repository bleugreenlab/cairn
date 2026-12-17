use cairn_models::wire::claude_stream::init::builtin_tools;
use cairn_models::wire::claude_stream::Init;

pub use cairn_models::wire::claude_stream::init::CORE_VERBS;

pub const TOOL_SURFACE_LOG_TARGET: &str = "cairn::claude_tool_surface";

pub fn report_declared_surface(run_id: &str, init: &Init) -> Vec<String> {
    let violations: Vec<String> = builtin_tools(init)
        .into_iter()
        .map(str::to_string)
        .collect();
    if !violations.is_empty() {
        log::error!(
            target: TOOL_SURFACE_LOG_TARGET,
            "Run {run_id}: the Claude CLI declared {} tool(s) outside Cairn's MCP surface: {}. \
             Every launch passes `--tools \"\"`, so the CLI broke that contract.",
            violations.len(),
            violations.join(", "),
        );
    }
    violations
}
