pub const RUN_LESS_HOST_READ_REFUSAL: &str =
    "Refused: this request speaks for no run, so it reads \
     cairn:// resources only, and none that reach outside Cairn (a web search, an MCP server). \
     Read host files directly from your own process.";

pub fn target_refusal(request: &super::types::McpCallbackRequest, target: &str) -> Option<String> {
    super::api_client::read_target_refusal(request, target).or_else(|| {
        (request.speaks_for_no_run() && !is_run_less_readable(target))
            .then(|| RUN_LESS_HOST_READ_REFUSAL.to_string())
    })
}

pub fn is_run_less_readable(target: &str) -> bool {
    let base = target.split('?').next().unwrap_or(target);
    is_cairn_resource_target(target)
        && base != "cairn://search/web"
        && !base.starts_with("cairn://mcp/")
}

pub fn is_cairn_resource_target(target: &str) -> bool {
    target.starts_with("cairn://")
        || cairn_core_base::resource_support::home::is_home_relative_target(target)
}
