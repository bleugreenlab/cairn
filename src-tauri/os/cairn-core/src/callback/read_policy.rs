//! Determine which reads may run without a caller run.

/// What a request that speaks for no run is told when it names a host file, a
/// web target, or a resource whose read leaves Cairn. Such a read would be served
/// by the runner's own process, past every fence, for whoever holds a credential
/// that proves nothing about them.
pub const RUN_LESS_HOST_READ_REFUSAL: &str =
    "Refused: this request speaks for no run, so it reads \
     cairn:// resources only, and none that reach outside Cairn (a web search, an MCP server). \
     Read host files directly from your own process.";

/// Whether a request that speaks for no run may read `target`: a `cairn://`
/// resource that the runner answers from its own state. A web search spends the
/// provider's budget, and reading an MCP server connects to it, starting its
/// process when it is a stdio one.
pub fn is_run_less_readable(target: &str) -> bool {
    let base = target.split('?').next().unwrap_or(target);
    is_cairn_resource_target(target)
        && base != "cairn://search/web"
        && !base.starts_with("cairn://mcp/")
}

/// A canonical `cairn://` target, or a deictic `cairn:~` / `cairn:@` one. The
/// deictic half is the resolver's own predicate, so the read path admits exactly
/// the shorthands the resolver can expand.
pub fn is_cairn_resource_target(target: &str) -> bool {
    target.starts_with("cairn://") || crate::resource_support::home::is_home_relative_target(target)
}

#[cfg(test)]
mod run_less_read_tests {
    use super::is_run_less_readable;

    #[test]
    fn a_run_less_read_stays_inside_cairn() {
        for target in ["cairn://help", "cairn://mcp", "cairn:@/issues"] {
            assert!(is_run_less_readable(target), "{target}");
        }
        for target in [
            "file:/etc/passwd",
            "cairn://search/web?q=anything",
            "cairn://mcp/turso",
        ] {
            assert!(!is_run_less_readable(target), "{target}");
        }
    }
}
