pub const COMMITTED_MARKER: &str = "\u{2713} Committed changes (";
pub const COMMITTED_DESPITE_FAILURE_MARKER: &str = "\u{26a0}\u{fe0f} Committed changes (";

// WHY: The barrier follows command output, which can itself contain a commit marker.
pub fn run_commit_sha(tool_result: &str) -> Option<String> {
    let start = [COMMITTED_MARKER, COMMITTED_DESPITE_FAILURE_MARKER]
        .iter()
        .filter_map(|marker| tool_result.rfind(marker).map(|at| at + marker.len()))
        .max()?;
    let rest = &tool_result[start..];
    let sha = &rest[..rest.find(')')?];
    let is_sha = (7..=64).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit());
    is_sha.then(|| sha.to_string())
}
