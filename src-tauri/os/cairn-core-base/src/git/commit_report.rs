//! Commit markers shared by the run report and archival parser.

pub const COMMITTED_MARKER: &str = "\u{2713} Committed changes (";
pub const COMMITTED_DESPITE_FAILURE_MARKER: &str = "\u{26a0}\u{fe0f} Committed changes (";

/// The sha a run's commit barrier reported (`✓ Committed changes (<sha>)`, or
/// its `⚠️` form when an item failed).
///
/// The barrier line follows the batch's command output, which can itself
/// contain either marker (a grep over this very code, say), so the last
/// occurrence of any marker wins and only a hex sha is accepted.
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
