//! MCP request handlers organized by domain.
//!
//! Framework-agnostic handler logic. Both Tauri and cairn-server dispatch to these.

pub mod authority;
pub(crate) mod branch;
pub mod bug_report;
pub mod comments_artifacts;
pub(crate) mod durable_images;
pub(crate) mod durable_suspend;
pub mod executions;
pub mod fence;
pub mod fetch_web;
pub mod host_wait_successor;
pub mod issue_resources;
pub mod issues;
pub(crate) mod mcp_continuation;
pub mod mcp_resources;
pub mod messages;
pub(crate) mod owned_wait;
pub mod pdf;
pub mod permission;
pub mod planning;
pub mod read;
pub mod repl;
pub mod resources;
pub mod run;
pub(crate) mod run_context;
pub mod search;
pub(crate) mod search_translate;
pub mod search_web;
pub mod skills_resources;
pub mod slug;
pub(crate) mod target;
pub mod terminal;
pub(crate) mod terminal_ref;
pub(crate) mod tool_use_correlation;
pub mod watch;
pub mod web;
pub mod workflows;
pub mod write;

/// Authenticated identity and project coordinate for one agent run.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RunContext {
    pub run_id: String,
    pub job_id: String,
    pub exec_seq: Option<i32>, // Monotonic execution sequence number (for URIs)
    pub issue_id: Option<String>, // Null for project-level runs
    pub issue_number: Option<i32>, // Issue number for building issue keys (e.g., 123 for CAIRN-123)
    pub thread_id: Option<String>, // Authoritative owner for thread-session runs
    pub project_id: String,
    pub project_key: String,
    pub job_name: Option<String>, // Human-readable job name from execution snapshot (e.g., "builder-1")
    pub agent_config_id: Option<String>, // "workflow" identifies harness-backed workflow runs
}

impl RunContext {
    /// Get the issue key (e.g., "CAIRN-123") or None for project-level runs
    #[allow(dead_code)]
    pub fn issue_key(&self) -> Option<String> {
        self.issue_number
            .map(|num| format!("{}/{}", self.project_key, num))
    }
}

/// Minimal project context for external tools (no active run required)
#[derive(Debug)]
pub struct ProjectContext {
    project_id: String,
    project_key: String,
}

fn parse_payload<T>(request: &crate::mcp::types::McpCallbackRequest) -> Result<T, String>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(request.payload.clone()).map_err(|e| format!("Invalid payload: {e}"))
}

/// Normalize a command for matching: read through a whole-line shell launcher
/// ([`cairn_common::shell_words::command_for_classification`]), then collapse whitespace.
pub(crate) fn normalize_command(cmd: &str) -> String {
    cairn_common::shell_words::command_for_classification(cmd)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// The agent-facing report for a commit that landed on the branch but did not
/// finish publishing.
///
/// One message for both commit verbs, because a `run` carrying a `commit_msg` and
/// a file-touching `write` climb the same publication ladder, so an agent hitting
/// this needs the same answer from either. They used to disagree: `write` said not
/// to re-send, while `run` said to "retry a batch carrying the same commit_msg to
/// republish" — which does not work, and which the `git-workflow` skill inherited
/// and taught.
///
/// A retry is wrong for two independent reasons. The commit is already on the
/// branch, so a re-run that reproduces the same content has no working-tree delta
/// to seal and therefore no publication path at all; and a byte-identical `write`
/// redelivery is answered from the replay ledger with this same finalized failure
/// (see [`write::replay`]). What does publish it is *any* later successful commit,
/// because publication moves the branch ref to the branch's current head, which
/// already contains this commit. So the recovery is to carry on rather than to
/// manufacture another commit, and a publication that keeps failing is a defect to
/// surface rather than to out-wait.
///
/// The failure is deliberately not attributed to one rung. `sealed locally;
/// unpublished` covers the jj-to-git export and the origin push alike, so the ref
/// outside the store may already be correct while only origin is stale.
pub(crate) fn unpublished_commit_message(sha: &str, error: &str) -> String {
    format!(
        "Commit {sha} was sealed locally but remains unpublished: {error}. The commit is on your \
         branch in Cairn's store; what did not complete is a later rung of publication — the \
         branch ref outside the store, the push to origin, or both — so a reviewer, a \
         coordinator, a child branch cut from yours, or a `git rev-parse` may still see the \
         previous tip. Do not re-send this call; it already applied. Your next successful commit \
         publishes the branch at its current head and carries this commit with it. \
         {PUBLISH_ACTION_REMEDY} If publication keeps failing, surface it rather than making \
         another commit to force it."
    )
}

/// The lever for publishing a branch whose open pull request shows an older
/// head, shared by every surface that reports a failed publication.
pub(crate) const PUBLISH_ACTION_REMEDY: &str = "To publish now without another commit, patch \
     your PR artifact with action:\"publish\"; its reply names what blocks publication if it \
     still cannot.";

#[cfg(test)]
mod command_normalization_tests {
    use super::normalize_command;

    #[test]
    fn normalize_command_reads_through_only_a_whole_line_launcher() {
        assert_eq!(
            normalize_command("bash -lc 'git status --short'"),
            normalize_command("git status --short")
        );
        let chained = "bash -c 'echo a' && echo 'b   c'";
        assert_eq!(
            normalize_command(chained),
            chained.split_whitespace().collect::<Vec<_>>().join(" ")
        );
    }
}
