//! Runner-owned branch operations and commit objects.

pub mod branch;
pub mod diff;
pub mod file_changes;
pub mod file_targets;
pub mod object_read;
pub mod overlay;
pub mod worktree_vcs;

pub use cairn_vcs::git::{current_branch, current_commit, has_remote};

/// Result from a commit/seal operation.
#[derive(Debug, Clone)]
pub struct CommitResult {
    pub sha: String,
    pub(crate) pr_number: Option<i32>,
    /// Human-readable account of how a `^` amend landed: either the commit it
    /// rewrote in place or why it was converted to a child commit.
    pub(crate) amend_note: Option<String>,
}

impl From<cairn_vcs::SealResult> for CommitResult {
    fn from(seal: cairn_vcs::SealResult) -> Self {
        Self {
            sha: seal.sha,
            pr_number: None,
            amend_note: seal.amend_note,
        }
    }
}

pub fn files_at_commit(
    repository_path: std::path::PathBuf,
    commit_id: String,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    object_read::ObjectReadService::new(repository_path, commit_id, String::new())?
        .files()
        .map_err(|error| error.to_string())
}

pub fn file_at_commit(
    repository_path: std::path::PathBuf,
    commit_id: String,
    path: &str,
) -> Result<Option<Vec<u8>>, String> {
    let service =
        object_read::ObjectReadService::new(repository_path, commit_id, path.to_string())?;
    match service.bytes() {
        Ok(bytes) => Ok(Some(bytes)),
        Err(cairn_codec::objects::ObjectReadError::PathNotFound(_)) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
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
/// (see the callback write replay ledger). What does publish it is *any* later successful commit,
/// because publication moves the branch ref to the branch's current head, which
/// already contains this commit. So the recovery is to carry on rather than to
/// manufacture another commit, and a publication that keeps failing is a defect to
/// surface rather than to out-wait.
///
/// The failure is deliberately not attributed to one rung. `sealed locally;
/// unpublished` covers the jj-to-git export and the origin push alike, so the ref
/// outside the store may already be correct while only origin is stale.
pub fn unpublished_commit_message(sha: &str, error: &str) -> String {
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
pub const PUBLISH_ACTION_REMEDY: &str = "To publish now without another commit, patch \
     your PR artifact with action:\"publish\"; its reply names what blocks publication if it \
     still cannot.";

/// Origin's tip for `branch`, or `None` when origin has no such branch.
///
/// The single canonical answer to "is this branch on the remote, and at what
/// commit": existence is derived from it rather than asked separately, so the
/// two questions cannot drift apart.
pub fn origin_branch_tip(
    git: &dyn crate::services::GitClient,
    repo: &std::path::Path,
    branch: &str,
) -> Result<Option<String>, String> {
    let output = git.run(
        repo,
        vec![
            "ls-remote".to_string(),
            "--heads".to_string(),
            "origin".to_string(),
            format!("refs/heads/{branch}"),
        ],
    )?;
    if !output.success {
        // `ls-remote` without `--exit-code` reports absence as success with empty
        // output, so a failure here is a real failure (no remote configured, no
        // network, no credentials) rather than "the branch is not there".
        return Err(format!("git ls-remote failed: {}", output.stderr.trim()));
    }
    Ok(output
        .stdout
        .lines()
        .find_map(|line| line.split_whitespace().next())
        .map(str::to_string))
}

/// Whether origin carries `branch`. Thin derivation of [`origin_branch_tip`].
pub fn live_origin_branch_exists(
    git: &dyn crate::services::GitClient,
    repo: &std::path::Path,
    branch: &str,
) -> Result<bool, String> {
    origin_branch_tip(git, repo, branch).map(|tip| tip.is_some())
}
