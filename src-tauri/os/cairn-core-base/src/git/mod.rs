pub mod branch;
pub mod commit_report;
pub mod diff;
pub mod file_targets;
pub mod object_read;
pub mod overlay;
pub mod worktree_vcs;

pub use cairn_vcs::git::{current_branch, current_commit, has_remote};

#[derive(Debug, Clone)]
pub struct CommitResult {
    pub sha: String,
    pub pr_number: Option<i32>,
    pub amend_note: Option<String>,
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

pub const PUBLISH_ACTION_REMEDY: &str = "To publish now without another commit, patch \
     your PR artifact with action:\"publish\"; its reply names what blocks publication if it \
     still cannot.";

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
        // WHY: Without --exit-code, ls-remote returns success with empty output for an absent ref.
        return Err(format!("git ls-remote failed: {}", output.stderr.trim()));
    }
    Ok(output
        .stdout
        .lines()
        .find_map(|line| line.split_whitespace().next())
        .map(str::to_string))
}

pub fn live_origin_branch_exists(
    git: &dyn crate::services::GitClient,
    repo: &std::path::Path,
    branch: &str,
) -> Result<bool, String> {
    origin_branch_tip(git, repo, branch).map(|tip| tip.is_some())
}
