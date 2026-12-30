use std::path::{Path, PathBuf};

fn git_commit_paths_with_identity(
    repo_root: &Path,
    msg: &str,
    paths: &[PathBuf],
) -> Option<String> {
    let mut command = cairn_platform::env::git();
    command.args([
        "-c",
        "user.name=Cairn",
        "-c",
        "user.email=cairn@local.invalid",
        "commit",
        "--only",
        "-m",
        msg,
        "--",
    ]);
    command.args(paths);
    match command.current_dir(repo_root).output() {
        Ok(out) if out.status.success() => {}
        Ok(out) => {
            let combined = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            if !combined.contains("nothing to commit") {
                log::warn!(
                    "Failed to commit scoped config paths in {:?}: {}",
                    repo_root,
                    combined.trim()
                );
            }
            return None;
        }
        Err(error) => {
            log::warn!(
                "Failed to commit scoped config paths in {:?}: {error}",
                repo_root
            );
            return None;
        }
    }
    let head = cairn_platform::env::git()
        .args(["rev-parse", "HEAD"])
        .current_dir(repo_root)
        .output()
        .ok()?;
    head.status
        .success()
        .then(|| String::from_utf8_lossy(&head.stdout).trim().to_string())
}

pub fn ensure_project_config_write_allowed(project_path: Option<&Path>) -> Result<(), String> {
    if let Some(path) = project_path {
        // WHY: a missing git binary must not make a versioned checkout look
        // unversioned; worktrees carry a .git file.
        let has_git_marker = path.ancestors().any(|parent| parent.join(".git").exists());
        if has_git_marker || git_work_tree_root(path).is_some() {
            return Err(
                "Project definitions and .cairn/config.yaml must arrive through a reviewed branch, not a direct Settings save. Create a child issue with its own branch and edit the project's .cairn/ files there, or save a library definition in the workspace layer instead. No project files were changed."
                    .to_string(),
            );
        }
    }
    Ok(())
}

// WHY: only the parent is canonicalized: a deleted leaf has no canonical form and
// a symlink leaf is the git entry, so index capture and commit share one spelling.
pub(crate) fn git_relative_path(path: &Path, root: &Path) -> Option<PathBuf> {
    let parent = path.parent()?.canonicalize().ok()?;
    let resolved = parent.join(path.file_name()?);
    resolved.strip_prefix(root).ok().map(Path::to_path_buf)
}

pub fn commit_config_paths(paths: &[PathBuf], msg: &str) -> Vec<(PathBuf, String)> {
    use std::collections::BTreeMap;

    // WHY: `commit --only` with intent-to-add keeps the user's pre-staged work
    // out of the app-authored commit.
    let mut repos: BTreeMap<PathBuf, Vec<PathBuf>> = BTreeMap::new();
    for path in paths {
        let Some(parent) = path.parent() else {
            continue;
        };
        if !parent.exists() {
            continue;
        }
        let Some(root) = git_work_tree_root(parent) else {
            continue;
        };
        let Some(relative) = git_relative_path(path, &root) else {
            continue;
        };
        let tracked = cairn_platform::env::git()
            .args(["ls-files", "--error-unmatch", "--"])
            .arg(&relative)
            .current_dir(&root)
            .output()
            .is_ok_and(|output| output.status.success());
        if !tracked && path.exists() {
            let staged = cairn_platform::env::git()
                .args(["add", "--intent-to-add", "--"])
                .arg(&relative)
                .current_dir(&root)
                .output();
            if !staged.is_ok_and(|output| output.status.success()) {
                log::warn!("Failed to mark new config path {:?} intent-to-add", path);
                continue;
            }
        }
        repos.entry(root).or_default().push(relative);
    }

    let mut commits = Vec::new();
    for (root, paths) in repos {
        if let Some(sha) = git_commit_paths_with_identity(&root, msg, &paths) {
            commits.push((root, sha));
        }
    }
    commits
}

pub fn commit_and_maybe_push(paths: &[PathBuf], msg: &str, push_root: Option<&Path>) {
    let commits = commit_config_paths(paths, msg);
    if commits.is_empty() {
        return;
    }
    let Some(push_root) = push_root else {
        return;
    };
    let Some(canonical) = git_work_tree_root(push_root) else {
        return;
    };
    if commits.iter().any(|(root, _)| *root == canonical) {
        std::thread::spawn(move || push_workspace_repo_best_effort(&canonical));
    }
}

pub fn push_workspace_repo_best_effort(repo_root: &Path) {
    // WHY: concurrent pushes to one ref collide on the remote's ref lock and
    // the loser is dropped, which can leave origin behind with nothing to retry.
    static PUSH_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _serial = PUSH_SERIAL.lock().unwrap_or_else(|e| e.into_inner());

    match cairn_platform::env::git()
        .args(["remote", "get-url", "origin"])
        .current_dir(repo_root)
        .output()
    {
        Ok(out) if out.status.success() => {
            if String::from_utf8_lossy(&out.stdout).trim().is_empty() {
                return;
            }
        }
        _ => return,
    }

    let branch = match cairn_platform::env::git()
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .current_dir(repo_root)
        .output()
    {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).trim().to_string(),
        _ => return,
    };
    if branch.is_empty() || branch == "HEAD" {
        return;
    }

    match cairn_platform::env::git()
        .args(["push", "origin", &branch])
        .current_dir(repo_root)
        .output()
    {
        Ok(out) if out.status.success() => {}
        Ok(out) => log::warn!(
            "Best-effort push of workspace config to origin/{branch} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ),
        Err(e) => log::warn!("Best-effort push of workspace config failed: {e}"),
    }
}

pub fn git_work_tree_root(dir: &Path) -> Option<PathBuf> {
    let out = cairn_platform::env::git()
        .args(["rev-parse", "--show-toplevel"])
        .current_dir(dir)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let root = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!root.is_empty()).then(|| PathBuf::from(root))
}

#[derive(Debug, Clone)]
pub enum ConfigResult<T> {
    Ok(T),
    Err { path: PathBuf, error: String },
}

pub fn id_from_path(path: &std::path::Path) -> Option<String> {
    path.file_stem()
        .and_then(|s| s.to_str())
        .map(|s| s.to_string())
}

#[cfg(test)]
#[path = "files_tests.rs"]
mod tests;
