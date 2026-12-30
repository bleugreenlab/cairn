use super::*;

fn init_git_repo(path: &Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn git_status(path: &Path) -> String {
    let out = crate::env::git()
        .args(["status", "--porcelain"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn git_head_subject(path: &Path) -> String {
    let out = crate::env::git()
        .args(["log", "-1", "--pretty=%s"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[cfg(unix)]
#[test]
fn commit_config_paths_handles_symlinked_checkout_and_preserves_leaf_identity() {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    init_git_repo(&repo);
    let alias = temp.path().join("alias");
    symlink(&repo, &alias).unwrap();
    let outside = temp.path().join("outside");
    std::fs::write(&outside, "outside the repository").unwrap();
    let file = alias.join("settings.yaml");
    let link = alias.join("instructions.md");
    std::fs::write(&file, "before").unwrap();
    symlink(&outside, &link).unwrap();

    let paths = [file.clone(), link.clone()];
    assert_eq!(commit_config_paths(&paths, "seed through alias").len(), 1);
    assert!(git_status(&repo).is_empty());
    let tree = crate::env::git()
        .args(["ls-tree", "HEAD", "instructions.md"])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(tree.status.success());
    assert!(String::from_utf8_lossy(&tree.stdout).starts_with("120000"));

    std::fs::remove_file(&file).unwrap();
    std::fs::remove_file(&link).unwrap();
    symlink("another-target", &link).unwrap();
    assert_eq!(
        commit_config_paths(&paths, "delete and retarget through alias").len(),
        1
    );
    assert!(git_status(&repo).is_empty());
    assert_eq!(
        std::fs::read_to_string(outside).unwrap(),
        "outside the repository"
    );
}

#[test]
fn commit_config_paths_stages_only_touched_path() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path();
    init_git_repo(repo);
    std::fs::create_dir_all(repo.join("agents")).unwrap();
    std::fs::write(repo.join("agents").join("planner.md"), "agent").unwrap();
    std::fs::write(repo.join("staged.txt"), "staged").unwrap();
    assert!(crate::env::git()
        .args(["add", "--", "staged.txt"])
        .current_dir(repo)
        .status()
        .unwrap()
        .success());
    std::fs::write(repo.join("untracked.txt"), "dirty").unwrap();

    let shas = commit_config_paths(
        &[repo.join("agents").join("planner.md")],
        "cairn: update agent planner",
    );
    assert_eq!(shas.len(), 1, "expected exactly one commit");
    assert_eq!(git_head_subject(repo), "cairn: update agent planner");

    let status = git_status(repo);
    assert!(
        status.contains("A  staged.txt"),
        "pre-staged user work should stay staged: {status:?}"
    );
    assert!(
        status.contains("?? untracked.txt"),
        "untracked user work should stay untracked: {status:?}"
    );
    let committed_files = crate::env::git()
        .args(["show", "--pretty=", "--name-only", "HEAD"])
        .current_dir(repo)
        .output()
        .unwrap();
    let committed = String::from_utf8_lossy(&committed_files.stdout);
    assert!(
        !committed.contains("staged.txt") && !committed.contains("untracked.txt"),
        "only the named path belongs in the commit: {committed:?}"
    );
    assert!(
        !status.contains("planner.md"),
        "planner.md should have been committed: {status:?}"
    );
}

#[test]
fn commit_config_paths_commits_each_repo_once() {
    let temp = tempfile::tempdir().unwrap();
    let repo_a = temp.path().join("a");
    let repo_b = temp.path().join("b");
    std::fs::create_dir_all(repo_a.join("agents")).unwrap();
    std::fs::create_dir_all(repo_b.join("routes")).unwrap();
    init_git_repo(&repo_a);
    init_git_repo(&repo_b);
    let a_file = repo_a.join("agents").join("planner.md");
    let b_file = repo_b.join("routes").join("ping.yaml");
    std::fs::write(&a_file, "agent").unwrap();
    std::fs::write(&b_file, "route").unwrap();

    let shas = commit_config_paths(&[a_file, b_file], "cairn: bulk");
    assert_eq!(shas.len(), 2, "each repo should get its own commit");
    assert_eq!(git_head_subject(&repo_a), "cairn: bulk");
    assert_eq!(git_head_subject(&repo_b), "cairn: bulk");
}

fn init_bare_origin(path: &Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "--bare", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn set_origin(repo: &Path, origin: &Path) {
    assert!(crate::env::git()
        .args(["remote", "add", "origin"])
        .arg(origin)
        .current_dir(repo)
        .status()
        .unwrap()
        .success());
}

fn git_rev(repo: &Path, rev: &str) -> String {
    let out = crate::env::git()
        .args(["rev-parse", rev])
        .current_dir(repo)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn current_branch(repo: &Path) -> String {
    let out = crate::env::git()
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .current_dir(repo)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn repo_with_bare_origin(tmp: &Path) -> (PathBuf, PathBuf) {
    let origin = tmp.join("origin.git");
    std::fs::create_dir_all(&origin).unwrap();
    init_bare_origin(&origin);
    let repo = tmp.join("ws");
    std::fs::create_dir_all(&repo).unwrap();
    init_git_repo(&repo);
    set_origin(&repo, &origin);
    (repo, origin)
}

#[test]
fn push_workspace_repo_best_effort_never_force_pushes() {
    let temp = tempfile::tempdir().unwrap();
    let (repo, origin) = repo_with_bare_origin(temp.path());

    std::fs::write(repo.join("settings.yaml"), "a: 1\n").unwrap();
    commit_config_paths(&[repo.join("settings.yaml")], "cairn: c1");
    let c1 = git_rev(&repo, "HEAD");
    push_workspace_repo_best_effort(&repo);

    std::fs::write(repo.join("settings.yaml"), "a: 2\n").unwrap();
    commit_config_paths(&[repo.join("settings.yaml")], "cairn: c2");
    push_workspace_repo_best_effort(&repo);

    let branch = current_branch(&repo);
    let origin_tip = git_rev(&origin, &format!("refs/heads/{branch}"));
    assert_eq!(
        origin_tip,
        git_rev(&repo, "HEAD"),
        "origin at c2 before rewind"
    );

    assert!(crate::env::git()
        .args(["reset", "--hard"])
        .arg(&c1)
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());

    push_workspace_repo_best_effort(&repo);

    assert_eq!(
        git_rev(&origin, &format!("refs/heads/{branch}")),
        origin_tip,
        "origin tip must be unchanged; best-effort push must never force"
    );
}
