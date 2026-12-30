use std::path::Path;

#[cfg(any(test, feature = "test-utils"))]
use mockall::automock;

#[derive(Debug, Clone)]
pub struct GitOutput {
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
}

// WHY: owned `String` and `Vec` arguments, because `automock` cannot mock these
// methods with borrowed lifetimes.
#[cfg_attr(any(test, feature = "test-utils"), automock)]
pub trait GitClient: Send + Sync {
    fn rev_parse(&self, repo: &Path, args: Vec<String>) -> Result<String, String>;

    fn branch_exists(&self, repo: &Path, branch_name: &str) -> Result<bool, String>;

    fn worktree_list(&self, repo: &Path) -> Result<String, String>;

    fn worktree_add_new_branch(
        &self,
        repo: &Path,
        worktree_path: &Path,
        branch_name: &str,
        base_branch: &str,
    ) -> Result<(), String>;

    fn worktree_add_existing_branch(
        &self,
        repo: &Path,
        worktree_path: &Path,
        branch_name: &str,
    ) -> Result<(), String>;

    fn worktree_remove(&self, repo: &Path, worktree_path: &Path, force: bool)
        -> Result<(), String>;

    fn worktree_prune(&self, repo: &Path) -> Result<(), String>;

    fn push_branch(&self, repo: &Path, branch_name: &str) -> Result<(), String>;

    fn status(&self, repo: &Path) -> Result<String, String>;

    fn remote_get_url(&self, repo: &Path) -> Result<String, String>;

    fn fetch_origin_branch(&self, repo: &Path, branch: &str) -> Result<String, String>;

    fn ls_remote_branches(
        &self,
        repo: &Path,
        remote: &str,
        branches: &[String],
    ) -> Result<std::collections::HashMap<String, String>, String>;

    fn ls_remote_symref(
        &self,
        repo: &Path,
        remote: &str,
        branch: &str,
        timeout: std::time::Duration,
    ) -> Result<RemoteHeads, String>;

    fn clone(&self, remote_url: &str, target_dir: &Path) -> Result<(), String>;

    fn set_remote(&self, repo: &Path, name: &str, url: &str) -> Result<(), String>;

    fn run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String>;

    fn current_branch(&self, repo: &Path) -> Result<String, String>;

    fn pull(&self, repo: &Path, remote: &str, branch: &str) -> Result<(), String>;

    fn delete_branch(&self, repo: &Path, branch_name: &str, force: bool) -> Result<(), String>;

    fn remote_branch_exists(&self, repo: &Path, branch_name: &str) -> Result<bool, String>;

    fn worktree_add_tracking_branch(
        &self,
        repo: &Path,
        worktree_path: &Path,
        branch_name: &str,
    ) -> Result<(), String>;

    fn is_repo(&self, path: &Path) -> Result<bool, String>;

    fn init_repo(&self, path: &Path, initial_branch: &str) -> Result<(), String>;

    fn add_all(&self, repo: &Path) -> Result<(), String>;

    fn commit(&self, repo: &Path, message: &str) -> Result<(), String>;

    fn create_branch_at(&self, repo: &Path, name: &str, start_point: &str) -> Result<(), String>;

    fn root_commit(&self, repo: &Path, rev: &str) -> Result<String, String>;

    fn is_ancestor(&self, repo: &Path, ancestor: &str, descendant: &str) -> Result<bool, String>;

    fn merge_no_edit(&self, repo: &Path, merge_ref: &str) -> Result<GitOutput, String>;

    fn list_unmerged(&self, repo: &Path) -> Result<Vec<String>, String>;

    fn checkout_ours(&self, repo: &Path, paths: Vec<String>) -> Result<(), String>;
}

fn parse_ls_remote_tips(
    stdout: &str,
    branches: &[String],
) -> std::collections::HashMap<String, String> {
    stdout
        .lines()
        .filter_map(|line| {
            let (sha, name) = line.split_once('\t')?;
            let branch = name.trim().strip_prefix("refs/heads/")?;
            (branches.iter().any(|wanted| wanted == branch) && !sha.trim().is_empty())
                .then(|| (branch.to_string(), sha.trim().to_string()))
        })
        .collect()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteHeads {
    pub head_branch: Option<String>,
    pub head_tip: Option<String>,
    pub branch_tip: Option<String>,
}

fn parse_ls_remote_symref(stdout: &str, branch: &str) -> RemoteHeads {
    let mut heads = RemoteHeads::default();
    let wanted = format!("refs/heads/{branch}");
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("ref: ") {
            let Some((target, name)) = rest.split_once('\t') else {
                continue;
            };
            if name.trim() == "HEAD" {
                heads.head_branch = target
                    .trim()
                    .strip_prefix("refs/heads/")
                    .filter(|name| !name.is_empty())
                    .map(str::to_string);
            }
            continue;
        }
        let Some((sha, name)) = line.split_once('\t') else {
            continue;
        };
        let sha = sha.trim();
        if sha.is_empty() {
            continue;
        }
        match name.trim() {
            "HEAD" => heads.head_tip = Some(sha.to_string()),
            name if name == wanted => heads.branch_tip = Some(sha.to_string()),
            _ => {}
        }
    }
    heads
}

pub struct RealGitClient;

impl RealGitClient {
    fn git_command(&self) -> cairn_common::git_command::GitCommand {
        crate::env::git()
    }

    fn run_git(&self, repo: &Path, args: &[String]) -> Result<GitOutput, String> {
        let mut output = self.run_git_raw_stdout(repo, args)?;
        output.stdout = output.stdout.trim().to_string();
        Ok(output)
    }

    fn run_git_raw_stdout(&self, repo: &Path, args: &[String]) -> Result<GitOutput, String> {
        let output = self
            .git_command()
            .args(args)
            .current_dir(repo)
            .output()
            .map_err(|e| format!("Failed to run git: {}", e))?;

        Ok(GitOutput {
            success: output.status.success(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        })
    }

    fn run_git_strs(&self, repo: &Path, args: &[&str]) -> Result<GitOutput, String> {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        self.run_git(repo, &args)
    }
}

impl GitClient for RealGitClient {
    fn clone(&self, remote_url: &str, target_dir: &Path) -> Result<(), String> {
        let parent = target_dir.parent().unwrap_or_else(|| Path::new("."));
        let target = target_dir.to_string_lossy().to_string();
        let output = self.run_git_strs(parent, &["clone", remote_url, &target])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git clone failed: {}", output.stderr))
        }
    }

    fn is_repo(&self, path: &Path) -> Result<bool, String> {
        // WHY: `--show-toplevel`, not `--is-inside-work-tree`. Callers decide here
        // whether to `git init`, and a directory inside an unrelated repository
        // (a dotfiles home) must not read as initialized.
        let output = self.run_git_strs(path, &["rev-parse", "--show-toplevel"])?;
        if !output.success {
            return Ok(false);
        }
        let toplevel = Path::new(output.stdout.trim());
        // WHY: git reports the resolved path, and macOS `/var` is `/private/var`.
        Ok(match (toplevel.canonicalize(), path.canonicalize()) {
            (Ok(reported), Ok(requested)) => reported == requested,
            _ => false,
        })
    }

    fn init_repo(&self, path: &Path, initial_branch: &str) -> Result<(), String> {
        // host-default-branch: HEAD is repointed at initial_branch by the symbolic-ref below.
        let output = self.run_git_strs(path, &["init"])?;
        if !output.success {
            return Err(format!("git init failed: {}", output.stderr));
        }

        let head_ref = format!("refs/heads/{initial_branch}");
        let output = self.run_git_strs(path, &["symbolic-ref", "HEAD", &head_ref])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git symbolic-ref failed: {}", output.stderr))
        }
    }

    fn add_all(&self, repo: &Path) -> Result<(), String> {
        let output = self.run_git_strs(repo, &["add", "-A"])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git add failed: {}", output.stderr))
        }
    }

    fn commit(&self, repo: &Path, message: &str) -> Result<(), String> {
        let output = self.run_git_strs(
            repo,
            &[
                "-c",
                "user.name=Cairn",
                "-c",
                "user.email=cairn@local.invalid",
                "commit",
                "-m",
                message,
            ],
        )?;
        if output.success
            || output.stderr.contains("nothing to commit")
            || output.stdout.contains("nothing to commit")
        {
            Ok(())
        } else {
            Err(format!("git commit failed: {}", output.stderr))
        }
    }

    fn create_branch_at(&self, repo: &Path, name: &str, start_point: &str) -> Result<(), String> {
        let output = self.run_git_strs(repo, &["branch", name, start_point])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git branch failed: {}", output.stderr))
        }
    }

    fn root_commit(&self, repo: &Path, rev: &str) -> Result<String, String> {
        let output = self.run_git_strs(repo, &["rev-list", "--max-parents=0", rev])?;
        if output.success {
            output
                .stdout
                .lines()
                .last()
                .map(|line| line.trim().to_string())
                .filter(|line| !line.is_empty())
                .ok_or_else(|| format!("git rev-list returned no root commit for {rev}"))
        } else {
            Err(format!("git rev-list failed: {}", output.stderr))
        }
    }

    fn is_ancestor(&self, repo: &Path, ancestor: &str, descendant: &str) -> Result<bool, String> {
        let output =
            self.run_git_strs(repo, &["merge-base", "--is-ancestor", ancestor, descendant])?;
        if output.success {
            Ok(true)
        } else if output.stderr.trim().is_empty() {
            Ok(false)
        } else {
            Err(format!("git merge-base failed: {}", output.stderr))
        }
    }

    fn merge_no_edit(&self, repo: &Path, merge_ref: &str) -> Result<GitOutput, String> {
        self.run_git_strs(repo, &["merge", "--no-edit", merge_ref])
    }

    fn list_unmerged(&self, repo: &Path) -> Result<Vec<String>, String> {
        let output = self.run_git_strs(repo, &["diff", "--name-only", "--diff-filter=U"])?;
        if output.success {
            Ok(output
                .stdout
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(ToOwned::to_owned)
                .collect())
        } else {
            Err(format!("git diff unmerged failed: {}", output.stderr))
        }
    }

    fn checkout_ours(&self, repo: &Path, paths: Vec<String>) -> Result<(), String> {
        if paths.is_empty() {
            return Ok(());
        }
        let mut args = vec![
            "checkout".to_string(),
            "--ours".to_string(),
            "--".to_string(),
        ];
        args.extend(paths);
        let output = self.run_git(repo, &args)?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git checkout --ours failed: {}", output.stderr))
        }
    }

    fn rev_parse(&self, repo: &Path, args: Vec<String>) -> Result<String, String> {
        let mut full_args = vec!["rev-parse".to_string()];
        full_args.extend(args);

        let output = self.run_git(repo, &full_args)?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(format!("git rev-parse failed: {}", output.stderr))
        }
    }

    fn branch_exists(&self, repo: &Path, branch_name: &str) -> Result<bool, String> {
        let output = self.run_git_strs(
            repo,
            &[
                "rev-parse",
                "--verify",
                &format!("refs/heads/{}", branch_name),
            ],
        )?;
        Ok(output.success)
    }

    fn worktree_list(&self, repo: &Path) -> Result<String, String> {
        let output = self.run_git_strs(repo, &["worktree", "list", "--porcelain"])?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(format!("git worktree list failed: {}", output.stderr))
        }
    }

    fn worktree_add_new_branch(
        &self,
        repo: &Path,
        worktree_path: &Path,
        branch_name: &str,
        base_branch: &str,
    ) -> Result<(), String> {
        let wt_path = worktree_path.to_string_lossy();
        let output = self.run_git_strs(
            repo,
            &["worktree", "add", "-b", branch_name, &wt_path, base_branch],
        )?;

        if output.success {
            Ok(())
        } else {
            Err(format!("git worktree add failed: {}", output.stderr))
        }
    }

    fn worktree_add_existing_branch(
        &self,
        repo: &Path,
        worktree_path: &Path,
        branch_name: &str,
    ) -> Result<(), String> {
        let wt_path = worktree_path.to_string_lossy();
        let output = self.run_git_strs(repo, &["worktree", "add", &wt_path, branch_name])?;

        if output.success {
            Ok(())
        } else {
            Err(format!("git worktree add failed: {}", output.stderr))
        }
    }

    fn worktree_remove(
        &self,
        repo: &Path,
        worktree_path: &Path,
        force: bool,
    ) -> Result<(), String> {
        let wt_path = worktree_path.to_string_lossy();
        let mut args = vec!["worktree", "remove"];
        if force {
            args.push("--force");
        }
        args.push(&wt_path);

        let output = self.run_git_strs(repo, &args)?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git worktree remove failed: {}", output.stderr))
        }
    }

    fn worktree_prune(&self, repo: &Path) -> Result<(), String> {
        let output = self.run_git_strs(repo, &["worktree", "prune"])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git worktree prune failed: {}", output.stderr))
        }
    }

    fn push_branch(&self, repo: &Path, branch_name: &str) -> Result<(), String> {
        let output = self.run_git_strs(repo, &["push", "-u", "origin", branch_name])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git push failed: {}", output.stderr))
        }
    }

    fn status(&self, repo: &Path) -> Result<String, String> {
        // WHY: plain status takes `index.lock` to refresh its stat cache, which
        // fails a user's concurrent `git commit`.
        let output = self.run_git_raw_stdout(
            repo,
            &[
                "--no-optional-locks".into(),
                "status".into(),
                "--porcelain".into(),
            ],
        )?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(format!("git status failed: {}", output.stderr))
        }
    }

    fn remote_get_url(&self, repo: &Path) -> Result<String, String> {
        let output = self.run_git_strs(repo, &["remote", "get-url", "origin"])?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(format!("git remote get-url failed: {}", output.stderr))
        }
    }

    // WHY: without an empty `--refmap` git also updates `refs/remotes/origin/<branch>`, which every
    // store import reads, before the caller has checked the tip.
    fn fetch_origin_branch(&self, repo: &Path, branch: &str) -> Result<String, String> {
        let fetched = format!("refs/cairn/origin-fetched/{branch}");
        let refspec = format!("+refs/heads/{branch}:{fetched}");
        let output = crate::process::bounded_command_output(
            self.git_command()
                .args(["fetch", "--refmap=", "origin", &refspec])
                .current_dir(repo),
            crate::process::NETWORK_TIMEOUT,
            "git fetch origin",
        )?;
        if !output.status.success() {
            return Err(format!(
                "git fetch origin failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let tip = self.run_git_strs(repo, &["rev-parse", "--verify", &fetched])?;
        if tip.success {
            Ok(tip.stdout.trim().to_string())
        } else {
            Err(format!(
                "git fetch origin left no {fetched}: {}",
                tip.stderr
            ))
        }
    }

    fn ls_remote_branches(
        &self,
        repo: &Path,
        remote: &str,
        branches: &[String],
    ) -> Result<std::collections::HashMap<String, String>, String> {
        if branches.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let refnames: Vec<String> = branches
            .iter()
            .map(|branch| format!("refs/heads/{branch}"))
            .collect();
        let output = crate::process::bounded_command_output(
            self.git_command()
                .arg("ls-remote")
                .arg(remote)
                .args(&refnames)
                .current_dir(repo),
            crate::process::NETWORK_TIMEOUT,
            "git ls-remote",
        )?;
        if !output.status.success() {
            return Err(format!(
                "git ls-remote {remote} {} failed: {}",
                refnames.join(" "),
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(parse_ls_remote_tips(
            &String::from_utf8_lossy(&output.stdout),
            branches,
        ))
    }

    fn ls_remote_symref(
        &self,
        repo: &Path,
        remote: &str,
        branch: &str,
        timeout: std::time::Duration,
    ) -> Result<RemoteHeads, String> {
        let refname = format!("refs/heads/{branch}");
        let output = crate::process::bounded_command_output_reaped(
            self.git_command()
                .args(["ls-remote", "--symref", remote, "HEAD", &refname])
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GIT_ASKPASS", "true")
                .current_dir(repo),
            timeout,
            &format!("git ls-remote {remote}"),
            &|| std::time::Instant::now() + std::time::Duration::from_secs(5),
        )
        .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(format!(
                "git ls-remote {remote} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(parse_ls_remote_symref(
            &String::from_utf8_lossy(&output.stdout),
            branch,
        ))
    }

    fn set_remote(&self, repo: &Path, name: &str, url: &str) -> Result<(), String> {
        let set_output = self.run_git_strs(repo, &["remote", "set-url", name, url])?;
        if set_output.success {
            return Ok(());
        }

        let add_output = self.run_git_strs(repo, &["remote", "add", name, url])?;
        if add_output.success {
            Ok(())
        } else {
            Err(format!(
                "git remote set-url failed: {}; git remote add failed: {}",
                set_output.stderr, add_output.stderr
            ))
        }
    }

    fn run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String> {
        self.run_git(repo, &args)
    }

    fn current_branch(&self, repo: &Path) -> Result<String, String> {
        let output = self.run_git_strs(repo, &["branch", "--show-current"])?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(format!(
                "git branch --show-current failed: {}",
                output.stderr
            ))
        }
    }

    fn pull(&self, repo: &Path, remote: &str, branch: &str) -> Result<(), String> {
        let output = self.run_git_strs(repo, &["pull", remote, branch])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git pull failed: {}", output.stderr))
        }
    }

    fn delete_branch(&self, repo: &Path, branch_name: &str, force: bool) -> Result<(), String> {
        let flag = if force { "-D" } else { "-d" };
        let output = self.run_git_strs(repo, &["branch", flag, branch_name])?;
        if output.success {
            Ok(())
        } else {
            Err(format!("git branch {} failed: {}", flag, output.stderr))
        }
    }

    fn remote_branch_exists(&self, repo: &Path, branch_name: &str) -> Result<bool, String> {
        let output = self.run_git_strs(
            repo,
            &[
                "rev-parse",
                "--verify",
                &format!("refs/remotes/origin/{}", branch_name),
            ],
        )?;
        Ok(output.success)
    }

    fn worktree_add_tracking_branch(
        &self,
        repo: &Path,
        worktree_path: &Path,
        branch_name: &str,
    ) -> Result<(), String> {
        let wt_path = worktree_path.to_string_lossy();
        let remote_ref = format!("origin/{}", branch_name);
        let output = self.run_git_strs(
            repo,
            &[
                "worktree",
                "add",
                "--track",
                "-b",
                branch_name,
                &wt_path,
                &remote_ref,
            ],
        )?;

        if output.success {
            Ok(())
        } else {
            Err(format!(
                "git worktree add --track failed: {}",
                output.stderr
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn real_status_preserves_the_first_unstaged_status_column() {
        let repo = tempfile::tempdir().unwrap();
        let git = RealGitClient;
        git.init_repo(repo.path(), "main").unwrap();
        std::fs::write(repo.path().join("tracked.txt"), "committed\n").unwrap();
        for args in [
            vec!["add", "tracked.txt"],
            vec![
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-qm",
                "initial",
            ],
        ] {
            let output = git
                .run(repo.path(), args.into_iter().map(String::from).collect())
                .unwrap();
            assert!(output.success, "{}", output.stderr);
        }
        assert_eq!(git.status(repo.path()).unwrap(), "");
        std::fs::write(repo.path().join("tracked.txt"), "unstaged\n").unwrap();
        assert_eq!(git.status(repo.path()).unwrap(), " M tracked.txt\n");
    }

    #[test]
    fn git_output_struct_success() {
        let output = GitOutput {
            success: true,
            stdout: "abc123".to_string(),
            stderr: "".to_string(),
        };
        assert!(output.success);
        assert_eq!(output.stdout, "abc123");
        assert_eq!(output.stderr, "");
    }

    #[test]
    fn git_output_struct_failure() {
        let output = GitOutput {
            success: false,
            stdout: "".to_string(),
            stderr: "fatal: not a git repository".to_string(),
        };
        assert!(!output.success);
        assert_eq!(output.stdout, "");
        assert!(output.stderr.contains("not a git repository"));
    }

    #[test]
    fn git_output_clone() {
        let output = GitOutput {
            success: true,
            stdout: "data".to_string(),
            stderr: "".to_string(),
        };
        let cloned = output.clone();
        assert_eq!(cloned.success, output.success);
        assert_eq!(cloned.stdout, output.stdout);
        assert_eq!(cloned.stderr, output.stderr);
    }

    #[test]
    fn ls_remote_tips_match_only_the_exact_refs() {
        let stdout =
            "aaa\trefs/heads/team/main\nbbb\trefs/heads/main\nccc\trefs/heads/agent/p-1-builder-0\n";
        let wanted = ["main".to_string(), "agent/p-1-builder-0".to_string()];
        let tips = parse_ls_remote_tips(stdout, &wanted);
        assert_eq!(tips.len(), 2);
        assert_eq!(tips.get("main").map(String::as_str), Some("bbb"));
        assert_eq!(
            tips.get("agent/p-1-builder-0").map(String::as_str),
            Some("ccc")
        );
        assert!(parse_ls_remote_tips("", &wanted).is_empty());
    }

    #[test]
    fn real_ls_remote_branch_reports_the_remote_tip_without_fetching() {
        let temp = tempfile::tempdir().unwrap();
        let git = RealGitClient;
        let origin = temp.path().join("origin");
        let local = temp.path().join("local");
        std::fs::create_dir_all(&origin).unwrap();
        std::fs::create_dir_all(&local).unwrap();
        git.init_repo(&origin, "main").unwrap();
        std::fs::write(origin.join("f"), "1\n").unwrap();
        git.add_all(&origin).unwrap();
        git.commit(&origin, "one").unwrap();
        git.init_repo(&local, "main").unwrap();
        git.set_remote(&local, "origin", &origin.to_string_lossy())
            .unwrap();

        let tip = git.rev_parse(&origin, vec!["HEAD".to_string()]).unwrap();
        let tips = git
            .ls_remote_branches(
                &local,
                "origin",
                &["main".to_string(), "absent".to_string()],
            )
            .unwrap();
        assert_eq!(tips.get("main"), Some(&tip));
        assert!(!tips.contains_key("absent"));
        assert!(
            !git.remote_branch_exists(&local, "main").unwrap(),
            "ls-remote must not write a remote-tracking ref"
        );
    }

    #[test]
    fn symref_answer_names_the_default_and_the_asked_branch() {
        let stdout = "ref: refs/heads/trunk\tHEAD\naaa\tHEAD\nbbb\trefs/heads/main\n";
        assert_eq!(
            parse_ls_remote_symref(stdout, "main"),
            RemoteHeads {
                head_branch: Some("trunk".into()),
                head_tip: Some("aaa".into()),
                branch_tip: Some("bbb".into()),
            }
        );
        assert_eq!(parse_ls_remote_symref("", "main"), RemoteHeads::default());
    }

    #[test]
    fn real_git_set_remote_adds_then_updates_remote() {
        let temp = tempfile::tempdir().unwrap();
        let git = RealGitClient;
        git.init_repo(temp.path(), "main").unwrap();

        let one = temp.path().join("one.git").to_string_lossy().to_string();
        let two = temp.path().join("two.git").to_string_lossy().to_string();

        git.set_remote(temp.path(), "origin", &one).unwrap();
        assert_eq!(git.remote_get_url(temp.path()).unwrap(), one);

        git.set_remote(temp.path(), "origin", &two).unwrap();
        assert_eq!(git.remote_get_url(temp.path()).unwrap(), two);
    }
}
