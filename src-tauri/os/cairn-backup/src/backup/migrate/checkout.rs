use std::path::{Path, PathBuf};

use cairn_common::git_command::GitCommand;

fn command(dir: &Path, args: &[&str]) -> GitCommand {
    let mut command = cairn_platform::env::git();
    command
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_LFS_SKIP_SMUDGE", "1");
    for name in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    ] {
        command.env_remove(name);
    }
    command
}

fn output(mut command: GitCommand, dir: &Path, name: &str) -> Result<Vec<u8>, String> {
    let output = command
        .output()
        .map_err(|error| format!("run git {name}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {name} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(output.stdout)
}

pub(super) fn git(dir: &Path, args: &[&str]) -> Result<String, String> {
    output(command(dir, args), dir, args[0])
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
}

// WHY: input comes from a file, not a pipe, so git can never wait to write while this waits to feed
// it. A replacement object could hide what a commit really holds.
pub(super) fn git_over(dir: &Path, args: &[&str], input: &[String]) -> Result<Vec<u8>, String> {
    use std::io::{Seek, Write};

    let failed = |error: std::io::Error| format!("prepare git {}: {error}", args[0]);
    let mut lines = input.join("\n");
    lines.push('\n');
    let mut file = tempfile::tempfile().map_err(failed)?;
    file.write_all(lines.as_bytes()).map_err(failed)?;
    file.rewind().map_err(failed)?;
    let mut command = command(dir, args);
    command
        .stdin(file)
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_NO_LAZY_FETCH", "1");
    output(command, dir, args[0])
}

pub(super) fn git_dir(repo: &Path) -> Result<PathBuf, String> {
    let dir = git(repo, &["rev-parse", "--git-common-dir"])?;
    repo.join(dir.trim())
        .canonicalize()
        .map_err(|error| format!("resolve the git directory of {}: {error}", repo.display()))
}

// WHY: a remote or branch section can name programs to run and hold proxy
// credentials, so only the keys that describe the remotes themselves travel.
fn travels(key: &str) -> bool {
    let (Some((section, _)), Some((_, name))) = (key.split_once('.'), key.rsplit_once('.')) else {
        return false;
    };
    match section {
        "remote" => matches!(
            name,
            "url" | "pushurl" | "fetch" | "push" | "mirror" | "tagopt" | "prune" | "prunetags"
        ),
        "branch" => matches!(name, "remote" | "merge" | "rebase" | "pushremote"),
        _ => false,
    }
}

pub(super) fn remote_config(repo: &Path) -> Result<Vec<(String, String)>, String> {
    let listed = git(repo, &["config", "--local", "--null", "--list"])?;
    let mut settings: Vec<(String, String)> = listed
        .split('\0')
        .filter_map(|entry| entry.split_once('\n'))
        .filter(|(key, _)| travels(key))
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    settings.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(settings)
}

pub(super) fn is_url_key(key: &str) -> bool {
    key.starts_with("remote.") && (key.ends_with(".url") || key.ends_with(".pushurl"))
}

pub(super) fn holds_credential(remote: &str) -> bool {
    let Some((scheme, rest)) = remote.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let Some((user, _)) = authority.rsplit_once('@') else {
        return false;
    };
    user.contains(':') || matches!(scheme.to_ascii_lowercase().as_str(), "http" | "https")
}

pub(super) fn is_local(remote: &str) -> bool {
    if let Some((scheme, _)) = remote.split_once("://") {
        return scheme.eq_ignore_ascii_case("file");
    }
    match (remote.find(':'), remote.find('/')) {
        (None, _) => true,
        (Some(1), _) => cfg!(windows),
        (Some(colon), Some(slash)) => slash < colon,
        (Some(_), None) => false,
    }
}

pub(super) fn uncommitted(repo: &Path, untracked: bool) -> Result<usize, String> {
    let untracked = if untracked {
        "--untracked-files=normal"
    } else {
        "--untracked-files=no"
    };
    git(repo, &["status", "--porcelain", untracked])
        .map(|status| status.lines().filter(|line| !line.is_empty()).count())
}

pub fn has_unsaved_work(repo: &Path) -> Option<bool> {
    uncommitted(repo, true).ok().map(|changes| changes > 0)
}

// WHY: a fresh restore holds nothing but its commit, so even a file that git ignores was put there by
// someone afterwards.
pub(super) fn holds_only_its_commit(repo: &Path) -> Result<bool, String> {
    git(
        repo,
        &[
            "status",
            "--porcelain",
            "--untracked-files=normal",
            "--ignored",
        ],
    )
    .map(|status| status.trim().is_empty())
}

pub(super) fn has_head(repo: &Path) -> bool {
    git(repo, &["rev-parse", "--verify", "--quiet", "HEAD^{commit}"]).is_ok()
}

pub(super) fn materialize(checkout: &Path, config: &[(String, String)]) -> Result<(), String> {
    let set = |key: &str, value: &str| git(checkout, &["config", "--local", key, value]).map(drop);
    // WHY: git refuses a work tree command while the restored config still says bare.
    let git_config = checkout.join(".git/config");
    let file = git_config.to_string_lossy().into_owned();
    git(
        checkout,
        &["config", "--file", file.as_str(), "core.bare", "false"],
    )?;
    set("core.logallrefupdates", "true")?;
    if cfg!(target_os = "macos") {
        set("core.ignorecase", "true")?;
        set("core.precomposeunicode", "true")?;
    }
    for (key, value) in config {
        if !travels(key) {
            return Err(format!("the move manifest names the git setting {key}"));
        }
        git(checkout, &["config", "--local", "--add", key, value])?;
    }
    if has_head(checkout) {
        git(checkout, &["read-tree", "--reset", "-u", "HEAD"])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remotes_are_classified_by_where_they_point_and_what_they_hold() {
        for local in ["/srv/repo.git", "../sibling", "file:///srv/repo", "repo"] {
            assert!(is_local(local), "{local}");
        }
        for hosted in [
            "https://github.com/a/b.git",
            "git@github.com:a/b.git",
            "ssh://git@host/a/b",
        ] {
            assert!(!is_local(hosted), "{hosted}");
            assert!(!holds_credential(hosted), "{hosted}");
        }
        for secret in [
            "https://ghp_token@github.com/a/b",
            "https://user:pass@host/a",
            "ssh://git:pass@host/a",
        ] {
            assert!(holds_credential(secret), "{secret}");
        }
        assert!(travels("remote.origin.url"));
        assert!(travels("branch.feature/a.b.merge"));
        for held in [
            "remote.origin.uploadpack",
            "remote.origin.proxy",
            "core.sshcommand",
            "credential.helper",
        ] {
            assert!(!travels(held), "{held}");
        }
    }
}
