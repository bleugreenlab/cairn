use std::future::Future;
use std::path::Path;

use cairn_core_base::jj::StoreObjectLease;
use tokio::sync::{Mutex, MutexGuard};

const PREFIX: &str = "refs/cairn/operator-requests/";

// WHY: Serialize the ledger liveness check and deletion with publication of a staged pin. The private ref is not a jj bookmark.
static PUBLICATION: Mutex<()> = Mutex::const_new(());

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct CommitPin {
    pub request_id: String,
    pub acceptance_id: String,
    pub commit: String,
}

#[must_use = "hold through durable acceptance publication"]
pub(crate) struct StagedCommitPin {
    _publication: MutexGuard<'static, ()>,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn valid_commit(commit: &str) -> bool {
    matches!(commit.len(), 40 | 64)
        && commit
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn git(repo: &Path, args: &[&str]) -> Result<String, String> {
    let output = cairn_platform::process::bounded_command_output(
        crate::env::git()
            .current_dir(repo)
            .arg("--no-replace-objects")
            .args(args),
        std::time::Duration::from_secs(30),
        "accepted run request commit pin",
    )?;
    if !output.status.success() {
        return Err(format!(
            "git {} in {}: {}",
            args[0],
            repo.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout).map_err(|error| format!("git {} output: {error}", args[0]))
}

fn list(repo: &Path, prefix: &str) -> Result<Vec<(String, CommitPin)>, String> {
    git(
        repo,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname) %(symref)",
            prefix,
        ],
    )?
    .lines()
    .map(|line| {
        let malformed = || format!("unexpected private commit pin: {line}");
        let (name, rest) = line.split_once(' ').ok_or_else(malformed)?;
        let (commit, symbolic) = rest.split_once(' ').ok_or_else(malformed)?;
        let (request_id, acceptance_id) = name
            .strip_prefix(PREFIX)
            .and_then(|suffix| suffix.split_once('/'))
            .ok_or_else(malformed)?;
        if !symbolic.is_empty()
            || !valid_id(request_id)
            || !valid_id(acceptance_id)
            || !valid_commit(commit)
        {
            return Err(malformed());
        }
        Ok((
            name.to_owned(),
            CommitPin {
                request_id: request_id.to_owned(),
                acceptance_id: acceptance_id.to_owned(),
                commit: commit.to_owned(),
            },
        ))
    })
    .collect()
}

pub(crate) async fn stage(
    repo_path: &Path,
    request_id: &str,
    acceptance_id: &str,
    commit: &str,
) -> Result<StagedCommitPin, String> {
    if !valid_id(request_id) || !valid_id(acceptance_id) || !valid_commit(commit) {
        return Err("invalid exact-commit pin coordinate".into());
    }
    let publication = PUBLICATION.lock().await;
    let repo = repo_path.to_owned();
    let name = format!("{PREFIX}{request_id}/{acceptance_id}");
    let commit = commit.to_owned();
    // WHY: Cancellation must not release the publication guard while the blocking ref mutation is still running.
    tokio::task::spawn_blocking(move || {
        let git_dir = git(
            &repo,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )?;
        let _lease =
            StoreObjectLease::for_git_dir(Path::new(git_dir.trim_end_matches(['\r', '\n'])))?;
        if git(&repo, &["cat-file", "-t", &commit])?.trim() != "commit" {
            return Err(format!("accepted object {commit} is not a Git commit"));
        }
        match list(&repo, &name)?.as_slice() {
            [] => {
                git(&repo, &["update-ref", "--no-deref", &name, &commit, ""])?;
            }
            [(existing_name, existing)] if existing_name == &name && existing.commit == commit => {}
            _ => {
                return Err(format!(
                    "accepted commit pin {name} already names a different object"
                ))
            }
        }
        Ok(StagedCommitPin {
            _publication: publication,
        })
    })
    .await
    .map_err(|error| format!("stage accepted commit pin: {error}"))?
}

// WHY: The liveness callback runs under the publication lock. It must not stage a pin or acquire the issue resolution guard.
#[doc(hidden)]
pub async fn reconcile<F, Fut>(repo_path: &Path, mut is_live: F) -> Result<usize, String>
where
    F: FnMut(CommitPin) -> Fut,
    Fut: Future<Output = Result<bool, String>>,
{
    let publication = PUBLICATION.lock().await;
    let repo = repo_path.to_owned();
    let pins = tokio::task::spawn_blocking(move || list(&repo, PREFIX))
        .await
        .map_err(|error| format!("list accepted commit pins: {error}"))??;
    let mut expired = Vec::new();
    for (name, pin) in pins {
        let commit = pin.commit.clone();
        if !is_live(pin).await? {
            expired.push((name, commit));
        }
    }
    let repo = repo_path.to_owned();
    tokio::task::spawn_blocking(move || {
        let _publication = publication;
        for (name, commit) in &expired {
            git(&repo, &["update-ref", "--no-deref", "-d", name, commit])?;
        }
        Ok(expired.len())
    })
    .await
    .map_err(|error| format!("remove expired accepted commit pins: {error}"))?
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn git(repo: &Path, args: &[&str]) -> Result<String, String> {
        super::git(repo, args)
    }

    pub async fn stage(
        repo_path: &Path,
        request_id: &str,
        acceptance_id: &str,
        commit: &str,
    ) -> Result<impl Sized, String> {
        super::stage(repo_path, request_id, acceptance_id, commit).await
    }
}
