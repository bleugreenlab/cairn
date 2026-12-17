//! Exact Git roots for accepted raw commands. The local acceptance ledger owns
//! their lifetime; a ref alone is not evidence that an act was accepted.

use std::future::Future;
use std::path::Path;

use cairn_core_base::jj::StoreObjectLease;
use tokio::sync::{Mutex, MutexGuard};

const PREFIX: &str = "refs/cairn/operator-requests/";

// Only this module writes the private namespace. In particular, the cleanup
// predicate and deletion must not straddle publication of a staged acceptance.
// Keep this independent of jj's bookmark writer lock: neither operation
// imports/exports bookmarks and update-ref uses compare-and-swap.
static PUBLICATION: Mutex<()> = Mutex::const_new(());

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CommitPin {
    pub(crate) request_id: String,
    pub(crate) acceptance_id: String,
    pub(crate) commit: String,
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

/// Stage a create-only pin in the same repository that supplies the pinned
/// executor checkout. The caller keeps the guard until the ledger publication
/// succeeds or fails, then drops it. A failed publication leaves a safe orphan
/// for reconciliation; the guard never travels with the queued act.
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
    // Move the guard into the blocking task so cancellation cannot release it
    // before a started ref mutation has completed.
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

/// Remove roots proved not live by the authoritative local acceptance ledger.
/// The predicate runs inside the publication guard and must not stage another
/// pin or take an issue resolution lock. A failed read performs no deletions.
pub(crate) async fn reconcile<F, Fut>(repo_path: &Path, mut is_live: F) -> Result<usize, String>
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    #[tokio::test]
    async fn accepted_commit_checks_out_after_retirement_and_reclamation() {
        let source = tempfile::tempdir().unwrap();
        let repo = source.path();
        git(repo, &["init", "-b", "main"]).unwrap();
        git(repo, &["config", "user.name", "Cairn"]).unwrap();
        git(repo, &["config", "commit.gpgsign", "false"]).unwrap();
        git(repo, &["config", "user.email", "test@example.invalid"]).unwrap();
        git(repo, &["commit", "--allow-empty", "-m", "base"]).unwrap();
        let base = git(repo, &["rev-parse", "HEAD"]).unwrap().trim().to_owned();
        git(repo, &["switch", "-c", "filing"]).unwrap();
        std::fs::write(repo.join("accepted.txt"), "approved content").unwrap();
        git(repo, &["add", "accepted.txt"]).unwrap();
        git(repo, &["commit", "-m", "approved"]).unwrap();
        let commit = git(repo, &["rev-parse", "HEAD"]).unwrap().trim().to_owned();
        assert!(stage(repo, "request", "acceptance", "filing")
            .await
            .is_err());

        let staged = stage(repo, "request", "acceptance", &commit).await.unwrap();
        let mut cleanup = Box::pin(reconcile(repo, |_| async { Ok(false) }));
        // Poll once while publication is in flight. This must stop before
        // consulting a ledger in which the staged acceptance is still absent.
        assert!(
            std::future::poll_fn(|cx| {
                use std::task::Poll;
                Poll::Ready(cleanup.as_mut().poll(cx).is_pending())
            })
            .await
        );
        drop(cleanup);
        drop(staged);
        // Model publication by letting a new reconciliation see the durable
        // coordinate.
        assert!(stage(repo, "request", "acceptance", &base).await.is_err());
        assert_eq!(
            reconcile(repo, |pin| {
                assert_eq!(pin.request_id, "request");
                assert_eq!(pin.acceptance_id, "acceptance");
                assert_eq!(pin.commit, commit);
                async { Ok(true) }
            })
            .await
            .unwrap(),
            0
        );
        git(repo, &["switch", "main"]).unwrap();
        git(repo, &["branch", "-D", "filing"]).unwrap();
        git(repo, &["reflog", "expire", "--expire=now", "--all"]).unwrap();
        let reclaim = || {
            cairn_core_base::jj::reclaim_unreachable_objects(
                &repo.join(".git"),
                SystemTime::now() + Duration::from_secs(60),
                Duration::ZERO,
            )
            .unwrap()
        };
        reclaim();

        // Materialize by exact hash from the same source into an independent
        // Git object database, not by using a shared worktree or the pin name.
        let executor = tempfile::tempdir().unwrap();
        git(executor.path(), &["init", "-b", "main"]).unwrap();
        git(
            executor.path(),
            &["fetch", "--no-tags", repo.to_str().unwrap(), &commit],
        )
        .unwrap();
        git(executor.path(), &["switch", "--detach", &commit]).unwrap();
        assert_eq!(
            git(executor.path(), &["rev-parse", "HEAD"]).unwrap().trim(),
            commit
        );
        assert_eq!(
            std::fs::read_to_string(executor.path().join("accepted.txt")).unwrap(),
            "approved content"
        );

        assert!(
            reconcile(repo, |_| async { Err("ledger unavailable".into()) })
                .await
                .is_err()
        );
        assert_eq!(reconcile(repo, |_| async { Ok(false) }).await.unwrap(), 1);
        reclaim();
        assert!(git(repo, &["cat-file", "-t", &commit]).is_err());
    }
}
