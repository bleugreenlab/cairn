use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::{RefName, RemoteRefSymbol};
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::view::View;
use std::path::Path;
use std::sync::Arc;

use super::store_git_dir;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalBranchState {
    pub bookmark: Option<String>,
    pub git_ref: Option<String>,
    pub tracked_origin: Option<String>,
    pub origin: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Retirement {
    Retired,
    Refused(String),
    Partial(String),
}

pub fn read_local_branch_state(store: &Path, branch: &str) -> Result<LocalBranchState, String> {
    block_on(async {
        let settled = crate::repo_cache::settled_view(store)
            .await
            .map_err(unsettled)?;
        state_at(&settled.view, store, branch)
    })
}

pub fn local_bookmark_names(store: &Path) -> Result<std::collections::BTreeSet<String>, String> {
    block_on(async {
        let settled = crate::repo_cache::settled_view(store)
            .await
            .map_err(unsettled)?;
        Ok(settled
            .view
            .local_bookmarks()
            .map(|(name, _)| name.as_str().to_owned())
            .collect())
    })
}

// WHY: one jj-lib transaction, never the jj CLI, which can import or export refs
// as a side effect and overwrite a git ref the caller has not judged.
pub fn retire_bookmark_expecting(
    store: &Path,
    branch: &str,
    expected: &LocalBranchState,
) -> Result<Retirement, String> {
    block_on(async {
        let repo = settled_repo(store).await?;
        let now = state_at(repo.view(), store, branch)?;
        if now.bookmark != expected.bookmark || now.git_ref != expected.git_ref {
            return Ok(Retirement::Refused(format!(
                "`{branch}` moved since it was judged (bookmark {:?} -> {:?}, git ref {:?} -> {:?})",
                expected.bookmark, now.bookmark, expected.git_ref, now.git_ref
            )));
        }
        if expected.bookmark.is_some() {
            let mut transaction = repo.start_transaction();
            transaction
                .repo_mut()
                .set_local_bookmark_target(RefName::new(branch), RefTarget::absent());
            // WHY: a `<branch>@git` record left behind makes the next export of a branch
            // recreated under this name read the absent ref as moved outside the store
            // and refuse to publish it.
            transaction.repo_mut().set_remote_bookmark(
                RefName::new(branch).to_remote_symbol(jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO),
                jj_lib::op_store::RemoteRef::absent_ref().clone(),
            );
            transaction
                .commit(format!("retire branch {branch}"))
                .await
                .map_err(|error| format!("retire the bookmark `{branch}`: {error}"))?;
        }
        if let Some(git_ref) = expected.git_ref.as_deref() {
            if let Err(error) = delete_git_ref(store, branch, git_ref) {
                return Ok(Retirement::Partial(format!(
                    "the bookmark `{branch}` is retired, but refs/heads/{branch} was kept: {error}"
                )));
            }
        }
        Ok(Retirement::Retired)
    })
}

pub fn create_bookmark_expecting_absent(
    store: &Path,
    branch: &str,
    commit: &str,
) -> Result<(), String> {
    let id = jj_lib::backend::CommitId::try_from_hex(commit)
        .ok_or_else(|| format!("`{commit}` is not a full hexadecimal commit id"))?;
    block_on(async {
        let repo = settled_repo(store).await?;
        let now = state_at(repo.view(), store, branch)?;
        if now.bookmark.is_some() || now.git_ref.is_some() {
            return Err(format!(
                "`{branch}` already exists (bookmark {:?}, git ref {:?}), so it was not created",
                now.bookmark, now.git_ref
            ));
        }
        let target = repo
            .store()
            .get_commit(&id)
            .map_err(|error| format!("`{branch}` cannot be created at {commit}: {error}"))?;
        let mut transaction = repo.start_transaction();
        transaction
            .repo_mut()
            .add_head(&target)
            .await
            .map_err(|error| format!("`{branch}` cannot be created at {commit}: {error}"))?;
        transaction
            .repo_mut()
            .set_local_bookmark_target(RefName::new(branch), RefTarget::normal(id));
        transaction
            .commit(format!("create branch {branch}"))
            .await
            .map_err(|error| format!("create the bookmark `{branch}`: {error}"))?;
        Ok(())
    })
}

async fn settled_repo(store: &Path) -> Result<Arc<ReadonlyRepo>, String> {
    crate::repo_cache::settled_repo(store)
        .await
        .map_err(unsettled)
}

fn unsettled(error: crate::CoordinateResolutionError) -> String {
    match error {
        crate::CoordinateResolutionError::Unsettled { heads } => format!(
            "the store has {} operation heads; a branch is retired only from one settled \
             operation",
            heads.len()
        ),
        error => format!("load the store at its operation: {error}"),
    }
}

fn state_at(view: &View, store: &Path, branch: &str) -> Result<LocalBranchState, String> {
    let bookmark = match view.get_local_bookmark(RefName::new(branch)).as_resolved() {
        Some(Some(id)) => Some(id.hex()),
        Some(None) => None,
        None => return Err(format!("the bookmark `{branch}` is conflicted")),
    };
    let origin = view.get_remote_bookmark(RemoteRefSymbol {
        name: branch.as_ref(),
        remote: "origin".as_ref(),
    });
    let recorded_origin = origin.target.as_normal().map(|id| id.hex());
    let tracked_origin = origin
        .is_tracked()
        .then(|| recorded_origin.clone())
        .flatten();
    Ok(LocalBranchState {
        bookmark,
        git_ref: git_ref_commit(store, branch)?,
        tracked_origin,
        origin: recorded_origin,
    })
}

fn backing_git_dir(store: &Path) -> Result<std::path::PathBuf, String> {
    store_git_dir(store)
        .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))
}

fn git_ref_commit(store: &Path, branch: &str) -> Result<Option<String>, String> {
    let output = cairn_platform::env::git()
        .arg("--git-dir=.")
        .args([
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}^{{commit}}"),
        ])
        .current_dir(backing_git_dir(store)?)
        .output()
        .map_err(|error| format!("read refs/heads/{branch}: {error}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if output.status.success() && !stdout.is_empty() {
        return Ok(Some(stdout));
    }
    // WHY: `--verify --quiet` reports a missing ref as exit 1 with empty stderr;
    // any other failure is an unreadable ref, not an absence.
    if output.status.code() == Some(1) && output.stderr.is_empty() {
        return Ok(None);
    }
    Err(format!(
        "read refs/heads/{branch}: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    ))
}

fn delete_git_ref(store: &Path, branch: &str, expected: &str) -> Result<(), String> {
    let output = cairn_platform::env::git()
        .arg("--git-dir=.")
        .args([
            "update-ref",
            "-d",
            &format!("refs/heads/{branch}"),
            expected,
        ])
        .current_dir(backing_git_dir(store)?)
        .output()
        .map_err(|error| error.to_string())?;
    if output.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
    }
}

// WHY: a futures executor rather than Tokio's, because callers may already be
// inside a Tokio runtime, where entering another one panics; jj-lib's local
// I/O needs no reactor.
fn block_on<T>(future: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
    futures::executor::block_on(future)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_executor_runs_inside_a_tokio_runtime() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let answer = runtime.block_on(async { block_on(async { Ok::<_, String>(7) }) });
        assert_eq!(answer, Ok(7));
    }
}
