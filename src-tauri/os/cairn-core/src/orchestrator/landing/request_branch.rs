use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::path::{Path, PathBuf};

pub const LANDING_RESERVATION_WAIT: std::time::Duration = crate::orchestrator::STORE_LOCK_TIMEOUT;

pub async fn retire_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    landed_commit: &str,
) -> Result<(), String> {
    let (jj, target, landed) = (
        cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        target.to_string(),
        landed_commit.to_string(),
    );
    let name = branch.to_string();
    end_request_branch(
        orch,
        project_id,
        branch,
        "retire a landed request branch",
        move |store| {
            let state = cairn_core_base::jj::read_local_branch_state(store, &name)?;
            if state.bookmark.as_deref() != Some(landed.as_str())
                || !cairn_core_base::jj::bookmark_landed_in(&jj, store, &name, &target)
            {
                return Ok(cairn_core_base::jj::Retirement::Refused(format!(
                "`{name}` is not exactly its landed commit {landed} on `{target}` (it is at {:?})",
                state.bookmark
            )));
            }
            cairn_core_base::jj::retire_bookmark_expecting(store, &name, &state)
        },
    )
    .await
}

pub async fn discard_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    expected_head: &str,
) -> Result<(), String> {
    let (name, head) = (branch.to_string(), expected_head.to_string());
    end_request_branch(
        orch,
        project_id,
        branch,
        "discard an unlanded request branch",
        move |store| cairn_core_base::jj::discard_unlanded_bookmark_expecting(store, &name, &head),
    )
    .await
}

pub(crate) async fn discard_sync_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    expected_head: &str,
    upstream_branch: Option<&str>,
) -> Result<(), String> {
    if !cairn_core_base::jj::request_attempt_of(branch)
        .is_some_and(cairn_core_base::jj::is_upstream_sync_attempt)
    {
        return Err(format!("`{branch}` is not an upstream sync's branch"));
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (name, head) = (branch.to_string(), expected_head.to_string());
    let kept_by = upstream_branch.map(|upstream| {
        format!(
            "remote_bookmarks(exact:{upstream:?}, exact:{:?})",
            crate::orchestrator::upstream_sync::UPSTREAM_REMOTE
        )
    });
    end_request_branch(
        orch,
        project_id,
        branch,
        "discard an unlanded upstream sync branch",
        move |store| {
            let upstreams = kept_by.is_some_and(|kept_by| {
                cairn_core_base::jj::revset_commit(&jj, store, &format!("{head} & ::({kept_by})"))
                    .is_some()
            });
            if !upstreams {
                return cairn_core_base::jj::discard_unlanded_bookmark_expecting(
                    store, &name, &head,
                );
            }
            let state = cairn_core_base::jj::read_local_branch_state(store, &name)?;
            if state.bookmark.as_deref() != Some(head.as_str())
                || state
                    .git_ref
                    .as_deref()
                    .is_some_and(|git_ref| git_ref != head)
            {
                return Ok(cairn_core_base::jj::Retirement::Refused(format!(
                    "`{name}` is not at {head} (bookmark {:?}, git ref {:?})",
                    state.bookmark, state.git_ref
                )));
            }
            cairn_core_base::jj::retire_bookmark_expecting(store, &name, &state)
        },
    )
    .await
}

pub(super) async fn project_store(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<(std::sync::Arc<LocalDb>, PathBuf), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let repo_path = db
        .query_opt_text(
            "SELECT repo_path FROM projects WHERE id = ?1",
            params![project_id],
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {project_id} is gone"))?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    Ok((db, store))
}

#[derive(Debug)]
pub struct SealedEdits<T> {
    pub commit: String,
    pub base: String,
    pub(crate) planned: T,
}

pub(crate) type PlannedEdits<T> = Option<(String, Vec<cairn_core_base::jj::LandingTreeEdit>, T)>;

pub(crate) async fn seal_request_edits<T>(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    plan: impl FnOnce(&cairn_core_base::jj::JjEnv, &Path, &str) -> Result<PlannedEdits<T>, String>,
) -> Result<Option<SealedEdits<T>>, String> {
    refuse_other_branches(branch)?;
    sealing(
        orch,
        project_id,
        branch,
        "seal a request commit",
        |jj, store| {
            let base = cairn_core_base::jj::default_base_commit(jj, store, target)?
                .ok_or_else(|| format!("the store has no `{target}`"))?;
            let Some((message, edits, planned)) = plan(jj, store, &base)? else {
                return Ok(None);
            };
            let commit = cairn_core_base::jj::commit_edits_on_new_bookmark(
                store, branch, &base, &message, &edits,
            )?;
            Ok(Some(SealedEdits {
                commit,
                base,
                planned,
            }))
        },
    )
    .await
}

pub async fn seal_request_head<T>(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    plan: impl FnOnce(&cairn_core_base::jj::JjEnv, &Path, &str) -> Result<Result<String, T>, String>,
) -> Result<Result<SealedEdits<()>, T>, String> {
    refuse_other_branches(branch)?;
    sealing(
        orch,
        project_id,
        branch,
        "seal an upstream sync",
        |jj, store| {
            let base = cairn_core_base::jj::default_base_commit(jj, store, target)?
                .ok_or_else(|| format!("the store has no `{target}`"))?;
            match plan(jj, store, &base)? {
                Ok(commit) => {
                    cairn_core_base::jj::create_bookmark_at_commit(store, branch, &commit)?;
                    Ok(Ok(SealedEdits {
                        commit,
                        base,
                        planned: (),
                    }))
                }
                Err(why) => Ok(Err(why)),
            }
        },
    )
    .await
}

fn refuse_other_branches(branch: &str) -> Result<(), String> {
    if cairn_core_base::jj::is_request_branch(branch) {
        Ok(())
    } else {
        Err(format!(
            "refusing to seal `{branch}`: it is not a request branch"
        ))
    }
}

pub(super) async fn sealing<R>(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    what: &str,
    seal: impl FnOnce(&cairn_core_base::jj::JjEnv, &Path) -> Result<R, String>,
) -> Result<R, String> {
    let (db, store) = project_store(orch, project_id).await?;
    let reservation = orch
        .reserve_branches(&store, &[branch], what, LANDING_RESERVATION_WAIT)
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("{what}: {branch}"),
        )
        .await;
    let _lease = cairn_core_base::jj::StoreObjectLease::for_store(&store)?;
    let _permit = guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map_err(|refusal| refusal.to_string())?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    guard.blocking_phase(what, || seal(&jj, &store))
}

async fn end_request_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    what: &str,
    end: impl FnOnce(&Path) -> Result<cairn_core_base::jj::Retirement, String>,
) -> Result<(), String> {
    if !cairn_core_base::jj::is_request_branch(branch) {
        return Err(format!(
            "refusing to {what}: `{branch}` is not a request branch"
        ));
    }
    let (db, store) = project_store(orch, project_id).await?;
    let reservation = orch
        .reserve_branches(&store, &[branch], what, LANDING_RESERVATION_WAIT)
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            format!("{what}: {branch}"),
        )
        .await;
    let _lease = cairn_core_base::jj::StoreObjectLease::for_store(&store)?;
    let _permit = guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map_err(|refusal| refusal.to_string())?;
    match guard.blocking_phase("end a request branch", || end(&store))? {
        cairn_core_base::jj::Retirement::Retired => Ok(()),
        cairn_core_base::jj::Retirement::Refused(why)
        | cairn_core_base::jj::Retirement::Partial(why) => {
            Err(format!("`{branch}` was not ended ({what}): {why}"))
        }
    }
}
