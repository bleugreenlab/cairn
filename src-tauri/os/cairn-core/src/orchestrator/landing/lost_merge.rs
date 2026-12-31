use std::path::Path;

use cairn_core_base::jj::LeasedPushError;
use cairn_core_base::landing::{PublicationShape, PullRequestPublication};
use cairn_core_base::merge_requests::landing_journal::{short, PendingPublication};
use cairn_core_base::merge_requests::landing_policy::retirement_blocked;
use cairn_core_base::storage::LocalDb;

use super::head_seal::{self, HeadSeal};
use crate::github::api::CommitShape;
use crate::orchestrator::{BatchAdmission, Orchestrator, StoreLockClass, STORE_LOCK_TIMEOUT};

// WHY: GitHub ends an API request after 10 seconds, so by now nothing is still working on the lost
// one. The wait decides nothing: only the pull request read back at a new head does.
pub const ANSWER_GRACE_SECS: i64 = 60;

const RETIRING_MESSAGE: &str = "Retire a merge GitHub did not confirm\n\n\
    This empty commit changes no files. A merge request pinned to the previous head can no longer \
    land.";

// WHY: an attempt with no recorded answer was sent by a process that is gone, which can have sent it
// at any time up to its end, so this process's start bounds it and the intent's age does not.
pub fn seconds_until_exit(answered: bool, journaled_at: i64, boot_at: i64, now: i64) -> i64 {
    let ended = if answered {
        journaled_at
    } else {
        journaled_at.max(boot_at)
    };
    (ended + ANSWER_GRACE_SECS - now).clamp(0, ANSWER_GRACE_SECS)
}

pub fn unknown_merge(source: &str, target: &str, number: i32, error: &str) -> String {
    format!(
        "The merge of `{source}` into `{target}` has an unknown outcome: GitHub did not confirm it \
         ({error}). Cairn settles this itself. About a minute from now it replaces pull request \
         #{number}'s head with an empty commit, so the lost request can no longer land, and then \
         reads from GitHub whether it had landed. Merge again after that: it reports the landing, \
         or sends one new merge. Until then a merge sends nothing and the branch takes no commits."
    )
}

pub async fn retire_lost_head(
    orch: &Orchestrator,
    db: &LocalDb,
    repo_path: &str,
    pending: &PendingPublication,
    merge: &PullRequestPublication,
) -> Result<(), String> {
    let publication = &pending.publication;
    let (project, branch) = (
        pending.project_id.as_str(),
        publication.source_branch.as_str(),
    );
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path));
    if !cairn_core_base::jj::is_jj_dir(&store) {
        return Err(format!("the project has no store to move `{branch}` from"));
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let reservation = orch
        .reserve_branches(
            &store,
            &[branch],
            "retire the head of a lost merge",
            STORE_LOCK_TIMEOUT,
        )
        .await?;
    let _lease = cairn_core_base::jj::StoreObjectLease::for_store(&store)?;
    let local = cairn_core_base::jj::read_local_branch_state(&store, branch)?
        .bookmark
        .ok_or_else(|| format!("the store has no bookmark `{branch}`"))?;
    let recorded = head_seal::recorded(db, project, branch)
        .await?
        .into_iter()
        .find(|seal| seal.retires_head.as_deref() == Some(merge.head.as_str()));
    let retiring = match recorded {
        Some(seal) => seal.sealed_head,
        None => {
            let sealed_head =
                cairn_core_base::jj::write_empty_child(&jj, &store, &merge.head, RETIRING_MESSAGE)?;
            let seal = HeadSeal {
                sealed_head: sealed_head.clone(),
                source_head: publication.source_before.clone(),
                base_commit: publication.expected_old.clone(),
                tree: publication.landing_tree.clone(),
                retires_head: Some(merge.head.clone()),
            };
            head_seal::record(db, project, branch, &seal).await?;
            sealed_head
        }
    };
    let sent = {
        let (jj, store, branch) = (jj.clone(), store.clone(), branch.to_string());
        let (lost, retiring, local) = (merge.head.clone(), retiring.clone(), local.clone());
        tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::push_retiring_head_unrecorded(
                &jj, &store, &branch, &lost, &retiring, &local,
            )
        })
        .await
        .unwrap_or_else(|error| {
            Err(LeasedPushError::Unknown(format!(
                "the push worker did not finish: {error}"
            )))
        })
    };
    match sent {
        Ok(_) => {}
        Err(LeasedPushError::SourceMoved {
            observed: Some(observed),
            ..
        }) if observed == retiring => {}
        Err(
            error @ (LeasedPushError::Rejected(_)
            | LeasedPushError::CredentialUnavailable(_)
            | LeasedPushError::SourceMoved { observed: None, .. }),
        ) => {
            let error = error.to_string();
            head_seal::note_retire_error(db, project, branch, &retiring, Some(&error)).await?;
            return Err(retirement_blocked(branch, &error));
        }
        Err(error) => {
            return Err(format!(
                "replacing the head of `{branch}` on GitHub did not finish ({error}); Cairn tries \
                 again"
            ))
        }
    }
    head_seal::note_retire_error(db, project, branch, &retiring, None).await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            StoreLockClass::Foreground,
            format!("record the retired head of {branch}"),
        )
        .await;
    let recorded = match guard
        .branch_write_permit(db, &reservation, project, branch, BatchAdmission::None)
        .await
    {
        Ok(_permit) => guard.blocking_phase("record the retired head", || {
            cairn_core_base::jj::in_place_blocking(|| {
                cairn_core_base::jj::record_origin_observation(
                    &jj, &store, branch, &retiring, &local,
                )
            })
        }),
        Err(refusal) => Err(refusal.to_string()),
    };
    // WHY: origin holds the retiring head either way, and the branch's next push finds it there and
    // knows it as Cairn's own seal.
    if let Err(error) = recorded {
        log::warn!("`{branch}` was moved to {retiring} on origin, but not recorded: {error}");
    }
    Ok(())
}

// WHY: GitHub can show a newer head on a pull request whose lost merge landed, so which work landed
// is read from the merge commit itself.
#[allow(clippy::too_many_arguments)]
pub fn lost_head_landed(
    orch: &Orchestrator,
    repo_path: &str,
    pending: &PendingPublication,
    merge: &PullRequestPublication,
    shown: &str,
    commit: &str,
    shape: &CommitShape,
    seals: &[HeadSeal],
) -> Result<Option<bool>, String> {
    let publication = &pending.publication;
    if publication.shape == PublicationShape::Merge && shape.parents.len() == 2 {
        let merged = shape.parents[1].as_str();
        return Ok(Some(
            merged == merge.head
                || seals.iter().any(|seal| {
                    seal.sealed_head == merged
                        && seal.retires_head.as_deref() == Some(merge.head.as_str())
                }),
        ));
    }
    let [parent] = shape.parents.as_slice() else {
        return Err(format!(
            "GitHub merged the pull request as {}, which has {} parents",
            short(commit),
            shape.parents.len()
        ));
    };
    if parent == &publication.expected_old && shape.tree == publication.landing_tree {
        return Ok(Some(true));
    }
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path));
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    if cairn_core_base::jj::git_commit_shape(&jj, &store, parent).is_err() {
        return Ok(None);
    }
    let lands = |head: &str| {
        cairn_core_base::jj::squash_tree(&jj, &store, parent, head)
            .map(|tree| tree.as_deref() == Some(shape.tree.as_str()))
    };
    if lands(&merge.head)? {
        return Ok(Some(true));
    }
    if lands(shown)? {
        return Ok(Some(false));
    }
    Err(format!(
        "GitHub merged the pull request as {}, and its files match neither {} nor {}",
        short(commit),
        short(&merge.head),
        short(shown)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_exit_waits_for_the_answer_or_for_the_sender_to_be_gone() {
        assert_eq!(seconds_until_exit(true, 1_000, 5_000, 1_010), 50);
        assert_eq!(seconds_until_exit(true, 1_000, 5_000, 1_060), 0);
        assert_eq!(
            seconds_until_exit(false, 1_000, 5_000, 5_010),
            50,
            "a sender that died can have sent its last request just before this process started"
        );
        assert_eq!(seconds_until_exit(false, 1_000, 5_000, 5_060), 0);
        assert_eq!(seconds_until_exit(false, 6_000, 5_000, 6_010), 50);
    }
}
