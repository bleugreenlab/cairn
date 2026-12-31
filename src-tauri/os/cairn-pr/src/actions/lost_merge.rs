use super::human_approval::{LandedShape, LandingEvidence};
use super::landing_record::{reconcile_landing_for, LandingRecovery};
use cairn_core::github::api;
use cairn_core::github::credentials::get_owner_repo_for_pr;
use cairn_core::internal::orchestrator::landing::pull_request::{
    attribute_with_target, PullRequestMerge,
};
use cairn_core::internal::orchestrator::landing::{head_seal, lost_merge};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::broker::github::installation_authority;
use cairn_core_base::landing::{Publication, PullRequestPublication};
use cairn_core_base::merge_requests::landing_journal::{
    current_pending_publications, short, PendingPublication,
};
use cairn_core_base::storage::LocalDb;

const HEAD_READS: usize = 5;
const HEAD_READ_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

pub(super) async fn pull_request_evidence(
    orch: &Orchestrator,
    db: &LocalDb,
    repo_path: &str,
    pending: &PendingPublication,
    merge: &PullRequestPublication,
) -> LandingEvidence {
    let read = async {
        let mut merged = attribute_with_target(orch, repo_path, pending, merge).await?;
        if matches!(merged, PullRequestMerge::Unmerged(_)) && !merge.merged {
            let now = chrono::Utc::now().timestamp();
            let wait = lost_merge::seconds_until_exit(
                pending.answered,
                pending.journaled_at,
                orch.boot_at,
                now,
            );
            if wait > 0 {
                return Ok(LandingEvidence::Unknown(format!(
                    "GitHub never confirmed it, and the pull request still shows the head it was \
                     pinned to; Cairn can replace that head in {wait} seconds"
                )));
            }
            lost_merge::retire_lost_head(orch, db, repo_path, pending, merge).await?;
            for read in 0..HEAD_READS {
                if read > 0 {
                    tokio::time::sleep(HEAD_READ_PAUSE).await;
                }
                merged = attribute_with_target(orch, repo_path, pending, merge).await?;
                if !matches!(merged, PullRequestMerge::Unmerged(_)) {
                    break;
                }
            }
        }
        let commit = match merged {
            PullRequestMerge::Ours(commit) => commit,
            PullRequestMerge::NotOurs(reason) => {
                return Ok(LandingEvidence::DefinitelyNotLanded(reason))
            }
            PullRequestMerge::Unmerged(reason) => return Ok(LandingEvidence::Unknown(reason)),
            PullRequestMerge::MovedTo(shown) => {
                publish_newer_head(orch, db, repo_path, pending, merge, &shown).await?;
                return Ok(LandingEvidence::DefinitelyNotLanded(
                    "the pull request moved past the head this merge was pinned to".into(),
                ));
            }
            PullRequestMerge::TargetNotHeld => {
                return Ok(LandingEvidence::Unknown(
                    "the commit GitHub merged onto is not in the store yet".to_string(),
                ))
            }
        };
        let (owner, repo) = get_owner_repo_for_pr(&merge.url, repo_path)?;
        let auth = installation_authority(&orch.db.local, &owner).await?;
        let http = &*orch.services.http;
        let shape = api::fetch_commit_shape(http, &auth, &owner, &repo, &commit).await?;
        Ok::<_, String>(LandingEvidence::Landed {
            commit,
            shape: LandedShape {
                parents: shape.parents,
                tree: shape.tree,
            },
        })
    };
    read.await.unwrap_or_else(LandingEvidence::Unknown)
}

// WHY: work the store took while the merge was unknown reaches the pull request only once that merge
// is ruled out, and before the attempt settles, so the unsettled attempt is what retries a push that
// failed or was interrupted. A head nobody but Cairn put there is the only one it replaces.
async fn publish_newer_head(
    orch: &Orchestrator,
    db: &LocalDb,
    repo_path: &str,
    pending: &PendingPublication,
    merge: &PullRequestPublication,
    shown: &str,
) -> Result<(), String> {
    let publication = &pending.publication;
    let (project, branch) = (
        pending.project_id.as_str(),
        publication.source_branch.as_str(),
    );
    let retired = head_seal::recorded(db, project, branch)
        .await?
        .iter()
        .any(|seal| {
            seal.sealed_head == shown && seal.retires_head.as_deref() == Some(merge.head.as_str())
        });
    if !retired {
        return Ok(());
    }
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new(repo_path));
    if unlanded_head(&store, publication, &publication.landing_commit)?.is_none() {
        return Ok(());
    }
    let published = cairn_core::internal::orchestrator::base_advance::publish_managed_branch(
        orch,
        &store,
        branch,
        cairn_core::internal::orchestrator::BatchAdmission::None,
    )
    .await
    .map_err(|error| format!("the branch's newer commits were not published: {error}"));
    head_seal::note_retire_error(
        db,
        project,
        branch,
        shown,
        published.as_ref().err().map(String::as_str),
    )
    .await?;
    published.map_err(|error| {
        format!(
            "The lost merge can no longer land, but {error}. Cairn tries again every ten minutes \
             and on each refresh or merge; any new commit pushed to `{branch}` on GitHub settles \
             it too"
        )
    })
}

pub(super) fn unlanded_head(
    store: &std::path::Path,
    publication: &Publication,
    commit: &str,
) -> Result<Option<String>, String> {
    if !cairn_core_base::jj::is_jj_dir(store) {
        return Ok(None);
    }
    let head =
        cairn_core_base::jj::read_local_branch_state(store, &publication.source_branch)?.bookmark;
    Ok(head.filter(|head| {
        head != &publication.source_before && head != &publication.source_after && head != commit
    }))
}

pub(super) async fn settle_earlier_merge(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<String>, String> {
    if current_pending_publications(db, mr_id).await?.is_empty() {
        return Ok(None);
    }
    let mut waiting = None;
    for outcome in reconcile_landing_for(orch, db, mr_id).await? {
        match outcome {
            LandingRecovery::Recorded(commit) => {
                cairn_core::internal::callback::delivery::note_effect_landed(None, Some(&commit));
                return Ok(Some(format!(
                    "PR already merged: the earlier merge of this pull request had landed as \
                     `{}`. It is recorded now, and nothing was sent again.",
                    short(&commit)
                )));
            }
            LandingRecovery::NotLanded(_) => {}
            LandingRecovery::Undetermined(why) => waiting = Some(why),
            LandingRecovery::Busy => {
                waiting = Some("it is being sent or settled right now".to_string());
            }
        }
    }
    if current_pending_publications(db, mr_id).await?.is_empty() {
        return Ok(None);
    }
    Err(format!(
        "Refusing to merge: whether an earlier merge of this pull request landed is not known yet. \
         {}. Nothing was sent. Merging again settles that first.",
        waiting.unwrap_or_else(|| "Its recovery failed and is retried".to_string())
    ))
}

pub(super) async fn recover_when_the_answer_is_overdue(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    mr_id: &str,
    job_id: &str,
) {
    if !matches!(current_pending_publications(db, mr_id).await, Ok(pending) if !pending.is_empty())
    {
        return;
    }
    let (orch, db) = (orch.clone(), db.clone());
    let (mr_id, job_id) = (mr_id.to_string(), job_id.to_string());
    cairn_common::task::spawn(async move {
        let grace = lost_merge::ANSWER_GRACE_SECS as u64 + 1;
        tokio::time::sleep(std::time::Duration::from_secs(grace)).await;
        match reconcile_landing_for(&orch, &db, &mr_id).await {
            Ok(_) => orch.invalidate_pr_refresh(&job_id, "landing-recovered"),
            Err(error) => log::warn!("landing recovery for {job_id}: {error}"),
        }
    });
}
