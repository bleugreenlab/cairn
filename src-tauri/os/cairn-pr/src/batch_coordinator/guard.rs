use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use cairn_core::execution::cache::resolve_job_logical_head;
use cairn_core::internal::orchestrator::{shared_keyed_lock, Orchestrator};
use cairn_core_base::batch_merge_members as members;
use cairn_core_base::merge_batches as batches;
use cairn_core_base::merge_requests::resolution::PrResolutionAttribution;
use cairn_core_base::storage::LocalDb;
use tokio::sync::OwnedMutexGuard;

use super::{batch_pull, standing_residues};
use crate::actions::MergeMrContext;

type BatchLocks = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;
static BATCH_LOCKS: LazyLock<BatchLocks> = LazyLock::new(Default::default);

pub(crate) async fn hold(issue_id: &str) -> OwnedMutexGuard<()> {
    shared_keyed_lock(&BATCH_LOCKS, issue_id.to_owned())
        .lock_owned()
        .await
}

fn is_a_persons_own_merge(attribution: Option<&PrResolutionAttribution>, armed: bool) -> bool {
    !armed
        && attribution.is_some_and(|attribution| {
            matches!(
                attribution.actor_kind,
                "operator-ui" | "operator-remote" | "operator-cli"
            )
        })
}

pub(crate) async fn admit_landing(
    orch: &Orchestrator,
    db: &LocalDb,
    merge: &MergeMrContext,
    attribution: Option<&PrResolutionAttribution>,
    armed: bool,
) -> Result<Option<OwnedMutexGuard<()>>, String> {
    let Some(issue) = merge.issue_id.as_deref() else {
        return Ok(None);
    };
    let Some(batch) = batches::of_issue(db, issue).await? else {
        return Ok(None);
    };
    let held = hold(issue).await;
    if is_a_persons_own_merge(attribution, armed) {
        return Ok(Some(held));
    }
    let head = resolve_job_logical_head(orch, &merge.mr.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let members = members::of_batch(db, issue).await?;
    let standing = standing_residues(orch, &batch, &members, &head, None).await?;
    if standing.is_empty() {
        return Ok(Some(held));
    }
    let commits: Vec<_> = standing
        .iter()
        .filter_map(|(member, _)| member.squash_commit_sha.as_deref())
        .map(|commit| format!("`{commit}`"))
        .collect();
    Err(format!(
        "This batch still holds the change of a pull request that left it ({}). Revert that commit \
         on `{}`, so that the lines it changed read as they did before it or as they do on the base, \
         and submit the new head; then it can merge.",
        commits.join(", "),
        batch.branch
    ))
}

pub(crate) async fn hold_unlanded(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Option<OwnedMutexGuard<()>>, String> {
    let held = hold(issue_id).await;
    if let Some(batch) = batches::of_issue(db, issue_id).await? {
        let landed = batch_pull(db, issue_id, &batch.branch)
            .await?
            .is_some_and(|pull| pull.status == "merged");
        if landed {
            return Ok(None);
        }
    }
    Ok(Some(held))
}
