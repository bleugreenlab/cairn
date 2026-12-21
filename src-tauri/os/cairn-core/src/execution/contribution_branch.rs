//! The agent branch of a round that stewards an upstream pull request
//! (`execution.contribution`, cairn/9036).
//!
//! Such a branch is born at the PR's fork tip, which the operator fixed by
//! accepting the round's `adopt` act, and is declared on upstream's followed
//! default branch as a read-only upstream base (`<default>@upstream`). Tenet
//! 1436 lets a branch catch up by merge only when the operator set it so; the
//! adopt acceptance is that act, so the mint sets merge catch-up mode for the
//! round's own bookmark with the accepting operator as `set_by`. Every round
//! mints a new bookmark, so every round sets it again.
//!
//! A contribution branch is never replayed: rewriting it would rewrite a
//! published pull request. With no merge mode in force, every rebase and
//! replay entry point refuses it ([`refuse_replay`]) rather than falling back.

use std::path::Path;

use cairn_common::identity::PrincipalRef;
use cairn_common::upstream_base::{UpstreamBase, UpstreamBaseUse};
use cairn_db::storage::{requests, upstream_contributions};

use crate::models::ContributionTarget;
use cairn_core_base::storage::LocalDb;

/// What a contribution round waits on before its branch can exist, and what
/// every refused replay of a contribution branch says.
pub const AWAITING_ADOPTION: &str = "awaiting the operator's adopt acceptance";

/// The one call that merges a stewarded PR's moved head into its round
/// (`cairn:~/rebase` `merge-origin`), as the `update` refusal and the rebase
/// page both print it.
pub const MERGE_ORIGIN_CALL: &str =
    "write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"merge-origin\"}}]})";

/// The fork tip the operator's accepted `adopt` act fixed for one round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptedTip {
    pub contribution_id: String,
    /// `owner/name#N`.
    pub pr: String,
    /// The fork tip, verified against GitHub when the act was accepted.
    pub tip: String,
    /// Who accepted the act, as merge mode's `set_by` records it.
    pub operator: String,
}

/// The contribution `execution_id` stewards, from its snapshot.
pub async fn execution_contribution(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<ContributionTarget>, String> {
    let execution_id = execution_id.to_string();
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            Ok(
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id)
                    .await?
                    .and_then(|snapshot| snapshot.contribution),
            )
        })
    })
    .await
    .map_err(|error| format!("load the execution's contribution: {error}"))
}

/// The contribution the job's execution stewards, if any.
pub async fn job_contribution(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<ContributionTarget>, String> {
    match job_execution(db, job_id).await? {
        Some(execution_id) => execution_contribution(db, &execution_id).await,
        None => Ok(None),
    }
}

/// Why `job_id`'s execution may sit on an upstream base, from its snapshot:
/// it stewards a contribution, or it ports fork landings upstream.
async fn job_upstream_use(db: &LocalDb, job_id: &str) -> Result<Option<UpstreamBaseUse>, String> {
    let Some(execution_id) = job_execution(db, job_id).await? else {
        return Ok(None);
    };
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let snapshot =
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?;
            Ok(snapshot.and_then(|snapshot| {
                if snapshot.contribution.is_some() {
                    Some(UpstreamBaseUse::Contribution)
                } else if snapshot.cut.is_some() {
                    Some(UpstreamBaseUse::Cut)
                } else {
                    None
                }
            }))
        })
    })
    .await
    .map_err(|error| format!("load the job's upstream use: {error}"))
}

pub(crate) async fn job_execution(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    Ok(db
        .query_opt_text(
            "SELECT COALESCE(execution_id, '') FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| format!("load job {job_id}'s execution: {error}"))?
        .filter(|id| !id.is_empty()))
}

/// Admit a declared base for `job_id`: any ordinary base passes, and a
/// read-only upstream base passes only for a job that stewards a
/// contribution or ports fork landings upstream.
pub async fn admit_upstream_base(
    db: &LocalDb,
    job_id: Option<&str>,
    declared: &str,
) -> Result<Option<UpstreamBase>, String> {
    let Some(upstream) = UpstreamBase::parse(declared) else {
        return Ok(None);
    };
    let used = match job_id {
        Some(job_id) => job_upstream_use(db, job_id).await?,
        None => None,
    };
    upstream.admit(used)?;
    Ok(Some(upstream))
}

/// The tip the operator adopted for `execution_id`'s round, once the adopt
/// act is accepted and done; `None` while it is not.
pub async fn adopted_tip(
    db: &LocalDb,
    execution_id: &str,
    contribution: &ContributionTarget,
) -> Result<Option<AdoptedTip>, String> {
    let Some(act) = upstream_contributions::adopted_for_execution(db, execution_id)
        .await
        .map_err(|error| format!("load the round's adopt act: {error}"))?
    else {
        return Ok(None);
    };
    if act.contribution_id != contribution.contribution_id {
        return Err(format!(
            "the adopt act for this round names contribution {}, not {} ({})",
            act.contribution_id,
            contribution.contribution_id,
            contribution.display()
        ));
    }
    let tip = act
        .new_head
        .ok_or_else(|| format!("the done adopt act {} records no tip", act.request_id))?;
    let attempt_id = act.acceptance_id.ok_or_else(|| {
        format!(
            "the done adopt act {} records no acceptance",
            act.request_id
        )
    })?;
    let attempt = requests::get_attempt(db, &attempt_id)
        .await
        .map_err(|error| format!("load the adopt acceptance {attempt_id}: {error}"))?
        .ok_or_else(|| format!("the adopt acceptance {attempt_id} is not recorded"))?;
    Ok(Some(AdoptedTip {
        contribution_id: contribution.contribution_id.clone(),
        pr: contribution.display(),
        tip,
        operator: operator_label(&attempt.acceptance.operator, &act.request_id, &attempt_id),
    }))
}

fn operator_label(operator: &PrincipalRef, request: &str, attempt: &str) -> String {
    let who = match operator {
        PrincipalRef::Human {
            issuer, subject, ..
        } => format!("{subject} ({issuer})"),
        other => serde_json::to_string(other).unwrap_or_else(|_| "an operator".to_string()),
    };
    format!("operator {who} (accepted adopt request {request}, attempt {attempt})")
}

/// The refusal a round gives before its adopt act is accepted.
pub fn awaiting_adoption(pr: &str) -> String {
    format!(
        "Refusing to start: {pr} is {AWAITING_ADOPTION}. This round's branch starts at the fork \
         tip the operator accepts in the adopt request, and only that act lets it catch up by \
         merge; nothing was minted. The round starts once the request is accepted."
    )
}

/// Set merge catch-up mode for the round's new bookmark, as the adopting
/// operator, through the audited per-bookmark path.
pub async fn set_merge_mode(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    bookmark: &str,
    job_id: &str,
    adopted: &AdoptedTip,
    reviewed_through: &str,
) -> Result<(), String> {
    crate::orchestrator::catch_up::set(
        db,
        crate::orchestrator::catch_up::SetCatchUpMode {
            project_id,
            store,
            bookmark,
            job_id,
            actor: &adopted.operator,
            review_paths: &[],
            reviewed_through,
        },
    )
    .await
    .map(|_| ())
}

/// Refuse a replay of a branch whose owner stewards a contribution: such a
/// branch catches up only by merge, and with no merge mode in force it waits
pub async fn refuse_replay(db: &LocalDb, owner_job_id: &str, branch: &str) -> Result<(), String> {
    if let Some(contribution) = job_contribution(db, owner_job_id).await? {
        return Err(format!(
            "`{branch}` stewards {} and is never replayed: it catches up only by merge, and no \
             merge mode is in force, so it is {AWAITING_ADOPTION}",
            contribution.display()
        ));
    }
    let Some(execution_id) = job_execution(db, owner_job_id).await? else {
        return Ok(());
    };
    if let Some(stack) =
        crate::upstream_contributions::stack::stacked_unsettled(db, &execution_id).await?
    {
        if !crate::upstream_contributions::stack::replay_released(db, &execution_id).await? {
            return Err(format!(
                "`{branch}` is stacked on {}'s head {} and is not replayed while {} is unmerged: \
                 a replay onto upstream's tip would drop the commits it builds on. Add commits on \
                 top of it instead",
                stack.display(),
                stack.head.get(..12).unwrap_or(&stack.head),
                stack.display()
            ));
        }
    }
    let published =
        cairn_db::storage::upstream_contribution_open::unreleased_fork_push(db, &execution_id)
            .await
            .map_err(|error| error.to_string())?;
    match published {
        Some(push) => Err(format!(
            "`{branch}` is published: its open contribution request pushed {} to `{}` on {}, \
             so it is never replayed. Add commits on top of it instead; it replays again only if \
             that request ends without a pull request",
            push.commit.get(..12).unwrap_or(&push.commit),
            push.head_branch,
            push.origin_repository
        )),
        None => Ok(()),
    }
}
