use std::path::Path;

use cairn_common::identity::PrincipalRef;
use cairn_common::upstream_base::{UpstreamBase, UpstreamBaseUse};
use cairn_db::storage::{requests, upstream_contributions};

use crate::models::{ContributionTarget, StackBase, UpstreamCut};
use cairn_core_base::storage::LocalDb;

pub const AWAITING_ADOPTION: &str = "awaiting the operator's adopt acceptance";

pub const MERGE_ORIGIN_CALL: &str =
    "write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"merge-origin\"}}]})";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptedTip {
    pub contribution_id: String,
    pub pr: String,
    pub tip: String,
    pub operator: String,
}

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

pub async fn job_contribution(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<ContributionTarget>, String> {
    match job_execution(db, job_id).await? {
        Some(execution_id) => execution_contribution(db, &execution_id).await,
        None => Ok(None),
    }
}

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

pub fn awaiting_adoption(pr: &str) -> String {
    format!(
        "Refusing to start: {pr} is {AWAITING_ADOPTION}. This round's branch starts at the fork \
         tip the operator accepts in the adopt request, and only that act lets it catch up by \
         merge; nothing was minted. The round starts once the request is accepted."
    )
}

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
    if let Some(stack) = stacked_unsettled(db, &execution_id).await? {
        if !replay_released(db, &execution_id).await? {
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

pub async fn execution_cut(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<UpstreamCut>, String> {
    let execution_id = execution_id.to_string();
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            Ok(
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id)
                    .await?
                    .and_then(|snapshot| snapshot.cut),
            )
        })
    })
    .await
    .map_err(|error| format!("load the execution's cut: {error}"))
}

pub async fn stacked_unsettled(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<StackBase>, String> {
    let Some(onto) = execution_cut(db, execution_id)
        .await?
        .and_then(|cut| cut.onto)
    else {
        return Ok(None);
    };
    let settled = cairn_db::storage::upstream_contribution_open::stack_settled(db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok((!settled).then_some(onto))
}

pub async fn replay_released(db: &LocalDb, execution_id: &str) -> Result<bool, String> {
    cairn_db::storage::upstream_contribution_open::stack_replay_released(db, execution_id)
        .await
        .map_err(|error| error.to_string())
}

pub async fn replay_floor(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    let Some(execution_id) = job_execution(db, job_id).await? else {
        return Ok(None);
    };
    let Some(onto) = stacked_unsettled(db, &execution_id).await? else {
        return Ok(None);
    };
    Ok(replay_released(db, &execution_id)
        .await?
        .then_some(onto.head))
}

pub async fn job_anchor(db: &LocalDb, job_id: &str) -> Result<Option<StackBase>, String> {
    match job_execution(db, job_id).await? {
        Some(execution_id) => stacked_unsettled(db, &execution_id).await,
        None => Ok(None),
    }
}
