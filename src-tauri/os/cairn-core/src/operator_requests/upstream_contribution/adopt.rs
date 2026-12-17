//! The `adopt` act: start a round's agent branch at the PR's fork tip.
//!
//! It acts only inside Cairn. Its facts fetch the fork tip into the
//! contribution's observation ref and read the PR on GitHub; the two must
//! agree. At dispatch the tip is fetched and read again and must equal the
//! accepted one, and the act is journalled with the tip as `new_head`.
//! Preparation imports the round's own agent ref from the observation ref and
//! deletes it; this act leaves it in place for that.

use std::path::PathBuf;

use cairn_common::requests::{ContributionAct, RequestAttemptOutcome, UpstreamContributionAct};
use cairn_db::storage::upstream_contributions as rows;
use serde_json::json;

use super::{
    fetch_tip, last_known_head, pr_document, pr_refusal, read_pr, repo, settled, short, Filing,
    Repo, CREDENTIAL_CARD,
};
use crate::operator_requests::registry::{ActorFacts, ConsumerReport};
use crate::operator_requests::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;

/// The sentence for a fork branch that moved without Cairn: what moved, from
/// where to where, and that this round starts at the new tip. It never
/// suggests forcing anything.
pub(crate) fn moved_outside(branch: &str, from: &str, to: &str) -> String {
    format!(
        "{branch} moved outside Cairn from {} to {}; this round starts from the new tip",
        short(from),
        short(to)
    )
}

/// The head of the last `update` Cairn pushed, which is the prior round's
/// agent branch head, whether or not GitHub has shown it yet.
fn last_pushed(acts: &[rows::ContributionActRow]) -> Option<String> {
    acts.iter()
        .rev()
        .filter(|act| act.act == "update" && rows::reached_origin(act.outcome.as_deref()))
        .find_map(|act| act.new_head.clone())
}

async fn upstream_tip(repo: &Repo) -> Option<String> {
    let coordinate = format!("{}@upstream", repo.upstream_default);
    cairn_vcs::resolve_coordinate(&repo.store, &coordinate)
        .await
        .ok()
}

/// Whether the round may adopt now: its execution is live, or, while the card
/// is shown before that execution is inserted, its filing still holds the
/// PR's reservation. Acceptance, dispatch and verification require a live
/// execution, which no other filing can take the PR from; a round still
/// holding only its reservation can lose it before its execution exists, and
/// an adoption accepted then would be for a round that never starts.
async fn round_stands(
    orch: &Orchestrator,
    filing: &Filing,
    reservation_suffices: bool,
) -> Result<(), String> {
    use rows::RoundStanding;
    let db = super::db(orch, filing).await?;
    let standing = rows::round_standing(
        &db,
        &filing.contribution.contribution_id,
        &filing.execution_id,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?;
    let (execution, pr) = (&filing.execution_id, filing.contribution.display());
    match standing {
        RoundStanding::Live => Ok(()),
        RoundStanding::Reserved if reservation_suffices => Ok(()),
        RoundStanding::Reserved => Err(format!(
            "this round's execution {execution} is still starting; nothing was adopted. The card \
             can be accepted once the execution exists"
        )),
        RoundStanding::Ended => Err(format!(
            "this round's execution {execution} has ended; nothing was adopted. This card can no \
             longer be accepted: decline it, and file a new round on the issue stewarding {pr} \
             if one is needed"
        )),
        RoundStanding::Lost => Err(format!(
            "this round's execution {execution} was never started: its filing's reservation of \
             {pr} lapsed after ten minutes, so another filing may hold the PR. Nothing was \
             adopted. This card can no longer be accepted: decline it, and read the stewarding \
             issue's executions before filing a new round"
        )),
    }
}

pub(crate) async fn facts(orch: &Orchestrator, filing: &Filing) -> Result<ActorFacts, String> {
    round_stands(orch, filing, true).await?;
    let repo = repo(orch, filing).await?;
    let db = super::db(orch, filing).await?;
    let id = &filing.contribution.contribution_id;
    let row = rows::get(&db, id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("this PR's upstream contribution record no longer exists")?;
    let acts = rows::acts(&db, id)
        .await
        .map_err(|error| error.to_string())?;
    let pr = read_pr(&repo, filing).await?;
    if let Some(why) = pr_refusal(&pr, filing, &repo) {
        return Err(why);
    }
    let branch = &filing.contribution.head_ref;
    let tip = fetch_tip(orch, &repo, filing)
        .await?
        .ok_or_else(|| format!("origin ({}) has no branch `{branch}` to adopt", repo.origin))?;
    if tip != pr.head_sha {
        return Err(format!(
            "origin's `{branch}` is at {} but GitHub reports the PR's head at {}; the card can \
             be accepted once they agree",
            short(&tip),
            short(&pr.head_sha)
        ));
    }
    let moved = last_known_head(&row, &acts)
        .filter(|known| *known != tip)
        .map(|known| moved_outside(branch, &known, &tip));
    let prior_branch_head = last_pushed(&acts).filter(|pushed| *pushed == tip);
    let upstream = upstream_tip(&repo).await;
    let mut notes = vec![format!(
        "Accepting starts this round's agent branch at {} and merges {}@upstream into it. \
         Nothing is pushed, and `{branch}` on origin is not changed.",
        short(&tip),
        repo.upstream_default
    )];
    if let Some(prior) = &prior_branch_head {
        notes.push(format!(
            "The fork tip is the head Cairn last pushed ({}), so this round continues the prior \
             agent branch.",
            short(prior)
        ));
    }
    let document = json!({
        "act": ContributionAct::Adopt.as_str(),
        "pr": pr_document(&pr, &repo.upstream),
        "movedOutsideCairn": moved,
        "upstream": {
            "branch": format!("{}@upstream", repo.upstream_default),
            "sha": upstream,
        },
        "notes": notes,
        "credential": CREDENTIAL_CARD,
    });
    Ok(ActorFacts {
        document,
        running_version: None,
        main_commit: None,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: None,
        upstream_contribution: Some(UpstreamContributionAct {
            act: ContributionAct::Adopt,
            upstream_full_name: repo.upstream.clone(),
            pr_number: filing.contribution.pr_number,
            origin_repository: repo.origin.clone(),
            head_ref: filing.head_ref(),
            expected_old: tip,
            new_head: None,
            new_tree: None,
            refspec: None,
            prior_branch_head,
        }),
    })
}

/// The round's execution is live, the PR still stands as accepted and its
/// head is still the accepted tip. GitHub is read; the fork is fetched only at
/// dispatch.
pub(crate) async fn recheck(
    orch: &Orchestrator,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> Result<(), String> {
    round_stands(orch, filing, false).await?;
    let repo = repo(orch, filing).await?;
    if !repo
        .origin
        .eq_ignore_ascii_case(&accepted.origin_repository)
    {
        return Err(format!(
            "origin is now {}, not {}; nothing was adopted. The card is current; accept again",
            repo.origin, accepted.origin_repository
        ));
    }
    let pr = read_pr(&repo, filing).await?;
    if let Some(why) = pr_refusal(&pr, filing, &repo) {
        return Err(format!("{why}; nothing was adopted"));
    }
    if pr.head_sha != accepted.expected_old {
        return Err(format!(
            "{} since this was accepted; nothing was adopted. The card is current; accept again",
            moved_outside(
                &filing.contribution.head_ref,
                &accepted.expected_old,
                &pr.head_sha
            )
        ));
    }
    Ok(())
}

/// Fetch the tip again and verify it is the accepted one and GitHub's.
/// Nothing else is written: the observation ref is the handover. A round
/// whose execution is not live fetches nothing and leaves the observation ref
/// alone, since it may be another round's handover.
pub(crate) async fn dispatch(
    orch: &Orchestrator,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> ConsumerReport {
    let failed = |why: String| {
        settled(
            RequestAttemptOutcome::Failed,
            json!({"phase": "adopt", "error": why}),
        )
    };
    if let Err(why) = round_stands(orch, filing, false).await {
        return failed(why);
    }
    let repo = match repo(orch, filing).await {
        Ok(repo) => repo,
        Err(why) => {
            discard_observation(orch, filing).await;
            return failed(format!("{why}; nothing was adopted"));
        }
    };
    let fetched = fetch_tip(orch, &repo, filing).await;
    let pr = read_pr(&repo, filing).await;
    let verdict = match (&fetched, &pr) {
        (Err(why), _) | (_, Err(why)) => Err(format!("{why}; nothing was adopted")),
        (Ok(None), _) => Err(format!(
            "origin no longer has `{}`; nothing was adopted",
            filing.contribution.head_ref
        )),
        (Ok(Some(tip)), Ok(pr)) => match pr_refusal(pr, filing, &repo) {
            Some(why) => Err(format!("{why}; nothing was adopted")),
            None if *tip != accepted.expected_old || pr.head_sha != accepted.expected_old => {
                Err(format!(
                    "{} after acceptance (GitHub reports {}); nothing was adopted. The card is \
                     current; accept again",
                    moved_outside(&filing.contribution.head_ref, &accepted.expected_old, tip),
                    short(&pr.head_sha)
                ))
            }
            None => Ok(tip.clone()),
        },
    };
    match verdict {
        Ok(tip) => settled(
            RequestAttemptOutcome::Done,
            json!({
                "phase": "adopt",
                "tip": tip,
                "observationRef": cairn_core_base::jj::contribution_observation_ref(
                    &filing.contribution.contribution_id
                ),
                "continues": accepted.prior_branch_head,
            }),
        ),
        Err(why) => {
            discard_observation(orch, filing).await;
            failed(why)
        }
    }
}

/// Delete the observation ref of a tip nobody will import. The store is found
/// from the project row alone, so a failure to assemble the full [`Repo`]
/// still cleans up. A failed delete is logged and never replaces the reason
/// the act failed.
async fn discard_observation(orch: &Orchestrator, filing: &Filing) {
    let id = filing.contribution.contribution_id.clone();
    let store = match observation_store(orch, filing).await {
        Ok(store) => store,
        Err(error) => {
            tracing::warn!(contribution = %id, %error, "observation ref left: no store");
            return;
        }
    };
    let deleting = id.clone();
    if let Err(error) = super::blocking("observation cleanup", move || {
        cairn_core_base::jj::delete_contribution_observation(&store, &deleting)
    })
    .await
    {
        tracing::warn!(contribution = %id, %error, "observation ref not deleted");
    }
}

async fn observation_store(orch: &Orchestrator, filing: &Filing) -> Result<PathBuf, String> {
    let db = super::db(orch, filing).await?;
    let project = cairn_core_base::projects::crud::get_db(&db, &filing.project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the project this request belongs to no longer exists")?;
    Ok(cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        &PathBuf::from(&project.repo_path),
    ))
}

/// A `Done` adoption is decisive only while the round's execution is live and
/// the observation ref still names the accepted tip; it is then journalled
/// for preparation to read. Deleting the ref on a refusal is safe even when
/// another round now holds the PR: its own adopt dispatch, serialised after
/// this one by the consumer's gate, fetches the ref afresh. On success
/// the ref is left for the mint, which imports and deletes it; every failure
/// deletes it here.
pub(crate) async fn verify(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
    report: ConsumerReport,
) -> Result<ConsumerReport, String> {
    if report.outcome != RequestAttemptOutcome::Done {
        return Ok(report);
    }
    match verified(orch, context, filing, accepted).await {
        Ok(()) => Ok(report),
        Err(why) => {
            discard_observation(orch, filing).await;
            Err(why)
        }
    }
}

async fn verified(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> Result<(), String> {
    round_stands(orch, filing, false).await?;
    let repo = repo(orch, filing).await?;
    let observation =
        cairn_core_base::jj::contribution_observation_ref(&filing.contribution.contribution_id);
    let checkout = repo.checkout.clone();
    let held = super::blocking("observation read", move || {
        super::git(
            &checkout,
            &["rev-parse", "--verify", "--quiet", &observation],
        )
    })
    .await
    .unwrap_or_default();
    if held != accepted.expected_old {
        return Err(format!(
            "the observed fork tip is {} rather than the accepted {}",
            if held.is_empty() {
                "absent"
            } else {
                short(&held)
            },
            short(&accepted.expected_old)
        ));
    }
    let db = super::db(orch, filing).await?;
    super::journal(
        &db,
        context.acceptance(),
        filing,
        accepted.prior_branch_head.clone(),
        Some(accepted.expected_old.clone()),
        "done",
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moved_branch_is_named_without_suggesting_force() {
        let sentence = moved_outside("perf/x", &"a".repeat(40), &"b".repeat(40));
        assert_eq!(
            sentence,
            format!(
                "perf/x moved outside Cairn from {} to {}; this round starts from the new tip",
                "a".repeat(12),
                "b".repeat(12)
            )
        );
        assert!(!sentence.to_lowercase().contains("force"));
    }
}
