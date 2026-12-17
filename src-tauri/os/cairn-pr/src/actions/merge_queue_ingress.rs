//! Where a merge request becomes a merge-queue check-in (docs/checks.md,
//! "Harness: check-in, freeze and outcomes").
//!
//! An agent's, coordinator's or recipe's merge of a PR targeting the project's
//! default branch checks the head in instead of landing it, once the queue is
//! open to the project ([`ingress::queue_open`]). The operator's merge stays
//! direct, ungated and textless, and withdraws any active entry first. Children
//! landing on integration branches never enter the queue. A reviewer's
//! `approved` verdict is code-review approval; only an explicit merge request
//! checks a head in.

use cairn_core::internal::orchestrator::merge_queue::ingress;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::context::MergeMrContext;
use cairn_db::storage::merge_queue::WithdrawReason;
use cairn_db::storage::LocalDb;

use super::PrResolutionAttribution;

/// Who is asking for the merge, as the queue sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Requester {
    /// An agent's or a recipe's merge: it checks in where the queue is open.
    Queued,
    /// The operator's direct merge: it lands, after withdrawing any entry.
    Operator,
    /// Anything else lands as it always has.
    Direct,
}

pub(super) fn requester(attribution: Option<&PrResolutionAttribution>) -> Requester {
    match attribution {
        Some(a) if a.actor_kind == "agent" => Requester::Queued,
        Some(a) if a.actor_kind == "internal" && a.surface == "recipe-merge-action" => {
            Requester::Queued
        }
        Some(a) if a.actor_kind == "operator-ui" => Requester::Operator,
        _ => Requester::Direct,
    }
}

/// The text the authorization names its requester by.
fn requester_ref(attribution: &PrResolutionAttribution) -> String {
    attribution
        .actor_identity
        .clone()
        .unwrap_or_else(|| attribution.surface.to_string())
}

/// What a merge request comes to before anything lands.
pub(super) enum Route {
    /// Land as before.
    Land,
    /// Answered by the queue: checked in, or refused with nothing written.
    Answered(Result<String, String>),
}

/// Decide whether `merge_context`'s merge lands or checks in, and check it in
/// when it does. The operator's merge withdraws any active entry here and
/// lands; that lookup is never a gate, and its failure is only logged.
pub(super) async fn route(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_context: &MergeMrContext,
    resolved_default: &str,
    attribution: Option<&PrResolutionAttribution>,
) -> Route {
    let Some(issue_id) = merge_context.issue_id.as_deref() else {
        return Route::Land;
    };
    match requester(attribution) {
        Requester::Direct => Route::Land,
        Requester::Operator => {
            // A batch already admitted to publication answers `Publishing`
            // and stays: whichever push wins, the loser goes stale through
            // the landing leases, and the queue's receipt for an already
            // merged PR changes nothing.
            ingress::withdraw_issue_logged(
                orch,
                &merge_context.project_id,
                issue_id,
                ingress::EntryMatch::Branch(&merge_context.source_branch),
                WithdrawReason::OperatorDirectMerge,
            )
            .await;
            Route::Land
        }
        Requester::Queued => {
            if merge_context.target_branch != resolved_default {
                return Route::Land;
            }
            let open = match ingress::queue_open(orch, &merge_context.project_id).await {
                Ok(open) => open,
                Err(why) => {
                    log::debug!(
                        "merge of {}: the merge queue is not open, landing directly: {why}",
                        merge_context.source_branch
                    );
                    return Route::Land;
                }
            };
            let attribution = attribution.expect("a queued requester has an attribution");
            Route::Answered(
                check_in(orch, db, merge_context, issue_id, &open, attribution)
                    .await
                    .map_err(|refusal| {
                        format!(
                            "Not checked in to the merge queue: {refusal}. Nothing was written."
                        )
                    }),
            )
        }
    }
}

/// The gates, in order: the head the issue's current submission names is
/// approved there, and every gate lane the queue does not run itself passed
/// there. Then the one check-in transaction.
async fn check_in(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_context: &MergeMrContext,
    issue_id: &str,
    open: &ingress::OpenQueue,
    attribution: &PrResolutionAttribution,
) -> Result<String, String> {
    let authorized = ingress::authorize(orch, db, &merge_context.project_id, issue_id).await?;
    let head = authorized.head().to_string();
    ingress::branch_gates_clear(orch, &authorized, &open.queue_lanes).await?;
    let authorization = authorized.merge_authorization(&requester_ref(attribution));
    let outcome = ingress::check_in_authorized(orch, db, &authorized, authorization, None)
        .await
        .map_err(|refused| refused.to_string())?;
    Ok(ingress::checked_in_reply(&outcome, &head))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agents_and_recipes_queue_the_operator_lands_and_the_rest_are_unchanged() {
        let agent = PrResolutionAttribution::agent("cairn://p/x/1/1/builder".into());
        let recipe = PrResolutionAttribution::internal("recipe-merge-action", "run-1");
        let other = PrResolutionAttribution::internal("something-else", "run-1");
        let operator = PrResolutionAttribution::operator_ui();
        assert_eq!(requester(Some(&agent)), Requester::Queued);
        assert_eq!(requester(Some(&recipe)), Requester::Queued);
        assert_eq!(requester(Some(&operator)), Requester::Operator);
        assert_eq!(requester(Some(&other)), Requester::Direct);
        assert_eq!(requester(None), Requester::Direct);
    }
}
