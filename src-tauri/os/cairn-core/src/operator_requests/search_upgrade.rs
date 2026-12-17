//! `search_upgrade`: Cairn asks the operator before it rebuilds the install's
//! search index onto the schema the running build serves.
//!
//! The request is install-scoped and filed by Cairn itself
//! ([`RequestKind::filed_by_cairn`]): at boot, and when base camps are told
//! about a rebuild, only while [`DbState::search_upgrade_pending`] holds. Its
//! target is [`DbState::SEARCH_UPGRADE_TARGET`], which is also its coalescing
//! key, so every filing for one target is one card. Ordinary search keeps
//! answering from the current generation the whole time:
//!
//! - **Defer** by leaving the card open. Nothing is built.
//! - **Decline** is final for that request. The next start of Cairn asks
//!   again while the upgrade is still pending.
//! - **Accept** with the operator credential. The claim moves the request to
//!   `acting` (the upgrade has started), and a task of its own, never the
//!   request-delivery loop, runs [`DbState::upgrade_search_index`]. `done`
//!   is reported only once the replacement is published and serving, with
//!   the target, the build that ran it and the document count. While it
//!   runs, the served request's `progress` names the rebuild's phase.
//!   `done` needs positive evidence ([`DbState::search_upgrade_published`]),
//!   never just the absence of a pending upgrade.
//! - **Restart while acting.** An interrupted upgrade is never restarted on
//!   its own: a full rebuild is long and memory-heavy, and may be what
//!   stopped the previous process. Boot recovery settles it `done` when the
//!   replacement was already published, and otherwise `failed` as
//!   interrupted, and files a fresh card for the operator to accept again.
//!
//! `docs/search.md` describes this lifecycle as the pattern for any update
//! that would otherwise interrupt the operator at boot.

use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::identity::PrincipalRef;
use cairn_common::requests::*;
use cairn_db::storage::requests as store;
use serde_json::{json, Value};

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;

pub(crate) const ACTOR: &str = "search.upgrade";
const KIND: &str = "search_upgrade";

/// The origin, wake destination and owner of every `search_upgrade`
/// contribution: the install's search corpus, which is what asks.
pub const ORIGIN: &str = "cairn://search";

const RATIONALE: &str = "Upgrade the search index to find verified operator words in chat. Ordinary search stays available during the rebuild and switches to the replacement once it is ready. In a benchmark with about a million documents, the rebuild took 19 minutes, peaked at 6.4 GB of memory, and needed 3.2 GB for the replacement on disk. Your time and resource use may differ. Leave this request open to defer.";

fn coalescing_key(target: &str) -> String {
    format!("{KIND}:{target}")
}

fn receipt_id(attempt_id: &str) -> String {
    format!("{KIND}:{attempt_id}")
}

/// Why the upgrade a card or acceptance names cannot be performed now.
fn standing(orch: &Orchestrator, target: &str) -> Result<(), String> {
    if target != DbState::SEARCH_UPGRADE_TARGET {
        return Err(format!(
            "this build upgrades search to {}, not {target}",
            DbState::SEARCH_UPGRADE_TARGET
        ));
    }
    if !orch.db.search_upgrade_pending() {
        return Err("search already serves this index schema; there is nothing to upgrade".into());
    }
    Ok(())
}

fn accepted_target(acceptance: &RequestAcceptance) -> Result<&str, String> {
    if acceptance.kind != RequestKind::SearchUpgrade || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for search_upgrade".into());
    }
    let target = acceptance
        .target
        .as_deref()
        .ok_or("a search_upgrade acceptance names its target")?;
    if acceptance.target_identity != target {
        return Err("the acceptance names another target than its identity".into());
    }
    Ok(target)
}

/// The requests for search upgrades that have not settled, newest first.
async fn unsettled(orch: &Orchestrator) -> Result<Vec<OperatorRequest>, String> {
    let mut out = Vec::new();
    for status in [
        RequestState::Acting,
        RequestState::Accepted,
        RequestState::Open,
    ] {
        out.extend(
            store::list_requests(
                &orch.db.local,
                crate::authorization::WORKSPACE_ID,
                &RequestFilter {
                    status: Some(status),
                    kind: Some(RequestKind::SearchUpgrade),
                    ..Default::default()
                },
                Some(20),
            )
            .await
            .map_err(|error| error.to_string())?,
        );
    }
    Ok(out)
}

/// The unsettled request for this build's target, if any: what the rebuilt
/// notice links to.
pub(crate) async fn current(orch: &Orchestrator) -> Result<Option<OperatorRequest>, String> {
    Ok(unsettled(orch)
        .await?
        .into_iter()
        .find(|request| request.target_identity == DbState::SEARCH_UPGRADE_TARGET))
}

/// File the request for this build's target when the upgrade is pending and
/// no unsettled request already asks for it, and return the one that does.
/// `None` when nothing is pending.
pub(crate) async fn ensure_filed(orch: &Orchestrator) -> Result<Option<OperatorRequest>, String> {
    if !orch.db.search_upgrade_pending() {
        return Ok(None);
    }
    if let Some(request) = current(orch).await? {
        return Ok(Some(request));
    }
    let target = DbState::SEARCH_UPGRADE_TARGET;
    let adapter = super::consumer(orch, RequestKind::SearchUpgrade).await?;
    adapter.facts(orch, None, Some(target)).await?;
    let contribution = RequestContribution {
        id: String::new(),
        request_id: String::new(),
        origin_uri: ORIGIN.into(),
        run_id: String::new(),
        principal: PrincipalRef::Machine {
            device_id: orch.anon_device_manager.device_id(),
        },
        wake_destination: ORIGIN.into(),
        owner_uri: ORIGIN.into(),
        answered_by_call: false,
        rationale: RATIONALE.into(),
        waiting: vec![],
        requirements: RequestRequirements::default(),
        minimum_target: None,
        normalized_target: json!({"target": target, "filing": {"target": target}}),
        active: true,
        satisfied_by_attempt: None,
        withdrawal: None,
        created_at: 0,
        filer_appearance: None,
    };
    let filed = store::file_system_request(
        &orch.db.local,
        &store::NormalizedRequest {
            workspace_id: crate::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::SearchUpgrade,
            target: Some(target.into()),
            target_identity: target.into(),
            coalescing_key: Some(coalescing_key(target)),
            contribution,
        },
        super::now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    super::delivery::kick();
    super::require_request(orch, &filed.request.id)
        .await
        .map(Some)
}

/// Withdraw every open card the running build can no longer perform: another
/// target's, or this target's once nothing is pending.
async fn withdraw_stale(orch: &Orchestrator) -> Result<(), String> {
    let pending = orch.db.search_upgrade_pending();
    for request in unsettled(orch).await? {
        let stale = request.target_identity != DbState::SEARCH_UPGRADE_TARGET || !pending;
        if request.state == RequestState::Open && stale {
            store::withdraw_selected_request(
                &orch.db.local,
                &request.id,
                store::WithdrawalSelection {
                    origin: ORIGIN.into(),
                    contribution_ids: request
                        .requesters
                        .iter()
                        .filter(|c| {
                            c.active && c.request_id == request.id && c.origin_uri == ORIGIN
                        })
                        .map(|c| c.id.clone())
                        .collect(),
                    attribution: RequestWithdrawal {
                        withdrawer_uri: ORIGIN.into(),
                        withdrawer_home: None,
                        reason: None,
                        at: super::now(),
                    },
                    parent: None,
                    interrupted: None,
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

/// What this boot owes the search upgrade, run once as a background task:
/// settle any upgrade a previous process left acting, withdraw cards this
/// build cannot perform, and ask for the upgrade while it is pending.
pub(crate) fn spawn_boot(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        if let Err(error) = boot(&orch).await {
            tracing::warn!(%error, "search upgrade request could not be reconciled at boot");
        }
    });
}

pub(crate) async fn boot(orch: &Orchestrator) -> Result<(), String> {
    recover(orch).await?;
    withdraw_stale(orch).await?;
    ensure_filed(orch).await.map(|_| ())
}

/// Settle every upgrade a previous process claimed and did not report,
/// without running it again (see the module docs).
pub(crate) async fn recover(orch: &Orchestrator) -> Result<(), String> {
    let adapter = orch.operator_requests.consumer(KIND)?;
    let _gate = adapter.exclusion().await;
    let attempts = store::unresolved_claims(&orch.db.local, RequestKind::SearchUpgrade)
        .await
        .map_err(|error| error.to_string())?;
    let mut first_error = None;
    for attempt in attempts
        .into_iter()
        .filter(|attempt| attempt.state == RequestState::Acting)
    {
        let result = async {
            let context = super::recover_claimed_request(
                orch,
                &attempt.authorization_event_id,
                &attempt.acceptance,
                adapter.clone(),
            )
            .await?;
            let target = accepted_target(context.acceptance())?.to_string();
            let outcome = if target == DbState::SEARCH_UPGRADE_TARGET
                && orch.db.search_upgrade_published()
            {
                Ok(Published {
                    documents: None,
                    recognized_after_restart: true,
                })
            } else {
                Err(match standing(orch, &target) {
                    Err(why) => format!("interrupted by a restart, and {why}"),
                    Ok(()) => "interrupted by a restart before the new index was published; nothing changed, and it is not restarted automatically".into(),
                })
            };
            report(orch, &context, &target, outcome).await
        }
        .await;
        if let Err(error) = result {
            first_error.get_or_insert(format!("attempt {}: {error}", attempt.id));
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// A published replacement: how many documents the rebuild wrote, unknown
/// when a restart came between the publication and its report.
struct Published {
    documents: Option<usize>,
    recognized_after_restart: bool,
}

/// The running build, as the report names who ran the upgrade.
fn build() -> Value {
    match crate::orchestrator::wakes::current_boot() {
        Some(boot) => json!({
            "version": boot.version,
            "buildId": boot.build_id,
            "sourceCommit": boot.source_commit,
        }),
        None => Value::Null,
    }
}

async fn report(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    target: &str,
    outcome: Result<Published, String>,
) -> Result<(), String> {
    let report = match outcome {
        Ok(published) => ConsumerReport {
            outcome: RequestAttemptOutcome::Done,
            document: json!({
                "target": target,
                "build": build(),
                "documents": published.documents,
                "recognizedAfterRestart": published.recognized_after_restart,
            }),
            settled: true,
            built_commit: None,
        },
        Err(error) => ConsumerReport {
            outcome: RequestAttemptOutcome::Failed,
            document: json!({
                "phase": "upgrade",
                "target": target,
                "build": build(),
                "error": error,
            }),
            settled: true,
            built_commit: None,
        },
    };
    context
        .report(orch, &receipt_id(&context.acceptance().attempt_id), report)
        .await
}

/// Run the accepted upgrade and report it. Holds the consumer's exclusion,
/// so recovery never observes this attempt while it is in flight.
async fn perform(orch: &Orchestrator, context: &AcceptedRequestContext) -> Result<(), String> {
    let target = accepted_target(context.acceptance())?.to_string();
    let outcome = match context.recheck(orch).await {
        Err(why) => Err(why),
        Ok(()) => match orch.db.upgrade_search_index().await {
            Ok(_) if !orch.db.search_upgrade_published() => {
                Err("the rebuild finished without publishing the new index".into())
            }
            Ok(count) => Ok(Published {
                documents: Some(count),
                recognized_after_restart: false,
            }),
            Err(error) => Err(error.to_string()),
        },
    };
    let failed = outcome.is_err();
    report(orch, context, &target, outcome).await?;
    if failed {
        // A failed upgrade publishes nothing; the operator may accept again.
        ensure_filed(orch).await?;
    }
    Ok(())
}

pub(crate) struct SearchUpgradeConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

/// Register the consumer, on every platform; the orchestrator does this as it
/// is built.
pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(SearchUpgradeConsumer {
            gate: Arc::new(tokio::sync::Mutex::new(())),
        }))
}

#[async_trait]
impl RequestConsumer for SearchUpgradeConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Some(self.gate.clone().lock_owned().await)
    }

    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    /// The rebuild's own phase while it runs in this process.
    fn progress(&self, orch: &Orchestrator) -> Option<String> {
        orch.db.search_upgrade_phase().map(str::to_string)
    }

    /// The card is the target; whether the upgrade can be performed now is
    /// the availability, so a card for a target this build does not serve, or
    /// one nothing is pending for, disables Accept.
    async fn facts(
        &self,
        orch: &Orchestrator,
        _request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let target = target.ok_or("a search_upgrade request names its target")?;
        standing(orch, target)?;
        Ok(ActorFacts {
            document: serde_json::to_value(SearchUpgradeFacts {
                target: target.into(),
            })
            .map_err(|error| error.to_string())?,
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
            upstream_contribution: None,
        })
    }

    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        standing(orch, accepted_target(acceptance)?)
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("search_upgrade has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("search_upgrade names no executor".into())
    }

    /// Success is the serving index itself: `done` only once a replacement
    /// generation is durably published and serving, whatever the report
    /// claims. An index that started out on the current schema is not one.
    async fn verify_report(
        &self,
        orch: &Orchestrator,
        _: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        if report.outcome == RequestAttemptOutcome::Done && !orch.db.search_upgrade_published() {
            return Err("a search upgrade is done only once its replacement serves search".into());
        }
        Ok(report)
    }

    /// The primitive has claimed the acceptance (the request is `acting`)
    /// and holds the exclusion; the rebuild runs on a task of its own that
    /// takes the exclusion once dispatch returns, so the request-delivery
    /// loop is never held for the length of a rebuild.
    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        accepted_target(context.acceptance())?;
        let (orch, context, gate) = (orch.clone(), context.clone(), self.gate.clone());
        cairn_common::task::spawn(async move {
            let _gate = gate.lock_owned().await;
            if let Err(error) = perform(&orch, &context).await {
                tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "search upgrade left unreported for boot recovery");
            }
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_common::protocol::CallbackRequest;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    /// An orchestrator whose search index serves the current schema, so no
    /// upgrade is pending.
    async fn fixture() -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("search-upgrade.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// A card filed for this build's target by an earlier boot, standing open.
    async fn standing_card(orch: &Orchestrator) -> OperatorRequest {
        let target = DbState::SEARCH_UPGRADE_TARGET;
        let filed = store::file_system_request(
            &orch.db.local,
            &store::NormalizedRequest {
                workspace_id: crate::authorization::WORKSPACE_ID.into(),
                kind: RequestKind::SearchUpgrade,
                target: Some(target.into()),
                target_identity: target.into(),
                coalescing_key: Some(coalescing_key(target)),
                contribution: RequestContribution {
                    id: String::new(),
                    request_id: String::new(),
                    origin_uri: ORIGIN.into(),
                    run_id: String::new(),
                    principal: PrincipalRef::Machine {
                        device_id: "device".into(),
                    },
                    wake_destination: ORIGIN.into(),
                    owner_uri: ORIGIN.into(),
                    answered_by_call: false,
                    rationale: RATIONALE.into(),
                    waiting: vec![],
                    requirements: RequestRequirements::default(),
                    minimum_target: None,
                    normalized_target: json!({"target": target, "filing": {"target": target}}),
                    active: true,
                    satisfied_by_attempt: None,
                    withdrawal: None,
                    created_at: 0,
                    filer_appearance: None,
                },
            },
            1,
        )
        .await
        .unwrap();
        filed.request
    }

    /// Only a pending upgrade is ever offered: with the index already on
    /// this build's schema, boot files nothing, withdraws a card an earlier
    /// boot left open, and a card cannot be accepted.
    #[tokio::test]
    async fn nothing_is_offered_while_nothing_is_pending() {
        let orch = fixture().await;
        assert!(!orch.db.search_upgrade_pending());
        assert!(ensure_filed(&orch).await.unwrap().is_none());

        let card = standing_card(&orch).await;
        let served = super::super::get(&orch, &card.id).await.unwrap().unwrap();
        assert!(!served.available);
        assert!(served
            .unavailable_reason
            .as_deref()
            .is_some_and(|why| why.contains("nothing to upgrade")));
        boot(&orch).await.unwrap();
        let after = store::get_request(&orch.db.local, &card.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.state, RequestState::Withdrawn);
        assert!(current(&orch).await.unwrap().is_none());
    }

    /// An agent cannot file the kind; only Cairn does.
    #[tokio::test]
    async fn the_generic_filing_refuses_the_kind() {
        let orch = fixture().await;
        let refused = super::super::file(
            &orch,
            &CallbackRequest {
                run_id: Some("run".into()),
                ..Default::default()
            },
            FileOperatorRequest {
                kind: RequestKind::SearchUpgrade,
                act: None,
                target: Some(json!(DbState::SEARCH_UPGRADE_TARGET)),
                rationale: "upgrade search please".into(),
                waiting: vec![],
                requirements: Default::default(),
            },
        )
        .await
        .unwrap_err();
        assert!(refused.contains("filed by Cairn itself"), "{refused}");
    }
}
