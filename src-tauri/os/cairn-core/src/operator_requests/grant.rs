//! `grant`: an agent asks the operator for a standing grant of reach (tenet
//! 1531), a host it logs in to or a signed-in tool, under a label its
//! holder's runs then cite with `run`'s `grants`.
//!
//! Filing resolves the ask once and freezes it into the request's canonical
//! target ([`GrantAct`]): the executor's triple, each reach's widening, the
//! tool account the executor observes, the holder and the lifetime. The card
//! prints only that act, the press signs its material projection, and
//! acceptance mints exactly its rows. Nothing is resolved again: the facts
//! and every snapshot check confirm that what was frozen still holds (the
//! same device, the same observed account, an executor that carries the
//! widening) and refuse when it does not, so the agent files again rather
//! than the operator's press silently binding something else.

use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::authorization::{
    AuthorityAction, AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet,
    AuthorityGrant, AuthorityLifetime, AuthorityPrincipal, AuthorityProvenance, AuthorityScope,
};
use cairn_common::executor_protocol::{ExecutorInspection, PeerFeature, PeerProtocol};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_common::standing_grant::{
    self as model, GrantAct, GrantExecutor, GrantHolder, GrantLifetime, ReachAsk, ReachKind,
    ReachWidening, ResolvedReach,
};
use cairn_db::storage::authority as grants_store;
use cairn_db::storage::requests as store;
use serde_json::{json, Map, Value};

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, RowExt};

pub(crate) const ACTOR: &str = "harness.grants";
const KIND: &str = "grant";
/// The keys a `grant` filing carries flat beside `kind` and `rationale`.
const FLAT_KEYS: [&str; 4] = ["label", "reach", "lifetime", "executor"];
const SHAPE: &str = "a grant filing is {kind:\"grant\", label, reach:[{kind:\"host\", account:\"user@host\"} | {kind:\"tool\", tool:\"gh\", account?}], lifetime?: \"always\"|\"once\", executor?, rationale}";

/// What a filing names, before Cairn resolves it.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct GrantTarget {
    label: String,
    reach: Vec<Value>,
    #[serde(default)]
    lifetime: Option<GrantLifetime>,
    #[serde(default)]
    executor: Option<String>,
}

/// Lift a `grant` filing's flat keys into its `target`, so the shared filing
/// record keeps refusing every stray key. Other kinds pass untouched.
pub(crate) fn lift_filing(payload: &mut Value) -> Result<(), String> {
    if payload.get("kind").and_then(Value::as_str) != Some(KIND) {
        return Ok(());
    }
    let Some(filing) = payload.as_object_mut() else {
        return Ok(());
    };
    let mut target = match filing.remove("target") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(target)) => target,
        Some(_) => return Err(format!("a grant's keys sit beside kind; {SHAPE}")),
    };
    for key in FLAT_KEYS {
        if let Some(value) = filing.remove(key) {
            if target.get(key).is_some_and(|given| *given != value) {
                return Err(format!("`{key}` and `target.{key}` differ; {SHAPE}"));
            }
            target.insert(key.into(), value);
        }
    }
    filing.insert("target".into(), Value::Object(target));
    Ok(())
}

fn parse_target(raw: Option<&Value>) -> Result<GrantTarget, String> {
    let raw = raw.ok_or_else(|| format!("a grant names its label and reach; {SHAPE}"))?;
    serde_json::from_value(raw.clone()).map_err(|error| format!("{error}; {SHAPE}"))
}

/// One reach as filed, refusing the kinds this version does not grant with
/// what to do instead.
fn parse_reach(raw: &Value) -> Result<ReachAsk, String> {
    match raw.get("kind").and_then(Value::as_str) {
        Some("folder") | Some("device") => Err(
            "a folder or device grant is not available yet; a host login (`host`) and a signed-in tool (`tool`) are. For a path this work needs now, file a run request".into(),
        ),
        Some("processes") => Err(
            "a grant to inspect the machine's processes is not available yet; file a run request for `ps` or `sample`".into(),
        ),
        _ => serde_json::from_value(raw.clone()).map_err(|error| format!("{error}; {SHAPE}")),
    }
}

/// The canonical stored target: one encoding, so the store, the digest and
/// the coalescing key all name the same bytes.
pub fn encode_act(act: &GrantAct) -> Result<String, String> {
    serde_json::to_string(act).map_err(|error| format!("the grant act is unencodable: {error}"))
}

pub fn decode_act(target: Option<&str>) -> Result<GrantAct, String> {
    let target = target.ok_or("a grant request names its frozen act")?;
    let act: GrantAct = serde_json::from_str(target)
        .map_err(|error| format!("the grant act is unreadable: {error}"))?;
    if encode_act(&act)? != target {
        return Err("the grant act is not in canonical form".into());
    }
    Ok(act)
}

/// Two filings coalesce exactly when their frozen acts are equal.
pub(crate) fn coalescing_key(encoded: &str) -> String {
    use sha2::Digest;
    format!("{KIND}:{:x}", sha2::Sha256::digest(encoded.as_bytes()))
}

/// The executor a grant lives on, as the registry and its link describe it now.
pub(crate) struct LiveExecutor {
    pub executor_id: String,
    pub device_id: String,
    pub name: String,
    pub peer: Option<PeerProtocol>,
    pub containment: Option<cairn_common::executor_protocol::ContainmentObservations>,
}

impl LiveExecutor {
    fn of(inspection: ExecutorInspection) -> Self {
        let health = inspection.health;
        Self {
            executor_id: health.identity.executor_id.clone(),
            device_id: health.identity.device_id.clone(),
            name: inspection.name,
            peer: inspection.protocol_version.and_then(PeerProtocol::accept),
            containment: health.advertisement.capabilities.containment,
        }
    }

    /// Refuse an executor that would drop a cited widening.
    pub(crate) fn carries_grants(&self) -> Result<(), String> {
        match self.peer {
            Some(peer) if peer.supports(PeerFeature::StandingGrants) => Ok(()),
            Some(peer) => Err(format!(
                "{}'s executor speaks protocol {peer}, which predates {} (v{}), so it would run a cited batch without the grant. It can hold grants once it updates",
                self.name,
                PeerFeature::StandingGrants.describe(),
                PeerFeature::StandingGrants.since()
            )),
            None => Ok(()),
        }
    }

    /// The account `provider`'s login selects on this machine, as its
    /// executor asserts it. Missing is a refusal, never "any account".
    pub(crate) fn observed_account(&self, provider: &str) -> Result<String, String> {
        let label = model::withheld_provider(provider)
            .map(|tool| tool.tool)
            .unwrap_or(provider);
        let containment = self.containment.as_ref().ok_or_else(|| {
            format!(
                "{} has reported no measurements yet, so which account `{label}` acts as there cannot be observed",
                self.name
            )
        })?;
        containment
            .signed_in_account(provider)
            .map(str::to_string)
            .map_err(|why| {
                format!(
                    "which account `{label}` acts as on {} cannot be observed: {why}",
                    self.name
                )
            })
    }
}

/// The live state of the executor with this stable id, or why there is none.
pub(crate) fn live_executor(
    orch: &Orchestrator,
    executor_id: &str,
) -> Result<LiveExecutor, String> {
    orch.fleet
        .inspect_executors(crate::fleet::unix_time_ms())
        .into_iter()
        .find(|inspection| inspection.health.identity.executor_id == executor_id)
        .map(LiveExecutor::of)
        .ok_or_else(|| {
            format!(
                "{} is not connected, so what it holds cannot be observed",
                crate::fleet::management::public_name(orch, executor_id)
            )
        })
}

async fn project_key(orch: &Orchestrator, project_id: &str) -> Result<String, String> {
    orch.db
        .local
        .query_opt(
            "SELECT key FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project_id} does not exist"))
}

/// Resolve and freeze a filing into the act the card shows and acceptance
/// mints. Refuses, before anything is persisted, a reach the asking run
/// already has, a label its holder holds for something else, an account the
/// executor does not observe, and an executor that cannot carry a grant.
pub(crate) async fn freeze(
    orch: &Orchestrator,
    request: &CallbackRequest,
    raw: Option<&Value>,
) -> Result<GrantAct, String> {
    let target = parse_target(raw)?;
    model::validate_label(&target.label)?;
    if target.reach.is_empty() || target.reach.len() > model::MAX_REACHES {
        return Err(format!(
            "a grant names between one and {} reaches; {SHAPE}",
            model::MAX_REACHES
        ));
    }
    let asks = target
        .reach
        .iter()
        .map(parse_reach)
        .collect::<Result<Vec<_>, _>>()?;
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let resolution = crate::runs::branch::resolve_current_for_read(orch, request).await?;
    let project_id = resolution.project_id;
    let project_key = project_key(orch, &project_id).await?;
    let executor_id = match target.executor.as_deref() {
        Some(reference) => crate::fleet::management::resolve_executor_reference(orch, reference)?,
        None => crate::fleet::desktop_executor().to_string(),
    };
    let live = live_executor(orch, &executor_id)?;
    live.carries_grants()?;
    // A run whose fence is `allow` already reaches every host and login the
    // operator's account can; a grant would add only a card.
    if matches!(
        crate::authorization::fence::resolve_fence_policy(orch, Some(&agent.run_id)).await,
        Some(crate::models::Fence::Allow)
    ) {
        return Err(format!(
            "Nothing was filed: your fence is `allow`, so your runs already reach this on any machine. Run the command on {} with run({{executor:{{name:\"{}\"}}, commands:[...]}}).",
            live.name, live.name
        ));
    }
    let executor = GrantExecutor {
        runner_device_id: orch.anon_device_manager.device_id().to_string(),
        executor_id: live.executor_id.clone(),
        device_id: live.device_id.clone(),
    };
    let mut reach = Vec::new();
    for ask in asks {
        reach.push(resolve_reach(&live, &executor, ask)?);
    }
    let lifetime = target.lifetime.unwrap_or_default();
    let holder = match lifetime {
        GrantLifetime::Always => GrantHolder::Project {
            project_id: project_id.clone(),
        },
        GrantLifetime::Once => GrantHolder::Run {
            project_id: project_id.clone(),
            run_id: agent.run_id.clone(),
        },
    };
    let act = GrantAct {
        label: target.label,
        project_id,
        project_key,
        lifetime,
        holder,
        machine: live.name.clone(),
        reach,
        asker_node: agent.home,
    };
    if act.widening().is_none() {
        return Err("every reach in one grant lives on one machine".into());
    }
    refuse_held(orch, &act, &agent.run_id).await?;
    Ok(act)
}

fn resolve_reach(
    live: &LiveExecutor,
    executor: &GrantExecutor,
    ask: ReachAsk,
) -> Result<ResolvedReach, String> {
    match ask {
        ReachAsk::Host { account } => {
            model::validate_host_account(&account)?;
            Ok(ResolvedReach {
                kind: ReachKind::Host,
                provider: model::SSH_PROVIDER.into(),
                account,
                tool: None,
                widening: ReachWidening {
                    executor: executor.clone(),
                    home_reads: vec![model::SSH_HOME_READ.into()],
                    lifted_logins: Vec::new(),
                },
            })
        }
        ReachAsk::Tool { tool, account } => {
            let signed_in = model::withheld_tool(&tool).ok_or_else(|| {
                format!(
                    "`{tool}` is not a signed-in tool fenced runs are withheld, so a grant has nothing to lift: run it as you would any command"
                )
            })?;
            let observed = live.observed_account(signed_in.provider)?;
            if let Some(claimed) = account.filter(|claimed| *claimed != observed) {
                return Err(format!(
                    "`{}` on {} is signed in as {observed}, not {claimed}; a grant names the account the machine observes, never one a filing claims",
                    signed_in.tool, live.name
                ));
            }
            Ok(ResolvedReach {
                kind: ReachKind::Tool,
                provider: signed_in.provider.into(),
                account: observed,
                tool: Some(signed_in.tool.into()),
                widening: ReachWidening {
                    executor: executor.clone(),
                    home_reads: Vec::new(),
                    lifted_logins: vec![signed_in.provider.into()],
                },
            })
        }
    }
}

/// Refuse a filing whose reach the asking run's holder already holds, saying
/// which label to cite, and one whose label its holder holds for another
/// reach.
async fn refuse_held(orch: &Orchestrator, act: &GrantAct, run_id: &str) -> Result<(), String> {
    let held = grants_store::reach_grants_for_project(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &act.project_id,
        false,
    )
    .await
    .map_err(|error| error.to_string())?;
    let holds = |row: &grants_store::ReachGrantRow| {
        row.grant.constraints.holder().is_some_and(|holder| {
            holder.covers(&model::HolderFacts {
                project_id: act.project_id.clone(),
                run_id: run_id.to_string(),
                thread_id: None,
                issue: None,
            })
        })
    };
    let covering: Vec<&str> = act
        .reach
        .iter()
        .filter_map(|reach| {
            held.iter()
                .find(|row| {
                    holds(row)
                        && row.grant.scope.place == reach.place()
                        && row.widening.fingerprint() == reach.widening.fingerprint()
                })
                .map(|row| row.label.as_str())
        })
        .collect();
    if covering.len() == act.reach.len() {
        let mut labels: Vec<&str> = covering;
        labels.sort();
        labels.dedup();
        let cite = labels
            .iter()
            .map(|label| format!("\"{label}\""))
            .collect::<Vec<_>>()
            .join(",");
        return Err(format!(
            "Nothing was filed: {} already holds this on {}. Cite it: run({{grants:[{cite}], commands:[...]}}).",
            act.project_key, act.machine
        ));
    }
    let key = act.holder.key();
    if let Some(row) = held
        .iter()
        .find(|row| row.holder_key == key && row.label == act.label)
    {
        return Err(format!(
            "Nothing was filed: {} already holds the label `{}` for {}. Choose another label, or ask the operator to revoke it at {}.",
            act.project_key,
            act.label,
            row.grant.scope.shorthand(),
            crate::authorization::revoke::OPERATOR_REVOKE_SURFACE
        ));
    }
    Ok(())
}

/// Whether the frozen act still describes what would be minted now: the
/// executor connected with the same device, able to carry a grant, and every
/// tool reach's account still the one observed at filing. Any difference is
/// a refusal naming it; nothing is re-resolved.
pub(crate) fn recheck(orch: &Orchestrator, act: &GrantAct) -> Result<(), String> {
    let executor = act.executor().ok_or("the grant names no reach")?;
    let live = live_executor(orch, &executor.executor_id)?;
    recheck_against(
        act,
        &live,
        &orch.anon_device_manager.device_id().to_string(),
    )
}

/// [`recheck`] against an executor's state as read.
fn recheck_against(act: &GrantAct, live: &LiveExecutor, runner_device: &str) -> Result<(), String> {
    let executor = act.executor().ok_or("the grant names no reach")?;
    if live.device_id != executor.device_id || runner_device != executor.runner_device_id {
        return Err(format!(
            "{} now presents a different device than the one this grant was filed for. Decline it, and the agent files again",
            live.name
        ));
    }
    live.carries_grants()?;
    for reach in act
        .reach
        .iter()
        .filter(|reach| reach.kind == ReachKind::Tool)
    {
        let now = live.observed_account(&reach.provider)?;
        if now != reach.account {
            return Err(format!(
                "the login on {} moved from {} (when this was filed) to {now}, so this card no longer describes what would be granted. Decline it, and the agent files again",
                live.name, reach.account
            ));
        }
    }
    Ok(())
}

/// The card: the frozen act and the lines derived from it, or why it cannot
/// be accepted now.
pub(crate) async fn facts(orch: &Orchestrator, target: Option<&str>) -> Result<ActorFacts, String> {
    let act = decode_act(target)?;
    recheck(orch, &act)?;
    Ok(ActorFacts {
        document: serde_json::to_value(GrantFacts::of(act))
            .map_err(|error| format!("grant facts are unencodable: {error}"))?,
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

fn accepted_act(acceptance: &RequestAcceptance) -> Result<GrantAct, String> {
    if acceptance.kind != RequestKind::Grant || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for grant".into());
    }
    let act = decode_act(acceptance.target.as_deref())?;
    if acceptance.target_identity != act.target_identity() {
        return Err("the acceptance names another label or holder than its act".into());
    }
    Ok(act)
}

fn receipt_id(attempt_id: &str) -> String {
    format!("{KIND}:{attempt_id}")
}

/// The rows an acceptance mints: one per reach, each bound to the holder and
/// to the fingerprint of the widening stored beside it, attributed to the
/// operator who accepted with the asker as provenance.
pub(crate) fn rows_for(
    act: &GrantAct,
    attempt_id: &str,
    operator: &cairn_common::identity::PrincipalRef,
    appearance: &cairn_common::identity::AppearanceSnapshot,
    request_uri: &str,
    now: i64,
) -> Vec<(AuthorityGrant, ReachWidening)> {
    act.reach
        .iter()
        .enumerate()
        .map(|(index, reach)| {
            let grant = AuthorityGrant {
                id: format!("{attempt_id}:{index}"),
                scope: AuthorityScope::new(reach.place(), AuthorityAction::Run),
                principal: AuthorityPrincipal {
                    node_uri: Some(act.asker_node.clone()),
                    ..Default::default()
                },
                audience: AuthorityAudience {
                    workspace_id: crate::authorization::WORKSPACE_ID.into(),
                    project_id: Some(act.project_id.clone()),
                    executor_id: Some(reach.widening.executor.executor_id.clone()),
                    device_id: Some(reach.widening.executor.device_id.clone()),
                },
                lifetime: AuthorityLifetime::Standing,
                constraints: AuthorityConstraintSet::new(vec![
                    AuthorityConstraint::Holder {
                        holder: act.holder.clone(),
                    },
                    AuthorityConstraint::Widening {
                        fingerprint: reach.widening.fingerprint(),
                    },
                ]),
                provenance: AuthorityProvenance {
                    issuer: "grant_request".into(),
                    decision_actor: Some(operator.clone()),
                    appearance_snapshot: Some(appearance.clone()),
                    approver: None,
                    request_uri: Some(request_uri.to_string()),
                    node_uri: Some(act.asker_node.clone()),
                    rationale: None,
                    delegated_from: Vec::new(),
                },
                created_at: now,
                expires_at: None,
                consumed_at: None,
                revoked_at: None,
                lapsed_at: None,
            };
            (grant, reach.widening.clone())
        })
        .collect()
}

/// Mint the act's rows and settle the attempt in one transaction, or settle
/// why nothing was minted.
async fn mint(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &GrantAct,
) -> Result<(), String> {
    let acceptance = context.acceptance().clone();
    if let Err(why) = recheck(orch, act) {
        return context
            .report(
                orch,
                &receipt_id(&acceptance.attempt_id),
                ConsumerReport {
                    outcome: RequestAttemptOutcome::Failed,
                    document: json!({"phase": "before_mint", "error": why}),
                    settled: true,
                    built_commit: None,
                },
            )
            .await;
    }
    let request_id = acceptance
        .request_ids
        .first()
        .cloned()
        .ok_or("the acceptance names no request")?;
    let request_uri = super::get(orch, &request_id)
        .await?
        .map(|request| request.uri)
        .unwrap_or_default();
    let now = super::now();
    let rows = rows_for(
        act,
        &acceptance.attempt_id,
        &acceptance.operator,
        &acceptance.appearance,
        &request_uri,
        now,
    );
    let claim = context.claim_id().to_string();
    let (act, holder_key) = (act.clone(), act.holder.key());
    orch.db
        .local
        .exclusive(move |conn| {
            let (rows, act, holder_key, claim, acceptance) = (
                rows.clone(),
                act.clone(),
                holder_key.clone(),
                claim.clone(),
                acceptance.clone(),
            );
            Box::pin(async move {
                let taken = grants_store::live_label_conn(
                    conn,
                    crate::authorization::WORKSPACE_ID,
                    &holder_key,
                    &act.label,
                )
                .await?;
                if !taken.is_empty() {
                    return Err(DbError::Row(format!(
                        "{} came to hold the label `{}` while this request waited; nothing was minted",
                        act.project_key, act.label
                    )));
                }
                let mut ids = Vec::new();
                for (grant, widening) in &rows {
                    grants_store::insert_reach_grant_conn(
                        conn,
                        grant,
                        &act.label,
                        &holder_key,
                        widening,
                    )
                    .await?;
                    ids.push(grant.id.clone());
                }
                store::report_request_conn(
                    conn,
                    &acceptance.attempt_id,
                    &claim,
                    &receipt_id(&acceptance.attempt_id),
                    RequestAttemptOutcome::Done,
                    super::scrub_document(json!({
                        "evidence": {"label": act.label, "grants": ids, "holder": holder_key},
                        "builtCommit": null
                    })),
                    true,
                    now,
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| match error {
            DbError::Row(why) => why,
            other => other.to_string(),
        })?;
    super::delivery::kick();
    Ok(())
}

pub(crate) struct GrantConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

/// Register the consumer; the orchestrator does this as it is built.
pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests.register(Arc::new(GrantConsumer {
        gate: Arc::new(tokio::sync::Mutex::new(())),
    }))
}

#[async_trait]
impl RequestConsumer for GrantConsumer {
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

    async fn facts(
        &self,
        orch: &Orchestrator,
        _request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        facts(orch, target).await
    }

    /// At acceptance, at claim, and on recovery: the frozen act still holds.
    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        recheck(orch, &accepted_act(acceptance)?)
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("grant has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("grant names its executor in its frozen act".into())
    }

    /// Only a refusal before the mint reports through the generic path; a
    /// mint's success is reported inside its own transaction.
    async fn verify_report(
        &self,
        _: &Orchestrator,
        _: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        if report.outcome != RequestAttemptOutcome::Failed || !report.settled {
            return Err("a grant's success is reported only with the rows it minted".into());
        }
        Ok(report)
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let act = accepted_act(context.acceptance())?;
        if let Err(why) = mint(orch, context, &act).await {
            context
                .report(
                    orch,
                    &receipt_id(&context.acceptance().attempt_id),
                    ConsumerReport {
                        outcome: RequestAttemptOutcome::Failed,
                        document: json!({"phase": "mint", "error": why}),
                        settled: true,
                        built_commit: None,
                    },
                )
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{ContainmentObservations, SignedInAccount};

    fn live(peer: u32, account: Result<&str, &str>) -> LiveExecutor {
        LiveExecutor {
            executor_id: "local".into(),
            device_id: "device".into(),
            name: "local".into(),
            peer: PeerProtocol::accept(peer),
            containment: Some(ContainmentObservations {
                executor_build_id: "b".into(),
                boot_generation: "g".into(),
                platform: None,
                current_fingerprints: Vec::new(),
                observations: Vec::new(),
                signed_in_accounts: vec![SignedInAccount {
                    provider: "github".into(),
                    account: account.ok().map(str::to_string),
                    unobservable: account.err().map(str::to_string),
                }],
            }),
        }
    }

    fn current() -> u32 {
        cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION
    }

    fn executor() -> GrantExecutor {
        GrantExecutor {
            runner_device_id: "runner".into(),
            executor_id: "local".into(),
            device_id: "device".into(),
        }
    }

    fn github_act(account: &str) -> GrantAct {
        let live = live(current(), Ok(account));
        let reach = resolve_reach(
            &live,
            &executor(),
            ReachAsk::Tool {
                tool: "gh".into(),
                account: None,
            },
        )
        .unwrap();
        GrantAct {
            label: "github".into(),
            project_id: "cairn".into(),
            project_key: "cairn".into(),
            lifetime: GrantLifetime::Always,
            holder: GrantHolder::Project {
                project_id: "cairn".into(),
            },
            machine: "local".into(),
            reach: vec![reach],
            asker_node: "cairn://p/cairn/1/1/builder".into(),
        }
    }

    /// The account is observed, never claimed: a claim that differs is
    /// refused naming both, and the frozen reach names the observed one.
    #[test]
    fn a_claimed_account_that_differs_from_the_observed_login_is_refused() {
        let live = live(current(), Ok("bleugreen"));
        let ask = |account: &str| ReachAsk::Tool {
            tool: "gh".into(),
            account: Some(account.into()),
        };
        let refused = resolve_reach(&live, &executor(), ask("someone")).unwrap_err();
        assert!(
            refused.contains("bleugreen") && refused.contains("someone"),
            "{refused}"
        );
        let reach = resolve_reach(&live, &executor(), ask("bleugreen")).unwrap();
        assert_eq!(reach.account, "bleugreen");
        assert_eq!(reach.widening.lifted_logins, vec!["github".to_string()]);
        assert!(resolve_reach(
            &live,
            &executor(),
            ReachAsk::Tool {
                tool: "aws".into(),
                account: None
            }
        )
        .is_err());
    }

    /// Missing is a refusal: an environment-token override, a pre-feature
    /// executor, and no measurements are each refused, never "any account".
    #[test]
    fn an_unobservable_account_and_a_pre_feature_executor_are_refused() {
        let overridden = live(
            current(),
            Err("the environment variable GH_TOKEN carries a token that overrides gh's own configuration"),
        );
        let refused = resolve_reach(
            &overridden,
            &executor(),
            ReachAsk::Tool {
                tool: "gh".into(),
                account: None,
            },
        )
        .unwrap_err();
        assert!(refused.contains("GH_TOKEN"), "{refused}");
        let older = live(PeerFeature::StandingGrants.since() - 1, Ok("bleugreen"));
        assert!(older.carries_grants().unwrap_err().contains("predates"));
        let mut unmeasured = live(current(), Ok("bleugreen"));
        unmeasured.containment = None;
        assert!(unmeasured.observed_account("github").is_err());
    }

    /// Identity condition 1: a login that moved between filing and acceptance
    /// refuses the acceptance; with nothing moved, the minted rows carry the
    /// stored act's reach and widening exactly.
    #[test]
    fn the_signed_resolution_is_what_gets_minted_or_nothing_is() {
        let act = github_act("bleugreen");
        let moved = recheck_against(&act, &live(current(), Ok("other")), "runner").unwrap_err();
        assert!(
            moved.contains("bleugreen") && moved.contains("other"),
            "{moved}"
        );
        assert!(recheck_against(&act, &live(current(), Ok("bleugreen")), "elsewhere").is_err());
        recheck_against(&act, &live(current(), Ok("bleugreen")), "runner").unwrap();

        let (principal, appearance) = super::super::create_thread::testing::operator();
        let rows = rows_for(
            &act,
            "attempt",
            &principal,
            &appearance,
            "cairn://requests/7",
            10,
        );
        assert_eq!(rows.len(), 1);
        let (grant, widening) = &rows[0];
        assert_eq!(widening, &act.reach[0].widening);
        assert_eq!(grant.scope.place, act.reach[0].place());
        assert_eq!(
            grant.constraints.widening_fingerprint(),
            Some(act.reach[0].widening.fingerprint().as_str())
        );
        assert_eq!(grant.constraints.holder(), Some(&act.holder));
        // The accepting operator is the decision actor; the asker is provenance.
        assert_eq!(grant.provenance.decision_actor.as_ref(), Some(&principal));
        assert_eq!(
            grant.provenance.node_uri.as_deref(),
            Some(act.asker_node.as_str())
        );
        assert_eq!(grant.principal.run_id, None);
        assert_eq!(grant.principal.actor, None);
    }

    #[test]
    fn a_flat_filing_lifts_into_its_target_and_other_kinds_pass() {
        let mut payload = json!({
            "kind": "grant", "rationale": "flash the board", "label": "sgpd-rig",
            "reach": [{"kind": "host", "account": "dev@bgcar"}]
        });
        lift_filing(&mut payload).unwrap();
        let target = parse_target(payload.get("target")).unwrap();
        assert_eq!(target.label, "sgpd-rig");
        assert_eq!(
            parse_reach(&target.reach[0]).unwrap(),
            ReachAsk::Host {
                account: "dev@bgcar".into()
            }
        );
        let mut other = json!({"kind": "rebuild", "label": "x"});
        lift_filing(&mut other).unwrap();
        assert_eq!(other, json!({"kind": "rebuild", "label": "x"}));
        for later in ["folder", "device", "processes"] {
            assert!(parse_reach(&json!({"kind": later, "path": "/x"}))
                .unwrap_err()
                .contains("not available yet"));
        }
    }
}
