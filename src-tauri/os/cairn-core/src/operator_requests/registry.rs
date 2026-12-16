//! Closed request-kind policy and runner-owned consumer registration.
//!
//! A definition existing is not evidence that its physical consumer exists.
//! Empty adapter slots refuse work before persistence or authorization.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde_json::Value;

use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use crate::runs::branch::CommitRefusal;
use cairn_common::requests::{
    FencedCommandAcceptance, RequestAcceptance, RequestAttemptOutcome, RequestKind,
    UpstreamContributionAct,
};

pub const REGISTERED_KINDS: &[&str] = &[
    "rebuild",
    "lift_drain",
    "fenced_command",
    "secret_slot",
    "upstream_contribution",
    "create_thread",
    "search_upgrade",
    "grant",
    "create_bucket",
];

use cairn_common::identity::VerificationLevel;

#[derive(Debug, Clone, Copy)]
pub struct KindDefinition {
    pub name: &'static str,
    pub actor: &'static str,
    pub dependency: &'static str,
    pub verification_floor: VerificationLevel,
}

pub const DEFINITIONS: &[KindDefinition] = &[
    KindDefinition {
        name: "rebuild",
        actor: "devops.rebuild",
        dependency: "the macOS rebuild consumer, which only a macOS runner registers",
        verification_floor: RequestKind::Rebuild.verification_floor(),
    },
    KindDefinition {
        name: "lift_drain",
        actor: "execution.fleet",
        dependency: "cairn/6383 execution-owned generation-attributed FleetConfig drain adapter",
        verification_floor: RequestKind::LiftDrain.verification_floor(),
    },
    KindDefinition {
        name: "fenced_command",
        actor: super::fenced_command::ACTOR,
        dependency:
            "the fenced_command consumer, which dispatches through the fleet's operator-act path",
        verification_floor: RequestKind::FencedCommand.verification_floor(),
    },
    KindDefinition {
        name: "secret_slot",
        actor: super::secret_slot::ACTOR,
        dependency: "the secret_slot component, which publishes the card and answers it by supply",
        verification_floor: RequestKind::SecretSlot.verification_floor(),
    },
    KindDefinition {
        name: "upstream_contribution",
        actor: super::upstream_contribution::ACTOR,
        dependency: "the upstream_contribution consumer, which adopts a fork PR's tip and fast-forwards its head branch on origin",
        verification_floor: RequestKind::UpstreamContribution.verification_floor(),
    },
    KindDefinition {
        name: "create_thread",
        actor: super::create_thread::ACTOR,
        dependency: "the create_thread consumer, which births the accepted thread",
        verification_floor: RequestKind::CreateThread.verification_floor(),
    },
    KindDefinition {
        name: "search_upgrade",
        actor: super::search_upgrade::ACTOR,
        dependency: "the search_upgrade consumer, which every runner registers and which rebuilds the search index in process",
        verification_floor: RequestKind::SearchUpgrade.verification_floor(),
    },
    KindDefinition {
        name: "grant",
        actor: super::grant::ACTOR,
        dependency: "the grant consumer, which every runner registers and which mints the labelled rows the request froze",
        verification_floor: RequestKind::Grant.verification_floor(),
    },
    KindDefinition {
        name: "create_bucket",
        actor: super::create_bucket::ACTOR,
        dependency: "the create_bucket consumer, which every runner registers and which inserts the accepted bucket",
        verification_floor: RequestKind::CreateBucket.verification_floor(),
    },
];

pub fn definition(kind: &str) -> Result<&'static KindDefinition, String> {
    DEFINITIONS
        .iter()
        .find(|entry| entry.name == kind)
        .ok_or_else(|| {
            format!(
                "Unknown operator request kind '{kind}'; registered kinds: {}",
                REGISTERED_KINDS.join(", ")
            )
        })
}

/// Trusted source state comes from the registered runner component, never the
/// filing payload. A source stamp is read by the consumer's canonical reader.
pub(crate) use cairn_common::requests::ActorFacts;

#[derive(Debug, Clone)]
pub(crate) struct ExecutorTarget {
    pub uri: String,
    pub executor_id: String,
    pub drain_key: String,
}

/// A report is checked by the consumer against decisive physical evidence
/// before the primitive persists an outcome. It is not an agent JSON patch.
pub(crate) struct ConsumerReport {
    pub outcome: RequestAttemptOutcome,
    pub document: Value,
    pub settled: bool,
    /// Decisive artifact/boot evidence, verified by the registered consumer.
    pub built_commit: Option<String>,
}

/// Consumers provide facts and validate their physical snapshot, but cannot
/// create an acceptance. Dispatch receives only a checked acting reference,
/// never a bearer or caller-authored facts.
#[async_trait]
pub(crate) trait RequestConsumer: Send + Sync {
    fn kind(&self) -> &'static str;
    fn actor(&self) -> &'static str;
    /// Held by the primitive from before the DB claim until dispatch (and any
    /// report it makes) returns, and by the consumer's own reconciliation, so
    /// recovery can never observe a claim whose effect is still in flight.
    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        None
    }
    async fn availability(&self, orch: &Orchestrator) -> Result<(), String>;
    /// Where an accepted act stands while it runs, in the operator's words
    /// (a phase name, never an estimate). Served on each read of an accepted
    /// or acting request and never persisted; `None` when the consumer has
    /// nothing live to say.
    fn progress(&self, _orch: &Orchestrator) -> Option<String> {
        None
    }
    /// `target` is the request target as filed (or stored), so a consumer whose
    /// facts are per-target (lift_drain's executor) never needs mutable state
    /// to learn what a filing is about. Consumers with one global fact set
    /// ignore it.
    async fn facts(
        &self,
        orch: &Orchestrator,
        request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String>;
    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String>;
    async fn contains_commits(
        &self,
        orch: &Orchestrator,
        candidate: &str,
        required: &[String],
    ) -> Result<(), String>;
    /// The full commit id `revision` names now in the store requests of this
    /// kind are judged against, by the resolver `?branch=` and `vcs/*` use: a
    /// full id, an unambiguous prefix, a branch or a node URI. Only a kind
    /// that takes commits overrides it.
    async fn resolve_commit(
        &self,
        _orch: &Orchestrator,
        _revision: &str,
    ) -> Result<String, CommitRefusal> {
        Err(CommitRefusal::Unresolvable(format!(
            "{} takes no commits",
            self.kind()
        )))
    }
    async fn executor_target(
        &self,
        orch: &Orchestrator,
        uri: &str,
    ) -> Result<ExecutorTarget, String>;
    async fn verify_report(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String>;
    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String>;
    /// A bounded, operator-proven request to stop an acting attempt. Consumers
    /// without a safe stop point refuse; a cancel never settles the attempt by
    /// itself, the actor's own outcome does.
    async fn cancel(
        &self,
        _orch: &Orchestrator,
        _context: &AcceptedRequestContext,
        _operator: &cairn_common::identity::PrincipalRef,
    ) -> Result<(), String> {
        Err(format!("{} has no bounded cancel", self.kind()))
    }
    /// An operator-proven request that an acting attempt stop waiting and go
    /// on. Only a consumer with a wait the operator may end answers it.
    async fn proceed(
        &self,
        _orch: &Orchestrator,
        _context: &AcceptedRequestContext,
        _operator: &cairn_common::identity::PrincipalRef,
    ) -> Result<(), String> {
        Err(format!("{} has no wait to end", self.kind()))
    }
}

/// Registration is runner code, never a resource mutation, plugin payload or
/// agent-selected actor. No production adapter is installed by the primitive.
#[derive(Default)]
pub struct RequestRegistry {
    adapters: RwLock<BTreeMap<&'static str, Arc<dyn RequestConsumer>>>,
    /// Held by every carry evaluation (`carry::evaluate`), so two never
    /// measure and write for one interrupted acceptance at once.
    carry_gate: tokio::sync::Mutex<()>,
}

impl RequestRegistry {
    pub(crate) fn carry_gate(&self) -> &tokio::sync::Mutex<()> {
        &self.carry_gate
    }

    pub(crate) fn register(&self, adapter: Arc<dyn RequestConsumer>) -> Result<(), String> {
        let entry = definition(adapter.kind())?;
        if entry.actor != adapter.actor() {
            return Err(format!(
                "{} is registered to actor {}, not {}",
                entry.name,
                entry.actor,
                adapter.actor()
            ));
        }
        let mut adapters = self
            .adapters
            .write()
            .map_err(|_| "Operator request registry is unavailable")?;
        if adapters.contains_key(entry.name) {
            return Err(format!("{} already has a registered consumer", entry.name));
        }
        adapters.insert(entry.name, adapter);
        Ok(())
    }

    pub(crate) fn consumer(&self, kind: &str) -> Result<Arc<dyn RequestConsumer>, String> {
        let entry = definition(kind)?;
        self.adapters
            .read()
            .map_err(|_| "Operator request registry is unavailable")?
            .get(entry.name)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "{} is UNAVAILABLE: requires {}",
                    entry.name, entry.dependency
                )
            })
    }

    pub fn unavailable_reason(&self, kind: &str) -> Option<String> {
        self.consumer(kind).err()
    }
}

/// The digest an acceptance's binding names. A `fenced_command` act binds each
/// field of its frozen act and executor witness through the canonical encoder,
/// so the binding names the machine, the measurement and the exact bytes. An
/// `upstream_contribution` act binds, the same way, the act, the PR, origin,
/// the ref, the tip it moves from, the head and tree it pushes, the refspec,
/// and the prior branch head an adoption continues.
pub(crate) fn act_digest(
    kind: RequestKind,
    target: Option<&str>,
    fenced: Option<&FencedCommandAcceptance>,
    contribution: Option<&UpstreamContributionAct>,
) -> cairn_common::authorization::ActDigest {
    cairn_common::authorization::ActDigest::of(kind.as_str(), |encoder| {
        encoder.field("target", target.unwrap_or(""));
        // Absent for every other kind, whose digest is unchanged.
        if let Some(act) = contribution {
            let UpstreamContributionAct {
                act,
                upstream_full_name,
                pr_number,
                origin_repository,
                head_ref,
                expected_old,
                new_head,
                new_tree,
                refspec,
                prior_branch_head,
            } = act;
            encoder.field("contribution_act", act.as_str());
            encoder.field("upstream_full_name", upstream_full_name);
            encoder.field("pr_number", &pr_number.to_string());
            encoder.field("origin_repository", origin_repository);
            encoder.field("head_ref", head_ref);
            encoder.field("expected_old", expected_old);
            encoder.field("new_head", new_head.as_deref().unwrap_or(""));
            encoder.field("new_tree", new_tree.as_deref().unwrap_or(""));
            encoder.field("refspec", refspec.as_deref().unwrap_or(""));
            encoder.field(
                "prior_branch_head",
                prior_branch_head.as_deref().unwrap_or(""),
            );
        }
        if let Some(fenced) = fenced {
            let (act, witness) = (&fenced.act, &fenced.witness);
            encoder.field("executor_id", &act.executor_id);
            encoder.field("device_id", &act.device_id);
            encoder.field("project_id", &act.project_id);
            encoder.field("branch", &act.branch);
            encoder.field("commit", &act.commit);
            encoder.field("cwd", &act.cwd);
            encoder.field("command", &act.command);
            encoder.field("timeout_ms", &act.timeout_ms.to_string());
            encoder.field("node", &act.node);
            encoder.field(
                "connection_generation",
                &witness.connection_generation.to_string(),
            );
            encoder.field("executor_build_id", &witness.executor_build_id);
            encoder.field("boot_generation", &witness.boot_generation);
            encoder.field("floor_fingerprint", &witness.floor_fingerprint);
            encoder.field(
                "floor_measured_at_unix_ms",
                &witness.floor_measured_at_unix_ms.to_string(),
            );
            encoder.field("scratch_head", fenced.scratch_head.as_deref().unwrap_or(""));
            // Bound beside the target that already encodes it, so the
            // binding names the declaration's commit and digest by field.
            // Absent for a raw act, whose digest is unchanged.
            if let Some(declared) = &act.declaration {
                encoder.field(
                    "declaration",
                    &serde_json::to_string(declared).unwrap_or_default(),
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contribution() -> UpstreamContributionAct {
        UpstreamContributionAct {
            act: cairn_common::requests::ContributionAct::Update,
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            origin_repository: "bleugreen/omlx".into(),
            head_ref: "refs/heads/perf/x".into(),
            expected_old: "a".repeat(40),
            new_head: Some("b".repeat(40)),
            new_tree: Some("c".repeat(40)),
            refspec: Some(format!("{}:refs/heads/perf/x", "b".repeat(40))),
            prior_branch_head: Some("d".repeat(40)),
        }
    }

    /// Changing any one field of an `upstream_contribution` act changes the
    /// digest, so an acceptance names exactly one push or adoption.
    #[test]
    fn the_contribution_digest_binds_every_field() {
        let kind = RequestKind::UpstreamContribution;
        let base = contribution();
        let digest = |act: &UpstreamContributionAct| act_digest(kind, Some("t"), None, Some(act));
        let mutations: Vec<fn(&mut UpstreamContributionAct)> = vec![
            |a| a.act = cairn_common::requests::ContributionAct::Adopt,
            |a| a.upstream_full_name = "other/omlx".into(),
            |a| a.pr_number = 5781,
            |a| a.origin_repository = "other/fork".into(),
            |a| a.head_ref = "refs/heads/perf/y".into(),
            |a| a.expected_old = "e".repeat(40),
            |a| a.new_head = Some("e".repeat(40)),
            |a| a.new_tree = Some("e".repeat(40)),
            |a| a.refspec = Some("+x:refs/heads/perf/x".into()),
            |a| a.prior_branch_head = None,
        ];
        // One mutation per field: a new field fails this count until bound.
        let UpstreamContributionAct { .. } = base.clone();
        assert_eq!(mutations.len(), 10);
        for mutate in mutations {
            let mut changed = base.clone();
            mutate(&mut changed);
            assert_ne!(digest(&changed), digest(&base), "{changed:?}");
        }
        assert_ne!(
            digest(&base),
            act_digest(kind, Some("t"), None, None),
            "an acceptance without its act binds nothing it could push"
        );
        assert_eq!(
            act_digest(RequestKind::Rebuild, None, None, None),
            act_digest(RequestKind::Rebuild, None, None, None)
        );
    }

    #[test]
    fn unknown_kind_names_the_closed_registry() {
        let error = definition("shell").unwrap_err();
        for name in REGISTERED_KINDS {
            assert!(error.contains(name));
        }
    }
}
