//! Which contract an addressed artifact write takes: its schema, confirm
//! policy and handoff inputs. The write path validates against it and the read
//! path tells the agent about it, so both resolve here and cannot drift.

use crate::models::ConfirmPolicy;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, RowExt};

/// Resolve the artifact schema *shape* for a node (its own schema, else inherited
/// from a downstream context-edge target). `None` means no schema to validate
/// against.
async fn resolve_artifact_schema(
    orch: &Orchestrator,
    node_id: &str,
    execution_id: &str,
) -> Option<crate::models::OutputSchemaInfo> {
    let node_id = node_id.to_string();
    let execution_id = execution_id.to_string();
    let Ok(db) = cairn_core_base::routing::owning_db_for_execution(&orch.db, &execution_id).await
    else {
        return None;
    };
    db.read(|conn| {
        let node_id = node_id.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            crate::execution::jobs::find_downstream_artifact_schema_conn(
                conn,
                &node_id,
                &execution_id,
            )
            .await
        })
    })
    .await
    .ok()
    .flatten()
}

/// Whether the node publishes its PR mid-session. A read failure degrades to
/// `false`, the handoff contract every older snapshot keeps.
async fn resolve_is_delivery(orch: &Orchestrator, node_id: &str, execution_id: &str) -> bool {
    let node_id = node_id.to_string();
    let execution_id = execution_id.to_string();
    let Ok(db) = cairn_core_base::routing::owning_db_for_execution(&orch.db, &execution_id).await
    else {
        return false;
    };
    db.read(|conn| {
        let node_id = node_id.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            crate::execution::jobs::is_delivery_node_conn(conn, &node_id, &execution_id).await
        })
    })
    .await
    .unwrap_or(false)
}

/// Enumerate the node's `context-self` living-doc targets (name + schema) so a
/// ctx-self write can be routed to its own schema. Empty for non-recipe jobs.
async fn resolve_ctx_self_schemas(
    orch: &Orchestrator,
    node_id: &str,
    execution_id: &str,
) -> Vec<crate::models::OutputSchemaInfo> {
    let node_id = node_id.to_string();
    let execution_id = execution_id.to_string();
    let Ok(db) = cairn_core_base::routing::owning_db_for_execution(&orch.db, &execution_id).await
    else {
        return Vec::new();
    };
    db.read(|conn| {
        let node_id = node_id.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            crate::execution::jobs::resolve_ctx_self_schemas_conn(conn, &node_id, &execution_id)
                .await
        })
    })
    .await
    .unwrap_or_default()
}

/// The resolved artifact contract for an addressed name: which schema a write
/// validates against, plus the terminal-interrupt and confirm inputs. Resolving
/// this once keeps the read-side affordance (which schema the agent is told to
/// write) and the write-side validation (which schema is enforced) from drifting.
pub struct ResolvedArtifactContract {
    /// Confirm policy governing whether the written artifact auto-confirms.
    pub confirm_policy: ConfirmPolicy,
    /// Schema the addressed write validates against (`None` = no schema).
    pub validation_schema: Option<crate::models::OutputSchema>,
    /// What the addressed name is to this node.
    pub addressed: AddressedArtifact,
    /// Canonical name of the terminal (context-out) artifact, if any.
    pub terminal_name: Option<String>,
    /// Whether the terminal contract carries a schema.
    pub terminal_has_schema: bool,
    /// Names of the `context-self` living docs this node declares.
    pub context_self_names: Vec<String>,
    /// The node publishes its PR mid-session
    /// ([`crate::execution::jobs::is_delivery_node`]): writing its terminal
    /// artifact opens or updates the PR and never ends the turn.
    pub delivery: bool,
    /// The contract comes from a recipe node's own terminal artifact.
    pub recipe_terminal: bool,
}

impl ResolvedArtifactContract {
    pub fn is_ctx_self(&self) -> bool {
        self.addressed == AddressedArtifact::ContextSelf
    }

    /// Whether the addressed name is a resume gate: a `context-self` living
    /// doc under confirmPolicy `user`, whose every written version waits
    /// unconfirmed and parks its producer's `write` until the gate owner
    /// answers ([`crate::execution::gates::resume_gate`]).
    pub fn is_resume_gate(&self) -> bool {
        self.is_ctx_self() && matches!(self.confirm_policy, ConfirmPolicy::User)
    }
}

/// What an addressed artifact name is to the node that would hold it. The one
/// discriminator both the read-side affordance and the write-side confirm
/// policy consult, so a read never describes a name differently from how a
/// write treats it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressedArtifact {
    /// The node's declared output artifact: its terminal name, the generic
    /// `/artifact` alias, or any name under a schema'd but unnamed contract
    /// (mirrors `output_artifact_name_matches`).
    Terminal,
    /// A declared `context-self` living doc.
    ContextSelf,
    /// A name this node does not declare. A write here borrows the terminal
    /// schema and never arms the handoff.
    Undeclared,
}

fn classify_addressed(
    artifact_name: Option<&str>,
    terminal_name: Option<&str>,
    terminal_has_schema: bool,
    is_ctx_self: bool,
) -> AddressedArtifact {
    if is_ctx_self {
        return AddressedArtifact::ContextSelf;
    }
    match (artifact_name, terminal_name) {
        (None, _) => AddressedArtifact::Terminal,
        (Some(addressed), Some(terminal)) if addressed == terminal => AddressedArtifact::Terminal,
        (Some(_), Some(_)) => AddressedArtifact::Undeclared,
        (Some(_), None) if terminal_has_schema => AddressedArtifact::Terminal,
        (Some(_), None) => AddressedArtifact::Undeclared,
    }
}

/// Resolve the terminal (context-out) contract and the ctx-self living-doc
/// targets for a job, then route by the addressed artifact name.
///
/// The terminal contract is the schema of the node's single `context-out` edge
/// target (an ArtifactNode or a `pr`/action input port). It drives the confirm
/// policy, the arming decision, and the job-completion gate. A `pr` consumer
/// auto-confirms — the PR lifecycle is the gate (CAIRN-1219). Task jobs have no
/// recipe node: they validate against the `return` contract every child task is
/// started with.
///
/// A `context-self` living doc validates against its OWN schema and takes its
/// own confirm policy (`user` makes it a resume gate), and NEVER arms the
/// terminal interrupt or satisfies the output contract (repeated create+patch
/// across the run is normal). Anything else takes the terminal contract.
pub async fn resolve_artifact_contract(
    orch: &Orchestrator,
    job_id: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
) -> ResolvedArtifactContract {
    let (node_id, execution_id) = job_node_execution(orch, job_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();

    let mut recipe_terminal = false;
    let mut terminal_policy = ConfirmPolicy::Auto;
    let mut terminal_schema: Option<crate::models::OutputSchema> = None;
    let mut terminal_name: Option<String> = None;
    let mut self_targets: Vec<crate::models::OutputSchemaInfo> = Vec::new();
    let mut delivery = false;
    if let (Some(node_id), Some(execution_id)) = (node_id.as_deref(), execution_id.as_deref()) {
        delivery = resolve_is_delivery(orch, node_id, execution_id).await;
        if let Some(info) = resolve_artifact_schema(orch, node_id, execution_id).await {
            recipe_terminal = true;
            terminal_policy = info.confirm_policy;
            terminal_name = info.artifact_name;
            terminal_schema = Some(info.schema);
        }
        self_targets = resolve_ctx_self_schemas(orch, node_id, execution_id).await;
    } else if let Some(contract) =
        crate::artifacts::writes::load_job_output_contract(orch, job_id).await
    {
        // A node-less run (an ephemeral call) carries its resolved output
        // contract on the job row, so prompt and validation read one source
        // (CAIRN-2481). This takes precedence over the fixed `return` fallback.
        terminal_name = Some(contract.artifact_name());
        terminal_schema = Some(contract.schema_type);
    } else if task_name.is_some() {
        terminal_name = Some("result".to_string());
        terminal_schema = Some(crate::models::OutputSchema::Preset("return".to_string()));
    }

    let ctx_self_target = artifact_name.and_then(|name| {
        self_targets
            .iter()
            .find(|t| t.artifact_name.as_deref() == Some(name))
    });
    let terminal_has_schema = terminal_schema.is_some();
    let addressed = classify_addressed(
        artifact_name,
        terminal_name.as_deref(),
        terminal_has_schema,
        ctx_self_target.is_some(),
    );
    let confirm_policy = addressed_confirm_policy(
        addressed,
        terminal_policy,
        ctx_self_target.map(|target| target.confirm_policy),
    );
    let validation_schema = match ctx_self_target {
        Some(target) => Some(target.schema.clone()),
        None => terminal_schema,
    };
    let context_self_names = self_targets
        .iter()
        .filter_map(|target| target.artifact_name.clone())
        .collect();

    ResolvedArtifactContract {
        confirm_policy,
        validation_schema,
        addressed,
        terminal_name,
        terminal_has_schema,
        context_self_names,
        delivery,
        recipe_terminal,
    }
}

/// The confirm policy an addressed write takes.
///
/// Two chains can be gates, and confirmation resolves each
/// (`cairn_workflow::checkpoints::gated_chain_conn`): the terminal artifact
/// under its node's policy, and a `context-self` living doc under its own
/// (`self_policy`), where `user` makes it a resume gate. An undeclared name
/// takes the terminal's schema but not its `user` policy, or it would start an
/// unconfirmed chain nothing can confirm, and every reader of "pending
/// approval" (`execution::approvals`) relies on an unconfirmed newest version
/// meaning a gate.
fn addressed_confirm_policy(
    addressed: AddressedArtifact,
    terminal_policy: ConfirmPolicy,
    self_policy: Option<ConfirmPolicy>,
) -> ConfirmPolicy {
    match addressed {
        AddressedArtifact::Terminal => terminal_policy,
        AddressedArtifact::ContextSelf => self_policy.unwrap_or(ConfirmPolicy::Auto),
        AddressedArtifact::Undeclared => ConfirmPolicy::Auto,
    }
}

async fn job_node_execution(
    orch: &Orchestrator,
    job_id: &str,
) -> DbResult<Option<(Option<String>, Option<String>)>> {
    let job_id = job_id.to_string();
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .map_err(|e| DbError::internal(e.to_string()))?;
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT recipe_node_id, execution_id FROM jobs WHERE id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| Ok((row.opt_text(0)?, row.opt_text(1)?)))
                .transpose()
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_addressed_tells_declared_names_from_unknown_ones() {
        use super::{classify_addressed as classify, AddressedArtifact::*};
        let cases = [
            (
                Some("plan"),
                None,
                false,
                false,
                Undeclared,
                "unnamed, no schema",
            ),
            (
                Some("scratch"),
                Some("plan"),
                true,
                true,
                ContextSelf,
                "ctx-self",
            ),
        ];
        for (name, terminal, has_schema, ctx_self, expected, label) in cases {
            assert_eq!(
                classify(name, terminal, has_schema, ctx_self),
                expected,
                "{label}"
            );
        }
    }

    /// The terminal takes its node's policy and a living doc its own (`user`
    /// makes it a resume gate); an undeclared name is never a gate.
    #[test]
    fn the_terminal_and_a_living_doc_each_take_their_own_policy() {
        use super::{addressed_confirm_policy as policy, classify_addressed as classify};
        use ConfirmPolicy::{Auto, User};
        let cases = [
            (
                classify(Some("plan"), Some("plan"), true, false),
                User,
                None,
                User,
            ),
            (classify(None, Some("plan"), true, false), User, None, User),
            (classify(Some("plan"), None, true, false), User, None, User),
            (
                classify(Some("notes"), Some("plan"), true, false),
                User,
                None,
                Auto,
            ),
            (
                classify(Some("notes"), Some("plan"), true, false),
                Auto,
                None,
                Auto,
            ),
            (
                classify(Some("scratch"), Some("plan"), true, true),
                User,
                Some(Auto),
                Auto,
            ),
            (
                classify(Some("proposal"), Some("plan"), true, true),
                Auto,
                Some(User),
                User,
            ),
        ];
        for (addressed, terminal, own, expected) in cases {
            assert_eq!(policy(addressed, terminal, own), expected, "{addressed:?}");
        }
    }
}
