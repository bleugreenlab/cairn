use crate::models::ConfirmPolicy;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, RowExt};

use cairn_workflow::inputs::{
    artifact_output_contracts_conn, load_execution_snapshot_conn,
    resolve_ctx_self_schemas_with_snapshot,
};

async fn resolve_recipe_artifacts(
    orch: &Orchestrator,
    node_id: &str,
    execution_id: &str,
) -> DbResult<(
    cairn_workflow::inputs::ArtifactOutputContracts,
    Vec<crate::models::OutputSchemaInfo>,
    bool,
)> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|e| DbError::internal(e.to_string()))?;
    db.read(|conn| {
        let node_id = node_id.to_owned();
        let execution_id = execution_id.to_owned();
        Box::pin(async move {
            let Some(snapshot) = load_execution_snapshot_conn(conn, &execution_id).await? else {
                return Ok(Default::default());
            };
            Ok((
                artifact_output_contracts_conn(conn, &snapshot, &node_id).await?,
                resolve_ctx_self_schemas_with_snapshot(&snapshot, &node_id),
                cairn_workflow::inputs::is_delivery_node(&snapshot, &node_id),
            ))
        })
    })
    .await
}

pub struct ResolvedArtifactContract {
    pub confirm_policy: ConfirmPolicy,
    pub validation_schema: Option<crate::models::OutputSchema>,
    pub addressed: AddressedArtifact,
    pub terminal_name: Option<String>,
    pub declared_output_names: Vec<String>,
    pub context_self_names: Vec<String>,
    pub delivery: bool,
    pub recipe_terminal: bool,
}

impl ResolvedArtifactContract {
    pub fn is_ctx_self(&self) -> bool {
        self.addressed == AddressedArtifact::ContextSelf
    }

    pub fn is_resume_gate(&self) -> bool {
        self.is_ctx_self() && matches!(self.confirm_policy, ConfirmPolicy::User)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressedArtifact {
    Terminal,
    NamedOutput,
    ContextSelf,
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
    let mut named_outputs = Vec::new();
    if let (Some(node_id), Some(execution_id)) = (node_id.as_deref(), execution_id.as_deref()) {
        let (outputs, docs, is_delivery) = resolve_recipe_artifacts(orch, node_id, execution_id)
            .await
            .unwrap_or_default();
        delivery = is_delivery;
        self_targets = docs;
        named_outputs = outputs.named;
        if let Some(info) = outputs.default {
            recipe_terminal = true;
            terminal_policy = info.confirm_policy;
            terminal_name = info.artifact_name;
            terminal_schema = Some(info.schema);
        }
    } else if let Some(contract) =
        crate::artifacts::writes::load_job_output_contract(orch, job_id).await
    {
        // WHY: The job row supplies the same resolved contract to prompting and validation for node-less calls.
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
    let exact_output = artifact_name.and_then(|name| {
        named_outputs
            .iter()
            .find(|target| target.artifact_name.as_deref() == Some(name))
    });
    let addressed = if ctx_self_target.is_none()
        && exact_output.is_some()
        && artifact_name != terminal_name.as_deref()
    {
        AddressedArtifact::NamedOutput
    } else {
        classify_addressed(
            artifact_name,
            terminal_name.as_deref(),
            terminal_schema.is_some(),
            ctx_self_target.is_some(),
        )
    };
    let exact_target = ctx_self_target.or(exact_output);
    let confirm_policy = addressed_confirm_policy(
        addressed,
        terminal_policy,
        exact_target.map(|target| target.confirm_policy),
    );
    let validation_schema = exact_target
        .map(|target| target.schema.clone())
        .or(terminal_schema);
    let mut declared_output_names: Vec<String> = terminal_name.iter().cloned().collect();
    for name in named_outputs
        .into_iter()
        .filter_map(|target| target.artifact_name)
    {
        if !declared_output_names.contains(&name) {
            declared_output_names.push(name);
        }
    }
    let context_self_names = self_targets
        .iter()
        .filter_map(|target| target.artifact_name.clone())
        .collect();

    ResolvedArtifactContract {
        confirm_policy,
        validation_schema,
        addressed,
        terminal_name,
        declared_output_names,
        context_self_names,
        delivery,
        recipe_terminal,
    }
}

fn addressed_confirm_policy(
    addressed: AddressedArtifact,
    terminal_policy: ConfirmPolicy,
    self_policy: Option<ConfirmPolicy>,
) -> ConfirmPolicy {
    match addressed {
        AddressedArtifact::Terminal => terminal_policy,
        AddressedArtifact::ContextSelf | AddressedArtifact::NamedOutput => {
            self_policy.unwrap_or(ConfirmPolicy::Auto)
        }
        // WHY: An undeclared chain must auto-confirm: checkpoint resolution cannot confirm it.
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
