//! Implementation-related MCP handlers.
//!
//! Handles: add_comment, and artifact writes/patches submitted through the
//! `write` verb (the replacement for the deleted dynamic `return` tool).

use crate::mcp::text_replacement::{FieldNoun, FieldSearch, FieldsEdited, TextReplacement};
use crate::mcp::types::McpCallbackRequest;
use crate::models::ConfirmPolicy;
use crate::orchestrator::inference_generate::profile as inference_profile;
use crate::orchestrator::Orchestrator;
use crate::storage::{DbError, DbResult, RowExt};
use cairn_common::adjustment::Adjustment;
use cairn_common::ids;
use cairn_db::turso::params;

// ============================================================================
// Handlers
// ============================================================================

pub async fn append_issue_comment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    content: &str,
) -> Result<String, String> {
    append_issue_comment_canonical(
        orch,
        request,
        project_key,
        issue_number,
        content,
        "agent",
        None,
    )
    .await
}

async fn append_issue_comment_canonical(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    content: &str,
    source: &str,
    intent_id: Option<&str>,
) -> Result<String, String> {
    let services = &orch.services;
    let project_key_upper = cairn_uri::canonical_project(project_key);
    let (_comment_id, issue_id, _now) = append_issue_comment_db(
        orch,
        &project_key_upper,
        issue_number,
        content.to_string(),
        source,
        intent_id,
    )
    .await?;

    let _ = services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "comments", "action": "insert"}),
    );

    let exclude_job_id = super::run_context::lookup_run(&orch.db.local, request)
        .await
        .ok()
        .map(|ctx| ctx.job_id);
    if let Err(error) =
        crate::messages::side_channel::record_issue_comment_side_channel_for_intent_async(
            orch,
            &issue_id,
            source,
            content,
            exclude_job_id.as_deref(),
            intent_id,
        )
        .await
    {
        if intent_id.is_some() {
            return Err(format!(
                "Failed to record issue comment side-channel notices: {error}"
            ));
        }
        log::warn!("Failed to record issue comment side-channel notices: {error}");
    }

    Ok(format!(
        "Appended comment to issue {}/{}",
        project_key_upper, issue_number
    ))
}

/// Validate `payload` against a resolved JSON Schema, returning a descriptive
/// error naming the failing fields. Now that the artifact schema is no longer a
/// visible tool input, this is where the agent gets corrective feedback for a
/// malformed write.
pub(crate) fn validate_against_schema(
    schema: &serde_json::Value,
    payload: &serde_json::Value,
) -> Result<(), String> {
    let validator =
        jsonschema::validator_for(schema).map_err(|e| format!("Invalid artifact schema: {e}"))?;
    let errors: Vec<String> = validator
        .iter_errors(payload)
        .map(|e| {
            let path = e.instance_path.to_string();
            if path.is_empty() {
                e.to_string()
            } else {
                format!("{e} (at {path})")
            }
        })
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Artifact does not match its schema:\n- {}",
            errors.join("\n- ")
        ))
    }
}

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
    let Ok(db) = crate::execution::routing::owning_db_for_execution(&orch.db, &execution_id).await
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
    let Ok(db) = crate::execution::routing::owning_db_for_execution(&orch.db, &execution_id).await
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
    let Ok(db) = crate::execution::routing::owning_db_for_execution(&orch.db, &execution_id).await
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
    recipe_terminal: bool,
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

/// A thread session's own artifact is refused before anything resolves or
/// mints its job: a thread keeps no artifacts. Its sub-agent tasks keep their
/// ordinary return artifacts.
fn refuse_thread_session_artifact(
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
) -> Result<(), String> {
    match (
        cairn_uri::NodeAddress::new(number, exec_seq, node_name),
        task_name,
    ) {
        (cairn_uri::NodeAddress::Thread { .. }, None) => {
            Err(crate::threads::thread_artifact_refusal(artifact_name))
        }
        _ => Ok(()),
    }
}

/// Load and parse a job's persisted `DelegatedOutputContract` (CAIRN-2481).
/// `None` when the column is NULL (a child task) or the job is absent, so the
/// caller falls through to the fixed `return` contract.
async fn load_job_output_contract(
    orch: &Orchestrator,
    job_id: &str,
) -> Option<crate::models::DelegatedOutputContract> {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    let json = db
        .query_opt_text(
            "SELECT output_contract FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .ok()
        .flatten()?;
    serde_json::from_str(&json).ok()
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
    } else if let Some(contract) = load_job_output_contract(orch, job_id).await {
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

/// The object a create or patch would store: the submitted payload merged over
/// the latest version (`latest`), before durable-content normalization.
fn compose_artifact_payload(
    latest: Option<&serde_json::Value>,
    payload: &serde_json::Value,
    is_patch: bool,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Value, String> {
    match (is_patch, latest) {
        (true, Some(base)) => apply_artifact_patch(base.clone(), payload, adjustments),
        (true, None) if TextReplacement::requested(payload) => {
            Err("Artifact text replacement patch requires an existing artifact to edit".to_string())
        }
        // create, or field-merge patch with no prior artifact — the payload stands alone.
        _ => Ok(payload.clone()),
    }
}

/// Hold a composed artifact write to its resolved contract: a schema (when the
/// contract has one) refuses undeclared keys and validates the full resulting
/// object.
pub(crate) fn enforce_artifact_schema(
    orch: &Orchestrator,
    schema: Option<&crate::models::OutputSchema>,
    payload: &serde_json::Value,
    is_patch: bool,
    effective_payload: &mut serde_json::Value,
) -> Result<(), String> {
    let Some(schema) = schema else {
        return Ok(());
    };
    let schema_value =
        crate::output_schemas::resolve_output_schema(orch.schema_dir.as_deref(), schema)
            .map_err(|e| format!("Failed to resolve artifact schema: {e}"))?;
    // What the CALLER submitted, before the merge folds it into the prior
    // version: a key the artifact has no field for is a malformed write, and
    // merging it verbatim silently corrupts the stored data (CAIRN-3283).
    // Checked against the submitted payload rather than the merged result so an
    // artifact already carrying stray keys stays editable. Only a patch executes
    // `{old_string, new_string}` as an operation; on a create those are just
    // keys the caller sent, and are held to the vocabulary like any other.
    let replaced_text = is_patch && TextReplacement::requested(payload);
    let submitted_fields = if replaced_text {
        None
    } else {
        reject_undeclared_artifact_keys(&schema_value, payload)?;
        payload.as_object()
    };
    drop_inherited_undeclared_keys(&schema_value, submitted_fields, effective_payload);
    validate_against_schema(&schema_value, effective_payload)
}

/// Under a closed schema (`additionalProperties: false`), drop the undeclared
/// keys a merge carried forward from the prior version.
///
/// Such a key is a fossil stored before the contract was enforced on this
/// artifact. A closed schema can never validate an object carrying one, so
/// keeping it would make every later edit fail on a key the caller did not
/// send. The prior versions keep the fossil's value. A key the caller submitted
/// (`submitted_fields`; `None` when the payload was a text-replacement
/// operation rather than fields) is never dropped here, so one that slipped past
/// the vocabulary check still fails validation instead of vanishing. An open
/// schema validates stray keys clean and is left alone.
fn drop_inherited_undeclared_keys(
    schema: &serde_json::Value,
    submitted_fields: Option<&serde_json::Map<String, serde_json::Value>>,
    effective: &mut serde_json::Value,
) {
    if schema
        .get("additionalProperties")
        .and_then(|value| value.as_bool())
        != Some(false)
    {
        return;
    }
    let (Some(properties), Some(object)) = (
        schema.get("properties").and_then(|value| value.as_object()),
        effective.as_object_mut(),
    ) else {
        return;
    };
    object.retain(|key, _| {
        properties.contains_key(key)
            || submitted_fields.is_some_and(|fields| fields.contains_key(key))
    });
}

/// Check a node/task artifact write against its contract without performing it,
/// for `preview:true`.
///
/// A preview that answers "would patch" for a write the real path refuses is
/// worse than no preview: it becomes the evidence an agent cites for believing
/// its write is well-formed. This runs the same contract resolution, retired-key
/// guard, merge, and schema check as [`write_artifact_change`] and none of its
/// side effects: the job resolves read-only, legacy collections are not
/// imported, and durable content is not stored.
#[allow(clippy::too_many_arguments)]
pub async fn preview_artifact_change(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
    payload: &serde_json::Value,
    is_patch: bool,
) -> Result<(), String> {
    refuse_generic_page(artifact_name)?;
    refuse_thread_session_artifact(number, exec_seq, node_name, task_name, artifact_name)?;
    let db = orch.db.for_project(project_key).await;
    let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
        &db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await?;
    let contract = resolve_artifact_contract(orch, &job_id, task_name, artifact_name).await;
    let (artifact_type, output_name) = artifact_identity(&contract, artifact_name)?;
    if is_create_pr_identity(artifact_name, &output_name, &artifact_type) {
        crate::pr_data::actions::ensure_pr_artifact_writable(
            orch,
            &job_id,
            false,
            crate::pr_data::actions::GatedAct::NewVersion,
        )
        .await?;
    }
    let latest = load_latest_artifact(orch, &job_id, &output_name).await;
    let mut effective_payload = compose_artifact_payload(
        latest.as_ref().map(|(base, _)| base),
        payload,
        is_patch,
        &mut Vec::new(),
    )?;
    enforce_artifact_schema(
        orch,
        contract.validation_schema.as_ref(),
        payload,
        is_patch,
        &mut effective_payload,
    )
}

/// What [`write_artifact_change`] stored: its reply, the version it wrote, and
/// a create-pr sync deferred past the caller's store lock.
pub struct ArtifactWritten {
    pub summary: String,
    pub version: i32,
    pub deferred_pr_sync: Option<crate::pr_data::actions::DeferredPrSync>,
    /// A resume-gate version this write stored: the calling `write` parks on
    /// its gate owner's answer once the batch has applied.
    pub resume_gate: Option<crate::execution::gates::resume_gate::ResumeGateWrite>,
}

/// Store (or patch) a node/task artifact submitted through the `write` verb.
///
/// ## Lifecycle design
///
/// This replaces the dynamic `return` tool. The schema is resolved and validated
/// server-side; `confirmed` is set from the producing node's declared
/// `confirm_policy` (`auto` -> confirmed, `user` -> unconfirmed); and the job is
/// recomputed so its status re-derives (Complete, or Blocked under `user`
/// policy). A fresh `create` of the declared output artifact arms the producing
/// run for a boundary interrupt after the tool result reaches native history.
///
/// `is_patch` merges the payload over the latest artifact (validating the full
/// merged object); `create` stores the payload as-is.
///
/// `defer_pr_sync` is set when the calling write holds its project's store
/// lock. A create-pr version's pull-request sync is network I/O, so it is then
/// not run here: the stored version comes back as a [`DeferredPrSync`] for the
/// write to complete after it releases the lock.
///
/// `pr_gate` is what the caller's own live read through
/// [`crate::pr_data::actions::ensure_pr_artifact_writable`] established for
/// this write (the `write` dispatch reads it, before its commit barrier, for a
/// write addressed to `create-pr`). Without it a create-pr write outside the
/// store lock reads GitHub here, so a write that only resolves to create-pr
/// (the generic `/artifact` alias) is held to the same live read before its
/// prose is synced. When GitHub could not be reached the version is stored and
/// its publication held ([`crate::pr_data::actions::forge_wait`]).
#[allow(clippy::too_many_arguments)]
pub async fn write_artifact_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
    payload: &serde_json::Value,
    is_patch: bool,
    defer_pr_sync: bool,
    pr_gate: Option<&crate::pr_data::actions::PrGate>,
) -> Result<ArtifactWritten, String> {
    let services = &orch.services;
    refuse_thread_session_artifact(number, exec_seq, node_name, task_name, artifact_name)?;
    // Resolve the project's owning database (a team project's jobs/artifacts live
    // wholly in its synced replica). The agent writing the artifact runs on the
    // member's machine where that replica is open; if it is not, the job lookup
    // below finds no row and the write errors rather than landing in private.
    let db = orch.db.for_project(project_key).await;

    // 1. Resolve the owning job from the URI coordinates.
    let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id(
        &db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await?;

    // 2. Resolve the terminal (context-out) contract and the ctx-self living-doc
    //    targets from the execution snapshot, then route the write by the
    //    addressed name.
    let contract = resolve_artifact_contract(orch, &job_id, task_name, artifact_name).await;
    let policy = contract.confirm_policy;

    // The addressed name (`cairn:~/<name>`) is the artifact's identity and the
    // key of its version chain. The resolved contract type drives the
    // `artifact_type` column and is the fallback identity when the caller used
    // the generic `/artifact` alias (`artifact_name` is `None`). Resolving once
    // keeps the patch-base load and the store on the same `(job_id, output_name)`
    // chain. For a single-artifact node the addressed name equals the resolved
    // type, so identity is unchanged.
    let (artifact_type, output_name) = artifact_identity(&contract, artifact_name)?;
    refuse_generic_page(Some(&artifact_type))?;

    // A profile generation's profile is Cairn's to write, rendered from its
    // passing trial; the agent's `{}` only asks for it, and every rendering
    // is a whole new version. The write holds the profile turn from rendering
    // through binding, so it never lands beside a confirmation.
    let _profile_turn = if output_name == inference_profile::PROFILE_ARTIFACT {
        Some(inference_profile::profile_turn().await)
    } else {
        None
    };
    let profile_render = if output_name == inference_profile::PROFILE_ARTIFACT {
        inference_profile::render_for_write(orch, &job_id, payload).await?
    } else {
        None
    };
    let (payload, is_patch) = match &profile_render {
        Some((rendered, _)) => (rendered, false),
        None => (payload, is_patch),
    };

    // Only a fresh create of the terminal (context-out) artifact arms the boundary
    // interrupt; a ctx-self write never does, and neither does a delivery
    // producer's publication, which opens its PR mid-session.
    let should_arm_terminal_interrupt = !contract.is_ctx_self()
        && !contract.delivery
        && should_arm_output_artifact_interrupt(
            is_patch,
            artifact_name,
            contract.terminal_name.as_deref(),
            contract.terminal_has_schema,
        );

    // A `patch` resolves against the latest artifact's data; a `create`
    // replaces. Validation and storage operate on the full resulting object so a
    // partial patch (e.g. `{content}` against a plan) can't drop required fields
    // like `title`. File-style text replacement payloads are operations over a
    // prose field, not metadata to store on the artifact.
    let latest = load_latest_artifact(orch, &job_id, &output_name).await;
    let prior_confirmed = latest.as_ref().map(|(_, confirmed)| *confirmed);

    let mut adjustments = Vec::new();
    let mut effective_payload = compose_artifact_payload(
        latest.as_ref().map(|(base, _)| base),
        payload,
        is_patch,
        &mut adjustments,
    )?;
    crate::durable_content::normalize_json(orch, request, project_key, &mut effective_payload)
        .await?;
    enforce_artifact_schema(
        orch,
        contract.validation_schema.as_ref(),
        payload,
        is_patch,
        &mut effective_payload,
    )?;

    // 3. On a terminal chain, confirmation is a one-shot job-progress trigger,
    //    not a per-version gate. A fresh create sets it from the node's policy
    //    (auto -> confirmed, user -> awaits the human). A patch is a pure edit:
    //    it never re-arms the gate. Once any version is confirmed, later writes
    //    keep it confirmed; a patch before confirmation inherits the
    //    still-unconfirmed state (so the request-changes revision stays Blocked
    //    until the human confirms). A resume gate is the opposite: every write
    //    is a new request, so every version waits for its own confirmation.
    let resume_gate = contract.is_resume_gate();
    let confirmed = resolve_confirmed(is_patch, prior_confirmed, policy, resume_gate);

    // Before storing a create-pr artifact version: sweep any unsealed work onto the
    // branch, refuse an empty-delta (+0/-0) PR, and strictly publish the current
    // bookmark. Keyed on the written artifact's own name/type, the same signal
    // `create_pr_artifact_details` syncs on, so a ctx-self write under a create-pr
    // terminal never triggers it. The reserved `action:` merge/close/refresh paths
    // return earlier and never reach here.
    let is_create_pr_write = is_create_pr_identity(artifact_name, &output_name, &artifact_type);
    let mut forge_unreachable = None;
    if is_create_pr_write {
        // The writer, not the job addressed: paced work never publishes.
        crate::execution::pacing::refuse_paced_actor(orch, request.run_id.as_deref()).await?;
        // GitHub is read once per write: here, unless the caller already read
        // it or the write holds the store lock (where no network call may run,
        // and the deferred sync reads it after the lock is released). The
        // recorded seal is checked either way, at no network cost.
        let gate = crate::pr_data::actions::ensure_pr_artifact_writable(
            orch,
            &job_id,
            !defer_pr_sync && pr_gate.is_none(),
            crate::pr_data::actions::GatedAct::NewVersion,
        )
        .await?;
        if let Some(crate::pr_data::actions::PrGate::Unreachable(unreachable)) =
            pr_gate.cloned().or(Some(gate))
        {
            forge_unreachable = Some(unreachable);
        }
        let job = crate::jobs::queries::get_job(&db, &job_id)
            .await
            .map_err(|e| {
                format!(
                    "create-pr artifact was not written: this job could not be loaded ({e}). \
                     Retry, and report it if that persists."
                )
            })?;
        let _branch = job
            .branch
            .as_deref()
            .filter(|branch| !branch.trim().is_empty())
            .ok_or_else(|| {
                format!(
                    "create-pr artifact was not written: job `{job_id}` has no branch to open a pull request from"
                )
            })?;
        // File mutations have already advanced the runner-owned logical head via
        // CAS. PR synchronization below publishes that durable branch; there is
        // no working copy to sweep or inspect here.
    }

    let data_json = serde_json::to_string(&effective_payload)
        .map_err(|e| format!("Failed to serialize artifact: {e}"))?;
    // An auto-confirmed handoff of the terminal artifact is its confirmation:
    // on a report-ending recipe it resolves the issue done. Only a fresh create
    // is a handoff; a living document or an undeclared name never is.
    let report_handoff = confirmed
        && !is_patch
        && contract.addressed == AddressedArtifact::Terminal
        && matches!(policy, ConfirmPolicy::Auto);
    let written_by_job_id = writing_agent_job(orch, request).await;
    // A resume gate's wait lands before its version is published, so the
    // version is answerable the moment anyone can see it, and a competing write
    // is refused here with nothing stored.
    let admitted = if resume_gate {
        let gate_uri = match task_name {
            Some(task) => cairn_uri::build_task_artifact_uri_named(
                project_key,
                number,
                exec_seq,
                node_name,
                task,
                Some(output_name.as_str()),
            ),
            None => cairn_uri::build_node_artifact_uri_named(
                project_key,
                number,
                exec_seq,
                node_name,
                Some(output_name.as_str()),
            ),
        };
        Some(
            crate::execution::gates::resume_gate::admit(
                orch,
                request,
                &job_id,
                &output_name,
                &gate_uri,
            )
            .await?,
        )
    } else {
        None
    };
    let stored = match store_artifact_version(
        orch,
        &job_id,
        &artifact_type,
        &output_name,
        data_json,
        confirmed,
        report_handoff,
        written_by_job_id.as_deref(),
        resume_gate,
        defer_pr_sync,
    )
    .await
    {
        Ok(stored) => stored,
        Err(error) => {
            if let Some(admitted) = admitted {
                admitted.fail(orch, error.clone());
            }
            return Err(error);
        }
    };
    if let Some(admitted) = admitted {
        if admitted.version() != i64::from(stored.version) {
            log::warn!(
                "resume gate {output_name} of job {job_id} parked on v{} but stored v{}",
                admitted.version(),
                stored.version
            );
        }
        admitted.start(orch);
    }
    if let Some((_, binding)) = &profile_render {
        inference_profile::bind(orch, binding, &stored.artifact_id).await?;
    }

    // A PR-artifact create or refresh is the handoff: it arms one wave of the
    // handoff-cadence suites at the job's head now. Off the write's path, so
    // the write never waits on head resolution or filing.
    if is_create_pr_write {
        let (orch, job_id) = (orch.clone(), job_id.clone());
        cairn_common::task::spawn(async move {
            match crate::execution::checks::handoff::arm_on_pr_artifact(&orch, &job_id).await {
                Ok(armed) => log::info!("handoff checks for job {job_id}: {}", armed.summary()),
                Err(error) => log::warn!("handoff checks for job {job_id}: {error}"),
            }
        });
    }

    let mut deferred_pr_sync = None;
    let mut held_publication = None;
    let synced_pr_metadata = if let Some((title, body)) = create_pr_artifact_details(
        &effective_payload,
        artifact_name,
        stored.output_name.as_deref(),
        &stored.artifact_type,
    ) {
        if let Some(unreachable) = &forge_unreachable {
            held_publication = Some(
                crate::pr_data::actions::forge_wait::hold_prose_for_job(
                    orch,
                    &job_id,
                    &stored.artifact_id,
                    stored.version,
                    unreachable,
                )
                .await?,
            );
            false
        } else if defer_pr_sync {
            deferred_pr_sync = Some(crate::pr_data::actions::DeferredPrSync {
                job_id: job_id.clone(),
                output_name: stored
                    .output_name
                    .clone()
                    .unwrap_or_else(|| output_name.clone()),
                artifact_id: stored.artifact_id.clone(),
                version: stored.version,
            });
            false
        } else {
            match crate::pr_data::actions::sync_create_pr_artifact_for_job(
                orch,
                &job_id,
                &title,
                body.as_deref(),
            )
            .await
            {
                Ok(synced) => {
                    // This version reached GitHub: an older held one is moot.
                    if synced {
                        crate::pr_data::actions::forge_wait::clear_prose_hold_through(
                            orch,
                            &job_id,
                            stored.version,
                        )
                        .await;
                    }
                    synced
                }
                // GitHub answered the gate but not the push or the edit: the
                // version is stored either way, so it is held like one written
                // while GitHub was unreachable from the start.
                Err(error) => {
                    match crate::github::reachability::ForgeUnreachable::from_command_failure(
                        &error,
                    ) {
                        Some(unreachable) => {
                            held_publication = Some(
                                crate::pr_data::actions::forge_wait::hold_prose_for_job(
                                    orch,
                                    &job_id,
                                    &stored.artifact_id,
                                    stored.version,
                                    &unreachable,
                                )
                                .await?,
                            );
                            false
                        }
                        None => return Err(error),
                    }
                }
            }
        }
    } else {
        false
    };

    log::info!(
        "Artifact written via change: id={}, job_id={}, type={}, version={}, confirmed={}, synced_pr_metadata={}",
        stored.artifact_id,
        job_id,
        stored.artifact_type,
        stored.version,
        confirmed,
        synced_pr_metadata
    );

    let artifact = crate::models::Artifact {
        id: stored.artifact_id.clone(),
        job_id: Some(job_id.clone()),
        artifact_type: stored.artifact_type.clone(),
        schema_version: 1,
        data: effective_payload.clone(),
        version: stored.version,
        parent_version_id: stored.parent_version_id.clone(),
        output_name: stored.output_name.clone(),
        created_at: stored.created_at as i64,
        updated_at: stored.updated_at as i64,
        seen_at: None,
        confirmed,
    };
    let artifact_db = crate::execution::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .map_err(|e| e.to_string())?;
    orch.notifier.artifact(&artifact_db, &artifact).await;

    let _ = services.emitter.emit(
        "artifact-submitted",
        serde_json::json!({
            "artifact_id": stored.artifact_id,
            "job_id": job_id,
            "artifact_type": stored.artifact_type,
            "version": stored.version,
        }),
    );

    // Build the canonical artifact URI and embed its prose for corpus recall.
    //
    // An artifact lives at its producing job's home plus the addressed name, so
    // deriving it from the one canonical home resolution keeps every owner shape
    // right without a per-shape builder here. A thread reached this through the
    // internal `(0, 0, name)` node coordinate, which rebuilt as the unaddressable
    // `cairn://p/KEY/0/0/{thread}/<name>` and taught agents a URI that does not
    // resolve.
    //
    // The name is the one the artifact is stored under, which is also what
    // the resource sweep re-embeds it at (`embeddings::resources`): a write
    // through the generic `/artifact` alias is stored under its type.
    let artifact_uri = match crate::embeddings::resources::artifact_embed_uri(
        &db,
        &job_id,
        stored.output_name.as_deref(),
        &stored.artifact_type,
    )
    .await
    {
        Ok(Some(uri)) => uri,
        _ if task_name.is_some() => cairn_uri::build_task_artifact_uri_named(
            project_key,
            number,
            exec_seq,
            node_name,
            task_name.unwrap_or_default(),
            artifact_name,
        ),
        _ => cairn_uri::build_node_artifact_uri_named(
            project_key,
            number,
            exec_seq,
            node_name,
            artifact_name,
        ),
    };
    let text =
        crate::embeddings::resources::artifact_text(&stored.artifact_type, &effective_payload);
    orch.enqueue_resource_embed(&artifact_uri, text);

    // 4. Typed attention emit: the artifact landing IS the actionable fact, so
    //    emit BEFORE the recompute. If recompute moves the issue to terminal
    //    and fires its own `Resolved` event, a watcher that returns on the
    //    first match still gets the artifact metadata first — the resolution
    //    is the downstream consequence, not the user-facing fact. The dedupe
    //    cache prevents the recompute's Resolved from drowning out the
    //    artifact write for the same issue within the dedupe window.
    if let Ok((issue_id, issue_ctx)) =
        crate::orchestrator::attention::lookup_issue_for_attention_by_key(&db, project_key, number)
            .await
    {
        let title = effective_payload
            .get("title")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let summary = effective_payload
            .get("summary")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let output_name = artifact_name.unwrap_or("document").to_string();
        orch.emit_attention_event(crate::orchestrator::AttentionEvent {
            issue_id,
            issue_uri: issue_ctx.issue_uri(),
            fact: crate::orchestrator::AttentionFact::ArtifactWritten {
                detail_uri: artifact_uri.clone(),
                content: crate::orchestrator::attention::ArtifactSummary {
                    output_name,
                    version: stored.version,
                    confirmed,
                    title,
                    summary,
                    artifact_type: stored.artifact_type.clone(),
                },
            },
            attention: issue_ctx.attention,
            status: issue_ctx.status,
            updated_at: issue_ctx.updated_at,
            route_provenance: None,
        });
    }

    // 5. Recompute the job so its status re-derives. Runs after the typed emit
    //    so the artifact's content reaches the watcher before any downstream
    //    Resolved.
    if let Err(e) = crate::execution::advancement::recompute_job(orch, &job_id) {
        log::warn!("recompute_job after artifact write failed for {job_id}: {e}");
    }

    // A revised terminal handoff can unblock a failed PR publication even when
    // the producing job was already Complete, so no status transition occurred.
    // Living documents never advance the DAG. Both create and patch are inputs.
    if !contract.is_ctx_self() {
        let job = crate::jobs::queries::get_job(&db, &job_id)
            .await
            .map_err(|error| format!("Failed to load artifact producer: {error}"))?;
        if let (Some(execution_id), Some(_)) =
            (job.execution_id.as_deref(), job.recipe_node_id.as_deref())
        {
            crate::workflow_host::runtime(orch)
                .enqueue_advance(execution_id)
                .await?;
        }
    }

    // A job launched with an earlier version of this artifact hears about the
    // new one. The write stays a pure edit: nothing is re-gated or restarted.
    if let Some(name) = stored.output_name.as_deref() {
        crate::execution::artifact_revisions::schedule_after_write(
            orch,
            &db,
            &job_id,
            name,
            request.run_id.as_deref(),
        )
        .await;
    }

    // A workflow script has no turn to end: its exit is its boundary, and its
    // supervisor reads success from the stored artifact itself.
    let should_arm_terminal_interrupt = should_arm_terminal_interrupt
        && !crate::execution::jobs::is_workflow_job(&db, &job_id)
            .await
            .unwrap_or(false);
    if should_arm_terminal_interrupt {
        arm_terminal_interrupt_for_job(orch, &job_id);
    }

    let verb = if is_patch { "patched" } else { "wrote" };
    let publication = if contract.delivery && is_create_pr_write {
        publication_suffix(orch, &job_id, &stored.artifact_id).await
    } else {
        String::new()
    };
    let summary = format!(
        "Artifact {} ({}, type: {}, version {}){}{}{}{}{}",
        verb,
        artifact_uri,
        stored.artifact_type,
        stored.version,
        if confirmed {
            ""
        } else if resume_gate {
            " — awaiting your gate owner's confirmation; this call waits for the answer"
        } else {
            " — awaiting user confirmation"
        },
        if synced_pr_metadata {
            " — synced PR title/body"
        } else {
            ""
        },
        if deferred_pr_sync.is_some() {
            format!(" — {}", crate::pr_data::actions::DEFERRED_PR_SYNC_PENDING)
        } else if let Some(held) = &held_publication {
            format!("\n{held}")
        } else {
            String::new()
        },
        terminal_handoff_suffix(should_arm_terminal_interrupt),
        publication
    );
    let resume_gate = resume_gate.then(|| crate::execution::gates::resume_gate::ResumeGateWrite {
        job_id: job_id.clone(),
        output_name: stored
            .output_name
            .clone()
            .unwrap_or_else(|| output_name.clone()),
        version: stored.version.into(),
        artifact_uri: artifact_uri.clone(),
    });
    Ok(ArtifactWritten {
        summary: cairn_common::adjustment::with_summary(summary, &adjustments),
        version: stored.version,
        deferred_pr_sync,
        resume_gate,
    })
}

/// Server-side capture of a schema-constrained ephemeral call's NATIVE
/// structured output as its return artifact (CAIRN-2505).
///
/// A node-less call constrained to a JSON Schema (Claude `--json-schema`,
/// OpenRouter `response_format`, Codex per-turn `outputSchema`) produces its
/// result through the provider's structured-output mechanism rather than by the
/// model choosing to `write cairn:~/return`. When that constrained result comes
/// back, store it as the call's return artifact directly — validated against the
/// SAME contract the model's own write would validate against — so cheap/fast
/// tiers reliably yield a schema-valid artifact.
///
/// Returns `Ok(true)` when it stored the artifact, `Ok(false)` when there is
/// nothing to capture (the run is not a schema-bearing call, or the artifact
/// already exists — e.g. the model also wrote it). A schema-validation failure is
/// returned as `Err` and NEVER stored: silent provider non-conformance surfaces
/// as a loud failure (the call resolves to null), never corrupt data.
pub(crate) async fn capture_call_structured_output(
    orch: &Orchestrator,
    run_id: &str,
    mut value: serde_json::Value,
) -> Result<bool, String> {
    // run_id -> job_id (a call's run may live in a team replica).
    let owning = crate::execution::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let Some(job_id) = owning
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(false);
    };

    // Only node-less calls carry a persisted output contract; every other run is
    // left to its normal artifact-write flow (unchanged).
    let Some(contract) = load_job_output_contract(orch, &job_id).await else {
        return Ok(false);
    };
    let output_name = contract.artifact_name();

    // If the model already wrote the artifact, don't overwrite it.
    if load_latest_artifact(orch, &job_id, &output_name)
        .await
        .is_some()
    {
        return Ok(false);
    }

    // Promote live-cell image references before validation and serialization so
    // native call returns cannot persist mortal materialization paths.
    crate::durable_content::normalize_json_for_run(orch, run_id, &mut value).await?;

    // Validate against the resolved contract schema. A failure is loud (the
    // artifact is never stored), so silent non-conformance can't corrupt data.
    let schema_value = crate::output_schemas::resolve_output_schema(
        orch.schema_dir.as_deref(),
        &contract.schema_type,
    )
    .map_err(|e| format!("Failed to resolve call output schema: {e}"))?;
    validate_against_schema(&schema_value, &value)?;

    let data_json = serde_json::to_string(&value)
        .map_err(|e| format!("Failed to serialize captured structured output: {e}"))?;

    // A call has no review gate, so its captured artifact auto-confirms.
    let stored = store_artifact(
        orch,
        &job_id,
        &output_name,
        &output_name,
        data_json,
        true,
        false,
        Some(&job_id),
    )
    .await?;

    let artifact = crate::models::Artifact {
        id: stored.artifact_id.clone(),
        job_id: Some(job_id.clone()),
        artifact_type: stored.artifact_type.clone(),
        schema_version: 1,
        data: value,
        version: stored.version,
        parent_version_id: stored.parent_version_id.clone(),
        output_name: stored.output_name.clone(),
        created_at: stored.created_at as i64,
        updated_at: stored.updated_at as i64,
        seen_at: None,
        confirmed: true,
    };
    let artifact_db = crate::execution::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .map_err(|e| e.to_string())?;
    orch.notifier.artifact(&artifact_db, &artifact).await;
    let _ = orch.services.emitter.emit(
        "artifact-submitted",
        serde_json::json!({
            "artifact_id": stored.artifact_id,
            "job_id": job_id,
            "artifact_type": stored.artifact_type,
            "version": stored.version,
        }),
    );

    // Re-derive the call job's status now that its terminal artifact exists.
    if let Err(e) = crate::execution::advancement::recompute_job(orch, &job_id) {
        log::warn!("recompute_job after captured call output failed for {job_id}: {e}");
    }

    log::info!(
        "Captured native structured output as call artifact: run={run_id} job={job_id} type={output_name} v{}",
        stored.version
    );
    Ok(true)
}

pub(crate) struct StoredArtifact {
    pub(crate) artifact_id: String,
    pub(crate) artifact_type: String,
    pub(crate) version: i32,
    pub(crate) parent_version_id: Option<String>,
    pub(crate) output_name: Option<String>,
    pub(crate) created_at: i32,
    pub(crate) updated_at: i32,
}

async fn append_issue_comment_db(
    orch: &Orchestrator,
    project_key_upper: &str,
    issue_number: i32,
    content: String,
    source: &str,
    intent_id: Option<&str>,
) -> Result<(String, String, i32), String> {
    let project_key_upper = project_key_upper.to_string();
    let source = source.to_string();
    let stable_comment_id = intent_id.map(|id| format!("remote-intent-comment:{id}"));
    // The comment row lives in the database that owns the project (CAIRN-2181):
    // a team project's issues/comments live in its team replica. Edit/delete
    // already route via `for_project`; append must match or an appended comment
    // lands in the wrong DB and vanishes from the team-replica read view.
    let owning_db = orch.db.for_project(&project_key_upper).await;
    owning_db
        .write(|conn| {
            let project_key_upper = project_key_upper.clone();
            let content = content.clone();
            let source = source.clone();
            let stable_comment_id = stable_comment_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT i.id
                        FROM issues i
                        JOIN projects p ON i.project_id = p.id
                        WHERE p.key = ?1 AND i.number = ?2
                        LIMIT 1
                        ",
                        params![project_key_upper.as_str(), issue_number],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    DbError::Row(format!(
                        "Issue {}/{} not found",
                        project_key_upper, issue_number
                    ))
                })?;
                let issue_id = row.text(0)?;
                let comment_id = stable_comment_id.unwrap_or_else(|| ids::mint_child(&issue_id));
                let now = chrono::Utc::now().timestamp() as i32;
                let seq = crate::issues::comments::next_issue_comment_seq(conn, &issue_id).await?;

                conn.execute(
                    "
                    INSERT OR IGNORE INTO comments (id, issue_id, content, source, created_at, seq)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                    ",
                    params![
                        comment_id.as_str(),
                        issue_id.as_str(),
                        content.as_str(),
                        source.as_str(),
                        now,
                        seq
                    ],
                )
                .await?;

                let mut existing = conn
                    .query(
                        "SELECT issue_id, content, source, created_at FROM comments WHERE id=?1",
                        params![comment_id.as_str()],
                    )
                    .await?;
                let existing = existing.next().await?.ok_or_else(|| {
                    DbError::Row("comment missing after idempotent insert".into())
                })?;
                if existing.text(0)? != issue_id
                    || existing.text(1)? != content
                    || existing.text(2)? != source
                {
                    return Err(DbError::Row(format!(
                        "comment identity {comment_id} already exists with different content"
                    )));
                }
                let durable_created_at = existing.i64(3)? as i32;
                Ok((comment_id, issue_id, durable_created_at))
            })
        })
        .await
        .map_err(|e| {
            if e.to_string().contains("not found") {
                e.to_string()
            } else {
                format!("Failed to insert comment: {e}")
            }
        })
}

/// Resolve a written artifact version's `confirmed` flag. Confirmation is a
/// one-shot job-progress trigger, not a per-version gate:
/// - once any version is confirmed, later writes keep it confirmed;
/// - a patch before confirmation inherits the unconfirmed state (a
///   request-changes revision stays Blocked until the human confirms);
/// - a fresh create with no prior (or an unconfirmed prior) takes the node's
///   policy (`auto` -> confirmed, `user` -> awaits the human).
fn resolve_confirmed(
    is_patch: bool,
    prior_confirmed: Option<bool>,
    policy: ConfirmPolicy,
    resume_gate: bool,
) -> bool {
    if resume_gate {
        return false;
    }
    match (is_patch, prior_confirmed) {
        (_, Some(true)) => true,
        (true, Some(false)) => false,
        _ => matches!(policy, ConfirmPolicy::Auto),
    }
}

fn terminal_handoff_suffix(should_arm_terminal_interrupt: bool) -> &'static str {
    if should_arm_terminal_interrupt {
        " — applied; this turn now ends for review (an intentional handoff by Cairn — any interruption notice that follows is the turn boundary, not a user abort)"
    } else {
        ""
    }
}

/// What a delivery producer's `create-pr` write did, for its reply: the head
/// it names, and that the turn goes on. The PR opens from this version through
/// the recipe's PR node (or the existing PR is updated in place); the review
/// and the filer's notice follow from that, so the agent needs no second act.
async fn publication_suffix(orch: &Orchestrator, job_id: &str, artifact_id: &str) -> String {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok();
    let (branch, captured, open_pr) = match &db {
        Some(db) => (
            crate::jobs::queries::get_job(db, job_id)
                .await
                .ok()
                .and_then(|job| job.branch),
            db.query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE id = ?1",
                (artifact_id.to_string(),),
            )
            .await
            .ok()
            .flatten(),
            db.query_opt_text(
                "SELECT COALESCE(github_pr_url, source_branch) FROM merge_requests
                 WHERE job_id = ?1 AND status = 'open'
                 ORDER BY opened_at DESC LIMIT 1",
                (job_id.to_string(),),
            )
            .await
            .ok()
            .flatten(),
        ),
        None => (None, None, None),
    };
    let head = captured
        .map(|sha| format!(" at `{}`", &sha[..sha.len().min(12)]))
        .unwrap_or_default();
    let branch = branch
        .map(|branch| format!(" from `{branch}`{head}"))
        .unwrap_or(head);
    let pr = match open_pr {
        Some(url) => format!("updates the open PR ({url}) in place"),
        None => "opens your PR through this recipe's PR step; `cairn:~` shows it once it is open"
            .to_string(),
    };
    format!(
        "\nPublication requested{branch}: this {pr}. Your turn and session go on: keep working, or end the turn to wait for review and check feedback, which wakes this same session. Write `create-pr` again only when the committed head or the PR prose changes."
    )
}

fn output_artifact_name_matches(artifact_name: Option<&str>, required_name: Option<&str>) -> bool {
    match required_name {
        Some(required) => artifact_name.unwrap_or("document") == required,
        // Mirror recompute's unnamed-contract fallback: any artifact can satisfy
        // an output contract only when there is a schema but no required name.
        None => true,
    }
}

fn should_arm_output_artifact_interrupt(
    is_patch: bool,
    artifact_name: Option<&str>,
    required_name: Option<&str>,
    has_output_contract: bool,
) -> bool {
    has_output_contract && !is_patch && output_artifact_name_matches(artifact_name, required_name)
}

/// Whether a write's stored identity is a create-pr artifact: by the addressed
/// name, or, through the generic `/artifact` alias, by the name it resolved to.
fn is_create_pr_identity(
    artifact_name: Option<&str>,
    output_name: &str,
    artifact_type: &str,
) -> bool {
    artifact_name == Some("create-pr") || output_name == "create-pr" || artifact_type == "create-pr"
}

fn create_pr_artifact_details(
    payload: &serde_json::Value,
    artifact_name: Option<&str>,
    stored_output_name: Option<&str>,
    stored_artifact_type: &str,
) -> Option<(String, Option<String>)> {
    // Keyed on the written artifact's OWN name/type, never on the terminal
    // contract name: a ctx-self write under a create-pr-terminal node must not
    // sync the PR.
    let is_create_pr = artifact_name == Some("create-pr")
        || stored_output_name == Some("create-pr")
        || stored_artifact_type == "create-pr";
    if !is_create_pr {
        return None;
    }

    let title = payload.get("title")?.as_str()?.to_string();
    let body = payload
        .get("body")
        .and_then(|value| value.as_str())
        .map(str::to_string);
    Some((title, body))
}

fn active_run_id_for_job(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let Ok(processes) = orch.process_state.processes.lock() else {
        return None;
    };
    let run_id = processes
        .iter()
        .find(|(_, process)| process.job_id.as_deref() == Some(job_id))
        .map(|(run_id, _)| run_id.clone());
    run_id
}

fn arm_terminal_interrupt_for_job(orch: &Orchestrator, job_id: &str) {
    let run_id = active_run_id_for_job(orch, job_id);

    if let Some(run_id) = run_id {
        if !crate::backends::stdin::arm_terminal_handoff(&orch.process_state, &run_id) {
            log::warn!(
                "Failed to arm terminal interrupt for output artifact job {} run {}",
                job_id,
                run_id
            );
        }
    } else {
        log::warn!(
            "No active run found to arm terminal interrupt for output artifact job {}",
            job_id
        );
    }
}

/// Apply a structured artifact patch.
///
/// Supported patch forms:
/// - field merge patch: shallow merge artifact fields over the prior object;
/// - text replacement patch: `{old_string,new_string,replace_all?,field?}` edits
///   an existing top-level string field: `field`, else `content` or `body`
///   when it contains old_string, else the one other string field that does
///   (reported in `adjustments`).
fn apply_artifact_patch(
    base: serde_json::Value,
    patch: &serde_json::Value,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Value, String> {
    if let Some(edit) = TextReplacement::from_payload(patch)? {
        apply_artifact_text_replacement(base, patch, edit, adjustments)
    } else {
        Ok(merge_artifact_payload(base, patch))
    }
}

/// Refuse a write whose payload carries keys the artifact has no field for.
///
/// A field-merge patch is shallow-merged into the stored object, so an
/// undeclared key lands in the artifact's data verbatim. That is how a board
/// artifact ended up carrying a stray `field` key and a stale `content` tail: an
/// agent issued `{field: "scratch", content: "..."}`, reaching for a text
/// replacement but omitting `old_string`/`new_string`, so it was read as a field
/// merge instead. Schema validation ran and passed, because the schema did not
/// set `additionalProperties: false` (CAIRN-3283).
///
/// The schema's declared `properties` are therefore treated as the closed
/// vocabulary for a write, whatever the schema says about additional properties
/// for a reader. A schema that explicitly opts into extra keys
/// (`additionalProperties: true`) is honoured; one with no `properties` at all
/// declares no vocabulary and is left alone.
fn reject_undeclared_artifact_keys(
    schema: &serde_json::Value,
    payload: &serde_json::Value,
) -> Result<(), String> {
    let (Some(payload_obj), Some(properties)) = (
        payload.as_object(),
        schema.get("properties").and_then(|value| value.as_object()),
    ) else {
        return Ok(());
    };
    if schema
        .get("additionalProperties")
        .and_then(|value| value.as_bool())
        == Some(true)
    {
        return Ok(());
    }
    let unknown: Vec<String> = payload_obj
        .keys()
        .filter(|key| !properties.contains_key(*key))
        .map(|key| format!("`{key}`"))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let mut accepted: Vec<&str> = properties.keys().map(String::as_str).collect();
    accepted.sort_unstable();
    Err(format!(
        "Artifact write rejected: this artifact has no field {}. Its fields are: {}. \
         A create or field-merge patch carries the artifact's own fields; to edit prose in \
         place, send {{old_string, new_string}} (with an optional `field` selector) instead.",
        unknown.join(", "),
        accepted.join(", ")
    ))
}

fn apply_artifact_text_replacement(
    base: serde_json::Value,
    patch: &serde_json::Value,
    edit: TextReplacement<'_>,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Value, String> {
    let mut base_obj = base.as_object().cloned().ok_or_else(|| {
        "Artifact text replacement patch requires an existing object artifact".to_string()
    })?;
    let patch_obj = patch
        .as_object()
        .ok_or_else(|| "Artifact text replacement patch payload must be an object".to_string())?;

    reject_mixed_artifact_text_patch_keys(patch_obj)?;

    let edits = match patch_obj.get("field") {
        Some(field) => {
            let field = field.as_str().ok_or_else(|| {
                "Artifact text replacement field selector must be a string".to_string()
            })?;
            let current = base_obj
                .get(field)
                .and_then(|value| value.as_str())
                .ok_or_else(|| {
                    format!("Artifact text replacement field `{field}` is missing or not a string")
                })?;
            vec![(field.to_string(), edit.apply(current)?)]
        }
        None => {
            let edited = choose_artifact_text_fields(&base_obj, edit)?;
            adjustments.extend(edited.adjustment);
            edited
                .fields
                .into_iter()
                .map(|field| (field.name, field.replaced))
                .collect()
        }
    };
    for (field, updated) in edits {
        base_obj.insert(field, serde_json::Value::String(updated));
    }
    Ok(serde_json::Value::Object(base_obj))
}

fn reject_mixed_artifact_text_patch_keys(
    patch_obj: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    const HELPER_KEYS: &[&str] = &["old_string", "new_string", "replace_all", "field"];
    let extra_keys: Vec<&str> = patch_obj
        .keys()
        .map(String::as_str)
        .filter(|key| !HELPER_KEYS.contains(key))
        .collect();
    if extra_keys.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Artifact text replacement patch cannot be mixed with artifact field updates ({}) because those fields would be ambiguous; submit a separate field merge patch",
            extra_keys.join(", ")
        ))
    }
}

/// Apply a text replacement that names no `field` to the artifact fields it
/// means, among its top-level string fields. The prose field (`content`, else
/// `body`) is the default and takes the edit whenever it contains old_string;
/// otherwise the one other string field that does, or under `replace_all`
/// every one that does.
fn choose_artifact_text_fields(
    base_obj: &serde_json::Map<String, serde_json::Value>,
    edit: TextReplacement<'_>,
) -> Result<FieldsEdited, String> {
    let text = |name: &str| base_obj.get(name).and_then(|value| value.as_str());
    let default = ["content", "body"]
        .into_iter()
        .find(|candidate| text(candidate).is_some());
    // The default leads, so a refusal names the fields in the order they were tried.
    let texts: Vec<(&str, Option<&str>)> = default
        .into_iter()
        .chain(
            base_obj
                .keys()
                .map(String::as_str)
                .filter(|name| Some(*name) != default),
        )
        .filter_map(|name| Some((name, Some(text(name)?))))
        .collect();
    if texts.is_empty() {
        return Err(
            "Artifact text replacement needs a string field to edit; this artifact has none"
                .to_string(),
        );
    }
    edit.apply_where_found(&FieldSearch {
        noun: FieldNoun::Field,
        owner: "this artifact",
        default,
        texts: &texts,
    })
}

/// Merge a `patch` payload's keys over the existing artifact object (shallow,
/// per-key). A non-object base (or non-object patch) yields the patch as-is.
fn merge_artifact_payload(base: serde_json::Value, patch: &serde_json::Value) -> serde_json::Value {
    match base {
        serde_json::Value::Object(mut base_obj) => {
            if let Some(obj) = patch.as_object() {
                for (key, value) in obj {
                    base_obj.insert(key.clone(), value.clone());
                }
            }
            serde_json::Value::Object(base_obj)
        }
        _ => patch.clone(),
    }
}

/// Load the latest artifact version's parsed `data` and `confirmed` flag for a
/// job. The patch path merges a partial payload over the data; the `confirmed`
/// flag carries the one-shot confirmation across edits.
async fn load_latest_artifact(
    orch: &Orchestrator,
    job_id: &str,
    output_name: &str,
) -> Option<(serde_json::Value, bool)> {
    let job_id = job_id.to_string();
    let output_name = output_name.to_string();
    let Ok(db) = crate::execution::routing::owning_db_for_job(&orch.db, &job_id).await else {
        return None;
    };
    let row: Option<(String, i64)> = db
        .read(|conn| {
            let job_id = job_id.clone();
            let output_name = output_name.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data, confirmed FROM artifacts WHERE job_id = ?1 AND output_name = ?2 ORDER BY version DESC LIMIT 1",
                        params![job_id.as_str(), output_name.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)?)))
                    .transpose()
            })
        })
        .await
        .ok()
        .flatten();
    row.and_then(|(data, confirmed)| {
        serde_json::from_str(&data)
            .ok()
            .map(|value| (value, confirmed != 0))
    })
}

/// A `page` artifact is the page store's alone: it validates a page's files,
/// versions it across a thread's sessions, and keeps it out of the terminal
/// contract. A generic write that would create one is refused toward the
/// address that does all of that.
fn refuse_generic_page(artifact_type: Option<&str>) -> Result<(), String> {
    if artifact_type == Some(crate::pages::PAGE_ARTIFACT_TYPE) {
        return Err(
            "A page is written at cairn:~/pages/<name>, which checks its files and versions it across the thread's sessions; a generic artifact named `page` is refused."
                .to_string(),
        );
    }
    Ok(())
}

/// Resolve an artifact write's stored identity and schema type.
///
/// Resolve a written artifact's stored identity `(artifact_type, output_name)`.
///
/// The addressed `cairn:~/<name>` is the artifact's identity: the name keys its
/// per-name version chain (`output_name`) and labels the row (`artifact_type`).
/// When the caller used the generic `/artifact` alias (no name), fall back to the
/// node's terminal contract name.
fn artifact_identity(
    contract: &ResolvedArtifactContract,
    artifact_name: Option<&str>,
) -> Result<(String, String), String> {
    use crate::execution::review_rounds::VERDICT_TYPE;

    let name = artifact_name
        .or_else(|| {
            contract
                .recipe_terminal
                .then_some(contract.terminal_name.as_deref())
                .flatten()
        })
        .unwrap_or("document");
    if contract.recipe_terminal
        && contract.addressed == AddressedArtifact::Terminal
        && matches!(&contract.validation_schema, Some(crate::models::OutputSchema::Preset(preset)) if preset == VERDICT_TYPE)
    {
        return Ok((VERDICT_TYPE.to_string(), name.to_string()));
    }
    if name == VERDICT_TYPE {
        return Err(
            "The review-verdict type is reserved for a recipe's verdict output.".to_string(),
        );
    }
    Ok((name.to_string(), name.to_string()))
}

/// The job whose authenticated agent run made this request, or `None` when no
/// agent run did. A desktop operator's request carries no run, and a caller
/// that speaks for no run names none. The CLI's `_cairn_origin` stamp is not
/// consulted: an agent's own shell runs the CLI under its run, and that write
/// is still the agent's, so the review push must leave it out.
async fn writing_agent_job(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    if request.speaks_for_no_run() {
        return None;
    }
    super::run_context::authenticated_agent(&orch.db, request)
        .await
        .ok()
        .map(|agent| agent.job_id)
}

/// The project store lock a review verdict's write holds from resolving the
/// head it is stamped with until its row is inserted, so no bookmark move lands
/// between the two. `None` when the job has no local project repository, where
/// head resolution refuses the write anyway.
async fn verdict_store_lock(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    job_id: &str,
) -> Result<Option<crate::orchestrator::JjStoreGuard>, String> {
    let project_id = db
        .query_opt_text(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    let repository = crate::projects::crud::resolve_local_repo_path_and_key(&orch.db, &project_id)
        .await
        .ok()
        .and_then(|(path, _)| path)
        .filter(|path| !path.trim().is_empty());
    let Some(repository) = repository else {
        return Ok(None);
    };
    let store = crate::jj::project_store_dir(&orch.config_dir, std::path::Path::new(&repository));
    crate::mcp::vcs::acquire_store_lock(
        orch,
        Some(&store),
        crate::orchestrator::StoreLockClass::Foreground,
        "review verdict write",
        crate::mcp::vcs::STORE_LOCK_TIMEOUT,
    )
    .await
    .map_err(|busy| format!("The verdict was not recorded: {busy}"))
}

/// A parking point between a review verdict's head resolution and its insert,
/// for a test to move a bookmark in exactly that window.
#[cfg(any(test, feature = "test-utils"))]
pub mod verdict_pause {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};
    use tokio::sync::Notify;

    type Pause = (Arc<Notify>, Arc<Notify>);
    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);

    /// Park the next verdict write of `job_id` once its head is resolved.
    /// Returns `(reached, resume)`.
    pub fn after_head(job_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PAUSES
            .lock()
            .unwrap()
            .insert(job_id.to_string(), pause.clone());
        pause
    }

    pub(super) async fn reached(job_id: &str) {
        let pause = PAUSES.lock().unwrap().remove(job_id);
        if let Some((reached, resume)) = pause {
            reached.notify_one();
            resume.notified().await;
        }
    }
}

/// Store the next version of `(job_id, output_name)`. `written_by_job_id` is
/// the agent job whose run wrote it (see [`writing_agent_job`]), or `None`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn store_artifact(
    orch: &Orchestrator,
    job_id: &str,
    artifact_type: &str,
    output_name: &str,
    data_json: String,
    confirmed: bool,
    report_handoff: bool,
    written_by_job_id: Option<&str>,
) -> Result<StoredArtifact, String> {
    store_artifact_version(
        orch,
        job_id,
        artifact_type,
        output_name,
        data_json,
        confirmed,
        report_handoff,
        written_by_job_id,
        false,
        false,
    )
    .await
}

/// [`store_artifact`], marking the version a resume gate's when
/// `resumes_producer`, in the same write that stores it, so no census reads it
/// as a terminal chain's pending version in between. `holds_store_lock` is set
/// when the calling write already holds the project's store lock, which a
/// review verdict's write otherwise takes.
#[allow(clippy::too_many_arguments)]
async fn store_artifact_version(
    orch: &Orchestrator,
    job_id: &str,
    artifact_type: &str,
    output_name: &str,
    data_json: String,
    confirmed: bool,
    report_handoff: bool,
    written_by_job_id: Option<&str>,
    resumes_producer: bool,
    holds_store_lock: bool,
) -> Result<StoredArtifact, String> {
    let job_id = job_id.to_string();
    let artifact_type = artifact_type.to_string();
    let output_name = output_name.to_string();
    let written_by_job_id = written_by_job_id.map(str::to_string);
    let db = crate::execution::routing::owning_db_for_job(&orch.db, &job_id).await?;
    let is_verdict = artifact_type == crate::execution::review_rounds::VERDICT_TYPE;
    // Lock order: the store lock, then the database write, as every store
    // writer that journals its move takes them. Held until this returns.
    let _store_guard = if is_verdict && !holds_store_lock {
        verdict_store_lock(orch, &db, &job_id).await?
    } else {
        None
    };
    let review = if is_verdict {
        let schema = cairn_workflow::output_schemas::load_embedded_preset_schema(&artifact_type)?;
        let value = serde_json::from_str(&data_json).map_err(|error| error.to_string())?;
        validate_against_schema(&schema, &value)?;
        let write = crate::artifacts::review_anchor::prepare_write(
            orch,
            &db,
            &job_id,
            &output_name,
            written_by_job_id.as_deref(),
        )
        .await?;
        #[cfg(any(test, feature = "test-utils"))]
        verdict_pause::reached(&job_id).await;
        Some(write)
    } else {
        None
    };
    let written_at_commit = match &review {
        Some(review) => Some(review.head.clone()),
        None => crate::artifacts::written_at_commit(orch, &db, &job_id).await,
    };
    let (stored, delivery) = db
        .write(|conn| {
            let review = review.clone();
            let written_at_commit = written_at_commit.clone();
            let written_by_job_id = written_by_job_id.clone();
            let job_id = job_id.clone();
            let data_json = data_json.clone();
            let artifact_type = artifact_type.clone();
            let output_name = output_name.clone();
            Box::pin(async move {
                if let Some(review) = &review {
                    review.advance_conn(conn, &job_id).await?;
                }
                let stored = insert_next_artifact_version(
                    conn,
                    &job_id,
                    &artifact_type,
                    &output_name,
                    &data_json,
                    confirmed,
                    written_at_commit.as_deref(),
                    written_by_job_id.as_deref(),
                )
                .await?;
                if resumes_producer {
                    conn.execute(
                        "UPDATE artifacts SET resumes_producer = 1 WHERE id = ?1",
                        params![stored.artifact_id.as_str()],
                    )
                    .await?;
                }
                if report_handoff {
                    crate::execution::report_resolution::note_confirmed_conn(
                        conn,
                        &stored.artifact_id,
                        crate::execution::report_resolution::DoneVia::Handoff,
                    )
                    .await?;
                }
                let delivery = if review.is_some() {
                    Some(
                        crate::execution::review_verdict_delivery::record_conn(
                            conn,
                            &stored.artifact_id,
                        )
                        .await?,
                    )
                } else {
                    None
                };
                Ok((stored, delivery))
            })
        })
        .await
        .map_err(|e| format!("Failed to store artifact: {}", e))?;
    if let Some(delivery) = delivery {
        delivery.notify(orch).await;
    }
    Ok(stored)
}

/// Append versions to a job's artifact chains in one write, outside the write
/// verb: no contract, no gate, no pull-request sync. For a record Cairn itself
/// restores (a resolved pull request's create-pr record and the draft written
/// over it), never for a caller's content. Each entry is `(name, data,
/// confirmed)`; the name is both the chain and the type. Returns each stored
/// version number, in order.
pub(crate) async fn append_restored_artifact_versions(
    orch: &Orchestrator,
    job_id: &str,
    versions: Vec<(String, serde_json::Value, bool)>,
) -> Result<Vec<i32>, String> {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id).await?;
    let encoded = versions
        .iter()
        .map(|(name, data, confirmed)| {
            serde_json::to_string(data)
                .map(|json| (name.clone(), json, *confirmed))
                .map_err(|e| format!("Failed to serialize artifact: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let written_at_commit = crate::artifacts::written_at_commit(orch, &db, job_id).await;
    let owned_job_id = job_id.to_string();
    let stored = db
        .write(|conn| {
            let job_id = owned_job_id.clone();
            let encoded = encoded.clone();
            let written_at_commit = written_at_commit.clone();
            Box::pin(async move {
                let mut stored = Vec::with_capacity(encoded.len());
                for (name, json, confirmed) in &encoded {
                    stored.push(
                        insert_next_artifact_version(
                            conn,
                            &job_id,
                            name,
                            name,
                            json,
                            *confirmed,
                            written_at_commit.as_deref(),
                            None,
                        )
                        .await?,
                    );
                }
                Ok(stored)
            })
        })
        .await
        .map_err(|e| format!("Failed to store artifact: {e}"))?;
    for (stored, (_, data, confirmed)) in stored.iter().zip(versions) {
        let artifact = crate::models::Artifact {
            id: stored.artifact_id.clone(),
            job_id: Some(job_id.to_string()),
            artifact_type: stored.artifact_type.clone(),
            schema_version: 1,
            data,
            version: stored.version,
            parent_version_id: stored.parent_version_id.clone(),
            output_name: stored.output_name.clone(),
            created_at: stored.created_at as i64,
            updated_at: stored.updated_at as i64,
            seen_at: None,
            confirmed,
        };
        orch.notifier.artifact(&db, &artifact).await;
    }
    Ok(stored.iter().map(|stored| stored.version).collect())
}

/// Insert the next version in an artifact's `(job_id, output_name)` chain.
///
/// Each distinct addressed name a node writes owns an independent version chain:
/// the parent/version lookup is scoped to `output_name`, so a write to name A
/// never bumps name B's version and links its parent only within its own chain.
/// A node that only ever writes one name increments exactly as a per-job chain
/// did.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_next_artifact_version(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    artifact_type: &str,
    output_name: &str,
    data_json: &str,
    confirmed: bool,
    written_at_commit: Option<&str>,
    written_by_job_id: Option<&str>,
) -> Result<StoredArtifact, DbError> {
    // Claim the chain before reading its head. Two transactions that insert
    // different rows never conflict, so two concurrent writers of one chain
    // each read the same head and took the same version. Both now bump this
    // chain's one counter row: the second is a write-write conflict, and its
    // transaction re-runs against the head the first committed.
    let chain = format!("{job_id}\u{1f}{output_name}");
    conn.execute(
        "INSERT INTO address_counters (kind, scope, last)
         SELECT 'artifact_chain', ?1, 0
          WHERE NOT EXISTS (SELECT 1 FROM address_counters
                             WHERE kind = 'artifact_chain' AND scope = ?1)",
        params![chain.as_str()],
    )
    .await?;
    conn.execute(
        "UPDATE address_counters SET last = last + 1 WHERE kind = 'artifact_chain' AND scope = ?1",
        params![chain.as_str()],
    )
    .await?;
    let mut rows = conn
        .query(
            "
            SELECT id, version
            FROM artifacts
            WHERE job_id = ?1 AND output_name = ?2
            ORDER BY version DESC
            LIMIT 1
            ",
            params![job_id, output_name],
        )
        .await?;
    let existing = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)? as i32)))
        .transpose()?;

    let (parent_version_id, version) = match existing {
        Some((parent_id, parent_version)) => (Some(parent_id), parent_version + 1),
        None => (None, 1),
    };
    let now = chrono::Utc::now().timestamp() as i32;
    let artifact_id = ids::mint_child(job_id);

    conn.execute(
        "
        INSERT INTO artifacts (
            id, job_id, artifact_type, schema_version, data, version,
            parent_version_id, output_name, confirmed, created_at, updated_at, written_at_commit,
            written_by_job_id
        )
        VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?9, ?9, ?10, ?11)
        ",
        params![
            artifact_id.as_str(),
            job_id,
            artifact_type,
            data_json,
            version,
            parent_version_id.as_deref(),
            output_name,
            if confirmed { 1 } else { 0 },
            now,
            written_at_commit,
            written_by_job_id
        ],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::artifact_version_written(conn, &artifact_id)
        .await?;
    if let Some(writer) = written_by_job_id {
        crate::execution::artifact_reads::record_read_conn(
            conn,
            writer,
            job_id,
            Some(output_name),
            version.into(),
        )
        .await?;
    }

    Ok(StoredArtifact {
        artifact_id,
        artifact_type: artifact_type.to_string(),
        version,
        parent_version_id,
        output_name: Some(output_name.to_string()),
        created_at: now,
        updated_at: now,
    })
}

async fn job_node_execution(
    orch: &Orchestrator,
    job_id: &str,
) -> DbResult<Option<(Option<String>, Option<String>)>> {
    let job_id = job_id.to_string();
    let db = crate::execution::routing::owning_db_for_job(&orch.db, &job_id)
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
    use super::{
        apply_artifact_patch, drop_inherited_undeclared_keys, merge_artifact_payload,
        refuse_thread_session_artifact, reject_undeclared_artifact_keys, resolve_confirmed,
        should_arm_output_artifact_interrupt, validate_against_schema,
    };
    use crate::models::ConfirmPolicy;
    use serde_json::json;

    #[test]
    fn a_closed_schema_sheds_inherited_undeclared_keys_and_an_open_one_keeps_them() {
        let closed = json!({
            "type": "object",
            "properties": {"current_intent": {"type": "string"}},
            "additionalProperties": false
        });
        let mut merged = json!({"current_intent": "x", "rulings_append": null});
        drop_inherited_undeclared_keys(&closed, None, &mut merged);
        assert_eq!(merged, json!({"current_intent": "x"}));
        validate_against_schema(&closed, &merged).expect("the shed object validates");

        // A key the caller sent is not inherited, so it is never shed here: it
        // stays to fail validation rather than vanishing from an accepted write.
        let submitted = json!({"current_intent": "y", "rulings_append": []});
        let mut merged = submitted.clone();
        drop_inherited_undeclared_keys(&closed, submitted.as_object(), &mut merged);
        assert_eq!(merged, submitted);
        assert!(validate_against_schema(&closed, &merged).is_err());

        let open = json!({
            "type": "object",
            "properties": {"title": {"type": "string"}}
        });
        let mut merged = json!({"title": "x", "field": "content"});
        drop_inherited_undeclared_keys(&open, None, &mut merged);
        assert_eq!(merged, json!({"title": "x", "field": "content"}));
    }

    #[test]
    fn a_thread_session_artifact_is_refused_with_where_its_record_lives() {
        refuse_thread_session_artifact(0, 0, "library", None, Some("arc")).unwrap_err();
        refuse_thread_session_artifact(0, 0, "library", None, Some("plan")).unwrap_err();
        assert!(
            refuse_thread_session_artifact(0, 0, "library", Some("research"), Some("plan")).is_ok(),
            "a thread's sub-agent task keeps its return artifact"
        );
        assert!(refuse_thread_session_artifact(12, 1, "builder", None, Some("plan")).is_ok());
    }

    #[test]
    fn create_takes_policy() {
        assert!(!resolve_confirmed(false, None, ConfirmPolicy::User, false));
        assert!(resolve_confirmed(false, None, ConfirmPolicy::Auto, false));
    }

    /// A resume gate is a new request on every write: a create or a patch,
    /// after a confirmed version or not, is stored unconfirmed.
    #[test]
    fn every_resume_gate_version_waits_for_its_own_confirmation() {
        for is_patch in [false, true] {
            for prior in [None, Some(false), Some(true)] {
                assert!(!resolve_confirmed(
                    is_patch,
                    prior,
                    ConfirmPolicy::User,
                    true
                ));
            }
        }
    }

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

    #[test]
    fn edit_after_confirmation_never_rearms_the_gate() {
        // The one-shot guarantee: once confirmed, any later write keeps it
        // confirmed regardless of policy or mode.
        assert!(resolve_confirmed(
            true,
            Some(true),
            ConfirmPolicy::User,
            false
        ));
        assert!(resolve_confirmed(
            false,
            Some(true),
            ConfirmPolicy::User,
            false
        ));
        assert!(resolve_confirmed(
            true,
            Some(true),
            ConfirmPolicy::Auto,
            false
        ));
    }

    #[test]
    fn create_pr_artifact_details_detects_stored_create_pr_name() {
        // The generic `/artifact` alias resolves its identity to the terminal
        // name, so a create-pr write is stored under `output_name = create-pr`.
        let payload = json!({"title":"Updated PR", "body":"Fresh description"});
        let details =
            super::create_pr_artifact_details(&payload, None, Some("create-pr"), "create-pr");
        assert_eq!(
            details,
            Some((
                "Updated PR".to_string(),
                Some("Fresh description".to_string())
            ))
        );
    }

    #[test]
    fn create_pr_artifact_details_ignores_non_pr_artifacts() {
        let payload = json!({"title":"Plan", "body":"Not a PR"});
        assert!(
            super::create_pr_artifact_details(&payload, Some("plan"), Some("plan"), "plan")
                .is_none()
        );
    }

    #[test]
    fn output_artifact_interrupt_arms_only_matching_creates() {
        assert!(should_arm_output_artifact_interrupt(
            false,
            Some("create-pr"),
            Some("create-pr"),
            true
        ));
        assert!(!should_arm_output_artifact_interrupt(
            true,
            Some("create-pr"),
            Some("create-pr"),
            true
        ));
        assert!(!should_arm_output_artifact_interrupt(
            false,
            Some("notes"),
            Some("create-pr"),
            true
        ));
        assert!(!should_arm_output_artifact_interrupt(
            false,
            Some("create-pr"),
            Some("create-pr"),
            false
        ));
        assert!(should_arm_output_artifact_interrupt(
            false,
            Some("checkpoint"),
            None,
            true
        ));
        assert!(should_arm_output_artifact_interrupt(
            false,
            None,
            Some("document"),
            true
        ));
    }

    /// [`apply_artifact_patch`] with the adjustments it reports rendered as
    /// the reply lines they become.
    fn patch_artifact(
        base: serde_json::Value,
        patch: &serde_json::Value,
    ) -> Result<(serde_json::Value, String), String> {
        let mut adjustments = Vec::new();
        let patched = apply_artifact_patch(base, patch, &mut adjustments)?;
        Ok((patched, cairn_common::adjustment::render(&adjustments)))
    }

    #[test]
    fn patch_merges_over_base_keeping_unedited_fields() {
        let base = json!({"title": "Original", "content": "old", "summary": "s"});
        let (merged, _) = patch_artifact(base, &json!({"content": "new"})).unwrap();
        // Edited field updated; required + untouched fields preserved.
        assert_eq!(merged["title"], "Original");
        assert_eq!(merged["content"], "new");
        assert_eq!(merged["summary"], "s");
    }

    #[test]
    fn text_patch_updates_content_and_discards_helper_keys() {
        let base = json!({"title": "Original", "content": "old text", "summary": "s"});
        let (patched, _) = patch_artifact(
            base,
            &json!({"old_string": "old", "new_string": "new", "replace_all": true}),
        )
        .unwrap();

        assert_eq!(patched["content"], "new text");
        assert!(patched.get("old_string").is_none());
        assert!(patched.get("new_string").is_none());
        assert!(patched.get("replace_all").is_none());
        assert!(patched.get("field").is_none());
    }

    #[test]
    fn text_patch_can_target_explicit_summary_field() {
        let base = json!({"title": "Original", "content": "unchanged", "summary": "stale summary"});
        let (patched, _) = patch_artifact(
            base,
            &json!({"old_string": "stale", "new_string": "fresh", "field": "summary"}),
        )
        .unwrap();

        assert_eq!(patched["content"], "unchanged");
        assert_eq!(patched["summary"], "fresh summary");
    }

    /// The default field keeps an edit it contains even when another field
    /// contains old_string too, and says nothing about where it went.
    #[test]
    fn text_patch_defaults_to_content_before_body() {
        let base = json!({"title": "Original", "content": "stale content", "body": "stale body"});
        let (patched, adjusted) =
            patch_artifact(base, &json!({"old_string": "stale", "new_string": "fresh"})).unwrap();

        assert_eq!(patched["content"], "fresh content");
        assert_eq!(patched["body"], "stale body");
        assert_eq!(adjusted, "");
    }

    #[test]
    fn text_patch_falls_back_to_the_one_other_field_containing_old_string() {
        let base = json!({"title": "Stale title", "body": "PR body"});
        let (patched, adjusted) =
            patch_artifact(base, &json!({"old_string": "Stale", "new_string": "Fresh"})).unwrap();

        assert_eq!(patched["title"], "Fresh title");
        assert_eq!(patched["body"], "PR body");
        assert_eq!(
            adjusted,
            "Adjusted: `payload.field` absent (`body` by default) \u{2192} `title` (the only field containing old_string)."
        );
    }

    #[test]
    fn text_patch_refuses_old_string_in_several_non_default_fields() {
        let base = json!({"content": "x", "summary": "stale", "title": "stale"});
        let refusal =
            patch_artifact(base, &json!({"old_string": "stale", "new_string": "y"})).unwrap_err();
        assert!(
            refusal.contains(
                "old_string occurs in more than one field of this artifact: summary, title."
            ),
            "{refusal}"
        );
    }

    #[test]
    fn text_patch_rejects_missing_old_string() {
        let base = json!({"title": "Original", "content": "current text"});
        let refusal = patch_artifact(
            base,
            &json!({"old_string": "missing", "new_string": "fresh"}),
        )
        .unwrap_err();
        assert!(refusal.starts_with("old_string not found"), "{refusal}");
        assert!(
            refusal.contains("Searched every text field of this artifact: content, title; old_string matched in none of them."),
            "{refusal}"
        );
    }

    #[test]
    fn text_patch_rejects_duplicate_match_without_replace_all() {
        let base = json!({"title": "Original", "content": "dup dup"});
        patch_artifact(base, &json!({"old_string": "dup", "new_string": "new"})).unwrap_err();
    }

    #[test]
    fn text_patch_replace_all_updates_every_match() {
        let base = json!({"title": "Original", "content": "dup dup"});
        let (patched, _) = patch_artifact(
            base,
            &json!({"old_string": "dup", "new_string": "new", "replace_all": true}),
        )
        .unwrap();

        assert_eq!(patched["content"], "new new");
    }

    #[test]
    fn text_patch_rejects_mixed_field_updates() {
        let base =
            json!({"title": "Original", "content": "stale content", "summary": "old summary"});
        patch_artifact(
            base,
            &json!({"old_string": "stale", "new_string": "fresh", "summary": "new summary"}),
        )
        .unwrap_err();
    }

    /// The board artifact's actual corruption, reproduced at the write seam: a
    /// patch reaching for a text replacement but missing `old_string` is read as
    /// a field merge, and both keys would land in the stored object verbatim.
    #[test]
    fn a_payload_key_the_artifact_has_no_field_for_is_refused() {
        let schema = json!({
            "type": "object",
            "properties": {"title": {"type": "string"}, "scratch": {"type": "string"}},
            "required": ["title"]
        });

        reject_undeclared_artifact_keys(&schema, &json!({"field": "scratch", "content": "x"}))
            .unwrap_err();
    }

    /// The schema-open case and the well-formed case both still write.
    #[test]
    fn declared_keys_and_open_schemas_still_write() {
        let schema = json!({
            "type": "object",
            "properties": {"title": {"type": "string"}, "scratch": {"type": "string"}}
        });
        assert!(reject_undeclared_artifact_keys(&schema, &json!({"scratch": "s"})).is_ok());

        let open = json!({
            "type": "object",
            "additionalProperties": true,
            "properties": {"title": {"type": "string"}}
        });
        assert!(reject_undeclared_artifact_keys(&open, &json!({"anything": 1})).is_ok());

        // No declared vocabulary to check against.
        let shapeless = json!({"type": "object"});
        assert!(reject_undeclared_artifact_keys(&shapeless, &json!({"anything": 1})).is_ok());
    }

    #[test]
    fn patch_adds_new_keys() {
        let merged = merge_artifact_payload(json!({"title": "t"}), &json!({"content": "c"}));
        assert_eq!(merged["title"], "t");
        assert_eq!(merged["content"], "c");
    }
}

#[cfg(test)]
mod capture_tests {
    //! Server-side capture of a schema-constrained call's native structured
    //! output as its return artifact (CAIRN-2505).
    use crate::db::DbState;
    use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::{LocalDb, RowExt, SearchIndex};
    use cairn_db::turso::params;
    use serde_json::json;
    use std::sync::Arc;

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("capture.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::resource_support::testing::port(),
        )
        .build();
        (orch, local)
    }

    /// An execution-less job's writes are never user-gated: with no recipe
    /// node and execution there is no terminal or `context-self` policy to
    /// take, so every version is stored confirmed and none can become a
    /// pending approval. That is why no execution-less path recomputes an
    /// issue's `needs_approval` on an artifact write.
    #[tokio::test]
    async fn an_execution_less_jobs_writes_are_never_user_gated() {
        let (orch, db) = orch_with_db().await;
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1);
             INSERT INTO jobs (id, issue_id, project_id, status, uri_segment, created_at, updated_at) VALUES ('solo','i','p','running','planner',1,1);",
        )
        .await
        .unwrap();
        for name in [None, Some("plan"), Some("proposal")] {
            let contract = super::resolve_artifact_contract(&orch, "solo", None, name).await;
            assert!(
                matches!(contract.confirm_policy, crate::models::ConfirmPolicy::Auto),
                "{name:?}"
            );
            assert!(!contract.is_resume_gate(), "{name:?}");
        }
    }

    /// A call contract whose custom schema requires a numeric `score`.
    fn score_contract() -> String {
        serde_json::to_string(&crate::models::DelegatedOutputContract {
            schema_type: crate::models::OutputSchema::Custom(json!({
                "type": "object",
                "properties": {"score": {"type": "number"}},
                "required": ["score"],
                "additionalProperties": false
            })),
            tool_name: None,
            description: None,
        })
        .unwrap()
    }

    /// Seed a node-less call (job carrying a persisted `output_contract` + NULL
    /// recipe_node_id) plus its run. A NULL `contract` models a non-call run.
    async fn seed_call(db: &LocalDb, job_id: &str, run_id: &str, contract: Option<String>) {
        let job_id = job_id.to_string();
        let run_id = run_id.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            let contract = contract.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, agent_config_id, output_contract, created_at, updated_at) VALUES (?1,'e','i','p','running','web-researcher',?2,1,1)",
                    params![job_id.as_str(), contract.as_deref()],
                ).await?;
                conn.execute(
                    "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES (?1,?2,'i','live',1,1)",
                    params![run_id.as_str(), job_id.as_str()],
                ).await?;
                Ok(())
            })
        }).await.unwrap();
    }

    /// The terminal write through the handler itself, on a Codex run: it arms
    /// the boundary and pauses the goal under the boundary's own claim before
    /// it returns. A thread with no goal is sent no status, and a refused pause
    /// still stores the write and arms the boundary, which pauses again.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_terminal_write_pauses_the_codex_goal_before_it_returns() {
        use crate::agent_process::process::{GoalPause, RunHandle};
        use crate::backends::codex::FakeRefusal;
        for (goal, refusal) in [
            (Some("active"), FakeRefusal::Nothing),
            (None, FakeRefusal::Nothing),
            (Some("active"), FakeRefusal::Pause),
        ] {
            let fail_pause = refusal == FakeRefusal::Pause;
            let (orch, db) = orch_with_db().await;
            seed_call(&db, "j-call", "r-call", Some(score_contract())).await;
            db.execute(
                "UPDATE jobs SET uri_segment = 'caller' WHERE id = 'j-call'",
                (),
            )
            .await
            .unwrap();
            let (control, requests, _) =
                crate::backends::codex::fake_goal_control_for_test(goal, refusal, "p2", "p1");
            let mut handle = RunHandle::new(
                Arc::new(std::sync::Mutex::new(None)),
                Arc::new(std::sync::Mutex::new(Some(control))),
                None,
                Some("j-call".into()),
            );
            handle.backend = Some("codex".into());
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register("r-call".into(), handle);
            let request = crate::mcp::types::McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: std::env::temp_dir().to_string_lossy().to_string(),
                run_id: Some("r-call".to_string()),
                tool: "write".to_string(),
                payload: json!({}),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            };

            super::write_artifact_change(
                &orch,
                &request,
                "prj",
                7,
                1,
                "caller",
                None,
                Some("return"),
                &json!({"score": 7}),
                false,
                false,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("goal {goal:?}, fail {fail_pause}: {error}"));

            let case = format!("goal {goal:?}, pause refused {fail_pause}");
            assert!(orch.process_state.terminal_tool_armed("r-call"), "{case}");
            assert_eq!(artifact_count(&db, "j-call").await, 1, "{case}");
            let sent: Vec<String> = requests
                .lock()
                .unwrap()
                .iter()
                .map(|request| {
                    let method = request["method"].as_str().unwrap_or_default();
                    match request["params"]["status"].as_str() {
                        Some(status) => format!("{method} {status}"),
                        None => method.to_string(),
                    }
                })
                .collect();
            let observed =
                crate::backends::stdin::inspect_goal(&orch.process_state, "r-call").unwrap();
            match (goal, fail_pause) {
                (Some(_), false) => {
                    assert_eq!(
                        sent,
                        ["thread/goal/get", "thread/goal/set paused"],
                        "{case}"
                    );
                    let observed = observed.expect("the goal is still there");
                    assert_eq!(
                        serde_json::to_value(observed.status).unwrap(),
                        json!("paused")
                    );
                    assert!(
                        matches!(observed.claim, Some(GoalPause::Interrupted)),
                        "the pause stakes the boundary's own claim: {:?}",
                        observed.claim
                    );
                }
                (None, _) => {
                    assert_eq!(sent, ["thread/goal/get"], "{case}: no status is set");
                    assert!(observed.is_none(), "{case}");
                }
                (Some(_), true) => {
                    // A refused status write is followed by the client's own
                    // read of what the provider holds; nothing else is set.
                    assert_eq!(
                        sent[..2],
                        ["thread/goal/get", "thread/goal/set paused"],
                        "{case}"
                    );
                    assert!(
                        sent[2..].iter().all(|request| request == "thread/goal/get"),
                        "{case}: {sent:?}"
                    );
                    let observed = observed.expect("the goal is still there");
                    assert_eq!(
                        serde_json::to_value(observed.status).unwrap(),
                        json!("active"),
                        "{case}: the refused pause left it for the boundary"
                    );
                    assert!(observed.claim.is_none(), "{case}: {:?}", observed.claim);
                }
            }
        }
    }

    async fn artifact_count(db: &LocalDb, job_id: &str) -> i64 {
        let job_id = job_id.to_string();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM artifacts WHERE job_id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                row.i64(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn artifact_versions_keep_the_producing_bookmark_not_checkout_head() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-call", "r-call", Some(score_contract())).await;
        let checkout = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(checkout.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "test@cairn.local"]);
        git(&["config", "user.name", "Cairn Test"]);
        git(&["commit", "--allow-empty", "-q", "-m", "plan baseline"]);
        let baseline = git(&["rev-parse", "HEAD"]);
        git(&["commit", "--allow-empty", "-q", "-m", "checkout ahead"]);
        let checkout_head = git(&["rev-parse", "HEAD"]);
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = crate::jj::project_store_dir(&orch.config_dir, checkout.path());
        crate::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
        crate::jj::create_bookmark_at(&jj, &store, "producer", &baseline).unwrap();
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![checkout.path().to_str().unwrap()],
        )
        .await
        .unwrap();

        // A producer without a branch still writes, with explicit unknown provenance.
        let branchless = super::store_artifact(
            &orch,
            "j-call",
            "notes",
            "notes",
            "{}".into(),
            true,
            false,
            None,
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET branch = 'producer' WHERE id = 'j-call'",
            (),
        )
        .await
        .unwrap();
        let v1 = super::store_artifact(
            &orch,
            "j-call",
            "plan",
            "plan",
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET uri_segment = 'builder', node_name = 'builder' WHERE id = 'j-call'",
            (),
        )
        .await
        .unwrap();
        crate::pages::write_page(
            &orch,
            &crate::pages::PageAddress::parse("cairn://p/prj/7/1/builder/pages/sketch").unwrap(),
            &crate::pages::PageWriter { job_id: "j-call".into() },
            &json!({"title": "Sketch", "files": {"index.js": "export default function Page() { return null; }"}}),
            false,
            false,
        ).await.unwrap();
        crate::jj::set_bookmark_at(&jj, &store, "producer", &checkout_head).unwrap();
        let v2 = super::store_artifact(
            &orch,
            "j-call",
            "plan",
            "plan",
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            v2.parent_version_id.as_deref(),
            Some(v1.artifact_id.as_str())
        );
        super::append_restored_artifact_versions(
            &orch,
            "j-call",
            vec![("plan".into(), json!({}), true)],
        )
        .await
        .unwrap();

        assert!(
            super::capture_call_structured_output(&orch, "r-call", json!({"score": 7}),)
                .await
                .unwrap()
        );

        let provenance = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT output_name, version, written_at_commit FROM artifacts \
                     WHERE job_id = 'j-call' ORDER BY output_name, version",
                            (),
                        )
                        .await?;
                    let mut values = Vec::new();
                    while let Some(row) = rows.next().await? {
                        values.push((row.text(0)?, row.i64(1)?, row.opt_text(2)?));
                    }
                    Ok(values)
                })
            })
            .await
            .unwrap();
        assert_eq!(branchless.version, 1);
        assert_eq!(
            provenance,
            vec![
                ("notes".into(), 1, None),
                ("pages/sketch".into(), 1, Some(baseline.clone())),
                ("plan".into(), 1, Some(baseline)),
                ("plan".into(), 2, Some(checkout_head.clone())),
                ("plan".into(), 3, Some(checkout_head.clone())),
                ("return".into(), 1, Some(checkout_head)),
            ]
        );
        db.execute("UPDATE jobs SET branch = 'missing' WHERE id = 'j-call'", ())
            .await
            .unwrap();
        let unknown = super::store_artifact(
            &orch,
            "j-call",
            "plan",
            "plan",
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(unknown.version, 4);
        let commit = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE job_id = ?1 AND output_name = ?2 AND version = ?3",
                params!["j-call", "plan", 4],
            )
            .await
            .unwrap();
        assert_eq!(commit, None);
        assert_eq!(artifact_count(&db, "j-call").await, 7);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn verdict_keeps_its_round_anchor_across_turns_and_requires_a_committed_head() {
        use crate::execution::review_rounds::{settle_conn, Rounds, VERDICT_TYPE};
        use crate::orchestrator::attention_push::Wake;

        let (orch, db) = orch_with_db().await;
        seed_call(&db, "review", "review-run", None).await;
        let checkout = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(checkout.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "test@cairn.local"]);
        git(&["config", "user.name", "Cairn Test"]);
        let commit = |subject: &str| {
            git(&["commit", "--allow-empty", "-q", "-m", subject]);
            git(&["rev-parse", "HEAD"])
        };
        let a = commit("round-one");
        let b = commit("builder changed after task wait");
        let c = commit("builder changed after verdict");
        let d = commit("proven replay");
        let e = commit("unreadable replay");
        let f = commit("moved during a verdict write");
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = crate::jj::project_store_dir(&orch.config_dir, checkout.path());
        crate::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
        crate::jj::create_bookmark_at(&jj, &store, "builder-branch", &a).unwrap();
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![checkout.path().to_str().unwrap()],
        )
        .await
        .unwrap();

        let mut recipe = crate::models::RecipeFile::from_yaml(include_str!(
            "../../../../../packs/core/recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(Some("default".into()), None);
        let reviewer = recipe
            .nodes
            .iter_mut()
            .find(|node| node.name == "Review")
            .unwrap();
        reviewer.agent_config.as_mut().unwrap().rounds = None;
        let reviewer_id = reviewer.id.clone();
        let mut snapshot = crate::models::ExecutionSnapshot::new(
            crate::models::RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            crate::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: crate::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        // Shaped as a stewarding launch shapes it, so the closing approval
        // gate finds the review that follows the builder on its branch.
        crate::execution::branch_target::prune_for_contribution(&mut snapshot).unwrap();
        let snapshot = snapshot.to_json().unwrap();
        db.execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
            params![snapshot],
        )
        .await
        .unwrap();
        db.execute_script(format!(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, branch, status, uri_segment, created_at, updated_at)
                VALUES('builder','e','i','p','builder-branch','idle','builder',1,1);
             UPDATE jobs SET recipe_node_id = '{reviewer_id}', parent_job_id = 'builder',
                branch = 'builder-branch', uri_segment = 'review' WHERE id = 'review';"
        )).await.unwrap();

        let start = |sequence: i64, reason: &'static str| {
            let db = db.clone();
            let orch = &orch;
            async move {
                let turn = format!("turn-{sequence}");
                db.execute(
                    "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                     VALUES(?1,'session','review',?2,'pending',?3,1,1)",
                    params![turn.as_str(), sequence, reason],
                ).await.unwrap();
                crate::execution::jobs::start_turn(orch, &turn, "review-run").unwrap();
            }
        };
        let anchor = || {
            db.query_one(
                "SELECT review_anchor_round, review_anchor_head FROM jobs WHERE id = 'review'",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
        };
        let store_verdict = |payload: serde_json::Value| {
            super::store_artifact(
                &orch,
                "review",
                VERDICT_TYPE,
                "verdict",
                payload.to_string(),
                true,
                false,
                Some("review"),
            )
        };
        let approval = json!({"verdict":"approved","notes":format!("Earlier SHA: {a}")});

        start(1, "initial").await;
        assert_eq!(anchor().await.unwrap(), (1, a.clone()));
        for bad in [
            json!({"verdict":"approved","commit":a}),
            json!({"verdict":"approved","head":a}),
            json!({"verdict":"changes_requested"}),
            json!({"verdict":"changes_requested","findings":[]}),
        ] {
            assert!(store_verdict(bad)
                .await
                .err()
                .unwrap()
                .contains("does not match its schema"));
        }
        db.execute(
            "UPDATE turns SET state = 'completed' WHERE id = 'turn-1'",
            (),
        )
        .await
        .unwrap();
        crate::jj::set_bookmark_at(&jj, &store, "builder-branch", &b).unwrap();
        start(2, "follow_up").await; // task return, no round request
        assert_eq!(anchor().await.unwrap(), (1, a.clone()));
        let refusal = store_verdict(approval.clone())
            .await
            .err()
            .expect("moved head must be refused");
        for evidence in [a.as_str(), b.as_str(), "builder changed after task wait"] {
            assert!(refusal.contains(evidence), "{refusal}");
        }
        assert_eq!(artifact_count(&db, "review").await, 0);
        assert_eq!(anchor().await.unwrap(), (1, b.clone()));
        let stored = store_verdict(approval.clone()).await.unwrap();
        let stamp = db
            .query_one(
                "SELECT written_at_commit, written_by_job_id FROM artifacts WHERE id = ?1",
                params![stored.artifact_id],
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(stamp, (b.clone(), "review".to_string()));
        db.execute(
            "UPDATE turns SET state = 'completed' WHERE id = 'turn-2'",
            (),
        )
        .await
        .unwrap();

        crate::jj::set_bookmark_at(&jj, &store, "builder-branch", &c).unwrap();
        start(3, "follow_up").await; // system notice, also not a round request
        assert_eq!(anchor().await.unwrap(), (1, b));
        db.execute(
            "UPDATE turns SET state = 'completed' WHERE id = 'turn-3'",
            (),
        )
        .await
        .unwrap();
        let outcome = db
            .write(|conn| {
                Box::pin(
                    async move { settle_conn(conn, Some("builder"), "review", Wake::Wake).await },
                )
            })
            .await
            .unwrap();
        assert_eq!(outcome, Rounds::UnboundedStarted { round: 2 });
        start(4, "follow_up").await;
        assert_eq!(anchor().await.unwrap(), (2, c.clone()));

        db.execute_script(format!(
            "INSERT INTO branch_advance_acceptances
                (id, project_id, store_path, branch, head_before, head_after, base_branch,
                 base_commit, captured_operation, dropped_commits_json, inherited_drops_json, status, created_at)
             VALUES('r1','p','/store','builder-branch','{c}','{d}','main','base','op','[]','[]','accepted',3),
                   ('r2','p','/store','builder-branch','{d}','{e}','main','base','op','[]','[]','accepted',4);
             INSERT INTO replay_comparisons
                (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
             VALUES('p','/store','builder-branch','{c}','{d}','unchanged',NULL,3),
                   ('p','/store','builder-branch','{d}','{e}','unreadable','unavailable',4);"
        )).await.unwrap();
        crate::jj::set_bookmark_at(&jj, &store, "builder-branch", &d).unwrap();
        let replayed = store_verdict(approval.clone()).await.unwrap();
        assert_eq!(replayed.version, 2);
        assert_eq!(anchor().await.unwrap(), (2, d));
        crate::jj::set_bookmark_at(&jj, &store, "builder-branch", &e).unwrap();
        let unreadable = store_verdict(approval.clone()).await.err().unwrap();
        assert!(unreadable.contains("unreadable replay"), "{unreadable}");

        db.execute("UPDATE jobs SET branch = 'missing' WHERE id = 'review'", ())
            .await
            .unwrap();
        let refusal = store_verdict(approval.clone()).await.err().unwrap();
        assert!(
            refusal.contains("could not resolve the head of `missing`"),
            "{refusal}"
        );
        assert_eq!(artifact_count(&db, "review").await, 2);

        db.execute("UPDATE jobs SET rounds_run = 3 WHERE id = 'review'", ())
            .await
            .unwrap();
        start(5, "follow_up").await;
        db.execute(
            "UPDATE jobs SET branch = 'builder-branch' WHERE id = 'review'",
            (),
        )
        .await
        .unwrap();
        let refusal = store_verdict(approval.clone()).await.err().unwrap();
        assert!(refusal.contains(&format!("Review `{e}`")), "{refusal}");
        assert_eq!(artifact_count(&db, "review").await, 2);
        assert_eq!(anchor().await.unwrap(), (3, e.clone()));
        let stored = store_verdict(approval.clone()).await.unwrap();
        let stamp = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE id = ?1",
                params![stored.artifact_id],
            )
            .await
            .unwrap();
        assert_eq!(stamp.as_deref(), Some(e.as_str()));

        // Only the reviewer writes its own verdict: the builder writing it, a
        // sub-task writing it, and a task writing a verdict of its own are
        // refused, and nothing is stored.
        db.execute_script(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, branch, status, uri_segment, created_at, updated_at)
                VALUES('sub','e','i','p','review','builder-branch','running','sub',1,1),
                      ('adhoc','e','i','p','builder','builder-branch','running','adhoc',1,1);",
        )
        .await
        .unwrap();
        let write_as = |job: &'static str, writer: &'static str| {
            super::store_artifact(
                &orch,
                job,
                VERDICT_TYPE,
                "verdict",
                approval.to_string(),
                true,
                false,
                Some(writer),
            )
        };
        for (job, writer) in [("review", "builder"), ("review", "sub"), ("adhoc", "adhoc")] {
            let refused = write_as(job, writer).await.err().unwrap();
            assert!(
                refused.contains("Only the reviewer producing the declared verdict"),
                "{job} by {writer}: {refused}"
            );
        }
        assert_eq!(artifact_count(&db, "review").await, 3);
        assert_eq!(artifact_count(&db, "adhoc").await, 0);

        // A bookmark move that arrives while a verdict write has resolved its
        // head waits for the store lock, so the verdict is stamped with the
        // head it resolved and the move lands after it.
        let (reached, resume) = super::verdict_pause::after_head("review");
        // Another task, as a concurrent writer is: the lock refuses re-entry
        // from the task that holds it.
        let mover = cairn_common::task::spawn({
            let (orch, store, jj, f) = (orch.clone(), store.clone(), jj.clone(), f.clone());
            async move {
                reached.notified().await;
                let blocked = orch
                    .acquire_jj_store_lock_with_timeout(
                        &store,
                        crate::orchestrator::StoreLockClass::Foreground,
                        "test bookmark move",
                        Some(std::time::Duration::from_millis(300)),
                    )
                    .await;
                assert!(blocked.is_err(), "the verdict write holds the store lock");
                resume.notify_one();
                let _guard = orch
                    .acquire_jj_store_lock(
                        &store,
                        crate::orchestrator::StoreLockClass::Foreground,
                        "test bookmark move",
                    )
                    .await;
                crate::jj::set_bookmark_at(&jj, &store, "builder-branch", &f).unwrap();
            }
        });
        let written = store_verdict(approval).await.unwrap();
        mover.await.unwrap();
        let stamp = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE id = ?1",
                params![written.artifact_id],
            )
            .await
            .unwrap();
        assert_eq!(stamp.as_deref(), Some(e.as_str()));
        assert_eq!(
            crate::jj::bookmark_commit(&jj, &store, "builder-branch").as_deref(),
            Some(f.as_str())
        );
        let gate = |head: String| {
            let (db, store) = (db.clone(), store.clone());
            async move {
                crate::execution::review_verdicts::require_approval(
                    &db,
                    &store,
                    "e",
                    "p",
                    "builder-branch",
                    &head,
                )
                .await
            }
        };
        assert_eq!(gate(e.clone()).await.unwrap().commit, e);
        let refused = gate(f.clone()).await.unwrap_err();
        assert!(
            refused.contains(&format!("approved `{e}`, not head `{f}`")),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn captures_conforming_output_as_return_artifact() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-call", "r-call", Some(score_contract())).await;

        assert!(
            super::capture_call_structured_output(&orch, "r-call", json!({"score": 7}))
                .await
                .unwrap(),
            "a fresh conforming result is captured"
        );
        assert_eq!(artifact_count(&db, "j-call").await, 1);

        // Idempotent: once the artifact exists, capture is a no-op (the model's
        // own write, if any, is never clobbered and no duplicate is stored).
        assert!(
            !super::capture_call_structured_output(&orch, "r-call", json!({"score": 9}))
                .await
                .unwrap(),
            "capture is a no-op once the artifact exists"
        );
        assert_eq!(artifact_count(&db, "j-call").await, 1);
    }

    #[tokio::test]
    async fn rejects_non_conforming_output_without_storing() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-bad", "r-bad", Some(score_contract())).await;

        // Silent provider non-conformance surfaces as a loud failure, never data.
        assert!(
            super::capture_call_structured_output(&orch, "r-bad", json!({"nope": true}))
                .await
                .is_err()
        );
        assert_eq!(artifact_count(&db, "j-bad").await, 0);
    }

    #[tokio::test]
    async fn no_op_when_run_carries_no_output_contract() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-node", "r-node", None).await;

        // A run with no persisted output contract (a node, not a call) is left
        // to its own artifact-write flow — unchanged.
        assert!(
            !super::capture_call_structured_output(&orch, "r-node", json!({"score": 7}))
                .await
                .unwrap()
        );
        assert_eq!(artifact_count(&db, "j-node").await, 0);
    }
}
