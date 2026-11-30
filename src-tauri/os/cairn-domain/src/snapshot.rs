//! Execution snapshot types for self-contained runtime state.
//!
//! When an execution starts, we snapshot the entire configuration so that:
//! - Recipe/agent/skill file deletion doesn't break running executions
//! - Execution can be resumed even if config files changed
//! - Full audit trail of what configuration was used

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::agent::OutputSchema;
use super::allotment::AllotmentEntry;
use super::common::{Model, ModelSelection, RuntimeExtras};
use super::execution::TriggerType;
use super::permissions::{Fence, LegacyOnEscape, LegacySandbox};
use super::recipe::{BranchTarget, Continuity, RecipeEdge, RecipeNode, RecipeTrigger};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum DelegatedSessionMode {
    #[default]
    New,
    Fork,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedSessionStrategy {
    #[serde(default)]
    pub mode: DelegatedSessionMode,
}

/// Durable record of one delegated task or call.
///
/// Stored as a row of the `delegated_packets` table, keyed by execution and
/// packet id, so a status change rewrites one small row rather than the
/// execution snapshot (cairn/5597). Packets written by earlier builds still sit
/// in the snapshot's [`ExecutionSnapshot::inline_delegated_packets`] until the
/// backfill moves them.
// No `Eq`: `output_contract` can carry an inline custom JSON Schema
// (`serde_json::Value`), which is `PartialEq` but not `Eq`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedWorkPacket {
    pub id: String,
    pub parent_job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_use_id: Option<String>,
    pub origin: DelegationOrigin,
    pub title: String,
    /// The task's prompt, held only while the packet is `Pending`. Expansion
    /// copies it into the context node it creates, and a call's prompt goes
    /// straight to the call's own launch, so no later state needs it here.
    /// Packets written before the table existed carry it in every state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub problem_statement: Option<String>,
    /// SHA-256 of the prompt, hex: what a retried spawn is matched against once
    /// the prompt itself is gone. Absent on packets written before it existed,
    /// which still carry the prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_digest: Option<String>,
    pub agent_config_id: String,
    pub ownership: DelegatedOwnershipScope,
    #[serde(default)]
    pub session: DelegatedSessionStrategy,
    #[serde(default)]
    pub acceptance: Vec<String>,
    pub output_contract: DelegatedOutputContract,
    pub status: DelegatedStatus,
    #[serde(default)]
    pub materialized_node_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_artifact_job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_index: Option<i32>,
    /// The allotment the spawn asked for, replacing the agent's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<AllotmentEntry>>,
    /// Whether the spawning agent requested this packet run in the background
    /// (fire-and-forget). Persisted so the finalize-time resume handler can tell
    /// an intentional background batch (expected: no successor turn) from a
    /// genuinely broken blocking parent. `#[serde(default)]` keeps pre-field
    /// snapshots deserializable as non-background.
    #[serde(default)]
    pub background: bool,
    /// The spawning call returned without this batch's result: its wait
    /// parked, or the turn that made the call had already ended. The settled
    /// result is then owed to the parent by the completion path, through the
    /// claimed resume of a parked turn or, failing that, a `tasks:` notice.
    /// Never set for a batch the call answered inline, so a child whose run is
    /// finalized again never re-delivers what the parent already has.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owed_by_notice: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DelegationOrigin {
    TaskTool,
    Manager,
    Planner,
    /// An ephemeral agent call (CAIRN-2481): a node-less run created directly
    /// with a pre-materialized packet, never expanded into a recipe node.
    CallTool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DelegatedStatus {
    Pending,
    Materialized,
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedOwnershipScope {
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<Fence>,
    #[serde(default, skip_serializing)]
    pub sandbox: Option<LegacySandbox>,
    #[serde(default, skip_serializing)]
    pub on_escape: Option<LegacyOnEscape>,
}

// No `Eq`: `schema_type` may carry an inline custom JSON Schema
// (`serde_json::Value`), which is `PartialEq` but not `Eq`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedOutputContract {
    /// The delegated task's output schema: a preset name (serialized as a bare
    /// string, e.g. `"return"`) or an inline custom JSON Schema (serialized as an
    /// object). `OutputSchema` is untagged, so the on-disk `schemaType` key stays
    /// back-compatible with snapshots written before custom schemas existed.
    pub schema_type: OutputSchema,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl DelegatedOutputContract {
    /// The artifact name / URI segment the delegated child writes its result to.
    /// A preset uses its own name (defaulting to `return` when empty); a custom
    /// inline schema always writes to the canonical `return` artifact.
    pub fn artifact_name(&self) -> String {
        match &self.schema_type {
            OutputSchema::Preset(name) if !name.is_empty() => name.clone(),
            _ => "return".to_string(),
        }
    }
}

/// Snapshot of a recipe at execution time
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeSnapshot {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub trigger: RecipeTrigger,
    pub nodes: Vec<RecipeNode>,
    pub edges: Vec<RecipeEdge>,
}

/// How a provider session chooses among compatible configured accounts.
///
/// Serialized as `"automatic"` or `{"account": "<stable account id>"}`. The
/// policy is read when each provider session is created; it never changes the
/// account of a process that is already running.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProviderAccountPolicy {
    /// Choose the available account with the most model-relevant headroom.
    Automatic,
    /// Use exactly this account, failing closed when it is unavailable.
    Account(String),
}

/// Snapshot of an agent configuration at execution time
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSnapshot {
    pub id: String,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub tools: Vec<String>,
    /// The agent's allotment: the pools and models a node running it selects
    /// within at its own launch. Empty means the workspace's default allotment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<AllotmentEntry>,
    /// A launch pin: when set, this agent runs exactly this backend+model and
    /// no selection is made. Set by an operator's concrete choice at launch or
    /// in the snapshot editor, and on snapshots frozen before selection moved
    /// to each node's launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<ModelSelection>,
    /// Account policy for the next provider session; absent means automatic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_account: Option<ProviderAccountPolicy>,
    pub disallowed_tools: Option<Vec<String>>,
    /// Skill IDs attached to this agent (None = inherit all available skills)
    pub skills: Option<Vec<String>>,
    /// Per-agent override for the thread seed token budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_budget_tokens: Option<i32>,
    /// Per-agent override for the number of visible era summaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_eras: Option<i32>,
    /// Worktree fence behavior for sandbox escapes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<Fence>,
    /// Legacy permission fields, accepted on read and collapsed into `fence`.
    #[serde(default, skip_serializing)]
    pub sandbox: Option<LegacySandbox>,
    #[serde(default, skip_serializing)]
    pub on_escape: Option<LegacyOnEscape>,
    /// Backend-specific runtime parameters (effort, thinking) that go with a
    /// pinned `selection`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extras: Option<RuntimeExtras>,
    /// Legacy flat resolved model — deserialize-only input consumed by
    /// `migrate_on_read` to build `selection`; never serialized.
    #[serde(default, skip_serializing)]
    pub model: Option<Model>,
    /// Legacy flat resolved backend — deserialize-only, see `model`.
    #[serde(default, skip_serializing)]
    pub resolved_backend: Option<String>,
    /// When this agent snapshot was last explicitly edited, in epoch seconds.
    ///
    /// `None` means the snapshot still tracks the agent definition it was
    /// resolved from. A long-lived host — a thread session, which can run for
    /// months — re-resolves an unedited snapshot from files on each turn so an
    /// authored prompt change still reaches it, and leaves an edited one alone
    /// so a per-thread customization is not silently reverted. An execution's
    /// snapshot is frozen either way; its reproducibility guarantee does not
    /// depend on this field.
    ///
    /// Stamped server-side by the one canonical edit door
    /// (`execution::snapshot_edit::update_execution_agent`); a caller-supplied
    /// patch cannot write it, because [`merge_agent_patch`] strips it.
    /// `#[serde(default)]` reads every pre-existing snapshot as unedited, which
    /// is the correct reading for all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edited_at: Option<i64>,
}

/// Snapshot of a skill configuration at execution time
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillSnapshot {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(flatten)]
    pub prompt: SkillPrompt,
    pub allowed_tools: Option<Vec<String>>,
}

/// A snapshotted skill's prompt: its text, or the sha256 of a text the
/// private database stores once for every snapshot that names it
/// (`cairn-db` `storage::skill_prompts`).
///
/// The same few dozen skill bodies were copied into every execution's
/// snapshot, about 92% of the column. A snapshot is written with the text and
/// stored by reference, so the inline form stays valid forever: a snapshot a
/// writer never shared, or one in a team replica (which has no prompt table),
/// reads exactly as before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SkillPrompt {
    Inline {
        prompt: String,
    },
    Shared {
        #[serde(rename = "promptSha256")]
        prompt_sha256: String,
    },
}

impl SkillPrompt {
    pub fn inline(prompt: impl Into<String>) -> Self {
        SkillPrompt::Inline {
            prompt: prompt.into(),
        }
    }
}

/// The key a skill's [`SkillPrompt::Inline`] text is stored under.
pub const SKILL_PROMPT_KEY: &str = "prompt";
/// The key a skill's [`SkillPrompt::Shared`] reference is stored under.
pub const SKILL_PROMPT_SHA256_KEY: &str = "promptSha256";

/// Context about what triggered the execution
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerContext {
    /// Issue ID if triggered by an issue
    pub issue_id: Option<String>,
    /// Project ID
    pub project_id: String,
    /// How the execution was triggered
    pub trigger_type: TriggerType,
    /// Event payload for event-driven triggers (JobEnded, SkillCalled).
    /// Flows to downstream agents via context edges from the trigger node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_payload: Option<serde_json::Value>,
    /// Attribution for who initiated this execution: `Some("external")` when
    /// started by an authenticated external caller (e.g. a driving CLI session),
    /// `None`/absent for the default user-initiated start. Display and audit
    /// only — it does not gate anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiated_via: Option<String>,
}

/// Complete execution snapshot - everything needed to run/display an execution
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionSnapshot {
    /// The recipe configuration at execution time
    pub recipe: RecipeSnapshot,
    /// All agents referenced by the recipe (keyed by agent ID)
    pub agents: HashMap<String, AgentSnapshot>,
    /// All skills referenced by agents (keyed by skill ID)
    pub skills: HashMap<String, SkillSnapshot>,
    /// Context about what triggered this execution
    pub trigger_context: TriggerContext,
    /// Delegated packets as builds before the `delegated_packets` table wrote
    /// them: inline, where every status change rewrote the whole snapshot
    /// (cairn/5597). Read-only. Nothing appends here; the packet store reads
    /// these through until the backfill moves them into the table and strips
    /// the key. The field stays typed so a whole-snapshot rewrite keeps them and
    /// a move into a team re-keys them.
    #[serde(
        rename = "delegatedPackets",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub inline_delegated_packets: Vec<DelegatedWorkPacket>,
    /// Which branch target this execution actually ran under. The graph above is
    /// already transformed to match; this records the choice for display and
    /// debugging. Pre-existing snapshots deserialize as `New`.
    #[serde(default)]
    pub branch_target: BranchTarget,
    /// What this execution does with committed work left by earlier executions
    /// on the same issue. Read by `execution::continuity` when a branch-minting
    /// job resolves where to start. Pre-existing snapshots deserialize as
    /// `Auto`.
    #[serde(default)]
    pub continuity: Continuity,
    /// When the snapshot was created
    pub created_at: i64,
}

/// Overrides to apply when creating an execution snapshot
///
/// Used by start_recipe_execution to customize the snapshot before execution starts.
/// This allows editing the recipe graph and agent assignments at issue creation time.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotOverrides {
    /// Override the recipe (nodes/edges) from the template
    pub recipe: Option<RecipeSnapshot>,
    /// Override or add agents (keyed by agent ID)
    pub agents: Option<HashMap<String, AgentSnapshot>>,
}

/// Fields whose change invalidates a pinned `selection`.
///
/// A pin outranks the allotment, so a patch that moves `models` while leaving
/// a pin in place would be accepted, stored, and then ignored at launch: the
/// caller asking for `[lg]` and running the pinned model, with nothing
/// reporting a problem. Dropping the pin hands the node back to selection.
const SELECTION_INPUTS: &[&str] = &["models"];

/// Serialized name of [`AgentSnapshot::edited_at`], which no patch may set.
const EDITED_AT_FIELD: &str = "editedAt";

/// Shallow-merge a partial agent-snapshot patch over a stored snapshot and
/// validate the result as a complete [`AgentSnapshot`].
///
/// One merge grammar, two doors: the post-create `executions/{seq}` patch edits
/// an execution that is already running, and a launch delta edits the snapshot
/// an execution is about to freeze. They differ in when they apply and in what
/// each door authorizes, not in what a patch means, so they share this.
///
/// `base` is `None` for an agent the snapshot does not yet carry, in which case
/// the patch must itself be a complete snapshot and says so if it is not.
pub fn merge_agent_patch(
    base: Option<&AgentSnapshot>,
    patch: &serde_json::Map<String, serde_json::Value>,
) -> Result<AgentSnapshot, String> {
    // `editedAt` is a server-stamped fact about when an edit happened, not a
    // field an edit gets to assert. Dropping it here means a patch can neither
    // forge an edit (freezing a snapshot that was never customized) nor erase
    // one (handing a customized snapshot back to file re-resolution); a base
    // that already carries the stamp keeps it.
    let patch = &patch
        .iter()
        .filter(|(key, _)| key.as_str() != EDITED_AT_FIELD)
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<String, serde_json::Value>>();
    let merged = match base {
        Some(base) => {
            let mut fields = match serde_json::to_value(base) {
                Ok(serde_json::Value::Object(fields)) => fields,
                Ok(_) | Err(_) => return Err("Stored agent snapshot is not an object".to_string()),
            };
            for (key, value) in patch {
                fields.insert(key.clone(), value.clone());
            }
            if !patch.contains_key("selection")
                && SELECTION_INPUTS.iter().any(|key| patch.contains_key(*key))
            {
                fields.remove("selection");
            }
            serde_json::Value::Object(fields)
        }
        None => serde_json::Value::Object(patch.clone()),
    };

    serde_json::from_value::<AgentSnapshot>(merged)
        .map_err(|e| format!("Invalid agent snapshot after merge: {e}"))
}

impl ExecutionSnapshot {
    /// Create a new execution snapshot
    pub fn new(
        recipe: RecipeSnapshot,
        agents: HashMap<String, AgentSnapshot>,
        skills: HashMap<String, SkillSnapshot>,
        trigger_context: TriggerContext,
    ) -> Self {
        Self {
            recipe,
            agents,
            skills,
            trigger_context,
            inline_delegated_packets: Vec::new(),
            branch_target: BranchTarget::default(),
            continuity: Continuity::default(),
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    /// Serialize to JSON string for storage
    pub fn to_json(&self) -> Result<String, String> {
        serde_json::to_string(self).map_err(|e| format!("Failed to serialize snapshot: {}", e))
    }

    /// Re-key every routable id embedded in the snapshot for a private-to-team
    /// project move. Provider ids and backend session ids are intentionally not
    /// present in this pass.
    pub fn rekey_to_team(&mut self, team_id: &str) -> Result<(), String> {
        self.trigger_context.project_id =
            cairn_common::ids::rekey_to_team(&self.trigger_context.project_id, team_id)
                .map_err(|e| format!("re-keying snapshot project_id: {e}"))?;
        if let Some(issue_id) = &mut self.trigger_context.issue_id {
            *issue_id = cairn_common::ids::rekey_to_team(issue_id, team_id)
                .map_err(|e| format!("re-keying snapshot issue_id: {e}"))?;
        }
        for packet in &mut self.inline_delegated_packets {
            packet.id = cairn_common::ids::rekey_to_team(&packet.id, team_id)
                .map_err(|e| format!("re-keying delegated packet id: {e}"))?;
            packet.parent_job_id = cairn_common::ids::rekey_to_team(&packet.parent_job_id, team_id)
                .map_err(|e| format!("re-keying delegated packet parent_job_id: {e}"))?;
            if let Some(parent_turn_id) = &mut packet.parent_turn_id {
                *parent_turn_id = cairn_common::ids::rekey_to_team(parent_turn_id, team_id)
                    .map_err(|e| format!("re-keying delegated packet parent_turn_id: {e}"))?;
            }
            if let Some(result_artifact_job_id) = &mut packet.result_artifact_job_id {
                *result_artifact_job_id =
                    cairn_common::ids::rekey_to_team(result_artifact_job_id, team_id).map_err(
                        |e| format!("re-keying delegated packet result_artifact_job_id: {e}"),
                    )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_snapshot_serialization_roundtrip() {
        let snapshot = ExecutionSnapshot {
            branch_target: Default::default(),
            continuity: Default::default(),
            recipe: RecipeSnapshot {
                id: "recipe-1".to_string(),
                name: "Test Recipe".to_string(),
                description: Some("A test recipe".to_string()),
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            agents: HashMap::from([(
                "build".to_string(),
                AgentSnapshot {
                    edited_at: None,
                    id: "build".to_string(),
                    name: "Build Agent".to_string(),
                    description: "Builds things".to_string(),
                    prompt: "You are a build agent".to_string(),
                    tools: vec!["Read".to_string(), "Write".to_string()],
                    models: vec![AllotmentEntry::Pool("md".to_string())],
                    selection: None,
                    provider_account: None,
                    model: Some(Model::new(Model::SONNET)),
                    disallowed_tools: Some(vec!["Bash".to_string()]),
                    skills: Some(vec!["data-fetching".to_string()]),
                    fence: None,
                    sandbox: None,
                    on_escape: None,
                    resolved_backend: None,
                    extras: None,
                    seed_budget_tokens: None,
                    seed_eras: None,
                },
            )]),
            skills: HashMap::from([(
                "data-fetching".to_string(),
                SkillSnapshot {
                    id: "data-fetching".to_string(),
                    name: "Data Fetching".to_string(),
                    description: "React Query patterns".to_string(),
                    prompt: SkillPrompt::inline("Use React Query..."),
                    allowed_tools: Some(vec!["Read".to_string()]),
                },
            )]),
            trigger_context: TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "project-1".to_string(),
                trigger_type: TriggerType::Manual,

                event_payload: None,
                initiated_via: None,
            },
            inline_delegated_packets: vec![DelegatedWorkPacket {
                id: "pkt-1".to_string(),
                parent_job_id: "job-1".to_string(),
                parent_turn_id: Some("turn-1".to_string()),
                parent_tool_use_id: Some("tool-1".to_string()),
                origin: DelegationOrigin::TaskTool,
                title: "Explore".to_string(),
                problem_statement: Some("Investigate the bug".to_string()),
                prompt_digest: None,
                agent_config_id: "explore".to_string(),
                ownership: DelegatedOwnershipScope {
                    cwd: "/tmp/test".to_string(),
                    fence: None,
                    sandbox: None,
                    on_escape: None,
                },
                session: DelegatedSessionStrategy::default(),
                acceptance: vec!["Return findings".to_string()],
                output_contract: DelegatedOutputContract {
                    schema_type: OutputSchema::Preset("return".to_string()),
                    tool_name: None,
                    description: Some("Submit the task result".to_string()),
                },
                status: DelegatedStatus::Pending,
                materialized_node_ids: vec![],
                result_artifact_job_id: None,
                task_index: Some(0),
                models: None,
                background: false,
                owed_by_notice: false,
                created_at: 1234567890,
            }],
            created_at: 1234567890,
        };

        let json = snapshot.to_json().unwrap();
        let restored: ExecutionSnapshot = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.recipe.id, "recipe-1");
        assert_eq!(restored.agents.len(), 1);
        assert_eq!(restored.skills.len(), 1);
        assert_eq!(restored.trigger_context.project_id, "project-1");
        assert_eq!(restored.inline_delegated_packets.len(), 1);
        assert_eq!(
            restored.inline_delegated_packets[0]
                .output_contract
                .artifact_name(),
            "return"
        );
    }

    /// A skill's prompt reads in either stored form and writes back in the form
    /// it was read in; the inline form is the shape every snapshot had before.
    #[test]
    fn a_skill_prompt_round_trips_inline_or_shared() {
        let inline =
            r#"{"id":"s","name":"S","description":"d","prompt":"body","allowedTools":null}"#;
        let skill: SkillSnapshot = serde_json::from_str(inline).unwrap();
        assert_eq!(skill.prompt, SkillPrompt::inline("body"));
        assert_eq!(serde_json::to_string(&skill).unwrap(), inline);

        let shared = r#"{"id":"s","name":"S","description":"d","promptSha256":"ab","allowedTools":["Read"]}"#;
        let skill: SkillSnapshot = serde_json::from_str(shared).unwrap();
        assert_eq!(
            skill.prompt,
            SkillPrompt::Shared {
                prompt_sha256: "ab".into()
            }
        );
        assert_eq!(skill.allowed_tools, Some(vec!["Read".to_string()]));
        assert_eq!(serde_json::to_string(&skill).unwrap(), shared);
    }

    #[test]
    fn output_contract_backcompat_string_and_custom_schema() {
        // Old snapshots persisted the preset as a bare string under `schemaType`.
        let preset: DelegatedOutputContract =
            serde_json::from_str(r#"{"schemaType":"return"}"#).unwrap();
        assert_eq!(
            preset.schema_type,
            OutputSchema::Preset("return".to_string())
        );
        // A custom inline schema persists as an object.
        let custom: DelegatedOutputContract =
            serde_json::from_str(r#"{"schemaType":{"type":"object","required":["score"]}}"#)
                .unwrap();
        assert!(matches!(custom.schema_type, OutputSchema::Custom(_)));
        assert_eq!(custom.artifact_name(), "return");
        // A preset round-trips back to a bare string.
        let reser = serde_json::to_string(&preset).unwrap();
        assert!(reser.contains(r#""schemaType":"return""#), "{reser}");
    }

    /// Old snapshots (pre-event-payload) must deserialize without error.
    #[test]
    fn trigger_context_backward_compat_no_event_payload() {
        let json = r#"{
            "issueId": "iss-1",
            "projectId": "proj-1",
            "triggerType": "manual",
            "issueSkills": []
        }"#;
        let ctx: TriggerContext = serde_json::from_str(json).unwrap();
        assert_eq!(ctx.project_id, "proj-1");
        assert!(ctx.event_payload.is_none());
    }

    /// Snapshots with event_payload round-trip correctly.
    #[test]
    fn trigger_context_with_event_payload_roundtrip() {
        let ctx = TriggerContext {
            issue_id: None,
            project_id: "proj-1".to_string(),
            trigger_type: TriggerType::JobEnded,
            event_payload: Some(serde_json::json!({
                "jobId": "j1",
                "status": "complete"
            })),
            initiated_via: None,
        };
        let json = serde_json::to_string(&ctx).unwrap();
        let restored: TriggerContext = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.event_payload.unwrap()["status"], "complete");
    }

    /// Old snapshots without extras field deserialize cleanly (backward compat).
    #[test]
    fn agent_snapshot_backward_compat_no_extras() {
        let json = r#"{
            "id": "build",
            "name": "Build Agent",
            "description": "Builds things",
            "prompt": "You are a builder",
            "tools": ["Read"],
            "model": "sonnet",
            "disallowedTools": null,
            "skills": null,
            "permissionMode": null,
            "backend": null
        }"#;
        let snap: AgentSnapshot = serde_json::from_str(json).unwrap();
        assert_eq!(snap.id, "build");
        assert!(snap.extras.is_none());
        assert!(snap.seed_budget_tokens.is_none());
        assert!(snap.seed_eras.is_none());
    }

    #[test]
    fn agent_patch_merges_seed_policy_overrides() {
        let mut base: AgentSnapshot = serde_json::from_value(serde_json::json!({
            "id": "build",
            "name": "Build",
            "description": "",
            "prompt": "",
            "tools": []
        }))
        .unwrap();
        base.seed_budget_tokens = Some(12_000);

        let patch = serde_json::json!({"seedBudgetTokens": 24_000, "seedEras": 6});
        let merged = merge_agent_patch(None.or(Some(&base)), patch.as_object().unwrap()).unwrap();
        assert_eq!(merged.seed_budget_tokens, Some(24_000));
        assert_eq!(merged.seed_eras, Some(6));
    }

    /// AgentSnapshot with extras round-trips correctly.
    #[test]
    fn agent_snapshot_with_extras_roundtrip() {
        let snap = AgentSnapshot {
            edited_at: None,
            id: "test".to_string(),
            name: "Test".to_string(),
            description: "desc".to_string(),
            prompt: "prompt".to_string(),
            tools: vec![],
            models: vec![],
            selection: None,
            provider_account: None,
            model: None,
            disallowed_tools: None,
            skills: None,
            fence: None,
            sandbox: None,
            on_escape: None,
            resolved_backend: Some("codex".to_string()),
            extras: Some(RuntimeExtras {
                max_thinking_tokens: None,
                reasoning_effort: Some("high".to_string()),
                service_tier: Some("priority".to_string()),
            }),
            seed_budget_tokens: None,
            seed_eras: None,
        };
        let json = serde_json::to_string(&snap).unwrap();
        assert!(json.contains("reasoningEffort"));
        assert!(json.contains("serviceTier"));
        let restored: AgentSnapshot = serde_json::from_str(&json).unwrap();
        let extras = restored.extras.unwrap();
        assert_eq!(extras.reasoning_effort.as_deref(), Some("high"));
        assert_eq!(extras.service_tier.as_deref(), Some("priority"));
    }

    /// The account policy uses the wire shape the snapshot editor writes.
    #[test]
    fn provider_account_policy_round_trips_the_editor_shape() {
        assert_eq!(
            serde_json::to_value(ProviderAccountPolicy::Automatic).unwrap(),
            serde_json::json!("automatic")
        );
        assert_eq!(
            serde_json::to_value(ProviderAccountPolicy::Account("acc_b".to_string())).unwrap(),
            serde_json::json!({"account": "acc_b"})
        );
        let explicit: ProviderAccountPolicy =
            serde_json::from_value(serde_json::json!({"account": "acc_b"})).unwrap();
        assert_eq!(
            explicit,
            ProviderAccountPolicy::Account("acc_b".to_string())
        );
    }

    /// extras is omitted from JSON when None (skip_serializing_if).
    #[test]
    fn agent_snapshot_skips_null_extras() {
        let snap = AgentSnapshot {
            edited_at: None,
            id: "test".to_string(),
            name: "Test".to_string(),
            description: "desc".to_string(),
            prompt: "prompt".to_string(),
            tools: vec![],
            models: vec![],
            selection: None,
            provider_account: None,
            model: None,
            disallowed_tools: None,
            skills: None,
            fence: None,
            sandbox: None,
            on_escape: None,
            resolved_backend: None,
            extras: None,
            seed_budget_tokens: None,
            seed_eras: None,
        };
        let json = serde_json::to_string(&snap).unwrap();
        assert!(!json.contains("extras"));
    }

    /// A snapshot frozen while agents named a tier, a backend preference, and a
    /// label-routing record still loads: the retired keys are ignored, the pin
    /// it resolved to stands, and none of them is written back.
    #[test]
    fn a_snapshot_frozen_under_tiers_and_label_routing_still_loads() {
        let json = r#"{
            "recipe": {"id": "r-1", "name": "R", "description": null,
                       "trigger": "manual", "edges": [], "nodes": [
                {"id": "builder-1", "nodeType": "agent", "name": "Build",
                 "position": {"x": 0, "y": 0},
                 "agentConfig": {"agentConfigId": "build", "tier": "lg",
                                 "backend": "codex", "tierOverride": "md"}}
            ]},
            "agents": {"build": {
                "id": "build", "name": "Build", "description": "", "prompt": "p",
                "tools": [], "tier": "lg", "backend": "codex",
                "selection": {"backend": "codex", "model": "gpt-5.6-sol"},
                "extras": {"reasoningEffort": "high"}
            }},
            "skills": {},
            "triggerContext": {"issueId": null, "projectId": "p-1", "triggerType": "manual"},
            "modelRouting": {"labels": ["migration"], "ruleCount": 1, "decisions": {
                "build": {"source": "labelBinding", "rule": "r", "tier": "lg", "note": "n"}
            }},
            "createdAt": 1
        }"#;
        let snapshot: ExecutionSnapshot = serde_json::from_str(json).unwrap();
        let build = &snapshot.agents["build"];
        assert_eq!(
            build.selection.as_ref().unwrap().model.as_str(),
            "gpt-5.6-sol"
        );
        assert!(build.models.is_empty());
        let node = snapshot.recipe.nodes[0].agent_config.as_ref().unwrap();
        assert_eq!(node.agent_config_id.as_deref(), Some("build"));
        assert!(node.models.is_none() && node.constraints.is_empty());
        let written = snapshot.to_json().unwrap();
        for retired in ["\"tier\"", "tierOverride", "modelRouting"] {
            assert!(
                !written.contains(retired),
                "{retired} was written back: {written}"
            );
        }
        assert!(
            !written.contains("\"backend\":\"codex\",\"selection"),
            "{written}"
        );
    }

    /// A patch that moves the allotment drops a pin it would otherwise be
    /// ignored behind.
    #[test]
    fn a_patch_to_models_drops_the_pin() {
        let base: AgentSnapshot = serde_json::from_value(serde_json::json!({
            "id": "build", "name": "Build", "description": "", "prompt": "", "tools": [],
            "selection": {"backend": "claude", "model": "sonnet"}
        }))
        .unwrap();
        let patch = serde_json::json!({"models": ["lg"]});
        let merged = merge_agent_patch(Some(&base), patch.as_object().unwrap()).unwrap();
        assert!(merged.selection.is_none());
        assert_eq!(merged.models, vec![AllotmentEntry::Pool("lg".to_string())]);
    }

    /// event_payload is omitted from JSON when None (skip_serializing_if).
    #[test]
    fn trigger_context_skips_null_event_payload() {
        let ctx = TriggerContext {
            issue_id: None,
            project_id: "proj-1".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        };
        let json = serde_json::to_string(&ctx).unwrap();
        assert!(!json.contains("eventPayload"));
    }

    #[test]
    fn delegated_packet_defaults_session_to_new() {
        let json = r#"{
            "id": "pkt-1",
            "parentJobId": "job-1",
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "Investigate",
            "agentConfigId": "Explore",
            "ownership": {"cwd": "/tmp/test"},
            "acceptance": [],
            "outputContract": {"schemaType": "return"},
            "status": "pending",
            "createdAt": 123
        }"#;

        let packet: DelegatedWorkPacket = serde_json::from_str(json).unwrap();
        assert_eq!(packet.session.mode, DelegatedSessionMode::New);
    }

    /// A snapshot serialized before the `background` field deserializes as
    /// non-background, so old executions resume on the blocking path unchanged.
    #[test]
    fn delegated_packet_defaults_background_to_false() {
        let json = r#"{
            "id": "pkt-1",
            "parentJobId": "job-1",
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "Investigate",
            "agentConfigId": "Explore",
            "ownership": {"cwd": "/tmp/test"},
            "acceptance": [],
            "outputContract": {"schemaType": "return"},
            "status": "pending",
            "createdAt": 123
        }"#;

        let packet: DelegatedWorkPacket = serde_json::from_str(json).unwrap();
        assert!(!packet.background);
    }

    #[test]
    fn snapshot_backward_compat_without_delegated_packets() {
        let json = r#"{
            "recipe": {
                "id": "recipe-1",
                "name": "Test Recipe",
                "description": null,
                "trigger": "manual",
                "nodes": [],
                "edges": []
            },
            "agents": {},
            "skills": {},
            "triggerContext": {
                "issueId": null,
                "projectId": "project-1",
                "triggerType": "manual"
            },
            "createdAt": 123
        }"#;

        let restored: ExecutionSnapshot = serde_json::from_str(json).unwrap();
        assert!(restored.inline_delegated_packets.is_empty());
        // A snapshot with no inline packets writes no key for them at all.
        assert!(!serde_json::to_string(&restored)
            .unwrap()
            .contains("delegatedPackets"));
        // Every snapshot written before the branch target existed ran under the
        // only behaviour there was: mint a branch and ship a PR.
        assert_eq!(restored.branch_target, BranchTarget::New);
    }

    #[test]
    fn snapshot_records_the_branch_target_it_ran_under() {
        let mut snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "recipe-1".to_string(),
                name: "Coordinator".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: None,
                project_id: "project-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        assert_eq!(snapshot.branch_target, BranchTarget::New);

        snapshot.branch_target = BranchTarget::Base;
        let restored: ExecutionSnapshot =
            serde_json::from_str(&snapshot.to_json().unwrap()).unwrap();
        assert_eq!(restored.branch_target, BranchTarget::Base);
    }
}
