pub mod runtime;

pub use runtime::lookup_caller_job_id;
pub use runtime::{
    is_call_child, resume_parked_parent_after_repair,
    resume_suspended_parent_after_task_completion, settle_missing_return, spawn_call_packets,
    spawn_task_packets, spawn_workflow_packets, MissingReturn, TaskSpawnOutcome,
};
pub use runtime::{
    is_spawner_lineage, stop_task, task_stop_record, TaskStopOutcome, TaskStopRecord,
    TaskStopReport, TaskStopRequest,
};
pub use runtime::{latest_park, OperatorPark, ParkStanding};
pub(crate) use runtime::{latest_work_turn, system_direct_seen_by};

use cairn_common::ids;
use cairn_config::allotment::AllotmentEntry;

use crate::models::{
    DelegatedOutputContract, DelegatedSessionMode, DelegatedSessionStrategy, DelegatedStatus,
    DelegatedWorkPacket, OutputSchema,
};
use cairn_workflow::delegated_packets::prompt_digest;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegatedTaskSessionMode {
    New,
    Fork,
}

impl From<DelegatedTaskSessionMode> for DelegatedSessionStrategy {
    fn from(mode: DelegatedTaskSessionMode) -> Self {
        let mode = match mode {
            DelegatedTaskSessionMode::New => DelegatedSessionMode::New,
            DelegatedTaskSessionMode::Fork => DelegatedSessionMode::Fork,
        };
        Self { mode }
    }
}

#[derive(Debug, Clone)]
pub struct DelegatedTaskPayload {
    pub description: String,
    pub prompt: String,
    pub subagent_type: String,
    pub models: Option<Vec<AllotmentEntry>>,
    pub skills: Option<Vec<String>>,
    pub session: DelegatedTaskSessionMode,
    pub task_index: Option<i32>,
    pub output_schema: Option<OutputSchema>,
}

pub fn resolve_delegated_output_contract(
    output_schema: Option<&OutputSchema>,
) -> Result<DelegatedOutputContract, String> {
    let schema_type = match output_schema {
        None => OutputSchema::Preset("return".to_string()),
        Some(OutputSchema::Preset(name)) => {
            if !crate::output_schemas::is_preset_schema(name) {
                return Err(format!(
                    "Unknown output_schema preset '{}'. Valid presets: {:?}",
                    name,
                    crate::output_schemas::PRESET_SCHEMAS
                ));
            }
            OutputSchema::Preset(name.clone())
        }
        Some(OutputSchema::Custom(schema)) => {
            jsonschema::validator_for(schema)
                .map_err(|e| format!("Invalid output_schema (not a valid JSON Schema): {e}"))?;
            OutputSchema::Custom(schema.clone())
        }
    };
    Ok(DelegatedOutputContract {
        schema_type,
        tool_name: None,
        description: Some("Submit the task result".to_string()),
    })
}

#[derive(Debug, Clone)]
pub struct DelegatedCallPayload {
    pub description: String,
    pub prompt: String,
    pub subagent_type: String,
    pub models: Option<Vec<AllotmentEntry>>,
    pub output_schema: Option<OutputSchema>,
    pub branch_policy: crate::execution::jobs::CallBranchPolicy,
    pub label: Option<String>,
    pub phase: Option<String>,
    pub task_index: Option<i32>,
    pub ordinal: Option<i64>,
}

pub struct SpawnCallPacketsInput<'a> {
    pub run_id: Option<&'a str>,
    pub model_facing: bool,
    pub payloads: &'a [DelegatedCallPayload],
    pub parent_tool_use_id: Option<&'a str>,
    pub background: bool,
}

pub struct SpawnWorkflowPacketsInput<'a> {
    pub recorded_view: Option<cairn_config::library::RecordedLibraryLease>,
    pub run_id: Option<&'a str>,
    pub model_facing: bool,
    pub workflow_id: &'a str,
    pub script_path: std::path::PathBuf,
    pub output_schema: Option<OutputSchema>,
    pub args_json: String,
    pub branch_policy: crate::execution::jobs::CallBranchPolicy,
    pub parent_tool_use_id: Option<&'a str>,
    pub background: bool,
}

pub struct SpawnTaskPacketsInput<'a> {
    pub run_id: Option<&'a str>,
    pub model_facing: bool,
    pub cwd: &'a str,
    pub payloads: &'a [DelegatedTaskPayload],
    pub parent_tool_use_id: Option<&'a str>,
    pub background: bool,
}

pub(crate) struct CreateDelegatedPacketInput<'a> {
    parent_job_id: &'a str,
    parent_turn_id: Option<&'a str>,
    parent_tool_use_id: Option<&'a str>,
    title: &'a str,
    problem_statement: &'a str,
    agent_config_id: &'a str,
    cwd: &'a str,
    fence: Option<crate::models::Fence>,
    read_only: bool,
    acceptance: Vec<String>,
    output_contract: DelegatedOutputContract,
    session: DelegatedSessionStrategy,
    requested_skills: Option<&'a [String]>,
    task_index: Option<i32>,
    models: Option<&'a [AllotmentEntry]>,
    background: bool,
}

pub(crate) fn create_or_reuse_task_packet(
    existing: &[DelegatedWorkPacket],
    input: CreateDelegatedPacketInput<'_>,
    select_skills: impl FnOnce() -> Result<cairn_domain::TaskSkillSelection, String>,
) -> Result<(DelegatedWorkPacket, bool), String> {
    let digest = prompt_digest(input.problem_statement);
    if let Some(existing) = existing
        .iter()
        .find(|packet| {
            packet.parent_job_id == input.parent_job_id
                && packet.parent_tool_use_id.as_deref() == input.parent_tool_use_id
                && packet.agent_config_id == input.agent_config_id
                && packet.title == input.title
                && (packet.prompt_digest.as_deref() == Some(digest.as_str())
                    || packet.problem_statement.as_deref() == Some(input.problem_statement))
                && packet.task_index == input.task_index
                && packet.models.as_deref() == input.models
                && packet.session == input.session
        })
        .cloned()
    {
        use cairn_domain::TaskSkillSelection;
        let compatible = match (input.requested_skills, &existing.task_skills) {
            (None, _) | (Some([]), TaskSkillSelection::ExplicitEmpty) => true,
            (Some(names), TaskSkillSelection::Explicit { pins, .. }) => {
                let mut matched = std::collections::BTreeSet::new();
                names.len() == pins.len()
                    && names.iter().all(|name| {
                        crate::config::skills::matching_pinned_skill_index(
                            pins.keys().map(String::as_str),
                            name,
                        )
                        .is_some_and(|index| matched.insert(index))
                    })
            }
            _ => false,
        };
        if !compatible {
            return Err("Cannot change the frozen skills of an existing task".into());
        }
        return Ok((existing, false));
    }

    let packet = DelegatedWorkPacket {
        read_only: Some(input.read_only),
        id: ids::mint_child(input.parent_job_id),
        parent_job_id: input.parent_job_id.to_string(),
        parent_turn_id: input.parent_turn_id.map(str::to_string),
        parent_tool_use_id: input.parent_tool_use_id.map(str::to_string),
        origin: crate::models::DelegationOrigin::TaskTool,
        title: input.title.to_string(),
        problem_statement: Some(input.problem_statement.to_string()),
        prompt_digest: Some(digest),
        agent_config_id: input.agent_config_id.to_string(),
        ownership: crate::models::DelegatedOwnershipScope {
            cwd: input.cwd.to_string(),
            fence: input.fence,
            sandbox: None,
            on_escape: None,
        },
        session: input.session,
        acceptance: input.acceptance,
        output_contract: input.output_contract,
        status: DelegatedStatus::Pending,
        materialized_node_ids: vec![],
        result_artifact_job_id: None,
        task_index: input.task_index,
        models: input.models.map(<[AllotmentEntry]>::to_vec),
        background: input.background,
        owed_by_notice: false,
        task_skills: select_skills()?,
        created_at: chrono::Utc::now().timestamp(),
    };
    Ok((packet, true))
}

#[doc(hidden)]
pub struct CreateCallPacketInput<'a> {
    pub parent_job_id: &'a str,
    pub parent_turn_id: Option<&'a str>,
    pub parent_tool_use_id: Option<&'a str>,
    pub title: &'a str,
    pub problem_statement: &'a str,
    pub agent_config_id: &'a str,
    pub read_only: Option<bool>,
    pub cwd: &'a str,
    pub output_contract: DelegatedOutputContract,
    pub result_artifact_job_id: &'a str,
    pub task_index: Option<i32>,
    pub models: Option<&'a [AllotmentEntry]>,
    pub background: bool,
}

#[doc(hidden)]
pub fn create_call_packet(input: CreateCallPacketInput<'_>) -> DelegatedWorkPacket {
    DelegatedWorkPacket {
        read_only: input.read_only,
        id: ids::mint_child(input.parent_job_id),
        parent_job_id: input.parent_job_id.to_string(),
        parent_turn_id: input.parent_turn_id.map(str::to_string),
        parent_tool_use_id: input.parent_tool_use_id.map(str::to_string),
        origin: crate::models::DelegationOrigin::CallTool,
        title: input.title.to_string(),
        problem_statement: None,
        prompt_digest: Some(prompt_digest(input.problem_statement)),
        agent_config_id: input.agent_config_id.to_string(),
        ownership: crate::models::DelegatedOwnershipScope {
            cwd: input.cwd.to_string(),
            fence: None,
            sandbox: None,
            on_escape: None,
        },
        session: DelegatedSessionStrategy::default(),
        acceptance: vec![],
        output_contract: input.output_contract,
        status: DelegatedStatus::Materialized,
        materialized_node_ids: vec![],
        result_artifact_job_id: Some(input.result_artifact_job_id.to_string()),
        task_index: input.task_index,
        models: input.models.map(<[AllotmentEntry]>::to_vec),
        background: input.background,
        owed_by_notice: false,
        task_skills: Default::default(),
        created_at: chrono::Utc::now().timestamp(),
    }
}

#[cfg(test)]
mod call_packet_tests {
    use super::*;

    fn task_input<'a>(prompt: &'a str) -> CreateDelegatedPacketInput<'a> {
        CreateDelegatedPacketInput {
            parent_job_id: "parent",
            parent_turn_id: Some("T1"),
            parent_tool_use_id: Some("tool-1"),
            title: "task",
            problem_statement: prompt,
            agent_config_id: "Explore",
            cwd: "/tmp",
            fence: None,
            read_only: false,
            acceptance: vec![],
            output_contract: resolve_delegated_output_contract(None).unwrap(),
            session: DelegatedSessionStrategy::default(),
            requested_skills: None,
            task_index: Some(0),
            models: None,
            background: false,
        }
    }

    #[test]
    fn a_retried_task_cannot_change_its_frozen_selection() {
        use cairn_domain::TaskSkillSelection;
        let mut first = task_input("do it");
        first.requested_skills = Some(&[]);
        first.read_only = true;
        let (packet, _) =
            create_or_reuse_task_packet(&[], first, || Ok(TaskSkillSelection::ExplicitEmpty))
                .unwrap();
        let names = ["different".to_string()];
        let mut retry = task_input("do it");
        retry.requested_skills = Some(&names);
        let existing = [packet];
        assert!(
            create_or_reuse_task_packet(&existing, retry, || panic!("retry recaptured"))
                .unwrap_err()
                .contains("Cannot change")
        );
        assert_eq!(existing[0].task_skills, TaskSkillSelection::ExplicitEmpty);
        let (reused, created) = create_or_reuse_task_packet(&existing, task_input("do it"), || {
            panic!("retry recaptured")
        })
        .unwrap();
        assert!(!created);
        assert_eq!(reused.read_only, Some(true));
    }

    #[test]
    fn a_retried_task_matches_its_packet_by_prompt_or_digest() {
        let (pending, created) =
            create_or_reuse_task_packet(&[], task_input("do it"), || Ok(Default::default()))
                .unwrap();
        assert!(created);

        let past_pending = DelegatedWorkPacket {
            problem_statement: None,
            status: DelegatedStatus::Running,
            ..pending.clone()
        };
        let legacy = DelegatedWorkPacket {
            prompt_digest: None,
            ..pending.clone()
        };
        for existing in [pending.clone(), past_pending, legacy] {
            let (reused, created) = create_or_reuse_task_packet(
                std::slice::from_ref(&existing),
                task_input("do it"),
                || panic!("reattach must not capture"),
            )
            .unwrap();
            assert!(!created);
            assert_eq!(reused.id, existing.id);
        }
        let (_, created) = create_or_reuse_task_packet(&[pending], task_input("do else"), || {
            Ok(Default::default())
        })
        .unwrap();
        assert!(created, "a different prompt is a different task");
    }
}

#[cfg(test)]
mod output_contract_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_preset_is_rejected() {
        let schema = OutputSchema::Preset("nonexistent".to_string());
        resolve_delegated_output_contract(Some(&schema)).unwrap_err();
    }

    #[test]
    fn malformed_inline_schema_is_rejected() {
        let schema = OutputSchema::Custom(json!({"type": "string", "pattern": "("}));
        resolve_delegated_output_contract(Some(&schema)).unwrap_err();
    }
}
