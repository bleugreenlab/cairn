use cairn_domain::{Fence, RuntimeExtras};
use cairn_models::types::usage::MeteredUsage;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompletionRole {
    User,
    Assistant,
}

pub fn stateless_http_runtime_capability(lane: &str) -> RuntimeLaunchCapability {
    RuntimeLaunchCapability {
        class: RuntimeClass::StatelessHttp,
        lane: RuntimeLane::new(lane),
        host_requirement: RuntimeHostRequirement::None,
        claim: RuntimeResourceClaim {
            resident_process_units: 0,
            server_instance_key: None,
            logical_stream_units: 1,
            estimated_memory_bytes: None,
        },
        supports_warm_reuse: false,
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeClass {
    DedicatedProcess,
    MultiplexedServer,
    StatelessHttp,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct RuntimeLane(pub String);

impl RuntimeLane {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeHostKind {
    Runner,
    Executor,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(tag = "requirement", content = "host_kind", rename_all = "snake_case")]
pub enum RuntimeHostRequirement {
    None,
    ResidentOn(RuntimeHostKind),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct RuntimeHostIdentity {
    pub kind: RuntimeHostKind,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeResourceClaim {
    pub resident_process_units: u32,
    pub server_instance_key: Option<String>,
    pub logical_stream_units: u32,
    pub estimated_memory_bytes: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeLaunch {
    pub is_ephemeral_call: bool,
    pub server_instance_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeLaunchCapability {
    pub class: RuntimeClass,
    pub lane: RuntimeLane,
    pub host_requirement: RuntimeHostRequirement,
    pub claim: RuntimeResourceClaim,
    pub supports_warm_reuse: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompletionMessage {
    pub role: CompletionRole,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct CompletionRequest {
    pub system: Option<String>,
    pub messages: Vec<CompletionMessage>,
    pub model: String,
    pub project_id: Option<String>,
    pub options: RuntimeExtras,
    pub output_schema: Option<Value>,
    pub timeout: Duration,
    pub requirements: cairn_models::interface::retention::Requirements,
    pub segments: Vec<cairn_domain::decision::SegmentSource>,
    pub segment_codec: Option<String>,
    pub segment_frame: Option<String>,
}

impl CompletionRequest {
    pub fn single_prompt(&self) -> String {
        let Some((last, earlier)) = self.messages.split_last() else {
            return String::new();
        };
        if earlier.is_empty() {
            return last.content.clone();
        }
        let mut prompt = String::from("Earlier turns of this conversation, oldest first:\n");
        for message in earlier {
            let role = match message.role {
                CompletionRole::User => "user",
                CompletionRole::Assistant => "assistant",
            };
            prompt.push_str(&format!("\n<{role}>\n{}\n</{role}>\n", message.content));
        }
        prompt.push_str("\nRespond to this final message:\n\n");
        prompt.push_str(&last.content);
        prompt
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompletionOutcome {
    pub text: String,
    pub reasoning: Option<String>,
    pub parsed: Option<Value>,
    pub model: String,
    pub usage: MeteredUsage,
    pub latency_ms: u64,
    pub account_id: Option<String>,
    pub segment_stats: Option<cairn_models::decide::segments::SegmentStats>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompletionShape {
    InProcess,
    PooledSessions,
    DedicatedProcess,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendFailure {
    SessionUnresolvable,
    SessionIdInUse,
    StartupRejected,
}

impl BackendFailure {
    pub fn exit_reason(self) -> &'static str {
        match self {
            BackendFailure::SessionUnresolvable => "session_unresolvable",
            BackendFailure::SessionIdInUse => "session_id_in_use",
            BackendFailure::StartupRejected => "session_start_rejected",
        }
    }

    pub fn from_exit_reason(value: &str) -> Option<Self> {
        match value {
            "session_unresolvable" => Some(BackendFailure::SessionUnresolvable),
            "session_id_in_use" => Some(BackendFailure::SessionIdInUse),
            "session_start_rejected" => Some(BackendFailure::StartupRejected),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentPermissions {
    pub fence: Fence,
}

impl AgentPermissions {
    pub fn new(fence: Fence) -> Self {
        Self { fence }
    }

    pub fn to_legacy_str(&self) -> &'static str {
        self.fence.to_legacy_permission_mode()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallBatchShape {
    InProcess,
    PooledSessions,
    DedicatedProcess,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallBatchCapability {
    pub shape: CallBatchShape,
    pub max_concurrency: Option<CallConcurrency>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallConcurrency {
    pub cap: usize,
    pub unmeasured_host: usize,
}

impl CallConcurrency {
    pub fn units(self, memory_measured: bool) -> usize {
        if memory_measured {
            self.cap
        } else {
            self.unmeasured_host.min(self.cap)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(messages: &[(CompletionRole, &str)]) -> CompletionRequest {
        CompletionRequest {
            system: None,
            messages: messages
                .iter()
                .map(|(role, content)| CompletionMessage {
                    role: role.clone(),
                    content: content.to_string(),
                })
                .collect(),
            model: "m".to_string(),
            project_id: None,
            options: RuntimeExtras::default(),
            requirements: Default::default(),
            segments: Vec::new(),
            segment_codec: None,
            segment_frame: None,
            output_schema: None,
            timeout: Duration::from_secs(1),
        }
    }

    #[test]
    fn a_lone_message_is_the_prompt_verbatim() {
        assert_eq!(
            request(&[(CompletionRole::User, "Summarize {x}")]).single_prompt(),
            "Summarize {x}"
        );
    }

    #[test]
    fn earlier_turns_render_as_a_labelled_transcript() {
        let prompt = request(&[
            (CompletionRole::User, "example in"),
            (CompletionRole::Assistant, "example out"),
            (CompletionRole::User, "real in"),
            (CompletionRole::Assistant, "bad answer"),
            (CompletionRole::User, "violated the contract; correct it"),
        ])
        .single_prompt();
        let order = [
            "<user>\nexample in\n</user>",
            "<assistant>\nexample out\n</assistant>",
            "<user>\nreal in\n</user>",
            "<assistant>\nbad answer\n</assistant>",
            "Respond to this final message:\n\nviolated the contract; correct it",
        ];
        let positions: Vec<usize> = order
            .iter()
            .map(|part| {
                prompt
                    .find(part)
                    .unwrap_or_else(|| panic!("{part:?} in {prompt}"))
            })
            .collect();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "{prompt}"
        );
        assert!(prompt.ends_with("violated the contract; correct it"));
    }
}
