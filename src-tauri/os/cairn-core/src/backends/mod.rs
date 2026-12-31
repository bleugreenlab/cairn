pub mod actual;
pub mod agy;
#[doc(hidden)]
pub mod anthropic_messages;
use cairn_models::types::catalog;
pub mod claude;
#[doc(hidden)]
pub mod claude_held;
pub(crate) mod claude_transcript;
#[doc(hidden)]
pub mod claude_transcript_retention;
pub mod codex;
#[doc(hidden)]
pub mod conversation_retention;
pub mod custom;
#[doc(hidden)]
pub mod http_loop;
#[cfg(feature = "test-utils")]
pub use http_loop::serve_provider_tool_call_for_test;
pub mod inference;
pub mod launch;
pub use launch::Admitted;
pub mod ollama;
#[doc(hidden)]
pub mod one_shot;
#[doc(hidden)]
pub mod openai_compat;
#[doc(hidden)]
pub mod openai_responses;
pub mod opencode;
pub mod openrouter;
pub mod relay;
#[doc(hidden)]
pub mod retention;
#[doc(hidden)]
pub mod rewind_checkpoint;
#[doc(hidden)]
pub mod run_state;
pub(crate) use run_state::is_task_spawned_run;
#[doc(hidden)]
pub mod session_login;
#[doc(hidden)]
pub mod start_attempt;

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn transition_recording_run_to_live(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<(), String> {
    run_state::transition_run_to_live("Recording", orch, &orch.db.local, run_id)
}
pub mod stdin;
pub mod typesafe;
#[doc(hidden)]
pub mod workflow;
#[cfg(any(test, feature = "test-utils"))]
pub mod workflow_testing {
    pub use super::workflow::{spawn_workflow_process, WorkflowSpawnParams};
}

#[cfg(feature = "test-utils")]
pub fn replayed_anthropic_context_for_test(
    orch: &crate::orchestrator::Orchestrator,
    session_id: &str,
    current_run_id: &str,
    project_id: &str,
    project_key: &str,
) -> Result<serde_json::Value, String> {
    serde_json::to_value(anthropic_messages::conversation::load_prior_messages(
        orch,
        session_id,
        current_run_id,
        project_id,
        project_key,
    )?)
    .map_err(|error| error.to_string())
}

use crate::models::decision::DecisionFailure;
use crate::models::Model;
use crate::orchestrator::Orchestrator;
pub use cairn_models::wire::CompletionError;

#[derive(Debug, PartialEq, Eq)]
pub struct CompletionFailure {
    pub error: CompletionError,
    pub account_id: Option<String>,
}

impl CompletionFailure {
    pub fn on_account(account_id: Option<String>) -> impl FnOnce(CompletionError) -> Self {
        move |error| Self { error, account_id }
    }
}

impl From<CompletionError> for CompletionFailure {
    fn from(error: CompletionError) -> Self {
        Self {
            error,
            account_id: None,
        }
    }
}

impl From<&SessionConfig> for cairn_models::wire::GenerationConfig {
    fn from(config: &SessionConfig) -> Self {
        Self {
            reasoning_effort: config.reasoning_effort.clone(),
            max_thinking_tokens: config.max_thinking_tokens,
            output_schema: config.output_schema.clone(),
            tools: cairn_models::wire::cairn_tool_definitions(),
        }
    }
}

pub(crate) fn completion_generation(
    request: &CompletionRequest,
) -> cairn_models::wire::GenerationConfig {
    cairn_models::wire::GenerationConfig {
        reasoning_effort: request.options.reasoning_effort.clone(),
        max_thinking_tokens: request.options.max_thinking_tokens,
        output_schema: request.output_schema.clone(),
        tools: Vec::new(),
    }
}

pub use cairn_models::interface::session::SessionStart;
use cairn_models::session::mcp::{McpServer, McpServers};

pub(crate) fn cairn_servers(server: &McpServer) -> McpServers {
    McpServers::new(vec![server.clone()]).expect("Cairn's own MCP server name is valid")
}
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::SelectedOffer;
use cairn_models::types::catalog::{DiscoveredModel, ProviderOptionDescriptor, ServedVerb};
pub use cairn_session::config::*;

pub(crate) type PreparedTurnReceiver =
    crossbeam_channel::Receiver<crate::agent_process::process::ProcessTurnOwner>;

#[derive(Debug, Clone)]
pub struct SessionConfig {
    #[doc(hidden)]
    pub run_id: String,
    #[doc(hidden)]
    pub prepared_turn: Option<PreparedTurnReceiver>,
    #[doc(hidden)]
    pub working_dir: String,
    #[doc(hidden)]
    pub project_id: String,
    #[doc(hidden)]
    pub project_key: String,
    #[doc(hidden)]
    pub prompt: String,
    #[doc(hidden)]
    pub goal_objective: Option<String>,
    #[doc(hidden)]
    pub clear_native_goal: bool,
    #[doc(hidden)]
    pub message_content: crate::agent_process::stdin::MessageContent,
    #[doc(hidden)]
    pub opening_author: cairn_models::interface::session::InputAuthor,
    #[doc(hidden)]
    pub system_prompt_content: Option<String>,
    #[doc(hidden)]
    pub system_prompt_dynamic_tail: Option<String>,
    #[doc(hidden)]
    pub project_preferences: Option<String>,
    // WHY: The process directory is a scratch residence, not the checkout for this run's coordinate.
    #[doc(hidden)]
    pub project_instructions: Option<String>,
    #[doc(hidden)]
    pub model: Option<Model>,
    #[doc(hidden)]
    pub session_start: SessionStart,
    #[doc(hidden)]
    pub mcp: McpServer,
    #[doc(hidden)]
    pub mcp_bearer: Option<crate::callback::run_bearer::RunBearer>,
    #[doc(hidden)]
    pub home_uri: String,
    #[doc(hidden)]
    pub max_thinking_tokens: Option<i32>,
    #[doc(hidden)]
    pub reasoning_effort: Option<String>,
    #[doc(hidden)]
    pub service_tier: Option<String>,
    #[doc(hidden)]
    pub permissions: AgentPermissions,
    #[doc(hidden)]
    pub bidirectional: bool,
    #[doc(hidden)]
    pub identity: Option<cairn_core_base::identity::RuntimeIdentity>,
    #[doc(hidden)]
    pub account_id: Option<String>,
    #[doc(hidden)]
    pub output_schema: Option<serde_json::Value>,
    #[doc(hidden)]
    pub prompt_profile: crate::system_prompt::PromptProfile,
    // WHY: A caller setting this flag must own the pooled thread's lifecycle.
    #[doc(hidden)]
    pub is_ephemeral_call: bool,
    #[doc(hidden)]
    pub held_at_gate: bool,
    #[doc(hidden)]
    pub credential_access: crate::credentials::CredentialAccess,
    // WHY: Set only while a sign-in wait is delivered or continued. It names the account whose login
    // could not be read, and the launch uses that account or fails.
    #[doc(hidden)]
    pub login_account: Option<String>,
}

impl SessionConfig {
    pub(crate) fn login(&self) -> session_login::SessionLogin<'_> {
        session_login::SessionLogin {
            access: self.credential_access,
            account_id: self.login_account.as_deref(),
        }
    }
}

#[cfg(feature = "test-utils")]
impl SessionConfig {
    pub fn test_launch(&self) -> (&str, &str, &str) {
        (
            &self.run_id,
            &self.working_dir,
            self.session_start.session_id(),
        )
    }
}

pub(crate) fn approval_mode(
    fence: crate::models::Fence,
) -> cairn_models::interface::session::ApprovalMode {
    use cairn_models::interface::session::ApprovalMode;
    match fence {
        crate::models::Fence::Allow => ApprovalMode::Allow,
        crate::models::Fence::Ask => ApprovalMode::Ask,
        crate::models::Fence::Deny => ApprovalMode::Deny,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrdinaryPlacement {
    pub server_instance_key: Option<String>,
    pub pool_ineligible_reason: Option<&'static str>,
}

pub trait AgentBackend: Send + Sync {
    fn name(&self) -> &str;

    fn is_available(&self) -> Result<(), String>;

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String>;

    fn serves(&self, orch: &Orchestrator, project_id: Option<&str>) -> Vec<ServedVerb>;

    fn decision_route(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        offer: &SelectedOffer,
        _admitted: &Admitted,
    ) -> Result<(DecisionRoute, String), DecisionFailure> {
        Err(DecisionFailure::Failed(format!(
            "{} cannot answer a decision",
            offer.provider
        )))
    }

    fn zero_data_retention(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _provider: &str,
        _model: &str,
    ) -> Result<retention::ZdrMet, String> {
        Err(retention::no_guarantee(self.name()))
    }

    fn declared_models(&self) -> Vec<DiscoveredModel> {
        Vec::new()
    }

    fn response_completion_availability(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Result<(), String> {
        Err(format!(
            "{} sessions don't support one-shot completions",
            self.name()
        ))
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        _model: &str,
    ) -> Result<(), String> {
        self.response_completion_availability(orch, project_id)
    }

    fn option_descriptors(&self) -> Vec<ProviderOptionDescriptor> {
        Vec::new()
    }

    fn native_tools_removed(&self) -> Result<(), String> {
        Err(format!(
            "{} has not been shown to run an agent session without its native shell and \
             file-edit tools",
            self.name()
        ))
    }

    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        admitted: Admitted,
    ) -> Result<(), String>;

    fn complete(
        &self,
        _request: CompletionRequest,
        _orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        Err(CompletionError::BackendUnavailable.into())
    }

    fn relay_route(
        &self,
        _orch: &Orchestrator,
        _request: relay::RelayRequest<'_>,
        _admitted: Admitted,
    ) -> Result<cairn_models::interface::relay::RelayRoute, relay::RelayRefusal> {
        Err(relay::RelayRefusal::Unavailable(format!(
            "{} is not served to outside clients",
            self.name()
        )))
    }

    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::DedicatedProcess
    }

    fn supports_resume(&self) -> bool;

    // WHY: A provider can create the conversation before confirming it; retrying a fresh start with the same id can collide.
    fn fresh_start_claims_session_id(&self) -> bool {
        false
    }

    fn replays_stored_transcript(&self) -> bool {
        false
    }

    fn supports_warm_processes(&self) -> bool;

    fn takes_input_only_between_turns(&self) -> bool {
        false
    }

    fn launch_needs_host_network(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _model: Option<&str>,
    ) -> bool {
        true
    }

    fn ordinary_placement(
        &self,
        _orch: &Orchestrator,
        _identity: Option<&cairn_core_base::identity::RuntimeIdentity>,
        _access: crate::credentials::CredentialAccess,
    ) -> Result<Option<OrdinaryPlacement>, session_login::LoginRefusal> {
        Ok(None)
    }

    fn runtime_launch_capability(
        &self,
        _launch: &RuntimeLaunch,
    ) -> Result<RuntimeLaunchCapability, String> {
        Ok(RuntimeLaunchCapability {
            class: RuntimeClass::DedicatedProcess,
            lane: RuntimeLane::new("default-dedicated-process"),
            host_requirement: RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Runner),
            claim: RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: None,
            },
            supports_warm_reuse: self.supports_warm_processes(),
        })
    }

    fn call_batch_capability(&self) -> CallBatchCapability {
        CallBatchCapability {
            shape: CallBatchShape::DedicatedProcess,
            max_concurrency: None,
        }
    }

    fn tool_result_delivery_bytes(&self, _context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES
    }

    fn tool_result_image_limits(&self) -> Option<cairn_image_shape::Limits> {
        None
    }
}

#[doc(hidden)]
pub fn endpoint_needs_host_network(url: &str) -> bool {
    let Some(host) = url::Url::parse(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_string))
    else {
        return true;
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    !loopback
}

pub fn tool_result_delivery_bytes_for_run(orch: &Orchestrator, run_id: Option<&str>) -> usize {
    let session = run_id.and_then(|run_id| {
        let processes = orch.process_state.processes.lock().ok()?;
        let process = processes.get(run_id)?;
        let facts = process.facts.as_ref()?;
        Some((
            facts.provider.clone(),
            facts.model.clone().or_else(|| process.model.clone()),
        ))
    });
    let Some((provider, model)) = session else {
        return cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
    };
    let Some(backend) = known_backend(&provider) else {
        return cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
    };
    let (reported_model, reported_window) = run_id
        .map(|run_id| orch.process_state.reported_model_and_window(run_id))
        .unwrap_or_default();
    let window = reported_window
        .or_else(|| orch.context_window_for_context_tokens(&provider, model.as_deref()))
        .or_else(|| orch.context_window_for_context_tokens(&provider, reported_model.as_deref()));
    backend.tool_result_delivery_bytes(window)
}

pub fn tool_result_image_limits_for_run(
    orch: &Orchestrator,
    run_id: Option<&str>,
) -> Option<cairn_image_shape::Limits> {
    let provider = {
        let processes = orch.process_state.processes.lock().ok()?;
        processes.get(run_id?)?.facts.as_ref()?.provider.clone()
    };
    known_backend(&provider)?.tool_result_image_limits()
}

pub(crate) fn run_refuses_images(orch: &Orchestrator, run_id: &str) -> bool {
    let served = orch
        .process_state
        .processes
        .lock()
        .ok()
        .and_then(|processes| {
            let process = processes.get(run_id)?;
            let facts = process.facts.as_ref()?;
            let model = facts.model.clone().or_else(|| process.model.clone())?;
            Some((facts.provider.clone(), model))
        });
    served.is_some_and(|(provider, model)| orch.model_refuses_images(&provider, &model))
}

pub fn run_takes_input_only_between_turns(
    process_state: &crate::agent_process::process::AgentProcessState,
    run_id: &str,
) -> bool {
    let provider = process_state.processes.lock().ok().and_then(|processes| {
        processes
            .get(run_id)
            .and_then(|process| process.facts.as_ref())
            .map(|facts| facts.provider.clone())
    });
    provider.is_some_and(|key| backend_for_name(Some(&key)).takes_input_only_between_turns())
}

pub fn backend_for_name(name: Option<&str>) -> Box<dyn AgentBackend> {
    name.and_then(known_backend)
        .unwrap_or_else(|| Box::new(claude::ClaudeBackend))
}

fn known_backend(name: &str) -> Option<Box<dyn AgentBackend>> {
    Some(match name {
        CLAUDE_FAMILY_BACKEND => Box::new(claude::ClaudeBackend),
        "codex" => Box::new(codex::CodexBackend),
        agy::AGY_BACKEND_KEY => Box::new(agy::AgyBackend),
        "openrouter" => Box::new(openrouter::OpenRouterBackend),
        opencode::OPENCODE_BACKEND_KEY => Box::new(opencode::OpenCodeBackend),
        typesafe::TYPESAFE_BACKEND_KEY => Box::new(typesafe::TypeSafeBackend),
        "ollama" => Box::new(ollama::OllamaBackend),
        actual::ACTUAL_BACKEND_KEY => Box::new(actual::ActualBackend),
        inference::INFERENCE_BACKEND_KEY => Box::new(inference::InferenceBackend),
        key => Box::new(custom::CustomBackend::new(catalog::custom_account_id(key)?)),
    })
}

// WHY: A missing inferred provider denotes the Claude family, not the workspace default.
pub(crate) use cairn_models::types::catalog::{backend_for_model, CLAUDE_FAMILY_BACKEND};

#[doc(hidden)]
pub mod transcript_host;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn assert_golden_file(path: &str, rendered: &str) {
    if std::env::var("CAIRN_UPDATE_GOLDENS").as_deref() == Ok("1") {
        let path = std::path::Path::new(path);
        std::fs::create_dir_all(path.parent().expect("a golden lives in a directory")).unwrap();
        std::fs::write(path, rendered).unwrap();
        return;
    }
    let golden = std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("golden {path} is unreadable: {error}"));
    assert!(
        golden == rendered,
        "{path} drifted (rerun with CAIRN_UPDATE_GOLDENS=1 only for an intended change)\n--- golden\n{golden}\n--- rendered\n{rendered}"
    );
}

pub(crate) use cairn_models::types::catalog::resolved_backend_for_model;

pub use cairn_config::providers::effective_backend_name;
