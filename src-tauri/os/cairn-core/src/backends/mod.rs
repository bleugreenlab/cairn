pub mod actual;
pub mod agy;
mod anthropic_messages;
use cairn_models::types::catalog;
pub mod claude;
#[doc(hidden)]
pub mod claude_held;
pub(crate) mod claude_transcript;
pub(crate) mod claude_transcript_retention;
pub mod codex;
pub mod custom;
mod http_loop;
#[cfg(test)]
pub(crate) use http_loop::scripted as http_loop_scripted;
#[cfg(feature = "test-utils")]
pub use http_loop::serve_provider_tool_call_for_test;
pub mod inference;
pub mod launch;
pub use launch::Admitted;
pub mod ollama;
mod one_shot;
mod openai_compat;
mod openai_responses;
pub mod opencode;
pub mod openrouter;
pub mod relay;
#[doc(hidden)]
pub mod retention;
pub(crate) mod rewind_checkpoint;
mod run_state;
pub(crate) use run_state::is_task_spawned_run;
pub(crate) mod start_attempt;

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn transition_recording_run_to_live(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<(), String> {
    run_state::transition_run_to_live("Recording", orch, &orch.db.local, run_id)
}
pub mod stdin;
pub mod typesafe;
pub(crate) mod workflow;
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

#[cfg(test)]
use crate::models::Fence;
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
    pub(crate) run_id: String,
    pub(crate) prepared_turn: Option<PreparedTurnReceiver>,
    pub(crate) working_dir: String,
    pub(crate) project_id: String,
    pub(crate) project_key: String,
    #[doc(hidden)]
    pub prompt: String,
    pub(crate) goal_objective: Option<String>,
    pub(crate) clear_native_goal: bool,
    #[doc(hidden)]
    pub message_content: crate::agent_process::stdin::MessageContent,
    pub(crate) opening_author: cairn_models::interface::session::InputAuthor,
    #[doc(hidden)]
    pub system_prompt_content: Option<String>,
    #[doc(hidden)]
    pub system_prompt_dynamic_tail: Option<String>,
    // WHY: The process directory is a scratch residence, not the checkout for this run's coordinate.
    pub(crate) project_instructions: Option<String>,
    pub(crate) model: Option<Model>,
    pub(crate) session_start: SessionStart,
    #[doc(hidden)]
    pub mcp: McpServer,
    #[doc(hidden)]
    pub mcp_bearer: Option<crate::callback::run_bearer::RunBearer>,
    pub(crate) home_uri: String,
    pub(crate) max_thinking_tokens: Option<i32>,
    pub(crate) reasoning_effort: Option<String>,
    pub(crate) service_tier: Option<String>,
    pub(crate) permissions: AgentPermissions,
    pub(crate) bidirectional: bool,
    #[doc(hidden)]
    pub identity: Option<cairn_core_base::identity::UserIdentity>,
    pub(crate) account_id: Option<String>,
    pub(crate) output_schema: Option<serde_json::Value>,
    #[doc(hidden)]
    pub prompt_profile: crate::system_prompt::PromptProfile,
    // WHY: A caller setting this flag must own the pooled thread's lifecycle.
    pub(crate) is_ephemeral_call: bool,
    #[doc(hidden)]
    pub held_at_gate: bool,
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
    ) -> Result<(DecisionRoute, String), String> {
        Err(format!("{} cannot answer a decision", offer.provider))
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
        _identity: Option<&cairn_core_base::identity::UserIdentity>,
    ) -> Option<OrdinaryPlacement> {
        None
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
}

pub(crate) fn endpoint_needs_host_network(url: &str) -> bool {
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

#[cfg(test)]
mod endpoint_network_tests {
    use super::endpoint_needs_host_network as needs;

    #[test]
    fn only_loopback_endpoints_skip_the_host_network() {
        assert!(!needs("http://localhost:11434"));
        assert!(!needs("http://127.0.0.1:8080/v1"));
        assert!(!needs("http://[::1]:8080/v1"));
        assert!(
            needs("http://192.168.1.20:11434"),
            "a LAN machine needs the route"
        );
        assert!(needs("http://10.0.0.5:8080"));
        assert!(needs("https://api.example.com/v1"));
        assert!(needs("not a url"));
    }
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

#[cfg(test)]
mod backend_failure_tests {
    use super::BackendFailure;

    #[test]
    fn exit_reason_round_trips() {
        for (failure, token) in [
            (BackendFailure::SessionUnresolvable, "session_unresolvable"),
            (BackendFailure::SessionIdInUse, "session_id_in_use"),
            (BackendFailure::StartupRejected, "session_start_rejected"),
        ] {
            assert_eq!(failure.exit_reason(), token);
            assert_eq!(
                BackendFailure::from_exit_reason(failure.exit_reason()),
                Some(failure)
            );
        }
    }

    #[test]
    fn existing_exit_reasons_are_not_backend_failures() {
        // WHY: The shared exit_reason column also holds non-backend reasons.
        for reason in ["capacity_retry", "", "session unresolvable"] {
            assert_eq!(
                BackendFailure::from_exit_reason(reason),
                None,
                "{reason:?} must not decode as a backend failure"
            );
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn codex_capability_distinguishes_dedicated_and_pooled_launches() {
        let backend = codex::CodexBackend;
        let dedicated = backend
            .runtime_launch_capability(&RuntimeLaunch::default())
            .unwrap();
        assert_eq!(dedicated.class, RuntimeClass::DedicatedProcess);
        assert!(dedicated.claim.server_instance_key.is_none());

        let pooled = backend
            .runtime_launch_capability(&RuntimeLaunch {
                is_ephemeral_call: true,
                server_instance_key: Some("codex-oauth:account-a".to_string()),
            })
            .unwrap();
        assert_eq!(pooled.class, RuntimeClass::MultiplexedServer);
        assert_eq!(
            pooled.claim.server_instance_key.as_deref(),
            Some("codex-oauth:account-a")
        );

        let keyless = backend
            .runtime_launch_capability(&RuntimeLaunch {
                is_ephemeral_call: true,
                server_instance_key: None,
            })
            .expect("a keyless ephemeral call classifies rather than failing");
        assert_eq!(keyless.class, RuntimeClass::MultiplexedServer);
        assert!(keyless.claim.server_instance_key.is_none());
    }

    #[test]
    fn to_legacy_str_allow_is_accept_edits() {
        let perms = AgentPermissions::new(Fence::Allow);
        assert_eq!(perms.to_legacy_str(), "acceptEdits");
    }

    #[test]
    fn to_legacy_str_ask_is_default() {
        let perms = AgentPermissions::new(Fence::Ask);
        assert_eq!(perms.to_legacy_str(), "default");
    }

    #[test]
    fn claude_call_units_are_the_cap_when_measured_and_the_floor_when_not() {
        assert_eq!(claude::CLAUDE_CALL_CONCURRENCY.units(true), 64);
        assert_eq!(claude::CLAUDE_CALL_CONCURRENCY.units(false), 4);
        let inverted = CallConcurrency {
            cap: 2,
            unmeasured_host: 4,
        };
        assert_eq!(inverted.units(false), 2, "the cap bounds every host");
    }

    #[test]
    fn backend_factory_defaults_to_claude() {
        let backend = backend_for_name(None);
        assert_eq!(backend.name(), "Claude");
    }

    #[test]
    fn backend_factory_resolves_a_custom_key_to_its_own_provider() {
        let first = backend_for_name(Some("custom:acc_1"));
        let second = backend_for_name(Some("custom:acc_2"));
        assert_eq!(first.name(), "custom:acc_1");
        assert_eq!(second.name(), "custom:acc_2");
    }

    #[test]
    fn backend_factory_does_not_mistake_a_malformed_custom_key_for_a_provider() {
        assert_eq!(backend_for_name(Some("custom:")).name(), "Claude");
    }

    #[test]
    fn backend_for_model_claude_models() {
        assert_eq!(backend_for_model("sonnet"), None);
        assert_eq!(backend_for_model("opus"), None);
        assert_eq!(backend_for_model("haiku"), None);
        assert_eq!(backend_for_model("fable"), None);
    }

    #[test]
    fn backend_for_model_codex_models() {
        assert_eq!(backend_for_model("gpt-6.2-sol"), Some("codex"));
        assert_eq!(backend_for_model("openai/gpt-6.2-sol"), Some("openrouter"));
        assert_eq!(backend_for_model("GPT-6-ASTRA"), Some("codex"));
    }
}

#[doc(hidden)]
pub mod transcript_host;

#[cfg(test)]
pub(crate) fn assert_golden_file(path: &str, rendered: &str) {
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

#[cfg(test)]
mod catalog_coverage_tests {
    use cairn_models::types::catalog::{CLAUDE_FAMILY_BACKEND, PROVIDER_CATALOG};

    #[test]
    fn a_backend_exists_for_every_catalog_entry() {
        let default_backend = super::backend_for_name(None);
        for entry in PROVIDER_CATALOG {
            let backend = super::backend_for_name(Some(entry.key.as_ref()));
            if entry.key == CLAUDE_FAMILY_BACKEND {
                continue;
            }
            assert_ne!(
                backend.name(),
                default_backend.name(),
                "catalog entry {} has no backend of its own",
                entry.key
            );
        }
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::backend_for_name;
    use cairn_common::delivery::{window_share_delivery_bytes, SMALLEST_DECLARED_DELIVERY_BYTES};

    #[test]
    fn codex_claude_and_http_share_the_window_budget() {
        for (window, expected) in [
            (Some(1_000_000), 100_000),
            (Some(400_000), 100_000),
            (Some(272_000), 68_000),
            (None, SMALLEST_DECLARED_DELIVERY_BYTES),
        ] {
            assert_eq!(window_share_delivery_bytes(window), expected);
            for (key, name) in [
                ("codex", "Codex"),
                ("claude", "Claude"),
                ("openrouter", "OpenRouter"),
            ] {
                let backend = backend_for_name(Some(key));
                assert_eq!(backend.name(), name);
                let expected = if key == "codex" && window.is_none() {
                    cairn_common::delivery::WINDOW_SHARE_MAX_DELIVERY_BYTES
                } else {
                    expected
                };
                assert_eq!(
                    backend.tool_result_delivery_bytes(window),
                    expected,
                    "{name}: {window:?}"
                );
            }
        }
    }
}
