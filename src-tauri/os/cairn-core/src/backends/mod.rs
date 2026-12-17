//! Agent execution backends.
//!
//! This module defines the `AgentBackend` trait that abstracts over different
//! agent runtimes (Claude, Codex, etc.). The orchestrator resolves session
//! configuration (model, prompt, MCP config) and then delegates to a
//! backend for process spawning and event streaming.
//!
//! ## Permission model
//!
//! [`AgentPermissions`] bundles [`ApprovalPolicy`] and [`FilesystemScope`]
//! (defined in `models/permissions.rs`). Agent configs store the two enum
//! fields directly; each backend translates them into its own CLI flags
//! or protocol fields.
//!
//! ## Tool surface
//!
//! Every agent is granted exactly the three Cairn verbs
//! ([`crate::agent_process::toolkits::CORE_VERBS`]) and nothing else is
//! grantable, so no tool list travels in [`SessionConfig`]. Each backend
//! expresses that fixed floor in its own terms (Claude: `--allowedTools` of
//! the three verbs and `--tools ""`) and keeps provider built-ins off.

pub mod actual;
pub mod agy;
mod anthropic_messages;
use cairn_models::types::catalog;
pub mod claude;
pub(crate) mod claude_held;
pub(crate) mod claude_transcript;
pub(crate) mod claude_transcript_retention;
pub mod codex;
pub mod custom;
mod http_loop;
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
pub(crate) mod retention;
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

/// Why a one-shot completion did not answer, with the account it ran on when
/// the backend had already chosen one. A failure that is the account's own
/// (signed out, terms not accepted, out of credit) is actionable only when it
/// names the account.
#[derive(Debug, PartialEq, Eq)]
pub struct CompletionFailure {
    pub error: CompletionError,
    pub account_id: Option<String>,
}

impl CompletionFailure {
    /// Attributes a failure to the account the completion was running on.
    pub fn on_account(account_id: Option<String>) -> impl FnOnce(CompletionError) -> Self {
        move |error| Self { error, account_id }
    }
}

/// A failure before any account was chosen.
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

/// The generation knobs of a one-shot completion: the caller's reasoning and
/// output schema, and no tools. The tool-free twin of the session conversion
/// above, so an HTTP provider builds a completion with the same wire builder,
/// and maps the caller's options the same way, as it builds a session turn.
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

/// Cairn's one MCP server as the set a session or a Codex app-server is given:
/// every agent Cairn launches is given `cairn` and nothing else.
pub(crate) fn cairn_servers(server: &McpServer) -> McpServers {
    McpServers::new(vec![server.clone()]).expect("Cairn's own MCP server name is valid")
}
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::SelectedOffer;
use cairn_models::types::catalog::{DiscoveredModel, ProviderOptionDescriptor, ServedVerb};
pub use cairn_session::config::*;

/// Configuration for starting a session (backend-agnostic).
///
/// All complex resolution (model, prompt, MCP config) is done by the
/// caller in `session.rs`. The backend receives a clean config struct with
/// everything pre-resolved.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Run ID for this session
    pub(crate) run_id: String,
    /// Working directory for the agent process
    pub(crate) working_dir: String,
    /// Independently established owning project authority for durable resources.
    pub(crate) project_id: String,
    pub(crate) project_key: String,
    /// The user prompt to send, including any natively delivered images.
    pub(crate) prompt: String,
    /// Stable assigned work for the provider's durable continuation goal.
    pub(crate) goal_objective: Option<String>,
    /// Ensure this provider thread has no native goal. Used by standing project
    /// threads, whose perpetual jurisdiction is driven only by admitted attention.
    pub(crate) clear_native_goal: bool,
    pub(crate) message_content: crate::agent_process::stdin::MessageContent,
    /// Whose words `message_content` speaks for. A backend whose wire can say
    /// so marks an opening message that is not the operator's; the rest ignore
    /// it.
    pub(crate) opening_author: cairn_models::interface::session::InputAuthor,
    /// Agent role instructions (injected as system prompt content)
    pub(crate) system_prompt_content: Option<String>,
    /// The trailing per-run dynamic suffix of `system_prompt_content` (the
    /// orientation block + `</agent_role>` close). A suffix of
    /// `system_prompt_content`; used only to split the agent content into a static
    /// head and the inlined dynamic tail when recording the segment boundary map.
    pub(crate) system_prompt_dynamic_tail: Option<String>,
    /// The body of the `project` prompt segment: the repository-root
    /// `AGENTS.md` at the run's coordinate, read from the store once per launch
    /// (`workspace::instructions::project_instructions_for_launch`). Every
    /// backend assembles from this; none reads `working_dir`, which is a
    /// scratch residence and never a checkout.
    pub(crate) project_instructions: Option<String>,
    /// Resolved model (job > agent > workspace default)
    pub(crate) model: Option<Model>,
    /// Explicit session start semantics for this backend invocation.
    pub(crate) session_start: SessionStart,
    /// How the agent's CLI reaches Cairn's MCP server: the stdio `cairn-cmd`
    /// shim or the streamable-HTTP endpoint. Built per run, never shared on
    /// disk; each backend gives it as the session's one server
    /// ([`cairn_servers`]).
    pub(crate) mcp: McpServer,
    /// The run bearer the agent's MCP attachment presents, stdio or HTTP.
    /// Session start always mints one; a backend that attaches Cairn's MCP
    /// server refuses to start without it. `None` only in fixtures for
    /// backends that never present it.
    pub(crate) mcp_bearer: Option<crate::callback::run_bearer::RunBearer>,
    /// Stable home URI for this run (full node URI). The stdio attachment
    /// forwards it to `cairn-cmd` as `CAIRN_HOME_URI`.
    pub(crate) home_uri: String,
    /// Max thinking tokens (None = disabled)
    pub(crate) max_thinking_tokens: Option<i32>,
    /// Codex: reasoning effort level ("low", "medium", "high", "xhigh")
    pub(crate) reasoning_effort: Option<String>,
    /// Service tier request id, if the backend supports one.
    pub(crate) service_tier: Option<String>,
    /// Canonical agent permissions (replaces opaque permission_mode string).
    pub(crate) permissions: AgentPermissions,
    /// Enable stdin streaming (bidirectional mode)
    pub(crate) bidirectional: bool,
    /// Pre-resolved identity for this session (includes project overrides).
    /// If set, backends use this instead of calling `orch.get_identity()`.
    pub(crate) identity: Option<cairn_core_base::identity::UserIdentity>,
    /// Durable account pin resolved before backend launch. This is metadata,
    /// never a credential, and records which auth was frozen into the process.
    pub(crate) account_id: Option<String>,
    /// Resolved JSON Schema to constrain the model's output natively (CAIRN-2505).
    /// Set only for node-less ephemeral calls that carry an output contract, so
    /// each backend passes the provider's native output constraint (Claude
    /// `--json-schema`, OpenRouter `response_format`, Codex per-turn
    /// `outputSchema`). `None` for ordinary agent sessions, which are unchanged.
    pub(crate) output_schema: Option<serde_json::Value>,
    /// Which variant of the shared Cairn system-prompt segment this session
    /// receives (`cairn_system_prompt(prompt_profile)`): the reading variant for
    /// an agent that declares `readOnly`, the authoring one otherwise.
    pub(crate) prompt_profile: crate::system_prompt::PromptProfile,
    /// True only for a node-less EPHEMERAL CALL (CAIRN-2549). The calls path is
    /// the single source of truth: `start_agent_session` derives this from
    /// `constrain_output_natively`, which ONLY the calls path passes `true`.
    /// Backends that pool ephemeral calls (Codex) branch on this to run the call
    /// as a lightweight thread on a shared app-server; ordinary node/task
    /// sessions leave it `false` and keep the process-per-session shape. A future
    /// non-call constrained session must NOT set this without owning the pooled
    /// lifecycle.
    pub(crate) is_ephemeral_call: bool,
    /// The run is held to a scope Cairn's resource gate alone enforces: a
    /// profile generation marked it as it was created
    /// (`orchestrator::inference_generate::scope::mark_run`). Its session must
    /// reach a machine only through Cairn's verbs, so a backend that narrows
    /// its launch for such a run does so here, and one that cannot is refused
    /// before launch ([`AgentBackend::native_tools_removed`]).
    pub(crate) held_at_gate: bool,
}

impl SessionConfig {}

/// The facet's reading of a fence: how much a session may do without asking.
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

/// Where one ordinary session runs, for a backend that can host sessions on a
/// shared server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrdinaryPlacement {
    /// The shared server the session joins; `None` runs it in a process of
    /// its own.
    pub server_instance_key: Option<String>,
    /// Why it cannot join one, as recorded on the launch; `None` when it does.
    pub pool_ineligible_reason: Option<&'static str>,
}

pub trait AgentBackend: Send + Sync {
    /// Human-readable name (e.g. "Claude", "Codex")
    fn name(&self) -> &str;

    /// Check if this backend is available (binary exists, API key set, etc.)
    fn is_available(&self) -> Result<(), String>;

    /// Discover currently available model options for this backend.
    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String>;

    /// What this backend serves for any model it routes in `project_id`'s
    /// scope, each verb with the wire that carries it. A model whose discovery
    /// declares what it serves answers for itself ([`DiscoveredModel::serves`]);
    /// this is what every other model serves, including one a tier is bound to
    /// that discovery has not reported.
    fn serves(&self, orch: &Orchestrator, project_id: Option<&str>) -> Vec<ServedVerb>;

    /// The deployment that measures `offer`'s decisions, and the id it is
    /// sent there: the catalog chose `offer` because this backend's catalog
    /// said it serves `decide` over `offer.served.wire`, and the backend knows
    /// where that wire is reached, with what credentials, and under what name
    /// (the offer's own, except where an engine answers to its own name). A
    /// backend that serves no `decide` keeps the refusal.
    ///
    /// `admitted` is the call's admission ([`launch::admit_route`]): a route
    /// that can carry a zero-retention routing preference sends it whenever
    /// [`Admitted::zero_data_retention`] says one was admitted.
    fn decision_route(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        offer: &SelectedOffer,
        _admitted: &Admitted,
    ) -> Result<(DecisionRoute, String), String> {
        Err(format!("{} cannot answer a decision", offer.provider))
    }

    /// How `model` on `provider` (this backend's key, which for a custom
    /// provider names its account) keeps none of a call's text, or why it
    /// cannot be shown to. Asked only when a call requires zero data
    /// retention, after the operator's declarations, which are not this
    /// backend's to read.
    ///
    /// Hosted providers keep no guarantee Cairn can check, so the default is
    /// the refusal; a backend whose deployments the operator runs, or whose
    /// provider publishes which endpoints retain nothing, answers for itself.
    fn zero_data_retention(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _provider: &str,
        _model: &str,
    ) -> Result<retention::ZdrMet, String> {
        Err(retention::no_guarantee(self.name()))
    }

    /// Models Cairn itself declares this backend serves, whatever discovery
    /// finds or whether it has run: an offer the facet owns rather than one
    /// the provider lists (Codex's image tool). The provider's catalog record
    /// always carries them, so what they serve is known before discovery
    /// completes and after it fails; discovery includes them too.
    fn declared_models(&self) -> Vec<DiscoveredModel> {
        Vec::new()
    }

    /// Whether this backend can execute a response's tool-free, one-shot
    /// completion with the credentials or host configuration currently in
    /// scope. This is the canonical capability check used by both authoring and
    /// invocation; backends that only support sessions keep the honest default.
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

    /// Whether one concrete model is runnable for a response in this scope.
    /// Providers with host-local inventories override this to keep discovery,
    /// authoring, and routing on the same account boundary.
    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        _model: &str,
    ) -> Result<(), String> {
        self.response_completion_availability(orch, project_id)
    }

    /// Backend-published preset option descriptors.
    fn option_descriptors(&self) -> Vec<ProviderOptionDescriptor> {
        Vec::new()
    }

    /// Whether an agent session on this backend, with Cairn's server attached,
    /// runs with every provider-native shell and file-edit tool removed, so
    /// Cairn's verbs are its only reach into a machine. A launch whose scope
    /// Cairn's resource gate alone enforces (a profile generation's agent)
    /// refuses a backend that cannot show this. An allow-list is not removal:
    /// a backend must prove the tools are absent, so the default refuses. A
    /// backend that removes them only for such a launch keys that shape on
    /// [`SessionConfig::held_at_gate`], the fact the refusal is asked for.
    /// One answer per backend, so selection and the launch refusal never ask
    /// different questions.
    fn native_tools_removed(&self) -> Result<(), String> {
        Err(format!(
            "{} has not been shown to run an agent session without its native shell and \
             file-edit tools",
            self.name()
        ))
    }

    /// Start a new session. Spawns the process and event reader thread.
    /// Returns immediately — events flow through the Orchestrator's DB/emitter.
    /// Only [`launch::start_session`] can supply `admitted`, so every session
    /// passes the verb gate first.
    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        admitted: Admitted,
    ) -> Result<(), String>;

    /// Execute one tool-free request without creating agent/session state.
    /// Only [`launch::complete`] can supply the admission, so every
    /// completion passes the verb gate first.
    fn complete(
        &self,
        _request: CompletionRequest,
        _orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        Err(CompletionError::BackendUnavailable.into())
    }

    /// Where an outside client's request for `request.model` goes: this
    /// backend's OpenAI base URL and credentials, and the name the provider is
    /// sent. A backend that must load the model first waits here, within
    /// `request.wait`. Only [`launch::relay_route`] can supply `admitted`, so
    /// every relayed request passes the verb gate first. Backends that are not
    /// OpenAI-compatible HTTP servers keep the refusal.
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

    /// Whether this backend supports session resume (--resume)
    fn supports_resume(&self) -> bool;

    /// Whether a fresh start hands the provider Cairn's own session id as the
    /// conversation's id. Such a provider creates the conversation under that
    /// id at launch, before Cairn confirms a handle, and refuses the same id on
    /// a second fresh start — so an unconfirmed launch cannot simply be retried.
    fn fresh_start_claims_session_id(&self) -> bool {
        false
    }

    /// Whether this backend supports warm process retention
    fn supports_warm_processes(&self) -> bool;

    /// Whether a live process takes direct stdin input only between turns.
    /// Such a process is never written to on stdin while a turn runs (for
    /// example a terminal-update push), because the CLI queues mid-turn stdin
    /// as a separate turn instead of merging it. Queued messages piggybacked
    /// onto Cairn's own MCP tool responses still deliver at tool boundaries.
    fn takes_input_only_between_turns(&self) -> bool {
        false
    }

    /// Whether a launch of `model` for `project_id` reaches its model over
    /// this machine's network, so it waits while the host has no usable route
    /// (`services::host_network`). A hosted provider does; a configured
    /// endpoint does unless it is on this machine. A private-network address is
    /// still a network hop: a model on another LAN machine needs the route
    /// as much as a cloud one. Unknown means needed: an endpoint that cannot be
    /// resolved is not assumed local.
    fn launch_needs_host_network(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _model: Option<&str>,
    ) -> bool {
        true
    }

    /// Where an ordinary session launched now on `identity` would run, for a
    /// backend that can host sessions on a shared server. Admission reserves
    /// what this says, and the launch starts what admission reserved. `None`
    /// for a backend whose every session is a process of its own.
    fn ordinary_placement(
        &self,
        _orch: &Orchestrator,
        _identity: Option<&cairn_core_base::identity::UserIdentity>,
    ) -> Option<OrdinaryPlacement> {
        None
    }

    /// Resolve provider-cost admission metadata for a concrete launch.
    /// Backends with multiple launch shapes must override this method.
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

    /// Ephemeral-call batching capability. Default is the behavior-preserving
    /// dedicated-process, unbounded shape. The calls path (only) consults this;
    /// ordinary node/task sessions never reach it.
    fn call_batch_capability(&self) -> CallBatchCapability {
        CallBatchCapability {
            shape: CallBatchShape::DedicatedProcess,
            max_concurrency: None,
        }
    }

    /// The largest tool result, in bytes, this backend delivers whole to a
    /// session whose model runs with `context_window_tokens` (when known): what
    /// a model-facing `read` or `run` result in that session composes under.
    /// Each value and its provenance lives in [`cairn_common::delivery`]. A
    /// backend whose client does not spill below what Cairn composes (the HTTP
    /// loop, with no client at all, Claude, whose every Cairn tool declares
    /// its result size, and Codex, configured to carry that size inline) sizes
    /// it by the window. A backend that runs no agent
    /// session keeps the default, the smallest any backend declares.
    fn tool_result_delivery_bytes(&self, _context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES
    }
}

/// Whether reaching `url` leaves this machine: anything but a loopback host.
/// An unparseable URL counts as leaving it.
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

/// The delivery limit a model-facing result for `run_id` composes under: its
/// live session's backend's [`AgentBackend::tool_result_delivery_bytes`] for
/// the window the session runs with, the one its backend reported when it has
/// (the HTTP loop's turn records the window it resolved, which for a served
/// route can be smaller than the catalog's; a Claude turn's result records the
/// window its CLI reported), else the catalog's for its model, else the
/// catalog's for the model its backend reported resolving (a Claude session
/// launched on the CLI's default model names none of its own).
/// A request with no run, a run with no live session, or a session whose
/// provider no backend recognizes gets the smallest declared limit, which no
/// client overshoots.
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

/// Whether the live process of `run_id` takes input only between turns
/// ([`AgentBackend::takes_input_only_between_turns`]). A run with no live
/// process answers false: nothing is written to it either way.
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

/// Create an AgentBackend for the given backend name.
/// Returns ClaudeBackend for None, "claude", or a name no backend recognizes.
pub fn backend_for_name(name: Option<&str>) -> Box<dyn AgentBackend> {
    name.and_then(known_backend)
        .unwrap_or_else(|| Box::new(claude::ClaudeBackend))
}

/// The backend a provider key names, or `None` when no backend recognizes it.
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
        // A custom provider's key names the account that defines it. Resolving
        // the account itself needs a workspace, which this has none of, so the
        // backend carries the id and looks the rest up when it is handed an
        // orchestrator.
        key => Box::new(custom::CustomBackend::new(catalog::custom_account_id(key)?)),
    })
}

/// The provider [`backend_for_model`]'s `None` stands for.
///
/// This is the Claude FAMILY, not a configurable default, and the distinction
/// matters: `backend_for_model` answers `None` for `opus`/`sonnet`/`haiku` and
/// every other Claude tier alias, so substituting a workspace's configured
/// `active_backend` here would route `opus` to whatever that workspace happens
/// to have selected. `None` means "this name belongs to Claude", and the only
/// honest way to spell it is `claude`.
///
/// The real limit this exposes is that inference from a bare model NAME cannot
/// express a provider that lives only in configuration — an Ollama tag, a custom
/// backend's model. Those are not representable as a job's persisted model
/// string at all, which is why the surfaces that offer a model to run filter to
/// what this resolution can honor (see `isRuntimeRepresentable`) rather than
/// pretending the name carries the provider.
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
        // `runs.exit_reason` is a shared column; the tokens other paths write
        // must never be read back as a backend diagnosis.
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

        // The call funnel classifies runtime cost before Codex auth resolves,
        // so a keyless ephemeral call is a provisional claim, not a launch
        // failure. Durable admission replaces the key before leasing.
        let provisional = backend
            .runtime_launch_capability(&RuntimeLaunch {
                is_ephemeral_call: true,
                server_instance_key: None,
            })
            .expect("a keyless ephemeral call classifies provisionally");
        assert_eq!(provisional.class, RuntimeClass::MultiplexedServer);
        assert!(provisional.claim.server_instance_key.is_none());
    }

    // =========================================================================
    // AgentPermissions::to_legacy_str
    // =========================================================================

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

    // =========================================================================
    // Backend trait properties
    // =========================================================================

    /// A measured host leases calls against memory under the fan-out cap; only
    /// an unmeasurable one falls back to the protective count.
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

    // =========================================================================
    // Backend factory
    // =========================================================================

    #[test]
    fn backend_factory_defaults_to_claude() {
        let backend = backend_for_name(None);
        assert_eq!(backend.name(), "Claude");
    }

    #[test]
    fn backend_factory_resolves_a_custom_key_to_its_own_provider() {
        // Two custom keys are two different backends, each naming its account.
        // Falling back to Claude here would run a job on a provider the user
        // never chose.
        let first = backend_for_name(Some("custom:acc_1"));
        let second = backend_for_name(Some("custom:acc_2"));
        assert_eq!(first.name(), "custom:acc_1");
        assert_eq!(second.name(), "custom:acc_2");
    }

    #[test]
    fn backend_factory_does_not_mistake_a_malformed_custom_key_for_a_provider() {
        assert_eq!(backend_for_name(Some("custom:")).name(), "Claude");
    }

    // =========================================================================
    // backend_for_model
    // =========================================================================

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

mod transcript_host;

/// Compare `rendered` with the checked-in golden at `path`, or rewrite the
/// golden when `CAIRN_UPDATE_GOLDENS=1`. A golden pins observable output across
/// a refactor, so regenerating one is a claim that the change was intended.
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
        // `backend_for_name` totalizes an unknown name to Claude, so a
        // mistyped key would silently resolve to the wrong provider rather
        // than fail. Only the Claude entry may land on that default.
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
