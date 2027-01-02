use crate::agent_process::completion::{CodexTurnContext, SessionTurnCompletion};
use crate::agent_process::process::{AgentProcessState, ProcessIdentity, ProcessTurnOwner};
use cairn_domain::ContextTokenState;
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::thread_router::{Scoped, ThreadRouter};
use cairn_models::interface::session::InterruptCause;
use cairn_models::types::usage::ProviderUsageSnapshot;
use cairn_models::wire::codex_app_server::Notification;
use serde_json::Value;
use std::sync::Arc;

pub enum GoalTurnAdmission {
    Admitted {
        owner: ProcessTurnOwner,
    },
    Ignored {
        reason: IgnoredStart,
    },
    Deferred {
        predecessor_turn_id: String,
        fence: GoalTurnFence,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IgnoredStart {
    DeliveredTurnOver,
    RunEnding,
    CairnTurnSettled,
}

#[derive(Clone, Copy)]
pub enum ProviderTurnStart<'a> {
    Announced,
    Opening,
    Delivered(&'a ProcessTurnOwner),
    Unattached(&'a ProcessTurnOwner),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GoalTurnFence {
    DurableWait,
    UserStop,
    ArtifactHandoff,
    Superseded,
    JobEnded,
}

impl GoalTurnFence {
    pub fn describe(self) -> &'static str {
        match self {
            Self::DurableWait => "behind a durable wait on",
            Self::UserStop => "after an operator stop of",
            Self::ArtifactHandoff => "after the artifact handoff that ended",
            Self::Superseded => "superseded by an explicitly delivered turn of",
            Self::JobEnded => "on a job that has ended, after",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedHandoff {
    ProcessGone,
    ProcessRemains,
}

pub trait CodexHost: Send + Sync {
    fn transcripts(&self) -> &dyn crate::transcripts::TranscriptHost;
    fn error(&self, message: &str);
    fn server_request(
        &self,
        method: Option<&str>,
        message: &Value,
        id: &Value,
    ) -> Result<(), String>;
    fn refresh_tokens(&self, id: &Value) -> Result<(), String>;
    fn capture_output(&self, output: Value);
    fn account_usage(&self, snapshot: ProviderUsageSnapshot);
    fn context_snapshot(&self, snapshot: ContextTokenState);
    fn admit_goal_turn(
        &self,
        provider_turn_id: &str,
        registration: &ProcessIdentity,
        start: ProviderTurnStart<'_>,
    ) -> Result<Option<GoalTurnAdmission>, String>;
    fn still_unattached(&self, owner: &ProcessTurnOwner) -> bool;
    fn interrupt(
        &self,
        identity: &ProcessIdentity,
        owner: Option<&ProcessTurnOwner>,
    ) -> Result<(), String>;
    fn take_interrupt_cause(&self, provider_turn_id: &str) -> Option<InterruptCause>;
    fn artifact_handoff(
        &self,
        identity: &ProcessIdentity,
        owner: Option<&ProcessTurnOwner>,
    ) -> bool;
    fn handoff_refused(
        &self,
        identity: &ProcessIdentity,
        owner: Option<&ProcessTurnOwner>,
        evidence: &str,
    ) -> RefusedHandoff;
    fn watchdog_arm_failed(
        &self,
        registration: &ProcessIdentity,
        evidence: &str,
    ) -> Result<(), String>;

    fn recover_watchdog(
        &self,
        identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String>;
    fn capacity_failure(&self, owner: Option<&ProcessTurnOwner>) -> bool;
    fn provider_refusal(
        &self,
        _owner: Option<&ProcessTurnOwner>,
        _refusal: &cairn_models::wire::ProviderRefusal,
    ) -> bool {
        false
    }
    fn complete(&self, completion: SessionTurnCompletion, context: CodexTurnContext);

    fn reader_closed(&self);
}

#[derive(Clone)]
pub struct CodexRuntime {
    pub process_state: Arc<AgentProcessState>,
    pub boot_id: String,
    pub host: Arc<dyn CodexHost>,
}

pub(super) fn answer_server_request(host: &dyn CodexHost, message: &Value) -> bool {
    match Notification::parse(message) {
        Notification::AuthTokensRefreshRequest { id } => {
            if let Err(e) = host.refresh_tokens(id) {
                log::warn!("Failed to answer Codex token refresh request: {}", e);
            }
            true
        }
        Notification::ServerRequest { id, method } => {
            if let Err(e) = host.server_request(Some(method), message, id) {
                log::warn!("Failed to answer Codex request {:?}: {}", method, e);
            }
            true
        }
        _ => false,
    }
}

impl CodexRuntime {
    pub fn own_server(
        &self,
        client: Arc<AppServerClient>,
    ) -> (Arc<ThreadRouter>, crossbeam_channel::Receiver<Value>) {
        let host = self.host.clone();
        ThreadRouter::start_owned(client, move |_, message| {
            if answer_server_request(host.as_ref(), message) {
                Scoped::Answered
            } else {
                Scoped::Passed
            }
        })
    }
}
