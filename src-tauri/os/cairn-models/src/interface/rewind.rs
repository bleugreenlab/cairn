//! Native provider rewind: replacing the latest delivered operator message by
//! rolling the provider's own conversation back to just before it, instead of
//! opening a new conversation and reseeding it from Cairn's history.
//!
//! Each pinned CLI has one measured mechanism (`docs/backends.md`):
//!
//! - Claude resumes a session at an assistant event, inclusive:
//!   `--resume <S> --resume-session-at <uuid>`, where the uuid is the
//!   top-level `uuid` of a streamed `assistant` event (not the Messages API
//!   id, and not a Cairn event id).
//! - Codex reverts a thread before a turn, exclusive:
//!   `thread/revert {threadId, beforeTurnId}`, where the turn id is the
//!   `result.turn.id` of the `turn/start` that delivered the message, on a
//!   thread whose history mode is `paginated`.
//!
//! Both are measured only for a completed, tool-free exchange, and keep the
//! provider's conversation id. A pin counts as measured when it is this
//! build's own pin ([`ProviderPin::built`]): a pin reaches `main` only through
//! the pinBump precondition, which requires the provider's contract suite,
//! rewind cases included, to pass on the bumped release. So a rewind is
//! selected only when a checkpoint recorded at delivery proves exactly that
//! boundary on exactly that pin ([`select_rewind`]); every other case is
//! answered with a [`ColdReason`], and the caller opens a new provider
//! conversation seeded from the history before the message. Antigravity has
//! no verified rewind and always goes cold.
//!
//! A [`NativeRewind`] is built only by [`select_rewind`] and carries no
//! caller-written flag or request: the provider turns it into its own launch
//! arguments or app-server call when the session opens with
//! [`SessionStart::Rewind`](super::session::SessionStart::Rewind).

use serde::{Deserialize, Serialize};

/// The release of a managed CLI a checkpoint was recorded on: its version as
/// `<cli> --version` reports it, and the integration (launch contract) Cairn
/// spoke to it with, both as its pin file records them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPin {
    pub version: String,
    pub integration: u32,
}

impl ProviderPin {
    pub fn new(version: impl Into<String>, integration: u32) -> Self {
        Self {
            version: version.into(),
            integration,
        }
    }

    /// The release `tool` launches next: its active install, under this
    /// build's integration. `None` when nothing is installed, which a
    /// selection treats as a changed pin.
    pub fn installed(tool: &crate::managed::ManagedTool) -> Option<Self> {
        tool.installed()
            .map(|resolved| Self::new(resolved.version, tool.spec().integration))
    }

    /// The release this build was compiled to run for `provider`, read from
    /// its embedded pin file: the one pin whose rewind the contract gate
    /// measured. `None` for a provider without native rewind.
    pub fn built(provider: RewindProvider) -> Option<Self> {
        let spec = match provider {
            RewindProvider::Claude => &crate::managed::claude::CLAUDE,
            RewindProvider::Codex => &crate::managed::codex::CODEX,
            RewindProvider::Antigravity | RewindProvider::Other => return None,
        };
        let pin = spec.embedded();
        Some(Self::new(pin.version, pin.integration))
    }
}

/// Which provider a conversation runs on, as far as rewind is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RewindProvider {
    Claude,
    Codex,
    Antigravity,
    /// Any other backend (HTTP loops, custom providers): none rewinds.
    Other,
}

impl RewindProvider {
    /// The provider a session's backend key (`SessionFacts::provider`) names.
    pub fn from_backend_key(key: &str) -> Self {
        match key {
            "claude" => Self::Claude,
            "codex" => Self::Codex,
            cairn_models_types::catalog::AGY_BACKEND_KEY => Self::Antigravity,
            _ => Self::Other,
        }
    }
}

/// A Codex thread's history mode, as `thread/start` or `thread/resume`
/// reported it. Only a paginated thread can be reverted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CodexHistoryMode {
    Paginated,
    /// The response named no mode: an older thread or server, never assumed
    /// compatible.
    Unreported,
    Other(String),
}

impl CodexHistoryMode {
    /// The wire value Cairn asks every new thread for.
    pub const PAGINATED: &'static str = "paginated";

    /// The mode a `thread/start`, `thread/resume` or `thread/revert` response
    /// reports for its thread.
    pub fn from_thread_response(response: &serde_json::Value) -> Self {
        match response
            .get("thread")
            .and_then(|thread| thread.get("historyMode"))
            .and_then(serde_json::Value::as_str)
        {
            Some(Self::PAGINATED) => Self::Paginated,
            Some(other) => Self::Other(other.to_string()),
            None => Self::Unreported,
        }
    }
}

/// What a provider reports about one delivered message, read from the live
/// control right after the delivery ([`super::session::SessionControl::delivery_receipt`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryReceipt {
    /// The `turn/start` that carried the message.
    Codex {
        thread_id: String,
        /// The response's `result.turn.id`.
        turn_id: String,
        /// The thread's history mode as its open reported it.
        history_mode: CodexHistoryMode,
        /// The release the app-server process runs, as it reported when
        /// initialized, under this build's integration. `None` when it
        /// reported none.
        pin: Option<ProviderPin>,
    },
}

/// The provider-side position a delivery can be rewound to, recorded when the
/// message was delivered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case")]
pub enum ProviderCheckpoint {
    Claude {
        pin: ProviderPin,
        /// The Claude session id.
        #[serde(rename = "conversationId")]
        conversation_id: String,
        /// The top-level `uuid` of the last top-level assistant event the
        /// session emitted before the message was delivered: the inclusive
        /// point the conversation resumes at.
        #[serde(rename = "retainedAssistantUuid")]
        retained_assistant_uuid: String,
    },
    Codex {
        pin: ProviderPin,
        #[serde(rename = "threadId")]
        thread_id: String,
        /// The turn that delivered the message: the first turn reverted.
        #[serde(rename = "deliveredTurnId")]
        delivered_turn_id: String,
        #[serde(rename = "historyMode")]
        history_mode: CodexHistoryMode,
    },
}

impl ProviderCheckpoint {
    /// A Codex checkpoint from the receipt of the delivery's `turn/start`;
    /// none when the process did not say which release it runs.
    pub fn from_receipt(receipt: DeliveryReceipt) -> Option<Self> {
        match receipt {
            DeliveryReceipt::Codex {
                thread_id,
                turn_id,
                history_mode,
                pin,
            } => Some(Self::Codex {
                pin: pin?,
                thread_id,
                delivered_turn_id: turn_id,
                history_mode,
            }),
        }
    }

    pub fn provider(&self) -> RewindProvider {
        match self {
            Self::Claude { .. } => RewindProvider::Claude,
            Self::Codex { .. } => RewindProvider::Codex,
        }
    }

    pub fn pin(&self) -> &ProviderPin {
        match self {
            Self::Claude { pin, .. } | Self::Codex { pin, .. } => pin,
        }
    }

    /// The provider conversation the checkpoint lies in.
    pub fn conversation_id(&self) -> &str {
        match self {
            Self::Claude {
                conversation_id, ..
            } => conversation_id,
            Self::Codex { thread_id, .. } => thread_id,
        }
    }
}

/// A checkpoint bound to the one delivery it was recorded for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoundCheckpoint {
    /// Cairn's durable identity of the delivered operator message.
    pub delivery_id: String,
    pub checkpoint: ProviderCheckpoint,
}

/// Where the message sits in its provider conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryPosition {
    /// The first message of the provider conversation: there is nothing
    /// before it to resume at.
    ConversationStart,
    /// It opened a provider turn of its own after the previous one ended.
    TurnOpening,
    /// It was steered into a provider turn already running. Rewind drops
    /// whole turns, so it would also drop what preceded it in that turn.
    MidTurn,
}

/// How the exchange before the message ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExchangeOutcome {
    Completed,
    Interrupted,
    Unknown,
}

/// What Cairn's own records say about the boundary being replaced: the
/// delivery ledger and the settled history around it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundaryEvidence {
    pub delivery_id: String,
    pub position: DeliveryPosition,
    pub preceding_exchange: ExchangeOutcome,
    /// Every excluded exchange through the settled head is within the measured
    /// completed-only contract, including automatic successors.
    pub excluded_exchange: ExchangeOutcome,
    /// No tool call or tool result in the retained exchange before the
    /// message, nor anywhere in the abandoned suffix from the message through
    /// the settled head.
    pub tool_free: bool,
    /// Every event the other fields were read from (the retained exchange,
    /// the target turn up to the message, and the whole abandoned suffix) was
    /// reconstructed completely: stored, or restored and proven to be what
    /// the agent saw. A degraded, undecodable, unverified or missing event
    /// could hide a tool call or an earlier input, so it proves nothing.
    pub source_complete: bool,
}

/// The provider conversation the job holds now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveConversation {
    pub provider: RewindProvider,
    /// The provider's id for it (the current session's backend id).
    pub conversation_id: Option<String>,
    /// The release the next launch will run.
    pub pin: Option<ProviderPin>,
}

/// Why a replacement takes the cold path. The cold path is always available;
/// these are reasons, not failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColdReason {
    /// The provider has no verified native rewind (Antigravity, HTTP loops).
    ProviderUnsupported,
    /// The history around the boundary was not reconstructed completely.
    SourceIncomplete,
    FirstMessage,
    MidTurn,
    PrecedingExchangeNotCompleted,
    ExcludedExchangeNotCompleted,
    ToolsInScope,
    /// No checkpoint was recorded for the delivery (an older delivery, a
    /// missing anchor).
    NoCheckpoint,
    /// The checkpoint is bound to a different delivery.
    CheckpointForAnotherDelivery,
    /// The checkpoint was recorded on another provider than the live one.
    ProviderChanged,
    /// The checkpoint's pin is not this build's pin for its provider, the one
    /// whose rewind the contract gate measured.
    PinNotVerified,
    /// The next launch would run a different release than recorded the
    /// checkpoint.
    PinChanged,
    /// The job's provider conversation is no longer the checkpoint's.
    ConversationChanged,
    /// The Codex thread's history mode is not paginated, or was not reported.
    HistoryModeUnsupported,
}

impl ColdReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ProviderUnsupported => "provider_unsupported",
            Self::FirstMessage => "first_message",
            Self::MidTurn => "mid_turn",
            Self::PrecedingExchangeNotCompleted => "preceding_exchange_not_completed",
            Self::ExcludedExchangeNotCompleted => "excluded_exchange_not_completed",
            Self::SourceIncomplete => "source_incomplete",
            Self::ToolsInScope => "tools_in_scope",
            Self::NoCheckpoint => "no_checkpoint",
            Self::CheckpointForAnotherDelivery => "checkpoint_for_another_delivery",
            Self::ProviderChanged => "provider_changed",
            Self::PinNotVerified => "pin_not_verified",
            Self::PinChanged => "pin_changed",
            Self::ConversationChanged => "conversation_changed",
            Self::HistoryModeUnsupported => "history_mode_unsupported",
        }
    }
}

/// A rewind [`select_rewind`] proved safe, for one launch. Serializable so a
/// launch intent can carry it, but constructed only by the selection.
///
/// Not idempotent: once the corrected message is delivered, relaunching with
/// the same rewind would cut the corrected exchange too (Claude) or name a
/// turn the thread no longer has (Codex). A later launch resumes ordinarily.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NativeRewind(Rewind);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case")]
enum Rewind {
    Claude {
        #[serde(rename = "conversationId")]
        conversation_id: String,
        #[serde(rename = "resumeAt")]
        resume_at: String,
    },
    Codex {
        #[serde(rename = "threadId")]
        thread_id: String,
        #[serde(rename = "beforeTurnId")]
        before_turn_id: String,
    },
}

impl NativeRewind {
    pub fn provider(&self) -> RewindProvider {
        match &self.0 {
            Rewind::Claude { .. } => RewindProvider::Claude,
            Rewind::Codex { .. } => RewindProvider::Codex,
        }
    }

    /// The provider conversation rewound, which the session continues.
    pub fn conversation_id(&self) -> &str {
        match &self.0 {
            Rewind::Claude {
                conversation_id, ..
            } => conversation_id,
            Rewind::Codex { thread_id, .. } => thread_id,
        }
    }

    /// The assistant event a Claude session resumes at.
    pub(crate) fn claude_resume_at(&self) -> Option<&str> {
        match &self.0 {
            Rewind::Claude { resume_at, .. } => Some(resume_at),
            Rewind::Codex { .. } => None,
        }
    }

    /// The first turn a Codex thread reverts.
    pub(crate) fn codex_before_turn(&self) -> Option<&str> {
        match &self.0 {
            Rewind::Codex { before_turn_id, .. } => Some(before_turn_id),
            Rewind::Claude { .. } => None,
        }
    }
}

/// When opening a session with [`SessionStart::Rewind`](super::session::SessionStart::Rewind)
/// changes the provider's stored conversation. Opening never sends a message
/// in either case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewindTakesEffect {
    /// Codex: the open reverts the thread durably. Once it succeeds, every
    /// later launch resumes the reverted thread ordinarily, so the prepared
    /// session may be closed before the corrected message is delivered.
    OnOpen,
    /// Claude: the open positions only that process. The stored conversation
    /// changes when the first message is delivered into it, so the corrected
    /// message must go into that same process; an ordinary resume before then
    /// still sees the uncut conversation.
    OnFirstTurn,
}

impl NativeRewind {
    pub fn takes_effect(&self) -> RewindTakesEffect {
        match &self.0 {
            Rewind::Claude { .. } => RewindTakesEffect::OnFirstTurn,
            Rewind::Codex { .. } => RewindTakesEffect::OnOpen,
        }
    }
}

/// Whether the latest delivered operator message can be replaced by native
/// rewind, and how; otherwise why it goes cold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewindSelection {
    Native(NativeRewind),
    Cold(ColdReason),
}

/// Choose native rewind only for a boundary the pinned provider was measured
/// to rewind exactly: a message that opened its own turn after a completed,
/// tool-free exchange, whose checkpoint was recorded for this delivery, on
/// this conversation, on a verified pin the next launch still runs.
pub fn select_rewind(
    checkpoint: Option<&BoundCheckpoint>,
    evidence: &BoundaryEvidence,
    live: &LiveConversation,
) -> RewindSelection {
    match select(checkpoint, evidence, live) {
        Ok(rewind) => RewindSelection::Native(NativeRewind(rewind)),
        Err(reason) => RewindSelection::Cold(reason),
    }
}

fn select(
    checkpoint: Option<&BoundCheckpoint>,
    evidence: &BoundaryEvidence,
    live: &LiveConversation,
) -> Result<Rewind, ColdReason> {
    if !matches!(
        live.provider,
        RewindProvider::Claude | RewindProvider::Codex
    ) {
        return Err(ColdReason::ProviderUnsupported);
    }
    if !evidence.source_complete {
        return Err(ColdReason::SourceIncomplete);
    }
    match evidence.position {
        DeliveryPosition::ConversationStart => return Err(ColdReason::FirstMessage),
        DeliveryPosition::MidTurn => return Err(ColdReason::MidTurn),
        DeliveryPosition::TurnOpening => {}
    }
    if evidence.preceding_exchange != ExchangeOutcome::Completed {
        return Err(ColdReason::PrecedingExchangeNotCompleted);
    }
    if evidence.excluded_exchange != ExchangeOutcome::Completed {
        return Err(ColdReason::ExcludedExchangeNotCompleted);
    }
    if !evidence.tool_free {
        return Err(ColdReason::ToolsInScope);
    }
    let bound = checkpoint.ok_or(ColdReason::NoCheckpoint)?;
    if bound.delivery_id.is_empty() || bound.delivery_id != evidence.delivery_id {
        return Err(ColdReason::CheckpointForAnotherDelivery);
    }
    let recorded = &bound.checkpoint;
    if recorded.provider() != live.provider {
        return Err(ColdReason::ProviderChanged);
    }
    let pin = recorded.pin();
    if ProviderPin::built(recorded.provider()).as_ref() != Some(pin) {
        return Err(ColdReason::PinNotVerified);
    }
    if live.pin.as_ref() != Some(pin) {
        return Err(ColdReason::PinChanged);
    }
    let conversation = recorded.conversation_id();
    if conversation.is_empty() || live.conversation_id.as_deref() != Some(conversation) {
        return Err(ColdReason::ConversationChanged);
    }
    match recorded {
        ProviderCheckpoint::Claude {
            conversation_id,
            retained_assistant_uuid,
            ..
        } => {
            if retained_assistant_uuid.trim().is_empty() {
                return Err(ColdReason::NoCheckpoint);
            }
            Ok(Rewind::Claude {
                conversation_id: conversation_id.clone(),
                resume_at: retained_assistant_uuid.clone(),
            })
        }
        ProviderCheckpoint::Codex {
            thread_id,
            delivered_turn_id,
            history_mode,
            ..
        } => {
            if *history_mode != CodexHistoryMode::Paginated {
                return Err(ColdReason::HistoryModeUnsupported);
            }
            if delivered_turn_id.trim().is_empty() {
                return Err(ColdReason::NoCheckpoint);
            }
            Ok(Rewind::Codex {
                thread_id: thread_id.clone(),
                before_turn_id: delivered_turn_id.clone(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pin file's release, read independently of [`ProviderPin::built`] so
    /// the tests check it against the file rather than against itself.
    fn pin_file(text: &str) -> ProviderPin {
        let pin: serde_json::Value = serde_json::from_str(text).unwrap();
        ProviderPin::new(
            pin["version"].as_str().unwrap(),
            pin["integration"].as_u64().unwrap().try_into().unwrap(),
        )
    }

    fn claude_pin() -> ProviderPin {
        pin_file(include_str!("../../claude-pin.json"))
    }

    fn codex_pin() -> ProviderPin {
        pin_file(include_str!("../../codex-pin.json"))
    }

    fn evidence() -> BoundaryEvidence {
        BoundaryEvidence {
            delivery_id: "delivery-b".into(),
            position: DeliveryPosition::TurnOpening,
            preceding_exchange: ExchangeOutcome::Completed,
            excluded_exchange: ExchangeOutcome::Completed,
            tool_free: true,
            source_complete: true,
        }
    }

    fn claude_checkpoint() -> BoundCheckpoint {
        BoundCheckpoint {
            delivery_id: "delivery-b".into(),
            checkpoint: ProviderCheckpoint::Claude {
                pin: claude_pin(),
                conversation_id: "session-s".into(),
                retained_assistant_uuid: "assistant-a".into(),
            },
        }
    }

    fn codex_checkpoint() -> BoundCheckpoint {
        BoundCheckpoint {
            delivery_id: "delivery-b".into(),
            checkpoint: ProviderCheckpoint::from_receipt(DeliveryReceipt::Codex {
                thread_id: "thread-s".into(),
                turn_id: "turn-b".into(),
                history_mode: CodexHistoryMode::Paginated,
                pin: Some(codex_pin()),
            })
            .expect("a receipt naming its release is a checkpoint"),
        }
    }

    fn live(provider: RewindProvider, conversation: &str, pin: ProviderPin) -> LiveConversation {
        LiveConversation {
            provider,
            conversation_id: Some(conversation.into()),
            pin: Some(pin),
        }
    }

    fn claude_live() -> LiveConversation {
        live(RewindProvider::Claude, "session-s", claude_pin())
    }

    fn codex_live() -> LiveConversation {
        live(RewindProvider::Codex, "thread-s", codex_pin())
    }

    #[test]
    fn the_measured_boundary_selects_each_providers_own_mechanism() {
        let RewindSelection::Native(claude) =
            select_rewind(Some(&claude_checkpoint()), &evidence(), &claude_live())
        else {
            panic!("a verified Claude boundary goes native");
        };
        assert_eq!(claude.conversation_id(), "session-s");
        assert_eq!(claude.claude_resume_at(), Some("assistant-a"));
        assert_eq!(claude.codex_before_turn(), None);

        let RewindSelection::Native(codex) =
            select_rewind(Some(&codex_checkpoint()), &evidence(), &codex_live())
        else {
            panic!("a verified Codex boundary goes native");
        };
        assert_eq!(codex.conversation_id(), "thread-s");
        assert_eq!(codex.codex_before_turn(), Some("turn-b"));
        assert_eq!(codex.claude_resume_at(), None);
    }

    /// The verified pin is whatever the pin files say, so a bump that passed
    /// the contract gate keeps native rewind without any edit here.
    #[test]
    fn this_builds_own_pins_are_the_verified_ones() {
        assert_eq!(
            ProviderPin::built(RewindProvider::Claude),
            Some(claude_pin())
        );
        assert_eq!(ProviderPin::built(RewindProvider::Codex), Some(codex_pin()));
        assert_eq!(ProviderPin::built(RewindProvider::Antigravity), None);
        assert_eq!(ProviderPin::built(RewindProvider::Other), None);
    }

    /// Every boundary the probes did not measure goes cold, for both
    /// providers, whatever the checkpoint says.
    #[test]
    fn unmeasured_boundaries_go_cold() {
        type BoundaryCase = (fn(&mut BoundaryEvidence), ColdReason);
        let cases: [BoundaryCase; 8] = [
            (|e| e.source_complete = false, ColdReason::SourceIncomplete),
            (
                |e| e.position = DeliveryPosition::ConversationStart,
                ColdReason::FirstMessage,
            ),
            (
                |e| e.position = DeliveryPosition::MidTurn,
                ColdReason::MidTurn,
            ),
            (
                |e| e.preceding_exchange = ExchangeOutcome::Interrupted,
                ColdReason::PrecedingExchangeNotCompleted,
            ),
            (
                |e| e.preceding_exchange = ExchangeOutcome::Unknown,
                ColdReason::PrecedingExchangeNotCompleted,
            ),
            (
                |e| e.excluded_exchange = ExchangeOutcome::Interrupted,
                ColdReason::ExcludedExchangeNotCompleted,
            ),
            (
                |e| e.excluded_exchange = ExchangeOutcome::Unknown,
                ColdReason::ExcludedExchangeNotCompleted,
            ),
            (|e| e.tool_free = false, ColdReason::ToolsInScope),
        ];
        for (checkpoint, live) in [
            (claude_checkpoint(), claude_live()),
            (codex_checkpoint(), codex_live()),
        ] {
            for (change, reason) in &cases {
                let mut boundary = evidence();
                change(&mut boundary);
                assert_eq!(
                    select_rewind(Some(&checkpoint), &boundary, &live),
                    RewindSelection::Cold(*reason)
                );
            }
        }
    }

    #[test]
    fn a_checkpoint_that_does_not_bind_this_conversation_goes_cold() {
        let cold =
            |checkpoint: Option<&BoundCheckpoint>, live: &LiveConversation| match select_rewind(
                checkpoint,
                &evidence(),
                live,
            ) {
                RewindSelection::Cold(reason) => reason,
                RewindSelection::Native(_) => panic!("went native"),
            };
        assert_eq!(cold(None, &claude_live()), ColdReason::NoCheckpoint);

        let mut other_delivery = claude_checkpoint();
        other_delivery.delivery_id = "delivery-a".into();
        assert_eq!(
            cold(Some(&other_delivery), &claude_live()),
            ColdReason::CheckpointForAnotherDelivery
        );

        assert_eq!(
            cold(Some(&claude_checkpoint()), &codex_live()),
            ColdReason::ProviderChanged
        );

        let mut unverified = claude_checkpoint();
        unverified.checkpoint = ProviderCheckpoint::Claude {
            pin: ProviderPin::new("2.1.338", 1),
            conversation_id: "session-s".into(),
            retained_assistant_uuid: "assistant-a".into(),
        };
        let bumped = live(
            RewindProvider::Claude,
            "session-s",
            ProviderPin::new("2.1.338", 1),
        );
        assert_eq!(cold(Some(&unverified), &bumped), ColdReason::PinNotVerified);
        assert_eq!(
            cold(Some(&claude_checkpoint()), &bumped),
            ColdReason::PinChanged
        );
        let no_pin = LiveConversation {
            pin: None,
            ..claude_live()
        };
        assert_eq!(
            cold(Some(&claude_checkpoint()), &no_pin),
            ColdReason::PinChanged
        );

        let reseeded = live(RewindProvider::Claude, "session-t", claude_pin());
        assert_eq!(
            cold(Some(&claude_checkpoint()), &reseeded),
            ColdReason::ConversationChanged
        );

        let mut blank_anchor = claude_checkpoint();
        blank_anchor.checkpoint = ProviderCheckpoint::Claude {
            pin: claude_pin(),
            conversation_id: "session-s".into(),
            retained_assistant_uuid: " ".into(),
        };
        assert_eq!(
            cold(Some(&blank_anchor), &claude_live()),
            ColdReason::NoCheckpoint
        );

        for mode in [
            CodexHistoryMode::Unreported,
            CodexHistoryMode::Other("legacy".into()),
        ] {
            let mut legacy = codex_checkpoint();
            legacy.checkpoint = ProviderCheckpoint::Codex {
                pin: codex_pin(),
                thread_id: "thread-s".into(),
                delivered_turn_id: "turn-b".into(),
                history_mode: mode,
            };
            assert_eq!(
                cold(Some(&legacy), &codex_live()),
                ColdReason::HistoryModeUnsupported
            );
        }
    }

    #[test]
    fn antigravity_and_other_backends_always_go_cold() {
        for provider in [RewindProvider::Antigravity, RewindProvider::Other] {
            let conversation = live(provider, "session-s", claude_pin());
            assert_eq!(
                select_rewind(Some(&claude_checkpoint()), &evidence(), &conversation),
                RewindSelection::Cold(ColdReason::ProviderUnsupported)
            );
        }
        assert_eq!(
            RewindProvider::from_backend_key(cairn_models_types::catalog::AGY_BACKEND_KEY),
            RewindProvider::Antigravity
        );
        assert_eq!(
            RewindProvider::from_backend_key("openrouter"),
            RewindProvider::Other
        );
    }

    /// A checkpoint and a selected rewind survive the round trip through the
    /// rows that persist them.
    #[test]
    fn checkpoints_and_rewinds_round_trip_through_json() {
        for checkpoint in [claude_checkpoint(), codex_checkpoint()] {
            let json = serde_json::to_value(&checkpoint).unwrap();
            assert_eq!(
                serde_json::from_value::<BoundCheckpoint>(json).unwrap(),
                checkpoint
            );
        }
        let RewindSelection::Native(rewind) =
            select_rewind(Some(&codex_checkpoint()), &evidence(), &codex_live())
        else {
            panic!("native");
        };
        let json = serde_json::to_value(&rewind).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"provider": "codex", "threadId": "thread-s", "beforeTurnId": "turn-b"})
        );
        assert_eq!(
            serde_json::from_value::<NativeRewind>(json).unwrap(),
            rewind
        );
    }

    #[test]
    fn a_receipt_without_its_release_is_no_checkpoint() {
        assert_eq!(
            ProviderCheckpoint::from_receipt(DeliveryReceipt::Codex {
                thread_id: "thread-s".into(),
                turn_id: "turn-b".into(),
                history_mode: CodexHistoryMode::Paginated,
                pin: None,
            }),
            None
        );
    }

    #[test]
    fn history_mode_is_read_from_the_thread_response() {
        let mode = |value: serde_json::Value| CodexHistoryMode::from_thread_response(&value);
        assert_eq!(
            mode(serde_json::json!({"thread": {"id": "t", "historyMode": "paginated"}})),
            CodexHistoryMode::Paginated
        );
        assert_eq!(
            mode(serde_json::json!({"thread": {"id": "t", "historyMode": "full"}})),
            CodexHistoryMode::Other("full".into())
        );
        assert_eq!(
            mode(serde_json::json!({"thread": {"id": "t"}})),
            CodexHistoryMode::Unreported
        );
    }
}
