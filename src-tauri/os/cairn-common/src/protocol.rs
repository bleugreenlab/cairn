//! Shared wire format types for MCP callback communication.
//!
//! These types define the HTTP request/response contract between the
//! MCP server binary and the Tauri backend callback server.

use serde::{Deserialize, Serialize};

/// Request from MCP server to Tauri backend (HTTP callback).
///
/// Derives `Default` so adding an optional field never ripples across the ~70
/// struct-literal construction sites: existing literals keep compiling, and new
/// optional fields can be filled in only where they matter via `..Default::default()`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CallbackRequest {
    /// Process residence reported for diagnostics and non-project host operations.
    /// Repository identity and relative logical paths never resolve from this value.
    pub cwd: String,
    /// Authenticated run identity required by project-scoped agent operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Tool name to invoke.
    pub tool: String,
    /// Tool-specific payload.
    pub payload: serde_json::Value,
    /// Provider tool-call correlation assertion (MCP `claudecode/toolUseId` or
    /// `callId`, or an explicit native ID). Paired only with the authenticated
    /// run; never provenance or authority to select a run. Independently resolved
    /// transcript identity takes precedence. Absent for callers without an ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_use_id: Option<String>,
    /// The sender's own handle for one write call: minted once by the client
    /// before the call's first transmission and kept across that transmission's
    /// retries. It names the call's outcome record (`cairn:~/writes/<id>`) and,
    /// for a run-owned call no provider id or transcript correlates, keys its
    /// replay row as `cb:<id>`. Like `tool_use_id` it is an assertion paired
    /// with the authenticated run, never provenance. Relays must carry it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_id: Option<String>,
    /// Codex's thread id (CAIRN-2549). Set by `cairn-cmd` from the `tools/call`
    /// request's `_meta.threadId`, which Codex injects on every tool call. Only a
    /// pool credential resolves it: one shared app-server hosts N ephemeral call
    /// threads, and the host maps the thread back to the owning run so each
    /// pooled call attributes to the right run. Every other credential drops it
    /// on arrival, so it cannot re-attribute a request to another run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// The longest, in milliseconds, the sender will wait for the host's
    /// answer. Set by every current client from
    /// `callback_contract::host_answer_bound`, and capped by every relay it
    /// crosses. The host answers within
    /// `callback_contract::effective_answer_bound`, which falls back to the
    /// legacy grace-sized bound when this is absent: an older client, or an
    /// older relay that re-serialized the request without it, never waits
    /// longer than that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_bound_ms: Option<u64>,
    /// Who dispatched this request. Only Rust sets it, from a verified
    /// credential or a trusted in-process callback.
    ///
    /// Never serialized and never deserialized: a request rebuilt from JSON (an
    /// agent's HTTP body, a suspended call re-driven from storage) always has
    /// `None` here, so an origin cannot be forged by a payload and cannot
    /// survive a round trip that would detach it from the check that set it.
    #[serde(skip)]
    pub origin: Option<DispatchOrigin>,
}

/// A fresh [`CallbackRequest::callback_id`]: one opaque segment that
/// `cairn_uri::is_valid_write_id` accepts.
pub fn mint_callback_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// The verified dispatcher of a [`CallbackRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOrigin {
    InProcessModel,
    VerifiedRunLineage,
    /// The verified operator writing rows of one thread's database through an
    /// instrument. Boxed: the appearance snapshot is large, and every request
    /// carries this field.
    RowWrite(Box<RowWriteOrigin>),
    /// A process on this machine that speaks for no run: the machine credential
    /// at the callback, or a resident process Cairn started for no run. Nothing
    /// proves who it is, so it reaches only what the run-less allowlist admits
    /// and its messages are labelled as unverified.
    UnverifiedLocal,
    /// A resident process Cairn started for no run, named by the relay that
    /// carried its call. It is limited and labelled as [`Self::UnverifiedLocal`]
    /// is: the relay proves which process called, not who stands behind it.
    RelayedRunLessProcess(RelayedProcess),
    /// This install's verified desktop operator, set only by the runner's
    /// channels door (`read_channel_resource` / `write_channel_resource`)
    /// after the invoke presented the desktop operator credential, which the
    /// native proxy attaches for the main webview alone.
    DesktopOperator,
    EnrolledRemoteClient {
        enrollment_id: String,
        principal: Box<crate::identity::PrincipalRef>,
    },
    /// A node's or task's terminal or REPL, named by the relay that carried its
    /// call. It speaks for its job rather than for one run: the dispatcher
    /// resolves the job's live run, or between turns its head run, before any
    /// fence, and refuses once the job has ended. Set only by the resident
    /// relay after the process presented the capability it was started with.
    RelayedJobProcess(RelayedJobProcess),
    /// An enrolled outside agent: a served-API client whose key the endpoint
    /// verified on this very request. It speaks for no run, and reaches only
    /// what the client profile and its own standing grants admit. Boxed for
    /// the same reason as [`Self::RowWrite`].
    ApiClient(Box<ApiClientOrigin>),
    StandingService {
        run_id: String,
        generation: u64,
    },
}

/// The served-API client a request was authenticated as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiClientOrigin {
    /// The client record's immutable id (`cli_…`), which its principal names.
    pub client_id: String,
    /// The client's name when this request arrived: display text for refusals
    /// and message headers, never identity.
    pub label: String,
    /// How it appeared: its External principal through Cairn's MCP surface,
    /// verified by its client key.
    pub appearance: crate::identity::AppearanceSnapshot,
}

/// The resident process a relay verified a call came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayedProcess {
    pub relay_id: crate::wire_vocabulary::ResidentRelayId,
    pub process_key: String,
}

/// A job's resident process, as its relay verified it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayedJobProcess {
    pub job_id: String,
    pub process: RelayedProcess,
}

/// What an operator's row write was made through. The runner sets it from the
/// door the request came in by (the `page_write` or `write_db_rows` invoke),
/// never from anything the caller sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowWriteInstrument {
    /// A page's frame, at the page version it showed.
    Page {
        /// The canonical page URI.
        page: String,
        version: u32,
    },
    /// The app's database browser, in the operator's own webview.
    DbBrowser,
}

impl RowWriteInstrument {
    /// The instrument as a refusal names it.
    pub fn noun(&self) -> &'static str {
        match self {
            Self::Page { .. } => "a page",
            Self::DbBrowser => "the database browser",
        }
    }
}

/// The verified actor behind an operator's row write, the instrument it acted
/// through, and the one thread whose database it may touch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowWriteOrigin {
    pub instrument: RowWriteInstrument,
    /// The id of the one thread whose database this write may touch: a page's
    /// owner, or the thread whose rows the browser is showing.
    pub owner_thread_id: String,
    /// That thread's canonical URI.
    pub owner: String,
    pub project_id: String,
    /// The principal the verified invoke appearance names.
    pub actor: crate::identity::PrincipalRef,
    pub appearance: crate::identity::AppearanceSnapshot,
}

/// The payload key a callback sender stamps with what kind of caller it is.
///
/// Descriptive, never authority: any HTTP caller can set it, so nothing that
/// grants standing may read it. The values in use are `cli` (a standalone
/// `cairn` CLI or shell invocation), `page` (a page's bridged read), and
/// [`MODEL_FACING_ORIGIN`].
pub const CALLBACK_ORIGIN_KEY: &str = "_cairn_origin";

/// Client-added presentation metadata, not arguments to the invoked tool.
/// Antigravity adds `toolSummary` to eager MCP calls and records it in ACP
/// notifications even when it is absent from the MCP request.
const CLIENT_INJECTED_ARGUMENT_KEYS: &[&str] = &["toolSummary"];

/// Remove only top-level client metadata. Nested payloads belong to the called
/// tool and must retain identically named keys. Keep this at the normalization
/// boundary shared by execution and transcript correlation, so stored events
/// and live callbacks describe the same invocation.
pub fn strip_client_injected_arguments(input: &mut serde_json::Value) {
    if let Some(arguments) = input.as_object_mut() {
        for key in CLIENT_INJECTED_ARGUMENT_KEYS {
            arguments.remove(*key);
        }
    }
}

/// The origin an edge stamps on a call whose result it composes into a model's
/// context as a tool result: the `cairn-cmd` MCP tools and the in-process
/// HTTP-loop backend.
///
/// The host's context bookkeeping (the session affordance collapse and poll
/// nudges) and tool-boundary delivery of the run's queued steers, side-channel
/// notices and attention pushes apply
/// only to calls that carry it. Every other caller under the same run
/// (`@cairn/sdk` in a procedure or service, a `run` item's inline code, the
/// CLI) shares the run's `CAIRN_RUN_ID` but hands its result to a program,
/// which must get the real body, must not move the model's bookkeeping, and
/// must not claim a delivery it has no model to show.
///
/// Absence is not free: an unmarked model-facing call also defers its run's
/// queued deliveries to the end of the turn, which for Codex (no hook surface)
/// means mid-turn steers stop arriving. Every model-facing edge must therefore
/// stamp every verb it dispatches.
pub const MODEL_FACING_ORIGIN: &str = "model";

pub const REDEEM_TRANSFER_TICKET_TOOL: &str = "redeem_transfer_ticket";

/// Stamp `payload` with `origin` under [`CALLBACK_ORIGIN_KEY`]. A non-object
/// payload has no key to carry it and is left unchanged.
pub fn stamp_callback_origin(payload: &mut serde_json::Value, origin: &str) {
    if let Some(map) = payload.as_object_mut() {
        map.insert(
            CALLBACK_ORIGIN_KEY.to_string(),
            serde_json::Value::String(origin.to_string()),
        );
    }
}

impl CallbackRequest {
    /// The operator's row write this request carries, if any.
    pub fn row_write_origin(&self) -> Option<&RowWriteOrigin> {
        match &self.origin {
            Some(DispatchOrigin::RowWrite(origin)) => Some(&**origin),
            Some(
                DispatchOrigin::InProcessModel
                | DispatchOrigin::VerifiedRunLineage
                | DispatchOrigin::UnverifiedLocal
                | DispatchOrigin::RelayedRunLessProcess(_)
                | DispatchOrigin::RelayedJobProcess(_)
                | DispatchOrigin::DesktopOperator
                | DispatchOrigin::EnrolledRemoteClient { .. }
                | DispatchOrigin::ApiClient(_)
                | DispatchOrigin::StandingService { .. },
            )
            | None => None,
        }
    }

    /// Whether this request was made by the verified desktop operator.
    pub fn is_desktop_operator(&self) -> bool {
        self.origin == Some(DispatchOrigin::DesktopOperator)
    }

    /// The run-less resident process a relay verified this request came from.
    pub fn relayed_run_less_process(&self) -> Option<&RelayedProcess> {
        match &self.origin {
            Some(DispatchOrigin::RelayedRunLessProcess(process)) => Some(process),
            _ => None,
        }
    }

    /// The job's terminal or REPL a relay verified this request came from.
    pub fn relayed_job_process(&self) -> Option<&RelayedJobProcess> {
        match &self.origin {
            Some(DispatchOrigin::RelayedJobProcess(process)) => Some(process),
            _ => None,
        }
    }

    /// Whether this request came from a local process that speaks for no run.
    pub fn is_unverified_local(&self) -> bool {
        matches!(
            self.origin,
            Some(DispatchOrigin::UnverifiedLocal | DispatchOrigin::RelayedRunLessProcess(_))
        )
    }

    /// The enrolled outside agent this request was authenticated as.
    pub fn api_client(&self) -> Option<&ApiClientOrigin> {
        match &self.origin {
            Some(DispatchOrigin::ApiClient(origin)) => Some(origin),
            _ => None,
        }
    }

    /// Whether a credential put this request in the hands of a caller that
    /// speaks for no run: an unverified local process or an enrolled outside
    /// agent. Such a request reads `cairn://` resources only and is never
    /// mistaken for the operator.
    pub fn speaks_for_no_run(&self) -> bool {
        self.is_unverified_local() || self.api_client().is_some()
    }

    /// Whether this call's result is composed into a model's context (see
    /// [`MODEL_FACING_ORIGIN`]).
    pub fn is_model_facing(&self) -> bool {
        self.payload
            .get(CALLBACK_ORIGIN_KEY)
            .and_then(serde_json::Value::as_str)
            == Some(MODEL_FACING_ORIGIN)
    }
}

/// Response from Tauri backend to MCP server.
///
/// `result` is the handler's output and is NEVER mutated by the augmentation
/// layer. System-reminder augmentation (for example queued direct messages and
/// terminal polling guidance) rides separately in `reminders` as data, so a handler
/// that returns structured JSON (e.g. the read-batch envelope, a change report)
/// stays parseable end-to-end. The CLI assembles the model-visible text at the
/// transport edge: `result` first, then each reminder wrapped in a
/// `<system-reminder>` block, in delivery order.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CallbackResponse {
    pub result: String,
    /// Cairn artifact URI for this task's output, if available.
    /// Set by the task handler so batch_tasks can surface it in truncation messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_uri: Option<String>,
    /// `<system-reminder>` bodies to append after `result`, in delivery order
    /// (queued DMs, then the dirty-worktree notice). Each entry is the inner
    /// text only; the CLI wraps it in the `<system-reminder>` envelope.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reminders: Vec<String>,
    /// Set when the call was refused before any handler ran, so nothing it
    /// asked for was done. `result` then carries the refusal's sentence. A
    /// client that expects structured data in `result` reads this first rather
    /// than mistaking the sentence for a malformed answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<RefusalClass>,
}

/// Why the host refused a call before any handler ran.
///
/// A client acts on the class, never on the sentence: whether to stop, retry,
/// or move the call elsewhere. A class this build does not know deserializes as
/// [`RefusalClass::Other`], so a newer host never makes an older client fail to
/// read the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalClass {
    /// The run is not this host's to serve: finalized, spawned by an earlier
    /// host process, or erased. Retrying the same call will not help.
    RunNotServed,
    /// The run's execution no longer owns its issue's attempt.
    Superseded,
    /// The caller's scope does not reach what the call asked for.
    OutOfScope,
    /// The request itself was refused, for example for carrying a credential.
    InvalidRequest,
    /// The terminal's or REPL's job has ended.
    JobEnded,
    /// The host could not read the record that decides the call just now.
    /// Retrying may succeed.
    Transient,
    /// A class this build does not know.
    #[serde(other)]
    Other,
}

impl RefusalClass {
    /// The class as it appears on the wire.
    pub fn word(self) -> &'static str {
        match self {
            Self::RunNotServed => "run_not_served",
            Self::Superseded => "superseded",
            Self::OutOfScope => "out_of_scope",
            Self::InvalidRequest => "invalid_request",
            Self::JobEnded => "job_ended",
            Self::Transient => "transient",
            Self::Other => "other",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_model_facing_stamp_makes_a_request_model_facing() {
        let request = |payload: serde_json::Value| CallbackRequest {
            tool: "read_batch".to_string(),
            payload,
            ..Default::default()
        };
        let mut payload = serde_json::json!({"paths": ["file:a"]});
        assert!(!request(payload.clone()).is_model_facing());

        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        assert!(request(payload.clone()).is_model_facing());

        stamp_callback_origin(&mut payload, "cli");
        assert!(!request(payload).is_model_facing());

        let mut not_an_object = serde_json::json!(["file:a"]);
        stamp_callback_origin(&mut not_an_object, MODEL_FACING_ORIGIN);
        assert_eq!(not_an_object, serde_json::json!(["file:a"]));
    }

    /// The origin grants owner standing, so no JSON body may carry one: not
    /// under its own name, and not under any spelling a deserializer might
    /// map to it.
    #[test]
    fn an_origin_cannot_be_set_through_deserialization() {
        let forged = serde_json::json!({
            "cwd": "",
            "tool": "write",
            "payload": {"changes": []},
            "origin": {"RowWrite": {"instrument": "DbBrowser", "owner_thread_id": "thread-1"}},
            "Origin": "page",
        });
        let request: CallbackRequest = serde_json::from_value(forged).unwrap();
        assert_eq!(request.origin, None);
        assert!(request.row_write_origin().is_none());
    }

    /// Each class keeps its wire word, and one this build does not know reads
    /// as `Other` instead of failing the whole response.
    #[test]
    fn a_refusal_class_round_trips_and_an_unknown_one_reads_as_other() {
        for class in [
            RefusalClass::RunNotServed,
            RefusalClass::Superseded,
            RefusalClass::OutOfScope,
            RefusalClass::InvalidRequest,
            RefusalClass::JobEnded,
            RefusalClass::Transient,
        ] {
            let json = serde_json::to_value(class).unwrap();
            assert_eq!(json, serde_json::Value::String(class.word().into()));
            assert_eq!(serde_json::from_value::<RefusalClass>(json).unwrap(), class);
        }
        let response: CallbackResponse =
            serde_json::from_str(r#"{"result":"no","refusal":"some_future_class"}"#).unwrap();
        assert_eq!(response.refusal, Some(RefusalClass::Other));
        let plain: CallbackResponse = serde_json::from_str(r#"{"result":"ok"}"#).unwrap();
        assert_eq!(plain.refusal, None);
        assert!(serde_json::to_value(&plain)
            .unwrap()
            .get("refusal")
            .is_none());
    }

    #[test]
    fn an_origin_does_not_survive_a_round_trip() {
        use crate::identity::{
            Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
            PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
            VerificationStrength,
        };
        let actor = PrincipalRef::Machine {
            device_id: "device-1".to_string(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "device-1".to_string(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(actor.clone(), evidence, Vec::new(), None).unwrap();
        let request = CallbackRequest {
            tool: "write".to_string(),
            origin: Some(DispatchOrigin::RowWrite(Box::new(RowWriteOrigin {
                instrument: RowWriteInstrument::Page {
                    page: "cairn://p/cairn/t/pages/x".to_string(),
                    version: 1,
                },
                owner_thread_id: "thread-1".to_string(),
                owner: "cairn://p/cairn/t".to_string(),
                project_id: "project-1".to_string(),
                actor,
                appearance,
            }))),
            ..Default::default()
        };
        let json = serde_json::to_value(&request).unwrap();
        assert!(json.get("origin").is_none());
        let back: CallbackRequest = serde_json::from_value(json).unwrap();
        assert_eq!(back.origin, None);
    }
}

pub const BUCKET_MULTIPART_CAPABILITY: &str = "multipart-v1";
pub const BUCKET_SINGLE_PUT_MAX: u64 = 5 * 1024 * 1024 * 1024;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BucketMultipartGeometry {
    pub part_size: u64,
    pub part_count: u32,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BucketCompletedPart {
    pub part_number: u32,
    pub etag: String,
}
