use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CallbackRequest {
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub tool: String,
    pub payload: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_use_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_bound_ms: Option<u64>,
    #[serde(skip)]
    pub origin: Option<DispatchOrigin>,
}

pub fn mint_callback_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOrigin {
    InProcessModel,
    VerifiedRunLineage,
    RunCredential,
    RowWrite(Box<RowWriteOrigin>),
    UnverifiedLocal,
    RelayedRunLessProcess(RelayedProcess),
    DesktopOperator,
    BrowserOperator,
    PageOwnerRead {
        project_id: String,
    },
    EnrolledRemoteClient {
        enrollment_id: String,
        principal: Box<crate::identity::PrincipalRef>,
        page_project_id: Option<String>,
        acts_as_desktop: bool,
    },
    RelayedJobProcess(RelayedJobProcess),
    ApiClient(Box<ApiClientOrigin>),
    StandingService {
        run_id: String,
        generation: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiClientOrigin {
    pub client_id: String,
    pub label: String,
    pub appearance: crate::identity::AppearanceSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayedProcess {
    pub relay_id: crate::wire_vocabulary::ResidentRelayId,
    pub process_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayedJobProcess {
    pub job_id: String,
    pub process: RelayedProcess,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowWriteInstrument {
    Page { page: String, version: u32 },
    DbBrowser,
}

impl RowWriteInstrument {
    pub fn noun(&self) -> &'static str {
        match self {
            Self::Page { .. } => "a page",
            Self::DbBrowser => "the database browser",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowWriteOrigin {
    pub instrument: RowWriteInstrument,
    pub owner_thread_id: String,
    pub owner: String,
    pub project_id: String,
    pub actor: crate::identity::PrincipalRef,
    pub appearance: crate::identity::AppearanceSnapshot,
}

pub const CALLBACK_ORIGIN_KEY: &str = "_cairn_origin";

// WHY: Antigravity adds toolSummary to eager MCP calls and records it in ACP notifications even
// when the MCP request omits it.
const CLIENT_INJECTED_ARGUMENT_KEYS: &[&str] = &["toolSummary"];

pub fn strip_client_injected_arguments(input: &mut serde_json::Value) {
    if let Some(arguments) = input.as_object_mut() {
        for key in CLIENT_INJECTED_ARGUMENT_KEYS {
            arguments.remove(*key);
        }
    }
}

// WHY: Codex has no hook surface, so an unmarked model-facing call defers its run's steers to turn
// end; every model-facing edge must stamp every verb it dispatches.
pub const MODEL_FACING_ORIGIN: &str = "model";

pub const REDEEM_TRANSFER_TICKET_TOOL: &str = "redeem_transfer_ticket";

pub fn stamp_callback_origin(payload: &mut serde_json::Value, origin: &str) {
    if let Some(map) = payload.as_object_mut() {
        map.insert(
            CALLBACK_ORIGIN_KEY.to_string(),
            serde_json::Value::String(origin.to_string()),
        );
    }
}

impl CallbackRequest {
    pub fn row_write_origin(&self) -> Option<&RowWriteOrigin> {
        match &self.origin {
            Some(DispatchOrigin::RowWrite(origin)) => Some(&**origin),
            Some(
                DispatchOrigin::InProcessModel
                | DispatchOrigin::VerifiedRunLineage
                | DispatchOrigin::RunCredential
                | DispatchOrigin::UnverifiedLocal
                | DispatchOrigin::RelayedRunLessProcess(_)
                | DispatchOrigin::RelayedJobProcess(_)
                | DispatchOrigin::DesktopOperator
                | DispatchOrigin::BrowserOperator
                | DispatchOrigin::PageOwnerRead { .. }
                | DispatchOrigin::EnrolledRemoteClient { .. }
                | DispatchOrigin::ApiClient(_)
                | DispatchOrigin::StandingService { .. },
            )
            | None => None,
        }
    }

    pub fn reads_as_desktop(&self) -> bool {
        self.is_desktop_operator()
            || matches!(
                self.origin,
                Some(DispatchOrigin::EnrolledRemoteClient {
                    page_project_id: None,
                    acts_as_desktop: true,
                    ..
                })
            )
    }

    pub fn is_desktop_operator(&self) -> bool {
        self.origin == Some(DispatchOrigin::DesktopOperator)
    }

    pub fn relayed_run_less_process(&self) -> Option<&RelayedProcess> {
        match &self.origin {
            Some(DispatchOrigin::RelayedRunLessProcess(process)) => Some(process),
            _ => None,
        }
    }

    pub fn relayed_job_process(&self) -> Option<&RelayedJobProcess> {
        match &self.origin {
            Some(DispatchOrigin::RelayedJobProcess(process)) => Some(process),
            _ => None,
        }
    }

    pub fn is_unverified_local(&self) -> bool {
        matches!(
            self.origin,
            Some(DispatchOrigin::UnverifiedLocal | DispatchOrigin::RelayedRunLessProcess(_))
        )
    }

    pub fn api_client(&self) -> Option<&ApiClientOrigin> {
        match &self.origin {
            Some(DispatchOrigin::ApiClient(origin)) => Some(origin),
            _ => None,
        }
    }

    pub fn speaks_for_no_run(&self) -> bool {
        self.is_unverified_local() || self.api_client().is_some()
    }

    pub fn is_model_facing(&self) -> bool {
        self.payload
            .get(CALLBACK_ORIGIN_KEY)
            .and_then(serde_json::Value::as_str)
            == Some(MODEL_FACING_ORIGIN)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CallbackResponse {
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reminders: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reminder_images: Vec<crate::read::ImageBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<RefusalClass>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalClass {
    RunNotServed,
    Superseded,
    OutOfScope,
    InvalidRequest,
    JobEnded,
    Transient,
    #[serde(other)]
    Other,
}

impl RefusalClass {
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
