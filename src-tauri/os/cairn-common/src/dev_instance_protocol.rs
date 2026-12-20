//! Public wire contract for an attached, runner-owned development instance launch.
//!
//! Lease authority stays inside the runner. In particular, none of these types
//! contain a `ResidencyFence` or permit clients to issue lease operations.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::executor_protocol::{
    CellOutcome, CellUnavailableReason, ResidencyFailureKind, ResidentProcessStream,
    StorageFailureKind, StorageFailureStage, StorageStopEvidence,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DevInstanceLaunchRequest {
    /// Stable identity of a project registered with the runner.
    pub project_id: String,
    /// Runner-resolvable logical branch, node URI, or immutable commit selector.
    /// When absent, the runner must prove a managed-workspace coordinate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<String>,
    /// Absolute path of the checkout the caller launched from. An implicit
    /// launch names "the commit this checkout is on", and only the caller knows
    /// which checkout that is — the runner cannot infer it from a connection.
    /// The runner proves the path belongs to the project before reading its
    /// refs, and falls back to the project's own checkout when it is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
    /// Terminal process key that initiated this launch, when the client runs
    /// inside a tracked terminal. This is relationship metadata, not authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_terminal_session_id: Option<String>,
    pub seed: String,
    /// Environment overrides the caller names for this launch. The runner starts
    /// the runtime with its own environment, not the caller's shell, so these
    /// are the only caller variables that reach the instance. The runner
    /// forwards them verbatim as runtime `--env KEY=VALUE` arguments; the
    /// runtime applies them last and is the authority that refuses the
    /// variables it owns for isolation (`scripts/dev-instance-env.ts`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl DevInstanceLaunchRequest {
    /// Check that every override can cross to the runtime exactly as named: a
    /// portable variable name (so `KEY=VALUE` splits back at the first `=`) and
    /// no NUL byte, which no process argument can carry.
    pub fn validate_env(&self) -> Result<(), String> {
        for (name, value) in &self.env {
            let mut chars = name.chars();
            let portable = chars
                .next()
                .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
                && chars.all(|rest| rest == '_' || rest.is_ascii_alphanumeric());
            if !portable {
                return Err(format!(
                    "env override '{name}' is not an environment variable name (letters, digits, and _; not starting with a digit)"
                ));
            }
            let upper = name.to_ascii_uppercase();
            if upper.split('_').any(|part| {
                matches!(
                    part,
                    "TOKEN" | "SECRET" | "PASSWORD" | "CREDENTIAL" | "AUTHORIZATION"
                )
            }) || upper.ends_with("_API_KEY")
                || upper.ends_with("_PRIVATE_KEY")
            {
                return Err(format!(
                    "env override '{name}' may carry a credential; configure credentials on the runtime host"
                ));
            }
            if value.contains('\0') {
                return Err(format!(
                    "env override '{name}' has a value containing a NUL byte"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "control", rename_all = "camelCase")]
pub enum DevInstanceLaunchControl {
    Terminate,
    ConnectionClosing,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DevInstanceReadiness {
    pub app_url: String,
    pub runner_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "event",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum DevInstanceLaunchEvent {
    Resolving,
    Resolved {
        selector: String,
        commit_id: String,
    },
    Acquiring,
    Acquired {
        executor: String,
    },
    Starting,
    Running,
    Output {
        sequence: u64,
        stream: ResidentProcessStream,
        data: Vec<u8>,
    },
    Ready {
        readiness: DevInstanceReadiness,
    },
    Exited {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        restartable: bool,
    },
    ExecutorLost {
        restartable: bool,
    },
    Releasing,
    Released,
    Failed {
        failure: DevInstanceLaunchFailure,
    },
}

/// Machine-readable launch failures at the public runner boundary.
///
/// Diagnostics remain human-readable context. Structured executor storage and
/// admission evidence is retained in the variants where the lower protocol
/// supplies it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum DevInstanceLaunchFailure {
    InvalidRequest {
        diagnostic: String,
    },
    InvalidProject {
        diagnostic: String,
    },
    ProjectNotFound {
        diagnostic: String,
    },
    InvalidSelector {
        diagnostic: String,
    },
    SelectorNotFound {
        diagnostic: String,
    },
    AmbiguousSelector {
        diagnostic: String,
    },
    WorkingCopyCoordinateUnproven {
        diagnostic: String,
    },
    /// The coordinate resolved, but the commit it names cannot host a dev
    /// instance: it is absent from the project's object database, or its tree
    /// does not carry the development runtime entrypoint.
    UnbuildableCoordinate {
        diagnostic: String,
    },
    ColocatedExecutorUnavailable {
        diagnostic: String,
    },
    AdmissionRefused {
        diagnostic: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<Box<CellUnavailableReason>>,
    },
    MaterializationPublication {
        diagnostic: String,
    },
    MaterializationStorage {
        diagnostic: String,
        stage: StorageFailureStage,
        storage_kind: StorageFailureKind,
        slot_retired: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        evidence: Option<Box<StorageStopEvidence>>,
    },
    MaterializationCleanup {
        diagnostic: String,
    },
    MaterializationPersistence {
        diagnostic: String,
    },
    ConflictingLaunch {
        diagnostic: String,
    },
    /// The instance home this launch names was created by another actor, and
    /// an agent's launch never uses a home its own job did not create. Refused
    /// before any lease, runner, database or file is touched.
    InstanceHomeRefused {
        diagnostic: String,
    },
    ProcessStart {
        diagnostic: String,
    },
    ProcessExit {
        diagnostic: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
    },
    LeaseUnavailable {
        diagnostic: String,
    },
    LeaseLost {
        diagnostic: String,
    },
    Cancelled {
        diagnostic: String,
    },
    ReleaseFailure {
        diagnostic: String,
    },
}

impl DevInstanceLaunchFailure {
    /// Translate a lower-level lifetime failure without leaking lease authority.
    /// Detailed cell outcomes take precedence over the coarse lifetime kind.
    pub fn from_residency_failure(
        kind: ResidencyFailureKind,
        diagnostic: String,
        cell_outcome: Option<CellOutcome>,
    ) -> Self {
        match cell_outcome {
            Some(CellOutcome::StorageFailure {
                stage,
                kind: storage_kind,
                diagnostic,
                slot_retired,
                evidence,
                ..
            }) => Self::MaterializationStorage {
                diagnostic,
                stage,
                storage_kind,
                slot_retired,
                evidence: evidence.map(Box::new),
            },
            Some(CellOutcome::Unavailable { reason, diagnostic }) => Self::AdmissionRefused {
                diagnostic,
                reason: Some(Box::new(reason)),
            },
            Some(CellOutcome::FailedAfterExecution { diagnostic, .. }) => {
                Self::MaterializationPublication { diagnostic }
            }
            Some(CellOutcome::Cancelled { .. }) => Self::Cancelled { diagnostic },
            Some(CellOutcome::Completed { exit_code, .. }) => Self::ProcessExit {
                diagnostic,
                exit_code,
            },
            None => match kind {
                ResidencyFailureKind::InvalidDeclaration => Self::InvalidRequest { diagnostic },
                ResidencyFailureKind::DevHomeRefused => Self::InstanceHomeRefused { diagnostic },
                ResidencyFailureKind::ConflictingDeclaration => {
                    Self::ConflictingLaunch { diagnostic }
                }
                ResidencyFailureKind::NotFound
                | ResidencyFailureKind::StaleEpoch
                | ResidencyFailureKind::InvalidState => Self::LeaseLost { diagnostic },
                ResidencyFailureKind::Unavailable => Self::LeaseUnavailable { diagnostic },
                ResidencyFailureKind::Admission
                | ResidencyFailureKind::DevSetupAdmissionRequired => Self::AdmissionRefused {
                    diagnostic,
                    reason: None,
                },
                ResidencyFailureKind::Process => Self::ProcessStart { diagnostic },
                ResidencyFailureKind::Cleanup => Self::MaterializationCleanup { diagnostic },
                ResidencyFailureKind::Persistence => {
                    Self::MaterializationPersistence { diagnostic }
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor_protocol::{AdmissionRejectionReason, CellExecutionMeta};

    #[test]
    fn wire_shape_is_camel_case_and_contains_no_lease_fence() {
        let request = serde_json::to_value(DevInstanceLaunchRequest {
            project_id: "p".into(),
            selector: None,
            checkout: None,
            executor: None,
            source_terminal_session_id: None,
            seed: "empty".into(),
            env: BTreeMap::new(),
        })
        .unwrap();
        assert_eq!(request, serde_json::json!({"projectId":"p","seed":"empty"}));

        let resolved = serde_json::to_value(DevInstanceLaunchEvent::Resolved {
            selector: "main".into(),
            commit_id: "abc".into(),
        })
        .unwrap();
        assert_eq!(
            resolved,
            serde_json::json!({"event":"resolved","selector":"main","commitId":"abc"})
        );
    }

    #[test]
    fn env_overrides_must_survive_the_argument_hop() {
        let with = |name: &str, value: &str| DevInstanceLaunchRequest {
            project_id: "p".into(),
            selector: None,
            checkout: None,
            executor: None,
            source_terminal_session_id: None,
            seed: "empty".into(),
            env: BTreeMap::from([(name.to_string(), value.to_string())]),
        };
        assert!(with("CAIRN_API_URL", "http://10.255.255.1:1")
            .validate_env()
            .is_ok());
        assert!(with("_PRIVATE2", "").validate_env().is_ok());
        assert!(with("VALUE_WITH_EQUALS", "a=b").validate_env().is_ok());
        for name in ["", "1ST", "A=B", "WITH SPACE", "--seed"] {
            assert!(
                with(name, "x").validate_env().is_err(),
                "'{name}' must be refused"
            );
        }
        assert!(with("OK", "nul\0byte").validate_env().is_err());
        for name in ["CAIRN_MCP_SECRET", "OPENAI_API_KEY", "operator_token"] {
            let refusal = with(name, "credential-value").validate_env().unwrap_err();
            assert!(refusal.contains(name));
            assert!(!refusal.contains("credential-value"));
        }
    }

    #[test]
    fn lifetime_cell_outcomes_preserve_typed_detail() {
        let storage = CellOutcome::StorageFailure {
            request_id: "r".into(),
            attempt_id: "a".into(),
            stage: StorageFailureStage::DeltaUpload,
            kind: StorageFailureKind::QuotaExceeded,
            diagnostic: "quota".into(),
            slot_retired: true,
            evidence: None,
        };
        assert_eq!(
            DevInstanceLaunchFailure::from_residency_failure(
                ResidencyFailureKind::Persistence,
                "outer".into(),
                Some(storage)
            ),
            DevInstanceLaunchFailure::MaterializationStorage {
                diagnostic: "quota".into(),
                stage: StorageFailureStage::DeltaUpload,
                storage_kind: StorageFailureKind::QuotaExceeded,
                slot_retired: true,
                evidence: None,
            }
        );

        let unavailable = CellOutcome::Unavailable {
            reason: CellUnavailableReason::AdmissionRejected {
                reason: AdmissionRejectionReason::Draining,
            },
            diagnostic: "draining".into(),
        };
        assert!(matches!(
            DevInstanceLaunchFailure::from_residency_failure(
                ResidencyFailureKind::Admission,
                "outer".into(),
                Some(unavailable)
            ),
            DevInstanceLaunchFailure::AdmissionRefused {
                reason: Some(reason),
                ..
            } if matches!(
                *reason,
                CellUnavailableReason::AdmissionRejected {
                    reason: AdmissionRejectionReason::Draining
                }
            )
        ));
    }

    #[test]
    fn completed_lifetime_outcome_maps_to_typed_process_exit() {
        let completed = CellOutcome::Completed {
            request_id: "r".into(),
            attempt_id: "a".into(),
            exit_code: Some(7),
            output: String::new(),
            timed_out: false,
            metadata: CellExecutionMeta {
                executor_protocol_version: None,
                commands_exited_at_unix_ms: None,
                warmth: None,
                load_context: None,
                executor_id: "e".into(),
                executor_device_id: "d".into(),
                executor_connection_generation: 1,
                cell_id: "c".into(),
                cell_epoch: 2,
                started_at_unix_ms: 3,
                finished_at_unix_ms: 4,
                duration_ms: None,
                peak_rss_bytes: None,
                peak_physical_footprint_bytes: None,
                peak_process: None,
                cpu: None,
                allocation: None,
                disk_delta_bytes: None,
                measurement_quality: None,
                environment_fingerprint: String::new(),
                verdict_platform: None,
                verdict_arch: None,
                toolchain_fingerprint: None,
                verdict_environment_hash: None,
                sandbox: None,
                containment: None,
                stop: None,
                cell_origin: None,
                test_phase: None,
                build_job_processes: None,
            },
            mutation_delta: None,
            sandbox_denials: vec![],
            tracked_modifications: None,
            node_scratch: None,
        };
        assert_eq!(
            DevInstanceLaunchFailure::from_residency_failure(
                ResidencyFailureKind::Process,
                "exit".into(),
                Some(completed)
            ),
            DevInstanceLaunchFailure::ProcessExit {
                diagnostic: "exit".into(),
                exit_code: Some(7)
            }
        );
    }
}
