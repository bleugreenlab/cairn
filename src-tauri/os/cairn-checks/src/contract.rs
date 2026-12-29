use cairn_config::project_settings::{ChecksContract, ExecutionProjectPolicy};
use cairn_config::project_source::{ConfigRevision, CONFIG_REL_PATH};
use std::collections::HashMap;

#[derive(Debug)]
#[doc(hidden)]
pub enum CommitChecksContractError {
    Missing,
    NoChecks,
    Untrusted(std::path::PathBuf),
    Read(String),
    InvalidUtf8(String),
    Parse(String),
    BlockingTask(String),
}

impl CommitChecksContractError {
    #[doc(hidden)]
    pub fn manual_diagnostic(&self, commit: &str) -> String {
        match self {
            Self::Missing | Self::NoChecks => {
                format!("commit {commit} declares no configured checks")
            }
            Self::Untrusted(checkout) => cairn_config::library::untrusted_config_reason(
                checkout,
                &format!("The checks commit {commit} declares"),
            ),
            Self::Read(error) => {
                format!("failed to read {CONFIG_REL_PATH} at commit {commit}: {error}")
            }
            Self::InvalidUtf8(error) => {
                format!("{CONFIG_REL_PATH} at commit {commit} is not valid UTF-8: {error}")
            }
            Self::Parse(error) => {
                format!("{CONFIG_REL_PATH} at commit {commit} failed to parse: {error}")
            }
            Self::BlockingTask(error) => {
                format!("failed to load {CONFIG_REL_PATH} at commit {commit}: {error}")
            }
        }
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CommitChecksContract {
    #[doc(hidden)]
    pub contract: ChecksContract,
    #[doc(hidden)]
    pub governing_revision: ConfigRevision,
    #[doc(hidden)]
    pub workspace_policy: Option<ExecutionProjectPolicy>,
}

impl CommitChecksContract {
    #[doc(hidden)]
    pub fn workspace_check_config(
        &self,
    ) -> Option<cairn_common::executor_protocol::WorkspaceCheckConfig> {
        let ConfigRevision::WorkspaceCommit { project_id, sha } = &self.governing_revision else {
            return None;
        };
        let policy = self
            .workspace_policy
            .as_ref()
            .expect("Workspace contract seals preparation");
        Some(workspace_check_config(
            project_id,
            sha,
            policy,
            &self.contract.extra_inputs,
        ))
    }
}

pub fn workspace_check_config(
    project_id: &str,
    sha: &str,
    policy: &ExecutionProjectPolicy,
    extra_inputs: &HashMap<String, Vec<String>>,
) -> cairn_common::executor_protocol::WorkspaceCheckConfig {
    cairn_common::executor_protocol::WorkspaceCheckConfig {
        project_id: project_id.to_string(),
        sha: sha.to_string(),
        setup_commands: policy.setup_commands.clone(),
        populate: policy.populate.clone(),
        requires: policy.requires.clone(),
        runner_inputs: crate::check_identity::runner_inputs_json(extra_inputs),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub enum RevisionAuthority {
    Managed {
        branch: String,
        owner_job_id: Option<String>,
    },
    Exact {
        rev: String,
        kind: ExactRevisionKind,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub enum ExactRevisionKind {
    IntegrationBaseline,
    Commit,
    UnmanagedRef,
}

impl RevisionAuthority {
    pub fn rev(&self) -> &str {
        match self {
            Self::Managed { branch, .. } => branch,
            Self::Exact { rev, .. } => rev,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckCapture {
    pub authority: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authenticated_authority: Option<RevisionAuthority>,
    pub revision: String,
    pub head_before: Option<String>,
    pub head_after: String,
    pub git_tree: Option<String>,
    pub base_branch: Option<String>,
    pub base_commit: Option<String>,
    pub advanced: bool,
    pub attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declined_onto: Option<String>,
    pub provenance: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualCheckNoVerdict {
    pub kind: String,
    pub after_failures: Option<i64>,
    pub cause: String,
}

#[doc(hidden)]
pub const NO_VERDICT_SUPPRESSED: &str = "suppressed";
