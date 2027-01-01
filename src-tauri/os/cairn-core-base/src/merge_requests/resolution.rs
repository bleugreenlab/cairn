tokio::task_local! {
    static MERGE_RESPONSE_RUN: Option<String>;
}

pub fn merge_response_run() -> Option<String> {
    MERGE_RESPONSE_RUN.try_with(Clone::clone).ok().flatten()
}

pub async fn with_merge_response_run<T>(
    run: Option<String>,
    operation: impl std::future::Future<Output = T>,
) -> T {
    MERGE_RESPONSE_RUN.scope(run, operation).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrNodeResolution {
    Merge,
    Close,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrResolutionAttribution {
    pub actor_kind: &'static str,
    pub actor_identity: Option<String>,
    pub surface: &'static str,
}

impl PrResolutionAttribution {
    pub fn remote_client(
        appearance: &cairn_common::identity::AppearanceSnapshot,
    ) -> Result<Self, String> {
        use cairn_common::identity::{
            Address, AppearanceTransport, VerificationMethod, VerificationStatus,
        };
        let evidence = appearance.evidence();
        let Address::Device { enrollment_id } = &evidence.address else {
            return Err("The merge requester is not an enrolled remote client.".into());
        };
        if evidence.transport != AppearanceTransport::RemoteClient
            || evidence.verification.method() != VerificationMethod::EnrolledDeviceCredential
            || evidence.verification.status() != VerificationStatus::Verified
            || evidence.verification.subject() != Some(enrollment_id.as_str())
        {
            return Err("The merge requester is not an enrolled remote client.".into());
        }
        Ok(Self {
            actor_kind: "operator-remote",
            actor_identity: Some(
                serde_json::to_string(appearance).map_err(|error| error.to_string())?,
            ),
            surface: "remote-client",
        })
    }

    pub fn operator_ui() -> Self {
        Self {
            actor_kind: "operator-ui",
            actor_identity: None,
            surface: "operator-ui",
        }
    }
    pub fn agent(uri: String) -> Self {
        Self {
            actor_kind: "agent",
            actor_identity: Some(uri),
            surface: "agent-resource-write",
        }
    }
    pub fn internal(path: &'static str, identity: impl Into<String>) -> Self {
        Self {
            actor_kind: "internal",
            actor_identity: Some(identity.into()),
            surface: path,
        }
    }
    pub fn from_authority_decision(decision: &str, surface: &'static str) -> Option<Self> {
        let decision: serde_json::Value = serde_json::from_str(decision).ok()?;
        let actor_kind = match decision.get("legacyActorKind")?.as_str()? {
            "operator-ui" => "operator-ui",
            "operator-cli" => "operator-cli",
            "operator-remote" => "operator-remote",
            "agent" => "agent",
            "internal" => "internal",
            _ => return None,
        };
        Some(Self {
            actor_kind,
            actor_identity: decision
                .get("legacyActorIdentity")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string),
            surface,
        })
    }
    pub fn is_operator(&self) -> bool {
        match self.actor_kind {
            "operator-ui" => true,
            "operator-remote" => self
                .actor_identity
                .as_deref()
                .and_then(|appearance| {
                    serde_json::from_str::<cairn_common::identity::AppearanceSnapshot>(appearance)
                        .ok()
                })
                .is_some_and(|appearance| appearance.acts_as_desktop()),
            _ => false,
        }
    }
    pub fn github_observation() -> Self {
        Self {
            actor_kind: "unjournaled",
            actor_identity: None,
            surface: GITHUB_OBSERVATION_SURFACE,
        }
    }
}

const GITHUB_OBSERVATION_SURFACE: &str = "github-refresh-observation";

pub fn resolution_actor_label(
    actor_kind: Option<&str>,
    actor_identity: Option<&str>,
    surface: Option<&str>,
) -> String {
    match (actor_kind, actor_identity) {
        (Some("operator-ui"), _) => "operator (UI)".to_string(),
        (Some("operator-remote"), _) => "operator via an enrolled device".to_string(),
        (Some("operator-cli"), _) => "operator (CLI)".to_string(),
        (Some("unjournaled"), _) if surface == Some(GITHUB_OBSERVATION_SURFACE) => {
            "someone outside Cairn (observed on GitHub)".to_string()
        }
        (_, Some(identity)) => identity.to_string(),
        (Some("unjournaled"), _) | (None, _) => {
            "merge performed by an unjournaled path".to_string()
        }
        (Some(kind), _) => kind.to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubProse {
    pub title: String,
    pub body: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergePrecondition {
    PinBump,
}

impl std::str::FromStr for MergePrecondition {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pinBump" => Ok(Self::PinBump),
            other => Err(format!(
                "unknown merge precondition {other:?}; the only precondition is \"pinBump\""
            )),
        }
    }
}

pub fn parse_merge_precondition(
    precondition: Option<&serde_json::Value>,
    action: &str,
) -> Result<Option<MergePrecondition>, String> {
    let Some(value) = precondition else {
        return Ok(None);
    };
    if !matches!(action, "merge" | "merge_when_ready") {
        return Err(
            "payload.precondition is only accepted with action='merge' or 'merge_when_ready'"
                .to_string(),
        );
    }
    let Some(text) = value.as_str() else {
        return Err(format!(
            "payload.precondition must be the string \"pinBump\", not {value}"
        ));
    };
    text.parse()
        .map(Some)
        .map_err(|error| format!("payload.precondition: {error}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingRecovery {
    Recorded(String),
    NotLanded(String),
    Undetermined(String),
    Busy,
}

#[cfg(test)]
mod tests {
    use super::{parse_merge_precondition, MergePrecondition};
    use serde_json::json;

    #[test]
    fn merge_preconditions_apply_to_immediate_and_armed_merges_only() {
        let value = json!("pinBump");
        for action in ["merge", "merge_when_ready"] {
            assert!(matches!(
                parse_merge_precondition(Some(&value), action),
                Ok(Some(MergePrecondition::PinBump))
            ));
        }
        assert!(parse_merge_precondition(Some(&value), "cancel_merge").is_err());
        assert!(parse_merge_precondition(Some(&json!("unknown")), "merge_when_ready").is_err());
    }
}
