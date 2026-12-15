//! Attribution and actions shared at the pull-request resolution boundary.

use crate::orchestrator::Orchestrator;

tokio::task_local! {
    /// The authenticated run whose PR action is resolving an issue, so the
    /// resolution's cascade keeps that caller alive to receive its answer.
    static MERGE_RESPONSE_RUN: Option<String>;
}

/// The run a resolution in progress must preserve: set only inside
/// [`preserve_merge_response`].
pub fn merge_response_run() -> Option<String> {
    MERGE_RESPONSE_RUN.try_with(Clone::clone).ok().flatten()
}

struct MergeResponseGuard<'a> {
    orch: &'a Orchestrator,
    run: Option<&'a str>,
}

impl Drop for MergeResponseGuard<'_> {
    fn drop(&mut self) {
        if let Some(run) = self.run {
            let mut responses = self.orch.resolution_responses().lock().unwrap();
            // A resolved caller remains protected until its provider handoff or EOF.
            if responses.get(run) == Some(&None) {
                responses.remove(run);
            }
        }
    }
}

/// Run `operation` with `response_run_id` registered as the caller whose
/// response transport a resolution must not tear down.
pub async fn preserve_merge_response<T>(
    orch: &Orchestrator,
    response_run_id: Option<&str>,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let _guard = MergeResponseGuard {
        orch,
        run: response_run_id,
    };
    if let Some(run) = response_run_id {
        orch.resolution_responses()
            .lock()
            .unwrap()
            .entry(run.to_owned())
            .or_insert(None);
    }
    MERGE_RESPONSE_RUN
        .scope(response_run_id.map(str::to_owned), operation)
        .await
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
    /// A merge or close Cairn did not perform, seen on GitHub by a refresh.
    /// Nobody inside Cairn acted, so there is no principal to name.
    pub fn github_observation() -> Self {
        Self {
            actor_kind: "unjournaled",
            actor_identity: None,
            surface: GITHUB_OBSERVATION_SURFACE,
        }
    }
}

/// The surface a refresh journals when it observes a resolution Cairn did not
/// perform.
const GITHUB_OBSERVATION_SURFACE: &str = "github-refresh-observation";

/// Who a journaled resolution names, as the PR artifact and the issue summary
/// both render it.
pub fn resolution_actor_label(
    actor_kind: Option<&str>,
    actor_identity: Option<&str>,
    surface: Option<&str>,
) -> String {
    match (actor_kind, actor_identity) {
        (Some("operator-ui"), _) => "operator (UI)".to_string(),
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

/// A pull request's title and body as one GitHub fetch saw them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubProse {
    pub title: String,
    pub body: Option<String>,
}

/// A gate a caller asks the merge to prove before landing. A precondition only
/// ever adds a refusal; it never relaxes another gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergePrecondition {
    /// The change is exactly an upstream tool-pin bump the base revision's
    /// `pinBumps` config describes, verified at the head being landed.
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

/// Read `payload.precondition` for a PR action. Absent is `None`; anything
/// present must be exactly the string `"pinBump"` on a merge, because a
/// misspelled or mistyped precondition that was silently ignored would land
/// the merge without the gate its caller asked for.
pub fn parse_merge_precondition(
    precondition: Option<&serde_json::Value>,
    action: &str,
) -> Result<Option<MergePrecondition>, String> {
    let Some(value) = precondition else {
        return Ok(None);
    };
    if action != "merge" {
        return Err("payload.precondition is only accepted with action='merge'".to_string());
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

/// How one recovery ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingRecovery {
    /// The landing is on the target and now recorded as this commit.
    Recorded(String),
    /// The publication did not happen and now cannot.
    NotLanded(String),
    /// Nothing conclusive yet; left for the next pass.
    Undetermined(String),
    /// Another call in this process is driving the attempt.
    Busy,
}
