use cairn_common::executor_protocol::StartStep;
use cairn_core::internal::orchestrator::inference_records::{
    GenerationRow, VerificationRow, STARTING, VERIFIED,
};
use cairn_inference::control::Phase;
use serde::Serialize;

use super::RunRow;
use crate::inference_generate as generate;
use crate::inference_overview::DownloadProgress;
use cairn_core::internal::fleet::models::requests::{Request, RequestState, Wait};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RunStage {
    Choosing,
    Question,
    #[serde(rename_all = "camelCase")]
    Confirm {
        job_id: String,
    },
    Downloading {
        bytes: Option<u64>,
        total: Option<u64>,
    },
    Loading,
    Checking,
    Ready,
    Cancelled,
    #[serde(rename_all = "camelCase")]
    Failed {
        reason: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        engine_error: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        retrying: Option<Retrying>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Retrying {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
}

impl RunStage {
    pub fn failed(reason: impl Into<String>) -> Self {
        Self::Failed {
            reason: reason.into(),
            engine_error: None,
            retrying: None,
        }
    }
}

fn last_line(text: Option<&str>) -> Option<String> {
    text?
        .lines()
        .map(str::trim)
        .rfind(|line| !line.is_empty())
        .map(str::to_string)
}

fn failure_of(text: &str) -> RunStage {
    let reason = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or(text)
        .to_string();
    let engine_error = last_line(Some(text)).filter(|last| *last != reason);
    RunStage::Failed {
        reason,
        engine_error,
        retrying: None,
    }
}

fn attempt_failed(stage: &str) -> String {
    match stage {
        "health" => "It failed its health check".to_string(),
        "benchmark" => "It failed its benchmark".to_string(),
        _ => "It failed while loading".to_string(),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunLinks {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issue: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub question: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirm: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunView {
    pub id: i64,
    pub model: String,
    pub pool: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub requested_by: String,
    pub stage: RunStage,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub links: RunLinks,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Pending {
    pub id: String,
    pub segment: String,
}

#[derive(Debug, Clone, Default)]
pub struct Facts {
    pub generation: Option<GenerationRow>,
    pub pending: Vec<Pending>,
    pub verification: Option<VerificationRow>,
    pub request: Option<(Request, Option<Wait>)>,
    pub phase: Option<Phase>,
    pub step: Option<StartStep>,
    pub download: Option<DownloadProgress>,
    pub draft_engine: Option<String>,
    pub now: i64,
}

pub(super) fn why_ended(generation: &GenerationRow) -> String {
    let why = generation
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("why").or_else(|| outcome.get("reason")))
        .and_then(serde_json::Value::as_str);
    match why {
        Some(why) => format!(
            "generation {} ended {}: {why}",
            generation.id, generation.state
        ),
        None => format!("generation {} ended {}", generation.id, generation.state),
    }
}

fn starting(facts: &Facts) -> (RunStage, bool) {
    let fetching = matches!(facts.phase, Some(Phase::Starting { .. }))
        && facts.step == Some(StartStep::Weights);
    if !fetching {
        return (RunStage::Loading, false);
    }
    (
        RunStage::Downloading {
            bytes: facts.download.map(|download| download.bytes),
            total: facts.download.and_then(|download| download.total),
        },
        true,
    )
}

#[doc(hidden)]
pub const FETCHING: &str = "its deployment is fetching its weights";

pub(super) fn awaiting_confirmation(
    generation: &GenerationRow,
    verification: &VerificationRow,
) -> bool {
    generation.profile_artifact_id.is_some()
        && generation.profile_confirmed_at.is_none()
        && generation.profile_revision == Some(generation.draft_revision)
        && generation.profile_verification_id.as_deref() == Some(verification.id.as_str())
}

#[doc(hidden)]
pub fn project(run: &RunRow, facts: &Facts) -> (RunStage, Option<String>) {
    match run.outcome.as_deref() {
        Some("ready") => return (RunStage::Ready, None),
        Some("cancelled") => return (RunStage::Cancelled, None),
        Some(_) => {
            return (
                failure_of(run.reason.as_deref().unwrap_or("it ended")),
                None,
            )
        }
        None => {}
    }
    let healthy = matches!(facts.phase, Some(Phase::Healthy { .. }));
    if let Some((request, wait)) = &facts.request {
        return match &request.state {
            RequestState::Ready { .. } if healthy => (RunStage::Ready, None),
            RequestState::Ready { .. } => {
                let (stage, fetching) = starting(facts);
                let detail = if fetching {
                    Some(FETCHING.to_string())
                } else {
                    facts
                        .phase
                        .as_ref()
                        .map(|phase| format!("its deployment is {}", phase.label()))
                };
                (stage, detail)
            }
            RequestState::Failed { reason, .. } => (failure_of(reason), None),
            RequestState::Cancelled { .. } => (RunStage::Cancelled, None),
            RequestState::Waiting => {
                let (stage, fetching) = starting(facts);
                let detail = match (wait, fetching) {
                    (Some(wait), true) => format!("{FETCHING} ({})", wait.describe(facts.now)),
                    (None, true) => FETCHING.to_string(),
                    (Some(wait), false) => wait.describe(facts.now),
                    (None, false) => "waiting for placement's next pass".to_string(),
                };
                (stage, Some(detail))
            }
        };
    }
    let Some(generation) = &facts.generation else {
        return (RunStage::Choosing, None);
    };
    if generation.state == STARTING {
        return (
            RunStage::Choosing,
            Some("its generation's agent is starting".to_string()),
        );
    }
    if generation.state == generate::CANCELLED {
        return (RunStage::Cancelled, None);
    }
    if !generation.is_open() && generation.state != VERIFIED {
        return (
            RunStage::Failed {
                reason: why_ended(generation),
                engine_error: facts
                    .verification
                    .as_ref()
                    .filter(|verification| verification.outcome == "failed")
                    .and_then(|verification| last_line(verification.reason.as_deref())),
                retrying: None,
            },
            None,
        );
    }
    if let Some(verification) = &facts.verification {
        match verification.outcome.as_str() {
            "running" => {
                return match verification.stage.as_str() {
                    "health" | "benchmark" => (
                        RunStage::Checking,
                        Some(format!(
                            "verification {} is at {}",
                            verification.id, verification.stage
                        )),
                    ),
                    _ => {
                        let (stage, fetching) = starting(facts);
                        let detail = match &facts.phase {
                            _ if fetching => FETCHING.to_string(),
                            Some(phase) => format!("its deployment is {}", phase.label()),
                            None => "waiting for placement to start it".to_string(),
                        };
                        (stage, Some(detail))
                    }
                }
            }
            "passed" if generation.is_open() => {
                return match awaiting_confirmation(generation, verification) {
                    true => (
                        RunStage::Confirm {
                            job_id: generation.job_id.clone(),
                        },
                        Some("its profile waits for you to confirm".to_string()),
                    ),
                    false => (
                        RunStage::Checking,
                        Some(
                            "verified; its agent is writing the profile for you to confirm"
                                .to_string(),
                        ),
                    ),
                }
            }
            _ => {}
        }
    }
    if generation.state == VERIFIED {
        return (
            RunStage::Loading,
            Some("verified; its ordinary load is being requested".to_string()),
        );
    }
    if !facts.pending.is_empty() {
        return (RunStage::Question, None);
    }
    if let Some(verification) = facts
        .verification
        .as_ref()
        .filter(|verification| verification.outcome == "failed" && generation.is_open())
    {
        let newer_draft = generation
            .draft_written_at
            .is_some_and(|at| at > verification.started_at);
        let reason = if verification.infrastructure_failure() {
            format!(
                "{} for a reason outside the profile, so the same draft is verified again",
                attempt_failed(&verification.stage)
            )
        } else {
            attempt_failed(&verification.stage)
        };
        return (
            RunStage::Failed {
                reason,
                engine_error: last_line(verification.reason.as_deref()),
                retrying: Some(Retrying {
                    engine: facts.draft_engine.clone().filter(|_| newer_draft),
                }),
            },
            None,
        );
    }
    (RunStage::Choosing, None)
}
