//! The requirement: what a launch needs from its allotment.
//!
//! This is the seam a task rubric plugs into. Stage 1 ships one resolver,
//! [`TopOfAllotment`]; a rubric or an escalation adds another
//! [`RequirementResolver`] and a [`RequirementSource`] variant, and nothing
//! downstream (bands, constraints, supply, effort) changes shape.

use cairn_config::allotment::ExpandedAllotment;
use serde::{Deserialize, Serialize};

/// What decided a requirement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum RequirementSource {
    /// No judgment was made: the launch takes the top of what it may use.
    AllotmentTop,
    /// No selection was made: the job runs on the model it was pinned to.
    Pinned,
}

/// Every launch selects from the top band of its allotment; a requirement
/// says at what effort, and why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Requirement {
    /// The position on the chosen model's effort scale, when the requirement
    /// sets one; otherwise the launch runs at its provider's default.
    pub effort: Option<f64>,
    pub source: RequirementSource,
    /// One readable clause: what was asked for.
    pub note: String,
}

/// Turns a launch into a requirement.
pub trait RequirementResolver {
    fn requirement(&self, allotment: &ExpandedAllotment) -> Requirement;
}

/// Stage 1's resolver: every launch takes the top of its allotment.
pub struct TopOfAllotment;

impl RequirementResolver for TopOfAllotment {
    fn requirement(&self, allotment: &ExpandedAllotment) -> Requirement {
        let names: Vec<String> = allotment.entries.iter().map(ToString::to_string).collect();
        let top = allotment
            .top()
            .map(|band| band.id.clone())
            .unwrap_or_else(|| "top".to_string());
        Requirement {
            effort: None,
            source: RequirementSource::AllotmentTop,
            note: format!("{top} = top of [{}]", names.join(", ")),
        }
    }
}
