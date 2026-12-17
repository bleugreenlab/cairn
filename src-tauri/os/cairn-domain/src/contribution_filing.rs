//! The frozen target of an `upstream_contribution` request: one shared
//! contract for core, which builds and acts on it, and the request store,
//! which admits it.

use cairn_common::requests::ContributionAct;
use serde::{Deserialize, Serialize};

use crate::ContributionTarget;

/// The request kind a filing is the target of.
pub const KIND: &str = "upstream_contribution";

/// What a request is about, frozen at filing as its stored target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionFiling {
    pub act: ContributionAct,
    pub project_id: String,
    /// The round: the execution an `adopt` starts, or whose head an `update`
    /// pushes.
    pub execution_id: String,
    pub contribution: ContributionTarget,
    /// `update` only: the job's bookmark whose head is pushed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

impl ContributionFiling {
    /// The PR's head branch on origin as a full ref.
    pub fn head_ref(&self) -> String {
        format!("refs/heads/{}", self.contribution.head_ref)
    }
}

/// The one stored encoding of a filing: the store, the digest's `target` and
/// the coalescing key all name the same bytes.
pub fn encode(filing: &ContributionFiling) -> Result<String, String> {
    serde_json::to_string(filing)
        .map_err(|error| format!("upstream_contribution filing is unencodable: {error}"))
}

/// A stored filing, read only when it is complete and in its canonical form.
pub fn decode(target: Option<&str>) -> Result<ContributionFiling, String> {
    let target = target.ok_or("upstream_contribution request has no frozen filing")?;
    let filing: ContributionFiling = serde_json::from_str(target)
        .map_err(|error| format!("upstream_contribution filing is unreadable: {error}"))?;
    if encode(&filing)? != target {
        return Err("upstream_contribution filing is not in canonical form".into());
    }
    Ok(filing)
}

/// One open card per act and round: a second `update` from the same round
/// joins the first.
pub fn coalescing_key(filing: &ContributionFiling) -> String {
    format!("{KIND}:{}:{}", filing.act.as_str(), filing.execution_id)
}
