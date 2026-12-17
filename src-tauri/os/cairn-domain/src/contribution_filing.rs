use cairn_common::requests::ContributionAct;
use serde::{Deserialize, Serialize};

use crate::ContributionTarget;

pub const KIND: &str = "upstream_contribution";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionFiling {
    pub act: ContributionAct,
    pub project_id: String,
    pub execution_id: String,
    pub contribution: ContributionTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

impl ContributionFiling {
    pub fn head_ref(&self) -> String {
        format!("refs/heads/{}", self.contribution.head_ref)
    }
}

pub fn encode(filing: &ContributionFiling) -> Result<String, String> {
    serde_json::to_string(filing)
        .map_err(|error| format!("upstream_contribution filing is unencodable: {error}"))
}

pub fn decode(target: Option<&str>) -> Result<ContributionFiling, String> {
    let target = target.ok_or("upstream_contribution request has no frozen filing")?;
    let filing: ContributionFiling = serde_json::from_str(target)
        .map_err(|error| format!("upstream_contribution filing is unreadable: {error}"))?;
    if encode(&filing)? != target {
        return Err("upstream_contribution filing is not in canonical form".into());
    }
    Ok(filing)
}

pub fn coalescing_key(filing: &ContributionFiling) -> String {
    format!("{KIND}:{}:{}", filing.act.as_str(), filing.execution_id)
}
