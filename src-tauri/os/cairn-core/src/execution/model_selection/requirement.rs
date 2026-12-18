use cairn_config::allotment::ExpandedAllotment;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum RequirementSource {
    AllotmentTop,
    Pinned,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Requirement {
    pub effort: Option<f64>,
    pub source: RequirementSource,
    pub note: String,
}

pub trait RequirementResolver {
    fn requirement(&self, allotment: &ExpandedAllotment) -> Requirement;
}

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
