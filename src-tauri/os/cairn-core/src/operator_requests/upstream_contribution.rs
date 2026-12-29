use cairn_common::requests::{ContributionAct, ReplyTarget};
use serde::Deserialize;

use crate::models::contribution_filing as stored;
use crate::models::ContributionTarget;

pub use crate::models::contribution_filing::KIND;

pub const ACTOR: &str = "github.contribution";

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Filing {
    pub act: ContributionAct,
    pub project_id: String,
    pub execution_id: String,
    pub contribution: ContributionTarget,
    pub branch: Option<String>,
    pub reply: Option<ReplyTarget>,
}

impl Filing {
    pub fn head_ref(&self) -> String {
        format!("refs/heads/{}", self.contribution.head_ref)
    }

    fn stored(&self) -> stored::ContributionFiling {
        stored::ContributionFiling {
            act: self.act,
            project_id: self.project_id.clone(),
            execution_id: self.execution_id.clone(),
            contribution: Some(self.contribution.clone()),
            branch: self.branch.clone(),
            reply: self.reply.clone(),
            open: None,
        }
    }
}

#[doc(hidden)]
pub fn encode(filing: &Filing) -> Result<String, String> {
    stored::encode(&filing.stored())
}

pub fn decode_any(target: Option<&str>) -> Result<stored::ContributionFiling, String> {
    stored::decode(target)
}

#[doc(hidden)]
pub fn decode(target: Option<&str>) -> Result<Filing, String> {
    let filing = stored::decode(target)?;
    match (filing.act, filing.contribution) {
        (
            ContributionAct::Adopt | ContributionAct::Update | ContributionAct::Comment,
            Some(contribution),
        ) => Ok(Filing {
            act: filing.act,
            project_id: filing.project_id,
            execution_id: filing.execution_id,
            contribution,
            branch: filing.branch,
            reply: filing.reply,
        }),
        _ => Err("this upstream_contribution filing names no pull request".into()),
    }
}

#[cfg(test)]
pub(crate) fn coalescing_key(filing: &Filing) -> String {
    stored::coalescing_key(&filing.stored())
}

pub(crate) const DRAFT_KEYS: [&str; 3] = ["title", "body", "inReplyTo"];

pub(crate) fn lift_filing(filing: &mut serde_json::Value) -> Result<(), String> {
    let Some(object) = filing.as_object_mut() else {
        return Ok(());
    };
    if object.get("kind").and_then(serde_json::Value::as_str) != Some(KIND) {
        return Ok(());
    }
    let mut draft = serde_json::Map::new();
    for key in DRAFT_KEYS {
        if let Some(value) = object.remove(key) {
            draft.insert(key.to_string(), value);
        }
    }
    if !draft.is_empty() {
        if object.contains_key("draft") {
            return Err(
                "name title, body and inReplyTo at the top level, not under `draft`".into(),
            );
        }
        object.insert("draft".into(), serde_json::Value::Object(draft));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FieldInput {
    pub name: String,
    pub text: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn filing(act: ContributionAct) -> Filing {
        Filing {
            act,
            project_id: "p".into(),
            execution_id: "e".into(),
            contribution: ContributionTarget {
                contribution_id: "c".into(),
                upstream_full_name: "jundot/omlx".into(),
                pr_number: 5780,
                head_repository: "bleugreen/omlx".into(),
                head_ref: "perf/x".into(),
                base_ref: "main".into(),
            },
            branch: (act == ContributionAct::Update).then(|| "agent/x".into()),
            reply: None,
        }
    }

    #[test]
    fn flat_draft_keys_lift_only_on_a_contribution_filing() {
        let mut filing = json!({"kind": "upstream_contribution", "act": "comment",
            "inReplyTo": "u", "body": "b", "rationale": "r"});
        lift_filing(&mut filing).unwrap();
        assert_eq!(filing["draft"], json!({"inReplyTo": "u", "body": "b"}));
        assert!(filing.get("body").is_none());
        let mut other = json!({"kind": "rebuild", "title": "t", "rationale": "r"});
        lift_filing(&mut other).unwrap();
        assert_eq!(other["title"], "t");
        let mut both = json!({"kind": "upstream_contribution", "title": "t", "draft": {}});
        assert!(lift_filing(&mut both).is_err());
    }

    #[test]
    fn a_filing_round_trips_only_in_its_canonical_form() {
        let encoded = encode(&filing(ContributionAct::Update)).unwrap();
        assert_eq!(
            decode(Some(&encoded)).unwrap(),
            filing(ContributionAct::Update)
        );
        assert!(decode(Some(&format!(" {encoded}"))).is_err());
        assert!(decode(None).is_err());
        assert_ne!(
            coalescing_key(&filing(ContributionAct::Adopt)),
            coalescing_key(&filing(ContributionAct::Update))
        );
    }
}
