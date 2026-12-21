use cairn_common::requests::{ContributionAct, ReplyTarget};
use serde::{Deserialize, Serialize};

use crate::ContributionTarget;

pub const KIND: &str = "upstream_contribution";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionFiling {
    pub act: ContributionAct,
    pub project_id: String,
    pub execution_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<ContributionTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open: Option<OpenTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<ReplyTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenTarget {
    pub job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    pub upstream_full_name: String,
    pub base_ref: String,
    pub cut_upstream_tip: String,
    pub origin_repository: String,
    pub head_branch: String,
    pub sources: Vec<OpenSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenSource {
    pub fork_commit: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
}

impl ContributionFiling {
    fn shaped(&self) -> bool {
        if (self.act == ContributionAct::Comment) != self.reply.is_some() {
            return false;
        }
        match self.act {
            ContributionAct::Adopt => {
                self.contribution.is_some() && self.open.is_none() && self.branch.is_none()
            }
            ContributionAct::Update => {
                self.contribution.is_some() && self.open.is_none() && self.branch.is_some()
            }
            ContributionAct::Open => {
                self.contribution.is_none() && self.open.is_some() && self.branch.is_some()
            }
            ContributionAct::Comment => {
                self.contribution.is_some() && self.open.is_none() && self.branch.is_none()
            }
        }
    }
}

pub fn encode(filing: &ContributionFiling) -> Result<String, String> {
    if !filing.shaped() {
        return Err(format!(
            "an upstream_contribution `{}` filing does not carry what its act needs",
            filing.act.as_str()
        ));
    }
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
    match &filing.reply {
        Some(reply) => format!(
            "{KIND}:{}:{}:{}",
            filing.act.as_str(),
            filing.execution_id,
            reply.key()
        ),
        None => format!("{KIND}:{}:{}", filing.act.as_str(), filing.execution_id),
    }
}

pub fn target_identity(filing: &ContributionFiling) -> String {
    match &filing.contribution {
        Some(contribution) => contribution.contribution_id.clone(),
        None => format!("open:{}", filing.execution_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> ContributionTarget {
        ContributionTarget {
            contribution_id: "c".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
        }
    }

    fn open() -> OpenTarget {
        OpenTarget {
            job_id: "j".into(),
            issue_id: Some("i".into()),
            upstream_full_name: "jundot/omlx".into(),
            base_ref: "main".into(),
            cut_upstream_tip: "a".repeat(40),
            origin_repository: "bleugreen/omlx".into(),
            head_branch: "cairn/12-prefill".into(),
            sources: vec![OpenSource {
                fork_commit: "b".repeat(40),
                issue_id: Some("s".into()),
            }],
        }
    }

    fn filing(act: ContributionAct) -> ContributionFiling {
        ContributionFiling {
            act,
            project_id: "p".into(),
            execution_id: "e".into(),
            contribution: None,
            branch: None,
            open: None,
            reply: None,
        }
    }

    #[test]
    fn a_comment_names_its_reply_and_coalesces_per_comment() {
        use cairn_common::requests::ReplyKind;
        let reply = |id| ReplyTarget {
            kind: ReplyKind::ReviewComment,
            id,
        };
        let comment = ContributionFiling {
            contribution: Some(target()),
            reply: Some(reply(7)),
            ..filing(ContributionAct::Comment)
        };
        let encoded = encode(&comment).unwrap();
        assert_eq!(decode(Some(&encoded)).unwrap(), comment);
        assert_eq!(
            coalescing_key(&comment),
            "upstream_contribution:comment:e:review_comment:7"
        );
        let other = ContributionFiling {
            reply: Some(reply(8)),
            ..comment.clone()
        };
        assert_ne!(coalescing_key(&comment), coalescing_key(&other));
        let unaddressed = ContributionFiling {
            reply: None,
            ..comment.clone()
        };
        assert!(encode(&unaddressed).is_err());
        let update_with_reply = ContributionFiling {
            act: ContributionAct::Update,
            branch: Some("agent/x".into()),
            ..comment
        };
        assert!(encode(&update_with_reply).is_err());
    }

    #[test]
    fn an_update_filing_keeps_its_bytes() {
        let update = ContributionFiling {
            contribution: Some(target()),
            branch: Some("agent/x".into()),
            ..filing(ContributionAct::Update)
        };
        assert_eq!(
            encode(&update).unwrap(),
            r#"{"act":"update","projectId":"p","executionId":"e","contribution":{"contributionId":"c","upstreamFullName":"jundot/omlx","prNumber":5780,"headRepository":"bleugreen/omlx","headRef":"perf/x","baseRef":"main"},"branch":"agent/x"}"#
        );
        assert_eq!(target_identity(&update), "c");
    }

    #[test]
    fn act_and_shape_agree() {
        let open_filing = ContributionFiling {
            branch: Some("agent/x".into()),
            open: Some(open()),
            ..filing(ContributionAct::Open)
        };
        let encoded = encode(&open_filing).unwrap();
        assert_eq!(decode(Some(&encoded)).unwrap(), open_filing);
        assert_eq!(target_identity(&open_filing), "open:e");
        assert_eq!(coalescing_key(&open_filing), "upstream_contribution:open:e");

        let mut mixed = open_filing.clone();
        mixed.contribution = Some(target());
        assert!(encode(&mixed).is_err());
        let forged = encoded.replace("\"act\":\"open\"", "\"act\":\"update\"");
        assert!(decode(Some(&forged)).is_err());
        let adopt_with_open = ContributionFiling {
            contribution: Some(target()),
            open: Some(open()),
            ..filing(ContributionAct::Adopt)
        };
        assert!(encode(&adopt_with_open).is_err());
    }
}
