use cairn_common::identity::display::PrincipalDisplay;
use cairn_common::identity::PrincipalRef;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SidebarActiveIssue {
    pub project_id: String,
    pub project_name: String,
    pub issue_number: i32,
    pub issue_title: String,
    #[serde(skip)]
    pub status_rank: i32,
}

use super::Label;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Issue {
    pub id: String,
    pub project_id: String,
    pub number: i32,
    pub title: String,
    pub description: String,
    pub status: IssueStatus,
    pub progress: IssueProgress,
    pub attention: IssueAttention,
    pub priority: i32,
    pub completed_at: Option<i64>,
    pub dismissed_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
    // WHY: issues filed before attribution have no author.
    #[serde(default)]
    pub author: Option<PrincipalRef>,
    #[serde(default)]
    pub author_display: Option<PrincipalDisplay>,
    pub backend_override: Option<String>,
    pub merged_at: Option<i64>,
    pub closed_at: Option<i64>,
    #[serde(default)]
    pub done_at: Option<i64>,
    #[serde(default)]
    pub done_artifact_uri: Option<String>,
    #[serde(default)]
    pub done_title: Option<String>,
    #[serde(default)]
    pub held_executions: Vec<crate::HeldExecution>,
    #[serde(default)]
    pub wont_start_executions: Vec<crate::HeldExecution>,
    #[serde(default)]
    pub parent_issue_id: Option<String>,
    #[serde(default)]
    pub parent_thread_id: Option<String>,
    #[serde(default)]
    pub labels: Vec<Label>,
}

// WHY: recompute_issue_status is the only writer; SQL that sets this column
// bypasses the derivation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IssueStatus {
    #[default]
    Backlog,
    Queued,
    Parked,
    Active,
    Waiting,
    Complete,
    Failed,
    Merged,
    Closed,
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IssueProgress {
    #[default]
    Backlog,
    Active,
    Complete,
    Failed,
    Merged,
    Closed,
    Done,
}

impl std::fmt::Display for IssueProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IssueProgress::Backlog => write!(f, "backlog"),
            IssueProgress::Active => write!(f, "active"),
            IssueProgress::Complete => write!(f, "complete"),
            IssueProgress::Failed => write!(f, "failed"),
            IssueProgress::Merged => write!(f, "merged"),
            IssueProgress::Closed => write!(f, "closed"),
            IssueProgress::Done => write!(f, "done"),
        }
    }
}

impl std::str::FromStr for IssueProgress {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "backlog" => Ok(IssueProgress::Backlog),
            "active" => Ok(IssueProgress::Active),
            "complete" => Ok(IssueProgress::Complete),
            "failed" => Ok(IssueProgress::Failed),
            "merged" => Ok(IssueProgress::Merged),
            "closed" => Ok(IssueProgress::Closed),
            "done" => Ok(IssueProgress::Done),
            _ => Err(format!("Unknown progress: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "snake_case")]
pub enum IssueAttention {
    #[default]
    None,
    NeedsInput,
    NeedsAuthorization,
    NeedsApproval,
    Idle,
}

impl IssueAttention {
    pub fn blocks_status_projection(&self) -> bool {
        !matches!(self, IssueAttention::None)
    }
}

impl std::fmt::Display for IssueAttention {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IssueAttention::None => write!(f, "none"),
            IssueAttention::NeedsInput => write!(f, "needs_input"),
            IssueAttention::NeedsAuthorization => write!(f, "needs_authorization"),
            IssueAttention::NeedsApproval => write!(f, "needs_approval"),
            IssueAttention::Idle => write!(f, "idle"),
        }
    }
}

impl std::str::FromStr for IssueAttention {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "none" => Ok(IssueAttention::None),
            "needs_input" => Ok(IssueAttention::NeedsInput),
            "needs_authorization" => Ok(IssueAttention::NeedsAuthorization),
            "needs_approval" => Ok(IssueAttention::NeedsApproval),
            "idle" => Ok(IssueAttention::Idle),
            _ => Err(format!("Unknown attention: {}", s)),
        }
    }
}

impl IssueStatus {
    pub const ALL: [Self; 10] = [
        Self::Backlog,
        Self::Queued,
        Self::Parked,
        Self::Active,
        Self::Waiting,
        Self::Complete,
        Self::Failed,
        Self::Merged,
        Self::Done,
        Self::Closed,
    ];

    pub fn is_finished(&self) -> bool {
        matches!(self, Self::Merged | Self::Closed | Self::Done)
    }

    // WHY: cairn-core's settled set (dependencies, criteria) is Merged, Closed and Done
    // only; Failed is terminal here so a watcher stops waiting. Keep the sets apart.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            IssueStatus::Merged | IssueStatus::Closed | IssueStatus::Done | IssueStatus::Failed
        )
    }
}

impl std::fmt::Display for IssueStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IssueStatus::Backlog => write!(f, "backlog"),
            IssueStatus::Queued => write!(f, "queued"),
            IssueStatus::Parked => write!(f, "parked"),
            IssueStatus::Active => write!(f, "active"),
            IssueStatus::Waiting => write!(f, "waiting"),
            IssueStatus::Complete => write!(f, "complete"),
            IssueStatus::Failed => write!(f, "failed"),
            IssueStatus::Merged => write!(f, "merged"),
            IssueStatus::Closed => write!(f, "closed"),
            IssueStatus::Done => write!(f, "done"),
        }
    }
}

impl std::str::FromStr for IssueStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "backlog" => Ok(IssueStatus::Backlog),
            "queued" => Ok(IssueStatus::Queued),
            "parked" => Ok(IssueStatus::Parked),
            "active" => Ok(IssueStatus::Active),
            "waiting" => Ok(IssueStatus::Waiting),
            "complete" => Ok(IssueStatus::Complete),
            "failed" => Ok(IssueStatus::Failed),
            "merged" => Ok(IssueStatus::Merged),
            "closed" => Ok(IssueStatus::Closed),
            "done" => Ok(IssueStatus::Done),
            _ => Err(format!("Unknown status: {}", s)),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateIssue {
    pub project_id: String,
    pub title: String,
    pub description: Option<String>,
    #[serde(alias = "model")]
    pub backend_override: Option<String>,
    #[serde(default)]
    pub label_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateIssue {
    pub id: String,
    pub title: Option<String>,
    pub description: Option<String>,
    #[serde(alias = "model")]
    pub backend_override: Option<Option<String>>,
    #[serde(default)]
    pub label_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Comment {
    pub id: String,
    pub issue_id: String,
    pub content: String,
    pub source: CommentSource,
    pub created_at: i64,
    pub seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum CommentSource {
    User,
    Agent,
}

impl std::fmt::Display for CommentSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CommentSource::User => write!(f, "user"),
            CommentSource::Agent => write!(f, "agent"),
        }
    }
}

impl std::str::FromStr for CommentSource {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "user" => Ok(CommentSource::User),
            "agent" => Ok(CommentSource::Agent),
            _ => Err(format!("Unknown comment source: {}", s)),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateComment {
    pub issue_id: String,
    pub content: String,
    pub source: CommentSource,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn issue_status_all_is_exhaustive_and_round_trips() {
        for (position, status) in IssueStatus::ALL.iter().enumerate() {
            let index = match status {
                IssueStatus::Backlog => 0,
                IssueStatus::Queued => 1,
                IssueStatus::Parked => 2,
                IssueStatus::Active => 3,
                IssueStatus::Waiting => 4,
                IssueStatus::Complete => 5,
                IssueStatus::Failed => 6,
                IssueStatus::Merged => 7,
                IssueStatus::Done => 8,
                IssueStatus::Closed => 9,
            };
            assert_eq!(index, position);
            assert_eq!(&status.to_string().parse::<IssueStatus>().unwrap(), status);
        }
    }

    #[test]
    fn issue_progress_display_fromstr_round_trip() {
        let variants = [
            IssueProgress::Backlog,
            IssueProgress::Active,
            IssueProgress::Complete,
            IssueProgress::Failed,
            IssueProgress::Merged,
            IssueProgress::Closed,
            IssueProgress::Done,
        ];
        for v in &variants {
            let s = v.to_string();
            let parsed: IssueProgress = s.parse().unwrap();
            assert_eq!(&parsed, v, "round-trip failed for {s}");
        }
    }

    #[test]
    fn issue_attention_display_fromstr_round_trip() {
        let variants = [
            IssueAttention::None,
            IssueAttention::NeedsInput,
            IssueAttention::NeedsAuthorization,
            IssueAttention::NeedsApproval,
            IssueAttention::Idle,
        ];
        for v in &variants {
            let s = v.to_string();
            let parsed: IssueAttention = s.parse().unwrap();
            assert_eq!(&parsed, v, "round-trip failed for {s}");
        }
    }
}
