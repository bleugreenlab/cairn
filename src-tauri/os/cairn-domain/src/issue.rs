//! Issue and comment types.

use cairn_common::identity::display::PrincipalDisplay;
use cairn_common::identity::PrincipalRef;
use serde::{Deserialize, Serialize};

/// Bounded issue projection shared by the desktop tray and sidebar-equivalent views.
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

/// Issue with lifecycle status derived from executions + resolution timestamps.
///
/// Status is stored for query efficiency but recomputed deterministically:
/// - If `merged_at` is set → Merged
/// - If `closed_at` is set → Closed
/// - If `done_at` is set → Done
/// - Else derived from execution states (Backlog, Active, Complete, Failed)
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
    /// Principal that created this issue. Historical issues predate attribution.
    #[serde(default)]
    pub author: Option<PrincipalRef>,
    /// How `author` reads to a person, resolved server-side against alias
    /// registries only the backend can see. `None` means this projection was
    /// never resolved (or there is no author to resolve), and a surface falls
    /// back to spelling the raw ref — it never maps an alias itself.
    #[serde(default)]
    pub author_display: Option<PrincipalDisplay>,
    pub backend_override: Option<String>,
    /// Timestamp when the issue's PR was merged (resolution)
    pub merged_at: Option<i64>,
    /// Timestamp when the issue was closed (resolution)
    pub closed_at: Option<i64>,
    /// Timestamp when the issue resolved `done`: its work succeeded without
    /// landing code (a confirmed report, or an owner's manual resolution).
    #[serde(default)]
    pub done_at: Option<i64>,
    /// The canonical node URI of the confirmed terminal artifact a `done`
    /// resolution recorded, when there was one.
    #[serde(default)]
    pub done_artifact_uri: Option<String>,
    /// That artifact's title, falling back to its name.
    #[serde(default)]
    pub done_title: Option<String>,
    /// This issue's executions that are filed with `after:` gates, not yet
    /// released, and still able to start, each with its rendered gate census. A held execution has no
    /// jobs and its issue derives Backlog, so without this an issue waiting on
    /// a gate that never comes true would look like an issue nobody started.
    #[serde(default)]
    pub held_executions: Vec<crate::HeldExecution>,
    /// This issue's gated, unreleased executions that can never start —
    /// superseded, or on an issue already merged or closed. Listed apart from
    /// `held_executions` so a dead execution never reads as one still waiting.
    #[serde(default)]
    pub wont_start_executions: Vec<crate::HeldExecution>,
    /// Parent issue this issue branches from and wakes on attention.
    #[serde(default)]
    pub parent_issue_id: Option<String>,
    /// Parent thread this issue was filed under. The two parent edges are
    /// mutually exclusive at creation, and this one carries only attention
    /// routing — a thread owns no branch, so a child of a thread derives its
    /// branches as if it had no parent.
    #[serde(default)]
    pub parent_thread_id: Option<String>,
    /// Workspace labels attached to this issue.
    #[serde(default)]
    pub labels: Vec<Label>,
}

/// Issue lifecycle status.
///
/// Stored but deterministically recomputed — the `recompute_issue_status`
/// function is the ONLY writer. Do not set this directly via SQL.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IssueStatus {
    #[default]
    Backlog,
    /// In its runner's run queue, with work due and no seat yet.
    Queued,
    /// Taken out of its runner's run queue by a park.
    Parked,
    Active,
    Waiting,
    Complete,
    Failed,
    Merged,
    Closed,
    /// Succeeded without landing code: a report-ending recipe's terminal
    /// artifact was confirmed, or an owner resolved it by hand.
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
    /// A long-running agent node is resting Idle: non-terminal, resumable, and
    /// awaiting a wake. Blocks the status projection (the issue reads `waiting`)
    /// but is distinct from the human-decision attentions above.
    ///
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
    /// Every status in display order, shared by collection filters and diagnostics.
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

    /// Finished issues are archived from the working set, unlike failed or complete.
    pub fn is_finished(&self) -> bool {
        matches!(self, Self::Merged | Self::Closed | Self::Done)
    }

    /// A terminal status is a stable end-state: no further automated progress
    /// will happen without an external action. `watch` returns on these so an
    /// external driver stops waiting instead of long-polling forever on a done
    /// issue. Distinct from cairn-core's issue-relations completeness check
    /// (dependency satisfaction = Merged | Closed | Done only): `Failed` is terminal
    /// for a watcher's purposes too. `Complete` is intentionally *not* terminal
    /// — it is a transient successful state that typically advances to a PR /
    /// merge, so treating it as terminal would return early before the work is
    /// actually done. (Interrupts never reach `Failed`, so an interrupted issue
    /// stays watchable — see the interrupt-not-failure projection rule.)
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
    pub backend_override: Option<Option<String>>, // Nested Option to support clearing
    /// Full replacement label list when provided.
    #[serde(default)]
    pub label_ids: Option<Vec<String>>,
}

// Comment types

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Comment {
    pub id: String,
    pub issue_id: String,
    pub content: String,
    pub source: CommentSource,
    pub created_at: i64,
    /// Stable, 1-based per-issue sequence. This is the identifier surfaced in
    /// the comment URI (`cairn://p/PROJECT/NUMBER/comments/{seq}`); the `id`
    /// UUID stays the internal primary key.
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
