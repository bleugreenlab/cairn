use serde::{Deserialize, Serialize};

use crate::storage::{DbResult, RowExt};
use cairn_domain::DeliveryUrgency;

pub const SOURCE_KIND_ISSUE: &str = "issue";
pub const SOURCE_KIND_PEER: &str = "peer";
const SOURCE_KIND_USER: &str = "user";
pub const SOURCE_KIND_PROCESS: &str = "process";
const SOURCE_KIND_RESOURCE: &str = "resource";
pub const SOURCE_KIND_CONDITION: &str = "condition";
pub const SOURCE_KIND_FACT: &str = "fact";
pub const ADDRESSED_FACT_REF_PREFIX: &str = "addressed:";
pub const PASSIVE_PROJECT_FACT_REF_PREFIX: &str =
    cairn_db::storage::PASSIVE_PROJECT_FACT_REF_PREFIX;
pub const SOURCE_KIND_ISSUE_COMMENT: &str = "issue_comment";
pub const SOURCE_KIND_ISSUE_MESSAGE: &str = "issue_message";
pub const SOURCE_KIND_RUN_BATCH: &str = "run_batch";
pub const SOURCE_KIND_INFERENCE_VERIFICATION: &str = "inference_verification";
pub const SOURCE_KIND_DURABLE_WAIT: &str = "durable_wait";
pub const SOURCE_KIND_WRITE_OUTCOME: &str = "write_outcome";
// WHY: no sweep wakes a job for this kind. The provider refused the turn that carried the result,
// so waking the job for it would be refused again.
pub const SOURCE_KIND_REFUSED_RESULT: &str = "refused_result";
pub const FACT_KIND_MESSAGE: &str = "message";
pub const FACT_KIND_TERMINAL_EXIT: &str = "terminal_exit";
pub const FACT_KIND_TERMINAL_OUTPUT: &str = "terminal_output";
pub const FACT_KIND_CHECKS_SETTLED: &str = "checks_settled";
pub const FACT_KIND_CHILD_STALLED: &str = "child_stalled";
pub const FACT_KIND_CHILD_UNRESUMED: &str = "child_unresumed";
pub const FACT_KIND_CHILD_UNOWNED: &str = "child_unowned";
pub const FACT_KIND_CHILD_UNHANDED: &str = "child_unhanded";
pub const FACT_KIND_CHILD_UNPLACED: &str = "child_unplaced";
pub const FACT_KIND_CHILD_UNLAUNCHED: &str = "child_unlaunched";

pub fn job_is_terminal(status: &str) -> bool {
    matches!(status, "failed" | "cancelled" | "complete")
}

pub const DEFAULT_CHILD_FACT_KINDS: &[&str] = &[
    "question",
    "permission",
    "review",
    "resolved",
    FACT_KIND_MESSAGE,
    FACT_KIND_CHILD_STALLED,
    FACT_KIND_CHILD_UNRESUMED,
    FACT_KIND_CHILD_UNOWNED,
    FACT_KIND_CHILD_UNHANDED,
    FACT_KIND_CHILD_UNPLACED,
    FACT_KIND_CHILD_UNLAUNCHED,
];
// WHY: of the child facts, `message` reaches an issue's subscribers only passively and
// `child_unlaunched` is sent to one chosen job, so neither wakes a job that only subscribed.
pub const SUBSCRIBER_WAKING_ISSUE_FACT_KINDS: &[&str] = &[
    "resolved",
    "review",
    "question",
    "permission",
    FACT_KIND_CHILD_STALLED,
    FACT_KIND_CHILD_UNRESUMED,
    FACT_KIND_CHILD_UNOWNED,
    FACT_KIND_CHILD_UNHANDED,
    FACT_KIND_CHILD_UNPLACED,
];
pub const REVIEW_LEGACY_FACT_KINDS: &[&str] = &["agent_idle_with_work", "pr_state_change"];

pub const CREATED_BY_DERIVED: &str = "derived";

pub fn derived_child_subscription(job_id: &str, issue_uri: &str) -> WakeSubscription {
    WakeSubscription {
        id: format!("derived:parent:{job_id}:{issue_uri}"),
        job_id: job_id.to_string(),
        source_kind: SOURCE_KIND_ISSUE.to_string(),
        source_ref: Some(issue_uri.to_string()),
        fact_kinds: Some(
            DEFAULT_CHILD_FACT_KINDS
                .iter()
                .map(|kind| (*kind).to_string())
                .collect(),
        ),
        state: WakeSubscriptionState::Active,
        mute_until_kind: None,
        mute_until_ref: None,
        created_by: CREATED_BY_DERIVED.to_string(),
        created_at: 0,
        updated_at: 0,
        one_shot: false,
        match_phrase: None,
    }
}

pub fn addressed_fact_subscription(
    job_id: &str,
    clause_ref: &str,
    fact_kind: &str,
    urgency: DeliveryUrgency,
) -> WakeSubscription {
    WakeSubscription {
        id: format!("derived:addressed:{job_id}:{clause_ref}"),
        job_id: job_id.to_string(),
        source_kind: SOURCE_KIND_FACT.to_string(),
        source_ref: Some(clause_ref.to_string()),
        fact_kinds: Some(vec![fact_kind.to_string()]),
        state: if urgency == DeliveryUrgency::Passive {
            WakeSubscriptionState::Muted
        } else {
            WakeSubscriptionState::Active
        },
        mute_until_kind: None,
        mute_until_ref: None,
        created_by: CREATED_BY_DERIVED.to_string(),
        created_at: 0,
        updated_at: 0,
        one_shot: false,
        match_phrase: None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WakeSource {
    Issue { reference: String },
    Peer { reference: Option<String> },
    User,
    Process { reference: String },
    Resource { reference: String },
    Condition { reference: String },
    Fact { clause_ref: String },
}

impl WakeSource {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Issue { .. } => SOURCE_KIND_ISSUE,
            Self::Peer { .. } => SOURCE_KIND_PEER,
            Self::User => SOURCE_KIND_USER,
            Self::Process { .. } => SOURCE_KIND_PROCESS,
            Self::Resource { .. } => SOURCE_KIND_RESOURCE,
            Self::Condition { .. } => SOURCE_KIND_CONDITION,
            Self::Fact { .. } => SOURCE_KIND_FACT,
        }
    }

    pub fn reference(&self) -> Option<&str> {
        match self {
            Self::Issue { reference }
            | Self::Process { reference }
            | Self::Resource { reference }
            | Self::Condition { reference } => Some(reference.as_str()),
            Self::Fact { clause_ref } => Some(clause_ref.as_str()),
            Self::Peer { reference } => reference.as_deref(),
            Self::User => None,
        }
    }

    pub fn from_parts(kind: &str, reference: Option<&str>) -> Result<Self, String> {
        match kind {
            SOURCE_KIND_ISSUE => Ok(Self::Issue { reference: required_ref(kind, reference)? }),
            SOURCE_KIND_PEER => Ok(Self::Peer {
                reference: reference
                    .filter(|value| !value.is_empty())
                    .map(cairn_uri::canonicalize_uri_identity),
            }),
            SOURCE_KIND_USER => {
                if reference.is_some() {
                    return Err("wake source kind 'user' must not include ref".to_string());
                }
                Ok(Self::User)
            }
            SOURCE_KIND_PROCESS => Ok(Self::Process { reference: required_ref(kind, reference)? }),
            SOURCE_KIND_RESOURCE => Ok(Self::Resource { reference: required_ref(kind, reference)? }),
            SOURCE_KIND_CONDITION => Ok(Self::Condition { reference: required_ref(kind, reference)? }),
            SOURCE_KIND_FACT => Ok(Self::Fact {
                clause_ref: reference
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| format!("wake source kind '{kind}' requires ref"))?,
            }),
            _ => Err(format!(
                "unknown wake source kind '{kind}' (expected issue, peer, user, process, resource, condition, or fact)"
            )),
        }
    }
}

pub fn unscoped_row_is_a_standing_watch(kind: &str) -> bool {
    kind == SOURCE_KIND_PEER
}

fn required_ref(kind: &str, reference: Option<&str>) -> Result<String, String> {
    reference
        .filter(|value| !value.is_empty())
        .map(cairn_uri::canonicalize_uri_identity)
        .ok_or_else(|| format!("wake source kind '{kind}' requires ref"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeScope {
    pub source: WakeSource,
    pub fact_kinds: Option<Vec<String>>,
}

impl WakeScope {
    pub fn new(source: WakeSource, fact_kinds: Option<Vec<String>>) -> Self {
        Self { source, fact_kinds }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeEvent {
    pub source: WakeSource,
    pub fact_kind: String,
    pub detail_uri: Option<String>,
    pub delivery: WakeDelivery,
    pub urgency: DeliveryUrgency,
    #[serde(default)]
    pub muted: MutedDelivery,
    #[serde(default)]
    pub fact_key: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MutedDelivery {
    #[default]
    Drop,
    RideAlong,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WakeDelivery {
    Targeted {
        subscriber_job_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subscription_id: Option<String>,
        #[serde(default)]
        sender_name: Option<String>,
        message: String,
        #[serde(default)]
        input_message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stored_message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reporter_uri: Option<String>,
    },
    Broadcast {
        message: String,
    },
    MessageDigest {
        subscriber_job_id: String,
        content: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeferUntil {
    pub deadline_ms: i64,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Admit,
    Defer(DeferUntil),
}

pub const DEFERRAL_RECHECK_MS: i64 = 30_000;

pub fn admit_wake(
    now_ms: i64,
    deferrals: impl IntoIterator<Item = Option<DeferUntil>>,
) -> Admission {
    deferrals
        .into_iter()
        .flatten()
        .find(|defer| now_ms < defer.deadline_ms)
        .map_or(Admission::Admit, Admission::Defer)
}

pub fn deferral_recheck_at(now_ms: i64, defer: &DeferUntil) -> i64 {
    defer
        .deadline_ms
        .min(now_ms.saturating_add(DEFERRAL_RECHECK_MS))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeRouteAction {
    Delivered,
    Suppressed,
    Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeSubscriptionState {
    Active,
    Muted,
    Unsubscribed,
}

impl WakeSubscriptionState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Muted => "muted",
            Self::Unsubscribed => "unsubscribed",
        }
    }

    fn from_str(value: &str) -> Self {
        match value {
            "muted" => Self::Muted,
            "unsubscribed" => Self::Unsubscribed,
            _ => Self::Active,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeSubscription {
    pub id: String,
    pub job_id: String,
    pub source_kind: String,
    pub source_ref: Option<String>,
    pub fact_kinds: Option<Vec<String>>,
    pub state: WakeSubscriptionState,
    mute_until_kind: Option<String>,
    mute_until_ref: Option<String>,
    pub created_by: String,
    created_at: i64,
    pub updated_at: i64,
    pub one_shot: bool,
    pub match_phrase: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LateToolResult {
    pub detail_uri: Option<String>,
    pub tool_use_id: Option<String>,
    pub summary: String,
    pub is_error: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuppressedWake {
    pub id: String,
    pub subscription_id: Option<String>,
    pub job_id: String,
    pub source_kind: String,
    pub source_ref: Option<String>,
    pub fact_kind: Option<String>,
    pub occurrences: i64,
    pub latest_detail_uri: Option<String>,
    #[serde(skip)]
    pub late_tool_result: Option<LateToolResult>,
    #[serde(skip)]
    pub replay_pending: bool,
    pub content: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub delivered_at: Option<i64>,
}

impl SuppressedWake {
    pub fn render_digest(notices: &[SuppressedWake]) -> String {
        Self::render_digest_with_context(notices, None)
    }

    pub fn render_digest_with_context(
        notices: &[SuppressedWake],
        woken_by: Option<&WakeSource>,
    ) -> String {
        if notices.is_empty() {
            return String::new();
        }
        let mut facts = Vec::new();
        let mut messages = Vec::new();
        for notice in notices {
            if let Some(content) = &notice.content {
                messages.push(format!("  • {}", content));
            } else {
                let source = match &notice.source_ref {
                    Some(source_ref) => format!("{} {}", notice.source_kind, source_ref),
                    None => notice.source_kind.clone(),
                };
                let kind = notice.fact_kind.as_deref().unwrap_or("event");
                let mut line = format!("  • {source} / {kind} ×{}", notice.occurrences.max(1));
                if let Some(detail_uri) = &notice.latest_detail_uri {
                    line.push_str(&format!(" — latest: {detail_uri}"));
                }
                facts.push(line);
            }
        }
        let mut lifted = notices
            .iter()
            .map(|notice| match &notice.source_ref {
                Some(source_ref) => format!("{} {}", notice.source_kind, source_ref),
                None => notice.source_kind.clone(),
            })
            .collect::<Vec<_>>();
        lifted.sort();
        lifted.dedup();
        let lifted = lifted.join(", ");
        let woken_by = woken_by
            .map(|source| match source.reference() {
                Some(reference) => format!("{} {}", source.kind(), reference),
                None => source.kind().to_string(),
            })
            .unwrap_or_else(|| "live resume".to_string());
        let mut out = format!(
            "[Resuming — lifting wake snooze on {lifted}; woken by: {woken_by}]\nWhile snoozed:"
        );
        if facts.is_empty() {
            out.push_str("\n  • No attention facts.");
        } else {
            out.push('\n');
            out.push_str(&facts.join("\n"));
        }
        if !messages.is_empty() {
            out.push_str(&format!(
                "\nMessages ({}):\n{}",
                messages.len(),
                messages.join("\n")
            ));
        }
        out
    }
}

pub fn fact_kinds_json(fact_kinds: Option<&[String]>) -> Option<String> {
    fact_kinds.map(|values| {
        let mut values = values.to_vec();
        values.sort();
        values.dedup();
        serde_json::to_string(&values).unwrap_or_else(|_| "[]".to_string())
    })
}

pub fn subscription_from_row(row: &cairn_db::turso::Row) -> DbResult<WakeSubscription> {
    let fact_kinds_json = row.opt_text(4)?;
    let fact_kinds = fact_kinds_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<Vec<String>>(value).ok());
    Ok(WakeSubscription {
        id: row.text(0)?,
        job_id: row.text(1)?,
        source_kind: row.text(2)?,
        source_ref: row.opt_text(3)?,
        fact_kinds,
        state: WakeSubscriptionState::from_str(&row.text(5)?),
        mute_until_kind: row.opt_text(6)?,
        mute_until_ref: row.opt_text(7)?,
        created_by: row.text(8)?,
        created_at: row.i64(9)?,
        updated_at: row.i64(10)?,
        one_shot: row.i64(11)? != 0,
        match_phrase: row.opt_text(12)?,
    })
}

pub fn suppressed_from_row(row: &cairn_db::turso::Row) -> DbResult<SuppressedWake> {
    Ok(SuppressedWake {
        id: row.text(0)?,
        subscription_id: row.opt_text(1)?,
        job_id: row.text(2)?,
        source_kind: row.text(3)?,
        source_ref: row.opt_text(4)?,
        fact_kind: row.opt_text(5)?,
        occurrences: row.i64(6)?,
        latest_detail_uri: row.opt_text(7)?,
        late_tool_result: None,
        replay_pending: false,
        content: row.opt_text(8)?,
        created_at: row.i64(9)?,
        updated_at: row.i64(10)?,
        delivered_at: row.opt_i64(11)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_synthesized_addressee_follows_the_delivered_level_not_the_ref() {
        let state = |clause_ref: &str, urgency| {
            addressed_fact_subscription("job", clause_ref, "post_created", urgency).state
        };
        let base = format!("{PASSIVE_PROJECT_FACT_REF_PREFIX}project_notice.project");
        let direct = format!("{ADDRESSED_FACT_REF_PREFIX}post_created.mentions");
        assert_eq!(
            state(&base, DeliveryUrgency::Queue),
            WakeSubscriptionState::Active,
            "a project ref delivered at wake wakes"
        );
        assert_eq!(
            state(&direct, DeliveryUrgency::Passive),
            WakeSubscriptionState::Muted,
            "a direct ref delivered passively does not wake"
        );
        assert_eq!(
            state(&base, DeliveryUrgency::Passive),
            WakeSubscriptionState::Muted
        );
        assert_eq!(
            state(&direct, DeliveryUrgency::Queue),
            WakeSubscriptionState::Active
        );
    }
}
