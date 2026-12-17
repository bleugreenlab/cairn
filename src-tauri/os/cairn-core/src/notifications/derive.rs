//! Entries from what is stored: the notification rows
//! (`operator_notifications`, written where each cause changes by
//! `cairn_db::stored_status::notifications`), the operator's own messages, the
//! registered holds, the private desktop release ledger, and the threads' headlines.
//!
//! A row says whether its cause is open and when it resolved; this module only
//! renders it. Display is resolved by primary-key joins to the cause's own row
//! and its job, so the line and address always say what those rows say now.
//! The builders here are shared with the read-time oracle the tests compare
//! against, so the two can differ only in which entries exist, never in how
//! one reads.

use super::{
    HoldRegistry, NotificationAction, NotificationKind, NotificationState, NotificationView,
    OperatorNotification, PermissionActionRequest, ProjectRef, ReviewWait,
};
use crate::execution::gates::vocabulary::GateVocabulary;
use crate::orchestrator::wakes::gate_owner_for_child_conn;
use crate::routes::TriggerClause;
use cairn_attention::wakes::GateOwner;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::stored_status::notifications::{OPEN_BUT_FOR_ISSUE_SQL, OPEN_SQL};
use cairn_db::turso::{params, Row};
use cairn_uri as uri;
use std::collections::HashSet;

/// The longest summary line, in characters.
const SUMMARY_CHARS: usize = 160;

/// Where a job lives, for its address and its label. Selected beside any
/// statement that has a job aliased `j` and [`PLACE_JOINS`] in its FROM.
pub(super) const PLACE_COLUMNS: &str =
    "j.id, j.node_name, j.uri_segment, parent.uri_segment, e.seq,
    i.number, i.status, i.updated_at, th.name,
    (parent.parent_job_id IS NOT NULL AND COALESCE(parent.agent_config_id, '') <> 'workflow'),
    (SELECT thp.name FROM threads thp WHERE thp.id = th.parent_thread_id)";
pub(super) const PLACE_JOINS: &str = "LEFT JOIN jobs parent ON parent.id = j.parent_job_id
    LEFT JOIN executions e ON e.id = j.execution_id
    LEFT JOIN issues i ON i.id = j.issue_id
    LEFT JOIN threads th ON th.id = COALESCE(j.thread_id, parent.thread_id)";

/// Read from [`PLACE_COLUMNS`]. `job_id` is `None` only where the job is
/// LEFT JOINed and absent.
pub(super) struct JobPlace {
    pub(super) job_id: Option<String>,
    node_name: Option<String>,
    segment: Option<String>,
    parent_segment: Option<String>,
    exec_seq: Option<i64>,
    issue_number: Option<i64>,
    /// The issue's status and last write, which only the oracle's resolution
    /// time reads; the store records the real one.
    #[cfg(test)]
    issue_status: Option<String>,
    #[cfg(test)]
    issue_updated_at: Option<i64>,
    /// The thread's home, from its name and its parent's.
    thread_home: Option<cairn_uri::ThreadHome>,
    /// The job's parent is itself a task, so the joined columns name only one
    /// of the generations its address carries.
    nested: bool,
    /// The job's canonical home, resolved from its whole ancestry for a
    /// nested job by [`resolve_nested_places`].
    home: Option<String>,
}

impl JobPlace {
    pub(super) fn read(row: &Row, at: usize) -> Result<Self, DbError> {
        Ok(Self {
            job_id: row.opt_text(at)?,
            node_name: row.opt_text(at + 1)?,
            segment: row.opt_text(at + 2)?,
            parent_segment: row.opt_text(at + 3)?,
            exec_seq: row.opt_i64(at + 4)?,
            issue_number: row.opt_i64(at + 5)?,
            #[cfg(test)]
            issue_status: row.opt_text(at + 6)?,
            #[cfg(test)]
            issue_updated_at: row.opt_i64(at + 7)?,
            thread_home: row
                .opt_text(at + 8)?
                .map(|name| -> Result<_, DbError> {
                    Ok(cairn_db::lineage::thread_home(name, row.opt_text(at + 10)?))
                })
                .transpose()?,
            nested: row.opt_i64(at + 9)?.unwrap_or(0) != 0,
            home: None,
        })
    }

    /// When the job's issue merged or closed, if it did, as the read-time
    /// derivation took it.
    #[cfg(test)]
    pub(super) fn issue_resolved_at(&self) -> Option<i64> {
        issue_resolved_at(self.issue_status.as_deref(), self.issue_updated_at)
    }

    fn node_address(&self) -> Option<(i32, i32, &str)> {
        Some((
            self.issue_number? as i32,
            self.exec_seq? as i32,
            self.segment.as_deref()?,
        ))
    }

    pub(super) fn uri(&self, project_key: &str) -> String {
        if let Some(home) = &self.home {
            return home.clone();
        }
        if let Some((number, seq, segment)) = self.node_address() {
            return uri::build_job_base_uri(
                project_key,
                number,
                seq,
                segment,
                self.parent_segment.as_deref(),
            );
        }
        match (&self.thread_home, &self.parent_segment, &self.segment) {
            (Some(thread), Some(_), Some(segment)) => {
                uri::build_thread_task_uri(project_key, thread, segment)
            }
            (Some(thread), _, _) => uri::build_thread_uri(project_key, thread),
            _ => uri::build_project_uri(project_key),
        }
    }

    /// The address of the job's named artifact, or the job's own address.
    fn artifact_uri(&self, project_key: &str, output_name: Option<&str>) -> String {
        if let (Some(home), Some(name)) = (&self.home, output_name) {
            return format!("{home}/{name}");
        }
        match (self.node_address(), output_name) {
            (Some((number, seq, segment)), Some(name)) => match self.parent_segment.as_deref() {
                Some(parent) => uri::build_task_artifact_uri_named(
                    project_key,
                    number,
                    seq,
                    parent,
                    segment,
                    Some(name),
                ),
                None => uri::build_node_artifact_uri_named(
                    project_key,
                    number,
                    seq,
                    segment,
                    Some(name),
                ),
            },
            _ => self.uri(project_key),
        }
    }

    /// "#5508 builder", "thread design", "review in thread design".
    fn label(&self) -> String {
        let who = self
            .node_name
            .as_deref()
            .or(self.segment.as_deref())
            .unwrap_or("agent");
        let thread_name = self.thread_home.as_ref().map(|home| home.path());
        match (self.issue_number, &thread_name) {
            (Some(number), _) => format!("#{number} {who}"),
            (None, Some(thread)) if self.parent_segment.is_some() => {
                format!("{who} in thread {thread}")
            }
            (None, Some(thread)) => format!("thread {thread}"),
            (None, None) => who.to_string(),
        }
    }
}

#[cfg(test)]
pub(super) fn issue_resolved_at(status: Option<&str>, updated_at: Option<i64>) -> Option<i64> {
    match status {
        Some("merged" | "closed" | "done") => updated_at,
        _ => None,
    }
}

fn truncate(text: &str) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() <= SUMMARY_CHARS {
        return line;
    }
    let mut cut: String = line.chars().take(SUMMARY_CHARS - 1).collect();
    cut.push('…');
    cut
}

#[allow(clippy::too_many_arguments)]
pub(super) fn entry(
    project: &ProjectRef,
    key: String,
    kind: NotificationKind,
    at: i64,
    summary: String,
    source_uri: String,
    resolved_at: Option<i64>,
    action: Option<NotificationAction>,
) -> OperatorNotification {
    let open = resolved_at.is_none();
    OperatorNotification {
        key,
        project_id: project.id.clone(),
        project_key: project.key.clone(),
        kind,
        at,
        summary: truncate(&summary),
        source_uri,
        state: if open {
            NotificationState::Open
        } else {
            NotificationState::Resolved
        },
        state_at: resolved_at,
        // A resolved entry has nothing left to act on.
        action: if open { action } else { None },
        deferred_until: None,
        stale: false,
        headline: None,
    }
}

/// Give each entry the line a thread wrote about its cause: the newest live
/// headline whose `ref` is the entry's source, or failing that the issue the
/// source sits under (a PR's artifact, a node's review). An entry whose source
/// already named its line (a message to the operator linked to a headline)
/// keeps it.
///
/// Any thread in the project counts, not only the one the entry's job lives
/// in: a builder's PR has no thread of its own, and the thread that writes
/// about it is the one coordinating the work. The `ref` is what binds them.
/// An unreadable headline store costs the line, never the entry.
pub(super) async fn attach_headlines(
    db: &LocalDb,
    project: &ProjectRef,
    entries: &mut [OperatorNotification],
) {
    if entries.is_empty() {
        return;
    }
    let about = match crate::threads::headlines::by_ref_warm(db, &project.id, &project.key).await {
        Ok(about) if !about.is_empty() => about,
        Ok(_) => return,
        Err(error) => {
            log::warn!(
                "notification headlines for {} unavailable: {error}",
                project.key
            );
            return;
        }
    };
    for entry in entries.iter_mut().filter(|entry| entry.headline.is_none()) {
        entry.headline =
            crate::threads::headlines::about(&about, &project.key, &[&entry.source_uri]);
    }
}

/// A message to the operator that states a default: open until he answers
/// it, resolved inside the window after. Read from the private database,
/// where his messages live whichever database the project's other sources
/// come from. The entry carries the message's linked headline line itself,
/// since that headline's `ref` need not be the message.
pub(super) async fn operator_messages(
    local: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let mut entries = Vec::new();
    for message in crate::operator::messages::waiting(local, &project.id, since).await? {
        let uri = message.uri();
        let mut entry = entry(
            project,
            format!("operator_message:{}", message.id),
            NotificationKind::OperatorMessage,
            message.created_at,
            message.content.clone(),
            uri.clone(),
            message.answered_at,
            Some(NotificationAction::Reply {
                message: uri,
                default_text: message.default_text.clone().unwrap_or_default(),
            }),
        );
        entry.headline = linked_headline(&message).await;
        entries.push(entry);
    }
    Ok(entries)
}

/// The line of the headline a message links, if its store still has it.
async fn linked_headline(
    message: &crate::operator::Message,
) -> Option<crate::threads::headlines::HeadlineAbout> {
    let (uri, thread_id, row_id) = (
        message.headline.clone()?,
        message.headline_thread_id.as_deref()?,
        message.headline_row_id?,
    );
    let store = cairn_core_base::threads::store::open_existing(thread_id)
        .await
        .ok()
        .flatten()?;
    let line = store
        .query_opt_text("SELECT line FROM headlines WHERE id = ?1", params![row_id])
        .await
        .ok()
        .flatten()?;
    Some(crate::threads::headlines::HeadlineAbout { line, uri })
}

/// The first question's text from a stored `questions` payload.
pub(super) fn first_question(questions: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(questions).ok()?;
    let list = value
        .as_array()
        .or_else(|| value.get("questions").and_then(serde_json::Value::as_array))?;
    let first = list.first()?;
    first
        .get("question")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

pub(super) struct QuestionRow {
    pub(super) id: String,
    pub(super) run_id: String,
    pub(super) questions: String,
    pub(super) created_at: i64,
    pub(super) segment: Option<String>,
    pub(super) context: Option<String>,
}

pub(super) fn question_entry(
    project: &ProjectRef,
    place: &JobPlace,
    row: QuestionRow,
    resolved_at: Option<i64>,
) -> OperatorNotification {
    let asked = first_question(&row.questions)
        .map(|question| format!(": {question}"))
        .unwrap_or_default();
    let home = place.uri(&project.key);
    let uri = row
        .segment
        .as_deref()
        .and_then(|segment| crate::authorization::prompts::question_uri_under_home(&home, segment));
    entry(
        project,
        format!("question:{}", row.id),
        NotificationKind::Question,
        row.created_at,
        format!("{} asks{asked}", place.label()),
        home,
        resolved_at,
        Some(NotificationAction::Question {
            prompt_id: row.id,
            run_id: row.run_id,
            questions: row.questions,
            uri,
            context: row.context,
        }),
    )
}

pub(super) fn permission_entry(
    project: &ProjectRef,
    place: &JobPlace,
    request: PermissionActionRequest,
    resolved_at: Option<i64>,
) -> OperatorNotification {
    entry(
        project,
        format!("permission:{}", request.id),
        NotificationKind::Permission,
        request.created_at,
        format!(
            "{} needs permission for {}",
            place.label(),
            request.tool_name
        ),
        place.uri(&project.key),
        resolved_at,
        Some(NotificationAction::Permission { request }),
    )
}

pub(super) fn tenet_entry(
    project: &ProjectRef,
    number: i64,
    statement: &str,
    created_at: i64,
    resolved_at: Option<i64>,
) -> OperatorNotification {
    let tenet_uri = crate::tenets::tenet_uri(&project.key, number);
    entry(
        project,
        format!("tenet:{}:{number}", project.id),
        NotificationKind::Tenet,
        created_at,
        format!("Tenet {number} awaits your verdict: {statement}"),
        tenet_uri.clone(),
        resolved_at,
        Some(NotificationAction::Tenet { number, tenet_uri }),
    )
}

/// A rewording of approved tenet `number`, as revision `revision`, awaiting
/// the operator; its entry is its own, beside the tenet's original one.
pub(super) fn tenet_rewording_entry(
    project: &ProjectRef,
    number: i64,
    revision: i64,
    statement: &str,
    created_at: i64,
    resolved_at: Option<i64>,
) -> OperatorNotification {
    let tenet_uri = crate::tenets::tenet_uri(&project.key, number);
    entry(
        project,
        format!("tenet:{}:{number}:r{revision}", project.id),
        NotificationKind::Tenet,
        created_at,
        format!("Tenet {number}: a rewording awaits your verdict: {statement}"),
        tenet_uri.clone(),
        resolved_at,
        Some(NotificationAction::Tenet { number, tenet_uri }),
    )
}

pub(super) struct PrRow {
    pub(super) id: String,
    pub(super) owner: String,
    pub(super) title: String,
    pub(super) merge_method: String,
    pub(super) opened_at: i64,
    pub(super) output_name: Option<String>,
    pub(super) action_segment: Option<String>,
    pub(super) action_seq: Option<i64>,
    pub(super) issue_number: Option<i64>,
}

pub(super) fn pr_entry(
    project: &ProjectRef,
    place: Option<&JobPlace>,
    row: PrRow,
    resolved_at: Option<i64>,
) -> OperatorNotification {
    let source_uri = match (place, row.action_segment, row.action_seq, row.issue_number) {
        (Some(place), ..) => place.artifact_uri(&project.key, row.output_name.as_deref()),
        (None, Some(segment), Some(seq), Some(number)) => {
            uri::build_node_uri(&project.key, number as i32, seq as i32, &segment)
        }
        (None, _, _, Some(number)) => uri::build_issue_uri(&project.key, number as i32),
        _ => uri::build_project_uri(&project.key),
    };
    let on = row
        .issue_number
        .map(|n| format!("#{n} "))
        .unwrap_or_default();
    entry(
        project,
        format!("pr:{}", row.id),
        NotificationKind::PrReady,
        row.opened_at,
        format!("{on}{}", row.title),
        source_uri,
        resolved_at,
        Some(NotificationAction::Merge {
            action_run_id: row.owner,
            merge_method: row.merge_method,
        }),
    )
}

/// Per turn: a warm run hosts many turns, and a dismissal closes one failure,
/// not every later one in the same run. `cause` is why the unowned-running
/// sweep did not continue it (its `Cause::tag`), when it reported one. A
/// refused launch has no turn: `source_id` names its job, and `reason` is the
/// refusal.
#[allow(clippy::too_many_arguments)]
pub(super) fn failure_entry(
    project: &ProjectRef,
    place: &JobPlace,
    source_id: &str,
    ending: &str,
    cause: Option<&str>,
    reason: Option<&str>,
    ended_at: i64,
    resolved_at: Option<i64>,
) -> OperatorNotification {
    let what = match ending {
        "failed" => "failed",
        "provider_failure" => "turn failed at its provider",
        "launch_refused" => "could not launch",
        _ => "crashed",
    };
    let why = match (cause, reason) {
        (Some("budget_spent"), _) => "; its automatic continuations are spent".to_string(),
        (Some("dispatch_failed"), _) => "; its automatic continuation did not start".to_string(),
        (Some("liveness_unknown"), _) => "; whether its provider is alive is unknown".to_string(),
        (Some(cairn_db::stored_status::notifications::CAUSE_PARENT_UNREACHABLE), reason) => {
            format!(
                "{}; its parent thread could not be told",
                reason
                    .map(|reason| format!(": {reason}"))
                    .unwrap_or_default()
            )
        }
        (_, Some(reason)) => format!(": {reason}"),
        _ => String::new(),
    };
    entry(
        project,
        format!("agent_failed:{source_id}"),
        NotificationKind::AgentFailed,
        ended_at,
        format!("{} {what}{why}", place.label()),
        place.uri(&project.key),
        resolved_at,
        None,
    )
}

pub(super) fn review_summary(number: i64, title: &str) -> String {
    format!("#{number} {title}")
}

pub(super) async fn operator_review_issues(
    db: &LocalDb,
    candidates: HashSet<String>,
) -> Result<HashSet<String>, String> {
    if candidates.is_empty() {
        return Ok(candidates);
    }
    db.read(move |conn| {
        let candidates = candidates.clone();
        Box::pin(async move {
            let mut operator = HashSet::new();
            for id in candidates {
                if matches!(
                    gate_owner_for_child_conn(conn, &id).await?,
                    GateOwner::Operator
                ) {
                    operator.insert(id);
                }
            }
            Ok(operator)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) fn review_waits(
    vocabulary: &GateVocabulary,
    until: &[TriggerClause],
) -> Vec<ReviewWait> {
    let unknown = || ReviewWait::Fact {
        text: "the waiting condition is met".to_string(),
    };
    if until.is_empty() {
        return vec![unknown()];
    }
    until
        .iter()
        .map(|clause| {
            if vocabulary.validate(clause).is_err() {
                return unknown();
            }
            if let Some(at) = vocabulary.next_due_at(clause) {
                return ReviewWait::Clock { at };
            }
            vocabulary
                .waiting_fact(clause)
                .map_or_else(unknown, |text| ReviewWait::Fact { text })
        })
        .collect()
}

fn review_entry(project: &ProjectRef, row: &StoredRow) -> Option<OperatorNotification> {
    let place = &row.place;
    let artifact_id = &row.source_id;
    let resurfaced_by = row.resurfaced_by.as_deref();
    let output_name = row.review_output.as_deref();
    let issue_title = row.issue_title.as_deref()?;
    let key = match resurfaced_by {
        Some(condition) => format!("review:{artifact_id}:{condition}"),
        None => format!("review:{artifact_id}"),
    };
    let artifact_uri = match (place.issue_number, place.exec_seq, place.segment.as_deref()) {
        (Some(number), Some(seq), Some(segment)) => uri::build_node_artifact_uri_named(
            &project.key,
            number as i32,
            seq as i32,
            segment,
            output_name,
        ),
        (Some(number), ..) => uri::build_issue_uri(&project.key, number as i32),
        _ => uri::build_project_uri(&project.key),
    };
    Some(entry(
        project,
        key,
        NotificationKind::AwaitingReview,
        row.at,
        review_summary(place.issue_number?, issue_title),
        artifact_uri,
        row.resolved_at,
        None,
    ))
}

/// The stored-entry statement; `{filter}` names the rows and binds the
/// project as `?1`. Every join is by primary key, to the cause's own row and
/// the job it belongs to.
const STORED_SQL: &str =
    "SELECT n.kind, n.source_id, n.at, COALESCE(n.resolved_at, n.issue_resolved_at),
        n.stale_at, n.deferral_id, n.resurfaced_by, n.detail_json, n.job_id,
        p.run_id, p.questions, p.uri_segment, p.context,
        pr.run_id, pr.tool_use_id, pr.tool_name, pr.tool_input, pr.created_at,
        tn.number, tn.statement,
        ar.uri_segment, ae.seq, pi.number,
        a.output_name, ac.until_json, n.issue_id, i.title,
        {PLACE}
   FROM operator_notifications n INDEXED BY {INDEX}
   LEFT JOIN prompts p ON n.kind = 'question' AND p.id = n.source_id
   LEFT JOIN permission_requests pr ON n.kind = 'permission' AND pr.id = n.source_id
   LEFT JOIN tenets tn ON n.kind = 'tenet' AND tn.id = n.source_id
   LEFT JOIN action_runs ar ON n.kind = 'pr_ready' AND ar.id = n.job_id
   LEFT JOIN executions ae ON ae.id = ar.execution_id
   LEFT JOIN issues pi ON n.kind = 'pr_ready' AND pi.id = n.issue_id
   LEFT JOIN artifacts a ON n.kind = 'awaiting_review' AND a.id = n.source_id
   LEFT JOIN ask_conditions ac ON ac.id = n.deferral_id AND ac.fired_at IS NULL
   LEFT JOIN jobs j ON j.id = n.job_id
   {JOINS}
  WHERE n.project_id = ?1 AND {FILTER}";

fn stored_sql(index: &str, filter: &str) -> String {
    STORED_SQL
        .replace("{PLACE}", PLACE_COLUMNS)
        .replace("{JOINS}", PLACE_JOINS)
        .replace("{INDEX}", index)
        .replace("{FILTER}", filter)
}

/// The three stored reads: open now; resolved by their own resolution inside
/// the window; and resolved by their issue's inside the window. Each seeks the
/// partial index its filter names, so an open read never visits a row on a
/// resolved issue or an ended job.
///
/// A closed review records its resolution, so the evictor reaches it, but
/// neither resolved read shows it: the center has only ever listed a review
/// while it awaits the operator.
pub(super) fn stored_statements() -> [String; 3] {
    [
        stored_sql("idx_operator_notifications_open", OPEN_SQL),
        stored_sql(
            "idx_operator_notifications_resolved",
            "n.resolved_at IS NOT NULL AND n.resolved_at >= ?2 AND n.kind <> 'awaiting_review'",
        ),
        stored_sql(
            "idx_operator_notifications_issue_resolved",
            &format!(
                "n.resolved_at IS NULL AND n.issue_resolved_at >= ?2 AND {OPEN_BUT_FOR_ISSUE_SQL}"
            ),
        ),
    ]
}

/// One stored row, before rendering.
struct StoredRow {
    kind: String,
    source_id: String,
    at: i64,
    resolved_at: Option<i64>,
    stale_at: Option<i64>,
    resurfaced_by: Option<String>,
    detail: serde_json::Value,
    job_id: Option<String>,
    question: (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    ),
    permission: Option<PermissionActionRequest>,
    tenet: (Option<i64>, Option<String>),
    action: (Option<String>, Option<i64>, Option<i64>),
    review_output: Option<String>,
    deferral_until: Option<String>,
    issue_id: Option<String>,
    issue_title: Option<String>,
    place: JobPlace,
}

fn read_stored(row: &Row) -> Result<StoredRow, DbError> {
    let permission = match row.opt_text(13)? {
        Some(run_id) => Some(PermissionActionRequest {
            id: row.text(1)?,
            run_id,
            tool_use_id: row.text(14)?,
            tool_name: row.text(15)?,
            tool_input: serde_json::from_str(&row.text(16)?).unwrap_or(serde_json::Value::Null),
            created_at: row.i64(17)?,
        }),
        None => None,
    };
    Ok(StoredRow {
        kind: row.text(0)?,
        source_id: row.text(1)?,
        at: row.i64(2)?,
        resolved_at: row.opt_i64(3)?,
        stale_at: row.opt_i64(4)?,
        resurfaced_by: row.opt_text(6)?,
        detail: serde_json::from_str(&row.text(7)?).unwrap_or(serde_json::Value::Null),
        job_id: row.opt_text(8)?,
        question: (
            row.opt_text(9)?,
            row.opt_text(10)?,
            row.opt_text(11)?,
            row.opt_text(12)?,
        ),
        permission,
        tenet: (row.opt_i64(18)?, row.opt_text(19)?),
        action: (row.opt_text(20)?, row.opt_i64(21)?, row.opt_i64(22)?),
        review_output: row.opt_text(23)?,
        deferral_until: row.opt_text(24)?,
        issue_id: row.opt_text(25)?,
        issue_title: row.opt_text(26)?,
        place: JobPlace::read(row, 27)?,
    })
}

fn detail_text(detail: &serde_json::Value, field: &str) -> Option<String> {
    detail
        .get(field)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn render(
    project: &ProjectRef,
    row: StoredRow,
    now: i64,
    vocabulary: &crate::execution::gates::vocabulary::GateVocabulary,
) -> Option<OperatorNotification> {
    let resolved_at = row.resolved_at;
    match row.kind.as_str() {
        "question" => {
            let (run_id, questions, segment, context) = row.question;
            Some(question_entry(
                project,
                &row.place,
                QuestionRow {
                    id: row.source_id,
                    run_id: run_id?,
                    questions: questions?,
                    created_at: row.at,
                    segment,
                    context,
                },
                resolved_at,
            ))
        }
        "permission" => Some(permission_entry(
            project,
            &row.place,
            row.permission?,
            resolved_at,
        )),
        // A rewording's row is keyed by its revision and carries what it
        // renders; a proposal's joins its tenet.
        "tenet" if row.detail.get("revision").is_some() => Some(tenet_rewording_entry(
            project,
            row.detail.get("number")?.as_i64()?,
            row.detail.get("revision")?.as_i64()?,
            row.detail.get("statement")?.as_str()?,
            row.at,
            resolved_at,
        )),
        "tenet" => {
            let (number, statement) = row.tenet;
            Some(tenet_entry(
                project,
                number?,
                &statement?,
                row.at,
                resolved_at,
            ))
        }
        "pr_ready" => {
            let (action_segment, action_seq, issue_number) = row.action;
            let place = row.place.job_id.is_some().then_some(&row.place);
            let issue_number = issue_number.or(row.place.issue_number);
            Some(pr_entry(
                project,
                place,
                PrRow {
                    id: row.source_id,
                    owner: row.job_id.unwrap_or_default(),
                    title: detail_text(&row.detail, "title").unwrap_or_default(),
                    merge_method: detail_text(&row.detail, "merge_method")
                        .unwrap_or_else(|| "squash".to_string()),
                    opened_at: row.at,
                    output_name: detail_text(&row.detail, "output_name"),
                    action_segment,
                    action_seq,
                    issue_number,
                },
                resolved_at,
            ))
        }
        "agent_failed" => Some(failure_entry(
            project,
            &row.place,
            &row.source_id,
            &detail_text(&row.detail, "ending").unwrap_or_else(|| "failed".to_string()),
            detail_text(&row.detail, "cause").as_deref(),
            detail_text(&row.detail, "reason").as_deref(),
            row.at,
            resolved_at,
        )),
        "child_dead_air" => {
            let idle_hours = row
                .detail
                .get("idle_s")
                .and_then(serde_json::Value::as_i64)
                .map_or(8, |secs| (secs / 3600).max(1));
            Some(entry(
                project,
                format!("child_dead_air:{}", row.source_id),
                NotificationKind::ChildDeadAir,
                row.at,
                format!(
                    "{} has sat idle for {idle_hours}h without handing off",
                    row.place.label()
                ),
                row.place.uri(&project.key),
                resolved_at,
                None,
            ))
        }
        "awaiting_review" => {
            let mut review = review_entry(project, &row)?;
            review.stale = row.stale_at.is_some_and(|at| at <= now);
            review.deferred_until = row.deferral_until.map(|until| {
                review_waits(
                    vocabulary,
                    &crate::execution::approvals::parse_until(&until),
                )
            });
            Some(review)
        }
        _ => None,
    }
}

/// Every stored entry of one project open now, and for the "all" view those
/// resolved since `since`. The open view runs the open statement alone.
pub(super) async fn stored(
    db: &LocalDb,
    project: &ProjectRef,
    view: NotificationView,
    since: i64,
    now: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let [open, resolved, issue_resolved] = stored_statements();
    let mut rows = db
        .query_all(open, params![project.id.clone()], read_stored)
        .await
        .map_err(|error| error.to_string())?;
    if view == NotificationView::All {
        for sql in [resolved, issue_resolved] {
            rows.extend(
                db.query_all(sql, params![project.id.clone(), since], read_stored)
                    .await
                    .map_err(|error| error.to_string())?,
            );
        }
    }
    let operator_issues = operator_review_issues(
        db,
        rows.iter()
            .filter(|row| row.kind == "awaiting_review")
            .filter_map(|row| row.issue_id.clone())
            .collect(),
    )
    .await?;
    rows.retain(|row| {
        row.kind != "awaiting_review"
            || row
                .issue_id
                .as_ref()
                .is_some_and(|id| operator_issues.contains(id))
    });
    resolve_nested_places(db, rows.iter_mut().map(|row| &mut row.place)).await;
    let vocabulary = crate::execution::gates::authoring::gate_vocabulary();
    Ok(rows
        .into_iter()
        .filter_map(|row| render(project, row, now, &vocabulary))
        .collect())
}

/// Give each place whose job is a task of a task its canonical home.
///
/// The place's joined columns carry one parent generation, which is the whole
/// address of a node or a direct task; a deeper task's address carries every
/// generation down from its node, so it is taken from the one job-to-home
/// resolution instead. Delegation is rarely nested, so this is usually a no-op.
async fn resolve_nested_places<'a>(db: &LocalDb, places: impl Iterator<Item = &'a mut JobPlace>) {
    for place in places.filter(|place| place.nested) {
        if let Some(job_id) = place.job_id.as_deref() {
            place.home = cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
                .await
                .ok()
                .flatten();
        }
    }
}

/// One settled desktop release attempt, as the failure rule reads it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ReleaseAttempt {
    pub id: String,
    pub version: String,
    /// A rehearsal (`shadow`) or a release (`live`).
    pub rehearsal: bool,
    pub ended_at: i64,
    /// A release: verified public (`verify` on `all` succeeded). A rehearsal:
    /// every row it laid out succeeded.
    pub succeeded: bool,
}

fn version_parts(version: &str) -> Option<(u64, u64, u64)> {
    let mut parts = version.split('.').map(|part| part.parse::<u64>().ok());
    let parsed = (parts.next()??, parts.next()??, parts.next()??);
    parts.next().is_none().then_some(parsed)
}

/// Every failed attempt and when it resolved (`None`: still open). A failed
/// release resolves when a later attempt verifies the same version public, or
/// once a newer version is verified public: it is superseded, and the actor
/// refuses to publish it over the newer one. A failed rehearsal resolves at
/// the next rehearsal that succeeded or release that verified.
pub(super) fn release_resolutions(
    attempts: &[ReleaseAttempt],
) -> Vec<(&ReleaseAttempt, Option<i64>)> {
    attempts
        .iter()
        .filter(|failed| !failed.succeeded)
        .map(|failed| {
            let resolved = attempts
                .iter()
                .filter(|later| later.succeeded)
                .filter_map(|later| {
                    if failed.rehearsal {
                        return (later.ended_at > failed.ended_at).then_some(later.ended_at);
                    }
                    if later.rehearsal {
                        return None;
                    }
                    let same = later.version == failed.version && later.ended_at > failed.ended_at;
                    let newer = matches!(
                        (version_parts(&later.version), version_parts(&failed.version)),
                        (Some(later), Some(failed)) if later > failed
                    );
                    (same || newer).then_some(later.ended_at.max(failed.ended_at))
                })
                .min();
            (failed, resolved)
        })
        .collect()
}

/// Failed desktop releases and rehearsals, open until [`release_resolutions`]
/// resolves them. Ledger times are milliseconds; the notification center uses
/// seconds.
pub(super) async fn release_failures(
    local: &LocalDb,
    project: &ProjectRef,
    view: NotificationView,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let attempts = local
        .query_all(
            "SELECT p.id, p.version, p.mode, p.ended_at,
                    CASE WHEN p.mode = 'live' THEN EXISTS (
                             SELECT 1 FROM publication_legs l
                              WHERE l.publication_id = p.id AND l.target = 'all'
                                AND l.leg = 'verify' AND l.state = 'succeeded')
                         ELSE EXISTS (SELECT 1 FROM publication_legs l WHERE l.publication_id = p.id)
                              AND NOT EXISTS (
                                  SELECT 1 FROM publication_legs l
                                   WHERE l.publication_id = p.id AND l.state <> 'succeeded')
                    END
               FROM publications p
              WHERE p.project_id = ?1 AND p.kind = 'desktopRelease'
                AND p.ended_at IS NOT NULL AND p.version IS NOT NULL",
            params![project.id.clone()],
            |row| {
                Ok(ReleaseAttempt {
                    id: row.text(0)?,
                    version: row.text(1)?,
                    rehearsal: row.text(2)? == "shadow",
                    ended_at: row.i64(3)?,
                    succeeded: row.i64(4)? != 0,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(release_resolutions(&attempts)
        .into_iter()
        .filter(|(_, resolved)| match resolved {
            None => true,
            Some(at) => view == NotificationView::All && *at >= since * 1_000,
        })
        .map(|(failed, resolved)| {
            entry(
                project,
                format!("release_failed:{}", failed.id),
                NotificationKind::ReleaseFailed,
                failed.ended_at / 1_000,
                if failed.rehearsal {
                    format!("Rehearsal of Cairn {} failed", failed.version)
                } else {
                    format!("Cairn {} was not released and verified", failed.version)
                },
                uri::build_project_publication_uri(&project.key, &failed.id),
                resolved.map(|at| at / 1_000),
                None,
            )
        })
        .collect())
}

/// What the registered hold sources report for the project.
pub(super) fn holds(registry: &HoldRegistry, project: &ProjectRef) -> Vec<OperatorNotification> {
    registry
        .holds_for(&project.id)
        .into_iter()
        .map(|(source, hold)| {
            entry(
                project,
                format!("hold:{source}:{}", hold.id),
                NotificationKind::Hold,
                hold.opened_at,
                hold.reason.clone(),
                hold.source_uri
                    .clone()
                    .unwrap_or_else(|| uri::build_project_uri(&project.key)),
                hold.released_at,
                Some(NotificationAction::Hold {
                    source: source.to_string(),
                    hold_id: hold.id,
                    reason: hold.reason,
                    expected_release: hold.expected_release,
                    override_label: hold.override_label,
                }),
            )
        })
        .collect()
}
