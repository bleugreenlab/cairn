//! The operator's notification center: one list, across every project, of the
//! work that waits on the operator and will not move until they act.
//!
//! Informational news has no entry here. A thread's unread replies are the
//! sidebar's unread badge, and a red check on a PR is the owning agent's to
//! act on (the PR's own entry names its check condition). Admitting either
//! buries what is actually waiting.
//!
//! Nothing here is a message log. Every entry is a stored row in
//! `operator_notifications`, one per cause (a pending question, a proposed
//! tenet, an open PR, a failed agent nothing owes a recovery), written in the
//! same transaction as the change to that cause by
//! `cairn_db::stored_status::notifications`. "Open" is the row's own stored
//! state and "resolved" its stored resolution time, both written by the sites
//! that changed them, so an item handled anywhere in the app can never show as
//! needing action here (tenet 1290). The operator's own dismissals live apart,
//! in his private `operator_notification_dismissals`.
//!
//! A read is a few indexed statements per project; nothing is cached in front
//! of it. The setters announce `operator_notifications` for the project when
//! they change a row, and the frontend refetches on that frame.
//!
//! A failure an automatic recovery owes a successor (a Codex capacity retry,
//! an unowned-running continuation) is stored as a debt with a deadline,
//! which no read shows. The deadline rides the gate sweep's timer:
//! [`open_lapsed_recoveries`] opens each debt still owed when it passes, and
//! [`next_recovery_due_after`] bounds that loop's sleep, so the entry opens on
//! time through the setters and gets its announcement like any other.

mod derive;
pub mod holds;
#[cfg(test)]
mod oracle;
pub(crate) mod parent_wakes;
#[cfg(test)]
mod stored_tests;
#[cfg(test)]
mod tests;

pub use holds::{ExpectedRelease, Hold, HoldRegistry, HoldSource};

use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Open every failure whose owed recovery lapsed by `now`, in every open
/// database. A read first, so a pass with nothing due writes nothing.
pub(crate) async fn open_lapsed_recoveries(orch: &Orchestrator, now: i64) {
    use cairn_db::stored_status::notifications as stored;
    for db in orch.db.all_dbs().await {
        let due = db
            .read(|conn| Box::pin(async move { stored::any_owed_failure_lapsed(conn, now).await }))
            .await;
        match due {
            Ok(false) => continue,
            Ok(true) => {}
            Err(error) => {
                log::error!("failed to read lapsed owed recoveries: {error}");
                continue;
            }
        }
        if let Err(error) = db
            .write(|conn| Box::pin(async move { stored::owed_failures_lapsed(conn, now).await }))
            .await
        {
            log::error!("failed to open lapsed owed recoveries: {error}");
        }
    }
}

/// The soonest deadline after `now` of a recovery still owed, in any open
/// database: the gate sweep loop's sleep bound for it.
pub(crate) async fn next_recovery_due_after(orch: &Orchestrator, now: i64) -> Option<i64> {
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        let due = db
            .read(|conn| {
                Box::pin(async move {
                    cairn_db::stored_status::notifications::next_owed_failure_after(conn, now).await
                })
            })
            .await
            .unwrap_or_else(|error| {
                log::error!("failed to read owed recoveries for the sweep loop's bound: {error}");
                None
            });
        soonest = soonest.into_iter().chain(due).min();
    }
    soonest
}

/// How far back the "all" view reaches for resolved and dismissed entries.
pub const RECENT_WINDOW_SECS: i64 = 7 * 24 * 60 * 60;

/// The most resolved or dismissed entries one project contributes to "all".
pub const ALL_VIEW_CAP_PER_PROJECT: usize = 200;

/// The projection's announcement name, which the frontend maps to its query.
pub const PROJECTION: &str = "operator_notifications";

pub(crate) const DISMISSALS_TABLE: &str = "operator_notification_dismissals";

/// The frame a [`HoldSource`] emits when its answer changes.
pub const HOLDS_TABLE: &str = "operator_holds";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationKind {
    Question,
    Permission,
    Tenet,
    PrReady,
    AgentFailed,
    ReleaseFailed,
    AwaitingReview,
    Hold,
    /// A child node idle without handoff that held its run-queue seat with no
    /// parent action past the operator threshold (tenet 1548).
    ChildDeadAir,
    /// A thread's message to the operator that states a default, open until
    /// he answers it.
    OperatorMessage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationState {
    Open,
    Resolved,
    Dismissed,
}

/// A pending permission, carrying what the node pane's permission prompt
/// renders and answers.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionActionRequest {
    pub id: String,
    pub run_id: String,
    pub tool_use_id: String,
    pub tool_name: String,
    pub tool_input: serde_json::Value,
    pub created_at: i64,
}

/// The inline action an entry offers, carrying the ids the command the
/// existing surface uses for it needs. Link-only kinds carry none.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NotificationAction {
    /// `respond_to_prompt`. `questions` is the stored JSON, exactly as the
    /// node pane's pending-prompt read returns it.
    #[serde(rename_all = "camelCase")]
    Question {
        prompt_id: String,
        run_id: String,
        questions: String,
        /// The question's canonical URI, when its asker has one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        uri: Option<String>,
        /// What the asker said the question is about.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<String>,
    },
    /// `respond_to_permission`.
    #[serde(rename_all = "camelCase")]
    Permission { request: PermissionActionRequest },
    /// `answer_tenet`.
    #[serde(rename_all = "camelCase")]
    Tenet { number: i64, tenet_uri: String },
    /// `merge_pr`, addressed by the PR's owning job or action run.
    #[serde(rename_all = "camelCase")]
    Merge {
        action_run_id: String,
        merge_method: String,
    },
    /// `override_operator_hold`, offered only when `override_label` is
    /// present: absent, the hold has no override and shows no button.
    #[serde(rename_all = "camelCase")]
    Hold {
        source: String,
        hold_id: String,
        reason: String,
        expected_release: Option<ExpectedRelease>,
        #[serde(skip_serializing_if = "Option::is_none")]
        override_label: Option<String>,
    },
    /// `write_channel_resource` append `{content}` on `message`, the
    /// message's `cairn://operator/messages/{id}`. `default_text` is what its
    /// sender does if he does not reply.
    #[serde(rename_all = "camelCase")]
    Reply {
        message: String,
        default_text: String,
    },
}

/// One conjunct of a review deferral, in display order.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ReviewWait {
    Clock { at: i64 },
    Fact { text: String },
}

/// One entry in the center.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorNotification {
    /// Stable identity. A new occurrence of the same kind of cause gets a new
    /// key, which is what lets a dismissal close exactly one occurrence.
    pub key: String,
    pub project_id: String,
    pub project_key: String,
    pub kind: NotificationKind,
    /// Unix seconds when the cause arose: the sort key, newest first.
    pub at: i64,
    pub summary: String,
    /// Canonical `cairn://` address of the cause.
    pub source_uri: String,
    pub state: NotificationState,
    /// Unix seconds of the resolution or dismissal; `None` while open.
    pub state_at: Option<i64>,
    pub action: Option<NotificationAction>,
    /// An awaiting-review entry's deferral. Shown, never hidden.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred_until: Option<Vec<ReviewWait>>,
    /// An awaiting-review entry pending past a week with no deferral. A mark,
    /// never a wake.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
    /// The newest live headline a thread wrote about this entry's cause (its
    /// `ref` is the entry's source or that source's issue), so the operator
    /// reads why before he merges. Absent when no thread wrote one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headline: Option<crate::threads::headlines::HeadlineAbout>,
}

impl OperatorNotification {
    pub fn is_open(&self) -> bool {
        self.state == NotificationState::Open
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationView {
    /// Only what needs the operator now.
    Open,
    /// Also what resolved or was dismissed within [`RECENT_WINDOW_SECS`].
    All,
}

impl NotificationView {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "open" => Ok(Self::Open),
            "all" => Ok(Self::All),
            other => Err(format!("unknown notification view {other:?}")),
        }
    }
}

/// The project an entry belongs to.
#[derive(Debug, Clone)]
pub(crate) struct ProjectRef {
    pub(crate) id: String,
    pub(crate) key: String,
}

/// Every entry of one project at `now` that `view` can show, newest first,
/// with `dismissals` (entry key to dismissal time) applied. `db` is the
/// project's owning database (a team project's replica); `local` the private
/// one, which holds the operator's own messages.
pub async fn read_project(
    db: &LocalDb,
    local: &LocalDb,
    holds: &HoldRegistry,
    project_id: &str,
    view: NotificationView,
    now: i64,
    dismissals: &HashMap<String, i64>,
) -> Result<Vec<OperatorNotification>, String> {
    let Some(key) = db
        .query_opt_text(
            "SELECT key FROM projects WHERE id = ?1",
            params![project_id.to_string()],
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(Vec::new());
    };
    let project = ProjectRef {
        id: project_id.to_string(),
        key,
    };
    let since = now - RECENT_WINDOW_SECS;
    let mut entries = derive::operator_messages(local, &project, since).await?;
    entries.extend(derive::stored(db, &project, view, since, now).await?);
    entries.extend(derive::holds(holds, &project));
    entries.extend(derive::release_failures(local, &project, view, since).await?);
    derive::attach_headlines(db, &project, &mut entries).await;
    Ok(finish(entries, dismissals, since))
}

/// Apply dismissals and the window, keep one entry per key, newest first.
pub(crate) fn finish(
    mut entries: Vec<OperatorNotification>,
    dismissals: &HashMap<String, i64>,
    since: i64,
) -> Vec<OperatorNotification> {
    for entry in &mut entries {
        // A resolved entry stays resolved: that it was handled says more than
        // that the operator also closed it.
        if entry.is_open() && entry.kind != NotificationKind::ReleaseFailed {
            if let Some(&at) = dismissals.get(&entry.key) {
                entry.state = NotificationState::Dismissed;
                entry.state_at = Some(at);
            }
        }
    }
    entries.retain(|entry| entry.is_open() || entry.state_at.is_some_and(|at| at >= since));
    let mut seen = HashSet::new();
    entries.retain(|entry| seen.insert(entry.key.clone()));
    sort_newest_first(&mut entries);
    entries
}

fn sort_newest_first(entries: &mut [OperatorNotification]) {
    entries.sort_by(|a, b| b.at.cmp(&a.at).then_with(|| a.key.cmp(&b.key)));
}

async fn load_dismissals(
    local: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, i64>, String> {
    local
        .query_all(
            "SELECT entry_key, dismissed_at FROM operator_notification_dismissals
              WHERE project_id = ?1",
            params![project_id.to_string()],
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map(|rows| rows.into_iter().collect())
        .map_err(|error| error.to_string())
}

/// The entries the center shows: every project on this runner, or one.
pub async fn list_operator_notifications(
    orch: &Orchestrator,
    view: NotificationView,
    project_id: Option<&str>,
) -> Result<Vec<OperatorNotification>, String> {
    let project_ids = match project_id {
        Some(project_id) => vec![project_id.to_string()],
        None => listed_project_ids(&orch.db).await,
    };
    let now = chrono::Utc::now().timestamp();
    let since = now - RECENT_WINDOW_SECS;
    let mut entries = Vec::new();
    for project_id in project_ids {
        let read = async {
            let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project_id)
                .await
                .map_err(|error| error.to_string())?;
            let dismissals = load_dismissals(&orch.db.local, &project_id).await?;
            read_project(
                &db,
                &orch.db.local,
                &orch.hold_sources,
                &project_id,
                view,
                now,
                &dismissals,
            )
            .await
        };
        match read.await {
            Ok(project_entries) => entries.extend(select_view(&project_entries, view, since)),
            Err(error) => {
                log::warn!("operator notifications for project {project_id} unavailable: {error}");
            }
        }
    }
    // A workspace-wide hold is carried by every project's list; show it once.
    let mut seen = HashSet::new();
    entries.retain(|entry| seen.insert(entry.key.clone()));
    sort_newest_first(&mut entries);
    Ok(entries)
}

/// One project's share of a view: every open entry, and for "all" the newest
/// [`ALL_VIEW_CAP_PER_PROJECT`] closed ones still inside the window.
pub(crate) fn select_view(
    entries: &[OperatorNotification],
    view: NotificationView,
    since: i64,
) -> Vec<OperatorNotification> {
    let open = entries.iter().filter(|entry| entry.is_open()).cloned();
    match view {
        NotificationView::Open => open.collect(),
        NotificationView::All => open
            .chain(
                entries
                    .iter()
                    .filter(|entry| {
                        !entry.is_open() && entry.state_at.is_some_and(|at| at >= since)
                    })
                    .take(ALL_VIEW_CAP_PER_PROJECT)
                    .cloned(),
            )
            .collect(),
    }
}

/// Every visible project across the private database and open team replicas.
async fn listed_project_ids(dbs: &DbState) -> Vec<String> {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for db in dbs.all_dbs().await {
        match db
            .query_all(
                "SELECT id FROM projects WHERE hidden = 0 ORDER BY id",
                (),
                |row| row.text(0),
            )
            .await
        {
            Ok(rows) => ids.extend(rows.into_iter().filter(|id| seen.insert(id.clone()))),
            Err(error) => log::warn!("operator notifications could not list projects: {error}"),
        }
    }
    ids
}

/// One entry the operator closed.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Dismissal {
    pub project_id: String,
    pub entry_key: String,
}

/// Record the operator's close of entries, possibly across projects. Closing
/// one entry and clearing a whole view are the same operation, so each closed
/// entry behaves exactly as if dismissed alone. Returns how many were new.
pub async fn dismiss_operator_notifications(
    orch: &Orchestrator,
    dismissals: &[Dismissal],
) -> Result<usize, String> {
    let now = orch.services.clock.now();
    let mut inserted = 0;
    let mut touched = BTreeSet::new();
    let mut failure = None;
    for dismissal in dismissals {
        match record_dismissal(
            &orch.db.local,
            &dismissal.project_id,
            &dismissal.entry_key,
            now,
        )
        .await
        {
            Ok(new) => {
                inserted += usize::from(new);
                touched.insert(dismissal.project_id.as_str());
            }
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    // Announce what did land even when a later row failed, so the list the
    // operator is looking at never hides a recorded dismissal.
    for project_id in touched {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({
                "table": DISMISSALS_TABLE,
                "action": "insert",
                "projectId": project_id,
            }),
        );
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(inserted),
    }
}

pub(crate) async fn record_dismissal(
    local: &LocalDb,
    project_id: &str,
    entry_key: &str,
    now: i64,
) -> Result<bool, String> {
    local
        .execute(
            "INSERT INTO operator_notification_dismissals (entry_key, project_id, dismissed_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(entry_key) DO NOTHING",
            params![entry_key, project_id, now],
        )
        .await
        .map(|changed| changed > 0)
        .map_err(|error| error.to_string())
}

/// Hand an override to the source that reported the hold.
pub fn override_operator_hold(
    orch: &Orchestrator,
    source: &str,
    hold_id: &str,
) -> Result<(), String> {
    orch.hold_sources.override_hold(source, hold_id)?;
    // The source announces its own change; this covers one that does not.
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": HOLDS_TABLE, "action": "update"}),
    );
    Ok(())
}
