pub mod bug_fixes;
#[doc(hidden)]
pub mod derive;
pub mod holds;
#[doc(hidden)]
pub mod parent_wakes;
pub(crate) mod upgrade;

pub use holds::{ExpectedRelease, Hold, HoldRegistry, HoldSource};

use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};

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

pub const RECENT_WINDOW_SECS: i64 = 7 * 24 * 60 * 60;

pub const ALL_VIEW_CAP_PER_PROJECT: usize = 200;

pub const WORKSPACE_ID: &str = "workspace";

pub const PROJECTION: &str = "operator_notifications";

pub(crate) const DISMISSALS_TABLE: &str = "operator_notification_dismissals";

pub const HOLDS_TABLE: &str = cairn_core_base::db::OPERATOR_HOLDS_TABLE;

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
    ChildDeadAir,
    Notice,
    BugFixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationState {
    Open,
    Resolved,
    Dismissed,
}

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

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NotificationAction {
    #[serde(rename_all = "camelCase")]
    Question {
        prompt_id: String,
        run_id: String,
        questions: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        uri: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Permission { request: PermissionActionRequest },
    #[serde(rename_all = "camelCase")]
    Tenet { number: i64, tenet_uri: String },
    #[serde(rename_all = "camelCase")]
    Merge {
        action_run_id: String,
        merge_method: String,
    },
    #[serde(rename_all = "camelCase")]
    Hold {
        source: String,
        hold_id: String,
        reason: String,
        expected_release: Option<ExpectedRelease>,
        #[serde(skip_serializing_if = "Option::is_none")]
        override_label: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Update { fixed_in: String },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ReviewWait {
    Clock { at: i64 },
    Fact { text: String },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorNotification {
    pub key: String,
    pub project_id: String,
    pub project_key: String,
    pub kind: NotificationKind,
    pub at: i64,
    pub summary: String,
    pub source_uri: String,
    pub state: NotificationState,
    pub state_at: Option<i64>,
    pub action: Option<NotificationAction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred_until: Option<Vec<ReviewWait>>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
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
    Open,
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

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ProjectRef {
    pub id: String,
    pub key: String,
}

pub async fn read_project(
    db: &LocalDb,
    local: &LocalDb,
    holds: &HoldRegistry,
    project_id: &str,
    view: NotificationView,
    now: i64,
    dismissals: &HashMap<String, i64>,
) -> Result<Vec<OperatorNotification>, String> {
    let Some(project) = load_project(db, project_id).await? else {
        return Ok(Vec::new());
    };
    let entries = read_project_entries(db, local, holds, &project, view, now).await?;
    Ok(finish(entries, dismissals, now - RECENT_WINDOW_SECS))
}

async fn load_project(db: &LocalDb, project_id: &str) -> Result<Option<ProjectRef>, String> {
    db.query_opt_text(
        "SELECT key FROM projects WHERE id = ?1",
        params![project_id.to_string()],
    )
    .await
    .map(|key| {
        key.map(|key| ProjectRef {
            id: project_id.to_owned(),
            key,
        })
    })
    .map_err(|error| error.to_string())
}

async fn read_project_entries(
    db: &LocalDb,
    local: &LocalDb,
    holds: &HoldRegistry,
    project: &ProjectRef,
    view: NotificationView,
    now: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let since = now - RECENT_WINDOW_SECS;
    let mut entries = derive::stored(db, project, view, since, now).await?;
    entries.extend(derive::holds(holds, project));
    entries.extend(derive::release_failures(local, project, view, since).await?);
    entries.extend(armed_merge_outcomes(db, project, since).await?);
    derive::attach_headlines(db, project, &mut entries).await;
    Ok(entries)
}

async fn armed_merge_outcomes(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let rows = db
        .query_all(
            "SELECT i.intent_id, i.outcome, i.settled_at, m.job_id
           FROM merge_requests m JOIN merge_intents i ON i.merge_request_id = m.id
          WHERE m.project_id = ?1 AND i.actor_kind = 'operator-ui'
            AND i.state = 'settled' AND i.settled_at >= ?2
          UNION ALL
          SELECT b.id, b.outcome, b.updated_at, b.job_id
           FROM merge_requests m JOIN batch_merge_members b ON b.merge_request_id = m.id
          WHERE m.project_id = ?1 AND b.actor_kind = 'operator-ui'
            AND b.outcome IS NOT NULL AND b.updated_at >= ?2
          ORDER BY 3 DESC, 1 LIMIT ?3",
            params![project.id.as_str(), since, ALL_VIEW_CAP_PER_PROJECT as i64],
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.text(3)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut notices = Vec::with_capacity(rows.len());
    for (id, outcome, at, job_id) in rows {
        let Some(home) = cairn_db::lineage::home_uri_for_job(db, &job_id)
            .await
            .map_err(|error| error.to_string())?
        else {
            continue;
        };
        notices.push(derive::entry(
            project,
            format!("armed-merge:{id}"),
            NotificationKind::Notice,
            at,
            format!("Armed PR merge: {outcome}"),
            format!("{home}/create-pr"),
            None,
            None,
        ));
    }
    Ok(notices)
}

#[doc(hidden)]
pub fn finish(
    mut entries: Vec<OperatorNotification>,
    dismissals: &HashMap<String, i64>,
    since: i64,
) -> Vec<OperatorNotification> {
    for entry in &mut entries {
        if entry.is_open() {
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
    // WHY: an entry is dismissed once whatever project the dismissal names, and older dismissals of
    // workspace-wide holds name the project they were listed under.
    local
        .query_all(
            "SELECT entry_key, dismissed_at FROM operator_notification_dismissals
              WHERE project_id = ?1 OR (?1 = ?2 AND entry_key LIKE 'hold:%')",
            params![project_id.to_string(), WORKSPACE_ID],
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map(|rows| rows.into_iter().collect())
        .map_err(|error| error.to_string())
}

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
    if project_id.is_none() || project_id == Some(WORKSPACE_ID) {
        let project = ProjectRef {
            id: WORKSPACE_ID.to_owned(),
            key: "Workspace".to_owned(),
        };
        match load_dismissals(&orch.db.local, &project.id).await {
            Ok(dismissals) => {
                let mut notices = read_upgrade_notices(orch, &project).await;
                notices.extend(derive::holds(&orch.hold_sources, &project));
                let running = crate::updates::running_version();
                match bug_fixes::entries(&orch.db.local, &project, running).await {
                    Ok(fixes) => notices.extend(fixes),
                    Err(error) => log::warn!("bug fix notices unavailable: {error}"),
                }
                entries.extend(select_view(
                    &finish(notices, &dismissals, since),
                    view,
                    since,
                ));
            }
            Err(error) => log::warn!("workspace notification dismissals unavailable: {error}"),
        }
    }
    for project_id in project_ids {
        if project_id == WORKSPACE_ID {
            continue;
        }
        let read = async {
            let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project_id)
                .await
                .map_err(|error| error.to_string())?;
            let Some(project) = load_project(&db, &project_id).await? else {
                return Ok(Vec::new());
            };
            let dismissals = load_dismissals(&orch.db.local, &project_id).await?;
            let mut entries =
                read_project_entries(&db, &orch.db.local, &orch.hold_sources, &project, view, now)
                    .await?;
            entries.extend(read_upgrade_notices(orch, &project).await);
            Ok::<_, String>(finish(entries, &dismissals, since))
        };
        match read.await {
            Ok(project_entries) => entries.extend(select_view(&project_entries, view, since)),
            Err(error) => {
                log::warn!("operator notifications for project {project_id} unavailable: {error}");
            }
        }
    }
    let mut seen = HashSet::new();
    entries.retain(|entry| seen.insert(entry.key.clone()));
    sort_newest_first(&mut entries);
    Ok(entries)
}

async fn read_upgrade_notices(
    orch: &Orchestrator,
    project: &ProjectRef,
) -> Vec<OperatorNotification> {
    match upgrade::entries(&orch.db.local, &orch.config_dir, project).await {
        Ok(entries) => entries,
        Err(error) => {
            log::warn!("upgrade notices for {} unavailable: {error}", project.id);
            Vec::new()
        }
    }
}

#[doc(hidden)]
pub fn select_view(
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

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Dismissal {
    pub project_id: String,
    pub entry_key: String,
}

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
    // WHY: Dismissals commit individually, so refetch frames must cover writes preceding a batch error.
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

pub fn override_operator_hold(
    orch: &Orchestrator,
    source: &str,
    hold_id: &str,
) -> Result<(), String> {
    orch.hold_sources.override_hold(source, hold_id)?;
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": HOLDS_TABLE, "action": "update"}),
    );
    Ok(())
}
