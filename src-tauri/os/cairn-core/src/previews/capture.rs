//! Route screenshots of a ready preview (`docs/previews.md`, "Screenshots").
//!
//! When a preview reaches `ready` at a head whose UI-tree hash
//! ([`select::ui_tree_hash`]) its branch has not been captured at, each named
//! route is loaded in a hidden inline webview of its own, given time to
//! settle, snapshotted with the host-native capture, and stored as an image of
//! the preview's issue. A pass is all or nothing: one that breaks records
//! nothing, so the next `ready` retries, and one whose preview moved to
//! another head while it ran is discarded for the same reason. The images
//! never leave Cairn.
//!
//! `preview_captures` says which UI-tree hash and commit each image was taken
//! at, so the PR card can tell screenshots of the head's UI from older ones.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use cairn_db::turso::params;
use serde::Serialize;

use super::runner::is_preview_runner;
use super::select;
use super::store::{self, Route};
use crate::orchestrator::Orchestrator;
use cairn_core_base::attachments::{store_attachment_bytes, AttachmentProvenance, AttachmentScope};
use cairn_core_base::browsers::{self, BrowserCommand, BrowserCommandTx, RenderPrimingGuard};
use cairn_core_base::storage::{LocalDb, RowExt};

/// One route's screenshot, as the PR card reads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteCapture {
    pub route_path: String,
    pub route_label: String,
    /// `cairn://p/P/<issue>/images/N`, or the project's when the preview has
    /// no issue.
    pub image_uri: String,
    pub ui_tree_hash: String,
    pub commit_id: Option<String>,
    pub captured_at: u64,
}

/// Whether a ready preview at `current` UI-tree hash needs capturing given the
/// hash last captured for its branch and its routes ([`last_captured_hash`]).
pub fn needs_capture(last_captured: Option<&str>, current: &str) -> bool {
    last_captured != Some(current)
}

// ---------------------------------------------------------------------------
// The record.
// ---------------------------------------------------------------------------

fn read_capture(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<RouteCapture> {
    Ok(RouteCapture {
        route_path: row.text(0)?,
        route_label: row.text(1)?,
        image_uri: row.text(2)?,
        ui_tree_hash: row.text(3)?,
        commit_id: row.opt_text(4)?,
        captured_at: row.i64(5)?.max(0) as u64,
    })
}

/// The captures of the most recently captured UI-tree hash for this branch,
/// one per route, in route order.
pub async fn list_captures(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<RouteCapture>, String> {
    let latest = db
        .query_opt(
            "SELECT run_id FROM preview_captures WHERE project_id = ?1 AND branch = ?2 \
             ORDER BY captured_at DESC, rowid DESC LIMIT 1",
            (project_id.to_string(), branch.to_string()),
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("read preview captures of {branch}: {error}"))?;
    let Some(run_id) = latest else {
        return Ok(Vec::new());
    };
    db.query_all(
        "SELECT route_path, route_label, image_uri, ui_tree_hash, commit_id, captured_at \
         FROM preview_captures WHERE run_id = ?1 ORDER BY route_index",
        (run_id,),
        read_capture,
    )
    .await
    .map_err(|error| format!("read preview captures of {branch}: {error}"))
}

/// The UI-tree hash `routes` were last all captured at on this branch: `None`
/// when nothing was captured, or when the last pass misses one of the routes
/// (a route added since is not captured yet).
pub async fn last_captured_hash(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    routes: &[Route],
) -> Result<Option<String>, String> {
    let captures = list_captures(db, project_id, branch).await?;
    let Some(first) = captures.first() else {
        return Ok(None);
    };
    let covered = routes.iter().all(|route| {
        captures.iter().any(|capture| {
            capture.route_path == route.path
                && capture.route_label == route.label
                && capture.ui_tree_hash == first.ui_tree_hash
                && capture.commit_id.is_some()
        })
    });
    Ok(covered.then(|| first.ui_tree_hash.clone()))
}

/// A whole pass over a branch's routes, recorded at once.
#[derive(Debug, Clone)]
pub struct CapturePass {
    pub project_id: String,
    pub branch: String,
    pub issue_id: Option<String>,
    pub commit_id: Option<String>,
    pub ui_tree_hash: String,
    /// Each route, in order, with its stored image.
    pub images: Vec<(Route, String)>,
    pub captured_at: u64,
}

/// Record a pass, replacing the branch's earlier ones in the same write.
pub async fn record_pass(db: &LocalDb, pass: &CapturePass) -> Result<(), String> {
    let pass = pass.clone();
    let run_id = uuid::Uuid::now_v7().to_string();
    db.write(|conn| {
        let pass = pass.clone();
        let run_id = run_id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM preview_captures WHERE project_id = ?1 AND branch = ?2",
                params![pass.project_id.as_str(), pass.branch.as_str()],
            )
            .await?;
            for (index, (route, image_uri)) in pass.images.iter().enumerate() {
                conn.execute(
                    "INSERT INTO preview_captures (id, run_id, project_id, branch, issue_id, \
                     commit_id, ui_tree_hash, route_index, route_path, route_label, image_uri, \
                     captured_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    params![
                        uuid::Uuid::now_v7().to_string(),
                        run_id.as_str(),
                        pass.project_id.as_str(),
                        pass.branch.as_str(),
                        pass.issue_id.as_deref(),
                        pass.commit_id.as_deref(),
                        pass.ui_tree_hash.as_str(),
                        index as i64,
                        route.path.as_str(),
                        route.label.as_str(),
                        image_uri.as_str(),
                        pass.captured_at as i64
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("record preview captures of {}: {error}", pass.branch))
}

// ---------------------------------------------------------------------------
// The capture pass.
// ---------------------------------------------------------------------------

/// How long each step of one route's capture may take.
#[derive(Debug, Clone, Copy)]
pub struct CaptureBudgets {
    /// The host's ack that the hidden webview exists.
    pub open_ack: Duration,
    /// The page's load, through Vite's first compile of the route.
    pub load: Duration,
    /// After the load, for the single-page app to fetch and render.
    pub settle: Duration,
    /// The host's snapshot.
    pub capture: Duration,
}

impl CaptureBudgets {
    pub const LIVE: Self = Self {
        open_ack: Duration::from_secs(5),
        load: Duration::from_secs(60),
        settle: Duration::from_secs(2),
        capture: Duration::from_secs(15),
    };
}

/// What a ready hook's capture did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureOutcome {
    /// The routes are already captured at this UI-tree hash.
    Skipped { ui_tree_hash: String },
    /// Every route was captured and recorded.
    Captured {
        ui_tree_hash: String,
        images: Vec<String>,
    },
    /// The preview is no longer ready at the head the pass started from; the
    /// next ready captures instead. Nothing was recorded.
    Superseded,
    /// The trusted harness failed. No capture pass was recorded; a
    /// `cairn_unavailable` event records the outage.
    Failed(String),
    /// Branch content failed to load or respond: the branch's failure, never
    /// recorded as Cairn being unavailable.
    BranchFailed(String),
}

/// One capture at a time per branch, so two ready hooks in quick succession
/// never both find the hash uncaptured and take it twice.
static BRANCH_LOCKS: LazyLock<StdMutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

fn branch_lock(project_id: &str, branch: &str) -> Arc<tokio::sync::Mutex<()>> {
    BRANCH_LOCKS
        .lock()
        .unwrap()
        .entry(format!("{project_id}\n{branch}"))
        .or_default()
        .clone()
}

/// The ready hook: capture the preview's routes in the background, so
/// readiness never waits on a screenshot, and say in its log tail what
/// happened. A failure is Cairn's own and never fails or stops the preview.
pub(crate) fn spawn_capture(orch: &Orchestrator, preview_id: &str) {
    if is_preview_runner() {
        return;
    }
    let (orch, id) = (orch.clone(), preview_id.to_string());
    cairn_common::task::spawn(async move {
        match capture_if_needed(&orch, &id, CaptureBudgets::LIVE).await {
            CaptureOutcome::Captured {
                ui_tree_hash,
                images,
            } => {
                super::lifecycle::log_line(
                    &id,
                    format!(
                        "[cairn] captured {} route screenshot(s) at UI tree {}",
                        images.len(),
                        short(&ui_tree_hash)
                    ),
                )
                .await;
            }
            CaptureOutcome::Failed(reason) => {
                tracing::warn!(preview = %id, %reason, "preview screenshots were not taken");
                super::lifecycle::log_line(
                    &id,
                    format!(
                        "[cairn] screenshots not taken, a Cairn failure and not the branch's: {reason}"
                    ),
                )
                .await;
            }
            CaptureOutcome::BranchFailed(reason) => {
                super::lifecycle::log_line(
                    &id,
                    format!("[branch] screenshots not taken: {reason}"),
                )
                .await;
            }
            CaptureOutcome::Skipped { .. } | CaptureOutcome::Superseded => {}
        }
    });
}

fn short(hash: &str) -> &str {
    &hash[..hash.len().min(12)]
}

/// Capture the preview's routes unless they are already captured at its
/// head's UI-tree hash.
pub(crate) async fn capture_if_needed(
    orch: &Orchestrator,
    preview_id: &str,
    budgets: CaptureBudgets,
) -> CaptureOutcome {
    let db = &orch.db.local;
    let record = match store::load_by_id(db, preview_id).await {
        Ok(Some(record)) if record.state == "ready" => record,
        Ok(_) => return CaptureOutcome::Superseded,
        Err(error) => return CaptureOutcome::Failed(error),
    };
    if record.routes.is_empty() {
        // Naming routes is the branch's obligation, not a harness outage.
        return CaptureOutcome::Superseded;
    }
    let lock = branch_lock(&record.project_id, &record.branch);
    let _one_at_a_time = lock.lock().await;
    let outcome = capture_record(orch, preview_id, budgets, &record).await;
    if let CaptureOutcome::Failed(reason) = &outcome {
        let (source, actor) = super::lifecycle::capture_event_context(preview_id).await;
        if let Err(error) =
            store::record_capture_failure(db, &record, reason, source.as_str(), actor, now_ms())
                .await
        {
            tracing::warn!(%error, preview = preview_id, "could not persist capture failure");
        } else {
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "preview_events", "projectId": record.project_id}),
            );
        }
    } else if matches!(
        outcome,
        CaptureOutcome::Captured { .. }
            | CaptureOutcome::Skipped { .. }
            | CaptureOutcome::BranchFailed(_)
    ) {
        if let Err(error) = store::clear_capture_failure(db, &record).await {
            tracing::warn!(%error, preview = preview_id, "could not clear capture failure");
        } else {
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "preview_captures", "projectId": record.project_id}),
            );
        }
    }
    outcome
}

async fn capture_record(
    orch: &Orchestrator,
    preview_id: &str,
    budgets: CaptureBudgets,
    record: &store::PreviewRecord,
) -> CaptureOutcome {
    let db = &orch.db.local;
    let (Some(commit), Some(url)) = (record.commit_id.clone(), record.url.clone()) else {
        return CaptureOutcome::Failed("the ready preview names no commit or URL".into());
    };
    let project = match project_of(db, &record.project_id, record.issue_id.as_deref()).await {
        Ok(project) => project,
        Err(error) => return CaptureOutcome::Failed(error),
    };
    let ui_tree_hash = match ui_tree_hash_at(&project.repo, &commit) {
        Ok(hash) => hash,
        Err(error) => {
            return CaptureOutcome::Failed(format!("reading the UI-tree hash of {commit}: {error}"))
        }
    };
    let last =
        match last_captured_hash(db, &record.project_id, &record.branch, &record.routes).await {
            Ok(last) => last,
            Err(error) => return CaptureOutcome::Failed(error),
        };
    if !needs_capture(last.as_deref(), &ui_tree_hash) {
        return CaptureOutcome::Skipped { ui_tree_hash };
    }
    let Some(tx) = orch.browser_command_tx.as_ref() else {
        return CaptureOutcome::Failed(
            "this runner has no webview layer (it is headless), so the routes cannot be loaded and captured".into(),
        );
    };

    let mut pngs = Vec::with_capacity(record.routes.len());
    for route in &record.routes {
        let target = route_url(&url, &route.path);
        match capture_route(orch, tx, &target, budgets).await {
            Ok(png) => pngs.push(png),
            Err(RouteFailure::Harness(error)) => {
                return CaptureOutcome::Failed(format!("route {} ({target}): {error}", route.label))
            }
            Err(RouteFailure::Branch(error)) => {
                return CaptureOutcome::BranchFailed(format!(
                    "route {} ({target}): {error}",
                    route.label
                ))
            }
        }
    }

    // The head may have moved while the routes loaded: what was captured is
    // then not provably the hash's, and that head's own ready captures it.
    match store::load_by_id(db, preview_id).await {
        Ok(Some(now)) if now.state == "ready" && now.commit_id.as_deref() == Some(&commit) => {}
        _ => return CaptureOutcome::Superseded,
    }

    let images_db = orch.db.for_project(&project.key).await;
    let scope = AttachmentScope::new(record.project_id.clone(), project.key.clone())
        .in_issue(project.issue_number);
    let mut images = Vec::with_capacity(pngs.len());
    for (route, png) in record.routes.iter().zip(pngs) {
        match store_attachment_bytes(
            &images_db,
            &scope,
            png,
            &format!("preview-{}.png", route.label),
            Some("image/png"),
            &AttachmentProvenance::default(),
        )
        .await
        {
            Ok(stored) => images.push((route.clone(), stored.uri)),
            Err(error) => {
                return CaptureOutcome::Failed(format!(
                    "storing the screenshot of route {}: {error}",
                    route.label
                ))
            }
        }
    }
    let pass = CapturePass {
        project_id: record.project_id.clone(),
        branch: record.branch.clone(),
        issue_id: record.issue_id.clone(),
        commit_id: Some(commit),
        ui_tree_hash: ui_tree_hash.clone(),
        images,
        captured_at: now_ms(),
    };
    if let Err(error) = record_pass(db, &pass).await {
        return CaptureOutcome::Failed(error);
    }
    CaptureOutcome::Captured {
        ui_tree_hash,
        images: pass.images.into_iter().map(|(_, uri)| uri).collect(),
    }
}

/// Closes a capture's webview on every exit path.
struct CloseOnDrop {
    tx: BrowserCommandTx,
    id: String,
    label: String,
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        let _ = self.tx.send(BrowserCommand::Close {
            id: std::mem::take(&mut self.id),
            label: std::mem::take(&mut self.label),
        });
    }
}

enum RouteFailure {
    Harness(String),
    Branch(String),
}

/// Load `url` in a fresh hidden webview, wait for it to load and settle, and
/// return its PNG. The webview is closed whatever happens.
async fn capture_route(
    orch: &Orchestrator,
    tx: &BrowserCommandTx,
    url: &str,
    budgets: CaptureBudgets,
) -> Result<Vec<u8>, RouteFailure> {
    let id = format!("preview-capture-{}", uuid::Uuid::new_v4());
    let label = format!("browser:{id}");
    let _close = CloseOnDrop {
        tx: tx.clone(),
        id: id.clone(),
        label: label.clone(),
    };
    // Subscribed before the open, so a fast load cannot race the wait.
    let mut nav = orch.browser_nav_events.subscribe();
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut replies = orch.browser_bridge_responses.subscribe();
    tx.send(BrowserCommand::OpenForRead {
        id: id.clone(),
        label: label.clone(),
        url: Some(url.to_string()),
        request_id: request_id.clone(),
    })
    .map_err(|_| RouteFailure::Harness("the host webview command channel is closed".into()))?;
    let ack = tokio::time::timeout(budgets.open_ack, async {
        loop {
            match replies.recv().await {
                Ok((reply_id, _)) if reply_id == request_id => return Ok(()),
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return Err(RouteFailure::Harness(
                        "the host reply channel is closed".into(),
                    ))
                }
            }
        }
    })
    .await
    .map_err(|_| RouteFailure::Harness("the host did not acknowledge the webview".into()))?;
    ack?;
    // A hidden webview's timers and frames are throttled; holding it realized
    // off-screen lets the app render before the snapshot.
    let _priming = RenderPrimingGuard::begin(tx, &id);
    if browsers::await_browser_nav(&mut nav, &id, budgets.load, true)
        .await
        .is_none()
    {
        return Err(RouteFailure::Branch(format!(
            "the page did not finish loading within {} s",
            budgets.load.as_secs()
        )));
    }
    tokio::time::sleep(budgets.settle).await;
    // Once branch content runs it can stall the renderer and snapshot. A
    // timeout or an untyped snapshot error is not proof of a host outage.
    let data = browsers::capture_browser_png(
        orch.browser_command_tx.as_ref(),
        &orch.browser_bridge_responses,
        &id,
        budgets.capture,
    )
    .await
    .map_err(RouteFailure::Branch)?;
    base64::engine::general_purpose::STANDARD
        .decode(data)
        .map_err(|error| {
            RouteFailure::Harness(format!("the host's snapshot was not base64: {error}"))
        })
}

/// A route's address on the preview's origin.
fn route_url(origin: &str, path: &str) -> String {
    let origin = origin.trim_end_matches('/');
    if path.starts_with('/') {
        format!("{origin}{path}")
    } else {
        format!("{origin}/{path}")
    }
}

struct ProjectContext {
    repo: PathBuf,
    key: String,
    issue_number: Option<i32>,
}

async fn project_of(
    db: &LocalDb,
    project_id: &str,
    issue_id: Option<&str>,
) -> Result<ProjectContext, String> {
    let row = db
        .query_opt(
            "SELECT p.repo_path, p.key, (SELECT number FROM issues WHERE id = ?2) \
             FROM projects p WHERE p.id = ?1",
            (
                project_id.to_string(),
                issue_id.unwrap_or_default().to_string(),
            ),
            |row| Ok((row.opt_text(0)?, row.text(1)?, row.opt_i64(2)?)),
        )
        .await
        .map_err(|error| format!("reading project {project_id}: {error}"))?
        .ok_or_else(|| format!("no project {project_id}"))?;
    let repo = row
        .0
        .filter(|path| !path.is_empty())
        .ok_or_else(|| format!("project {project_id} has no local repository"))?;
    Ok(ProjectContext {
        repo: PathBuf::from(repo),
        key: row.1,
        issue_number: row.2.and_then(|number| i32::try_from(number).ok()),
    })
}

fn ui_tree_hash_at(repo: &Path, commit: &str) -> Result<String, String> {
    let store = cairn_core_base::storage::ObjectStore::new(repo, None)
        .map_err(|error| format!("opening the object store: {error}"))?;
    select::ui_tree_hash(&store, commit)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests;
