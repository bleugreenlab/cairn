pub use cairn_common::desktop_protocol::{BrowserCommand, BrowserNavReport, NavPhase};
use std::time::Duration;

use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;

use crate::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrowserHost {
    Here,
    OtherMachine,
    Absent,
}

pub type BrowserHostProbe = std::sync::Arc<dyn Fn() -> BrowserHost + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobBrowser {
    pub id: String,
    pub job_id: Option<String>,
    pub project_id: Option<String>,
    pub slug: String,
    pub webview_label: String,
    pub url: Option<String>,
    pub title: Option<String>,
    pub status: String,
    pub created_at: i64,
    pub closed_at: Option<i64>,
    pub last_active_at: Option<i64>,
}

pub const STATUS_OPEN: &str = "open";
pub const STATUS_CLOSED: &str = "closed";

fn fresh_webview_label(browser_id: &str) -> String {
    format!("browser:{browser_id}:{}", uuid::Uuid::new_v4())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrowserScope {
    Job(String),
    Project(String),
}

impl JobBrowser {
    pub fn new(scope: &BrowserScope, slug: &str, url: Option<String>, now: i64) -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        let webview_label = fresh_webview_label(&id);
        let (job_id, project_id) = match scope {
            BrowserScope::Job(job_id) => (Some(job_id.clone()), None),
            BrowserScope::Project(project_id) => (None, Some(project_id.clone())),
        };
        Self {
            id,
            job_id,
            project_id,
            slug: slug.to_string(),
            webview_label,
            url,
            title: None,
            status: STATUS_OPEN.to_string(),
            created_at: now,
            closed_at: None,
            // WHY: Agent-driven creation must not take the user's focus-following alias.
            last_active_at: None,
        }
    }
}

const BROWSER_SELECT: &str = "
    SELECT id, job_id, project_id, slug, webview_label, url, title, status,
           created_at, closed_at, last_active_at
    FROM job_browsers";

fn browser_from_row(row: &cairn_db::turso::Row) -> DbResult<JobBrowser> {
    Ok(JobBrowser {
        id: row.text(0)?,
        job_id: row.opt_text(1)?,
        project_id: row.opt_text(2)?,
        slug: row.text(3)?,
        webview_label: row.text(4)?,
        url: row.opt_text(5)?,
        title: row.opt_text(6)?,
        status: row.text(7)?,
        created_at: row.i64(8)?,
        closed_at: row.opt_i64(9)?,
        last_active_at: row.opt_i64(10)?,
    })
}

pub async fn insert_browser(db: &LocalDb, browser: JobBrowser) -> Result<(), String> {
    db.write(|conn| {
        let browser = browser.clone();
        Box::pin(async move {
            conn.execute(
                "
                INSERT INTO job_browsers (
                    id, job_id, project_id, slug, webview_label, url, title,
                    status, created_at, closed_at, last_active_at
                )
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                ",
                params![
                    browser.id.as_str(),
                    browser.job_id.as_deref(),
                    browser.project_id.as_deref(),
                    browser.slug.as_str(),
                    browser.webview_label.as_str(),
                    browser.url.as_deref(),
                    browser.title.as_deref(),
                    browser.status.as_str(),
                    browser.created_at,
                    browser.closed_at,
                    browser.last_active_at
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_browsers_by_scope(
    db: &LocalDb,
    scope: BrowserScope,
) -> Result<Vec<JobBrowser>, String> {
    db.read(|conn| {
        let scope = scope.clone();
        Box::pin(async move {
            let (where_clause, key) = match &scope {
                BrowserScope::Job(job_id) => ("WHERE job_id = ?1", job_id.clone()),
                BrowserScope::Project(project_id) => (
                    "WHERE project_id = ?1 AND job_id IS NULL",
                    project_id.clone(),
                ),
            };
            let sql = format!("{BROWSER_SELECT} {where_clause} ORDER BY created_at ASC");
            let mut rows = conn.query(&sql, params![key.as_str()]).await?;
            let mut browsers = Vec::new();
            while let Some(row) = rows.next().await? {
                browsers.push(browser_from_row(&row)?);
            }
            Ok(browsers)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_running_browsers(db: &LocalDb) -> Result<Vec<JobBrowser>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let sql = format!("{BROWSER_SELECT} WHERE status = ?1 ORDER BY created_at ASC");
            let mut rows = conn.query(&sql, params![STATUS_OPEN]).await?;
            let mut browsers = Vec::new();
            while let Some(row) = rows.next().await? {
                browsers.push(browser_from_row(&row)?);
            }
            Ok(browsers)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn get_browser(db: &LocalDb, id: &str) -> Result<Option<JobBrowser>, String> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let sql = format!("{BROWSER_SELECT} WHERE id = ?1 LIMIT 1");
            let mut rows = conn.query(&sql, params![id.as_str()]).await?;
            rows.next()
                .await?
                .map(|row| browser_from_row(&row))
                .transpose()
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn find_browser_by_scope_and_slug(
    db: &LocalDb,
    scope: BrowserScope,
    slug: &str,
) -> Result<Option<JobBrowser>, String> {
    let slug = slug.to_string();
    db.read(|conn| {
        let scope = scope.clone();
        let slug = slug.clone();
        Box::pin(async move {
            let (where_clause, key) = match &scope {
                BrowserScope::Job(job_id) => ("WHERE job_id = ?1 AND slug = ?2", job_id.clone()),
                BrowserScope::Project(project_id) => (
                    "WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2",
                    project_id.clone(),
                ),
            };
            let sql = format!("{BROWSER_SELECT} {where_clause} LIMIT 1");
            let mut rows = conn
                .query(&sql, params![key.as_str(), slug.as_str()])
                .await?;
            rows.next()
                .await?
                .map(|row| browser_from_row(&row))
                .transpose()
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn find_most_recently_active_open_browser(
    db: &LocalDb,
    scope: BrowserScope,
) -> Result<Option<JobBrowser>, String> {
    db.read(|conn| {
        let scope = scope.clone();
        Box::pin(async move {
            let (where_clause, key) = match &scope {
                BrowserScope::Job(job_id) => ("WHERE job_id = ?1", job_id.clone()),
                BrowserScope::Project(project_id) => (
                    "WHERE project_id = ?1 AND job_id IS NULL",
                    project_id.clone(),
                ),
            };
            let sql = format!(
                "{BROWSER_SELECT} {where_clause} AND status = '{STATUS_OPEN}' \
                 AND last_active_at IS NOT NULL \
                 ORDER BY last_active_at DESC, created_at DESC LIMIT 1"
            );
            let mut rows = conn.query(&sql, params![key.as_str()]).await?;
            rows.next()
                .await?
                .map(|row| browser_from_row(&row))
                .transpose()
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn touch_browser_active(db: &LocalDb, id: &str, now: i64) -> Result<(), String> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE job_browsers SET last_active_at = ?1 WHERE id = ?2",
                params![now, id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn ensure_open_browser(
    db: &LocalDb,
    scope: BrowserScope,
    slug: &str,
    url: Option<String>,
    now: i64,
) -> Result<(JobBrowser, bool), String> {
    let slug = slug.to_string();
    db.write(|conn| {
        let scope = scope.clone();
        let slug = slug.clone();
        let url = url.clone();
        Box::pin(async move {
            let (where_clause, key) = match &scope {
                BrowserScope::Job(job_id) => ("WHERE job_id = ?1 AND slug = ?2", job_id.clone()),
                BrowserScope::Project(project_id) => (
                    "WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2",
                    project_id.clone(),
                ),
            };
            let select = format!("{BROWSER_SELECT} {where_clause} LIMIT 1");
            let mut rows = conn
                .query(&select, params![key.as_str(), slug.as_str()])
                .await?;
            let existing = rows
                .next()
                .await?
                .map(|row| browser_from_row(&row))
                .transpose()?;
            drop(rows);

            match existing {
                Some(mut browser) => {
                    let webview_label = if browser.status == STATUS_CLOSED {
                        fresh_webview_label(&browser.id)
                    } else {
                        browser.webview_label.clone()
                    };
                    conn.execute(
                        "UPDATE job_browsers
                         SET status = ?1, closed_at = NULL, url = COALESCE(?2, url), webview_label = ?3
                         WHERE id = ?4",
                        params![
                            STATUS_OPEN,
                            url.as_deref(),
                            webview_label.as_str(),
                            browser.id.as_str()
                        ],
                    )
                    .await?;
                    browser.status = STATUS_OPEN.to_string();
                    browser.closed_at = None;
                    browser.webview_label = webview_label;
                    if url.is_some() {
                        browser.url = url.clone();
                    }
                    Ok((browser, false))
                }
                None => {
                    let browser = JobBrowser::new(&scope, &slug, url.clone(), now);
                    conn.execute(
                        "
                        INSERT INTO job_browsers (
                            id, job_id, project_id, slug, webview_label, url, title,
                            status, created_at, closed_at, last_active_at
                        )
                        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                        ",
                        params![
                            browser.id.as_str(),
                            browser.job_id.as_deref(),
                            browser.project_id.as_deref(),
                            browser.slug.as_str(),
                            browser.webview_label.as_str(),
                            browser.url.as_deref(),
                            browser.title.as_deref(),
                            browser.status.as_str(),
                            browser.created_at,
                            browser.closed_at,
                            browser.last_active_at
                        ],
                    )
                    .await?;
                    Ok((browser, true))
                }
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn update_browser_url_title(
    db: &LocalDb,
    id: &str,
    url: Option<String>,
    title: Option<String>,
    status: Option<String>,
) -> Result<(), String> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        let url = url.clone();
        let title = title.clone();
        let status = status.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE job_browsers
                 SET url = COALESCE(?1, url),
                     title = COALESCE(?2, title),
                     status = COALESCE(?3, status)
                 WHERE id = ?4",
                params![
                    url.as_deref(),
                    title.as_deref(),
                    status.as_deref(),
                    id.as_str()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn mark_browser_closed(db: &LocalDb, id: &str, now: i64) -> Result<(), String> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE job_browsers SET status = ?1, closed_at = ?2 WHERE id = ?3",
                params![STATUS_CLOSED, now, id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn delete_browser(db: &LocalDb, id: &str) -> Result<(), String> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM job_browsers WHERE id = ?1",
                params![id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_running_browsers_for_jobs(
    db: &LocalDb,
    job_ids: &[String],
) -> Result<Vec<JobBrowser>, String> {
    if job_ids.is_empty() {
        return Ok(Vec::new());
    }
    let job_ids = job_ids.to_vec();
    db.read(|conn| {
        let job_ids = job_ids.clone();
        Box::pin(async move {
            let placeholders = (1..=job_ids.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "{BROWSER_SELECT} WHERE job_id IN ({placeholders}) AND status = '{STATUS_OPEN}' ORDER BY created_at ASC"
            );
            let params: Vec<cairn_db::turso::Value> = job_ids
                .iter()
                .map(|id| cairn_db::turso::Value::Text(id.clone()))
                .collect();
            let mut rows = conn.query(&sql, params).await?;
            let mut browsers = Vec::new();
            while let Some(row) = rows.next().await? {
                browsers.push(browser_from_row(&row)?);
            }
            Ok(browsers)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_open_browsers_of_ended_jobs(db: &LocalDb) -> Result<Vec<JobBrowser>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let sql = format!(
                "{BROWSER_SELECT} WHERE status = ?1 AND job_id IN (
                     SELECT id FROM jobs WHERE status IN ('complete', 'failed', 'cancelled')
                 ) ORDER BY created_at ASC"
            );
            let mut rows = conn.query(&sql, params![STATUS_OPEN]).await?;
            let mut browsers = Vec::new();
            while let Some(row) = rows.next().await? {
                browsers.push(browser_from_row(&row)?);
            }
            Ok(browsers)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub fn release_live_browser(
    network: &crate::browser_network::BrowserNetworkArchive,
    command_tx: Option<&BrowserCommandTx>,
    browser: &JobBrowser,
) {
    network.clear(&browser.id);
    if let Some(tx) = command_tx {
        let _ = tx.send(BrowserCommand::Close {
            id: browser.id.clone(),
            label: browser.webview_label.clone(),
        });
    }
}

pub async fn close_browsers_of_ended_jobs(
    local: &LocalDb,
    network: &crate::browser_network::BrowserNetworkArchive,
    command_tx: Option<&BrowserCommandTx>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
) -> Result<usize, String> {
    let ended = list_open_browsers_of_ended_jobs(local).await?;
    if ended.is_empty() {
        return Ok(0);
    }
    let now = chrono::Utc::now().timestamp();
    for browser in &ended {
        mark_browser_closed(local, &browser.id, now).await?;
        release_live_browser(network, command_tx, browser);
    }
    let _ = emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_browsers", "action": "update"}),
    );
    Ok(ended.len())
}

pub async fn delete_all_browser_rows_for_jobs(
    db: &LocalDb,
    job_ids: &[String],
) -> Result<(), String> {
    if job_ids.is_empty() {
        return Ok(());
    }
    let job_ids = job_ids.to_vec();
    db.write(|conn| {
        let job_ids = job_ids.clone();
        Box::pin(async move {
            let placeholders = (1..=job_ids.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("DELETE FROM job_browsers WHERE job_id IN ({placeholders})");
            let params: Vec<cairn_db::turso::Value> = job_ids
                .iter()
                .map(|id| cairn_db::turso::Value::Text(id.clone()))
                .collect();
            conn.execute(&sql, params).await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserNavEvent {
    pub browser_id: String,
    pub url: String,
    pub phase: NavPhase,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserRefusal {
    pub url: String,
    pub reason: String,
}

impl std::fmt::Display for BrowserRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "The browser refused to open {}: {}",
            self.url, self.reason
        )
    }
}

pub type BrowserCommandTx = tokio::sync::mpsc::UnboundedSender<BrowserCommand>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BridgeFormat {
    Markdown,
    Text,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnnotationMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    classes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aria_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub href: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    has_value: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_hint: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnnotationWire {
    id: String,
    selector: String,
    snippet: String,
    comment: String,
    number: i64,
    #[serde(default)]
    meta: AnnotationMeta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum BridgeRequest {
    Extract {
        format: BridgeFormat,
    },
    Click {
        #[serde(skip_serializing_if = "Option::is_none")]
        selector: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
    },
    Type {
        #[serde(skip_serializing_if = "Option::is_none")]
        selector: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        value: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        submit: Option<bool>,
    },
    Select {
        #[serde(skip_serializing_if = "Option::is_none")]
        selector: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        value: String,
    },
    Drag {
        #[serde(skip_serializing_if = "Option::is_none")]
        selector: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        #[serde(rename = "toSelector", skip_serializing_if = "Option::is_none")]
        to_selector: Option<String>,
        #[serde(rename = "toText", skip_serializing_if = "Option::is_none")]
        to_text: Option<String>,
        #[serde(rename = "toHandle", skip_serializing_if = "Option::is_none")]
        to_handle: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        mode: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        steps: Option<u32>,
        #[serde(rename = "delayMs", skip_serializing_if = "Option::is_none")]
        delay_ms: Option<u64>,
    },
    Scroll {
        #[serde(skip_serializing_if = "Option::is_none")]
        selector: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        to: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        by: Option<i64>,
    },
    WaitFor {
        selector: String,
        #[serde(rename = "timeoutMs")]
        timeout_ms: u64,
    },
    SetAnnotateMode {
        enabled: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        token: Option<String>,
    },
    RenderAnnotations {
        annotations: Vec<AnnotationWire>,
    },
    GetConsole {
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
    ListInteractive {
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveElement {
    #[serde(rename = "ref")]
    pub ref_: String,
    pub selector: String,
    pub snippet: String,
    #[serde(default)]
    pub meta: AnnotationMeta,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsoleEntry {
    pub ts: i64,
    pub level: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct BridgeResponse {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub matched: Option<bool>,
    #[serde(default)]
    pub found: Option<bool>,
    #[serde(default, rename = "timedOut")]
    pub timed_out: Option<bool>,
    #[serde(default)]
    pub logs: Option<Vec<ConsoleEntry>>,
    #[serde(default)]
    pub elements: Option<Vec<InteractiveElement>>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub accepted: Option<bool>,
    #[serde(default)]
    pub label: Option<String>,
}

pub struct RenderPrimingGuard<'a> {
    tx: &'a BrowserCommandTx,
    id: String,
}

impl<'a> RenderPrimingGuard<'a> {
    pub fn begin(tx: &'a BrowserCommandTx, id: &str) -> Self {
        let _ = tx.send(BrowserCommand::BeginRenderPriming { id: id.to_string() });
        Self {
            tx,
            id: id.to_string(),
        }
    }
}

impl Drop for RenderPrimingGuard<'_> {
    fn drop(&mut self) {
        let _ = self.tx.send(BrowserCommand::EndRenderPriming {
            id: self.id.clone(),
        });
    }
}

pub async fn dispatch_browser_bridge(
    command_tx: Option<&BrowserCommandTx>,
    responses: &tokio::sync::broadcast::Sender<(String, String)>,
    browser_id: &str,
    request: &BridgeRequest,
    timeout: Duration,
) -> Result<BridgeResponse, String> {
    let tx =
        command_tx.ok_or_else(|| "no live webview on this host (headless/server)".to_string())?;
    let request_json = serde_json::to_string(request)
        .map_err(|error| format!("failed to encode bridge request: {error}"))?;
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut rx = responses.subscribe();
    // WHY: A background pane needs an offscreen render hold to pump frames and reply. The host drains Begin before Bridge.
    let _priming = RenderPrimingGuard::begin(tx, browser_id);
    tx.send(BrowserCommand::Bridge {
        id: browser_id.to_string(),
        request_id: request_id.clone(),
        request_json,
    })
    .map_err(|error| format!("failed to dispatch bridge command: {error}"))?;

    let payload = tokio::time::timeout(timeout, async {
        loop {
            match rx.recv().await {
                Ok((resp_id, payload)) if resp_id == request_id => return Ok(payload),
                Ok(_) => continue,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return Err("browser bridge channel closed".to_string()),
            }
        }
    })
    .await
    .map_err(|_| {
        "browser bridge timed out waiting for the page (is the webview live and loaded?)"
            .to_string()
    })??;

    serde_json::from_str::<BridgeResponse>(&payload)
        .map_err(|error| format!("invalid bridge response from page: {error}"))
}

async fn await_host_reply(
    rx: &mut tokio::sync::broadcast::Receiver<(String, String)>,
    request_id: &str,
    timeout: Duration,
) -> Option<Result<String, String>> {
    tokio::time::timeout(timeout, async {
        loop {
            match rx.recv().await {
                Ok((resp_id, payload)) if resp_id == request_id => return Ok(payload),
                Ok(_) => continue,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return Err("browser reply channel closed".to_string()),
            }
        }
    })
    .await
    .ok()
}

pub async fn open_webview_for_read(
    command_tx: Option<&BrowserCommandTx>,
    responses: &tokio::sync::broadcast::Sender<(String, String)>,
    id: &str,
    label: &str,
    url: Option<String>,
    ack_timeout: Duration,
) {
    let Some(tx) = command_tx else {
        return;
    };
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut rx = responses.subscribe();
    if tx
        .send(BrowserCommand::OpenForRead {
            id: id.to_string(),
            label: label.to_string(),
            url,
            request_id: request_id.clone(),
        })
        .is_err()
    {
        return;
    }
    let _ = await_host_reply(&mut rx, &request_id, ack_timeout).await;
}

pub async fn await_browser_nav(
    rx: &mut tokio::sync::broadcast::Receiver<BrowserNavEvent>,
    browser_id: &str,
    timeout: Duration,
    require_finished: bool,
) -> Option<String> {
    tokio::time::timeout(timeout, async {
        loop {
            match rx.recv().await {
                Ok(event) if event.phase == NavPhase::ActionRefused => continue,
                Ok(event) if event.browser_id == browser_id && event.phase == NavPhase::Refused => {
                    return None
                }
                Ok(event)
                    if event.browser_id == browser_id
                        && (!require_finished || event.phase == NavPhase::Finished) =>
                {
                    return Some(event.url)
                }
                Ok(_) => continue,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return None,
            }
        }
    })
    .await
    .ok()
    .flatten()
}

#[derive(Debug, Clone, Default, Deserialize)]
struct CaptureReply {
    #[serde(default)]
    ok: bool,
    #[serde(default, rename = "dataB64")]
    data_b64: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

pub async fn capture_browser_png(
    command_tx: Option<&BrowserCommandTx>,
    responses: &tokio::sync::broadcast::Sender<(String, String)>,
    browser_id: &str,
    timeout: Duration,
) -> Result<String, String> {
    let tx =
        command_tx.ok_or_else(|| "no live webview on this host (headless/server)".to_string())?;
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut rx = responses.subscribe();
    tx.send(BrowserCommand::Capture {
        id: browser_id.to_string(),
        request_id: request_id.clone(),
    })
    .map_err(|error| format!("failed to dispatch capture command: {error}"))?;

    let payload = await_host_reply(&mut rx, &request_id, timeout)
        .await
        .ok_or_else(|| {
            "browser capture timed out waiting for the host snapshot (is the webview live?)"
                .to_string()
        })??;

    let reply: CaptureReply = serde_json::from_str(&payload)
        .map_err(|error| format!("invalid capture reply from host: {error}"))?;
    if reply.ok {
        reply
            .data_b64
            .ok_or_else(|| "capture reply was ok but carried no image data".to_string())
    } else {
        Err(reply
            .error
            .unwrap_or_else(|| "unknown capture error".to_string()))
    }
}

// WHY: The desktop extracts after the render budget expires; leave time for extraction and the round trip.
const RENDER_GRACE: Duration = Duration::from_secs(3);

const MIN_RENDER_BUDGET: Duration = Duration::from_secs(2);

// WHY: Match the desktop pool's two slots so extra callers wait within their deadline instead of being refused.
static RENDER_PERMITS: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(2));

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderFor<'a> {
    Shell,
    Challenge { title: Option<&'a str> },
}

// WHY: Measured cold shell loads and data fetches settle in 1.4–3.1s.
const SHELL_RENDER_CAP: Duration = Duration::from_secs(10);

// WHY: Measured non-interactive checks took 9.9–13.4s; only detected checks get the longer wait.
const CHALLENGE_RENDER_CAP: Duration = Duration::from_secs(15);

impl RenderFor<'_> {
    pub fn cap(self) -> Duration {
        match self {
            RenderFor::Shell => SHELL_RENDER_CAP,
            RenderFor::Challenge { .. } => CHALLENGE_RENDER_CAP,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RenderedPage {
    pub html: String,
    pub url: String,
    pub settled: bool,
    pub elapsed_ms: u64,
    pub cold: bool,
    pub blocked_loads: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenderUnavailable {
    NoDesktop,
    NotConnected,
    Unsupported,
    Busy,
    Crashed,
    IsolationUnavailable,
    LoadFailed(String),
    Timeout,
    Failed(String),
}

impl std::fmt::Display for RenderUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoDesktop => f.write_str("this host has no desktop app (headless or server)"),
            Self::NotConnected => f.write_str(cairn_common::desktop_protocol::NO_BROWSER_HOST),
            Self::Unsupported => {
                f.write_str("rendering needs the macOS desktop app, and this one is not")
            }
            Self::Busy => f.write_str("every render slot stayed busy"),
            Self::Crashed => f.write_str(
                "the page's web content process crashed (the next read rebuilds the renderer)",
            ),
            Self::IsolationUnavailable => f.write_str(
                "the renderer's network isolation could not be installed, so nothing was rendered",
            ),
            Self::LoadFailed(error) => write!(f, "the page did not load ({error})"),
            Self::Timeout => f.write_str("the desktop app did not answer in time"),
            Self::Failed(error) => f.write_str(error),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RenderReply {
    #[serde(default)]
    ok: bool,
    html: Option<String>,
    url: Option<String>,
    #[serde(default)]
    settled: bool,
    #[serde(default)]
    elapsed_ms: u64,
    #[serde(default)]
    cold: bool,
    #[serde(default)]
    blocked_loads: u32,
    cause: Option<String>,
    error: Option<String>,
}

pub async fn render_page(
    command_tx: Option<&BrowserCommandTx>,
    responses: &tokio::sync::broadcast::Sender<(String, String)>,
    url: &str,
    reason: RenderFor<'_>,
) -> Result<RenderedPage, RenderUnavailable> {
    let budget = reason.cap();
    let hold_while_title = match reason {
        RenderFor::Challenge { title } => title,
        RenderFor::Shell => None,
    };
    let tx = command_tx.ok_or(RenderUnavailable::NoDesktop)?;
    let deadline = tokio::time::Instant::now() + budget + RENDER_GRACE;
    let _permit = tokio::time::timeout_at(deadline, RENDER_PERMITS.acquire())
        .await
        .map_err(|_| RenderUnavailable::Busy)?
        .map_err(|_| RenderUnavailable::Busy)?;
    let remaining = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .saturating_sub(RENDER_GRACE);
    if remaining < MIN_RENDER_BUDGET {
        return Err(RenderUnavailable::Busy);
    }
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut rx = responses.subscribe();
    tx.send(BrowserCommand::RenderPage {
        request_id: request_id.clone(),
        url: url.to_string(),
        budget_ms: remaining.as_millis() as u64,
        hold_while_title: hold_while_title.map(str::to_owned),
    })
    .map_err(|_| RenderUnavailable::NoDesktop)?;
    let payload = tokio::time::timeout_at(deadline, async {
        loop {
            match rx.recv().await {
                Ok((id, payload)) if id == request_id => return Ok(payload),
                Ok(_) | Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => {
                    return Err(RenderUnavailable::Failed(
                        "the browser reply channel closed".to_string(),
                    ))
                }
            }
        }
    })
    .await
    .map_err(|_| RenderUnavailable::Timeout)??;
    let reply: RenderReply = serde_json::from_str(&payload).map_err(|error| {
        RenderUnavailable::Failed(format!("the desktop's render reply did not parse: {error}"))
    })?;
    if reply.ok {
        return Ok(RenderedPage {
            html: reply.html.unwrap_or_default(),
            url: reply.url.unwrap_or_else(|| url.to_string()),
            settled: reply.settled,
            elapsed_ms: reply.elapsed_ms,
            cold: reply.cold,
            blocked_loads: reply.blocked_loads,
        });
    }
    let error = reply.error.unwrap_or_default();
    Err(match reply.cause.as_deref() {
        Some("busy") => RenderUnavailable::Busy,
        Some("crashed") => RenderUnavailable::Crashed,
        Some("unsupported") => RenderUnavailable::Unsupported,
        Some("isolation_unavailable") => RenderUnavailable::IsolationUnavailable,
        Some("load_failed") => RenderUnavailable::LoadFailed(error),
        Some("timeout") => RenderUnavailable::Timeout,
        None if error == cairn_common::desktop_protocol::NO_BROWSER_HOST => {
            RenderUnavailable::NotConnected
        }
        _ => RenderUnavailable::Failed(error),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::LocalDb;
    use tempfile::tempdir;

    async fn test_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("browsers-crud.db"))
            .await
            .unwrap();
        db
    }

    async fn seed_project(db: &LocalDb, project_id: &str) {
        let project_id = project_id.to_string();
        db.write(|conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES (?1, 'default', 'Browsers', 'brw', '/tmp/brw', 1, 1)",
                    params![project_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn runner_restart_restores_open_browser_capture_generation() {
        let db = test_db().await;
        seed_project(&db, "p-restart").await;
        let scope = BrowserScope::Project("p-restart".to_string());
        let (browser, _) = ensure_open_browser(&db, scope, "main", None, 10)
            .await
            .unwrap();

        let archive = crate::browser_network::BrowserNetworkArchive::default();
        assert_eq!(
            crate::browser_network::restore_open_generations(&db, &archive)
                .await
                .unwrap(),
            1
        );
        archive
            .insert_json_for_generation(
                &browser.id,
                &browser.webview_label,
                r#"{"id":"restart-1","ts":1,"method":"GET","url":"https://example.test/data"}"#,
                &cairn_common::security::sanitize::RedactionPolicy::default(),
            )
            .unwrap();
        assert!(archive.get(&browser.id, "restart-1").is_some());
    }

    #[tokio::test]
    async fn reopening_rotates_the_webview_generation_label() {
        let db = test_db().await;
        seed_project(&db, "p-reopen").await;
        let scope = BrowserScope::Project("p-reopen".to_string());
        let (opened, inserted) = ensure_open_browser(&db, scope.clone(), "main", None, 10)
            .await
            .unwrap();
        assert!(inserted);
        mark_browser_closed(&db, &opened.id, 11).await.unwrap();
        let (reopened, inserted) = ensure_open_browser(&db, scope, "main", None, 12)
            .await
            .unwrap();
        assert!(!inserted);
        assert_eq!(reopened.id, opened.id);
        assert_ne!(reopened.webview_label, opened.webview_label);
    }

    #[tokio::test]
    async fn insert_and_list_by_project_scope() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());
        let browser = JobBrowser::new(&scope, "main", Some("https://example.com".to_string()), 10);
        let label = browser.webview_label.clone();
        insert_browser(&db, browser).await.unwrap();

        let listed = list_browsers_by_scope(&db, scope).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].slug, "main");
        assert_eq!(listed[0].url.as_deref(), Some("https://example.com"));
        assert_eq!(listed[0].status, STATUS_OPEN);
        assert_eq!(listed[0].webview_label, label);
    }

    #[tokio::test]
    async fn ensure_open_browser_is_idempotent_and_reuses_one_row() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());

        let (first, inserted) = ensure_open_browser(&db, scope.clone(), "main", None, 10)
            .await
            .unwrap();
        assert!(inserted, "first ensure inserts");

        let (second, inserted) = ensure_open_browser(
            &db,
            scope.clone(),
            "main",
            Some("https://example.com".into()),
            20,
        )
        .await
        .unwrap();
        assert!(!inserted, "second ensure reuses");
        assert_eq!(second.id, first.id);
        assert_eq!(second.url.as_deref(), Some("https://example.com"));

        let listed = list_browsers_by_scope(&db, scope).await.unwrap();
        assert_eq!(listed.len(), 1, "exactly one row for the slug");
        assert_eq!(listed[0].url.as_deref(), Some("https://example.com"));
    }

    #[tokio::test]
    async fn ensure_open_browser_reopens_a_closed_row() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());
        let (browser, _) = ensure_open_browser(&db, scope.clone(), "main", None, 10)
            .await
            .unwrap();
        mark_browser_closed(&db, &browser.id, 15).await.unwrap();

        let (reopened, inserted) = ensure_open_browser(&db, scope, "main", None, 20)
            .await
            .unwrap();
        assert!(!inserted, "reopen reuses the existing row");
        assert_eq!(reopened.id, browser.id);
        assert_eq!(reopened.status, STATUS_OPEN);
        let got = get_browser(&db, &browser.id).await.unwrap().unwrap();
        assert_eq!(got.status, STATUS_OPEN);
        assert_eq!(got.closed_at, None, "closed_at cleared on reopen");
    }

    #[tokio::test]
    async fn update_url_title_and_running_set() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());
        let browser = JobBrowser::new(&scope, "main", None, 10);
        let id = browser.id.clone();
        insert_browser(&db, browser).await.unwrap();

        update_browser_url_title(
            &db,
            &id,
            Some("https://cairn.computer".to_string()),
            Some("Cairn".to_string()),
            None,
        )
        .await
        .unwrap();

        let got = get_browser(&db, &id).await.unwrap().unwrap();
        assert_eq!(got.url.as_deref(), Some("https://cairn.computer"));
        assert_eq!(got.title.as_deref(), Some("Cairn"));
    }

    #[tokio::test]
    async fn mark_closed_drops_from_running_set() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());
        let browser = JobBrowser::new(&scope, "main", None, 10);
        let id = browser.id.clone();
        insert_browser(&db, browser).await.unwrap();

        mark_browser_closed(&db, &id, 20).await.unwrap();
        let running = list_running_browsers(&db).await.unwrap();
        assert!(running.is_empty());
        let got = get_browser(&db, &id).await.unwrap().unwrap();
        assert_eq!(got.status, STATUS_CLOSED);
        assert_eq!(got.closed_at, Some(20));
        let _ = scope;
    }

    #[tokio::test]
    async fn ensure_never_stamps_last_active() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());

        let (browser, inserted) = ensure_open_browser(&db, scope.clone(), "main", None, 10)
            .await
            .unwrap();
        assert!(inserted);

        touch_browser_active(&db, &browser.id, 50).await.unwrap();
        let (_, inserted) = ensure_open_browser(&db, scope, "main", None, 99)
            .await
            .unwrap();
        assert!(!inserted);
        let got = get_browser(&db, &browser.id).await.unwrap().unwrap();
        assert_eq!(got.last_active_at, Some(50), "reuse does not re-stamp");
    }

    #[tokio::test]
    async fn agent_insert_does_not_steal_focus_from_user_tab() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());

        let (user_tab, _) = ensure_open_browser(&db, scope.clone(), "browser-a", None, 5)
            .await
            .unwrap();
        touch_browser_active(&db, &user_tab.id, 100).await.unwrap();

        let (scratch, _) = ensure_open_browser(&db, scope.clone(), "scratch", None, 200)
            .await
            .unwrap();
        assert_eq!(scratch.last_active_at, None);

        let found = find_most_recently_active_open_browser(&db, scope)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.id, user_tab.id, "agent insert must not steal focus");
    }

    #[tokio::test]
    async fn find_most_recently_active_picks_recent_open_ignoring_closed() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());

        let (older, _) = ensure_open_browser(&db, scope.clone(), "tab-a", None, 10)
            .await
            .unwrap();
        let (newer, _) = ensure_open_browser(&db, scope.clone(), "tab-b", None, 20)
            .await
            .unwrap();
        touch_browser_active(&db, &older.id, 10).await.unwrap();
        touch_browser_active(&db, &newer.id, 20).await.unwrap();
        let found = find_most_recently_active_open_browser(&db, scope.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.id, newer.id);

        mark_browser_closed(&db, &newer.id, 30).await.unwrap();
        let found = find_most_recently_active_open_browser(&db, scope.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.id, older.id);

        mark_browser_closed(&db, &older.id, 40).await.unwrap();
        let found = find_most_recently_active_open_browser(&db, scope)
            .await
            .unwrap();
        assert!(found.is_none());
    }

    #[test]
    fn bridge_request_serializes_to_content_script_json() {
        use super::{BridgeFormat, BridgeRequest};
        assert_eq!(
            serde_json::to_value(BridgeRequest::Extract {
                format: BridgeFormat::Markdown
            })
            .unwrap(),
            serde_json::json!({"kind": "extract", "format": "markdown"})
        );
        assert_eq!(
            serde_json::to_value(BridgeRequest::Click {
                selector: Some("button.go".into()),
                text: None,
                handle: None
            })
            .unwrap(),
            serde_json::json!({"kind": "click", "selector": "button.go"})
        );
        assert_eq!(
            serde_json::to_value(BridgeRequest::WaitFor {
                selector: ".ready".into(),
                timeout_ms: 3000
            })
            .unwrap(),
            serde_json::json!({"kind": "waitFor", "selector": ".ready", "timeoutMs": 3000})
        );
    }

    #[test]
    fn bridge_response_parses_console_buffer() {
        use super::BridgeResponse;
        let console: BridgeResponse = serde_json::from_str(
            r#"{"ok":true,"logs":[{"ts":1700000000000,"level":"error","message":"boom","stack":"at x"},{"ts":1700000000001,"level":"log","message":"hi"}]}"#,
        )
        .unwrap();
        let logs = console.logs.unwrap();
        assert_eq!(logs.len(), 2);
        assert_eq!(logs[0].level, "error");
        assert_eq!(logs[0].stack.as_deref(), Some("at x"));
        assert_eq!(logs[1].message, "hi");
        assert_eq!(logs[1].stack, None);
    }

    #[test]
    fn bridge_response_parses_partial_and_renamed_fields() {
        use super::BridgeResponse;
        let extracted: BridgeResponse =
            serde_json::from_str(r#"{"ok":true,"format":"html","content":"<html></html>"}"#)
                .unwrap();
        assert!(extracted.ok);
        assert_eq!(extracted.format.as_deref(), Some("html"));
        assert_eq!(extracted.content.as_deref(), Some("<html></html>"));

        let timed: BridgeResponse =
            serde_json::from_str(r#"{"ok":false,"found":false,"timedOut":true}"#).unwrap();
        assert!(!timed.ok);
        assert_eq!(timed.found, Some(false));
        assert_eq!(timed.timed_out, Some(true));
    }

    #[tokio::test]
    async fn delete_removes_row() {
        let db = test_db().await;
        seed_project(&db, "p-brw").await;
        let scope = BrowserScope::Project("p-brw".to_string());
        let browser = JobBrowser::new(&scope, "main", None, 10);
        let id = browser.id.clone();
        insert_browser(&db, browser).await.unwrap();
        delete_browser(&db, &id).await.unwrap();
        assert!(get_browser(&db, &id).await.unwrap().is_none());
    }
}
