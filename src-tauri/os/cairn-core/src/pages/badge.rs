//! A page's badge, evaluated: how many rows of its own thread's table match
//! the filter its stored version declares.
//!
//! The badge is the app's, not the page's: no page code runs to produce it, and
//! the count is never baked into the artifact. Every caller (the tab strip and
//! Pages index through `page_badge`, and the agent-facing page reads) counts
//! through [`evaluate`], against the stored declaration only, so a caller
//! cannot choose a table or a filter.
//!
//! A count that cannot be taken (the thread has no database yet, the table is
//! missing, a filter names a column the table lacks) hides the badge rather
//! than showing zero, and is recorded once per page version and reason as a
//! `diag` error in the page's call log. The scope is returned even then, so
//! the next write to the table recounts and the badge recovers.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use serde::Serialize;
use serde_json::{json, Value};

use super::data::{page_badge, PageBadge};
use super::log::{record, PageCall, PageCallOutcome, PageCallVerb};
use super::read::{resolve, PageCallError, PageReadShape, PageReader, PageStore, PageTarget};
use super::store::{PageAddress, PageOwner, PageRow};
use crate::orchestrator::Orchestrator;

/// `page_badge`'s arguments: a page version, and nothing about what it counts.
#[derive(Debug, Clone)]
pub struct PageBadgeRequest {
    pub project_id: String,
    /// The canonical page URI.
    pub page: String,
    pub version: i32,
}

/// A badge, evaluated.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PageBadgeState {
    pub page: String,
    pub version: i32,
    /// The matching rows; `None` when the count could not be taken.
    pub count: Option<u64>,
    /// `neutral` or `attention`.
    pub tone: &'static str,
    /// The `db-change` scope whose change recounts, in `PageReadScope`'s shape:
    /// `{store: "thread", thread, tables: [table]}`. Null only when the stored
    /// declaration itself does not parse.
    pub scope: Value,
    /// Why there is no count.
    pub error: Option<String>,
}

impl PageBadgeState {
    /// The number shown beside the title: a positive count, and nothing else.
    pub fn shown(&self) -> Option<u64> {
        self.count.filter(|count| *count > 0)
    }

    /// `Title [N]` when a count shows, else the title alone.
    pub(crate) fn label(&self, title: &str) -> String {
        match self.shown() {
            Some(count) => format!("{title} [{count}]"),
            None => title.to_string(),
        }
    }
}

/// The page a badge belongs to, from whichever listing found it.
pub(crate) struct BadgeSubject<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub page_uri: String,
    /// The owning thread's name and id; `None` for a draft.
    pub thread: Option<(&'a str, &'a str)>,
    pub artifact_id: &'a str,
    pub version: i32,
    /// The stored `badge` value, when the version declares one.
    pub badge: Option<&'a Value>,
}

impl<'a> BadgeSubject<'a> {
    pub(crate) fn of_page(
        project_id: &'a str,
        address: &'a PageAddress,
        owner: &'a PageOwner,
        row: &'a PageRow,
    ) -> Self {
        let thread = match (owner, address.thread_name()) {
            (PageOwner::Thread { thread_id }, Some(name)) => Some((name, thread_id.as_str())),
            _ => None,
        };
        Self {
            project_id,
            project_key: &address.project,
            page_uri: address.uri(),
            thread,
            artifact_id: &row.id,
            version: row.version,
            badge: row.data.get("badge"),
        }
    }
}

/// Count the badge the page version declares, as `reader` may see it. `None`
/// when the version declares no badge.
pub(crate) async fn evaluate(
    orch: &Orchestrator,
    subject: &BadgeSubject<'_>,
    reader: &PageReader,
    actor: &Value,
) -> Option<PageBadgeState> {
    let declared = subject.badge?;
    let mut state = PageBadgeState {
        page: subject.page_uri.clone(),
        version: subject.version,
        count: None,
        tone: "neutral",
        scope: Value::Null,
        error: None,
    };
    let badge: PageBadge = match page_badge(&json!({ "badge": declared })) {
        Some(Ok(badge)) => badge,
        Some(Err(why)) => return Some(fail(orch, subject, actor, state, None, why).await),
        None => return None,
    };
    state.tone = badge.tone.as_str();
    let Some((thread_name, thread_id)) = subject.thread else {
        let why =
            "a draft page has no thread database for its badge to count; its thread adopts it first";
        return Some(fail(orch, subject, actor, state, None, why.to_string()).await);
    };
    state.scope = json!({ "store": "thread", "thread": thread_name, "tables": [badge.table] });
    let project = cairn_uri::canonical_project(subject.project_key);
    let db_root = format!(
        "{}/db",
        cairn_uri::build_thread_uri(&project, &cairn_uri::ThreadHome::top(thread_name))
    );
    let table_uri = cairn_uri::build_db_table_uri(&db_root, &badge.table);

    // The count is a read of the owning thread's table, so it is narrowed
    // exactly as a page's read of that table would be.
    let target = PageTarget {
        uri: table_uri.clone(),
        store: PageStore::Thread {
            project,
            name: thread_name.to_string(),
        },
        shape: PageReadShape::Rows {
            table: badge.table.clone(),
        },
    };
    if let Err(refusals) = reader.narrow(&[target]) {
        return Some(
            fail(
                orch,
                subject,
                actor,
                state,
                Some(&table_uri),
                refusals.join("; "),
            )
            .await,
        );
    }
    let db = match crate::threads::db_store::open_existing(thread_id).await {
        Ok(Some(db)) => db,
        Ok(None) => {
            let why = format!(
                "{db_root} does not exist yet, so `{}` has no rows to count",
                badge.table
            );
            return Some(fail(orch, subject, actor, state, Some(&table_uri), why).await);
        }
        Err(error) => {
            return Some(fail(orch, subject, actor, state, Some(&table_uri), error).await)
        }
    };
    match crate::resource_support::sql_rows::count_matching_rows(&db, &badge.table, &badge.terms)
        .await
    {
        Ok(Some(count)) => {
            forget_failure(subject);
            state.count = Some(count as u64);
            Some(state)
        }
        Ok(None) => {
            let why = crate::resource_support::sql_rows::no_table(&db_root, &badge.table);
            Some(fail(orch, subject, actor, state, Some(&table_uri), why).await)
        }
        Err(why) => Some(fail(orch, subject, actor, state, Some(&table_uri), why).await),
    }
}

/// The badge of one page version, for the app's chrome: counted as the page's
/// owning thread would read it, recorded against `actor` if it fails.
pub async fn page_badge_state(
    orch: &Orchestrator,
    request: &PageBadgeRequest,
    actor: &Value,
) -> Result<Option<PageBadgeState>, PageCallError> {
    let page = resolve(orch, &request.project_id, &request.page, request.version).await?;
    let subject = BadgeSubject::of_page(&page.project_id, &page.address, &page.owner, &page.row);
    Ok(evaluate(orch, &subject, &PageReader::FrameViewer, actor).await)
}

/// The most page versions whose last failure is remembered; past it the memory
/// starts over, which at worst logs a repeated failure once more.
const REMEMBERED_FAILURES: usize = 1024;

/// The last failure logged per page version (by its artifact id), so a badge
/// recounted on every write to its table logs a failure once rather than once
/// per write.
fn failures() -> &'static Mutex<HashMap<String, String>> {
    static FAILURES: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    FAILURES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn forget_failure(subject: &BadgeSubject<'_>) {
    if let Ok(mut failures) = failures().lock() {
        failures.remove(subject.artifact_id);
    }
}

/// Hide the badge, and record why in the page's log against `actor` (the
/// viewer or agent whose listing counted it) unless that exact reason was the
/// last one recorded for this version.
async fn fail(
    orch: &Orchestrator,
    subject: &BadgeSubject<'_>,
    actor: &Value,
    mut state: PageBadgeState,
    table_uri: Option<&str>,
    why: String,
) -> PageBadgeState {
    let key = subject.artifact_id.to_string();
    let repeated = failures().lock().is_ok_and(|mut failures| {
        if failures.get(&key) == Some(&why) {
            return true;
        }
        if failures.len() >= REMEMBERED_FAILURES {
            failures.clear();
        }
        failures.insert(key, why.clone());
        false
    });
    if !repeated {
        let targets: Vec<String> = table_uri.map(str::to_string).into_iter().collect();
        let detail = format!(
            "badge: the count of {} is hidden: {why}",
            table_uri.unwrap_or("the declared table")
        );
        let call = PageCall {
            project_id: subject.project_id,
            page_artifact_id: subject.artifact_id,
            page_uri: &subject.page_uri,
            page_version: subject.version,
            actor,
            verb: PageCallVerb::Diag,
            targets: &targets,
            outcome: PageCallOutcome::Error,
            detail: &detail,
        };
        // The badge hides either way: a log that cannot be written must not
        // take the tab or the listing with it.
        if let Err(error) = record(&orch.db.local, &call).await {
            log::warn!(
                "badge failure for {} was not logged: {error}",
                subject.page_uri
            );
        }
    }
    state.error = Some(why);
    state
}
