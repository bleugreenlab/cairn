use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use serde::Serialize;
use serde_json::{json, Value};

use super::data::{page_badge, PageBadge};
use super::log::{record, PageCall, PageCallOutcome, PageCallVerb};
use super::read::{resolve, PageCallError, PageReadShape, PageReader, PageStore, PageTarget};
use super::store::{PageAddress, PageOwner, PageRow};
use cairn_core::internal::orchestrator::Orchestrator;

#[derive(Debug, Clone)]
pub struct PageBadgeRequest {
    pub project_id: String,
    pub page: String,
    pub version: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PageBadgeState {
    pub page: String,
    pub version: i32,
    pub count: Option<u64>,
    pub tone: &'static str,
    pub scope: Value,
    pub error: Option<String>,
}

impl PageBadgeState {
    pub fn shown(&self) -> Option<u64> {
        self.count.filter(|count| *count > 0)
    }

    pub(crate) fn label(&self, title: &str) -> String {
        match self.shown() {
            Some(count) => format!("{title} [{count}]"),
            None => title.to_string(),
        }
    }
}

pub(crate) struct BadgeSubject<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub page_uri: String,
    pub thread: Option<(cairn_uri::ThreadHome, &'a str)>,
    pub artifact_id: &'a str,
    pub version: i32,
    pub badge: Option<&'a Value>,
}

impl<'a> BadgeSubject<'a> {
    pub(crate) fn of_page(
        project_id: &'a str,
        address: &'a PageAddress,
        owner: &'a PageOwner,
        row: &'a PageRow,
    ) -> Self {
        let thread = match (owner, address.thread_home()) {
            (PageOwner::Thread { thread_id }, Some(home)) => Some((home, thread_id.as_str())),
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
    let Some((thread_home, thread_id)) = subject.thread.clone() else {
        let why =
            "a draft page has no thread database for its badge to count; its thread adopts it first";
        return Some(fail(orch, subject, actor, state, None, why.to_string()).await);
    };
    state.scope =
        json!({ "store": "thread", "thread": thread_home.path(), "tables": [badge.table] });
    let project = cairn_uri::canonical_project(subject.project_key);
    let db_root = format!("{}/db", cairn_uri::build_thread_uri(&project, &thread_home));
    let table_uri = cairn_uri::build_db_table_uri(&db_root, &badge.table);

    let target = PageTarget {
        uri: table_uri.clone(),
        store: PageStore::Thread {
            project,
            home: thread_home.clone(),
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
    let owner_db = orch.db.for_project(subject.project_key).await;
    let db = match cairn_core::threads::db_store::ThreadStore::open(&owner_db, thread_id).await {
        Ok(db) => db,
        Err(error) => {
            return Some(fail(orch, subject, actor, state, Some(&table_uri), error).await)
        }
    };
    match cairn_core::internal::resource_support::sql_rows::count_matching_rows(
        &db,
        &badge.table,
        &badge.terms,
    )
    .await
    {
        Ok(Some(count)) => {
            forget_failure(subject);
            state.count = Some(count as u64);
            Some(state)
        }
        Ok(None) => {
            let why =
                cairn_core::internal::resource_support::sql_rows::no_table(&db_root, &badge.table);
            Some(fail(orch, subject, actor, state, Some(&table_uri), why).await)
        }
        Err(why) => Some(fail(orch, subject, actor, state, Some(&table_uri), why).await),
    }
}

pub async fn page_badge_state(
    orch: &Orchestrator,
    request: &PageBadgeRequest,
    actor: &Value,
) -> Result<Option<PageBadgeState>, PageCallError> {
    page_badge_state_for_reader(orch, request, &PageReader::OwnerBadge, actor).await
}

pub async fn page_badge_state_for_reader(
    orch: &Orchestrator,
    request: &PageBadgeRequest,
    reader: &PageReader,
    actor: &Value,
) -> Result<Option<PageBadgeState>, PageCallError> {
    let page = resolve(orch, &request.project_id, &request.page, request.version).await?;
    let subject = BadgeSubject::of_page(&page.project_id, &page.address, &page.owner, &page.row);
    Ok(evaluate(orch, &subject, reader, actor).await)
}

const REMEMBERED_FAILURES: usize = 1024;

fn failures() -> &'static Mutex<HashMap<String, String>> {
    static FAILURES: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    FAILURES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn forget_failure(subject: &BadgeSubject<'_>) {
    if let Ok(mut failures) = failures().lock() {
        failures.remove(subject.artifact_id);
    }
}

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
