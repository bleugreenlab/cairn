//! Issue CRUD operations.

use crate::error::CairnError;
use crate::issues::relations;
use crate::labels::attach;
use crate::models::{
    CreateIssue, Issue, IssueAttention, IssueProgress, IssueStatus, Label, UpdateIssue,
};
use crate::services::Clock;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use crate::transitions::Resolution;
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalPosition,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_common::ids;
use cairn_db::turso::params;
use cairn_workflow::advancement::{close_job_sessions_conn, SessionCloseReason};
use std::sync::Arc;

const ISSUE_COLUMNS: &str = "id, project_id, number, title, description, status, progress,
    attention, priority, completed_at, dismissed_at, created_at, updated_at, model,
    merged_at, closed_at, parent_issue_id, parent_thread_id, author_principal_json,
    appearance_snapshot_json, done_at, done_artifact_uri, done_title";

/// [`ISSUE_COLUMNS`] with `description` read as NULL, in the same positions
/// so one row decoder serves both. The list never carries a description
/// (cairn's are 24 MB together); an issue's own read does.
const LIST_COLUMNS: &str = "id, project_id, number, title, NULL, status, progress,
    attention, priority, completed_at, dismissed_at, created_at, updated_at, model,
    merged_at, closed_at, parent_issue_id, parent_thread_id, author_principal_json,
    appearance_snapshot_json, done_at, done_artifact_uri, done_title";

/// `n` listed issues of a project (`?1`), the ids bound one per placeholder
/// so each is one seek on the `id` key. Read through `json_each`, Turso
/// reaches `issues` through `idx_issues_project_id` and walks the whole
/// project, whether the list is an `IN` subquery or the outer side of a join.
/// `+project_id` keeps the planner off `idx_issues_project_number`, which it
/// otherwise prefers to the `id` key.
fn ids_list_sql(n: usize) -> String {
    format!(
        "SELECT {LIST_COLUMNS} FROM issues WHERE +project_id = ? AND id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

/// The project an issue belongs to, for announcing a stored change to that
/// project's readers. An issue's project never changes.
pub(crate) async fn issue_project_conn(
    conn: &crate::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<String>> {
    crate::storage::query_opt_text_conn(
        conn,
        "SELECT project_id FROM issues WHERE id = ?1",
        params![issue_id],
    )
    .await
}

fn db_internal(message: impl Into<String>) -> DbError {
    DbError::internal(message.into())
}

/// Capture authorship for a decision made autonomously by this Cairn installation.
///
/// The stable installation device is the actor. `LocalInvoke` records that the
/// decision arose inside the local process, while an unverified record avoids
/// fabricating a human, agent, credential, or external authentication event.
pub fn installation_machine_authorship(
    device_id: impl Into<String>,
    decided_at: i64,
) -> DbResult<IssueAuthorship> {
    let author = PrincipalRef::Machine {
        device_id: device_id.into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::None,
        None,
        None,
        None,
        None,
        VerificationStrength::new("local_process")
            .map_err(|e| db_internal(format!("invalid installation verification: {e}")))?,
        decided_at,
        Vec::new(),
    )
    .map_err(|e| db_internal(format!("invalid installation verification: {e}")))?;
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::LocalInvoke,
        Address::None,
        verification,
        decided_at,
        None,
    )
    .map_err(|e| db_internal(format!("invalid installation appearance evidence: {e}")))?;
    let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None)
        .map_err(|e| db_internal(format!("invalid installation appearance snapshot: {e}")))?;
    IssueAuthorship::new(author, appearance)
}

/// Validated, immutable provenance captured when an issue is created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueAuthorship {
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

impl IssueAuthorship {
    pub fn new(author: PrincipalRef, appearance: AppearanceSnapshot) -> DbResult<Self> {
        author
            .validate_at(PrincipalPosition::DecisionActor)
            .map_err(|e| db_internal(format!("invalid issue author: {e}")))?;
        appearance
            .validate()
            .map_err(|e| db_internal(format!("invalid issue appearance snapshot: {e}")))?;
        if appearance.principal() != &author {
            return Err(db_internal(
                "issue author does not match appearance snapshot principal",
            ));
        }
        Ok(Self { author, appearance })
    }
}

pub fn encode_issue_authorship(authorship: &IssueAuthorship) -> DbResult<(String, String)> {
    let validated = IssueAuthorship::new(authorship.author.clone(), authorship.appearance.clone())?;
    let author_json = serde_json::to_string(&validated.author)
        .map_err(|e| db_internal(format!("issue author is not serializable: {e}")))?;
    let appearance_json = serde_json::to_string(&validated.appearance).map_err(|e| {
        db_internal(format!(
            "issue appearance snapshot is not serializable: {e}"
        ))
    })?;
    Ok((author_json, appearance_json))
}

pub fn decode_issue_authorship(
    author_json: Option<String>,
    appearance_json: Option<String>,
) -> DbResult<Option<IssueAuthorship>> {
    match (author_json, appearance_json) {
        (None, None) => Ok(None),
        (Some(author_json), Some(appearance_json)) => {
            let author = serde_json::from_str::<PrincipalRef>(&author_json)
                .map_err(|e| db_internal(format!("unreadable issue author: {e}")))?;
            let appearance = serde_json::from_str::<AppearanceSnapshot>(&appearance_json)
                .map_err(|e| db_internal(format!("unreadable issue appearance snapshot: {e}")))?;
            IssueAuthorship::new(author, appearance).map(Some)
        }
        _ => Err(db_internal(
            "issue authorship must contain both author and appearance snapshot or neither",
        )),
    }
}

/// Return only the rows that can contribute to the Nav/tray active projection.
///
/// Callers merge one bounded result from each open database and truncate the
/// global ordering. Keeping the visibility predicate and ordering in this one
/// query prevents the tray from developing a second definition of the Nav list.
pub async fn list_sidebar_active(
    db: &LocalDb,
    limit: usize,
) -> Result<Vec<crate::models::SidebarActiveIssue>, CairnError> {
    db.query_all(
        "SELECT p.id, p.name, i.number, i.title,
                CASE i.status WHEN 'active' THEN 0 ELSE 1 END
         FROM projects p
         JOIN issues i ON i.project_id = p.id
         WHERE p.hidden = 0
           AND NOT (p.is_workspace != 0 AND p.workspace_id != 'default')
           AND i.dismissed_at IS NULL
           AND i.status IN ('active', 'waiting')
         ORDER BY p.name ASC,
                  CASE i.status WHEN 'active' THEN 0 ELSE 1 END ASC,
                  i.number DESC
         LIMIT ?1",
        params![limit as i64],
        |row| {
            Ok(crate::models::SidebarActiveIssue {
                project_id: row.text(0)?,
                project_name: row.text(1)?,
                issue_number: row.i64(2)? as i32,
                issue_title: row.text(3)?,
                status_rank: row.i64(4)? as i32,
            })
        },
    )
    .await
    .map_err(CairnError::from)
}

/// Resolve the database that owns the issue with this `id`. An O(1) prefix parse,
/// fail-closed.
///
/// Delegates to [`crate::execution::routing::routing_db_for_id`]: a bare (local)
/// issue id routes to the private database exactly as the prior `&db.local` path
/// did, while a `{team}~…` id routes to that team's open replica. Fail-closed — a
/// team-prefixed id whose replica is not open returns an error rather than
/// silently falling back to the private database (the CAIRN-2170 split-brain
/// class).
pub async fn owning_db_for_issue(
    dbs: &crate::db::DbState,
    issue_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    crate::execution::routing::routing_db_for_id(dbs, issue_id).await
}

pub async fn list_children(db: &LocalDb, parent_issue_id: &str) -> Result<Vec<Issue>, CairnError> {
    let parent_issue_id = parent_issue_id.to_string();
    db.read(|conn| {
        let parent_issue_id = parent_issue_id.clone();
        Box::pin(async move {
            let sql = format!(
                "SELECT {ISSUE_COLUMNS}
                 FROM issues
                 WHERE parent_issue_id = ?1
                 ORDER BY number DESC"
            );
            let mut rows = conn.query(&sql, params![parent_issue_id.as_str()]).await?;
            let mut issues = Vec::new();
            while let Some(row) = rows.next().await? {
                issues.push(issue_from_row(&row)?);
            }
            hydrate_issue_relations(conn, &mut issues).await?;
            Ok(issues)
        })
    })
    .await
    .map_err(CairnError::from)
}

fn issue_from_row(row: &cairn_db::turso::Row) -> DbResult<Issue> {
    let authorship = decode_issue_authorship(row.opt_text(18)?, row.opt_text(19)?)?;
    Ok(Issue {
        id: row.text(0)?,
        project_id: row.text(1)?,
        number: row.i64(2)? as i32,
        title: row.text(3)?,
        description: row.opt_text(4)?.unwrap_or_default(),
        status: row.text(5)?.parse().unwrap_or(IssueStatus::Backlog),
        progress: row.text(6)?.parse().unwrap_or(IssueProgress::Backlog),
        attention: row.text(7)?.parse().unwrap_or(IssueAttention::None),
        priority: row.opt_i64(8)?.unwrap_or(0) as i32,
        completed_at: row.opt_i64(9)?,
        dismissed_at: row.opt_i64(10)?,
        created_at: row.i64(11)?,
        updated_at: row.i64(12)?,
        author: authorship.map(|value| value.author),
        author_display: None,
        backend_override: row.opt_text(13)?,
        merged_at: row.opt_i64(14)?,
        closed_at: row.opt_i64(15)?,
        done_at: row.opt_i64(20)?,
        done_artifact_uri: row.opt_text(21)?,
        done_title: row.opt_text(22)?,
        parent_issue_id: row.opt_text(16)?,
        parent_thread_id: row.opt_text(17)?,
        held_executions: Vec::new(),
        wont_start_executions: Vec::new(),
        labels: Vec::new(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelationQuery {
    Labels,
    HeldExecutions,
}

async fn hydrate_issue_relations(
    conn: &crate::storage::TrackedConnection,
    issues: &mut [Issue],
) -> DbResult<()> {
    hydrate_issue_relations_with_observer(conn, issues, &mut |_| {}).await
}

async fn hydrate_issue_relations_with_observer(
    conn: &crate::storage::TrackedConnection,
    issues: &mut [Issue],
    observe_query: &mut impl FnMut(RelationQuery),
) -> DbResult<()> {
    if issues.is_empty() {
        return Ok(());
    }

    let issue_ids = issues
        .iter()
        .map(|issue| issue.id.clone())
        .collect::<Vec<_>>();
    observe_query(RelationQuery::Labels);
    let labels = attach::list_labels_for_issues(conn, &issue_ids).await?;
    observe_query(RelationQuery::HeldExecutions);
    let gated =
        crate::execution::gates::census::gated_executions_for_issues_conn(conn, &issue_ids).await?;
    attach_relations(issues, labels, gated);
    Ok(())
}

fn attach_relations(
    issues: &mut [Issue],
    mut labels: std::collections::HashMap<String, Vec<Label>>,
    mut gated: std::collections::HashMap<
        String,
        crate::execution::gates::census::IssueGatedExecutions,
    >,
) {
    for issue in issues {
        let gated = gated.remove(&issue.id).unwrap_or_default();
        issue.held_executions = gated.held;
        issue.wont_start_executions = gated.wont_start;
        issue.labels = labels.remove(&issue.id).unwrap_or_default();
    }
}

async fn load_optional_conn(
    conn: &crate::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<Issue>> {
    let sql = format!("SELECT {ISSUE_COLUMNS} FROM issues WHERE id = ?1");
    let mut rows = conn.query(&sql, params![id]).await?;
    let mut issue = rows
        .next()
        .await?
        .map(|row| issue_from_row(&row))
        .transpose()?;
    if let Some(issue) = &mut issue {
        hydrate_issue_relations(conn, std::slice::from_mut(issue)).await?;
    }
    Ok(issue)
}

pub(crate) async fn load_conn(
    conn: &crate::storage::TrackedConnection,
    id: &str,
) -> DbResult<Issue> {
    load_optional_conn(conn, id)
        .await?
        .ok_or_else(|| db_internal(format!("issue not found: {id}")))
}

/// Additional immutable relationships established by the canonical issue insert.
#[derive(Debug, Clone, Default)]
pub struct IssueCreationContext {
    pub parent_uri: Option<String>,
    pub inferred_parent_thread_id: Option<String>,
    pub parent_job_id: Option<String>,
}

/// The parent an issue hangs from: exactly one of another issue or a thread.
#[derive(Debug, Clone, PartialEq)]
pub enum ParentEdge {
    Issue(String),
    Thread(String),
}

pub(crate) async fn resolve_parent_edge(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    parent_uri: &str,
) -> DbResult<ParentEdge> {
    let resolved_issue = match cairn_uri::parse_uri(parent_uri) {
        Some(cairn_uri::CairnResource::Issue { .. }) => {
            relations::resolve_issue_uri(conn, parent_uri).await?
        }
        _ => None,
    };
    if let Some(resolved) = resolved_issue {
        let mut rows = conn
            .query(
                "SELECT project_id FROM issues WHERE id = ?1 LIMIT 1",
                params![resolved.issue_id.as_str()],
            )
            .await?;
        let parent_project_id = rows
            .next()
            .await?
            .ok_or_else(|| DbError::Row(format!("parent issue or thread not found: {parent_uri}")))?
            .text(0)?;
        if parent_project_id != project_id {
            return Err(DbError::Row(format!(
                "parent issue or thread must be in the same project: {parent_uri}"
            )));
        }
        return Ok(ParentEdge::Issue(resolved.issue_id));
    }
    if let Some((thread_id, thread_project_id, _)) =
        crate::threads::resolve_parent_thread_uri_conn(conn, parent_uri).await?
    {
        if thread_project_id != project_id {
            return Err(DbError::Row(format!(
                "parent issue or thread must be in the same project: {parent_uri}"
            )));
        }
        return Ok(ParentEdge::Thread(thread_id));
    }
    Err(DbError::Row(format!(
        "parent issue or thread not found: {parent_uri}"
    )))
}

/// What a conditional thread adoption found: the issue hung from nothing and
/// now hangs from the thread, or it already had a parent, which stands.
#[derive(Debug, Clone, PartialEq)]
pub enum ThreadAdoption {
    Adopted(String),
    AlreadyParented(ParentEdge),
}

/// Hang issue `issue_id` from thread `thread_id` only if it has no semantic
/// parent of either kind, in one statement, so a parent assigned concurrently
/// (by an explicit patch, or another filing) is never overwritten. The thread
/// must belong to the issue's own project. `parent_job_id` is creator
/// provenance and is left exactly as it was.
pub(crate) async fn adopt_unparented_into_thread_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    issue_id: &str,
    thread_id: &str,
    now: i64,
) -> DbResult<ThreadAdoption> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM threads WHERE id = ?1 AND project_id = ?2 LIMIT 1",
            params![thread_id, project_id],
        )
        .await?;
    if rows.next().await?.is_none() {
        return Err(DbError::Row(format!(
            "thread {thread_id} is not in the issue's project, so it cannot adopt it"
        )));
    }
    drop(rows);
    let changed = conn
        .execute(
            "UPDATE issues SET parent_thread_id = ?1, updated_at = ?2
              WHERE id = ?3 AND project_id = ?4
                AND parent_issue_id IS NULL AND parent_thread_id IS NULL",
            params![thread_id, now, issue_id, project_id],
        )
        .await?;
    if changed == 1 {
        return Ok(ThreadAdoption::Adopted(thread_id.to_string()));
    }
    let mut rows = conn
        .query(
            "SELECT parent_issue_id, parent_thread_id FROM issues
              WHERE id = ?1 AND project_id = ?2",
            params![issue_id, project_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row(format!("issue {issue_id} not found")))?;
    match (row.opt_text(0)?, row.opt_text(1)?) {
        (Some(issue), _) => Ok(ThreadAdoption::AlreadyParented(ParentEdge::Issue(issue))),
        (None, Some(thread)) => Ok(ThreadAdoption::AlreadyParented(ParentEdge::Thread(thread))),
        (None, None) => Err(DbError::Row(format!(
            "issue {issue_id} has no parent but could not be adopted"
        ))),
    }
}

pub async fn create(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateIssue,
    authorship: IssueAuthorship,
) -> Result<Issue, CairnError> {
    let (issue, _) = create_with_context(
        db,
        clock,
        input,
        authorship,
        IssueCreationContext::default(),
    )
    .await?;
    Ok(issue)
}

/// Allocate and insert one issue, including provenance, parent edges and labels,
/// in a single transaction through the canonical transaction-level insert.
pub async fn create_with_context(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateIssue,
    authorship: IssueAuthorship,
    context: IssueCreationContext,
) -> Result<(Issue, Vec<Label>), CairnError> {
    let project_id = input.project_id.clone();
    let id = ids::mint_child(&project_id);
    let now = clock.now();
    // Validate before opening the transaction, preserving the public boundary.
    encode_issue_authorship(&authorship)?;
    db.write(|conn| {
        let id = id.clone();
        let input = CreateIssue {
            project_id: input.project_id.clone(),
            title: input.title.clone(),
            description: input.description.clone(),
            backend_override: input.backend_override.clone(),
            label_ids: input.label_ids.clone(),
        };
        let authorship = authorship.clone();
        let context = context.clone();
        Box::pin(async move { create_conn(conn, &id, input, authorship, context, now).await })
    })
    .await
    .map_err(|error| match error {
        DbError::Row(message) if message.starts_with("project not found: ") => {
            CairnError::NotFound {
                entity: "project",
                id: project_id,
            }
        }
        error => CairnError::from(error),
    })
}

/// Canonical issue insert within an existing transaction; never starts execution.
pub(crate) async fn create_conn(
    conn: &crate::storage::TrackedConnection,
    id: &str,
    input: CreateIssue,
    authorship: IssueAuthorship,
    context: IssueCreationContext,
    now: i64,
) -> DbResult<(Issue, Vec<Label>)> {
    let CreateIssue {
        project_id,
        title,
        description,
        backend_override,
        label_ids,
    } = input;
    let (author_json, appearance_json) = encode_issue_authorship(&authorship)?;
    let (parent_issue_id, parent_thread_id) = match context.parent_uri.as_deref() {
        Some(parent_uri) => match resolve_parent_edge(conn, &project_id, parent_uri).await? {
            ParentEdge::Issue(id) => (Some(id), None),
            ParentEdge::Thread(id) => (None, Some(id)),
        },
        None => (None, context.inferred_parent_thread_id),
    };
    // The authenticated filing job is creator provenance, recorded on every
    // parented child and never rewritten afterwards. Attention, coordination and
    // branch readers honour it only beside a parent issue that job itself sits
    // on, so on a thread child it steers none of them; thread routing stays with
    // the thread's own session.
    let parent_job_id = if parent_issue_id.is_some() || parent_thread_id.is_some() {
        context.parent_job_id
    } else {
        None
    };

    let mut rows = conn
        .query(
            "SELECT next_issue_number FROM projects WHERE id = ?1",
            params![project_id.as_str()],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row(format!("project not found: {}", project_id.as_str())))?;
    let number = row.opt_i64(0)?.unwrap_or(1) as i32;
    conn.execute(
        "UPDATE projects SET next_issue_number = ?1, updated_at = ?2 WHERE id = ?3",
        params![number + 1, now, project_id.as_str()],
    )
    .await?;
    conn.execute(
        "INSERT INTO issues (
            id, project_id, number, title, description, status, progress, attention,
            priority, created_at, updated_at, model, parent_issue_id, parent_job_id,
            parent_thread_id, author_principal_json, appearance_snapshot_json
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, 'backlog', 'backlog', 'none', 0, ?6, ?6, ?7,
            ?8, ?9, ?10, ?11, ?12
         )",
        params![
            id,
            project_id,
            number,
            title.as_str(),
            description.as_deref(),
            now,
            backend_override.as_deref(),
            parent_issue_id.as_deref(),
            parent_job_id.as_deref(),
            parent_thread_id.as_deref(),
            author_json.as_str(),
            appearance_json.as_str()
        ],
    )
    .await?;
    let created_labels = match label_ids {
        Some(labels) => attach::replace_issue_labels(conn, id, &labels, now)
            .await
            .map_err(DbError::Row)?,
        None => Vec::new(),
    };
    let issue = load_conn(conn, id).await?;
    Ok((issue, created_labels))
}

pub async fn get(db: &LocalDb, id: &str) -> Result<Option<Issue>, CairnError> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move { load_optional_conn(conn, &id).await })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn get_by_number(
    db: &LocalDb,
    project_id: &str,
    number: i32,
) -> Result<Option<Issue>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let sql = format!(
                "SELECT {ISSUE_COLUMNS}
                 FROM issues
                 WHERE project_id = ?1 AND number = ?2
                 LIMIT 1"
            );
            let mut rows = conn
                .query(&sql, params![project_id.as_str(), number])
                .await?;
            let mut issues = match rows.next().await? {
                Some(row) => vec![issue_from_row(&row)?],
                None => Vec::new(),
            };
            drop(rows);
            hydrate_issue_relations(conn, &mut issues).await?;
            Ok(issues.pop())
        })
    })
    .await
    .map_err(CairnError::from)
}

/// Finished issues leave the unbounded working set; failed and complete do not.
const FINISHED_STATUSES: &str = concat!("(", cairn_db::resolved_issue_statuses_sql!(), ")");
const FINISHED_AT: &str =
    "MAX(COALESCE(merged_at, 0), COALESCE(closed_at, 0), COALESCE(done_at, 0))";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueListCursor {
    pub finished_at: i64,
    pub number: i32,
}

impl std::str::FromStr for IssueListCursor {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = || "older must be a finished-at:number cursor".to_string();
        let (at, number) = value.split_once(':').ok_or_else(invalid)?;
        if at.is_empty()
            || number.is_empty()
            || !at.bytes().all(|b| b.is_ascii_digit())
            || !number.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid());
        }
        let finished_at = at.parse::<i64>().map_err(|_| invalid())?;
        let number = number.parse::<i32>().map_err(|_| invalid())?;
        if number < 1 {
            return Err(invalid());
        }
        Ok(Self {
            finished_at,
            number,
        })
    }
}

#[derive(Debug, Clone)]
pub enum IssueListQuery {
    Head {
        limit: usize,
    },
    Older {
        cursor: IssueListCursor,
        limit: usize,
    },
    Ids(Vec<String>),
}

impl Default for IssueListQuery {
    fn default() -> Self {
        Self::Head { limit: 100 }
    }
}

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct FinishedTotals {
    pub merged: i64,
    pub closed: i64,
    pub done: i64,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueListPage<T> {
    pub issues: Vec<T>,
    pub older_cursor: Option<String>,
    pub finished_totals: FinishedTotals,
}

/// Read a bounded finished window plus all unfinished, non-dismissed issues.
/// Descriptions are omitted and only returned ids have their relations hydrated.
pub async fn list_page(
    db: &LocalDb,
    project_id: &str,
    query: &IssueListQuery,
) -> Result<IssueListPage<Issue>, CairnError> {
    let project_id = project_id.to_string();
    let query = query.clone();
    db.read(|conn| {
        let project_id = project_id.clone();
        let query = query.clone();
        Box::pin(async move {
            let mut totals = FinishedTotals::default();
            let mut counts = conn.query(
                &format!("SELECT status, COUNT(*) FROM issues WHERE project_id = ?1 AND status IN {FINISHED_STATUSES} AND dismissed_at IS NULL GROUP BY status"),
                params![project_id.as_str()],
            ).await?;
            while let Some(row) = counts.next().await? {
                match row.text(0)?.as_str() {
                    "merged" => totals.merged = row.i64(1)?,
                    "closed" => totals.closed = row.i64(1)?,
                    "done" => totals.done = row.i64(1)?,
                    _ => {}
                }
            }
            drop(counts);
            let mut issues = Vec::new();
            let mut older_cursor = None;
            if let IssueListQuery::Ids(ids) = &query {
                use cairn_db::turso::Value as SqlValue;
                for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                    let params = std::iter::once(SqlValue::Text(project_id.to_string()))
                        .chain(chunk.iter().map(|id| SqlValue::Text(id.clone())))
                        .collect::<Vec<_>>();
                    let mut rows = conn.query(&ids_list_sql(chunk.len()), params).await?;
                    while let Some(row) = rows.next().await? {
                        issues.push(issue_from_row(&row)?);
                    }
                }
                issues.sort_by_key(|issue| std::cmp::Reverse(issue.number));
            } else {
                if matches!(query, IssueListQuery::Head { .. }) {
                    let mut rows = conn.query(
                        &format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status NOT IN {FINISHED_STATUSES} AND dismissed_at IS NULL ORDER BY number DESC"),
                        params![project_id.as_str()],
                    ).await?;
                    while let Some(row) = rows.next().await? {
                        issues.push(issue_from_row(&row)?);
                    }
                }
                let (limit, cursor) = match &query {
                    IssueListQuery::Head { limit } => (*limit, None),
                    IssueListQuery::Older { cursor, limit } => (*limit, Some(cursor)),
                    IssueListQuery::Ids(_) => unreachable!(),
                };
                let limit = limit.clamp(1, 500);
                let predicate = cursor.map(|_| format!(" AND ({FINISHED_AT} < ?3 OR ({FINISHED_AT} = ?3 AND number < ?4))")).unwrap_or_default();
                let sql = format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status IN {FINISHED_STATUSES} AND dismissed_at IS NULL{predicate} ORDER BY {FINISHED_AT} DESC, number DESC LIMIT ?2");
                let mut rows = if let Some(cursor) = cursor {
                    conn.query(&sql, params![project_id.as_str(), (limit + 1) as i64, cursor.finished_at, cursor.number]).await?
                } else {
                    conn.query(&sql, params![project_id.as_str(), (limit + 1) as i64]).await?
                };
                let mut finished = Vec::new();
                while let Some(row) = rows.next().await? {
                    finished.push(issue_from_row(&row)?);
                }
                if finished.len() > limit {
                    finished.truncate(limit);
                    let last = finished.last().expect("nonempty finished page");
                    debug_assert!(last.status.is_finished());
                    let finished_at = last.merged_at.unwrap_or(0).max(last.closed_at.unwrap_or(0)).max(last.done_at.unwrap_or(0));
                    older_cursor = Some(format!("{finished_at}:{}", last.number));
                }
                issues.extend(finished);
            }
            for chunk in issues.chunks_mut(cairn_db::sql::IN_LIST_CHUNK) {
                hydrate_issue_relations(conn, chunk).await?;
            }
            Ok(IssueListPage { issues, older_cursor, finished_totals: totals })
        })
    }).await.map_err(CairnError::from)
}

/// One issue as the list carries it on the wire: every field of [`Issue`]
/// except `description`. The exhaustive destructuring in [`From`] is what
/// keeps the two in step: a field added to `Issue` fails to compile here
/// until the list decides whether it carries it.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct IssueListRow<'a> {
    id: &'a str,
    project_id: &'a str,
    number: i32,
    title: &'a str,
    status: &'a IssueStatus,
    progress: &'a IssueProgress,
    attention: &'a IssueAttention,
    priority: i32,
    completed_at: Option<i64>,
    dismissed_at: Option<i64>,
    created_at: i64,
    updated_at: i64,
    author: &'a Option<PrincipalRef>,
    author_display: &'a Option<cairn_common::identity::display::PrincipalDisplay>,
    backend_override: &'a Option<String>,
    merged_at: Option<i64>,
    closed_at: Option<i64>,
    done_at: Option<i64>,
    done_artifact_uri: &'a Option<String>,
    done_title: &'a Option<String>,
    held_executions: &'a [crate::models::HeldExecution],
    wont_start_executions: &'a [crate::models::HeldExecution],
    parent_issue_id: &'a Option<String>,
    parent_thread_id: &'a Option<String>,
    labels: &'a [Label],
}

impl<'a> From<&'a Issue> for IssueListRow<'a> {
    fn from(issue: &'a Issue) -> Self {
        let Issue {
            id,
            project_id,
            number,
            title,
            description: _,
            status,
            progress,
            attention,
            priority,
            completed_at,
            dismissed_at,
            created_at,
            updated_at,
            author,
            author_display,
            backend_override,
            merged_at,
            closed_at,
            done_at,
            done_artifact_uri,
            done_title,
            held_executions,
            wont_start_executions,
            parent_issue_id,
            parent_thread_id,
            labels,
        } = issue;
        Self {
            id,
            project_id,
            number: *number,
            title,
            status,
            progress,
            attention,
            priority: *priority,
            completed_at: *completed_at,
            dismissed_at: *dismissed_at,
            created_at: *created_at,
            updated_at: *updated_at,
            author,
            author_display,
            backend_override,
            merged_at: *merged_at,
            closed_at: *closed_at,
            done_at: *done_at,
            done_artifact_uri,
            done_title,
            held_executions,
            wont_start_executions,
            parent_issue_id,
            parent_thread_id,
            labels,
        }
    }
}

/// One project's issue list, author displays resolved, encoded for the wire.
/// Read straight from stored rows on every request: the frontend refetches it
/// on the project's `issues`, `issue_labels`, `labels` and `execution_gates`
/// frames and on the `issue_list` announcement a stored gate standing or
/// issue status change makes on commit.
pub async fn list_page_for_wire(
    dbs: &crate::db::DbState,
    project_id: &str,
    query: &IssueListQuery,
) -> Result<Arc<serde_json::value::RawValue>, CairnError> {
    let db = crate::projects::crud::owning_db(dbs, project_id).await?;
    let mut page = list_page(&db, project_id, query).await?;
    crate::identity::display::resolve_author_displays(&dbs.local, &mut page.issues).await;
    let wire = IssueListPage {
        issues: page.issues.iter().map(IssueListRow::from).collect(),
        older_cursor: page.older_cursor,
        finished_totals: page.finished_totals,
    };
    serde_json::value::to_raw_value(&wire)
        .map(Arc::from)
        .map_err(|error| CairnError::Internal(format!("failed to encode the issue list: {error}")))
}

/// Price the old full read and the current page reader on the same admitted clone.
/// Kept test-only so production callers cannot request an unbounded history.
#[cfg(test)]
pub(crate) async fn measure_list_pages(db: &LocalDb, project_id: &str) {
    use std::time::Instant;
    let project = project_id.to_string();
    let before = db.read(|conn| {
        let project = project.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                &format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 ORDER BY number DESC"),
                params![project.as_str()],
            ).await?;
            let mut issues = Vec::new();
            while let Some(row) = rows.next().await? {
                issues.push(issue_from_row(&row)?);
            }
            drop(rows);
            let labels = attach::list_labels_for_project_issues(conn, &project).await?;
            let gates = crate::execution::gates::census::gated_executions_for_project_conn(conn, &project).await?;
            attach_relations(&mut issues, labels, gates);
            Ok(issues)
        })
    }).await.unwrap();
    let mut displayed = before.clone();
    crate::identity::display::resolve_author_displays(db, &mut displayed).await;
    let mut encode_us = 0;
    let mut length = 0;
    for _ in 0..5 {
        let start = Instant::now();
        let rows = displayed.iter().map(IssueListRow::from).collect::<Vec<_>>();
        let bytes = serde_json::value::to_raw_value(&rows).unwrap();
        encode_us += start.elapsed().as_micros();
        length = bytes.get().len();
    }
    println!(
        "before rows={} bytes={length} mean_encode_us={}",
        before.len(),
        encode_us / 5
    );

    let head = list_page(db, project_id, &IssueListQuery::default())
        .await
        .unwrap();
    let mut queries = vec![("head", IssueListQuery::default())];
    let older_cursor = head
        .older_cursor
        .as_deref()
        .and_then(|value| value.parse::<IssueListCursor>().ok());
    if let Some(cursor) = head.older_cursor {
        queries.push((
            "older200",
            IssueListQuery::Older {
                cursor: cursor.parse().unwrap(),
                limit: 200,
            },
        ));
    }
    queries.push((
        "ids100",
        IssueListQuery::Ids(before.iter().take(100).map(|i| i.id.clone()).collect()),
    ));
    for (name, query) in queries {
        let mut read_us = 0;
        let mut total_us = 0;
        let mut encode_us = 0;
        let mut count = 0;
        let mut length = 0;
        for _ in 0..5 {
            let total_start = Instant::now();
            let start = Instant::now();
            let mut page = list_page(db, project_id, &query).await.unwrap();
            read_us += start.elapsed().as_micros();
            crate::identity::display::resolve_author_displays(db, &mut page.issues).await;
            let start = Instant::now();
            let wire = IssueListPage {
                issues: page.issues.iter().map(IssueListRow::from).collect(),
                older_cursor: page.older_cursor,
                finished_totals: page.finished_totals,
            };
            let bytes = serde_json::value::to_raw_value(&wire).unwrap();
            encode_us += start.elapsed().as_micros();
            total_us += total_start.elapsed().as_micros();
            count = wire.issues.len();
            length = bytes.get().len();
        }
        println!(
            "{name} rows={count} bytes={length} mean_read_us={} mean_encode_us={} mean_total_us={}",
            read_us / 5,
            encode_us / 5,
            total_us / 5
        );
    }
    for (name, sql) in [
        ("before", format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 ORDER BY number DESC")),
        ("unfinished", format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status NOT IN {FINISHED_STATUSES} AND dismissed_at IS NULL ORDER BY number DESC")),
        ("finished", format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status IN {FINISHED_STATUSES} AND dismissed_at IS NULL ORDER BY {FINISHED_AT} DESC, number DESC LIMIT 101")),
        ("older", { let (at, number) = older_cursor.as_ref().map(|c| (c.finished_at, c.number)).unwrap_or((0, 0)); format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status IN {FINISHED_STATUSES} AND dismissed_at IS NULL AND ({FINISHED_AT} < {at} OR ({FINISHED_AT} = {at} AND number < {number})) ORDER BY {FINISHED_AT} DESC, number DESC LIMIT 201") }),
    ] {
        let plan = db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), params![project_id], |row| row.text(3)).await.unwrap();
        let mut times = Vec::new();
        for _ in 0..5 {
            let start = Instant::now();
            db.query_all(&sql, params![project_id], |row| row.text(0)).await.unwrap();
            times.push(start.elapsed().as_micros());
        }
        println!("{name} SELECT mean_us={} EXPLAIN: {}", times.iter().sum::<u128>() / 5, plan.join("; "));
    }
}

pub async fn update(
    db: &LocalDb,
    clock: &dyn Clock,
    input: UpdateIssue,
) -> Result<Issue, CairnError> {
    let UpdateIssue {
        id,
        title,
        description,
        backend_override,
        label_ids,
    } = input;
    let backend_present = backend_override.is_some();
    let backend_value = backend_override.flatten();
    let now = clock.now();

    db.write(|conn| {
        let id = id.clone();
        let title = title.clone();
        let description = description.clone();
        let backend_value = backend_value.clone();
        let label_ids = label_ids.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE issues
                 SET title = COALESCE(?1, title),
                     description = CASE WHEN ?2 IS NULL THEN description ELSE ?2 END,
                     model = CASE WHEN ?3 = 0 THEN model WHEN ?4 IS NULL THEN NULL ELSE ?4 END,
                     updated_at = ?5
                 WHERE id = ?6",
                params![
                    title.as_deref(),
                    description.as_deref(),
                    if backend_present { 1 } else { 0 },
                    backend_value.as_deref(),
                    now,
                    id.as_str()
                ],
            )
            .await?;
            if let Some(labels) = label_ids {
                attach::replace_issue_labels(conn, &id, &labels, now)
                    .await
                    .map_err(DbError::Row)?;
            }
            load_conn(conn, &id).await
        })
    })
    .await
    .map_err(|error| match error {
        DbError::Row(message) if message.starts_with("issue not found: ") => CairnError::NotFound {
            entity: "issue",
            id,
        },
        error => CairnError::from(error),
    })
}

pub async fn dismiss(db: &LocalDb, clock: &dyn Clock, id: &str) -> Result<(), CairnError> {
    set_dismissed(db, clock, id, Some(clock.now())).await
}

pub async fn restore(db: &LocalDb, clock: &dyn Clock, id: &str) -> Result<(), CairnError> {
    set_dismissed(db, clock, id, None).await
}

async fn set_dismissed(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    dismissed_at: Option<i64>,
) -> Result<(), CairnError> {
    let id = id.to_string();
    let now = clock.now();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE issues SET dismissed_at = ?1, updated_at = ?2 WHERE id = ?3",
                params![dismissed_at, now, id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(CairnError::from)
}

/// What [`resolve`] recorded.
#[derive(Debug)]
pub struct ResolveOutcome {
    /// Sessions the resolution closed.
    pub closed_sessions: Vec<String>,
    /// The issue crossed from non-terminal to terminal in THIS write.
    ///
    /// A resolution is announced on its edge, and the write that crosses it is
    /// the only place that can say so: the recomputes that follow see an issue
    /// that is already terminal and cross nothing. Re-resolving an issue that
    /// was already terminal reports `false`, so it is not announced again.
    pub became_terminal: bool,
    /// Sessions owed a nudge for the success-criterion messages this write
    /// committed (a criterion dropped at merge, or judged there).
    pub criteria_nudges: Vec<super::criteria::Nudge>,
}

/// Record an issue's terminal resolution, and in the same write snapshot it as
/// a tenet evidence event owned by `device_id` (this machine's stable id).
/// Production callers must use `status::resolve_terminal` for the lifecycle cascade.
///
/// The issue's success criteria freeze in this same write, from the
/// database alone, so no edit can land after the merge and nothing here waits
/// on a store.
pub async fn resolve(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    resolution: Resolution,
    device_id: &str,
) -> Result<ResolveOutcome, CairnError> {
    resolve_recording(db, clock, id, resolution, None, device_id).await
}

/// [`resolve`], and when `duplicate_of` names an owner, record in the same
/// write that the issue closed as its duplicate ([`super::duplicates`]). A
/// closure the duplicate check refuses writes nothing, and the issue stays as
/// it was.
pub(crate) async fn resolve_recording(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    resolution: Resolution,
    duplicate_of: Option<&str>,
    device_id: &str,
) -> Result<ResolveOutcome, CairnError> {
    let device_id = device_id.to_string();
    let id = id.to_string();
    let duplicate_of = duplicate_of.map(str::to_string);
    let now = clock.now();
    db.write(|conn| {
        let id = id.clone();
        let device_id = device_id.clone();
        let duplicate_of = duplicate_of.clone();
        Box::pin(async move {
            // The fact is checked against the issue as it stands before the
            // flip below, in the same write, so it lands with the closure or
            // neither does.
            if let Some(owner_id) = duplicate_of.as_deref() {
                super::duplicates::record_conn(conn, &id, owner_id, now).await?;
            }
            // Read in the same write as the flip, so the edge is the one this
            // write crossed and not one a concurrent resolution crossed first.
            let mut prior = conn
                .query(
                    "SELECT status FROM issues WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            let became_terminal = match prior.next().await? {
                Some(row) => !row
                    .opt_text(0)?
                    .and_then(|status| status.parse::<IssueStatus>().ok())
                    .is_some_and(|status| status.is_terminal()),
                None => false,
            };
            drop(prior);

            let resolved = match resolution {
                Resolution::Merged => {
                    conn.execute(
                        "UPDATE issues
                         SET merged_at = ?1, completed_at = ?2, progress = 'merged',
                             attention = 'none', status = 'merged', updated_at = ?3
                         WHERE id = ?4 AND status IS NOT 'merged'",
                        params![now, now, now, id.as_str()],
                    )
                    .await?
                }
                Resolution::Closed => {
                    conn.execute(
                        "UPDATE issues
                         SET closed_at = ?1, completed_at = ?2, progress = 'closed',
                             attention = 'none', status = 'closed', updated_at = ?3
                         WHERE id = ?4 AND status IS NOT 'closed'",
                        params![now, now, now, id.as_str()],
                    )
                    .await?
                }
                Resolution::Done => {
                    // What the resolution records is read here, in the write
                    // that resolves, so a confirmation and a manual patch share
                    // one answer and the intent clears with the flip.
                    let record =
                        crate::execution::report_resolution::done_record_conn(conn, &id).await?;
                    conn.execute(
                        "UPDATE issues
                         SET done_at = ?1, completed_at = ?2, progress = 'done',
                             attention = 'none', status = 'done',
                             done_artifact_uri = ?3, done_title = ?4, done_via = ?5,
                             updated_at = ?6
                         WHERE id = ?7 AND status IS NOT 'done'",
                        params![
                            now,
                            now,
                            record.artifact_uri.as_deref(),
                            record.title.as_deref(),
                            record.via.as_str(),
                            now,
                            id.as_str()
                        ],
                    )
                    .await?
                }
            };
            // The request ledger can live on a different store. Keep the edge
            // in this commit so reconciliation still sees it after a reopen.
            if resolved > 0 {
                conn.execute(
                    "UPDATE issues SET run_request_resolution_edges =
                         json_insert(run_request_resolution_edges, '$[#]', json_object(
                             'generation', resolution_generation, 'resolution', status, 'at', ?2
                         ))
                     WHERE id = ?1",
                    params![id.as_str(), now],
                )
                .await?;
            }
            // Resolved now, every entry under the issue reads resolved by it.
            if resolved > 0 {
                let _ =
                    cairn_db::stored_status::notifications::issue_resolution(conn, &id, Some(now))
                        .await?;
            }
            // Cairn resolving an upstream PR's steward records that resolution
            // in the write that crosses the edge, and only then.
            if resolved > 0 && became_terminal {
                crate::upstream_contributions::refresh::apply_cairn_resolution_conn(
                    conn,
                    &id,
                    resolution,
                    now * 1_000,
                )
                .await?;
            }
            // The issue's predictions are fixed by the write that resolves it.
            let criteria_nudges = if resolved > 0 {
                super::criteria::freeze_for_resolution_conn(conn, &id, resolution, now * 1_000)
                    .await?
            } else {
                Vec::new()
            };
            // Resolved, none of the issue's gated executions will start.
            let project_id = issue_project_conn(conn, &id).await?;
            let _ = cairn_db::stored_status::executions::set_issue_resolved(
                conn,
                &id,
                project_id.as_deref(),
                match resolution {
                    Resolution::Merged => {
                        cairn_db::stored_status::executions::IssueResolution::Merged
                    }
                    Resolution::Closed => {
                        cairn_db::stored_status::executions::IssueResolution::Closed
                    }
                    Resolution::Done => cairn_db::stored_status::executions::IssueResolution::Done,
                },
            )
            .await?;
            // Settlement of what the issue's jobs hold is owed from this
            // commit on, until a pass leaves nothing pending.
            crate::execution::resolution_cleanups::record_issue(conn, &id, resolution).await?;
            crate::threads::db_grants::lapse_for_issue(conn, &id, now).await?;
            if let Some(project_id) = project_id.as_deref() {
                crate::authorization::buckets::lapse_for_resolved_issue_conn(
                    conn, project_id, &id, now,
                )
                .await?;
            }
            super::endorsement::release_for_issue(conn, &id, resolution.status(), now, &device_id)
                .await?;
            let reason = SessionCloseReason::from(resolution);

            // Live work was stopped before this write, while the issue was
            // still open, so a blocked condition could have held an execution
            // running. Resolved now, those executions must reach a terminal
            // status. Only running ones are recomputed: recomputing a finished
            // execution would restamp its completion time.
            let mut running = conn
                .query(
                    "SELECT id FROM executions WHERE issue_id = ?1 AND status = 'running'",
                    params![id.as_str()],
                )
                .await?;
            let mut running_ids = Vec::new();
            while let Some(row) = running.next().await? {
                running_ids.push(row.text(0)?);
            }
            drop(running);
            for execution_id in &running_ids {
                cairn_workflow::transitions::outcome::recompute_execution_status_conn(
                    conn,
                    execution_id,
                )
                .await?;
            }

            // Snapshot evidence atomically with the terminal resolution.
            crate::tenets::evidence::events::insert_issue_event_conn(
                conn, &id, resolution, &device_id, now,
            )
            .await?;

            let closed_sessions = close_sessions_for_issue_conn(conn, &id, reason, now).await?;
            // A branch's catch-up mode ends with its issue.
            crate::orchestrator::catch_up::clear_for_issue_conn(
                conn,
                &id,
                if matches!(reason, SessionCloseReason::IssueMerged) {
                    "merged"
                } else {
                    "closed"
                },
                now,
            )
            .await?;

            let mut subject = conn
                .query(
                    "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
                      WHERE i.id = ?1",
                    params![id.as_str()],
                )
                .await?;
            let issue_uri = match subject.next().await? {
                Some(row) => Some(cairn_uri::build_issue_uri(
                    &row.text(0)?,
                    row.i64(1)? as i32,
                )),
                None => None,
            };
            drop(subject);
            if let Some(issue_uri) = issue_uri {
                cairn_attention::push::retire_reviews_of_resolved_issue_conn(conn, &issue_uri, now)
                    .await?;
            }

            Ok(ResolveOutcome {
                closed_sessions,
                became_terminal,
                criteria_nudges,
            })
        })
    })
    .await
    .map_err(CairnError::from)
}

/// Orders an issue's terminal cascade against explicit reopen. This is not a
/// database transaction or a store lock: process stops may await while it is held.
pub struct IssueResolutionGuard {
    _hold: tokio::sync::OwnedMutexGuard<()>,
    key: (std::path::PathBuf, String),
}

impl IssueResolutionGuard {
    pub(crate) fn covers(&self, db: &LocalDb, id: &str) -> bool {
        self.key.0 == db.path() && self.key.1 == id
    }
}

fn resolution_mutex(
    db: &LocalDb,
    id: &str,
) -> ((std::path::PathBuf, String), Arc<tokio::sync::Mutex<()>>) {
    type Key = (std::path::PathBuf, String);
    type Locks = std::collections::HashMap<Key, std::sync::Weak<tokio::sync::Mutex<()>>>;
    static LOCKS: std::sync::OnceLock<std::sync::Mutex<Locks>> = std::sync::OnceLock::new();
    let key = (db.path().to_path_buf(), id.to_string());
    let mut locks = LOCKS.get_or_init(Default::default).lock().unwrap();
    locks.retain(|_, mutex| mutex.strong_count() > 0);
    let mutex = match locks.get(&key).and_then(std::sync::Weak::upgrade) {
        Some(mutex) => mutex,
        None => {
            let mutex = Arc::new(tokio::sync::Mutex::new(()));
            locks.insert(key.clone(), Arc::downgrade(&mutex));
            mutex
        }
    };
    (key, mutex)
}

pub async fn lock_resolution(db: &LocalDb, id: &str) -> IssueResolutionGuard {
    let (key, mutex) = resolution_mutex(db, id);
    IssueResolutionGuard {
        _hold: mutex.lock_owned().await,
        key,
    }
}

/// The issue's resolution hold if nobody holds it now. For a caller that only
/// repeats a resolution someone may already be settling (a pull-request read
/// that observed the merge), which must not wait out that settlement.
pub fn try_lock_resolution(db: &LocalDb, id: &str) -> Option<IssueResolutionGuard> {
    let (key, mutex) = resolution_mutex(db, id);
    Some(IssueResolutionGuard {
        _hold: mutex.try_lock_owned().ok()?,
        key,
    })
}

pub async fn unresolve(db: &LocalDb, clock: &dyn Clock, id: &str) -> Result<(), CairnError> {
    let _resolution = lock_resolution(db, id).await;
    let id = id.to_string();
    let now = clock.now();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            // Explicit reopen advances identity even within the same second.
            // The projection also advances it when live retry facts implicitly
            // reopen Failed work; tell that shared projection we already did so.
            conn.execute(
                "UPDATE issues
                 SET merged_at = NULL, closed_at = NULL, done_at = NULL,
                     done_artifact_uri = NULL, done_title = NULL, done_via = NULL,
                     completed_at = NULL,
                     resolution_generation = resolution_generation + 1,
                     updated_at = ?1
                 WHERE id = ?2",
                params![now, id.as_str()],
            )
            .await?;
            // Reopened, its resolution no longer ends its gated executions.
            let project_id = issue_project_conn(conn, &id).await?;
            let _ = cairn_db::stored_status::executions::set_issue_reopened(
                conn,
                &id,
                project_id.as_deref(),
            )
            .await?;
            crate::transitions::outcome::recompute_issue_status_after_unresolve_conn(conn, &id)
                .await?;
            // Reopened, its entries are its own again.
            let _ =
                cairn_db::stored_status::notifications::issue_resolution(conn, &id, None).await?;
            // A reopened issue's work is never a settlement retry's to stop.
            // Its cancelled turns' unanswered calls stay owed.
            crate::execution::resolution_cleanups::clear_issue_any(conn, &id).await?;
            // In the same write, once the issue no longer reads resolved: lift
            // the jobs the resolution cancelled back onto their own facts.
            // Archived and superseded jobs stay Cancelled. This sweep runs
            // inside the reopen's own write, so it takes no turn at the
            // execution sweep gate: waiting there from inside a transaction
            // could wait on a sweep that needs this one's slot.
            let lifted = cairn_workflow::advancement::rederive_after_reopen_conn(conn, &id).await?;
            continue_sessions_for_issue_conn(conn, &id, &lifted).await?;
            Ok(())
        })
    })
    .await
    .map_err(CairnError::from)
}

/// The inverse of [`close_sessions_for_issue_conn`]: move each job a
/// resolution stopped onto a fresh open successor of the session it closed, so
/// the reopened issue's work can take its next turn.
///
/// A closed session is terminal and is never reopened. The successor forks the
/// closed conversation instead (`sessions::queries::continues_closed_work`),
/// and the predecessor keeps its resolution's reason as history. A job
/// continues when its current session is closed, it is not Cancelled after the
/// lift, it is not a thread's, its execution was not superseded, and either a
/// resolution closed the session or the lift just moved the job: a resolution
/// stop from an older build closed its sessions as `node_removed`.
///
/// The reopen's caller announces every job on the issue once the write
/// commits, these among them.
async fn continue_sessions_for_issue_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    lifted: &[String],
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT j.id, s.id, s.terminal_reason
               FROM jobs j
               JOIN sessions s ON s.id = j.current_session_id
               LEFT JOIN executions e ON e.id = j.execution_id
              WHERE j.issue_id = ?1
                AND j.thread_id IS NULL
                AND j.status <> 'cancelled'
                AND s.status = 'closed'
                AND COALESCE(e.lifecycle, '') <> 'superseded'",
            params![issue_id],
        )
        .await?;
    let mut candidates = Vec::new();
    while let Some(row) = rows.next().await? {
        let (job_id, session_id, reason) = (row.text(0)?, row.text(1)?, row.opt_text(2)?);
        let closed_by_resolution =
            matches!(reason.as_deref(), Some("issue_merged" | "issue_closed"));
        if closed_by_resolution || lifted.contains(&job_id) {
            candidates.push((job_id, session_id));
        }
    }
    drop(rows);

    for (job_id, session_id) in candidates {
        let Some(session) = crate::sessions::queries::load_session_conn(conn, &session_id).await?
        else {
            continue;
        };
        crate::sessions::queries::rotate_session_conn(
            conn,
            &session,
            &job_id,
            &session.backend,
            crate::sessions::queries::RotationReason::Reopened,
            None,
        )
        .await?;
    }
    Ok(())
}

/// Close the sessions of every job on the issue with the resolution's `reason`,
/// whatever the job's status, returning the ids it closed: a resolved issue's
/// work takes no turns until a reopen continues it.
async fn close_sessions_for_issue_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    reason: SessionCloseReason,
    now: i64,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query("SELECT id FROM jobs WHERE issue_id = ?1", params![issue_id])
        .await?;
    let mut job_ids = Vec::new();
    while let Some(row) = rows.next().await? {
        job_ids.push(row.text(0)?);
    }
    drop(rows);

    let mut closed = Vec::new();
    for job_id in &job_ids {
        closed.extend(close_job_sessions_conn(conn, job_id, reason, now).await?);
    }
    Ok(closed)
}

/// Returns whether endorsements were released; the caller settles the queue after commit.
pub async fn delete_db(db: &LocalDb, issue_id: &str, device_id: &str) -> Result<bool, CairnError> {
    let issue_id = issue_id.to_string();
    let device_id = device_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let issue_id = issue_id.clone();
        let device_id = device_id.clone();
        Box::pin(async move {
            let released =
                super::endorsement::release_for_issue(conn, &issue_id, "deleted", now, &device_id)
                    .await?;
            // Owner-specific references that are not rooted at a job.
            conn.execute(
                "DELETE FROM execution_trigger_sources
                 WHERE triggered_execution_id IN (SELECT id FROM executions WHERE issue_id = ?1)",
                params![issue_id.as_str()],
            )
            .await?;
            conn.execute(
                "DELETE FROM merge_requests WHERE issue_id = ?1",
                params![issue_id.as_str()],
            )
            .await?;
            crate::jobs::cleanup::delete_owned_jobs(
                conn,
                crate::jobs::cleanup::JobOwner::Issue,
                &issue_id,
            )
            .await?;
            conn.execute(
                "DELETE FROM issues WHERE id = ?1",
                params![issue_id.as_str()],
            )
            .await?;
            Ok(released > 0)
        })
    })
    .await
    .map_err(CairnError::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, VerificationMethod, VerificationRecord,
        VerificationStatus, VerificationStrength,
    };

    async fn window_db() -> LocalDb {
        let db = crate::storage::migrated_test_db("issue-window.db").await;
        let mut sql = String::from("INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p', 'default', 'P', 'P', '/tmp/p', 1, 1);");
        for (n, status) in [
            "backlog", "queued", "parked", "active", "waiting", "complete", "failed",
        ]
        .iter()
        .enumerate()
        {
            sql.push_str(&format!("INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('u{n}', 'p', {}, 'unfinished', '{status}', 'backlog', 'none', 1, 1);", n + 1));
        }
        for n in 10..20 {
            let status = if n % 2 == 0 { "merged" } else { "closed" };
            sql.push_str(&format!("INSERT INTO issues(id, project_id, number, title, status, progress, attention, merged_at, closed_at, created_at, updated_at) VALUES('f{n}', 'p', {n}, 'finished', '{status}', 'backlog', 'none', {}, {}, 1, 1);", n / 2, n / 3));
        }
        sql.push_str("INSERT INTO issues(id, project_id, number, title, status, progress, attention, dismissed_at, created_at, updated_at) VALUES('dismissed', 'p', 30, 'dismissed', 'backlog', 'backlog', 'none', 1, 1, 1), ('dismissed-finished', 'p', 31, 'dismissed finished', 'closed', 'complete', 'none', 1, 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('q', 'default', 'Q', 'Q', '/tmp/q', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('foreign', 'q', 1, 'other project', 'closed', 'complete', 'none', 1, 1);");
        db.execute_script(&sql).await.unwrap();
        db
    }

    #[tokio::test]
    async fn finished_window_walk_and_id_lookup() {
        let db = window_db().await;
        let mut page = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
            .await
            .unwrap();
        assert_eq!(page.finished_totals.merged, 5);
        assert_eq!(page.finished_totals.closed, 5);
        assert_eq!(page.issues.len(), 10);
        assert_eq!(
            page.issues
                .iter()
                .filter(|i| !i.status.is_finished())
                .count(),
            7
        );
        assert_eq!(
            page.issues
                .iter()
                .filter(|i| i.status.is_finished())
                .map(|i| i.number)
                .collect::<Vec<_>>(),
            [19, 18, 17]
        );
        let mut seen = std::collections::HashSet::new();
        loop {
            for issue in page.issues {
                assert!(seen.insert(issue.id));
            }
            let Some(cursor) = page.older_cursor else {
                break;
            };
            page = list_page(
                &db,
                "p",
                &IssueListQuery::Older {
                    cursor: cursor.parse().unwrap(),
                    limit: 3,
                },
            )
            .await
            .unwrap();
            assert!(page.issues.iter().all(|i| i.status.is_finished()));
        }
        assert_eq!(seen.len(), 17);
        assert!(!seen.contains("dismissed"));
        let page = list_page(
            &db,
            "p",
            &IssueListQuery::Ids(vec![
                "dismissed".into(),
                "dismissed-finished".into(),
                "f10".into(),
                "u6".into(),
                "foreign".into(),
            ]),
        )
        .await
        .unwrap();
        assert_eq!(page.issues.len(), 4);
        let numbers = page.issues.iter().map(|i| i.number).collect::<Vec<_>>();
        assert!(numbers.windows(2).all(|w| w[0] > w[1]), "{numbers:?}");
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", ids_list_sql(2)),
                params!["p", "f10", "u6"],
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(
            plan.contains("USING INDEX sqlite_autoindex_issues_1 (id=?)"),
            "{plan}"
        );
        assert!(!plan.contains("idx_issues_project_id"), "{plan}");
        assert!(page.issues.iter().any(|i| i.id == "dismissed"));
        assert!(page.issues.iter().any(|i| i.id == "dismissed-finished"));
        assert!(!page.issues.iter().any(|i| i.id == "foreign"));
        assert!(page.older_cursor.is_none());
        assert!(list_page(&db, "p", &IssueListQuery::Ids(vec![]))
            .await
            .unwrap()
            .issues
            .is_empty());
        let wire = IssueListPage {
            issues: page.issues.iter().map(IssueListRow::from).collect(),
            older_cursor: page.older_cursor,
            finished_totals: page.finished_totals,
        };
        let json = serde_json::to_value(wire).unwrap();
        assert_eq!(json["finishedTotals"]["merged"], 5);
        assert!(json["olderCursor"].is_null());
        assert!(json["issues"][0].get("description").is_none());
    }

    #[tokio::test]
    async fn same_second_finish_can_join_an_older_page_and_fresh_walk_is_unique() {
        let db = window_db().await;
        let head = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
            .await
            .unwrap();
        let cursor: IssueListCursor = head.older_cursor.unwrap().parse().unwrap();
        db.execute(
            "UPDATE issues SET status = 'closed', closed_at = ?1 WHERE id = 'u0'",
            params![cursor.finished_at],
        )
        .await
        .unwrap();
        let mut cursor = Some(cursor);
        let mut joined = 0;
        while let Some(older) = cursor {
            let page = list_page(
                &db,
                "p",
                &IssueListQuery::Older {
                    cursor: older,
                    limit: 3,
                },
            )
            .await
            .unwrap();
            joined += page.issues.iter().filter(|i| i.id == "u0").count();
            cursor = page.older_cursor.map(|value| value.parse().unwrap());
        }
        assert_eq!(joined, 1);
        let mut page = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
            .await
            .unwrap();
        let mut seen = std::collections::HashSet::new();
        loop {
            for issue in page.issues {
                assert!(seen.insert(issue.id));
            }
            let Some(cursor) = page.older_cursor else {
                break;
            };
            page = list_page(
                &db,
                "p",
                &IssueListQuery::Older {
                    cursor: cursor.parse().unwrap(),
                    limit: 3,
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(seen.len(), 17);
    }

    #[tokio::test]
    async fn finished_walk_survives_reopens_and_new_finishes() {
        let db = window_db().await;
        let page = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
            .await
            .unwrap();
        let mut seen = page
            .issues
            .iter()
            .filter(|i| i.status.is_finished())
            .map(|i| i.id.clone())
            .collect::<std::collections::HashSet<_>>();
        db.execute_script(
            "UPDATE issues SET status = 'active' WHERE id IN ('f10','f19');
            UPDATE issues SET status = 'closed', closed_at = 100 WHERE id = 'u0';",
        )
        .await
        .unwrap();
        let mut cursor = page.older_cursor;
        while let Some(older) = cursor {
            let page = list_page(
                &db,
                "p",
                &IssueListQuery::Older {
                    cursor: older.parse().unwrap(),
                    limit: 3,
                },
            )
            .await
            .unwrap();
            for issue in page.issues {
                assert_ne!(issue.id, "f10");
                assert_ne!(issue.id, "u0");
                assert!(seen.insert(issue.id));
            }
            cursor = page.older_cursor;
        }
        assert_eq!(seen.len(), 9);
        for n in 11..20 {
            assert!(seen.contains(&format!("f{n}")));
        }
        let fresh = list_page(&db, "p", &IssueListQuery::Head { limit: 3 })
            .await
            .unwrap();
        for id in ["f10", "f19"] {
            assert!(fresh
                .issues
                .iter()
                .any(|i| i.id == id && !i.status.is_finished()));
        }
        assert!(fresh
            .issues
            .iter()
            .any(|i| i.id == "u0" && i.status.is_finished()));
    }

    #[tokio::test]
    async fn repeated_resolution_preserves_its_timestamp_and_evidence() {
        let db = crate::storage::migrated_test_db("resolution-retry.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1);",
        )
        .await
        .unwrap();
        let mut clock = crate::services::testing::MockClock::new();
        clock.expect_now().times(1).return_const(100_i64);
        assert!(
            resolve(&db, &clock, "i", Resolution::Merged, "device")
                .await
                .unwrap()
                .became_terminal
        );
        let before = db
            .query_one(
                "SELECT merged_at,completed_at,updated_at FROM issues WHERE id='i'",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        let mut later = crate::services::testing::MockClock::new();
        later.expect_now().times(1).return_const(200_i64);
        assert!(
            !resolve(&db, &later, "i", Resolution::Merged, "device")
                .await
                .unwrap()
                .became_terminal
        );
        let after = db
            .query_one(
                "SELECT merged_at,completed_at,updated_at FROM issues WHERE id='i'",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(before, (100, 100, 100));
        assert_eq!(after, before);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM tenet_evidence_events WHERE source_uri='cairn://p/p/1'",
                (),
            )
            .await
            .unwrap(),
            Some(1)
        );
    }

    fn authorship(author: PrincipalRef) -> IssueAuthorship {
        let verification = VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some("session-1".into()),
            None,
            VerificationStrength::new("session-bound").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::ResourcePatch,
            Address::Resource {
                node: "cairn://p/demo/1/1/builder".into(),
            },
            verification,
            2,
            None,
        )
        .unwrap();
        IssueAuthorship::new(
            author.clone(),
            AppearanceSnapshot::new(author, evidence, Vec::new(), None).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn installation_machine_authorship_is_local_and_decision_timed() {
        let authorship = installation_machine_authorship("installation-1", 42).unwrap();
        assert_eq!(
            authorship.author,
            PrincipalRef::Machine {
                device_id: "installation-1".into()
            }
        );
        let evidence = authorship.appearance.evidence();
        assert_eq!(evidence.at, 42);
        assert_eq!(evidence.verification.verified_at(), 42);

        assert!(installation_machine_authorship("", 42).is_err());
        assert!(installation_machine_authorship("installation-1", -1).is_err());
    }

    #[test]
    fn issue_authorship_codec_is_paired_and_fail_closed() {
        let valid = authorship(PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: Some("run-1".into()),
        });
        let (author_json, appearance_json) = encode_issue_authorship(&valid).unwrap();
        assert_eq!(
            decode_issue_authorship(Some(author_json.clone()), Some(appearance_json.clone()))
                .unwrap(),
            Some(valid)
        );
        assert_eq!(decode_issue_authorship(None, None).unwrap(), None);
        assert!(decode_issue_authorship(Some(author_json.clone()), None).is_err());
        assert!(decode_issue_authorship(None, Some(appearance_json.clone())).is_err());
        assert!(decode_issue_authorship(Some("{}".into()), Some(appearance_json.clone())).is_err());
        assert!(decode_issue_authorship(
            Some(
                serde_json::to_string(&PrincipalRef::Machine {
                    device_id: "other".into()
                })
                .unwrap()
            ),
            Some(appearance_json)
        )
        .is_err());
        assert!(IssueAuthorship::new(
            PrincipalRef::Agent {
                node: "cairn://p/demo/1/1/builder".into(),
                run_id: None,
            },
            authorship(PrincipalRef::Machine {
                device_id: "machine".into(),
            })
            .appearance,
        )
        .is_err());
    }

    /// Canonical create keeps the authenticated filing job as creator provenance
    /// on thread children, whether the thread was named explicitly or inferred
    /// from the filing run, exactly as it always has on issue children. A child
    /// with no parent edge records no filer.
    #[tokio::test]
    async fn canonical_create_retains_the_authenticated_filer_on_thread_children() {
        let db = crate::storage::migrated_test_db("issue-create-thread-filer.db").await;
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, next_issue_number, created_at, updated_at)
            VALUES('p', 'default', 'P', 'prj', '/tmp/prj', 2, 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
            VALUES('t', 'p', 'topic', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
            VALUES('parent', 'p', 1, 'Parent', 1, 1);
            INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
            VALUES('session', 't', 'p', 'running', 'thread', 'Thread', 1, 1);
            ",
        )
        .await
        .unwrap();

        async fn file(
            db: &LocalDb,
            parent_uri: Option<&str>,
            inferred_thread: Option<&str>,
        ) -> (Option<String>, Option<String>, Option<String>) {
            let context = IssueCreationContext {
                parent_uri: parent_uri.map(str::to_string),
                inferred_parent_thread_id: inferred_thread.map(str::to_string),
                parent_job_id: Some("session".into()),
            };
            {
                let (issue, _) = create_with_context(
                    db,
                    &crate::services::RealClock,
                    CreateIssue {
                        project_id: "p".into(),
                        title: "Filed".into(),
                        description: None,
                        backend_override: None,
                        label_ids: None,
                    },
                    authorship(PrincipalRef::Agent {
                        node: "cairn://p/prj/topic".into(),
                        run_id: Some("run-1".into()),
                    }),
                    context,
                )
                .await
                .unwrap();
                db.query_one(
                    "SELECT parent_issue_id, parent_thread_id, parent_job_id
                     FROM issues WHERE id = ?1",
                    params![issue.id.as_str()],
                    |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap()
            }
        }
        let some = |value: &str| Some(value.to_string());

        assert_eq!(
            file(&db, Some("cairn://p/prj/topic"), None).await,
            (None, some("t"), some("session")),
            "an explicitly thread-parented child keeps its filer"
        );
        assert_eq!(
            file(&db, None, Some("t")).await,
            (None, some("t"), some("session")),
            "a child inferred onto the filing run's thread keeps its filer"
        );
        assert_eq!(
            file(&db, Some("cairn://p/prj/1"), None).await,
            (some("parent"), None, some("session")),
            "an issue-parented child keeps its filer"
        );
        assert_eq!(
            file(&db, None, None).await,
            (None, None, None),
            "an unparented child records no filer"
        );
    }

    #[tokio::test]
    async fn sidebar_active_query_is_visible_ordered_and_bounded() {
        let db = crate::storage::migrated_test_db("sidebar-active-query.db").await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
            VALUES('team-1', 'Team', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, hidden, is_workspace, created_at, updated_at)
            VALUES
              ('alpha', 'default', 'Alpha', 'ALP', '/tmp/alpha', 0, 0, 1, 1),
              ('hidden', 'default', 'Hidden', 'HID', '/tmp/hidden', 1, 0, 1, 1),
              ('team-home', 'team-1', 'Team config', 'TEAM', '/tmp/team', 0, 1, 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES
              ('waiting-high', 'alpha', 99, 'Waiting high', 'waiting', 'waiting', 'none', 1, 1),
              ('active-low', 'alpha', 1, 'Active low', 'active', 'active', 'none', 1, 1),
              ('dismissed', 'alpha', 2, 'Dismissed', 'active', 'active', 'none', 1, 1),
              ('hidden-issue', 'hidden', 1, 'Hidden', 'active', 'active', 'none', 1, 1),
              ('team-home-issue', 'team-home', 1, 'Config', 'active', 'active', 'none', 1, 1);
            UPDATE issues SET dismissed_at = 2 WHERE id = 'dismissed';",
        )
        .await
        .unwrap();

        let rows = list_sidebar_active(&db, 2).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].issue_title, "Active low");
        assert_eq!(rows[1].issue_title, "Waiting high");
    }

    async fn seeded_relation_db() -> LocalDb {
        let db = crate::storage::migrated_test_db("issue-list-relations.db").await;
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p-one', 'default', 'One', 'ONE', '/tmp/one', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p-two', 'default', 'Two', 'TWO', '/tmp/two', 1, 1);

            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('i-one', 'p-one', 1, 'One', 'backlog', 'backlog', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('i-two', 'p-one', 2, 'Two', 'merged', 'complete', 'none', 2, 2);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('i-three', 'p-one', 3, 'Three', 'closed', 'complete', 'none', 3, 3);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('parent', 'p-one', 4, 'Parent', 'backlog', 'backlog', 'none', 4, 4);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('x-one', 'p-two', 1, 'External', 'active', 'active', 'none', 5, 5);
            UPDATE issues SET parent_issue_id = 'parent' WHERE id IN ('i-one', 'i-two');

            INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
            VALUES('label-zulu', 'default', 'zulu', '#111111', 1, 1);
            INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
            VALUES('label-alpha', 'default', 'Alpha', '#222222', 2, 2);
            INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
            VALUES('label-beta', 'default', 'Beta', '#333333', 3, 3);
            INSERT INTO issue_labels(issue_id, label_id, created_at)
            VALUES('i-one', 'label-zulu', 1);
            INSERT INTO issue_labels(issue_id, label_id, created_at)
            VALUES('i-one', 'label-alpha', 2);
            INSERT INTO issue_labels(issue_id, label_id, created_at)
            VALUES('i-two', 'label-beta', 3);
            ",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn list_and_list_children_preserve_relation_semantics_and_ordering() {
        let db = seeded_relation_db().await;

        let issues = list_page(&db, "p-one", &IssueListQuery::default())
            .await
            .unwrap()
            .issues;
        assert_eq!(
            issues
                .iter()
                .map(|issue| issue.id.as_str())
                .collect::<Vec<_>>(),
            vec!["parent", "i-one", "i-three", "i-two"]
        );

        let issue_one = issues.iter().find(|issue| issue.id == "i-one").unwrap();
        assert_eq!(
            issue_one
                .labels
                .iter()
                .map(|label| label.name.as_str())
                .collect::<Vec<_>>(),
            vec!["Alpha", "zulu"]
        );

        let issue_two = issues.iter().find(|issue| issue.id == "i-two").unwrap();
        assert_eq!(issue_two.labels[0].name, "Beta");

        let single = get(&db, "i-one").await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_string(&single).unwrap(),
            serde_json::to_string(issue_one).unwrap()
        );

        let children = list_children(&db, "parent").await.unwrap();
        assert_eq!(
            children
                .iter()
                .map(|issue| issue.id.as_str())
                .collect::<Vec<_>>(),
            vec!["i-two", "i-one"]
        );
        assert_eq!(children[1].labels, issue_one.labels);
    }

    /// The conditional adoption sets a thread edge only on an issue that hangs
    /// from nothing. A parent assigned before it runs (the race an explicit
    /// patch between a filing's read and its write makes) stands and is
    /// reported; a thread of another project is refused; creator provenance
    /// is never touched.
    #[tokio::test]
    async fn adoption_sets_a_thread_edge_only_where_none_exists() {
        let db = crate::storage::migrated_test_db("issue-adopt-conditional.db").await;
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p', 'default', 'P', 'P', '/tmp/p', 1, 1),
                  ('q', 'default', 'Q', 'Q', '/tmp/q', 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
            VALUES('t-mine', 'p', 'mine', 1, 1), ('t-other', 'p', 'other', 1, 1),
                  ('t-foreign', 'q', 'mine', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
            VALUES('creator', 'p', 'running', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                               parent_job_id, created_at, updated_at)
            VALUES('loose', 'p', 1, 'Loose', 'active', 'active', 'none', 'creator', 1, 1),
                  ('raced', 'p', 2, 'Raced', 'active', 'active', 'none', NULL, 1, 1),
                  ('raced-issue', 'p', 3, 'Raced', 'active', 'active', 'none', NULL, 1, 1);
            ",
        )
        .await
        .unwrap();
        let adopt = |issue: &'static str, thread: &'static str| {
            let db = &db;
            async move {
                db.write(move |conn| {
                    Box::pin(async move {
                        adopt_unparented_into_thread_conn(conn, "p", issue, thread, 7).await
                    })
                })
                .await
            }
        };
        let edge = |issue: &'static str| {
            let db = &db;
            async move {
                db.query_one(
                    "SELECT parent_issue_id, parent_thread_id, parent_job_id FROM issues WHERE id = ?1",
                    params![issue],
                    |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap()
            }
        };

        assert_eq!(
            adopt("loose", "t-mine").await.unwrap(),
            ThreadAdoption::Adopted("t-mine".into())
        );
        assert_eq!(
            edge("loose").await,
            (None, Some("t-mine".into()), Some("creator".into()))
        );

        // A parent set in between, of either kind, wins.
        db.execute(
            "UPDATE issues SET parent_thread_id = 't-other' WHERE id = 'raced'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            adopt("raced", "t-mine").await.unwrap(),
            ThreadAdoption::AlreadyParented(ParentEdge::Thread("t-other".into()))
        );
        assert_eq!(edge("raced").await.1.as_deref(), Some("t-other"));
        db.execute(
            "UPDATE issues SET parent_issue_id = 'loose' WHERE id = 'raced-issue'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            adopt("raced-issue", "t-mine").await.unwrap(),
            ThreadAdoption::AlreadyParented(ParentEdge::Issue("loose".into()))
        );
        assert_eq!(
            edge("raced-issue").await,
            (Some("loose".into()), None, None)
        );

        db.execute(
            "UPDATE issues SET parent_thread_id = NULL WHERE id = 'raced'",
            (),
        )
        .await
        .unwrap();
        assert!(adopt("raced", "t-foreign").await.is_err());
        assert_eq!(edge("raced").await, (None, None, None));
    }

    /// The desktop's `Issue` type is hand-maintained TypeScript, so nothing but
    /// a test holds the two shapes together. The threads cutover added the
    /// column and the TypeScript field but not the Rust one, so every client
    /// read `undefined` for every thread child from the cutover onward with no
    /// compiler or suite noticing. Assert the serialized payload rather than
    /// only the struct field: the camelCase key is what crosses the wire.
    #[tokio::test]
    async fn listed_issues_carry_their_parent_thread_on_the_wire() {
        let db = crate::storage::migrated_test_db("issue-parent-thread.db").await;
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p-one', 'default', 'One', 'ONE', '/tmp/one', 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
            VALUES('t-one', 'p-one', 'thread-ux', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
            VALUES('child', 'p-one', 1, 'Thread child', 'active', 'active', 'none', 't-one', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('loose', 'p-one', 2, 'Unparented', 'active', 'active', 'none', 2, 2);
            ",
        )
        .await
        .unwrap();

        let issues = list_page(&db, "p-one", &IssueListQuery::default())
            .await
            .unwrap()
            .issues;
        let child = issues.iter().find(|issue| issue.id == "child").unwrap();
        let loose = issues.iter().find(|issue| issue.id == "loose").unwrap();
        assert_eq!(child.parent_thread_id.as_deref(), Some("t-one"));
        assert_eq!(child.parent_issue_id, None);
        assert_eq!(loose.parent_thread_id, None);

        let wire = serde_json::to_value(child).unwrap();
        assert_eq!(wire["parentThreadId"], serde_json::json!("t-one"));
        assert_eq!(wire["parentIssueId"], serde_json::Value::Null);

        // `get` reads through the same column list: loading one issue must show
        // the same edge the list does.
        let single = get(&db, "child").await.unwrap().unwrap();
        assert_eq!(single.parent_thread_id.as_deref(), Some("t-one"));
    }

    /// Every issue read carries its held executions with their rendered gates,
    /// which is what the issue list and sidebar display.
    #[tokio::test]
    async fn hydrated_issues_carry_their_held_executions() {
        use crate::execution::gates::census::test_support::hold_execution;
        let db = seeded_relation_db().await;
        db.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('e-done','r','i-one','p-one','complete',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-held','r','i-one','p-one','held',2,2);",
        )
        .await
        .unwrap();
        hold_execution(&db, "e-held").await;

        let (one, two) = db
            .read(|conn| {
                Box::pin(async move {
                    Ok((
                        load_optional_conn(conn, "i-one").await?.unwrap(),
                        load_optional_conn(conn, "i-two").await?.unwrap(),
                    ))
                })
            })
            .await
            .unwrap();
        assert_eq!(one.held_executions.len(), 1);
        assert_eq!(one.held_executions[0].execution_id, "e-held");
        assert_eq!(one.held_executions[0].seq, Some(2));
        assert!(two.held_executions.is_empty());
    }

    /// The head reads totals and the two status groups, then only the returned
    /// ids' stored relations in bounded chunks. Gate reads occur only for
    /// chunks containing gated executions.
    #[tokio::test]
    async fn a_list_read_runs_only_its_stored_reads() {
        use crate::execution::gates::census::{oracle, test_support::hold_execution};
        let db = crate::storage::migrated_test_db("issue-list-statements.db").await;
        let mut script = String::from(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);",
        );
        for number in 1..=1_200 {
            script.push_str(&format!(
                "INSERT INTO issues(id, project_id, number, title, description, status, progress, attention, created_at, updated_at)
                   VALUES('i{number}', 'p', {number}, 'Issue {number}', 'A long description', 'backlog', 'backlog', 'none', 1, 1);"
            ));
        }
        script.push_str(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e3', 'r', 'i3', 'p', 'held', 1, 1), ('e900', 'r', 'i900', 'p', 'held', 1, 1);",
        );
        db.execute_script(&script).await.unwrap();
        hold_execution(&db, "e3").await;
        hold_execution(&db, "e900").await;

        let before = db.read_statement_count();
        let issues = list_page(&db, "p", &IssueListQuery::default())
            .await
            .unwrap()
            .issues;
        let after = db.read_statement_count();
        assert_eq!(issues.len(), 1_200);
        assert_eq!(
            after - before,
            11,
            "totals, unfinished, finished; three chunks of labels and standings, two gate reads"
        );
        let held: Vec<&str> = issues
            .iter()
            .filter(|issue| !issue.held_executions.is_empty())
            .map(|issue| issue.id.as_str())
            .collect();
        assert_eq!(held, vec!["i900", "i3"]);
        assert!(issues.iter().all(|issue| issue.description.is_empty()));

        let ids: Vec<String> = issues.iter().map(|issue| issue.id.clone()).collect();
        let before = db.read_statement_count();
        db.read(move |conn| {
            let ids = ids.clone();
            Box::pin(async move { oracle::gated_executions_for_issues_conn(conn, &ids).await })
        })
        .await
        .unwrap();
        assert_eq!(
            db.read_statement_count() - before,
            5,
            "the derivation: three census statements and two gate statements"
        );
    }

    /// The list carries every field an issue's own read does except its
    /// description, under the same wire names.
    #[tokio::test]
    async fn a_list_row_is_the_issue_without_its_description() {
        let db = seeded_relation_db().await;
        db.execute(
            "UPDATE issues SET description = 'Body' WHERE id = 'i-one'",
            (),
        )
        .await
        .unwrap();
        let issue = get(&db, "i-one").await.unwrap().unwrap();
        assert_eq!(issue.description, "Body");
        let mut expected = serde_json::to_value(&issue).unwrap();
        expected.as_object_mut().unwrap().remove("description");
        assert_eq!(
            serde_json::to_value(IssueListRow::from(&issue)).unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn relation_hydration_query_count_is_bounded_by_families() {
        let db = seeded_relation_db().await;

        let (all_queries, one_query) = db
            .read(|conn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT {ISSUE_COLUMNS} FROM issues WHERE project_id = ?1 ORDER BY number DESC"
                    );
                    let mut rows = conn.query(&sql, params!["p-one"]).await?;
                    let mut issues = Vec::new();
                    while let Some(row) = rows.next().await? {
                        issues.push(issue_from_row(&row)?);
                    }

                    let mut all_queries = Vec::new();
                    hydrate_issue_relations_with_observer(conn, &mut issues, &mut |query| {
                        all_queries.push(query)
                    })
                    .await?;

                    let mut one_issue = vec![issues
                        .into_iter()
                        .find(|issue| issue.id == "i-one")
                        .unwrap()];
                    let mut one_query = Vec::new();
                    hydrate_issue_relations_with_observer(conn, &mut one_issue, &mut |query| {
                        one_query.push(query)
                    })
                    .await?;
                    Ok((all_queries, one_query))
                })
            })
            .await
            .unwrap();

        let expected = vec![RelationQuery::Labels, RelationQuery::HeldExecutions];
        assert_eq!(all_queries, expected);
        assert_eq!(one_query, expected);
    }

    #[tokio::test]
    async fn delete_db_removes_full_run_subtree() {
        // Regression: a worked-on issue has runs/sessions/turns plus a PR and a
        // trigger source. Those reference the subtree without ON DELETE CASCADE,
        // so a naive delete hit "foreign key constraint failed".
        let db = crate::storage::migrated_test_db("issue-delete-full-subtree.db").await;
        db.execute_script(
            "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'prj', '/tmp/prj', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Issue', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe', 'issue-1', 'project-1', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('job-1', 'exec-1', 'issue-1', 'project-1', 'builder', 'builder', 'complete', 1, 1);
            INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('run-1', 'project-1', 'issue-1', 'job-1', 'live', 1, 1, 'resume');
            INSERT INTO sessions(id, job_id, created_at, updated_at)
             VALUES ('sess-1', 'job-1', 1, 1);
            INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at)
             VALUES ('turn-1', 'sess-1', 'run-1', 1, 1, 1);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr-1', 'job-1', 'project-1', 'issue-1', 'PR', 'src', 'dst', 'open', 1, 1);
            INSERT INTO execution_trigger_sources(id, source_job_id, triggered_execution_id, created_at)
             VALUES ('ets-1', 'job-1', 'exec-1', 1);
            INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-1', 'run-1', 1, 1, 'message', '{}', 1, 'turn-1');
            INSERT INTO prompts(id, run_id, questions, created_at, turn_id)
             VALUES ('prompt-1', 'run-1', '[]', 1, 'turn-1');
            INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, created_at, turn_id)
             VALUES ('perm-1', 'run-1', 'tu-1', 'run', '{}', 1, 'turn-1');
            INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
             VALUES ('art-1', 'job-1', 'plan', '{}', 1, 1);
            INSERT INTO artifacts(id, job_id, artifact_type, data, parent_version_id, created_at, updated_at)
             VALUES ('art-2', 'job-1', 'plan', '{}', 'art-1', 1, 1);
            UPDATE jobs SET current_turn_id = 'turn-1', resume_session_id = 'sess-1' WHERE id = 'job-1';
            ",
        )
        .await
        .unwrap();

        endorsement_lifecycle_tests::seed(&db, "issue-1").await;
        assert!(delete_db(&db, "issue-1", "test-device").await.unwrap());
        endorsement_lifecycle_tests::assert_released(&db, "issue-1", "deleted").await;

        for (table, sql) in [
            ("issues", "SELECT COUNT(*) FROM issues WHERE id = 'issue-1'"),
            (
                "jobs",
                "SELECT COUNT(*) FROM jobs WHERE issue_id = 'issue-1'",
            ),
            (
                "runs",
                "SELECT COUNT(*) FROM runs WHERE issue_id = 'issue-1'",
            ),
            (
                "executions",
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'issue-1'",
            ),
            (
                "sessions",
                "SELECT COUNT(*) FROM sessions WHERE id = 'sess-1'",
            ),
            ("turns", "SELECT COUNT(*) FROM turns WHERE id = 'turn-1'"),
            ("events", "SELECT COUNT(*) FROM events WHERE id = 'ev-1'"),
            (
                "prompts",
                "SELECT COUNT(*) FROM prompts WHERE id = 'prompt-1'",
            ),
            (
                "permission_requests",
                "SELECT COUNT(*) FROM permission_requests WHERE id = 'perm-1'",
            ),
            (
                "artifacts",
                "SELECT COUNT(*) FROM artifacts WHERE job_id = 'job-1'",
            ),
            (
                "merge_requests",
                "SELECT COUNT(*) FROM merge_requests WHERE id = 'mr-1'",
            ),
            (
                "execution_trigger_sources",
                "SELECT COUNT(*) FROM execution_trigger_sources WHERE id = 'ets-1'",
            ),
        ] {
            let count = db.query_one(sql, (), |row| row.i64(0)).await.unwrap();
            assert_eq!(count, 0, "{table} rows should be gone after delete");
        }
    }
    #[tokio::test]
    async fn delete_db_removes_issue_run_without_job() {
        let db = crate::storage::migrated_test_db("issue-delete-jobless-run.db").await;
        db.execute_script(
            "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-jobless', 'default', 'Project', 'JOBLESS', '/tmp/jobless', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-jobless', 'project-jobless', 1, 'Issue', 1, 1);
            INSERT INTO runs(id, project_id, issue_id, status, created_at, updated_at, start_mode)
             VALUES ('run-jobless', 'project-jobless', 'issue-jobless', 'live', 1, 1, 'resume');
            INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('event-jobless', 'run-jobless', 1, 1, 'message', '{}', 1);
            ",
        )
        .await
        .unwrap();

        delete_db(&db, "issue-jobless", "test-device")
            .await
            .unwrap();

        for table in ["events", "runs", "issues"] {
            let count = db
                .query_one(
                    format!("SELECT COUNT(*) FROM {table} WHERE id LIKE '%jobless'"),
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(count, 0, "{table}");
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod endorsement_lifecycle_tests {
    use crate::storage::{LocalDb, RowExt};
    use cairn_db::turso::params;

    pub async fn seed(db: &LocalDb, issue_id: &str) {
        db.execute(
            "INSERT INTO issue_endorsements(issue_id,principal_key,reason,since)
             VALUES (?1,'thread:release-test','keep the reason',1),
                    ('release-peer','thread:release-test','other work',1)",
            params![issue_id],
        )
        .await
        .unwrap();
    }

    pub async fn assert_released(db: &LocalDb, issue_id: &str, cause: &str) {
        assert_eq!(
            db.query_opt_text(
                "SELECT ended_by FROM issue_endorsements WHERE issue_id=?1",
                params![issue_id],
            )
            .await
            .unwrap()
            .as_deref(),
            Some(cause)
        );
        assert_eq!(db.query_one(
            "SELECT COUNT(*) FROM issue_endorsements WHERE principal_key='thread:release-test' AND ended_at IS NULL",
            (), |row| row.i64(0),
        ).await.unwrap(), 1, "the surviving endorsement regains the whole unit");
        assert_eq!(db.query_one(
            "SELECT COUNT(*) FROM issue_endorsement_events WHERE issue_id=?1 AND action='release' AND cause=?2 AND reason='keep the reason'",
            params![issue_id, cause], |row| row.i64(0),
        ).await.unwrap(), 1, "release is audited exactly once and preserves its reason");
    }
}
