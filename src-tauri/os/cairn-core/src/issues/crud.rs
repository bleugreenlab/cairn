use crate::error::CairnError;
use crate::issues::relations;
use crate::models::{
    CreateIssue, Issue, IssueAttention, IssueProgress, IssueStatus, Label, UpdateIssue,
};
use crate::transitions::Resolution;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::ids;
use cairn_core_base::issues::authorship::{
    encode_issue_authorship, is_verified_operator_appearance, IssueAuthorship,
};
use cairn_core_base::issues::queries::{
    issue_from_row, issue_project_conn, list_page_conn, IssueListPage, IssueListQuery,
    ISSUE_COLUMNS,
};
#[cfg(test)]
use cairn_core_base::issues::queries::{
    IssueListCursor, FINISHED_AT, FINISHED_STATUSES, LIST_COLUMNS,
};
use cairn_core_base::labels::attach;
use cairn_core_base::services::Clock;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_workflow::advancement::{close_job_sessions_conn, SessionCloseReason};
use std::sync::Arc;

fn db_internal(message: impl Into<String>) -> DbError {
    DbError::internal(message.into())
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum RelationQuery {
    Labels,
    HeldExecutions,
}

async fn hydrate_issue_relations(
    conn: &cairn_core_base::storage::TrackedConnection,
    issues: &mut [Issue],
) -> DbResult<()> {
    hydrate_issue_relations_with_observer(conn, issues, &mut |_| {}).await
}

#[doc(hidden)]
pub async fn hydrate_issue_relations_with_observer(
    conn: &cairn_core_base::storage::TrackedConnection,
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

#[doc(hidden)]
pub async fn load_optional_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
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
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
) -> DbResult<Issue> {
    load_optional_conn(conn, id)
        .await?
        .ok_or_else(|| db_internal(format!("issue not found: {id}")))
}

#[derive(Debug, Clone, Default)]
pub struct IssueCreationContext {
    pub parent_uri: Option<String>,
    pub inferred_parent_thread_id: Option<String>,
    pub parent_job_id: Option<String>,
}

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

#[derive(Debug, Clone, PartialEq)]
pub enum ThreadAdoption {
    Adopted(String),
    AlreadyParented(ParentEdge),
}

#[doc(hidden)]
pub async fn adopt_unparented_into_thread_conn(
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

pub async fn create_with_context(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateIssue,
    authorship: IssueAuthorship,
    context: IssueCreationContext,
) -> Result<(Issue, Vec<Label>), CairnError> {
    let id = ids::mint_child(&input.project_id);
    create_with_delegations(db, clock, &id, input, authorship, context, Vec::new()).await
}

pub async fn create_with_delegations(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    input: CreateIssue,
    authorship: IssueAuthorship,
    context: IssueCreationContext,
    delegations: Vec<cairn_db::storage::authority::Delegation>,
) -> Result<(Issue, Vec<Label>), CairnError> {
    let project_id = input.project_id.clone();
    let id = id.to_string();
    let now = clock.now();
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
        let delegations = delegations.clone();
        Box::pin(async move {
            let created = create_conn(conn, &id, input, authorship, context, now).await?;
            let at = chrono::Utc::now().timestamp();
            for delegation in &delegations {
                cairn_db::storage::authority::delegate_grants_conn(conn, delegation, at).await?;
            }
            Ok(created)
        })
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

pub(crate) async fn create_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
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
    let opening_text_is_operator = authorship.is_verified_operator();
    let (parent_issue_id, parent_thread_id) = match context.parent_uri.as_deref() {
        Some(parent_uri) => match resolve_parent_edge(conn, &project_id, parent_uri).await? {
            ParentEdge::Issue(id) => (Some(id), None),
            ParentEdge::Thread(id) => (None, Some(id)),
        },
        None => (None, context.inferred_parent_thread_id),
    };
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
            parent_thread_id, author_principal_json, appearance_snapshot_json,
            opening_text_is_operator
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, 'backlog', 'backlog', 'none', 0, ?6, ?6, ?7,
            ?8, ?9, ?10, ?11, ?12, ?13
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
            appearance_json.as_str(),
            i64::from(opening_text_is_operator)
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
            let mut page = list_page_conn(conn, &project_id, &query).await?;
            for chunk in page.issues.chunks_mut(cairn_db::sql::IN_LIST_CHUNK) {
                hydrate_issue_relations(conn, chunk).await?;
            }
            Ok(page)
        })
    })
    .await
    .map_err(CairnError::from)
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct IssueListRow<'a> {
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

pub async fn list_page_for_wire(
    dbs: &cairn_core_base::db::DbState,
    project_id: &str,
    query: &IssueListQuery,
) -> Result<Arc<serde_json::value::RawValue>, CairnError> {
    let db = cairn_core_base::projects::crud::owning_db(dbs, project_id).await?;
    let mut page = list_page(&db, project_id, query).await?;
    cairn_core_base::identity::display::resolve_author_displays(&dbs.local, &mut page.issues).await;
    let wire = IssueListPage {
        issues: page.issues.iter().map(IssueListRow::from).collect(),
        older_cursor: page.older_cursor,
        finished_totals: page.finished_totals,
    };
    serde_json::value::to_raw_value(&wire)
        .map(Arc::from)
        .map_err(|error| CairnError::Internal(format!("failed to encode the issue list: {error}")))
}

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
    cairn_core_base::identity::display::resolve_author_displays(db, &mut displayed).await;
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
            cairn_core_base::identity::display::resolve_author_displays(db, &mut page.issues).await;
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
    editor: Option<(&AppearanceSnapshot, Option<&str>)>,
) -> Result<Issue, CairnError> {
    let editor_is_operator =
        editor.is_some_and(|(appearance, _)| is_verified_operator_appearance(appearance));
    let provenance = editor
        .and_then(|(appearance, label)| label.map(|label| (appearance, label)))
        .map(|(appearance, label)| {
            serde_json::to_string(appearance)
                .map(|json| (ids::mint_child(&input.id), label.to_owned(), json))
                .map_err(|error| DbError::internal(error.to_string()))
        })
        .transpose()
        .map_err(CairnError::from)?;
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
        let provenance = provenance.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE issues
                 SET title = COALESCE(?1, title),
                     description = CASE WHEN ?2 IS NULL THEN description ELSE ?2 END,
                     model = CASE WHEN ?3 = 0 THEN model WHEN ?4 IS NULL THEN NULL ELSE ?4 END,
                     updated_at = ?5,
                     opening_text_is_operator = CASE
                         WHEN ?7 = 0 AND (
                             (?1 IS NOT NULL AND ?1 IS NOT title) OR
                             (?2 IS NOT NULL AND ?2 IS NOT COALESCE(description, ''))
                         ) THEN 0 ELSE opening_text_is_operator END
                 WHERE id = ?6",
                params![
                    title.as_deref(),
                    description.as_deref(),
                    if backend_present { 1 } else { 0 },
                    backend_value.as_deref(),
                    now,
                    id.as_str(),
                    i64::from(editor_is_operator)
                ],
            )
            .await?;
            if title.is_some() {
                cairn_db::storage::main_incidents::announce_main_incident_issue(conn, &id).await?;
            }
            if let Some(labels) = label_ids {
                attach::replace_issue_labels(conn, &id, &labels, now)
                    .await
                    .map_err(DbError::Row)?;
            }
            let issue = load_conn(conn, &id).await?;
            if let Some((edit_id, label, appearance)) = provenance {
                conn.execute(
                    "INSERT INTO issue_edit_provenance
                     (id, issue_id, actor_label, appearance_snapshot_json, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![edit_id, id, label, appearance, now],
                )
                .await?;
            }
            Ok(issue)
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

#[derive(Debug)]
pub struct ResolveOutcome {
    pub closed_sessions: Vec<String>,
    pub became_terminal: bool,
    pub criteria_nudges: Vec<super::criteria::Nudge>,
}

pub async fn resolve(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    resolution: Resolution,
    device_id: &str,
) -> Result<ResolveOutcome, CairnError> {
    resolve_recording(db, clock, id, resolution, None, device_id).await
}

#[doc(hidden)]
pub async fn resolve_recording(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    resolution: Resolution,
    duplicate_of: Option<&str>,
    device_id: &str,
) -> Result<ResolveOutcome, CairnError> {
    resolve_recording_appearance(db, clock, id, resolution, duplicate_of, device_id, None).await
}

pub(crate) async fn resolve_recording_appearance(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    resolution: Resolution,
    duplicate_of: Option<&str>,
    device_id: &str,
    appearance: Option<&AppearanceSnapshot>,
) -> Result<ResolveOutcome, CairnError> {
    let appearance = encode_status_appearance(appearance)?;
    let device_id = device_id.to_string();
    let id = id.to_string();
    let duplicate_of = duplicate_of.map(str::to_string);
    let now = clock.now();
    db.write(|conn| {
        let id = id.clone();
        let device_id = device_id.clone();
        let duplicate_of = duplicate_of.clone();
        let mut appearance = appearance.clone();
        Box::pin(async move {
            if let Some(owner_id) = duplicate_of.as_deref() {
                super::duplicates::record_conn(conn, &id, owner_id, now).await?;
            }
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
                    let record =
                        crate::execution::report_resolution::done_record_conn(conn, &id).await?;
                    appearance = appearance.or(record.appearance_json);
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
            if resolved > 0 {
                record_status_appearance_conn(
                    conn,
                    &id,
                    resolution.status(),
                    appearance.as_deref(),
                    now,
                )
                .await?;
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
            if resolved > 0 {
                let _ =
                    cairn_db::stored_status::notifications::issue_resolution(conn, &id, Some(now))
                        .await?;
            }
            if resolved > 0 && became_terminal {
                crate::upstream_contributions::refresh::apply_cairn_resolution_conn(
                    conn,
                    &id,
                    resolution,
                    now * 1_000,
                )
                .await?;
            }
            let criteria_nudges = if resolved > 0 {
                super::criteria::freeze_for_resolution_conn(conn, &id, resolution, now * 1_000)
                    .await?
            } else {
                Vec::new()
            };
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
            if resolved > 0 {
                crate::execution::checks::requests::mark_resolved_targets(conn, &id, resolution)
                    .await?;
            }
            crate::execution::resolution_cleanups::record_issue(conn, &id, resolution).await?;
            if let Some(project_id) = project_id.as_deref() {
                crate::authorization::buckets::lapse_for_resolved_issue_conn(
                    conn, project_id, &id, now,
                )
                .await?;
            }
            cairn_core_base::issues::endorsement::release_for_issue(
                conn,
                &id,
                resolution.status(),
                now,
                &device_id,
            )
            .await?;
            let reason = SessionCloseReason::from(resolution);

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

            cairn_tenets::evidence::events::insert_issue_event_conn(
                conn, &id, resolution, &device_id, now,
            )
            .await?;

            let closed_sessions = close_sessions_for_issue_conn(conn, &id, reason, now).await?;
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

pub fn try_lock_resolution(db: &LocalDb, id: &str) -> Option<IssueResolutionGuard> {
    let (key, mutex) = resolution_mutex(db, id);
    Some(IssueResolutionGuard {
        _hold: mutex.try_lock_owned().ok()?,
        key,
    })
}

fn encode_status_appearance(
    appearance: Option<&AppearanceSnapshot>,
) -> Result<Option<String>, CairnError> {
    appearance
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| db_internal(error.to_string()).into())
}

async fn record_status_appearance_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
    status: &str,
    appearance: Option<&str>,
    now: i64,
) -> DbResult<()> {
    if let Some(appearance) = appearance {
        let edit_id = ids::mint_child(id);
        conn.execute(
            "INSERT INTO issue_edit_provenance (id, issue_id, actor_label, appearance_snapshot_json, created_at, status)
             VALUES (?1, ?2, 'Remote operator', ?3, ?4, ?5)",
            params![edit_id, id, appearance, now, status],
        ).await?;
    }
    Ok(())
}

pub async fn unresolve(db: &LocalDb, clock: &dyn Clock, id: &str) -> Result<(), CairnError> {
    unresolve_recording(db, clock, id, None).await
}

pub(crate) async fn unresolve_recording(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
    appearance: Option<&AppearanceSnapshot>,
) -> Result<(), CairnError> {
    let appearance = encode_status_appearance(appearance)?;
    let _resolution = lock_resolution(db, id).await;
    let id = id.to_string();
    let now = clock.now();
    db.write(|conn| {
        let id = id.clone();
        let appearance = appearance.clone();
        Box::pin(async move {
            let updated = conn
                .execute(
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
            let project_id = issue_project_conn(conn, &id).await?;
            if updated > 0 {
                record_status_appearance_conn(conn, &id, "backlog", appearance.as_deref(), now)
                    .await?;
            }
            let _ = cairn_db::stored_status::executions::set_issue_reopened(
                conn,
                &id,
                project_id.as_deref(),
            )
            .await?;
            crate::transitions::outcome::recompute_issue_status_after_unresolve_conn(conn, &id)
                .await?;
            let _ =
                cairn_db::stored_status::notifications::issue_resolution(conn, &id, None).await?;
            crate::execution::resolution_cleanups::clear_issue_any(conn, &id).await?;
            // WHY: Taking the sweep gate inside this write can deadlock with a sweep waiting for the write slot.
            let lifted = cairn_workflow::advancement::rederive_after_reopen_conn(conn, &id).await?;
            continue_sessions_for_issue_conn(conn, &id, &lifted).await?;
            Ok(())
        })
    })
    .await
    .map_err(CairnError::from)
}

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

pub async fn delete_db(db: &LocalDb, issue_id: &str, device_id: &str) -> Result<bool, CairnError> {
    let issue_id = issue_id.to_string();
    let device_id = device_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let issue_id = issue_id.clone();
        let device_id = device_id.clone();
        Box::pin(async move {
            let released = cairn_core_base::issues::endorsement::release_for_issue(
                conn, &issue_id, "deleted", now, &device_id,
            )
            .await?;
            conn.execute(
                "DELETE FROM execution_trigger_sources
                 WHERE triggered_execution_id IN (SELECT id FROM executions WHERE issue_id = ?1)",
                params![issue_id.as_str()],
            )
            .await?;
            conn.execute(
                "DELETE FROM roadmap_slice_issues WHERE issue_id = ?1",
                params![issue_id.as_str()],
            )
            .await?;
            conn.execute(
                "DELETE FROM merge_requests WHERE issue_id = ?1",
                params![issue_id.as_str()],
            )
            .await?;
            cairn_core_base::jobs::cleanup::delete_owned_jobs(
                conn,
                cairn_core_base::jobs::cleanup::JobOwner::Issue,
                &issue_id,
            )
            .await?;
            cairn_db::storage::main_incidents::announce_main_incident_issue(conn, &issue_id)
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

#[cfg(any(test, feature = "test-utils"))]
pub mod endorsement_lifecycle_tests {
    use cairn_core_base::storage::{LocalDb, RowExt};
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
