use crate::storage::address_lookup::{self, KeyStep};
use crate::storage::{DbError, LocalDb, RowExt};
use crate::turso::params;
pub async fn inherited_thread_id_conn(
    conn: &crate::storage::TrackedConnection,
    parent_job_id: &str,
) -> crate::storage::DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT thread_id FROM jobs WHERE id = ?1",
            crate::turso::params![parent_job_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.get::<Option<String>>(0).map_err(Into::into),
        None => Ok(None),
    }
}

pub async fn thread_status_conn(
    conn: &crate::storage::TrackedConnection,
    thread_id: &str,
) -> crate::storage::DbResult<Option<crate::models::ThreadStatus>> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            crate::turso::params![thread_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    crate::models::ThreadStatus::parse(&row.get::<String>(0)?)
        .map(Some)
        .map_err(crate::storage::DbError::Row)
}

pub async fn is_dormant_thread_session(db: &crate::storage::LocalDb, job_id: &str) -> bool {
    let job_id = job_id.to_string();
    let closed = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT 1 FROM jobs j
                             JOIN threads t ON t.id = j.thread_id
                             WHERE j.id = ?1 AND {SESSION_JOB_SHAPE} AND t.status = 'closed'
                             LIMIT 1"
                        ),
                        crate::turso::params![job_id],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await;
    closed.unwrap_or(false)
}

pub const SESSION_JOB_SHAPE: &str = "j.parent_job_id IS NULL AND j.uri_segment = 'thread'";

// WHY: matching by name is safe for the root thread alone. Its name is reserved at both levels and
// it is never renamed or moved, so it has no former address to resolve.
pub fn root_thread_shape() -> String {
    format!(
        "t.parent_thread_id IS NULL AND t.name = '{}'",
        cairn_uri::thread_name::ROOT_THREAD_NAME
    )
}

pub async fn session_thread_id_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> crate::storage::DbResult<Option<String>> {
    let mut rows = conn
        .query(
            format!("SELECT j.thread_id FROM jobs j WHERE j.id=?1 AND j.thread_id IS NOT NULL AND {SESSION_JOB_SHAPE}"),
            params![job_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row.text(0)?)),
        None => Ok(None),
    }
}

pub async fn live_session_job_id_conn(
    conn: &crate::storage::TrackedConnection,
    thread_id: &str,
) -> crate::storage::DbResult<Option<String>> {
    let mut existing = conn
        .query(
            &format!(
                "SELECT j.id FROM jobs j
                 WHERE j.thread_id = ?1 AND {SESSION_JOB_SHAPE}
                   AND j.status NOT IN ('complete','failed','cancelled')
                 ORDER BY j.created_at DESC LIMIT 1"
            ),
            params![thread_id],
        )
        .await?;
    existing
        .next()
        .await?
        .map(|row| row.get::<String>(0))
        .transpose()
        .map_err(Into::into)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportingLine {
    Operator,
    Parent {
        child_thread_id: String,
        parent_thread_id: String,
    },
}

pub async fn reporting_line_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> Result<ReportingLine, DbError> {
    Ok(match owning_thread_conn(conn, job_id).await? {
        Some(OwningThread {
            thread_id,
            parent_thread_id: Some(parent_thread_id),
        }) => ReportingLine::Parent {
            child_thread_id: thread_id,
            parent_thread_id,
        },
        _ => ReportingLine::Operator,
    })
}

pub(crate) struct IssueReportingLine {
    pub thread_id: Option<String>,
    pub issue_id: Option<String>,
    pub job_id: Option<String>,
}

pub(crate) async fn issue_reporting_line_conn(
    conn: &crate::storage::TrackedConnection,
    issue_id: &str,
) -> Result<Option<IssueReportingLine>, DbError> {
    let mut rows = conn
        .query(
            "SELECT parent_thread_id, parent_issue_id, parent_job_id FROM issues WHERE id = ?1",
            crate::turso::params![issue_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let parent = IssueReportingLine {
        thread_id: row.opt_text(0)?,
        issue_id: row.opt_text(1)?,
        job_id: row.opt_text(2)?,
    };
    Ok(
        (parent.thread_id.is_some() || parent.issue_id.is_some() || parent.job_id.is_some())
            .then_some(parent),
    )
}

pub struct QuestionParent {
    pub child_thread_id: Option<String>,
    pub parent_thread_id: Option<String>,
    pub parent_issue_id: Option<String>,
    pub parent_job_id: Option<String>,
}

pub async fn question_parent_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<QuestionParent>, DbError> {
    if let Some(issue_id) = issue_for_job_conn(conn, job_id).await? {
        return Ok(issue_reporting_line_conn(conn, &issue_id)
            .await?
            .map(|parent| QuestionParent {
                child_thread_id: None,
                parent_thread_id: parent.thread_id,
                parent_issue_id: parent.issue_id,
                parent_job_id: parent.job_id,
            }));
    }
    Ok(match reporting_line_conn(conn, job_id).await? {
        ReportingLine::Operator => None,
        ReportingLine::Parent {
            child_thread_id,
            parent_thread_id,
        } => Some(QuestionParent {
            child_thread_id: Some(child_thread_id),
            parent_thread_id: Some(parent_thread_id),
            parent_issue_id: None,
            parent_job_id: None,
        }),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwningThread {
    pub thread_id: String,
    pub parent_thread_id: Option<String>,
}

pub async fn owning_thread_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<OwningThread>, DbError> {
    let mut current = job_id.to_string();
    for _ in 0..MAX_TASK_DEPTH {
        let mut rows = conn
            .query(
                "SELECT j.parent_job_id, j.issue_id, th.id, th.parent_thread_id
                   FROM jobs j
                   LEFT JOIN threads th ON th.id = COALESCE(j.thread_id, j.service_thread_id)
                  WHERE j.id = ?1",
                params![current.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let (parent_job, issue, thread, parent_thread) = (
            row.opt_text(0)?,
            row.opt_text(1)?,
            row.opt_text(2)?,
            row.opt_text(3)?,
        );
        drop(rows);
        if issue.is_some() {
            return Ok(None);
        }
        if let Some(thread_id) = thread {
            return Ok(Some(OwningThread {
                thread_id,
                parent_thread_id: parent_thread,
            }));
        }
        match parent_job {
            Some(parent) => current = parent,
            None => return Ok(None),
        }
    }
    Err(DbError::internal(format!(
        "job {job_id}'s lineage runs past {MAX_TASK_DEPTH} generations, so its reporting line cannot be read"
    )))
}

pub fn thread_home(name: String, parent_name: Option<String>) -> cairn_uri::ThreadHome {
    match parent_name {
        Some(parent) => cairn_uri::ThreadHome::nested(parent, name),
        None => cairn_uri::ThreadHome::top(name),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AliasKind {
    Renamed,
    Moved,
    MigratedNumber,
}

impl AliasKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Renamed => "renamed",
            Self::Moved => "moved",
            Self::MigratedNumber => "migrated_number",
        }
    }

    pub fn parse(value: &str) -> Result<Self, DbError> {
        match value {
            "renamed" => Ok(Self::Renamed),
            "moved" => Ok(Self::Moved),
            "migrated_number" => Ok(Self::MigratedNumber),
            other => Err(DbError::Row(format!("unknown thread alias kind '{other}'"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliasNote {
    pub old: cairn_uri::ThreadHome,
    pub kind: AliasKind,
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedThread {
    pub thread_id: String,
    pub canonical_home: cairn_uri::ThreadHome,
    pub via_alias: Option<AliasNote>,
}

pub async fn resolve_thread_home_conn(
    conn: &crate::storage::TrackedConnection,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<ResolvedThread>, DbError> {
    let Some(project_id) = address_lookup::project_id(conn, project_key).await? else {
        return Ok(None);
    };
    resolve_thread_home_in_project_conn(conn, &project_id, home).await
}

pub async fn resolve_thread_home_in_project_conn(
    conn: &crate::storage::TrackedConnection,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<ResolvedThread>, DbError> {
    let (top, child) = home.parts();
    let Some((top_id, top_alias)) = top_level_segment_conn(conn, project_id, top).await? else {
        return Ok(None);
    };
    let (thread_id, alias) = match child {
        None => (top_id, top_alias),
        Some(child) => match child_segment_conn(conn, &top_id, child).await? {
            Some((id, child_alias)) => (id, child_alias.or(top_alias)),
            None => return Ok(None),
        },
    };
    let Some((kind, at)) = alias else {
        return Ok(Some(ResolvedThread {
            thread_id,
            canonical_home: home.clone(),
            via_alias: None,
        }));
    };
    let Some((_, canonical_home)) = home_for_thread_conn(conn, &thread_id).await? else {
        return Ok(None);
    };
    Ok(Some(ResolvedThread {
        thread_id,
        canonical_home,
        via_alias: Some(AliasNote {
            old: home.clone(),
            kind,
            at,
        }),
    }))
}

// WHY: these statements are address_lookup::Lookup::Thread steps, so the
// query-plan gate checks each against its partial unique index; keep each
// predicate identical to that index's.
pub static THREAD_TOP_LEVEL_BY_NAME: KeyStep = KeyStep::point(
    "top-level thread by name",
    "threads",
    &["project_id", "name"],
    "SELECT id FROM threads WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL",
);

pub static THREAD_TOP_LEVEL_ALIAS: KeyStep = KeyStep::point(
    "top-level thread by former name",
    "thread_address_aliases",
    &["project_id", "name"],
    "SELECT thread_id, kind, created_at FROM thread_address_aliases \
     WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL \
     AND kind != 'migrated_number'",
);

pub static THREAD_CHILD_BY_NAME: KeyStep = KeyStep::point(
    "child thread by name",
    "threads",
    &["parent_thread_id", "name"],
    "SELECT id FROM threads \
     WHERE parent_thread_id = ?1 AND name = ?2 AND parent_thread_id IS NOT NULL",
);

pub static THREAD_CHILD_ALIAS: KeyStep = KeyStep::point(
    "child thread by former name",
    "thread_address_aliases",
    &["parent_thread_id", "name"],
    "SELECT thread_id, kind, created_at FROM thread_address_aliases \
     WHERE parent_thread_id = ?1 AND name = ?2 AND parent_thread_id IS NOT NULL",
);

pub static THREAD_HOME_SEGMENT_STEPS: &[&KeyStep] = &[
    &THREAD_TOP_LEVEL_BY_NAME,
    &THREAD_TOP_LEVEL_ALIAS,
    &THREAD_CHILD_BY_NAME,
    &THREAD_CHILD_ALIAS,
];

type Segment = Option<(String, Option<(AliasKind, i64)>)>;

async fn top_level_segment_conn(
    conn: &crate::storage::TrackedConnection,
    project_id: &str,
    name: &str,
) -> Result<Segment, DbError> {
    segment_conn(
        conn,
        &THREAD_TOP_LEVEL_BY_NAME,
        &THREAD_TOP_LEVEL_ALIAS,
        project_id,
        name,
    )
    .await
}

async fn child_segment_conn(
    conn: &crate::storage::TrackedConnection,
    parent_id: &str,
    name: &str,
) -> Result<Segment, DbError> {
    segment_conn(
        conn,
        &THREAD_CHILD_BY_NAME,
        &THREAD_CHILD_ALIAS,
        parent_id,
        name,
    )
    .await
}

async fn segment_conn(
    conn: &crate::storage::TrackedConnection,
    live: &'static KeyStep,
    alias: &'static KeyStep,
    scope: &str,
    name: &str,
) -> Result<Segment, DbError> {
    if let Some(row) = live.fetch_one(conn, params![scope, name]).await? {
        return Ok(Some((row.get::<String>(0)?, None)));
    }
    alias_segment(alias.fetch_one(conn, params![scope, name]).await?)
}

fn alias_segment(row: Option<crate::turso::Row>) -> Result<Segment, DbError> {
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some((
        row.get::<String>(0)?,
        Some((
            AliasKind::parse(&row.get::<String>(1)?)?,
            row.get::<i64>(2)?,
        )),
    )))
}

pub static THREAD_MIGRATED_NUMBER_ALIAS: KeyStep = KeyStep::point(
    "thread by migrated issue number",
    "thread_address_aliases",
    &["project_id", "name"],
    "SELECT thread_id FROM thread_address_aliases
     WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL AND kind = 'migrated_number'",
);

pub async fn migrated_number_thread_id_conn(
    conn: &crate::storage::TrackedConnection,
    project_key: &str,
    number: i32,
) -> Result<Option<String>, DbError> {
    let key = cairn_uri::canonical_project(project_key);
    let mut rows = conn
        .query(
            "SELECT a.thread_id FROM thread_address_aliases a
               JOIN projects p ON p.id = a.project_id
              WHERE p.key = ?1 AND a.name = ?2 AND a.parent_thread_id IS NULL
                AND a.kind = 'migrated_number'
                AND NOT EXISTS (
                    SELECT 1 FROM issues i
                     WHERE i.project_id = a.project_id AND i.number = ?3)",
            params![key.as_str(), number.to_string(), number],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| row.get::<String>(0))
        .transpose()
        .map_err(Into::into)
}

pub async fn thread_id_for_home_conn(
    conn: &crate::storage::TrackedConnection,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<String>, DbError> {
    Ok(resolve_thread_home_conn(conn, project_key, home)
        .await?
        .map(|resolved| resolved.thread_id))
}

pub async fn thread_id_for_home_in_project_conn(
    conn: &crate::storage::TrackedConnection,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<String>, DbError> {
    Ok(resolve_thread_home_in_project_conn(conn, project_id, home)
        .await?
        .map(|resolved| resolved.thread_id))
}

pub async fn home_for_thread_conn(
    conn: &crate::storage::TrackedConnection,
    thread_id: &str,
) -> Result<Option<(String, cairn_uri::ThreadHome)>, DbError> {
    let mut rows = conn
        .query(
            "SELECT p.key, t.name, parent.name FROM threads t
               JOIN projects p ON p.id = t.project_id
               LEFT JOIN threads parent ON parent.id = t.parent_thread_id
              WHERE t.id = ?1",
            params![thread_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some((
        row.get::<String>(0)?,
        thread_home(row.get::<String>(1)?, row.get::<Option<String>>(2)?),
    )))
}

pub async fn issue_for_job_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<String>, DbError> {
    let mut current = job_id.to_string();
    for _ in 0..MAX_TASK_DEPTH {
        let mut rows = conn
            .query(
                "SELECT issue_id, parent_job_id FROM jobs WHERE id = ?1",
                params![current],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        if let Some(issue) = row.opt_text(0)? {
            return Ok(Some(issue));
        }
        match row.opt_text(1)? {
            Some(parent) => current = parent,
            None => return Ok(None),
        }
    }
    Err(DbError::internal(
        "job issue lineage exceeds the task depth limit",
    ))
}

pub async fn issue_uri_conn(
    conn: &crate::storage::TrackedConnection,
    issue_id: &str,
) -> Result<String, DbError> {
    let mut rows = conn.query(
        "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id WHERE i.id = ?1",
        crate::turso::params![issue_id],
    ).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal("issue address is missing"))?;
    let number =
        i32::try_from(row.i64(1)?).map_err(|_| DbError::internal("invalid issue number"))?;
    Ok(cairn_uri::build_issue_uri(&row.text(0)?, number))
}

pub async fn issue_parent_thread_conn(
    conn: &crate::storage::TrackedConnection,
    issue_id: &str,
) -> Result<Option<(String, String)>, DbError> {
    let mut current = issue_id.to_string();
    for _ in 0..MAX_TASK_DEPTH {
        let mut rows = conn
            .query(
                "SELECT parent_thread_id, parent_issue_id FROM issues WHERE id = ?1",
                params![current],
            )
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| DbError::internal("issue lineage is missing"))?;
        let thread = row.opt_text(0)?;
        let parent = row.opt_text(1)?;
        drop(rows);
        if let Some(thread_id) = thread {
            let (project, home) = home_for_thread_conn(conn, &thread_id)
                .await?
                .ok_or_else(|| DbError::internal("issue parent thread is missing"))?;
            return Ok(Some((
                thread_id,
                cairn_uri::build_thread_uri(&project, &home),
            )));
        }
        match parent {
            Some(parent) => current = parent,
            None => return Ok(None),
        }
    }
    Err(DbError::internal("issue ancestry exceeds the depth limit"))
}

pub async fn issue_parent_for_address_conn(
    conn: &crate::storage::TrackedConnection,
    project: &str,
    number: i32,
) -> Result<Option<(String, String)>, DbError> {
    let mut rows = conn.query(
        "SELECT i.id FROM issues i JOIN projects p ON p.id = i.project_id WHERE p.key = ?1 AND i.number = ?2",
        params![cairn_uri::canonical_project(project), i64::from(number)],
    ).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let issue_id = row.text(0)?;
    drop(rows);
    issue_parent_thread_conn(conn, &issue_id).await
}

pub async fn home_uri_for_job(db: &LocalDb, job_id: &str) -> Result<Option<String>, DbError> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { home_uri_for_job_conn(conn, &job_id).await })
    })
    .await
}

pub async fn home_uri_for_job_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<String>, DbError> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT p.key, i.number, e.seq, j.uri_segment,
                        parent.uri_segment, j.agent_config_id, t.name,
                        (j.thread_id IS NOT NULL AND {session}) AS is_thread_session,
                        j.service_thread_id, st.name AS service_thread_name,
                        j.parent_job_id, tp.name, stp.name
                 FROM jobs j
                 LEFT JOIN issues i ON i.id = j.issue_id
                 LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                 LEFT JOIN threads t ON t.id = COALESCE(j.thread_id, parent.thread_id)
                 LEFT JOIN threads tp ON tp.id = t.parent_thread_id
                 LEFT JOIN threads st ON st.id = j.service_thread_id
                 LEFT JOIN threads stp ON stp.id = st.parent_thread_id
                 JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id)
                 LEFT JOIN executions e ON e.id = j.execution_id
                 WHERE j.id = ?1 LIMIT 1",
                session = SESSION_JOB_SHAPE
            ),
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let key = row.text(0)?;
    let segment = row.opt_text(3)?;
    if row.opt_text(5)?.as_deref() == Some("service") {
        return Ok(match row.opt_text(8)? {
            None => segment.map(|service| cairn_uri::build_project_service_uri(&key, &service)),
            Some(_) => match (row.opt_text(9)?, segment) {
                (Some(thread), Some(service)) => Some(cairn_uri::build_thread_service_uri(
                    &key,
                    &thread_home(thread, row.opt_text(12)?),
                    &service,
                )),
                _ => None,
            },
        });
    }
    // WHY: migration 0157 gave pre-cutover task jobs their thread's id, so a
    // session is recognised by SESSION_JOB_SHAPE, never by thread_id.
    let thread_home = match row.opt_text(6)? {
        Some(name) => Some(thread_home(name, row.opt_text(11)?)),
        None => None,
    };
    let is_session = row.opt_i64(7)?.unwrap_or_default() != 0;
    let issue_number = row.opt_i64(1)?;
    let seq = row.opt_i64(2)?.map(|seq| seq as i32);
    let is_workflow = row.opt_text(5)?.as_deref() == Some("workflow");
    let parent_job_id = row.opt_text(10)?;
    drop(rows);
    let Some(segment) = segment else {
        return Ok(match (thread_home, is_session) {
            (Some(home), true) => Some(cairn_uri::build_thread_uri(&key, &home)),
            _ => None,
        });
    };
    let ancestry = match parent_job_id.filter(|_| !is_workflow && !is_session) {
        Some(parent) => match task_ancestry_conn(conn, &parent).await? {
            Some(ancestry) => Some(ancestry),
            None => return Ok(None),
        },
        None => None,
    };
    let task_path = match &ancestry {
        Some(ancestry) => ancestry
            .generations
            .iter()
            .fold(segment.clone(), |path, parent| {
                cairn_uri::join_task_path(parent, &path)
            }),
        None => segment.clone(),
    };
    if let Some(home) = thread_home {
        return Ok(Some(if is_session {
            cairn_uri::build_thread_uri(&key, &home)
        } else {
            cairn_uri::build_thread_task_uri(&key, &home, &task_path)
        }));
    }
    let number = match issue_number {
        Some(number) => number,
        None if ancestry.is_some() => {
            let Some(issue_id) = issue_for_job_conn(conn, job_id).await? else {
                return Ok(None);
            };
            let mut rows = conn
                .query("SELECT number FROM issues WHERE id = ?1", params![issue_id])
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            row.i64(0)?
        }
        None => return Ok(None),
    };
    let seq = seq.or_else(|| ancestry.as_ref().and_then(|root| root.execution_seq));
    let root_segment = ancestry.map(|ancestry| ancestry.root_segment);
    Ok(Some(cairn_uri::build_job_base_uri(
        &key,
        number as i32,
        seq.unwrap_or(1),
        &task_path,
        root_segment.as_deref(),
    )))
}

struct TaskAncestry {
    root_segment: String,
    execution_seq: Option<i32>,
    generations: Vec<String>,
}

// WHY: a corrupt parent_job_id cycle must end the walk as None, not hang it.
const MAX_TASK_DEPTH: usize = 64;

async fn task_ancestry_conn(
    conn: &crate::storage::TrackedConnection,
    parent_job_id: &str,
) -> Result<Option<TaskAncestry>, DbError> {
    let mut generations = Vec::new();
    let mut current = parent_job_id.to_string();
    for _ in 0..MAX_TASK_DEPTH {
        let mut rows = conn
            .query(
                "SELECT j.parent_job_id, j.uri_segment, j.agent_config_id, e.seq
                   FROM jobs j LEFT JOIN executions e ON e.id = j.execution_id
                  WHERE j.id = ?1",
                params![current.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let parent = row.opt_text(0)?;
        let Some(segment) = row.opt_text(1)? else {
            return Ok(None);
        };
        let is_workflow = row.opt_text(2)?.as_deref() == Some("workflow");
        match parent {
            Some(parent) if !is_workflow => {
                generations.push(segment);
                current = parent;
            }
            _ => {
                return Ok(Some(TaskAncestry {
                    root_segment: segment,
                    execution_seq: row.opt_i64(3)?.map(|seq| seq as i32),
                    generations,
                }))
            }
        }
    }
    Ok(None)
}
