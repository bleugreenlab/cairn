use crate::storage::address_lookup::{self, KeyStep};
use crate::storage::{DbError, LocalDb, RowExt};
use crate::turso::params;
/// The thread that owns a job created beneath `parent_job_id`, or `None` when
/// the parent belongs to no thread.
///
/// Thread ownership is inherited at creation, never re-derived by descent: a
/// thread's session job carries `jobs.thread_id`, and every child it spawns — a
/// sub-agent task, an ephemeral call — belongs to the same thread. That column
/// is the whole of what the thread pane can see, because `list_jobs_for_thread`
/// selects on it alone; a child that fails to inherit it cannot be listed in the
/// thread's task rollup, opened as a tab, rolled into the thread's status, or
/// joined to through its artifacts. A job whose parent belongs to an issue
/// execution has no thread to inherit and stays NULL.
///
/// Inheriting from the immediate parent is enough for arbitrary nesting: each
/// generation is stamped when it is created, so a grandchild reads an already
/// stamped parent.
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

/// A thread's current lifecycle state, or `None` when no such thread exists.
///
/// The eligibility question every dormancy boundary asks, resolved from the one
/// column that answers it.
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

/// Whether `job_id` is the session job of a thread that is currently closed.
///
/// The one dormancy predicate, asked at every boundary that would give a thread
/// work: wake delivery, the direct parent push, the queued-push resume gate, and
/// turn admission itself. Naming the dormant thing rather than a per-boundary
/// notion of "eligible" is deliberate — the boundaries differ, the question does
/// not.
///
/// It keys on [`SESSION_JOB_SHAPE`] rather than `jobs.thread_id`, because a
/// thread's sub-agent tasks carry its id too and they are ordinary jobs whose own
/// work closure does not touch.
///
/// A job Cairn cannot resolve is NOT dormant. That is the safe direction: an
/// unresolvable job keeps the behaviour every non-thread job has, and the only
/// thing this gate exists to stop is giving work to a thread that was closed.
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

/// Who a job's own attention (its questions, its failed turns) is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportingLine {
    /// The operator: an issue's job or a task beneath one, a top-level
    /// thread's session, task or service, or a job no thread owns.
    Operator,
    /// A child thread's session, a task beneath it at any depth, or its
    /// service: a child reports to its parent (tenet 1510).
    Parent {
        child_thread_id: String,
        parent_thread_id: String,
    },
}

/// The one answer to "does this job report to the operator or to a parent
/// thread", at any task depth. It walks `parent_job_id` up from the job: the
/// first generation that belongs to an issue makes it the issue's (an issue
/// under a child thread is still the operator's, as its attention always was),
/// and the first that names a thread, as its session or task
/// (`jobs.thread_id`) or as a service's owner (`jobs.service_thread_id`), is
/// its owning thread. Every generation is stamped with its thread at creation
/// ([`inherited_thread_id_conn`]), so the walk normally stops at the job
/// itself; it does not depend on that.
///
/// A failed read is an error, never `Operator`: this chooses between two
/// recipients, and an error must not route a child's attention to the
/// operator. So is a lineage longer than [`MAX_TASK_DEPTH`], a cycle. A job,
/// ancestor or thread that does not exist is `Operator`, the answer for any
/// job no child thread owns.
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

/// The thread a job acts in, as its session, a task beneath it at any depth,
/// or its service, with that thread's parent when it is a child thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwningThread {
    pub thread_id: String,
    pub parent_thread_id: Option<String>,
}

/// The walk [`reporting_line_conn`] answers from: `None` for a job an issue
/// owns (at any generation before a thread) or that no thread owns. The same
/// errors as there: a failed read, or a lineage past [`MAX_TASK_DEPTH`].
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

/// The home of a thread row, from its own `name` and, for a child thread
/// (tenet 1510), its parent's name: a query selects both, joining
/// `threads parent ON parent.id = t.parent_thread_id`. Every place that turns
/// a thread row into an address goes through here, so none can render a child
/// as a top-level thread of its leaf name.
pub fn thread_home(name: String, parent_name: Option<String>) -> cairn_uri::ThreadHome {
    match parent_name {
        Some(parent) => cairn_uri::ThreadHome::nested(parent, name),
        None => cairn_uri::ThreadHome::top(name),
    }
}

/// How a former address came to name a thread (tenet 1517).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AliasKind {
    /// The thread was renamed away from this address.
    Renamed,
    /// The thread was moved under, out from under, or between parents.
    Moved,
    /// The issue number a thread migrated from at the thread cutover. It is an
    /// issue-shaped address, so only [`migrated_number_thread_id_conn`] reads it.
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

/// What a resolution through a former address records: the address as it was
/// asked for, how it became former, and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliasNote {
    pub old: cairn_uri::ThreadHome,
    pub kind: AliasKind,
    /// Unix seconds the address stopped being the thread's own.
    pub at: i64,
}

/// A thread home resolved to the thread it names now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedThread {
    pub thread_id: String,
    /// The thread's current home; the asked-for home unless `via_alias`.
    pub canonical_home: cairn_uri::ThreadHome,
    /// Set when the asked-for home is one of the thread's former addresses.
    pub via_alias: Option<AliasNote>,
}

/// The one home resolver (tenet 1517): the thread `home` names in the project
/// with key `project_key`, or `None`.
///
/// A top-level home matches only a top-level thread and a child home only that
/// parent's child, so a leaf name is never looked up on its own. Each segment
/// is resolved by its live row first and then by `thread_address_aliases`, the
/// parent before the child, so one alias row for a renamed parent also covers
/// `oldparent/child`. A live thread always wins over an alias: taking a name
/// deletes the alias that held it, so the two never coexist for one scope.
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

/// [`resolve_thread_home_conn`] within a project known by id.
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

// The resolver's statements, declared as address-lookup steps so the gate
// explains each one (`address_lookup::Lookup::Thread`). Each is a point fetch
// on a partial unique index and restates the index's predicate. They live here
// so this stays the one file that finds a thread by its name.

/// A top-level thread's live row.
pub static THREAD_TOP_LEVEL_BY_NAME: KeyStep = KeyStep::point(
    "top-level thread by name",
    "threads",
    &["project_id", "name"],
    "SELECT id FROM threads WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL",
);

/// A former top-level address. A migrated issue number is not a home: it
/// resolves only through `migrated_number_thread_id_conn`.
pub static THREAD_TOP_LEVEL_ALIAS: KeyStep = KeyStep::point(
    "top-level thread by former name",
    "thread_address_aliases",
    &["project_id", "name"],
    "SELECT thread_id, kind, created_at FROM thread_address_aliases \
     WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL \
     AND kind != 'migrated_number'",
);

/// A child thread's live row under its parent.
pub static THREAD_CHILD_BY_NAME: KeyStep = KeyStep::point(
    "child thread by name",
    "threads",
    &["parent_thread_id", "name"],
    "SELECT id FROM threads \
     WHERE parent_thread_id = ?1 AND name = ?2 AND parent_thread_id IS NOT NULL",
);

/// A former address under a parent.
pub static THREAD_CHILD_ALIAS: KeyStep = KeyStep::point(
    "child thread by former name",
    "thread_address_aliases",
    &["parent_thread_id", "name"],
    "SELECT thread_id, kind, created_at FROM thread_address_aliases \
     WHERE parent_thread_id = ?1 AND name = ?2 AND parent_thread_id IS NOT NULL",
);

/// Every statement a home's segments can issue after the project: the top's
/// live row, else its alias, then for a child home the child's live row, else
/// its alias.
pub static THREAD_HOME_SEGMENT_STEPS: &[&KeyStep] = &[
    &THREAD_TOP_LEVEL_BY_NAME,
    &THREAD_TOP_LEVEL_ALIAS,
    &THREAD_CHILD_BY_NAME,
    &THREAD_CHILD_ALIAS,
];

type Segment = Option<(String, Option<(AliasKind, i64)>)>;

/// The top-level thread `name` names in the project: its live row, else the
/// thread whose former top-level address it is.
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

/// The child of `parent_id` that `name` names: its live row, else the thread
/// whose former address under that parent it is.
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

/// One segment within `scope` (a project, or a parent thread): `live`'s row,
/// else `alias`'s.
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

/// After an issue-number miss, the former thread behind that same number.
pub static THREAD_MIGRATED_NUMBER_ALIAS: KeyStep = KeyStep::point(
    "thread by migrated issue number",
    "thread_address_aliases",
    &["project_id", "name"],
    "SELECT thread_id FROM thread_address_aliases
     WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL AND kind = 'migrated_number'",
);

/// The thread that migrated from issue `number` at the thread cutover, while
/// no issue holds that number again.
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

/// The thread id [`resolve_thread_home_conn`] resolves `home` to, current or
/// former address alike.
pub async fn thread_id_for_home_conn(
    conn: &crate::storage::TrackedConnection,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<String>, DbError> {
    Ok(resolve_thread_home_conn(conn, project_key, home)
        .await?
        .map(|resolved| resolved.thread_id))
}

/// [`thread_id_for_home_conn`] within a project known by id.
pub async fn thread_id_for_home_in_project_conn(
    conn: &crate::storage::TrackedConnection,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<String>, DbError> {
    Ok(resolve_thread_home_in_project_conn(conn, project_id, home)
        .await?
        .map(|resolved| resolved.thread_id))
}

/// The inverse: thread id to its project key and home.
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

/// The issue a job acts as, including tasks nested under the issue's node.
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

/// Canonical origin of an issue and of the tasks that act as it.
pub async fn issue_uri_conn(
    conn: &crate::storage::TrackedConnection,
    issue_id: &str,
) -> Result<String, DbError> {
    let mut rows = conn.query(
        "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id WHERE i.id = ?1",
        params![issue_id],
    ).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal("issue address is missing"))?;
    let number =
        i32::try_from(row.i64(1)?).map_err(|_| DbError::internal("invalid issue number"))?;
    Ok(cairn_uri::build_issue_uri(&row.text(0)?, number))
}

/// The current thread that receives an issue's attention. A direct thread
/// edge takes precedence; otherwise walk the issue parents to the first edge.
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

/// Resolve a recorded issue address in its authoritative project store.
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

/// The job's canonical home URI. Issue jobs resolve to their node URI
/// (`cairn://p/{KEY}/{number}/{seq}/{segment}`, nesting sub-agent tasks under
/// their parent); a thread's session resolves to `cairn://p/{KEY}/{thread-name}`
/// and the tasks it spawns nest beneath it the same way. This is the one
/// canonical job-id → home-URI resolution.
/// `Ok(None)` when the job can't be resolved (unknown id, no owning issue or
/// thread, or no `uri_segment` assigned yet).
pub async fn home_uri_for_job(db: &LocalDb, job_id: &str) -> Result<Option<String>, DbError> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { home_uri_for_job_conn(conn, &job_id).await })
    })
    .await
}

/// Connection-level variant of [`home_uri_for_job`] for callers already inside
/// a caller-owned transaction.
pub async fn home_uri_for_job_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<String>, DbError> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT p.key, i.number, COALESCE(e.seq, 1), j.uri_segment,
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
    // A service's job: no issue, thread, or parent; its segment is the service
    // id. A thread's service names its owner in `service_thread_id`, and a
    // thread that is gone leaves it with no home rather than a project one.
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
    // Only a thread's session job is the thread address itself; everything else
    // under it hangs beneath. A task reaches its thread through its parent, and
    // the pre-cutover jobs migration 0157 re-pointed carry the thread's id
    // directly — so "has a thread id" cannot be the test, or a task would
    // resolve to the very same home URI as the session it belongs to. This is
    // the same rule that decides session identity, spelled once.
    //
    // Resolving a task here is what gives it a home URI at all: without one the
    // run cannot start, and every task spawned from a thread died at
    // `session_start_failed` before its agent spoke.
    let thread_home = match row.opt_text(6)? {
        Some(name) => Some(thread_home(name, row.opt_text(11)?)),
        None => None,
    };
    let is_session = row.opt_i64(7)?.unwrap_or_default() != 0;
    let issue_number = row.opt_i64(1)?;
    let seq = row.i64(2)? as i32;
    let is_workflow = row.opt_text(5)?.as_deref() == Some("workflow");
    let parent_job_id = row.opt_text(10)?;
    drop(rows);
    let Some(segment) = segment else {
        return Ok(match (thread_home, is_session) {
            (Some(home), true) => Some(cairn_uri::build_thread_uri(&key, &home)),
            _ => None,
        });
    };
    // A task's address hangs beneath its address root (the node or thread
    // session that owns the tree), carrying every task generation between them
    // as its task path. A workflow is addressed as a node of its own.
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
    let Some(number) = issue_number else {
        return Ok(None);
    };
    let root_segment = ancestry.map(|ancestry| ancestry.root_segment);
    Ok(Some(cairn_uri::build_job_base_uri(
        &key,
        number as i32,
        seq,
        &task_path,
        root_segment.as_deref(),
    )))
}

/// The jobs between a task and the root its address hangs from.
struct TaskAncestry {
    /// The address root's own segment: the node, or `thread` for a session.
    root_segment: String,
    /// Each task generation strictly between the root and the job, nearest
    /// the job first.
    generations: Vec<String>,
}

/// How many task generations an address walk follows before it calls the
/// lineage broken. Far deeper than any delegation goes; it exists so a
/// corrupt `parent_job_id` cycle ends in `None` instead of a hang.
const MAX_TASK_DEPTH: usize = 64;

/// Walk up from `parent_job_id` to the job's address root: the first ancestor
/// with no parent, or a workflow (which is addressed as a node). `None` when
/// any job on the way has no segment yet or the walk never ends.
async fn task_ancestry_conn(
    conn: &crate::storage::TrackedConnection,
    parent_job_id: &str,
) -> Result<Option<TaskAncestry>, DbError> {
    let mut generations = Vec::new();
    let mut current = parent_job_id.to_string();
    for _ in 0..MAX_TASK_DEPTH {
        let mut rows = conn
            .query(
                "SELECT parent_job_id, uri_segment, agent_config_id FROM jobs WHERE id = ?1",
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
                    generations,
                }))
            }
        }
    }
    Ok(None)
}
