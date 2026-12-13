//! How each `cairn://` address reaches its record: one keyed fetch per step.
//!
//! [`lookup`] declares, for every [`ResourceKind`], one of four answers:
//!
//! - [`Lookup::Record`]: an ordered chain of [`KeyStep`]s, each one fetch
//!   through a named unique key (or the rowid). An issue is `projects(key)`
//!   then `issues(project_id, number)`.
//! - [`Lookup::Thread`]: a thread home, which `crate::lineage` resolves
//!   segment by segment, each by its live row and else by its former address
//!   (tenet 1517), followed by a chain of steps like a record's. Which of the
//!   resolver's steps run depends on the home, so the kind declares all of
//!   them and [`Lookup::statements`] lists them for the gate.
//! - [`Lookup::Collection`]: a list, which the rule does not govern.
//! - [`Lookup::Computed`]: not a database row (the VCS object store, a pack
//!   or YAML file by name, an in-memory facet, a live process), with the
//!   reason written down.
//!
//! A step's `sql` is the statement production runs: handlers call
//! [`KeyStep::fetch_one`] (or [`KeyStep::fetch_all`] for the numbered kinds'
//! ambiguity refusal) rather than carrying their own text. The gate test
//! (`tests.rs`) explains every step's statement and requires
//! [`point_lookup`](super::plan_audit::point_lookup) to pass: a point seek on a
//! unique index whose columns are the declared key, or a rowid fetch, and no
//! walk, range seek or sort. A renamed thread's former name is no exception:
//! its alias is one of the resolver's declared steps. Any other looser address
//! form (a short commit id, the generic `/artifact` alias) is converted once at
//! the edge to the canonical address, which then takes the keyed path.
//!
//! On a team replica the numbered kinds keep non-unique number indexes (two
//! runners can mint one number before a pull, migration 0533); there a number
//! naming several rows is refused, naming each row's id. The rule holds on the
//! private store, where the gate runs.

mod kinds;
mod steps;

#[cfg(test)]
mod tests;

use std::future::Future;

use turso::{IntoParams, Row};

use super::plan_audit::KeyForm;
use super::row::QueryConn;
use super::DbResult;

pub use kinds::lookup;
pub use steps::*;

/// How one address kind reaches its record.
#[derive(Debug, Clone, Copy)]
pub enum Lookup {
    /// Each step one fetch through a unique key, in the order the address
    /// resolves them.
    Record(&'static [&'static KeyStep]),
    /// A thread home, resolved by `crate::lineage`: the project, then each
    /// segment of the home (the top, then an optional child) by its live row,
    /// else by its alias (tenet 1517), then the steps in `then` the read takes
    /// (a chain, or alternatives such as a service's head or one version).
    Thread { then: &'static [&'static KeyStep] },
    /// A list of records; the rule does not apply.
    Collection,
    /// Not a database row, and why.
    Computed(&'static str),
}

impl Lookup {
    /// Every step the kind's address can issue: a record's chain, or for a
    /// thread home the project, each of the resolver's segment steps, and
    /// `then`. Empty for a collection or a computed kind.
    pub fn statements(&self) -> Vec<&'static KeyStep> {
        match self {
            Lookup::Record(steps) => steps.to_vec(),
            Lookup::Thread { then } => std::iter::once(&PROJECT_BY_KEY)
                .chain(crate::lineage::THREAD_HOME_SEGMENT_STEPS.iter().copied())
                .chain(then.iter().copied())
                .collect(),
            Lookup::Collection | Lookup::Computed(_) => Vec::new(),
        }
    }
}

/// One fetch through a unique key.
#[derive(Debug)]
pub struct KeyStep {
    /// What the step resolves, as the gate's table names it.
    pub name: &'static str,
    /// The one table the statement reads.
    pub table: &'static str,
    /// The unique key's columns: a unique index's, the primary key's, or
    /// `rowid`'s alias.
    pub unique_key: &'static [&'static str],
    /// A point fetch, or the head of a version chain.
    pub form: KeyForm,
    /// The statement, positional parameters only.
    pub sql: &'static str,
}

impl KeyStep {
    pub(crate) const fn point(
        name: &'static str,
        table: &'static str,
        unique_key: &'static [&'static str],
        sql: &'static str,
    ) -> Self {
        Self {
            name,
            table,
            unique_key,
            form: KeyForm::Point,
            sql,
        }
    }

    /// The step's row, if the key names one.
    #[track_caller]
    pub fn fetch_one<'a, C, P>(
        &'static self,
        conn: &'a C,
        params: P,
    ) -> impl Future<Output = DbResult<Option<Row>>> + Send + 'a
    where
        C: QueryConn + ?Sized,
        P: IntoParams + Send + 'a,
    {
        issued(self);
        conn.query_first_row(self.sql, params)
    }

    /// Every row the key names: one on the private store; on a team replica,
    /// where a numbered kind's index is not unique, every holder of a number,
    /// so the caller can refuse the ambiguity.
    #[track_caller]
    pub fn fetch_all<'a, C, P>(
        &'static self,
        conn: &'a C,
        params: P,
    ) -> impl Future<Output = DbResult<Vec<Row>>> + Send + 'a
    where
        C: QueryConn + ?Sized,
        P: IntoParams + Send + 'a,
    {
        issued(self);
        let rows = conn.query_rows(self.sql, params);
        async move {
            let mut rows = rows.await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row);
            }
            Ok(out)
        }
    }
}

/// The first column of a step's row as text, or `None` when the key names no
/// row.
async fn first_text(row: impl Future<Output = DbResult<Option<Row>>>) -> DbResult<Option<String>> {
    use super::RowExt as _;
    row.await?.map(|row| row.text(0)).transpose()
}

/// A project's id from its key (canonicalized here).
#[track_caller]
pub fn project_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    project_key: &'a str,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    let key = cairn_uri::canonical_project(project_key);
    let row = PROJECT_BY_KEY.fetch_one(conn, (key,));
    first_text(row)
}

/// An issue's id from its project and number.
#[track_caller]
pub fn issue_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    project_id: &'a str,
    number: i64,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(ISSUE_BY_NUMBER.fetch_one(conn, (project_id, number)))
}

/// An execution's id from its issue and seq.
#[track_caller]
pub fn execution_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    issue_id: &'a str,
    exec_seq: i64,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(EXECUTION_BY_SEQ.fetch_one(conn, (issue_id, exec_seq)))
}

/// The job a node segment names within its execution: a top-level job or a
/// workflow.
#[track_caller]
pub fn node_job_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    execution_id: &'a str,
    segment: &'a str,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(NODE_JOB_BY_SEGMENT.fetch_one(conn, (execution_id, segment)))
}

/// The task a segment names beneath `parent_job_id`, one generation of a task
/// path.
#[track_caller]
pub fn task_job_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    parent_job_id: &'a str,
    segment: &'a str,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(TASK_JOB_BY_SEGMENT.fetch_one(conn, (parent_job_id, segment)))
}

/// The job an issue node coordinate (`{project}/{number}/{exec_seq}/{segment}`)
/// names, through its four keyed steps.
pub async fn issue_node_job_id<C: QueryConn + ?Sized>(
    conn: &C,
    project_key: &str,
    number: i64,
    exec_seq: i64,
    segment: &str,
) -> DbResult<Option<String>> {
    let Some(project) = project_id(conn, project_key).await? else {
        return Ok(None);
    };
    let Some(issue) = issue_id(conn, &project, number).await? else {
        return Ok(None);
    };
    let Some(execution) = execution_id(conn, &issue, exec_seq).await? else {
        return Ok(None);
    };
    node_job_id(conn, &execution, segment).await
}

/// Every step this thread's reads fetched, for the wiring test that proves a
/// handler issues its kind's declared steps rather than its own statement.
#[cfg(any(test, feature = "test-utils"))]
mod recorder {
    use std::cell::RefCell;

    thread_local! {
        static ISSUED: RefCell<Option<Vec<&'static str>>> = const { RefCell::new(None) };
    }

    pub(super) fn issued(step: &'static super::KeyStep) {
        ISSUED.with(|issued| {
            if let Some(issued) = issued.borrow_mut().as_mut() {
                issued.push(step.name);
            }
        });
    }

    /// Record the steps `body` fetches on this thread (a current-thread runtime
    /// keeps every fetch on it).
    pub async fn record_steps<T>(
        body: impl std::future::Future<Output = T>,
    ) -> (T, Vec<&'static str>) {
        ISSUED.with(|issued| *issued.borrow_mut() = Some(Vec::new()));
        let out = body.await;
        let steps = ISSUED.with(|issued| issued.borrow_mut().take().unwrap_or_default());
        (out, steps)
    }
}

#[cfg(any(test, feature = "test-utils"))]
use recorder::issued;
#[cfg(any(test, feature = "test-utils"))]
pub use recorder::record_steps;

#[cfg(not(any(test, feature = "test-utils")))]
#[inline(always)]
fn issued(_step: &'static KeyStep) {}
