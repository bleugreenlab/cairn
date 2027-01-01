mod kinds;
mod steps;
mod turn_numbers;

#[cfg(test)]
mod tests;

use std::future::Future;

use turso::{IntoParams, Row, Value};

use super::plan_audit::KeyForm;
use super::row::QueryConn;
use super::DbResult;

pub use kinds::lookup;
pub use steps::*;
pub use turn_numbers::{
    job_session_spans, job_turn_number_map, job_turn_numbers, jobs_turn_numbers, JobTurnNumbers,
    JOB_TURNS,
};

pub const EDGE_STEPS: &[&KeyStep] = &[
    &ARTIFACT_LATEST_FOR_JOB,
    &crate::lineage::THREAD_MIGRATED_NUMBER_ALIAS,
    &THREAD_INTENT_BY_ID,
    &THREAD_JOURNAL_BY_ID,
    &THREAD_HEADLINE_BY_ID,
];

#[derive(Debug, Clone, Copy)]
pub enum Lookup {
    Record {
        chain: &'static [&'static KeyStep],
        alternatives: &'static [&'static KeyStep],
    },
    Thread {
        then: &'static [&'static KeyStep],
    },
    Collection,
    Computed(&'static str),
}

impl Lookup {
    pub fn statements(&self) -> Vec<&'static KeyStep> {
        match self {
            Lookup::Record {
                chain,
                alternatives,
            } => chain.iter().chain(alternatives.iter()).copied().collect(),
            Lookup::Thread { then } => std::iter::once(&PROJECT_BY_KEY)
                .chain(crate::lineage::THREAD_HOME_SEGMENT_STEPS.iter().copied())
                .chain(then.iter().copied())
                .collect(),
            Lookup::Collection | Lookup::Computed(_) => Vec::new(),
        }
    }
}

#[derive(Debug)]
pub struct KeyStep {
    pub name: &'static str,
    pub table: &'static str,
    pub unique_key: &'static [&'static str],
    pub form: KeyForm,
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

    pub async fn fetch_key_set(
        &'static self,
        conn: &super::TrackedConnection,
        keys: &[Vec<Value>],
    ) -> DbResult<Vec<Vec<Row>>> {
        use super::RowExt as _;

        const CHUNK: usize = 128;
        let mut out: Vec<_> = keys.iter().map(|_| Vec::new()).collect();
        for (chunk_number, chunk) in keys.chunks(CHUNK).enumerate() {
            let sql = self.key_set_statement(chunk.iter().map(Vec::len));
            let values: Vec<_> = chunk.iter().flatten().cloned().collect();
            issued(self);
            let mut rows = conn.query(&sql, values).await?;
            while let Some(row) = rows.next().await? {
                let ordinal = row.i64(0)? as usize;
                out[chunk_number * CHUNK + ordinal].push(row);
            }
        }
        Ok(out)
    }

    fn key_set_statement(&self, widths: impl IntoIterator<Item = usize>) -> String {
        use std::fmt::Write as _;

        let mut sql = String::new();
        let mut offset = 0;
        for (ordinal, width) in widths.into_iter().enumerate() {
            if ordinal > 0 {
                sql.push_str(" UNION ALL ");
            }
            let statement = self.rebind(offset);
            write!(
                sql,
                "SELECT {ordinal}, matched.* FROM ({statement}) AS matched"
            )
            .expect("writing SQL into a string cannot fail");
            offset += width;
        }
        sql
    }

    fn rebind(&self, offset: usize) -> String {
        let mut parts = self.sql.split('?');
        let mut statement = parts.next().unwrap_or_default().to_string();
        for part in parts {
            let digits = part.bytes().take_while(u8::is_ascii_digit).count();
            let number: usize = part[..digits].parse().expect("numbered key-step bind");
            use std::fmt::Write as _;
            write!(statement, "?{}{}", offset + number, &part[digits..])
                .expect("writing SQL into a string cannot fail");
        }
        statement
    }
}

async fn first_text(row: impl Future<Output = DbResult<Option<Row>>>) -> DbResult<Option<String>> {
    use super::RowExt as _;
    row.await?.map(|row| row.text(0)).transpose()
}

#[track_caller]
pub fn project_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    project_key: &'a str,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    let key = cairn_uri::canonical_project(project_key);
    let row = PROJECT_BY_KEY.fetch_one(conn, (key,));
    first_text(row)
}

#[track_caller]
pub fn issue_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    project_id: &'a str,
    number: i64,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(ISSUE_BY_NUMBER.fetch_one(conn, (project_id, number)))
}

#[track_caller]
pub fn execution_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    issue_id: &'a str,
    exec_seq: i64,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(EXECUTION_BY_SEQ.fetch_one(conn, (issue_id, exec_seq)))
}

#[track_caller]
pub fn node_job_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    execution_id: &'a str,
    segment: &'a str,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(NODE_JOB_BY_SEGMENT.fetch_one(conn, (execution_id, segment)))
}

#[track_caller]
pub fn task_job_id<'a, C: QueryConn + ?Sized>(
    conn: &'a C,
    parent_job_id: &'a str,
    segment: &'a str,
) -> impl Future<Output = DbResult<Option<String>>> + Send + 'a {
    first_text(TASK_JOB_BY_SEGMENT.fetch_one(conn, (parent_job_id, segment)))
}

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

    // WHY: the recorder is thread-local, so the body runs on a current-thread runtime
    // for every fetch to be recorded.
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
