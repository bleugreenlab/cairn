//! Read statements prepared once and re-bound for the rest of a transaction.

use std::collections::HashMap;
use std::sync::Mutex;

use turso::{params::IntoParams, Row, Statement};

use super::{DbResult, TrackedConnection};

/// Read statements prepared on one connection, each SQL text at most once, and
/// re-bound for every use.
///
/// Translating SQL is most of what a short indexed read costs, so a pass that
/// asks the same questions of every job in an execution prepares each question
/// once instead of once per job. A statement belongs to its connection, so a
/// cache lives no longer than the one transaction attempt that borrowed it.
///
/// Reads only. A statement run here is not watched for an engine-internal
/// commit the way [`TrackedConnection::query`] watches one, and is not counted
/// as in flight. Each read takes the rows it wants and resets its statement
/// before returning, so no statement is left mid-step when the caller writes
/// on the same connection.
pub struct StatementCache<'c> {
    conn: &'c TrackedConnection,
    prepared: Mutex<HashMap<String, Statement>>,
}

impl<'c> StatementCache<'c> {
    pub fn new(conn: &'c TrackedConnection) -> Self {
        Self {
            conn,
            prepared: Mutex::new(HashMap::new()),
        }
    }

    /// The connection the statements are prepared on, for reads that do not
    /// go through the cache.
    pub fn connection(&self) -> &'c TrackedConnection {
        self.conn
    }

    async fn statement(&self, sql: &str) -> DbResult<Statement> {
        if let Some(statement) = self.lock().get(sql) {
            return Ok(statement.clone());
        }
        let statement = self.conn.prepare(sql).await?;
        self.lock().insert(sql.to_owned(), statement.clone());
        Ok(statement)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Statement>> {
        self.prepared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The first row `sql` returns for `params`, if any.
    pub async fn first(&self, sql: &str, params: impl IntoParams) -> DbResult<Option<Row>> {
        let mut statement = self.statement(sql).await?;
        let row = {
            let mut rows = statement.query(params).await?;
            rows.next().await
        };
        statement.reset()?;
        Ok(row?)
    }

    /// Every row `sql` returns for `params`.
    pub async fn all(&self, sql: &str, params: impl IntoParams) -> DbResult<Vec<Row>> {
        let mut statement = self.statement(sql).await?;
        let collected = async {
            let mut rows = statement.query(params).await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row);
            }
            Ok::<_, turso::Error>(out)
        }
        .await;
        statement.reset()?;
        Ok(collected?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::RowExt;

    /// Each SQL text is prepared once however often it is read, a statement
    /// re-bound with new parameters answers for them, and a read that stops at
    /// the first of several rows leaves the connection free to write.
    #[tokio::test]
    async fn a_statement_is_prepared_once_and_rebound_for_each_read() {
        let db = crate::storage::migrated_test_db("statement-cache").await;
        db.execute_script(
            "CREATE TABLE cached (id TEXT PRIMARY KEY, value INTEGER);
             INSERT INTO cached VALUES ('a', 1), ('b', 2), ('c', 3);",
        )
        .await
        .unwrap();
        let before = db.read_statement_count();
        db.write(|conn| {
            Box::pin(async move {
                let cache = StatementCache::new(conn);
                for (id, value) in [("a", 1), ("b", 2), ("c", 3), ("a", 1)] {
                    let row = cache
                        .first("SELECT value FROM cached WHERE id = ?1", (id,))
                        .await?
                        .unwrap();
                    assert_eq!(row.i64(0)?, value);
                }
                assert!(cache
                    .first("SELECT value FROM cached WHERE id = ?1", ("z",))
                    .await?
                    .is_none());
                let all = cache
                    .all("SELECT id FROM cached WHERE value >= ?1 ORDER BY id", (2,))
                    .await?;
                assert_eq!(all.len(), 2);
                cache
                    .first("SELECT id FROM cached ORDER BY id", ())
                    .await?
                    .unwrap();
                conn.execute("UPDATE cached SET value = 9 WHERE id = 'a'", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(db.read_statement_count() - before, 3);
        assert_eq!(
            db.query_opt_i64("SELECT value FROM cached WHERE id = 'a'", ())
                .await
                .unwrap(),
            Some(9)
        );
    }
}
