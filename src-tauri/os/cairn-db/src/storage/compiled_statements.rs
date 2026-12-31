use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use turso::{Connection, Statement};

use super::local_db::strip_leading_sql_noise;
use super::plan_audit::{is_schema_change, text_hash};

pub(super) const MAX_CACHED_STATEMENTS: usize = 128;

const MAX_SIGHTINGS: usize = 1024;

const MAX_CACHED_SQL_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StatementKind {
    Cacheable,
    SchemaChange,
    Other,
}

impl StatementKind {
    pub(super) fn of(sql: &str) -> Self {
        let sql = strip_leading_sql_noise(sql);
        let end = sql
            .find(|c: char| !c.is_ascii_alphabetic())
            .unwrap_or(sql.len());
        let is_any = |words: &[&str]| {
            words
                .iter()
                .any(|word| sql[..end].eq_ignore_ascii_case(word))
        };
        if is_any(&[
            "SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "REPLACE", "VALUES",
        ]) {
            Self::Cacheable
        } else if is_schema_change(sql) {
            Self::SchemaChange
        } else {
            Self::Other
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatementCounts {
    pub cached: u64,
    pub compiled: u64,
    pub refused_full: u64,
}

#[derive(Debug, Default)]
pub(super) struct StatementCaching {
    epoch: AtomicU64,
    open_schema_changes: AtomicUsize,
    cached: AtomicU64,
    compiled: AtomicU64,
    refused_full: AtomicU64,
}

impl StatementCaching {
    pub(super) fn begin_schema_change(&self) {
        self.open_schema_changes.fetch_add(1, Ordering::SeqCst);
    }

    pub(super) fn end_schema_change(&self) {
        // WHY: the epoch moves first, so no connection can see caching reopened at the old epoch.
        self.epoch.fetch_add(1, Ordering::SeqCst);
        self.open_schema_changes.fetch_sub(1, Ordering::SeqCst);
    }

    pub(super) fn counts(&self) -> StatementCounts {
        StatementCounts {
            cached: self.cached.load(Ordering::Relaxed),
            compiled: self.compiled.load(Ordering::Relaxed),
            refused_full: self.refused_full.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default)]
struct Texts {
    sighted: HashSet<u64>,
    admitted: HashSet<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    Cached,
    Admit,
    Compile,
}

// WHY: the engine's `prepare_cached` map has no limit and no eviction, so what enters it is
// bounded here.
pub(super) struct ConnectionStatements {
    epoch: u64,
    texts: Box<Mutex<Texts>>,
}

impl ConnectionStatements {
    pub(super) fn new(caching: &StatementCaching) -> Self {
        Self {
            epoch: caching.epoch.load(Ordering::SeqCst),
            texts: Box::default(),
        }
    }

    pub(super) async fn refresh(
        &mut self,
        conn: &Connection,
        caching: &StatementCaching,
    ) -> turso::Result<()> {
        let epoch = caching.epoch.load(Ordering::SeqCst);
        if self.epoch != epoch {
            // WHY: running this adopts the new schema and marks every compiled program stale. Left
            // to notice at its first step, a cached `SELECT *` returns rows of the old width.
            conn.execute("PRAGMA foreign_keys = ON", ()).await?;
            self.epoch = epoch;
        }
        Ok(())
    }

    pub(super) async fn compile(
        &self,
        conn: &Connection,
        caching: &StatementCaching,
        kind: StatementKind,
        sql: &str,
    ) -> turso::Result<Statement> {
        let hash = text_hash(sql);
        let route = if kind == StatementKind::Cacheable && sql.len() <= MAX_CACHED_SQL_BYTES {
            self.route(caching, hash)
        } else {
            Route::Compile
        };
        if route == Route::Cached {
            caching.cached.fetch_add(1, Ordering::Relaxed);
        } else {
            caching.compiled.fetch_add(1, Ordering::Relaxed);
        }
        if route == Route::Compile {
            return conn.prepare(sql).await;
        }
        let statement = conn.prepare_cached(sql).await;
        if statement.is_err() {
            self.texts().admitted.remove(&hash);
        }
        statement
    }

    fn route(&self, caching: &StatementCaching, hash: u64) -> Route {
        if caching.open_schema_changes.load(Ordering::SeqCst) > 0
            || caching.epoch.load(Ordering::SeqCst) != self.epoch
        {
            return Route::Compile;
        }
        let mut texts = self.texts();
        if texts.admitted.contains(&hash) {
            return Route::Cached;
        }
        if !texts.sighted.contains(&hash) {
            if texts.sighted.len() >= MAX_SIGHTINGS {
                texts.sighted.clear();
            }
            texts.sighted.insert(hash);
            return Route::Compile;
        }
        if texts.admitted.len() >= MAX_CACHED_STATEMENTS {
            caching.refused_full.fetch_add(1, Ordering::Relaxed);
            return Route::Compile;
        }
        texts.sighted.remove(&hash);
        texts.admitted.insert(hash);
        Route::Admit
    }

    fn texts(&self) -> MutexGuard<'_, Texts> {
        self.texts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::storage::{DbError, DrainBudget, LocalDb, RowExt, TrackedConnection};

    async fn db() -> (tempfile::TempDir, LocalDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(dir.path().join("statements.db"))
            .await
            .unwrap();
        db.execute_script(
            "CREATE TABLE t (id INTEGER PRIMARY KEY);
             INSERT INTO t VALUES (1), (2), (3);",
        )
        .await
        .unwrap();
        (dir, db)
    }

    fn since(db: &LocalDb, before: StatementCounts) -> (u64, u64) {
        let now = db.statement_counts();
        (now.compiled - before.compiled, now.cached - before.cached)
    }

    async fn width(db: &LocalDb) -> usize {
        db.query_one("SELECT * FROM t", (), |row| Ok(row.column_count()))
            .await
            .unwrap()
    }

    async fn width_on(conn: &TrackedConnection) -> usize {
        let mut rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        rows.next().await.unwrap().unwrap().column_count()
    }

    #[tokio::test]
    async fn a_repeated_statement_stops_compiling_after_its_second_use() {
        let (_dir, db) = db().await;

        let before = db.statement_counts();
        for id in [1, 2, 3, 1, 2] {
            let found = db
                .query_one("SELECT id FROM t WHERE id = ?1", (id,), |row| row.i64(0))
                .await
                .unwrap();
            assert_eq!(found, id);
        }
        assert_eq!(since(&db, before), (2, 3), "LocalDb select");

        let before = db.statement_counts();
        for id in 10..15 {
            db.execute("INSERT INTO t VALUES (?1)", (id,))
                .await
                .unwrap();
        }
        assert_eq!(since(&db, before), (2, 3), "LocalDb execute");

        let before = db.statement_counts();
        for id in 10..15i64 {
            db.write(move |conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT id + 1 FROM t WHERE id = ?1", (id,))
                        .await?;
                    assert_eq!(rows.next().await?.unwrap().i64(0)?, id + 1);
                    drop(rows);
                    assert_eq!(conn.execute("DELETE FROM t WHERE id = ?1", (id,)).await?, 1);
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
        assert_eq!(since(&db, before), (4, 6), "TrackedConnection");
    }

    #[tokio::test]
    async fn a_full_connection_compiles_new_texts_and_keeps_the_ones_it_has() {
        let (_dir, db) = db().await;
        let ask = |n: usize| {
            let db = &db;
            async move {
                let value = db
                    .query_one(format!("SELECT id + {n} FROM t WHERE id = 1"), (), |row| {
                        row.i64(0)
                    })
                    .await
                    .unwrap();
                assert_eq!(value, n as i64 + 1);
            }
        };
        for n in 0..=MAX_CACHED_STATEMENTS {
            ask(n).await;
            ask(n).await;
        }
        assert_eq!(db.statement_counts().refused_full, 1);

        let before = db.statement_counts();
        ask(0).await;
        assert_eq!(since(&db, before), (0, 1));
        let before = db.statement_counts();
        ask(MAX_CACHED_STATEMENTS).await;
        assert_eq!(since(&db, before), (1, 0));
    }

    #[tokio::test]
    async fn one_off_oversized_and_uncacheable_sql_is_never_admitted() {
        let (_dir, db) = db().await;
        let before = db.statement_counts();
        for n in 0..MAX_SIGHTINGS + 10 {
            db.query_one(format!("SELECT {n}"), (), |row| row.i64(0))
                .await
                .unwrap();
        }
        let oversized = format!("SELECT 1 /* {} */", "x".repeat(MAX_CACHED_SQL_BYTES));
        for sql in [oversized.as_str(), "PRAGMA cache_size", "EXPLAIN SELECT 1"] {
            for _ in 0..4 {
                db.query_opt(sql, (), |_| Ok(())).await.unwrap();
            }
        }
        assert_eq!(since(&db, before).1, 0);
    }

    #[tokio::test]
    async fn stopping_early_leaves_the_transaction_able_to_commit() {
        let (_dir, db) = db().await;
        for id in 20..24i64 {
            let first = db
                .query_opt("SELECT id FROM t ORDER BY id", (), |row| row.i64(0))
                .await
                .unwrap();
            assert_eq!(first, Some(1));
            db.write(move |conn| {
                Box::pin(async move {
                    conn.execute("INSERT INTO t VALUES (?1)", (id,)).await?;
                    for _ in 0..4 {
                        let mut rows = conn.query("SELECT id FROM t ORDER BY id", ()).await?;
                        assert_eq!(rows.next().await?.unwrap().i64(0)?, 1);
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
            db.read(|conn| {
                Box::pin(async move {
                    for _ in 0..2 {
                        let mut rows = conn.query("SELECT id FROM t ORDER BY id", ()).await?;
                        assert_eq!(rows.next().await?.unwrap().i64(0)?, 1);
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
        let kept = db
            .query_one("SELECT count(*) FROM t WHERE id >= 20", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert_eq!(kept, 4);
    }

    #[tokio::test]
    async fn nested_runs_of_one_text_keep_their_own_rows() {
        let (_dir, db) = db().await;
        db.read(|conn| {
            Box::pin(async move {
                const SQL: &str = "SELECT id FROM t WHERE id >= ?1 ORDER BY id";
                for _ in 0..3 {
                    let mut seen = Vec::new();
                    let mut outer = conn.query(SQL, (1,)).await?;
                    while let Some(row) = outer.next().await? {
                        let id = row.i64(0)?;
                        let mut inner = conn.query(SQL, (id,)).await?;
                        while let Some(row) = inner.next().await? {
                            seen.push((id, row.i64(0)?));
                        }
                    }
                    assert_eq!(seen, [(1, 1), (1, 2), (1, 3), (2, 2), (2, 3), (3, 3)]);
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_cached_select_star_has_the_current_width_across_schema_changes() {
        let (_dir, db) = db().await;
        for _ in 0..3 {
            assert_eq!(width(&db).await, 1);
        }

        let rolled_back = db
            .write(|conn| {
                Box::pin(async move {
                    assert_eq!(width_on(conn).await, 1);
                    conn.execute("ALTER TABLE t ADD COLUMN gone", ()).await?;
                    assert_eq!(width_on(conn).await, 2);
                    assert_eq!(width_on(conn).await, 2);
                    Err::<(), _>(DbError::internal("roll back"))
                })
            })
            .await;
        assert!(rolled_back.is_err());
        for _ in 0..3 {
            assert_eq!(width(&db).await, 1);
        }

        db.write(|conn| {
            Box::pin(async move {
                conn.execute("ALTER TABLE t ADD COLUMN a", ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        for _ in 0..3 {
            assert_eq!(width(&db).await, 2);
        }

        db.execute_batch("ALTER TABLE t ADD COLUMN b")
            .await
            .unwrap();
        for _ in 0..3 {
            assert_eq!(width(&db).await, 3);
        }

        let other = db.connect().await.unwrap();
        other.execute("BEGIN IMMEDIATE", ()).await.unwrap();
        other
            .execute("ALTER TABLE t ADD COLUMN c", ())
            .await
            .unwrap();
        for _ in 0..3 {
            assert_eq!(width(&db).await, 3);
        }
        other.execute("COMMIT", ()).await.unwrap();
        drop(other);
        for _ in 0..3 {
            assert_eq!(width(&db).await, 4);
        }

        db.execute("CREATE INDEX t_a ON t(a)", ()).await.unwrap();
        for _ in 0..3 {
            assert_eq!(width(&db).await, 4);
        }
        let before = db.statement_counts();
        width(&db).await;
        assert_eq!(since(&db, before), (0, 1), "caching resumes afterwards");
    }

    #[tokio::test]
    async fn schema_changes_are_seen_however_the_sql_is_spaced() {
        for (n, ddl) in [
            "ALTER\nTABLE t ADD COLUMN extra",
            "INSERT INTO t VALUES (9);\n\talter\tTABLE t ADD COLUMN extra;",
            "ALTER/* why */TABLE t ADD COLUMN extra",
        ]
        .into_iter()
        .enumerate()
        {
            let (_dir, db) = db().await;
            db.write(move |conn| {
                Box::pin(async move {
                    for _ in 0..3 {
                        assert_eq!(width_on(conn).await, 1);
                    }
                    conn.execute_batch(ddl).await?;
                    assert_eq!(width_on(conn).await, 2, "tracked batch {n}");
                    Ok(())
                })
            })
            .await
            .unwrap();
            assert_eq!(width(&db).await, 2, "after tracked batch {n}");

            for script in [false, true] {
                let (_dir, db) = self::db().await;
                for _ in 0..3 {
                    assert_eq!(width(&db).await, 1);
                }
                if script {
                    db.execute_script(ddl).await.unwrap();
                } else {
                    db.execute_batch(ddl).await.unwrap();
                }
                assert_eq!(width(&db).await, 2, "pooled {n}, script {script}");
            }
        }
        assert_eq!(
            StatementKind::of("; ALTER\nTABLE t ADD COLUMN extra"),
            StatementKind::SchemaChange
        );
    }

    #[tokio::test]
    async fn a_fold_drops_what_the_idle_connections_compiled() {
        let (_dir, db) = db().await;
        for _ in 0..3 {
            width(&db).await;
        }
        let folded = db
            .checkpoint(4, Duration::ZERO, DrainBudget::PRODUCTION)
            .await
            .unwrap();
        assert!(folded.succeeded() && folded.idle_retired > 0, "{folded}");
        assert_eq!(folded.statements, db.statement_counts());

        let before = db.statement_counts();
        for _ in 0..3 {
            assert_eq!(width(&db).await, 1);
        }
        assert_eq!(since(&db, before), (2, 1));
        assert_eq!(db.live_connections(), 0);
    }
}
