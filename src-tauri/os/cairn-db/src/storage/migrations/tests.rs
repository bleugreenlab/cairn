use tempfile::tempdir;

use super::*;
use crate::storage::{DbError, DbResult, LocalDb, MigrationRunner, RowExt};

mod checks;
mod early_schema;
mod foreign_keys;
mod jobs;
mod lineage;
mod messages;
mod query_plans;
mod restart_resume;
mod runs;
mod threads;

fn migration_position(name: &str) -> usize {
    TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == name)
        .unwrap()
}

async fn migrated_db() -> DbResult<LocalDb> {
    let temp = tempdir()?;
    let path = temp.keep().join("cairn-real-turso-schema.db");
    let db = LocalDb::open_migrated_for_test(path).await?;
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('projects') WHERE name='human_base_merge_policy'"
        )
        .await?,
        1
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='merge_attempt_events'"
        )
        .await?,
        1
    );
    Ok(db)
}

async fn explain_plan(db: &LocalDb, sql: &str) -> Vec<String> {
    db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), (), |row| row.text(3))
        .await
        .unwrap()
}

async fn query_i64(db: &LocalDb, sql: &'static str) -> DbResult<i64> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("missing integer row".to_string()))?;
            row.i64(0)
        })
    })
    .await
}

async fn query_text(db: &LocalDb, sql: &'static str) -> DbResult<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("missing text row".to_string()))?;
            row.text(0)
        })
    })
    .await
}
