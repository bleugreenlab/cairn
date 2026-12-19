pub use cairn_domain::ExecutionProvenance;

use crate::storage::{DbError, DbResult};

pub fn encode(provenance: &ExecutionProvenance) -> DbResult<(String, String)> {
    let encode_error = |error| DbError::Row(format!("Invalid execution provenance: {error}"));
    Ok((
        serde_json::to_string(&provenance.requested).map_err(encode_error)?,
        serde_json::to_string(&provenance.resolved).map_err(encode_error)?,
    ))
}

pub fn decode(
    requested: Option<&str>,
    resolved: Option<&str>,
) -> DbResult<Option<ExecutionProvenance>> {
    let decode_error = |error| DbError::Row(format!("Invalid execution provenance: {error}"));
    match (requested, resolved) {
        (None, None) => Ok(None),
        (Some(requested), Some(resolved)) => Ok(Some(ExecutionProvenance {
            requested: serde_json::from_str(requested).map_err(decode_error)?,
            resolved: serde_json::from_str(resolved).map_err(decode_error)?,
        })),
        _ => Err(DbError::Row("Incomplete execution provenance".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{LocalDb, MigrationRunner, RowExt, TURSO_MIGRATIONS};

    #[tokio::test]
    async fn migration_preserves_unknown_history_and_accepts_typed_records() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("provenance.db"))
            .await
            .unwrap();
        db.execute_batch(
            "CREATE TABLE executions(id TEXT PRIMARY KEY);
             CREATE TABLE jobs(id TEXT PRIMARY KEY);
             CREATE TABLE artifacts(id TEXT PRIMARY KEY);
             INSERT INTO executions VALUES ('historical');",
        )
        .await
        .unwrap();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "execution_contract_provenance")
            .unwrap();
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        let record = ExecutionProvenance::legacy("custom".into());
        let (requested, resolved) = encode(&record).unwrap();
        db.execute(
            "INSERT INTO executions VALUES ('new', ?1, ?2)",
            (requested.as_str(), resolved.as_str()),
        )
        .await
        .unwrap();

        let records = db
            .query_all(
                "SELECT requested, resolved FROM executions ORDER BY id",
                (),
                |row| decode(row.opt_text(0)?.as_deref(), row.opt_text(1)?.as_deref()),
            )
            .await
            .unwrap();
        assert_eq!(records, vec![None, Some(record)]);
    }
}
