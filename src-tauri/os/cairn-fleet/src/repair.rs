use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::HashMap;

pub async fn repair_epochs(db: &LocalDb) -> HashMap<String, i64> {
    db.query_all(
        "SELECT executor_id, repair_epoch FROM executor_repairs",
        (),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
    .unwrap_or_default()
    .into_iter()
    .collect()
}

pub async fn last_repair(db: &LocalDb, executor_id: &str) -> Option<(i64, i64)> {
    db.query_all(
        "SELECT repair_epoch, repaired_at FROM executor_repairs WHERE executor_id = ?1",
        (executor_id.to_string(),),
        |row| Ok((row.i64(0)?, row.i64(1)?)),
    )
    .await
    .ok()?
    .into_iter()
    .next()
}

pub use super::resource_profiles::forget_kills_on;

// WHY: deliberately unfenced, like draining: an operator who has just fixed a
// machine may be about to restart its executor and must be able to say so
// without a live connection.
pub async fn mark_repaired(db: &LocalDb, executor_id: &str) -> Result<i64, String> {
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO executor_repairs (executor_id, repair_epoch, repaired_at)
              VALUES (?1, 1, ?2)
         ON CONFLICT(executor_id) DO UPDATE SET
              repair_epoch = executor_repairs.repair_epoch + 1,
              repaired_at = excluded.repaired_at",
        (executor_id.to_string(), now),
    )
    .await
    .map_err(|error| format!("Failed to record executor repair: {error}"))?;
    Ok(last_repair(db, executor_id)
        .await
        .map(|(epoch, _)| epoch)
        .unwrap_or(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_declared_repair_moves_the_machines_epoch() {
        let db = cairn_core_base::storage::migrated_test_db("executor-repairs.db").await;
        assert!(repair_epochs(&db).await.is_empty());

        assert_eq!(mark_repaired(&db, "machine-a").await.unwrap(), 1);
        assert_eq!(mark_repaired(&db, "machine-a").await.unwrap(), 2);
        assert_eq!(mark_repaired(&db, "machine-b").await.unwrap(), 1);

        let epochs = repair_epochs(&db).await;
        assert_eq!(epochs.get("machine-a"), Some(&2));
        assert_eq!(
            epochs.get("machine-b"),
            Some(&1),
            "one machine's repair says nothing about another's"
        );
    }
}
