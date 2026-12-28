use crate::storage::RowExt;

pub fn machine_device_name() -> String {
    let host = hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown-host".to_string());
    format!("{host} ({})", std::env::consts::OS)
}

const INSTALLATION_ID: &str =
    "SELECT device_id FROM anon_device ORDER BY created_at, device_id LIMIT 1";

pub async fn installation_device_id(local: &crate::storage::LocalDb) -> Result<String, String> {
    let stored = local
        .query_opt(INSTALLATION_ID, (), |row| row.text(0))
        .await
        .map_err(|e| format!("Failed to get anon device: {e}"))?;
    if let Some(id) = stored {
        return Ok(id);
    }
    // WHY: exclusive, because two concurrent writes that insert different ids do not conflict,
    // and an installation has one identity.
    local
        .exclusive(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(INSTALLATION_ID, ()).await?;
                if let Some(row) = rows.next().await? {
                    return row.text(0);
                }
                drop(rows);
                let id = uuid::Uuid::new_v4().to_string();
                insert_row(conn, &id).await?;
                Ok(id)
            })
        })
        .await
        .map_err(|e| format!("Failed to create this installation's id: {e}"))
}

async fn insert_row(
    conn: &crate::storage::TrackedConnection,
    device_id: &str,
) -> crate::storage::DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    conn.execute(
        "INSERT INTO anon_device (device_id, created_at, updated_at)
         VALUES (?1, ?2, ?2)",
        (device_id, now),
    )
    .await?;
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn insert_anon_device_in(
    local: &crate::storage::LocalDb,
    device_id: &str,
) -> Result<(), String> {
    let device_id = device_id.to_string();
    local
        .write(|conn| {
            let device_id = device_id.clone();
            Box::pin(async move { insert_row(conn, &device_id).await })
        })
        .await
        .map_err(|e| format!("Failed to insert anon device: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_first_uses_agree_on_one_installation_id() {
        const CALLERS: usize = 16;
        for _ in 0..5 {
            let dir = tempfile::tempdir().unwrap();
            let db = std::sync::Arc::new(
                crate::storage::LocalDb::open_migrated_for_test(dir.path().join("device.db"))
                    .await
                    .unwrap(),
            );
            let start = std::sync::Arc::new(tokio::sync::Barrier::new(CALLERS));
            let callers: Vec<_> = (0..CALLERS)
                .map(|_| {
                    let (db, start) = (db.clone(), start.clone());
                    tokio::spawn(async move {
                        start.wait().await;
                        installation_device_id(&db).await.unwrap()
                    })
                })
                .collect();
            let mut ids = std::collections::BTreeSet::new();
            for caller in callers {
                ids.insert(caller.await.unwrap());
            }
            assert_eq!(ids.len(), 1, "{ids:?}");
            let stored = db
                .query_all("SELECT device_id FROM anon_device", (), |row| row.text(0))
                .await
                .unwrap();
            assert_eq!(stored, ids.into_iter().collect::<Vec<_>>());
        }
    }
}
