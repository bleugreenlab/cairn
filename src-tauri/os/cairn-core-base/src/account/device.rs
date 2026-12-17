//! Installation identity stored in the local database.

use crate::storage::RowExt;

/// Human-readable presence name for this machine: hostname + platform. The
/// display label the runner picker and owner UI show for a device; v1 has no
/// user-editable override.
pub fn machine_device_name() -> String {
    let host = hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown-host".to_string());
    format!("{host} ({})", std::env::consts::OS)
}

/// Read the stable device id, minting and persisting it on first use.
pub async fn installation_device_id(local: &crate::storage::LocalDb) -> Result<String, String> {
    let stored = local
        .query_opt("SELECT device_id FROM anon_device LIMIT 1", (), |row| {
            row.text(0)
        })
        .await
        .map_err(|e| format!("Failed to get anon device: {e}"))?;
    if let Some(id) = stored {
        return Ok(id);
    }
    let id = uuid::Uuid::new_v4().to_string();
    insert_anon_device_in(local, &id).await?;
    Ok(id)
}

pub async fn insert_anon_device_in(
    local: &crate::storage::LocalDb,
    device_id: &str,
) -> Result<(), String> {
    let device_id = device_id.to_string();
    local
        .write(|conn| {
            let device_id = device_id.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                conn.execute(
                    "INSERT INTO anon_device (device_id, created_at, updated_at)
                     VALUES (?1, ?2, ?2)",
                    (device_id.as_str(), now),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| format!("Failed to insert anon device: {e}"))
}
