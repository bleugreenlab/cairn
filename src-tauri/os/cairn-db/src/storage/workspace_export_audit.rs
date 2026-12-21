use cairn_common::identity::AppearanceSnapshot;
use cairn_common::workspace_teardown::export::{ExportError, ExportSpec};

use super::{DbError, DbResult, LocalDb};

pub async fn start(
    db: &LocalDb,
    id: &str,
    appearance: &AppearanceSnapshot,
    spec: &ExportSpec,
    destination: &str,
    now: i64,
) -> DbResult<()> {
    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    let projected_appearance = serde_json::json!({
        "transport": evidence.transport,
        "verification": {
            "method": verification.method(),
            "credential_ref": verification.credential_ref(),
            "verified_at": verification.verified_at(),
        }
    });
    db.execute(
        "INSERT INTO workspace_export_audit
         (id, principal_json, appearance_json, destination, sqlite, readable, started_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        turso::params![
            id.to_owned(),
            serde_json::to_string(appearance.principal())
                .map_err(|e| DbError::internal(e.to_string()))?,
            projected_appearance.to_string(),
            destination.to_owned(),
            i64::from(spec.sqlite),
            i64::from(spec.json_markdown),
            now
        ],
    )
    .await?;
    Ok(())
}

pub async fn settle(db: &LocalDb, id: &str, error: Option<ExportError>, now: i64) -> DbResult<()> {
    let outcome = match error {
        None => "success",
        Some(ExportError::NoFormats) => "no_formats",
        Some(ExportError::InvalidDestination) => "invalid_destination",
        Some(ExportError::DestinationChanged) => "destination_changed",
        Some(ExportError::InventoryUnavailable) => "inventory_unavailable",
        Some(ExportError::Capture) => "capture",
        Some(ExportError::UnsupportedSchema) => "unsupported_schema",
        Some(ExportError::Scrub { .. }) => "scrub",
        Some(ExportError::Write) => "write",
        Some(ExportError::Verify) => "verify",
        Some(ExportError::Publish) => "publish",
    };
    db.execute(
        "UPDATE workspace_export_audit SET outcome = ?2, settled_at_ms = ?3
         WHERE id = ?1 AND outcome IS NULL",
        (id, outcome, now),
    )
    .await?;
    Ok(())
}
