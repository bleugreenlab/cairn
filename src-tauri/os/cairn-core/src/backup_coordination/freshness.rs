use std::time::Duration;

use cairn_common::authorization::StorageUsePurpose;
use cairn_config::storage::BackupDestination;
use cairn_db::storage::backups::{self as records, BackupOutcome, BackupStream};
use serde_json::{json, Value};

use cairn_core_base::backup::{archive_location, db_snapshot_at_target, DB_SUBJECT};

use super::opening::OpenedDestination;
use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::StorageCause;

const CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

enum Standing {
    None,
    CurrentAsOf(i64),
}

async fn standing(
    orch: &Orchestrator,
    destination: &BackupDestination,
    all: &[BackupDestination],
) -> Result<Standing, String> {
    let db = &orch.db.local;
    let latest = |outcomes: &'static [BackupOutcome]| {
        records::latest_run(db, &destination.id, BackupStream::Db, DB_SUBJECT, outcomes)
    };
    // WHY: a skipped pass has just confirmed that the last backup still matches the database.
    let current = latest(&[BackupOutcome::Ok, BackupOutcome::Skipped])
        .await
        .map_err(|error| error.to_string())?;
    let committed = latest(&[BackupOutcome::Ok])
        .await
        .map_err(|error| error.to_string())?;
    let (Some(current), Some(committed)) = (current, committed) else {
        return Ok(Standing::None);
    };
    let opened = OpenedDestination::open(
        orch,
        destination,
        all,
        StorageUsePurpose::Catalog,
        StorageCause::orchestrator(&orch.anon_device_manager.device_id()),
    )
    .await?;
    // WHY: a retarget keeps the destination's id and its history, so a recorded run counts only
    // while its snapshot is at the current target.
    let prefix = archive_location(destination)?.prefix.unwrap_or_default();
    let instance = orch.backups.instance_id(db).await?;
    let held = db_snapshot_at_target(
        opened.backend.as_ref(),
        &prefix,
        &instance,
        Some(&committed),
    )
    .await;
    opened.finish().await;
    Ok(if held? {
        Standing::CurrentAsOf(current.started_at)
    } else {
        Standing::None
    })
}

#[doc(hidden)]
pub async fn database_backup(orch: &Orchestrator, destinations: &[BackupDestination]) -> Value {
    if destinations.is_empty() {
        return json!({"configured": false});
    }
    let mut newest: Option<(i64, &str)> = None;
    let mut unconfirmed = None;
    for destination in destinations {
        let read = tokio::time::timeout(CONFIRM_TIMEOUT, standing(orch, destination, destinations))
            .await
            .unwrap_or_else(|_| Err("it did not answer in time".into()));
        match read {
            Ok(Standing::CurrentAsOf(at)) if newest.is_none_or(|(newest, _)| at > newest) => {
                newest = Some((at, &destination.label));
            }
            Ok(_) => {}
            Err(error) => unconfirmed = Some(format!("{}: {error}", destination.label)),
        }
    }
    match (newest, unconfirmed) {
        (Some((at, label)), _) => {
            json!({"configured": true, "currentAsOf": at / 1000, "destination": label})
        }
        (None, Some(error)) => json!({"unknown": error}),
        (None, None) => json!({"configured": true, "currentAsOf": null}),
    }
}
