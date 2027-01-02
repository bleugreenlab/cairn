use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::installation_move::{
    read_record, write_record, MovePhase, MoveRecord, Reservation,
};
use cairn_core_base::account::device_enrollment::remote_client;
use cairn_db::storage::installation_moves::{self, MoveAct, MoveEvent};

use super::export::{folder, remove, NOT_QUIET};
use super::release::RELEASED;
use cairn_core::backup_coordination::move_exports::ExportState;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::backup::now_ms;

pub const ABANDON_COMMAND: &str = "installation_move_abandon";

fn write(orch: &Orchestrator, record: &MoveRecord) -> Result<(), String> {
    write_record(&orch.config_dir, record)
        .map_err(|error| format!("The move's record could not be written: {error}"))
}

// WHY: the record first stops counting the export and the reservation, then the database drops the
// reservation, and only then may the home start ordinarily. A stop in between leaves a quiet home
// that has to reserve, export and approve again, never an ordinary one with access still reserved.
pub async fn abandon(
    orch: &Orchestrator,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<String, String> {
    if !orch.quiesce.is_moving() {
        return Err(NOT_QUIET.into());
    }
    let exports = &orch.backups.move_exports;
    let _step = exports.step().await;
    let mut record = read_record(&orch.config_dir)?.ok_or(NOT_QUIET)?;
    match &mut record.state {
        MovePhase::Abandoned => return Ok(record.move_id),
        MovePhase::Quiet {
            reservation,
            export,
            ..
        } => {
            if *reservation == Reservation::Reserved {
                *reservation = Reservation::Owed;
            }
            *export = None;
        }
        MovePhase::Released { .. } => return Err(RELEASED.into()),
        _ => return Err(NOT_QUIET.into()),
    }
    write(orch, &record)?;
    exports.stop();

    let event = MoveEvent {
        id: uuid::Uuid::new_v4().to_string(),
        move_id: record.move_id.clone(),
        act: MoveAct::Abandoned,
        principal: principal.clone(),
        appearance: appearance.clone(),
        detail: serde_json::json!({}),
        at: chrono::Utc::now().timestamp(),
    };
    let runner = orch.anon_device_manager.device_id();
    let db = &orch.db.local;
    db.write(move |conn| {
        let (runner, event) = (runner.clone(), event.clone());
        Box::pin(async move {
            remote_client::retire_reservations_conn(conn, &runner).await?;
            installation_moves::record_conn(conn, &event).await
        })
    })
    .await
    .map_err(|error| format!("The move was not abandoned: {error}"))?;
    db.remote_client_changed();

    record.state = MovePhase::Abandoned;
    record.since_ms = now_ms();
    write(orch, &record)?;
    // WHY: only once the record says `abandoned`. A running export removes its own folder, and the next
    // ordinary start empties what is left.
    if exports
        .status()
        .is_none_or(|export| export.state != ExportState::Running)
    {
        if let Err(error) = remove(&folder(&orch.config_dir)) {
            log::warn!("The abandoned move's copy was not removed yet: {error}");
        }
    }
    Ok(record.move_id)
}
