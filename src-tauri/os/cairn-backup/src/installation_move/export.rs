use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::installation_move::{
    read_record, write_record, MovePhase, MoveRecord, MovedSnapshot, Reservation,
};
use cairn_config::storage::{BackupDestination, BackupSettings, DestinationTarget};
use cairn_storage::file::FileBackend;
use tokio::sync::watch;

use crate::backup::migrate::{self, PreflightRequest};
use crate::backup::{JobContext, STATE_DIR};
use cairn_core::backup_coordination::move_exports::{ExportStatus, Exported};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::secret_store_handoff::describe_sealed_store;

const DESTINATION: &str = "installation-move";
pub(super) const LEFTOVER_WAIT: std::time::Duration = std::time::Duration::from_secs(20);

pub use cairn_common::installation_move::copy_folder as folder;

pub(super) const NOT_QUIET: &str =
    "This installation is not quiet for a move, so there is nothing to export or approve";

fn moving(orch: &Orchestrator) -> Result<(String, PreflightRequest), String> {
    if !orch.quiesce.is_moving() {
        return Err(NOT_QUIET.into());
    }
    let record = exportable(&orch.config_dir)?;
    match record.state {
        MovePhase::Quiet { choices, .. } => Ok((
            record.move_id,
            PreflightRequest {
                leave_behind: choices.leave_behind,
                archive_path_chosen: choices.archive_path_chosen,
            },
        )),
        _ => Err(NOT_QUIET.into()),
    }
}

fn exportable(home: &Path) -> Result<MoveRecord, String> {
    let record = read_record(home)?.ok_or(NOT_QUIET)?;
    match &record.state {
        // WHY: the reservation is a row in the database, so a snapshot taken before it would arrive
        // without this Mac's access to the other machine.
        MovePhase::Quiet {
            reservation: Reservation::Owed,
            ..
        } => Err(
            "Reserve this Mac's access to the other machine first, so that the export carries it"
                .into(),
        ),
        MovePhase::Quiet { .. } => Ok(record),
        _ => Err(NOT_QUIET.into()),
    }
}

async fn note_export(orch: &Orchestrator, export: Option<MovedSnapshot>) -> Result<(), String> {
    let _step = orch.backups.move_exports.step().await;
    let home = orch.config_dir.clone();
    blocking(move || {
        let mut record = exportable(&home)?;
        if let MovePhase::Quiet { export: noted, .. } = &mut record.state {
            *noted = export;
        }
        write_record(&home, &record)
            .map_err(|error| format!("The move's record could not be written: {error}"))
    })
    .await
}

pub fn newest(home: &Path) -> Result<(String, MovedSnapshot), String> {
    let record = exportable(home)?;
    match record.state {
        MovePhase::Quiet {
            export: Some(export),
            ..
        } => Ok((record.move_id, export)),
        _ => Err("Export this installation first, and wait for the export to finish".into()),
    }
}

pub(super) fn remove(path: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("remove {}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

// WHY: made by `prepare`, so the copy is sent into a folder that was private before it arrived.
pub fn prepare_folder(home: &Path) -> Result<PathBuf, String> {
    empty_private_folder(&folder(home))
}

fn empty_private_folder(path: &Path) -> Result<PathBuf, String> {
    let failed = |error: std::io::Error| format!("create {}: {error}", path.display());
    if let Some(parent) = path.parent() {
        // WHY: checked before anything is removed or written. Through a link, both would happen
        // outside the home.
        if std::fs::symlink_metadata(parent).is_ok_and(|meta| meta.file_type().is_symlink()) {
            return Err(format!(
                "{} is a link, so the export cannot use it; remove the link and export again",
                parent.display()
            ));
        }
    }
    remove(path)?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(failed)?;
    }
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path).map_err(failed)?;
    path.canonicalize().map_err(failed)
}

pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| error.to_string())?
}

async fn export_into(
    orch: &Orchestrator,
    path: PathBuf,
    request: &PreflightRequest,
    cancel: watch::Receiver<bool>,
) -> Result<Exported, String> {
    let destination = BackupDestination {
        id: DESTINATION.into(),
        label: "Installation move".into(),
        target: DestinationTarget::Directory {
            path: path.to_string_lossy().into_owned(),
        },
        schedule: BackupSettings::default(),
    };
    let backend = Arc::new(FileBackend::confined(path.clone()));
    let ctx = JobContext::with_backend(orch, backend, &destination, cancel).await?;
    let secret_store = blocking(describe_sealed_store).await?;
    let exported =
        migrate::export(&ctx, orch.bucket_store.as_deref(), request, &secret_store).await;
    let (index_cache, state) = (ctx.state_root(), orch.config_dir.join(STATE_DIR));
    let cleaned = blocking(move || {
        remove(&index_cache)?;
        let _ = std::fs::remove_dir(state);
        Ok(())
    })
    .await;
    let manifest = exported?;
    cleaned?;
    Ok(Exported {
        snapshot: migrate::moved_copy(&ctx.source(), &manifest.snapshot_id)
            .await?
            .snapshot,
        instance_id: manifest.instance_id,
        path,
    })
}

async fn run(
    orch: Orchestrator,
    request: PreflightRequest,
    cancel: watch::Receiver<bool>,
) -> Result<Exported, String> {
    // WHY: asked again here, because a stop right after the record was written starts quiet without
    // having waited for any login.
    super::begin::settle_logins(&orch).await?;
    super::begin::refuse_left_in_cli_homes(&orch).await?;
    let home = orch.config_dir.clone();
    let _held_until_copied =
        blocking(move || cairn_common::started_programs::wait_until_ended(&home, LEFTOVER_WAIT))
            .await?;
    let at = folder(&orch.config_dir);
    let place = at.clone();
    note_export(&orch, None).await?;
    let path = blocking(move || empty_private_folder(&place)).await?;
    let exported = match export_into(&orch, path, &request, cancel).await {
        Ok(exported) => note_export(&orch, Some(exported.snapshot.clone()))
            .await
            .map(|()| exported),
        failed => failed,
    };
    if exported.is_err() {
        let removed = blocking(move || {
            remove(&at)?;
            if let Some(staging) = at.parent() {
                let _ = std::fs::remove_dir(staging);
            }
            Ok(())
        })
        .await;
        if let Err(error) = removed {
            log::warn!("The unfinished export was not removed: {error}");
        }
    }
    exported
}

pub fn start(orch: &Orchestrator) -> Result<ExportStatus, String> {
    let (move_id, request) = moving(orch)?;
    let exports = &orch.backups.move_exports;
    let (status, cancel) = exports.begin(move_id);
    let Some(cancel) = cancel else {
        return Ok(status);
    };
    let work = run(orch.clone(), request, cancel);
    let backups = orch.backups.clone();
    cairn_common::task::spawn(async move {
        // WHY: joined, so a panic ends the export as failed instead of leaving it running forever.
        let outcome = cairn_common::task::spawn(work)
            .await
            .unwrap_or_else(|error| Err(format!("The export stopped unexpectedly: {error}")));
        backups.move_exports.settle(outcome);
    });
    Ok(status)
}
