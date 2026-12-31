use std::path::Path;
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::installation_move::{
    can_finish, read_record, write_record, BoxOffer, KeyPacket, MoveBinding, MoveDirection,
    MovePhase, MoveRecord,
};
use cairn_core_base::issues::authorship::installation_machine_appearance;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::installation_moves::{self, MoveAct, MoveEvent};
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::file::FileBackend;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::export::{blocking, folder, newest, LEFTOVER_WAIT, NOT_QUIET};
use super::steps::{authorize_release, ReleaseStep, TargetConfirmation};
use super::target::{open, remove_copy, InstallOrder};
use super::{approval, BuildIdentity};
use crate::backup::{migrate, now_ms, SnapshotSource};
use crate::orchestrator::Orchestrator;
use crate::security::secret_store;
use crate::security::security_key_acts::DESKTOP_OPERATOR_CREDENTIAL_REF;

pub const RELEASE_COMMAND: &str = "installation_move_release";

pub const RELEASED: &str = "This installation has released its key to the other machine, so it no longer runs here and the move can no longer be abandoned. Finish the move there";

const UNFINISHED: &str = "This version of Cairn can prepare and rehearse a move, but it cannot finish one yet, because some of the protections for stored secrets on the other machine are not built. Nothing was released. Abandon the move to use Cairn here again";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReleaseRequest {
    pub offer: BoxOffer,
    pub confirmation: TargetConfirmation,
}

pub struct Releasing<'a> {
    pub scope: &'a SecurityKeyScope,
    pub principal: &'a PrincipalRef,
    pub appearance: &'a AppearanceSnapshot,
}

fn write(home: &Path, record: &MoveRecord) -> Result<(), String> {
    write_record(home, record)
        .map_err(|error| format!("The move's record could not be written: {error}"))
}

fn released(home: &Path) -> Result<Option<MoveRecord>, String> {
    let record = read_record(home)?.ok_or(NOT_QUIET)?;
    match record.state {
        MovePhase::Released { .. } => Ok(Some(record)),
        MovePhase::Quiet { .. } => Ok(None),
        MovePhase::Abandoned => Err(
            "This move was abandoned, so its key is not released. Restart Cairn to use it here again"
                .into(),
        ),
        _ => Err(NOT_QUIET.into()),
    }
}

pub async fn release(
    orch: &Orchestrator,
    by: &Releasing<'_>,
    build: &BuildIdentity,
    request: &ReleaseRequest,
) -> Result<InstallOrder, String> {
    if !can_finish() {
        return Err(UNFINISHED.into());
    }
    if !orch.quiesce.is_moving() {
        return Err(NOT_QUIET.into());
    }
    let home = orch.config_dir.as_path();
    let exports = &orch.backups.move_exports;
    // WHY: taken before the step lock, in the order an export takes them, and held until the record
    // says `released`, so no program can start here again before that.
    let _ended = if released(home)?.is_some() {
        None
    } else {
        exports.refuse_running()?;
        let home = home.to_path_buf();
        Some(
            blocking(move || {
                cairn_common::started_programs::wait_until_ended(&home, LEFTOVER_WAIT)
            })
            .await?,
        )
    };
    let _step = exports.step().await;
    let record = match released(home)? {
        Some(record) => record,
        None => {
            exports.refuse_running()?;
            seal(orch, by, build, request).await?
        }
    };
    let store = secret_store::home()?.join(SECRET_STORE_FILE);
    hand_over(home, &orch.db.local, &store, record, by).await
}

async fn seal(
    orch: &Orchestrator,
    by: &Releasing<'_>,
    build: &BuildIdentity,
    request: &ReleaseRequest,
) -> Result<MoveRecord, String> {
    let home = orch.config_dir.as_path();
    let db = &orch.db.local;
    let (move_id, snapshot) = newest(home)?;
    let instance_id = db
        .query_opt_text("SELECT instance_id FROM backup_instance", ())
        .await
        .map_err(|error| format!("read the backup instance id: {error}"))?
        .ok_or("This installation has no backup instance id, so nothing was exported from it")?;
    let staged = folder(home)
        .canonicalize()
        .map_err(|error| format!("The exported copy cannot be read: {error}"))?;
    let source = SnapshotSource {
        backend: Arc::new(FileBackend::confined(staged)),
        prefix: String::new(),
        instance_id: instance_id.clone(),
    };
    let copy = migrate::moved_copy(&source, &SnapshotId::parse(&snapshot.snapshot_id)?).await?;
    if copy.snapshot != snapshot {
        return Err("The exported copy changed after it was made. Nothing was released. Abandon this move and start a new one".into());
    }
    let approved = authorize_release(
        db,
        by.scope,
        ReleaseStep {
            move_id: &move_id,
            direction: MoveDirection::Outbound,
            offer: &request.offer,
            snapshot: &snapshot,
            source_machine: &cairn_core_base::account::device::machine_device_name(),
            source_home: &home.to_string_lossy(),
            build,
            confirmation: &request.confirmation,
            now_ms: now_ms(),
        },
    )
    .await?;
    let binding = MoveBinding {
        move_id: move_id.clone(),
        installation_id: by.scope.installation_id().to_string(),
        instance_id,
    };
    let offer = request.offer.clone();
    let sealed = blocking(move || {
        secret_store::sealed()?
            .seal_for_move(
                &offer,
                &approved.terms.offer.fingerprint(),
                &binding,
                &copy.secret_store,
            )
            .map_err(|refusal| refusal.to_string())
    })
    .await?;
    let record = MoveRecord {
        state: MovePhase::Released {
            packet: Box::new(sealed.packet),
            export_remains: true,
            way_back: None,
        },
        since_ms: now_ms(),
        ..read_record(home)?.ok_or(NOT_QUIET)?
    };
    write(home, &record)?;
    Ok(record)
}

// WHY: the one way a packet leaves, first time or again. The journal row is written before it, because
// without that row a home whose record file was deleted could start while the other machine runs.
async fn hand_over(
    home: &Path,
    db: &LocalDb,
    store: &Path,
    record: MoveRecord,
    by: &Releasing<'_>,
) -> Result<InstallOrder, String> {
    let MovePhase::Released { packet, .. } = &record.state else {
        return Err(NOT_QUIET.into());
    };
    let packet = packet.as_ref().clone();
    journal_release(db, &record.move_id, &packet, by)
        .await
        .map_err(|error| {
            format!("The key was released but is not handed over, because the move's history does not allow it or could not be written: {error}")
        })?;
    let approval = approval::load(db, by.scope, &record.move_id)
        .await?
        .ok_or("This move's approval is missing, so the other machine would refuse the key")?;
    let store = std::fs::read(store)
        .map_err(|error| format!("The secret store cannot be read: {error}"))?;
    if hex::encode(Sha256::digest(&store)) != packet.store_sha256 {
        return Err("The secret store changed after its key was released, so the other machine would refuse it".into());
    }
    if let Err(error) = drop_export(home, record) {
        log::warn!("The released installation's exported copy was not removed yet: {error}");
    }
    Ok(InstallOrder {
        approval,
        packet,
        store: STANDARD.encode(store),
    })
}

async fn journal_release(
    db: &LocalDb,
    move_id: &str,
    packet: &KeyPacket,
    by: &Releasing<'_>,
) -> Result<(), String> {
    let events = installation_moves::list(db, move_id)
        .await
        .map_err(|error| error.to_string())?;
    if events.iter().any(|event| event.act == MoveAct::Lifted) {
        return Err(
            "this move was taken back. Run `cairn-orch move lift` again to finish that".into(),
        );
    }
    if events.iter().any(|event| event.act == MoveAct::Released) {
        return Ok(());
    }
    installation_moves::record(
        db,
        &MoveEvent {
            id: uuid::Uuid::new_v4().to_string(),
            move_id: move_id.to_string(),
            act: MoveAct::Released,
            principal: by.principal.clone(),
            appearance: by.appearance.clone(),
            detail: serde_json::json!({
                "recipientFingerprint": packet.recipient_fingerprint,
                "keyId": packet.key_id,
                "epoch": packet.epoch,
                "storeSha256": packet.store_sha256,
            }),
            at: chrono::Utc::now().timestamp(),
        },
    )
    .await
    .map_err(|error| error.to_string())
}

// WHY: the other machine confirmed that it restored this copy before the key was released, and a copy
// is never restored twice, so from here on this one is only another readable database.
fn drop_export(home: &Path, mut record: MoveRecord) -> Result<(), String> {
    let MovePhase::Released { export_remains, .. } = &mut record.state else {
        return Ok(());
    };
    if !std::mem::take(export_remains) {
        return Ok(());
    }
    remove_copy(home)?;
    write(home, &record)
}

// WHY: a released home never starts again, so a lost answer or a stop before the hand-over is made good
// by a command that opens the database itself. The caller holds the owner lock.
pub async fn hand_over_again(home: &Path) -> Result<InstallOrder, String> {
    let record = read_record(home)?
        .filter(|record| matches!(record.state, MovePhase::Released { .. }))
        .ok_or_else(|| {
            format!(
                "{} has not released its key to another machine, so there is nothing to hand over",
                home.display()
            )
        })?;
    let db = open(home).await?;
    let installation = db
        .query_opt_text("SELECT device_id FROM anon_device WHERE singleton = 1", ())
        .await
        .map_err(|error| error.to_string())?
        .ok_or("This installation has no identity row")?;
    let scope = SecurityKeyScope::new(&installation, DESKTOP_OPERATOR_CREDENTIAL_REF)
        .map_err(|error| error.to_string())?;
    let appearance = installation_machine_appearance(&installation, now_ms())
        .map_err(|error| error.to_string())?;
    let by = Releasing {
        scope: &scope,
        principal: appearance.principal(),
        appearance: &appearance,
    };
    hand_over(home, &db, &home.join(SECRET_STORE_FILE), record, &by).await
}
