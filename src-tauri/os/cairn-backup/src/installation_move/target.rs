use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::home_retention::HOST_MOVE_DIR;
use cairn_common::installation_move::{
    read_record, remove_record, write_record, BoxOffer, KeyPacket, MoveBinding, MovePhase,
    MoveRecord, MovedSnapshot, RestoredCopy,
};
use cairn_core_base::issues::authorship::installation_machine_appearance;
use cairn_core_base::storage::{LocalDb, TURSO_MIGRATIONS};
use cairn_db::storage::installation_moves::{self, MoveAct, MoveEvent};
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_secret_store::custody::KeyCustody;
use cairn_secret_store::handoff::{install_moved_store, RecipientKey};
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::file::FileBackend;
use serde::{Deserialize, Serialize};

use super::approval::SignedApproval;
use super::export::folder;
use super::steps::{authorize_install, confirm_on_target, InstallStep, TargetConfirmation};
use super::BuildIdentity;
use crate::backup::migrate::{self, MoveReport, RestoreTarget};
use crate::backup::SnapshotSource;
use cairn_core::security::security_key_acts::DESKTOP_OPERATOR_CREDENTIAL_REF;
use cairn_core_base::backup::now_ms;

const DATABASE: &str = "cairn.db";

pub const BEING_CLEARED: &str =
    "This home is being cleared. Run `cairn-orch move clear` again to finish";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestoreOrder {
    pub move_id: String,
    pub instance_id: String,
    pub snapshot: MovedSnapshot,
    #[serde(default)]
    pub repositories: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub projects_root: Option<PathBuf>,
    #[serde(default)]
    pub archive_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Restored {
    pub move_id: String,
    pub copy: RestoredCopy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report: Option<MoveReport>,
}

// WHY: no Debug. The packet is encrypted, but nothing about it belongs in a log.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InstallOrder {
    pub approval: SignedApproval,
    pub packet: KeyPacket,
    pub store: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Installed {
    pub move_id: String,
    pub already: bool,
}

struct Waiting {
    record: MoveRecord,
    offer: BoxOffer,
    restored: Option<RestoredCopy>,
}

fn waiting(home: &Path, move_id: &str) -> Result<Waiting, String> {
    let refused = || {
        format!(
            "{} is not waiting for move {move_id}. Prepare an empty home for that move first",
            home.display()
        )
    };
    let record = read_record(home)?.ok_or_else(refused)?;
    match &record.state {
        MovePhase::Incoming { clearing: true, .. } => Err(BEING_CLEARED.into()),
        MovePhase::Incoming {
            offer: Some(offer),
            restored,
            ..
        } if record.move_id == move_id => Ok(Waiting {
            offer: offer.clone(),
            restored: restored.as_deref().cloned(),
            record,
        }),
        _ => Err(refused()),
    }
}

fn restored(home: &Path, move_id: &str) -> Result<(Waiting, RestoredCopy), String> {
    let mut waiting = waiting(home, move_id)?;
    let copy = waiting
        .restored
        .take()
        .ok_or("No copy of the installation has been restored here yet")?;
    Ok((waiting, copy))
}

fn write(home: &Path, record: &MoveRecord) -> Result<(), String> {
    write_record(home, record).map_err(|error| format!("The move could not be recorded: {error}"))
}

// WHY: the copy holds the whole database, so a folder that another account can open has already
// leaked it, and one another account can change cannot be trusted.
#[cfg(unix)]
fn check_private(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    for path in path.parent().into_iter().chain([path]) {
        let meta = std::fs::symlink_metadata(path)
            .map_err(|error| format!("The copy cannot be read: {}: {error}", path.display()))?;
        if !meta.is_dir() {
            return Err(format!("{} is not a folder", path.display()));
        }
        // SAFETY: geteuid() is infallible and has no preconditions.
        if meta.uid() != unsafe { libc::geteuid() } {
            return Err(format!("{} belongs to another account", path.display()));
        }
    }
    let mode = std::fs::symlink_metadata(path)
        .map_err(|error| error.to_string())?
        .mode();
    if mode & 0o077 != 0 {
        return Err(format!(
            "{} can be opened by other accounts; its mode must be 0700",
            path.display()
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_private(_path: &Path) -> Result<(), String> {
    Err(super::offer::UNSUPPORTED.into())
}

fn holds_another(copy: &str) -> String {
    format!("This home already holds copy {copy}, and a copy is never replaced. Abandon this move and clear this home, then start a new move")
}

pub(super) fn remove_copy(home: &Path) -> Result<(), String> {
    let copy = folder(home);
    super::export::remove(&copy)?;
    if let Some(staging) = copy.parent() {
        let _ = std::fs::remove_dir(staging);
    }
    Ok(())
}

// WHY: the caller holds the owner lock for all of these. The copy is read only from the folder that
// `prepare` made, so the caller cannot name another place to read from or to remove.
pub async fn restore(
    home: &Path,
    order: RestoreOrder,
    jj_binary: String,
) -> Result<Restored, String> {
    let Waiting {
        mut record,
        offer,
        restored,
    } = waiting(home, &order.move_id)?;
    if let Some(copy) = restored {
        if copy.snapshot != order.snapshot {
            return Err(holds_another(&copy.snapshot.snapshot_id));
        }
        remove_copy(home)?;
        return Ok(Restored {
            move_id: record.move_id,
            copy,
            report: None,
        });
    }
    let staged = folder(home);
    check_private(&staged)?;
    let source = SnapshotSource {
        backend: Arc::new(FileBackend::confined(staged)),
        prefix: String::new(),
        instance_id: order.instance_id,
    };
    let id = SnapshotId::parse(&order.snapshot.snapshot_id)?;
    let arrived = migrate::moved_copy(&source, &id).await?;
    if arrived.snapshot != order.snapshot {
        return Err(
            "The copy that arrived is not the one that was sent. Send it again, then restore again"
                .into(),
        );
    }
    let target = RestoreTarget {
        home: record.final_home(home).to_path_buf(),
        stage_home: Some(home.to_path_buf()),
        repositories: order.repositories,
        projects_root: order.projects_root,
        archive_path: order.archive_path,
        jj_binary,
    };
    // WHY: a stop after a finished restore and before its record leaves a complete home, which
    // `restore` would refuse as one already in use.
    let finished = home.join(DATABASE).is_file() && !home.join(HOST_MOVE_DIR).exists();
    let report = if finished {
        // WHY: `verify` cannot compare the database's contents, because the restore rewrote them, so
        // only this list says which copy is here.
        let placed = migrate::placed_snapshot(home)?;
        if placed.as_ref() != Some(&arrived.snapshot) {
            return Err(holds_another(
                placed
                    .as_ref()
                    .map_or("of unknown origin", |copy| &copy.snapshot_id),
            ));
        }
        migrate::verify(&source, &arrived, &target).await?
    } else {
        migrate::restore(&source, &arrived, &target).await?
    };
    let copy = RestoredCopy {
        snapshot: arrived.snapshot,
        secret_store: arrived.secret_store,
        installation_id: report.device_id.clone(),
        instance_id: report.instance_id.clone(),
    };
    record.state = MovePhase::Incoming {
        offer: Some(offer),
        restored: Some(Box::new(copy.clone())),
        clearing: false,
    };
    write(home, &record)?;
    remove_copy(home)?;
    Ok(Restored {
        move_id: record.move_id,
        copy,
        report: Some(report),
    })
}

pub struct Clear<'a> {
    pub move_id: &'a str,
    pub prepared: &'a [PathBuf],
    pub destroy_key: &'a dyn Fn(&BoxOffer) -> Result<(), String>,
}

// WHY: the record goes last, after everything else is gone. It is what stops this home from starting,
// and a home that kept its restored database without it could start as a second copy. `after` lets a
// test stop between the steps.
pub fn clear(
    home: &Path,
    what: &Clear<'_>,
    after: &mut dyn FnMut(&'static str) -> Result<(), String>,
) -> Result<bool, String> {
    let Some(mut record) = read_record(home)? else {
        return Ok(false);
    };
    let (offer, marked, retired) = match &record.state {
        MovePhase::Incoming {
            offer, clearing, ..
        } => (offer.clone(), *clearing, false),
        MovePhase::Retired { copy: Some(copy) } if copy.settled => (None, false, true),
        MovePhase::Retired { .. } => {
            return Err("This home still has to destroy its keys. Run `cairn-orch move retire` again, then clear it".into())
        }
        _ => {
            return Err(format!(
                "{} no longer waits for an installation, so it is not cleared",
                home.display()
            ))
        }
    };
    if record.move_id != what.move_id {
        return Err(format!(
            "{} takes part in move {}, not move {}",
            home.display(),
            record.move_id,
            what.move_id
        ));
    }
    // WHY: a store here came with a key packet, so the other machine has already released its key.
    // WHY: a retired home has destroyed the key it got, and the other machine never lost its own.
    if !marked && !retired && home.join(SECRET_STORE_FILE).exists() {
        return Err("The secret store has already arrived here, so the other machine no longer runs this installation. Run `cairn-orch move install` again instead".into());
    }
    if !marked {
        let changed = migrate::changed_since_restore(home)?;
        if !changed.is_empty() {
            return Err(format!(
                "Nothing was cleared: {}. Move what you want to keep somewhere else, then clear again",
                changed.join("; ")
            ));
        }
        record.state = match record.state {
            MovePhase::Incoming {
                offer, restored, ..
            } => MovePhase::Incoming {
                offer,
                restored,
                clearing: true,
            },
            _ => MovePhase::Incoming {
                offer: None,
                restored: None,
                clearing: true,
            },
        };
        write(home, &record)?;
    }
    after("marked")?;
    migrate::remove_restored(home)?;
    after("restored")?;
    remove_copy(home)?;
    after("copy")?;
    for path in what.prepared {
        super::export::remove(path)?;
    }
    after("prepared")?;
    if let Some(offer) = &offer {
        (what.destroy_key)(offer)?;
    }
    after("key")?;
    migrate::forget_placements(home)?;
    after("placements")?;
    let staged = record.waits_elsewhere(home);
    if staged {
        super::returning::empty_stage(home)?;
        after("emptied")?;
    }
    remove_record(home)
        .map_err(|error| format!("The move's record could not be removed: {error}"))?;
    if staged {
        super::export::remove(home)?;
    }
    Ok(true)
}

pub async fn open(home: &Path) -> Result<LocalDb, String> {
    // WHY: opening a missing database would create one, in a home that may still be waiting.
    if !home.join(DATABASE).is_file() {
        return Err(format!("{} holds no installation", home.display()));
    }
    LocalDb::open_lineage(home.join(DATABASE), TURSO_MIGRATIONS)
        .await
        .map_err(|error| format!("The installation's database cannot be opened: {error}"))
}

fn scope(copy: &RestoredCopy) -> Result<SecurityKeyScope, String> {
    SecurityKeyScope::new(&copy.installation_id, DESKTOP_OPERATOR_CREDENTIAL_REF)
        .map_err(|error| error.to_string())
}

fn step<'a>(
    record: &'a MoveRecord,
    offer: &'a BoxOffer,
    copy: &'a RestoredCopy,
    home: &'a str,
) -> InstallStep<'a> {
    InstallStep {
        move_id: &record.move_id,
        direction: record.direction(),
        offer,
        snapshot: &copy.snapshot,
        target_home: home,
    }
}

pub async fn confirm(
    home: &Path,
    approval: &SignedApproval,
    build: &BuildIdentity,
    custody: &dyn KeyCustody,
) -> Result<TargetConfirmation, String> {
    let (waiting, copy) = restored(home, &approval.terms.move_id)?;
    super::offer::refuse_data_key_other_than(custody, Some(&copy.secret_store.key_id))?;
    confirm_on_target(
        &open(home).await?,
        &scope(&copy)?,
        approval,
        &step(
            &waiting.record,
            &waiting.offer,
            &copy,
            &waiting.record.final_home(home).to_string_lossy(),
        ),
        build,
        now_ms(),
    )
    .await
}

pub fn is_installed(home: &Path, move_id: &str) -> Result<bool, String> {
    Ok(read_record(home)?.is_some_and(|record| {
        record.move_id == move_id && matches!(record.state, MovePhase::Installed { .. })
    }))
}

pub async fn install(
    home: &Path,
    order: InstallOrder,
    custody: &dyn KeyCustody,
    recipient: &RecipientKey,
) -> Result<(), String> {
    let InstallOrder {
        approval,
        packet,
        store,
    } = order;
    let (waiting, copy) = restored(home, &approval.terms.move_id)?;
    let Waiting {
        mut record, offer, ..
    } = waiting;
    let db = open(home).await?;
    authorize_install(
        &db,
        &scope(&copy)?,
        &approval,
        &step(
            &record,
            &offer,
            &copy,
            &record.final_home(home).to_string_lossy(),
        ),
    )
    .await?;
    let binding = MoveBinding {
        move_id: record.move_id.clone(),
        installation_id: copy.installation_id.clone(),
        instance_id: copy.instance_id.clone(),
    };
    let store = STANDARD
        .decode(&store)
        .map_err(|_| "The moved secret store is not base64")?;
    let installed = install_moved_store(
        home,
        custody,
        recipient,
        &binding,
        &copy.secret_store,
        &packet,
        &store,
    )
    .map_err(|refusal| refusal.to_string())?;
    // WHY: the approval was signed after the copy was made, so this row is the only place it is kept
    // on this machine. The release itself is never copied here: it would stop this home starting.
    journal(
        &db,
        &record.move_id,
        &copy.installation_id,
        MoveAct::Installed,
        serde_json::json!({
            "approval": approval,
            "keyId": installed.key_id,
            "epoch": installed.epoch,
        }),
    )
    .await?;
    drop(db);
    record.state = MovePhase::Installed { offer, binding };
    record.since_ms = now_ms();
    write(home, &record)
}

fn unwritten(error: cairn_db::storage::DbError) -> String {
    format!("The step could not be written to the move's history: {error}")
}

pub(super) fn event(
    move_id: &str,
    installation_id: &str,
    act: MoveAct,
    detail: serde_json::Value,
) -> Result<MoveEvent, String> {
    let appearance =
        installation_machine_appearance(installation_id, now_ms()).map_err(unwritten)?;
    Ok(MoveEvent {
        id: uuid::Uuid::new_v4().to_string(),
        move_id: move_id.to_string(),
        act,
        principal: appearance.principal().clone(),
        appearance,
        detail,
        at: chrono::Utc::now().timestamp(),
    })
}

pub(super) async fn journal(
    db: &LocalDb,
    move_id: &str,
    installation_id: &str,
    act: MoveAct,
    detail: serde_json::Value,
) -> Result<(), String> {
    installation_moves::record(db, &event(move_id, installation_id, act, detail)?)
        .await
        .map_err(unwritten)
}

// WHY: asked at every start, not only the first, because a stop between recording the arrival and
// opening the database would otherwise leave the start out of the history.
pub async fn note_started(home: &Path, db: &LocalDb, installation_id: &str) -> Result<(), String> {
    let Some(MoveRecord {
        move_id,
        state: MovePhase::Arrived,
        ..
    }) = read_record(home)?
    else {
        return Ok(());
    };
    // WHY: only a home that never started can be cleared or go back the short way, and both need the
    // list. A list that stays behind does no harm.
    let _ = migrate::forget_placements(home);
    let noted = installation_moves::list(db, &move_id)
        .await
        .map_err(|error| error.to_string())?
        .iter()
        .any(|event| event.act == MoveAct::Started);
    if noted {
        return Ok(());
    }
    journal(
        db,
        &move_id,
        installation_id,
        MoveAct::Started,
        serde_json::json!({}),
    )
    .await
}
