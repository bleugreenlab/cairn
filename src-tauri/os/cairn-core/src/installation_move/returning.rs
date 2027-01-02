use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::atomic_rename::{exchange, rename_noreplace};
use cairn_common::auth::ENROLLED_CLIENT_DIR;
use cairn_common::cow::{self, CloneOptions};
use cairn_common::installation_move::{
    listed_checkouts, read_record, record_path, write_record, MovePhase, MoveRecord, ReturnTrip,
};
use cairn_common::paths::{AGY_HOME_DIR, AGY_PROFILES_DIR};
use cairn_secret_store::custody::KeyCustody;

use cairn_core_base::storage::RowExt;
use serde::{Deserialize, Serialize};

use super::offer::held_data_key;
use crate::backup::migrate::{self, resolved};

const NOT_FROM_HERE: &str = "This machine is not where the installation came from, so it cannot come back here. Bring it back to the machine it was moved from, or move it here as a new move";

use cairn_common::installation_move::replaced_home as set_aside;
pub use cairn_common::installation_move::stage_home;

fn released_key(home: &Path) -> Result<String, String> {
    match read_record(home)?.map(|record| record.state) {
        Some(MovePhase::Released { packet, .. }) => Ok(packet.key_id),
        _ => Err(NOT_FROM_HERE.into()),
    }
}

pub fn arriving(home: &Path, custody: &dyn KeyCustody) -> Result<ReturnTrip, String> {
    let kept = released_key(home)?;
    Ok(ReturnTrip::Arriving {
        final_home: home.to_path_buf(),
        held_key: held_data_key(custody, Some(&kept))?,
    })
}

#[cfg(unix)]
pub fn create_stage(home: &Path) -> Result<PathBuf, String> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    let stage = stage_home(home)?;
    let failed = |error: std::io::Error| format!("prepare {}: {error}", stage.display());
    match std::fs::DirBuilder::new().mode(0o700).create(&stage) {
        Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
            return Err(failed(error))
        }
        _ => {}
    }
    if !std::fs::symlink_metadata(&stage).map_err(failed)?.is_dir() {
        return Err(format!("{} is not a folder", stage.display()));
    }
    std::fs::set_permissions(&stage, std::fs::Permissions::from_mode(0o700)).map_err(failed)?;
    let volume = |path: &Path| cairn_common::volume::identity(path).map_err(failed);
    if volume(&stage)? != volume(home)? {
        return Err(format!(
            "{} is a volume of its own, so the returning installation cannot take its place in one step",
            home.display()
        ));
    }
    Ok(stage)
}

#[cfg(not(unix))]
pub fn create_stage(_home: &Path) -> Result<PathBuf, String> {
    Err(super::offer::UNSUPPORTED.into())
}

const LOCK: &str = "orch.lock";

fn entries(folder: &Path) -> Result<Vec<PathBuf>, String> {
    std::fs::read_dir(folder)
        .and_then(|entries| entries.map(|entry| Ok(entry?.path())).collect())
        .map_err(|error| format!("list {}: {error}", folder.display()))
}

// WHY: carry-over leaves alone what is already there, so anything an earlier return left behind would
// come back as this one's own.
pub fn refuse_used_stage(stage: &Path) -> Result<(), String> {
    for path in entries(stage)? {
        let empty_state =
            path.ends_with("state") && entries(&path).is_ok_and(|left| left.is_empty());
        if !path.ends_with(LOCK) && !empty_state {
            return Err(format!(
                "{} is left from something else (it holds {}). Move it somewhere else, then try again",
                stage.display(),
                path.display()
            ));
        }
    }
    Ok(())
}

// WHY: the staging home can hold copies of this machine's logins. They go while the record still says
// what this folder is, so a stop here is finished by clearing again.
pub(super) fn empty_stage(stage: &Path) -> Result<(), String> {
    let record = record_path(stage);
    let state = record.parent().unwrap_or(stage);
    let inside = if state.is_dir() {
        entries(state)?
    } else {
        Vec::new()
    };
    for path in entries(stage)?.into_iter().chain(inside) {
        if path == record || path == state || path.ends_with(LOCK) {
            continue;
        }
        let removed = match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&path),
            Ok(_) => std::fs::remove_file(&path),
            Err(error) => Err(error),
        };
        removed.map_err(|error| format!("remove {}: {error}", path.display()))?;
    }
    Ok(())
}

fn comes_to(record: &MoveRecord, home: &Path) -> bool {
    matches!(&record.return_trip, Some(ReturnTrip::Arriving { final_home, .. }) if final_home == home)
}

fn is_released(record: &MoveRecord) -> bool {
    matches!(record.state, MovePhase::Released { .. })
}

fn is_installed(record: &MoveRecord) -> bool {
    matches!(record.state, MovePhase::Installed { .. })
}

fn has_come_to(record: &MoveRecord, home: &Path) -> bool {
    comes_to(record, home)
        && matches!(
            record.state,
            MovePhase::Installed { .. } | MovePhase::Arrived
        )
}

fn records(home: &Path, stage: &Path) -> Result<(MoveRecord, Option<MoveRecord>), String> {
    let here = read_record(home)?.ok_or(NOT_FROM_HERE)?;
    let there = if stage.symlink_metadata().is_ok() {
        let found = read_record(stage)?;
        Some(found.ok_or_else(|| {
            format!(
                "{} has no move record, so Cairn cannot tell what it is. Move it somewhere else, then try again",
                stage.display()
            )
        })?)
    } else {
        None
    };
    Ok((here, there))
}

const NOT_READY: &str =
    "The returning installation is not installed beside this home yet, so there is nothing to put in place";

// WHY: this Mac's own enrollment and its Antigravity logins are in no copy, so only the old home has
// them. It keeps them, because until the swap the return can still be given up.
pub fn carry_over(home: &Path, stage: &Path) -> Result<(), String> {
    match records(home, stage)? {
        (here, Some(there))
            if is_released(&here) && comes_to(&there, home) && is_installed(&there) => {}
        (here, _) if has_come_to(&here, home) => return Ok(()),
        _ => return Err(NOT_READY.into()),
    }
    let clones = cow::probe(stage).is_supported();
    for name in [
        Path::new(ENROLLED_CLIENT_DIR).join("remote-gui"),
        AGY_PROFILES_DIR.into(),
        AGY_HOME_DIR.into(),
    ] {
        let (from, to) = (home.join(&name), stage.join(&name));
        if !from.is_dir() || to.symlink_metadata().is_ok() {
            continue;
        }
        let options = CloneOptions::default();
        let copy = || cow::copy_tree_until(&from, &to, &options, &|| false);
        // WHY: macOS refuses to clone a folder that holds a socket, which a copy leaves out.
        if clones {
            cow::clone_tree(&from, &to, &options).or_else(|_| copy())
        } else {
            copy()
        }
        .map_err(|error| format!("{} could not be carried over: {error}", from.display()))?;
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MovedCheckout {
    pub id: String,
    pub repo_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Checkout {
    pub repo_path: String,
    pub before: Option<PathBuf>,
    pub after: PathBuf,
    pub uncommitted: Option<bool>,
}

fn free_place(wanted: &Path, taken: &[PathBuf]) -> Result<PathBuf, String> {
    let wanted = resolved(wanted);
    let name = wanted
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("{} has no usable name", wanted.display()))?;
    let mut place = wanted.clone();
    for again in 1.. {
        // WHY: a disk that ignores case holds both spellings as one folder.
        let chosen = place.to_string_lossy().to_lowercase();
        let clashes = taken
            .iter()
            .any(|other| other.to_string_lossy().to_lowercase() == chosen);
        if !clashes
            && matches!(place.symlink_metadata(), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
        {
            break;
        }
        place = wanted.with_file_name(if again == 1 {
            format!("{name}-returned")
        } else {
            format!("{name}-returned-{again}")
        });
    }
    Ok(place)
}

// WHY: the operator may have worked in his old checkouts since the installation left, so a folder that
// is there is never used. `uncommitted` is absent where git cannot say.
pub async fn checkouts(home: &Path, moved: Vec<MovedCheckout>) -> Result<Vec<Checkout>, String> {
    released_key(home)?;
    let stage = stage_home(home)?;
    // WHY: a restore that stopped may have placed its folders already. Chosen again, each would read as
    // the operator's own and the copy would be looked for beside it.
    if migrate::restore_began(&stage)? {
        return serde_json::from_value(listed_checkouts(&stage)?)
            .map_err(|error| format!("The list of projects cannot be read: {error}"));
    }
    let db = super::target::open(home).await?;
    let known: BTreeMap<String, String> = db
        .query_all(
            "SELECT id, repo_path FROM projects WHERE repo_path != ''",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("The old home's projects could not be read: {error}"))?
        .into_iter()
        .collect();
    drop(db);
    let projects = home.parent().unwrap_or(home).join("projects");
    super::export::blocking(move || {
        let mut taken = Vec::new();
        let mut found = Vec::new();
        for project in moved {
            let before = known.get(&project.id).map(PathBuf::from);
            let wanted = match &before {
                Some(path) => path.clone(),
                None => projects.join(
                    Path::new(&project.repo_path)
                        .file_name()
                        .ok_or_else(|| format!("{} has no folder name", project.repo_path))?,
                ),
            };
            let after = free_place(&wanted, &taken)?;
            taken.push(after.clone());
            let before = before.filter(|path| path.symlink_metadata().is_ok());
            found.push(Checkout {
                uncommitted: before.as_deref().and_then(migrate::has_unsaved_work),
                repo_path: project.repo_path,
                before,
                after,
            });
        }
        Ok(found)
    })
    .await
}

fn settle(home: &Path) -> Result<(), String> {
    #[cfg(unix)]
    if let Some(parent) = home.parent() {
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| format!("settle {}: {error}", parent.display()))?;
    }
    Ok(())
}

// WHY: the caller holds the owner lock of both homes. A stop leaves either the old home in place or the
// new one, and running this again goes on from whichever it finds.
pub async fn swap(home: &Path, stage: &Path, jj_binary: &str) -> Result<PathBuf, String> {
    let (here, there) = records(home, stage)?;
    let (arrived, mut old, exchanged) = match there {
        Some(there) if is_released(&here) && comes_to(&there, home) && is_installed(&there) => {
            (there, here, false)
        }
        Some(there) if has_come_to(&here, home) && is_released(&there) => (here, there, true),
        None if has_come_to(&here, home) => return set_aside(home, &here.move_id),
        _ => return Err(NOT_READY.into()),
    };
    let aside = set_aside(home, &arrived.move_id)?;
    if aside.symlink_metadata().is_ok() {
        return Err(format!(
            "{} already exists, so the old home has nowhere to go. Move it somewhere else, then try again",
            aside.display()
        ));
    }
    if !exchanged {
        exchange(home, stage).map_err(|error| {
            format!("The returning installation could not be put in place: {error}")
        })?;
        settle(home)?;
    }
    if let MovePhase::Installed { binding, .. } = &arrived.state {
        let checked = migrate::check_in_place(
            home,
            &binding.instance_id,
            &binding.installation_id,
            jj_binary,
        )
        .await;
        if let Err(reason) = checked {
            return Err(match exchange(home, stage).and_then(|()| settle(home).map_err(std::io::Error::other)) {
                Ok(()) => format!(
                    "The returning installation did not pass its check, so the old home was put back: {reason}"
                ),
                Err(error) => format!(
                    "The returning installation did not pass its check: {reason}. The old home could not be put back from {} either: {error}",
                    stage.display()
                ),
            });
        }
    }
    // WHY: the old home says only that it released its key, which is also true of one whose
    // installation still runs elsewhere. This is what tells them apart.
    old.return_trip = Some(ReturnTrip::Replaced {
        by: arrived.move_id,
    });
    write_record(stage, &old)
        .map_err(|error| format!("The old home's record could not be written: {error}"))?;
    rename_noreplace(stage, &aside)
        .map_err(|error| format!("{} could not be set aside: {error}", stage.display()))?;
    settle(home)?;
    Ok(aside)
}
