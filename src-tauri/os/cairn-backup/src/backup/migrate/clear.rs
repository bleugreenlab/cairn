use std::path::Path;

use cairn_common::home_entries::LIVE_ENTRIES;
use cairn_common::home_retention::HOST_MOVE_DIR;
use cairn_storage::backup::manifest::GitSummary;

use super::super::jj_job::{git_ref_lines, refs_digest};
use super::checkout;
use super::session::{exists, placed_copy, placed_file, remove, Owned, Session};
use cairn_core_base::backup::compaction::SET_NAME;

fn is_unchanged(repo: &Path, restored: &GitSummary) -> Result<bool, String> {
    let git = repo.join(".git");
    let head = std::fs::read_to_string(git.join("HEAD"))
        .map_err(|error| format!("read {}/HEAD: {error}", git.display()))?;
    Ok(head.trim() == restored.head
        && refs_digest(&git_ref_lines(&git)?) == restored.refs_sha256
        && checkout::holds_only_its_commit(repo)?)
}

// WHY: only what lies outside the home is asked about. Nothing but the restore puts anything inside a
// waiting home, while a person may have started to use a checkout that was placed beside it.
pub(super) fn changed_outside(home: &Path, placements: &[Owned]) -> Result<Vec<String>, String> {
    let mut changed = Vec::new();
    for placed in placements {
        if placed.path.starts_with(home) || !exists(&placed.path)? {
            continue;
        }
        let at = placed.path.display();
        if !placed.is_ours() {
            changed.push(format!("{at} is not the folder that was restored there"));
            continue;
        }
        match placed
            .repository
            .as_ref()
            .map(|restored| is_unchanged(&placed.path, restored))
        {
            None | Some(Ok(true)) => {}
            Some(Ok(false)) => changed.push(format!("{at} has changed since it was restored")),
            Some(Err(error)) => changed.push(format!("{at} cannot be checked: {error}")),
        }
    }
    Ok(changed)
}

// WHY: a restore that was stopped has its placements only in its receipt, and one stopped at its very
// end has them in both places.
pub fn changed_since_restore(home: &Path) -> Result<Vec<String>, String> {
    let mut changed = Vec::new();
    if let Some(unfinished) = Session::left_over(home)? {
        changed = changed_outside(home, unfinished.placements())?;
    }
    if let Some(placed) = placed_copy(home)? {
        changed.extend(changed_outside(home, &placed.placements)?);
    }
    changed.sort();
    changed.dedup();
    Ok(changed)
}

pub fn remove_restored(home: &Path) -> Result<(), String> {
    if let Some(mut unfinished) = Session::left_over(home)? {
        unfinished.undo()?;
    }
    for placed in placed_copy(home)?.map_or_else(Vec::new, |copy| copy.placements) {
        if placed.path.starts_with(home) || placed.is_ours() {
            remove(&placed.path)?;
        }
        if exists(&placed.path)? {
            return Err(format!(
                "{} is not the folder that was restored there, so it was left alone",
                placed.path.display()
            ));
        }
    }
    // WHY: opening the restored database can leave files beside it that no list names.
    let entries = std::fs::read_dir(home)
        .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
        .map_err(|error| format!("list {}: {error}", home.display()))?;
    for entry in entries {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if LIVE_ENTRIES.contains(&name.as_ref())
            || name.starts_with(SET_NAME)
            || name.starts_with(HOST_MOVE_DIR)
        {
            remove(&entry.path())?;
        }
    }
    Ok(())
}

pub fn forget_placements(home: &Path) -> Result<(), String> {
    remove(&placed_file(home))
}
