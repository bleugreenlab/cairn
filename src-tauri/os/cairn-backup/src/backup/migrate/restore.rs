use std::path::{Path, PathBuf};

use cairn_common::home_entries::PROVIDER_ACCOUNTS_FILE;
use cairn_core_base::storage::db_set_paths;
use cairn_storage::backup::manifest::{JjManifest, MoveManifest};
use cairn_storage::backup::tree::{self, Index};

use super::super::db_job::{fold_restored, restore_plain, restore_set};
use super::super::jj_job::restore_into;
use super::super::{backup_error, SnapshotSource};
use super::paths::{
    forget_archive_root, occupied, plan, rewrite, Plan, PlannedProject, RestoreTarget,
};
use super::session::{Earlier, Session};
use super::verify::{blob_index, check_all, check_identity};
use super::{blobs, checkout, read_parts, verify, MoveReport, MovedCopy, Parts};
use cairn_core_base::backup::compaction::{open_store, SET_NAME};

const STORES: &str = "jj-stores";
const SETTINGS: &str = "settings.yaml";

fn refuse_live(plan: &Plan) -> Result<(), String> {
    let home = &plan.home_at;
    let mut live: Vec<PathBuf> = db_set_paths(&home.join(SET_NAME)).to_vec();
    live.extend(
        [
            STORES,
            blobs::ARCHIVE,
            blobs::BUCKETS,
            SETTINGS,
            PROVIDER_ACCOUNTS_FILE,
            ".git",
        ]
        .map(|n| home.join(n)),
    );
    if let Some(found) = live.iter().find(|path| occupied(path)) {
        return Err(format!(
            "{} is already a Cairn home (it holds {}); a move needs a new one",
            home.display(),
            found.display()
        ));
    }
    if occupied(&plan.archive_at) {
        return Err(format!("{} already exists", plan.archive_at.display()));
    }
    for project in plan.projects.iter().filter(|p| !p.moved.workspace) {
        if occupied(&project.repo) {
            return Err(format!(
                "{} would go to {}, which already exists",
                project.moved.key,
                project.repo.display()
            ));
        }
    }
    Ok(())
}

fn settings_for(manifest: &MoveManifest, plan: &Plan) -> Result<Option<String>, String> {
    let Some(text) = &manifest.settings_yaml else {
        return Ok(None);
    };
    let at_default = plan.archive == plan.home.join(blobs::ARCHIVE);
    if at_default && !manifest.custom_archive {
        return Ok(Some(text.clone()));
    }
    let mut root: serde_yaml::Mapping =
        serde_yaml::from_str(text).map_err(|error| format!("parse {SETTINGS}: {error}"))?;
    let archive = root
        .entry("archive".into())
        .or_insert_with(|| serde_yaml::Mapping::new().into())
        .as_mapping_mut()
        .ok_or("settings.yaml archive is not a mapping")?;
    archive.insert(
        "path".into(),
        plan.archive.to_string_lossy().into_owned().into(),
    );
    serde_yaml::to_string(&root)
        .map(Some)
        .map_err(|error| error.to_string())
}

struct StagedProject {
    checkout: PathBuf,
    store: PathBuf,
}

async fn stage_project(
    source: &SnapshotSource,
    project: &PlannedProject,
    repository: &JjManifest,
    stage: &Path,
    jj_binary: &str,
) -> Result<StagedProject, String> {
    let config = tempfile::tempdir().map_err(|error| error.to_string())?;
    restore_into(
        source,
        cairn_core_base::jj::environment(jj_binary, config.path()),
        repository,
        stage,
        &project.repo,
    )
    .await?;
    let staged = StagedProject {
        checkout: stage.join("checkout"),
        store: stage.join("jj-store"),
    };
    let (git, checkout) = (stage.join("git"), staged.checkout.clone());
    let target = project.repo.join(".git").to_string_lossy().into_owned();
    let pointer = staged.store.join(".jj/repo/store/git_target");
    let config = project.moved.git_config.clone();
    tokio::task::spawn_blocking(move || {
        std::fs::create_dir(&checkout)
            .and_then(|()| std::fs::rename(&git, checkout.join(".git")))
            .and_then(|()| std::fs::write(&pointer, target))
            .map_err(|error| format!("lay out the checkout: {error}"))?;
        checkout::materialize(&checkout, &config)
    })
    .await
    .map_err(|error| error.to_string())??;
    Ok(staged)
}

// WHY: a snapshot from another build may not have been checked when it was made, and these files would
// become the new home's own credentials, database or move record.
fn refuse_home_files(checkout: &Path) -> Result<(), String> {
    let failed = |error: std::io::Error| format!("list {}: {error}", checkout.display());
    for entry in std::fs::read_dir(checkout).map_err(failed)? {
        let name = entry.map_err(failed)?.file_name();
        let name = name.to_string_lossy();
        if cairn_common::home_entries::never_in_a_checkout(&name) {
            return Err(format!(
                "the moved home's repository holds {name}, which only the new home itself may \
                 create; leave that repository behind and export again"
            ));
        }
    }
    Ok(())
}

async fn stage_tree(
    source: &SnapshotSource,
    index: &Index,
    root: &str,
    into: &Path,
) -> Result<bool, String> {
    let part = blobs::under(index, root);
    if part.entries.is_empty() {
        return Ok(false);
    }
    tree::restore_tree(source.backend.as_ref(), &part, into)
        .await
        .map_err(backup_error)?;
    Ok(true)
}

fn write_private(path: &Path, text: &str) -> Result<(), String> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
        .open(path)
        .and_then(|mut file| std::io::Write::write_all(&mut file, text.as_bytes()))
        .map_err(|error| format!("write {}: {error}", path.display()))
}

async fn build(
    session: &mut Session,
    source: &SnapshotSource,
    manifest: &MoveManifest,
    parts: &Parts,
    plan: &Plan,
    jj_binary: &str,
) -> Result<MoveReport, String> {
    let index = blob_index(source, manifest).await?;

    let set = session.work("db")?;
    let database = set.join(SET_NAME);
    if parts.database.plain_file {
        restore_plain(source, &parts.database, &set).await?;
    } else {
        restore_set(source, &parts.database, &set, false).await?;
    }
    let db = open_store(&database).await?;
    check_identity(&db, manifest).await?;
    rewrite(&db, plan).await?;
    if manifest.storage_backend == "s3" {
        forget_archive_root(&db).await?;
    }
    fold_restored(&db).await?;
    drop(db);

    let stores = session.work(STORES)?;
    let mut checkouts = Vec::new();
    for project in plan.carried() {
        let stage = if project.moved.workspace {
            session.work("workspace")?
        } else {
            session.stage_beside(&project.repo)?
        };
        let repository = &parts.repositories[&project.moved.id];
        let staged = stage_project(source, project, repository, &stage, jj_binary)
            .await
            .map_err(|error| format!("{}: {error}", project.moved.key))?;
        if project.moved.workspace {
            refuse_home_files(&staged.checkout)?;
        }
        let name = project
            .store
            .file_name()
            .expect("a store directory has a name");
        // WHY: the store and the checkout may be on different filesystems.
        if std::fs::rename(&staged.store, stores.join(name)).is_err() {
            copy_tree(&staged.store, &stores.join(name))?;
        }
        checkouts.push((project, staged.checkout));
    }

    let archive = session.stage_beside(&plan.archive_at)?.join(blobs::ARCHIVE);
    let has_archive = stage_tree(source, &index, blobs::ARCHIVE, &archive).await?;
    let buckets = session.work("buckets")?.join(blobs::BUCKETS);
    let has_buckets = stage_tree(source, &index, blobs::BUCKETS, &buckets).await?;
    let settings = settings_for(manifest, plan)?;

    for (project, checkout) in checkouts {
        if !project.moved.workspace {
            let holds = &parts.repositories[&project.moved.id].git;
            session.place_repository(&checkout, &project.repo, holds)?;
            continue;
        }
        let entries = std::fs::read_dir(&checkout)
            .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
            .map_err(|error| format!("list {}: {error}", checkout.display()))?;
        for entry in entries {
            // WHY: a macOS home reads `Settings.yaml` as the same file, so it would block this one.
            if entry.file_name().eq_ignore_ascii_case(SETTINGS) && settings.is_some() {
                continue;
            }
            session.place(&entry.path(), &plan.home_at.join(entry.file_name()))?;
        }
    }
    session.place(&stores, &plan.home_at.join(STORES))?;
    if has_archive {
        session.place(&archive, &plan.archive_at)?;
    }
    if has_buckets {
        session.place(&buckets, &plan.home_at.join(blobs::BUCKETS))?;
    }
    for (work, name, text) in [
        ("settings", SETTINGS, settings),
        (
            "accounts",
            PROVIDER_ACCOUNTS_FILE,
            manifest.provider_accounts.clone(),
        ),
    ] {
        if let Some(text) = text {
            let staged = session.work(work)?.join(name);
            write_private(&staged, &text)?;
            session.place(&staged, &plan.home_at.join(name))?;
        }
    }
    let report = check_all(manifest, parts, plan, &index, &database, jj_binary).await?;

    // WHY: a home without cairn.db reads as unfinished, so the main file goes last.
    let staged = db_set_paths(&database);
    let live = db_set_paths(&plan.home_at.join(SET_NAME));
    for (from, to) in staged.iter().zip(&live).rev() {
        if from.exists() {
            session.place(from, to)?;
        }
    }
    Ok(report)
}

fn copy_tree(from: &Path, to: &Path) -> Result<(), String> {
    let failed = |error: std::io::Error| format!("copy {}: {error}", from.display());
    std::fs::create_dir_all(to).map_err(failed)?;
    for entry in std::fs::read_dir(from).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let target = to.join(entry.file_name());
        if entry.file_type().map_err(failed)?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target).map_err(failed)?;
        }
    }
    Ok(())
}

pub async fn restore(
    source: &SnapshotSource,
    copy: &MovedCopy,
    target: &RestoreTarget,
) -> Result<MoveReport, String> {
    let manifest = &copy.manifest;
    let parts = read_parts(source, manifest).await?;
    let plan = plan(manifest, target)?;
    let home = &plan.home_at;
    let published = home.join(SET_NAME);
    if Session::settle_earlier(home, &copy.snapshot, &published)? == Earlier::Published {
        return verify(source, copy, target).await;
    }
    refuse_live(&plan)?;
    let mut session = Session::begin(home, &copy.snapshot)?;
    match build(
        &mut session,
        source,
        manifest,
        &parts,
        &plan,
        &target.jj_binary,
    )
    .await
    {
        Ok(report) => {
            session.finish_published(home)?;
            Ok(report)
        }
        // WHY: not asked whether a checkout changed. This failure can be that one never came out clean.
        Err(error) => match session.undo() {
            Ok(()) => Err(error),
            Err(left) => Err(format!(
                "{error}; and what it had placed could not all be removed: {left}"
            )),
        },
    }
}
