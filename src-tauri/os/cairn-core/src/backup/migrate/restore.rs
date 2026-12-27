use std::path::{Path, PathBuf};

use cairn_core_base::storage::db_set_paths;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::MoveManifest;
use cairn_storage::backup::tree::{self, Index};

use super::super::db_job::{open_store, restore_set, SET_NAME};
use super::super::jj_job::restore_into;
use super::super::{backup_error, SnapshotSource};
use super::paths::{
    forget_archive_root, occupied, plan, rewrite, Plan, PlannedProject, RestoreTarget,
};
use super::session::{Earlier, Session};
use super::verify::{blob_index, check_all, check_identity};
use super::{blobs, checkout, read_move, verify, MoveReport};

const STORES: &str = "jj-stores";
const SETTINGS: &str = "settings.yaml";

fn refuse_live(plan: &Plan) -> Result<(), String> {
    let home = &plan.home;
    let mut live: Vec<PathBuf> = db_set_paths(&home.join(SET_NAME)).to_vec();
    live.extend([STORES, blobs::ARCHIVE, blobs::BUCKETS, SETTINGS, ".git"].map(|n| home.join(n)));
    if let Some(found) = live.iter().find(|path| occupied(path)) {
        return Err(format!(
            "{} is already a Cairn home (it holds {}); a move needs a new one",
            home.display(),
            found.display()
        ));
    }
    if occupied(&plan.archive) {
        return Err(format!("{} is not empty", plan.archive.display()));
    }
    for project in plan.projects.iter().filter(|p| !p.moved.workspace) {
        if occupied(&project.repo) {
            return Err(format!(
                "{} would go to {}, which already exists and is not empty",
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
    stage: &Path,
    jj_binary: &str,
) -> Result<StagedProject, String> {
    let config = tempfile::tempdir().map_err(|error| error.to_string())?;
    let snapshot = project.moved.snapshot.as_ref().expect("a carried project");
    restore_into(
        source,
        cairn_core_base::jj::environment(jj_binary, config.path()),
        &project.moved.id,
        snapshot,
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
    plan: &Plan,
    jj_binary: &str,
) -> Result<MoveReport, String> {
    let index = blob_index(source, manifest).await?;

    let set = session.work("db")?;
    let database = set.join(SET_NAME);
    restore_set(source, &manifest.db_snapshot, &set, false).await?;
    let db = open_store(&database).await?;
    check_identity(&db, manifest).await?;
    rewrite(&db, plan).await?;
    if manifest.storage_backend == "s3" {
        forget_archive_root(&db).await?;
    }
    drop(db);

    let stores = session.work(STORES)?;
    let mut checkouts = Vec::new();
    for project in plan.carried() {
        let stage = if project.moved.workspace {
            session.work("workspace")?
        } else {
            session.stage_beside(&project.repo)?
        };
        let staged = stage_project(source, project, &stage, jj_binary)
            .await
            .map_err(|error| format!("{}: {error}", project.moved.key))?;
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

    let archive = session.stage_beside(&plan.archive)?.join(blobs::ARCHIVE);
    let has_archive = stage_tree(source, &index, blobs::ARCHIVE, &archive).await?;
    let buckets = session.work("buckets")?.join(blobs::BUCKETS);
    let has_buckets = stage_tree(source, &index, blobs::BUCKETS, &buckets).await?;
    let settings = settings_for(manifest, plan)?;

    for (project, checkout) in checkouts {
        if !project.moved.workspace {
            session.place(&checkout, &project.repo)?;
            continue;
        }
        let entries = std::fs::read_dir(&checkout)
            .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
            .map_err(|error| format!("list {}: {error}", checkout.display()))?;
        for entry in entries {
            if entry.file_name() == SETTINGS && settings.is_some() {
                continue;
            }
            session.place(&entry.path(), &plan.home.join(entry.file_name()))?;
        }
    }
    session.place(&stores, &plan.home.join(STORES))?;
    if has_archive {
        session.place(&archive, &plan.archive)?;
    }
    if has_buckets {
        session.place(&buckets, &plan.home.join(blobs::BUCKETS))?;
    }
    if let Some(settings) = settings {
        let staged = session.work("settings")?.join(SETTINGS);
        write_private(&staged, &settings)?;
        session.place(&staged, &plan.home.join(SETTINGS))?;
    }
    let report = check_all(source, manifest, plan, &index, &database, jj_binary).await?;

    // WHY: a home without cairn.db reads as unfinished, so the main file goes last.
    let staged = db_set_paths(&database);
    let live = db_set_paths(&plan.home.join(SET_NAME));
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
    move_id: &SnapshotId,
    target: &RestoreTarget,
) -> Result<MoveReport, String> {
    let manifest = read_move(source, move_id).await?;
    let plan = plan(&manifest, target)?;
    let published = plan.home.join(SET_NAME);
    if Session::settle_earlier(&plan.home, move_id, &published)? == Earlier::Published {
        return verify(source, move_id, target).await;
    }
    refuse_live(&plan)?;
    let mut session = Session::begin(&plan.home, move_id)?;
    match build(&mut session, source, &manifest, &plan, &target.jj_binary).await {
        Ok(report) => {
            session.finish()?;
            Ok(report)
        }
        Err(error) => match session.undo() {
            Ok(()) => Err(error),
            Err(left) => Err(format!(
                "{error}; and what it had placed could not all be removed: {left}"
            )),
        },
    }
}
