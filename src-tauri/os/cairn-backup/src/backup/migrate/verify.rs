use std::path::{Path, PathBuf};

use cairn_common::home_entries::PROVIDER_ACCOUNTS_FILE;
use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_storage::backup::manifest::{GitSummary, MoveManifest};
use cairn_storage::backup::tree::Index;

use super::super::jj_job::{git_ref_lines, read_index, refs_digest, run_git, StoreLayout};
use super::super::{backup_error, SnapshotSource};
use super::paths::{check_rewritten, plan, Plan, PlannedProject, RestoreTarget};
use super::{blobs, checkout, read_parts, MoveReport, MovedCopy, Parts, RestoredProject};
use cairn_core_base::backup::compaction::{migration_head, open_store, SET_NAME};

pub(super) async fn blob_index(
    source: &SnapshotSource,
    manifest: &MoveManifest,
) -> Result<Index, String> {
    let Some(object) = &manifest.blobs else {
        return Ok(Index::default());
    };
    let index = read_index(source.backend.as_ref(), object)
        .await
        .map_err(backup_error)?;
    blobs::check_names(&index)?;
    Ok(index)
}

pub(super) async fn check_identity(db: &LocalDb, manifest: &MoveManifest) -> Result<(), String> {
    check_ids(db, &manifest.instance_id, &manifest.device_id).await
}

async fn check_ids(db: &LocalDb, instance_id: &str, device_id: &str) -> Result<(), String> {
    for (sql, expected, what) in [
        (
            "SELECT instance_id FROM backup_instance",
            instance_id,
            "backup instance",
        ),
        (
            // WHY: a restored database may predate the migration that marks the current row, and that
            // migration picks this one.
            "SELECT device_id FROM anon_device ORDER BY created_at, device_id LIMIT 1",
            device_id,
            "device",
        ),
    ] {
        let held = db
            .query_all(sql, (), |row| row.text(0))
            .await
            .map_err(|error| error.to_string())?;
        if held != [expected] {
            return Err(format!(
                "the restored database's {what} id is not the source's"
            ));
        }
    }
    Ok(())
}

fn check_project(
    project: &PlannedProject,
    recorded: &GitSummary,
    jj: &JjEnv,
) -> Result<(), String> {
    let repo = &project.repo_at;
    let git = git_dir(repo)?;
    if project.waits_for_its_place() {
        // WHY: the pointer names the final home, where another home's repository still is. Following
        // it, or letting jj follow it, would check that one.
        let pointer = project.store_at.join(".jj/repo/store/git_target");
        let named = std::fs::read_to_string(&pointer)
            .map_err(|error| format!("read {}: {error}", pointer.display()))?;
        if Path::new(named.trim()) != project.repo.join(".git") {
            return Err(format!(
                "the store names {}, not {}/.git",
                named.trim(),
                project.repo.display()
            ));
        }
    } else {
        check_store(&project.store_at, &git, jj)?;
    }
    run_git(&git, &["fsck", "--connectivity-only", "--no-progress"])?;
    if refs_digest(&git_ref_lines(&git)?) != recorded.refs_sha256 {
        return Err("the refs differ from the snapshot's".into());
    }
    let head = std::fs::read_to_string(git.join("HEAD"))
        .map_err(|error| format!("read {}/HEAD: {error}", git.display()))?;
    if head.trim() != recorded.head {
        return Err(format!(
            "HEAD is {}, where the snapshot recorded {}",
            head.trim(),
            recorded.head
        ));
    }
    if checkout::remote_config(repo)? != project.moved.git_config {
        return Err("the remotes differ from the source's".into());
    }
    if checkout::has_head(repo) {
        let settings = repo.join("settings.yaml");
        let changed = checkout::git(
            repo,
            &[
                "status",
                "--porcelain",
                if project.moved.workspace {
                    "--untracked-files=no"
                } else {
                    "--untracked-files=normal"
                },
            ],
        )?;
        let unexpected = changed.lines().find(|line| {
            !line.is_empty()
                && !(project.moved.workspace
                    && settings.is_file()
                    && line
                        .get(3..)
                        .is_some_and(|name| name.eq_ignore_ascii_case("settings.yaml")))
        });
        if let Some(line) = unexpected {
            return Err(format!("the new checkout is not clean: {line}"));
        }
    }
    Ok(())
}

fn git_dir(repo: &Path) -> Result<PathBuf, String> {
    repo.join(".git")
        .canonicalize()
        .map_err(|error| format!("open {}/.git: {error}", repo.display()))
}

fn check_store(store: &Path, git: &Path, jj: &JjEnv) -> Result<(), String> {
    let layout = StoreLayout::resolve(store)?;
    if layout.git != git {
        return Err(format!(
            "the store resolves to {}, not {}",
            layout.git.display(),
            git.display()
        ));
    }
    jj.run(
        store,
        &["op", "log", "-n1", "--no-graph", "--ignore-working-copy"],
        "jj op log on the moved store",
    )
    .map(drop)
}

// WHY: what `verify` could not ask before the staging home took its place. The sent copy is gone by
// then, so this compares only with what the home and its move record hold.
pub async fn check_in_place(
    home: &Path,
    instance_id: &str,
    device_id: &str,
    jj_binary: &str,
) -> Result<(), String> {
    let database = home.join(SET_NAME);
    // WHY: opening a missing database would create one.
    if !database.is_file() {
        return Err(format!("{} holds no {SET_NAME}", home.display()));
    }
    let db = open_store(&database).await?;
    check_ids(&db, instance_id, device_id).await?;
    drop(db);
    let store = cairn_core_base::jj::project_store_dir(home, home);
    // WHY: the home's own repository can be left behind, and then it has neither.
    if !store.exists() && !home.join(".git").exists() {
        return Ok(());
    }
    let (home, jj_binary) = (home.to_path_buf(), jj_binary.to_string());
    tokio::task::spawn_blocking(move || {
        let config = tempfile::tempdir().map_err(|error| error.to_string())?;
        let jj = cairn_core_base::jj::environment(&jj_binary, config.path());
        let git = git_dir(&home)?;
        check_store(&store, &git, &jj)?;
        run_git(&git, &["fsck", "--connectivity-only", "--no-progress"]).map(drop)
    })
    .await
    .map_err(|error| error.to_string())?
}

pub(super) async fn check_repositories(
    parts: &Parts,
    plan: &Plan,
    jj_binary: &str,
) -> Result<(), String> {
    let config = tempfile::tempdir().map_err(|error| error.to_string())?;
    for project in plan.carried() {
        let recorded = parts.repositories[&project.moved.id].git.clone();
        let jj = cairn_core_base::jj::environment(jj_binary, config.path());
        let checked = project.clone();
        tokio::task::spawn_blocking(move || check_project(&checked, &recorded, &jj))
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| format!("{}: {error}", project.moved.key))?;
    }
    Ok(())
}

async fn check_blobs(plan: &Plan, index: &Index) -> Result<u64, String> {
    let mut files = 0;
    for (name, root) in [
        (blobs::ARCHIVE, plan.archive_at.clone()),
        (blobs::BUCKETS, plan.home_at.join(blobs::BUCKETS)),
    ] {
        let part = blobs::under(index, name);
        files += tokio::task::spawn_blocking(move || blobs::verify_files(&root, &part))
            .await
            .map_err(|error| error.to_string())??;
    }
    Ok(files)
}

fn check_provider_accounts(plan: &Plan, manifest: &MoveManifest) -> Result<(), String> {
    let path = plan.home_at.join(PROVIDER_ACCOUNTS_FILE);
    let held = match std::fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    if held == manifest.provider_accounts {
        Ok(())
    } else {
        Err("the list of provider accounts is not the source's".into())
    }
}

pub(super) async fn check_all(
    manifest: &MoveManifest,
    parts: &Parts,
    plan: &Plan,
    index: &Index,
    database: &Path,
    jj_binary: &str,
) -> Result<MoveReport, String> {
    check_provider_accounts(plan, manifest)?;
    let db = open_store(database).await?;
    check_identity(&db, manifest).await?;
    check_rewritten(&db, plan).await?;
    let head = migration_head(&db).await?;
    if head != parts.database.migration_head {
        return Err(format!(
            "the restored database is at migration {head:?}, not {:?}",
            parts.database.migration_head
        ));
    }
    drop(db);
    check_repositories(parts, plan, jj_binary).await?;
    let blobs = check_blobs(plan, index).await?;
    let mut warnings = Vec::new();
    let copies = cairn_common::cow::probe(&plan.home_at);
    if let Some(reason) = copies.ineligible_reason() {
        warnings.push(format!(
            "scheduled database backups will fail on this host: {reason}"
        ));
    }
    Ok(MoveReport {
        move_id: manifest.snapshot_id.to_string(),
        instance_id: manifest.instance_id.clone(),
        device_id: manifest.device_id.clone(),
        projects: plan
            .projects
            .iter()
            .map(|project| RestoredProject {
                id: project.moved.id.clone(),
                key: project.moved.key.clone(),
                old_repo_path: project.moved.repo_path.clone(),
                repo_path: project.repo_text(),
                store_path: project.store_text(),
                materialized: project.moved.snapshot.is_some(),
            })
            .collect(),
        blobs,
        warnings,
    })
}

pub async fn verify(
    source: &SnapshotSource,
    copy: &MovedCopy,
    target: &RestoreTarget,
) -> Result<MoveReport, String> {
    let manifest = &copy.manifest;
    let parts = read_parts(source, manifest).await?;
    let plan = plan(manifest, target)?;
    let index = blob_index(source, manifest).await?;
    let database = plan.home_at.join(SET_NAME);
    if !database.is_file() {
        return Err(format!(
            "{} holds no {SET_NAME}: its restore did not finish",
            plan.home_at.display()
        ));
    }
    check_all(
        manifest,
        &parts,
        &plan,
        &index,
        &database,
        &target.jj_binary,
    )
    .await
}
