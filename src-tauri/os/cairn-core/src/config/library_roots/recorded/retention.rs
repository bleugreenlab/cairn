use std::collections::HashSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};

use cairn_config::library::RecordedLibraryLease;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};

fn gate(root: &Path) -> Result<File, String> {
    fs::create_dir_all(root).map_err(|error| error.to_string())?;
    if !fs::symlink_metadata(root).is_ok_and(|meta| meta.is_dir()) {
        return Err(format!(
            "Invalid recorded library directory {}",
            root.display()
        ));
    }
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".readers"))
        .map_err(|error| format!("recorded library readers lock: {error}"))
}

pub(crate) fn acquire(home: &Path) -> Result<RecordedLibraryLease, String> {
    let root = super::views_root(home);
    let gate = gate(&root)?;
    match gate.try_lock_shared() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            let lock = || gate.lock_shared();
            let result = if tokio::runtime::Handle::try_current().is_ok_and(|handle| {
                handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            }) {
                cairn_platform::runtime_regions::hand_off_and_block(lock)
            } else {
                lock()
            };
            result.map_err(|error| format!("recorded library readers lock: {error}"))?;
        }
        Err(TryLockError::Error(error)) => {
            return Err(format!("recorded library readers lock: {error}"));
        }
    }
    Ok(RecordedLibraryLease::new(root, gate))
}

pub(crate) fn sweep(home: &Path, db: &LocalDb) -> Result<usize, String> {
    sweep_with_age(home, db, Duration::from_secs(7 * 24 * 60 * 60))
}

fn sweep_with_age(home: &Path, db: &LocalDb, minimum_age: Duration) -> Result<usize, String> {
    let root = super::views_root(home);
    if !root.try_exists().map_err(|error| error.to_string())? {
        return Ok(0);
    }
    retire(&root, minimum_age, || {
        run_db_blocking(|| async {
            db.query_all(
                "SELECT package_path, script_path FROM workflow_run",
                (),
                |row| Ok((row.opt_text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())
        })
    })
}

fn retire(
    root: &Path,
    minimum_age: Duration,
    references: impl FnOnce() -> Result<Vec<(Option<String>, String)>, String>,
) -> Result<usize, String> {
    let lock = gate(root)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(0),
        Err(TryLockError::Error(error)) => return Err(error.to_string()),
    }

    let mut protected = HashSet::new();
    for (package, script) in references()? {
        for path in package.iter().chain(std::iter::once(&script)) {
            if let Some(relative) = view_relative(root, Path::new(path))? {
                let name = view_name(relative)
                    .ok_or_else(|| format!("Invalid durable recorded library path {path}"))?;
                protected.insert(name.to_owned());
            }
        }
    }

    let now = SystemTime::now();
    let mut retired = 0;
    let mut quarantine = Vec::new();
    let entries = fs::read_dir(root)
        .and_then(|entries| entries.collect::<std::io::Result<Vec<_>>>())
        .map_err(|error| error.to_string())?;
    for entry in entries {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let published = published_name(name);
        let abandoned = ["preparing-", "retired-"].iter().any(|prefix| {
            name.strip_prefix(prefix).is_some_and(|suffix| {
                suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
            })
        });
        if (!published && !abandoned) || protected.contains(name) {
            continue;
        }
        let metadata = fs::symlink_metadata(entry.path()).map_err(|error| error.to_string())?;
        if !metadata.is_dir() {
            continue;
        }
        if metadata
            .modified()
            .ok()
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| age >= minimum_age)
        {
            let directory = tempfile::Builder::new()
                .prefix("retired-")
                .rand_bytes(6)
                .tempdir_in(root)
                .map_err(|error| error.to_string())?;
            fs::rename(entry.path(), directory.path().join("view"))
                .map_err(|error| error.to_string())?;
            quarantine.push(directory);
            retired += usize::from(published);
        }
    }
    drop(lock);
    for directory in quarantine {
        directory.close().map_err(|error| error.to_string())?;
    }
    Ok(retired)
}

pub(crate) struct RecordedPackage {
    pub(crate) root: PathBuf,
}

impl RecordedPackage {
    pub(crate) fn require_available(&self, package: &Path, script: &Path) -> Result<(), String> {
        let error = || {
            format!(
                "Recorded workflow package {} is unavailable",
                package.display()
            )
        };
        let directory =
            |path: &Path| std::fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir());
        if !directory(&self.root) {
            return Err(error());
        }
        for dir in package.ancestors().take_while(|dir| *dir != self.root) {
            if !directory(dir) {
                return Err(error());
            }
        }
        if !std::fs::symlink_metadata(script).is_ok_and(|meta| meta.is_file()) {
            return Err(error());
        }
        Ok(())
    }
}

pub(crate) fn recorded_package(
    home: &Path,
    package: &Path,
    script: &Path,
) -> Result<Option<RecordedPackage>, String> {
    let views = super::views_root(home);
    let (package_rel, script_rel) = match (
        view_relative(&views, package)?,
        view_relative(&views, script)?,
    ) {
        (Some(package), Some(script)) => (package, script),
        (None, None) => return Ok(None),
        _ => return Err("Recorded workflow package and script must be in the same view".into()),
    };
    let package_view = view_name(package_rel);
    if package_view.is_none()
        || package_view != view_name(script_rel)
        || script.parent() != Some(package)
    {
        return Err("Recorded workflow paths do not identify one immutable package".into());
    }
    let root = package
        .ancestors()
        .nth(package_rel.components().count() - 1)
        .ok_or("Recorded workflow has no view root")?;
    Ok(Some(RecordedPackage {
        root: root.to_path_buf(),
    }))
}

fn view_relative<'a>(views: &Path, path: &'a Path) -> Result<Option<&'a Path>, String> {
    if let Ok(relative) = path.strip_prefix(views) {
        return Ok(Some(relative));
    }
    for ancestor in path
        .ancestors()
        .filter(|p| p.file_name() == views.file_name())
    {
        let relative = path
            .strip_prefix(ancestor)
            .expect("ancestor must be a prefix");
        if view_name(relative).is_none() {
            continue;
        }
        if fs::canonicalize(ancestor).map_err(|error| error.to_string())?
            == fs::canonicalize(views).map_err(|error| error.to_string())?
        {
            return Ok(Some(relative));
        }
    }
    Ok(None)
}

fn view_name(path: &Path) -> Option<&str> {
    let mut components = path.components();
    let Component::Normal(first) = components.next()? else {
        return None;
    };
    let name = first.to_str()?;
    (published_name(name)
        && components.as_path().components().next().is_some()
        && components.all(|part| matches!(part, Component::Normal(_))))
    .then_some(name)
}

fn published_name(name: &str) -> bool {
    if let Some(key) = name.strip_prefix("tree-") {
        let id = match key.split_once('-') {
            Some((version, id)) if is_export_version(version) => id,
            _ => key,
        };
        id == "empty" || matches!(id.len(), 40 | 64) && hex(id)
    } else if let Some(id) = name.strip_prefix("overlay-") {
        id.len() == 64 && hex(id)
    } else {
        false
    }
}

fn is_export_version(value: &str) -> bool {
    value.strip_prefix('v').is_some_and(|number| {
        !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    })
}

fn hex(value: &str) -> bool {
    value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_preserves_leases_and_restart_records_before_collecting_expired_views() {
        let home = tempfile::tempdir().unwrap();
        let root = super::super::views_root(home.path());
        let committed = root.join(format!(
            "tree-{}-{}",
            super::super::EXPORT_VERSION,
            "b".repeat(40)
        ));
        let overlay = root.join(format!("overlay-{}", "a".repeat(64)));
        let preparation = root.join("preparing-AbCd12");
        let package = overlay.join("workflows/publish");
        let script = package.join("main.ts");
        for directory in [&committed, &package, &preparation] {
            fs::create_dir_all(directory).unwrap();
        }
        fs::write(&script, "export {};").unwrap();
        let lease = acquire(home.path()).unwrap();
        let resolved_item_lease = lease.clone();
        drop(lease);
        assert_eq!(
            retire(&root, Duration::ZERO, || panic!("live reader")).unwrap(),
            0
        );
        assert!(committed.is_dir());
        assert!(preparation.is_dir());
        drop(resolved_item_lease);
        assert!(retire(&root, Duration::ZERO, || Err("offline".into())).is_err());
        assert!(committed.is_dir());
        let references = || {
            Ok(vec![(
                Some(package.display().to_string()),
                script.display().to_string(),
            )])
        };
        assert_eq!(
            retire(&root, Duration::from_secs(3600), references).unwrap(),
            0
        );
        assert_eq!(retire(&root, Duration::ZERO, references).unwrap(), 1);
        assert!(!committed.exists());
        assert!(!preparation.exists());
        assert!(script.is_file());
        assert_eq!(retire(&root, Duration::ZERO, || Ok(Vec::new())).unwrap(), 1);
        assert!(!overlay.exists());
    }

    #[tokio::test]
    async fn durable_restart_record_pins_the_original_recorded_package() {
        use crate::execution::jobs::workflow::{
            delete_workflow_run_row, persist_workflow_run_row, redispatch_package, WorkflowRunRow,
        };

        let home = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(home.path().join("workflow.db"))
            .await
            .unwrap();
        let root = super::super::views_root(home.path());
        let old = root.join(format!("overlay-{}", "f".repeat(64)));
        let package = old.join("workflows").join("publish");
        let script = package.join("main.ts");
        let unrelated = root.join("tree-empty");
        fs::create_dir_all(&package).unwrap();
        fs::write(&script, "export {};").unwrap();
        fs::create_dir_all(&unrelated).unwrap();
        let row = WorkflowRunRow {
            run_id: "workflow-run".into(),
            job_id: "workflow-job".into(),
            session_id: None,
            workflow_id: "publish".into(),
            project_id: "project".into(),
            execution_id: None,
            anchor_branch: None,
            branch_mode: "none".into(),
            package_path: package.to_str().unwrap().into(),
            script_path: script.to_str().unwrap().into(),
            args_json: "{}".into(),
            output_name: "return".into(),
            node_path: None,
        };
        persist_workflow_run_row(&db, &row).await.unwrap();

        let home_alias = home.path().join("alias");
        fs::create_dir(&home_alias).unwrap();
        let home_alias = home_alias.join("..");
        assert_eq!(sweep_with_age(&home_alias, &db, Duration::ZERO).unwrap(), 1);
        assert!(!unrelated.exists());
        let (view, retained_package, retained_script) =
            redispatch_package(home.path(), &package, &script).unwrap();
        assert_eq!(retained_package, package);
        assert_eq!(fs::read_to_string(retained_script).unwrap(), "export {};");

        delete_workflow_run_row(&db, &row.run_id).await.unwrap();
        assert_eq!(sweep_with_age(home.path(), &db, Duration::ZERO).unwrap(), 0);
        assert!(old.exists());
        drop(view);
        assert_eq!(sweep_with_age(home.path(), &db, Duration::ZERO).unwrap(), 1);
        assert!(!old.exists());
    }

    #[test]
    fn workflow_paths_pin_the_exact_overlay_not_a_prefix_or_another_view() {
        let home = Path::new("home");
        let views = super::super::views_root(home);
        let overlay = views.join(format!("overlay-{}", "a".repeat(64)));
        let package = overlay.join("workflows").join("publish");
        let script = package.join("main.ts");
        assert_eq!(
            recorded_package(home, &package, &script)
                .unwrap()
                .unwrap()
                .root,
            overlay
        );
        assert!(recorded_package(home, &package, &views.join("tree-empty/main.ts")).is_err());
        assert!(recorded_package(home, &package, &package.join("../main.ts")).is_err());
        let staged = views.join("preparing-abc/workflow");
        assert!(recorded_package(home, &staged, &staged.join("main.ts")).is_err());
        let other = home.join("project-library-views-other/workflow");
        assert!(recorded_package(home, &other, &other.join("main.ts"))
            .unwrap()
            .is_none());
    }
}

#[cfg(test)]
mod availability_tests {
    use super::*;

    #[test]
    fn workflow_restart_requires_original_files() {
        let home = tempfile::tempdir().unwrap();
        let package = super::super::views_root(home.path()).join("tree-empty/workflows/publish");
        let script = package.join("main.ts");
        let recorded = recorded_package(home.path(), &package, &script)
            .unwrap()
            .unwrap();
        assert!(recorded.require_available(&package, &script).is_err());
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(&script, "export {};").unwrap();
        recorded.require_available(&package, &script).unwrap();
        std::fs::remove_file(&script).unwrap();
        assert!(recorded.require_available(&package, &script).is_err());
    }
}
