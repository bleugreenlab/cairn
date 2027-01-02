use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_core_base::archival::progress;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_storage::backup::manifest::{MoveManifest, MovedProject};

use super::super::restore::resolved;
use super::blobs::ARCHIVE;
use cairn_core_base::backup::destination::overlaps;

pub const STORE_PATH_TABLES: &[&str] = &[
    "branch_advance_acceptances",
    "branch_catch_up_events",
    "branch_catch_up_modes",
    "branch_regenerations",
    "held_publications",
    "jj_branch_recoveries",
    "jj_reconcile_intents",
    "jj_reconcile_quarantines",
    "ref_store_maintenance",
    "ref_store_samples",
    "replay_comparisons",
    "replay_cost_samples",
    "replay_timeout_blockers",
];

#[derive(Debug, Clone)]
pub struct RestoreTarget {
    pub home: PathBuf,
    // WHY: where the files go when `home` is still taken. What the restore writes down names `home`,
    // because the two folders change places before the restored one starts.
    pub stage_home: Option<PathBuf>,
    pub repositories: BTreeMap<String, PathBuf>,
    pub projects_root: Option<PathBuf>,
    pub archive_path: Option<PathBuf>,
    pub jj_binary: String,
}

#[derive(Debug, Clone)]
pub(super) struct PlannedProject {
    pub moved: MovedProject,
    pub repo: PathBuf,
    pub store: PathBuf,
    pub repo_at: PathBuf,
    pub store_at: PathBuf,
}

impl PlannedProject {
    pub fn waits_for_its_place(&self) -> bool {
        self.repo_at != self.repo
    }

    pub fn repo_text(&self) -> String {
        self.repo.to_string_lossy().into_owned()
    }

    pub fn store_text(&self) -> String {
        self.store.to_string_lossy().into_owned()
    }
}

#[derive(Debug, Clone)]
pub(super) struct Plan {
    pub home: PathBuf,
    pub home_at: PathBuf,
    pub archive: PathBuf,
    pub archive_at: PathBuf,
    pub projects: Vec<PlannedProject>,
}

impl Plan {
    pub fn carried(&self) -> impl Iterator<Item = &PlannedProject> {
        self.projects
            .iter()
            .filter(|project| project.moved.snapshot.is_some())
    }
}

// WHY: the store directory is a hash of the path's exact spelling, so a target
// that reads the same through a symlink would name another store.
fn exact(path: &Path) -> Result<(), String> {
    if !path.is_absolute() {
        return Err(format!("{} is not an absolute path", path.display()));
    }
    let Some(text) = path.to_str() else {
        return Err(format!("{} is not valid UTF-8", path.display()));
    };
    let real = resolved(path);
    if real.to_str() != Some(text) {
        return Err(format!(
            "{text} is another spelling of {}; use that path",
            real.display()
        ));
    }
    if path.parent().is_none() {
        return Err(format!("{text} is a filesystem root"));
    }
    Ok(())
}

pub(super) fn occupied(path: &Path) -> bool {
    match std::fs::symlink_metadata(path) {
        Err(error) => error.kind() != std::io::ErrorKind::NotFound,
        Ok(_) => true,
    }
}

pub(super) fn plan(manifest: &MoveManifest, target: &RestoreTarget) -> Result<Plan, String> {
    exact(&target.home)?;
    let home_at = target.stage_home.as_ref().unwrap_or(&target.home).clone();
    let mut taken: Vec<(String, PathBuf)> = vec![("the Cairn home".into(), target.home.clone())];
    if home_at != target.home {
        exact(&home_at)?;
        if home_at.parent() != target.home.parent() {
            return Err(format!(
                "{} is not beside {}, so the two cannot change places",
                home_at.display(),
                target.home.display()
            ));
        }
        claim(&mut taken, "the staging home", &home_at)?;
    }
    if let Some(unknown) = target.repositories.keys().find(|old| {
        !manifest
            .projects
            .iter()
            .any(|project| project.repo_path == **old && !project.workspace)
    }) {
        return Err(format!("no moved project was at {unknown}"));
    }
    if manifest.custom_archive && target.archive_path.is_none() {
        return Err("the source kept its archive at a custom path; name one for the target".into());
    }
    let archive = match &target.archive_path {
        Some(path) => {
            exact(path)?;
            path.clone()
        }
        None => target.home.join(ARCHIVE),
    };
    let archive_at = if archive == target.home.join(ARCHIVE) {
        home_at.join(ARCHIVE)
    } else {
        claim(&mut taken, "the archive", &archive)?;
        archive.clone()
    };
    let mut projects = Vec::with_capacity(manifest.projects.len());
    for moved in &manifest.projects {
        let repo = if moved.workspace {
            target.home.clone()
        } else {
            let repo = match (
                target.repositories.get(&moved.repo_path),
                &target.projects_root,
            ) {
                (Some(path), _) => path.clone(),
                (None, Some(root)) => root.join(
                    Path::new(&moved.repo_path)
                        .file_name()
                        .ok_or_else(|| format!("{} has no directory name", moved.repo_path))?,
                ),
                (None, None) => {
                    return Err(format!(
                        "no target path for {} ({})",
                        moved.key, moved.repo_path
                    ))
                }
            };
            exact(&repo).map_err(|error| format!("{}: {error}", moved.key))?;
            claim(&mut taken, &moved.key, &repo)?;
            repo
        };
        let store = cairn_core_base::jj::project_store_dir(&target.home, &repo);
        let store_at = match store.strip_prefix(&target.home) {
            Ok(inside) => home_at.join(inside),
            Err(_) => store.clone(),
        };
        projects.push(PlannedProject {
            repo_at: if moved.workspace {
                home_at.clone()
            } else {
                repo.clone()
            },
            store,
            store_at,
            moved: moved.clone(),
            repo,
        });
    }
    Ok(Plan {
        home: target.home.clone(),
        home_at,
        archive,
        archive_at,
        projects,
    })
}

fn claim(taken: &mut Vec<(String, PathBuf)>, who: &str, path: &Path) -> Result<(), String> {
    if let Some((other, at)) = taken.iter().find(|(_, at)| overlaps(at, path)) {
        return Err(format!(
            "{who} would go to {}, which overlaps {other} at {}",
            path.display(),
            at.display()
        ));
    }
    taken.push((who.to_string(), path.to_path_buf()));
    Ok(())
}

fn statements(project: &PlannedProject) -> Vec<(String, String, String)> {
    let mut out: Vec<_> = STORE_PATH_TABLES
        .iter()
        .map(|table| {
            (
                format!(
                    "UPDATE {table} SET store_path = ?1 WHERE project_id = ?2 AND store_path = ?3"
                ),
                project.store_text(),
                project.moved.store_path.clone(),
            )
        })
        .collect();
    out.push((
        "UPDATE held_publications SET repository_path = ?1
          WHERE project_id = ?2 AND repository_path = ?3"
            .into(),
        project.repo_text(),
        project.moved.repo_path.clone(),
    ));
    out
}

// WHY: an S3 home moves only when its local archive is absent or seen empty, so
// the root it recorded names nothing the target could ever mount.
pub(super) async fn forget_archive_root(db: &LocalDb) -> Result<(), String> {
    db.execute(
        "DELETE FROM archival_progress WHERE pass = ?1",
        (progress::ARCHIVE_ROOT.to_string(),),
    )
    .await
    .map(drop)
    .map_err(|error| format!("clear the source's archive root: {error}"))
}

pub(super) async fn rewrite(db: &LocalDb, plan: &Plan) -> Result<(), String> {
    db.write(|conn| {
        let projects = plan.projects.clone();
        Box::pin(async move {
            for project in &projects {
                let changed = conn
                    .execute(
                        "UPDATE projects SET repo_path = ?1 WHERE id = ?2 AND repo_path = ?3",
                        (
                            project.repo_text(),
                            project.moved.id.clone(),
                            project.moved.repo_path.clone(),
                        ),
                    )
                    .await?;
                if changed != 1 {
                    return Err(DbError::internal(format!(
                        "the database does not hold {} at {}",
                        project.moved.key, project.moved.repo_path
                    )));
                }
                for (sql, new, old) in statements(project) {
                    conn.execute(&sql, (new, project.moved.id.clone(), old))
                        .await?;
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("rewrite the repository paths: {error}"))
}

pub(super) async fn check_rewritten(db: &LocalDb, plan: &Plan) -> Result<(), String> {
    let rows: BTreeMap<String, String> = db
        .query_all(
            "SELECT id, repo_path FROM projects WHERE repo_path != ''",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .collect();
    if rows.len() != plan.projects.len() {
        return Err(format!(
            "the database names {} repositories where the move holds {}",
            rows.len(),
            plan.projects.len()
        ));
    }
    for project in &plan.projects {
        let recorded = rows.get(&project.moved.id);
        if recorded != Some(&project.repo_text()) {
            return Err(format!(
                "{} is recorded at {recorded:?}, not {}",
                project.moved.key,
                project.repo.display()
            ));
        }
        let mut checks: Vec<(&str, &str, &str)> = STORE_PATH_TABLES
            .iter()
            .map(|table| (*table, "store_path", project.moved.store_path.as_str()))
            .collect();
        checks.push((
            "held_publications",
            "repository_path",
            project.moved.repo_path.as_str(),
        ));
        for (table, column, old) in checks {
            if old == project.store_text() || old == project.repo_text() {
                continue;
            }
            let left = db
                .query_one(
                    format!("SELECT count(*) FROM {table} WHERE project_id = ?1 AND {column} = ?2"),
                    (project.moved.id.clone(), old.to_string()),
                    |row| row.i64(0),
                )
                .await
                .map_err(|error| error.to_string())?;
            if left > 0 {
                return Err(format!("{left} rows of {table} still name {old}"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_storage::backup::id::SnapshotId;
    use cairn_storage::backup::manifest::{MovedSecretStore, SnapshotRef, FORMAT_VERSION};

    fn moved(key: &str, repo: &str, workspace: bool) -> MovedProject {
        MovedProject {
            id: key.into(),
            key: key.into(),
            workspace,
            repo_path: repo.into(),
            store_path: format!("/old/home/jj-stores/{key}"),
            snapshot: None,
            git_config: Vec::new(),
        }
    }

    fn manifest(projects: Vec<MovedProject>) -> MoveManifest {
        let id = SnapshotId::parse("20261211T070509Z-0a1b2c").unwrap();
        MoveManifest {
            format_version: FORMAT_VERSION,
            kind: MoveManifest::KIND.into(),
            snapshot_id: id.clone(),
            instance_id: "instance".into(),
            device_id: "device".into(),
            created_at: String::new(),
            cairn_version: String::new(),
            source_home: "/old/home".into(),
            storage_backend: "local".into(),
            custom_archive: false,
            db_snapshot: SnapshotRef {
                snapshot_id: id,
                manifest_sha256: String::new(),
            },
            secret_store: MovedSecretStore {
                key_id: "key".into(),
                epoch: 1,
                sha256: String::new(),
            },
            projects,
            settings_yaml: None,
            provider_accounts: None,
            blobs: None,
        }
    }

    #[test]
    fn targets_that_collide_overlap_or_are_respelled_are_refused() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let target = |repositories: &[(&str, PathBuf)]| RestoreTarget {
            home: root.join("home"),
            stage_home: None,
            repositories: repositories
                .iter()
                .map(|(old, new)| (old.to_string(), new.clone()))
                .collect(),
            projects_root: Some(root.join("projects")),
            archive_path: None,
            jj_binary: "jj".into(),
        };
        let two = manifest(vec![
            moved("ws", "/old/home", true),
            moved("a", "/old/work/app", false),
            moved("b", "/old/play/app", false),
        ]);
        assert!(plan(&two, &target(&[])).unwrap_err().contains("overlaps"));
        let named = plan(
            &two,
            &target(&[("/old/play/app", root.join("projects/other"))]),
        )
        .unwrap();
        assert_eq!(named.projects[0].repo, root.join("home"));
        assert_eq!(named.projects[1].repo, root.join("projects/app"));
        assert_eq!(named.projects[2].repo, root.join("projects/other"));

        let staged_at = |stage: PathBuf| RestoreTarget {
            stage_home: Some(stage),
            ..target(&[("/old/play/app", root.join("projects/other"))])
        };
        let staged = plan(&two, &staged_at(root.join("home.returning"))).unwrap();
        let (workspace, app) = (&staged.projects[0], &staged.projects[1]);
        assert_eq!(staged.archive, root.join("home/archive"));
        assert_eq!(staged.archive_at, root.join("home.returning/archive"));
        assert_eq!(workspace.repo, root.join("home"));
        assert_eq!(workspace.repo_at, root.join("home.returning"));
        assert!(workspace.waits_for_its_place() && !app.waits_for_its_place());
        for (project, before) in staged.projects.iter().zip(&named.projects) {
            assert_eq!(project.store, before.store);
            assert!(project
                .store_at
                .starts_with(root.join("home.returning/jj-stores")));
        }
        for stage in [root.join("home/inside"), root.join("elsewhere/home")] {
            let shown = stage.display().to_string();
            assert!(plan(&two, &staged_at(stage)).is_err(), "{shown}");
        }

        let bad = [
            PathBuf::from("relative/app"),
            root.join("home/app"),
            root.join("projects/app/nested"),
            root.join("projects/x/../other"),
            PathBuf::from(format!("{}/projects/other/", root.display())),
        ];
        for path in bad {
            let shown = path.display().to_string();
            assert!(
                plan(&two, &target(&[("/old/play/app", path)])).is_err(),
                "{shown}"
            );
        }
        assert!(plan(&two, &target(&[("/old/typo", root.join("projects/x"))])).is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&root, root.join("alias")).unwrap();
            let alias = root.join("alias/projects/other");
            let refused = plan(&two, &target(&[("/old/play/app", alias)])).unwrap_err();
            assert!(refused.contains("another spelling"), "{refused}");
        }
    }
}
