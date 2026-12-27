use std::collections::BTreeSet;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use cairn_config::library::{LibraryKind, RecordedProjectLibrary};
use cairn_core_base::jj::{self, ObjectReader, SubtreeFile};
use sha2::{Digest, Sha256};

use crate::config::project_source_context::ProjectSourceContext;
use crate::config::{checkout_fs, project_source};

pub(crate) mod retention;

pub(super) fn views_root(config_dir: &Path) -> PathBuf {
    config_dir.join("project-library-views")
}

pub(super) fn load(
    config_dir: &Path,
    ctx: &ProjectSourceContext,
) -> Result<Option<(RecordedProjectLibrary, PathBuf)>, String> {
    let store = jj::project_store_dir(config_dir, &ctx.checkout);
    if !jj::is_jj_dir(&store) {
        let has_git_checkout = ctx
            .checkout
            .join(".git")
            .try_exists()
            .map_err(|e| e.to_string())?;
        if has_git_checkout && jj::checkout_has_origin(&ctx.checkout)? {
            return Err("Cairn has not recorded a default branch for this checkout".into());
        }
        return Ok(None);
    }

    load_from(
        config_dir,
        &ctx.checkout,
        store,
        ctx.effective_default_branch(),
    )
    .map(Some)
}

pub(super) fn load_from(
    config_dir: &Path,
    checkout: &Path,
    store: PathBuf,
    branch: String,
) -> Result<(RecordedProjectLibrary, PathBuf), String> {
    let base = jj::recorded_default_base(&store, &branch)?;
    let objects = ObjectReader::open(&store)?;
    let tree = objects.commit_subtree_id(&base.commit, project_source::PROJECT_DIR)?;
    #[cfg(any(test, feature = "test-utils"))]
    count(&views_root(config_dir), |stats| stats.subtree_lookups += 1);
    let views = views_root(config_dir);
    let lease = retention::acquire(config_dir)?;
    let tree_key = tree.as_deref().unwrap_or("empty");
    let committed_root = views.join(format!("tree-{tree_key}"));
    publish(&views, &committed_root, |staged| {
        if let Some(tree) = tree.as_deref() {
            let files = objects.read_subtree_files(tree)?;
            #[cfg(any(test, feature = "test-utils"))]
            count(&views, |stats| {
                stats.committed_exports += 1;
                stats.committed_files_written += files.len();
            });
            for file in files {
                write_file(staged, &file)?;
            }
        }
        Ok(())
    })?;

    let local = ignored_files(checkout, &committed_root)?;
    let ignored_files = local.iter().map(|file| PathBuf::from(&file.path)).collect();
    let effective = if local.is_empty() {
        committed_root.clone()
    } else {
        let mut key = Sha256::new();
        key.update(tree_key.as_bytes());
        for file in &local {
            key.update(file.path.len().to_le_bytes());
            key.update(file.path.as_bytes());
            key.update([u8::from(file.executable)]);
            key.update(file.data.len().to_le_bytes());
            key.update(&file.data);
        }
        let overlay = views.join(format!("overlay-{:x}", key.finalize()));
        publish(&views, &overlay, |staged| {
            #[cfg(any(test, feature = "test-utils"))]
            count(&views, |stats| stats.overlay_exports += 1);
            copy_tree(&committed_root, staged)?;
            for file in &local {
                write_file(staged, file)?;
            }
            Ok(())
        })?;
        overlay
    };

    Ok((
        RecordedProjectLibrary {
            lease: Some(lease),
            branch,
            commit: base.commit,
            store,
            origin_authority: base.origin_authority,
            committed_root,
            ignored_files,
        },
        effective,
    ))
}

fn publish(
    views: &Path,
    root: &Path,
    populate: impl FnOnce(&Path) -> Result<(), String>,
) -> Result<(), String> {
    if real_dir(root)? {
        return Ok(());
    }
    fs::create_dir_all(views).map_err(|e| e.to_string())?;
    if !real_dir(views)? {
        return Err(format!("missing library view root {}", views.display()));
    }
    let staged = tempfile::Builder::new()
        .prefix("preparing-")
        .tempdir_in(views)
        .map_err(|e| e.to_string())?;
    populate(staged.path())?;
    match fs::rename(staged.path(), root) {
        Ok(()) => Ok(()),
        Err(_) if real_dir(root)? => Ok(()),
        Err(e) => Err(e.to_string()),
    }
}

fn real_dir(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => Ok(true),
        Ok(_) => Err(format!("{} is not a library directory", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.to_string()),
    }
}

fn write_file(root: &Path, file: &SubtreeFile) -> Result<(), String> {
    let path = root.join(&file.path);
    fs::create_dir_all(path.parent().ok_or("missing library file parent")?)
        .map_err(|e| e.to_string())?;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .and_then(|mut output| output.write_all(&file.data))
        .map_err(|error| format!("Cannot publish library file {}: {error}", path.display()))?;
    #[cfg(unix)]
    if file.executable {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn copy_tree(from: &Path, to: &Path) -> Result<(), String> {
    fs::create_dir_all(to).map_err(|e| e.to_string())?;
    for entry in fs::read_dir(from).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        let destination = to.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &destination)?;
        } else if kind.is_file() {
            fs::copy(entry.path(), destination).map_err(|e| e.to_string())?;
        } else {
            return Err(format!(
                "unsupported library file {}",
                entry.path().display()
            ));
        }
    }
    Ok(())
}

fn directory_present(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

fn entries(path: &Path) -> Result<Vec<fs::DirEntry>, String> {
    if !directory_present(path)? {
        return Ok(Vec::new());
    }
    fs::read_dir(path)
        .and_then(Iterator::collect)
        .map_err(|e| e.to_string())
}

fn walk_package(checkout: &Path, relative: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    for entry in entries(&checkout.join(relative))? {
        let entry_type = entry.file_type().map_err(|e| e.to_string())?;
        let path = relative.join(entry.file_name());
        if entry_type.is_dir() {
            if !matches!(
                entry.file_name().to_str(),
                Some(".git" | ".venv" | "__pycache__" | "node_modules")
            ) {
                walk_package(checkout, &path, out)?;
            }
        } else if entry_type.is_file() {
            out.push(path);
        }
    }
    Ok(())
}

fn ignored_files(checkout: &Path, committed: &Path) -> Result<Vec<SubtreeFile>, String> {
    let local = Path::new(project_source::PROJECT_DIR);
    if !directory_present(&checkout.join(local))? {
        return Ok(Vec::new());
    }
    let mut candidates = Vec::new();
    let mut packages = Vec::new();
    for kind in LibraryKind::ALL {
        let name = kind.dir();
        let local_kind = local.join(name);
        let local_entries = entries(&checkout.join(&local_kind))?;
        if local_entries.is_empty() {
            continue;
        }
        let sealed_names: BTreeSet<_> = entries(&committed.join(name))?
            .into_iter()
            .map(|entry| entry.file_name().to_string_lossy().to_ascii_lowercase())
            .collect();
        let primary = match kind {
            LibraryKind::Skill => Some("SKILL.md"),
            LibraryKind::Workflow => Some("workflow.yaml"),
            _ => None,
        };
        for entry in local_entries {
            if sealed_names.contains(&entry.file_name().to_string_lossy().to_ascii_lowercase()) {
                continue;
            }
            let ty = entry.file_type().map_err(|e| e.to_string())?;
            let relative = local_kind.join(entry.file_name());
            if let Some(primary) = primary {
                if ty.is_dir()
                    && checkout
                        .join(relative.join(primary))
                        .symlink_metadata()
                        .is_ok_and(|meta| meta.is_file())
                {
                    packages.push((relative.join(primary), relative));
                }
            } else if ty.is_file() {
                candidates.push(relative);
            }
        }
    }
    if !packages.is_empty() {
        let eligible = cairn_vcs::init::ignored_untracked_paths(
            checkout,
            packages
                .iter()
                .map(|(primary, _)| (primary.as_path(), false)),
        )?
        .into_iter()
        .collect::<BTreeSet<_>>();
        for (primary, package) in &packages {
            if eligible.contains(primary.as_path()) {
                walk_package(checkout, package, &mut candidates)?;
            }
        }
    }
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    candidates.sort();
    cairn_vcs::init::ignored_untracked_paths(
        checkout,
        candidates.iter().map(|path| (path.as_path(), false)),
    )?
    .into_iter()
    .map(|path| {
        let metadata = fs::symlink_metadata(checkout.join(path)).map_err(|e| e.to_string())?;
        #[cfg(unix)]
        let executable = {
            use std::os::unix::fs::PermissionsExt as _;
            metadata.permissions().mode() & 0o111 != 0
        };
        #[cfg(not(unix))]
        let executable = false;
        if !metadata.is_file() {
            return Err(format!(
                "{} changed while reading the local library",
                path.display()
            ));
        }
        let path_str = path.to_str().ok_or("non-UTF-8 local library path")?;
        let path_str = path_str.replace(std::path::MAIN_SEPARATOR, "/");
        let data = checkout_fs::read(checkout, &path_str)
            .map_err(|e| format!("read ignored library file {}: {e:?}", path.display()))?
            .ok_or_else(|| {
                format!(
                    "{} disappeared while reading the local library",
                    path.display()
                )
            })?;
        let relative = path.strip_prefix(local).map_err(|e| e.to_string())?;
        let relative = relative.to_str().ok_or("non-UTF-8 local library path")?;
        Ok(SubtreeFile {
            path: relative.replace(std::path::MAIN_SEPARATOR, "/"),
            data,
            executable,
        })
    })
    .collect()
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LibraryViewStats {
    pub subtree_lookups: usize,
    pub committed_exports: usize,
    pub committed_files_written: usize,
    pub overlay_exports: usize,
}

#[cfg(any(test, feature = "test-utils"))]
static VIEW_STATS: std::sync::Mutex<std::collections::BTreeMap<PathBuf, LibraryViewStats>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-utils"))]
fn count(views: &Path, update: impl FnOnce(&mut LibraryViewStats)) {
    update(
        VIEW_STATS
            .lock()
            .unwrap()
            .entry(views.to_owned())
            .or_default(),
    );
}

#[cfg(any(test, feature = "test-utils"))]
pub fn take_view_stats(config_dir: &Path) -> LibraryViewStats {
    VIEW_STATS
        .lock()
        .unwrap()
        .remove(&views_root(config_dir))
        .unwrap_or_default()
}
