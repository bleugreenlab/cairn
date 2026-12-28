use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use cairn_config::library::{
    BrokenDefinition, LibraryKind, LibraryKindLayout as _, RecordedProjectLibrary,
};
use cairn_core_base::jj::{
    self, ObjectReader, Subtree, SubtreeFile, UnsupportedEntry, UnsupportedKind,
};
use sha2::{Digest, Sha256};

use crate::config::project_source_context::ProjectSourceContext;
use crate::config::{checkout_fs, project_source};

pub(crate) mod retention;

const EXPORT_VERSION: &str = "v2";
const BROKEN_FILE: &str = "broken.json";

pub(super) fn views_root(config_dir: &Path) -> PathBuf {
    config_dir.join("project-library-views")
}

pub(super) fn store(
    config_dir: &Path,
    ctx: &ProjectSourceContext,
) -> Result<Option<PathBuf>, String> {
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
    Ok(Some(store))
}

pub(super) fn load(
    config_dir: &Path,
    ctx: &ProjectSourceContext,
) -> Result<Option<(RecordedProjectLibrary, PathBuf)>, String> {
    store(config_dir, ctx)?
        .map(|store| {
            load_from(
                config_dir,
                &ctx.checkout,
                store,
                ctx.effective_default_branch(),
            )
        })
        .transpose()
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
    let committed_root = views.join(format!("tree-{EXPORT_VERSION}-{tree_key}"));
    publish(&views, &committed_root, |staged| {
        if let Some(tree) = tree.as_deref() {
            let subtree = objects
                .read_supported_subtree(tree, |name| LibraryKind::from_dir(name).is_some())?;
            #[cfg(any(test, feature = "test-utils"))]
            count(&views, |stats| {
                stats.committed_exports += 1;
                stats.committed_files_written += subtree.files.len();
            });
            let broken = export(staged, subtree)?;
            if !broken.is_empty() {
                let json = serde_json::to_vec(&broken).map_err(|e| e.to_string())?;
                fs::write(staged.join(BROKEN_FILE), json).map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    })?;
    let broken = broken_definitions(&committed_root)?;

    let local = ignored_files(checkout, &committed_root, &broken)?;
    let ignored_files = local.iter().map(|file| PathBuf::from(&file.path)).collect();
    let effective = if local.is_empty() {
        committed_root.clone()
    } else {
        let mut key = Sha256::new();
        key.update(EXPORT_VERSION.as_bytes());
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
                write_file(staged, file).map_err(|error| publish_error(file, error))?;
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
            broken,
        },
        effective,
    ))
}

#[derive(Default)]
struct CommittedEntry {
    files: Vec<SubtreeFile>,
    unsupported: Vec<UnsupportedEntry>,
}

type CommittedEntries = BTreeMap<(LibraryKind, String), CommittedEntry>;

fn entry_key(path: &str) -> Option<(LibraryKind, String)> {
    let (dir, rest) = path.split_once('/')?;
    let entry = rest.split('/').next()?;
    Some((LibraryKind::from_dir(dir)?, entry.to_owned()))
}

fn definition_name(entries: &CommittedEntries, kind: LibraryKind, entry: &str) -> Option<String> {
    let committed = entries.get(&(kind, entry.to_owned()))?;
    let root = format!("{}/{entry}", kind.dir());
    let mut paths = committed.files.iter().map(|file| file.path.as_str()).chain(
        committed
            .unsupported
            .iter()
            .map(|entry| entry.path.as_str()),
    );
    let is_directory = paths.clone().any(|path| path.len() > root.len());
    if is_directory {
        let primary = format!("{root}/{}", kind.package_file()?);
        return paths.any(|path| path == primary).then(|| entry.to_owned());
    }
    match kind.file_definition_name(entry) {
        Some(name) if definition_name(entries, kind, name).is_some() => None,
        Some(name) => Some(name.to_owned()),
        None => (kind.package_file().is_some() && !committed.unsupported.is_empty())
            .then(|| entry.to_owned()),
    }
}

fn export(staged: &Path, subtree: Subtree) -> Result<Vec<BrokenDefinition>, String> {
    let mut broken = Vec::new();
    let mut entries = CommittedEntries::new();
    for file in subtree.files {
        if let Some(key) = entry_key(&file.path) {
            entries.entry(key).or_default().files.push(file);
        }
    }
    for entry in subtree.unsupported {
        if let Some(key) = entry_key(&entry.path) {
            entries.entry(key).or_default().unsupported.push(entry);
        } else if let Some(kind) = LibraryKind::from_dir(&entry.path) {
            broken.push(BrokenDefinition {
                kind,
                name: None,
                error: unsupported_reason(&entry),
                path: entry.path,
            });
        }
    }
    for ((kind, entry), committed) in &entries {
        let name = definition_name(&entries, *kind, entry);
        let unsupported = committed.unsupported.iter().min_by_key(|entry| &entry.path);
        let problem = match (&name, unsupported) {
            (Some(_), Some(entry)) => Some((entry.path.clone(), unsupported_reason(entry))),
            _ => write_entry(staged, &format!("{}/{entry}", kind.dir()), &committed.files)?.map(
                |path| {
                    let error = format!(
                        "`{}` differs only in letter case from another committed entry, and not every file system can hold both",
                        project_source::tree_rel(&path)
                    );
                    (path, error)
                },
            ),
        };
        if let (Some(name), Some((path, error))) = (name, problem) {
            broken.push(BrokenDefinition {
                kind: *kind,
                name: Some(name),
                path,
                error,
            });
        }
    }
    Ok(broken)
}

fn unsupported_reason(entry: &UnsupportedEntry) -> String {
    let path = project_source::tree_rel(&entry.path);
    match entry.kind {
        UnsupportedKind::Link => {
            format!("`{path}` is a symbolic link, which Cairn does not follow in a project library")
        }
        UnsupportedKind::Submodule => {
            format!("`{path}` is a Git submodule, which a project library cannot contain")
        }
        UnsupportedKind::Name => {
            format!(
                "`{path}` has a name that is not valid on every operating system Cairn supports"
            )
        }
    }
}

fn write_entry(staged: &Path, root: &str, files: &[SubtreeFile]) -> Result<Option<String>, String> {
    let target = staged.join(root);
    if fs::symlink_metadata(&target).is_ok() {
        return Ok(Some(root.to_owned()));
    }
    if let Some(alias) = case_alias(files) {
        return Ok(Some(alias.to_owned()));
    }
    for file in files {
        match write_file(staged, file) {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::NotADirectory
                ) =>
            {
                fs::remove_dir_all(&target).map_err(|e| e.to_string())?;
                return Ok(Some(file.path.clone()));
            }
            Err(error) => return Err(publish_error(file, error)),
        }
    }
    Ok(None)
}

fn case_alias(files: &[SubtreeFile]) -> Option<&str> {
    let mut spellings = BTreeMap::new();
    files.iter().find_map(|file| {
        let path = file.path.as_str();
        path.match_indices('/')
            .map(|(end, _)| &path[..end])
            .chain([path])
            .find(|part| *spellings.entry(part.to_lowercase()).or_insert(*part) != *part)
    })
}

fn broken_definitions(committed_root: &Path) -> Result<Vec<BrokenDefinition>, String> {
    match fs::read(committed_root.join(BROKEN_FILE)) {
        Ok(json) => serde_json::from_slice(&json).map_err(|e| e.to_string()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error.to_string()),
    }
}

fn publish_error(file: &SubtreeFile, error: io::Error) -> String {
    format!("Cannot publish library file {}: {error}", file.path)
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

fn write_file(root: &Path, file: &SubtreeFile) -> io::Result<()> {
    let path = root.join(&file.path);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?
        .write_all(&file.data)?;
    #[cfg(unix)]
    if file.executable {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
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

fn ignored_files(
    checkout: &Path,
    committed: &Path,
    broken: &[BrokenDefinition],
) -> Result<Vec<SubtreeFile>, String> {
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
        let broken = broken.iter().filter(|broken| broken.kind == kind);
        if local_entries.is_empty() || broken.clone().any(|broken| broken.name.is_none()) {
            continue;
        }
        let sealed_names: BTreeSet<_> = entries(&committed.join(name))?
            .into_iter()
            .map(|entry| entry.file_name().to_string_lossy().to_ascii_lowercase())
            .collect();
        let primary = kind.package_file();
        for entry in local_entries {
            let relative = Path::new(name).join(entry.file_name());
            if sealed_names.contains(&entry.file_name().to_string_lossy().to_ascii_lowercase())
                || broken.clone().any(|broken| broken.defines(&relative))
            {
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

#[cfg(test)]
mod export_tests {
    use super::*;

    fn export_files(paths: &[&str]) -> (tempfile::TempDir, Vec<BrokenDefinition>) {
        let staged = tempfile::tempdir().unwrap();
        let files = paths
            .iter()
            .map(|path| SubtreeFile {
                path: (*path).to_owned(),
                data: b"content".to_vec(),
                executable: false,
            })
            .collect();
        let broken = export(
            staged.path(),
            Subtree {
                files,
                unsupported: Vec::new(),
            },
        )
        .unwrap();
        (staged, broken)
    }

    #[test]
    fn case_aliases_inside_a_package_break_it_on_every_file_system() {
        for (first, second, alias) in [
            ("references/A.md", "References/B.md", "References"),
            ("references/a.md", "references/A.md", "references/A.md"),
        ] {
            let (staged, broken) = export_files(&[
                "skills/aliased/SKILL.md",
                &format!("skills/aliased/{first}"),
                &format!("skills/aliased/{second}"),
                "skills/healthy/SKILL.md",
                "skills/healthy/references/A.md",
                "skills/healthy/references/B.md",
            ]);
            assert_eq!(broken.len(), 1, "{broken:?}");
            assert_eq!(broken[0].name.as_deref(), Some("aliased"));
            assert_eq!(broken[0].path, format!("skills/aliased/{alias}"));
            assert!(!staged.path().join("skills/aliased").exists());
            assert!(staged
                .path()
                .join("skills/healthy/references/B.md")
                .is_file());
        }
    }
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
