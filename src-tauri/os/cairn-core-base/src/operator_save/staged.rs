use super::*;

pub(super) fn stage_files(
    checkout: &Path,
    files: &BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
    let target = cairn_config::project_source::library_dir(checkout);
    std::fs::create_dir_all(&target)
        .map_err(|error| format!("stage the project settings save: {error}"))?;
    for (path, bytes) in files {
        let staged_file = target.join(path);
        if let Some(parent) = staged_file.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("stage the project settings save: {error}"))?;
        }
        std::fs::write(&staged_file, bytes)
            .map_err(|error| format!("stage the project settings save: {error}"))?;
    }
    Ok(())
}

pub(super) fn stage_settings_file(checkout: &Path, bytes: Option<&[u8]>) -> Result<(), String> {
    let path = cairn_config::project_source::live_config_path(checkout);
    match bytes {
        Some(bytes) => std::fs::write(path, bytes),
        None => match std::fs::remove_file(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => result,
        },
    }
    .map_err(|error| format!("stage the project settings save: {error}"))
}

impl Staged {
    pub(super) fn stage_settings(&mut self, settings: RecordedSettings) -> Result<(), String> {
        if let Some(existing) = &self.settings_revision {
            if existing != &settings.revision {
                return Err("Not saved: one save cannot edit Settings from two revisions.".into());
            }
            return Ok(());
        }
        stage_settings_file(self.dir.path(), settings.bytes.as_deref())?;
        match settings.bytes {
            Some(bytes) => self.before.insert(SETTINGS_FILE.into(), bytes),
            None => self.before.remove(SETTINGS_FILE),
        };
        self.settings_revision = Some(settings.revision);
        Ok(())
    }

    pub(super) fn recorded_files(
        &self,
        root: &Path,
        effects: &Effects,
    ) -> Result<(Vec<RepoFile>, Vec<RepoFile>), String> {
        let mut local = Vec::new();
        let mut versioned = Vec::new();
        for ((path, _), mut file) in effects.iter().zip(repo_paths(
            &self.project.checkout,
            root,
            effects,
            &self.before,
        )?) {
            if path == SETTINGS_FILE && self.authority.as_ref().is_some_and(|a| a.origin_authority)
            {
                if file.path != CONFIG_REL_PATH {
                    return Err("Not saved: recorded Settings require the registered checkout to be at the repository root.".into());
                }
                versioned.push(file);
                continue;
            }
            let path = Path::new(path);
            let source = &self
                .recorded
                .as_ref()
                .ok_or_else(|| {
                    format!(
                        "Not saved: {} was not staged as a library definition.",
                        file.path
                    )
                })?
                .source;
            if let Some(broken) = source.broken_at(path) {
                return Err(format!(
                    "Not saved: {}. Replace it with a regular file, or remove it, on a branch and land that. Nothing was changed.",
                    broken.error
                ));
            }
            let committed_package = path.ancestors().any(|part| {
                part.components().count() == 2 && source.committed_root.join(part).is_dir()
            });
            if source.ignored_files.contains(path) {
                local.push(file);
            } else if file.base.is_none()
                && !committed_package
                && git_ignores(root, &file.path)
                    .map_err(|why| format!("Not saved: {} {why}", file.path))?
            {
                checkout_fs::ensure_link_free(root, &file.path)
                    .map_err(|error| link_refusal(&self.project.project_key, error))?;
                match std::fs::symlink_metadata(root.join(&file.path)) {
                    Ok(_) => {
                        return Err(ignored_refusal(root, &self.project.project_key, &file.path))
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(format!("Not saved: could not check {}: {error}", file.path))
                    }
                }
                file.kind = FileKind::Ignored;
                local.push(file);
            } else {
                versioned.push(file);
            }
        }
        Ok((local, versioned))
    }

    pub(super) fn effects(&self) -> Result<Effects, String> {
        let root = cairn_config::project_source::library_dir(self.dir.path());
        let after = if root.is_dir() {
            files_under(&root)?
        } else {
            BTreeMap::new()
        };
        let mut effects: Vec<(String, Option<Vec<u8>>)> = self
            .before
            .keys()
            .filter(|path| !after.contains_key(*path))
            .map(|path| (path.clone(), None))
            .collect();
        effects.extend(
            after
                .into_iter()
                .filter(|(path, bytes)| self.before.get(path) != Some(bytes))
                .map(|(path, bytes)| (path, Some(bytes))),
        );
        effects.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(effects)
    }

    pub(super) fn stage_ignored(&mut self, path: &Path) -> Result<(), String> {
        let checkout = self.project.checkout.clone();
        let real_library = cairn_config::project_source::library_dir(&checkout);
        let staged_library = cairn_config::project_source::library_dir(self.dir.path());
        let Some(relative) = path
            .strip_prefix(&real_library)
            .or_else(|_| path.strip_prefix(&staged_library))
            .ok()
            .or_else(|| {
                self.recorded
                    .as_ref()
                    .and_then(|recorded| path.strip_prefix(&recorded.effective_root).ok())
            })
            .filter(|relative| {
                !relative.as_os_str().is_empty()
                    && relative
                        .components()
                        .all(|part| matches!(part, std::path::Component::Normal(_)))
            })
            .map(Path::to_path_buf)
        else {
            return Ok(());
        };
        let key = relative.to_string_lossy().replace('\\', "/");
        if self.authority.is_some() {
            if staged_library.join(&relative).is_dir() {
                self.packages.insert(key);
            }
            return Ok(());
        }
        let real = real_library.join(&relative);
        let Ok(meta) = std::fs::symlink_metadata(&real) else {
            return Ok(());
        };
        if meta.is_dir() {
            self.packages.insert(key.clone());
        }
        let inside = format!("{key}/");
        if self
            .before
            .keys()
            .any(|staged| *staged == key || staged.starts_with(&inside))
        {
            return Ok(());
        }
        if git_text(&checkout, &["rev-parse", "--show-toplevel"]).is_none() {
            return Ok(());
        }
        let shown = format!("{}/{key}", cairn_config::project_source::PROJECT_DIR);
        let project_key = self.project.project_key.clone();
        let refused = |why: String| format!("Not saved: {why} Nothing was changed.");
        checkout_fs::ensure_link_free(&checkout, &shown)
            .map_err(|error| link_refusal(&project_key, error))?;
        if !git_ignores(&checkout, &shown).map_err(|why| refused(format!("{shown} {why}")))? {
            return Ok(());
        }
        let mut files = Vec::new();
        if meta.is_file() {
            files.push((key.clone(), meta.len()));
        } else if meta.is_dir() {
            ignored_package_files(&real_library, &real, &mut files)
                .map_err(|error| refused(format!("Cairn could not read {shown} ({error}).")))?;
        } else {
            return Ok(());
        }
        let total: u64 = files.iter().map(|(_, len)| len).sum();
        if files.len() > IGNORED_READ_LIMIT_FILES || total > IGNORED_READ_LIMIT_BYTES {
            return Err(ignored_limit_refusal(&shown, &project_key));
        }
        for (file, _) in &files {
            let rel = format!("{}/{file}", cairn_config::project_source::PROJECT_DIR);
            let bytes = checkout_fs::read(&checkout, &rel)
                .map_err(|error| link_refusal(&project_key, error))?
                .ok_or_else(|| refused(format!("{rel} disappeared while Cairn read it.")))?;
            let target = staged_library.join(file);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|error| format!("stage the project settings save: {error}"))?;
            }
            std::fs::write(&target, &bytes)
                .map_err(|error| format!("stage the project settings save: {error}"))?;
            self.before.insert(file.clone(), bytes);
        }
        Ok(())
    }

    pub(super) fn packages_left_behind<'a>(
        &self,
        root: &Path,
        changed: impl Iterator<Item = &'a String>,
    ) -> Vec<String> {
        let changed: BTreeSet<&Path> = changed.map(Path::new).collect();
        let Ok(prefix) = repo_checkout_prefix(&self.project.checkout, root) else {
            return Vec::new();
        };
        let project_dir = cairn_config::project_source::PROJECT_DIR;
        let staged = cairn_config::project_source::library_dir(self.dir.path());
        self.packages
            .iter()
            .filter(|package| !staged.join(package).exists())
            .filter_map(|package| {
                let shown = format!("{project_dir}/{package}");
                let relative = prefix.join(&shown);
                if !changed.iter().any(|path| path.starts_with(&relative)) {
                    return None;
                }
                checkout_fs::ensure_link_free(&self.project.checkout, &shown).ok()?;
                let library = cairn_config::project_source::library_dir(&self.project.checkout);
                if self.before.keys().any(|path| {
                    Path::new(path).starts_with(package)
                        && !matches!(
                            std::fs::symlink_metadata(library.join(path)),
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound
                        )
                }) {
                    return None;
                }
                holds_files(&self.project.checkout.join(&shown)).then_some(shown)
            })
            .collect()
    }
}

pub(super) fn holds_files(folder: &Path) -> bool {
    let mut folders = vec![folder.to_path_buf()];
    while let Some(folder) = folders.pop() {
        let Ok(entries) = std::fs::read_dir(folder) else {
            continue;
        };
        for entry in entries.flatten() {
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => folders.push(entry.path()),
                Ok(_) => return true,
                Err(_) => {}
            }
        }
    }
    false
}

pub const IGNORED_READ_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

pub const IGNORED_READ_LIMIT_FILES: usize = 200;

pub(super) const UNREAD_FOLDERS: &[&str] = &["node_modules", ".git", ".venv", "__pycache__"];

pub fn stage_ignored(path: &Path) -> Result<(), String> {
    let Some(save) = current() else {
        return Ok(());
    };
    let mut guard = save.lock();
    match guard.as_mut() {
        Some(staged) => staged.stage_ignored(path),
        None => Ok(()),
    }
}

pub(super) fn ignored_limit_refusal(shown: &str, project_key: &str) -> String {
    format!(
        "Not saved: git ignores {shown} in {project_key}, and changing it from Settings would mean reading more than {} MB or {IGNORED_READ_LIMIT_FILES} files from it, the most one save reads from files git does not version. Edit it directly. Nothing was changed.",
        IGNORED_READ_LIMIT_BYTES / (1024 * 1024)
    )
}

pub(super) fn ignored_package_files(
    library: &Path,
    dir: &Path,
    files: &mut Vec<(String, u64)>,
) -> std::io::Result<()> {
    let mut pending = vec![dir.to_path_buf()];
    let mut total = 0u64;
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                let name = entry.file_name();
                if !UNREAD_FOLDERS.iter().any(|unread| name == *unread) {
                    pending.push(entry.path());
                }
            } else if kind.is_file() {
                let len = entry.metadata()?.len();
                let path = entry.path();
                let relative = path
                    .strip_prefix(library)
                    .map_err(|_| std::io::Error::other("a file outside the project's .cairn"))?
                    .to_string_lossy()
                    .replace('\\', "/");
                total = total.saturating_add(len);
                files.push((relative, len));
                if files.len() > IGNORED_READ_LIMIT_FILES || total > IGNORED_READ_LIMIT_BYTES {
                    return Ok(());
                }
            }
        }
    }
    files.sort();
    Ok(())
}

pub(super) fn prune_emptied_folders(root: &Path, files: &[RepoFile], done: &[String]) {
    for file in files
        .iter()
        .filter(|file| file.bytes.is_none() && done.contains(&file.path))
    {
        checkout_fs::prune_empty_folders(
            root,
            &file.path,
            cairn_config::project_source::PROJECT_DIR,
        );
    }
}

pub(super) fn checkout_files(
    checkout: &Path,
    project_key: &str,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let library = cairn_config::project_source::library_dir(checkout);
    if !library.is_dir() {
        return Ok(BTreeMap::new());
    }
    if git_text(checkout, &["rev-parse", "--show-toplevel"]).is_none() {
        return files_under(&library);
    }
    let listed = git_in(
        checkout,
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            cairn_config::project_source::PROJECT_DIR,
        ],
    )?;
    if !listed.status.success() {
        return Err(format!(
            "Not saved: Cairn could not list the files under {} ({}).",
            library.display(),
            String::from_utf8_lossy(&listed.stderr).trim()
        ));
    }
    let prefix = format!("{}/", cairn_config::project_source::PROJECT_DIR);
    let mut files = BTreeMap::new();
    for listed in listed.stdout.split(|byte| *byte == 0) {
        let path = String::from_utf8_lossy(listed);
        let Some(relative) = path.strip_prefix(&prefix) else {
            continue;
        };
        let full = checkout.join(path.as_ref());
        if !std::fs::symlink_metadata(&full).is_ok_and(|meta| meta.is_file()) {
            continue;
        }
        let Some(bytes) =
            checkout_fs::read(checkout, &path).map_err(|error| link_refusal(project_key, error))?
        else {
            continue;
        };
        files.insert(relative.to_string(), bytes);
    }
    let config = cairn_config::project_source::live_config_path(checkout);
    if let Ok(relative) = config.strip_prefix(&library) {
        let relative = relative.to_string_lossy().replace('\\', "/");
        let shown = format!("{prefix}{relative}");
        if let std::collections::btree_map::Entry::Vacant(slot) = files.entry(relative) {
            if let Some(bytes) = checkout_fs::read(checkout, &shown)
                .map_err(|error| link_refusal(project_key, error))?
            {
                slot.insert(bytes);
            }
        }
    }
    Ok(files)
}

pub(super) fn files_under(root: &Path) -> Result<BTreeMap<String, Vec<u8>>, String> {
    fn visit(root: &Path, dir: &Path, files: &mut BTreeMap<String, Vec<u8>>) -> Result<(), String> {
        let entries =
            std::fs::read_dir(dir).map_err(|error| format!("read {}: {error}", dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| error.to_string())?;
            let kind = entry.file_type().map_err(|error| error.to_string())?;
            let path = entry.path();
            if kind.is_dir() {
                visit(root, &path, files)?;
            } else if kind.is_file() {
                let relative = path
                    .strip_prefix(root)
                    .map_err(|error| error.to_string())?
                    .to_string_lossy()
                    .replace('\\', "/");
                let bytes = std::fs::read(&path)
                    .map_err(|error| format!("read {}: {error}", path.display()))?;
                files.insert(relative, bytes);
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files)?;
    Ok(files)
}
