use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

pub(crate) struct PrivateFile {
    path: PathBuf,
}

impl PrivateFile {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    // WHY: the dev and prod keys share a directory but not a lock, so a staged file must name the
    // key it belongs to or one environment's sweep deletes the other's live write.
    fn staged_prefix(&self) -> Option<String> {
        let name = self.path.file_name()?.to_string_lossy();
        Some(cairn_common::private_file::staged_prefix(&name))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn dir(&self) -> Result<&Path, String> {
        self.path
            .parent()
            .ok_or_else(|| format!("{} has no parent directory", self.path.display()))
    }

    pub fn ensure_dir(&self) -> Result<&Path, String> {
        let dir = self.dir()?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
        Ok(dir)
    }

    pub fn read(&self) -> Result<Option<Zeroizing<String>>, String> {
        let meta = match std::fs::symlink_metadata(&self.path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("it cannot be inspected: {error}")),
        };
        if !meta.file_type().is_file() {
            return Err("it is not a regular file".into());
        }
        let dir_meta = std::fs::symlink_metadata(self.dir()?)
            .map_err(|error| format!("its directory cannot be inspected: {error}"))?;
        private(&dir_meta, "its directory", 0o700)?;
        private(&meta, "it", 0o600)?;
        std::fs::read_to_string(&self.path)
            .map(|text| Some(Zeroizing::new(text)))
            .map_err(|error| format!("it cannot be read: {error}"))
    }

    pub fn create(&self, text: &str) -> Result<(), String> {
        let prefix = self
            .staged_prefix()
            .ok_or_else(|| format!("{} does not name a file", self.path.display()))?;
        let dir = self.ensure_dir()?;
        let dir_meta = std::fs::symlink_metadata(dir)
            .map_err(|error| format!("cannot inspect {}: {error}", dir.display()))?;
        private(&dir_meta, &dir.display().to_string(), 0o700)?;
        let mut staged = tempfile::Builder::new()
            .prefix(&prefix)
            .permissions(std::fs::Permissions::from_mode(0o600))
            .tempfile_in(dir)
            .map_err(|error| format!("cannot stage the key in {}: {error}", dir.display()))?;
        staged
            .write_all(text.as_bytes())
            .and_then(|()| staged.as_file().sync_all())
            .map_err(|error| format!("cannot write the staged key: {error}"))?;
        staged
            .persist_noclobber(&self.path)
            .map_err(|error| format!("cannot place {}: {}", self.path.display(), error.error))?;
        if let Ok(dir) = std::fs::File::open(dir) {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    pub fn remove(&self) -> Result<(), String> {
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(format!("cannot remove {}: {error}", self.path.display())),
        }
        let dir = self.dir()?;
        std::fs::File::open(dir)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| format!("cannot settle {}: {error}", dir.display()))
    }

    pub fn leftovers(&self) -> Vec<PathBuf> {
        let Some(prefix) = self.staged_prefix() else {
            return Vec::new();
        };
        let Some(entries) = self.dir().ok().and_then(|dir| std::fs::read_dir(dir).ok()) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
            .map(|entry| entry.path())
            .collect()
    }
}

fn private(meta: &std::fs::Metadata, what: &str, mode: u32) -> Result<(), String> {
    // SAFETY: geteuid has no preconditions and cannot fail.
    let me = unsafe { libc::geteuid() };
    if meta.uid() != me {
        return Err(format!("{what} is owned by another user"));
    }
    let actual = meta.mode() & 0o777;
    if actual & 0o077 != 0 {
        return Err(format!(
            "{what} has mode {actual:o}; it must be {mode:o} so no other user can reach the key"
        ));
    }
    Ok(())
}
