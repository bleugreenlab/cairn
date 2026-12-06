//! The data key in a private file: Linux's custody, and usable on any unix.
//!
//! What it protects against, stated plainly: another OS user (the file is
//! `0600` in a `0700` directory) and an off-machine copy of the Cairn home (the
//! file sits outside it). What it does not: any process running as this user,
//! an agent run included. Landlock cannot deny one file inside a readable
//! tree, so the operator credential floor does not cover it on Linux.

use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

use super::{KeyCustody, KeyRead};
use crate::seal::Dek;

pub struct KeyFileCustody {
    path: PathBuf,
}

impl KeyFileCustody {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    fn dir(&self) -> Result<&Path, String> {
        self.path
            .parent()
            .ok_or_else(|| format!("{} has no parent directory", self.path.display()))
    }
}

impl KeyCustody for KeyFileCustody {
    fn describe(&self) -> String {
        format!("the key file {}", self.path.display())
    }

    fn load(&self) -> KeyRead {
        let meta = match std::fs::symlink_metadata(&self.path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return KeyRead::Absent,
            Err(error) => return KeyRead::Unavailable(format!("it cannot be inspected: {error}")),
        };
        if !meta.file_type().is_file() {
            return KeyRead::Unavailable("it is not a regular file".into());
        }
        if let Err(reason) = self.dir().and_then(|dir| {
            let dir_meta = std::fs::symlink_metadata(dir)
                .map_err(|error| format!("its directory cannot be inspected: {error}"))?;
            private(&dir_meta, "its directory", 0o700)?;
            private(&meta, "it", 0o600)
        }) {
            return KeyRead::Unavailable(reason);
        }
        let text = match std::fs::read_to_string(&self.path) {
            Ok(text) => Zeroizing::new(text),
            Err(error) => return KeyRead::Unavailable(format!("it cannot be read: {error}")),
        };
        match Dek::from_text(&text) {
            Some(dek) => KeyRead::Present(dek),
            None => KeyRead::Unavailable("it does not hold a data key".into()),
        }
    }

    fn create(&self, dek: &Dek) -> Result<(), String> {
        let dir = self.dir()?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
        let dir_meta = std::fs::symlink_metadata(dir)
            .map_err(|error| format!("cannot inspect {}: {error}", dir.display()))?;
        private(&dir_meta, &dir.display().to_string(), 0o700)?;
        let mut staged = tempfile::Builder::new()
            .prefix(".secret-store-key.")
            .permissions(std::fs::Permissions::from_mode(0o600))
            .tempfile_in(dir)
            .map_err(|error| format!("cannot stage the key in {}: {error}", dir.display()))?;
        staged
            .write_all(dek.to_text().as_bytes())
            .and_then(|()| staged.as_file().sync_all())
            .map_err(|error| format!("cannot write the staged key: {error}"))?;
        // Never replace a key: one that appeared since `load` belongs to the
        // store it already sealed.
        staged
            .persist_noclobber(&self.path)
            .map_err(|error| format!("cannot place {}: {}", self.path.display(), error.error))?;
        if let Ok(dir) = std::fs::File::open(dir) {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    /// Beside the key, in its private directory, which every home of this
    /// mode resolves to.
    fn mint_lock(&self) -> Result<(PathBuf, String), String> {
        let dir = self.dir()?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
        Ok((dir.to_path_buf(), self.lock_scope()))
    }
}

impl KeyFileCustody {
    fn lock_scope(&self) -> String {
        self.path.file_name().map_or_else(
            || "secret-store-key".into(),
            |name| name.to_string_lossy().into_owned(),
        )
    }
}

/// Refuse a key file or directory another user owns or can reach.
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
