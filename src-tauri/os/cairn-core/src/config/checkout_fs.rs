//! Files in the operator's checkout, reached without following a link.
//!
//! An operator save writes into a checkout whose contents whoever wrote the
//! repository chose: a symlink at `.cairn` or `.cairn/agents` (tracked, or
//! made by hand) would otherwise send a save's write wherever it points. So
//! every path here is descended from a root folder one component at a time
//! without following any link, and a link at any component is refused. The
//! comparison, write, removal and pruning then happen relative to the folder
//! handle reached that way, so a folder swapped for a link after the check
//! cannot redirect them.
//!
//! On Unix that is `openat` with `O_NOFOLLOW` and its siblings, through
//! `rustix`. Elsewhere each component is checked and the path then used: a
//! link already in place is refused, but the window between the check and the
//! use stays open.

use std::path::Path;

/// The name every temporary file a save writes beside its target begins with,
/// so one a crash left behind can be recognised and removed.
pub const TEMPORARY_PREFIX: &str = ".cairn-save-";

/// Why a path in the checkout could not be reached or changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathError {
    /// The component at this `/`-separated path (from the root) is a link.
    Link(String),
    /// Anything else, as one phrase.
    Io(String),
}

/// What one step below a folder came to.
enum Fail {
    Absent,
    Link,
    Io(String),
}

/// An open folder in the checkout, reached from the root without following a
/// link.
pub struct Folder {
    imp: imp::Folder,
    /// `/`-separated path from the root; empty for the root itself.
    shown: String,
}

impl Folder {
    /// The root of a descent. The root itself may be reached through a link:
    /// it is the checkout the project was registered at, not repository
    /// content.
    fn open_root(root: &Path) -> Result<Folder, PathError> {
        Ok(Folder {
            imp: imp::Folder::open_root(root).map_err(PathError::Io)?,
            shown: String::new(),
        })
    }

    fn below(&self, name: &str) -> String {
        if self.shown.is_empty() {
            name.to_string()
        } else {
            format!("{}/{name}", self.shown)
        }
    }

    fn error(&self, name: &str, fail: Fail) -> PathError {
        match fail {
            Fail::Link => PathError::Link(self.below(name)),
            Fail::Io(why) => PathError::Io(format!("{}: {why}", self.below(name))),
            Fail::Absent => PathError::Io(format!("{} does not exist", self.below(name))),
        }
    }

    /// The folder `name` inside this one, created when absent and `create`;
    /// `None` when absent otherwise.
    fn child(&self, name: &str, create: bool) -> Result<Option<Folder>, PathError> {
        match self.imp.child(name, create) {
            Ok(imp) => Ok(Some(Folder {
                imp,
                shown: self.below(name),
            })),
            Err(Fail::Absent) => Ok(None),
            Err(fail) => Err(self.error(name, fail)),
        }
    }

    /// Whether `name` in this folder is a link.
    fn is_link(&self, name: &str) -> bool {
        self.imp.is_link(name)
    }

    /// The bytes of the file `name`, or `None` when it is absent.
    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, PathError> {
        match self.imp.read(name) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(Fail::Absent) => Ok(None),
            Err(fail) => Err(self.error(name, fail)),
        }
    }

    /// Replace the file `name` with `bytes` in one rename (the old file or
    /// the new one, never neither), keeping the permissions of the file it
    /// replaces, or ordinary ones. A link at `name` is replaced, not followed.
    pub fn replace(&self, name: &str, bytes: &[u8]) -> Result<(), PathError> {
        self.imp
            .replace(name, bytes)
            .map_err(|fail| self.error(name, fail))
    }

    /// Remove the file `name`; already absent is fine.
    pub fn remove(&self, name: &str) -> Result<(), PathError> {
        match self.imp.remove(name) {
            Ok(()) | Err(Fail::Absent) => Ok(()),
            Err(fail) => Err(self.error(name, fail)),
        }
    }

    /// Remove the folder `name` if it is empty (never a link); whether it was.
    fn remove_empty_folder(&self, name: &str) -> bool {
        self.imp.remove_empty_folder(name)
    }
}

/// The components of `rel`, refusing anything but plain names.
fn split(rel: &str) -> Result<Vec<&str>, PathError> {
    let parts: Vec<&str> = rel.split('/').filter(|part| !part.is_empty()).collect();
    if parts.is_empty() || parts.iter().any(|part| *part == "." || *part == "..") {
        return Err(PathError::Io(format!("{rel} is not a plain path")));
    }
    Ok(parts)
}

/// The open folders from `root` down to the one holding `rel` (a
/// `/`-separated path under `root`), root first, and `rel`'s last name. Each
/// missing folder is created when `create`; otherwise `None` when one is
/// missing.
fn chain(root: &Path, rel: &str, create: bool) -> Result<Option<(Vec<Folder>, String)>, PathError> {
    let parts = split(rel)?;
    let Some((name, folders)) = parts.split_last() else {
        return Err(PathError::Io(format!("{rel} is not a plain path")));
    };
    let mut chain = vec![Folder::open_root(root)?];
    for part in folders {
        let Some(last) = chain.last() else {
            break;
        };
        match last.child(part, create)? {
            Some(next) => chain.push(next),
            None => return Ok(None),
        }
    }
    Ok(Some((chain, (*name).to_string())))
}

/// The open folder holding `rel` and `rel`'s last name; see [`chain`].
pub fn parent_of(
    root: &Path,
    rel: &str,
    create: bool,
) -> Result<Option<(Folder, String)>, PathError> {
    Ok(chain(root, rel, create)?
        .and_then(|(mut chain, name)| chain.pop().map(|folder| (folder, name))))
}

/// Refuse `rel` when any component of it that exists, its last included, is a
/// link.
pub fn ensure_link_free(root: &Path, rel: &str) -> Result<(), PathError> {
    let Some((folder, name)) = parent_of(root, rel, false)? else {
        return Ok(());
    };
    if folder.is_link(&name) {
        return Err(PathError::Link(folder.below(&name)));
    }
    Ok(())
}

/// The bytes of the file `rel`, or `None` when it (or a folder on its way) is
/// absent. A link at any component is refused.
pub fn read(root: &Path, rel: &str) -> Result<Option<Vec<u8>>, PathError> {
    match parent_of(root, rel, false)? {
        Some((folder, name)) => folder.read(&name),
        None => Ok(None),
    }
}

/// After the file `rel` was removed, remove the folders that left empty, from
/// its own upwards, stopping below `stop`: no folder at or above the one named
/// `stop`, nor any folder directly inside it, is removed.
pub fn prune_empty_folders(root: &Path, rel: &str, stop: &str) {
    let Ok(Some((chain, _))) = chain(root, rel, false) else {
        return;
    };
    let parts: Vec<&str> = rel.split('/').filter(|part| !part.is_empty()).collect();
    // `chain[k]` is the folder holding the folder `parts[k]`.
    for k in (0..chain.len().saturating_sub(1)).rev() {
        let inside_stop = k >= 1 && parts[k - 1] == stop;
        if parts[k] == stop || inside_stop || !chain[k].remove_empty_folder(parts[k]) {
            break;
        }
    }
}

/// Remove the temporary files ([`TEMPORARY_PREFIX`]) a save cut off between
/// writing and renaming left in the folder `rel` under `root` and its
/// subfolders, never entering a link or a folder named in `skip`. Nothing is
/// done when `rel` itself, or a folder on its way, is a link.
pub fn sweep_temporaries(root: &Path, rel: &str, skip: &[&str]) {
    // The chain to a name inside `rel` ends at `rel` itself; the name is never
    // opened.
    let Ok(Some((mut chain, _))) = chain(root, &format!("{rel}/{TEMPORARY_PREFIX}"), false) else {
        return;
    };
    let Some(folder) = chain.pop() else {
        return;
    };
    let mut pending = vec![folder];
    while let Some(folder) = pending.pop() {
        for name in folder.imp.entries() {
            if name.starts_with(TEMPORARY_PREFIX) && !folder.is_link(&name) {
                // A folder by that name is not removed: unlinking it fails.
                let _ = folder.remove(&name);
            } else if !skip.contains(&name.as_str()) {
                if let Ok(Some(child)) = folder.child(&name, false) {
                    pending.push(child);
                }
            }
        }
    }
}

#[cfg(unix)]
mod imp {
    use super::{Fail, TEMPORARY_PREFIX};
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, CWD};
    use rustix::io::Errno;
    use std::io::{Read as _, Write as _};
    use std::os::fd::OwnedFd;
    use std::path::Path;

    pub struct Folder(OwnedFd);

    const FOLDER: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    fn phrase(error: Errno) -> String {
        std::io::Error::from(error).to_string()
    }

    impl Folder {
        pub fn open_root(root: &Path) -> Result<Folder, String> {
            rustix::fs::openat(
                CWD,
                root,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map(Folder)
            .map_err(|error| format!("{}: {}", root.display(), phrase(error)))
        }

        fn fail(&self, name: &str, error: Errno) -> Fail {
            if error == Errno::NOENT {
                Fail::Absent
            } else if self.is_link(name) {
                Fail::Link
            } else {
                Fail::Io(phrase(error))
            }
        }

        pub fn is_link(&self, name: &str) -> bool {
            rustix::fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode as _) == FileType::Symlink)
        }

        pub fn child(&self, name: &str, create: bool) -> Result<Folder, Fail> {
            let open = || rustix::fs::openat(&self.0, name, FOLDER, Mode::empty());
            match open() {
                Ok(fd) => Ok(Folder(fd)),
                Err(Errno::NOENT) if create => {
                    match rustix::fs::mkdirat(&self.0, name, Mode::from_bits_truncate(0o755)) {
                        Ok(()) | Err(Errno::EXIST) => {}
                        Err(error) => return Err(Fail::Io(phrase(error))),
                    }
                    open().map(Folder).map_err(|error| self.fail(name, error))
                }
                Err(error) => Err(self.fail(name, error)),
            }
        }

        pub fn read(&self, name: &str) -> Result<Vec<u8>, Fail> {
            let fd = rustix::fs::openat(
                &self.0,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| self.fail(name, error))?;
            let mut bytes = Vec::new();
            std::fs::File::from(fd)
                .read_to_end(&mut bytes)
                .map_err(|error| Fail::Io(error.to_string()))?;
            Ok(bytes)
        }

        pub fn replace(&self, name: &str, bytes: &[u8]) -> Result<(), Fail> {
            let temporary = format!("{TEMPORARY_PREFIX}{}", uuid::Uuid::new_v4().simple());
            let fd = rustix::fs::openat(
                &self.0,
                temporary.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_bits_truncate(0o600),
            )
            .map_err(|error| Fail::Io(phrase(error)))?;
            let mut file = std::fs::File::from(fd);
            // `st_mode` is a `u32` on Linux but a `u16` on macOS, so the
            // widening is a no-op only on some targets.
            #[allow(clippy::useless_conversion)]
            let mode = rustix::fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)
                .ok()
                .filter(|stat| FileType::from_raw_mode(stat.st_mode as _) == FileType::RegularFile)
                .map_or(Mode::from_bits_truncate(0o644), |stat| {
                    Mode::from_raw_mode(stat.st_mode)
                });
            let written = file
                .write_all(bytes)
                .and_then(|()| file.sync_all())
                .map_err(|error| error.to_string())
                .and_then(|()| rustix::fs::fchmod(&file, mode).map_err(phrase))
                .and_then(|()| {
                    rustix::fs::renameat(&self.0, temporary.as_str(), &self.0, name).map_err(phrase)
                });
            if written.is_err() {
                let _ = rustix::fs::unlinkat(&self.0, temporary.as_str(), AtFlags::empty());
            }
            written.map_err(Fail::Io)
        }

        pub fn remove(&self, name: &str) -> Result<(), Fail> {
            rustix::fs::unlinkat(&self.0, name, AtFlags::empty())
                .map_err(|error| self.fail(name, error))
        }

        pub fn remove_empty_folder(&self, name: &str) -> bool {
            rustix::fs::unlinkat(&self.0, name, AtFlags::REMOVEDIR).is_ok()
        }

        /// The names in this folder, read through its handle.
        pub fn entries(&self) -> Vec<String> {
            let Ok(dir) = rustix::fs::Dir::read_from(&self.0) else {
                return Vec::new();
            };
            dir.filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().to_str().ok().map(str::to_string))
                .filter(|name| name != "." && name != "..")
                .collect()
        }
    }
}

#[cfg(not(unix))]
mod imp {
    use super::{Fail, TEMPORARY_PREFIX};
    use std::io::Write as _;
    use std::path::{Path, PathBuf};

    pub struct Folder(PathBuf);

    fn fail(error: std::io::Error) -> Fail {
        if error.kind() == std::io::ErrorKind::NotFound {
            Fail::Absent
        } else {
            Fail::Io(error.to_string())
        }
    }

    impl Folder {
        pub fn open_root(root: &Path) -> Result<Folder, String> {
            if root.is_dir() {
                Ok(Folder(root.to_path_buf()))
            } else {
                Err(format!("{} is not a folder", root.display()))
            }
        }

        pub fn is_link(&self, name: &str) -> bool {
            std::fs::symlink_metadata(self.0.join(name))
                .is_ok_and(|meta| meta.file_type().is_symlink())
        }

        pub fn child(&self, name: &str, create: bool) -> Result<Folder, Fail> {
            let path = self.0.join(name);
            match std::fs::symlink_metadata(&path) {
                Ok(meta) if meta.file_type().is_symlink() => Err(Fail::Link),
                Ok(meta) if meta.is_dir() => Ok(Folder(path)),
                Ok(_) => Err(Fail::Io("not a folder".to_string())),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound && create => {
                    std::fs::create_dir(&path).map_err(fail)?;
                    Ok(Folder(path))
                }
                Err(error) => Err(fail(error)),
            }
        }

        pub fn read(&self, name: &str) -> Result<Vec<u8>, Fail> {
            if self.is_link(name) {
                return Err(Fail::Link);
            }
            std::fs::read(self.0.join(name)).map_err(fail)
        }

        pub fn replace(&self, name: &str, bytes: &[u8]) -> Result<(), Fail> {
            let mut temporary = tempfile::Builder::new()
                .prefix(TEMPORARY_PREFIX)
                .tempfile_in(&self.0)
                .map_err(fail)?;
            temporary
                .write_all(bytes)
                .and_then(|()| temporary.as_file().sync_all())
                .map_err(fail)?;
            temporary
                .persist(self.0.join(name))
                .map_err(|error| fail(error.error))?;
            Ok(())
        }

        pub fn remove(&self, name: &str) -> Result<(), Fail> {
            if self.is_link(name) {
                return Err(Fail::Link);
            }
            std::fs::remove_file(self.0.join(name)).map_err(fail)
        }

        pub fn remove_empty_folder(&self, name: &str) -> bool {
            !self.is_link(name) && std::fs::remove_dir(self.0.join(name)).is_ok()
        }

        pub fn entries(&self) -> Vec<String> {
            std::fs::read_dir(&self.0)
                .map(|entries| {
                    entries
                        .flatten()
                        .filter_map(|entry| entry.file_name().into_string().ok())
                        .collect()
                })
                .unwrap_or_default()
        }
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;

    /// A folder swapped for a link after the descent reached it cannot send
    /// the write behind the link: the write lands in the folder the handle
    /// holds, wherever it now is, and the link's target is untouched.
    #[test]
    fn a_folder_swapped_for_a_link_after_the_descent_does_not_redirect_the_write() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join(".cairn/agents")).unwrap();
        std::fs::write(root.path().join(".cairn/agents/mine.md"), "old\n").unwrap();
        std::fs::write(outside.path().join("mine.md"), "theirs\n").unwrap();

        let (folder, name) = parent_of(root.path(), ".cairn/agents/mine.md", false)
            .unwrap()
            .unwrap();
        std::fs::rename(
            root.path().join(".cairn/agents"),
            root.path().join(".cairn/moved"),
        )
        .unwrap();
        std::os::unix::fs::symlink(outside.path(), root.path().join(".cairn/agents")).unwrap();

        assert_eq!(folder.read(&name).unwrap().as_deref(), Some(&b"old\n"[..]));
        folder.replace(&name, b"new\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(root.path().join(".cairn/moved/mine.md")).unwrap(),
            "new\n"
        );
        assert_eq!(
            std::fs::read_to_string(outside.path().join("mine.md")).unwrap(),
            "theirs\n"
        );
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 1);
        folder.remove(&name).unwrap();
        assert!(outside.path().join("mine.md").is_file());

        // A fresh descent meets the link and refuses it, naming it.
        assert_eq!(
            ensure_link_free(root.path(), ".cairn/agents/mine.md"),
            Err(PathError::Link(".cairn/agents".to_string()))
        );
        assert_eq!(
            read(root.path(), ".cairn/agents/mine.md"),
            Err(PathError::Link(".cairn/agents".to_string()))
        );
    }

    /// Replacing a file that has another hard link leaves the other link's
    /// bytes alone: the replacement is a rename, not a write into the inode.
    #[test]
    fn replacing_a_hard_linked_file_leaves_the_other_link() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join(".cairn/agents")).unwrap();
        std::fs::write(outside.path().join("shared.md"), "shared\n").unwrap();
        std::fs::hard_link(
            outside.path().join("shared.md"),
            root.path().join(".cairn/agents/mine.md"),
        )
        .unwrap();

        let (folder, name) = parent_of(root.path(), ".cairn/agents/mine.md", false)
            .unwrap()
            .unwrap();
        folder.replace(&name, b"mine\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(outside.path().join("shared.md")).unwrap(),
            "shared\n"
        );
        folder.remove(&name).unwrap();
        assert!(outside.path().join("shared.md").is_file());
    }

    /// The sweep removes leftover temporaries inside `.cairn`, skips the named
    /// folders and anything behind a link, and does nothing at all when
    /// `.cairn` itself is a link.
    #[test]
    fn the_temporary_sweep_never_reaches_behind_a_link() {
        let root = tempfile::tempdir().unwrap();
        let cairn = root.path().join(".cairn");
        std::fs::create_dir_all(cairn.join("agents")).unwrap();
        std::fs::create_dir_all(cairn.join("workflows/w/node_modules")).unwrap();
        std::fs::write(cairn.join("agents/.cairn-save-a"), "x").unwrap();
        std::fs::write(cairn.join("workflows/w/node_modules/.cairn-save-b"), "x").unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join(".cairn-save-c"), "x").unwrap();
        std::os::unix::fs::symlink(outside.path(), cairn.join("linked")).unwrap();

        sweep_temporaries(root.path(), ".cairn", &["node_modules"]);
        assert!(!cairn.join("agents/.cairn-save-a").exists());
        assert!(cairn
            .join("workflows/w/node_modules/.cairn-save-b")
            .exists());
        assert!(outside.path().join(".cairn-save-c").exists());

        let linked_root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), linked_root.path().join(".cairn")).unwrap();
        sweep_temporaries(linked_root.path(), ".cairn", &[]);
        assert!(outside.path().join(".cairn-save-c").exists());
    }

    /// Pruning removes the folders a deletion emptied and stops at the kind
    /// folder, at a folder that still holds anything, and at a link.
    #[test]
    fn pruning_stops_at_the_kind_folder_a_non_empty_folder_and_a_link() {
        let root = tempfile::tempdir().unwrap();
        let skills = root.path().join(".cairn/skills");
        std::fs::create_dir_all(skills.join("gone/references")).unwrap();
        prune_empty_folders(
            root.path(),
            ".cairn/skills/gone/references/notes.md",
            ".cairn",
        );
        assert!(!skills.join("gone").exists());
        assert!(skills.is_dir(), "the kind folder stays");

        std::fs::create_dir_all(skills.join("kept/references")).unwrap();
        std::fs::write(skills.join("kept/unread.bin"), "x").unwrap();
        prune_empty_folders(
            root.path(),
            ".cairn/skills/kept/references/notes.md",
            ".cairn",
        );
        assert!(!skills.join("kept/references").exists());
        assert!(skills.join("kept/unread.bin").is_file());

        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(outside.path().join("empty")).unwrap();
        std::os::unix::fs::symlink(outside.path(), skills.join("linked")).unwrap();
        prune_empty_folders(root.path(), ".cairn/skills/linked/empty/SKILL.md", ".cairn");
        assert!(
            outside.path().join("empty").is_dir(),
            "nothing behind a link is removed"
        );
        assert!(skills.join("linked").exists());
    }
}
