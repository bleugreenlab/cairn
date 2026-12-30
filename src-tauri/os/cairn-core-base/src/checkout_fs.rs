use std::path::Path;

pub const TEMPORARY_PREFIX: &str = ".cairn-save-";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathError {
    Link(String),
    Io(String),
}

enum Fail {
    Absent,
    Link,
    Io(String),
}

pub struct Folder {
    imp: imp::Folder,
    shown: String,
}

impl Folder {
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

    pub fn is_link(&self, name: &str) -> bool {
        self.imp.is_link(name)
    }

    pub fn is_file(&self, name: &str) -> bool {
        self.imp.is_file(name)
    }

    pub fn entries(&self) -> Result<Vec<String>, PathError> {
        self.imp
            .entries()
            .map_err(|why| PathError::Io(format!("{}: {why}", self.shown)))
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, PathError> {
        match self.imp.read(name) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(Fail::Absent) => Ok(None),
            Err(fail) => Err(self.error(name, fail)),
        }
    }

    pub fn replace(&self, name: &str, bytes: &[u8]) -> Result<(), PathError> {
        self.imp
            .replace(name, bytes)
            .map_err(|fail| self.error(name, fail))
    }

    pub fn remove(&self, name: &str) -> Result<(), PathError> {
        match self.imp.remove(name) {
            Ok(()) | Err(Fail::Absent) => Ok(()),
            Err(fail) => Err(self.error(name, fail)),
        }
    }

    fn remove_empty_folder(&self, name: &str) -> bool {
        self.imp.remove_empty_folder(name)
    }
}

fn split(rel: &str) -> Result<Vec<&str>, PathError> {
    let parts: Vec<&str> = rel.split('/').filter(|part| !part.is_empty()).collect();
    if parts.is_empty() || parts.iter().any(|part| *part == "." || *part == "..") {
        return Err(PathError::Io(format!("{rel} is not a plain path")));
    }
    Ok(parts)
}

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

pub fn parent_of(
    root: &Path,
    rel: &str,
    create: bool,
) -> Result<Option<(Folder, String)>, PathError> {
    Ok(chain(root, rel, create)?
        .and_then(|(mut chain, name)| chain.pop().map(|folder| (folder, name))))
}

pub fn folder(root: &Path, rel: &str) -> Result<Option<Folder>, PathError> {
    match parent_of(root, rel, false)? {
        Some((parent, name)) => parent.child(&name, false),
        None => Ok(None),
    }
}

pub fn ensure_link_free(root: &Path, rel: &str) -> Result<(), PathError> {
    let Some((folder, name)) = parent_of(root, rel, false)? else {
        return Ok(());
    };
    if folder.is_link(&name) {
        return Err(PathError::Link(folder.below(&name)));
    }
    Ok(())
}

pub fn read(root: &Path, rel: &str) -> Result<Option<Vec<u8>>, PathError> {
    match parent_of(root, rel, false)? {
        Some((folder, name)) => folder.read(&name),
        None => Ok(None),
    }
}

pub fn prune_empty_folders(root: &Path, rel: &str, stop: &str) {
    let Ok(Some((chain, _))) = chain(root, rel, false) else {
        return;
    };
    let parts: Vec<&str> = rel.split('/').filter(|part| !part.is_empty()).collect();
    for k in (0..chain.len().saturating_sub(1)).rev() {
        let inside_stop = k >= 1 && parts[k - 1] == stop;
        if parts[k] == stop || inside_stop || !chain[k].remove_empty_folder(parts[k]) {
            break;
        }
    }
}

pub fn sweep_temporaries(root: &Path, rel: &str, skip: &[&str]) {
    let Ok(Some((mut chain, _))) = chain(root, &format!("{rel}/{TEMPORARY_PREFIX}"), false) else {
        return;
    };
    let Some(folder) = chain.pop() else {
        return;
    };
    let mut pending = vec![folder];
    while let Some(folder) = pending.pop() {
        for name in folder.imp.entries().unwrap_or_default() {
            if name.starts_with(TEMPORARY_PREFIX) && !folder.is_link(&name) {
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

        fn is_type(&self, name: &str, kind: FileType) -> bool {
            rustix::fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode as _) == kind)
        }

        pub fn is_link(&self, name: &str) -> bool {
            self.is_type(name, FileType::Symlink)
        }

        pub fn is_file(&self, name: &str) -> bool {
            self.is_type(name, FileType::RegularFile)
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
            // WHY: st_mode is u32 on Linux and u16 on macOS.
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

        pub fn entries(&self) -> Result<Vec<String>, String> {
            let mut names = Vec::new();
            for entry in rustix::fs::Dir::read_from(&self.0).map_err(phrase)? {
                let entry = entry.map_err(phrase)?;
                match entry.file_name().to_str() {
                    Ok("." | "..") | Err(_) => {}
                    Ok(name) => names.push(name.to_string()),
                }
            }
            Ok(names)
        }
    }
}

#[cfg(not(unix))]
mod imp {
    // WHY: Path checks reject existing links but cannot pin a parent across the subsequent operation.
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

        pub fn is_file(&self, name: &str) -> bool {
            std::fs::symlink_metadata(self.0.join(name)).is_ok_and(|meta| meta.is_file())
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

        pub fn entries(&self) -> Result<Vec<String>, String> {
            let mut names = Vec::new();
            for entry in std::fs::read_dir(&self.0).map_err(|error| error.to_string())? {
                let entry = entry.map_err(|error| error.to_string())?;
                names.extend(entry.file_name().into_string().ok());
            }
            Ok(names)
        }
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;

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

        assert_eq!(
            ensure_link_free(root.path(), ".cairn/agents/mine.md"),
            Err(PathError::Link(".cairn/agents".to_string()))
        );
        assert_eq!(
            read(root.path(), ".cairn/agents/mine.md"),
            Err(PathError::Link(".cairn/agents".to_string()))
        );
    }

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
