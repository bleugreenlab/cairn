//! File operations on a verified build volume. On Unix the marker and the
//! output directory are opened relative to the same root handle, so replacing
//! the mount path cannot redirect an already authorized mutation.

use cairn_common::executor_paths::BuildRootDeclaration;
use cairn_common::home_retention::EXECUTION_OUTPUTS_DIR;
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

pub(super) struct Directory {
    path: PathBuf,
    #[cfg(unix)]
    anchor: Option<std::os::fd::OwnedFd>,
}

impl Directory {
    pub(super) fn open(
        path: &Path,
        build: Option<&BuildRootDeclaration>,
        create: bool,
    ) -> io::Result<Self> {
        if let Some(build) = build {
            if path != build.path.join(EXECUTION_OUTPUTS_DIR) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid output directory",
                ));
            }
            #[cfg(unix)]
            return anchored(build, create);
        }
        super::rolling::verify(build)?;
        if create {
            match std::fs::create_dir(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
        if !std::fs::symlink_metadata(path)?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid output directory",
            ));
        }
        Ok(Self {
            path: path.to_owned(),
            #[cfg(unix)]
            anchor: None,
        })
    }

    pub(super) fn read(&self, name: &OsStr) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(dir) = &self.anchor {
            return open_at(dir, name, rustix::fs::OFlags::RDONLY);
        }
        File::open(self.path.join(name))
    }

    pub(super) fn append(&self, name: &OsStr) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(dir) = &self.anchor {
            use rustix::fs::OFlags;
            return open_at(dir, name, OFlags::WRONLY | OFlags::CREATE | OFlags::APPEND);
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.path.join(name))
    }

    pub(super) fn create(&self, name: &OsStr) -> io::Result<File> {
        #[cfg(unix)]
        if let Some(dir) = &self.anchor {
            use rustix::fs::OFlags;
            return open_at(dir, name, OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL);
        }
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(self.path.join(name))
    }

    pub(super) fn rename(&self, from: &OsStr, to: &OsStr) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(dir) = &self.anchor {
            return rustix::fs::renameat(dir, from, dir, to).map_err(io::Error::from);
        }
        std::fs::rename(self.path.join(from), self.path.join(to))
    }

    pub(super) fn unlink(&self, name: &OsStr) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(dir) = &self.anchor {
            return rustix::fs::unlinkat(dir, name, rustix::fs::AtFlags::empty())
                .map_err(io::Error::from);
        }
        std::fs::remove_file(self.path.join(name))
    }
}

pub(super) fn open_log(path: &Path, build: Option<&BuildRootDeclaration>) -> io::Result<File> {
    let (dir, name) = split_path(path)?;
    Directory::open(dir, build, false)?.read(name)
}

pub(super) fn split_path(path: &Path) -> io::Result<(&Path, &OsStr)> {
    path.parent().zip(path.file_name()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "capture path lacks a directory or name",
        )
    })
}

#[cfg(unix)]
fn open_at(
    dir: &std::os::fd::OwnedFd,
    name: &OsStr,
    flags: rustix::fs::OFlags,
) -> io::Result<File> {
    use rustix::fs::{openat, Mode, OFlags};
    openat(
        dir,
        name,
        flags | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::from_bits_truncate(0o600),
    )
    .map(File::from)
    .map_err(io::Error::from)
}

#[cfg(unix)]
fn anchored(build: &BuildRootDeclaration, create: bool) -> io::Result<Directory> {
    use cairn_common::executor_paths::BUILD_ROOT_MARKER;
    use rustix::fs::{mkdirat, openat, Mode, OFlags, CWD};
    use rustix::io::Errno;
    use std::io::Read as _;

    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let unavailable = || {
        io::Error::new(
            io::ErrorKind::NotConnected,
            build.path.display().to_string(),
        )
    };
    let root = openat(CWD, &build.path, flags, Mode::empty()).map_err(|_| unavailable())?;
    let mut marker = String::new();
    open_at(&root, OsStr::new(BUILD_ROOT_MARKER), OFlags::RDONLY)
        .and_then(|file| file.take(256).read_to_string(&mut marker))
        .map_err(|_| unavailable())?;
    if marker.trim() != build.id {
        return Err(unavailable());
    }
    let open = || openat(&root, EXECUTION_OUTPUTS_DIR, flags, Mode::empty());
    let anchor = match open() {
        Err(Errno::NOENT) if create => {
            match mkdirat(
                &root,
                EXECUTION_OUTPUTS_DIR,
                Mode::from_bits_truncate(0o700),
            ) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
            open()?
        }
        other => other?,
    };
    Ok(Directory {
        path: build.path.join(EXECUTION_OUTPUTS_DIR),
        anchor: Some(anchor),
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn replacing_the_mount_path_cannot_redirect_an_authorized_unlink() {
        let temp = tempfile::tempdir().unwrap();
        let build = BuildRootDeclaration {
            path: temp.path().join("build"),
            id: "attached".into(),
        };
        std::fs::create_dir(&build.path).unwrap();
        cairn_common::executor_paths::write_build_root_marker(&build.path, &build.id).unwrap();
        let logs = build.path.join(EXECUTION_OUTPUTS_DIR);
        let dir = Directory::open(&logs, Some(&build), true).unwrap();
        let name = OsStr::new("capture.log");
        dir.create(name).unwrap();
        let original = temp.path().join("original");
        std::fs::rename(&build.path, &original).unwrap();
        std::fs::create_dir_all(&logs).unwrap();
        std::fs::write(logs.join(name), b"not ours").unwrap();

        dir.unlink(name).unwrap();
        assert!(!original.join(EXECUTION_OUTPUTS_DIR).join(name).exists());
        assert_eq!(std::fs::read(logs.join(name)).unwrap(), b"not ours");
        assert!(matches!(
            Directory::open(&logs, Some(&build), true),
            Err(error) if error.kind() == io::ErrorKind::NotConnected
        ));
    }
}
