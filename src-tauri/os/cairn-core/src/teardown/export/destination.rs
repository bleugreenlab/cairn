use std::path::{Path, PathBuf};
use std::time::Duration;

use cairn_common::workspace_teardown::export::ExportError;

use crate::backup::{self, destination as backup_destination};
use crate::orchestrator::Orchestrator;

async fn inventory(
    orch: &Orchestrator,
    removal_roots: &[PathBuf],
) -> Result<Vec<PathBuf>, ExportError> {
    let orch = orch.clone();
    let removal_roots = removal_roots.to_vec();
    let runtime = tokio::runtime::Handle::current();
    probe(ExportError::InventoryUnavailable, move || {
        let mut roots = runtime
            .block_on(backup_destination::live_roots(&orch))
            .map_err(|_| ExportError::InventoryUnavailable)?;
        roots.extend(removal_roots);
        let destinations =
            backup::in_force(&orch).map_err(|_| ExportError::InventoryUnavailable)?;
        roots.extend(
            destinations
                .destinations
                .iter()
                .filter_map(backup_destination::folder)
                .map(PathBuf::from),
        );
        Ok(roots)
    })
    .await
}

async fn probe<T: Send + 'static>(
    error: ExportError,
    work: impl FnOnce() -> Result<T, ExportError> + Send + 'static,
) -> Result<T, ExportError> {
    static PROBES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
    let fail = move || error.clone();
    tokio::time::timeout(Duration::from_secs(30), async {
        let slot = PROBES.acquire().await.map_err(|_| fail())?;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work()
        })
        .await
        .map_err(|_| fail())?
    })
    .await
    .map_err(|_| fail())?
}

pub(super) async fn preflight(
    orch: &Orchestrator,
    path: &Path,
    removal_roots: &[PathBuf],
) -> Result<PathBuf, ExportError> {
    let roots = inventory(orch, removal_roots).await?;
    let path = path.to_owned();
    probe(ExportError::InvalidDestination, move || {
        platform::inspect(&path, &roots).map(|checked| checked.path)
    })
    .await
}

#[cfg(windows)]
#[path = "destination/windows.rs"]
mod windows;

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
mod platform {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::ffi::{CStr, CString};
    use std::ffi::{OsStr, OsString};
    use std::fs::{self, File};
    use std::io;
    use std::io::Write as _;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::os::fd::{AsRawFd, OwnedFd as Dir};
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::os::unix::ffi::OsStrExt;
    use std::path::Component;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use rustix::fs::{self as at, AtFlags, FileType, Mode, OFlags};
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use rustix::io::Errno;

    #[cfg(windows)]
    use super::windows::{
        directory, empty, identity, is_empty, new_file, open_absolute, open_input, private_dir,
        remove_when_current, rename_exclusive, unoccupied, Dir, Identity,
    };

    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    type Identity = (u64, u64);

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn identity(dir: &Dir) -> io::Result<Identity> {
        let stat = at::fstat(dir)?;
        // WHY: directory identity fields have different widths on Darwin and Linux.
        #[allow(clippy::unnecessary_cast)]
        let id = (stat.st_dev as u64, stat.st_ino as u64);
        Ok(id)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn directory(dir: &Dir, name: impl rustix::path::Arg) -> io::Result<Dir> {
        Ok(at::openat(
            dir,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn open_absolute(path: &Path) -> io::Result<Dir> {
        let mut dir = at::open(
            "/",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        for component in path.components() {
            match component {
                Component::RootDir => {}
                Component::Normal(name) => dir = directory(&dir, name)?,
                _ => return Err(io::ErrorKind::InvalidInput.into()),
            }
        }
        Ok(dir)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn unoccupied(dir: &Dir, name: &OsStr) -> bool {
        matches!(
            at::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW),
            Err(Errno::NOENT)
        )
    }

    pub(super) struct Checked {
        pub(super) path: PathBuf,
        parent: Dir,
        id: Identity,
        roots: Vec<PathBuf>,
    }

    impl Checked {
        fn name(&self) -> &OsStr {
            self.path.file_name().expect("checked destination name")
        }

        fn ensure_current(&self) -> Result<(), ExportError> {
            let parent = self.path.parent().expect("checked destination parent");
            let current = open_absolute(parent).and_then(|dir| identity(&dir));
            if current.ok() != Some(self.id) || !unoccupied(&self.parent, self.name()) {
                return Err(ExportError::DestinationChanged);
            }
            Ok(())
        }
    }

    pub(super) fn inspect(path: &Path, roots: &[PathBuf]) -> Result<Checked, ExportError> {
        let invalid = || ExportError::InvalidDestination;
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(invalid());
        }
        let name = path.file_name().ok_or_else(invalid)?;
        let parent_path = path
            .parent()
            .ok_or_else(invalid)?
            .canonicalize()
            .map_err(|_| invalid())?;
        let parent = open_absolute(&parent_path).map_err(|_| invalid())?;
        if !unoccupied(&parent, name) {
            return Err(invalid());
        }
        let path = parent_path.join(name);
        let resolved = backup_destination::resolve_protected_roots(roots)
            .map_err(|_| ExportError::InventoryUnavailable)?;
        backup_destination::check_resolved_roots(&path, &resolved).map_err(|_| invalid())?;
        let checked = Checked {
            path,
            id: identity(&parent).map_err(|_| invalid())?,
            parent,
            roots: resolved,
        };
        checked.ensure_current()?;
        Ok(checked)
    }

    pub(in crate::teardown::export) struct Staging {
        checked: Checked,
        _render: Sibling,
        output: PathBuf,
        intermediate: PathBuf,
    }

    impl Staging {
        pub(in crate::teardown::export) async fn new(
            orch: &Orchestrator,
            canonical_path: &Path,
            removal_roots: &[PathBuf],
        ) -> Result<Self, ExportError> {
            let roots = inventory(orch, removal_roots).await?;
            let path = canonical_path.to_owned();
            let checked = probe(ExportError::InvalidDestination, move || {
                let checked = inspect(&path, &roots)?;
                if path != checked.path {
                    return Err(ExportError::DestinationChanged);
                }
                Ok(checked)
            })
            .await?;
            let home = orch.config_dir.clone();
            tokio::task::spawn_blocking(move || Self::prepare(checked, &home))
                .await
                .map_err(|_| ExportError::Write)?
        }

        fn prepare(checked: Checked, home: &Path) -> Result<Self, ExportError> {
            checked.ensure_current()?;
            // WHY: path-only SQLite and text writers never open paths under the operator-selected tree.
            let home = home.canonicalize().map_err(|_| ExportError::Write)?;
            let home_dir = open_absolute(&home).map_err(|_| ExportError::Write)?;
            let render =
                Sibling::create_in(&home_dir, ".export-render-").map_err(|_| ExportError::Write)?;
            let base = home.join(&render.name);
            let output = base.join("output");
            let intermediate = base.join("intermediate");
            fs::create_dir(&output)
                .and_then(|()| fs::create_dir(&intermediate))
                .map_err(|_| ExportError::Write)?;
            Ok(Self {
                checked,
                _render: render,
                output,
                intermediate,
            })
        }

        pub(in crate::teardown::export) fn output(&self) -> &Path {
            &self.output
        }

        pub(in crate::teardown::export) fn intermediate(&self) -> &Path {
            &self.intermediate
        }

        pub(in crate::teardown::export) fn write_artifact(
            &self,
            relative: &Path,
            bytes: &[u8],
        ) -> Result<(), ExportError> {
            if !relative
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
            {
                return Err(ExportError::Write);
            }
            let mut parts = relative.components().peekable();
            let mut dir = open_absolute(&self.output).map_err(|_| ExportError::Write)?;
            while let Some(Component::Normal(name)) = parts.next() {
                if parts.peek().is_none() {
                    return new_file(&dir, name)
                        .map_err(|_| ExportError::Write)?
                        .write_all(bytes)
                        .map_err(|_| ExportError::Write);
                }
                dir = match directory(&dir, name) {
                    Err(err) if err.kind() == io::ErrorKind::NotFound => private_dir(&dir, name),
                    result => result,
                }
                .map_err(|_| ExportError::Write)?;
            }
            Err(ExportError::Write)
        }

        pub(in crate::teardown::export) async fn publish(
            self,
            orch: &Orchestrator,
            removal_roots: &[PathBuf],
        ) -> Result<PathBuf, ExportError> {
            let current = self.reinspect(orch, removal_roots).await?;
            let sibling = tokio::task::spawn_blocking(move || {
                self.check_unchanged(&current)?;
                let sibling =
                    Sibling::create(&self.checked.parent).map_err(|_| ExportError::Write)?;
                let payload = private_dir(&sibling.dir, OsStr::new("payload"))
                    .map_err(|_| ExportError::Write)?;
                copy_tree(&self.output, &payload).map_err(|_| ExportError::Write)?;
                Ok::<_, ExportError>((self, sibling))
            })
            .await
            .map_err(|_| ExportError::Write)??;

            let current = sibling.0.reinspect(orch, removal_roots).await;
            tokio::task::spawn_blocking(move || {
                let (staging, sibling) = sibling;
                staging.commit(&sibling, current?)
            })
            .await
            .map_err(|_| ExportError::Publish)?
        }

        async fn reinspect(
            &self,
            orch: &Orchestrator,
            removal_roots: &[PathBuf],
        ) -> Result<Checked, ExportError> {
            let roots = inventory(orch, removal_roots).await?;
            let path = self.checked.path.clone();
            probe(ExportError::DestinationChanged, move || {
                inspect(&path, &roots)
            })
            .await
            .map_err(|err| {
                if err == ExportError::InvalidDestination {
                    ExportError::DestinationChanged
                } else {
                    err
                }
            })
        }

        fn check_unchanged(&self, current: &Checked) -> Result<(), ExportError> {
            if current.path != self.checked.path
                || current.id != self.checked.id
                || current.roots != self.checked.roots
            {
                return Err(ExportError::DestinationChanged);
            }
            self.checked.ensure_current()
        }

        fn commit(&self, sibling: &Sibling, current: Checked) -> Result<PathBuf, ExportError> {
            self.check_unchanged(&current)?;
            rename_exclusive(&sibling.dir, &self.checked.parent, self.checked.name()).map_err(
                |error| {
                    if error.kind() == io::ErrorKind::AlreadyExists {
                        ExportError::DestinationChanged
                    } else {
                        ExportError::Publish
                    }
                },
            )?;
            Ok(self.checked.path.clone())
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn private_dir(parent: &Dir, name: &OsStr) -> io::Result<Dir> {
        at::mkdirat(parent, name, Mode::from_bits_truncate(0o700))?;
        let dir = directory(parent, name)?;
        if let Err(error) = verify_private(&dir) {
            let _ = at::unlinkat(parent, name, AtFlags::REMOVEDIR);
            return Err(error);
        }
        Ok(dir)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn verify_private(dir: &Dir) -> io::Result<()> {
        let stat = at::fstat(dir)?;
        if stat.st_uid != unsafe { libc::geteuid() } || stat.st_mode & 0o777 != 0o700 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        #[cfg(target_os = "macos")]
        verify_no_darwin_acl(dir)?;
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn verify_no_darwin_acl(dir: &Dir) -> io::Result<()> {
        // WHY: Darwin extended ACLs can grant inherited access despite owner-only mode bits.
        extern "C" {
            fn acl_get_fd_np(fd: libc::c_int, kind: libc::c_uint) -> *mut libc::c_void;
            fn acl_free(acl: *mut libc::c_void) -> libc::c_int;
        }
        const ACL_TYPE_EXTENDED: libc::c_uint = 0x100;
        let acl = unsafe { acl_get_fd_np(dir.as_raw_fd(), ACL_TYPE_EXTENDED) };
        if acl.is_null() {
            let error = io::Error::last_os_error();
            return if error.kind() == io::ErrorKind::NotFound {
                Ok(())
            } else {
                Err(error)
            };
        }
        unsafe { acl_free(acl) };
        Err(io::ErrorKind::PermissionDenied.into())
    }

    struct Sibling {
        parent: Dir,
        name: OsString,
        dir: Dir,
        id: Identity,
    }

    impl Sibling {
        fn create(parent: &Dir) -> io::Result<Self> {
            Self::create_in(parent, ".cairn-export-")
        }

        fn create_in(parent: &Dir, prefix: &str) -> io::Result<Self> {
            let parent = parent.try_clone()?;
            let name = OsString::from(format!("{prefix}{}", uuid::Uuid::new_v4().simple()));
            let dir = private_dir(&parent, &name)?;
            let id = identity(&dir)?;
            if !is_empty(&dir)? {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(Self {
                parent,
                name,
                dir,
                id,
            })
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn dot(name: &CStr) -> bool {
        matches!(name.to_bytes(), b"." | b"..")
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn empty(dir: &Dir) -> io::Result<()> {
        for entry in at::Dir::read_from(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if dot(name) {
                continue;
            }
            let stat = at::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
            let flags = if FileType::from_raw_mode(stat.st_mode as _) == FileType::Directory {
                empty(&directory(dir, name)?)?;
                AtFlags::REMOVEDIR
            } else {
                AtFlags::empty()
            };
            at::unlinkat(dir, name, flags)?;
        }
        Ok(())
    }

    impl Drop for Sibling {
        fn drop(&mut self) {
            let _ = empty(&self.dir);
            remove_when_current(&self.parent, &self.name, &self.dir, self.id);
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn is_empty(dir: &Dir) -> io::Result<bool> {
        Ok(at::Dir::read_from(dir)?.all(|entry| entry.is_ok_and(|entry| dot(entry.file_name()))))
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn remove_when_current(parent: &Dir, name: &OsStr, _dir: &Dir, id: Identity) {
        if directory(parent, name).and_then(|dir| identity(&dir)).ok() == Some(id) {
            let _ = at::unlinkat(parent, name, AtFlags::REMOVEDIR);
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn new_file(dir: &Dir, name: &OsStr) -> io::Result<File> {
        Ok(File::from(at::openat(
            dir,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_bits_truncate(0o600),
        )?))
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn open_input(path: &Path) -> io::Result<File> {
        Ok(File::from(at::open(
            path,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?))
    }

    fn copy_tree(source: &Path, dest: &Dir) -> io::Result<()> {
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let name = entry.file_name();
            if kind.is_dir() {
                copy_tree(&entry.path(), &private_dir(dest, &name)?)?;
            } else if kind.is_file() {
                let mut source = open_input(&entry.path())?;
                let mut out = new_file(dest, &name)?;
                io::copy(&mut source, &mut out)?;
                out.sync_all()?;
            } else {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn rename_exclusive(from: &Dir, to: &Dir, name: &OsStr) -> io::Result<()> {
        let name = CString::new(name.as_bytes())?;
        #[cfg(target_os = "linux")]
        let result = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                from.as_raw_fd(),
                c"payload".as_ptr(),
                to.as_raw_fd(),
                name.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        #[cfg(target_os = "macos")]
        let result = unsafe {
            libc::renameatx_np(
                from.as_raw_fd(),
                c"payload".as_ptr(),
                to.as_raw_fd(),
                name.as_ptr(),
                libc::RENAME_EXCL,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(test)]
    mod tests {
        #[cfg(unix)]
        use std::os::unix::fs::{symlink, PermissionsExt as _};

        use super::*;

        fn fixture() -> (tempfile::TempDir, PathBuf) {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().canonicalize().unwrap();
            (tmp, root)
        }

        #[cfg(unix)]
        #[test]
        fn protects_existing_and_missing_roots_across_parent_aliases() {
            let (_tmp, root) = fixture();
            let existing = root.join("checkout");
            let alias = root.join("alias");
            fs::create_dir(&existing).unwrap();
            symlink(&existing, &alias).unwrap();
            let output = existing.join("export");
            for protected in [
                existing.clone(),
                alias.join("export"),
                alias.join("export/planned/grandchild"),
            ] {
                assert_eq!(
                    inspect(&output, &[protected]).err(),
                    Some(ExportError::InvalidDestination)
                );
            }
            let allowed = root.join("outside");
            assert_eq!(
                inspect(&allowed, &[alias.join("planned")]).unwrap().path,
                allowed
            );
            let dangling = root.join("dangling");
            symlink(root.join("missing"), &dangling).unwrap();
            assert_eq!(
                inspect(&allowed, &[dangling.join("planned")]).err(),
                Some(ExportError::InventoryUnavailable)
            );
        }

        #[test]
        fn refuses_same_spelling_after_ancestor_replacement() {
            let (_tmp, root) = fixture();
            let ancestor = root.join("ancestor");
            fs::create_dir_all(ancestor.join("parent")).unwrap();
            let out = ancestor.join("parent/export");
            let checked = inspect(&out, &[]).unwrap();
            let stage = Staging::prepare(checked, &root).unwrap();
            let sibling = Sibling::create(&stage.checked.parent).unwrap();
            private_dir(&sibling.dir, OsStr::new("payload")).unwrap();
            let previous = root.join("previous");
            let moved = fs::rename(&ancestor, &previous);
            #[cfg(windows)]
            if moved
                .as_ref()
                .is_err_and(|err| err.kind() == io::ErrorKind::PermissionDenied)
            {
                assert!(stage.checked.ensure_current().is_ok());
                drop(sibling);
                assert_eq!(fs::read_dir(ancestor.join("parent")).unwrap().count(), 0);
                assert!(!out.exists());
                return;
            }
            moved.unwrap();
            #[cfg(unix)]
            {
                symlink(&previous, &ancestor).unwrap();
                assert_eq!(
                    stage.checked.ensure_current(),
                    Err(ExportError::DestinationChanged)
                );
                fs::remove_file(&ancestor).unwrap();
            }
            fs::create_dir_all(ancestor.join("parent")).unwrap();
            assert_eq!(
                stage.commit(&sibling, inspect(&out, &[]).unwrap()),
                Err(ExportError::DestinationChanged)
            );
            drop(sibling);
            assert_eq!(fs::read_dir(previous.join("parent")).unwrap().count(), 0);
            assert_eq!(fs::read_dir(ancestor.join("parent")).unwrap().count(), 0);
        }

        #[test]
        fn stages_privately_and_never_replaces_an_occupied_destination() {
            let (_tmp, root) = fixture();
            let destination = root.join("export");
            let stage = Staging::prepare(inspect(&destination, &[]).unwrap(), &root).unwrap();
            fs::write(stage.intermediate().join("raw"), "must stay private").unwrap();
            stage
                .write_artifact(Path::new("notes/report.txt"), b"scrubbed")
                .unwrap();
            assert_eq!(
                stage.write_artifact(Path::new("notes/report.txt"), b"replace"),
                Err(ExportError::Write)
            );
            assert_eq!(
                stage.write_artifact(Path::new("notes/../../escape"), b"escape"),
                Err(ExportError::Write)
            );
            let sibling = Sibling::create(&stage.checked.parent).unwrap();
            let payload = private_dir(&sibling.dir, OsStr::new("payload")).unwrap();
            copy_tree(stage.output(), &payload).unwrap();
            let current = inspect(&destination, &[]).unwrap();
            fs::create_dir(&destination).unwrap();
            assert_eq!(
                rename_exclusive(&sibling.dir, &stage.checked.parent, stage.checked.name())
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::AlreadyExists
            );
            assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);
            fs::remove_dir(&destination).unwrap();
            assert_eq!(stage.commit(&sibling, current).unwrap(), destination);
            drop(sibling);
            #[cfg(unix)]
            assert_eq!(
                fs::metadata(&destination).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                fs::read(destination.join("notes/report.txt")).unwrap(),
                b"scrubbed"
            );
            assert!(!destination.join("raw").exists());
            assert!(!destination.join("escape").exists());
        }

        #[test]
        fn refuses_ambiguous_case_alias_of_missing_protected_root() {
            let (_tmp, root) = fixture();
            let destination = root.join("Export");
            let protected = root.join("export/planned");
            assert_eq!(
                inspect(&destination, &[protected]).err(),
                Some(ExportError::InvalidDestination)
            );
        }

        #[test]
        fn refuses_new_inventory_even_if_it_does_not_overlap() {
            let (_tmp, root) = fixture();
            let destination = root.join("export");
            let stage = Staging::prepare(inspect(&destination, &[]).unwrap(), &root).unwrap();
            let current = inspect(&destination, &[root.join("unrelated")]).unwrap();
            assert_eq!(
                stage.check_unchanged(&current),
                Err(ExportError::DestinationChanged)
            );
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod platform {
    use super::*;

    pub(super) struct Checked {
        pub(super) path: PathBuf,
    }

    pub(super) fn inspect(_path: &Path, _roots: &[PathBuf]) -> Result<Checked, ExportError> {
        Err(ExportError::InvalidDestination)
    }

    pub(in crate::teardown::export) struct Staging(std::convert::Infallible);

    impl Staging {
        pub(in crate::teardown::export) async fn new(
            _orch: &Orchestrator,
            _path: &Path,
            _roots: &[PathBuf],
        ) -> Result<Self, ExportError> {
            Err(ExportError::InvalidDestination)
        }

        pub(in crate::teardown::export) fn output(&self) -> &Path {
            match self.0 {}
        }

        pub(in crate::teardown::export) fn intermediate(&self) -> &Path {
            match self.0 {}
        }

        pub(in crate::teardown::export) fn write_artifact(
            &self,
            _relative: &Path,
            _bytes: &[u8],
        ) -> Result<(), ExportError> {
            match self.0 {}
        }

        pub(in crate::teardown::export) async fn publish(
            self,
            _orch: &Orchestrator,
            _roots: &[PathBuf],
        ) -> Result<PathBuf, ExportError> {
            match self.0 {}
        }
    }
}

pub(super) use platform::Staging;
