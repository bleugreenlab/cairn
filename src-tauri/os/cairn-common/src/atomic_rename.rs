use std::io;
use std::path::Path;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use platform::rename_noreplace_at;

// WHY: an empty folder at `to` is refused too, where a plain rename would replace it.
pub fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    platform::noreplace(from, to)
}

pub fn exchange(a: &Path, b: &Path) -> io::Result<()> {
    platform::exchange(a, b)
}

fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "this system or its file system cannot rename here in one step",
    )
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod platform {
    use std::ffi::{CStr, CString};
    use std::io;
    use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    #[cfg(target_os = "linux")]
    const NOREPLACE: libc::c_uint = libc::RENAME_NOREPLACE;
    #[cfg(target_os = "linux")]
    const EXCHANGE: libc::c_uint = libc::RENAME_EXCHANGE;
    #[cfg(target_os = "macos")]
    const NOREPLACE: libc::c_uint = libc::RENAME_EXCL;
    #[cfg(target_os = "macos")]
    const EXCHANGE: libc::c_uint = libc::RENAME_SWAP;

    #[cfg(target_os = "linux")]
    pub(super) const LACKING: &[i32] = &[libc::ENOSYS, libc::EINVAL, libc::EOPNOTSUPP];
    #[cfg(target_os = "macos")]
    pub(super) const LACKING: &[i32] = &[libc::ENOTSUP];

    fn name(path: &Path) -> io::Result<CString> {
        CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
    }

    pub(super) fn explain(error: io::Error) -> io::Error {
        match error.raw_os_error() {
            Some(code) if LACKING.contains(&code) => super::unsupported(),
            _ => error,
        }
    }

    fn rename(
        from_dir: RawFd,
        from: &CStr,
        to_dir: RawFd,
        to: &CStr,
        flags: libc::c_uint,
    ) -> io::Result<()> {
        // SAFETY: both names are NUL-terminated and outlive the call, and each folder is open or
        // AT_FDCWD.
        #[cfg(target_os = "linux")]
        let result = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                from_dir,
                from.as_ptr(),
                to_dir,
                to.as_ptr(),
                flags,
            )
        };
        #[cfg(target_os = "macos")]
        let result =
            unsafe { libc::renameatx_np(from_dir, from.as_ptr(), to_dir, to.as_ptr(), flags) };
        if result == 0 {
            Ok(())
        } else {
            Err(explain(io::Error::last_os_error()))
        }
    }

    pub(super) fn noreplace(from: &Path, to: &Path) -> io::Result<()> {
        let here = libc::AT_FDCWD;
        rename(here, &name(from)?, here, &name(to)?, NOREPLACE)
    }

    pub(super) fn exchange(a: &Path, b: &Path) -> io::Result<()> {
        let here = libc::AT_FDCWD;
        rename(here, &name(a)?, here, &name(b)?, EXCHANGE)
    }

    pub fn rename_noreplace_at(
        from_dir: BorrowedFd<'_>,
        from: &CStr,
        to_dir: BorrowedFd<'_>,
        to: &CStr,
    ) -> io::Result<()> {
        rename(
            from_dir.as_raw_fd(),
            from,
            to_dir.as_raw_fd(),
            to,
            NOREPLACE,
        )
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use std::io;
    use std::path::Path;

    pub(super) fn noreplace(_from: &Path, _to: &Path) -> io::Result<()> {
        Err(super::unsupported())
    }

    pub(super) fn exchange(_a: &Path, _b: &Path) -> io::Result<()> {
        Err(super::unsupported())
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    #[test]
    fn nothing_that_exists_is_replaced() {
        let root = tempfile::tempdir().unwrap();
        let at = |name: &str| root.path().join(name);
        std::fs::write(at("file"), "theirs").unwrap();
        std::fs::create_dir(at("empty")).unwrap();
        std::fs::create_dir(at("full")).unwrap();
        std::fs::write(at("full/kept"), "theirs").unwrap();
        std::os::unix::fs::symlink(at("nowhere"), at("dangling")).unwrap();
        std::fs::create_dir(at("ours")).unwrap();
        for taken in ["file", "empty", "full", "dangling"] {
            let refused = rename_noreplace(&at("ours"), &at(taken)).unwrap_err();
            assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists, "{taken}");
            assert!(at("ours").is_dir(), "{taken}");
        }
        assert_eq!(std::fs::read_to_string(at("full/kept")).unwrap(), "theirs");
        rename_noreplace(&at("ours"), &at("free")).unwrap();
        assert!(at("free").is_dir() && !at("ours").exists());
    }

    #[test]
    fn two_folders_change_places_and_a_missing_one_changes_nothing() {
        let root = tempfile::tempdir().unwrap();
        let at = |name: &str| root.path().join(name);
        for name in ["a", "b"] {
            std::fs::create_dir(at(name)).unwrap();
            std::fs::write(at(name).join("was"), name).unwrap();
        }
        let was = |name: &str| std::fs::read_to_string(at(name).join("was")).unwrap();
        exchange(&at("a"), &at("b")).unwrap();
        assert_eq!((was("a"), was("b")), ("b".into(), "a".into()));
        assert!(exchange(&at("a"), &at("missing")).is_err());
        assert_eq!(was("a"), "b");
    }

    #[test]
    fn a_system_that_cannot_do_it_says_so() {
        for code in platform::LACKING {
            let said = platform::explain(io::Error::from_raw_os_error(*code));
            assert_eq!(said.kind(), io::ErrorKind::Unsupported, "{code}");
        }
        let other = platform::explain(io::Error::from_raw_os_error(libc::ENOENT));
        assert_eq!(other.kind(), io::ErrorKind::NotFound);
    }
}
