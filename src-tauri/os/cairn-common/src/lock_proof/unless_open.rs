use super::{LockIdentity, LockProofError, Removal};
use std::ffi::{CStr, CString};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

// WHY: the kernel hands the condition to the filesystem and checks nothing itself, so one that
// ignores it would delete an open lock. HFS enforces it in its published source; APFS was measured
// on macOS 26.4, 26.6 and 27.2.
const ENFORCING_FILESYSTEMS: [&str; 2] = ["apfs", "hfs"];

// WHY: from macOS 26's <sys/fcntl.h>; the libc crate does not define it.
const AT_NODELETEBUSY: libc::c_int = 0x4000;
// WHY: `delete` in XNU's syscalls.master, the same removal on systems older than the flag. It has
// no public wrapper.
const SYS_DELETE: libc::c_int = 226;

type Delete = fn(&CStr) -> io::Result<()>;

pub(super) fn remove(lock: &Path, identity: LockIdentity) -> Result<Removal, LockProofError> {
    let filesystem = match filesystem_of(lock) {
        Ok(filesystem) => filesystem,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Removal::Missing),
        Err(error) => return Err(failed(lock, "read its filesystem", &error)),
    };
    remove_on(
        &filesystem,
        lock,
        identity,
        &[unlink_unless_open, delete_unless_open],
    )
}

fn remove_on(
    filesystem: &str,
    lock: &Path,
    identity: LockIdentity,
    deletions: &[Delete],
) -> Result<Removal, LockProofError> {
    if !ENFORCING_FILESYSTEMS.contains(&filesystem) {
        return Err(LockProofError::Withheld(format!(
            "remove {}: {filesystem} is not known to refuse deleting a file that is open",
            lock.display()
        )));
    }
    let path = CString::new(lock.as_os_str().as_bytes())
        .map_err(|error| failed(lock, "name it", &error.into()))?;
    let mut unsupported = io::Error::from_raw_os_error(libc::EINVAL);
    for delete in deletions {
        // WHY: each deletion finds the file by path again and checks only that it is not open, and
        // Git can own a lock it has closed. No system call deletes by identity, so this comes
        // directly before each one.
        match lock.symlink_metadata() {
            Ok(current) if LockIdentity::of(&current) == identity => {}
            Ok(_) => return Ok(Removal::Replaced),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Removal::Missing),
            Err(error) => return Err(failed(lock, "revalidate it", &error)),
        }
        let Err(error) = delete(&path) else {
            return Ok(Removal::Removed);
        };
        match error.raw_os_error() {
            Some(libc::EBUSY) => return Ok(Removal::Held),
            Some(libc::ENOENT) => return Ok(Removal::Missing),
            Some(libc::EINVAL) => unsupported = error,
            _ => return Err(failed(lock, "delete it unless it is open", &error)),
        }
    }
    Err(failed(lock, "delete it unless it is open", &unsupported))
}

fn failed(lock: &Path, what: &str, error: &io::Error) -> LockProofError {
    LockProofError::Failed(format!("remove {}: {what}: {error}", lock.display()))
}

fn filesystem_of(path: &Path) -> io::Result<String> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    answer(unsafe { libc::statfs(path.as_ptr(), &mut stat) })?;
    let name = unsafe { CStr::from_ptr(stat.f_fstypename.as_ptr()) };
    Ok(name.to_string_lossy().into_owned())
}

fn unlink_unless_open(path: &CStr) -> io::Result<()> {
    answer(unsafe { libc::unlinkat(libc::AT_FDCWD, path.as_ptr(), AT_NODELETEBUSY) })
}

fn delete_unless_open(path: &CStr) -> io::Result<()> {
    answer(unsafe { libc::syscall(SYS_DELETE, path.as_ptr()) })
}

fn answer(status: libc::c_int) -> io::Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::once_released;
    use super::*;
    use crate::test_child::TestChild;
    use std::fs::File;
    use std::path::PathBuf;
    use std::process::Command;
    use tempfile::TempDir;

    const DELETIONS: [Delete; 2] = [unlink_unless_open, delete_unless_open];

    fn lock_in(temp: &TempDir) -> (PathBuf, LockIdentity) {
        let lock = temp.path().join("index.lock");
        File::create(&lock).unwrap();
        let identity = LockIdentity::of(&lock.symlink_metadata().unwrap());
        (lock, identity)
    }

    // WHY: the flag arrived with macOS 26; before it, only the older call and the pair can succeed.
    fn deletions_this_system_has() -> Vec<&'static [Delete]> {
        let temp = TempDir::new().unwrap();
        let (lock, _) = lock_in(&temp);
        let path = CString::new(lock.as_os_str().as_bytes()).unwrap();
        let mut deletions: Vec<&[Delete]> = vec![&DELETIONS, &DELETIONS[1..]];
        match unlink_unless_open(&path) {
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {}
            _ => deletions.push(&DELETIONS[..1]),
        }
        deletions
    }

    fn refuses(errno: i32) -> impl Fn(Result<Removal, LockProofError>) {
        move |answer| {
            let error = answer.unwrap_err();
            assert!(matches!(error, LockProofError::Failed(_)), "{error}");
            let reason = io::Error::from_raw_os_error(errno).to_string();
            assert!(error.to_string().contains(&reason), "{error}");
        }
    }

    #[test]
    fn each_deletion_keeps_a_lock_open_anywhere_and_removes_it_once_closed() {
        for deletions in deletions_this_system_has() {
            let temp = TempDir::new().unwrap();
            let filesystem = filesystem_of(temp.path()).unwrap();
            let (lock, identity) = lock_in(&temp);
            let remove = || remove_on(&filesystem, &lock, identity, deletions).unwrap();

            let held = File::open(&lock).unwrap();
            assert_eq!(remove(), Removal::Held);
            let child = TestChild::spawn(Command::new("/bin/sleep").arg("60").stdin(held));
            assert_eq!(remove(), Removal::Held);
            assert!(lock.exists());
            drop(child);
            assert_eq!(once_released(remove), Removal::Removed);
            assert!(!lock.exists());
            assert_eq!(remove(), Removal::Missing);
        }
    }

    #[test]
    fn a_lock_open_through_another_name_is_held() {
        let temp = TempDir::new().unwrap();
        let (lock, identity) = lock_in(&temp);
        let other = temp.path().join("other");
        std::fs::hard_link(&lock, &other).unwrap();
        let held = File::open(&other).unwrap();
        assert_eq!(remove(&lock, identity).unwrap(), Removal::Held);
        drop(held);
        let removal = once_released(|| remove(&lock, identity).unwrap());
        assert_eq!(removal, Removal::Removed);
    }

    #[test]
    fn a_filesystem_not_known_to_check_keeps_the_lock_and_is_never_asked() {
        let temp = TempDir::new().unwrap();
        let (lock, identity) = lock_in(&temp);
        for filesystem in ["nfs", "smbfs", "tmpfs", "exfat", "macfuse", ""] {
            let error = remove_on(filesystem, &lock, identity, &DELETIONS).unwrap_err();
            assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
            assert!(lock.exists());
        }
    }

    #[test]
    fn a_replacement_is_kept() {
        let temp = TempDir::new().unwrap();
        let (lock, identity) = lock_in(&temp);
        let _original = File::open(&lock).unwrap();
        std::fs::remove_file(&lock).unwrap();
        File::create(&lock).unwrap();
        assert_eq!(remove(&lock, identity).unwrap(), Removal::Replaced);
        assert!(lock.exists());
    }

    #[test]
    fn a_closed_replacement_made_between_the_two_deletions_is_kept() {
        let replaced_then_unknown: Delete = |path| {
            let path = Path::new(std::ffi::OsStr::from_bytes(path.to_bytes()));
            std::fs::remove_file(path).unwrap();
            std::fs::write(path, "new owner\n").unwrap();
            Err(io::Error::from_raw_os_error(libc::EINVAL))
        };
        let temp = TempDir::new().unwrap();
        let (lock, identity) = lock_in(&temp);
        let _original = File::open(&lock).unwrap();
        let deletions = [replaced_then_unknown, delete_unless_open];
        let removal = remove_on("apfs", &lock, identity, &deletions).unwrap();
        assert_eq!(removal, Removal::Replaced);
        assert_eq!(std::fs::read_to_string(&lock).unwrap(), "new owner\n");
    }

    #[test]
    fn only_an_unknown_flag_falls_back_and_any_other_error_keeps_the_lock() {
        let unknown: Delete = |_| Err(io::Error::from_raw_os_error(libc::EINVAL));
        let denied: Delete = |_| Err(io::Error::from_raw_os_error(libc::EPERM));
        let temp = TempDir::new().unwrap();
        let (lock, identity) = lock_in(&temp);
        let remove = |deletions: &[Delete]| remove_on("apfs", &lock, identity, deletions);

        refuses(libc::EPERM)(remove(&[denied, delete_unless_open]));
        refuses(libc::EINVAL)(remove(&[unknown, unknown]));
        assert!(lock.exists());
        let removal = once_released(|| remove(&[unknown, delete_unless_open]).unwrap());
        assert_eq!(removal, Removal::Removed);
    }
}
