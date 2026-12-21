use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

// WHY: no fallback on purpose: a no-op lock would leave callers silently unserialized, so a
// platform that is neither unix nor windows fails to compile.
#[cfg(unix)]
pub fn try_lock_exclusive(file: &std::fs::File) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::WouldBlock {
        Ok(false)
    } else {
        Err(error)
    }
}

#[cfg(windows)]
pub fn try_lock_exclusive(file: &std::fs::File) -> std::io::Result<bool> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    let locked = unsafe {
        LockFileEx(
            file.as_raw_handle() as _,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            u32::MAX,
            u32::MAX,
            &mut overlapped,
        )
    };
    if locked != 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    // WHY: LOCKFILE_FAIL_IMMEDIATELY reports contention as a lock violation, which Rust maps to no
    // named ErrorKind.
    if error.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Ok(false)
    } else {
        Err(error)
    }
}

// WHY: written just after the lock is taken, so a contender may read the previous holder's note; it
// names a holder for diagnostics and never authorizes anything.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct LockHolderRecord {
    pub pid: u32,
    pub acquired_at_unix_ms: u64,
}

pub fn record_lock_holder(mut file: &std::fs::File, path: &Path) {
    let Ok(encoded) = serde_json::to_vec(&LockHolderRecord {
        pid: std::process::id(),
        acquired_at_unix_ms: unix_time_ms(),
    }) else {
        return;
    };
    let stamped = file
        .set_len(0)
        .and_then(|()| file.seek(SeekFrom::Start(0)).map(|_| ()))
        .and_then(|()| file.write_all(&encoded))
        .and_then(|()| file.flush());
    if let Err(error) = stamped {
        tracing::debug!(path = %path.display(), %error, "could not record kernel lock holder");
    }
}

pub fn read_lock_holder(path: &Path) -> Option<LockHolderRecord> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

pub(crate) fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;

    #[test]
    fn a_second_handle_is_refused_until_the_first_closes() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("fence.lock");
        let open = || {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let first = open();
        assert!(try_lock_exclusive(&first).unwrap());
        record_lock_holder(&first, &path);
        let second = open();
        assert!(!try_lock_exclusive(&second).unwrap());
        // WHY: Windows refuses reads of a locked range, so only a unix contender can read the note.
        #[cfg(unix)]
        assert_eq!(
            read_lock_holder(&path).map(|record| record.pid),
            Some(std::process::id())
        );
        drop(first);
        assert!(try_lock_exclusive(&second).unwrap());
    }
}
