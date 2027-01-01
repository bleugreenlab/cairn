use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::time::{Duration, Instant};

fn lock_path(home: &Path) -> PathBuf {
    home.join("state/started-programs.lock")
}

// WHY: every program this process starts inherits the open file, and with it the lock, so the lock
// comes free only when this process and all of them have ended. A new process group, a new session
// and a cleared environment do not escape it; closing inherited files does,
// and the terminal library closes them for everything it starts.
pub struct Mark {
    #[cfg(unix)]
    _file: std::fs::File,
}

#[cfg(unix)]
pub fn mark(home: &Path) -> std::io::Result<Mark> {
    use std::os::fd::AsRawFd;

    let path = lock_path(home);
    if let Some(state) = path.parent() {
        std::fs::create_dir_all(state)?;
    }
    // WHY: agents' commands inherit the file too, so the handle they get must not be writable.
    drop(
        crate::owner_only::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?,
    );
    let file = crate::owner_only::options().read(true).open(&path)?;
    // SAFETY: both calls take plain integers and a descriptor `file` keeps open.
    let marked = unsafe {
        libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) == 0
            && libc::fcntl(file.as_raw_fd(), libc::F_SETFD, 0) == 0
    };
    if !marked {
        return Err(std::io::Error::last_os_error());
    }
    Ok(Mark { _file: file })
}

#[cfg(not(unix))]
pub fn mark(_home: &Path) -> std::io::Result<Mark> {
    Ok(Mark {})
}

// WHY: while this is held, no ordinary start can mark the home, so nothing new can begin in it.
pub struct AllEnded {
    #[cfg(unix)]
    _file: std::fs::File,
}

#[cfg(unix)]
fn all_ended(path: &Path) -> Result<Option<AllEnded>, String> {
    let unclear = |error: std::io::Error| {
        format!(
            "It cannot be told whether something Cairn started earlier is still running: {}: {error}",
            path.display()
        )
    };
    let file = crate::owner_only::options()
        .read(true)
        .open(path)
        .map_err(unclear)?;
    let free = crate::kernel_lock::try_lock_exclusive(&file).map_err(unclear)?;
    Ok(free.then_some(AllEnded { _file: file }))
}

#[cfg(unix)]
pub fn wait_until_ended(home: &Path, limit: Duration) -> Result<AllEnded, String> {
    let path = lock_path(home);
    let deadline = Instant::now() + limit;
    loop {
        if let Some(ended) = all_ended(&path)? {
            return Ok(ended);
        }
        if Instant::now() >= deadline {
            let program = match crate::lock_proof::lock_holder(&path) {
                Ok(Some(holder)) => format!("{} (process {})", holder.command, holder.pid),
                Ok(None) => "a program that could not be named".into(),
                Err(error) => format!("a program that could not be named ({error})"),
            };
            return Err(format!(
                "Something Cairn started before it went quiet is still running: {program}. It could change files after they are copied, and that change would be lost. End that program, or restart this machine, then try again"
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(not(unix))]
pub fn wait_until_ended(_home: &Path, _limit: std::time::Duration) -> Result<AllEnded, String> {
    Err(
        "On this system Cairn cannot tell whether something it started earlier is still running"
            .into(),
    )
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::test_child::TestChild;
    use std::process::{Command, Stdio};

    const SHORT: Duration = Duration::from_millis(300);

    #[test]
    fn a_program_that_outlives_its_starter_is_waited_for_and_named() {
        let home = tempfile::tempdir().unwrap();
        let unclear = wait_until_ended(home.path(), SHORT).err().unwrap();
        assert!(unclear.contains("cannot be told"), "{unclear}");

        let first = mark(home.path()).unwrap();
        let second = mark(home.path()).unwrap();
        let child = TestChild::spawn(
            Command::new("/bin/sleep")
                .arg("60")
                .env_clear()
                .stdin(Stdio::null()),
        );
        drop((first, second));
        let refusal = wait_until_ended(home.path(), SHORT).err().unwrap();
        assert!(
            refusal.contains(&format!("sleep (process {})", child.id())),
            "{refusal}"
        );
        drop(child);
        let ended = wait_until_ended(home.path(), Duration::from_secs(5)).unwrap();
        assert!(
            mark(home.path()).is_err(),
            "nothing starts while it is held"
        );
        drop(ended);
        mark(home.path()).unwrap();
    }
}
