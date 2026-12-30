use std::cell::Cell;
use std::fs::{File, OpenOptions};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);

thread_local! {
    static HELD: Cell<bool> = const { Cell::new(false) };
}

pub struct CatalogGuard {
    file: File,
    _not_send: PhantomData<*const ()>,
}

impl Drop for CatalogGuard {
    fn drop(&mut self) {
        // WHY: Explicit unlock releases the lock even if a concurrent fork inherited the descriptor.
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: The file owns the descriptor throughout flock.
            unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
        }
        HELD.with(|held| held.set(false));
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
fn lock_path() -> PathBuf {
    let home = cairn_common::paths::os_home_dir().unwrap_or_else(std::env::temp_dir);
    home.join(format!(
        ".cairn-mcp-catalog-{}.lock",
        cairn_common::paths::env_str()
    ))
}

#[cfg(any(test, feature = "test-utils"))]
fn lock_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "cairn-test-mcp-catalog-{}.lock",
        std::process::id()
    ))
}

pub fn acquire() -> Result<CatalogGuard, String> {
    acquire_at(&lock_path(), ACQUIRE_TIMEOUT)
}

fn acquire_at(path: &Path, timeout: Duration) -> Result<CatalogGuard, String> {
    if HELD.with(Cell::get) {
        return Err("MCP catalog lock is already held by this thread".to_string());
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| {
            format!(
                "Failed to open the MCP catalog lock {}: {e}",
                path.display()
            )
        })?;
    let deadline = Instant::now() + timeout;
    let mut backoff = Duration::from_millis(1);
    loop {
        match cairn_common::kernel_lock::try_lock_exclusive(&file) {
            Ok(true) => {
                HELD.with(|held| held.set(true));
                return Ok(CatalogGuard {
                    file,
                    _not_send: PhantomData,
                });
            }
            Ok(false) if Instant::now() < deadline => {
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_millis(50));
            }
            Ok(false) => {
                return Err("Timed out waiting for another MCP catalog change to finish".to_string())
            }
            Err(e) => return Err(format!("Failed to lock the MCP catalog: {e}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_holder_waits_and_then_times_out() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.lock");
        let first = acquire_at(&path, Duration::from_millis(10)).unwrap();
        let contender = std::thread::spawn({
            let path = path.clone();
            move || acquire_at(&path, Duration::from_millis(30)).map(drop)
        });
        assert!(contender.join().unwrap().is_err());
        drop(first);
        let contender =
            std::thread::spawn(move || acquire_at(&path, Duration::from_secs(5)).map(drop));
        assert!(contender.join().unwrap().is_ok());
    }

    #[test]
    fn re_entry_on_one_thread_fails_fast_instead_of_waiting_on_itself() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.lock");
        let held = acquire_at(&path, Duration::from_secs(5)).unwrap();
        let started = Instant::now();
        assert!(acquire_at(&path, Duration::from_secs(5)).is_err());
        assert!(started.elapsed() < Duration::from_secs(1));
        drop(held);
        assert!(acquire_at(&path, Duration::from_secs(5)).is_ok());
    }
}
