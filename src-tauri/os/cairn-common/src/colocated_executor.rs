use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub const OFF_FILENAME: &str = "no-colocated-executor";

const OFF_NOTE: &str = "cairn-orch on this host starts no executor of its own.\n\
    Turn it back on with `cairn-orch install --no-colocated-executor=false`.\n";

pub fn off_path(home: &Path) -> PathBuf {
    home.join(OFF_FILENAME)
}

// WHY: presence alone decides, and an entry that cannot be examined counts as present: starting an
// executor by mistake would run agent commands in the account that holds the secret store's key.
pub fn is_off(home: &Path) -> bool {
    match std::fs::symlink_metadata(off_path(home)) {
        Ok(_) => true,
        Err(error) => error.kind() != ErrorKind::NotFound,
    }
}

pub fn record(home: &Path, off: bool) -> Result<(), String> {
    let path = off_path(home);
    if off {
        std::fs::create_dir_all(home)
            .map_err(|error| format!("create {}: {error}", home.display()))?;
        return std::fs::write(&path, OFF_NOTE)
            .map_err(|error| format!("write {}: {error}", path.display()));
    }
    match std::fs::remove_file(&path) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(format!("remove {}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_recorded_choice_stands_until_it_is_reversed() {
        let home = tempfile::tempdir().unwrap();
        assert!(!is_off(home.path()));
        record(home.path(), true).unwrap();
        record(home.path(), true).unwrap();
        assert!(is_off(home.path()));
        record(home.path(), false).unwrap();
        record(home.path(), false).unwrap();
        assert!(!is_off(home.path()));
    }

    #[test]
    fn an_entry_that_is_not_a_readable_file_still_reads_as_off() {
        let home = tempfile::tempdir().unwrap();
        std::fs::create_dir(off_path(home.path())).unwrap();
        assert!(is_off(home.path()));

        #[cfg(unix)]
        {
            let home = tempfile::tempdir().unwrap();
            std::os::unix::fs::symlink("missing", off_path(home.path())).unwrap();
            assert!(is_off(home.path()));
        }

        let not_a_home = home.path().join("file");
        std::fs::write(&not_a_home, "").unwrap();
        #[cfg(unix)]
        assert!(is_off(&not_a_home));
    }
}
