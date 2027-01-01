use super::{VoiceError, VoiceResult};
use cairn_common::kernel_lock::{record_lock_holder, try_lock_exclusive};
use std::fs::{File, OpenOptions};
use std::path::Path;

pub(crate) struct OwnerLock {
    _file: File,
}

// WHY: the lock sits beside `voice/`, not inside it: removing voice deletes that directory, and a
// lock on an unlinked file would let a second host claim a new one.
pub(crate) fn claim(data_dir: &Path) -> VoiceResult<OwnerLock> {
    let path = data_dir.join("voice.lock");
    let failed = |error: std::io::Error| {
        VoiceError::Install(format!("could not lock {}: {error}", path.display()))
    };
    std::fs::create_dir_all(data_dir).map_err(failed)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(failed)?;
    if !try_lock_exclusive(&file).map_err(failed)? {
        return Err(VoiceError::InUse);
    }
    record_lock_holder(&file, &path);
    Ok(OwnerLock { _file: file })
}
