use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use cairn_common::owner_only;

use crate::media::{Media, MediaError, Step};

// WHY: the file is private before its first byte and takes its name only once it has been checked, so no other account can read a token and no half-written image looks finished.
pub fn save(
    media: &Media,
    path: &Path,
    cancelled: &AtomicBool,
    progress: impl FnMut(Step, u64, u64),
) -> Result<(), MediaError> {
    let (Some(folder), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(io::Error::other("the path names no file").into());
    };
    let staged = folder.join(format!(
        ".{}.{}.partial",
        name.to_string_lossy(),
        std::process::id()
    ));
    let mut file = owner_only::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&staged)?;
    let saved = owner_only::check(&staged)
        .map_err(MediaError::from)
        .and_then(|()| media.write(&mut file, false, cancelled, progress))
        .and_then(|()| Ok(file.sync_all()?))
        .and_then(|()| Ok(std::fs::rename(&staged, path)?));
    if saved.is_err() {
        let _ = std::fs::remove_file(&staged);
    }
    saved
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::volume::tests::seed;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::Ordering;

    fn mode(path: &Path) -> u32 {
        path.symlink_metadata().unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn the_image_is_private_while_it_is_written_and_afterwards() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("setup.img");
        std::fs::write(&path, "an older file anyone can read").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let media = Media::seed_only(&seed()).unwrap();
        let mut seen = 0;
        save(&media, &path, &AtomicBool::new(false), |_, _, _| {
            for entry in std::fs::read_dir(folder.path()).unwrap() {
                let entry = entry.unwrap().path();
                if entry != path {
                    assert_eq!(mode(&entry), 0o600);
                    seen += 1;
                }
            }
        })
        .unwrap();
        assert!(seen > 0);
        assert_eq!(mode(&path), 0o600);
        assert_eq!(path.metadata().unwrap().len(), media.length());
        assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_cancelled_image_leaves_nothing_behind() {
        let folder = tempfile::tempdir().unwrap();
        let media = Media::seed_only(&seed()).unwrap();
        let cancelled = AtomicBool::new(false);
        let saved = save(
            &media,
            &folder.path().join("setup.img"),
            &cancelled,
            |_, _, _| cancelled.store(true, Ordering::SeqCst),
        );
        assert!(matches!(saved, Err(MediaError::Cancelled)));
        assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 0);
    }
}
