use std::io::Write;
use std::path::{Path, PathBuf};

use cairn_common::home_retention::HOST_MOVE_DIR;
use cairn_storage::backup::id::SnapshotId;
use serde::{Deserialize, Serialize};

use super::paths::occupied;

const RECEIPT: &str = "receipt.json";

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub type PlaceHook = std::sync::Arc<dyn Fn(&Path) + Send + Sync>;

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    #[doc(hidden)]
    pub static PLACE_HOOK: PlaceHook;
}

#[derive(Serialize, Deserialize)]
struct Owned {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Owned {
    fn new(path: &Path, held_at: &Path) -> Result<Self, String> {
        let (device, inode) = identity(held_at).map_err(at(held_at))?;
        Ok(Self {
            path: path.to_path_buf(),
            device,
            inode,
        })
    }

    fn is_ours(&self) -> bool {
        identity(&self.path).ok() == Some((self.device, self.inode))
    }

    fn remove(&self) -> Result<(), String> {
        if self.is_ours() {
            remove(&self.path)?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    move_id: String,
    stages: Vec<Owned>,
    placements: Vec<Owned>,
}

pub(super) struct Session {
    dir: PathBuf,
    receipt: Receipt,
}

fn at(path: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |error| format!("{}: {error}", path.display())
}

#[cfg(unix)]
fn identity(path: &Path) -> std::io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path).map(|meta| (meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn identity(_path: &Path) -> std::io::Result<(u64, u64)> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "a home can only be moved onto macOS or Linux",
    ))
}

fn private(recursive: bool) -> std::fs::DirBuilder {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
}

fn private_dir(path: &Path) -> Result<(), String> {
    private(true).create(path).map_err(at(path))
}

fn remove(path: &Path) -> Result<(), String> {
    let removed = match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) => Err(error),
    };
    match removed {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(at(path)(error)),
        _ => Ok(()),
    }
}

#[derive(PartialEq, Eq)]
pub(super) enum Earlier {
    None,
    Published,
}

impl Session {
    pub fn settle_earlier(
        home: &Path,
        move_id: &SnapshotId,
        published: &Path,
    ) -> Result<Earlier, String> {
        let dir = home.join(HOST_MOVE_DIR);
        let bytes = match std::fs::read(dir.join(RECEIPT)) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Earlier::None),
            Err(error) => return Err(at(&dir)(error)),
        };
        let receipt: Receipt = serde_json::from_slice(&bytes)
            .map_err(|error| format!("unreadable {}: {error}", dir.display()))?;
        if receipt.move_id != move_id.as_str() {
            return Err(format!(
                "{} holds an unfinished restore of another move, {}",
                home.display(),
                receipt.move_id
            ));
        }
        let mut session = Session { dir, receipt };
        if session.placed(published) {
            session.finish()?;
            return Ok(Earlier::Published);
        }
        session.undo()?;
        Ok(Earlier::None)
    }

    // WHY: the directory gets its real name only once its receipt is inside, so
    // a crash before that cannot leave one a retry must refuse as foreign.
    pub fn begin(home: &Path, move_id: &SnapshotId) -> Result<Self, String> {
        let mut session = Self::prepare(home, move_id)?;
        let dir = home.join(HOST_MOVE_DIR);
        if let Err(error) = std::fs::rename(&session.dir, &dir) {
            remove(&session.dir)?;
            return Err(format!(
                "{} was not left by a restore that can be resumed ({error}); move it away first",
                dir.display()
            ));
        }
        session.dir = dir;
        Ok(session)
    }

    fn prepare(home: &Path, move_id: &SnapshotId) -> Result<Self, String> {
        private_dir(home)?;
        let dir = home.join(format!("{HOST_MOVE_DIR}.{}", uuid::Uuid::new_v4().simple()));
        private(false).create(&dir).map_err(at(&dir))?;
        let session = Session {
            dir,
            receipt: Receipt {
                move_id: move_id.to_string(),
                stages: Vec::new(),
                placements: Vec::new(),
            },
        };
        session.save()?;
        Ok(session)
    }

    fn placed(&self, target: &Path) -> bool {
        self.receipt
            .placements
            .iter()
            .any(|placed| placed.path == target && placed.is_ours())
    }

    fn save(&self) -> Result<(), String> {
        let path = self.dir.join(RECEIPT);
        let staged = self.dir.join("receipt.json.tmp");
        let body = serde_json::to_vec(&self.receipt).map_err(|error| error.to_string())?;
        std::fs::File::create(&staged)
            .and_then(|mut file| file.write_all(&body).and_then(|()| file.sync_all()))
            .and_then(|()| std::fs::rename(&staged, &path))
            .map_err(at(&path))
    }

    pub fn work(&self, name: &str) -> Result<PathBuf, String> {
        let path = self.dir.join(name);
        private_dir(&path)?;
        Ok(path)
    }

    pub fn stage_beside(&mut self, target: &Path) -> Result<PathBuf, String> {
        let parent = target
            .parent()
            .ok_or_else(|| format!("{} has no parent", target.display()))?;
        let name = target.file_name().unwrap_or_default().to_string_lossy();
        std::fs::create_dir_all(parent).map_err(at(parent))?;
        let stage = parent.join(format!(
            ".{name}.cairn-move-{}",
            uuid::Uuid::new_v4().simple()
        ));
        private(false).create(&stage).map_err(at(&stage))?;
        self.receipt.stages.push(Owned::new(&stage, &stage)?);
        self.save()?;
        Ok(stage)
    }

    pub fn place(&mut self, staged: &Path, target: &Path) -> Result<(), String> {
        if occupied(target) {
            return Err(format!(
                "{} already exists; nothing there was changed",
                target.display()
            ));
        }
        self.receipt.placements.push(Owned::new(target, staged)?);
        self.save()?;
        std::fs::rename(staged, target).map_err(at(target))?;
        #[cfg(any(test, feature = "test-utils"))]
        if let Ok(hook) = PLACE_HOOK.try_with(Clone::clone) {
            hook(target);
        }
        Ok(())
    }

    pub fn undo(&mut self) -> Result<(), String> {
        for placed in self.receipt.placements.iter().rev() {
            placed.remove()?;
        }
        self.finish()
    }

    pub fn finish(&mut self) -> Result<(), String> {
        for stage in &self.receipt.stages {
            stage.remove()?;
        }
        remove(&self.dir)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn recovery_removes_only_directories_the_restore_created() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home");
        let move_id = SnapshotId::parse("20261211T070509Z-0a1b2c").unwrap();
        let database = home.join("cairn.db");

        let foreign = home.join(HOST_MOVE_DIR).join("theirs");
        std::fs::create_dir_all(foreign.parent().unwrap()).unwrap();
        std::fs::write(&foreign, "keep").unwrap();
        for _ in 0..2 {
            assert!(Session::settle_earlier(&home, &move_id, &database).is_ok());
            assert!(Session::begin(&home, &move_id).is_err());
            assert_eq!(std::fs::read_to_string(&foreign).unwrap(), "keep");
        }
        assert_eq!(std::fs::read_dir(&home).unwrap().count(), 1);
        std::fs::remove_dir_all(foreign.parent().unwrap()).unwrap();

        let unpublished = Session::prepare(&home, &move_id).unwrap();
        let receipt = unpublished.dir.join(RECEIPT);
        std::fs::rename(&receipt, unpublished.dir.join("receipt.json.tmp")).unwrap();
        drop(unpublished);
        assert!(Session::settle_earlier(&home, &move_id, &database).is_ok());

        let mut session = Session::begin(&home, &move_id).unwrap();
        let ours = session.stage_beside(&temp.path().join("a")).unwrap();
        let swapped = session.stage_beside(&temp.path().join("b")).unwrap();
        std::fs::rename(&swapped, temp.path().join("moved-away")).unwrap();
        std::fs::create_dir(&swapped).unwrap();
        std::fs::write(swapped.join("theirs"), "keep").unwrap();
        drop(session);
        assert!(Session::settle_earlier(&home, &move_id, &database).is_ok());
        assert!(!ours.exists());
        assert!(!home.join(HOST_MOVE_DIR).exists());
        assert_eq!(
            std::fs::read_to_string(swapped.join("theirs")).unwrap(),
            "keep"
        );
    }
}
