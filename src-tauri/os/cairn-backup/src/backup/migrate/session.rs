use std::io::Write;
use std::path::{Path, PathBuf};

use cairn_common::atomic_rename::rename_noreplace;
use cairn_common::home_retention::HOST_MOVE_DIR;
use cairn_common::installation_move::MovedSnapshot;
use cairn_storage::backup::manifest::GitSummary;
use serde::{Deserialize, Serialize};

use super::clear::changed_outside;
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

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Owned {
    pub path: PathBuf,
    device: u64,
    inode: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<GitSummary>,
}

impl Owned {
    fn new(path: &Path, held_at: &Path) -> Result<Self, String> {
        let (device, inode) = identity(held_at).map_err(at(held_at))?;
        Ok(Self {
            path: path.to_path_buf(),
            device,
            inode,
            repository: None,
        })
    }

    pub fn is_ours(&self) -> bool {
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
    copy: MovedSnapshot,
    stages: Vec<Owned>,
    placements: Vec<Owned>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct PlacedCopy {
    pub copy: MovedSnapshot,
    pub placements: Vec<Owned>,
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

pub(super) fn exists(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(at(path)(error)),
    }
}

// WHY: kept after the restore. Clearing a home that never started has to know what was placed outside
// it, and a restore that stopped before the move's record was written has to know which copy it placed.
pub(super) fn placed_file(home: &Path) -> PathBuf {
    home.join("state/move-placed.json")
}

pub(super) fn placed_copy(home: &Path) -> Result<Option<PlacedCopy>, String> {
    let path = placed_file(home);
    cairn_common::owner_only::read(&path)
        .map_err(at(&path))?
        .map(|bytes| {
            serde_json::from_slice(&bytes)
                .map_err(|error| format!("unreadable {}: {error}", path.display()))
        })
        .transpose()
}

pub fn restore_began(home: &Path) -> Result<bool, String> {
    Ok(exists(&home.join(HOST_MOVE_DIR))? || exists(&placed_file(home))?)
}

pub fn placed_snapshot(home: &Path) -> Result<Option<MovedSnapshot>, String> {
    Ok(placed_copy(home)?.map(|placed| placed.copy))
}

pub(super) fn remove(path: &Path) -> Result<(), String> {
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
    pub fn left_over(home: &Path) -> Result<Option<Self>, String> {
        let dir = home.join(HOST_MOVE_DIR);
        let bytes = match std::fs::read(dir.join(RECEIPT)) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(at(&dir)(error)),
        };
        let receipt: Receipt = serde_json::from_slice(&bytes)
            .map_err(|error| format!("unreadable {}: {error}", dir.display()))?;
        Ok(Some(Session { dir, receipt }))
    }

    pub fn placements(&self) -> &[Owned] {
        &self.receipt.placements
    }

    pub fn settle_earlier(
        home: &Path,
        copy: &MovedSnapshot,
        published: &Path,
    ) -> Result<Earlier, String> {
        let Some(mut session) = Self::left_over(home)? else {
            return Ok(Earlier::None);
        };
        if session.receipt.copy != *copy {
            return Err(format!(
                "{} holds an unfinished restore of another copy, {}. Abandon this move and clear this home, then start a new move",
                home.display(),
                session.receipt.copy.snapshot_id
            ));
        }
        if session.placed(published) {
            session.finish_published(home)?;
            return Ok(Earlier::Published);
        }
        session.undo_unchanged(home)?;
        Ok(Earlier::None)
    }

    // WHY: the directory gets its real name only once its receipt is inside, so
    // a crash before that cannot leave one a retry must refuse as foreign.
    pub fn begin(home: &Path, copy: &MovedSnapshot) -> Result<Self, String> {
        let mut session = Self::prepare(home, copy)?;
        let dir = home.join(HOST_MOVE_DIR);
        if let Err(error) = rename_noreplace(&session.dir, &dir) {
            remove(&session.dir)?;
            return Err(format!(
                "{} was not left by a restore that can be resumed ({error}); move it away first",
                dir.display()
            ));
        }
        session.dir = dir;
        Ok(session)
    }

    fn prepare(home: &Path, copy: &MovedSnapshot) -> Result<Self, String> {
        private_dir(home)?;
        let dir = home.join(format!("{HOST_MOVE_DIR}.{}", uuid::Uuid::new_v4().simple()));
        private(false).create(&dir).map_err(at(&dir))?;
        let session = Session {
            dir,
            receipt: Receipt {
                copy: copy.clone(),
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
        self.place_holding(staged, target, None)
    }

    pub fn place_repository(
        &mut self,
        staged: &Path,
        target: &Path,
        holds: &GitSummary,
    ) -> Result<(), String> {
        self.place_holding(staged, target, Some(holds.clone()))
    }

    fn place_holding(
        &mut self,
        staged: &Path,
        target: &Path,
        repository: Option<GitSummary>,
    ) -> Result<(), String> {
        let taken = || {
            format!(
                "{} already exists; nothing there was changed",
                target.display()
            )
        };
        if occupied(target) {
            return Err(taken());
        }
        self.receipt.placements.push(Owned {
            repository,
            ..Owned::new(target, staged)?
        });
        self.save()?;
        rename_noreplace(staged, target).map_err(|error| match error.kind() {
            std::io::ErrorKind::AlreadyExists => taken(),
            _ => at(target)(error),
        })?;
        #[cfg(any(test, feature = "test-utils"))]
        if let Ok(hook) = PLACE_HOOK.try_with(Clone::clone) {
            hook(target);
        }
        Ok(())
    }

    // WHY: between a stop and the next try, a person may have started to use a checkout that was placed.
    fn undo_unchanged(&mut self, home: &Path) -> Result<(), String> {
        let changed = changed_outside(home, &self.receipt.placements)?;
        if changed.is_empty() {
            return self.undo();
        }
        Err(format!(
            "Nothing was removed: {}. Move what you want to keep somewhere else, then try again",
            changed.join("; ")
        ))
    }

    pub fn undo(&mut self) -> Result<(), String> {
        for placed in self.receipt.placements.iter().rev() {
            placed.remove()?;
        }
        self.finish()
    }

    // WHY: the list is durable before the receipt goes, so there is no moment without a record of what
    // was placed.
    pub fn finish_published(&mut self, home: &Path) -> Result<(), String> {
        let path = placed_file(home);
        let list = serde_json::to_vec(&PlacedCopy {
            copy: self.receipt.copy.clone(),
            placements: self.receipt.placements.clone(),
        })
        .map_err(|error| error.to_string())?;
        cairn_common::owner_only::replace(&path, &list).map_err(at(&path))?;
        self.finish()
    }

    fn finish(&mut self) -> Result<(), String> {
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
        let copy = MovedSnapshot {
            snapshot_id: "20261211T070509Z-0a1b2c".into(),
            manifest_sha256: "a".repeat(64),
        };
        let database = home.join("cairn.db");

        let foreign = home.join(HOST_MOVE_DIR).join("theirs");
        std::fs::create_dir_all(foreign.parent().unwrap()).unwrap();
        std::fs::write(&foreign, "keep").unwrap();
        for _ in 0..2 {
            assert!(Session::settle_earlier(&home, &copy, &database).is_ok());
            assert!(Session::begin(&home, &copy).is_err());
            assert_eq!(std::fs::read_to_string(&foreign).unwrap(), "keep");
        }
        assert_eq!(std::fs::read_dir(&home).unwrap().count(), 1);
        std::fs::remove_dir_all(foreign.parent().unwrap()).unwrap();

        let unpublished = Session::prepare(&home, &copy).unwrap();
        let receipt = unpublished.dir.join(RECEIPT);
        std::fs::rename(&receipt, unpublished.dir.join("receipt.json.tmp")).unwrap();
        drop(unpublished);
        assert!(Session::settle_earlier(&home, &copy, &database).is_ok());

        let mut session = Session::begin(&home, &copy).unwrap();
        let ours = session.stage_beside(&temp.path().join("a")).unwrap();
        let swapped = session.stage_beside(&temp.path().join("b")).unwrap();
        std::fs::rename(&swapped, temp.path().join("moved-away")).unwrap();
        std::fs::create_dir(&swapped).unwrap();
        std::fs::write(swapped.join("theirs"), "keep").unwrap();
        drop(session);
        let changed = MovedSnapshot {
            manifest_sha256: "b".repeat(64),
            ..copy.clone()
        };
        let refusal = Session::settle_earlier(&home, &changed, &database)
            .err()
            .unwrap();
        assert!(refusal.contains("another copy"), "{refusal}");
        assert!(ours.exists());
        assert!(Session::settle_earlier(&home, &copy, &database).is_ok());
        assert!(!ours.exists());
        assert!(!home.join(HOST_MOVE_DIR).exists());
        assert_eq!(
            std::fs::read_to_string(swapped.join("theirs")).unwrap(),
            "keep"
        );
    }
}
