use cairn_core_base::storage::LocalDb;

use super::{
    cas,
    owner::{self, ScratchOwner},
};
use crate::orchestrator::Orchestrator;

pub const INLINE_READ_MAX: u64 = 4 << 20;

pub struct Snapshot {
    pub head_seq: Option<u64>,
    pub head_bytes: u64,
    pub ceiling_bytes: u64,
    pub body: SnapshotBody,
}

pub enum SnapshotBody {
    NeverOpened,
    OpenEmpty,
    Listing(Vec<Entry>),
    File(Entry, Option<Vec<u8>>),
    Missing,
}

pub struct Entry {
    pub path: Vec<u8>,
    pub size: u64,
    pub mode: u32,
    pub private: bool,
    pub digest: String,
}

impl Entry {
    pub fn is_symlink(&self) -> bool {
        self.mode == cairn_codec::scratch_tree::SYMLINK_MODE
    }
}

pub async fn read(
    orch: &Orchestrator,
    db: &LocalDb,
    owner: &ScratchOwner,
    path: &[String],
    may_read_private: bool,
) -> Result<Snapshot, String> {
    let ceiling_bytes = owner::ceiling_bytes(orch, &owner.project_id).await?;
    let Some(initial) = owner::synced_head(orch, db, owner).await? else {
        return Ok(Snapshot {
            head_seq: None,
            head_bytes: 0,
            ceiling_bytes,
            body: SnapshotBody::NeverOpened,
        });
    };
    let lock = orch.object_plane.scratch.lock(&initial.id);
    let _held = lock.lock().await;
    let current = owner::synced_head(orch, db, owner).await?;
    let Some(mut head) = current else {
        return Ok(Snapshot {
            head_seq: None,
            head_bytes: 0,
            ceiling_bytes,
            body: SnapshotBody::NeverOpened,
        });
    };
    if initial.id != head.id {
        return Err("The scratch owner reopened while reading; read the address again.".into());
    }

    let head_seq = Some(head.head_seq);
    let head_bytes = head.head_bytes;
    let body = if head.head_identity().is_none() {
        SnapshotBody::OpenEmpty
    } else {
        let tree = cas::ensure(orch, &mut head).await?;
        read_tree(orch, &tree, path.join("/").as_bytes(), may_read_private).await?
    };
    let current = owner::synced_head(orch, db, owner).await?;
    if current.is_none_or(|current| current.id != head.id) {
        return Err("The scratch owner reopened while reading; read the address again.".into());
    }
    Ok(Snapshot {
        head_seq,
        head_bytes,
        ceiling_bytes,
        body,
    })
}

async fn read_tree(
    orch: &Orchestrator,
    tree: &cairn_core_base::node_scratch::merge::Tree,
    path: &[u8],
    may_read_private: bool,
) -> Result<SnapshotBody, String> {
    let mut listing = Vec::new();
    for (raw, blob) in tree {
        let exact = raw.as_slice() == path;
        if !exact
            && !path.is_empty()
            && !raw
                .strip_prefix(path)
                .is_some_and(|tail| tail.starts_with(b"/"))
        {
            continue;
        }
        let entry = Entry {
            path: raw.clone(),
            size: blob.size,
            mode: blob.mode,
            private: blob.private,
            digest: blob.oid.clone(),
        };
        if exact {
            check_private(&entry, may_read_private)?;
            let bytes = if entry.size <= INLINE_READ_MAX {
                Some(
                    cas::get_bytes(orch, &entry.digest, entry.size)
                        .await?
                        .to_vec(),
                )
            } else {
                None
            };
            return Ok(SnapshotBody::File(entry, bytes));
        }
        listing.push(entry);
    }
    if listing.is_empty() && !path.is_empty() {
        return Ok(SnapshotBody::Missing);
    }
    Ok(SnapshotBody::Listing(listing))
}

fn check_private(entry: &Entry, may_read_private: bool) -> Result<(), String> {
    if entry.private && !may_read_private {
        return Err("Scratch access refused: this file is private (0600); only the owner, its tasks, and the operator can read its contents.".into());
    }
    Ok(())
}

pub struct PinnedFile {
    pub entry: Entry,
    _held: tokio::sync::OwnedMutexGuard<()>,
}

pub async fn pin_file(
    orch: &Orchestrator,
    db: &LocalDb,
    owner: &ScratchOwner,
    raw_path: &[u8],
    may_read_private: bool,
) -> Result<PinnedFile, String> {
    let (held, mut head) = lock_source(orch, db, owner).await?;
    let tree = cas::ensure(orch, &mut head).await?;
    let entry = file_entry(&tree, raw_path, may_read_private)?;
    Ok(PinnedFile { entry, _held: held })
}

pub async fn preview_file_size(
    orch: &Orchestrator,
    db: &LocalDb,
    owner: &ScratchOwner,
    raw_path: &[u8],
    may_read_private: bool,
) -> Result<u64, String> {
    let (_held, head) = lock_source(orch, db, owner).await?;
    let tree = cas::preview_tree(orch, &head).await?;
    Ok(file_entry(&tree, raw_path, may_read_private)?.size)
}

async fn lock_source(
    orch: &Orchestrator,
    db: &LocalDb,
    owner: &ScratchOwner,
) -> Result<(tokio::sync::OwnedMutexGuard<()>, owner::NodeScratch), String> {
    let lookup = || owner::synced_head(orch, db, owner);
    let unopened = || {
        format!(
            "the scratch of {} is closed or has not been opened",
            owner.uri
        )
    };
    let initial = lookup().await?.ok_or_else(unopened)?;
    let held = orch
        .object_plane
        .scratch
        .lock(&initial.id)
        .lock_owned()
        .await;
    let head = lookup().await?.ok_or_else(unopened)?;
    if initial.id != head.id {
        return Err("The scratch owner reopened while reading; read the address again.".into());
    }
    Ok((held, head))
}

fn file_entry(
    tree: &cairn_core_base::node_scratch::merge::Tree,
    raw_path: &[u8],
    may_read_private: bool,
) -> Result<Entry, String> {
    let blob = tree
        .get(raw_path)
        .ok_or("the source must name an existing scratch file")?;
    let entry = Entry {
        path: raw_path.to_vec(),
        size: blob.size,
        mode: blob.mode,
        private: blob.private,
        digest: blob.oid.clone(),
    };
    check_private(&entry, may_read_private)?;
    if entry.is_symlink() {
        return Err("the source is a symlink, not a scratch file".into());
    }
    Ok(entry)
}
