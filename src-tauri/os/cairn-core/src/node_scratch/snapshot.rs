use cairn_codec::scratch_tree::ScratchRepo;
use cairn_core_base::node_scratch::store;
use cairn_core_base::storage::LocalDb;

use super::owner::{self, ScratchOwner};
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
    let ceiling_bytes = owner::ceiling_bytes(orch, &owner.project_id).await;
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
    let Some(head) = current else {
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
    let body = if let Some(commit) = head.head_commit {
        let repo = ScratchRepo::bare(store::store_path(
            &orch.config_dir,
            &head.project_id,
            &head.id,
        ));
        let path = path.join("/").into_bytes();
        let result =
            tokio::task::spawn_blocking(move || read_tree(&repo, &commit, &path, may_read_private))
                .await
                .map_err(|error| format!("Reading the scratch snapshot failed: {error}"))?;
        let current = owner::synced_head(orch, db, owner).await?;
        if current.is_none_or(|current| current.id != head.id) {
            return Err("The scratch owner reopened while reading; read the address again.".into());
        }
        result?
    } else {
        SnapshotBody::OpenEmpty
    };
    Ok(Snapshot {
        head_seq,
        head_bytes,
        ceiling_bytes,
        body,
    })
}

fn read_tree(
    repo: &ScratchRepo,
    commit: &str,
    path: &[u8],
    may_read_private: bool,
) -> Result<SnapshotBody, String> {
    let tree = store::tree(repo, Some(commit))?;
    let mut listing = Vec::new();
    for (raw, blob) in tree {
        let exact = raw == path;
        if !exact
            && !path.is_empty()
            && !raw
                .strip_prefix(path)
                .is_some_and(|tail| tail.starts_with(b"/"))
        {
            continue;
        }
        let entry = Entry {
            path: raw,
            size: blob.size,
            mode: blob.mode,
            private: blob.private,
            digest: blob.oid,
        };
        if exact {
            if entry.private && !may_read_private {
                return Err("Scratch access refused: this file is private (0600); only the owner, its tasks, and the operator can read its contents.".into());
            }
            let bytes = if entry.size <= INLINE_READ_MAX {
                Some(repo.run(["cat-file", "blob", &entry.digest], None)?)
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
