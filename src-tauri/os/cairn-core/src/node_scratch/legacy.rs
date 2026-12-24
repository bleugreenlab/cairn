use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_codec::scratch_tree::ScratchRepo;
use cairn_core_base::node_scratch::{merge::Tree, store};
use cairn_db::turso::params;

use super::{cas, owner::NodeScratch};
use crate::orchestrator::Orchestrator;

pub(super) fn path(config: &Path, project: &str, scratch: &str) -> PathBuf {
    store::store_path(config, project, scratch).with_extension("legacy.git")
}

pub(super) fn retire_original(
    config: &Path,
    project: &str,
    scratch: &str,
    keep_projection: bool,
) -> Result<(), String> {
    let source = store::store_path(config, project, scratch);
    if !keep_projection {
        return store::delete(&source);
    }
    let destination = path(config, project, scratch);
    match std::fs::rename(&source, &destination) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "retire scratch store {}: {error}",
            source.display()
        )),
    }
}

pub(super) fn delete(config: &Path, project: &str, scratch: &str) -> Result<(), String> {
    store::delete(&store::store_path(config, project, scratch))?;
    store::delete(&path(config, project, scratch))
}

pub(super) fn open(config: &Path, project: &str, scratch: &str) -> Result<ScratchRepo, String> {
    let repo = ScratchRepo::bare(path(config, project, scratch));
    repo.ensure()?;
    Ok(repo)
}

pub(super) async fn needs_projection(orch: &Orchestrator, scratch: &NodeScratch) -> bool {
    let Some(head) = scratch.head_commit.clone() else {
        return scratch.head_seq != 0;
    };
    let repo = ScratchRepo::bare(path(&orch.config_dir, &scratch.project_id, &scratch.id));
    !tokio::task::spawn_blocking(move || repo.has_commit(&head))
        .await
        .unwrap_or(false)
}

pub(super) async fn project(
    orch: &Orchestrator,
    scratch: &mut NodeScratch,
    tree: &Tree,
) -> Result<Option<String>, String> {
    if !needs_projection(orch, scratch).await {
        return Ok(scratch.head_commit.clone());
    }
    let repo = open(&orch.config_dir, &scratch.project_id, &scratch.id)?;
    let mut known = BTreeMap::<String, String>::new();
    let mut projected = Tree::new();
    for (path, blob) in tree {
        let mut blob = blob.clone();
        let oid = if let Some(oid) = known.get(&blob.oid) {
            oid.clone()
        } else {
            let bytes = cas::get_bytes(orch, &blob.oid, blob.size).await?;
            let repo = repo.clone();
            let oid = tokio::task::spawn_blocking(move || store::write_blob(&repo, &bytes))
                .await
                .map_err(|error| error.to_string())??;
            known.insert(blob.oid.clone(), oid.clone());
            oid
        };
        blob.oid = oid;
        projected.insert(path.clone(), blob);
    }
    let head_bytes = scratch.head_bytes;
    let commit = tokio::task::spawn_blocking(move || {
        let commit = store::commit(&repo, &projected)?;
        store::maintain(&repo, Some(&commit), head_bytes)?;
        Ok::<_, String>(commit)
    })
    .await
    .map_err(|error| error.to_string())??;
    record_projection(orch, scratch, &commit).await?;
    Ok(Some(commit))
}

pub(super) async fn record_projection(
    orch: &Orchestrator,
    scratch: &mut NodeScratch,
    commit: &str,
) -> Result<(), String> {
    let changed = orch
        .db
        .local
        .execute(
            "UPDATE node_scratches SET head_commit=?4
         WHERE id=?1 AND head_seq=?2 AND manifest_digest IS ?3 AND closed_at IS NULL",
            params![
                scratch.id.as_str(),
                scratch.head_seq as i64,
                scratch.manifest_digest.as_deref(),
                commit
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
    if changed != 1 {
        return Err("scratch head changed while preparing its legacy projection".into());
    }
    scratch.head_commit = Some(commit.to_owned());
    Ok(())
}
