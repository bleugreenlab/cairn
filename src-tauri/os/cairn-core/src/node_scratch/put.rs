//! Files the runner writes into a node's scratch itself.
//!
//! A door that runs on the host can make data its caller works on next (the
//! embed door's vectors). A put lands that data in the node's scratch the way
//! a machine's write-back does, with the runner as the writer: under the
//! scratch's write lock it folds the files into the head through the same
//! merge and ceiling, commits, and advances the head by compare-and-swap. The
//! node's next batch, terminal or REPL brings the files into `$TMPDIR` on
//! whatever machine it runs; work already running sees them as it sees
//! another machine's writes, from its next sync on.

use std::collections::{BTreeMap, BTreeSet};

use cairn_codec::scratch_tree::ScratchRepo;
use cairn_common::executor_paths::is_portable_node_scratch_path;
use cairn_common::executor_protocol::{
    ScratchBlob, ScratchChange, ScratchPath, ScratchRefusal, NODE_SCRATCH_MAX_FILE_BYTES,
};
use cairn_db::turso::params;

use super::{owner, report};
use crate::orchestrator::Orchestrator;
use cairn_core_base::node_scratch::{merge, store};

/// A regular file's Git mode.
const FILE_MODE: u32 = 0o100644;

/// One file to put, at a `/`-separated path relative to the scratch root.
pub struct PutFile {
    pub path: String,
    pub bytes: Vec<u8>,
}

/// Put `files` into scratch `scratch_id`, refused by name past the project's
/// ceiling (a refusal moves nothing). `writer` names the runner-side writer:
/// the next batch's sync line names it as where the head came from, and a
/// conflict name ends with it, so it must be a single path segment.
pub async fn put(
    orch: &Orchestrator,
    scratch_id: &str,
    files: Vec<PutFile>,
    writer: &str,
) -> Result<(), String> {
    let lock = orch.object_plane.scratch.lock(scratch_id);
    let _held = lock.lock().await;
    let scratch = load_open(orch, scratch_id).await?;
    let ceiling = owner::ceiling_bytes(orch, &scratch.project_id).await;
    let config_dir = orch.config_dir.clone();
    let folding = {
        let scratch = scratch.clone();
        let writer = writer.to_owned();
        tokio::task::spawn_blocking(move || {
            let repo = store::open(&config_dir, &scratch.project_id, &scratch.id)?;
            let head = store::tree(&repo, scratch.head_commit.as_deref())?;
            let mut changes = Vec::with_capacity(files.len());
            for file in files {
                let path = file.path.into_bytes();
                changes.push(ScratchChange {
                    // The head's own entry as the base: only this put changes
                    // the path, so the merge applies it.
                    base: head.get(&path).cloned(),
                    new: Some(ScratchBlob {
                        oid: store::write_blob(&repo, &file.bytes)?,
                        mode: FILE_MODE,
                        size: file.bytes.len() as u64,
                        private: false,
                    }),
                    path: ScratchPath(path),
                });
            }
            let plan = merge::plan(&head, &changes, &writer);
            if let Some(refusal) =
                merge::refusal(&plan, scratch.head_bytes, ceiling, &scratch.owner_uri)
            {
                return Err(refusal_text(&refusal));
            }
            let commit = match (&scratch.head_commit, plan.changed) {
                (Some(head), false) => head.clone(),
                _ => store::commit(&repo, &plan.result)?,
            };
            Ok((commit, plan.merged_bytes, plan.added_bytes(&head)))
        })
    };
    let (head, head_bytes, added) = folding
        .await
        .map_err(|error| format!("the scratch put failed: {error}"))??;
    publish(orch, scratch, head, head_bytes, added, writer, false).await
}

async fn load_open(orch: &Orchestrator, scratch_id: &str) -> Result<owner::NodeScratch, String> {
    match owner::load(&orch.db.local, scratch_id).await {
        Ok(Some(scratch)) if scratch.closed_at.is_none() => Ok(scratch),
        Ok(Some(scratch)) => Err(format!("the scratch of {} is closed", scratch.owner_uri)),
        Ok(None) => Err(format!("there is no node scratch {scratch_id}")),
        Err(error) => Err(format!("reading node scratch {scratch_id} failed: {error}")),
    }
}

async fn publish(
    orch: &Orchestrator,
    scratch: owner::NodeScratch,
    head: String,
    head_bytes: u64,
    added: u64,
    writer: &str,
    check_sequence: bool,
) -> Result<(), String> {
    if check_sequence && scratch.head_commit.as_ref() == Some(&head) {
        let current = load_open(orch, &scratch.id).await?;
        if current.head_seq != scratch.head_seq {
            return Err(format!(
                "the scratch of {} moved during the put",
                scratch.owner_uri
            ));
        }
        return Ok(());
    }
    if scratch.head_commit.as_ref() != Some(&head) {
        let advanced = if check_sequence {
            // Commits are content-addressed and can recur after intervening
            // updates. A preview must not accept an A -> B -> A head.
            orch.db
                .local
                .execute(
                    "UPDATE node_scratches
                 SET head_commit = ?3, head_bytes = ?4, written_bytes = written_bytes + ?5,
                     head_executor_id = ?6, head_seq = head_seq + 1
                 WHERE id = ?1 AND closed_at IS NULL AND head_seq = ?2",
                    params![
                        scratch.id.as_str(),
                        scratch.head_seq as i64,
                        head.as_str(),
                        head_bytes as i64,
                        added as i64,
                        writer
                    ],
                )
                .await
                .map(|count| count == 1)
        } else {
            owner::advance_head(
                &orch.db.local,
                &scratch.id,
                scratch.head_commit.as_deref(),
                &head,
                head_bytes,
                added,
                writer,
            )
            .await
        }
        .map_err(|error| {
            format!(
                "advancing the scratch of {} failed: {error}",
                scratch.owner_uri
            )
        })?;
        if !advanced {
            // Only another runner process moves the head while this one
            // holds the lock.
            return Err(format!(
                "the scratch of {} moved during the put",
                scratch.owner_uri
            ));
        }
    }
    let config_dir = orch.config_dir.clone();
    let scratch_id = scratch.id.clone();
    let maintained = tokio::task::spawn_blocking(move || {
        let repo = store::open(&config_dir, &scratch.project_id, &scratch.id)?;
        store::maintain(&repo, Some(&head), head_bytes)
    })
    .await;
    if let Ok(Err(error)) | Err(error) = maintained.map_err(|error| error.to_string()) {
        log::warn!("maintain node scratch store {scratch_id}: {error}");
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutMode {
    Create,
    Replace,
}

pub struct CheckedPutFile {
    pub path: String,
    pub bytes: Vec<u8>,
    pub mode: PutMode,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PutOptions {
    pub atomic: bool,
    pub dry_run: bool,
    pub expected_head_seq: Option<u64>,
}

#[derive(Debug)]
pub struct PutBatch {
    /// The snapshot read under lock, before applying any item in this batch.
    pub head_seq: u64,
    /// The head left by this publication, including no-op replaces.
    pub resulting_head_seq: u64,
    /// In input order. Atomic failure leaves every item unapplied.
    pub results: Vec<Result<(), String>>,
}

/// Stage whole-file writes in input order against the current head. Replace
/// also creates a missing file. Dry run does not create a store or write any
/// objects. Non-atomic publication includes only items that staged successfully.
pub async fn put_checked(
    orch: &Orchestrator,
    scratch_id: &str,
    files: Vec<CheckedPutFile>,
    writer: &str,
    options: PutOptions,
) -> Result<PutBatch, String> {
    let lock = orch.object_plane.scratch.lock(scratch_id);
    let _held = lock.lock().await;
    let scratch = load_open(orch, scratch_id).await?;
    if let Some(expected) = options.expected_head_seq {
        if expected != scratch.head_seq {
            return Err(format!(
                "the scratch of {} changed since preview (expected head sequence {expected}, found {})",
                scratch.owner_uri, scratch.head_seq
            ));
        }
    }

    let ceiling = owner::ceiling_bytes(orch, &scratch.project_id).await;
    let repo = ScratchRepo::bare(store::store_path(
        &orch.config_dir,
        &scratch.project_id,
        &scratch.id,
    ));
    let (repo, head, staged, results) = {
        let owner_uri = scratch.owner_uri.clone();
        let head_commit = scratch.head_commit.clone();
        let head_bytes = scratch.head_bytes;
        tokio::task::spawn_blocking(move || {
            let head = store::tree(&repo, head_commit.as_deref())?;
            let (staged, results) = stage(
                &head,
                head_bytes,
                ceiling,
                &owner_uri,
                files,
                options.atomic,
            );
            Ok::<_, String>((repo, head, staged, results))
        })
        .await
        .map_err(|error| format!("staging scratch writes failed: {error}"))??
    };

    let head_seq = scratch.head_seq;
    let mut resulting_head_seq = head_seq;
    if !options.dry_run && !staged.is_empty() {
        if !crate::callback::delivery::begin_delivery_effect() {
            return Err("the delivery ended before the scratch write could publish".into());
        }

        let (commit, bytes, added) = {
            let writer = writer.to_owned();
            tokio::task::spawn_blocking(move || {
                repo.ensure()?;
                let changes = staged
                    .into_iter()
                    .map(|(path, file)| {
                        Ok(ScratchChange {
                            new: Some(ScratchBlob {
                                oid: store::write_blob(&repo, &file.bytes)?,
                                mode: file.mode,
                                size: file.bytes.len() as u64,
                                private: file.private,
                            }),
                            base: head.get(&path).cloned(),
                            path: ScratchPath(path),
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                let plan = merge::plan(&head, &changes, &writer);
                debug_assert!(plan.conflicts.is_empty(), "staging rejects path collisions");
                let commit = store::commit(&repo, &plan.result)?;
                Ok::<_, String>((commit, plan.merged_bytes, plan.added_bytes(&head)))
            })
            .await
            .map_err(|error| format!("preparing scratch publication failed: {error}"))??
        };
        resulting_head_seq += u64::from(scratch.head_commit.as_ref() != Some(&commit));
        publish(orch, scratch, commit, bytes, added, writer, true).await?;
    }

    Ok(PutBatch {
        head_seq,
        resulting_head_seq,
        results,
    })
}

struct StagedFile {
    bytes: Vec<u8>,
    mode: u32,
    private: bool,
}

type StagedFiles = BTreeMap<Vec<u8>, StagedFile>;

fn stage(
    head: &merge::Tree,
    head_bytes: u64,
    ceiling: u64,
    owner_uri: &str,
    files: Vec<CheckedPutFile>,
    atomic: bool,
) -> (StagedFiles, Vec<Result<(), String>>) {
    let mut staged = StagedFiles::new();
    let mut results = Vec::with_capacity(files.len());
    let mut size = head_bytes;
    let mut paths: BTreeSet<Vec<u8>> = head.keys().map(|path| portable_key(path)).collect();
    let over_ceiling = |size, before| size > ceiling && size > before;
    let ceiling_error = |size| {
        format!(
            "the scratch of {owner_uri} would hold {}, past its ceiling of {}",
            report::bytes(size),
            report::ceiling(ceiling),
        )
    };

    for file in files {
        if atomic && results.last().is_some_and(Result::is_err) {
            results.push(Err(
                "not attempted because the atomic scratch batch failed".into()
            ));
            continue;
        }

        let result = (|| {
            let path = file.path.as_bytes();
            let key = check_path(&file.path, &paths)?;
            let existing = head.get(path);
            let prior = staged.get(path);
            if file.mode == PutMode::Create && (prior.is_some() || existing.is_some()) {
                return Err(format!(
                    "cannot create {:?}: target already exists; use mode=replace",
                    file.path
                ));
            }
            if paths.contains(&key) && prior.is_none() && existing.is_none() {
                return Err(format!("{:?} aliases an existing scratch file", file.path));
            }

            let mode = existing.map_or(FILE_MODE, |entry| entry.mode);
            if !matches!(mode, FILE_MODE | 0o100755) {
                return Err(format!("{:?} is not a regular scratch file", file.path));
            }
            let new_size = file.bytes.len() as u64;
            if new_size > NODE_SCRATCH_MAX_FILE_BYTES {
                return Err(format!(
                    "{:?} is larger than one transfer can carry, which no ceiling admits",
                    file.path
                ));
            }
            let old_size = prior
                .map(|entry| entry.bytes.len() as u64)
                .or_else(|| existing.map(|entry| entry.size))
                .unwrap_or_default();
            let next = size - old_size + new_size;
            if !atomic && over_ceiling(next, size) {
                return Err(ceiling_error(next));
            }

            staged.insert(
                path.to_vec(),
                StagedFile {
                    bytes: file.bytes,
                    mode,
                    private: existing.is_some_and(|entry| entry.private),
                },
            );
            paths.insert(key);
            size = next;
            Ok(())
        })();
        results.push(result);
    }

    if atomic {
        let all_staged = results.iter().all(Result::is_ok);
        if all_staged && over_ceiling(size, head_bytes) {
            if let Some(last) = results.last_mut() {
                *last = Err(ceiling_error(size));
            }
        }
        if results.iter().any(Result::is_err) {
            staged.clear();
            for result in &mut results {
                if result.is_ok() {
                    *result = Err("rolled back because the atomic scratch batch failed".into());
                }
            }
        }
    }

    (staged, results)
}

/// Scratch can sync to a case-insensitive filesystem. Check file/ancestor
/// collisions there as well as on the case-sensitive authority tree.
fn portable_key(path: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(path.len());
    for (index, part) in path.split(|byte| *byte == b'/').enumerate() {
        if index != 0 {
            key.push(b'/');
        }
        if let Ok(text) = std::str::from_utf8(part) {
            key.extend_from_slice(text.trim_end_matches(['.', ' ']).to_lowercase().as_bytes());
        } else {
            key.extend(part.iter().map(u8::to_ascii_lowercase));
        }
    }
    key
}

fn check_path(path: &str, paths: &BTreeSet<Vec<u8>>) -> Result<Vec<u8>, String> {
    if !is_portable_node_scratch_path(path) {
        return Err(format!("unacceptable scratch path {path:?}"));
    }

    let mut key = portable_key(path.as_bytes());
    for (index, byte) in key.iter().enumerate() {
        if *byte == b'/' && paths.contains(&key[..index]) {
            return Err(format!(
                "a parent of {path:?} is a scratch file, not a directory"
            ));
        }
    }
    key.push(b'/');
    if paths
        .range(key.clone()..)
        .next()
        .is_some_and(|child| child.starts_with(&key))
    {
        return Err(format!(
            "{path:?} is a scratch directory, not a regular file"
        ));
    }
    key.pop();
    Ok(key)
}

fn refusal_text(refusal: &ScratchRefusal) -> String {
    if !refusal.oversized.is_empty() {
        return format!(
            "{} is larger than one transfer can carry, which no ceiling admits",
            report::named(&refusal.oversized)
        );
    }
    let mut text = format!(
        "the scratch of {} would hold {}, past its ceiling of {}",
        refusal.owner_uri,
        report::bytes(refusal.merged_bytes),
        report::ceiling(refusal.ceiling_bytes)
    );
    if !refusal.largest.is_empty() {
        text.push_str(&format!("; largest: {}", report::named(&refusal.largest)));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, size: usize, mode: PutMode) -> CheckedPutFile {
        CheckedPutFile {
            path: path.into(),
            bytes: vec![0; size],
            mode,
        }
    }

    #[test]
    fn staged_writes_are_ordered_and_atomic_failure_discards_prior_items() {
        use PutMode::{Create, Replace};
        let head = merge::Tree::from([
            (
                b"exec".to_vec(),
                ScratchBlob {
                    oid: String::new(),
                    mode: 0o100755,
                    size: 2,
                    private: true,
                },
            ),
            (
                b"link".to_vec(),
                ScratchBlob {
                    oid: String::new(),
                    mode: 0o120000,
                    size: 2,
                    private: false,
                },
            ),
        ]);
        let (files, results) = stage(
            &head,
            4,
            8,
            "node",
            vec![
                file("exec", 1, Replace),
                file("scripts/x", 2, Create),
                file("scripts/x", 1, Create),
                file("scripts", 1, Replace),
                file("Link/x", 1, Create),
                file("link", 1, Replace),
                file(".GIT/x", 1, Create),
                file("a/../x", 1, Create),
                file("a/LPT¹.txt", 1, Create),
                file("large", 5, Create),
                file("scripts/x", 3, Replace),
                file("missing", 2, Replace),
            ],
            false,
        );
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, true, false, false, false, false, false, false, false, false, true, true]
        );
        assert_eq!(files.len(), 3);
        let exec = &files[b"exec".as_slice()];
        assert_eq!(exec.mode, 0o100755);
        assert!(exec.private);
        assert_eq!(files[b"scripts/x".as_slice()].bytes.len(), 3);

        let (files, results) = stage(
            &head,
            4,
            8,
            "node",
            vec![
                file("scripts/x", 1, Create),
                file("scripts/x", 1, Create),
                file("after", 1, Create),
            ],
            true,
        );
        assert!(files.is_empty());
        assert!(results[0].as_ref().unwrap_err().contains("rolled back"));
        assert!(results[1].as_ref().unwrap_err().contains("already exists"));
        assert!(results[2].as_ref().unwrap_err().contains("not attempted"));

        let (files, results) = stage(
            &head,
            4,
            8,
            "node",
            vec![file("scripts/x", 6, Create), file("scripts/x", 4, Replace)],
            true,
        );
        assert!(results.iter().all(Result::is_ok));
        assert_eq!(files[b"scripts/x".as_slice()].bytes.len(), 4);

        let (files, results) = stage(
            &head,
            4,
            8,
            "node",
            vec![file("scripts/x", 1, Create), file("scripts/y", 4, Create)],
            true,
        );
        assert!(files.is_empty());
        assert!(results[0].as_ref().unwrap_err().contains("rolled back"));
        assert!(results[1].as_ref().unwrap_err().contains("ceiling"));
    }
}
