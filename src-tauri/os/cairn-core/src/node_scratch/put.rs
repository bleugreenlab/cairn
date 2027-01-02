use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine;
use cairn_common::contract::ChangeMode;

use cairn_common::executor_paths::is_portable_node_scratch_path;
use cairn_common::executor_protocol::{
    ScratchBlob, ScratchChange, ScratchPath, ScratchRefusal, NODE_SCRATCH_MAX_FILE_BYTES,
};
use serde_json::Value;

use super::{cas, owner, report};
use crate::orchestrator::Orchestrator;
use cairn_core_base::node_scratch::merge;
use cairn_core_base::text_edits::syntax::Syntax;
use cairn_core_base::text_edits::text_replacement::TextReplacement;

const FILE_MODE: u32 = 0o100644;

pub struct PutFile {
    pub path: String,
    pub bytes: Vec<u8>,
}

pub async fn put(
    orch: &Orchestrator,
    scratch_id: &str,
    files: Vec<PutFile>,
    writer: &str,
) -> Result<(), String> {
    let lock = orch.object_plane.scratch.lock(scratch_id);
    let _held = lock.lock().await;
    let mut scratch = load_open(orch, scratch_id).await?;
    let ceiling = owner::ceiling_bytes(orch, &scratch.project_id).await?;
    let head = cas::ensure(orch, &mut scratch).await?;
    let changes: Vec<_> = files
        .iter()
        .map(|file| ScratchChange {
            base: head.get(file.path.as_bytes()).cloned(),
            new: Some(ScratchBlob {
                oid: cas::digest(&file.bytes),
                mode: FILE_MODE,
                size: file.bytes.len() as u64,
                private: false,
            }),
            path: ScratchPath(file.path.as_bytes().to_vec()),
        })
        .collect();
    let plan = merge::plan(&head, &changes, writer);
    if let Some(refusal) = merge::refusal(&plan, scratch.head_bytes, ceiling, &scratch.owner_uri) {
        return Err(refusal_text(&refusal));
    }
    if !plan.changed {
        return Ok(());
    }
    let written_bytes = plan.added_bytes(&head);
    let tree = Arc::new(plan.result);
    let pin_id = uuid::Uuid::new_v4().to_string();
    let result = async {
        for file in files {
            cas::stage_bytes(orch, scratch_id, &pin_id, file.bytes.into()).await?;
        }
        cas::publish(orch, &scratch, &head, tree, writer, written_bytes).await?;
        Ok(())
    }
    .await;
    cas::release(orch, scratch_id, &pin_id).await;
    result
}

async fn load_open(orch: &Orchestrator, scratch_id: &str) -> Result<owner::NodeScratch, String> {
    match owner::load(&orch.db.local, scratch_id).await {
        Ok(Some(scratch)) if scratch.closed_at.is_none() => Ok(scratch),
        Ok(Some(scratch)) => Err(format!("the scratch of {} is closed", scratch.owner_uri)),
        Ok(None) => Err(format!("there is no node scratch {scratch_id}")),
        Err(error) => Err(format!("reading node scratch {scratch_id} failed: {error}")),
    }
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub enum Mutation {
    Create(Vec<u8>),
    Replace(Vec<u8>),
    Append(Vec<u8>),
    Patch {
        old: String,
        new: String,
        replace_all: bool,
    },
    Delete,
}

#[derive(Clone, Debug)]
pub struct CheckedPutFile {
    path: String,
    mutation: Mutation,
}

#[doc(hidden)]
pub const INLINE_MAX_BYTES: usize = 8 * 1024 * 1024;
#[doc(hidden)]
pub const INLINE_LIMIT: &str =
    "Inline scratch writes are limited to 8 MiB. Write larger content under $TMPDIR in run.";
pub const UNSUPPORTED_MUTATION: &str =
    "Node scratch supports write create, replace, append, patch, and delete. Use run under $TMPDIR for other file operations.";

pub fn decode_mutation(
    path: String,
    mode: ChangeMode,
    payload: Option<&Value>,
) -> Result<CheckedPutFile, String> {
    if path.is_empty() {
        return Err("Scratch writes require a file path, not the scratch root".into());
    }
    if !is_portable_node_scratch_path(&path) {
        return Err(format!("unacceptable scratch path {path:?}"));
    }

    let string = |name| {
        payload
            .and_then(|value| value.get(name))
            .and_then(Value::as_str)
            .ok_or_else(|| format!("Expected payload.{name} to be a string"))
    };
    let mutation = match mode {
        ChangeMode::Create | ChangeMode::Replace | ChangeMode::Append => {
            let content = string("content")?;
            let encoding = payload.and_then(|value| value.get("encoding"));
            let encoding = match encoding {
                None | Some(Value::Null) => Some("utf8"),
                Some(value) => value.as_str(),
            };
            let bytes = match encoding {
                Some("utf8") => {
                    check_inline_size(content.len())?;
                    content.as_bytes().to_vec()
                }
                Some("base64") => {
                    if content.len() > INLINE_MAX_BYTES.div_ceil(3) * 4 {
                        return Err(INLINE_LIMIT.into());
                    }
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(content)
                        .map_err(|error| format!("Invalid base64 scratch content: {error}"))?;
                    check_inline_size(bytes.len())?;
                    bytes
                }
                _ => return Err("Expected payload.encoding to be utf8 or base64".into()),
            };
            match mode {
                ChangeMode::Create => Mutation::Create(bytes),
                ChangeMode::Replace => Mutation::Replace(bytes),
                _ => Mutation::Append(bytes),
            }
        }
        ChangeMode::Patch => {
            let edit = payload
                .map(TextReplacement::from_payload)
                .transpose()?
                .flatten()
                .ok_or("Scratch patch requires payload.old_string and payload.new_string")?;
            check_inline_size(edit.old.len().saturating_add(edit.new.len()))?;
            Mutation::Patch {
                old: edit.old.into(),
                new: edit.new.into(),
                replace_all: edit.replace_all,
            }
        }
        ChangeMode::Delete => {
            if payload.is_some_and(|value| {
                !value.is_null() && !value.as_object().is_some_and(serde_json::Map::is_empty)
            }) {
                return Err("Scratch delete takes no payload".into());
            }
            Mutation::Delete
        }
        _ => return Err(UNSUPPORTED_MUTATION.into()),
    };
    Ok(CheckedPutFile { path, mutation })
}

fn check_inline_size(size: usize) -> Result<(), String> {
    if size > INLINE_MAX_BYTES {
        return Err(INLINE_LIMIT.into());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PutOptions {
    pub atomic: bool,
    pub dry_run: bool,
    pub expected_head_seq: Option<u64>,
}

#[derive(Debug)]
pub struct PutBatch {
    pub head_seq: u64,
    pub resulting_head_seq: u64,
    pub results: Vec<Result<(), String>>,
}

pub async fn put_checked(
    orch: &Orchestrator,
    scratch_id: &str,
    files: Vec<CheckedPutFile>,
    writer: &str,
    options: PutOptions,
) -> Result<PutBatch, String> {
    let lock = orch.object_plane.scratch.lock(scratch_id);
    let _held = lock.lock().await;
    let mut scratch = load_open(orch, scratch_id).await?;
    if let Some(expected) = options.expected_head_seq {
        if expected != scratch.head_seq {
            return Err(format!(
                "the scratch of {} changed since preview (expected head sequence {expected}, found {})",
                scratch.owner_uri, scratch.head_seq
            ));
        }
    }

    let ceiling = owner::ceiling_bytes(orch, &scratch.project_id).await?;
    let head =
        if options.dry_run && scratch.manifest_digest.is_none() && scratch.head_commit.is_none() {
            Arc::default()
        } else {
            cas::ensure(orch, &mut scratch).await?
        };
    let mut prior = BTreeMap::new();
    for file in &files {
        if matches!(file.mutation, Mutation::Append(_) | Mutation::Patch { .. }) {
            if let Some(blob) = head.get(file.path.as_bytes()) {
                if !prior.contains_key(&blob.oid) && matches!(blob.mode, FILE_MODE | 0o100755) {
                    prior.insert(
                        blob.oid.clone(),
                        cas::get_bytes(orch, &blob.oid, blob.size).await,
                    );
                }
            }
        }
    }
    let (staged, results) = stage(
        &head,
        scratch.head_bytes,
        ceiling,
        &scratch.owner_uri,
        files,
        options.atomic,
        |sha| {
            prior
                .get(sha)
                .ok_or_else(|| "scratch blob was not loaded".to_string())?
                .clone()
                .map(|bytes| bytes.to_vec())
        },
    );
    let head_seq = scratch.head_seq;
    let mut resulting_head_seq = head_seq;
    if !options.dry_run && !staged.is_empty() {
        if !crate::callback::delivery::begin_delivery_effect() {
            return Err("the delivery ended before the scratch write could publish".into());
        }

        let pin_id = uuid::Uuid::new_v4().to_string();
        let result = async {
            let mut changes = Vec::with_capacity(staged.len());
            for (path, file) in staged {
                let new = if let Some(file) = file {
                    let size = file.bytes.len() as u64;
                    Some(ScratchBlob {
                        oid: cas::stage_bytes(orch, scratch_id, &pin_id, file.bytes.into()).await?,
                        size,
                        mode: file.mode,
                        private: file.private,
                    })
                } else {
                    None
                };
                changes.push(ScratchChange {
                    new,
                    base: head.get(&path).cloned(),
                    path: ScratchPath(path),
                });
            }
            let plan = merge::plan(&head, &changes, writer);
            debug_assert!(plan.conflicts.is_empty(), "staging rejects path collisions");
            if plan.changed {
                let written_bytes = plan.added_bytes(&head);
                cas::publish(
                    orch,
                    &scratch,
                    &head,
                    Arc::new(plan.result),
                    writer,
                    written_bytes,
                )
                .await?;
            }
            Ok::<_, String>(plan.changed)
        }
        .await;
        cas::release(orch, scratch_id, &pin_id).await;
        resulting_head_seq += u64::from(result?);
    }

    Ok(PutBatch {
        head_seq,
        resulting_head_seq,
        results,
    })
}

#[doc(hidden)]
pub struct StagedFile {
    pub bytes: Vec<u8>,
    pub mode: u32,
    pub private: bool,
}

type StagedFiles = BTreeMap<Vec<u8>, Option<StagedFile>>;

#[doc(hidden)]
pub fn stage(
    head: &merge::Tree,
    head_bytes: u64,
    ceiling: u64,
    owner_uri: &str,
    files: Vec<CheckedPutFile>,
    atomic: bool,
    load_blob: impl Fn(&str) -> Result<Vec<u8>, String>,
) -> (StagedFiles, Vec<Result<(), String>>) {
    let mut staged = StagedFiles::new();
    let mut results = Vec::with_capacity(files.len());
    let mut size = head_bytes;
    let mut paths = BTreeMap::new();
    for path in head.keys() {
        *paths.entry(portable_key(path)).or_default() += 1;
    }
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
            let (present, old_size, mode, private) = match prior {
                Some(Some(file)) => (true, file.bytes.len() as u64, file.mode, file.private),
                Some(None) => (false, 0, FILE_MODE, false),
                None => existing.map_or((false, 0, FILE_MODE, false), |entry| {
                    (true, entry.size, entry.mode, entry.private)
                }),
            };
            if matches!(file.mutation, Mutation::Create(_)) && present {
                return Err(format!(
                    "cannot create {:?}: target already exists; use mode=replace",
                    file.path
                ));
            }
            if paths.contains_key(&key) && !present {
                return Err(format!("{:?} aliases an existing scratch file", file.path));
            }
            if !matches!(mode, FILE_MODE | 0o100755) {
                return Err(format!("{:?} is not a regular scratch file", file.path));
            }

            let current = || match prior {
                Some(Some(file)) => Ok(std::borrow::Cow::Borrowed(file.bytes.as_slice())),
                Some(None) => Ok(std::borrow::Cow::Borrowed(&[][..])),
                None => match existing {
                    Some(entry) => load_blob(&entry.oid).map(std::borrow::Cow::Owned),
                    None => Ok(std::borrow::Cow::Borrowed(&[][..])),
                },
            };
            let missing = || format!("scratch file {:?} does not exist", file.path);
            let bytes = match file.mutation {
                Mutation::Create(bytes) | Mutation::Replace(bytes) => Some(bytes),
                Mutation::Append(bytes) => {
                    check_file_size(&file.path, old_size.saturating_add(bytes.len() as u64))?;
                    let mut current = current()?.into_owned();
                    current.extend(bytes);
                    Some(current)
                }
                Mutation::Patch {
                    old,
                    new,
                    replace_all,
                } => {
                    if !present {
                        return Err(missing());
                    }
                    let bytes = current()?;
                    let current = std::str::from_utf8(&bytes).map_err(|_| {
                        format!("{:?} is not UTF-8; scratch patch requires text", file.path)
                    })?;
                    let edit = TextReplacement {
                        old: &old,
                        new: &new,
                        replace_all,
                    };
                    Some(
                        edit.apply_checked(current, Syntax::for_path(&file.path), |size| {
                            check_file_size(&file.path, size as u64)
                        })?
                        .into_bytes(),
                    )
                }
                Mutation::Delete => {
                    if !present {
                        return Err(missing());
                    }
                    None
                }
            };
            let new_size = bytes.as_ref().map_or(0, |bytes| bytes.len() as u64);
            check_file_size(&file.path, new_size)?;
            let next = size - old_size + new_size;
            if !atomic && over_ceiling(next, size) {
                return Err(ceiling_error(next));
            }

            match (&bytes, present) {
                (Some(_), false) => *paths.entry(key).or_default() += 1,
                (None, true) => {
                    if let std::collections::btree_map::Entry::Occupied(mut path) = paths.entry(key)
                    {
                        if *path.get() == 1 {
                            path.remove();
                        } else {
                            *path.get_mut() -= 1;
                        }
                    }
                }
                _ => {}
            }
            if bytes.is_none() && existing.is_none() {
                staged.remove(path);
            } else {
                staged.insert(
                    path.to_vec(),
                    bytes.map(|bytes| StagedFile {
                        bytes,
                        mode,
                        private,
                    }),
                );
            }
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

fn check_file_size(path: &str, size: u64) -> Result<(), String> {
    if size > NODE_SCRATCH_MAX_FILE_BYTES {
        return Err(format!(
            "{path:?} is larger than one transfer can carry, which no ceiling admits"
        ));
    }
    Ok(())
}

// WHY: Replicas can use case-insensitive filesystems even when the authority does not.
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

fn check_path(path: &str, paths: &BTreeMap<Vec<u8>, usize>) -> Result<Vec<u8>, String> {
    if !is_portable_node_scratch_path(path) {
        return Err(format!("unacceptable scratch path {path:?}"));
    }

    let mut key = portable_key(path.as_bytes());
    for (index, byte) in key.iter().enumerate() {
        if *byte == b'/' && paths.contains_key(&key[..index]) {
            return Err(format!(
                "a parent of {path:?} is a scratch file, not a directory"
            ));
        }
    }
    key.push(b'/');
    if paths
        .range(key.clone()..)
        .next()
        .is_some_and(|(child, _)| child.starts_with(&key))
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn checked(path: &str, mutation: Mutation) -> CheckedPutFile {
        CheckedPutFile {
            path: path.into(),
            mutation,
        }
    }

    pub fn mutation(file: CheckedPutFile) -> Mutation {
        file.mutation
    }
}
