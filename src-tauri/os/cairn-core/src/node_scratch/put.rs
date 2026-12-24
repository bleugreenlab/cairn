use std::collections::BTreeMap;

use base64::Engine;
use cairn_common::contract::ChangeMode;

use cairn_codec::scratch_tree::ScratchRepo;
use cairn_common::executor_paths::is_portable_node_scratch_path;
use cairn_common::executor_protocol::{
    ScratchBlob, ScratchChange, ScratchPath, ScratchRefusal, NODE_SCRATCH_MAX_FILE_BYTES,
};
use cairn_db::turso::params;
use serde_json::Value;

use super::{owner, report};
use crate::orchestrator::Orchestrator;
use cairn_core_base::node_scratch::{merge, store};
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
            // WHY: A content-addressed head can recur after intervening writes.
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

#[derive(Clone, Debug)]
enum Mutation {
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

const INLINE_MAX_BYTES: usize = 8 * 1024 * 1024;
const INLINE_LIMIT: &str =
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
                |oid| repo.run(["cat-file", "blob", oid], None),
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
                        let new = file
                            .map(|file| {
                                Ok::<_, String>(ScratchBlob {
                                    oid: store::write_blob(&repo, &file.bytes)?,
                                    mode: file.mode,
                                    size: file.bytes.len() as u64,
                                    private: file.private,
                                })
                            })
                            .transpose()?;
                        Ok(ScratchChange {
                            new,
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

type StagedFiles = BTreeMap<Vec<u8>, Option<StagedFile>>;

fn stage(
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
                        edit.apply_checked(current, |size| {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, size: usize, mode: fn(Vec<u8>) -> Mutation) -> CheckedPutFile {
        CheckedPutFile {
            path: path.into(),
            mutation: mode(vec![0; size]),
        }
    }

    #[test]
    fn staged_writes_are_ordered_and_atomic_failure_discards_prior_items() {
        use Mutation::{Create, Replace};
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
            |_| unreachable!(),
        );
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, true, false, false, false, false, false, false, false, false, true, true]
        );
        assert_eq!(files.len(), 3);
        let exec = files[b"exec".as_slice()].as_ref().unwrap();
        assert_eq!(exec.mode, 0o100755);
        assert!(exec.private);
        assert_eq!(
            files[b"scripts/x".as_slice()].as_ref().unwrap().bytes.len(),
            3
        );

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
            |_| unreachable!(),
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
            |_| unreachable!(),
        );
        assert!(results.iter().all(Result::is_ok));
        assert_eq!(
            files[b"scripts/x".as_slice()].as_ref().unwrap().bytes.len(),
            4
        );

        let (files, results) = stage(
            &head,
            4,
            8,
            "node",
            vec![file("scripts/x", 1, Create), file("scripts/y", 4, Create)],
            true,
            |_| unreachable!(),
        );
        assert!(files.is_empty());
        assert!(results[0].as_ref().unwrap_err().contains("rolled back"));
        assert!(results[1].as_ref().unwrap_err().contains("ceiling"));
    }
    #[test]
    fn scratch_decoder_checks_encoding_and_decoded_limit() {
        use serde_json::json;
        let decode = |mode, value| decode_mutation("file".into(), mode, Some(&value));
        let decoded = decode(
            ChangeMode::Append,
            json!({"content": "AP8=", "encoding": "base64"}),
        )
        .unwrap();
        assert!(matches!(decoded.mutation, Mutation::Append(bytes) if bytes == [0, 255]));
        let oversized =
            base64::engine::general_purpose::STANDARD.encode(vec![0; INLINE_MAX_BYTES + 1]);
        assert_eq!(
            decode(
                ChangeMode::Replace,
                json!({"content": oversized, "encoding": "base64"})
            )
            .unwrap_err(),
            INLINE_LIMIT,
        );
        assert!(decode(
            ChangeMode::Append,
            json!({"content": "a", "encoding": "hex"})
        )
        .is_err());
        assert!(matches!(
            decode(ChangeMode::Delete, json!({})).unwrap().mutation,
            Mutation::Delete
        ));
        assert!(decode(ChangeMode::Delete, json!({"content": "a"})).is_err());
        assert!(decode(
            ChangeMode::Patch,
            json!({"old_string": "a", "new_string": "x", "replace_all": "yes"})
        )
        .is_err());
    }

    #[test]
    fn staged_patches_share_gap_and_escaped_marker_semantics_and_bound_expansion() {
        use serde_json::json;

        let decode =
            |mode, payload: Value| decode_mutation("file".into(), mode, Some(&payload)).unwrap();
        let (staged, results) = stage(
            &merge::Tree::new(),
            0,
            1024,
            "node",
            vec![
                decode(
                    ChangeMode::Create,
                    json!({"content": format!("fn a() {{ {{nested}} }} ~~*~~ {}", "x".repeat(600))}),
                ),
                decode(
                    ChangeMode::Patch,
                    json!({"old_string": "fn a() {~~*~~}", "new_string": "done"}),
                ),
                decode(
                    ChangeMode::Patch,
                    json!({"old_string": r"\~~*~~", "new_string": "literal"}),
                ),
                decode(
                    ChangeMode::Patch,
                    json!({"old_string": "x", "new_string": "y".repeat(1024 * 1024), "replace_all": true}),
                ),
            ],
            false,
            |_| unreachable!(),
        );
        assert!(results[..3].iter().all(Result::is_ok), "{results:?}");
        assert!(results[3]
            .as_ref()
            .unwrap_err()
            .contains("larger than one transfer"));
        assert_eq!(
            staged[b"file".as_slice()].as_ref().unwrap().bytes,
            format!("done literal {}", "x".repeat(600)).into_bytes(),
        );
    }

    #[test]
    fn staged_edits_preserve_metadata_and_delete_releases_only_the_exact_path() {
        use serde_json::json;
        let head = merge::Tree::from([(
            b"exec".to_vec(),
            ScratchBlob {
                oid: "original".into(),
                mode: 0o100755,
                size: 3,
                private: true,
            },
        )]);
        let decode = |path: &str, mode, payload: Option<Value>| {
            decode_mutation(path.into(), mode, payload.as_ref()).unwrap()
        };
        let read = |oid: &str| {
            assert_eq!(oid, "original");
            Ok(b"A A".to_vec())
        };
        let (staged, results) = stage(
            &head,
            3,
            10,
            "node",
            vec![
                decode("exec", ChangeMode::Append, Some(json!({"content": "!"}))),
                decode(
                    "exec",
                    ChangeMode::Patch,
                    Some(json!({"old_string": "A", "new_string": "B"})),
                ),
                decode(
                    "exec",
                    ChangeMode::Patch,
                    Some(json!({"old_string": "A", "new_string": "B", "replace_all": true})),
                ),
                decode("EXEC", ChangeMode::Delete, None),
            ],
            false,
            read,
        );
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, false, true, false]
        );
        let file = staged[b"exec".as_slice()].as_ref().unwrap();
        assert_eq!(file.bytes, b"B B!");
        assert_eq!(file.mode, 0o100755);
        assert!(file.private);

        let (staged, results) = stage(
            &head,
            3,
            10,
            "node",
            vec![
                decode("exec", ChangeMode::Delete, None),
                decode(
                    "exec/child",
                    ChangeMode::Append,
                    Some(json!({"content": "new"})),
                ),
                decode("exec", ChangeMode::Delete, None),
            ],
            false,
            read,
        );
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, true, false]
        );
        assert!(staged[b"exec".as_slice()].is_none());
        assert_eq!(
            staged[b"exec/child".as_slice()].as_ref().unwrap().bytes,
            b"new"
        );
    }
}
