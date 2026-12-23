use std::collections::BTreeSet;
use std::time::Instant;

use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore};
use instinct_ir_extract::language::Language;
use instinct_ir_extract::select::canonical_segments;

use crate::{preflight, BranchChange, ImpactGraph, ImpactRequest, Preflight};

const MAX_FILES: usize = 16;
const MAX_SEGMENTS: usize = 12;
const MAX_BLOB_BYTES: usize = 128 * 1024;
const MAX_MOUNT_BYTES: usize = 48 * 1024;

pub struct ShadowSegment {
    pub path: String,
    pub content: String,
}

pub struct ShadowContext {
    pub edited: BTreeSet<String>,
    pub candidate_file_count: usize,
    pub edited_file_count: usize,
    pub eligible_file_count: usize,
    pub preflight: Preflight,
    pub segments: Vec<ShadowSegment>,
}

pub fn shadow_context(
    graph: &ImpactGraph,
    change: BranchChange<'_>,
    overlay_fork: &str,
    visible: &dyn Fn(&str) -> bool,
    deadline: Instant,
) -> Result<ShadowContext, String> {
    let store: &ObjectStore = change.store;
    let (base, tip) = (change.fork, change.tip);
    let limits = ObjectReadLimits {
        deadline,
        ..ObjectReadLimits::new(
            Some(128),
            Some(8192),
            Some(MAX_BLOB_BYTES),
            std::time::Duration::ZERO,
        )
    };
    let changes = store
        .name_status(base, tip, &limits)
        .map_err(|error| error.to_string())?;
    let edited_file_count = changes.len();
    let eligible_file_count = changes
        .iter()
        .filter(|edit| Language::for_path(&edit.path).is_some())
        .count();
    let edited: BTreeSet<_> = changes
        .into_iter()
        .filter(|edit| Language::for_path(&edit.path).is_some() && visible(&edit.path))
        .map(|edit| edit.path)
        .collect();
    let seeds: Vec<_> = edited.iter().cloned().collect();
    let impact = graph.query(&ImpactRequest {
        seeds: &seeds,
        branch: Some(BranchChange {
            fork: overlay_fork,
            ..change
        }),
        limit: MAX_FILES,
        visible,
    })?;
    let mut preflight = preflight(graph, store, base, tip);
    if let Preflight::Checked { findings, .. } = &mut preflight {
        findings.retain(|finding| visible(&finding.file) && visible(&finding.declaration.file));
    }
    let mut seen = BTreeSet::new();
    let mut segments = Vec::new();
    let mut mounted = 0;
    for path in seeds
        .into_iter()
        .chain(impact.files.into_iter().map(|file| file.path))
    {
        if Instant::now() >= deadline {
            return Err("shadow context deadline exceeded".into());
        }
        if seen.len() == MAX_FILES || segments.len() == MAX_SEGMENTS {
            break;
        }
        if !seen.insert(path.clone()) {
            continue;
        }
        let Ok(bytes) = store.read_path_at_commit(tip, &path, &limits) else {
            continue;
        };
        let Ok(text) = std::str::from_utf8(&bytes) else {
            continue;
        };
        if text.contains('\0') {
            continue;
        }
        for segment in canonical_segments(&path, text) {
            if segments.len() == MAX_SEGMENTS {
                break;
            }
            if mounted + segment.framed.len() <= MAX_MOUNT_BYTES {
                mounted += segment.framed.len();
                let header = format!("\n// === FILE: {} ===\n", segment.path);
                let content = segment
                    .framed
                    .strip_prefix(&header)
                    .and_then(|text| text.strip_suffix('\n'))
                    .ok_or("invalid canonical segment frame")?;
                segments.push(ShadowSegment {
                    path: segment.path,
                    content: content.to_owned(),
                });
            }
        }
    }
    Ok(ShadowContext {
        edited,
        candidate_file_count: seen.len(),
        edited_file_count,
        eligible_file_count,
        preflight,
        segments,
    })
}

pub fn shadow_unit(change: BranchChange<'_>, path: &str, deadline: Instant) -> Option<String> {
    const MAX_TAIL_BYTES: usize = 10_000;
    Language::for_path(path)?;
    let limits = ObjectReadLimits {
        deadline,
        max_blob_bytes: Some(MAX_BLOB_BYTES),
        ..ObjectReadLimits::default()
    };
    let read = |commit| match change.store.read_path_at_commit(commit, path, &limits) {
        Ok(bytes) if !bytes.contains(&0) && std::str::from_utf8(&bytes).is_ok() => Some(bytes),
        Err(ObjectReadError::PathNotFound(_)) => Some(Vec::new()),
        _ => None,
    };
    let before = read(change.fork)?;
    let after = read(change.tip)?;
    let rendered =
        cairn_codec::diff::render_range_patch(change.store, change.fork, change.tip, &|file| {
            file == path
        })
        .ok()?;
    let [file] = rendered.files.as_slice() else {
        return None;
    };
    if file.binary || rendered.patch.len() > MAX_TAIL_BYTES {
        return None;
    }
    let mut files = instinct_ir_extract::parse_diff(&rendered.patch).ok()?;
    let file = files.pop()?;
    let body = if file.before.is_some() && file.after.is_some() && !file.hunks.is_empty() {
        let first = file.hunks.first()?;
        let last = file.hunks.last()?;
        let (first, last, source, edit_kind) = if file.added > 0 {
            (first.after, last.after, after, b'+')
        } else {
            (first.before, last.before, before, b'-')
        };
        let start = first.start.max(1);
        let end = last
            .start
            .saturating_add(last.count.saturating_sub(1))
            .max(start);
        let focal_line = file
            .hunks
            .iter()
            .find_map(|hunk| {
                let mut line = if edit_kind == b'+' {
                    hunk.after.start
                } else {
                    hunk.before.start
                };
                for (kind, _) in &hunk.lines {
                    if *kind == edit_kind {
                        return Some(line);
                    }
                    if *kind == b' ' {
                        line += 1;
                    }
                }
                None
            })
            .unwrap_or(start);
        let focal = instinct_ir_extract::declarations(path, &source)
            .into_iter()
            .filter(|item| (item.start_line..=item.end_line).contains(&focal_line))
            .min_by_key(|item| item.end_line - item.start_line)
            .map_or_else(|| path.to_string(), |item| item.name);
        let offset = rendered.patch.find("\n@@ ")? + 1;
        format!(
            "SUBJECT: {focal} (compile-fails/1)\nDIFF ({path}:{start}-{end}):\n{}",
            &rendered.patch[offset..]
        )
    } else {
        format!(
            "SUBJECT: {path} (compile-fails/1)\nDIFF ({path}):\n{}",
            rendered.patch
        )
    };
    (body.len() <= MAX_TAIL_BYTES).then_some(body)
}
