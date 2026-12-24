use std::collections::{BTreeSet, VecDeque};
use std::ops::RangeInclusive;
use std::time::Instant;

use crate::extract::canonical_segments;
use crate::extract::language::Language;
use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore};

use crate::{changed_symbols, preflight, BranchChange, ImpactGraph, ImpactRequest, Preflight};

const MAX_FILES: usize = 16;
const MAX_BLOB_BYTES: usize = 128 * 1024;
const MAX_MOUNT_BYTES: usize = 64 * 1024;
const MAX_SEGMENTS: usize = 24;

pub struct ShadowSegment {
    pub path: String,
    pub content: String,
}

pub struct ShadowContext {
    pub edited: BTreeSet<String>,
    pub commit_edited: BTreeSet<String>,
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
        .filter(|edit| crate::is_code(&edit.path) && Language::for_path(&edit.path).is_some())
        .count();
    let edited: BTreeSet<_> = changes
        .iter()
        .filter(|edit| {
            crate::is_code(&edit.path)
                && Language::for_path(&edit.path).is_some()
                && visible(&edit.path)
        })
        .map(|edit| edit.path.clone())
        .collect();
    let delta = store
        .commit_parents(tip)
        .ok()
        .and_then(|parents| parents.into_iter().next())
        .and_then(|parent| {
            store
                .name_status(&parent, tip, &limits)
                .ok()
                .map(|edits| (parent, edits))
        });
    let commit_edited: BTreeSet<_> = delta
        .as_ref()
        .into_iter()
        .flat_map(|(_, edits)| edits)
        .filter(|edit| edited.contains(&edit.path))
        .map(|edit| edit.path.clone())
        .collect();
    let seeds: Vec<_> = edited.iter().cloned().collect();
    let recent = delta
        .as_ref()
        .into_iter()
        .flat_map(|(_, edits)| edits.iter())
        .filter(|edit| commit_edited.contains(&edit.path))
        .cloned();
    let earlier = changes
        .into_iter()
        .filter(|edit| edited.contains(&edit.path) && !commit_edited.contains(&edit.path));
    let symbols = changed_symbols(store, recent.chain(earlier), &limits);
    let impact = graph.query(&ImpactRequest {
        profile: crate::ImpactProfile::Check,
        changed_symbols: &symbols,
        symbols: &[],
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
        findings.retain(|finding| {
            [&finding.file, &finding.declaration.file]
                .into_iter()
                .all(|path| crate::is_code(path) && visible(path))
        });
    }
    let mut neighbors = impact
        .files
        .into_iter()
        .map(|file| file.path)
        .filter(|path| !edited.contains(path));
    let mut targets = commit_edited
        .iter()
        .chain(edited.difference(&commit_edited))
        .cloned();
    let paths = std::iter::from_fn(|| {
        let pair = [neighbors.next(), targets.next()];
        pair.iter().any(Option::is_some).then_some(pair)
    })
    .flatten()
    .flatten();
    let mut candidates = 0;
    let mut files = VecDeque::new();
    for path in paths.take(MAX_FILES) {
        if Instant::now() >= deadline {
            return Err("shadow context deadline exceeded".into());
        }
        candidates += 1;
        let Ok(bytes) = store.read_path_at_commit(tip, &path, &limits) else {
            continue;
        };
        let Ok(text) = std::str::from_utf8(&bytes) else {
            continue;
        };
        if text.contains('\0') {
            continue;
        }
        let touched = if edited.contains(&path) {
            let from = delta
                .as_ref()
                .filter(|_| commit_edited.contains(&path))
                .map_or(base, |(parent, _)| parent.as_str());
            touched_lines(
                BranchChange {
                    fork: from,
                    ..change
                },
                &path,
                &limits,
            )
        } else {
            Vec::new()
        };
        files.push_back(canonical_chunks(&path, text, &touched)?.into_iter());
    }
    let segments = mount(files, MAX_MOUNT_BYTES, deadline)?;
    Ok(ShadowContext {
        edited,
        commit_edited,
        candidate_file_count: candidates,
        edited_file_count,
        eligible_file_count,
        preflight,
        segments,
    })
}

fn touched_lines(
    change: BranchChange<'_>,
    path: &str,
    limits: &ObjectReadLimits,
) -> Vec<RangeInclusive<usize>> {
    if change
        .store
        .read_path_at_commit(change.fork, path, limits)
        .is_err()
    {
        return Vec::new();
    }
    if Instant::now() >= limits.deadline {
        return Vec::new();
    }
    cairn_codec::diff::render_range_patch(change.store, change.fork, change.tip, &|file| {
        file == path
    })
    .ok()
    .and_then(|patch| crate::extract::parse_diff(&patch.patch).ok())
    .into_iter()
    .flatten()
    .flat_map(|file| file.hunks)
    .flat_map(|hunk| {
        let mut line = hunk.after.start.max(1);
        hunk.lines.into_iter().filter_map(move |(kind, _)| {
            let at = line;
            if kind == b' ' || kind == b'+' {
                line += 1;
            }
            match kind {
                b'+' => Some(at..=at),
                b'-' => Some(at.saturating_sub(1).max(1)..=at),
                _ => None,
            }
        })
    })
    .collect()
}

fn canonical_chunks(
    path: &str,
    text: &str,
    touched: &[RangeInclusive<usize>],
) -> Result<Vec<(usize, ShadowSegment)>, String> {
    let header = format!("\n// === FILE: {path} ===\n");
    let mut start = 1;
    let mut chunks = Vec::new();
    for segment in canonical_segments(path, text) {
        let content = segment
            .framed
            .strip_prefix(&header)
            .and_then(|text| text.strip_suffix('\n'))
            .ok_or("invalid canonical segment frame")?;
        let next = start + content.bytes().filter(|&byte| byte == b'\n').count();
        let end = next - usize::from(content.ends_with('\n'));
        let overlaps = touched
            .iter()
            .any(|range| *range.start() <= end && start <= *range.end());
        chunks.push((
            overlaps,
            (
                segment.framed.len(),
                ShadowSegment {
                    path: segment.path,
                    content: content.to_owned(),
                },
            ),
        ));
        start = next;
    }
    chunks.sort_by_key(|(overlaps, _)| !overlaps);
    Ok(chunks.into_iter().map(|(_, chunk)| chunk).collect())
}

fn mount(
    mut files: VecDeque<std::vec::IntoIter<(usize, ShadowSegment)>>,
    mut remaining: usize,
    deadline: Instant,
) -> Result<Vec<ShadowSegment>, String> {
    let mut segments = Vec::new();
    while segments.len() < MAX_SEGMENTS {
        let Some(mut file) = files.pop_front() else {
            break;
        };
        if Instant::now() >= deadline {
            return Err("shadow context deadline exceeded".into());
        }
        if let Some((size, segment)) = file.find(|(size, _)| *size <= remaining) {
            remaining -= size;
            segments.push(segment);
            files.push_back(file);
        }
    }
    Ok(segments)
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
    let mut files = crate::extract::parse_diff(&rendered.patch).ok()?;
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
        let focal = crate::extract::declarations(path, &source)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_robin_skips_unfitting_chunks_and_charges_frame_bytes() {
        let edited = "export const payload = 'é';\n".repeat(200);
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let frames = canonical_chunks("edited.ts", &edited, &[]).unwrap();
        let dependency = canonical_chunks("dep.ts", "export const dep = 1;", &[]).unwrap();
        let budget = dependency[0].0 + frames[0].0;
        let oversized = canonical_chunks("big.ts", &"b".repeat(budget + 1), &[]).unwrap();
        let mounted = mount(
            [oversized, frames, dependency]
                .into_iter()
                .map(Vec::into_iter)
                .collect(),
            budget,
            deadline,
        )
        .unwrap();
        assert_eq!(
            mounted
                .iter()
                .map(|segment| segment.path.as_str())
                .collect::<Vec<_>>(),
            ["edited.ts", "dep.ts"]
        );
        let bytes: usize = mounted
            .iter()
            .map(|segment| {
                format!("\n// === FILE: {} ===\n{}\n", segment.path, segment.content).len()
            })
            .sum();
        assert_eq!(bytes, budget);
    }

    #[test]
    fn segment_cap_mounts_every_file_before_repeating_any() {
        let names: Vec<_> = (0..MAX_FILES).map(|i| format!("f{i:02}.ts")).collect();
        let mounted = |chunks: usize| -> Vec<String> {
            let files = names
                .iter()
                .map(|path| {
                    (0..chunks)
                        .map(|chunk| {
                            let segment = ShadowSegment {
                                path: path.clone(),
                                content: chunk.to_string(),
                            };
                            (1, segment)
                        })
                        .collect::<Vec<_>>()
                        .into_iter()
                })
                .collect();
            let deadline = Instant::now() + std::time::Duration::from_secs(5);
            mount(files, MAX_MOUNT_BYTES, deadline)
                .unwrap()
                .into_iter()
                .map(|segment| segment.path)
                .collect()
        };
        let expected: Vec<_> = names.iter().cycle().take(24).cloned().collect();
        assert_eq!(mounted(5), expected);
        assert_eq!(mounted(1), names);
    }
}
