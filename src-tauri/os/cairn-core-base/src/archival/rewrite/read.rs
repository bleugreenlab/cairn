use super::*;

use crate::storage::events::reconstruct::{StubReport, StubTally};
use crate::storage::render::ArchivedFileRenderer;

#[allow(clippy::too_many_arguments)]
pub(super) fn try_read(
    renderer: Option<&dyn ArchivedFileRenderer>,
    event: &Event,
    tool: Option<&(String, Value)>,
    candidates: &[String],
    store: &ObjectStore,
    updates: &mut Vec<EventUpdate>,
    summary: &mut ArchiveSummary,
) -> Result<(), String> {
    let paths = tool.and_then(|(_, input)| read_paths(input));
    let stored = tool_result_text(&event.data);
    let (Some(paths), Some(stored)) = (paths, stored) else {
        return push_zstd(event, Some("read"), updates, summary);
    };
    if !paths
        .iter()
        .any(|target| reconstruct::read_target_is_coordinate_eligible(renderer, target))
    {
        push_zstd(event, Some("read"), updates, summary)?;
        summary.ineligible_read += 1;
        return Ok(());
    }

    let mut tally = StubTally::default();
    let outcome = verify_read(
        renderer,
        event,
        &paths,
        &stored,
        candidates,
        store,
        &mut StubReport::Tally(&mut tally),
        updates,
        summary,
    );
    summary.unresolvable_coordinate += tally.unresolvable;
    summary.render_failed += tally.render_failed;
    outcome
}

#[allow(clippy::too_many_arguments)]
fn verify_read(
    renderer: Option<&dyn ArchivedFileRenderer>,
    event: &Event,
    paths: &[String],
    stored: &str,
    candidates: &[String],
    store: &ObjectStore,
    report: &mut StubReport<'_>,
    updates: &mut Vec<EventUpdate>,
    summary: &mut ArchiveSummary,
) -> Result<(), String> {
    let sections = cairn_common::run_contract::without_call_line(stored);
    let mut first: Option<(&str, String)> = None;
    for commit in candidates {
        let rendered = reconstruct::reconstruct_read(renderer, commit, paths, Some(store), report);
        if rendered == stored {
            let render_sha = sha256_hex(stored.as_bytes());
            let data = read_stub(&event.data, paths);
            summary.gitcoord_read += 1;
            summary.bytes_after += data.len();
            updates.push(EventUpdate {
                id: event.id.clone(),
                shape: ArchivedShape::GitcoordRead {
                    commit: commit.clone(),
                    render_sha,
                    data,
                },
            });
            return Ok(());
        }
        if rendered == sections {
            return try_hybrid_read(
                renderer, event, paths, commit, store, stored, report, updates, summary,
            );
        }
        if first.is_none() {
            first = Some((commit, rendered));
        }
    }

    match first {
        Some((commit, rendered)) if rendered.contains(reconstruct::STUB_PREFIX) => try_hybrid_read(
            renderer, event, paths, commit, store, stored, report, updates, summary,
        ),
        Some(_) => {
            push_zstd(event, Some("read"), updates, summary)?;
            summary.mismatch_fallback += 1;
            Ok(())
        }
        None => push_zstd(event, Some("read"), updates, summary),
    }
}

#[allow(clippy::too_many_arguments)]
fn try_hybrid_read(
    renderer: Option<&dyn ArchivedFileRenderer>,
    event: &Event,
    paths: &[String],
    commit: &str,
    store: &ObjectStore,
    stored: &str,
    report: &mut StubReport<'_>,
    updates: &mut Vec<EventUpdate>,
    summary: &mut ArchiveSummary,
) -> Result<(), String> {
    let mut skeleton = String::new();
    let mut cursor = 0usize;
    let mut indices: Vec<usize> = Vec::new();
    for (index, target) in paths.iter().enumerate() {
        if !reconstruct::read_target_is_coordinate_eligible(renderer, target) {
            continue;
        }
        let section = reconstruct::render_archived_file_section(
            renderer,
            commit,
            target,
            Some(store),
            report,
        );
        if section.contains(reconstruct::STUB_PREFIX) {
            continue;
        }
        if let Some(relative) = stored[cursor..].find(&section) {
            let start = cursor + relative;
            let end = start + section.len();
            skeleton.push_str(&stored[cursor..start]);
            skeleton.push_str(&reconstruct::section_placeholder(index));
            cursor = end;
            indices.push(index);
        }
    }
    skeleton.push_str(&stored[cursor..]);

    if indices.is_empty() {
        return push_zstd(event, Some("read"), updates, summary);
    }

    let rebuilt = reconstruct::splice_hybrid_skeleton(
        renderer,
        &skeleton,
        commit,
        paths,
        &indices,
        Some(store),
        report,
    );
    if rebuilt != stored {
        return push_zstd(event, Some("read"), updates, summary);
    }

    let render_sha = sha256_hex(stored.as_bytes());
    let data = hybrid_stub(&event.data, paths, &indices);
    let blob = compress(skeleton.as_bytes())?;
    summary.hybrid_read += 1;
    summary.bytes_after += data.len() + blob.len();
    updates.push(EventUpdate {
        id: event.id.clone(),
        shape: ArchivedShape::HybridRead {
            commit: commit.to_string(),
            render_sha,
            data,
            blob,
        },
    });
    Ok(())
}
