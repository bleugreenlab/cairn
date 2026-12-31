use std::collections::{HashMap, HashSet};

use cairn_core::internal::resource_support::values::{seed_tokens, NodeSeed, VerbatimTurns};
use cairn_core::threads::compaction::TocEntry;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::storage::events::history::statements::JOB_RUN_ORDINALS;
use cairn_db::storage::message_replacements::JournalPosition;
use cairn_db::storage::session_rollovers::{seeding_handoff, unseen_runs, Rollover};
use cairn_db::turso::params;

use super::chapters::{build_entry, plan_chapters};
use super::coordinates::{job_turn_numbers, node_coordinates, NodeCoordinates};
use super::mentions::Mentions;
use super::recent::{
    bounded_recent, largest_fitting, omitted_range_marker, seed_cut, BoundedRecent,
};
use crate::common::read_resource;
use crate::transcript::{
    group_turn_blocks, load_job_events_ordered, number_turn_blocks, DigestCoordinate, DigestMeta,
    TurnBlock,
};

const WORKING_DOCUMENTS_NOTICE: &str =
    "_Your plan state lives in these, not in this seed. Re-read them before acting._";

const EARLIER_TURNS_NOTICE: &str = "_One line per stretch of conversation, each starting where a message reached you, with the address that reads it in full. Read a range only when it bears on what you are doing now: re-reading costs more than it saves unless the range is load-bearing._";

const NODE_TOC_SHARE: usize = 25;

const HANDOFF_NOTICE: &str = "_You wrote this at the end of the last turn listed below, just before this session took over. It holds what the transcript doesn't say. Every earlier turn is still readable at the addresses below, and `cairn:~/search` finds text in them._";

// WHY: a block is judged by its first event, so a row recorded late under a covered turn, before the
// next one begins, does not bring that whole turn back.
async fn blocks_after_handoff(
    db: &LocalDb,
    job_id: &str,
    handoff: &Rollover,
    blocks: &[TurnBlock<'_>],
) -> DbResult<Vec<usize>> {
    let runs = db
        .query_all(JOB_RUN_ORDINALS, (job_id.to_string(),), |row| {
            Ok((row.text(0)?, row.i64(1)?, row.opt_text(2)?))
        })
        .await?;
    let unseen = unseen_runs(
        &handoff.source_session_id,
        handoff.from.position,
        handoff.through.position,
        runs.iter()
            .map(|(_, run_seq, session)| (*run_seq, session.as_deref())),
    );
    let run_seqs: HashMap<&str, i64> = runs
        .iter()
        .map(|(id, run_seq, _)| (id.as_str(), *run_seq))
        .collect();
    let covered = |block: &TurnBlock<'_>| {
        block.events.first().is_some_and(|event| {
            run_seqs.get(event.run_id.as_str()).is_some_and(|&run_seq| {
                let at = JournalPosition {
                    run_seq,
                    sequence: i64::from(event.sequence),
                };
                at <= handoff.through.position && !unseen.contains(&run_seq)
            })
        })
    };
    Ok((0..blocks.len())
        .filter(|&index| !covered(&blocks[index]))
        .collect())
}

pub(crate) async fn compose_node_seed(
    db: &LocalDb,
    job: &cairn_core::db_records::DbJob,
    source_session_id: &str,
    budget_tokens: usize,
) -> Result<Option<NodeSeed>, String> {
    let events = load_job_events_ordered(db, &job.id)
        .await
        .map_err(|error| {
            format!("Cannot compose a seed: the transcript could not be read: {error}")
        })?;
    if events.is_empty() {
        return Ok(None);
    }

    let job_id = job.id.clone();
    let (coordinates, artifacts, turn_numbers) = read_resource(db, move |conn| {
        Box::pin(async move {
            let coordinates = node_coordinates(conn, &job_id).await;
            let artifacts = artifact_names(conn, &job_id, None)
                .await
                .map_err(|error| format!("Failed to list this node's artifacts: {error}"))?;
            Ok((
                coordinates,
                artifacts,
                job_turn_numbers(conn, &job_id).await,
            ))
        })
    })
    .await?;
    let fallback_label = job
        .node_name
        .as_deref()
        .or(job.uri_segment.as_deref())
        .unwrap_or("session");
    let (home, meta) = match coordinates.as_ref() {
        Some(coordinates) => (
            coordinates.base_uri.clone(),
            DigestMeta {
                label: &coordinates.label,
                project: &coordinates.project_key,
                coordinate: coordinates.digest_coordinate(),
                status: &coordinates.status,
            },
        ),
        None => (
            "cairn:~".to_string(),
            DigestMeta {
                label: fallback_label,
                project: &job.project_id,
                coordinate: DigestCoordinate::Unaddressed,
                status: &job.status,
            },
        ),
    };
    let chat_uri = format!("{home}/chat");
    let mut documents = render_working_documents(coordinates.as_ref(), &home, &artifacts);
    if let Some(branch) = job.branch.as_deref() {
        documents.truncate(documents.trim_end().len());
        documents.push_str(&format!(
            "\n- Branch: `{branch}`, with its changes at `{home}/diff`\n\n"
        ));
    }
    let mut blocks = group_turn_blocks(&events);
    number_turn_blocks(&mut blocks, &turn_numbers);
    let handoff = seeding_handoff(db, &job.id, source_session_id)
        .await
        .map_err(|error| format!("Cannot compose a seed: its handoff could not be read: {error}"))?
        .filter(|handoff| {
            blocks
                .iter()
                .any(|block| block.turn_id == Some(handoff.through_turn_id.as_str()))
        });
    let (selected, framing, uncovered) = match handoff {
        Some(handoff) => {
            let uncovered = blocks_after_handoff(db, &job.id, &handoff, &blocks)
                .await
                .map_err(|error| {
                    format!("Cannot compose a seed: this node's runs could not be read: {error}")
                })?;
            let framing = format!(
                "## Handoff\n\n{HANDOFF_NOTICE}\n\n{}\n\n{documents}",
                handoff.summary
            );
            (Some(handoff.id), framing, uncovered)
        }
        None => (None, documents, (0..blocks.len()).collect()),
    };
    let seed = compose_node_body_of(
        &uncovered,
        budget_tokens,
        &framing,
        &blocks,
        &chat_uri,
        &meta,
    );
    Ok(Some(NodeSeed {
        handoff: selected,
        ..seed
    }))
}

pub(super) fn compose_node_body(
    budget: usize,
    documents: &str,
    blocks: &[TurnBlock<'_>],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> NodeSeed {
    let all: Vec<usize> = (0..blocks.len()).collect();
    compose_node_body_of(&all, budget, documents, blocks, chat_uri, meta)
}

fn compose_node_body_of(
    uncovered: &[usize],
    budget: usize,
    documents: &str,
    blocks: &[TurnBlock<'_>],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> NodeSeed {
    let available = budget.saturating_sub(seed_tokens(documents));
    let newest = |budget: usize| match uncovered {
        [] => BoundedRecent {
            section: String::new(),
            selected: Vec::new(),
        },
        uncovered => bounded_recent(blocks, uncovered, budget, chat_uri, meta),
    };
    let whole = newest(available);
    let (recent, toc) = if whole.selected.len() == blocks.len() {
        (whole, String::new())
    } else {
        let recent = newest(available - available * NODE_TOC_SHARE / 100);
        let toc = earlier_turns(
            blocks,
            &recent.selected,
            chat_uri,
            available.saturating_sub(seed_tokens(&recent.section)),
        );
        (recent, toc)
    };
    let verbatim = VerbatimTurns {
        kept: recent.selected.clone(),
        total: blocks.len(),
    };
    let body = format!("{documents}{toc}{}", recent.section);
    if seed_tokens(&body) <= budget {
        return NodeSeed {
            content: body,
            verbatim,
            handoff: None,
        };
    }

    let toc = earlier_turns(blocks, &recent.selected, chat_uri, 0);
    let mut body = format!("{documents}{toc}{}", recent.section);
    if seed_tokens(&body) > budget {
        body.truncate(seed_cut(&body, budget));
    }
    NodeSeed {
        content: body,
        verbatim,
        handoff: None,
    }
}

fn earlier_turns(
    blocks: &[TurnBlock<'_>],
    in_full: &[usize],
    chat_uri: &str,
    budget: usize,
) -> String {
    let in_full: HashSet<usize> = in_full.iter().copied().collect();
    let entries: Vec<TocEntry> = plan_chapters(
        blocks,
        &[],
        &[],
        &[],
        |index| in_full.contains(&index),
        &Mentions::none(blocks),
    )
    .chapters
    .iter()
    .map(|chapter| build_entry(chapter, blocks, &[], chat_uri))
    .collect();
    if entries.is_empty() {
        return String::new();
    }

    let best = largest_fitting(0, entries.len(), |take| {
        seed_tokens(&render_earlier_turns(&entries, take, chat_uri)) <= budget
    });
    render_earlier_turns(&entries, best, chat_uri)
}

fn render_earlier_turns(entries: &[TocEntry], take: usize, chat_uri: &str) -> String {
    let mut out = String::from("## Earlier turns\n\n");
    out.push_str(EARLIER_TURNS_NOTICE);
    out.push_str("\n\n");
    let (dropped, kept) = entries.split_at(entries.len() - take);
    let mut omitted: Vec<(i64, i64)> = Vec::new();
    for entry in dropped {
        match omitted.last_mut() {
            Some((_, end)) if *end == entry.start_block => *end = entry.end_block + 1,
            _ => omitted.push((entry.start_block, entry.end_block + 1)),
        }
    }
    for (start, end) in omitted {
        out.push_str(&omitted_range_marker(
            start as usize,
            end as usize,
            chat_uri,
        ));
    }
    for entry in kept {
        let (start, last) = (entry.start_block + 1, entry.end_block + 1);
        let range = if start == last {
            format!("Turn {start}")
        } else {
            format!("Turns {start}–{last}")
        };
        out.push_str(&format!(
            "- {range}: {} → `{}`\n",
            entry.overview, entry.content_uri
        ));
    }
    out.push('\n');
    out
}

pub(super) fn render_working_documents(
    coordinates: Option<&NodeCoordinates>,
    home: &str,
    artifacts: &[String],
) -> String {
    let mut out = String::from("## Working documents\n\n");
    out.push_str(WORKING_DOCUMENTS_NOTICE);
    out.push_str("\n\n");
    if let Some(coordinates) = coordinates {
        match coordinates.thread_home.as_ref() {
            Some(home) => out.push_str(&format!(
                "- Thread: `{}`\n",
                cairn_uri::build_thread_uri(&coordinates.project_key, home)
            )),
            None if coordinates.number > 0 => out.push_str(&format!(
                "- Issue: `{}`\n",
                cairn_uri::build_issue_uri(&coordinates.project_key, coordinates.number)
            )),
            None => {}
        }
    }
    out.push_str(&format!("- Todos: `{home}/todos`\n"));
    for name in artifacts {
        out.push_str(&format!("- Artifact `{name}`: `{home}/{name}`\n"));
    }
    out.push('\n');
    out
}

pub(super) async fn artifact_names(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    unchanged_since: Option<i64>,
) -> Result<Vec<String>, String> {
    let mut rows = conn
        .query(
            "SELECT output_name FROM artifacts
             WHERE job_id = ?1 AND output_name IS NOT NULL AND output_name != ''
             GROUP BY output_name
             HAVING ?2 IS NULL OR MAX(MAX(created_at, updated_at)) < ?2
             ORDER BY output_name",
            params![job_id, unchanged_since],
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut names = Vec::new();
    while let Some(row) = rows.next().await.map_err(|error| error.to_string())? {
        names.push(row.text(0).map_err(|error| error.to_string())?);
    }
    Ok(names)
}
