use std::collections::HashSet;

use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::resource_support::values::{
    seed_tokens, SeedPolicy, ThreadSeed, VerbatimTurns,
};
use cairn_core_base::storage::LocalDb;
use cairn_core_base::threads::{
    compaction,
    compaction::{ChildMark, EntrySource, TocEntry},
};

use super::chapters::{build_entry, plan_chapters};
use super::children::load::{hydrate_armed_merges, load_children};
use super::children::{collapsed_census, render_children, ChildStatus};
use super::coordinates::{current_session_id, job_thread_id, job_turn_numbers, node_coordinates};
use super::eras::{collapsed_eras, era_fold_end, render_era_section, SourceWeights};
use super::mentions::Mentions;
use super::recent::{
    bounded_recent, recent_section_tokens, render_blocks, render_gap_markers, seed_cut,
};
use super::record::render_record;
use super::source::{
    audit_order_if_needed, block_before, current_revision, load_active_source, reusable_eras,
    ActiveSource, CacheReuse,
};
use super::store::{open_questions_census, thread_store_census, thread_tools_section};
use super::Orchestrator;
use crate::common::read_resource;
use crate::transcript::{group_turn_blocks, number_turn_blocks, DigestMeta, TurnBlock};

pub(super) const RECENCY_FLOOR_TURNS: usize = 3;
const UNRESOLVED_CHILD_SHARE: usize = 50;

#[cfg(test)]
pub(crate) async fn compose_thread_seed(
    db: &LocalDb,
    job_id: &str,
    now: i64,
) -> Result<ThreadSeed, String> {
    compose_thread_seed_with_policy(
        None,
        db,
        job_id,
        now,
        SeedPolicy::default(),
        &WorkObserver::nothing(),
    )
    .await
}

pub(crate) async fn compose_thread_seed_with_policy(
    orch: Option<&Orchestrator>,
    db: &LocalDb,
    job_id: &str,
    now: i64,
    policy: SeedPolicy,
    observer: &WorkObserver,
) -> Result<ThreadSeed, String> {
    // WHY: a connection held across the transcript load or composition keeps a
    // read open for the whole render and blocks the WAL checkpoint.
    let ActiveSource {
        ids,
        events,
        replacements,
    } = load_active_source(db, job_id).await.map_err(|error| {
        format!("Cannot compose a thread seed: its transcript could not be read: {error}")
    })?;
    let history_revision = current_revision(&replacements);
    if events.is_empty() {
        return Err(
            "Cannot compose a thread seed: this job has no resumable transcript.".to_string(),
        );
    }

    let job = job_id.to_owned();
    let (coordinates, source_session_id, thread_id, turn_numbers) =
        read_resource(db, move |conn| {
            Box::pin(async move {
                let job_id = job.as_str();
                let coordinates = node_coordinates(conn, job_id).await.ok_or_else(|| {
                    "Cannot compose a thread seed: the node has no addressable coordinates."
                        .to_string()
                })?;
                let source_session_id =
                    current_session_id(conn, job_id).await.ok_or_else(|| {
                        "Cannot compose a thread seed: the job has no current session.".to_string()
                    })?;
                Ok((
                    coordinates,
                    source_session_id,
                    job_thread_id(conn, job_id).await,
                    job_turn_numbers(conn, job_id).await,
                ))
            })
        })
        .await?;
    let mut children = load_children(db, thread_id.as_deref(), observer)
        .await
        .map_err(|error| format!("Failed to resolve this thread's children: {error}"))?;
    hydrate_armed_merges(orch, db, &mut children).await;
    let place = match thread_id.as_deref() {
        Some(id) => format!(
            "{}{}{}{}",
            crate::child_threads::section(db, id).await,
            crate::child_threads::requested_section(db, id).await,
            crate::roadmaps::seed_section(db, id).await,
            crate::root_briefing::section(db, id, job_id, now).await
        ),
        None => String::new(),
    };
    let tools = thread_tools_section(db, thread_id.as_deref()).await;
    let store = format!(
        "{place}{tools}{}{}",
        thread_store_census(db, thread_id, now).await,
        open_questions_census(db, job_id, &coordinates.base_uri, now).await
    );
    let chat_uri = format!("{}/chat", coordinates.base_uri);

    let mut blocks = group_turn_blocks(&events);
    number_turn_blocks(&mut blocks, &turn_numbers);
    let audit_ids = audit_order_if_needed(db, job_id, &replacements).await?;
    let reuse = CacheReuse {
        ids: &ids,
        blocks: &blocks,
        replacements: &replacements,
        audit_ids: audit_ids.as_deref(),
    };

    let marks = compaction::unconsumed_marks(db, job_id, &source_session_id)
        .await
        .map_err(|error| format!("Failed to load thread compaction marks: {error}"))?;
    let prior_toc = compaction::applied_entries(db, job_id, &source_session_id)
        .await
        .map_err(|error| format!("Failed to load the prior thread fold boundaries: {error}"))?;
    let toc_limit = reuse.limit(prior_toc.history_revision)?;
    let mut prior_entries: Vec<TocEntry> = prior_toc
        .entries
        .into_iter()
        .filter(|entry| block_before(entry.end_block, toc_limit))
        .collect();
    let existing_eras = reusable_eras(db, job_id, &reuse, usize::MAX).await?;
    let era_end = existing_eras.iter().map(|era| era.end_block).max();
    if let Some(end) = era_end {
        prior_entries.push(TocEntry {
            source: EntrySource::Interstitial,
            overview: String::new(),
            content_uri: "era:covered".to_string(),
            child_issue_id: None,
            start_block: 0,
            end_block: end,
            start_turn_id: None,
            end_turn_id: None,
        });
    }
    let open_children: Vec<String> = children
        .iter()
        .filter(|child| child.is_open())
        .map(|child| child.uri.clone())
        .collect();

    let mentions = Mentions::index(
        &blocks,
        open_children
            .iter()
            .map(String::as_str)
            .chain(marks.iter().map(|mark| mark.child_issue_uri.as_str())),
    );
    let plan = plan_chapters(
        &blocks,
        &marks,
        &open_children,
        &prior_entries,
        |index| index >= blocks.len().saturating_sub(RECENCY_FLOOR_TURNS),
        &mentions,
    );

    let new_entries: Vec<TocEntry> = plan
        .chapters
        .iter()
        .map(|chapter| build_entry(chapter, &blocks, &marks, &chat_uri))
        .collect();

    let mut entries: Vec<TocEntry> = prior_entries
        .into_iter()
        .filter(|entry| entry.content_uri != "era:covered")
        .collect();
    let mut carried: HashSet<(String, i64, i64)> =
        entries.iter().map(TocEntry::dedupe_key).collect();
    for entry in new_entries.iter() {
        if carried.insert(entry.dedupe_key()) {
            entries.push(entry.clone());
        }
    }
    entries.sort_by_key(|entry| (entry.start_block, entry.end_block));

    let meta = DigestMeta {
        label: &coordinates.label,
        project: &coordinates.project_key,
        coordinate: coordinates.digest_coordinate(),
        status: &coordinates.status,
    };

    let record = render_record(db, job_id, now).await;
    let pending = cairn_attention::push::pending_queue_placement_text(db, job_id)
        .await
        .map_err(|error| format!("Failed to read pending queue placement: {error}"))?;
    let mut queue_summary = if pending.is_empty() {
        String::new()
    } else {
        format!("## Queue placement update (pending delivery)\n\n{pending}\n\n")
    };
    queue_summary.truncate(seed_cut(
        &queue_summary,
        (policy.budget_tokens / 4).min(512),
    ));
    let generated_budget = policy.budget_tokens;
    let policy = SeedPolicy {
        budget_tokens: policy
            .budget_tokens
            .saturating_sub(if queue_summary.is_empty() {
                0
            } else {
                seed_tokens(&queue_summary)
            }),
        ..policy
    };
    let census = render_children(&children, now);
    let era_text = render_era_section(&existing_eras, policy.inline_eras, &chat_uri);

    let framing_tokens = seed_tokens(&census) + seed_tokens(&store) + seed_tokens(&era_text);
    let verbatim_budget = policy.budget_tokens.saturating_sub(framing_tokens);
    let floor_start = blocks.len().saturating_sub(RECENCY_FLOOR_TURNS);
    let live_start = era_end.map_or(0, |end| (end + 1).max(0) as usize);
    let mut weights = SourceWeights::new(&blocks);

    let mut minted_eras = Vec::new();
    let mut covered_through = era_end;
    if let Some(end) = era_fold_end(
        blocks.len(),
        live_start,
        floor_start,
        verbatim_budget,
        |index| weights.of(index),
    ) {
        let end_index = end - 1;
        let start_at = blocks[live_start]
            .events
            .first()
            .map_or(now, |event| event.created_at);
        let end_at = blocks[end_index]
            .events
            .last()
            .map_or(now, |event| event.created_at);
        // WHY: no lower bound on `marked_at`: a resolution landing between the
        // previous era's end and this era's first event belongs to this era.
        let era_children: Vec<ChildMark> = marks
            .iter()
            .filter(|mark| {
                mark.marked_at <= end_at
                    && (live_start..end).any(|index| mentions.names(index, &mark.child_issue_uri))
            })
            .cloned()
            .collect();
        let child_text = if era_children.is_empty() {
            "no child resolutions".to_string()
        } else {
            era_children
                .iter()
                .map(|child| format!("{} ({})", child.child_title, child.child_issue_uri))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let summary = format!(
            "Turns {}–{} ({} to {}) saw {} within the span; the source remains addressable in this era's chat range.",
            live_start + 1,
            end_index + 1,
            start_at,
            end_at,
            child_text
        );
        minted_eras.push(cairn_core_base::threads::compaction::EraMint {
            start_block: live_start as i64,
            end_block: end_index as i64,
            started_at: start_at,
            ended_at: end_at,
            summary,
            children: era_children,
        });
        covered_through = Some(end_index as i64);
    }

    let mut selected: Vec<usize> = (floor_start..blocks.len()).collect();
    let pinned_cap = verbatim_budget * UNRESOLVED_CHILD_SHARE / 100;
    let mut pinned_tokens = 0usize;
    for index in (0..floor_start).rev() {
        if !open_children.iter().any(|uri| mentions.names(index, uri)) {
            continue;
        }
        let weight = weights.of(index);
        if pinned_tokens + weight <= pinned_cap {
            selected.push(index);
            pinned_tokens += weight;
        }
    }
    for index in (0..floor_start).rev() {
        if selected.contains(&index) || covered_through.is_some_and(|end| index as i64 <= end) {
            continue;
        }
        let mut trial = selected.clone();
        trial.push(index);
        trial.sort_unstable();
        if recent_section_tokens(&blocks, &trial, &chat_uri, &meta) <= verbatim_budget {
            selected = trial;
        }
    }
    selected.sort_unstable();
    while recent_section_tokens(&blocks, &selected, &chat_uri, &meta) > verbatim_budget {
        let Some(position) = selected.iter().position(|index| *index < floor_start) else {
            break;
        };
        selected.remove(position);
    }
    if let Some(end) = covered_through {
        entries.retain(|entry| entry.end_block > end);
    }

    let mut body = String::new();
    body.push_str(&census);
    body.push_str(&store);
    body.push_str(&era_text);
    body.push_str("## Recent\n\n");
    body.push_str(&render_gap_markers(&selected, blocks.len(), &chat_uri));
    body.push_str(&render_blocks(&blocks, &selected, &chat_uri, &meta));

    let mut recency_start = floor_start;
    if seed_tokens(&body) > policy.budget_tokens {
        let degraded = degrade_to_budget(
            policy.budget_tokens,
            &children,
            &store,
            existing_eras.len(),
            &coordinates.base_uri,
            &blocks,
            &chat_uri,
            &meta,
        );
        body = degraded.body;
        selected = degraded.selected;
        recency_start = selected.first().copied().unwrap_or(blocks.len());
    }

    let dropped_indices: Vec<usize> = (0..blocks.len())
        .filter(|index| !selected.contains(index))
        .collect();
    let dropped = render_blocks(&blocks, &dropped_indices, &chat_uri, &meta);

    let mut generated = format!("{queue_summary}{body}");
    generated.truncate(seed_cut(&generated, generated_budget));
    let pointers = crate::status::seed_pointer_section(
        db,
        job_id,
        &coordinates.base_uri,
        record.pointers.found,
        record.pointers.tracked,
        now,
    )
    .await;
    let mut content = String::new();
    content.push_str(record.text.trim());
    content.push_str("\n\n");
    if !pointers.is_empty() {
        content.push_str(&pointers);
        content.push_str("\n\n");
    }
    content.push_str(&generated);

    let consumed_child_issue_ids = minted_eras
        .iter()
        .flat_map(|era| {
            era.children
                .iter()
                .map(|child| child.child_issue_id.clone())
        })
        .collect::<Vec<_>>();
    let eras_through_seq = existing_eras.first().map(|era| era.seq as i64);

    Ok(ThreadSeed {
        content,
        verbatim: VerbatimTurns {
            kept: selected,
            total: blocks.len(),
        },
        source_bytes: dropped.len() as i64,
        candidate_bytes: era_text.len() as i64,
        new_entries: new_entries.len(),
        entries,
        compacted_through_block: covered_through,
        recency_start_block: recency_start as i64,
        consumed_child_issue_ids,
        source_session_id,
        minted_eras,
        record_bytes: record.text.len() as i64,
        record_sections: record.sections,
        eras_through_seq,
        history_revision,
    })
}

struct DegradedBody {
    body: String,
    selected: Vec<usize>,
}

#[allow(clippy::too_many_arguments)]
fn degrade_to_budget(
    budget: usize,
    children: &[ChildStatus],
    store: &str,
    era_count: usize,
    thread_uri: &str,
    blocks: &[TurnBlock<'_>],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> DegradedBody {
    let eras = collapsed_eras(era_count);
    let reserve = blocks
        .len()
        .checked_sub(1)
        .map(|newest| recent_section_tokens(blocks, &[newest], chat_uri, meta).min(budget / 2))
        .unwrap_or_default();
    let census = collapsed_census(
        children,
        thread_uri,
        budget.saturating_sub(reserve + seed_tokens(store) + seed_tokens(&eras)),
    );
    let framing = seed_tokens(&census) + seed_tokens(store) + seed_tokens(&eras);
    let newest: Vec<usize> =
        (blocks.len().saturating_sub(RECENCY_FLOOR_TURNS)..blocks.len()).collect();
    let recent = bounded_recent(
        blocks,
        &newest,
        budget.saturating_sub(framing),
        chat_uri,
        meta,
    );

    let body = format!("{census}{store}{eras}{}", recent.section);
    if seed_tokens(&body) <= budget {
        return DegradedBody {
            body,
            selected: recent.selected,
        };
    }

    let recent = bounded_recent(blocks, &newest, budget, chat_uri, meta);
    let mut body = recent.section;
    if seed_tokens(&body) > budget {
        body.truncate(seed_cut(&body, budget));
    }
    DegradedBody {
        body,
        selected: recent.selected,
    }
}
