use cairn_core::internal::resource_support::values::{
    seed_tokens, NodeSeed, SeedPolicy, ThreadSeed, VerbatimTurns,
};
use cairn_db::storage::events::history::statements::JOB_RUN_ORDINALS;
use cairn_db::storage::message_replacements::JournalPosition;
use cairn_db::storage::session_rollovers::{seeding_handoff, unseen_runs, Rollover};
use cairn_db::turso::params;
use cairn_platform::stack::BoxFuture;
use cairn_tokenize::Family;

use std::collections::{HashMap, HashSet};

use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::threads::compaction::{self, ChildMark, EntrySource, RecordSections, TocEntry};
use cairn_core::threads::record::{HeadlineRow, Intent, JournalRow, ThreadRecord};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_tenets::{TenetOrigin, TenetStatus, TenetView};

use super::common::{job_status_icon, read_resource};
use super::db_rows::RowPointers;
use super::transcript::DigestCoordinate;
use super::transcript::{
    format_transcript_digest_with, group_turn_blocks, load_job_events_ordered, number_turn_blocks,
    prefix_rows_before, source_rows_through_end, DigestMeta, EventItemBoundary, EventRow,
    TurnBlock,
};
use cairn_core::transcripts::history::{load_job_history_reporting, HistoryMode};
use cairn_db::storage::message_replacements::HistoryReplacement;
use cairn_models::continuation::DigestOptions;

const RECENCY_FLOOR_TURNS: usize = 3;
const UNRESOLVED_CHILD_SHARE: usize = 50;
const ERA_MIN_SOURCE_TOKENS: usize = 8_000;

fn seed_cut(text: &str, budget: usize) -> usize {
    let mut content = budget.saturating_sub(seed_tokens(""));
    // WHY: tokenization is not additive at the message-framing boundary, so the
    // cut is measured and retreated until it fits.
    loop {
        let offset = cairn_tokenize::cut(text, content.min(u32::MAX as usize) as u32, Family::V5)
            .byte_offset;
        let tokens = seed_tokens(&text[..offset]);
        if tokens <= budget || offset == 0 {
            return offset;
        }
        content = content.saturating_sub((tokens - budget).max(1));
    }
}

const INTENT_MISSING_NOTICE: &str = "_No intent written. Patch `cairn:~/db/intent/1` with `current_intent` (where this thread is going) and `working` (what is in motion); it is the one section a rebuilt session cannot regenerate. See cairn://skills/thread-db._";

const JOURNAL_EMPTY_NOTICE: &str = "_The journal is empty. Append what this thread decides, learns and watches to `cairn:~/db/journal`; see cairn://skills/thread-db._";

const JOURNAL_OPEN_URI: &str = "cairn:~/db?sql=SELECT * FROM journal WHERE resolved_at IS NULL AND kind IN ('watch','question','queue') ORDER BY id DESC";

const JOURNAL_FULL_LINE: &str = "Full journal: `cairn:~/db/journal?order=-id`\n";

const HEADLINES_EMPTY_NOTICE: &str = "_No live headlines. When something happens that an operator away for eight hours should know, append one line with its link to `cairn:~/db/headlines`; see cairn://skills/thread-db._";

const HEADLINES_LIVE_URI: &str = "cairn:~/db?sql=SELECT * FROM headlines WHERE until > strftime('%Y-%m-%dT%H:%M:%SZ','now') ORDER BY id DESC";

const HEADLINE_EXPIRY_NOTICE_SECS: i64 = 24 * 3600;

pub(crate) const JOURNAL_BUDGET_TOKENS: usize = 2_000;

const JOURNAL_NOTE_CHARS: usize = 400;

const POINTER_SCAN_BYTES: usize = 64 * 1024;

const NO_HISTORY_NOTICE: &str =
    "_Nothing has been compacted yet; the whole session so far is below._";

const CHILDREN_NOTICE: &str = "_Read from live state as this seed was composed — not authored, not inherited. Trust it over anything your intent or journal says about where a child stands, and re-read a child only when you need detail this line does not carry._";

const CHILDREN_COLLAPSED_NOTICE: &str = "_Live state at composition, one line per child; an open child's detail is at its URI. This seed exceeded its budget, so it carries addresses where it would otherwise carry detail._";

const NO_CHILDREN_NOTICE: &str = "_This thread has no children._\n\n";
const CENSUS_TERMINAL_CHILDREN: usize = 30;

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

type Orchestrator = cairn_core::internal::orchestrator::Orchestrator;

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
    let mut carried: HashSet<(String, i64, i64)> = entries
        .iter()
        .map(|entry| {
            let (uri, start, end) = entry.dedupe_key();
            (uri.to_string(), start, end)
        })
        .collect();
    for entry in new_entries.iter() {
        let (uri, start, end) = entry.dedupe_key();
        if carried.insert((uri.to_string(), start, end)) {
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
        minted_eras.push(cairn_core::threads::compaction::EraMint {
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
    let pointers = super::status::seed_pointer_section(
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

struct ActiveSource {
    ids: Vec<String>,
    events: Vec<EventRow>,
    replacements: Vec<HistoryReplacement>,
}

async fn load_active_source(db: &LocalDb, job_id: &str) -> DbResult<ActiveSource> {
    let history = load_job_history_reporting(db, job_id, HistoryMode::Active).await?;
    Ok(ActiveSource {
        ids: history
            .events
            .iter()
            .map(|event| event.id.clone())
            .collect(),
        events: history.events.into_iter().map(EventRow::from).collect(),
        replacements: history.replacements,
    })
}

fn render_era_section(
    eras: &[cairn_core::threads::eras::ThreadEra],
    inline: usize,
    chat_uri: &str,
) -> String {
    let mut era_text = String::from("## Eras\n\n");
    let inline_count = inline.min(eras.len());
    if eras.len() > inline_count {
        era_text.push_str(&format!(
            "_{} older eras → `cairn:~/eras`._\n\n",
            eras.len() - inline_count
        ));
    }
    for era in eras.iter().take(inline_count).rev() {
        let range_uri = format!(
            "{chat_uri}?offset={}&limit={}",
            era.start_block,
            era.end_block - era.start_block + 1
        );
        era_text.push_str(&format!(
            "- **Era {}.** {} → {}\n",
            era.seq,
            era.summary.trim(),
            range_uri
        ));
    }
    if eras.is_empty() {
        era_text.push_str(NO_HISTORY_NOTICE);
        era_text.push('\n');
    }
    era_text.push('\n');
    era_text
}

const REPLACEMENT_SEED_NOTICE: &str = "_This session was rebuilt to replace an operator message. The history below ends just before that message; the corrected message follows this seed as your next input, and nothing from the exchange it replaced is carried here._";

const REPLACEMENT_RECORD_NOTICE: &str = "_The thread's record (intent, journal, headlines and tenets) is live state that may hold writes made during the replaced exchange, so this seed does not carry it. Read `cairn:~/db/intent/1` and `cairn:~/db/journal` before relying on it._";

const REPLACEMENT_EMPTY_PREFIX_NOTICE: &str =
    "## Recent\n\n_No conversation preceded the replaced message._\n";

const REPLACEMENT_REBUILT_SEED_NOTICE: &str = "_This session was rebuilt from the active history after an operator message was replaced, because no reply showed the previous session had received it. The history below includes the corrected message and everything since; your next input follows this seed._";

#[derive(Debug, Clone, Copy)]
pub(crate) enum ReplacementSourceCut<'a> {
    Before {
        boundary: EventItemBoundary<'a>,
        cut_at: i64,
    },
    ActiveTip {
        revision: i64,
    },
}

impl ReplacementSourceCut<'_> {
    fn seed_notice(&self) -> &'static str {
        match self {
            Self::Before { .. } => REPLACEMENT_SEED_NOTICE,
            Self::ActiveTip { .. } => REPLACEMENT_REBUILT_SEED_NOTICE,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn compose_replacement_thread_seed(
    orch: Option<&Orchestrator>,
    db: &LocalDb,
    job_id: &str,
    cut: ReplacementSourceCut<'_>,
    now: i64,
    policy: SeedPolicy,
    observer: &WorkObserver,
) -> Result<String, String> {
    let ReplacementPrefix {
        prefix,
        source:
            ActiveSource {
                ids,
                events: active,
                replacements,
            },
        cut_inside_last,
        cut_at,
    } = load_replacement_prefix(db, job_id, cut).await?;
    let active_blocks = group_turn_blocks(&active);
    let mut prefix_blocks = group_turn_blocks(&prefix);
    let complete_blocks =
        prefix_blocks.len() - usize::from(cut_inside_last && !prefix_blocks.is_empty());
    let audit_ids = audit_order_if_needed(db, job_id, &replacements).await?;
    let reuse = CacheReuse {
        ids: &ids,
        blocks: &active_blocks,
        replacements: &replacements,
        audit_ids: audit_ids.as_deref(),
    };
    let eras = reusable_eras(db, job_id, &reuse, complete_blocks).await?;

    let job = job_id.to_owned();
    let (coordinates, thread_id, turn_numbers) = read_resource(db, move |conn| {
        Box::pin(async move {
            let coordinates = node_coordinates(conn, &job).await.ok_or_else(|| {
                "Cannot compose a replacement seed: the node has no addressable coordinates."
                    .to_string()
            })?;
            Ok((
                coordinates,
                job_thread_id(conn, &job).await,
                job_turn_numbers(conn, &job).await,
            ))
        })
    })
    .await?;
    number_turn_blocks(&mut prefix_blocks, &turn_numbers);
    let mut children = load_children(db, thread_id.as_deref(), observer)
        .await
        .map_err(|error| format!("Failed to resolve this thread's children: {error}"))?;
    let later = children_created_since(db, thread_id.as_deref(), cut_at).await?;
    children.retain(|child| !later.contains(&child.uri));
    hydrate_armed_merges(orch, db, &mut children).await;

    let chat_uri = format!("{}/chat", coordinates.base_uri);
    let meta = DigestMeta {
        label: &coordinates.label,
        project: &coordinates.project_key,
        coordinate: coordinates.digest_coordinate(),
        status: &coordinates.status,
    };
    let budget = policy.budget_tokens;
    let era_text = render_era_section(&eras, policy.inline_eras, &chat_uri);
    let mut census = render_children(&children, now);
    if seed_tokens(&census) + seed_tokens(&era_text) > budget / 2 {
        census = collapsed_census(&children, &coordinates.base_uri, budget / 4);
    }
    let tools = thread_tools_section(db, thread_id.as_deref()).await;
    let framing = format!("{census}{tools}{era_text}");
    let body = if conversation_is_empty(&prefix) {
        format!("{framing}{REPLACEMENT_EMPTY_PREFIX_NOTICE}")
    } else {
        compose_node_body(budget, &framing, &prefix_blocks, &chat_uri, &meta).content
    };
    Ok(format!(
        "## Replacement\n\n{}\n\n## Record\n\n{REPLACEMENT_RECORD_NOTICE}\n\n{body}",
        cut.seed_notice()
    ))
}

pub(crate) async fn compose_replacement_node_seed(
    db: &LocalDb,
    job: &cairn_core::db_records::DbJob,
    cut: ReplacementSourceCut<'_>,
    budget_tokens: usize,
) -> Result<String, String> {
    let ReplacementPrefix { prefix, cut_at, .. } =
        load_replacement_prefix(db, &job.id, cut).await?;
    let job_id = job.id.clone();
    let (coordinates, artifacts, turn_numbers) = read_resource(db, move |conn| {
        Box::pin(async move {
            let coordinates = node_coordinates(conn, &job_id).await.ok_or_else(|| {
                "Cannot compose a replacement seed: the node has no addressable coordinates."
                    .to_string()
            })?;
            let artifacts = artifact_names(conn, &job_id, Some(cut_at))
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
    let meta = DigestMeta {
        label: &coordinates.label,
        project: &coordinates.project_key,
        coordinate: coordinates.digest_coordinate(),
        status: &coordinates.status,
    };
    let home = coordinates.base_uri.clone();
    let documents = render_working_documents(Some(&coordinates), &home, &artifacts);
    let mut blocks = group_turn_blocks(&prefix);
    number_turn_blocks(&mut blocks, &turn_numbers);
    let body = if conversation_is_empty(&prefix) {
        format!("{documents}{REPLACEMENT_EMPTY_PREFIX_NOTICE}")
    } else {
        compose_node_body(
            budget_tokens,
            &documents,
            &blocks,
            &format!("{home}/chat"),
            &meta,
        )
        .content
    };
    Ok(format!("## Replacement\n\n{}\n\n{body}", cut.seed_notice()))
}

fn conversation_is_empty(prefix: &[EventRow]) -> bool {
    prefix
        .iter()
        .all(|row| cairn_core::messages::replacement::is_launch_bookkeeping_type(&row.event_type))
}

struct ReplacementPrefix {
    prefix: Vec<EventRow>,
    source: ActiveSource,
    cut_inside_last: bool,
    cut_at: i64,
}

async fn load_replacement_prefix(
    db: &LocalDb,
    job_id: &str,
    cut: ReplacementSourceCut<'_>,
) -> Result<ReplacementPrefix, String> {
    let history = load_job_history_reporting(db, job_id, HistoryMode::Active)
        .await
        .map_err(|error| {
            format!("Cannot compose a replacement seed: its transcript could not be read: {error}")
        })?;
    let (prefix, cut_inside_last, cut_at) = match cut {
        ReplacementSourceCut::Before { boundary, cut_at } => {
            let boundary_turn = history
                .events
                .iter()
                .find(|event| event.id == boundary.event_id)
                .map(|event| event.turn_id.clone())
                .ok_or(
                    "Cannot compose a replacement seed: the replaced message is not in active history",
                )?;
            let prefix = prefix_rows_before(&history.events, &history.reconstruction, boundary)
                .map_err(|error| format!("Cannot compose a replacement seed: {error}"))?;
            let cut_inside_last = boundary_turn.is_none()
                || prefix
                    .last()
                    .is_some_and(|row| row.turn_id.is_none() || row.turn_id == boundary_turn);
            (prefix, cut_inside_last, cut_at)
        }
        ReplacementSourceCut::ActiveTip { revision } => {
            let read = history
                .replacements
                .last()
                .map_or(0, |change| change.revision);
            if read != revision {
                return Err(format!(
                    "Cannot compose a replacement seed: active history is at revision {read}, not the {revision} this launch read"
                ));
            }
            let rows = source_rows_through_end(&history.events, &history.reconstruction)
                .map_err(|error| format!("Cannot compose a replacement seed: {error}"))?;
            let cut_at = history
                .events
                .last()
                .map_or(i64::MIN, |event| event.created_at);
            (rows, false, cut_at)
        }
    };
    Ok(ReplacementPrefix {
        prefix,
        source: ActiveSource {
            ids: history
                .events
                .iter()
                .map(|event| event.id.clone())
                .collect(),
            events: history.events.into_iter().map(EventRow::from).collect(),
            replacements: history.replacements,
        },
        cut_inside_last,
        cut_at,
    })
}

async fn children_created_since(
    db: &LocalDb,
    thread_id: Option<&str>,
    cut_at: i64,
) -> Result<HashSet<String>, String> {
    let Some(thread_id) = thread_id else {
        return Ok(HashSet::new());
    };
    db.query_all(
        "SELECT p.key, child.number FROM issues child
           JOIN projects p ON p.id = child.project_id
          WHERE child.parent_thread_id = ?1 AND child.created_at >= ?2",
        params![thread_id.to_string(), cut_at],
        |row| {
            Ok(cairn_uri::build_issue_uri(
                &row.text(0)?,
                row.i64(1)? as i32,
            ))
        },
    )
    .await
    .map(|uris| uris.into_iter().collect())
    .map_err(|error| format!("Failed to read this thread's newer children: {error}"))
}

fn current_revision(replacements: &[HistoryReplacement]) -> i64 {
    replacements.last().map_or(0, |change| change.revision)
}

struct CacheReuse<'a, 'b> {
    ids: &'a [String],
    blocks: &'a [TurnBlock<'b>],
    replacements: &'a [HistoryReplacement],
    audit_ids: Option<&'a [String]>,
}

async fn audit_order_if_needed(
    db: &LocalDb,
    job_id: &str,
    replacements: &[HistoryReplacement],
) -> Result<Option<Vec<String>>, String> {
    if replacements
        .iter()
        .all(|change| change.context_event_id == change.cut_event_id)
    {
        return Ok(None);
    }
    let audit = load_job_history_reporting(db, job_id, HistoryMode::Audit)
        .await
        .map_err(|error| format!("Failed to read audit history for cached context: {error}"))?;
    Ok(Some(
        audit.events.into_iter().map(|event| event.id).collect(),
    ))
}

impl CacheReuse<'_, '_> {
    fn limit(&self, revision: i64) -> Result<usize, String> {
        let later: Vec<&HistoryReplacement> = self
            .replacements
            .iter()
            .filter(|change| change.revision > revision)
            .collect();
        if later.is_empty() {
            return Ok(usize::MAX);
        }
        let position = self
            .ids
            .iter()
            .position(|id| {
                later.iter().any(|change| {
                    *id == change.replacement_event_id
                        || id
                            .strip_prefix(change.cut_event_id.as_str())
                            .is_some_and(|rest| rest.starts_with(":item:"))
                })
            })
            .ok_or_else(|| {
                "a replacement's position is absent from active history, so cached thread \
                 context cannot be checked against it"
                    .to_string()
            })?;
        let mut limit = match position.checked_sub(1) {
            Some(previous) => block_index_of(self.blocks, previous),
            None => 0,
        };
        for change in later
            .iter()
            .filter(|change| change.context_event_id != change.cut_event_id)
        {
            let audit = self.audit_ids.ok_or_else(|| {
                "an earlier context boundary needs the audit order to be located".to_string()
            })?;
            let boundary = audit
                .iter()
                .position(|id| *id == change.context_event_id)
                .ok_or("a replacement's context boundary is absent from audit history")?;
            let active: HashMap<&str, usize> = self
                .ids
                .iter()
                .enumerate()
                .map(|(index, id)| (id.as_str(), index))
                .collect();
            let preceding = audit[..boundary]
                .iter()
                .rev()
                .find_map(|id| active.get(id.as_str()).copied());
            limit = limit.min(preceding.map_or(0, |at| block_index_of(self.blocks, at)));
        }
        Ok(limit)
    }
}

fn block_index_of(blocks: &[TurnBlock<'_>], position: usize) -> usize {
    let mut end = 0;
    for (index, block) in blocks.iter().enumerate() {
        end += block.events.len();
        if position < end {
            return index;
        }
    }
    blocks.len()
}

fn block_before(end_block: i64, limit: usize) -> bool {
    usize::try_from(end_block).is_ok_and(|end| end < limit)
}

async fn reusable_eras(
    db: &LocalDb,
    job_id: &str,
    reuse: &CacheReuse<'_, '_>,
    limit: usize,
) -> Result<Vec<cairn_core::threads::eras::ThreadEra>, String> {
    let mut eras = cairn_core::threads::eras::list_eras(db, job_id, i64::MAX, 0)
        .await
        .map_err(|error| format!("Failed to load thread eras: {error}"))?;
    eras.reverse();
    let mut kept = Vec::with_capacity(eras.len());
    for era in eras {
        let bound = reuse.limit(era.history_revision)?.min(limit);
        if !block_before(era.end_block, bound) {
            break;
        }
        kept.push(era);
    }
    kept.reverse();
    Ok(kept)
}

struct SourceWeights<'a, 'b> {
    blocks: &'a [TurnBlock<'b>],
    measured: Vec<Option<usize>>,
}

impl<'a, 'b> SourceWeights<'a, 'b> {
    fn new(blocks: &'a [TurnBlock<'b>]) -> Self {
        Self {
            blocks,
            measured: vec![None; blocks.len()],
        }
    }

    fn of(&mut self, index: usize) -> usize {
        let blocks = self.blocks;
        *self.measured[index].get_or_insert_with(|| seed_tokens(&block_text(&blocks[index])))
    }
}

fn era_fold_end(
    len: usize,
    live_start: usize,
    floor_start: usize,
    verbatim_budget: usize,
    mut weight: impl FnMut(usize) -> usize,
) -> Option<usize> {
    if live_start >= floor_start {
        return None;
    }
    let keep = verbatim_budget / 2;
    let decisive = verbatim_budget.max(ERA_MIN_SOURCE_TOKENS + keep);
    let (mut newest, mut kept_from, mut index) = (0usize, len, len);
    while index > live_start {
        index -= 1;
        newest += weight(index);
        if newest <= keep {
            kept_from = index;
        }
        if newest > decisive {
            return Some(kept_from.min(floor_start));
        }
    }

    let live = newest;
    if live <= verbatim_budget {
        return None;
    }
    let target = ERA_MIN_SOURCE_TOKENS.max(live.saturating_sub(keep));
    let (mut taken, mut end) = (0usize, live_start);
    while end < floor_start && taken < target {
        taken += weight(end);
        end += 1;
    }
    (end > live_start).then_some(end)
}

async fn current_session_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<String> {
    let mut rows = conn
        .query(
            "SELECT current_session_id FROM jobs WHERE id = ?1 LIMIT 1",
            params![job_id],
        )
        .await
        .ok()?;
    rows.next().await.ok()??.opt_text(0).ok()?
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChapterKind {
    Child(usize),
    Interstitial,
}

#[derive(Debug, Clone, Copy)]
struct Chapter {
    kind: ChapterKind,
    start: usize,
    end: usize,
}

struct ChapterPlan {
    chapters: Vec<Chapter>,
}

fn plan_chapters(
    blocks: &[TurnBlock<'_>],
    marks: &[ChildMark],
    open_children: &[String],
    prior_entries: &[TocEntry],
    carried_in_full: impl Fn(usize) -> bool,
    mentions: &Mentions<'_, '_>,
) -> ChapterPlan {
    let already_compacted = |index: usize| {
        prior_entries
            .iter()
            .any(|entry| (entry.start_block..=entry.end_block).contains(&(index as i64)))
    };

    let mut chapters: Vec<Chapter> = Vec::new();
    let mut open: Option<Chapter> = None;

    for (index, block) in blocks.iter().enumerate() {
        if already_compacted(index) {
            if let Some(chapter) = open.take() {
                chapters.push(chapter);
            }
            continue;
        }
        if carried_in_full(index) {
            if let Some(chapter) = open.take() {
                chapters.push(chapter);
            }
            continue;
        }

        if open_children.iter().any(|uri| mentions.names(index, uri)) {
            if let Some(chapter) = open.take() {
                chapters.push(chapter);
            }
            continue;
        }

        let kind = match marks
            .iter()
            .position(|mark| mentions.names(index, &mark.child_issue_uri))
        {
            Some(mark) => ChapterKind::Child(mark),
            None => ChapterKind::Interstitial,
        };
        let extends = match (&open, kind) {
            (Some(current), ChapterKind::Child(mark)) => current.kind == ChapterKind::Child(mark),
            (Some(current), ChapterKind::Interstitial) => {
                current.kind == ChapterKind::Interstitial && !opens_with_user_message(block)
            }
            (None, _) => false,
        };
        match (extends, open.as_mut()) {
            (true, Some(current)) => current.end = index,
            _ => {
                if let Some(chapter) = open.take() {
                    chapters.push(chapter);
                }
                open = Some(Chapter {
                    kind,
                    start: index,
                    end: index,
                });
            }
        }
    }
    if let Some(chapter) = open.take() {
        chapters.push(chapter);
    }

    ChapterPlan { chapters }
}

fn build_entry(
    chapter: &Chapter,
    blocks: &[TurnBlock<'_>],
    marks: &[ChildMark],
    chat_uri: &str,
) -> TocEntry {
    let (source, overview, content_uri, child_issue_id) = match chapter.kind {
        ChapterKind::Child(mark) => (
            EntrySource::Child,
            one_line(&marks[mark].child_title),
            marks[mark].child_issue_uri.clone(),
            Some(marks[mark].child_issue_id.clone()),
        ),
        ChapterKind::Interstitial => (
            EntrySource::Interstitial,
            interstitial_overview(&blocks[chapter.start]),
            format!(
                "{chat_uri}?offset={}&limit={}",
                chapter.start,
                chapter.end - chapter.start + 1
            ),
            None,
        ),
    };
    TocEntry {
        source,
        overview,
        content_uri,
        child_issue_id,
        start_block: chapter.start as i64,
        end_block: chapter.end as i64,
        start_turn_id: blocks[chapter.start].turn_id.map(str::to_string),
        end_turn_id: blocks[chapter.end].turn_id.map(str::to_string),
    }
}

fn render_gap_markers(selected: &[usize], total: usize, chat_uri: &str) -> String {
    let selected: HashSet<usize> = selected.iter().copied().collect();
    let mut out = String::new();
    let mut start = None;
    for index in 0..total {
        if selected.contains(&index) {
            if let Some(gap_start) = start.take() {
                out.push_str(&omitted_range_marker(gap_start, index, chat_uri));
            }
        } else if start.is_none() {
            start = Some(index);
        }
    }
    if let Some(gap_start) = start {
        out.push_str(&omitted_range_marker(gap_start, total, chat_uri));
    }
    out
}

fn omitted_range_marker(start: usize, end: usize, chat_uri: &str) -> String {
    let count = end - start;
    let noun = if count == 1 { "turn" } else { "turns" };
    format!("_{count} {noun} omitted → `{chat_uri}?offset={start}&limit={count}`._\n\n")
}

fn recent_section_tokens(
    blocks: &[TurnBlock<'_>],
    selected: &[usize],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> usize {
    let mut section = String::from("## Recent\n\n");
    section.push_str(&render_gap_markers(selected, blocks.len(), chat_uri));
    section.push_str(&render_blocks(blocks, selected, chat_uri, meta));
    seed_tokens(&section)
}

fn render_blocks(
    blocks: &[TurnBlock<'_>],
    selected: &[usize],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> String {
    if selected.is_empty() {
        return String::new();
    }
    let events: Vec<EventRow> = selected
        .iter()
        .flat_map(|index| blocks[*index].events.iter())
        .map(|event| (*event).clone())
        .collect();
    let labels: std::collections::HashMap<String, i32> = selected
        .iter()
        .filter_map(|index| {
            let block = &blocks[*index];
            Some((block.turn_id?.to_string(), block.number?))
        })
        .collect();
    format_transcript_digest_with(
        &events,
        chat_uri,
        meta,
        &labels,
        cairn_core::internal::clock::host(),
        &DigestOptions {
            latest: false,
            turn_offset: None,
            turn_limit: None,
            unabridged: true,
            inline_diffs: true,
            ..DigestOptions::default()
        },
    )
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

async fn thread_tools_section(db: &LocalDb, thread_id: Option<&str>) -> String {
    use cairn_core::tools::definition::ToolDefinition;
    use cairn_db::scoped_tools::{self, ToolOwner};

    let Some(id) = thread_id else {
        return String::new();
    };
    let rows = match scoped_tools::list(db, &ToolOwner::Thread(id.to_owned())).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, "Could not list tools for a thread seed");
            return String::new();
        }
    };
    let mut lines = rows.into_iter().filter_map(|row| {
        let tool: ToolDefinition = serde_json::from_value(row.definition).ok()?;
        let params = tool.params.keys().cloned().collect::<Vec<_>>().join(", ");
        let executor = tool.defaults.executor.map_or_else(
            || "automatic".to_string(),
            |selector| one_line(&serde_json::to_string(&selector).unwrap_or_default()),
        );
        Some(format!(
            "- {}({}): {}; executor: {}\n",
            row.name,
            one_line(&params),
            one_line(&tool.description),
            executor
        ))
    });
    let Some(first) = lines.next() else {
        return String::new();
    };
    format!(
        "## Scoped tools\n\nRead `cairn:~/tools` for definitions and invocation examples.\n\n{first}{}\n",
        lines.collect::<String>()
    )
}

async fn thread_store_census(db: &LocalDb, thread_id: Option<String>, now: i64) -> String {
    let Some(thread_id) = thread_id else {
        return String::new();
    };
    let Ok(census) = cairn_core::threads::db_store::census(db, &thread_id).await else {
        return String::new();
    };
    render_thread_store_census(&census, now)
}

async fn job_thread_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<String> {
    let mut rows = conn
        .query("SELECT thread_id FROM jobs WHERE id = ?1", params![job_id])
        .await
        .ok()?;
    rows.next().await.ok()??.get::<String>(0).ok()
}

fn render_thread_store_census(
    census: &cairn_core::threads::db_store::ThreadCensus,
    now: i64,
) -> String {
    const MAX_TABLES: usize = 8;
    const MAX_NAME_CHARS: usize = 40;
    let mut tables = census
        .tables
        .iter()
        .take(MAX_TABLES)
        .map(|(name, rows)| {
            let flattened = name
                .chars()
                .map(|ch| {
                    if ch.is_control() || ch.is_whitespace() {
                        ' '
                    } else {
                        ch
                    }
                })
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            let mut bounded = flattened.chars().take(MAX_NAME_CHARS).collect::<String>();
            if flattened.chars().count() > MAX_NAME_CHARS {
                bounded.push('…');
            }
            if bounded.is_empty() {
                bounded.push_str("(unnamed)");
            }
            format!("{bounded} {} rows", format_count(*rows))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let omitted = census.tables.len().saturating_sub(MAX_TABLES);
    if omitted > 0 {
        tables.push_str(&format!(", … {omitted} more tables → `cairn:~/db`"));
    }
    let tables = if tables.is_empty() {
        "no tables".to_string()
    } else {
        tables
    };
    let mut details = vec![tables];
    if let Some(last_write) = census.last_write {
        let elapsed = now.saturating_sub(last_write);
        details.push(if elapsed < 60 {
            "last write just now".to_string()
        } else {
            format!(
                "last write {} ago",
                cairn_core::internal::clock::format_elapsed(elapsed)
            )
        });
    }
    format!("- **Store.** `cairn:~/db` — {}.\n\n", details.join(" · "))
}

fn format_count(value: i64) -> String {
    let digits = value.to_string();
    let (sign, digits) = digits
        .strip_prefix('-')
        .map_or(("", digits.as_str()), |rest| ("-", rest));
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + sign.len());
    out.push_str(sign);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn collapsed_eras(count: usize) -> String {
    let mut out = String::from("## Eras\n\n");
    match count {
        0 => out.push_str(NO_HISTORY_NOTICE),
        1 => out.push_str("_1 era → `cairn:~/eras`._"),
        count => out.push_str(&format!("_{count} eras → `cairn:~/eras`._")),
    }
    out.push_str("\n\n");
    out
}

fn collapsed_census(children: &[ChildStatus], thread_uri: &str, budget: usize) -> String {
    let (mut open, mut terminal): (Vec<_>, Vec<_>) =
        children.iter().partition(|child| child.is_open());
    most_recently_active_first(&mut open);
    terminal.sort_by_key(|child| std::cmp::Reverse(child.resolved_at.unwrap_or(0)));
    let lines: Vec<String> = open
        .into_iter()
        .chain(terminal)
        .map(ChildStatus::census_line)
        .collect();

    let best = largest_fitting(0, lines.len(), |take| {
        seed_tokens(&render_collapsed_census(&lines, take, thread_uri)) <= budget
    });
    render_collapsed_census(&lines, best, thread_uri)
}

fn render_collapsed_census(lines: &[String], take: usize, thread_uri: &str) -> String {
    let mut out = String::from("## Children\n\n");
    out.push_str(CHILDREN_COLLAPSED_NOTICE);
    out.push_str("\n\n");
    if lines.is_empty() {
        out.push_str(NO_CHILDREN_NOTICE);
        return out;
    }
    for line in lines.iter().take(take) {
        out.push_str(line);
    }
    if take < lines.len() {
        out.push_str(&format!(
            "- _… and {} more children → `{thread_uri}?children=all`._\n",
            lines.len() - take
        ));
    }
    out.push('\n');
    out
}

struct BoundedRecent {
    section: String,
    selected: Vec<usize>,
}

fn bounded_recent(
    blocks: &[TurnBlock<'_>],
    candidates: &[usize],
    budget: usize,
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> BoundedRecent {
    let Some(&newest) = candidates.last() else {
        return BoundedRecent {
            section: String::from("## Recent\n\n"),
            selected: Vec::new(),
        };
    };

    let window = |count: usize| &candidates[candidates.len() - count..];
    let count = largest_fitting(1, candidates.len(), |count| {
        recent_section_tokens(blocks, window(count), chat_uri, meta) <= budget
    });
    let selected = window(count).to_vec();

    let mut section = String::from("## Recent\n\n");
    section.push_str(&render_gap_markers(&selected, blocks.len(), chat_uri));
    section.push_str(&render_blocks(blocks, &selected, chat_uri, meta));
    if seed_tokens(&section) <= budget {
        return BoundedRecent { section, selected };
    }

    BoundedRecent {
        section: cut_newest_turn(blocks, newest, budget, chat_uri, meta),
        selected: vec![newest],
    }
}

fn largest_fitting(floor: usize, ceiling: usize, mut fits: impl FnMut(usize) -> bool) -> usize {
    let (mut fit, mut step) = (floor, 1usize);
    while fit < ceiling {
        let probe = fit.saturating_add(step).min(ceiling);
        if !fits(probe) {
            let mut misfit = probe;
            while misfit - fit > 1 {
                let mid = fit + (misfit - fit) / 2;
                if fits(mid) {
                    fit = mid;
                } else {
                    misfit = mid;
                }
            }
            break;
        }
        fit = probe;
        step = step.saturating_mul(2);
    }
    fit
}

fn cut_newest_turn(
    blocks: &[TurnBlock<'_>],
    index: usize,
    budget: usize,
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> String {
    let mut head = String::from("## Recent\n\n");
    head.push_str(&render_gap_markers(&[index], blocks.len(), chat_uri));
    let marker = format!("\n_This turn continues → `{chat_uri}?offset={index}&limit=1`._\n\n");
    let rendered = render_blocks(blocks, &[index], chat_uri, meta);

    // WHY: a cut prefix does not tokenize as the same text does mid-document,
    // so the allowance is re-measured against the assembled section.
    let mut allowance = budget.saturating_sub(seed_tokens(&head) + seed_tokens(&marker));
    loop {
        let section = format!(
            "{head}{}{marker}",
            &rendered[..seed_cut(&rendered, allowance)]
        );
        let tokens = seed_tokens(&section);
        if tokens <= budget || allowance == 0 {
            return section;
        }
        allowance = allowance.saturating_sub((tokens - budget).max(1));
    }
}

async fn render_record(db: &LocalDb, job_id: &str, now: i64) -> RenderedRecord {
    match cairn_core::threads::record::load(db, job_id).await {
        Ok(record) => {
            let ranked = default_tenet_selector()
                .rank(
                    db,
                    &TenetSelection {
                        thread_id: &record.thread_id,
                        project_id: &record.project_id,
                        project_key: &record.project_key,
                        own: &record.tenets,
                        vectors: cairn_tenets::evidence::vectors::vector_db(db),
                        now,
                    },
                )
                .await;
            render_thread_record(&record, &ranked)
        }
        Err(error) => {
            log::warn!("thread record could not be read for job {job_id}: {error}");
            let text = format!(
                "## Intent\n\n_This thread's record could not be read ({error}). Its intent is at `cairn:~/db/intent/1` and its journal at `cairn:~/db/journal`._\n"
            );
            RenderedRecord {
                sections: RecordSections {
                    intent: text.len() as i64,
                    ..RecordSections::default()
                },
                text,
                pointers: RecordPointers::default(),
            }
        }
    }
}

pub(crate) struct RenderedRecord {
    pub text: String,
    pub sections: RecordSections,
    pointers: RecordPointers,
}

#[derive(Default)]
struct RecordPointers {
    found: RowPointers,
    tracked: usize,
}

fn record_pointers(record: &ThreadRecord, shown: &[&JournalRow]) -> RecordPointers {
    let mut found = RowPointers::scanning_at_most(POINTER_SCAN_BYTES);
    found.collect(&record.intent.current_intent, None);
    found.collect(&record.intent.working, None);
    let tracked = found.spellings.len();
    let mut newest_first = shown.to_vec();
    newest_first.sort_unstable_by_key(|row| std::cmp::Reverse(row.id));
    for row in newest_first {
        found.collect_refs(&row.refs);
        let (note, clipped) = visible_note(row);
        let whole = if clipped {
            note.rsplit_once(' ').map_or("", |(whole, _)| whole)
        } else {
            &note
        };
        found.collect(whole, None);
    }
    for row in &record.headlines {
        found.collect_refs(std::slice::from_ref(&row.link));
        found.collect(&row.line, None);
    }
    RecordPointers { found, tracked }
}

pub(crate) fn render_thread_record(
    record: &ThreadRecord,
    ranked: &[RankedTenet],
) -> RenderedRecord {
    let intent = format!("## Intent\n\n{}", render_intent(&record.intent));
    let (journal, shown) = render_journal(record);
    let pointers = record_pointers(record, &shown);
    let journal = format!("\n## Journal\n\n{journal}");
    let headlines = format!("\n## Headlines\n\n{}", render_headlines(record));
    let mut tenets = render_tenets(record, ranked);
    if !tenets.is_empty() {
        let first = [
            &mut tenets.awaiting,
            &mut tenets.full,
            &mut tenets.related,
            &mut tenets.index,
        ]
        .into_iter()
        .find(|section| !section.is_empty());
        if let Some(first) = first {
            first.insert_str(0, "\n## Tenets\n");
        }
    }
    let sections = RecordSections {
        intent: intent.len() as i64,
        journal: journal.len() as i64,
        headlines: headlines.len() as i64,
        tenets_awaiting: tenets.awaiting.len() as i64,
        tenets_full: tenets.full.len() as i64,
        tenets_related: tenets.related.len() as i64,
        tenets_index: tenets.index.len() as i64,
    };
    RenderedRecord {
        text: format!(
            "{intent}{journal}{headlines}{}{}{}{}",
            tenets.awaiting, tenets.full, tenets.related, tenets.index
        ),
        sections,
        pointers,
    }
}

fn render_intent(intent: &Intent) -> String {
    let mut out = String::new();
    match intent.current_intent.trim() {
        "" => out.push_str(INTENT_MISSING_NOTICE),
        current => out.push_str(current),
    }
    out.push('\n');
    let working = intent.working.trim();
    if !working.is_empty() {
        out.push_str("\n### Working (volatile)\n\n");
        out.push_str(working);
        out.push('\n');
    }
    out
}

fn render_journal(record: &ThreadRecord) -> (String, Vec<&JournalRow>) {
    if record.open_total == 0 && record.journal_recent.is_empty() {
        return (format!("{JOURNAL_EMPTY_NOTICE}\n"), Vec::new());
    }
    let pointer = |hidden: usize| {
        if hidden == 0 {
            String::new()
        } else {
            format!("_{hidden} more open → `{JOURNAL_OPEN_URI}`_\n")
        }
    };
    let reserve = format!("{}\n{JOURNAL_FULL_LINE}", pointer(record.open_total));
    let fits = |lines: &str| seed_tokens(&format!("{lines}{reserve}")) <= JOURNAL_BUDGET_TOKENS;

    let mut open = String::new();
    let mut shown = Vec::new();
    for row in &record.journal_open {
        let candidate = format!("{open}{}", journal_line(row));
        if !fits(&candidate) {
            break;
        }
        open = candidate;
        shown.push(row);
    }
    let hidden = record.open_total.saturating_sub(shown.len());
    let mut recent = String::new();
    for row in &record.journal_recent {
        let candidate = format!("{recent}{}", journal_line(row));
        if fits(&format!("{open}{candidate}")) {
            recent = candidate;
            shown.push(row);
        }
    }
    let text = format!("{open}{}{recent}\n{JOURNAL_FULL_LINE}", pointer(hidden));
    (text, shown)
}

fn visible_note(row: &JournalRow) -> (String, bool) {
    let collapsed = row.note.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > JOURNAL_NOTE_CHARS {
        let cut: String = collapsed.chars().take(JOURNAL_NOTE_CHARS).collect();
        (cut.trim_end().to_owned(), true)
    } else {
        (collapsed, false)
    }
}

fn journal_line(row: &JournalRow) -> String {
    let (mut note, clipped) = visible_note(row);
    if clipped {
        note.push_str(&format!("… (full: cairn:~/db/journal/{})", row.id));
    }
    let date = row.ts.get(..10).unwrap_or(&row.ts);
    let mut line = format!("- **{}** #{} · {date} — {note}", row.kind, row.id);
    if !row.refs.is_empty() {
        line.push_str(&format!(" (refs: {})", row.refs.join(", ")));
    }
    line.push('\n');
    line
}

fn render_headlines(record: &ThreadRecord) -> String {
    let reader = &record.headline_reader;
    let read_through = format!("{}\n", reader.read_through_line(record.read_at));
    if record.headlines.is_empty() && record.headlines_live == 0 {
        let mut out = format!("{HEADLINES_EMPTY_NOTICE}\n");
        if reader.cursor.is_some() {
            out.push_str(&read_through);
        }
        return out;
    }
    let mut out = read_through;
    out.extend(
        record
            .headlines
            .iter()
            .map(|row| headline_line(row, reader)),
    );
    let hidden = record.headlines_live.saturating_sub(record.headlines.len());
    if hidden > 0 {
        out.push_str(&format!("_{hidden} more live → `{HEADLINES_LIVE_URI}`_\n"));
    }
    out
}

fn headline_line(
    row: &HeadlineRow,
    reader: &cairn_core::threads::headlines::ReaderCursor,
) -> String {
    let text = row.line.split_whitespace().collect::<Vec<_>>().join(" ");
    let mark = if reader.has_seen(row.id) {
        "seen"
    } else {
        "new"
    };
    let mut line = format!("- #{} · {mark} — {text} ({})", row.id, row.link);
    if row.seconds_left <= HEADLINE_EXPIRY_NOTICE_SECS {
        let hours = ((row.seconds_left + 3599) / 3600).max(1);
        line.push_str(&format!(" · expires in {hours}h"));
    }
    line.push('\n');
    line
}

pub(crate) const TENET_FULL_BUDGET_TOKENS: usize = 3_000;

pub(crate) const TENET_AWAITING_BUDGET_TOKENS: usize = 1_500;

pub(crate) const TENET_INDEX_BUDGET_TOKENS: usize = 1_500;

const TENET_INDEX_SENTENCE_CHARS: usize = 160;

const RELATED_MIN_SIMILARITY: f32 = 0.5;

const RECENT_EVIDENCE_BOOST: f32 = 0.05;

pub(crate) struct TenetSelection<'a> {
    pub thread_id: &'a str,
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub own: &'a [TenetView],
    pub vectors: &'a LocalDb,
    pub now: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct RankedTenet {
    pub tenet: TenetView,
    pub own: bool,
}

pub(crate) trait TenetSelector: Send + Sync {
    fn rank<'a>(
        &'a self,
        db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>>;
}

pub(crate) struct RecencySelector;

impl TenetSelector for RecencySelector {
    fn rank<'a>(
        &'a self,
        _db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>> {
        Box::pin(async move { recency_rank(input.own) })
    }
}

fn recency_rank(own: &[TenetView]) -> Vec<RankedTenet> {
    let mut approved: Vec<_> = own
        .iter()
        .filter(|view| view.row.status == TenetStatus::Approved)
        .cloned()
        .collect();
    approved.sort_by_key(|view| {
        (
            std::cmp::Reverse(view.row.answered_at.unwrap_or(0)),
            std::cmp::Reverse(view.row.number),
        )
    });
    approved
        .into_iter()
        .map(|tenet| RankedTenet { tenet, own: true })
        .collect()
}

pub(crate) struct RelevanceSelector;

impl TenetSelector for RelevanceSelector {
    fn rank<'a>(
        &'a self,
        db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>> {
        Box::pin(async move {
            match relevance_rank(db, input).await {
                Ok(Some(ranked)) => ranked,
                Ok(None) => RecencySelector.rank(db, input).await,
                Err(error) => {
                    log::warn!("tenet relevance ranking failed; ranking by recency: {error}");
                    RecencySelector.rank(db, input).await
                }
            }
        })
    }
}

async fn relevance_rank(
    db: &LocalDb,
    input: &TenetSelection<'_>,
) -> Result<Option<Vec<RankedTenet>>, String> {
    use cairn_tenets::evidence::vectors::{resource_vector, tenet_vectors_for};

    let open_children = db
        .query_all(
            concat!(
                "SELECT number FROM issues
             WHERE parent_thread_id = ?1 AND status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            params![input.thread_id],
            |row| row.i64(0),
        )
        .await
        .map_err(|error| format!("failed to read open children: {error}"))?;
    let work_uris: Vec<String> = open_children
        .into_iter()
        .map(|number| cairn_uri::build_issue_uri(input.project_key, number as i32))
        .collect();
    let mut work: Vec<(cairn_embeddings::VectorKey, Vec<f32>)> = Vec::new();
    for uri in &work_uris {
        if let Some(stored) = resource_vector(input.vectors, uri)
            .await
            .map_err(|error| format!("failed to read the vector of {uri}: {error}"))?
        {
            work.push(stored);
        }
    }
    if work.is_empty() {
        return Ok(None);
    }

    let approved = cairn_tenets::list(
        db,
        input.project_id,
        &cairn_tenets::TenetFilter {
            statuses: vec![TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await?;
    let candidates: Vec<TenetView> = input
        .own
        .iter()
        .filter(|view| view.row.status == TenetStatus::Approved)
        .cloned()
        .chain(
            approved
                .iter()
                .filter(|view| view.row.proposing_thread_id != input.thread_id)
                .cloned(),
        )
        .collect();

    let mut tenet_vectors: Vec<(cairn_embeddings::VectorKey, HashMap<String, Vec<f32>>)> =
        Vec::new();
    for (key, _) in &work {
        if tenet_vectors.iter().any(|(known, _)| known == key) {
            continue;
        }
        let vectors = tenet_vectors_for(input.vectors, input.project_key, key, &candidates)
            .await
            .map_err(|error| format!("failed to read tenet vectors: {error}"))?;
        tenet_vectors.push((key.clone(), vectors));
    }
    let similarity = |view: &TenetView| -> Option<f32> {
        work.iter()
            .filter_map(|(key, other)| {
                let (_, space) = tenet_vectors.iter().find(|(known, _)| known == key)?;
                let vector = space.get(&view.uri)?;
                (vector.len() == other.len())
                    .then(|| cairn_embeddings::vector::cosine_similarity(vector, other))
            })
            .reduce(f32::max)
    };
    let recent_since = input.now - cairn_tenets::evidence::RECENT_EVIDENCE_SECS;
    let score = |view: &TenetView, raw: f32| -> f32 {
        let recent = view
            .evidence
            .iter()
            .any(|evidence| evidence.evaluated_at >= recent_since);
        raw + if recent { RECENT_EVIDENCE_BOOST } else { 0.0 }
    };
    let best_first = |a: &(f32, TenetView), b: &(f32, TenetView)| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.1.row.number.cmp(&b.1.row.number))
    };

    let mut scored_own: Vec<(f32, TenetView)> = Vec::new();
    let mut unscored_own: Vec<TenetView> = Vec::new();
    for view in input
        .own
        .iter()
        .filter(|view| view.row.status == TenetStatus::Approved)
    {
        match similarity(view) {
            Some(raw) => scored_own.push((score(view, raw), view.clone())),
            None => unscored_own.push(view.clone()),
        }
    }
    scored_own.sort_by(best_first);

    let mut related: Vec<(f32, TenetView)> = approved
        .into_iter()
        .filter(|view| view.row.proposing_thread_id != input.thread_id)
        .filter_map(|view| {
            let raw = similarity(&view)?;
            (raw >= RELATED_MIN_SIMILARITY).then(|| (score(&view, raw), view))
        })
        .collect();
    related.sort_by(best_first);

    let mut ranked: Vec<RankedTenet> = scored_own
        .into_iter()
        .map(|(_, tenet)| RankedTenet { tenet, own: true })
        .collect();
    ranked.extend(recency_rank(&unscored_own));
    ranked.extend(
        related
            .into_iter()
            .map(|(_, tenet)| RankedTenet { tenet, own: false }),
    );
    Ok(Some(ranked))
}

pub(crate) fn default_tenet_selector() -> &'static dyn TenetSelector {
    &RelevanceSelector
}

#[derive(Default)]
struct RenderedTenets {
    awaiting: String,
    full: String,
    related: String,
    index: String,
}

impl RenderedTenets {
    fn is_empty(&self) -> bool {
        self.awaiting.is_empty()
            && self.full.is_empty()
            && self.related.is_empty()
            && self.index.is_empty()
    }
}

fn bounded_section(
    heading: &str,
    lines: impl Iterator<Item = String>,
    total: usize,
    budget: usize,
    overflow: impl Fn(usize) -> String,
) -> String {
    let reserve = overflow(total);
    let mut body = String::new();
    let mut shown = 0;
    for line in lines {
        let candidate = format!("{body}{line}");
        if seed_tokens(&format!("{heading}{candidate}{reserve}")) > budget {
            break;
        }
        body = candidate;
        shown += 1;
    }
    format!("{heading}{body}{}", overflow(total - shown))
}

fn render_tenets(projection: &ThreadRecord, ranked: &[RankedTenet]) -> RenderedTenets {
    let mut out = RenderedTenets::default();
    let tenets = cairn_uri::build_project_tenets_uri(&projection.project_key);
    let thread = &projection.thread_name;

    let visible: Vec<&TenetView> = projection
        .tenets
        .iter()
        .filter(|view| {
            !matches!(
                view.row.status,
                TenetStatus::Withdrawn | TenetStatus::Retired
            )
        })
        .collect();
    let mut awaiting: Vec<&TenetView> = visible
        .iter()
        .copied()
        .filter(|view| view.row.status == TenetStatus::Proposed || view.rewording.is_some())
        .collect();
    awaiting.sort_by_key(|view| view.row.number);
    if !awaiting.is_empty() {
        out.awaiting = bounded_section(
            "\n### Awaiting verdict\n\n",
            awaiting.iter().map(|view| render_awaiting_tenet(view)),
            awaiting.len(),
            TENET_AWAITING_BUDGET_TOKENS,
            |hidden| {
                if hidden == 0 {
                    String::new()
                } else {
                    format!(
                        "_{hidden} more awaiting a verdict → `{tenets}?status=proposed&thread={thread}`_\n"
                    )
                }
            },
        );
    }

    let mut full = String::new();
    let mut shown: HashSet<i64> = HashSet::new();
    for ranked in ranked.iter().filter(|ranked| ranked.own) {
        let view = &ranked.tenet;
        if view.row.status != TenetStatus::Approved || shown.contains(&view.row.number) {
            continue;
        }
        let candidate = format!("{full}{}", render_full_tenet(view));
        if seed_tokens(&candidate) <= TENET_FULL_BUDGET_TOKENS {
            full = candidate;
            shown.insert(view.row.number);
        }
    }
    let mut related = String::new();
    for ranked in ranked.iter().filter(|ranked| !ranked.own) {
        let view = &ranked.tenet;
        if view.row.status != TenetStatus::Approved {
            continue;
        }
        let candidate = format!("{related}{}", render_related_tenet(view));
        if seed_tokens(&format!("{full}{candidate}")) <= TENET_FULL_BUDGET_TOKENS {
            related = candidate;
        }
    }
    if !full.is_empty() {
        out.full = format!("\n### Approved\n\n{full}");
    }
    if !related.is_empty() {
        out.related = format!("\n### Related tenets from other threads\n\n{related}");
    }

    if !visible.is_empty() {
        let mut index: Vec<&TenetView> = visible
            .iter()
            .copied()
            .filter(|view| {
                view.row.status != TenetStatus::Proposed && !shown.contains(&view.row.number)
            })
            .collect();
        index.sort_by_key(|view| std::cmp::Reverse(view.row.number));
        if !index.is_empty() {
            out.index = bounded_section(
                "\n### Tenet index\n\n",
                index.iter().map(|view| render_index_tenet(view)),
                index.len(),
                TENET_INDEX_BUDGET_TOKENS,
                |hidden| {
                    if hidden == 0 {
                        String::new()
                    } else {
                        format!("_{hidden} older not listed → `{tenets}?thread={thread}`_\n")
                    }
                },
            );
        }

        out.index.push_str(&format!(
            "\nFull text: {tenets}/<n> · all of this thread's: {tenets}?thread={thread}\n"
        ));
    }
    out
}

fn tenet_date(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| at.to_string())
}

fn render_awaiting_tenet(view: &TenetView) -> String {
    if let Some(rewording) = view
        .rewording
        .as_ref()
        .filter(|_| view.row.status != TenetStatus::Proposed)
    {
        return format!(
            "- **#{}** {} (proposed {}) — {}\n",
            view.row.number,
            if rewording.proposed_retire {
                "retirement"
            } else {
                "rewording"
            },
            tenet_date(rewording.at),
            rewording.statement
        );
    }
    format!(
        "- **#{}** (proposed {}) — {}\n",
        view.row.number,
        tenet_date(view.row.created_at),
        view.row.statement
    )
}

fn render_full_tenet(view: &TenetView) -> String {
    render_tenet_entry(view, None)
}

fn render_related_tenet(view: &TenetView) -> String {
    render_tenet_entry(view, Some(&view.proposing_thread))
}

fn render_tenet_entry(view: &TenetView, from_thread: Option<&str>) -> String {
    let row = &view.row;
    let from = from_thread
        .map(|thread| format!("{thread}, "))
        .unwrap_or_default();
    let mut entry = format!(
        "- **#{}** ({from}approved by {}, {}) — {}\n",
        row.number,
        view.answerer_label.as_deref().unwrap_or("the operator"),
        tenet_date(row.answered_at.unwrap_or(row.updated_at)),
        row.statement
    );
    if let Some(rationale) = &row.rationale {
        entry.push_str(&format!("  rationale: {rationale}\n"));
    }
    if let Some(comment) = &row.comment {
        entry.push_str(&format!("  comment: {comment}\n"));
    }
    if !row.supersedes.is_empty() {
        let previous: Vec<String> = row.supersedes.iter().map(|n| format!("#{n}")).collect();
        entry.push_str(&format!("  supersedes {}\n", previous.join(", ")));
    }
    if row.origin == TenetOrigin::MigratedRuling {
        if let Some(slug) = &row.slug {
            entry.push_str(&format!("  slug: `{slug}`\n"));
        }
    }
    if !view.evidence.is_empty() {
        let references = view
            .evidence
            .iter()
            .take(3)
            .map(|evidence| {
                format!(
                    "{} {} ({:.2}, {}{})",
                    evidence.sign,
                    evidence.source_uri,
                    evidence.confidence,
                    cairn_tenets::evidence::utc_date(evidence.evaluated_at, "%m-%d"),
                    if evidence.dismissal.is_some() {
                        ", dismissed"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        entry.push_str(&format!("  evidence: {references}\n"));
    }
    entry
}

fn render_index_tenet(view: &TenetView) -> String {
    let row = &view.row;
    let mut line = format!(
        "- #{} · {} · {}",
        row.number,
        row.status.as_str(),
        tenet_first_sentence(&row.statement, TENET_INDEX_SENTENCE_CHARS)
    );
    if let Some(slug) = &row.slug {
        line.push_str(&format!(" [{slug}]"));
    }
    line.push('\n');
    line
}

fn tenet_first_sentence(text: &str, max: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let end = collapsed
        .char_indices()
        .find(|(index, ch)| {
            matches!(ch, '.' | '!' | '?')
                && collapsed[index + ch.len_utf8()..]
                    .chars()
                    .next()
                    .is_none_or(char::is_whitespace)
        })
        .map(|(index, ch)| index + ch.len_utf8())
        .unwrap_or(collapsed.len());
    let sentence = collapsed[..end].trim();
    if sentence.chars().count() <= max {
        return sentence.to_string();
    }
    let truncated: String = sentence.chars().take(max.saturating_sub(1)).collect();
    format!("{}…", truncated.trim_end())
}

fn block_text(block: &TurnBlock<'_>) -> String {
    let mut text = String::new();
    for event in block.events.iter() {
        text.push_str(&event.data);
        text.push('\n');
    }
    text
}

fn block_mentions(block: &TurnBlock<'_>, uri: &str) -> bool {
    block
        .events
        .iter()
        .any(|event| mentions_uri(&event.data, uri))
}

const ISSUE_SCHEME: &str = "cairn://p/";

struct Mentions<'a, 'b> {
    blocks: &'a [TurnBlock<'b>],
    ids: HashMap<String, u32>,
    named: Vec<Vec<u32>>,
}

impl<'a, 'b> Mentions<'a, 'b> {
    fn none(blocks: &'a [TurnBlock<'b>]) -> Self {
        Self::index(blocks, std::iter::empty())
    }

    fn index<'u>(blocks: &'a [TurnBlock<'b>], uris: impl IntoIterator<Item = &'u str>) -> Self {
        let mut ids: HashMap<String, u32> = HashMap::new();
        let mut longest_project = 0;
        for uri in uris {
            if let Some(project) = canonical_issue_project(uri) {
                longest_project = longest_project.max(project.len());
                let next = ids.len() as u32;
                ids.entry(uri.to_string()).or_insert(next);
            }
        }
        let named = if ids.is_empty() {
            vec![Vec::new(); blocks.len()]
        } else {
            blocks
                .iter()
                .map(|block| {
                    let mut found: Vec<u32> = Vec::new();
                    for event in &block.events {
                        for (at, _) in event.data.match_indices(ISSUE_SCHEME) {
                            let id = issue_uri_at(&event.data, at, longest_project)
                                .and_then(|uri| ids.get(uri));
                            if let Some(id) = id {
                                if !found.contains(id) {
                                    found.push(*id);
                                }
                            }
                        }
                    }
                    found
                })
                .collect()
        };
        Self { blocks, ids, named }
    }

    fn names(&self, index: usize, uri: &str) -> bool {
        match self.ids.get(uri) {
            Some(id) => self.named[index].contains(id),
            None => block_mentions(&self.blocks[index], uri),
        }
    }
}

fn canonical_issue_project(uri: &str) -> Option<&str> {
    let (project, number) = uri.strip_prefix(ISSUE_SCHEME)?.split_once('/')?;
    (!project.is_empty() && !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        .then_some(project)
}

fn issue_uri_at(text: &str, at: usize, longest_project: usize) -> Option<&str> {
    let start = at + ISSUE_SCHEME.len();
    let rest = &text.as_bytes()[start..];
    let slash = rest
        .iter()
        .take(longest_project + 1)
        .position(|byte| *byte == b'/')
        .filter(|slash| *slash > 0)?;
    let digits = rest[slash + 1..]
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    (digits > 0).then(|| &text[at..start + slash + 1 + digits])
}

fn mentions_uri(haystack: &str, uri: &str) -> bool {
    let mut from = 0;
    while let Some(offset) = haystack[from..].find(uri) {
        let at = from + offset;
        let after = haystack[at + uri.len()..].chars().next();
        if !matches!(after, Some(character) if character.is_ascii_digit()) {
            return true;
        }
        from = at + uri.len();
    }
    false
}

fn opens_with_user_message(block: &TurnBlock<'_>) -> bool {
    user_message(block).is_some()
}

fn user_message(block: &TurnBlock<'_>) -> Option<String> {
    for event in block.events.iter() {
        if event.event_type != "user" {
            continue;
        }
        let data = serde_json::from_str::<serde_json::Value>(&event.data).ok()?;
        let content = data.get("content")?.as_str()?;
        if content.contains("<system-reminder>") {
            continue;
        }
        return Some(content.to_string());
    }
    None
}

fn assistant_message(block: &TurnBlock<'_>) -> Option<String> {
    block.events.iter().find_map(|event| {
        if event.event_type != "assistant" {
            return None;
        }
        serde_json::from_str::<serde_json::Value>(&event.data)
            .ok()?
            .get("content")?
            .as_str()
            .map(str::to_string)
    })
}

fn interstitial_overview(block: &TurnBlock<'_>) -> String {
    let source = user_message(block)
        .or_else(|| assistant_message(block))
        .unwrap_or_default();
    let summary = first_sentence(&source);
    if summary.is_empty() {
        "conversation".to_string()
    } else {
        summary
    }
}

fn first_sentence(content: &str) -> String {
    let mut body = content.trim();
    while body.starts_with('[') {
        match body.find(']') {
            Some(end) => body = body[end + 1..].trim_start(),
            None => break,
        }
    }
    if let Some(start) = body.find("<system-reminder>") {
        let tail = body[start..]
            .find("</system-reminder>")
            .map(|end| &body[start + end + "</system-reminder>".len()..])
            .unwrap_or("");
        body = tail.trim_start();
    }
    let body = body.trim_start_matches(['#', '*', '-', ' ']).trim();
    let end = body
        .find(['.', '!', '?', '\n'])
        .map(|index| index + 1)
        .unwrap_or(body.len());
    one_line(body[..end].trim_end_matches(['.', '\n']))
}

fn one_line(value: &str) -> String {
    const MAX: usize = 120;
    let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= MAX {
        return collapsed;
    }
    let truncated: String = collapsed.chars().take(MAX).collect();
    format!("{}…", truncated.trim_end())
}

struct NodeCoordinates {
    base_uri: String,
    project_key: String,
    thread_name: Option<String>,
    thread_home: Option<cairn_uri::ThreadHome>,
    number: i32,
    exec_seq: i32,
    label: String,
    status: String,
}

impl NodeCoordinates {
    fn digest_coordinate(&self) -> DigestCoordinate<'_> {
        match self.thread_name.as_deref() {
            Some(name) => DigestCoordinate::Thread { name },
            None => DigestCoordinate::Issue {
                number: self.number,
                exec_seq: self.exec_seq,
            },
        }
    }
}

async fn job_turn_numbers(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> std::collections::HashMap<String, i32> {
    cairn_db::storage::address_lookup::job_turn_number_map(conn, job_id)
        .await
        .unwrap_or_default()
}

async fn node_coordinates(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<NodeCoordinates> {
    let base_uri = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, job_id)
        .await
        .ok()
        .flatten()?;
    let mut rows = conn
        .query(
            "SELECT p.key, i.number, COALESCE(e.seq, 1),
                    COALESCE(j.node_name, j.uri_segment), j.status, t.name,
                    (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
             FROM jobs j
             LEFT JOIN issues i ON i.id = j.issue_id
             LEFT JOIN jobs parent ON j.parent_job_id = parent.id
             LEFT JOIN threads t ON t.id = COALESCE(j.thread_id, parent.thread_id)
             JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id)
             LEFT JOIN executions e ON e.id = j.execution_id
             WHERE j.id = ?1 LIMIT 1",
            params![job_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let thread_home = match row.opt_text(5).ok()? {
        Some(name) => Some(cairn_db::lineage::thread_home(name, row.opt_text(6).ok()?)),
        None => None,
    };
    Some(NodeCoordinates {
        base_uri,
        project_key: row.text(0).ok()?,
        thread_name: thread_home.as_ref().map(|home| home.path()),
        thread_home,
        number: row.opt_i64(1).ok()?.unwrap_or_default() as i32,
        exec_seq: row.opt_i64(2).ok()?.unwrap_or_default() as i32,
        label: row
            .opt_text(3)
            .ok()?
            .unwrap_or_else(|| "thread".to_string()),
        status: row.text(4).ok()?,
    })
}

// WHY: Turso keeps no statistics. Left to choose, it drove these statements
// from the facet tables and scanned them whole, so each names the indexes that
// start from the thread's children and seek each facet per child.
const CHILDREN_SQL: &str = "SELECT child.id, p.key, child.number, child.title, child.status,
            parent_project.key, parent.number,
            COALESCE(child.merged_at, child.closed_at, child.done_at, child.completed_at),
            child.done_title
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN projects p ON p.id = child.project_id
       LEFT JOIN issues parent ON parent.id = child.parent_issue_id
       LEFT JOIN projects parent_project ON parent_project.id = parent.project_id
      WHERE child.parent_thread_id = ?1
      ORDER BY child.number ASC";

const CHILD_NODES_SQL: &str = concat!("SELECT child.id, COALESCE(j.node_name, j.uri_segment),
            CASE WHEN j.status = 'running'
                       AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id
                                         AND NOT ", cairn_db::primer_run_sql!("r"), ")
                 THEN 'not_launched' ELSE j.status END,
            j.id
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       CROSS JOIN jobs j INDEXED BY idx_jobs_issue_id ON j.issue_id = child.id
       CROSS JOIN executions e INDEXED BY idx_executions_hold_facts ON e.id = j.execution_id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (", cairn_db::resolved_issue_statuses_sql!(), ")
        AND j.parent_job_id IS NULL
        AND e.seq = (SELECT MAX(latest.seq) FROM executions latest
                      WHERE latest.issue_id = child.id)
        AND j.id = (SELECT latest.id FROM jobs latest
                     WHERE latest.execution_id = j.execution_id
                       AND COALESCE(latest.recipe_node_id, latest.uri_segment, latest.node_name, latest.id)
                         = COALESCE(j.recipe_node_id, j.uri_segment, j.node_name, j.id)
                     ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1)
      ORDER BY j.created_at ASC");

const CHILD_PRS_SQL: &str = concat!(
    "SELECT child.id, m.github_pr_number, m.status, m.id
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN merge_requests m ON m.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
        AND (m.github_pr_number > 0 OR m.status = 'open')
      ORDER BY m.opened_at ASC, m.id"
);

const CHILD_QUESTIONS_SQL: &str = concat!(
    concat!(
        "SELECT child.id, COUNT(*)
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN runs r INDEXED BY idx_runs_issue_id ON r.issue_id = child.id
       JOIN prompts p INDEXED BY idx_prompts_run_id ON p.run_id = r.id
       JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
       LEFT JOIN turns pt ON pt.id = p.turn_id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")
        AND p.answered_at IS NULL
        AND "
    ),
    cairn_db::pending_question_sql!(),
    "
      GROUP BY child.id"
);

const OWN_OPEN_QUESTIONS_SQL: &str = concat!(
    "SELECT p.uri_segment, p.questions, p.created_at, p.background,
            (SELECT c.until_json FROM ask_conditions c
              WHERE c.ask_kind = 'question' AND c.ask_id = p.id AND c.fired_at IS NULL)
       FROM runs r
       JOIN prompts p ON p.run_id = r.id
       JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
       LEFT JOIN turns pt ON pt.id = p.turn_id
      WHERE r.job_id = ?1 AND ",
    cairn_db::pending_question_sql!(),
    "
      ORDER BY p.created_at DESC, p.id DESC"
);

const OPEN_QUESTIONS_CAP: usize = 10;

async fn open_questions_census(db: &LocalDb, job_id: &str, base_uri: &str, now: i64) -> String {
    let rows: Vec<_> = db
        .query_all(OWN_OPEN_QUESTIONS_SQL, (job_id.to_string(),), |row| {
            Ok((
                row.opt_text(0)?,
                row.text(1)?,
                row.i64(2)?,
                row.i64(3)? != 0,
                row.opt_text(4)?,
            ))
        })
        .await
        .unwrap_or_else(|error| {
            log::warn!("failed to read a thread's open questions for its seed: {error}");
            Vec::new()
        })
        .into_iter()
        .filter_map(|(segment, questions, created_at, background, until)| {
            let Some(uri) = segment.as_deref().and_then(|segment| {
                cairn_core::internal::authorization::prompts::question_uri_under_home(
                    base_uri, segment,
                )
            }) else {
                log::warn!("an open question of thread job {job_id} has no addressable segment");
                return None;
            };
            Some((uri, questions, created_at, background, until))
        })
        .collect();
    if rows.is_empty() {
        return String::new();
    }
    let vocabulary = cairn_core::internal::execution::gates::authoring::gate_vocabulary();
    let mut out = String::from("## Questions awaiting the operator\n\n");
    for (uri, questions, created_at, background, until) in rows.iter().take(OPEN_QUESTIONS_CAP) {
        let first = serde_json::from_str::<Vec<cairn_core::models::question::Question>>(questions)
            .ok()
            .and_then(|questions| questions.into_iter().next())
            .map(|question| question.question)
            .unwrap_or_default();
        let line: String = first.lines().next().unwrap_or_default().trim().to_string();
        let line = match line.char_indices().nth(100) {
            Some((cut, _)) => format!("{}…", &line[..cut]),
            None => line,
        };
        let age =
            cairn_core::internal::clock::format_elapsed(now.saturating_sub(*created_at).max(0));
        out.push_str(&format!("- {uri} · {line} · asked {age} ago"));
        if *background {
            out.push_str(" · non-blocking");
        }
        if let Some(until) = until.as_deref() {
            let clauses = cairn_core::internal::execution::approvals::parse_until(until);
            if !clauses.is_empty() {
                out.push_str(&format!(
                    " · closes when {}",
                    cairn_core::internal::execution::approvals::render_until(&vocabulary, &clauses)
                ));
            }
        }
        out.push('\n');
    }
    if rows.len() > OPEN_QUESTIONS_CAP {
        out.push_str(&format!(
            "- +{} more at cairn:~/questions?state=open\n",
            rows.len() - OPEN_QUESTIONS_CAP
        ));
    }
    out.push('\n');
    out
}

const CHILD_CHECKS_SQL: &str = concat!(
    "SELECT child.id, o.check_name, o.job_id, o.ran_at
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN jobs j ON j.issue_id = child.id
       JOIN check_result_observations o ON o.job_id = j.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
      ORDER BY o.ran_at ASC"
);

macro_rules! child_run_newest_event {
    () => {
        "(SELECT e.timestamp FROM events e INDEXED BY idx_events_run_sequence
              WHERE e.run_id = r.id
              ORDER BY e.sequence DESC LIMIT 1)"
    };
}

const CHILD_ACTIVITY_SQL: &str = concat!(
    "SELECT child.id,
            COALESCE(
              (SELECT m.last_event_at FROM history_tier_runs m
                 JOIN history_tier h ON h.scope_id = m.scope_id
                WHERE m.run_id = r.id AND h.evicted_at IS NOT NULL),
              ",
    child_run_newest_event!(),
    concat!(
        ")
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN runs r ON r.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")"
    )
);

const CHILD_ACTIVITY_HOT_SQL: &str = concat!(
    "SELECT child.id, ",
    child_run_newest_event!(),
    concat!(
        "
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN runs r ON r.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")"
    )
);

fn child_activity_sql(db: &LocalDb) -> &'static str {
    if cairn_core_base::storage::events::history::archived_run_sql(db, "r.id") == "0" {
        CHILD_ACTIVITY_HOT_SQL
    } else {
        CHILD_ACTIVITY_SQL
    }
}

#[track_caller]
fn thread_rows<'s, T, F>(
    db: &'s LocalDb,
    sql: &'static str,
    thread_id: &str,
    row: F,
) -> impl std::future::Future<Output = Result<Vec<T>, String>> + 's
where
    T: Send + 'static,
    F: Fn(&cairn_db::turso::Row) -> DbResult<Option<T>> + Send + 'static,
{
    let thread_id = thread_id.to_owned();
    read_resource(db, move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(sql, params![thread_id])
                .await
                .map_err(|error| error.to_string())?;
            let mut out = Vec::new();
            while let Some(next) = rows.next().await.map_err(|error| error.to_string())? {
                if let Some(value) = row(&next).map_err(|error| error.to_string())? {
                    out.push(value);
                }
            }
            Ok(out)
        })
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ChildStatus {
    uri: String,
    title: String,
    status: String,
    child_progress: Option<String>,
    nodes: Vec<(String, String)>,
    failures: Vec<String>,
    pr: Option<(i64, String)>,
    open_merge_requests: Vec<String>,
    armed_merges: Vec<String>,
    checks: Vec<(
        String,
        cairn_core::internal::execution::checks_status::VerdictState,
    )>,
    unanswered_questions: i64,
    last_activity_at: Option<i64>,
    resolved_at: Option<i64>,
    done_report: Option<String>,
    held: Vec<String>,
    wont_start: Vec<String>,
    approvals: Vec<CensusApproval>,
    missing_outputs: Vec<CensusMissingOutput>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CensusMissingOutput {
    node: String,
    what: String,
    since: i64,
    unhanded: bool,
}

impl CensusMissingOutput {
    fn facet(&self, now: i64) -> String {
        let age =
            cairn_core::internal::clock::format_elapsed(now.saturating_sub(self.since).max(0));
        if self.unhanded {
            return format!("idle without handoff: no {} · {age}", self.what);
        }
        format!("no {} · {age}", self.what)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CensusApproval {
    node: String,
    what: String,
    approver: Option<String>,
    artifact_uri: String,
    pending_since: i64,
    deferred_until: Option<String>,
}

impl CensusApproval {
    fn who(&self) -> &str {
        self.approver.as_deref().unwrap_or("you")
    }

    fn is_deferred(&self) -> bool {
        self.deferred_until.is_some()
    }

    fn facet(&self, now: i64) -> String {
        let waited = now.saturating_sub(self.pending_since).max(0);
        let age = cairn_core::internal::clock::format_elapsed(waited);
        if let Some(until) = &self.deferred_until {
            return format!("{} deferred until {until} · {age}", self.what);
        }
        let stale = if waited > cairn_core::internal::execution::approvals::STALE_AFTER_SECS {
            " · stale"
        } else {
            ""
        };
        format!("{} awaiting {} · {age}{stale}", self.what, self.who())
    }
}

const TERMINAL_ISSUE_STATUSES: [&str; 4] = ["merged", "closed", "done", "failed"];

impl ChildStatus {
    fn is_open(&self) -> bool {
        !TERMINAL_ISSUE_STATUSES.contains(&self.status.as_str())
            || (self.status == "failed" && !self.held.is_empty())
    }

    fn is_resolved(&self) -> bool {
        matches!(self.status.as_str(), "merged" | "closed" | "done")
    }

    fn census_line(&self) -> String {
        let held = if self.held.is_empty() { "" } else { " · held" };
        let approval_marker =
            if let Some(approval) = self.approvals.iter().find(|a| !a.is_deferred()) {
                format!(" · awaiting {}", approval.who())
            } else if let Some(until) = self
                .approvals
                .first()
                .and_then(|a| a.deferred_until.as_deref())
            {
                format!(" · deferred until {until}")
            } else {
                String::new()
            };
        let blocked = self
            .missing_outputs
            .first()
            .map(|missing| {
                if missing.unhanded {
                    format!(" · idle without handoff: no {}", missing.what)
                } else {
                    format!(" · blocked: no {}", missing.what)
                }
            })
            .unwrap_or_default();
        let failure = if self.failures.is_empty() {
            String::new()
        } else {
            format!(" · {}", self.failures.join(" · "))
        };
        let report = self
            .done_report
            .as_deref()
            .map(|title| format!(" · report: {}", one_line(title)))
            .unwrap_or_default();
        let progress = self
            .child_progress
            .as_deref()
            .map(|progress| format!(" · children: {progress}"))
            .unwrap_or_default();
        format!(
            "- `{}` **{}**{held}{approval_marker}{blocked} · {}{progress}{report}{failure}\n",
            self.uri,
            self.status,
            one_line(&self.title)
        )
    }

    fn detail_line(&self, now: i64) -> String {
        let mut facets: Vec<String> = Vec::new();
        if !self.nodes.is_empty() {
            facets.push(
                self.nodes
                    .iter()
                    .map(|(name, status)| {
                        let icon = if self.approvals.iter().any(|a| a.node == *name) {
                            "⏸"
                        } else if status == "not_launched" {
                            "○ not launched"
                        } else {
                            job_status_icon(status)
                        };
                        format!("{name} {icon}")
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            );
        }
        if let Some((number, status)) = &self.pr {
            facets.push(format!("PR #{number} {status}"));
        }
        facets.extend(self.armed_merges.iter().cloned());
        if let Some(checks) = self.check_summary() {
            facets.push(checks);
        }
        for approval in &self.approvals {
            facets.push(approval.facet(now));
        }
        for missing in &self.missing_outputs {
            facets.push(missing.facet(now));
        }
        match self.unanswered_questions {
            0 => {}
            1 => facets.push("1 unanswered question".to_string()),
            count => facets.push(format!("{count} unanswered questions")),
        }
        if let Some(at) = self.last_activity_at {
            let elapsed = now.saturating_sub(at);
            facets.push(match elapsed >= 60 {
                true => format!(
                    "active {} ago",
                    cairn_core::internal::clock::format_elapsed(elapsed)
                ),
                false => "active just now".to_string(),
            });
        }
        facets.join(" · ")
    }

    fn check_summary(&self) -> Option<String> {
        if self.checks.is_empty() {
            return None;
        }
        use cairn_core::internal::execution::checks_status::VerdictState;
        let named = |state: VerdictState| -> Vec<&str> {
            self.checks
                .iter()
                .filter(|(_, verdict)| *verdict == state)
                .map(|(name, _)| name.as_str())
                .collect()
        };
        let (unverified, failing) = (named(VerdictState::Unverified), named(VerdictState::Failed));
        let mut summary = format!(
            "checks {}✓",
            self.checks.len() - unverified.len() - failing.len()
        );
        for (names, mark) in [(unverified, "⚠"), (failing, "✗")] {
            if !names.is_empty() {
                summary.push_str(&format!(" {}{mark} ({})", names.len(), names.join(", ")));
            }
        }
        Some(summary)
    }
}

fn render_children(children: &[ChildStatus], now: i64) -> String {
    let mut out = String::from("## Children\n\n");
    out.push_str(CHILDREN_NOTICE);
    out.push_str("\n\n");
    if children.is_empty() {
        out.push_str(NO_CHILDREN_NOTICE);
        return out;
    }

    let (mut open, mut terminal): (Vec<_>, Vec<_>) =
        children.iter().partition(|child| child.is_open());
    most_recently_active_first(&mut open);
    terminal.sort_by_key(|child| std::cmp::Reverse(child.resolved_at.unwrap_or(0)));

    for child in open
        .into_iter()
        .chain(terminal.iter().take(CENSUS_TERMINAL_CHILDREN).copied())
    {
        out.push_str(&census_entry(child, now, child.is_open()));
    }
    if terminal.len() > CENSUS_TERMINAL_CHILDREN {
        out.push_str(&format!(
            "- _… and {} earlier resolved children. Their work is summarized in the eras above and listed at `cairn:~/eras`._\n",
            terminal.len() - CENSUS_TERMINAL_CHILDREN
        ));
    }
    out.push('\n');
    out
}

fn census_entry(child: &ChildStatus, now: i64, detail: bool) -> String {
    let mut out = child.census_line();
    if !detail {
        return out;
    }
    let facets = child.detail_line(now);
    if !facets.is_empty() {
        out.push_str(&format!("  {facets}\n"));
    }
    for approval in child
        .approvals
        .iter()
        .filter(|a| a.approver.is_none() && !a.is_deferred())
    {
        out.push_str(&format!("  confirm {}\n", approval.artifact_uri));
    }
    for line in child.held.iter().chain(&child.wont_start) {
        out.push_str(&format!("  {line}\n"));
    }
    out
}

fn most_recently_active_first(children: &mut [&ChildStatus]) {
    children.sort_by_key(|child| std::cmp::Reverse(child.last_activity_at));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ChildSelection {
    #[default]
    Live,
    Resolved,
    All,
}

impl ChildSelection {
    pub(crate) fn from_query(value: Option<&str>) -> Result<Self, String> {
        match value {
            None | Some("live") => Ok(Self::Live),
            Some("resolved") => Ok(Self::Resolved),
            Some("all") => Ok(Self::All),
            Some(other) => Err(format!(
                "Unsupported value for a thread read's `children` key: '{other}'. Use live (the default), resolved, or all."
            )),
        }
    }

    pub(crate) fn issue_predicate(self) -> &'static str {
        match self {
            Self::Live => concat!(
                "i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            Self::Resolved => concat!(
                "i.status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            Self::All => "1 = 1",
        }
    }
}

pub(crate) async fn render_root_children(
    db: &LocalDb,
    thread_id: &str,
    thread_uri: &str,
    selection: ChildSelection,
    observer: &WorkObserver,
    now: i64,
) -> String {
    match load_children(db, Some(thread_id), observer).await {
        Ok(children) => render_root_census(&children, thread_uri, selection, now),
        Err(error) => format!("\n## Children\n\nChildren unknown: {error}\n"),
    }
}

fn render_root_census(
    children: &[ChildStatus],
    thread_uri: &str,
    selection: ChildSelection,
    now: i64,
) -> String {
    let mut out = String::from("\n## Children\n\n");
    if children.is_empty() {
        out.push_str("None.\n");
        return out;
    }
    let (mut live, mut resolved): (Vec<_>, Vec<_>) =
        children.iter().partition(|child| !child.is_resolved());
    most_recently_active_first(&mut live);
    resolved.sort_by_key(|child| std::cmp::Reverse(child.resolved_at.unwrap_or(0)));

    if selection == ChildSelection::Resolved {
        out.push_str(&format!(
            "_Resolved children (merged, closed or done), most recently resolved first. Live ones: `{thread_uri}`._\n\n"
        ));
    } else {
        if live.is_empty() {
            out.push_str("No live children.\n");
        }
        for child in &live {
            out.push_str(&census_entry(child, now, true));
        }
    }
    match selection {
        ChildSelection::Live => {
            if !resolved.is_empty() {
                let noun = if resolved.len() == 1 {
                    "child"
                } else {
                    "children"
                };
                out.push_str(&format!(
                    "\n_{} resolved {noun} (merged, closed or done) → `{thread_uri}?children=resolved`; every child → `{thread_uri}?children=all`._\n",
                    resolved.len()
                ));
            }
        }
        ChildSelection::Resolved | ChildSelection::All => {
            if resolved.is_empty() {
                out.push_str("No resolved children.\n");
            }
            for child in &resolved {
                out.push_str(&child.census_line());
            }
        }
    }
    out
}

async fn hydrate_armed_merges(
    orch: Option<&Orchestrator>,
    db: &LocalDb,
    children: &mut [ChildStatus],
) {
    if let Some(orch) = orch {
        for child in children {
            for mr_id in &child.open_merge_requests {
                match cairn_pr::armed_merge::read_status(orch, db, mr_id).await {
                    Ok(Some(status)) => child.armed_merges.push(status.to_string()),
                    Ok(None) => {}
                    Err(error) => child
                        .armed_merges
                        .push(format!("Merge readiness unavailable: {error}")),
                }
            }
        }
    }
}

async fn load_children(
    db: &LocalDb,
    thread_id: Option<&str>,
    _observer: &WorkObserver,
) -> Result<Vec<ChildStatus>, String> {
    let Some(thread_id) = thread_id else {
        return Ok(Vec::new());
    };
    let mut children: Vec<ChildStatus> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut approvers: HashMap<String, String> = HashMap::new();

    let enumerated = thread_rows(db, CHILDREN_SQL, thread_id, |row| {
        let approver = match (row.opt_text(5)?, row.opt_i64(6)?) {
            (Some(key), Some(number)) => Some(format!("{key}/{number}")),
            _ => None,
        };
        Ok(Some((
            row.text(0)?,
            cairn_uri::build_issue_uri(&row.text(1)?, row.i64(2)? as i32),
            row.text(3)?,
            row.text(4)?,
            approver,
            row.opt_i64(7)?,
            row.opt_text(8)?,
        )))
    })
    .await?;
    let parent_ids = enumerated
        .iter()
        .map(|row| row.0.clone())
        .collect::<Vec<_>>();
    let nested = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core_base::issues::queries::direct_children_conn(conn, &parent_ids)
                .await
                .map_err(|error| error.to_string())
        })
    })
    .await?;
    for (id, uri, title, status, approver, resolved_at, done_report) in enumerated {
        let child_progress = nested
            .get(&id)
            .and_then(|children| super::issue::child_progress(children));
        if let Some(approver) = approver {
            approvers.insert(id.clone(), approver);
        }
        at.insert(id, children.len());
        let done_report = done_report.filter(|_| status == "done");
        children.push(ChildStatus {
            uri,
            title,
            status,
            child_progress,
            nodes: Vec::new(),
            failures: Vec::new(),
            pr: None,
            open_merge_requests: Vec::new(),
            armed_merges: Vec::new(),
            checks: Vec::new(),
            unanswered_questions: 0,
            last_activity_at: None,
            resolved_at,
            done_report,
            held: Vec::new(),
            wont_start: Vec::new(),
            approvals: Vec::new(),
            missing_outputs: Vec::new(),
        });
    }
    let unresolved: Vec<String> = at
        .iter()
        .filter(|(_, index)| !children[**index].is_resolved())
        .map(|(id, _)| id.clone())
        .collect();
    if unresolved.is_empty() {
        return Ok(children);
    }

    let ids = unresolved.clone();
    let gated = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::internal::execution::gates::census::gated_executions_for_issues_conn(
                conn, &ids,
            )
            .await
            .map_err(|error| error.to_string())
        })
    })
    .await?;
    for (issue_id, executions) in gated {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.held = executions.held.into_iter().map(|held| held.line).collect();
            child.wont_start = executions
                .wont_start
                .into_iter()
                .map(|held| held.line)
                .collect();
        }
    }

    let scope =
        cairn_core::internal::execution::approvals::ApprovalScope::Issues(unresolved.clone());
    if let Ok(blocked) = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::internal::execution::missing_output::blocked_on_output_conn(conn, &scope)
                .await
                .map_err(|error| error.to_string())
        })
    })
    .await
    {
        for missing in blocked {
            if let Some(child) = at.get(&missing.issue_id).map(|index| &mut children[*index]) {
                child.missing_outputs.push(CensusMissingOutput {
                    node: missing.node_name.clone(),
                    what: missing.what().to_string(),
                    since: missing.since,
                    unhanded: missing.unhanded_since.is_some(),
                });
            }
        }
    }

    let scope = cairn_core::internal::execution::approvals::ApprovalScope::Issues(unresolved);
    if let Ok(approvals) = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::internal::execution::approvals::pending_approvals_conn(conn, &scope)
                .await
                .map_err(|error| error.to_string())
        })
    })
    .await
    {
        for approval in approvals {
            if let Some(child) = at
                .get(&approval.issue_id)
                .map(|index| &mut children[*index])
            {
                child.approvals.push(CensusApproval {
                    node: approval.node_name.clone(),
                    what: approval.what().to_string(),
                    approver: approvers.get(&approval.issue_id).cloned(),
                    artifact_uri: approval.artifact_uri.clone(),
                    pending_since: approval.pending_since,
                    deferred_until: approval.deferral.map(|deferral| deferral.until_rendered),
                });
            }
        }
    }

    let nodes = thread_rows(db, CHILD_NODES_SQL, thread_id, |row| {
        Ok(
            match (row.text(0), row.opt_text(1), row.text(2), row.text(3)) {
                (Ok(issue_id), Ok(Some(name)), Ok(status), Ok(job_id)) => {
                    Some((issue_id, name, status, job_id))
                }
                _ => None,
            },
        )
    })
    .await
    .unwrap_or_default();
    for (issue_id, name, status, job_id) in nodes {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            if status == "failed" {
                let reason = read_resource(db, move |conn| {
                    Box::pin(async move {
                        cairn_attention::delivery::job_failure_reason_conn(conn, &job_id)
                            .await
                            .map_err(|error| error.to_string())
                    })
                })
                .await
                .ok()
                .flatten();
                child.failures.push(match reason {
                    Some(reason) => format!("{name} Failed: {reason}"),
                    None => format!("{name} Failed"),
                });
            }
            child.nodes.push((name, status));
        }
    }

    let prs = thread_rows(db, CHILD_PRS_SQL, thread_id, |row| {
        Ok(Some((
            row.text(0)?,
            row.opt_i64(1)?,
            row.text(2)?,
            row.text(3)?,
        )))
    })
    .await
    .unwrap_or_default();
    for (issue_id, number, status, mr_id) in prs {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            if status == "open" {
                child.open_merge_requests.push(mr_id);
            }
            if let Some(number) = number.filter(|number| *number > 0) {
                child.pr = Some((number, status));
            }
        }
    }

    let questions = thread_rows(db, CHILD_QUESTIONS_SQL, thread_id, |row| {
        Ok(match (row.text(0), row.i64(1)) {
            (Ok(issue_id), Ok(count)) => Some((issue_id, count)),
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    for (issue_id, count) in questions {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.unanswered_questions = count;
        }
    }

    let checks = thread_rows(db, CHILD_CHECKS_SQL, thread_id, |row| {
        Ok(match (row.text(0), row.text(1), row.text(2), row.i64(3)) {
            (Ok(issue_id), Ok(name), Ok(job_id), Ok(ran_at)) => {
                Some((issue_id, name, job_id, ran_at))
            }
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    let mut newest: Vec<(usize, String, String, i64)> = Vec::new();
    for (issue_id, name, job_id, ran_at) in checks {
        let Some(&index) = at.get(&issue_id) else {
            continue;
        };
        match newest
            .iter_mut()
            .find(|(child, known, _, _)| *child == index && *known == name)
        {
            Some(entry) => (entry.2, entry.3) = (job_id, ran_at),
            None => newest.push((index, name, job_id, ran_at)),
        }
    }
    let verdicts = cairn_core::internal::execution::checks_status::job_observation_verdicts(
        db,
        newest
            .iter()
            .map(|(_, name, job_id, ran_at)| (job_id.clone(), name.clone(), *ran_at))
            .collect(),
    )
    .await
    .unwrap_or_else(|error| {
        log::debug!("thread {thread_id} child checks unjudged: {error}");
        Vec::new()
    });
    for ((index, name, _, _), verdict) in newest.into_iter().zip(verdicts) {
        if let Some(verdict) = verdict {
            children[index].checks.push((name, verdict.state));
        }
    }

    let activity = thread_rows(db, child_activity_sql(db), thread_id, |row| {
        Ok(match (row.text(0), row.opt_i64(1)) {
            (Ok(issue_id), Ok(Some(timestamp))) => Some((issue_id, timestamp)),
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    for (issue_id, timestamp) in activity {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.last_activity_at = child.last_activity_at.max(Some(timestamp));
        }
    }

    Ok(children)
}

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

fn compose_node_body(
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

fn render_working_documents(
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

async fn artifact_names(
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    const THREAD_JOB: &str = "job-thread";
    const DONE_CHILD: &str = "cairn://p/prj/20";
    const OPEN_CHILD: &str = "cairn://p/prj/21";

    const NOW: i64 = 10_000;

    fn whole_history_fold_end(
        weights: &[usize],
        live_start: usize,
        floor_start: usize,
        verbatim_budget: usize,
    ) -> Option<usize> {
        let live: usize = weights[live_start..].iter().sum();
        if live <= verbatim_budget || live_start >= floor_start {
            return None;
        }
        let target = ERA_MIN_SOURCE_TOKENS.max(live.saturating_sub(verbatim_budget / 2));
        let (mut taken, mut end) = (0, live_start);
        while end < floor_start && taken < target {
            taken += weights[end];
            end += 1;
        }
        (end > live_start).then_some(end)
    }

    #[test]
    fn the_era_fold_ends_where_the_whole_history_rule_does() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        for _ in 0..5_000 {
            let len = 1 + next(80);
            let heavy = [40, 600, 4_000, 30_000][next(4)];
            let weights: Vec<usize> = (0..len).map(|_| next(heavy)).collect();
            let live_start = next(len);
            let floor_start = len.saturating_sub(RECENCY_FLOOR_TURNS);
            let budget = [0, 300, 6_000, 12_000, 40_000][next(5)];
            assert_eq!(
                era_fold_end(len, live_start, floor_start, budget, |index| weights[index]),
                whole_history_fold_end(&weights, live_start, floor_start, budget),
                "weights {weights:?} live from {live_start} under {budget}"
            );
        }
    }

    #[test]
    fn a_long_history_is_folded_from_its_newest_turns_without_weighing_the_rest() {
        let len = 10_000;
        let mut weighed = 0;
        era_fold_end(len, 0, len - RECENCY_FLOOR_TURNS, 12_000, |_| {
            weighed += 1;
            1_000
        });
        assert!(weighed <= 15, "weighed {weighed} turns");
    }

    #[test]
    fn the_largest_fitting_count_matches_a_walk_in_logarithmic_probes() {
        for ceiling in [0usize, 1, 2, 7, 64, 1_000, 15_000] {
            for floor in [0usize, 1] {
                if floor > ceiling {
                    continue;
                }
                for answer in [0usize, 1, 2, 3, 63, 500, 14_999, usize::MAX] {
                    let expected = answer.clamp(floor, ceiling);
                    let mut probes = 0;
                    let found = largest_fitting(floor, ceiling, |count| {
                        probes += 1;
                        count <= answer
                    });
                    assert_eq!(found, expected, "floor {floor} ceiling {ceiling}");
                    assert!(probes <= 2 * (usize::BITS - ceiling.leading_zeros()) as usize + 1);
                }
            }
        }
    }

    #[test]
    fn an_indexed_mention_answers_as_the_search_does() {
        let payloads = [
            "see cairn://p/prj/33 and cairn://p/prj/3/1/builder",
            "cairn://p/prj/31x cairn://p/other/7",
            "cairn://p/prj/ cairn://p//4 cairn://p/averyveryverylongprojectkey/9",
            "cairn://p/prj/5",
        ];
        let rows: Vec<EventRow> = payloads
            .iter()
            .map(|data| EventRow {
                run_id: "run".to_string(),
                sequence: 0,
                event_type: "assistant".to_string(),
                data: (*data).to_string(),
                turn_id: None,
                created_at: 0,
            })
            .collect();
        let blocks: Vec<TurnBlock<'_>> = rows
            .iter()
            .map(|row| TurnBlock {
                turn_id: None,
                number: None,
                events: vec![row],
            })
            .collect();
        let uris = [
            "cairn://p/prj/3",
            "cairn://p/prj/33",
            "cairn://p/prj/31",
            "cairn://p/prj/5",
            "cairn://p/other/7",
            "cairn://p/averyveryverylongprojectkey/9",
            "cairn://p/prj/4",
            "cairn://p/prj",
            "cairn://p/cairn/general",
        ];
        let mentions = Mentions::index(
            &blocks,
            uris.iter().copied().filter(|uri| *uri != "cairn://p/prj/5"),
        );
        for (index, block) in blocks.iter().enumerate() {
            for uri in uris {
                assert_eq!(
                    mentions.names(index, uri),
                    mentions_uri(&block_text(block), uri),
                    "turn {index}, {uri}"
                );
            }
        }
    }

    #[test]
    fn store_census_bounds_and_flattens_hostile_table_names() {
        let mut tables = (0..20)
            .map(|index| (format!("table-{index}-{}", "x".repeat(100)), index))
            .collect::<Vec<_>>();
        tables[0].0 = "hostile\nname\rwith\tcontrols".to_string();
        let rendered = render_thread_store_census(
            &cairn_core::threads::db_store::ThreadCensus {
                tables,
                last_write: None,
            },
            NOW,
        );
        assert_eq!(rendered.trim().lines().count(), 1);
        assert!(
            rendered.len() < 700,
            "bounded census was {} bytes",
            rendered.len()
        );
    }

    fn tenet(number: i64, status: TenetStatus, text: &str) -> TenetView {
        use cairn_tenets::{AnswerSource, TenetRow};
        let answered = status.has_verdict();
        let row = TenetRow {
            id: format!("t{number}"),
            project_id: "p".into(),
            number,
            proposing_thread_id: "thread".into(),
            slug: None,
            statement: text.to_string(),
            rationale: None,
            status,
            verdict: answered.then_some(if status == TenetStatus::Declined {
                cairn_tenets::Verdict::No
            } else {
                cairn_tenets::Verdict::Yes
            }),
            comment: None,
            answered_by: None,
            answer_appearance: None,
            answer_source: answered.then_some(AnswerSource::Device),
            answered_at: answered.then_some(1_700_000_000 + number),
            supersedes: Vec::new(),
            revision: 1,
            answered_revision: answered.then_some(1),
            origin: TenetOrigin::Standing,
            legacy: None,
            contradiction_alerted_at: None,
            proposer: cairn_common::identity::PrincipalRef::Agent {
                node: "cairn://p/prj/topic".into(),
                run_id: None,
            },
            created_at: 1_699_000_000,
            updated_at: 1_700_000_000,
            structure: Default::default(),
        };
        TenetView {
            uri: format!("cairn://p/prj/tenets/{number}"),
            project_key: "prj".into(),
            proposing_thread: "prj/topic".into(),
            proposing_thread_name: Some("topic".into()),
            superseded_by: None,
            supersedes_added: Vec::new(),
            answerer_label: answered.then(|| "anonymous device d-1".to_string()),
            policy_label: "Releases on: answered".into(),
            gates: Vec::new(),
            revisions: Vec::new(),
            rewording: None,
            evidence: Vec::new(),
            thread_your_calls: 0,
            tree: Default::default(),
            row,
        }
    }

    fn record(tenets: Vec<TenetView>) -> ThreadRecord {
        ThreadRecord {
            intent: Intent {
                current_intent: "Keep going.".into(),
                working: String::new(),
            },
            journal_open: vec![journal_row(3, "question", "What next?")],
            open_total: 1,
            journal_recent: Vec::new(),
            headlines: Vec::new(),
            headlines_live: 0,
            headline_reader: cairn_core::threads::headlines::ReaderCursor::operator_unread(),
            read_at: 0,
            tenets,
            thread_id: "thread".into(),
            project_id: "p".into(),
            project_key: "prj".into(),
            thread_name: "topic".into(),
        }
    }

    fn journal_row(id: i64, kind: &str, note: &str) -> JournalRow {
        JournalRow {
            id,
            ts: "2026-11-06T01:02:03Z".into(),
            kind: kind.into(),
            note: note.into(),
            refs: Vec::new(),
        }
    }

    fn render_tenets(tenets: Vec<TenetView>) -> String {
        let ranked = recency_rank(&tenets);
        render_thread_record(&record(tenets), &ranked).text
    }

    #[test]
    fn hundreds_of_tenets_render_within_bounded_sections_with_overflow_pointers() {
        let statement = |number: i64| {
            format!(
                "Rule {number} says the thread keeps doing this one thing a particular way. {}",
                "More rationale-ish words. ".repeat(6)
            )
        };
        let mut tenets: Vec<TenetView> = (1..=520)
            .map(|number| tenet(number, TenetStatus::Approved, &statement(number)))
            .collect();
        tenets.extend(
            (521..=570).map(|number| tenet(number, TenetStatus::Proposed, &statement(number))),
        );
        let ranked = recency_rank(&tenets);
        let rendered = render_thread_record(&record(tenets), &ranked);
        let text = &rendered.text;

        let tenet_section = &text[text.find("## Tenets").unwrap()..];
        let ceiling = TENET_AWAITING_BUDGET_TOKENS
            + TENET_FULL_BUDGET_TOKENS
            + TENET_INDEX_BUDGET_TOKENS
            + 100;
        assert!(
            seed_tokens(tenet_section) <= ceiling,
            "{} tokens against {ceiling}",
            seed_tokens(tenet_section)
        );

        let awaiting =
            &text[text.find("### Awaiting verdict").unwrap()..text.find("### Approved").unwrap()];
        assert!(seed_tokens(awaiting) <= TENET_AWAITING_BUDGET_TOKENS + 10);
        assert!(awaiting.contains("- **#521** (proposed"), "{awaiting}");
        let shown_awaiting = awaiting.matches("(proposed ").count();
        assert!(
            shown_awaiting > 0 && shown_awaiting < 50,
            "{shown_awaiting}"
        );
        assert!(
            awaiting.contains(&format!(
                "_{} more awaiting a verdict → `cairn://p/prj/tenets?status=proposed&thread=topic`_\n",
                50 - shown_awaiting
            )),
            "{awaiting}"
        );

        let index =
            &text[text.find("### Tenet index").unwrap()..text.find("\nFull text:").unwrap()];
        assert!(seed_tokens(index) <= TENET_INDEX_BUDGET_TOKENS + 10);
        let shown_index = index.matches(" · approved · ").count();
        let shown_full = text.matches("(approved by ").count();
        assert!(shown_index > 0, "{index}");
        assert!(
            index.contains(&format!(
                "_{} older not listed → `cairn://p/prj/tenets?thread=topic`_\n",
                520 - shown_full - shown_index
            )),
            "{index}"
        );
        assert!(
            index.contains(&format!("- #{} · approved · ", 520 - shown_full)),
            "{index}"
        );

        let sections = rendered.sections;
        assert_eq!(
            sections.intent
                + sections.journal
                + sections.headlines
                + sections.tenets_awaiting
                + sections.tenets_full
                + sections.tenets_related
                + sections.tenets_index,
            text.len() as i64
        );
        assert!(sections.tenets_awaiting > 0 && sections.tenets_index > 0);
        assert_eq!(sections.tenets_related, 0);
    }

    #[test]
    fn an_approved_tenet_renders_in_full_with_its_verdict() {
        let mut successor = tenet(4, TenetStatus::Approved, "Ship the lease change");
        successor.row.rationale = Some("Leases expire; tokens do not.".into());
        successor.row.comment = Some("Do it this week".into());
        successor.row.supersedes = vec![2];
        let rendered = render_tenets(vec![successor]);
        assert!(
            rendered.contains(
                "- **#4** (approved by anonymous device d-1, 2023-11-14) — Ship the lease change\n  rationale: Leases expire; tokens do not.\n  comment: Do it this week\n  supersedes #2\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn sections_render_in_order_with_the_pointer_after_the_index() {
        let rendered = render_tenets(vec![
            tenet(1, TenetStatus::Approved, "Keep leases"),
            tenet(2, TenetStatus::Declined, "Drop leases"),
            tenet(3, TenetStatus::Proposed, "Add a timeout"),
        ]);
        assert!(
            rendered.contains("- **#3** (proposed 2023-11-03) — Add a timeout\n"),
            "{rendered}"
        );
    }

    #[test]
    fn declined_and_superseded_tenets_always_land_in_the_index_and_ended_records_never_render() {
        let rendered = render_tenets(vec![
            tenet(1, TenetStatus::Superseded, "Old rule"),
            tenet(2, TenetStatus::Declined, "Rejected idea"),
            tenet(3, TenetStatus::Withdrawn, "Withdrawn idea"),
            tenet(4, TenetStatus::Retired, "Finished report"),
        ]);
        assert!(!rendered.contains("Finished report"), "{rendered}");
        assert!(
            rendered.contains("- #2 · declined · Rejected idea\n"),
            "{rendered}"
        );
        assert!(!rendered.contains("Withdrawn idea"), "{rendered}");
    }

    #[test]
    fn the_budget_fills_most_recent_first_and_overflow_moves_to_the_index() {
        let long = "word ".repeat(400);
        let tenets: Vec<TenetView> = (1..=12)
            .map(|number| {
                tenet(
                    number,
                    TenetStatus::Approved,
                    &format!("Rule {number}. {long}"),
                )
            })
            .collect();
        let rendered = render_tenets(tenets);
        let full = &rendered
            [rendered.find("### Approved").unwrap()..rendered.find("### Tenet index").unwrap()];
        assert!(
            seed_tokens(full) <= TENET_FULL_BUDGET_TOKENS + 10,
            "{}",
            seed_tokens(full)
        );
    }

    #[test]
    fn an_index_line_carries_the_first_sentence_capped_at_160_characters() {
        let capped = tenet_first_sentence(&"x".repeat(400), 160);
        assert_eq!(capped.chars().count(), 160);
    }

    #[test]
    fn volatile_working_state_is_carried_beside_durable_intent() {
        let rendered = render_intent(&Intent {
            current_intent: "Keep the durable direction.".into(),
            working: "Ratify A, then watch B, then start C.".into(),
        });
        assert!(rendered.contains("Ratify A, then watch B, then start C."));
    }

    #[test]
    fn a_cut_note_carries_its_row_address_and_refs_ride_on_the_line() {
        let mut row = journal_row(42, "lesson", &"word ".repeat(200));
        row.refs = vec!["cairn://p/prj/20".into(), "cairn://p/prj/21".into()];
        let line = journal_line(&row);
        assert!(
            line.ends_with(
                "… (full: cairn:~/db/journal/42) (refs: cairn://p/prj/20, cairn://p/prj/21)\n"
            ),
            "{line}"
        );
    }

    #[test]
    fn open_rows_past_the_read_or_the_budget_are_counted_on_one_line() {
        let mut record = record(Vec::new());
        record.journal_open = (1..=40)
            .rev()
            .map(|id| journal_row(id, "watch", &format!("watch {id} {}", "x ".repeat(90))))
            .collect();
        record.open_total = 55;
        record.journal_recent = vec![journal_row(99, "event", "RECENT_ENTRY")];
        let (journal, _) = render_journal(&record);
        assert!(
            seed_tokens(&journal) <= JOURNAL_BUDGET_TOKENS,
            "{} tokens",
            seed_tokens(&journal)
        );
        let shown = journal.matches("- **watch**").count();
        assert!(shown > 0 && shown < 40, "{shown} shown");
    }

    #[tokio::test]
    async fn a_stored_headline_five_hours_from_expiry_says_so_and_a_retired_one_is_gone() {
        let db = std::sync::Arc::new(migrated_test_db("seed-headlines.db").await);
        let store = cairn_core::threads::testing::seed_record(&db, "seed-headlines").await;
        store
            .execute_script(
                "INSERT INTO headlines(line, ref, until) VALUES
                   ('Assuming the lease holds.', 'cairn://p/cairn/1',
                    strftime('%Y-%m-%dT%H:%M:%SZ','now','+5 hours'));
                 INSERT INTO headlines(line, ref) VALUES ('Merged the cap.', 'https://example.com/pr');
                 INSERT INTO headlines(line, ref) VALUES ('Retired.', 'cairn://p/cairn/3');
                 UPDATE headlines SET until = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE line = 'Retired.';",
            )
            .await
            .unwrap();
        let (headlines, live) = cairn_core::threads::record::read_headlines(&db, "seed-headlines")
            .await
            .unwrap();
        assert_eq!(live, 2);
        let mut record = record(Vec::new());
        record.headlines = headlines;
        record.headlines_live = live;
        let rendered = render_thread_record(&record, &[]).text;
        assert!(
            rendered.contains(
                "- #2 · new — Merged the cap. (https://example.com/pr)\n- #1 · new — Assuming the lease holds. (cairn://p/cairn/1) · expires in 5h\n"
            ),
            "{rendered}"
        );
        assert!(!rendered.contains("Retired."), "{rendered}");
    }

    #[test]
    fn the_journal_budget_never_displaces_intent_or_tenets() {
        let mut record = record(vec![tenet(
            4,
            TenetStatus::Approved,
            "Ship the lease change",
        )]);
        record.intent.current_intent = "LONG_INTENT ".repeat(800);
        record.journal_open = (1..=40)
            .rev()
            .map(|id| journal_row(id, "question", &"q ".repeat(300)))
            .collect();
        record.open_total = 40;
        let ranked = recency_rank(&record.tenets);
        let rendered = render_thread_record(&record, &ranked).text;
        assert_eq!(rendered.matches("LONG_INTENT").count(), 800);
        let journal =
            &rendered[rendered.find("## Journal").unwrap()..rendered.find("## Headlines").unwrap()];
        assert!(seed_tokens(journal) <= JOURNAL_BUDGET_TOKENS + 10);
    }

    struct ThreadFixture {
        db: std::sync::Arc<LocalDb>,
        thread_id: String,
    }

    impl std::ops::Deref for ThreadFixture {
        type Target = LocalDb;

        fn deref(&self) -> &Self::Target {
            &self.db
        }
    }

    async fn thread_fixture(name: &str) -> ThreadFixture {
        let db = std::sync::Arc::new(migrated_test_db(name).await);
        let thread_id = format!("seed-{}", uuid::Uuid::new_v4());
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-thread','p',1,'Platform thread','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('{thread_id}','p','platform','active','none',1,1);
             INSERT INTO thread_intent(thread_id, id) VALUES ('{thread_id}', 1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-done','p',20,'Running panel for the executor fleet','merged','none',1,1,'{thread_id}');
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-open','p',21,'Lease renewal backoff','active','none',1,1,'{thread_id}');
             INSERT INTO executions(id, recipe_id, project_id, status, started_at, seq)
               VALUES ('e','recipe','p','running',1,1);
             INSERT INTO jobs(id, execution_id, thread_id, project_id, status, uri_segment, node_name, current_session_id, created_at, updated_at)
               VALUES ('job-thread','e','{thread_id}','p','running','thread','thread','sess-1',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-1','job-thread','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-1','job-thread','i-thread','running',1,1);",
        ))
        .await
        .unwrap();

        turn(&db, 1, "Shape of the executor protocol. We should settle on lease-based residency before anything else.", None).await;
        turn(
            &db,
            2,
            &format!("Please file the running panel as {DONE_CHILD} and get it moving."),
            Some("MERGED_CHILD_TURN_TWO"),
        )
        .await;
        turn(
            &db,
            3,
            &format!("Checking on {DONE_CHILD} now."),
            Some("MERGED_CHILD_TURN_THREE"),
        )
        .await;
        turn(
            &db,
            4,
            &format!("Backoff for lease renewal is still open at {OPEN_CHILD}."),
            Some("OPEN_CHILD_TURN_FOUR"),
        )
        .await;
        for sequence in 5..=14 {
            turn(
                &db,
                sequence,
                &format!("recent turn {sequence}"),
                Some("RECENT_BODY"),
            )
            .await;
        }
        ThreadFixture { db, thread_id }
    }

    #[tokio::test]
    async fn the_seed_lists_led_roadmaps_and_own_open_slices_only() {
        let fixture = thread_fixture("seed-roadmaps.db").await;
        let (db, thread) = (&fixture.db, &fixture.thread_id);
        assert_eq!(crate::roadmaps::seed_section(db, thread).await, "");
        db.execute_script(format!(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('other-{thread}','p','other','active','none',1,1);
             INSERT INTO roadmaps(id, project_id, slug, title, goal, lead_thread_id, status, created_at, updated_at)
               VALUES ('r-led','p','led','Led one','g','{thread}','active',1,1),
                      ('r-owned','p','owned','Owned one','g','other-{thread}','active',1,1),
                      ('r-blocked','p','blocked','Blocked one','g','other-{thread}','active',1,1),
                      ('r-paused','p','paused','Paused one','g','{thread}','paused',1,1);
             INSERT INTO roadmap_slices(id, roadmap_id, slug, title, owner_thread_id, seq, ready_since, created_at, updated_at)
               VALUES ('s-ready','r-owned','ready','Ready slice','{thread}',1,1,1,1),
                      ('s-running','r-owned','running','Running slice','{thread}',2,NULL,1,1),
                      ('s-first','r-blocked','first','First','other-{thread}',1,1,1,1),
                      ('s-second','r-blocked','second','Second','{thread}',2,NULL,1,1);
             INSERT INTO roadmap_slice_issues(slice_id, issue_id, attached_at) VALUES ('s-running','i-open',1);
             INSERT INTO roadmap_slice_dependencies(slice_id, depends_on_slice_id) VALUES ('s-second','s-first');"
        ))
        .await
        .unwrap();
        let seed = compose_thread_seed(db, "job-thread", 100).await.unwrap();
        let section = seed
            .content
            .split_once("## Roadmaps\n")
            .unwrap_or_else(|| panic!("{}", seed.content))
            .1
            .split("\n## ")
            .next()
            .unwrap();
        assert!(
            section.contains("[Led one](cairn://p/prj/roadmaps/led), which you lead"),
            "{section}"
        );
        assert!(section.contains("yours, ready since "), "{section}");
        assert!(
            section.contains("yours, in progress: Running slice (`running`)"),
            "{section}"
        );
        for absent in ["Blocked one", "Paused one"] {
            assert!(!section.contains(absent), "{section}");
        }
    }

    async fn turn(db: &LocalDb, sequence: i64, user: &str, assistant: Option<&str>) {
        let turn_id = format!("turn-{sequence}");
        db.execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
             VALUES (?1,'sess-1','run-1','job-thread',?2,?2,?2)",
            params![turn_id.as_str(), sequence],
        )
        .await
        .unwrap();
        insert_event(
            db,
            &format!("ev-{sequence}-user"),
            sequence * 10,
            "user",
            &serde_json::json!({ "content": user }).to_string(),
            &turn_id,
        )
        .await;
        if let Some(assistant) = assistant {
            insert_event(
                db,
                &format!("ev-{sequence}-assistant"),
                sequence * 10 + 1,
                "assistant",
                &serde_json::json!({ "content": assistant }).to_string(),
                &turn_id,
            )
            .await;
        }
    }

    async fn insert_event(
        db: &LocalDb,
        id: &str,
        sequence: i64,
        event_type: &str,
        data: &str,
        turn_id: &str,
    ) {
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES (?1,'run-1',?2,?2,?3,?4,?2,?5)",
            params![id, sequence, event_type, data, turn_id],
        )
        .await
        .unwrap();
    }

    async fn rotate_session(db: &LocalDb, session_id: &str) {
        db.execute(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES (?1,'job-thread','claude','open',2,1,1)",
            params![session_id],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET current_session_id = ?1 WHERE id = 'job-thread'",
            params![session_id],
        )
        .await
        .unwrap();
    }

    async fn mark_done_child(db: &LocalDb) {
        compaction::mark_child_terminal(
            db,
            THREAD_JOB,
            &ChildMark {
                child_issue_id: "i-done".to_string(),
                child_issue_uri: DONE_CHILD.to_string(),
                child_title: "Running panel for the executor fleet".to_string(),
                final_status: "merged".to_string(),
                marked_at: 35,
            },
        )
        .await
        .unwrap();
    }

    async fn write_intent(fixture: &ThreadFixture, intent: &str) {
        cairn_core::threads::db_store::ThreadStore::open(&fixture.db, &fixture.thread_id)
            .await
            .unwrap()
            .execute(
                "UPDATE intent SET current_intent = ?1 WHERE id = 1",
                params![intent],
            )
            .await
            .unwrap();
    }

    async fn write_working(fixture: &ThreadFixture, working: &str) {
        cairn_core::threads::db_store::ThreadStore::open(&fixture.db, &fixture.thread_id)
            .await
            .unwrap()
            .execute(
                "UPDATE intent SET working = ?1 WHERE id = 1",
                params![working],
            )
            .await
            .unwrap();
    }

    fn pointer_section(content: &str) -> Option<&str> {
        let section = &content[content.find("## Pointers in this record")?..];
        Some(&section[..section.find("\n\n## ").unwrap_or(section.len())])
    }

    #[tokio::test]
    async fn the_seed_dates_the_addresses_its_record_names_tracked_ones_first() {
        let db = thread_fixture("thread-seed-pointers.db").await;
        let bare = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert_eq!(pointer_section(&bare.content), None);

        db.execute(
            "UPDATE issues SET merged_at = 1704067200 WHERE id = 'i-done'",
            (),
        )
        .await
        .unwrap();
        write_intent(
            &db,
            "Posture: `cairn:~/db/intent/1`; via cairn://mcp/consult/ask.",
        )
        .await;
        write_working(
            &db,
            &format!("Tracking cairn:@/20, {DONE_CHILD} and cairn://p/prj/999."),
        )
        .await;
        let clipped = format!("{} cairn://p/prj/2145", "x".repeat(385));
        cairn_core::threads::db_store::ThreadStore::open(&db.db, &db.thread_id)
            .await
            .unwrap()
            .execute(
                "INSERT INTO journal(kind, note, refs) VALUES ('watch', ?1, ?2)",
                params![
                    clipped.as_str(),
                    r#"["cairn://p/prj/998","cairn://p/prj/20","cairn://p/prj/platform"]"#
                ],
            )
            .await
            .unwrap();

        append_journal(&db, "lesson", "Newer journal row: cairn://p/prj/997.").await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        let (authored, _) = seed
            .content
            .split_once("## Pointers in this record")
            .unwrap();
        assert!(
            authored.find("cairn://p/prj/998").unwrap()
                < authored.find("cairn://p/prj/997").unwrap()
        );
        let section = pointer_section(&seed.content).expect("the record names addresses");
        let lines: Vec<&str> = section
            .lines()
            .filter(|line| line.starts_with("- "))
            .collect();
        assert_eq!(lines.len(), 5, "{section}");
        assert!(
            lines[0].starts_with(
                "- `cairn:~/db/intent/1` · “Posture: `cairn:~/db/intent/1`; via cairn://mcp/consult/ask.” · written "
            ),
            "{section}"
        );
        assert!(
            lines[1].starts_with("- `cairn:@/20` · ") && lines[1].contains("merged 20"),
            "{section}"
        );
        assert_eq!(
            lines[2],
            "- `cairn://p/prj/999` · No record at this address."
        );
        assert_eq!(
            lines[3],
            "- `cairn://p/prj/997` · No record at this address."
        );
        assert_eq!(
            lines[4],
            "- `cairn://p/prj/998` · No record at this address."
        );
        assert!(
            seed.content.find(section) < seed.content.find("## Children"),
            "{}",
            seed.content
        );
    }

    #[tokio::test]
    async fn the_pointer_section_keeps_its_own_ceiling_and_leaves_the_record_alone() {
        let db = thread_fixture("thread-seed-pointer-ceiling.db").await;
        append_journal(&db, "watch", "Lease renewal.").await;
        let mut working = format!("cairn://p/prj/metrics/{} ", "abcdef".repeat(2_000));
        for number in 900..990 {
            working.push_str(&format!("cairn://p/prj/{number} "));
        }
        working.push_str(&"x".repeat(POINTER_SCAN_BYTES));
        working.push_str(" cairn://p/prj/12345");
        write_working(&db, &working).await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        let section = pointer_section(&seed.content).unwrap();
        assert!(
            cairn_tokenize::count(section, Family::V5)
                <= super::super::status::SEED_POINTER_BUDGET_TOKENS
        );
        assert!(!section.contains("metrics/"), "{section}");
        assert!(section.contains("- `cairn://p/prj/900` · "), "{section}");
        let displayed = section
            .lines()
            .filter(|line| line.starts_with("- `"))
            .count();
        assert!((1..48).contains(&displayed), "{section}");
        assert!(
            section.contains(&format!(
                "Pointers omitted by lookup or output limits: {}.",
                91 - displayed
            )),
            "{section}"
        );
        assert!(
            section
                .ends_with("Pointer scan clipped by the byte limit; additional omissions unknown."),
            "{section}"
        );
        let record = render_record(&db, THREAD_JOB, NOW).await;
        assert!(seed.content.starts_with(record.text.trim()));
        assert_eq!(seed.record_bytes, record.text.len() as i64);
    }

    #[tokio::test]
    async fn a_rebuilt_session_sees_what_the_other_threads_rows_say_now() {
        let db = thread_fixture("thread-seed-thread-rows.db").await;
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('other-id', 'p', 'other', 1, 1);
             INSERT INTO thread_intent(thread_id, id) VALUES ('other-id', 1);",
        )
        .await
        .unwrap();
        let other = cairn_core::threads::db_store::ThreadStore::open(&db.db, "other-id")
            .await
            .unwrap();
        other
            .execute_script(
                "UPDATE intent SET current_intent = 'Fleet hold in force.' WHERE id = 1;
                 CREATE TABLE board(id INTEGER PRIMARY KEY);
                 INSERT INTO board VALUES (1), (2);",
            )
            .await
            .unwrap();
        write_intent(
            &db,
            "Waiting on cairn://p/prj/other/db/intent/1 and cairn://p/prj/other/db/board/1.",
        )
        .await;
        append_journal(&db, "watch", "See cairn://p/prj/other/db/board/2 later.").await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        let section = pointer_section(&seed.content).unwrap();
        assert!(
            section.contains("“Fleet hold in force.” · written "),
            "{section}"
        );
        assert!(
            section.contains("/db/board/1` · `board` row 1 · no recorded date"),
            "{section}"
        );
        assert!(!section.contains("/db/board/2"), "{section}");

        other
            .execute(
                "UPDATE intent SET current_intent = 'Fleet hold lifted.' WHERE id = 1",
                (),
            )
            .await
            .unwrap();
        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        let section = pointer_section(&seed.content).unwrap();
        assert!(section.contains("“Fleet hold lifted.”"), "{section}");
        assert!(!section.contains("in force"), "{section}");

        let mut working = String::new();
        for id in 1..=40 {
            other
                .execute(
                    "INSERT INTO journal(kind, note) VALUES ('watch', ?1)",
                    params![format!("{id} {}", "lease renewal ".repeat(30))],
                )
                .await
                .unwrap();
            working.push_str(&format!("cairn://p/prj/other/db/journal/{id} "));
        }
        write_working(&db, &working).await;
        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        let section = pointer_section(&seed.content).unwrap();
        assert!(seed_tokens(section) <= super::super::status::SEED_POINTER_BUDGET_TOKENS as usize);
        assert!(section.contains("/db/journal/5` · “5 lease"), "{section}");
        assert!(
            section.contains("- Pointers omitted by lookup or output limits: "),
            "{section}"
        );
    }

    async fn append_journal(fixture: &ThreadFixture, kind: &str, note: &str) {
        cairn_core::threads::db_store::ThreadStore::open(&fixture.db, &fixture.thread_id)
            .await
            .unwrap()
            .execute(
                "INSERT INTO journal(kind, note) VALUES (?1, ?2)",
                params![kind, note],
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn thread_seed_discovers_current_tools_without_bodies_or_parameter_defaults() {
        use cairn_db::scoped_tools::{self, ToolOwner};

        let db = thread_fixture("thread-seed-tools.db").await;
        let owner = ToolOwner::Thread(db.thread_id.clone());
        let empty = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(!empty.content.contains("## Scoped tools"));

        scoped_tools::create(
            &db,
            &owner,
            "summarize",
            serde_json::json!({
                "description": "Summarize\nthe input",
                "command": "hidden-command-body",
                "params": {"text": {"type": "string", "default": "hidden-param-default"}},
                "defaults": {"executor": {"os": "linux"}}
            }),
        )
        .await
        .unwrap();
        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(seed.content.contains("## Scoped tools"));
        assert!(seed
            .content
            .contains("- summarize(text): Summarize the input; executor: {\"os\":\"linux\"}"));
        assert!(!seed.content.contains("hidden-command-body"));
        assert!(!seed.content.contains("hidden-param-default"));
    }

    #[tokio::test]
    async fn a_composed_seed_uses_eras_and_a_token_budget_without_rendering_chapters() {
        let db = thread_fixture("thread-seed-compose.db").await;
        mark_done_child(&db).await;
        compaction::mark_child_terminal(
            &db,
            THREAD_JOB,
            &ChildMark {
                child_issue_id: "i-open".to_string(),
                child_issue_uri: OPEN_CHILD.to_string(),
                child_title: "Lease renewal backoff".to_string(),
                final_status: "merged".to_string(),
                marked_at: NOW,
            },
        )
        .await
        .unwrap();
        write_intent(&db, "Getting the fleet onto lease-based residency.").await;
        append_journal(&db, "question", "Who owns lease renewal?").await;

        let seed = compose_thread_seed_with_policy(
            None,
            &db,
            THREAD_JOB,
            NOW,
            SeedPolicy {
                budget_tokens: 600,
                inline_eras: 3,
            },
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();

        assert!(seed
            .content
            .contains("Getting the fleet onto lease-based residency."));
        assert!(seed.content.contains("Who owns lease renewal?"));
        assert!(seed.content.contains("OPEN_CHILD_TURN_FOUR"));
        assert_eq!(seed.recency_start_block, 11);
        assert_eq!(seed.minted_eras.len(), 1);
        let era = &seed.minted_eras[0];
        assert!(
            era.ended_at < NOW,
            "the era must end before the late resolution"
        );
        let credited: Vec<&str> = era
            .children
            .iter()
            .map(|child| child.child_issue_id.as_str())
            .collect();
        assert_eq!(credited, vec!["i-done"]);
        assert!(!era.summary.contains(OPEN_CHILD));
        assert_eq!(seed.consumed_child_issue_ids, vec!["i-done".to_string()]);
    }

    async fn make_open_child_live(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('e-open-old','build','i-open','p','complete',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-open','build','i-open','p','running',2,2);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('job-open-stale','e-open-old','i-open','p','failed','builder','builder',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('job-open-build','e-open','i-open','p','complete','builder','builder',2,2);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, started_at, created_at, updated_at)
               VALUES ('job-open-review','e-open','i-open','p','running','review','review',3,3,3);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-open','job-open-build','i-open','running',1,1);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-open-review','job-open-review','i-open','starting',3,3);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number)
               VALUES ('mr-open','job-open-build','p','i-open','Lease renewal backoff','feat/lease','main','open',10,10,892);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background)
               VALUES ('q-open','run-open','job-open-review','[{\"question\":\"which backoff curve?\"}]',20,1);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-open','run-open',1,9_100,'assistant','{}',9_100);",
        )
        .await
        .unwrap();
        for (name, verdict) in [
            ("rust-tests", "passed"),
            ("lint", "passed"),
            ("lint", "failed"),
        ] {
            observe_check(db, name, verdict).await;
        }
    }

    async fn observe_check(db: &LocalDb, check_name: &str, verdict: &str) {
        static RAN_AT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(100);
        let ran_at = RAN_AT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        db.execute(
            "INSERT INTO check_result_observations(
                 id, project_id, commit_sha, tree_hash, check_name, input_hash,
                 environment_fingerprint, exit_code, verdict, complete, reusable,
                 parser_version, result_schema_version, ran_at, duration_ms, job_id,
                 cadence, output_tail
             ) VALUES (?1,'p','sha','tree',?2,'input','env',
                       CASE WHEN ?3 = 'passed' THEN 0 ELSE 1 END,?3,1,1,1,1,?4,1,'job-open-build','write','')",
            params![format!("obs-{ran_at}"), check_name, verdict, ran_at],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_failed_child_with_a_held_rerun_is_live_not_history() {
        use cairn_core::internal::execution::gates::census::test_support::{
            hold_execution, HELD_SUMMARY,
        };
        let db = thread_fixture("thread-seed-failed-held.db").await;
        let mut script = String::new();
        for n in 0..(CENSUS_TERMINAL_CHILDREN as i64 + 2) {
            script.push_str(&format!(
                "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
                   VALUES ('i-old-{n}','p',{},'Old work {n}','merged','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));\n",
                100 + n
            ));
        }
        script.push_str(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-retry','p',500,'Retry once green','failed','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('e-failed','build','i-retry','p','failed',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-rerun','build','i-retry','p','held',2,2);",
        );
        db.execute_script(&script).await.unwrap();
        hold_execution(&db, "e-rerun").await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(
            seed.content.contains(&format!(
                "- `cairn://p/prj/500` **failed** · held · Retry once green\n  exec 2 — {HELD_SUMMARY}\n"
            )),
            "the failed+held child lost its census: {}",
            seed.content
        );
    }

    async fn child_with_pending_plan(db: &LocalDb, now: i64, age: i64, deferred: bool) {
        let written = now - age;
        db.execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-plan','p',23,'Plan the backoff','active','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-plan','plan','i-plan','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, started_at, created_at, updated_at)
               VALUES ('job-planner','e-plan','i-plan','p','running','planner','Planner',1,1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('a-plan','job-planner','plan','{{}}',1,'plan',0,{written},{written});"
        ))
        .await
        .unwrap();
        if deferred {
            db.execute(
                r#"INSERT INTO ask_conditions (id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_at)
                   VALUES ('c-plan', 'artifact', 'a-plan', 'job-planner', 'i-plan', 'resurface',
                           '[{"fact":"issue_resolution","issue":"cairn://p/prj/22","resolution":"merged"}]', ?1)"#,
                (written,),
            )
            .await
            .unwrap();
        }
    }

    const DAY: i64 = 86_400;

    #[tokio::test]
    async fn the_census_marks_a_childs_plan_awaiting_the_reader() {
        let db = thread_fixture("thread-seed-awaiting.db").await;
        let now = NOW + 100 * DAY;
        child_with_pending_plan(&db, now, 3 * DAY + 2 * 3600 + 5 * 60, false).await;
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert!(
            seed.content.contains(
                "- `cairn://p/prj/23` **active** · awaiting you · Plan the backoff\n  \
                 Planner ⏸ · plan awaiting you · 3d 2h 5m\n  \
                 confirm cairn://p/prj/23/1/planner/plan\n"
            ),
            "the pending child's census is wrong: {}",
            seed.content
        );
        assert!(!seed.content.contains("Planner ◐"), "{}", seed.content);
    }

    async fn child_with_missing_plan(db: &LocalDb, now: i64, age: i64) {
        cairn_core::internal::execution::missing_output::testing::seed_blocked_planner(
            db,
            "i-plan",
            24,
            "job-planner",
            now - age,
        )
        .await;
        db.execute(
            "UPDATE issues SET parent_thread_id = (SELECT thread_id FROM jobs WHERE id = 'job-thread') WHERE id = 'i-plan'",
            (),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn the_census_marks_a_childs_missing_plan() {
        let db = thread_fixture("thread-seed-missing-output.db").await;
        let now = NOW + 100 * DAY;
        child_with_missing_plan(&db, now, 3 * DAY + 2 * 3600 + 5 * 60).await;
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert!(
            seed.content.contains(
                "- `cairn://p/prj/24` **active** · blocked: no plan · Plan the backoff\n  \
                 Planner ◼ · no plan · 3d 2h 5m"
            ),
            "the blocked child's census is wrong: {}",
            seed.content
        );
        assert!(!seed.content.contains("awaiting"), "{}", seed.content);
        assert!(
            !seed.content.contains("confirm cairn://p/prj/24"),
            "{}",
            seed.content
        );
        assert!(!seed.content.contains("stale"), "{}", seed.content);
    }

    #[tokio::test]
    async fn a_missing_output_block_sends_nothing_now_or_a_month_later() {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let db = thread_fixture("thread-seed-missing-output-silent.db")
            .await
            .db;
        let now = NOW + 100 * DAY;
        child_with_missing_plan(&db, now, 3600).await;
        db.execute(
            "UPDATE jobs SET status = 'running' WHERE id = 'job-planner'",
            (),
        )
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let search = Arc::new(SearchIndex::open_or_create(dir.path().join("search")).unwrap());
        let (effect_tx, _effects) = tokio::sync::mpsc::unbounded_channel();
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            dir.path().join("config"),
            crate::test_support::test_surface_ports(),
        )
        .effect_tx(Some(effect_tx))
        .build();
        let sent = || async {
            let mut counts = Vec::new();
            for table in ["messages", "attention_pushes", "turns", "runs"] {
                counts.push(
                    db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                        row.i64(0)
                    })
                    .await
                    .unwrap(),
                );
            }
            counts
        };
        let before = sent().await;

        cairn_core::internal::execution::advancement::recompute_execution_jobs(&orch, "e-i-plan")
            .unwrap();
        assert_eq!(
            db.query_one(
                "SELECT status FROM jobs WHERE id = 'job-planner'",
                (),
                |row| row.text(0)
            )
            .await
            .unwrap(),
            "blocked",
            "the sweep must really block the job, or this proves nothing"
        );

        for at in [now, now + 30 * DAY] {
            let seed = compose_thread_seed(&db, THREAD_JOB, at).await.unwrap();
            assert!(
                seed.content.contains("blocked: no plan"),
                "{}",
                seed.content
            );
            let entries = cairn_core::notifications::read_project(
                &db,
                &db,
                &cairn_core::notifications::HoldRegistry::default(),
                "p",
                cairn_core::notifications::NotificationView::All,
                at,
                &HashMap::new(),
            )
            .await
            .unwrap();
            assert!(
                entries.is_empty(),
                "a missing output waits on its agent, not the operator: {entries:#?}"
            );
        }
        let summary = crate::node::read_node(&orch, "prj", 24, 1, "planner", false)
            .await
            .unwrap();
        assert!(summary.starts_with("# planner [◼]\n"), "{summary}");
        assert!(
            summary.contains("Blocked: its turn ended without `plan` "),
            "{summary}"
        );
        assert!(
            summary.contains(" ago. Nothing resumes it until someone messages it.\n"),
            "{summary}"
        );

        assert_eq!(
            sent().await,
            before,
            "messages, attention pushes, turns and runs are unchanged"
        );
    }

    #[tokio::test]
    async fn the_census_marks_no_missing_output_where_none_is_owed() {
        let cases: [(&str, &str); 3] = [
            (
                "an unconfirmed plan waits on its approver",
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES ('a-plan','job-planner','plan','{}',1,'plan',0,1,1)",
            ),
            (
                "a task job owes its parent a return",
                "UPDATE jobs SET parent_job_id = 'job-planner' WHERE id = 'job-planner'",
            ),
            (
                "a merged child is history",
                "UPDATE issues SET status = 'merged' WHERE id = 'i-plan'",
            ),
        ];
        for (index, (case, sql)) in cases.into_iter().enumerate() {
            let db = thread_fixture(&format!("thread-seed-no-missing-output-{index}.db")).await;
            let now = NOW + 100 * DAY;
            child_with_missing_plan(&db, now, 3600).await;
            db.execute(sql, ()).await.unwrap();
            let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
            assert!(
                !seed.content.contains("blocked: no"),
                "{case}: {}",
                seed.content
            );
            assert!(
                !seed.content.contains("no plan ·"),
                "{case}: {}",
                seed.content
            );
            if index == 0 {
                assert!(
                    seed.content.contains("· awaiting you ·"),
                    "{case}: {}",
                    seed.content
                );
            }
        }
    }

    #[tokio::test]
    async fn an_undeferred_approval_older_than_a_week_reads_stale() {
        let db = thread_fixture("thread-seed-stale.db").await;
        let now = NOW + 100 * DAY;
        child_with_pending_plan(&db, now, 12 * DAY + 3 * 3600 + 5 * 60, false).await;
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert!(
            seed.content
                .contains("  Planner ⏸ · plan awaiting you · 12d 3h 5m · stale\n"),
            "{}",
            seed.content
        );
    }

    fn assert_deferred_plan_census(content: &str, age: &str) {
        assert!(
            content.contains(
                "- `cairn://p/prj/23` **active** · deferred until issue cairn://p/prj/22 merged · Plan the backoff\n"
            ),
            "{content}"
        );
        assert!(
            content.contains(&format!(
                "  Planner ⏸ · plan deferred until issue cairn://p/prj/22 merged · {age}\n"
            )),
            "{content}"
        );
        for absent in [
            "awaiting you",
            "confirm cairn://p/prj/23/1/planner/plan",
            "stale",
        ] {
            assert!(!content.contains(absent), "{content}");
        }
    }

    #[tokio::test]
    async fn a_deferred_approval_reads_deferred_not_awaiting_and_is_never_stale() {
        let db = thread_fixture("thread-seed-deferred.db").await;
        let now = NOW + 100 * DAY;
        child_with_pending_plan(&db, now, 72 * DAY, true).await;
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert_deferred_plan_census(&seed.content, "72d");
    }

    #[tokio::test]
    async fn a_deferral_whose_cause_came_true_reads_awaiting_the_reader_again() {
        let db = thread_fixture("thread-seed-latched-deferral.db").await;
        let now = NOW + 100 * DAY;
        child_with_pending_plan(&db, now, 3 * DAY + 2 * 3600 + 5 * 60, true).await;
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert_deferred_plan_census(&seed.content, "3d 2h 5m");

        db.execute(
            "UPDATE ask_conditions
                SET fired_at = ?1, fired_kind = 'satisfied',
                    fired_reason = 'all clauses hold', delivered_at = ?1
              WHERE id = 'c-plan' AND fired_at IS NULL",
            (now,),
        )
        .await
        .unwrap();
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert!(
            seed.content.contains(
                "- `cairn://p/prj/23` **active** · awaiting you · Plan the backoff\n  \
                 Planner ⏸ · plan awaiting you · 3d 2h 5m\n  \
                 confirm cairn://p/prj/23/1/planner/plan\n"
            ),
            "{}",
            seed.content
        );
    }

    #[tokio::test]
    async fn the_threads_root_read_marks_a_deferred_child_as_the_seed_does() {
        let db = thread_fixture("thread-root-deferred.db").await;
        let now = NOW + 100 * DAY;
        child_with_pending_plan(&db, now, 72 * DAY, true).await;
        let content = render_root_children(
            &db,
            &db.thread_id,
            "cairn://p/prj/platform",
            ChildSelection::All,
            &WorkObserver::nothing(),
            now,
        )
        .await;
        assert_deferred_plan_census(&content, "72d");
    }

    #[test]
    fn the_census_counts_and_names_unverified_checks_apart() {
        use cairn_core::internal::execution::checks_status::VerdictState;
        let child = ChildStatus {
            uri: "cairn://p/prj/23".into(),
            title: "Lint the port".into(),
            status: "active".into(),
            child_progress: None,
            nodes: vec![],
            failures: vec![],
            pr: None,
            open_merge_requests: Vec::new(),
            armed_merges: Vec::new(),
            checks: vec![
                ("typecheck".into(), VerdictState::Passed),
                ("rust-lint".into(), VerdictState::Unverified),
                ("api".into(), VerdictState::Failed),
            ],
            unanswered_questions: 0,
            last_activity_at: None,
            resolved_at: None,
            done_report: None,
            held: vec![],
            wont_start: vec![],
            approvals: vec![],
            missing_outputs: vec![],
        };
        assert_eq!(
            child.check_summary().as_deref(),
            Some("checks 1✓ 1⚠ (rust-lint) 1✗ (api)")
        );
    }

    #[test]
    fn the_census_prioritizes_an_undeferred_approval_over_a_deferred_one() {
        let deferred = CensusApproval {
            node: "Planner".into(),
            what: "plan".into(),
            approver: None,
            artifact_uri: "cairn://p/prj/23/1/planner/plan".into(),
            pending_since: NOW,
            deferred_until: Some("issue cairn://p/prj/22 merged".into()),
        };
        let undeferred = CensusApproval {
            node: "Builder".into(),
            what: "create-pr".into(),
            artifact_uri: "cairn://p/prj/23/1/builder/create-pr".into(),
            deferred_until: None,
            ..deferred.clone()
        };
        let mut child = ChildStatus {
            uri: "cairn://p/prj/23".into(),
            title: "Plan the backoff".into(),
            status: "active".into(),
            child_progress: None,
            nodes: vec![],
            failures: vec![],
            pr: None,
            open_merge_requests: Vec::new(),
            armed_merges: Vec::new(),
            checks: vec![],
            unanswered_questions: 0,
            last_activity_at: None,
            resolved_at: None,
            done_report: None,
            held: vec![],
            wont_start: vec![],
            approvals: vec![deferred, undeferred],
            missing_outputs: vec![],
        };
        assert_eq!(
            child.census_line(),
            "- `cairn://p/prj/23` **active** · awaiting you · Plan the backoff\n"
        );
        child.approvals[1].deferred_until = Some("issue cairn://p/prj/24 merged".into());
        assert_eq!(
            child.census_line(),
            "- `cairn://p/prj/23` **active** · deferred until issue cairn://p/prj/22 merged · Plan the backoff\n"
        );
    }

    #[tokio::test]
    async fn an_approval_owed_to_a_parent_issue_names_it() {
        let db = thread_fixture("thread-seed-parent-approver.db").await;
        let now = NOW + 100 * DAY;
        child_with_pending_plan(&db, now, 3600, false).await;
        db.execute(
            "UPDATE issues SET parent_issue_id = 'i-open' WHERE id = 'i-plan'",
            (),
        )
        .await
        .unwrap();
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert!(
            seed.content
                .contains("- `cairn://p/prj/23` **active** · awaiting prj/21 · Plan the backoff\n  Planner ⏸ · plan awaiting prj/21 · 1h\n"),
            "{}",
            seed.content
        );
        assert!(
            !seed.content.contains("confirm cairn://p/prj/23"),
            "{}",
            seed.content
        );
    }

    #[tokio::test]
    async fn a_claimed_node_with_no_run_reads_as_not_launched() {
        let db = thread_fixture("thread-seed-not-launched.db").await;
        make_open_child_live(&db).await;
        db.execute("DELETE FROM runs WHERE id = 'run-open-review'", ())
            .await
            .unwrap();

        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let child = children
            .iter()
            .find(|child| child.uri == OPEN_CHILD)
            .unwrap();
        assert_eq!(
            child.nodes,
            vec![
                ("builder".into(), "complete".into()),
                ("review".into(), "not_launched".into()),
            ]
        );
        let line = child.detail_line(NOW);
        assert!(line.contains("builder ✓ review ○ not launched"), "{line}");
        assert!(!line.contains('◐'), "{line}");
    }

    #[tokio::test]
    async fn the_census_reports_a_live_child_and_collapses_a_finished_one() {
        let db = thread_fixture("thread-seed-children.db").await;
        mark_done_child(&db).await;
        make_open_child_live(&db).await;
        write_intent(&db, "Getting the fleet onto lease-based residency.").await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        assert!(
            seed.content.contains(
                "- `cairn://p/prj/21` **active** · Lease renewal backoff\n  \
                 builder ✓ review ◐ · PR #892 open · checks 1✓ 1✗ (lint) · \
                 1 unanswered question · active 15m ago\n"
            ),
            "the live child's census line is wrong: {}",
            seed.content
        );

        assert!(
            seed.content.contains(
                "- `cairn://p/prj/20` **merged** · Running panel for the executor fleet\n"
            ),
            "the merged child's census line is wrong: {}",
            seed.content
        );

        assert!(seed.content.starts_with("## Intent\n"), "{}", seed.content);
        let journal = seed.content.find("## Journal").expect("a journal section");
        let children = seed
            .content
            .find("## Children")
            .expect("a children section");
        let eras = seed.content.find("## Eras").expect("an eras section");
        assert!(journal < children && children < eras);
        assert!(!seed.content.contains("## Arc"));
    }

    #[tokio::test]
    async fn failed_projection_census_keeps_the_current_node_and_reason_in_history() {
        let db = thread_fixture("thread-seed-failed-projection.db").await;
        make_open_child_live(&db).await;
        db.execute_script(
            "UPDATE issues SET status = 'failed' WHERE id = 'i-open';
             UPDATE executions SET status = 'failed' WHERE id = 'e-open';
             UPDATE jobs SET status = 'failed' WHERE id = 'job-open-review';
             INSERT INTO runs(id, job_id, issue_id, status, error_message, created_at, updated_at)
               VALUES ('run-review-failed','job-open-review','i-open','crashed',
                       'Review backend refused the session',30,30);
             UPDATE merge_requests SET status = 'closed' WHERE id = 'mr-open';",
        )
        .await
        .unwrap();
        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(seed.content.contains("**failed**"), "{}", seed.content);
        assert!(
            seed.content
                .contains("review Failed: Review backend refused the session"),
            "{}",
            seed.content
        );
        assert!(
            !seed.content.contains("builder Failed"),
            "stale attempt leaked: {}",
            seed.content
        );
        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let collapsed = collapsed_census(&children, "cairn://p/prj/platform", usize::MAX);
        assert!(
            collapsed.contains("review Failed: Review backend refused the session"),
            "{collapsed}"
        );
    }

    #[tokio::test]
    async fn failed_projection_census_ignores_replaced_jobs_in_the_current_execution() {
        let db = thread_fixture("thread-seed-replaced-failure.db").await;
        make_open_child_live(&db).await;
        db.execute_script(
            "UPDATE jobs SET status = 'failed', recipe_node_id = 'review-node' WHERE id = 'job-open-review';
             INSERT INTO runs(id, job_id, issue_id, status, error_message, created_at, updated_at)
               VALUES ('run-review-old','job-open-review','i-open','crashed',
                       'Superseded review failure',30,30);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, recipe_node_id, uri_segment, node_name, started_at, created_at, updated_at)
               VALUES ('job-review-retry','e-open','i-open','p','running','review-node','review-2','review',4,4,4);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-review-retry','job-review-retry','i-open','live',40,40);",
        )
        .await
        .unwrap();

        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let child = children
            .iter()
            .find(|child| child.uri == OPEN_CHILD)
            .unwrap();
        assert_eq!(
            child.nodes,
            vec![
                ("builder".into(), "complete".into()),
                ("review".into(), "running".into()),
            ]
        );
        assert!(child.failures.is_empty(), "{child:?}");
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn failed_projection_census_keeps_status_without_detail_and_bounds_recorded_reasons() {
        let db = thread_fixture("thread-seed-bounded-failure.db").await;
        make_open_child_live(&db).await;
        db.execute(
            "UPDATE jobs SET status = 'failed' WHERE id = 'job-open-review'",
            (),
        )
        .await
        .unwrap();
        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let child = children
            .iter()
            .find(|child| child.uri == OPEN_CHILD)
            .unwrap();
        assert_eq!(child.failures, vec!["review Failed"]);
        assert_eq!(db.live_connections(), 0);

        let reason = "Backend refused the session.\n".repeat(200);
        db.execute(
            "INSERT INTO runs(id, job_id, issue_id, status, error_message, created_at, updated_at)
               VALUES ('run-review-bounded','job-open-review','i-open','crashed',?1,30,30)",
            params![reason.clone()],
        )
        .await
        .unwrap();
        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let child = children
            .iter()
            .find(|child| child.uri == OPEN_CHILD)
            .unwrap();
        assert_eq!(
            child.failures,
            vec![format!(
                "review Failed: {}",
                cairn_attention::delivery::one_line_excerpt(&reason)
            )]
        );
        assert!(!child.failures[0].contains('\n'));
        assert!(child.failures[0].len() < reason.len());
        assert_eq!(db.live_connections(), 0);
    }

    fn body_below_record(content: &str) -> &str {
        ["## Children", "## Eras", "## Recent"]
            .iter()
            .filter_map(|header| content.find(header))
            .min()
            .map_or("", |at| &content[at..])
    }

    async fn many_live_open_children(db: &LocalDb, count: i64) {
        for n in 0..count {
            let issue = format!("i-many-{n}");
            let number = 100 + n;
            db.execute_script(format!(
                "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
                   VALUES ('{issue}','p',{number},'Lease renewal backoff for executor {number}, with the retry curve still unsettled','active','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));
                 INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES ('e-{issue}','build','{issue}','p','running',1,1);
                 INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, started_at, created_at, updated_at)
                   VALUES ('job-{issue}','e-{issue}','{issue}','p','running','builder','builder',1,1,1);
                 INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
                   VALUES ('run-{issue}','job-{issue}','{issue}','starting',1,1);
                 INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number)
                   VALUES ('mr-{issue}','job-{issue}','p','{issue}','Lease renewal backoff','feat/lease','main','open',10,10,{number});
                 INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                   VALUES ('ev-{issue}','run-{issue}',1,9100,'assistant','{{}}',9100);"
            ))
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn a_census_too_large_for_the_budget_collapses_without_losing_a_child() {
        let db = thread_fixture("thread-seed-oversized-census.db").await;
        many_live_open_children(&db, 20).await;
        write_intent(&db, "Getting the fleet onto lease-based residency.").await;

        let policy = SeedPolicy {
            budget_tokens: 1_500,
            inline_eras: 3,
        };
        let seed = compose_thread_seed_with_policy(
            None,
            &db,
            THREAD_JOB,
            NOW,
            policy,
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();
        let body = body_below_record(&seed.content);

        assert!(
            seed_tokens(body) <= policy.budget_tokens,
            "the composed seed exceeded its own budget at {} tokens:\n{body}",
            seed_tokens(body)
        );
        for number in 100..120 {
            assert!(
                body.contains(&format!("`cairn://p/prj/{number}`")),
                "child {number} lost its address in the collapsed census:\n{body}"
            );
        }

        let generous = compose_thread_seed_with_policy(
            None,
            &db,
            THREAD_JOB,
            NOW,
            SeedPolicy {
                budget_tokens: 100_000,
                inline_eras: 3,
            },
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();
        assert!(
            seed_tokens(body_below_record(&generous.content)) > policy.budget_tokens,
            "the fixture fits the budget on its own, so the boundary went untested"
        );
    }

    #[tokio::test]
    async fn a_newest_turn_larger_than_the_budget_is_cut_rather_than_dropped() {
        let db = thread_fixture("thread-seed-oversized-turn.db").await;
        write_intent(&db, "Getting the fleet onto lease-based residency.").await;
        turn(
            &db,
            15,
            "read the fleet snapshot",
            Some(&format!(
                "SNAPSHOT_HEAD\n{}",
                "lease residency row for one executor. ".repeat(2_000)
            )),
        )
        .await;

        let policy = SeedPolicy {
            budget_tokens: 800,
            inline_eras: 3,
        };
        let seed = compose_thread_seed_with_policy(
            None,
            &db,
            THREAD_JOB,
            NOW,
            policy,
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();
        let body = body_below_record(&seed.content);

        assert!(
            seed_tokens(body) <= policy.budget_tokens,
            "one oversized turn carried the seed past its budget at {} tokens",
            seed_tokens(body)
        );
        assert!(
            body.contains("SNAPSHOT_HEAD"),
            "the turn this seed is centered on is not in it:\n{body}"
        );
        assert_eq!(
            seed.recency_start_block, 14,
            "the recorded window must describe the turns the seed actually kept"
        );
    }

    #[tokio::test]
    async fn a_budget_below_its_own_framing_falls_back_and_still_holds() {
        let db = thread_fixture("thread-seed-budget-below-framing.db").await;
        make_open_child_live(&db).await;
        write_intent(&db, "Getting the fleet onto lease-based residency.").await;

        for budget in [seed_tokens(""), 12, 30, 60, 120, 240] {
            let seed = compose_thread_seed_with_policy(
                None,
                &db,
                THREAD_JOB,
                NOW,
                SeedPolicy {
                    budget_tokens: budget,
                    inline_eras: 3,
                },
                &WorkObserver::nothing(),
            )
            .await
            .unwrap();
            let body = body_below_record(&seed.content);
            assert!(
                seed_tokens(body) <= budget,
                "a budget of {budget} composed a {}-token body:\n{body}",
                seed_tokens(body)
            );
            assert!(seed
                .content
                .contains("Getting the fleet onto lease-based residency."));
        }
    }

    #[tokio::test]
    async fn an_unmarked_child_is_never_folded_into_a_chapter() {
        let db = thread_fixture("thread-seed-unmarked.db").await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        assert!(seed
            .entries
            .iter()
            .all(|entry| entry.source == EntrySource::Interstitial));
        assert!(seed.consumed_child_issue_ids.is_empty());
    }

    #[tokio::test]
    async fn the_seed_lists_the_threads_open_questions_by_uri_and_age_newest_first() {
        let db = thread_fixture("thread-seed-open-questions.db").await;
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-pr','p',4382,'A PR','active','none',1,1);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background, uri_segment)
               VALUES ('pq-1','run-1','job-thread','[{\"question\":\"Merge #4382 now?\\nIt is green.\"}]',100,1,'q-1');
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background, uri_segment, response, answered_at)
               VALUES ('pq-2','run-1','job-thread','[{\"question\":\"Already answered?\"}]',200,1,'q-2','[]',300);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background, uri_segment)
               VALUES ('pq-3','run-1','job-thread','[{\"question\":\"Which curve?\"}]',400,1,'q-3');
             INSERT INTO ask_conditions(id, ask_kind, ask_id, job_id, effect, until_json, created_at)
               VALUES ('c-1','question','pq-1','job-thread','moot','[{\"fact\":\"issue_resolution\",\"issue\":\"cairn://p/prj/4382\",\"resolution\":\"merged\"}]',100);",
        )
        .await
        .unwrap();

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        let block = seed
            .content
            .split("## Questions awaiting the operator\n\n")
            .nth(1)
            .and_then(|rest| rest.split("\n\n").next())
            .unwrap_or_else(|| panic!("an open-questions block: {}", seed.content));
        let lines: Vec<&str> = block.lines().collect();
        assert_eq!(lines.len(), 2, "{block}");
        assert!(!block.contains("Already answered"), "{block}");

        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-2','job-thread','claude','open',2,500,500);
             UPDATE sessions SET status = 'closed' WHERE id = 'sess-1';
             UPDATE jobs SET current_session_id = 'sess-2' WHERE id = 'job-thread';
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-2','job-thread','i-thread','running',500,500);",
        )
        .await
        .unwrap();
        let rebuilt = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(
            rebuilt
                .content
                .contains("- cairn://p/prj/platform/questions/q-1 · Merge #4382 now?"),
            "{}",
            rebuilt.content
        );
    }

    async fn set_event_text(db: &LocalDb, id: &str, text: &str) {
        db.execute(
            "UPDATE events SET data = ?2 WHERE id = ?1",
            params![id, serde_json::json!({ "content": text }).to_string()],
        )
        .await
        .unwrap();
    }

    async fn cache_before_replacement(
        db: &LocalDb,
        eras: &[(i64, i64, &str)],
        entries: Vec<TocEntry>,
    ) {
        compaction::persist_generation(
            db,
            THREAD_JOB,
            &compaction::AppliedCompaction {
                trigger: compaction::CompactionTrigger::Expiry,
                source_session_id: "sess-0".into(),
                entries,
                seed_bytes: 0,
                source_bytes: 0,
                candidate_bytes: 0,
                compacted_through_block: None,
                recency_start_block: 0,
                consumed_child_issue_ids: Vec::new(),
                minted_eras: eras
                    .iter()
                    .map(|(start, end, summary)| compaction::EraMint {
                        start_block: *start,
                        end_block: *end,
                        started_at: start * 10,
                        ended_at: end * 10,
                        summary: (*summary).into(),
                        children: Vec::new(),
                    })
                    .collect(),
                record_bytes: 0,
                record_sections: RecordSections::default(),
                prefix_bytes: None,
                eras_through_seq: None,
                history_revision: 0,
            },
            1,
        )
        .await
        .unwrap();
    }

    async fn install_turn_ten_replacement(db: &LocalDb) {
        let abandoned: Vec<String> = (10..=14)
            .flat_map(|turn| [format!("ev-{turn}-user"), format!("ev-{turn}-assistant")])
            .collect();
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-fix','job-thread','claude','open',2,200,200);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-fix','job-thread','i-thread','running',200,200);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
               VALUES ('turn-fix','sess-fix','run-fix','job-thread',1,200,200);",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-fix','run-fix',1,200,'user',?1,200,'turn-fix')",
            params![serde_json::json!({ "content": "CORRECTED_MESSAGE" }).to_string()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO message_replacements (
                 id, job_id, idempotency_key, request_payload, expected_history_revision,
                 send_generation, target_delivery_id, target_revision, captured_turn_id,
                 old_session_id, replacement_payload, cut_event_id, cut_item_ordinal,
                 abandoned_event_ids, continuation, stage, new_session_id, new_turn_id,
                 new_run_id, replacement_event_id, installed_revision, created_at
             ) VALUES ('op-1','job-thread','key','{}',0,0,'q-10',0,'turn-14','sess-1','{}',
                       'ev-10-user',0,?1,'{}','installed','sess-fix','turn-fix',
                       'run-fix','ev-fix',1,200)",
            params![serde_json::to_string(&abandoned).unwrap()],
        )
        .await
        .unwrap();
    }

    fn chapter(overview: &str, start: i64, end: i64) -> TocEntry {
        TocEntry {
            source: EntrySource::Interstitial,
            overview: overview.into(),
            content_uri: format!("cairn://p/prj/platform/chat?offset={start}"),
            child_issue_id: None,
            start_block: start,
            end_block: end,
            start_turn_id: None,
            end_turn_id: None,
        }
    }

    #[tokio::test]
    async fn a_thread_seed_never_reuses_cached_context_that_spans_a_replaced_message() {
        let db = thread_fixture("thread-seed-replaced-cache.db").await;
        set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
        set_event_text(&db, "ev-11-assistant", "CANARY_ABANDONED_ANSWER").await;
        cache_before_replacement(
            &db,
            &[(0, 3, "EARLY_ERA_SAFE"), (4, 11, "CANARY_STALE_ERA")],
            vec![
                chapter("SAFE_CHAPTER", 4, 6),
                chapter("CANARY_CHAPTER", 5, 11),
            ],
        )
        .await;
        install_turn_ten_replacement(&db).await;

        let seed = compose_thread_seed_with_policy(
            None,
            &db,
            THREAD_JOB,
            NOW,
            SeedPolicy {
                budget_tokens: 20_000,
                inline_eras: 3,
            },
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();

        assert_eq!(seed.history_revision, 1);
        assert!(seed.content.contains("EARLY_ERA_SAFE"), "{}", seed.content);
        assert!(
            seed.content.contains("CORRECTED_MESSAGE"),
            "{}",
            seed.content
        );
        for canary in ["CANARY_TYPO", "CANARY_ABANDONED_ANSWER", "CANARY_STALE_ERA"] {
            assert!(!seed.content.contains(canary), "{canary}: {}", seed.content);
        }
        assert!(seed
            .entries
            .iter()
            .any(|entry| entry.overview == "SAFE_CHAPTER"));
        assert!(!seed
            .entries
            .iter()
            .any(|entry| entry.overview.contains("CANARY")));
        let audit = cairn_core::threads::eras::list_eras(&db, THREAD_JOB, 10, 0)
            .await
            .unwrap();
        assert_eq!(audit.len(), 2, "superseded eras remain the audit record");
    }

    #[tokio::test]
    async fn a_thread_replacement_seed_carries_only_the_prefix_and_pre_cut_context() {
        let db = thread_fixture("thread-replacement-seed.db").await;
        set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
        set_event_text(&db, "ev-12-assistant", "CANARY_ABANDONED_ANSWER").await;
        write_intent(&db, "CANARY_INTENT written by the replaced turn").await;
        cache_before_replacement(
            &db,
            &[(0, 3, "EARLY_ERA_SAFE"), (4, 10, "CANARY_ERA_OVER_CUT")],
            Vec::new(),
        )
        .await;
        db.execute(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
             VALUES ('i-late','p',30,'CANARY_CHILD','active','none',105,105,?1)",
            params![db.thread_id.as_str()],
        )
        .await
        .unwrap();

        let seed = compose_replacement_thread_seed(
            None,
            &db,
            THREAD_JOB,
            ReplacementSourceCut::Before {
                boundary: EventItemBoundary {
                    event_id: "ev-10-user",
                    item_ordinal: 0,
                },
                cut_at: 100,
            },
            NOW,
            SeedPolicy {
                budget_tokens: 20_000,
                inline_eras: 3,
            },
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();

        assert!(seed.starts_with("## Replacement"), "{seed}");
        assert!(seed.contains("recent turn 9"), "{seed}");
        assert!(seed.contains("EARLY_ERA_SAFE"), "{seed}");
        assert!(
            seed.contains("Running panel for the executor fleet"),
            "{seed}"
        );
        for canary in [
            "CANARY_TYPO",
            "CANARY_ABANDONED_ANSWER",
            "CANARY_ERA_OVER_CUT",
            "CANARY_INTENT",
            "CANARY_CHILD",
            "recent turn 11",
        ] {
            assert!(!seed.contains(canary), "{canary}: {seed}");
        }
    }

    #[tokio::test]
    async fn a_thread_rebuilt_through_its_active_tip_carries_the_correction_once() {
        let db = thread_fixture("thread-replacement-active-tip.db").await;
        set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
        set_event_text(&db, "ev-11-assistant", "CANARY_ABANDONED_ANSWER").await;
        write_intent(&db, "CANARY_INTENT written by the replaced turn").await;
        install_turn_ten_replacement(&db).await;
        let policy = || SeedPolicy {
            budget_tokens: 20_000,
            inline_eras: 3,
        };

        let seed = compose_replacement_thread_seed(
            None,
            &db,
            THREAD_JOB,
            ReplacementSourceCut::ActiveTip { revision: 1 },
            NOW,
            policy(),
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();

        assert!(seed.contains(REPLACEMENT_REBUILT_SEED_NOTICE), "{seed}");
        assert_eq!(seed.matches("CORRECTED_MESSAGE").count(), 1, "{seed}");
        assert!(seed.contains("recent turn 9"), "{seed}");
        for canary in ["CANARY_TYPO", "CANARY_ABANDONED_ANSWER", "CANARY_INTENT"] {
            assert!(!seed.contains(canary), "{canary}: {seed}");
        }
        let stale = compose_replacement_thread_seed(
            None,
            &db,
            THREAD_JOB,
            ReplacementSourceCut::ActiveTip { revision: 0 },
            NOW,
            policy(),
            &WorkObserver::nothing(),
        )
        .await;
        assert!(
            stale
                .as_ref()
                .is_err_and(|error| error.contains("revision")),
            "{stale:?}"
        );
    }

    #[tokio::test]
    async fn the_intent_changes_the_seed_without_changing_the_chapters() {
        let db = thread_fixture("thread-seed-intent-independence.db").await;
        mark_done_child(&db).await;
        write_intent(&db, "FIRST INTENT").await;
        let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        write_intent(&db, "SECOND INTENT").await;
        let second = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        assert!(first.content.contains("FIRST INTENT"));
        assert!(second.content.contains("SECOND INTENT"));
        assert!(!second.content.contains("FIRST INTENT"));
        assert_eq!(first.entries, second.entries);
    }

    #[tokio::test]
    async fn a_prior_table_of_contents_is_carried_forward_not_regenerated() {
        let db = thread_fixture("thread-seed-carry-forward.db").await;
        mark_done_child(&db).await;
        let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        compaction::persist_generation(
            &db,
            THREAD_JOB,
            &compaction::AppliedCompaction {
                trigger: compaction::CompactionTrigger::Expiry,
                source_session_id: first.source_session_id.clone(),
                entries: first.entries.clone(),
                seed_bytes: first.content.len() as i64,
                source_bytes: first.source_bytes,
                candidate_bytes: first.candidate_bytes,
                compacted_through_block: first.compacted_through_block,
                recency_start_block: first.recency_start_block,
                consumed_child_issue_ids: first.consumed_child_issue_ids.clone(),
                minted_eras: first.minted_eras.clone(),
                record_bytes: first.record_bytes,
                record_sections: first.record_sections,
                prefix_bytes: None,
                eras_through_seq: first.eras_through_seq,
                history_revision: first.history_revision,
            },
            1_000,
        )
        .await
        .unwrap();
        rotate_session(&db, "sess-2").await;

        let second = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        assert_eq!(
            second.entries, first.entries,
            "a second composition over the same transcript must reach the same table of contents"
        );
        assert_eq!(
            second.new_entries, 0,
            "turns already standing behind a chapter were compacted a second time"
        );
    }

    #[tokio::test]
    async fn delivered_placement_is_not_republished_across_boots_or_unrelated_notes() {
        use cairn_attention::push::{self, Boundary, PushReceipt, Wake};
        use cairn_core::internal::execution::placement::{passive, projection::Owner};
        use cairn_core::internal::execution::queue;
        use cairn_core::internal::orchestrator::{
            attention_delivery, Orchestrator, OrchestratorBuilder,
        };
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let fixture = thread_fixture("thread-seed-placement-once.db").await;
        let thread_id = fixture.thread_id.clone();
        let owner = Owner {
            project_id: "p".into(),
            thread_id: Some(thread_id.clone()),
        };
        let db = fixture.db.clone();
        let dir = tempfile::tempdir().unwrap();
        let search = Arc::new(SearchIndex::open_or_create(dir.path().join("search")).unwrap());
        let (effect_tx, mut effects) = tokio::sync::mpsc::unbounded_channel();
        let boot = |effect_tx: Option<tokio::sync::mpsc::UnboundedSender<_>>| {
            let orch = OrchestratorBuilder::new(
                Arc::new(DbState::new(db.clone(), search.clone())),
                Arc::new(TestServicesBuilder::new().build()),
                dir.path().join("config"),
                crate::test_support::test_surface_ports(),
            )
            .effect_tx(effect_tx)
            .build();
            orch.store_settings_unchecked_for_test(cairn_core::models::UpdateSettings {
                max_concurrent_executions: Some(1),
                ..Default::default()
            });
            orch
        };
        for n in 30..=32 {
            let x = n - 30;
            db.execute_script(format!(
                "INSERT INTO issues(id,project_id,number,title,status,attention,created_at,updated_at,parent_thread_id)
                   VALUES('i-x{x}','p',{n},'Queued work {x}','active','none',1,1,'{thread_id}');
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
                   VALUES('x{x}','recipe','i-x{x}','p','running',{n},1);
                 INSERT INTO jobs(id,execution_id,issue_id,project_id,status,hold_standing,created_at,updated_at)
                   VALUES('j-x{x}','x{x}','i-x{x}','p','pending','queue',1,1);"
            ))
            .await
            .unwrap();
        }
        let mut orch = boot(Some(effect_tx.clone()));
        let state = queue::read(&orch).await.unwrap();
        assert_eq!(state.item("x2").and_then(|item| item.in_line()), Some(2));
        let carrier = format!("rescore:{}", owner.key());
        db.execute(
            "INSERT INTO queue_placement_jobs
             (id,project_id,owner_key,kind,state,summary_generation,created_at,updated_at,payload)
             VALUES(?1,'p',?2,'rescore','completed',1,1,1,?3)",
            params![
                carrier.as_str(),
                owner.key(),
                serde_json::json!({"queue_summary":{"items":{"x2":{"reference":"prj/32","position":2}}}})
                    .to_string()
            ],
        )
        .await
        .unwrap();

        let bump = || async {
            db.execute(
                "UPDATE queue_placement_jobs SET summary_generation=summary_generation+1 WHERE id=?1",
                params![carrier.as_str()],
            )
            .await
            .unwrap();
        };
        let settled = || async {
            db.query_one(
                "SELECT summary_delivered_generation=summary_generation FROM queue_placement_jobs WHERE id=?1",
                params![carrier.as_str()],
                |row| row.i64(0),
            )
            .await
            .unwrap()
                == 1
        };
        let pending = || async {
            push::pending_queue_placement_text(&db, THREAD_JOB)
                .await
                .unwrap()
        };
        let push_count = || async {
            db.query_one("SELECT COUNT(*) FROM attention_pushes", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap()
        };
        let source_counts = || async {
            let mut counts = Vec::new();
            for sql in [
                "SELECT COUNT(*) FROM messages",
                "SELECT COUNT(*) FROM turns",
                "SELECT COUNT(*) FROM runs WHERE job_id='job-thread'",
                "SELECT COUNT(*) FROM delivery_receipts",
                "SELECT COUNT(*) FROM wake_subscriptions",
            ] {
                counts.push(db.query_one(sql, (), |row| row.i64(0)).await.unwrap());
            }
            counts
        };
        let carry = |orch: &Orchestrator, event_id: &'static str, sequence: i64| {
            let db = db.clone();
            let orch = orch.clone();
            async move {
                let pushes = push::list_pending_live(&db, THREAD_JOB).await.unwrap();
                assert_eq!(pushes.len(), 1, "exactly one summary is owed");
                let content = attention_delivery::render_pushes_resolved(&orch, &pushes)
                    .await
                    .unwrap();
                assert_eq!(
                    push::list_pending_live(&db, THREAD_JOB)
                        .await
                        .unwrap()
                        .len(),
                    1,
                    "rendering the boundary spent the obligation"
                );
                let receipt = PushReceipt::from(&pushes[0]);
                let data = serde_json::json!({ "content": content }).to_string();
                db.write(move |conn| {
                    let receipt = receipt.clone();
                    let data = data.clone();
                    Box::pin(async move {
                        conn.execute(
                            "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
                             VALUES(?1,'run-1',?2,?3,'attention:briefing',?4,?3,'turn-14')",
                            params![event_id, sequence, NOW, data],
                        )
                        .await?;
                        assert_eq!(
                            push::stamp_delivered_conn(conn, &[receipt], event_id).await?,
                            1
                        );
                        Ok(())
                    })
                })
                .await
                .unwrap();
                content
            }
        };
        let publish = |orch: &Orchestrator| {
            let orch = orch.clone();
            let owner = owner.clone();
            async move {
                passive::publish_summary_for_owner(&orch, &owner)
                    .await
                    .unwrap()
            }
        };

        assert_eq!(publish(&orch).await, 1);
        assert_eq!(pending().await, "prj/32: queued 2");
        carry(&orch, "placement-carry", 2001).await;
        assert_eq!(publish(&orch).await, 0);
        assert!(settled().await);

        orch = boot(Some(effect_tx.clone()));
        assert_eq!(publish(&orch).await, 0);
        assert!(pending().await.is_empty());
        assert!(settled().await);

        bump().await;
        assert_eq!(publish(&orch).await, 0);
        assert!(pending().await.is_empty());
        assert!(
            settled().await,
            "placement-only carrier regressed to pending"
        );
        assert_eq!(passive::publish_pending_summaries(&orch).await.unwrap(), 0);
        assert!(settled().await);

        let before = source_counts().await;
        let pushes_before = push_count().await;
        let note = "prj/21: premise may have changed: see PR #42.";
        let owner_for_write = owner.clone();
        db.write(move |conn| {
            let owner = owner_for_write.clone();
            Box::pin(async move { passive::queue_note(conn, &owner, note, NOW).await })
        })
        .await
        .unwrap();
        assert_eq!(
            push_count().await,
            pushes_before,
            "the worker records a carrier obligation, not an attention push"
        );
        assert_eq!(source_counts().await, before);
        assert!(effects.try_recv().is_err());

        orch = boot(Some(effect_tx.clone()));
        assert_eq!(publish(&orch).await, 1);
        assert_eq!(publish(&orch).await, 0);
        let pushes = push::list_pending_live(&db, THREAD_JOB).await.unwrap();
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Passive);
        assert_eq!(pushes[0].boundary, Boundary::Event);
        assert!(pushes[0].key.starts_with(push::QUEUE_PLACEMENT_PREFIX));
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM attention_pushes WHERE key NOT LIKE ?1",
                params![format!("{}%", push::QUEUE_PLACEMENT_PREFIX)],
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            0,
            "no other push kind may accompany the summary"
        );
        assert!(!push::has_pending_waking_live(&db, THREAD_JOB)
            .await
            .unwrap());
        let summary: push::QueuePlacementSummary =
            serde_json::from_str(&pushes[0].content_ref).unwrap();
        assert_eq!(summary.text, note, "a delivered placement was replayed");
        for _ in 0..2 {
            let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
            assert!(seed.content.contains(note), "{}", seed.content);
            assert_eq!(pending().await, note);
        }
        let carried = carry(&orch, "note-carry", 2002).await;
        assert!(carried.contains(note), "{carried}");
        assert!(pending().await.is_empty());
        assert!(db
            .query_one("SELECT data FROM events WHERE id='note-carry'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap()
            .contains(note));
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM attention_pushes WHERE delivered_event_id='note-carry'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(publish(&orch).await, 0);
        assert!(settled().await);

        push::revert_delivery(&db, "note-carry").await.unwrap();
        assert_eq!(publish(&orch).await, 0);
        assert_eq!(pending().await, note);
        let recarried = carry(&orch, "note-recarry", 2003).await;
        assert!(recarried.contains(note), "{recarried}");
        assert_eq!(publish(&orch).await, 0);
        assert!(settled().await);
        assert_eq!(source_counts().await, before);
        assert!(effects.try_recv().is_err());

        db.execute_script(
            "UPDATE issues SET status='merged',completed_at=5000,merged_at=5000 WHERE id='i-x1';",
        )
        .await
        .unwrap();
        let state = queue::read(&orch).await.unwrap();
        assert_eq!(state.item("x2").and_then(|item| item.in_line()), Some(1));
        bump().await;
        assert_eq!(publish(&orch).await, 1);
        let moved = pending().await;
        assert_eq!(moved.matches("prj/32: queued 1").count(), 1, "{moved}");
        assert!(!moved.contains("queued 2"), "{moved}");
        assert!(!moved.contains("prj/31"), "{moved}");
        carry(&orch, "moved-carry", 2004).await;

        orch = boot(Some(effect_tx.clone()));
        assert_eq!(publish(&orch).await, 0);
        assert!(pending().await.is_empty());
        assert!(settled().await);
        assert_eq!(source_counts().await, before);
        assert!(effects.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_seed_whose_rotation_failed_recomposes_identically_while_still_warm() {
        let db = thread_fixture("thread-seed-retry-while-warm.db").await;
        mark_done_child(&db).await;
        let placement = cairn_attention::push::QueuePlacementSummary {
            job_id: "rescore:thread".into(),
            placements: Default::default(),
            generation: 1,
            text: "Queue placement: cairn/24 moved to queued 2.".into(),
        };
        cairn_core::internal::orchestrator::attention_delivery::testing::seed_queue_summary(
            &db,
            THREAD_JOB,
            "thread-owner",
            &placement,
        )
        .await
        .unwrap();
        let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
        assert!(first.content.contains(&placement.text));
        compaction::persist_generation(
            &db,
            THREAD_JOB,
            &compaction::AppliedCompaction {
                trigger: compaction::CompactionTrigger::Capacity,
                source_session_id: first.source_session_id.clone(),
                entries: first.entries.clone(),
                seed_bytes: first.content.len() as i64,
                source_bytes: first.source_bytes,
                candidate_bytes: first.candidate_bytes,
                compacted_through_block: first.compacted_through_block,
                recency_start_block: first.recency_start_block,
                consumed_child_issue_ids: first.consumed_child_issue_ids.clone(),
                minted_eras: first.minted_eras.clone(),
                record_bytes: first.record_bytes,
                record_sections: first.record_sections,
                prefix_bytes: None,
                eras_through_seq: first.eras_through_seq,
                history_revision: first.history_revision,
            },
            1_000,
        )
        .await
        .unwrap();

        let retry = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        assert_eq!(retry.entries, first.entries);
        assert_eq!(retry.new_entries, first.new_entries);
        assert_eq!(
            retry.consumed_child_issue_ids, first.consumed_child_issue_ids,
            "the terminal child stopped counting toward the size trigger"
        );
        assert_eq!(
            (retry.source_bytes, retry.candidate_bytes),
            (first.source_bytes, first.candidate_bytes),
            "the prefix the trigger prices changed without a rotation"
        );
        assert_eq!(retry.content, first.content);
        assert_eq!(
            cairn_attention::push::pending_queue_placement_text(&db, THREAD_JOB)
                .await
                .unwrap(),
            placement.text,
            "persisting a seed for a failed rotation cannot acknowledge its placement update",
        );
    }

    #[tokio::test]
    async fn a_nested_seed_event_never_re_expands() {
        let db = thread_fixture("thread-seed-nested.db").await;
        insert_event(
            &db,
            "ev-seed",
            145,
            "user:seed",
            &serde_json::json!({ "content": "HEADER\n\nEMBEDDED_PRIOR_SEED_BODY" }).to_string(),
            "turn-14",
        )
        .await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        assert!(!seed.content.contains("EMBEDDED_PRIOR_SEED_BODY"));
        assert!(seed.content.contains("[prior context compacted]"));
    }

    #[tokio::test]
    async fn a_job_with_no_transcript_cannot_compose() {
        let db = migrated_test_db("thread-seed-empty.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-thread','p',1,'Platform thread','active','none',1,1);
             INSERT INTO jobs(id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('job-thread','i-thread','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();

        assert!(compose_thread_seed(&db, THREAD_JOB, NOW).await.is_err());
    }

    const RANK_NOW: i64 = 1_800_000_000;

    #[test]
    fn an_overview_skips_the_clock_stamp_and_the_system_reminder() {
        let content = "[Fri 23:19 PST — resumed after 1m]\n\n<system-reminder>noise</system-reminder>\nLand the residency lease change. Then look at the panel.";
        assert_eq!(first_sentence(content), "Land the residency lease change");
    }

    async fn relevance_db(name: &str) -> LocalDb {
        let db = migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread', 'p', 'topic', 'active', 'none', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-other', 'p', 'other', 'active', 'none', 1, 1);",
        )
        .await
        .unwrap();
        db
    }

    async fn store_vector(db: &LocalDb, uri: &str, vector: &[f32]) {
        cairn_embeddings::queries::upsert_resource_embedding_async(
            db,
            uri,
            &cairn_embeddings::vector::to_bytes(vector),
            "cohere-embed-v4",
            vector.len() as i32,
        )
        .await
        .unwrap();
    }

    async fn other_thread_tenet(db: &LocalDb, number: i64, text: &str) {
        db.execute(
            "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement,
                 status, verdict, answer_source, answered_at, origin,
                 proposer_principal_json, created_at, updated_at)
             VALUES (?1, 'p', ?2, 't-other', ?3, 'approved', 'yes', 'device',
                 10, 'standing', '{\"kind\":\"agent\",\"node\":\"cairn://p/prj/other\",\"run_id\":null}', 1, 1)",
            params![format!("other-{number}"), number, text],
        )
        .await
        .unwrap();
    }

    async fn rank_with(db: &LocalDb, own: &[TenetView]) -> Vec<(i64, bool)> {
        RelevanceSelector
            .rank(
                db,
                &TenetSelection {
                    thread_id: "thread",
                    project_id: "p",
                    project_key: "prj",
                    own,
                    vectors: db,
                    now: RANK_NOW,
                },
            )
            .await
            .into_iter()
            .map(|ranked| (ranked.tenet.row.number, ranked.own))
            .collect()
    }

    async fn open_child_uri(db: &LocalDb) -> String {
        db.execute_script(
            "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
               VALUES ('work', 'p', 39, 'Work', 'active', 'thread', 1, 1);",
        )
        .await
        .unwrap();
        "cairn://p/prj/39".to_string()
    }

    fn with_recent_evidence(mut view: TenetView, at: i64) -> TenetView {
        view.evidence.push(cairn_tenets::TenetEvidence {
            source_uri: "cairn://p/prj/5012".into(),
            sign: "contradicts".into(),
            confidence: 0.82,
            measured_by: Some("logprobs".into()),
            evaluated_at: at,
            dismissal: None,
            matched_terms: Vec::new(),
        });
        view
    }

    #[tokio::test]
    async fn relevance_orders_own_tenets_by_score_then_appends_near_related_ones() {
        let db = relevance_db("seed-relevance-order.db").await;
        store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
        store_vector(&db, "cairn://p/prj/tenets/1", &[0.6, 0.8, 0.0]).await;
        store_vector(&db, "cairn://p/prj/tenets/2", &[1.0, 0.0, 0.0]).await;
        store_vector(&db, "cairn://p/prj/tenets/4", &[0.6, 0.8, 0.0]).await;
        other_thread_tenet(&db, 10, "Near rule").await;
        other_thread_tenet(&db, 11, "Far rule").await;
        store_vector(&db, "cairn://p/prj/tenets/10", &[0.8, 0.6, 0.0]).await;
        store_vector(&db, "cairn://p/prj/tenets/11", &[0.4, 0.9165, 0.0]).await;

        let own = vec![
            tenet(1, TenetStatus::Approved, "One"),
            tenet(2, TenetStatus::Approved, "Two"),
            tenet(3, TenetStatus::Approved, "Three, no vector yet"),
            with_recent_evidence(tenet(4, TenetStatus::Approved, "Four"), RANK_NOW - 86_400),
            tenet(5, TenetStatus::Declined, "Five"),
        ];
        assert_eq!(
            rank_with(&db, &own).await,
            [(2, true), (4, true), (1, true), (3, true), (10, false)],
            "#11 is below the related floor; #5 is not approved"
        );

        let mut stale = own.clone();
        stale[3] = with_recent_evidence(
            tenet(4, TenetStatus::Approved, "Four"),
            RANK_NOW - 30 * 86_400,
        );
        assert_eq!(
            rank_with(&db, &stale).await[..3],
            [(2, true), (1, true), (4, true)]
        );
    }

    #[tokio::test]
    async fn a_vector_of_replaced_wording_does_not_rank_a_tenet() {
        let db = relevance_db("seed-relevance-stale.db").await;
        store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
        other_thread_tenet(&db, 10, "Near rule").await;
        let store_for = |text: &'static str| {
            let db = &db;
            async move {
                cairn_embeddings::queries::upsert_resource_embedding_for_text_async(
                    db,
                    "cairn://p/prj/tenets/10",
                    &cairn_embeddings::vector::to_bytes(&[1.0, 0.0, 0.0]),
                    "cohere-embed-v4",
                    3,
                    text,
                )
                .await
                .unwrap();
            }
        };
        let own = vec![tenet(1, TenetStatus::Approved, "One")];
        store_for("Old rule").await;
        assert_eq!(rank_with(&db, &own).await, [(1, true)]);
        store_for("Near rule").await;
        assert_eq!(rank_with(&db, &own).await, [(1, true), (10, false)]);
    }

    #[tokio::test]
    async fn an_open_child_issue_counts_as_the_threads_work() {
        let db = relevance_db("seed-relevance-child.db").await;
        db.execute_script(
            "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
               VALUES ('open', 'p', 40, 'Open', 'active', 'thread', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
               VALUES ('done', 'p', 41, 'Done', 'merged', 'thread', 1, 1);",
        )
        .await
        .unwrap();
        store_vector(&db, "cairn://p/prj/40", &[0.0, 1.0, 0.0]).await;
        store_vector(&db, "cairn://p/prj/41", &[1.0, 0.0, 0.0]).await;
        store_vector(&db, "cairn://p/prj/tenets/1", &[1.0, 0.0, 0.0]).await;
        store_vector(&db, "cairn://p/prj/tenets/2", &[0.0, 1.0, 0.0]).await;
        let own = vec![
            tenet(1, TenetStatus::Approved, "One"),
            tenet(2, TenetStatus::Approved, "Two"),
        ];
        assert_eq!(
            rank_with(&db, &own).await,
            [(2, true), (1, true)],
            "only the open child is work; the merged one is not"
        );
    }

    #[tokio::test]
    async fn with_no_work_vectors_relevance_is_recency() {
        let db = relevance_db("seed-relevance-fallback.db").await;
        store_vector(&db, "cairn://p/prj/tenets/1", &[1.0, 0.0, 0.0]).await;
        let own: Vec<TenetView> = (1..=3)
            .map(|n| tenet(n, TenetStatus::Approved, "Rule"))
            .collect();
        let recency: Vec<(i64, bool)> = recency_rank(&own)
            .into_iter()
            .map(|ranked| (ranked.tenet.row.number, ranked.own))
            .collect();
        assert_eq!(rank_with(&db, &own).await, recency);
    }

    #[tokio::test]
    async fn ranking_reads_stored_vectors_only_and_never_embeds() {
        let db = relevance_db("seed-relevance-no-network.db").await;
        store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
        let own: Vec<TenetView> = (1..=3)
            .map(|n| tenet(n, TenetStatus::Approved, "Rule"))
            .collect();
        assert_eq!(
            rank_with(&db, &own).await,
            [(3, true), (2, true), (1, true)],
            "tenets without vectors keep recency order"
        );
        assert_eq!(
            cairn_embeddings::queries::count_resource_embeddings_async(&db)
                .await
                .unwrap(),
            1
        );
    }

    const NODE_JOB: &str = "job-node";
    const NODE_HOME: &str = "cairn://p/prj/7/1/coordinator";

    #[test]
    fn related_tenets_fill_the_budget_after_own_and_never_reach_the_index() {
        let own = with_recent_evidence(
            tenet(1, TenetStatus::Approved, "Keep leases"),
            1_768_435_200,
        );
        let mut related = tenet(10, TenetStatus::Approved, "Near rule");
        related.proposing_thread = "prj/other".into();
        related.row.proposing_thread_id = "t-other".into();
        let ranked = vec![
            RankedTenet {
                tenet: own.clone(),
                own: true,
            },
            RankedTenet {
                tenet: related,
                own: false,
            },
        ];
        let rendered = render_thread_record(
            &record(vec![own, tenet(2, TenetStatus::Declined, "Drop leases")]),
            &ranked,
        )
        .text;
        let index = rendered.find("### Tenet index\n").unwrap();
        assert!(
            rendered.contains(
                "- **#10** (prj/other, approved by anonymous device d-1, 2023-11-14) — Near rule\n"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains("  evidence: contradicts cairn://p/prj/5012 (0.82, 01-15)\n"),
            "{rendered}"
        );
        assert!(!rendered[index..].contains("#10"), "{rendered}");
    }

    async fn node_fixture(name: &str, turns: i64, body: &str, addressed: bool) -> LocalDb {
        let db = migrated_test_db(name).await;
        let issue = if addressed { "'i-node'" } else { "NULL" };
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-node','p',7,'Coordinate the port','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-node','recipe','i-node','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, current_session_id, created_at, updated_at)
               VALUES ('job-node','e-node',{issue},'p','running','coordinator','coordinator','sess-n',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-n','job-node','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, issue_id, session_id, status, created_at, updated_at)
               VALUES ('run-n','job-node','i-node','sess-n','running',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, confirmed)
               VALUES ('a-plan','job-node','plan',1,'{{}}',1,'plan',1,1,1);"
        ))
        .await
        .unwrap();
        for sequence in 1..=turns {
            let turn_id = format!("turn-{sequence}");
            let assistant = if sequence == turns {
                format!("NEWEST_TURN_MARKER {body}")
            } else {
                format!("Reply {sequence}. {body}")
            };
            db.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
                 VALUES (?1,'sess-n','run-n','job-node',?2,?2,?2)",
                params![turn_id.as_str(), sequence],
            )
            .await
            .unwrap();
            for (offset, kind, content) in [
                (
                    0,
                    "user",
                    format!("Step {sequence}: carry on with the port. {body}"),
                ),
                (1, "assistant", assistant),
            ] {
                db.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
                     VALUES (?1,'run-n',?2,?2,?3,?4,?2,?5)",
                    params![
                        format!("ev-{sequence}-{kind}"),
                        sequence * 10 + offset,
                        kind,
                        serde_json::json!({ "content": content }).to_string(),
                        turn_id.as_str()
                    ],
                )
                .await
                .unwrap();
            }
        }
        db
    }

    async fn node_job(db: &LocalDb) -> cairn_core::db_records::DbJob {
        db.read(|conn| {
            Box::pin(async move {
                cairn_core::internal::execution::jobs::load_job_conn(conn, NODE_JOB)
                    .await
                    .map(Option::unwrap)
            })
        })
        .await
        .unwrap()
    }

    async fn node_seed(db: &LocalDb, budget: usize) -> String {
        compose_node_seed(db, &node_job(db).await, "sess-n", budget)
            .await
            .unwrap()
            .expect("the node has a transcript")
            .content
    }

    async fn whole_history_tokens(db: &LocalDb) -> usize {
        let events = load_job_events_ordered(db, NODE_JOB).await.unwrap();
        let blocks = group_turn_blocks(&events);
        let all: Vec<usize> = (0..blocks.len()).collect();
        let meta = DigestMeta {
            label: "coordinator",
            project: "prj",
            coordinate: DigestCoordinate::Unaddressed,
            status: "running",
        };
        seed_tokens(&render_blocks(&blocks, &all, "chat", &meta))
    }

    const CENSUS_STATEMENTS: [(&str, &str); 6] = [
        ("children", CHILDREN_SQL),
        ("nodes", CHILD_NODES_SQL),
        ("prs", CHILD_PRS_SQL),
        ("questions", CHILD_QUESTIONS_SQL),
        ("checks", CHILD_CHECKS_SQL),
        ("activity", CHILD_ACTIVITY_SQL),
    ];

    async fn census_plan(db: &LocalDb, sql: &str) -> Vec<String> {
        cairn_core_base::storage::query_plan(
            db,
            sql,
            vec![cairn_db::turso::Value::Text("x".into())],
        )
        .await
        .lines()
        .map(str::to_string)
        .collect()
    }

    #[tokio::test]
    async fn census_statements_seek_from_the_threads_children() {
        let db = migrated_test_db("thread-census-plan.db").await;
        for (label, sql) in CENSUS_STATEMENTS {
            let plan = census_plan(&db, sql).await;
            assert!(
                !plan.iter().any(|step| step.starts_with("SCAN")),
                "{label}: no table or index is scanned: {plan:#?}"
            );
            assert_eq!(
                plan.first().map(String::as_str),
                Some("SEARCH child USING INDEX idx_issues_parent_thread_id (parent_thread_id=?)"),
                "{label}: the drive starts from the thread's children: {plan:#?}"
            );
        }

        let checks = census_plan(&db, CHILD_CHECKS_SQL).await;
        assert!(
            checks.iter().any(|step| step
                .starts_with("SEARCH o USING COVERING INDEX idx_check_result_observations_job")),
            "checks: verdicts come from the covering job index, never an observation row: {checks:#?}"
        );
        let activity = census_plan(&db, CHILD_ACTIVITY_SQL).await;
        assert!(
            activity
                .iter()
                .any(|step| step.contains("idx_events_run_sequence (run_id=?)")),
            "activity: each run's newest event is one seek of its sequence: {activity:#?}"
        );
        assert!(
            !activity
                .iter()
                .any(|step| cairn_core_base::storage::plan_has_sort(step)),
            "activity: ordering down to the newest event needs no sort: {activity:#?}"
        );
        let nodes = census_plan(&db, CHILD_NODES_SQL).await;
        assert!(
            !nodes
                .iter()
                .any(|step| step.contains("sqlite_autoindex_executions_1")),
            "nodes: an execution's seq is read from an index, never its snapshot-carrying row: {nodes:#?}"
        );
    }

    #[tokio::test]
    async fn last_activity_is_the_newest_event_of_any_of_a_childs_runs() {
        let db = thread_fixture("thread-seed-last-activity.db").await;
        make_open_child_live(&db).await;
        db.execute_script(
            "INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-early','job-open-build','i-open','exited',1,1);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-early-1','run-early',1,9000,'assistant','{}',9000);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-early-2','run-early',2,9500,'assistant','{}',9500);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-late','job-open-review','i-open','running',2,2);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-late-1','run-late',1,9200,'assistant','{}',9200);",
        )
        .await
        .unwrap();

        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let child = children
            .iter()
            .find(|child| child.uri == OPEN_CHILD)
            .unwrap();
        assert_eq!(child.last_activity_at, Some(9500));
    }

    #[tokio::test]
    async fn an_archived_child_run_keeps_its_activity_time() {
        use cairn_core_base::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };

        let db = migrated_test_db("thread-seed-archived-activity.db").await;
        seed_fixture_execution(&db, "thread-seed-archived-activity").await;
        resolve_fixture_issue(&db, 1).await;
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('th', 'p', 'general', 1, 1);
             UPDATE issues SET parent_thread_id = 'th' WHERE id = 'issue-1';
             UPDATE runs SET issue_id = 'issue-1';",
        )
        .await
        .unwrap();
        let reopened_activity = |status: &'static str| {
            let db = &db;
            async move {
                db.execute(
                    "UPDATE issues SET status = ?1 WHERE id = 'issue-1'",
                    params![status],
                )
                .await
                .unwrap();
                let mut rows = thread_rows(db, child_activity_sql(db), "th", |row| {
                    Ok(Some((row.text(0)?, row.opt_i64(1)?)))
                })
                .await
                .unwrap();
                rows.sort();
                rows
            }
        };

        let before = reopened_activity("active").await;
        assert_eq!(
            before,
            vec![
                ("issue-1".to_string(), Some(13)),
                ("issue-1".to_string(), Some(20)),
            ]
        );
        reopened_activity("merged").await;
        publish_for_test(&db, "exec-1").await;
        archive_for_test(&db).await;
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM events", ())
                .await
                .unwrap(),
            Some(0),
            "the real evictor drained the child's events"
        );
        assert_eq!(reopened_activity("active").await, before);
    }

    #[tokio::test]
    async fn no_facet_statement_reads_a_resolved_child() {
        let db = thread_fixture("thread-seed-resolved-facets.db").await;
        make_open_child_live(&db).await;
        const FACETS: [(&str, &str); 5] = [
            ("nodes", CHILD_NODES_SQL),
            ("prs", CHILD_PRS_SQL),
            ("questions", CHILD_QUESTIONS_SQL),
            ("checks", CHILD_CHECKS_SQL),
            ("activity", CHILD_ACTIVITY_SQL),
        ];
        for (label, sql) in FACETS {
            let live = thread_rows(&db, sql, &db.thread_id, |_| Ok(Some(())))
                .await
                .unwrap();
            assert!(!live.is_empty(), "{label}: reads a live child");
        }
        for status in ["merged", "closed"] {
            db.execute(
                "UPDATE issues SET status = ?1 WHERE id = 'i-open'",
                params![status],
            )
            .await
            .unwrap();
            for (label, sql) in FACETS {
                let resolved = thread_rows(&db, sql, &db.thread_id, |_| Ok(Some(())))
                    .await
                    .unwrap();
                assert!(resolved.is_empty(), "{label}: skips a {status} child");
            }
        }
        db.execute(
            "UPDATE issues SET status = 'failed' WHERE id = 'i-open'",
            (),
        )
        .await
        .unwrap();
        for (label, sql) in FACETS {
            let failed = thread_rows(&db, sql, &db.thread_id, |_| Ok(Some(())))
                .await
                .unwrap();
            assert!(
                !failed.is_empty(),
                "{label}: a failed child can be live again through a held rerun"
            );
        }
    }

    #[tokio::test]
    async fn resolved_children_are_listed_by_when_they_resolved() {
        let db = thread_fixture("thread-seed-resolved-order.db").await;
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id, merged_at)
               VALUES ('i-merged','p',30,'Merged','merged','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'),500);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id, closed_at, completed_at)
               VALUES ('i-closed','p',31,'Closed','closed','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'),900,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id, completed_at)
               VALUES ('i-failed','p',32,'Failed','failed','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'),700);",
        )
        .await
        .unwrap();

        let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
            .await
            .unwrap();
        let rendered = render_children(&children, NOW);
        let at = |uri: &str| {
            rendered
                .find(uri)
                .unwrap_or_else(|| panic!("{uri} is listed: {rendered}"))
        };
        assert!(
            at("cairn://p/prj/31`") < at("cairn://p/prj/32`"),
            "{rendered}"
        );
        assert!(
            at("cairn://p/prj/32`") < at("cairn://p/prj/30`"),
            "{rendered}"
        );
        assert!(at("cairn://p/prj/30`") < at(DONE_CHILD), "{rendered}");
    }

    #[tokio::test]
    async fn a_job_outside_any_thread_has_an_empty_census() {
        let db = thread_fixture("thread-seed-no-thread.db").await;
        assert!(load_children(&db, None, &WorkObserver::nothing())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_node_replacement_seed_ends_before_the_cut_and_omits_revised_documents() {
        let db = node_fixture("node-replacement-seed.db", 6, "body", true).await;
        db.execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, confirmed)
               VALUES ('a-notes','job-node','notes',1,'{}',1,'notes',1,55,1);",
        )
        .await
        .unwrap();

        let seed = compose_replacement_node_seed(
            &db,
            &node_job(&db).await,
            ReplacementSourceCut::Before {
                boundary: EventItemBoundary {
                    event_id: "ev-5-user",
                    item_ordinal: 0,
                },
                cut_at: 50,
            },
            SeedPolicy::default().budget_tokens,
        )
        .await
        .unwrap();

        assert!(seed.starts_with("## Replacement"), "{seed}");
        assert!(seed.contains("Reply 4."), "{seed}");
        assert!(seed.contains("Artifact `plan`"), "{seed}");
        for absent in [
            "Step 5:",
            "Reply 5.",
            "NEWEST_TURN_MARKER",
            "Artifact `notes`",
        ] {
            assert!(!seed.contains(absent), "{absent}: {seed}");
        }
    }

    #[tokio::test]
    async fn a_node_seed_far_beyond_its_budget_keeps_its_newest_turns_a_toc_and_its_documents() {
        let db = node_fixture(
            "node-seed-bounded.db",
            200,
            &"analysis of the parser module and its callers ".repeat(30),
            true,
        )
        .await;
        let budget = SeedPolicy::default().budget_tokens;
        assert!(
            whole_history_tokens(&db).await > 10 * budget,
            "the fixture must dwarf the budget for the bound to mean anything"
        );

        let seed = node_seed(&db, budget).await;

        assert!(
            seed_tokens(&seed) <= budget,
            "{} tokens against a {budget}-token budget",
            seed_tokens(&seed)
        );
        for pointer in [
            "- Issue: `cairn://p/prj/7`".to_string(),
            format!("- Artifact `plan`: `{NODE_HOME}/plan`"),
        ] {
            assert!(seed.contains(&pointer), "missing {pointer}: {seed}");
        }
        assert!(seed.contains("NEWEST_TURN_MARKER"), "{seed}");
        let toc = &seed[seed.find("## Earlier turns").expect("a table of contents")
            ..seed.find("## Recent").expect("a verbatim window")];
        assert!(
            toc.contains(&format!("`{NODE_HOME}/chat?offset=0&limit=")),
            "{toc}"
        );
    }

    #[tokio::test]
    async fn a_node_seed_holds_a_budget_smaller_than_its_own_framing() {
        let db = node_fixture("node-seed-tiny.db", 40, &"long reply ".repeat(200), true).await;
        for budget in [40, 300, 1_500] {
            let seed = node_seed(&db, budget).await;
            assert!(
                seed_tokens(&seed) <= budget,
                "{} tokens against {budget}: {seed}",
                seed_tokens(&seed)
            );
        }
    }

    #[tokio::test]
    async fn a_node_with_no_transcript_composes_nothing() {
        let db = node_fixture("node-seed-empty.db", 0, "", true).await;
        assert!(
            compose_node_seed(&db, &node_job(&db).await, "sess-n", 12_000)
                .await
                .unwrap()
                .is_none()
        );
    }

    async fn hand_off(db: &LocalDb, through_turn: i64, status: &str) {
        db.execute(
            "INSERT INTO session_rollovers (id, job_id, source_session_id, status, trigger,
                 from_run_seq, from_sequence, from_event_id, through_run_seq, through_sequence,
                 through_event_id, through_turn_id, history_revision, summary, backend, created_at)
             VALUES ('x', 'job-node', 'sess-n', ?1, 'window', 1, 10, 'ev-1-user', 1, ?2, ?3, ?4, 0,
                     'HANDOFF_MARKER the lexer is the real cause', 'claude', 1)",
            params![
                status,
                through_turn * 10 + 1,
                format!("ev-{through_turn}-assistant"),
                format!("turn-{through_turn}")
            ],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_handoff_seeds_its_summary_an_index_of_covered_turns_and_every_later_turn() {
        let db = node_fixture("node-seed-handoff.db", 6, "short", true).await;
        db.execute(
            "UPDATE jobs SET branch = 'agent/port' WHERE id = 'job-node'",
            (),
        )
        .await
        .unwrap();
        hand_off(&db, 4, "ready").await;
        let seed = node_seed(&db, 12_000).await;
        let at = |needle: &str| {
            seed.find(needle)
                .unwrap_or_else(|| panic!("missing {needle}: {seed}"))
        };
        assert!(at("HANDOFF_MARKER") < at("## Working documents"));
        assert!(at("## Working documents") < at("## Earlier turns"));
        assert!(at("## Earlier turns") < at("## Recent"));
        assert!(seed.contains("- Branch: `agent/port`"), "{seed}");
        for later in ["Reply 5. short", "NEWEST_TURN_MARKER short"] {
            assert!(at(later) > at("## Recent"), "{later}");
        }
        for covered in 1..=4 {
            assert!(
                !seed.contains(&format!("Reply {covered}. short")),
                "turn {covered} is covered by the handoff: {seed}"
            );
        }
    }

    #[tokio::test]
    async fn a_handoff_that_covers_every_turn_repeats_none_of_them() {
        let db = node_fixture("node-seed-handoff-all.db", 3, "short", true).await;
        hand_off(&db, 3, "ready").await;
        let seed = node_seed(&db, 12_000).await;
        assert!(seed.contains("HANDOFF_MARKER"), "{seed}");
        assert!(seed.contains("## Earlier turns"), "{seed}");
        assert!(!seed.contains("## Recent"), "{seed}");
        assert!(!seed.contains("NEWEST_TURN_MARKER"), "{seed}");
    }

    #[tokio::test]
    async fn a_late_row_of_a_covered_turn_leaves_the_next_turn_in_full() {
        let db = node_fixture("node-seed-handoff-late.db", 6, "short", true).await;
        hand_off(&db, 4, "ready").await;
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-late','run-n',52,52,'assistant','{\"content\":\"LATE_ROW\"}',52,'turn-4')",
            (),
        )
        .await
        .unwrap();
        let seed = node_seed(&db, 12_000).await;
        for later in ["Reply 5. short", "LATE_ROW", "NEWEST_TURN_MARKER short"] {
            assert!(seed.contains(later), "{later}: {seed}");
        }
        assert!(!seed.contains("Reply 4. short"), "{seed}");
    }

    #[tokio::test]
    async fn a_run_the_handoffs_session_never_saw_is_seeded_in_full() {
        let db = node_fixture("node-seed-handoff-unseen.db", 4, "short", true).await;
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-x','job-node','claude','closed',2,1,1);
             INSERT INTO runs(id, job_id, session_id, run_seq, status, created_at, updated_at)
               VALUES ('run-x','job-node','sess-x',2,'exited',2,2),
                      ('run-back','job-node','sess-n',3,'exited',3,3);
             UPDATE events SET run_id = 'run-x' WHERE turn_id = 'turn-2';
             UPDATE events SET run_id = 'run-back' WHERE turn_id IN ('turn-3','turn-4');",
        )
        .await
        .unwrap();
        hand_off(&db, 3, "ready").await;
        db.execute(
            "UPDATE session_rollovers SET through_run_seq = 3 WHERE id = 'x'",
            (),
        )
        .await
        .unwrap();
        let seed = node_seed(&db, 12_000).await;
        let (index, recent) = seed.split_once("## Recent").expect("a recent section");
        for in_full in ["Reply 2. short", "NEWEST_TURN_MARKER short"] {
            assert!(recent.contains(in_full), "{in_full}: {seed}");
        }
        for covered in [1, 3] {
            assert!(index.contains(&format!("- Turn {covered}: ")), "{seed}");
            assert!(!seed.contains(&format!("Reply {covered}. short")), "{seed}");
        }
        assert!(!index.contains("- Turn 2: "), "{seed}");
    }

    #[tokio::test]
    async fn a_seed_without_a_ready_handoff_is_the_transcript_digest() {
        let plain = node_fixture("node-seed-plain.db", 6, "short", true).await;
        let expected = node_seed(&plain, 12_000).await;
        for status in ["pending", "retired"] {
            let db = node_fixture(&format!("node-seed-{status}.db"), 6, "short", true).await;
            hand_off(&db, 4, status).await;
            assert_eq!(node_seed(&db, 12_000).await, expected, "{status}");
        }
    }
}
