//! Composing the seed a rebuilt session resumes from: a thread's (CAIRN-3388)
//! and, at the end of this module, any other node's.
//!
//! A full-fidelity digest of the whole transcript gets more expensive with every
//! turn while carrying less of what matters, and a session seeded with one near
//! its window's trigger rotates again before it has done anything. So every
//! seed is held to one token budget (`seed_budget_tokens`, measured by
//! [`seed_tokens`]). The thread composer bounds every generated part of a
//! rebuilt seed while leaving the thread's authored record outside that budget.
//! It renders, in order:
//!
//! 1. the thread's record, read from its own store: the `intent` row verbatim,
//!    the `journal` under [`JOURNAL_BUDGET_TOKENS`] (every open row first, then
//!    the newest entries), and its tenets: the selected ones in full under
//!    [`TENET_FULL_BUDGET_TOKENS`], the awaiting-verdict list under
//!    [`TENET_AWAITING_BUDGET_TOKENS`] and the one-line index under
//!    [`TENET_INDEX_BUDGET_TOKENS`], each counting what it leaves out on one
//!    line with the address that lists it;
//! 2. a live, bounded children census;
//! 3. recent persisted era summaries with an address to older eras; and
//! 4. a V5-token-budgeted verbatim selection with an unconditional recency floor,
//!    bounded unresolved-child priority, and addressable markers for omitted runs.
//!
//! Two of those rules are richer than a budget can promise on its own: every
//! open child renders in full, and the newest turns survive whatever they weigh.
//! Either input, large enough, exceeds the whole budget before any arithmetic
//! runs. So the bound is made true at final composition, where an oversized body
//! is recomposed under an inverted priority — the newest turn at the center,
//! every child collapsed to the line that addresses it, and a tokenizer cut as
//! the last boundary. The record stays outside it, bounded by its own budgets.
//!
//! Chapters remain internal natural fold boundaries. They never render, and eras
//! replace their lifetime accumulation with generation-independent summaries.
//! Nothing here decides *when* to rotate; that remains the lifecycle trigger's job.

use cairn_core::internal::resource_support::values::{
    seed_tokens, NodeSeed, SeedPolicy, ThreadSeed, VerbatimTurns,
};
use cairn_db::turso::params;
use cairn_platform::stack::BoxFuture;
use cairn_tokenize::Family;

use std::collections::{HashMap, HashSet};

use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::internal::storage::{DbResult, LocalDb, RowExt};
use cairn_core::tenets::{TenetOrigin, TenetStatus, TenetView};
use cairn_core::threads::compaction::{self, ChildMark, EntrySource, RecordSections, TocEntry};
use cairn_core::threads::record::{HeadlineRow, Intent, JournalRow, ThreadRecord};

use super::common::{job_status_icon, read_resource};
use super::transcript::DigestCoordinate;
use super::transcript::{
    format_transcript_digest_with, group_turn_blocks, load_job_events_ordered, prefix_rows_before,
    source_rows_through_end, DigestMeta, EventItemBoundary, EventRow, TurnBlock,
};
use cairn_core::transcripts::history::{load_job_history_reporting, HistoryMode};
use cairn_db::storage::message_replacements::HistoryReplacement;
use cairn_models::continuation::DigestOptions;

/// How many turns survive verbatim. Compaction is worth doing hard or not at
/// all — halving a prefix takes ~20 turns to pay back its cache write, cutting
/// it to a tenth pays back in ~3 — and children are re-fetchable, which is what
/// makes cutting hard safe.
const RECENCY_FLOOR_TURNS: usize = 3;
const UNRESOLVED_CHILD_SHARE: usize = 50;
const ERA_MIN_SOURCE_TOKENS: usize = 8_000;

/// Where to end `text` so that `seed_tokens` measures the prefix at or under
/// `budget`. The returned offset is a UTF-8 boundary in the source, so the
/// prefix is directly sliceable.
///
/// `cut` budgets content tokens and deliberately excludes message framing,
/// while `seed_tokens` counts a string as a message and charges that framing on
/// top. Charging the framing before cutting gets close, but tokenization is not
/// additive at that boundary, so the chosen prefix is measured and retreated
/// until it actually fits. A budget below the framing itself cannot be met by any
/// string, the empty one included.
fn seed_cut(text: &str, budget: usize) -> usize {
    let mut content = budget.saturating_sub(seed_tokens(""));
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

/// Where the open journal rows past the seed are, newest first.
const JOURNAL_OPEN_URI: &str = "cairn:~/db?sql=SELECT * FROM journal WHERE resolved_at IS NULL AND kind IN ('watch','question','queue') ORDER BY id DESC";

const JOURNAL_FULL_LINE: &str = "Full journal: `cairn:~/db/journal?order=-id`\n";

const HEADLINES_EMPTY_NOTICE: &str = "_No live headlines. When something happens that an operator away for eight hours should know, append one line with its link to `cairn:~/db/headlines`; see cairn://skills/thread-db._";

/// Where the live headlines past the seed's read are, newest first.
const HEADLINES_LIVE_URI: &str = "cairn:~/db?sql=SELECT * FROM headlines WHERE until > strftime('%Y-%m-%dT%H:%M:%SZ','now') ORDER BY id DESC";

/// A live headline closer than this to its `until` says so, so the thread
/// renews it or lets it go on purpose.
const HEADLINE_EXPIRY_NOTICE_SECS: i64 = 24 * 3600;

/// What the journal section may weigh.
pub(crate) const JOURNAL_BUDGET_TOKENS: usize = 2_000;

/// How much of one journal note the seed carries; the row's URI has the rest.
const JOURNAL_NOTE_CHARS: usize = 400;

const NO_HISTORY_NOTICE: &str =
    "_Nothing has been compacted yet; the whole session so far is below._";

/// Framing for the children census. It says where the lines came from, because
/// a resumed thread that reads them as prose it once wrote will re-verify them.
const CHILDREN_NOTICE: &str = "_Read from live state as this seed was composed — not authored, not inherited. Trust it over anything your intent or journal says about where a child stands, and re-read a child only when you need detail this line does not carry._";

/// The census's framing once the budget forces it to collapse. It keeps the
/// provenance claim in a fraction of the tokens and adds the one fact only a
/// degraded seed carries: the detail is not here, the address for it is.
const CHILDREN_COLLAPSED_NOTICE: &str = "_Live state at composition, one line per child; an open child's detail is at its URI. This seed exceeded its budget, so it carries addresses where it would otherwise carry detail._";

const NO_CHILDREN_NOTICE: &str = "_This thread has no children._\n\n";
const CENSUS_TERMINAL_CHILDREN: usize = 30;

/// Compose the seed for `job`'s next thread session.
///
/// Fails rather than returning a partial seed: the caller preserves the existing
/// session on any error, exactly as the ordinary reseed path does.
#[cfg(test)]
pub(crate) async fn compose_thread_seed(
    db: &LocalDb,
    job_id: &str,
    now: i64,
) -> Result<ThreadSeed, String> {
    compose_thread_seed_with_policy(
        db,
        job_id,
        now,
        SeedPolicy::default(),
        &WorkObserver::nothing(),
    )
    .await
}

/// Compose the thread's record and its children's authored-gate census.
pub(crate) async fn compose_thread_seed_with_policy(
    db: &LocalDb,
    job_id: &str,
    now: i64,
    policy: SeedPolicy,
    observer: &WorkObserver,
) -> Result<ThreadSeed, String> {
    // No connection is held across the transcript load or the composition
    // below: either would keep a transaction open for as long as a long
    // session takes to read and render, which blocks the checkpoint
    // (tenet 1260).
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

    // The node's own point lookups share one read. The census statements each
    // take their own (`load_children`), so no single read spans the whole
    // census, however many children a thread has.
    let job = job_id.to_owned();
    let (coordinates, source_session_id, thread_id) = read_resource(db, move |conn| {
        Box::pin(async move {
            let job_id = job.as_str();
            let coordinates = node_coordinates(conn, job_id).await.ok_or_else(|| {
                "Cannot compose a thread seed: the node has no addressable coordinates.".to_string()
            })?;
            let source_session_id = current_session_id(conn, job_id).await.ok_or_else(|| {
                "Cannot compose a thread seed: the job has no current session.".to_string()
            })?;
            Ok((
                coordinates,
                source_session_id,
                job_thread_id(conn, job_id).await,
            ))
        })
    })
    .await?;
    let children = load_children(db, thread_id.as_deref(), observer)
        .await
        .map_err(|error| format!("Failed to resolve this thread's children: {error}"))?;
    // The camps this thread takes part in ride with the store census: both are
    // short generated lines, and both collapse with the census under budget.
    let camps = camp_lines(db, thread_id.as_deref(), &coordinates.project_key).await;
    // The thread's own store is a second database, opened and counted after
    // every main read has released.
    let place = match thread_id.as_deref() {
        Some(id) => format!(
            "{}{}",
            crate::child_threads::section(db, id).await,
            crate::child_threads::requested_section(db, id).await
        ),
        None => String::new(),
    };
    let store = format!(
        "{place}{camps}{}{}",
        thread_store_census(thread_id, now).await,
        open_questions_census(db, job_id, &coordinates.base_uri, now).await
    );
    let chat_uri = format!("{}/chat", coordinates.base_uri);

    let blocks = group_turn_blocks(&events);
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
        blocks.len().saturating_sub(RECENCY_FLOOR_TURNS),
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
    // The durable push retains full text. A seed carries only a bounded preview,
    // reserved ahead of history so neither composition nor budget pressure can
    // turn a preview into a delivery receipt.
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
        // An era is history: it is credited only with resolutions that happened
        // by its end. A child resolved later stays unconsumed for the era that
        // contains its resolution. There is deliberately no lower bound: a mark
        // landing between the previous era's last event and this era's first
        // (the resolution that prompts the next turn) belongs here, and nothing
        // earlier could have claimed it. Both sides are epoch seconds.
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

    // Selection priority differs from render order: preserve immediate recency,
    // then unresolved-child turns within half the window, then fill newest-first.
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

    // Where the configured bound becomes true rather than merely intended.
    // Everything above budgets the parts it is free to choose, around two it is
    // not: the whole open-child census and the recency floor. Measuring the
    // composed body is the only check that sees what those two actually cost.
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
    let mut content = String::new();
    content.push_str(record.text.trim());
    content.push_str("\n\n");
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

/// A job's active history in canonical source order, with the replacements it
/// was projected through. `ids` is index-aligned with `events`.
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

/// The `## Eras` section: the newest `inline` eras in full, oldest first, after
/// one line addressing the rest.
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

/// Where a replacement seed's source ends: strictly before the replaced
/// delivery, or the end of one complete read of active history at an installed
/// revision.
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

/// Compose the seed a thread's replacement session starts from, ending strictly
/// before `boundary`.
///
/// Pure: nothing is persisted, so the replacement owner can store the exact text
/// it launches and recover with it. Everything rendered is either derived from
/// the safe prefix or proven to predate the cut:
///
/// - the verbatim turns and their table of contents come from the exact prefix
///   the cold-resume digest uses ([`prefix_rows_before`]), so a later tool
///   result never pairs backward into a retained call;
/// - an era is carried only if it was folded from blocks that are complete
///   before the cut and that no later replacement rewrote;
/// - the children census names only children created before `cut_at`; a child
///   the replaced exchange created is an effect, reported separately;
/// - the thread record, store census and queue placement are mutable live state
///   with no proof of what they held at the cut, so they are not carried.
///
/// Missing or unverifiable source fails rather than resuming from the tip.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn compose_replacement_thread_seed(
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
    let prefix_blocks = group_turn_blocks(&prefix);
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
    let (coordinates, thread_id) = read_resource(db, move |conn| {
        Box::pin(async move {
            let coordinates = node_coordinates(conn, &job).await.ok_or_else(|| {
                "Cannot compose a replacement seed: the node has no addressable coordinates."
                    .to_string()
            })?;
            Ok((coordinates, job_thread_id(conn, &job).await))
        })
    })
    .await?;
    let mut children = load_children(db, thread_id.as_deref(), observer)
        .await
        .map_err(|error| format!("Failed to resolve this thread's children: {error}"))?;
    let later = children_created_since(db, thread_id.as_deref(), cut_at).await?;
    children.retain(|child| !later.contains(&child.uri));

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
    let framing = format!("{census}{era_text}");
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

/// The seed body a non-thread node's replacement session starts from.
///
/// The ordinary node seed's shape over the exact prefix: the newest prefix
/// turns verbatim and a table of contents addressing the earlier ones, whose
/// chat positions are unchanged by the replacement. Its working documents are
/// the issue, todos and only the artifacts left untouched since before
/// `cut_at`; one the replaced exchange wrote is an effect, reported
/// separately. Held to
/// `budget_tokens` exactly as a node reseed is, so a long history stays
/// editable rather than refusing a seed it cannot carry whole.
pub(crate) async fn compose_replacement_node_seed(
    db: &LocalDb,
    job: &cairn_core::db_records::DbJob,
    cut: ReplacementSourceCut<'_>,
    budget_tokens: usize,
) -> Result<String, String> {
    let ReplacementPrefix { prefix, cut_at, .. } =
        load_replacement_prefix(db, &job.id, cut).await?;
    let job_id = job.id.clone();
    let (coordinates, artifacts) = read_resource(db, move |conn| {
        Box::pin(async move {
            let coordinates = node_coordinates(conn, &job_id).await.ok_or_else(|| {
                "Cannot compose a replacement seed: the node has no addressable coordinates."
                    .to_string()
            })?;
            let artifacts = artifact_names(conn, &job_id, Some(cut_at))
                .await
                .map_err(|error| format!("Failed to list this node's artifacts: {error}"))?;
            Ok((coordinates, artifacts))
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
    let blocks = group_turn_blocks(&prefix);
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

/// Whether nothing the provider received precedes the replaced message: the
/// prefix is empty or holds only launch bookkeeping, by the same rule that
/// makes the message its conversation's start.
fn conversation_is_empty(prefix: &[EventRow]) -> bool {
    prefix
        .iter()
        .all(|row| cairn_core::messages::replacement::is_launch_bookkeeping_type(&row.event_type))
}

/// The exact prefix a replacement seed is composed from, and the active history
/// it was cut from.
struct ReplacementPrefix {
    prefix: Vec<EventRow>,
    source: ActiveSource,
    /// The cut falls inside the turn the prefix ends in, so that turn's block is
    /// shorter than any cached span folded over it.
    cut_inside_last: bool,
    /// When the source ends (epoch seconds): artifacts and children created
    /// after it are not part of the history the seed carries.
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

/// The addresses of a thread's children created at or after `cut_at`.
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

/// Decides which cached, block-indexed thread context (eras and a prior table of
/// contents) may be reused against the active history now being composed.
///
/// Cached material records the history revision it was composed from. A
/// replacement installed after that revision leaves every block before its cut
/// unchanged and rewrites the rest, so material composed earlier is reusable
/// only where it ends before the first block any later replacement touched. The
/// block holding the event just before that position is counted as touched:
/// a cut inside a turn shortens the block it falls in.
///
/// A replacement whose context boundary precedes its cut also abandoned rows
/// before the corrected slot. Those rows are absent from active history, so
/// `audit_ids` (the physical order, loaded only when such a replacement exists)
/// locates the active row that preceded the boundary.
struct CacheReuse<'a, 'b> {
    ids: &'a [String],
    blocks: &'a [TurnBlock<'b>],
    replacements: &'a [HistoryReplacement],
    audit_ids: Option<&'a [String]>,
}

/// The job's physical event order, when some installed replacement abandoned
/// context before its cut; `None` otherwise, at no cost.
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
    /// The first block material composed at `revision` may not cover.
    fn limit(&self, revision: i64) -> Result<usize, String> {
        let later: Vec<&HistoryReplacement> = self
            .replacements
            .iter()
            .filter(|change| change.revision > revision)
            .collect();
        if later.is_empty() {
            return Ok(usize::MAX);
        }
        // Each later replacement places its corrected message (or, inside a
        // bundled delivery, the items it retained) where its cut was, and a
        // replacement of that correction takes the same place. The earliest
        // such row is where the oldest unseen change begins.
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

/// The block holding event `position`. Blocks partition the events in order.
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

/// Persisted eras that may still stand for their span, newest sequence first.
///
/// The kept eras are a run from the oldest: once one era reaches a changed
/// block, it and every later one are left out, because a seed folds onward from
/// the last kept era's end. `limit` further bounds them to the blocks the caller
/// is composing from.
/// Discarded eras stay persisted as the audit record of what was folded.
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

/// What each turn weighs as era source: the tokens of its raw event payloads,
/// the text an era summary is written from (`era_source_digest`). Tokenizing
/// payloads is the costliest step in composing a seed, so a turn is measured on
/// first use and at most once.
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

/// Where the era this composition mints ends (exclusive), or `None` when the
/// live turns `live_start..len` are not folded.
///
/// The live history folds once it outweighs the verbatim budget. The fold takes
/// the oldest live turns until what stays live weighs at most half that budget,
/// takes at least `ERA_MIN_SOURCE_TOKENS`, and never reaches the recency floor.
/// Past `max(budget, ERA_MIN_SOURCE_TOKENS + budget / 2)` of newest weight the
/// fold is certain, exceeds its minimum, and ends where the newest half budget
/// begins, so a backward scan stops there. A long history is never weighed
/// whole, and a short one is decided by the rule above as written.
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
    // `newest` weighs the turns from `index` on; `kept_from` is the oldest turn
    // from which the newest turns still weigh at most `keep`.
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

/// The session the job is on right now. Composition is measured against it, and
/// the generation it produces is pending until the job leaves it.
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

// ── Chapter planning ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChapterKind {
    /// Every turn in the range discussed one terminal child.
    Child(usize),
    /// Conversation with no live child in it.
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

/// Decide, per turn below `recency_start`, whether it is dropped into a chapter
/// or kept verbatim. Turns from `recency_start` on are never chaptered.
///
/// Classification is per turn rather than per contiguous range on purpose: two
/// children worked in the same stretch of conversation interleave, and treating
/// their combined span as one compactable range would drop turns belonging to
/// whichever child is still open.
fn plan_chapters(
    blocks: &[TurnBlock<'_>],
    marks: &[ChildMark],
    open_children: &[String],
    prior_entries: &[TocEntry],
    recency_start: usize,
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
        // A turn already standing behind a chapter from an earlier generation is
        // neither re-compacted nor re-rendered: its entry was carried forward.
        if already_compacted(index) {
            if let Some(chapter) = open.take() {
                chapters.push(chapter);
            }
            continue;
        }
        if index >= recency_start {
            if let Some(chapter) = open.take() {
                chapters.push(chapter);
            }
            continue;
        }

        if open_children.iter().any(|uri| mentions.names(index, uri)) {
            // Never drop a turn that also touches work still in flight.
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
            // Adjacent turns coalesce only when they are about the same child.
            (Some(current), ChapterKind::Child(mark)) => current.kind == ChapterKind::Child(mark),
            // Interstitial conversation is bounded at user-turn boundaries.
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

// ── Rendering ───────────────────────────────────────────────────────────────

/// Render a set of turns through the ordinary transcript renderer at reseed
/// fidelity, so kept turns read exactly as they would have without compaction.
///
/// Turns are labelled by their index in the job's whole block sequence, not by
/// their position in the rendered subset, so "turns 1–4" in the table of
/// contents and "Turn 5" in the verbatim section describe one numbering. A
/// subset-relative label would tell a thread its oldest kept turn is turn 1.
fn render_gap_markers(selected: &[usize], total: usize, chat_uri: &str) -> String {
    // A set, because a node's history can run to thousands of turns and this is
    // measured once per candidate selection.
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

/// The one line that stands for the turns `start..end` (block indices, end
/// exclusive) and says where to read them in full.
fn omitted_range_marker(start: usize, end: usize, chat_uri: &str) -> String {
    format!(
        "_Turns {}–{end} omitted → `{chat_uri}?offset={start}&limit={}`._\n\n",
        start + 1,
        end - start
    )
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
            blocks[*index]
                .turn_id
                .map(|turn_id| (turn_id.to_string(), *index as i32 + 1))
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

// ── The budget's last boundary ──────────────────────────────────────────────

/// The body below the record, recomposed to fit, and the turns that survived
/// into it.
struct DegradedBody {
    body: String,
    selected: Vec<usize>,
}

/// Recompose the body below the record when the ordinary policy does not fit
/// `budget`.
///
/// Trimming that policy would not help: what fails to fit is its shape, not its
/// margin. A thread with sixty open children pays their detail blocks whatever
/// the budget says, and one turn carrying a large file read outweighs the budget
/// by itself. So this composes a smaller shape under an inverted priority. The
/// newest turn is the center, because it is the only part of a seed that no
/// other address carries as cheaply; every child collapses to the one line that
/// addresses it; and nothing is dropped without leaving the URI that reaches it.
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
    // What the newest turn actually costs, capped at half the budget. The census
    // may take everything that reserve does not: children are usually the bulk
    // of a seed, and holding a fixed half open for a two-line turn would drop
    // children to protect space nothing uses. The cap is what keeps the reverse
    // true — a thread with sixty children cannot crowd out its own present.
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
    let recent = bounded_recent(
        blocks,
        budget.saturating_sub(framing),
        chat_uri,
        meta,
        RECENCY_FLOOR_TURNS,
    );

    let body = format!("{census}{store}{eras}{}", recent.section);
    if seed_tokens(&body) <= budget {
        return DegradedBody {
            body,
            selected: recent.selected,
        };
    }

    // A budget smaller than the framing that introduces it. The census and the
    // eras each have an address of their own and the turn does not, so the turn
    // takes what is left and the cut makes that literally true.
    let recent = bounded_recent(blocks, budget, chat_uri, meta, RECENCY_FLOOR_TURNS);
    let mut body = recent.section;
    if seed_tokens(&body) > budget {
        body.truncate(seed_cut(&body, budget));
    }
    DegradedBody {
        body,
        selected: recent.selected,
    }
}

/// The eras as a single address. An era summary is a sentence and three of them
/// render inline; under pressure the collection URI carries all of it.
async fn thread_store_census(thread_id: Option<String>, now: i64) -> String {
    let Some(thread_id) = thread_id else {
        return String::new();
    };
    let Some(census) = cairn_core::threads::db_store::census(&thread_id).await else {
        return String::new();
    };
    render_thread_store_census(&census, now)
}

/// The most camps a seed names one by one; the rest are counted.
const SEED_CAMPS: usize = 8;
/// The most other members a camp line names; the rest are counted.
const SEED_CAMP_MEMBERS: usize = 4;

/// One generated line per active camp this thread is a member of: who else is
/// in it and when it was last posted to, read from the camp's rows as the
/// seed is composed. Base camp has no line: every open thread is in it.
pub(crate) async fn camp_lines(db: &LocalDb, thread_id: Option<&str>, project_key: &str) -> String {
    let Some(thread_id) = thread_id else {
        return String::new();
    };
    let thread_id = thread_id.to_string();
    let rows = db
        .read(move |conn| {
            let thread_id = thread_id.clone();
            Box::pin(async move {
                let camps =
                    cairn_db::storage::camps::camps_for_member_conn(conn, &thread_id).await?;
                let mut rows = Vec::with_capacity(camps.len());
                for camp in camps {
                    let mut others = Vec::new();
                    for member in cairn_db::storage::camps::camp_members_conn(conn, &camp).await? {
                        match member.subject.thread_id() {
                            Some(id) if id == thread_id => {}
                            Some(id) => {
                                let mut names = conn
                                    .query("SELECT name FROM threads WHERE id = ?1", params![id])
                                    .await?;
                                if let Some(row) = names.next().await? {
                                    others.push(row.text(0)?);
                                }
                            }
                            None => others.push("operator".to_string()),
                        }
                    }
                    rows.push((camp, others));
                }
                Ok(rows)
            })
        })
        .await;
    let rows = match rows {
        Ok(rows) if rows.is_empty() => return String::new(),
        Ok(rows) => rows,
        Err(error) => return format!("_Your camps could not be read: {error}_\n\n"),
    };
    // Posts live in the install's private database, which is `db` for a local
    // project; a team replica holds no posts, and its camps' lines then say
    // nothing about posts rather than guess.
    let mut posts = std::collections::HashMap::new();
    for project_id in rows
        .iter()
        .map(|(camp, ..)| camp.project_id.as_str())
        .collect::<std::collections::BTreeSet<_>>()
    {
        posts.extend(db.camp_post_stats(project_id).await.unwrap_or_default());
    }
    let mut out = String::from("## Camps\n\n");
    let now = chrono::Utc::now().timestamp();
    for (camp, others) in rows.iter().take(SEED_CAMPS) {
        let with = if others.is_empty() {
            " · no other members".to_string()
        } else {
            let mut named = others
                .iter()
                .take(SEED_CAMP_MEMBERS)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            if others.len() > SEED_CAMP_MEMBERS {
                named.push_str(&format!(" +{}", others.len() - SEED_CAMP_MEMBERS));
            }
            format!(" · with {named}")
        };
        let last_post = posts
            .get(&camp.id)
            .map(|(_, at)| {
                format!(
                    " · last post {}",
                    cairn_core::camps::view::coarse_ago(*at, now)
                )
            })
            .unwrap_or_default();
        out.push_str(&format!(
            "- `{}` {}{with}{last_post} → {}\n",
            camp.slug,
            one_line(&camp.title),
            cairn_uri::build_project_camp_uri(project_key, &camp.slug),
        ));
    }
    if rows.len() > SEED_CAMPS {
        out.push_str(&format!(
            "- … {} more at {}\n",
            rows.len() - SEED_CAMPS,
            cairn_uri::build_project_camps_uri(project_key)
        ));
    }
    out.push('\n');
    out
}

/// The thread a session job belongs to. Statements only.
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
    census: &cairn_core::threads::db_store::ThreadDbCensus,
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
    let mut details = vec![tables, format_bytes(census.bytes)];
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

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["bytes", "KB", "MB", "GB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} {}", bytes, UNITS[unit])
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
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

/// Every child on one line, fitted to `budget`, with an address for the rest.
///
/// Open children lose their detail blocks here, and terminal ones lose the
/// separate cap they carry in an ordinary census — the fit is the only bound
/// this needs. Dropping detail before dropping children is the right order:
/// detail is live state one read away at the URI still on the line, while a
/// child that vanishes from the census is a child the thread does not know it
/// has.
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

    // The longest prefix that fits. Only a measured candidate is ever accepted,
    // so the bound holds whatever the search converges on, and the marker
    // standing for the rest is inside every measurement rather than added to a
    // section already sized.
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

/// The `## Recent` section and the turns it carries.
struct BoundedRecent {
    section: String,
    selected: Vec<usize>,
}

/// The newest turns that fit `budget`, at most `max_turns` and never fewer than
/// one.
///
/// A degrading thread seed passes its recency floor as the ceiling; a node seed
/// passes no ceiling, because its verbatim window is all the history it carries.
/// Either way this takes newest-first and stops at the first turn that would not
/// fit — and when even the newest turn is bigger than the budget, keeps its head
/// and says where the rest of it is. An over-budget seed and an empty one are
/// both worse than a turn an agent can see was cut.
fn bounded_recent(
    blocks: &[TurnBlock<'_>],
    budget: usize,
    chat_uri: &str,
    meta: &DigestMeta<'_>,
    max_turns: usize,
) -> BoundedRecent {
    let Some(newest) = blocks.len().checked_sub(1) else {
        return BoundedRecent {
            section: String::from("## Recent\n\n"),
            selected: Vec::new(),
        };
    };

    let window = |count: usize| -> Vec<usize> { (blocks.len() - count..blocks.len()).collect() };
    let count = largest_fitting(1, max_turns.clamp(1, blocks.len()), |count| {
        recent_section_tokens(blocks, &window(count), chat_uri, meta) <= budget
    });
    let selected = window(count);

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

/// The largest count in `floor..=ceiling` for which `fits` holds, `floor` taken
/// as fitting without a measurement.
///
/// Every caller measures a section that grows with the count, so the counts
/// that fit are a prefix of the range. The search gallops up from `floor` and
/// bisects the last step, so it takes logarithmically many measurements and
/// each stays near the answer: a measurement costs what its section weighs, and
/// the answer usually sits far below `ceiling`.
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

/// The head of one turn, under `budget`, followed by the address of the whole.
fn cut_newest_turn(
    blocks: &[TurnBlock<'_>],
    index: usize,
    budget: usize,
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> String {
    let mut head = String::from("## Recent\n\n");
    head.push_str(&render_gap_markers(&[index], blocks.len(), chat_uri));
    let marker = format!(
        "\n_Turn {} continues → `{chat_uri}?offset={index}&limit=1`._\n\n",
        index + 1
    );
    let rendered = render_blocks(blocks, &[index], chat_uri, meta);

    // A cut prefix does not cost what the same tokens cost mid-document, so the
    // allowance is corrected against the assembled section rather than trusted.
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
                        vectors: cairn_core::tenets::evidence::vectors::vector_db(db),
                        now,
                    },
                )
                .await;
            render_thread_record(&record, &ranked)
        }
        // A seed still composes; it says the one irreplaceable section is
        // unread, and where it lives.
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
            }
        }
    }
}

/// A rendered thread record and what each of its sections weighed.
pub(crate) struct RenderedRecord {
    pub text: String,
    pub sections: RecordSections,
}

/// Render a thread's record: `## Intent` verbatim, `## Journal` under
/// [`JOURNAL_BUDGET_TOKENS`], `## Headlines` (the live lines, which the
/// insert cap holds to a screen), then `## Tenets` (awaiting a verdict under
/// [`TENET_AWAITING_BUDGET_TOKENS`], the selected ones in full under
/// [`TENET_FULL_BUDGET_TOKENS`], related tenets from other threads, and a
/// one-line index of the rest under [`TENET_INDEX_BUDGET_TOKENS`]).
///
/// Each section is measured as it is rendered, headings included, so the
/// section weights sum to the whole and a calibration can see which one grew.
pub(crate) fn render_thread_record(
    record: &ThreadRecord,
    ranked: &[RankedTenet],
) -> RenderedRecord {
    let intent = format!("## Intent\n\n{}", render_intent(&record.intent));
    let journal = format!("\n## Journal\n\n{}", render_journal(record));
    let headlines = format!("\n## Headlines\n\n{}", render_headlines(record));
    let mut tenets = render_tenets(record, ranked);
    if !tenets.is_empty() {
        // The section heading is charged to the first tenet section present.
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
    }
}

/// The intent row, copied exactly. It is the one authored section a rebuilt
/// session cannot regenerate, so it is exempt from every budget.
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

/// The journal within [`JOURNAL_BUDGET_TOKENS`]: open rows first, newest
/// first, then the newest entries in what remains. Open rows the budget or
/// the read leaves out are counted on one line with their address; a cut note
/// carries its row's.
fn render_journal(record: &ThreadRecord) -> String {
    if record.open_total == 0 && record.journal_recent.is_empty() {
        return format!("{JOURNAL_EMPTY_NOTICE}\n");
    }
    let pointer = |hidden: usize| {
        if hidden == 0 {
            String::new()
        } else {
            format!("_{hidden} more open → `{JOURNAL_OPEN_URI}`_\n")
        }
    };
    // Measured against the widest pointer this section could carry, so the
    // pointer actually rendered never pushes it past the budget.
    let reserve = format!("{}\n{JOURNAL_FULL_LINE}", pointer(record.open_total));
    let fits = |lines: &str| seed_tokens(&format!("{lines}{reserve}")) <= JOURNAL_BUDGET_TOKENS;

    let mut open = String::new();
    let mut shown = 0;
    for row in &record.journal_open {
        let candidate = format!("{open}{}", journal_line(row));
        if !fits(&candidate) {
            break;
        }
        open = candidate;
        shown += 1;
    }
    let mut recent = String::new();
    for row in &record.journal_recent {
        let candidate = format!("{recent}{}", journal_line(row));
        if fits(&format!("{open}{candidate}")) {
            recent = candidate;
        }
    }
    format!(
        "{open}{}{recent}\n{JOURNAL_FULL_LINE}",
        pointer(record.open_total.saturating_sub(shown))
    )
}

/// `- **watch** #42 · 2026-11-06 — note (refs: …)`, on one line.
fn journal_line(row: &JournalRow) -> String {
    let collapsed = row.note.split_whitespace().collect::<Vec<_>>().join(" ");
    let note = if collapsed.chars().count() > JOURNAL_NOTE_CHARS {
        let cut: String = collapsed.chars().take(JOURNAL_NOTE_CHARS).collect();
        format!("{}… (full: cairn:~/db/journal/{})", cut.trim_end(), row.id)
    } else {
        collapsed
    };
    let date = row.ts.get(..10).unwrap_or(&row.ts);
    let mut line = format!("- **{}** #{} · {date} — {note}", row.kind, row.id);
    if !row.refs.is_empty() {
        line.push_str(&format!(" (refs: {})", row.refs.join(", ")));
    }
    line.push('\n');
    line
}

/// The live headlines, newest first. Live lines past the read are counted on
/// one line with the query that lists them.
fn render_headlines(record: &ThreadRecord) -> String {
    let reader = &record.headline_reader;
    let read_through = format!("{}\n", reader.read_through_line(record.read_at));
    if record.headlines.is_empty() && record.headlines_live == 0 {
        // Past lines may all have expired; how far the reader read them still
        // says whether it knows.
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

/// `- #3 · new — line (link) · expires in 5h`, on one line: `new` until the
/// reader's cursor (the operator's, or a child's parent's) passes the line,
/// then `seen`; the expiry only within [`HEADLINE_EXPIRY_NOTICE_SECS`].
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
        // Rounded up, so a line never reads as expiring sooner than it does.
        let hours = ((row.seconds_left + 3599) / 3600).max(1);
        line.push_str(&format!(" · expires in {hours}h"));
    }
    line.push('\n');
    line
}

// ── Tenets in the record ───────────────────────────────────────────────────────

/// What the full-form tenets section may weigh. Tenets past it are still
/// listed, one line each, in the index.
pub(crate) const TENET_FULL_BUDGET_TOKENS: usize = 3_000;

/// What the awaiting-verdict list may weigh. A thread can have proposed far
/// more than a seed should carry; the oldest proposals are listed, the rest
/// counted on one line with the query that lists them.
pub(crate) const TENET_AWAITING_BUDGET_TOKENS: usize = 1_500;

/// What the one-line tenet index may weigh. The newest are listed; the older
/// ones are counted on one line with the query that lists them all.
pub(crate) const TENET_INDEX_BUDGET_TOKENS: usize = 1_500;

/// How long an index line's first sentence may run.
const TENET_INDEX_SENTENCE_CHARS: usize = 160;

/// The cosine similarity another thread's tenet needs to some piece of this
/// thread's work to be shown as related.
const RELATED_MIN_SIMILARITY: f32 = 0.5;

/// What recent evidence adds to a tenet's relevance score.
const RECENT_EVIDENCE_BOOST: f32 = 0.05;

/// What a selector ranks from.
pub(crate) struct TenetSelection<'a> {
    pub thread_id: &'a str,
    pub project_id: &'a str,
    pub project_key: &'a str,
    /// Every tenet this thread proposed, oldest first.
    pub own: &'a [TenetView],
    /// The private database holding resource vectors. Composition only reads
    /// stored vectors; it never reaches the embedding gateway.
    pub vectors: &'a LocalDb,
    pub now: i64,
}

/// One tenet a selector chose to show in full, in the order it should appear.
#[derive(Debug, Clone)]
pub(crate) struct RankedTenet {
    pub tenet: TenetView,
    /// Proposed by this thread, rather than related from another.
    pub own: bool,
}

/// Which tenets a seed shows in full, best first. The composer owns the
/// budget, the index, and the awaiting-verdict list; a selector only orders.
pub(crate) trait TenetSelector: Send + Sync {
    fn rank<'a>(
        &'a self,
        db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>>;
}

/// The thread's own approved tenets, most recently answered first.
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

/// Tenets ranked by how near they are to what the thread is working on: its
/// open child issues. The thread's own approved tenets come first, best first,
/// then its own tenets that have no vector yet in recency order; other threads'
/// approved tenets follow when they are near enough. With no vector for any
/// open child, this is [`RecencySelector`].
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
    use cairn_core::tenets::evidence::vectors::{resource_vector, tenet_vectors_for};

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
    let mut work: Vec<(cairn_core::internal::embeddings::VectorKey, Vec<f32>)> = Vec::new();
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

    let approved = cairn_core::tenets::list(
        db,
        input.project_id,
        &cairn_core::tenets::TenetFilter {
            statuses: vec![TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await?;
    // The tenets ranked: the thread's own approved ones and every other
    // thread's. Each is compared through a vector of its wording as it reads
    // now, never one left over from a wording a rewording replaced.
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

    // A piece of work is compared only with tenets embedded in its own space.
    let mut tenet_vectors: Vec<(
        cairn_core::internal::embeddings::VectorKey,
        HashMap<String, Vec<f32>>,
    )> = Vec::new();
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
                (vector.len() == other.len()).then(|| {
                    cairn_core::internal::embeddings::vector::cosine_similarity(vector, other)
                })
            })
            .reduce(f32::max)
    };
    let recent_since = input.now - cairn_core::tenets::evidence::RECENT_EVIDENCE_SECS;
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

/// The four tenet sections, each with its own heading, empty when it has
/// nothing to show. The index carries the closing address line.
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

/// `heading` and as many of `lines`, in order, as fit `budget` with the
/// overflow line, then the overflow line for the `total - shown` left out.
/// Stops at the first line that does not fit, so what is shown is always a
/// contiguous run from the front and the overflow is the rest of it.
fn bounded_section(
    heading: &str,
    lines: impl Iterator<Item = String>,
    total: usize,
    budget: usize,
    overflow: impl Fn(usize) -> String,
) -> String {
    // Measured against the widest overflow line this section could carry, so
    // the one actually rendered never pushes it past the budget.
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

/// The tenet sections: the thread's tenets awaiting a verdict under
/// [`TENET_AWAITING_BUDGET_TOKENS`], its selected tenets in full under
/// [`TENET_FULL_BUDGET_TOKENS`], related tenets from other threads in what
/// that leaves, and a one-line index of the rest under
/// [`TENET_INDEX_BUDGET_TOKENS`]. Empty for a thread with no tenets to show.
///
/// A withdrawn tenet never renders. A declined or superseded one is never in
/// the full slice, so it always lands in the index.
fn render_tenets(projection: &ThreadRecord, ranked: &[RankedTenet]) -> RenderedTenets {
    let mut out = RenderedTenets::default();
    let tenets = cairn_uri::build_project_tenets_uri(&projection.project_key);
    let thread = &projection.thread_name;

    let visible: Vec<&TenetView> = projection
        .tenets
        .iter()
        .filter(|view| view.row.status != TenetStatus::Withdrawn)
        .collect();
    // The thread's proposals awaiting a verdict, and its rewordings of
    // approved tenets awaiting one; every other section reads the wording in
    // force.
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
    // Other threads' tenets take whatever budget the thread's own leave, and
    // never reach the index, which lists only this thread's tenets.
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
        // Newest first: a long-lived thread's recent tenets are the ones its
        // current work is likeliest to touch.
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

/// A UTC calendar date, as tenets print beside a verdict.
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
            "- **#{}** rewording (proposed {}) — {}\n",
            view.row.number,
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

/// Another thread's tenet, named by the thread that proposed it.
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
    // The newest few references; the tenet's own record carries them all.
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
                    cairn_core::tenets::evidence::utc_date(evidence.evaluated_at, "%m-%d"),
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

/// The first sentence of a tenet, on one line, capped at `max` characters.
/// Unlike a turn overview a tenet carries no clock stamp to strip, and its
/// opening sentence is the claim itself, so it gets more room.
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

// ── Turn inspection ─────────────────────────────────────────────────────────

fn block_text(block: &TurnBlock<'_>) -> String {
    let mut text = String::new();
    for event in block.events.iter() {
        text.push_str(&event.data);
        text.push('\n');
    }
    text
}

/// Whether any of the turn's events names `uri` as a whole issue address.
///
/// Each payload is searched on its own. That finds exactly what a search of the
/// joined turn would, since an address never spans the newline that joins two
/// payloads, and it never copies a turn's payloads to search them.
fn block_mentions(block: &TurnBlock<'_>, uri: &str) -> bool {
    block
        .events
        .iter()
        .any(|event| mentions_uri(&event.data, uri))
}

const ISSUE_SCHEME: &str = "cairn://p/";

/// The issue addresses each turn names, among the URIs a composition asks about.
///
/// A thread asks of every turn whether it mentions each open child and each
/// marked child, and asked a URI at a time that is a search of every payload per
/// URI. A canonical issue address (`cairn://p/{project}/{number}`) is indexed
/// instead, in one pass: each occurrence of the scheme is read to the end of its
/// number, and is a mention of exactly the address it spells, which is
/// [`mentions_uri`]'s rule that a longer number names another issue. A URI of
/// any other shape is searched for as before.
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

    /// Whether turn `index` mentions `uri` as a whole issue address.
    fn names(&self, index: usize, uri: &str) -> bool {
        match self.ids.get(uri) {
            Some(id) => self.named[index].contains(id),
            None => block_mentions(&self.blocks[index], uri),
        }
    }
}

/// The project segment of a canonical issue address, `None` for any other URI.
fn canonical_issue_project(uri: &str) -> Option<&str> {
    let (project, number) = uri.strip_prefix(ISSUE_SCHEME)?.split_once('/')?;
    (!project.is_empty() && !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        .then_some(project)
}

/// The canonical issue address spelled at `at`, where `text` holds the scheme,
/// read through the whole of its number. A project segment longer than
/// `longest_project` cannot be one the caller indexed, so the read stops there
/// rather than searching an arbitrarily long tail for its slash.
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

/// Whether `haystack` names `uri` as a whole issue address.
///
/// Issue URIs are prefixes of each other (`.../339` sits inside `.../3390`), so
/// a plain substring test would attribute one child's turns to another.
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

/// The turn's own leading user message, if it has one. Later `user` events in a
/// turn are injections (attention pushes, base-branch updates), not the message
/// that started it, and Cairn's own seed and continuation events are not user
/// messages at all.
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

/// The one-line overview for a stretch of conversation: the first real sentence
/// of the message that started it.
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

/// Strip the machinery that leads a resumed turn — the `[Fri 09:12 PDT — resumed]`
/// clock stamp and any system-reminder block — then take the first sentence.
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

/// Collapse to a single trimmed line, capped so one chapter cannot outweigh the
/// range it stands in for.
fn one_line(value: &str) -> String {
    const MAX: usize = 120;
    let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= MAX {
        return collapsed;
    }
    let truncated: String = collapsed.chars().take(MAX).collect();
    format!("{}…", truncated.trim_end())
}

// ── Coordinates and children ────────────────────────────────────────────────

struct NodeCoordinates {
    base_uri: String,
    project_key: String,
    /// The owning thread, when this job is one. Threads have no issue number,
    /// so this is what the seed header names instead of an issue coordinate.
    thread_name: Option<String>,
    /// The thread's home, when the node is a thread's session or task.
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

/// Resolve the node's canonical address. Chapter URIs are only worth writing if
/// they resolve, so a job Cairn cannot address is a composition failure rather
/// than a seed full of dead links.
async fn node_coordinates(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<NodeCoordinates> {
    let base_uri = cairn_core::jobs::queries::home_uri_for_job_conn(conn, job_id)
        .await
        .ok()
        .flatten()?;
    // Every join to the issue side is optional: this composes the seed for a
    // THREAD, which owns no issue at all. Requiring one resolved to no row, so
    // composition failed with "the node has no addressable coordinates" for
    // exactly the sessions rolling compaction exists to serve.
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

// ── Census statements ──────────────────────────────────────────────────────────
//
// Every statement the census runs, each bound to the thread id alone and each
// run on its own pooled read by `thread_rows`. They start from the thread's
// children through `idx_issues_parent_thread_id` and reach every facet table by
// an index seek per child; `census_statements_seek_from_the_threads_children`
// pins those plans. Turso keeps no statistics, so left to choose it enumerates
// by walking `idx_issues_number` and drives a facet from the facet table: it
// scanned `jobs`, `merge_requests`, `prompts` and every check observation, and
// walked every event of every child's runs (cairn/6004). An index on
// `parent_thread_id` does not settle that, so these name the indexes that hold
// them to this drive.
//
// The facet statements skip merged and closed children. A resolved child renders
// as its address line alone, so its facets would be read for nothing, and
// resolved children are nearly all of a long-lived thread's (297 of 298 under
// the `main` thread on 11-04). What orders them is on their own row.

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

/// The newest execution's current top-level node attempts. Older executions
/// and replaced jobs describe superseded work, not a live status or failure.
/// CROSS JOIN keeps the child-driven order even with the current-attempt
/// predicate; the execution lookup must use its covering facts, not its snapshot.
/// A node whose job reads `running` but has no run yet is projected as
/// `not_launched`: it is claimed and nothing is executing it, whether its launch
/// is still being prepared or a restart cut it off before any run existed.
const CHILD_NODES_SQL: &str = concat!("SELECT child.id, COALESCE(j.node_name, j.uri_segment),
            CASE WHEN j.status = 'running'
                       AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id)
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

/// Oldest first, so the last write per child is its newest pull request. A
/// non-positive number is a phantom binding, not a pull request.
const CHILD_PRS_SQL: &str = concat!(
    "SELECT child.id, m.github_pr_number, m.status
       FROM issues child INDEXED BY idx_issues_parent_thread_id
       JOIN merge_requests m ON m.issue_id = child.id
      WHERE child.parent_thread_id = ?1
        AND child.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
        AND m.github_pr_number > 0
      ORDER BY m.opened_at ASC"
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

/// The thread's own questions still waiting on the operator, newest first,
/// with the open `moot_when` of each.
///
/// Scoped to the session job on purpose. A thread question's address,
/// `cairn://p/P/<thread>/questions/q-N`, resolves through the thread's one
/// session job, and segments are numbered per job, so a question on any other
/// job would be listed under an address that names a different question. A
/// rebuild or compaction opens a new session and run on the same job, which
/// this reads through.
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

/// How many open questions the seed lists before pointing at the rest.
const OPEN_QUESTIONS_CAP: usize = 10;

/// The seed's `## Questions awaiting the operator` census: each question the
/// thread asked that still waits on the operator, by URI, one line and age,
/// so a rebuilt session knows the address without restating the content.
/// Named apart from the journal's open questions, which are things the thread
/// itself holds open. Generated from live state, never authored; empty when
/// there are none.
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
            // A row with no segment has no address to point at; listing one
            // would hand the reader a URI that resolves to nothing.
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

/// Oldest first again: the newest observation of a check name replaces the
/// one before it, so each child ends with one current observation per check,
/// named by where it sits in its job's ledger and judged afterwards
/// ([`job_observation_verdicts`]). Read from `idx_check_result_observations_job`
/// alone; an observation's row carries its output tail.
///
/// [`job_observation_verdicts`]: cairn_core::internal::execution::checks_status::job_observation_verdicts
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

/// The hot half of the child activity statements: run `r`'s last-written
/// event's timestamp.
macro_rules! child_run_newest_event {
    () => {
        "(SELECT e.timestamp FROM events e INDEXED BY idx_events_run_sequence
              WHERE e.run_id = r.id
              ORDER BY e.sequence DESC LIMIT 1)"
    };
}

/// Each unresolved child run's last-written event, one row per run: one reverse
/// seek of `idx_events_run_sequence`, which has to be named, because left to choose the
/// planner takes `idx_events_run_id` and sorts the run's whole history. Events
/// are numbered as they are written, and a stamp can lag its neighbour, so this
/// can read a second behind the run's largest timestamp (2 of 40 sampled runs on
/// 11-03). The census renders this as an age, where that does not show.
/// `MAX(e.timestamp)` read every event of every run instead: 13.9 s cold for the
/// 1,223 runs under a 298-child thread on the 11-03 clone.
///
/// A run whose execution was archived has no hot events (a child reopened after
/// an earlier execution of it was archived still has those runs), so its time
/// is its catalog mapping's `last_event_at`, two primary-key seeks, ahead of the
/// hot seek. A team replica has no catalog and reads [`CHILD_ACTIVITY_HOT_SQL`].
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

/// [`CHILD_ACTIVITY_SQL`] on a database with no history catalog.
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

/// The child activity statement this database can run: a team replica has no
/// history catalog, and [`archived_run_sql`] is constant false exactly there.
///
/// [`archived_run_sql`]: cairn_core::internal::storage::events::history::archived_run_sql
fn child_activity_sql(db: &LocalDb) -> &'static str {
    if cairn_core::internal::storage::events::history::archived_run_sql(db, "r.id") == "0" {
        CHILD_ACTIVITY_HOT_SQL
    } else {
        CHILD_ACTIVITY_SQL
    }
}

/// One census statement, bound to `thread_id`, on its own pooled read. `row`
/// maps each row, `Ok(None)` skipping one the census has no use for. The
/// connection is released before the caller assembles anything from the rows.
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

/// Where one child issue stands at composition time.
///
/// Every field is read live. None of it is new state: it is the same data an
/// issue read returns, assembled into one line so a resumed thread does not have
/// to fetch five issues to learn what Cairn already knows.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ChildStatus {
    uri: String,
    title: String,
    status: String,
    /// The newest execution's top-level nodes, in creation order.
    nodes: Vec<(String, String)>,
    /// Failed current nodes remain visible when history drops its detail block.
    failures: Vec<String>,
    pr: Option<(i64, String)>,
    /// The newest verdict per check name across this child's jobs.
    /// Each check's newest observation, judged.
    checks: Vec<(
        String,
        cairn_core::internal::execution::checks_status::VerdictState,
    )>,
    unanswered_questions: i64,
    last_activity_at: Option<i64>,
    /// When the child reached its resolution, which is what orders resolved
    /// children. Its facets above are read only while it is not merged or closed.
    resolved_at: Option<i64>,
    /// The title of the report a `done` child resolved with, so the census
    /// says what the work produced without a read.
    done_report: Option<String>,
    /// One gate-census line per held execution (`exec N — held, waiting on
    /// ...`). A child whose only execution is held derives Backlog and has no
    /// nodes, so without these it would read exactly like a child nobody
    /// started.
    held: Vec<String>,
    /// One census line per gated execution that can never start (`exec N —
    /// won't start: superseded by exec M`). Detail only: such an execution
    /// is not something the child waits on, so it earns no `held` marker and
    /// does not keep a failed child live.
    wont_start: Vec<String>,
    /// Gated artifacts waiting on their approver (`execution::approvals`).
    approvals: Vec<CensusApproval>,
    /// Nodes whose turn ended without the output they owe
    /// (`execution::missing_output`). Nobody approves these; the mark says why
    /// the node stopped.
    missing_outputs: Vec<CensusMissingOutput>,
}

/// One node blocked because its turn ended without the output it owes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CensusMissingOutput {
    /// The node it holds, as the node facet names it.
    node: String,
    /// What is missing: `plan`, `create-pr`, `output`.
    what: String,
    /// When the turn that owed it ended.
    since: i64,
    /// The node was steered once for it and ended another turn without it
    /// (`execution::handoff_followup`): nothing will resume it automatically.
    unhanded: bool,
}

impl CensusMissingOutput {
    /// `no plan · 3d 2h 5m`. No `stale` and no approver: nothing is waiting on
    /// anyone, so the age alone says how long the node has been stopped.
    fn facet(&self, now: i64) -> String {
        let age =
            cairn_core::internal::clock::format_elapsed(now.saturating_sub(self.since).max(0));
        if self.unhanded {
            return format!("idle without handoff: no {} · {age}", self.what);
        }
        format!("no {} · {age}", self.what)
    }
}

/// One gated artifact a child's node waits on its approver for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CensusApproval {
    /// The node it holds, as the node facet names it.
    node: String,
    /// What waits: `plan`, `create-pr`.
    what: String,
    /// `None` when the reader approves it. The census lists a thread's own
    /// children, and a thread-parented child's gate routes to that thread's
    /// session, so the reader is the approver unless the child also has a
    /// parent issue, whose coordinator approves it instead (named by its
    /// short reference). An operator approver cannot occur for a live reader.
    approver: Option<String>,
    artifact_uri: String,
    pending_since: i64,
    /// The open deferral's clauses, rendered as a held gate's are.
    deferred_until: Option<String>,
}

impl CensusApproval {
    fn who(&self) -> &str {
        self.approver.as_deref().unwrap_or("you")
    }

    fn is_deferred(&self) -> bool {
        self.deferred_until.is_some()
    }

    /// `plan awaiting you · 3d 2h`, `plan deferred until issue … merged · 72d`,
    /// `plan awaiting you · 12d · stale`. The age uses the
    /// same formatter as `active … ago`; `stale` is factual and last, and never
    /// on a deferred gate, whose cause is its explanation.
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

/// Statuses that end an issue. A child in one of these is history: its turns may
/// be compacted into a chapter, and its census line carries no live detail.
const TERMINAL_ISSUE_STATUSES: [&str; 4] = ["merged", "closed", "done", "failed"];

impl ChildStatus {
    /// Whether this child is live work rather than history. A failed child
    /// with a held rerun is waiting on its gates, not finished: it keeps its
    /// detail lines, stays out of the resolved-history cap, and keeps its
    /// turns out of era compaction.
    fn is_open(&self) -> bool {
        !TERMINAL_ISSUE_STATUSES.contains(&self.status.as_str())
            || (self.status == "failed" && !self.held.is_empty())
    }

    /// Whether the child's resolution ended its work (merged, closed, done).
    /// Narrower than `!is_open`: a failed child is history to a seed but still
    /// something a reader of the thread's root has to act on.
    fn is_resolved(&self) -> bool {
        matches!(self.status.as_str(), "merged" | "closed" | "done")
    }

    /// The one line that addresses a child: where it lives, where it stands,
    /// what it is. Every census renders this; what a census decides is whether
    /// an open child also gets its detail block underneath.
    fn census_line(&self) -> String {
        // The held marker rides on the address line, not the detail block, so
        // a collapsed census that drops detail still says a child is held.
        let held = if self.held.is_empty() { "" } else { " · held" };
        // The collapsed census keeps the approval marker too. A gate someone
        // can act on takes precedence over one waiting on a cause.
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
        // A node stopped on a missing output is the same kind of fact again.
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
        format!(
            "- `{}` **{}**{held}{approval_marker}{blocked} · {}{report}{failure}\n",
            self.uri,
            self.status,
            one_line(&self.title)
        )
    }

    /// The facets of a live child, in the order a thread asks about them: who is
    /// working it, whether a PR is out, whether the checks are green, whether it
    /// is blocked on the user, and when it last moved. An absent facet is
    /// omitted rather than rendered empty — "no PR" is not news.
    fn detail_line(&self, now: i64) -> String {
        let mut facets: Vec<String> = Vec::new();
        if !self.nodes.is_empty() {
            facets.push(
                self.nodes
                    .iter()
                    .map(|(name, status)| {
                        // A node whose gated artifact waits is not running,
                        // whatever its job row says: it gets its own glyph.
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
        if let Some(checks) = self.check_summary() {
            facets.push(checks);
        }
        // Blocked on the user: approvals first, then questions.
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
                // Sub-minute precision is noise here for the same reason it is at
                // a turn boundary: it implies accuracy nothing acts on.
                false => "active just now".to_string(),
            });
        }
        facets.join(" · ")
    }

    /// Check state as a count plus the names that are red, because the count
    /// alone tells a thread something is wrong without telling it what.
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

/// Render the census. Open children carry their full detail line; a terminal
/// child collapses to one line, because its detail is history and the table of
/// contents below already addresses it. Without that asymmetry a thread with
/// forty merged children would pay two lines each, forever, for state nothing
/// acts on.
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

/// A child's address line, and with `detail` the live-state block beneath it.
fn census_entry(child: &ChildStatus, now: i64, detail: bool) -> String {
    let mut out = child.census_line();
    if !detail {
        return out;
    }
    let facets = child.detail_line(now);
    if !facets.is_empty() {
        out.push_str(&format!("  {facets}\n"));
    }
    // The one census facet that is an action for the reader: the address to
    // confirm, so approving is a copy rather than a read.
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

/// Live children in the order a reader picks one up: the work that moved last
/// first. The sort is stable, so children with no recorded activity keep issue
/// order after every child that has some.
fn most_recently_active_first(children: &mut [&ChildStatus]) {
    children.sort_by_key(|child| std::cmp::Reverse(child.last_activity_at));
}

/// Which of a thread's children its root read lists: the `children` query key
/// on `cairn://p/{project}/{name}`. Both the children census and the child
/// branch table follow it, so the two sections always describe one set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ChildSelection {
    /// Unresolved children only; resolved ones fold into a count line.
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

    /// The same selection as a predicate over an `issues` row aliased `i`.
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

/// The `## Children` section of a thread's root read, from the same census a
/// rebuilt thread session is seeded with.
///
/// The root is a jumping-off point, not a history: by default it lists the
/// unresolved children with their live detail, most recently active first, and
/// counts the resolved ones on one line whose address lists them. A long-lived
/// thread's resolved children outnumber its live ones by hundreds.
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

/// Assemble every child issue's live status.
///
/// Each statement takes its own pooled read, so a thread's whole census is never
/// one snapshot: a child's line can be a moment newer than the list it sits in,
/// which a census read live at composition already allows. Its cost follows one
/// row per child and the unresolved children's work, not the size of the tables
/// it reads.
///
/// Enumerating the children is strict: a census that silently omits one is the
/// staleness this block exists to remove. Enriching them is best-effort — a
/// facet that cannot be read is left off the line, which is what the renderer
/// does for a facet that simply does not exist.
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
    // A child that also has a parent issue is approved by that issue's
    // coordinator, not by the reading thread.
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
    for (id, uri, title, status, approver, resolved_at, done_report) in enumerated {
        if let Some(approver) = approver {
            approvers.insert(id.clone(), approver);
        }
        at.insert(id, children.len());
        let done_report = done_report.filter(|_| status == "done");
        children.push(ChildStatus {
            uri,
            title,
            status,
            nodes: Vec::new(),
            failures: Vec::new(),
            pr: None,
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
    // A merged or closed child's resolution already ended its work; a gated
    // execution or artifact left on it is not something to wait on, and its
    // history line already says the child is done.
    let unresolved: Vec<String> = at
        .iter()
        .filter(|(_, index)| !children[**index].is_resolved())
        .map(|(id, _)| id.clone())
        .collect();
    if unresolved.is_empty() {
        return Ok(children);
    }

    // Held executions are read strictly, like the enumeration itself: a held
    // child produces no attention on its own, so the census line is the only
    // place a thread learns it is waiting.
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

    // Nodes stopped on a missing output: a seek of blocked top-level jobs,
    // then each one's facts. Best-effort like the facets below.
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

    // Gated artifacts waiting on their approver: one keyed read, index-only on
    // artifacts. Best-effort like the facets below.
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

    // The facets are best-effort: a facet that cannot be read leaves its
    // field empty rather than failing the census, and a row missing a field
    // the line needs is skipped.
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
                // The node rows have released their connection. Read only this
                // failed job's bounded evidence on a separate short pooled read,
                // never an issue-wide scan of snapshot-carrying executions.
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
        Ok(match (row.text(0), row.opt_i64(1), row.text(2)) {
            (Ok(issue_id), Ok(Some(number)), Ok(status)) => Some((issue_id, number, status)),
            _ => None,
        })
    })
    .await
    .unwrap_or_default();
    for (issue_id, number, status) in prs {
        if let Some(child) = at.get(&issue_id).map(|index| &mut children[*index]) {
            child.pr = Some((number, status));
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
    // Each child's newest observation per check, then each judged once.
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

    // Last activity is the newest event under the child, not `issues.updated_at`:
    // patching an issue's labels is not the work moving.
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

// ── Non-thread seeds ───────────────────────────────────────────────────────────

/// Framing for the pointers. The plan state lives in these documents and not in
/// the seed, so the seed says so rather than letting a turn below stand in for it.
const WORKING_DOCUMENTS_NOTICE: &str =
    "_Your plan state lives in these, not in this seed. Re-read them before acting._";

const EARLIER_TURNS_NOTICE: &str = "_One line per stretch of conversation, each starting where a message reached you, with the address that reads it in full. Read a range only when it bears on what you are doing now: re-reading costs more than it saves unless the range is load-bearing._";

/// The share of a node seed's budget, in percent, the table of contents may
/// claim from the verbatim window once the whole history no longer fits. The
/// newest turns are the one part of a seed no address carries as cheaply, so
/// they keep the rest.
const NODE_TOC_SHARE: usize = 25;

/// Compose the seed a non-thread node's rebuilt session starts from: pointers to
/// its working documents, a table of contents of the turns that did not fit, and
/// the newest turns verbatim, all within `budget_tokens` as [`seed_tokens`]
/// measures it.
///
/// An issue's node has an objective and an ending, but one that lives long — a
/// coordinator running for days — accumulates history exactly as a thread does,
/// and a seed that carries all of it opens the next session as full as the one
/// it replaced. A node has no record, eras, or children, and nothing here persists:
/// every composition reads the transcript afresh, so the table of contents is
/// derived each time rather than carried between generations.
///
/// `Ok(None)` when no transcript rows could be loaded. That is not evidence of an
/// empty history, so the caller settles it with a direct count.
pub(crate) async fn compose_node_seed(
    db: &LocalDb,
    job: &cairn_core::db_records::DbJob,
    budget_tokens: usize,
) -> Result<Option<NodeSeed>, String> {
    // As in the thread composer: no connection outlives the small reads.
    let events = load_job_events_ordered(db, &job.id)
        .await
        .map_err(|error| {
            format!("Cannot compose a seed: the transcript could not be read: {error}")
        })?;
    if events.is_empty() {
        return Ok(None);
    }

    let job_id = job.id.clone();
    let (coordinates, artifacts) = read_resource(db, move |conn| {
        Box::pin(async move {
            let coordinates = node_coordinates(conn, &job_id).await;
            let artifacts = artifact_names(conn, &job_id, None)
                .await
                .map_err(|error| format!("Failed to list this node's artifacts: {error}"))?;
            Ok((coordinates, artifacts))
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
        // Every node that can run resolves a home URI, so this is a job Cairn
        // cannot address canonically. Its agent can still reach its own
        // documents and transcript relative to itself.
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
    let documents = render_working_documents(coordinates.as_ref(), &home, &artifacts);
    let blocks = group_turn_blocks(&events);
    Ok(Some(compose_node_body(
        budget_tokens,
        &documents,
        &blocks,
        &chat_uri,
        &meta,
    )))
}

/// The documents, pointers, and turns of a node seed, fitted to `budget`.
fn compose_node_body(
    budget: usize,
    documents: &str,
    blocks: &[TurnBlock<'_>],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> NodeSeed {
    let available = budget.saturating_sub(seed_tokens(documents));
    // A history that fits whole needs no table of contents, and holding a share
    // open for one would drop turns to protect space nothing uses.
    let whole = bounded_recent(blocks, available, chat_uri, meta, usize::MAX);
    let (recent, toc) = if whole.selected.first() == Some(&0) {
        (whole, String::new())
    } else {
        let recent = bounded_recent(
            blocks,
            available - available * NODE_TOC_SHARE / 100,
            chat_uri,
            meta,
            usize::MAX,
        );
        let toc = earlier_turns(
            blocks,
            recent_start(&recent, blocks.len()),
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
        };
    }

    // Sections measured apart do not quite sum to the whole, and pointers past
    // the budget leave nothing to apportion. The table of contents collapses to
    // the one line that addresses all of it, and a tokenizer cut is the last
    // boundary, so no input shape produces an over-budget seed.
    let toc = earlier_turns(blocks, recent_start(&recent, blocks.len()), chat_uri, 0);
    let mut body = format!("{documents}{toc}{}", recent.section);
    if seed_tokens(&body) > budget {
        body.truncate(seed_cut(&body, budget));
    }
    NodeSeed {
        content: body,
        verbatim,
    }
}

fn recent_start(recent: &BoundedRecent, total: usize) -> usize {
    recent.selected.first().copied().unwrap_or(total)
}

/// The table of contents for turns `0..end`, fitted to `budget`.
///
/// The chapters are the thread planner's, with nothing marked and nothing open,
/// so every turn below `end` lands in exactly one stretch bounded where a message
/// reached the agent. The newest stretches render one line each; everything older
/// collapses into the single marker that addresses it.
fn earlier_turns(blocks: &[TurnBlock<'_>], end: usize, chat_uri: &str, budget: usize) -> String {
    if end == 0 {
        return String::new();
    }
    let entries: Vec<TocEntry> = plan_chapters(blocks, &[], &[], &[], end, &Mentions::none(blocks))
        .chapters
        .iter()
        .map(|chapter| build_entry(chapter, blocks, &[], chat_uri))
        .collect();

    // The most entries that fit, as the collapsed census is fitted. Only a
    // measured candidate is accepted.
    let best = largest_fitting(0, entries.len(), |take| {
        seed_tokens(&render_earlier_turns(&entries, take, end, chat_uri)) <= budget
    });
    render_earlier_turns(&entries, best, end, chat_uri)
}

/// The newest `take` of `entries`, after one marker for every turn older than
/// them. `entries` cover `0..end` contiguously.
fn render_earlier_turns(entries: &[TocEntry], take: usize, end: usize, chat_uri: &str) -> String {
    let mut out = String::from("## Earlier turns\n\n");
    out.push_str(EARLIER_TURNS_NOTICE);
    out.push_str("\n\n");
    let kept = &entries[entries.len() - take..];
    let collapsed_end = kept
        .first()
        .map_or(end, |entry| entry.start_block.max(0) as usize);
    if collapsed_end > 0 {
        out.push_str(&omitted_range_marker(0, collapsed_end, chat_uri));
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

/// Where the node's own working documents are: the issue (or thread) it serves,
/// its todos, and every artifact it has written.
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

/// The names of a node's artifacts. With `unchanged_since`, only those whose
/// every version was written and last updated before it: a document revised
/// after a replacement's cut may carry the replaced exchange's content.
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
    use cairn_core::internal::storage::migrated_test_db;

    const THREAD_JOB: &str = "job-thread";
    const DONE_CHILD: &str = "cairn://p/prj/20";
    const OPEN_CHILD: &str = "cairn://p/prj/21";

    /// Composition time for every test. The fixture's newest event is at 141, so
    /// a child's last activity reads as a couple of hours old.
    const NOW: i64 = 10_000;

    /// The era fold as it was written before the scan: weigh the whole live
    /// history, then take from the oldest turn.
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
            &cairn_core::threads::db_store::ThreadDbCensus {
                tables,
                bytes: 0,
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
        use cairn_core::tenets::{AnswerSource, TenetRow};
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
                cairn_core::tenets::Verdict::No
            } else {
                cairn_core::tenets::Verdict::Yes
            }),
            comment: None,
            answered_by: None,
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

    /// A thread that has proposed hundreds of tenets — post-monitor's shape —
    /// carries a bounded tenet section, and says how many it left out and
    /// where they are. Without the caps this renders every one of them.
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
        // The newest unshown tenet leads the index.
        assert!(
            index.contains(&format!("- #{} · approved · ", 520 - shown_full)),
            "{index}"
        );

        // The section weights account for the whole record, tenet by section.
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
    fn declined_and_superseded_tenets_always_land_in_the_index_and_withdrawn_never_render() {
        let rendered = render_tenets(vec![
            tenet(1, TenetStatus::Superseded, "Old rule"),
            tenet(2, TenetStatus::Declined, "Rejected idea"),
            tenet(3, TenetStatus::Withdrawn, "Withdrawn idea"),
        ]);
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
        let journal = render_journal(&record);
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
        let dir = tempfile::tempdir().unwrap();
        let store = cairn_core::threads::db_store::open_path(dir.path().join("headlines.db"))
            .await
            .unwrap();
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
        let (headlines, live) = cairn_core::threads::record::read_headlines(&store)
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

    /// A thread with fourteen turns: four old ones behind the recency window,
    /// then ten recent. Of the four old turns, one is plain conversation, two
    /// discuss a child that has since merged, and one touches a child that is
    /// still open.
    struct ThreadFixture {
        db: LocalDb,
        thread_id: String,
    }

    impl std::ops::Deref for ThreadFixture {
        type Target = LocalDb;

        fn deref(&self) -> &Self::Target {
            &self.db
        }
    }

    async fn thread_fixture(name: &str) -> ThreadFixture {
        let db = migrated_test_db(name).await;
        let thread_id = format!("seed-{}", uuid::Uuid::new_v4());
        // Redirects are keyed by thread id. Each fixture owns an id and path
        // that no parallel fixture can re-point or write into.
        cairn_core::threads::db_store::use_test_path(
            &thread_id,
            tempfile::tempdir().unwrap().keep().join("thread.db"),
        );
        // A thread mints its store at creation, before composing its seed.
        cairn_core::threads::db_store::open(&thread_id)
            .await
            .unwrap();
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-thread','p',1,'Platform thread','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('{thread_id}','p','platform','active','none',1,1);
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

        // Turn 1: plain conversation, no child in it.
        turn(&db, 1, "Shape of the executor protocol. We should settle on lease-based residency before anything else.", None).await;
        // Turns 2 and 3: one merged child, worked across two turns.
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
        // Turn 4: touches a child that has NOT resolved.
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

    /// Move the job onto a successor session, which is what makes a persisted
    /// generation applied.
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
                // Between turn 3, where the child is worked, and turn 4.
                marked_at: 35,
            },
        )
        .await
        .unwrap();
    }

    /// Patch the fixture thread's intent row, as `cairn:~/db/intent/1` does.
    async fn write_intent(thread_id: &str, intent: &str) {
        cairn_core::threads::db_store::open(thread_id)
            .await
            .unwrap()
            .execute(
                "UPDATE intent SET current_intent = ?1 WHERE id = 1",
                params![intent],
            )
            .await
            .unwrap();
    }

    /// Append one row to the fixture thread's journal.
    async fn append_journal(thread_id: &str, kind: &str, note: &str) {
        cairn_core::threads::db_store::open(thread_id)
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
    async fn a_composed_seed_uses_eras_and_a_token_budget_without_rendering_chapters() {
        let db = thread_fixture("thread-seed-compose.db").await;
        mark_done_child(&db).await;
        // A child the era mentions but whose resolution lands after the era's
        // last event: crediting it would put a later fact into this history.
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
        write_intent(
            &db.thread_id,
            "Getting the fleet onto lease-based residency.",
        )
        .await;
        append_journal(&db.thread_id, "question", "Who owns lease renewal?").await;

        // A budget the composed seed can actually honor. At 300 this fixture
        // costs more than the bound it is given, so what it demonstrated was the
        // gap that bound had rather than the policy inside it.
        let seed = compose_thread_seed_with_policy(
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
        // Not consuming the late mark is what keeps it for a later era.
        assert_eq!(seed.consumed_child_issue_ids, vec!["i-done".to_string()]);
    }

    /// Give the open child everything a live child accumulates: a running
    /// execution, a pull request, a red check beside green ones, an unanswered
    /// question, and recent activity.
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

    /// One check observation against the open child's build node. Written with an
    /// id derived from an incrementing clock so the newest verdict per check name
    /// is unambiguous.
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

    /// A failed child with a held rerun is waiting, not history: it keeps its
    /// gate lines and is never cut by the resolved-history cap, however many
    /// finished children sort ahead of it.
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

    /// A child whose planner waits on the reader to confirm its plan, its job
    /// stored `running` as cairn/4527's was. The plan was written `age` seconds
    /// before `now`; with `deferred_until` the reader deferred it on issue 22.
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

    /// A child whose planner ended its turn `age` seconds before `now` without
    /// writing its plan, its job stored `blocked`.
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

    /// cairn/5960: a planner whose turn ended without its plan is marked on
    /// the address line and in its detail, with no approver and no confirm
    /// line, because nobody can approve a plan that was never written.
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

    /// cairn/5960: the missing-output mark is read, never sent. A planner
    /// driven to Blocked through the real sweep, then read through every
    /// surface that marks it, now and a month later, produces no message, no
    /// attention push and no new turn or run (no re-prompt).
    #[tokio::test]
    async fn a_missing_output_block_sends_nothing_now_or_a_month_later() {
        use cairn_core::internal::db::DbState;
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core::internal::services::testing::TestServicesBuilder;
        use cairn_core::internal::storage::SearchIndex;
        use std::sync::Arc;

        let db = Arc::new(
            thread_fixture("thread-seed-missing-output-silent.db")
                .await
                .db,
        );
        let now = NOW + 100 * DAY;
        child_with_missing_plan(&db, now, 3600).await;
        // The sweep has not yet seen the turn end: the job still reads running.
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

        // Pin the census's reading of a latched row; the sweep's own tests cover latching.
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

    /// A check whose newest observation is no verdict is counted and named
    /// apart from both the passing and the failing ones.
    #[test]
    fn the_census_counts_and_names_unverified_checks_apart() {
        use cairn_core::internal::execution::checks_status::VerdictState;
        let child = ChildStatus {
            uri: "cairn://p/prj/23".into(),
            title: "Lint the port".into(),
            status: "active".into(),
            nodes: vec![],
            failures: vec![],
            pr: None,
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
            nodes: vec![],
            failures: vec![],
            pr: None,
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

    /// A thread child that also has a parent issue is approved by that issue's
    /// coordinator: the census names it, and offers the reader no confirm line.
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

    /// A node claimed `running` with no run is not active work: its launch is
    /// still being prepared, or a restart cut it off before any run existed.
    /// The census says it has not launched rather than drawing it running.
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
        write_intent(
            &db.thread_id,
            "Getting the fleet onto lease-based residency.",
        )
        .await;

        let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        // The live child carries every facet a thread would otherwise re-read it
        // to learn, and reads its nodes from the NEWEST execution: the failed
        // builder of the superseded attempt is not where this work stands.
        assert!(
            seed.content.contains(
                "- `cairn://p/prj/21` **active** · Lease renewal backoff\n  \
                 builder ✓ review ◐ · PR #892 open · checks 1✓ 1✗ (lint) · \
                 1 unanswered question · active 15m ago\n"
            ),
            "the live child's census line is wrong: {}",
            seed.content
        );

        // A finished child collapses to one line. Its detail is history, and the
        // table of contents below already addresses it.
        assert!(
            seed.content.contains(
                "- `cairn://p/prj/20` **merged** · Running panel for the executor fleet\n"
            ),
            "the merged child's census line is wrong: {}",
            seed.content
        );

        // The record opens the seed; the census sits between it and the eras.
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

    /// The part of a composed seed the budget governs. The record sits outside
    /// it under budgets of its own, so measuring it here would be measuring
    /// what this bound does not claim.
    fn body_below_record(content: &str) -> &str {
        // Whichever generated section comes first. Under a budget too small for
        // the census the body opens at a later header, or is empty outright.
        ["## Children", "## Eras", "## Recent"]
            .iter()
            .filter_map(|header| content.find(header))
            .min()
            .map_or("", |at| &content[at..])
    }

    /// Live open children, each carrying the facets a live child accumulates.
    /// A census line without them is not the line that costs anything.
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
        // The census is framing every rebuilt turn pays for, so an unbounded one
        // is unbounded forever. Twenty live children in full detail outweigh
        // this budget; the same twenty as one addressable line each do not.
        let db = thread_fixture("thread-seed-oversized-census.db").await;
        many_live_open_children(&db, 20).await;
        write_intent(
            &db.thread_id,
            "Getting the fleet onto lease-based residency.",
        )
        .await;

        let policy = SeedPolicy {
            budget_tokens: 1_500,
            inline_eras: 3,
        };
        let seed =
            compose_thread_seed_with_policy(&db, THREAD_JOB, NOW, policy, &WorkObserver::nothing())
                .await
                .unwrap();
        let body = body_below_record(&seed.content);

        // Measured the way production measures, not by a bytes-over-four guess.
        assert!(
            seed_tokens(body) <= policy.budget_tokens,
            "the composed seed exceeded its own budget at {} tokens:\n{body}",
            seed_tokens(body)
        );
        // Collapsing costs detail, never a child: each one still carries the URI
        // the detail is one read away at.
        for number in 100..120 {
            assert!(
                body.contains(&format!("`cairn://p/prj/{number}`")),
                "child {number} lost its address in the collapsed census:\n{body}"
            );
        }

        // Without this, a fixture that was never oversized would pass silently.
        let generous = compose_thread_seed_with_policy(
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
        // One turn carrying a large read outweighs the whole budget. The recency
        // floor would pass it straight through, and dropping it would hand the
        // thread a seed with no present in it.
        let db = thread_fixture("thread-seed-oversized-turn.db").await;
        write_intent(
            &db.thread_id,
            "Getting the fleet onto lease-based residency.",
        )
        .await;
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
        let seed =
            compose_thread_seed_with_policy(&db, THREAD_JOB, NOW, policy, &WorkObserver::nothing())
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
        // The terminal boundary, reached when the section headers that introduce
        // a seed do not themselves fit. Nothing here survives as content worth
        // reading, which is exactly why the only thing asserted is the bound: it
        // is the one property that must hold for every input, including inputs no
        // caller should ever pass.
        let db = thread_fixture("thread-seed-budget-below-framing.db").await;
        make_open_child_live(&db).await;
        write_intent(
            &db.thread_id,
            "Getting the fleet onto lease-based residency.",
        )
        .await;

        // Below the tokenizer's own message framing no string can qualify, the
        // empty one included, so the sweep starts where the claim is meaningful.
        for budget in [seed_tokens(""), 12, 30, 60, 120, 240] {
            let seed = compose_thread_seed_with_policy(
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
            // The intent is exempt, so it survives a budget that leaves nothing else.
            assert!(seed
                .content
                .contains("Getting the fleet onto lease-based residency."));
        }
    }

    #[tokio::test]
    async fn an_unmarked_child_is_never_folded_into_a_chapter() {
        // Without the terminal mark, the same turns are conversation. They may be
        // compacted as interstitial chapters, but never attributed to the child.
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

        // A rebuild opens a new session and run on the same job; the question
        // asked in the old session keeps its address in the new seed.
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

    /// Overwrite one fixture event's text with a canary.
    async fn set_event_text(db: &LocalDb, id: &str, text: &str) {
        db.execute(
            "UPDATE events SET data = ?2 WHERE id = ?1",
            params![id, serde_json::json!({ "content": text }).to_string()],
        )
        .await
        .unwrap();
    }

    /// Persist, at history revision 0 and from a session the job has left, a
    /// generation minting the given eras and carrying the given chapters.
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

    /// Install revision 1: the operator replaced turn 10's message, abandoning
    /// turns 10–14, and the corrected message runs in its own turn.
    async fn install_turn_ten_replacement(db: &LocalDb) {
        let abandoned: Vec<String> = (10..=14)
            .flat_map(|turn| [format!("ev-{turn}-user"), format!("ev-{turn}-assistant")])
            .collect();
        // The successor installation creates: its own session, run and turn,
        // with the corrected event in that run.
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

    /// A replacement rewrites history from its cut on, so an era or chapter
    /// composed before it is reused only where it ends before the first changed
    /// turn. The superseded era stays persisted as audit; the seed never shows
    /// it, the abandoned turn, or the chapter that summarized it.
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

    /// The replacement seed ends strictly before the replaced message and
    /// carries nothing the replaced exchange could have written: not an era
    /// folded over the cut, not the mutable record, not a child it created.
    #[tokio::test]
    async fn a_thread_replacement_seed_carries_only_the_prefix_and_pre_cut_context() {
        let db = thread_fixture("thread-replacement-seed.db").await;
        set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
        set_event_text(&db, "ev-12-assistant", "CANARY_ABANDONED_ANSWER").await;
        write_intent(&db.thread_id, "CANARY_INTENT written by the replaced turn").await;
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

    /// Rebuilding a correction's unproven context reads the whole active
    /// history at its installed revision: the correction once with what
    /// preceded it, nothing it replaced, no mutable record. A read at another
    /// revision is refused rather than composed.
    #[tokio::test]
    async fn a_thread_rebuilt_through_its_active_tip_carries_the_correction_once() {
        let db = thread_fixture("thread-replacement-active-tip.db").await;
        set_event_text(&db, "ev-10-user", "CANARY_TYPO").await;
        set_event_text(&db, "ev-11-assistant", "CANARY_ABANDONED_ANSWER").await;
        write_intent(&db.thread_id, "CANARY_INTENT written by the replaced turn").await;
        install_turn_ten_replacement(&db).await;
        let policy = || SeedPolicy {
            budget_tokens: 20_000,
            inline_eras: 3,
        };

        let seed = compose_replacement_thread_seed(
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
        // Authored intent and generated chapters are produced by different
        // things, so editing one must not move the other.
        let db = thread_fixture("thread-seed-intent-independence.db").await;
        mark_done_child(&db).await;
        write_intent(&db.thread_id, "FIRST INTENT").await;
        let first = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

        write_intent(&db.thread_id, "SECOND INTENT").await;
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

    /// The incident's path end to end through real publication: a placement
    /// delivered once is never re-announced by a restart, a re-application at
    /// the same position, or an unrelated note; only a changed position is.
    /// The unrelated note is itself a passive carrier obligation: it mints no
    /// push or source row and wakes nothing, the seed previews it without
    /// consuming it, and only a durable carrying event spends it, which a
    /// reverted delivery gives back for redelivery.
    #[tokio::test]
    async fn delivered_placement_is_not_republished_across_boots_or_unrelated_notes() {
        use cairn_attention::push::{self, Boundary, PushReceipt, Wake};
        use cairn_core::internal::db::DbState;
        use cairn_core::internal::execution::placement::{passive, projection::Owner};
        use cairn_core::internal::execution::queue;
        use cairn_core::internal::orchestrator::{
            attention_delivery, Orchestrator, OrchestratorBuilder,
        };
        use cairn_core::internal::services::testing::TestServicesBuilder;
        use cairn_core::internal::storage::SearchIndex;
        use std::sync::Arc;

        let fixture = thread_fixture("thread-seed-placement-once.db").await;
        let thread_id = fixture.thread_id.clone();
        let owner = Owner {
            project_id: "p".into(),
            thread_id: Some(thread_id.clone()),
        };
        let db = Arc::new(fixture.db);
        let dir = tempfile::tempdir().unwrap();
        let search = Arc::new(SearchIndex::open_or_create(dir.path().join("search")).unwrap());
        let (effect_tx, mut effects) = tokio::sync::mpsc::unbounded_channel();
        // A boot is a fresh orchestrator over the same durable state. Installing
        // fixture settings must not schedule work outside the publication under test.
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
        // One seat: x0 runs, x1 is queued 1, x2 is queued 2.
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
        // The thread's own source rows. Runs are scoped to the thread job so
        // the first boot's settlement of the queued jobs cannot race them.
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
        // Carry the one pending summary on a durable event, as a boundary
        // does, and return the rendered boundary text it carried.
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

        // Placement at 2 is published once and stamped delivered.
        assert_eq!(publish(&orch).await, 1);
        assert_eq!(pending().await, "prj/32: queued 2");
        carry(&orch, "placement-carry", 2001).await;
        assert_eq!(publish(&orch).await, 0);
        assert!(settled().await);

        // Boot: nothing is owed again, and the carrier stays acknowledged.
        orch = boot(Some(effect_tx.clone()));
        assert_eq!(publish(&orch).await, 0);
        assert!(pending().await.is_empty());
        assert!(settled().await);

        // A re-application at the unchanged position leaves only already
        // delivered placements: the empty summary settles, never stays owed.
        bump().await;
        assert_eq!(publish(&orch).await, 0);
        assert!(pending().await.is_empty());
        assert!(
            settled().await,
            "placement-only carrier regressed to pending"
        );
        assert_eq!(passive::publish_pending_summaries(&orch).await.unwrap(), 0);
        assert!(settled().await);

        // An unrelated note advances the generation as a carrier obligation:
        // the worker mints no push and no source row, and wakes nothing.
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

        // After a boot only the note is new, published once as a passive
        // summary that waits for the next event boundary.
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
        // The seed previews the owed note without consuming it.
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

        // Reverting the carrying event owes the note again without a new
        // publication, and a later boundary redelivers it.
        push::revert_delivery(&db, "note-carry").await.unwrap();
        assert_eq!(publish(&orch).await, 0);
        assert_eq!(pending().await, note);
        let recarried = carry(&orch, "note-recarry", 2003).await;
        assert!(recarried.contains(note), "{recarried}");
        assert_eq!(publish(&orch).await, 0);
        assert!(settled().await);
        assert_eq!(source_counts().await, before);
        assert!(effects.try_recv().is_err());

        // The issue ahead merges, so x2 really moves to 1: told exactly once.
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

        // Notes still replay on later generations (a separate follow-up), so
        // the last boot keeps the generation: the moved placement is not owed.
        orch = boot(Some(effect_tx.clone()));
        assert_eq!(publish(&orch).await, 0);
        assert!(pending().await.is_empty());
        assert!(settled().await);
        assert_eq!(source_counts().await, before);
        assert!(effects.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_seed_whose_rotation_failed_recomposes_identically_while_still_warm() {
        // The end-to-end shape of the retry guarantee: persistence happens
        // before rotation, so if the rotation fails the job is still on the same
        // session. The next continuation must compose exactly what the first one
        // did — same chapters, same folded marks, same size measurement — or the
        // size trigger can never select again and the thread carries its whole
        // live prefix until the one-hour expiry.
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
        // No rotation: the job stays on the session the seed was composed from.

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
        // A thread reseeds over and over, so a seed's body must not reappear
        // inside the next seed; otherwise every compaction grows the one before.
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

    /// A seed's camp line names who else is in the camp and when it was last
    /// posted to. Base camp, which every open thread is in, has no line.
    #[tokio::test]
    async fn a_camp_line_names_the_other_members_and_the_last_post() {
        let db = migrated_test_db("thread-seed-camp-line.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO threads(id, project_id, name, status, created_at, updated_at)
               VALUES ('t', 'p', 'general', 'active', 1, 1), ('d', 'p', 'devops', 'active', 2, 2);",
        )
        .await
        .unwrap();
        db.ensure_base_camp("p", 1).await.unwrap();
        let camp = db
            .write(|conn| {
                Box::pin(async move {
                    cairn_db::storage::camps::create_camp_conn(
                        conn,
                        &cairn_db::storage::camps::NewCamp {
                            project_id: "p".into(),
                            slug: "rebuild".into(),
                            title: "Rebuild".into(),
                        },
                        &cairn_core::models::CampSubject::Thread {
                            thread_id: "t".into(),
                        },
                        &[
                            cairn_core::models::CampSubject::Thread {
                                thread_id: "d".into(),
                            },
                            cairn_core::models::CampSubject::Operator,
                        ],
                        1,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        db.execute_script(format!(
            "INSERT INTO posts(project_id, camp_id, content, author_principal_json, appearance_snapshot_json, created_at)
               VALUES ('p', '{}', 'hello', '{{}}', '{{}}', unixepoch() - 7200);",
            camp.id
        ))
        .await
        .unwrap();

        let lines = camp_lines(&db, Some("t"), "cairn").await;
        assert!(
            lines.contains(
                "- `rebuild` Rebuild · with devops, operator · last post 2h ago → cairn://p/cairn/camps/rebuild"
            ),
            "{lines}"
        );
        assert!(!lines.contains("`base`"), "{lines}");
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

    // ── Relevance ranking ────────────────────────────────────────────────────────

    const RANK_NOW: i64 = 1_800_000_000;

    #[test]
    fn an_overview_skips_the_clock_stamp_and_the_system_reminder() {
        let content = "[Fri 23:19 PST — resumed after 1m]\n\n<system-reminder>noise</system-reminder>\nLand the residency lease change. Then look at the panel.";
        assert_eq!(first_sentence(content), "Land the residency lease change");
    }

    /// A project `prj` whose thread `topic` (the `projection()` thread) has a
    /// sibling thread `other`.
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
        cairn_core::internal::embeddings::queries::upsert_resource_embedding_async(
            db,
            uri,
            &cairn_core::internal::embeddings::vector::to_bytes(vector),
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

    /// An open child of `topic`, whose vector stands for the thread's work.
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
        view.evidence.push(cairn_core::tenets::TenetEvidence {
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
            // Ties #1 on similarity; recent evidence lifts it ahead.
            with_recent_evidence(tenet(4, TenetStatus::Approved, "Four"), RANK_NOW - 86_400),
            tenet(5, TenetStatus::Declined, "Five"),
        ];
        assert_eq!(
            rank_with(&db, &own).await,
            [(2, true), (4, true), (1, true), (3, true), (10, false)],
            "#11 is below the related floor; #5 is not approved"
        );

        // Old evidence is no boost, so the tie falls back to number order.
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

    /// A vector stored for wording a tenet no longer carries (an embedding of
    /// the old wording that landed after a rewording was approved) does not
    /// rank it; one of the wording in force does.
    #[tokio::test]
    async fn a_vector_of_replaced_wording_does_not_rank_a_tenet() {
        let db = relevance_db("seed-relevance-stale.db").await;
        store_vector(&db, &open_child_uri(&db).await, &[1.0, 0.0, 0.0]).await;
        other_thread_tenet(&db, 10, "Near rule").await;
        let store_for = |text: &'static str| {
            let db = &db;
            async move {
                cairn_core::internal::embeddings::queries::upsert_resource_embedding_for_text_async(
                    db,
                    "cairn://p/prj/tenets/10",
                    &cairn_core::internal::embeddings::vector::to_bytes(&[1.0, 0.0, 0.0]),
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
            cairn_core::internal::embeddings::queries::count_resource_embeddings_async(&db)
                .await
                .unwrap(),
            1
        );
    }

    // ── Non-thread seeds ──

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

    /// A coordinator on issue 7 with a `plan` artifact and `turns` turns, each a
    /// user message and an assistant reply of `body` repeated. The newest
    /// assistant reply carries `NEWEST_TURN_MARKER`.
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
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-n','job-node','i-node','running',1,1);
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
        compose_node_seed(db, &node_job(db).await, budget)
            .await
            .unwrap()
            .expect("the node has a transcript")
            .content
    }

    /// The whole history rendered at reseed fidelity, as the retired
    /// full-history digest carried it.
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

    /// Every statement the children census runs, by the name the probe and
    /// the plan pin report it under.
    const CENSUS_STATEMENTS: [(&str, &str); 6] = [
        ("children", CHILDREN_SQL),
        ("nodes", CHILD_NODES_SQL),
        ("prs", CHILD_PRS_SQL),
        ("questions", CHILD_QUESTIONS_SQL),
        ("checks", CHILD_CHECKS_SQL),
        ("activity", CHILD_ACTIVITY_SQL),
    ];

    async fn census_plan(db: &LocalDb, sql: &str) -> Vec<String> {
        cairn_core::internal::storage::query_plan(
            db,
            sql,
            vec![cairn_db::turso::Value::Text("x".into())],
        )
        .await
        .lines()
        .map(str::to_string)
        .collect()
    }

    /// Each census statement starts from the thread's children through
    /// `idx_issues_parent_thread_id` and reaches its facet table by a seek per
    /// child. Left to choose, Turso, which keeps no statistics, walked
    /// `idx_issues_number` for the enumeration and drove the facets from the
    /// facet side: full scans of `jobs`, `merge_requests`, `prompts` and
    /// `check_result_observations`, and a walk of every event of every child
    /// run, 18 s cold for a 298-child thread on the 11-04 clone (cairn/6004).
    /// The rows are the same either way, so only the plan witnesses a
    /// regression.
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
                .any(|step| cairn_core::internal::storage::plan_has_sort(step)),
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

    /// Last activity is the newest event across all of a child's runs, and an
    /// older run can hold it: two nodes of one execution run side by side.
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

    /// A resolved child renders as its address line, so no facet statement reads
    /// it: nearly all of a long-lived thread's children are resolved, and their
    /// jobs, runs and events are where a census pays. The same rows come back the
    /// moment the child is live again, which is what makes the empty answer mean
    /// "skipped" rather than "the fixture has nothing to find".
    /// A child reopened after an execution of it was archived: those runs have
    /// no hot events, and their activity time comes from the catalog instead,
    /// unchanged.
    #[tokio::test]
    async fn an_archived_child_run_keeps_its_activity_time() {
        use cairn_core::internal::storage::history_pack::testing::{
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

    /// The most recently resolved children lead the capped history, by the stamp
    /// on their own row: a merged child carries `merged_at`, a closed one
    /// `closed_at`, and a failed one only `completed_at`, which older merged and
    /// closed rows also lack.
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

    /// A job that belongs to no thread has no census to read, rather than one
    /// that fails.
    #[tokio::test]
    async fn a_job_outside_any_thread_has_an_empty_census() {
        let db = thread_fixture("thread-seed-no-thread.db").await;
        assert!(load_children(&db, None, &WorkObserver::nothing())
            .await
            .unwrap()
            .is_empty());
    }

    /// A node's replacement seed is the ordinary budgeted node shape over the
    /// exact prefix, and points only at documents no later write has touched.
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
        // Working documents, as canonical addresses the agent can re-read.
        for pointer in [
            "- Issue: `cairn://p/prj/7`".to_string(),
            format!("- Artifact `plan`: `{NODE_HOME}/plan`"),
        ] {
            assert!(seed.contains(&pointer), "missing {pointer}: {seed}");
        }
        assert!(seed.contains("NEWEST_TURN_MARKER"), "{seed}");
        // A table of contents addressing older turns by chat offset: the newest
        // of them one line each, the rest behind the one marker that reaches it.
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
        assert!(compose_node_seed(&db, &node_job(&db).await, 12_000)
            .await
            .unwrap()
            .is_none());
    }
}
