use std::collections::HashSet;

use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::internal::resource_support::values::{seed_tokens, SeedPolicy};
use cairn_core::transcripts::history::{load_job_history_reporting, HistoryMode};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::children::load::{hydrate_armed_merges, load_children};
use super::children::{collapsed_census, render_children};
use super::coordinates::{job_thread_id, job_turn_numbers, node_coordinates};
use super::eras::render_era_section;
use super::node_seed::{artifact_names, compose_node_body, render_working_documents};
use super::source::{audit_order_if_needed, reusable_eras, ActiveSource, CacheReuse};
use super::store::thread_tools_section;
use super::Orchestrator;
use crate::common::read_resource;
use crate::transcript::{
    group_turn_blocks, number_turn_blocks, prefix_rows_before, source_rows_through_end, DigestMeta,
    EventItemBoundary, EventRow,
};

const REPLACEMENT_SEED_NOTICE: &str = "_This session was rebuilt to replace an operator message. The history below ends just before that message; the corrected message follows this seed as your next input, and nothing from the exchange it replaced is carried here._";

const REPLACEMENT_RECORD_NOTICE: &str = "_The thread's record (intent, journal, headlines and tenets) is live state that may hold writes made during the replaced exchange, so this seed does not carry it. Read `cairn:~/db/intent/1` and `cairn:~/db/journal` before relying on it._";

const REPLACEMENT_EMPTY_PREFIX_NOTICE: &str =
    "## Recent\n\n_No conversation preceded the replaced message._\n";

pub(super) const REPLACEMENT_REBUILT_SEED_NOTICE: &str = "_This session was rebuilt from the active history after an operator message was replaced, because no reply showed the previous session had received it. The history below includes the corrected message and everything since; your next input follows this seed._";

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
