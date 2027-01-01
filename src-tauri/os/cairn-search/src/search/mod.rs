pub mod address;
pub mod opened;

pub mod catalog;
#[cfg(test)]
mod eval;
#[doc(hidden)]
pub mod grant;
pub mod inventory;
mod outbound;
pub(crate) mod reads;
pub mod resource;
pub mod sources;
mod thin;
mod web;

pub use run::{
    keep_tree_search, redirecting, run, with_redirect, Answer, SearchBatch, SearchPlace,
    TreeEngine, TreeSearch,
};
mod run;
mod sql;
pub mod stored;

pub use reads::{Carrier, SearchRecords};

use cairn_core::models::{Excerpt, SearchContentType, SearchFilters, SearchResult};
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, SearchIndex, SearchIndexHit};
use cairn_db::sql::IN_LIST_CHUNK;
use cairn_db::storage::address_lookup::{jobs_turn_numbers, JobTurnNumbers};
use cairn_db::turso::{Row, Value};
use cairn_embeddings::turns::{
    elapsed_ms, turn_excerpts, Decline, LaneTiming, ScoredTurn, SemanticSearch, SEMANTIC_DEADLINE,
};
use cairn_uri::{
    build_issue_messages_uri, build_issue_uri, build_node_artifact_uri, build_node_chat_turn_uri,
    build_node_chat_uri, build_project_messages_uri, build_project_uri, build_task_artifact_uri,
    build_task_chat_turn_uri, build_task_chat_uri,
};
use reads::SearchTiming;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

// WHY: a batch polls its items on one task, so index and file work done in place holds up every
// other item.
pub(crate) async fn off_task<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("Search failed: {error}"))
}

const DEFAULT_LIMIT: usize = 50;

const MAX_INDEX_LIMIT: usize = 100;

const SPAN_CANDIDATE_FACTOR: usize = 4;

const SPAN_TURN_GAP: i32 = 2;

const SPAN_TIME_GAP: i64 = 10 * 60;

const SPAN_ACCRUAL: f64 = 0.25;

const RRF_DAMPING: f64 = 60.0;

const EXCERPT_CHARS: usize = 150;

pub struct SemanticLane {
    pub db: Arc<LocalDb>,
    pub search: Arc<SemanticSearch>,
    pub embedder: Arc<dyn cairn_embeddings::Embed>,
}

impl SemanticLane {
    pub(crate) fn start(
        &self,
        query: &str,
        project_id: Option<String>,
        top_k: Option<usize>,
        deadline: Instant,
    ) -> PendingLane {
        let (db, search, embedder) = (self.db.clone(), self.search.clone(), self.embedder.clone());
        let query = query.to_string();
        PendingLane(cairn_common::task::spawn(async move {
            let mut timing = LaneTiming::default();
            let ranked = search
                .rank_turns(
                    &db,
                    embedder.as_ref(),
                    project_id.as_deref(),
                    &query,
                    top_k,
                    deadline,
                    &mut timing,
                )
                .await;
            (ranked, timing)
        }))
    }
}

pub(crate) struct PendingLane(
    tokio::task::JoinHandle<(Result<Vec<ScoredTurn>, Decline>, LaneTiming)>,
);

impl PendingLane {
    pub(crate) async fn finish(
        self,
        timing: &mut SearchTiming,
    ) -> Result<Vec<ScoredTurn>, Decline> {
        match self.0.await {
            Ok((ranked, lane)) => {
                timing.absorb(&lane);
                ranked
            }
            Err(_) => {
                timing.decline = Some(Decline::Failed);
                Err(Decline::Failed)
            }
        }
    }

    pub(crate) fn abandon(self) {
        self.0.abort();
    }
}

#[derive(Debug, Clone, Default)]
struct JobNav {
    node_segment: Option<String>,
    task_segment: Option<String>,
    thread_name: Option<String>,
    exec_seq: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct EventLocation {
    session_id: Option<String>,
    turn_seq: Option<i64>,
}

struct EventHit {
    hit: SearchIndexHit,
    turn: Option<i32>,
}

fn build_uri(
    project_key: &str,
    content_type: &SearchContentType,
    nav: Option<&JobNav>,
    issue_number: Option<i32>,
    turn_seq: Option<i32>,
) -> String {
    let issue_or_project = || {
        issue_number
            .map(|number| build_issue_uri(project_key, number))
            .unwrap_or_else(|| build_project_uri(project_key))
    };

    match content_type {
        SearchContentType::Issue | SearchContentType::Comment => issue_or_project(),
        SearchContentType::Post | SearchContentType::PostComment => "cairn://posts".to_string(),
        SearchContentType::Message => issue_number
            .map(|number| build_issue_messages_uri(project_key, number))
            .unwrap_or_else(|| build_project_messages_uri(project_key)),
        SearchContentType::Artifact => match node_coordinate(nav, issue_number) {
            Some((number, node, exec)) => match task_segment(nav) {
                Some(task) => build_task_artifact_uri(project_key, number, exec, node, task),
                None => build_node_artifact_uri(project_key, number, exec, node),
            },
            None => issue_or_project(),
        },
        SearchContentType::Event => match node_coordinate(nav, issue_number) {
            Some((number, node, exec)) => match (task_segment(nav), turn_seq) {
                (Some(task), Some(turn)) => {
                    build_task_chat_turn_uri(project_key, number, exec, node, task, turn)
                }
                (Some(task), None) => build_task_chat_uri(project_key, number, exec, node, task),
                (None, Some(turn)) => {
                    build_node_chat_turn_uri(project_key, number, exec, node, turn)
                }
                (None, None) => build_node_chat_uri(project_key, number, exec, node),
            },
            None => issue_or_project(),
        },
        SearchContentType::Tenet | SearchContentType::ThreadRow | SearchContentType::Thread => {
            build_project_uri(project_key)
        }
        SearchContentType::Notice => build_project_uri(project_key),
        SearchContentType::Request => "cairn://requests".to_string(),
        SearchContentType::Question => issue_or_project(),
        SearchContentType::Help => "cairn://help".to_string(),
        SearchContentType::DbTable => "cairn://db".to_string(),
        SearchContentType::File
        | SearchContentType::Skill
        | SearchContentType::Addon
        | SearchContentType::Agent
        | SearchContentType::Workflow
        | SearchContentType::Response
        | SearchContentType::Route => build_project_uri(project_key),
    }
}

fn node_coordinate(nav: Option<&JobNav>, issue_number: Option<i32>) -> Option<(i32, &str, i32)> {
    let nav = nav?;
    if let Some(thread_name) = nav.thread_name.as_deref() {
        return Some((0, thread_name, 0));
    }
    Some((issue_number?, nav.node_segment.as_deref()?, nav.exec_seq?))
}

fn task_segment(nav: Option<&JobNav>) -> Option<&str> {
    nav.and_then(|nav| nav.task_segment.as_deref())
}

pub async fn search_content_across(
    dbs: &cairn_core_base::db::DbState,
    query: &str,
    filters: Option<SearchFilters>,
    limits: ReadLimits,
    semantic: Option<SemanticLane>,
) -> Result<Vec<SearchResult>, String> {
    let limit = limits.limit(
        filters.as_ref().and_then(|f| f.limit),
        DEFAULT_LIMIT,
        Some(MAX_INDEX_LIMIT),
    );
    let db = &dbs.local;
    let result: Result<Vec<SearchResult>, String> = async {
        let mut projects = cairn_core_base::navigation::project_authority(db)
            .await
            .map_err(|e| e.to_string())?;
        projects.push(String::new());
        search_content_scoped(
            db,
            &dbs.search_index(),
            query,
            filters.clone(),
            limits,
            semantic,
            Some(&projects),
            &mut SearchTiming::starting_at(Instant::now()),
        )
        .await
    }
    .await;
    dbs.record_navigation_failure("content", result.as_ref().err().cloned())
        .await;
    let mut out = result.unwrap_or_default();
    out.sort_by(|a, b| {
        b.rank
            .total_cmp(&a.rank)
            .then(b.created_at.cmp(&a.created_at))
            .then(a.project_id.cmp(&b.project_id))
            .then(a.uri.cmp(&b.uri))
            .then(a.id.cmp(&b.id))
    });
    truncate_to(&mut out, limit);
    Ok(out)
}

pub async fn search_content_in_project(
    dbs: &cairn_core_base::db::DbState,
    query: &str,
    filters: SearchFilters,
) -> Result<Vec<SearchResult>, String> {
    let project = filters
        .project_id
        .clone()
        .ok_or("A project is required for scoped search")?;
    let mut results = search_content_scoped(
        &dbs.local,
        &dbs.search_index(),
        query,
        Some(filters),
        ReadLimits::Paged,
        None,
        Some(std::slice::from_ref(&project)),
        &mut SearchTiming::starting_at(Instant::now()),
    )
    .await?;
    results.retain(|result| result.project_id == project);
    Ok(results)
}

pub async fn search_content(
    db: &LocalDb,
    index: &SearchIndex,
    query: &str,
    filters: Option<SearchFilters>,
    limits: ReadLimits,
    semantic: Option<SemanticLane>,
) -> Result<Vec<SearchResult>, String> {
    search_content_scoped(
        db,
        index,
        query,
        filters,
        limits,
        semantic,
        None,
        &mut SearchTiming::starting_at(Instant::now()),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn search_content_scoped(
    db: &LocalDb,
    index: &SearchIndex,
    query: &str,
    filters: Option<SearchFilters>,
    limits: ReadLimits,
    semantic: Option<SemanticLane>,
    projects: Option<&[String]>,
    timing: &mut SearchTiming,
) -> Result<Vec<SearchResult>, String> {
    let filters = filters.unwrap_or_default();
    let limit = limits.limit(filters.limit, DEFAULT_LIMIT, Some(MAX_INDEX_LIMIT));
    let depth = candidate_limit(&filters, limit, limits);
    let candidates = SearchFilters {
        limit: depth,
        ..filters.clone()
    };

    let pending = match &semantic {
        Some(lane) if semantic_applies(&filters) => Some(lane.start(
            query,
            filters.project_id.clone(),
            depth,
            timing.started() + SEMANTIC_DEADLINE,
        )),
        Some(_) => {
            timing.decline = Some(Decline::Filtered);
            None
        }
        None => None,
    };

    let lexical_started = Instant::now();
    let hits = match projects {
        Some(projects) => index.search_in_projects(query, Some(candidates), projects),
        None => index.search(query, Some(candidates)),
    }
    .map_err(|error| format!("Search failed: {error}"))?;
    timing.lexical_ms = Some(elapsed_ms(lexical_started));

    let mut vector_hits = match pending {
        Some(pending) if hits.is_empty() => {
            pending.abandon();
            Vec::new()
        }
        Some(pending) => match pending.finish(timing).await {
            Ok(scored) => resolve_turns(db, scored, &filters, timing).await,
            Err(_) => Vec::new(),
        },
        None => Vec::new(),
    };

    if let Some(projects) = projects {
        vector_hits.retain(|hit| projects.contains(&hit.project_id));
    }
    if let Some(thread_id) = filters.thread_id.as_deref() {
        vector_hits = within_thread(index, vector_hits, thread_id).await;
    }
    let fuse_started = Instant::now();
    let enrichment = Enrichment::load(db, &hits, &vector_hits).await?;
    let mut text_lane = enrichment.rank(hits);
    let places = if vector_hits.is_empty() {
        truncate_to(&mut text_lane, limit);
        text_lane
    } else {
        fuse(text_lane, enrichment.rank(vector_hits), limit)
    };
    timing.fuse_ms = Some(elapsed_ms(fuse_started));
    Ok(places)
}

async fn within_thread(
    index: &SearchIndex,
    hits: Vec<SearchIndexHit>,
    thread_id: &str,
) -> Vec<SearchIndexHit> {
    let keys: Vec<String> = hits
        .iter()
        .map(|hit| cairn_db::storage::source_key(&hit.content_type, &hit.id))
        .collect();
    let Ok(rows) = index.document_metadata(&keys).await else {
        return Vec::new();
    };
    hits.into_iter()
        .zip(keys)
        .filter(|(_, key)| {
            rows.get(key).and_then(|row| row.thread_id.as_deref()) == Some(thread_id)
        })
        .map(|(hit, _)| hit)
        .collect()
}

pub(crate) async fn resolve_turns(
    db: &LocalDb,
    scored: Vec<ScoredTurn>,
    filters: &SearchFilters,
    timing: &mut SearchTiming,
) -> Vec<SearchIndexHit> {
    let resolve_started = Instant::now();
    let turn_ids: Vec<String> = scored.iter().map(|turn| turn.turn_id.clone()).collect();
    let coordinates = match load_turn_coordinates(db, &turn_ids).await {
        Ok(coordinates) => coordinates,
        Err(error) => {
            log::debug!("semantic search: resolving turn coordinates failed: {error}");
            timing.resolve_ms = Some(elapsed_ms(resolve_started));
            timing.decline = Some(Decline::Failed);
            return Vec::new();
        }
    };
    let excerpts = turn_excerpts(db, &turn_ids, EXCERPT_CHARS).await;
    timing.resolve_ms = Some(elapsed_ms(resolve_started));

    scored
        .into_iter()
        .filter_map(|turn| {
            let coordinate = coordinates.get(&turn.turn_id)?;
            if filters
                .issue_id
                .as_ref()
                .is_some_and(|issue| Some(issue) != coordinate.issue_id.as_ref())
            {
                return None;
            }
            if filters
                .since
                .is_some_and(|since| coordinate.created_at < since)
                || filters
                    .until
                    .is_some_and(|until| coordinate.created_at > until)
            {
                return None;
            }
            let excerpt = excerpts.get(&turn.turn_id)?;
            let key = cairn_db::storage::source_key(&SearchContentType::Event, &excerpt.event_id);
            if filters.exclude_keys.contains(&key) {
                return None;
            }
            Some(SearchIndexHit::transcript(
                excerpt.event_id.clone(),
                coordinate.project_id.clone(),
                coordinate.issue_id.clone(),
                coordinate.job_id.clone(),
                excerpt.event_type.clone(),
                Excerpt {
                    text: excerpt.text.clone(),
                    highlights: Vec::new(),
                },
                turn.similarity as f64,
                coordinate.created_at,
            ))
        })
        .collect()
}

fn fuse(
    text_lane: Vec<SearchResult>,
    vector_lane: Vec<SearchResult>,
    limit: Option<usize>,
) -> Vec<SearchResult> {
    let reciprocal = |position: usize| 1.0 / (RRF_DAMPING + position as f64 + 1.0);

    let mut fused: Vec<(f64, SearchResult)> = text_lane
        .into_iter()
        .enumerate()
        .map(|(position, result)| (reciprocal(position), result))
        .collect();

    for (position, result) in vector_lane.into_iter().enumerate() {
        let score = reciprocal(position);
        match fused
            .iter_mut()
            .find(|(_, existing)| same_place(existing, &result))
        {
            Some((existing_score, _)) => *existing_score += score,
            None => fused.push((score, result)),
        }
    }

    fused.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(b.1.created_at.cmp(&a.1.created_at))
            .then(a.1.id.cmp(&b.1.id))
    });
    let mut results: Vec<SearchResult> = fused
        .into_iter()
        .map(|(score, mut result)| {
            result.rank = score;
            result
        })
        .collect();
    truncate_to(&mut results, limit);
    results
}

fn truncate_to(rows: &mut Vec<SearchResult>, limit: Option<usize>) {
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
}

fn same_place(a: &SearchResult, b: &SearchResult) -> bool {
    if a.content_type != SearchContentType::Event || b.content_type != SearchContentType::Event {
        return false;
    }
    if a.job_id.is_none() || a.job_id != b.job_id {
        return false;
    }
    match (a.turn_start, a.turn_end, b.turn_start, b.turn_end) {
        (Some(a_start), Some(a_end), Some(b_start), Some(b_end)) => {
            b_start <= a_end + SPAN_TURN_GAP && a_start <= b_end + SPAN_TURN_GAP
        }
        _ => a.uri == b.uri,
    }
}

fn candidate_limit(
    filters: &SearchFilters,
    limit: Option<usize>,
    limits: ReadLimits,
) -> Option<usize> {
    let limit = limit?;
    if !includes_events(filters) && !includes(filters, "artifact") {
        return Some(limit);
    }
    let depth = limit.saturating_mul(SPAN_CANDIDATE_FACTOR);
    limits
        .limit(Some(depth), depth, Some(MAX_INDEX_LIMIT))
        .map(|depth| depth.max(limit))
}

fn semantic_applies(filters: &SearchFilters) -> bool {
    includes_events(filters)
        && filters.role.is_none()
        && !filters.title_only
        && filters.authored.is_none()
}

fn includes_events(filters: &SearchFilters) -> bool {
    includes(filters, "event")
}

fn includes(filters: &SearchFilters, content_type: &str) -> bool {
    filters
        .content_types
        .as_ref()
        .is_none_or(|content_types| content_types.iter().any(|named| named == content_type))
}

fn collapse_artifact_versions(results: Vec<SearchResult>) -> Vec<SearchResult> {
    let mut out: Vec<SearchResult> = Vec::with_capacity(results.len());
    let mut seen: HashMap<String, usize> = HashMap::new();
    for result in results {
        if result.content_type == SearchContentType::Artifact {
            if let Some(&index) = seen.get(&result.uri) {
                out[index].hit_count += result.hit_count;
                continue;
            }
            seen.insert(result.uri.clone(), out.len());
        }
        out.push(result);
    }
    out
}

struct Enrichment {
    project_keys: HashMap<String, String>,
    issue_info: HashMap<String, (i32, String)>,
    job_nav: HashMap<String, JobNav>,
    event_locations: HashMap<String, EventLocation>,
    turn_numbers: HashMap<String, JobTurnNumbers>,
    post_comment_parents: HashMap<String, i64>,
    message_numbers: HashMap<String, i64>,
}

impl Enrichment {
    async fn load(
        db: &LocalDb,
        text_hits: &[SearchIndexHit],
        vector_hits: &[SearchIndexHit],
    ) -> Result<Self, String> {
        let all = || text_hits.iter().chain(vector_hits.iter());
        Ok(Enrichment {
            post_comment_parents: load_post_comment_parents(
                db,
                unique(
                    all()
                        .filter(|hit| hit.content_type == SearchContentType::PostComment)
                        .map(|hit| Some(&hit.id)),
                ),
            )
            .await?,
            message_numbers: load_by_ids(
                db,
                &unique(
                    all()
                        .filter(|hit| hit.content_type == SearchContentType::Message)
                        .map(|hit| Some(&hit.id)),
                ),
                |placeholders| {
                    format!(
                        "SELECT id, number FROM messages \
                         WHERE id IN ({placeholders}) AND number IS NOT NULL"
                    )
                },
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await?,
            project_keys: load_project_keys(db, unique(all().map(|hit| Some(&hit.project_id))))
                .await?,
            issue_info: load_issue_info(db, unique(all().map(|hit| hit.issue_id.as_ref()))).await?,
            job_nav: load_job_nav(db, unique(all().map(|hit| hit.job_id.as_ref()))).await?,
            turn_numbers: load_turn_numbers(
                db,
                unique(
                    all()
                        .filter(|hit| hit.content_type == SearchContentType::Event)
                        .map(|hit| hit.job_id.as_ref()),
                ),
            )
            .await?,
            event_locations: load_event_locations(
                db,
                all()
                    .filter(|hit| hit.content_type == SearchContentType::Event)
                    .map(|hit| (hit.id.clone(), hit.job_id.clone()))
                    .collect(),
            )
            .await?,
        })
    }

    fn rank(&self, hits: Vec<SearchIndexHit>) -> Vec<SearchResult> {
        let (event_hits, other_hits): (Vec<SearchIndexHit>, Vec<SearchIndexHit>) = hits
            .into_iter()
            .partition(|hit| hit.content_type == SearchContentType::Event);

        let mut results: Vec<SearchResult> = other_hits
            .into_iter()
            .filter_map(|hit| self.single_result(hit))
            .collect();
        results.extend(self.hotspot_results(event_hits));

        results.sort_by(|a, b| {
            b.rank
                .partial_cmp(&a.rank)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(b.created_at.cmp(&a.created_at))
                .then(a.id.cmp(&b.id))
        });
        collapse_artifact_versions(results)
    }

    fn issue_context(&self, hit: &SearchIndexHit) -> (Option<i32>, Option<String>) {
        hit.issue_id
            .as_ref()
            .and_then(|id| self.issue_info.get(id))
            .map(|(number, title)| (Some(*number), Some(title.clone())))
            .unwrap_or((None, None))
    }

    fn single_result(&self, hit: SearchIndexHit) -> Option<SearchResult> {
        let project_key = if matches!(
            hit.content_type,
            SearchContentType::Post | SearchContentType::PostComment
        ) {
            None
        } else {
            Some(self.project_keys.get(&hit.project_id)?.clone())
        };
        let (issue_number, issue_title) = self.issue_context(&hit);
        let nav = hit.job_id.as_ref().and_then(|id| self.job_nav.get(id));
        let uri = match hit.content_type {
            SearchContentType::Post => format!("cairn://posts/{}", hit.id),
            SearchContentType::PostComment => {
                format!("cairn://posts/{}", self.post_comment_parents.get(&hit.id)?)
            }
            SearchContentType::Message if self.message_numbers.contains_key(&hit.id) => {
                cairn_uri::build_message_uri(
                    project_key
                        .as_deref()
                        .expect("non-post project was enriched"),
                    self.message_numbers[&hit.id] as u64,
                )
            }
            _ => build_uri(
                project_key
                    .as_deref()
                    .expect("non-post project was enriched"),
                &hit.content_type,
                nav,
                issue_number,
                None,
            ),
        };

        let (context_number, context_title) = if hit.content_type == SearchContentType::Issue {
            (None, None)
        } else {
            (issue_number, issue_title)
        };

        Some(SearchResult {
            id: hit.id,
            content_type: hit.content_type,
            project_id: hit.project_id,
            issue_id: hit.issue_id,
            job_id: hit.job_id,
            title: hit.title,
            snippet: hit.snippet.spans(),
            rank: hit.rank,
            created_at: hit.created_at,
            uri,
            issue_number: context_number,
            issue_title: context_title,
            node_segment: nav.and_then(|nav| nav.node_segment.clone()),
            task_segment: nav.and_then(|nav| nav.task_segment.clone()),
            exec_seq: nav.and_then(|nav| nav.exec_seq),
            hit_count: 1,
            turn_start: None,
            turn_end: None,
        })
    }

    fn hotspot_results(&self, hits: Vec<SearchIndexHit>) -> Vec<SearchResult> {
        let mut numbered: HashMap<String, Vec<EventHit>> = HashMap::new();
        let mut unnumbered: HashMap<(String, String), Vec<EventHit>> = HashMap::new();
        let mut loose: Vec<EventHit> = Vec::new();

        for hit in hits {
            let location = self
                .event_locations
                .get(&hit.id)
                .cloned()
                .unwrap_or_default();
            let job_id = hit.job_id.clone();
            let turn = self.turn_number(job_id.as_ref(), &location);
            let event = EventHit { hit, turn };
            match (job_id, turn, location.session_id) {
                (Some(job_id), Some(_), _) => numbered.entry(job_id).or_default().push(event),
                (Some(job_id), None, Some(session_id)) => unnumbered
                    .entry((job_id, session_id))
                    .or_default()
                    .push(event),
                _ => loose.push(event),
            }
        }

        let mut results: Vec<SearchResult> = loose
            .into_iter()
            .map(|event| vec![event])
            .chain(unnumbered.into_values())
            .filter_map(|members| self.span_result(members))
            .collect();

        for mut events in numbered.into_values() {
            events.sort_by_key(|event| event.turn.unwrap_or_default());
            let turns: Vec<(usize, i32)> = events
                .iter()
                .enumerate()
                .filter_map(|(index, event)| event.turn.map(|turn| (index, turn)))
                .collect();
            let mut spans = merge_adjacent_turns(&turns);
            spans.sort_by_key(|span| std::cmp::Reverse(span.first().copied().unwrap_or_default()));
            for span in spans {
                let members: Vec<EventHit> = span
                    .into_iter()
                    .rev()
                    .map(|index| events.remove(index))
                    .collect();
                results.extend(self.span_result(members));
            }
        }

        results
    }

    fn turn_number(&self, job_id: Option<&String>, location: &EventLocation) -> Option<i32> {
        self.turn_numbers
            .get(job_id?)?
            .number(location.session_id.as_ref()?, location.turn_seq?)
            .and_then(|number| i32::try_from(number).ok())
    }

    fn span_result(&self, mut members: Vec<EventHit>) -> Option<SearchResult> {
        let peak_index = members
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| {
                a.hit
                    .rank
                    .partial_cmp(&b.hit.rank)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .map(|(index, _)| index)?;

        let hit_count = members.len();
        let accrued: f64 = members
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != peak_index)
            .map(|(_, member)| member.hit.rank)
            .sum();
        let turns = || members.iter().filter_map(|member| member.turn);
        let turn_bounds = turns().min().zip(turns().max());

        let peak = members.swap_remove(peak_index);
        let hit = peak.hit;
        let project_key = self.project_keys.get(&hit.project_id)?.clone();
        let (issue_number, issue_title) = self.issue_context(&hit);
        let nav = hit.job_id.as_ref().and_then(|id| self.job_nav.get(id));
        let uri = build_uri(
            &project_key,
            &SearchContentType::Event,
            nav,
            issue_number,
            peak.turn,
        );

        Some(SearchResult {
            title: span_title(nav, &hit.title),
            id: hit.id,
            content_type: SearchContentType::Event,
            project_id: hit.project_id,
            issue_id: hit.issue_id,
            job_id: hit.job_id,
            snippet: hit.snippet.spans(),
            rank: hit.rank + SPAN_ACCRUAL * accrued,
            created_at: hit.created_at,
            uri,
            issue_number,
            issue_title,
            node_segment: nav.and_then(|nav| nav.node_segment.clone()),
            task_segment: nav.and_then(|nav| nav.task_segment.clone()),
            exec_seq: nav.and_then(|nav| nav.exec_seq),
            hit_count,
            turn_start: turn_bounds.map(|(start, _)| start),
            turn_end: turn_bounds.map(|(_, end)| end),
        })
    }
}

fn span_title(nav: Option<&JobNav>, event_type: &str) -> String {
    nav.and_then(|nav| {
        nav.task_segment
            .clone()
            .or_else(|| nav.node_segment.clone())
    })
    .unwrap_or_else(|| event_type.to_string())
}

fn merge_adjacent_turns(turns: &[(usize, i32)]) -> Vec<Vec<usize>> {
    let mut spans: Vec<Vec<usize>> = Vec::new();
    let mut previous: Option<i32> = None;
    for (index, turn) in turns {
        match previous {
            Some(last) if turn - last <= SPAN_TURN_GAP => {
                spans
                    .last_mut()
                    .expect("previous turn opened a span")
                    .push(*index);
            }
            _ => spans.push(vec![*index]),
        }
        previous = Some(*turn);
    }
    spans
}

fn unique<'a>(values: impl Iterator<Item = Option<&'a String>>) -> Vec<String> {
    let mut ids: Vec<String> = values.flatten().cloned().collect();
    ids.sort();
    ids.dedup();
    ids
}

async fn load_by_ids<T, F>(
    db: &LocalDb,
    ids: &[String],
    build_sql: impl Fn(&str) -> String,
    map: F,
) -> Result<HashMap<String, T>, String>
where
    F: Fn(&Row) -> Result<(String, T), DbError> + Clone + Send + 'static,
    T: Send + 'static,
{
    let mut found = HashMap::new();
    for chunk in ids.chunks(IN_LIST_CHUNK) {
        let placeholders = (1..=chunk.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
        let rows = db
            .query_all(build_sql(&placeholders), params, map.clone())
            .await
            .map_err(storage_error)?;
        found.extend(rows);
    }
    Ok(found)
}

async fn load_post_comment_parents(
    db: &LocalDb,
    ids: Vec<String>,
) -> Result<HashMap<String, i64>, String> {
    load_by_ids(
        db,
        &ids,
        |placeholders| {
            format!(
                "SELECT CAST(id AS TEXT), post_id FROM post_comments WHERE id IN ({placeholders})"
            )
        },
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
}

async fn load_project_keys(
    db: &LocalDb,
    project_ids: Vec<String>,
) -> Result<HashMap<String, String>, String> {
    load_by_ids(
        db,
        &project_ids,
        |placeholders| format!("SELECT id, key FROM projects WHERE id IN ({placeholders})"),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
}

async fn load_issue_info(
    db: &LocalDb,
    issue_ids: Vec<String>,
) -> Result<HashMap<String, (i32, String)>, String> {
    load_by_ids(
        db,
        &issue_ids,
        |placeholders| format!("SELECT id, number, title FROM issues WHERE id IN ({placeholders})"),
        |row| Ok((row.text(0)?, (row.i64(1)? as i32, row.text(2)?))),
    )
    .await
}

async fn load_job_nav(
    db: &LocalDb,
    job_ids: Vec<String>,
) -> Result<HashMap<String, JobNav>, String> {
    load_by_ids(
        db,
        &job_ids,
        |placeholders| {
            format!(
                "SELECT job.id,
                        COALESCE(parent.uri_segment, job.uri_segment),
                        CASE WHEN job.parent_job_id IS NULL THEN NULL ELSE job.uri_segment END,
                        COALESCE(exec.seq, parent_exec.seq),
                        thread.name
                   FROM jobs job
                   LEFT JOIN jobs parent ON parent.id = job.parent_job_id
                   LEFT JOIN executions exec ON exec.id = job.execution_id
                   LEFT JOIN executions parent_exec ON parent_exec.id = parent.execution_id
                   LEFT JOIN threads thread
                          ON thread.id = COALESCE(job.thread_id, parent.thread_id)
                  WHERE job.id IN ({placeholders})"
            )
        },
        |row| {
            let thread_name = row.opt_text(4)?;
            Ok((
                row.text(0)?,
                JobNav {
                    node_segment: thread_name.clone().or(row.opt_text(1)?),
                    task_segment: row.opt_text(2)?,
                    thread_name,
                    exec_seq: row.opt_i64(3)?.map(|seq| seq as i32),
                },
            ))
        },
    )
    .await
}

async fn load_turn_numbers(
    db: &LocalDb,
    job_ids: Vec<String>,
) -> Result<HashMap<String, JobTurnNumbers>, String> {
    db.read(|conn| {
        let job_ids = job_ids.clone();
        Box::pin(async move { jobs_turn_numbers(conn, &job_ids).await })
    })
    .await
    .map_err(storage_error)
}

async fn load_event_locations(
    db: &LocalDb,
    hits: Vec<(String, Option<String>)>,
) -> Result<HashMap<String, EventLocation>, String> {
    let event_ids = unique(hits.iter().map(|(id, _)| Some(id)));
    let mut locations = load_by_ids(
        db,
        &event_ids,
        |placeholders| {
            format!(
                "SELECT event.id, COALESCE(turn.session_id, event.session_id), turn.sequence
                   FROM events event
                   LEFT JOIN turns turn ON turn.id = event.turn_id
                  WHERE event.id IN ({placeholders})"
            )
        },
        |row| {
            Ok((
                row.text(0)?,
                EventLocation {
                    session_id: row.opt_text(1)?,
                    turn_seq: row.opt_i64(2)?,
                },
            ))
        },
    )
    .await?;
    let missing: Vec<&(String, Option<String>)> = hits
        .iter()
        .filter(|(id, _)| !locations.contains_key(id))
        .collect();
    if missing.is_empty() {
        return Ok(locations);
    }
    match cairn_platform::stack::off_frame(|| load_archived_event_locations(db, &missing)).await {
        Ok(archived) => locations.extend(archived),
        Err(error) => tracing::warn!(%error, "search: archived hit locations unavailable"),
    }
    Ok(locations)
}

async fn load_archived_event_locations(
    db: &LocalDb,
    hits: &[&(String, Option<String>)],
) -> Result<HashMap<String, EventLocation>, String> {
    use cairn_core_base::storage::events::history::{archived_run_sql, HistoryReader};

    let job_ids = unique(hits.iter().map(|(_, job)| job.as_ref()));
    let archived = archived_run_sql(db, "run.id");
    let runs = load_by_ids(
        db,
        &job_ids,
        |placeholders| {
            format!(
                "SELECT run.id, run.job_id FROM runs run
                  WHERE run.job_id IN ({placeholders}) AND {archived}"
            )
        },
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await?;
    if runs.is_empty() {
        return Ok(HashMap::new());
    }

    let mut reader = HistoryReader::new(db);
    let run_ids: Vec<String> = runs.keys().cloned().collect();
    reader
        .prime_runs(&run_ids)
        .await
        .map_err(|error| error.to_string())?;
    let mut placed: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
    for (run_id, job_id) in &runs {
        let wanted: Vec<String> = hits
            .iter()
            .filter(|(id, job)| job.as_ref() == Some(job_id) && !placed.contains_key(id))
            .map(|(id, _)| id.clone())
            .collect();
        if wanted.is_empty() {
            continue;
        }
        let rows = reader
            .run_events_by_id(run_id, &wanted)
            .await
            .map_err(|error| error.to_string())?;
        for row in rows {
            placed.insert(row.event.id, (row.event.session_id, row.event.turn_id));
        }
    }

    let turns = load_by_ids(
        db,
        &unique(placed.values().map(|(_, turn)| turn.as_ref())),
        |placeholders| {
            format!("SELECT id, session_id, sequence FROM turns WHERE id IN ({placeholders})")
        },
        |row| Ok((row.text(0)?, (row.opt_text(1)?, row.opt_i64(2)?))),
    )
    .await?;
    Ok(placed
        .into_iter()
        .map(|(event_id, (session_id, turn_id))| {
            let turn = turn_id.and_then(|turn| turns.get(&turn).cloned());
            let (turn_session, turn_seq) = turn.unwrap_or_default();
            (
                event_id,
                EventLocation {
                    session_id: turn_session.or(session_id),
                    turn_seq,
                },
            )
        })
        .collect())
}

#[derive(Debug, Clone)]
struct TurnCoordinate {
    project_id: String,
    issue_id: Option<String>,
    job_id: Option<String>,
    created_at: i64,
}

async fn load_turn_coordinates(
    db: &LocalDb,
    turn_ids: &[String],
) -> Result<HashMap<String, TurnCoordinate>, String> {
    load_by_ids(
        db,
        turn_ids,
        |placeholders| {
            format!(
                "SELECT turn.id, run.project_id, run.issue_id,
                        COALESCE(turn.job_id, run.job_id), turn.created_at
                   FROM turns turn
                   JOIN runs run ON run.id = turn.run_id
                  WHERE turn.id IN ({placeholders}) AND run.project_id IS NOT NULL"
            )
        },
        |row| {
            Ok((
                row.text(0)?,
                TurnCoordinate {
                    project_id: row.text(1)?,
                    issue_id: row.opt_text(2)?,
                    job_id: row.opt_text(3)?,
                    created_at: row.i64(4)?,
                },
            ))
        },
    )
    .await
}

fn storage_error(error: DbError) -> String {
    error.to_string()
}

pub(crate) async fn asking_turn_keys(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Vec<String> {
    if request.run_id.is_none() {
        return Vec::new();
    }
    let Ok((ctx, run_db)) =
        cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return Vec::new();
    };
    let Some(turn_id) =
        cairn_core::internal::authorization::current_turn_for_run(orch, &run_db, &ctx.run_id).await
    else {
        return Vec::new();
    };
    asking_turn_events(&run_db, &turn_id)
        .await
        .unwrap_or_else(|error| {
            log::debug!("search: the asking turn's events were not resolved: {error}");
            Vec::new()
        })
}

const ASKING_TURN_DEPTH: i64 = 64;

async fn asking_turn_events(db: &LocalDb, turn_id: &str) -> Result<Vec<String>, DbError> {
    db.query_all(
        format!(
            "WITH RECURSIVE asking(id, predecessor_id, start_reason, depth) AS (
                 SELECT id, predecessor_id, start_reason, 0 FROM turns WHERE id = ?1
                 UNION ALL
                 SELECT turn.id, turn.predecessor_id, turn.start_reason, asking.depth + 1
                   FROM turns turn JOIN asking ON turn.id = asking.predecessor_id
                  WHERE asking.start_reason IN
                        ('prompt_response', 'permission_response', 'retry', 'wait_resolved')
                    AND asking.depth < {ASKING_TURN_DEPTH})
             SELECT event.id FROM events event JOIN asking ON event.turn_id = asking.id"
        ),
        vec![Value::Text(turn_id.to_string())],
        |row| {
            Ok(cairn_db::storage::source_key(
                &SearchContentType::Event,
                &row.text(0)?,
            ))
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use tempfile::tempdir;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("cairn-search-content-turso.db").await
    }

    fn node_nav(segment: &str, exec_seq: i32) -> JobNav {
        JobNav {
            node_segment: Some(segment.to_string()),
            exec_seq: Some(exec_seq),
            ..Default::default()
        }
    }

    #[test]
    fn test_build_uri_message_uses_message_resources() {
        let project_uri = build_uri("test", &SearchContentType::Message, None, None, None);
        assert_eq!(project_uri, "cairn://p/test/messages");

        let issue_uri = build_uri("test", &SearchContentType::Message, None, Some(42), None);
        assert_eq!(issue_uri, "cairn://p/test/42/messages");
    }

    #[test]
    fn test_build_uri_artifact_prefers_node_artifact_when_job_navigation_exists() {
        let uri = build_uri(
            "test",
            &SearchContentType::Artifact,
            Some(&node_nav("builder-1", 3)),
            Some(42),
            None,
        );
        assert_eq!(uri, "cairn://p/test/42/3/builder-1/artifact");
    }

    #[test]
    fn test_build_uri_artifact_falls_back_when_job_navigation_missing() {
        let issue_uri = build_uri(
            "test",
            &SearchContentType::Artifact,
            Some(&JobNav {
                node_segment: Some("builder-1".to_string()),
                ..Default::default()
            }),
            Some(42),
            None,
        );
        assert_eq!(issue_uri, "cairn://p/test/42");

        let project_uri = build_uri("test", &SearchContentType::Artifact, None, None, None);
        assert_eq!(project_uri, "cairn://p/test");
    }

    #[test]
    fn test_build_uri_event_from_a_task_addresses_the_task_transcript() {
        let nav = JobNav {
            node_segment: Some("builder".to_string()),
            task_segment: Some("explore".to_string()),
            exec_seq: Some(1),
            ..Default::default()
        };
        assert_eq!(
            build_uri(
                "test",
                &SearchContentType::Event,
                Some(&nav),
                Some(42),
                Some(3)
            ),
            "cairn://p/test/42/1/builder/task/explore/chat/turn/3"
        );
        assert_eq!(
            build_uri(
                "test",
                &SearchContentType::Event,
                Some(&nav),
                Some(42),
                None
            ),
            "cairn://p/test/42/1/builder/task/explore/chat"
        );
    }

    #[test]
    fn test_build_uri_event_falls_back_when_job_navigation_missing() {
        let issue_uri = build_uri(
            "test",
            &SearchContentType::Event,
            Some(&JobNav {
                exec_seq: Some(3),
                ..Default::default()
            }),
            Some(42),
            None,
        );
        assert_eq!(issue_uri, "cairn://p/test/42");

        let project_uri = build_uri("test", &SearchContentType::Event, None, None, None);
        assert_eq!(project_uri, "cairn://p/test");
    }

    #[test]
    fn test_build_uri_event_from_a_thread_addresses_the_thread_by_name() {
        let nav = JobNav {
            node_segment: Some("general".to_string()),
            thread_name: Some("general".to_string()),
            ..Default::default()
        };
        assert_eq!(
            build_uri("test", &SearchContentType::Event, Some(&nav), None, Some(3)),
            "cairn://p/test/t/general/chat/turn/3"
        );

        let task = JobNav {
            task_segment: Some("map-settings".to_string()),
            ..nav
        };
        assert_eq!(
            build_uri("test", &SearchContentType::Event, Some(&task), None, None),
            "cairn://p/test/t/general/task/map-settings/chat"
        );
    }

    #[tokio::test]
    async fn an_archived_hit_keeps_its_conversation_location() {
        use cairn_db::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };
        let dir = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("search-archived.db"))
            .await
            .unwrap();
        let events = seed_fixture_execution(&db, "search-located").await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        let hits: Vec<(String, Option<String>)> = [&events.plain, &events.second_run]
            .into_iter()
            .map(|id| (id.clone(), Some("job-1".to_string())))
            .collect();
        let before = load_event_locations(&db, hits.clone()).await.unwrap();
        assert_eq!(
            before.get(&events.plain),
            Some(&EventLocation {
                session_id: Some("sess-1".to_string()),
                turn_seq: Some(1),
            })
        );
        assert_eq!(before.len(), 2);

        archive_for_test(&db).await;
        let hot: i64 = db
            .query_one("SELECT COUNT(*) FROM events", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(hot, 0);
        assert_eq!(load_event_locations(&db, hits).await.unwrap(), before);
    }

    #[test]
    fn adjacent_turns_merge_and_distant_turns_split() {
        let spans = merge_adjacent_turns(&[(0, 4), (1, 6), (2, 20), (3, 21)]);
        assert_eq!(spans, vec![vec![0, 1], vec![2, 3]]);
    }

    #[test]
    fn candidate_limit_over_fetches_only_when_events_can_match() {
        let events_only = SearchFilters {
            content_types: Some(vec!["event".to_string()]),
            ..Default::default()
        };
        let paged = ReadLimits::Paged;
        assert_eq!(candidate_limit(&events_only, Some(8), paged), Some(32));
        assert_eq!(
            candidate_limit(&events_only, Some(50), paged),
            Some(MAX_INDEX_LIMIT)
        );
        let whole = ReadLimits::Whole;
        assert_eq!(candidate_limit(&events_only, Some(50), whole), Some(200));
        assert_eq!(candidate_limit(&events_only, None, whole), None);

        let no_events = SearchFilters {
            content_types: Some(vec!["issue".to_string(), "comment".to_string()]),
            ..Default::default()
        };
        assert_eq!(candidate_limit(&no_events, Some(8), paged), Some(8));

        assert_eq!(
            candidate_limit(&SearchFilters::default(), Some(10), paged),
            Some(40)
        );
    }

    #[tokio::test]
    async fn search_content_returns_existing_search_result_shape() {
        const MATCHES: usize = 120;
        let db = migrated_db().await;
        let mut seed = String::from(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('workspace-1', 'Workspace', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'workspace-1', 'Project', 'proj', '/tmp/project', 1, 1);
            INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 7, 'Turso migration', 'issue body', 1, 1);
            ",
        );
        for n in 1..=MATCHES {
            seed.push_str(&format!(
                "INSERT INTO comments(id, issue_id, content, source, created_at, seq)
                  VALUES ('comment-{n}', 'issue-1', 'tantivy replacement comment', 'user', {n}, {n});"
            ));
        }
        db.execute_script(&seed).await.unwrap();

        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.apply_pending(&db).await.unwrap();
        let search = |limit: Option<usize>, limits: ReadLimits| {
            let (db, index) = (&db, &index);
            async move {
                search_content(
                    db,
                    index,
                    "tantivy",
                    Some(SearchFilters {
                        project_id: Some("project-1".to_string()),
                        issue_id: Some("issue-1".to_string()),
                        thread_id: None,
                        content_types: Some(vec!["comment".to_string()]),
                        role: None,
                        title_only: false,
                        since: None,
                        limit,
                        ..Default::default()
                    }),
                    limits,
                    None,
                )
                .await
                .unwrap()
            }
        };

        let results = search(None, ReadLimits::Whole).await;
        assert_eq!(results.len(), MATCHES);
        assert_eq!(search(Some(5), ReadLimits::Whole).await.len(), 5);
        assert_eq!(search(None, ReadLimits::Paged).await.len(), DEFAULT_LIMIT);
        assert_eq!(
            search(Some(MATCHES), ReadLimits::Paged).await.len(),
            MAX_INDEX_LIMIT
        );

        let result = results
            .iter()
            .find(|result| result.id == "comment-1")
            .unwrap();
        assert_eq!(result.id, "comment-1");
        assert_eq!(result.content_type, SearchContentType::Comment);
        assert_eq!(result.hit_count, 1);
        assert_eq!(result.turn_start, None);
        assert!(
            result
                .snippet
                .iter()
                .any(|span| span.matched && span.text == "tantivy"),
            "{:?}",
            result.snippet
        );
        assert!(result.snippet.iter().all(|span| !span.text.contains('<')));
    }

    fn span(id: &str, job: &str, turns: Option<(i32, i32)>, rank: f64) -> SearchResult {
        SearchResult {
            id: id.to_string(),
            content_type: SearchContentType::Event,
            project_id: "project-1".to_string(),
            issue_id: Some("issue-1".to_string()),
            job_id: Some(job.to_string()),
            title: "builder".to_string(),
            snippet: vec![cairn_core::models::ExcerptSpan {
                text: id.to_string(),
                matched: false,
            }],
            rank,
            created_at: 100,
            uri: format!("cairn://p/proj/12/1/{job}/chat"),
            issue_number: Some(12),
            issue_title: None,
            node_segment: Some(job.to_string()),
            task_segment: None,
            exec_seq: Some(1),
            hit_count: 1,
            turn_start: turns.map(|(start, _)| start),
            turn_end: turns.map(|(_, end)| end),
        }
    }

    #[test]
    fn an_artifacts_versions_are_one_row() {
        let version = |id: &str, rank: f64| SearchResult {
            content_type: SearchContentType::Artifact,
            uri: "cairn://p/proj/12/1/builder/artifact".to_string(),
            ..span(id, "builder", None, rank)
        };
        let other = span("turn", "builder", Some((1, 1)), 1.5);
        let rows = collapse_artifact_versions(vec![
            version("v2", 3.0),
            other,
            version("v1", 2.0),
            version("v3", 1.0),
        ]);
        let shape: Vec<(&str, usize)> = rows
            .iter()
            .map(|row| (row.id.as_str(), row.hit_count))
            .collect();
        assert_eq!(shape, [("v2", 3), ("turn", 1)]);
    }

    #[test]
    fn overlapping_spans_in_one_job_are_the_same_place() {
        assert!(same_place(
            &span("a", "job-1", Some((10, 12)), 1.0),
            &span("b", "job-1", Some((11, 14)), 1.0)
        ));
        assert!(same_place(
            &span("a", "job-1", Some((10, 12)), 1.0),
            &span("b", "job-1", Some((14, 15)), 1.0)
        ));
        assert!(!same_place(
            &span("a", "job-1", Some((10, 12)), 1.0),
            &span("b", "job-1", Some((40, 41)), 1.0)
        ));
        assert!(!same_place(
            &span("a", "job-1", Some((10, 12)), 1.0),
            &span("b", "job-2", Some((10, 12)), 1.0)
        ));
    }

    #[test]
    fn a_place_both_lanes_found_outranks_one_either_found_alone() {
        let text = vec![
            span("text-top", "job-1", Some((5, 5)), 9.0),
            span("agreed", "job-2", Some((20, 21)), 1.0),
        ];
        let vector = vec![span("agreed-vec", "job-2", Some((21, 22)), 0.8)];

        let fused = fuse(text, vector, Some(10));
        assert_eq!(fused.len(), 2);
        assert_eq!(fused[0].id, "agreed");
        assert_eq!(fused[0].snippet[0].text, "agreed");
        assert!(fused[0].rank > fused[1].rank);
    }

    #[test]
    fn a_place_only_the_semantic_lane_found_still_enters() {
        let text = vec![span("text-only", "job-1", Some((5, 5)), 9.0)];
        let vector = vec![span("vector-only", "job-9", Some((3, 4)), 0.7)];

        let fused = fuse(text, vector, Some(10));
        let mut ids: Vec<&str> = fused.iter().map(|result| result.id.as_str()).collect();
        ids.sort();
        assert_eq!(ids, vec!["text-only", "vector-only"]);
    }

    #[test]
    fn the_semantic_lane_can_outrank_a_weak_text_hit() {
        let text: Vec<SearchResult> = (0..20)
            .map(|index| {
                span(
                    &format!("stopword-{index:02}"),
                    &format!("job-{index}"),
                    Some((1, 1)),
                    1.0,
                )
            })
            .collect();
        let vector = vec![span("on-topic", "job-99", Some((3, 4)), 0.4)];

        let fused = fuse(text, vector, Some(10));
        let position = fused
            .iter()
            .position(|result| result.id == "on-topic")
            .expect("the semantic hit is in the answer");
        assert!(position < 3, "semantic hit landed at position {position}");
    }

    #[test]
    fn filters_the_semantic_lane_cannot_express_stand_it_down() {
        let base = SearchFilters {
            limit: Some(10),
            ..Default::default()
        };
        assert!(semantic_applies(&base));

        assert!(!semantic_applies(&SearchFilters {
            role: Some("user".to_string()),
            ..base.clone()
        }));
        assert!(!semantic_applies(&SearchFilters {
            title_only: true,
            ..base.clone()
        }));
        assert!(!semantic_applies(&SearchFilters {
            authored: Some(cairn_common::contract::AuthoredSearch::Operator),
            ..base.clone()
        }));
        assert!(!semantic_applies(&SearchFilters {
            content_types: Some(vec!["issue".to_string()]),
            ..base.clone()
        }));
        assert!(semantic_applies(&SearchFilters {
            issue_id: Some("issue-1".to_string()),
            since: Some(1),
            ..base
        }));
    }

    async fn seed_transcript(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('workspace-1', 'Workspace', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'workspace-1', 'Project', 'proj', '/tmp/project', 1, 1);
            INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 12, 'Search hotspots', 'issue body', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe', 'issue-1', 'project-1', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
             VALUES ('job-1', 'exec-1', 'issue-1', 'project-1', 'running', 'Builder', 'builder', 1, 1);
            INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-1', 'issue-1', 'project-1', 'job-1', 'exited', 'session-1', 1, 1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES ('turn-4', 'session-1', 'run-1', 'job-1', 4, 'done', 1, 1),
                    ('turn-5', 'session-1', 'run-1', 'job-1', 5, 'done', 2, 2),
                    ('turn-40', 'session-1', 'run-1', 'job-1', 40, 'done', 3, 3);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-1', 'run-1', 'session-1', 1, 1, 'user',
                     '{\"content\":\"what about zephyrine\"}', 1, 'turn-4'),
                    ('ev-2', 'run-1', 'session-1', 2, 2, 'assistant',
                     '{\"content\":\"quixotry is the answer\"}', 2, 'turn-5'),
                    ('ev-3', 'run-1', 'session-1', 3, 3, 'assistant',
                     '{\"content\":\"zephyrine came up again much later\"}', 3, 'turn-40');
            ",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn the_asking_turn_is_left_out_and_the_same_words_elsewhere_are_not() {
        let db = migrated_db().await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'w', 'P', 'proj', '/tmp/p', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-ask', 'p', 'running', 1, 1), ('job-other', 'p', 'running', 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-ask', 'p', 'job-ask', 'running', 's-ask', 1, 1),
                    ('run-other', 'p', 'job-other', 'exited', 's-other', 1, 1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, predecessor_id, state,
                              start_reason, created_at, updated_at)
             VALUES ('turn-earlier', 's-ask', 'run-ask', 'job-ask', 1, NULL, 'complete',
                     'initial', 1, 1),
                    ('turn-prompt', 's-ask', 'run-ask', 'job-ask', 2, 'turn-earlier', 'yielded',
                     'follow_up', 2, 2),
                    ('turn-resumed', 's-ask', 'run-ask', 'job-ask', 3, 'turn-prompt', 'running',
                     'wait_resolved', 3, 3),
                    ('turn-other', 's-other', 'run-other', 'job-other', 1, NULL, 'complete',
                     'initial', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                               created_at, turn_id)
             VALUES ('ev-earlier', 'run-ask', 's-ask', 1, 1, 'assistant',
                     '{\"content\":\"the quetzalfrond yardstick, first time round\"}', 1,
                     'turn-earlier'),
                    ('ev-prompt', 'run-ask', 's-ask', 2, 2, 'user',
                     '{\"content\":\"remember the quetzalfrond yardstick\"}', 2, 'turn-prompt'),
                    ('ev-asking', 'run-ask', 's-ask', 3, 3, 'assistant',
                     '{\"content\":\"searching for the quetzalfrond yardstick\"}', 3,
                     'turn-resumed'),
                    ('ev-other', 'run-other', 's-other', 1, 1, 'user',
                     '{\"content\":\"remember the quetzalfrond yardstick\"}', 1, 'turn-other');
            ",
        )
        .await
        .unwrap();
        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();

        let mut asking = asking_turn_events(&db, "turn-resumed").await.unwrap();
        asking.sort();
        assert_eq!(asking, ["event:ev-asking", "event:ev-prompt"]);

        let mut found: Vec<String> = index
            .search(
                "quetzalfrond yardstick",
                Some(SearchFilters {
                    exclude_keys: asking,
                    ..Default::default()
                }),
            )
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect();
        found.sort();
        assert_eq!(found, ["ev-earlier", "ev-other"]);
    }

    #[tokio::test]
    async fn adjacent_event_hits_merge_into_one_hotspot_with_a_turn_link() {
        let db = migrated_db().await;
        seed_transcript(&db).await;

        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();

        let results = search_content(
            &db,
            &index,
            "zephyrine quixotry",
            None,
            ReadLimits::Whole,
            None,
        )
        .await
        .unwrap();

        assert_eq!(results.len(), 2, "two stretches, not three events");

        let hotspot = &results[0];
        assert_eq!(hotspot.hit_count, 2);
        assert_eq!(hotspot.turn_start, Some(4));
        assert_eq!(hotspot.turn_end, Some(5));
        assert_eq!(hotspot.title, "builder");
        assert_eq!(hotspot.issue_number, Some(12));
        assert!(
            hotspot
                .uri
                .starts_with("cairn://p/proj/12/1/builder/chat/turn/"),
            "expected a turn link, got {}",
            hotspot.uri
        );

        let distant = &results[1];
        assert_eq!(distant.hit_count, 1);
        assert_eq!(distant.turn_start, Some(40));
        assert_eq!(distant.uri, "cairn://p/proj/12/1/builder/chat/turn/40");
        assert!(
            hotspot.rank > distant.rank,
            "the denser stretch must outrank the lone mention"
        );
    }

    #[tokio::test]
    async fn a_hit_in_a_later_session_links_its_job_wide_turn() {
        let db = migrated_db().await;
        seed_transcript(&db).await;
        db.execute_script(
            "
            INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-2', 'issue-1', 'project-1', 'job-1', 'exited', 'session-2', 9, 9);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES ('turn-b1', 'session-2', 'run-2', 'job-1', 1, 'done', 9, 9);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-9', 'run-2', 'session-2', 1, 9, 'assistant',
                     '{\"content\":\"vorpal blade\"}', 9, 'turn-b1');
            ",
        )
        .await
        .unwrap();

        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();

        let results = search_content(&db, &index, "vorpal", None, ReadLimits::Whole, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].uri, "cairn://p/proj/12/1/builder/chat/turn/41");
        assert_eq!(results[0].turn_start, Some(41));

        let across = search_content(
            &db,
            &index,
            "zephyrine vorpal",
            None,
            ReadLimits::Whole,
            None,
        )
        .await
        .unwrap();
        let mut spans: Vec<_> = across
            .iter()
            .map(|result| (result.turn_start, result.turn_end))
            .collect();
        spans.sort();
        assert_eq!(
            spans,
            [(Some(4), Some(4)), (Some(40), Some(41))],
            "turns either side of a session boundary are adjacent"
        );
    }

    #[tokio::test]
    async fn a_sub_agent_hit_addresses_its_task_transcript() {
        let db = migrated_db().await;
        seed_transcript(&db).await;
        db.execute_script(
            "
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
             VALUES ('job-task', 'exec-1', 'job-1', 'issue-1', 'project-1', 'running', 'Explore', 'explore', 2, 2);
            INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-task', 'issue-1', 'project-1', 'job-task', 'exited', 'session-task', 2, 2);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES ('turn-t1', 'session-task', 'run-task', 'job-task', 1, 'done', 2, 2);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-task', 'run-task', 'session-task', 1, 2, 'assistant',
                     '{\"content\":\"jabberwock findings\"}', 2, 'turn-t1');
            ",
        )
        .await
        .unwrap();

        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();

        let results = search_content(&db, &index, "jabberwock", None, ReadLimits::Whole, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].uri,
            "cairn://p/proj/12/1/builder/task/explore/chat/turn/1"
        );
        assert_eq!(results[0].node_segment.as_deref(), Some("builder"));
        assert_eq!(results[0].task_segment.as_deref(), Some("explore"));
        assert_eq!(results[0].title, "explore");
    }

    #[tokio::test]
    async fn search_content_keeps_workspace_posts_and_comments_navigable() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO posts(id, title, content, author_principal_json, appearance_snapshot_json, created_at)
             VALUES (41, 'Workspace note', 'globally searchable cairnbench', '{}', '{}', 1);
             INSERT INTO post_comments(id, post_id, content, author_principal_json, appearance_snapshot_json, created_at)
             VALUES (42, 41, 'cairnbench followup', '{}', '{}', 2);",
        )
        .await
        .unwrap();

        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();
        let results = search_content(
            &db,
            &index,
            "cairnbench",
            Some(SearchFilters {
                content_types: Some(vec!["post".to_string(), "post_comment".to_string()]),
                limit: Some(10),
                ..Default::default()
            }),
            ReadLimits::Whole,
            None,
        )
        .await
        .unwrap();

        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|result| result.project_id.is_empty()));
        assert_eq!(
            results
                .iter()
                .find(|result| result.content_type == SearchContentType::Post)
                .map(|result| result.uri.as_str()),
            Some("cairn://posts/41")
        );
        assert_eq!(
            results
                .iter()
                .find(|result| result.content_type == SearchContentType::PostComment)
                .map(|result| result.uri.as_str()),
            Some("cairn://posts/41")
        );
    }

    async fn seed_two_projects(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('workspace-1', 'Workspace', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-a', 'workspace-1', 'Alpha', 'alpha', '/tmp/alpha', 1, 1),
                    ('project-b', 'workspace-1', 'Beta', 'beta', '/tmp/beta', 1, 1);
            INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at)
             VALUES ('issue-a', 'project-a', 3, 'Alpha issue', 'body', 1, 1),
                    ('issue-b', 'project-b', 9, 'Beta issue', 'body', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-a', 'recipe', 'issue-a', 'project-a', 'running', 1, 1),
                    ('exec-b', 'recipe', 'issue-b', 'project-b', 'running', 1, 2);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
             VALUES ('job-a', 'exec-a', 'issue-a', 'project-a', 'running', 'Builder', 'builder', 1, 1),
                    ('job-b', 'exec-b', 'issue-b', 'project-b', 'running', 'Planner', 'planner', 1, 1);
            INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES ('run-a', 'issue-a', 'project-a', 'job-a', 'exited', 'session-a', 1, 1),
                    ('run-b', 'issue-b', 'project-b', 'job-b', 'exited', 'session-b', 1, 1);
            INSERT INTO comments(id, issue_id, content, source, created_at)
             VALUES ('comment-a', 'issue-a', 'a shared quixotry vocabulary', 'user', 2),
                    ('comment-b', 'issue-b', 'the same quixotry vocabulary', 'user', 3);
            ",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn batched_lookups_key_each_row_to_its_own_id_and_skip_the_absent() {
        let db = migrated_db().await;
        seed_two_projects(&db).await;

        let keys = load_project_keys(
            &db,
            vec![
                "project-a".to_string(),
                "project-b".to_string(),
                "project-gone".to_string(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(keys.len(), 2);
        assert_eq!(keys.get("project-a").map(String::as_str), Some("alpha"));
        assert_eq!(keys.get("project-b").map(String::as_str), Some("beta"));

        let issues = load_issue_info(
            &db,
            vec![
                "issue-a".to_string(),
                "issue-b".to_string(),
                "issue-gone".to_string(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(issues.len(), 2);
        assert_eq!(issues.get("issue-a"), Some(&(3, "Alpha issue".to_string())));
        assert_eq!(issues.get("issue-b"), Some(&(9, "Beta issue".to_string())));

        let nav = load_job_nav(
            &db,
            vec![
                "job-a".to_string(),
                "job-b".to_string(),
                "job-gone".to_string(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(nav.len(), 2);
        let alpha = nav.get("job-a").expect("job-a resolved");
        assert_eq!(alpha.node_segment.as_deref(), Some("builder"));
        assert_eq!(alpha.task_segment, None);
        assert_eq!(alpha.exec_seq, Some(1));
        let beta = nav.get("job-b").expect("job-b resolved");
        assert_eq!(beta.node_segment.as_deref(), Some("planner"));
        assert_eq!(beta.exec_seq, Some(2));

        let numbers = load_turn_numbers(&db, vec!["job-a".to_string(), "job-b".to_string()])
            .await
            .unwrap();
        assert_eq!(numbers["job-a"].number("session-a", 1), Some(1));
        assert_eq!(numbers["job-b"].number("session-b", 1), Some(1));
        assert_eq!(numbers["job-b"].number("session-a", 1), None);

        assert!(load_project_keys(&db, Vec::new()).await.unwrap().is_empty());
        assert!(load_issue_info(&db, Vec::new()).await.unwrap().is_empty());
        assert!(load_job_nav(&db, Vec::new()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn results_from_two_projects_each_carry_their_own_context() {
        let db = migrated_db().await;
        seed_two_projects(&db).await;

        let index_dir = tempdir().unwrap();
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();

        let results = search_content(&db, &index, "quixotry", None, ReadLimits::Whole, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 2);

        let alpha = results
            .iter()
            .find(|result| result.id == "comment-a")
            .expect("the alpha comment is a hit");
        assert_eq!(alpha.uri, "cairn://p/alpha/3");
        assert_eq!(alpha.issue_number, Some(3));
        assert_eq!(alpha.issue_title.as_deref(), Some("Alpha issue"));

        let beta = results
            .iter()
            .find(|result| result.id == "comment-b")
            .expect("the beta comment is a hit");
        assert_eq!(beta.uri, "cairn://p/beta/9");
        assert_eq!(beta.issue_number, Some(9));
        assert_eq!(beta.issue_title.as_deref(), Some("Beta issue"));
    }
}

pub(crate) fn reserve_records(orch: &cairn_core::internal::orchestrator::Orchestrator) {
    reads::reserve_ahead(orch.search_records(), &orch.db.local);
}

#[cfg(test)]
mod filing_eval;
