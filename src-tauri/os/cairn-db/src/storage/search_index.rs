use std::collections::{BTreeSet, HashMap};
use std::ops::Bound;
use std::path::Path;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

use crate::models::{SearchContentType, SearchFilters};
use serde_json::Value as JsonValue;
use tantivy::collector::{DocSetCollector, TopDocs};
use tantivy::query::{
    BooleanQuery, BoostQuery, ConstScoreQuery, FuzzyTermQuery, Occur, Query, RangeQuery, TermQuery,
};
use tantivy::schema::{
    Field, IndexRecordOption, NumericOptions, Schema, TantivyDocument, Value, STORED, STRING, TEXT,
};
use tantivy::snippet::SnippetGenerator;
use tantivy::tokenizer::TokenStream;
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, Term};

use super::{DbError, DbResult, LocalDb, RowExt};

const INDEX_WRITER_MEMORY_BUDGET: usize = 50_000_000;

/// Multiplier applied to title-field matches so a hit in the title outranks the
/// same term appearing only in the body.
const TITLE_BOOST: tantivy::Score = 2.0;

/// Multiplier on the all-tokens clause a multi-token query carries alongside its
/// per-token should-clauses (see `build_text_query`). At 1.0 a document holding
/// every token scores its tokens twice — decisively above any partial match —
/// without the clause being able to exclude a partial match outright.
const ALL_TOKENS_BOOST: tantivy::Score = 1.0;

/// How many query tokens each additional required match buys. A longer query is
/// more evidence about the topic, so the bar rises with it: two tokens require
/// one match (either word may be the topic), while a seven-word question
/// requires three. Without this, a natural-language query drowns in its own
/// filler — six low-value tokens (`what`, `did`, `we`, `about`) outscore the one
/// word that carried the meaning, no matter how rare that word is.
const TOKENS_PER_REQUIRED_MATCH: usize = 3;

/// Ceiling of the additive recency term (in BM25 score points). Kept well below
/// a single point so relevance differences dominate and recency only breaks
/// ties between near-equal scores.
const RECENCY_WEIGHT: f32 = 0.5;

/// Recency half-life in seconds (~30 days): a document this old contributes half
/// the recency bonus of a brand-new one.
const RECENCY_HALF_LIFE_SECS: f64 = 60.0 * 60.0 * 24.0 * 30.0;

#[derive(Debug, Clone)]
pub struct SearchIndexHit {
    pub id: String,
    pub content_type: SearchContentType,
    pub project_id: String,
    pub issue_id: Option<String>,
    pub job_id: Option<String>,
    /// The thread the document belongs to (see [`ThreadOwners`]).
    pub thread_id: Option<String>,
    /// Author-role facet (see `SearchFilters::role`); empty when not applicable.
    role: String,
    pub title: String,
    pub snippet: String,
    pub rank: f64,
    pub created_at: i64,
}

impl SearchIndexHit {
    /// Build a transcript hit that did not come from the text index.
    ///
    /// The semantic lane retrieves turns by vector similarity, and its hits
    /// must land in the SAME span structure as text hits before the two are
    /// fused — fusion happens at span rank, not raw hit rank. So it produces
    /// hits in this shape rather than a parallel one. `role` is the index's own
    /// filter facet and means nothing off the index, so it stays empty.
    #[allow(clippy::too_many_arguments)]
    pub fn transcript(
        id: String,
        project_id: String,
        issue_id: Option<String>,
        job_id: Option<String>,
        title: String,
        snippet: String,
        rank: f64,
        created_at: i64,
    ) -> Self {
        Self {
            id,
            content_type: SearchContentType::Event,
            project_id,
            issue_id,
            job_id,
            thread_id: None,
            role: String::new(),
            title,
            snippet,
            rank,
            created_at,
        }
    }
}

#[derive(Debug, Clone)]
struct SearchDocument {
    source_id: String,
    content_type: SearchContentType,
    project_id: String,
    issue_id: Option<String>,
    job_id: Option<String>,
    /// Set by [`ThreadOwners::tag`] after the document's source row is read.
    thread_id: Option<String>,
    role: String,
    title: String,
    body: String,
    created_at: i64,
}

#[derive(Debug, Clone)]
struct SearchOutboxEntry {
    id: String,
    source_table: String,
    source_id: String,
    content_type: SearchContentType,
    op: SearchOutboxOp,
}

struct SearchRebuildSnapshot {
    documents: Vec<SearchDocument>,
    pending_outbox_ids: Vec<String>,
}

impl SearchOutboxEntry {
    /// A [`JOB_EVENTS_OUTBOX_TABLE`] row: delete every event document of the
    /// job named by `source_id`.
    fn deletes_job_events(&self) -> bool {
        self.op == SearchOutboxOp::Delete
            && self.source_table == JOB_EVENTS_OUTBOX_TABLE
            && self.content_type == SearchContentType::Event
    }

    /// An [`ISSUE_THREAD_OUTBOX_TABLE`] row: re-tag the documents of the issue
    /// named by `source_id` and of its descendants with their current thread.
    fn retags_issue_thread(&self) -> bool {
        self.source_table == ISSUE_THREAD_OUTBOX_TABLE
    }
}

/// The outbox `source_table` of a job-scoped delete: a `delete` op of content
/// type `event` whose `source_id` is a job id removes every event document of
/// that job. Owner deletion queues it for runs whose events were archived into
/// history packs, which no hot delete trigger can name one by one.
pub const JOB_EVENTS_OUTBOX_TABLE: &str = "jobs";

/// The outbox `source_table` of a thread re-tag: an `upsert` whose `source_id`
/// is an issue id. The `search_issues_thread_edge` trigger queues one whenever
/// an issue's `parent_issue_id` or `parent_thread_id` changes, from whichever
/// write site, because that moves the thread of the issue's documents and of
/// every descendant's. The drain rewrites those documents from their stored
/// fields, so archived events move without being reconstructed.
pub const ISSUE_THREAD_OUTBOX_TABLE: &str = "issue_thread";

/// The event types the index holds.
const INDEXED_EVENT_TYPES: [&str; 4] = ["assistant", "text", "tool_result", "user"];

/// What the hot `events` table holds for an event an upsert names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HotEvent {
    /// No row: archived into a history pack, or deleted.
    Missing,
    /// A gitcoord/zstd stub that must reconstruct before it is indexed.
    Stub,
    /// The row's text is inline.
    Inline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SearchOutboxOp {
    Upsert,
    Delete,
}

#[derive(Debug, Clone, Copy)]
struct SearchFields {
    source_key: Field,
    source_id: Field,
    content_type: Field,
    project_id: Field,
    issue_id: Field,
    job_id: Field,
    thread_id: Field,
    role: Field,
    title: Field,
    body: Field,
    created_at: Field,
}

pub struct SearchIndex {
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter<TantivyDocument>>,
    // Serialize source reads through commit and acknowledgement: a stale
    // snapshot must never overwrite a newer, already-acknowledged outbox drain.
    operation_gate: tokio::sync::Mutex<()>,
    fields: SearchFields,
    needs_rebuild: AtomicBool,
}

/// Open the index writer, tolerating a directory write lock that a just-dropped
/// writer is still releasing.
///
/// Tantivy guards each index with an on-disk `.tantivy-writer.lock`. Dropping an
/// `IndexWriter` releases that lock, but its background merge thread can keep it
/// held for a few milliseconds after the owning `SearchIndex` is dropped.
/// Opening a fresh writer on the same directory immediately afterward (a reopen,
/// or two indices over one directory under the parallel test suite) then races
/// and returns `LockFailure(LockBusy)`. Retry briefly before surfacing it.
fn open_writer_with_retry(index: &Index) -> DbResult<IndexWriter<TantivyDocument>> {
    const MAX_RETRIES: u32 = 12;
    let mut attempt = 0u32;
    loop {
        match index.writer(INDEX_WRITER_MEMORY_BUDGET) {
            Ok(writer) => return Ok(writer),
            Err(tantivy::TantivyError::LockFailure(_, _)) if attempt < MAX_RETRIES => {
                attempt += 1;
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

impl SearchIndex {
    pub fn open_or_create(path: impl AsRef<Path>) -> DbResult<Self> {
        let path = path.as_ref();
        std::fs::create_dir_all(path)?;

        let schema = search_schema();
        let existed = path.join("meta.json").exists();
        let (index, needs_rebuild) = if existed {
            match Index::open_in_dir(path) {
                Ok(index) if search_fields(&index.schema()).is_ok() => (index, false),
                Err(_) => {
                    std::fs::remove_dir_all(path)?;
                    std::fs::create_dir_all(path)?;
                    (Index::create_in_dir(path, schema)?, true)
                }
                Ok(_) => {
                    std::fs::remove_dir_all(path)?;
                    std::fs::create_dir_all(path)?;
                    (Index::create_in_dir(path, schema)?, true)
                }
            }
        } else {
            (Index::create_in_dir(path, schema)?, true)
        };
        let fields = search_fields(&index.schema())?;

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        let writer = open_writer_with_retry(&index)?;

        Ok(Self {
            index,
            reader,
            writer: Mutex::new(writer),
            operation_gate: tokio::sync::Mutex::new(()),
            fields,
            needs_rebuild: AtomicBool::new(needs_rebuild),
        })
    }

    pub fn needs_rebuild(&self) -> bool {
        self.needs_rebuild.load(Ordering::SeqCst)
    }

    pub async fn rebuild(&self, db: &LocalDb) -> DbResult<usize> {
        let _operation = self.operation_gate.lock().await;
        let mut snapshot = load_rebuild_snapshot(db).await?;
        // Events are indexed separately so archived rows reconstruct from git
        // coordinates before their text is indexed (a SQL json_extract over a
        // gitcoord/zstd stub would index nothing). Live `full` events pass
        // through reconstruction untouched.
        snapshot.documents.extend(load_event_documents(db).await?);
        ThreadOwners::load_all(db)
            .await?
            .tag_all(&mut snapshot.documents);
        let indexed_count = snapshot.documents.len();

        {
            let mut writer = self.writer.lock().map_err(|error| {
                DbError::Search(format!("search writer lock poisoned: {error}"))
            })?;
            writer.delete_all_documents()?;
            for document in snapshot.documents {
                writer.add_document(self.tantivy_document(document))?;
            }
            writer.commit()?;
        }

        self.reader.reload()?;
        mark_applied(db, &snapshot.pending_outbox_ids).await?;
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(indexed_count)
    }

    /// Rebuilds the index from the source rows of EVERY supplied database.
    ///
    /// Like [`rebuild`], but collects documents from all databases BEFORE the
    /// single `delete_all_documents`, so rebuilding never drops already-applied
    /// rows that live in another open database (e.g. a team replica). Documents
    /// are URI-keyed and URIs are project-encoded, so one index serves all
    /// databases without collision.
    pub async fn rebuild_many(&self, dbs: &[std::sync::Arc<LocalDb>]) -> DbResult<usize> {
        let _operation = self.operation_gate.lock().await;
        let mut all_documents = Vec::new();
        // (database index, that database's drained outbox ids) — marked applied
        // only after the rebuild commits.
        let mut pending: Vec<(usize, Vec<String>)> = Vec::new();
        for (idx, db) in dbs.iter().enumerate() {
            let mut snapshot = load_rebuild_snapshot(db).await?;
            snapshot.documents.extend(load_event_documents(db).await?);
            ThreadOwners::load_all(db)
                .await?
                .tag_all(&mut snapshot.documents);
            pending.push((idx, snapshot.pending_outbox_ids));
            all_documents.extend(snapshot.documents);
        }
        let indexed_count = all_documents.len();

        {
            let mut writer = self.writer.lock().map_err(|error| {
                DbError::Search(format!("search writer lock poisoned: {error}"))
            })?;
            writer.delete_all_documents()?;
            for document in all_documents {
                writer.add_document(self.tantivy_document(document))?;
            }
            writer.commit()?;
        }

        self.reader.reload()?;
        for (idx, outbox_ids) in pending {
            mark_applied(&dbs[idx], &outbox_ids).await?;
        }
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(indexed_count)
    }

    pub async fn apply_pending(&self, db: &LocalDb) -> DbResult<usize> {
        self.apply_pending_scoped(db, None).await
    }

    /// Ingest only rows this database is authoritative for. Retained copies in
    /// another scope must not replace an owning replica's documents.
    pub async fn apply_pending_in_projects(
        &self,
        db: &LocalDb,
        project_ids: &[String],
    ) -> DbResult<usize> {
        self.apply_pending_scoped(db, Some(project_ids)).await
    }

    fn indexed_source_project(&self, entry: &SearchOutboxEntry) -> DbResult<Option<String>> {
        let query = if entry.deletes_job_events() {
            self.job_events_query(&entry.source_id)
        } else {
            self.exact_filter_query(
                self.fields.source_key,
                &source_key(&entry.content_type, &entry.source_id),
            )
        };
        let searcher = self.reader.searcher();
        let docs = searcher.search(query.as_ref(), &TopDocs::with_limit(1).order_by_score())?;
        docs.first()
            .map(|(_, address)| {
                let document = searcher.doc::<TantivyDocument>(*address)?;
                doc_text(&document, self.fields.project_id)
            })
            .transpose()
    }

    async fn apply_pending_scoped(
        &self,
        db: &LocalDb,
        project_ids: Option<&[String]>,
    ) -> DbResult<usize> {
        let _operation = self.operation_gate.lock().await;
        self.apply_pending_locked(db, project_ids).await
    }

    /// Query-time ingestion must not queue behind a replica snapshot rebuild.
    /// The regular background drain will apply any outbox left for later.
    pub async fn try_apply_pending_in_projects(
        &self,
        db: &LocalDb,
        project_ids: &[String],
    ) -> DbResult<usize> {
        let Ok(_operation) = self.operation_gate.try_lock() else {
            return Ok(0);
        };
        self.apply_pending_locked(db, Some(project_ids)).await
    }

    async fn apply_pending_locked(
        &self,
        db: &LocalDb,
        project_ids: Option<&[String]>,
    ) -> DbResult<usize> {
        let entries = self.pending_entries(db).await?;
        if entries.is_empty() {
            return Ok(0);
        }

        let mut prepared = Vec::with_capacity(entries.len());
        // Acknowledged without a document of their own: skipped entries, and
        // thread re-tags, which apply after the documents commit.
        let mut skipped_ids: Vec<String> = Vec::new();
        let mut retagged_issues: Vec<String> = Vec::new();
        for entry in entries {
            if entry.retags_issue_thread() {
                // Authorized by the issue row's project: the issue's own
                // document may not be indexed yet.
                let project = issue_project(db, &entry.source_id).await?;
                if project.is_some_and(|project| {
                    project_ids.is_none_or(|projects| projects.contains(&project))
                }) {
                    retagged_issues.push(entry.source_id.clone());
                }
                skipped_ids.push(entry.id);
                continue;
            }
            let document = if entry.op == SearchOutboxOp::Upsert {
                let hot_event = match entry.content_type {
                    SearchContentType::Event => Some(self.hot_event(db, &entry.source_id).await?),
                    _ => None,
                };
                match hot_event {
                    Some(HotEvent::Missing) => {
                        // The row left the hot table without this upsert
                        // applying: either history eviction archived it into
                        // its pack (which keeps its document, and deletes the
                        // trigger's delete op), or it was deleted, which
                        // queued its own delete op after this one. Either way
                        // the index is left alone here.
                        skipped_ids.push(entry.id);
                        continue;
                    }
                    Some(HotEvent::Stub) => {
                        // An archived event's inline row is a gitcoord/zstd
                        // stub: the SQL source query would read the stub and
                        // index nothing, so the event reconstructs first (as
                        // in rebuild). Reconstruction yields the original
                        // text, so re-adding replaces an already-indexed
                        // document with identical content — and indexes
                        // events whose pending upsert had not yet applied
                        // when the row was archived (insert → teardown or
                        // backfill archival → outbox drain).
                        let document = load_archived_event_document(db, &entry.source_id).await?;
                        if document.is_none() {
                            // No reconstructable document: keep whatever the
                            // index already holds rather than delete without
                            // re-adding.
                            skipped_ids.push(entry.id);
                            continue;
                        }
                        document
                    }
                    Some(HotEvent::Inline) | None => self.load_document(db, &entry).await?,
                }
            } else {
                None
            };
            if let Some(projects) = project_ids {
                let project = match document.as_ref() {
                    Some(document) => Some(document.project_id.clone()),
                    // A deleted row can no longer name its project. Consult
                    // its stored index identity before authorizing the delete.
                    None => self.indexed_source_project(&entry)?,
                };
                if project
                    .as_ref()
                    .is_none_or(|project| !projects.contains(project))
                {
                    skipped_ids.push(entry.id);
                    continue;
                }
            }
            prepared.push((entry, document));
        }

        let owners = ThreadOwners::load_for(
            db,
            prepared
                .iter()
                .filter_map(|(_, document)| document.as_ref()),
        )
        .await?;
        for document in prepared
            .iter_mut()
            .filter_map(|(_, document)| document.as_mut())
        {
            owners.tag(document);
        }
        let retags = issue_subtree_threads(db, retagged_issues).await?;

        let mut applied_ids: Vec<String> =
            prepared.iter().map(|(entry, _)| entry.id.clone()).collect();
        applied_ids.extend(skipped_ids);

        {
            let mut writer = self.writer.lock().map_err(|error| {
                DbError::Search(format!("search writer lock poisoned: {error}"))
            })?;

            for (entry, document) in prepared {
                if entry.deletes_job_events() {
                    writer.delete_query(self.job_events_query(&entry.source_id))?;
                    continue;
                }
                let source_key = source_key(&entry.content_type, &entry.source_id);
                writer.delete_term(Term::from_field_text(self.fields.source_key, &source_key));

                if let Some(document) = document {
                    writer.add_document(self.tantivy_document(document))?;
                }
            }

            writer.commit()?;
        }

        self.reader.reload()?;
        if !retags.is_empty() {
            self.retag_issue_documents(&retags)?;
        }
        mark_applied(db, &applied_ids).await?;
        Ok(applied_ids.len())
    }

    /// Rewrite the thread of every indexed document of each issue, from the
    /// document's stored fields. It reads the index only after this drain's
    /// upserts have committed: re-adding a copy read before them would put back
    /// the content they replaced.
    fn retag_issue_documents(&self, threads: &HashMap<String, Option<String>>) -> DbResult<()> {
        let searcher = self.reader.searcher();
        let mut retagged = Vec::new();
        for (issue_id, thread_id) in threads {
            let query = self.exact_filter_query(self.fields.issue_id, issue_id);
            for address in searcher.search(query.as_ref(), &DocSetCollector)? {
                let mut document =
                    self.stored_document(&searcher.doc::<TantivyDocument>(address)?)?;
                if document.thread_id != *thread_id {
                    document.thread_id = thread_id.clone();
                    retagged.push(document);
                }
            }
        }
        if retagged.is_empty() {
            return Ok(());
        }
        {
            let mut writer = self.writer.lock().map_err(|error| {
                DbError::Search(format!("search writer lock poisoned: {error}"))
            })?;
            for document in retagged {
                writer.delete_term(Term::from_field_text(
                    self.fields.source_key,
                    &source_key(&document.content_type, &document.source_id),
                ));
                writer.add_document(self.tantivy_document(document))?;
            }
            writer.commit()?;
        }
        self.reader.reload()?;
        Ok(())
    }

    pub fn search(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
    ) -> DbResult<Vec<SearchIndexHit>> {
        self.search_scoped(query, filters, None)
    }

    /// Restrict retrieval before TopDocs, not after truncation. An empty
    /// authority must never mean an unrestricted index read. Include the empty
    /// project id explicitly only for the private DB's workspace posts.
    pub fn search_in_projects(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
        project_ids: &[String],
    ) -> DbResult<Vec<SearchIndexHit>> {
        if project_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.search_scoped(query, filters, Some(project_ids))
    }

    fn search_scoped(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
        project_ids: Option<&[String]>,
    ) -> DbResult<Vec<SearchIndexHit>> {
        let query = query.trim();
        if query.is_empty() {
            return Ok(Vec::new());
        }

        let filters = filters.unwrap_or_default();
        let limit = filters.limit.unwrap_or(50).min(100);
        if limit == 0
            || filters
                .content_types
                .as_ref()
                .is_some_and(|content_types| content_types.is_empty())
        {
            return Ok(Vec::new());
        }

        // `in=title` restricts matching to the title field alone; otherwise the
        // query matches over both title and body.
        let query_fields: Vec<Field> = if filters.title_only {
            vec![self.fields.title]
        } else {
            vec![self.fields.title, self.fields.body]
        };
        let Some(text_query) = self.build_text_query(query, &query_fields)? else {
            return Ok(Vec::new());
        };
        let snippet_query = text_query.box_clone();
        let search_query = self.filtered_query(text_query, &filters, project_ids);
        let searcher = self.reader.searcher();
        let mut snippet_generator =
            SnippetGenerator::create(&searcher, snippet_query.as_ref(), self.fields.body)?;
        snippet_generator.set_max_num_chars(150);

        // BM25 relevance dominates; a small recency term (bounded well under a
        // single point) tips ties toward newer documents without reordering
        // meaningfully different scores. `created_at` is the existing FAST field.
        let now_secs = chrono::Utc::now().timestamp();
        let collector = TopDocs::with_limit(limit).tweak_score(
            move |segment_reader: &tantivy::SegmentReader| {
                let created = segment_reader.fast_fields().i64("created_at").ok();
                move |doc: tantivy::DocId, original_score: tantivy::Score| {
                    let created_at = created
                        .as_ref()
                        .and_then(|column| column.first(doc))
                        .unwrap_or(0);
                    original_score + recency_bonus(now_secs, created_at)
                }
            },
        );
        let top_docs = searcher.search(search_query.as_ref(), &collector)?;

        let mut hits = Vec::new();
        for (rank, address) in top_docs {
            let doc = searcher.doc::<TantivyDocument>(address)?;
            let hit = self.hit_from_doc(&doc, rank as f64, &snippet_generator)?;
            if hit_matches_filters(&hit, &filters) {
                hits.push(hit);
                if hits.len() >= limit {
                    break;
                }
            }
        }

        Ok(hits)
    }

    /// Tokenize the query with the index's default analyzer, dropping empties.
    fn tokenize(&self, query: &str) -> DbResult<Vec<String>> {
        let mut analyzer = self.index.tokenizers().get("default").ok_or_else(|| {
            DbError::Search("default search tokenizer not registered".to_string())
        })?;
        let mut stream = analyzer.token_stream(query);
        let mut tokens = Vec::new();
        while stream.advance() {
            let token = stream.token();
            if !token.text.is_empty() {
                tokens.push(token.text.clone());
            }
        }
        Ok(tokens)
    }

    /// Build the scored text query.
    ///
    /// Every token becomes a `Should` clause, so a multi-word query is a scored
    /// disjunction: one document need not hold every word. That matters because
    /// the corpus is largely single-event documents, and a conversation spreads
    /// its vocabulary across adjacent events — requiring all tokens in one
    /// document made every multi-word question about a discussion structurally
    /// unanswerable. Ranking, not exclusion, does the filtering: BM25 sums the
    /// matched should-clauses, and an extra all-tokens clause (boosted by
    /// `ALL_TOKENS_BOOST`) scores a document holding every word twice, so a full
    /// match still outranks a partial one. Consumers that group event hits into
    /// conversation spans then re-concentrate the partial matches (see
    /// `cairn_core::search`).
    ///
    /// A floor of required matches scales with query length
    /// (`TOKENS_PER_REQUIRED_MATCH`) so a long question is not answered by its
    /// filler words alone.
    ///
    /// Within a token, each field contributes a forgiving `Should` of an exact
    /// term plus — only on the trailing token, the word the user is still typing
    /// — a prefix-fuzzy term. That is classic search-as-you-type without fuzzing
    /// words the user already finished, the biggest source of fuzz noise.
    /// Title-field clauses are boosted so title matches outrank body matches.
    fn build_text_query(&self, query: &str, fields: &[Field]) -> DbResult<Option<Box<dyn Query>>> {
        let tokens = self.tokenize(query)?;
        let Some(last_index) = tokens.len().checked_sub(1) else {
            return Ok(None);
        };
        let token_clauses: Vec<Box<dyn Query>> = tokens
            .iter()
            .enumerate()
            .map(|(index, token)| self.token_clause(token, index == last_index, fields))
            .collect();

        // A single token has nothing to disjoin: its own cross-field clause is
        // the whole query, and wrapping it would only add an identical copy.
        if token_clauses.len() == 1 {
            return Ok(token_clauses.into_iter().next());
        }

        let mut clauses: Vec<(Occur, Box<dyn Query>)> = token_clauses
            .iter()
            .map(|clause| (Occur::Should, clause.box_clone()))
            .collect();
        let all_tokens: Vec<(Occur, Box<dyn Query>)> = token_clauses
            .into_iter()
            .map(|clause| (Occur::Must, clause))
            .collect();
        clauses.push((
            Occur::Should,
            Box::new(BoostQuery::new(
                Box::new(BooleanQuery::new(all_tokens)),
                ALL_TOKENS_BOOST,
            )),
        ));
        // The all-tokens clause rides along as an extra Should. It can only be
        // satisfied by a document that already matched every token, so it never
        // helps a document clear the floor it would otherwise miss.
        Ok(Some(Box::new(BooleanQuery::with_minimum_required_clauses(
            clauses,
            required_matches(tokens.len()),
        ))))
    }

    /// A single token's cross-field `Should` group (see `build_text_query`).
    fn token_clause(&self, token: &str, is_last: bool, fields: &[Field]) -> Box<dyn Query> {
        let mut inner: Vec<(Occur, Box<dyn Query>)> = Vec::new();
        for &field in fields {
            let boost_title = field == self.fields.title;
            let exact: Box<dyn Query> = Box::new(TermQuery::new(
                Term::from_field_text(field, token),
                IndexRecordOption::WithFreqs,
            ));
            inner.push((Occur::Should, boost_if(exact, boost_title)));

            if is_last {
                let prefix: Box<dyn Query> = Box::new(FuzzyTermQuery::new_prefix(
                    Term::from_field_text(field, token),
                    0,
                    true,
                ));
                inner.push((Occur::Should, boost_if(prefix, boost_title)));
            }
        }
        Box::new(BooleanQuery::new(inner))
    }

    fn filtered_query(
        &self,
        text_query: Box<dyn Query>,
        filters: &SearchFilters,
        project_ids: Option<&[String]>,
    ) -> Box<dyn Query> {
        let mut clauses = vec![(Occur::Must, text_query)];
        if let Some(project_ids) = project_ids {
            let allowed = project_ids
                .iter()
                .map(|id| {
                    (
                        Occur::Should,
                        self.exact_filter_query(self.fields.project_id, id),
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(allowed))));
        }

        if let Some(ref project_id) = filters.project_id {
            clauses.push((
                Occur::Must,
                self.exact_filter_query(self.fields.project_id, project_id),
            ));
        }

        if let Some(ref issue_id) = filters.issue_id {
            clauses.push((
                Occur::Must,
                self.exact_filter_query(self.fields.issue_id, issue_id),
            ));
        }

        if let Some(ref thread_id) = filters.thread_id {
            clauses.push((
                Occur::Must,
                self.exact_filter_query(self.fields.thread_id, thread_id),
            ));
        }

        if let Some(ref content_types) = filters.content_types {
            let type_clauses = content_types
                .iter()
                .map(|content_type| {
                    (
                        Occur::Should,
                        self.exact_filter_query(self.fields.content_type, content_type),
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(type_clauses))));
        }

        if let Some(ref role) = filters.role {
            clauses.push((Occur::Must, self.exact_filter_query(self.fields.role, role)));
        }

        if let Some(since) = filters.since {
            let since_query = RangeQuery::new(
                Bound::Included(Term::from_field_i64(self.fields.created_at, since)),
                Bound::Unbounded,
            );
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(Box::new(since_query), 0.0)),
            ));
        }

        if clauses.len() == 1 {
            clauses.pop().expect("text query must be present").1
        } else {
            Box::new(BooleanQuery::new(clauses))
        }
    }

    fn exact_filter_query(&self, field: Field, value: &str) -> Box<dyn Query> {
        Box::new(ConstScoreQuery::new(
            Box::new(TermQuery::new(
                Term::from_field_text(field, value),
                IndexRecordOption::Basic,
            )),
            0.0,
        ))
    }

    async fn pending_entries(&self, db: &LocalDb) -> DbResult<Vec<SearchOutboxEntry>> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, source_table, source_id, content_type, op
                         FROM search_outbox
                         WHERE status = 'pending'
                         ORDER BY created_at, id",
                        (),
                    )
                    .await?;

                let mut entries = Vec::new();
                while let Some(row) = rows.next().await? {
                    entries.push(SearchOutboxEntry {
                        id: row.text(0)?,
                        source_table: row.text(1)?,
                        source_id: row.text(2)?,
                        content_type: row
                            .text(3)?
                            .parse::<SearchContentType>()
                            .map_err(DbError::Search)?,
                        op: parse_outbox_op(&row.text(4)?)?,
                    });
                }
                Ok(entries)
            })
        })
        .await
    }

    /// Every event document of one job.
    fn job_events_query(&self, job_id: &str) -> Box<dyn Query> {
        let term = |field, value: &str| -> Box<dyn Query> {
            Box::new(TermQuery::new(
                Term::from_field_text(field, value),
                IndexRecordOption::Basic,
            ))
        };
        Box::new(BooleanQuery::new(vec![
            (
                Occur::Must,
                term(
                    self.fields.content_type,
                    &SearchContentType::Event.to_string(),
                ),
            ),
            (Occur::Must, term(self.fields.job_id, job_id)),
        ]))
    }

    /// What the hot `events` table holds for an event id (see `apply_pending`).
    async fn hot_event(&self, db: &LocalDb, event_id: &str) -> DbResult<HotEvent> {
        let event_id = event_id.to_string();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT storage_mode FROM events WHERE id = ?1 LIMIT 1",
                        (event_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(HotEvent::Missing);
                };
                Ok(match row.opt_text(0)?.as_deref() {
                    Some("gitcoord") | Some("zstd") => HotEvent::Stub,
                    _ => HotEvent::Inline,
                })
            })
        })
        .await
    }

    async fn load_document(
        &self,
        db: &LocalDb,
        entry: &SearchOutboxEntry,
    ) -> DbResult<Option<SearchDocument>> {
        let Some(sql) = source_query(&entry.source_table) else {
            return Ok(None);
        };

        let source_id = entry.source_id.clone();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, (source_id.as_str(),)).await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                row_to_search_document(&row)
            })
        })
        .await
    }

    fn tantivy_document(&self, document: SearchDocument) -> TantivyDocument {
        let mut doc = TantivyDocument::new();
        doc.add_text(
            self.fields.source_key,
            source_key(&document.content_type, &document.source_id),
        );
        doc.add_text(self.fields.source_id, document.source_id);
        doc.add_text(self.fields.content_type, document.content_type.to_string());
        doc.add_text(self.fields.project_id, document.project_id);
        doc.add_text(self.fields.issue_id, document.issue_id.unwrap_or_default());
        doc.add_text(self.fields.job_id, document.job_id.unwrap_or_default());
        doc.add_text(
            self.fields.thread_id,
            document.thread_id.unwrap_or_default(),
        );
        doc.add_text(self.fields.role, document.role);
        doc.add_text(self.fields.title, document.title);
        doc.add_text(self.fields.body, document.body);
        doc.add_i64(self.fields.created_at, document.created_at);
        doc
    }

    /// The document an indexed copy was built from. Every field is stored, so
    /// this round-trips through [`Self::tantivy_document`].
    fn stored_document(&self, doc: &TantivyDocument) -> DbResult<SearchDocument> {
        Ok(SearchDocument {
            source_id: doc_text(doc, self.fields.source_id)?,
            content_type: doc_text(doc, self.fields.content_type)?
                .parse::<SearchContentType>()
                .map_err(DbError::Search)?,
            project_id: doc_text(doc, self.fields.project_id)?,
            issue_id: empty_to_none(doc_text(doc, self.fields.issue_id)?),
            job_id: empty_to_none(doc_text(doc, self.fields.job_id)?),
            thread_id: empty_to_none(doc_text(doc, self.fields.thread_id)?),
            role: doc_text(doc, self.fields.role)?,
            title: doc_text(doc, self.fields.title)?,
            body: doc_text(doc, self.fields.body)?,
            created_at: doc_i64(doc, self.fields.created_at)?,
        })
    }

    fn hit_from_doc(
        &self,
        doc: &TantivyDocument,
        rank: f64,
        snippet_generator: &SnippetGenerator,
    ) -> DbResult<SearchIndexHit> {
        let content_type: SearchContentType = doc_text(doc, self.fields.content_type)?
            .parse::<SearchContentType>()
            .map_err(DbError::Search)?;
        let snippet = snippet_generator
            .snippet_from_doc(doc)
            .to_html()
            .replace("<b>", "<mark>")
            .replace("</b>", "</mark>");
        let fallback = doc_text(doc, self.fields.body)?;

        Ok(SearchIndexHit {
            id: doc_text(doc, self.fields.source_id)?,
            content_type,
            project_id: doc_text(doc, self.fields.project_id)?,
            issue_id: empty_to_none(doc_text(doc, self.fields.issue_id)?),
            job_id: empty_to_none(doc_text(doc, self.fields.job_id)?),
            thread_id: empty_to_none(doc_text(doc, self.fields.thread_id)?),
            role: doc_text(doc, self.fields.role)?,
            title: doc_text(doc, self.fields.title)?,
            snippet: if snippet.is_empty() {
                fallback.chars().take(150).collect()
            } else {
                snippet
            },
            rank,
            created_at: doc_i64(doc, self.fields.created_at)?,
        })
    }
}

fn search_schema() -> Schema {
    let mut builder = Schema::builder();
    let stored_string = STRING | STORED;
    builder.add_text_field("source_key", stored_string.clone());
    builder.add_text_field("source_id", stored_string.clone());
    builder.add_text_field("content_type", stored_string.clone());
    builder.add_text_field("project_id", stored_string.clone());
    builder.add_text_field("issue_id", stored_string.clone());
    builder.add_text_field("job_id", stored_string.clone());
    builder.add_text_field("thread_id", stored_string.clone());
    builder.add_text_field("role", stored_string);
    builder.add_text_field("title", TEXT | STORED);
    builder.add_text_field("body", TEXT | STORED);
    builder.add_i64_field(
        "created_at",
        NumericOptions::default().set_stored().set_fast(),
    );

    builder.build()
}

fn search_fields(schema: &Schema) -> DbResult<SearchFields> {
    Ok(SearchFields {
        source_key: schema.get_field("source_key")?,
        source_id: schema.get_field("source_id")?,
        content_type: schema.get_field("content_type")?,
        project_id: schema.get_field("project_id")?,
        issue_id: schema.get_field("issue_id")?,
        job_id: schema.get_field("job_id")?,
        thread_id: schema.get_field("thread_id")?,
        role: schema.get_field("role")?,
        title: schema.get_field("title")?,
        body: schema.get_field("body")?,
        created_at: schema.get_field("created_at")?,
    })
}

fn source_query(source_table: &str) -> Option<&'static str> {
    match source_table {
        "issues" => Some(
            "SELECT id, 'issue', project_id, id, NULL, title, COALESCE(description, ''), created_at
             FROM issues
             WHERE id = ?1",
        ),
        "posts" => Some(
            "SELECT CAST(id AS TEXT), 'post', COALESCE(project_id, ''), NULL, NULL,
                    COALESCE(title, 'Post'), content, created_at
             FROM posts WHERE id = CAST(?1 AS INTEGER)",
        ),
        "post_comments" => Some(
            "SELECT CAST(c.id AS TEXT), 'post_comment', COALESCE(p.project_id, ''), NULL, NULL,
                    'Post Comment', c.content, c.created_at
             FROM post_comments c JOIN posts p ON p.id = c.post_id
             WHERE c.id = CAST(?1 AS INTEGER)",
        ),
        "comments" => Some(
            "SELECT c.id, 'comment', i.project_id, c.issue_id, NULL,
                    CASE WHEN c.source = 'user' THEN 'User Comment' ELSE 'Agent Comment' END,
                    c.content,
                    c.created_at
             FROM comments c
             JOIN issues i ON i.id = c.issue_id
             WHERE c.id = ?1",
        ),
        "artifacts" => Some(
            "SELECT a.id, 'artifact', j.project_id, j.issue_id, a.job_id, a.artifact_type,
                    COALESCE(
                        json_extract(a.data, '$.content'),
                        json_extract(a.data, '$.title'),
                        json_extract(a.data, '$.summary'),
                        json_extract(a.data, '$.body'),
                        ''
                    ),
                    a.created_at
             FROM artifacts a
             JOIN jobs j ON j.id = a.job_id
             WHERE a.id = ?1 AND a.job_id IS NOT NULL",
        ),
        "events" => Some(
            "SELECT e.id, 'event', r.project_id, r.issue_id, r.job_id, e.event_type,
                    json_extract(e.data, '$.content'),
                    e.created_at
             FROM events e
             JOIN runs r ON r.id = e.run_id
             WHERE e.id = ?1
               AND e.event_type IN ('assistant', 'text', 'tool_result', 'user')
               AND json_extract(e.data, '$.content') IS NOT NULL",
        ),
        "messages" => Some(
            "SELECT m.id, 'message',
                    CASE
                        WHEN m.channel_type = 'project' THEN m.channel_id
                        WHEN m.channel_type = 'issue' THEN i.project_id
                        ELSE NULL
                    END,
                    CASE WHEN m.channel_type = 'issue' THEN m.channel_id ELSE NULL END,
                    NULL,
                    m.sender_name,
                    m.content,
                    m.created_at
             FROM messages m
             LEFT JOIN issues i ON m.channel_type = 'issue' AND i.id = m.channel_id
             WHERE m.id = ?1",
        ),
        _ => None,
    }
}

/// Which thread each indexed document belongs to. A document of a thread's own
/// job (its chat events and artifacts) belongs to that thread. Any other
/// document belongs to its issue's thread: the issue's own `parent_thread_id`,
/// or for a sub-issue without one, the nearest ancestor's through
/// `parent_issue_id`. Only the index derives the sub-issue's thread; its row
/// keeps no thread edge, since its attention routes to its parent issue.
#[derive(Debug, Default)]
struct ThreadOwners {
    jobs: HashMap<String, String>,
    issues: HashMap<String, String>,
}

/// Every thread job.
const THREAD_JOBS_SQL: &str = "SELECT id, thread_id FROM jobs WHERE thread_id IS NOT NULL";

/// One job's thread.
const JOB_THREAD_SQL: &str = "SELECT thread_id FROM jobs WHERE id = ?1 AND thread_id IS NOT NULL";

/// Every issue that has a thread, own or inherited, walked down from the
/// thread-parented issues. Each step seeks `idx_issues_parent_id`, and `UNION`
/// ends the walk even over a parent cycle.
const ISSUE_THREADS_SQL: &str = "WITH RECURSIVE owner(id, thread_id) AS (
         SELECT id, parent_thread_id FROM issues WHERE parent_thread_id IS NOT NULL
         UNION
         SELECT child.id, owner.thread_id
           FROM owner JOIN issues child ON child.parent_issue_id = owner.id
          WHERE child.parent_thread_id IS NULL
     )
     SELECT id, thread_id FROM owner";

/// One issue's thread: its own, else the nearest ancestor's. The walk stops at
/// the first issue with a thread, so at most one row carries one.
const ISSUE_THREAD_SQL: &str = "WITH RECURSIVE up(id, parent_issue_id, thread_id, depth) AS (
         SELECT id, parent_issue_id, parent_thread_id, 0 FROM issues WHERE id = ?1
         UNION ALL
         SELECT parent.id, parent.parent_issue_id, parent.parent_thread_id, up.depth + 1
           FROM up JOIN issues parent ON parent.id = up.parent_issue_id
          WHERE up.thread_id IS NULL AND up.depth < 64
     )
     SELECT thread_id FROM up WHERE thread_id IS NOT NULL LIMIT 1";

/// An issue (`?1`, whose thread is `?2`) and every descendant, each with the
/// thread it inherits unless it carries its own.
const ISSUE_SUBTREE_THREADS_SQL: &str = "WITH RECURSIVE sub(id, thread_id) AS (
         SELECT ?1, ?2
         UNION
         SELECT child.id, COALESCE(child.parent_thread_id, sub.thread_id)
           FROM sub JOIN issues child ON child.parent_issue_id = sub.id
     )
     SELECT id, thread_id FROM sub";

impl ThreadOwners {
    /// Owners for a whole rebuild: two reads, however many documents.
    async fn load_all(db: &LocalDb) -> DbResult<Self> {
        let pair = |row: &turso::Row| Ok((row.text(0)?, row.text(1)?));
        let jobs = db.query_all(THREAD_JOBS_SQL, (), pair).await?;
        let issues = db.query_all(ISSUE_THREADS_SQL, (), pair).await?;
        Ok(Self {
            jobs: jobs.into_iter().collect(),
            issues: issues.into_iter().collect(),
        })
    }

    /// Owners for the jobs and issues an incremental drain's documents name.
    async fn load_for<'a>(
        db: &LocalDb,
        documents: impl Iterator<Item = &'a SearchDocument>,
    ) -> DbResult<Self> {
        let mut job_ids = BTreeSet::new();
        let mut issue_ids = BTreeSet::new();
        for document in documents {
            job_ids.extend(document.job_id.clone());
            issue_ids.extend(document.issue_id.clone());
        }
        if job_ids.is_empty() && issue_ids.is_empty() {
            return Ok(Self::default());
        }
        db.read(|conn| {
            Box::pin(async move {
                let mut owners = Self::default();
                for job_id in job_ids {
                    let mut rows = conn.query(JOB_THREAD_SQL, (job_id.as_str(),)).await?;
                    if let Some(row) = rows.next().await? {
                        owners.jobs.insert(job_id, row.text(0)?);
                    }
                }
                for issue_id in issue_ids {
                    let mut rows = conn.query(ISSUE_THREAD_SQL, (issue_id.as_str(),)).await?;
                    if let Some(row) = rows.next().await? {
                        owners.issues.insert(issue_id, row.text(0)?);
                    }
                }
                Ok(owners)
            })
        })
        .await
    }

    fn tag(&self, document: &mut SearchDocument) {
        document.thread_id = document
            .job_id
            .as_ref()
            .and_then(|job_id| self.jobs.get(job_id))
            .or_else(|| {
                document
                    .issue_id
                    .as_ref()
                    .and_then(|issue_id| self.issues.get(issue_id))
            })
            .cloned();
    }

    fn tag_all(&self, documents: &mut [SearchDocument]) {
        for document in documents {
            self.tag(document);
        }
    }
}

/// The current thread of each named issue and of every descendant, keyed by
/// issue id (`None` for an issue under no thread).
async fn issue_subtree_threads(
    db: &LocalDb,
    issue_ids: Vec<String>,
) -> DbResult<HashMap<String, Option<String>>> {
    if issue_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let issue_ids: BTreeSet<String> = issue_ids.into_iter().collect();
    db.read(|conn| {
        Box::pin(async move {
            let mut threads = HashMap::new();
            for issue_id in issue_ids {
                let mut rows = conn.query(ISSUE_THREAD_SQL, (issue_id.as_str(),)).await?;
                let thread_id = match rows.next().await? {
                    Some(row) => Some(row.text(0)?),
                    None => None,
                };
                drop(rows);
                let mut rows = conn
                    .query(
                        ISSUE_SUBTREE_THREADS_SQL,
                        turso::params![issue_id.as_str(), thread_id.as_deref()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    threads.insert(row.text(0)?, row.opt_text(1)?);
                }
            }
            Ok(threads)
        })
    })
    .await
}

async fn issue_project(db: &LocalDb, issue_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT project_id FROM issues WHERE id = ?1",
        (issue_id.to_string(),),
        |row| row.text(0),
    )
    .await
}

/// Rebuild sources that are safe to read straight from SQL. Events are handled
/// separately by `load_event_documents` so archived rows reconstruct first.
fn rebuild_source_queries() -> [&'static str; 6] {
    [
        "SELECT id, 'issue', project_id, id, NULL, title, COALESCE(description, ''), created_at
         FROM issues",
        "SELECT c.id, 'comment', i.project_id, c.issue_id, NULL,
                CASE WHEN c.source = 'user' THEN 'User Comment' ELSE 'Agent Comment' END,
                c.content,
                c.created_at
         FROM comments c
         JOIN issues i ON i.id = c.issue_id",
        "SELECT a.id, 'artifact', j.project_id, j.issue_id, a.job_id, a.artifact_type,
                COALESCE(
                    json_extract(a.data, '$.content'),
                    json_extract(a.data, '$.title'),
                    json_extract(a.data, '$.summary'),
                    json_extract(a.data, '$.body'),
                    ''
                ),
                a.created_at
         FROM artifacts a
         JOIN jobs j ON j.id = a.job_id
         WHERE a.job_id IS NOT NULL",
        "SELECT m.id, 'message',
                CASE
                    WHEN m.channel_type = 'project' THEN m.channel_id
                    WHEN m.channel_type = 'issue' THEN i.project_id
                    ELSE NULL
                END,
                CASE WHEN m.channel_type = 'issue' THEN m.channel_id ELSE NULL END,
                NULL,
                m.sender_name,
                m.content,
                m.created_at
         FROM messages m
         LEFT JOIN issues i ON m.channel_type = 'issue' AND i.id = m.channel_id",
        "SELECT CAST(id AS TEXT), 'post', COALESCE(project_id, ''), NULL, NULL,
                COALESCE(title, 'Post'), content, created_at FROM posts",
        "SELECT CAST(c.id AS TEXT), 'post_comment', COALESCE(p.project_id, ''), NULL, NULL,
                'Post Comment', c.content, c.created_at
         FROM post_comments c JOIN posts p ON p.id = c.post_id",
    ]
}

/// Build search documents for indexable events, reconstructing archived rows
/// from git coordinates first so their text is indexed (not their stub). Loads
/// all `assistant`/`user`/`tool_result` events (plus legacy `text`),
/// reconstructs in one pass, then keeps
/// those whose reconstructed `data` carries a `content` string — mirroring the
/// live `json_extract(data,'$.content') IS NOT NULL` filter.
///
/// A run whose execution was archived out of the hot table
/// (`history_pack::evict`) is read from its pack instead, and only from there:
/// its hot rows may still be draining. An unreadable pack fails the load, so a
/// rebuild errors before it deletes anything rather than dropping the
/// archive's documents.
async fn load_event_documents(db: &LocalDb) -> DbResult<Vec<SearchDocument>> {
    use crate::models::Event;

    // Project EVENT_COLUMNS in a subquery so `e.*` stays unambiguous against the
    // joined `runs` row (both tables have an `id`), while preserving the exact
    // column order `event_from_row` expects.
    let columns = crate::storage::events::columns::EVENT_COLUMNS;
    let archived = crate::storage::events::history::archived_run_sql(db, "events.run_id");
    let sql = format!(
        "SELECT e.*, r.project_id, r.issue_id, r.job_id
         FROM (SELECT {columns} FROM events
               WHERE event_type IN ('assistant', 'text', 'tool_result', 'user')
                 AND NOT {archived}) e
         JOIN runs r ON r.id = e.run_id"
    );

    type EventRow = (Event, Option<String>, Option<String>, Option<String>);
    let rows: Vec<EventRow> = db
        .read(move |conn| {
            Box::pin(async move {
                let mut out: Vec<EventRow> = Vec::new();
                let mut rows = conn.query(&sql, ()).await?;
                while let Some(row) = rows.next().await? {
                    let event = crate::storage::events::columns::event_from_row(&row)?;
                    // r.project_id/issue_id/job_id ride just past EVENT_COLUMNS;
                    // key off EVENT_COLUMN_COUNT so adding an event column shifts
                    // them in lockstep instead of silently reading the wrong slot.
                    let project_id =
                        row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT)?;
                    let issue_id =
                        row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT + 1)?;
                    let job_id =
                        row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT + 2)?;
                    out.push((event, project_id, issue_id, job_id));
                }
                Ok(out)
            })
        })
        .await?;

    // (project_id, issue_id, job_id) carried alongside each event across
    // reconstruction so the documents can be rebuilt afterwards.
    type EventMeta = (Option<String>, Option<String>, Option<String>);
    let (events, meta): (Vec<Event>, Vec<EventMeta>) = rows
        .into_iter()
        .map(|(event, project_id, issue_id, job_id)| (event, (project_id, issue_id, job_id)))
        .unzip();
    let events = super::reconstruct_events(db, events).await;

    let mut documents = Vec::new();
    for (event, (project_id, issue_id, job_id)) in events.into_iter().zip(meta) {
        if let Some(document) = event_search_document(event, project_id, issue_id, job_id) {
            documents.push(document);
        }
    }
    documents.extend(load_packed_event_documents(db).await?);
    Ok(documents)
}

/// Search documents for the events of every archived run, read from their
/// packs through the history seam (so a quarantined row is withheld here as on
/// any read). The run's project, issue and job come from its hot `runs` row,
/// as for a hot event.
async fn load_packed_event_documents(db: &LocalDb) -> DbResult<Vec<SearchDocument>> {
    use crate::storage::events::history::{EventFilter, HistoryReader};

    if !db.has_history_catalog() {
        return Ok(Vec::new());
    }
    type ArchivedRun = (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let runs: Vec<ArchivedRun> = db
        .query_all(
            "SELECT h.scope_id, m.run_id, r.project_id, r.issue_id, r.job_id
             FROM history_tier h
             JOIN history_tier_runs m ON m.scope_id = h.scope_id
             JOIN runs r ON r.id = m.run_id
             WHERE h.evicted_at IS NOT NULL
             ORDER BY h.scope_id, m.run_id",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await?;

    let mut documents = Vec::new();
    for scope in runs.chunk_by(|a, b| a.0 == b.0) {
        // One reader per scope, so the load holds one opened pack at a time.
        let mut reader = HistoryReader::new(db);
        let run_ids: Vec<String> = scope.iter().map(|run| run.1.clone()).collect();
        reader.prime_runs(&run_ids).await?;
        for (_, run_id, project_id, issue_id, job_id) in scope {
            let page = reader
                .run_events(run_id, EventFilter::types(&INDEXED_EVENT_TYPES))
                .await?;
            documents.extend(page.rows.into_iter().filter_map(|row| {
                INDEXED_EVENT_TYPES
                    .contains(&row.event.event_type.as_str())
                    .then(|| {
                        event_search_document(
                            row.event,
                            project_id.clone(),
                            issue_id.clone(),
                            job_id.clone(),
                        )
                    })
                    .flatten()
            }));
        }
    }
    Ok(documents)
}

/// Build the search document for a (reconstructed) event row: `None` when the
/// event has no owning project or no extractable `content` text.
fn event_search_document(
    event: crate::models::Event,
    project_id: Option<String>,
    issue_id: Option<String>,
    job_id: Option<String>,
) -> Option<SearchDocument> {
    let project_id = project_id?;
    let body = serde_json::from_str::<JsonValue>(&event.data)
        .ok()
        .and_then(|value| {
            value
                .get("content")
                .and_then(|content| content.as_str())
                .map(str::to_string)
        })?;
    let role = derive_role(&SearchContentType::Event, &event.event_type);
    Some(SearchDocument {
        source_id: event.id,
        content_type: SearchContentType::Event,
        project_id,
        issue_id,
        job_id,
        thread_id: None,
        role,
        title: event.event_type,
        body: normalize_search_body(&body),
        created_at: event.created_at,
    })
}

/// Load and reconstruct a single event row for incremental indexing of an
/// archived event (see `apply_pending`). Mirrors `load_event_documents`,
/// scoped to one id.
async fn load_archived_event_document(
    db: &LocalDb,
    event_id: &str,
) -> DbResult<Option<SearchDocument>> {
    use crate::models::Event;

    let columns = crate::storage::events::columns::EVENT_COLUMNS;
    let sql = format!(
        "SELECT e.*, r.project_id, r.issue_id, r.job_id
         FROM (SELECT {columns} FROM events
               WHERE id = ?1 AND event_type IN ('assistant', 'text', 'tool_result', 'user')) e
         JOIN runs r ON r.id = e.run_id"
    );

    let id = event_id.to_string();
    type EventRow = (Event, Option<String>, Option<String>, Option<String>);
    let row: Option<EventRow> = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn.query(&sql, (id.as_str(),)).await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let event = crate::storage::events::columns::event_from_row(&row)?;
                Ok(Some((
                    event,
                    row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT)?,
                    row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT + 1)?,
                    row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT + 2)?,
                )))
            })
        })
        .await?;

    let Some((event, project_id, issue_id, job_id)) = row else {
        return Ok(None);
    };
    let Some(event) = super::reconstruct_events(db, vec![event]).await.pop() else {
        return Ok(None);
    };
    Ok(event_search_document(event, project_id, issue_id, job_id))
}

async fn load_rebuild_snapshot(db: &LocalDb) -> DbResult<SearchRebuildSnapshot> {
    db.read(|conn| {
        Box::pin(async move {
            let mut documents = Vec::new();
            // Posts are private-lineage sources, not team replica tables.
            // Missing shared tables still fail; only these deliberate absences
            // are skipped.
            let mut private_sources = std::collections::HashSet::new();
            let mut schema = conn.query(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('posts', 'post_comments')", ()
            ).await?;
            while let Some(row) = schema.next().await? {
                private_sources.insert(row.text(0)?);
            }
            for (source, sql) in ["issues", "comments", "artifacts", "messages", "posts", "post_comments"]
                .into_iter().zip(rebuild_source_queries()) {
                if matches!(source, "posts" | "post_comments") && !private_sources.contains(source) {
                    continue;
                }
                let mut rows = conn.query(sql, ()).await?;
                while let Some(row) = rows.next().await? {
                    if let Some(document) = row_to_search_document(&row)? {
                        documents.push(document);
                    }
                }
            }

            let mut pending_outbox_ids = Vec::new();
            let mut rows = conn
                .query("SELECT id FROM search_outbox WHERE status = 'pending'", ())
                .await?;
            while let Some(row) = rows.next().await? {
                pending_outbox_ids.push(row.text(0)?);
            }

            Ok(SearchRebuildSnapshot {
                documents,
                pending_outbox_ids,
            })
        })
    })
    .await
}

fn row_to_search_document(row: &turso::Row) -> DbResult<Option<SearchDocument>> {
    let Some(project_id) = row.opt_text(2)? else {
        return Ok(None);
    };
    let Some(body) = row.opt_text(6)? else {
        return Ok(None);
    };

    let content_type = row
        .text(1)?
        .parse::<SearchContentType>()
        .map_err(DbError::Search)?;
    let title = row.text(5)?;
    let role = derive_role(&content_type, &title);
    Ok(Some(SearchDocument {
        source_id: row.text(0)?,
        content_type,
        project_id,
        issue_id: row.opt_text(3)?,
        job_id: row.opt_text(4)?,
        thread_id: None,
        role,
        title,
        body: normalize_search_body(&body),
        created_at: row.i64(7)?,
    }))
}

fn normalize_search_body(body: &str) -> String {
    if let Ok(value) = serde_json::from_str::<JsonValue>(body) {
        if let Some(text) = value.as_str() {
            return text.to_string();
        }
    }
    body.to_string()
}

async fn mark_applied(db: &LocalDb, ids: &[String]) -> DbResult<()> {
    let ids = ids.to_vec();
    db.write(|conn| {
        let ids = ids.clone();
        Box::pin(async move {
            for id in ids {
                conn.execute(
                    "UPDATE search_outbox SET status = 'applied' WHERE id = ?1",
                    (id.as_str(),),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

fn parse_outbox_op(value: &str) -> DbResult<SearchOutboxOp> {
    match value {
        "upsert" => Ok(SearchOutboxOp::Upsert),
        "delete" => Ok(SearchOutboxOp::Delete),
        other => Err(DbError::Search(format!(
            "unknown search outbox op: {other}"
        ))),
    }
}

fn source_key(content_type: &SearchContentType, source_id: &str) -> String {
    format!("{content_type}:{source_id}")
}

/// How many of a query's tokens a document must match to be a candidate at all.
/// One for a short query, rising by one every `TOKENS_PER_REQUIRED_MATCH`
/// tokens, never above the token count.
fn required_matches(token_count: usize) -> usize {
    if token_count == 0 {
        return 0;
    }
    (1 + (token_count - 1) / TOKENS_PER_REQUIRED_MATCH).min(token_count)
}

/// Wrap a query in a title `BoostQuery` when `apply` is set, else pass it
/// through unchanged.
fn boost_if(query: Box<dyn Query>, apply: bool) -> Box<dyn Query> {
    if apply {
        Box::new(BoostQuery::new(query, TITLE_BOOST))
    } else {
        query
    }
}

/// Small additive recency bonus in `(0, RECENCY_WEIGHT]`, decaying with document
/// age. `created_at` units vary by source table (seconds vs milliseconds), so a
/// value that is clearly milliseconds is normalized down to seconds first.
fn recency_bonus(now_secs: i64, created_at: i64) -> f32 {
    let created_secs = if created_at > 1_000_000_000_000 {
        created_at / 1000
    } else {
        created_at
    };
    let age = (now_secs - created_secs).max(0) as f64;
    (RECENCY_WEIGHT as f64 / (1.0 + age / RECENCY_HALF_LIFE_SECS)) as f32
}

/// Derive the author-role facet from content type and the document title, which
/// carries the event type (events) or the author label (comments). Empty for
/// content types without a meaningful role axis.
fn derive_role(content_type: &SearchContentType, title: &str) -> String {
    match content_type {
        SearchContentType::Event => match title {
            // Current backends emit assistant text as `assistant`; `text` is the
            // legacy event type kept for old stored transcripts.
            "assistant" | "text" => "assistant",
            "user" => "user",
            "tool_result" => "tool",
            _ => "",
        },
        SearchContentType::Comment => match title {
            "User Comment" => "user",
            "Agent Comment" => "agent",
            _ => "",
        },
        _ => "",
    }
    .to_string()
}

fn empty_to_none(value: String) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}

fn doc_text(doc: &TantivyDocument, field: Field) -> DbResult<String> {
    doc.get_first(field)
        .and_then(|value| value.as_str().map(ToString::to_string))
        .ok_or_else(|| DbError::Search(format!("missing stored text field {field:?}")))
}

fn doc_i64(doc: &TantivyDocument, field: Field) -> DbResult<i64> {
    doc.get_first(field)
        .and_then(|value| value.as_i64())
        .ok_or_else(|| DbError::Search(format!("missing stored i64 field {field:?}")))
}

fn hit_matches_filters(hit: &SearchIndexHit, filters: &SearchFilters) -> bool {
    if let Some(ref project_id) = filters.project_id {
        if &hit.project_id != project_id {
            return false;
        }
    }

    if let Some(ref issue_id) = filters.issue_id {
        if hit.issue_id.as_ref() != Some(issue_id) {
            return false;
        }
    }

    if let Some(ref thread_id) = filters.thread_id {
        if hit.thread_id.as_ref() != Some(thread_id) {
            return false;
        }
    }

    if let Some(ref content_types) = filters.content_types {
        if !content_types.contains(&hit.content_type.to_string()) {
            return false;
        }
    }

    if let Some(ref role) = filters.role {
        if &hit.role != role {
            return false;
        }
    }

    if let Some(since) = filters.since {
        if hit.created_at < since {
            return false;
        }
    }

    true
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn read_tool_results_are_not_content_indexed() {
        // A reconstructed gitcoord/hybrid read carries its rendered bytes under
        // `toolResult`, never `content`; the event search body is extracted from
        // `$.content` only (`event_search_document` / `rebuild_source_queries`),
        // so a read is never indexed by search. This is the invariant that keeps
        // the startup search refresh non-corrupting even though it reconstructs
        // archived reads before the mcp render seam is registered: whether the
        // read reconstructs to real bytes or a coordinate stub, its `toolResult`
        // never reaches the index and `apply_pending` skips it identically. If
        // read tool_results ever become searchable, the renderer-registration
        // ordering (`init_database` / `OrchestratorBuilder::build`) becomes
        // load-bearing and this test should change deliberately.
        let data = r#"{"eventType":"tool_result","toolUseId":"t1","toolName":"read","toolInput":{"paths":["file:a.txt"]},"toolResult":"=== file:a.txt ===\nALPHA\nbeta"}"#;
        let event = crate::storage::events::reconstruct_fixture::make_event(
            "read-ev",
            "tool_result",
            data,
            None,
            None,
            None,
            None,
        );
        assert!(event_search_document(event, Some("proj".to_string()), None, None).is_none());
    }

    /// Search through an execution archived out of the hot table.
    mod archived_history {
        use super::*;
        use crate::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
            FixtureEvents,
        };

        struct Fixture {
            _dirs: (tempfile::TempDir, tempfile::TempDir),
            db: LocalDb,
            index: SearchIndex,
            events: FixtureEvents,
        }

        /// The fixture execution, resolved, packed and indexed, still hot.
        async fn packed(name: &str) -> Fixture {
            let db_dir = tempfile::tempdir().unwrap();
            let index_dir = tempfile::tempdir().unwrap();
            let db = LocalDb::open_migrated_for_test(db_dir.path().join("search.db"))
                .await
                .unwrap();
            let events = seed_fixture_execution(&db, name).await;
            resolve_fixture_issue(&db, 1).await;
            publish_for_test(&db, "exec-1").await;
            let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
            index.rebuild(&db).await.unwrap();
            Fixture {
                _dirs: (db_dir, index_dir),
                db,
                index,
                events,
            }
        }

        /// The event ids each query finds, in query order.
        fn found(index: &SearchIndex) -> Vec<Vec<String>> {
            ["task", "restored", "second"]
                .into_iter()
                .map(|query| {
                    let filters = SearchFilters {
                        content_types: Some(vec!["event".to_string()]),
                        ..Default::default()
                    };
                    let mut ids: Vec<String> = index
                        .search(query, Some(filters))
                        .unwrap()
                        .into_iter()
                        .map(|hit| hit.id)
                        .collect();
                    ids.sort();
                    ids
                })
                .collect()
        }

        async fn hot_events(db: &LocalDb) -> i64 {
            db.query_one("SELECT COUNT(*) FROM events", (), |row| row.i64(0))
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn an_upsert_for_an_archived_event_keeps_its_document() {
            let fixture = packed("search-upsert").await;
            let before = found(&fixture.index);
            assert_eq!(before[0], vec![fixture.events.plain.clone()]);

            archive_for_test(&fixture.db).await;
            assert_eq!(hot_events(&fixture.db).await, 0);
            // A pending upsert for the event, as the insert trigger queues one,
            // now meets no hot row.
            fixture
                .db
                .execute(
                    "INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                     VALUES ('late-upsert', 'events', ?1, 'event', 'upsert', 'pending', 1)",
                    (fixture.events.plain.clone(),),
                )
                .await
                .unwrap();
            assert!(fixture.index.apply_pending(&fixture.db).await.unwrap() >= 1);

            assert_eq!(found(&fixture.index), before);
        }

        #[tokio::test]
        async fn a_rebuild_indexes_archived_events_from_their_packs() {
            let fixture = packed("search-rebuild").await;
            let before = found(&fixture.index);
            assert_eq!(
                before,
                vec![
                    vec![fixture.events.plain.clone()],
                    vec![fixture.events.restored.clone()],
                    vec![fixture.events.second_run.clone()],
                ]
            );

            // Marked but not yet drained: the hot rows are still there, and the
            // pack alone answers for them, so nothing is indexed twice.
            fixture
                .db
                .execute_script("UPDATE history_tier SET evicted_at = 5")
                .await
                .unwrap();
            fixture.db.mark_history_evicted();
            fixture.index.rebuild(&fixture.db).await.unwrap();
            assert_eq!(found(&fixture.index), before);

            archive_for_test(&fixture.db).await;
            assert_eq!(hot_events(&fixture.db).await, 0);
            fixture.index.rebuild(&fixture.db).await.unwrap();
            assert_eq!(found(&fixture.index), before);

            // Each document carries its thread: a thread job's own, else its
            // issue's, inherited by a sub-issue. A parent edge change re-tags
            // the issue's and its sub-issue's documents, archived events too.
            fixture
                .db
                .execute_script(
                    "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                       VALUES ('th-a', 'p', 'alpha', 1, 1), ('th-b', 'p', 'beta', 1, 1);
                     UPDATE runs SET issue_id = 'issue-1';
                     UPDATE issues SET parent_thread_id = 'th-a' WHERE id = 'issue-1';
                     INSERT INTO issues(id, project_id, number, title, parent_issue_id, created_at, updated_at)
                       VALUES ('issue-2', 'p', 2, 'the sub task', 'issue-1', 1, 1);
                     INSERT INTO jobs(id, project_id, status, thread_id, created_at, updated_at)
                       VALUES ('job-th', 'p', 'complete', 'th-b', 1, 1);
                     INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
                       VALUES ('art-th', 'job-th', 'plan', '{\"content\":\"the task notes\"}', 1, 1);",
                )
                .await
                .unwrap();
            fixture.index.rebuild(&fixture.db).await.unwrap();
            let under = |thread: &str| -> Vec<String> {
                let filters = SearchFilters {
                    thread_id: Some(thread.to_string()),
                    ..Default::default()
                };
                let mut ids: Vec<String> = fixture
                    .index
                    .search("task", Some(filters))
                    .unwrap()
                    .into_iter()
                    .inspect(|hit| assert_eq!(hit.thread_id.as_deref(), Some(thread)))
                    .map(|hit| hit.id)
                    .collect();
                ids.sort();
                ids
            };
            let mut issue_one = vec![fixture.events.plain.clone(), "issue-2".to_string()];
            issue_one.sort();
            assert_eq!(under("th-a"), issue_one);
            assert_eq!(under("th-b"), vec!["art-th".to_string()]);

            fixture
                .db
                .execute(
                    "UPDATE issues SET parent_thread_id = 'th-b' WHERE id = 'issue-1'",
                    (),
                )
                .await
                .unwrap();
            fixture.index.apply_pending(&fixture.db).await.unwrap();
            assert!(under("th-a").is_empty());
            let mut moved = issue_one;
            moved.push("art-th".to_string());
            moved.sort();
            assert_eq!(under("th-b"), moved);
        }

        #[tokio::test]
        async fn a_rebuild_that_cannot_read_a_pack_fails_before_deleting() {
            let fixture = packed("search-offline").await;
            archive_for_test(&fixture.db).await;
            fixture.index.rebuild(&fixture.db).await.unwrap();
            let before = found(&fixture.index);
            assert_eq!(before[0], vec![fixture.events.plain.clone()]);

            fixture
                .db
                .execute(
                    "UPDATE history_tier SET content_hash = ?1",
                    ("f".repeat(64),),
                )
                .await
                .unwrap();
            assert!(fixture.index.rebuild(&fixture.db).await.is_err());
            assert_eq!(found(&fixture.index), before);
        }
    }

    #[test]
    fn required_matches_rises_with_query_length() {
        // Short queries stay fully disjunctive; long ones demand more evidence.
        assert_eq!(required_matches(0), 0);
        assert_eq!(required_matches(1), 1);
        assert_eq!(required_matches(2), 1);
        assert_eq!(required_matches(3), 1);
        assert_eq!(required_matches(4), 2);
        assert_eq!(required_matches(7), 3);
        assert_eq!(required_matches(10), 4);
    }
}
