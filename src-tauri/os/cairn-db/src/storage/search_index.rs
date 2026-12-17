use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

use crate::models::{Excerpt, SearchContentType, SearchFilters};
use crate::operator_deliveries::{self, OperatorDelivery, VISIBLE_ATTENTION_CARRIER};
use serde_json::Value as JsonValue;
use tantivy::collector::{Collector, Count, DocSetCollector, TopDocs};
use tantivy::query::{
    Bm25StatisticsProvider, BooleanQuery, BoostQuery, ConstScoreQuery, EnableScoring,
    FuzzyTermQuery, Occur, PhraseQuery, Query, RangeQuery, TermQuery, Weight,
};
use tantivy::schema::{
    Field, IndexRecordOption, NumericOptions, Schema, TantivyDocument, Value, FAST, STORED, STRING,
    TEXT,
};
use tantivy::snippet::SnippetGenerator;
use tantivy::tokenizer::{Language, RawTokenizer, Stemmer, TextAnalyzer, TokenStream};
use tantivy::{
    DocAddress, DocId, DocSet, Index, IndexReader, IndexWriter, ReloadPolicy, Score, Searcher,
    SegmentReader, Term, TERMINATED,
};

use super::{DbError, DbResult, LocalDb, MigrationRunner, RowExt};

pub mod backfill;
#[cfg(test)]
mod coverage_tests;
mod documents;

pub use documents::{
    DocumentAddress, SearchDocumentMeta, SEARCH_MIGRATIONS, SEARCH_SCHEMA_VERSION,
};
use documents::{Locator, MetaChange};

/// Pending outbox entries one drain applies: one index commit and one
/// metadata transaction per batch, however long the queue.
const DRAIN_BATCH: usize = 2000;

// Refuse cutover rather than holding unbounded unacknowledged shadow work.
const UPGRADE_CAPTURE_LIMIT: usize = 250_000;

const INDEX_WRITER_MEMORY_BUDGET: usize = 50_000_000;

/// Multiplier applied to title-field matches so a hit in the title outranks the
/// same term appearing only in the body.
const TITLE_BOOST: tantivy::Score = 2.0;

/// The share of documents under which a query word is distinctive: held by
/// fewer than one document in a thousand. Ranking counts how many distinctive
/// words a document holds before it weighs relevance (see `build_text_query`).
/// Measured on real multi-word searches (`bench/search-ranking`): counting
/// every word let filler (`of`, `the`, `when`) buy as much rank as the words
/// that carry the topic, and a wider share reached words common enough that
/// gathering their documents cost seconds.
const DISTINCTIVE_SHARE: f64 = 0.001;

/// The fewest documents a word may be held by and still be distinctive,
/// whatever the share: below 15,000 documents `DISTINCTIVE_SHARE` alone admits
/// almost nothing (under 1,000 it is less than one document, so no word could
/// count and ranking fell back to BM25 alone). Measured on subsamples of
/// `bench/search-ranking` from 300 to 10,000 documents: 15 recovered the
/// accuracy those sizes lost, a larger floor began to lose top-ten hits, and
/// filler held by most documents never came near it.
const DISTINCTIVE_FLOOR: f64 = 15.0;

/// The share of documents under which an identifier's rarest word lets ranking
/// gather the identifier's documents for its exact tier (see `ranked`). A
/// commoner identifier (`all-or-nothing`) still scores through its phrase
/// clause; gathering it would cost a walk of common postings.
const EXACT_SHARE: f64 = 0.01;

/// The characters that join an identifier's words (`durable_suspend::tests`,
/// `cairn/7486`, `stage:runtime`, `publish-executor-protocol.yml`).
const IDENTIFIER_JOINERS: &[char] = &['_', ':', '.', '/', '#', '$', '-'];

/// The most other forms one query word is expanded to.
const MAX_FORMS: usize = 32;

/// Index terms one word's expansion reads per field per segment at most: a
/// short stem such as `run` begins thousands of terms, and each read term is
/// stemmed.
const FORM_SCAN_LIMIT: usize = 4096;

/// The weight of a word's other forms beside its typed spelling, so the
/// spelling the searcher wrote leads among places holding as many words.
const FORM_WEIGHT: Score = 0.5;

/// Units a number is written joined to or apart from (`256gb`, `256 GB`).
const UNITS: &[&str] = &[
    "b", "kb", "mb", "gb", "tb", "kib", "mib", "gib", "tib", "ms", "s", "ghz", "mhz", "hz", "k",
    "m", "x", "px", "w",
];

/// Bodies longer than this are excerpted from a window around their first
/// query word rather than tokenized whole: an excerpt of a multi-megabyte
/// document otherwise costs most of a search.
const SNIPPET_SCAN_BYTES: usize = 32 * 1024;

/// An excerpt's length before its cuts, in characters.
const SNIPPET_CHARS: usize = 150;

/// The window a long body is excerpted from.
const SNIPPET_WINDOW_BYTES: usize = 4 * 1024;

/// How far into a long body its excerpt window is looked for; a match past
/// it excerpts the body's start instead. Searching a whole multi-hundred-
/// megabyte body for each query word cost a second, and a megabyte per
/// candidate still cost a third of one across a page's candidates.
const SNIPPET_SEARCH_BYTES: usize = 256 * 1024;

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
    /// The document's source key (see [`source_key`]): the key of its
    /// metadata row.
    pub key: String,
    pub id: String,
    pub content_type: SearchContentType,
    pub project_id: String,
    pub issue_id: Option<String>,
    pub job_id: Option<String>,
    /// The thread the document belongs to (see [`ThreadOwners`]).
    pub thread_id: Option<String>,
    /// Every issue and thread the document is filed under: its own, then a
    /// message's parties'. The `issue_id`/`thread_id` filters match any.
    issue_ids: Vec<String>,
    thread_ids: Vec<String>,
    /// Author-role facet (see `SearchFilters::role`); empty when not applicable.
    role: String,
    pub title: String,
    pub snippet: Excerpt,
    pub rank: f64,
    /// The query words this document holds: bit `i` is word `i` of
    /// [`SearchIndex::query_terms`], and each identifier's bit
    /// ([`QueryPhrase::bit`]) follows every word's. Zero for a hit the text
    /// index did not produce.
    pub matched: u64,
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
        snippet: Excerpt,
        rank: f64,
        created_at: i64,
    ) -> Self {
        Self {
            key: source_key(&SearchContentType::Event, &id),
            id,
            content_type: SearchContentType::Event,
            project_id,
            issue_ids: issue_id.iter().cloned().collect(),
            issue_id,
            job_id,
            thread_id: None,
            thread_ids: Vec::new(),
            role: String::new(),
            title,
            snippet,
            rank,
            matched: 0,
            created_at,
        }
    }
}

/// How many of a query's distinct words and identifiers take part in it.
/// Coverage is one bit per word or identifier, so past 64 the trailing words
/// are ignored (identifiers keep their bits).
pub const MAX_QUERY_TERMS: usize = 64;

/// One distinct word of a lexical query, as the index's analyzer reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryTerm {
    pub text: String,
    /// The query's last word (the word a searcher may still be typing), or a
    /// commit id (7 to 40 hex characters with a digit, so a short sha finds
    /// the full one): it also matches as a prefix.
    pub prefix: bool,
    /// Whether any indexed document holds the word in any of its forms (or,
    /// for a prefix word, a word it begins) in its title or body. A word the
    /// corpus never holds takes no part in matching, so it cannot keep any
    /// document from holding every word that can be held.
    pub in_corpus: bool,
    /// Documents holding the word, in title or body (the larger of the two
    /// fields' counts), summed over its typed spelling and its one-word forms.
    pub doc_freq: u64,
    /// Held by some document but by fewer than `DISTINCTIVE_SHARE` of them
    /// (or `DISTINCTIVE_FLOOR`, in a small corpus): a word that carries the
    /// query's topic, which coverage counts.
    pub distinctive: bool,
    /// The word's other indexed spellings, each of which holds it: the words
    /// sharing its stem, and a number with its unit joined or apart (an apart
    /// pair, written with a space, matches as a phrase). Empty for a word
    /// under four letters, a number, a commit id, or a word of an identifier.
    pub forms: Vec<String>,
}

/// A chunk of the query written without spaces that the analyzer splits into
/// several words joined by [`IDENTIFIER_JOINERS`] (a test path, an issue or
/// file reference, a lane identity): matched as a phrase, and ranked above
/// documents that only share its words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPhrase {
    /// As written, without surrounding punctuation.
    pub text: String,
    /// Its words, as the analyzer reads them.
    pub tokens: Vec<String>,
    /// Its bit in a hit's `matched`, after every word's.
    pub bit: u32,
    /// Documents holding its rarest word, in title or body.
    pub doc_freq: u64,
    /// Every one of its words is held by some document.
    pub in_corpus: bool,
    /// Its rarest word is held by fewer than `EXACT_SHARE` of the documents
    /// (or `DISTINCTIVE_FLOOR`, in a small corpus), so ranking gathers its
    /// documents and holding it forms a tier.
    pub counted: bool,
}

/// A lexical query's distinct words, in query order, and its identifiers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryTerms {
    pub terms: Vec<QueryTerm>,
    pub phrases: Vec<QueryPhrase>,
    /// Documents in the index when the words were counted.
    pub num_docs: u64,
}

impl QueryTerms {
    /// The bits of the distinctive words: the ones a hit's coverage counts.
    /// Identifiers are not among them.
    pub fn counted_mask(&self) -> u64 {
        self.terms
            .iter()
            .enumerate()
            .filter(|(_, term)| term.distinctive)
            .fold(0, |mask, (bit, _)| mask | 1 << bit)
    }

    /// The bits of the identifiers ranking's exact tier counts.
    pub fn exact_mask(&self) -> u64 {
        self.phrases
            .iter()
            .filter(|phrase| phrase.counted)
            .fold(0, |mask, phrase| mask | 1 << phrase.bit)
    }

    /// The distinctive words.
    pub fn counted(&self) -> Vec<&str> {
        self.terms
            .iter()
            .filter(|term| term.distinctive)
            .map(|term| term.text.as_str())
            .collect()
    }

    fn live_words(&self) -> Vec<String> {
        self.terms
            .iter()
            .filter(|term| term.in_corpus)
            .flat_map(|term| {
                std::iter::once(term.text.clone()).chain(
                    term.forms
                        .iter()
                        .filter(|form| !form.contains(' '))
                        .cloned(),
                )
            })
            .collect()
    }

    /// The words no document holds.
    pub fn dead(&self) -> Vec<&str> {
        self.terms
            .iter()
            .filter(|term| !term.in_corpus)
            .map(|term| term.text.as_str())
            .collect()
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
    operator_authored: Option<String>,
    /// Carrier coordinates for the alternate event address in metadata.
    authored_event: Option<(String, i32)>,
    created_at: i64,
    /// An event's turn and session, carried from its row so the locator can
    /// place it without reading the event (or its pack) again.
    turn_id: Option<String>,
    session_id: Option<String>,
    /// A message's parties (its sender's and every recipient's thread and
    /// issue), indexed beside the document's own thread and issue so a scoped
    /// search from any party finds it. Empty for every other kind.
    party_threads: Vec<String>,
    party_issues: Vec<String>,
    /// A direct's recipient jobs in position order, which the locator renders
    /// into its title. Not stored in the index.
    recipient_jobs: Vec<String>,
}

impl SearchDocument {
    fn push_party_thread(&mut self, thread_id: String) {
        if self.thread_id.as_ref() != Some(&thread_id) && !self.party_threads.contains(&thread_id) {
            self.party_threads.push(thread_id);
        }
    }

    fn push_party_issue(&mut self, issue_id: String) {
        if self.issue_id.as_ref() != Some(&issue_id) && !self.party_issues.contains(&issue_id) {
            self.party_issues.push(issue_id);
        }
    }
}

/// Raw timestamps at or above this are milliseconds: as seconds it would be
/// the year 5138, and as milliseconds it is March 1973.
const MILLISECONDS_FLOOR: i64 = 100_000_000_000;

/// How far past now a document's time may be once normalized.
const MAX_FUTURE_SECS: i64 = 30 * 365 * 24 * 60 * 60;

/// A timestamp in epoch seconds, whichever unit its writer used. Every
/// document's `created_at` passes through here at ingest, so the index and
/// the metadata file hold one unit and `since=`/`until=` compare like with
/// like. Thread tables in particular are written by agent SQL, which stamps
/// whatever it likes.
pub fn epoch_seconds(raw: i64) -> i64 {
    if raw >= MILLISECONDS_FLOOR {
        raw / 1000
    } else {
        raw
    }
}

/// A document whose time, normalized, still lies implausibly far ahead (a
/// microsecond stamp, or garbage). It is refused rather than written: it
/// would pass every `since=` and fail every `until=`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureTimestamp {
    pub key: String,
    pub created_at: i64,
}

impl std::fmt::Display for FutureTimestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "search document {} is dated {} (epoch seconds), more than 30 years ahead; not indexed",
            self.key, self.created_at
        )
    }
}

impl std::error::Error for FutureTimestamp {}

/// Refuse a document dated past `now` plus [`MAX_FUTURE_SECS`].
fn admit_time(document: &SearchDocument, now: i64) -> Result<(), FutureTimestamp> {
    if document.created_at > now.saturating_add(MAX_FUTURE_SECS) {
        return Err(FutureTimestamp {
            key: source_key(&document.content_type, &document.source_id),
            created_at: document.created_at,
        });
    }
    Ok(())
}

/// Ranked keys from [`SearchIndex::search_keys`].
#[derive(Debug, Clone, Default)]
pub struct SearchKeyHits {
    /// `(source key, rank)`, best first.
    pub hits: Vec<(String, f64)>,
    /// Every document the query matched, beyond the cap too.
    pub matched: usize,
}

/// A document's indexed text, from [`SearchIndex::stored_documents`].
#[derive(Debug, Clone, PartialEq)]
pub struct StoredBody {
    pub body: String,
    /// An excerpt of about 150 characters around the query's words, when a
    /// query was given.
    pub snippet: Option<Excerpt>,
}

/// One row of a thread's database, as a search document's text.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadRowDoc {
    pub table: String,
    /// The row's primary key (its rowid for a rowid table), as URI text.
    pub pk: String,
    /// The row's TEXT columns, one `column: value` line each.
    pub body: String,
    /// From a `ts` or `created_at` column when one parses.
    pub created_at: Option<i64>,
}

/// Reads thread databases for the index. Thread stores belong to the core
/// crate, which registers an implementation with
/// [`SearchIndex::set_thread_row_source`]; without one, thread rows are not
/// indexed.
#[async_trait::async_trait]
pub trait ThreadRowSource: Send + Sync {
    /// The indexable rows of `table`: those keyed by `pks`, or every row.
    async fn rows(
        &self,
        thread_id: &str,
        table: &str,
        pks: Option<&[String]>,
    ) -> DbResult<Vec<ThreadRowDoc>>;
    /// The thread's indexable tables: user tables with a single-column
    /// primary key or a rowid.
    async fn tables(&self, thread_id: &str) -> DbResult<Vec<String>>;
}

/// One document an [`ExternalSource`] supplies.
#[derive(Debug, Clone, PartialEq)]
pub struct ExternalDoc {
    pub content_type: SearchContentType,
    /// Unique within the scope and content type; it may hold colons.
    pub key: String,
    pub title: String,
    pub body: String,
    pub created_at: i64,
}

/// Text outside the database that the index holds: help pages, project
/// files, library definitions. Each source is registered once with
/// [`SearchIndex::add_external_source`] and fed by outbox rows whose
/// `source_table` is its own: `upsert` and `delete` name `{scope}:{key}`, and
/// `resync` names `{scope}`, which re-reads the scope and deletes the keys
/// it no longer lists. A scope is a project id, or empty for the workspace;
/// it is the documents' `project_id`, so the drain's project authority
/// covers them as it covers rows.
#[async_trait::async_trait]
pub trait ExternalSource: Send + Sync {
    /// The outbox `source_table` this source answers.
    fn source_table(&self) -> &'static str;
    /// Every content type its documents carry.
    fn content_types(&self) -> &'static [SearchContentType];
    /// The scopes it holds documents for in `db`, for a rebuild.
    async fn scopes(&self, db: &LocalDb) -> DbResult<Vec<String>>;
    /// The scope's documents: those keyed by `keys`, or every one.
    async fn documents(
        &self,
        db: &LocalDb,
        scope: &str,
        keys: Option<&[String]>,
    ) -> DbResult<Vec<ExternalDoc>>;
}

/// What one queued external entry asks of the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalOp {
    Upsert,
    Delete,
    Resync,
}

impl ExternalOp {
    fn as_str(self) -> &'static str {
        match self {
            ExternalOp::Upsert => "upsert",
            ExternalOp::Delete => "delete",
            ExternalOp::Resync => "resync",
        }
    }
}

/// One external outbox entry: `source_id` is `{scope}:{key}`, or `{scope}`
/// for a resync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalEntry {
    pub source_table: &'static str,
    pub content_type: SearchContentType,
    pub source_id: String,
    pub op: ExternalOp,
}

/// Queue external entries in one write.
pub async fn queue_external(db: &LocalDb, entries: Vec<ExternalEntry>) -> DbResult<()> {
    if entries.is_empty() {
        return Ok(());
    }
    write_external(db, entries, None).await.map(|_| ())
}

/// Queue external entries and move what `source` is indexed at in `scope`
/// from `previous` (`None`: no cursor yet) to `stamp`, in one transaction.
/// A source whose documents are read at the recorded stamp (a project's
/// files at a commit) needs both together: a drain between two writes would
/// read the old stamp for the new entries. The move is a compare-and-swap:
/// when the cursor is no longer `previous` (a concurrent refresh moved it
/// first) nothing is written and the result is `false`, so a refresh that
/// read an older head can never overwrite a newer one; its caller re-reads.
pub async fn queue_external_at(
    db: &LocalDb,
    entries: Vec<ExternalEntry>,
    source: &str,
    scope: &str,
    previous: Option<&str>,
    stamp: &str,
) -> DbResult<bool> {
    let cursor = Cursor {
        source: source.to_string(),
        scope: scope.to_string(),
        previous: previous.map(str::to_string),
        stamp: stamp.to_string(),
    };
    write_external(db, entries, Some(cursor)).await
}

#[derive(Clone)]
struct Cursor {
    source: String,
    scope: String,
    previous: Option<String>,
    stamp: String,
}

async fn write_external(
    db: &LocalDb,
    entries: Vec<ExternalEntry>,
    cursor: Option<Cursor>,
) -> DbResult<bool> {
    db.write(move |conn| {
        let entries = entries.clone();
        let cursor = cursor.clone();
        Box::pin(async move {
            if let Some(cursor) = cursor {
                let moved = match cursor.previous {
                    None => {
                        conn.execute(
                            "INSERT INTO search_source_cursors(source, project_id, stamp, updated_at)
                             VALUES (?1, ?2, ?3, unixepoch())
                             ON CONFLICT(source, project_id) DO NOTHING",
                            turso::params![cursor.source, cursor.scope, cursor.stamp],
                        )
                        .await?
                    }
                    Some(previous) => {
                        conn.execute(
                            "UPDATE search_source_cursors SET stamp = ?3, updated_at = unixepoch()
                             WHERE source = ?1 AND project_id = ?2 AND stamp = ?4",
                            turso::params![cursor.source, cursor.scope, cursor.stamp, previous],
                        )
                        .await?
                    }
                };
                if moved == 0 {
                    return Ok(false);
                }
            }
            for entry in entries {
                conn.execute(
                    "INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
                     VALUES (lower(hex(randomblob(16))), ?1, ?2, ?3, ?4, 'pending', unixepoch())",
                    turso::params![
                        entry.source_table,
                        entry.source_id,
                        entry.content_type.to_string(),
                        entry.op.as_str()
                    ],
                )
                .await?;
            }
            Ok(true)
        })
    })
    .await
}

/// The search document of one external document in `scope`.
fn external_document(scope: &str, doc: ExternalDoc) -> SearchDocument {
    SearchDocument {
        source_id: format!("{scope}:{}", doc.key),
        content_type: doc.content_type,
        project_id: scope.to_string(),
        issue_id: None,
        job_id: None,
        thread_id: None,
        role: String::new(),
        title: doc.title,
        body: doc.body,
        created_at: doc.created_at,
        turn_id: None,
        session_id: None,
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
        operator_authored: None,
        authored_event: None,
    }
}

/// The outbox `source_table` of a thread-database row. `source_id` is
/// `{thread_id}:{table}:{pk}` for an upsert or delete, and `{thread_id}:{table}`
/// or `{thread_id}` for a `resync`, which re-reads a table (or every table)
/// and drops the rows that are gone.
pub const THREAD_ROWS_OUTBOX_TABLE: &str = "thread_rows";

/// What one drained outbox entry does to the index and the metadata file.
enum Action {
    Upsert(Box<SearchDocument>),
    Delete(String),
    DeleteJobEvents(String),
}

/// A search's text query (for snippets), its filtered query (for retrieval),
/// each distinctive word's clause (for ranking's coverage), and each live
/// word's clause (for the words a returned hit holds).
struct PreparedQuery {
    snippet: Box<dyn Query>,
    search: Box<dyn Query>,
    coverage: Coverage,
    held: Coverage,
    /// The coverage bits that are identifiers (ranking's exact tier).
    exact: u64,
    /// The words the corpus holds, which a long body's excerpt centres on.
    words: Vec<String>,
}

/// Query words' clauses (each word in any of its forms) and identifiers'
/// phrase clauses, each by its bit in a hit's `matched`.
struct Coverage(Vec<(u32, Box<dyn Query>)>);

/// [`Coverage`]'s clauses as weights, shared by every segment's collector.
type WordWeights = Arc<Vec<(u32, Box<dyn Weight>)>>;

impl Coverage {
    /// The clauses as weights a collector can open per segment. Scoring is
    /// off: a clause only answers whether a document holds its word.
    fn weights(&self, searcher: &Searcher) -> DbResult<WordWeights> {
        let weights = self
            .0
            .iter()
            .map(|(bit, clause)| {
                Ok((
                    *bit,
                    clause.weight(EnableScoring::disabled_from_searcher(searcher))?,
                ))
            })
            .collect::<DbResult<Vec<_>>>()?;
        Ok(Arc::new(weights))
    }

    /// The words each of `addresses` holds, in order. Each word costs one seek
    /// per document, never a walk of its postings, so a word as common as
    /// "the" costs no more than a rare one: it suits a page of hits, where
    /// ranking's per-document coverage ([`ranked`]) would have to gather
    /// every document a common word holds.
    fn held_by(&self, searcher: &Searcher, addresses: &[DocAddress]) -> DbResult<Vec<u64>> {
        let mut held = vec![0u64; addresses.len()];
        let mut order: Vec<usize> = (0..addresses.len()).collect();
        order
            .sort_by_key(|&position| (addresses[position].segment_ord, addresses[position].doc_id));
        for (bit, weight) in self.weights(searcher)?.iter() {
            let mut open: Option<(u32, Box<dyn tantivy::query::Scorer>)> = None;
            for &position in &order {
                let DocAddress {
                    segment_ord,
                    doc_id,
                } = addresses[position];
                if open
                    .as_ref()
                    .is_none_or(|(segment, _)| *segment != segment_ord)
                {
                    let scorer = weight.scorer(searcher.segment_reader(segment_ord), 1.0)?;
                    open = Some((segment_ord, scorer));
                }
                let Some((_, scorer)) = open.as_mut() else {
                    continue;
                };
                let at = if scorer.doc() < doc_id {
                    scorer.seek(doc_id)
                } else {
                    scorer.doc()
                };
                if at == doc_id {
                    held[position] |= 1 << bit;
                }
            }
        }
        Ok(held)
    }
}

/// The two corpora one index holds, each ranked on its own statistics.
/// Records (issues, comments, messages, transcripts, ...) are short authored
/// rows; documents outside the database (files, help pages, library
/// definitions) are long natural text. Scored on one table, seven thousand
/// files would decide which words are distinctive for an issue. So a search
/// is either a records search, which never returns an outside document, or
/// an outside search, and each is scored, and judged distinctive, on its own
/// group's document counts, token counts and document frequencies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Group {
    Records,
    Outside,
}

impl Group {
    /// An outside search names only outside kinds; anything else, including
    /// no kind filter at all, is a records search.
    pub fn of(filters: &SearchFilters) -> Self {
        match &filters.content_types {
            Some(types)
                if !types.is_empty()
                    && types.iter().all(|content_type| {
                        content_type
                            .parse::<SearchContentType>()
                            .is_ok_and(|content_type| content_type.is_external())
                    }) =>
            {
                Group::Outside
            }
            _ => Group::Records,
        }
    }
}

/// A [`Group`]'s BM25 statistics. The outside group is small, so its figures
/// are counted directly; the records group's are the whole index's less the
/// outside group's. Document counts and document frequencies are exact. The
/// token totals (BM25's average field length) are not: Tantivy keeps each
/// document's field length quantized, so the outside group's total is a sum
/// of approximations, and a records search's average length can differ
/// slightly from a records-only index's. Exactness would need each
/// document's exact token count stored, a schema change that rebuilds the
/// index.
struct GroupStatistics<'a> {
    searcher: &'a Searcher,
    group: Group,
    outside: Box<dyn Query>,
    outside_docs: u64,
    outside_tokens: Mutex<HashMap<Field, u64>>,
    generation: u64,
    cache: &'a Mutex<Option<OutsideTotals>>,
}

/// The outside group's document count and per-field token totals for one
/// searcher generation. They change only when the index commits, so every
/// search of a generation shares them rather than walking the outside
/// documents again.
#[derive(Debug, Clone, Default)]
struct OutsideTotals {
    generation: u64,
    docs: u64,
    tokens: HashMap<Field, u64>,
}

impl<'a> GroupStatistics<'a> {
    fn new(index: &'a SearchIndex, searcher: &'a Searcher, group: Group) -> DbResult<Self> {
        let generation = searcher.generation().generation_id();
        let cached = index
            .outside_totals
            .lock()
            .ok()
            .and_then(|cache| cache.clone())
            .filter(|totals| totals.generation == generation);
        let outside: Box<dyn Query> = Box::new(BooleanQuery::new(
            SearchContentType::ALL
                .iter()
                .filter(|content_type| content_type.is_external())
                .map(|content_type| {
                    (
                        Occur::Should,
                        index.exact_filter_query(
                            index.fields.content_type,
                            &content_type.to_string(),
                        ),
                    )
                })
                .collect(),
        ));
        let (outside_docs, tokens) = match cached {
            Some(totals) => (totals.docs, totals.tokens),
            None => (
                searcher.search(outside.as_ref(), &Count)? as u64,
                HashMap::new(),
            ),
        };
        Ok(Self {
            searcher,
            group,
            outside,
            outside_docs,
            outside_tokens: Mutex::new(tokens),
            generation,
            cache: &index.outside_totals,
        })
    }

    /// Keep this generation's totals for the next search.
    fn remember(&self) {
        let tokens = self
            .outside_tokens
            .lock()
            .map(|tokens| tokens.clone())
            .unwrap_or_default();
        if let Ok(mut cache) = self.cache.lock() {
            *cache = Some(OutsideTotals {
                generation: self.generation,
                docs: self.outside_docs,
                tokens,
            });
        }
    }

    fn outside_doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        if self.outside_docs == 0 {
            return Ok(0);
        }
        let query = BooleanQuery::new(vec![
            (
                Occur::Must,
                Box::new(TermQuery::new(term.clone(), IndexRecordOption::Basic)) as Box<dyn Query>,
            ),
            (Occur::Must, self.outside.box_clone()),
        ]);
        Ok(self.searcher.search(&query, &Count)? as u64)
    }

    fn outside_token_count(&self, field: Field) -> tantivy::Result<u64> {
        if let Some(tokens) = self
            .outside_tokens
            .lock()
            .ok()
            .and_then(|cache| cache.get(&field).copied())
        {
            return Ok(tokens);
        }
        let mut tokens = 0u64;
        if self.outside_docs > 0 {
            for address in self
                .searcher
                .search(self.outside.as_ref(), &DocSetCollector)?
            {
                tokens += u64::from(
                    self.searcher
                        .segment_reader(address.segment_ord)
                        .get_fieldnorms_reader(field)?
                        .fieldnorm(address.doc_id),
                );
            }
        }
        if let Ok(mut cache) = self.outside_tokens.lock() {
            cache.insert(field, tokens);
        }
        self.remember();
        Ok(tokens)
    }

    /// The group's document frequency of `term` in the widest of `fields`.
    fn doc_freq_in(&self, text: &str, fields: &[Field]) -> DbResult<u64> {
        let mut freq = 0;
        for &field in fields {
            freq = freq.max(Bm25StatisticsProvider::doc_freq(
                self,
                &Term::from_field_text(field, text),
            )?);
        }
        Ok(freq)
    }
}

impl Bm25StatisticsProvider for GroupStatistics<'_> {
    fn total_num_tokens(&self, field: Field) -> tantivy::Result<u64> {
        let outside = self.outside_token_count(field)?;
        Ok(match self.group {
            Group::Outside => outside,
            Group::Records => self
                .searcher
                .total_num_tokens(field)?
                .saturating_sub(outside),
        })
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(match self.group {
            Group::Outside => self.outside_docs,
            Group::Records => self
                .searcher
                .total_num_docs()?
                .saturating_sub(self.outside_docs),
        })
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        let outside = self.outside_doc_freq(term)?;
        Ok(match self.group {
            Group::Outside => outside,
            Group::Records => self.searcher.doc_freq(term)?.saturating_sub(outside),
        })
    }
}

/// One database's share of a rebuild.
struct RebuildPart {
    documents: Vec<SearchDocument>,
    locator: Locator,
    pending_outbox_ids: Vec<String>,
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
const CARRIER_EVENT_TYPES: [&str; 5] = [
    "assistant",
    "text",
    "tool_result",
    "user",
    VISIBLE_ATTENTION_CARRIER,
];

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
    Resync,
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
    operator_authored: Option<Field>,
    created_at: Field,
}

/// Entries consumed by the serving generation while a replacement builds.
/// The replacement is unpublished, so this journal need not survive a crash.
#[derive(Default)]
pub struct SearchUpgradeChanges {
    entries: Vec<SearchOutboxEntry>,
    overflow: bool,
}

pub struct SearchIndex {
    index: Index,
    reader: IndexReader,
    /// Opened by the first write (see [`SearchIndex::with_writer`]): a writer
    /// takes the directory's `.tantivy-writer.lock`, reserves its memory
    /// budget and spawns indexing and merge threads, which an index that is
    /// only ever read never needs.
    writer: Mutex<Option<IndexWriter<TantivyDocument>>>,
    // Serialize source reads through commit and acknowledgement: a stale
    // snapshot must never overwrite a newer, already-acknowledged outbox drain.
    operation_gate: tokio::sync::Mutex<()>,
    upgrade_changes: Mutex<Option<SearchUpgradeChanges>>,
    fields: SearchFields,
    needs_rebuild: AtomicBool,
    /// The metadata file, `<index path>.db`, opened on first use.
    metadata_path: PathBuf,
    metadata: tokio::sync::OnceCell<Arc<LocalDb>>,
    thread_rows: OnceLock<Arc<dyn ThreadRowSource>>,
    external: std::sync::RwLock<Vec<Arc<dyn ExternalSource>>>,
    /// [`GroupStatistics`]' outside totals for the current searcher generation.
    outside_totals: Mutex<Option<OutsideTotals>>,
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
        Self::open(path.as_ref(), false)
    }

    /// Keep a complete predecessor generation available for ordinary search
    /// until its replacement has been built and published.
    pub fn open_for_serving(path: impl AsRef<Path>) -> DbResult<Self> {
        Self::open(path.as_ref(), true)
    }

    fn open(path: &Path, keep_predecessor: bool) -> DbResult<Self> {
        std::fs::create_dir_all(path)?;

        let schema = search_schema(true);
        let metadata_path = PathBuf::from(format!("{}.db", path.display()));
        let existed = path.join("meta.json").exists();
        let (index, needs_rebuild) = if existed {
            match Index::open_in_dir(path) {
                // Any difference from the current schema (a field's options
                // as well as its presence) rebuilds: documents indexed under
                // the old options would not answer the new queries.
                Ok(index) if index.schema() == schema => (index, false),
                Ok(index)
                    if keep_predecessor
                        && metadata_path.is_file()
                        && index.schema() == search_schema(false) =>
                {
                    (index, false)
                }
                _ => {
                    std::fs::remove_dir_all(path)?;
                    std::fs::create_dir_all(path)?;
                    (Index::create_in_dir(path, schema)?, true)
                }
            }
        } else {
            (Index::create_in_dir(path, schema)?, true)
        };
        let needs_rebuild = needs_rebuild || !metadata_path.exists();
        let fields = search_fields(&index.schema())?;

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;

        Ok(Self {
            index,
            reader,
            writer: Mutex::new(None),
            operation_gate: tokio::sync::Mutex::new(()),
            upgrade_changes: Mutex::new(None),
            fields,
            needs_rebuild: AtomicBool::new(needs_rebuild),
            metadata_path,
            metadata: tokio::sync::OnceCell::new(),
            thread_rows: OnceLock::new(),
            external: std::sync::RwLock::new(Vec::new()),
            outside_totals: Mutex::new(None),
        })
    }

    pub fn needs_schema_upgrade(&self) -> bool {
        self.fields.operator_authored.is_none()
    }

    fn metadata_version(&self) -> &'static str {
        if self.needs_schema_upgrade() {
            documents::PREDECESSOR_SCHEMA_VERSION
        } else {
            SEARCH_SCHEMA_VERSION
        }
    }

    pub fn needs_rebuild(&self) -> bool {
        self.needs_rebuild.load(Ordering::SeqCst)
    }

    /// Run `write` against the index writer, opening it on first use. Only
    /// the paths that change the index come through here, so an index that is
    /// only searched never holds the directory's writer lock.
    fn with_writer<R>(
        &self,
        write: impl FnOnce(&mut IndexWriter<TantivyDocument>) -> DbResult<R>,
    ) -> DbResult<R> {
        let mut slot = self
            .writer
            .lock()
            .map_err(|error| DbError::Search(format!("search writer lock poisoned: {error}")))?;
        let writer = match &mut *slot {
            Some(writer) => writer,
            empty => empty.insert(open_writer_with_retry(&self.index)?),
        };
        write(writer)
    }

    /// Register the reader of thread databases. The first registration wins.
    pub fn set_thread_row_source(&self, source: Arc<dyn ThreadRowSource>) {
        let _ = self.thread_rows.set(source);
    }

    /// Register an external source. A second registration for the same
    /// `source_table` replaces the first.
    pub fn add_external_source(&self, source: Arc<dyn ExternalSource>) {
        let mut sources = self
            .external
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sources.retain(|known| known.source_table() != source.source_table());
        sources.push(source);
    }

    fn external_sources(&self) -> Vec<Arc<dyn ExternalSource>> {
        self.external
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn external_source(&self, source_table: &str) -> Option<Arc<dyn ExternalSource>> {
        self.external_sources()
            .into_iter()
            .find(|source| source.source_table() == source_table)
    }

    /// Register every source `other` has: a generation built to replace
    /// `other` indexes what it indexes.
    pub fn inherit_sources(&self, other: &SearchIndex) {
        if let Some(thread_rows) = other.thread_rows.get() {
            self.set_thread_row_source(thread_rows.clone());
        }
        for source in other.external_sources() {
            self.add_external_source(source);
        }
    }

    /// The metadata version describes the generation being served, not the
    /// executable. The additive migration does not invalidate ordinary rows
    /// written by the predecessor or grant them authored evidence.
    pub async fn prepare(&self) -> DbResult<()> {
        let db = self.metadata_db().await?;
        if documents::schema_version(&db).await?.as_deref() != Some(self.metadata_version()) {
            self.needs_rebuild.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// The metadata file's database, opened and migrated on first use. A log
    /// past the fold threshold, left by a process that never folded it, folds
    /// here, so its rows stop being held in memory from the first use.
    pub async fn metadata_db(&self) -> DbResult<Arc<LocalDb>> {
        self.metadata
            .get_or_try_init(|| async {
                let migrations = documents::migrations(!self.needs_schema_upgrade());
                let db = LocalDb::open_lineage(&self.metadata_path, migrations).await?;
                MigrationRunner::new(migrations).run(&db).await?;
                documents::fold_if_past_threshold(&db).await;
                Ok::<_, DbError>(Arc::new(db))
            })
            .await
            .cloned()
    }

    /// Metadata rows by source key (at most 1,000 keys per statement).
    pub async fn document_metadata(
        &self,
        keys: &[String],
    ) -> DbResult<HashMap<String, SearchDocumentMeta>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        documents::rows_by_key(&*self.metadata_db().await?, keys).await
    }

    /// The newest stored version's time of each artifact. Every version is
    /// its own document; this is what a hit on an older one is compared
    /// against.
    pub async fn newest_artifact_versions(
        &self,
        artifacts: &[DocumentAddress],
    ) -> DbResult<HashMap<DocumentAddress, i64>> {
        if artifacts.is_empty() {
            return Ok(HashMap::new());
        }
        documents::newest_artifact_versions(&*self.metadata_db().await?, artifacts).await
    }

    /// The newest document stored at each address: a kept search result's
    /// title, kind and date as they are now, looked up by its address alone.
    pub async fn documents_at(
        &self,
        addresses: &[DocumentAddress],
    ) -> DbResult<HashMap<DocumentAddress, SearchDocumentMeta>> {
        if addresses.is_empty() {
            return Ok(HashMap::new());
        }
        documents::newest_at(
            &*self.metadata_db().await?,
            addresses,
            !self.needs_schema_upgrade(),
        )
        .await
    }

    pub async fn rebuild(&self, db: &LocalDb) -> DbResult<usize> {
        let metadata = self.metadata_db().await?;
        let _operation = self.operation_gate.lock().await;
        let part = self.rebuild_part(db).await?;
        let (indexed_count, mut pending) = self.write_rebuild(&metadata, vec![part]).await?;
        mark_applied(db, &pending.pop().unwrap_or_default()).await?;
        backfill::complete_all(db).await?;
        self.forget_unloaded_sources(db).await?;
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(indexed_count)
    }

    /// Build an unpublished generation without acknowledging work owed to the
    /// serving generation or marking a global backfill complete.
    pub async fn rebuild_shadow(self: &Arc<Self>, db: &LocalDb) -> DbResult<usize> {
        let metadata = self.metadata_db().await?;
        let metadata = metadata.as_ref();
        let _operation = self.operation_gate.lock().await;
        let owners = ThreadOwners::load_all(db).await?;
        let owners = &owners;
        let now = chrono::Utc::now().timestamp();
        documents::begin_rebuild(metadata).await?;
        self.with_writer(|writer| {
            writer.delete_all_documents()?;
            Ok(())
        })?;
        visit_rebuild_sources(db, |batch| {
            Box::pin(self.append_shadow_page(db, metadata, owners, batch, false, now))
        })
        .await?;
        visit_event_documents(db, |batch, packed| {
            Box::pin(self.append_shadow_page(db, metadata, owners, batch, packed, now))
        })
        .await?;
        self.visit_thread_row_documents(db, |batch| {
            Box::pin(self.append_shadow_page(db, metadata, owners, batch, false, now))
        })
        .await?;
        let external = self.load_external_documents(db).await;
        if !external.is_empty() {
            self.append_shadow_page(db, metadata, owners, external, false, now)
                .await?;
        }
        let index = self.clone();
        let count = tokio::task::spawn_blocking(move || {
            index.with_writer(|writer| {
                writer.commit()?;
                Ok(())
            })?;
            index.reader.reload()?;
            Ok::<_, DbError>(index.reader.searcher().num_docs() as usize)
        })
        .await
        .map_err(|error| DbError::Search(format!("Search rebuild writer stopped: {error}")))??;
        documents::finish_rebuild(metadata, self.metadata_version()).await?;
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(count)
    }

    async fn append_shadow_page(
        self: &Arc<Self>,
        db: &LocalDb,
        metadata: &LocalDb,
        owners: &ThreadOwners,
        mut batch: Vec<SearchDocument>,
        packed: bool,
        now: i64,
    ) -> DbResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        owners.tag_all(&mut batch);
        let locator = Locator::load(db, batch.iter()).await?;
        let index = self.clone();
        let rows = tokio::task::spawn_blocking(move || {
            index.with_writer(|writer| {
                let mut rows = Vec::new();
                for mut document in batch {
                    if let Err(refused) = admit_time(&document, now) {
                        log::warn!("search: {refused}");
                        continue;
                    }
                    // Eviction can publish a pack after a hot page was read.
                    // The packed projection is authoritative for that key.
                    if packed {
                        let key = source_key(&document.content_type, &document.source_id);
                        writer.delete_term(Term::from_field_text(index.fields.source_key, &key));
                    }
                    rows.extend(locator.locate(&mut document));
                    writer.add_document(index.tantivy_document(document))?;
                }
                Ok(rows)
            })
        })
        .await
        .map_err(|error| DbError::Search(format!("Search rebuild writer stopped: {error}")))??;
        documents::append_rebuild_rows(metadata, rows).await
    }

    /// Reopen the metadata contract and verify that its sampled keys resolve
    /// in the committed Tantivy reader before publishing either store.
    pub async fn validate_upgrade(&self) -> DbResult<()> {
        self.prepare().await?;
        if self.needs_rebuild() || self.needs_schema_upgrade() {
            return Err(DbError::Search(
                "Replacement search generation is incomplete".into(),
            ));
        }
        let metadata = self.metadata_db().await?;
        let keys = metadata
            .query_all(
                "SELECT key FROM search_documents ORDER BY key LIMIT 16",
                (),
                |row| row.text(0),
            )
            .await?;
        if self.stored_documents(&keys, None)?.len() != keys.len() {
            return Err(DbError::Search(
                "Replacement search documents and metadata do not agree".into(),
            ));
        }
        Ok(())
    }

    /// Call before the shadow starts reading source data.
    pub async fn start_upgrade_capture(&self) {
        let _operation = self.operation_gate.lock().await;
        *self.upgrade_changes.lock().unwrap() = Some(SearchUpgradeChanges::default());
    }

    /// Take the queued entries in original drain order. The last take must run
    /// with serving drains excluded until the new generation is published.
    pub async fn take_upgrade_changes(&self, finish: bool) -> SearchUpgradeChanges {
        let _operation = self.operation_gate.lock().await;
        let mut capture = self.upgrade_changes.lock().unwrap();
        if finish {
            capture.take().unwrap_or_default()
        } else {
            capture.as_mut().map(std::mem::take).unwrap_or_default()
        }
    }

    pub async fn replay_upgrade_changes(
        &self,
        db: &LocalDb,
        projects: &[String],
        changes: SearchUpgradeChanges,
    ) -> DbResult<()> {
        let _operation = self.operation_gate.lock().await;
        if changes.overflow {
            return Err(DbError::Search(
                "Search changed too quickly to catch up; the prior index is still serving".into(),
            ));
        }
        let mut entries = changes.entries.into_iter();
        loop {
            let batch: Vec<_> = entries.by_ref().take(DRAIN_BATCH).collect();
            if batch.is_empty() {
                return Ok(());
            }
            self.apply_entries(db, Some(projects), batch, false).await?;
        }
    }

    /// Rebuilds the index from the source rows of EVERY supplied database.
    ///
    /// Like [`rebuild`], but collects documents from all databases BEFORE the
    /// single `delete_all_documents`, so rebuilding never drops already-applied
    /// rows that live in another open database (e.g. a team replica). Documents
    /// are URI-keyed and URIs are project-encoded, so one index serves all
    /// databases without collision.
    pub async fn rebuild_many(&self, dbs: &[std::sync::Arc<LocalDb>]) -> DbResult<usize> {
        let metadata = self.metadata_db().await?;
        let _operation = self.operation_gate.lock().await;
        let mut parts = Vec::with_capacity(dbs.len());
        for db in dbs {
            parts.push(self.rebuild_part(db).await?);
        }
        let (indexed_count, pending) = self.write_rebuild(&metadata, parts).await?;
        // Each database's drained outbox ids, marked applied only after the
        // rebuild commits.
        for (db, outbox_ids) in dbs.iter().zip(pending) {
            mark_applied(db, &outbox_ids).await?;
            backfill::complete_all(db).await?;
            self.forget_unloaded_sources(db).await?;
        }
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(indexed_count)
    }

    /// Every document one database sources, tagged with its thread, and the
    /// coordinates that place them.
    async fn rebuild_part(&self, db: &LocalDb) -> DbResult<RebuildPart> {
        let mut snapshot = load_rebuild_snapshot(db).await?;
        // Events are indexed separately so archived rows reconstruct from git
        // coordinates before their text is indexed (a SQL json_extract over a
        // gitcoord/zstd stub would index nothing). Live `full` events pass
        // through reconstruction untouched.
        snapshot.documents.extend(load_event_documents(db).await?);
        snapshot
            .documents
            .extend(self.load_thread_row_documents(db).await?);
        snapshot
            .documents
            .extend(self.load_external_documents(db).await);
        ThreadOwners::load_all(db)
            .await?
            .tag_all(&mut snapshot.documents);
        let locator = Locator::load(db, snapshot.documents.iter()).await?;
        Ok(RebuildPart {
            documents: snapshot.documents,
            locator,
            pending_outbox_ids: snapshot.pending_outbox_ids,
        })
    }

    /// Replace the index with `parts`' documents, then the metadata file with
    /// their rows. Returns the document count and each part's outbox ids.
    async fn write_rebuild(
        &self,
        metadata: &LocalDb,
        parts: Vec<RebuildPart>,
    ) -> DbResult<(usize, Vec<Vec<String>>)> {
        let mut indexed_count = 0;
        let mut rows = Vec::new();
        let mut pending = Vec::with_capacity(parts.len());
        let now = chrono::Utc::now().timestamp();
        self.with_writer(|writer| {
            writer.delete_all_documents()?;
            for part in parts {
                // Consumed one by one, so each body is handed to the writer
                // and dropped while the metadata rows accumulate.
                for mut document in part.documents {
                    if let Err(refused) = admit_time(&document, now) {
                        log::warn!("search: {refused}");
                        continue;
                    }
                    indexed_count += 1;
                    rows.extend(part.locator.locate(&mut document));
                    writer.add_document(self.tantivy_document(document))?;
                }
                pending.push(part.pending_outbox_ids);
            }
            writer.commit()?;
            Ok(())
        })?;
        self.reader.reload()?;
        documents::rewrite_all(metadata, rows, self.metadata_version()).await?;
        Ok((indexed_count, pending))
    }

    /// The rows of every thread's database, when a reader is registered. A
    /// store that cannot be read is skipped with a warning: one broken thread
    /// must not hold every other document out of the index.
    async fn load_thread_row_documents(&self, db: &LocalDb) -> DbResult<Vec<SearchDocument>> {
        let mut documents = Vec::new();
        self.visit_thread_row_documents(db, |batch| {
            documents.extend(batch);
            Box::pin(async { Ok(()) })
        })
        .await?;
        Ok(documents)
    }

    async fn visit_thread_row_documents<'a>(
        &self,
        db: &LocalDb,
        mut visit: impl FnMut(Vec<SearchDocument>) -> RebuildVisit<'a> + Send,
    ) -> DbResult<()> {
        let Some(source) = self.thread_rows.get() else {
            return Ok(());
        };
        let threads = db
            .query_all("SELECT id, project_id FROM threads", (), |row| {
                Ok((row.text(0)?, row.text(1)?))
            })
            .await?;
        let now = chrono::Utc::now().timestamp();
        for (thread_id, project_id) in threads {
            match thread_documents(source.as_ref(), &thread_id, &project_id, None, now).await {
                Ok(rows) => visit(rows).await?,
                Err(error) => {
                    log::warn!("search: thread {thread_id}'s database was not indexed: {error}")
                }
            }
        }
        Ok(())
    }

    /// A rebuild replaces every document, so a source that was not registered
    /// when it ran (one the orchestrator registers after a startup rebuild)
    /// has none left. Its recorded stamps no longer describe the index, so
    /// they are forgotten, and its next sweep indexes it from scratch.
    async fn forget_unloaded_sources(&self, db: &LocalDb) -> DbResult<()> {
        let loaded: Vec<String> = self
            .external_sources()
            .iter()
            .map(|source| source.source_table().to_string())
            .collect();
        let rows = db
            .query_all(
                "SELECT DISTINCT source FROM search_source_cursors",
                (),
                |row| row.text(0),
            )
            .await?;
        for source in rows.into_iter().filter(|source| !loaded.contains(source)) {
            db.execute(
                "DELETE FROM search_source_cursors WHERE source = ?1",
                (source,),
            )
            .await?;
        }
        Ok(())
    }

    /// Every external source's documents in every scope it holds. A source
    /// or scope that cannot be read is skipped with a warning, as a thread
    /// store is: it must not hold the rest of the rebuild out.
    async fn load_external_documents(&self, db: &LocalDb) -> Vec<SearchDocument> {
        let mut documents = Vec::new();
        for source in self.external_sources() {
            let scopes = match source.scopes(db).await {
                Ok(scopes) => scopes,
                Err(error) => {
                    log::warn!("search: {} was not indexed: {error}", source.source_table());
                    continue;
                }
            };
            for scope in scopes {
                match source.documents(db, &scope, None).await {
                    Ok(docs) => {
                        documents.extend(docs.into_iter().map(|doc| external_document(&scope, doc)))
                    }
                    Err(error) => log::warn!(
                        "search: {} scope {scope:?} was not indexed: {error}",
                        source.source_table()
                    ),
                }
            }
        }
        documents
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

    /// The project of the first indexed document `query` matches.
    fn indexed_project(&self, query: &dyn Query) -> DbResult<Option<String>> {
        let searcher = self.reader.searcher();
        let docs = searcher.search(query, &TopDocs::with_limit(1).order_by_score())?;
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

    /// One drain batch: read the source rows the pending entries name, then
    /// (1) commit the index, (2) write the metadata rows in one transaction,
    /// (3) acknowledge the entries. A crash between steps leaves the entries
    /// pending, and replaying them is idempotent in both halves.
    async fn apply_pending_locked(
        &self,
        db: &LocalDb,
        project_ids: Option<&[String]>,
    ) -> DbResult<usize> {
        let entries = self.pending_entries(db).await?;
        self.apply_entries(db, project_ids, entries, true).await
    }

    async fn apply_entries(
        &self,
        db: &LocalDb,
        project_ids: Option<&[String]>,
        entries: Vec<SearchOutboxEntry>,
        acknowledge: bool,
    ) -> DbResult<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        let metadata = self.metadata_db().await?;

        // Several entries for one source collapse to the last: it alone
        // describes the source's current state.
        let last: HashMap<(&str, &str), usize> = entries
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                (
                    (entry.source_table.as_str(), entry.source_id.as_str()),
                    index,
                )
            })
            .collect();
        let latest: Vec<bool> = entries
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                last[&(entry.source_table.as_str(), entry.source_id.as_str())] == index
            })
            .collect();

        // Every entry is acknowledged: applied, superseded, skipped, or a
        // thread re-tag, which applies after the documents commit. The one
        // exception is an entry for an external source not registered yet
        // (the orchestrator registers some after startup): it stays pending
        // rather than being read as a delete.
        let unregistered: HashSet<String> = entries
            .iter()
            .filter(|entry| {
                entry.content_type.is_external()
                    && self.external_source(&entry.source_table).is_none()
            })
            .map(|entry| entry.id.clone())
            .collect();
        let mut applied_ids: Vec<String> = entries
            .iter()
            .filter(|entry| !unregistered.contains(&entry.id))
            .map(|entry| entry.id.clone())
            .collect();
        // Entries whose external source could not be read this time: left
        // pending, so the next drain retries them.
        let mut unread: HashSet<String> = HashSet::new();
        let mut actions: Vec<Action> = Vec::new();
        let mut retagged_issues: Vec<String> = Vec::new();
        for (entry, latest) in entries.iter().zip(latest) {
            if !latest || unregistered.contains(&entry.id) {
                continue;
            }
            if entry.retags_issue_thread() {
                // Authorized by the issue row's project: the issue's own
                // document may not be indexed yet.
                let project = issue_project(db, &entry.source_id).await?;
                if project.is_some_and(|project| {
                    project_ids.is_none_or(|projects| projects.contains(&project))
                }) {
                    retagged_issues.push(entry.source_id.clone());
                }
                continue;
            }
            if entry.deletes_job_events() {
                actions.push(Action::DeleteJobEvents(entry.source_id.clone()));
                continue;
            }
            if entry.source_table == THREAD_ROWS_OUTBOX_TABLE {
                self.thread_row_actions(db, &metadata, entry, &mut actions)
                    .await?;
                continue;
            }
            if let Some(source) = self.external_source(&entry.source_table) {
                if !external_actions(db, &metadata, source.as_ref(), entry, &mut actions).await? {
                    unread.insert(entry.id.clone());
                }
                continue;
            }
            if entry.source_table == "authored_event" {
                let (run_id, event_id): (String, String) =
                    serde_json::from_str(&entry.source_id)
                        .map_err(|error| DbError::Search(error.to_string()))?;
                actions.push(match load_carrier_document(db, &run_id, &event_id).await? {
                    Some(document) => Action::Upsert(Box::new(document)),
                    None => Action::Delete(source_key(&SearchContentType::Event, &event_id)),
                });
                continue;
            }
            let key = source_key(&entry.content_type, &entry.source_id);
            match entry.op {
                SearchOutboxOp::Delete => actions.push(Action::Delete(key)),
                // Only thread rows resync.
                SearchOutboxOp::Resync => {}
                SearchOutboxOp::Upsert => {
                    let hot_event = match entry.content_type {
                        SearchContentType::Event => {
                            Some(self.hot_event(db, &entry.source_id).await?)
                        }
                        _ => None,
                    };
                    let document = match hot_event {
                        Some(HotEvent::Missing) => {
                            // The row left the hot table without this upsert
                            // applying: either history eviction archived it
                            // into its pack (which keeps its document, and
                            // deletes the trigger's delete op), or it was
                            // deleted, which queued its own delete op after
                            // this one. Either way the index is left alone.
                            continue;
                        }
                        Some(HotEvent::Stub) => {
                            // An archived event's inline row is a
                            // gitcoord/zstd stub: the SQL source query would
                            // read the stub and index nothing, so the event
                            // reconstructs first (as in rebuild).
                            // Reconstruction yields the original text, so
                            // re-adding replaces an already-indexed document
                            // with identical content, and indexes events
                            // whose pending upsert had not yet applied when
                            // the row was archived.
                            match load_event_document(db, &entry.source_id, true).await? {
                                Some(document) => Some(document),
                                // No reconstructable document: keep whatever
                                // the index already holds rather than delete
                                // without re-adding.
                                None => continue,
                            }
                        }
                        Some(HotEvent::Inline) => {
                            load_event_document(db, &entry.source_id, false).await?
                        }
                        None => self.load_document(db, entry).await?,
                    };
                    actions.push(match document {
                        Some(document) => Action::Upsert(Box::new(document)),
                        None => Action::Delete(key),
                    });
                }
            }
        }

        if let Some(projects) = project_ids {
            let mut authorized = Vec::with_capacity(actions.len());
            for action in actions {
                let project = match &action {
                    Action::Upsert(document) => Some(document.project_id.clone()),
                    // A deleted row can no longer name its project. Consult
                    // its stored index identity before authorizing the delete,
                    // then the metadata row: a replay after the index commit
                    // finds only the latter.
                    Action::Delete(key) => match self.indexed_project(
                        self.exact_filter_query(self.fields.source_key, key)
                            .as_ref(),
                    )? {
                        Some(project) => Some(project),
                        None => documents::recorded_project(&metadata, key).await?,
                    },
                    Action::DeleteJobEvents(job_id) => {
                        match self.indexed_project(self.job_events_query(job_id).as_ref())? {
                            Some(project) => Some(project),
                            None => documents::recorded_job_project(&metadata, job_id).await?,
                        }
                    }
                };
                if project.is_some_and(|project| projects.contains(&project)) {
                    authorized.push(action);
                }
            }
            actions = authorized;
        }

        let upserts = || {
            actions.iter().filter_map(|action| match action {
                Action::Upsert(document) => Some(document.as_ref()),
                _ => None,
            })
        };
        let owners = ThreadOwners::load_for(db, upserts()).await?;
        let locator = Locator::load(db, upserts()).await?;
        let retags = issue_subtree_threads(db, retagged_issues).await?;

        let mut changes = Vec::with_capacity(actions.len());
        let now = chrono::Utc::now().timestamp();
        self.with_writer(|writer| {
            for action in actions {
                match action {
                    Action::DeleteJobEvents(job_id) => {
                        writer.delete_query(self.job_events_query(&job_id))?;
                        changes.push(MetaChange::DeleteJobEvents(job_id));
                    }
                    Action::Delete(key) => {
                        writer.delete_term(Term::from_field_text(self.fields.source_key, &key));
                        changes.push(MetaChange::Delete(key));
                    }
                    Action::Upsert(mut document) => {
                        owners.tag(&mut document);
                        let key = source_key(&document.content_type, &document.source_id);
                        writer.delete_term(Term::from_field_text(self.fields.source_key, &key));
                        if let Err(refused) = admit_time(&document, now) {
                            log::warn!("search: {refused}");
                            changes.push(MetaChange::Delete(key));
                            continue;
                        }
                        changes.push(match locator.locate(&mut document) {
                            Some(meta) => MetaChange::Upsert(Box::new(meta)),
                            None => MetaChange::Delete(key),
                        });
                        writer.add_document(self.tantivy_document(*document))?;
                    }
                }
            }

            writer.commit()?;
            Ok(())
        })?;

        self.reader.reload()?;
        if !retags.is_empty() {
            changes.extend(self.retag_issue_documents(&retags)?);
        }
        documents::apply_changes(&metadata, changes).await?;
        applied_ids.retain(|id| !unread.contains(id));
        if acknowledge {
            // Record before acknowledging: even if a retry is needed, the
            // shadow replays idempotently and no acknowledged row can escape.
            if let Some(capture) = self.upgrade_changes.lock().unwrap().as_mut() {
                if capture.entries.len().saturating_add(entries.len()) > UPGRADE_CAPTURE_LIMIT {
                    capture.entries = Vec::new();
                    capture.overflow = true;
                } else if !capture.overflow {
                    capture.entries.extend(entries);
                }
            }
            mark_applied(db, &applied_ids).await?;
        }
        documents::fold_if_past_threshold(&metadata).await;
        Ok(applied_ids.len())
    }

    /// The actions of one [`THREAD_ROWS_OUTBOX_TABLE`] entry. A thread store
    /// that cannot be read leaves the index as it is (with a warning) rather
    /// than holding the rest of the queue behind it.
    async fn thread_row_actions(
        &self,
        db: &LocalDb,
        metadata: &LocalDb,
        entry: &SearchOutboxEntry,
        actions: &mut Vec<Action>,
    ) -> DbResult<()> {
        let key = source_key(&SearchContentType::ThreadRow, &entry.source_id);
        if entry.op == SearchOutboxOp::Delete {
            actions.push(Action::Delete(key));
            return Ok(());
        }
        let Some(source) = self.thread_rows.get() else {
            return Ok(());
        };
        let (thread_id, rest) = entry
            .source_id
            .split_once(':')
            .map_or((entry.source_id.as_str(), None), |(thread, rest)| {
                (thread, Some(rest))
            });
        let project_id = db
            .query_opt(
                "SELECT project_id FROM threads WHERE id = ?1",
                (thread_id.to_string(),),
                |row| row.text(0),
            )
            .await?;
        let now = chrono::Utc::now().timestamp();
        let result = match entry.op {
            SearchOutboxOp::Upsert => {
                let Some((table, pk)) = rest.and_then(|rest| rest.split_once(':')) else {
                    return Ok(());
                };
                match &project_id {
                    Some(project_id) => {
                        let pks = [pk.to_string()];
                        source.rows(thread_id, table, Some(&pks)).await.map(|rows| {
                            match rows.into_iter().next() {
                                Some(row) => vec![Action::Upsert(Box::new(thread_row_document(
                                    thread_id, project_id, row, now,
                                )))],
                                None => vec![Action::Delete(key)],
                            }
                        })
                    }
                    None => Ok(vec![Action::Delete(key)]),
                }
            }
            _ => {
                let indexed = documents::thread_row_keys(metadata, thread_id, rest).await?;
                let current = match &project_id {
                    Some(project_id) => {
                        thread_documents(source.as_ref(), thread_id, project_id, rest, now).await
                    }
                    // The thread is gone: so is everything indexed from it.
                    None => Ok(Vec::new()),
                };
                current.map(|current| {
                    let present: HashSet<String> = current
                        .iter()
                        .map(|document| source_key(&document.content_type, &document.source_id))
                        .collect();
                    let mut resynced: Vec<Action> = indexed
                        .into_iter()
                        .filter(|key| !present.contains(key))
                        .map(Action::Delete)
                        .collect();
                    resynced.extend(
                        current
                            .into_iter()
                            .map(|document| Action::Upsert(Box::new(document))),
                    );
                    resynced
                })
            }
        };
        match result {
            Ok(resolved) => actions.extend(resolved),
            Err(error) => log::warn!(
                "search: thread rows {} were not applied: {error}",
                entry.source_id
            ),
        }
        Ok(())
    }

    /// Rewrite the thread of every indexed document of each issue, from the
    /// document's stored fields. It reads the index only after this drain's
    /// upserts have committed: re-adding a copy read before them would put back
    /// the content they replaced. Returns the metadata changes that follow.
    fn retag_issue_documents(
        &self,
        threads: &HashMap<String, Option<String>>,
    ) -> DbResult<Vec<MetaChange>> {
        let searcher = self.reader.searcher();
        let mut retagged = Vec::new();
        for (issue_id, thread_id) in threads {
            let query = self.exact_filter_query(self.fields.issue_id, issue_id);
            for address in searcher.search(query.as_ref(), &DocSetCollector)? {
                let mut document =
                    self.stored_document(&searcher.doc::<TantivyDocument>(address)?)?;
                // A message filed under the issue only as a party keeps its
                // own thread; its party thread refreshes when it is next
                // indexed.
                if document.issue_id.as_ref() != Some(issue_id) {
                    continue;
                }
                if document.thread_id != *thread_id {
                    document.thread_id = thread_id.clone();
                    retagged.push(document);
                }
            }
        }
        if retagged.is_empty() {
            return Ok(Vec::new());
        }
        let mut changes = Vec::with_capacity(retagged.len());
        self.with_writer(|writer| {
            for document in retagged {
                let key = source_key(&document.content_type, &document.source_id);
                writer.delete_term(Term::from_field_text(self.fields.source_key, &key));
                changes.push(MetaChange::Retag {
                    key,
                    thread_id: document.thread_id.clone(),
                });
                writer.add_document(self.tantivy_document(document))?;
            }
            writer.commit()?;
            Ok(())
        })?;
        self.reader.reload()?;
        Ok(changes)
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

    /// The text query (for snippets) and the filtered query (for retrieval),
    /// or `None` when the search cannot match anything.
    fn prepared_query(
        &self,
        searcher: &Searcher,
        query: &str,
        filters: &SearchFilters,
        project_ids: Option<&[String]>,
    ) -> DbResult<Option<PreparedQuery>> {
        let query = query.trim();
        if query.is_empty()
            || filters
                .content_types
                .as_ref()
                .is_some_and(|content_types| content_types.is_empty())
        {
            return Ok(None);
        }
        let fields = self.filtered_query_fields(filters.title_only, filters.authored)?;
        let statistics = GroupStatistics::new(self, searcher, Group::of(filters))?;
        let terms = self.terms_in(searcher, &statistics, query, &fields)?;
        let Some((text_query, coverage, held)) = self.build_text_query(&terms, &fields) else {
            return Ok(None);
        };
        let snippet = text_query.box_clone();
        let search = self.filtered_query(text_query, filters, project_ids);
        Ok(Some(PreparedQuery {
            snippet,
            search,
            coverage,
            held,
            exact: terms.exact_mask(),
            words: terms.live_words(),
        }))
    }

    /// `in=title` restricts matching to the title field alone; otherwise a
    /// query matches over both title and body.
    fn query_fields(&self, title_only: bool) -> Vec<Field> {
        if title_only {
            vec![self.fields.title]
        } else {
            vec![self.fields.title, self.fields.body]
        }
    }

    fn snippet_field(
        &self,
        authored: Option<cairn_common::contract::AuthoredSearch>,
    ) -> DbResult<Field> {
        match authored {
            Some(cairn_common::contract::AuthoredSearch::Operator) => {
                self.fields.operator_authored.ok_or_else(|| {
                    DbError::Search(
                        "Verified operator search requires the pending search index upgrade".into(),
                    )
                })
            }
            None => Ok(self.fields.body),
        }
    }

    fn filtered_query_fields(
        &self,
        title_only: bool,
        authored: Option<cairn_common::contract::AuthoredSearch>,
    ) -> DbResult<Vec<Field>> {
        if authored.is_some() {
            Ok(vec![self.snippet_field(authored)?])
        } else {
            Ok(self.query_fields(title_only))
        }
    }

    pub fn query_terms_for_filters(
        &self,
        query: &str,
        filters: &SearchFilters,
    ) -> DbResult<QueryTerms> {
        let searcher = self.reader.searcher();
        let statistics = GroupStatistics::new(self, &searcher, Group::of(filters))?;
        self.terms_in(
            &searcher,
            &statistics,
            query,
            &self.filtered_query_fields(filters.title_only, filters.authored)?,
        )
    }

    /// The words the index's analyzer reads `text` as: what tells which of a
    /// query's words a passage the index did not match (a semantic hit's
    /// excerpt) holds.
    pub fn analyze(&self, text: &str) -> DbResult<Vec<String>> {
        self.tokenize(text)
    }

    /// The distinct words `query` searches for, as [`Self::search`] reads
    /// it: bit `i` of a hit's `matched` is word `i`. Read as a records search
    /// reads it.
    pub fn query_terms(&self, query: &str, title_only: bool) -> DbResult<QueryTerms> {
        let searcher = self.reader.searcher();
        let statistics = GroupStatistics::new(self, &searcher, Group::Records)?;
        self.terms_in(
            &searcher,
            &statistics,
            query,
            &self.query_fields(title_only),
        )
    }

    fn terms_in(
        &self,
        searcher: &Searcher,
        statistics: &GroupStatistics<'_>,
        query: &str,
        fields: &[Field],
    ) -> DbResult<QueryTerms> {
        let num_docs = statistics.total_num_docs()?;
        let floor = |share: f64| (share * num_docs as f64).max(DISTINCTIVE_FLOOR);

        let mut phrases: Vec<QueryPhrase> = Vec::new();
        let mut identifier_words: HashSet<String> = HashSet::new();
        for chunk in query.split_whitespace() {
            let Some(text) = identifier(chunk) else {
                continue;
            };
            let tokens = self.tokenize(text)?;
            if tokens.len() < 2
                || phrases.len() >= MAX_QUERY_TERMS / 2
                || phrases.iter().any(|phrase| phrase.tokens == tokens)
            {
                continue;
            }
            identifier_words.extend(tokens.iter().cloned());
            phrases.push(QueryPhrase {
                text: text.to_string(),
                tokens,
                bit: 0,
                doc_freq: 0,
                in_corpus: false,
                counted: false,
            });
        }

        let tokens = self.tokenize(query)?;
        let last = tokens.len().saturating_sub(1);
        let mut terms: Vec<QueryTerm> = Vec::new();
        for (index, token) in tokens.iter().enumerate() {
            let prefix = index == last || commit_id(token);
            if let Some(term) = terms.iter_mut().find(|term| term.text == *token) {
                term.prefix |= prefix;
            } else if terms.len() + phrases.len() < MAX_QUERY_TERMS {
                terms.push(QueryTerm {
                    text: token.clone(),
                    prefix,
                    in_corpus: false,
                    doc_freq: 0,
                    distinctive: false,
                    forms: Vec::new(),
                });
            }
        }

        let mut stems = Stems::new();
        for term in &mut terms {
            let expands = term.text.chars().count() >= 4
                && !term.text.chars().any(|c| c.is_ascii_digit())
                && !identifier_words.contains(&term.text);
            if expands {
                term.forms = self.stem_forms(searcher, &mut stems, &term.text, fields)?;
            }
        }
        for (carriers, form) in unit_forms(query) {
            for term in terms
                .iter_mut()
                .filter(|term| carriers.contains(&term.text))
            {
                if !term.forms.contains(&form) {
                    term.forms.push(form.clone());
                }
            }
        }

        let threshold = floor(DISTINCTIVE_SHARE);
        for term in &mut terms {
            let mut freq = statistics.doc_freq_in(&term.text, fields)?;
            for form in &term.forms {
                let words: Vec<&str> = form.split(' ').collect();
                freq += if words.len() > 1 {
                    self.phrase_freq(searcher, &words, fields)?
                } else {
                    statistics.doc_freq_in(form, fields)?
                };
            }
            term.doc_freq = freq;
            term.in_corpus = freq > 0 || self.prefix_in_corpus(searcher, term, fields)?;
            term.distinctive = freq > 0 && (freq as f64) < threshold;
        }

        let exact_threshold = floor(EXACT_SHARE);
        for (offset, phrase) in phrases.iter_mut().enumerate() {
            phrase.bit = (terms.len() + offset) as u32;
            let mut rarest = u64::MAX;
            for token in &phrase.tokens {
                rarest = rarest.min(statistics.doc_freq_in(token, fields)?);
            }
            phrase.doc_freq = rarest;
            phrase.in_corpus = rarest > 0;
            phrase.counted = phrase.in_corpus && (rarest as f64) < exact_threshold;
        }
        Ok(QueryTerms {
            terms,
            phrases,
            num_docs,
        })
    }

    /// Documents holding `words` as a phrase, in title or body (the larger of
    /// the two fields' counts). A phrase has no stored frequency, so this is
    /// a search; it runs only for a number written apart from its unit.
    fn phrase_freq(&self, searcher: &Searcher, words: &[&str], fields: &[Field]) -> DbResult<u64> {
        let mut freq = 0;
        for &field in fields {
            let phrase = PhraseQuery::new(
                words
                    .iter()
                    .map(|word| Term::from_field_text(field, word))
                    .collect(),
            );
            freq = freq.max(searcher.search(&phrase, &Count)? as u64);
        }
        Ok(freq)
    }

    /// The indexed words, other than `word` itself, that share its stem
    /// ([`Stems::of`]), at most [`MAX_FORMS`] of them. The term dictionary
    /// is read from the stem (less a trailing `e` or `i`, which a surface form
    /// may not keep: `note` from `noting`, `happi` from `happy`).
    fn stem_forms(
        &self,
        searcher: &Searcher,
        stems: &mut Stems,
        word: &str,
        fields: &[Field],
    ) -> DbResult<Vec<String>> {
        let stem = stems.of(word);
        let trimmed = stem.trim_end_matches(['e', 'i']);
        let start = if trimmed.chars().count() >= 3 {
            trimmed
        } else {
            stem.as_str()
        };
        let mut forms: Vec<String> = Vec::new();
        let mut read: HashSet<Vec<u8>> = HashSet::new();
        for segment in searcher.segment_readers() {
            for &field in fields {
                let index = segment.inverted_index(field)?;
                let mut stream = index.terms().range().ge(start.as_bytes()).into_stream()?;
                let mut scanned = 0;
                while scanned < FORM_SCAN_LIMIT && stream.advance() {
                    let key = stream.key();
                    if !key.starts_with(start.as_bytes()) {
                        break;
                    }
                    scanned += 1;
                    if !read.insert(key.to_vec()) {
                        continue;
                    }
                    let Ok(candidate) = std::str::from_utf8(key) else {
                        continue;
                    };
                    if candidate != word && stems.of(candidate) == stem {
                        forms.push(candidate.to_string());
                        if forms.len() >= MAX_FORMS {
                            return Ok(forms);
                        }
                    }
                }
            }
        }
        forms.sort();
        Ok(forms)
    }

    /// Whether the corpus holds a word the trailing query word begins.
    fn prefix_in_corpus(
        &self,
        searcher: &Searcher,
        term: &QueryTerm,
        fields: &[Field],
    ) -> DbResult<bool> {
        if !term.prefix {
            return Ok(false);
        }
        for segment in searcher.segment_readers() {
            for &field in fields {
                let index = segment.inverted_index(field)?;
                let mut stream = index
                    .terms()
                    .range()
                    .ge(term.text.as_bytes())
                    .into_stream()?;
                if stream.advance() && stream.key().starts_with(term.text.as_bytes()) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn search_scoped(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
        project_ids: Option<&[String]>,
    ) -> DbResult<Vec<SearchIndexHit>> {
        // `limit` is exact and `None` is every match: the caller owns any page
        // size (`cairn_core::search` applies the model-facing one).
        let filters = filters.unwrap_or_default();
        let limit = filters.limit;
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let searcher = self.reader.searcher();
        let Some(prepared) = self.prepared_query(&searcher, query, &filters, project_ids)? else {
            return Ok(Vec::new());
        };
        let snippet_field = self.snippet_field(filters.authored)?;
        let mut snippet_generator =
            SnippetGenerator::create(&searcher, prepared.snippet.as_ref(), snippet_field)?;
        snippet_generator.set_max_num_chars(SNIPPET_CHARS);

        // TopDocs needs a concrete size; an unlimited search sizes it by
        // counting the matches, so it collects exactly every one.
        let collect = match limit {
            Some(limit) => limit,
            None => searcher.search(prepared.search.as_ref(), &Count)?,
        };
        if collect == 0 {
            return Ok(Vec::new());
        }
        let coverage = prepared.coverage.weights(&searcher)?;
        let statistics = GroupStatistics::new(self, &searcher, Group::of(&filters))?;
        let top_docs = searcher.search_with_statistics_provider(
            prepared.search.as_ref(),
            &ranked(collect, coverage, prepared.exact),
            &statistics,
        )?;
        let addresses: Vec<DocAddress> = top_docs.iter().map(|(_, address)| *address).collect();
        let held = prepared.held.held_by(&searcher, &addresses)?;

        let mut hits = Vec::new();
        for ((mut key, address), held) in top_docs.into_iter().zip(held) {
            key.matched = held;
            let doc = searcher.doc::<TantivyDocument>(address)?;
            let hit = self.hit_from_doc(
                &doc,
                key,
                &snippet_generator,
                snippet_field,
                &prepared.words,
            )?;
            if hit_matches_filters(&hit, &filters) {
                hits.push(hit);
                if limit.is_some_and(|limit| hits.len() >= limit) {
                    break;
                }
            }
        }

        Ok(hits)
    }

    /// Ranked source keys for a search: the same query, filters and ranking as
    /// [`Self::search`], capped at `cap` (`None` is every match), with the keys
    /// read from the `source_key` fast field rather than the document store,
    /// and the total number of matching documents counted alongside.
    pub fn search_keys(
        &self,
        query: &str,
        filters: &SearchFilters,
        project_ids: Option<&[String]>,
        cap: Option<usize>,
    ) -> DbResult<SearchKeyHits> {
        if cap == Some(0) || project_ids.is_some_and(<[String]>::is_empty) {
            return Ok(SearchKeyHits::default());
        }
        let searcher = self.reader.searcher();
        let Some(prepared) = self.prepared_query(&searcher, query, filters, project_ids)? else {
            return Ok(SearchKeyHits::default());
        };
        let search_query = prepared.search;
        let exact = prepared.exact;
        let coverage = prepared.coverage.weights(&searcher)?;
        let statistics = GroupStatistics::new(self, &searcher, Group::of(filters))?;
        let (top_docs, matched) = match cap {
            Some(cap) => searcher.search_with_statistics_provider(
                search_query.as_ref(),
                &(ranked(cap, coverage, exact), Count),
                &statistics,
            )?,
            // TopDocs needs a concrete size: count the matches, then collect
            // exactly every one.
            None => {
                let matched = searcher.search(search_query.as_ref(), &Count)?;
                if matched == 0 {
                    return Ok(SearchKeyHits::default());
                }
                let top_docs = searcher.search_with_statistics_provider(
                    search_query.as_ref(),
                    &ranked(matched, coverage, exact),
                    &statistics,
                )?;
                (top_docs, matched)
            }
        };
        let mut columns: HashMap<u32, Option<tantivy::columnar::StrColumn>> = HashMap::new();
        let mut hits = Vec::with_capacity(top_docs.len());
        for (rank, address) in top_docs {
            let column = columns.entry(address.segment_ord).or_insert_with(|| {
                searcher
                    .segment_reader(address.segment_ord)
                    .fast_fields()
                    .str("source_key")
                    .ok()
                    .flatten()
            });
            let Some(column) = column else {
                continue;
            };
            let Some(ord) = column.term_ords(address.doc_id).next() else {
                continue;
            };
            let mut key = String::new();
            if column.ord_to_str(ord, &mut key)? {
                hits.push((key, f64::from(rank.score)));
            }
        }
        Ok(SearchKeyHits { hits, matched })
    }

    /// The indexed text of each key, with a highlighted excerpt when `query`
    /// is given. A key the index does not hold is absent.
    pub fn stored_documents(
        &self,
        keys: &[String],
        query: Option<&str>,
    ) -> DbResult<HashMap<String, StoredBody>> {
        self.stored_documents_with_projection(keys, query, None)
    }

    /// Keep the ordinary body for SQL documents, but render a hit's snippet
    /// from the same authored field used to retrieve it.
    pub fn stored_documents_for_snippets(
        &self,
        keys: &[String],
        query: &str,
        authored: cairn_common::contract::AuthoredSearch,
    ) -> DbResult<HashMap<String, StoredBody>> {
        self.stored_documents_with_projection(keys, Some(query), Some(authored))
    }

    fn stored_documents_with_projection(
        &self,
        keys: &[String],
        query: Option<&str>,
        authored: Option<cairn_common::contract::AuthoredSearch>,
    ) -> DbResult<HashMap<String, StoredBody>> {
        let searcher = self.reader.searcher();
        let fields = self.filtered_query_fields(false, authored)?;
        let snippet_field = self.snippet_field(authored)?;
        // Excerpts of outside documents read the words as an outside search
        // does: a word only files hold is in their corpus, not the records'.
        let group = if !keys.is_empty()
            && keys.iter().all(|key| {
                key.split_once(':')
                    .and_then(|(content_type, _)| content_type.parse::<SearchContentType>().ok())
                    .is_some_and(|content_type| content_type.is_external())
            }) {
            Group::Outside
        } else {
            Group::Records
        };
        let statistics = GroupStatistics::new(self, &searcher, group)?;
        let terms = match query.map(str::trim).filter(|query| !query.is_empty()) {
            Some(query) => Some(self.terms_in(&searcher, &statistics, query, &fields)?),
            None => None,
        };
        let words = terms
            .as_ref()
            .map(QueryTerms::live_words)
            .unwrap_or_default();
        let snippet_generator = match &terms {
            Some(terms) => self
                .build_text_query(terms, &fields)
                .map(|(text_query, _, _)| {
                    SnippetGenerator::create(&searcher, text_query.as_ref(), snippet_field).map(
                        |mut generator| {
                            generator.set_max_num_chars(SNIPPET_CHARS);
                            generator
                        },
                    )
                })
                .transpose()?,
            None => None,
        };
        let mut stored = HashMap::with_capacity(keys.len());
        for key in keys {
            if stored.contains_key(key) {
                continue;
            }
            let term = TermQuery::new(
                Term::from_field_text(self.fields.source_key, key),
                IndexRecordOption::Basic,
            );
            let Some((_, address)) = searcher
                .search(&term, &TopDocs::with_limit(1).order_by_score())?
                .into_iter()
                .next()
            else {
                continue;
            };
            let doc = searcher.doc::<TantivyDocument>(address)?;
            let body = doc_text(&doc, self.fields.body)?;
            let snippet_body = doc
                .get_first(snippet_field)
                .and_then(|value| value.as_str());
            let snippet = snippet_generator
                .as_ref()
                .zip(snippet_body)
                .map(|(generator, text)| snippet_text(generator, &doc, text, &words));
            stored.insert(key.clone(), StoredBody { body, snippet });
        }
        Ok(stored)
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

    /// Build the scored text query, its coverage clauses, and every live
    /// word's and identifier's clause (for the words a returned hit holds).
    ///
    /// Every word the corpus holds becomes a `Should` clause, so a multi-word
    /// query is a scored disjunction: one document need not hold every word.
    /// That matters because the corpus is largely single-event documents, and a
    /// conversation spreads its vocabulary across adjacent events — requiring
    /// all words in one document made every multi-word question about a
    /// discussion structurally unanswerable. A word no document holds is left
    /// out entirely, so it can neither match nor stand between a document and
    /// holding every word that can be held.
    ///
    /// Ranking, not exclusion, does the filtering. It weighs the query's
    /// identifiers first: a document holding more of them, each as a phrase,
    /// ranks above one that only shares their words. Then coverage: a document
    /// holding more of the query's distinctive words (`DISTINCTIVE_SHARE`,
    /// `DISTINCTIVE_FLOOR`) ranks above one holding fewer, however often the
    /// fewer repeat. BM25 orders documents that hold as many. A word is held
    /// in any of its forms (`QueryTerm::forms`). Each distinctive word's clause
    /// and each counted identifier's phrase is returned as [`Coverage`] for
    /// the collector to count. Consumers that group event hits into
    /// conversation spans then count a span's words across its turns (see
    /// `cairn_core::search`).
    ///
    /// Identifiers join the query as `Should` clauses beside the words, so a
    /// document holding only an identifier is still a candidate.
    ///
    /// A floor of required matches scales with query length
    /// (`TOKENS_PER_REQUIRED_MATCH`) so a long question is not answered by its
    /// filler words alone.
    ///
    /// Within a token, each field contributes a forgiving `Should` of an exact
    /// term plus — only on the trailing token, the word the user is still typing,
    /// or a commit id — a prefix-fuzzy term. That is classic search-as-you-type
    /// without fuzzing words the user already finished, the biggest source of
    /// fuzz noise. Title-field clauses are boosted so title matches outrank body
    /// matches.
    fn build_text_query(
        &self,
        terms: &QueryTerms,
        fields: &[Field],
    ) -> Option<(Box<dyn Query>, Coverage, Coverage)> {
        let live: Vec<(u32, Box<dyn Query>)> = terms
            .terms
            .iter()
            .enumerate()
            .filter(|(_, term)| term.in_corpus)
            .map(|(bit, term)| (bit as u32, self.word_clause(term, term.prefix, fields)))
            .collect();
        let phrases: Vec<&QueryPhrase> = terms
            .phrases
            .iter()
            .filter(|phrase| phrase.in_corpus)
            .collect();
        let words: Option<Box<dyn Query>> = match live.len() {
            0 => None,
            1 => Some(live[0].1.box_clone()),
            count => {
                let clauses: Vec<(Occur, Box<dyn Query>)> = live
                    .iter()
                    .map(|(_, clause)| (Occur::Should, clause.box_clone()))
                    .collect();
                Some(Box::new(BooleanQuery::with_minimum_required_clauses(
                    clauses,
                    required_matches(count),
                )))
            }
        };
        let text_query: Box<dyn Query> = match (words, phrases.is_empty()) {
            (None, true) => return None,
            (Some(words), true) => words,
            (words, false) => Box::new(BooleanQuery::new(
                words
                    .into_iter()
                    .chain(
                        phrases
                            .iter()
                            .map(|phrase| self.phrase_clause(&phrase.tokens, fields, true)),
                    )
                    .map(|clause| (Occur::Should, clause))
                    .collect(),
            )),
        };
        // A word counts in any of its forms but never by prefix: the trailing
        // word's prefix widens what matches, but gathering every word it
        // begins would make counting as costly as a common word.
        let clauses = |keep_word: fn(&QueryTerm) -> bool, keep_phrase: fn(&QueryPhrase) -> bool| {
            Coverage(
                terms
                    .terms
                    .iter()
                    .enumerate()
                    .filter(|(_, term)| keep_word(term))
                    .map(|(bit, term)| (bit as u32, self.word_clause(term, false, fields)))
                    .chain(
                        terms
                            .phrases
                            .iter()
                            .filter(|phrase| keep_phrase(phrase))
                            .map(|phrase| {
                                (
                                    phrase.bit,
                                    self.phrase_clause(&phrase.tokens, fields, false),
                                )
                            }),
                    )
                    .collect(),
            )
        };
        Some((
            text_query,
            clauses(|term| term.distinctive, |phrase| phrase.counted),
            clauses(|term| term.in_corpus, |phrase| phrase.in_corpus),
        ))
    }

    /// A query word's cross-field clause: its typed spelling (see
    /// [`Self::token_clause`]) and, at [`FORM_WEIGHT`], each of its other
    /// forms.
    fn word_clause(&self, term: &QueryTerm, prefix: bool, fields: &[Field]) -> Box<dyn Query> {
        let typed = self.token_clause(&term.text, prefix, fields);
        if term.forms.is_empty() {
            return typed;
        }
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Should, typed)];
        for form in &term.forms {
            let words: Vec<&str> = form.split(' ').collect();
            let clause = if words.len() > 1 {
                self.phrase_clause(&words, fields, true)
            } else {
                self.token_clause(form, false, fields)
            };
            clauses.push((
                Occur::Should,
                Box::new(BoostQuery::new(clause, FORM_WEIGHT)),
            ));
        }
        Box::new(BooleanQuery::new(clauses))
    }

    /// `words` as a phrase in any of `fields`, the title's boosted when
    /// `boost` is set.
    fn phrase_clause<S: AsRef<str>>(
        &self,
        words: &[S],
        fields: &[Field],
        boost: bool,
    ) -> Box<dyn Query> {
        let inner: Vec<(Occur, Box<dyn Query>)> = fields
            .iter()
            .map(|&field| {
                let phrase: Box<dyn Query> = Box::new(PhraseQuery::new(
                    words
                        .iter()
                        .map(|word| Term::from_field_text(field, word.as_ref()))
                        .collect(),
                ));
                (
                    Occur::Should,
                    boost_if(phrase, boost && field == self.fields.title),
                )
            })
            .collect();
        Box::new(BooleanQuery::new(inner))
    }

    /// A single token's cross-field `Should` group (see `build_text_query`).
    fn token_clause(&self, token: &str, is_last: bool, fields: &[Field]) -> Box<dyn Query> {
        // `is_last`: the word also matches as a prefix.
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

        if let Some(until) = filters.until {
            let until_query = RangeQuery::new(
                Bound::Unbounded,
                Bound::Included(Term::from_field_i64(self.fields.created_at, until)),
            );
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(Box::new(until_query), 0.0)),
            ));
        }

        // Must-not clauses need a positive clause beside them, which the text
        // query always is.
        for content_type in &filters.exclude_content_types {
            clauses.push((
                Occur::MustNot,
                self.exact_filter_query(self.fields.content_type, content_type),
            ));
        }
        for key in &filters.exclude_keys {
            clauses.push((
                Occur::MustNot,
                self.exact_filter_query(self.fields.source_key, key),
            ));
        }
        for prefix in &filters.exclude_key_prefixes {
            clauses.push((Occur::MustNot, self.key_prefix_query(prefix)));
        }
        // A records search never returns an outside document; an outside one
        // names its kinds in `content_types`.
        if Group::of(filters) == Group::Records {
            for content_type in SearchContentType::ALL
                .iter()
                .filter(|content_type| content_type.is_external())
            {
                clauses.push((
                    Occur::MustNot,
                    self.exact_filter_query(self.fields.content_type, &content_type.to_string()),
                ));
            }
        }
        if let Some(scope) = &filters.library_project {
            // Must not: a library definition of any other scope.
            let library = SearchContentType::LIBRARY
                .iter()
                .map(|content_type| {
                    (
                        Occur::Should,
                        self.exact_filter_query(
                            self.fields.content_type,
                            &content_type.to_string(),
                        ),
                    )
                })
                .collect();
            clauses.push((
                Occur::MustNot,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(BooleanQuery::new(library)) as Box<dyn Query>,
                    ),
                    (
                        Occur::MustNot,
                        self.exact_filter_query(self.fields.project_id, scope),
                    ),
                ])),
            ));
        }
        if let Some(project) = &filters.file_project {
            // Must not: a file of any other project.
            clauses.push((
                Occur::MustNot,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        self.exact_filter_query(
                            self.fields.content_type,
                            &SearchContentType::File.to_string(),
                        ),
                    ),
                    (
                        Occur::MustNot,
                        self.exact_filter_query(self.fields.project_id, project),
                    ),
                ])),
            ));
        }

        if clauses.len() == 1 {
            clauses.pop().expect("text query must be present").1
        } else {
            Box::new(BooleanQuery::new(clauses))
        }
    }

    /// Every document whose source key starts with `prefix`: the term range
    /// from `prefix` up to, not including, its successor.
    fn key_prefix_query(&self, prefix: &str) -> Box<dyn Query> {
        let term = |text: &str| Term::from_field_text(self.fields.source_key, text);
        let upper = prefix_successor(prefix)
            .map_or(Bound::Unbounded, |upper| Bound::Excluded(term(&upper)));
        Box::new(ConstScoreQuery::new(
            Box::new(RangeQuery::new(Bound::Included(term(prefix)), upper)),
            0.0,
        ))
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

    /// The oldest [`DRAIN_BATCH`] pending entries, in the order they were
    /// queued. Insertion order, not `created_at`: triggers stamp that from
    /// their source row, in seconds or milliseconds depending on the table.
    async fn pending_entries(&self, db: &LocalDb) -> DbResult<Vec<SearchOutboxEntry>> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT id, source_table, source_id, content_type, op
                             FROM search_outbox
                             WHERE status = 'pending'
                             ORDER BY rowid
                             LIMIT {DRAIN_BATCH}"
                        ),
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
        // The document's own issue and thread are each field's first value
        // (empty when absent), and a message's parties follow: the fields are
        // multi-valued, so a term filter matches any of them.
        doc.add_text(self.fields.issue_id, document.issue_id.unwrap_or_default());
        for issue_id in document.party_issues {
            doc.add_text(self.fields.issue_id, issue_id);
        }
        doc.add_text(self.fields.job_id, document.job_id.unwrap_or_default());
        doc.add_text(
            self.fields.thread_id,
            document.thread_id.unwrap_or_default(),
        );
        for thread_id in document.party_threads {
            doc.add_text(self.fields.thread_id, thread_id);
        }
        doc.add_text(self.fields.role, document.role);
        doc.add_text(self.fields.title, document.title);
        doc.add_text(self.fields.body, document.body);
        if let (Some(field), Some(text)) =
            (self.fields.operator_authored, document.operator_authored)
        {
            doc.add_text(field, text);
        }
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
            operator_authored: self
                .fields
                .operator_authored
                .and_then(|field| doc_texts(doc, field).next()),
            authored_event: None,
            created_at: doc_i64(doc, self.fields.created_at)?,
            turn_id: None,
            session_id: None,
            party_threads: doc_texts(doc, self.fields.thread_id).skip(1).collect(),
            party_issues: doc_texts(doc, self.fields.issue_id).skip(1).collect(),
            recipient_jobs: Vec::new(),
        })
    }

    fn hit_from_doc(
        &self,
        doc: &TantivyDocument,
        key: RankKey,
        snippet_generator: &SnippetGenerator,
        snippet_field: Field,
        words: &[String],
    ) -> DbResult<SearchIndexHit> {
        let content_type: SearchContentType = doc_text(doc, self.fields.content_type)?
            .parse::<SearchContentType>()
            .map_err(DbError::Search)?;
        let body = doc_text(doc, snippet_field)?;

        Ok(SearchIndexHit {
            key: doc_text(doc, self.fields.source_key)?,
            id: doc_text(doc, self.fields.source_id)?,
            content_type,
            project_id: doc_text(doc, self.fields.project_id)?,
            issue_id: empty_to_none(doc_text(doc, self.fields.issue_id)?),
            job_id: empty_to_none(doc_text(doc, self.fields.job_id)?),
            thread_id: empty_to_none(doc_text(doc, self.fields.thread_id)?),
            issue_ids: doc_texts(doc, self.fields.issue_id)
                .filter(|value| !value.is_empty())
                .collect(),
            thread_ids: doc_texts(doc, self.fields.thread_id)
                .filter(|value| !value.is_empty())
                .collect(),
            role: doc_text(doc, self.fields.role)?,
            title: doc_text(doc, self.fields.title)?,
            snippet: snippet_text(snippet_generator, doc, &body, words),
            rank: f64::from(key.score),
            matched: key.matched,
            created_at: doc_i64(doc, self.fields.created_at)?,
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl SearchIndex {
    /// Replace the index and its metadata with `fixture`: each document's
    /// metadata row and the body indexed under it. The key's content-type
    /// prefix names the document's type; the title is the row's.
    ///
    /// `background` adds that many documents of `background_body` with no
    /// metadata row and no project, which no scoped search returns: they stand
    /// in for the rest of a large corpus, so a word's rarity weighs as it
    /// would there.
    pub async fn load_fixture(
        &self,
        fixture: Vec<(SearchDocumentMeta, String)>,
        background: usize,
        background_body: &str,
    ) -> DbResult<()> {
        let metadata = self.metadata_db().await?;
        let mut rows = Vec::with_capacity(fixture.len());
        self.with_writer(|writer| {
            writer.delete_all_documents()?;
            for index in 0..background {
                writer.add_document(self.tantivy_document(SearchDocument {
                    source_id: format!("background-{index}"),
                    content_type: SearchContentType::Post,
                    project_id: "background".to_string(),
                    issue_id: None,
                    job_id: None,
                    thread_id: None,
                    role: String::new(),
                    title: String::new(),
                    body: background_body.to_string(),
                    operator_authored: None,
                    authored_event: None,
                    created_at: 0,
                    turn_id: None,
                    session_id: None,
                    party_threads: Vec::new(),
                    party_issues: Vec::new(),
                    recipient_jobs: Vec::new(),
                }))?;
            }
            for (meta, body) in fixture {
                let (content_type, source_id) = meta.key.split_once(':').ok_or_else(|| {
                    DbError::Search(format!("fixture key {} names no content type", meta.key))
                })?;
                let content_type: SearchContentType =
                    content_type.parse().map_err(DbError::Search)?;
                writer.add_document(self.tantivy_document(SearchDocument {
                    source_id: source_id.to_string(),
                    content_type,
                    project_id: meta.project_id.clone(),
                    issue_id: meta.issue.map(|number| number.to_string()),
                    job_id: meta.job_id.clone(),
                    thread_id: meta.thread_id.clone(),
                    role: meta.role.clone(),
                    title: meta.title.clone(),
                    body,
                    operator_authored: None,
                    authored_event: None,
                    created_at: meta.created_at,
                    turn_id: None,
                    session_id: None,
                    party_threads: Vec::new(),
                    party_issues: Vec::new(),
                    recipient_jobs: Vec::new(),
                }))?;
                rows.push(meta);
            }
            writer.commit()?;
            Ok(())
        })?;
        self.reader.reload()?;
        documents::rewrite_all(&metadata, rows, self.metadata_version()).await
    }
}

fn search_schema(with_operator_authored: bool) -> Schema {
    let mut builder = Schema::builder();
    let stored_string = STRING | STORED;
    // FAST so ranked key lists read a column instead of the document store.
    builder.add_text_field("source_key", stored_string.clone() | FAST);
    builder.add_text_field("source_id", stored_string.clone());
    builder.add_text_field("content_type", stored_string.clone());
    builder.add_text_field("project_id", stored_string.clone());
    builder.add_text_field("issue_id", stored_string.clone());
    builder.add_text_field("job_id", stored_string.clone());
    builder.add_text_field("thread_id", stored_string.clone());
    builder.add_text_field("role", stored_string);
    builder.add_text_field("title", TEXT | STORED);
    builder.add_text_field("body", TEXT | STORED);
    if with_operator_authored {
        builder.add_text_field("operator_authored", TEXT | STORED);
    }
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
        operator_authored: schema.get_field("operator_authored").ok(),
        created_at: schema.get_field("created_at")?,
    })
}

// Each source's SELECT, shared by the single-row drain (`source_query`) and the
// rebuild (`REBUILD_SOURCES`) so the two cannot drift. Columns: 0 id,
// 1 content type, 2 project, 3 issue, 4 job, 5 title, 6 body, 7 created_at;
// messages reserve 8 and 9, then add 10 role, 11 thread, 12 the recipient
// parties and 13 the sender party (`message_parties`). Events use the history
// projection so authored evidence sees exactly the same reconstructed carrier.

/// An issue's body is its description and a `labels:` line.
macro_rules! issues_select {
    () => {
        "SELECT i.id, 'issue', i.project_id, i.id, NULL, i.title,
                COALESCE(i.description, '') || COALESCE(char(10) || 'labels: ' || (
                    SELECT group_concat(l.name, ', ')
                      FROM issue_labels il JOIN labels l ON l.id = il.label_id
                     WHERE il.issue_id = i.id), ''),
                i.created_at
         FROM issues i"
    };
}

macro_rules! comments_select {
    () => {
        "SELECT c.id, 'comment', i.project_id, c.issue_id, NULL,
                CASE WHEN c.source = 'user' THEN 'User Comment' ELSE 'Agent Comment' END,
                c.content,
                c.created_at
         FROM comments c
         JOIN issues i ON i.id = c.issue_id"
    };
}

/// An artifact's title is its own string `title` (a plan's, a PR's), falling
/// back to its type when it has none or one of only whitespace. Its body is its
/// `content`; else, for the `{title, body}` shape (PR bodies, reports,
/// implementation and verification records), the title and body together;
/// else its `summary`; else its title alone.
macro_rules! artifacts_select {
    () => {
        "SELECT a.id, 'artifact', j.project_id, j.issue_id, a.job_id,
                COALESCE(
                    NULLIF(trim(CASE WHEN json_type(a.data, '$.title') = 'text'
                                     THEN json_extract(a.data, '$.title') END,
                                ' ' || char(9) || char(10) || char(11) || char(12)
                                    || char(13)), ''),
                    a.artifact_type
                ),
                COALESCE(
                    json_extract(a.data, '$.content'),
                    CASE WHEN json_extract(a.data, '$.body') IS NOT NULL THEN
                        COALESCE(json_extract(a.data, '$.title') || char(10), '')
                            || json_extract(a.data, '$.body')
                    END,
                    json_extract(a.data, '$.summary'),
                    json_extract(a.data, '$.title'),
                    ''
                ),
                a.created_at
         FROM artifacts a
         JOIN jobs j ON j.id = a.job_id
         WHERE a.job_id IS NOT NULL"
    };
}

/// A tenet's body is its statement and rationale, then its verdict and the
/// verdict comment once answered.
macro_rules! tenets_select {
    () => {
        "SELECT t.id, 'tenet', t.project_id, NULL, NULL, t.statement,
                t.statement || char(10) || char(10) || COALESCE(t.rationale, '')
                    || COALESCE(char(10) || char(10) || 'verdict: ' || t.verdict, '')
                    || COALESCE(char(10) || 'comment: ' || t.comment, ''),
                t.created_at
         FROM tenets t"
    };
}

/// A message, placed by the rule its URI's read applies (`message_in_project`
/// in cairn-resources): a channel message in the project its channel names
/// (`KEY` for a project board, `KEY/NUMBER` for an issue, a thread's id); a
/// direct in the project of its first recipient job. A direct also takes that
/// recipient's issue and thread. The role is `system` for a machine sender,
/// `operator` for the operator (in-app as `operator`, through a channel as
/// `operator via ...`, on a thread's opening as `external`), else `agent`.
macro_rules! messages_select {
    () => {
        "SELECT m.id, 'message',
                CASE m.channel_type
                    WHEN 'project' THEN (
                        SELECT p.id FROM projects p WHERE lower(p.key) = lower(m.channel_id))
                    WHEN 'issue' THEN (
                        SELECT p.id FROM projects p
                         WHERE lower(p.key) = lower(substr(m.channel_id, 1, instr(m.channel_id, '/') - 1)))
                    WHEN 'thread' THEN (SELECT t.project_id FROM threads t WHERE t.id = m.channel_id)
                    ELSE (
                        SELECT COALESCE(ri.project_id, rj.project_id)
                          FROM message_recipients r
                          JOIN jobs rj ON rj.id = r.recipient_job_id
                          LEFT JOIN issues ri ON ri.id = rj.issue_id
                         WHERE r.message_id = m.id
                         ORDER BY r.position LIMIT 1)
                END,
                CASE m.channel_type
                    WHEN 'issue' THEN (
                        SELECT i.id FROM issues i JOIN projects p ON p.id = i.project_id
                         WHERE lower(p.key) = lower(substr(m.channel_id, 1, instr(m.channel_id, '/') - 1))
                           AND i.number = CAST(substr(m.channel_id, instr(m.channel_id, '/') + 1) AS INTEGER))
                    WHEN 'direct' THEN (
                        SELECT COALESCE(rj.issue_id, rp.issue_id)
                          FROM message_recipients r
                          JOIN jobs rj ON rj.id = r.recipient_job_id
                          LEFT JOIN jobs rp ON rp.id = rj.parent_job_id
                         WHERE r.message_id = m.id
                         ORDER BY r.position LIMIT 1)
                END,
                NULL,
                m.sender_name,
                m.content,
                m.created_at,
                NULL,
                NULL,
                CASE
                    WHEN m.sender_name IN ('system', 'main cadence', 'default-branch watch')
                      OR m.sender_name LIKE 'route:%'
                      OR m.sender_name LIKE '%/camps/%' THEN 'system'
                    WHEN m.sender_name IN ('operator', 'external')
                      OR m.sender_name LIKE 'operator via %' THEN 'operator'
                    ELSE 'agent'
                END,
                CASE m.channel_type
                    WHEN 'thread' THEN m.channel_id
                    WHEN 'direct' THEN (
                        SELECT COALESCE(rj.thread_id, rp.thread_id)
                          FROM message_recipients r
                          JOIN jobs rj ON rj.id = r.recipient_job_id
                          LEFT JOIN jobs rp ON rp.id = rj.parent_job_id
                         WHERE r.message_id = m.id
                         ORDER BY r.position LIMIT 1)
                END,
                (SELECT group_concat(
                            r.position || char(31) || COALESCE(rj.id, '') || char(31)
                              || COALESCE(rj.thread_id, rp.thread_id, '') || char(31)
                              || COALESCE(rj.issue_id, rp.issue_id, ''),
                            char(30))
                   FROM message_recipients r
                   LEFT JOIN jobs rj ON rj.id = r.recipient_job_id
                   LEFT JOIN jobs rp ON rp.id = rj.parent_job_id
                  WHERE r.message_id = m.id),
                (SELECT COALESCE(sj.id, '') || char(31) || COALESCE(sj.thread_id, sp.thread_id, '')
                          || char(31) || COALESCE(sj.issue_id, sp.issue_id, '')
                   FROM runs s
                   JOIN jobs sj ON sj.id = s.job_id
                   LEFT JOIN jobs sp ON sp.id = sj.parent_job_id
                  WHERE s.id = m.sender_run_id)
         FROM messages m"
    };
}

fn source_query(source_table: &str) -> Option<&'static str> {
    match source_table {
        "issues" => Some(concat!(issues_select!(), " WHERE i.id = ?1")),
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
        "comments" => Some(concat!(comments_select!(), " WHERE c.id = ?1")),
        "artifacts" => Some(concat!(artifacts_select!(), " AND a.id = ?1")),
        "tenets" => Some(concat!(tenets_select!(), " WHERE t.id = ?1")),
        "messages" => Some(concat!(messages_select!(), " WHERE m.id = ?1")),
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
            issue_ids.extend(document.party_issues.iter().cloned());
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
        // A thread row names its thread itself.
        if document.content_type == SearchContentType::ThreadRow {
            return;
        }
        let derived = document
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
        // A message under no issue thread keeps the thread its row names (a
        // thread channel's, a direct's first recipient's).
        document.thread_id = match document.content_type {
            SearchContentType::Message => derived.or(document.thread_id.take()),
            _ => derived,
        };
        let party_threads: Vec<String> = document
            .party_issues
            .iter()
            .filter_map(|issue_id| self.issues.get(issue_id).cloned())
            .collect();
        for thread_id in party_threads {
            document.push_party_thread(thread_id);
        }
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
#[derive(Clone, Copy)]
struct RebuildSource {
    table: &'static str,
    bound: &'static str,
    select: &'static str,
}

const REBUILD_SOURCES: [RebuildSource; 7] = [
    RebuildSource {
        table: "issues",
        bound: "WHERE i.rowid > ?1 AND i.rowid <= ?2",
        select: issues_select!(),
    },
    RebuildSource {
        table: "comments",
        bound: "WHERE c.rowid > ?1 AND c.rowid <= ?2",
        select: comments_select!(),
    },
    RebuildSource {
        table: "artifacts",
        bound: "AND a.rowid > ?1 AND a.rowid <= ?2",
        select: artifacts_select!(),
    },
    RebuildSource {
        table: "messages",
        bound: "WHERE m.rowid > ?1 AND m.rowid <= ?2",
        select: messages_select!(),
    },
    RebuildSource {
        table: "posts",
        bound: "WHERE posts.rowid > ?1 AND posts.rowid <= ?2",
        select: "SELECT CAST(id AS TEXT), 'post', COALESCE(project_id, ''), NULL, NULL,
                        COALESCE(title, 'Post'), content, created_at FROM posts",
    },
    RebuildSource {
        table: "post_comments",
        bound: "WHERE c.rowid > ?1 AND c.rowid <= ?2",
        select: "SELECT CAST(c.id AS TEXT), 'post_comment', COALESCE(p.project_id, ''),
                        NULL, NULL, 'Post Comment', c.content, c.created_at
                 FROM post_comments c JOIN posts p ON p.id = c.post_id",
    },
    RebuildSource {
        table: "tenets",
        bound: "WHERE t.rowid > ?1 AND t.rowid <= ?2",
        select: tenets_select!(),
    },
];

/// Collect the bounded producer for rebuilds that still take a snapshot.
async fn load_event_documents(db: &LocalDb) -> DbResult<Vec<SearchDocument>> {
    let mut documents = Vec::new();
    let mut packed = Vec::new();
    visit_event_documents(db, |page, is_packed| {
        if is_packed {
            packed.extend(page);
        } else {
            documents.extend(page);
        }
        Box::pin(std::future::ready(Ok(())))
    })
    .await?;
    // An execution can finish eviction between the hot and packed reads.
    let packed_ids: HashSet<_> = packed.iter().map(|doc| doc.source_id.as_str()).collect();
    documents.retain(|doc| !packed_ids.contains(doc.source_id.as_str()));
    documents.extend(packed);
    Ok(documents)
}

type EventPageFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<()>> + Send + 'a>>;

/// Emit projected events in bounded pages. Hot reads end before reconstruction
/// and before calling the visitor. Packed pages come last; their documents
/// replace any hot document with the same key. Read and visitor failures abort
/// the load, so callers must not publish a partially visited generation.
async fn visit_event_documents<'a>(
    db: &LocalDb,
    mut visit: impl FnMut(Vec<SearchDocument>, bool) -> EventPageFuture<'a> + Send,
) -> DbResult<()> {
    use super::RECONSTRUCT_BATCH_ROWS;
    use crate::storage::events::columns::EVENT_COLUMNS;

    let high_water = db
        .query_opt_i64(
            "SELECT rowid FROM events WHERE rowid <= ?1 ORDER BY rowid DESC LIMIT 1",
            (i64::MAX,),
        )
        .await?;
    let deliveries = operator_deliveries::search_deliveries(db, None).await?;
    if let Some(high_water) = high_water {
        let archived = crate::storage::events::history::archived_run_sql(db, "events.run_id");
        // Keep EVENT_COLUMNS unambiguous against the joined run. The ordinary
        // scan uses the rowid range: the type/run index cannot serve rowid
        // order and would sort the remaining matching suffix on every page.
        let sql = |from: &str, filter: &str| {
            format!(
                "SELECT e.*, r.project_id, r.issue_id, r.job_id
                 FROM (SELECT {EVENT_COLUMNS}, rowid AS event_rowid FROM {from}
                       WHERE {filter} AND NOT {archived}) e
                 CROSS JOIN runs r ON r.id = e.run_id
                 ORDER BY e.event_rowid LIMIT {RECONSTRUCT_BATCH_ROWS}"
            )
        };
        let ordinary = sql(
            "events NOT INDEXED",
            "event_type = ?1 AND rowid > ?2 AND rowid <= ?3",
        );
        // Cap the candidate range too. A rare or absent event type must not
        // hold a read open while its filter walks the entire history.
        let mut after = i64::MIN;
        let window = format!(
            "SELECT MAX(rowid) FROM (
                 SELECT rowid FROM events WHERE rowid > ?1 AND rowid <= ?2
                 ORDER BY rowid LIMIT {}
             )",
            16 * RECONSTRUCT_BATCH_ROWS
        );
        while let Some(end) = db
            .query_one(&window, (after, high_water), |row| row.opt_i64(0))
            .await?
        {
            for event_type in INDEXED_EVENT_TYPES {
                visit_hot_event_pages(
                    db,
                    &ordinary,
                    event_type,
                    (after, end),
                    &deliveries,
                    &mut visit,
                )
                .await?;
            }
            if end == high_water {
                break;
            }
            after = end;
        }

        // The wake arm looks up only ledger event IDs. The unary + keeps the
        // type and rowid predicates from displacing the primary-key lookups.
        let wake = sql(
            "events",
            &format!(
                "id IN (SELECT value FROM json_each(?1))
                 AND +event_type = '{VISIBLE_ATTENTION_CARRIER}'
                 AND +rowid > ?2 AND +rowid <= ?3"
            ),
        );
        let mut carrier_ids = deliveries.keys();
        loop {
            let ids: Vec<_> = carrier_ids.by_ref().take(RECONSTRUCT_BATCH_ROWS).collect();
            if ids.is_empty() {
                break;
            }
            let ids =
                serde_json::to_string(&ids).map_err(|error| DbError::Search(error.to_string()))?;
            visit_hot_event_pages(
                db,
                &wake,
                &ids,
                (i64::MIN, high_water),
                &deliveries,
                &mut visit,
            )
            .await?;
        }
    }
    visit_packed_event_documents(db, &deliveries, &mut visit).await
}

async fn visit_hot_event_pages<'a>(
    db: &LocalDb,
    sql: &str,
    selection: &str,
    (mut after, high_water): (i64, i64),
    deliveries: &HashMap<String, Vec<OperatorDelivery>>,
    visit: &mut (impl FnMut(Vec<SearchDocument>, bool) -> EventPageFuture<'a> + Send),
) -> DbResult<()> {
    use super::RECONSTRUCT_BATCH_BYTES;
    use crate::storage::events::columns::{event_from_row, EVENT_COLUMN_COUNT};

    while after < high_water {
        let sql = sql.to_owned();
        let selection = selection.to_owned();
        let (events, meta, last) = db
            .read(move |conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(&sql, (selection.as_str(), after, high_water))
                        .await?;
                    let mut events = Vec::new();
                    let mut meta = Vec::new();
                    let mut bytes = 0;
                    let mut last = None;
                    while let Some(row) = rows.next().await? {
                        let event = event_from_row(&row)?;
                        bytes += event.data.len() + event.data_blob.as_ref().map_or(0, Vec::len);
                        last = Some(row.i64(EVENT_COLUMN_COUNT)?);
                        meta.push((
                            row.opt_text(EVENT_COLUMN_COUNT + 1)?,
                            row.opt_text(EVENT_COLUMN_COUNT + 2)?,
                            row.opt_text(EVENT_COLUMN_COUNT + 3)?,
                        ));
                        events.push(event);
                        if bytes >= RECONSTRUCT_BATCH_BYTES {
                            break;
                        }
                    }
                    Ok((events, meta, last))
                })
            })
            .await?;
        let Some(last) = last else {
            break;
        };
        after = last;
        let events = super::reconstruct_events(db, events).await;
        let documents: Vec<_> = events
            .into_iter()
            .zip(meta)
            .filter_map(|(event, (project_id, issue_id, job_id))| {
                let ledger = deliveries
                    .get(&event.id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                event_search_document(event, project_id, issue_id, job_id, ledger)
            })
            .collect();
        if !documents.is_empty() {
            visit(documents, false).await?;
        }
    }
    Ok(())
}

/// Walk evicted runs through the history reader, including its quarantine gate.
/// Keep at most one opened archive scope and one event page at a time.
async fn visit_packed_event_documents<'a>(
    db: &LocalDb,
    deliveries: &HashMap<String, Vec<OperatorDelivery>>,
    visit: &mut (impl FnMut(Vec<SearchDocument>, bool) -> EventPageFuture<'a> + Send),
) -> DbResult<()> {
    use super::RECONSTRUCT_BATCH_ROWS;
    use crate::storage::events::history::{EventFilter, HistoryReader};

    if !db.has_history_catalog() {
        return Ok(());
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

    for scope in runs.chunk_by(|a, b| a.0 == b.0) {
        let mut reader = HistoryReader::new(db);
        let run_ids: Vec<String> = scope.iter().map(|run| run.1.clone()).collect();
        reader.prime_runs(&run_ids).await?;
        for (_, run_id, project_id, issue_id, job_id) in scope {
            let mut after = i64::MIN;
            loop {
                let page = reader
                    .run_events_page(
                        run_id,
                        after,
                        RECONSTRUCT_BATCH_ROWS,
                        EventFilter::types(&CARRIER_EVENT_TYPES),
                    )
                    .await?;
                let next = page
                    .last_rowid
                    .filter(|_| page.fetched == RECONSTRUCT_BATCH_ROWS);
                let documents: Vec<_> = page
                    .rows
                    .into_iter()
                    .filter_map(|row| {
                        let ledger = deliveries
                            .get(&row.event.id)
                            .map(Vec::as_slice)
                            .unwrap_or_default();
                        event_search_document(
                            row.event,
                            project_id.clone(),
                            issue_id.clone(),
                            job_id.clone(),
                            ledger,
                        )
                    })
                    .collect();
                if !documents.is_empty() {
                    visit(documents, true).await?;
                }
                let Some(last) = next else {
                    break;
                };
                after = last;
            }
        }
    }
    Ok(())
}

/// Build the search document for a (reconstructed) event row: `None` when the
/// event has no owning project or no extractable `content` text.
fn event_search_document(
    event: crate::models::Event,
    project_id: Option<String>,
    issue_id: Option<String>,
    job_id: Option<String>,
    deliveries: &[OperatorDelivery],
) -> Option<SearchDocument> {
    let project_id = project_id?;
    let ordinary = INDEXED_EVENT_TYPES.contains(&event.event_type.as_str());
    if !ordinary && deliveries.is_empty() {
        return None;
    }
    let data: JsonValue = serde_json::from_str(&event.data).ok()?;
    let content = data.get("content")?.as_str()?;
    let operator_authored =
        operator_deliveries::authored_event_text(&event, job_id.as_deref(), &data, deliveries);
    let (title, body) = if ordinary {
        (event.event_type, normalize_search_body(content))
    } else {
        // This carrier had no ordinary chat document. Do not index the wake's
        // title or its combined body in the ordinary lexical fields.
        operator_authored.as_ref()?;
        (String::new(), String::new())
    };
    let role = derive_role(&SearchContentType::Event, &title);
    let authored_event = operator_authored
        .as_ref()
        .map(|_| (event.run_id.clone(), event.sequence));
    Some(SearchDocument {
        source_id: event.id,
        content_type: SearchContentType::Event,
        project_id,
        issue_id,
        job_id,
        thread_id: None,
        role,
        title,
        body,
        operator_authored,
        authored_event,
        created_at: epoch_seconds(event.created_at),
        turn_id: event.turn_id,
        session_id: event.session_id,
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
    })
}

/// Load a single hot event row, reconstructing it first if it is a storage stub.
async fn load_event_document(
    db: &LocalDb,
    event_id: &str,
    reconstruct: bool,
) -> DbResult<Option<SearchDocument>> {
    use crate::models::Event;

    let columns = crate::storage::events::columns::EVENT_COLUMNS;
    let sql = format!(
        "SELECT e.*, r.project_id, r.issue_id, r.job_id
         FROM (SELECT {columns} FROM events
               WHERE id = ?1 AND event_type IN
                 ('assistant', 'text', 'tool_result', 'user', '{VISIBLE_ATTENTION_CARRIER}')) e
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
    let event = if reconstruct {
        let Some(event) = super::reconstruct_events(db, vec![event]).await.pop() else {
            return Ok(None);
        };
        event
    } else {
        event
    };
    let ledger = if matches!(
        event.event_type.as_str(),
        "user" | VISIBLE_ATTENTION_CARRIER
    ) {
        operator_deliveries::search_deliveries(db, Some(event_id))
            .await?
            .remove(event_id)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Ok(event_search_document(
        event, project_id, issue_id, job_id, &ledger,
    ))
}

/// Ledger changes also reach carriers that have left the hot event table.
async fn load_carrier_document(
    db: &LocalDb,
    run_id: &str,
    event_id: &str,
) -> DbResult<Option<SearchDocument>> {
    use crate::storage::events::history::HistoryReader;

    let Some((project_id, issue_id, job_id)) = db
        .query_opt(
            "SELECT project_id, issue_id, job_id FROM runs WHERE id = ?1",
            (run_id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await?
    else {
        return Ok(None);
    };
    let Some(row) = HistoryReader::new(db)
        .run_events_by_id(run_id, &[event_id.to_owned()])
        .await?
        .pop()
    else {
        return Ok(None);
    };
    let ledger = operator_deliveries::search_deliveries(db, Some(event_id))
        .await?
        .remove(event_id)
        .unwrap_or_default();
    Ok(event_search_document(
        row.event, project_id, issue_id, job_id, &ledger,
    ))
}

async fn visit_rebuild_sources<'a>(
    db: &LocalDb,
    mut visit: impl FnMut(Vec<SearchDocument>) -> RebuildVisit<'a> + Send,
) -> DbResult<()> {
    for source in REBUILD_SOURCES {
        // Posts live in the private lineage, not in every team replica.
        if matches!(source.table, "posts" | "post_comments")
            && db
                .query_opt_i64(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
                    (source.table,),
                )
                .await?
                .is_none()
        {
            continue;
        }
        let Some(high_water) = db
            .query_opt_i64(
                format!(
                    "SELECT rowid FROM {} WHERE rowid <= ?1 ORDER BY rowid DESC LIMIT 1",
                    source.table
                ),
                (i64::MAX,),
            )
            .await?
        else {
            continue;
        };
        let bounds = format!(
            "SELECT MAX(rowid) FROM (SELECT rowid FROM {}
             WHERE rowid > ?1 AND rowid <= ?2 ORDER BY rowid LIMIT 512)",
            source.table,
        );
        let select = format!("{} {}", source.select, source.bound);
        let mut after = i64::MIN;
        while after < high_water {
            let Some(end) = db
                .query_opt(&bounds, (after, high_water), |row| row.opt_i64(0))
                .await?
                .flatten()
            else {
                break;
            };
            let batch = db
                .query_all(&select, (after, end), row_to_search_document)
                .await?;
            visit(batch.into_iter().flatten().collect()).await?;
            after = end;
        }
    }
    Ok(())
}

type RebuildVisit<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<()>> + Send + 'a>>;

async fn load_rebuild_snapshot(db: &LocalDb) -> DbResult<SearchRebuildSnapshot> {
    let pending_outbox_ids = db
        .query_all(
            "SELECT id FROM search_outbox WHERE status = 'pending'",
            (),
            |row| row.text(0),
        )
        .await?;
    let mut documents = Vec::new();
    visit_rebuild_sources(db, |batch| {
        documents.extend(batch);
        Box::pin(async { Ok(()) })
    })
    .await?;
    Ok(SearchRebuildSnapshot {
        documents,
        pending_outbox_ids,
    })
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
    let mut role = derive_role(&content_type, &title);
    let mut thread_id = None;
    let mut parties = MessageParties::default();
    if content_type == SearchContentType::Message {
        role = row.opt_text(10)?.unwrap_or_default();
        thread_id = row.opt_text(11)?;
        parties = message_parties(row.opt_text(12)?.as_deref(), row.opt_text(13)?.as_deref());
    }
    let mut document = SearchDocument {
        turn_id: None,
        session_id: None,
        source_id: row.text(0)?,
        content_type,
        project_id,
        issue_id: row.opt_text(3)?,
        job_id: row.opt_text(4)?,
        thread_id,
        role,
        title,
        body: normalize_search_body(&body),
        operator_authored: None,
        authored_event: None,
        created_at: epoch_seconds(row.i64(7)?),
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: parties.recipient_jobs,
    };
    for thread_id in parties.threads {
        document.push_party_thread(thread_id);
    }
    for issue_id in parties.issues {
        document.push_party_issue(issue_id);
    }
    Ok(Some(document))
}

/// A message's parties, read from its source row's party columns.
#[derive(Debug, Default, PartialEq)]
struct MessageParties {
    /// Recipient jobs, in position order.
    recipient_jobs: Vec<String>,
    /// Every party's thread and issue, recipients then sender.
    threads: Vec<String>,
    issues: Vec<String>,
}

/// Parse the recipient column (one `position US job US thread US issue` per
/// recipient, joined by RS, in no promised order) and the sender column
/// (`job US thread US issue`). Empty fields are absent values.
fn message_parties(recipients: Option<&str>, sender: Option<&str>) -> MessageParties {
    const UNIT: char = '\u{1f}';
    const RECORD: char = '\u{1e}';
    let present = |value: &str| (!value.is_empty()).then(|| value.to_string());
    let mut ordered: Vec<(i64, Vec<&str>)> = recipients
        .unwrap_or_default()
        .split(RECORD)
        .filter_map(|record| {
            let fields: Vec<&str> = record.split(UNIT).collect();
            (fields.len() == 4).then(|| (fields[0].parse().unwrap_or(i64::MAX), fields))
        })
        .collect();
    ordered.sort_by_key(|(position, _)| *position);
    let mut parties = MessageParties::default();
    let mut push = |job: &str, thread: &str, issue: &str, recipient: bool| {
        if recipient {
            parties.recipient_jobs.extend(present(job));
        }
        parties.threads.extend(present(thread));
        parties.issues.extend(present(issue));
    };
    for (_, fields) in &ordered {
        push(fields[1], fields[2], fields[3], true);
    }
    if let Some(sender) = sender {
        let fields: Vec<&str> = sender.split(UNIT).collect();
        if fields.len() == 3 {
            push(fields[0], fields[1], fields[2], false);
        }
    }
    parties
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
        "resync" => Ok(SearchOutboxOp::Resync),
        other => Err(DbError::Search(format!(
            "unknown search outbox op: {other}"
        ))),
    }
}

/// A document's identity in the index and the key of its metadata row.
/// The least string greater than every string starting with `prefix`, or
/// `None` when there is none (an empty prefix). UTF-8 byte order is code point
/// order, so this is also the bound in the term dictionary's order.
fn prefix_successor(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        if let Some(next) = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

pub fn source_key(content_type: &SearchContentType, source_id: &str) -> String {
    format!("{content_type}:{source_id}")
}

/// Top documents by relevance plus a small recency term.
///
/// BM25 relevance dominates; the recency term (bounded well under a single
/// point) tips ties toward newer documents without reordering meaningfully
/// different scores. `created_at` is the existing FAST field.
///
/// `exact` names the coverage bits that are identifiers: ranking counts them
/// before words, so a document holding a query's exact identifier is not cut
/// by the limit before places are built.
fn ranked(
    limit: usize,
    coverage: WordWeights,
    exact: u64,
) -> impl Collector<Fruit = Vec<(RankKey, DocAddress)>> {
    let now_secs = chrono::Utc::now().timestamp();
    TopDocs::with_limit(limit).tweak_score(move |segment_reader: &SegmentReader| {
        let created = segment_reader.fast_fields().i64("created_at").ok();
        let words = WordMatchers::open(&coverage, segment_reader);
        move |doc: DocId, original_score: Score| {
            let created_at = created
                .as_ref()
                .and_then(|column| column.first(doc))
                .unwrap_or(0);
            let matched = words.matched(doc);
            RankKey {
                exact: (matched & exact).count_ones(),
                covered: (matched & !exact).count_ones(),
                score: original_score + recency_bonus(now_secs, created_at),
                matched,
            }
        }
    })
}

/// A hit's place in the ranking: how many of the query's identifiers it holds,
/// how many of its distinctive words, then relevance (BM25 plus the recency
/// term), compared in that order.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
struct RankKey {
    exact: u32,
    covered: u32,
    score: Score,
    matched: u64,
}

/// `chunk`, one whitespace-delimited piece of a query, as an identifier: two
/// or more words, at least one of three or more characters, joined only by
/// [`IDENTIFIER_JOINERS`] (surrounding punctuation and a trailing `'s` are
/// not part of it). `durable_suspend::tests::x`, `cairn/7486` and
/// `stage:runtime` are identifiers; `I/O`, `a/b` and `don't` are not.
fn identifier(chunk: &str) -> Option<&str> {
    let outside = |c: char| !c.is_alphanumeric();
    let chunk = chunk.trim_matches(outside);
    let chunk = chunk
        .strip_suffix("'s")
        .or_else(|| chunk.strip_suffix("\u{2019}s"))
        .unwrap_or(chunk)
        .trim_matches(outside);
    if !chunk
        .chars()
        .all(|c| c.is_alphanumeric() || IDENTIFIER_JOINERS.contains(&c))
    {
        return None;
    }
    let words: Vec<&str> = chunk
        .split(outside)
        .filter(|word| !word.is_empty())
        .collect();
    (words.len() >= 2 && words.iter().any(|word| word.chars().count() >= 3)).then_some(chunk)
}

/// Whether an analyzed token reads as a commit id: 7 to 40 hex characters,
/// at least one a digit. (The analyzer drops a token of 40 bytes or more, so
/// only an abbreviated sha is ever indexed or queried.)
fn commit_id(token: &str) -> bool {
    (7..=40).contains(&token.len())
        && token.bytes().all(|byte| byte.is_ascii_hexdigit())
        && token.bytes().any(|byte| byte.is_ascii_digit())
}

fn is_unit(word: &str) -> bool {
    UNITS.contains(&word)
}

/// `number`'s digit groups (`1.5` is `1`, `5`, as the analyzer splits it),
/// when it is an integer or a decimal.
fn number_parts(number: &str) -> Option<Vec<&str>> {
    let parts: Vec<&str> = number.split('.').collect();
    (parts.len() <= 2
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit())))
    .then_some(parts)
}

/// Each number-with-unit `query` writes, read from its whitespace chunks
/// before the analyzer splits a decimal: the analyzed words that carry it in
/// the spelling written, and the other spelling as the analyzer would read
/// it. `256gb` gives (`256gb`; `256 gb`), `1.5gb` gives (`5gb`; `1 5 gb`),
/// and `1.5 GB` gives (`5`, `gb`; `1 5gb`). A form with a space matches as a
/// phrase, so a decimal keeps its whole quantity.
fn unit_forms(query: &str) -> Vec<(Vec<String>, String)> {
    let chunks: Vec<String> = query
        .split_whitespace()
        .map(|chunk| {
            chunk
                .trim_matches(|c: char| !c.is_alphanumeric())
                .to_lowercase()
        })
        .collect();
    let mut out = Vec::new();
    for (index, chunk) in chunks.iter().enumerate() {
        match chunk.find(|c: char| !c.is_ascii_digit() && c != '.') {
            Some(split) => {
                let (number, unit) = chunk.split_at(split);
                let Some(parts) = number_parts(number) else {
                    continue;
                };
                if is_unit(unit) {
                    let last = parts[parts.len() - 1];
                    out.push((
                        vec![format!("{last}{unit}")],
                        format!("{} {unit}", parts.join(" ")),
                    ));
                }
            }
            None => {
                let Some(parts) = number_parts(chunk) else {
                    continue;
                };
                let Some(unit) = chunks.get(index + 1).filter(|unit| is_unit(unit)) else {
                    continue;
                };
                let last = parts[parts.len() - 1];
                let mut joined: Vec<String> = parts[..parts.len() - 1]
                    .iter()
                    .map(|part| part.to_string())
                    .collect();
                joined.push(format!("{last}{unit}"));
                out.push((vec![last.to_string(), unit.clone()], joined.join(" ")));
            }
        }
    }
    out
}

/// English stems for query words and the index terms that may be their forms.
struct Stems(TextAnalyzer);

impl Stems {
    fn new() -> Self {
        Self(
            TextAnalyzer::builder(RawTokenizer::default())
                .filter(Stemmer::new(Language::English))
                .build(),
        )
    }

    /// `word`'s Snowball English stem, less an `-able`/`-ible` ending
    /// ([`underived`]): Snowball keeps `pinnabl` apart from `pin`.
    fn of(&mut self, word: &str) -> String {
        let mut stream = self.0.token_stream(word);
        let stem = if stream.advance() {
            stream.token().text.clone()
        } else {
            word.to_string()
        };
        underived(stem)
    }
}

/// A stem ending in `abl` or `ibl` with at least three letters before it,
/// without that ending and then without a doubled final consonant:
/// `pinnabl` is `pin`, `searchabl` is `search`.
fn underived(stem: String) -> String {
    for ending in ["abl", "ibl"] {
        let Some(rest) = stem.strip_suffix(ending) else {
            continue;
        };
        if rest.chars().count() < 3 {
            break;
        }
        let bytes = rest.as_bytes();
        let last = bytes[bytes.len() - 1];
        let doubled = bytes.len() >= 2
            && last == bytes[bytes.len() - 2]
            && last.is_ascii_alphabetic()
            && !b"aeiou".contains(&last);
        return if doubled {
            rest[..rest.len() - 1].to_string()
        } else {
            rest.to_string()
        };
    }
    stem
}

/// Each counted word's and identifier's documents in one segment, gathered
/// once. The counted words are the corpus's distinctive ones and the counted
/// identifiers' rarest words are rare, so each set is small; a word as common
/// as "the" is never gathered.
struct WordMatchers(Vec<(u32, HashSet<DocId>)>);

impl WordMatchers {
    fn open(weights: &[(u32, Box<dyn Weight>)], segment: &SegmentReader) -> Self {
        Self(
            weights
                .iter()
                .filter_map(|(bit, weight)| {
                    let mut scorer = weight.scorer(segment, 1.0).ok()?;
                    let mut docs = HashSet::new();
                    while scorer.doc() != TERMINATED {
                        docs.insert(scorer.doc());
                        scorer.advance();
                    }
                    Some((*bit, docs))
                })
                .collect(),
        )
    }

    fn matched(&self, doc: DocId) -> u64 {
        self.0
            .iter()
            .filter(|(_, docs)| docs.contains(&doc))
            .fold(0, |matched, (bit, _)| matched | 1 << bit)
    }
}

/// A hit's excerpt around the query's words, or the body's start when the
/// query matched no body text. Built from the snippet's raw fragment and
/// ranges, never its HTML, so it holds no tags or entities.
fn snippet_text(
    generator: &SnippetGenerator,
    doc: &TantivyDocument,
    body: &str,
    words: &[String],
) -> Excerpt {
    let snippet = if body.len() <= SNIPPET_SCAN_BYTES {
        generator.snippet_from_doc(doc)
    } else {
        generator.snippet(match_window(body, words))
    };
    if snippet.fragment().is_empty() {
        Excerpt::head(body, SNIPPET_CHARS)
    } else {
        Excerpt::of_fragment(body, snippet.fragment(), snippet.highlighted())
    }
}

/// `SNIPPET_WINDOW_BYTES` of `body` around the first place any of `words`
/// appears within its first `SNIPPET_SEARCH_BYTES` (ASCII case folded, as the
/// analyzer folds), or its start when none does.
fn match_window<'a>(body: &'a str, words: &[String]) -> &'a str {
    let mut searched = body.len().min(SNIPPET_SEARCH_BYTES);
    while !body.is_char_boundary(searched) {
        searched -= 1;
    }
    let folded = body[..searched].to_ascii_lowercase();
    let at = words
        .iter()
        .filter_map(|word| folded.find(word.as_str()))
        .min()
        .unwrap_or(0);
    let mut start = at.saturating_sub(SNIPPET_WINDOW_BYTES / 2);
    while !body.is_char_boundary(start) {
        start -= 1;
    }
    let mut end = (start + SNIPPET_WINDOW_BYTES).min(body.len());
    while !body.is_char_boundary(end) {
        end += 1;
    }
    &body[start..end]
}

/// The actions of one external outbox entry, and whether it was resolved. A
/// source that cannot be read leaves the index as it is and the entry
/// unresolved, so the caller leaves it pending for the next drain: its
/// source's stamp already moved, so nothing would queue the work again. The
/// rest of the batch applies regardless. A delete of an absent key is a no-op.
async fn external_actions(
    db: &LocalDb,
    metadata: &LocalDb,
    source: &dyn ExternalSource,
    entry: &SearchOutboxEntry,
    actions: &mut Vec<Action>,
) -> DbResult<bool> {
    let result = match entry.op {
        SearchOutboxOp::Delete => {
            actions.push(Action::Delete(source_key(
                &entry.content_type,
                &entry.source_id,
            )));
            return Ok(true);
        }
        SearchOutboxOp::Upsert => {
            let Some((scope, key)) = entry.source_id.split_once(':') else {
                return Ok(true);
            };
            let wanted = [key.to_string()];
            source
                .documents(db, scope, Some(&wanted))
                .await
                .map(|docs| {
                    match docs
                        .into_iter()
                        .find(|doc| doc.content_type == entry.content_type && doc.key == key)
                    {
                        Some(doc) => vec![Action::Upsert(Box::new(external_document(scope, doc)))],
                        None => vec![Action::Delete(source_key(
                            &entry.content_type,
                            &entry.source_id,
                        ))],
                    }
                })
        }
        SearchOutboxOp::Resync => {
            let scope = entry.source_id.as_str();
            let indexed = documents::external_keys(metadata, source.content_types(), scope).await?;
            source.documents(db, scope, None).await.map(|current| {
                let current: Vec<SearchDocument> = current
                    .into_iter()
                    .map(|doc| external_document(scope, doc))
                    .collect();
                let present: HashSet<String> = current
                    .iter()
                    .map(|document| source_key(&document.content_type, &document.source_id))
                    .collect();
                let mut resynced: Vec<Action> = indexed
                    .into_iter()
                    .filter(|key| !present.contains(key))
                    .map(Action::Delete)
                    .collect();
                resynced.extend(
                    current
                        .into_iter()
                        .map(|document| Action::Upsert(Box::new(document))),
                );
                resynced
            })
        }
    };
    match result {
        Ok(resolved) => {
            actions.extend(resolved);
            Ok(true)
        }
        Err(error) => {
            log::warn!(
                "search: {} {} was not applied and stays queued: {error}",
                entry.source_table,
                entry.source_id
            );
            Ok(false)
        }
    }
}

/// The search document of one thread-database row.
fn thread_row_document(
    thread_id: &str,
    project_id: &str,
    row: ThreadRowDoc,
    now: i64,
) -> SearchDocument {
    SearchDocument {
        source_id: format!("{thread_id}:{}:{}", row.table, row.pk),
        content_type: SearchContentType::ThreadRow,
        project_id: project_id.to_string(),
        issue_id: None,
        job_id: None,
        thread_id: Some(thread_id.to_string()),
        role: String::new(),
        title: row.table,
        body: row.body,
        operator_authored: None,
        authored_event: None,
        created_at: row.created_at.map_or(now, epoch_seconds),
        turn_id: None,
        session_id: None,
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
    }
}

/// Every indexable row of one table of a thread, or of all its tables.
async fn thread_documents(
    source: &dyn ThreadRowSource,
    thread_id: &str,
    project_id: &str,
    table: Option<&str>,
    now: i64,
) -> DbResult<Vec<SearchDocument>> {
    let tables = match table {
        Some(table) => vec![table.to_string()],
        None => source.tables(thread_id).await?,
    };
    let mut documents = Vec::new();
    for table in tables {
        documents.extend(
            source
                .rows(thread_id, &table, None)
                .await?
                .into_iter()
                .map(|row| thread_row_document(thread_id, project_id, row, now)),
        );
    }
    Ok(documents)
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
/// age. `created_at` is epoch seconds for every document ([`epoch_seconds`]).
fn recency_bonus(now_secs: i64, created_at: i64) -> f32 {
    let age = (now_secs - created_at).max(0) as f64;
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

/// Every value of a multi-valued text field, in the order it was written.
fn doc_texts(doc: &TantivyDocument, field: Field) -> impl Iterator<Item = String> + '_ {
    doc.get_all(field)
        .filter_map(|value| value.as_str().map(ToString::to_string))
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
        if !hit.issue_ids.contains(issue_id) {
            return false;
        }
    }

    if let Some(ref thread_id) = filters.thread_id {
        if !hit.thread_ids.contains(thread_id) {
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

    if filters.until.is_some_and(|until| hit.created_at > until) {
        return false;
    }

    if filters
        .exclude_content_types
        .contains(&hit.content_type.to_string())
        || filters.exclude_keys.contains(&hit.key)
        || filters
            .exclude_key_prefixes
            .iter()
            .any(|prefix| hit.key.starts_with(prefix.as_str()))
    {
        return false;
    }
    if Group::of(filters) == Group::Records && hit.content_type.is_external() {
        return false;
    }
    if filters.file_project.as_ref().is_some_and(|project| {
        hit.content_type == SearchContentType::File && &hit.project_id != project
    }) {
        return false;
    }
    if filters
        .library_project
        .as_ref()
        .is_some_and(|scope| hit.content_type.is_library() && &hit.project_id != scope)
    {
        return false;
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
        // `$.content` only (`event_search_document`),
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
        assert!(event_search_document(event, Some("proj".to_string()), None, None, &[]).is_none());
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
        async fn event_pages_emit_packed_override_after_eviction_during_visit() {
            let fixture = packed("search-handoff").await;
            let db = &fixture.db;
            let event_id = &fixture.events.plain;
            let mut seen = Vec::new();
            visit_event_documents(db, |page, is_packed| {
                let contains_event = page.iter().any(|doc| &doc.source_id == event_id);
                if contains_event {
                    seen.push(is_packed);
                }
                Box::pin(async move {
                    if contains_event && !is_packed {
                        // The producer must have released its hot read before
                        // it hands off a page, making this eviction possible.
                        archive_for_test(db).await;
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
            assert_eq!(seen, [false, true]);
            assert_eq!(hot_events(db).await, 0);
        }

        #[tokio::test]
        async fn authored_projection_survives_packing_and_ledger_withdrawal() {
            use crate::operator_deliveries::{AnnotationCommentRange, OperatorSource};

            let db_dir = tempfile::tempdir().unwrap();
            let index_dir = tempfile::tempdir().unwrap();
            let db = LocalDb::open_migrated_for_test(db_dir.path().join("search.db"))
                .await
                .unwrap();
            let events = seed_fixture_execution(&db, "authored-packed").await;
            let quote = "> amphibian outsidevoice\n\n";
            let comment = "amphibian été";
            let source = OperatorSource {
                text: "froglight".into(),
                generated: format!("{quote}{comment}"),
                attachment_uris: Vec::new(),
                comment_ranges: Some(vec![AnnotationCommentRange {
                    start: quote.len(),
                    end: quote.len() + comment.len(),
                }]),
            };
            let content = source.compose();
            let data = serde_json::json!({ "eventType": "user", "content": content });
            db.execute(
                "UPDATE events SET event_type = 'user', data = ?2 WHERE id = ?1",
                (events.plain.clone(), data.to_string()),
            )
            .await
            .unwrap();
            let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
            index.rebuild(&db).await.unwrap();
            let authored = SearchFilters {
                authored: Some(cairn_common::contract::AuthoredSearch::Operator),
                ..Default::default()
            };
            let expected = std::slice::from_ref(&events.plain);
            let ordinary_ids = || {
                index
                    .search("outsidevoice", None)
                    .unwrap()
                    .into_iter()
                    .map(|hit| hit.id)
                    .collect::<Vec<_>>()
            };
            assert_eq!(ordinary_ids().as_slice(), expected);
            assert!(index
                .search("amphibian", Some(authored.clone()))
                .unwrap()
                .is_empty());

            db.execute(
                "INSERT INTO operator_deliveries
                 (id, job_id, source_payload, author_provenance, event_id, item_ordinal,
                  run_id, session_id, turn_id, delivery_order, created_at)
                 SELECT 'authored-ledger', r.job_id, ?2, ?3, e.id, 0,
                        e.run_id, e.session_id, e.turn_id, 1, e.created_at
                   FROM events e JOIN runs r ON r.id = e.run_id WHERE e.id = ?1",
                (
                    events.plain.clone(),
                    serde_json::to_string(&source).unwrap(),
                    r#"{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}"#,
                ),
            )
            .await
            .unwrap();
            index.apply_pending(&db).await.unwrap();
            let verify_authored = || {
                let hits = index.search("amphibian", Some(authored.clone())).unwrap();
                assert_eq!(hits.len(), 1);
                assert_eq!(hits[0].id, events.plain);
                let excerpt = &hits[0].snippet;
                assert!(excerpt.text.contains("amphibian été"), "{excerpt:?}");
                assert_eq!(
                    excerpt
                        .highlights
                        .iter()
                        .map(|range| &excerpt.text[range.clone()])
                        .collect::<Vec<_>>(),
                    ["amphibian"]
                );
                assert!(!excerpt.text.contains("outsidevoice"));
                assert!(index
                    .search("outsidevoice", Some(authored.clone()))
                    .unwrap()
                    .is_empty());
            };
            verify_authored();

            resolve_fixture_issue(&db, 1).await;
            publish_for_test(&db, "exec-1").await;
            archive_for_test(&db).await;
            assert_eq!(hot_events(&db).await, 0);
            index.rebuild(&db).await.unwrap();
            verify_authored();
            assert_eq!(ordinary_ids().as_slice(), expected);

            db.execute(
                "DELETE FROM operator_deliveries WHERE id = 'authored-ledger'",
                (),
            )
            .await
            .unwrap();
            index.apply_pending(&db).await.unwrap();
            assert!(index
                .search("amphibian", Some(authored.clone()))
                .unwrap()
                .is_empty());
            assert_eq!(ordinary_ids().as_slice(), expected);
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
            // A rebuild leaves its metadata rows folded into the main file,
            // not in a log every later open replays into memory.
            let metadata = fixture.index.metadata_db().await.unwrap();
            assert_eq!(metadata.logical_log_bytes(), 0);
            assert_eq!(
                documents::rows_by_key(
                    &metadata,
                    &[source_key(&SearchContentType::Event, &fixture.events.plain)]
                )
                .await
                .unwrap()
                .len(),
                1
            );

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
                       VALUES ('art-th', 'job-th', 'plan', '{\"content\":\"the task notes\"}', 1, 1);
                     UPDATE jobs SET uri_segment = 'builder' WHERE id = 'job-1';
                     UPDATE executions SET seq = 1 WHERE id = 'exec-1';
                     UPDATE runs SET created_at = 11 WHERE id = 'run-2';",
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

            // The packed event's metadata row addresses its chat turn (run-1's
            // session is the job's first), the re-tag moved the row's thread
            // with the index document, and its body hydrates from the index.
            let plain = source_key(&SearchContentType::Event, &fixture.events.plain);
            let meta = fixture
                .index
                .document_metadata(std::slice::from_ref(&plain))
                .await
                .unwrap()
                .remove(&plain)
                .expect("the packed event has a metadata row");
            assert_eq!(
                (
                    meta.kind.as_str(),
                    meta.uri_base.as_str(),
                    meta.uri_tail.as_str()
                ),
                ("chat_turn", "project", "/1/1/builder/chat/turn/1")
            );
            assert_eq!(
                (
                    meta.issue,
                    meta.node.as_deref(),
                    meta.turn,
                    meta.thread_id.as_deref()
                ),
                (Some(1), Some("1/builder"), Some(1), Some("th-b"))
            );
            let stored = fixture
                .index
                .stored_documents(std::slice::from_ref(&plain), Some("task"))
                .unwrap();
            assert_eq!(stored[&plain].body, "the task");
            let excerpt = stored[&plain].snippet.as_ref().expect("a query excerpts");
            assert_eq!(excerpt.text, "the task");
            assert_eq!(&excerpt.text[excerpt.highlights[0].clone()], "task");
            let ranked = fixture
                .index
                .search_keys("task", &SearchFilters::default(), None, Some(2))
                .unwrap();
            assert_eq!(ranked.hits.len(), 2);
            assert!(ranked.matched > 2, "the count covers matches past the cap");
            let every = fixture
                .index
                .search_keys("task", &SearchFilters::default(), None, None)
                .unwrap();
            assert_eq!(every.matched, ranked.matched);
            assert_eq!(every.hits.len(), every.matched, "no cap keeps every match");

            // An apply writes and deletes metadata rows in step with the
            // index: a comment, a tenet, and a thread row each round-trip
            // through the outbox.
            struct Journal;
            #[async_trait::async_trait]
            impl ThreadRowSource for Journal {
                async fn rows(
                    &self,
                    _thread_id: &str,
                    table: &str,
                    pks: Option<&[String]>,
                ) -> DbResult<Vec<ThreadRowDoc>> {
                    // The row exists until a resync reads the whole table.
                    Ok(match (table, pks) {
                        ("journal", Some(_)) => vec![ThreadRowDoc {
                            table: "journal".to_string(),
                            pk: "7".to_string(),
                            body: "note: the task journal".to_string(),
                            created_at: Some(5),
                        }],
                        _ => Vec::new(),
                    })
                }
                async fn tables(&self, _thread_id: &str) -> DbResult<Vec<String>> {
                    Ok(vec!["journal".to_string()])
                }
            }
            fixture.index.set_thread_row_source(Arc::new(Journal));
            fixture
                .db
                .execute_script(
                    "INSERT INTO comments(id, issue_id, content, source, created_at, seq)
                       VALUES ('c-1', 'issue-1', 'a task comment', 'user', 1, 4);
                     INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement,
                                        rationale, status, origin, proposer_principal_json,
                                        created_at, updated_at)
                       VALUES ('tenet-1', 'p', 9, 'th-a', 'Tasks stay small', 'the task rule',
                               'proposed', 'standing', '{}', 1, 1);
                     INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                       VALUES ('row-up', 'thread_rows', 'th-a:journal:7', 'thread_row', 'upsert',
                               'pending', 1);",
                )
                .await
                .unwrap();
            fixture.index.apply_pending(&fixture.db).await.unwrap();
            let keys =
                ["comment:c-1", "tenet:tenet-1", "thread_row:th-a:journal:7"].map(String::from);
            let rows =
                |metas: HashMap<String, SearchDocumentMeta>| -> Vec<Option<(String, String)>> {
                    keys.iter()
                        .map(|key| {
                            metas
                                .get(key)
                                .map(|meta| (meta.kind.clone(), meta.uri_tail.clone()))
                        })
                        .collect()
                };
            assert_eq!(
                rows(fixture.index.document_metadata(&keys).await.unwrap()),
                vec![
                    Some(("comment".to_string(), "/1/comments/4".to_string())),
                    Some(("tenet".to_string(), "/tenets/9".to_string())),
                    Some(("thread_row".to_string(), "/db/journal/7".to_string())),
                ]
            );
            assert_eq!(
                fixture.index.stored_documents(&keys, None).unwrap().len(),
                3
            );
            let comment_meta = fixture
                .index
                .document_metadata(&keys[..1])
                .await
                .unwrap()
                .remove(&keys[0])
                .unwrap();

            fixture
                .db
                .execute_script(
                    "DELETE FROM comments WHERE id = 'c-1';
                     DELETE FROM tenets WHERE id = 'tenet-1';
                     INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                       VALUES ('row-sync', 'thread_rows', 'th-a:journal', 'thread_row', 'resync',
                               'pending', 2);",
                )
                .await
                .unwrap();
            fixture.index.apply_pending(&fixture.db).await.unwrap();
            assert_eq!(
                rows(fixture.index.document_metadata(&keys).await.unwrap()),
                vec![None, None, None]
            );
            assert!(fixture
                .index
                .stored_documents(&keys, None)
                .unwrap()
                .is_empty());

            // A drain that committed the index and died before its metadata
            // write leaves the row behind; the replayed delete, authorized by
            // project, finds the project on that row and removes it.
            let metadata = fixture.index.metadata_db().await.unwrap();
            documents::apply_changes(&metadata, vec![MetaChange::Upsert(Box::new(comment_meta))])
                .await
                .unwrap();
            fixture
                .db
                .execute_script(
                    "INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                       VALUES ('c-replay', 'comments', 'c-1', 'comment', 'delete', 'pending', 3);",
                )
                .await
                .unwrap();
            fixture
                .index
                .apply_pending_in_projects(&fixture.db, &["p".to_string()])
                .await
                .unwrap();
            assert!(fixture
                .index
                .document_metadata(&keys[..1])
                .await
                .unwrap()
                .is_empty());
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

    #[tokio::test]
    async fn serving_predecessor_keeps_search_live_and_replays_acknowledged_changes() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("cairn.db"))
            .await
            .unwrap();
        let old = dir.path().join("cairn.search");
        std::fs::create_dir(&old).unwrap();
        Index::create_in_dir(&old, search_schema(false)).unwrap();
        // Model the companion file already initialized on a previous boot.
        let metadata = PathBuf::from(format!("{}.db", old.display()));
        std::fs::File::create(metadata).unwrap();
        let serving = SearchIndex::open_for_serving(&old).unwrap();
        assert!(serving.needs_schema_upgrade());
        assert!(!serving.needs_rebuild());
        assert!(serving
            .query_terms_for_filters(
                "probe",
                &SearchFilters {
                    authored: Some(cairn_common::contract::AuthoredSearch::Operator),
                    ..SearchFilters::default()
                }
            )
            .unwrap_err()
            .to_string()
            .contains("pending search index upgrade"));
        db.execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
               VALUES ('i','p',1,'Predecessor probe','active','none',1,1);",
        )
        .await
        .unwrap();
        serving.rebuild(&db).await.unwrap();
        drop(serving);
        let serving = SearchIndex::open_for_serving(&old).unwrap();
        serving.prepare().await.unwrap();
        assert!(
            !serving.needs_rebuild(),
            "boot must not rebuild a complete predecessor"
        );
        assert!(serving
            .metadata_db()
            .await
            .unwrap()
            .query_opt_i64(
                "SELECT 1 FROM sqlite_schema WHERE name = 'search_documents_authored_uri'",
                (),
            )
            .await
            .unwrap()
            .is_none());
        let shadow = Arc::new(SearchIndex::open_for_serving(dir.path().join("shadow")).unwrap());
        serving.start_upgrade_capture().await;
        shadow.rebuild_shadow(&db).await.unwrap();
        db.execute(
            "UPDATE issues SET title = 'Cutover probe' WHERE id = 'i'",
            (),
        )
        .await
        .unwrap();
        serving.apply_pending(&db).await.unwrap();
        assert_eq!(serving.search("cutover", None).unwrap().len(), 1);
        assert!(shadow.search("cutover", None).unwrap().is_empty());
        let changes = serving.take_upgrade_changes(true).await;
        shadow
            .replay_upgrade_changes(&db, &["p".into()], changes)
            .await
            .unwrap();
        assert_eq!(shadow.search("cutover", None).unwrap().len(), 1);
        assert!(shadow.search("predecessor", None).unwrap().is_empty());
        shadow.validate_upgrade().await.unwrap();
        assert!(SearchIndex::open_for_serving(&old)
            .unwrap()
            .needs_schema_upgrade());
    }

    #[test]
    fn serving_open_marks_unusable_caches_for_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["corrupt", "foreign", "missing-metadata"] {
            let path = dir.path().join(name);
            std::fs::create_dir(&path).unwrap();
            match name {
                "corrupt" => std::fs::write(path.join("meta.json"), b"{").unwrap(),
                "foreign" => {
                    Index::create_in_dir(&path, Schema::builder().build()).unwrap();
                }
                _ => {
                    Index::create_in_dir(&path, search_schema(false)).unwrap();
                }
            }
            let index = SearchIndex::open_for_serving(path).unwrap();
            assert!(index.needs_rebuild(), "{name}");
            assert!(!index.needs_schema_upgrade(), "{name}");
            assert!(index.search("sentinel", None).unwrap().is_empty(), "{name}");
        }
    }

    #[tokio::test]
    async fn the_writer_opens_on_the_first_write_not_on_open() {
        let db_dir = tempfile::tempdir().unwrap();
        let index_dir = tempfile::tempdir().unwrap();
        let lock = index_dir.path().join(".tantivy-writer.lock");
        let db = LocalDb::open_migrated_for_test(db_dir.path().join("lazy.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
               VALUES ('i','p',1,'Lazy writer probe','active','none',1,1);",
        )
        .await
        .unwrap();

        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.prepare().await.unwrap();
        assert!(index.needs_rebuild());
        assert!(index.search("probe", None).unwrap().is_empty());
        assert!(index
            .document_metadata(&["issue:i".to_string()])
            .await
            .unwrap()
            .is_empty());
        assert!(!lock.exists(), "reads must not open the writer");

        assert_eq!(index.rebuild(&db).await.unwrap(), 1);
        assert!(lock.exists(), "the first write opens the writer");
        let hits = index.search("probe", None).unwrap();
        assert_eq!(
            hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
            ["i"]
        );
    }

    /// A returned hit's `matched` names every query word it holds, the common
    /// ones too, while ranking's coverage counts only the distinctive ones.
    #[tokio::test]
    async fn a_hit_names_every_query_word_it_holds() {
        let dir = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(dir.path().join("index")).unwrap();
        let meta = SearchDocumentMeta {
            key: "issue:i".to_string(),
            kind: "issue".to_string(),
            project_id: "p".to_string(),
            issue: Some(1),
            thread_id: None,
            job_id: None,
            node: None,
            turn: None,
            role: String::new(),
            title: "kestrel".to_string(),
            uri_base: "project".to_string(),
            uri_tail: "/1".to_string(),
            authored_uri_tail: None,
            created_at: 1,
            parties: Vec::new(),
        };
        index
            .load_fixture(vec![(meta, "common kestrel".to_string())], 40, "common")
            .await
            .unwrap();
        let terms = index.query_terms("kestrel common absent", false).unwrap();
        assert_eq!(terms.counted_mask(), 0b001, "only kestrel is distinctive");
        let hits = index
            .search_in_projects("kestrel common absent", None, &["p".to_string()])
            .unwrap();
        assert_eq!(
            hits.iter()
                .map(|hit| (hit.id.as_str(), hit.matched))
                .collect::<Vec<_>>(),
            [("i", 0b011)]
        );
    }

    /// An index of `docs` (`(key, body)`, every document an issue of project
    /// `p`) beside 2,000 filler documents, so a word a few documents hold is
    /// as rare as it would be live.
    async fn ranking_fixture(docs: &[(&str, &str)]) -> (tempfile::TempDir, SearchIndex) {
        let dir = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(dir.path().join("index")).unwrap();
        let fixture = docs
            .iter()
            .enumerate()
            .map(|(number, (key, body))| {
                (
                    SearchDocumentMeta {
                        key: format!("issue:{key}"),
                        kind: "issue".to_string(),
                        project_id: "p".to_string(),
                        issue: Some(number as i64 + 1),
                        thread_id: None,
                        job_id: None,
                        node: None,
                        turn: None,
                        role: String::new(),
                        title: String::new(),
                        uri_base: "project".to_string(),
                        uri_tail: format!("/{}", number + 1),
                        authored_uri_tail: None,
                        created_at: 1_790_000_000,
                        parties: Vec::new(),
                    },
                    body.to_string(),
                )
            })
            .collect();
        index
            .load_fixture(fixture, 2_000, "filler words of no interest to anyone")
            .await
            .unwrap();
        (dir, index)
    }

    fn ranked_ids(index: &SearchIndex, query: &str) -> Vec<String> {
        index
            .search_in_projects(
                query,
                Some(SearchFilters {
                    limit: Some(20),
                    ..Default::default()
                }),
                &["p".to_string()],
            )
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect()
    }

    #[tokio::test]
    async fn an_exact_identifier_outranks_documents_sharing_its_parts() {
        let (_dir, index) = ranking_fixture(&[
            (
                "exact",
                "Main test-failure: durable_suspend::tests::adoption::cancelling_a_parked_batch",
            ),
            (
                "sibling-1",
                "durable_suspend::tests::adoption::resumes_after_restart flaky timeout: \
                 cancelling a batch that was parked",
            ),
            (
                "sibling-2",
                "durable_suspend::tests::adoption::a_loss_is_charged flaky timeout: \
                 cancelling a batch that was parked",
            ),
            (
                "sibling-3",
                "durable_suspend::tests::adoption::held_call flaky timeout: \
                 cancelling a batch that was parked",
            ),
        ])
        .await;
        let identity = "durable_suspend::tests::adoption::cancelling_a_parked_batch";
        assert_eq!(
            ranked_ids(&index, identity).first().map(String::as_str),
            Some("exact")
        );
        // The siblings hold two more distinctive words; the exact name still leads.
        let ids = ranked_ids(&index, &format!("{identity} flaky timeout"));
        assert_eq!(ids.first().map(String::as_str), Some("exact"), "{ids:?}");
        assert_eq!(ids.len(), 4, "{ids:?}");
        let terms = index.query_terms(identity, false).unwrap();
        assert_eq!(terms.phrases.len(), 1);
        assert!(terms.phrases[0].counted, "{:?}", terms.phrases);
        assert_eq!(terms.counted_mask() & terms.exact_mask(), 0, "words only");
    }

    #[tokio::test]
    async fn an_issue_reference_and_a_short_sha_match_exactly() {
        let (_dir, index) = ranking_fixture(&[
            ("reference", "regressed after cairn/7486 landed on main"),
            (
                "apart",
                "7486 tests in cairn regressed after a merge landed",
            ),
            // The analyzer drops a token of 40 bytes or more, so a full sha is
            // never indexed; the shorter ones written in text are.
            ("sha", "landed in d1a11965f0e2c3b4"),
        ])
        .await;
        assert_eq!(
            ranked_ids(&index, "cairn/7486 regressed")
                .first()
                .map(String::as_str),
            Some("reference")
        );
        let terms = index.query_terms("d1a11965f0e2 landed", false).unwrap();
        assert!(
            terms.terms[0].prefix && terms.terms[0].in_corpus,
            "{terms:?}"
        );
        assert_eq!(
            ranked_ids(&index, "d1a11965f0e2 landed")
                .first()
                .map(String::as_str),
            Some("sha")
        );
    }

    #[tokio::test]
    async fn pinnable_finds_pinned_and_pin() {
        let (_dir, index) = ranking_fixture(&[
            ("pinned", "terminals stay pinned beside run"),
            ("pin", "enforced as a pin"),
            ("pine", "a pine tree"),
        ])
        .await;
        let mut ids = ranked_ids(&index, "pinnable");
        ids.sort();
        assert_eq!(ids, ["pin", "pinned"]);
        let terms = index.query_terms("pinnable", false).unwrap();
        assert_eq!(terms.terms[0].forms, ["pin", "pinned"]);
        assert!(terms.terms[0].distinctive);
    }

    #[tokio::test]
    async fn a_word_form_never_outranks_the_typed_spelling_within_a_tier() {
        let (_dir, index) =
            ranking_fixture(&[("form", "pin pin pin pin"), ("typed", "pinned once")]).await;
        assert_eq!(ranked_ids(&index, "pinned"), ["typed", "form"]);
    }

    #[tokio::test]
    async fn a_number_and_its_unit_match_joined_or_apart() {
        // Only the apart spelling is indexed, beside places repeating `ultra`:
        // `256gb` still counts, and the place holding both words leads.
        let (_dir, index) = ranking_fixture(&[
            ("apart", "M5 Ultra with 256 GB of unified memory"),
            ("ultra-1", "ultra ultra ultra"),
            ("ultra-2", "ultra ultra ultra ultra"),
            ("ultra-3", "ultra wide ultra"),
        ])
        .await;
        let terms = index.query_terms("256gb ultra", false).unwrap();
        assert!(terms.terms[0].distinctive, "{terms:?}");
        assert_eq!(terms.terms[0].doc_freq, 1);
        assert_eq!(ranked_ids(&index, "256gb ultra")[0], "apart");
        // A decimal keeps its whole quantity.
        let terms = index.query_terms("1.5gb", false).unwrap();
        assert_eq!(terms.terms[1].forms, ["1 5 gb"]);

        // `256 GB` finds the joined spelling, holding both words.
        let (_dir, index) =
            ranking_fixture(&[("joined", "the 256gb machine"), ("other", "256 reasons")]).await;
        let hits = index
            .search_in_projects("256 GB", None, &["p".to_string()])
            .unwrap();
        let joined = hits.iter().find(|hit| hit.id == "joined").expect("found");
        assert_eq!(joined.matched & 0b11, 0b11);
    }

    #[test]
    fn identifier_rule() {
        for (chunk, expected) in [
            (
                "durable_suspend::tests::x",
                Some("durable_suspend::tests::x"),
            ),
            ("cairn/7486", Some("cairn/7486")),
            (
                "publish-executor-protocol",
                Some("publish-executor-protocol"),
            ),
            ("stage:runtime", Some("stage:runtime")),
            ("`stage:runtime`", Some("stage:runtime")),
            ("(cairn/5399),", Some("cairn/5399")),
            ("cairn-core's", Some("cairn-core")),
            ("config/workflows.rs:556", Some("config/workflows.rs:556")),
            ("I/O", None),
            ("a/b", None),
            ("don't", None),
            ("pinnable", None),
            ("main@41bdf3b4", None),
            ("`!command.contains(\"test\")`", None),
        ] {
            assert_eq!(identifier(chunk), expected, "{chunk}");
        }
        assert!(commit_id("d1a11965"));
        assert!(!commit_id("deadbeef"), "no digit");
        assert!(!commit_id("123456"), "too short");
        let forms = |query: &str| -> Vec<(Vec<String>, String)> { unit_forms(query) };
        let pair = |carriers: &[&str], form: &str| {
            (
                carriers.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
                form.to_string(),
            )
        };
        assert_eq!(forms("256gb ultra"), [pair(&["256gb"], "256 gb")]);
        assert_eq!(forms("256 GB"), [pair(&["256", "gb"], "256gb")]);
        assert_eq!(forms("(1.5gb)"), [pair(&["5gb"], "1 5 gb")]);
        assert_eq!(forms("1.5 GB"), [pair(&["5", "gb"], "1 5gb")]);
        assert!(forms("256zz 1.2.3gb gb").is_empty());
        let mut stems = Stems::new();
        assert_eq!(stems.of("pinnable"), "pin");
        assert_eq!(stems.of("pinned"), "pin");
        assert_eq!(stems.of("searchable"), "search");
        assert_eq!(
            underived("tabl".to_string()),
            "tabl",
            "too short to underive"
        );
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
