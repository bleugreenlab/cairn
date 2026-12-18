//! The search metadata file and the locations it records.
//!
//! Every indexed document has one `search_documents` row in a database file
//! beside the index (`<index>.db`). The row says where the document lives —
//! kind, project, issue number, thread, job, node, turn — and its URI, without
//! any body text and without any renameable name: a URI is stored as a base
//! (`project`, `thread` or `absolute`) plus the tail after the name-bearing
//! prefix, and a reader joins the live project key or thread name on. The
//! rows are written by the same apply step as the index documents, after the
//! index commit and before the outbox is acknowledged, so a replay converges
//! both halves.
//!
//! [`Locator`] resolves the coordinates a batch of documents needs in a few
//! batched reads of the main database, once per apply batch or rebuild.

use std::collections::{BTreeSet, HashMap};

use cairn_uri::{
    build_db_row_uri, build_issue_comment_uri, build_issue_messages_uri, build_issue_uri,
    build_message_uri, build_node_artifact_uri, build_node_chat_turn_uri, build_node_chat_uri,
    build_node_uri, build_post_comment_uri, build_project_messages_uri, build_project_tenet_uri,
    build_project_uri, build_task_artifact_uri, build_task_chat_turn_uri, build_task_chat_uri,
    build_thread_uri, build_transcript_event_uri,
};
use turso::Value;

use super::{source_key, SearchDocument};
use crate::models::SearchContentType;
use crate::storage::{fold_if_due, DbResult, FoldTally, LocalDb, Migration, RowExt};

/// The metadata shape the file's rows were written for. Bump it whenever the
/// index schema or the metadata a document records changes: a file stamped
/// with another version (or left `rebuilding`) makes the index rebuild both.
pub const SEARCH_SCHEMA_VERSION: &str = "2";
pub(super) const PREDECESSOR_SCHEMA_VERSION: &str = "1";

/// The `search_meta` value a rebuild stamps while it rewrites the rows.
pub(super) const REBUILDING: &str = "rebuilding";

/// The metadata file's own migration lineage.
pub const SEARCH_MIGRATIONS: &[Migration] = &[
    Migration::new(
        "0001",
        "search_documents",
        include_str!("../../../../../search_migrations/0001_search_documents.sql"),
    ),
    Migration::new(
        "0002",
        "search_document_parties",
        include_str!("../../../../../search_migrations/0002_search_document_parties.sql"),
    ),
    Migration::new(
        "0003",
        "search_authored_event_uri",
        include_str!("../../../../../search_migrations/0003_search_authored_event_uri.sql"),
    ),
    Migration::new(
        "0004",
        "search_authored_event_uri_index",
        include_str!("../../../../../search_migrations/0004_search_authored_event_uri_index.sql"),
    ),
];

pub(super) fn migrations(include_authored_index: bool) -> &'static [Migration] {
    if include_authored_index {
        SEARCH_MIGRATIONS
    } else {
        &SEARCH_MIGRATIONS[..3]
    }
}

/// Rows per write transaction when a rebuild rewrites the file. Turso keeps a
/// transaction's row versions in memory, so a rebuild never writes millions
/// of rows in one.
const REBUILD_CHUNK: usize = 10_000;

/// Logical-log size at which the metadata file folds.
///
/// The engine replays every unfolded log record into memory when the file is
/// opened and keeps those rows resident until a fold, so the log's size is
/// paid in memory for the life of the process and in replay time at every
/// boot. Measured on a copy of a production file (656k rows, nothing yet
/// folded, a 314 MiB log): opening it took 8.7 to 9.1 s and held 1.69 GB, or
/// about 5 bytes of memory per byte of log; the fold took 11.8 s; afterwards
/// the same rows opened in 50 ms at 57 MB (cairn/8094). At 8 MiB the log
/// holds about 45 MB and folds in about a third of a second. The main
/// database's [`crate::storage::FOLD_AT_LOG_BYTES`] is sized for its writers'
/// rate and would hold about 350 MB here; this file's writes are a trickle
/// once its rebuild is done, so a small threshold folds rarely.
pub(super) const FOLD_AT_LOG_BYTES: u64 = 8 * 1024 * 1024;

/// Fold the metadata file's log if it is past [`FOLD_AT_LOG_BYTES`].
pub(super) async fn fold_if_past_threshold(db: &LocalDb) {
    fold_if_due(
        db,
        FOLD_AT_LOG_BYTES,
        &mut FoldTally::default(),
        "search metadata",
    )
    .await;
}

/// Ids per `IN (...)` lookup against the main database.
const LOOKUP_CHUNK: usize = 500;

/// One `search_documents` row.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchDocumentMeta {
    /// The index source key, `{content_type}:{source_id}`.
    pub key: String,
    /// The public kind (`SearchContentType::public_kind`).
    pub kind: String,
    /// Empty for a workspace post.
    pub project_id: String,
    /// Issue number.
    pub issue: Option<i64>,
    pub thread_id: Option<String>,
    pub job_id: Option<String>,
    /// `{exec}/{node}[/task/{task}]` for a document of an issue node.
    pub node: Option<String>,
    /// `turns.sequence`, only when the turn is addressable.
    pub turn: Option<i64>,
    pub role: String,
    pub title: String,
    /// `project`, `thread` or `absolute`.
    pub uri_base: String,
    /// The URI after its base's prefix; the whole URI for `absolute`.
    pub uri_tail: String,
    /// Exact event path when an authored carrier has no addressable turn.
    pub authored_uri_tail: Option<String>,
    pub created_at: i64,
    /// The threads and issues the document is filed under besides its own (a
    /// message's parties). Written with the row; not read back with it.
    pub parties: Vec<MetaParty>,
}

/// Where a metadata row is stored: the address a reader renders, split as the
/// row stores it. A stored URI is relative to its base, so two projects' issue
/// 7 store the same tail, as do two threads' artifacts: the project, and for a
/// thread-relative URI the thread, complete the identity. Every version of an
/// artifact shares one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DocumentAddress {
    pub project_id: String,
    pub thread_id: Option<String>,
    pub uri_base: String,
    pub uri_tail: String,
}

impl DocumentAddress {
    pub fn of(row: &SearchDocumentMeta) -> Self {
        Self {
            project_id: row.project_id.clone(),
            thread_id: (row.uri_base == "thread")
                .then(|| row.thread_id.clone())
                .flatten(),
            uri_base: row.uri_base.clone(),
            uri_tail: row.uri_tail.clone(),
        }
    }
}

/// One `search_document_parties` row: a thread, or an issue of a project.
#[derive(Debug, Clone, PartialEq)]
pub struct MetaParty {
    pub thread_id: Option<String>,
    pub issue: Option<i64>,
    pub project_id: String,
}

const META_COLUMNS: &str = "key, kind, project_id, issue, thread_id, job_id, node, turn, role, title, uri_base, uri_tail, created_at, authored_uri_tail";

impl SearchDocumentMeta {
    fn from_row(row: &turso::Row) -> DbResult<Self> {
        Ok(Self {
            key: row.text(0)?,
            kind: row.text(1)?,
            project_id: row.text(2)?,
            issue: row.opt_i64(3)?,
            thread_id: row.opt_text(4)?,
            job_id: row.opt_text(5)?,
            node: row.opt_text(6)?,
            turn: row.opt_i64(7)?,
            role: row.text(8)?,
            title: row.text(9)?,
            uri_base: row.text(10)?,
            uri_tail: row.text(11)?,
            created_at: row.i64(12)?,
            authored_uri_tail: row.opt_text(13)?,
            parties: Vec::new(),
        })
    }

    fn params(&self) -> Vec<Value> {
        let text = |value: &str| Value::Text(value.to_string());
        let opt_text = |value: &Option<String>| value.clone().map_or(Value::Null, Value::Text);
        let opt_int = |value: Option<i64>| value.map_or(Value::Null, Value::Integer);
        vec![
            text(&self.key),
            text(&self.kind),
            text(&self.project_id),
            opt_int(self.issue),
            opt_text(&self.thread_id),
            opt_text(&self.job_id),
            opt_text(&self.node),
            opt_int(self.turn),
            text(&self.role),
            text(&self.title),
            text(&self.uri_base),
            text(&self.uri_tail),
            Value::Integer(self.created_at),
            opt_text(&self.authored_uri_tail),
        ]
    }
}

/// One change an apply step makes to the metadata file.
#[derive(Debug, Clone)]
pub(super) enum MetaChange {
    Upsert(Box<SearchDocumentMeta>),
    Delete(String),
    /// Every chat-turn row of a job.
    DeleteJobEvents(String),
    /// A document whose thread was re-tagged.
    Retag {
        key: String,
        thread_id: Option<String>,
    },
}

const UPSERT_SQL: &str = "INSERT OR REPLACE INTO search_documents (key, kind, project_id, issue, thread_id, job_id, node, turn, role, title, uri_base, uri_tail, created_at, authored_uri_tail) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)";

const DELETE_PARTIES_SQL: &str = "DELETE FROM search_document_parties WHERE key = ?1";

const INSERT_PARTY_SQL: &str = "INSERT INTO search_document_parties (key, thread_id, issue, project_id) VALUES (?1, ?2, ?3, ?4)";

/// Write one row and replace its party rows.
async fn upsert_row(
    conn: &crate::storage::TrackedConnection,
    meta: &SearchDocumentMeta,
) -> DbResult<()> {
    conn.execute(UPSERT_SQL, meta.params()).await?;
    conn.execute(DELETE_PARTIES_SQL, (meta.key.clone(),))
        .await?;
    for party in &meta.parties {
        conn.execute(
            INSERT_PARTY_SQL,
            turso::params![
                meta.key.clone(),
                party.thread_id.clone(),
                party.issue,
                party.project_id.clone()
            ],
        )
        .await?;
    }
    Ok(())
}

/// Apply one batch's changes in one transaction. Idempotent: an upsert
/// replaces by key and a delete of an absent key changes nothing.
pub(super) async fn apply_changes(db: &LocalDb, changes: Vec<MetaChange>) -> DbResult<()> {
    if changes.is_empty() {
        return Ok(());
    }
    db.write(move |conn| {
        let changes = changes.clone();
        Box::pin(async move {
            for change in changes {
                match change {
                    MetaChange::Upsert(meta) => upsert_row(conn, &meta).await?,
                    MetaChange::Delete(key) => {
                        conn.execute(DELETE_PARTIES_SQL, (key.clone(),)).await?;
                        conn.execute("DELETE FROM search_documents WHERE key = ?1", (key,))
                            .await?;
                    }
                    MetaChange::DeleteJobEvents(job_id) => {
                        conn.execute(
                            "DELETE FROM search_documents WHERE job_id = ?1 AND kind = 'chat_turn'",
                            (job_id,),
                        )
                        .await?;
                    }
                    MetaChange::Retag { key, thread_id } => {
                        conn.execute(
                            "UPDATE search_documents SET thread_id = ?2 WHERE key = ?1",
                            turso::params![key, thread_id],
                        )
                        .await?;
                    }
                }
            }
            Ok(())
        })
    })
    .await
}

/// The project a metadata row records for `key`. Deletes fall back on it when
/// the index no longer holds the document: a drain that committed the index
/// but died before the metadata write replays its deletes against this.
pub(super) async fn recorded_project(db: &LocalDb, key: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT project_id FROM search_documents WHERE key = ?1",
        (key.to_string(),),
        |row| row.text(0),
    )
    .await
}

/// The project a job's chat-turn rows record, for the same replay.
pub(super) async fn recorded_job_project(db: &LocalDb, job_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT project_id FROM search_documents WHERE job_id = ?1 AND kind = 'chat_turn' LIMIT 1",
        (job_id.to_string(),),
        |row| row.text(0),
    )
    .await
}

/// The file's recorded `schema_version`, if any.
pub(super) async fn schema_version(db: &LocalDb) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT value FROM search_meta WHERE key = 'schema_version'",
        (),
        |row| row.text(0),
    )
    .await
}

async fn set_schema_version(db: &LocalDb, version: &str) -> DbResult<()> {
    db.execute(
        "INSERT OR REPLACE INTO search_meta (key, value) VALUES ('schema_version', ?1)",
        (version.to_string(),),
    )
    .await?;
    Ok(())
}

/// Replace every row with `rows`, in bounded transactions. The file reads
/// `rebuilding` until the last row is in, so a crash part-way leaves a
/// version [`super::SearchIndex::prepare`] rebuilds from.
///
/// The log folds between transactions at [`FOLD_AT_LOG_BYTES`], and once more
/// at the end whatever its size, so a rebuild leaves its rows in the main file
/// rather than in a log every later open replays.
pub(super) async fn rewrite_all(
    db: &LocalDb,
    rows: Vec<SearchDocumentMeta>,
    version: &'static str,
) -> DbResult<()> {
    begin_rebuild(db).await?;
    append_rebuild_rows(db, rows).await?;
    finish_rebuild(db, version).await
}

pub(super) async fn begin_rebuild(db: &LocalDb) -> DbResult<()> {
    set_schema_version(db, REBUILDING).await?;
    for table in ["search_documents", "search_document_parties"] {
        loop {
            let deleted = db
                .execute(
                    format!(
                        "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} LIMIT {REBUILD_CHUNK})"
                    ),
                    (),
                )
                .await?;
            if deleted == 0 {
                break;
            }
            fold_if_past_threshold(db).await;
        }
    }
    Ok(())
}

pub(super) async fn append_rebuild_rows(
    db: &LocalDb,
    rows: Vec<SearchDocumentMeta>,
) -> DbResult<()> {
    let mut rows = rows.into_iter().peekable();
    while rows.peek().is_some() {
        let chunk: Vec<SearchDocumentMeta> = rows.by_ref().take(REBUILD_CHUNK).collect();
        db.write(move |conn| {
            let chunk = chunk.clone();
            Box::pin(async move {
                for meta in chunk {
                    upsert_row(conn, &meta).await?;
                }
                Ok(())
            })
        })
        .await?;
        fold_if_past_threshold(db).await;
    }
    Ok(())
}

pub(super) async fn finish_rebuild(db: &LocalDb, version: &'static str) -> DbResult<()> {
    set_schema_version(db, version).await?;
    // A threshold of zero: fold now, unless an earlier fold is still running.
    fold_if_due(db, 0, &mut FoldTally::default(), "search metadata").await;
    Ok(())
}

/// The rows for `keys`, at most [`LOOKUP_CHUNK`] * 2 per statement.
pub(super) async fn rows_by_key(
    db: &LocalDb,
    keys: &[String],
) -> DbResult<HashMap<String, SearchDocumentMeta>> {
    let mut out = HashMap::new();
    for chunk in keys.chunks(1000) {
        let sql = format!(
            "SELECT {META_COLUMNS} FROM search_documents WHERE key IN ({})",
            placeholders(chunk.len())
        );
        let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
        for meta in db
            .query_all(sql, params, SearchDocumentMeta::from_row)
            .await?
        {
            out.insert(meta.key.clone(), meta);
        }
    }
    Ok(out)
}

/// The newest version's time of each artifact, one seek of
/// `search_documents_uri` per artifact.
pub(super) async fn newest_artifact_versions(
    db: &LocalDb,
    artifacts: &[DocumentAddress],
) -> DbResult<HashMap<DocumentAddress, i64>> {
    let artifacts: BTreeSet<DocumentAddress> = artifacts.iter().cloned().collect();
    db.read(|conn| {
        let artifacts = artifacts.clone();
        Box::pin(async move {
            let mut newest = HashMap::with_capacity(artifacts.len());
            for artifact in artifacts {
                let mut rows = conn
                    .query(
                        "SELECT max(created_at) FROM search_documents
                          WHERE project_id = ?1 AND uri_base = ?2 AND uri_tail = ?3
                            AND kind = 'artifact' AND (?4 IS NULL OR thread_id = ?4)",
                        turso::params![
                            artifact.project_id.as_str(),
                            artifact.uri_base.as_str(),
                            artifact.uri_tail.as_str(),
                            artifact.thread_id.as_deref()
                        ],
                    )
                    .await?;
                let time = match rows.next().await? {
                    Some(row) => row.opt_i64(0)?,
                    None => None,
                };
                drop(rows);
                if let Some(time) = time {
                    newest.insert(artifact, time);
                }
            }
            Ok(newest)
        })
    })
    .await
}

/// The newest row stored at each ordinary or authored address: what a kept
/// result's address names now. An address with no row is absent from the map.
pub(super) async fn newest_at(
    db: &LocalDb,
    addresses: &[DocumentAddress],
    include_authored: bool,
) -> DbResult<HashMap<DocumentAddress, SearchDocumentMeta>> {
    let addresses: BTreeSet<DocumentAddress> = addresses.iter().cloned().collect();
    db.read(|conn| {
        let addresses = addresses.clone();
        Box::pin(async move {
            let mut found = HashMap::with_capacity(addresses.len());
            for address in addresses {
                let columns = ["uri_tail", "authored_uri_tail"];
                for column in &columns[..1 + usize::from(include_authored)] {
                    let mut rows = conn
                        .query(
                            &format!(
                                "SELECT {META_COLUMNS} FROM search_documents
                                  WHERE project_id = ?1 AND uri_base = ?2 AND {column} = ?3
                                    AND (?4 IS NULL OR thread_id = ?4)
                                  ORDER BY created_at DESC LIMIT 1"
                            ),
                            turso::params![
                                address.project_id.as_str(),
                                address.uri_base.as_str(),
                                address.uri_tail.as_str(),
                                address.thread_id.as_deref()
                            ],
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        found.insert(address.clone(), SearchDocumentMeta::from_row(&row)?);
                        break;
                    }
                }
            }
            Ok(found)
        })
    })
    .await
}

/// The thread-row keys indexed for one thread, optionally one table of it.
pub(super) async fn thread_row_keys(
    db: &LocalDb,
    thread_id: &str,
    table: Option<&str>,
) -> DbResult<Vec<String>> {
    let keys = db
        .query_all(
            "SELECT key FROM search_documents WHERE thread_id = ?1 AND kind = 'thread_row'",
            (thread_id.to_string(),),
            |row| row.text(0),
        )
        .await?;
    Ok(match table {
        Some(table) => {
            let prefix = source_key(
                &SearchContentType::ThreadRow,
                &format!("{thread_id}:{table}:"),
            );
            keys.into_iter()
                .filter(|key| key.starts_with(&prefix))
                .collect()
        }
        None => keys,
    })
}

/// The keys indexed for one scope of an external source, across its content
/// types. A key range over the primary key, so it seeks rather than scans.
pub(super) async fn external_keys(
    db: &LocalDb,
    content_types: &[SearchContentType],
    scope: &str,
) -> DbResult<Vec<String>> {
    let mut keys = Vec::new();
    for content_type in content_types {
        // Every key of the scope starts `{type}:{scope}:`; `;` is the
        // character after `:`, so the range is exactly that prefix.
        let low = source_key(content_type, &format!("{scope}:"));
        let high = source_key(content_type, &format!("{scope};"));
        keys.extend(
            db.query_all(
                "SELECT key FROM search_documents WHERE key >= ?1 AND key < ?2",
                (low, high),
                |row| row.text(0),
            )
            .await?,
        );
    }
    Ok(keys)
}

/// The address of an external source's document, from its type and its
/// `{scope}:{key}` source id. `None` for a type no external source supplies.
pub(super) fn external_uri(content_type: &SearchContentType, source_id: &str) -> Option<String> {
    let (_, key) = source_id.split_once(':')?;
    match content_type {
        SearchContentType::Help if key.is_empty() => Some("cairn://help".to_string()),
        SearchContentType::Help => Some(format!("cairn://help?kind={key}")),
        // The default branch's current file: the index holds that branch's
        // text, which a just-merged change may make differ for a moment.
        SearchContentType::File => Some(format!("file:{key}?branch=main")),
        // The bare library address, which resolves to the definition in
        // force for the reader's project.
        SearchContentType::Skill => Some(format!("cairn://skills/{key}")),
        SearchContentType::Agent => Some(format!("cairn://agents/{key}")),
        SearchContentType::Recipe => Some(format!("cairn://recipes/{key}")),
        SearchContentType::Workflow => Some(format!("cairn://workflows/{key}")),
        SearchContentType::Response => Some(format!("cairn://responses/{key}")),
        SearchContentType::Route => Some(format!("cairn://routes/{key}")),
        _ => None,
    }
}

fn placeholders(count: usize) -> String {
    (1..=count)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A thread row's `source_id`, `{thread_id}:{table}:{pk}`, split. The key may
/// itself hold colons; thread ids and table names do not.
pub(super) fn split_thread_row_id(source_id: &str) -> Option<(&str, &str, &str)> {
    let mut parts = source_id.splitn(3, ':');
    Some((parts.next()?, parts.next()?, parts.next()?))
}

/// Navigation coordinates of one job. A sub-agent task is addressed through
/// its parent node, so the node segment and execution come from the parent.
#[derive(Debug, Clone, Default)]
struct JobNav {
    node_segment: Option<String>,
    task_segment: Option<String>,
    /// The thread whose name addresses the job: its own, else its parent's.
    thread_id: Option<String>,
    exec_seq: Option<i64>,
    /// The job's first session: the only one `chat/turn/{n}` resolves.
    primary_session_id: Option<String>,
    /// The issue the job (or its parent) works.
    issue_id: Option<String>,
}

/// The coordinates a batch of documents resolves against.
#[derive(Debug, Default)]
pub(super) struct Locator {
    project_keys: HashMap<String, String>,
    /// Thread id to (name, project id).
    /// Thread id to its home and its project's id.
    threads: HashMap<String, (cairn_uri::ThreadHome, String)>,
    /// Issue id to (number, project id).
    issues: HashMap<String, (i64, String)>,
    jobs: HashMap<String, JobNav>,
    comment_seqs: HashMap<String, i64>,
    post_comment_parents: HashMap<String, i64>,
    tenet_numbers: HashMap<String, i64>,
    message_numbers: HashMap<String, i64>,
    /// Turn id to (session, sequence).
    turns: HashMap<String, (Option<String>, i64)>,
    authored_runs: HashMap<String, i64>,
}

impl Locator {
    /// Everything `documents` name, in a handful of batched reads.
    pub(super) async fn load<'a>(
        db: &LocalDb,
        documents: impl Iterator<Item = &'a SearchDocument>,
    ) -> DbResult<Self> {
        let mut issues = BTreeSet::new();
        let mut jobs = BTreeSet::new();
        let mut comments = BTreeSet::new();
        let mut post_comments = BTreeSet::new();
        let mut tenets = BTreeSet::new();
        let mut messages = BTreeSet::new();
        let mut turns = BTreeSet::new();
        let mut authored_runs = BTreeSet::new();
        let mut any = false;
        for document in documents {
            any = true;
            issues.extend(document.issue_id.clone());
            issues.extend(document.party_issues.iter().cloned());
            jobs.extend(document.job_id.clone());
            jobs.extend(document.recipient_jobs.iter().cloned());
            turns.extend(document.turn_id.clone());
            authored_runs.extend(document.authored_event.iter().map(|(run, _)| run.clone()));
            let id = document.source_id.clone();
            match document.content_type {
                SearchContentType::Comment => {
                    comments.insert(id);
                }
                SearchContentType::PostComment => {
                    post_comments.insert(id);
                }
                SearchContentType::Tenet => {
                    tenets.insert(id);
                }
                SearchContentType::Message => {
                    messages.insert(id);
                }
                _ => {}
            }
        }
        if !any {
            return Ok(Self::default());
        }
        let pair_text = |row: &turso::Row| Ok((row.text(0)?, row.text(1)?));
        let pair_int = |row: &turso::Row| Ok((row.text(0)?, row.i64(1)?));
        let jobs = by_ids(db, jobs, job_nav_sql, job_nav_row).await?;
        // A recipient job's issue addresses it, so it is looked up too.
        issues.extend(jobs.values().filter_map(|nav| nav.issue_id.clone()));
        Ok(Self {
            project_keys: db
                .query_all("SELECT id, key FROM projects", (), pair_text)
                .await?
                .into_iter()
                .collect(),
            threads: db
                .query_all(
                    "SELECT t.id, t.name, t.project_id, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id) FROM threads t",
                    (),
                    |row| {
                        Ok((
                            row.text(0)?,
                            (
                                crate::lineage::thread_home(row.text(1)?, row.opt_text(3)?),
                                row.text(2)?,
                            ),
                        ))
                    },
                )
                .await?
                .into_iter()
                .collect(),
            issues: by_ids(
                db,
                issues,
                |p| format!("SELECT id, number, project_id FROM issues WHERE id IN ({p})"),
                |row| Ok((row.text(0)?, (row.i64(1)?, row.text(2)?))),
            )
            .await?,
            jobs,
            // Match the transcript reader's created_at/rowid order for a job.
            authored_runs: by_ids(
                db,
                authored_runs,
                |p| format!(
                    "SELECT r.id, 1 + (SELECT count(*) FROM runs prior
                         WHERE prior.job_id = r.job_id AND (prior.created_at < r.created_at
                            OR (prior.created_at = r.created_at AND prior.rowid < r.rowid)))
                     FROM runs r WHERE r.id IN ({p})"
                ),
                pair_int,
            )
            .await?,
            message_numbers: by_ids(
                db,
                messages,
                |p| {
                    format!(
                        "SELECT id, number FROM messages WHERE id IN ({p}) AND number IS NOT NULL"
                    )
                },
                pair_int,
            )
            .await?,
            comment_seqs: by_ids(
                db,
                comments,
                |p| format!("SELECT id, seq FROM comments WHERE id IN ({p})"),
                pair_int,
            )
            .await?,
            post_comment_parents: by_ids(
                db,
                post_comments,
                |p| {
                    format!("SELECT CAST(id AS TEXT), post_id FROM post_comments WHERE id IN ({p})")
                },
                pair_int,
            )
            .await?,
            tenet_numbers: by_ids(
                db,
                tenets,
                |p| format!("SELECT id, number FROM tenets WHERE id IN ({p})"),
                pair_int,
            )
            .await?,
            turns: by_ids(
                db,
                turns,
                |p| format!("SELECT id, session_id, sequence FROM turns WHERE id IN ({p})"),
                |row| Ok((row.text(0)?, (row.opt_text(1)?, row.i64(2)?))),
            )
            .await?,
        })
    }

    /// The metadata row for `document`, or `None` when its URI cannot be
    /// resolved (its project, parent or thread is gone).
    ///
    /// A document addressed through a thread's name also takes that thread as
    /// its own (`document.thread_id`), so the index's thread term and the row's
    /// `thread_id` agree with the URI a reader renders from it.
    pub(super) fn locate(&self, document: &mut SearchDocument) -> Option<SearchDocumentMeta> {
        let key = source_key(&document.content_type, &document.source_id);
        let issue = document
            .issue_id
            .as_ref()
            .and_then(|id| self.issues.get(id))
            .map(|(number, _)| *number);
        if document.content_type == SearchContentType::Message {
            document.title = self.message_title(document, issue);
        }
        let parties = self.parties(document);
        let mut node = None;
        let mut turn = None;
        let (base, tail) = match document.content_type {
            SearchContentType::Post => {
                ("absolute", format!("cairn://posts/{}", document.source_id))
            }
            SearchContentType::PostComment => {
                let parent = *self.post_comment_parents.get(&document.source_id)?;
                let comment = document.source_id.parse::<i64>().ok()?;
                ("absolute", build_post_comment_uri(parent, comment))
            }
            // A project-scope library definition is addressed through its
            // project (`cairn://p/KEY/skills/ID`), which opens that
            // project's definition whoever reads it; the bare address would
            // resolve against the reader's own run.
            ref content_type if content_type.is_library() && !document.project_id.is_empty() => {
                self.project_keys.get(&document.project_id)?;
                let bare = external_uri(content_type, &document.source_id)?;
                ("project", bare.strip_prefix("cairn:/")?.to_string())
            }
            ref content_type if content_type.is_external() => {
                ("absolute", external_uri(content_type, &document.source_id)?)
            }
            SearchContentType::ThreadRow => {
                let project = self.project_keys.get(&document.project_id)?;
                let home = self.thread_home(document.thread_id.as_ref()?)?;
                let (_, table, pk) = split_thread_row_id(&document.source_id)?;
                let prefix = build_thread_uri(project, home);
                let uri = build_db_row_uri(&format!("{prefix}/db"), table, pk);
                ("thread", strip(&uri, &prefix)?)
            }
            _ => {
                let project = self.project_keys.get(&document.project_id)?;
                let nav = document.job_id.as_ref().and_then(|id| self.jobs.get(id));
                let thread = nav
                    .and_then(|nav| nav.thread_id.as_ref())
                    .and_then(|id| Some((id, self.thread_home(id)?)));
                if matches!(
                    document.content_type,
                    SearchContentType::Event | SearchContentType::Artifact
                ) {
                    if let Some(turn_seq) = self.addressable_turn(document, nav) {
                        turn = Some(turn_seq);
                    }
                }
                let turn32 = turn.map(|turn| turn as i32);
                match (document.content_type.clone(), nav, thread) {
                    (
                        content_type @ (SearchContentType::Event | SearchContentType::Artifact),
                        Some(nav),
                        Some((thread_id, home)),
                    ) => {
                        let coordinate = home.session_coordinate();
                        let uri = node_uri(&content_type, project, 0, &coordinate, 0, nav, turn32);
                        document.thread_id = Some(thread_id.clone());
                        ("thread", strip(&uri, &build_thread_uri(project, home))?)
                    }
                    (
                        content_type @ (SearchContentType::Event | SearchContentType::Artifact),
                        Some(
                            nav @ JobNav {
                                node_segment: Some(segment),
                                exec_seq: Some(exec),
                                ..
                            },
                        ),
                        None,
                    ) if issue.is_some() => {
                        let number = issue? as i32;
                        let exec = *exec as i32;
                        node = Some(match &nav.task_segment {
                            Some(task) => format!("{exec}/{segment}/task/{task}"),
                            None => format!("{exec}/{segment}"),
                        });
                        let uri =
                            node_uri(&content_type, project, number, segment, exec, nav, turn32);
                        ("project", strip(&uri, &build_project_uri(project))?)
                    }
                    (content_type, _, _) => {
                        // Unaddressable through a node: the issue, else the
                        // project. A turn without its node has no address.
                        turn = None;
                        let uri = match (&content_type, issue) {
                            (SearchContentType::Comment, Some(number)) => {
                                match self.comment_seqs.get(&document.source_id) {
                                    Some(seq) => {
                                        build_issue_comment_uri(project, number as i32, *seq as i32)
                                    }
                                    None => build_issue_uri(project, number as i32),
                                }
                            }
                            // A message's own address; a row the number
                            // trigger has not stamped falls back to its board.
                            (SearchContentType::Message, _) => {
                                match self.message_numbers.get(&document.source_id) {
                                    Some(number) => build_message_uri(project, *number as u64),
                                    None => match issue {
                                        Some(number) => {
                                            build_issue_messages_uri(project, number as i32)
                                        }
                                        None => build_project_messages_uri(project),
                                    },
                                }
                            }
                            (SearchContentType::Tenet, _) => {
                                let number = self.tenet_numbers.get(&document.source_id)?;
                                build_project_tenet_uri(project, &number.to_string())
                            }
                            (_, Some(number)) => build_issue_uri(project, number as i32),
                            (_, None) => build_project_uri(project),
                        };
                        ("project", strip(&uri, &build_project_uri(project))?)
                    }
                }
            }
        };
        let authored_uri_tail = if turn.is_none() {
            self.authored_uri_tail(document, base, &tail)
        } else {
            None
        };
        Some(SearchDocumentMeta {
            key,
            kind: document.content_type.public_kind().to_string(),
            project_id: document.project_id.clone(),
            issue,
            thread_id: document.thread_id.clone(),
            job_id: document.job_id.clone(),
            node,
            turn,
            role: document.role.clone(),
            title: document.title.clone(),
            uri_base: base.to_string(),
            uri_tail: tail,
            authored_uri_tail,
            created_at: document.created_at,
            parties,
        })
    }

    fn authored_uri_tail(
        &self,
        document: &SearchDocument,
        base: &str,
        tail: &str,
    ) -> Option<String> {
        let (run, event_seq) = document.authored_event.as_ref()?;
        let run_seq = i32::try_from(*self.authored_runs.get(run)?).ok()?;
        let home = tail.strip_suffix("/chat")?;
        let project = self.project_keys.get(&document.project_id)?;
        let prefix = match base {
            "thread" => {
                build_thread_uri(project, self.thread_home(document.thread_id.as_deref()?)?)
            }
            "project" => build_project_uri(project),
            _ => return None,
        };
        let event = build_transcript_event_uri(&format!("{prefix}{home}"), run_seq, *event_seq)?;
        strip(&event, &prefix)
    }

    fn thread_home(&self, thread_id: &str) -> Option<&cairn_uri::ThreadHome> {
        self.threads.get(thread_id).map(|(home, _)| home)
    }

    /// A message's title: its sender, then whom it went to. A direct names
    /// each recipient's address in position order; a channel message names
    /// its channel. The title field is searchable, so `in=title` finds a
    /// message by either side.
    fn message_title(&self, document: &SearchDocument, issue: Option<i64>) -> String {
        let sender = &document.title;
        let recipients: Vec<String> = if document.recipient_jobs.is_empty() {
            let project = self.project_keys.get(&document.project_id);
            let channel = match (project, issue, &document.thread_id) {
                (Some(project), Some(number), _) => Some(build_issue_uri(project, number as i32)),
                (Some(project), None, Some(thread_id)) => self
                    .thread_home(thread_id)
                    .map(|home| build_thread_uri(project, home)),
                (Some(project), None, None) => Some(build_project_uri(project)),
                (None, _, _) => None,
            };
            channel.into_iter().collect()
        } else {
            document
                .recipient_jobs
                .iter()
                .filter_map(|job_id| self.job_address(job_id))
                .collect()
        };
        if recipients.is_empty() {
            format!("from {sender}")
        } else {
            format!("from {sender} to {}", recipients.join(", "))
        }
    }

    /// A job's home address: its thread's, or its issue node's, with a task's
    /// segment after its parent's.
    fn job_address(&self, job_id: &str) -> Option<String> {
        let nav = self.jobs.get(job_id)?;
        let home = match &nav.thread_id {
            Some(thread_id) => {
                let (home, project_id) = self.threads.get(thread_id)?;
                build_thread_uri(self.project_keys.get(project_id)?, home)
            }
            None => {
                let (number, project_id) = self.issues.get(nav.issue_id.as_ref()?)?;
                build_node_uri(
                    self.project_keys.get(project_id)?,
                    *number as i32,
                    nav.exec_seq? as i32,
                    nav.node_segment.as_ref()?,
                )
            }
        };
        Some(match &nav.task_segment {
            Some(task) => format!("{home}/task/{task}"),
            None => home,
        })
    }

    /// The party rows of a document: each party thread under the document's
    /// project, each party issue under its own.
    fn parties(&self, document: &SearchDocument) -> Vec<MetaParty> {
        let threads = document.party_threads.iter().map(|thread_id| MetaParty {
            thread_id: Some(thread_id.clone()),
            issue: None,
            project_id: document.project_id.clone(),
        });
        let issues = document.party_issues.iter().filter_map(|issue_id| {
            let (number, project_id) = self.issues.get(issue_id)?;
            Some(MetaParty {
                thread_id: None,
                issue: Some(*number),
                project_id: project_id.clone(),
            })
        });
        threads.chain(issues).collect()
    }

    /// The event's `turns.sequence` when it is addressable: the turn exists
    /// and sits in its job's primary session.
    fn addressable_turn(&self, document: &SearchDocument, nav: Option<&JobNav>) -> Option<i64> {
        if document.content_type != SearchContentType::Event {
            return None;
        }
        let (turn_session, sequence) = self.turns.get(document.turn_id.as_ref()?)?;
        let session = turn_session.as_ref().or(document.session_id.as_ref());
        (nav?.primary_session_id.as_ref() == session).then_some(*sequence)
    }
}

/// A node's (or its task's) artifact or chat URI. A thread is addressed by
/// name at the zero coordinate, which the builders recognize.
fn node_uri(
    content_type: &SearchContentType,
    project: &str,
    number: i32,
    node: &str,
    exec: i32,
    nav: &JobNav,
    turn: Option<i32>,
) -> String {
    match (content_type, nav.task_segment.as_deref(), turn) {
        (SearchContentType::Artifact, Some(task), _) => {
            build_task_artifact_uri(project, number, exec, node, task)
        }
        (SearchContentType::Artifact, None, _) => {
            build_node_artifact_uri(project, number, exec, node)
        }
        (_, Some(task), Some(turn)) => {
            build_task_chat_turn_uri(project, number, exec, node, task, turn)
        }
        (_, Some(task), None) => build_task_chat_uri(project, number, exec, node, task),
        (_, None, Some(turn)) => build_node_chat_turn_uri(project, number, exec, node, turn),
        (_, None, None) => build_node_chat_uri(project, number, exec, node),
    }
}

/// `uri` after `prefix`. A builder that stops rendering under its prefix is a
/// bug, so the document is left without a row (and logged) rather than
/// recorded with a tail that would render a wrong address.
fn strip(uri: &str, prefix: &str) -> Option<String> {
    match uri.strip_prefix(prefix) {
        Some(tail) => Some(tail.to_string()),
        None => {
            log::warn!("search: {uri} does not start with {prefix}; no metadata row");
            None
        }
    }
}

fn job_nav_sql(placeholders: &str) -> String {
    format!(
        "SELECT job.id,
                COALESCE(parent.uri_segment, job.uri_segment),
                CASE WHEN job.parent_job_id IS NULL THEN NULL ELSE job.uri_segment END,
                COALESCE(exec.seq, parent_exec.seq),
                (SELECT run.session_id
                   FROM runs run
                  WHERE run.job_id = job.id
                  ORDER BY run.created_at ASC
                  LIMIT 1),
                COALESCE(job.thread_id, parent.thread_id),
                COALESCE(job.issue_id, parent.issue_id)
           FROM jobs job
           LEFT JOIN jobs parent ON parent.id = job.parent_job_id
           LEFT JOIN executions exec ON exec.id = job.execution_id
           LEFT JOIN executions parent_exec ON parent_exec.id = parent.execution_id
          WHERE job.id IN ({placeholders})"
    )
}

fn job_nav_row(row: &turso::Row) -> DbResult<(String, JobNav)> {
    Ok((
        row.text(0)?,
        JobNav {
            node_segment: row.opt_text(1)?,
            task_segment: row.opt_text(2)?,
            exec_seq: row.opt_i64(3)?,
            primary_session_id: row.opt_text(4)?,
            thread_id: row.opt_text(5)?,
            issue_id: row.opt_text(6)?,
        },
    ))
}

/// One lookup table for a set of ids, [`LOOKUP_CHUNK`] ids per statement. An
/// id with no row is absent from the map.
async fn by_ids<T, F>(
    db: &LocalDb,
    ids: BTreeSet<String>,
    build_sql: impl Fn(&str) -> String,
    map: F,
) -> DbResult<HashMap<String, T>>
where
    F: Fn(&turso::Row) -> DbResult<(String, T)> + Send + Clone + 'static,
    T: Send + 'static,
{
    let ids: Vec<String> = ids.into_iter().collect();
    let mut out = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(LOOKUP_CHUNK) {
        let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
        out.extend(
            db.query_all(build_sql(&placeholders(chunk.len())), params, map.clone())
                .await?,
        );
    }
    Ok(out)
}
