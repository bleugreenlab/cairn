use std::collections::{BTreeSet, HashMap};

use turso::Value;

use super::search_document::source_key;
use crate::models::SearchContentType;
use crate::storage::{fold_if_due, DbResult, FoldTally, LocalDb, Migration, RowExt};

pub const SEARCH_SCHEMA_VERSION: &str = "2";
pub(super) const PREDECESSOR_SCHEMA_VERSION: &str = "1";

pub(super) const REBUILDING: &str = "rebuilding";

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
    Migration::new(
        "0005",
        "search_drop_recipes",
        include_str!("../../../../../search_migrations/0005_search_drop_recipes.sql"),
    ),
];

pub(super) fn migrations(include_authored_index: bool) -> &'static [Migration] {
    if include_authored_index {
        SEARCH_MIGRATIONS
    } else {
        &SEARCH_MIGRATIONS[..3]
    }
}

// WHY: turso holds a transaction's row versions in memory, so a rebuild writes its rows
// in bounded transactions.
const REBUILD_CHUNK: usize = 10_000;

// WHY: opening replays the unfolded log into memory (about 5 bytes resident per log
// byte), so this file folds at 8 MiB; docs/search.md has the measurements.
pub(super) const FOLD_AT_LOG_BYTES: u64 = 8 * 1024 * 1024;

pub(super) async fn fold_if_past_threshold(db: &LocalDb) {
    fold_if_due(
        db,
        FOLD_AT_LOG_BYTES,
        &mut FoldTally::default(),
        "search metadata",
    )
    .await;
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchDocumentMeta {
    pub key: String,
    pub kind: String,
    pub project_id: String,
    pub issue: Option<i64>,
    pub thread_id: Option<String>,
    pub job_id: Option<String>,
    pub node: Option<String>,
    pub turn: Option<i64>,
    pub role: String,
    pub title: String,
    pub uri_base: String,
    pub uri_tail: String,
    pub authored_uri_tail: Option<String>,
    pub created_at: i64,
    pub parties: Vec<MetaParty>,
}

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

#[derive(Debug, Clone)]
pub(super) enum MetaChange {
    Upsert(Box<SearchDocumentMeta>),
    Delete(String),
    DeleteJobEvents(String),
    Retag {
        key: String,
        thread_id: Option<String>,
    },
}

const UPSERT_SQL: &str = "INSERT OR REPLACE INTO search_documents (key, kind, project_id, issue, thread_id, job_id, node, turn, role, title, uri_base, uri_tail, created_at, authored_uri_tail) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)";

const DELETE_PARTIES_SQL: &str = "DELETE FROM search_document_parties WHERE key = ?1";

const INSERT_PARTY_SQL: &str = "INSERT INTO search_document_parties (key, thread_id, issue, project_id) VALUES (?1, ?2, ?3, ?4)";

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

pub(super) async fn recorded_project(db: &LocalDb, key: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT project_id FROM search_documents WHERE key = ?1",
        (key.to_string(),),
        |row| row.text(0),
    )
    .await
}

pub(super) async fn recorded_job_project(db: &LocalDb, job_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT project_id FROM search_documents WHERE job_id = ?1 AND kind = 'chat_turn' LIMIT 1",
        (job_id.to_string(),),
        |row| row.text(0),
    )
    .await
}

#[derive(Debug, Clone)]
pub(super) struct StoredTurn {
    pub(super) key: String,
    turn: Option<i64>,
    uri_tail: String,
}

impl StoredTurn {
    pub(super) fn renumbered(self, number: i64) -> Option<Self> {
        if self.turn == Some(number) {
            return None;
        }
        let chat = match self.turn {
            Some(turn) => self.uri_tail.strip_suffix(&format!("/turn/{turn}"))?,
            None => &self.uri_tail,
        };
        let uri_tail = chat
            .ends_with("/chat")
            .then(|| format!("{chat}/turn/{number}"))?;
        Some(Self {
            key: self.key,
            turn: Some(number),
            uri_tail,
        })
    }
}

pub(super) async fn stored_turns(db: &LocalDb, job_id: &str) -> DbResult<Vec<StoredTurn>> {
    db.query_all(
        "SELECT key, turn, uri_tail FROM search_documents
          WHERE job_id = ?1 AND kind = 'chat_turn'",
        (job_id.to_string(),),
        |row| {
            Ok(StoredTurn {
                key: row.text(0)?,
                turn: row.opt_i64(1)?,
                uri_tail: row.text(2)?,
            })
        },
    )
    .await
}

pub(super) async fn renumber_turns(db: &LocalDb, turns: Vec<StoredTurn>) -> DbResult<()> {
    for chunk in turns.chunks(REBUILD_CHUNK) {
        let chunk = chunk.to_vec();
        db.write(move |conn| {
            let chunk = chunk.clone();
            Box::pin(async move {
                for turn in chunk {
                    conn.execute(
                        "UPDATE search_documents
                            SET turn = ?2, uri_tail = ?3, authored_uri_tail = NULL
                          WHERE key = ?1",
                        turso::params![turn.key, turn.turn, turn.uri_tail],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await?;
        fold_if_past_threshold(db).await;
    }
    Ok(())
}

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
    fold_if_due(db, 0, &mut FoldTally::default(), "search metadata").await;
    Ok(())
}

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

pub(super) async fn external_keys(
    db: &LocalDb,
    content_types: &[SearchContentType],
    scope: &str,
) -> DbResult<Vec<String>> {
    let mut keys = Vec::new();
    for content_type in content_types {
        // WHY: `;` is the byte after `:`, so the range covers exactly the `{scope}:` prefix.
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

pub(super) fn placeholders(count: usize) -> String {
    (1..=count)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ")
}
