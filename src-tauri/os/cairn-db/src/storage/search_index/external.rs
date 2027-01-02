use std::collections::HashSet;

use super::outbox::{Action, SearchOutboxEntry, SearchOutboxOp};
use super::search_document::{source_key, SearchDocument};
use super::{documents, SearchIndex};
use crate::models::SearchContentType;
use crate::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq)]
pub struct ExternalDoc {
    pub content_type: SearchContentType,
    pub key: String,
    pub title: String,
    pub body: String,
    pub created_at: i64,
}

#[async_trait::async_trait]
pub trait ExternalSource: Send + Sync {
    fn source_table(&self) -> &'static str;
    fn content_types(&self) -> &'static [SearchContentType];
    async fn scopes(&self, db: &LocalDb) -> DbResult<Vec<String>>;
    async fn documents(
        &self,
        db: &LocalDb,
        scope: &str,
        keys: Option<&[String]>,
    ) -> DbResult<Vec<ExternalDoc>>;
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalEntry {
    pub source_table: &'static str,
    pub content_type: SearchContentType,
    pub source_id: String,
    pub op: ExternalOp,
}

pub async fn queue_external(db: &LocalDb, entries: Vec<ExternalEntry>) -> DbResult<()> {
    if entries.is_empty() {
        return Ok(());
    }
    write_external(db, entries, None).await.map(|_| ())
}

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
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
        operator_authored: None,
        authored_event: None,
    }
}

impl SearchIndex {
    pub(super) async fn forget_unloaded_sources(&self, db: &LocalDb) -> DbResult<()> {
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

    pub(super) async fn load_external_documents(&self, db: &LocalDb) -> Vec<SearchDocument> {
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
}

pub(super) async fn external_actions(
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
