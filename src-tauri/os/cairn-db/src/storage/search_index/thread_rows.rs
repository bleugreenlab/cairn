use std::collections::HashSet;

use super::outbox::{Action, SearchOutboxEntry, SearchOutboxOp};
use super::record_sources::RebuildVisit;
use super::search_document::{epoch_seconds, source_key, SearchDocument};
use super::{documents, SearchIndex};
use crate::models::SearchContentType;
use crate::storage::{DbResult, LocalDb, RowExt};

pub const THREAD_ROWS_OUTBOX_TABLE: &str = "thread_rows";

#[derive(Debug, Clone, PartialEq)]
pub struct ThreadRowDoc {
    pub table: String,
    pub pk: String,
    pub body: String,
    pub created_at: Option<i64>,
}

#[async_trait::async_trait]
pub trait ThreadRowSource: Send + Sync {
    async fn rows(
        &self,
        thread_id: &str,
        table: &str,
        pks: Option<&[String]>,
    ) -> DbResult<Vec<ThreadRowDoc>>;
    async fn tables(&self, thread_id: &str) -> DbResult<Vec<String>>;
}

impl SearchIndex {
    pub(super) async fn load_thread_row_documents(
        &self,
        db: &LocalDb,
    ) -> DbResult<Vec<SearchDocument>> {
        let mut documents = Vec::new();
        self.visit_thread_row_documents(db, |batch| {
            documents.extend(batch);
            Box::pin(async { Ok(()) })
        })
        .await?;
        Ok(documents)
    }

    pub(super) async fn visit_thread_row_documents<'a>(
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

    pub(super) async fn thread_row_actions(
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
}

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
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
    }
}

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
