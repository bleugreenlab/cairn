use std::sync::atomic::Ordering;
use std::sync::Arc;

use tantivy::Term;

#[cfg(any(test, feature = "test-utils"))]
use super::documents::SearchDocumentMeta;
use super::event_documents::{load_event_documents, visit_event_documents};
use super::locator::Locator;
use super::outbox::{mark_applied, SearchOutboxEntry, DRAIN_BATCH};
use super::record_sources::{load_rebuild_snapshot, visit_rebuild_sources};
use super::search_document::{admit_time, source_key, SearchDocument};
use super::thread_owners::ThreadOwners;
use super::{backfill, documents, SearchIndex};
#[cfg(any(test, feature = "test-utils"))]
use crate::models::SearchContentType;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

struct RebuildPart {
    documents: Vec<SearchDocument>,
    locator: Locator,
    pending_outbox_ids: Vec<String>,
}

#[derive(Default)]
pub struct SearchUpgradeChanges {
    pub(super) entries: Vec<SearchOutboxEntry>,
    pub(super) overflow: bool,
}

impl SearchIndex {
    pub async fn rebuild(&self, db: &LocalDb) -> DbResult<usize> {
        let metadata = self.metadata_db().await?;
        let _operation = self.operation_gate.lock().await;
        let part = self.rebuild_part(db, true).await?;
        let (indexed_count, mut pending) = self.write_rebuild(&metadata, vec![part]).await?;
        mark_applied(db, &pending.pop().unwrap_or_default()).await?;
        backfill::complete_all(db).await?;
        self.forget_unloaded_sources(db).await?;
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(indexed_count)
    }

    #[cfg(feature = "test-utils")]
    pub async fn rebuild_hot_history_for_test(
        &self,
        db: &LocalDb,
        excluded: &[SearchContentType],
    ) -> DbResult<()> {
        let metadata = self.metadata_db().await?;
        let _operation = self.operation_gate.lock().await;
        let mut part = self.rebuild_part(db, false).await?;
        part.documents
            .retain(|doc| !excluded.contains(&doc.content_type));
        self.write_rebuild(&metadata, vec![part]).await?;
        Ok(())
    }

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
        visit_event_documents(db, true, |batch, packed| {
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
                    // WHY: eviction can publish a pack after a hot page was read, so the packed
                    // projection wins for that key.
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

    pub async fn start_upgrade_capture(&self) {
        let _operation = self.operation_gate.lock().await;
        *self.upgrade_changes.lock().unwrap() = Some(SearchUpgradeChanges::default());
    }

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

    pub async fn rebuild_many(&self, dbs: &[std::sync::Arc<LocalDb>]) -> DbResult<usize> {
        let metadata = self.metadata_db().await?;
        let _operation = self.operation_gate.lock().await;
        let mut parts = Vec::with_capacity(dbs.len());
        for db in dbs {
            parts.push(self.rebuild_part(db, true).await?);
        }
        let (indexed_count, pending) = self.write_rebuild(&metadata, parts).await?;
        for (db, outbox_ids) in dbs.iter().zip(pending) {
            mark_applied(db, &outbox_ids).await?;
            backfill::complete_all(db).await?;
            self.forget_unloaded_sources(db).await?;
        }
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(indexed_count)
    }

    async fn rebuild_part(&self, db: &LocalDb, include_packed: bool) -> DbResult<RebuildPart> {
        let mut snapshot = load_rebuild_snapshot(db).await?;
        snapshot
            .documents
            .extend(load_event_documents(db, include_packed).await?);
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
}

#[cfg(any(test, feature = "test-utils"))]
impl SearchIndex {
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
