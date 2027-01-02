use std::collections::{HashMap, HashSet};

use tantivy::collector::{DocSetCollector, TopDocs};
use tantivy::query::Query;
use tantivy::schema::TantivyDocument;
use tantivy::Term;

use super::documents::MetaChange;
use super::event_documents::{load_carrier_document, load_event_document};
use super::external::external_actions;
use super::locator::Locator;
use super::record_sources::{row_to_search_document, source_query};
use super::search_document::{admit_time, doc_text, source_key, SearchDocument};
use super::thread_owners::{issue_project, issue_subtree_threads, ThreadOwners};
use super::thread_rows::THREAD_ROWS_OUTBOX_TABLE;
use super::{documents, renumber, SearchIndex};
use crate::models::SearchContentType;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

pub(super) const DRAIN_BATCH: usize = 2000;

const UPGRADE_CAPTURE_LIMIT: usize = 250_000;

pub(super) enum Action {
    Upsert(Box<SearchDocument>),
    Delete(String),
    DeleteJobEvents(String),
}

#[derive(Debug, Clone)]
pub(super) struct SearchOutboxEntry {
    pub(super) id: String,
    pub(super) source_table: String,
    pub(super) source_id: String,
    pub(super) content_type: SearchContentType,
    pub(super) op: SearchOutboxOp,
}

impl SearchOutboxEntry {
    fn deletes_job_events(&self) -> bool {
        self.op == SearchOutboxOp::Delete
            && self.source_table == JOB_EVENTS_OUTBOX_TABLE
            && self.content_type == SearchContentType::Event
    }

    fn renumbers_job_turns(&self) -> bool {
        self.source_table == JOB_TURNS_OUTBOX_TABLE
    }

    fn retags_issue_thread(&self) -> bool {
        self.source_table == ISSUE_THREAD_OUTBOX_TABLE
    }
}

pub const JOB_EVENTS_OUTBOX_TABLE: &str = "jobs";

// WHY: a drain keeps only the last entry per source table and id, so sharing "jobs" would
// let a renumber drop a pending delete of the same job's events.
pub(super) const JOB_TURNS_OUTBOX_TABLE: &str = "job_turns";

// WHY: only a deferred renumber is dated ahead; triggers stamp other sources' entries in
// seconds or milliseconds, so their times cannot be compared with the clock.
const DUE_ENTRIES: &str =
    "status = 'pending' AND NOT (source_table = 'job_turns' AND created_at > unixepoch())";

pub async fn search_work_due(db: &LocalDb) -> DbResult<bool> {
    let due = db
        .query_opt_i64(
            format!("SELECT 1 FROM search_outbox WHERE {DUE_ENTRIES} LIMIT 1"),
            (),
        )
        .await?;
    Ok(due.is_some())
}

pub const ISSUE_THREAD_OUTBOX_TABLE: &str = "issue_thread";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HotEvent {
    Missing,
    Stub,
    Inline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SearchOutboxOp {
    Upsert,
    Delete,
    Resync,
}

impl SearchIndex {
    pub async fn apply_pending(&self, db: &LocalDb) -> DbResult<usize> {
        self.apply_pending_scoped(db, None).await
    }

    pub async fn apply_pending_in_projects(
        &self,
        db: &LocalDb,
        project_ids: &[String],
    ) -> DbResult<usize> {
        self.apply_pending_scoped(db, Some(project_ids)).await
    }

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

    async fn apply_pending_locked(
        &self,
        db: &LocalDb,
        project_ids: Option<&[String]>,
    ) -> DbResult<usize> {
        let entries = self.pending_entries(db).await?;
        self.apply_entries(db, project_ids, entries, true).await
    }

    pub(super) async fn apply_entries(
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
        let mut unread: HashSet<String> = HashSet::new();
        let mut actions: Vec<Action> = Vec::new();
        let mut retagged_issues: Vec<String> = Vec::new();
        let mut renumbered_jobs: Vec<(&str, &str)> = Vec::new();
        for (entry, latest) in entries.iter().zip(latest) {
            if !latest || unregistered.contains(&entry.id) {
                continue;
            }
            if entry.retags_issue_thread() {
                let project = issue_project(db, &entry.source_id).await?;
                if project.is_some_and(|project| {
                    project_ids.is_none_or(|projects| projects.contains(&project))
                }) {
                    retagged_issues.push(entry.source_id.clone());
                }
                continue;
            }
            if entry.renumbers_job_turns() {
                renumbered_jobs.push((&entry.id, &entry.source_id));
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
                            continue;
                        }
                        Some(HotEvent::Stub) => {
                            match load_event_document(db, &entry.source_id, true).await? {
                                Some(document) => Some(document),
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
        for (entry_id, job_id) in renumbered_jobs {
            if let Some(projects) = project_ids {
                let project = documents::recorded_job_project(&metadata, job_id).await?;
                if project.is_none_or(|project| !projects.contains(&project)) {
                    continue;
                }
            }
            if !Box::pin(renumber::renumber_or_defer(db, &metadata, entry_id, job_id)).await? {
                unread.insert(entry_id.to_string());
            }
        }
        applied_ids.retain(|id| !unread.contains(id));
        if acknowledge {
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

    async fn pending_entries(&self, db: &LocalDb) -> DbResult<Vec<SearchOutboxEntry>> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT id, source_table, source_id, content_type, op
                             FROM search_outbox
                             WHERE {DUE_ENTRIES}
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
}

pub(super) async fn mark_applied(db: &LocalDb, ids: &[String]) -> DbResult<()> {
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
