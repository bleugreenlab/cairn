use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tantivy::query::TermQuery;
use tantivy::schema::{IndexRecordOption, TantivyDocument};
use tantivy::{Index, IndexWriter, ReloadPolicy, Term};

use super::documents::{DocumentAddress, SearchDocumentMeta, SEARCH_SCHEMA_VERSION};
use super::external::ExternalSource;
use super::schema::{search_fields, search_schema, SearchFields};
use super::thread_rows::ThreadRowSource;
use super::{documents, SearchIndex};
use crate::storage::{DbError, DbResult, LocalDb, MigrationRunner};

const INDEX_WRITER_MEMORY_BUDGET: usize = 50_000_000;

// WHY: tantivy's merge thread can hold .tantivy-writer.lock briefly after the writer
// drops, so opening a writer on the same directory retries LockBusy.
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

// WHY: a hit whose kind no longer decodes fails the whole search, so these rows must be gone
// before the index serves its first query.
fn purge_recipe_documents(index: &Index, fields: &SearchFields) -> DbResult<()> {
    let retired = Term::from_field_text(fields.content_type, "recipe");
    let found = index.reader()?.searcher().search(
        &TermQuery::new(retired.clone(), IndexRecordOption::Basic),
        &tantivy::collector::Count,
    )?;
    if found == 0 {
        return Ok(());
    }
    let mut writer = open_writer_with_retry(index)?;
    writer.delete_term(retired);
    writer.commit()?;
    log::info!("search: removed {found} documents of retired recipes");
    Ok(())
}

impl SearchIndex {
    pub fn open_or_create(path: impl AsRef<Path>) -> DbResult<Self> {
        Self::open(path.as_ref(), false)
    }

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
        if existed {
            purge_recipe_documents(&index, &fields)?;
        }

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

    pub(super) fn metadata_version(&self) -> &'static str {
        if self.needs_schema_upgrade() {
            documents::PREDECESSOR_SCHEMA_VERSION
        } else {
            SEARCH_SCHEMA_VERSION
        }
    }

    pub fn needs_rebuild(&self) -> bool {
        self.needs_rebuild.load(Ordering::SeqCst)
    }

    pub(super) fn with_writer<R>(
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

    pub fn set_thread_row_source(&self, source: Arc<dyn ThreadRowSource>) {
        let _ = self.thread_rows.set(source);
    }

    pub fn add_external_source(&self, source: Arc<dyn ExternalSource>) {
        let mut sources = self
            .external
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sources.retain(|known| known.source_table() != source.source_table());
        sources.push(source);
    }

    pub(super) fn external_sources(&self) -> Vec<Arc<dyn ExternalSource>> {
        self.external
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(super) fn external_source(&self, source_table: &str) -> Option<Arc<dyn ExternalSource>> {
        self.external_sources()
            .into_iter()
            .find(|source| source.source_table() == source_table)
    }

    pub fn inherit_sources(&self, other: &SearchIndex) {
        if let Some(thread_rows) = other.thread_rows.get() {
            self.set_thread_row_source(thread_rows.clone());
        }
        for source in other.external_sources() {
            self.add_external_source(source);
        }
    }

    pub async fn prepare(&self) -> DbResult<()> {
        let db = self.metadata_db().await?;
        if documents::schema_version(&db).await?.as_deref() != Some(self.metadata_version()) {
            self.needs_rebuild.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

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

    pub async fn document_metadata(
        &self,
        keys: &[String],
    ) -> DbResult<HashMap<String, SearchDocumentMeta>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        documents::rows_by_key(&*self.metadata_db().await?, keys).await
    }

    pub async fn newest_artifact_versions(
        &self,
        artifacts: &[DocumentAddress],
    ) -> DbResult<HashMap<DocumentAddress, i64>> {
        if artifacts.is_empty() {
            return Ok(HashMap::new());
        }
        documents::newest_artifact_versions(&*self.metadata_db().await?, artifacts).await
    }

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
}
