pub mod backfill;
mod dated;
mod documents;
mod event_documents;
mod external;
mod group;
mod hits;
mod locator;
mod open;
mod outbox;
mod query;
mod query_text;
mod rank;
mod rebuild;
mod record_sources;
mod renumber;
mod schema;
mod search_document;
mod snippet;
mod terms;
mod thread_owners;
mod thread_rows;

#[cfg(test)]
mod coverage_tests;
#[cfg(test)]
mod phrase_tests;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};

use tantivy::schema::TantivyDocument;
use tantivy::{Index, IndexReader, IndexWriter};

use crate::storage::LocalDb;
use group::OutsideTotals;
use rebuild::SearchUpgradeChanges;
use schema::SearchFields;

pub use documents::{
    DocumentAddress, SearchDocumentMeta, SEARCH_MIGRATIONS, SEARCH_SCHEMA_VERSION,
};
pub use external::{
    queue_external, queue_external_at, ExternalDoc, ExternalEntry, ExternalOp, ExternalSource,
};
pub use group::Group;
pub use hits::{SearchIndexHit, SearchKeyHits, StoredBody};
pub use outbox::{search_work_due, JOB_EVENTS_OUTBOX_TABLE};
pub use query_text::{quotes_phrase, without_quotes};
pub use search_document::{epoch_seconds, source_key, FutureTimestamp};
pub use terms::{QueryPhrase, QueryTerm, QueryTerms, QuotedPhrase};
pub use thread_rows::{ThreadRowDoc, ThreadRowSource, THREAD_ROWS_OUTBOX_TABLE};

pub struct SearchIndex {
    index: Index,
    reader: IndexReader,
    writer: Mutex<Option<IndexWriter<TantivyDocument>>>,
    // WHY: source reads are serialized through commit and acknowledgement, so a stale
    // snapshot cannot overwrite a newer, already-acknowledged outbox drain.
    operation_gate: tokio::sync::Mutex<()>,
    upgrade_changes: Mutex<Option<SearchUpgradeChanges>>,
    fields: SearchFields,
    needs_rebuild: AtomicBool,
    metadata_path: PathBuf,
    metadata: tokio::sync::OnceCell<Arc<LocalDb>>,
    thread_rows: OnceLock<Arc<dyn ThreadRowSource>>,
    external: std::sync::RwLock<Vec<Arc<dyn ExternalSource>>>,
    outside_totals: Mutex<Option<OutsideTotals>>,
}
