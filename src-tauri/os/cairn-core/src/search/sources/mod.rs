//! The search index's sources outside the database.
//!
//! Each implements `cairn_db::storage::ExternalSource`, registered once on
//! the index by [`register`]. Freshness comes from [`sweep`], which the
//! background drain runs about once a minute: each source compares its
//! current change marker with the one recorded in `search_source_cursors`
//! and queues a resync of the scopes whose marker moved.

use std::sync::Arc;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt, SearchIndex};

pub mod files;
pub mod help;
pub mod library;
#[cfg(test)]
mod measure;

/// Register the sources that need the orchestrator (project files and
/// library definitions read through its configuration), then bring them
/// current: every project's files at its head, and a library sweep now and
/// about once a minute after. Runs once at startup, after the
/// default-advance catch-up.
pub(crate) async fn start(orch: &crate::orchestrator::Orchestrator) {
    orch.db
        .search_index()
        .add_external_source(Arc::new(library::LibraryDefinitions::new(
            orch.config_dir.clone(),
        )));
    files::start(orch).await;
    library::spawn_sweep(orch);
}

/// Register every external source on `index`.
pub fn register(index: &SearchIndex) {
    index.add_external_source(Arc::new(help::HelpPages));
}

/// Queue resyncs for every source whose marker moved since it was indexed.
pub async fn sweep(db: &LocalDb) -> DbResult<()> {
    help::sweep(db).await
}

/// The stamp `source` was last indexed at in `scope`.
pub(crate) async fn cursor(db: &LocalDb, source: &str, scope: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT stamp FROM search_source_cursors WHERE source = ?1 AND project_id = ?2",
        (source.to_string(), scope.to_string()),
        |row| row.text(0),
    )
    .await
}

/// Record that `source` is indexed at `stamp` in `scope`.
pub(crate) async fn set_cursor(
    db: &LocalDb,
    source: &str,
    scope: &str,
    stamp: &str,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO search_source_cursors(source, project_id, stamp, updated_at)
         VALUES (?1, ?2, ?3, unixepoch())
         ON CONFLICT(source, project_id) DO UPDATE SET stamp = excluded.stamp,
                                                       updated_at = excluded.updated_at",
        (source.to_string(), scope.to_string(), stamp.to_string()),
    )
    .await
    .map(|_| ())
}
