use std::sync::Arc;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt, SearchIndex};

pub mod db_tables;
pub mod files;
pub mod help;
pub mod library;
#[cfg(test)]
mod measure;

pub(crate) async fn start(orch: &cairn_core::internal::orchestrator::Orchestrator) {
    orch.db
        .search_index()
        .add_external_source(Arc::new(library::LibraryDefinitions::new(
            orch.config_dir.clone(),
        )));
    files::start(orch).await;
    library::spawn_sweep(orch);
}

pub fn register(index: &SearchIndex) {
    index.add_external_source(Arc::new(help::HelpPages));
    index.add_external_source(Arc::new(db_tables::DbTables));
}

pub async fn sweep(db: &LocalDb) -> DbResult<()> {
    let help = help::sweep(db).await;
    db_tables::sweep(db).await?;
    help
}

#[doc(hidden)]
pub async fn cursor(db: &LocalDb, source: &str, scope: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT stamp FROM search_source_cursors WHERE source = ?1 AND project_id = ?2",
        (source.to_string(), scope.to_string()),
        |row| row.text(0),
    )
    .await
}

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
