//! Tenet vectors: what a tenet embeds as, and loading the vectors a project's
//! tenets and a thread's work already have.
//!
//! Vectors live in the private database's `resource_embeddings`, keyed by
//! canonical URI, like every other corpus vector; each machine holds its own
//! copy. A vector is stored with the hash of the text it embeds, and a reader
//! uses it only for a tenet whose text has that hash ([`tenet_vectors_for`]).
//! An approved tenet's statement changes only when the operator approves a
//! rewording, and that answer deletes the stored vector; the hash is what
//! keeps an embedding of the old wording that finishes afterwards from
//! standing in for the new one, and keeps a historical replay, which judges
//! the wording in force then, from reading or writing the live vector. A row
//! with no hash predates hashed tenet vectors and embeds the wording the
//! tenet had then. Each machine holds its own vectors while a rewording
//! reaches every machine, so an approval deletes only the answering machine's
//! copy: a hashless row counts only for a tenet whose statement never changed
//! ([`never_reworded`]), and is re-embedded for any other. A rationale amendment
//! changes nothing a tenet embeds. A superseded tenet drops out through its
//! status. A vector is only ever compared with one from the same model at the
//! same width.

use std::collections::HashMap;

use crate::embeddings::VectorKey;
use crate::tenets::TenetView;
use cairn_core_base::storage::{DbResult, LocalDb};

/// What a tenet embeds as: its statement.
pub fn tenet_embed_text(view: &TenetView) -> String {
    view.row.statement.clone()
}

/// The URI prefix every tenet of a project shares.
pub fn project_tenet_prefix(project_key: &str) -> String {
    format!("{}/", cairn_uri::build_project_tenets_uri(project_key))
}

/// Whether every revision of `view` that was in force carried the statement
/// the view reads, so a vector of unknown wording can only be of that one.
fn never_reworded(view: &TenetView) -> bool {
    view.revisions
        .iter()
        .filter(|revision| revision.state.was_in_force())
        .all(|revision| revision.statement == view.row.statement)
}

/// The stored vectors of `views` in `key`'s space, by tenet URI, each only
/// when it embeds the view's text as the view reads it. The URI prefix is
/// compared exactly, not as a LIKE pattern, so a `_` in a project key matches
/// only itself. Every reader of tenet vectors goes through here.
pub async fn tenet_vectors_for(
    vectors: &LocalDb,
    project_key: &str,
    key: &VectorKey,
    views: &[TenetView],
) -> DbResult<HashMap<String, Vec<f32>>> {
    use cairn_core_base::storage::RowExt;
    let rows = vectors
        .query_all(
            "SELECT uri, embedding, text_hash FROM resource_embeddings
              WHERE substr(uri, 1, length(?1)) = ?1 AND model = ?2 AND dims > 0
                AND (?3 IS NULL OR dims = ?3)",
            cairn_db::turso::params![
                project_tenet_prefix(project_key),
                key.model.clone(),
                key.dims.map(i64::from)
            ],
            |row| Ok((row.text(0)?, row.blob(1)?, row.opt_text(2)?)),
        )
        .await?;
    let mut stored: HashMap<String, (Vec<u8>, Option<String>)> = rows
        .into_iter()
        .map(|(uri, bytes, hash)| (uri, (bytes, hash)))
        .collect();
    Ok(views
        .iter()
        .filter_map(|view| {
            let (bytes, hash) = stored.remove(&view.uri)?;
            let fresh = match hash {
                Some(hash) => {
                    hash == crate::embeddings::queries::resource_text_hash(&tenet_embed_text(view))
                }
                None => never_reworded(view),
            };
            fresh.then(|| {
                (
                    view.uri.clone(),
                    crate::embeddings::vector::from_bytes(&bytes),
                )
            })
        })
        .collect())
}

/// One resource's stored vector, and the space it was made in.
pub async fn resource_vector(
    vectors: &LocalDb,
    uri: &str,
) -> DbResult<Option<(VectorKey, Vec<f32>)>> {
    Ok(
        crate::embeddings::queries::get_resource_embedding_async(vectors, uri)
            .await?
            .filter(|record| record.dims > 0)
            .map(|record| {
                (
                    VectorKey {
                        model: record.model,
                        dims: Some(record.dims as u32),
                    },
                    crate::embeddings::vector::from_bytes(&record.embedding),
                )
            }),
    )
}

pub fn vector_db(db: &LocalDb) -> &LocalDb {
    db
}
