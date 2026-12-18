use std::collections::HashMap;

use crate::embeddings::VectorKey;
use crate::tenets::TenetView;
use cairn_core_base::storage::{DbResult, LocalDb};

pub fn tenet_embed_text(view: &TenetView) -> String {
    view.row.statement.clone()
}

pub fn project_tenet_prefix(project_key: &str) -> String {
    format!("{}/", cairn_uri::build_project_tenets_uri(project_key))
}

fn never_reworded(view: &TenetView) -> bool {
    view.revisions
        .iter()
        .filter(|revision| revision.state.was_in_force())
        .all(|revision| revision.statement == view.row.statement)
}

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
