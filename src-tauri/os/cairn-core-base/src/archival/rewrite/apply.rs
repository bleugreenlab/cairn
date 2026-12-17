use super::*;

// WHY: Turso rarely suspends inside a statement, so one chunk holds the
// write lock and its runtime worker for its full length.
const UPDATE_CHUNK: usize = 100;

// WHY: Order is load-bearing: content puts, then the `execution_history`
// row, then event rows. Reordering lets a gitcoord row reference an absent pack.
pub(super) async fn apply(
    db: &LocalDb,
    store: &dyn ContentStore,
    updates: Vec<EventUpdate>,
    history: Option<ExecHistory>,
    blobs: Vec<SegmentBlob>,
) -> Result<(), String> {
    // WHY: Store the uncompressed bytes: a get verifies the object by
    // hashing it against its key.
    for (hash, content) in &blobs {
        let original = decompress(CODEC_ZSTD_V1, content)
            .map_err(|e| format!("decompressing archival blob {hash} for offload: {e}"))?;
        store
            .put(hash, &original)
            .await
            .map_err(|e| format!("offloading archival blob {hash}: {e}"))?;
    }

    if let Some(history) = history {
        let pack_hash = match history.pack.as_ref() {
            Some((pack, idx)) => {
                let validated = cairn_codec::transfer::validate_pack_bytes(pack.clone())
                    .map_err(|e| format!("validating execution pack before publication: {e}"))?;
                if validated.index != *idx {
                    return Err("execution pack index disagrees with independent validation".into());
                }
                store
                    .put(&validated.content_hash, &validated.framed)
                    .await
                    .map_err(|e| format!("offloading execution pack: {e}"))?;
                Some(validated.content_hash.clone())
            }
            None => None,
        };
        db.write(move |conn| {
            let history = history.clone();
            let pack_hash = pack_hash.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO execution_history
                     (execution_id, base_sha, tip_sha, pack, pack_idx, pack_hash, repository_id,
                      landing_job_id, landing_target, landing_source_tip, archived_at)
                     VALUES (?1, ?2, ?3, NULL, NULL, ?4, ?5, ?6, ?7, ?8, unixepoch())",
                    (
                        history.execution_id.as_str(),
                        history.base_sha.as_str(),
                        history.tip_sha.as_str(),
                        pack_hash.as_deref(),
                        history.repository_id.as_str(),
                        history.landing_job_id.as_deref(),
                        history.landing_target.as_deref(),
                        history.landing_source_tip.as_deref(),
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| format!("archival history transaction failed: {e}"))?;
    }
    write_event_updates(db, updates).await
}

async fn write_event_updates(db: &LocalDb, updates: Vec<EventUpdate>) -> Result<(), String> {
    for chunk in updates.chunks(UPDATE_CHUNK) {
        let chunk = chunk.to_vec();
        db.write(move |conn| {
            let chunk = chunk.clone();
            Box::pin(async move {
                for EventUpdate { id, shape } in &chunk {
                    let cols = shape.encode();
                    let blob_value = match &cols.data_blob {
                        Some(blob) => cairn_db::turso::Value::Blob(blob.clone()),
                        None => cairn_db::turso::Value::Null,
                    };
                    let rewritten = conn
                        .execute(
                            "UPDATE events SET storage_mode = ?1, content_commit = ?2,
                             content_render_sha = ?3, data = ?4, data_blob = ?5, codec = ?6,
                             content_change_id = NULL
                         WHERE id = ?7 AND (storage_mode IS NULL OR storage_mode = 'full')",
                            (
                                cols.storage_mode.as_deref(),
                                cols.content_commit.as_deref(),
                                cols.content_render_sha.as_deref(),
                                cols.data.as_str(),
                                blob_value,
                                cols.codec.as_deref(),
                                id.as_str(),
                            ),
                        )
                        .await?;
                    // WHY: Skyline bars read `data`, so a rewrite resets the session's
                    // cached skyline.
                    if rewritten > 0 {
                        let mut rows = conn
                            .query(
                                "SELECT session_id FROM events WHERE id = ?1",
                                (id.as_str(),),
                            )
                            .await?;
                        let session = match rows.next().await? {
                            Some(row) => row.opt_text(0)?,
                            None => None,
                        };
                        drop(rows);
                        if let Some(session) = session.as_deref() {
                            cairn_db::storage::skyline_watermarks::record_event_change(
                                conn, session, 0, true,
                            )
                            .await?;
                        }
                    }
                }
                Ok(())
            })
        })
        .await
        .map_err(|e| format!("archival event transaction failed: {e}"))?;
        tokio::task::yield_now().await;
    }
    Ok(())
}
