//! Database queries for the Cohere embedding storage model.
//!
//! Two stores:
//! - `resource_embeddings`: persisted corpus vectors (artifacts, issues, skills)
//!   keyed by canonical cairn:// URI. Queried in-engine for recall.
//! - `event_vibes`: persisted per-event vibe color. The event vector itself is
//!   transient — computed by the async worker, used to assign a color, discarded.

use std::collections::HashMap;

use crate::config::slugify_resource_segment;
use crate::storage::events::history::{HistoryReader, PackedVibe};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Row, Value};

#[derive(Debug, Clone)]
pub struct ResourceEmbeddingRecord {
    pub uri: String,
    pub embedding: Vec<u8>,
    pub model: String,
    pub dims: i32,
    pub created_at: i64,
    pub updated_at: i64,
    pub text_hash: Option<String>,
}

#[derive(Debug, Clone)]
pub struct EventVibeRecord {
    pub event_id: String,
    pub css_color: String,
    /// PHASE coordinate in [0,1] (0 = explore, 1 = ship).
    pub phase: f32,
    /// FRICTION coordinate in [0,1] (0 = smooth, 1 = post-error friction).
    pub friction: f32,
    pub model: String,
    pub created_at: i64,
    /// Row revision assigned from the local embedding-write index edge.
    /// This records surviving color writes, not removal history. Skyline cache
    /// invalidation uses the session-local mutation revisions and tombstones.
    pub revision: i64,
}

// ===== resource_embeddings =====

pub async fn upsert_resource_embedding_async(
    db: &LocalDb,
    uri: &str,
    embedding_bytes: &[u8],
    model: &str,
    dims: i32,
) -> DbResult<()> {
    upsert_resource_embedding(db, uri, embedding_bytes, model, dims, None).await
}

/// Persist a document vector and the hash of its full source text together.
/// Readers keep the previous row until this replacement succeeds.
pub async fn upsert_resource_embedding_for_text_async(
    db: &LocalDb,
    uri: &str,
    embedding_bytes: &[u8],
    model: &str,
    dims: i32,
    text: &str,
) -> DbResult<()> {
    upsert_resource_embedding(
        db,
        uri,
        embedding_bytes,
        model,
        dims,
        Some(resource_text_hash(text)),
    )
    .await
}

pub fn resource_text_hash(text: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

async fn upsert_resource_embedding(
    db: &LocalDb,
    uri: &str,
    embedding_bytes: &[u8],
    model: &str,
    dims: i32,
    text_hash: Option<String>,
) -> DbResult<()> {
    db.write(|conn| {
        let uri = uri.to_string();
        let embedding_bytes = embedding_bytes.to_vec();
        let model = model.to_string();
        let text_hash = text_hash.clone();
        Box::pin(async move {
            upsert_resource_embedding_conn(
                conn,
                &uri,
                &embedding_bytes,
                &model,
                dims,
                text_hash.as_deref(),
            )
            .await
        })
    })
    .await
}

/// Get persisted vibe records for an ordered session rotation lineage.
///
/// The caller supplies lineage ids from oldest to newest. Each parameterized
/// query is bounded to one session, and concatenating its event-ordered rows
/// preserves deterministic lineage event order without loading transient
/// semantic vectors or broadening the single-session query's contract. The
/// lineage's sources are resolved once, up front.
pub async fn get_event_vibes_for_session_lineage_async(
    db: &LocalDb,
    session_ids: &[String],
) -> DbResult<Vec<EventVibeRecord>> {
    if session_ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut reader = HistoryReader::new(db);
    reader.prime_sessions_and_runs(session_ids, &[]).await?;
    let mut vibes = Vec::new();
    for session_id in session_ids {
        let mut session_vibes = session_vibes(db, &mut reader, session_id).await?;
        vibes.append(&mut session_vibes);
    }
    Ok(vibes)
}

async fn upsert_resource_embedding_conn(
    conn: &cairn_db::storage::TrackedConnection,
    uri: &str,
    embedding_bytes: &[u8],
    model: &str,
    dims: i32,
    text_hash: Option<&str>,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    conn.execute(
        "INSERT INTO resource_embeddings(uri, embedding, model, dims, created_at, updated_at, text_hash)
         VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6)
         ON CONFLICT(uri) DO UPDATE SET
             embedding = excluded.embedding,
             model = excluded.model,
             dims = excluded.dims,
             updated_at = excluded.updated_at,
             text_hash = excluded.text_hash",
        params![uri, embedding_bytes.to_vec(), model, dims, now, text_hash],
    )
    .await?;
    Ok(())
}

pub async fn get_resource_embedding_async(
    db: &LocalDb,
    uri: &str,
) -> DbResult<Option<ResourceEmbeddingRecord>> {
    let uri = uri.to_string();
    db.query_opt(
        "SELECT uri, embedding, model, dims, created_at, updated_at, text_hash
         FROM resource_embeddings
         WHERE uri = ?1",
        params![uri.as_str()],
        resource_from_row,
    )
    .await
}

/// `uri`'s stored vector when it is of `key`'s space; `None` when absent, a
/// marker, or of another model or width.
pub async fn resource_vector_in_space_async(
    db: &LocalDb,
    uri: &str,
    key: &crate::embeddings::VectorKey,
) -> DbResult<Option<Vec<f32>>> {
    db.query_opt(
        "SELECT embedding FROM resource_embeddings
          WHERE uri = ?1 AND model = ?2 AND dims > 0 AND (?3 IS NULL OR dims = ?3)",
        params![uri.to_string(), key.model.clone(), key.dims.map(i64::from)],
        |row| Ok(crate::embeddings::vector::from_bytes(&row.blob(0)?)),
    )
    .await
}

/// Every resource vector under a URI prefix for one model, at `dims` when it
/// is given, as `(uri, vector)`. The prefix is compared exactly, not as a
/// LIKE pattern, so a `_` in a project key matches only itself.
pub async fn resource_embeddings_with_prefix_async(
    db: &LocalDb,
    prefix: &str,
    model: &str,
    dims: Option<i32>,
) -> DbResult<Vec<(String, Vec<f32>)>> {
    db.query_all(
        "SELECT uri, embedding FROM resource_embeddings
         WHERE substr(uri, 1, length(?1)) = ?1 AND model = ?2 AND dims > 0
           AND (?3 IS NULL OR dims = ?3)",
        params![prefix, model, dims],
        |row| {
            Ok((
                row.text(0)?,
                crate::embeddings::vector::from_bytes(&row.blob(1)?),
            ))
        },
    )
    .await
}

pub async fn delete_resource_embedding_async(db: &LocalDb, uri: &str) -> DbResult<()> {
    let uri = uri.to_string();
    db.execute(
        "DELETE FROM resource_embeddings WHERE uri = ?1",
        params![uri.as_str()],
    )
    .await
    .map(|_| ())
}

pub async fn count_resource_embeddings_async(db: &LocalDb) -> DbResult<i64> {
    db.query_one("SELECT COUNT(*) FROM resource_embeddings", (), |row| {
        row.i64(0)
    })
    .await
}

// ===== event_vibes =====

pub async fn upsert_event_vibe_async(
    db: &LocalDb,
    event_id: &str,
    session_id: Option<&str>,
    css_color: &str,
    phase: f32,
    friction: f32,
    model: &str,
) -> DbResult<()> {
    db.write(|conn| {
        let event_id = event_id.to_string();
        let session_id = session_id.map(ToString::to_string);
        let css_color = css_color.to_string();
        let model = model.to_string();
        Box::pin(async move {
            upsert_event_vibe_conn(
                conn,
                &event_id,
                session_id.as_deref(),
                &css_color,
                phase,
                friction,
                &model,
            )
            .await
        })
    })
    .await
}

async fn upsert_event_vibe_conn(
    conn: &cairn_db::storage::TrackedConnection,
    event_id: &str,
    session_id: Option<&str>,
    css_color: &str,
    phase: f32,
    friction: f32,
    model: &str,
) -> DbResult<()> {
    let old_session = {
        let mut rows = conn
            .query(
                "SELECT session_id FROM event_vibes WHERE event_id = ?1",
                params![event_id],
            )
            .await?;
        match rows.next().await? {
            Some(row) => row.opt_text(0)?,
            None => None,
        }
    };
    let now = chrono::Utc::now().timestamp();
    // Preserve row identity with an upsert. The row revision comes from the
    // surviving index edge; the session-local mutation metadata below separately
    // records every skyline change, including deletion and ownership moves.
    //
    // `ORDER BY revision DESC LIMIT 1` rather than `MAX(revision)`: the
    // embed worker persists a batch one row at a time, so this subquery runs
    // once per vibe. `MAX(indexed_col)` walks the index in this engine instead
    // of seeking its edge, which would make a batch of M vibes against N
    // existing ones cost O(M*N). Ordering down to the edge is the form that
    // seeks (docs/database.md), and `idx_event_vibes_revision` is what it seeks.
    conn.execute(
        "INSERT INTO event_vibes(
             event_id, session_id, css_color, phase, friction, model, created_at, revision
         )
         VALUES (?1, COALESCE(?2, (SELECT session_id FROM events WHERE id = ?1)), ?3, ?4, ?5, ?6, ?7,
                 COALESCE((SELECT revision FROM event_vibes ORDER BY revision DESC LIMIT 1), 0) + 1)
         ON CONFLICT(event_id) DO UPDATE SET
             session_id = excluded.session_id,
             css_color  = excluded.css_color,
             phase      = excluded.phase,
             friction   = excluded.friction,
             model      = excluded.model,
             created_at = excluded.created_at,
             revision   = excluded.revision",
        params![
            event_id,
            session_id,
            css_color,
            phase as f64,
            friction as f64,
            model,
            now
        ],
    )
    .await?;
    let new_session = {
        let mut rows = conn
            .query(
                "SELECT session_id FROM event_vibes WHERE event_id = ?1",
                params![event_id],
            )
            .await?;
        match rows.next().await? {
            Some(row) => row.opt_text(0)?,
            None => None,
        }
    };
    if old_session == new_session {
        if let Some(session) = new_session.as_deref() {
            cairn_db::storage::skyline_watermarks::record_vibe_change(conn, session, event_id, 0)
                .await?;
        }
    } else {
        if let Some(session) = old_session.as_deref() {
            cairn_db::storage::skyline_watermarks::record_vibe_change(conn, session, event_id, -1)
                .await?;
        }
        if let Some(session) = new_session.as_deref() {
            cairn_db::storage::skyline_watermarks::record_vibe_change(conn, session, event_id, 1)
                .await?;
        }
    }
    Ok(())
}

/// Resolve a persisted vibe\'s skyline scope as `(session_id, issue_id, thread_id)`.
///
/// These are read together because a vibe emit must scope to exactly one
/// owner: an issue job carries `issue_id`, a thread's session or spawned task
/// carries `thread_id`, and reading them separately could describe a job that
/// never existed. Session scope comes from the persisted vibe, not optional
/// position metadata: finalized-stream embed jobs need not carry a position.
/// Missing owners still degrade to the corresponding broad invalidation roots.
pub(crate) async fn skyline_scope_for_event_async(
    db: &LocalDb,
    event_id: &str,
) -> DbResult<(Option<String>, Option<String>, Option<String>)> {
    let event_id = event_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT ev.session_id, r.issue_id, j.thread_id
                     FROM events e
                     INNER JOIN event_vibes ev ON ev.event_id = e.id
                     INNER JOIN runs r ON r.id = e.run_id
                     LEFT JOIN jobs j ON j.id = r.job_id
                     WHERE e.id = ?1
                     LIMIT 1",
                    params![event_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                None => Ok((None, None, None)),
            }
        })
    })
    .await
}

/// A session's vibes in its events' order.
///
/// A session archived out of the hot table has no hot `event_vibes` rows and
/// no hot events to order them by, so it is answered from its pack, which
/// carries both. The archive keeps its skyline counters unchanged, and this is
/// what lets a skyline rebuilt after archive colour the same bars.
pub async fn get_event_vibes_for_session_async(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Vec<EventVibeRecord>> {
    session_vibes(db, &mut HistoryReader::new(db), session_id).await
}

async fn session_vibes(
    db: &LocalDb,
    reader: &mut HistoryReader<'_>,
    session_id: &str,
) -> DbResult<Vec<EventVibeRecord>> {
    if let Some(packed) = reader.session_packed_vibes(session_id).await? {
        return packed.iter().map(packed_vibe_record).collect();
    }
    let session_id = session_id.to_string();
    db.query_all(
        "SELECT ev.event_id, ev.css_color, ev.phase, ev.friction, ev.model, ev.created_at, ev.revision
         FROM event_vibes ev
         INNER JOIN events e ON e.id = ev.event_id
         WHERE ev.session_id = ?1
         ORDER BY e.created_at ASC, e.sequence ASC",
        params![session_id.as_str()],
        event_vibe_from_row,
    )
    .await
}

/// Vibes by event id, from the hot table only: an event id alone names no run
/// or session, so it cannot locate an archived event's pack.
pub async fn get_event_vibes_for_events_async(
    db: &LocalDb,
    event_ids: &[String],
) -> DbResult<Vec<EventVibeRecord>> {
    if event_ids.is_empty() {
        return Ok(Vec::new());
    }

    // One batched read on the event_vibes PRIMARY KEY (event_id), replacing the
    // former per-event N+1 loop (one round-trip per id). Chunked to stay clear
    // of the SQL bind-variable limit for large id sets; every chunk's rows merge
    // into one map, then we emit in the caller's input order. Output is
    // byte-for-byte identical to the old loop: input order preserved, ids
    // without a vibe skipped, and a repeated input id yields its row once per
    // occurrence.
    const CHUNK: usize = 500;

    let fetched: Vec<EventVibeRecord> = db
        .read(|conn| {
            let event_ids = event_ids.to_vec();
            Box::pin(async move {
                let mut rows_out = Vec::new();
                for chunk in event_ids.chunks(CHUNK) {
                    let placeholders = vec!["?"; chunk.len()].join(", ");
                    let sql = format!(
                        "SELECT event_id, css_color, phase, friction, model, created_at, revision
                         FROM event_vibes
                         WHERE event_id IN ({placeholders})"
                    );
                    let params: Vec<Value> =
                        chunk.iter().map(|id| Value::Text(id.clone())).collect();
                    let mut rows = conn.query(&sql, params).await?;
                    while let Some(row) = rows.next().await? {
                        rows_out.push(event_vibe_from_row(&row)?);
                    }
                }
                Ok(rows_out)
            })
        })
        .await?;

    // event_id is the table PRIMARY KEY, so at most one row per id.
    let by_id: HashMap<&str, &EventVibeRecord> =
        fetched.iter().map(|r| (r.event_id.as_str(), r)).collect();

    Ok(event_ids
        .iter()
        .filter_map(|id| by_id.get(id.as_str()).map(|r| (*r).clone()))
        .collect())
}

// ===== session_positions (live semantic position) =====
//
// `sessions.current_pos` held these before the model became a setting. That
// column is in the team lineage, where it cannot be dropped, so it stays
// dormant: nothing reads or writes it.

/// Persist a session's live position vector (little-endian f32 bytes),
/// folded in `model` at `dims`.
pub(crate) async fn set_session_position_async(
    db: &LocalDb,
    session_id: &str,
    bytes: &[u8],
    model: &str,
    dims: u32,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO session_positions(session_id, embedding, model, dims, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(session_id) DO UPDATE SET
             embedding = excluded.embedding,
             model = excluded.model,
             dims = excluded.dims,
             updated_at = excluded.updated_at",
        params![
            session_id,
            bytes,
            model,
            dims as i64,
            chrono::Utc::now().timestamp()
        ],
    )
    .await
    .map(|_| ())
}

/// Read a session's persisted live position, if one was folded in `model` at
/// `dims`. A position from another space is not a position in this one.
pub(crate) async fn get_session_position_async(
    db: &LocalDb,
    session_id: &str,
    model: &str,
    dims: u32,
) -> DbResult<Option<Vec<u8>>> {
    db.query_opt(
        "SELECT embedding FROM session_positions
          WHERE session_id = ?1 AND model = ?2 AND dims = ?3",
        params![session_id.to_string(), model.to_string(), dims as i64],
        |row| row.blob(0),
    )
    .await
}

/// Resolve the node URI a session rolls its summary centroid up into.
///
/// Job sessions resolve to `cairn://p/PROJECT/NUMBER/EXEC/NODE`. Returns `None`
/// when the session is unknown or its components can't be assembled (the live
/// position still works without an owner URI — only the summary is skipped).
pub(crate) async fn resolve_session_owner_uri_async(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Option<String>> {
    let session_id = session_id.to_string();
    db.query_opt(
        "SELECT s.job_id,
                p.key, i.number, ex.seq, j.uri_segment, j.node_name
         FROM sessions s
         LEFT JOIN jobs j ON s.job_id = j.id
         LEFT JOIN executions ex ON j.execution_id = ex.id
         LEFT JOIN issues i ON j.issue_id = i.id
         LEFT JOIN projects p ON j.project_id = p.id
         WHERE s.id = ?1",
        params![session_id.as_str()],
        |row| {
            if row.opt_text(0)?.is_some() {
                // Job session → node URI.
                let key = row.opt_text(1)?;
                let number = row.opt_i64(2)?.map(|n| n as i32);
                let seq = row.opt_i64(3)?.map(|n| n as i32);
                let segment = row.opt_text(4)?.filter(|s| !s.is_empty()).or_else(|| {
                    row.opt_text(5)
                        .ok()
                        .flatten()
                        .map(|name| slugify_resource_segment(&name))
                        .filter(|s| !s.is_empty())
                });
                return Ok(match (key, number, seq, segment) {
                    (Some(key), Some(number), Some(seq), Some(segment)) => {
                        Some(cairn_uri::build_node_uri(&key, number, seq, &segment))
                    }
                    _ => None,
                });
            }

            Ok(None)
        },
    )
    .await
    .map(Option::flatten)
}

// ===== row mappers =====

fn resource_from_row(row: &Row) -> DbResult<ResourceEmbeddingRecord> {
    Ok(ResourceEmbeddingRecord {
        uri: row.text(0)?,
        embedding: row.blob(1)?,
        model: row.text(2)?,
        dims: row.i64(3)? as i32,
        created_at: row.i64(4)?,
        updated_at: row.i64(5)?,
        text_hash: row.opt_text(6)?,
    })
}

/// A packed `event_vibes` row as the record a hot row reads as.
fn packed_vibe_record(vibe: &PackedVibe) -> DbResult<EventVibeRecord> {
    let row = &vibe.row;
    let text = |column: &str| {
        row.get(column)
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| DbError::internal(format!("packed event_vibes row has no {column}")))
    };
    let real = |column: &str| {
        row.get(column)
            .and_then(serde_json::Value::as_f64)
            .ok_or_else(|| DbError::internal(format!("packed event_vibes row has no {column}")))
    };
    Ok(EventVibeRecord {
        event_id: text("event_id")?,
        css_color: text("css_color")?,
        phase: real("phase")? as f32,
        friction: real("friction")? as f32,
        model: text("model")?,
        created_at: row
            .get("created_at")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or_default(),
        revision: row
            .get("revision")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or_default(),
    })
}

fn event_vibe_from_row(row: &Row) -> DbResult<EventVibeRecord> {
    Ok(EventVibeRecord {
        event_id: row.text(0)?,
        css_color: row.text(1)?,
        phase: row.f64(2)? as f32,
        friction: row.f64(3)? as f32,
        model: row.text(4)?,
        created_at: row.i64(5)?,
        revision: row.i64(6)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("cairn-embeddings-queries.db").await
    }

    async fn exec(db: &LocalDb, sql: &'static str) {
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_session_position_round_trips_within_its_space_only() {
        let db = migrated_db().await;

        // Unset → None.
        assert_eq!(
            get_session_position_async(&db, "sess-1", "m1", 3)
                .await
                .unwrap(),
            None
        );

        let bytes = crate::embeddings::vector::to_bytes(&[0.6_f32, 0.8, -0.25]);
        set_session_position_async(&db, "sess-1", &bytes, "m1", 3)
            .await
            .unwrap();
        let got = get_session_position_async(&db, "sess-1", "m1", 3)
            .await
            .unwrap()
            .expect("the position should be set");
        assert_eq!(
            crate::embeddings::vector::from_bytes(&got),
            vec![0.6_f32, 0.8, -0.25]
        );

        // Another model, another width, or another session: no position.
        for (session, model, dims) in [("sess-1", "m2", 3), ("sess-1", "m1", 4), ("nope", "m1", 3)]
        {
            assert_eq!(
                get_session_position_async(&db, session, model, dims)
                    .await
                    .unwrap(),
                None
            );
        }
    }

    #[tokio::test]
    async fn the_prefix_read_returns_only_vectors_of_the_asked_space() {
        let db = migrated_db().await;
        let one = crate::embeddings::vector::to_bytes(&[1.0_f32]);
        for (uri, model, dims, bytes) in [
            ("cairn://p/k/tenets/1", "m1", 1, one.clone()),
            ("cairn://p/k/tenets/2", "m2", 1, one.clone()),
            ("cairn://p/k/tenets/3", "m1", 0, Vec::new()),
        ] {
            upsert_resource_embedding_async(&db, uri, &bytes, model, dims)
                .await
                .unwrap();
        }
        let found = resource_embeddings_with_prefix_async(&db, "cairn://p/k/tenets/", "m1", None)
            .await
            .unwrap();
        assert_eq!(
            found.into_iter().map(|(uri, _)| uri).collect::<Vec<_>>(),
            vec!["cairn://p/k/tenets/1".to_string()]
        );
    }

    #[tokio::test]
    async fn resolve_owner_uri_for_job_session() {
        let db = migrated_db().await;
        exec(
            &db,
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'proj', '/tmp/proj', 1, 1)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'proj', 7, 'Issue', 1, 1)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe-1', 'issue-1', 'proj', 'running', 1, 2)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
             VALUES ('job-1', 'exec-1', 'builder', 'issue-1', 'proj', 'Builder', 'running', 'builder', 1, 1)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO sessions(id, job_id, created_at, updated_at)
             VALUES ('sess-job', 'job-1', 1, 1)",
        )
        .await;

        assert_eq!(
            resolve_session_owner_uri_async(&db, "sess-job")
                .await
                .unwrap(),
            Some("cairn://p/proj/7/2/builder".to_string())
        );
    }

    #[tokio::test]
    async fn resolve_owner_uri_unknown_session_is_none() {
        let db = migrated_db().await;
        assert_eq!(
            resolve_session_owner_uri_async(&db, "ghost").await.unwrap(),
            None
        );
    }

    /// The original per-event implementation, kept verbatim as a test oracle so
    /// the batched query is provably output-equivalent to the loop it replaced.
    async fn vibes_per_event_loop(db: &LocalDb, event_ids: &[String]) -> Vec<EventVibeRecord> {
        db.read(|conn| {
            let event_ids = event_ids.to_vec();
            Box::pin(async move {
                let mut out = Vec::new();
                for event_id in event_ids {
                    let mut rows = conn
                        .query(
                            "SELECT event_id, css_color, phase, friction, model, created_at, revision
                             FROM event_vibes
                             WHERE event_id = ?1",
                            params![event_id.as_str()],
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        out.push(event_vibe_from_row(&row)?);
                    }
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
    }

    // f32 fields compared by bit pattern: same stored row, so exact, and no
    // float-equality lint.
    fn as_tuples(records: &[EventVibeRecord]) -> Vec<(String, String, u32, u32, String, i64)> {
        records
            .iter()
            .map(|r| {
                (
                    r.event_id.clone(),
                    r.css_color.clone(),
                    r.phase.to_bits(),
                    r.friction.to_bits(),
                    r.model.clone(),
                    r.created_at,
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn vibes_for_events_batched_matches_per_event_loop() {
        let db = migrated_db().await;

        // event_vibes.event_id has a FOREIGN KEY onto events(id), so seed a run
        // and the parent events before inserting vibes.
        exec(
            &db,
            "INSERT INTO runs(id, created_at, updated_at) VALUES ('run-1', 1, 1)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             VALUES
                ('e1', 'run-1', 'sess-1', 1, 1, 'assistant', '{}', 1),
                ('e2', 'run-1', 'sess-1', 2, 1, 'assistant', '{}', 1),
                ('e3', 'run-1', 'sess-1', 3, 1, 'assistant', '{}', 1),
                ('e4', 'run-1', 'sess-1', 4, 1, 'assistant', '{}', 1),
                ('e5', 'run-1', 'sess-1', 5, 1, 'assistant', '{}', 1)",
        )
        .await;

        // Seed vibes for several events.
        let seeded = ["e1", "e2", "e3", "e4", "e5"];
        for (i, id) in seeded.iter().enumerate() {
            upsert_event_vibe_async(
                &db,
                id,
                Some("sess-1"),
                &format!("#0000{i:02}"),
                0.1 * i as f32,
                0.2 * i as f32,
                "vibe-model",
            )
            .await
            .unwrap();
        }

        // Input mixes out-of-insertion order, an id with no vibe ("ghost"), and a
        // duplicate id ("e2") — exactly the positional cases the old loop handled.
        let input: Vec<String> = ["e3", "ghost", "e1", "e2", "e5", "e2"]
            .iter()
            .map(ToString::to_string)
            .collect();

        let batched = get_event_vibes_for_events_async(&db, &input).await.unwrap();
        let oracle = vibes_per_event_loop(&db, &input).await;
        assert_eq!(as_tuples(&batched), as_tuples(&oracle));

        // Spell out the contract the oracle encodes: input order kept, ghost
        // skipped, duplicate e2 emitted twice.
        assert_eq!(
            batched
                .iter()
                .map(|r| r.event_id.as_str())
                .collect::<Vec<_>>(),
            vec!["e3", "e1", "e2", "e5", "e2"]
        );
    }

    /// A skyline rebuilt after archive (its cache dropped) is built from the
    /// lineage's events and its vibe map, so both must read the same from the
    /// pack as they did hot. A cached skyline is answered from the cache when
    /// its watermarks are unchanged, and archiving moves none of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_archived_sessions_vibes_and_skyline_events_read_the_same_from_its_pack() {
        use cairn_db::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };
        let db = std::sync::Arc::new(crate::storage::migrated_test_db("vibes-archived.db").await);
        let names = seed_fixture_execution(&db, "vibes").await;
        // A second session's vibe, ordered after the first's in the lineage.
        db.execute(
            "INSERT INTO event_vibes(event_id, css_color, phase, friction, model, created_at,
                                     session_id)
             VALUES (?1, 'oklch(0.7 0.2 40)', 0.5, 0.125, 'm', 2, 'sess-2')",
            params![names.second_run.as_str()],
        )
        .await
        .unwrap();
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;

        let lineage = vec!["sess-1".to_string(), "sess-2".to_string()];
        let with_revision = |records: Vec<EventVibeRecord>| {
            let revisions: Vec<i64> = records.iter().map(|record| record.revision).collect();
            (as_tuples(&records), revisions)
        };
        let vibes = || async {
            (
                with_revision(
                    get_event_vibes_for_session_lineage_async(&db, &lineage)
                        .await
                        .unwrap(),
                ),
                with_revision(
                    get_event_vibes_for_session_async(&db, "sess-1")
                        .await
                        .unwrap(),
                ),
                with_revision(
                    get_event_vibes_for_session_async(&db, "sess-2")
                        .await
                        .unwrap(),
                ),
            )
        };
        let skyline_events = || {
            crate::runs::queries::list_skyline_events_after_count(db.clone(), "sess-2", 0)
                .unwrap()
                .events
                .iter()
                .map(|event| format!("{event:?}"))
                .collect::<Vec<_>>()
        };
        let watermarks = || async {
            db.query_all(
                "SELECT session_id, event_count, event_revision, vibe_count, vibe_revision
                   FROM session_skyline_watermarks ORDER BY session_id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.i64(1)?,
                        row.i64(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap()
        };
        let before = (vibes().await, skyline_events(), watermarks().await);
        assert_eq!(before.0 .0 .0.len(), 2, "both sessions' vibes, hot");
        assert!(!before.1.is_empty());

        archive_for_test(&db).await;
        let hot_vibes = db
            .query_one("SELECT COUNT(*) FROM event_vibes", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(
            hot_vibes, 0,
            "the vibes left the hot table with their events"
        );
        assert_eq!(
            (vibes().await, skyline_events(), watermarks().await),
            before
        );
    }

    #[tokio::test]
    async fn summary_upsert_keyed_by_node_uri_round_trips() {
        let db = migrated_db().await;
        let uri = "cairn://p/proj/7/2/builder";
        let bytes = crate::embeddings::vector::to_bytes(&[0.1_f32, 0.2, 0.3]);
        upsert_resource_embedding_async(&db, uri, &bytes, "cohere-test", 3)
            .await
            .unwrap();
        let record = get_resource_embedding_async(&db, uri)
            .await
            .unwrap()
            .expect("summary row should exist");
        assert_eq!(record.embedding, bytes);
        assert_eq!(record.dims, 3);
    }
}
