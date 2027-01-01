use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use cairn_codec::codec;
use cairn_codec::scratch_tree::{valid_oid, ScratchRepo, SYMLINK_MODE};
use cairn_common::executor_protocol::{
    ScratchBlob, ScratchCasEntry, ScratchPath, NODE_SCRATCH_MAX_FILE_BYTES,
};
use cairn_common::git_command::ReadyCommand;
use cairn_core_base::node_scratch::merge::Tree;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, TrackedConnection};
use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::turso::{params, Value};
use cairn_storage::backend::ByteStream;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use super::owner::NodeScratch;
use crate::orchestrator::Orchestrator;
use cairn_fleet::handle::CoreFleetInternal2 as _;

#[doc(hidden)]
pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[doc(hidden)]
pub fn entries(tree: &Tree) -> Vec<ScratchCasEntry> {
    tree.iter()
        .map(|(path, blob)| ScratchCasEntry {
            path: ScratchPath(path.clone()),
            sha256: blob.oid.clone(),
            size: blob.size,
            mode: blob.mode,
            private: blob.private,
            is_symlink: blob.mode == SYMLINK_MODE,
        })
        .collect()
}

struct StoredManifest {
    blob: Option<(String, u64)>,
    inline: Option<String>,
}

#[doc(hidden)]
pub async fn load(orch: &Orchestrator, scratch: &NodeScratch) -> Result<Arc<Tree>, String> {
    let missing = || format!("scratch {} has no manifest", scratch.id);
    let manifest_digest = scratch.manifest_digest.clone().ok_or_else(missing)?;
    let state = &orch.object_plane.scratch;
    if let Some(tree) = state.cached_manifest(&scratch.id, &manifest_digest) {
        return Ok(tree);
    }
    let stored = orch
        .db
        .local
        .query_opt(
            "SELECT s.manifest_blob_sha256, b.size_bytes, m.entries_json
               FROM node_scratches s
               LEFT JOIN bucket_blobs b ON b.sha256=s.manifest_blob_sha256
               LEFT JOIN node_scratch_manifests m ON m.scratch_id=s.id
              WHERE s.id=?1 AND s.manifest_digest=?2",
            (scratch.id.clone(), manifest_digest.clone()),
            |row| {
                Ok(StoredManifest {
                    blob: row
                        .opt_text(0)?
                        .map(|sha| Ok::<_, DbError>((sha, row.opt_i64(1)?.unwrap_or(0) as u64)))
                        .transpose()?,
                    inline: row.opt_text(2)?,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(missing)?;
    let tree = match stored {
        StoredManifest {
            blob: Some((sha, size)),
            ..
        } => {
            let compressed = get_bytes(orch, &sha, size).await?;
            let expected = manifest_digest.clone();
            let scratch_id = scratch.id.clone();
            tokio::task::spawn_blocking(move || {
                let json = codec::decompress(codec::CODEC_ZSTD_V1, &compressed)?;
                if digest(&json) != expected {
                    return Err(format!("scratch {scratch_id} manifest failed verification"));
                }
                parse_manifest(&json)
            })
            .await
            .map_err(|error| error.to_string())??
        }
        StoredManifest {
            inline: Some(json), ..
        } => parse_manifest(json.as_bytes())?,
        _ => return Err(missing()),
    };
    let tree = Arc::new(tree);
    state.cache_manifest(&scratch.id, &manifest_digest, Arc::clone(&tree));
    Ok(tree)
}

pub struct AcceptedScratchSnapshot {
    pub scratch_id: String,
    pub manifest_digest: String,
    pub sequence: u64,
    pub tree: Arc<Tree>,
}

pub async fn load_accepted_snapshot(
    orch: &Orchestrator,
    attempt_id: &str,
    claim_id: &str,
) -> Result<Option<AcceptedScratchSnapshot>, String> {
    let Some((scratch, blobs)) =
        cairn_db::storage::requests::accepted_scratch_blobs(&orch.db.local, attempt_id, claim_id)
            .await
            .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let mut manifests = blobs
        .iter()
        .filter_map(|blob| blob.manifest_digest.as_ref().map(|digest| (blob, digest)));
    let (manifest, manifest_digest) = manifests
        .next()
        .ok_or("accepted scratch manifest missing")?;
    if manifests.next().is_some() {
        return Err("accepted scratch has more than one manifest".into());
    }
    let compressed = get_bytes(orch, &manifest.sha256, manifest.size).await?;
    let expected = manifest_digest.clone();
    let tree = tokio::task::spawn_blocking(move || {
        let json = codec::decompress(codec::CODEC_ZSTD_V1, &compressed)?;
        if digest(&json) != expected {
            return Err("accepted scratch manifest digest mismatch".into());
        }
        parse_manifest(&json)
    })
    .await
    .map_err(|error| error.to_string())??;
    let inventory: BTreeMap<_, _> = blobs.iter().map(|b| (b.sha256.as_str(), b.size)).collect();
    let mut seen = std::collections::BTreeSet::from([manifest.sha256.as_str()]);
    for file in tree.values() {
        if inventory.get(file.oid.as_str()) != Some(&file.size) {
            return Err("accepted scratch file is absent from its retained inventory".into());
        }
        seen.insert(file.oid.as_str());
    }
    if seen.len() != inventory.len() {
        return Err("accepted scratch inventory contains an unrelated blob".into());
    }
    Ok(Some(AcceptedScratchSnapshot {
        scratch_id: scratch.id,
        manifest_digest: manifest_digest.clone(),
        sequence: scratch.sequence,
        tree: Arc::new(tree),
    }))
}

pub(crate) async fn prepare_accepted_snapshot(
    orch: &Orchestrator,
    reviewed: &NodeScratch,
    accepted_head: Option<&str>,
) -> Result<(), String> {
    let _guard = orch
        .object_plane
        .scratch
        .lock(&reviewed.id)
        .lock_owned()
        .await;
    let mut scratch = super::owner::load(&orch.db.local, &reviewed.id)
        .await
        .map_err(|error| error.to_string())?
        .filter(|scratch| {
            scratch.closed_at.is_none()
                && scratch.head_seq == reviewed.head_seq
                && scratch.matches_head(accepted_head)
        })
        .ok_or("the scratch head changed before acceptance")?;
    if scratch.manifest_digest.is_none() {
        let pin = StagingPin::new(orch.db.local.clone(), scratch.id.clone());
        let migrated = migrate(orch, &mut scratch, pin.id()).await;
        pin.settle(migrated).await?;
    } else {
        promote_inline_manifest(orch, &scratch).await?;
    }
    Ok(())
}

async fn promote_inline_manifest(orch: &Orchestrator, scratch: &NodeScratch) -> Result<(), String> {
    let db = &orch.db.local;
    let Some(json) = db
        .query_opt_text(
            "SELECT m.entries_json FROM node_scratch_manifests m
         JOIN node_scratches s ON s.id=m.scratch_id
         WHERE s.id=?1 AND s.manifest_blob_sha256 IS NULL",
            params![scratch.id.clone()],
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    let manifest_digest = digest(json.as_bytes());
    if scratch.manifest_digest.as_deref() != Some(manifest_digest.as_str()) {
        return Err("inline scratch manifest failed verification".into());
    }
    let compressed = tokio::task::spawn_blocking(move || codec::compress(json.as_bytes()))
        .await
        .map_err(|error| error.to_string())??;
    let pin = StagingPin::new(Arc::clone(db), scratch.id.clone());
    let sha = stage_bytes(orch, &scratch.id, pin.id(), compressed.into()).await?;
    let (scratch_id, pin_id) = (scratch.id.clone(), pin.id().to_owned());
    let result = db
        .exclusive(move |conn| {
            let (scratch_id, pin_id, sha, manifest_digest) = (
                scratch_id.clone(),
                pin_id.clone(),
                sha.clone(),
                manifest_digest.clone(),
            );
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE node_scratches SET manifest_blob_sha256=?3
                 WHERE id=?1 AND manifest_digest=?2 AND manifest_blob_sha256 IS NULL
                   AND closed_at IS NULL",
                        params![scratch_id.clone(), manifest_digest, sha],
                    )
                    .await?;
                if changed != 1 {
                    return Err(DbError::Row(
                        "the scratch head moved before acceptance".into(),
                    ));
                }
                conn.execute(
                    "DELETE FROM node_scratch_manifests WHERE scratch_id=?1",
                    params![scratch_id.clone()],
                )
                .await?;
                conn.execute(DELETE_PIN, params![scratch_id, pin_id])
                    .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string());
    pin.settle(result).await
}

fn parse_manifest(json: &[u8]) -> Result<Tree, String> {
    let entries: Vec<ScratchCasEntry> =
        serde_json::from_slice(json).map_err(|error| error.to_string())?;
    Ok(entries
        .into_iter()
        .map(|entry| {
            (
                entry.path.0,
                ScratchBlob {
                    oid: entry.sha256,
                    mode: entry.mode,
                    size: entry.size,
                    private: entry.private,
                },
            )
        })
        .collect())
}

pub(super) async fn pin(
    orch: &Orchestrator,
    scratch_id: &str,
    pin_id: &str,
    hashes: &BTreeMap<String, u64>,
    expires: i64,
) -> Result<bool, String> {
    let hashes = serde_json::to_string(hashes).map_err(|error| error.to_string())?;
    let (scratch_id, pin_id) = (scratch_id.to_owned(), pin_id.to_owned());
    orch.db.local.exclusive(move |conn| {
        let (scratch_id, pin_id, hashes) = (scratch_id.clone(), pin_id.clone(), hashes.clone());
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT EXISTS (SELECT 1 FROM node_scratches WHERE id=?1 AND closed_at IS NULL)
                     AND NOT EXISTS (SELECT 1 FROM json_each(?2) h JOIN bucket_blobs b ON b.sha256=h.key
                                     WHERE b.state='collecting' OR b.size_bytes<>h.value)",
                vec![Value::Text(scratch_id.clone()), Value::Text(hashes.clone())],
            ).await?;
            let allowed = rows.next().await?.is_some_and(|row| row.i64(0).ok() == Some(1));
            drop(rows);
            if allowed {
                conn.execute(
                    "INSERT INTO node_scratch_blob_pins(scratch_id,pin_id,sha256,expires_at)
                     SELECT ?1, ?2, key, ?3 FROM json_each(?4) WHERE true
                     ON CONFLICT(scratch_id,pin_id,sha256) DO UPDATE SET expires_at=excluded.expires_at",
                    vec![Value::Text(scratch_id), Value::Text(pin_id), Value::Integer(expires), Value::Text(hashes)],
                ).await?;
            }
            Ok(allowed)
        })
    }).await.map_err(|error| error.to_string())
}

const DELETE_PIN: &str = "DELETE FROM node_scratch_blob_pins WHERE scratch_id=?1 AND pin_id=?2";

pub(super) async fn release(orch: &Orchestrator, scratch_id: &str, pin_id: &str) {
    release_pin(&orch.db.local, scratch_id, pin_id).await;
}

async fn release_pin(db: &LocalDb, scratch_id: &str, pin_id: &str) {
    if let Err(error) = db.execute(DELETE_PIN, params![scratch_id, pin_id]).await {
        log::warn!("release scratch blob pin {pin_id}: {error}");
    }
}

pub(super) async fn present(orch: &Orchestrator, sha: &str, size: u64) -> Result<bool, String> {
    orch.db
        .local
        .query_opt(
            "SELECT size_bytes FROM bucket_blobs WHERE sha256=?1 AND state='present'",
            (sha.to_owned(),),
            |row| row.i64(0),
        )
        .await
        .map(|value| value == Some(size as i64))
        .map_err(|error| error.to_string())
}

pub(super) async fn register(orch: &Orchestrator, sha: &str, size: u64) -> Result<(), String> {
    orch.db
        .local
        .execute(
            "INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state)
         VALUES(?1,?2,?3,'present') ON CONFLICT(sha256) DO NOTHING",
            params![sha, size as i64, chrono::Utc::now().timestamp_millis()],
        )
        .await
        .map_err(|error| error.to_string())?;
    if present(orch, sha, size).await? {
        Ok(())
    } else {
        Err("scratch blob inventory changed while publishing verified bytes".into())
    }
}

pub(super) async fn absent(
    orch: &Orchestrator,
    hashes: &BTreeMap<String, u64>,
) -> Result<Vec<String>, String> {
    let hashes = serde_json::to_string(hashes).map_err(|error| error.to_string())?;
    orch.db
        .local
        .query_all(
            "SELECT h.key FROM json_each(?1) h LEFT JOIN bucket_blobs b ON b.sha256=h.key
         AND b.size_bytes=h.value AND b.state='present' WHERE b.sha256 IS NULL",
            (hashes,),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
}

pub(super) async fn register_batch(
    orch: &Orchestrator,
    hashes: &BTreeMap<String, u64>,
) -> Result<(), String> {
    let hashes_json = serde_json::to_string(hashes).map_err(|error| error.to_string())?;
    orch.db
        .local
        .execute(
            "INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state)
         SELECT key,value,?2,'present' FROM json_each(?1) WHERE true
         ON CONFLICT(sha256) DO NOTHING",
            params![hashes_json, chrono::Utc::now().timestamp_millis()],
        )
        .await
        .map_err(|error| error.to_string())?;
    if absent(orch, hashes).await?.is_empty() {
        Ok(())
    } else {
        Err("scratch blob inventory changed while publishing verified bytes".into())
    }
}

#[doc(hidden)]
pub async fn put_bytes(orch: &Orchestrator, sha: &str, bytes: Bytes) -> Result<(), String> {
    let size = bytes.len() as u64;
    if digest(&bytes) != sha {
        return Err("scratch blob digest does not match its bytes".into());
    }
    if !present(orch, sha, size).await? {
        let buckets = orch.buckets().map_err(|error| error.to_string())?;
        let store = buckets.store();
        let key = store.blob_key(sha).map_err(|error| error.to_string())?;
        store
            .backend()
            .put_bytes(&key, bytes)
            .await
            .map_err(|error| error.to_string())?;
        register(orch, sha, size).await?;
    }
    Ok(())
}

#[doc(hidden)]
pub async fn get_bytes(orch: &Orchestrator, sha: &str, size: u64) -> Result<Bytes, String> {
    let buckets = orch.buckets().map_err(|error| error.to_string())?;
    let store = buckets.store();
    let key = store.blob_key(sha).map_err(|error| error.to_string())?;
    let bytes = store
        .backend()
        .get_bytes(&key)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("scratch blob {sha} is missing"))?;
    if bytes.len() as u64 != size || digest(&bytes) != sha {
        return Err(format!("scratch blob {sha} failed verification"));
    }
    Ok(bytes)
}

pub(super) async fn get_stream(orch: &Orchestrator, sha: &str) -> Result<ByteStream, String> {
    let buckets = orch.buckets().map_err(|error| error.to_string())?;
    let store = buckets.store();
    let key = store.blob_key(sha).map_err(|error| error.to_string())?;
    store
        .backend()
        .get_stream(&key)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("scratch blob {sha} is missing"))
}

#[doc(hidden)]
pub async fn publish(
    orch: &Orchestrator,
    scratch: &NodeScratch,
    head: &Tree,
    tree: Arc<Tree>,
    writer: &str,
    written_bytes: u64,
) -> Result<String, String> {
    let pin = StagingPin::new(orch.db.local.clone(), scratch.id.clone());
    let published =
        publish_manifest(orch, scratch, head, tree, writer, written_bytes, pin.id()).await;
    pin.settle(published).await
}

struct RefDelta {
    added: BTreeMap<String, u64>,
    removed: Vec<String>,
}

impl RefDelta {
    fn between(head: &Tree, next: &Tree) -> Self {
        let sizes = |tree: &Tree| -> BTreeMap<String, u64> {
            tree.values()
                .map(|blob| (blob.oid.clone(), blob.size))
                .collect()
        };
        let (old, mut added) = (sizes(head), sizes(next));
        let removed = old
            .keys()
            .filter(|sha| !added.contains_key(*sha))
            .cloned()
            .collect();
        added.retain(|sha, size| old.get(sha) != Some(size));
        Self { added, removed }
    }
}

struct Publication {
    scratch: NodeScratch,
    writer: String,
    manifest_digest: String,
    manifest_blob: String,
    head_bytes: u64,
    written_bytes: u64,
    pin_id: String,
    added: String,
    removed: Vec<String>,
    holds: Vec<(String, i64, String)>,
}

async fn publish_manifest(
    orch: &Orchestrator,
    scratch: &NodeScratch,
    head: &Tree,
    tree: Arc<Tree>,
    writer: &str,
    written_bytes: u64,
    pin_id: &str,
) -> Result<String, String> {
    let state = &orch.object_plane.scratch;
    let encoded = Arc::clone(&tree);
    let (manifest_digest, compressed) = tokio::task::spawn_blocking(move || {
        let json = serde_json::to_vec(&entries(&encoded)).map_err(|error| error.to_string())?;
        Ok::<_, String>((digest(&json), codec::compress(&json)?))
    })
    .await
    .map_err(|error| error.to_string())??;
    let manifest_blob = stage_bytes(orch, &scratch.id, pin_id, compressed.into()).await?;
    let delta = RefDelta::between(head, &tree);
    let holds = state
        .snapshots_holding(
            &scratch.id,
            &delta.removed,
            chrono::Utc::now().timestamp_millis(),
        )
        .into_iter()
        .map(|hold| {
            let digests =
                serde_json::to_string(&hold.digests).map_err(|error| error.to_string())?;
            Ok((hold.snapshot_id, hold.expires_at, digests))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let publication = Arc::new(Publication {
        scratch: scratch.clone(),
        writer: writer.to_owned(),
        manifest_digest: manifest_digest.clone(),
        manifest_blob,
        head_bytes: tree.values().map(|blob| blob.size).sum(),
        written_bytes,
        pin_id: pin_id.to_owned(),
        added: serde_json::to_string(&delta.added).map_err(|error| error.to_string())?,
        removed: delta.removed,
        holds,
    });
    orch.db
        .local
        .exclusive(move |conn| {
            let publication = Arc::clone(&publication);
            Box::pin(async move { commit_publication(conn, &publication).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    state.cache_manifest(&scratch.id, &manifest_digest, tree);
    Ok(manifest_digest)
}

async fn commit_publication(
    conn: &TrackedConnection,
    publication: &Publication,
) -> Result<(), DbError> {
    let scratch = &publication.scratch;
    let importing = scratch.manifest_digest.is_none();
    let mut rows = conn
        .query(
            "SELECT key FROM json_each(?1) h LEFT JOIN bucket_blobs b ON b.sha256=h.key
              WHERE b.state IS NOT 'present' OR b.size_bytes<>h.value LIMIT 1",
            vec![Value::Text(publication.added.clone())],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        return Err(DbError::Row(format!(
            "scratch blob {} is not verified",
            row.text(0)?
        )));
    }
    drop(rows);
    let moved = conn
        .execute(
            "UPDATE node_scratches SET manifest_digest=?4, head_bytes=?5,
                    head_seq=head_seq+?6, written_bytes=written_bytes+?7,
                    head_executor_id=CASE WHEN ?6=0 THEN head_executor_id ELSE ?8 END,
                    head_commit=CASE WHEN ?6=0 THEN head_commit ELSE NULL END,
                    manifest_blob_sha256=?10
              WHERE id=?1 AND closed_at IS NULL
                AND head_seq=?2 AND manifest_digest IS ?3 AND head_commit IS ?9",
            vec![
                Value::Text(scratch.id.clone()),
                Value::Integer(scratch.head_seq as i64),
                scratch
                    .manifest_digest
                    .clone()
                    .map_or(Value::Null, Value::Text),
                Value::Text(publication.manifest_digest.clone()),
                Value::Integer(publication.head_bytes as i64),
                Value::Integer(i64::from(!importing)),
                Value::Integer(publication.written_bytes as i64),
                Value::Text(publication.writer.clone()),
                scratch.head_commit.clone().map_or(Value::Null, Value::Text),
                Value::Text(publication.manifest_blob.clone()),
            ],
        )
        .await?;
    if moved != 1 {
        return Err(DbError::Row(
            "the scratch head moved before publication".into(),
        ));
    }
    // WHY: GC takes no scratch lock, so a digest a live snapshot still promises must gain its pin
    // in the transaction that drops its head reference.
    for (snapshot_id, expires_at, digests) in &publication.holds {
        conn.execute(
            "INSERT INTO node_scratch_blob_pins(scratch_id,pin_id,sha256,expires_at)
             SELECT ?1, ?2, value, ?3 FROM json_each(?4) WHERE true
             ON CONFLICT(scratch_id,pin_id,sha256) DO UPDATE SET expires_at=excluded.expires_at",
            vec![
                Value::Text(scratch.id.clone()),
                Value::Text(snapshot_id.clone()),
                Value::Integer(*expires_at),
                Value::Text(digests.clone()),
            ],
        )
        .await?;
    }
    for chunk in publication.removed.chunks(IN_LIST_CHUNK) {
        let mut values = vec![Value::Text(scratch.id.clone())];
        values.extend(chunk.iter().cloned().map(Value::Text));
        conn.execute(delete_refs_sql(chunk.len()), values).await?;
    }
    conn.execute(
        "INSERT OR IGNORE INTO node_scratch_blob_refs(scratch_id,sha256)
         SELECT ?1,key FROM json_each(?2)",
        vec![
            Value::Text(scratch.id.clone()),
            Value::Text(publication.added.clone()),
        ],
    )
    .await?;
    conn.execute(
        "DELETE FROM node_scratch_manifests WHERE scratch_id=?1",
        vec![Value::Text(scratch.id.clone())],
    )
    .await?;
    conn.execute(
        DELETE_PIN,
        params![scratch.id.as_str(), publication.pin_id.as_str()],
    )
    .await?;
    Ok(())
}

// WHY: Turso seeks only the first column of the primary key for an IN list on the second, which
// walks every reference of the scratch. The unary plus makes it seek each digest instead.
fn delete_refs_sql(digests: usize) -> String {
    format!(
        "DELETE FROM node_scratch_blob_refs WHERE +scratch_id = ? AND sha256 IN ({})",
        placeholders(digests)
    )
}

fn original_repo(
    orch: &Orchestrator,
    scratch: &NodeScratch,
) -> cairn_codec::scratch_tree::ScratchRepo {
    cairn_codec::scratch_tree::ScratchRepo::bare(cairn_core_base::node_scratch::store::store_path(
        &orch.config_dir,
        &scratch.project_id,
        &scratch.id,
    ))
}

async fn original_tree(
    repo: cairn_codec::scratch_tree::ScratchRepo,
    commit: String,
) -> Result<Tree, String> {
    tokio::task::spawn_blocking(move || {
        cairn_core_base::node_scratch::store::tree(&repo, Some(&commit))
    })
    .await
    .map_err(|error| error.to_string())?
}

pub(super) async fn preview_tree(
    orch: &Orchestrator,
    scratch: &NodeScratch,
) -> Result<Arc<Tree>, String> {
    if scratch.manifest_digest.is_some() {
        load(orch, scratch).await
    } else if let Some(commit) = &scratch.head_commit {
        original_tree(original_repo(orch, scratch), commit.clone())
            .await
            .map(Arc::new)
    } else {
        Ok(Arc::default())
    }
}

pub(super) async fn ensure(
    orch: &Orchestrator,
    scratch: &mut NodeScratch,
) -> Result<Arc<Tree>, String> {
    if scratch.manifest_digest.is_some() {
        if scratch.head_commit.is_some() {
            retire_original(orch, scratch).await?;
        }
        return load(orch, scratch).await;
    }
    let pin = StagingPin::new(orch.db.local.clone(), scratch.id.clone());
    let migrated = migrate(orch, scratch, pin.id()).await;
    let tree = pin.settle(migrated).await?;
    retire_original(orch, scratch).await?;
    Ok(tree)
}

struct StagingPin {
    db: Arc<LocalDb>,
    scratch_id: String,
    id: Option<String>,
    runtime: tokio::runtime::Handle,
}

impl StagingPin {
    fn new(db: Arc<LocalDb>, scratch_id: String) -> Self {
        Self {
            db,
            scratch_id,
            id: Some(uuid::Uuid::new_v4().to_string()),
            runtime: tokio::runtime::Handle::current(),
        }
    }

    fn id(&self) -> &str {
        self.id.as_deref().expect("an unsettled staging pin")
    }

    async fn settle<T>(mut self, published: Result<T, String>) -> Result<T, String> {
        if published.is_err() {
            release_pin(&self.db, &self.scratch_id, self.id()).await;
        }
        self.id = None;
        published
    }
}

impl Drop for StagingPin {
    fn drop(&mut self) {
        if let Some(pin_id) = self.id.take() {
            let db = self.db.clone();
            let scratch_id = std::mem::take(&mut self.scratch_id);
            cairn_common::task::spawn_on(&self.runtime, async move {
                release_pin(&db, &scratch_id, &pin_id).await;
            });
        }
    }
}

async fn migrate(
    orch: &Orchestrator,
    scratch: &mut NodeScratch,
    pin_id: &str,
) -> Result<Arc<Tree>, String> {
    let tree = if let Some(commit) = &scratch.head_commit {
        let repo = original_repo(orch, scratch);
        let mut tree = original_tree(repo.clone(), commit.clone()).await?;
        translate_git_tree(orch, &scratch.id, pin_id, &repo, &mut tree, BTreeMap::new())
            .await
            .map_err(|error| match error {
                GitImportError::Size => "legacy scratch blob size does not match its tree".into(),
                GitImportError::Read(error) | GitImportError::Stage(error) => error,
            })?;
        tree
    } else {
        Tree::new()
    };
    let tree = Arc::new(tree);
    let manifest_digest = publish_manifest(
        orch,
        scratch,
        &Tree::new(),
        Arc::clone(&tree),
        "",
        0,
        pin_id,
    )
    .await?;
    scratch.manifest_digest = Some(manifest_digest);
    Ok(tree)
}

#[derive(Debug)]
pub(super) enum GitImportError {
    Size,
    Read(String),
    Stage(String),
}

impl From<std::io::Error> for GitImportError {
    fn from(error: std::io::Error) -> Self {
        Self::Read(format!("git cat-file --batch: {error}"))
    }
}

struct GitBlobReader {
    child: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
}

impl GitBlobReader {
    fn start(repo: &ScratchRepo) -> Result<Self, GitImportError> {
        let mut child = Command::from(repo.cat_file_batch_command().into_ready()?)
            .kill_on_drop(true)
            .spawn()?;
        let input = child.stdin.take().expect("piped cat-file stdin");
        let output = child.stdout.take().expect("piped cat-file stdout");
        Ok(Self {
            child,
            input: Some(input),
            output: BufReader::new(output),
        })
    }

    async fn read(&mut self, oid: &str, size: u64) -> Result<Bytes, GitImportError> {
        if !valid_oid(oid) {
            return Err(GitImportError::Read("invalid scratch Git object ID".into()));
        }
        let input = self.input.as_mut().expect("cat-file stdin is open");
        input.write_all(format!("{oid}\n").as_bytes()).await?;
        input.flush().await?;

        let mut header = Vec::new();
        (&mut self.output)
            .take(128)
            .read_until(b'\n', &mut header)
            .await?;
        let mut fields = header
            .strip_suffix(b"\n")
            .unwrap_or_default()
            .split(|&byte| byte == b' ');
        let (actual_oid, kind, actual_size) = (fields.next(), fields.next(), fields.next());
        if !actual_oid.is_some_and(|actual| actual.eq_ignore_ascii_case(oid.as_bytes()))
            || kind != Some(b"blob")
            || fields.next().is_some()
        {
            return Err(GitImportError::Read(format!(
                "invalid cat-file response for scratch blob {oid}"
            )));
        }
        let actual_size = actual_size
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .and_then(|text| text.parse::<u64>().ok());
        if actual_size != Some(size) || size > NODE_SCRATCH_MAX_FILE_BYTES {
            return Err(GitImportError::Size);
        }
        let mut bytes = vec![0; size as usize];
        self.output.read_exact(&mut bytes).await?;
        if self.output.read_u8().await? != b'\n' {
            return Err(GitImportError::Read(
                "invalid cat-file blob terminator".into(),
            ));
        }
        Ok(Bytes::from(bytes))
    }

    async fn finish(mut self) -> Result<(), GitImportError> {
        drop(self.input.take());
        let status = self.child.wait().await?;
        if !status.success() {
            return Err(GitImportError::Read(format!(
                "git cat-file --batch exited with {status}"
            )));
        }
        Ok(())
    }
}

pub(super) async fn translate_git_tree(
    orch: &Orchestrator,
    scratch_id: &str,
    pin_id: &str,
    repo: &ScratchRepo,
    tree: &mut Tree,
    mut translated: BTreeMap<String, (String, u64)>,
) -> Result<(), GitImportError> {
    const GROUP_BYTES: u64 = 4 * 1024 * 1024;
    const GROUP_BLOBS: usize = 512;
    let mut reader = None;
    let mut pending = BTreeMap::new();
    let mut pending_bytes = 0u64;
    for blob in tree.values_mut() {
        let sha = if let Some((sha, size)) = translated.get(&blob.oid) {
            if *size != blob.size {
                return Err(GitImportError::Size);
            }
            sha.clone()
        } else {
            if !pending.is_empty()
                && (pending_bytes.saturating_add(blob.size) > GROUP_BYTES
                    || pending.len() >= GROUP_BLOBS)
            {
                store_git_blobs(orch, scratch_id, pin_id, std::mem::take(&mut pending)).await?;
                pending_bytes = 0;
            }
            let reader = match &mut reader {
                Some(reader) => reader,
                reader @ None => reader.insert(GitBlobReader::start(repo)?),
            };
            let bytes = reader.read(&blob.oid, blob.size).await?;
            let sha = if blob.size > GROUP_BYTES {
                stage_bytes(orch, scratch_id, pin_id, bytes)
                    .await
                    .map_err(GitImportError::Stage)?
            } else {
                let sha = digest(&bytes);
                pending_bytes += blob.size;
                pending.insert(sha.clone(), bytes);
                sha
            };
            translated.insert(blob.oid.clone(), (sha.clone(), blob.size));
            sha
        };
        blob.oid = sha;
    }
    if let Some(reader) = reader {
        reader.finish().await?;
    }
    if !pending.is_empty() {
        store_git_blobs(orch, scratch_id, pin_id, pending).await?;
    }
    Ok(())
}

async fn store_git_blobs(
    orch: &Orchestrator,
    scratch_id: &str,
    pin_id: &str,
    blobs: BTreeMap<String, Bytes>,
) -> Result<(), GitImportError> {
    let hashes = blobs
        .iter()
        .map(|(sha, bytes)| (sha.clone(), bytes.len() as u64))
        .collect();
    let expires =
        chrono::Utc::now().timestamp_millis() + cairn_core_base::node_scratch::plane::UPLOAD_TTL_MS;
    if !pin(orch, scratch_id, pin_id, &hashes, expires)
        .await
        .map_err(GitImportError::Stage)?
    {
        return Err(GitImportError::Stage(
            "scratch is closing or the blob is being collected; retry".into(),
        ));
    }
    publish_missing_batch(orch, blobs, &hashes)
        .await
        .map_err(GitImportError::Stage)
}

pub(super) async fn publish_missing_batch(
    orch: &Orchestrator,
    blobs: BTreeMap<String, Bytes>,
    hashes: &BTreeMap<String, u64>,
) -> Result<(), String> {
    let missing = absent(orch, hashes).await?;
    if missing.is_empty() {
        return Ok(());
    }
    let buckets = orch.buckets().map_err(|error| error.to_string())?;
    let store = buckets.store();
    let items = missing
        .into_iter()
        .map(|sha| store.blob_key(&sha).map(|key| (key, blobs[&sha].clone())))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    store
        .backend()
        .put_bytes_batch(items)
        .await
        .map_err(|error| error.to_string())?;
    register_batch(orch, hashes).await
}

pub(super) async fn stage_bytes(
    orch: &Orchestrator,
    scratch_id: &str,
    pin_id: &str,
    bytes: Bytes,
) -> Result<String, String> {
    let sha = digest(&bytes);
    let hashes = BTreeMap::from([(sha.clone(), bytes.len() as u64)]);
    let expires =
        chrono::Utc::now().timestamp_millis() + cairn_core_base::node_scratch::plane::UPLOAD_TTL_MS;
    if !pin(orch, scratch_id, pin_id, &hashes, expires).await? {
        return Err("scratch is closing or the blob is being collected; retry".into());
    }
    put_bytes(orch, &sha, bytes).await?;
    Ok(sha)
}

async fn retire_original(orch: &Orchestrator, scratch: &NodeScratch) -> Result<(), String> {
    let (config, project, scratch) = (
        orch.config_dir.clone(),
        scratch.project_id.clone(),
        scratch.id.clone(),
    );
    let keep_projection = orch.fleet.lock_connections().values().any(|connection| {
        !connection.sender.is_closed()
            && !connection
                .peer_protocol
                .supports(cairn_common::executor_protocol::PeerFeature::ScratchCasSync)
    });
    tokio::task::spawn_blocking(move || {
        super::legacy::retire_original(&config, &project, &scratch, keep_projection)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node_scratch::test_sync_fixture::{world, World};

    #[tokio::test]
    async fn accepted_scratch_snapshot_survives_gc_after_head_moves_until_settlement() {
        use cairn_buckets::gc::{pass, GcState};
        use cairn_db::storage::requests::{HeldRunInputs, HeldRunScratch};

        let world = world(None).await;
        let orch = &world.orch;
        let scratch = seed_pin_test_legacy_head(&world).await;
        prepare_accepted_snapshot(orch, &scratch, scratch.head_identity())
            .await
            .unwrap();
        let scratch = world.scratch().await;
        let manifest = scratch.manifest_digest.clone().unwrap();
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('cohort','default','fenced_command','acting',1,1);
             INSERT INTO authorization_events(
                 id,scope_key,place_kind,action,scope_json,summary,outcome,reason,
                 principal_json,audience_json,workspace_id,decided_at)
             VALUES('auth','scope','install','act','{}','','direct','','{}','{}','default',1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,
                                  created_at,updated_at,current_attempt,number)
             VALUES('request','default','fenced_command','executor','cohort','acting',1,1,'attempt',1);
             INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,
                                          state,claim_id,updated_at)
             VALUES('attempt','cohort','auth','{}','acting','claim',1);
             INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json)
             VALUES('attempt','request','[]');",
        ).await.unwrap();
        let held = HeldRunInputs {
            request_id: "request".into(),
            root_attempt_id: "attempt".into(),
            project_id: scratch.project_id.clone(),
            commit: "commit".into(),
            scratch: Some(HeldRunScratch {
                id: scratch.id.clone(),
                head: scratch.head_commit.clone(),
                sequence: scratch.head_seq,
            }),
            local_issue: None,
        };
        db.execute(
            "UPDATE request_attempts SET held_run_inputs=?1 WHERE id='attempt'",
            (serde_json::to_string(&held).unwrap(),),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO request_scratch_snapshot_blobs(attempt_id,sha256,size_bytes,manifest_digest)
             SELECT 'attempt',b.sha256,b.size_bytes,s.manifest_digest
             FROM node_scratches s JOIN bucket_blobs b ON b.sha256=s.manifest_blob_sha256
             WHERE s.id=?1
             UNION ALL
             SELECT 'attempt',b.sha256,b.size_bytes,NULL
             FROM node_scratch_blob_refs r JOIN bucket_blobs b ON b.sha256=r.sha256
             WHERE r.scratch_id=?1",
            (scratch.id.clone(),),
        ).await.unwrap();
        let store = orch.buckets().unwrap().store().clone();
        let old_manifest_blob = db
            .query_opt_text(
                "SELECT manifest_blob_sha256 FROM node_scratches WHERE id=?1",
                (scratch.id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        let old_file = digest(b"legacy");
        let head = load(orch, &scratch).await.unwrap();
        let write_pin = StagingPin::new(db.clone(), scratch.id.clone());
        let published = publish_manifest(
            orch,
            &scratch,
            &head,
            Arc::new(Tree::new()),
            "writer",
            0,
            write_pin.id(),
        )
        .await;
        assert_ne!(write_pin.settle(published).await.unwrap(), manifest);

        let mut gc = GcState::default();
        let now = chrono::Utc::now().timestamp_millis();
        let report = pass(db, &store, &mut gc, now).await;
        assert!(report.errors.is_empty(), "{report:?}");
        let retained = load_accepted_snapshot(orch, "attempt", "claim")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained.tree, head);
        assert_eq!(retained.manifest_digest, manifest);
        assert_eq!(
            get_bytes(orch, &old_file, 6).await.unwrap().as_ref(),
            b"legacy"
        );

        db.execute(
            "UPDATE request_attempts SET state='done',settled=1 WHERE id='attempt'",
            (),
        )
        .await
        .unwrap();
        assert!(load_accepted_snapshot(orch, "attempt", "claim")
            .await
            .is_err());
        let report = pass(db, &store, &mut gc, now).await;
        assert!(report.errors.is_empty(), "{report:?}");
        for sha in [old_manifest_blob, old_file] {
            assert!(db
                .query_opt_text("SELECT sha256 FROM bucket_blobs WHERE sha256=?1", (sha,))
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn migration_pin_swaps_to_durable_refs_and_does_not_touch_other_pins() {
        let world = world(None).await;
        let mut scratch = seed_pin_test_legacy_head(&world).await;
        let sha = digest(b"legacy");
        let hashes = std::collections::BTreeMap::from([(sha.clone(), 6)]);
        assert!(pin(&world.orch, &scratch.id, "other", &hashes, i64::MAX)
            .await
            .unwrap());

        let imported = migrate(&world.orch, &mut scratch, "migration")
            .await
            .unwrap();
        assert!(cairn_core_base::node_scratch::store::store_path(
            &world.orch.config_dir,
            &scratch.project_id,
            &scratch.id
        )
        .exists());
        let persisted = world.scratch().await;
        assert_eq!(persisted.manifest_digest, scratch.manifest_digest);
        assert!(persisted.manifest_digest.is_some());
        assert_eq!(load(&world.orch, &persisted).await.unwrap(), imported);
        let refs = world
            .orch
            .db
            .local
            .query_all(
                "SELECT sha256 FROM node_scratch_blob_refs WHERE scratch_id=?1",
                (scratch.id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(refs, vec![sha]);
        assert_eq!(migration_test_pin_ids(&world).await, vec!["other"]);
    }

    #[tokio::test]
    async fn migration_pin_is_released_when_manifest_publication_refuses_a_stale_head() {
        let world = world(None).await;
        let mut scratch = seed_pin_test_legacy_head(&world).await;
        scratch.head_seq += 1;

        let error = ensure(&world.orch, &mut scratch).await.unwrap_err();
        assert!(error.contains("scratch head moved"), "{error}");
        assert!(present(&world.orch, &digest(b"legacy"), 6).await.unwrap());
        assert!(migration_test_pin_ids(&world).await.is_empty());

        let persisted = world.scratch().await;
        assert_eq!(persisted.head_commit, scratch.head_commit);
        assert!(persisted.manifest_digest.is_none());
        let original = preview_tree(&world.orch, &persisted).await.unwrap();
        assert!(original.contains_key(b"legacy".as_slice()));
    }

    async fn seed_pin_test_legacy_head(world: &World) -> NodeScratch {
        use cairn_common::executor_protocol::ScratchBlob;
        use cairn_core_base::node_scratch::{merge::Tree, store};

        let scratch = world.scratch().await;
        let repo = store::open(&world.orch.config_dir, &scratch.project_id, &scratch.id).unwrap();
        let tree = Tree::from([(
            b"legacy".to_vec(),
            ScratchBlob {
                oid: store::write_blob(&repo, b"legacy").unwrap(),
                size: 6,
                mode: 0o100644,
                private: false,
            },
        )]);
        let commit = store::commit(&repo, &tree).unwrap();
        world.orch.db.local.execute(
            "UPDATE node_scratches SET head_commit=?2, head_seq=1, head_bytes=6, written_bytes=6 WHERE id=?1",
            (scratch.id.as_str(), commit.as_str()),
        ).await.unwrap();
        world.scratch().await
    }

    async fn migration_test_pin_ids(world: &World) -> Vec<String> {
        world.orch.db.local.query_all(
            "SELECT DISTINCT pin_id FROM node_scratch_blob_pins WHERE scratch_id=?1 ORDER BY pin_id",
            (world.scratch_id.clone(),),
            |row| row.text(0),
        ).await.unwrap()
    }

    #[tokio::test]
    async fn migration_pin_is_released_when_import_is_cancelled() {
        use crate::node_scratch::owner::{self, ScratchOwner};

        let temp = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(temp.path().join("scratch.db"))
                .await
                .unwrap(),
        );
        let scratch = owner::open_for_owner(
            &db,
            &ScratchOwner {
                job_id: "job".into(),
                uri: "cairn://p/nsc/1/1/builder".into(),
                project_id: "p".into(),
                thread_id: None,
                issue_id: Some("issue".into()),
            },
        )
        .await
        .unwrap();
        let pin = StagingPin::new(db.clone(), scratch.id.clone());
        db.execute(
            "INSERT INTO node_scratch_blob_pins(scratch_id,pin_id,sha256,expires_at)
             VALUES(?1,?2,?3,?4)",
            params![scratch.id.as_str(), pin.id(), digest(b"staged"), i64::MAX],
        )
        .await
        .unwrap();
        let task = cairn_common::task::spawn(async move {
            std::future::pending::<()>().await;
            drop(pin);
        });
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while db
                .query_opt(
                    "SELECT pin_id FROM node_scratch_blob_pins WHERE scratch_id=?1",
                    (scratch.id.clone(),),
                    |row| row.text(0),
                )
                .await
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled migration pin was not released");
    }

    #[tokio::test]
    async fn removing_references_seeks_each_digest() {
        let world = world(None).await;
        let plan = cairn_db::storage::query_plan(
            &world.orch.db.local,
            &delete_refs_sql(3),
            vec![Value::Text(String::new()); 4],
        )
        .await;
        assert!(
            plan.contains("idx_node_scratch_blob_refs_digest (sha256=?)"),
            "{plan}"
        );
    }

    #[tokio::test]
    async fn one_cat_file_process_reads_many_blobs() {
        let temp = tempfile::tempdir().unwrap();
        let repo = ScratchRepo::bare(temp.path().join("scratch.git"));
        repo.ensure().unwrap();
        let data = [b"\x00\xff\n".as_slice(), b"", b"link\ntarget"];
        let oids = data.map(|bytes| {
            let oid = repo
                .run(["hash-object", "-w", "--stdin"], Some(bytes))
                .unwrap();
            String::from_utf8(oid).unwrap().trim().to_owned()
        });
        let mut reader = GitBlobReader::start(&repo).unwrap();
        let pid = reader.child.id().unwrap();
        for _ in 0..32 {
            for (oid, bytes) in oids.iter().zip(data) {
                assert_eq!(reader.read(oid, bytes.len() as u64).await.unwrap(), bytes);
                assert_eq!(reader.child.id(), Some(pid));
            }
        }
        assert_eq!(
            reader
                .read(&oids[0].to_ascii_uppercase(), data[0].len() as u64)
                .await
                .unwrap(),
            data[0],
        );
        reader.finish().await.unwrap();

        let mut reader = GitBlobReader::start(&repo).unwrap();
        assert!(matches!(
            reader.read(&oids[0], 1).await,
            Err(GitImportError::Size)
        ));
    }
}
