use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use cairn_common::read::ReadSegment;
use cairn_common::token_meter::{Cut, TokenMeter};
use serde_json::Value;

struct LegacyCharMeter;
impl TokenMeter for LegacyCharMeter {
    fn count(&self, text: &str) -> u32 {
        text.len().try_into().unwrap_or(u32::MAX)
    }
    fn cut(&self, text: &str, budget: u32) -> Cut {
        let mut byte_offset = (budget as usize).min(text.len());
        while !text.is_char_boundary(byte_offset) {
            byte_offset -= 1;
        }
        Cut {
            byte_offset,
            tokens: byte_offset as u32,
        }
    }
}
static LEGACY_CHAR_METER: LegacyCharMeter = LegacyCharMeter;
use sha2::{Digest, Sha256};

use super::encoding::{
    decode, init_placeholder, ArchivedShape, EventColumns, ARCHIVED_SYSTEM_INIT, INIT_TOOLS_TAG,
};
use super::{decompress, diff, ObjectStore, CODEC_NONE, CODEC_ZSTD_V1};
use crate::models::Event;
use crate::storage::content_store::{content_hash, unframe_pack, ContentStore};
use crate::storage::render::{ArchivedFileRenderer, ReadComposition};
use crate::storage::{DbResult, LocalDb, RowExt};

pub const STUB_PREFIX: &str = "content no longer resolvable";

pub const RECONSTRUCT_BATCH_ROWS: usize = 512;

pub const RECONSTRUCT_BATCH_BYTES: usize = 32 * 1024 * 1024;

pub async fn reconstruct_events(db: &LocalDb, events: Vec<Event>) -> Vec<Event> {
    reconstruct_with(db, events, content_store(db), true, None).await
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn reconstruct_events_with_routes(
    db: &LocalDb,
    events: Vec<Event>,
    store: Option<&dyn ContentStore>,
    private_route_db: Option<&LocalDb>,
) -> Vec<Event> {
    reconstruct_with(db, events, store, store.is_none(), private_route_db).await
}

async fn reconstruct_with(
    db: &LocalDb,
    events: Vec<Event>,
    store: Option<&dyn ContentStore>,
    local_blobs: bool,
    private_route_db: Option<&LocalDb>,
) -> Vec<Event> {
    if !events.iter().any(is_archived) {
        return withheld(events);
    }
    let coords = load_coords(db, &events, store, local_blobs, private_route_db).await;
    withheld(finish(coords, events))
}

fn content_store(db: &LocalDb) -> Option<&dyn ContentStore> {
    db.content_store().map(|store| store.as_ref())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconstruction {
    Stored,
    Restored,
    RestoredLegacy,
    Unverified,
    Degraded,
    Undecodable,
    Withheld,
}

impl Reconstruction {
    pub fn is_unresolved(self) -> bool {
        matches!(self, Reconstruction::Degraded | Reconstruction::Undecodable)
    }

    pub fn is_unreadable(self) -> bool {
        matches!(self, Reconstruction::Undecodable | Reconstruction::Withheld)
    }
}

pub async fn reconstruct_events_reporting(
    db: &LocalDb,
    events: Vec<Event>,
) -> Vec<(Event, Reconstruction)> {
    let gathered = gather(db, &events).await;
    finish_gathered(gathered, events)
}

// WHY: holds only plain bytes and paths, so it stays Send and can cross to a blocking thread; the
// non-Send layered stores are built from it afterwards.
pub struct Gathered(Option<Coords>);

pub async fn gather(db: &LocalDb, events: &[Event]) -> Gathered {
    if !events.iter().any(is_archived) {
        return Gathered(None);
    }
    Gathered(Some(
        load_coords(db, events, content_store(db), true, None).await,
    ))
}

pub fn finish_gathered(gathered: Gathered, events: Vec<Event>) -> Vec<(Event, Reconstruction)> {
    let reported = match gathered.0 {
        Some(coords) => finish_reporting(coords, events),
        None => events
            .into_iter()
            .map(|event| (event, Reconstruction::Stored))
            .collect(),
    };
    let (mut events, outcomes): (Vec<Event>, Vec<Reconstruction>) = reported.into_iter().unzip();
    let withheld = crate::storage::quarantine::withhold_quarantined_reporting(&mut events);
    events
        .into_iter()
        .zip(outcomes)
        .zip(withheld)
        .map(|((event, outcome), incident)| match incident {
            Some(_) => (event, Reconstruction::Withheld),
            None => (event, outcome),
        })
        .collect()
}

async fn load_coords(
    db: &LocalDb,
    events: &[Event],
    store: Option<&dyn ContentStore>,
    local_blobs: bool,
    private_route_db: Option<&LocalDb>,
) -> Coords {
    let run_ids = gitcoord_run_ids(events);
    let hashes = blobbed_hashes(events);
    if run_ids.is_empty() && hashes.is_empty() {
        return Coords::default();
    }
    let rows = db
        .read(move |conn| {
            Box::pin(async move {
                DbResult::Ok(CoordRows::load(conn, &run_ids, &hashes, local_blobs).await)
            })
        })
        .await
        .unwrap_or_default();
    let mut coords = rows.resolve(store, private_route_db).await;
    coords.renderer = db.archived_file_renderer();
    coords
}

// WHY: runs last on every return path, including the all-full identity path: reconstruction
// regenerates data, so a gate run first would have its stub overwritten on exactly the archived
// rows whose stored bytes carry the credential.
fn withheld(mut events: Vec<Event>) -> Vec<Event> {
    crate::storage::quarantine::withhold_quarantined(&mut events);
    events
}

fn finish(coords: Coords, mut events: Vec<Event>) -> Vec<Event> {
    let ctx = coords.into_ctx();
    for event in events.iter_mut() {
        if is_archived(event) {
            reconstruct_one(event, &ctx);
        }
    }
    events
}

fn finish_reporting(coords: Coords, events: Vec<Event>) -> Vec<(Event, Reconstruction)> {
    let ctx = coords.into_ctx();
    events
        .into_iter()
        .map(|mut event| {
            let outcome = if is_archived(&event) {
                reconstruct_one(&mut event, &ctx)
            } else {
                Reconstruction::Stored
            };
            (event, outcome)
        })
        .collect()
}

fn is_archived(event: &Event) -> bool {
    matches!(
        event.storage_mode.as_deref(),
        Some("zstd") | Some("gitcoord")
    )
}

fn gitcoord_run_ids(events: &[Event]) -> Vec<String> {
    let set: HashSet<&str> = events
        .iter()
        .filter(|event| event.storage_mode.as_deref() == Some("gitcoord"))
        .map(|event| event.run_id.as_str())
        .collect();
    set.into_iter().map(str::to_string).collect()
}

fn is_blobbed(event: &Event) -> bool {
    event.storage_mode.as_deref() == Some("gitcoord") && event.content_commit.is_none()
}

fn blobbed_hashes(events: &[Event]) -> Vec<String> {
    let mut set: HashSet<String> = HashSet::new();
    for event in events.iter().filter(|event| is_blobbed(event)) {
        set.extend(segment_hashes(&event.data));
    }
    set.into_iter().collect()
}

// WHY: every reference key is scanned whatever the archived marker; a row with none yields no
// hashes.
pub fn segment_hashes(data: &str) -> Vec<String> {
    let Ok(value) = serde_json::from_str::<Value>(data) else {
        return Vec::new();
    };
    let mut hashes = Vec::new();
    if let Some(segments) = value.get("segments").and_then(|s| s.as_array()) {
        for seg in segments {
            if let Some(hash) = seg.get("hash").and_then(|v| v.as_str()) {
                hashes.push(hash.to_string());
            }
        }
    }
    for key in ["skeleton", "toolset"] {
        if let Some(hash) = value.get(key).and_then(|v| v.as_str()) {
            hashes.push(hash.to_string());
        }
    }
    hashes
}

#[derive(Default)]
struct Coords {
    renderer: Option<&'static dyn ArchivedFileRenderer>,
    run_meta: HashMap<String, RunMeta>,
    packs: HashMap<String, ExecPack>,
    blobs: HashMap<String, String>,
}

struct RunMeta {
    execution_id: String,
    repo_path: PathBuf,
}

struct ExecPack {
    repo_path: PathBuf,
    pack: Option<(Vec<u8>, Vec<u8>)>,
}

struct ReconstructCtx {
    renderer: Option<&'static dyn ArchivedFileRenderer>,
    run_meta: HashMap<String, RunMeta>,
    stores: HashMap<String, Option<ObjectStore>>,
    blobs: HashMap<String, String>,
}

#[derive(Default)]
struct CoordRows {
    runs: Vec<RunRow>,
    packs: HashMap<String, PackRow>,
    blobs: Vec<(String, Option<Vec<u8>>)>,
}

struct RunRow {
    run_id: String,
    execution_id: String,
    repo_path: String,
}

enum PackRow {
    Inline(Vec<u8>, Vec<u8>),
    Stored(String),
}

impl CoordRows {
    // WHY: runs inside a pooled read, so it issues statements only and awaits nothing.
    async fn load(
        conn: &crate::storage::TrackedConnection,
        run_ids: &[String],
        hashes: &[String],
        local_blobs: bool,
    ) -> CoordRows {
        let mut runs = Vec::new();
        for run_id in run_ids {
            if let Some(run) = load_run_row(conn, run_id).await {
                runs.push(run);
            }
        }

        let exec_ids: HashSet<&str> = runs.iter().map(|run| run.execution_id.as_str()).collect();
        let mut packs = HashMap::new();
        for exec_id in exec_ids {
            if let Some(pack) = load_pack_row(conn, exec_id).await {
                packs.insert(exec_id.to_owned(), pack);
            }
        }

        let mut blobs = Vec::with_capacity(hashes.len());
        for hash in hashes {
            let local = if local_blobs {
                load_blob_local(conn, hash).await
            } else {
                None
            };
            blobs.push((hash.clone(), local));
        }

        CoordRows { runs, packs, blobs }
    }

    async fn resolve(
        self,
        store: Option<&dyn ContentStore>,
        private_route_db: Option<&LocalDb>,
    ) -> Coords {
        let CoordRows {
            runs,
            packs: mut pack_rows,
            blobs: blob_rows,
        } = self;

        let mut run_meta: HashMap<String, RunMeta> = HashMap::new();
        let _ = private_route_db;
        for run in runs {
            run_meta.insert(
                run.run_id,
                RunMeta {
                    execution_id: run.execution_id,
                    repo_path: PathBuf::from(run.repo_path),
                },
            );
        }

        let exec_ids: HashSet<String> = run_meta
            .values()
            .map(|meta| meta.execution_id.clone())
            .collect();
        let mut packs: HashMap<String, ExecPack> = HashMap::new();
        for exec_id in exec_ids {
            let Some(repo_path) = run_meta
                .values()
                .find(|meta| meta.execution_id == exec_id)
                .map(|meta| meta.repo_path.clone())
            else {
                continue;
            };
            let pack = match pack_rows.remove(&exec_id) {
                Some(PackRow::Inline(pack, idx)) => Some((pack, idx)),
                Some(PackRow::Stored(pack_hash)) => fetch_pack(store, &pack_hash).await,
                None => None,
            };
            packs.insert(exec_id, ExecPack { repo_path, pack });
        }

        let mut blobs: HashMap<String, String> = HashMap::new();
        for (hash, local) in blob_rows {
            if let Some(text) = resolve_blob(&hash, local, store).await {
                blobs.insert(hash, text);
            }
        }

        Coords {
            renderer: None,
            run_meta,
            packs,
            blobs,
        }
    }
}

impl Coords {
    fn into_ctx(self) -> ReconstructCtx {
        let stores = self
            .packs
            .into_iter()
            .map(|(exec_id, ep)| (exec_id, ObjectStore::new(&ep.repo_path, ep.pack).ok()))
            .collect();
        ReconstructCtx {
            renderer: self.renderer,
            run_meta: self.run_meta,
            stores,
            blobs: self.blobs,
        }
    }
}

impl ReconstructCtx {
    fn store_for(&self, run_id: &str) -> Option<&ObjectStore> {
        let meta = self.run_meta.get(run_id)?;
        self.stores.get(&meta.execution_id)?.as_ref()
    }
}

async fn load_run_row(conn: &crate::storage::TrackedConnection, run_id: &str) -> Option<RunRow> {
    let mut rows = conn
        .query(
            "SELECT j.execution_id, p.repo_path
             FROM runs r
             JOIN jobs j ON r.job_id = j.id
             JOIN projects p ON j.project_id = p.id
             WHERE r.id = ?1
             LIMIT 1",
            (run_id,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let execution_id: Option<String> = row.opt_text(0).ok()?;
    Some(RunRow {
        run_id: run_id.to_owned(),
        repo_path: row.text(1).ok()?,
        execution_id: execution_id?,
    })
}

async fn load_pack_row(
    conn: &crate::storage::TrackedConnection,
    execution_id: &str,
) -> Option<PackRow> {
    let mut rows = conn
        .query(
            "SELECT pack, pack_idx, pack_hash FROM execution_history WHERE execution_id = ?1 LIMIT 1",
            (execution_id,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    if let (Some(pack), Some(idx)) = (row.opt_blob(0).ok()?, row.opt_blob(1).ok()?) {
        return Some(PackRow::Inline(pack, idx));
    }
    row.opt_text(2).ok()?.map(PackRow::Stored)
}

pub async fn load_execution_pack(
    db: &LocalDb,
    execution_id: &str,
) -> DbResult<Option<(Vec<u8>, Vec<u8>)>> {
    let execution_id = execution_id.to_string();
    let row = db
        .read(move |conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move { DbResult::Ok(load_pack_row(conn, &execution_id).await) })
        })
        .await?;
    Ok(match row {
        Some(PackRow::Inline(pack, idx)) => Some((pack, idx)),
        Some(PackRow::Stored(pack_hash)) => fetch_pack(content_store(db), &pack_hash).await,
        None => None,
    })
}

async fn fetch_pack(
    store: Option<&dyn ContentStore>,
    pack_hash: &str,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let bytes = match store?.get(pack_hash).await {
        Ok(bytes) => bytes?,
        Err(error) => {
            log::debug!("execution pack {pack_hash} unavailable: {error}");
            return None;
        }
    };
    if content_hash(&bytes) != pack_hash {
        log::warn!(
            "content-store pack object for {pack_hash} failed integrity check; treating as absent"
        );
        return None;
    }
    unframe_pack(&bytes)
}

async fn resolve_blob(
    hash: &str,
    local: Option<Vec<u8>>,
    store: Option<&dyn ContentStore>,
) -> Option<String> {
    // WHY: one segment blob is shared by every event whose segment hashes match, so it is gated on
    // its own hash rather than inheriting its event's verdict.
    if let Some(incident) = crate::storage::quarantine::quarantine()
        .snapshot()
        .withheld_by(crate::storage::quarantine::ARCHIVAL_BLOB_SINK, hash)
    {
        return Some(crate::storage::quarantine::withheld_notice(incident));
    }
    if let Some(store) = store {
        match store.get(hash).await {
            Ok(Some(bytes)) if content_hash(&bytes) == hash => {
                return String::from_utf8(bytes).ok();
            }
            Ok(Some(_)) => log::warn!(
                "content-store blob object for {hash} failed integrity check; treating as absent"
            ),
            Ok(None) => {}
            Err(error) => log::debug!("segment blob {hash} unavailable: {error}"),
        }
    }
    let bytes = decompress(CODEC_ZSTD_V1, &local?).ok()?;
    if content_hash(&bytes) != hash {
        log::warn!("local archival blob for {hash} failed integrity check; treating as absent");
        return None;
    }
    String::from_utf8(bytes).ok()
}

async fn load_blob_local(conn: &crate::storage::TrackedConnection, hash: &str) -> Option<Vec<u8>> {
    let mut rows = conn
        .query(
            "SELECT content FROM archival_blobs WHERE hash = ?1 LIMIT 1",
            (hash,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    row.opt_blob(0).ok()?
}

fn reconstruct_one(event: &mut Event, ctx: &ReconstructCtx) -> Reconstruction {
    let shape = match decode(&columns_of(event)) {
        Ok(shape) => shape,
        Err(error) => {
            log::warn!(
                "archived event {} has invalid column shape: {error}",
                event.id
            );
            return Reconstruction::Undecodable;
        }
    };
    match shape {
        ArchivedShape::Full { .. } => Reconstruction::Stored,
        ArchivedShape::Zstd { .. } => reconstruct_zstd(event),
        ArchivedShape::GitcoordRead { commit, .. } => {
            reconstruct_gitcoord_read(ctx.renderer, event, &commit, ctx.store_for(&event.run_id))
        }
        ArchivedShape::GitcoordWrite { commit, .. } => {
            reconstruct_gitcoord_write(event, &commit, ctx.store_for(&event.run_id))
        }
        ArchivedShape::HybridRead { commit, .. } => {
            reconstruct_hybrid_read(ctx.renderer, event, &commit, ctx.store_for(&event.run_id))
        }
        ArchivedShape::Blobbed { ref data, .. } => {
            if blobbed_marker(data).as_deref() == Some(ARCHIVED_SYSTEM_INIT) {
                reconstruct_system_init(event, &ctx.blobs)
            } else {
                reconstruct_system_prompt(event, &ctx.blobs)
            }
        }
    }
}

fn blobbed_marker(data: &str) -> Option<String> {
    serde_json::from_str::<Value>(data)
        .ok()?
        .get("archived")?
        .as_str()
        .map(str::to_string)
}

fn reconstruct_system_prompt(event: &mut Event, blobs: &HashMap<String, String>) -> Reconstruction {
    let mut value: Value = match serde_json::from_str(&event.data) {
        Ok(value) => value,
        Err(error) => {
            log::warn!("system prompt {} data is not json: {error}", event.id);
            return Reconstruction::Undecodable;
        }
    };
    let Some(segments) = value.get("segments").and_then(|s| s.as_array()) else {
        log::warn!("system prompt {} has no segments", event.id);
        return Reconstruction::Undecodable;
    };

    let mut full = String::new();
    let mut outcome = Reconstruction::Restored;
    for seg in segments {
        if let Some(inline) = seg.get("inline").and_then(|v| v.as_str()) {
            full.push_str(inline);
        } else if let Some(hash) = seg.get("hash").and_then(|v| v.as_str()) {
            match blobs.get(hash) {
                Some(text) => full.push_str(text),
                None => {
                    let kind = seg
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("segment");
                    full.push_str(&stub(hash, kind));
                    outcome = Reconstruction::Degraded;
                }
            }
        }
    }

    if let Value::Object(ref mut map) = value {
        map.insert("content".to_string(), Value::String(full));
        map.remove("archived");
        map.remove("segments");
    }
    match serde_json::to_string(&value) {
        Ok(serialized) => {
            event.data = serialized;
            outcome
        }
        Err(error) => {
            log::warn!(
                "system prompt {} could not be re-serialized: {error}",
                event.id
            );
            Reconstruction::Undecodable
        }
    }
}

fn reconstruct_system_init(event: &mut Event, blobs: &HashMap<String, String>) -> Reconstruction {
    let toolset_missing = serde_json::from_str::<Value>(&event.data)
        .ok()
        .and_then(|value| {
            value
                .get("toolset")
                .and_then(|hash| hash.as_str())
                .map(|hash| !blobs.contains_key(hash))
        })
        .unwrap_or(false);
    match reassemble_system_init(&event.data, blobs) {
        Some(data) => {
            event.data = data;
            if toolset_missing {
                Reconstruction::Degraded
            } else {
                Reconstruction::Restored
            }
        }
        None => {
            let hash = serde_json::from_str::<Value>(&event.data)
                .ok()
                .and_then(|v| {
                    v.get("skeleton")
                        .and_then(|s| s.as_str())
                        .map(str::to_string)
                })
                .unwrap_or_default();
            event.data = serde_json::json!({
                "eventType": event.event_type,
                "archived": ARCHIVED_SYSTEM_INIT,
                "content": stub(&hash, "skeleton"),
            })
            .to_string();
            Reconstruction::Degraded
        }
    }
}

// WHY: archival's verify-then-discard calls this same function, so the writer and the reader cannot
// drift.
pub fn reassemble_system_init(stub_data: &str, blobs: &HashMap<String, String>) -> Option<String> {
    let value: Value = serde_json::from_str(stub_data).ok()?;
    let obj = value.as_object()?;
    let skeleton_hash = obj.get("skeleton")?.as_str()?;
    let skeleton = blobs.get(skeleton_hash)?;
    let mut out = skeleton.clone();

    if let Some(vars) = obj.get("vars").and_then(|v| v.as_object()) {
        for (tag, val) in vars {
            let serialized = serde_json::to_string(val).ok()?;
            out = out.replace(&init_placeholder(tag), &serialized);
        }
    }

    if let Some(toolset_hash) = obj.get("toolset").and_then(|v| v.as_str()) {
        let order: Vec<usize> = obj
            .get("order")?
            .as_array()?
            .iter()
            .map(|v| v.as_u64().map(|n| n as usize))
            .collect::<Option<_>>()?;
        let tools_text = match blobs.get(toolset_hash) {
            Some(sorted_json) => {
                let sorted: Vec<String> = serde_json::from_str(sorted_json).ok()?;
                let original = order
                    .iter()
                    .map(|&i| sorted.get(i))
                    .collect::<Option<Vec<&String>>>()?;
                serde_json::to_string(&original).ok()?
            }
            None => serde_json::to_string(&[stub(toolset_hash, "toolset")]).ok()?,
        };
        out = out.replace(&init_placeholder(INIT_TOOLS_TAG), &tools_text);
    }

    Some(out)
}

fn columns_of(event: &Event) -> EventColumns {
    EventColumns {
        storage_mode: event.storage_mode.clone(),
        content_commit: event.content_commit.clone(),
        content_render_sha: event.content_render_sha.clone(),
        data: event.data.clone(),
        data_blob: event.data_blob.clone(),
        codec: event.codec.clone(),
    }
}

fn reconstruct_zstd(event: &mut Event) -> Reconstruction {
    let codec = event.codec.as_deref().unwrap_or(CODEC_NONE);
    let Some(blob) = event.data_blob.as_deref() else {
        log::warn!("zstd archived event {} has no data_blob", event.id);
        return Reconstruction::Undecodable;
    };
    match decompress(codec, blob) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => {
                if event.event_type == "system:restart_resume_rollout_corrected"
                    || event.event_type
                        == crate::storage::cut_resume_ledger::INVALIDATED_RECEIPT_EVENT
                {
                    // WHY: archives written before the relabel keep the old ledger label; restore
                    // their payload without reviving that label, and leave other archives alone,
                    // since some bodies carry content without an eventType.
                    let Ok(Value::Object(mut envelope)) = serde_json::from_str(&text) else {
                        log::warn!("relabeled ledger event {} has no JSON envelope", event.id);
                        return Reconstruction::Undecodable;
                    };
                    envelope.insert("eventType".into(), Value::String(event.event_type.clone()));
                    event.data = Value::Object(envelope).to_string();
                } else {
                    event.data = text;
                }
                Reconstruction::Restored
            }
            Err(error) => {
                log::warn!(
                    "zstd archived event {} data_blob is not valid utf-8: {error}",
                    event.id
                );
                Reconstruction::Undecodable
            }
        },
        Err(error) => {
            log::warn!(
                "failed to decompress zstd archived event {}: {error}",
                event.id
            );
            Reconstruction::Undecodable
        }
    }
}

fn reconstruct_gitcoord_read(
    renderer: Option<&dyn ArchivedFileRenderer>,
    event: &mut Event,
    commit_hex: &str,
    store: Option<&ObjectStore>,
) -> Reconstruction {
    let mut data: Value = match serde_json::from_str(&event.data) {
        Ok(value) => value,
        Err(error) => {
            log::warn!("gitcoord read {} data is not json: {error}", event.id);
            return Reconstruction::Undecodable;
        }
    };

    let paths = data
        .get("toolInput")
        .and_then(|input| input.get("paths"))
        .and_then(|paths| paths.as_array())
        .map(|array| {
            array
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        });

    let (rendered, outcome) = match paths {
        Some(paths) => verified_render(
            "gitcoord read",
            &event.id,
            event.content_render_sha.as_deref(),
            |composition, report| {
                reconstruct_read_resolving(renderer, commit_hex, &paths, store, report, composition)
            },
        ),
        None => {
            log::warn!("gitcoord read {} has no tool_input.paths", event.id);
            (stub(commit_hex, "<read>"), Reconstruction::Degraded)
        }
    };

    if let Value::Object(ref mut map) = data {
        map.insert("toolResult".to_string(), Value::String(rendered));
    }
    match serde_json::to_string(&data) {
        Ok(serialized) => {
            event.data = serialized;
            outcome
        }
        Err(error) => {
            log::warn!(
                "gitcoord read {} could not be re-serialized: {error}",
                event.id
            );
            Reconstruction::Undecodable
        }
    }
}

fn resolved_outcome(resolved: bool) -> Reconstruction {
    if resolved {
        Reconstruction::Restored
    } else {
        Reconstruction::Degraded
    }
}

fn verified_render(
    shape: &str,
    event_id: &str,
    recorded_sha: Option<&str>,
    render: impl Fn(ReadComposition, &mut StubReport<'_>) -> (String, bool),
) -> (String, Reconstruction) {
    let (current, resolved) = render(ReadComposition::Current, &mut StubReport::Log);
    if !resolved {
        return (current, Reconstruction::Degraded);
    }
    // WHY: resolved is the stub signal; the rendered text proves nothing, because real content can
    // begin with STUB_PREFIX.
    let Some(expected) = recorded_sha else {
        return (current, Reconstruction::Restored);
    };
    let current_sha = render_sha(&current);
    if current_sha == expected {
        return (current, Reconstruction::Restored);
    }
    let mut quiet = StubTally::default();
    let (legacy, legacy_resolved) = render(
        ReadComposition::Summer2026,
        &mut StubReport::Tally(&mut quiet),
    );
    let legacy_sha = render_sha(&legacy);
    if legacy_resolved && legacy_sha == expected {
        return (legacy, Reconstruction::RestoredLegacy);
    }
    log::warn!(
        "{shape} {event_id} reconstruction sha matches no known read composition \
         (recorded {expected}; current {current_sha}; summer-2026 {legacy_sha}); \
         serving the current render unverified"
    );
    (current, Reconstruction::Unverified)
}

fn render_sha(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

fn reconstruct_hybrid_read(
    renderer: Option<&dyn ArchivedFileRenderer>,
    event: &mut Event,
    commit_hex: &str,
    store: Option<&ObjectStore>,
) -> Reconstruction {
    let codec = event.codec.as_deref().unwrap_or(CODEC_NONE);
    let Some(blob) = event.data_blob.as_deref() else {
        log::warn!("hybrid read {} has no data_blob", event.id);
        return Reconstruction::Undecodable;
    };
    let skeleton = match decompress(codec, blob) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => text,
            Err(error) => {
                log::warn!("hybrid read {} skeleton is not utf-8: {error}", event.id);
                return Reconstruction::Undecodable;
            }
        },
        Err(error) => {
            log::warn!("failed to decompress hybrid read {}: {error}", event.id);
            return Reconstruction::Undecodable;
        }
    };

    let mut data: Value = match serde_json::from_str(&event.data) {
        Ok(value) => value,
        Err(error) => {
            log::warn!("hybrid read {} data is not json: {error}", event.id);
            return Reconstruction::Undecodable;
        }
    };

    let paths: Vec<String> = data
        .get("toolInput")
        .and_then(|input| input.get("paths"))
        .and_then(|paths| paths.as_array())
        .map(|array| {
            array
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let sections: Vec<usize> = data
        .get("sections")
        .and_then(|value| value.as_array())
        .map(|array| {
            array
                .iter()
                .filter_map(|value| value.as_u64().map(|n| n as usize))
                .collect()
        })
        .unwrap_or_default();

    let (rendered, outcome) = verified_render(
        "hybrid read",
        &event.id,
        event.content_render_sha.as_deref(),
        |composition, report| {
            splice_hybrid_skeleton_resolving(
                renderer,
                &skeleton,
                commit_hex,
                HybridSections {
                    paths: &paths,
                    indices: &sections,
                },
                store,
                report,
                composition,
            )
        },
    );

    if let Value::Object(ref mut map) = data {
        map.insert("toolResult".to_string(), Value::String(rendered));
        map.remove("archived");
        map.remove("sections");
    }
    match serde_json::to_string(&data) {
        Ok(serialized) => {
            event.data = serialized;
            outcome
        }
        Err(error) => {
            log::warn!(
                "hybrid read {} could not be re-serialized: {error}",
                event.id
            );
            Reconstruction::Undecodable
        }
    }
}

fn reconstruct_gitcoord_write(
    event: &mut Event,
    commit_hex: &str,
    store: Option<&ObjectStore>,
) -> Reconstruction {
    let codec = event.codec.as_deref().unwrap_or(CODEC_NONE);
    let Some(blob) = event.data_blob.as_deref() else {
        log::warn!("gitcoord write {} has no data_blob", event.id);
        return Reconstruction::Undecodable;
    };
    let remainder = match decompress(codec, blob) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => text,
            Err(error) => {
                log::warn!(
                    "gitcoord write {} remainder is not utf-8: {error}",
                    event.id
                );
                return Reconstruction::Undecodable;
            }
        },
        Err(error) => {
            log::warn!("failed to decompress gitcoord write {}: {error}", event.id);
            return Reconstruction::Undecodable;
        }
    };
    let mut value: Value = match serde_json::from_str(&remainder) {
        Ok(value) => value,
        Err(error) => {
            log::warn!("gitcoord write {} remainder is not json: {error}", event.id);
            return Reconstruction::Undecodable;
        }
    };

    let sections = commit_diff_sections(commit_hex, store);
    let mut stubbed = false;
    if let Some(tool_uses) = value.get_mut("toolUses").and_then(|v| v.as_array_mut()) {
        for tool in tool_uses {
            stubbed |= inject_change_diffs(tool, commit_hex, &sections);
        }
    }
    match serde_json::to_string(&value) {
        Ok(serialized) => {
            event.data = serialized;
            resolved_outcome(!stubbed)
        }
        Err(error) => {
            log::warn!(
                "gitcoord write {} could not be re-serialized: {error}",
                event.id
            );
            Reconstruction::Undecodable
        }
    }
}

fn commit_diff_sections(
    commit_hex: &str,
    store: Option<&ObjectStore>,
) -> Option<HashMap<String, String>> {
    let store = store?;
    match diff::render_commit_diff(store, commit_hex) {
        Ok(diff) => Some(split_diff_by_path(&diff)),
        Err(error) => {
            log::warn!("archived write diff unresolvable {commit_hex}: {error}");
            None
        }
    }
}

// WHY: the archival writer drops a change's payload only for a path in this set, so
// inject_change_diffs can restore every payload it drops.
pub fn commit_diff_paths(commit_hex: &str, store: &ObjectStore) -> Option<HashSet<String>> {
    commit_diff_sections(commit_hex, Some(store)).map(|sections| sections.into_keys().collect())
}

fn inject_change_diffs(
    tool: &mut Value,
    commit_hex: &str,
    sections: &Option<HashMap<String, String>>,
) -> bool {
    let Some(changes) = tool
        .get_mut("input")
        .and_then(|v| v.as_object_mut())
        .and_then(|input| input.get_mut("changes"))
        .and_then(|v| v.as_array_mut())
    else {
        return false;
    };
    let mut stubbed = false;
    for change in changes {
        let Some(obj) = change.as_object_mut() else {
            continue;
        };
        if obj.contains_key("payload") {
            continue;
        }
        let Some(target) = obj
            .get("target")
            .and_then(|v| v.as_str())
            .map(str::to_string)
        else {
            continue;
        };
        let Some(path) = repo_relative_path(&target) else {
            continue;
        };
        let diff_text = match sections {
            Some(map) => match map.get(&path) {
                Some(section) => section.clone(),
                None => continue,
            },
            None => {
                stubbed = true;
                stub(commit_hex, &path)
            }
        };
        obj.insert(
            "payload".to_string(),
            serde_json::json!({ "diff": diff_text }),
        );
    }
    stubbed
}

fn split_diff_by_path(diff: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let mut current_path: Option<String> = None;
    let mut current = String::new();
    for line in diff.split_inclusive('\n') {
        if let Some(rest) = line.strip_prefix("diff --git a/") {
            if let Some(path) = current_path.take() {
                map.insert(path, std::mem::take(&mut current));
            }
            current_path = rest.find(" b/").map(|idx| rest[..idx].to_string());
            if current_path.is_none() {
                current.clear();
            }
        }
        if current_path.is_some() {
            current.push_str(line);
        }
    }
    if let Some(path) = current_path.take() {
        map.insert(path, current);
    }
    map
}

// WHY: runs the same assemble as the live read_batch, the only path that reproduces enriched
// headers, continue footers, fair-share budgets and empty-body header collapse. Degraded output is
// exempt from the render-sha check.
pub fn reconstruct_read(
    renderer: Option<&dyn ArchivedFileRenderer>,
    commit_hex: &str,
    paths: &[String],
    store: Option<&ObjectStore>,
    report: &mut StubReport<'_>,
) -> String {
    reconstruct_read_resolving(
        renderer,
        commit_hex,
        paths,
        store,
        report,
        ReadComposition::Current,
    )
    .0
}

fn reconstruct_read_resolving(
    renderer: Option<&dyn ArchivedFileRenderer>,
    commit_hex: &str,
    paths: &[String],
    store: Option<&ObjectStore>,
    report: &mut StubReport<'_>,
    composition: ReadComposition,
) -> (String, bool) {
    let mut resolved = true;
    let segments: Vec<ReadSegment> = paths
        .iter()
        .map(|target| {
            match build_archived_segment(commit_hex, target, store, renderer, report, composition) {
                Ok(segment) => segment,
                Err(stub) => {
                    resolved = false;
                    *stub
                }
            }
        })
        .collect();
    let text =
        crate::storage::render::assemble_legacy_chars(segments, &LEGACY_CHAR_METER, composition)
            .text;
    (text, resolved)
}

// WHY: shared by the hybrid-read write's verbatim needle and reconstruction's skeleton fill, so the
// two cannot drift.
pub fn render_archived_file_section(
    renderer: Option<&dyn ArchivedFileRenderer>,
    commit_hex: &str,
    target: &str,
    store: Option<&ObjectStore>,
    report: &mut StubReport<'_>,
) -> String {
    render_archived_file_section_resolving(
        renderer,
        commit_hex,
        target,
        store,
        report,
        ReadComposition::Current,
    )
    .0
}

fn render_archived_file_section_resolving(
    renderer: Option<&dyn ArchivedFileRenderer>,
    commit_hex: &str,
    target: &str,
    store: Option<&ObjectStore>,
    report: &mut StubReport<'_>,
    composition: ReadComposition,
) -> (String, bool) {
    let (seg, resolved) =
        match build_archived_segment(commit_hex, target, store, renderer, report, composition) {
            Ok(segment) => (segment, true),
            Err(stub) => (*stub, false),
        };
    (
        crate::storage::render::render_section_text(seg, &LEGACY_CHAR_METER),
        resolved,
    )
}

pub fn section_placeholder(index: usize) -> String {
    format!("\0{index}\0")
}

// WHY: shared with the write's verify-then-discard, so the writer and the reader cannot drift.
pub fn splice_hybrid_skeleton(
    renderer: Option<&dyn ArchivedFileRenderer>,
    skeleton: &str,
    commit_hex: &str,
    paths: &[String],
    sections: &[usize],
    store: Option<&ObjectStore>,
    report: &mut StubReport<'_>,
) -> String {
    splice_hybrid_skeleton_resolving(
        renderer,
        skeleton,
        commit_hex,
        HybridSections {
            paths,
            indices: sections,
        },
        store,
        report,
        ReadComposition::Current,
    )
    .0
}

struct HybridSections<'a> {
    paths: &'a [String],
    indices: &'a [usize],
}

fn splice_hybrid_skeleton_resolving(
    renderer: Option<&dyn ArchivedFileRenderer>,
    skeleton: &str,
    commit_hex: &str,
    sections: HybridSections<'_>,
    store: Option<&ObjectStore>,
    report: &mut StubReport<'_>,
    composition: ReadComposition,
) -> (String, bool) {
    let mut out = skeleton.to_string();
    let mut resolved = true;
    for &index in sections.indices {
        let Some(target) = sections.paths.get(index) else {
            resolved = false;
            continue;
        };
        let (section, section_resolved) = render_archived_file_section_resolving(
            renderer,
            commit_hex,
            target,
            store,
            report,
            composition,
        );
        resolved &= section_resolved;
        out = out.replace(&section_placeholder(index), &section);
    }
    (out, resolved)
}

// WHY: the registered ArchivedFileRenderer in the mcp read layer builds the segment the live read
// built; with none registered the target stubs.
fn build_archived_segment(
    commit_hex: &str,
    target: &str,
    store: Option<&ObjectStore>,
    renderer: Option<&dyn ArchivedFileRenderer>,
    report: &mut StubReport<'_>,
    composition: ReadComposition,
) -> Result<ReadSegment, Box<ReadSegment>> {
    let stub_segment = |label: &str| {
        Box::new(crate::storage::render::error_segment(
            target,
            stub(commit_hex, label),
        ))
    };
    let Some(store) = store else {
        return Err(stub_segment(target));
    };
    let Some(path) = repo_relative_path(target) else {
        return Err(stub_segment(target));
    };
    if let Some(Err(reason)) = renderer.map(|renderer| renderer.archived_target_support(target)) {
        report.ineligible(target, &reason);
        return Err(stub_segment(&path));
    }
    match store.resolve_path_at_commit(commit_hex, &path) {
        Ok(bytes) => render_archived_bytes(renderer, target, &bytes, report, composition, || {
            *stub_segment(&path)
        }),
        Err(error) => {
            report.unresolvable(commit_hex, &path, &error);
            Err(stub_segment(&path))
        }
    }
}

fn render_archived_bytes(
    renderer: Option<&dyn ArchivedFileRenderer>,
    target: &str,
    bytes: &[u8],
    report: &mut StubReport<'_>,
    composition: ReadComposition,
    stub: impl Fn() -> ReadSegment,
) -> Result<ReadSegment, Box<ReadSegment>> {
    match renderer {
        Some(renderer) => {
            match renderer.produce_archived_file_segment(target, bytes, composition) {
                Ok(segment) => Ok(segment),
                Err(error) => {
                    report.render_failed(target, &error);
                    Err(Box::new(stub()))
                }
            }
        }
        None => Err(Box::new(stub())),
    }
}

pub fn read_target_is_coordinate_eligible(
    renderer: Option<&dyn ArchivedFileRenderer>,
    target: &str,
) -> bool {
    repo_relative_path(target).is_some()
        && renderer.is_some_and(|renderer| renderer.archived_target_support(target).is_ok())
}

pub fn repo_relative_path(target: &str) -> Option<String> {
    let split = cairn_common::query::split_target_query(target).ok()?;
    let rel = split.identity.strip_prefix("file:")?;
    Some(rel.trim_start_matches('/').to_string())
}

fn stub(commit_hex: &str, label: &str) -> String {
    format!("{STUB_PREFIX}: {commit_hex}:{label}")
}

pub enum StubReport<'a> {
    Log,
    Tally(&'a mut StubTally),
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StubTally {
    pub ineligible: usize,
    pub unresolvable: usize,
    pub render_failed: usize,
}

impl StubReport<'_> {
    fn ineligible(&mut self, target: &str, reason: &str) {
        match self {
            StubReport::Log if first_occurrence(format!("ineligible:{reason}")) => log::info!(
                "archived read target shape is never reconstructed from a blob ({reason}); \
                 first seen: {target}"
            ),
            StubReport::Log => log::debug!("archived read target ineligible {target}: {reason}"),
            StubReport::Tally(tally) => {
                tally.ineligible += 1;
                log::debug!("archived read target ineligible {target}: {reason}");
            }
        }
    }

    // WHY: legacy rows written before the render-and-compare verify can never resolve and would
    // warn on every transcript view, so each coordinate warns once per process.
    fn unresolvable(&mut self, commit_hex: &str, path: &str, error: &dyn std::fmt::Display) {
        let key = format!("{commit_hex}:{path}");
        match self {
            StubReport::Log if first_occurrence(format!("unresolvable:{key}")) => {
                log::warn!("archived read coordinate unresolvable {key}: {error}")
            }
            StubReport::Log => log::debug!("archived read coordinate unresolvable {key}: {error}"),
            StubReport::Tally(tally) => {
                tally.unresolvable += 1;
                log::debug!("archived read coordinate unresolvable {key}: {error}");
            }
        }
    }

    fn render_failed(&mut self, target: &str, error: &str) {
        match self {
            StubReport::Log if first_occurrence(format!("render:{error}")) => {
                log::warn!("archived read render failed for {target}: {error}")
            }
            StubReport::Log => log::debug!("archived read render failed for {target}: {error}"),
            StubReport::Tally(tally) => {
                tally.render_failed += 1;
                log::debug!("archived read render failed for {target}: {error}");
            }
        }
    }
}

fn first_occurrence(key: String) -> bool {
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    SEEN.get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .map(|mut seen| seen.insert(key))
        .unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::event_fixture::assistant_write_remainder;
    use crate::storage::events::reconstruct_fixture::{
        build_fixture, make_event, migrated_db, read_event, seed_chain, tool_result,
    };
    use crate::storage::events::testutil::git;
    use crate::storage::{compress, CODEC_ZSTD_V1};

    #[tokio::test]
    async fn identity_when_all_full() {
        let db = migrated_db().await;
        let events = vec![
            make_event(
                "e1",
                "assistant",
                "{\"content\":\"hi\"}",
                None,
                None,
                None,
                None,
            ),
            make_event(
                "e2",
                "user",
                "{\"content\":\"yo\"}",
                Some("full"),
                None,
                None,
                None,
            ),
        ];
        let out = reconstruct_events(&db, events.clone()).await;
        assert_eq!(out[0].data, events[0].data);
        assert_eq!(out[1].data, events[1].data);
    }

    #[tokio::test]
    async fn gitcoord_write_reinjects_committed_diff() {
        let fx = build_fixture();
        let db = migrated_db().await;
        seed_chain(
            &db,
            fx.origin.to_str().unwrap(),
            Some((fx.pack.clone(), fx.idx.clone())),
        )
        .await;

        // WHY: the tip commit modifies a.txt and adds c.txt; the change skeletons name both in
        // sorted order, with payloads already stripped.
        let remainder = assistant_write_remainder("w1");
        let blob = compress(remainder.as_bytes()).unwrap();
        let event = make_event(
            "w1",
            "assistant",
            "{\"eventType\":\"assistant\",\"archived\":\"gitcoord_write\"}",
            Some("gitcoord"),
            Some(&fx.tip),
            Some(blob),
            Some(CODEC_ZSTD_V1),
        );
        let out = reconstruct_events(&db, vec![event]).await;
        let value: Value = serde_json::from_str(&out[0].data).unwrap();
        let changes = value["toolUses"][0]["input"]["changes"].as_array().unwrap();
        let combined: String = changes
            .iter()
            .map(|c| c["payload"]["diff"].as_str().unwrap().to_string())
            .collect();

        // WHY: git show --format= emits a blank line before the patch, which the assertion trims.
        let expected = git(&fx.clone, &["show", "--format=", "--no-color", &fx.tip]);
        let expected = expected.trim_start_matches('\n');
        assert_eq!(combined, expected);
    }

    fn outcomes(reported: &[(Event, Reconstruction)]) -> Vec<Reconstruction> {
        reported.iter().map(|(_, outcome)| *outcome).collect()
    }

    #[tokio::test]
    async fn reporting_names_plain_and_restored_rows() {
        let db = migrated_db().await;
        let original = "{\"eventType\":\"user\",\"content\":\"hello archived world\"}";
        let blob = compress(original.as_bytes()).unwrap();
        let events = vec![
            make_event(
                "p1",
                "user",
                "{\"content\":\"plain\"}",
                None,
                None,
                None,
                None,
            ),
            make_event(
                "z1",
                "user",
                "{\"_archived\":true}",
                Some("zstd"),
                None,
                Some(blob),
                Some(CODEC_ZSTD_V1),
            ),
        ];
        let before = (
            db.read_statement_count(),
            db.read_checkout_count(),
            db.read_transaction_count(),
        );
        let reported = reconstruct_events_reporting(&db, events).await;
        assert_eq!(
            (
                db.read_statement_count(),
                db.read_checkout_count(),
                db.read_transaction_count()
            ),
            before
        );
        assert_eq!(
            outcomes(&reported),
            [Reconstruction::Stored, Reconstruction::Restored]
        );
        assert_eq!(reported[1].0.data, original);
    }

    #[tokio::test]
    async fn reporting_names_an_unresolvable_coordinate_degraded() {
        let fx = build_fixture();
        let db = migrated_db().await;
        seed_chain(
            &db,
            fx.origin.to_str().unwrap(),
            Some((fx.pack.clone(), fx.idx.clone())),
        )
        .await;

        let bogus = "0".repeat(40);
        let reported =
            reconstruct_events_reporting(&db, vec![read_event(&bogus, &["file:a.txt"])]).await;
        assert_eq!(outcomes(&reported), [Reconstruction::Degraded]);
        assert!(reported[0].1.is_unresolved());
        assert!(tool_result(&reported[0].0).contains(STUB_PREFIX));
    }

    #[tokio::test]
    async fn reporting_names_a_missing_prompt_segment_degraded() {
        let db = migrated_db().await;
        let stub_data = serde_json::json!({
            "eventType": "system",
            "archived": "system_prompt",
            "segments": [{"inline": "head "}, {"hash": "f".repeat(64), "kind": "skills"}],
        })
        .to_string();
        let event = make_event(
            "sp1",
            "system",
            &stub_data,
            Some("gitcoord"),
            None,
            None,
            None,
        );
        let reported = reconstruct_events_reporting(&db, vec![event]).await;
        assert_eq!(outcomes(&reported), [Reconstruction::Degraded]);
        let value: Value = serde_json::from_str(&reported[0].0.data).unwrap();
        assert!(value["content"].as_str().unwrap().starts_with("head "));
    }

    #[tokio::test]
    async fn reporting_names_a_corrupt_blob_undecodable_and_keeps_the_stored_form() {
        let db = migrated_db().await;
        let event = make_event(
            "bad-zstd",
            "user",
            "{\"_archived\":true}",
            Some("zstd"),
            None,
            Some(b"not a zstd frame".to_vec()),
            Some(CODEC_ZSTD_V1),
        );
        let before = (
            db.read_statement_count(),
            db.read_checkout_count(),
            db.read_transaction_count(),
        );
        let reported = reconstruct_events_reporting(&db, vec![event]).await;
        assert_eq!(
            (
                db.read_statement_count(),
                db.read_checkout_count(),
                db.read_transaction_count()
            ),
            before
        );
        assert_eq!(outcomes(&reported), [Reconstruction::Undecodable]);
        assert_eq!(reported[0].0.data, "{\"_archived\":true}");
    }

    #[tokio::test]
    async fn reporting_names_a_quarantined_row_withheld_after_restoring_it() {
        use crate::storage::quarantine::{quarantine, QuarantineSet, TRANSCRIPT_EVENT_SINK};
        let db = migrated_db().await;
        let blob = compress(b"{\"content\":\"sk-secret\"}").unwrap();
        let event = make_event(
            "reporting-withheld-event",
            "user",
            "{\"_archived\":true}",
            Some("zstd"),
            None,
            Some(blob),
            Some(CODEC_ZSTD_V1),
        );
        let source = std::path::Path::new("reporting-withheld-test-source");
        quarantine().install_for(
            source,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                "reporting-withheld-event".to_string(),
                "incident-1".to_string(),
            )]),
        );
        let before = (
            db.read_statement_count(),
            db.read_checkout_count(),
            db.read_transaction_count(),
        );
        let reported = reconstruct_events_reporting(&db, vec![event]).await;
        assert_eq!(
            (
                db.read_statement_count(),
                db.read_checkout_count(),
                db.read_transaction_count()
            ),
            before
        );
        quarantine().install_for(source, QuarantineSet::default());
        assert_eq!(outcomes(&reported), [Reconstruction::Withheld]);
        assert!(!reported[0].0.data.contains("sk-secret"));
    }

    #[tokio::test]
    async fn local_archival_blob_failing_its_hash_is_treated_as_absent() {
        let original = "{\"content\":\"original\"}";
        let hash = content_hash(original.as_bytes());
        let intact = compress(original.as_bytes()).unwrap();
        assert_eq!(
            resolve_blob(&hash, Some(intact), None).await.as_deref(),
            Some(original)
        );
        let corrupted = compress(b"{\"content\":\"tampered\"}").unwrap();
        assert_eq!(resolve_blob(&hash, Some(corrupted), None).await, None);
    }

    struct RefusesBranch;

    impl ArchivedFileRenderer for RefusesBranch {
        fn produce_archived_file_segment(
            &self,
            target: &str,
            _bytes: &[u8],
            _composition: ReadComposition,
        ) -> Result<ReadSegment, String> {
            assert!(
                !target.contains("branch="),
                "a refused shape reached the renderer: {target}"
            );
            Ok(crate::storage::render::error_segment(
                target,
                "rendered".to_string(),
            ))
        }

        fn archived_target_support(&self, target: &str) -> Result<(), String> {
            if target.contains("branch=") {
                Err("branch reads are resolved live".to_string())
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn refused_shapes_stub_before_resolving_and_misses_are_tallied() {
        let fx = build_fixture();
        let store = ObjectStore::new(&fx.origin, None).unwrap();
        let mut tally = StubTally::default();
        let mut report = StubReport::Tally(&mut tally);
        let mut build = |target: &str| {
            build_archived_segment(
                &fx.anchor,
                target,
                Some(&store),
                Some(&RefusesBranch),
                &mut report,
                ReadComposition::Current,
            )
        };
        let refused = build("file:ghost.txt?branch=feature").unwrap_err();
        assert!(refused.body.contains(STUB_PREFIX));
        let missing = build("file:ghost.txt").unwrap_err();
        assert!(missing.body.contains(STUB_PREFIX));
        assert!(build("file:a.txt").is_ok());
        assert_eq!(
            tally,
            StubTally {
                ineligible: 1,
                unresolvable: 1,
                render_failed: 0,
            }
        );
    }

    #[test]
    fn render_archived_bytes_without_renderer_degrades_to_stub() {
        let stub =
            || crate::storage::render::error_segment("file:a.txt", stub("deadbeef", "file:a.txt"));
        let segment = render_archived_bytes(
            None,
            "file:a.txt",
            b"ignored",
            &mut StubReport::Log,
            ReadComposition::Current,
            stub,
        )
        .unwrap_err();
        assert!(segment.body.contains(STUB_PREFIX));
    }
}
