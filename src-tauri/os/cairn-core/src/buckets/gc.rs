use std::sync::Arc;
use std::time::Duration;

use cairn_storage::backend::ContinuationToken;

use super::{int, text, BucketBlobStore, LEASE_GRACE_MS};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, TrackedConnection};

pub const GC_ENV: &str = "CAIRN_BUCKET_GC";
pub const PASS_INTERVAL: Duration = Duration::from_secs(10 * 60);
pub const PAGE: i64 = 500;
const PAGES_PER_PASS: usize = 10;
const RECOVERY_BATCH_BUDGET: usize = 32;
pub const STRAY_AGE_MS: i64 = 24 * 60 * 60_000;
pub const STRAY_SWEEP_EVERY: u64 = 6;

#[derive(Default)]
pub struct GcState {
    passes: u64,
    collecting_cursor: String,
    blob_cursor: Option<ContinuationToken>,
    staging_cursor: Option<ContinuationToken>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    pub leases_expired: u64,
    pub leases_removed: u64,
    pub scratch_pins_expired: u64,
    pub projection_pins_expired: u64,
    pub blobs_collected: u64,
    pub strays_deleted: u64,
    pub errors: Vec<String>,
}

impl GcReport {
    fn is_quiet(&self) -> bool {
        *self == Self::default()
    }
}

fn references_sql(sha: &str, now: &str) -> String {
    format!(
        "(EXISTS (SELECT 1 FROM bucket_objects o JOIN buckets b ON b.id = o.bucket_id
                   WHERE o.sha256 = {sha} AND o.kind = 'binding'
                     AND (COALESCE(o.superseded_at, b.deleted_at) IS NULL
                          OR COALESCE(o.superseded_at, b.deleted_at) >= {now}
                             - COALESCE(json_extract(b.retention_policy_json, '$.supersededBlobRetentionDays'), 0) * 86400000))
          OR EXISTS (SELECT 1 FROM bucket_uploads u
                      WHERE u.sha256 = {sha}
                        AND (u.state = 'open' OR u.expires_at + {LEASE_GRACE_MS} >= {now}))
          OR EXISTS (SELECT 1 FROM node_scratch_blob_refs r JOIN node_scratches s ON s.id = r.scratch_id
                      WHERE r.sha256 = {sha} AND s.closed_at IS NULL)
          OR EXISTS (SELECT 1 FROM node_scratches s
                      WHERE s.manifest_blob_sha256 = {sha} AND s.closed_at IS NULL)
          OR EXISTS (SELECT 1 FROM node_scratch_blob_pins p
                      WHERE p.sha256 = {sha} AND p.expires_at >= {now})
          OR EXISTS (SELECT 1 FROM request_scratch_snapshot_blobs p
                      JOIN request_attempts a ON a.id=p.attempt_id
                      WHERE p.sha256 = {sha} AND a.settled=0)
          OR EXISTS (SELECT 1 FROM bucket_projection_pins p
                      WHERE p.sha256 = {sha} AND p.expires_at >= {now}))"
    )
}

pub(crate) async fn bucket_blob_references_conn(
    conn: &TrackedConnection,
    sha256: &str,
    now: i64,
) -> Result<bool, DbError> {
    let mut rows = conn
        .query(
            format!("SELECT {}", references_sql("?1", "?2")),
            vec![text(sha256), int(now)],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.i64(0)? != 0,
        None => false,
    })
}

#[doc(hidden)]
pub async fn pin_projection_conn(
    conn: &TrackedConnection,
    projection_id: &str,
    request_id: &str,
    hashes: &std::collections::BTreeMap<String, u64>,
    expires_at: i64,
) -> Result<bool, DbError> {
    let manifest =
        serde_json::to_string(hashes).map_err(|error| DbError::Row(error.to_string()))?;
    let pinned = conn
        .execute(
            "INSERT INTO bucket_projection_pins(projection_id, request_id, sha256, expires_at)
             SELECT ?1, ?2, h.key, ?3 FROM json_each(?4) h
             WHERE NOT EXISTS (
                 SELECT 1 FROM json_each(?4) expected
                 LEFT JOIN bucket_blobs b ON b.sha256 = expected.key
                 WHERE b.sha256 IS NULL OR b.state <> 'present' OR b.size_bytes <> expected.value
             )",
            vec![
                text(projection_id),
                text(request_id),
                int(expires_at),
                text(&manifest),
            ],
        )
        .await?;
    Ok(pinned == hashes.len() as u64)
}

#[doc(hidden)]
pub async fn release_projection(db: &LocalDb, projection_id: &str) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM bucket_projection_pins WHERE projection_id = ?1",
        vec![text(projection_id)],
    )
    .await?;
    Ok(())
}

fn enabled(setting: Option<&str>) -> bool {
    !matches!(
        setting
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

pub fn spawn(orch: &Orchestrator) {
    let setting = std::env::var(GC_ENV).ok();
    if !enabled(setting.as_deref()) {
        log::warn!("bucket gc: off ({GC_ENV}={setting:?}); nothing is collected");
        return;
    }
    let Some(store) = orch.bucket_store.clone() else {
        return;
    };
    log::info!("bucket gc: on ({GC_ENV}={setting:?}), every {PASS_INTERVAL:?}");
    let db = orch.db.local.clone();
    cairn_common::task::spawn(async move {
        let mut interval =
            tokio::time::interval_at(tokio::time::Instant::now() + PASS_INTERVAL, PASS_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut state = GcState::default();
        loop {
            interval.tick().await;
            let report = pass(&db, &store, &mut state, super::now_ms()).await;
            if !report.is_quiet() {
                log::info!("bucket gc: {report:?}");
            }
        }
    });
}

pub async fn pass(
    db: &Arc<LocalDb>,
    store: &BucketBlobStore,
    state: &mut GcState,
    now: i64,
) -> GcReport {
    let mut report = GcReport::default();
    match db
        .execute(
            "UPDATE bucket_uploads SET state = 'expired' WHERE state = 'open' AND multipart_upload_id IS NULL AND expires_at < ?1",
            vec![int(now)],
        )
        .await
    {
        Ok(expired) => report.leases_expired = expired,
        Err(error) => report.errors.push(format!("expiring leases: {error}")),
    }
    match db
        .execute(
            "DELETE FROM node_scratch_blob_pins WHERE expires_at < ?1",
            vec![int(now)],
        )
        .await
    {
        Ok(expired) => report.scratch_pins_expired = expired,
        Err(error) => report
            .errors
            .push(format!("expiring scratch pins: {error}")),
    }
    match db
        .execute(
            "DELETE FROM bucket_projection_pins WHERE expires_at < ?1",
            vec![int(now)],
        )
        .await
    {
        Ok(expired) => report.projection_pins_expired = expired,
        Err(error) => report
            .errors
            .push(format!("expiring bucket projection pins: {error}")),
    }
    if let Err(error) = db
        .execute(
            "DELETE FROM request_scratch_snapshot_blobs
         WHERE EXISTS (SELECT 1 FROM request_attempts a
                       WHERE a.id=request_scratch_snapshot_blobs.attempt_id AND a.settled=1)",
            (),
        )
        .await
    {
        report
            .errors
            .push(format!("releasing settled scratch snapshots: {error}"));
    }
    abort_ended_multipart(db, store, now, &mut report).await;
    let orphans = remove_dead_leases(db, store, now, &mut report).await;

    resume_collecting(db, store, state, now, &mut report).await;
    for page in orphans.chunks(PAGE as usize) {
        report.blobs_collected +=
            collect_batch(db, store, page, now, None, &mut report.errors).await;
    }
    let mut after = String::new();
    for _ in 0..PAGES_PER_PASS {
        let page = db
            .query_all(
                format!(
                    "SELECT sha256 FROM bucket_blobs bb
                      WHERE bb.state = 'present' AND bb.sha256 > ?1 AND NOT {}
                      ORDER BY bb.sha256 LIMIT ?3",
                    references_sql("bb.sha256", "?2")
                ),
                vec![text(&after), int(now), int(PAGE)],
                |row| row.text(0),
            )
            .await;
        let page = match page {
            Ok(page) => page,
            Err(error) => {
                report
                    .errors
                    .push(format!("finding unreferenced blobs: {error}"));
                break;
            }
        };
        let full = page.len() as i64 == PAGE;
        if let Some(last) = page.last() {
            after.clone_from(last);
        }
        report.blobs_collected +=
            collect_batch(db, store, &page, now, None, &mut report.errors).await;
        if !full {
            break;
        }
    }

    if state.passes.is_multiple_of(STRAY_SWEEP_EVERY) {
        sweep_strays(db, store, state, now, &mut report).await;
    }
    state.passes += 1;
    report
}

async fn resume_collecting(
    db: &LocalDb,
    store: &BucketBlobStore,
    state: &mut GcState,
    now: i64,
    report: &mut GcReport,
) {
    match db
        .query_all(
            "SELECT sha256 FROM bucket_blobs WHERE state = 'collecting' AND sha256 > ?1
              ORDER BY sha256 LIMIT ?2",
            vec![text(&state.collecting_cursor), int(PAGE)],
            |row| row.text(0),
        )
        .await
    {
        Ok(page) => {
            if page.len() as i64 == PAGE {
                state
                    .collecting_cursor
                    .clone_from(page.last().expect("full page"));
            } else {
                state.collecting_cursor.clear();
            }
            report.blobs_collected += collect_batch(
                db,
                store,
                &page,
                now,
                Some(&mut state.collecting_cursor),
                &mut report.errors,
            )
            .await;
        }
        Err(error) => report
            .errors
            .push(format!("reading collecting blobs: {error}")),
    }
}

async fn abort_ended_multipart(
    db: &LocalDb,
    store: &BucketBlobStore,
    now: i64,
    report: &mut GcReport,
) {
    let pending = db
        .query_all(
            "SELECT id, multipart_upload_id FROM bucket_uploads
          WHERE multipart_phase IN ('uploading','assembling','assembled')
            AND (state = 'refused' AND multipart_phase <> 'assembled'
                 OR state = 'expired' AND multipart_phase <> 'assembled'
                 OR state = 'open' AND expires_at < ?1)
          ORDER BY expires_at, id LIMIT ?2",
            vec![int(now), int(PAGE)],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await;
    let pending = match pending {
        Ok(pending) => pending,
        Err(_) => {
            report
                .errors
                .push("reading multipart cleanup candidates failed".into());
            return;
        }
    };
    for (id, remote_id) in pending {
        let Some(_claim) = store.claim_commit(&id) else {
            continue;
        };
        match db
            .execute(
                "UPDATE bucket_uploads SET state = 'expired'
              WHERE id = ?1 AND state = 'open' AND expires_at < ?2",
                vec![text(&id), int(now)],
            )
            .await
        {
            Ok(expired) => report.leases_expired += expired,
            Err(_) => {
                report
                    .errors
                    .push("expiring a multipart lease failed".into());
                continue;
            }
        }
        let needs_abort = db
            .query_opt(
                "SELECT 1 FROM bucket_uploads WHERE id = ?1 AND state IN ('expired','refused')
              AND multipart_phase IN ('uploading','assembling')",
                vec![text(&id)],
                |row| row.i64(0),
            )
            .await;
        match needs_abort {
            Ok(Some(_)) => {
                if store.abort_unassembled(db, &id, &remote_id).await.is_err() {
                    report
                        .errors
                        .push("aborting an ended multipart lease failed".into());
                }
            }
            Ok(None) => {}
            Err(_) => report
                .errors
                .push("checking multipart cleanup state failed".into()),
        }
    }
}

async fn remove_dead_leases(
    db: &LocalDb,
    store: &BucketBlobStore,
    now: i64,
    report: &mut GcReport,
) -> Vec<String> {
    let mut orphans = Vec::new();
    for _ in 0..PAGES_PER_PASS {
        let dead = db
            .query_all(
                "SELECT u.id, u.sha256, u.upload_mode = 'staged',
                        NOT EXISTS (SELECT 1 FROM bucket_blobs bb WHERE bb.sha256 = u.sha256)
                   FROM bucket_uploads u
                  WHERE u.state <> 'open' AND u.expires_at + ?1 < ?2
                    AND (u.multipart_phase IS NULL OR u.multipart_phase IN ('assembled','aborted'))
                  ORDER BY u.id LIMIT ?3",
                vec![int(LEASE_GRACE_MS), int(now), int(PAGE)],
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.i64(2)? != 0,
                        row.i64(3)? != 0,
                    ))
                },
            )
            .await;
        let dead = match dead {
            Ok(dead) => dead,
            Err(error) => {
                report.errors.push(format!("reading ended leases: {error}"));
                break;
            }
        };
        let full = dead.len() as i64 == PAGE;
        let mut removable = Vec::new();
        for (id, sha, staged, uninventoried) in dead {
            let Some(_claim) = store.claim_commit(&id) else {
                continue;
            };
            if staged {
                let mut kept = false;
                for key in store.lease_keys(&id) {
                    if let Err(error) = store.backend().delete(&key).await {
                        report
                            .errors
                            .push(format!("deleting {key} for {id}: {error}"));
                        kept = true;
                        break;
                    }
                }
                if kept {
                    continue;
                }
            }
            if uninventoried && !orphans.contains(&sha) {
                orphans.push(sha);
            }
            removable.push(id);
        }
        if removable.is_empty() {
            break;
        }
        let placeholders = cairn_db::sql::placeholders(removable.len());
        match db
            .execute(
                format!("DELETE FROM bucket_uploads WHERE id IN ({placeholders})"),
                removable.iter().map(|id| text(id)).collect::<Vec<_>>(),
            )
            .await
        {
            Ok(removed) => report.leases_removed += removed,
            Err(error) => {
                report
                    .errors
                    .push(format!("removing ended leases: {error}"));
                break;
            }
        }
        if !full {
            break;
        }
    }
    orphans
}

enum Claim {
    Kept,
    Collecting,
    ReferencedWhileCollecting,
}

async fn claim_blob(db: &LocalDb, sha: &str, now: i64) -> Result<Claim, DbError> {
    let owned = sha.to_string();
    db
        .exclusive(move |conn| {
            let sha = owned.clone();
            Box::pin(async move {
                let state = conn
                    .query(
                        "SELECT state FROM bucket_blobs WHERE sha256 = ?1",
                        vec![text(&sha)],
                    )
                    .await?
                    .next()
                    .await?
                    .map(|row| row.text(0))
                    .transpose()?;
                if bucket_blob_references_conn(conn, &sha, now).await? {
                    return Ok(if state.as_deref() == Some("collecting") {
                        Claim::ReferencedWhileCollecting
                    } else {
                        Claim::Kept
                    });
                }
                match state.as_deref() {
                    Some("collecting") => {}
                    Some(_) => {
                        conn.execute(
                            "UPDATE bucket_blobs SET state = 'collecting', collecting_since = ?2
                              WHERE sha256 = ?1",
                            vec![text(&sha), int(now)],
                        )
                        .await?;
                    }
                    None => {
                        conn.execute(
                            "INSERT INTO bucket_blobs (sha256, size_bytes, verified_at, state, collecting_since)
                             VALUES (?1, 0, ?2, 'collecting', ?2)",
                            vec![text(&sha), int(now)],
                        )
                        .await?;
                    }
                }
                Ok(Claim::Collecting)
            })
        })
        .await
}

async fn collect_batch(
    db: &LocalDb,
    store: &BucketBlobStore,
    candidates: &[String],
    now: i64,
    mut retry_cursor: Option<&mut String>,
    errors: &mut Vec<String>,
) -> u64 {
    let mut claimed = Vec::new();
    let mut keys = Vec::new();
    for sha in candidates {
        let key = match store.blob_key(sha) {
            Ok(key) => key,
            Err(error) => {
                errors.push(error.to_string());
                continue;
            }
        };
        match claim_blob(db, sha, now).await {
            Ok(Claim::Kept) => {}
            Ok(Claim::Collecting) => {
                claimed.push(sha);
                keys.push(key);
            }
            Ok(Claim::ReferencedWhileCollecting) => {
                settle_referenced(db, store, sha, &key, errors).await;
            }
            Err(error) => errors.push(format!("claiming blob {sha}: {error}")),
        }
    }
    if keys.is_empty() {
        return 0;
    }
    let mut confirmed = Vec::new();
    let mut pending = vec![(0, keys.len())];
    let mut attempts = 0;
    while let Some((start, end)) = pending.pop() {
        if attempts == RECOVERY_BATCH_BUDGET {
            if let Some(cursor) = retry_cursor.as_deref_mut() {
                // WHY: Left-first traversal settles a prefix before the cap;
                // skip only that prefix on the next recovery page.
                cursor.clone_from(claimed[start - 1]);
            }
            errors.push(format!(
                "delete retry budget exhausted; {} claimed blobs remain unchecked",
                keys.len() - start
            ));
            break;
        }
        attempts += 1;
        match store.backend().delete_batch(&keys[start..end]).await {
            Ok(()) => confirmed.extend(claimed[start..end].iter().map(|sha| text(sha))),
            Err(_) if retry_cursor.is_some() && end - start > 1 => {
                let mid = start + (end - start) / 2;
                pending.push((mid, end));
                pending.push((start, mid));
            }
            Err(error) if end - start == 1 => {
                errors.push(format!("deleting claimed blob {}: {error}", claimed[start]));
            }
            Err(error) => errors.push(format!(
                "deleting batch of {} claimed blobs: {error}",
                end - start
            )),
        }
    }
    if confirmed.is_empty() {
        return 0;
    }
    let count = confirmed.len();
    let placeholders = cairn_db::sql::placeholders(count);
    match db
        .execute(
            format!("DELETE FROM bucket_blobs WHERE state = 'collecting' AND sha256 IN ({placeholders})"),
            confirmed,
        )
        .await
    {
        Ok(removed) => removed,
        Err(error) => {
            errors.push(format!("forgetting batch of {count} claimed blobs: {error}"));
            0
        }
    }
}

async fn settle_referenced(
    db: &LocalDb,
    store: &BucketBlobStore,
    sha: &str,
    key: &str,
    errors: &mut Vec<String>,
) {
    let sql = match store.backend().head(key).await {
        Ok(Some(_)) => {
            "UPDATE bucket_blobs SET state = 'present', collecting_since = NULL
              WHERE sha256 = ?1 AND state = 'collecting'"
        }
        Ok(None) => "DELETE FROM bucket_blobs WHERE sha256 = ?1 AND state = 'collecting'",
        Err(error) => {
            errors.push(format!("checking blob {sha}: {error}"));
            return;
        }
    };
    if let Err(error) = db.execute(sql, vec![text(sha)]).await {
        errors.push(format!("settling blob {sha}: {error}"));
    }
}

async fn sweep_strays(
    db: &LocalDb,
    store: &BucketBlobStore,
    state: &mut GcState,
    now: i64,
    report: &mut GcReport,
) {
    let old = |entry: &cairn_storage::backend::ListEntry| {
        entry
            .last_modified
            .is_some_and(|at| at.timestamp_millis() < now - STRAY_AGE_MS)
    };

    match store
        .backend()
        .list_prefix(
            &store.blobs_prefix(),
            state.blob_cursor.as_ref(),
            PAGE as u32,
        )
        .await
    {
        Ok(page) => {
            state.blob_cursor = page.next_token;
            let mut candidates = Vec::new();
            for entry in page.entries.iter().filter(|entry| old(entry)) {
                let Some(sha) = store.sha_of_blob_key(&entry.key) else {
                    continue;
                };
                let known = db
                    .query_opt_i64(
                        "SELECT EXISTS (SELECT 1 FROM bucket_blobs WHERE sha256 = ?1)
                             OR EXISTS (SELECT 1 FROM bucket_uploads WHERE sha256 = ?1)
                             OR EXISTS (SELECT 1 FROM bucket_objects WHERE sha256 = ?1)",
                        vec![text(sha)],
                    )
                    .await;
                match known {
                    Ok(Some(known)) if known != 0 => {}
                    Ok(_) => candidates.push(sha.to_owned()),
                    Err(error) => report.errors.push(format!("checking stray {sha}: {error}")),
                }
            }
            candidates.sort_unstable();
            candidates.dedup();
            report.strays_deleted +=
                collect_batch(db, store, &candidates, now, None, &mut report.errors).await;
        }
        Err(error) => {
            state.blob_cursor = None;
            report.errors.push(format!("listing blobs: {error}"));
        }
    }

    match store
        .backend()
        .list_prefix(
            &store.staging_prefix(),
            state.staging_cursor.as_ref(),
            PAGE as u32,
        )
        .await
    {
        Ok(page) => {
            state.staging_cursor = page.next_token;
            for entry in page.entries.iter().filter(|entry| old(entry)) {
                let Some(upload_id) = store.upload_of_staging_key(&entry.key) else {
                    continue;
                };
                let open = db
                    .query_opt_i64(
                        "SELECT 1 FROM bucket_uploads WHERE id = ?1 AND state = 'open'",
                        vec![text(upload_id)],
                    )
                    .await;
                match open {
                    Ok(Some(_)) => {}
                    Ok(None) => match store.backend().delete(&entry.key).await {
                        Ok(()) => report.strays_deleted += 1,
                        Err(error) => report
                            .errors
                            .push(format!("deleting staging {upload_id}: {error}")),
                    },
                    Err(error) => report
                        .errors
                        .push(format!("checking staging {upload_id}: {error}")),
                }
            }
        }
        Err(error) => {
            state.staging_cursor = None;
            report.errors.push(format!("listing staging: {error}"));
        }
    }
}

#[cfg(test)]
mod predicate_tests {
    use super::enabled;

    #[test]
    fn only_an_explicit_off_stops_gc() {
        for on in [None, Some(""), Some("on"), Some("1"), Some("yes")] {
            assert!(enabled(on), "{on:?}");
        }
        for off in ["off", "OFF", " 0 ", "false", "no"] {
            assert!(!enabled(Some(off)), "{off}");
        }
    }
}
