//! Bucket garbage collection: reaps blobs nothing references, never one that
//! is.
//!
//! One looping task per orchestrator runs a [`pass`] every [`PASS_INTERVAL`],
//! never overlapping itself, over bounded pages of [`PAGE`] rows. A pass:
//!
//! 1. expires open leases past their `expires_at`; an ended lease keeps
//!    shielding its sha for [`LEASE_GRACE_MS`];
//! 2. removes leases ended past that grace, deleting their staging objects
//!    and snapshots first, and takes each one's sha as a candidate when the inventory has
//!    no row for it (a promotion whose binding never landed);
//! 3. collects candidates (`collecting` rows left by a crash, unreferenced
//!    `present` rows, and those orphans) through the collecting handshake:
//!    one exclusive transaction re-checks [`bucket_blob_references_conn`]
//!    and claims the sha as `collecting` (inserting the row when absent);
//!    the object is deleted outside it; a second transaction deletes the row.
//!    `begin_upload` and `commit` refuse a `collecting` sha, and every lease
//!    predates its upload, so no commit can bind a blob being deleted. A
//!    crash leaves `collecting`, and the next pass resumes it;
//! 4. every [`STRAY_SWEEP_EVERY`] passes, sweeps one listing page each of
//!    `blobs/` and `staging/` for objects older than [`STRAY_AGE_MS`]: a blob
//!    no row of any bucket table names, or a staging object whose lease is
//!    not open (an abandoned PUT, a delete lost to a crash, or a presigned URL
//!    replayed after its commit).
//!
//! GC acts only on this install's own store and only on what this install's
//! tables say: a binding whose blob has no `bucket_blobs` row (copied in by a
//! preview seed or an import, bytes not carried) is a reference, never a
//! reason to delete anything. [`GC_ENV`] turns it off.

use std::sync::Arc;
use std::time::Duration;

use cairn_storage::backend::ContinuationToken;

use super::{int, text, BucketBlobStore, LEASE_GRACE_MS};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, TrackedConnection};

/// Set to `off`, `0`, `false` or `no` to stop bucket GC without a rebuild.
pub const GC_ENV: &str = "CAIRN_BUCKET_GC";
pub const PASS_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// Rows (or listed objects) one page covers.
pub const PAGE: i64 = 500;
/// Candidate pages one pass collects at most.
const PAGES_PER_PASS: usize = 10;
/// How old an unaccounted-for object must be before the stray sweep reaps it.
pub const STRAY_AGE_MS: i64 = 24 * 60 * 60_000;
/// The stray sweep runs on every this-many passes, starting with the first.
pub const STRAY_SWEEP_EVERY: u64 = 6;

/// What survives between passes.
#[derive(Default)]
pub struct GcState {
    passes: u64,
    blob_cursor: Option<ContinuationToken>,
    staging_cursor: Option<ContinuationToken>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    pub leases_expired: u64,
    pub leases_removed: u64,
    pub blobs_collected: u64,
    pub strays_deleted: u64,
    pub errors: Vec<String>,
}

impl GcReport {
    fn is_quiet(&self) -> bool {
        *self == Self::default()
    }
}

/// The one reference predicate of the `buckets/` namespace, as SQL over the
/// digest expression `sha` at time `now`. A blob is referenced while a
/// binding names it whose chain has not moved past it (a live head of a live
/// bucket) or did so within its bucket's retention (superseded, or its bucket
/// deleted, counted from whichever came first), or while an open lease or one
/// ended within [`LEASE_GRACE_MS`] names it. Any future consumer of the
/// namespace joins here.
fn references_sql(sha: &str, now: &str) -> String {
    format!(
        "(EXISTS (SELECT 1 FROM bucket_objects o JOIN buckets b ON b.id = o.bucket_id
                   WHERE o.sha256 = {sha} AND o.kind = 'binding'
                     AND (COALESCE(o.superseded_at, b.deleted_at) IS NULL
                          OR COALESCE(o.superseded_at, b.deleted_at) >= {now}
                             - COALESCE(json_extract(b.retention_policy_json, '$.supersededBlobRetentionDays'), 0) * 86400000))
          OR EXISTS (SELECT 1 FROM bucket_uploads u
                      WHERE u.sha256 = {sha}
                        AND (u.state = 'open' OR u.expires_at + {LEASE_GRACE_MS} >= {now})))"
    )
}

/// Whether blob `sha256` is referenced at `now` (see [`references_sql`]).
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

fn enabled(setting: Option<&str>) -> bool {
    !matches!(
        setting
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

/// Start the GC loop for this install's bucket store, unless [`GC_ENV`]
/// turns it off or the install has no bucket storage.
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

/// One GC pass at `now` (unix milliseconds).
pub async fn pass(
    db: &Arc<LocalDb>,
    store: &BucketBlobStore,
    state: &mut GcState,
    now: i64,
) -> GcReport {
    let mut report = GcReport::default();
    match db
        .execute(
            "UPDATE bucket_uploads SET state = 'expired' WHERE state = 'open' AND expires_at < ?1",
            vec![int(now)],
        )
        .await
    {
        Ok(expired) => report.leases_expired = expired,
        Err(error) => report.errors.push(format!("expiring leases: {error}")),
    }
    let orphans = remove_dead_leases(db, store, now, &mut report).await;

    let mut candidates = Vec::new();
    match db
        .query_all(
            "SELECT sha256 FROM bucket_blobs WHERE state = 'collecting' ORDER BY sha256 LIMIT ?1",
            vec![int(PAGE)],
            |row| row.text(0),
        )
        .await
    {
        Ok(resumed) => candidates.extend(resumed),
        Err(error) => report
            .errors
            .push(format!("reading collecting blobs: {error}")),
    }
    candidates.extend(orphans);
    for sha in candidates {
        collect(db, store, &sha, now, &mut report).await;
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
        for sha in page {
            collect(db, store, &sha, now, &mut report).await;
            after = sha;
        }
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

/// Step 2: leases ended more than [`LEASE_GRACE_MS`] ago. Their staging
/// objects go first, then their rows; returns the shas they named that the
/// inventory has no row for.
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

/// What the claim transaction found.
enum Claim {
    /// Referenced and not being collected: leave it.
    Kept,
    /// Claimed as `collecting`: delete the object, then the row.
    Collecting,
    /// Referenced, yet left `collecting` by an earlier pass: whether its
    /// bytes survive decides between restoring and dropping the row.
    ReferencedWhileCollecting,
}

/// Step 3 for one sha: claim, delete, forget. A failure leaves the row as
/// it is, and the next pass resumes from there.
async fn collect(
    db: &LocalDb,
    store: &BucketBlobStore,
    sha: &str,
    now: i64,
    report: &mut GcReport,
) {
    let owned = sha.to_string();
    let claim = db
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
        .await;
    let key = match store.blob_key(sha) {
        Ok(key) => key,
        Err(error) => {
            report.errors.push(error.to_string());
            return;
        }
    };
    let finish = |sql: &'static str| {
        let sha = sha.to_string();
        async move {
            db.exclusive(move |conn| {
                let sha = sha.clone();
                Box::pin(async move { Ok(conn.execute(sql, vec![text(&sha)]).await?) })
            })
            .await
        }
    };
    match claim {
        Ok(Claim::Kept) => {}
        Ok(Claim::Collecting) => {
            if let Err(error) = store.backend().delete(&key).await {
                report.errors.push(format!("deleting blob {sha}: {error}"));
                return;
            }
            match finish("DELETE FROM bucket_blobs WHERE sha256 = ?1 AND state = 'collecting'")
                .await
            {
                Ok(_) => report.blobs_collected += 1,
                Err(error) => report
                    .errors
                    .push(format!("forgetting blob {sha}: {error}")),
            }
        }
        Ok(Claim::ReferencedWhileCollecting) => {
            let sql = match store.backend().head(&key).await {
                Ok(Some(_)) => {
                    "UPDATE bucket_blobs SET state = 'present', collecting_since = NULL
                      WHERE sha256 = ?1 AND state = 'collecting'"
                }
                Ok(None) => "DELETE FROM bucket_blobs WHERE sha256 = ?1 AND state = 'collecting'",
                Err(error) => {
                    report.errors.push(format!("checking blob {sha}: {error}"));
                    return;
                }
            };
            if let Err(error) = finish(sql).await {
                report.errors.push(format!("settling blob {sha}: {error}"));
            }
        }
        Err(error) => report.errors.push(format!("claiming blob {sha}: {error}")),
    }
}

/// Step 4: one listing page each of `blobs/` and `staging/`.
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
            for entry in page.entries.iter().filter(|entry| old(entry)) {
                let Some(sha) = store.sha_of_blob_key(&entry.key) else {
                    continue;
                };
                // Any row naming the sha, of any age or state, accounts for
                // it; only a blob no table knows is a stray.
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
                    Ok(_) => {
                        let before = report.blobs_collected;
                        collect(db, store, sha, now, report).await;
                        if report.blobs_collected > before {
                            report.blobs_collected = before;
                            report.strays_deleted += 1;
                        }
                    }
                    Err(error) => report.errors.push(format!("checking stray {sha}: {error}")),
                }
            }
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
