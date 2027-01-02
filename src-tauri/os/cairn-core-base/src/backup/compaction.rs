use std::path::{Path, PathBuf};
use std::time::Duration;

use cairn_db::storage::reclaim::{self, ReclaimLimits};
use cairn_storage::backup::manifest::DbVerifySummary;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::storage::{LocalDb, RowExt};

pub const SET_NAME: &str = "cairn.db";

#[doc(hidden)]
#[derive(Debug, Serialize, Deserialize)]
pub struct Compacted {
    pub source_set_bytes: u64,
    pub verify: DbVerifySummary,
    pub migration_head: Option<String>,
}

pub async fn migration_head(db: &LocalDb) -> Result<Option<String>, String> {
    db.query_opt(
        "SELECT version FROM cairn_schema_migrations ORDER BY version DESC LIMIT 1",
        (),
        |row| row.text(0),
    )
    .await
    .map_err(|error| format!("read the migration head: {error}"))
}

pub async fn open_store(path: &Path) -> Result<LocalDb, String> {
    #[cfg(any(test, feature = "test-utils"))]
    let opened = LocalDb::open_unsynced_for_test(path).await;
    #[cfg(not(any(test, feature = "test-utils")))]
    let opened = LocalDb::open(path).await;
    opened.map_err(|error| format!("open {}: {error}", path.display()))
}

pub async fn compact_and_verify(
    clone: PathBuf,
    out: PathBuf,
    headroom: u64,
) -> Result<Compacted, String> {
    let baseline = cairn_common::memory::own_resident_bytes()
        .ok_or("the process's resident memory cannot be read, so the compaction's cap could not be enforced")?;
    let limits = ReclaimLimits::with_cap(baseline.saturating_add(headroom));
    let staged = open_store(&clone).await?;
    staged
        .execute_script(
            "DELETE FROM bucket_projection_pins;
             DELETE FROM node_scratch_blob_pins;
             DELETE FROM node_scratch_blob_refs;
             DELETE FROM node_scratch_manifests;
             DELETE FROM node_scratch_replicas;
             DELETE FROM node_scratches;
             DELETE FROM bucket_blobs
              WHERE NOT EXISTS (SELECT 1 FROM bucket_objects o WHERE o.sha256 = bucket_blobs.sha256)
                AND NOT EXISTS (SELECT 1 FROM bucket_uploads u WHERE u.sha256 = bucket_blobs.sha256);",
        )
        .await
        .map_err(|error| format!("exclude scratch from the snapshot: {error}"))?;
    drop(staged);
    let copy = reclaim::copy_compacted(&clone, &out, limits, |_| {})
        .await
        .map_err(|error| format!("compact: {error}"))?;
    let verification = reclaim::verify(&clone, &out)
        .await
        .map_err(|error| format!("verify: {error}"))?;
    let failures = verification.failures();
    if !failures.is_empty() {
        return Err(format!("verify: {}", failures.join("; ")));
    }
    let mut digest = Sha256::new();
    let mut rows = 0u64;
    for table in &verification.tables {
        digest.update(table.table.as_bytes());
        digest.update([0]);
        digest.update(table.dest_sha256.as_bytes());
        digest.update(table.dest_rows.to_le_bytes());
        rows += table.dest_rows;
    }
    let store = open_store(&out).await?;
    let head = migration_head(&store).await?;
    let fold = store
        .checkpoint(
            3,
            Duration::from_millis(100),
            crate::storage::DrainBudget::fixed(Duration::from_millis(250)),
        )
        .await
        .map_err(|error| format!("fold the compacted copy: {error}"))?;
    if let Some(error) = fold.error {
        return Err(format!("fold the compacted copy: {error}"));
    }
    drop(store);
    Ok(Compacted {
        source_set_bytes: copy.source_set_bytes,
        verify: DbVerifySummary {
            tables: verification.tables.len() as u64,
            rows,
            digest: format!("{:x}", digest.finalize()),
        },
        migration_head: head,
    })
}
