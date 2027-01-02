use std::path::PathBuf;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Arc;

use async_trait::async_trait;
use sha2::{Digest, Sha256};

#[cfg(any(test, feature = "test-utils"))]
use crate::storage::LocalDb;
use crate::storage::{DbResult, RowExt, TrackedConnection};
use crate::turso::Value;

pub use cairn_codec::transfer::frame_pack;

pub(crate) fn unframe_pack(bytes: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    cairn_codec::transfer::unframe_pack(bytes).ok()
}

pub fn content_hash(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

mod file;
pub use file::{CacheContentStore, CacheEntry, FileContentStore, ARCHIVE_MARKER, CACHE_MARKER};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ContentStoreError {
    #[error("archive offline: {}", path.display())]
    Offline { path: PathBuf },
    #[error("content store io: {0}")]
    Io(String),
    #[error("{0}")]
    Remote(String),
}

#[async_trait]
pub trait ContentStore: Send + Sync {
    fn local_root(&self) -> Option<&std::path::Path> {
        None
    }

    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError>;
    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AttachmentStoreError {
    #[error("{0}")]
    Backend(String),
    #[error("{0}")]
    Object(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachmentDeletion {
    pub version_retained: bool,
}

// WHY: callers hold `lock` across every other call for a hash, so a cache fill, an
// upload and a deletion of the same bytes never interleave.
#[async_trait]
pub trait AttachmentStore: Send + Sync {
    fn location(&self) -> &str;
    async fn lock(&self, hash: &str) -> tokio::sync::OwnedMutexGuard<()>;
    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError>;
    async fn put_verified(&self, hash: &str, bytes: Vec<u8>) -> Result<(), AttachmentStoreError>;
    async fn delete(&self, hash: &str) -> Result<AttachmentDeletion, AttachmentStoreError>;
    async fn finish_journal(&self);
}

const INLINE_REFERENCE_PROBES: &[(&str, &str)] = &[
    (
        "attachments.content_hash",
        "SELECT 1 FROM attachments WHERE content_hash = ?1 AND removed_at IS NULL LIMIT 1",
    ),
    (
        "image_refs.content_hash",
        "SELECT 1 FROM image_refs i WHERE i.content_hash = ?1
         AND NOT EXISTS (
             SELECT 1 FROM attachments a
             WHERE a.project_id = i.project_id
               AND a.scope = CASE WHEN i.issue_number = 0 THEN 'project' ELSE 'issue' END
               AND a.scope_key = CASE WHEN i.issue_number = 0 THEN '' ELSE CAST(i.issue_number AS TEXT) END
               AND a.ordinal = i.ordinal
               AND a.kind = 'image'
               AND a.content_hash = i.content_hash
               AND a.removed_at IS NOT NULL
         ) LIMIT 1",
    ),
];

pub async fn has_live_content_reference(conn: &TrackedConnection, hash: &str) -> DbResult<bool> {
    for (_, probe) in INLINE_REFERENCE_PROBES {
        if conn.query(probe, (hash,)).await?.next().await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn put_inline_content(
    conn: &TrackedConnection,
    hash: &str,
    bytes: &[u8],
) -> DbResult<()> {
    conn.execute(
        "INSERT OR IGNORE INTO cas_cache(hash, content, fetched_at, managed)
         VALUES (?1, ?2, unixepoch(), 1)",
        (hash, Value::Blob(bytes.to_vec())),
    )
    .await?;
    Ok(())
}

pub async fn get_inline_content(conn: &TrackedConnection, hash: &str) -> DbResult<Option<Vec<u8>>> {
    let mut rows = conn
        .query("SELECT content FROM cas_cache WHERE hash = ?1", (hash,))
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_blob(0),
        None => Ok(None),
    }
}

pub async fn delete_inline_content(conn: &TrackedConnection, hash: &str) -> DbResult<bool> {
    Ok(conn
        .execute("DELETE FROM cas_cache WHERE hash = ?1", (hash,))
        .await?
        > 0)
}

#[cfg(any(test, feature = "test-utils"))]
impl LocalDb {
    pub async fn get_content(&self, hash: &str) -> Result<Option<Vec<u8>>, String> {
        let hash = hash.to_owned();
        self.read(move |conn| Box::pin(async move { get_inline_content(conn, &hash).await }))
            .await
            .map_err(|error| error.to_string())
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Default)]
pub struct InMemoryContentStore {
    inner: Arc<tokio::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>>,
}

#[cfg(any(test, feature = "test-utils"))]
impl InMemoryContentStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn contains(&self, hash: &str) -> bool {
        self.inner.lock().await.contains_key(hash)
    }

    pub async fn len(&self) -> usize {
        self.inner.lock().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.inner.lock().await.is_empty()
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[async_trait]
impl ContentStore for InMemoryContentStore {
    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
        self.inner
            .lock()
            .await
            .insert(hash.to_string(), bytes.to_vec());
        Ok(())
    }

    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        Ok(self.inner.lock().await.get(hash).cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn migrated_inline_cas_schema_has_a_classified_inventory_and_indexed_probes() {
        use std::collections::BTreeSet;

        let db = crate::storage::migrated_test_db("cas-inventory.db").await;
        const NOT_INLINE_REFERENCES: &[&str] = &[
            "archival_blobs.hash",
            "attachment_objects.hash",
            "box_setups.approval_keys_digest",
            "bucket_blobs.sha256",
            "bucket_objects.sha256",
            "bucket_projection_pins.sha256",
            "bucket_uploads.sha256",
            "cas_cache.hash",
            "check_compile_holds.input_hash",
            "check_lane_adoptions.input_hashes",
            "check_main_filtered_receipts.input_hash",
            "check_main_filtered_receipts.tree_hash",
            "check_main_filtered_receipts.verdict_environment_hash",
            "check_main_promotions.input_hash",
            "check_main_promotions.tree_hash",
            "check_main_promotions.verdict_environment_hash",
            "check_requests.input_hash",
            "check_requests.reuse_environment_hash",
            "check_requests.tree_hash",
            "check_result_cache.input_hash",
            "check_result_cache.tree_hash",
            "check_result_cache.verdict_environment_hash",
            "check_result_commit_aliases.input_hash",
            "check_result_commit_aliases.tree_hash",
            "check_result_observations.input_hash",
            "check_result_observations.tree_hash",
            "check_result_observations.verdict_environment_hash",
            "check_result_workspace_aliases.input_hash",
            "check_result_workspace_aliases.tree_hash",
            "check_transport_owners.digest",
            "check_transport_payloads.digest",
            "check_transport_pins.digest",
            "compile_facts.tree_hash",
            "execution_history.pack_hash",
            "executor_enrollment_grants.setup_image_digest",
            "executor_enrollment_grants.token_hash",
            "executor_enrollments.credential_hash",
            "executor_enrollments.previous_credential_hash",
            "executor_enrollments.remote_pending_credential_hash",
            "executor_enrollments.superseded_credential_hash",
            "history_tier.content_hash",
            "inference_generated_profiles.profile_digest",
            "inference_generated_profiles.surface_digest",
            "inference_generation_replacements.profile_digest",
            "inference_generation_replacements.surface_digest",
            "inference_generations.draft_digest",
            "inference_generations.profile_surface_digest",
            "inference_pin_moves.candidate_digest",
            "inference_pin_moves.profile_digest",
            "inference_pin_moves.surface_digest",
            "inference_verifications.profile_digest",
            "instinct_shadow_predictions.tree_hash",
            "merge_attempt_events.intent_digest_sha256",
            "node_scratch_blob_pins.sha256",
            "node_scratch_blob_refs.sha256",
            "node_scratches.manifest_blob_sha256",
            "node_scratches.manifest_digest",
            "project_config_boot_observations.config_digest",
            "queue_comparisons.archive_hash",
            "queue_comparisons.text_hash_a",
            "queue_comparisons.text_hash_b",
            "queue_placements.archive_hash",
            "recipe_option_sets.candidates_hash",
            "recipe_resolutions.candidates_hash",
            "request_scratch_snapshot_blobs.manifest_digest",
            "request_scratch_snapshot_blobs.sha256",
            "resource_embeddings.text_hash",
            "security_key_ceremonies.client_data_hash",
            "security_key_effect_claims.client_data_hash",
            "security_key_proofs.client_data_hash",
            "security_keys.attestation_chain_sha256",
            "served_api_clients.key_hash",
            "skill_launch_lookups.input_hash",
            "snapshot_skill_prompts.sha256",
            "tenet_launch_lookups.input_hash",
            "thread_services.source_hash",
            "thread_store_imports.file_hash",
            "token_forecast_labels.text_hash",
            "upstream_contribution_acts.body_sha256",
            "upstream_contribution_acts.title_sha256",
            "workflow_call.prompt_hash",
            "workflow_journal.prompt_hash",
            "write_replay_ledger.input_digest",
        ];
        let actual: BTreeSet<_> = db
            .query_all(
                "SELECT s.name || '.' || c.name
                 FROM sqlite_schema s JOIN pragma_table_xinfo(s.name) c
                 WHERE s.type = 'table' AND
                   (c.name LIKE '%hash%' OR c.name LIKE '%digest%' OR c.name LIKE '%sha256%')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .into_iter()
            .collect();
        let expected: BTreeSet<_> = NOT_INLINE_REFERENCES
            .iter()
            .copied()
            .chain(INLINE_REFERENCE_PROBES.iter().map(|(column, _)| *column))
            .map(str::to_owned)
            .collect();
        assert_eq!(
            actual.difference(&expected).collect::<Vec<_>>(),
            Vec::<&String>::new(),
            "classify new hash/digest columns before they can be reclaimed",
        );
        assert_eq!(actual, expected, "remove stale inventory entries");

        let foreign_keys = db
            .query_all(
                "SELECT s.name || '.' || f.\"from\"
                 FROM sqlite_schema s JOIN pragma_foreign_key_list(s.name) f
                 WHERE s.type = 'table' AND f.\"table\" = 'cas_cache'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert!(
            foreign_keys.is_empty(),
            "classify CAS foreign keys: {foreign_keys:?}"
        );

        for ((_, probe), indexes) in INLINE_REFERENCE_PROBES.iter().zip([
            &["idx_attachments_hash"][..],
            &[
                "idx_image_refs_content_hash",
                "sqlite_autoindex_attachments_1",
            ][..],
        ]) {
            let plan = db
                .query_all(format!("EXPLAIN QUERY PLAN {probe}"), ("test",), |row| {
                    row.text(3)
                })
                .await
                .unwrap();
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN")),
                "{plan:?}"
            );
            for index in indexes {
                assert!(
                    plan.iter()
                        .any(|line| line.starts_with("SEARCH") && line.contains(index)),
                    "{index} not used in {plan:?}",
                );
            }
        }
    }

    #[test]
    fn pack_framing_round_trips() {
        let pack = b"the-pack-bytes".to_vec();
        let idx = b"idx".to_vec();
        let framed = frame_pack(&pack, &idx);
        assert_eq!(unframe_pack(&framed), Some((pack, idx)));
        assert_eq!(
            content_hash(&framed),
            content_hash(&frame_pack(b"the-pack-bytes", b"idx"))
        );
    }

    #[test]
    fn unframe_rejects_truncated_or_corrupt_objects() {
        assert_eq!(unframe_pack(&[]), None);
        assert_eq!(unframe_pack(&[1, 2, 3]), None);
        let mut bad = 100u64.to_le_bytes().to_vec();
        bad.extend_from_slice(b"short");
        assert_eq!(unframe_pack(&bad), None);
    }

    #[test]
    fn empty_pack_and_idx_round_trip() {
        let framed = frame_pack(&[], &[]);
        assert_eq!(unframe_pack(&framed), Some((Vec::new(), Vec::new())));
    }
}
