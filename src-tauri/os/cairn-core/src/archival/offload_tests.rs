use super::*;
use crate::archival::rewrite::testsupport::migrated_test_db;
use crate::storage::compress;
use cairn_db::turso::Value as SqlValue;

async fn seed_blob_rows(db: &LocalDb, count: usize) -> Vec<String> {
    let mut hashes = Vec::new();
    for n in 0..count {
        let bytes = format!("segment {n} ").repeat(40).into_bytes();
        let hash = content_hash(&bytes);
        db.execute(
            "INSERT INTO archival_blobs(hash, content, created_at) VALUES (?1, ?2, 1)",
            (hash.clone(), SqlValue::Blob(compress(&bytes).unwrap())),
        )
        .await
        .unwrap();
        hashes.push(hash);
    }
    hashes
}

/// A row whose bytes do not hash to its key is left in place, and the pass
/// carries on past it.
#[tokio::test]
async fn a_corrupt_blob_row_is_left_and_passed_over() {
    let db = migrated_test_db("offload-corrupt.db").await;
    let good = seed_blob_rows(&db, 3).await;
    let bad = "0".repeat(64);
    db.execute(
        "INSERT INTO archival_blobs(hash, content, created_at) VALUES (?1, ?2, 1)",
        (
            bad.clone(),
            SqlValue::Blob(compress(b"not these bytes").unwrap()),
        ),
    )
    .await
    .unwrap();
    let report = run_offload_pass(&db, OffloadBudget::PRODUCTION).await;
    assert!(report.error.is_none(), "{report}");
    assert_eq!(
        (report.blobs_moved, report.blobs_skipped),
        (3, 1),
        "{report}"
    );
    assert_eq!(report.remaining_blobs, Some(1));
    let left: Vec<String> = db
        .query_all("SELECT hash FROM archival_blobs", (), |row| row.text(0))
        .await
        .unwrap();
    assert_eq!(left, vec![bad]);
    for hash in good {
        assert!(db
            .content_store()
            .unwrap()
            .get(&hash)
            .await
            .unwrap()
            .is_some());
    }
    // The phase reached its end, so the next pass starts over and retries it.
    let saved = progress::load(&db, progress::OFFLOAD_BLOBS).await.unwrap();
    assert_eq!(saved.cursor, None);
}
