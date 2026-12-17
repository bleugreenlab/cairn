use super::*;
use crate::storage::content_store::{content_hash, ContentStore};
use crate::storage::FileContentStore;
use cairn_storage::testing::{MemoryBackend, MockS3};
use cairn_storage::tiered::TieredContentStore;
use std::sync::atomic::Ordering;

const TEST: MigrateBudget = MigrateBudget {
    pass_time: Duration::from_secs(3600),
    concurrency: 2,
    batch_objects: 2,
    batch_bytes: u64::MAX,
    read_bytes_per_sec: 0,
    pause_between_batches: Duration::ZERO,
    chunk_bytes: 7,
    batch_time: Duration::from_secs(3600),
    floor_bytes_per_sec: 1,
};

struct Fixture {
    _dir: tempfile::TempDir,
    db: LocalDb,
    root: PathBuf,
    remote: Arc<MemoryBackend>,
    archive: RemoteArchive,
}

async fn archive_over(
    base: &Path,
    root: &Path,
    backend: Arc<dyn cairn_storage::backend::BlobBackend>,
) -> RemoteArchive {
    let tiered = TieredContentStore::open(backend, base.join("blob-cache"), 1 << 20)
        .await
        .unwrap();
    RemoteArchive::new(
        tiered,
        Some(FileContentStore::open_existing(root)),
        "test".into(),
        None,
    )
}

async fn fixture<B: AsRef<[u8]>>(objects: &[B]) -> (Fixture, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let root = base.join("archive");
    let legacy = FileContentStore::open(&root);
    let mut hashes = Vec::new();
    for bytes in objects {
        let bytes = bytes.as_ref();
        let hash = content_hash(bytes);
        legacy.put(&hash, bytes).await.unwrap();
        hashes.push(hash);
    }
    hashes.sort();
    let db = LocalDb::open_migrated_without_archive_for_test(base.join("cairn.db"))
        .await
        .unwrap();
    let remote = MemoryBackend::new();
    let archive = archive_over(&base, &root, remote.clone()).await;
    (
        Fixture {
            _dir: dir,
            db,
            root,
            remote,
            archive,
        },
        hashes,
    )
}

fn object_path(root: &Path, hash: &str) -> PathBuf {
    root.join("objects").join(&hash[..2]).join(hash)
}

async fn cursor(db: &LocalDb) -> Option<String> {
    progress::load(db, progress::REMOTE_MIGRATION)
        .await
        .unwrap()
        .cursor
}

fn objects(n: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| format!("object number {i}, long enough to chunk").into_bytes())
        .collect()
}

async fn reads_back(f: &Fixture, hashes: &[String], all: &[Vec<u8>]) {
    for bytes in all {
        let hash = content_hash(bytes);
        assert!(hashes.contains(&hash));
        assert_eq!(
            f.archive.get(&hash).await.unwrap().as_deref(),
            Some(&bytes[..])
        );
    }
}

#[tokio::test]
async fn a_pass_moves_every_object_and_unlinks_only_what_the_remote_holds() {
    let all = objects(5);
    let refs: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
    let (f, hashes) = fixture(&refs).await;
    reads_back(&f, &hashes, &all).await;

    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!(report.halted, None, "{report}");
    assert_eq!(report.migrated, 5);
    assert!(report.walk_completed && report.settled);
    assert_eq!(report.remaining_objects, Some(0));
    let total: u64 = all.iter().map(|bytes| bytes.len() as u64).sum();
    assert_eq!(report.bytes_freed, total);
    for hash in &hashes {
        assert!(!object_path(&f.root, hash).exists());
        assert!(
            !f.root.join("objects").join(&hash[..2]).exists(),
            "empty fan-out removed"
        );
        assert!(f
            .remote
            .object(&f.archive.object_key(hash).unwrap())
            .is_some());
    }
    assert!(
        f.root.join(ARCHIVE_MARKER).is_file(),
        "the archive itself stays"
    );
    reads_back(&f, &hashes, &all).await;

    let stored = status(&f.db).await.unwrap().unwrap();
    assert_eq!(stored.objects_migrated, 5);
    assert_eq!(stored.bytes_uploaded, total as i64);
    assert_eq!(stored.remaining_objects, Some(0));
    assert!(stored.completed_at.is_some());
    assert_eq!(stored.last_halt, None);
    assert_eq!(cursor(&f.db).await, None, "a finished walk starts over");

    let again = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert!(again.settled && again.migrated == 0, "{again}");
    assert_eq!(
        status(&f.db).await.unwrap().unwrap().completed_at,
        stored.completed_at
    );
}

#[tokio::test]
async fn a_halted_pass_resumes_after_its_cursor() {
    let all = objects(5);
    let refs: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
    let (f, hashes) = fixture(&refs).await;
    let budget = MigrateBudget {
        batch_objects: 1,
        ..TEST
    };
    *f.remote.fail_puts_after.lock().unwrap() = Some(2);
    let report = run_migration_pass(&f.db, &f.archive, budget).await;
    assert_eq!(report.migrated, 2, "{report}");
    assert!(report.halted.as_deref().unwrap().contains(&hashes[2]));
    assert_eq!(cursor(&f.db).await.as_deref(), Some(hashes[1].as_str()));
    assert!(object_path(&f.root, &hashes[2]).is_file());
    // Half moved, half local: every object still reads.
    reads_back(&f, &hashes, &all).await;
    let stored = status(&f.db).await.unwrap().unwrap();
    assert!(stored.last_halt.is_some());
    assert_eq!(stored.remaining_objects, Some(3));

    *f.remote.fail_puts_after.lock().unwrap() = None;
    let heads = f.remote.heads.load(Ordering::SeqCst);
    let report = run_migration_pass(&f.db, &f.archive, budget).await;
    assert_eq!(report.migrated, 3, "{report}");
    assert_eq!(
        f.remote.heads.load(Ordering::SeqCst) - heads,
        6,
        "only the objects after the cursor are checked"
    );
    assert!(report.settled);
    assert_eq!(status(&f.db).await.unwrap().unwrap().last_halt, None);
    reads_back(&f, &hashes, &all).await;
}

#[tokio::test]
async fn a_remote_copy_of_the_right_length_is_not_uploaded_again() {
    let (f, hashes) = fixture(&[&b"present"[..], &b"wrong length"[..]]).await;
    let present = content_hash(b"present");
    let wrong = content_hash(b"wrong length");
    f.remote
        .insert(&f.archive.object_key(&present).unwrap(), &b"present"[..]);
    f.remote
        .insert(&f.archive.object_key(&wrong).unwrap(), &b"short"[..]);
    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!((report.already_remote, report.migrated), (1, 1), "{report}");
    assert_eq!(f.remote.puts.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.remote
            .object(&f.archive.object_key(&wrong).unwrap())
            .unwrap(),
        &b"wrong length"[..]
    );
    for hash in &hashes {
        assert!(!object_path(&f.root, hash).exists());
    }
    assert_eq!(
        status(&f.db).await.unwrap().unwrap().objects_already_remote,
        1
    );
}

/// A key holding other bytes of the same length is not proof: the file is
/// unlinked only after its own bytes replace them.
#[tokio::test]
async fn a_same_length_remote_object_with_other_bytes_is_overwritten_first() {
    let (f, hashes) = fixture(&[b"present"]).await;
    let key = f.archive.object_key(&hashes[0]).unwrap();
    f.remote.insert(&key, &b"presenX"[..]);
    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!((report.migrated, report.already_remote), (1, 0), "{report}");
    assert_eq!(f.remote.object(&key).unwrap(), &b"present"[..]);
    assert!(!object_path(&f.root, &hashes[0]).exists());
    assert_eq!(
        f.archive.get(&hashes[0]).await.unwrap().unwrap(),
        b"present"
    );
}

/// An early object's fault stops the batch there: the healthy objects
/// after it, some of them prepared concurrently, are neither unlinked nor
/// counted, and the next pass moves everything.
#[tokio::test]
async fn an_early_halt_unlinks_nothing_after_it() {
    let all = objects(6);
    let refs: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
    let (f, hashes) = fixture(&refs).await;
    let budget = MigrateBudget {
        batch_objects: 6,
        concurrency: 2,
        ..TEST
    };
    f.remote
        .offline_keys
        .lock()
        .unwrap()
        .insert(f.archive.object_key(&hashes[0]).unwrap());
    let report = run_migration_pass(&f.db, &f.archive, budget).await;
    assert!(report.halted.is_some(), "{report}");
    assert_eq!((report.migrated, report.already_remote), (0, 0));
    for hash in &hashes {
        assert!(object_path(&f.root, hash).is_file(), "{hash} kept");
    }
    assert_eq!(cursor(&f.db).await, None);
    assert_eq!(status(&f.db).await.unwrap().unwrap().objects_migrated, 0);

    f.remote.offline_keys.lock().unwrap().clear();
    let report = run_migration_pass(&f.db, &f.archive, budget).await;
    assert_eq!(report.migrated + report.already_remote, 6, "{report}");
    assert!(report.settled);
    reads_back(&f, &hashes, &all).await;
}

/// A transfer that outlasts the batch's bound is cancelled, so the permit is
/// released on time, and nothing of it is unlinked.
#[tokio::test]
async fn a_batch_past_its_time_bound_stops_and_keeps_the_file() {
    let (f, hashes) = fixture(&[b"slow"]).await;
    *f.remote.put_delay.lock().unwrap() = Duration::from_secs(30);
    let budget = MigrateBudget {
        batch_time: Duration::from_millis(100),
        floor_bytes_per_sec: u64::MAX,
        ..TEST
    };
    let started = Instant::now();
    let report = run_migration_pass(&f.db, &f.archive, budget).await;
    assert!(started.elapsed() < Duration::from_secs(10), "{report}");
    assert!(
        report.halted.as_deref().unwrap().contains("time bound"),
        "{report}"
    );
    assert!(object_path(&f.root, &hashes[0]).is_file());
    assert_eq!(cursor(&f.db).await, None);
}

/// A batch started just before the pass deadline stops at that deadline,
/// not at its own longer bound, as a pause rather than a fault, and unlinks
/// nothing it had not committed.
#[tokio::test]
async fn the_pass_deadline_caps_a_batch_and_pauses() {
    let (f, hashes) = fixture(&[b"late"]).await;
    *f.remote.put_delay.lock().unwrap() = Duration::from_secs(30);
    let budget = MigrateBudget {
        pass_time: Duration::from_millis(200),
        ..TEST
    };
    let started = Instant::now();
    let report = run_migration_pass(&f.db, &f.archive, budget).await;
    assert!(started.elapsed() < Duration::from_secs(10), "{report}");
    assert!(report.paused && report.halted.is_none(), "{report}");
    assert!(object_path(&f.root, &hashes[0]).is_file());
    assert_eq!(cursor(&f.db).await, None);
    assert_eq!(status(&f.db).await.unwrap().unwrap().last_halt, None);
}

#[tokio::test]
async fn a_corrupt_file_is_kept_byte_for_byte_and_the_walk_still_completes() {
    let all = objects(3);
    let refs: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
    let (f, hashes) = fixture(&refs).await;
    let rotten = object_path(&f.root, &hashes[1]);
    std::fs::write(&rotten, b"bit rot").unwrap();
    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!(report.migrated, 2, "{report}");
    assert_eq!(report.corrupt, vec![hashes[1].clone()]);
    assert!(report.walk_completed && report.settled);
    assert_eq!(std::fs::read(&rotten).unwrap(), b"bit rot");
    let stored = status(&f.db).await.unwrap().unwrap();
    assert_eq!(stored.corrupt_objects, 1);
    assert_eq!(stored.remaining_objects, Some(1));
    assert!(stored.completed_at.is_some());
}

#[tokio::test]
async fn a_remote_fault_halts_before_the_object_and_unlinks_nothing() {
    type Switch = fn(&MemoryBackend, bool);
    let faults: [(&str, Switch); 4] = [
        ("ambiguous", |r, on| {
            r.ambiguous_put.store(on, Ordering::SeqCst)
        }),
        ("offline", |r, on| r.offline.store(on, Ordering::SeqCst)),
        ("signing", |r, on| {
            r.refuse_signing.store(on, Ordering::SeqCst)
        }),
        ("5xx", |r, on| r.server_error.store(on, Ordering::SeqCst)),
    ];
    for (name, switch) in faults {
        let (f, hashes) = fixture(&[b"one"]).await;
        switch(&f.remote, true);
        let report = run_migration_pass(&f.db, &f.archive, TEST).await;
        assert!(report.halted.is_some(), "{name}: {report}");
        assert!(!report.walk_completed, "{name}");
        assert!(object_path(&f.root, &hashes[0]).is_file(), "{name}");
        assert_eq!(cursor(&f.db).await, None, "{name}");
        switch(&f.remote, false);
        let report = run_migration_pass(&f.db, &f.archive, TEST).await;
        assert_eq!(report.migrated, 1, "{name}: {report}");
        assert!(!object_path(&f.root, &hashes[0]).exists(), "{name}");
    }
}

#[tokio::test]
async fn an_upload_the_remote_does_not_confirm_keeps_the_file() {
    let (f, hashes) = fixture(&[b"lost"]).await;
    f.remote.drop_puts.store(true, Ordering::SeqCst);
    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!(report.failed.len(), 1, "{report}");
    assert!(report.walk_completed && !report.settled);
    assert!(object_path(&f.root, &hashes[0]).is_file());
    let stored = status(&f.db).await.unwrap().unwrap();
    assert_eq!((stored.failed_objects, stored.completed_at), (1, None));

    f.remote.drop_puts.store(false, Ordering::SeqCst);
    *f.remote.head_length_override.lock().unwrap() = Some(1);
    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert!(report.failed[0].1.contains("reports 1 bytes"), "{report}");
    assert!(object_path(&f.root, &hashes[0]).is_file());

    // That upload did land; the next walk confirms it and only then unlinks.
    *f.remote.head_length_override.lock().unwrap() = None;
    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!(report.already_remote, 1, "{report}");
    assert!(!object_path(&f.root, &hashes[0]).exists());
    assert!(report.settled);
}

#[tokio::test]
async fn entries_that_are_not_objects_are_never_touched() {
    let (f, hashes) = fixture(&[b"real"]).await;
    let objects = f.root.join("objects");
    let fanout = objects.join(&hashes[0][..2]);
    let elsewhere = f.root.parent().unwrap().join("elsewhere");
    std::fs::write(&elsewhere, b"real").unwrap();
    let link_name = format!("{}{}", &hashes[0][..2], "1".repeat(62));
    let short = format!("{}{}", &hashes[0][..2], "2".repeat(61));
    let upper = format!("{}{}", &hashes[0][..2], "A".repeat(62));
    let misplaced = format!("ff{}", "3".repeat(62));
    let dir_name = format!("{}{}", &hashes[0][..2], "4".repeat(62));
    std::fs::write(f.root.join("tmp/inflight"), b"x").unwrap();
    std::fs::create_dir_all(objects.join("zz")).unwrap();
    std::fs::write(objects.join("zz").join("5".repeat(64)), b"x").unwrap();
    std::fs::write(fanout.join(&short), b"x").unwrap();
    std::fs::write(fanout.join(&upper), b"x").unwrap();
    std::fs::write(fanout.join(&misplaced), b"x").unwrap();
    std::fs::create_dir(fanout.join(&dir_name)).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&elsewhere, fanout.join(&link_name)).unwrap();

    let report = run_migration_pass(&f.db, &f.archive, TEST).await;
    assert_eq!(report.migrated, 1, "{report}");
    for kept in [&short, &upper, &misplaced, &dir_name] {
        assert!(fanout.join(kept).symlink_metadata().is_ok(), "{kept}");
    }
    #[cfg(unix)]
    assert!(fanout.join(&link_name).symlink_metadata().is_ok());
    assert!(f.root.join("tmp/inflight").exists());
    assert!(objects.join("zz").join("5".repeat(64)).exists());
    assert_eq!(std::fs::read(&elsewhere).unwrap(), b"real");
    assert!(report.foreign >= 5, "{report}");
    assert_eq!(report.remaining_objects, Some(0));
}

#[tokio::test]
async fn the_drain_is_spawned_only_over_a_file_archive_and_switched_on() {
    let (f, _) = fixture::<&[u8]>(&[]).await;
    let with_legacy = Arc::new(f.archive);
    let dir = tempfile::tempdir().unwrap();
    let without = Arc::new(RemoteArchive::new(
        TieredContentStore::open(
            MemoryBackend::new(),
            dir.path().canonicalize().unwrap().join("blob-cache"),
            0,
        )
        .await
        .unwrap(),
        None,
        "test".into(),
        None,
    ));
    assert!(!should_spawn(None, None));
    assert!(!should_spawn(Some(&without), None));
    assert!(!should_spawn(Some(&with_legacy), Some("off")));
    assert!(should_spawn(Some(&with_legacy), None));
}

/// The real transport end to end: a multipart and a single upload through
/// `S3Backend`, confirmed by HEAD, unlinked, and read back.
#[tokio::test]
async fn objects_drain_through_s3_including_multipart() {
    let large: Vec<u8> = (0..6 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let (f, hashes) = fixture(&[large.as_slice(), b"small".as_slice()]).await;
    let s3 = MockS3::start().await;
    let backend = s3.backend(cairn_storage::s3::S3Options {
        multipart_threshold: 1024 * 1024,
        retry_base: Duration::ZERO,
        ..Default::default()
    });
    let base = f.root.parent().unwrap().to_path_buf();
    let archive = archive_over(&base.join("s3"), &f.root, Arc::new(backend)).await;
    let budget = MigrateBudget {
        chunk_bytes: 1024 * 1024,
        ..TEST
    };
    let report = run_migration_pass(&f.db, &archive, budget).await;
    assert_eq!(report.migrated, 2, "{report}");
    assert!(s3
        .requests()
        .iter()
        .any(|(method, path)| method == "POST" && path.contains("uploads")));
    assert_eq!(s3.open_uploads(), 0);
    for hash in &hashes {
        assert!(!object_path(&f.root, hash).exists());
        assert!(s3.object(&archive.object_key(hash).unwrap()).is_some());
    }
    assert_eq!(
        archive.get(&content_hash(&large)).await.unwrap().unwrap(),
        large
    );
    assert_eq!(
        archive.get(&content_hash(b"small")).await.unwrap().unwrap(),
        b"small"
    );
}
