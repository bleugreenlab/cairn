use std::path::Path;

use bytes::Bytes;

use super::pipeline::{self, Expected};
use super::tree::{self, Index, ListedFile, TreeKeys, TreeOptions};
use super::{list_all, BackupError};
use crate::backend::BlobBackend;
use crate::testing::{Faults, MockS3, Op};

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

#[tokio::test]
async fn memory_s3_serves_the_backend_contract() {
    let s3 = MockS3::start().await;
    let backend = s3.backend(MockS3::small_part_options());
    backend
        .put_bytes("a/one", Bytes::from_static(b"one"))
        .await
        .unwrap();
    let big = noise(12 * 1024 * 1024, 1);
    backend
        .put_bytes("a/big", Bytes::from(big.clone()))
        .await
        .unwrap();
    assert!(s3.count(Op::UploadPart, "a/big") >= 3);
    assert_eq!(backend.get_bytes("a/big").await.unwrap().unwrap(), big);
    assert_eq!(backend.head("a/one").await.unwrap().unwrap().length, 3);
    assert!(backend.head("a/none").await.unwrap().is_none());
    assert!(backend.get_bytes("a/none").await.unwrap().is_none());
    for n in 0..5 {
        backend
            .put_bytes(&format!("page/{n}"), Bytes::from_static(b"x"))
            .await
            .unwrap();
    }
    let first = backend.list_prefix("page/", None, 2).await.unwrap();
    assert_eq!(first.entries.len(), 2);
    assert!(first.next_token.is_some());
    assert!(first.entries[0].last_modified.is_some());
    assert_eq!(list_all(&backend, "page/").await.unwrap().len(), 5);
    backend.delete("a/one").await.unwrap();
    assert!(s3.object("a/one").is_none());

    s3.set_faults(Faults {
        fail_upload_part: Some(2),
        ..Faults::default()
    });
    assert!(backend
        .put_bytes("a/failed", Bytes::from(big))
        .await
        .is_err());
    assert!(s3.object("a/failed").is_none());
    assert_eq!(s3.open_uploads(), 0);
}

#[tokio::test]
async fn an_unverified_manifest_is_withdrawn_and_a_malformed_one_never_counts() {
    use super::manifest::{self, committed_snapshot, DbManifest};
    let s3 = MockS3::start().await;
    let backend = s3.backend(MockS3::small_part_options());
    let manifest_value: DbManifest = serde_json::from_value(serde_json::json!({
        "format_version": 1, "kind": "cairn-db", "snapshot_id": "20261211T070509Z-0a1b2c",
        "instance_id": "i", "created_at": "t", "captured_at": "t", "cairn_version": "v",
        "migration_head": null, "compacted": true, "source_set_bytes": 1,
        "live_estimate_bytes": 1, "uncompressed_bytes": 1, "compressed_bytes": 1,
        "sha256_uncompressed": "u", "sha256_compressed": "c", "object_key": "k",
        "files": [], "verify": {"tables": 0, "rows": 0, "digest": "d"},
        "archive": {"backend": "local"}
    }))
    .unwrap();
    s3.set_faults(Faults {
        fail_get_containing: Some("manifest.json".into()),
        ..Faults::default()
    });
    let error = manifest::commit(&backend, "snap/manifest.json", &manifest_value)
        .await
        .unwrap_err();
    assert!(matches!(error, BackupError::Integrity(_)), "{error}");
    assert!(s3.object("snap/manifest.json").is_none(), "withdrawn");
    s3.set_faults(Faults::default());
    manifest::commit(&backend, "snap/manifest.json", &manifest_value)
        .await
        .unwrap();
    let stored = s3.object("snap/manifest.json").unwrap();
    assert_eq!(
        committed_snapshot(&stored).unwrap().0.as_str(),
        "20261211T070509Z-0a1b2c"
    );
    assert_eq!(committed_snapshot(b"{}"), None);
    assert_eq!(
        committed_snapshot(b"{\"format_version\":2,\"snapshot_id\":\"20261211T070509Z-0a1b2c\"}"),
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compressed_objects_round_trip_and_fail_closed() {
    let s3 = MockS3::start().await;
    let backend = s3.backend(MockS3::small_part_options());
    let data = noise(11 * 1024 * 1024, 9);
    let produced = data.clone();
    let report = pipeline::upload_compressed(&backend, "obj.zst", None, move |out| {
        for chunk in produced.chunks(100_000) {
            out.write_all(chunk)?;
        }
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(report.uncompressed_bytes, data.len() as u64);
    assert_eq!(report.sha256_uncompressed, super::sha256_hex(&data));
    let stored = s3.object("obj.zst").unwrap();
    assert_eq!(report.compressed_bytes, stored.len() as u64);
    assert_eq!(report.sha256_compressed, super::sha256_hex(&stored));
    assert!(
        s3.count(Op::UploadPart, "obj.zst") >= 2,
        "multipart was used"
    );

    let expected = Expected {
        sha256_compressed: Some(report.sha256_compressed.clone()),
        sha256_uncompressed: Some(report.sha256_uncompressed.clone()),
    };
    let (read, back) =
        pipeline::download_decompressed(&backend, "obj.zst", expected.clone(), |input| {
            let mut out = Vec::new();
            input.read_to_end(&mut out)?;
            Ok(out)
        })
        .await
        .unwrap();
    assert_eq!(read, data);
    assert_eq!(back, report);

    s3.corrupt("obj.zst");
    let error = pipeline::download_decompressed(&backend, "obj.zst", expected, |input| {
        let mut sink = Vec::new();
        let _ = input.read_to_end(&mut sink);
        Ok(())
    })
    .await
    .unwrap_err();
    assert!(
        matches!(error, BackupError::Integrity(_) | BackupError::Io(_)),
        "{error}"
    );

    let error = pipeline::upload_compressed(&backend, "broken.zst", None, move |out| {
        out.write_all(&noise(7 * 1024 * 1024, 2))?;
        Err(std::io::Error::other("the source failed"))
    })
    .await
    .unwrap_err();
    assert!(error.to_string().contains("the source failed"), "{error}");
    assert!(s3.object("broken.zst").is_none());
    assert_eq!(s3.open_uploads(), 0);
}

fn write(root: &Path, path: &str, bytes: &[u8]) {
    let target = root.join(path);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(target, bytes).unwrap();
}

fn listed(root: &Path) -> Vec<ListedFile> {
    let mut out = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                pending.push(entry.path());
                continue;
            }
            let path = entry
                .path()
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            out.push(ListedFile {
                path,
                abs: entry.path(),
                size: metadata.len(),
                mtime_ns: tree::mtime_ns(&metadata),
            });
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

fn options() -> TreeOptions {
    TreeOptions {
        large_threshold: 64 * 1024,
        segment_target: 16 * 1024,
        hash_threads: 2,
        caller_verifies_moved_mtimes: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_mtime_is_refused_unless_the_caller_verifies_it() {
    let s3 = MockS3::start().await;
    let backend = s3.backend(MockS3::small_part_options());
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let staging = temp.path().join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    write(&source, "small", &noise(3000, 1));
    write(&source, "large", &noise(200 * 1024, 2));
    let keys = TreeKeys::new("root/");
    let verified = TreeOptions {
        caller_verifies_moved_mtimes: true,
        ..options()
    };
    let upload = |files: Vec<ListedFile>, previous: Option<Index>, options: TreeOptions| {
        let (backend, keys, staging) = (&backend, &keys, &staging);
        async move {
            tree::upload_tree(
                backend,
                keys,
                files,
                previous.as_ref(),
                staging,
                options,
                None,
            )
            .await
        }
    };
    let first = upload(listed(&source), None, options()).await.unwrap();

    for path in ["small", "large"] {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(source.join(path))
            .unwrap();
        let mut touched = file.metadata().unwrap().modified().unwrap();
        let mut touch = || {
            touched += std::time::Duration::from_secs(60);
            file.set_times(std::fs::FileTimes::new().set_modified(touched))
                .unwrap();
        };
        touch();
        let files = listed(&source);
        touch();

        let error = upload(files.clone(), Some(first.index.clone()), options())
            .await
            .unwrap_err();
        assert!(
            matches!(error, BackupError::SourceChanged(_)),
            "{path}: {error}"
        );

        s3.clear_requests();
        let report = upload(files.clone(), Some(first.index.clone()), verified)
            .await
            .unwrap();
        assert_eq!(report.new_files, 0, "{path}");
        assert!(s3.written_keys().is_empty(), "{:?}", s3.requests());
        let (entry, before) = (&report.index.entries[path], &first.index.entries[path]);
        assert_eq!(
            (&entry.sha256, &entry.location),
            (&before.sha256, &before.location)
        );
        let listing = files.iter().find(|file| file.path == path).unwrap();
        assert_eq!(entry.mtime_ns, listing.mtime_ns, "{path}");
    }

    let files = listed(&source);
    write(&source, "small", &noise(2000, 1));
    let error = upload(files.clone(), Some(Index::default()), verified)
        .await
        .unwrap_err();
    assert!(matches!(error, BackupError::SourceChanged(_)), "{error}");
    std::fs::remove_file(source.join("small")).unwrap();
    let error = upload(files, Some(Index::default()), verified)
        .await
        .unwrap_err();
    assert!(matches!(error, BackupError::SourceChanged(_)), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tree_engine_uploads_only_new_content() {
    let s3 = MockS3::start().await;
    let backend = s3.backend(MockS3::small_part_options());
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let staging = temp.path().join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    for n in 0..20 {
        write(&source, &format!("ops/{n:02}"), &noise(3000, 2 * n + 10));
    }
    write(&source, "pack/big.pack", &noise(200 * 1024, 99));
    write(&source, "dup/a", b"same");
    write(&source, "dup/b", b"same");
    let keys = TreeKeys::new("root/");

    let first = tree::upload_tree(
        &backend,
        &keys,
        listed(&source),
        None,
        &staging,
        options(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(first.index.entries.len(), 23);
    assert_eq!(first.new_files, 22, "the duplicate is stored once");
    assert_eq!(
        s3.count(Op::Put, "root/blobs/") + s3.count(Op::CompleteMultipart, "root/blobs/"),
        1
    );
    assert!(
        s3.count(Op::Put, "root/segments/") >= 2,
        "small files span segments"
    );
    assert!(std::fs::read_dir(&staging).unwrap().next().is_none());

    s3.clear_requests();
    let second = tree::upload_tree(
        &backend,
        &keys,
        listed(&source),
        Some(&first.index),
        &staging,
        options(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(second.index, first.index);
    assert_eq!(second.new_files, 0);
    assert!(s3.requests().is_empty(), "{:?}", s3.requests());

    write(&source, "ops/new", &noise(3000, 1000));
    std::fs::rename(source.join("ops/00"), source.join("ops/renamed")).unwrap();
    s3.clear_requests();
    let third = tree::upload_tree(
        &backend,
        &keys,
        listed(&source),
        Some(&second.index),
        &staging,
        options(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(third.new_files, 1);
    assert_eq!(s3.written_keys().len(), 1, "{:?}", s3.requests());
    assert!(s3.written_keys()[0].starts_with("root/segments/"));
    assert_eq!(
        third.index.entries["ops/renamed"].location,
        first.index.entries["ops/00"].location
    );

    let index = Index::from_bytes(&third.index.to_bytes().unwrap()).unwrap();
    let restored = temp.path().join("restored");
    let report = tree::restore_tree(&backend, &index, &restored)
        .await
        .unwrap();
    assert_eq!(report.files, 24);
    for file in listed(&source) {
        assert_eq!(
            std::fs::read(restored.join(&file.path)).unwrap(),
            std::fs::read(&file.abs).unwrap(),
            "{}",
            file.path
        );
    }

    write(&source, "ops/01", &noise(4000, 77));
    let files = listed(&source);
    write(&source, "ops/01", &noise(5000, 78));
    let error = tree::upload_tree(
        &backend,
        &keys,
        files,
        Some(&third.index),
        &staging,
        options(),
        None,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BackupError::SourceChanged(_)), "{error}");
    assert!(std::fs::read_dir(&staging).unwrap().next().is_none());

    let referenced = third.index.referenced_keys();
    s3.insert(
        "root/blobs/sha256/ab/abandoned",
        b"x".to_vec(),
        crate::testing::now(),
    );
    let now = crate::testing::now();
    assert_eq!(
        tree::sweep_unreferenced(&backend, &keys, &referenced, now)
            .await
            .unwrap(),
        0,
        "nothing is past the grace"
    );
    let later = now + chrono::Duration::hours(25);
    let swept = tree::sweep_unreferenced(&backend, &keys, &referenced, later)
        .await
        .unwrap();
    assert!(swept >= 1);
    assert!(s3.object("root/blobs/sha256/ab/abandoned").is_none());
    for key in &referenced {
        assert!(s3.object(key).is_some(), "{key} was referenced");
    }
}
