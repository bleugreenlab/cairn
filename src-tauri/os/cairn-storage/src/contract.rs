use crate::backend::*;
use crate::file::FileBackend;
use crate::keys::blob_key;
use crate::local_cas::LocalCasBackend;
use crate::testing::{MemoryBackend, MockS3};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn range(start: u64, end: u64) -> ByteRange {
    ByteRange::new(start, end).unwrap()
}

async fn drain(stream: ByteStream) -> Result<Bytes, StorageError> {
    let mut stream = stream;
    let mut bytes = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(bytes.freeze())
}

async fn contract(backend: &dyn BlobBackend, plant: &dyn Fn(&str, Bytes)) {
    assert!(backend.head("c/absent").await.unwrap().is_none());
    assert!(backend.get_bytes("c/absent").await.unwrap().is_none());
    assert!(backend.get_stream("c/absent").await.unwrap().is_none());
    assert!(backend
        .get_range("c/absent", range(0, 0))
        .await
        .unwrap()
        .is_none());
    backend.delete("c/absent").await.unwrap();

    backend
        .put_bytes("c/a", Bytes::from_static(b"hello world"))
        .await
        .unwrap();
    assert_eq!(backend.head("c/a").await.unwrap().unwrap().length, 11);
    assert_eq!(
        backend.get_bytes("c/a").await.unwrap().unwrap(),
        "hello world"
    );
    let streamed = backend.get_stream("c/a").await.unwrap().unwrap();
    assert_eq!(drain(streamed).await.unwrap(), "hello world");
    assert_eq!(
        backend
            .get_range("c/a", range(6, 10))
            .await
            .unwrap()
            .unwrap(),
        "world"
    );
    assert!(matches!(
        backend.get_range("c/a", range(6, 11)).await,
        Err(StorageError::Protocol("range length"))
    ));
    backend
        .put_bytes("c/a", Bytes::from_static(b"replaced"))
        .await
        .unwrap();
    assert_eq!(backend.get_bytes("c/a").await.unwrap().unwrap(), "replaced");

    let short: ByteStream = Box::pin(futures_util::stream::once(async {
        Ok(Bytes::from_static(b"abc"))
    }));
    assert!(matches!(
        backend.put_stream("c/short", short, Some(4)).await,
        Err(StorageError::InvalidInput("declared length"))
    ));
    assert!(backend.head("c/short").await.unwrap().is_none());

    backend.delete("c/a").await.unwrap();
    assert!(backend.head("c/a").await.unwrap().is_none());
    backend.delete("c/a").await.unwrap();

    for n in [3, 1, 5, 2, 4] {
        backend
            .put_bytes(&format!("c/l/{n}"), Bytes::from(vec![0; n]))
            .await
            .unwrap();
    }
    backend
        .put_bytes("c/lx", Bytes::from_static(b"outside"))
        .await
        .unwrap();
    let mut listed = Vec::new();
    let mut token = None;
    loop {
        let page = backend
            .list_prefix("c/l/", token.as_ref(), 2)
            .await
            .unwrap();
        assert!(page.entries.len() <= 2);
        listed.extend(
            page.entries
                .iter()
                .map(|entry| (entry.key.clone(), entry.meta.length)),
        );
        match page.next_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert_eq!(
        listed,
        (1..=5)
            .map(|n| (format!("c/l/{n}"), n as u64))
            .collect::<Vec<_>>()
    );

    let good = blob_key(&hash(b"content")).unwrap();
    assert!(matches!(
        backend.put_bytes(&good, Bytes::from_static(b"other")).await,
        Err(StorageError::Integrity)
    ));
    assert!(backend.head(&good).await.unwrap().is_none());
    backend
        .put_bytes(&good, Bytes::from_static(b"content"))
        .await
        .unwrap();
    let streamed = backend.get_stream(&good).await.unwrap().unwrap();
    assert_eq!(drain(streamed).await.unwrap(), "content");

    let fresh = blob_key(&hash(b"batch")).unwrap();
    let batch_item = (fresh.clone(), Bytes::from_static(b"batch"));
    assert!(matches!(
        backend
            .put_bytes_batch(vec![
                batch_item.clone(),
                (good.clone(), Bytes::from_static(b"wrong")),
            ])
            .await,
        Err(StorageError::Integrity)
    ));
    assert!(backend.head(&fresh).await.unwrap().is_none());
    assert_eq!(backend.get_bytes(&good).await.unwrap().unwrap(), "content");
    assert!(matches!(
        backend
            .put_bytes_batch(vec![
                batch_item.clone(),
                ("c/l/1".into(), Bytes::from_static(b"first")),
                ("c/l/1".into(), Bytes::from_static(b"second")),
            ])
            .await,
        Err(StorageError::InvalidInput("conflicting batch key"))
    ));
    assert!(backend.head(&fresh).await.unwrap().is_none());
    assert_eq!(backend.head("c/l/1").await.unwrap().unwrap().length, 1);
    backend
        .put_bytes_batch(vec![
            batch_item.clone(),
            batch_item,
            ("c/l/1".into(), Bytes::from_static(b"replaced")),
        ])
        .await
        .unwrap();
    assert_eq!(backend.get_bytes(&fresh).await.unwrap().unwrap(), "batch");
    assert_eq!(
        backend.get_bytes("c/l/1").await.unwrap().unwrap(),
        "replaced"
    );

    let rotten = blob_key(&hash(b"pristine")).unwrap();
    plant(&rotten, Bytes::from_static(b"pristinE"));
    let streamed = backend.get_stream(&rotten).await.unwrap().unwrap();
    assert!(matches!(
        drain(streamed).await,
        Err(StorageError::Integrity)
    ));

    let missing = backend.copy("c/absent", "c/dst").await.unwrap_err();
    assert!(missing.is_not_found(), "{missing:?}");
    assert!(backend.head("c/dst").await.unwrap().is_none());
    backend
        .put_bytes("c/src", Bytes::from_static(b"copied bytes"))
        .await
        .unwrap();
    backend
        .put_bytes("c/dst", Bytes::from_static(b"old"))
        .await
        .unwrap();
    backend.copy("c/src", "c/dst").await.unwrap();
    assert_eq!(
        backend.get_bytes("c/dst").await.unwrap().unwrap(),
        "copied bytes"
    );
    assert_eq!(
        backend.get_bytes("c/src").await.unwrap().unwrap(),
        "copied bytes"
    );
    backend.copy("c/src", "c/other/dst").await.unwrap();
    assert_eq!(
        backend.get_bytes("c/other/dst").await.unwrap().unwrap(),
        "copied bytes"
    );
}

#[tokio::test]
async fn memory_backend_keeps_the_contract() {
    let backend = MemoryBackend::new();
    let planted = backend.clone();
    contract(backend.as_ref(), &|key, bytes| planted.insert(key, bytes)).await;
}

#[tokio::test]
async fn s3_backend_keeps_the_contract() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    contract(&backend, &|key, bytes| {
        mock.insert(key, bytes, crate::testing::now())
    })
    .await;
}

#[tokio::test]
async fn file_backend_keeps_the_contract() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    let backend = FileBackend::new(root.clone());
    contract(&backend, &|key, bytes| {
        let path = root.join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    })
    .await;
}

#[tokio::test]
async fn local_cas_backend_keeps_the_contract() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    let backend = LocalCasBackend::new(root.clone());
    contract(&backend, &|key, bytes| {
        let path = root.join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    })
    .await;
}

#[tokio::test]
async fn local_cas_reopens_and_pages_packed_streamed_and_legacy_objects() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bucket-blobs");
    let legacy = blob_key(&hash(b"old")).unwrap();
    let packed = blob_key(&hash(b"packed")).unwrap();
    let streamed = blob_key(&hash(b"streamed")).unwrap();
    let large_bytes = Bytes::from(vec![0x42; 64 * 1024 + 1]);
    let large = blob_key(&hash(&large_bytes)).unwrap();
    FileBackend::new(root.clone())
        .put_bytes(&legacy, Bytes::from_static(b"old"))
        .await
        .unwrap();

    let backend = LocalCasBackend::new(root.clone());
    let small = vec![
        (legacy.clone(), Bytes::from_static(b"old")),
        (packed.clone(), Bytes::from_static(b"packed")),
    ];
    backend.put_bytes_batch(small.clone()).await.unwrap();
    backend.put_bytes_batch(small).await.unwrap();
    backend.put_bytes(&large, large_bytes).await.unwrap();
    backend.copy(&packed, "staging/upload").await.unwrap();
    backend
        .put_stream(
            &streamed,
            Box::pin(futures_util::stream::once(async {
                Ok(Bytes::from_static(b"streamed"))
            })),
            Some(8),
        )
        .await
        .unwrap();
    assert!(root.join(&legacy).is_file());
    assert!(root.join(&streamed).is_file());
    assert!(root.join(&large).is_file());
    assert!(!root.join(&packed).exists());
    drop(backend);

    let backend = LocalCasBackend::new(root.clone());
    assert_eq!(backend.get_bytes(&packed).await.unwrap().unwrap(), "packed");
    assert_eq!(
        backend
            .get_range(&packed, range(1, 3))
            .await
            .unwrap()
            .unwrap(),
        "ack"
    );
    assert!(matches!(
        backend.get_range(&packed, range(0, 6)).await,
        Err(StorageError::Protocol("range length"))
    ));
    assert_eq!(
        backend.get_bytes("staging/upload").await.unwrap().unwrap(),
        "packed"
    );

    let duplicate = root.join(&packed);
    std::fs::create_dir_all(duplicate.parent().unwrap()).unwrap();
    std::fs::write(duplicate, b"fallen").unwrap();
    let mut expected = vec![
        legacy.clone(),
        packed.clone(),
        streamed.clone(),
        large,
        "staging/upload".to_owned(),
    ];
    expected.sort();
    let mut token = None;
    for key in expected {
        let page = backend.list_prefix("", token.as_ref(), 1).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].key, key);
        token = page.next_token;
    }
    assert!(token.is_none());
    let deletes = [packed.clone(), legacy.clone()];
    backend.delete_batch(&deletes).await.unwrap();
    backend.delete_batch(&deletes).await.unwrap();
    drop(backend);

    let backend = LocalCasBackend::new(root.clone());
    assert!(backend.get_bytes(&packed).await.unwrap().is_none());
    assert!(backend.get_bytes(&legacy).await.unwrap().is_none());
    assert!(!root.join(&packed).exists());
    assert!(backend.head(".small-cas/small-blobs.db").await.is_err());
}
