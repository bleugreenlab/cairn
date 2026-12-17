use super::*;
use crate::keys::blob_key;

fn backend() -> (tempfile::TempDir, FileBackend) {
    let dir = tempfile::tempdir().unwrap();
    let backend = FileBackend::new(dir.path().join("root"));
    (dir, backend)
}

/// Every file under the root, staging included, relative to it.
fn files(root: &Path) -> Vec<String> {
    fn visit(dir: &Path, root: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, root, out);
            } else {
                out.push(path.strip_prefix(root).unwrap().display().to_string());
            }
        }
    }
    let mut out = Vec::new();
    visit(root, root, &mut out);
    out.sort();
    out
}

#[tokio::test]
async fn keys_that_could_leave_the_root_are_refused() {
    let (_dir, backend) = backend();
    for key in [
        "",
        "/a",
        "a/../b",
        "..",
        "./a",
        "a//b",
        "a/",
        "a\\b",
        "a\nb",
        ".staging/x",
    ] {
        assert!(
            matches!(
                backend.put_bytes(key, Bytes::from_static(b"x")).await,
                Err(StorageError::InvalidInput("object key"))
            ),
            "{key:?}"
        );
        assert!(backend.head(key).await.is_err(), "{key:?}");
    }
    assert!(!backend.root().exists());
}

#[tokio::test]
async fn a_refused_put_leaves_no_object_and_no_staged_file() {
    let (_dir, backend) = backend();
    let short: ByteStream = Box::pin(futures_util::stream::once(async {
        Ok(Bytes::from_static(b"abc"))
    }));
    assert!(matches!(
        backend.put_stream("a/short", short, Some(4)).await,
        Err(StorageError::InvalidInput("declared length"))
    ));
    let key = blob_key(&format!("{:x}", Sha256::digest(b"content"))).unwrap();
    assert!(matches!(
        backend.put_bytes(&key, Bytes::from_static(b"other")).await,
        Err(StorageError::Integrity)
    ));
    assert_eq!(files(backend.root()), Vec::<String>::new());

    backend
        .put_bytes(&key, Bytes::from_static(b"content"))
        .await
        .unwrap();
    assert_eq!(files(backend.root()), vec![key.clone()]);
}

#[tokio::test]
async fn delete_prunes_empty_directories_and_listing_skips_staging() {
    let (_dir, backend) = backend();
    backend
        .put_bytes("a/b/c", Bytes::from_static(b"x"))
        .await
        .unwrap();
    backend
        .put_bytes("a/d", Bytes::from_static(b"y"))
        .await
        .unwrap();
    let page = backend.list_prefix("", None, 1000).await.unwrap();
    let keys: Vec<_> = page.entries.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys, ["a/b/c", "a/d"]);
    assert!(page.entries.iter().all(|e| e.last_modified.is_some()));
    backend.delete("a/b/c").await.unwrap();
    assert!(!backend.root().join("a/b").exists());
    assert!(backend.root().join("a").exists());
}

#[tokio::test]
async fn a_copy_into_a_content_key_is_verified() {
    let (_dir, backend) = backend();
    backend
        .put_bytes("plain", Bytes::from_static(b"other"))
        .await
        .unwrap();
    let key = blob_key(&format!("{:x}", Sha256::digest(b"content"))).unwrap();
    assert!(matches!(
        backend.copy("plain", &key).await,
        Err(StorageError::Integrity)
    ));
    assert!(backend.head(&key).await.unwrap().is_none());
    assert_eq!(files(backend.root()), vec!["plain".to_string()]);
}
