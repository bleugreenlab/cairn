//! Copy, HEAD and DELETE against the stateful mock, by the requests they make.
use super::*;
use crate::testing::{Faults, MockS3, Op};

fn ops(mock: &MockS3) -> Vec<Op> {
    mock.operations().into_iter().map(|(op, _)| op).collect()
}

#[tokio::test]
async fn a_small_copy_is_one_copy_object() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    mock.insert("dir/src key+", &b"bytes"[..], crate::testing::now());
    backend.copy("dir/src key+", "dst").await.unwrap();
    assert_eq!(mock.object("dst").unwrap(), "bytes");
    assert_eq!(ops(&mock), [Op::Head, Op::Copy]);
    assert_eq!(mock.written_keys(), ["dst"]);
}

#[tokio::test]
async fn a_large_copy_is_a_multipart_part_copy() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    let bytes: Vec<u8> = (0..11 * 1024 * 1024).map(|n| (n % 251) as u8).collect();
    mock.insert("src", bytes.clone(), crate::testing::now());
    backend.copy("src", "dst").await.unwrap();
    assert_eq!(mock.object("dst").unwrap(), bytes);
    assert_eq!(
        ops(&mock),
        [
            Op::Head,
            Op::CreateMultipart,
            Op::UploadPartCopy,
            Op::UploadPartCopy,
            Op::UploadPartCopy,
            Op::CompleteMultipart,
        ]
    );
    assert_eq!(mock.open_uploads(), 0);
}

#[tokio::test]
async fn a_copy_answered_200_with_an_error_body_fails() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    mock.insert("src", &b"bytes"[..], crate::testing::now());
    mock.set_faults(Faults {
        copy_error_body: true,
        ..Faults::default()
    });
    assert!(matches!(
        backend.copy("src", "dst").await,
        Err(StorageError::Protocol("copy error"))
    ));
    assert!(mock.object("dst").is_none());
}

#[tokio::test]
async fn a_source_gone_after_its_head_is_not_found() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    // The CopyObject itself answers 404 NoSuchKey.
    let source = backend.copy_source("absent").unwrap();
    let error = backend.copy_whole("dst", source).await.unwrap_err();
    assert!(error.is_not_found(), "{error:?}");
}

#[tokio::test]
async fn head_of_a_missing_object_confirms_the_bucket_and_writes_nothing() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    assert!(backend.head("absent").await.unwrap().is_none());
    assert_eq!(ops(&mock), [Op::Head, Op::HeadBucket]);
}

#[tokio::test]
async fn deleting_a_missing_object_succeeds() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    backend.delete("absent").await.unwrap();
    assert_eq!(ops(&mock), [Op::Delete]);
}

#[tokio::test]
async fn the_copy_threshold_is_bounded_by_copy_object() {
    let mock = MockS3::start().await;
    for copy_threshold in [0, 5 * 1024 * 1024 * 1024 + 1] {
        let options = S3Options {
            copy_threshold,
            ..S3Options::default()
        };
        assert!(S3Backend::new(
            mock.endpoint().clone(),
            crate::testing::BUCKET.into(),
            crate::testing::REGION.into(),
            true,
            Arc::new(crate::signing::StaticCredentialsSigner::new(
                "test-access",
                "test-secret",
                None
            )),
            options,
        )
        .is_err());
    }
}
