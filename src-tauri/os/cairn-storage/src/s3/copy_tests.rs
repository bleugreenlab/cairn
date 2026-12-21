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
    assert_eq!(
        mock.copy_ranges(),
        [
            "bytes=0-5242879",
            "bytes=5242880-10485759",
            "bytes=10485760-11534335"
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

#[tokio::test]
async fn multipart_copy_aborts_on_part_or_completion_failure() {
    let mock = MockS3::start().await;
    let backend = mock.backend(S3Options {
        copy_threshold: 4,
        ..MockS3::small_part_options()
    });
    mock.insert("src", &b"bytes"[..], crate::testing::now());
    for (dst, faults) in [
        (
            "part-failed",
            Faults {
                copy_part_error_body: true,
                ..Faults::default()
            },
        ),
        (
            "complete-failed",
            Faults {
                fail_complete: true,
                ..Faults::default()
            },
        ),
    ] {
        mock.set_faults(faults);
        assert!(backend.copy("src", dst).await.is_err());
        assert_eq!(ops(&mock).last(), Some(&Op::AbortMultipart));
        assert_eq!(mock.open_uploads(), 0);
        assert!(mock.object(dst).is_none());
    }
}

#[tokio::test]
async fn copy_at_the_threshold_stays_single_and_missing_source_does_not_write() {
    let mock = MockS3::start().await;
    let backend = mock.backend(S3Options {
        copy_threshold: 5,
        ..MockS3::small_part_options()
    });
    mock.insert("src", &b"bytes"[..], crate::testing::now());
    backend.copy("src", "dst").await.unwrap();
    assert!(backend
        .copy("absent", "unused")
        .await
        .unwrap_err()
        .is_not_found());
    assert_eq!(ops(&mock), [Op::Head, Op::Copy, Op::Head, Op::HeadBucket]);
}

#[tokio::test]
async fn adaptive_geometry_fits_the_application_ceiling() {
    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    let geometry = backend.multipart_geometry(MAX_OBJECT).unwrap();
    assert_eq!(geometry.part_count(), 10_000);
    let final_size = geometry.part_length(10_000).unwrap();
    assert!((1..geometry.part_size()).contains(&final_size));
    assert_eq!(geometry.part_size() * 9_999 + final_size, MAX_OBJECT);
    assert_eq!(geometry.part_length(0), None);
    assert_eq!(geometry.part_length(10_001), None);
    assert!(backend.multipart_geometry(MAX_OBJECT + 1).is_err());
}

#[tokio::test]
async fn staging_parts_are_observed_in_number_order_across_pages() {
    use crate::signing::S3RequestSigner;

    let mock = MockS3::start().await;
    let backend = mock.backend(MockS3::small_part_options());
    let id = backend.create_multipart("stage").await.unwrap();
    let part_size = 5 * 1024 * 1024;
    let geometry = backend.multipart_geometry(part_size + 1).unwrap();
    let signer = crate::signing::StaticCredentialsSigner::new("test-access", "test-secret", None);
    let client = &backend.client;
    for (number, bytes) in [(2, vec![2]), (1, vec![1; part_size as usize])] {
        let request = backend
            .upload_part_request(
                "stage",
                &id,
                geometry,
                number,
                None,
                Duration::from_secs(60),
            )
            .unwrap();
        let signed = signer.presign_url(&request).await.unwrap();
        let response = client
            .put(signed.expose().unwrap().clone())
            .header("content-length", bytes.len())
            .body(bytes)
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
    }
    let parts = backend.list_multipart_parts("stage", &id).await.unwrap();
    assert_eq!(
        parts
            .iter()
            .map(|part| part.part_number)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(
        parts.iter().map(|part| part.size).collect::<Vec<_>>(),
        [part_size, 1]
    );
    assert_eq!(
        ops(&mock).iter().filter(|op| **op == Op::ListParts).count(),
        2
    );
    backend
        .complete_multipart("stage", &id, &parts)
        .await
        .unwrap();
    assert_eq!(mock.object("stage").unwrap().last(), Some(&2));
    assert_eq!(mock.open_uploads(), 0);
}
