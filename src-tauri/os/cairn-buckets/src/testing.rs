use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_storage::backend::{ByteStream, Payload};
use cairn_storage::signing::{presign_url_with, PresignS3Request, SigningCredentials};
pub use cairn_storage::testing::MockS3;
use sha2::{Digest, Sha256};

use super::{BucketBlobStore, Transfer, PRESIGN_TTL_SECS};

pub fn file_store(root: std::path::PathBuf) -> BucketBlobStore {
    BucketBlobStore::over(
        Arc::new(cairn_storage::file::FileBackend::new(root)),
        "buckets/",
    )
}

pub const ACCESS_KEY_ID: &str = "AKIDBUCKETTICKETTEST";
const SECRET_ACCESS_KEY: &str = "bucket-ticket-test-secret-access-key";

pub fn presigned(method: &'static str, key: &str) -> Transfer {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let url = presign_url_with(
        &SigningCredentials::new(ACCESS_KEY_ID, SECRET_ACCESS_KEY, None).unwrap(),
        &PresignS3Request {
            upload_part: None,
            method: reqwest::Method::from_bytes(method.as_bytes()).unwrap(),
            url: url::Url::parse(&format!("https://s3.bucket-tickets.test/cairn/{key}")).unwrap(),
            region: "us-east-1".into(),
            signing_time: UNIX_EPOCH + Duration::from_secs(now),
            ttl: Duration::from_secs(PRESIGN_TTL_SECS),
        },
    )
    .unwrap();
    Transfer::Presigned { method, url }
}

pub fn p(path: &str) -> cairn_common::buckets::BucketPath {
    cairn_common::buckets::BucketPath::parse(path).unwrap()
}

pub fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn stream(bytes: &[u8]) -> ByteStream {
    let bytes = Payload::copy_from_slice(bytes);
    Box::pin(futures_util::stream::once(async move { Ok(bytes) }))
}
