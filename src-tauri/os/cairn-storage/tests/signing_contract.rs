//! Public contract of the signing capability, without the test-utils signer.
//!
//! The signer here borrows AWS's published example credentials per call, the
//! way a broker-backed signer would; storage never holds them.
#[cfg(test)]
mod tests {
    use cairn_storage::signing::{
        presign_url_with, sign_request_with, PresignS3Request, PresignedUrl, S3RequestSigner,
        SignableS3Request, SignedS3Headers, SignerError, SigningCredentials,
    };
    use reqwest::{header::HeaderMap, Method, Url};
    use static_assertions::{assert_impl_all, assert_not_impl_any};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
    const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    struct BorrowingSigner;

    #[async_trait::async_trait]
    impl S3RequestSigner for BorrowingSigner {
        async fn sign_request(
            &self,
            request: &SignableS3Request,
        ) -> Result<SignedS3Headers, SignerError> {
            sign_request_with(
                &SigningCredentials::new(ACCESS_KEY, SECRET_KEY, None)?,
                request,
            )
        }

        async fn presign_url(
            &self,
            request: &PresignS3Request,
        ) -> Result<PresignedUrl, SignerError> {
            presign_url_with(
                &SigningCredentials::new(ACCESS_KEY, SECRET_KEY, None)?,
                request,
            )
        }
    }

    fn signer() -> Arc<dyn S3RequestSigner> {
        Arc::new(BorrowingSigner)
    }

    async fn presign(
        method: Method,
        ttl: Duration,
        signing_time: SystemTime,
    ) -> Result<PresignedUrl, SignerError> {
        signer()
            .presign_url(&PresignS3Request {
                method,
                url: Url::parse("http://s3.bglab.lan:9000/cairn/blobs/sha256/aa/key").unwrap(),
                region: "bglab".into(),
                signing_time,
                ttl,
            })
            .await
    }

    /// 2013-05-24T00:00:00Z, the AWS examples' signing time.
    fn may_24_2013() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_369_353_600)
    }

    #[tokio::test]
    async fn injected_signer_produces_the_official_get_object_signature() {
        let mut headers = HeaderMap::new();
        headers.insert("range", "bytes=0-9".parse().unwrap());
        let request = SignableS3Request {
            method: Method::GET,
            url: Url::parse("https://examplebucket.s3.amazonaws.com/test.txt").unwrap(),
            region: "us-east-1".into(),
            headers,
            payload_sha256: EMPTY_SHA256.into(),
            payload_len: 0,
            signing_time: may_24_2013(),
        };
        let headers = signer()
            .sign_request(&request)
            .await
            .unwrap()
            .into_headers();
        assert_eq!(
        headers["authorization"],
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );
        assert!(headers["authorization"].is_sensitive());
    }

    #[tokio::test]
    async fn presign_lifetime_is_one_to_nine_hundred_whole_seconds() {
        let now = SystemTime::now();
        for ttl in [
            Duration::ZERO,
            Duration::from_secs(901),
            Duration::from_secs(86_400),
            Duration::from_millis(1_500),
            Duration::MAX,
        ] {
            assert_eq!(
                presign(Method::GET, ttl, now).await.err(),
                Some(SignerError::InvalidTtl),
                "{ttl:?}"
            );
        }
        // Expiry arithmetic is checked rather than wrapping or panicking.
        if let Some(late) =
            SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(i64::MAX as u64 - 10))
        {
            assert!(presign(Method::GET, Duration::from_secs(900), late)
                .await
                .is_err());
        }
        for method in [Method::GET, Method::HEAD, Method::PUT] {
            assert!(presign(method, Duration::from_secs(1), now).await.is_ok());
            assert!(presign(Method::GET, Duration::from_secs(900), now)
                .await
                .is_ok());
        }
        for method in [Method::POST, Method::DELETE, Method::PATCH] {
            assert!(presign(method, Duration::from_secs(60), now).await.is_err());
        }
    }

    #[tokio::test]
    async fn presigned_url_is_exposed_only_until_it_expires() {
        let live = presign(Method::PUT, Duration::from_secs(900), SystemTime::now())
            .await
            .unwrap();
        let url = live.expose().unwrap();
        assert_eq!(url.host_str(), Some("s3.bglab.lan"));
        assert_eq!(url.port(), Some(9000));
        assert_eq!(url.path(), "/cairn/blobs/sha256/aa/key");
        assert!(url
            .query()
            .unwrap()
            .contains("X-Amz-SignedHeaders=host&X-Amz-Signature="));
        assert!(live.expires_at() > SystemTime::now());

        let stale = presign(Method::GET, Duration::from_secs(900), may_24_2013())
            .await
            .unwrap();
        assert_eq!(stale.expires_at(), may_24_2013() + Duration::from_secs(900));
        assert_eq!(stale.expose().err(), Some(SignerError::Expired));
    }

    #[tokio::test]
    async fn presigned_url_constructor_validates_what_it_wraps() {
        let now = SystemTime::UNIX_EPOCH
            + Duration::from_secs(
                SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
            );
        let url = presign(Method::GET, Duration::from_secs(60), now)
            .await
            .unwrap()
            .expose()
            .unwrap()
            .clone();
        assert!(PresignedUrl::new(url.clone(), now, Duration::from_secs(60)).is_ok());
        // A broker cannot claim a different lifetime than the one it signed.
        assert!(PresignedUrl::new(url.clone(), now, Duration::from_secs(61)).is_err());
        assert_eq!(
            PresignedUrl::new(url.clone(), now, Duration::from_secs(901)).err(),
            Some(SignerError::InvalidTtl)
        );
        let unsigned = Url::parse("http://s3.bglab.lan:9000/cairn/key").unwrap();
        assert!(PresignedUrl::new(unsigned, now, Duration::from_secs(60)).is_err());
        let mut doubled = url.clone();
        doubled.set_query(Some(&format!(
            "{}&X-Amz-Signature={}",
            url.query().unwrap(),
            "0".repeat(64)
        )));
        assert!(PresignedUrl::new(doubled, now, Duration::from_secs(60)).is_err());
    }

    assert_impl_all!(Arc<dyn S3RequestSigner>: Send, Sync, Clone);
    assert_impl_all!(PresignedUrl: Send, Sync);
    assert_not_impl_any!(
        PresignedUrl: std::fmt::Debug,
        std::fmt::Display,
        Clone,
        serde::Serialize,
        serde::de::DeserializeOwned,
        Into<String>,
        Into<Url>,
        AsRef<str>,
        AsRef<Url>
    );
    assert_not_impl_any!(
        SignedS3Headers: std::fmt::Debug,
        std::fmt::Display,
        Clone,
        serde::Serialize,
        serde::de::DeserializeOwned
    );
}
