//! Official vectors are copied verbatim from the AWS S3 API Reference pages
//! "Examples: Signature Calculations" (sig-v4-header-based-auth.html) and
//! "Authenticating Requests: Using Query Parameters" (sigv4-query-string-auth.html)
//! under https://docs.aws.amazon.com/AmazonS3/latest/API/. Those URLs now
//! redirect to the API Reference root, so the published text was read from the
//! Internet Archive's unmodified captures of the official pages:
//! web.archive.org/web/20250102090230id_/…/sig-v4-header-based-auth.html and
//! web.archive.org/web/20250104061234id_/…/sigv4-query-string-auth.html.
//! The credentials are AWS's published example keys, not real ones.
use super::*;
use reqwest::header::HeaderName;
use static_assertions::assert_not_impl_any;

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn at(rfc3339: &str) -> SystemTime {
    DateTime::parse_from_rfc3339(rfc3339).unwrap().into()
}

fn may_24_2013() -> SystemTime {
    at("2013-05-24T00:00:00Z")
}

fn creds() -> SigningCredentials<'static> {
    SigningCredentials::new(ACCESS_KEY, SECRET_KEY, None).unwrap()
}

fn request(
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
    payload: &str,
) -> SignableS3Request {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.append(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    SignableS3Request {
        method,
        url: Url::parse(url).unwrap(),
        region: "us-east-1".into(),
        headers: map,
        payload_sha256: payload.into(),
        payload_len: 0,
        signing_time: may_24_2013(),
    }
}

/// Checks every published step: canonical request, its hash in the string to
/// sign, the signature, and the final Authorization header.
fn assert_official(request: &SignableS3Request, canonical: &str, hash: &str, signature: &str) {
    let prepared = prepare_headers(&creds(), request).unwrap();
    assert_eq!(prepared.canonical_request, canonical);
    assert_eq!(
        prepared.string_to_sign(),
        format!("AWS4-HMAC-SHA256\n20130524T000000Z\n20130524/us-east-1/s3/aws4_request\n{hash}")
    );
    assert_eq!(prepared.signature(SECRET_KEY), signature);
    let headers = sign_request_with(&creds(), request).unwrap().into_headers();
    assert_eq!(
        headers["authorization"],
        format!(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders={},Signature={signature}",
            prepared.signed_headers
        )
    );
    assert!(headers["authorization"].is_sensitive());
    assert_eq!(headers["x-amz-date"], "20130524T000000Z");
    assert_eq!(
        headers["x-amz-content-sha256"],
        request.payload_sha256.as_str()
    );
}

#[test]
fn official_get_object_with_range() {
    // The published request writes "Range: bytes=0-9 " with a trailing space.
    let request = request(
        Method::GET,
        "https://examplebucket.s3.amazonaws.com/test.txt",
        &[("range", "bytes=0-9 ")],
        EMPTY_SHA256,
    );
    assert_official(
        &request,
        "GET\n/test.txt\n\nhost:examplebucket.s3.amazonaws.com\nrange:bytes=0-9\nx-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nx-amz-date:20130524T000000Z\n\nhost;range;x-amz-content-sha256;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972",
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
    );
}

#[test]
fn official_put_object() {
    let payload = hex(&Sha256::digest(b"Welcome to Amazon S3."));
    assert_eq!(
        payload,
        "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"
    );
    let key = crate::keys::encode_key("test$file.text").unwrap();
    let request = request(
        Method::PUT,
        &format!("https://examplebucket.s3.amazonaws.com/{key}"),
        &[
            ("date", "Fri, 24 May 2013 00:00:00 GMT"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
        ],
        &payload,
    );
    assert_official(
        &request,
        "PUT\n/test%24file.text\n\ndate:Fri, 24 May 2013 00:00:00 GMT\nhost:examplebucket.s3.amazonaws.com\nx-amz-content-sha256:44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072\nx-amz-date:20130524T000000Z\nx-amz-storage-class:REDUCED_REDUNDANCY\n\ndate;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class\n44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072",
        "9e0e90d9c76de8fa5b200d8c849cd5b8dc7a3be3951ddb7f6a76b4158342019d",
        "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd",
    );
}

#[test]
fn official_get_bucket_lifecycle() {
    let request = request(
        Method::GET,
        "https://examplebucket.s3.amazonaws.com/?lifecycle",
        &[],
        EMPTY_SHA256,
    );
    assert_official(
        &request,
        "GET\n/\nlifecycle=\nhost:examplebucket.s3.amazonaws.com\nx-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nx-amz-date:20130524T000000Z\n\nhost;x-amz-content-sha256;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "9766c798316ff2757b517bc739a67f6213b4ab36dd5da2f94eaebf79c77395ca",
        "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
    );
}

#[test]
fn official_list_objects() {
    let request = request(
        Method::GET,
        "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J",
        &[],
        EMPTY_SHA256,
    );
    assert_official(
        &request,
        "GET\n/\nmax-keys=2&prefix=J\nhost:examplebucket.s3.amazonaws.com\nx-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nx-amz-date:20130524T000000Z\n\nhost;x-amz-content-sha256;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "df57d21db20da04d7fa30298dd4488ba3a2b47ca3a489c74750e0f1e7df1b9b7",
        "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
    );
}

#[test]
fn official_presigned_get_at_the_algorithm_layer() {
    let url = Url::parse("https://examplebucket.s3.amazonaws.com/test.txt").unwrap();
    let (signed, prepared) = presign_unchecked(
        &creds(),
        &Method::GET,
        &url,
        "us-east-1",
        may_24_2013(),
        86400,
    )
    .unwrap();
    assert_eq!(
        prepared.canonical_request,
        "GET\n/test.txt\nX-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\nhost:examplebucket.s3.amazonaws.com\n\nhost\nUNSIGNED-PAYLOAD"
    );
    assert_eq!(
        prepared.string_to_sign(),
        "AWS4-HMAC-SHA256\n20130524T000000Z\n20130524/us-east-1/s3/aws4_request\n3bfa292879f6447bbcda7001decf97f4a54dc650c8942174ae0a9121cf58ad04"
    );
    assert_eq!(
        prepared.signature(SECRET_KEY),
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
    );
    assert_eq!(
        signed.as_str(),
        "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
    );
    // The public capability refuses the published 24-hour lifetime.
    let public = PresignS3Request {
        method: Method::GET,
        url,
        region: "us-east-1".into(),
        signing_time: may_24_2013(),
        ttl: Duration::from_secs(86400),
    };
    assert_eq!(
        presign_url_with(&creds(), &public).err(),
        Some(SignerError::InvalidTtl)
    );
}

#[test]
fn official_session_token_is_encoded_and_signed_in_the_query() {
    // AWS publishes this token's query encoding but no signature for it.
    let published = "IQoJb3JpZ2luX2VjEMv%2F%2F%2F%2F%2F%2F%2F%2F%2F%2FwEaCXVzLWVhc3QtMSJGMEQCIBSUbVdj9YGs2g0HkHsOHFdkwOozjARSKHL987NhhOC8AiBPepRU1obMvIbGU0T%2BWphFPgK%2Fqpxaf5Snvm5M57XFkCqlAgjz%2F%2F%2F%2F%2F%2F%2F%2F%2F%2F8BEAAaDDQ3MjM4NTU0NDY2MCIM83pULBe5%2F%2BNm1GZBKvkBVslSaJVgwSef7SsoZCJlfJ56weYl3QCwEGr2F4BmCZZyFpmWEYzWnhNK1AnHMj5nkfKlKBx30XAT5PZGVrmq4Vkn9ewlXQy1Iu3QJRi9Tdod8Ef9%2FyajTaUGh76%2BF5u5a4O115jwultOQiKomVwO318CO4l8lv%2F3HhMOkpdanMXn%2B4PY8lvM8RgnzSu90jOUpGXEOAo%2F6G8OqlMim3%2BZmaQmasn4VYRvESEd7O72QGZ3%2BvDnDVnss0lSYjlv8PP7IujnvhZRnj0WoeOyMe1lL0wTG%2Fa9usH5hE52w%2FYUJccOn0OaZuyROuVsRV4Q70sbWQhUvYUt%2B0tUMKzm8vsFOp4BaNZFqobbjtb36Y92v%2Bx5kY6i0s8QE886jJtUWMP5ldMziClGx3p0mN5dzsYlM3GyiJ%2FO1mWkPQDwg3mtSpOA9oeeuAMPTA7qMqy9RNuTKBDSx9EW27wvPzBum3SJhEfxv48euadKgrIX3Z79ruQFSQOc9LUrDjR%2B4SoWAJqK%2BGX8Q3vPSjsLxhqhEMWd6U4TXcM7ku3gxMbzqfT8NDg%3D";
    let token = String::from_utf8(percent_decode(published).unwrap()).unwrap();
    let creds = SigningCredentials::new(ACCESS_KEY, SECRET_KEY, Some(&token)).unwrap();
    let url = Url::parse("https://examplebucket.s3.us-east-1.amazonaws.com/test.txt").unwrap();
    let (signed, prepared) = presign_unchecked(
        &creds,
        &Method::GET,
        &url,
        "us-east-1",
        may_24_2013(),
        86400,
    )
    .unwrap();
    let canonical_query = prepared.canonical_request.lines().nth(2).unwrap();
    assert!(canonical_query.contains(&format!(
        "&X-Amz-Expires=86400&X-Amz-Security-Token={published}&X-Amz-SignedHeaders=host"
    )));
    assert!(signed
        .as_str()
        .contains(&format!("X-Amz-Security-Token={published}&")));
}

#[test]
fn session_token_header_is_signed_and_sensitive() {
    let creds =
        SigningCredentials::new(ACCESS_KEY, SECRET_KEY, Some("session/token+value=")).unwrap();
    let request = request(
        Method::GET,
        "http://s3.bglab.lan:9000/cairn/a",
        &[],
        EMPTY_SHA256,
    );
    let prepared = prepare_headers(&creds, &request).unwrap();
    assert!(prepared
        .canonical_request
        .contains("\nx-amz-security-token:session/token+value=\n"));
    assert_eq!(
        prepared.signed_headers,
        "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
    );
    let headers = sign_request_with(&creds, &request).unwrap().into_headers();
    assert!(headers["x-amz-security-token"].is_sensitive());
    assert_eq!(headers["x-amz-security-token"], "session/token+value=");
}

#[test]
fn host_binds_port_and_both_bucket_styles() {
    let host = |url: &str| target(&Url::parse(url).unwrap()).unwrap().1;
    assert_eq!(
        host("http://s3.bglab.lan:9000/cairn/k"),
        "s3.bglab.lan:9000"
    );
    assert_eq!(
        host("http://cairn.s3.bglab.lan:9000/k"),
        "cairn.s3.bglab.lan:9000"
    );
    assert_eq!(host("https://s3.example.com:443/b/k"), "s3.example.com");
    assert_eq!(host("http://127.0.0.1:80/b/k"), "127.0.0.1");
    assert_eq!(host("http://[::1]:9000/b/k"), "[::1]:9000");
    let path_style = prepare_headers(
        &creds(),
        &request(
            Method::GET,
            "http://s3.bglab.lan:9000/cairn/k",
            &[],
            EMPTY_SHA256,
        ),
    )
    .unwrap();
    let virtual_style = prepare_headers(
        &creds(),
        &request(
            Method::GET,
            "http://cairn.s3.bglab.lan:9000/k",
            &[],
            EMPTY_SHA256,
        ),
    )
    .unwrap();
    assert!(path_style
        .canonical_request
        .starts_with("GET\n/cairn/k\n\nhost:s3.bglab.lan:9000\n"));
    assert!(virtual_style
        .canonical_request
        .starts_with("GET\n/k\n\nhost:cairn.s3.bglab.lan:9000\n"));
    assert_ne!(
        path_style.signature(SECRET_KEY),
        virtual_style.signature(SECRET_KEY)
    );
}

#[test]
fn object_paths_are_signed_exactly_once_encoded() {
    let key = crate::keys::encode_key("雪/a b+c%d?e#f=g&h").unwrap();
    assert_eq!(key, "%E9%9B%AA/a%20b%2Bc%25d%3Fe%23f%3Dg%26h");
    let mut url = Url::parse("http://s3.bglab.lan:9000/").unwrap();
    url.set_path(&format!("/cairn/{key}"));
    let (path, _) = target(&url).unwrap();
    assert_eq!(path, format!("/cairn/{key}"));
    for bad in [
        "http://h/a+b",
        "http://h/a$b",
        "http://h/a%2fb",
        "http://h/a%zzb",
        "http://h/a%2",
    ] {
        assert_eq!(
            target(&Url::parse(bad).unwrap()),
            Err(SignerError::InvalidRequest("URL path encoding")),
            "{bad}"
        );
    }
    for bad in ["http://user:pw@h/a", "http://h/a#frag", "ftp://h/a"] {
        assert!(target(&Url::parse(bad).unwrap()).is_err(), "{bad}");
    }
}

#[test]
fn query_is_canonicalized_with_duplicates_and_empties() {
    let pairs = canonical_query(Some("prefix=a/b%20c&b=2&a=1&a=&a&uploads=&k=%e9%9b%aa")).unwrap();
    assert_eq!(
        join_query(pairs),
        "a=&a=&a=1&b=2&k=%E9%9B%AA&prefix=a%2Fb%20c&uploads="
    );
    assert_eq!(canonical_query(Some("")).unwrap(), vec![]);
    assert_eq!(
        canonical_query(Some("a=b+c")),
        Err(SignerError::InvalidRequest("ambiguous '+' in query"))
    );
    assert!(canonical_query(Some("a=%zz")).is_err());
    assert!(canonical_query(Some("a=%2")).is_err());
    assert!(canonical_query(Some("a=1&&b=2")).is_err());
    assert!(canonical_query(Some("X-Amz-Signature=00")).is_err());
    assert!(canonical_query(Some("x-amz-credential=a")).is_err());
}

#[test]
fn headers_are_trimmed_collapsed_and_combined() {
    let request = request(
        Method::PUT,
        "http://s3.bglab.lan:9000/cairn/k",
        &[
            ("x-amz-meta-a", "  one   two\tthree  "),
            ("x-amz-meta-b", "x"),
            ("x-amz-meta-b", " y "),
            ("content-type", "text/plain"),
        ],
        EMPTY_SHA256,
    );
    let prepared = prepare_headers(&creds(), &request).unwrap();
    assert!(prepared
        .canonical_request
        .contains("\nx-amz-meta-a:one two three\nx-amz-meta-b:x,y\n"));
    assert_eq!(
        prepared.signed_headers,
        "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-meta-a;x-amz-meta-b"
    );
}

#[test]
fn contradictory_or_malformed_requests_are_refused() {
    for name in DERIVED_HEADERS {
        let request = request(Method::GET, "http://h/b/k", &[(name, "x")], EMPTY_SHA256);
        assert_eq!(
            sign_request_with(&creds(), &request).err(),
            Some(SignerError::InvalidRequest("derived header supplied")),
            "{name}"
        );
    }
    for payload in [
        "",
        "E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855",
        "abc",
        UNSIGNED_PAYLOAD,
    ] {
        let request = request(Method::PUT, "http://h/b/k", &[], payload);
        assert_eq!(
            sign_request_with(&creds(), &request).err(),
            Some(SignerError::InvalidRequest("payload hash"))
        );
    }
    let mut bad_region = request(Method::GET, "http://h/b/k", &[], EMPTY_SHA256);
    bad_region.region = "us east/1".into();
    assert!(sign_request_with(&creds(), &bad_region).is_err());
    let mut early = request(Method::GET, "http://h/b/k", &[], EMPTY_SHA256);
    early.signing_time = SystemTime::UNIX_EPOCH - Duration::from_secs(1);
    assert!(sign_request_with(&creds(), &early).is_err());
    let patch = request(Method::PATCH, "http://h/b/k", &[], EMPTY_SHA256);
    assert!(sign_request_with(&creds(), &patch).is_err());
    for (id, secret) in [
        ("", SECRET_KEY),
        ("AK/ID", SECRET_KEY),
        ("AK ID", SECRET_KEY),
        (ACCESS_KEY, ""),
    ] {
        assert!(SigningCredentials::new(id, secret, None).is_err());
    }
    assert!(SigningCredentials::new(ACCESS_KEY, SECRET_KEY, Some("")).is_err());
    assert!(SigningCredentials::new(ACCESS_KEY, SECRET_KEY, Some("line\nbreak")).is_err());
}

#[test]
fn expiry_counts_from_the_signed_whole_second() {
    let request = PresignS3Request {
        method: Method::GET,
        url: Url::parse("http://s3.bglab.lan:9000/cairn/k").unwrap(),
        region: "bglab".into(),
        signing_time: at("2026-12-05T12:00:00.750Z"),
        ttl: Duration::from_secs(60),
    };
    let url = presign_url_with(&creds(), &request).unwrap();
    let signed_at = at("2026-12-05T12:00:00Z");
    assert_eq!(url.expires_at(), signed_at + Duration::from_secs(60));
    let exposed = url.expose_at(signed_at + Duration::from_secs(59)).unwrap();
    assert!(exposed
        .query()
        .unwrap()
        .contains("X-Amz-Date=20261205T120000Z&X-Amz-Expires=60&"));
    assert_eq!(
        url.expose_at(signed_at + Duration::from_secs(60)).err(),
        Some(SignerError::Expired)
    );
    // The X-Amz-Date the URL carries must match the claimed signing time.
    let raw = exposed.clone();
    assert!(PresignedUrl::new(raw.clone(), signed_at, Duration::from_secs(60)).is_ok());
    assert!(PresignedUrl::new(
        raw,
        signed_at + Duration::from_secs(1),
        Duration::from_secs(60)
    )
    .is_err());
}

assert_not_impl_any!(SigningCredentials<'static>: std::fmt::Debug, std::fmt::Display, Clone, serde::Serialize);
assert_not_impl_any!(StaticCredentialsSigner: std::fmt::Debug, std::fmt::Display, Clone, serde::Serialize);
