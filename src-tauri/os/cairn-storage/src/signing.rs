//! AWS Signature Version 4 for S3, without custody of credentials.
//!
//! Storage never owns an access key. A caller injects an [`S3RequestSigner`];
//! the credential broker's `broker::slot::s3_signer` (in cairn-core)
//! implements it by checking the exact request origin, resolving a secret slot
//! through its standing grant, and calling the pure helpers here with borrowed
//! [`SigningCredentials`] for the duration of one call. The grant check reads
//! the database, so the trait is async. The only key-owning signer,
//! `StaticCredentialsSigner`, exists under
//! `cfg(any(test, feature = "test-utils"))`.
//!
//! The signed description is the request that is sent. Host comes from the URL
//! (including a non-default port and a virtual-hosted bucket label), the
//! canonical path is the URL's own already-encoded path, and the signer derives
//! `host`, `x-amz-date`, `x-amz-content-sha256` and `x-amz-security-token`
//! itself, refusing caller-supplied copies that could contradict them. Object
//! paths are never re-encoded or normalized: S3 signs the path exactly once
//! encoded, so a path holding anything other than unreserved bytes, `/` and
//! uppercase `%XX` escapes is refused rather than guessed at.
use crate::keys::percent_encode;
use chrono::{DateTime, Datelike, Utc};
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use reqwest::{Method, Url};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const SERVICE: &str = "s3";
/// Payload hash for presigned URLs, whose body is unknown when signing.
/// Header-signed requests always hash their exact body instead.
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// Longest lifetime a [`PresignedUrl`] may carry.
pub const MAX_PRESIGN_TTL: Duration = Duration::from_secs(900);
/// Headers the signer derives from the request; a caller may not supply them.
const DERIVED_HEADERS: [&str; 5] = [
    "host",
    "authorization",
    "x-amz-date",
    "x-amz-content-sha256",
    "x-amz-security-token",
];

/// Signing failures. Messages never carry URLs, header values or credentials.
///
/// `Unavailable` and `Denied` carry the signer's own sentence (the credential
/// store's reason, or the broker's one refusal), so an operator can tell a
/// refused grant from a remote 403. The signer authors it and never puts a
/// URL, header or credential in it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SignerError {
    #[error("invalid signing request: {0}")]
    InvalidRequest(&'static str),
    #[error("presigned URL lifetime must be 1 to 900 whole seconds")]
    InvalidTtl,
    #[error("presigned URL has expired")]
    Expired,
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Denied(String),
}

/// Signs S3 requests on behalf of storage. Implementations decide whether the
/// exact request may be signed; storage holds only this capability.
#[async_trait::async_trait]
pub trait S3RequestSigner: Send + Sync {
    async fn sign_request(
        &self,
        request: &SignableS3Request,
    ) -> Result<SignedS3Headers, SignerError>;
    async fn presign_url(&self, request: &PresignS3Request) -> Result<PresignedUrl, SignerError>;
}

/// The final request as it will be transmitted.
///
/// `headers` holds every header to be sent besides those the signer derives;
/// all of them are signed. `payload_sha256` is the lowercase hex SHA-256 of the
/// exact body bytes; unsigned payloads are refused. `payload_len` is that
/// body's length, which is not signed (`Content-Length` is added after
/// signing) and is only reported to the signer for its accounting.
pub struct SignableS3Request {
    pub method: Method,
    pub url: Url,
    pub region: String,
    pub headers: HeaderMap,
    pub payload_sha256: String,
    pub payload_len: u64,
    pub signing_time: SystemTime,
}

/// A presigning request for one exact object URL. Method is GET, PUT or HEAD.
pub struct PresignS3Request {
    pub method: Method,
    pub url: Url,
    pub region: String,
    pub signing_time: SystemTime,
    pub ttl: Duration,
}

/// Headers that authorize one request. Not printable or serializable; the
/// authorization and session-token values are marked sensitive.
pub struct SignedS3Headers {
    headers: HeaderMap,
}

impl SignedS3Headers {
    /// Hands the headers to the transport that sends the signed request.
    pub fn into_headers(self) -> HeaderMap {
        self.headers
    }
}

/// A short-lived bearer URL. Its query signature is the whole authorization
/// for the object, so it has no `Debug`, `Display`, `Clone`, serde or
/// conversion to a string; reaching the URL takes [`PresignedUrl::expose`].
pub struct PresignedUrl {
    url: Url,
    expires_at: SystemTime,
}

impl PresignedUrl {
    /// Validates a SigV4 query-signed URL whose `X-Amz-Date` is `signing_time`
    /// (whole seconds) and whose `X-Amz-Expires` is `ttl`, at most 900 seconds.
    pub fn new(url: Url, signing_time: SystemTime, ttl: Duration) -> Result<Self, SignerError> {
        let ttl = validate_ttl(ttl)?;
        let signing_time = whole_seconds(signing_time)?;
        let expires_at = signing_time
            .checked_add(ttl)
            .ok_or(SignerError::InvalidTtl)?;
        target(&url)?;
        let (amz_date, _) = timestamps(signing_time)?;
        let single = |name: &str| {
            let mut values = url.query_pairs().filter(|(k, _)| k == name).map(|(_, v)| v);
            match (values.next(), values.next()) {
                (Some(value), None) => Ok(value.into_owned()),
                _ => Err(SignerError::InvalidRequest("presigned query")),
            }
        };
        let signature = single("X-Amz-Signature")?;
        if single("X-Amz-Algorithm")? != ALGORITHM
            || single("X-Amz-Date")? != amz_date
            || single("X-Amz-Expires")? != ttl.as_secs().to_string()
            || signature.len() != 64
            || !signature.bytes().all(is_lower_hex)
        {
            return Err(SignerError::InvalidRequest("presigned query"));
        }
        Ok(Self { url, expires_at })
    }

    pub fn expires_at(&self) -> SystemTime {
        self.expires_at
    }

    /// The URL for sending, refused once expired.
    pub fn expose(&self) -> Result<&Url, SignerError> {
        self.expose_at(SystemTime::now())
    }

    /// [`Self::expose`] against an explicit clock. Private so that no caller
    /// can present a stale clock to reach an expired URL.
    fn expose_at(&self, now: SystemTime) -> Result<&Url, SignerError> {
        if now >= self.expires_at {
            return Err(SignerError::Expired);
        }
        Ok(&self.url)
    }
}

/// Credentials borrowed for one signing call. Never stored by storage.
pub struct SigningCredentials<'a> {
    access_key_id: &'a str,
    secret_access_key: &'a str,
    session_token: Option<&'a str>,
}

impl<'a> SigningCredentials<'a> {
    pub fn new(
        access_key_id: &'a str,
        secret_access_key: &'a str,
        session_token: Option<&'a str>,
    ) -> Result<Self, SignerError> {
        let invalid_id = access_key_id.is_empty()
            || access_key_id
                .bytes()
                .any(|b| !b.is_ascii_graphic() || matches!(b, b'/' | b',' | b'=' | b';'));
        let invalid_token =
            session_token.is_some_and(|t| t.is_empty() || HeaderValue::from_str(t).is_err());
        if invalid_id || secret_access_key.is_empty() || invalid_token {
            return Err(SignerError::InvalidRequest("credentials"));
        }
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

/// Signs `request` with header-based authorization.
pub fn sign_request_with(
    credentials: &SigningCredentials<'_>,
    request: &SignableS3Request,
) -> Result<SignedS3Headers, SignerError> {
    let prepared = prepare_headers(credentials, request)?;
    let signature = prepared.signature(credentials.secret_access_key);
    let authorization = format!(
        "{ALGORITHM} Credential={}/{},SignedHeaders={},Signature={signature}",
        credentials.access_key_id, prepared.scope, prepared.signed_headers
    );
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, sensitive(&authorization)?);
    headers.insert("x-amz-date", value(&prepared.amz_date)?);
    headers.insert("x-amz-content-sha256", value(&request.payload_sha256)?);
    if let Some(token) = credentials.session_token {
        headers.insert("x-amz-security-token", sensitive(token)?);
    }
    Ok(SignedS3Headers { headers })
}

/// Presigns `request`, enforcing the 1..=900 second lifetime.
pub fn presign_url_with(
    credentials: &SigningCredentials<'_>,
    request: &PresignS3Request,
) -> Result<PresignedUrl, SignerError> {
    let ttl = validate_ttl(request.ttl)?;
    let signing_time = whole_seconds(request.signing_time)?;
    signing_time
        .checked_add(ttl)
        .ok_or(SignerError::InvalidTtl)?;
    let (url, _) = presign_unchecked(
        credentials,
        &request.method,
        &request.url,
        &request.region,
        signing_time,
        ttl.as_secs(),
    )?;
    PresignedUrl::new(url, signing_time, ttl)
}

/// Signing inputs and intermediates, kept separate so tests can pin each step.
struct Prepared {
    amz_date: String,
    date: String,
    region: String,
    scope: String,
    signed_headers: String,
    canonical_request: String,
}

impl Prepared {
    fn string_to_sign(&self) -> String {
        format!(
            "{ALGORITHM}\n{}\n{}\n{}",
            self.amz_date,
            self.scope,
            hex(&Sha256::digest(self.canonical_request.as_bytes()))
        )
    }

    fn signature(&self, secret_access_key: &str) -> String {
        let key = hmac(
            format!("AWS4{secret_access_key}").as_bytes(),
            self.date.as_bytes(),
        );
        let key = hmac(&key, self.region.as_bytes());
        let key = hmac(&key, SERVICE.as_bytes());
        let key = hmac(&key, b"aws4_request");
        hex(&hmac(&key, self.string_to_sign().as_bytes()))
    }
}

fn prepare_headers(
    credentials: &SigningCredentials<'_>,
    request: &SignableS3Request,
) -> Result<Prepared, SignerError> {
    let method = method_name(
        &request.method,
        &[
            Method::GET,
            Method::HEAD,
            Method::PUT,
            Method::POST,
            Method::DELETE,
        ],
    )?;
    let payload = &request.payload_sha256;
    if payload.len() != 64 || !payload.bytes().all(is_lower_hex) {
        return Err(SignerError::InvalidRequest("payload hash"));
    }
    let (path, host) = target(&request.url)?;
    let query = canonical_query(request.url.query())?;
    let (amz_date, date) = timestamps(request.signing_time)?;
    let mut headers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in &request.headers {
        if DERIVED_HEADERS.contains(&name.as_str()) {
            return Err(SignerError::InvalidRequest("derived header supplied"));
        }
        headers
            .entry(name.as_str().to_owned())
            .or_default()
            .push(header_value(value)?);
    }
    headers.insert("host".into(), vec![host]);
    headers.insert("x-amz-content-sha256".into(), vec![payload.clone()]);
    headers.insert("x-amz-date".into(), vec![amz_date.clone()]);
    if let Some(token) = credentials.session_token {
        headers.insert("x-amz-security-token".into(), vec![token.to_owned()]);
    }
    prepared(
        method,
        path,
        &join_query(query),
        &headers,
        payload,
        amz_date,
        date,
        &request.region,
    )
}

/// Presigns without the public lifetime bound, so the official 24-hour AWS
/// example can be pinned. Returns the URL and its intermediates.
fn presign_unchecked(
    credentials: &SigningCredentials<'_>,
    method: &Method,
    url: &Url,
    region: &str,
    signing_time: SystemTime,
    expires: u64,
) -> Result<(Url, Prepared), SignerError> {
    let method = method_name(method, &[Method::GET, Method::HEAD, Method::PUT])?;
    let (path, host) = target(url)?;
    let mut query = canonical_query(url.query())?;
    let (amz_date, date) = timestamps(signing_time)?;
    validate_region(region)?;
    let scope = format!("{date}/{region}/{SERVICE}/aws4_request");
    let credential = format!("{}/{scope}", credentials.access_key_id);
    let mut add = |name: &str, value: &str| {
        query.push((name.to_owned(), percent_encode(value.as_bytes(), false)));
    };
    add("X-Amz-Algorithm", ALGORITHM);
    add("X-Amz-Credential", &credential);
    add("X-Amz-Date", &amz_date);
    add("X-Amz-Expires", &expires.to_string());
    add("X-Amz-SignedHeaders", "host");
    if let Some(token) = credentials.session_token {
        add("X-Amz-Security-Token", token);
    }
    let query = join_query(query);
    let headers = BTreeMap::from([("host".to_owned(), vec![host])]);
    let prepared = prepared(
        method,
        path,
        &query,
        &headers,
        UNSIGNED_PAYLOAD,
        amz_date,
        date,
        region,
    )?;
    let signature = prepared.signature(credentials.secret_access_key);
    let mut signed = url.clone();
    signed.set_query(Some(&format!("{query}&X-Amz-Signature={signature}")));
    Ok((signed, prepared))
}

#[allow(clippy::too_many_arguments)]
fn prepared(
    method: &str,
    path: &str,
    query: &str,
    headers: &BTreeMap<String, Vec<String>>,
    payload: &str,
    amz_date: String,
    date: String,
    region: &str,
) -> Result<Prepared, SignerError> {
    validate_region(region)?;
    let canonical_headers: String = headers
        .iter()
        .map(|(name, values)| format!("{name}:{}\n", values.join(",")))
        .collect();
    let signed_headers = headers
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request =
        format!("{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload}");
    Ok(Prepared {
        scope: format!("{date}/{region}/{SERVICE}/aws4_request"),
        amz_date,
        date,
        region: region.to_owned(),
        signed_headers,
        canonical_request,
    })
}

fn method_name<'m>(method: &'m Method, allowed: &[Method]) -> Result<&'m str, SignerError> {
    if allowed.contains(method) {
        Ok(method.as_str())
    } else {
        Err(SignerError::InvalidRequest("method"))
    }
}

fn validate_region(region: &str) -> Result<(), SignerError> {
    if region.is_empty()
        || !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(SignerError::InvalidRequest("region"));
    }
    Ok(())
}

fn validate_ttl(ttl: Duration) -> Result<Duration, SignerError> {
    if ttl.subsec_nanos() != 0 || ttl.is_zero() || ttl > MAX_PRESIGN_TTL {
        return Err(SignerError::InvalidTtl);
    }
    Ok(ttl)
}

/// The URL's encoded path and the exact Host header the transport will send.
fn target(url: &Url) -> Result<(&str, String), SignerError> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(SignerError::InvalidRequest("URL"));
    }
    let host = url
        .host_str()
        .ok_or(SignerError::InvalidRequest("URL host"))?;
    let host = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let path = url.path();
    let bytes = path.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if bytes.len() > i + 2
                && is_upper_hex(bytes[i + 1])
                && is_upper_hex(bytes[i + 2]) =>
            {
                i += 3
            }
            b if is_unreserved(b) || b == b'/' => i += 1,
            _ => return Err(SignerError::InvalidRequest("URL path encoding")),
        }
    }
    if !path.starts_with('/') {
        return Err(SignerError::InvalidRequest("URL path encoding"));
    }
    Ok((path, host))
}

/// Decodes each raw query pair strictly (`+` is refused, not read as space)
/// and re-encodes it canonically. Pairs keep duplicates and empty values.
fn canonical_query(raw: Option<&str>) -> Result<Vec<(String, String)>, SignerError> {
    let Some(raw) = raw.filter(|q| !q.is_empty()) else {
        return Ok(Vec::new());
    };
    raw.split('&')
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let name = percent_decode(name)?;
            if name.is_empty() {
                return Err(SignerError::InvalidRequest("query"));
            }
            if name.len() >= 6 && name[..6].eq_ignore_ascii_case(b"x-amz-") {
                return Err(SignerError::InvalidRequest(
                    "query carries signing parameters",
                ));
            }
            Ok((
                percent_encode(&name, false),
                percent_encode(&percent_decode(value)?, false),
            ))
        })
        .collect()
}

fn join_query(mut pairs: Vec<(String, String)>) -> String {
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn percent_decode(raw: &str) -> Result<Vec<u8>, SignerError> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hex = bytes
                    .get(i + 1..i + 3)
                    .and_then(|h| std::str::from_utf8(h).ok())
                    .filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()))
                    .ok_or(SignerError::InvalidRequest("query escape"))?;
                out.push(
                    u8::from_str_radix(hex, 16)
                        .map_err(|_| SignerError::InvalidRequest("query escape"))?,
                );
                i += 3;
            }
            b'+' => return Err(SignerError::InvalidRequest("ambiguous '+' in query")),
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    Ok(out)
}

/// Trims and collapses whitespace runs to one space, as SigV4 requires.
fn header_value(value: &HeaderValue) -> Result<String, SignerError> {
    let text = std::str::from_utf8(value.as_bytes())
        .map_err(|_| SignerError::InvalidRequest("header value"))?;
    Ok(text
        .split([' ', '\t'])
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" "))
}

fn whole_seconds(time: SystemTime) -> Result<SystemTime, SignerError> {
    let since = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| SignerError::InvalidRequest("signing time"))?;
    Ok(SystemTime::UNIX_EPOCH + Duration::from_secs(since.as_secs()))
}

/// `(YYYYMMDD'T'HHMMSS'Z', YYYYMMDD)` for the signing time, in UTC.
fn timestamps(time: SystemTime) -> Result<(String, String), SignerError> {
    let seconds = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| SignerError::InvalidRequest("signing time"))?
        .as_secs();
    let time: DateTime<Utc> = i64::try_from(seconds)
        .ok()
        .and_then(|s| DateTime::from_timestamp(s, 0))
        .filter(|t| t.year() <= 9999)
        .ok_or(SignerError::InvalidRequest("signing time"))?;
    Ok((
        time.format("%Y%m%dT%H%M%SZ").to_string(),
        time.format("%Y%m%d").to_string(),
    ))
}

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn value(text: &str) -> Result<HeaderValue, SignerError> {
    HeaderValue::from_str(text).map_err(|_| SignerError::InvalidRequest("header value"))
}

fn sensitive(text: &str) -> Result<HeaderValue, SignerError> {
    let mut value = value(text)?;
    value.set_sensitive(true);
    Ok(value)
}

fn is_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~')
}

fn is_upper_hex(b: u8) -> bool {
    b.is_ascii_digit() || (b'A'..=b'F').contains(&b)
}

fn is_lower_hex(b: u8) -> bool {
    b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
}

/// An in-memory key-owning signer for tests only. Production storage has no
/// signer that holds keys; the broker signs with borrowed credentials.
#[cfg(any(test, feature = "test-utils"))]
pub struct StaticCredentialsSigner {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

#[cfg(any(test, feature = "test-utils"))]
impl StaticCredentialsSigner {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token,
        }
    }

    fn credentials(&self) -> Result<SigningCredentials<'_>, SignerError> {
        SigningCredentials::new(
            &self.access_key_id,
            &self.secret_access_key,
            self.session_token.as_deref(),
        )
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[async_trait::async_trait]
impl S3RequestSigner for StaticCredentialsSigner {
    async fn sign_request(
        &self,
        request: &SignableS3Request,
    ) -> Result<SignedS3Headers, SignerError> {
        sign_request_with(&self.credentials()?, request)
    }

    async fn presign_url(&self, request: &PresignS3Request) -> Result<PresignedUrl, SignerError> {
        presign_url_with(&self.credentials()?, request)
    }
}

#[cfg(test)]
mod tests;
